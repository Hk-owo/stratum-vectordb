// RocksDB FP16 vector storage and SF16 codec benchmarks.
//
// Tests are DISABLED_ by default so they never run in ctest; run them
// explicitly with:
//   ./vecstore_tests --gtest_filter='StorageBenchmark.*' \
//       --gtest_also_run_disabled_tests
#include "vecstore/src/rocksdb_storage.h"
#include "vecstore/src/vector_codec.h"

#include <unistd.h>
#include <algorithm>
#include <atomic>
#include <chrono>
#include <cmath>
#include <cstdio>
#include <filesystem>
#include <random>
#include <string>
#include <thread>
#include <vector>

#include "gtest/gtest.h"
#include "vecstore/include/key_codec.h"

namespace stratum {
namespace vecstore {
namespace {

namespace fs = std::filesystem;

double Percentile(std::vector<double> samples, double q) {
  if (samples.empty()) {
    return 0.0;
  }
  std::sort(samples.begin(), samples.end());
  const size_t idx = static_cast<size_t>(std::min(1.0, std::max(0.0, q)) *
                                         static_cast<double>(samples.size() - 1));
  return samples[idx];
}

std::vector<float> RandomUnitVector(std::mt19937* rng, int dim) {
  std::normal_distribution<float> dist(0.f, 1.f);
  std::vector<float> v(dim);
  double norm2 = 0.0;
  for (int d = 0; d < dim; ++d) {
    v[d] = dist(*rng);
    norm2 += static_cast<double>(v[d]) * static_cast<double>(v[d]);
  }
  const float inv = norm2 > 0.0 ? static_cast<float>(1.0 / std::sqrt(norm2)) : 1.0f;
  for (float& x : v) x *= inv;
  return v;
}

TEST(StorageBenchmark, DISABLED_SF16Codec768) {
  using Clock = std::chrono::steady_clock;
  constexpr int kDim = 768;
  constexpr int kCount = 4000;
  std::mt19937 rng(20261231);
  std::vector<std::vector<float>> vecs;
  vecs.reserve(kCount);
  for (int i = 0; i < kCount; ++i) {
    vecs.push_back(RandomUnitVector(&rng, kDim));
  }

  std::vector<std::string> encoded;
  encoded.reserve(kCount);
  auto t0 = Clock::now();
  for (const auto& v : vecs) {
    auto enc = EncodeVector(v);
    ASSERT_TRUE(enc.ok()) << enc.status();
    encoded.push_back(std::move(*enc));
  }
  const double enc_ms = std::chrono::duration<double, std::milli>(Clock::now() - t0).count();

  auto t1 = Clock::now();
  for (const auto& rec : encoded) {
    auto st = ValidateVector(rec);
    ASSERT_TRUE(st.ok()) << st;
    auto dec = DecodeValidatedVector(rec);
    ASSERT_EQ(dec.size(), static_cast<size_t>(kDim));
  }
  const double dec_ms = std::chrono::duration<double, std::milli>(Clock::now() - t1).count();

  std::printf(
      "sf16_codec,dim=%d,n=%d,encode_ops_s=%.1f,encode_us=%.2f,validate_decode_ops_s=%.1f,"
      "validate_decode_us=%.2f\n",
      kDim, kCount, kCount / (enc_ms / 1000.0), (enc_ms * 1000.0) / kCount,
      kCount / (dec_ms / 1000.0), (dec_ms * 1000.0) / kCount);
  std::fflush(stdout);
}

TEST(StorageBenchmark, DISABLED_RocksDBWriteReadFlush768) {
  using Clock = std::chrono::steady_clock;
  constexpr int kDim = 768;
  constexpr int kN = 3000;
  constexpr int kReads = 3000;
  std::mt19937 rng(20261231);

  const fs::path dir =
      fs::temp_directory_path() / ("stratum_rocksdb_bench_" + std::to_string(getpid()));
  fs::remove_all(dir);
  fs::create_directories(dir);

  auto store_or = RocksDBChunkStorage::Open(dir.string());
  ASSERT_TRUE(store_or.ok()) << store_or.status();
  auto store = std::move(*store_or);

  std::vector<std::string> keys;
  std::vector<std::vector<float>> vecs;
  keys.reserve(kN);
  vecs.reserve(kN);
  for (int i = 0; i < kN; ++i) {
    keys.push_back(EncodeKey("kb-bench", "chunk-" + std::to_string(i)));
    vecs.push_back(RandomUnitVector(&rng, kDim));
  }

  // Write throughput + latency.
  std::vector<double> write_us;
  write_us.reserve(kN);
  auto w0 = Clock::now();
  for (int i = 0; i < kN; ++i) {
    auto t0 = Clock::now();
    auto st = store->Write(keys[i], vecs[i]);
    write_us.push_back(std::chrono::duration<double, std::micro>(Clock::now() - t0).count());
    ASSERT_TRUE(st.ok()) << st;
  }
  auto f0 = Clock::now();
  ASSERT_TRUE(store->FlushWAL().ok());
  const double flush_ms = std::chrono::duration<double, std::milli>(Clock::now() - f0).count();
  const double write_s = std::chrono::duration<double>(Clock::now() - w0).count();
  std::printf(
      "rocksdb_write,dim=%d,n=%d,ops_s=%.1f,p50_us=%.1f,p95_us=%.1f,p99_us=%.1f,flush_ms=%.2f\n",
      kDim, kN, kN / write_s, Percentile(write_us, 0.50), Percentile(write_us, 0.95),
      Percentile(write_us, 0.99), flush_ms);

  // Random read scaling across 1 / 4 / 8 threads.
  std::vector<int> read_order(kReads);
  std::uniform_int_distribution<int> pick(0, kN - 1);
  for (int i = 0; i < kReads; ++i) read_order[i] = pick(rng);

  for (int threads : {1, 4, 8}) {
    std::vector<double> read_us(kReads);
    std::atomic<int> failed{0};
    auto r0 = Clock::now();
    std::vector<std::thread> workers;
    workers.reserve(threads);
    for (int w = 0; w < threads; ++w) {
      workers.emplace_back([&, w]() {
        for (int i = w; i < kReads; i += threads) {
          auto t0 = Clock::now();
          auto got = store->Read(keys[read_order[i]]);
          read_us[i] = std::chrono::duration<double, std::micro>(Clock::now() - t0).count();
          if (!got.ok() || got->size() != static_cast<size_t>(kDim)) {
            failed.fetch_add(1, std::memory_order_relaxed);
          }
        }
      });
    }
    for (auto& th : workers) th.join();
    const double read_s = std::chrono::duration<double>(Clock::now() - r0).count();
    ASSERT_EQ(failed.load(), 0);
    std::printf(
        "rocksdb_read,dim=%d,threads=%d,n=%d,ops_s=%.1f,p50_us=%.1f,p95_us=%.1f,p99_us=%.1f\n",
        kDim, threads, kReads, kReads / read_s, Percentile(read_us, 0.50),
        Percentile(read_us, 0.95), Percentile(read_us, 0.99));
  }

  // Batch delete throughput.
  auto d0 = Clock::now();
  ASSERT_TRUE(store->DeleteBatch(keys).ok());
  const double del_ms = std::chrono::duration<double, std::milli>(Clock::now() - d0).count();
  std::printf("rocksdb_delete_batch,n=%d,total_ms=%.2f,ops_s=%.1f\n", kN, del_ms,
              kN / (del_ms / 1000.0));
  std::fflush(stdout);

  store.reset();
  fs::remove_all(dir);
}

}  // namespace
}  // namespace vecstore
}  // namespace stratum
