// VecstoreGrpcServer concurrent RPC benchmarks (Search & ChunkStorage).
//
// Tests are DISABLED_ by default so they never run in ctest; run them
// explicitly with:
//   ./vecstore_tests --gtest_filter='GrpcBenchmark.*' \
//       --gtest_also_run_disabled_tests
#include "vecstore/src/grpc_service.h"

#include <unistd.h>
#include <algorithm>
#include <atomic>
#include <chrono>
#include <cmath>
#include <cstdio>
#include <filesystem>
#include <memory>
#include <random>
#include <string>
#include <thread>
#include <vector>

#include "grpcpp/grpcpp.h"
#include "gtest/gtest.h"
#include "vecstore.grpc.pb.h"
#include "vecstore/include/key_codec.h"
#include "vecstore/src/rocksdb_storage.h"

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

TEST(GrpcBenchmark, DISABLED_ConcurrentSearchAndChunkStorage768) {
  using Clock = std::chrono::steady_clock;
  constexpr int kDim = 768;
  constexpr int kCorpusN = 2000;
  constexpr int kQueries = 400;
  constexpr int kTopK = 10;

  const fs::path root =
      fs::temp_directory_path() / ("stratum_grpc_bench_" + std::to_string(getpid()));
  fs::remove_all(root);
  const fs::path db_dir = root / "rocksdb";
  const fs::path idx_dir = root / "index";
  fs::create_directories(db_dir);
  fs::create_directories(idx_dir);

  auto storage_or = RocksDBChunkStorage::Open(db_dir.string());
  ASSERT_TRUE(storage_or.ok()) << storage_or.status();

  VecstoreGrpcServer server(std::move(*storage_or), {idx_dir.string()}, ServerKeepalive{},
                            {db_dir.string()});
  const int port = server.StartOnLoopbackWithEphemeralPort();
  ASSERT_GT(port, 0);

  auto channel =
      grpc::CreateChannel("127.0.0.1:" + std::to_string(port), grpc::InsecureChannelCredentials());
  auto index_stub = ::vecstore::VectorIndexService::NewStub(channel);
  auto chunk_stub = ::vecstore::ChunkStorageService::NewStub(channel);

  std::mt19937 rng(20261231);
  // Build and seal a 2,000-vector 768d index in 500-chunk batches (matching
  // production's <4 MiB gRPC message budget: Build + AddChunks + Save).
  constexpr int kBuildBatch = 500;
  for (int offset = 0; offset < kCorpusN; offset += kBuildBatch) {
    const int end = std::min(offset + kBuildBatch, kCorpusN);
    if (offset == 0) {
      grpc::ClientContext ctx;
      ::vecstore::BuildIndexRequest req;
      req.set_kb_id("kb-grpc-bench");
      req.set_version_id(1);
      req.set_metric(::vecstore::COSINE);
      for (int i = offset; i < end; ++i) {
        auto* c = req.add_chunks();
        c->set_chunk_id("chunk-" + std::to_string(i));
        auto v = RandomUnitVector(&rng, kDim);
        for (float x : v) c->add_vector(x);
      }
      ::vecstore::BuildIndexResponse resp;
      auto st = index_stub->Build(&ctx, req, &resp);
      ASSERT_TRUE(st.ok()) << st.error_message();
    } else {
      grpc::ClientContext ctx;
      ::vecstore::AddChunksRequest req;
      req.set_kb_id("kb-grpc-bench");
      req.set_version_id(1);
      for (int i = offset; i < end; ++i) {
        auto* c = req.add_chunks();
        c->set_chunk_id("chunk-" + std::to_string(i));
        auto v = RandomUnitVector(&rng, kDim);
        for (float x : v) c->add_vector(x);
      }
      ::vecstore::AddChunksResponse resp;
      auto st = index_stub->AddChunks(&ctx, req, &resp);
      ASSERT_TRUE(st.ok()) << st.error_message();
    }
  }
  {
    grpc::ClientContext ctx;
    ::vecstore::SaveIndexRequest req;
    req.set_kb_id("kb-grpc-bench");
    req.set_version_id(1);
    req.set_path((idx_dir / "1.index").string());
    ::vecstore::SaveIndexResponse resp;
    auto st = index_stub->Save(&ctx, req, &resp);
    ASSERT_TRUE(st.ok()) << st.error_message();
  }

  // Prebuild held-out Search requests outside timed loops.
  std::vector<::vecstore::SearchIndexRequest> search_reqs;
  search_reqs.reserve(kQueries);
  for (int i = 0; i < kQueries; ++i) {
    ::vecstore::SearchIndexRequest req;
    req.set_kb_id("kb-grpc-bench");
    req.set_version_id(1);
    req.set_top_k(kTopK);
    auto v = RandomUnitVector(&rng, kDim);
    for (float x : v) req.add_vector(x);
    search_reqs.push_back(std::move(req));
  }

  // Warmup.
  for (int i = 0; i < 20; ++i) {
    grpc::ClientContext ctx;
    ctx.set_deadline(std::chrono::system_clock::now() + std::chrono::seconds(15));
    ::vecstore::SearchIndexResponse resp;
    ASSERT_TRUE(index_stub->Search(&ctx, search_reqs[i], &resp).ok());
  }

  // Concurrent gRPC Search scaling (1 / 4 / 8 threads).
  for (int threads : {1, 4, 8}) {
    const int total_ops = kQueries * 2;
    std::vector<double> lat_ms(total_ops);
    std::atomic<int> failed{0};
    auto t0 = Clock::now();
    std::vector<std::thread> workers;
    workers.reserve(threads);
    for (int w = 0; w < threads; ++w) {
      workers.emplace_back([&, w]() {
        for (int i = w; i < total_ops; i += threads) {
          grpc::ClientContext ctx;
          ctx.set_deadline(std::chrono::system_clock::now() + std::chrono::seconds(15));
          ::vecstore::SearchIndexResponse resp;
          auto q0 = Clock::now();
          auto st = index_stub->Search(&ctx, search_reqs[i % search_reqs.size()], &resp);
          lat_ms[i] = std::chrono::duration<double, std::milli>(Clock::now() - q0).count();
          if (!st.ok() || resp.results_size() == 0) {
            failed.fetch_add(1, std::memory_order_relaxed);
          }
        }
      });
    }
    for (auto& th : workers) th.join();
    const double sec = std::chrono::duration<double>(Clock::now() - t0).count();
    ASSERT_EQ(failed.load(), 0);
    std::printf(
        "grpc_search,dim=%d,corpus=%d,threads=%d,ops=%d,qps=%.1f,p50_ms=%.3f,p95_ms=%.3f,"
        "p99_ms=%.3f\n",
        kDim, kCorpusN, threads, total_ops, total_ops / sec, Percentile(lat_ms, 0.50),
        Percentile(lat_ms, 0.95), Percentile(lat_ms, 0.99));
  }

  // Concurrent gRPC ChunkStorage Write (4 threads).
  constexpr int kWriteOps = 400;
  std::vector<::vecstore::WriteChunkRequest> write_reqs;
  write_reqs.reserve(kWriteOps);
  for (int i = 0; i < kWriteOps; ++i) {
    ::vecstore::WriteChunkRequest req;
    req.set_key(EncodeKey("kb-grpc-bench", "wchunk-" + std::to_string(i)));
    auto v = RandomUnitVector(&rng, kDim);
    for (float x : v) req.add_vector(x);
    write_reqs.push_back(std::move(req));
  }
  {
    constexpr int kThreads = 4;
    std::vector<double> lat_ms(kWriteOps);
    std::atomic<int> failed{0};
    auto t0 = Clock::now();
    std::vector<std::thread> workers;
    workers.reserve(kThreads);
    for (int w = 0; w < kThreads; ++w) {
      workers.emplace_back([&, w]() {
        for (int i = w; i < kWriteOps; i += kThreads) {
          grpc::ClientContext ctx;
          ctx.set_deadline(std::chrono::system_clock::now() + std::chrono::seconds(15));
          ::vecstore::WriteChunkResponse resp;
          auto q0 = Clock::now();
          auto st = chunk_stub->Write(&ctx, write_reqs[i], &resp);
          lat_ms[i] = std::chrono::duration<double, std::milli>(Clock::now() - q0).count();
          if (!st.ok())
            failed.fetch_add(1, std::memory_order_relaxed);
        }
      });
    }
    for (auto& th : workers) th.join();
    const double sec = std::chrono::duration<double>(Clock::now() - t0).count();
    ASSERT_EQ(failed.load(), 0);
    std::printf(
        "grpc_chunk_write,dim=%d,threads=%d,ops=%d,qps=%.1f,p50_ms=%.3f,p95_ms=%.3f,p99_ms=%.3f\n",
        kDim, kThreads, kWriteOps, kWriteOps / sec, Percentile(lat_ms, 0.50),
        Percentile(lat_ms, 0.95), Percentile(lat_ms, 0.99));
  }
  std::fflush(stdout);

  server.Shutdown();
  fs::remove_all(root);
}

}  // namespace
}  // namespace vecstore
}  // namespace stratum
