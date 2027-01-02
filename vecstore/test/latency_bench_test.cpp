// Single-stage Faiss query latency, persistence cold-load, and concurrent read benchmarks.
//
// Tests are DISABLED_ by default so they never run in ctest; run them
// explicitly with:
//   ./vecstore_tests --gtest_filter='LatencyBenchmark.*' \
//       --gtest_also_run_disabled_tests
#include "vecstore/src/hnsw_index.h"

#include <fcntl.h>
#include <unistd.h>
#include <algorithm>
#include <atomic>
#include <chrono>
#include <cmath>
#include <cstdio>
#include <cstdlib>
#include <filesystem>
#include <fstream>
#include <memory>
#include <numeric>
#include <random>
#include <string>
#include <thread>
#include <unordered_set>
#include <vector>

#include "absl/status/status.h"
#include "gtest/gtest.h"
#include "vecstore/include/key_codec.h"
#include "vecstore/include/types.h"
#include "vecstore/src/rocksdb_storage.h"

namespace stratum {
namespace vecstore {
namespace {

namespace fs = std::filesystem;

constexpr int kDim = 64;
constexpr int kClusters = 24;
constexpr int kN = 6000;
constexpr int kQueries = 300;
constexpr int kTopK = 10;

double Percentile(std::vector<double> samples, double q) {
  if (samples.empty()) {
    return 0.0;
  }
  std::sort(samples.begin(), samples.end());
  const size_t idx = static_cast<size_t>(std::min(1.0, std::max(0.0, q)) *
                                         static_cast<double>(samples.size() - 1));
  return samples[idx];
}

std::vector<float> Normalize(const std::vector<float>& v) {
  double norm2 = 0.0;
  for (float x : v) norm2 += static_cast<double>(x) * static_cast<double>(x);
  const double norm = std::sqrt(norm2);
  std::vector<float> out = v;
  if (norm > 0.0) {
    for (float& x : out) x = static_cast<float>(static_cast<double>(x) / norm);
  }
  return out;
}

struct CorpusAndQueries {
  std::vector<ChunkVector> chunks;
  std::vector<std::vector<float>> queries;      // Held-out queries (never copied from chunks).
  std::vector<std::vector<std::string>> truth;  // Exact FP32 cosine Top-K per query.
};

CorpusAndQueries MakeHeldOutCorpus(std::mt19937* rng, int dim, int clusters, int n, int n_queries,
                                   int top_k) {
  std::normal_distribution<float> noise(0.f, 1.f);
  std::uniform_real_distribution<float> center(-8.f, 8.f);
  std::vector<std::vector<float>> centers;
  centers.reserve(clusters);
  for (int c = 0; c < clusters; ++c) {
    std::vector<float> v(dim);
    for (auto& x : v) x = center(*rng);
    centers.push_back(std::move(v));
  }

  auto sample_vec = [&](int idx) {
    const auto& c = centers[static_cast<size_t>(idx) % centers.size()];
    std::vector<float> v(dim);
    for (int d = 0; d < dim; ++d) {
      v[d] = c[d] + noise(*rng) * 0.5f;
    }
    return Normalize(v);
  };

  CorpusAndQueries out;
  out.chunks.reserve(n);
  for (int i = 0; i < n; ++i) {
    ChunkVector cv;
    cv.chunk_id = "chunk-" + std::to_string(i);
    cv.vector = sample_vec(i);
    out.chunks.push_back(std::move(cv));
  }

  out.queries.reserve(n_queries);
  out.truth.reserve(n_queries);
  for (int i = 0; i < n_queries; ++i) {
    auto q = sample_vec(n + i);
    std::vector<std::pair<float, int>> scored;
    scored.reserve(n);
    for (int j = 0; j < n; ++j) {
      const auto& v = out.chunks[j].vector;
      scored.emplace_back(-std::inner_product(q.begin(), q.end(), v.begin(), 0.f), j);
    }
    const int k = std::min(top_k, n);
    std::partial_sort(scored.begin(), scored.begin() + k, scored.end());
    std::vector<std::string> gt;
    gt.reserve(k);
    for (int j = 0; j < k; ++j) gt.push_back(out.chunks[scored[j].second].chunk_id);
    out.queries.push_back(std::move(q));
    out.truth.push_back(std::move(gt));
  }
  return out;
}

bool DropPageCache(const std::string& path) {
#if defined(__linux__)
  int fd = ::open(path.c_str(), O_RDONLY);
  if (fd < 0) {
    return false;
  }
  const int rc = ::posix_fadvise(fd, 0, 0, POSIX_FADV_DONTNEED);
  ::close(fd);
  return rc == 0;
#else
  (void)path;
  return false;
#endif
}

void Measure(const char* name, const QuantizerConfig& cfg, const std::string& save_path,
             const CorpusAndQueries& ds) {
  using Clock = std::chrono::steady_clock;
  HNSWVectorIndex index(cfg);
  ASSERT_TRUE(index.Build(ds.chunks, MetricType::COSINE).ok());

  auto t_save0 = Clock::now();
  ASSERT_TRUE(index.Save(save_path).ok());
  const double save_ms = std::chrono::duration<double, std::milli>(Clock::now() - t_save0).count();

  // Evict OS page cache for the saved index and sidecar before Load so the
  // measurement reflects cold-disk load rather than warm page-cache hit.
  const bool dropped_cache = DropPageCache(save_path) && DropPageCache(save_path + ".ids");
  const char* load_mode = dropped_cache ? "cold_load_ms" : "warm_load_ms";

  HNSWVectorIndex loaded(cfg);
  auto t_load0 = Clock::now();
  ASSERT_TRUE(loaded.Load(save_path).ok());
  const double load_ms = std::chrono::duration<double, std::milli>(Clock::now() - t_load0).count();

  // Warmup (discarded).
  const size_t warmup = std::min<size_t>(20, ds.queries.size());
  for (size_t i = 0; i < warmup; ++i) {
    auto r = loaded.Search(ds.queries[i], kTopK);
    ASSERT_TRUE(r.ok()) << r.status();
  }

  // Serial held-out latency + recall.
  std::vector<double> lat_ms;
  lat_ms.reserve(ds.queries.size());
  int hits = 0;
  int empty_results = 0;
  for (size_t i = 0; i < ds.queries.size(); ++i) {
    auto t0 = Clock::now();
    auto r = loaded.Search(ds.queries[i], kTopK);
    lat_ms.push_back(std::chrono::duration<double, std::milli>(Clock::now() - t0).count());
    ASSERT_TRUE(r.ok()) << r.status();
    if (r->empty()) {
      ++empty_results;
      continue;
    }
    const std::unordered_set<std::string> gt(ds.truth[i].begin(), ds.truth[i].end());
    for (const auto& item : *r) {
      if (gt.count(item.chunk_id))
        ++hits;
    }
  }
  const double recall = static_cast<double>(hits) / static_cast<double>(kTopK * ds.queries.size());
  std::printf(
      "latency,%s,threads=1,save_ms=%.2f,%s=%.2f,p50_ms=%.4f,p95_ms=%.4f,p99_ms=%.4f,"
      "recall=%.4f,empty=%d\n",
      name, save_ms, load_mode, load_ms, Percentile(lat_ms, 0.50), Percentile(lat_ms, 0.95),
      Percentile(lat_ms, 0.99), recall, empty_results);

  // Multi-threaded concurrent read scaling (4 and 8 threads).
  for (int threads : {4, 8}) {
    const int total_ops = static_cast<int>(ds.queries.size()) * 4;
    std::vector<double> clat(total_ops);
    std::atomic<int> failed{0};
    auto c0 = Clock::now();
    std::vector<std::thread> workers;
    workers.reserve(threads);
    for (int w = 0; w < threads; ++w) {
      workers.emplace_back([&, w]() {
        for (int i = w; i < total_ops; i += threads) {
          auto q0 = Clock::now();
          auto r = loaded.Search(ds.queries[i % ds.queries.size()], kTopK);
          clat[i] = std::chrono::duration<double, std::milli>(Clock::now() - q0).count();
          if (!r.ok() || r->empty())
            failed.fetch_add(1, std::memory_order_relaxed);
        }
      });
    }
    for (auto& th : workers) th.join();
    const double sec = std::chrono::duration<double>(Clock::now() - c0).count();
    ASSERT_EQ(failed.load(), 0);
    std::printf("latency,%s,threads=%d,qps=%.1f,p50_ms=%.4f,p95_ms=%.4f,p99_ms=%.4f\n", name,
                threads, static_cast<double>(total_ops) / sec, Percentile(clat, 0.50),
                Percentile(clat, 0.95), Percentile(clat, 0.99));
  }
  std::fflush(stdout);
}

TEST(LatencyBenchmark, DISABLED_CompareQueryLatencyFP16AndSQ8) {
  std::mt19937 rng(20260905);
  auto ds = MakeHeldOutCorpus(&rng, kDim, kClusters, kN, kQueries, kTopK);

  const fs::path root = fs::temp_directory_path() /
                        ("stratum_latbench_" + std::to_string(reinterpret_cast<uintptr_t>(this)));
  fs::remove_all(root);
  fs::create_directories(root);

  QuantizerConfig sq8;
  sq8.type = QuantizerType::kSQ8;
  Measure("SQ8", sq8, (root / "sq8.bin").string(), ds);

  QuantizerConfig fp16;
  fp16.type = QuantizerType::kFP16;
  Measure("FP16", fp16, (root / "fp16.bin").string(), ds);

  fs::remove_all(root);
}

// Run each shape in its own process, with precomputed held-out ground truth so
// brute-force scans never thrash the CPU L3 cache between timed Search calls.
TEST(LatencyBenchmark, DISABLED_IVF768) {
  using Clock = std::chrono::steady_clock;
  const bool use_ivf = std::getenv("BENCH_IVF") != nullptr;
  const float noise = std::getenv("BENCH_NOISE") ? std::stof(std::getenv("BENCH_NOISE")) : 1.f;
  const int n = std::getenv("BENCH_N") ? std::stoi(std::getenv("BENCH_N")) : 10000;
  ASSERT_GT(n, 0);
  const int k = std::min(10, n);
  constexpr int dim = 768;
  constexpr int queries = 200;
  std::mt19937 rng(42);
  std::normal_distribution<float> normal;
  std::vector<std::vector<float>> centers(128, std::vector<float>(dim));
  for (auto& c : centers)
    for (auto& x : c) x = normal(rng);
  auto point = [&](int i) {
    auto v = centers[i % centers.size()];
    float norm = 0;
    for (float& x : v) {
      x += noise * normal(rng);
      norm += x * x;
    }
    for (float& x : v) x /= std::sqrt(norm);
    return v;
  };
  auto dir = fs::temp_directory_path() / ("stratum-ivf-" + std::to_string(getpid()));
  fs::create_directories(dir);
  std::vector<ChunkVector> data;
  data.reserve(n);
  for (int i = 0; i < n; ++i) {
    data.push_back({std::to_string(i), point(i)});
  }

  // Precompute held-out queries and exact ground truth BEFORE timing Search.
  std::vector<std::vector<float>> query_vecs;
  std::vector<std::vector<std::string>> truths;
  query_vecs.reserve(queries);
  truths.reserve(queries);
  for (int i = 0; i < queries; ++i) {
    auto q = point(n + i);
    std::vector<std::pair<float, int>> scored;
    scored.reserve(n);
    for (int j = 0; j < n; ++j) {
      const auto& v = data[j].vector;
      scored.emplace_back(-std::inner_product(q.begin(), q.end(), v.begin(), 0.f), j);
    }
    std::partial_sort(scored.begin(), scored.begin() + k, scored.end());
    std::vector<std::string> gt;
    gt.reserve(k);
    for (int j = 0; j < k; ++j) gt.push_back(data[scored[j].second].chunk_id);
    query_vecs.push_back(std::move(q));
    truths.push_back(std::move(gt));
  }

  QuantizerConfig cfg;
  cfg.type = QuantizerType::kSQ8;
  cfg.ivf_hnsw = use_ivf;
  cfg.expected_total = n;
  HNSWVectorIndex idx(cfg);
  auto start = Clock::now();
  for (int i = 0; i < n; i += 640) {
    std::vector<ChunkVector> batch(data.begin() + i, data.begin() + std::min(i + 640, n));
    auto st = i == 0 ? idx.Build(batch, MetricType::COSINE) : idx.AddChunks(batch);
    ASSERT_TRUE(st.ok()) << st;
  }
  auto st = idx.Save((dir / "snapshot").string());
  ASSERT_TRUE(st.ok()) << st;
  double build = std::chrono::duration<double>(Clock::now() - start).count();

  // Warmup (discarded).
  for (int i = 0; i < std::min(20, queries); ++i) {
    auto r = idx.Search(query_vecs[i], k);
    ASSERT_TRUE(r.ok()) << r.status();
  }

  // Timed search loop (free of brute-force cache thrashing).
  std::vector<double> latency;
  latency.reserve(queries);
  std::vector<std::vector<SearchResult>> all_results;
  all_results.reserve(queries);
  for (int i = 0; i < queries; ++i) {
    start = Clock::now();
    auto results = idx.Search(query_vecs[i], k);
    latency.push_back(std::chrono::duration<double, std::milli>(Clock::now() - start).count());
    ASSERT_TRUE(results.ok()) << results.status();
    all_results.push_back(std::move(*results));
  }

  int hits = 0;
  for (int i = 0; i < queries; ++i) {
    const std::unordered_set<std::string> gt(truths[i].begin(), truths[i].end());
    for (const auto& r : all_results[i]) {
      if (gt.count(r.chunk_id))
        ++hits;
    }
  }

  std::ifstream status("/proc/self/status");
  std::string line;
  while (std::getline(status, line) && line.rfind("VmRSS:", 0) != 0) {
  }
  std::printf(
      "ivf=%d n=%d build_s=%.3f recall=%.4f p50_ms=%.3f p95_ms=%.3f p99_ms=%.3f bytes=%lld %s\n",
      use_ivf, n, build, hits / (static_cast<double>(k) * queries), Percentile(latency, 0.50),
      Percentile(latency, 0.95), Percentile(latency, 0.99),
      static_cast<long long>(idx.EstimatedMemoryBytes()), line.c_str());
  fs::remove_all(dir);
}

}  // namespace
}  // namespace vecstore
}  // namespace stratum
