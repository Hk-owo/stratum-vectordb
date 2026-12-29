#include "vecstore/src/hnsw_index.h"

#include <algorithm>
#include <cmath>
#include <cstddef>
#include <cstdint>
#include <cstdio>
#include <exception>
#include <filesystem>
#include <fstream>
#include <memory>
#include <shared_mutex>
#include <string>
#include <unordered_set>
#include <utility>
#include <vector>

#include <fcntl.h>
#include <unistd.h>

#include "absl/crc/crc32c.h"
#include "absl/status/status.h"
#include "absl/status/statusor.h"
#include "absl/strings/string_view.h"
#include "faiss/Index.h"
#include "faiss/IndexFlatCodes.h"
#include "faiss/IndexHNSW.h"
#include "faiss/IndexIVFFlat.h"
#include "faiss/IndexIVFPQ.h"
#include "faiss/IndexPQ.h"
#include "faiss/IndexScalarQuantizer.h"
#include "faiss/impl/IDSelector.h"
#include "faiss/impl/ScalarQuantizer.h"
#include "faiss/index_io.h"
#include "faiss/invlists/InvertedLists.h"
#include "vecstore/include/key_codec.h"
#include "vecstore/include/types.h"
#include "vecstore/include/vector_index.h"

namespace stratum {
namespace vecstore {

namespace {

// FaissRejected turns a faiss exception into a status that carries its reason.
//
// Faiss reports a rejected batch by *throwing*, and an exception crossing the
// gRPC boundary loses everything but "Unknown: Unexpected error in RPC
// handling": an operator watching a version fail learns nothing about what
// faiss objected to. Every faiss call that can throw is therefore wrapped below
// and converted here.
//
// InvalidArgument (rather than FailedPrecondition) is deliberate: the Go build
// retry loop only retries Unavailable / DeadlineExceeded / FailedPrecondition /
// Internal (internal/index/impl.go isTransientBuildErr), because a batch faiss
// refuses is deterministic — retrying it just burns the window and leaves the
// version PENDING while the real answer ("make the batch bigger or the quantizer
// simpler") sits unread.
absl::Status FaissRejected(const char* op, const std::exception& e) {
  return absl::InvalidArgumentError(std::string("hnsw_index: ") + op +
                                    ": faiss rejected the batch: " + e.what());
}

// efConstruction / efSearch control the HNSW build/search quality-speed
// tradeoff. These generous defaults favor recall over latency/build time,
// appropriate for Stratum's per-version full-rebuild model (see
// docs/参考/历史/Stratum_设计文档v10.md "向量索引": "每次 CreateVersion 触发一次全量 HNSW
// 重建" — builds are infrequent relative to queries, so spending more time
// per build for better recall is a reasonable tradeoff). Revisit if
// production index sizes show this needs to be configurable per knowledge
// base.
constexpr int kEfConstruction = 200;
constexpr int kEfSearch = 128;
constexpr int kM = 32;  // HNSW graph connectivity parameter

// kMaxSearchTopN bounds the result count SearchTopN will allocate for. The gRPC
// layer clamps what it passes down (see ClampTopK in grpc_service.cpp); this is the
// second line of defence for SearchTopN's other callers, because the two buffers
// below are sized directly from top_n — no exception guard between them and a
// caller-supplied number (M3 of docs/参考/code-review-2026-09-24.md).
constexpr int kMaxSearchTopN = 4096;

// kCancelCheckStride is how often SearchWithRerank's re-scoring loop asks the
// caller's CancelCheck. The loop itself is arithmetic over vectors that are
// already in memory, so a stride is enough: what the check is there for is a very
// large candidate_n on a slow machine (see CancelCheck in vector_index.h), not
// for cutting a few hundred float comparisons short.
constexpr size_t kCancelCheckStride = 256;

int AutoLists(int64_t n) {
  return static_cast<int>(
      std::min<int64_t>(std::clamp(std::lround(4 * std::sqrt(n)), 64L, 16384L), n / 39));
}

// Sidecar magic line, introduced together with the atomic + checksummed
// write path. A legacy sidecar starts with the bare dimension instead, which
// is what keeps pre-existing index files loadable.
constexpr char kSidecarMagic[] = "stratum-index-1";

// Sidecar shape line, introduced with §8.6a's cold-version reshaping. It
// records whether the artifact next to this sidecar carries an HNSW graph.
// The Go IndexManager reads it to answer "is this version already graph-free?"
// — a fact it cannot derive from the index file (it does not parse Faiss) and
// that does not survive a restart or a peer-to-peer artifact handoff if it
// only lives in memory. Sidecars written before this line existed simply lack
// it and are read as "shape unknown".
constexpr char kShapePrefix[] = "graph_free ";

// Sidecar codebook-baseline line (docs/已实施/codebook-refresh-plan.md §3): how many
// vectors the quantizer was trained on, and how many append-reuses have
// happened since ("trained <ntotal> <appends>"). It rides along with the file,
// so the baseline survives a restart and a §8.4 artifact handoff without any
// Go-side state; the Go IndexManager reads it to decide whether to skip append
// reuse and rebuild from scratch (which retrains the codebook).
//
// Two constraints matter and are load-bearing:
//   1. The value must not look like a chunk id. A chunk id is 64 lowercase hex
//      chars; "trained 12000 3" is neither, so Go's looksLikeChunkID rejects it
//      and it cannot be miscounted as a vector.
//   2. Readers must match it by prefix and `continue` (like the shape line),
//      because anything unmatched in this loop is taken for a chunk id.
constexpr char kTrainedPrefix[] = "trained ";

// Crc32OfFile streams the file through CRC-32C (Castagnoli, reflected
// polynomial 0x82F63B78) in fixed-size chunks, so indexes far larger than
// memory can still be checksummed. The value travels in the sidecar and is
// re-checked on Load, which is what turns a torn file, a half-applied update
// (new index + stale sidecar) or a corrupted copy between nodes into a loud
// error instead of silently wrong search results.
//
// CRC-32C rather than the IEEE 802.3 variant deliberately: absl serves this
// polynomial through the CPU's CRC32 instructions (SSE4.2 on x86-64, the
// CRC32* family on arm64), and this walk covers whole index files — up to
// hundreds of MB — on every Save and Load.
absl::StatusOr<uint32_t> Crc32OfFile(const std::string& path) {
  std::ifstream in(path, std::ios::binary);
  if (!in) {
    return absl::NotFoundError("hnsw_index: cannot open " + path + " for checksum");
  }
  std::vector<char> buf(1 << 20);
  absl::crc32c_t crc{0};
  while (in) {
    in.read(buf.data(), static_cast<std::streamsize>(buf.size()));
    const std::streamsize n = in.gcount();
    if (n > 0) {
      crc = absl::ExtendCrc32c(crc, absl::string_view(buf.data(), static_cast<size_t>(n)));
    }
  }
  if (in.bad()) {
    return absl::InternalError("hnsw_index: read error while checksumming " + path);
  }
  return static_cast<uint32_t>(crc);
}

// FsyncPath flushes a file's (or directory's) contents and metadata to stable
// storage, so that a later rename into place cannot be lost in a crash.
absl::Status FsyncPath(const std::string& path) {
  const int fd = ::open(path.c_str(), O_RDONLY);
  if (fd < 0) {
    return absl::InternalError("hnsw_index: open for fsync failed: " + path);
  }
  const int rc = ::fsync(fd);
  ::close(fd);
  if (rc != 0) {
    return absl::InternalError("hnsw_index: fsync failed: " + path);
  }
  return absl::OkStatus();
}

// ParentDirOf returns the directory holding path ("." when there is none),
// which Save fsyncs after renaming so the renames themselves are durable.
std::string ParentDirOf(const std::string& path) {
  const std::filesystem::path parent = std::filesystem::path(path).parent_path();
  return parent.empty() ? std::string(".") : parent.string();
}

faiss::MetricType ToFaissMetric(MetricType metric) {
  switch (metric) {
    case MetricType::EUCLIDEAN:
      return faiss::METRIC_L2;
    case MetricType::COSINE:
    case MetricType::INNER_PRODUCT:
      // COSINE is implemented as inner product over L2-normalized
      // vectors (see NormalizeInPlace), so both share METRIC_INNER_PRODUCT
      // at the Faiss layer.
      return faiss::METRIC_INNER_PRODUCT;
  }
  return faiss::METRIC_INNER_PRODUCT;
}

void NormalizeInPlace(std::vector<float>* vec) {
  double sum_sq = 0;
  for (float x : *vec) sum_sq += static_cast<double>(x) * x;
  if (sum_sq == 0)
    return;
  double norm = std::sqrt(sum_sq);
  for (float& x : *vec) x = static_cast<float>(x / norm);
}

int HexVal(char c) {
  if (c >= '0' && c <= '9')
    return c - '0';
  if (c >= 'a' && c <= 'f')
    return 10 + (c - 'a');
  return -1;
}

bool TryDecodeHex32(absl::string_view id, uint8_t* out) {
  if (id.size() != HNSWVectorIndex::ChunkIDTable::kHexLen) {
    return false;
  }
  for (size_t i = 0; i < HNSWVectorIndex::ChunkIDTable::kRawLen; ++i) {
    const int hi = HexVal(id[2 * i]);
    const int lo = HexVal(id[2 * i + 1]);
    if (hi < 0 || lo < 0) {
      return false;
    }
    out[i] = static_cast<uint8_t>((hi << 4) | lo);
  }
  return true;
}

std::string EncodeHex32(const uint8_t* raw) {
  static constexpr char kHexDigits[] = "0123456789abcdef";
  std::string out(HNSWVectorIndex::ChunkIDTable::kHexLen, '\0');
  for (size_t i = 0; i < HNSWVectorIndex::ChunkIDTable::kRawLen; ++i) {
    out[2 * i] = kHexDigits[(raw[i] >> 4) & 0x0F];
    out[2 * i + 1] = kHexDigits[raw[i] & 0x0F];
  }
  return out;
}

}  // namespace

void HNSWVectorIndex::ChunkIDTable::Reserve(size_t total_expected) {
  if (hex_mode_) {
    hex_bytes_.reserve(total_expected * kRawLen);
  } else {
    offsets_.reserve(total_expected + 1);
  }
}

void HNSWVectorIndex::ChunkIDTable::PromoteToArena() {
  if (!hex_mode_) {
    return;
  }
  const size_t count = hex_bytes_.size() / kRawLen;
  arena_.clear();
  arena_.reserve(count * kHexLen);
  offsets_.clear();
  offsets_.reserve(count + 1);
  offsets_.push_back(0);
  for (size_t i = 0; i < count; ++i) {
    const std::string hex = EncodeHex32(&hex_bytes_[i * kRawLen]);
    arena_.append(hex);
    offsets_.push_back(static_cast<uint32_t>(arena_.size()));
  }
  hex_mode_ = false;
  std::vector<uint8_t>().swap(hex_bytes_);
}

void HNSWVectorIndex::ChunkIDTable::PushBack(absl::string_view id) {
  if (hex_mode_) {
    uint8_t decoded[kRawLen];
    if (TryDecodeHex32(id, decoded)) {
      hex_bytes_.insert(hex_bytes_.end(), decoded, decoded + kRawLen);
      return;
    }
    PromoteToArena();
  }
  if (offsets_.empty()) {
    offsets_.push_back(0);
  }
  arena_.append(id.data(), id.size());
  offsets_.push_back(static_cast<uint32_t>(arena_.size()));
}

std::string HNSWVectorIndex::ChunkIDTable::Get(size_t idx) const {
  if (hex_mode_) {
    return EncodeHex32(&hex_bytes_[idx * kRawLen]);
  }
  const uint32_t start = offsets_[idx];
  const uint32_t end = offsets_[idx + 1];
  return arena_.substr(start, end - start);
}

size_t HNSWVectorIndex::ChunkIDTable::Size() const {
  if (hex_mode_) {
    return hex_bytes_.size() / kRawLen;
  }
  return offsets_.empty() ? 0 : offsets_.size() - 1;
}

void HNSWVectorIndex::ChunkIDTable::Clear() {
  hex_mode_ = true;
  std::vector<uint8_t>().swap(hex_bytes_);
  std::string().swap(arena_);
  std::vector<uint32_t>().swap(offsets_);
}

int64_t HNSWVectorIndex::ChunkIDTable::MemoryBytes() const {
  if (hex_mode_) {
    return static_cast<int64_t>(hex_bytes_.capacity());
  }
  return static_cast<int64_t>(arena_.capacity() + offsets_.capacity() * sizeof(uint32_t));
}

HNSWVectorIndex::HNSWVectorIndex() = default;

HNSWVectorIndex::HNSWVectorIndex(QuantizerConfig config) : config_(config) {}

absl::Status HNSWVectorIndex::Build(const std::vector<ChunkVector>& chunks, MetricType metric) {
  // Build = full rebuild: whatever the previous state (EMPTY / BUILDING /
  // READY), reset first, then (re)start the BUILDING phase.
  std::lock_guard<std::shared_mutex> write_lock(state_mu_);
  metric_ = metric;
  ResetLocked();
  state_ = LifecycleState::kBuilding;
  try {
    return AddChunksLocked(chunks);
  } catch (const std::exception& e) {
    return FaissRejected("Build", e);
  }
}

absl::Status HNSWVectorIndex::AddChunks(const std::vector<ChunkVector>& chunks) {
  std::lock_guard<std::shared_mutex> write_lock(state_mu_);
  if (state_ == LifecycleState::kReady) {
    return absl::FailedPreconditionError(
        "hnsw_index: AddChunks: index is READY; cannot append (the build is "
        "sealed by Save)");
  }
  if (state_ == LifecycleState::kEmpty) {
    // First append without a preceding Build (direct-call path): entering
    // the BUILDING phase is implied.
    state_ = LifecycleState::kBuilding;
  }
  try {
    return AddChunksLocked(chunks);
  } catch (const std::exception& e) {
    return FaissRejected("AddChunks", e);
  }
}

absl::Status HNSWVectorIndex::AddChunksLocked(const std::vector<ChunkVector>& chunks) {
  if (chunks.empty()) {
    return absl::OkStatus();
  }

  const int dim = static_cast<int>(chunks[0].vector.size());
  if (dim <= 0) {
    // proto3 leaves an unset repeated field empty, so a chunk whose vector was
    // never filled in arrives here as a zero-length vector rather than as a
    // missing field. Refusing is not politeness: further down this function
    // flattens the batch and divides by dim, and `flat.size() / 0` is a
    // division by zero — UB, and on x86 a SIGFPE. A signal is not a
    // std::exception, so the catch(...) wrapping the faiss calls cannot stop
    // the vecstore process from dying.
    return absl::InvalidArgumentError(
        "hnsw_index: AddChunks: chunk vectors must be non-empty (an index "
        "with dimension 0 cannot be built)");
  }
  for (const auto& c : chunks) {
    if (static_cast<int>(c.vector.size()) != dim) {
      return absl::InvalidArgumentError(
          "hnsw_index: AddChunks: all chunk vectors must share the same "
          "dimension");
    }
  }

  if (index_ == nullptr) {
    // First call (no prior Build/Load): create the index of the type
    // selected by config_ (full-precision HNSWFlat by default, quantized
    // SQ/PQ variants when configured), then fall through to append this
    // batch.
    if (config_.type == QuantizerType::kPQ &&
        (config_.pq_m <= 0 || config_.pq_nbits <= 0 || dim % config_.pq_m != 0)) {
      return absl::InvalidArgumentError(
          "hnsw_index: AddChunks: PQ requires pq_m > 0, pq_nbits > 0, and "
          "dim % pq_m == 0");
    }
    if (config_.ivf_hnsw) {
      if (isGraphFree(config_.type) || config_.nlist < 0 || config_.nprobe < 0 ||
          (dim_ != 0 && dim_ != dim)) {
        return absl::InvalidArgumentError("invalid IVF configuration or dimension");
      }
    } else {
      switch (config_.type) {
        case QuantizerType::kOff:
          index_ = std::make_unique<faiss::IndexHNSWFlat>(dim, kM, ToFaissMetric(metric_));
          break;
        case QuantizerType::kSQ8:
          index_ = std::make_unique<faiss::IndexHNSWSQ>(dim, faiss::ScalarQuantizer::QT_8bit, kM,
                                                        ToFaissMetric(metric_));
          break;
        case QuantizerType::kSQBF16:
          index_ = std::make_unique<faiss::IndexHNSWSQ>(dim, faiss::ScalarQuantizer::QT_bf16, kM,
                                                        ToFaissMetric(metric_));
          break;
        case QuantizerType::kSQFP16:
          index_ = std::make_unique<faiss::IndexHNSWSQ>(dim, faiss::ScalarQuantizer::QT_fp16, kM,
                                                        ToFaissMetric(metric_));
          break;
        case QuantizerType::kPQ:
          index_ = std::make_unique<faiss::IndexHNSWPQ>(dim, config_.pq_m, kM, config_.pq_nbits,
                                                        ToFaissMetric(metric_));
          break;
        // Graph-free variants (§8.6a): same quantizers, no HNSW. They scan every
        // stored code per query, which is the point — the graph is what makes a
        // cold version expensive to build and to keep resident.
        case QuantizerType::kOffFlat:
          index_ = std::make_unique<faiss::IndexFlat>(dim, ToFaissMetric(metric_));
          break;
        case QuantizerType::kSQ8Flat:
          index_ = std::make_unique<faiss::IndexScalarQuantizer>(
              dim, faiss::ScalarQuantizer::QT_8bit, ToFaissMetric(metric_));
          break;
        case QuantizerType::kSQBF16Flat:
          index_ = std::make_unique<faiss::IndexScalarQuantizer>(
              dim, faiss::ScalarQuantizer::QT_bf16, ToFaissMetric(metric_));
          break;
        case QuantizerType::kSQFP16Flat:
          index_ = std::make_unique<faiss::IndexScalarQuantizer>(
              dim, faiss::ScalarQuantizer::QT_fp16, ToFaissMetric(metric_));
          break;
        case QuantizerType::kPQFlat:
          index_ = std::make_unique<faiss::IndexPQ>(dim, config_.pq_m, config_.pq_nbits,
                                                    ToFaissMetric(metric_));
          break;
      }
      // The tuning knobs exist only on HNSW indexes; a graph-free index has none
      // to tune.
    }
    if (auto* hnsw = dynamic_cast<faiss::IndexHNSW*>(index_.get()); hnsw != nullptr) {
      hnsw->hnsw.efConstruction = kEfConstruction;
      hnsw->hnsw.efSearch = kEfSearch;
    }
    dim_ = dim;
    // 新建索引 = 码本此刻（重新）训练出来 ⇒ 这是一条新的基线，Save 时写下去。
    baseline_pending_ = true;
    // Quantized variants are approximate coarse retrievers whose search
    // results need re-ranking against full-precision vectors (see
    // SearchWithRerank); Flat stays exact and single-stage. The graph-free
    // variants quantize the same way, so they rerank the same way.
    quantized_ = isQuantized(config_.type);
  } else if (dim != dim_) {
    return absl::InvalidArgumentError(
        "hnsw_index: AddChunks: dimension mismatch with existing index");
  }

  chunk_id_table_.Reserve(chunk_id_table_.Size() + chunks.size());

  std::vector<float> flat;
  flat.reserve(chunks.size() * static_cast<size_t>(dim));
  for (const auto& c : chunks) {
    // Chunk ids are content-addressed (SHA-256 of the chunk text plus the
    // embed config), so the same id always means the same vector: a chunk
    // that is already in the index is skipped rather than appended twice.
    // Duplicates reach this point through §8.6(c)'s pure-append reuse, where
    // the delta is a set difference (this version minus its parent) and the
    // base artifact may still hold a vector inherited from an ancestor —
    // e.g. delete a chunk, then add it back in a later version. Skipping
    // keeps the id table (and therefore the sidecar, and the memory estimate)
    // without double entries.
    if (!known_chunk_ids_.insert(c.chunk_id).second) {
      continue;
    }
    std::vector<float> v = c.vector;
    if (metric_ == MetricType::COSINE) {
      NormalizeInPlace(&v);
    }
    flat.insert(flat.end(), v.begin(), v.end());
    chunk_id_table_.PushBack(c.chunk_id);
  }

  const faiss::idx_t n = static_cast<faiss::idx_t>(flat.size() / static_cast<size_t>(dim));
  if (n == 0) {
    // Every chunk in this batch was already present (the dedup above exited
    // for all of them). Nothing to train or add.
    return absl::OkStatus();
  }
  if (!index_) {
    // Deduplication and normalization already happened across all RPCs.
    pending_.insert(pending_.end(), flat.begin(), flat.end());
    // Bound the prefix by centroid/codebook count. Without a hint, Save
    // computes the list count from the final deduplicated population.
    if (config_.expected_total > 0) {
      int lists = config_.nlist ? config_.nlist : AutoLists(config_.expected_total);
      int ksub =
          config_.type == QuantizerType::kPQ && config_.pq_nbits <= 16 ? 1 << config_.pq_nbits : 1;
      const auto target = std::min<int64_t>(config_.expected_total, 64LL * std::max(lists, ksub));
      if (static_cast<int64_t>(chunk_id_table_.Size()) >= target)
        return TrainIVF(lists);
    }
    return absl::OkStatus();
  }
  if (!index_->is_trained) {
    // Codebook / range training must happen before the first add. Train
    // once on this batch (Faiss samples internally when appropriate);
    // every later AddChunks batch only encodes against the trained
    // quantizer. Full-precision (Flat) indexes are always is_trained.
    //
    // PQ is the one quantizer whose codebook (2^pq_nbits centroids) puts a hard
    // floor under the training batch: faiss throws below it, so without this
    // pre-check every small PQ version would fail through the generic
    // exception path with nothing said about the floor. Checking it here names
    // the numbers the caller has to change, and leaves the tolerant
    // catch-all in FaissRejected for whatever faiss objects to next.
    if (config_.type == QuantizerType::kPQ || config_.type == QuantizerType::kPQFlat) {
      const int nbits = config_.pq_nbits;
      if (nbits > 0 && nbits < 31) {  // out-of-range nbits: faiss gets to speak
        const int64_t ksub = int64_t{1} << nbits;
        if (static_cast<int64_t>(n) < ksub) {
          return absl::InvalidArgumentError(
              "hnsw_index: AddChunks: PQ training needs at least 2^pq_nbits = " +
              std::to_string(ksub) + " vectors, but this version has " +
              std::to_string(static_cast<int64_t>(n)) +
              "; lower pq_nbits or pq_m, or use an untrained quantizer "
              "(SQ_BF16/SQ_FP16)");
        }
      }
    }
    index_->train(n, flat.data());
    // Subsequent AddChunks batches only encode against this first batch.
    trained_ntotal_ = n;
    appends_since_train_ = 0;
    baseline_pending_ = false;
  }
  index_->add(n, flat.data());
  return absl::OkStatus();
}

absl::StatusOr<std::vector<SearchResult>> HNSWVectorIndex::Search(const std::vector<float>& vector,
                                                                  int top_k) {
  std::shared_lock<std::shared_mutex> read_lock(state_mu_);
  if (state_ == LifecycleState::kEmpty) {
    return std::vector<SearchResult>{};  // nothing built/loaded: empty result
  }
  if (state_ == LifecycleState::kBuilding) {
    return absl::FailedPreconditionError(
        "hnsw_index: search: index is still building; not queryable yet");
  }
  return SearchTopN(vector, top_k);
}

absl::StatusOr<std::vector<SearchResult>> HNSWVectorIndex::SearchCandidates(
    const std::vector<float>& vector, int top_n) {
  std::shared_lock<std::shared_mutex> read_lock(state_mu_);
  if (state_ == LifecycleState::kEmpty) {
    return std::vector<SearchResult>{};
  }
  if (state_ == LifecycleState::kBuilding) {
    return absl::FailedPreconditionError(
        "hnsw_index: search: index is still building; not queryable yet");
  }
  return SearchTopN(vector, top_n);
}

absl::StatusOr<std::vector<SearchResult>> HNSWVectorIndex::SearchTopN(
    const std::vector<float>& vector, int top_n) {
  // Requires the caller to hold the shared lock (state_ == kReady).
  if (index_ == nullptr || index_->ntotal == 0) {
    return std::vector<SearchResult>{};
  }
  if (static_cast<int>(vector.size()) != dim_) {
    return absl::InvalidArgumentError(
        "hnsw_index: search: query vector dimension does not match index "
        "dimension");
  }
  if (top_n <= 0) {
    return std::vector<SearchResult>{};
  }
  if (top_n > kMaxSearchTopN) {
    // Clamped rather than refused: the caller asked for "many", and the answer it
    // gets is the most this index will produce at once.
    top_n = kMaxSearchTopN;
  }

  std::vector<float> query = vector;
  if (metric_ == MetricType::COSINE) {
    NormalizeInPlace(&query);
  }

  std::vector<float> distances(top_n);
  std::vector<faiss::idx_t> labels(top_n);
  index_->search(1, query.data(), top_n, distances.data(), labels.data());

  std::vector<SearchResult> results;
  results.reserve(top_n);
  for (int i = 0; i < top_n; ++i) {
    if (labels[i] < 0) {
      break;  // Faiss pads short result sets with -1; nothing more to read.
    }
    float score = distances[i];
    if (metric_ == MetricType::EUCLIDEAN) {
      // Faiss returns squared L2 distance; return negative L2
      // so "higher score = more similar" holds across all metrics, per
      // the convention documented on HNSWVectorIndex.
      score = -std::sqrt(std::max(score, 0.0f));
    }
    results.push_back(SearchResult{chunk_id_table_.Get(static_cast<size_t>(labels[i])), score});
  }
  return results;
}

absl::StatusOr<std::vector<SearchResult>> HNSWVectorIndex::SearchWithRerank(
    ChunkStorage* storage, const std::string& kb_id, const std::vector<float>& vector, int top_k,
    int candidate_n, const CancelCheck& cancelled) {
  // The shared lock is held for the WHOLE two-stage body, including the
  // rerank disk reads: a concurrent Reset/Load/Build (writers) cannot tear
  // the index away mid-search (docs/参考/历史/Stratum_设计文档v12.md 2.6).
  std::shared_lock<std::shared_mutex> read_lock(state_mu_);
  if (state_ == LifecycleState::kEmpty) {
    return std::vector<SearchResult>{};  // nothing built/loaded: empty result
  }
  if (state_ == LifecycleState::kBuilding) {
    return absl::FailedPreconditionError(
        "hnsw_index: search: index is still building; not queryable yet");
  }
  if (index_ == nullptr || index_->ntotal == 0) {
    return std::vector<SearchResult>{};
  }
  if (!quantized_) {
    if (cancelled && cancelled())
      return absl::CancelledError("cancelled before search");
    // Full-precision index: single-stage exact search, no disk reads.
    return SearchTopN(vector, top_k);
  }
  if (storage == nullptr) {
    return absl::FailedPreconditionError(
        "hnsw_index: SearchWithRerank: quantized index requires a "
        "ChunkStorage to read full-precision vectors");
  }
  if (top_k <= 0) {
    return std::vector<SearchResult>{};
  }
  // Seam 1, before the coarse pass: a caller that is already gone costs nothing
  // here, and everything below it is the part worth not doing (see CancelCheck).
  if (cancelled && cancelled()) {
    return absl::CancelledError(
        "hnsw_index: SearchWithRerank: caller cancelled before the coarse pass");
  }

  // Stage 1: coarse candidates from the in-memory quantized index.
  // (Directly calls SearchTopN — the lock-free core — instead of the
  // public SearchCandidates, which would try to take the shared lock
  // again; std::shared_mutex is not reentrant.)
  auto candidates_or = SearchTopN(vector, candidate_n);
  if (!candidates_or.ok()) {
    return candidates_or.status();
  }
  const auto& candidates = candidates_or.value();
  if (candidates.empty()) {
    return std::vector<SearchResult>{};
  }
  // Seam 2, between the coarse pass and the disk read: this is the seam that
  // matters. The read below is a single multi-get of up to candidate_n
  // full-precision vectors (tens of MB at 768 dims), and it cannot be
  // interrupted once started — so the question has to be asked before it starts.
  if (cancelled && cancelled()) {
    return absl::CancelledError(
        "hnsw_index: SearchWithRerank: caller cancelled before reading "
        "candidate vectors from the chunk store");
  }

  // Stage 2: read the candidates' full-precision vectors from the chunk
  // store, keyed by the Go-side (kb_id, chunk_id) encoding.
  std::vector<std::string> keys;
  keys.reserve(candidates.size());
  for (const auto& c : candidates) {
    keys.push_back(EncodeKey(kb_id, c.chunk_id));
  }
  auto read_or = storage->ReadMulti(keys);
  if (!read_or.ok()) {
    return read_or.status();
  }
  const auto& read = read_or.value();
  if (read.found.empty()) {
    return std::vector<SearchResult>{};
  }
  // Seam 3, after the read finished: the vectors are in memory, so the
  // re-scoring could be finished cheaply — but "cheap" is not the caller's
  // question. A cancelled caller wants nothing back, and abandoning here keeps
  // the promise that a cancelled call stops at the next seam.
  if (cancelled && cancelled()) {
    return absl::CancelledError(
        "hnsw_index: SearchWithRerank: caller cancelled after reading "
        "candidate vectors from the chunk store");
  }

  // Stage 3: exact re-score of the candidates whose vectors were found;
  // missing keys are skipped (defensive; see docs/参考/历史/Stratum_设计文档v12.md 2.3.3).
  //
  // Re-checked every kCancelCheckStride candidates rather than every one: this
  // loop is arithmetic over vectors already in memory (microseconds for a
  // candidate set this size), so the check is not there to cut the loop short so
  // much as to keep the seam honest for a very large candidate_n on a slow
  // machine.
  std::vector<std::pair<float, std::string>> scored;  // (score, chunk_id)
  scored.reserve(candidates.size());
  for (size_t i = 0; i < candidates.size(); ++i) {
    if (cancelled && (i % kCancelCheckStride) == 0 && i > 0 && cancelled()) {
      return absl::CancelledError(
          "hnsw_index: SearchWithRerank: caller cancelled while re-scoring "
          "candidates");
    }
    auto it = read.found.find(keys[i]);
    if (it == read.found.end()) {
      continue;
    }
    scored.emplace_back(ExactScore(vector, it->second), candidates[i].chunk_id);
  }
  if (scored.empty()) {
    return std::vector<SearchResult>{};
  }

  const size_t keep = std::min<size_t>(scored.size(), static_cast<size_t>(top_k));
  std::partial_sort(scored.begin(), scored.begin() + keep, scored.end(),
                    [](const auto& a, const auto& b) { return a.first > b.first; });

  std::vector<SearchResult> results;
  results.reserve(keep);
  for (size_t i = 0; i < keep; ++i) {
    results.push_back(SearchResult{scored[i].second, scored[i].first});
  }
  return results;
}

float HNSWVectorIndex::ExactScore(const std::vector<float>& query,
                                  const std::vector<float>& stored) const {
  double acc = 0;
  switch (metric_) {
    case MetricType::EUCLIDEAN: {
      double sq = 0;
      for (size_t i = 0; i < stored.size() && i < query.size(); ++i) {
        double d = static_cast<double>(query[i]) - stored[i];
        sq += d * d;
      }
      return static_cast<float>(-std::sqrt(sq));  // negate: higher = more similar
    }
    case MetricType::COSINE: {
      // Cosine of the raw vectors; equivalent to inner product over
      // L2-normalized vectors (matches how the index was built).
      double dot = 0, norm_q = 0, norm_s = 0;
      for (size_t i = 0; i < stored.size() && i < query.size(); ++i) {
        dot += static_cast<double>(query[i]) * stored[i];
        norm_q += static_cast<double>(query[i]) * query[i];
        norm_s += static_cast<double>(stored[i]) * stored[i];
      }
      if (norm_q == 0 || norm_s == 0) {
        return 0.0f;
      }
      return static_cast<float>(dot / (std::sqrt(norm_q) * std::sqrt(norm_s)));
    }
    case MetricType::INNER_PRODUCT: {
      for (size_t i = 0; i < stored.size() && i < query.size(); ++i) {
        acc += static_cast<double>(query[i]) * stored[i];
      }
      return static_cast<float>(acc);
    }
  }
  return 0.0f;
}

absl::Status HNSWVectorIndex::TrainIVF(int hint) {
  // A failed training prefix cannot be published or extended. Release it
  // even if the caller loses the RPC response and never sends Drop.
  absl::Status status;
  try {
    status = TrainIVFLocked(hint);
  } catch (const std::exception& e) {
    status = FaissRejected("TrainIVF", e);
  }
  if (!status.ok()) {
    ResetLocked();
    state_ = LifecycleState::kEmpty;
  }
  return status;
}

absl::Status HNSWVectorIndex::TrainIVFLocked(int hint) {
  const auto n = static_cast<faiss::idx_t>(chunk_id_table_.Size());
  const int lists = config_.nlist ? config_.nlist : (hint ? hint : AutoLists(n));
  if (lists < 1 || lists > n / 39 || (config_.nlist == 0 && lists < 64)) {
    return absl::InvalidArgumentError(
        "IVF training needs 39 samples per list (auto minimum 64 lists)");
  }
  const auto metric = ToFaissMetric(metric_);
  auto coarse = std::make_unique<faiss::IndexHNSWFlat>(dim_, kM, metric);
  coarse->hnsw.efConstruction = kEfConstruction;
  coarse->hnsw.efSearch = kEfSearch;
  std::unique_ptr<faiss::IndexIVF> ivf;
  using SQ = faiss::ScalarQuantizer;
  switch (config_.type) {
    case QuantizerType::kOff:
      ivf = std::make_unique<faiss::IndexIVFFlat>(coarse.get(), dim_, lists, metric);
      break;
    case QuantizerType::kPQ:
      if (config_.pq_nbits > 16 || n < (1LL << config_.pq_nbits))
        return absl::InvalidArgumentError("invalid IVF-PQ bits or insufficient samples");
      ivf = std::make_unique<faiss::IndexIVFPQ>(coarse.get(), dim_, lists, config_.pq_m,
                                                config_.pq_nbits, metric);
      break;
    default: {
      const auto qt = config_.type == QuantizerType::kSQ8
                          ? SQ::QT_8bit
                          : (config_.type == QuantizerType::kSQFP16 ? SQ::QT_fp16 : SQ::QT_bf16);
      ivf = std::make_unique<faiss::IndexIVFScalarQuantizer>(coarse.get(), dim_, lists, qt, metric);
    }
  }
  ivf->own_fields = true;
  ivf->quantizer = coarse.release();
  ivf->nprobe =
      std::min(lists, config_.nprobe > 0 ? config_.nprobe : std::clamp(lists / 16, 8, 128));
  // Train with batched exact assignments; build the centroid graph only once.
  faiss::IndexFlat assignment(dim_, metric);
  ivf->clustering_index = &assignment;
  ivf->train(n, pending_.data());
  ivf->clustering_index = nullptr;
  ivf->add(n, pending_.data());
  index_ = std::move(ivf);
  // Later batches grow the index without retraining the centroids.
  trained_ntotal_ = n;
  appends_since_train_ = 0;
  baseline_pending_ = false;
  std::vector<float>().swap(pending_);
  return absl::OkStatus();
}

bool HNSWVectorIndex::IsGraphFreeLocked() const {
  // IVF has a graph over centroids. Only IndexFlatCodes is graph-free.
  // Save only reaches here with index_ != nullptr.
  return dynamic_cast<faiss::IndexFlatCodes*>(index_.get()) != nullptr;
}

absl::Status HNSWVectorIndex::Save(const std::string& path) {
  std::lock_guard<std::shared_mutex> write_lock(state_mu_);
  if (!pending_.empty()) {
    try {
      auto st = TrainIVF();
      if (!st.ok())
        return st;
    } catch (const std::exception& e) {
      return FaissRejected("Save", e);
    }
  }
  if (index_ == nullptr) {
    return absl::FailedPreconditionError("hnsw_index: Save: no index has been built or loaded");
  }

  // Remove geometric growth slack before charging the sealed resident index.
  if (auto* ivf = dynamic_cast<faiss::IndexIVF*>(index_.get())) {
    auto& lists = dynamic_cast<faiss::ArrayInvertedLists&>(*ivf->invlists);
    for (auto& codes : lists.codes) codes.shrink_to_fit();
    for (auto& ids : lists.ids) ids.shrink_to_fit();
  }
  const std::string index_tmp = path + ".tmp";
  const std::string ids_path = path + ".ids";
  const std::string ids_tmp = ids_path + ".tmp";
  auto cleanup_tmp = [&] {
    std::remove(index_tmp.c_str());
    std::remove(ids_tmp.c_str());
  };

  // Both files are written to temporary paths and only then renamed into
  // place: a crash or a write failure can therefore never leave a torn index
  // (or half-written sidecar) at the live path — readers observe either the
  // previous complete pair or the new one.
  faiss::write_index(index_.get(), index_tmp.c_str());

  // Checksum the freshly written index. The value travels in the sidecar and
  // is re-checked on Load, which is what turns a torn file, a half-applied
  // update (new index + stale sidecar) or a corrupted copy between nodes
  // into a loud error instead of silently wrong search results.
  auto crc_or = Crc32OfFile(index_tmp);
  if (!crc_or.ok()) {
    cleanup_tmp();
    return crc_or.status();
  }

  {
    // Sidecar: id_to_chunk_id_, one chunk_id per line in Faiss insertion
    // order (== array index order), since Faiss's own serialization format
    // has no concept of our string chunk_id. The magic first line marks the
    // checked format; legacy sidecars (bare dimension first) still load.
    std::ofstream sidecar(ids_tmp, std::ios::trunc);
    if (!sidecar) {
      cleanup_tmp();
      return absl::InternalError("hnsw_index: Save: could not open sidecar file " + ids_tmp);
    }
    sidecar << kSidecarMagic << "\n";
    sidecar << dim_ << "\n";
    sidecar << static_cast<int>(metric_) << "\n";
    sidecar << *crc_or << "\n";
    // §8.6a: record the shape this artifact holds, judged from index_'s real
    // type rather than config_ (after a Load the config is the caller's
    // request, not what the file contains). It goes BEFORE the chunk ids so a
    // reader meets it in a fixed place; the reader below matches it by prefix,
    // so a sidecar that lacks it (written before §8.6a) still reads correctly.
    sidecar << (dynamic_cast<faiss::IndexIVF*>(index_.get()) ? "shape ivf_hnsw"
                : IsGraphFreeLocked()                        ? "graph_free 1"
                                                             : "graph_free 0")
            << "\n";
    // §3: the codebook baseline. Same placement and matching rules as the shape
    // line — before the chunk ids, read by prefix, absent in older sidecars.
    int64_t out_ntotal = trained_ntotal_;
    int64_t out_appends = appends_since_train_;
    if (baseline_pending_) {
      // 新建索引 ⇒ 码本就是拿这批内容（重新）训出来的：这是新基线。
      out_ntotal = index_->ntotal;
      out_appends = 0;
    } else if (loaded_for_append_ && out_ntotal > 0) {
      // 追加复用改不了码本 ⇒ 基线原样继承，只有复用计数往前走一格。
      out_appends += 1;
    }
    // out_ntotal == 0（未知）时如实写成未知，**不**回填成 index_->ntotal：
    // 回填等于宣称"刚训过"，会让整个机制静默失效。
    sidecar << kTrainedPrefix << out_ntotal << " " << out_appends << "\n";
    for (size_t i = 0; i < chunk_id_table_.Size(); ++i) {
      sidecar << chunk_id_table_.Get(i) << "\n";
    }
    if (!sidecar.good()) {
      sidecar.close();
      cleanup_tmp();
      return absl::InternalError("hnsw_index: Save: error writing sidecar file " + ids_tmp);
    }
    sidecar.close();  // flush before fsync
  }

  if (auto st = FsyncPath(index_tmp); !st.ok()) {
    cleanup_tmp();
    return st;
  }
  if (auto st = FsyncPath(ids_tmp); !st.ok()) {
    cleanup_tmp();
    return st;
  }

  // rename(2) is atomic within a filesystem. The index file goes first: if
  // the process dies between the two renames, the stale sidecar's checksum
  // no longer matches the new index and Load rejects the pair rather than
  // pairing mismatched files silently.
  if (std::rename(index_tmp.c_str(), path.c_str()) != 0) {
    cleanup_tmp();
    return absl::InternalError("hnsw_index: Save: rename into place failed: " + path);
  }
  if (std::rename(ids_tmp.c_str(), ids_path.c_str()) != 0) {
    std::remove(ids_tmp.c_str());
    return absl::InternalError("hnsw_index: Save: rename of sidecar failed: " + ids_path);
  }
  if (auto st = FsyncPath(ParentDirOf(path)); !st.ok()) {
    return st;
  }

  // Save seals the build: BUILDING -> READY (docs/参考/历史/Stratum_设计文档v12.md 2.6).
  // Release build-only deduplication hash table so steady-state read-only
  // indexes do not retain ~150 B/chunk of unused heap buckets.
  state_ = LifecycleState::kReady;
  std::unordered_set<std::string>().swap(known_chunk_ids_);
  return absl::OkStatus();
}

absl::Status HNSWVectorIndex::Load(const std::string& path, std::optional<MetricType> expected) {
  std::lock_guard<std::shared_mutex> write_lock(state_mu_);
  if (state_ == LifecycleState::kBuilding) {
    return absl::FailedPreconditionError(
        "hnsw_index: Load: cannot load while the index is building; Reset "
        "first");
  }
  return LoadLocked(path, "Load", LifecycleState::kReady, expected);
}

absl::Status HNSWVectorIndex::LoadForAppend(const std::string& path,
                                            std::optional<MetricType> expected) {
  std::lock_guard<std::shared_mutex> write_lock(state_mu_);
  if (state_ == LifecycleState::kBuilding) {
    return absl::FailedPreconditionError(
        "hnsw_index: LoadForAppend: cannot load while the index is building; "
        "Reset first");
  }
  // Same read, different final state: the build stays open so AddChunks can
  // extend it (§8.6c pure-append reuse). Save is what seals it afterwards.
  return LoadLocked(path, "LoadForAppend", LifecycleState::kBuilding, expected);
}

// LoadLocked is the shared body of Load and LoadForAppend: it reads path and
// its .ids sidecar into this index and leaves it in final_state — READY for a
// finished artifact, BUILDING for a build that will keep appending. Callers
// must hold state_mu_ exclusively.
absl::Status HNSWVectorIndex::LoadLocked(const std::string& path, const char* op,
                                         LifecycleState final_state,
                                         std::optional<MetricType> expected) {
  const std::string pre = std::string("hnsw_index: ") + op + ": ";

  std::ifstream sidecar(path + ".ids");
  if (!sidecar) {
    return absl::NotFoundError(pre + "sidecar file not found: " + path + ".ids");
  }

  std::string first_line;
  if (!std::getline(sidecar, first_line)) {
    return absl::InternalError(pre + "sidecar file is empty: " + path + ".ids");
  }

  int dim = 0;
  int metric_int = 0;
  uint32_t want_crc = 0;
  bool checksummed = false;
  if (first_line == kSidecarMagic) {
    checksummed = true;
    if (!(sidecar >> dim >> metric_int >> want_crc)) {
      return absl::InternalError(pre + "malformed sidecar header: " + path + ".ids");
    }
  } else {
    // Legacy sidecar (written before the atomic + checksummed path): the
    // first line is the bare dimension and no checksum was recorded.
    try {
      dim = std::stoi(first_line);
    } catch (const std::exception&) {
      return absl::InternalError(pre + "malformed sidecar dimension: " + path + ".ids");
    }
    if (!(sidecar >> metric_int)) {
      return absl::InternalError(pre + "malformed sidecar metric: " + path + ".ids");
    }
  }
  if (metric_int < static_cast<int>(MetricType::COSINE) ||
      metric_int > static_cast<int>(MetricType::INNER_PRODUCT) ||
      (expected && metric_int != static_cast<int>(*expected))) {
    return absl::FailedPreconditionError(pre + "snapshot metric mismatch");
  }
  sidecar.ignore();  // consume the trailing newline before reading chunk_id lines

  // §8.6a: the shape line sits between the header and the chunk ids. A sidecar
  // written before it existed has a chunk id there instead (a 64-char hex
  // string), so the line is recognized by its prefix and otherwise kept as an
  // id. Only the checksummed format ever carries it.
  bool has_shape = false;
  bool sidecar_ivf = false;
  bool sidecar_graph_free = false;

  // §3 码本基线。早于本机制写下的产物没有这一行，has_trained 就保持 false ——
  // Go 侧据此把基线当成"未知"并 fail-safe 重建一次，而不是去信一个没读到过的数。
  bool has_trained = false;
  int64_t sidecar_trained_ntotal = 0;
  int64_t sidecar_trained_appends = 0;

  std::vector<std::string> ids;
  std::string line;
  while (std::getline(sidecar, line)) {
    if (line.empty()) {
      continue;
    }
    if (checksummed && !has_shape && line == "shape ivf_hnsw") {
      has_shape = sidecar_ivf = true;
      continue;
    }
    if (checksummed && !has_shape && line.rfind(kShapePrefix, 0) == 0) {
      has_shape = true;
      sidecar_graph_free = (line == "graph_free 1");
      continue;
    }
    // 两个守卫都不是装饰：`checksummed` 把老 sidecar 的首行（裸 dimension）
    // 挡在这个分支之外，而末尾的 `continue` 才是关键 —— 没有它，这一行会被
    // 下面的 ids.push_back 当成 chunk id 吃掉，直接破坏 id 表。
    if (checksummed && !has_trained && line.rfind(kTrainedPrefix, 0) == 0) {
      const std::string rest = line.substr(sizeof(kTrainedPrefix) - 1);
      long long ntotal = 0;
      long long appends = 0;
      if (std::sscanf(rest.c_str(), "%lld %lld", &ntotal, &appends) == 2 && ntotal >= 0 &&
          appends >= 0) {
        sidecar_trained_ntotal = static_cast<int64_t>(ntotal);
        sidecar_trained_appends = static_cast<int64_t>(appends);
        has_trained = true;
      }
      // 解析失败就保持"未知"：让 Go 侧多重建一次是可恢复的；猜一个值则会
      // 静默把整个机制关掉。
      continue;
    }
    ids.push_back(line);
  }

  // Verify the index file before handing it to Faiss. This is the only check
  // that catches a torn/truncated file, or an index that does not belong with
  // this sidecar (e.g. a crash between the two renames in Save).
  if (checksummed) {
    auto crc_or = Crc32OfFile(path);
    if (!crc_or.ok()) {
      return crc_or.status();
    }
    if (*crc_or != want_crc) {
      return absl::InternalError(pre + "index file checksum mismatch for " + path +
                                 " (sidecar records " + std::to_string(want_crc) + ", computed " +
                                 std::to_string(*crc_or) + ")");
    }
  }

  faiss::Index* raw = faiss::read_index(path.c_str());
  if (raw == nullptr) {
    return absl::InternalError(pre + "faiss::read_index returned null for " + path);
  }
  // Any faiss::Index is accepted: the file is self-describing, and since
  // §8.6a it may hold a graph-free variant that is not HNSW at all. Rejecting
  // non-HNSW here would make a distributed cold index unloadable.
  //
  // The sidecar and the index must describe the same vectors: otherwise chunk
  // ids would be mapped onto the wrong positions and every hit would name the
  // wrong chunk.
  if (raw->metric_type != ToFaissMetric(static_cast<MetricType>(metric_int))) {
    delete raw;
    return absl::InternalError(pre + "Faiss metric disagrees with sidecar");
  }
  if (static_cast<size_t>(raw->ntotal) != ids.size()) {
    const size_t listed = ids.size();
    const int64_t ntotal = static_cast<int64_t>(raw->ntotal);
    delete raw;
    return absl::InternalError(pre + "sidecar lists " + std::to_string(listed) +
                               " chunk ids but the index holds " + std::to_string(ntotal) + ": " +
                               path);
  }

  // The sidecar and the index must agree on the dimension as well, and this one is
  // a memory-safety check rather than a bookkeeping one (M5 of
  // docs/参考/code-review-2026-09-24.md): SearchTopN checks the QUERY vector against
  // dim_, then hands it to Faiss as an array of raw->d floats. A sidecar whose dim
  // is SMALLER than the index's — torn, hand-edited, or simply not this file's
  // (the artifact CRC covers the index file, never the sidecar) — passes that check
  // and turns every search into an out-of-bounds read of the caller's buffer.
  if (raw->d > 0 && static_cast<int64_t>(raw->d) != static_cast<int64_t>(dim)) {
    const int64_t file_dim = static_cast<int64_t>(raw->d);
    delete raw;
    return absl::InternalError(pre + "sidecar records dimension " + std::to_string(dim) +
                               " but the index was built with " + std::to_string(file_dim) + ": " +
                               path);
  }

  // The sidecar and the index must agree on the shape as well as on the vector
  // count: a pair that disagrees does not belong together — the same class of
  // failure the checksum catches — and silently serving the other shape is
  // worse than refusing to load. Sidecars that predate the line are skipped.
  if (const auto* ivf = dynamic_cast<faiss::IndexIVF*>(raw);
      ivf && (!dynamic_cast<faiss::IndexHNSWFlat*>(ivf->quantizer) ||
              !dynamic_cast<faiss::ArrayInvertedLists*>(ivf->invlists))) {
    delete raw;
    return absl::InvalidArgumentError(pre + "unsupported IVF storage or coarse quantizer");
  }
  if (has_shape) {
    const bool file_graph_free = dynamic_cast<faiss::IndexFlatCodes*>(raw) != nullptr;
    if ((dynamic_cast<faiss::IndexIVF*>(raw) != nullptr) != sidecar_ivf) {
      delete raw;
      return absl::InternalError(pre + "IVF shape mismatch");
    }
    if (file_graph_free != sidecar_graph_free) {
      delete raw;
      return absl::InternalError(
          pre + "sidecar records graph_free=" + std::to_string(sidecar_graph_free ? 1 : 0) +
          " but the index file holds the other shape: " + path);
    }
  }

  std::vector<float>().swap(pending_);
  index_.reset(raw);
  dim_ = dim;
  metric_ = static_cast<MetricType>(metric_int);
  SetChunkIDTable(ids, final_state == LifecycleState::kBuilding);
  // The on-disk file is self-describing: restore the runtime retrieval
  // mode from the actual stored type rather than from config_, so legacy
  // Flat files keep working and quantized files behave as coarse
  // retrievers regardless of the in-memory config.
  quantized_ = (dynamic_cast<faiss::IndexIVFScalarQuantizer*>(raw) != nullptr ||
                dynamic_cast<faiss::IndexIVFPQ*>(raw) != nullptr ||
                dynamic_cast<faiss::IndexHNSWSQ*>(raw) != nullptr ||
                dynamic_cast<faiss::IndexHNSWPQ*>(raw) != nullptr ||
                dynamic_cast<faiss::IndexScalarQuantizer*>(raw) != nullptr ||
                dynamic_cast<faiss::IndexPQ*>(raw) != nullptr);
  // 码本基线随文件继承：读到什么就是什么；没有这一行（早于本机制的产物）就保持
  // 0 = 未知，Go 侧读到未知会 fail-safe 全量重建一次，重建后基线自然补上。
  trained_ntotal_ = has_trained ? sidecar_trained_ntotal : 0;
  appends_since_train_ = has_trained ? sidecar_trained_appends : 0;
  baseline_pending_ = false;
  // LoadForAppend 之后还会继续追加：码本没变，但这次追加要让计数 +1。
  loaded_for_append_ = (final_state == LifecycleState::kBuilding);
  state_ = final_state;
  return absl::OkStatus();
}

absl::Status HNSWVectorIndex::Reset() {
  std::lock_guard<std::shared_mutex> write_lock(state_mu_);
  ResetLocked();
  state_ = LifecycleState::kEmpty;
  return absl::OkStatus();
}

void HNSWVectorIndex::ResetLocked() {
  std::vector<float>().swap(pending_);
  index_.reset();
  ResetChunkIDTable();
  dim_ = 0;
  quantized_ = false;
  trained_ntotal_ = 0;
  appends_since_train_ = 0;
  baseline_pending_ = false;
  loaded_for_append_ = false;
}

void HNSWVectorIndex::ResetChunkIDTable() {
  chunk_id_table_.Clear();
  std::unordered_set<std::string>().swap(known_chunk_ids_);
}

void HNSWVectorIndex::SetChunkIDTable(const std::vector<std::string>& chunk_ids,
                                      bool build_known_set) {
  chunk_id_table_.Clear();
  chunk_id_table_.Reserve(chunk_ids.size());
  for (const auto& chunk_id : chunk_ids) {
    chunk_id_table_.PushBack(chunk_id);
  }
  std::unordered_set<std::string>().swap(known_chunk_ids_);
  if (!build_known_set) {
    return;
  }
  known_chunk_ids_.reserve(chunk_ids.size());
  // Deliberately plain inserts, not insert(begin, end): a legacy artifact can
  // list the same chunk twice, and the mirror must still answer "yes, present"
  // for it (the vector count and the id table keep those duplicates).
  for (const auto& chunk_id : chunk_ids) {
    known_chunk_ids_.insert(chunk_id);
  }
}

int64_t HNSWVectorIndex::SideTableMemoryBytes() const {
  std::shared_lock<std::shared_mutex> read_lock(state_mu_);
  return chunk_id_table_.MemoryBytes();
}

size_t HNSWVectorIndex::KnownChunkIDCount() const {
  std::shared_lock<std::shared_mutex> read_lock(state_mu_);
  return known_chunk_ids_.size();
}

int64_t HNSWVectorIndex::EstimatedMemoryBytes() const {
  std::shared_lock<std::shared_mutex> read_lock(state_mu_);
  if (index_ == nullptr) {
    return pending_.capacity() * sizeof(float) + chunk_id_table_.MemoryBytes();
  }
  const faiss::idx_t n = index_->ntotal;
  if (const auto* ivf = dynamic_cast<const faiss::IndexIVF*>(index_.get())) {
    const auto& graph = dynamic_cast<const faiss::IndexHNSW&>(*ivf->quantizer).hnsw;
    size_t bytes = chunk_id_table_.MemoryBytes() + ivf->nlist * dim_ * sizeof(float) +
                   graph.neighbors.capacity() * sizeof(int32_t) +
                   graph.levels.capacity() * sizeof(int) +
                   graph.offsets.capacity() * sizeof(size_t);
    if (const auto* lists = dynamic_cast<const faiss::ArrayInvertedLists*>(ivf->invlists)) {
      for (size_t i = 0; i < ivf->nlist; ++i)
        bytes += sizeof(std::vector<uint8_t>) + sizeof(std::vector<faiss::idx_t>) +
                 lists->codes[i].capacity() + lists->ids[i].capacity() * sizeof(faiss::idx_t);
    } else {
      bytes += n * (ivf->code_size + sizeof(faiss::idx_t));
    }
    if (const auto* pq = dynamic_cast<const faiss::IndexIVFPQ*>(ivf))
      bytes += (pq->pq.centroids.size() + pq->precomputed_table.size()) * sizeof(float);
    if (const auto* sq = dynamic_cast<const faiss::IndexIVFScalarQuantizer*>(ivf))
      bytes += sq->sq.trained.size() * sizeof(float);
    return static_cast<int64_t>(bytes);
  }
  if (n <= 0) {
    return 0;
  }

  // Payload: quantized indexes report their code size, full-precision ones
  // the float32 vectors. The two graph-free variants (§8.6a) hold the codes
  // directly (IndexScalarQuantizer / IndexPQ), while their graphed twins
  // keep them behind a storage member — hence the four cases.
  int64_t payload = 0;
  if (const auto* sq = dynamic_cast<const faiss::IndexHNSWSQ*>(index_.get())) {
    const auto* storage = dynamic_cast<const faiss::IndexScalarQuantizer*>(sq->storage);
    if (storage != nullptr) {
      payload = static_cast<int64_t>(n) * storage->code_size;
    }
  } else if (const auto* pq = dynamic_cast<const faiss::IndexHNSWPQ*>(index_.get())) {
    const auto* storage = dynamic_cast<const faiss::IndexPQ*>(pq->storage);
    if (storage != nullptr) {
      payload = static_cast<int64_t>(n) * storage->code_size;
    }
  } else if (const auto* flat_sq = dynamic_cast<const faiss::IndexScalarQuantizer*>(index_.get())) {
    payload = static_cast<int64_t>(n) * flat_sq->code_size;
  } else if (const auto* flat_pq = dynamic_cast<const faiss::IndexPQ*>(index_.get())) {
    payload = static_cast<int64_t>(n) * flat_pq->code_size;
  } else {
    // IndexHNSWFlat / IndexFlat (unquantized): float32 payload.
    payload = static_cast<int64_t>(n) * dim_ * sizeof(float);
  }

  const int64_t side_table = chunk_id_table_.MemoryBytes();

  // The graph exists only in the graphed shapes. A graph-free index (§8.6a's
  // *_FLAT) is the same quantizer without the graph, so charging it the
  // graph term would overstate exactly the cost the reshape removed — and
  // the Go IndexManager's byte budget reads this number to decide what to
  // evict. Decide from the resident object rather than from config_: after a
  // Load, the object's configuration and the file's shape need not agree.
  if (dynamic_cast<const faiss::IndexHNSW*>(index_.get()) == nullptr) {
    return payload + side_table;
  }

  // HNSW level-0 neighbor lists average ~2*M entries of storage_idx_t
  // (int32) per node, plus per-node vector/list overhead (~16B). Upper
  // levels add a small, bounded share on top of the level-0 estimate.
  const int64_t graph =
      static_cast<int64_t>(n) * (2LL * kM * static_cast<int64_t>(sizeof(int32_t)) + 16);
  return payload + graph + side_table;
}

bool HNSWVectorIndex::MatchesConfig(const QuantizerConfig& config) const {
  // config_ is set at construction and never mutated, so no lock is needed.
  return config_.type == config.type && config_.pq_m == config.pq_m &&
         config_.pq_nbits == config.pq_nbits && config_.ivf_hnsw == config.ivf_hnsw &&
         config_.nlist == config.nlist && config_.nprobe == config.nprobe &&
         config_.expected_total == config.expected_total;
}

int64_t HNSWVectorIndex::TotalVectors() const {
  std::shared_lock<std::shared_mutex> read_lock(state_mu_);
  if (index_ == nullptr) {
    return static_cast<int64_t>(chunk_id_table_.Size());
  }
  return static_cast<int64_t>(index_->ntotal);
}

absl::StatusOr<size_t> HNSWVectorIndex::RemoveChunks(const std::vector<std::string>& chunk_ids) {
  std::lock_guard<std::shared_mutex> write_lock(state_mu_);
  if (index_ == nullptr) {
    return absl::FailedPreconditionError(
        "hnsw_index: RemoveChunks: no index has been built or loaded");
  }
  if (state_ != LifecycleState::kBuilding) {
    // Same discipline as AddChunks: Save seals the build, and a sealed index
    // is what queries read. Modifying it would need a reopen (LoadForAppend),
    // which is exactly how §8.6(c) uses this.
    return absl::FailedPreconditionError(
        "hnsw_index: RemoveChunks: the index is sealed (READY); reopen it with "
        "LoadForAppend before removing vectors");
  }
  if (dynamic_cast<faiss::IndexHNSW*>(index_.get()) != nullptr) {
    // faiss does not implement remove_ids for HNSW (it would have to repair
    // the neighbour lists). Flat and IVF can both compact. Checked before calling so we surface a
    // status instead of an exception crossing the gRPC boundary.
    return absl::FailedPreconditionError(
        "hnsw_index: RemoveChunks: HNSW indexes cannot remove vectors; rebuild "
        "instead");
  }
  if (chunk_ids.empty()) {
    return static_cast<size_t>(0);
  }

  // Every position whose chunk was requested, not just the first one: an
  // artifact written before the append path deduplicated ids can hold the same
  // chunk more than once, and "remove this chunk" has to mean all of its
  // vectors. The survivors are collected in the same pass, which is also the
  // order IndexFlatCodes::remove_ids compacts them into.
  const std::unordered_set<std::string> wanted(chunk_ids.begin(), chunk_ids.end());
  std::vector<faiss::idx_t> ids;
  std::vector<std::string> kept;
  const size_t total = chunk_id_table_.Size();
  kept.reserve(total);
  for (size_t i = 0; i < total; ++i) {
    std::string id = chunk_id_table_.Get(i);
    if (wanted.find(id) != wanted.end()) {
      ids.push_back(static_cast<faiss::idx_t>(i));
    } else {
      kept.push_back(std::move(id));
    }
  }
  if (ids.empty()) {
    return static_cast<size_t>(0);
  }

  faiss::IDSelectorBatch selector(ids.size(), ids.data());
  const size_t removed = index_->remove_ids(selector);
  if (auto* ivf = dynamic_cast<faiss::IndexIVF*>(index_.get())) {
    // IVF swaps within buckets but preserves labels. Densify before the next
    // implicit add (which starts at ntotal), keeping side-table order stable.
    auto& lists = dynamic_cast<faiss::ArrayInvertedLists&>(*ivf->invlists);
    std::vector<faiss::idx_t> remap(total);
    faiss::idx_t next = 0;
    for (size_t i = 0; i < total; ++i)
      if (!selector.is_member(i))
        remap[i] = next++;
    for (auto& bucket : lists.ids)
      for (auto& label : bucket) label = remap.at(label);
  }

  // After compaction or relabeling, survivors shifted down and their
  // positions are now 0..ntotal-1 in the original order — which is exactly the
  // order `kept` was built in, so the chunk-id table (and the set that mirrors
  // it) can simply be swapped in.
  SetChunkIDTable(kept, true);
  return removed;
}

LifecycleState HNSWVectorIndex::state() const {
  std::shared_lock<std::shared_mutex> read_lock(state_mu_);
  return state_;
}

}  // namespace vecstore
}  // namespace stratum
