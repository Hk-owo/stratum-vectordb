#include "vecstore/src/grpc_service.h"

#include <sys/stat.h>

#include <algorithm>
#include <cstdlib>
#include <filesystem>
#include <functional>
#include <memory>
#include <string>
#include <system_error>
#include <utility>
#include <vector>

#include "absl/status/status.h"
#include "absl/status/statusor.h"
#include "grpc/grpc.h"
#include "grpcpp/grpcpp.h"
#include "vecstore.grpc.pb.h"
#include "vecstore/include/key_codec.h"
#include "vecstore/include/types.h"
#include "vecstore/src/hnsw_index.h"

namespace stratum {
namespace vecstore {

namespace {

// NormalizeIndexDirs turns configured directory names into the absolute, cleaned
// forms IndexPathAllowed compares against.
//
// weak_canonical resolves symlinks in the part of the path that exists, so a
// configuration that names a symlinked directory still matches the paths the Go side
// builds from it. A path that does not exist yet falls back to absolute+clean.
std::vector<std::string> NormalizeIndexDirs(const std::vector<std::string>& dirs) {
  std::vector<std::string> out;
  out.reserve(dirs.size());
  for (const auto& dir : dirs) {
    if (dir.empty()) {
      continue;
    }
    std::error_code ec;
    std::filesystem::path p = std::filesystem::weakly_canonical(dir, ec);
    if (ec) {
      p = std::filesystem::absolute(dir, ec);
    }
    if (p.empty()) {
      continue;
    }
    out.push_back(p.lexically_normal().string());
  }
  return out;
}

// ToGrpcStatus converts an absl::Status into the equivalent grpc::Status,
// preserving the NotFound / InvalidArgument distinctions callers rely on.
// This is the C++/gRPC analog of the Go side's
// internal/errors.ToGRPCStatus — same idea (one conversion point, used by
// every RPC handler), different language.
grpc::Status ToGrpcStatus(const absl::Status& s) {
  if (s.ok()) {
    return grpc::Status::OK;
  }
  switch (s.code()) {
    case absl::StatusCode::kNotFound:
      return grpc::Status(grpc::StatusCode::NOT_FOUND, std::string(s.message()));
    case absl::StatusCode::kInvalidArgument:
      return grpc::Status(grpc::StatusCode::INVALID_ARGUMENT, std::string(s.message()));
    case absl::StatusCode::kFailedPrecondition:
      return grpc::Status(grpc::StatusCode::FAILED_PRECONDITION, std::string(s.message()));
    case absl::StatusCode::kCancelled:
      // The caller went away (gRPC cancellation or deadline expiry). Not an
      // internal failure: reporting it as CANCELLED is what keeps "we stopped
      // because nobody was listening" distinguishable from "we broke" in a log.
      return grpc::Status(grpc::StatusCode::CANCELLED, std::string(s.message()));
    default:
      return grpc::Status(grpc::StatusCode::INTERNAL, std::string(s.message()));
  }
}

// CancelledOnEntry reports a caller that was already gone before the handler
// started. Nothing has been done yet, so there is nothing to finish and nothing
// to undo — and nothing worth spending on an answer nobody will read.
//
// This is the only cancellation check the handlers do themselves. Everything a
// handler does afterwards is short except the index operations, and those carry
// the check into their own seams (see CancelCheck in vector_index.h): the handler
// owns "do not start", the index owns "stop at the next seam".
//
// gRPC discards whatever a cancelled handler returns; the point is the work that
// did not happen.
grpc::Status CancelledOnEntry(const char* rpc) {
  return grpc::Status(
      grpc::StatusCode::CANCELLED,
      std::string("vecstore: ") + rpc + ": cancelled by the caller before any work started");
}

MetricType FromProtoMetric(::vecstore::MetricTypeProto proto_metric) {
  switch (proto_metric) {
    case ::vecstore::EUCLIDEAN:
      return MetricType::EUCLIDEAN;
    case ::vecstore::INNER_PRODUCT:
      return MetricType::INNER_PRODUCT;
    case ::vecstore::COSINE:
    default:
      return MetricType::COSINE;
  }
}

QuantizerConfig FromProtoQuantizer(::vecstore::QuantizerTypeProto proto_quantizer, int pq_m,
                                   int pq_nbits) {
  QuantizerConfig cfg;
  switch (proto_quantizer) {
    case ::vecstore::QUANTIZER_SQ8:
      cfg.type = QuantizerType::kSQ8;
      break;
    case ::vecstore::QUANTIZER_SQ_BF16:
      cfg.type = QuantizerType::kSQBF16;
      break;
    case ::vecstore::QUANTIZER_SQ_FP16:
      cfg.type = QuantizerType::kSQFP16;
      break;
    case ::vecstore::QUANTIZER_PQ:
      cfg.type = QuantizerType::kPQ;
      break;
    case ::vecstore::QUANTIZER_OFF_FLAT:
      cfg.type = QuantizerType::kOffFlat;
      break;
    case ::vecstore::QUANTIZER_SQ8_FLAT:
      cfg.type = QuantizerType::kSQ8Flat;
      break;
    case ::vecstore::QUANTIZER_SQ_BF16_FLAT:
      cfg.type = QuantizerType::kSQBF16Flat;
      break;
    case ::vecstore::QUANTIZER_SQ_FP16_FLAT:
      cfg.type = QuantizerType::kSQFP16Flat;
      break;
    case ::vecstore::QUANTIZER_PQ_FLAT:
      cfg.type = QuantizerType::kPQFlat;
      break;
    case ::vecstore::QUANTIZER_OFF:
    default:
      cfg.type = QuantizerType::kOff;
      break;
  }
  if (pq_m > 0) {
    cfg.pq_m = pq_m;
  }
  if (pq_nbits > 0) {
    cfg.pq_nbits = pq_nbits;
  }
  return cfg;
}

// Coarse-pass candidate budget for the two-stage search (Stratum_设计文档
// v12.md 2.2): N = clamp(top_k * multiplier). This is a server-side
// default for now; the per-request override (SearchIndexRequest.candidate_n)
// lands with the proto/config work in stage ②.
constexpr int kCandidateMultiplier = 8;
constexpr int kMinCandidates = 16;
constexpr int kMaxCandidates = 4096;

// CandidateCountFor scales top_k into a candidate budget.
//
// The multiply is done in 64-bit on purpose (M3 of docs/参考/code-review-2026-09-24.md):
// top_k is an int32 straight off the wire, so `top_k * 8` overflows for anything
// past INT_MAX/8 — signed overflow, i.e. undefined behaviour, and whatever the
// clamp below then compares is a wrapped value (a large top_k could land on a
// NEGATIVE candidate count and be read as "use the server default").
int CandidateCountFor(int top_k) {
  const int64_t scaled = static_cast<int64_t>(top_k) * kCandidateMultiplier;
  if (scaled < kMinCandidates) {
    return kMinCandidates;
  }
  if (scaled > kMaxCandidates) {
    return kMaxCandidates;
  }
  return static_cast<int>(scaled);
}

// ClampTopK bounds the result count, keeping 0 as "no results" rather than
// promoting it to 1.
int ClampTopK(int32_t top_k) {
  if (top_k <= 0) {
    return 0;
  }
  return top_k > kMaxCandidates ? kMaxCandidates : static_cast<int>(top_k);
}

// ClampCandidateN bounds a caller-supplied coarse-pass budget. candidate_n == 0
// keeps its documented meaning ("use the server default"); anything above the
// ceiling is clamped rather than refused, because the caller's intent — search
// widely — is satisfiable, just not at the size it named.
int ClampCandidateN(int32_t candidate_n) {
  if (candidate_n <= 0) {
    return 0;
  }
  return candidate_n > kMaxCandidates ? kMaxCandidates : static_cast<int>(candidate_n);
}

// Guard runs a handler body, turning an escaping C++ exception into an INTERNAL
// status.
//
// gRPC-C++ has no interceptor chain, so a handler IS the boundary: anything it
// throws — faiss::read_index on a malformed file, write_index on a full disk,
// remove_ids on a shape it cannot compact — unwinds through the generated code and
// reaches std::terminate, taking the whole vecstore process down with it. One
// malformed .index file was enough to do it, which is M6 of
// docs/参考/code-review-2026-09-24.md. Build/AddChunks already had this treatment; every
// other handler did not.
//
// The exception's message is passed to the caller rather than scrubbed: this is an
// internal API between our own Go side and this process, and the Go side is the
// only party that can act on it (the gateway is what faces an untrusted network).
template <typename F>
grpc::Status Guard(const char* rpc, F&& fn) {
  try {
    return fn();
  } catch (const std::exception& e) {
    return ToGrpcStatus(absl::InternalError(std::string("vecstore: ") + rpc + ": " + e.what()));
  } catch (...) {
    return ToGrpcStatus(
        absl::InternalError(std::string("vecstore: ") + rpc + ": unknown exception"));
  }
}

}  // namespace

// ---------------------------------------------------------------------------
// ChunkStorageServiceImpl
// ---------------------------------------------------------------------------

grpc::Status ChunkStorageServiceImpl::Write(grpc::ServerContext* context,
                                            const ::vecstore::WriteChunkRequest* request,
                                            ::vecstore::WriteChunkResponse* /*response*/) {
  if (context->IsCancelled()) {
    return CancelledOnEntry("Write");
  }
  return Guard("Write", [&] {
    std::vector<float> vec(request->vector().begin(), request->vector().end());
    return ToGrpcStatus(storage_->Write(request->key(), vec));
  });
}

grpc::Status ChunkStorageServiceImpl::Read(grpc::ServerContext* context,
                                           const ::vecstore::ReadChunkRequest* request,
                                           ::vecstore::ReadChunkResponse* response) {
  if (context->IsCancelled()) {
    return CancelledOnEntry("Read");
  }
  return Guard("Read", [&] {
    auto result = storage_->Read(request->key());
    if (!result.ok()) {
      return ToGrpcStatus(result.status());
    }
    for (float v : result.value()) {
      response->add_vector(v);
    }
    return grpc::Status::OK;
  });
}

grpc::Status ChunkStorageServiceImpl::Exists(grpc::ServerContext* context,
                                             const ::vecstore::ExistsChunkRequest* request,
                                             ::vecstore::ExistsChunkResponse* response) {
  if (context->IsCancelled()) {
    return CancelledOnEntry("Exists");
  }
  return Guard("Exists", [&] {
    auto result = storage_->Exists(request->key());
    if (!result.ok()) {
      return ToGrpcStatus(result.status());
    }
    response->set_exists(result.value());
    return grpc::Status::OK;
  });
}

grpc::Status ChunkStorageServiceImpl::Delete(grpc::ServerContext* context,
                                             const ::vecstore::DeleteChunkRequest* request,
                                             ::vecstore::DeleteChunkResponse* /*response*/) {
  if (context->IsCancelled()) {
    return CancelledOnEntry("Delete");
  }
  return Guard("Delete", [&] { return ToGrpcStatus(storage_->Delete(request->key())); });
}

grpc::Status ChunkStorageServiceImpl::DeleteByPrefix(
    grpc::ServerContext* context, const ::vecstore::DeleteByPrefixRequest* request,
    ::vecstore::DeleteByPrefixResponse* /*response*/) {
  if (context->IsCancelled()) {
    return CancelledOnEntry("DeleteByPrefix");
  }
  return Guard("DeleteByPrefix", [&] {
    // The boundary check is stated here as well as inside the storage
    // implementation, because this handler is what an unauthenticated caller
    // actually reaches, and the failure mode is total: an empty prefix leaves
    // the scan unbounded and empties the store. The duplicate is deliberate —
    // the storage copy also protects a caller that talks to the store directly.
    if (!IsKBPrefix(request->prefix())) {
      return ToGrpcStatus(absl::InvalidArgumentError(
          "vecstore: DeleteByPrefix: prefix must be the length-prefixed encoding "
          "of a non-empty kb_id"));
    }
    return ToGrpcStatus(storage_->DeleteByPrefix(request->prefix()));
  });
}

grpc::Status ChunkStorageServiceImpl::DiskUsage(grpc::ServerContext* context,
                                                const ::vecstore::DiskUsageRequest* /*request*/,
                                                ::vecstore::DiskUsageResponse* response) {
  if (context->IsCancelled()) {
    return CancelledOnEntry("DiskUsage");
  }
  return Guard("DiskUsage", [&] {
    auto result = storage_->DiskUsage();
    if (!result.ok()) {
      return ToGrpcStatus(result.status());
    }
    response->set_bytes(result.value());
    return grpc::Status::OK;
  });
}

// FlushWAL is the durability barrier the Go side calls before it writes the WAL
// record that claims a version's (or a deletion's) chunk writes landed. It must
// NOT be treated as advisory: answering OK without the data actually reaching
// stable storage is precisely the failure this RPC was added to close (COMMIT
// fsynced, vectors still in page cache, recovery then never replays the
// version). Errors propagate.
//
// Cancellation is honoured on entry only, not during the fsync. A client that
// gives up does not make the flush unnecessary — the bytes are already written
// and the caller's next step depends on their durability — and gRPC would let
// this handler run to completion regardless.
grpc::Status ChunkStorageServiceImpl::FlushWAL(grpc::ServerContext* context,
                                               const ::vecstore::FlushWALRequest* /*request*/,
                                               ::vecstore::FlushWALResponse* /*response*/) {
  if (context->IsCancelled()) {
    return CancelledOnEntry("FlushWAL");
  }
  return Guard("FlushWAL", [&] { return ToGrpcStatus(storage_->FlushWAL()); });
}

// ---------------------------------------------------------------------------
// VectorIndexServiceImpl
// ---------------------------------------------------------------------------

namespace {

// ValidateChunkVectors rejects a Build/AddChunks batch that contains a
// zero-length vector.
//
// proto3 does not distinguish "unset" from "empty" for a repeated field, so a
// chunk whose vector was never filled in arrives as a zero-dimension vector
// rather than as a missing field. Zero dimensions cannot be indexed, and the
// damage is not "an empty index": downstream, the batch is flattened into one
// contiguous buffer and divided by the dimension, and `flat.size() / 0` is a
// division by zero — undefined behaviour, and on x86 a SIGFPE. That is a
// signal, not a std::exception, so the try/catch that guards the faiss calls
// cannot intercept it and the process dies.
absl::Status ValidateChunkVectors(const std::vector<ChunkVector>& chunks, const char* rpc) {
  for (const auto& c : chunks) {
    if (c.vector.empty()) {
      return absl::InvalidArgumentError(
          std::string("vecstore: ") + rpc + ": chunk " + c.chunk_id +
          " carries an empty vector; indexes must have dimension > 0");
    }
  }
  return absl::OkStatus();
}

}  // namespace

std::shared_ptr<VectorIndex> VectorIndexServiceImpl::GetOrCreateLocked(
    const IndexKey& key, const QuantizerConfig& config) {
  auto it = indexes_.find(key);
  if (it != indexes_.end()) {
    return it->second;
  }
  auto inserted = indexes_.emplace(key, std::make_shared<HNSWVectorIndex>(config));
  return inserted.first->second;
}

std::shared_ptr<VectorIndex> VectorIndexServiceImpl::GetOrCreateForShapeLocked(
    const IndexKey& key, const QuantizerConfig& config) {
  auto it = indexes_.find(key);
  if (it != indexes_.end()) {
    if (it->second->MatchesConfig(config)) {
      return it->second;
    }
    // The resident index has a different shape (a §8.6a cold reshape
    // swapping graphed for graph-free, or a KB quantizer change). The
    // shape is fixed when the object is constructed, so replace it
    // rather than silently rebuilding the old shape.
    //
    // The replacement drops this map's reference, not the object: a Search
    // that resolved the old index and released mu_ still holds its own
    // shared_ptr, so the reshape cannot free memory out from under it.
    it->second = std::make_shared<HNSWVectorIndex>(config);
    return it->second;
  }
  auto inserted = indexes_.emplace(key, std::make_shared<HNSWVectorIndex>(config));
  return inserted.first->second;
}

// The three accessors every handler goes through. Each one takes mu_, copies the
// instance's shared_ptr out and releases the lock before returning — see mu_ in
// grpc_service.h for why the lock must not survive the lookup and what keeps the
// unlocked use safe. The map work itself lives in the *Locked helpers above.
std::shared_ptr<VectorIndex> VectorIndexServiceImpl::IndexFor(const IndexKey& key) {
  std::lock_guard<std::mutex> lock(mu_);
  auto it = indexes_.find(key);
  if (it == indexes_.end()) {
    return nullptr;
  }
  return it->second;
}

std::shared_ptr<VectorIndex> VectorIndexServiceImpl::GetOrCreate(const IndexKey& key,
                                                                 const QuantizerConfig& config) {
  std::lock_guard<std::mutex> lock(mu_);
  return GetOrCreateLocked(key, config);
}

std::shared_ptr<VectorIndex> VectorIndexServiceImpl::GetOrCreateForShape(
    const IndexKey& key, const QuantizerConfig& config) {
  std::lock_guard<std::mutex> lock(mu_);
  return GetOrCreateForShapeLocked(key, config);
}

grpc::Status VectorIndexServiceImpl::Build(grpc::ServerContext* context,
                                           const ::vecstore::BuildIndexRequest* request,
                                           ::vecstore::BuildIndexResponse* response) {
  if (context->IsCancelled()) {
    return CancelledOnEntry("Build");
  }
  return Guard("Build", [&] {
    std::vector<ChunkVector> chunks;
    chunks.reserve(request->chunks_size());
    for (const auto& proto_chunk : request->chunks()) {
      ChunkVector cv;
      cv.chunk_id = proto_chunk.chunk_id();
      cv.vector.assign(proto_chunk.vector().begin(), proto_chunk.vector().end());
      chunks.push_back(std::move(cv));
    }

    IndexKey key{request->kb_id(), request->version_id()};
    QuantizerConfig config =
        FromProtoQuantizer(request->quantizer(), request->pq_m(), request->pq_nbits());
    config.ivf_hnsw = request->ivf_hnsw();
    config.expected_total = request->expected_total();
    config.nlist = request->nlist();
    config.nprobe = request->nprobe();
    if (const absl::Status bad = ValidateChunkVectors(chunks, "Build"); !bad.ok()) {
      return ToGrpcStatus(bad);
    }
    // The lookup takes mu_; the build does not. Build names the shape it wants,
    // so a reshape (§8.6a) replaces the resident index rather than rebuilding the
    // shape it already had — and it is the longest index RPC there is (faiss
    // train + insert over a whole version), which is why it must not run with a
    // mutex the whole process shares (see mu_ in grpc_service.h).
    std::shared_ptr<VectorIndex> index = GetOrCreateForShape(key, config);
    absl::Status status = index->Build(chunks, FromProtoMetric(request->metric()));
    if (!status.ok()) {
      return ToGrpcStatus(status);
    }
    response->set_mem_bytes(index->EstimatedMemoryBytes());
    return grpc::Status::OK;
  });
}

grpc::Status VectorIndexServiceImpl::AddChunks(grpc::ServerContext* context,
                                               const ::vecstore::AddChunksRequest* request,
                                               ::vecstore::AddChunksResponse* response) {
  if (context->IsCancelled()) {
    return CancelledOnEntry("AddChunks");
  }
  return Guard("AddChunks", [&] {
    std::vector<ChunkVector> chunks;
    chunks.reserve(request->chunks_size());
    for (const auto& proto_chunk : request->chunks()) {
      ChunkVector cv;
      cv.chunk_id = proto_chunk.chunk_id();
      cv.vector.assign(proto_chunk.vector().begin(), proto_chunk.vector().end());
      chunks.push_back(std::move(cv));
    }

    IndexKey key{request->kb_id(), request->version_id()};
    if (const absl::Status bad = ValidateChunkVectors(chunks, "AddChunks"); !bad.ok()) {
      return ToGrpcStatus(bad);
    }
    std::shared_ptr<VectorIndex> index = GetOrCreate(key);
    absl::Status status = index->AddChunks(chunks);
    if (!status.ok()) {
      return ToGrpcStatus(status);
    }
    response->set_mem_bytes(index->EstimatedMemoryBytes());
    return grpc::Status::OK;
  });
}

grpc::Status VectorIndexServiceImpl::Search(grpc::ServerContext* context,
                                            const ::vecstore::SearchIndexRequest* request,
                                            ::vecstore::SearchIndexResponse* response) {
  if (context->IsCancelled()) {
    return CancelledOnEntry("Search");
  }
  return Guard("Search", [&] {
    IndexKey key{request->kb_id(), request->version_id()};

    // IndexFor copies the instance's shared_ptr out from under mu_ and releases
    // the lock; the search below (including the rerank's chunk-store reads) runs
    // with the lock released, which is the point of the shared_ptr (see
    // grpc_service.h).
    std::shared_ptr<VectorIndex> index = IndexFor(key);
    if (index == nullptr) {
      return grpc::Status(grpc::StatusCode::NOT_FOUND,
                          "no index built or loaded for kb_id=" + request->kb_id() +
                              " version_id=" + std::to_string(request->version_id()));
    }

    std::vector<float> query(request->vector().begin(), request->vector().end());
    // Two-stage search: full-precision indexes resolve exactly in memory
    // (no disk reads); quantized indexes coarse-search candidate_n
    // candidates, read their full-precision vectors back from the chunk
    // store, and re-rank (SearchWithRerank). candidate_n == 0 falls back to
    // the server-side default.
    //
    // Both numbers size allocations downstream (candidate_n the rerank's
    // distance/label buffers, top_k the result set) and both arrive from the wire, so
    // both are clamped here (M3 of docs/参考/code-review-2026-09-24.md). Before this, a
    // candidate_n of 2^31-1 was taken at face value: ~8 GB of floats plus as much
    // again in labels, allocated in a handler whose bad_alloc escapes to
    // std::terminate — a remote kill from one request.
    const int top_k = ClampTopK(request->top_k());
    const int requested_candidates = ClampCandidateN(request->candidate_n());
    const int candidate_n =
        requested_candidates > 0 ? requested_candidates : CandidateCountFor(top_k);
    // The cancellation check travels INTO the two-stage search: the rerank reads up
    // to candidate_n full-precision vectors back from the chunk store, and a caller
    // that has gone away should not be paying for that (see CancelCheck in
    // vector_index.h). The handler's own check above only covers "already gone
    // before we started"; this one covers going away while the search runs.
    auto result = index->SearchWithRerank(storage_, request->kb_id(), query, top_k, candidate_n,
                                          [context]() -> bool { return context->IsCancelled(); });
    if (!result.ok()) {
      return ToGrpcStatus(result.status());
    }
    for (const auto& r : result.value()) {
      auto* proto_result = response->add_results();
      proto_result->set_chunk_id(r.chunk_id);
      proto_result->set_score(r.score);
    }
    return grpc::Status::OK;
  });
}

grpc::Status VectorIndexServiceImpl::Save(grpc::ServerContext* context,
                                          const ::vecstore::SaveIndexRequest* request,
                                          ::vecstore::SaveIndexResponse* response) {
  if (context->IsCancelled()) {
    return CancelledOnEntry("Save");
  }
  return Guard("Save", [&] {
    std::string why;
    if (!IndexPathAllowed(request->path(), &why)) {
      return ToGrpcStatus(absl::InvalidArgumentError(std::string("vecstore: Save: ") + why + ": " +
                                                     request->path()));
    }
    IndexKey key{request->kb_id(), request->version_id()};
    // Serialize publication across instances sharing the same .tmp files.
    const auto path = std::filesystem::weakly_canonical(request->path()).string();
    std::lock_guard<std::mutex> guard(
        save_locks_[std::hash<std::string>{}(path) % save_locks_.size()]);
    if (context->IsCancelled()) {
      return CancelledOnEntry("Save");
    }
    // Save's work — write_index, the CRC pass over the file, the rename and the
    // fsync — is all disk IO under the instance's own write lock, not under mu_.
    std::shared_ptr<VectorIndex> index = IndexFor(key);
    if (index == nullptr) {
      return grpc::Status(grpc::StatusCode::NOT_FOUND,
                          "no index built or loaded for kb_id=" + request->kb_id() +
                              " version_id=" + std::to_string(request->version_id()));
    }
    auto status = index->Save(request->path());
    if (status.ok())
      response->set_mem_bytes(index->EstimatedMemoryBytes());
    return ToGrpcStatus(status);
  });
}

grpc::Status VectorIndexServiceImpl::Load(grpc::ServerContext* context,
                                          const ::vecstore::LoadIndexRequest* request,
                                          ::vecstore::LoadIndexResponse* response) {
  if (context->IsCancelled()) {
    return CancelledOnEntry("Load");
  }
  return Guard("Load", [&] {
    std::string why;
    if (!IndexPathAllowed(request->path(), &why)) {
      return ToGrpcStatus(absl::InvalidArgumentError(std::string("vecstore: Load: ") + why + ": " +
                                                     request->path()));
    }
    IndexKey key{request->kb_id(), request->version_id()};
    std::shared_ptr<VectorIndex> index = GetOrCreate(key);
    const absl::Status status = index->Load(
        request->path(), request->has_expected_metric()
                             ? std::make_optional(FromProtoMetric(request->expected_metric()))
                             : std::nullopt);
    if (status.ok() && response != nullptr) {
      response->set_mem_bytes(index->EstimatedMemoryBytes());
    }
    return ToGrpcStatus(status);
  });
}

grpc::Status VectorIndexServiceImpl::LoadForAppend(
    grpc::ServerContext* context, const ::vecstore::LoadIndexForAppendRequest* request,
    ::vecstore::LoadIndexForAppendResponse* response) {
  if (context->IsCancelled()) {
    return CancelledOnEntry("LoadForAppend");
  }
  return Guard("LoadForAppend", [&] {
    std::string why;
    if (!IndexPathAllowed(request->path(), &why)) {
      return ToGrpcStatus(absl::InvalidArgumentError(std::string("vecstore: LoadForAppend: ") +
                                                     why + ": " + request->path()));
    }
    // The object belongs to (kb_id, version_id) — the version being built —
    // while `path` names the base artifact it starts from (§8.6c). No config
    // is passed: the base file is self-describing and Load restores the
    // retrieval mode from the stored type, so reusing whatever object is
    // resident is correct here. A shape change still goes through Build,
    // which does replace the object (see GetOrCreateForShape).
    IndexKey key{request->kb_id(), request->version_id()};
    std::shared_ptr<VectorIndex> index = GetOrCreate(key);
    const absl::Status status = index->LoadForAppend(
        request->path(), request->has_expected_metric()
                             ? std::make_optional(FromProtoMetric(request->expected_metric()))
                             : std::nullopt);
    if (status.ok()) {
      // How big the base artifact is: the caller compares it with the chunk set
      // this version needs to see how many of those vectors became tombstones.
      response->set_base_ntotal(index->TotalVectors());
    }
    return ToGrpcStatus(status);
  });
}

grpc::Status VectorIndexServiceImpl::ExistsIndex(grpc::ServerContext* context,
                                                 const ::vecstore::ExistsIndexRequest* request,
                                                 ::vecstore::ExistsIndexResponse* response) {
  if (context->IsCancelled()) {
    return CancelledOnEntry("ExistsIndex");
  }
  return Guard("ExistsIndex", [&] {
    std::string why;
    if (!IndexPathAllowed(request->path(), &why)) {
      return ToGrpcStatus(absl::InvalidArgumentError(std::string("vecstore: ExistsIndex: ") + why +
                                                     ": " + request->path()));
    }
    // Stateless: inspect the filesystem only. A persisted index consists of
    // the Faiss file plus the .ids sidecar — both must exist for Load to
    // succeed (see HNSWVectorIndex::Load). This answers correctly even right
    // after this process restarted, when indexes_ is empty but the on-disk
    // files from a previous run are still there.
    const std::string& path = request->path();
    response->set_exists(FileExists(path) && FileExists(path + ".ids"));
    return grpc::Status::OK;
  });
}

// FileExists reports whether path exists and is a regular file. Used by
// ExistsIndex.
bool VectorIndexServiceImpl::FileExists(const std::string& path) {
  struct stat st{};
  return ::stat(path.c_str(), &st) == 0 && S_ISREG(st.st_mode);
}

// IndexPathAllowed confines every on-disk index operation to the directories this
// process was configured with (M4 of docs/参考/code-review-2026-09-24.md).
//
// Save, Load, LoadForAppend and ExistsIndex each take a filesystem path from the
// request. Nothing else constrains it: the vecstore listener is unauthenticated,
// and the RPCs write and read whatever path they are handed — as the vecstore
// process. That is arbitrary file write (Save over ~/.ssh/authorized_keys, over
// another service's config) and arbitrary file read (Load echoes file content back
// as scores), reachable by anyone who can open a connection.
//
// The comparison is on canonical paths, so "…/index/kb-1/../../../../etc/passwd"
// does not pass as "starts with the allowed prefix": the path is normalized first,
// then checked for actually living under one of the roots.
bool VectorIndexServiceImpl::IndexPathAllowed(const std::string& path, std::string* reason) const {
  if (index_dirs_.empty()) {
    if (reason != nullptr) {
      *reason = "this vecstore was started without an index directory (--index_dir)";
    }
    return false;
  }
  std::error_code ec;
  std::filesystem::path target = std::filesystem::weakly_canonical(path, ec);
  if (ec) {
    target = std::filesystem::absolute(path, ec).lexically_normal();
  }

  // An excluded root wins over an allowed one. It exists for the chunk store's own
  // directory: an allow-list wide enough to contain the store would otherwise permit
  // Save() to rename index bytes over RocksDB's CURRENT/MANIFEST/*.sst, which ends the
  // store (C3 of docs/参考/code-review-2026-10-18.md).
  for (const auto& dir : excluded_dirs_) {
    const std::string rel = target.lexically_relative(dir).string();
    if (rel.empty()) {
      continue;  // no relationship at all
    }
    if (rel == "." || rel.rfind("..", 0) != 0) {
      if (reason != nullptr) {
        *reason =
            "path is inside a directory the on-disk index RPCs are not allowed to touch "
            "(the chunk store)";
      }
      return false;
    }
  }

  for (const auto& dir : index_dirs_) {
    const std::filesystem::path relative = target.lexically_relative(dir);
    if (relative.empty()) {
      continue;  // no relationship at all (different roots)
    }
    const std::string rel = relative.string();
    if (rel == "." || rel.rfind("..", 0) != 0) {
      return true;
    }
  }
  if (reason != nullptr) {
    *reason = "path is outside the configured index directories";
  }
  return false;
}

grpc::Status VectorIndexServiceImpl::RemoveChunks(grpc::ServerContext* context,
                                                  const ::vecstore::RemoveChunksRequest* request,
                                                  ::vecstore::RemoveChunksResponse* response) {
  if (context->IsCancelled()) {
    return CancelledOnEntry("RemoveChunks");
  }
  return Guard("RemoveChunks", [&] {
    // Only the paired storage process decides tombstones and replica eligibility.
    const char* token = std::getenv("STRATUM_VECSTORE_REMOVE_TOKEN");
    const auto& metadata = context->client_metadata();
    const auto it = metadata.find("x-stratum-remove-token");
    if (token == nullptr || *token == '\0' || it == metadata.end() ||
        it->second != grpc::string_ref(token)) {
      return grpc::Status(grpc::StatusCode::UNAUTHENTICATED,
                          "RemoveChunks requires storage credentials");
    }
    IndexKey key{request->kb_id(), request->version_id()};
    // Deliberately not GetOrCreate: asking to remove vectors from an index
    // that does not exist here is a caller error, not a reason to materialise an
    // empty one.
    std::shared_ptr<VectorIndex> index = IndexFor(key);
    if (index == nullptr) {
      return ToGrpcStatus(absl::FailedPreconditionError(
          "vecstore: RemoveChunks: no index for this (kb_id, version_id)"));
    }
    const std::vector<std::string> chunk_ids(request->chunk_ids().begin(),
                                             request->chunk_ids().end());
    auto removed_or = index->RemoveChunks(chunk_ids);
    if (!removed_or.ok()) {
      return ToGrpcStatus(removed_or.status());
    }
    response->set_removed(static_cast<int64_t>(*removed_or));
    response->set_ntotal(index->TotalVectors());
    return grpc::Status::OK;
  });
}

grpc::Status VectorIndexServiceImpl::Reset(grpc::ServerContext* context,
                                           const ::vecstore::ResetIndexRequest* request,
                                           ::vecstore::ResetIndexResponse* /*response*/) {
  if (context->IsCancelled()) {
    return CancelledOnEntry("Reset");
  }
  return Guard("Reset", [&] {
    IndexKey key{request->kb_id(), request->version_id()};
    std::shared_ptr<VectorIndex> index = IndexFor(key);
    if (index == nullptr) {
      return grpc::Status::OK;  // resetting a never-built index is a no-op, not an error
    }
    return ToGrpcStatus(index->Reset());
  });
}

grpc::Status VectorIndexServiceImpl::Drop(grpc::ServerContext* context,
                                          const ::vecstore::DropIndexRequest* request,
                                          ::vecstore::DropIndexResponse* /*response*/) {
  if (context->IsCancelled()) {
    return CancelledOnEntry("Drop");
  }
  return Guard("Drop", [&] {
    IndexKey key{request->kb_id(), request->version_id()};
    std::lock_guard<std::mutex> lock(mu_);
    // erase() is what actually frees the object — and with it the Faiss index and
    // the id table, the two things that make an index big. Reset (called by the Go
    // side's Discard before this existed) empties an index but keeps the object, so
    // the map only ever grew: a process's RSS tracked how many versions had been
    // touched, not how many it was holding (H5 of docs/参考/code-review-2026-09-24.md).
    //
    // A shared_ptr keeps a concurrent Search's copy alive until that search
    // returns, so this cannot pull the object out from under a reader (see
    // indexes_ in grpc_service.h).
    //
    // Idempotent: erasing a missing key leaves the store in exactly the state the
    // caller asked for. The on-disk artifact is untouched — this reclaims memory.
    indexes_.erase(key);
    return grpc::Status::OK;
  });
}

// ---------------------------------------------------------------------------
// VecstoreGrpcServer
// ---------------------------------------------------------------------------

std::vector<std::pair<std::string, int>> ServerKeepaliveArgs(const ServerKeepalive& keepalive) {
  // The pairs are (arg name, value) in the order gRPC expects to receive them;
  // the two constants come from grpc/grpc.h (the C core's channel-argument names,
  // which is where the C++ ChannelArguments' keys come from too).
  return {
      {GRPC_ARG_KEEPALIVE_TIME_MS, keepalive.time_ms},
      {GRPC_ARG_KEEPALIVE_TIMEOUT_MS, keepalive.timeout_ms},
      // Explicit rather than left to the default, because here the default is
      // load-bearing: 0 means "ping only while a call is in flight", and a call in
      // flight is exactly the situation this policy is for (a handler working on
      // something the caller may no longer want). Pinging idle connections would
      // buy nothing and would spend the peer's ping budget — which is the
      // argument that matters when the peer is a C-core client rather than
      // grpc-go.
      {GRPC_ARG_KEEPALIVE_PERMIT_WITHOUT_CALLS, 0},
  };
}

VecstoreGrpcServer::VecstoreGrpcServer(std::unique_ptr<ChunkStorage> storage,
                                       const std::vector<std::string>& index_dirs,
                                       ServerKeepalive keepalive,
                                       const std::vector<std::string>& excluded_dirs)
    : storage_(std::move(storage)),
      chunk_service_(std::make_unique<ChunkStorageServiceImpl>(storage_.get())),
      index_service_(std::make_unique<VectorIndexServiceImpl>(
          storage_.get(), NormalizeIndexDirs(index_dirs), NormalizeIndexDirs(excluded_dirs))),
      keepalive_(keepalive) {}

VecstoreGrpcServer::~VecstoreGrpcServer() {
  Shutdown();
}

bool VecstoreGrpcServer::Start(const std::string& address) {
  grpc::ServerBuilder builder;
  builder.AddListeningPort(address, grpc::InsecureServerCredentials());
  for (const auto& arg : ServerKeepaliveArgs(keepalive_)) {
    builder.AddChannelArgument(arg.first, arg.second);
  }
  builder.RegisterService(chunk_service_.get());
  builder.RegisterService(index_service_.get());
  server_ = builder.BuildAndStart();
  return server_ != nullptr;
}

int VecstoreGrpcServer::StartOnLoopbackWithEphemeralPort() {
  grpc::ServerBuilder builder;
  int selected_port = 0;
  builder.AddListeningPort("127.0.0.1:0", grpc::InsecureServerCredentials(), &selected_port);
  for (const auto& arg : ServerKeepaliveArgs(keepalive_)) {
    builder.AddChannelArgument(arg.first, arg.second);
  }
  builder.RegisterService(chunk_service_.get());
  builder.RegisterService(index_service_.get());
  server_ = builder.BuildAndStart();
  if (server_ == nullptr) {
    return 0;
  }
  return selected_port;
}

void VecstoreGrpcServer::Shutdown() {
  if (server_ != nullptr) {
    server_->Shutdown();
    server_.reset();
  }
}

}  // namespace vecstore
}  // namespace stratum
