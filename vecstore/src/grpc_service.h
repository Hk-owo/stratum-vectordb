// VecstoreGrpcServer implements the vecstore internal gRPC contract
// (ChunkStorageService / VectorIndexService, see vecstore.proto) on top of
// a ChunkStorage and a set of per-(kb_id, version_id) VectorIndex
// instances, and hosts a real grpc::Server.
//
// This is the Go <-> C++ internal communication entry point referenced
// throughout docs/参考/历史/Stratum_接口设计v9.md as "[内部 gRPC]" — Go-side ChunkStore and
// IndexManager are gRPC clients of this server.
#ifndef STRATUM_VECSTORE_SRC_GRPC_SERVICE_H_
#define STRATUM_VECSTORE_SRC_GRPC_SERVICE_H_

#include <array>
#include <map>
#include <memory>
#include <mutex>
#include <shared_mutex>
#include <string>
#include <utility>
#include <vector>

#include "grpcpp/grpcpp.h"
#include "vecstore.grpc.pb.h"
#include "vecstore/include/chunk_storage.h"
#include "vecstore/include/vector_index.h"

namespace stratum {
namespace vecstore {

// ChunkStorageServiceImpl adapts a ChunkStorage to the
// vecstore::ChunkStorageService gRPC contract.
class ChunkStorageServiceImpl final : public ::vecstore::ChunkStorageService::Service {
 public:
  explicit ChunkStorageServiceImpl(ChunkStorage* storage) : storage_(storage) {}

  grpc::Status Write(grpc::ServerContext* context, const ::vecstore::WriteChunkRequest* request,
                     ::vecstore::WriteChunkResponse* response) override;
  grpc::Status Read(grpc::ServerContext* context, const ::vecstore::ReadChunkRequest* request,
                    ::vecstore::ReadChunkResponse* response) override;
  grpc::Status ReadEncoded(grpc::ServerContext*, const ::vecstore::ReadChunkRequest*,
                           ::vecstore::EncodedVector*) override;
  grpc::Status WriteEncoded(grpc::ServerContext*, const ::vecstore::WriteEncodedRequest*,
                            ::vecstore::WriteChunkResponse*) override;
  grpc::Status Exists(grpc::ServerContext* context, const ::vecstore::ExistsChunkRequest* request,
                      ::vecstore::ExistsChunkResponse* response) override;
  grpc::Status Delete(grpc::ServerContext* context, const ::vecstore::DeleteChunkRequest* request,
                      ::vecstore::DeleteChunkResponse* response) override;
  grpc::Status DeleteBatch(grpc::ServerContext* context,
                           const ::vecstore::DeleteBatchRequest* request,
                           ::vecstore::DeleteBatchResponse* response) override;
  grpc::Status DeleteByPrefix(grpc::ServerContext* context,
                              const ::vecstore::DeleteByPrefixRequest* request,
                              ::vecstore::DeleteByPrefixResponse* response) override;
  grpc::Status DiskUsage(grpc::ServerContext* context, const ::vecstore::DiskUsageRequest* request,
                         ::vecstore::DiskUsageResponse* response) override;
  grpc::Status FlushWAL(grpc::ServerContext* context, const ::vecstore::FlushWALRequest* request,
                        ::vecstore::FlushWALResponse* response) override;

 private:
  ChunkStorage* storage_;  // not owned; outlives this service
};

// VectorIndexServiceImpl adapts a collection of per-(kb_id, version_id)
// VectorIndex instances to the vecstore::VectorIndexService gRPC
// contract. Instances are created on demand (Build, or Load against a
// not-yet-seen key) and looked up by key for Search/Save/Reset.
//
// Concrete VectorIndex instances are always HNSWVectorIndex today (the
// only real implementation; see docs/参考/历史/Stratum_设计文档v10.md "当前实现：仅
// HNSW").
//
// Cancellation is handled in two places on purpose: every RPC checks
// IsCancelled before starting any work (CancelledOnEntry in the .cpp), and the
// search checks again when Faiss returns.
class VectorIndexServiceImpl final : public ::vecstore::VectorIndexService::Service {
 public:
  // index_dirs are the ONLY directories the on-disk index RPCs may touch
  // (Save, Load, LoadForAppend, ExistsIndex). They exist because those RPCs take a
  // filesystem path straight from the wire: without this, any caller that can
  // reach the vecstore port reads and writes arbitrary files as the vecstore
  // process — with the port unauthenticated, that is "whoever can connect"
  // (M4 of docs/参考/code-review-2026-09-24.md).
  //
  // Passed in normalized (see NormalizeIndexDirs in grpc_service.cpp). Empty means
  // every path is refused: a vecstore that was not told where its indexes live has
  // no business touching the filesystem on a caller's behalf.
  // excluded_dirs are roots NO on-disk index RPC may touch even though they sit under
  // an allowed root. The one that matters is the chunk store's own directory: the
  // allow-list is the only thing confining Save/Load, and a root that CONTAINS the
  // store confines them to include it — one Save() naming <rocksdb>/CURRENT replaces
  // RocksDB's engine file and the store never opens again (C3 of
  // docs/参考/code-review-2026-10-18.md). Excluded at the RPC rather than by refusing to
  // start, so a wide root stays usable for what it is for (tests, ad-hoc runs) while
  // the store's own files stay unreachable.
  explicit VectorIndexServiceImpl(std::vector<std::string> index_dirs,
                                  std::vector<std::string> excluded_dirs = {})
      : index_dirs_(std::move(index_dirs)), excluded_dirs_(std::move(excluded_dirs)) {}

  grpc::Status Build(grpc::ServerContext* context, const ::vecstore::BuildIndexRequest* request,
                     ::vecstore::BuildIndexResponse* response) override;
  grpc::Status AddChunks(grpc::ServerContext* context, const ::vecstore::AddChunksRequest* request,
                         ::vecstore::AddChunksResponse* response) override;
  grpc::Status Search(grpc::ServerContext* context, const ::vecstore::SearchIndexRequest* request,
                      ::vecstore::SearchIndexResponse* response) override;
  grpc::Status Save(grpc::ServerContext* context, const ::vecstore::SaveIndexRequest* request,
                    ::vecstore::SaveIndexResponse* response) override;
  grpc::Status Load(grpc::ServerContext* context, const ::vecstore::LoadIndexRequest* request,
                    ::vecstore::LoadIndexResponse* response) override;
  grpc::Status LoadForAppend(grpc::ServerContext* context,
                             const ::vecstore::LoadIndexForAppendRequest* request,
                             ::vecstore::LoadIndexForAppendResponse* response) override;
  grpc::Status ExistsIndex(grpc::ServerContext* context,
                           const ::vecstore::ExistsIndexRequest* request,
                           ::vecstore::ExistsIndexResponse* response) override;
  grpc::Status RemoveChunks(grpc::ServerContext* context,
                            const ::vecstore::RemoveChunksRequest* request,
                            ::vecstore::RemoveChunksResponse* response) override;
  grpc::Status Reset(grpc::ServerContext* context, const ::vecstore::ResetIndexRequest* request,
                     ::vecstore::ResetIndexResponse* response) override;
  grpc::Status Drop(grpc::ServerContext* context, const ::vecstore::DropIndexRequest* request,
                    ::vecstore::DropIndexResponse* response) override;

 private:
  using IndexKey = std::pair<std::string, int64_t>;  // (kb_id, version_id)

  // IndexFor returns the resident VectorIndex for key, or nullptr when this
  // service holds none. The reference it hands back is the CALLER's, and mu_ is
  // released before it returns — deliberately, because everything a caller does
  // with the instance afterwards is long: Build trains and inserts a whole
  // version, Save writes the Faiss file and fsyncs it, Load reads it back,
  // and Search traverses the index. mu_ is ONE
  // mutex for the whole process — every knowledge base, every version — so any
  // of those held under it queues every other key's index RPC behind work that
  // has nothing to do with it (see the comment on mu_).
  //
  // What makes the unlocked use safe:
  //   - the object outlives the caller's reference. Instances are shared_ptr, so
  //     a concurrent Drop or reshape may drop the map's reference without
  //     freeing one that is still in use (H6 of docs/参考/code-review-2026-09-24.md);
  //   - two RPCs on the SAME key stay serialized, by the instance's own
  //     state_mu_: the exclusive lock covers Build / AddChunks / Save / Load /
  //     LoadForAppend / RemoveChunks / Reset, the shared lock covers the Search
  //     family. That is the same ordering the global mutex used to impose;
  //   - different keys share no state at all: instances are independent, and the
  //     chunk store underneath them is RocksDB, which is thread-safe.
  std::shared_ptr<VectorIndex> IndexFor(const IndexKey& key);

  // GetOrCreate is IndexFor with materialization: a key with no instance yet
  // gets an empty HNSWVectorIndex built with config (which is only applied at
  // construction). It must never REPLACE a resident instance — see
  // GetOrCreateLocked. mu_ is released before it returns, as in IndexFor.
  std::shared_ptr<VectorIndex> GetOrCreate(const IndexKey& key, const QuantizerConfig& config = {});

  // GetOrCreateForShape is GetOrCreate for a caller that names the shape it
  // needs (Build): a resident instance built with a different config is
  // replaced, since the quantizer/graph choice is fixed at construction. The
  // replacement itself is a map update under mu_ and stays short.
  std::shared_ptr<VectorIndex> GetOrCreateForShape(const IndexKey& key,
                                                   const QuantizerConfig& config);

  // The two *Locked helpers below do the map work itself and require mu_ held;
  // the three accessors above are their only callers, and they are how every
  // handler reaches an instance.
  //
  // GetOrCreateLocked returns the VectorIndex for key, constructing a new
  // HNSWVectorIndex (with config, which is only applied on creation) if
  // one does not already exist. Must be called with mu_ held.
  //
  // A caller that passes no config (AddChunks, Load) means "whatever is
  // already there, or the default": it must never replace an existing
  // index, or a batched build would drop the shape the preceding Build
  // asked for. Callers that know which shape they want use
  // GetOrCreateForShapeLocked instead.
  std::shared_ptr<VectorIndex> GetOrCreateLocked(const IndexKey& key,
                                                 const QuantizerConfig& config = {});

  // GetOrCreateForShapeLocked is GetOrCreateLocked for a caller that
  // requires a specific shape (Build). When the resident index was built
  // with a different config, it is replaced: the quantizer/graph choice
  // is fixed at construction, so reusing the object would silently keep
  // the old shape — which is exactly what §8.6a's cold reshape must not
  // do. Must be called with mu_ held.
  std::shared_ptr<VectorIndex> GetOrCreateForShapeLocked(const IndexKey& key,
                                                         const QuantizerConfig& config);

  // FileExists reports whether path exists and is a regular file. Used by
  // ExistsIndex's stateless on-disk existence check.
  static bool FileExists(const std::string& path);

  // IndexPathAllowed reports whether path may be touched, and why not when it may
  // not. Every on-disk RPC goes through it (M4 of docs/参考/code-review-2026-09-24.md).
  bool IndexPathAllowed(const std::string& path, std::string* reason) const;

  // index_dirs_ are the normalized allowed roots (see the constructor).
  std::vector<std::string> index_dirs_;
  // excluded_dirs_ are normalized roots that win over index_dirs_ (see the
  // constructor): a path under both is refused.
  std::vector<std::string> excluded_dirs_;

  // mu_ guards the MAP and nothing else: which key currently holds which
  // instance. Every handler reaches its instance through IndexFor /
  // GetOrCreate / GetOrCreateForShape — all three take this lock, copy the
  // shared_ptr out and release it — and then works with the lock RELEASED.
  //
  // It used to cover the work as well, and that made this one mutex the whole
  // process's index bottleneck: Build (faiss train + insert over a whole
  // version), AddChunks, Save (write_index + CRC + fsync), Load and
  // LoadForAppend (read + deserialize) all ran under it. Since the map is
  // shared by every (kb_id, version_id) on the node, a multi-second build or a
  // large Save for one knowledge base queued EVERY other knowledge base's
  // Search behind it — including the first, cheap step of resolving the
  // instance. Per-key ordering does not need this lock: the instance's own
  // state_mu_ serializes everything that touches one index, which is where that
  // concern belongs.
  mutable std::shared_mutex mu_;
  // A cancelled Save may outlive Drop and its replacement index instance.
  std::array<std::mutex, 128> save_locks_;
  // shared_ptr, not unique_ptr, and the reason is that every holder of a
  // reference may be running with mu_ released: a Drop erases the map's entry,
  // and a reshape (Build with a different shape) replaces it, while a Search,
  // a Save or a Load is still working through its own copy. Keeping the object
  // alive until the last copy goes away is what makes the unlocked use safe;
  // with unique_ptr it was a use-after-free (H6 of
  // docs/参考/code-review-2026-09-24.md).
  std::map<IndexKey, std::shared_ptr<VectorIndex>> indexes_;
};

// ServerKeepalive is the keepalive policy the vecstore server runs, and it exists
// to answer a question nothing else can: "is the client that asked for this
// still there?".
//
// A cancellation that a live client sends (RST_STREAM on ctx cancel, or a
// deadline carried in the grpc-timeout header) reaches a C++ sync handler's
// ServerContext within about a millisecond — measured — and the handler's
// cancellation checks then stop the remaining work. A client that VANISHES
// silently (SIGKILL, a cut link, a power loss) sends nothing at all: no FIN, no
// RST, no pong. Nothing on the client side can report that, so the server has to
// ask, and only keepalive asks.
//
// Measured with a one-off probe (a handler sampling IsCancelled once per
// millisecond while the client froze itself):
//   - keepalive off: the server still did not know after 6 s
//   - keepalive 200 ms / timeout 300 ms: IsCancelled() == true after 701 ms
//
// The defaults below are the conservative end on purpose. time_ms must stay
// compatible with what OTHER ends allow: gRPC C-core's ping enforcement
// (GRPC_ARG_HTTP2_MIN_RECV_PING_INTERVAL_WITHOUT_DATA_MS, default 5 minutes, and
// GRPC_ARG_HTTP2_MAX_PING_STRIKES, default 2) counts a too-frequent ping as a
// strike and eventually answers GOAWAY(ENHANCE_YOUR_CALM, "too_many_pings"). The
// Go client this deployment uses (grpc-go) does NOT enforce on the client side —
// its pingStrikes live in internal/transport/http2_server.go only — but a
// grpcurl/Python/C-core client on the same port would, and that is exactly the
// kind of thing that only shows up in someone else's debug session. So the
// default is the largest of the two useful values: the peer's default minimum.
// A deployment whose clients all relax their enforcement can lower it.
struct ServerKeepalive {
  // time_ms is how long a connection with a call in flight may go without the
  // server hearing anything before the server pings it.
  int time_ms = 300000;  // 5 min = C-core's default min_recv_ping_interval_without_data
  // timeout_ms is how long the server waits for the pong before it decides the
  // peer is gone and closes the connection (which is what turns the in-flight
  // call's IsCancelled() true).
  int timeout_ms = 20000;  // gRPC default
};

// ServerKeepaliveArgs turns the policy into the channel arguments Start() adds to
// its ServerBuilder, as name/value pairs.
//
// Pairs rather than a grpc::ChannelArguments because this version of the C++
// library can only SET arguments (there is no GetIntValue to read one back), and
// what the server asks gRPC for is the part of this feature that belongs to us:
// the behaviour itself was measured once with the probe above and is gRPC's to
// keep.
std::vector<std::pair<std::string, int>> ServerKeepaliveArgs(const ServerKeepalive& keepalive);

// VecstoreGrpcServer owns a ChunkStorage, a VectorIndexServiceImpl, and a
// real grpc::Server hosting both services.
class VecstoreGrpcServer {
 public:
  // Takes ownership of storage; it is kept alive for the server's
  // lifetime. index_dirs are the directories the on-disk index RPCs may touch;
  // they are normalized here and empty means "refuse every path" (see
  // VectorIndexServiceImpl).
  //
  // keepalive is the policy above; the default is the value a deployment should
  // want (see ServerKeepalive for why).
  VecstoreGrpcServer(std::unique_ptr<ChunkStorage> storage,
                     const std::vector<std::string>& index_dirs = {},
                     ServerKeepalive keepalive = {},
                     const std::vector<std::string>& excluded_dirs = {});
  ~VecstoreGrpcServer();

  VecstoreGrpcServer(const VecstoreGrpcServer&) = delete;
  VecstoreGrpcServer& operator=(const VecstoreGrpcServer&) = delete;

  // Start binds to address (e.g. "0.0.0.0:7100", matching the
  // vecstore.grpc_addr config field) and starts serving in the
  // background. Returns true on success.
  bool Start(const std::string& address);

  // StartOnLoopbackWithEphemeralPort binds to 127.0.0.1 on an OS-assigned
  // free port and starts serving in the background. Returns the bound
  // port, or 0 on failure. Intended for tests that need an isolated,
  // collision-free server instance.
  int StartOnLoopbackWithEphemeralPort();

  // Shutdown stops the server. Safe to call multiple times or never (the
  // destructor calls it if needed).
  void Shutdown();

 private:
  std::unique_ptr<ChunkStorage> storage_;
  std::unique_ptr<ChunkStorageServiceImpl> chunk_service_;
  std::unique_ptr<VectorIndexServiceImpl> index_service_;
  std::unique_ptr<grpc::Server> server_;
  // Copied in at construction: Start() and StartOnLoopbackWithEphemeralPort() are
  // separate entry points and must not disagree about the policy.
  ServerKeepalive keepalive_;
};

}  // namespace vecstore
}  // namespace stratum

#endif  // STRATUM_VECSTORE_SRC_GRPC_SERVICE_H_
