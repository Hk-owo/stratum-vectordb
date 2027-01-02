// grpc_service_test.cpp — verifies "gRPC 接口正常通信" per the 1-B-3 测试节点
// in docs/已实施/Stratum_实现顺序.md (this specific check is not part of the formal
// T1-8 table in docs/已实施/Stratum_测试顺序.md, which only covers ChunkStorage and
// VectorIndex directly; this file covers the gRPC plumbing on top of
// those two, exercised end-to-end with a real client and a real server
// over a loopback socket).
//
// Written before src/grpc_service.cpp exists (TDD): this file does not
// compile until VecstoreGrpcServer is added.
#include <atomic>
#include <chrono>
#include <filesystem>
#include <fstream>
#include <memory>
#include <random>
#include <string>
#include <thread>
#include <utility>
#include <vector>

#include "absl/status/statusor.h"
#include "faiss/IndexFlat.h"
#include "faiss/IndexHNSW.h"
#include "faiss/IndexIVF.h"
#include "faiss/index_io.h"
#include "grpcpp/grpcpp.h"
#include "gtest/gtest.h"
#include "vecstore.grpc.pb.h"
#include "vecstore/include/key_codec.h"
#include "vecstore/src/grpc_service.h"
#include "vecstore/src/hnsw_index.h"
#include "vecstore/src/rocksdb_storage.h"

namespace stratum {
namespace vecstore {
namespace {

namespace fs = std::filesystem;

class GrpcServiceTest : public ::testing::Test {
 protected:
  void SetUp() override {
    test_dir_ = fs::temp_directory_path() /
                ("stratum_grpc_test_" + std::to_string(reinterpret_cast<uintptr_t>(this)));
    fs::remove_all(test_dir_);
    fs::create_directories(test_dir_);

    auto storage_or = RocksDBChunkStorage::Open((test_dir_ / "rocksdb").string());
    ASSERT_TRUE(storage_or.ok()) << storage_or.status();

    // The on-disk index RPCs are confined to this fixture's directory (M4 of
    // docs/参考/code-review-2026-09-24.md): with no allowed root every Save/Load is
    // refused — the point of the check, and it would make this fixture test nothing.
    server_ = std::make_unique<VecstoreGrpcServer>(std::move(storage_or.value()),
                                                   std::vector<std::string>{test_dir_.string()});
    int port = server_->StartOnLoopbackWithEphemeralPort();
    ASSERT_GT(port, 0) << "server failed to bind to a port";

    channel_ = grpc::CreateChannel("127.0.0.1:" + std::to_string(port),
                                   grpc::InsecureChannelCredentials());
    chunk_stub_ = ::vecstore::ChunkStorageService::NewStub(channel_);
    index_stub_ = ::vecstore::VectorIndexService::NewStub(channel_);
  }

  void TearDown() override {
    server_->Shutdown();
    fs::remove_all(test_dir_);
  }

  fs::path test_dir_;
  std::unique_ptr<VecstoreGrpcServer> server_;
  std::shared_ptr<grpc::Channel> channel_;
  std::unique_ptr<::vecstore::ChunkStorageService::Stub> chunk_stub_;
  std::unique_ptr<::vecstore::VectorIndexService::Stub> index_stub_;
};

TEST_F(GrpcServiceTest, RemoveChunksRequiresStorageCredentialsBeforeIndexLookup) {
  grpc::ClientContext ctx;
  ::vecstore::RemoveChunksRequest req;
  ::vecstore::RemoveChunksResponse resp;
  EXPECT_EQ(index_stub_->RemoveChunks(&ctx, req, &resp).error_code(),
            grpc::StatusCode::UNAUTHENTICATED);
}

TEST_F(GrpcServiceTest, ChunkStorageWriteReadExistsDeleteRoundTrip) {
  grpc::ClientContext write_ctx;
  ::vecstore::WriteChunkRequest write_req;
  write_req.set_key("kb1#chunk1");
  write_req.add_vector(1.0f);
  write_req.add_vector(2.0f);
  write_req.add_vector(3.0f);
  ::vecstore::WriteChunkResponse write_resp;
  auto status = chunk_stub_->Write(&write_ctx, write_req, &write_resp);
  ASSERT_TRUE(status.ok()) << status.error_message();

  grpc::ClientContext read_ctx;
  ::vecstore::ReadChunkRequest read_req;
  read_req.set_key("kb1#chunk1");
  ::vecstore::ReadChunkResponse read_resp;
  status = chunk_stub_->Read(&read_ctx, read_req, &read_resp);
  ASSERT_TRUE(status.ok()) << status.error_message();
  ASSERT_EQ(read_resp.vector_size(), 3);
  EXPECT_FLOAT_EQ(read_resp.vector(0), 1.0f);
  EXPECT_FLOAT_EQ(read_resp.vector(1), 2.0f);
  EXPECT_FLOAT_EQ(read_resp.vector(2), 3.0f);

  grpc::ClientContext exists_ctx;
  ::vecstore::ExistsChunkRequest exists_req;
  exists_req.set_key("kb1#chunk1");
  ::vecstore::ExistsChunkResponse exists_resp;
  status = chunk_stub_->Exists(&exists_ctx, exists_req, &exists_resp);
  ASSERT_TRUE(status.ok()) << status.error_message();
  EXPECT_TRUE(exists_resp.exists());

  grpc::ClientContext delete_ctx;
  ::vecstore::DeleteChunkRequest delete_req;
  delete_req.set_key("kb1#chunk1");
  ::vecstore::DeleteChunkResponse delete_resp;
  status = chunk_stub_->Delete(&delete_ctx, delete_req, &delete_resp);
  ASSERT_TRUE(status.ok()) << status.error_message();

  grpc::ClientContext exists_after_ctx;
  ::vecstore::ExistsChunkResponse exists_after_resp;
  status = chunk_stub_->Exists(&exists_after_ctx, exists_req, &exists_after_resp);
  ASSERT_TRUE(status.ok());
  EXPECT_FALSE(exists_after_resp.exists());
}

TEST_F(GrpcServiceTest, ChunkStorageDeleteByPrefix) {
  const std::string kb_a = EncodeKBPrefix("kbA");
  for (const std::string& key :
       {EncodeKey("kbA", "c1"), EncodeKey("kbA", "c2"), EncodeKey("kbB", "c1")}) {
    grpc::ClientContext ctx;
    ::vecstore::WriteChunkRequest req;
    req.set_key(key);
    req.add_vector(1.0f);
    ::vecstore::WriteChunkResponse resp;
    ASSERT_TRUE(chunk_stub_->Write(&ctx, req, &resp).ok());
  }

  grpc::ClientContext del_ctx;
  ::vecstore::DeleteByPrefixRequest del_req;
  del_req.set_prefix(kb_a);
  ::vecstore::DeleteByPrefixResponse del_resp;
  ASSERT_TRUE(chunk_stub_->DeleteByPrefix(&del_ctx, del_req, &del_resp).ok());

  for (const auto& [key, want_exists] :
       std::vector<std::pair<std::string, bool>>{{EncodeKey("kbA", "c1"), false},
                                                 {EncodeKey("kbA", "c2"), false},
                                                 {EncodeKey("kbB", "c1"), true}}) {
    grpc::ClientContext ctx;
    ::vecstore::ExistsChunkRequest req;
    req.set_key(key);
    ::vecstore::ExistsChunkResponse resp;
    ASSERT_TRUE(chunk_stub_->Exists(&ctx, req, &resp).ok());
    EXPECT_EQ(resp.exists(), want_exists) << "key=" << key;
  }
}

TEST_F(GrpcServiceTest, ChunkStorageDeleteBatch) {
  for (const std::string& key :
       {EncodeKey("kbBatch", "c1"), EncodeKey("kbBatch", "c2"), EncodeKey("kbBatch", "c3")}) {
    grpc::ClientContext ctx;
    ::vecstore::WriteChunkRequest req;
    req.set_key(key);
    req.add_vector(1.0f);
    ::vecstore::WriteChunkResponse resp;
    ASSERT_TRUE(chunk_stub_->Write(&ctx, req, &resp).ok());
  }

  grpc::ClientContext del_ctx;
  ::vecstore::DeleteBatchRequest del_req;
  del_req.add_keys(EncodeKey("kbBatch", "c1"));
  del_req.add_keys(EncodeKey("kbBatch", "c2"));
  del_req.add_keys(EncodeKey("kbBatch", "nonexistent"));
  ::vecstore::DeleteBatchResponse del_resp;
  ASSERT_TRUE(chunk_stub_->DeleteBatch(&del_ctx, del_req, &del_resp).ok());
  EXPECT_EQ(del_resp.deleted_count(), 3U);

  for (const auto& [key, want_exists] :
       std::vector<std::pair<std::string, bool>>{{EncodeKey("kbBatch", "c1"), false},
                                                 {EncodeKey("kbBatch", "c2"), false},
                                                 {EncodeKey("kbBatch", "c3"), true}}) {
    grpc::ClientContext ctx;
    ::vecstore::ExistsChunkRequest req;
    req.set_key(key);
    ::vecstore::ExistsChunkResponse resp;
    ASSERT_TRUE(chunk_stub_->Exists(&ctx, req, &resp).ok());
    EXPECT_EQ(resp.exists(), want_exists) << "key=" << key;
  }
}

// FlushWAL is what the Go write path calls before the WAL COMMIT that claims
// "this version's data has landed" (and what the delete flows call before
// DELETE_COMPLETE). Over gRPC the property that matters is that the call reaches
// the storage and answers honestly — an OK that did not flush would let the
// COMMIT outlive the vectors it vouches for. Here: it succeeds on a live store,
// and the writes it covered are still readable afterwards.
TEST_F(GrpcServiceTest, ChunkStorageFlushWALCoversThePrecedingWrites) {
  for (const std::string& key : {EncodeKey("kb1", "c1"), EncodeKey("kb1", "c2")}) {
    grpc::ClientContext ctx;
    ::vecstore::WriteChunkRequest req;
    req.set_key(key);
    req.add_vector(1.5f);
    ::vecstore::WriteChunkResponse resp;
    ASSERT_TRUE(chunk_stub_->Write(&ctx, req, &resp).ok());
  }

  grpc::ClientContext flush_ctx;
  ::vecstore::FlushWALRequest flush_req;
  ::vecstore::FlushWALResponse flush_resp;
  const grpc::Status status = chunk_stub_->FlushWAL(&flush_ctx, flush_req, &flush_resp);
  ASSERT_TRUE(status.ok()) << status.error_message();

  for (const std::string& key : {EncodeKey("kb1", "c1"), EncodeKey("kb1", "c2")}) {
    grpc::ClientContext ctx;
    ::vecstore::ReadChunkRequest req;
    req.set_key(key);
    ::vecstore::ReadChunkResponse resp;
    ASSERT_TRUE(chunk_stub_->Read(&ctx, req, &resp).ok());
    ASSERT_EQ(resp.vector_size(), 1);
    EXPECT_FLOAT_EQ(resp.vector(0), 1.5f);
  }
}

// DeleteByPrefix("") is the one request that empties the whole chunk store: no
// knowledge base is named, so the prefix scan has nothing to stop it. The
// handler must refuse it — the vecstore listener is unauthenticated and bound
// to 0.0.0.0 in the documented deployment, so "who can send this" is not a
// defence.
TEST_F(GrpcServiceTest, ChunkStorageDeleteByPrefixRefusesEmptyPrefix) {
  grpc::ClientContext write_ctx;
  ::vecstore::WriteChunkRequest write_req;
  write_req.set_key(EncodeKey("kbA", "c1"));
  write_req.add_vector(1.0f);
  ::vecstore::WriteChunkResponse write_resp;
  ASSERT_TRUE(chunk_stub_->Write(&write_ctx, write_req, &write_resp).ok());

  grpc::ClientContext del_ctx;
  ::vecstore::DeleteByPrefixRequest del_req;
  del_req.set_prefix("");
  ::vecstore::DeleteByPrefixResponse del_resp;
  const grpc::Status status = chunk_stub_->DeleteByPrefix(&del_ctx, del_req, &del_resp);
  EXPECT_FALSE(status.ok());
  EXPECT_EQ(status.error_code(), grpc::StatusCode::INVALID_ARGUMENT);

  grpc::ClientContext ctx;
  ::vecstore::ExistsChunkRequest req;
  req.set_key(EncodeKey("kbA", "c1"));
  ::vecstore::ExistsChunkResponse resp;
  ASSERT_TRUE(chunk_stub_->Exists(&ctx, req, &resp).ok());
  EXPECT_TRUE(resp.exists()) << "the refused call must not have deleted anything";
}

// A zero-dimension vector reaches the handler as "field not set" (proto3 does
// not distinguish it from "empty"), and a zero-dim index cannot be built: the
// flatten-and-divide downstream is a division by zero, i.e. a SIGFPE that no
// catch() block can intercept. Both entry points must refuse it by name.
TEST_F(GrpcServiceTest, VectorIndexRejectsZeroDimensionChunks) {
  grpc::ClientContext build_ctx;
  ::vecstore::BuildIndexRequest build_req;
  build_req.set_kb_id("kb1");
  build_req.set_version_id(1);
  build_req.set_metric(::vecstore::COSINE);
  auto* empty_chunk = build_req.add_chunks();
  empty_chunk->set_chunk_id("chunk-empty");  // vector deliberately never set
  ::vecstore::BuildIndexResponse build_resp;
  grpc::Status status = index_stub_->Build(&build_ctx, build_req, &build_resp);
  EXPECT_FALSE(status.ok());
  EXPECT_EQ(status.error_code(), grpc::StatusCode::INVALID_ARGUMENT);

  grpc::ClientContext add_ctx;
  ::vecstore::AddChunksRequest add_req;
  add_req.set_kb_id("kb1");
  add_req.set_version_id(1);
  auto* empty = add_req.add_chunks();
  empty->set_chunk_id("chunk-empty");
  ::vecstore::AddChunksResponse add_resp;
  status = index_stub_->AddChunks(&add_ctx, add_req, &add_resp);
  EXPECT_FALSE(status.ok());
  EXPECT_EQ(status.error_code(), grpc::StatusCode::INVALID_ARGUMENT);
}

TEST_F(GrpcServiceTest, IVFAcrossSmallRPCs) {
  ::vecstore::BuildIndexRequest build;
  build.set_kb_id("ivf");
  build.set_version_id(1);
  build.set_ivf_hnsw(true);
  build.set_nlist(4);
  build.set_nprobe(2);
  build.set_expected_total(200);
  build.set_quantizer(::vecstore::QUANTIZER_SQ8);
  ::vecstore::AddChunksRequest add;
  add.set_kb_id("ivf");
  add.set_version_id(1);
  for (int i = 0; i < 200; ++i) {
    auto* c = i < 10 ? build.add_chunks() : add.add_chunks();
    c->set_chunk_id(std::to_string(i));
    c->add_vector(static_cast<float>(i));
    c->add_vector(1.f);
  }
  grpc::ClientContext a, b, c, d;
  ::vecstore::BuildIndexResponse built;
  ASSERT_TRUE(index_stub_->Build(&a, build, &built).ok());
  EXPECT_GT(built.mem_bytes(), 0);
  ::vecstore::AddChunksResponse added;
  ASSERT_TRUE(index_stub_->AddChunks(&b, add, &added).ok());
  EXPECT_GT(added.mem_bytes(), built.mem_bytes());
  ::vecstore::SaveIndexRequest save;
  save.set_kb_id("ivf");
  save.set_version_id(1);
  save.set_path((test_dir_ / "ivf.index").string());
  ::vecstore::SaveIndexResponse sealed;
  ASSERT_TRUE(index_stub_->Save(&c, save, &sealed).ok());
  EXPECT_GT(sealed.mem_bytes(), 0);
  std::unique_ptr<faiss::Index> raw(faiss::read_index(save.path().c_str()));
  auto* ivf = dynamic_cast<faiss::IndexIVF*>(raw.get());
  ASSERT_NE(ivf, nullptr);
  EXPECT_EQ(ivf->nprobe, 2u);
  EXPECT_EQ(ivf->nlist, 4u);
  ::vecstore::LoadIndexRequest load;
  load.set_kb_id("ivf");
  load.set_version_id(2);
  load.set_path(save.path());
  ::vecstore::LoadIndexResponse loaded;
  ASSERT_TRUE(index_stub_->Load(&d, load, &loaded).ok());
  EXPECT_GT(loaded.mem_bytes(), 0);
}

TEST_F(GrpcServiceTest, VectorIndexBuildThenSearchRoundTrip) {
  grpc::ClientContext build_ctx;
  ::vecstore::BuildIndexRequest build_req;
  build_req.set_kb_id("kb1");
  build_req.set_version_id(1);
  build_req.set_metric(::vecstore::COSINE);
  for (int i = 0; i < 20; ++i) {
    auto* chunk = build_req.add_chunks();
    chunk->set_chunk_id("chunk-" + std::to_string(i));
    for (int d = 0; d < 8; ++d) {
      chunk->add_vector(static_cast<float>((i + d) % 7) - 3.0f);
    }
  }
  ::vecstore::BuildIndexResponse build_resp;
  auto status = index_stub_->Build(&build_ctx, build_req, &build_resp);
  ASSERT_TRUE(status.ok()) << status.error_message();

  // Strict lifecycle (v12 2.6): seal BUILDING→READY via Save before
  // searching, mirroring the product sequence (Build → … → Save → Search).
  std::string save_path = (test_dir_ / "bt_saved.bin").string();
  grpc::ClientContext save_ctx;
  ::vecstore::SaveIndexRequest save_req;
  save_req.set_kb_id("kb1");
  save_req.set_version_id(1);
  save_req.set_path(save_path);
  ::vecstore::SaveIndexResponse save_resp;
  ASSERT_TRUE(index_stub_->Save(&save_ctx, save_req, &save_resp).ok());

  grpc::ClientContext search_ctx;
  ::vecstore::SearchIndexRequest search_req;
  search_req.set_kb_id("kb1");
  search_req.set_version_id(1);
  search_req.set_top_k(5);
  // Query with the exact vector of chunk-0.
  for (int d = 0; d < 8; ++d) {
    search_req.add_vector(static_cast<float>((0 + d) % 7) - 3.0f);
  }
  ::vecstore::SearchIndexResponse search_resp;
  status = index_stub_->Search(&search_ctx, search_req, &search_resp);
  ASSERT_TRUE(status.ok()) << status.error_message();
  ASSERT_GT(search_resp.results_size(), 0);
  EXPECT_EQ(search_resp.results(0).chunk_id(), "chunk-0");
}

TEST_F(GrpcServiceTest, VectorIndexSaveLoadResetRoundTrip) {
  grpc::ClientContext build_ctx;
  ::vecstore::BuildIndexRequest build_req;
  build_req.set_kb_id("kb1");
  build_req.set_version_id(1);
  build_req.set_metric(::vecstore::COSINE);
  for (int i = 0; i < 10; ++i) {
    auto* chunk = build_req.add_chunks();
    chunk->set_chunk_id("chunk-" + std::to_string(i));
    for (int d = 0; d < 8; ++d) chunk->add_vector(static_cast<float>(i + d));
  }
  ::vecstore::BuildIndexResponse build_resp;
  ASSERT_TRUE(index_stub_->Build(&build_ctx, build_req, &build_resp).ok());

  std::string save_path = (test_dir_ / "saved_index.bin").string();
  grpc::ClientContext save_ctx;
  ::vecstore::SaveIndexRequest save_req;
  save_req.set_kb_id("kb1");
  save_req.set_version_id(1);
  save_req.set_path(save_path);
  ::vecstore::SaveIndexResponse save_resp;
  ASSERT_TRUE(index_stub_->Save(&save_ctx, save_req, &save_resp).ok());

  grpc::ClientContext reset_ctx;
  ::vecstore::ResetIndexRequest reset_req;
  reset_req.set_kb_id("kb1");
  reset_req.set_version_id(1);
  ::vecstore::ResetIndexResponse reset_resp;
  ASSERT_TRUE(index_stub_->Reset(&reset_ctx, reset_req, &reset_resp).ok());

  grpc::ClientContext load_ctx;
  ::vecstore::LoadIndexRequest load_req;
  load_req.set_kb_id("kb1");
  load_req.set_version_id(1);
  load_req.set_path(save_path);
  ::vecstore::LoadIndexResponse load_resp;
  auto status = index_stub_->Load(&load_ctx, load_req, &load_resp);
  ASSERT_TRUE(status.ok()) << status.error_message();
  EXPECT_GT(load_resp.mem_bytes(), 0);

  grpc::ClientContext search_ctx;
  ::vecstore::SearchIndexRequest search_req;
  search_req.set_kb_id("kb1");
  search_req.set_version_id(1);
  search_req.set_top_k(3);
  for (int d = 0; d < 8; ++d) search_req.add_vector(static_cast<float>(0 + d));
  ::vecstore::SearchIndexResponse search_resp;
  status = index_stub_->Search(&search_ctx, search_req, &search_resp);
  ASSERT_TRUE(status.ok()) << status.error_message();
  ASSERT_GT(search_resp.results_size(), 0);
  EXPECT_EQ(search_resp.results(0).chunk_id(), "chunk-0");
}

// H5 of docs/参考/code-review-2026-09-24.md: Drop releases the resident index object.
// Search afterwards is NOT_FOUND — the object is gone, not merely emptied (which
// is what Reset does) — and the persisted artifact is untouched, so Load brings
// the version back.
TEST_F(GrpcServiceTest, VectorIndexDropReleasesTheResidentIndex) {
  grpc::ClientContext build_ctx;
  ::vecstore::BuildIndexRequest build_req;
  build_req.set_kb_id("kb-drop");
  build_req.set_version_id(1);
  build_req.set_metric(::vecstore::COSINE);
  for (int i = 0; i < 10; ++i) {
    auto* chunk = build_req.add_chunks();
    chunk->set_chunk_id("chunk-" + std::to_string(i));
    for (int d = 0; d < 8; ++d) chunk->add_vector(static_cast<float>(i + d));
  }
  ::vecstore::BuildIndexResponse build_resp;
  ASSERT_TRUE(index_stub_->Build(&build_ctx, build_req, &build_resp).ok());

  const std::string save_path = (test_dir_ / "dropped_index.bin").string();
  grpc::ClientContext save_ctx;
  ::vecstore::SaveIndexRequest save_req;
  save_req.set_kb_id("kb-drop");
  save_req.set_version_id(1);
  save_req.set_path(save_path);
  ::vecstore::SaveIndexResponse save_resp;
  ASSERT_TRUE(index_stub_->Save(&save_ctx, save_req, &save_resp).ok());

  ::vecstore::SearchIndexRequest search_req;
  search_req.set_kb_id("kb-drop");
  search_req.set_version_id(1);
  search_req.set_top_k(3);
  for (int d = 0; d < 8; ++d) search_req.add_vector(static_cast<float>(d));

  grpc::ClientContext before_ctx;
  ::vecstore::SearchIndexResponse before_resp;
  ASSERT_TRUE(index_stub_->Search(&before_ctx, search_req, &before_resp).ok());

  grpc::ClientContext drop_ctx;
  ::vecstore::DropIndexRequest drop_req;
  drop_req.set_kb_id("kb-drop");
  drop_req.set_version_id(1);
  ::vecstore::DropIndexResponse drop_resp;
  ASSERT_TRUE(index_stub_->Drop(&drop_ctx, drop_req, &drop_resp).ok());

  grpc::ClientContext after_ctx;
  ::vecstore::SearchIndexResponse after_resp;
  const grpc::Status after = index_stub_->Search(&after_ctx, search_req, &after_resp);
  EXPECT_EQ(after.error_code(), grpc::StatusCode::NOT_FOUND)
      << "a dropped index must be gone, not merely empty: " << after.error_message();

  // Idempotent: the caller may be reclaiming memory it does not own (another
  // node dropped it first, or the version was never resident here).
  grpc::ClientContext again_ctx;
  ::vecstore::DropIndexResponse again_resp;
  EXPECT_TRUE(index_stub_->Drop(&again_ctx, drop_req, &again_resp).ok());

  // Memory, not disk: the artifact is still there and Load restores the version.
  grpc::ClientContext load_ctx;
  ::vecstore::LoadIndexRequest load_req;
  load_req.set_kb_id("kb-drop");
  load_req.set_version_id(1);
  load_req.set_path(save_path);
  ::vecstore::LoadIndexResponse load_resp;
  ASSERT_TRUE(index_stub_->Load(&load_ctx, load_req, &load_resp).ok());

  grpc::ClientContext restored_ctx;
  ::vecstore::SearchIndexResponse restored_resp;
  ASSERT_TRUE(index_stub_->Search(&restored_ctx, search_req, &restored_resp).ok());
  ASSERT_GT(restored_resp.results_size(), 0);
}

TEST_F(GrpcServiceTest, RejectsUnsupportedQuantizer) {
  ::vecstore::BuildIndexRequest req;
  req.set_kb_id("kb");
  req.set_version_id(1);
  req.set_quantizer(static_cast<::vecstore::QuantizerTypeProto>(42));
  ::vecstore::BuildIndexResponse resp;
  grpc::ClientContext ctx;
  EXPECT_EQ(index_stub_->Build(&ctx, req, &resp).error_code(), grpc::StatusCode::INVALID_ARGUMENT);
}

TEST_F(GrpcServiceTest, SQ8SearchWithEmptyChunkStore) {
  const std::string kb_id = "kb-quant-e2e";
  constexpr int kDim = 16;
  constexpr int kNumChunks = 60;

  std::mt19937 rng(2026);
  std::uniform_real_distribution<float> dist(-1.0f, 1.0f);
  std::vector<std::vector<float>> vecs;
  for (int i = 0; i < kNumChunks; ++i) {
    std::vector<float> v(kDim);
    for (auto& x : v) x = dist(rng);
    vecs.push_back(v);
  }

  ::vecstore::BuildIndexRequest build_req;
  build_req.set_kb_id(kb_id);
  build_req.set_version_id(1);
  build_req.set_metric(::vecstore::COSINE);
  build_req.set_quantizer(::vecstore::QUANTIZER_SQ8);
  for (int i = 0; i < kNumChunks; ++i) {
    auto* chunk = build_req.add_chunks();
    chunk->set_chunk_id("chunk-" + std::to_string(i));
    for (float x : vecs[i]) chunk->add_vector(x);
  }
  ::vecstore::BuildIndexResponse build_resp;
  grpc::ClientContext build_ctx;
  auto status = index_stub_->Build(&build_ctx, build_req, &build_resp);
  ASSERT_TRUE(status.ok()) << status.error_message();
  // The vecstore reports the quantized index's memory estimate (used by
  // the Go IndexManager's byte-budget LRU accounting, v12.md 3.3).
  EXPECT_GT(build_resp.mem_bytes(), 0);

  // Strict lifecycle (v12 2.6): seal BUILDING→READY via Save before
  // searching, mirroring the product sequence.
  std::string save_path = (test_dir_ / "quant_saved.bin").string();
  grpc::ClientContext save_ctx2;
  ::vecstore::SaveIndexRequest save_req2;
  save_req2.set_kb_id(kb_id);
  save_req2.set_version_id(1);
  save_req2.set_path(save_path);
  ::vecstore::SaveIndexResponse save_resp2;
  ASSERT_TRUE(index_stub_->Save(&save_ctx2, save_req2, &save_resp2).ok());

  ::vecstore::SearchIndexRequest search_req;
  search_req.set_kb_id(kb_id);
  search_req.set_version_id(1);
  search_req.set_top_k(3);
  for (float x : vecs[0]) search_req.add_vector(x);
  ::vecstore::SearchIndexResponse search_resp;
  grpc::ClientContext search_ctx2;
  status = index_stub_->Search(&search_ctx2, search_req, &search_resp);
  ASSERT_TRUE(status.ok()) << status.error_message();
  ASSERT_GT(search_resp.results_size(), 0);
  EXPECT_EQ(search_resp.results(0).chunk_id(), "chunk-0");
  EXPECT_NEAR(search_resp.results(0).score(), 1.f, 0.02f);
}

// SearchWhileBuildingIsRejected verifies the strict lifecycle (v12 2.6):
// an index that was built but not yet Save-sealed is BUILDING, and Search
// must fail with FAILED_PRECONDITION instead of racing the build.
TEST_F(GrpcServiceTest, SearchWhileBuildingIsRejected) {
  ::vecstore::BuildIndexRequest build_req;
  build_req.set_kb_id("kb-building");
  build_req.set_version_id(1);
  build_req.set_metric(::vecstore::COSINE);
  for (int i = 0; i < 10; ++i) {
    auto* chunk = build_req.add_chunks();
    chunk->set_chunk_id("chunk-" + std::to_string(i));
    for (int d = 0; d < 8; ++d) chunk->add_vector(static_cast<float>(i + d));
  }
  ::vecstore::BuildIndexResponse build_resp;
  grpc::ClientContext build_ctx;
  ASSERT_TRUE(index_stub_->Build(&build_ctx, build_req, &build_resp).ok());
  // NOTE: no Save — the index stays BUILDING.

  ::vecstore::SearchIndexRequest search_req;
  search_req.set_kb_id("kb-building");
  search_req.set_version_id(1);
  search_req.set_top_k(3);
  for (int d = 0; d < 8; ++d) search_req.add_vector(static_cast<float>(d));
  ::vecstore::SearchIndexResponse search_resp;
  grpc::ClientContext search_ctx;
  auto status = index_stub_->Search(&search_ctx, search_req, &search_resp);
  EXPECT_EQ(status.error_code(), grpc::StatusCode::FAILED_PRECONDITION);
}

TEST_F(GrpcServiceTest, VectorIndexClampsHugeSearchBudgets) {
  grpc::ClientContext build_ctx;
  ::vecstore::BuildIndexRequest build_req;
  build_req.set_kb_id("kb-clamp");
  build_req.set_version_id(1);
  build_req.set_metric(::vecstore::COSINE);
  for (int i = 0; i < 20; ++i) {
    auto* chunk = build_req.add_chunks();
    chunk->set_chunk_id("chunk-" + std::to_string(i));
    for (int d = 0; d < 8; ++d) chunk->add_vector(static_cast<float>(i + d));
  }
  ::vecstore::BuildIndexResponse build_resp;
  ASSERT_TRUE(index_stub_->Build(&build_ctx, build_req, &build_resp).ok());

  grpc::ClientContext save_ctx;
  ::vecstore::SaveIndexRequest save_req;
  save_req.set_kb_id("kb-clamp");
  save_req.set_version_id(1);
  save_req.set_path((test_dir_ / "clamp.bin").string());
  ::vecstore::SaveIndexResponse save_resp;
  ASSERT_TRUE(index_stub_->Save(&save_ctx, save_req, &save_resp).ok());

  for (int32_t top_k : {1000000000, 1024}) {
    grpc::ClientContext ctx;
    ::vecstore::SearchIndexRequest req;
    req.set_kb_id("kb-clamp");
    req.set_version_id(1);
    req.set_top_k(top_k);
    for (int d = 0; d < 8; ++d) req.add_vector(static_cast<float>(d));
    ::vecstore::SearchIndexResponse resp;
    const grpc::Status status = index_stub_->Search(&ctx, req, &resp);
    EXPECT_TRUE(status.ok()) << "top_k=" << top_k << ": " << status.error_message();
    EXPECT_LE(resp.results_size(), 4096) << "results must stay bounded";
  }
}

// M4 of docs/参考/code-review-2026-09-24.md: these RPCs take a filesystem path from the
// caller, and the vecstore listener is unauthenticated — so without a bound they are
// arbitrary file write and read as the vecstore process.
TEST_F(GrpcServiceTest, IndexRpcsRefusePathsOutsideTheIndexDir) {
  const std::string outside = (fs::temp_directory_path() / "stratum-outside-m4").string();
  const std::string outside_index = outside + "/evil.index";
  fs::remove_all(outside);

  grpc::ClientContext save_ctx;
  ::vecstore::SaveIndexRequest save_req;
  save_req.set_kb_id("kb-1");
  save_req.set_version_id(1);
  save_req.set_path(outside_index);
  ::vecstore::SaveIndexResponse save_resp;
  const grpc::Status saved = index_stub_->Save(&save_ctx, save_req, &save_resp);
  EXPECT_EQ(saved.error_code(), grpc::StatusCode::INVALID_ARGUMENT)
      << "a path outside the configured index directories must be refused";
  EXPECT_FALSE(fs::exists(outside_index)) << "and nothing may be written there";

  grpc::ClientContext load_ctx;
  ::vecstore::LoadIndexRequest load_req;
  load_req.set_kb_id("kb-1");
  load_req.set_version_id(1);
  load_req.set_path("/etc/passwd");
  ::vecstore::LoadIndexResponse load_resp;
  EXPECT_EQ(index_stub_->Load(&load_ctx, load_req, &load_resp).error_code(),
            grpc::StatusCode::INVALID_ARGUMENT);

  grpc::ClientContext exists_ctx;
  ::vecstore::ExistsIndexRequest exists_req;
  exists_req.set_kb_id("kb-1");
  exists_req.set_version_id(1);
  exists_req.set_path("/etc/passwd");
  ::vecstore::ExistsIndexResponse exists_resp;
  EXPECT_EQ(index_stub_->ExistsIndex(&exists_ctx, exists_req, &exists_resp).error_code(),
            grpc::StatusCode::INVALID_ARGUMENT);

  // A traversal from inside the allowed root must not escape it either.
  grpc::ClientContext escape_ctx;
  ::vecstore::SaveIndexRequest escape_req;
  escape_req.set_kb_id("kb-1");
  escape_req.set_version_id(1);
  escape_req.set_path((test_dir_ / ".." / ".." / ".." / ".." / "tmp" / "evil.index").string());
  ::vecstore::SaveIndexResponse escape_resp;
  EXPECT_EQ(index_stub_->Save(&escape_ctx, escape_req, &escape_resp).error_code(),
            grpc::StatusCode::INVALID_ARGUMENT)
      << "normalization must happen before the prefix check";
}

// M5 of docs/参考/code-review-2026-09-24.md: SearchTopN validates the query vector
// against the SIDECAR's dimension but hands it to Faiss as raw->d floats, so a
// sidecar whose dim is smaller than the file's turns every search into an
// out-of-bounds read. Load must refuse the pair.
TEST_F(GrpcServiceTest, LoadRefusesASidecarWhoseDimensionDisagrees) {
  const std::string path = (test_dir_ / "dim-mismatch.index").string();
  {
    faiss::IndexFlat flat(8, faiss::METRIC_INNER_PRODUCT);
    std::vector<float> vectors(16, 0.25f);
    flat.add(2, vectors.data());
    faiss::write_index(&flat, path.c_str());
  }
  {
    // Legacy sidecar (no magic): first line is the dimension, and it disagrees
    // with the file's 8.
    std::ofstream sidecar(path + ".ids");
    ASSERT_TRUE(sidecar.good());
    sidecar << 4 << "\n" << 0 << "\nchunk-a\nchunk-b\n";
  }

  grpc::ClientContext ctx;
  ::vecstore::LoadIndexRequest req;
  req.set_kb_id("kb-dim");
  req.set_version_id(1);
  req.set_path(path);
  ::vecstore::LoadIndexResponse resp;
  const grpc::Status status = index_stub_->Load(&ctx, req, &resp);
  EXPECT_FALSE(status.ok());
  EXPECT_EQ(status.error_code(), grpc::StatusCode::INTERNAL)
      << "a mismatched sidecar is a broken artifact, not a valid index";
}

// M6 of docs/参考/code-review-2026-09-24.md: gRPC-C++ has no interceptor chain, so a
// handler that lets a C++ exception escape takes the process down. faiss::read_index
// on a file that is not an index is exactly that case.
TEST_F(GrpcServiceTest, LoadOfAMalformedIndexFileAnswersInternalInsteadOfDying) {
  const std::string path = (test_dir_ / "malformed.index").string();
  {
    std::ofstream out(path, std::ios::binary);
    ASSERT_TRUE(out.good());
    const std::string junk(512, '\x7f');
    out.write(junk.data(), static_cast<std::streamsize>(junk.size()));
  }
  {
    // A sidecar that would otherwise pass its own checks: the failure has to come
    // from the index file itself.
    std::ofstream sidecar(path + ".ids");
    ASSERT_TRUE(sidecar.good());
    sidecar << 8 << "\n" << 0 << "\nchunk-a\n";
  }

  grpc::ClientContext ctx;
  ::vecstore::LoadIndexRequest req;
  req.set_kb_id("kb-junk");
  req.set_version_id(1);
  req.set_path(path);
  ::vecstore::LoadIndexResponse resp;
  const grpc::Status status = index_stub_->Load(&ctx, req, &resp);
  EXPECT_EQ(status.error_code(), grpc::StatusCode::INTERNAL)
      << "an exception must become INTERNAL, not terminate the process";

  // And the process is demonstrably still serving: the RPC after the one that threw
  // works.
  grpc::ClientContext after_ctx;
  ::vecstore::DiskUsageRequest after_req;
  ::vecstore::DiskUsageResponse after_resp;
  EXPECT_TRUE(chunk_stub_->DiskUsage(&after_ctx, after_req, &after_resp).ok());
}

// H6 of docs/参考/code-review-2026-09-24.md: Search resolves its index under mu_ and then
// uses it with the lock released. A concurrent Build can
// replace that entry inside the window — a §8.6a cold reshape, or a KB quantizer
// change — and with the map holding unique_ptr that replacement destroyed the object
// the search was still dereferencing. indexes_ holds shared_ptr now, and the search's
// own copy keeps it alive.
//
// The assertion here is "still serving, nothing corrupted". A use-after-free does not
// reliably crash without a sanitizer, which is why the same test is also run under
// ASan (see the vecstore notes in docs/参考/code-review-2026-09-24.md): the load-bearing
// part of this fixture is that it drives the exact interleaving.
TEST_F(GrpcServiceTest, ConcurrentReshapeDoesNotFreeTheIndexBeingSearched) {
  constexpr int kDim = 8;
  constexpr int kChunks = 200;
  const std::string kb = "kb-reshape-race";

  auto build = [&](::vecstore::QuantizerTypeProto quantizer) {
    grpc::ClientContext ctx;
    ::vecstore::BuildIndexRequest req;
    req.set_kb_id(kb);
    req.set_version_id(1);
    req.set_metric(::vecstore::COSINE);
    req.set_quantizer(quantizer);
    for (int i = 0; i < kChunks; ++i) {
      auto* chunk = req.add_chunks();
      chunk->set_chunk_id("chunk-" + std::to_string(i));
      for (int d = 0; d < kDim; ++d) {
        chunk->add_vector(static_cast<float>((i + d) % 11) - 5.0f);
      }
    }
    ::vecstore::BuildIndexResponse resp;
    const grpc::Status status = index_stub_->Build(&ctx, req, &resp);
    EXPECT_TRUE(status.ok()) << status.error_message();
    return status.ok();
  };

  // Exercise replacement while readers hold a quantized index.
  ASSERT_TRUE(build(::vecstore::QUANTIZER_SQ8));
  {
    grpc::ClientContext ctx;
    ::vecstore::SaveIndexRequest req;
    req.set_kb_id(kb);
    req.set_version_id(1);
    req.set_path((test_dir_ / "reshape-race.bin").string());
    ::vecstore::SaveIndexResponse resp;
    ASSERT_TRUE(index_stub_->Save(&ctx, req, &resp).ok());
  }

  std::atomic<bool> stop{false};
  std::atomic<int> searches_ok{0};
  std::atomic<int> searches_refused{0};
  std::thread searcher([&] {
    while (!stop.load(std::memory_order_relaxed)) {
      grpc::ClientContext ctx;
      ::vecstore::SearchIndexRequest req;
      req.set_kb_id(kb);
      req.set_version_id(1);
      req.set_top_k(5);
      for (int d = 0; d < kDim; ++d) req.add_vector(static_cast<float>(d % 3) - 1.0f);
      ::vecstore::SearchIndexResponse resp;
      const grpc::Status status = index_stub_->Search(&ctx, req, &resp);
      if (status.ok()) {
        searches_ok.fetch_add(1, std::memory_order_relaxed);
      } else {
        // A build in progress legitimately refuses (BUILDING is not queryable).
        searches_refused.fetch_add(1, std::memory_order_relaxed);
      }
    }
  });

  // Reshape under the searcher: every iteration replaces the resident object.
  for (int i = 0; i < 60; ++i) {
    if (!build(i % 2 == 0 ? ::vecstore::QUANTIZER_FP16 : ::vecstore::QUANTIZER_SQ8)) {
      break;
    }
  }
  stop.store(true);
  searcher.join();

  // The interchange happened (both sides made progress), and the process is still
  // serving — the point of the fix is that neither crashed.
  EXPECT_GT(searches_ok.load() + searches_refused.load(), 0);
  grpc::ClientContext after_ctx;
  ::vecstore::DiskUsageRequest after_req;
  ::vecstore::DiskUsageResponse after_resp;
  EXPECT_TRUE(chunk_stub_->DiskUsage(&after_ctx, after_req, &after_resp).ok());

  // Seal the last build so the final search is against a READY index: a BUILDING one
  // legitimately refuses, and what this asserts is that the object is still whole.
  {
    grpc::ClientContext ctx;
    ::vecstore::SaveIndexRequest req;
    req.set_kb_id(kb);
    req.set_version_id(1);
    req.set_path((test_dir_ / "reshape-race.bin").string());
    ::vecstore::SaveIndexResponse resp;
    ASSERT_TRUE(index_stub_->Save(&ctx, req, &resp).ok());
  }

  grpc::ClientContext final_ctx;
  ::vecstore::SearchIndexRequest final_req;
  final_req.set_kb_id(kb);
  final_req.set_version_id(1);
  final_req.set_top_k(5);
  for (int d = 0; d < kDim; ++d) final_req.add_vector(static_cast<float>(d % 3) - 1.0f);
  ::vecstore::SearchIndexResponse final_resp;
  const grpc::Status final_status = index_stub_->Search(&final_ctx, final_req, &final_resp);
  EXPECT_TRUE(final_status.ok()) << final_status.error_message();
}

// mu_ in VectorIndexServiceImpl used to be held for the WHOLE of every index RPC,
// the long ones included: Build trains and inserts a whole version, Save writes
// the Faiss file, hashes it and fsyncs it, Load reads it back. That one mutex
// serves the entire process — every knowledge base, every version — so a build in
// flight queued every OTHER key's Search behind it: a query for a knowledge base
// nobody was writing waited seconds for work it had nothing to do with.
//
// The lookup now takes mu_ and releases it before the work starts; ordering within
// one key is left to the instance's own state_mu_. This is the test that fails if
// the lock creeps back over the work: a Search against a small READY index must
// finish WHILE a much larger Build of another key is still running. With the old
// shape the search returned only after that build finished, queued behind its
// train.
TEST_F(GrpcServiceTest, LongBuildOfOneKeyDoesNotBlockSearchOnAnother) {
  constexpr int kQuietDim = 8;
  constexpr int kBusyDim = 8;
  // One RPC, so the payload has to stay under gRPC's 4 MiB default:
  // 30000 x 8 dims x 4 B ≈ 0.9 MiB of vectors, plus the ids.
  constexpr int kBusyChunks = 30000;
  const std::string quiet_kb = "kb-quiet-for-slow-build";
  const std::string busy_kb = "kb-busy-slow-build";

  // The index that gets searched: small, and Save-sealed so it is READY.
  {
    grpc::ClientContext ctx;
    ::vecstore::BuildIndexRequest req;
    req.set_kb_id(quiet_kb);
    req.set_version_id(1);
    req.set_metric(::vecstore::COSINE);
    for (int i = 0; i < 100; ++i) {
      auto* chunk = req.add_chunks();
      chunk->set_chunk_id("quiet-" + std::to_string(i));
      for (int d = 0; d < kQuietDim; ++d) {
        chunk->add_vector(static_cast<float>((i + d) % 7) - 3.0f);
      }
    }
    ::vecstore::BuildIndexResponse resp;
    ASSERT_TRUE(index_stub_->Build(&ctx, req, &resp).ok());
  }
  {
    grpc::ClientContext ctx;
    ::vecstore::SaveIndexRequest req;
    req.set_kb_id(quiet_kb);
    req.set_version_id(1);
    req.set_path((test_dir_ / "quiet-for-slow-build.bin").string());
    ::vecstore::SaveIndexResponse resp;
    ASSERT_TRUE(index_stub_->Save(&ctx, req, &resp).ok());
  }

  auto search_quiet = [&](grpc::Status* out_status, int* out_results,
                          std::chrono::microseconds* out_elapsed) {
    grpc::ClientContext ctx;
    ::vecstore::SearchIndexRequest req;
    req.set_kb_id(quiet_kb);
    req.set_version_id(1);
    req.set_top_k(5);
    for (int d = 0; d < kQuietDim; ++d) {
      req.add_vector(static_cast<float>(d % 3) - 1.0f);
    }
    ::vecstore::SearchIndexResponse resp;
    const auto start = std::chrono::steady_clock::now();
    const grpc::Status status = index_stub_->Search(&ctx, req, &resp);
    *out_elapsed = std::chrono::duration_cast<std::chrono::microseconds>(
        std::chrono::steady_clock::now() - start);
    *out_status = status;
    *out_results = resp.results_size();
  };

  // Warms the channel and gives the baseline this test's threshold is read
  // against: the same search, with nothing else going on.
  grpc::Status warm_status;
  int warm_results = 0;
  std::chrono::microseconds warm_elapsed{};
  search_quiet(&warm_status, &warm_results, &warm_elapsed);
  ASSERT_TRUE(warm_status.ok()) << warm_status.error_message();
  ASSERT_GT(warm_results, 0);

  std::atomic<bool> build_started{false};
  std::atomic<bool> build_done{false};
  std::thread builder([&] {
    grpc::ClientContext ctx;
    ::vecstore::BuildIndexRequest req;
    req.set_kb_id(busy_kb);
    req.set_version_id(1);
    req.set_metric(::vecstore::COSINE);
    for (int i = 0; i < kBusyChunks; ++i) {
      auto* chunk = req.add_chunks();
      chunk->set_chunk_id("busy-" + std::to_string(i));
      for (int d = 0; d < kBusyDim; ++d) {
        chunk->add_vector(static_cast<float>((i * 31 + d) % 17) - 8.0f);
      }
    }
    build_started.store(true, std::memory_order_release);
    ::vecstore::BuildIndexResponse resp;
    const grpc::Status status = index_stub_->Build(&ctx, req, &resp);
    EXPECT_TRUE(status.ok()) << status.error_message();
    build_done.store(true, std::memory_order_release);
  });

  while (!build_started.load(std::memory_order_acquire)) {
    std::this_thread::sleep_for(std::chrono::milliseconds(1));
  }
  // Let the request reach the server and get as far as training before searching:
  // the case under test is a search overlapping a build that is under way.
  std::this_thread::sleep_for(std::chrono::milliseconds(100));

  grpc::Status race_status;
  int race_results = 0;
  std::chrono::microseconds race_elapsed{};
  search_quiet(&race_status, &race_results, &race_elapsed);
  const bool build_was_still_running = !build_done.load(std::memory_order_acquire);
  builder.join();

  ASSERT_TRUE(race_status.ok()) << race_status.error_message();
  EXPECT_GT(race_results, 0);
  // The load-bearing assertion. Queued behind the process-wide mutex, this search
  // waited for the whole remaining build (seconds for this many vectors); with the
  // lookup released, it costs what the warm-up search cost.
  EXPECT_LT(race_elapsed.count(), 400000)  // 400 ms
      << "search took " << race_elapsed.count() / 1000
      << " ms while another key's build was running (baseline " << warm_elapsed.count() / 1000
      << " ms, build still running: " << build_was_still_running << ")";
  // ...and it overlapped the build rather than merely racing ahead of it. If this
  // fires, the build finished faster than the 100 ms hand-off (raise kBusyChunks):
  // the numbers above then say nothing about lock scope.
  EXPECT_TRUE(build_was_still_running)
      << "the build finished before the search was issued, so the overlap this "
         "test needs did not happen";
}

// ---------------------------------------------------------------------------
// Server keepalive
// ---------------------------------------------------------------------------

// FindArg returns the value of key in args, or nullptr when it is absent.
const int* FindArg(const std::vector<std::pair<std::string, int>>& args, const char* key) {
  for (const auto& arg : args) {
    if (arg.first == key) {
      return &arg.second;
    }
  }
  return nullptr;
}

// ServerAsksForAKeepaliveItsPeersCanLiveWith pins the policy the vecstore hands
// gRPC so that a client which vanished WITHOUT closing its connection stops
// costing it work — and the bound that keeps that ping from being GOAWAY'd by the
// peer.
//
// Why the ARGUMENTS rather than the behaviour: the behaviour is gRPC's, and it was
// measured once with a throwaway probe (a handler sampling IsCancelled once per
// millisecond while the client froze itself, i.e. no FIN and no RST, which is what
// SIGKILL and a cut link look like): with keepalive off the server still did not
// know after 6 s; with time 200 ms / timeout 300 ms it knew after 701 ms. What
// belongs to this repository is the CHOICE — the numbers and their compatibility
// bound — so those are what is asserted here.
TEST(VecstoreKeepaliveTest, ServerAsksForAKeepaliveItsPeersCanLiveWith) {
  const std::vector<std::pair<std::string, int>> defaults = ServerKeepaliveArgs(ServerKeepalive{});

  const int* time_ms = FindArg(defaults, GRPC_ARG_KEEPALIVE_TIME_MS);
  const int* timeout_ms = FindArg(defaults, GRPC_ARG_KEEPALIVE_TIMEOUT_MS);
  const int* permit_without_calls = FindArg(defaults, GRPC_ARG_KEEPALIVE_PERMIT_WITHOUT_CALLS);
  ASSERT_NE(time_ms, nullptr);
  ASSERT_NE(timeout_ms, nullptr);
  ASSERT_NE(permit_without_calls, nullptr);

  // Pings stay tied to in-flight calls. The situation this policy exists for is a
  // handler working on something the caller no longer wants, so pinging idle
  // connections would buy nothing while spending the peer's ping budget.
  EXPECT_EQ(*permit_without_calls, 0);

  // The compatibility bound, and the reason the default is 5 minutes rather than
  // something useful-looking like 30 s: gRPC C-core treats a ping that arrives less
  // than GRPC_ARG_HTTP2_MIN_RECV_PING_INTERVAL_WITHOUT_DATA_MS (default 5 minutes)
  // after the previous one, with no data in between, as a strike, and after
  // GRPC_ARG_HTTP2_MAX_PING_STRIKES (default 2) it answers
  // GOAWAY(ENHANCE_YOUR_CALM, "too_many_pings"). Sending faster than the peer's own
  // default would therefore break exactly the clients that did not relax theirs —
  // so the default must not go below it. grpc-go does not enforce on the client
  // side (its pingStrikes live in internal/transport/http2_server.go only), but the
  // server cannot assume every peer on its port is grpc-go.
  EXPECT_GE(*time_ms, 300000);
  EXPECT_GT(*timeout_ms, 0);
  EXPECT_LE(*timeout_ms, 60000);

  // Overrides reach gRPC unchanged: a deployment whose clients all relaxed their
  // enforcement can ask for a faster probe.
  ServerKeepalive custom;
  custom.time_ms = 60000;
  custom.timeout_ms = 5000;
  const std::vector<std::pair<std::string, int>> args = ServerKeepaliveArgs(custom);
  ASSERT_NE(FindArg(args, GRPC_ARG_KEEPALIVE_TIME_MS), nullptr);
  ASSERT_NE(FindArg(args, GRPC_ARG_KEEPALIVE_TIMEOUT_MS), nullptr);
  EXPECT_EQ(*FindArg(args, GRPC_ARG_KEEPALIVE_TIME_MS), 60000);
  EXPECT_EQ(*FindArg(args, GRPC_ARG_KEEPALIVE_TIMEOUT_MS), 5000);
  EXPECT_EQ(*FindArg(args, GRPC_ARG_KEEPALIVE_PERMIT_WITHOUT_CALLS), 0);
}

// C3 of docs/参考/code-review-2026-10-18.md.
//
// The allow-list is the only thing confining the on-disk index RPCs, so a root that
// CONTAINS the chunk store confines them to include the store: Save() writes through a
// temp file and a rename, so one Save() naming <rocksdb>/CURRENT replaces RocksDB's
// engine file and the store never opens again. The excluded root keeps the store
// unreachable while still allowing a wide root — which is what a test or an ad-hoc run
// legitimately uses.
TEST_F(GrpcServiceTest, SaveRefusesAPathInsideTheChunkStore) {
  const fs::path store = test_dir_ / "rocksdb2";
  auto storage_or = RocksDBChunkStorage::Open(store.string());
  ASSERT_TRUE(storage_or.ok()) << storage_or.status();

  // An allowed root that contains the store, plus the store itself excluded.
  VecstoreGrpcServer server(std::move(storage_or.value()),
                            std::vector<std::string>{test_dir_.string()}, {},
                            std::vector<std::string>{store.string()});
  int port = server.StartOnLoopbackWithEphemeralPort();
  ASSERT_GT(port, 0) << "server failed to bind to a port";
  auto channel =
      grpc::CreateChannel("127.0.0.1:" + std::to_string(port), grpc::InsecureChannelCredentials());
  auto stub = ::vecstore::VectorIndexService::NewStub(channel);

  // Something real to save.
  grpc::ClientContext build_ctx;
  ::vecstore::BuildIndexRequest build_req;
  build_req.set_kb_id("kb1");
  build_req.set_version_id(1);
  build_req.set_metric(::vecstore::COSINE);
  for (int i = 0; i < 20; ++i) {
    auto* chunk = build_req.add_chunks();
    chunk->set_chunk_id("chunk-" + std::to_string(i));
    for (int d = 0; d < 8; ++d) {
      chunk->add_vector(static_cast<float>((i + d) % 7) - 3.0f);
    }
  }
  ::vecstore::BuildIndexResponse build_resp;
  ASSERT_TRUE(stub->Build(&build_ctx, build_req, &build_resp).ok());

  // Saving onto something RocksDB owns is refused, and nothing is written.
  const fs::path engine_file = store / "CURRENT";
  grpc::ClientContext bad_ctx;
  ::vecstore::SaveIndexRequest bad_req;
  bad_req.set_kb_id("kb1");
  bad_req.set_version_id(1);
  bad_req.set_path(engine_file.string());
  ::vecstore::SaveIndexResponse bad_resp;
  const grpc::Status bad = stub->Save(&bad_ctx, bad_req, &bad_resp);
  EXPECT_EQ(bad.error_code(), grpc::StatusCode::INVALID_ARGUMENT)
      << "a root that contains the chunk store must not let Save reach it";
  EXPECT_TRUE(fs::exists(engine_file))
      << "and the engine file must still be there (unchanged, not replaced)";
  EXPECT_FALSE(fs::exists(engine_file.string() + ".tmp"))
      << "no temp file may be left behind either";

  // The same call into an ordinary path under the allowed root still works.
  grpc::ClientContext ok_ctx;
  ::vecstore::SaveIndexRequest ok_req;
  ok_req.set_kb_id("kb1");
  ok_req.set_version_id(1);
  ok_req.set_path((test_dir_ / "fine.index").string());
  ::vecstore::SaveIndexResponse ok_resp;
  EXPECT_TRUE(stub->Save(&ok_ctx, ok_req, &ok_resp).ok())
      << "excluding the store must not narrow anything else";

  server.Shutdown();
}

}  // namespace
}  // namespace vecstore
}  // namespace stratum
