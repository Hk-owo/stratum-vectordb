// Cancellation and successful single-stage queries on a loopback gRPC server.
#include <chrono>
#include <condition_variable>
#include <filesystem>
#include <memory>
#include <mutex>
#include <optional>
#include <random>
#include <string>
#include <thread>
#include <vector>

#include "absl/status/statusor.h"
#include "grpcpp/grpcpp.h"
#include "grpcpp/support/server_interceptor.h"
#include "gtest/gtest.h"
#include "vecstore.grpc.pb.h"
#include "vecstore/src/grpc_service.h"

namespace stratum {
namespace vecstore {
namespace {

namespace fs = std::filesystem;

constexpr int kDim = 32;
constexpr int kChunks = 200;

std::vector<float> RandomVector(std::mt19937& rng) {
  std::uniform_real_distribution<float> dist(-1.0f, 1.0f);
  std::vector<float> v(kDim);
  for (auto& x : v) {
    x = dist(rng);
  }
  return v;
}

// StatusRecorder holds the last status a recorded RPC ended with, written by the
// server's own thread and read by the test's.
class StatusRecorder {
 public:
  void Record(const grpc::Status& status) {
    std::lock_guard<std::mutex> lock(mu_);
    status_ = status;
  }

  // WaitFor returns the recorded status, or nullopt if none arrived in time.
  std::optional<grpc::Status> WaitFor(std::chrono::milliseconds timeout) const {
    const auto deadline = std::chrono::steady_clock::now() + timeout;
    while (std::chrono::steady_clock::now() < deadline) {
      {
        std::lock_guard<std::mutex> lock(mu_);
        if (status_.has_value()) {
          return status_;
        }
      }
      std::this_thread::sleep_for(std::chrono::milliseconds(2));
    }
    return std::nullopt;
  }

 private:
  mutable std::mutex mu_;
  std::optional<grpc::Status> status_;
};

// SearchMethod is the one RPC these tests care about. The recorder must be scoped
// to it: seeding an index goes through the SAME server (BuildIndex then SaveIndex),
// and a recorder that watched every RPC answered "the server returned OK" with the
// seeding's status before the search it was supposed to be watching had finished.
// That is not hypothetical — it is exactly how this test first failed, reporting OK
// for a search whose seam check had in fact fired.
const std::string SearchMethod() {
  return std::string("/") + ::vecstore::VectorIndexService::service_full_name() + "/Search";
}

class RecorderInterceptor final : public grpc::experimental::Interceptor {
 public:
  explicit RecorderInterceptor(StatusRecorder* recorder) : recorder_(recorder) {}

  void Intercept(grpc::experimental::InterceptorBatchMethods* methods) override {
    if (methods->QueryInterceptionHookPoint(
            grpc::experimental::InterceptionHookPoints::PRE_SEND_STATUS)) {
      recorder_->Record(methods->GetSendStatus());
    }
    methods->Proceed();
  }

 private:
  StatusRecorder* recorder_;
};

class RecorderFactory final : public grpc::experimental::ServerInterceptorFactoryInterface {
 public:
  explicit RecorderFactory(StatusRecorder* recorder) : recorder_(recorder) {}

  grpc::experimental::Interceptor* CreateServerInterceptor(
      grpc::experimental::ServerRpcInfo* info) override {
    // Only the RPC under test; the seeding calls are ignored, and returning nullptr
    // for an RPC is the documented way to opt out.
    if (std::string(info->method()) != SearchMethod()) {
      return nullptr;
    }
    return new RecorderInterceptor(recorder_);
  }

 private:
  StatusRecorder* recorder_;
};

class CancellationE2ETest : public ::testing::Test {
 protected:
  void SetUp() override {
    test_dir_ = fs::temp_directory_path() /
                ("stratum_cancel_e2e_" + std::to_string(reinterpret_cast<uintptr_t>(this)));
    fs::remove_all(test_dir_);
    fs::create_directories(test_dir_);

    // Production service class, production path allow-list.
    service_ =
        std::make_unique<VectorIndexServiceImpl>(std::vector<std::string>{test_dir_.string()});

    grpc::ServerBuilder builder;
    int port = 0;
    builder.AddListeningPort("127.0.0.1:0", grpc::InsecureServerCredentials(), &port);
    builder.RegisterService(service_.get());
    std::vector<std::unique_ptr<grpc::experimental::ServerInterceptorFactoryInterface>> creators;
    creators.push_back(std::make_unique<RecorderFactory>(&recorder_));
    builder.experimental().SetInterceptorCreators(std::move(creators));
    server_ = builder.BuildAndStart();
    ASSERT_NE(server_, nullptr) << "server failed to bind";

    channel_ = grpc::CreateChannel("127.0.0.1:" + std::to_string(port),
                                   grpc::InsecureChannelCredentials());
    stub_ = ::vecstore::VectorIndexService::NewStub(channel_);
  }

  void TearDown() override {
    if (caller_ctx_ != nullptr) {
      caller_ctx_->TryCancel();
    }
    if (server_ != nullptr) {
      server_->Shutdown();
    }
    fs::remove_all(test_dir_);
  }

  void SeedQuantizedIndex() {
    std::mt19937 rng(2024);
    grpc::ClientContext build_ctx;
    ::vecstore::BuildIndexRequest build;
    build.set_kb_id(kb_id_);
    build.set_version_id(1);
    build.set_metric(::vecstore::COSINE);
    build.set_quantizer(::vecstore::QUANTIZER_SQ8);
    for (int i = 0; i < kChunks; ++i) {
      const std::string chunk_id = "c-" + std::to_string(i);
      const std::vector<float> v = RandomVector(rng);
      auto* chunk = build.add_chunks();
      chunk->set_chunk_id(chunk_id);
      for (float x : v) {
        chunk->add_vector(x);
      }
    }
    ::vecstore::BuildIndexResponse build_resp;
    ASSERT_TRUE(stub_->Build(&build_ctx, build, &build_resp).ok()) << build_resp.DebugString();

    grpc::ClientContext save_ctx;
    ::vecstore::SaveIndexRequest save;
    save.set_kb_id(kb_id_);
    save.set_version_id(1);
    save.set_path((test_dir_ / "cancel-e2e.bin").string());
    ::vecstore::SaveIndexResponse save_resp;
    ASSERT_TRUE(stub_->Save(&save_ctx, save, &save_resp).ok());
  }

  ::vecstore::SearchIndexRequest MakeSearchRequest() {
    std::mt19937 rng(7);
    ::vecstore::SearchIndexRequest req;
    req.set_kb_id(kb_id_);
    req.set_version_id(1);
    req.set_top_k(5);
    for (float x : RandomVector(rng)) {
      req.add_vector(x);
    }
    return req;
  }

  fs::path test_dir_;
  std::unique_ptr<VectorIndexServiceImpl> service_;
  std::unique_ptr<grpc::Server> server_;
  std::shared_ptr<grpc::Channel> channel_;
  std::unique_ptr<::vecstore::VectorIndexService::Stub> stub_;
  StatusRecorder recorder_;
  const std::string kb_id_ = "kb-cancel-e2e";

  std::unique_ptr<grpc::ClientContext> caller_ctx_;
  grpc::Status client_status_;
  ::vecstore::SearchIndexResponse search_resp_;
};

TEST_F(CancellationE2ETest, CancelledSearchReturnsNoResults) {
  ASSERT_NO_FATAL_FAILURE(SeedQuantizedIndex());
  grpc::ClientContext ctx;
  ctx.TryCancel();
  EXPECT_EQ(stub_->Search(&ctx, MakeSearchRequest(), &search_resp_).error_code(),
            grpc::StatusCode::CANCELLED);
  EXPECT_EQ(search_resp_.results_size(), 0);
}

TEST_F(CancellationE2ETest, ExpiredSearchReturnsNoResults) {
  ASSERT_NO_FATAL_FAILURE(SeedQuantizedIndex());
  grpc::ClientContext ctx;
  ctx.set_deadline(std::chrono::system_clock::now() - std::chrono::seconds(1));
  EXPECT_EQ(stub_->Search(&ctx, MakeSearchRequest(), &search_resp_).error_code(),
            grpc::StatusCode::DEADLINE_EXCEEDED);
  EXPECT_EQ(search_resp_.results_size(), 0);
}

TEST_F(CancellationE2ETest, WithoutCancellationTheServerAnswers) {
  ASSERT_NO_FATAL_FAILURE(SeedQuantizedIndex());

  caller_ctx_ = std::make_unique<grpc::ClientContext>();
  std::thread caller([&] {
    const ::vecstore::SearchIndexRequest req = MakeSearchRequest();
    client_status_ = stub_->Search(caller_ctx_.get(), req, &search_resp_);
  });

  caller.join();

  EXPECT_TRUE(client_status_.ok()) << client_status_.error_message();
  EXPECT_GT(search_resp_.results_size(), 0);
  const std::optional<grpc::Status> server_status = recorder_.WaitFor(std::chrono::seconds(5));
  ASSERT_TRUE(server_status.has_value()) << "the server never finished the RPC";
  EXPECT_TRUE(server_status->ok()) << server_status->error_message();
}

}  // namespace
}  // namespace vecstore
}  // namespace stratum
