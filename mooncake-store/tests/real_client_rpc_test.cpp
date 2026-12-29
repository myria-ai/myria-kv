// The RPC handlers mooncake_client serves its dummy clients (P1-3 of the
// 2026-11-04/05 incidents): a handler that waits for the master must not hold
// the I/O thread its connection is bound to, or every request bound to that
// thread -- another PP rank's reads, a dummy's ping -- waits with it.

#include <glog/logging.h>
#include <gtest/gtest.h>

#include <atomic>
#include <chrono>
#include <memory>
#include <string>
#include <thread>

#include <async_simple/coro/SyncAwait.h>
#include <ylt/coro_rpc/coro_rpc_client.hpp>
#include <ylt/coro_rpc/coro_rpc_server.hpp>

#include "master_client.h"
#include "real_client.h"
#include "real_client_rpc.h"
#include "rpc_service.h"
#include "test_server_helpers.h"
#include "types.h"
#include "utils.h"

namespace mooncake {
namespace {

using Clock = std::chrono::steady_clock;

int64_t ElapsedMs(Clock::time_point start) {
    return std::chrono::duration_cast<std::chrono::milliseconds>(Clock::now() -
                                                                 start)
        .count();
}

class RealClientRpcTest : public ::testing::Test {
   protected:
    static void SetUpTestSuite() {
        google::InitGoogleLogging("RealClientRpcTest");
        FLAGS_logtostderr = true;
    }
    static void TearDownTestSuite() { google::ShutdownGoogleLogging(); }

    void TearDown() override {
        if (server_) server_->stop();
        if (real_client_) real_client_->tearDownAll();
        master_.Stop();
    }

    // An in-process master, a RealClient on it, and its RPC server with one
    // I/O thread: every connection shares it.
    bool SetupStack() {
        if (!master_.Start(InProcMasterConfigBuilder()
                               .set_client_live_ttl_sec(3600)
                               .build())) {
            return false;
        }
        real_client_ = RealClient::create();
        const std::string ipc_path =
            "@real_client_rpc_test_" + std::to_string(getpid()) + ".sock";
        if (real_client_->setup_real(
                "localhost:" + std::to_string(getFreeTcpPort()), "P2PHANDSHAKE",
                64 * 1024 * 1024, 16 * 1024 * 1024, "tcp", "",
                master_.master_address(), nullptr, ipc_path) != 0) {
            return false;
        }
        port_ = getFreeTcpPort();
        server_ = std::make_unique<coro_rpc::coro_rpc_server>(
            /*thread_num=*/1, port_, "127.0.0.1", std::chrono::seconds(0),
            /*tcp_no_delay=*/true);
        RegisterRealClientRpcService(*server_, *real_client_);
        if (server_->async_start().hasResult()) {
            return false;
        }
        std::this_thread::sleep_for(std::chrono::milliseconds(200));
        return true;
    }

    std::unique_ptr<coro_rpc::coro_rpc_client> Connect() {
        auto client = std::make_unique<coro_rpc::coro_rpc_client>();
        auto ec = async_simple::coro::syncAwait(
            client->connect("127.0.0.1", std::to_string(port_)));
        EXPECT_FALSE(ec) << ec.message();
        return client;
    }

    testing::InProcMaster master_;
    std::shared_ptr<RealClient> real_client_;
    std::unique_ptr<coro_rpc::coro_rpc_server> server_;
    int port_{0};
};

// The master is held up: a remount waits there for the snapshot lock, and the
// remove_all queued after it waits for the remount. The dummy's remove_all
// waits for the master on the dummy RPC pool; the I/O thread goes on
// answering the other connection.
TEST_F(RealClientRpcTest, MasterBoundCallDoesNotHoldTheIoThread) {
    ASSERT_TRUE(SetupStack());
    auto dummy = Connect();
    auto other = Connect();
    ASSERT_TRUE(async_simple::coro::syncAwait(
                    other->call<&RealClient::service_ready_internal>())
                    .has_value());

    MasterClient remounting(generate_uuid());
    ASSERT_EQ(remounting.Connect(master_.master_address()), ErrorCode::OK);

    constexpr auto kHeld = std::chrono::milliseconds(2000);
    std::atomic<bool> removed{false};
    int64_t remove_ms = 0;
    std::thread remount;
    std::thread remove_all;
    int64_t longest_ms = 0;
    int answered = 0;
    {
        const auto held = master_.service()
                              ->GetMasterService()
                              .HoldSnapshotSharedForTesting();
        remount = std::thread([&] { (void)remounting.ReMountSegment({}); });
        std::this_thread::sleep_for(std::chrono::milliseconds(200));
        remove_all = std::thread([&] {
            const auto start = Clock::now();
            auto result = async_simple::coro::syncAwait(
                dummy->call<&RealClient::removeAll_internal>(false));
            remove_ms = ElapsedMs(start);
            EXPECT_TRUE(result.has_value());
            removed.store(true);
        });
        std::this_thread::sleep_for(std::chrono::milliseconds(200));
        const auto until = Clock::now() + kHeld;
        while (Clock::now() < until) {
            const auto start = Clock::now();
            auto ready = async_simple::coro::syncAwait(
                other->call<&RealClient::service_ready_internal>());
            longest_ms = std::max(longest_ms, ElapsedMs(start));
            EXPECT_TRUE(ready.has_value());
            ++answered;
            std::this_thread::sleep_for(std::chrono::milliseconds(5));
        }
        EXPECT_FALSE(removed.load())
            << "remove_all did not wait for the master";
    }
    remount.join();
    remove_all.join();
    LOG(INFO) << "remove_all waited " << remove_ms << " ms for the master; "
              << answered << " calls on the other connection, longest "
              << longest_ms << " ms";

    EXPECT_GT(answered, 10);
    // On the I/O thread a call waited as long as remove_all (about 2 s).
    EXPECT_LT(longest_ms, 500);
}

// The pooled handlers keep their RPC ids, arguments and results.
TEST_F(RealClientRpcTest, PooledHandlersAnswerAsBefore) {
    ASSERT_TRUE(SetupStack());
    std::string value(4096, 'x');
    ReplicateConfig config;
    config.replica_num = 1;
    ASSERT_EQ(real_client_->put(
                  "pooled-key",
                  std::span<const char>(value.data(), value.size()), config),
              0);
    auto client = Connect();

    auto exist = async_simple::coro::syncAwait(
        client->call<&RealClient::isExist_internal>(std::string("pooled-key")));
    ASSERT_TRUE(exist.has_value());
    ASSERT_TRUE(exist->has_value());
    EXPECT_TRUE(exist->value());

    auto batch = async_simple::coro::syncAwait(
        client->call<&RealClient::batchIsExist_internal>(
            std::vector<std::string>{"pooled-key", "missing-key"}));
    ASSERT_TRUE(batch.has_value());
    ASSERT_EQ(batch->size(), 2u);
    ASSERT_TRUE((*batch)[0].has_value());
    EXPECT_TRUE((*batch)[0].value());
    ASSERT_TRUE((*batch)[1].has_value());
    EXPECT_FALSE((*batch)[1].value());

    auto size = async_simple::coro::syncAwait(
        client->call<&RealClient::getSize_internal>(std::string("pooled-key")));
    ASSERT_TRUE(size.has_value());
    ASSERT_TRUE(size->has_value());
    EXPECT_EQ(size->value(), static_cast<int64_t>(value.size()));

    auto removed = async_simple::coro::syncAwait(
        client->call<&RealClient::remove_internal>(std::string("pooled-key"),
                                                   true));
    ASSERT_TRUE(removed.has_value());
    EXPECT_TRUE(removed->has_value());
    exist = async_simple::coro::syncAwait(
        client->call<&RealClient::isExist_internal>(std::string("pooled-key")));
    ASSERT_TRUE(exist.has_value());
    ASSERT_TRUE(exist->has_value());
    EXPECT_FALSE(exist->value());
}

}  // namespace
}  // namespace mooncake
