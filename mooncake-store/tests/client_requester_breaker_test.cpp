// ClientRequester's per-peer breaker (PeerHealthTable) against real sockets:
// a peer that refuses connections, a peer that takes connections and answers
// nothing, and a peer that comes back. Peers found unreachable are probed in
// the background, never by a call.

#include <arpa/inet.h>
#include <glog/logging.h>
#include <gtest/gtest.h>
#include <netinet/in.h>
#include <sys/socket.h>
#include <unistd.h>

#include <chrono>
#include <cstdlib>
#include <future>
#include <memory>
#include <string>
#include <thread>
#include <ylt/coro_rpc/coro_rpc_server.hpp>

#include "pyclient.h"
#include "real_client.h"
#include "types.h"
#include "utils.h"

namespace mooncake {
namespace {

using namespace std::chrono_literals;
using Clock = std::chrono::steady_clock;

constexpr auto kProbeEvery = 300ms;

PeerHealthTable::Options Breaker() {
    PeerHealthTable::Options options;
    options.probe_every = kProbeEvery;
    options.tick = 20ms;
    options.enabled = true;
    return options;
}

// Waits up to `limit` for `done`.
template <typename Pred>
bool WaitFor(Pred done, std::chrono::milliseconds limit) {
    const auto deadline = Clock::now() + limit;
    while (!done()) {
        if (Clock::now() >= deadline) return false;
        std::this_thread::sleep_for(10ms);
    }
    return true;
}

std::string Addr(int port) { return "127.0.0.1:" + std::to_string(port); }

// A real client's RPC server answering the calls these tests make. Its
// handlers need no setup of the RealClient.
class PeerServer {
   public:
    explicit PeerServer(int port) : real_client_(RealClient::create()) {
        server_ = std::make_unique<coro_rpc::coro_rpc_server>(
            /*thread_num=*/1, port, "127.0.0.1", std::chrono::seconds(0),
            /*tcp_no_delay=*/true);
        server_->register_handler<&RealClient::get_offload_capabilities>(
            real_client_.get());
        server_->register_handler<&RealClient::fence_remote_restore>(
            real_client_.get());
        auto ec = server_->async_start();
        started_ = !ec.hasResult();
        std::this_thread::sleep_for(100ms);
    }
    ~PeerServer() { server_->stop(); }
    bool started() const { return started_; }

   private:
    std::shared_ptr<RealClient> real_client_;
    std::unique_ptr<coro_rpc::coro_rpc_server> server_;
    bool started_ = false;
};

// Takes connections (the kernel completes them in the backlog) and never
// reads or answers: a peer cut off mid-call, or hung.
class SilentListener {
   public:
    SilentListener() {
        fd_ = ::socket(AF_INET, SOCK_STREAM, 0);
        sockaddr_in addr{};
        addr.sin_family = AF_INET;
        addr.sin_addr.s_addr = htonl(INADDR_LOOPBACK);
        addr.sin_port = 0;
        if (::bind(fd_, reinterpret_cast<sockaddr *>(&addr), sizeof(addr)) ==
                0 &&
            ::listen(fd_, 64) == 0) {
            socklen_t len = sizeof(addr);
            ::getsockname(fd_, reinterpret_cast<sockaddr *>(&addr), &len);
            port_ = ntohs(addr.sin_port);
        }
    }
    ~SilentListener() {
        if (fd_ >= 0) ::close(fd_);
    }
    int port() const { return port_; }

   private:
    int fd_ = -1;
    int port_ = 0;
};

class ClientRequesterBreakerTest : public ::testing::Test {
   protected:
    static void SetUpTestSuite() {
        google::InitGoogleLogging("ClientRequesterBreakerTest");
        FLAGS_logtostderr = 1;
    }
    static void TearDownTestSuite() { google::ShutdownGoogleLogging(); }
};

TEST_F(ClientRequesterBreakerTest, RefusingPeerFailsAtOnceAfterFirstCall) {
    const int port = getFreeTcpPort();  // nothing listens on it
    ASSERT_GT(port, 0);
    const std::string addr = Addr(port);
    ClientRequester requester(Breaker());

    // The first call is refused four times (three retries), each followed by
    // a wait of about 1 s: the peer is found unreachable in about 4 s.
    const auto first_start = Clock::now();
    auto first = requester.fence_remote_restore(addr, generate_uuid());
    const auto first_elapsed = Clock::now() - first_start;
    EXPECT_FALSE(first.has_value());
    EXPECT_TRUE(requester.peer_health().IsKnownDown(addr));
    EXPECT_LT(first_elapsed, 6s);

    const auto start = Clock::now();
    auto second = requester.fence_remote_restore(addr, generate_uuid());
    EXPECT_FALSE(second.has_value());
    EXPECT_EQ(second.error(), ErrorCode::RPC_FAIL);
    EXPECT_LT(Clock::now() - start, 50ms);  // no connect attempted

    auto c = requester.peer_health().counters();
    EXPECT_EQ(c.peers_found_unreachable, 1u);
    EXPECT_EQ(c.requests_refused, 1u);
}

TEST_F(ClientRequesterBreakerTest, UnansweredProbesKeepPeerDown) {
    const int port = getFreeTcpPort();
    const std::string addr = Addr(port);
    ClientRequester requester(Breaker());

    ASSERT_FALSE(requester.fence_remote_restore(addr, generate_uuid()));
    // The background prober tries it, unanswered, and keeps it down.
    ASSERT_TRUE(WaitFor(
        [&] { return requester.peer_health().counters().probes >= 2; }, 3s));
    EXPECT_EQ(requester.peer_health().counters().probes_answered, 0u);
    EXPECT_TRUE(requester.peer_health().IsKnownDown(addr));

    // Calls never probe: each fails at once.
    for (int i = 0; i < 20; ++i) {
        const auto start = Clock::now();
        EXPECT_FALSE(requester.fence_remote_restore(addr, generate_uuid()));
        EXPECT_LT(Clock::now() - start, 50ms);
    }
}

TEST_F(ClientRequesterBreakerTest, PeerThatComesBackIsCalledAfterAProbe) {
    const int port = getFreeTcpPort();
    const std::string addr = Addr(port);
    ClientRequester requester(Breaker());

    ASSERT_FALSE(requester.fence_remote_restore(addr, generate_uuid()));
    ASSERT_TRUE(requester.peer_health().IsKnownDown(addr));

    PeerServer server(port);
    ASSERT_TRUE(server.started());
    // Back, but no probe has found it yet: refused at once.
    const auto start = Clock::now();
    if (requester.peer_health().IsKnownDown(addr)) {
        EXPECT_FALSE(requester.fence_remote_restore(addr, generate_uuid()));
        EXPECT_LT(Clock::now() - start, 50ms);
    }

    ASSERT_TRUE(WaitFor(
        [&] { return !requester.peer_health().IsKnownDown(addr); }, 3s));
    auto fenced = requester.fence_remote_restore(addr, generate_uuid());
    ASSERT_TRUE(fenced.has_value()) << fenced.error();
    EXPECT_EQ(fenced->status, RemoteRestoreStatus::FAILED);  // tombstone
    EXPECT_EQ(requester.peer_health().counters().probes_answered, 1u);
}

TEST_F(ClientRequesterBreakerTest, PeerThatAnswersNothingIsFoundUnreachable) {
    SilentListener silent;
    ASSERT_GT(silent.port(), 0);
    const std::string addr = Addr(silent.port());
    // coro_rpc's request timeout is 30 s by default.
    setenv("MC_RPC_TIMEOUT_MS", "500", 1);
    ClientRequester requester(Breaker());
    unsetenv("MC_RPC_TIMEOUT_MS");

    auto first = requester.fence_remote_restore(addr, generate_uuid());
    ASSERT_FALSE(first.has_value());
    EXPECT_EQ(first.error(), ErrorCode::RPC_TIMEOUT);
    EXPECT_TRUE(requester.peer_health().IsKnownDown(addr));

    // Probes connect (the kernel takes it) but are not answered.
    ASSERT_TRUE(WaitFor(
        [&] { return requester.peer_health().counters().probes >= 1; }, 3s));
    const auto start = Clock::now();
    EXPECT_FALSE(requester.fence_remote_restore(addr, generate_uuid()));
    EXPECT_LT(Clock::now() - start, 50ms);
    EXPECT_EQ(requester.peer_health().counters().probes_answered, 0u);
    EXPECT_TRUE(requester.peer_health().IsKnownDown(addr));
}

TEST_F(ClientRequesterBreakerTest, AsyncCallsShareTheBreaker) {
    const int port = getFreeTcpPort();
    const std::string addr = Addr(port);
    ClientRequester requester(Breaker());

    for (int i = 0; i < 2; ++i) {
        std::promise<bool> done;
        requester.batch_get_offload_object_async(
            addr, {"k"}, {16},
            [&done](tl::expected<BatchGetOffloadObjectResponse, ErrorCode> r) {
                done.set_value(r.has_value());
            });
        auto f = done.get_future();
        ASSERT_EQ(f.wait_for(10s), std::future_status::ready);
        EXPECT_FALSE(f.get());
    }
    auto c = requester.peer_health().counters();
    EXPECT_EQ(c.peers_found_unreachable, 1u);
    EXPECT_EQ(c.requests_refused, 1u);
}

}  // namespace
}  // namespace mooncake
