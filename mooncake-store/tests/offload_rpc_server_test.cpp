#include "offload_rpc_server.h"

#include <arpa/inet.h>
#include <gtest/gtest.h>
#include <netinet/in.h>
#include <sys/socket.h>
#include <unistd.h>

#include <atomic>
#include <fstream>
#include <sstream>
#include <string>

namespace mooncake {
namespace {

// A listening socket on 0.0.0.0:<port>, held for the life of the object.
class PortHolder {
   public:
    explicit PortHolder(uint16_t port = 0) {
        fd_ = socket(AF_INET, SOCK_STREAM, 0);
        sockaddr_in addr{};
        addr.sin_family = AF_INET;
        addr.sin_addr.s_addr = htonl(INADDR_ANY);
        addr.sin_port = htons(port);
        ok_ =
            bind(fd_, reinterpret_cast<sockaddr*>(&addr), sizeof(addr)) == 0 &&
            listen(fd_, 4) == 0;
        socklen_t len = sizeof(addr);
        getsockname(fd_, reinterpret_cast<sockaddr*>(&addr), &len);
        port_ = ntohs(addr.sin_port);
    }
    ~PortHolder() { Release(); }
    void Release() {
        if (fd_ >= 0) {
            close(fd_);
            fd_ = -1;
        }
    }
    bool ok() const { return ok_; }
    uint16_t port() const { return port_; }

   private:
    int fd_{-1};
    bool ok_{false};
    uint16_t port_{0};
};

// A port nothing listens on right now.
uint16_t FreePort() {
    PortHolder holder;
    return holder.port();
}

int ConnectTo(uint16_t port) {
    const int fd = socket(AF_INET, SOCK_STREAM, 0);
    sockaddr_in addr{};
    addr.sin_family = AF_INET;
    addr.sin_addr.s_addr = htonl(INADDR_LOOPBACK);
    addr.sin_port = htons(port);
    if (connect(fd, reinterpret_cast<sockaddr*>(&addr), sizeof(addr)) != 0) {
        close(fd);
        return -1;
    }
    return fd;
}

void NoHandlers(coro_rpc::coro_rpc_server&) {}

// Sockets in TIME_WAIT (state 06) whose local port is `port`.
int CountTimeWait(uint16_t port) {
    std::ifstream in("/proc/net/tcp");
    std::string line;
    std::getline(in, line);  // header
    int count = 0;
    while (std::getline(in, line)) {
        std::istringstream fields(line);
        std::string slot, local, remote, state;
        fields >> slot >> local >> remote >> state;
        const auto colon = local.find(':');
        if (colon == std::string::npos) continue;
        const auto local_port =
            std::stoul(local.substr(colon + 1), nullptr, 16);
        if (local_port == port && state == "06") ++count;
    }
    return count;
}

TEST(OffloadRpcServerTest, PortZeroLetsTheOsChoose) {
    auto bound = StartOffloadRpcServer({0}, NoHandlers);
    ASSERT_TRUE(bound.has_value());
    EXPECT_GT(bound->port, 0);
    EXPECT_EQ(bound->candidate_index, 0u);
    const int fd = ConnectTo(bound->port);
    EXPECT_GE(fd, 0);
    if (fd >= 0) close(fd);
}

TEST(OffloadRpcServerTest, TakesTheFirstCandidateThatBinds) {
    PortHolder busy;
    ASSERT_TRUE(busy.ok());
    const uint16_t free_port = FreePort();
    ASSERT_NE(free_port, busy.port());

    auto bound = StartOffloadRpcServer({busy.port(), free_port, 0}, NoHandlers);
    ASSERT_TRUE(bound.has_value());
    EXPECT_EQ(bound->port, free_port);
    EXPECT_EQ(bound->candidate_index, 1u);
}

TEST(OffloadRpcServerTest, FallsBackToAnOsPortWhenTheFixedOnesAreTaken) {
    PortHolder first;
    PortHolder second;
    ASSERT_TRUE(first.ok() && second.ok());

    auto bound =
        StartOffloadRpcServer({first.port(), second.port(), 0}, NoHandlers);
    ASSERT_TRUE(bound.has_value());
    EXPECT_EQ(bound->candidate_index, 2u);
    EXPECT_NE(bound->port, first.port());
    EXPECT_NE(bound->port, second.port());
}

TEST(OffloadRpcServerTest, FailsWhenNoCandidateBinds) {
    PortHolder busy;
    ASSERT_TRUE(busy.ok());
    auto bound = StartOffloadRpcServer({busy.port()}, NoHandlers);
    ASSERT_FALSE(bound.has_value());
    EXPECT_EQ(bound.error(), ErrorCode::INTERNAL_ERROR);

    auto none = StartOffloadRpcServer({}, NoHandlers);
    ASSERT_FALSE(none.has_value());
}

TEST(OffloadRpcServerTest, HandlersAreRegisteredOnTheServerThatStarts) {
    PortHolder busy;
    ASSERT_TRUE(busy.ok());
    std::atomic<int> calls{0};
    coro_rpc::coro_rpc_server* registered_on = nullptr;
    auto bound = StartOffloadRpcServer({busy.port(), 0},
                                       [&](coro_rpc::coro_rpc_server& server) {
                                           ++calls;
                                           registered_on = &server;
                                       });
    ASSERT_TRUE(bound.has_value());
    EXPECT_GE(calls.load(), 1);
    EXPECT_EQ(registered_on, bound->server.get());
}

// A restarted client binds the port its predecessor used. The server closing
// first leaves its side of each connection in TIME_WAIT; the port must still
// bind.
TEST(OffloadRpcServerTest, RebindsAPortLeftInTimeWait) {
    auto first = StartOffloadRpcServer({0}, NoHandlers);
    ASSERT_TRUE(first.has_value());
    const uint16_t port = first->port;
    const int peer = ConnectTo(port);
    ASSERT_GE(peer, 0);
    usleep(100 * 1000);  // let the server accept it
    first->server->stop();
    first->server.reset();
    usleep(100 * 1000);
    close(peer);
    ASSERT_GT(CountTimeWait(port), 0) << "the test needs a TIME_WAIT socket";

    auto second = StartOffloadRpcServer({port}, NoHandlers);
    ASSERT_TRUE(second.has_value());
    EXPECT_EQ(second->port, port);
}

}  // namespace
}  // namespace mooncake
