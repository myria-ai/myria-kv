#include "segment_health.h"

#include <fcntl.h>
#include <netdb.h>
#include <poll.h>
#include <sys/socket.h>
#include <unistd.h>

#include <cerrno>

namespace mooncake {

namespace {

constexpr std::chrono::milliseconds kSegmentProbeTimeout{1000};

bool SplitHostPort(const std::string& endpoint, std::string& host,
                   std::string& port) {
    const auto colon = endpoint.rfind(':');
    if (colon == std::string::npos || colon + 1 >= endpoint.size()) {
        return false;
    }
    host = endpoint.substr(0, colon);
    port = endpoint.substr(colon + 1);
    if (host.size() >= 2 && host.front() == '[' && host.back() == ']') {
        host = host.substr(1, host.size() - 2);
    }
    return !host.empty();
}

}  // namespace

bool ProbeTcpConnect(const std::string& endpoint,
                     std::chrono::milliseconds timeout) {
    std::string host, port;
    if (!SplitHostPort(endpoint, host, port)) return false;
    addrinfo hints{};
    hints.ai_family = AF_UNSPEC;
    hints.ai_socktype = SOCK_STREAM;
    hints.ai_flags = AI_NUMERICSERV;
    addrinfo* addrs = nullptr;
    if (getaddrinfo(host.c_str(), port.c_str(), &hints, &addrs) != 0) {
        return false;
    }
    bool connected = false;
    const int fd =
        ::socket(addrs->ai_family, addrs->ai_socktype | SOCK_CLOEXEC, 0);
    if (fd >= 0) {
        const int flags = fcntl(fd, F_GETFL, 0);
        fcntl(fd, F_SETFL, flags | O_NONBLOCK);
        int rc = ::connect(fd, addrs->ai_addr, addrs->ai_addrlen);
        if (rc == 0) {
            connected = true;
        } else if (errno == EINPROGRESS) {
            pollfd pfd{fd, POLLOUT, 0};
            if (::poll(&pfd, 1, static_cast<int>(timeout.count())) == 1) {
                int error = 0;
                socklen_t len = sizeof(error);
                connected =
                    getsockopt(fd, SOL_SOCKET, SO_ERROR, &error, &len) == 0 &&
                    error == 0;
            }
        }
        ::close(fd);
    }
    freeaddrinfo(addrs);
    return connected;
}

std::shared_ptr<PeerHealthTable> SegmentHealth() {
    // Never destroyed: its prober may run until the process exits.
    static auto* table = [] {
        auto* t = new std::shared_ptr<PeerHealthTable>(
            std::make_shared<PeerHealthTable>(
                "Memory segment", [](const std::string& endpoint) {
                    return ProbeTcpConnect(endpoint, kSegmentProbeTimeout);
                }));
        (*t)->Start();
        return t;
    }();
    return *table;
}

}  // namespace mooncake
