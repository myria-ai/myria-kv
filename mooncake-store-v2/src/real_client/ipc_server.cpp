// Copyright 2026 Myria AI
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

#include "mooncake_v2/real_client/ipc_server.h"

#include <poll.h>
#include <sys/eventfd.h>
#include <sys/socket.h>
#include <sys/un.h>
#include <unistd.h>

#include <cerrno>
#include <cstring>

#include <glog/logging.h>

#include "dummy/wire.h"

namespace mooncake::v2::real_client {

namespace {

// How long one request may take to arrive.
constexpr int kRequestTimeoutMs = 5000;

bool ReadAll(int fd, void* data, size_t size) {
    char* p = static_cast<char*>(data);
    while (size > 0) {
        const ssize_t n = recv(fd, p, size, 0);
        if (n < 0 && errno == EINTR) continue;
        if (n <= 0) return false;
        p += n;
        size -= static_cast<size_t>(n);
    }
    return true;
}

bool WriteAll(int fd, const void* data, size_t size) {
    const char* p = static_cast<const char*>(data);
    while (size > 0) {
        const ssize_t n = send(fd, p, size, MSG_NOSIGNAL);
        if (n < 0 && errno == EINTR) continue;
        if (n <= 0) return false;
        p += n;
        size -= static_cast<size_t>(n);
    }
    return true;
}

// `size` bytes and the fd passed with them; -1 if none or on an error.
int ReadWithFd(int sock, void* data, size_t size) {
    iovec iov{data, size};
    alignas(cmsghdr) char control[CMSG_SPACE(sizeof(int))];
    msghdr msg{};
    msg.msg_iov = &iov;
    msg.msg_iovlen = 1;
    msg.msg_control = control;
    msg.msg_controllen = sizeof(control);
    ssize_t n;
    do {
        n = recvmsg(sock, &msg, MSG_CMSG_CLOEXEC);
    } while (n < 0 && errno == EINTR);
    int fd = -1;
    for (cmsghdr* c = CMSG_FIRSTHDR(&msg); c; c = CMSG_NXTHDR(&msg, c)) {
        if (c->cmsg_level == SOL_SOCKET && c->cmsg_type == SCM_RIGHTS) {
            std::memcpy(&fd, CMSG_DATA(c), sizeof(fd));
        }
    }
    if (n < 0) {
        if (fd >= 0) close(fd);
        return -1;
    }
    // The rest of the payload, if it came in pieces.
    if (static_cast<size_t>(n) < size &&
        !ReadAll(sock, static_cast<char*>(data) + n, size - n)) {
        if (fd >= 0) close(fd);
        return -1;
    }
    return fd;
}

}  // namespace

IpcServer::~IpcServer() { Stop(); }

tl::expected<void, ErrorCode> IpcServer::Start(const std::string& name) {
    sockaddr_un addr{};
    if (name.empty() || name.size() > sizeof(addr.sun_path) - 2) {
        return tl::make_unexpected(ErrorCode::INVALID_PARAMS);
    }
    addr.sun_family = AF_UNIX;
    addr.sun_path[0] = '\0';
    std::memcpy(addr.sun_path + 1, name.data(), name.size());
    const socklen_t len = sizeof(sa_family_t) + 1 + name.size();
    listen_fd_ = socket(AF_UNIX, SOCK_STREAM | SOCK_CLOEXEC, 0);
    if (listen_fd_ < 0 ||
        bind(listen_fd_, reinterpret_cast<sockaddr*>(&addr), len) != 0 ||
        listen(listen_fd_, 64) != 0) {
        PLOG(ERROR) << "real client: cannot listen on the IPC socket @" << name;
        if (listen_fd_ >= 0) close(listen_fd_);
        listen_fd_ = -1;
        return tl::make_unexpected(ErrorCode::INTERNAL_ERROR);
    }
    wake_fd_ = eventfd(0, EFD_CLOEXEC);
    thread_ = std::thread([this] { Run(); });
    LOG(INFO) << "real client: dummy clients register memory on @" << name;
    return {};
}

void IpcServer::Stop() {
    if (thread_.joinable()) {
        const uint64_t one = 1;
        [[maybe_unused]] ssize_t n = write(wake_fd_, &one, sizeof(one));
        thread_.join();
    }
    if (listen_fd_ >= 0) close(listen_fd_);
    if (wake_fd_ >= 0) close(wake_fd_);
    listen_fd_ = wake_fd_ = -1;
}

void IpcServer::Run() {
    while (true) {
        pollfd fds[2] = {{wake_fd_, POLLIN, 0}, {listen_fd_, POLLIN, 0}};
        // Wakes every second to release dropped mappings.
        const int ready = poll(fds, 2, 1000);
        if (ready < 0 && errno != EINTR) {
            PLOG(ERROR) << "real client: IPC poll";
            return;
        }
        if (fds[0].revents) return;
        registry_->ReleaseRetired();
        if (ready <= 0 || !fds[1].revents) continue;
        const int conn = accept4(listen_fd_, nullptr, nullptr, SOCK_CLOEXEC);
        if (conn < 0) continue;
        timeval tv{kRequestTimeoutMs / 1000, (kRequestTimeoutMs % 1000) * 1000};
        setsockopt(conn, SOL_SOCKET, SO_RCVTIMEO, &tv, sizeof(tv));
        setsockopt(conn, SOL_SOCKET, SO_SNDTIMEO, &tv, sizeof(tv));
        Serve(conn);
        close(conn);
    }
}

void IpcServer::Serve(int conn) {
    uint32_t type = 0;
    if (!ReadAll(conn, &type, sizeof(type))) return;
    if (type == IPC_SHM_REGISTER) {
        ShmRegisterRequest req{};
        const int fd = ReadWithFd(conn, &req, sizeof(req));
        int32_t status = -1;
        if (fd >= 0) {
            const ErrorCode mapped = registry_->Map(
                fd, {req.client_id_first, req.client_id_second},
                req.dummy_base_addr, req.shm_size, req.is_local_buffer);
            status = mapped == ErrorCode::OK ? 0 : -1;
        } else {
            LOG(ERROR) << "real client: IPC register without a fd";
        }
        WriteAll(conn, &status, sizeof(status));
        return;
    }
    if (type == IPC_SHM_FD_REQUEST) {
        // The hot cache: not in 2.0. The dummy client goes on without it.
        ShmFdRequest req{};
        if (!ReadAll(conn, &req, sizeof(req))) return;
        ShmFdResponse resp{};
        resp.status = -1;
        resp.shm_size = 0;
        WriteAll(conn, &resp, sizeof(resp));
        return;
    }
    LOG(WARNING) << "real client: unknown IPC request type " << type;
}

}  // namespace mooncake::v2::real_client
