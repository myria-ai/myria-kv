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

#include "mooncake_v2/memory_engine/segment_host.h"

#include <poll.h>
#include <sys/eventfd.h>
#include <sys/mman.h>
#include <sys/socket.h>
#include <sys/un.h>
#include <unistd.h>

#include <algorithm>
#include <cerrno>
#include <chrono>
#include <cstring>

#include <glog/logging.h>

#include "memory_engine/segment_files.h"

namespace mooncake::v2::memory_engine {

// ------------------------------------------------------------ wire format
//
// One message per SOCK_SEQPACKET record, little endian:
//   u32 magic, u16 version, u16 type, then the payload:
//   kRegister:       segment id (u64 high, u64 low), base, size, alignment
//                    (u64 each), location, te_endpoint, protocol (u32 length
//                    and bytes each), u32 region count, per region u64
//                    offset, u64 size, i32 node; u32 file count, per file
//                    u64 offset, u64 size. The files' memfds ride along, in
//                    that order (SCM_RIGHTS).
//   kRegisterDone:   i32 error code.
//   kUnregister:     i64 grace in ms.
//   kUnregisterDone: i32 error code.
//
// Compatibility: the engine is rarely upgraded and the real client often,
// so either end may be the newer. Fields are only ever appended to a
// message, kVersion bumped with them; a receiver takes any version from 1
// up and ignores the bytes past the fields it knows. A new message type is
// sent only to a peer whose version (the header of its messages) has it. An
// incompatible change takes a new magic; a message that cannot be decoded
// is answered with an error, so that neither end waits on the other.
namespace {

constexpr uint32_t kMagic = 0x3256454d;  // "MEV2"
constexpr uint16_t kVersion = 1;
constexpr size_t kMaxMessage = 64 * 1024;
constexpr size_t kMaxFds = kSegmentFiles;
static_assert(kMaxFds <= 253, "SCM_MAX_FD");

enum Type : uint16_t {
    kRegister = 1,
    kRegisterDone = 2,
    kUnregister = 3,
    kUnregisterDone = 4,
};

class Writer {
   public:
    explicit Writer(Type type) {
        Put<uint32_t>(kMagic);
        Put<uint16_t>(kVersion);
        Put<uint16_t>(type);
    }
    template <typename T>
    void Put(T value) {
        const char* p = reinterpret_cast<const char*>(&value);
        out_.insert(out_.end(), p, p + sizeof(value));
    }
    void PutString(const std::string& s) {
        Put<uint32_t>(static_cast<uint32_t>(s.size()));
        out_.insert(out_.end(), s.begin(), s.end());
    }
    std::vector<char> Take() { return std::move(out_); }

   private:
    std::vector<char> out_;
};

class Reader {
   public:
    explicit Reader(const std::vector<char>& in) : in_(in) {}
    template <typename T>
    bool Get(T* value) {
        if (in_.size() - pos_ < sizeof(T)) return false;
        std::memcpy(value, in_.data() + pos_, sizeof(T));
        pos_ += sizeof(T);
        return true;
    }
    bool GetString(std::string* s) {
        uint32_t n = 0;
        if (!Get(&n) || in_.size() - pos_ < n) return false;
        s->assign(in_.data() + pos_, n);
        pos_ += n;
        return true;
    }
    // Checks the header; the type, or nullopt.
    std::optional<uint16_t> Header() {
        uint32_t magic = 0;
        uint16_t version = 0, type = 0;
        if (!Get(&magic) || !Get(&version) || !Get(&type) || magic != kMagic ||
            version < 1) {
            return std::nullopt;
        }
        return type;
    }

   private:
    const std::vector<char>& in_;
    size_t pos_ = 0;
};

std::vector<char> EncodeRegister(const SegmentInfo& info,
                                 const std::vector<Region>& regions,
                                 const std::vector<SegmentFile>& files) {
    Writer w(kRegister);
    w.Put(info.segment_id.high);
    w.Put(info.segment_id.low);
    w.Put(info.base);
    w.Put(info.size);
    w.Put(info.alignment);
    w.PutString(info.location);
    w.PutString(info.te_endpoint);
    w.PutString(info.protocol);
    w.Put<uint32_t>(static_cast<uint32_t>(regions.size()));
    for (const auto& r : regions) {
        w.Put(r.offset);
        w.Put(r.size);
        w.Put<int32_t>(r.numa_node);
    }
    w.Put<uint32_t>(static_cast<uint32_t>(files.size()));
    for (const auto& f : files) {
        w.Put(f.offset);
        w.Put(f.size);
    }
    return w.Take();
}

std::vector<int> FdsOf(const std::vector<SegmentFile>& files) {
    std::vector<int> fds;
    for (const auto& f : files) fds.push_back(f.fd);
    return fds;
}

// The files get their fds from `fds`, in order; false if the counts differ.
bool DecodeRegister(Reader& r, SegmentInfo* info, std::vector<Region>* regions,
                    std::vector<SegmentFile>* files,
                    const std::vector<int>& fds) {
    uint32_t count = 0;
    if (!r.Get(&info->segment_id.high) || !r.Get(&info->segment_id.low) ||
        !r.Get(&info->base) || !r.Get(&info->size) ||
        !r.Get(&info->alignment) || !r.GetString(&info->location) ||
        !r.GetString(&info->te_endpoint) || !r.GetString(&info->protocol) ||
        !r.Get(&count)) {
        return false;
    }
    for (uint32_t i = 0; i < count; ++i) {
        Region region;
        int32_t node = 0;
        if (!r.Get(&region.offset) || !r.Get(&region.size) || !r.Get(&node)) {
            return false;
        }
        region.numa_node = node;
        regions->push_back(region);
    }
    if (!r.Get(&count) || count != fds.size()) return false;
    for (uint32_t i = 0; i < count; ++i) {
        SegmentFile file{.fd = fds[i]};
        if (!r.Get(&file.offset) || !r.Get(&file.size)) return false;
        files->push_back(file);
    }
    return true;
}

std::vector<char> EncodeCode(Type type, ErrorCode code) {
    Writer w(type);
    w.Put<int32_t>(static_cast<int32_t>(code));
    return w.Take();
}

// Sends one record, `fds` attached.
bool SendRecord(int sock, const std::vector<char>& message,
                const std::vector<int>& fds) {
    iovec iov{const_cast<char*>(message.data()), message.size()};
    msghdr msg{};
    msg.msg_iov = &iov;
    msg.msg_iovlen = 1;
    alignas(cmsghdr) char control[CMSG_SPACE(sizeof(int) * kMaxFds)];
    if (!fds.empty()) {
        if (fds.size() > kMaxFds) return false;
        const size_t bytes = sizeof(int) * fds.size();
        msg.msg_control = control;
        msg.msg_controllen = CMSG_SPACE(bytes);
        cmsghdr* c = CMSG_FIRSTHDR(&msg);
        c->cmsg_level = SOL_SOCKET;
        c->cmsg_type = SCM_RIGHTS;
        c->cmsg_len = CMSG_LEN(bytes);
        std::memcpy(CMSG_DATA(c), fds.data(), bytes);
    }
    while (true) {
        const ssize_t n = sendmsg(sock, &msg, MSG_NOSIGNAL);
        if (n >= 0) return static_cast<size_t>(n) == message.size();
        if (errno != EINTR) return false;
    }
}

void CloseAll(std::vector<int>* fds) {
    for (int fd : *fds) close(fd);
    fds->clear();
}

// Receives one record into `message`, and the fds passed with it into
// `fds`. 0 at the end of the connection, -1 on an error.
int ReceiveRecord(int sock, std::vector<char>* message, std::vector<int>* fds) {
    message->resize(kMaxMessage);
    iovec iov{message->data(), message->size()};
    msghdr msg{};
    msg.msg_iov = &iov;
    msg.msg_iovlen = 1;
    alignas(cmsghdr) char control[CMSG_SPACE(sizeof(int) * kMaxFds)];
    msg.msg_control = control;
    msg.msg_controllen = sizeof(control);
    fds->clear();
    ssize_t n;
    do {
        n = recvmsg(sock, &msg, MSG_CMSG_CLOEXEC);
    } while (n < 0 && errno == EINTR);
    if (n <= 0) return n == 0 ? 0 : -1;
    message->resize(static_cast<size_t>(n));
    for (cmsghdr* c = CMSG_FIRSTHDR(&msg); c; c = CMSG_NXTHDR(&msg, c)) {
        if (c->cmsg_level == SOL_SOCKET && c->cmsg_type == SCM_RIGHTS) {
            const size_t count = (c->cmsg_len - CMSG_LEN(0)) / sizeof(int);
            const size_t at = fds->size();
            fds->resize(at + count);
            std::memcpy(fds->data() + at, CMSG_DATA(c), count * sizeof(int));
        }
    }
    if (msg.msg_flags & MSG_CTRUNC) {
        CloseAll(fds);
        return -1;
    }
    return 1;
}

bool FillAddress(const std::string& path, sockaddr_un* addr) {
    if (path.empty() || path.size() >= sizeof(addr->sun_path)) return false;
    std::memset(addr, 0, sizeof(*addr));
    addr->sun_family = AF_UNIX;
    std::memcpy(addr->sun_path, path.data(), path.size());
    return true;
}

void Wake(int fd) {
    const uint64_t one = 1;
    [[maybe_unused]] ssize_t n = write(fd, &one, sizeof(one));
}

// Waits `timeout`, or until `wake_fd` is woken: true then.
bool Sleep(int wake_fd, std::chrono::milliseconds timeout) {
    pollfd fd{wake_fd, POLLIN, 0};
    const auto deadline = std::chrono::steady_clock::now() + timeout;
    while (true) {
        const auto left = std::chrono::duration_cast<std::chrono::milliseconds>(
            deadline - std::chrono::steady_clock::now());
        if (left.count() <= 0) return false;
        const int n = poll(&fd, 1, static_cast<int>(left.count()));
        if (n > 0) return true;
        if (n == 0 || errno != EINTR) return false;
    }
}

// A socket connected to `path`, or -1 (errno set).
int ConnectTo(const std::string& path) {
    sockaddr_un addr;
    if (!FillAddress(path, &addr)) {
        errno = EINVAL;
        return -1;
    }
    const int fd = socket(AF_UNIX, SOCK_SEQPACKET | SOCK_CLOEXEC, 0);
    if (fd < 0) return -1;
    if (connect(fd, reinterpret_cast<sockaddr*>(&addr), sizeof(addr)) != 0) {
        const int saved = errno;
        close(fd);
        errno = saved;
        return -1;
    }
    return fd;
}

}  // namespace

// ------------------------------------------------------------- in-process

void InProcessRegistrar::Register(const SegmentInfo& segment,
                                  std::function<void(ErrorCode)> done) {
    host_->OnRegister(
        HostedSegment{.info = segment,
                      .local_base = static_cast<char*>(engine_->layout().base),
                      .regions = engine_->layout().regions},
        std::move(done));
}

void InProcessRegistrar::Unregister(std::chrono::milliseconds grace,
                                    std::function<void(ErrorCode)> done) {
    host_->OnUnregister(grace, std::move(done));
}

// ------------------------------------------------------------ engine side

SocketRegistrar::~SocketRegistrar() { Stop(); }

tl::expected<void, ErrorCode> SocketRegistrar::Start(const std::string& path) {
    sockaddr_un addr;
    if (thread_.joinable() || !FillAddress(path, &addr)) {
        LOG(ERROR) << "memory engine: bad socket path '" << path << "'";
        return tl::make_unexpected(ErrorCode::INVALID_PARAMS);
    }
    path_ = path;
    wake_fd_ = eventfd(0, EFD_CLOEXEC);
    if (wake_fd_ < 0) {
        PLOG(ERROR) << "memory engine: eventfd";
        return tl::make_unexpected(ErrorCode::INTERNAL_ERROR);
    }
    thread_ = std::thread([this] { Run(); });
    return {};
}

void SocketRegistrar::Stop() {
    std::function<void(ErrorCode)> reg, unreg;
    {
        std::lock_guard lock(mutex_);
        if (stopped_) return;
        stopped_ = true;
        reg = std::move(register_done_);
        unreg = std::move(unregister_done_);
        register_done_ = nullptr;
        unregister_done_ = nullptr;
    }
    if (reg) reg(ErrorCode::UNAVAILABLE_IN_CURRENT_STATUS);
    if (unreg) unreg(ErrorCode::UNAVAILABLE_IN_CURRENT_STATUS);
    if (thread_.joinable()) {
        Wake(wake_fd_);
        thread_.join();
    }
    if (const int c = conn_.exchange(-1); c >= 0) close(c);
    if (wake_fd_ >= 0) close(wake_fd_);
    wake_fd_ = -1;
}

bool SocketRegistrar::Send(const std::vector<char>& message,
                           const std::vector<int>& fds) {
    const int c = conn_.load();
    return c >= 0 && SendRecord(c, message, fds);
}

void SocketRegistrar::Register(const SegmentInfo& segment,
                               std::function<void(ErrorCode)> done) {
    std::unique_lock lock(mutex_);
    if (stopped_) {
        lock.unlock();
        done(ErrorCode::UNAVAILABLE_IN_CURRENT_STATUS);
        return;
    }
    segment_ = segment;
    register_done_ = std::move(done);
    if (conn_.load() >= 0) {
        Send(EncodeRegister(segment, engine_->layout().regions,
                            engine_->layout().files),
             FdsOf(engine_->layout().files));
    }
    // Otherwise sent once connected (OnConnected).
}

void SocketRegistrar::Unregister(std::chrono::milliseconds grace,
                                 std::function<void(ErrorCode)> done) {
    std::unique_lock lock(mutex_);
    segment_.reset();  // not sent to any later real client
    Writer w(kUnregister);
    w.Put<int64_t>(grace.count());
    if (stopped_ || conn_.load() < 0 || !Send(w.Take(), {})) {
        lock.unlock();
        done(ErrorCode::UNAVAILABLE_IN_CURRENT_STATUS);
        return;
    }
    unregister_done_ = std::move(done);
}

void SocketRegistrar::Run() {
    std::vector<char> message;
    // Doubles on every failed attempt and every connection that drops; back
    // to the minimum once a real client answers.
    auto backoff = kReconnectMin;
    auto wait = [&] {
        const bool stopped = Sleep(wake_fd_, backoff);
        backoff = std::min(backoff * 2, kReconnectMax);
        return stopped;
    };
    bool waiting_logged = false;
    while (true) {
        int c = conn_.load();
        if (c < 0) {
            c = ConnectTo(path_);
            if (c < 0) {
                if (!waiting_logged) {
                    LOG(INFO) << "memory engine: waiting for the real client "
                                 "at "
                              << path_ << " (" << strerror(errno) << ")";
                    waiting_logged = true;
                }
                if (wait()) return;
                continue;
            }
            waiting_logged = false;
            OnConnected(c);
        }
        pollfd fds[2] = {{wake_fd_, POLLIN, 0}, {c, POLLIN, 0}};
        if (poll(fds, 2, -1) < 0) {
            if (errno == EINTR) continue;
            PLOG(ERROR) << "memory engine: poll";
            return;
        }
        if (fds[0].revents) return;  // Stop
        if (!fds[1].revents) continue;
        std::vector<int> passed;
        const int got = ReceiveRecord(c, &message, &passed);
        CloseAll(&passed);  // nothing passes fds this way
        if (got <= 0) {
            OnDisconnected();
            if (wait()) return;
            continue;
        }
        if (OnMessage(message)) backoff = kReconnectMin;
    }
}

void SocketRegistrar::OnConnected(int conn) {
    std::lock_guard lock(mutex_);
    // Under the lock: a Register racing with this sends the segment exactly
    // once, here or there.
    conn_.store(conn);
    connections_.fetch_add(1);
    LOG(INFO) << "memory engine: connected to the real client at " << path_;
    if (segment_) {
        Send(EncodeRegister(*segment_, engine_->layout().regions,
                            engine_->layout().files),
             FdsOf(engine_->layout().files));
    }
}

bool SocketRegistrar::OnMessage(const std::vector<char>& message) {
    Reader r(message);
    const auto type = r.Header();
    int32_t code = 0;
    std::function<void(ErrorCode)> reg, unreg;
    ErrorCode reg_code = ErrorCode::OK, unreg_code = ErrorCode::OK;
    const bool known =
        type && (*type == kRegisterDone || *type == kUnregisterDone);
    if (type && !known) {
        LOG(WARNING) << "memory engine: unknown message type " << *type
                     << " from the real client, ignored";
        return true;
    }
    const bool decoded = known && r.Get(&code);
    {
        std::lock_guard lock(mutex_);
        if (!decoded) {
            // An incompatible real client: fail what waits on it rather
            // than wait forever.
            LOG(ERROR) << "memory engine: cannot decode a message from the "
                          "real client (incompatible version?)";
            reg = std::move(register_done_);
            unreg = std::move(unregister_done_);
            register_done_ = nullptr;
            unregister_done_ = nullptr;
            reg_code = unreg_code = ErrorCode::INVALID_PARAMS;
            if (reg) segment_.reset();
            registration_failures_.fetch_add(1);
        } else if (*type == kRegisterDone) {
            reg = std::move(register_done_);
            register_done_ = nullptr;
            reg_code = static_cast<ErrorCode>(code);
            (reg_code == ErrorCode::OK ? registrations_
                                       : registration_failures_)
                .fetch_add(1);
            if (!reg) {
                LOG_IF(WARNING, reg_code != ErrorCode::OK)
                    << "memory engine: the real client failed to register "
                       "the segment again: "
                    << toString(reg_code);
                LOG_IF(INFO, reg_code == ErrorCode::OK)
                    << "memory engine: segment registered again";
            } else if (reg_code != ErrorCode::OK) {
                // Open fails and frees the segment: never send it again.
                segment_.reset();
            }
        } else {
            unreg = std::move(unregister_done_);
            unregister_done_ = nullptr;
            unreg_code = static_cast<ErrorCode>(code);
        }
    }
    if (reg) reg(reg_code);
    if (unreg) unreg(unreg_code);
    return decoded;
}

RegistrarStats SocketRegistrar::GetStats() const {
    return RegistrarStats{
        .connected = connected(),
        .connections = connections_.load(),
        .registrations = registrations_.load(),
        .registration_failures = registration_failures_.load()};
}

void SocketRegistrar::OnDisconnected() {
    std::function<void(ErrorCode)> unreg;
    {
        std::lock_guard lock(mutex_);
        if (const int c = conn_.exchange(-1); c >= 0) close(c);
        unreg = std::move(unregister_done_);
        unregister_done_ = nullptr;
    }
    // The segment stays; the real client gets it again once back. A
    // Register still waiting keeps waiting for one.
    LOG(INFO) << "memory engine: real client disconnected, reconnecting";
    if (unreg) unreg(ErrorCode::UNAVAILABLE_IN_CURRENT_STATUS);
}

// ------------------------------------------------------- real client side

MemoryEngineListener::~MemoryEngineListener() { Close(); }

tl::expected<void, ErrorCode> MemoryEngineListener::Listen(
    const std::string& path, SegmentHost* host) {
    sockaddr_un addr;
    if (listen_fd_ >= 0 || host == nullptr || !FillAddress(path, &addr)) {
        return tl::make_unexpected(ErrorCode::INVALID_PARAMS);
    }
    // Taking over a socket somebody listens on would cut its engine off.
    if (const int probe = ConnectTo(path); probe >= 0) {
        close(probe);
        LOG(ERROR) << "real client: another process listens at " << path;
        return tl::make_unexpected(ErrorCode::UNAVAILABLE_IN_CURRENT_STATUS);
    }
    ::unlink(path.c_str());  // left by a real client that crashed
    listen_fd_ = socket(AF_UNIX, SOCK_SEQPACKET | SOCK_CLOEXEC, 0);
    if (listen_fd_ < 0 ||
        bind(listen_fd_, reinterpret_cast<sockaddr*>(&addr), sizeof(addr)) !=
            0 ||
        listen(listen_fd_, 4) != 0) {
        PLOG(ERROR) << "real client: listening on " << path;
        if (listen_fd_ >= 0) close(listen_fd_);
        listen_fd_ = -1;
        return tl::make_unexpected(ErrorCode::INTERNAL_ERROR);
    }
    host_ = host;
    path_ = path;
    wake_fd_ = eventfd(0, EFD_CLOEXEC);
    thread_ = std::thread([this] { Run(); });
    return {};
}

void MemoryEngineListener::Close() {
    if (thread_.joinable()) {
        Wake(wake_fd_);
        thread_.join();
    }
    Disconnect();
    if (listen_fd_ >= 0) close(listen_fd_);
    if (wake_fd_ >= 0) close(wake_fd_);
    listen_fd_ = wake_fd_ = -1;
    if (!path_.empty()) ::unlink(path_.c_str());
    path_.clear();
    Unmap();
}

bool MemoryEngineListener::Send(uint64_t generation,
                                const std::vector<char>& message,
                                bool unregistered) {
    std::lock_guard lock(send_mutex_);
    if (generation != generation_ || conn_ < 0) return false;
    if (unregistered) unregistered_.store(true);
    return SendRecord(conn_, message, {});
}

void MemoryEngineListener::Disconnect() {
    std::lock_guard lock(send_mutex_);
    if (conn_ >= 0) close(conn_);
    conn_ = -1;
    ++generation_;
    connected_.store(false);
}

void MemoryEngineListener::Unmap() {
    // Only the mapping and our fds go: the engine keeps the memory.
    detail::UnmapAndClose(mapped_, mapped_size_, files_);
    mapped_ = nullptr;
    mapped_size_ = 0;
    files_.clear();
}

void MemoryEngineListener::Run() {
    std::vector<char> message;
    while (true) {
        // conn_ and generation_ change on this thread only.
        const int c = conn_;
        pollfd fds[3] = {{wake_fd_, POLLIN, 0},
                         {listen_fd_, POLLIN, 0},
                         {c, POLLIN, 0}};  // ignored while c < 0
        if (poll(fds, 3, -1) < 0) {
            if (errno == EINTR) continue;
            PLOG(ERROR) << "real client: poll";
            return;
        }
        if (fds[0].revents) return;  // Close: the engine keeps the segment
        if (fds[1].revents) {
            const int accepted =
                accept4(listen_fd_, nullptr, nullptr, SOCK_CLOEXEC);
            if (accepted >= 0 && c >= 0) {
                LOG(ERROR) << "real client: a second memory engine connected "
                              "to "
                           << path_ << ", refused";
                close(accepted);
            } else if (accepted >= 0) {
                {
                    std::lock_guard lock(send_mutex_);
                    conn_ = accepted;
                    ++generation_;
                }
                unregistered_.store(false);
                connected_.store(true);
                LOG(INFO) << "real client: memory engine connected";
            }
        }
        if (c < 0 || !fds[2].revents) continue;
        std::vector<int> passed;
        const int got = ReceiveRecord(c, &message, &passed);
        if (got <= 0) {
            CloseAll(&passed);
            // The engine is gone. Without an unregister first it crashed or
            // was killed: the master must stop using the segment now.
            LOG(INFO) << "real client: memory engine disconnected";
            if (mapped_ && !unregistered_.load()) host_->OnLost();
            Unmap();
            Disconnect();
            continue;
        }
        Serve(message, &passed);
    }
}

void MemoryEngineListener::Serve(const std::vector<char>& message,
                                 std::vector<int>* passed) {
    const uint64_t generation = generation_;
    Reader r(message);
    const auto type = r.Header();
    if (!type) {
        CloseAll(passed);
        // Answer anyway: an engine waiting to register then fails instead
        // of waiting forever.
        LOG(ERROR) << "real client: cannot decode a message from the memory "
                      "engine (incompatible version?)";
        Send(generation, EncodeCode(kRegisterDone, ErrorCode::INVALID_PARAMS));
        return;
    }
    if (*type == kRegister) {
        SegmentInfo info;
        std::vector<Region> regions;
        std::vector<SegmentFile> files;
        if (!DecodeRegister(r, &info, &regions, &files, *passed)) {
            CloseAll(passed);
            LOG(ERROR) << "real client: bad register message";
            Send(generation,
                 EncodeCode(kRegisterDone, ErrorCode::INVALID_PARAMS));
            return;
        }
        Unmap();
        // Page aligned is enough here: only the engine's base is registered
        // with the master.
        char* mapped = detail::MapFiles(files, info.size, 4096);
        if (mapped == nullptr) {
            CloseAll(passed);
            Send(generation,
                 EncodeCode(kRegisterDone, ErrorCode::INTERNAL_ERROR));
            return;
        }
        passed->clear();  // owned by files_ now
        mapped_ = mapped;
        mapped_size_ = info.size;
        files_ = std::move(files);
        unregistered_.store(false);
        host_->OnRegister(
            HostedSegment{.info = info,
                          .local_base = mapped_,
                          .regions = std::move(regions)},
            [this, generation](ErrorCode code) {
                Send(generation, EncodeCode(kRegisterDone, code));
            });
        return;
    }
    CloseAll(passed);
    if (*type == kUnregister) {
        int64_t grace_ms = 0;
        r.Get(&grace_ms);
        host_->OnUnregister(std::chrono::milliseconds{grace_ms},
                            [this, generation](ErrorCode code) {
                                Send(generation,
                                     EncodeCode(kUnregisterDone, code),
                                     /*unregistered=*/true);
                            });
        return;
    }
    LOG(WARNING) << "real client: unknown message type " << *type
                 << " from the memory engine, ignored";
}

}  // namespace mooncake::v2::memory_engine
