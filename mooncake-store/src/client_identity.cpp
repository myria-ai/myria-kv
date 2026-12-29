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

#include "client_identity.h"

#include <arpa/inet.h>
#include <fcntl.h>
#include <glog/logging.h>
#include <netinet/in.h>
#include <sys/file.h>
#include <sys/socket.h>
#include <unistd.h>

#include <algorithm>
#include <cerrno>
#include <cstring>
#include <set>
#include <thread>
#include <filesystem>
#include <fstream>
#include <sstream>

#include <ylt/struct_json/json_reader.h>
#include <ylt/struct_json/json_writer.h>

namespace mooncake {
namespace {

namespace fs = std::filesystem;

constexpr const char* kSourceClient = "client";
constexpr const char* kSourcePreUpgrade = "preupgrade";

// On-disk form. Integers that the Python tool writes are read as int64 so
// an out-of-range value is rejected instead of wrapping.
struct ClientIdentitySegmentWire {
    std::string id;
    std::string name;
};
YLT_REFL(ClientIdentitySegmentWire, id, name);

struct ClientIdentityWire {
    int64_t version{0};
    std::string source;
    std::string client_id;
    std::string host;
    int64_t offload_port{0};
    std::string te_endpoint;
    std::vector<ClientIdentitySegmentWire> memory_segments;
    std::vector<std::string> retired_segments;
    // Optional: absent in a file written before the field, read as false.
    std::optional<bool> resync_complete;
    int64_t written_at_ms{0};
};
YLT_REFL(ClientIdentityWire, version, source, client_id, host, offload_port,
         te_endpoint, memory_segments, retired_segments, resync_complete,
         written_at_ms);

fs::path IdentityPath(const std::string& dir) {
    return fs::path(dir) / kClientIdentityFileName;
}

// A "first-second" id. StringToUuid accepts a zero id and a leading sign
// (stoull); neither is a generated id.
bool ParseId(const std::string& text, UUID& id) {
    if (text.empty() ||
        text.find_first_not_of("0123456789-") != std::string::npos) {
        return false;
    }
    if (!StringToUuid(text, id)) {
        return false;
    }
    return !(id.first == 0 && id.second == 0);
}

tl::expected<ClientIdentity, std::string> FromWire(
    const ClientIdentityWire& wire) {
    if (wire.version != kClientIdentityVersion) {
        return tl::make_unexpected("unknown version " +
                                   std::to_string(wire.version));
    }
    ClientIdentity identity;
    if (wire.source == kSourceClient) {
        identity.source = ClientIdentitySource::kClient;
    } else if (wire.source == kSourcePreUpgrade) {
        identity.source = ClientIdentitySource::kPreUpgrade;
    } else {
        return tl::make_unexpected("unknown source '" + wire.source + "'");
    }
    if (!ParseId(wire.client_id, identity.client_id)) {
        return tl::make_unexpected("bad client_id '" + wire.client_id + "'");
    }
    if (wire.host.empty()) {
        return tl::make_unexpected("empty host");
    }
    identity.host = wire.host;
    if (wire.offload_port <= 0 || wire.offload_port > 65535) {
        return tl::make_unexpected("bad offload_port " +
                                   std::to_string(wire.offload_port));
    }
    identity.offload_port = static_cast<uint16_t>(wire.offload_port);
    identity.te_endpoint = wire.te_endpoint;
    for (const auto& segment : wire.memory_segments) {
        ClientIdentitySegment parsed;
        if (!ParseId(segment.id, parsed.id)) {
            return tl::make_unexpected("bad memory segment id '" + segment.id +
                                       "'");
        }
        parsed.name = segment.name;
        identity.memory_segments.push_back(std::move(parsed));
    }
    for (const auto& text : wire.retired_segments) {
        UUID id;
        if (!ParseId(text, id)) {
            return tl::make_unexpected("bad retired segment id '" + text + "'");
        }
        identity.retired_segments.push_back(id);
    }
    identity.resync_complete = wire.resync_complete.value_or(false);
    identity.written_at_ms = wire.written_at_ms;
    return identity;
}

ClientIdentityWire ToWire(const ClientIdentity& identity) {
    ClientIdentityWire wire;
    wire.version = kClientIdentityVersion;
    wire.source = identity.source == ClientIdentitySource::kPreUpgrade
                      ? kSourcePreUpgrade
                      : kSourceClient;
    wire.client_id = UuidToString(identity.client_id);
    wire.host = identity.host;
    wire.offload_port = identity.offload_port;
    wire.te_endpoint = identity.te_endpoint;
    for (const auto& segment : identity.memory_segments) {
        wire.memory_segments.push_back(
            {UuidToString(segment.id), segment.name});
    }
    for (const auto& id : identity.retired_segments) {
        wire.retired_segments.push_back(UuidToString(id));
    }
    wire.resync_complete = identity.resync_complete;
    wire.written_at_ms = identity.written_at_ms;
    return wire;
}

bool WriteAll(int fd, const std::string& data) {
    const char* ptr = data.data();
    size_t remaining = data.size();
    while (remaining > 0) {
        const ssize_t n = write(fd, ptr, remaining);
        if (n < 0 && errno == EINTR) {
            continue;
        }
        if (n <= 0) {
            return false;
        }
        ptr += n;
        remaining -= static_cast<size_t>(n);
    }
    return true;
}

}  // namespace

tl::expected<std::optional<ClientIdentity>, ErrorCode> ReadClientIdentity(
    const std::string& dir) {
    const auto path = IdentityPath(dir);
    std::error_code ec;
    if (!fs::exists(path, ec)) {
        if (ec) {
            LOG(WARNING) << "client_identity: cannot stat " << path << ": "
                         << ec.message();
            return tl::make_unexpected(ErrorCode::FILE_READ_FAIL);
        }
        return std::optional<ClientIdentity>{};
    }
    std::ifstream in(path);
    if (!in) {
        LOG(WARNING) << "client_identity: cannot open " << path;
        return tl::make_unexpected(ErrorCode::FILE_READ_FAIL);
    }
    std::stringstream content;
    content << in.rdbuf();
    if (in.bad()) {
        LOG(WARNING) << "client_identity: cannot read " << path;
        return tl::make_unexpected(ErrorCode::FILE_READ_FAIL);
    }

    ClientIdentityWire wire;
    try {
        struct_json::from_json(wire, content.str());
    } catch (const std::exception& e) {
        LOG(WARNING) << "client_identity: malformed " << path << ": "
                     << e.what();
        return tl::make_unexpected(ErrorCode::INVALID_PARAMS);
    }
    auto identity = FromWire(wire);
    if (!identity) {
        LOG(WARNING) << "client_identity: invalid " << path << ": "
                     << identity.error();
        return tl::make_unexpected(ErrorCode::INVALID_PARAMS);
    }
    return std::optional<ClientIdentity>{std::move(*identity)};
}

tl::expected<void, ErrorCode> WriteClientIdentity(
    const std::string& dir, const ClientIdentity& identity) {
    std::string json;
    struct_json::to_json(ToWire(identity), json);
    json.push_back('\n');

    const auto path = IdentityPath(dir);
    const auto tmp_path = path.string() + ".tmp";
    const int fd =
        open(tmp_path.c_str(), O_WRONLY | O_CREAT | O_TRUNC | O_CLOEXEC, 0644);
    if (fd < 0) {
        LOG(ERROR) << "client_identity: cannot create " << tmp_path << ": "
                   << strerror(errno);
        return tl::make_unexpected(ErrorCode::FILE_WRITE_FAIL);
    }
    const bool written = WriteAll(fd, json) && fsync(fd) == 0;
    const int saved_errno = errno;
    close(fd);
    if (!written) {
        LOG(ERROR) << "client_identity: cannot write " << tmp_path << ": "
                   << strerror(saved_errno);
        unlink(tmp_path.c_str());
        return tl::make_unexpected(ErrorCode::FILE_WRITE_FAIL);
    }
    if (rename(tmp_path.c_str(), path.c_str()) != 0) {
        LOG(ERROR) << "client_identity: cannot rename " << tmp_path << " to "
                   << path << ": " << strerror(errno);
        unlink(tmp_path.c_str());
        return tl::make_unexpected(ErrorCode::FILE_WRITE_FAIL);
    }
    const int dir_fd = open(dir.c_str(), O_RDONLY | O_DIRECTORY | O_CLOEXEC);
    if (dir_fd < 0 || fsync(dir_fd) != 0) {
        // The new file is in place; only its durability across a power loss
        // is in doubt, and a lost update falls back to a full re-report.
        LOG(WARNING) << "client_identity: cannot fsync " << dir << ": "
                     << strerror(errno);
    }
    if (dir_fd >= 0) {
        close(dir_fd);
    }
    return {};
}

ClientDirectoryLock::~ClientDirectoryLock() {
    if (fd_ >= 0) {
        close(fd_);  // releases the flock
    }
}

ClientDirectoryLock::ClientDirectoryLock(ClientDirectoryLock&& other) noexcept
    : fd_(other.fd_) {
    other.fd_ = -1;
}

ClientDirectoryLock& ClientDirectoryLock::operator=(
    ClientDirectoryLock&& other) noexcept {
    if (this != &other) {
        if (fd_ >= 0) {
            close(fd_);
        }
        fd_ = other.fd_;
        other.fd_ = -1;
    }
    return *this;
}

tl::expected<ClientDirectoryLock, ErrorCode> ClientDirectoryLock::Acquire(
    const std::string& dir) {
    const auto path = fs::path(dir) / kClientDirectoryLockFileName;
    const int fd = open(path.c_str(), O_RDWR | O_CREAT | O_CLOEXEC, 0644);
    if (fd < 0) {
        LOG(ERROR) << "client_identity: cannot open " << path << ": "
                   << strerror(errno);
        return tl::make_unexpected(ErrorCode::FILE_OPEN_FAIL);
    }
    int rc;
    do {
        rc = flock(fd, LOCK_EX | LOCK_NB);
    } while (rc != 0 && errno == EINTR);
    if (rc != 0) {
        const int saved_errno = errno;
        close(fd);
        if (saved_errno == EWOULDBLOCK) {
            LOG(WARNING) << "client_identity: " << path
                         << " is locked by another process";
        } else {
            LOG(ERROR) << "client_identity: cannot lock " << path << ": "
                       << strerror(saved_errno);
        }
        return tl::make_unexpected(ErrorCode::FILE_LOCK_FAIL);
    }
    return ClientDirectoryLock(fd);
}

namespace {

bool IsTransientMasterError(ErrorCode err) {
    return err == ErrorCode::RPC_TIMEOUT || err == ErrorCode::RPC_FAIL ||
           err == ErrorCode::UNAVAILABLE_IN_CURRENT_STATUS ||
           err == ErrorCode::TASK_PENDING_LIMIT_EXCEEDED;
}

// The port of "host:port" or "[v6]:port"; nullopt without one.
std::optional<uint16_t> PortOf(const std::string& endpoint) {
    std::string port;
    if (!endpoint.empty() && endpoint.front() == '[') {
        const auto close = endpoint.find("]:");
        if (close == std::string::npos) {
            return std::nullopt;
        }
        port = endpoint.substr(close + 2);
    } else {
        const auto colon = endpoint.find(':');
        if (colon == std::string::npos ||
            endpoint.find(':', colon + 1) != std::string::npos) {
            return std::nullopt;  // no port, or a bare IPv6 address
        }
        port = endpoint.substr(colon + 1);
    }
    if (port.empty() || port.size() > 5 ||
        port.find_first_not_of("0123456789") != std::string::npos) {
        return std::nullopt;
    }
    const int value = std::stoi(port);
    if (value <= 0 || value > 65535) {
        return std::nullopt;
    }
    return static_cast<uint16_t>(value);
}

}  // namespace

const char* ClientIdReuseResultName(ClientIdReuseResult result) {
    switch (result) {
        case ClientIdReuseResult::kReused:
            return "reused";
        case ClientIdReuseResult::kNotApplicable:
            return "not_applicable";
        case ClientIdReuseResult::kDirectoryLocked:
            return "directory_locked";
        case ClientIdReuseResult::kNoIdentityFile:
            return "no_identity_file";
        case ClientIdReuseResult::kIdentityUnreadable:
            return "identity_unreadable";
        case ClientIdReuseResult::kHostChanged:
            return "host_changed";
        case ClientIdReuseResult::kOffloadPortUnavailable:
            return "offload_port_unavailable";
        case ClientIdReuseResult::kTransferEndpointUnchanged:
            return "te_endpoint_unchanged";
        case ClientIdReuseResult::kRegistrationGone:
            return "registration_gone";
        case ClientIdReuseResult::kMasterUnavailable:
            return "master_unavailable";
    }
    return "unknown";
}

ClientIdReuseResult CheckClientIdReusable(
    const ClientIdentity& identity, const ClientIdReuseLocalFacts& facts) {
    if (!facts.bound_offload_port.has_value() ||
        facts.ssd_capacity_bytes <= 0) {
        return ClientIdReuseResult::kNotApplicable;
    }
    if (identity.host != facts.host) {
        return ClientIdReuseResult::kHostChanged;
    }
    if (*facts.bound_offload_port != identity.offload_port) {
        return ClientIdReuseResult::kOffloadPortUnavailable;
    }
    if (facts.fixed_te_endpoint.has_value() &&
        *facts.fixed_te_endpoint == identity.te_endpoint) {
        return ClientIdReuseResult::kTransferEndpointUnchanged;
    }
    return ClientIdReuseResult::kReused;
}

ClientIdReuseDecision ReuseClientIdOnMaster(
    const ClientIdentity& identity, int64_t ssd_capacity_bytes,
    ClientIdReuseMasterOps& ops, const ClientIdReuseRetryPolicy& retry) {
    const auto sleep =
        retry.sleep ? retry.sleep : [](std::chrono::milliseconds duration) {
            std::this_thread::sleep_for(duration);
        };
    const int attempts = std::max(1, retry.attempts);
    const UUID& client_id = identity.client_id;
    ClientIdReuseDecision decision;

    // 1. The LOCAL_DISK registration must still be there: reusing an id the
    // master has dropped would leave the disk's objects unregistered.
    auto backoff = retry.initial_backoff;
    for (int attempt = 1;; ++attempt) {
        auto probed = ops.ProbeLocalDisk(client_id, ssd_capacity_bytes);
        if (probed) {
            break;
        }
        const ErrorCode err = probed.error();
        if (err == ErrorCode::SEGMENT_NOT_FOUND) {
            LOG(INFO) << "client_identity: master has no LOCAL_DISK "
                         "registration for client_id="
                      << client_id;
            decision.result = ClientIdReuseResult::kRegistrationGone;
            return decision;
        }
        if (!IsTransientMasterError(err) || attempt >= attempts) {
            LOG(WARNING) << "client_identity: probing the registration of "
                            "client_id="
                         << client_id << " failed after " << attempt
                         << " attempt(s): " << toString(err);
            decision.result = ClientIdReuseResult::kMasterUnavailable;
            return decision;
        }
        sleep(backoff);
        backoff = std::min(backoff * 2, retry.max_backoff);
    }

    // 2. The previous process's memory segments, and the ones it had
    // retired (in case a failover brought them back), are unmounted before
    // this process mounts its own: the master would otherwise keep them
    // under a live id, allocating new writes on memory that is gone.
    std::vector<UUID> targets;
    std::set<UUID> seen;
    for (const auto& segment : identity.memory_segments) {
        if (seen.insert(segment.id).second) {
            targets.push_back(segment.id);
        }
    }
    for (const auto& id : identity.retired_segments) {
        if (seen.insert(id).second) {
            targets.push_back(id);
        }
    }
    for (const auto& segment_id : targets) {
        backoff = retry.initial_backoff;
        for (int attempt = 1;; ++attempt) {
            auto unmounted = ops.UnmountSegment(client_id, segment_id);
            const ErrorCode err = unmounted ? ErrorCode::OK : unmounted.error();
            if (err == ErrorCode::OK || err == ErrorCode::SEGMENT_NOT_FOUND ||
                err == ErrorCode::UNAVAILABLE_IN_CURRENT_STATUS) {
                break;
            }
            if (!IsTransientMasterError(err) || attempt >= attempts) {
                LOG(WARNING)
                    << "client_identity: unmounting segment " << segment_id
                    << " of client_id=" << client_id << " failed after "
                    << attempt << " attempt(s): " << toString(err);
                decision.result = ClientIdReuseResult::kMasterUnavailable;
                return decision;
            }
            sleep(backoff);
            backoff = std::min(backoff * 2, retry.max_backoff);
        }
    }

    decision.result = ClientIdReuseResult::kReused;
    decision.client_id = client_id;
    for (const auto& segment : identity.memory_segments) {
        decision.retired_segments.push_back(segment.id);
    }
    return decision;
}

PortReservation::PortReservation(const std::vector<uint16_t>& ports) {
    for (const uint16_t port : ports) {
        if (port == 0 ||
            std::find(held_.begin(), held_.end(), port) != held_.end()) {
            continue;
        }
        const int fd = socket(AF_INET, SOCK_STREAM | SOCK_CLOEXEC, 0);
        if (fd < 0) {
            continue;
        }
        sockaddr_in addr{};
        addr.sin_family = AF_INET;
        addr.sin_addr.s_addr = htonl(INADDR_ANY);
        addr.sin_port = htons(port);
        if (bind(fd, reinterpret_cast<sockaddr*>(&addr), sizeof(addr)) != 0 ||
            listen(fd, 1) != 0) {
            close(fd);
            continue;
        }
        fds_.push_back(fd);
        held_.push_back(port);
    }
}

PortReservation::~PortReservation() {
    for (const int fd : fds_) {
        close(fd);
    }
}

std::vector<uint16_t> PortsToAvoid(const ClientIdentity& identity) {
    std::vector<uint16_t> ports;
    auto add = [&ports](const std::string& endpoint) {
        auto port = PortOf(endpoint);
        if (port &&
            std::find(ports.begin(), ports.end(), *port) == ports.end()) {
            ports.push_back(*port);
        }
    };
    add(identity.te_endpoint);
    for (const auto& segment : identity.memory_segments) {
        add(segment.name);
    }
    return ports;
}

}  // namespace mooncake
