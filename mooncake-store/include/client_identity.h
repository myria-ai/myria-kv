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

#pragma once

#include <chrono>
#include <cstdint>
#include <functional>
#include <optional>
#include <string>
#include <vector>

#include <ylt/util/tl/expected.hpp>

#include "types.h"

namespace mooncake {

/**
 * Identity of the mc-client process that last used an SSD directory, kept in
 * the directory so the next process can reuse its client_id and skip the
 * full re-report of the objects on disk (design: "mc-client 重启时复用
 * client_id", 2026-11-04_11-05-mooncake-summary2.md).
 *
 * The file is JSON so the pre-upgrade tool can write it from Python; ids are
 * written "first-second" in decimal, the way the master admin API shows
 * them. Fields the client does not know are ignored.
 */
inline constexpr const char* kClientIdentityFileName =
    "mooncake_client_identity.json";
// Held with flock(LOCK_EX) for the life of the process that uses the
// directory.
inline constexpr const char* kClientDirectoryLockFileName =
    ".mooncake_client.lock";
inline constexpr int kClientIdentityVersion = 1;

enum class ClientIdentitySource {
    kClient,      // written by the client itself
    kPreUpgrade,  // written by the pre-upgrade tool for an old client
};

struct ClientIdentitySegment {
    UUID id{0, 0};
    std::string name;
};

struct ClientIdentity {
    ClientIdentitySource source{ClientIdentitySource::kClient};
    UUID client_id{0, 0};
    // The client's --host, without a port.
    std::string host;
    uint16_t offload_port{0};
    // host:port of the transfer engine handshake listener.
    std::string te_endpoint;
    // Memory segments mounted by that process.
    std::vector<ClientIdentitySegment> memory_segments;
    // Memory segments of an earlier process that were unmounted when the id
    // was reused; unmounted again after a failover in case the UNMOUNT had
    // not reached the standby.
    std::vector<UUID> retired_segments;
    // The master's LOCAL_DISK registration of client_id covered the whole
    // disk when this was written: the last rescan had finished, and no mount
    // had replaced the registration since. Written false before every
    // LOCAL_DISK mount and rescan, true once the rescan is done. A process
    // that reuses the id skips its startup rescan only when true; false, or
    // absent (a file from before the field), rescans under the reused id.
    bool resync_complete{false};
    int64_t written_at_ms{0};
};

/**
 * Reads the identity file in `dir`.
 * @return std::nullopt when there is no file; FILE_READ_FAIL when it cannot
 * be read; INVALID_PARAMS when it is malformed or from an unknown version.
 */
tl::expected<std::optional<ClientIdentity>, ErrorCode> ReadClientIdentity(
    const std::string& dir);

/**
 * Writes the identity file in `dir` atomically: a temporary file, fsync,
 * rename, fsync of the directory.
 * @return FILE_WRITE_FAIL on any failure; the previous file is then intact.
 */
tl::expected<void, ErrorCode> WriteClientIdentity(
    const std::string& dir, const ClientIdentity& identity);

/**
 * Exclusive flock on the lock file of an SSD directory. Held for the life of
 * the process; released when the object is destroyed or the process exits,
 * however it exits.
 */
class ClientDirectoryLock {
   public:
    ClientDirectoryLock() = default;
    ~ClientDirectoryLock();
    ClientDirectoryLock(ClientDirectoryLock&& other) noexcept;
    ClientDirectoryLock& operator=(ClientDirectoryLock&& other) noexcept;
    ClientDirectoryLock(const ClientDirectoryLock&) = delete;
    ClientDirectoryLock& operator=(const ClientDirectoryLock&) = delete;

    /**
     * @return FILE_OPEN_FAIL when the lock file cannot be opened or created;
     * FILE_LOCK_FAIL when another open file description holds the lock.
     */
    static tl::expected<ClientDirectoryLock, ErrorCode> Acquire(
        const std::string& dir);

    [[nodiscard]] bool held() const { return fd_ >= 0; }

   private:
    explicit ClientDirectoryLock(int fd) : fd_(fd) {}
    int fd_{-1};
};

/**
 * Outcome of the client_id reuse check at startup. Logged and exported by
 * name (mooncake_client_id_reuse{result=...}).
 */
enum class ClientIdReuseResult {
    kReused,
    // Reuse does not apply: not the bucket backend, no offload RPC server, or
    // no SSD capacity configured.
    kNotApplicable,
    kDirectoryLocked,
    kNoIdentityFile,
    kIdentityUnreadable,
    kHostChanged,
    // The offload RPC server could not bind the port in the file, so the
    // replicas' endpoint would change.
    kOffloadPortUnavailable,
    // The transfer engine endpoint cannot differ from the old one (a fixed
    // hostname port outside P2P handshake mode).
    kTransferEndpointUnchanged,
    // The master no longer has the LOCAL_DISK registration of the id.
    kRegistrationGone,
    // The probe or an unmount failed.
    kMasterUnavailable,
};

const char* ClientIdReuseResultName(ClientIdReuseResult result);

/**
 * What the startup checks know about this process.
 */
struct ClientIdReuseLocalFacts {
    // --host without a port.
    std::string host;
    // Port the offload RPC server bound; nullopt without a server.
    std::optional<uint16_t> bound_offload_port;
    // The transfer engine endpoint this process must use when it cannot be
    // chosen at startup (a fixed hostname port outside P2P handshake mode);
    // nullopt when it is chosen at startup and can avoid the old one.
    std::optional<std::string> fixed_te_endpoint;
    // SSD capacity the client reports (total_size_limit).
    int64_t ssd_capacity_bytes{0};
};

/**
 * Checks that need no master: host, offload port, transfer endpoint and
 * capacity. kReused means the master checks may go ahead.
 */
ClientIdReuseResult CheckClientIdReusable(const ClientIdentity& identity,
                                          const ClientIdReuseLocalFacts& facts);

/**
 * The master calls the reuse makes, as the identity's client_id.
 */
class ClientIdReuseMasterOps {
   public:
    virtual ~ClientIdReuseMasterOps() = default;
    // ReportSsdCapacity: OK when the master still has the LOCAL_DISK
    // registration, SEGMENT_NOT_FOUND when it has not. Never creates one,
    // unlike MountLocalDiskSegment.
    virtual tl::expected<void, ErrorCode> ProbeLocalDisk(
        const UUID& client_id, int64_t capacity_bytes) = 0;
    virtual tl::expected<void, ErrorCode> UnmountSegment(
        const UUID& client_id, const UUID& segment_id) = 0;
};

struct ClientIdReuseRetryPolicy {
    int attempts{6};
    std::chrono::milliseconds initial_backoff{1000};
    std::chrono::milliseconds max_backoff{16000};
    // Defaults to std::this_thread::sleep_for.
    std::function<void(std::chrono::milliseconds)> sleep;
};

struct ClientIdReuseDecision {
    ClientIdReuseResult result{ClientIdReuseResult::kNoIdentityFile};
    // The reused id, when result is kReused.
    UUID client_id{0, 0};
    // The previous process's memory segments, unmounted; written to the next
    // identity file so they are unmounted again after a failover.
    std::vector<UUID> retired_segments;
};

/**
 * The master half of the reuse: probes the LOCAL_DISK registration of the
 * identity's id, then unmounts the memory segments the identity lists (the
 * previous process's and the ones it had retired). Transient errors are
 * retried. An unmount counts as done when the master answers OK,
 * SEGMENT_NOT_FOUND or UNAVAILABLE_IN_CURRENT_STATUS: the last is what a
 * master that is still sweeping the segment answers to a repeated request
 * (the first request released its allocator, so it is no longer allocatable
 * or readable).
 */
ClientIdReuseDecision ReuseClientIdOnMaster(
    const ClientIdentity& identity, int64_t ssd_capacity_bytes,
    ClientIdReuseMasterOps& ops, const ClientIdReuseRetryPolicy& retry = {});

/**
 * A listening socket on 0.0.0.0 for each port, held while the object lives,
 * so that ports chosen at startup (transfer engine, store client port) avoid
 * the previous process's.
 */
class PortReservation {
   public:
    explicit PortReservation(const std::vector<uint16_t>& ports);
    ~PortReservation();
    PortReservation(const PortReservation&) = delete;
    PortReservation& operator=(const PortReservation&) = delete;
    // Ports that could be held.
    [[nodiscard]] const std::vector<uint16_t>& held() const { return held_; }

   private:
    std::vector<int> fds_;
    std::vector<uint16_t> held_;
};

/**
 * Ports to keep away from the transfer engine and the store client port of a
 * process reusing `identity`: the port of its te_endpoint and of its memory
 * segment names.
 */
std::vector<uint16_t> PortsToAvoid(const ClientIdentity& identity);

}  // namespace mooncake
