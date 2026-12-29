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

#include <boost/functional/hash.hpp>

#include <chrono>
#include <cstddef>
#include <cstdint>
#include <functional>
#include <optional>
#include <string>
#include <string_view>
#include <vector>

#include "replica.h"
#include "tenant_id.h"
#include "types.h"

namespace mooncake::ha::simple_ha {

// WAL sequence numbers start at 1 and are treated as never overflowing.
using WalSeq = uint64_t;
inline constexpr WalSeq kFirstWalSeq = 1;

// Identity of one WAL instance / replication session. Only equality matters;
// incarnations are never ordered.
using IncarnationId = std::string;

enum class Role : uint8_t {
    kStandby = 0,
    kCandidate = 1,
    kLeader = 2,
};

inline const char* RoleToString(Role role) {
    switch (role) {
        case Role::kStandby:
            return "standby";
        case Role::kCandidate:
            return "candidate";
        case Role::kLeader:
            return "leader";
    }
    return "unknown";
}

enum class SegmentKind : uint8_t {
    kMemory = 0,
    kNoF = 1,
    kLocalDisk = 2,
};

inline const char* SegmentKindToString(SegmentKind kind) {
    switch (kind) {
        case SegmentKind::kMemory:
            return "memory";
        case SegmentKind::kNoF:
            return "nof";
        case SegmentKind::kLocalDisk:
            return "local_disk";
    }
    return "unknown";
}

/**
 * Object metadata replicated by Simple HA. It mirrors the fields needed to
 * recreate an ObjectMetadata on restore; read leases and write-in-progress
 * state are intentionally not replicated.
 */
struct ObjectRecord {
    TenantId tenant_id;
    std::string key;
    UUID client_id{0, 0};
    std::chrono::system_clock::time_point put_start_time{};
    uint64_t size{0};
    std::optional<uint64_t> object_checksum;
    ObjectDataType data_type{ObjectDataType::UNKNOWN};
    std::string group_id;
    bool hard_pinned{false};
    std::vector<Replica::Descriptor> replicas;

    [[nodiscard]] bool HasCompletedReplica() const {
        for (const auto& replica : replicas) {
            if (replica.status == ReplicaStatus::COMPLETE) {
                return true;
            }
        }
        return false;
    }
};

/**
 * Segment metadata replicated by Simple HA.
 *
 * - kMemory / kNoF: a client mounted segment identified by `id`. `base` and
 *   `size` are the address range used to attribute replicas to the segment
 *   when an UNMOUNT post-image is applied.
 * - kLocalDisk: a local disk registration identified by `client_id`; `id` is
 *   set to `client_id` so the container can index it uniformly.
 */
struct SegmentRecord {
    SegmentKind kind{SegmentKind::kMemory};
    UUID id{0, 0};
    UUID client_id{0, 0};
    std::string name;
    uintptr_t base{0};
    size_t size{0};
    std::string te_endpoint;
    std::string protocol;
    std::string host_id;
    bool enable_offloading{false};
};

struct ObjectRecordKey {
    TenantId tenant_id;
    std::string key;

    friend bool operator==(const ObjectRecordKey&,
                           const ObjectRecordKey&) = default;
};

struct ObjectRecordKeyHash {
    size_t operator()(const ObjectRecordKey& record) const noexcept {
        size_t seed = TenantIdHash{}(record.tenant_id);
        boost::hash_combine(seed, record.key);
        return seed;
    }
};

// Master metadata shard for an object record. Mirrors
// MasterService::getMetadataShardIndex: grouped keys route by group id, plain
// default-tenant keys hash the user key, other tenants combine tenant + key.
inline uint32_t ObjectRecordShardIndex(const ObjectRecord& record,
                                       uint32_t shard_count) {
    if (shard_count == 0) {
        return 0;
    }
    if (!record.group_id.empty()) {
        return static_cast<uint32_t>(
            std::hash<std::string>{}(record.group_id) % shard_count);
    }
    if (record.tenant_id.IsDefault()) {
        return static_cast<uint32_t>(
            std::hash<std::string>{}(record.key) % shard_count);
    }
    size_t seed = std::hash<std::string>{}(record.tenant_id.value());
    boost::hash_combine(seed, record.key);
    return static_cast<uint32_t>(seed % shard_count);
}

// Simple HA checkpoint scans MasterService's metadata shards.
inline constexpr uint32_t kCheckpointShardCount = 1024;

// Default maximum bytes returned by one CheckpointChunk page.
inline constexpr uint32_t kCheckpointChunkBytes = 4 * 1024 * 1024;

// A standby asks for a whole shard in one CheckpointChunk: a page this large
// holds any shard in practice (~25-40 MB at 1e8 objects over 1024 shards),
// and a larger shard falls back to offset pages.
inline constexpr uint32_t kCheckpointShardPageBytes = 256 * 1024 * 1024;

}  // namespace mooncake::ha::simple_ha
