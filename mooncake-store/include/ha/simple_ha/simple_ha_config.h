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

#include <cstdint>
#include <string>
#include <string_view>

#include <ylt/util/tl/expected.hpp>

namespace mooncake::ha::simple_ha {

// Upper bound for each of the checkpoint worker pools.
inline constexpr uint32_t kMaxCheckpointSyncWorkers = 256;
inline constexpr uint32_t kDefaultCheckpointShardWorkers = 32;
inline constexpr uint32_t kDefaultCheckpointSegmentWorkers = 2;
// Default and upper bound of simple_ha_pull_max_entries; the same values as
// kMaxPullWalBatchEntries and kPullWalBatchEntriesLimit (wal_ring.h).
inline constexpr uint32_t kDefaultPullMaxEntries = 131'072;
inline constexpr uint32_t kMaxPullMaxEntries = 1'048'576;

/**
 * Configuration for the Simple HA replication module.
 *
 * Simple HA is the HA of a master started with `enable_ha`, in place of the
 * existing HA, unless `enable_simple_ha` is turned off (see
 * DecideSimpleHAMode). The two masters find each other through their
 * presence keys in etcd, as the existing HA's masters find the leader through
 * the leader key, so no peer address is configured. The defaults below
 * describe the failover budget documented in
 * docs/source/design/store/simple-ha.md (section 05).
 */
struct SimpleHAConfig {
    // Whether this master runs Simple HA; the master sets it from
    // DecideSimpleHAMode.
    bool enable{false};

    // Client RPC address of this node, published as the leader key value
    // (clients connect to it) and as the name of its presence key. When left
    // empty the master derives it from its RPC address and port, as the
    // existing HA does for the leader key.
    std::string local_address;

    // Port of this node's replication listener, which serves the peer's
    // probe, checkpoint and WAL pull RPCs in both roles. The client RPC port
    // listens only while this node serves, as with the existing HA, so the
    // nodes reach each other on this separate port. 0 means the RPC port + 1
    // (ApplySimpleHAReplicationDefaults).
    uint32_t replication_port{0};
    // Replication endpoint ("host:port") this node publishes in its presence
    // key for the peer's probe and sync clients. Empty means the host of
    // local_address with replication_port; set it when the peer reaches this
    // node through another address (NAT, a proxy).
    std::string replication_address;

    // Leader election backend and its connection string, shared with the
    // existing HA (--ha_backend_type and --ha_backend_connstring, falling
    // back to --etcd_endpoints for etcd). The leader key is the existing HA's
    // master_view key, so HA-aware clients follow a Simple HA failover. The
    // masters find each other through presence keys, which only the etcd
    // backend implements, so Simple HA runs on etcd.
    std::string ha_backend_type{"etcd"};
    std::string ha_backend_connstring;
    // Namespace of the election and presence keys. Defaults to
    // MasterConfig::cluster_id.
    std::string cluster_id;

    // Standby pull interval for WAL batches.
    uint32_t pull_interval_ms{1000};

    // Entries a standby asks for in one WAL pull. Sent in the request's
    // max_entries, so it is the standby's setting: a leader returns up to it
    // (at most kMaxPullMaxEntries); an older leader caps it at the default.
    uint32_t pull_max_entries{kDefaultPullMaxEntries};

    // Number of entries in the in-memory WAL ring. The ring is variable
    // sized per entry and overwrites the oldest entries when full.
    uint64_t wal_slots{31'457'280};

    // Optional byte ceiling for the in-memory WAL ring (0 = unlimited bytes,
    // bounded only by `wal_slots`). When non-zero, oldest whole chunks are
    // evicted if live chunk memory exceeds this limit (while always keeping
    // the newest chunk).
    uint64_t wal_max_bytes{0};

    // Leader lease TTL (T in the failover budget). The existing HA's 5s does
    // not satisfy the 3-4s crash window budget; Simple HA requires a value
    // <= 4000ms.
    uint32_t lease_ttl_ms{4000};

    // Lease keepalive interval (K in the failover budget). Must satisfy
    // 2K < serve_deadline_ms < lease_ttl_ms.
    uint32_t keepalive_interval_ms{1000};

    // Local serve deadline (D in the failover budget). The node stops
    // serving at last_successful_renew + D, independently of lease-loss
    // detection. Must satisfy 2K < D < T.
    uint32_t serve_deadline_ms{3100};

    // Idle timeout of a checkpoint pagination session. A session is refreshed
    // by BeginCheckpoint and every CheckpointChunk request.
    uint32_t checkpoint_session_timeout_ms{30000};

    // Checkpoint sync concurrency, one value for both roles: the shards a
    // standby pulls at once, and the threads a leader serializes shards with.
    // The two nodes may run different values, e.g. during an upgrade.
    uint32_t checkpoint_shard_worker_num{kDefaultCheckpointShardWorkers};
    // Standby segment owners for checkpoint merges. WAL replay uses its own
    // runner on the standby shard pool.
    uint32_t checkpoint_segment_worker_num{kDefaultCheckpointSegmentWorkers};
    // Bandwidth limit of a standby's checkpoint pulls in MiB/s (1 MiB =
    // 1048576 bytes), shared by all its workers; 5120 = 5 GiB/s, 0 =
    // unlimited.
    uint32_t checkpoint_pull_rate_mb{5120};

    // How long after a promotion a restored client that has not remounted is
    // kept alive without a ping. Its heartbeat can be stuck for a whole client
    // RPC timeout (30s by default) in a ping to a hung or unreachable old
    // leader before it reaches this one. 0 keeps the normal client TTL. A
    // client that died during the failover is cleaned up when it ends.
    uint32_t restored_client_grace_ms{60000};

    // Maximum time to wait for a peer that is alive (presence key exists) but
    // unreachable over RPC before failing open (degraded), and for a leader
    // after resigning to the peer. 0 means wait indefinitely, which keeps the
    // peer's unreplicated records at the cost of availability.
    uint32_t presence_max_wait_ms{5000};

    // Single peer probe timeout and number of probes per promotion.
    uint32_t probe_timeout_ms{200};
    uint32_t probe_attempts{2};

    // Presence lease TTL is derived from T: max(1s, min(4s, T/2)).
    [[nodiscard]] uint32_t presence_ttl_ms() const {
        const uint32_t half = lease_ttl_ms / 2;
        const uint32_t clamped = half < 4000 ? half : 4000;
        return clamped < 1000 ? 1000 : clamped;
    }

    // Replication endpoint this node publishes: replication_address, or the
    // host of local_address with replication_port.
    [[nodiscard]] std::string LocalReplicationAddress() const;
};

/**
 * Fill the replication endpoint defaults; called before validation. An unset
 * replication_port becomes rpc_port + 1.
 */
void ApplySimpleHAReplicationDefaults(SimpleHAConfig& config,
                                      uint32_t rpc_port);

struct SimpleHAModeDecision {
    bool use_simple_ha{false};
    // Why a master asking for Simple HA keeps the existing HA (or, for a
    // configuration of the first Simple HA release, no HA); empty otherwise.
    std::string fallback_reason;
};

/**
 * Decide whether a master runs Simple HA, from its HA settings and
 * `config.enable` holding enable_simple_ha (true by default).
 *
 * Simple HA is the HA of a master started with enable_ha, so a deployment of
 * the existing HA switches to it without a configuration change; without
 * enable_ha (e.g. the first Simple HA release's enable_simple_ha alone) it
 * does not run. The master keeps
 * the existing HA, with the reason, when its configuration needs it: OpLog
 * replication, snapshot backup or restore (`snapshot_enabled`: Simple HA
 * runs MasterService on both nodes from startup, so the standby would write
 * snapshots of its empty serving state too), a memory allocator other than
 * offset, an election backend other than etcd (peer discovery uses etcd
 * presence keys), or a build without etcd.
 */
SimpleHAModeDecision DecideSimpleHAMode(bool enable_ha,
                                        const SimpleHAConfig& config,
                                        bool oplog_enabled,
                                        bool snapshot_enabled,
                                        const std::string& memory_allocator,
                                        bool etcd_built);

/**
 * Validate a Simple HA configuration.
 *
 * Validation is a no-op when Simple HA is disabled, so an untouched config
 * cannot change the behavior of a non-Simple-HA master. When enabled, the
 * function checks the endpoint fields and the failover-budget relationships.
 *
 * @return empty expected on success, otherwise a human readable error.
 */
tl::expected<void, std::string> ValidateSimpleHAConfig(
    const SimpleHAConfig& config);

/**
 * Validate that Simple HA can be enabled alongside the rest of the master
 * configuration. Simple HA owns leadership and replication itself and must not
 * be combined with the existing OpLog based HA path. The standby places every
 * replicated buffer at its address in a segment allocator, which only the
 * offset memory allocator supports.
 */
tl::expected<void, std::string> ValidateSimpleHACompatibility(
    const SimpleHAConfig& config, bool legacy_ha_enabled, bool oplog_enabled,
    const std::string& memory_allocator);

}  // namespace mooncake::ha::simple_ha
