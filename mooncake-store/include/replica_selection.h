// Copyright 2025 Mooncake Authors
//
// Replica selection for reads: given the list of replicas the master returned
// for a key, choose which one to actually fetch from.
//
// The base policy is type + locality based (local MEMORY > local NOF_SSD >
// remote MEMORY > remote NOF_SSD > LOCAL_DISK > DISK). On top of that, when a
// key has more than one *remote* MEMORY replica, the historical code kept the
// first one master happened to return, which is effectively arbitrary. This
// header adds an opt-in scoring hook so a better remote replica can be picked
// (issue #2516).
//
// Design constraints:
//   * Disabled by default — behaviour is byte-identical to the historical
//     "first remote MEMORY" pick unless the operator sets
//     MC_STORE_REPLICA_SCORING=1 or a scorer is injected.
//   * This layer only sees what a replica descriptor carries (endpoint,
//     protocol). Richer signals (NIC role, NUMA distance, live load) live in
//     the transfer engine; they can be fed in via SetRemoteReplicaScorer()
//     without mooncake-store growing a dependency on that layer.

#pragma once

#include <algorithm>
#include <atomic>
#include <chrono>
#include <cstdlib>
#include <functional>
#include <limits>
#include <mutex>
#include <shared_mutex>
#include <string>
#include <unordered_map>
#include <unordered_set>
#include <vector>

#include "replica.h"
#include "rpc_types.h"
#include "utils.h"

namespace mooncake {

// Scores a remote replica candidate; lower score == more preferred.
using ReplicaScorer = std::function<double(const Replica::Descriptor &)>;

namespace detail {

inline std::shared_mutex &ScorerMutex() {
    static std::shared_mutex mu;
    return mu;
}

inline ReplicaScorer &ScorerStorage() {
    static ReplicaScorer scorer;
    return scorer;
}

}  // namespace detail

// Return a snapshot (copy) of the current scorer. The copy is taken under a
// shared lock so concurrent reads are non-blocking. Callers invoke the
// returned copy outside the lock, avoiding both the data race and any
// potential deadlock from calling user code under a lock.
inline ReplicaScorer GetRemoteReplicaScorer() {
    std::shared_lock lk(detail::ScorerMutex());
    return detail::ScorerStorage();
}

// Inject a topology-/load-aware scorer (e.g. from the transfer engine).
// Takes a unique lock; expected to be called once during initialization.
inline void SetRemoteReplicaScorer(ReplicaScorer scorer) {
    std::unique_lock lk(detail::ScorerMutex());
    detail::ScorerStorage() = std::move(scorer);
}

// Built-in remote-replica score: prefer RDMA over TCP. Purely a function of
// info the replica already carries (protocol_), so it needs no topology.
inline double BuiltinRemoteReplicaScore(const Replica::Descriptor &r) {
    if (!r.is_memory_replica()) return 100.0;
    const std::string &proto =
        r.get_memory_descriptor().buffer_descriptor.protocol_;
    if (proto == "rdma") return 0.0;
    if (proto == "tcp") return 1.0;
    return 2.0;  // unknown protocol — least preferred, but still usable
}

// Whether remote-replica scoring is active. Opt-in via env; always on if a
// scorer has been injected. Env is read once; the injected-scorer check is
// live so tests / late injection take effect.
inline bool RemoteReplicaScoringEnabled() {
    static const bool env_enabled = [] {
        const char *env = std::getenv("MC_STORE_REPLICA_SCORING");
        return env && std::string(env) == "1";
    }();
    if (env_enabled) return true;
    std::shared_lock lk(detail::ScorerMutex());
    return static_cast<bool>(detail::ScorerStorage());
}

// Whether the replica at an index of the list may be read; for
// SelectBestReplicaIf.
using ReplicaUsable = std::function<bool(size_t index)>;

// Among the usable remote MEMORY replicas, return the lowest-scoring one
// (nullptr if none). Ties keep master return order (strictly-less
// comparison), so a symmetric cluster degrades to the historical "first
// remote MEMORY" pick.
inline const Replica::Descriptor *PickBestRemoteMemory(
    const std::vector<Replica::Descriptor> &replicas,
    const std::unordered_set<std::string> &local_endpoints,
    const ReplicaUsable &usable = nullptr) {
    ReplicaScorer scorer = GetRemoteReplicaScorer();
    const Replica::Descriptor *best = nullptr;
    double best_score = std::numeric_limits<double>::max();
    for (size_t i = 0; i < replicas.size(); ++i) {
        const auto &r = replicas[i];
        if (r.status != ReplicaStatus::COMPLETE) continue;
        if (!r.is_memory_replica()) continue;
        if (usable && !usable(i)) continue;
        if (local_endpoints.count(r.get_memory_descriptor()
                                      .buffer_descriptor.transport_endpoint_))
            continue;  // local replicas are handled by the caller
        double score = scorer ? scorer(r) : BuiltinRemoteReplicaScore(r);
        if (score < best_score) {
            best_score = score;
            best = &r;
        }
    }
    return best;
}

// SelectBestReplica among the replicas `usable` accepts (all if null).
inline const Replica::Descriptor *SelectBestReplicaIf(
    const std::vector<Replica::Descriptor> &replicas,
    const std::unordered_set<std::string> &local_endpoints,
    const ReplicaUsable &usable) {
    const Replica::Descriptor *first_memory = nullptr;
    const Replica::Descriptor *first_nof = nullptr;
    for (size_t i = 0; i < replicas.size(); ++i) {
        const auto &r = replicas[i];
        if (r.status != ReplicaStatus::COMPLETE) continue;
        if (usable && !usable(i)) continue;
        if (r.is_memory_replica()) {
            if (local_endpoints.count(
                    r.get_memory_descriptor()
                        .buffer_descriptor.transport_endpoint_)) {
                return &r;  // local MEMORY — best case
            }
            if (!first_memory) first_memory = &r;
        } else if (r.is_nof_replica()) {
            if (local_endpoints.count(
                    r.get_nof_descriptor()
                        .buffer_descriptor.transport_endpoint_)) {
                return &r;  // local NOF_SSD — also good
            }
            if (!first_nof) first_nof = &r;
        }
    }
    // No local replica. Among remote MEMORY replicas, optionally pick the
    // best-scoring one instead of the first encountered (issue #2516).
    if (first_memory && RemoteReplicaScoringEnabled()) {
        if (const auto *scored =
                PickBestRemoteMemory(replicas, local_endpoints, usable)) {
            return scored;
        }
    }
    if (first_memory) return first_memory;
    if (first_nof) return first_nof;

    const Replica::Descriptor *best = nullptr;
    for (size_t i = 0; i < replicas.size(); ++i) {
        const auto &r = replicas[i];
        if (r.status != ReplicaStatus::COMPLETE) continue;
        if (usable && !usable(i)) continue;
        if (r.is_local_disk_replica()) {
            best = &r;  // LOCAL_DISK always overrides DFS and DISK
        } else if (r.is_dfs_replica()) {
            if (!best || !best->is_local_disk_replica()) best = &r;
        } else if (r.is_disk_replica() && !best) {
            best = &r;
        }
    }
    return best;
}

// Select the best replica from a list: prefer local MEMORY, local NOF_SSD,
// remote MEMORY, remote NOF_SSD, LOCAL_DISK, DFS, then DISK. Master may return
// replicas in any order, so we always scan. When scoring is enabled and there
// are multiple remote MEMORY replicas, the best-scoring one is chosen instead
// of the first encountered.
inline const Replica::Descriptor *SelectBestReplica(
    const std::vector<Replica::Descriptor> &replicas,
    const std::unordered_set<std::string> &local_endpoints) {
    return SelectBestReplicaIf(replicas, local_endpoints, nullptr);
}

// Whether the replica at an index is best left alone: its owner is found
// unreachable, or the master lost its heartbeat. See SelectAvoiding.
using ReplicaAvoid = std::function<bool(size_t index)>;

// SelectBestReplica, passing over the replicas `avoid` names while another
// will do; when none will, the replica SelectBestReplica picks (a request to
// it then fails at once if its owner is found unreachable). `reselected`, if
// given, is set when the pick differs from SelectBestReplica's.
inline const Replica::Descriptor *SelectAvoiding(
    const std::vector<Replica::Descriptor> &replicas,
    const std::unordered_set<std::string> &local_endpoints,
    const ReplicaAvoid &avoid, bool *reselected = nullptr) {
    if (reselected) *reselected = false;
    const auto *plain = SelectBestReplica(replicas, local_endpoints);
    if (!avoid || !plain) return plain;
    const size_t plain_index = static_cast<size_t>(plain - replicas.data());
    if (!avoid(plain_index)) return plain;
    const auto *preferred = SelectBestReplicaIf(
        replicas, local_endpoints, [&](size_t i) { return !avoid(i); });
    if (!preferred) return plain;
    if (reselected) *reselected = true;
    return preferred;
}

// ---------------------------------------------------------------------------
// Read failover (docs/source/design/store/cross-host-replica.md, C1).
// ---------------------------------------------------------------------------

// The host of a replica: the master's host_id, else its endpoint without the
// port. Empty when unknown.
inline std::string ReplicaHostOf(const Replica::Descriptor &r,
                                 const ReplicaHeartbeat &heartbeat) {
    if (!heartbeat.host_id.empty()) {
        return heartbeat.host_id;
    }
    std::string endpoint;
    if (r.is_memory_replica()) {
        endpoint =
            r.get_memory_descriptor().buffer_descriptor.transport_endpoint_;
    } else if (r.is_nof_replica()) {
        endpoint = r.get_nof_descriptor().buffer_descriptor.transport_endpoint_;
    } else if (r.is_local_disk_replica()) {
        endpoint = r.get_local_disk_descriptor().transport_endpoint;
    }
    return ResolveMooncakeHostId(endpoint);
}

// The Backup Read replica of a key read from `primary`, a LOCAL_DISK replica
// (docs/source/design/store/cross-host-replica.md, "Backup Read"): another
// LOCAL_DISK replica on another host whose owner the master sees online.
// Null when there is none, or when `primary` is not a LOCAL_DISK replica.
// `heartbeats` may be empty (an old master): every owner is then online.
inline const Replica::Descriptor *SelectBackupLocalDiskReplica(
    const std::vector<Replica::Descriptor> &replicas,
    const std::vector<ReplicaHeartbeat> &heartbeats,
    const Replica::Descriptor &primary) {
    if (!primary.is_local_disk_replica()) {
        return nullptr;
    }
    const auto heartbeat_of = [&](size_t i) {
        return i < heartbeats.size() ? heartbeats[i] : ReplicaHeartbeat{};
    };
    std::string primary_host;
    for (size_t i = 0; i < replicas.size(); ++i) {
        if (replicas[i].id == primary.id) {
            primary_host = ReplicaHostOf(replicas[i], heartbeat_of(i));
            break;
        }
    }
    if (primary_host.empty()) {
        primary_host = ReplicaHostOf(primary, {});
    }
    for (size_t i = 0; i < replicas.size(); ++i) {
        const auto &replica = replicas[i];
        if (replica.id == primary.id || !replica.is_local_disk_replica() ||
            replica.status != ReplicaStatus::COMPLETE) {
            continue;
        }
        const auto heartbeat = heartbeat_of(i);
        const auto host = ReplicaHostOf(replica, heartbeat);
        if (heartbeat.heartbeat_lost_ms == 0 && !host.empty() &&
            host != primary_host) {
            return &replica;
        }
    }
    return nullptr;
}

// A put the master gave more memory replicas than it asked for: a
// cross-host second replica (docs/source/design/store/cross-host-replica.md,
// "put 部分成功"). Such a put succeeds when one memory replica is written,
// and reports which ones were in its PutEnd. An old master, or one with the
// mode off, never allocates more than requested, so this is also the check
// that the master understands the report.
inline bool IsCrossHostPartialPut(
    const ReplicateConfig &config,
    const std::vector<Replica::Descriptor> &replicas) {
    if (config.nof_replica_num != 0 || config.dfs_replica_num != 0) {
        return false;
    }
    size_t memory_replicas = 0;
    for (const auto &replica : replicas) {
        if (replica.is_memory_replica()) {
            ++memory_replicas;
        } else if (replica.is_nof_replica() || replica.is_dfs_replica()) {
            return false;
        }
    }
    return memory_replicas > config.replica_num;
}

}  // namespace mooncake
