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

#include "ha/simple_ha/simple_ha_metrics.h"

#include <dlfcn.h>
#include <sched.h>
#include <sys/utsname.h>
#include <unistd.h>

#include <algorithm>
#include <cstdlib>
#include <fstream>
#include <sstream>
#include <vector>

namespace mooncake::ha::simple_ha {

SimpleHAMetrics& SimpleHAMetrics::instance() {
    static SimpleHAMetrics metrics;
    return metrics;
}

SimpleHAMetrics::SimpleHAMetrics()
    : role("simple_ha_role",
           "Simple HA role of this node (0=standby, 1=candidate, 2=leader)"),
      ready("simple_ha_ready", "1 while this node serves (leader and ready)"),
      serve_remaining_ms(
          "simple_ha_serve_remaining_ms",
          "Milliseconds left until the local serve deadline; 0 when not "
          "serving"),
      degraded("simple_ha_degraded",
               "1 while this leader serves degraded (fail-open, incomplete "
               "merge or mixed state) before a peer standby catches up"),
      merge_complete("simple_ha_merge_complete",
                     "1 when the local checkpoint holds a complete merge"),
      wal_caught_up("simple_ha_wal_caught_up",
                    "1 when the last WAL pull reached the leader's last "
                    "sequence, or the records are this node's own WAL"),
      applied_seq("simple_ha_applied_seq",
                  "WAL sequence applied to the local checkpoint"),
      replication_lag_entries(
          "simple_ha_replication_lag_entries",
          "Standby: WAL entries the leader had beyond applied_seq at the "
          "last pull"),
      wal_first_seq("simple_ha_wal_first_seq",
                    "Leader: first WAL sequence still in the ring"),
      wal_last_seq("simple_ha_wal_last_seq",
                   "Leader: last WAL sequence appended"),
      wal_bytes("simple_ha_wal_bytes",
                "Leader: bytes held by the in-memory WAL ring; 0 when not "
                "leading"),
      peer_applied_seq(
          "simple_ha_peer_applied_seq",
          "Leader: WAL sequence before the peer's last pull; up to one pull "
          "batch ahead of what the peer has applied (it pulls while it "
          "applies). The standby's simple_ha_replication_lag_entries counts "
          "from what it applied"),
      checkpoint_shards_total(
          "simple_ha_checkpoint_shards_total",
          "Standby: shards of the current or last checkpoint sync"),
      checkpoint_shards_merged(
          "simple_ha_checkpoint_shards_merged",
          "Standby: shards merged in the current or last checkpoint sync"),
      checkpoint_inflight_shards("simple_ha_checkpoint_inflight_shards",
                                 "Standby: checkpoint shards being pulled now"),
      checkpoint_debt_ms(
          "simple_ha_checkpoint_debt_ms",
          "Standby: milliseconds until the checkpoint pull bandwidth debt is "
          "repaid (0 = a shard can be handed out)"),
      checkpoint_last_duration_ms(
          "simple_ha_checkpoint_last_duration_ms",
          "Standby: duration of the last completed checkpoint sync"),
      checkpoint_last_bytes(
          "simple_ha_checkpoint_last_bytes",
          "Standby: bytes pulled by the last completed checkpoint sync"),
      checkpoint_serve_queue_depth(
          "simple_ha_checkpoint_serve_queue_depth",
          "Leader: checkpoint shard requests waiting for a serialize thread"),
      peer_probe_stuck(
          "simple_ha_peer_probe_stuck",
          "1 while a promotion waits more than 30s for a peer whose presence "
          "key exists but whose probe RPC fails"),
      promotions_total("simple_ha_promotions_total",
                       "Times this node started serving"),
      degraded_promotions_total("simple_ha_degraded_promotions_total",
                                "Promotions that started serving degraded"),
      mixed_state_promotions_total(
          "simple_ha_mixed_state_promotions_total",
          "Promotions from a complete merge whose WAL had not caught up"),
      fail_open_promotions_total(
          "simple_ha_fail_open_promotions_total",
          "Promotions that served without a successful peer probe"),
      empty_start_promotions_total(
          "simple_ha_empty_start_promotions_total",
          "Promotions that served with an empty local checkpoint"),
      resigns_total("simple_ha_resigns_total",
                    "Times this node resigned to the peer after a campaign"),
      serving_stops_total("simple_ha_serving_stops_total",
                          "Times this node stopped serving"),
      checkpoint_syncs_total("simple_ha_checkpoint_syncs_total",
                             "Completed checkpoint syncs from the leader"),
      checkpoint_sync_failures_total(
          "simple_ha_checkpoint_sync_failures_total",
          "Failed checkpoint sync attempts (retried with backoff)"),
      resyncs_total("simple_ha_resyncs_total",
                    "Full resyncs requested by the WAL pull"),
      session_invalidations_total(
          "simple_ha_session_invalidations_total",
          "Sync sessions the leader no longer accepted"),
      checkpoint_sessions_replaced_total(
          "simple_ha_checkpoint_sessions_replaced_total",
          "Leader: checkpoint sessions replaced by a new BeginCheckpoint "
          "before they expired"),
      pull_waits_total("simple_ha_pull_waits_total",
                       "Leader: caught-up PullWal requests parked for new "
                       "WAL entries"),
      pull_waits_woken_total(
          "simple_ha_pull_waits_woken_total",
          "Leader: parked PullWal requests answered after an append"),
      pull_waits_expired_total(
          "simple_ha_pull_waits_expired_total",
          "Leader: parked PullWal requests answered caught up after the "
          "wait"),
      ring_overruns_total(
          "simple_ha_ring_overruns_total",
          "Times the leader's WAL ring overwrote entries the standby still "
          "needed"),
      checkpoint_bytes_total("simple_ha_checkpoint_bytes_total",
                             "Standby: checkpoint bytes pulled"),
      checkpoint_objects_total("simple_ha_checkpoint_objects_total",
                               "Standby: checkpoint objects pulled"),
      checkpoint_early_aborts_total(
          "simple_ha_checkpoint_early_aborts_total",
          "Standby: checkpoint syncs stopped early because base + 1 was "
          "overwritten during the pull"),
      checkpoint_ring_risk_total(
          "simple_ha_checkpoint_ring_risk_total",
          "Standby: checkpoint syncs started with an estimated duration above "
          "80% of the time the leader's WAL ring covers"),
      wal_replay_entries_total(
          "simple_ha_wal_replay_entries_total",
          "Standby: WAL entries replayed into the local checkpoint"),
      pull_errors_total("simple_ha_pull_errors_total",
                        "WAL pulls that failed in transport"),
      residual_cleanup_objects_total(
          "simple_ha_residual_cleanup_objects_total",
          "Local-only objects removed after a complete merge"),
      residual_cleanup_segments_total(
          "simple_ha_residual_cleanup_segments_total",
          "Local-only segments removed after a complete merge"),
      restore_dropped_objects_total(
          "simple_ha_restore_dropped_objects_total",
          "Objects a promotion restore could not serve"),
      restore_dropped_replicas_total(
          "simple_ha_restore_dropped_replicas_total",
          "Replicas a promotion restore dropped (NoF, DFS, unrestorable)"),
      restore_dropped_segments_total(
          "simple_ha_restore_dropped_segments_total",
          "Segments a promotion restore dropped (NoF, CXL, unrestorable)"),
      checkpoint_fetch_us_total(
          "simple_ha_checkpoint_fetch_us_total",
          "Standby: microseconds the sync workers waited for checkpoint "
          "chunk answers"),
      checkpoint_decode_us_total(
          "simple_ha_checkpoint_decode_us_total",
          "Standby: microseconds the sync workers spent decoding shards"),
      checkpoint_merge_us_total(
          "simple_ha_checkpoint_merge_us_total",
          "Standby: microseconds the sync workers spent merging shards"),
      checkpoint_last_finish_ms(
          "simple_ha_checkpoint_last_finish_ms",
          "Standby: serial end of the last sync, from the last shard merged "
          "to the merge completed"),
      checkpoint_serialize_us_total(
          "simple_ha_checkpoint_serialize_us_total",
          "Leader: microseconds spent serializing checkpoint shards"),
      checkpoint_serialized_objects_total(
          "simple_ha_checkpoint_serialized_objects_total",
          "Leader: objects serialized into checkpoint shards"),
      wal_pull_us_total(
          "simple_ha_wal_pull_us_total",
          "Standby: microseconds the pull thread waited for PullWal answers, "
          "decoding included"),
      wal_apply_us_total("simple_ha_wal_apply_us_total",
                         "Standby: microseconds spent applying WAL batches"),
      wal_replay_batches_total("simple_ha_wal_replay_batches_total",
                               "Standby: WAL batches applied"),
      wal_apply_failures_total(
          "simple_ha_wal_apply_failures_total",
          "Standby: WAL batches whose apply threw, pulled and applied again"),
      unmount_sweeps_total("simple_ha_unmount_sweeps_total",
                           "Standby: UNMOUNT entries replayed"),
      unmount_sweep_us_total(
          "simple_ha_unmount_sweep_us_total",
          "Standby: microseconds spent replaying UNMOUNT entries"),
      leader_sweeps_total(
          "simple_ha_leader_sweeps_total",
          "Leader: full-shard replica sweeps of a segment unmount or a client "
          "expiry"),
      leader_sweep_us_total("simple_ha_leader_sweep_us_total",
                            "Leader: microseconds spent in replica sweeps"),
      leader_sweep_objects_total("simple_ha_leader_sweep_objects_total",
                                 "Leader: objects scanned by replica sweeps"),
      promotion_last_restore_ms("simple_ha_promotion_last_restore_ms",
                                "Duration of the last promotion restore"),
      promotion_last_resolve_ms(
          "simple_ha_promotion_last_resolve_ms",
          "Last promotion restore: settling the waiting placements"),
      promotion_last_mount_ms("simple_ha_promotion_last_mount_ms",
                              "Last promotion restore: mounting the segments"),
      promotion_last_move_ms(
          "simple_ha_promotion_last_move_ms",
          "Last promotion restore: moving the shards into the serving state"),
      promotion_last_quota_ms(
          "simple_ha_promotion_last_quota_ms",
          "Last promotion restore: rebuilding the tenant quotas") {}

std::vector<ylt::metric::counter_t*> SimpleHAMetrics::All() {
    // gauge_t derives from counter_t.
    return {&role,
            &ready,
            &serve_remaining_ms,
            &degraded,
            &merge_complete,
            &wal_caught_up,
            &applied_seq,
            &replication_lag_entries,
            &wal_first_seq,
            &wal_last_seq,
            &wal_bytes,
            &peer_applied_seq,
            &checkpoint_shards_total,
            &checkpoint_shards_merged,
            &checkpoint_inflight_shards,
            &checkpoint_debt_ms,
            &checkpoint_last_duration_ms,
            &checkpoint_last_bytes,
            &checkpoint_serve_queue_depth,
            &peer_probe_stuck,
            &promotions_total,
            &degraded_promotions_total,
            &mixed_state_promotions_total,
            &fail_open_promotions_total,
            &empty_start_promotions_total,
            &resigns_total,
            &serving_stops_total,
            &checkpoint_syncs_total,
            &checkpoint_sync_failures_total,
            &resyncs_total,
            &session_invalidations_total,
            &checkpoint_sessions_replaced_total,
            &pull_waits_total,
            &pull_waits_woken_total,
            &pull_waits_expired_total,
            &ring_overruns_total,
            &checkpoint_bytes_total,
            &checkpoint_objects_total,
            &checkpoint_early_aborts_total,
            &checkpoint_ring_risk_total,
            &wal_replay_entries_total,
            &pull_errors_total,
            &residual_cleanup_objects_total,
            &residual_cleanup_segments_total,
            &restore_dropped_objects_total,
            &restore_dropped_replicas_total,
            &restore_dropped_segments_total,
            &checkpoint_fetch_us_total,
            &checkpoint_decode_us_total,
            &checkpoint_merge_us_total,
            &checkpoint_last_finish_ms,
            &checkpoint_serialize_us_total,
            &checkpoint_serialized_objects_total,
            &wal_pull_us_total,
            &wal_apply_us_total,
            &wal_replay_batches_total,
            &wal_apply_failures_total,
            &unmount_sweeps_total,
            &unmount_sweep_us_total,
            &leader_sweeps_total,
            &leader_sweep_us_total,
            &leader_sweep_objects_total,
            &promotion_last_restore_ms,
            &promotion_last_resolve_ms,
            &promotion_last_mount_ms,
            &promotion_last_move_ms,
            &promotion_last_quota_ms};
}

std::string DescribeHostForScaling() {
    std::string model = "unknown";
    std::string alt_model;
    std::string cpu_implementer;
    std::string cpu_part;
    int64_t mhz = 0;
    std::ifstream cpuinfo("/proc/cpuinfo");
    for (std::string line; std::getline(cpuinfo, line);) {
        const auto colon = line.find(':');
        if (colon == std::string::npos) {
            continue;
        }
        const auto key_end = line.find_last_not_of(" \t", colon - 1);
        const std::string key =
            key_end == std::string::npos ? "" : line.substr(0, key_end + 1);
        const auto value_begin = line.find_first_not_of(" \t", colon + 1);
        const std::string value =
            value_begin == std::string::npos ? "" : line.substr(value_begin);
        if (key == "model name" && model == "unknown") {
            model = value;
        } else if ((key == "Model" || key == "Hardware") && alt_model.empty()) {
            alt_model = value;
        } else if (key == "CPU implementer" && cpu_implementer.empty()) {
            cpu_implementer = value;
        } else if (key == "CPU part" && cpu_part.empty()) {
            cpu_part = value;
        } else if (key == "cpu MHz" && mhz == 0) {
            mhz = static_cast<int64_t>(std::strtod(value.c_str(), nullptr));
        }
    }
    if (model == "unknown") {
        if (!alt_model.empty()) {
            model = alt_model;
        } else {
            struct utsname uts{};
            const std::string arch =
                uname(&uts) == 0 && uts.machine[0] != '\0' ? uts.machine : "";
            if (!cpu_implementer.empty() && !cpu_part.empty()) {
                model = (arch.empty() ? "arm" : arch) + " (" + cpu_implementer +
                        ":" + cpu_part + ")";
            } else if (!arch.empty()) {
                model = arch;
            }
        }
    }
    // The CPUs this process may run on, and a container's CPU limit (cgroup
    // v2), which caps how many of them it gets.
    cpu_set_t affinity;
    CPU_ZERO(&affinity);
    const int usable = sched_getaffinity(0, sizeof(affinity), &affinity) == 0
                           ? CPU_COUNT(&affinity)
                           : -1;
    std::string quota = "max";
    std::ifstream cpu_max("/sys/fs/cgroup/cpu.max");
    if (std::string limit, period;
        cpu_max >> limit >> period && limit != "max") {
        const double cores =
            std::strtod(limit.c_str(), nullptr) /
            std::max(1.0, std::strtod(period.c_str(), nullptr));
        std::ostringstream cores_text;
        cores_text << cores;
        quota = cores_text.str();
    }
    // jemalloc exports mallctl whether it is linked or preloaded.
    const bool jemalloc = dlsym(RTLD_DEFAULT, "mallctl") != nullptr;
    std::ostringstream out;
    out << "cpu=\"" << model << "\", mhz=" << mhz
        << ", online_cpus=" << sysconf(_SC_NPROCESSORS_ONLN)
        << ", usable_cpus=" << usable << ", cgroup_cpu_quota=" << quota
        << ", allocator=" << (jemalloc ? "jemalloc" : "glibc");
    return out.str();
}

void SimpleHAMetrics::Enable() {
    // A metric still at 0 is not exported until it changed; touch all of them
    // so every series exists from the first scrape.
    for (auto* metric : All()) {
        metric->inc(0);
    }
    enabled_.store(true, std::memory_order_relaxed);
}

std::string SimpleHAMetrics::Serialize() {
    std::string text;
    if (!enabled()) {
        return text;
    }
    for (auto* metric : All()) {
        metric->serialize(text);
    }
    return text;
}

}  // namespace mooncake::ha::simple_ha
