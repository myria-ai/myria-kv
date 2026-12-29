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

#include <atomic>
#include <chrono>
#include <cstdint>
#include <string>
#include <vector>

#include "ylt/metric/counter.hpp"
#include "ylt/metric/gauge.hpp"

namespace mooncake::ha::simple_ha {

/**
 * Simple HA metrics (design note M6), exported on /metrics together with the
 * HA metrics of HAMetricManager. Nothing is exported until a Simple HA node
 * starts (Enable()), so a master without Simple HA keeps its output.
 *
 * Gauges describe this node's current state and are published by the role
 * controller loop; counters are incremented where the event happens.
 */
class SimpleHAMetrics {
   public:
    static SimpleHAMetrics& instance();

    SimpleHAMetrics(const SimpleHAMetrics&) = delete;
    SimpleHAMetrics& operator=(const SimpleHAMetrics&) = delete;

    // Makes every metric visible (initially 0) and starts exporting them.
    void Enable();
    [[nodiscard]] bool enabled() const {
        return enabled_.load(std::memory_order_relaxed);
    }
    // Prometheus text of all Simple HA metrics; empty until Enable().
    std::string Serialize();

    // -- This node's state (gauges) ------------------------------------------
    // 0 = standby, 1 = candidate, 2 = leader.
    ylt::metric::gauge_t role;
    ylt::metric::gauge_t ready;
    // Time left until the local serve deadline D; 0 when not serving.
    ylt::metric::gauge_t serve_remaining_ms;
    ylt::metric::gauge_t degraded;
    ylt::metric::gauge_t merge_complete;
    ylt::metric::gauge_t wal_caught_up;
    ylt::metric::gauge_t applied_seq;
    // Standby: the leader's last sequence minus applied_seq at the last pull.
    ylt::metric::gauge_t replication_lag_entries;
    // Leader: its WAL ring window, and the peer's applied sequence as of its
    // last WAL pull. 0 when not leading.
    ylt::metric::gauge_t wal_first_seq;
    ylt::metric::gauge_t wal_last_seq;
    ylt::metric::gauge_t wal_bytes;
    ylt::metric::gauge_t peer_applied_seq;
    // Standby: progress of the current (or last) checkpoint merge.
    ylt::metric::gauge_t checkpoint_shards_total;
    ylt::metric::gauge_t checkpoint_shards_merged;
    // Standby: shards being pulled now, and how long the pull bandwidth debt
    // still holds the next shard back (0 = a shard can be handed out).
    ylt::metric::gauge_t checkpoint_inflight_shards;
    ylt::metric::gauge_t checkpoint_debt_ms;
    // Standby: duration and bytes of the last completed checkpoint sync.
    ylt::metric::gauge_t checkpoint_last_duration_ms;
    ylt::metric::gauge_t checkpoint_last_bytes;
    // Leader: checkpoint shard requests waiting for a serialize thread.
    ylt::metric::gauge_t checkpoint_serve_queue_depth;
    // 1 while a promotion has waited longer than 30s for a peer whose
    // presence key exists but whose probe RPC fails.
    ylt::metric::gauge_t peer_probe_stuck;

    // -- Role changes (counters) ---------------------------------------------
    ylt::metric::counter_t promotions_total;
    ylt::metric::counter_t degraded_promotions_total;
    ylt::metric::counter_t mixed_state_promotions_total;
    ylt::metric::counter_t fail_open_promotions_total;
    ylt::metric::counter_t empty_start_promotions_total;
    ylt::metric::counter_t resigns_total;
    ylt::metric::counter_t serving_stops_total;

    // -- Standby sync (counters) ---------------------------------------------
    ylt::metric::counter_t checkpoint_syncs_total;
    ylt::metric::counter_t checkpoint_sync_failures_total;
    // Full resyncs requested by the WAL pull (gap, session mismatch, invalid
    // sequence, corrupt or unappliable batch).
    ylt::metric::counter_t resyncs_total;
    ylt::metric::counter_t session_invalidations_total;
    // Leader: active checkpoint sessions replaced by a new BeginCheckpoint
    // before they expired (the standby restarted or began a new sync).
    ylt::metric::counter_t checkpoint_sessions_replaced_total;
    // Leader: caught-up PullWal requests parked for new WAL entries, and how
    // they were answered (an append, or the wait passed).
    ylt::metric::counter_t pull_waits_total;
    ylt::metric::counter_t pull_waits_woken_total;
    ylt::metric::counter_t pull_waits_expired_total;
    // The ring overwrote entries the standby still needed: a pull gap, or
    // base + 1 overwritten during a checkpoint.
    ylt::metric::counter_t ring_overruns_total;
    // Standby: checkpoint bytes and objects pulled.
    ylt::metric::counter_t checkpoint_bytes_total;
    ylt::metric::counter_t checkpoint_objects_total;
    // Standby: checkpoint syncs stopped early because base + 1 was
    // overwritten while the shards were still being pulled.
    ylt::metric::counter_t checkpoint_early_aborts_total;
    // Standby: checkpoint syncs started with an estimated duration above 80%
    // of the time the leader's WAL ring covers.
    ylt::metric::counter_t checkpoint_ring_risk_total;
    // Standby: WAL entries replayed into the local checkpoint.
    ylt::metric::counter_t wal_replay_entries_total;
    // WAL pulls that failed in transport (peer unreachable, timeout).
    ylt::metric::counter_t pull_errors_total;
    ylt::metric::counter_t residual_cleanup_objects_total;
    ylt::metric::counter_t residual_cleanup_segments_total;

    // -- Promotion restore (counters) ----------------------------------------
    ylt::metric::counter_t restore_dropped_objects_total;
    ylt::metric::counter_t restore_dropped_replicas_total;
    ylt::metric::counter_t restore_dropped_segments_total;

    // -- Stage times (counters, microseconds) --------------------------------
    // Busy time of each stage, summed over its threads, to tell which stage
    // bounds a sync, a replay or a sweep and to scale it to another host
    // (design note 12P12D): the rate of a counter is the stage's cores in
    // use; over the matching objects or entries it is the cost of one.
    //
    // Standby checkpoint sync: waiting for CheckpointChunk answers, decoding
    // the shards, and merging them (MergeShard), on the sync workers.
    ylt::metric::counter_t checkpoint_fetch_us_total;
    ylt::metric::counter_t checkpoint_decode_us_total;
    ylt::metric::counter_t checkpoint_merge_us_total;
    // Standby: the serial end of a sync, from the last shard merged to the
    // merge completed (cross-shard work, residual cleanup, fold).
    ylt::metric::gauge_t checkpoint_last_finish_ms;
    // Leader: serializing checkpoint shards, on the serialize threads.
    ylt::metric::counter_t checkpoint_serialize_us_total;
    ylt::metric::counter_t checkpoint_serialized_objects_total;
    // Standby WAL replay: the pull thread waiting for PullWal answers
    // (decoding included, as the peer client decodes them), the apply thread
    // applying batches under the sync gate, and the batches applied.
    ylt::metric::counter_t wal_pull_us_total;
    ylt::metric::counter_t wal_apply_us_total;
    ylt::metric::counter_t wal_replay_batches_total;
    // Standby: WAL batches whose apply threw; each is pulled and applied
    // again from the last applied entry.
    ylt::metric::counter_t wal_apply_failures_total;
    // Standby: UNMOUNT entries replayed and their replica sweep, which scans
    // every object.
    ylt::metric::counter_t unmount_sweeps_total;
    ylt::metric::counter_t unmount_sweep_us_total;
    // Leader: replica sweeps of a segment unmount or a client expiry, which
    // scan every shard, and the objects they scanned. One sweep counts one
    // full pass across all shards (concurrent incremental unmount cleanups
    // share a pass; holder-promotion-only passes do not sweep replicas).
    ylt::metric::counter_t leader_sweeps_total;
    ylt::metric::counter_t leader_sweep_us_total;
    ylt::metric::counter_t leader_sweep_objects_total;
    // Duration of the last promotion restore (MoveIntoServing), and of its
    // steps: settling the waiting placements, mounting the segments, moving
    // the shards in, and rebuilding the tenant quotas.
    ylt::metric::gauge_t promotion_last_restore_ms;
    ylt::metric::gauge_t promotion_last_resolve_ms;
    ylt::metric::gauge_t promotion_last_mount_ms;
    ylt::metric::gauge_t promotion_last_move_ms;
    ylt::metric::gauge_t promotion_last_quota_ms;

   private:
    SimpleHAMetrics();
    std::vector<ylt::metric::counter_t*> All();

    std::atomic<bool> enabled_{false};
};

// One line naming this host's CPU, its cores and the allocator, logged when a
// node starts: with the stage-time counters it scales a measurement from one
// host to another (design note 12P12D).
std::string DescribeHostForScaling();

// Measures one run of a stage, for the stage-time counters above.
class StageTimer {
   public:
    StageTimer() : start_(std::chrono::steady_clock::now()) {}

    [[nodiscard]] int64_t ElapsedUs() const {
        return std::chrono::duration_cast<std::chrono::microseconds>(
                   std::chrono::steady_clock::now() - start_)
            .count();
    }
    [[nodiscard]] int64_t ElapsedMs() const { return ElapsedUs() / 1000; }

    // Adds the time since the start (or the last Restart()) to `counter`,
    // in microseconds, and restarts.
    void AddTo(ylt::metric::counter_t& counter) {
        counter.inc(ElapsedUs());
        Restart();
    }
    void Restart() { start_ = std::chrono::steady_clock::now(); }

   private:
    std::chrono::steady_clock::time_point start_;
};

}  // namespace mooncake::ha::simple_ha
