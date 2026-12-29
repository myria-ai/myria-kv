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
#include <string>

#include "ylt/metric/counter.hpp"
#include "ylt/metric/gauge.hpp"

namespace mooncake {

/**
 * The master_ec_* metrics of the EC bucket manager (mem1_ssd_ecN,
 * docs/source/design/store/mooncake-2.0/erasure-coding.md). Exported on
 * /metrics with the master's metrics once a bucket manager started
 * (Enable()), so a master without EC keeps its output as it was.
 *
 * Gauges describe the running bucket manager (0 once it stopped); counters
 * count from the start of the process.
 */
class EcMetrics {
   public:
    static EcMetrics& instance();

    EcMetrics(const EcMetrics&) = delete;
    EcMetrics& operator=(const EcMetrics&) = delete;

    // Makes every metric visible (0 at first) and exports them from then on.
    void Enable();
    [[nodiscard]] bool enabled() const {
        return enabled_.load(std::memory_order_relaxed);
    }
    // Prometheus text of the metrics; empty until Enable().
    std::string Serialize();

    // -- State of the running bucket manager (gauges) ------------------------
    // Stripes by state: live (protecting), encoding (task out), adopting
    // (reported by a parity's client, members still being checked: 4.3).
    ylt::metric::dynamic_gauge_1t stripes;
    // Live stripes by width (their data buckets).
    ylt::metric::dynamic_gauge_1t live_stripes_by_width;
    // Bytes of the data buckets the clients reported: in a live stripe, or
    // not; and the parity bytes of the live stripes.
    ylt::metric::gauge_t protected_bytes;
    ylt::metric::gauge_t unprotected_bytes;
    ylt::metric::gauge_t parity_bytes;
    // Data buckets waiting for a stripe (pending_).
    ylt::metric::gauge_t pending_buckets;
    // Fault domains with a client heard from recently.
    ylt::metric::gauge_t alive_domains;
    // Events, results and parity headers queued for the bucket manager.
    ylt::metric::gauge_t queued_items;
    // 1 while the bucket manager waits for the clients' full reports after
    // its start or a reset (4.3); the duration of the last such wait.
    ylt::metric::gauge_t resyncing;
    ylt::metric::gauge_t resync_duration_ms;
    // Degraded clients (7.1), and the bytes of their buckets still decoded
    // (members of live stripes).
    ylt::metric::gauge_t degraded_clients;
    ylt::metric::gauge_t degraded_bytes;
    // The rebuild queue (7.4): normal, urgent (R3), running.
    ylt::metric::dynamic_gauge_1t rebuild_queue;

    // -- Counters -----------------------------------------------------------
    // Stripes formed, by width.
    ylt::metric::dynamic_counter_1t stripes_formed;
    // Encode tasks: issued, done, failed (the client's error), timed_out.
    ylt::metric::dynamic_counter_1t encode_tasks;
    // delete_parity tasks issued.
    ylt::metric::counter_t delete_parity_tasks;
    // Stripes ended once encoded, by cause (6, R17): member_gone (a data
    // bucket gone, or its client gone; also while P encoded), parity_evicted
    // (the parity bucket gone), parity_gone (the parity's client gone),
    // rebuilt and owner_new_instance (PR 5's).
    ylt::metric::dynamic_counter_1t stripe_invalidated;
    // Stripes of an earlier epoch a parity's client reported (4.3): adopted
    // (every member checked) or rejected (a member gone, of another seal
    // tag, in another stripe, or in a fault domain taken already).
    ylt::metric::dynamic_counter_1t reported_stripes;
    // Members of reported stripes taken as their parity's header says, their
    // owner not reported: down since before this leader (4.3, 15.8).
    ylt::metric::counter_t trusted_members;
    // Data buckets dropped from pending_ after waiting 5 min (3.2, R11).
    ylt::metric::counter_t pending_dropped;
    // Bucket events applied, by type: sealed, gone.
    ylt::metric::dynamic_counter_1t events;
    // Full reports completed (every page taken).
    ylt::metric::counter_t full_reports;
    // EcHeartbeat calls refused because the queue was full (B1).
    ylt::metric::counter_t heartbeat_rejected;
    // Rebuild tasks (7.3, 7.4): issued, ok, failed (the client's error),
    // timed_out, given_up (after kEcRebuildAttempts); the bytes rebuilt.
    ylt::metric::dynamic_counter_1t rebuild_tasks;
    ylt::metric::counter_t rebuilt_bytes;
    // delete_bucket tasks issued (R15).
    ylt::metric::counter_t delete_bucket_tasks;
    // ReplaceLocalDisk's keys by result: replaced, already (on the caller),
    // gone.
    ylt::metric::dynamic_counter_1t replace_keys;
    // Groups a client's eviction kept for a degraded stripe's rebuild (R3).
    ylt::metric::counter_t kept_for_rebuild;

   private:
    EcMetrics();

    std::atomic<bool> enabled_{false};
};

}  // namespace mooncake
