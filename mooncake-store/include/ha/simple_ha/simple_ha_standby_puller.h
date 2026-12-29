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
#include <condition_variable>
#include <cstdint>
#include <functional>
#include <mutex>
#include <optional>
#include <string>
#include <thread>
#include <vector>

#include <ylt/util/tl/expected.hpp>

#include "ha/simple_ha/local_checkpoint.h"
#include "ha/simple_ha/simple_ha_config.h"
#include "ha/simple_ha/simple_ha_sync_gate.h"
#include "ha/simple_ha/simple_ha_wal.h"
#include "ha/simple_ha/simple_ha_wal_applier.h"

namespace mooncake::ha::simple_ha {

struct SimpleHAPullBatch {
    SimpleHAPullStatus status{SimpleHAPullStatus::kOk};
    std::vector<WalEntry> entries;
    WalSeq next_seq{0};
    WalSeq last_seq{0};
    IncarnationId incarnation;
};

/**
 * Standby-side WAL pull loop.
 *
 * Two threads joined by a one-batch slot (design note 12P12D, phase 2): a
 * pull thread asks the supplied transport for the batch after the one it
 * pulled last and hands it over; an apply thread applies each batch whole
 * through ApplyWalBatch, under the sync gate, while the next one is pulled.
 * The pull thread waits for the slot to be free before it pulls, so at most
 * one batch is applied and one waits. A single pull is in flight at a time,
 * and the slot keeps the batches in order.
 *
 * The pull cursor starts at `applied + 1` and moves past each batch handed
 * over. A transport error leaves it untouched, so the next attempt requests
 * the same `from_seq`. Every answer (entries, caught up, or a status that
 * needs a resync) goes through the slot, so the apply thread handles them in
 * the order the leader gave them: `wal_caught_up` is never raised before the
 * batches ahead of it are applied.
 *
 * A session change, a resync and a failed apply start a new cursor
 * generation: the batch waiting in the slot is dropped, a batch of an older
 * generation is skipped, and the pull thread restarts at `applied + 1`. WAL
 * replay is idempotent, so dropping a pulled batch only costs its pull.
 *
 * Session mismatch, gap, invalid cursor and a failed apply are surfaced to
 * `on_resync` so the caller can invalidate the session and re-checkpoint.
 * This class does not perform RPC or writes: the caller owns both.
 */
class SimpleHAStandbyPuller {
   public:
    using PullFn = std::function<tl::expected<SimpleHAPullBatch, std::string>(
        const IncarnationId& session_id, WalSeq from_seq,
        size_t max_entries)>;
    using ResyncFn = std::function<void(
        const IncarnationId& leader_incarnation, SimpleHAPullStatus status)>;

    // Writes to `checkpoint` go through `gate` (an own gate when null).
    SimpleHAStandbyPuller(const SimpleHAConfig& config,
                          LocalCheckpoint& checkpoint, PullFn pull_fn,
                          ResyncFn on_resync, SimpleHASyncGate* gate = nullptr);
    ~SimpleHAStandbyPuller();

    SimpleHAStandbyPuller(const SimpleHAStandbyPuller&) = delete;
    SimpleHAStandbyPuller& operator=(const SimpleHAStandbyPuller&) = delete;

    // Starts the threads. Returns false if they are already running.
    bool Start();
    // Asks the threads to exit without waiting for a pull in flight.
    void RequestStop();
    // RequestStop() and joins the threads.
    void Stop();

    // The session id obtained from BeginCheckpoint. Empty pauses the loop.
    void SetSession(IncarnationId session_id);
    void ClearSession();

    [[nodiscard]] bool running() const { return running_.load(); }

   private:
    // A pull's answer on its way to the apply thread, with the cursor
    // generation it was pulled in.
    struct Pulled {
        uint64_t generation{0};
        SimpleHAPullBatch batch;
    };

    void PullLoop();
    void ApplyLoop();
    // Applies `pulled` under the gate. False once the gate is halted.
    bool Apply(Pulled pulled);
    // Starts a new cursor generation: drops the waiting batch and wakes the
    // pull thread. Caller holds mutex_.
    void NewGenerationLocked();
    void WaitForNextPull();
    // Updates the replication lag gauge after a successful pull.
    void PublishLag(WalSeq leader_last_seq);

    const std::chrono::milliseconds pull_interval_;
    // Entries asked for per pull (simple_ha_pull_max_entries).
    const size_t pull_max_entries_;
    LocalCheckpoint& checkpoint_;
    SimpleHASyncGate own_gate_;
    SimpleHASyncGate* const gate_;
    PullFn pull_fn_;
    ResyncFn on_resync_;

    std::atomic<bool> running_{false};
    // Pull thread only: failed pulls since the last successful one.
    uint64_t consecutive_pull_failures_{0};
    std::mutex mutex_;
    // The pull thread waits on it for an interval, a session, the slot or a
    // new generation; the apply thread for a batch in the slot.
    std::condition_variable pull_cv_;
    std::condition_variable apply_cv_;
    // Guarded by mutex_.
    bool wake_{false};
    IncarnationId session_;
    uint64_t generation_{0};
    std::optional<Pulled> slot_;
    std::thread pull_thread_;
    std::thread apply_thread_;
};

}  // namespace mooncake::ha::simple_ha
