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
#include <cstddef>
#include <functional>
#include <memory>
#include <mutex>
#include <string>
#include <vector>

#include "ha/simple_ha/wal_ring.h"

namespace mooncake::ha::simple_ha {

enum class SimpleHAPullStatus : uint8_t {
    kOk = 0,
    kCaughtUp = 1,
    kGap = 2,
    kInvalidSequence = 3,
    kCorruptSlot = 4,
    // The request carries an incarnation that is not this WAL instance.
    kSessionMismatch = 5,
};

inline const char* SimpleHAPullStatusToString(SimpleHAPullStatus status) {
    switch (status) {
        case SimpleHAPullStatus::kOk:
            return "ok";
        case SimpleHAPullStatus::kCaughtUp:
            return "caught_up";
        case SimpleHAPullStatus::kGap:
            return "gap";
        case SimpleHAPullStatus::kInvalidSequence:
            return "invalid_sequence";
        case SimpleHAPullStatus::kCorruptSlot:
            return "corrupt_slot";
        case SimpleHAPullStatus::kSessionMismatch:
            return "session_mismatch";
    }
    return "unknown";
}

struct SimpleHAPullResult {
    SimpleHAPullStatus status{SimpleHAPullStatus::kOk};
    std::vector<std::shared_ptr<const WalEntry>> entries;
    WalSeq next_seq{0};
    WalSeq last_seq{0};
    // The leader's current incarnation, returned on every pull so the
    // standby can refresh a stale session id without a separate RPC.
    IncarnationId incarnation;
};

struct SimpleHAPullEncodedResult {
    SimpleHAPullStatus status{SimpleHAPullStatus::kOk};
    std::vector<std::vector<uint8_t>> entries;
    WalSeq next_seq{0};
    WalSeq last_seq{0};
    IncarnationId incarnation;
};

/**
 * The leader-side WAL of one Simple HA WAL instance.
 *
 * `incarnation` is the session id returned by BeginCheckpoint (M3). Every
 * append allocates the sequence under the ring lock, so an object mutation
 * and its WAL append can be performed in one critical section. Pulls validate
 * the session id against this instance and return immutable entries; callers
 * may serialize outside the ring lock.
 */
class SimpleHAWal {
   public:
    SimpleHAWal(IncarnationId incarnation, size_t capacity,
                size_t max_bytes = 0);

    SimpleHAWal(const SimpleHAWal&) = delete;
    SimpleHAWal& operator=(const SimpleHAWal&) = delete;

    WalSeq AppendSet(ObjectRecord record);
    WalSeq AppendDel(const TenantId& tenant_id, std::string key);
    WalSeq AppendMount(SegmentRecord record);
    WalSeq AppendUnmount(const UUID& segment_id);
    WalSeq AppendUpdate(SegmentRecord record);

    // `session_id` must equal incarnation(); a mismatch is reported before
    // touching the ring so the standby re-Begins the checkpoint.
    SimpleHAPullResult PullWal(const IncarnationId& session_id,
                               WalSeq from_seq, size_t max_entries);
    // Like PullWal, but encodes directly from the ring's compact chunk
    // representation into wire-format byte vectors outside the ring lock.
    SimpleHAPullEncodedResult PullWalEncoded(const IncarnationId& session_id,
                                             WalSeq from_seq,
                                             size_t max_entries);

    // Atomically snapshots the identity and last sequence of this WAL
    // instance. BeginCheckpoint uses it to take base_seq under the ring lock.
    struct CheckpointBase {
        IncarnationId incarnation;
        WalSeq last_seq{0};
    };
    [[nodiscard]] CheckpointBase SnapshotForCheckpoint() const;

    [[nodiscard]] IncarnationId incarnation() const;
    [[nodiscard]] WalSeq first_seq() const;
    [[nodiscard]] WalSeq last_seq() const;
    [[nodiscard]] WalSeq next_seq() const;
    [[nodiscard]] size_t size() const;
    [[nodiscard]] size_t capacity() const;
    [[nodiscard]] size_t max_bytes() const;
    [[nodiscard]] size_t bytes_used() const;
    [[nodiscard]] uint64_t overwritten_entries() const;

    // Records a real standby WAL pull (excluding BaseStillAvailable probes)
    // for this leader incarnation. Once a standby reaches kCaughtUp — or
    // confirms advancing past an earlier pull that reached the WAL tail under
    // continuous writes — peer_caught_up() becomes true for this incarnation.
    void NotePeerPull(SimpleHAPullStatus status, WalSeq from_seq,
                      WalSeq next_seq, WalSeq last_seq) {
        if (peer_caught_up_.load(std::memory_order_relaxed)) {
            return;
        }
        if (status == SimpleHAPullStatus::kCaughtUp) {
            peer_caught_up_.store(true, std::memory_order_release);
            return;
        }
        if (status != SimpleHAPullStatus::kOk) {
            return;
        }
        const WalSeq prev_tail =
            peer_tail_seq_.load(std::memory_order_acquire);
        if (prev_tail != 0 && from_seq > prev_tail && next_seq > last_seq) {
            peer_caught_up_.store(true, std::memory_order_release);
            return;
        }
        if (next_seq > last_seq && last_seq != 0) {
            WalSeq expected = 0;
            peer_tail_seq_.compare_exchange_strong(expected, last_seq,
                                                   std::memory_order_acq_rel);
        }
    }
    [[nodiscard]] bool peer_caught_up() const {
        return peer_caught_up_.load(std::memory_order_acquire);
    }

    // -- PullWal long polling (design note 03, WAL pull) ---------------------
    // A pull that finds the standby caught up parks here until the next
    // append, its deadline or Close(), then runs its callback once. The
    // callback answers the RPC; it gets kAppended, kExpired or kClosed and
    // redoes the pull itself.
    enum class WakeReason : uint8_t { kAppended, kExpired, kClosed };
    using WakeFn = std::function<void(WakeReason)>;
    // Parks `wake` when the WAL is open, the queue has room and nothing was
    // appended after `caught_up_last`; returns false otherwise, and the
    // caller answers at once. The check after registering closes the window
    // where an append between the caller's pull and the registration would
    // be missed.
    bool AddPullWaiter(WalSeq caught_up_last,
                       std::chrono::steady_clock::time_point deadline,
                       WakeFn wake);
    // Wakes the waiters whose deadline passed. The leader tick calls it.
    void ExpirePullWaiters(std::chrono::steady_clock::time_point now);
    // Wakes every waiter and refuses new ones: the WAL stops serving.
    void ClosePullWaiters();
    [[nodiscard]] size_t pull_waiter_count() const;

    // At most this many parked pulls; normally there is one standby.
    static constexpr size_t kMaxPullWaiters = 4;

   private:
    struct PullWaiter {
        uint64_t id;
        std::chrono::steady_clock::time_point deadline;
        WakeFn wake;
    };
    // Called after every append, outside the ring lock.
    void WakePullWaiters();
    // Runs the callbacks of `waiters` outside the waiter lock.
    static void RunWaiters(std::vector<PullWaiter> waiters, WakeReason reason);

    const IncarnationId incarnation_;
    WalRing ring_;

    // Read on every append so the write path pays one atomic load while no
    // pull is parked.
    std::atomic<bool> has_pull_waiters_{false};
    std::atomic<bool> peer_caught_up_{false};
    std::atomic<WalSeq> peer_tail_seq_{0};
    mutable std::mutex pull_waiters_mutex_;
    std::vector<PullWaiter> pull_waiters_;
    bool pull_waiters_closed_{false};
    uint64_t next_pull_waiter_id_{0};
};

}  // namespace mooncake::ha::simple_ha
