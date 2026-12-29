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
#include <mutex>
#include <optional>
#include <string>

#include "ha/simple_ha/simple_ha_types.h"

namespace mooncake::ha::simple_ha {

/**
 * Immutable view of the Simple HA runtime state.
 *
 * `ready` is the effective serve flag: it is true only for a leader whose
 * serve deadline has not passed. `serve_until` is the deadline derived from
 * the last successful lease renewal (last_successful_renew + D).
 */
struct SimpleHAStateSnapshot {
    Role role{Role::kStandby};
    bool ready{false};
    bool merge_complete{true};
    bool degraded{false};
    std::chrono::steady_clock::time_point serve_until{};
    std::string incarnation;
};

/**
 * Thread-safe role and readiness state for one Simple HA node.
 *
 * Lock ordering: `mutex_` is a leaf lock. Never call into the checkpoint
 * container, the master metadata locks, or RPC while holding it. State
 * transitions are logged so the promotion / resignation sequence can be
 * reconstructed from logs.
 *
 * A fresh node starts as standby with an empty, complete local checkpoint
 * (merge_complete = true). A node that restored a partial checkpoint must
 * construct the machine with merge_complete = false.
 */
class SimpleHAStateMachine {
   public:
    using Clock = std::chrono::steady_clock;
    using TimePoint = Clock::time_point;

    explicit SimpleHAStateMachine(bool initial_merge_complete = true);

    SimpleHAStateMachine(const SimpleHAStateMachine&) = delete;
    SimpleHAStateMachine& operator=(const SimpleHAStateMachine&) = delete;

    [[nodiscard]] SimpleHAStateSnapshot Snapshot(TimePoint now) const;

    [[nodiscard]] Role role() const;
    [[nodiscard]] bool IsLeader() const;
    [[nodiscard]] bool IsCandidate() const;
    [[nodiscard]] bool merge_complete() const;
    [[nodiscard]] bool degraded() const;
    [[nodiscard]] std::string incarnation() const;

    /**
     * True only when this node is leader, ready, and before serve_until.
     * Write-path gating must use this instead of relying on lease-loss
     * callbacks.
     */
    [[nodiscard]] bool CanServe(TimePoint now) const;

    /**
     * Clear `ready` once the serve deadline has passed. Returns true when the
     * transition happened. The pull / keepalive loop should call this
     * periodically; the write gate is still safe without it because CanServe
     * re-checks the deadline.
     */
    bool Tick(TimePoint now);

    // standby -> candidate. Returns false from any other role.
    bool BeginCandidate();

    /**
     * candidate -> leader. The caller must already hold the leader key and
     * have created the new WAL incarnation. `ready` stays false until the
     * promotion checks complete and SetReady(true) is called.
     */
    bool BecomeLeader(std::string incarnation, TimePoint serve_until);

    /**
     * Update the serve deadline after a successful lease renewal. Only valid
     * for a leader. A renewal does not make a resigned node ready again.
     */
    bool Renew(TimePoint serve_until);

    /**
     * leader/candidate -> standby. Clears ready, degraded, and the serving
     * incarnation. The local checkpoint (including merge_complete) is
     * intentionally left untouched; it is merged on the next sync (03 in the
     * design note).
     */
    void Resign();

    // ready may only be set for a leader. Setting false is always allowed.
    bool SetReady(bool ready);

    void SetMergeComplete(bool complete);
    void SetDegraded(bool degraded);

   private:
    [[nodiscard]] bool CanServeLocked(TimePoint now) const;

    mutable std::mutex mutex_;
    Role role_{Role::kStandby};
    bool ready_{false};
    bool merge_complete_{true};
    bool degraded_{false};
    TimePoint serve_until_{};
    std::string incarnation_;
};

}  // namespace mooncake::ha::simple_ha
