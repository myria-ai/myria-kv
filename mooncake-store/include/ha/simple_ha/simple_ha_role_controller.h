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
#include <functional>
#include <memory>
#include <mutex>
#include <optional>
#include <string>
#include <thread>

#include <ylt/util/tl/expected.hpp>

#include "ha/simple_ha/local_checkpoint.h"
#include "ha/simple_ha/simple_ha_config.h"
#include "ha/simple_ha/simple_ha_election.h"
#include "ha/simple_ha/simple_ha_promotion.h"
#include "ha/simple_ha/simple_ha_state_machine.h"

namespace mooncake::ha::simple_ha {

/**
 * M4 role controller.
 *
 * - standby: does not campaign while another leader key exists, nor before
 *   its own presence key has existed for one presence TTL (after an etcd
 *   outage the peer's key is registered again meanwhile, so the campaign
 *   finds and probes the peer);
 * - campaign success: probes the peer found through its presence key (twice,
 *   configurable timeout; no probe without the key), applies the promotion
 *   decision table and either starts serving or releases the leader key and
 *   follows the peer;
 * - after resigning: does not campaign again until it has re-synced from the
 *   peer's new term, unless the peer's presence key is gone, the peer came
 *   back empty, or the leaderless wait exceeds simple_ha_presence_max_wait_ms
 *   (design note 04);
 * - leader: renews ready/serve_until from the election backend and stops
 *   serving when the local lease deadline passes.
 *
 * Serving hooks are provided by the caller (MasterService Start/Stop leader
 * wiring). The controller does not perform RPC itself; `ProbeFn` supplies the
 * GetState result of the peer at a replication endpoint, so the caller can
 * wire SimpleHAPeerClient.
 */
class SimpleHARoleController {
   public:
    using ProbeFn = std::function<tl::expected<SimpleHAProbeState, std::string>(
        const std::string& replication_address)>;

    struct Callbacks {
        // Called once after promotion checks pass, with the new WAL
        // incarnation. `degraded` is set for fail-open / incomplete-merge
        // serving.
        std::function<void(const IncarnationId&, bool degraded)> on_serve;
        // Called after on_serve once the serve gate is open.
        std::function<void()> on_ready;
        // Called when the node stops serving (resign / lease loss / stop),
        // after the serve gate closed. It runs on the loop thread, the only
        // one that campaigns, so the node cannot be promoted again until it
        // returns. Once the node can no longer write it may release the
        // leader key itself, before slow cleanup (the move-drain), so the
        // peer takes over meanwhile; the controller's own release after it
        // is then a no-op (ReleaseLeadership is idempotent).
        std::function<void()> on_standby;
        // Called when a different leader key is observed while this node is a
        // standby. Empty means there is currently no leader.
        std::function<void(const std::string&)> on_follow_leader;
        // Called on every later loop pass (at most every campaign interval)
        // while this node follows the same leader, so the caller can retry
        // what on_follow_leader could not start.
        std::function<void()> on_follow_tick;
        // Called on every leader loop pass (at most every 100ms) while this
        // node serves.
        std::function<void()> on_leader_tick;
        // Optional predicate queried on the leader loop while serving degraded:
        // returns true once a peer standby has completed checkpoint sync and
        // caught up on this leader incarnation's WAL, clearing the degraded
        // state gauge.
        std::function<bool()> is_peer_caught_up;
        // Called when the observed leader key (address and view version)
        // changes, including this node's own after a promotion. Empty means no
        // leader, or unknown right after this node stopped serving.
        std::function<void(const std::optional<MasterView>&)> on_leader_view;
        // Called when this node's state on the existing HA status interface
        // changes: kServing, kCandidate while probing the peer, kCatchingUp
        // while the local checkpoint is not synced, else kStandby.
        std::function<void(MasterRuntimeState)> on_runtime_state;
    };

    SimpleHARoleController(const SimpleHAConfig& config,
                           LocalCheckpoint& checkpoint,
                           std::shared_ptr<SimpleHAElectionBackend> election,
                           ProbeFn probe_fn, Callbacks callbacks);
    ~SimpleHARoleController();

    SimpleHARoleController(const SimpleHARoleController&) = delete;
    SimpleHARoleController& operator=(const SimpleHARoleController&) = delete;

    bool Start();
    void Stop();

    [[nodiscard]] bool running() const { return running_.load(); }
    [[nodiscard]] SimpleHAStateSnapshot Snapshot() const;
    [[nodiscard]] Role role() const { return state_machine_.role(); }
    // Promotions that started serving degraded (fail-open, incomplete merge
    // or mixed state).
    [[nodiscard]] uint64_t degraded_promotions() const {
        return degraded_promotions_.load();
    }
    // Promotions from a complete checkpoint whose WAL replay had not caught
    // up with the previous leader (design note 04, mixed state).
    [[nodiscard]] uint64_t mixed_state_promotions() const {
        return mixed_state_promotions_.load();
    }
    // The design note's 30s probe-stuck threshold, shortened by tests. Call
    // before Start().
    void SetProbeStuckThresholdForTesting(std::chrono::milliseconds threshold) {
        probe_stuck_threshold_ = threshold;
    }

   private:
    void Loop();
    bool Promote();
    // The other master's presence (the first one if, misconfigured, there
    // are several): nullopt when there is none, an error when presence
    // cannot be read. Updates peer_address_.
    tl::expected<std::optional<SimpleHAPeerPresence>, ErrorCode> FindPeer();
    std::optional<SimpleHAProbeState> ProbePeer(bool& presence_exists,
                                                bool& wait_exhausted);
    SimpleHAProbeState LocalProbeState() const;
    // True once the local checkpoint holds a complete merge of a term that
    // started after the last resign and its WAL replay has caught up once.
    bool SyncedSinceResign() const;
    // True when the peer answers the probe empty while the local checkpoint
    // has records: the peer would resign to this node if it campaigned.
    bool PeerWouldResign();
    void BecomeStandby();
    void StopServing();
    void SleepFor(std::chrono::milliseconds duration);
    // Calls on_leader_view when the view differs from the last one reported.
    void ReportLeaderView(const std::optional<MasterView>& view);
    // Updates the state gauges of SimpleHAMetrics and reports the runtime
    // state.
    void PublishState();

    const SimpleHAConfig config_;
    LocalCheckpoint& checkpoint_;
    std::shared_ptr<SimpleHAElectionBackend> election_;
    ProbeFn probe_fn_;
    Callbacks callbacks_;
    const std::chrono::milliseconds campaign_interval_;
    const std::chrono::milliseconds leader_tick_interval_;
    const std::chrono::milliseconds probe_timeout_;

    SimpleHAStateMachine state_machine_;

    std::atomic<bool> running_{false};
    std::thread loop_thread_;
    std::mutex mutex_;
    std::condition_variable cv_;
    std::string following_leader_;
    // Address of the peer last found through its presence key, for logs.
    std::string peer_address_;
    bool serving_callback_active_{false};
    bool wait_for_peer_after_resign_{false};
    // Set while campaigning waits for the own presence key; for logs.
    bool waiting_for_presence_{false};
    // Local checkpoint incarnation when this node resigned.
    IncarnationId resign_incarnation_;
    // Start of the current leaderless wait after a resign: the resign itself,
    // or the last time the peer was seen holding the leader key.
    std::chrono::steady_clock::time_point resign_wait_start_{};
    std::atomic<uint64_t> degraded_promotions_{0};
    std::atomic<uint64_t> mixed_state_promotions_{0};
    // Loop thread only.
    std::optional<MasterView> reported_leader_view_;
    std::optional<MasterRuntimeState> reported_runtime_state_;
    std::chrono::milliseconds probe_stuck_threshold_{std::chrono::seconds(30)};
};

}  // namespace mooncake::ha::simple_ha
