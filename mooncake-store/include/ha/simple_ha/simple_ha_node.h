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
#include <functional>
#include <future>
#include <memory>
#include <mutex>
#include <optional>
#include <string>
#include <vector>

#include "ha/simple_ha/simple_ha_checkpoint_fetcher.h"
#include "ha/simple_ha/simple_ha_config.h"
#include "ha/simple_ha/simple_ha_election.h"
#include "ha/simple_ha/simple_ha_peer_client.h"
#include "ha/simple_ha/simple_ha_role_controller.h"
#include "ha/simple_ha/simple_ha_sync_controller.h"

namespace mooncake {
class MasterService;
}

namespace mooncake::ha::simple_ha {

/**
 * Master-process Simple HA lifecycle.
 *
 * Owns the election backend (the existing HA's leader coordinator plus the
 * etcd presence key), the peer client, the role controller and the standby
 * sync controller. Serving callbacks start/stop the leader WAL on the
 * embedded MasterService and the serve gate keeps RPCs rejected until the
 * leader WAL is ready.
 */
class SimpleHANode {
   public:
    // The optional election/probe arguments exist for tests; production
    // callers leave them empty: Start() builds the election backend from the
    // HA backend settings and a peer client probes the peer at the
    // replication endpoint of its presence key.
    SimpleHANode(SimpleHAConfig config, MasterService& service,
                 std::shared_ptr<SimpleHAElectionBackend> election = nullptr,
                 SimpleHARoleController::ProbeFn probe_fn = {});
    ~SimpleHANode();

    SimpleHANode(const SimpleHANode&) = delete;
    SimpleHANode& operator=(const SimpleHANode&) = delete;

    // Called from the role controller thread with true once this node serves
    // (after the serve gate opened) and with false when it stops (after the
    // gate closed, before the move-drain). The master opens its client RPC
    // listener and admin plane on true and closes them on false. Set before
    // Start().
    using ServingStateListener = std::function<void(bool serving)>;
    void SetServingStateListener(ServingStateListener listener) {
        serving_listener_ = std::move(listener);
    }

    // Called from the role controller thread when the observed leader key
    // changes (empty: no leader, or unknown right after this node stopped
    // serving). The master reports it on its admin plane, as the existing HA
    // does. Set before Start().
    using LeaderViewListener =
        std::function<void(const std::optional<MasterView>& view)>;
    void SetLeaderViewListener(LeaderViewListener listener) {
        leader_view_listener_ = std::move(listener);
    }
    // Called from the role controller thread when this node's state on the
    // existing HA status interface changes (serving, candidate, catching up,
    // standby). Set before Start().
    using RuntimeStateListener = std::function<void(MasterRuntimeState)>;
    void SetRuntimeStateListener(RuntimeStateListener listener) {
        runtime_state_listener_ = std::move(listener);
    }

    bool Start();
    void Stop();
    [[nodiscard]] bool running() const {
        return role_ != nullptr && role_->running();
    }

   private:
    void OnServe(const IncarnationId& incarnation, bool degraded);
    void OnReady();
    void OnStandby();
    void OnFollowLeader(const std::string& leader_address);
    // Retries starting the sync from the followed leader, whose presence key
    // may have been missing.
    void OnFollowTick();
    // Starts the sync controller on the replication endpoint of the followed
    // leader's presence key; does nothing while it has none.
    void StartSyncFromLeader();
    // Peer client for probes at `replication_address`, kept while the peer's
    // endpoint stays the same. Role controller thread only.
    std::shared_ptr<SimpleHAPeerClient> ProbeClient(
        const std::string& replication_address);
    // Halts the sync controller and joins it in the background.
    void StopSyncController();
    void JoinRetiredSyncControllers();

    SimpleHAConfig config_;
    MasterService& service_;
    std::shared_ptr<SimpleHAElectionBackend> election_;
    SimpleHARoleController::ProbeFn probe_fn_;
    ServingStateListener serving_listener_;
    LeaderViewListener leader_view_listener_;
    RuntimeStateListener runtime_state_listener_;
    std::unique_ptr<SimpleHARoleController> role_;
    // Set while Stop() runs: stopping to serve on shutdown skips move-drain.
    std::atomic<bool> stopping_{false};
    // Role controller thread only.
    std::shared_ptr<SimpleHAPeerClient> probe_peer_;
    std::string probe_peer_address_;
    std::string follow_leader_;
    bool reported_missing_leader_presence_{false};
    std::mutex sync_mutex_;
    std::unique_ptr<SimpleHASyncController> sync_;
    std::shared_ptr<SimpleHAPeerClient> sync_peer_;
    // Halted sync controllers whose threads may still wait on an RPC.
    std::mutex retired_mutex_;
    std::vector<std::future<void>> retired_;
};

}  // namespace mooncake::ha::simple_ha
