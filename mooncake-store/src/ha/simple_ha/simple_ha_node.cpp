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

#include "ha/simple_ha/simple_ha_node.h"

#include <glog/logging.h>

#include <algorithm>
#include <chrono>
#include <utility>

#include "ha/simple_ha/simple_ha_metrics.h"
#include "master_service.h"

namespace mooncake::ha::simple_ha {

SimpleHANode::SimpleHANode(SimpleHAConfig config, MasterService& service,
                           std::shared_ptr<SimpleHAElectionBackend> election,
                           SimpleHARoleController::ProbeFn probe_fn)
    : config_(std::move(config)),
      service_(service),
      election_(std::move(election)),
      probe_fn_(std::move(probe_fn)) {
    if (!probe_fn_) {
        probe_fn_ = [this](const std::string& replication_address) {
            return ProbeClient(replication_address)
                ->GetStateForProbe(
                    std::chrono::milliseconds(config_.probe_timeout_ms));
        };
    }
}

std::shared_ptr<SimpleHAPeerClient> SimpleHANode::ProbeClient(
    const std::string& replication_address) {
    if (!probe_peer_ || probe_peer_address_ != replication_address) {
        probe_peer_ = std::make_shared<SimpleHAPeerClient>(
            replication_address,
            std::chrono::milliseconds(config_.probe_timeout_ms));
        probe_peer_address_ = replication_address;
    }
    return probe_peer_;
}

SimpleHANode::~SimpleHANode() { Stop(); }

bool SimpleHANode::Start() {
    stopping_.store(false);
    auto checkpoint = service_.GetSimpleHALocalCheckpoint();
    if (!checkpoint) {
        LOG(ERROR) << "simple_ha: local checkpoint is not initialized";
        return false;
    }
    if (!election_) {
        auto election = MakeSimpleHAElectionBackend(config_);
        if (!election) {
            LOG(ERROR) << "simple_ha: failed to create the "
                       << config_.ha_backend_type
                       << " election backend: " << toString(election.error());
            return false;
        }
        election_ = std::move(election.value());
    }

    SimpleHAMetrics::instance().Enable();
    LOG(INFO) << "simple_ha: host " << DescribeHostForScaling();

    SimpleHARoleController::Callbacks callbacks;
    callbacks.on_serve = [this](const IncarnationId& incarnation,
                                bool degraded) {
        OnServe(incarnation, degraded);
    };
    callbacks.on_ready = [this] { OnReady(); };
    callbacks.on_standby = [this] { OnStandby(); };
    callbacks.on_follow_leader = [this](const std::string& leader) {
        OnFollowLeader(leader);
    };
    callbacks.on_follow_tick = [this] { OnFollowTick(); };
    // The leader tick (<= 100ms) answers parked pulls whose wait passed, so
    // a long poll lasts at most one tick longer than requested.
    callbacks.on_leader_tick = [this] {
        service_.ExpireSimpleHAPullWaiters();
        service_.PublishSimpleHAWalMetrics();
    };
    callbacks.is_peer_caught_up = [this] {
        return service_.SimpleHAPeerCaughtUp();
    };
    callbacks.on_leader_view = [this](const std::optional<MasterView>& view) {
        if (leader_view_listener_) {
            leader_view_listener_(view);
        }
    };
    callbacks.on_runtime_state = [this](MasterRuntimeState state) {
        if (runtime_state_listener_) {
            runtime_state_listener_(state);
        }
    };

    role_ = std::make_unique<SimpleHARoleController>(
        config_, *checkpoint, election_, probe_fn_, std::move(callbacks));

    service_.SetSimpleHAServeGate([this] {
        return role_ != nullptr && role_->Snapshot().ready;
    });

    if (!role_->Start()) {
        LOG(ERROR) << "simple_ha: role controller failed to start";
        service_.SetSimpleHAServeGate([] { return false; });
        role_.reset();
        return false;
    }
    LOG(INFO) << "simple_ha: node started, local=" << config_.local_address
              << ", replication=" << config_.LocalReplicationAddress()
              << "; the peer is found through its presence key";
    return true;
}

void SimpleHANode::Stop() {
    stopping_.store(true);
    if (role_) {
        role_->Stop();
        role_.reset();
    }
    StopSyncController();
    JoinRetiredSyncControllers();
    // Keep the gate closed while the master is shutting down.
    service_.SetSimpleHAServeGate([] { return false; });
}

void SimpleHANode::OnServe(const IncarnationId& incarnation, bool degraded) {
    StopSyncController();
    if (!service_.StartSimpleHALeader(incarnation)) {
        LOG(ERROR) << "simple_ha: failed to start leader WAL"
                   << ", incarnation=" << incarnation;
    }
    LOG(INFO) << "simple_ha: serving as leader"
              << ", incarnation=" << incarnation
              << ", degraded=" << (degraded ? "true" : "false");
}

void SimpleHANode::OnReady() {
    // Clients reach this node only once the serve gate is open, so none of
    // them sees a rejection while it takes over.
    if (serving_listener_) {
        serving_listener_(true);
    }
}

void SimpleHANode::OnStandby() {
    // The client RPC listener and the admin plane stop serving before the
    // move-drain empties the serving state.
    if (serving_listener_) {
        serving_listener_(false);
    }
    // A demotion keeps the records for the next promotion (move-drain); a
    // shutdown releases leadership to the peer without the drain.
    const bool move_drain = !stopping_.load();
    // The move-drain releases the leader key as soon as this node can no
    // longer write, before it drains, so the peer takes over meanwhile; the
    // role controller's release after this returns is then a no-op. The
    // drain still runs here, on the role controller thread, which is also
    // the only one that campaigns: this node cannot win the key again before
    // its serving state is fully in the local checkpoint.
    std::function<void()> release;
    if (move_drain && election_) {
        release = [election = election_] { election->ReleaseLeadership(); };
    }
    service_.StopSimpleHALeader(move_drain, release);
    // No leader WAL any more: clears the WAL window metrics.
    service_.PublishSimpleHAWalMetrics();
    StopSyncController();
    LOG(INFO) << "simple_ha: stopped serving, entered standby";
}

void SimpleHANode::OnFollowLeader(const std::string& leader_address) {
    StopSyncController();
    follow_leader_ =
        leader_address == config_.local_address ? "" : leader_address;
    reported_missing_leader_presence_ = false;
    StartSyncFromLeader();
}

void SimpleHANode::OnFollowTick() {
    {
        std::lock_guard<std::mutex> lock(sync_mutex_);
        if (sync_) {
            return;
        }
    }
    StartSyncFromLeader();
}

void SimpleHANode::StartSyncFromLeader() {
    if (follow_leader_.empty()) {
        return;
    }
    auto checkpoint = service_.GetSimpleHALocalCheckpoint();
    if (!checkpoint) {
        LOG(ERROR) << "simple_ha: cannot follow leader without a local "
                      "checkpoint";
        return;
    }

    // The leader key holds the leader's client RPC address, which does not
    // listen for replication; its presence key names its replication
    // endpoint.
    std::string replication_address;
    if (auto peers = election_->ListPeers(); peers.has_value()) {
        for (const auto& peer : *peers) {
            if (peer.address == follow_leader_) {
                replication_address = peer.replication_address;
                break;
            }
        }
    }
    if (replication_address.empty()) {
        if (!reported_missing_leader_presence_) {
            reported_missing_leader_presence_ = true;
            LOG(WARNING) << "simple_ha: leader=" << follow_leader_
                         << " has no presence key (a master without Simple "
                            "HA has none), so there is nothing to sync from "
                            "yet; retrying";
        }
        return;
    }
    auto peer = std::make_shared<SimpleHAPeerClient>(replication_address);
    {
        std::lock_guard<std::mutex> lock(sync_mutex_);
        sync_peer_ = peer;
        sync_ = MakeSimpleHAPeerSyncController(
            config_, *checkpoint, peer, service_.GetSimpleHAStandbyPool(),
            service_.GetSimpleHASegmentPool());
        if (!sync_->Start()) {
            LOG(ERROR) << "simple_ha: failed to start standby sync controller";
            sync_.reset();
            sync_peer_.reset();
            return;
        }
    }
    LOG(INFO) << "simple_ha: following leader=" << follow_leader_
              << ", replication=" << replication_address;
}

void SimpleHANode::StopSyncController() {
    std::unique_ptr<SimpleHASyncController> sync;
    std::shared_ptr<SimpleHAPeerClient> peer;
    {
        std::lock_guard<std::mutex> lock(sync_mutex_);
        sync = std::move(sync_);
        peer = std::move(sync_peer_);
    }
    if (!sync) {
        return;
    }
    // Halt() does not wait for an RPC to the old leader in flight, which a
    // frozen or partitioned leader holds until its timeout (up to 30s): the
    // role controller campaigns and promotes meanwhile. The halted
    // controller no longer writes the local checkpoint; its threads are
    // joined in the background.
    sync->Halt();
    std::lock_guard<std::mutex> lock(retired_mutex_);
    retired_.erase(
        std::remove_if(retired_.begin(), retired_.end(),
                       [](const std::future<void>& done) {
                           return done.wait_for(std::chrono::seconds(0)) ==
                                  std::future_status::ready;
                       }),
        retired_.end());
    retired_.push_back(
        std::async(std::launch::async,
                   [sync = std::move(sync), peer = std::move(peer)]() mutable {
                       sync->Stop();
                       sync.reset();
                       peer.reset();
                   }));
}

void SimpleHANode::JoinRetiredSyncControllers() {
    std::vector<std::future<void>> retired;
    {
        std::lock_guard<std::mutex> lock(retired_mutex_);
        retired.swap(retired_);
    }
    for (auto& done : retired) {
        done.wait();
    }
}

}  // namespace mooncake::ha::simple_ha
