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

#include "ha/simple_ha/simple_ha_role_controller.h"

#include <glog/logging.h>

#include <algorithm>
#include <string>
#include <utility>

#include "ha/simple_ha/simple_ha_metrics.h"

namespace mooncake::ha::simple_ha {

SimpleHARoleController::SimpleHARoleController(
    const SimpleHAConfig& config, LocalCheckpoint& checkpoint,
    std::shared_ptr<SimpleHAElectionBackend> election, ProbeFn probe_fn,
    Callbacks callbacks)
    : config_(config),
      checkpoint_(checkpoint),
      election_(std::move(election)),
      probe_fn_(std::move(probe_fn)),
      callbacks_(std::move(callbacks)),
      campaign_interval_(
          std::chrono::milliseconds(std::max<uint32_t>(
              std::min<uint32_t>(
                  config.probe_timeout_ms * config.probe_attempts, 500u),
              50u))),
      leader_tick_interval_(std::chrono::milliseconds(
          std::max<uint32_t>(
              std::min<uint32_t>(config.keepalive_interval_ms, 100u), 20u))),
      probe_timeout_(std::chrono::milliseconds(
          std::max<uint32_t>(config.probe_timeout_ms, 1))),
      state_machine_(checkpoint.merge_complete()) {}

SimpleHARoleController::~SimpleHARoleController() { Stop(); }

bool SimpleHARoleController::Start() {
    bool expected = false;
    if (!running_.compare_exchange_strong(expected, true)) {
        return false;
    }
    if (election_->EnsurePresence() != ErrorCode::OK) {
        running_.store(false);
        return false;
    }
    loop_thread_ = std::thread([this] { Loop(); });
    return true;
}

void SimpleHARoleController::Stop() {
    running_.store(false);
    cv_.notify_all();
    if (loop_thread_.joinable()) {
        loop_thread_.join();
    }
    StopServing();
    election_->ReleaseLeadership();
    election_->StopPresence();
}

SimpleHAStateSnapshot SimpleHARoleController::Snapshot() const {
    return state_machine_.Snapshot(std::chrono::steady_clock::now());
}

void SimpleHARoleController::SleepFor(
    std::chrono::milliseconds duration) {
    std::unique_lock<std::mutex> lock(mutex_);
    cv_.wait_for(lock, duration,
                 [this] { return !running_.load(); });
}

SimpleHAProbeState SimpleHARoleController::LocalProbeState() const {
    SimpleHAProbeState state;
    state.key_count = checkpoint_.ObjectCount();
    state.has_data = state.key_count != 0;
    state.applied_seq = checkpoint_.applied_seq();
    state.incarnation = checkpoint_.incarnation();
    return state;
}

bool SimpleHARoleController::SyncedSinceResign() const {
    // The node that took over serves under a new incarnation, so the first
    // sync after the resign is a full checkpoint merge that replaces the
    // local incarnation.
    const IncarnationId incarnation = checkpoint_.incarnation();
    return !incarnation.empty() && incarnation != resign_incarnation_ &&
           checkpoint_.merge_complete() && checkpoint_.wal_caught_up();
}

bool SimpleHARoleController::PeerWouldResign() {
    // Both nodes can wait after resigning only if the peer restarted in
    // between, and a restarted peer is empty. An empty node never serves
    // while its peer has records, so waiting for it to take over would leave
    // both nodes waiting.
    if (!probe_fn_ || checkpoint_.ObjectCount() == 0) {
        return false;
    }
    auto peer = FindPeer();
    if (!peer.has_value() || !peer->has_value()) {
        return false;
    }
    auto probe = probe_fn_((*peer)->replication_address);
    return probe.has_value() && !probe->has_data;
}

void SimpleHARoleController::StopServing() {
    state_machine_.SetReady(false);
    if (serving_callback_active_) {
        serving_callback_active_ = false;
        SimpleHAMetrics::instance().serving_stops_total.inc();
        if (callbacks_.on_standby) {
            callbacks_.on_standby();
        }
    }
}

void SimpleHARoleController::BecomeStandby() {
    StopServing();
    state_machine_.Resign();
    following_leader_.clear();
    // Unknown until the loop reads the leader key again.
    ReportLeaderView(std::nullopt);
    PublishState();
}

void SimpleHARoleController::ReportLeaderView(
    const std::optional<MasterView>& view) {
    const bool unchanged =
        reported_leader_view_.has_value() == view.has_value() &&
        (!view.has_value() ||
         (reported_leader_view_->leader_address == view->leader_address &&
          reported_leader_view_->view_version == view->view_version));
    if (unchanged) {
        return;
    }
    reported_leader_view_ = view;
    if (callbacks_.on_leader_view) {
        callbacks_.on_leader_view(view);
    }
}

void SimpleHARoleController::PublishState() {
    const auto now = std::chrono::steady_clock::now();
    const auto snapshot = state_machine_.Snapshot(now);
    auto& metrics = SimpleHAMetrics::instance();
    metrics.role.update(static_cast<int64_t>(snapshot.role));
    metrics.ready.update(snapshot.ready ? 1 : 0);
    int64_t remaining_ms = 0;
    if (snapshot.ready && snapshot.serve_until > now) {
        remaining_ms = std::chrono::duration_cast<std::chrono::milliseconds>(
                           snapshot.serve_until - now)
                           .count();
    }
    metrics.serve_remaining_ms.update(remaining_ms);
    const bool leader = snapshot.role == Role::kLeader;
    metrics.degraded.update(leader && snapshot.degraded ? 1 : 0);

    MasterRuntimeState runtime_state = MasterRuntimeState::kStandby;
    if (leader) {
        runtime_state = snapshot.ready ? MasterRuntimeState::kServing
                                       : MasterRuntimeState::kLeaderWarmup;
    } else if (snapshot.role == Role::kCandidate) {
        runtime_state = MasterRuntimeState::kCandidate;
    } else if (!checkpoint_.merge_complete() || !checkpoint_.wal_caught_up()) {
        runtime_state = MasterRuntimeState::kCatchingUp;
    }
    if (reported_runtime_state_ != runtime_state) {
        reported_runtime_state_ = runtime_state;
        if (callbacks_.on_runtime_state) {
            callbacks_.on_runtime_state(runtime_state);
        }
    }

    if (leader) {
        // The leader's state is its own WAL, which is complete by definition;
        // applied_seq follows the WAL (published with the WAL window).
        metrics.merge_complete.update(1);
        metrics.wal_caught_up.update(1);
        metrics.replication_lag_entries.update(0);
        metrics.checkpoint_inflight_shards.update(0);
        metrics.checkpoint_debt_ms.update(0);
        return;
    }
    // A standby or candidate describes its local checkpoint.
    metrics.merge_complete.update(checkpoint_.merge_complete() ? 1 : 0);
    metrics.wal_caught_up.update(checkpoint_.wal_caught_up() ? 1 : 0);
    metrics.applied_seq.update(static_cast<int64_t>(checkpoint_.applied_seq()));
}

tl::expected<std::optional<SimpleHAPeerPresence>, ErrorCode>
SimpleHARoleController::FindPeer() {
    auto peers = election_->ListPeers();
    if (!peers.has_value()) {
        return tl::make_unexpected(peers.error());
    }
    if (peers->empty()) {
        return std::nullopt;
    }
    if (peers->size() > 1) {
        LOG_EVERY_N(ERROR, 20)
            << "simple_ha: " << peers->size()
            << " other masters have a presence key in cluster "
            << config_.cluster_id << "; Simple HA pairs two masters, using "
            << peers->front().address;
    }
    peer_address_ = peers->front().address;
    return peers->front();
}

std::optional<SimpleHAProbeState> SimpleHARoleController::ProbePeer(
    bool& presence_exists, bool& wait_exhausted) {
    presence_exists = false;
    wait_exhausted = false;
    if (!probe_fn_) {
        return std::nullopt;
    }

    // Attempts start one probe timeout apart: a probe that timed out is not
    // followed by another wait, so two attempts take two timeouts.
    const auto pace_from = [this](std::chrono::steady_clock::time_point start) {
        const auto elapsed = std::chrono::steady_clock::now() - start;
        if (elapsed < probe_timeout_) {
            SleepFor(std::chrono::duration_cast<std::chrono::milliseconds>(
                probe_timeout_ - elapsed));
        }
    };
    // The peer is found through its presence key, which also names its
    // replication endpoint: without the key there is no live peer to probe.
    auto peer = FindPeer();
    if (peer.has_value() && !peer->has_value()) {
        return std::nullopt;
    }
    if (peer.has_value()) {
        for (uint32_t attempt = 0; attempt < config_.probe_attempts;
             ++attempt) {
            const auto attempt_start = std::chrono::steady_clock::now();
            auto probe = probe_fn_((*peer)->replication_address);
            if (probe) {
                return *probe;
            }
            if (attempt + 1 < config_.probe_attempts) {
                pace_from(attempt_start);
            }
        }
        // A peer whose key expired during the probes is not waited for.
        peer = FindPeer();
        if (peer.has_value() && !peer->has_value()) {
            return std::nullopt;
        }
    }
    // Present, or unknown (presence unreadable): treat the peer as alive and
    // keep probing, bounded by simple_ha_presence_max_wait_ms.
    presence_exists = true;

    const auto start = std::chrono::steady_clock::now();
    // A wait past the threshold is reported once (ERROR log + gauge) and the
    // gauge is cleared however the wait ends.
    bool reported_stuck = false;
    struct StuckGaugeReset {
        bool& reported;
        ~StuckGaugeReset() {
            if (reported) {
                SimpleHAMetrics::instance().peer_probe_stuck.update(0);
            }
        }
    } stuck_reset{reported_stuck};
    auto retry_start = std::chrono::steady_clock::now();
    while (running_.load()) {
        if (!election_->LeaderLeaseHealthy()) {
            // Waiting only makes sense while this node holds the leader key.
            return std::nullopt;
        }
        const auto waited = std::chrono::steady_clock::now() - start;
        if (!reported_stuck && waited >= probe_stuck_threshold_) {
            reported_stuck = true;
            SimpleHAMetrics::instance().peer_probe_stuck.update(1);
            LOG(ERROR) << "simple_ha: peer probe stuck for "
                       << std::chrono::duration_cast<std::chrono::seconds>(
                              waited)
                              .count()
                       << "s: the presence key of peer=" << peer_address_
                       << " exists but its GetState RPC fails, so this node "
                          "holds the leader key without serving; see the "
                          "Simple HA runbook (probe stuck)";
        }
        if (config_.presence_max_wait_ms != 0) {
            const auto elapsed =
                std::chrono::steady_clock::now() - start;
            if (elapsed >=
                std::chrono::milliseconds(config_.presence_max_wait_ms)) {
                wait_exhausted = true;
                return std::nullopt;
            }
        }
        pace_from(retry_start);
        retry_start = std::chrono::steady_clock::now();
        peer = FindPeer();
        if (!peer.has_value()) {
            // Unknown; keep waiting rather than declaring the peer absent.
            continue;
        }
        if (!peer->has_value()) {
            presence_exists = false;
            return std::nullopt;
        }
        auto probe = probe_fn_((*peer)->replication_address);
        if (probe) {
            return *probe;
        }
    }
    return std::nullopt;
}

bool SimpleHARoleController::Promote() {
    if (!state_machine_.BeginCandidate()) {
        election_->ReleaseLeadership();
        return false;
    }
    state_machine_.SetReady(false);
    // The loop does not publish while the peer is probed.
    PublishState();

    bool presence_exists = false;
    bool wait_exhausted = false;
    auto peer = ProbePeer(presence_exists, wait_exhausted);
    if (!running_.load()) {
        BecomeStandby();
        election_->ReleaseLeadership();
        return false;
    }

    PromotionContext context;
    context.merge_complete = checkpoint_.merge_complete();
    context.local = LocalProbeState();
    context.peer_probe_ok = peer.has_value();
    context.peer = peer;
    context.peer_presence_exists = presence_exists;
    context.presence_wait_exhausted = wait_exhausted;

    const PromotionAction action = DecidePromotion(context);
    const bool wal_caught_up = checkpoint_.wal_caught_up();
    LOG(INFO) << "simple_ha: promotion decision="
              << PromotionActionToString(action)
              << ", local_applied=" << context.local.applied_seq
              << ", local_has_data=" << context.local.has_data
              << ", merge_complete=" << context.merge_complete
              << ", wal_caught_up=" << wal_caught_up
              << ", peer_probe_ok=" << context.peer_probe_ok
              << ", peer_has_data="
              << (context.peer.has_value() && context.peer->has_data)
              << ", peer_presence=" << presence_exists;

    // A complete checkpoint whose WAL replay has not caught up with the
    // previous leader is the mixed state of design note 04: it may serve, but
    // degraded, and the tail it is missing cannot be recovered.
    const bool mixed_state =
        context.merge_complete && context.local.has_data && !wal_caught_up;
    const bool degraded = action == PromotionAction::kServeDegraded ||
                          action == PromotionAction::kFailOpenServe ||
                          action == PromotionAction::kFailOpenEmptyStart ||
                          mixed_state;

    switch (action) {
        case PromotionAction::kServe:
        case PromotionAction::kServeDegraded:
        case PromotionAction::kServeEmptyStart:
        case PromotionAction::kFailOpenServe:
        case PromotionAction::kFailOpenEmptyStart: {
            // The lease may have run out while the peer was probed.
            if (!election_->LeaderLeaseHealthy()) {
                LOG(WARNING) << "simple_ha: leader lease lost during "
                                "promotion, not serving";
                BecomeStandby();
                election_->ReleaseLeadership();
                return false;
            }
            const IncarnationId incarnation = UuidToString(generate_uuid());
            const auto serve_until = election_->ServeUntil();
            if (!state_machine_.BecomeLeader(incarnation, serve_until)) {
                election_->ReleaseLeadership();
                BecomeStandby();
                return false;
            }
            state_machine_.SetMergeComplete(checkpoint_.merge_complete());
            state_machine_.SetDegraded(degraded);
            auto& metrics = SimpleHAMetrics::instance();
            metrics.promotions_total.inc();
            if (degraded) {
                degraded_promotions_.fetch_add(1);
                metrics.degraded_promotions_total.inc();
            }
            if (action == PromotionAction::kFailOpenServe ||
                action == PromotionAction::kFailOpenEmptyStart) {
                metrics.fail_open_promotions_total.inc();
                LOG(WARNING) << "simple_ha: serving without a successful peer "
                                "probe (fail-open), peer_presence="
                             << presence_exists
                             << ", presence_wait_exhausted=" << wait_exhausted
                             << "; records the peer had beyond this node's "
                                "are not served";
            }
            if (action == PromotionAction::kServeEmptyStart ||
                action == PromotionAction::kFailOpenEmptyStart) {
                metrics.empty_start_promotions_total.inc();
            }
            if (mixed_state) {
                mixed_state_promotions_.fetch_add(1);
                metrics.mixed_state_promotions_total.inc();
                LOG(WARNING) << "simple_ha: promoting in mixed state, WAL "
                                "replay had not caught up with the previous "
                                "leader; the missing tail is not recoverable"
                             << ", local_applied=" << context.local.applied_seq
                             << ", incarnation=" << context.local.incarnation;
            }
            serving_callback_active_ = true;
            if (callbacks_.on_serve) {
                callbacks_.on_serve(incarnation, degraded);
            }
            // The restore in the callback takes seconds with many objects,
            // and the deadline taken before it may have passed meanwhile
            // while the backend kept renewing the lease: open the gate on
            // the current deadline, not on that one.
            state_machine_.Renew(election_->ServeUntil());
            // Open the write/read gate only after the serving state is ready
            // (the callback starts the leader WAL).
            state_machine_.SetReady(true);
            if (callbacks_.on_ready) {
                callbacks_.on_ready();
            }
            if (action == PromotionAction::kServeEmptyStart ||
                action == PromotionAction::kFailOpenEmptyStart) {
                LOG(WARNING) << "simple_ha: serving with an empty local "
                                "checkpoint (empty-start warning)";
            }
            // The leader key now names this node.
            ReportLeaderView(election_->ReadLeaderView());
            PublishState();
            return true;
        }
        case PromotionAction::kResign:
            SimpleHAMetrics::instance().resigns_total.inc();
            LOG(WARNING) << "simple_ha: resigning to peer=" << peer_address_
                         << ", whose records take precedence (local_applied="
                         << context.local.applied_seq << ", peer_applied="
                         << (context.peer ? context.peer->applied_seq : 0)
                         << ", local_has_data=" << context.local.has_data
                         << ", merge_complete=" << context.merge_complete
                         << "); waiting to re-sync from its new term";
            wait_for_peer_after_resign_ = true;
            resign_incarnation_ = context.local.incarnation;
            resign_wait_start_ = std::chrono::steady_clock::now();
            // Stop serving (gate closed, leader WAL dropped) before releasing
            // the leader key so there is no window where this node still
            // accepts writes without holding leadership.
            BecomeStandby();
            election_->ReleaseLeadership();
            return false;
        case PromotionAction::kWaitForPeer:
            // ProbePeer already waited; release so the peer can proceed.
            BecomeStandby();
            election_->ReleaseLeadership();
            return false;
    }
    election_->ReleaseLeadership();
    BecomeStandby();
    return false;
}

void SimpleHARoleController::Loop() {
    while (running_.load()) {
        const auto now = std::chrono::steady_clock::now();
        PublishState();
        if (state_machine_.IsLeader()) {
            state_machine_.Renew(election_->ServeUntil());
            state_machine_.Tick(now);
            if (!election_->LeaderLeaseHealthy() ||
                !state_machine_.CanServe(now)) {
                LOG(WARNING) << "simple_ha: leader lost lease/deadline, "
                                "stopping service";
                StopServing();
                election_->ReleaseLeadership();
                BecomeStandby();
            } else {
                if (state_machine_.degraded() && callbacks_.is_peer_caught_up &&
                    callbacks_.is_peer_caught_up()) {
                    LOG(INFO) << "simple_ha: peer standby caught up, clearing "
                                 "degraded state";
                    state_machine_.SetDegraded(false);
                    PublishState();
                }
                if (callbacks_.on_leader_tick) {
                    callbacks_.on_leader_tick();
                }
            }
            SleepFor(leader_tick_interval_);
            continue;
        }

        if (state_machine_.IsCandidate()) {
            BecomeStandby();
            SleepFor(campaign_interval_);
            continue;
        }

        const auto leader_view = election_->ReadLeaderView();
        ReportLeaderView(leader_view);
        std::optional<std::string> leader_address;
        if (leader_view.has_value()) {
            leader_address = leader_view->leader_address;
        }
        if (leader_address.has_value() &&
            *leader_address != config_.local_address) {
            if (following_leader_ != *leader_address) {
                following_leader_ = *leader_address;
                LOG(INFO) << "simple_ha: following leader="
                          << following_leader_;
                if (callbacks_.on_follow_leader) {
                    callbacks_.on_follow_leader(following_leader_);
                }
            } else if (callbacks_.on_follow_tick) {
                callbacks_.on_follow_tick();
            }
            if (wait_for_peer_after_resign_ && SyncedSinceResign()) {
                wait_for_peer_after_resign_ = false;
                LOG(INFO) << "simple_ha: re-synced from leader="
                          << following_leader_
                          << " after resigning, campaigning allowed again";
            }
            // Wakes as soon as the leader key changes or disappears (an etcd
            // watch with the etcd backend), so the campaign starts without
            // waiting for the next pass.
            if (!election_->WaitForLeaderChange(leader_view,
                                                campaign_interval_)) {
                SleepFor(campaign_interval_);
            }
            if (wait_for_peer_after_resign_) {
                // The leaderless wait is bounded from the moment the leader
                // key disappears, not from the resign.
                resign_wait_start_ = std::chrono::steady_clock::now();
            }
            continue;
        }
        if (!following_leader_.empty()) {
            following_leader_.clear();
            if (callbacks_.on_follow_leader) {
                callbacks_.on_follow_leader("");
            }
        }

        // After a resign, campaign again only once this node has re-synced
        // from the peer's new term, so a node that is still behind does not
        // take leadership back while the peer is alive (design note 04).
        if (wait_for_peer_after_resign_) {
            if (SyncedSinceResign()) {
                LOG(INFO) << "simple_ha: re-synced after resigning, "
                             "campaigning allowed again";
            } else {
                auto peer = FindPeer();
                // Unknown presence is treated as alive.
                const bool peer_gone = peer.has_value() && !peer->has_value();
                const bool wait_capped =
                    config_.presence_max_wait_ms != 0 &&
                    std::chrono::steady_clock::now() - resign_wait_start_ >=
                        std::chrono::milliseconds(config_.presence_max_wait_ms);
                if (!peer_gone && !wait_capped && !PeerWouldResign()) {
                    SleepFor(campaign_interval_);
                    continue;
                }
                if (peer_gone) {
                    LOG(WARNING) << "simple_ha: peer presence is gone before "
                                    "this node re-synced after resigning; "
                                    "campaigning with the local checkpoint";
                } else if (!wait_capped) {
                    LOG(WARNING) << "simple_ha: peer is empty (restarted) "
                                    "while this node waited after resigning "
                                    "and would resign in turn; campaigning";
                } else {
                    LOG(WARNING) << "simple_ha: no leader for "
                                    "simple_ha_presence_max_wait_ms and this "
                                    "node has not re-synced since it "
                                    "resigned; campaigning again";
                }
            }
            wait_for_peer_after_resign_ = false;
        }

        // Campaign only once this node's presence key has existed for one
        // presence TTL. After an etcd outage both presence keys are
        // registered again; a node that won the leader key before the peer's
        // key was back would find no peer and fail open without probing it,
        // losing the records only the peer has.
        const std::chrono::milliseconds settle(config_.presence_ttl_ms());
        const auto registered_for = election_->PresenceRegisteredFor();
        if (!registered_for.has_value() || *registered_for < settle) {
            if (!waiting_for_presence_) {
                waiting_for_presence_ = true;
                LOG(INFO) << "simple_ha: not campaigning until this node's "
                             "presence key has existed for "
                          << settle.count() << "ms, registered_for="
                          << (registered_for.has_value()
                                  ? std::to_string(registered_for->count()) +
                                        "ms"
                                  : std::string("none"));
            }
            SleepFor(
                registered_for.has_value()
                    ? std::min(campaign_interval_, settle - *registered_for)
                    : campaign_interval_);
            continue;
        }
        if (waiting_for_presence_) {
            waiting_for_presence_ = false;
            LOG(INFO) << "simple_ha: presence key has existed for "
                      << registered_for->count() << "ms, campaigning";
        }

        // StopSyncController may have left a failed forward-only cleanup.
        // Stay available to follow a peer and leave the leader key free
        // until our checkpoint is safe for even a fail-open promotion.
        if (!checkpoint_.RecoverBeforeCampaign()) {
            SleepFor(campaign_interval_);
            continue;
        }
        auto acquired = election_->TryAcquireLeadership(config_.local_address);
        if (acquired.has_value() && *acquired) {
            Promote();
        } else if (!acquired.has_value()) {
            LOG(WARNING) << "simple_ha: campaign failed: "
                         << toString(acquired.error());
        }
        SleepFor(campaign_interval_);
    }
}

}  // namespace mooncake::ha::simple_ha
