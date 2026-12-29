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

#include <gtest/gtest.h>

#include <atomic>
#include <chrono>
#include <future>
#include <memory>
#include <mutex>
#include <optional>
#include <string>
#include <thread>
#include <vector>

#include "ha/simple_ha/simple_ha_metrics.h"
#include "master_service.h"

namespace mooncake::ha::simple_ha {
namespace {

using namespace std::chrono_literals;

bool WaitFor(const std::function<bool()>& predicate,
             std::chrono::milliseconds timeout = 3s) {
    const auto deadline = std::chrono::steady_clock::now() + timeout;
    while (std::chrono::steady_clock::now() < deadline) {
        if (predicate()) {
            return true;
        }
        std::this_thread::sleep_for(5ms);
    }
    return predicate();
}

class FakeElection : public SimpleHAElectionBackend {
   public:
    ErrorCode EnsurePresence() override {
        presence_started_.store(true);
        return ErrorCode::OK;
    }
    void StopPresence() override { presence_started_.store(false); }
    bool PresenceHealthy() const override { return presence_started_.load(); }
    // Registered long enough to campaign.
    std::optional<std::chrono::milliseconds> PresenceRegisteredFor()
        const override {
        return std::chrono::milliseconds(std::chrono::hours(1));
    }
    // The peer's presence key names it and its replication endpoint.
    tl::expected<std::vector<SimpleHAPeerPresence>, ErrorCode> ListPeers()
        const override {
        if (!peer_presence_.load()) {
            return std::vector<SimpleHAPeerPresence>{};
        }
        return std::vector<SimpleHAPeerPresence>{
            {.address = "peer:50051", .replication_address = "peer:50052"}};
    }

    tl::expected<bool, ErrorCode> TryAcquireLeadership(
        const std::string& local_address) override {
        if (!acquire_result_.load()) {
            return false;
        }
        std::lock_guard<std::mutex> lock(mutex_);
        leader_address_ = local_address;
        return true;
    }
    void ReleaseLeadership() override {
        std::lock_guard<std::mutex> lock(mutex_);
        leader_address_.reset();
    }
    bool LeaderLeaseHealthy() const override {
        return lease_healthy_.load();
    }
    std::chrono::steady_clock::time_point ServeUntil() const override {
        return std::chrono::steady_clock::now() + 5s;
    }
    std::optional<std::string> ReadLeaderAddress() const override {
        std::lock_guard<std::mutex> lock(mutex_);
        return leader_address_;
    }

    void SetLeaseHealthy(bool value) { lease_healthy_.store(value); }
    void SetAcquireResult(bool value) { acquire_result_.store(value); }
    void SetPeerPresence(bool value) { peer_presence_.store(value); }

   private:
    std::atomic<bool> presence_started_{false};
    std::atomic<bool> peer_presence_{true};
    std::atomic<bool> acquire_result_{true};
    std::atomic<bool> lease_healthy_{true};
    mutable std::mutex mutex_;
    std::optional<std::string> leader_address_;
};

MasterServiceConfig MakeServiceConfig() {
    return MasterServiceConfig::builder()
        .set_default_kv_lease_ttl(50)
        .set_enable_simple_ha(true)
        .set_simple_ha_wal_slots(1024)
        .build();
}

SimpleHAConfig MakeHAConfig() {
    SimpleHAConfig ha_config;
    ha_config.local_address = "local:50051";
    ha_config.lease_ttl_ms = 4000;
    ha_config.keepalive_interval_ms = 1000;
    ha_config.serve_deadline_ms = 3100;
    ha_config.probe_timeout_ms = 10;
    ha_config.probe_attempts = 2;
    return ha_config;
}

// The peer answers the probe without records, so the node serves.
SimpleHARoleController::ProbeFn EmptyPeerProbe() {
    return [](const std::string&) {
        SimpleHAProbeState peer;
        peer.has_data = false;
        peer.incarnation = "peer-incarnation";
        return tl::expected<SimpleHAProbeState, std::string>(peer);
    };
}

Segment MakeSegment() {
    Segment segment;
    segment.id = generate_uuid();
    segment.name = "node-segment";
    segment.base = 0x300000000;
    segment.size = 1024 * 1024 * 16;
    segment.te_endpoint = "node-endpoint";
    return segment;
}

TEST(SimpleHANodeTest, WiresLeaderServeGateAndLeaseLoss) {
    MasterService service(MakeServiceConfig());
    auto election = std::make_shared<FakeElection>();
    SimpleHANode node(MakeHAConfig(), service, election, EmptyPeerProbe());
    ASSERT_TRUE(node.Start());

    ASSERT_TRUE(WaitFor([&] {
        auto state = service.GetSimpleHAState();
        return state.has_value() && !state->incarnation.empty();
    }));
    auto leader_state = service.GetSimpleHAState();
    ASSERT_TRUE(leader_state.has_value());
    EXPECT_FALSE(leader_state->incarnation.empty());
    EXPECT_NE(leader_state->incarnation, "peer-incarnation");

    const Segment segment = MakeSegment();
    const UUID client_id = generate_uuid();
    EXPECT_TRUE(service.MountSegment(segment, client_id).has_value());

    // Lease loss demotes the node: the move-drain puts the serving segment
    // into the local checkpoint, which keeps the drained WAL's incarnation.
    election->SetAcquireResult(false);
    election->SetLeaseHealthy(false);
    auto checkpoint = service.GetSimpleHALocalCheckpoint();
    EXPECT_TRUE(WaitFor(
        [&] { return checkpoint->FindSegment(segment.id).has_value(); }));
    auto pull = service.PullWal(leader_state->incarnation, 1, 16);
    ASSERT_FALSE(pull.has_value());
    EXPECT_EQ(pull.error(), ErrorCode::UNAVAILABLE_IN_CURRENT_STATUS);
    auto standby_state = service.GetSimpleHAState();
    ASSERT_TRUE(standby_state.has_value());
    EXPECT_EQ(standby_state->incarnation, leader_state->incarnation);
    auto get = service.GetReplicaList("missing", TenantId::Default());
    ASSERT_FALSE(get.has_value());
    EXPECT_EQ(get.error(), ErrorCode::UNAVAILABLE_IN_CURRENT_STATUS);

    node.Stop();
    EXPECT_FALSE(node.running());
}

// Regression: on lease loss the node releases the leader key before its
// move-drain, so the peer can campaign while it drains, and the peer's probe
// gets the drained state at once. The drain runs on the role controller
// thread, so this node does not campaign again before it is done.
TEST(SimpleHANodeTest, LeaseLossReleasesLeaderKeyBeforeMoveDrain) {
    MasterService service(MakeServiceConfig());
    auto election = std::make_shared<FakeElection>();
    SimpleHANode node(MakeHAConfig(), service, election, EmptyPeerProbe());

    std::atomic<bool> hook_ran{false};
    std::atomic<bool> released_before_drain{false};
    std::atomic<bool> probe_answered{false};
    std::atomic<bool> recampaigned_during_drain{false};
    std::string probed_incarnation;
    service.SetSimpleHABeforeMoveDrainForTesting([&] {
        released_before_drain.store(!election->ReadLeaderAddress().has_value());
        auto answer = std::async(std::launch::async, [&service] {
            return service.GetSimpleHAState();
        });
        if (answer.wait_for(std::chrono::seconds(5)) ==
            std::future_status::ready) {
            auto state = answer.get();
            if (state.has_value()) {
                probed_incarnation = state->incarnation;
                probe_answered.store(true);
            }
        }
        // The key is free and could be won, but the only thread that
        // campaigns is the one draining: this node stays out of the
        // election until its records are all in the local checkpoint.
        election->SetAcquireResult(true);
        std::this_thread::sleep_for(300ms);
        recampaigned_during_drain.store(
            election->ReadLeaderAddress().has_value());
        election->SetAcquireResult(false);
        hook_ran.store(true);
    });

    ASSERT_TRUE(node.Start());
    ASSERT_TRUE(WaitFor([&] {
        auto state = service.GetSimpleHAState();
        return state.has_value() && !state->incarnation.empty();
    }));
    const auto leader_incarnation = service.GetSimpleHAState()->incarnation;
    ASSERT_TRUE(election->ReadLeaderAddress().has_value());
    const Segment segment = MakeSegment();
    ASSERT_TRUE(service.MountSegment(segment, generate_uuid()).has_value());

    election->SetAcquireResult(false);
    election->SetLeaseHealthy(false);
    ASSERT_TRUE(WaitFor([&] { return hook_ran.load(); }));
    EXPECT_TRUE(released_before_drain.load());
    EXPECT_TRUE(probe_answered.load());
    EXPECT_EQ(probed_incarnation, leader_incarnation);
    EXPECT_FALSE(recampaigned_during_drain.load());

    // The drain completes as before.
    auto checkpoint = service.GetSimpleHALocalCheckpoint();
    EXPECT_TRUE(WaitFor(
        [&] { return checkpoint->FindSegment(segment.id).has_value(); }));
    EXPECT_EQ(checkpoint->incarnation(), leader_incarnation);
    EXPECT_FALSE(election->ReadLeaderAddress().has_value());

    node.Stop();
}

// Shutdown stops serving without a move-drain: the records die with the
// process, and the probe must not make the peer wait for or resign to it.
TEST(SimpleHANodeTest, ShutdownWhileServingSkipsMoveDrain) {
    MasterService service(MakeServiceConfig());
    auto election = std::make_shared<FakeElection>();
    SimpleHANode node(MakeHAConfig(), service, election, EmptyPeerProbe());
    ASSERT_TRUE(node.Start());
    ASSERT_TRUE(WaitFor([&] {
        auto state = service.GetSimpleHAState();
        return state.has_value() && !state->incarnation.empty();
    }));
    const auto leader_incarnation = service.GetSimpleHAState()->incarnation;
    ASSERT_TRUE(
        service.MountSegment(MakeSegment(), generate_uuid()).has_value());

    node.Stop();
    EXPECT_EQ(service.GetSimpleHALocalCheckpoint()->SegmentCount(), 0u);
    auto pull = service.PullWal(leader_incarnation, 1, 16);
    ASSERT_FALSE(pull.has_value());
    EXPECT_EQ(pull.error(), ErrorCode::UNAVAILABLE_IN_CURRENT_STATUS);
    auto state = service.GetSimpleHAState();
    ASSERT_TRUE(state.has_value());
    EXPECT_FALSE(state->has_data);
    EXPECT_NE(state->incarnation, leader_incarnation);
}

// The admin plane follows the serving state: the listener reports serving
// when the node promotes, and not serving on demotion before the move-drain
// empties the serving state.
TEST(SimpleHANodeTest, ServingListenerFollowsRoleAndPrecedesDrain) {
    MasterService service(MakeServiceConfig());
    auto election = std::make_shared<FakeElection>();
    SimpleHANode node(MakeHAConfig(), service, election, EmptyPeerProbe());
    auto checkpoint = service.GetSimpleHALocalCheckpoint();

    std::mutex mutex;
    std::vector<bool> calls;
    // The serve gate as each call saw it: the master opens its client RPC
    // listener on true, so the gate must already be open; on false it must
    // already be closed.
    std::vector<bool> gate_at_call;
    std::optional<size_t> drained_segments_at_stop;
    node.SetServingStateListener([&](bool serving) {
        std::lock_guard<std::mutex> lock(mutex);
        calls.push_back(serving);
        gate_at_call.push_back(service.SimpleHAServeAllowed());
        if (!serving) {
            drained_segments_at_stop = checkpoint->SegmentCount();
        }
    });
    ASSERT_TRUE(node.Start());
    ASSERT_TRUE(WaitFor([&] {
        std::lock_guard<std::mutex> lock(mutex);
        return calls == std::vector<bool>{true};
    }));
    const Segment segment = MakeSegment();
    ASSERT_TRUE(service.MountSegment(segment, generate_uuid()).has_value());

    election->SetAcquireResult(false);
    election->SetLeaseHealthy(false);
    ASSERT_TRUE(WaitFor(
        [&] { return checkpoint->FindSegment(segment.id).has_value(); }));
    {
        std::lock_guard<std::mutex> lock(mutex);
        EXPECT_EQ(calls, (std::vector<bool>{true, false}));
        EXPECT_EQ(gate_at_call, (std::vector<bool>{true, false}));
        ASSERT_TRUE(drained_segments_at_stop.has_value());
        EXPECT_EQ(*drained_segments_at_stop, 0u);
    }
    node.Stop();
}

// The admin plane hears of this node's own leader key after a promotion and
// loses it when the node stops serving; the WAL window metrics follow the
// leader WAL. Metrics are process wide, so the counter checks are deltas.
TEST(SimpleHANodeTest, PublishesLeaderViewAndWalMetrics) {
    auto& metrics = SimpleHAMetrics::instance();
    const int64_t promotions_before = metrics.promotions_total.value();
    const int64_t stops_before = metrics.serving_stops_total.value();

    MasterService service(MakeServiceConfig());
    auto election = std::make_shared<FakeElection>();
    SimpleHANode node(MakeHAConfig(), service, election, EmptyPeerProbe());
    std::mutex mutex;
    std::vector<std::optional<std::string>> views;
    node.SetLeaderViewListener([&](const std::optional<MasterView>& view) {
        std::lock_guard<std::mutex> lock(mutex);
        views.push_back(view.has_value()
                            ? std::optional<std::string>(view->leader_address)
                            : std::nullopt);
    });
    ASSERT_TRUE(node.Start());
    EXPECT_TRUE(metrics.enabled());

    ASSERT_TRUE(WaitFor([&] {
        std::lock_guard<std::mutex> lock(mutex);
        return !views.empty() && views.back() == "local:50051";
    }));
    ASSERT_TRUE(
        service.MountSegment(MakeSegment(), generate_uuid()).has_value());
    // The leader tick publishes the WAL window, which now holds the MOUNT.
    EXPECT_TRUE(WaitFor([&] {
        return metrics.wal_last_seq.value() >= 1 &&
               metrics.applied_seq.value() == metrics.wal_last_seq.value();
    }));
    EXPECT_EQ(metrics.role.value(), static_cast<int64_t>(Role::kLeader));
    EXPECT_EQ(metrics.ready.value(), 1);
    EXPECT_GT(metrics.serve_remaining_ms.value(), 0);
    EXPECT_EQ(metrics.promotions_total.value() - promotions_before, 1);

    election->SetAcquireResult(false);
    election->SetLeaseHealthy(false);
    ASSERT_TRUE(WaitFor([&] {
        std::lock_guard<std::mutex> lock(mutex);
        return views.back() == std::nullopt;
    }));
    EXPECT_TRUE(WaitFor([&] {
        return metrics.wal_last_seq.value() == 0 && metrics.ready.value() == 0;
    }));
    EXPECT_EQ(metrics.serving_stops_total.value() - stops_before, 1);
    EXPECT_EQ(metrics.serve_remaining_ms.value(), 0);
    node.Stop();
}

// End-to-end check on SimpleHANode that fail-open promotion sets
// simple_ha_degraded=1, a BaseStillAvailable probe does not clear it, and a
// real standby PullWalAsync reaching kCaughtUp clears simple_ha_degraded to 0.
TEST(SimpleHANodeTest, FailOpenDegradedClearsAfterPeerPullsWalCaughtUp) {
    auto& metrics = SimpleHAMetrics::instance();
    MasterService service(MakeServiceConfig());
    auto election = std::make_shared<FakeElection>();
    election->SetPeerPresence(false);
    SimpleHANode node(MakeHAConfig(), service, election, EmptyPeerProbe());
    ASSERT_TRUE(node.Start());

    ASSERT_TRUE(WaitFor([&] {
        auto state = service.GetSimpleHAState();
        return state.has_value() && !state->incarnation.empty() &&
               metrics.degraded.value() == 1;
    }));
    const std::string incarnation = service.GetSimpleHAState()->incarnation;

    // A BaseStillAvailable probe (max_entries=1, wait_ms=0) runs during
    // checkpoint fetch before merge completes and must not clear degraded.
    std::promise<tl::expected<SimpleHAPullWalResponse, ErrorCode>> probe_done;
    service.PullWalAsync(
        incarnation, /*from_seq=*/1, /*max_entries=*/1, /*wait_ms=*/0,
        [&](tl::expected<SimpleHAPullWalResponse, ErrorCode> resp) {
            probe_done.set_value(std::move(resp));
        });
    auto probe_resp = probe_done.get_future().get();
    ASSERT_TRUE(probe_resp.has_value());
    EXPECT_EQ(probe_resp->status,
              static_cast<uint8_t>(SimpleHAPullStatus::kCaughtUp));
    std::this_thread::sleep_for(120ms);
    EXPECT_FALSE(service.SimpleHAPeerCaughtUp());
    EXPECT_EQ(metrics.degraded.value(), 1);

    // A real standby WAL pull reaching kCaughtUp clears degraded.
    std::promise<tl::expected<SimpleHAPullWalResponse, ErrorCode>> pull_done;
    service.PullWalAsync(
        incarnation, /*from_seq=*/1, /*max_entries=*/16, /*wait_ms=*/0,
        [&](tl::expected<SimpleHAPullWalResponse, ErrorCode> resp) {
            pull_done.set_value(std::move(resp));
        });
    auto pull_resp = pull_done.get_future().get();
    ASSERT_TRUE(pull_resp.has_value());
    EXPECT_EQ(pull_resp->status,
              static_cast<uint8_t>(SimpleHAPullStatus::kCaughtUp));
    EXPECT_TRUE(service.SimpleHAPeerCaughtUp());
    EXPECT_TRUE(WaitFor([&] { return metrics.degraded.value() == 0; }));
    node.Stop();
}

}  // namespace
}  // namespace mooncake::ha::simple_ha
