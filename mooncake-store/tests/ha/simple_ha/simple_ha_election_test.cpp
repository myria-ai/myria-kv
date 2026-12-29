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

#include "ha/simple_ha/simple_ha_election.h"

#include <gtest/gtest.h>

#include <chrono>
#include <cstdlib>
#include <functional>
#include <memory>
#include <mutex>
#include <optional>
#include <string>
#include <thread>
#include <unistd.h>

#include "etcd_helper.h"
#include "ha/leadership/leader_coordinator_factory.h"

namespace mooncake::ha::simple_ha {
namespace {

using namespace std::chrono_literals;
using Clock = std::chrono::steady_clock;

bool WaitFor(const std::function<bool()>& predicate,
             std::chrono::milliseconds timeout = 2s) {
    const auto deadline = Clock::now() + timeout;
    while (Clock::now() < deadline) {
        if (predicate()) {
            return true;
        }
        std::this_thread::sleep_for(2ms);
    }
    return predicate();
}

TEST(SimpleHAElectionTest, BuildsStablePresenceKey) {
    EXPECT_EQ(SimpleHAEtcdPresence::MakeKey("cluster", "10.0.0.1:50051"),
              "/simple_ha/cluster/presence/10.0.0.1:50051");
}

// The presence key names the master and its value the replication endpoint.
// A master of the first Simple HA release stores its address as the value;
// its replication endpoint is then the address with the port + 1.
TEST(SimpleHAElectionTest, ParsesPresenceKeys) {
    const std::string key =
        SimpleHAEtcdPresence::MakeKey("cluster", "10.0.0.2:50051");
    auto peer =
        SimpleHAEtcdPresence::ParsePresence("cluster", key, "10.0.0.2:60000");
    ASSERT_TRUE(peer.has_value());
    EXPECT_EQ(peer->address, "10.0.0.2:50051");
    EXPECT_EQ(peer->replication_address, "10.0.0.2:60000");

    peer =
        SimpleHAEtcdPresence::ParsePresence("cluster", key, "10.0.0.2:50051");
    ASSERT_TRUE(peer.has_value());
    EXPECT_EQ(peer->replication_address, "10.0.0.2:50052");

    EXPECT_FALSE(
        SimpleHAEtcdPresence::ParsePresence("other", key, "10.0.0.2:60000")
            .has_value());
}

TEST(SimpleHAElectionTest, PresenceLeaseTtlRoundsUpSeconds) {
    EXPECT_EQ(SimpleHAEtcdPresence::LeaseTtlSeconds(1), 1);
    EXPECT_EQ(SimpleHAEtcdPresence::LeaseTtlSeconds(999), 1);
    EXPECT_EQ(SimpleHAEtcdPresence::LeaseTtlSeconds(1000), 1);
    EXPECT_EQ(SimpleHAEtcdPresence::LeaseTtlSeconds(1001), 2);
    EXPECT_EQ(SimpleHAEtcdPresence::LeaseTtlSeconds(4000), 4);
}

// -- adapter over a fake LeaderCoordinator -----------------------------------

struct FakeCoordinatorState {
    std::mutex mutex;
    AcquireLeadershipStatus acquire_status{AcquireLeadershipStatus::ACQUIRED};
    std::optional<ErrorCode> acquire_error;
    std::chrono::milliseconds lease_ttl{400};
    tl::expected<std::chrono::milliseconds, ErrorCode> remaining{400ms};
    std::optional<MasterView> view;
    LeadershipLostCallback on_lost;
    int release_calls{0};
    int monitor_stops{0};
    // When set, RenewLeaseOnce answers `remaining` after `renew_delay`, as a
    // one-shot renewal; otherwise it falls back to GetLeaseRemaining.
    bool renew_once{false};
    std::chrono::milliseconds renew_delay{0};
    // Start of the latest renewal that has returned.
    Clock::time_point last_renew_start{};

    void SetRemaining(
        tl::expected<std::chrono::milliseconds, ErrorCode> value) {
        std::lock_guard<std::mutex> lock(mutex);
        remaining = std::move(value);
    }
    void FireLoss() {
        LeadershipLostCallback callback;
        {
            std::lock_guard<std::mutex> lock(mutex);
            callback = on_lost;
        }
        callback(LeadershipLossReason::kRenewError);
    }
    int releases() {
        std::lock_guard<std::mutex> lock(mutex);
        return release_calls;
    }
};

class FakeMonitorHandle final : public LeadershipMonitorHandle {
   public:
    explicit FakeMonitorHandle(std::shared_ptr<FakeCoordinatorState> state)
        : state_(std::move(state)) {}
    void Stop() override {
        std::lock_guard<std::mutex> lock(state_->mutex);
        ++state_->monitor_stops;
    }

   private:
    std::shared_ptr<FakeCoordinatorState> state_;
};

class FakeCoordinator final : public LeaderCoordinator {
   public:
    explicit FakeCoordinator(std::shared_ptr<FakeCoordinatorState> state)
        : state_(std::move(state)) {}

    tl::expected<std::optional<MasterView>, ErrorCode> ReadCurrentView()
        override {
        std::lock_guard<std::mutex> lock(state_->mutex);
        return state_->view;
    }

    tl::expected<AcquireLeadershipResult, ErrorCode> TryAcquireLeadership(
        const std::string& leader_address) override {
        std::lock_guard<std::mutex> lock(state_->mutex);
        if (state_->acquire_error) {
            return tl::make_unexpected(*state_->acquire_error);
        }
        if (state_->acquire_status != AcquireLeadershipStatus::ACQUIRED) {
            return AcquireLeadershipResult{.status = state_->acquire_status,
                                           .session = std::nullopt,
                                           .observed_view = state_->view};
        }
        state_->view =
            MasterView{.leader_address = leader_address, .view_version = 7};
        return AcquireLeadershipResult{
            .status = AcquireLeadershipStatus::ACQUIRED,
            .session = LeadershipSession{.view = *state_->view,
                                         .owner_token = "token",
                                         .lease_ttl = state_->lease_ttl},
            .observed_view = std::nullopt};
    }

    tl::expected<bool, ErrorCode> RenewLeadership(
        const LeadershipSession&) override {
        return true;
    }

    tl::expected<ViewChangeResult, ErrorCode> WaitForViewChange(
        std::optional<ViewVersionId>, std::chrono::milliseconds) override {
        return ViewChangeResult{
            .changed = false, .timed_out = true, .current_view = std::nullopt};
    }

    tl::expected<std::unique_ptr<LeadershipMonitorHandle>, ErrorCode>
    StartLeadershipMonitor(const LeadershipSession&,
                           LeadershipLostCallback on_lost) override {
        std::lock_guard<std::mutex> lock(state_->mutex);
        state_->on_lost = std::move(on_lost);
        return std::unique_ptr<LeadershipMonitorHandle>(
            std::make_unique<FakeMonitorHandle>(state_));
    }

    ErrorCode ReleaseLeadership(const LeadershipSession&) override {
        std::lock_guard<std::mutex> lock(state_->mutex);
        ++state_->release_calls;
        state_->view.reset();
        return ErrorCode::OK;
    }

    tl::expected<std::chrono::milliseconds, ErrorCode> GetLeaseRemaining(
        const LeadershipSession&) override {
        std::lock_guard<std::mutex> lock(state_->mutex);
        return state_->remaining;
    }

    tl::expected<std::chrono::milliseconds, ErrorCode> RenewLeaseOnce(
        const LeadershipSession& session,
        std::chrono::milliseconds timeout) override {
        bool renew_once = false;
        std::chrono::milliseconds delay{0};
        {
            std::lock_guard<std::mutex> lock(state_->mutex);
            renew_once = state_->renew_once;
            delay = state_->renew_delay;
        }
        if (!renew_once) {
            return LeaderCoordinator::RenewLeaseOnce(session, timeout);
        }
        const auto start = Clock::now();
        std::this_thread::sleep_for(delay);
        std::lock_guard<std::mutex> lock(state_->mutex);
        state_->last_renew_start = start;
        return state_->remaining;
    }

   private:
    std::shared_ptr<FakeCoordinatorState> state_;
};

class SimpleHACoordinatorElectionTest : public ::testing::Test {
   protected:
    // Lease 400ms and D = 300ms leave a 100ms margin; the serve deadline is
    // refreshed every 20ms.
    std::unique_ptr<SimpleHACoordinatorElectionBackend> MakeBackend() {
        SimpleHAConfig config;
        config.serve_deadline_ms = 300;
        config.keepalive_interval_ms = 20;
        return std::make_unique<SimpleHACoordinatorElectionBackend>(
            config, std::make_unique<FakeCoordinator>(state_), nullptr);
    }

    std::shared_ptr<FakeCoordinatorState> state_ =
        std::make_shared<FakeCoordinatorState>();
};

TEST_F(SimpleHACoordinatorElectionTest, ServeDeadlineIsLastRenewalPlusD) {
    auto backend = MakeBackend();
    const auto before = Clock::now();
    auto acquired = backend->TryAcquireLeadership("local:1");
    ASSERT_TRUE(acquired.has_value());
    ASSERT_TRUE(*acquired);
    EXPECT_TRUE(backend->LeaderLeaseHealthy());
    // A full lease (400ms left) grants D = 300ms.
    EXPECT_LE(backend->ServeUntil(), Clock::now() + 300ms);
    EXPECT_GE(backend->ServeUntil(), before + 300ms);

    // 250ms left means the last renewal was 150ms ago: 150ms of D remain,
    // although the lease itself is valid for 250ms. The previous deadline
    // (acquisition + 300ms) must be replaced, not merely expire, so the new
    // one has to be observed before it would have passed the 200ms bound.
    state_->SetRemaining(250ms);
    const auto set_at = Clock::now();
    ASSERT_TRUE(
        WaitFor([&] { return backend->ServeUntil() < set_at + 200ms; }));
    EXPECT_GE(backend->ServeUntil(), set_at + 150ms);
    EXPECT_TRUE(backend->LeaderLeaseHealthy());
}

TEST_F(SimpleHACoordinatorElectionTest, StaysHealthyWhileRenewalsAreConfirmed) {
    auto backend = MakeBackend();
    ASSERT_TRUE(backend->TryAcquireLeadership("local:1").value_or(false));
    std::this_thread::sleep_for(600ms);
    EXPECT_TRUE(backend->LeaderLeaseHealthy());
}

// Invariant 09: without a confirmed renewal the node stops serving within D,
// even before any loss is reported.
TEST_F(SimpleHACoordinatorElectionTest,
       StopsServingDAfterLastConfirmedRenewal) {
    auto backend = MakeBackend();
    ASSERT_TRUE(backend->TryAcquireLeadership("local:1").value_or(false));
    std::this_thread::sleep_for(100ms);

    const auto unconfirmed = Clock::now();
    state_->SetRemaining(tl::make_unexpected(ErrorCode::ETCD_OPERATION_ERROR));
    ASSERT_TRUE(WaitFor([&] { return !backend->LeaderLeaseHealthy(); }, 1s));
    const auto stopped_after = Clock::now() - unconfirmed;
    EXPECT_GE(stopped_after, 200ms);
    EXPECT_LE(stopped_after, 400ms);
}

// A one-shot renewal grants the full lease from when it was sent, so the
// serve window stays near D however the backend's own renewals are phased: a
// renewal outage shorter than D minus the refresh interval (an etcd leader
// election) does not stop the leader.
TEST_F(SimpleHACoordinatorElectionTest, ShortRenewalOutageKeepsServing) {
    state_->renew_once = true;
    auto backend = MakeBackend();
    ASSERT_TRUE(backend->TryAcquireLeadership("local:1").value_or(false));
    std::this_thread::sleep_for(100ms);

    // D = 300ms, refreshed every 20ms: at least ~280ms are left at any time,
    // so a 180ms outage leaves ~100ms of slack for scheduling delays.
    state_->SetRemaining(tl::make_unexpected(ErrorCode::ETCD_OPERATION_ERROR));
    const auto outage_end = Clock::now() + 180ms;
    while (Clock::now() < outage_end) {
        ASSERT_TRUE(backend->LeaderLeaseHealthy());
        std::this_thread::sleep_for(2ms);
    }
    state_->SetRemaining(400ms);
    std::this_thread::sleep_for(300ms);
    EXPECT_TRUE(backend->LeaderLeaseHealthy());

    // An outage longer than D still stops it.
    state_->SetRemaining(tl::make_unexpected(ErrorCode::ETCD_OPERATION_ERROR));
    EXPECT_TRUE(WaitFor([&] { return !backend->LeaderLeaseHealthy(); }, 1s));
}

// The window counts from before the renewal was sent, not from when its
// answer arrived, so a slow renewal cannot move serve_until past
// send + D, which is lease_ttl - D ahead of the lease expiry.
TEST_F(SimpleHACoordinatorElectionTest, SlowRenewalCountsFromWhenItWasSent) {
    state_->renew_once = true;
    state_->renew_delay = 100ms;
    auto backend = MakeBackend();
    ASSERT_TRUE(backend->TryAcquireLeadership("local:1").value_or(false));
    const auto end = Clock::now() + 500ms;
    while (Clock::now() < end) {
        // serve_until comes from a renewal that has returned, which started
        // no later than the latest one.
        const auto serve_until = backend->ServeUntil();
        Clock::time_point last_start;
        {
            std::lock_guard<std::mutex> lock(state_->mutex);
            last_start = state_->last_renew_start;
        }
        ASSERT_LE(serve_until, last_start + 300ms);
        std::this_thread::sleep_for(3ms);
    }
    EXPECT_TRUE(backend->LeaderLeaseHealthy());
}

TEST_F(SimpleHACoordinatorElectionTest, ExpiredLeaseIsLost) {
    auto backend = MakeBackend();
    ASSERT_TRUE(backend->TryAcquireLeadership("local:1").value_or(false));
    state_->SetRemaining(0ms);
    EXPECT_TRUE(WaitFor([&] { return !backend->LeaderLeaseHealthy(); }, 200ms));
    // A later healthy answer does not revive a lost lease.
    state_->SetRemaining(400ms);
    std::this_thread::sleep_for(60ms);
    EXPECT_FALSE(backend->LeaderLeaseHealthy());
}

TEST_F(SimpleHACoordinatorElectionTest, MonitorLossStopsServingImmediately) {
    auto backend = MakeBackend();
    ASSERT_TRUE(backend->TryAcquireLeadership("local:1").value_or(false));
    state_->FireLoss();
    EXPECT_FALSE(backend->LeaderLeaseHealthy());
    EXPECT_LE(backend->ServeUntil(), Clock::now());
}

TEST_F(SimpleHACoordinatorElectionTest, ReleaseStopsMonitorAndReleasesOnce) {
    auto backend = MakeBackend();
    ASSERT_TRUE(backend->TryAcquireLeadership("local:1").value_or(false));
    EXPECT_EQ(backend->ReadLeaderAddress(),
              std::optional<std::string>("local:1"));

    backend->ReleaseLeadership();
    EXPECT_FALSE(backend->LeaderLeaseHealthy());
    EXPECT_EQ(state_->releases(), 1);
    {
        std::lock_guard<std::mutex> lock(state_->mutex);
        EXPECT_EQ(state_->monitor_stops, 1);
    }
    EXPECT_FALSE(backend->ReadLeaderAddress().has_value());

    backend->ReleaseLeadership();
    EXPECT_EQ(state_->releases(), 1);

    // The next term starts fresh.
    ASSERT_TRUE(backend->TryAcquireLeadership("local:1").value_or(false));
    EXPECT_TRUE(backend->LeaderLeaseHealthy());
}

TEST_F(SimpleHACoordinatorElectionTest, ContendedAndFailedAcquisition) {
    auto backend = MakeBackend();
    state_->acquire_status = AcquireLeadershipStatus::CONTENDED;
    state_->view = MasterView{.leader_address = "peer:1", .view_version = 3};
    auto contended = backend->TryAcquireLeadership("local:1");
    ASSERT_TRUE(contended.has_value());
    EXPECT_FALSE(*contended);
    EXPECT_EQ(backend->ReadLeaderAddress(),
              std::optional<std::string>("peer:1"));

    state_->acquire_error = ErrorCode::ETCD_OPERATION_ERROR;
    auto failed = backend->TryAcquireLeadership("local:1");
    ASSERT_FALSE(failed.has_value());
    EXPECT_EQ(failed.error(), ErrorCode::ETCD_OPERATION_ERROR);
    EXPECT_FALSE(backend->LeaderLeaseHealthy());
}

// The serve deadline needs the remaining lease; a backend that cannot report
// it must not be used to serve.
TEST_F(SimpleHACoordinatorElectionTest, BackendWithoutLeaseRemainingIsRefused) {
    auto backend = MakeBackend();
    state_->SetRemaining(
        tl::make_unexpected(ErrorCode::UNAVAILABLE_IN_CURRENT_MODE));
    auto acquired = backend->TryAcquireLeadership("local:1");
    ASSERT_FALSE(acquired.has_value());
    EXPECT_EQ(acquired.error(), ErrorCode::UNAVAILABLE_IN_CURRENT_MODE);
    EXPECT_EQ(state_->releases(), 1);
    EXPECT_FALSE(backend->LeaderLeaseHealthy());
}

TEST_F(SimpleHACoordinatorElectionTest, WithoutPresencePeerStateIsUnknown) {
    auto backend = MakeBackend();
    EXPECT_EQ(backend->EnsurePresence(), ErrorCode::OK);
    EXPECT_FALSE(backend->PresenceHealthy());
    auto peers = backend->ListPeers();
    ASSERT_FALSE(peers.has_value());
    EXPECT_EQ(peers.error(), ErrorCode::UNAVAILABLE_IN_CURRENT_MODE);
    backend->StopPresence();
}

// -- real etcd ----------------------------------------------------------------

#ifdef STORE_USE_ETCD
std::string EtcdEndpoints() {
    const char* endpoints = std::getenv("SIMPLE_HA_ETCD_ENDPOINTS");
    return endpoints == nullptr ? "http://127.0.0.1:2379" : endpoints;
}

std::string UniqueCluster(const std::string& name) {
    return name + "_" + std::to_string(::getpid()) + "_" +
           std::to_string(Clock::now().time_since_epoch().count());
}

std::pair<SimpleHAConfig, SimpleHAConfig> MakeEtcdConfigs(
    const std::string& cluster) {
    SimpleHAConfig a;
    a.ha_backend_type = "etcd";
    a.ha_backend_connstring = EtcdEndpoints();
    a.cluster_id = cluster;
    a.local_address = "127.0.0.1:51001";
    a.replication_port = 51011;
    a.lease_ttl_ms = 4000;
    a.keepalive_interval_ms = 1000;
    a.serve_deadline_ms = 3100;
    SimpleHAConfig b = a;
    b.local_address = "127.0.0.1:51002";
    b.replication_port = 51012;
    return {a, b};
}

TEST(SimpleHAElectionEtcdTest, ElectsOnMasterViewWithPresence) {
    auto [config_a, config_b] =
        MakeEtcdConfigs(UniqueCluster("simple_ha_election_test"));
    auto a = MakeSimpleHAElectionBackend(config_a);
    auto b = MakeSimpleHAElectionBackend(config_b);
    if (!a || !b) {
        GTEST_SKIP() << "etcd is not available at " << EtcdEndpoints();
    }
    ASSERT_EQ((*a)->EnsurePresence(), ErrorCode::OK);
    ASSERT_EQ((*b)->EnsurePresence(), ErrorCode::OK);
    // The key was just created and is confirmed by etcd.
    auto registered_for = (*a)->PresenceRegisteredFor();
    ASSERT_TRUE(registered_for.has_value());
    EXPECT_LT(*registered_for, 2000ms);
    // Each node finds the other, not itself, with its replication endpoint.
    auto peers = (*a)->ListPeers();
    ASSERT_TRUE(peers.has_value());
    ASSERT_EQ(peers->size(), 1u);
    EXPECT_EQ(peers->front().address, config_b.local_address);
    EXPECT_EQ(peers->front().replication_address, "127.0.0.1:51012");

    auto acquired = (*a)->TryAcquireLeadership(config_a.local_address);
    ASSERT_TRUE(acquired.has_value());
    ASSERT_TRUE(*acquired);
    EXPECT_TRUE((*a)->LeaderLeaseHealthy());
    EXPECT_LE((*a)->ServeUntil(), Clock::now() + 3100ms);

    EXPECT_EQ((*b)->ReadLeaderAddress(),
              std::optional<std::string>(config_a.local_address));
    // The leader key is the existing HA's master_view, which HA-aware
    // clients follow.
    auto client = CreateLeaderCoordinator(
        HABackendSpec{.type = HABackendType::ETCD,
                      .connstring = EtcdEndpoints(),
                      .cluster_namespace = config_a.cluster_id});
    ASSERT_TRUE(client.has_value());
    auto view = (*client)->ReadCurrentView();
    ASSERT_TRUE(view.has_value());
    ASSERT_TRUE(view->has_value());
    EXPECT_EQ((*view)->leader_address, config_a.local_address);

    auto contended = (*b)->TryAcquireLeadership(config_b.local_address);
    ASSERT_TRUE(contended.has_value());
    EXPECT_FALSE(*contended);

    // The serve deadline keeps being refreshed beyond D and the 4s lease.
    std::this_thread::sleep_for(4500ms);
    EXPECT_TRUE((*a)->LeaderLeaseHealthy());

    (*a)->ReleaseLeadership();
    EXPECT_FALSE((*a)->LeaderLeaseHealthy());
    ASSERT_TRUE(WaitFor(
        [&] {
            auto retry = (*b)->TryAcquireLeadership(config_b.local_address);
            return retry.has_value() && *retry;
        },
        2s));
    (*b)->ReleaseLeadership();

    (*b)->StopPresence();
    EXPECT_FALSE((*b)->PresenceRegisteredFor().has_value());
    EXPECT_TRUE(WaitFor([&] {
        auto peers = (*a)->ListPeers();
        return peers.has_value() && peers->empty();
    }));
    (*a)->StopPresence();
}

// Resetting the shared etcd store client (the existing HA's coordinator does
// it on errors) cancels every keepalive in the process. Leadership loss must be
// reported, and the presence key must be kept alive.
// A master restarted after a crash finds the presence key of its previous
// process, which lives until that process's lease expires. Registration must
// wait for it rather than fail (the master would exit). The previous lease is
// one second longer than the presence TTL here, so a registration that kept
// one lease while waiting would always see it expire first.
TEST(SimpleHAElectionEtcdTest, PresenceWaitsForThePreviousProcessKey) {
    auto [config_a, config_b] =
        MakeEtcdConfigs(UniqueCluster("simple_ha_presence_restart_test"));
    auto a = MakeSimpleHAElectionBackend(config_a);
    if (!a || EtcdHelper::ConnectToEtcdStoreClient(EtcdEndpoints()) !=
                  ErrorCode::OK) {
        GTEST_SKIP() << "etcd is not available at " << EtcdEndpoints();
    }
    const std::string key = SimpleHAEtcdPresence::MakeKey(
        config_a.cluster_id, config_a.local_address);
    const int presence_ttl_s =
        SimpleHAEtcdPresence::LeaseTtlSeconds(config_a.presence_ttl_ms());
    EtcdLeaseId old_lease = 0;
    ASSERT_EQ(EtcdHelper::GrantLease(presence_ttl_s + 1, old_lease),
              ErrorCode::OK);
    EtcdRevisionId revision = 0;
    ASSERT_EQ(EtcdHelper::CreateWithLease(
                  key.c_str(), key.size(), config_a.local_address.c_str(),
                  config_a.local_address.size(), old_lease, revision),
              ErrorCode::OK);

    const auto start = Clock::now();
    EXPECT_EQ((*a)->EnsurePresence(), ErrorCode::OK);
    // Registered once the previous key was gone.
    EXPECT_GE(Clock::now() - start, std::chrono::seconds(presence_ttl_s));
    EXPECT_TRUE((*a)->PresenceHealthy());
    (*a)->StopPresence();
}

TEST(SimpleHAElectionEtcdTest, PresenceSurvivesStoreClientReset) {
    auto [config_a, config_b] =
        MakeEtcdConfigs(UniqueCluster("simple_ha_presence_reset_test"));
    auto a = MakeSimpleHAElectionBackend(config_a);
    auto b = MakeSimpleHAElectionBackend(config_b);
    if (!a || !b) {
        GTEST_SKIP() << "etcd is not available at " << EtcdEndpoints();
    }
    ASSERT_EQ((*a)->EnsurePresence(), ErrorCode::OK);
    ASSERT_EQ((*b)->EnsurePresence(), ErrorCode::OK);
    ASSERT_TRUE(
        (*a)->TryAcquireLeadership(config_a.local_address).value_or(false));

    ASSERT_EQ(EtcdHelper::ResetEtcdStoreClient(EtcdEndpoints()), ErrorCode::OK);
    EXPECT_TRUE(WaitFor([&] { return !(*a)->LeaderLeaseHealthy(); }, 3s));

    // The presence TTL is 2s; the key must outlive it.
    std::this_thread::sleep_for(3500ms);
    auto peers = (*b)->ListPeers();
    ASSERT_TRUE(peers.has_value());
    ASSERT_EQ(peers->size(), 1u);
    EXPECT_EQ(peers->front().address, config_a.local_address);
    EXPECT_TRUE((*a)->PresenceHealthy());
    // The same key was kept, so its age runs on: a client reset does not
    // delay a campaign.
    auto registered_for = (*a)->PresenceRegisteredFor();
    ASSERT_TRUE(registered_for.has_value());
    EXPECT_GE(*registered_for, 3500ms);

    (*a)->ReleaseLeadership();
    (*a)->StopPresence();
    (*b)->StopPresence();
}
#endif

}  // namespace
}  // namespace mooncake::ha::simple_ha
