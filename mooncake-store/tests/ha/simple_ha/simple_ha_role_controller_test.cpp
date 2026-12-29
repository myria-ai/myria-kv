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

#include <gtest/gtest.h>

#include <atomic>
#include <chrono>
#include <condition_variable>
#include <functional>
#include <memory>
#include <mutex>
#include <optional>
#include <stdexcept>
#include <string>
#include <thread>
#include <vector>

#include "forwarding_record_store.h"
#include "ha/simple_ha/simple_ha_metrics.h"
#include "ha/simple_ha/simple_ha_sync_gate.h"

namespace mooncake::ha::simple_ha {
namespace {

using namespace std::chrono_literals;

bool WaitFor(const std::function<bool()>& predicate,
             std::chrono::milliseconds timeout = 2s) {
    const auto deadline = std::chrono::steady_clock::now() + timeout;
    while (std::chrono::steady_clock::now() < deadline) {
        if (predicate()) {
            return true;
        }
        std::this_thread::sleep_for(2ms);
    }
    return predicate();
}

class FakeElection : public SimpleHAElectionBackend {
   public:
    ErrorCode EnsurePresence() override { return ErrorCode::OK; }
    void StopPresence() override {}
    bool PresenceHealthy() const override { return true; }
    std::optional<std::chrono::milliseconds> PresenceRegisteredFor()
        const override {
        std::lock_guard<std::mutex> lock(mutex_);
        if (!presence_registered_at_.has_value()) {
            return std::nullopt;
        }
        return std::chrono::duration_cast<std::chrono::milliseconds>(
            std::chrono::steady_clock::now() - *presence_registered_at_);
    }
    // The peer "peer:50051", replication endpoint "peer:50052", while its
    // presence key exists.
    tl::expected<std::vector<SimpleHAPeerPresence>, ErrorCode> ListPeers()
        const override {
        std::lock_guard<std::mutex> lock(mutex_);
        if (presence_unknown_) {
            return tl::make_unexpected(ErrorCode::UNAVAILABLE_IN_CURRENT_MODE);
        }
        if (!peer_presence_) {
            return std::vector<SimpleHAPeerPresence>{};
        }
        return std::vector<SimpleHAPeerPresence>{
            {.address = "peer:50051", .replication_address = "peer:50052"}};
    }

    tl::expected<bool, ErrorCode> TryAcquireLeadership(
        const std::string& local_address) override {
        std::lock_guard<std::mutex> lock(mutex_);
        ++acquire_calls_;
        if (!acquire_result_) {
            return false;
        }
        leader_address_ = local_address;
        return true;
    }
    void ReleaseLeadership() override {
        std::lock_guard<std::mutex> lock(mutex_);
        ++release_calls_;
        leader_address_.reset();
    }
    bool LeaderLeaseHealthy() const override {
        std::lock_guard<std::mutex> lock(mutex_);
        return lease_healthy_;
    }
    std::chrono::steady_clock::time_point ServeUntil() const override {
        std::lock_guard<std::mutex> lock(mutex_);
        return serve_until_;
    }
    std::optional<std::string> ReadLeaderAddress() const override {
        std::lock_guard<std::mutex> lock(mutex_);
        return leader_address_;
    }
    // Waits like the coordinator's view watch once EnableWatch() was called.
    bool WaitForLeaderChange(const std::optional<MasterView>& known,
                             std::chrono::milliseconds timeout) override {
        std::unique_lock<std::mutex> lock(mutex_);
        if (!watch_) {
            return false;
        }
        const std::optional<std::string> known_address =
            known ? std::optional<std::string>(known->leader_address)
                  : std::nullopt;
        cv_.wait_for(lock, timeout,
                     [&] { return leader_address_ != known_address; });
        return true;
    }

    void EnableWatch() {
        std::lock_guard<std::mutex> lock(mutex_);
        watch_ = true;
    }
    void SetLeaderAddress(std::optional<std::string> address) {
        {
            std::lock_guard<std::mutex> lock(mutex_);
            leader_address_ = std::move(address);
        }
        cv_.notify_all();
    }
    void SetPeerPresence(bool value) {
        std::lock_guard<std::mutex> lock(mutex_);
        peer_presence_ = value;
    }
    // When this node's presence key was registered; nullopt: it has none.
    void SetPresenceRegisteredAt(
        std::optional<std::chrono::steady_clock::time_point> at) {
        std::lock_guard<std::mutex> lock(mutex_);
        presence_registered_at_ = at;
    }
    // Presence cannot be read, e.g. etcd does not answer.
    void SetPresenceUnknown(bool value) {
        std::lock_guard<std::mutex> lock(mutex_);
        presence_unknown_ = value;
    }
    void SetAcquireResult(bool value) {
        std::lock_guard<std::mutex> lock(mutex_);
        acquire_result_ = value;
    }
    void SetLeaseHealthy(bool value) {
        std::lock_guard<std::mutex> lock(mutex_);
        lease_healthy_ = value;
    }
    void SetServeUntil(std::chrono::steady_clock::time_point value) {
        std::lock_guard<std::mutex> lock(mutex_);
        serve_until_ = value;
    }
    int acquire_calls() const {
        std::lock_guard<std::mutex> lock(mutex_);
        return acquire_calls_;
    }
    int release_calls() const {
        std::lock_guard<std::mutex> lock(mutex_);
        return release_calls_;
    }

   private:
    mutable std::mutex mutex_;
    std::condition_variable cv_;
    bool watch_{false};
    // The peer is alive unless a test removes its presence key: without it
    // the controller does not probe.
    bool peer_presence_{true};
    bool presence_unknown_{false};
    // This node's presence key exists long enough to campaign unless a test
    // registers it later.
    std::optional<std::chrono::steady_clock::time_point>
        presence_registered_at_{std::chrono::steady_clock::now() - 1h};
    bool acquire_result_{true};
    bool lease_healthy_{true};
    std::chrono::steady_clock::time_point serve_until_{
        std::chrono::steady_clock::now() + 5s};
    std::optional<std::string> leader_address_;
    int acquire_calls_{0};
    int release_calls_{0};
};

class RoleControllerTest : public ::testing::Test {
   protected:
    struct Hooks {
        std::atomic<int> serve_calls{0};
        std::atomic<int> standby_calls{0};
        std::atomic<bool> last_degraded{false};
        std::mutex mutex;
        IncarnationId last_incarnation;
        // Leader addresses reported through on_leader_view; empty = none.
        std::vector<std::string> views;
        std::vector<MasterRuntimeState> runtime_states;
        // Optional extra work in on_serve (a slow restore) and on_ready.
        std::function<void()> on_serve;
        std::function<void()> on_ready;
        std::function<bool()> is_peer_caught_up;
        // Replication endpoints the probes went to.
        std::vector<std::string> probed;
    };

    SimpleHAConfig MakeConfig() {
        SimpleHAConfig config;
        config.local_address = "local:50051";
        config.lease_ttl_ms = 4000;
        config.keepalive_interval_ms = 1000;
        config.serve_deadline_ms = 3100;
        config.probe_timeout_ms = 10;
        config.probe_attempts = 2;
        config.presence_max_wait_ms = 0;
        return config;
    }

    // The probe answers for the peer; the endpoint it was asked for is
    // recorded in hooks->probed.
    using PeerProbe =
        std::function<tl::expected<SimpleHAProbeState, std::string>()>;

    std::unique_ptr<SimpleHARoleController> MakeController(
        LocalCheckpoint& checkpoint, std::shared_ptr<FakeElection> election,
        PeerProbe probe, std::shared_ptr<Hooks> hooks, SimpleHAConfig config) {
        SimpleHARoleController::ProbeFn probe_fn;
        if (probe) {
            probe_fn = [probe = std::move(probe),
                        hooks](const std::string& replication_address) {
                {
                    std::lock_guard<std::mutex> lock(hooks->mutex);
                    hooks->probed.push_back(replication_address);
                }
                return probe();
            };
        }
        SimpleHARoleController::Callbacks callbacks;
        callbacks.on_serve = [hooks](const IncarnationId& incarnation,
                                     bool degraded) {
            {
                std::lock_guard<std::mutex> lock(hooks->mutex);
                hooks->last_incarnation = incarnation;
            }
            hooks->last_degraded.store(degraded);
            hooks->serve_calls.fetch_add(1);
            if (hooks->on_serve) {
                hooks->on_serve();
            }
        };
        callbacks.on_ready = [hooks] {
            if (hooks->on_ready) {
                hooks->on_ready();
            }
        };
        callbacks.on_standby = [hooks] {
            hooks->standby_calls.fetch_add(1);
        };
        callbacks.on_leader_view =
            [hooks](const std::optional<MasterView>& view) {
                std::lock_guard<std::mutex> lock(hooks->mutex);
                hooks->views.push_back(view ? view->leader_address : "");
            };
        callbacks.on_runtime_state = [hooks](MasterRuntimeState state) {
            std::lock_guard<std::mutex> lock(hooks->mutex);
            hooks->runtime_states.push_back(state);
        };
        if (hooks->is_peer_caught_up) {
            callbacks.is_peer_caught_up = hooks->is_peer_caught_up;
        }
        return std::make_unique<SimpleHARoleController>(
            config, checkpoint, std::move(election), std::move(probe_fn),
            std::move(callbacks));
    }

    static SimpleHAProbeState Probe(bool has_data, WalSeq applied,
                                    IncarnationId incarnation) {
        SimpleHAProbeState state;
        state.has_data = has_data;
        state.key_count = has_data ? 1 : 0;
        state.applied_seq = applied;
        state.incarnation = std::move(incarnation);
        return state;
    }

    static ObjectRecord MakeRecord() {
        ObjectRecord record;
        record.tenant_id = TenantId::Default();
        record.key = "key";
        record.size = 1;
        return record;
    }

    // A non-empty local checkpoint at applied 10 of incarnation inc-1.
    static void SeedLocal(LocalCheckpoint& checkpoint) {
        checkpoint.SetIncarnation("inc-1");
        ASSERT_TRUE(checkpoint.SetApplied(10));
        checkpoint.UpsertObject(MakeRecord());
    }

    // What the standby sync controller leaves behind after a full merge of
    // the leader's checkpoint and a WAL pull that caught up.
    static void CompleteSyncFrom(LocalCheckpoint& checkpoint,
                                 const IncarnationId& incarnation,
                                 WalSeq base_seq) {
        checkpoint.BeginMerge(incarnation, base_seq);
        ASSERT_TRUE(checkpoint.MergeObject(MakeRecord()));
        ASSERT_TRUE(checkpoint.MarkMergeInstalled());
        ASSERT_TRUE(checkpoint.CompleteMerge());
        checkpoint.NoteWalProgress(base_seq);
        ASSERT_TRUE(checkpoint.wal_caught_up());
    }
};

TEST_F(RoleControllerTest, ServesWhenPeerBehindSameIncarnation) {
    LocalCheckpoint checkpoint;
    checkpoint.SetIncarnation("inc-1");
    ASSERT_TRUE(checkpoint.SetApplied(10));
    ObjectRecord record;
    record.tenant_id = TenantId::Default();
    record.key = "key";
    record.size = 1;
    checkpoint.UpsertObject(record);

    auto election = std::make_shared<FakeElection>();
    auto hooks = std::make_shared<Hooks>();
    auto controller = MakeController(
        checkpoint, election,
        [this] {
            return tl::expected<SimpleHAProbeState, std::string>(
                Probe(true, 9, "inc-1"));
        },
        hooks, MakeConfig());

    ASSERT_TRUE(controller->Start());
    ASSERT_TRUE(WaitFor([&] { return hooks->serve_calls.load() == 1; }));
    EXPECT_EQ(controller->role(), Role::kLeader);
    EXPECT_TRUE(controller->Snapshot().ready);
    EXPECT_FALSE(hooks->last_degraded.load());
    {
        std::lock_guard<std::mutex> lock(hooks->mutex);
        EXPECT_FALSE(hooks->last_incarnation.empty());
        EXPECT_NE(hooks->last_incarnation, "inc-1");
    }
    controller->Stop();
}

TEST_F(RoleControllerTest, RetriesInterruptedInstallBeforeCampaigning) {
    class FailingCleanupStore : public test::ForwardingRecordStore {
       public:
        using ForwardingRecordStore::ForwardingRecordStore;
        ResidualCounts EraseResiduals(const ParallelRunner& run) override {
            if (fail.load()) {
                EraseObject(TenantId::Default(), "residual");
                ++failures;
                throw std::runtime_error("cleanup unavailable");
            }
            return ForwardingRecordStore::EraseResiduals(run);
        }
        std::atomic<bool> fail{true};
        std::atomic<unsigned> failures{0};
    };
    auto store = std::make_unique<FailingCleanupStore>(MakeDataRecordStore());
    auto* fault = store.get();
    LocalCheckpoint checkpoint(std::move(store));
    SeedLocal(checkpoint);
    auto residual = MakeRecord();
    residual.key = "residual";
    checkpoint.UpsertObject(std::move(residual));
    checkpoint.BeginMerge("peer", 20);
    ASSERT_TRUE(checkpoint.MergeObject(MakeRecord()));
    ASSERT_TRUE(checkpoint.MarkMergeInstalled());
    ASSERT_THROW(checkpoint.EraseResiduals(), std::runtime_error);
    EXPECT_FALSE(checkpoint.FindObject(TenantId::Default(), "residual"));

    SimpleHASyncGate gate;
    EXPECT_NO_THROW(gate.Halt([&] { checkpoint.AbortMerge(); }));
    ASSERT_THROW(checkpoint.BeginMerge("next", 30), std::runtime_error);
    const auto failures = fault->failures.load();

    // With no peer and eligible presence, this node would otherwise fail open.
    auto election = std::make_shared<FakeElection>();
    election->SetPeerPresence(false);
    auto hooks = std::make_shared<Hooks>();
    auto controller =
        MakeController(checkpoint, election, {}, hooks, MakeConfig());
    ASSERT_TRUE(controller->Start());
    ASSERT_TRUE(WaitFor([&] { return fault->failures >= failures + 2; }));
    EXPECT_EQ(election->acquire_calls(), 0);
    EXPECT_EQ(hooks->serve_calls.load(), 0);
    EXPECT_FALSE(controller->Snapshot().ready);
    EXPECT_FALSE(checkpoint.merge_complete());
    EXPECT_EQ(checkpoint.applied_seq(), 10u);
    EXPECT_EQ(checkpoint.incarnation(), "inc-1");

    fault->fail.store(false);
    ASSERT_TRUE(WaitFor([&] { return controller->Snapshot().ready; }));
    EXPECT_EQ(hooks->serve_calls.load(), 1);
    EXPECT_TRUE(checkpoint.merge_complete());
    EXPECT_EQ(checkpoint.applied_seq(), 20u);
    EXPECT_EQ(checkpoint.incarnation(), "peer");
    EXPECT_EQ(checkpoint.ObjectCount(), 1u);
    controller->Stop();
}

TEST_F(RoleControllerTest, ResignsWhenPeerAheadSameIncarnation) {
    LocalCheckpoint checkpoint;
    checkpoint.SetIncarnation("inc-1");
    ASSERT_TRUE(checkpoint.SetApplied(10));
    ObjectRecord record;
    record.tenant_id = TenantId::Default();
    record.key = "key";
    record.size = 1;
    checkpoint.UpsertObject(record);

    auto election = std::make_shared<FakeElection>();
    election->SetPeerPresence(true);
    auto hooks = std::make_shared<Hooks>();
    auto controller = MakeController(
        checkpoint, election,
        [this] {
            return tl::expected<SimpleHAProbeState, std::string>(
                Probe(true, 11, "inc-1"));
        },
        hooks, MakeConfig());

    const int64_t resigns_before =
        SimpleHAMetrics::instance().resigns_total.value();
    ASSERT_TRUE(controller->Start());
    EXPECT_TRUE(WaitFor([&] { return election->release_calls() > 0; }));
    EXPECT_EQ(controller->role(), Role::kStandby);
    EXPECT_EQ(hooks->serve_calls.load(), 0);
    controller->Stop();
    EXPECT_EQ(
        SimpleHAMetrics::instance().resigns_total.value() - resigns_before, 1);
}

TEST_F(RoleControllerTest,
       EmptyLocalResignsWhenPeerHasDataDifferentIncarnation) {
    LocalCheckpoint checkpoint;
    auto election = std::make_shared<FakeElection>();
    election->SetPeerPresence(true);
    auto hooks = std::make_shared<Hooks>();
    auto controller = MakeController(
        checkpoint, election,
        [this] {
            return tl::expected<SimpleHAProbeState, std::string>(
                Probe(true, 5, "peer-inc"));
        },
        hooks, MakeConfig());

    ASSERT_TRUE(controller->Start());
    EXPECT_TRUE(WaitFor([&] { return election->release_calls() > 0; }));
    EXPECT_EQ(controller->role(), Role::kStandby);
    EXPECT_EQ(hooks->serve_calls.load(), 0);
    controller->Stop();
}

TEST_F(RoleControllerTest, UnreachableLivePeerFailsOpenAfterWait) {
    LocalCheckpoint checkpoint;
    auto election = std::make_shared<FakeElection>();
    election->SetPeerPresence(true);
    auto hooks = std::make_shared<Hooks>();
    auto config = MakeConfig();
    config.presence_max_wait_ms = 50;
    auto controller = MakeController(
        checkpoint, election,
        [] {
            return tl::expected<SimpleHAProbeState, std::string>(
                tl::make_unexpected(std::string("unreachable")));
        },
        hooks, config);

    ASSERT_TRUE(controller->Start());
    ASSERT_TRUE(WaitFor([&] { return hooks->serve_calls.load() == 1; }));
    EXPECT_TRUE(hooks->last_degraded.load());
    EXPECT_EQ(controller->role(), Role::kLeader);
    controller->Stop();
}

TEST_F(RoleControllerTest, MissingPresenceFailsOpenEmptyStart) {
    LocalCheckpoint checkpoint;
    auto election = std::make_shared<FakeElection>();
    election->SetPeerPresence(false);
    auto hooks = std::make_shared<Hooks>();
    auto controller = MakeController(
        checkpoint, election,
        [] {
            return tl::expected<SimpleHAProbeState, std::string>(
                tl::make_unexpected(std::string("unreachable")));
        },
        hooks, MakeConfig());

    ASSERT_TRUE(controller->Start());
    ASSERT_TRUE(WaitFor([&] { return hooks->serve_calls.load() == 1; }));
    EXPECT_TRUE(hooks->last_degraded.load());
    controller->Stop();
}

// The peer is found through its presence key: without it the node does not
// probe, even a peer with newer records, and fails open with its own.
TEST_F(RoleControllerTest, NoPresenceKeySkipsTheProbe) {
    LocalCheckpoint checkpoint;
    SeedLocal(checkpoint);
    auto election = std::make_shared<FakeElection>();
    election->SetPeerPresence(false);
    auto hooks = std::make_shared<Hooks>();
    auto controller = MakeController(
        checkpoint, election,
        [this] {
            return tl::expected<SimpleHAProbeState, std::string>(
                Probe(true, 11, "inc-1"));
        },
        hooks, MakeConfig());

    ASSERT_TRUE(controller->Start());
    ASSERT_TRUE(WaitFor([&] { return hooks->serve_calls.load() == 1; }));
    EXPECT_TRUE(hooks->last_degraded.load());
    {
        std::lock_guard<std::mutex> lock(hooks->mutex);
        EXPECT_TRUE(hooks->probed.empty());
    }
    controller->Stop();
}

// The probe goes to the replication endpoint the peer's presence key names.
TEST_F(RoleControllerTest, ProbesThePeerAtItsPresenceEndpoint) {
    LocalCheckpoint checkpoint;
    auto election = std::make_shared<FakeElection>();
    auto hooks = std::make_shared<Hooks>();
    auto controller = MakeController(
        checkpoint, election,
        [this] {
            return tl::expected<SimpleHAProbeState, std::string>(
                Probe(false, 0, "peer-inc"));
        },
        hooks, MakeConfig());

    ASSERT_TRUE(controller->Start());
    ASSERT_TRUE(WaitFor([&] { return hooks->serve_calls.load() == 1; }));
    {
        std::lock_guard<std::mutex> lock(hooks->mutex);
        ASSERT_FALSE(hooks->probed.empty());
        EXPECT_EQ(hooks->probed.front(), "peer:50052");
    }
    controller->Stop();
}

// A node campaigns only once its own presence key has existed for one
// presence TTL, so after an etcd outage the peer's key, registered again
// meanwhile, is seen and the peer probed (design note 04).
TEST_F(RoleControllerTest, CampaignsOnlyAfterItsPresenceKeyLastedOneTtl) {
    LocalCheckpoint checkpoint;
    auto election = std::make_shared<FakeElection>();
    election->SetPresenceRegisteredAt(std::nullopt);
    auto hooks = std::make_shared<Hooks>();
    auto config = MakeConfig();
    config.lease_ttl_ms = 2000;  // presence TTL 1000ms
    auto controller = MakeController(
        checkpoint, election,
        [this] {
            return tl::expected<SimpleHAProbeState, std::string>(
                Probe(false, 0, "peer-inc"));
        },
        hooks, config);

    ASSERT_TRUE(controller->Start());
    std::this_thread::sleep_for(300ms);
    EXPECT_EQ(election->acquire_calls(), 0);

    const auto registered = std::chrono::steady_clock::now();
    election->SetPresenceRegisteredAt(registered);
    ASSERT_TRUE(WaitFor([&] { return election->acquire_calls() > 0; }, 3s));
    const auto waited = std::chrono::steady_clock::now() - registered;
    EXPECT_GE(waited, 1000ms);
    // It campaigns as soon as the key is old enough, not a pass later.
    EXPECT_LT(waited, 1500ms);
    ASSERT_TRUE(WaitFor([&] { return hooks->serve_calls.load() == 1; }));
    controller->Stop();
}

TEST_F(RoleControllerTest, LeaseLossStopsServingAndBecomesStandby) {
    LocalCheckpoint checkpoint;
    checkpoint.SetIncarnation("inc-1");
    ASSERT_TRUE(checkpoint.SetApplied(1));
    ObjectRecord record;
    record.tenant_id = TenantId::Default();
    record.key = "key";
    record.size = 1;
    checkpoint.UpsertObject(record);

    auto election = std::make_shared<FakeElection>();
    auto hooks = std::make_shared<Hooks>();
    auto controller = MakeController(
        checkpoint, election,
        [this] {
            return tl::expected<SimpleHAProbeState, std::string>(
                Probe(false, 0, "peer-inc"));
        },
        hooks, MakeConfig());

    ASSERT_TRUE(controller->Start());
    ASSERT_TRUE(WaitFor([&] { return hooks->serve_calls.load() == 1; }));
    election->SetLeaseHealthy(false);
    election->SetAcquireResult(false);
    EXPECT_TRUE(WaitFor([&] { return hooks->standby_calls.load() > 0; }));
    EXPECT_EQ(controller->role(), Role::kStandby);
    EXPECT_FALSE(controller->Snapshot().ready);
    controller->Stop();
}

TEST_F(RoleControllerTest, DoesNotCampaignWhileLeaderKeyExists) {
    LocalCheckpoint checkpoint;
    auto election = std::make_shared<FakeElection>();
    election->SetLeaderAddress("peer:50051");
    election->SetAcquireResult(false);
    auto hooks = std::make_shared<Hooks>();
    auto controller = MakeController(
        checkpoint, election,
        [] {
            return tl::expected<SimpleHAProbeState, std::string>(
                tl::make_unexpected(std::string("not probed")));
        },
        hooks, MakeConfig());

    ASSERT_TRUE(controller->Start());
    std::this_thread::sleep_for(100ms);
    EXPECT_EQ(election->acquire_calls(), 0);
    EXPECT_EQ(controller->role(), Role::kStandby);
    controller->Stop();
}

// A complete checkpoint merge whose WAL replay never caught up with the
// previous leader: promotion is allowed but degraded (mixed state).
TEST_F(RoleControllerTest, MixedStatePromotionServesDegraded) {
    LocalCheckpoint checkpoint;
    checkpoint.BeginMerge("leader-inc", 20);
    ObjectRecord record;
    record.tenant_id = TenantId::Default();
    record.key = "key";
    record.size = 1;
    ASSERT_TRUE(checkpoint.MergeObject(record));
    ASSERT_TRUE(checkpoint.MarkMergeInstalled());
    ASSERT_TRUE(checkpoint.CompleteMerge());
    ASSERT_TRUE(checkpoint.merge_complete());
    ASSERT_FALSE(checkpoint.wal_caught_up());

    auto election = std::make_shared<FakeElection>();
    auto hooks = std::make_shared<Hooks>();
    // The peer is reachable and behind, so the decision alone is a plain
    // serve; degraded comes only from the mixed state.
    auto controller = MakeController(
        checkpoint, election,
        [] {
            return tl::expected<SimpleHAProbeState, std::string>(
                Probe(true, 5, "leader-inc"));
        },
        hooks, MakeConfig());

    ASSERT_TRUE(controller->Start());
    ASSERT_TRUE(WaitFor([&] { return hooks->serve_calls.load() == 1; }));
    EXPECT_TRUE(hooks->last_degraded.load());
    EXPECT_TRUE(controller->Snapshot().degraded);
    EXPECT_EQ(controller->mixed_state_promotions(), 1u);
    EXPECT_EQ(controller->degraded_promotions(), 1u);
    controller->Stop();
}

TEST_F(RoleControllerTest, CaughtUpCheckpointPromotesWithoutMixedState) {
    LocalCheckpoint checkpoint;
    checkpoint.BeginMerge("leader-inc", 20);
    ObjectRecord record;
    record.tenant_id = TenantId::Default();
    record.key = "key";
    record.size = 1;
    ASSERT_TRUE(checkpoint.MergeObject(record));
    ASSERT_TRUE(checkpoint.MarkMergeInstalled());
    ASSERT_TRUE(checkpoint.CompleteMerge());
    checkpoint.NoteWalProgress(20);
    ASSERT_TRUE(checkpoint.wal_caught_up());

    auto election = std::make_shared<FakeElection>();
    auto hooks = std::make_shared<Hooks>();
    auto controller = MakeController(
        checkpoint, election,
        [] {
            return tl::expected<SimpleHAProbeState, std::string>(
                Probe(true, 20, "leader-inc"));
        },
        hooks, MakeConfig());

    ASSERT_TRUE(controller->Start());
    ASSERT_TRUE(WaitFor([&] { return hooks->serve_calls.load() == 1; }));
    EXPECT_FALSE(hooks->last_degraded.load());
    EXPECT_EQ(controller->mixed_state_promotions(), 0u);
    EXPECT_EQ(controller->degraded_promotions(), 0u);
    controller->Stop();
}

// A standby whose checkpoint merge was interrupted, for example because the
// leader stopped serving in the middle of a full sync, resigns to a
// reachable peer that has records instead of serving its partial copy; the
// peer would otherwise drop its extra records after merging this node's
// checkpoint (design note 04).
TEST_F(RoleControllerTest, IncompleteMergeResignsToPeerWithRecords) {
    LocalCheckpoint checkpoint;
    checkpoint.BeginMerge("leader-inc", 20);
    ASSERT_TRUE(checkpoint.MergeObject(MakeRecord()));
    ASSERT_TRUE(checkpoint.AbortMerge());
    ASSERT_FALSE(checkpoint.merge_complete());

    auto election = std::make_shared<FakeElection>();
    election->SetPeerPresence(true);
    auto hooks = std::make_shared<Hooks>();
    auto controller = MakeController(
        checkpoint, election,
        [this] {
            return tl::expected<SimpleHAProbeState, std::string>(
                Probe(true, 30, "leader-inc"));
        },
        hooks, MakeConfig());

    ASSERT_TRUE(controller->Start());
    ASSERT_TRUE(WaitFor([&] { return election->release_calls() > 0; }));
    EXPECT_EQ(controller->role(), Role::kStandby);
    EXPECT_EQ(hooks->serve_calls.load(), 0);
    controller->Stop();
}

// With an empty peer the partial copy is the best data left: serve degraded.
TEST_F(RoleControllerTest, IncompleteMergeServesDegradedWithEmptyPeer) {
    LocalCheckpoint checkpoint;
    checkpoint.BeginMerge("leader-inc", 20);
    ASSERT_TRUE(checkpoint.MergeObject(MakeRecord()));
    ASSERT_TRUE(checkpoint.AbortMerge());

    auto election = std::make_shared<FakeElection>();
    election->SetPeerPresence(true);
    auto hooks = std::make_shared<Hooks>();
    auto controller = MakeController(
        checkpoint, election,
        [this] {
            return tl::expected<SimpleHAProbeState, std::string>(
                Probe(false, 0, ""));
        },
        hooks, MakeConfig());

    ASSERT_TRUE(controller->Start());
    ASSERT_TRUE(WaitFor([&] { return hooks->serve_calls.load() == 1; }));
    EXPECT_TRUE(hooks->last_degraded.load());
    EXPECT_EQ(controller->role(), Role::kLeader);
    controller->Stop();
}

// When presence cannot be read (etcd does not answer) the peer is treated as
// alive and the wait is bounded by simple_ha_presence_max_wait_ms; after it
// the node fails open instead of re-campaigning forever.
TEST_F(RoleControllerTest, UnknownPresenceWaitsThenFailsOpen) {
    LocalCheckpoint checkpoint;
    auto election = std::make_shared<FakeElection>();
    election->SetPresenceUnknown(true);
    auto hooks = std::make_shared<Hooks>();
    auto config = MakeConfig();
    config.presence_max_wait_ms = 100;
    auto controller = MakeController(
        checkpoint, election,
        [] {
            return tl::expected<SimpleHAProbeState, std::string>(
                tl::make_unexpected(std::string("unreachable")));
        },
        hooks, config);

    const auto start = std::chrono::steady_clock::now();
    ASSERT_TRUE(controller->Start());
    ASSERT_TRUE(WaitFor([&] { return hooks->serve_calls.load() == 1; }));
    EXPECT_GE(std::chrono::steady_clock::now() - start, 100ms);
    EXPECT_TRUE(hooks->last_degraded.load());
    EXPECT_EQ(election->acquire_calls(), 1);
    controller->Stop();
}

// After resigning, the node waits for the peer to take over. A live peer
// (its presence key exists) that never does bounds the wait by the presence
// cap: the node campaigns again, and resigns again to the reachable peer
// with newer records (design note 04, resign step 3).
TEST_F(RoleControllerTest, ResignWaitIsBoundedByPresenceCap) {
    LocalCheckpoint checkpoint;
    checkpoint.SetIncarnation("inc-1");
    ASSERT_TRUE(checkpoint.SetApplied(10));
    ObjectRecord record;
    record.tenant_id = TenantId::Default();
    record.key = "key";
    record.size = 1;
    checkpoint.UpsertObject(record);

    auto election = std::make_shared<FakeElection>();
    auto hooks = std::make_shared<Hooks>();
    auto config = MakeConfig();
    config.presence_max_wait_ms = 100;
    auto controller = MakeController(
        checkpoint, election,
        [this] {
            return tl::expected<SimpleHAProbeState, std::string>(
                Probe(true, 11, "inc-1"));
        },
        hooks, config);

    ASSERT_TRUE(controller->Start());
    ASSERT_TRUE(WaitFor([&] { return election->release_calls() > 0; }));
    EXPECT_TRUE(WaitFor([&] { return election->acquire_calls() >= 2; }));
    EXPECT_EQ(hooks->serve_calls.load(), 0);
    controller->Stop();
}

// After resigning, the node follows the peer's new term. If that leader key
// disappears while the peer is alive and this node has not re-synced yet, it
// does not take leadership back; it campaigns again once the merge is
// complete and the WAL has caught up (design note 04, resign step 4).
TEST_F(RoleControllerTest, ResignWaitsForResyncBeforeCampaigningAgain) {
    LocalCheckpoint checkpoint;
    SeedLocal(checkpoint);
    auto election = std::make_shared<FakeElection>();
    election->SetPeerPresence(true);
    auto hooks = std::make_shared<Hooks>();
    auto controller = MakeController(
        checkpoint, election,
        [this] {
            return tl::expected<SimpleHAProbeState, std::string>(
                Probe(true, 11, "inc-1"));
        },
        hooks, MakeConfig());

    ASSERT_TRUE(controller->Start());
    ASSERT_TRUE(WaitFor([&] { return election->release_calls() > 0; }));
    election->SetLeaderAddress("peer:50051");
    std::this_thread::sleep_for(150ms);
    election->SetLeaderAddress(std::nullopt);
    std::this_thread::sleep_for(300ms);
    EXPECT_EQ(election->acquire_calls(), 1);

    CompleteSyncFrom(checkpoint, "peer-term", 20);
    EXPECT_TRUE(WaitFor([&] { return election->acquire_calls() >= 2; }));
    controller->Stop();
}

// A peer that dies before this node re-synced no longer holds it back: once
// the peer's presence key is gone, the node campaigns and fails open on its
// local checkpoint.
TEST_F(RoleControllerTest, PeerGoneBeforeResyncAllowsCampaign) {
    LocalCheckpoint checkpoint;
    SeedLocal(checkpoint);
    auto election = std::make_shared<FakeElection>();
    election->SetPeerPresence(true);
    auto hooks = std::make_shared<Hooks>();
    auto peer_alive = std::make_shared<std::atomic<bool>>(true);
    auto controller = MakeController(
        checkpoint, election,
        [this, peer_alive]() -> tl::expected<SimpleHAProbeState, std::string> {
            if (!peer_alive->load()) {
                return tl::make_unexpected(std::string("unreachable"));
            }
            return Probe(true, 11, "inc-1");
        },
        hooks, MakeConfig());

    ASSERT_TRUE(controller->Start());
    ASSERT_TRUE(WaitFor([&] { return election->release_calls() > 0; }));
    election->SetLeaderAddress("peer:50051");
    std::this_thread::sleep_for(150ms);
    peer_alive->store(false);
    election->SetPeerPresence(false);
    election->SetLeaderAddress(std::nullopt);

    ASSERT_TRUE(WaitFor([&] { return hooks->serve_calls.load() == 1; }));
    EXPECT_TRUE(hooks->last_degraded.load());
    EXPECT_EQ(controller->role(), Role::kLeader);
    controller->Stop();
}

// The peer this node resigned to restarts before this node re-synced: its
// presence key never lapses and it comes back empty, so it would resign to
// this node in turn. This node must stop waiting instead of leaving both
// nodes waiting for each other.
TEST_F(RoleControllerTest, PeerRestartedEmptyEndsResignWait) {
    LocalCheckpoint checkpoint;
    SeedLocal(checkpoint);
    auto election = std::make_shared<FakeElection>();
    election->SetPeerPresence(true);
    auto hooks = std::make_shared<Hooks>();
    auto peer_restarted = std::make_shared<std::atomic<bool>>(false);
    auto controller = MakeController(
        checkpoint, election,
        [this, peer_restarted] {
            return tl::expected<SimpleHAProbeState, std::string>(
                peer_restarted->load() ? Probe(false, 0, "")
                                       : Probe(true, 11, "inc-1"));
        },
        hooks, MakeConfig());

    ASSERT_TRUE(controller->Start());
    ASSERT_TRUE(WaitFor([&] { return election->release_calls() > 0; }));
    election->SetLeaderAddress("peer:50051");
    std::this_thread::sleep_for(150ms);
    election->SetLeaderAddress(std::nullopt);
    std::this_thread::sleep_for(200ms);
    ASSERT_EQ(election->acquire_calls(), 1);

    peer_restarted->store(true);
    ASSERT_TRUE(WaitFor([&] { return hooks->serve_calls.load() == 1; }));
    EXPECT_EQ(controller->role(), Role::kLeader);
    controller->Stop();
}

// With a presence cap, the leaderless wait after a resign starts when the
// followed leader key disappears: following the peer for longer than the cap
// does not let this node campaign as soon as the key is gone.
TEST_F(RoleControllerTest, ResignWaitCapStartsWhenLeaderKeyDisappears) {
    LocalCheckpoint checkpoint;
    SeedLocal(checkpoint);
    auto election = std::make_shared<FakeElection>();
    auto hooks = std::make_shared<Hooks>();
    auto config = MakeConfig();
    config.presence_max_wait_ms = 300;
    auto controller = MakeController(
        checkpoint, election,
        [this] {
            return tl::expected<SimpleHAProbeState, std::string>(
                Probe(true, 11, "inc-1"));
        },
        hooks, config);

    ASSERT_TRUE(controller->Start());
    ASSERT_TRUE(WaitFor([&] { return election->release_calls() > 0; }));
    election->SetLeaderAddress("peer:50051");
    std::this_thread::sleep_for(500ms);
    ASSERT_EQ(election->acquire_calls(), 1);

    const auto key_lost = std::chrono::steady_clock::now();
    election->SetLeaderAddress(std::nullopt);
    ASSERT_TRUE(WaitFor([&] { return election->acquire_calls() >= 2; }));
    // The cap is re-armed on every loop pass that sees the leader key, so the
    // campaign comes at most one campaign interval (50ms) early.
    EXPECT_GE(std::chrono::steady_clock::now() - key_lost, 200ms);
    controller->Stop();
}

// A candidate waiting for an unreachable live peer gives the key up as soon
// as its lease is lost instead of waiting on without it.
TEST_F(RoleControllerTest, LeaseLostWhileWaitingForPeerReleases) {
    LocalCheckpoint checkpoint;
    auto election = std::make_shared<FakeElection>();
    election->SetPeerPresence(true);
    auto hooks = std::make_shared<Hooks>();
    auto controller = MakeController(
        checkpoint, election,
        [] {
            return tl::expected<SimpleHAProbeState, std::string>(
                tl::make_unexpected(std::string("unreachable")));
        },
        hooks, MakeConfig());

    ASSERT_TRUE(controller->Start());
    ASSERT_TRUE(WaitFor([&] { return election->acquire_calls() == 1; }));
    std::this_thread::sleep_for(100ms);
    EXPECT_EQ(election->release_calls(), 0);

    election->SetAcquireResult(false);
    election->SetLeaseHealthy(false);
    EXPECT_TRUE(WaitFor([&] { return election->release_calls() > 0; }));
    EXPECT_EQ(hooks->serve_calls.load(), 0);
    controller->Stop();
}

// A lease that ran out during the probe must not be served on.
TEST_F(RoleControllerTest, DoesNotServeWithoutHealthyLease) {
    LocalCheckpoint checkpoint;
    auto election = std::make_shared<FakeElection>();
    election->SetLeaseHealthy(false);
    auto hooks = std::make_shared<Hooks>();
    auto controller = MakeController(
        checkpoint, election,
        [this] {
            return tl::expected<SimpleHAProbeState, std::string>(
                Probe(false, 0, "peer-inc"));
        },
        hooks, MakeConfig());

    ASSERT_TRUE(controller->Start());
    ASSERT_TRUE(WaitFor([&] { return election->release_calls() > 0; }));
    election->SetAcquireResult(false);
    std::this_thread::sleep_for(50ms);
    EXPECT_EQ(hooks->serve_calls.load(), 0);
    EXPECT_FALSE(controller->Snapshot().ready);
    controller->Stop();
}

// A promotion that waits past the threshold for a live but unreachable peer
// reports it once (gauge + ERROR) and clears the gauge when the wait ends,
// here by failing open after the peer's presence key disappeared.
TEST_F(RoleControllerTest, ProbeStuckIsReportedAndCleared) {
    auto& metrics = SimpleHAMetrics::instance();
    const int64_t fail_open_before = metrics.fail_open_promotions_total.value();
    LocalCheckpoint checkpoint;
    SeedLocal(checkpoint);
    auto election = std::make_shared<FakeElection>();
    election->SetPeerPresence(true);
    auto hooks = std::make_shared<Hooks>();
    auto controller = MakeController(
        checkpoint, election,
        [] {
            return tl::expected<SimpleHAProbeState, std::string>(
                tl::make_unexpected(std::string("unreachable")));
        },
        hooks, MakeConfig());
    controller->SetProbeStuckThresholdForTesting(50ms);

    ASSERT_TRUE(controller->Start());
    ASSERT_TRUE(WaitFor([&] { return metrics.peer_probe_stuck.value() == 1; }));
    EXPECT_EQ(hooks->serve_calls.load(), 0);

    election->SetPeerPresence(false);
    ASSERT_TRUE(WaitFor([&] { return hooks->serve_calls.load() == 1; }));
    EXPECT_EQ(metrics.peer_probe_stuck.value(), 0);
    EXPECT_TRUE(hooks->last_degraded.load());
    EXPECT_EQ(metrics.fail_open_promotions_total.value() - fail_open_before, 1);
    controller->Stop();
}

// A wait shorter than the threshold reports nothing.
TEST_F(RoleControllerTest, ShortProbeWaitIsNotReportedStuck) {
    auto& metrics = SimpleHAMetrics::instance();
    LocalCheckpoint checkpoint;
    SeedLocal(checkpoint);
    auto election = std::make_shared<FakeElection>();
    election->SetPeerPresence(true);
    auto hooks = std::make_shared<Hooks>();
    auto peer_up = std::make_shared<std::atomic<bool>>(false);
    auto controller = MakeController(
        checkpoint, election,
        [this, peer_up]() -> tl::expected<SimpleHAProbeState, std::string> {
            if (!peer_up->load()) {
                return tl::make_unexpected(std::string("unreachable"));
            }
            return Probe(false, 0, "peer-inc");
        },
        hooks, MakeConfig());

    std::atomic<bool> stuck_seen{false};
    ASSERT_TRUE(controller->Start());
    for (int i = 0; i < 20; ++i) {
        stuck_seen.store(stuck_seen.load() ||
                         metrics.peer_probe_stuck.value() != 0);
        std::this_thread::sleep_for(5ms);
    }
    peer_up->store(true);
    ASSERT_TRUE(WaitFor([&] { return hooks->serve_calls.load() == 1; }));
    EXPECT_FALSE(stuck_seen.load());
    EXPECT_EQ(metrics.peer_probe_stuck.value(), 0);
    controller->Stop();
}

// The restore in on_serve takes seconds with many objects. The serve
// deadline taken when the key was won can pass meanwhile, while the backend
// keeps renewing the lease; the gate must open on the renewed deadline, or
// the new leader rejects requests until its next leader tick.
TEST_F(RoleControllerTest, SlowRestoreOpensTheGateOnTheRenewedDeadline) {
    LocalCheckpoint checkpoint;
    SeedLocal(checkpoint);
    auto election = std::make_shared<FakeElection>();
    election->SetServeUntil(std::chrono::steady_clock::now() + 100ms);
    auto hooks = std::make_shared<Hooks>();
    hooks->on_serve = [election] {
        std::this_thread::sleep_for(300ms);
        election->SetServeUntil(std::chrono::steady_clock::now() + 5s);
    };
    std::unique_ptr<SimpleHARoleController> controller;
    std::mutex mutex;
    std::vector<bool> ready_when_opened;
    hooks->on_ready = [&] {
        const bool ready = controller->Snapshot().ready;
        std::lock_guard<std::mutex> lock(mutex);
        ready_when_opened.push_back(ready);
    };
    controller = MakeController(
        checkpoint, election,
        [this] {
            return tl::expected<SimpleHAProbeState, std::string>(
                Probe(false, 0, "peer-inc"));
        },
        hooks, MakeConfig());

    ASSERT_TRUE(controller->Start());
    ASSERT_TRUE(WaitFor([&] { return hooks->serve_calls.load() == 1; }));
    ASSERT_TRUE(WaitFor([&] { return controller->Snapshot().ready; }));
    // A few leader ticks: the node keeps serving its first promotion.
    std::this_thread::sleep_for(300ms);
    EXPECT_EQ(hooks->serve_calls.load(), 1);
    EXPECT_TRUE(controller->Snapshot().ready);
    controller->Stop();
    std::lock_guard<std::mutex> lock(mutex);
    EXPECT_EQ(ready_when_opened, std::vector<bool>{true});
}

// The admin plane follows the leader key: the peer's while this node is a
// standby, this node's own after a promotion, none after it stops serving.
TEST_F(RoleControllerTest, ReportsObservedLeaderViews) {
    LocalCheckpoint checkpoint;
    SeedLocal(checkpoint);
    auto election = std::make_shared<FakeElection>();
    election->SetLeaderAddress("peer:50051");
    election->SetAcquireResult(false);
    auto hooks = std::make_shared<Hooks>();
    auto controller = MakeController(
        checkpoint, election,
        [this] {
            return tl::expected<SimpleHAProbeState, std::string>(
                Probe(false, 0, "peer-inc"));
        },
        hooks, MakeConfig());
    const auto last_view = [&] {
        std::lock_guard<std::mutex> lock(hooks->mutex);
        return hooks->views.empty() ? std::string("<none reported>")
                                    : hooks->views.back();
    };

    ASSERT_TRUE(controller->Start());
    ASSERT_TRUE(WaitFor([&] { return last_view() == "peer:50051"; }));

    election->SetLeaderAddress(std::nullopt);
    election->SetAcquireResult(true);
    ASSERT_TRUE(WaitFor([&] { return hooks->serve_calls.load() == 1; }));
    EXPECT_EQ(last_view(), "local:50051");

    election->SetAcquireResult(false);
    election->SetLeaseHealthy(false);
    ASSERT_TRUE(WaitFor([&] { return hooks->standby_calls.load() > 0; }));
    EXPECT_TRUE(WaitFor([&] { return last_view().empty(); }));
    {
        // Each change is reported once.
        std::lock_guard<std::mutex> lock(hooks->mutex);
        for (size_t i = 1; i < hooks->views.size(); ++i) {
            EXPECT_NE(hooks->views[i], hooks->views[i - 1]);
        }
    }
    controller->Stop();
}

// The existing HA states on the admin plane: catching_up while the local
// checkpoint is not synced, candidate while probing the peer, serving once
// ready, and standby (synced) after stopping.
TEST_F(RoleControllerTest, ReportsRuntimeStates) {
    LocalCheckpoint checkpoint;
    checkpoint.BeginMerge("leader-inc", 20);
    ASSERT_TRUE(checkpoint.MergeObject(MakeRecord()));
    ASSERT_TRUE(checkpoint.AbortMerge());
    auto election = std::make_shared<FakeElection>();
    election->SetLeaderAddress("peer:50051");
    election->SetAcquireResult(false);
    auto hooks = std::make_shared<Hooks>();
    auto peer_up = std::make_shared<std::atomic<bool>>(false);
    auto controller = MakeController(
        checkpoint, election,
        [this, peer_up]() -> tl::expected<SimpleHAProbeState, std::string> {
            if (!peer_up->load()) {
                return tl::make_unexpected(std::string("unreachable"));
            }
            return Probe(false, 0, "");
        },
        hooks, MakeConfig());
    const auto last_state = [&] {
        std::lock_guard<std::mutex> lock(hooks->mutex);
        return hooks->runtime_states.empty()
                   ? std::optional<MasterRuntimeState>()
                   : hooks->runtime_states.back();
    };

    ASSERT_TRUE(controller->Start());
    ASSERT_TRUE(WaitFor(
        [&] { return last_state() == MasterRuntimeState::kCatchingUp; }));

    // Campaign: probing an unreachable live peer keeps the candidate state.
    election->SetPeerPresence(true);
    election->SetLeaderAddress(std::nullopt);
    election->SetAcquireResult(true);
    ASSERT_TRUE(WaitFor(
        [&] { return last_state() == MasterRuntimeState::kCandidate; }));

    peer_up->store(true);
    ASSERT_TRUE(
        WaitFor([&] { return last_state() == MasterRuntimeState::kServing; }));

    // A drained leader's records are its own WAL: synced.
    CompleteSyncFrom(checkpoint, "own-term", 30);
    election->SetAcquireResult(false);
    election->SetLeaseHealthy(false);
    EXPECT_TRUE(
        WaitFor([&] { return last_state() == MasterRuntimeState::kStandby; }));
    controller->Stop();
}

// Probe attempts start one probe timeout apart, so two probes that time out
// take two timeouts (design note 05: two probes of 200ms within the 0.5s
// promotion budget), not a timeout, a wait and another timeout.
TEST_F(RoleControllerTest, TimedOutProbesArePacedFromAttemptStart) {
    LocalCheckpoint checkpoint;
    SeedLocal(checkpoint);
    auto election = std::make_shared<FakeElection>();
    auto hooks = std::make_shared<Hooks>();
    auto config = MakeConfig();
    config.probe_timeout_ms = 200;
    auto probes = std::make_shared<std::atomic<int>>(0);
    auto controller = MakeController(
        checkpoint, election,
        [probes, election] {
            // The peer's key expires during the second probe, so the node
            // fails open right after it.
            if (probes->fetch_add(1) == 1) {
                election->SetPeerPresence(false);
            }
            std::this_thread::sleep_for(200ms);
            return tl::expected<SimpleHAProbeState, std::string>(
                tl::make_unexpected(std::string("timed out")));
        },
        hooks, config);

    const auto start = std::chrono::steady_clock::now();
    ASSERT_TRUE(controller->Start());
    ASSERT_TRUE(WaitFor([&] { return hooks->serve_calls.load() == 1; }));
    const auto elapsed = std::chrono::steady_clock::now() - start;
    EXPECT_EQ(probes->load(), 2);
    EXPECT_GE(elapsed, 400ms);
    // The pacing it replaces waited 200ms after the first timeout (600ms).
    EXPECT_LT(elapsed, 540ms);
    controller->Stop();
}

// With a backend that can wait on the leader key (the etcd watch), a
// following node campaigns as soon as the key disappears instead of on its
// next pass, which comes one campaign interval (400ms here) later.
TEST_F(RoleControllerTest, CampaignsAsSoonAsTheWatchedLeaderKeyDisappears) {
    LocalCheckpoint checkpoint;
    SeedLocal(checkpoint);
    auto election = std::make_shared<FakeElection>();
    election->EnableWatch();
    election->SetLeaderAddress("peer:50051");
    election->SetAcquireResult(false);
    auto hooks = std::make_shared<Hooks>();
    auto config = MakeConfig();
    config.probe_timeout_ms = 200;  // campaign interval 400ms
    auto controller = MakeController(
        checkpoint, election,
        [this] {
            return tl::expected<SimpleHAProbeState, std::string>(
                Probe(false, 0, "peer-inc"));
        },
        hooks, config);

    ASSERT_TRUE(controller->Start());
    ASSERT_TRUE(WaitFor([&] {
        std::lock_guard<std::mutex> lock(hooks->mutex);
        return !hooks->views.empty() && hooks->views.back() == "peer:50051";
    }));
    // Let the loop settle in its wait on the leader key.
    std::this_thread::sleep_for(100ms);
    ASSERT_EQ(election->acquire_calls(), 0);

    election->SetAcquireResult(true);
    const auto lost = std::chrono::steady_clock::now();
    election->SetLeaderAddress(std::nullopt);
    ASSERT_TRUE(WaitFor([&] { return election->acquire_calls() >= 1; }));
    EXPECT_LT(std::chrono::steady_clock::now() - lost, 150ms);
    ASSERT_TRUE(WaitFor([&] { return hooks->serve_calls.load() == 1; }));
    controller->Stop();
}

// A leader that promoted degraded (e.g. fail-open during a rolling
// upgrade) clears simple_ha_degraded once a peer standby catches up on WAL,
// while preserving the monotonic degraded/fail-open promotion counters.
TEST_F(RoleControllerTest, DegradedClearsOncePeerStandbyCatchesUp) {
    auto& metrics = SimpleHAMetrics::instance();
    const int64_t degraded_before = metrics.degraded_promotions_total.value();
    const int64_t fail_open_before = metrics.fail_open_promotions_total.value();

    LocalCheckpoint checkpoint;
    SeedLocal(checkpoint);
    auto election = std::make_shared<FakeElection>();
    election->SetPeerPresence(false);
    auto peer_caught_up = std::make_shared<std::atomic<bool>>(false);
    auto hooks = std::make_shared<Hooks>();
    hooks->is_peer_caught_up = [peer_caught_up] {
        return peer_caught_up->load();
    };
    auto controller = MakeController(
        checkpoint, election,
        [] {
            return tl::expected<SimpleHAProbeState, std::string>(
                tl::make_unexpected(std::string("unreachable")));
        },
        hooks, MakeConfig());

    // Pre-populate stale standby checkpoint gauges to verify leader
    // PublishState() defensively clears them upon promotion.
    metrics.checkpoint_inflight_shards.update(5);
    metrics.checkpoint_debt_ms.update(120);

    ASSERT_TRUE(controller->Start());
    ASSERT_TRUE(WaitFor([&] { return hooks->serve_calls.load() == 1; }));
    EXPECT_TRUE(hooks->last_degraded.load());
    EXPECT_TRUE(controller->Snapshot().degraded);
    EXPECT_TRUE(WaitFor([&] {
        return metrics.degraded.value() == 1 &&
               metrics.checkpoint_inflight_shards.value() == 0 &&
               metrics.checkpoint_debt_ms.value() == 0;
    }));
    EXPECT_EQ(controller->degraded_promotions(), 1u);
    EXPECT_EQ(metrics.degraded_promotions_total.value() - degraded_before, 1);
    EXPECT_EQ(metrics.fail_open_promotions_total.value() - fail_open_before, 1);

    peer_caught_up->store(true);
    EXPECT_TRUE(WaitFor([&] {
        return !controller->Snapshot().degraded && metrics.degraded.value() == 0;
    }));
    // Promotion counters remain monotonic.
    EXPECT_EQ(controller->degraded_promotions(), 1u);
    EXPECT_EQ(metrics.degraded_promotions_total.value() - degraded_before, 1);
    EXPECT_EQ(metrics.fail_open_promotions_total.value() - fail_open_before, 1);
    controller->Stop();
}

// Resigning after a degraded promotion clears degraded on the state
// machine and gauge so the demoted standby does not retain stale degraded=1.
TEST_F(RoleControllerTest, LeaseLossClearsDegradedState) {
    auto& metrics = SimpleHAMetrics::instance();
    LocalCheckpoint checkpoint;
    SeedLocal(checkpoint);
    auto election = std::make_shared<FakeElection>();
    election->SetPeerPresence(false);
    auto hooks = std::make_shared<Hooks>();
    auto controller = MakeController(
        checkpoint, election,
        [] {
            return tl::expected<SimpleHAProbeState, std::string>(
                tl::make_unexpected(std::string("unreachable")));
        },
        hooks, MakeConfig());

    ASSERT_TRUE(controller->Start());
    ASSERT_TRUE(WaitFor([&] { return hooks->serve_calls.load() == 1; }));
    ASSERT_TRUE(WaitFor([&] { return metrics.degraded.value() == 1; }));
    EXPECT_TRUE(controller->Snapshot().degraded);

    election->SetAcquireResult(false);
    election->SetLeaseHealthy(false);
    ASSERT_TRUE(WaitFor([&] { return hooks->standby_calls.load() == 1; }));
    EXPECT_TRUE(WaitFor([&] {
        const auto snap = controller->Snapshot();
        return snap.role == Role::kStandby && !snap.degraded &&
               metrics.degraded.value() == 0;
    }));
    controller->Stop();
}

}  // namespace
}  // namespace mooncake::ha::simple_ha
