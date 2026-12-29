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

#include "ha/simple_ha/simple_ha_rpc_listener.h"

#include <gtest/gtest.h>

#include <chrono>
#include <functional>
#include <thread>
#include <atomic>
#include <memory>
#include <string>

#include "ha/simple_ha/simple_ha_metrics.h"
#include "ha/simple_ha/simple_ha_peer_client.h"
#include "master_client.h"
#include "master_config.h"
#include "rpc_service.h"
#include "types.h"
#include "utils.h"

namespace mooncake::test {
namespace {

using ha::simple_ha::SimpleHARpcListener;
using namespace std::chrono_literals;

WrappedMasterServiceConfig MakeServiceConfig() {
    WrappedMasterServiceConfig config;
    config.default_kv_lease_ttl = 1000;
    config.default_kv_soft_pin_ttl = DEFAULT_KV_SOFT_PIN_TTL_MS;
    config.allow_evict_soft_pinned_objects = true;
    config.enable_metric_reporting = false;
    config.http_port = 0;
    config.view_version = 1;
    config.enable_ha = false;
    config.enable_simple_ha = true;
    config.simple_ha_wal_slots = 1024;
    config.simple_ha_incarnation = "listener-test-incarnation";
    config.simple_ha_checkpoint_session_timeout_ms = 30000;
    config.cluster_id = "simple-ha-listener-test";
    return config;
}

SimpleHARpcListener::Options MakeOptions(int port) {
    SimpleHARpcListener::Options options;
    options.thread_num = 2;
    options.address = "127.0.0.1";
    options.port = static_cast<uint16_t>(port);
    return options;
}

std::string Address(int port) { return "127.0.0.1:" + std::to_string(port); }

bool WaitFor(const std::function<bool()>& predicate,
             std::chrono::milliseconds timeout) {
    const auto deadline = std::chrono::steady_clock::now() + timeout;
    while (std::chrono::steady_clock::now() < deadline) {
        if (predicate()) {
            return true;
        }
        std::this_thread::sleep_for(10ms);
    }
    return predicate();
}

class SimpleHARpcListenerTest : public ::testing::Test {
   protected:
    void SetUp() override {
        service_ = std::make_unique<WrappedMasterService>(MakeServiceConfig(),
                                                          nullptr, "");
        client_port_ = getFreeTcpPort();
        replication_port_ = getFreeTcpPort();
        ASSERT_GT(client_port_, 0);
        ASSERT_GT(replication_port_, 0);
        ASSERT_NE(client_port_, replication_port_);
    }

    std::unique_ptr<SimpleHARpcListener> MakeClientListener() {
        return std::make_unique<SimpleHARpcListener>(
            "client RPC", MakeOptions(client_port_),
            [this](coro_rpc::coro_rpc_server& server) {
                RegisterClientRpcService(server, *service_);
            });
    }

    std::unique_ptr<SimpleHARpcListener> MakeReplicationListener() {
        return std::make_unique<SimpleHARpcListener>(
            "replication", MakeOptions(replication_port_),
            [this](coro_rpc::coro_rpc_server& server) {
                RegisterSimpleHAReplicationRpcService(server, *service_);
            });
    }

    std::unique_ptr<WrappedMasterService> service_;
    int client_port_{0};
    int replication_port_{0};
};

// A closed client listener behaves like a master that is not running: the
// client cannot connect. The listener opens and closes repeatedly, as a node
// changes role.
TEST_F(SimpleHARpcListenerTest, ClientListenerReopens) {
    auto listener = MakeClientListener();
    {
        MasterClient client(generate_uuid());
        EXPECT_EQ(client.Connect(Address(client_port_)), ErrorCode::RPC_FAIL);
    }

    for (int round = 0; round < 2; ++round) {
        ASSERT_TRUE(listener->Start());
        EXPECT_TRUE(listener->listening());
        EXPECT_TRUE(listener->Start());  // Already open: no-op.
        {
            MasterClient client(generate_uuid());
            EXPECT_EQ(client.Connect(Address(client_port_)), ErrorCode::OK)
                << "round=" << round;
        }
        listener->Stop();
        EXPECT_FALSE(listener->listening());
        EXPECT_FALSE(listener->exited());
        {
            MasterClient client(generate_uuid());
            EXPECT_EQ(client.Connect(Address(client_port_)),
                      ErrorCode::RPC_FAIL)
                << "round=" << round;
        }
    }
}

// The two listeners serve disjoint RPC sets: the peer reaches the probe only
// on the replication port, and clients reach the master RPCs only on the
// client port.
TEST_F(SimpleHARpcListenerTest, ListenersServeDisjointRpcSets) {
    auto client_listener = MakeClientListener();
    auto replication_listener = MakeReplicationListener();
    ASSERT_TRUE(client_listener->Start());
    ASSERT_TRUE(replication_listener->Start());

    ha::simple_ha::SimpleHAPeerClient replication_peer(
        Address(replication_port_));
    EXPECT_TRUE(replication_peer.GetStateForProbe().has_value());
    ha::simple_ha::SimpleHAPeerClient client_port_peer(Address(client_port_));
    EXPECT_FALSE(client_port_peer.GetStateForProbe().has_value());

    {
        MasterClient client(generate_uuid());
        EXPECT_EQ(client.Connect(Address(client_port_)), ErrorCode::OK);
    }
    {
        MasterClient client(generate_uuid());
        EXPECT_NE(client.Connect(Address(replication_port_)), ErrorCode::OK);
    }
}

// A listener whose port is taken fails to open instead of serving nothing.
TEST_F(SimpleHARpcListenerTest, StartFailsWhenPortIsTaken) {
    auto first = MakeClientListener();
    ASSERT_TRUE(first->Start());
    auto second = MakeClientListener();
    EXPECT_FALSE(second->Start());
    EXPECT_FALSE(second->listening());
}

// RemoveAll has a scalar result. When this node is not serving it fails at
// the RPC layer, as an unreachable master would, instead of answering
// "nothing removed".
TEST_F(SimpleHARpcListenerTest, RemoveAllRejectedFailsAtRpcLayer) {
    service_->GetMasterService().SetSimpleHAServeGate([] { return false; });
    auto listener = MakeClientListener();
    ASSERT_TRUE(listener->Start());

    MasterClient client(generate_uuid());
    ASSERT_EQ(client.Connect(Address(client_port_)), ErrorCode::OK);
    auto removed = client.RemoveAll(/*force=*/true);
    ASSERT_FALSE(removed.has_value());
    EXPECT_EQ(removed.error(), ErrorCode::RPC_FAIL);

    auto direct = service_->RemoveAllObjects(/*force=*/true, "");
    ASSERT_FALSE(direct.has_value());
    EXPECT_EQ(direct.error(), ErrorCode::UNAVAILABLE_IN_CURRENT_STATUS);

    service_->GetMasterService().SetSimpleHAServeGate([] { return true; });
    removed = client.RemoveAll(/*force=*/true);
    ASSERT_TRUE(removed.has_value());
    EXPECT_EQ(*removed, 0);
}

// Long polling over the replication listener (design note 03, WAL pull): a
// caught-up pull is held until the next append and answered right after it,
// and the held pull does not keep the listener from serving other requests.
TEST_F(SimpleHARpcListenerTest, ParkedPullIsAnsweredByTheNextWrite) {
    // One IO thread, so a held handler would block everything behind it.
    SimpleHARpcListener::Options options = MakeOptions(replication_port_);
    options.thread_num = 1;
    SimpleHARpcListener listener(
        "replication", options, [this](coro_rpc::coro_rpc_server& server) {
            RegisterSimpleHAReplicationRpcService(server, *service_);
        });
    ASSERT_TRUE(listener.Start());
    const std::string incarnation = "listener-test-incarnation";

    ha::simple_ha::SimpleHAPeerClient puller(Address(replication_port_));
    auto first = puller.PullWalForSync(incarnation, 1, 16, 0ms);
    ASSERT_TRUE(first.has_value()) << first.error();
    ASSERT_EQ(first->status, ha::simple_ha::SimpleHAPullStatus::kCaughtUp);

    std::atomic<bool> answered{false};
    tl::expected<ha::simple_ha::SimpleHAPullBatch, std::string> held;
    const auto start = std::chrono::steady_clock::now();
    std::thread pull([&] {
        held = puller.PullWalForSync(incarnation, 1, 16, 5000ms);
        answered.store(true);
    });
    ASSERT_TRUE(WaitFor(
        [&] {
            return ha::simple_ha::SimpleHAMetrics::instance()
                           .pull_waits_total.value() > 0 &&
                   service_->GetMasterService().SimpleHAServeAllowed();
        },
        2s));
    std::this_thread::sleep_for(200ms);
    EXPECT_FALSE(answered.load()) << "a caught-up pull was not held";

    // The same single IO thread still answers other requests.
    ha::simple_ha::SimpleHAPeerClient prober(Address(replication_port_));
    const auto probe_start = std::chrono::steady_clock::now();
    EXPECT_TRUE(prober.GetStateForProbe(1000ms).has_value());
    EXPECT_LT(std::chrono::steady_clock::now() - probe_start, 500ms);

    // A write answers the held pull with the new entry.
    Segment segment;
    segment.id = generate_uuid();
    segment.name = "long-poll-segment";
    segment.base = 0x300000000;
    segment.size = 16 * 1024 * 1024;
    segment.te_endpoint = "127.0.0.1:17779";
    const auto write = std::chrono::steady_clock::now();
    ASSERT_TRUE(service_->MountSegment(segment, generate_uuid()).has_value());
    pull.join();
    EXPECT_LT(std::chrono::steady_clock::now() - write, 500ms);
    EXPECT_LT(std::chrono::steady_clock::now() - start, 4s);
    ASSERT_TRUE(held.has_value()) << held.error();
    EXPECT_EQ(held->status, ha::simple_ha::SimpleHAPullStatus::kOk);
    ASSERT_EQ(held->entries.size(), 1u);
    EXPECT_EQ(held->entries[0].seq, 1u);
}

// A held pull is answered caught up once its wait passed (by the leader
// tick; here the test calls the expiry directly), and UNAVAILABLE when the
// node stops leading, so the standby re-syncs instead of waiting.
TEST_F(SimpleHARpcListenerTest, ParkedPullExpiresAndClosesWithTheWal) {
    auto listener = MakeReplicationListener();
    ASSERT_TRUE(listener->Start());
    const std::string incarnation = "listener-test-incarnation";
    auto& master = service_->GetMasterService();

    ha::simple_ha::SimpleHAPeerClient puller(Address(replication_port_));
    const auto expiring_start = std::chrono::steady_clock::now();
    std::thread expiring([&] {
        auto pulled = puller.PullWalForSync(incarnation, 1, 16, 300ms);
        ASSERT_TRUE(pulled.has_value()) << pulled.error();
        EXPECT_EQ(pulled->status, ha::simple_ha::SimpleHAPullStatus::kCaughtUp);
    });
    // Nobody runs the leader tick here: expire like it would, once the wait
    // passed.
    std::this_thread::sleep_for(400ms);
    master.ExpireSimpleHAPullWaiters();
    expiring.join();
    EXPECT_GE(std::chrono::steady_clock::now() - expiring_start, 300ms);

    std::thread closing([&] {
        auto pulled = puller.PullWalForSync(incarnation, 1, 16, 10000ms);
        ASSERT_TRUE(pulled.has_value()) << pulled.error();
        // UNAVAILABLE maps to a session mismatch: the standby re-syncs.
        EXPECT_EQ(pulled->status,
                  ha::simple_ha::SimpleHAPullStatus::kSessionMismatch);
    });
    std::this_thread::sleep_for(300ms);
    const auto stop = std::chrono::steady_clock::now();
    master.StopSimpleHALeader(/*move_drain=*/true);
    closing.join();
    EXPECT_LT(std::chrono::steady_clock::now() - stop, 1s);
}

}  // namespace
}  // namespace mooncake::test
