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

#include "ha/simple_ha/simple_ha_peer_client.h"

#include <gtest/gtest.h>

#include <atomic>
#include <chrono>
#include <functional>
#include <memory>
#include <mutex>
#include <string>
#include <thread>
#include <vector>

#include <ylt/coro_rpc/coro_rpc_server.hpp>

#include "ha/simple_ha/simple_ha_sync_controller.h"
#include "master_config.h"
#include "rpc_service.h"
#include "types.h"
#include "utils.h"

namespace mooncake::test {
namespace {

using namespace std::chrono_literals;

bool WaitFor(const std::function<bool()>& predicate,
             std::chrono::milliseconds timeout = 20s) {
    const auto deadline = std::chrono::steady_clock::now() + timeout;
    while (std::chrono::steady_clock::now() < deadline) {
        if (predicate()) {
            return true;
        }
        std::this_thread::sleep_for(10ms);
    }
    return predicate();
}

WrappedMasterServiceConfig MakeServingConfig() {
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
    config.simple_ha_incarnation = "peer-test-incarnation";
    config.simple_ha_checkpoint_session_timeout_ms = 30000;
    config.cluster_id = "simple-ha-peer-test";
    return config;
}

TEST(SimpleHAPeerClientTest, SyncsAndFollowsWalOverRpc) {    const int port = getFreeTcpPort();
    ASSERT_GT(port, 0);

    auto service = std::make_unique<WrappedMasterService>(
        MakeServingConfig(), nullptr, "");

    const UUID client_id = generate_uuid();
    Segment segment;
    segment.id = generate_uuid();
    segment.name = "peer-segment";
    segment.base = 0x300000000;
    segment.size = 1024 * 1024 * 16;
    segment.te_endpoint = "127.0.0.1:12345";
    ASSERT_TRUE(service->MountSegment(segment, client_id).has_value());

    ReplicateConfig replicate_config;
    replicate_config.replica_num = 1;
    replicate_config.preferred_segments = {segment.name};
    const std::string key_one = "peer-key-1";
    ASSERT_TRUE(service
                    ->PutStart(client_id, key_one, 1024, replicate_config)
                    .has_value());
    ASSERT_TRUE(service
                    ->PutEnd(client_id, ObjectMeta{key_one, std::nullopt},
                             ReplicaType::MEMORY)
                    .has_value());

    coro_rpc::coro_rpc_server server(4, port, "127.0.0.1");
    RegisterRpcService(server, *service);
    std::thread server_thread([&server] { (void)server.start(); });
    std::this_thread::sleep_for(50ms);

    auto peer = std::make_shared<ha::simple_ha::SimpleHAPeerClient>(
        "127.0.0.1:" + std::to_string(port));
    ha::simple_ha::LocalCheckpoint standby;
    ha::simple_ha::SimpleHAConfig sync_config;
    sync_config.pull_interval_ms = 10;
    sync_config.checkpoint_session_timeout_ms = 30000;
    auto controller =
        ha::simple_ha::MakeSimpleHAPeerSyncController(
            sync_config, standby, peer);

    ASSERT_TRUE(controller->Start());
    EXPECT_TRUE(WaitFor([&] {
        return standby.applied_seq() >= 2 && standby.merge_complete() &&
               standby.FindObject(TenantId::Default(), key_one).has_value();
    })) << "last_error=" << controller->last_error();
    // The controller counts a sync once it returned, after the merge is
    // complete: wait for the count too.
    EXPECT_TRUE(
        WaitFor([&] { return controller->checkpoint_sync_count() >= 1; }));
    EXPECT_EQ(controller->checkpoint_sync_count(), 1u);

    auto probe = peer->GetStateForProbe();
    ASSERT_TRUE(probe.has_value());
    EXPECT_TRUE(probe->has_data);
    EXPECT_GE(probe->key_count, 1u);
    EXPECT_GE(probe->applied_seq, 2u);

    const std::string key_two = "peer-key-2";
    ASSERT_TRUE(service
                    ->PutStart(client_id, key_two, 1024, replicate_config)
                    .has_value());
    ASSERT_TRUE(service
                    ->PutEnd(client_id, ObjectMeta{key_two, std::nullopt},
                             ReplicaType::MEMORY)
                    .has_value());

    EXPECT_TRUE(WaitFor([&] {
        return standby.applied_seq() >= 3 &&
               standby.FindObject(TenantId::Default(), key_two).has_value();
    })) << "last_error=" << controller->last_error();

    controller->Stop();
    server.stop();
    if (server_thread.joinable()) {
        server_thread.join();
    }
}

// The default sync controller pulls shards on several workers through the
// callback-style CheckpointChunk handler, a whole shard per request.
TEST(SimpleHAPeerClientTest, ConcurrentCheckpointSyncOverRpc) {
    const int port = getFreeTcpPort();
    ASSERT_GT(port, 0);
    auto service = std::make_unique<WrappedMasterService>(MakeServingConfig(),
                                                          nullptr, "");
    const UUID client_id = generate_uuid();
    Segment segment;
    segment.id = generate_uuid();
    segment.name = "concurrent-peer-segment";
    segment.base = 0x300000000;
    segment.size = 1024 * 1024 * 16;
    segment.te_endpoint = "127.0.0.1:12346";
    ASSERT_TRUE(service->MountSegment(segment, client_id).has_value());
    ReplicateConfig replicate_config;
    replicate_config.replica_num = 1;
    replicate_config.preferred_segments = {segment.name};
    constexpr int kObjects = 500;
    for (int i = 0; i < kObjects; ++i) {
        const std::string key = "concurrent-key-" + std::to_string(i);
        ASSERT_TRUE(service->PutStart(client_id, key, 1024, replicate_config)
                        .has_value());
        ASSERT_TRUE(service
                        ->PutEnd(client_id, ObjectMeta{key, std::nullopt},
                                 ReplicaType::MEMORY)
                        .has_value());
    }

    coro_rpc::coro_rpc_server server(4, port, "127.0.0.1");
    RegisterRpcService(server, *service);
    std::thread server_thread([&server] { (void)server.start(); });
    std::this_thread::sleep_for(50ms);

    auto peer = std::make_shared<ha::simple_ha::SimpleHAPeerClient>(
        "127.0.0.1:" + std::to_string(port));
    ha::simple_ha::LocalCheckpoint standby;
    ha::simple_ha::SimpleHAConfig sync_config;
    sync_config.pull_interval_ms = 10;
    sync_config.checkpoint_session_timeout_ms = 30000;
    sync_config.checkpoint_shard_worker_num = 8;
    auto controller = ha::simple_ha::MakeSimpleHAPeerSyncController(
        sync_config, standby, peer);
    ASSERT_TRUE(controller->Start());
    EXPECT_TRUE(WaitFor([&] {
        return standby.merge_complete() &&
               standby.ObjectCount() == static_cast<size_t>(kObjects);
    })) << "last_error="
        << controller->last_error() << ", objects=" << standby.ObjectCount();
    EXPECT_TRUE(
        WaitFor([&] { return controller->checkpoint_sync_count() >= 1; }));
    EXPECT_EQ(controller->checkpoint_sync_count(), 1u);
    for (int i = 0; i < kObjects; i += 50) {
        EXPECT_TRUE(standby
                        .FindObject(TenantId::Default(),
                                    "concurrent-key-" + std::to_string(i))
                        .has_value())
            << i;
    }

    controller->Stop();
    server.stop();
    if (server_thread.joinable()) {
        server_thread.join();
    }
}

// The base+1 probe tells a base the ring overwrote (false) from a leader it
// cannot reach (an error): only the first is a ring overrun.
TEST(SimpleHAPeerClientTest, BaseCheckTellsAnOverrunFromAnUnreachableLeader) {
    const int port = getFreeTcpPort();
    ASSERT_GT(port, 0);
    auto config = MakeServingConfig();
    config.simple_ha_wal_slots = 4;
    auto service = std::make_unique<WrappedMasterService>(config, nullptr, "");
    const UUID client_id = generate_uuid();
    Segment segment;
    segment.id = generate_uuid();
    segment.name = "base-check-segment";
    segment.base = 0x300000000;
    segment.size = 1024 * 1024 * 16;
    segment.te_endpoint = "127.0.0.1:12347";
    ASSERT_TRUE(service->MountSegment(segment, client_id).has_value());

    coro_rpc::coro_rpc_server server(4, port, "127.0.0.1");
    RegisterRpcService(server, *service);
    std::thread server_thread([&server] { (void)server.start(); });
    std::this_thread::sleep_for(50ms);

    ha::simple_ha::SimpleHAPeerClient peer("127.0.0.1:" + std::to_string(port),
                                           200ms);
    auto begin = peer.BeginCheckpointForSync();
    ASSERT_TRUE(begin.has_value()) << begin.error();
    auto available = peer.BaseStillAvailable(begin->base_seq);
    ASSERT_TRUE(available.has_value()) << available.error();
    EXPECT_TRUE(*available);

    // More writes than the ring holds: base + 1 is overwritten.
    ReplicateConfig replicate_config;
    replicate_config.replica_num = 1;
    replicate_config.preferred_segments = {segment.name};
    for (int i = 0; i < 8; ++i) {
        const std::string key = "base-check-key-" + std::to_string(i);
        ASSERT_TRUE(service->PutStart(client_id, key, 1024, replicate_config)
                        .has_value());
        ASSERT_TRUE(service
                        ->PutEnd(client_id, ObjectMeta{key, std::nullopt},
                                 ReplicaType::MEMORY)
                        .has_value());
    }
    auto overwritten = peer.BaseStillAvailable(begin->base_seq);
    ASSERT_TRUE(overwritten.has_value()) << overwritten.error();
    EXPECT_FALSE(*overwritten);

    // The leader stops answering: unknown, not overwritten.
    server.stop();
    if (server_thread.joinable()) {
        server_thread.join();
    }
    auto unreachable = peer.BaseStillAvailable(begin->base_seq);
    EXPECT_FALSE(unreachable.has_value());
}

TEST(SimpleHAPeerClientTest, ProbeFailsWithinTimeoutWhenPeerIsDown) {
    ha::simple_ha::SimpleHAPeerClient peer("127.0.0.1:1", 200ms);
    const auto start = std::chrono::steady_clock::now();
    auto result = peer.GetStateForProbe(200ms);
    const auto elapsed = std::chrono::steady_clock::now() - start;
    EXPECT_FALSE(result.has_value());
    EXPECT_LT(elapsed, 2s);
}

}  // namespace
}  // namespace mooncake::test
