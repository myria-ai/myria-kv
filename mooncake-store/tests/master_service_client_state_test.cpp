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

// Tests of the master's client states (docs/source/design/store/mooncake-2.0/
// client-state.md) in the modes off, mem1_ssd2 and mem1_ssd_ecN: a
// sub-healthy client (heartbeat lost) takes no new allocation, and its
// segments are left out of the eviction watermark (3.1); a client past its
// TTL keeps its local disk, its replicas unreadable and stale, until it pings
// again or is delisted, --client_delist_s later or by a new instance at its
// disk endpoint (3.2, 3.3).

#include <glog/logging.h>
#include <gtest/gtest.h>

#include <atomic>
#include <chrono>
#include <cstdint>
#include <functional>
#include <memory>
#include <mutex>
#include <optional>
#include <set>
#include <shared_mutex>
#include <string>
#include <thread>
#include <unordered_map>
#include <vector>

#include "master_metric_manager.h"
#include "master_service.h"
#include "types.h"

namespace mooncake {
namespace test {

using namespace std::chrono_literals;

class ClientStateTest : public ::testing::Test {
   protected:
    void SetUp() override {
        google::InitGoogleLogging("ClientStateTest");
        FLAGS_logtostderr = true;
    }
    void TearDown() override { google::ShutdownGoogleLogging(); }

    static constexpr uint64_t kSegmentSize = 16 * 1024 * 1024;
    static constexpr uint64_t kValue = 4096;

    static std::vector<CrossHostReplicaMode> Modes() {
        return {CrossHostReplicaMode::OFF, CrossHostReplicaMode::MEM1_SSD2,
                CrossHostReplicaMode::MEM1_SSD_EC};
    }

    static MasterServiceConfig Config(CrossHostReplicaMode mode,
                                      bool offload = true,
                                      int64_t live_ttl_s = 600) {
        MasterServiceConfig config;
        config.default_kv_lease_ttl = 50;
        config.client_live_ttl_sec = live_ttl_s;
        config.enable_offload = offload;
        config.cross_host_replica_mode = mode;
        config.ec_max_stripe_width = 2;
        config.allocation_strategy_type = AllocationStrategyType::RANDOM;
        return config;
    }

    struct Client {
        UUID id;
        std::string segment;
        std::string endpoint;  // its RPC address: its disk's
    };

    // A client on `host` with a memory segment of kSegmentSize and, with
    // `disk`, a local disk that offloads.
    static Client MountClient(MasterService& service, const std::string& name,
                              size_t base, const std::string& host,
                              bool disk = true) {
        Segment segment;
        segment.id = generate_uuid();
        segment.name = name;
        segment.base = base;
        segment.size = kSegmentSize;
        segment.te_endpoint = host + ":" + name;
        segment.host_id = host;
        Client client{generate_uuid(), name, host + ":17813"};
        EXPECT_TRUE(service.MountSegment(segment, client.id).has_value());
        if (disk) {
            EXPECT_TRUE(
                service.MountLocalDiskSegment(client.id, true).has_value());
        }
        return client;
    }

    // Puts `key` with one memory replica, `preferred` its preferred
    // segment if any; the segments of its memory replicas, none if the put
    // failed.
    static std::vector<std::string> Put(MasterService& service,
                                        const Client& writer,
                                        const std::string& key,
                                        const std::string& preferred = "",
                                        uint64_t size = kValue) {
        ReplicateConfig config;
        config.replica_num = 1;
        if (!preferred.empty()) config.preferred_segments = {preferred};
        auto start =
            service.PutStart(writer.id, key, TenantId::Default(), size, config);
        if (!start.has_value()) return {};
        EXPECT_TRUE(service
                        .PutEnd(writer.id, key, TenantId::Default(),
                                ReplicaType::MEMORY)
                        .has_value())
            << key;
        std::vector<std::string> segments;
        for (const auto& replica : *start) {
            if (!replica.is_memory_replica()) continue;
            segments.push_back(replica.get_memory_descriptor()
                                   .buffer_descriptor.transport_endpoint_);
        }
        return segments;
    }

    // Stops the client monitor (it publishes the heartbeat snapshots) and
    // publishes one where each of `online` pinged now, each of `lost` 10 s
    // ago.
    static void PublishHeartbeats(MasterService& service,
                                  const std::vector<UUID>& online,
                                  const std::vector<UUID>& lost,
                                  bool trusted = true) {
        service.client_monitor_running_ = false;
        if (service.client_monitor_thread_.joinable()) {
            service.client_monitor_thread_.join();
        }
        const auto now = std::chrono::steady_clock::now();
        const auto ttl = std::chrono::seconds(service.client_live_ttl_sec_);
        std::unordered_map<UUID, std::chrono::steady_clock::time_point,
                           boost::hash<UUID>>
            client_ttl;
        for (const auto& id : online) client_ttl[id] = now + ttl;
        for (const auto& id : lost) client_ttl[id] = now - 10s + ttl;
        service.PublishHeartbeatSnapshot(client_ttl, now, trusted);
    }

    static std::set<std::string> FencedSegments(MasterService& service) {
        const auto snapshot = service.LoadHeartbeatSnapshot();
        return snapshot ? snapshot->fenced_segments : std::set<std::string>();
    }
    static bool Fenced(MasterService& service, const UUID& client) {
        return service.IsClientFenced(client);
    }

    // As a promotion leaves `client`: restored, not heard from yet, within
    // the restored clients' grace.
    static void RestoredNotHeardFrom(MasterService& service,
                                     const UUID& client) {
        service.simple_ha_restored_client_grace_until_.store(
            (std::chrono::steady_clock::now() + 60s).time_since_epoch().count(),
            std::memory_order_relaxed);
        std::unique_lock<std::shared_mutex> lock(service.client_mutex_);
        service.simple_ha_pending_remount_clients_.insert(client);
    }
    static void HeardFrom(MasterService& service, const UUID& client) {
        std::unique_lock<std::shared_mutex> lock(service.client_mutex_);
        service.simple_ha_pending_remount_clients_.erase(client);
    }

    static StorageUsage WatermarkUsage(MasterService& service) {
        return service.WatermarkMemoryUsage();
    }
    // `key` last leased at `lease` (its place in the memory list unchanged).
    static void SetLease(MasterService& service, const std::string& key,
                         std::chrono::system_clock::time_point lease) {
        const TenantId tenant_id = TenantId::Default();
        MasterService::MetadataShardAccessorRW shard(
            &service, service.getMetadataShardIndex(tenant_id, key));
        auto& metadata = shard->tenants.at(tenant_id).metadata.at(key);
        SpinLocker locker(&metadata.lock);
        metadata.lease_timeout = lease;
    }
    static StorageUsage TotalUsage(MasterService& service) {
        return service.segment_manager_.GetMemoryUsage();
    }
    static StorageUsage UsageWithout(MasterService& service,
                                     const std::set<std::string>& segments) {
        return service.segment_manager_.GetMemoryUsageWithout(segments);
    }

    // Each client takes its offload tasks and reports them written (at a
    // location of its own): their memory replicas are no longer pinned.
    static void Offload(MasterService& service,
                        const std::vector<Client>& clients) {
        for (const auto& client : clients) {
            auto tasks = service.OffloadObjectHeartbeat(client.id, true);
            ASSERT_TRUE(tasks.has_value());
            if (tasks->empty()) continue;
            std::vector<StorageObjectMetadata> metadatas;
            int64_t offset = 0;
            for (const auto& task : *tasks) {
                StorageObjectMetadata metadata{};
                metadata.bucket_id = 1;
                metadata.offset = offset;
                metadata.data_size = task.size;
                metadata.transport_endpoint = client.endpoint;
                offset += task.size;
                metadatas.push_back(metadata);
            }
            ASSERT_TRUE(
                service.NotifyOffloadSuccess(client.id, *tasks, metadatas)
                    .has_value());
        }
    }

    static bool WaitFor(const std::function<bool()>& done,
                        std::chrono::milliseconds timeout = 15s) {
        const auto deadline = std::chrono::steady_clock::now() + timeout;
        while (!done()) {
            if (std::chrono::steady_clock::now() >= deadline) return false;
            std::this_thread::sleep_for(20ms);
        }
        return true;
    }

    // `client` registers `key` on its disk, at `endpoint` (its own if empty),
    // as an offload or a rescan does (a key on disk only if new).
    static tl::expected<void, ErrorCode> OnDisk(
        MasterService& service, const Client& client, const std::string& key,
        const std::string& endpoint = "") {
        StorageObjectMetadata metadata{};
        metadata.bucket_id = 1;
        metadata.data_size = static_cast<int64_t>(kValue);
        metadata.transport_endpoint =
            endpoint.empty() ? client.endpoint : endpoint;
        OffloadTaskItem task{.tenant_id = TenantId::Default().value(),
                             .key = key,
                             .size = static_cast<int64_t>(kValue)};
        return service.NotifyOffloadSuccess(client.id, {task}, {metadata});
    }
    // The owners of `key`'s LOCAL_DISK replicas.
    static std::set<UUID> DiskOwners(MasterService& service,
                                     const std::string& key) {
        std::set<UUID> owners;
        MasterService::MetadataAccessorRO accessor(
            &service,
            MasterService::MakeObjectIdentity(key, TenantId::Default()));
        if (!accessor.Exists()) return owners;
        for (const auto& replica : accessor.Get().GetAllReplicas()) {
            if (const auto owner = replica.get_local_disk_client_id()) {
                owners.insert(*owner);
            }
        }
        return owners;
    }
    // The owners of the LOCAL_DISK replicas BatchGetReplicaList gives, and
    // whether it gave the key at all.
    static std::optional<std::set<UUID>> ReadableDiskOwners(
        MasterService& service, const std::string& key) {
        const auto reply =
            service.BatchGetReplicaList({key}, TenantId::Default()).at(0);
        if (!reply.has_value()) return std::nullopt;
        std::set<UUID> owners;
        for (const auto& replica : reply->replicas) {
            if (replica.is_local_disk_replica()) {
                owners.insert(replica.get_local_disk_descriptor().client_id);
            }
        }
        return owners;
    }
    static bool Exists(MasterService& service, const std::string& key) {
        return service.ExistKey(key, TenantId::Default()).value_or(false);
    }
    static bool DiskMounted(MasterService& service, const UUID& client) {
        return service.local_ssd_manager_.GetUsage(client).has_value();
    }
    // As the client monitor marks a client past its TTL, `last_ping` its
    // last ping.
    static void MarkExpired(MasterService& service, const UUID& client,
                            std::chrono::steady_clock::time_point last_ping) {
        service.MarkClientExpired(client, last_ping, /*new_instance=*/false);
    }
    static bool Expired(MasterService& service, const UUID& client) {
        return service.IsExpiredForTesting(client);
    }
    static bool SegmentMounted(MasterService& service,
                               const std::string& name) {
        auto access = service.segment_manager_.getAllocatorAccess();
        return access.getAllocatorManager().getAllocators(name) != nullptr;
    }
    static bool WaitForUnmountCleanup(MasterService& service) {
        return service.WaitForUnmountCleanupForTesting(15s);
    }

    // Pings the master for the clients added, every 100 ms, until stopped.
    class Pinger {
       public:
        explicit Pinger(MasterService& service) : service_(service) {
            thread_ = std::thread([this] {
                while (running_.load()) {
                    std::vector<UUID> ids;
                    {
                        std::lock_guard<std::mutex> lock(mutex_);
                        ids.assign(ids_.begin(), ids_.end());
                    }
                    for (const auto& id : ids) (void)service_.Ping(id);
                    std::this_thread::sleep_for(100ms);
                }
            });
        }
        ~Pinger() {
            running_ = false;
            thread_.join();
        }
        void Add(const UUID& id) {
            std::lock_guard<std::mutex> lock(mutex_);
            ids_.insert(id);
        }
        void Remove(const UUID& id) {
            std::lock_guard<std::mutex> lock(mutex_);
            ids_.erase(id);
        }

       private:
        MasterService& service_;
        std::mutex mutex_;
        std::set<UUID> ids_;
        std::atomic<bool> running_{true};
        std::thread thread_;
    };
};

// ---------------------------------------------------------------------------
// 3.1: sub-healthy clients.
// ---------------------------------------------------------------------------

// A client whose heartbeat is lost takes no new allocation: not the first
// replica of a put (preferred or not), nor mem1_ssd2's second one; once it
// pings again, it does.
TEST_F(ClientStateTest, SubHealthyClientsTakeNoAllocation) {
    for (const auto mode : Modes()) {
        auto service = std::make_unique<MasterService>(Config(mode));
        const auto a = MountClient(*service, "a", 0x10000000000, "10.1.0.1");
        const auto b = MountClient(*service, "b", 0x20000000000, "10.1.0.2");
        const auto c = MountClient(*service, "c", 0x30000000000, "10.1.0.3");
        auto& metrics = MasterMetricManager::instance();
        PublishHeartbeats(*service, {a.id, b.id}, {c.id});
        EXPECT_EQ(FencedSegments(*service), std::set<std::string>{"c"})
            << ToString(mode);
        EXPECT_TRUE(Fenced(*service, c.id));
        EXPECT_FALSE(Fenced(*service, a.id));
        EXPECT_EQ(metrics.get_fenced_segments(), 1);
        EXPECT_EQ(metrics.get_client_state("sub_healthy"), 1);
        EXPECT_EQ(metrics.get_client_state("healthy"), 2);
        size_t on_c = 0, second = 0;
        for (int i = 0; i < 40; ++i) {
            const std::string key = "fenced-" + std::to_string(i);
            // C's own writes, C preferred: elsewhere.
            const auto segments = Put(*service, c, key, i % 2 == 0 ? "c" : "");
            ASSERT_FALSE(segments.empty()) << key;
            second += segments.size() > 1 ? 1 : 0;
            for (const auto& endpoint : segments) {
                on_c += endpoint == "10.1.0.3:c" ? 1 : 0;
            }
        }
        EXPECT_EQ(on_c, 0u) << ToString(mode);
        // mem1_ssd2 still gives each put its second replica, on the other
        // live host.
        EXPECT_EQ(second, mode == CrossHostReplicaMode::MEM1_SSD2 ? 40u : 0u)
            << ToString(mode);
        // C pings again: it takes allocations.
        PublishHeartbeats(*service, {a.id, b.id, c.id}, {});
        EXPECT_TRUE(FencedSegments(*service).empty());
        EXPECT_FALSE(Fenced(*service, c.id));
        EXPECT_EQ(metrics.get_fenced_segments(), 0);
        EXPECT_EQ(metrics.get_client_state("sub_healthy"), 0);
        for (int i = 0; i < 40 && on_c == 0; ++i) {
            for (const auto& endpoint :
                 Put(*service, a, "back-" + std::to_string(i))) {
                on_c += endpoint == "10.1.0.3:c" ? 1 : 0;
            }
        }
        EXPECT_GT(on_c, 0u) << ToString(mode);
    }
}

// The threshold is configurable (--client_heartbeat_lost_ms): a client
// silent for 10 s is fenced under the default 3 s, not under 11 s; at or
// past client_ttl the client expires first and none is ever sub-healthy.
TEST_F(ClientStateTest, TheLostThresholdIsConfigurable) {
    for (const uint64_t threshold_ms : {3000ULL, 11000ULL, 600000ULL}) {
        const bool fenced = threshold_ms < 10 * 1000;
        auto config = Config(CrossHostReplicaMode::OFF);
        config.client_heartbeat_lost_ms = threshold_ms;
        auto service = std::make_unique<MasterService>(config);
        const auto a = MountClient(*service, "a", 0x10000000000, "10.9.0.1");
        const auto b = MountClient(*service, "b", 0x20000000000, "10.9.0.2");
        PublishHeartbeats(*service, {a.id}, {b.id});
        EXPECT_EQ(Fenced(*service, b.id), fenced) << threshold_ms;
        EXPECT_EQ(FencedSegments(*service).count("b") == 1, fenced)
            << threshold_ms;
        EXPECT_EQ(
            MasterMetricManager::instance().get_client_state("sub_healthy"),
            fenced ? 1 : 0)
            << threshold_ms;
    }
}

// 3 hosts or more sub-healthy at once are a group event: no client is
// fenced (counted); two hosts are not, whatever their clients. A host's
// clients count once.
TEST_F(ClientStateTest, AGroupEventOfThreeHostsSuspendsTheFence) {
    for (const auto mode : Modes()) {
        auto service = std::make_unique<MasterService>(Config(mode));
        const auto a = MountClient(*service, "a", 0x10000000000, "10.2.0.1");
        const auto b = MountClient(*service, "b", 0x20000000000, "10.2.0.2");
        const auto c1 = MountClient(*service, "c1", 0x30000000000, "10.2.0.3");
        const auto c2 = MountClient(*service, "c2", 0x40000000000, "10.2.0.3");
        const auto d = MountClient(*service, "d", 0x50000000000, "10.2.0.4");
        auto& metrics = MasterMetricManager::instance();
        const int64_t suspended = metrics.get_allocation_fence_suspended();
        // Two hosts (C's two clients, D): fenced.
        PublishHeartbeats(*service, {a.id, b.id}, {c1.id, c2.id, d.id});
        EXPECT_EQ(FencedSegments(*service),
                  (std::set<std::string>{"c1", "c2", "d"}))
            << ToString(mode);
        EXPECT_EQ(metrics.get_allocation_fence_suspended(), suspended);
        // Three hosts: none.
        PublishHeartbeats(*service, {a.id}, {b.id, c1.id, c2.id, d.id});
        EXPECT_TRUE(FencedSegments(*service).empty()) << ToString(mode);
        EXPECT_FALSE(Fenced(*service, b.id));
        EXPECT_EQ(metrics.get_fenced_segments(), 0);
        EXPECT_EQ(metrics.get_client_state("sub_healthy"), 4);
        EXPECT_EQ(metrics.get_allocation_fence_suspended(), suspended + 1);
        // Their segments still take allocations.
        std::set<std::string> used;
        for (int i = 0; i < 60; ++i) {
            for (const auto& endpoint :
                 Put(*service, a, "group-" + std::to_string(i))) {
                used.insert(endpoint);
            }
        }
        EXPECT_TRUE(used.contains("10.2.0.2:b")) << ToString(mode);
        // Each round of it counts; back to two hosts, fenced again.
        PublishHeartbeats(*service, {a.id}, {b.id, c1.id, c2.id, d.id});
        EXPECT_EQ(metrics.get_allocation_fence_suspended(), suspended + 2);
        PublishHeartbeats(*service, {a.id, b.id, c1.id, c2.id}, {d.id});
        EXPECT_EQ(FencedSegments(*service), std::set<std::string>{"d"});
        EXPECT_EQ(metrics.get_allocation_fence_suspended(), suspended + 2);
    }
}

// Not on an untrusted snapshot (the master itself may have stalled), nor for
// a client a promotion restored that has not been heard from yet (its
// heartbeat may still wait on the old leader): the snapshot does not tell
// it is lost.
TEST_F(ClientStateTest, AnUntrustedSnapshotFencesNone) {
    for (const auto mode : Modes()) {
        auto service = std::make_unique<MasterService>(Config(mode));
        const auto a = MountClient(*service, "a", 0x10000000000, "10.3.0.1");
        const auto b = MountClient(*service, "b", 0x20000000000, "10.3.0.2");
        const auto c = MountClient(*service, "c", 0x30000000000, "10.3.0.3");
        PublishHeartbeats(*service, {a.id, b.id}, {c.id}, /*trusted=*/false);
        EXPECT_TRUE(FencedSegments(*service).empty()) << ToString(mode);
        EXPECT_FALSE(Fenced(*service, c.id));
        RestoredNotHeardFrom(*service, c.id);
        PublishHeartbeats(*service, {a.id, b.id}, {c.id});
        EXPECT_TRUE(FencedSegments(*service).empty()) << ToString(mode);
        // It remounted: it is judged as any.
        HeardFrom(*service, c.id);
        PublishHeartbeats(*service, {a.id, b.id}, {c.id});
        EXPECT_EQ(FencedSegments(*service), std::set<std::string>{"c"})
            << ToString(mode);
    }
}

// The eviction watermark leaves the fenced segments out: with the live
// segments over it, memory is evicted although the whole is below it, and
// only from them: the fenced segments keep their replicas.
TEST_F(ClientStateTest, TheWatermarkLeavesOutFencedSegments) {
    for (const auto mode : Modes()) {
        auto config = Config(mode);
        config.eviction_high_watermark_ratio = 0.5;
        config.eviction_ratio = 0.1;
        auto service = std::make_unique<MasterService>(config);
        const auto a = MountClient(*service, "a", 0x10000000000, "10.4.0.1");
        const auto b = MountClient(*service, "b", 0x20000000000, "10.4.0.2");
        constexpr uint64_t kBig = 256 * 1024;
        // B 3 MiB of 16, A 10 MiB: 40.6% of the whole. Each filled with the
        // other fenced, so that mem1_ssd2 puts no second replica on it
        // (nothing is evicted meanwhile: not offloaded, the replicas are
        // pinned).
        PublishHeartbeats(*service, {b.id}, {a.id});
        for (int i = 0; i < 12; ++i) {
            ASSERT_EQ(Put(*service, b, "b-" + std::to_string(i), "b", kBig),
                      std::vector<std::string>{"10.4.0.2:b"})
                << ToString(mode) << " " << i;
        }
        PublishHeartbeats(*service, {a.id}, {b.id});
        for (int i = 0; i < 40; ++i) {
            ASSERT_EQ(Put(*service, a, "fill-" + std::to_string(i), "a", kBig),
                      std::vector<std::string>{"10.4.0.1:a"})
                << ToString(mode) << " " << i;
        }
        // Both live: below the watermark. The memory replicas are pinned
        // until offloaded; offloaded, they can be evicted, and none is.
        PublishHeartbeats(*service, {a.id, b.id}, {});
        Offload(*service, {a, b});
        const uint64_t filled = TotalUsage(*service).used_bytes;
        const uint64_t capacity = TotalUsage(*service).capacity_bytes;
        const uint64_t on_b = UsageWithout(*service, {"a"}).used_bytes;
        EXPECT_GE(filled, 52 * kBig) << ToString(mode);
        EXPECT_GE(on_b, 12 * kBig) << ToString(mode);
        EXPECT_EQ(WatermarkUsage(*service).capacity_bytes, capacity);
        std::this_thread::sleep_for(1500ms);
        EXPECT_EQ(TotalUsage(*service).used_bytes, filled) << ToString(mode);
        // B sub-healthy: A alone, 62.5%: evicted down to about the low
        // watermark (40%), B untouched.
        PublishHeartbeats(*service, {a.id}, {b.id});
        const auto live = WatermarkUsage(*service);
        EXPECT_EQ(live.capacity_bytes, capacity / 2) << ToString(mode);
        EXPECT_EQ(live.used_bytes, filled - on_b) << ToString(mode);
        EXPECT_TRUE(WaitFor([&] {
            return WatermarkUsage(*service).used_ratio() <= 0.5;
        })) << ToString(mode);
        EXPECT_LT(TotalUsage(*service).used_bytes, filled) << ToString(mode);
        EXPECT_EQ(UsageWithout(*service, {"a"}).used_bytes, on_b)
            << ToString(mode);
        for (int i = 0; i < 12; ++i) {
            EXPECT_TRUE(Exists(*service, "b-" + std::to_string(i)))
                << ToString(mode) << " " << i;
        }
    }
}

// By lease too, and with the fenced memory the oldest: it heads every
// memory list, but the walk moves it to the pending lists and evicts from
// the live segments down to the watermark. Small values and no offload, so
// that nothing is pinned.
TEST_F(ClientStateTest, ByLeaseTheFencedMemoryDoesNotHoldEvictionBack) {
    auto config = Config(CrossHostReplicaMode::OFF, /*offload=*/false);
    config.eviction_high_watermark_ratio = 0.5;
    config.eviction_ratio = 0.1;
    config.enable_global_lru_eviction = true;
    auto service = std::make_unique<MasterService>(config);
    const auto a = MountClient(*service, "a", 0x10000000000, "10.4.0.1",
                               /*disk=*/false);
    const auto b = MountClient(*service, "b", 0x20000000000, "10.4.0.2",
                               /*disk=*/false);
    // B 6 MiB of 16, A 9 MiB: 46.9% of the whole; A alone 56.25%, its
    // target (down to 40%) 2.6 MiB, less than B holds. B filled with A
    // fenced (37.5% of B), A with both live.
    constexpr int kOnB = 6 * 256;
    constexpr int kOnA = 9 * 256;
    PublishHeartbeats(*service, {b.id}, {a.id});
    std::vector<std::string> on_b_keys;
    for (int i = 0; i < kOnB; ++i) {
        on_b_keys.push_back("b-" + std::to_string(i));
        ASSERT_EQ(Put(*service, b, on_b_keys.back(), "b"),
                  std::vector<std::string>{"10.4.0.2:b"})
            << i;
    }
    PublishHeartbeats(*service, {a.id, b.id}, {});
    std::vector<std::string> on_a_keys;
    for (int i = 0; i < kOnA; ++i) {
        on_a_keys.push_back("fill-" + std::to_string(i));
        ASSERT_EQ(Put(*service, a, on_a_keys.back(), "a"),
                  std::vector<std::string>{"10.4.0.1:a"})
            << i;
    }
    // B's leased 10 minutes ago, A's 5 to 8: B's are the oldest.
    const auto minute = std::chrono::floor<std::chrono::minutes>(
        std::chrono::system_clock::now());
    for (const auto& key : on_b_keys) SetLease(*service, key, minute - 10min);
    for (size_t i = 0; i < on_a_keys.size(); ++i) {
        SetLease(*service, on_a_keys[i],
                 minute - std::chrono::minutes(5 + i % 4));
    }
    const uint64_t filled = TotalUsage(*service).used_bytes;
    const uint64_t on_b = UsageWithout(*service, {"a"}).used_bytes;
    std::this_thread::sleep_for(1500ms);
    EXPECT_EQ(TotalUsage(*service).used_bytes, filled);

    PublishHeartbeats(*service, {a.id}, {b.id});
    EXPECT_TRUE(
        WaitFor([&] { return WatermarkUsage(*service).used_ratio() <= 0.5; }));
    EXPECT_EQ(UsageWithout(*service, {"a"}).used_bytes, on_b);
    for (const auto& key : on_b_keys) {
        EXPECT_TRUE(Exists(*service, key)) << key;
    }
}

// Fencing that would leave no healthy client's memory segment (every one
// sub-healthy, on fewer than 3 hosts: a two-host cluster whose pings both
// lag) is a group event too: none is fenced, counted.
TEST_F(ClientStateTest, NoHealthySegmentLeftSuspendsTheFence) {
    for (const auto mode : Modes()) {
        auto service = std::make_unique<MasterService>(Config(mode));
        const auto a = MountClient(*service, "a", 0x10000000000, "10.9.0.1");
        const auto b = MountClient(*service, "b", 0x20000000000, "10.9.0.2");
        auto& metrics = MasterMetricManager::instance();
        const int64_t suspended = metrics.get_allocation_fence_suspended();
        PublishHeartbeats(*service, {a.id}, {b.id});
        EXPECT_EQ(FencedSegments(*service), std::set<std::string>{"b"})
            << ToString(mode);
        PublishHeartbeats(*service, {}, {a.id, b.id});
        EXPECT_TRUE(FencedSegments(*service).empty()) << ToString(mode);
        EXPECT_FALSE(Fenced(*service, a.id));
        EXPECT_EQ(metrics.get_client_state("sub_healthy"), 2);
        EXPECT_EQ(metrics.get_allocation_fence_suspended(), suspended + 1);
        EXPECT_FALSE(Put(*service, a, "both-lost").empty()) << ToString(mode);
        PublishHeartbeats(*service, {b.id}, {a.id});
        EXPECT_EQ(FencedSegments(*service), std::set<std::string>{"a"});
        EXPECT_EQ(metrics.get_allocation_fence_suspended(), suspended + 1);
    }
}

// An expired client is not counted heartbeat-lost (master_heartbeat_lost_
// clients: not yet expired), but expired (master_client_state).
TEST_F(ClientStateTest, ExpiredClientsAreNotHeartbeatLost) {
    for (const auto mode : Modes()) {
        auto service = std::make_unique<MasterService>(Config(mode));
        const auto x = MountClient(*service, "x", 0x10000000000, "10.10.0.1");
        const auto y = MountClient(*service, "y", 0x20000000000, "10.10.0.2");
        const auto z = MountClient(*service, "z", 0x30000000000, "10.10.0.3");
        MarkExpired(*service, x.id, std::chrono::steady_clock::now() - 10s);
        PublishHeartbeats(*service, {y.id}, {z.id});
        auto& metrics = MasterMetricManager::instance();
        EXPECT_EQ(metrics.get_heartbeat_lost_clients(), 1) << ToString(mode);
        EXPECT_EQ(metrics.get_client_state("expired"), 1) << ToString(mode);
        EXPECT_EQ(metrics.get_client_state("sub_healthy"), 1);
    }
}

// ---------------------------------------------------------------------------
// 3.2: past the TTL.
// ---------------------------------------------------------------------------

// A client past its TTL keeps its local disk: its replicas stay registered,
// none readable (a miss), its capacity left out, its memory segments
// unmounted as before. A put of a key it alone has clears its replica.
// mem1_ssd2: the other host's copy is read meanwhile.
TEST_F(ClientStateTest, AnExpiredClientKeepsItsDiskReplicasUnreadable) {
    for (const auto mode : Modes()) {
        auto service = std::make_unique<MasterService>(
            Config(mode, /*offload=*/true, /*live_ttl_s=*/1));
        Pinger pinger(*service);
        const auto x = MountClient(*service, "x", 0x10000000000, "10.5.0.1");
        const auto y = MountClient(*service, "y", 0x20000000000, "10.5.0.2");
        pinger.Add(x.id);
        pinger.Add(y.id);
        ASSERT_TRUE(service->ReportSsdCapacity(x.id, 1 << 30).has_value());
        // "konly" on X's disk alone; "kx" put on X (mem1_ssd2: its second
        // copy on Y), offloaded.
        ASSERT_TRUE(OnDisk(*service, x, "konly").has_value());
        ASSERT_FALSE(Put(*service, x, "kx", "x").empty());
        Offload(*service, {x, y});
        const bool dual = mode == CrossHostReplicaMode::MEM1_SSD2;
        EXPECT_EQ(DiskOwners(*service, "kx"),
                  (dual ? std::set<UUID>{x.id, y.id} : std::set<UUID>{x.id}))
            << ToString(mode);
        auto& metrics = MasterMetricManager::instance();
        const int64_t capacity = metrics.get_total_file_capacity();
        pinger.Remove(x.id);
        ASSERT_TRUE(WaitFor([&] { return Expired(*service, x.id); }))
            << ToString(mode);
        EXPECT_TRUE(DiskMounted(*service, x.id));
        EXPECT_TRUE(WaitFor([&] { return !SegmentMounted(*service, "x"); }));
        EXPECT_EQ(metrics.get_total_file_capacity(), capacity - (1 << 30))
            << ToString(mode);
        EXPECT_TRUE(
            WaitFor([&] { return metrics.get_client_state("expired") == 1; }));
        // Registered, unreadable.
        EXPECT_EQ(DiskOwners(*service, "konly"), std::set<UUID>{x.id});
        EXPECT_FALSE(Exists(*service, "konly")) << ToString(mode);
        EXPECT_FALSE(ReadableDiskOwners(*service, "konly").has_value());
        const auto ec =
            service->BatchGetReplicaListEc({"konly"}, TenantId::Default());
        EXPECT_FALSE(ec.replicas.at(0).has_value()) << ToString(mode);
        EXPECT_EQ(Exists(*service, "kx"), dual) << ToString(mode);
        if (dual) {
            EXPECT_EQ(ReadableDiskOwners(*service, "kx"), std::set<UUID>{y.id});
        }
        // A put of "konly" goes on and clears X's replica.
        ReplicateConfig config;
        config.replica_num = 1;
        config.preferred_segments = {"y"};
        ASSERT_TRUE(
            service
                ->PutStart(y.id, "konly", TenantId::Default(), kValue, config)
                .has_value())
            << ToString(mode);
        EXPECT_TRUE(DiskOwners(*service, "konly").empty()) << ToString(mode);
    }
}

// Back, the same instance (it pings again): its replicas are readable at
// once, with no registration (no rescan); mem1_ssd2 has both copies again.
// A capacity it reports while expired stays out of the capacity metric until
// it is back.
TEST_F(ClientStateTest, TheSameInstanceIsBackWithoutARescan) {
    for (const auto mode : Modes()) {
        auto service = std::make_unique<MasterService>(
            Config(mode, /*offload=*/true, /*live_ttl_s=*/1));
        Pinger pinger(*service);
        const auto x = MountClient(*service, "x", 0x10000000000, "10.6.0.1");
        const auto y = MountClient(*service, "y", 0x20000000000, "10.6.0.2");
        pinger.Add(x.id);
        pinger.Add(y.id);
        ASSERT_TRUE(service->ReportSsdCapacity(x.id, 1 << 30).has_value());
        ASSERT_TRUE(OnDisk(*service, x, "konly").has_value());
        ASSERT_FALSE(Put(*service, x, "kx", "x").empty());
        Offload(*service, {x, y});
        auto& metrics = MasterMetricManager::instance();
        const int64_t capacity = metrics.get_total_file_capacity();
        pinger.Remove(x.id);
        ASSERT_TRUE(WaitFor([&] { return Expired(*service, x.id); }))
            << ToString(mode);
        EXPECT_FALSE(Exists(*service, "konly"));
        EXPECT_EQ(metrics.get_total_file_capacity(), capacity - (1 << 30));
        ASSERT_TRUE(
            service->ReportSsdCapacity(x.id, int64_t{2} << 30).has_value());
        EXPECT_EQ(metrics.get_total_file_capacity(), capacity - (1 << 30));
        pinger.Add(x.id);
        ASSERT_TRUE(WaitFor([&] { return !Expired(*service, x.id); }))
            << ToString(mode);
        EXPECT_EQ(metrics.get_total_file_capacity(), capacity + (1 << 30))
            << ToString(mode);
        EXPECT_TRUE(Exists(*service, "konly")) << ToString(mode);
        EXPECT_EQ(ReadableDiskOwners(*service, "konly"), std::set<UUID>{x.id});
        EXPECT_EQ(ReadableDiskOwners(*service, "kx"),
                  (mode == CrossHostReplicaMode::MEM1_SSD2
                       ? std::set<UUID>{x.id, y.id}
                       : std::set<UUID>{x.id}))
            << ToString(mode);
        EXPECT_TRUE(DiskMounted(*service, x.id));
        EXPECT_EQ(metrics.get_client_state("expired"), 0);
    }
}

// ---------------------------------------------------------------------------
// 3.3: delisted.
// ---------------------------------------------------------------------------

// --client_delist_s after its TTL: its local disk unmounted, its replicas
// removed; back, it rescans.
TEST_F(ClientStateTest, DelistedAfterClientDelistS) {
    for (const auto mode : Modes()) {
        auto config = Config(mode, /*offload=*/true, /*live_ttl_s=*/1);
        config.client_delist_s = 2;
        auto service = std::make_unique<MasterService>(config);
        Pinger pinger(*service);
        const auto x = MountClient(*service, "x", 0x10000000000, "10.7.0.1");
        const auto y = MountClient(*service, "y", 0x20000000000, "10.7.0.2");
        pinger.Add(x.id);
        pinger.Add(y.id);
        ASSERT_TRUE(OnDisk(*service, x, "konly").has_value());
        pinger.Remove(x.id);
        ASSERT_TRUE(WaitFor([&] { return Expired(*service, x.id); }))
            << ToString(mode);
        const auto expired_at = std::chrono::steady_clock::now();
        ASSERT_TRUE(WaitFor([&] { return !DiskMounted(*service, x.id); }))
            << ToString(mode);
        EXPECT_GE(std::chrono::steady_clock::now() - expired_at, 1500ms);
        EXPECT_FALSE(Expired(*service, x.id));
        ASSERT_TRUE(WaitForUnmountCleanup(*service));
        EXPECT_TRUE(DiskOwners(*service, "konly").empty()) << ToString(mode);
    }
}

// A new instance (another client id) at its disk endpoint (ip:port) delists
// it at once: one registering there once it expired, or one already there
// when it expires. Another port of the host is no new instance.
TEST_F(ClientStateTest, ANewInstanceAtTheDiskEndpointDelistsAtOnce) {
    for (const auto mode : Modes()) {
        for (bool before : {false, true}) {
            auto service = std::make_unique<MasterService>(
                Config(mode, /*offload=*/true, /*live_ttl_s=*/1));
            Pinger pinger(*service);
            const auto x =
                MountClient(*service, "x", 0x10000000000, "10.8.0.1");
            const auto neighbor =
                MountClient(*service, "n", 0x30000000000, "10.8.0.1");
            pinger.Add(x.id);
            pinger.Add(neighbor.id);
            ASSERT_TRUE(OnDisk(*service, x, "konly").has_value());
            // The same host, another port.
            ASSERT_TRUE(
                OnDisk(*service, neighbor, "kn", "10.8.0.1:17814").has_value());
            const auto renewed =
                MountClient(*service, "r", 0x20000000000, "10.8.0.1");
            pinger.Add(renewed.id);
            if (before) {
                ASSERT_TRUE(OnDisk(*service, renewed, "kr").has_value());
            }
            pinger.Remove(x.id);
            if (!before) {
                ASSERT_TRUE(WaitFor([&] { return Expired(*service, x.id); }))
                    << ToString(mode);
                ASSERT_TRUE(OnDisk(*service, renewed, "kr").has_value());
            }
            ASSERT_TRUE(WaitFor([&] { return !DiskMounted(*service, x.id); }))
                << ToString(mode) << " " << before;
            EXPECT_FALSE(Expired(*service, x.id));
            ASSERT_TRUE(WaitForUnmountCleanup(*service));
            EXPECT_TRUE(DiskOwners(*service, "konly").empty())
                << ToString(mode) << " " << before;
            // The others stay.
            EXPECT_TRUE(DiskMounted(*service, neighbor.id));
            EXPECT_TRUE(DiskMounted(*service, renewed.id));
            EXPECT_TRUE(Exists(*service, "kn"));
            EXPECT_TRUE(Exists(*service, "kr"));
        }
    }
}

}  // namespace test
}  // namespace mooncake
