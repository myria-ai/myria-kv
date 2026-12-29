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

#include "master_service.h"

#include <glog/logging.h>
#include <gtest/gtest.h>

#include <algorithm>
#include <atomic>
#include <chrono>
#include <condition_variable>
#include <filesystem>
#include <fstream>
#include <functional>
#include <future>
#include <limits>
#include <map>
#include <memory>
#include <mutex>
#include <random>
#include <set>
#include <sstream>
#include <string>
#include <string_view>
#include <thread>
#include <unistd.h>
#include <vector>

#include "ha/simple_ha/simple_ha_checkpoint_fetcher.h"
#include "ha/simple_ha/simple_ha_checkpoint_serve_pool.h"
#include "ha/simple_ha/simple_ha_metrics.h"
#include "ha/simple_ha/simple_ha_promotion.h"
#include "ha/simple_ha/simple_ha_wal_applier.h"
#include "ha/simple_ha/simple_ha_wal_codec.h"
#include "tenant_quota_policy_store.h"

namespace mooncake::test {

class MasterServiceSimpleHATest : public ::testing::Test {
   protected:
    static constexpr const char* kIncarnation = "test-incarnation";
    static constexpr size_t kSegmentBase = 0x300000000;
    static constexpr size_t kSegmentSize = 1024 * 1024 * 16;

    MasterServiceConfig MakeConfig(bool enable_simple_ha = true,
                                   uint64_t lease_ttl_ms = 50) {
        return MasterServiceConfig::builder()
            .set_default_kv_lease_ttl(lease_ttl_ms)
            .set_enable_simple_ha(enable_simple_ha)
            .set_simple_ha_wal_slots(1024)
            .set_simple_ha_incarnation(kIncarnation)
            .build();
    }

    // A Simple HA node that starts as a standby (no leader WAL).
    MasterServiceConfig MakeStandbyConfig(uint64_t lease_ttl_ms = 50) {
        return MasterServiceConfig::builder()
            .set_default_kv_lease_ttl(lease_ttl_ms)
            .set_enable_simple_ha(true)
            .set_simple_ha_wal_slots(1024)
            .build();
    }

    struct Mounted {
        Segment segment;
        UUID client_id;
    };

    Mounted Mount(MasterService& service, const std::string& name) {
        Mounted mounted;
        mounted.segment.id = generate_uuid();
        mounted.segment.name = name;
        mounted.segment.base = kSegmentBase;
        mounted.segment.size = kSegmentSize;
        mounted.segment.te_endpoint = name + "-endpoint";
        mounted.client_id = generate_uuid();
        auto result = service.MountSegment(mounted.segment, mounted.client_id);
        EXPECT_TRUE(result.has_value());
        return mounted;
    }

    void Put(MasterService& service, const Mounted& mounted,
             const std::string& key, size_t size = 1024,
             const std::string& group_id = {},
             const TenantId& tenant = TenantId::Default()) {
        ReplicateConfig config;
        config.replica_num = 1;
        config.preferred_segments = {mounted.segment.name};
        if (!group_id.empty()) {
            config.group_ids = std::vector<std::string>{group_id};
        }
        auto start =
            service.PutStart(mounted.client_id, key, tenant, size, config);
        ASSERT_TRUE(start.has_value()) << key << ": " << start.error();
        auto end =
            service.PutEnd(mounted.client_id, key, tenant, ReplicaType::MEMORY);
        ASSERT_TRUE(end.has_value()) << key << ": " << end.error();
    }

    // Overwrites `key` with a new buffer.
    void Upsert(MasterService& service, const Mounted& mounted,
                const std::string& key, size_t size = 1024) {
        ReplicateConfig config;
        config.replica_num = 1;
        config.preferred_segments = {mounted.segment.name};
        ASSERT_TRUE(service
                        .UpsertStart(mounted.client_id, key,
                                     TenantId::Default(), size, config)
                        .has_value());
        ASSERT_TRUE(service
                        .UpsertEnd(mounted.client_id, key, TenantId::Default(),
                                   ReplicaType::MEMORY)
                        .has_value());
    }

    // `count` default-tenant keys "<prefix>-<n>" whose checkpoint shard is in
    // [first_shard, end_shard).
    static std::vector<std::string> KeysInShards(const std::string& prefix,
                                                 uint32_t first_shard,
                                                 uint32_t end_shard,
                                                 size_t count) {
        std::vector<std::string> keys;
        ha::simple_ha::ObjectRecord record;
        record.tenant_id = TenantId::Default();
        for (int n = 0; keys.size() < count; ++n) {
            record.key = prefix + "-" + std::to_string(n);
            const uint32_t shard = ha::simple_ha::ObjectRecordShardIndex(
                record, ha::simple_ha::kCheckpointShardCount);
            if (shard >= first_shard && shard < end_shard) {
                keys.push_back(record.key);
            }
        }
        return keys;
    }

    // The records of a local checkpoint in a comparable form: "tenant/key" ->
    // size and replica locations, "segment/<id>" -> name.
    static std::map<std::string, std::string> Describe(
        const ha::simple_ha::LocalCheckpoint& checkpoint) {
        std::map<std::string, std::string> described;
        for (const auto& object : checkpoint.SnapshotObjects()) {
            std::vector<std::string> replicas;
            for (const auto& replica : object.replicas) {
                std::string location =
                    std::to_string(static_cast<int>(replica.status));
                if (replica.is_memory_replica()) {
                    const auto& buffer =
                        replica.get_memory_descriptor().buffer_descriptor;
                    location += "@" + buffer.transport_endpoint_ + "+" +
                                std::to_string(buffer.buffer_address_);
                }
                replicas.push_back(std::move(location));
            }
            std::sort(replicas.begin(), replicas.end());
            std::string value = std::to_string(object.size);
            for (const auto& location : replicas) {
                value += " " + location;
            }
            described[object.tenant_id.value() + "/" + object.key] = value;
        }
        for (const auto& segment : checkpoint.SnapshotSegments()) {
            described["segment/" + UuidToString(segment.id)] = segment.name;
        }
        return described;
    }

    // Address of the single memory replica of `key`.
    static uintptr_t MemoryAddress(MasterService& service,
                                   const std::string& key) {
        auto replicas = service.GetReplicaList(key, TenantId::Default());
        EXPECT_TRUE(replicas.has_value());
        if (!replicas || replicas->replicas.empty() ||
            !replicas->replicas[0].is_memory_replica()) {
            return 0;
        }
        return replicas->replicas[0]
            .get_memory_descriptor()
            .buffer_descriptor.buffer_address_;
    }

    static std::chrono::system_clock::time_point LeaseFloor(
        MasterService& service) {
        return std::chrono::system_clock::time_point(
            std::chrono::system_clock::duration(
                service.simple_ha_lease_floor_.load()));
    }

    // Pulls a full checkpoint from `leader` into `target` through the leader's
    // RPC handlers, the way the standby sync controller does. `before_shard`
    // runs before the first page of each shard is fetched. `workers` > 1
    // fetches and merges shards concurrently, a whole shard per request.
    ha::simple_ha::CheckpointSyncResult SyncCheckpoint(
        MasterService& leader, ha::simple_ha::LocalCheckpoint& target,
        std::function<void(uint32_t tenant_index, uint32_t shard_index)>
            before_shard = nullptr,
        uint32_t workers = 1, MasterService* standby = nullptr) {
        std::string leader_incarnation;
        auto begin_fn = [&]()
            -> tl::expected<ha::simple_ha::CheckpointFetchBegin, std::string> {
            auto begin = leader.BeginCheckpoint();
            if (!begin) {
                return tl::make_unexpected(
                    std::string("BeginCheckpoint failed"));
            }
            ha::simple_ha::CheckpointFetchBegin result;
            result.status =
                static_cast<ha::simple_ha::CheckpointStatus>(begin->status);
            result.checkpoint_id = begin->checkpoint_id;
            result.incarnation = begin->incarnation;
            result.base_seq = begin->base_seq;
            result.tenants = begin->tenants;
            result.shard_count = begin->shard_count;
            leader_incarnation = begin->incarnation;
            if (result.status == ha::simple_ha::CheckpointStatus::kOk) {
                auto segments =
                    ha::simple_ha::DecodeSegmentRecords(begin->segments);
                if (!segments) {
                    return tl::make_unexpected(segments.error());
                }
                result.segments = std::move(*segments);
            }
            return result;
        };
        auto chunk_fn = [&](const ha::simple_ha::IncarnationId& session_id,
                            const std::string& checkpoint_id,
                            uint32_t tenant_index, uint32_t shard_index,
                            uint64_t offset, uint32_t max_bytes)
            -> tl::expected<ha::simple_ha::CheckpointFetchChunk, std::string> {
            if (before_shard && offset == 0) {
                before_shard(tenant_index, shard_index);
            }
            SimpleHACheckpointChunkRequest request;
            request.session_id = session_id;
            request.checkpoint_id = checkpoint_id;
            request.tenant_index = tenant_index;
            request.shard_index = shard_index;
            request.offset = offset;
            request.max_bytes = max_bytes;
            auto chunk = leader.CheckpointChunk(request);
            if (!chunk) {
                return tl::make_unexpected(
                    std::string("CheckpointChunk failed"));
            }
            ha::simple_ha::CheckpointFetchChunk result;
            result.status =
                static_cast<ha::simple_ha::CheckpointStatus>(chunk->status);
            result.checkpoint_id = chunk->checkpoint_id;
            result.incarnation = chunk->incarnation;
            result.data = chunk->data;
            result.next_offset = chunk->next_offset;
            result.total_size = chunk->total_size;
            result.done = chunk->done;
            return result;
        };
        ha::simple_ha::CheckpointFetchOptions options;
        options.workers = workers;
        if (standby != nullptr) {
            options.pool = standby->GetSimpleHAStandbyPool();
            options.segment_pool = standby->GetSimpleHASegmentPool();
        }
        options.max_chunk_bytes = workers > 1
                                      ? ha::simple_ha::kCheckpointShardPageBytes
                                      : ha::simple_ha::kCheckpointChunkBytes;
        options.base_check_interval = std::chrono::milliseconds(0);
        ha::simple_ha::SimpleHACheckpointFetcher fetcher(
            target, begin_fn, chunk_fn,
            [&](ha::simple_ha::WalSeq base_seq) {
                if (leader_incarnation.empty()) {
                    return false;
                }
                auto pull = leader.PullWal(leader_incarnation, base_seq + 1, 1);
                return pull.has_value() &&
                       pull->status !=
                           static_cast<uint8_t>(
                               ha::simple_ha::SimpleHAPullStatus::kGap) &&
                       pull->status != static_cast<uint8_t>(
                                           ha::simple_ha::SimpleHAPullStatus::
                                               kInvalidSequence);
            },
            options);
        return fetcher.Sync();
    }

    // One standby pull: applies everything after `target.applied_seq()` and
    // records the leader's progress, like SimpleHAStandbyPuller.
    static void PullAndApply(MasterService& leader,
                             ha::simple_ha::LocalCheckpoint& target) {
        auto pull =
            leader.PullWal(target.incarnation(), target.applied_seq() + 1, 0);
        ASSERT_TRUE(pull.has_value());
        std::vector<ha::simple_ha::WalEntry> entries;
        for (const auto& wire : pull->entries) {
            auto entry = ha::simple_ha::DecodeWalEntry(wire);
            ASSERT_TRUE(entry.has_value()) << entry.error();
            entries.push_back(std::move(*entry));
        }
        ASSERT_TRUE(ha::simple_ha::ApplyWalBatch(target, entries).success);
        target.NoteWalProgress(pull->last_seq);
    }

    std::vector<std::shared_ptr<const ha::simple_ha::WalEntry>> PullAll(
        MasterService& service) {
        auto result = service.simple_ha_wal_->PullWal(
            kIncarnation, 1, ha::simple_ha::kMaxPullWalBatchEntries);
        EXPECT_TRUE(result.status == ha::simple_ha::SimpleHAPullStatus::kOk ||
                    result.status ==
                        ha::simple_ha::SimpleHAPullStatus::kCaughtUp);
        return result.entries;
    }

    static bool HasWal(MasterService& service) {
        return service.simple_ha_wal_ != nullptr;
    }

    // A move-drain in progress answers the probe from its recorded state.
    static bool HasDemotionState(MasterService& service) {
        std::lock_guard<std::mutex> lock(service.simple_ha_demotion_mutex_);
        return service.simple_ha_demotion_state_.has_value();
    }

    static std::weak_ptr<ha::simple_ha::SimpleHAWal> WatchWal(
        MasterService& service) {
        return service.simple_ha_wal_;
    }

    static std::string WalIncarnation(MasterService& service) {
        return service.simple_ha_wal_->incarnation();
    }

    // Appends a DEL entry to the leader's WAL directly.
    static void AppendWalDel(MasterService& service, const std::string& key) {
        service.simple_ha_wal_->AppendDel(TenantId::Default(), key);
    }

    static ha::simple_ha::WalSeq WalLastSeq(MasterService& service) {
        return service.simple_ha_wal_->last_seq();
    }

    // The eviction thread commits an unmount once it has swept every shard.
    static bool WaitForUnmountCleanup(MasterService& service) {
        return service.WaitForUnmountCleanupForTesting(
            std::chrono::seconds(30));
    }

    static void PauseUnmountCleanup(MasterService& service, bool paused) {
        service.unmount_cleanup_paused_for_testing_.store(paused);
        if (paused) {
            // Let a loop that read the flag before it was set finish its step.
            std::this_thread::sleep_for(std::chrono::milliseconds(50));
        }
    }

    static bool LocalDiskBeingCleanedUp(MasterService& service,
                                        const UUID& owner) {
        return service.IsLocalDiskBeingCleanedUp(owner);
    }

    static void EnqueueHolderPromotionsCleanup(MasterService& service,
                                               const UUID& holder_id) {
        MasterService::UnmountCleanupTarget target;
        target.kind =
            MasterService::UnmountCleanupTarget::Kind::kHolderPromotions;
        target.id = holder_id;
        target.client_id = holder_id;
        target.action = "cancel_expired_holder_promotions";
        service.EnqueueUnmountCleanup(std::move(target));
    }

    static void SetLocalDiskUnmountObserver(MasterService& service,
                                            std::function<void()> observer) {
        service.simple_ha_local_disk_unmount_observer_for_testing_ =
            std::move(observer);
    }

    // Runs `action` on another thread once the next client expiry's replica
    // sweep is done, while the monitor thread waits (it holds the snapshot
    // lock, which the action's RPCs take too); sets `done` after it.
    static void AfterExpirySweep(MasterService& service,
                                 std::function<void()> action,
                                 std::atomic<bool>& done) {
        service.client_expiry_observer_for_testing_ =
            [action = std::move(action), &done,
             fired = false](MasterService::ClientExpiryStep step) mutable {
                if (step != MasterService::ClientExpiryStep::kSwept || fired) {
                    return;
                }
                fired = true;
                std::async(std::launch::async, action).get();
                done.store(true);
            };
    }

    // The gate answer of a Simple HA node that is not serving.
    template <typename T>
    static void ExpectGated(const tl::expected<T, ErrorCode>& result,
                            const char* call) {
        ASSERT_FALSE(result.has_value()) << call;
        EXPECT_EQ(result.error(), ErrorCode::UNAVAILABLE_IN_CURRENT_STATUS)
            << call;
    }

    // Anything but the gate answer: a value or the call's own error.
    template <typename T>
    static void ExpectNotGated(const tl::expected<T, ErrorCode>& result,
                               const char* call) {
        EXPECT_TRUE(result.has_value() ||
                    result.error() != ErrorCode::UNAVAILABLE_IN_CURRENT_STATUS)
            << call;
    }

    static std::vector<ha::simple_ha::WalEntry> Copies(
        const std::vector<std::shared_ptr<const ha::simple_ha::WalEntry>>&
            entries) {
        std::vector<ha::simple_ha::WalEntry> copies;
        copies.reserve(entries.size());
        for (const auto& entry : entries) {
            copies.push_back(*entry);
        }
        return copies;
    }

    void WritesDuringTheScanConverge(ha::simple_ha::LocalCheckpoint& standby);
    void UnmountReplayMatchesLeader(ha::simple_ha::LocalCheckpoint& standby);

    static ha::simple_ha::SimpleHADrainStats DrainStats(
        MasterService& service) {
        return service.simple_ha_last_drain_stats_;
    }

    static ha::simple_ha::SimpleHARestoreStats RestoreStats(
        MasterService& service) {
        return service.simple_ha_last_restore_stats_;
    }

    static std::vector<std::string> MountedSegmentNames(
        MasterService& service) {
        auto segment_access = service.segment_manager_.getSegmentAccess();
        std::vector<std::pair<Segment, UUID>> segments;
        segment_access.GetAllSegments(segments);
        std::vector<std::string> names;
        for (const auto& [segment, client_id] : segments) {
            names.push_back(segment.name);
        }
        return names;
    }

    static std::optional<LocalSsdManager::Usage> LocalDiskUsage(
        MasterService& service, const UUID& client_id) {
        return service.local_ssd_manager_.GetUsage(client_id);
    }

    // mem1_ssd_ecN: `client` degraded at the master as the client monitor
    // makes it when it expires (erasure-coding.md 7.1).
    // `client` past its TTL, its local disk kept, as the client monitor
    // makes it (client-state.md 3.2); and the monitor's delisting round.
    static void MarkExpired(MasterService& service, const UUID& client) {
        service.MarkClientExpired(client, std::chrono::steady_clock::now(),
                                  /*new_instance=*/false);
    }
    static void CheckExpired(MasterService& service,
                             std::chrono::steady_clock::time_point now) {
        service.CheckExpiredClients(now);
    }

    static void DegradeEcClient(MasterService& service, const UUID& client) {
        service.MarkClientExpired(client, std::chrono::steady_clock::now(),
                                  /*new_instance=*/false);
        service.EcBucketManagerForTesting()->DegradeClient(client);
    }

    static double MemoryUsedRatio(MasterService& service) {
        return service.segment_manager_.GetMemoryUsage().used_ratio();
    }

    static LocalSsdPersistedState LocalDiskState(MasterService& service) {
        return service.local_ssd_manager_.ExportPersistedState();
    }

    static size_t OkClientCount(MasterService& service) {
        std::shared_lock<std::shared_mutex> lock(service.client_mutex_);
        return service.ok_client_.size();
    }

    static uint64_t ServingObjectCount(MasterService& service) {
        return service.CountSimpleHAObjects();
    }

    // A config whose client monitor expires a silent client after 1s.
    MasterServiceConfig MakeShortTtlConfig(uint32_t restored_client_grace_ms) {
        return MasterServiceConfig::builder()
            .set_default_kv_lease_ttl(50)
            .set_enable_simple_ha(true)
            .set_simple_ha_wal_slots(1024)
            .set_simple_ha_incarnation(kIncarnation)
            .set_client_live_ttl_sec(1)
            .set_simple_ha_restored_client_grace_ms(restored_client_grace_ms)
            .build();
    }

    // Counts the client monitor's expiries of one client while it lives.
    class ClientExpiryCounter : public google::LogSink {
       public:
        explicit ClientExpiryCounter(const UUID& client_id) {
            std::ostringstream line;
            line << "client_id=" << client_id << ", action=client_expired";
            needle_ = line.str();
            google::AddLogSink(this);
        }
        ~ClientExpiryCounter() override { google::RemoveLogSink(this); }

        void send(google::LogSeverity, const char*, const char*, int,
                  const struct ::tm*, const char* message,
                  size_t message_len) override {
            if (std::string_view(message, message_len).find(needle_) !=
                std::string_view::npos) {
                count_.fetch_add(1);
            }
        }

        int count() const { return count_.load(); }

       private:
        std::string needle_;
        std::atomic<int> count_{0};
    };

    // Polls `done` every 100ms; true once it holds, false after `timeout`.
    static bool Eventually(const std::function<bool()>& done,
                           std::chrono::milliseconds timeout) {
        const auto deadline = std::chrono::steady_clock::now() + timeout;
        while (!done()) {
            if (std::chrono::steady_clock::now() >= deadline) {
                return false;
            }
            std::this_thread::sleep_for(std::chrono::milliseconds(100));
        }
        return true;
    }

    static std::optional<std::string> GroupRoute(MasterService& service,
                                                 const std::string& key) {
        return service.GetGroupRoute(TenantId::Default(), key);
    }

    // Serving replicas of `key`, read without granting a lease.
    static std::vector<Replica::Descriptor> ServingReplicas(
        MasterService& service, const std::string& key) {
        MasterService::MetadataAccessorRO accessor(
            &service,
            MasterService::MakeObjectIdentity(key, TenantId::Default()));
        std::vector<Replica::Descriptor> replicas;
        if (accessor.Exists()) {
            const auto& metadata = accessor.Get();
            for (const auto& replica : metadata.GetAllReplicas()) {
                replicas.push_back(metadata.GetReplicaDescriptor(replica));
            }
        }
        return replicas;
    }

    // -- incident scenarios (tests at the end of the file) --

    // Requests that carry their keys (NotifyOffloadSuccess,
    // BatchEvictDiskReplica), processed on the eviction thread.
    static void PauseKeyedRequests(MasterService& service, bool paused) {
        service.keyed_requests_paused_for_testing_.store(paused);
        if (paused) {
            // Let a loop that read the flag before it was set finish its step.
            std::this_thread::sleep_for(std::chrono::milliseconds(50));
        }
    }

    static size_t PendingKeyedRequests(MasterService& service) {
        return service.keyed_requests_in_progress_.load();
    }

    // Objects with a completed LOCAL_DISK replica, summed over the shards.
    static long DiskObjectCount(MasterService& service) {
        long count = 0;
        for (size_t i = 0; i < MasterService::kNumShards; ++i) {
            MasterService::MetadataShardAccessorRO shard(&service, i);
            count += shard->disk_object_count;
        }
        return count;
    }

    // MasterService::ClientExpiryStep, for the test bodies: they are not
    // friends of MasterService.
    using ExpiryStep = MasterService::ClientExpiryStep;

    static void ObserveClientExpiries(
        MasterService& service, std::function<void(ExpiryStep)> observer) {
        service.client_expiry_observer_for_testing_ = std::move(observer);
    }

    void ClientExpiryAtScale(bool simple_ha);

    // -- cleanup sweeps and concurrent writes (tests at the end of the file) --

    // A leader whose WAL ring holds every entry of the sweep tests.
    MasterServiceConfig MakeSweepConfig() {
        auto config = MakeConfig();
        config.simple_ha_wal_slots = 1 << 21;
        // The clients do not ping; the cleanup runs on the eviction thread,
        // a few shards per loop, and must not race their expiry.
        config.client_live_ttl_sec = 3600;
        return config;
    }

    // Like Mount, with a segment of `size` bytes.
    Mounted MountSized(MasterService& service, const std::string& name,
                       size_t size) {
        Mounted mounted;
        mounted.segment.id = generate_uuid();
        mounted.segment.name = name;
        mounted.segment.base = kSegmentBase;
        mounted.segment.size = size;
        mounted.segment.te_endpoint = name + "-endpoint";
        mounted.client_id = generate_uuid();
        EXPECT_TRUE(service.MountSegment(mounted.segment, mounted.client_id)
                        .has_value());
        return mounted;
    }

    // Put without gtest assertions, for other threads and fill loops.
    static bool TryPut(MasterService& service, const Mounted& mounted,
                       const std::string& key, size_t size) {
        ReplicateConfig config;
        config.replica_num = 1;
        config.preferred_segments = {mounted.segment.name};
        return service
                   .PutStart(mounted.client_id, key, TenantId::Default(), size,
                             config)
                   .has_value() &&
               service
                   .PutEnd(mounted.client_id, key, TenantId::Default(),
                           ReplicaType::MEMORY)
                   .has_value();
    }

    // Applies everything the leader logged after the standby's applied
    // sequence, in as many pulls as that takes.
    static void PullAllAndApply(MasterService& leader,
                                ha::simple_ha::LocalCheckpoint& standby) {
        for (int pulls = 0;
             pulls < 1000 && standby.applied_seq() < WalLastSeq(leader);
             ++pulls) {
            PullAndApply(leader, standby);
            if (::testing::Test::HasFatalFailure()) {
                return;
            }
        }
        ASSERT_EQ(standby.applied_seq(), WalLastSeq(leader));
    }

    struct Alongside {
        // Calls that started and returned while the action ran.
        std::vector<size_t> during;
        // Calls that returned true.
        size_t calls{0};
    };

    // Calls op(0), op(1), ... on another thread, pausing `pause` between
    // calls, from before `action` runs on this thread until a few calls after
    // it returns; stops early once `op` returns false.
    static Alongside RunAlongside(
        const std::function<bool(size_t)>& op,
        const std::function<void()>& action,
        std::chrono::microseconds pause = std::chrono::microseconds(0)) {
        constexpr size_t kMarginCalls = 16;
        std::atomic<bool> running{false};
        std::atomic<bool> stop{false};
        std::atomic<bool> done{false};
        std::atomic<size_t> calls{0};
        Alongside result;
        std::thread worker([&] {
            for (size_t n = 0; !stop.load(); ++n) {
                const bool started_inside = running.load();
                if (!op(n)) {
                    break;
                }
                if (started_inside && running.load()) {
                    result.during.push_back(n);
                }
                calls.store(n + 1);
                if (pause.count() > 0) {
                    std::this_thread::sleep_for(pause);
                }
            }
            done.store(true);
        });
        const auto wait_for_calls = [&](size_t count) {
            while (calls.load() < count && !done.load()) {
                std::this_thread::yield();
            }
        };
        wait_for_calls(kMarginCalls);
        running.store(true);
        action();
        running.store(false);
        wait_for_calls(calls.load() + kMarginCalls);
        stop.store(true);
        worker.join();
        result.calls = calls.load();
        return result;
    }

    // "" when the descriptions match, else the count and a few keys of each
    // difference: the descriptions of the sweep tests are too large to print.
    static std::string DescribeDiff(
        const std::map<std::string, std::string>& standby,
        const std::map<std::string, std::string>& leader) {
        std::vector<std::string> extra;
        std::vector<std::string> missing;
        std::vector<std::string> different;
        for (const auto& [key, value] : standby) {
            const auto it = leader.find(key);
            if (it == leader.end()) {
                extra.push_back(key);
            } else if (it->second != value) {
                different.push_back(key);
            }
        }
        for (const auto& [key, value] : leader) {
            if (!standby.contains(key)) {
                missing.push_back(key);
            }
        }
        if (extra.empty() && missing.empty() && different.empty()) {
            return {};
        }
        std::ostringstream out;
        const auto list = [&](const char* what,
                              const std::vector<std::string>& keys) {
            out << what << ' ' << keys.size();
            for (size_t i = 0; i < keys.size() && i < 3; ++i) {
                out << (i == 0 ? " (" : ", ") << keys[i];
            }
            if (!keys.empty()) {
                out << (keys.size() > 3 ? ", ...)" : ")");
            }
            out << "; ";
        };
        list("only on the standby:", extra);
        list("missing on the standby:", missing);
        list("different:", different);
        return out.str();
    }
};

TEST_F(MasterServiceSimpleHATest, DisabledServiceHasNoWal) {
    MasterService service(MakeConfig(false));
    EXPECT_FALSE(HasWal(service));
}

// The standby places replicated buffers at their addresses, which only the
// offset allocator supports; without Simple HA any allocator is accepted.
TEST_F(MasterServiceSimpleHATest, RequiresTheOffsetAllocator) {
    auto config = MakeConfig();
    config.memory_allocator = BufferAllocatorType::CACHELIB;
    EXPECT_THROW(MasterService service(config), std::invalid_argument);

    config = MakeConfig(/*enable_simple_ha=*/false);
    config.memory_allocator = BufferAllocatorType::CACHELIB;
    EXPECT_NO_THROW(MasterService service(config));
}

TEST_F(MasterServiceSimpleHATest, MountPutRemoveProducePostImages) {
    MasterService service(MakeConfig());
    ASSERT_TRUE(HasWal(service));
    EXPECT_EQ(WalIncarnation(service), kIncarnation);

    const auto mounted = Mount(service, "segment-a");
    const std::string key = "object-a";
    Put(service, mounted, key);

    auto entries = PullAll(service);
    ASSERT_EQ(entries.size(), 2u);

    ASSERT_EQ(entries[0]->op, ha::simple_ha::WalOp::kMountSegment);
    const auto& segment =
        std::get<ha::simple_ha::SegmentRecord>(entries[0]->payload);
    EXPECT_EQ(segment.id, mounted.segment.id);
    EXPECT_EQ(segment.kind, ha::simple_ha::SegmentKind::kMemory);
    EXPECT_EQ(segment.te_endpoint, mounted.segment.te_endpoint);
    EXPECT_EQ(segment.base, mounted.segment.base);
    EXPECT_EQ(segment.size, mounted.segment.size);

    ASSERT_EQ(entries[1]->op, ha::simple_ha::WalOp::kSetObject);
    const auto& object =
        std::get<ha::simple_ha::ObjectRecord>(entries[1]->payload);
    EXPECT_EQ(object.key, key);
    EXPECT_EQ(object.tenant_id, TenantId::Default());
    EXPECT_EQ(object.size, 1024u);
    ASSERT_EQ(object.replicas.size(), 1u);
    EXPECT_EQ(object.replicas[0].status, ReplicaStatus::COMPLETE);

    auto remove = service.Remove(key, TenantId::Default(), /*force=*/true);
    ASSERT_TRUE(remove.has_value());

    entries = PullAll(service);
    ASSERT_EQ(entries.size(), 3u);
    ASSERT_EQ(entries[2]->op, ha::simple_ha::WalOp::kDelObject);
    EXPECT_EQ(std::get<ha::simple_ha::WalDelObject>(entries[2]->payload).key,
              key);
}

TEST_F(MasterServiceSimpleHATest,
       UnmountCarriesReplicaCleanupWithoutObjectEntries) {
    MasterService service(MakeConfig());
    const auto mounted = Mount(service, "segment-b");
    Put(service, mounted, "object-b");

    auto unmount =
        service.UnmountSegment(mounted.segment.id, mounted.client_id);
    ASSERT_TRUE(WaitForUnmountCleanup(service));
    ASSERT_TRUE(unmount.has_value());

    const auto entries = PullAll(service);
    ASSERT_EQ(entries.size(), 3u);
    EXPECT_EQ(entries[0]->op, ha::simple_ha::WalOp::kMountSegment);
    EXPECT_EQ(entries[1]->op, ha::simple_ha::WalOp::kSetObject);
    EXPECT_EQ(entries[2]->op, ha::simple_ha::WalOp::kUnmountSegment);
    EXPECT_EQ(
        std::get<ha::simple_ha::WalUnmountSegment>(entries[2]->payload)
            .segment_id,
        mounted.segment.id);
}

TEST_F(MasterServiceSimpleHATest, UpsertStartAndEndEmitPostImages) {
    MasterService service(MakeConfig());
    const auto mounted = Mount(service, "segment-c");
    const std::string key = "object-c";
    Put(service, mounted, key);

    ReplicateConfig config;
    config.replica_num = 1;
    config.preferred_segments = {mounted.segment.name};
    auto start = service.UpsertStart(mounted.client_id, key,
                                     TenantId::Default(), 1024, config);
    ASSERT_TRUE(start.has_value());
    auto end = service.UpsertEnd(mounted.client_id, key, TenantId::Default(),
                                 ReplicaType::MEMORY);
    ASSERT_TRUE(end.has_value());

    const auto entries = PullAll(service);
    ASSERT_EQ(entries.size(), 4u);
    EXPECT_EQ(entries[0]->op, ha::simple_ha::WalOp::kMountSegment);
    EXPECT_EQ(entries[1]->op, ha::simple_ha::WalOp::kSetObject);
    EXPECT_EQ(entries[2]->op, ha::simple_ha::WalOp::kSetObject);
    EXPECT_EQ(entries[3]->op, ha::simple_ha::WalOp::kSetObject);

    const auto& processing =
        std::get<ha::simple_ha::ObjectRecord>(entries[2]->payload);
    ASSERT_EQ(processing.replicas.size(), 1u);
    EXPECT_EQ(processing.replicas[0].status, ReplicaStatus::PROCESSING);

    const auto& complete =
        std::get<ha::simple_ha::ObjectRecord>(entries[3]->payload);
    ASSERT_EQ(complete.replicas.size(), 1u);
    EXPECT_EQ(complete.replicas[0].status, ReplicaStatus::COMPLETE);
}

// The leader returns up to the standby's max_entries
// (simple_ha_pull_max_entries), at most kPullWalBatchEntriesLimit. An older
// standby always asks for kMaxPullWalBatchEntries; a request without a value
// (0) gets it too, as from an older leader.
TEST_F(MasterServiceSimpleHATest, PullWalReturnsTheBatchTheStandbyAsksFor) {
    const size_t count = ha::simple_ha::kMaxPullWalBatchEntries + 2000;
    auto config = MakeConfig();
    config.simple_ha_wal_slots = count;
    MasterService service(config);
    for (size_t i = 0; i < count; ++i) {
        AppendWalDel(service, "key-" + std::to_string(i));
    }
    const auto pulled = [&](uint32_t max_entries) {
        auto pull = service.PullWal(kIncarnation, 1, max_entries);
        EXPECT_TRUE(pull.has_value());
        return pull.has_value() ? pull->entries.size() : 0;
    };
    // An older standby, or a request that does not say.
    EXPECT_EQ(pulled(ha::simple_ha::kMaxPullWalBatchEntries),
              ha::simple_ha::kMaxPullWalBatchEntries);
    EXPECT_EQ(pulled(0), ha::simple_ha::kMaxPullWalBatchEntries);
    // A standby configured for more, or for less.
    EXPECT_EQ(pulled(static_cast<uint32_t>(count)), count);
    EXPECT_EQ(pulled(1000), 1000u);
    // Beyond the limit, what is there (here less than the limit).
    EXPECT_EQ(pulled(std::numeric_limits<uint32_t>::max()), count);
}

TEST_F(MasterServiceSimpleHATest, ReadsDoNotProduceWalEntries) {
    MasterService service(MakeConfig());
    const auto mounted = Mount(service, "segment-d");
    const std::string key = "object-d";
    Put(service, mounted, key);
    const size_t before = PullAll(service).size();

    auto get = service.GetReplicaList(key, TenantId::Default());
    EXPECT_TRUE(get.has_value());
    auto exists = service.ExistKey(key, TenantId::Default());
    EXPECT_TRUE(exists.has_value());

    EXPECT_EQ(PullAll(service).size(), before);
}

TEST_F(MasterServiceSimpleHATest,
       PullWalReturnsEncodedEntriesAndSessionErrors) {
    MasterService service(MakeConfig());
    const auto mounted = Mount(service, "segment-e");
    Put(service, mounted, "object-e");

    auto pull = service.PullWal(kIncarnation, 1, 16);
    ASSERT_TRUE(pull.has_value());
    EXPECT_EQ(pull->status,
              static_cast<uint8_t>(
                  ha::simple_ha::SimpleHAPullStatus::kOk));
    ASSERT_EQ(pull->entries.size(), 2u);
    EXPECT_EQ(pull->next_seq, 3u);
    EXPECT_EQ(pull->last_seq, 2u);
    EXPECT_EQ(pull->incarnation, kIncarnation);

    auto first = ha::simple_ha::DecodeWalEntry(pull->entries[0]);
    ASSERT_TRUE(first.has_value());
    EXPECT_EQ(first->op, ha::simple_ha::WalOp::kMountSegment);
    auto second = ha::simple_ha::DecodeWalEntry(pull->entries[1]);
    ASSERT_TRUE(second.has_value());
    EXPECT_EQ(second->op, ha::simple_ha::WalOp::kSetObject);

    auto stale = service.PullWal("other-incarnation", 1, 16);
    ASSERT_FALSE(stale.has_value());
    EXPECT_EQ(stale.error(), ErrorCode::UNAVAILABLE_IN_CURRENT_STATUS);
}

TEST_F(MasterServiceSimpleHATest, PullWalIsUnavailableWhenDisabled) {
    MasterService service(MakeConfig(false));
    auto pull = service.PullWal(kIncarnation, 1, 16);
    ASSERT_FALSE(pull.has_value());
    EXPECT_EQ(pull.error(), ErrorCode::UNAVAILABLE_IN_CURRENT_STATUS);
}

TEST_F(MasterServiceSimpleHATest, LocalDiskAddAndEvictProducePostImages) {
    auto config = MakeConfig();
    config.enable_offload = true;
    MasterService service(config);

    const UUID client_id = generate_uuid();
    ASSERT_TRUE(service.MountLocalDiskSegment(client_id, false).has_value());

    const std::string key = "disk-object";
    Replica replica(client_id, 128, "10.0.0.9:1234",
                    ReplicaStatus::COMPLETE);
    auto added =
        service.AddReplica(client_id, key, TenantId::Default(), replica);
    ASSERT_TRUE(added.has_value());

    auto evicted = service.EvictDiskReplica(
        client_id, key, TenantId::Default(), ReplicaType::LOCAL_DISK);
    ASSERT_TRUE(evicted.has_value());

    const auto entries = PullAll(service);
    ASSERT_EQ(entries.size(), 3u);
    ASSERT_EQ(entries[0]->op, ha::simple_ha::WalOp::kMountSegment);
    const auto& segment =
        std::get<ha::simple_ha::SegmentRecord>(entries[0]->payload);
    EXPECT_EQ(segment.kind, ha::simple_ha::SegmentKind::kLocalDisk);
    EXPECT_EQ(segment.client_id, client_id);

    ASSERT_EQ(entries[1]->op, ha::simple_ha::WalOp::kSetObject);
    const auto& object =
        std::get<ha::simple_ha::ObjectRecord>(entries[1]->payload);
    ASSERT_EQ(object.replicas.size(), 1u);
    EXPECT_TRUE(std::holds_alternative<LocalDiskDescriptor>(
        object.replicas[0].descriptor_variant));

    ASSERT_EQ(entries[2]->op, ha::simple_ha::WalOp::kDelObject);
}

// A client evicting a key whose LOCAL_DISK replica another client replaced
// (an object keeps one) removes nothing and writes nothing. Before, it wrote
// an unchanged post-image for every such key, up to about 500 K per
// watermark eviction.
TEST_F(MasterServiceSimpleHATest, EvictingAReplacedDiskReplicaWritesNothing) {
    auto config = MakeConfig();
    config.enable_offload = true;
    MasterService service(config);

    const UUID old_owner = generate_uuid();
    const UUID new_owner = generate_uuid();
    ASSERT_TRUE(service.MountLocalDiskSegment(old_owner, false).has_value());
    ASSERT_TRUE(service.MountLocalDiskSegment(new_owner, false).has_value());
    const std::string key = "replaced-disk-object";
    Replica old_replica(old_owner, 128, "10.0.0.9:1234",
                        ReplicaStatus::COMPLETE);
    ASSERT_TRUE(
        service.AddReplica(old_owner, key, TenantId::Default(), old_replica)
            .has_value());
    Replica new_replica(new_owner, 128, "10.0.0.9:4321",
                        ReplicaStatus::COMPLETE);
    ASSERT_TRUE(
        service.AddReplica(new_owner, key, TenantId::Default(), new_replica)
            .has_value());

    const auto seq_before = WalLastSeq(service);
    auto evicted = service.EvictDiskReplica(old_owner, key, TenantId::Default(),
                                            ReplicaType::LOCAL_DISK);
    ASSERT_FALSE(evicted.has_value());
    EXPECT_EQ(evicted.error(), ErrorCode::OBJECT_NOT_FOUND);
    EXPECT_EQ(WalLastSeq(service), seq_before);

    const auto replicas = ServingReplicas(service, key);
    ASSERT_EQ(replicas.size(), 1u);
    ASSERT_TRUE(replicas[0].is_local_disk_replica());
    EXPECT_EQ(replicas[0].get_local_disk_descriptor().client_id, new_owner);
}

TEST_F(MasterServiceSimpleHATest,
       CheckpointSyncInstallsLeaderAndCleansResiduals) {
    MasterService leader(MakeConfig());
    const auto mounted = Mount(leader, "checkpoint-segment");
    const std::string key = "checkpoint-object";
    Put(leader, mounted, key);

    ha::simple_ha::LocalCheckpoint standby;
    ha::simple_ha::ObjectRecord stale_object;
    stale_object.tenant_id = TenantId("stale-tenant");
    stale_object.key = "stale-key";
    stale_object.size = 1;
    standby.UpsertObject(stale_object);
    ha::simple_ha::SegmentRecord stale_segment;
    stale_segment.kind = ha::simple_ha::SegmentKind::kMemory;
    stale_segment.id = UUID{77, 77};
    stale_segment.client_id = UUID{78, 78};
    stale_segment.name = "stale-segment";
    standby.UpsertSegment(stale_segment);

    const auto last_seq = WalLastSeq(leader);
    auto result = SyncCheckpoint(leader, standby);
    ASSERT_EQ(result.status, ha::simple_ha::CheckpointSyncStatus::kOk)
        << result.error;
    EXPECT_EQ(result.base_seq, last_seq);
    EXPECT_EQ(result.incarnation, kIncarnation);
    EXPECT_TRUE(standby.merge_complete());
    EXPECT_EQ(standby.applied_seq(), last_seq);
    EXPECT_EQ(standby.incarnation(), kIncarnation);
    EXPECT_EQ(standby.ObjectCount(), 1u);
    EXPECT_TRUE(standby.FindObject(TenantId::Default(), key));
    EXPECT_FALSE(standby.FindObject(TenantId("stale-tenant"), "stale-key"));
    EXPECT_EQ(standby.SegmentCount(), 1u);
    EXPECT_TRUE(standby.FindSegment(mounted.segment.id));
    EXPECT_FALSE(standby.FindSegment(UUID{77, 77}));
}

// Invariants 01, 02 and 10: the full scan is not isolated from writes. The
// writes below land in the middle of the scan: the shards before kHalf were
// scanned as of base, the others already hold the writes, and the replay
// from base+1 applies those again. The post-images are absolute, so the
// standby still ends with the leader's state.
TEST_F(MasterServiceSimpleHATest, WritesDuringTheScanConvergeAfterReplay) {
    // Plain records, and a standby master's hot store.
    for (const bool hot : {false, true}) {
        SCOPED_TRACE(hot ? "hot store" : "plain records");
        MasterService standby_service(MakeStandbyConfig());
        ha::simple_ha::LocalCheckpoint plain;
        auto& standby =
            hot ? *standby_service.GetSimpleHALocalCheckpoint() : plain;
        WritesDuringTheScanConverge(standby);
    }
}

void MasterServiceSimpleHATest::WritesDuringTheScanConverge(
    ha::simple_ha::LocalCheckpoint& standby) {
    constexpr uint32_t kHalf = ha::simple_ha::kCheckpointShardCount / 2;
    MasterService leader(MakeConfig());
    const auto mounted = Mount(leader, "scan-segment");
    const auto unmounted = Mount(leader, "scan-unmounted");
    // Per half, during the scan: [0] removed, [1] overwritten, [2] kept,
    // [3] written, [4] on a segment that is unmounted.
    const std::vector<std::vector<std::string>> halves = {
        KeysInShards("early", 0, kHalf, 5),
        KeysInShards("late", kHalf, ha::simple_ha::kCheckpointShardCount, 5)};
    for (const auto& keys : halves) {
        for (int i = 0; i < 3; ++i) {
            Put(leader, mounted, keys[i]);
        }
        Put(leader, unmounted, keys[4]);
    }
    const auto base = WalLastSeq(leader);

    bool wrote = false;
    auto result =
        SyncCheckpoint(leader, standby, [&](uint32_t, uint32_t shard_index) {
            if (shard_index != kHalf || wrote) {
                return;
            }
            wrote = true;
            for (const auto& keys : halves) {
                EXPECT_TRUE(leader.Remove(keys[0], TenantId::Default(), true)
                                .has_value());
                Upsert(leader, mounted, keys[1]);
                Put(leader, mounted, keys[3]);
            }
            EXPECT_TRUE(
                leader.UnmountSegment(unmounted.segment.id, unmounted.client_id)
                    .has_value());
            EXPECT_TRUE(WaitForUnmountCleanup(leader));
            // Mounted after base: only the WAL carries the segment.
            const auto later = Mount(leader, "scan-later");
            Put(leader, later, "on-later-segment");
        });
    ASSERT_EQ(result.status, ha::simple_ha::CheckpointSyncStatus::kOk)
        << result.error;
    ASSERT_TRUE(wrote);
    EXPECT_EQ(result.base_seq, base);
    EXPECT_GT(WalLastSeq(leader), base);

    // Before the replay: the early half as of base, the late half as of its
    // scan, after the writes.
    const auto& early = halves[0];
    const auto& late = halves[1];
    const auto has = [&](const std::string& key) {
        return standby.FindObject(TenantId::Default(), key).has_value();
    };
    EXPECT_TRUE(has(early[0]));
    EXPECT_FALSE(has(early[3]));
    EXPECT_TRUE(has(early[4]));
    EXPECT_FALSE(has(late[0]));
    EXPECT_TRUE(has(late[3]));
    EXPECT_FALSE(has(late[4]));
    EXPECT_TRUE(standby.FindSegment(unmounted.segment.id));

    PullAndApply(leader, standby);
    ha::simple_ha::LocalCheckpoint quiescent;
    ASSERT_EQ(SyncCheckpoint(leader, quiescent).status,
              ha::simple_ha::CheckpointSyncStatus::kOk);
    EXPECT_EQ(Describe(standby), Describe(quiescent));
    EXPECT_FALSE(has(early[0]));
    EXPECT_TRUE(has(early[3]));
    EXPECT_FALSE(has(early[4]));
    EXPECT_FALSE(standby.FindSegment(unmounted.segment.id));
    EXPECT_TRUE(has("on-later-segment"));
}

// Invariant 01: the leader removes an UNMOUNT's replicas through its
// allocator. The hot store does the same; plain records derive them from the
// segment's endpoint and address range, which matches while an endpoint's
// addresses belong to one segment at a time. The two segments here share an
// endpoint, and one object has a replica on each.
TEST_F(MasterServiceSimpleHATest, UnmountReplayMatchesTheLeaderCleanup) {
    for (const bool hot : {false, true}) {
        SCOPED_TRACE(hot ? "hot store" : "plain records");
        MasterService standby_service(MakeStandbyConfig());
        ha::simple_ha::LocalCheckpoint plain;
        auto& standby =
            hot ? *standby_service.GetSimpleHALocalCheckpoint() : plain;
        UnmountReplayMatchesLeader(standby);
    }
}

void MasterServiceSimpleHATest::UnmountReplayMatchesLeader(
    ha::simple_ha::LocalCheckpoint& standby) {
    MasterService leader(MakeConfig());
    const UUID client_id = generate_uuid();
    std::vector<Mounted> segments;
    for (int i = 0; i < 2; ++i) {
        Mounted mounted;
        mounted.segment.id = generate_uuid();
        mounted.segment.name = "shared-endpoint-" + std::to_string(i);
        mounted.segment.base = kSegmentBase + i * kSegmentSize;
        mounted.segment.size = kSegmentSize;
        mounted.segment.te_endpoint = "shared-endpoint";
        mounted.client_id = client_id;
        ASSERT_TRUE(
            leader.MountSegment(mounted.segment, client_id).has_value());
        segments.push_back(mounted);
    }
    Put(leader, segments[0], "on-first");
    Put(leader, segments[1], "on-second");
    ReplicateConfig config;
    config.replica_num = 2;
    config.preferred_segments = {segments[0].segment.name,
                                 segments[1].segment.name};
    ASSERT_TRUE(
        leader.PutStart(client_id, "on-both", TenantId::Default(), 1024, config)
            .has_value());
    ASSERT_TRUE(leader
                    .PutEnd(client_id, "on-both", TenantId::Default(),
                            ReplicaType::MEMORY)
                    .has_value());
    ASSERT_EQ(ServingReplicas(leader, "on-both").size(), 2u);

    ASSERT_EQ(SyncCheckpoint(leader, standby).status,
              ha::simple_ha::CheckpointSyncStatus::kOk);
    ASSERT_TRUE(
        leader.UnmountSegment(segments[0].segment.id, client_id).has_value());
    ASSERT_TRUE(WaitForUnmountCleanup(leader));
    PullAndApply(leader, standby);

    ha::simple_ha::LocalCheckpoint quiescent;
    ASSERT_EQ(SyncCheckpoint(leader, quiescent).status,
              ha::simple_ha::CheckpointSyncStatus::kOk);
    EXPECT_EQ(Describe(standby), Describe(quiescent));
    EXPECT_FALSE(standby.FindObject(TenantId::Default(), "on-first"));
    EXPECT_TRUE(standby.FindObject(TenantId::Default(), "on-second"));
    const auto both = standby.FindObject(TenantId::Default(), "on-both");
    ASSERT_TRUE(both.has_value());
    EXPECT_EQ(both->replicas.size(), 1u);
}

// An UNMOUNT's replica sweep runs one task per shard on the standby's
// worker pool (design note 12P12D, phase 3). It leaves the same state as the
// sweep on one thread: objects, replicas, segments, and once promoted the
// local disk usage.
TEST_F(MasterServiceSimpleHATest, ParallelUnmountSweepMatchesSerialSweep) {
    constexpr int kObjects = 3000;
    auto leader_config = MakeConfig();
    leader_config.enable_offload = true;
    MasterService leader(leader_config);
    std::vector<Mounted> segments;
    for (int i = 0; i < 3; ++i) {
        segments.push_back(Mount(leader, "sweep-segment-" + std::to_string(i)));
    }
    const UUID disk_client = segments[1].client_id;
    ASSERT_TRUE(leader.MountLocalDiskSegment(disk_client, true).has_value());
    for (int i = 0; i < kObjects; ++i) {
        const std::string key = "sweep-" + std::to_string(i);
        Put(leader, segments[i % 3], key);
        if (i % 4 == 0) {
            // A memory and a local disk replica: the memory unmount keeps the
            // object for objects on segment 0, the disk unmount drops it.
            Replica disk(disk_client, 1024, "10.0.0.9:1234",
                         ReplicaStatus::COMPLETE);
            ASSERT_TRUE(
                leader.AddReplica(disk_client, key, TenantId::Default(), disk)
                    .has_value());
        }
    }

    MasterService parallel_service(MakeStandbyConfig());
    MasterService serial_service(MakeStandbyConfig());
    auto parallel = parallel_service.GetSimpleHALocalCheckpoint();
    auto serial = serial_service.GetSimpleHALocalCheckpoint();
    serial->SetReplayRunner({});
    ASSERT_EQ(SyncCheckpoint(leader, *parallel).status,
              ha::simple_ha::CheckpointSyncStatus::kOk);
    ASSERT_EQ(SyncCheckpoint(leader, *serial).status,
              ha::simple_ha::CheckpointSyncStatus::kOk);

    ASSERT_TRUE(
        leader.UnmountSegment(segments[0].segment.id, segments[0].client_id)
            .has_value());
    ASSERT_TRUE(WaitForUnmountCleanup(leader));
    ASSERT_TRUE(leader.UnmountLocalDiskSegment(disk_client).has_value());
    ASSERT_TRUE(WaitForUnmountCleanup(leader));
    PullAndApply(leader, *parallel);
    PullAndApply(leader, *serial);

    const auto described = Describe(*parallel);
    EXPECT_EQ(DescribeDiff(described, Describe(*serial)), "");
    ha::simple_ha::LocalCheckpoint quiescent;
    ASSERT_EQ(SyncCheckpoint(leader, quiescent).status,
              ha::simple_ha::CheckpointSyncStatus::kOk);
    EXPECT_EQ(DescribeDiff(described, Describe(quiescent)), "");
    // Segment 0's objects are gone unless they had a disk replica, and the
    // disk replicas went with the local disk: 2000 objects remain.
    EXPECT_EQ(parallel->ObjectCount(), 2000u);
    EXPECT_EQ(parallel->ObjectCount(), serial->ObjectCount());

    ASSERT_TRUE(parallel_service.StartSimpleHALeader("parallel-incarnation"));
    ASSERT_TRUE(serial_service.StartSimpleHALeader("serial-incarnation"));
    const auto parallel_stats = RestoreStats(parallel_service);
    const auto serial_stats = RestoreStats(serial_service);
    EXPECT_EQ(parallel_stats.objects, serial_stats.objects);
    EXPECT_EQ(parallel_stats.replicas, serial_stats.replicas);
    EXPECT_EQ(parallel_stats.memory_segments, serial_stats.memory_segments);
    EXPECT_EQ(parallel_stats.local_disk_segments,
              serial_stats.local_disk_segments);
    EXPECT_EQ(parallel_stats.dropped_objects, serial_stats.dropped_objects);
    EXPECT_EQ(parallel_stats.dropped_replicas, serial_stats.dropped_replicas);
    EXPECT_EQ(parallel_stats.objects, 2000u);
}

// A replay task that throws (bad_alloc, say) leaves its part of the batch
// unapplied. Before the fix the replay runner only logged it and the batch
// was marked applied, so the standby silently missed those writes; the
// serial path lets the exception up and the batch is applied again. Both
// parallel paths (SET/DEL runs and an UNMOUNT's sweep) now do the same.
TEST_F(MasterServiceSimpleHATest, ParallelReplayFailureIsNotMarkedApplied) {
    // Enough SETs for the parallel path (256), few enough for the leader's
    // 1024-slot WAL ring.
    constexpr int kObjects = 800;
    auto config = MakeConfig();
    config.enable_offload = true;
    MasterService leader(config);
    const auto kept = Mount(leader, "failed-replay-kept");
    const auto swept = Mount(leader, "failed-replay-swept");
    const UUID disk = generate_uuid();
    ASSERT_TRUE(leader.MountLocalDiskSegment(disk, true).has_value());

    MasterService standby_service(MakeStandbyConfig());
    auto standby = standby_service.GetSimpleHALocalCheckpoint();
    ASSERT_EQ(SyncCheckpoint(leader, *standby).status,
              ha::simple_ha::CheckpointSyncStatus::kOk);
    // The production runner. With fail_next, one task of the next parallel
    // run throws instead of running: its part is left undone.
    auto pool = std::make_shared<ha::simple_ha::SimpleHACheckpointServePool>(
        4, nullptr, "test replay");
    auto fail_next = std::make_shared<std::atomic<bool>>(false);
    standby->SetReplayRunner(
        [pool, fail_next](std::vector<std::function<void()>> tasks) {
            if (fail_next->exchange(false)) {
                for (auto& task : tasks) {
                    task = [] { throw std::bad_alloc(); };
                }
            }
            pool->RunAll(std::move(tasks));
        });

    const auto apply_next = [&](bool fail) -> bool {
        auto pull = leader.PullWal(standby->incarnation(),
                                   standby->applied_seq() + 1, 0);
        EXPECT_TRUE(pull.has_value());
        std::vector<ha::simple_ha::WalEntry> entries;
        for (const auto& wire : pull->entries) {
            auto entry = ha::simple_ha::DecodeWalEntry(wire);
            EXPECT_TRUE(entry.has_value());
            entries.push_back(std::move(*entry));
        }
        EXPECT_GE(entries.size(), 1u);
        fail_next->store(fail);
        try {
            if (!ha::simple_ha::ApplyWalBatch(*standby, entries).success) {
                return false;
            }
        } catch (const std::bad_alloc&) {
            return false;
        }
        standby->NoteWalProgress(pull->last_seq);
        return true;
    };

    // SET entries, enough for the parallel path.
    for (int i = 0; i < kObjects; ++i) {
        Put(leader, i % 2 ? kept : swept, "failed-replay-" + std::to_string(i));
    }
    const auto applied_before = standby->applied_seq();
    EXPECT_FALSE(apply_next(/*fail=*/true));
    EXPECT_EQ(standby->applied_seq(), applied_before);
    ASSERT_TRUE(apply_next(/*fail=*/false));
    EXPECT_EQ(standby->ObjectCount(), static_cast<size_t>(kObjects));

    // An UNMOUNT whose parallel sweep threw: none of its shards swept. The
    // UNMOUNT applied again finds its segment gone and sweeps all the same.
    ASSERT_TRUE(
        leader.UnmountSegment(swept.segment.id, swept.client_id).has_value());
    ASSERT_TRUE(WaitForUnmountCleanup(leader));
    const auto before_unmount = standby->applied_seq();
    EXPECT_FALSE(apply_next(/*fail=*/true));
    EXPECT_EQ(standby->applied_seq(), before_unmount);
    EXPECT_EQ(standby->ObjectCount(), static_cast<size_t>(kObjects));
    ASSERT_TRUE(apply_next(/*fail=*/false));
    EXPECT_EQ(standby->ObjectCount(), static_cast<size_t>(kObjects / 2));

    // The same for a local disk: its replicas on the kept objects.
    constexpr int kDiskReplicas = 300;
    for (int i = 1; i < 2 * kDiskReplicas; i += 2) {
        Replica replica(disk, 1024, "10.0.0.9:1234", ReplicaStatus::COMPLETE);
        ASSERT_TRUE(leader
                        .AddReplica(disk, "failed-replay-" + std::to_string(i),
                                    TenantId::Default(), replica)
                        .has_value());
    }
    ASSERT_TRUE(apply_next(/*fail=*/false));
    ASSERT_TRUE(leader.UnmountLocalDiskSegment(disk).has_value());
    ASSERT_TRUE(WaitForUnmountCleanup(leader));
    const auto before_disk_unmount = standby->applied_seq();
    EXPECT_FALSE(apply_next(/*fail=*/true));
    EXPECT_EQ(standby->applied_seq(), before_disk_unmount);
    ASSERT_TRUE(apply_next(/*fail=*/false));
    EXPECT_FALSE(standby->FindSegment(disk).has_value());

    ha::simple_ha::LocalCheckpoint quiescent;
    ASSERT_EQ(SyncCheckpoint(leader, quiescent).status,
              ha::simple_ha::CheckpointSyncStatus::kOk);
    EXPECT_EQ(DescribeDiff(Describe(*standby), Describe(quiescent)), "");
}

// A memory UNMOUNT swept in parallel erases the objects that only lived on
// it and keeps the others on their local disk replica, whose usage (shared
// by every shard) stays exact.
TEST_F(MasterServiceSimpleHATest, ParallelUnmountSweepKeepsLocalDiskUsage) {
    constexpr int kObjects = 4096;
    auto leader_config = MakeConfig();
    leader_config.enable_offload = true;
    MasterService leader(leader_config);
    const auto memory = Mount(leader, "usage-memory");
    const UUID disk_client = generate_uuid();
    ASSERT_TRUE(leader.MountLocalDiskSegment(disk_client, true).has_value());
    for (int i = 0; i < kObjects; ++i) {
        const std::string key = "usage-" + std::to_string(i);
        Put(leader, memory, key);
        if (i % 2 == 1) {
            Replica disk(disk_client, 1024, "10.0.0.9:1234",
                         ReplicaStatus::COMPLETE);
            ASSERT_TRUE(
                leader.AddReplica(disk_client, key, TenantId::Default(), disk)
                    .has_value());
        }
    }

    // Offloading on, so the promotion registers the local disk.
    auto standby_config = MakeStandbyConfig();
    standby_config.enable_offload = true;
    MasterService standby(standby_config);
    auto checkpoint = standby.GetSimpleHALocalCheckpoint();
    ASSERT_EQ(SyncCheckpoint(leader, *checkpoint).status,
              ha::simple_ha::CheckpointSyncStatus::kOk);
    ASSERT_TRUE(
        leader.UnmountSegment(memory.segment.id, memory.client_id).has_value());
    ASSERT_TRUE(WaitForUnmountCleanup(leader));
    PullAndApply(leader, *checkpoint);
    EXPECT_EQ(checkpoint->ObjectCount(), static_cast<size_t>(kObjects / 2));

    ASSERT_TRUE(standby.StartSimpleHALeader("usage-incarnation"));
    const auto usage = LocalDiskUsage(standby, disk_client);
    ASSERT_TRUE(usage.has_value());
    EXPECT_EQ(usage->used_bytes, static_cast<int64_t>(kObjects / 2) * 1024);
}

// -- hot standby store (design note 04) ---------------------------------------

namespace {

constexpr uint64_t kHotObjectSize = 1024;
constexpr uint64_t kHotSegmentSize = 16 * 1024 * 1024;

// A memory segment "<prefix>-segment", reached through "<prefix>-endpoint".
ha::simple_ha::SegmentRecord HotSegmentRecord(const UUID& id,
                                              const UUID& client_id,
                                              const std::string& prefix = "hot",
                                              uint64_t size = kHotSegmentSize) {
    ha::simple_ha::SegmentRecord record;
    record.kind = ha::simple_ha::SegmentKind::kMemory;
    record.id = id;
    record.client_id = client_id;
    record.name = prefix + "-segment";
    record.base = 0x300000000;
    record.size = size;
    record.te_endpoint = prefix + "-endpoint";
    record.protocol = "tcp";
    return record;
}

// An object of `size` bytes on the segment of `prefix` (HotSegmentRecord).
ha::simple_ha::ObjectRecord HotObjectRecord(
    const std::string& key, uintptr_t address, ReplicaID replica_id,
    const UUID& client_id, std::chrono::system_clock::time_point put_start,
    uint64_t size = kHotObjectSize, const std::string& prefix = "hot") {
    MemoryDescriptor memory;
    memory.buffer_descriptor.size_ = size;
    memory.buffer_descriptor.buffer_address_ = address;
    memory.buffer_descriptor.protocol_ = "tcp";
    memory.buffer_descriptor.transport_endpoint_ = prefix + "-endpoint";
    Replica::Descriptor replica;
    replica.id = replica_id;
    replica.descriptor_variant = memory;
    replica.status = ReplicaStatus::COMPLETE;
    ha::simple_ha::ObjectRecord record;
    record.tenant_id = TenantId::Default();
    record.key = key;
    record.client_id = client_id;
    record.put_start_time = put_start;
    record.size = size;
    record.replicas = {replica};
    return record;
}

}  // namespace

// The ids of every segment. The hot store keeps no name for a local disk
// (the leader names it "local_disk"), so the leader's state is compared by
// segment id.
static std::set<std::string> SegmentIds(
    const ha::simple_ha::LocalCheckpoint& checkpoint) {
    std::set<std::string> ids;
    for (const auto& segment : checkpoint.SnapshotSegments()) {
        ids.insert(UuidToString(segment.id));
    }
    return ids;
}

// Describe() without the segments.
static std::map<std::string, std::string> DescribeObjects(
    const std::map<std::string, std::string>& described) {
    std::map<std::string, std::string> objects;
    for (const auto& [key, value] : described) {
        if (!key.starts_with("segment/")) {
            objects.emplace(key, value);
        }
    }
    return objects;
}

// Key -> group of every object, to compare the routes two replays left.
static std::map<std::string, std::string> ObjectGroups(
    const ha::simple_ha::LocalCheckpoint& checkpoint) {
    std::map<std::string, std::string> groups;
    for (const auto& object : checkpoint.SnapshotObjects()) {
        groups[object.key] = object.group_id;
    }
    return groups;
}

// WAL replay applies a batch's shards at once on the replay runner (design
// note 12P12D, phase 4) and leaves the state the serial replay leaves, which
// is the leader's. Concurrent writers make the WAL reorder the frees and
// reuses of the same ranges across shards; some keys are in groups, some
// have a local disk replica, and an UNMOUNT cuts the batch in two.
TEST_F(MasterServiceSimpleHATest, ParallelReplayMatchesSerialReplay) {
    auto leader_config = MakeConfig();
    leader_config.enable_offload = true;
    leader_config.simple_ha_wal_slots = 1 << 18;
    MasterService leader(leader_config);
    std::vector<Mounted> segments;
    for (int i = 0; i < 3; ++i) {
        segments.push_back(Mount(leader, "replay-" + std::to_string(i)));
    }
    const UUID disk_client = segments[2].client_id;
    ASSERT_TRUE(leader.MountLocalDiskSegment(disk_client, true).has_value());
    for (int i = 0; i < 600; ++i) {
        Put(leader, segments[i % 3], "key-" + std::to_string(i));
    }

    auto standby_config = MakeStandbyConfig();
    standby_config.enable_offload = true;
    MasterService parallel_service(standby_config);
    MasterService serial_service(standby_config);
    auto parallel = parallel_service.GetSimpleHALocalCheckpoint();
    auto serial = serial_service.GetSimpleHALocalCheckpoint();
    ha::simple_ha::SimpleHACheckpointServePool pool(4, nullptr, "test replay");
    std::atomic<int> parallel_runs{0};
    parallel->SetReplayRunner([&](std::vector<std::function<void()>> tasks) {
        ++parallel_runs;
        pool.RunAll(std::move(tasks));
    });
    serial->SetReplayRunner({});
    ASSERT_EQ(SyncCheckpoint(leader, *parallel).status,
              ha::simple_ha::CheckpointSyncStatus::kOk);
    ASSERT_EQ(SyncCheckpoint(leader, *serial).status,
              ha::simple_ha::CheckpointSyncStatus::kOk);

    // Each writer removes and puts keys of a shared set on the segments in
    // `on`: a removed key's range is soon reused by another key of another
    // shard, on another thread.
    const auto write = [&](unsigned seed, int ops, std::vector<int> on) {
        std::mt19937 rng(seed);
        for (int op = 0; op < ops; ++op) {
            const int n = static_cast<int>(rng() % 2000);
            const std::string key = "key-" + std::to_string(n);
            if (rng() % 3 == 0) {
                (void)leader.Remove(key, TenantId::Default(), /*force=*/true);
                continue;
            }
            const auto& mounted = segments[on[rng() % on.size()]];
            ReplicateConfig config;
            config.replica_num = 1;
            config.preferred_segments = {mounted.segment.name};
            if (n % 5 == 0) {
                config.group_ids =
                    std::vector<std::string>{"group-" + std::to_string(n % 7)};
            }
            if (!leader.PutStart(mounted.client_id, key, TenantId::Default(),
                                 1024, config)) {
                continue;
            }
            (void)leader.PutEnd(mounted.client_id, key, TenantId::Default(),
                                ReplicaType::MEMORY);
            if (n % 4 == 0) {
                Replica disk(disk_client, 1024, "10.0.0.9:1234",
                             ReplicaStatus::COMPLETE);
                (void)leader.AddReplica(disk_client, key, TenantId::Default(),
                                        disk);
            }
        }
    };
    const auto write_concurrently = [&](unsigned seed, std::vector<int> on) {
        std::vector<std::thread> writers;
        for (unsigned t = 0; t < 4; ++t) {
            writers.emplace_back(write, seed + t, 2500, on);
        }
        for (auto& writer : writers) {
            writer.join();
        }
    };
    write_concurrently(1, {0, 1, 2});
    ASSERT_TRUE(
        leader.UnmountSegment(segments[1].segment.id, segments[1].client_id)
            .has_value());
    ASSERT_TRUE(WaitForUnmountCleanup(leader));
    write_concurrently(100, {0, 2});

    PullAndApply(leader, *parallel);
    PullAndApply(leader, *serial);
    // Two SET / DEL runs (around the UNMOUNT) and the UNMOUNT's sweep.
    EXPECT_GE(parallel_runs.load(), 3);

    ha::simple_ha::LocalCheckpoint quiescent;
    ASSERT_EQ(SyncCheckpoint(leader, quiescent).status,
              ha::simple_ha::CheckpointSyncStatus::kOk);
    const auto described = Describe(*parallel);
    EXPECT_EQ(DescribeDiff(described, Describe(*serial)), "");
    EXPECT_EQ(DescribeDiff(DescribeObjects(described),
                           DescribeObjects(Describe(quiescent))),
              "");
    EXPECT_EQ(SegmentIds(*parallel), SegmentIds(quiescent));
    EXPECT_EQ(ObjectGroups(*parallel), ObjectGroups(*serial));
    EXPECT_EQ(ObjectGroups(*parallel), ObjectGroups(quiescent));

    ASSERT_TRUE(parallel_service.StartSimpleHALeader("parallel-incarnation"));
    ASSERT_TRUE(serial_service.StartSimpleHALeader("serial-incarnation"));
    const auto parallel_stats = RestoreStats(parallel_service);
    const auto serial_stats = RestoreStats(serial_service);
    EXPECT_EQ(parallel_stats.objects, serial_stats.objects);
    EXPECT_EQ(parallel_stats.replicas, serial_stats.replicas);
    EXPECT_EQ(parallel_stats.dropped_objects, serial_stats.dropped_objects);
    EXPECT_EQ(parallel_stats.dropped_replicas, serial_stats.dropped_replicas);
    EXPECT_EQ(parallel_stats.objects, quiescent.ObjectCount());
    const auto parallel_disk = LocalDiskUsage(parallel_service, disk_client);
    const auto serial_disk = LocalDiskUsage(serial_service, disk_client);
    ASSERT_TRUE(parallel_disk.has_value());
    ASSERT_TRUE(serial_disk.has_value());
    EXPECT_EQ(parallel_disk->used_bytes, serial_disk->used_bytes);
    // The replay kept the memory indexes of the object maps, which the
    // promotion moved into the serving shards.
    for (const MasterService* service : {&parallel_service, &serial_service}) {
        const auto census = service->CheckMemoryIndexesForTesting();
        ASSERT_TRUE(census.has_value());
        EXPECT_EQ(census->entries, census->holders);
    }
}

// An UNMOUNT on the leader leaves every local disk replica, also those of a
// client that has not remounted yet (not in the leader's alive set): its
// sweep, which the leader runs with its own WAL entries suppressed, takes
// what the standby derives from the UNMOUNT entry, and both end the same.
TEST_F(MasterServiceSimpleHATest, UnmountKeepsLocalDiskReplicasOfOtherClients) {
    auto leader_config = MakeConfig();
    leader_config.enable_offload = true;
    MasterService leader(leader_config);
    const auto leaving = Mount(leader, "keep-disk-leaving");
    const auto staying = Mount(leader, "keep-disk-staying");
    ASSERT_TRUE(
        leader.MountLocalDiskSegment(staying.client_id, true).has_value());
    for (const std::string key : {"on-leaving", "on-staying"}) {
        Put(leader, key == "on-leaving" ? leaving : staying, key);
        Replica disk(staying.client_id, 1024, "10.0.0.9:1234",
                     ReplicaStatus::COMPLETE);
        ASSERT_TRUE(
            leader.AddReplica(staying.client_id, key, TenantId::Default(), disk)
                .has_value());
    }
    ASSERT_EQ(OkClientCount(leader), 0u);

    MasterService standby_service(MakeStandbyConfig());
    auto standby = standby_service.GetSimpleHALocalCheckpoint();
    ASSERT_EQ(SyncCheckpoint(leader, *standby).status,
              ha::simple_ha::CheckpointSyncStatus::kOk);
    ASSERT_TRUE(leader.UnmountSegment(leaving.segment.id, leaving.client_id)
                    .has_value());
    ASSERT_TRUE(WaitForUnmountCleanup(leader));
    PullAndApply(leader, *standby);

    const auto served =
        leader.GetReplicaList("on-leaving", TenantId::Default());
    ASSERT_TRUE(served.has_value());
    ASSERT_EQ(served->replicas.size(), 1u);
    EXPECT_TRUE(served->replicas[0].is_local_disk_replica());
    EXPECT_EQ(ServingReplicas(leader, "on-staying").size(), 2u);

    ha::simple_ha::LocalCheckpoint quiescent;
    ASSERT_EQ(SyncCheckpoint(leader, quiescent).status,
              ha::simple_ha::CheckpointSyncStatus::kOk);
    EXPECT_EQ(DescribeDiff(DescribeObjects(Describe(*standby)),
                           DescribeObjects(Describe(quiescent))),
              "");
    EXPECT_EQ(SegmentIds(*standby), SegmentIds(quiescent));
}

// A disk replica registration of an expiring client that arrives after its
// expiry sweep passed is refused, so the leader keeps no replica the standby
// drops when it applies the client's UNMOUNT: both end the same.
TEST_F(MasterServiceSimpleHATest, ExpiryRefusesRegistrationAfterTheSweep) {
    auto leader_config = MakeConfig();
    leader_config.enable_offload = true;
    leader_config.client_live_ttl_sec = 1;
    // Its local disk unregistered at its TTL, not kept (client-state.md 3.3).
    leader_config.client_delist_s = 0;
    leader_config.simple_ha_restored_client_grace_ms = 0;
    MasterService leader(leader_config);
    std::atomic<bool> raced{false};
    tl::expected<bool, ErrorCode> late = false;
    // The sweep's last step runs on the eviction thread, which processes the
    // registration: it is queued there and answered later.
    std::promise<tl::expected<void, ErrorCode>> offloaded;
    auto offloaded_answer = offloaded.get_future();
    Mounted expiring;
    AfterExpirySweep(
        leader,
        [&] {
            Replica disk(expiring.client_id, 1024, "10.0.0.9:1234",
                         ReplicaStatus::COMPLETE);
            late = leader.AddReplica(expiring.client_id, "raced",
                                     TenantId::Default(), disk);
            StorageObjectMetadata metadata;
            metadata.data_size = 1024;
            metadata.transport_endpoint = "10.0.0.9:1234";
            OffloadTaskItem task{.tenant_id = TenantId::Default().value(),
                                 .key = "raced",
                                 .size = 1024};
            leader.NotifyOffloadSuccessAsync(
                expiring.client_id, {task}, {metadata},
                [&offloaded](tl::expected<void, ErrorCode> result) {
                    offloaded.set_value(std::move(result));
                });
        },
        raced);
    expiring = Mount(leader, "expiry-race-expiring");
    const auto live = Mount(leader, "expiry-race-live");
    ASSERT_TRUE(
        leader.MountLocalDiskSegment(expiring.client_id, true).has_value());
    Put(leader, live, "raced");
    Put(leader, live, "had-disk");
    Replica disk(expiring.client_id, 1024, "10.0.0.9:1234",
                 ReplicaStatus::COMPLETE);
    ASSERT_TRUE(leader
                    .AddReplica(expiring.client_id, "had-disk",
                                TenantId::Default(), disk)
                    .has_value());

    MasterService standby_service(MakeStandbyConfig());
    auto standby = standby_service.GetSimpleHALocalCheckpoint();
    ASSERT_EQ(SyncCheckpoint(leader, *standby).status,
              ha::simple_ha::CheckpointSyncStatus::kOk);

    std::atomic<bool> pinging{true};
    std::thread pinger([&] {
        while (pinging.load()) {
            leader.Ping(live.client_id);
            std::this_thread::sleep_for(std::chrono::milliseconds(100));
        }
    });
    const auto deadline =
        std::chrono::steady_clock::now() + std::chrono::seconds(15);
    while (!raced.load() && std::chrono::steady_clock::now() < deadline) {
        std::this_thread::sleep_for(std::chrono::milliseconds(50));
    }
    // The local disk UNMOUNT follows the sweep; wait for the expiry to end.
    while (LocalDiskUsage(leader, expiring.client_id).has_value() &&
           std::chrono::steady_clock::now() < deadline) {
        std::this_thread::sleep_for(std::chrono::milliseconds(50));
    }
    std::this_thread::sleep_for(std::chrono::milliseconds(200));
    pinging.store(false);
    pinger.join();
    ASSERT_TRUE(raced.load());
    EXPECT_FALSE(late.has_value());
    ASSERT_EQ(offloaded_answer.wait_for(std::chrono::seconds(10)),
              std::future_status::ready);
    EXPECT_FALSE(offloaded_answer.get().has_value());

    // Neither key keeps a disk replica of the expired client.
    EXPECT_EQ(ServingReplicas(leader, "raced").size(), 1u);
    EXPECT_EQ(ServingReplicas(leader, "had-disk").size(), 1u);
    PullAndApply(leader, *standby);
    ha::simple_ha::LocalCheckpoint quiescent;
    ASSERT_EQ(SyncCheckpoint(leader, quiescent).status,
              ha::simple_ha::CheckpointSyncStatus::kOk);
    EXPECT_EQ(DescribeDiff(DescribeObjects(Describe(*standby)),
                           DescribeObjects(Describe(quiescent))),
              "");
    EXPECT_EQ(SegmentIds(*standby), SegmentIds(quiescent));
}

// A key whose group changes within a batch moves to another shard: its old
// version is erased from the old shard. The parallel replay applies that
// write alone and routes a later DEL of a grouped key by the batch's own
// routes; it ends as the serial replay does.
TEST_F(MasterServiceSimpleHATest, ParallelReplayFollowsGroupChanges) {
    constexpr int kKeys = 1000;
    const UUID client_id = generate_uuid();
    const auto segment = HotSegmentRecord(generate_uuid(), client_id);
    const auto now = std::chrono::system_clock::now();
    std::vector<ha::simple_ha::WalEntry> batch;
    ha::simple_ha::WalSeq seq = 0;
    const auto add = [&](ha::simple_ha::WalOp op, auto payload) {
        ha::simple_ha::WalEntry entry;
        entry.seq = ++seq;
        entry.op = op;
        entry.payload = std::move(payload);
        batch.push_back(std::move(entry));
    };
    const auto object = [&](int i, int slot, const std::string& group) {
        auto record = HotObjectRecord(
            "group-key-" + std::to_string(i),
            segment.base + static_cast<uintptr_t>(slot) * kHotObjectSize,
            static_cast<ReplicaID>(slot + 1), client_id, now);
        record.group_id = group;
        return record;
    };
    add(ha::simple_ha::WalOp::kMountSegment, segment);
    for (int i = 0; i < kKeys; ++i) {
        add(ha::simple_ha::WalOp::kSetObject,
            object(i, i, i % 3 == 0 ? "g-" + std::to_string(i % 11) : ""));
    }
    // Every fifth key moves to another group (or out of one), at a new range.
    for (int i = 0; i < kKeys; i += 5) {
        add(ha::simple_ha::WalOp::kSetObject,
            object(i, kKeys + i,
                   i % 2 == 0 ? "moved-" + std::to_string(i % 13) : ""));
    }
    // DELs of grouped and moved keys, routed by the batch's own routes.
    for (int i = 0; i < kKeys; i += 6) {
        add(ha::simple_ha::WalOp::kDelObject,
            ha::simple_ha::WalDelObject{TenantId::Default(),
                                        "group-key-" + std::to_string(i)});
    }

    MasterService parallel_service(MakeStandbyConfig());
    MasterService serial_service(MakeStandbyConfig());
    auto parallel = parallel_service.GetSimpleHALocalCheckpoint();
    auto serial = serial_service.GetSimpleHALocalCheckpoint();
    serial->SetReplayRunner({});
    ASSERT_TRUE(ha::simple_ha::ApplyWalBatch(*parallel, batch).success);
    ASSERT_TRUE(ha::simple_ha::ApplyWalBatch(*serial, batch).success);

    EXPECT_EQ(DescribeDiff(Describe(*parallel), Describe(*serial)), "");
    EXPECT_EQ(ObjectGroups(*parallel), ObjectGroups(*serial));
    int expected = 0;
    for (int i = 0; i < kKeys; ++i) {
        expected += i % 6 != 0;
    }
    EXPECT_EQ(parallel->ObjectCount(), static_cast<size_t>(expected));
    // The routes promote: every grouped key is served at its last range.
    ASSERT_TRUE(parallel_service.StartSimpleHALeader("groups-incarnation"));
    ASSERT_TRUE(serial_service.StartSimpleHALeader("groups-serial"));
    EXPECT_EQ(RestoreStats(parallel_service).objects,
              static_cast<uint64_t>(expected));
    EXPECT_EQ(RestoreStats(parallel_service).dropped_objects,
              RestoreStats(serial_service).dropped_objects);
    for (int i = 0; i < kKeys; i += 5) {
        if (i % 6 == 0) {
            continue;
        }
        const std::string key = "group-key-" + std::to_string(i);
        EXPECT_EQ(
            MemoryAddress(parallel_service, key),
            segment.base + static_cast<uintptr_t>(kKeys + i) * kHotObjectSize)
            << key;
    }
}

// The WAL can carry the write that reuses a range before the entry that frees
// it (the leader releases a buffer before appending, another shard reuses the
// range in between). The hot store keeps the newer object waiting and places
// its buffer once the older object is deleted; the promotion then serves it
// from that buffer.
TEST_F(MasterServiceSimpleHATest, HotStorePlacesAReusedRangeOnceItIsFree) {
    MasterService standby(MakeStandbyConfig());
    auto checkpoint = standby.GetSimpleHALocalCheckpoint();
    const UUID client_id = generate_uuid();
    const auto segment = HotSegmentRecord(generate_uuid(), client_id);
    const uintptr_t base = segment.base;
    const auto now = std::chrono::system_clock::now();
    checkpoint->ApplyMount(segment);
    checkpoint->ApplySet(HotObjectRecord("older", base, 1, client_id, now));
    checkpoint->ApplySet(HotObjectRecord("newer", base, 2, client_id,
                                         now + std::chrono::seconds(1)));
    EXPECT_EQ(checkpoint->ObjectCount(), 2u);
    ASSERT_TRUE(checkpoint->ApplyDel(TenantId::Default(), "older"));

    ASSERT_TRUE(standby.StartSimpleHALeader("hot-incarnation"));
    EXPECT_EQ(RestoreStats(standby).objects, 1u);
    EXPECT_EQ(RestoreStats(standby).dropped_objects, 0u);
    EXPECT_EQ(RestoreStats(standby).dropped_replicas, 0u);
    EXPECT_EQ(MemoryAddress(standby, "newer"), base);
    const auto replicas = ServingReplicas(standby, "newer");
    ASSERT_EQ(replicas.size(), 1u);
    EXPECT_EQ(replicas[0].id, 2u);

    // The segment's allocator holds the buffer: a new object lands elsewhere.
    Mounted mounted;
    mounted.segment.id = segment.id;
    mounted.segment.name = segment.name;
    mounted.client_id = client_id;
    Put(standby, mounted, "fresh");
    const uintptr_t fresh = MemoryAddress(standby, "fresh");
    EXPECT_TRUE(fresh >= base + kHotObjectSize || fresh + 1024 <= base);
}

// A promotion with a range still claimed twice (the leader crashed between
// releasing a buffer and appending the entry, or the mixed state) keeps the
// newer write: the leader reissued the range only after the older object was
// gone.
TEST_F(MasterServiceSimpleHATest, HotStorePromotionKeepsTheNewerClaim) {
    for (const bool waiting_is_newer : {true, false}) {
        SCOPED_TRACE(waiting_is_newer ? "waiting newer" : "waiting older");
        MasterService standby(MakeStandbyConfig());
        auto checkpoint = standby.GetSimpleHALocalCheckpoint();
        const UUID client_id = generate_uuid();
        const auto segment = HotSegmentRecord(generate_uuid(), client_id);
        const auto now = std::chrono::system_clock::now();
        const auto later = now + std::chrono::seconds(1);
        checkpoint->ApplyMount(segment);
        checkpoint->ApplySet(HotObjectRecord("holder", segment.base, 1,
                                             client_id,
                                             waiting_is_newer ? now : later));
        checkpoint->ApplySet(HotObjectRecord("waiting", segment.base, 2,
                                             client_id,
                                             waiting_is_newer ? later : now));

        ASSERT_TRUE(standby.StartSimpleHALeader("hot-incarnation"));
        EXPECT_EQ(RestoreStats(standby).objects, 1u);
        EXPECT_EQ(RestoreStats(standby).dropped_objects, 1u);
        EXPECT_EQ(RestoreStats(standby).dropped_replicas, 1u);
        const std::string kept = waiting_is_newer ? "waiting" : "holder";
        const std::string gone = waiting_is_newer ? "holder" : "waiting";
        EXPECT_EQ(MemoryAddress(standby, kept), segment.base);
        EXPECT_FALSE(
            standby.GetReplicaList(gone, TenantId::Default()).has_value());
    }
}

// A claim settles only against the replicas of its own segment, whatever
// their addresses, and against every replica its range overlaps: one at the
// same address, one it starts inside of, and one that a larger claim reaches
// from further back.
TEST_F(MasterServiceSimpleHATest,
       HotStorePromotionSettlesClaimsByRangeAndSegment) {
    MasterService standby(MakeStandbyConfig());
    auto checkpoint = standby.GetSimpleHALocalCheckpoint();
    // Two clients' segments at the same addresses.
    const auto seg_a = HotSegmentRecord(generate_uuid(), generate_uuid(), "a");
    const auto seg_b = HotSegmentRecord(generate_uuid(), generate_uuid(), "b");
    const uintptr_t base = seg_a.base;
    const auto older = std::chrono::system_clock::now();
    const auto newer = older + std::chrono::seconds(1);
    checkpoint->ApplyMount(seg_a);
    checkpoint->ApplyMount(seg_b);
    ReplicaID replica_id = 0;
    const auto put = [&](const ha::simple_ha::SegmentRecord& segment,
                         const std::string& prefix, const std::string& key,
                         uint64_t offset, uint64_t size,
                         std::chrono::system_clock::time_point put_start) {
        checkpoint->ApplySet(HotObjectRecord(key, base + offset, ++replica_id,
                                             segment.client_id, put_start, size,
                                             prefix));
    };
    constexpr uint64_t KiB = 1024;
    // Holders first: each claim below finds its range taken and waits.
    put(seg_a, "a", "same-old", 0, KiB, older);
    put(seg_a, "a", "inside-old", 64 * KiB, 8 * KiB, older);
    put(seg_a, "a", "reached-old", 160 * KiB, KiB, older);
    put(seg_a, "a", "holder-newer", 256 * KiB, KiB, newer);
    put(seg_a, "a", "untouched", 320 * KiB, KiB, older);
    put(seg_b, "b", "other-segment", 0, KiB, older);
    put(seg_a, "a", "same-new", 0, KiB, newer);
    put(seg_a, "a", "inside-new", 68 * KiB, KiB, newer);
    put(seg_a, "a", "reaching-new", 128 * KiB, 64 * KiB, newer);
    put(seg_a, "a", "claim-older", 256 * KiB, KiB, older);

    ASSERT_TRUE(standby.StartSimpleHALeader("hot-incarnation"));
    EXPECT_EQ(RestoreStats(standby).objects, 6u);
    EXPECT_EQ(RestoreStats(standby).dropped_objects, 4u);
    EXPECT_EQ(RestoreStats(standby).dropped_replicas, 4u);
    for (const auto& [key, offset] :
         std::vector<std::pair<std::string, uint64_t>>{
             {"same-new", 0},
             {"inside-new", 68 * KiB},
             {"reaching-new", 128 * KiB},
             {"holder-newer", 256 * KiB},
             {"untouched", 320 * KiB},
             {"other-segment", 0}}) {
        EXPECT_EQ(MemoryAddress(standby, key), base + offset) << key;
    }
    for (const char* gone :
         {"same-old", "inside-old", "reached-old", "claim-older"}) {
        EXPECT_FALSE(
            standby.GetReplicaList(gone, TenantId::Default()).has_value())
            << gone;
    }
}

// Claims can overlap each other: of the claims that overlap a holder, the
// newest decides, and a claim that ends before the holder's range does not
// count.
TEST_F(MasterServiceSimpleHATest,
       HotStorePromotionSettlesAgainstTheNewestOverlappingClaim) {
    MasterService standby(MakeStandbyConfig());
    auto checkpoint = standby.GetSimpleHALocalCheckpoint();
    const UUID client_id = generate_uuid();
    const auto segment = HotSegmentRecord(generate_uuid(), client_id);
    const uintptr_t base = segment.base;
    const auto now = std::chrono::system_clock::now();
    checkpoint->ApplyMount(segment);
    constexpr uint64_t KiB = 1024;
    ReplicaID replica_id = 0;
    const auto put = [&](const std::string& key, uint64_t offset, uint64_t size,
                         int seconds) {
        checkpoint->ApplySet(
            HotObjectRecord(key, base + offset, ++replica_id, client_id,
                            now + std::chrono::seconds(seconds), size));
    };
    // Holders first: each claim below finds its range taken and waits.
    put("holder", 400 * KiB, KiB, 2);
    put("taken", 480 * KiB, 4 * KiB, 0);
    put("kept", 512 * KiB, KiB, 5);
    put("far-holder", 600 * KiB, KiB, 8);
    // Both contain the holder's range; only the newer one is newer than it.
    put("claim-older", 392 * KiB, 16 * KiB, 1);
    put("claim-newer", 396 * KiB, 8 * KiB, 3);
    // Newer than `kept`, but ends before it.
    put("claim-taken", 480 * KiB, 4 * KiB, 9);
    // Older than its holder; puts `kept` between claims.
    put("far-claim", 600 * KiB, KiB, 4);

    ASSERT_TRUE(standby.StartSimpleHALeader("hot-incarnation"));
    EXPECT_EQ(RestoreStats(standby).objects, 4u);
    EXPECT_EQ(RestoreStats(standby).dropped_objects, 4u);
    EXPECT_EQ(RestoreStats(standby).dropped_replicas, 4u);
    for (const char* gone : {"holder", "taken", "far-claim"}) {
        EXPECT_FALSE(
            standby.GetReplicaList(gone, TenantId::Default()).has_value())
            << gone;
    }
    EXPECT_EQ(MemoryAddress(standby, "claim-taken"), base + 480 * KiB);
    EXPECT_EQ(MemoryAddress(standby, "kept"), base + 512 * KiB);
    EXPECT_EQ(MemoryAddress(standby, "far-holder"), base + 600 * KiB);
    // The two claims on `holder` overlap: one is placed, the other dropped.
    const bool older =
        standby.GetReplicaList("claim-older", TenantId::Default()).has_value();
    const bool newer =
        standby.GetReplicaList("claim-newer", TenantId::Default()).has_value();
    EXPECT_NE(older, newer);
    if (older) {
        EXPECT_EQ(MemoryAddress(standby, "claim-older"), base + 392 * KiB);
    }
    if (newer) {
        EXPECT_EQ(MemoryAddress(standby, "claim-newer"), base + 396 * KiB);
    }
}

// The settlement takes time linear in the replicas and the claims, not in
// their product: in production, 1.48M claims against ~6.6M memory replicas
// kept a promotion from serving for an estimated two days.
TEST_F(MasterServiceSimpleHATest, HotStorePromotionSettlesManyClaimsQuickly) {
    constexpr size_t kClaims = 20'000;
    constexpr size_t kUnclaimed = 80'000;
    MasterService standby(MakeStandbyConfig());
    auto checkpoint = standby.GetSimpleHALocalCheckpoint();
    const UUID client_id = generate_uuid();
    const auto segment =
        HotSegmentRecord(generate_uuid(), client_id, "hot", 256 * 1024 * 1024);
    const auto address = [&](size_t n) {
        return segment.base + n * kHotObjectSize;
    };
    const auto older = std::chrono::system_clock::now();
    const auto newer = older + std::chrono::seconds(1);
    checkpoint->ApplyMount(segment);
    ReplicaID replica_id = 0;
    for (size_t n = 0; n < kClaims + kUnclaimed; ++n) {
        checkpoint->ApplySet(HotObjectRecord("held-" + std::to_string(n),
                                             address(n), ++replica_id,
                                             client_id, older));
    }
    // Newer objects at the ranges of the first kClaims ones: each waits.
    for (size_t n = 0; n < kClaims; ++n) {
        checkpoint->ApplySet(HotObjectRecord("claim-" + std::to_string(n),
                                             address(n), ++replica_id,
                                             client_id, newer));
    }

    const auto start = std::chrono::steady_clock::now();
    ASSERT_TRUE(standby.StartSimpleHALeader("hot-incarnation"));
    const auto elapsed = std::chrono::duration_cast<std::chrono::milliseconds>(
        std::chrono::steady_clock::now() - start);
    // Scanning every claim per replica took ~60 s here.
    EXPECT_LT(elapsed.count(), 10'000);
    EXPECT_EQ(RestoreStats(standby).objects, kClaims + kUnclaimed);
    EXPECT_EQ(RestoreStats(standby).dropped_objects, kClaims);
    EXPECT_EQ(RestoreStats(standby).dropped_replicas, kClaims);
    for (const size_t n : {size_t{0}, kClaims / 2, kClaims - 1}) {
        EXPECT_EQ(MemoryAddress(standby, "claim-" + std::to_string(n)),
                  address(n));
        EXPECT_FALSE(standby
                         .GetReplicaList("held-" + std::to_string(n),
                                         TenantId::Default())
                         .has_value());
    }
    EXPECT_EQ(MemoryAddress(standby, "held-" + std::to_string(kClaims)),
              address(kClaims));
}

// A merge keeps the standby's records aside until the checkpoint is
// installed: an aborted merge keeps them next to the merged ones (a merged
// record wins over a local one), and a completed merge with its residual
// cleanup keeps only the merged ones. Buffers follow the records.
TEST_F(MasterServiceSimpleHATest, HotStoreMergeKeepsLocalRecordsUntilInstall) {
    MasterService standby(MakeStandbyConfig());
    auto checkpoint = standby.GetSimpleHALocalCheckpoint();
    const UUID client_id = generate_uuid();
    const auto segment = HotSegmentRecord(generate_uuid(), client_id);
    const uintptr_t base = segment.base;
    const auto now = std::chrono::system_clock::now();
    checkpoint->ApplyMount(segment);
    checkpoint->ApplySet(
        HotObjectRecord("local-only", base, 1, client_id, now));
    checkpoint->ApplySet(
        HotObjectRecord("moved", base + 4096, 2, client_id, now));

    // The leader moved "moved" and reused its old range for "new".
    const auto merge = [&] {
        checkpoint->BeginMerge("leader-incarnation", 10);
        ASSERT_TRUE(checkpoint->MergeSegment(segment));
        ASSERT_TRUE(checkpoint->MergeObject(
            HotObjectRecord("moved", base + 8192, 2, client_id, now)));
        ASSERT_TRUE(checkpoint->MergeObject(
            HotObjectRecord("new", base + 4096, 3, client_id, now)));
    };
    merge();
    ASSERT_TRUE(checkpoint->AbortMerge());
    EXPECT_EQ(checkpoint->ObjectCount(), 3u);
    const auto moved = checkpoint->FindObject(TenantId::Default(), "moved");
    ASSERT_TRUE(moved.has_value());
    EXPECT_EQ(moved->replicas[0]
                  .get_memory_descriptor()
                  .buffer_descriptor.buffer_address_,
              base + 8192);
    EXPECT_TRUE(checkpoint->FindObject(TenantId::Default(), "local-only"));

    merge();
    ASSERT_TRUE(checkpoint->MarkMergeInstalled());
    const auto residuals = checkpoint->EraseResiduals();
    EXPECT_EQ(residuals.objects, 1u);
    ASSERT_TRUE(checkpoint->CompleteMerge());
    EXPECT_EQ(checkpoint->ObjectCount(), 2u);
    EXPECT_FALSE(checkpoint->FindObject(TenantId::Default(), "local-only"));

    ASSERT_TRUE(standby.StartSimpleHALeader("hot-incarnation"));
    EXPECT_EQ(RestoreStats(standby).objects, 2u);
    EXPECT_EQ(MemoryAddress(standby, "moved"), base + 8192);
    EXPECT_EQ(MemoryAddress(standby, "new"), base + 4096);
    // The merge moved records between generations and erased the residual;
    // the memory index followed.
    auto census = standby.CheckMemoryIndexesForTesting();
    ASSERT_TRUE(census.has_value());
    EXPECT_EQ(census->entries, 2);
    EXPECT_EQ(census->holders, 2);
    // The residual's range is free again.
    Mounted mounted;
    mounted.segment.id = segment.id;
    mounted.segment.name = segment.name;
    mounted.client_id = client_id;
    Put(standby, mounted, "fresh");
    EXPECT_NE(MemoryAddress(standby, "fresh"), base + 4096);
    census = standby.CheckMemoryIndexesForTesting();
    ASSERT_TRUE(census.has_value());
    EXPECT_EQ(census->entries, 3);
    EXPECT_EQ(census->holders, 3);
}

// Design note 03, checkpoint fetched concurrently: the hot store merges the
// shards on several workers at once and ends with the records of a serial
// merge, residuals cleaned, group objects routed, and a range the leader
// reused across shards placed once its old holder is gone.
TEST_F(MasterServiceSimpleHATest, ConcurrentMergeMatchesSerialMerge) {
    auto config = MakeConfig();
    config.enable_offload = true;
    MasterService leader(config);
    const auto mounted = Mount(leader, "concurrent-segment");
    const UUID disk_id = mounted.client_id;
    ASSERT_TRUE(leader.MountLocalDiskSegment(disk_id, true).has_value());
    for (int i = 0; i < 400; ++i) {
        Put(leader, mounted, "key-" + std::to_string(i));
    }
    for (int i = 0; i < 20; ++i) {
        Put(leader, mounted, "grouped-" + std::to_string(i), 1024,
            "group-" + std::to_string(i % 3));
    }
    for (int i = 0; i < 20; ++i) {
        Replica disk(disk_id, 1024, "10.0.0.9:1234", ReplicaStatus::COMPLETE);
        ASSERT_TRUE(leader
                        .AddReplica(disk_id, "grouped-" + std::to_string(i),
                                    TenantId::Default(), disk)
                        .has_value());
    }
    // Free ranges in many shards and reuse them, so that the standby's
    // local records (merged earlier) hold addresses the checkpoint now
    // gives to other keys in other shards.
    for (int i = 0; i < 100; ++i) {
        Upsert(leader, mounted, "key-" + std::to_string(i));
    }

    const auto merge_into = [&](uint32_t workers) {
        auto config = MakeStandbyConfig();
        config.enable_offload = true;
        config.simple_ha_checkpoint_shard_worker_num = workers;
        config.simple_ha_checkpoint_segment_worker_num = 3;
        auto standby = std::make_unique<MasterService>(config);
        auto checkpoint = standby->GetSimpleHALocalCheckpoint();
        // A first, interrupted-in-spirit sync leaves local records behind.
        EXPECT_EQ(SyncCheckpoint(leader, *checkpoint, nullptr, workers,
                                 workers > 1 ? standby.get() : nullptr)
                      .status,
                  ha::simple_ha::CheckpointSyncStatus::kOk);
        return standby;
    };
    // Change the leader between the two syncs so the second merge replaces,
    // reuses ranges and leaves residuals.
    auto serial = merge_into(1);
    auto concurrent = merge_into(8);
    for (int i = 100; i < 200; ++i) {
        ASSERT_TRUE(
            leader.Remove("key-" + std::to_string(i), TenantId::Default(), true)
                .has_value());
    }
    for (int i = 200; i < 300; ++i) {
        Upsert(leader, mounted, "key-" + std::to_string(i));
    }
    // The same scoped key moves from its ordinary shard to a group shard.
    ASSERT_TRUE(
        leader.Remove("key-350", TenantId::Default(), true).has_value());
    Put(leader, mounted, "key-350", 1024, "relocated");
    for (int i = 400; i < 450; ++i) {
        Put(leader, mounted, "key-" + std::to_string(i));
    }
    for (auto* standby : {serial.get(), concurrent.get()}) {
        auto checkpoint = standby->GetSimpleHALocalCheckpoint();
        const uint32_t workers = standby == serial.get() ? 1 : 8;
        ASSERT_EQ(SyncCheckpoint(leader, *checkpoint, nullptr, workers,
                                 workers > 1 ? standby : nullptr)
                      .status,
                  ha::simple_ha::CheckpointSyncStatus::kOk);
    }
    const auto serial_checkpoint = serial->GetSimpleHALocalCheckpoint();
    const auto concurrent_checkpoint = concurrent->GetSimpleHALocalCheckpoint();
    EXPECT_EQ(concurrent_checkpoint->ObjectCount(), 370u);
    EXPECT_EQ(Describe(*concurrent_checkpoint), Describe(*serial_checkpoint));

    // Both promote to the same serving state: every replica at the leader's
    // address, nothing dropped, group routes in place.
    ASSERT_TRUE(serial->StartSimpleHALeader("serial-incarnation"));
    ASSERT_TRUE(concurrent->StartSimpleHALeader("concurrent-incarnation"));
    const auto usage = LocalDiskUsage(*concurrent, disk_id);
    ASSERT_TRUE(usage.has_value());
    EXPECT_EQ(usage->used_bytes, 20 * 1024);
    EXPECT_EQ(RestoreStats(*concurrent).objects, 370u);
    EXPECT_EQ(RestoreStats(*concurrent).dropped_objects, 0u);
    EXPECT_EQ(RestoreStats(*concurrent).dropped_replicas, 0u);
    EXPECT_EQ(RestoreStats(*concurrent).objects, RestoreStats(*serial).objects);
    for (int i = 0; i < 450; ++i) {
        const std::string key = "key-" + std::to_string(i);
        if (i >= 100 && i < 200) {
            EXPECT_FALSE(concurrent->GetReplicaList(key, TenantId::Default())
                             .has_value())
                << key;
            continue;
        }
        EXPECT_EQ(MemoryAddress(*concurrent, key), MemoryAddress(leader, key))
            << key;
    }
    for (int i = 0; i < 20; ++i) {
        const std::string key = "grouped-" + std::to_string(i);
        EXPECT_EQ(MemoryAddress(*concurrent, key), MemoryAddress(leader, key))
            << key;
    }
}

TEST_F(MasterServiceSimpleHATest,
       CheckpointPublishesMultiSegmentInReplicaOrder) {
    auto config = MakeStandbyConfig();
    config.simple_ha_checkpoint_segment_worker_num = 2;
    MasterService standby(config);
    auto cp = standby.GetSimpleHALocalCheckpoint();
    auto* pool = standby.GetSimpleHASegmentPool();
    UUID first_id{0, 1}, second_id{0, 2};
    while (boost::hash<UUID>{}(second_id) % 2 ==
           boost::hash<UUID>{}(first_id) % 2)
        ++second_id.second;
    const auto a = HotSegmentRecord(first_id, generate_uuid(), "a");
    const auto b = HotSegmentRecord(second_id, generate_uuid(), "b");
    const auto now = std::chrono::system_clock::now();
    const auto attempt = cp->BeginMerge("multi", 9);
    ASSERT_TRUE(cp->MergeSegment(a, attempt));
    ASSERT_TRUE(cp->MergeSegment(b, attempt));
    ASSERT_TRUE(cp->BeginParallelMerge(pool));
    auto r = HotObjectRecord("pair", b.base + 8192, 125, b.client_id, now,
                             kHotObjectSize, "b");
    r.replicas.push_back(HotObjectRecord("pair", a.base, 123, a.client_id, now,
                                         kHotObjectSize, "a")
                             .replicas.front());
    pool->StartOwnerMeasurement();
    const auto shard = ha::simple_ha::ObjectRecordShardIndex(
        r, ha::simple_ha::kCheckpointShardCount);
    ASSERT_TRUE(cp->MergeShard(shard, {r}, attempt, pool));
    for (const auto& lane : pool->GetOwnerStats())
        EXPECT_EQ(lane.operations, 1u);
    auto installed = cp->FindObject(TenantId::Default(), "pair");
    ASSERT_TRUE(installed);
    ASSERT_EQ(installed->replicas.size(), 2u);
    EXPECT_EQ(installed->replicas[0].id, 125u);
    EXPECT_EQ(installed->replicas[1].id, 123u);
    EXPECT_EQ(installed->replicas[0]
                  .get_memory_descriptor()
                  .buffer_descriptor.buffer_address_,
              b.base + 8192);
    EXPECT_EQ(installed->replicas[1]
                  .get_memory_descriptor()
                  .buffer_descriptor.buffer_address_,
              a.base);
    ASSERT_TRUE(cp->AbortMerge(attempt));
}

// A scan can observe a deletion followed by a group change. If the newer
// (higher source shard) image has no restorable replicas, a late ordinary
// image must not bring its old key back, even when the standby promotes
// immediately from this interrupted merge.
TEST_F(MasterServiceSimpleHATest, FilteredCrossShardImageSurvivesAbort) {
    MasterService standby(MakeStandbyConfig());
    auto cp = standby.GetSimpleHALocalCheckpoint();
    auto* segments = standby.GetSimpleHASegmentPool();
    const auto head = HotSegmentRecord(generate_uuid(), generate_uuid());
    auto key = KeysInShards("old", 0, 512, 1).front();
    auto group = KeysInShards("new", 512, 1024, 1).front();
    auto original = HotObjectRecord(key, head.base, 123, head.client_id,
                                    std::chrono::system_clock::now());
    auto filtered = original;
    filtered.group_id = group;
    filtered.replicas.front().status = ReplicaStatus::FAILED;
    auto shard_of = [](const auto& record) {
        return ha::simple_ha::ObjectRecordShardIndex(
            record, ha::simple_ha::kCheckpointShardCount);
    };
    const ha::simple_ha::ParallelRunner run = [](auto tasks) {
        for (auto& task : tasks)
            if (task) task();
    };
    cp->ApplyMount(head);
    cp->ApplySet(original);
    const auto attempt = cp->BeginMerge("peer", 10);
    ASSERT_TRUE(cp->MergeSegment(head, attempt));
    ASSERT_TRUE(cp->BeginParallelMerge(segments));
    ASSERT_TRUE(
        cp->MergeShard(shard_of(filtered), {filtered}, attempt, segments));
    ASSERT_TRUE(cp->DrainCheckpointDeferred(attempt, run));
    ASSERT_EQ(cp->ObjectCount(), 0u);
    ASSERT_TRUE(
        cp->MergeShard(shard_of(original), {original}, attempt, segments));
    ASSERT_TRUE(cp->AbortMerge(attempt));
    EXPECT_EQ(cp->ObjectCount(), 0u);
    EXPECT_FALSE(cp->FindObject(TenantId::Default(), key));
}

// Throw after a real residual shard has been erased. Abort may no longer
// fold the old generation back: it finishes the cleanup without borrowing
// the old controller's owner lanes.
TEST_F(MasterServiceSimpleHATest, OwnerCleanupCanFinishAfterPartialFailure) {
    MasterService standby(MakeStandbyConfig());
    auto cp = standby.GetSimpleHALocalCheckpoint();
    auto* segments = standby.GetSimpleHASegmentPool();
    const auto head = HotSegmentRecord(generate_uuid(), generate_uuid());
    const auto now = std::chrono::system_clock::now();
    auto left = KeysInShards("left", 0, 512, 1).front();
    auto right = KeysInShards("right", 512, 1024, 1).front();
    cp->ApplyMount(head);
    cp->ApplySet(HotObjectRecord(left, head.base, 1, head.client_id, now));
    cp->ApplySet(
        HotObjectRecord(right, head.base + 8192, 2, head.client_id, now));
    const auto attempt = cp->BeginMerge("owner-cleanup", 12);
    ASSERT_TRUE(cp->MergeSegment(head, attempt));
    ASSERT_TRUE(cp->BeginParallelMerge(segments));
    auto keep = HotObjectRecord("keep", head.base, 3, head.client_id, now);
    const auto shard = ha::simple_ha::ObjectRecordShardIndex(
        keep, ha::simple_ha::kCheckpointShardCount);
    ASSERT_TRUE(cp->MergeShard(shard, {keep}, attempt, segments));
    ASSERT_TRUE(cp->EndParallelMerge(attempt));
    ASSERT_TRUE(cp->MarkMergeInstalled(attempt));
    EXPECT_THROW(cp->EraseResiduals([](auto tasks) {
        for (auto& task : tasks) {
            if (task) {
                task();
                throw std::runtime_error("after clearing one residual shard");
            }
        }
    }),
                 std::runtime_error);
    EXPECT_FALSE(cp->merge_complete());
    EXPECT_EQ(cp->applied_seq(), 0u);
    cp->AbortMerge(attempt);
    EXPECT_TRUE(cp->merge_complete());
    EXPECT_EQ(cp->applied_seq(), 12u);
    EXPECT_EQ(cp->ObjectCount(), 1u);
    ASSERT_TRUE(standby.StartSimpleHALeader("after-recovery"));
    EXPECT_EQ(MemoryAddress(standby, "keep"), head.base);
}

// Writes made while the shards are fetched concurrently converge after the
// replay, as with a serial fetch.
TEST_F(MasterServiceSimpleHATest, WritesDuringAConcurrentScanConverge) {
    MasterService leader(MakeConfig());
    const auto mounted = Mount(leader, "concurrent-scan-segment");
    for (int i = 0; i < 300; ++i) {
        Put(leader, mounted, "key-" + std::to_string(i));
    }
    MasterService standby_service(MakeStandbyConfig());
    auto standby = standby_service.GetSimpleHALocalCheckpoint();
    std::mutex write_mutex;
    int writes = 0;
    auto result = SyncCheckpoint(
        leader, *standby,
        [&](uint32_t, uint32_t shard_index) {
            if (shard_index % 97 != 0) {
                return;
            }
            std::lock_guard<std::mutex> lock(write_mutex);
            const int n = writes++;
            Put(leader, mounted, "during-" + std::to_string(n));
            Upsert(leader, mounted, "key-" + std::to_string(n));
            EXPECT_TRUE(leader
                            .Remove("key-" + std::to_string(150 + n),
                                    TenantId::Default(), true)
                            .has_value());
        },
        8);
    ASSERT_EQ(result.status, ha::simple_ha::CheckpointSyncStatus::kOk)
        << result.error;
    ASSERT_GT(writes, 0);
    PullAndApply(leader, *standby);
    ha::simple_ha::LocalCheckpoint quiescent;
    ASSERT_EQ(SyncCheckpoint(leader, quiescent).status,
              ha::simple_ha::CheckpointSyncStatus::kOk);
    EXPECT_EQ(Describe(*standby), Describe(quiescent));
}

// The callback handler serializes on the checkpoint serialize threads and
// answers every request; a demotion while chunks are queued answers them
// without serving a drained shard.
TEST_F(MasterServiceSimpleHATest, AsyncChunkHandlerServesAndSurvivesDemotion) {
    MasterService leader(MakeConfig());
    const auto mounted = Mount(leader, "async-segment");
    for (int i = 0; i < 200; ++i) {
        Put(leader, mounted, "key-" + std::to_string(i));
    }
    auto begin = leader.BeginCheckpoint();
    ASSERT_TRUE(begin.has_value());
    ASSERT_EQ(begin->status,
              static_cast<uint8_t>(ha::simple_ha::CheckpointStatus::kOk));

    std::mutex mutex;
    std::condition_variable cv;
    size_t answered = 0;
    size_t objects = 0;
    size_t failed = 0;
    constexpr uint32_t kShards = ha::simple_ha::kCheckpointShardCount;
    for (uint32_t shard = 0; shard < kShards; ++shard) {
        SimpleHACheckpointChunkRequest request;
        request.session_id = begin->incarnation;
        request.checkpoint_id = begin->checkpoint_id;
        request.tenant_index = 0;
        request.shard_index = shard;
        request.max_bytes = ha::simple_ha::kCheckpointShardPageBytes;
        leader.CheckpointChunkAsync(
            request,
            [&](tl::expected<SimpleHACheckpointChunkResponse, ErrorCode>
                    response) {
                std::lock_guard<std::mutex> lock(mutex);
                ++answered;
                if (!response ||
                    response->status !=
                        static_cast<uint8_t>(
                            ha::simple_ha::CheckpointStatus::kOk)) {
                    ++failed;
                } else if (!response->data.empty()) {
                    auto records =
                        ha::simple_ha::DecodeObjectRecords(response->data);
                    ASSERT_TRUE(records.has_value());
                    objects += records->size();
                }
                cv.notify_all();
            });
    }
    {
        std::unique_lock<std::mutex> lock(mutex);
        ASSERT_TRUE(cv.wait_for(lock, std::chrono::seconds(30),
                                [&] { return answered == kShards; }));
    }
    EXPECT_EQ(failed, 0u);
    EXPECT_EQ(objects, 200u);

    // Queue a round, then demote: every request is answered, none with data
    // after the session ended.
    answered = 0;
    failed = 0;
    for (uint32_t shard = 0; shard < kShards; ++shard) {
        SimpleHACheckpointChunkRequest request;
        request.session_id = begin->incarnation;
        request.checkpoint_id = begin->checkpoint_id;
        request.shard_index = shard;
        request.max_bytes = ha::simple_ha::kCheckpointShardPageBytes;
        leader.CheckpointChunkAsync(
            request,
            [&](tl::expected<SimpleHACheckpointChunkResponse, ErrorCode>
                    response) {
                std::lock_guard<std::mutex> lock(mutex);
                ++answered;
                if (!response ||
                    response->status !=
                        static_cast<uint8_t>(
                            ha::simple_ha::CheckpointStatus::kOk)) {
                    ++failed;
                }
                cv.notify_all();
            });
    }
    leader.StopSimpleHALeader(/*move_drain=*/true);
    {
        std::unique_lock<std::mutex> lock(mutex);
        ASSERT_TRUE(cv.wait_for(lock, std::chrono::seconds(30),
                                [&] { return answered == kShards; }));
    }
    // After the demotion the chunk handler has no session.
    SimpleHACheckpointChunkRequest late;
    late.session_id = begin->incarnation;
    late.checkpoint_id = begin->checkpoint_id;
    bool late_answered = false;
    leader.CheckpointChunkAsync(
        late,
        [&](tl::expected<SimpleHACheckpointChunkResponse, ErrorCode> response) {
            EXPECT_FALSE(response.has_value());
            EXPECT_EQ(response.error(),
                      ErrorCode::UNAVAILABLE_IN_CURRENT_STATUS);
            late_answered = true;
        });
    EXPECT_TRUE(late_answered);
}

// Invariant 10: the scan covers every tenant, the residual cleanup removes a
// tenant the leader does not have, and the WAL replay keeps the tenants apart.
TEST_F(MasterServiceSimpleHATest, CheckpointCarriesEveryTenant) {
    const std::vector<TenantId> tenants = {
        TenantId::Default(), TenantId("tenant-b"), TenantId("tenant-a")};
    // Multi-tenant mode needs a quota policy for every tenant written to.
    TenantQuotaPolicySnapshot policy;
    for (const auto& tenant : tenants) {
        policy.tenant_quotas.emplace(tenant.value(), 1ULL << 30);
    }
    struct PolicyFile {
        std::filesystem::path path;
        ~PolicyFile() { std::filesystem::remove(path); }
    } policy_file{
        std::filesystem::temp_directory_path() /
        ("simple_ha_tenant_policy_" + std::to_string(::getpid()) + ".yaml")};
    std::ofstream(policy_file.path) << FormatTenantQuotaPolicyYaml(policy);
    MasterService leader(
        MasterServiceConfig::builder()
            .set_default_kv_lease_ttl(50)
            .set_enable_simple_ha(true)
            .set_simple_ha_wal_slots(1024)
            .set_simple_ha_incarnation(kIncarnation)
            .set_enable_multi_tenants(true)
            .set_tenant_quota_connector_type("file")
            .set_tenant_quota_connector_uri(policy_file.path.string())
            .build());
    const auto mounted = Mount(leader, "tenant-segment");
    for (const auto& tenant : tenants) {
        // The same keys in every tenant.
        for (int i = 0; i < 3; ++i) {
            Put(leader, mounted, "key-" + std::to_string(i), 1024, {}, tenant);
        }
    }
    ha::simple_ha::LocalCheckpoint standby;
    ha::simple_ha::ObjectRecord gone;
    gone.tenant_id = TenantId("tenant-gone");
    gone.key = "key-0";
    gone.size = 1;
    standby.UpsertObject(gone);

    ASSERT_EQ(SyncCheckpoint(leader, standby).status,
              ha::simple_ha::CheckpointSyncStatus::kOk);
    EXPECT_EQ(standby.ObjectCount(), 9u);
    for (const auto& tenant : tenants) {
        for (int i = 0; i < 3; ++i) {
            EXPECT_TRUE(standby.FindObject(tenant, "key-" + std::to_string(i)))
                << tenant.value() << "/key-" << i;
        }
    }
    EXPECT_FALSE(standby.FindObject(TenantId("tenant-gone"), "key-0"));

    ASSERT_TRUE(leader.Remove("key-0", TenantId("tenant-a"), true).has_value());
    Put(leader, mounted, "key-3", 1024, {}, TenantId("tenant-b"));
    PullAndApply(leader, standby);
    EXPECT_FALSE(standby.FindObject(TenantId("tenant-a"), "key-0"));
    EXPECT_TRUE(standby.FindObject(TenantId::Default(), "key-0"));
    EXPECT_TRUE(standby.FindObject(TenantId("tenant-b"), "key-3"));
    EXPECT_FALSE(standby.FindObject(TenantId::Default(), "key-3"));
    ha::simple_ha::LocalCheckpoint quiescent;
    ASSERT_EQ(SyncCheckpoint(leader, quiescent).status,
              ha::simple_ha::CheckpointSyncStatus::kOk);
    EXPECT_EQ(Describe(standby), Describe(quiescent));
}

// Invariants 16, 18 and 19 at the leader's handler: a chunk request with
// another session id, or after the session was idle past its timeout, fails
// with UNAVAILABLE_IN_CURRENT_STATUS, so the standby starts a new checkpoint.
// A request with a stale session id leaves the active session usable.
TEST_F(MasterServiceSimpleHATest,
       CheckpointChunkRejectsStaleAndExpiredSessions) {
    MasterService leader(MasterServiceConfig::builder()
                             .set_default_kv_lease_ttl(50)
                             .set_enable_simple_ha(true)
                             .set_simple_ha_wal_slots(1024)
                             .set_simple_ha_incarnation(kIncarnation)
                             .set_simple_ha_checkpoint_session_timeout_ms(200)
                             .build());
    const auto mounted = Mount(leader, "session-segment");
    Put(leader, mounted, "session-key");
    auto begin = leader.BeginCheckpoint();
    ASSERT_TRUE(begin.has_value());
    ASSERT_EQ(begin->incarnation, kIncarnation);

    SimpleHACheckpointChunkRequest request;
    request.session_id = "other-incarnation";
    request.checkpoint_id = begin->checkpoint_id;
    request.max_bytes = ha::simple_ha::kCheckpointChunkBytes;
    auto stale = leader.CheckpointChunk(request);
    ASSERT_FALSE(stale.has_value());
    EXPECT_EQ(stale.error(), ErrorCode::UNAVAILABLE_IN_CURRENT_STATUS);

    request.session_id = begin->incarnation;
    auto current = leader.CheckpointChunk(request);
    ASSERT_TRUE(current.has_value());
    EXPECT_EQ(current->status,
              static_cast<uint8_t>(ha::simple_ha::CheckpointStatus::kOk));

    std::this_thread::sleep_for(std::chrono::milliseconds(300));
    auto expired = leader.CheckpointChunk(request);
    ASSERT_FALSE(expired.has_value());
    EXPECT_EQ(expired.error(), ErrorCode::UNAVAILABLE_IN_CURRENT_STATUS);

    auto again = leader.BeginCheckpoint();
    ASSERT_TRUE(again.has_value());
    EXPECT_NE(again->checkpoint_id, begin->checkpoint_id);
    request.checkpoint_id = again->checkpoint_id;
    current = leader.CheckpointChunk(request);
    ASSERT_TRUE(current.has_value());
    EXPECT_EQ(current->status,
              static_cast<uint8_t>(ha::simple_ha::CheckpointStatus::kOk));
}

TEST_F(MasterServiceSimpleHATest, StateAndLeaderWiring) {
    auto config = MasterServiceConfig::builder()
                      .set_default_kv_lease_ttl(50)
                      .set_enable_simple_ha(true)
                      .set_simple_ha_wal_slots(1024)
                      .build();
    MasterService service(config);

    auto state = service.GetSimpleHAState();
    ASSERT_TRUE(state.has_value());
    EXPECT_FALSE(state->has_data);
    EXPECT_EQ(state->key_count, 0u);
    EXPECT_EQ(state->applied_seq, 0u);
    EXPECT_TRUE(state->incarnation.empty());

    ASSERT_TRUE(service.StartSimpleHALeader("wired-incarnation"));
    EXPECT_FALSE(service.StartSimpleHALeader("other-incarnation"));

    const auto mounted = Mount(service, "wired-segment");
    // Invariant 08: a node without objects is empty, whatever its segments.
    state = service.GetSimpleHAState();
    ASSERT_TRUE(state.has_value());
    EXPECT_FALSE(state->has_data);
    EXPECT_EQ(state->key_count, 0u);
    EXPECT_EQ(state->applied_seq, 1u);

    const std::string key = "wired-key";
    Put(service, mounted, key);
    state = service.GetSimpleHAState();
    ASSERT_TRUE(state.has_value());
    EXPECT_TRUE(state->has_data);
    EXPECT_GE(state->key_count, 1u);
    EXPECT_EQ(state->incarnation, "wired-incarnation");
    EXPECT_EQ(state->applied_seq, WalLastSeq(service));

    // Demotion moves the serving records into the local checkpoint, which
    // keeps the drained WAL's identity for the next promotion probe.
    const auto last_seq = WalLastSeq(service);
    service.StopSimpleHALeader();
    EXPECT_FALSE(HasWal(service));
    state = service.GetSimpleHAState();
    ASSERT_TRUE(state.has_value());
    EXPECT_TRUE(state->has_data);
    EXPECT_EQ(state->key_count, 1u);
    EXPECT_EQ(state->incarnation, "wired-incarnation");
    EXPECT_EQ(state->applied_seq, last_seq);
}

TEST_F(MasterServiceSimpleHATest, ServeGateRejectsWhenClosed) {
    MasterService service(MakeConfig());
    service.SetSimpleHAServeGate([] { return false; });

    Segment segment;
    segment.id = generate_uuid();
    segment.name = "gated-segment";
    segment.base = kSegmentBase;
    segment.size = kSegmentSize;
    segment.te_endpoint = "gated-endpoint";
    const UUID client_id = generate_uuid();
    auto mount = service.MountSegment(segment, client_id);
    ASSERT_FALSE(mount.has_value());
    EXPECT_EQ(mount.error(), ErrorCode::UNAVAILABLE_IN_CURRENT_STATUS);

    auto get = service.GetReplicaList("missing", TenantId::Default());
    ASSERT_FALSE(get.has_value());
    EXPECT_EQ(get.error(), ErrorCode::UNAVAILABLE_IN_CURRENT_STATUS);

    auto put = service.PutStart(client_id, "gated-key", TenantId::Default(),
                                1024, ReplicateConfig{});
    ASSERT_FALSE(put.has_value());
    EXPECT_EQ(put.error(), ErrorCode::UNAVAILABLE_IN_CURRENT_STATUS);

    service.SetSimpleHAServeGate([] { return true; });
    ASSERT_TRUE(service.MountSegment(segment, client_id).has_value());
    ReplicateConfig config;
    config.replica_num = 1;
    config.preferred_segments = {segment.name};
    ASSERT_TRUE(service
                    .PutStart(client_id, "gated-key", TenantId::Default(),
                              1024, config)
                    .has_value());
    ASSERT_TRUE(service
                    .PutEnd(client_id, "gated-key", TenantId::Default(),
                            ReplicaType::MEMORY)
                    .has_value());
    ASSERT_TRUE(
        service.GetReplicaList("gated-key", TenantId::Default()).has_value());
}

// A shutdown takes the WAL off the leader but leaves it to be freed with the
// service: the role controller releases leadership only after
// StopSimpleHALeader returns, and freeing a full ring there took 8.3 s. The
// stop is final: no promotion runs while that ring is still allocated.
TEST_F(MasterServiceSimpleHATest, ShutdownFreesTheWalWithTheService) {
    std::weak_ptr<ha::simple_ha::SimpleHAWal> wal;
    {
        MasterService service(MakeConfig());
        const auto mounted = Mount(service, "shutdown-segment");
        Put(service, mounted, "shutdown-key");
        wal = WatchWal(service);
        ASSERT_FALSE(wal.expired());

        service.StopSimpleHALeader(/*move_drain=*/false);
        EXPECT_FALSE(HasWal(service));
        EXPECT_FALSE(wal.expired());

        EXPECT_FALSE(service.StartSimpleHALeader("after-shutdown"));
        EXPECT_FALSE(HasWal(service));
        EXPECT_FALSE(wal.expired());
    }
    EXPECT_TRUE(wal.expired());
}

// A -> B -> A: a demoted leader promoted again. The demotion frees its WAL
// under simple_ha_state_mutex_, which the promotion takes as well, so the new
// term never starts while the previous ring is still allocated.
TEST_F(MasterServiceSimpleHATest, PromotionAfterDemotionStartsWithoutOldWal) {
    MasterService service(MakeConfig());
    const auto mounted = Mount(service, "aba-segment");
    Put(service, mounted, "aba-key");
    const auto first_term = WatchWal(service);
    ASSERT_FALSE(first_term.expired());

    service.StopSimpleHALeader(/*move_drain=*/true);
    EXPECT_FALSE(HasWal(service));
    EXPECT_TRUE(first_term.expired());

    ASSERT_TRUE(service.StartSimpleHALeader("aba-second-term"));
    ASSERT_TRUE(HasWal(service));
    EXPECT_EQ(WalIncarnation(service), "aba-second-term");
    EXPECT_TRUE(first_term.expired());
}

TEST_F(MasterServiceSimpleHATest, BatchExistRequestIsRefusedAfterRepromotion) {
    MasterService service(MakeConfig());
    const auto mounted = Mount(service, "batch-term-segment");
    const std::vector<std::string> keys = {"batch-term-key", "missing",
                                           "batch-term-key"};
    Put(service, mounted, keys.front());
    const auto first_term = service.CaptureBatchExistTerm();
    ASSERT_TRUE(first_term.has_value());

    service.StopSimpleHALeader();
    const auto standby_term = service.CaptureBatchExistTerm();
    ASSERT_FALSE(standby_term.has_value());
    EXPECT_EQ(standby_term.error(), ErrorCode::UNAVAILABLE_IN_CURRENT_STATUS);
    ASSERT_TRUE(service.StartSimpleHALeader("batch-second-term"));

    auto stale = service.BatchExistKey(keys, TenantId::Default(), *first_term);
    ASSERT_EQ(stale.size(), keys.size());
    for (const auto& result : stale) {
        ASSERT_FALSE(result.has_value());
        EXPECT_EQ(result.error(), ErrorCode::UNAVAILABLE_IN_CURRENT_STATUS);
    }
    const auto second_term = service.CaptureBatchExistTerm();
    ASSERT_TRUE(second_term.has_value());
    auto fresh = service.BatchExistKey(keys, TenantId::Default(), *second_term);
    ASSERT_EQ(fresh.size(), keys.size());
    for (const auto& result : fresh) ASSERT_TRUE(result.has_value());
    EXPECT_TRUE(*fresh[0]);
    EXPECT_FALSE(*fresh[1]);
    EXPECT_TRUE(*fresh[2]);
}

// A -> B -> A with memory eviction by lease: the memory lists move with
// the serving state, and after the second promotion they are the
// standby's objects, consistent with the maps.
TEST_F(MasterServiceSimpleHATest, PromotionKeepsTheMemoryListsConsistent) {
    auto config = MakeConfig();
    config.enable_global_lru_eviction = true;
    MasterService service(config);
    ASSERT_TRUE(
        service.PauseMemoryEvictionAndRingForTesting(std::chrono::seconds(10)));
    const auto mounted = Mount(service, "lru-segment");
    Put(service, mounted, "lru-key");
    auto census = service.CheckMemoryIndexesForTesting();
    ASSERT_TRUE(census.has_value());
    EXPECT_EQ(census->entries, census->holders);
    EXPECT_GT(census->entries, 0);

    service.StopSimpleHALeader(/*move_drain=*/true);
    ASSERT_TRUE(service.StartSimpleHALeader("lru-second-term"));
    census = service.CheckMemoryIndexesForTesting();
    ASSERT_TRUE(census.has_value());
    EXPECT_EQ(census->entries, census->holders);
    const auto keys =
        service.MemoryListKeysForTesting("lru-key", TenantId::Default());
    if (keys.has_value()) {
        EXPECT_NE(std::find(keys->begin(), keys->end(), "lru-key"),
                  keys->end());
    }
}

// -- M5: move-drain, promotion restore and read leases ------------------------

TEST_F(MasterServiceSimpleHATest, MoveDrainMovesServingStateIntoCheckpoint) {
    auto config = MakeConfig();
    config.enable_offload = true;
    MasterService service(config);
    const auto mounted = Mount(service, "drain-segment");
    constexpr size_t kMemoryObjects = 8;
    for (size_t i = 0; i < kMemoryObjects; ++i) {
        Put(service, mounted, "drain-key-" + std::to_string(i));
    }
    const UUID disk_client = generate_uuid();
    ASSERT_TRUE(service.MountLocalDiskSegment(disk_client, true).has_value());
    Replica disk_replica(disk_client, 128, "10.0.0.9:1234",
                         ReplicaStatus::COMPLETE);
    ASSERT_TRUE(service
                    .AddReplica(disk_client, "drain-disk-key",
                                TenantId::Default(), disk_replica)
                    .has_value());
    constexpr size_t kObjects = kMemoryObjects + 1;
    ASSERT_EQ(service.GetKeyCount(), kObjects);

    auto checkpoint = service.GetSimpleHALocalCheckpoint();
    ASSERT_TRUE(checkpoint->Empty());
    const auto last_seq = WalLastSeq(service);

    // The move-drain moves the serving objects into the hot store as they
    // are: no object is copied (the key count stays 1x) and the buffers keep
    // their addresses.
    const int64_t keys_before = MasterMetricManager::instance().get_key_count();
    const uintptr_t address = MemoryAddress(service, "drain-key-0");
    service.StopSimpleHALeader();
    EXPECT_EQ(MasterMetricManager::instance().get_key_count(), keys_before);
    const auto drained =
        checkpoint->FindObject(TenantId::Default(), "drain-key-0");
    ASSERT_TRUE(drained.has_value());
    ASSERT_EQ(drained->replicas.size(), 1u);
    EXPECT_EQ(drained->replicas[0]
                  .get_memory_descriptor()
                  .buffer_descriptor.buffer_address_,
              address);
    EXPECT_EQ(DrainStats(service).objects, kObjects);
    EXPECT_EQ(DrainStats(service).memory_segments, 1u);
    EXPECT_EQ(DrainStats(service).local_disk_segments, 1u);

    // The serving state is empty and no longer replicated.
    EXPECT_FALSE(HasWal(service));
    EXPECT_EQ(service.GetKeyCount(), 0u);
    EXPECT_TRUE(MountedSegmentNames(service).empty());
    EXPECT_FALSE(LocalDiskUsage(service, disk_client).has_value());
    EXPECT_EQ(OkClientCount(service), 0u);
    auto pull = service.PullWal(kIncarnation, 1, 16);
    ASSERT_FALSE(pull.has_value());
    EXPECT_EQ(pull.error(), ErrorCode::UNAVAILABLE_IN_CURRENT_STATUS);
    auto begin = service.BeginCheckpoint();
    ASSERT_FALSE(begin.has_value());
    EXPECT_EQ(begin.error(), ErrorCode::UNAVAILABLE_IN_CURRENT_STATUS);

    // The local checkpoint holds the complete drained state of this WAL.
    EXPECT_EQ(checkpoint->ObjectCount(), kObjects);
    EXPECT_EQ(checkpoint->SegmentCount(), 2u);
    EXPECT_EQ(checkpoint->incarnation(), kIncarnation);
    EXPECT_EQ(checkpoint->applied_seq(), last_seq);
    EXPECT_TRUE(checkpoint->merge_complete());
    EXPECT_TRUE(checkpoint->wal_caught_up());
    EXPECT_TRUE(checkpoint->FindSegment(mounted.segment.id));
    auto disk_segment = checkpoint->FindSegment(disk_client);
    ASSERT_TRUE(disk_segment.has_value());
    EXPECT_EQ(disk_segment->kind, ha::simple_ha::SegmentKind::kLocalDisk);
    EXPECT_TRUE(disk_segment->enable_offloading);
    auto disk_object =
        checkpoint->FindObject(TenantId::Default(), "drain-disk-key");
    ASSERT_TRUE(disk_object.has_value());
    ASSERT_EQ(disk_object->replicas.size(), 1u);
    EXPECT_TRUE(disk_object->replicas[0].is_local_disk_replica());

    // A second demotion is a no-op.
    service.StopSimpleHALeader();
    EXPECT_EQ(checkpoint->ObjectCount(), kObjects);
    EXPECT_EQ(checkpoint->incarnation(), kIncarnation);
}

// Regression: the demoting leader held the leader key for the
// whole 60 s move-drain, so the caught-up peer could not take over. The key is
// now released once this node can no longer write, before the drain, and the
// peer's probe gets the drained state without waiting for the drain.
TEST_F(MasterServiceSimpleHATest, MoveDrainReleasesLeadershipBeforeDraining) {
    MasterService service(MakeConfig());
    const auto mounted = Mount(service, "release-segment");
    constexpr size_t kObjects = 4;
    for (size_t i = 0; i < kObjects; ++i) {
        Put(service, mounted, "release-key-" + std::to_string(i));
    }
    const auto last_seq = WalLastSeq(service);
    const auto wal = WatchWal(service);
    auto checkpoint = service.GetSimpleHALocalCheckpoint();
    ASSERT_TRUE(checkpoint->Empty());

    // The probe runs on another thread: an RPC handler, while the demoting
    // thread holds the drain's locks.
    auto probe = [&service] {
        auto answer = std::async(std::launch::async, [&service] {
            return service.GetSimpleHAState();
        });
        EXPECT_EQ(answer.wait_for(std::chrono::seconds(5)),
                  std::future_status::ready)
            << "the probe waited for the move-drain";
        return answer.get();
    };
    auto expect_drained_state =
        [&](const tl::expected<SimpleHAGetStateResponse, ErrorCode>& state) {
            ASSERT_TRUE(state.has_value());
            EXPECT_EQ(state->incarnation, kIncarnation);
            EXPECT_EQ(state->applied_seq, last_seq);
            EXPECT_TRUE(state->has_data);
            EXPECT_EQ(state->key_count, kObjects);
        };

    bool released = false;
    bool hook_ran = false;
    service.SetSimpleHABeforeMoveDrainForTesting([&] {
        hook_ran = true;
        // Released, and nothing drained yet.
        EXPECT_TRUE(released);
        EXPECT_TRUE(checkpoint->Empty());
        expect_drained_state(probe());
    });
    service.StopSimpleHALeader(/*move_drain=*/true, [&] {
        released = true;
        // No write can come any more: the WAL is gone.
        EXPECT_FALSE(HasWal(service));
        EXPECT_TRUE(checkpoint->Empty());
        expect_drained_state(probe());
    });
    EXPECT_TRUE(released);
    EXPECT_TRUE(hook_ran);

    // The local checkpoint now answers the probe, with the same state, and
    // the ring is freed before the demotion returns.
    EXPECT_EQ(checkpoint->ObjectCount(), kObjects);
    EXPECT_EQ(checkpoint->incarnation(), kIncarnation);
    EXPECT_EQ(checkpoint->applied_seq(), last_seq);
    EXPECT_FALSE(HasDemotionState(service));
    expect_drained_state(service.GetSimpleHAState());
    EXPECT_TRUE(wal.expired());
}

// A shutdown neither drains nor releases from inside: the role controller
// releases after it returns, as before.
TEST_F(MasterServiceSimpleHATest, ShutdownDoesNotReleaseFromTheDemotion) {
    MasterService service(MakeConfig());
    const auto mounted = Mount(service, "shutdown-release-segment");
    Put(service, mounted, "shutdown-release-key");
    bool released = false;
    bool hook_ran = false;
    service.SetSimpleHABeforeMoveDrainForTesting([&] { hook_ran = true; });
    service.StopSimpleHALeader(/*move_drain=*/false, [&] { released = true; });
    EXPECT_FALSE(released);
    EXPECT_FALSE(hook_ran);
    EXPECT_FALSE(HasWal(service));
    EXPECT_FALSE(HasDemotionState(service));
    EXPECT_TRUE(service.GetSimpleHALocalCheckpoint()->Empty());
}

// The peer that wins the released key probes the demoting node and applies
// the promotion table to the drained state it gets back: a caught-up peer
// serves at once, one behind resigns, so the demoting node serves its
// complete records again once its drain is done instead of losing the tail.
TEST_F(MasterServiceSimpleHATest, PeerPromotionDecidesOnTheDrainedState) {
    MasterService service(MakeConfig());
    const auto mounted = Mount(service, "decide-segment");
    Put(service, mounted, "decide-key-0");
    Put(service, mounted, "decide-key-1");
    const auto last_seq = WalLastSeq(service);

    std::optional<SimpleHAGetStateResponse> during_drain;
    service.SetSimpleHABeforeMoveDrainForTesting([&] {
        auto answer = std::async(std::launch::async, [&service] {
            return service.GetSimpleHAState();
        });
        ASSERT_EQ(answer.wait_for(std::chrono::seconds(5)),
                  std::future_status::ready);
        auto state = answer.get();
        ASSERT_TRUE(state.has_value());
        during_drain = *state;
    });
    service.StopSimpleHALeader(/*move_drain=*/true, [] {});
    ASSERT_TRUE(during_drain.has_value());

    ha::simple_ha::SimpleHAProbeState drained;
    drained.has_data = during_drain->has_data;
    drained.key_count = during_drain->key_count;
    drained.applied_seq = during_drain->applied_seq;
    drained.incarnation = during_drain->incarnation;

    auto decide = [&](ha::simple_ha::WalSeq peer_applied) {
        ha::simple_ha::PromotionContext context;
        context.merge_complete = true;
        context.local.has_data = true;
        context.local.key_count = 2;
        context.local.applied_seq = peer_applied;
        context.local.incarnation = kIncarnation;
        context.peer_probe_ok = true;
        context.peer = drained;
        context.peer_presence_exists = true;
        return ha::simple_ha::DecidePromotion(context);
    };
    // Caught up (the 11-22 case: both at 262481106).
    EXPECT_EQ(decide(last_seq), ha::simple_ha::PromotionAction::kServe);
    // Behind the drained leader: the peer must not serve its older records.
    ASSERT_GT(last_seq, 1u);
    EXPECT_EQ(decide(last_seq - 1), ha::simple_ha::PromotionAction::kResign);
}

TEST_F(MasterServiceSimpleHATest, PromotionRestoresServingStateWithReadLeases) {
    constexpr uint64_t kLeaseTtlMs = 60000;
    MasterService service(MakeConfig(true, kLeaseTtlMs));
    const auto mounted = Mount(service, "restore-segment");
    const std::vector<std::string> keys = {"plain-a", "plain-b", "member-1",
                                           "member-2"};
    Put(service, mounted, keys[0]);
    Put(service, mounted, keys[1]);
    Put(service, mounted, keys[2], 1024, "group-x");
    Put(service, mounted, keys[3], 1024, "group-x");
    std::map<std::string, uintptr_t> addresses;
    std::map<std::string, ReplicaID> replica_ids;
    ReplicaID max_restored_id = 0;
    for (const auto& key : keys) {
        addresses[key] = MemoryAddress(service, key);
        auto replicas = service.GetReplicaList(key, TenantId::Default());
        ASSERT_TRUE(replicas.has_value());
        replica_ids[key] = replicas->replicas[0].id;
        max_restored_id = std::max(max_restored_id, replicas->replicas[0].id);
    }

    service.StopSimpleHALeader();
    ASSERT_EQ(service.GetKeyCount(), 0u);

    const auto before_restore = std::chrono::system_clock::now();
    ASSERT_TRUE(service.StartSimpleHALeader("restored-incarnation"));
    const auto after_restore = std::chrono::system_clock::now();

    // The restored records are the base state of the new WAL, not entries.
    EXPECT_EQ(WalIncarnation(service), "restored-incarnation");
    EXPECT_EQ(WalLastSeq(service), 0u);
    EXPECT_TRUE(service.GetSimpleHALocalCheckpoint()->Empty());
    EXPECT_EQ(RestoreStats(service).objects, keys.size());
    EXPECT_EQ(RestoreStats(service).memory_segments, 1u);
    EXPECT_EQ(RestoreStats(service).dropped_objects, 0u);
    EXPECT_EQ(RestoreStats(service).dropped_replicas, 0u);
    EXPECT_EQ(service.GetKeyCount(), keys.size());

    // Every restored object holds the default read lease through the
    // promotion floor, one for all objects, so group members share it
    // (invariant 11).
    const auto floor = LeaseFloor(service);
    EXPECT_GE(floor, before_restore + std::chrono::milliseconds(kLeaseTtlMs));
    EXPECT_LE(floor, after_restore + std::chrono::milliseconds(kLeaseTtlMs));
    auto remove = service.Remove(keys[0], TenantId::Default(), false);
    ASSERT_FALSE(remove.has_value());
    EXPECT_EQ(remove.error(), ErrorCode::OBJECT_HAS_LEASE);
    EXPECT_EQ(GroupRoute(service, keys[2]),
              std::optional<std::string>("group-x"));

    // Reads are served from the original buffers and replica ids.
    for (const auto& key : keys) {
        EXPECT_EQ(MemoryAddress(service, key), addresses[key]) << key;
        const auto replicas = ServingReplicas(service, key);
        ASSERT_EQ(replicas.size(), 1u) << key;
        EXPECT_EQ(replicas[0].id, replica_ids[key]) << key;
    }

    // New allocations do not overlap the restored ranges, and new replica ids
    // continue after the restored ones.
    Put(service, mounted, "after-restore");
    const uintptr_t fresh = MemoryAddress(service, "after-restore");
    for (const auto& [key, address] : addresses) {
        EXPECT_TRUE(fresh + 1024 <= address || address + 1024 <= fresh) << key;
    }
    auto fresh_replicas =
        service.GetReplicaList("after-restore", TenantId::Default());
    ASSERT_TRUE(fresh_replicas.has_value());
    EXPECT_GT(fresh_replicas->replicas[0].id, max_restored_id);

    // The restored client is asked to remount once; the remount keeps the
    // restored objects.
    auto ping = service.Ping(mounted.client_id);
    ASSERT_TRUE(ping.has_value());
    EXPECT_EQ(ping->client_status, ClientStatus::NEED_REMOUNT);
    ASSERT_TRUE(service.ReMountSegment({mounted.segment}, mounted.client_id)
                    .has_value());
    ping = service.Ping(mounted.client_id);
    ASSERT_TRUE(ping.has_value());
    EXPECT_EQ(ping->client_status, ClientStatus::OK);
    EXPECT_EQ(service.GetKeyCount(), keys.size() + 1);
    EXPECT_EQ(MemoryAddress(service, keys[1]), addresses[keys[1]]);
}

// The promotion floor is the read lease of every object for one default
// lease; after it the objects can be removed and evicted again.
TEST_F(MasterServiceSimpleHATest, PromotionLeaseFloorExpires) {
    constexpr uint64_t kLeaseTtlMs = 200;
    MasterService service(MakeConfig(true, kLeaseTtlMs));
    const auto mounted = Mount(service, "floor-segment");
    Put(service, mounted, "floor-key");
    // Without a promotion there is no floor: an unread object has no lease.
    ASSERT_TRUE(
        service.Remove("floor-key", TenantId::Default(), false).has_value());
    Put(service, mounted, "floor-key");
    service.StopSimpleHALeader();
    ASSERT_TRUE(service.StartSimpleHALeader("floor-incarnation"));

    auto remove = service.Remove("floor-key", TenantId::Default(), false);
    ASSERT_FALSE(remove.has_value());
    EXPECT_EQ(remove.error(), ErrorCode::OBJECT_HAS_LEASE);
    std::this_thread::sleep_for(std::chrono::milliseconds(2 * kLeaseTtlMs));
    EXPECT_TRUE(
        service.Remove("floor-key", TenantId::Default(), false).has_value());
}

// A restored client may reach the new leader only once its heartbeat's ping
// to the old leader times out, a whole RPC timeout when the old leader hangs.
// The client monitor keeps it, with its segment and objects, past the client
// TTL until the grace ends; a client that never comes back is then expired
// like any other.
TEST_F(MasterServiceSimpleHATest,
       RestoredClientsOutliveTheTtlUntilTheGraceEnds) {
    MasterService service(
        MakeShortTtlConfig(/*restored_client_grace_ms=*/4000));
    const auto mounted = Mount(service, "grace-segment");
    Put(service, mounted, "grace-key");
    service.StopSimpleHALeader();
    ASSERT_TRUE(service.StartSimpleHALeader("grace-incarnation"));
    ASSERT_EQ(ServingObjectCount(service), 1u);

    std::this_thread::sleep_for(std::chrono::milliseconds(2500));
    EXPECT_EQ(OkClientCount(service), 1u);
    EXPECT_EQ(ServingObjectCount(service), 1u);

    EXPECT_TRUE(Eventually([&] { return ServingObjectCount(service) == 0; },
                           std::chrono::milliseconds(6000)));
    EXPECT_EQ(OkClientCount(service), 0u);
}

// The grace covers only clients that have not reached the new leader: one
// that remounted is back on the normal TTL.
TEST_F(MasterServiceSimpleHATest, RemountEndsTheRestoredClientGrace) {
    MasterService service(
        MakeShortTtlConfig(/*restored_client_grace_ms=*/30000));
    const auto mounted = Mount(service, "remount-segment");
    Put(service, mounted, "remount-key");
    service.StopSimpleHALeader();
    ASSERT_TRUE(service.StartSimpleHALeader("remount-incarnation"));
    ASSERT_TRUE(service.ReMountSegment({mounted.segment}, mounted.client_id)
                    .has_value());

    EXPECT_TRUE(Eventually([&] { return ServingObjectCount(service) == 0; },
                           std::chrono::milliseconds(5000)));
}

// A Simple HA node that does not serve expires no client: a leader that lost
// its lease, or resumed after hanging, is about to move its serving state
// into the local checkpoint, which must keep the clients' records.
TEST_F(MasterServiceSimpleHATest, NonServingNodeExpiresNoClient) {
    MasterService service(MakeShortTtlConfig(/*restored_client_grace_ms=*/0));
    const auto mounted = Mount(service, "gated-segment");
    Put(service, mounted, "gated-key");
    service.SetSimpleHAServeGate([] { return false; });

    std::this_thread::sleep_for(std::chrono::milliseconds(2500));
    EXPECT_EQ(ServingObjectCount(service), 1u);

    service.SetSimpleHAServeGate([] { return true; });
    EXPECT_TRUE(Eventually([&] { return ServingObjectCount(service) == 0; },
                           std::chrono::milliseconds(4000)));
}

// A standby forgets the TTLs of its last term's clients: a promotion restarts
// the TTL of every client it restores, and a client it does not restore must
// not expire right after the promotion, which would sweep every object.
TEST_F(MasterServiceSimpleHATest, StandbyForgetsTheClientTtlsOfItsLastTerm) {
    const UUID gone_client = generate_uuid();
    ClientExpiryCounter expiries(gone_client);
    MasterService service(MakeShortTtlConfig(/*restored_client_grace_ms=*/0));
    Segment segment;
    segment.id = generate_uuid();
    segment.name = "gone-segment";
    segment.base = kSegmentBase;
    segment.size = kSegmentSize;
    segment.te_endpoint = "gone-segment-endpoint";
    ASSERT_TRUE(service.MountSegment(segment, gone_client).has_value());
    ASSERT_TRUE(service.UnmountSegment(segment.id, gone_client).has_value());
    ASSERT_TRUE(WaitForUnmountCleanup(service));
    service.SetSimpleHAServeGate([] { return false; });
    service.StopSimpleHALeader();

    // The client's TTL passes while this node is a standby.
    std::this_thread::sleep_for(std::chrono::milliseconds(4000));
    service.SetSimpleHAServeGate([] { return true; });
    ASSERT_TRUE(service.StartSimpleHALeader("next-term-incarnation"));
    std::this_thread::sleep_for(std::chrono::milliseconds(2500));
    EXPECT_EQ(expiries.count(), 0);
}

TEST_F(MasterServiceSimpleHATest, PromotionRestoresLocalDiskReplicas) {
    auto config = MakeConfig();
    config.enable_offload = true;
    MasterService service(config);
    const UUID client_id = generate_uuid();
    ASSERT_TRUE(service.MountLocalDiskSegment(client_id, true).has_value());
    Replica replica(client_id, 128, "10.0.0.9:1234", ReplicaStatus::COMPLETE);
    ASSERT_TRUE(
        service
            .AddReplica(client_id, "disk-object", TenantId::Default(), replica)
            .has_value());

    service.StopSimpleHALeader();
    ASSERT_FALSE(LocalDiskUsage(service, client_id).has_value());
    ASSERT_TRUE(service.StartSimpleHALeader("disk-incarnation"));

    EXPECT_EQ(RestoreStats(service).local_disk_segments, 1u);
    auto usage = LocalDiskUsage(service, client_id);
    ASSERT_TRUE(usage.has_value());
    EXPECT_EQ(usage->used_bytes, 128);
    const auto state = LocalDiskState(service);
    ASSERT_TRUE(state.contains(client_id));
    EXPECT_TRUE(state.at(client_id).enable_offloading);

    const auto replicas = ServingReplicas(service, "disk-object");
    ASSERT_EQ(replicas.size(), 1u);
    EXPECT_TRUE(replicas[0].is_local_disk_replica());
    EXPECT_EQ(replicas[0].status, ReplicaStatus::COMPLETE);
}

TEST_F(MasterServiceSimpleHATest, PromotionDiscardsServingResidueOnStandby) {
    MasterService service(MakeConfig());
    const auto kept = Mount(service, "kept-segment");
    Put(service, kept, "kept-key");
    service.StopSimpleHALeader();

    // A mount that passed the serve gate just before the demotion closed it
    // lands on the standby's serving state without a WAL.
    Mount(service, "residue-segment");

    ASSERT_TRUE(service.StartSimpleHALeader("after-residue"));
    EXPECT_EQ(MountedSegmentNames(service),
              std::vector<std::string>{"kept-segment"});
    EXPECT_TRUE(
        service.GetReplicaList("kept-key", TenantId::Default()).has_value());
}

TEST_F(MasterServiceSimpleHATest, RestoreKeepsNewerOfOverlappingBuffers) {
    // An interrupted merge can leave a stale local record whose buffer range
    // was reused by a newer object of the peer (mixed state).
    MasterService leader(MakeConfig());
    const auto mounted = Mount(leader, "overlap-segment");
    Put(leader, mounted, "newer");
    Put(leader, mounted, "other");

    MasterService standby(MakeStandbyConfig());
    auto checkpoint = standby.GetSimpleHALocalCheckpoint();
    ASSERT_EQ(SyncCheckpoint(leader, *checkpoint).status,
              ha::simple_ha::CheckpointSyncStatus::kOk);
    auto stale = checkpoint->FindObject(TenantId::Default(), "newer");
    ASSERT_TRUE(stale.has_value());
    stale->key = "stale";
    stale->put_start_time -= std::chrono::seconds(10);
    checkpoint->UpsertObject(*stale);

    ASSERT_TRUE(standby.StartSimpleHALeader("overlap-incarnation"));
    EXPECT_EQ(RestoreStats(standby).objects, 2u);
    EXPECT_EQ(RestoreStats(standby).dropped_objects, 1u);
    EXPECT_EQ(MemoryAddress(standby, "newer"), MemoryAddress(leader, "newer"));
    EXPECT_EQ(MemoryAddress(standby, "other"), MemoryAddress(leader, "other"));
    EXPECT_FALSE(
        standby.GetReplicaList("stale", TenantId::Default()).has_value());
}

// Design 07: a promotion does not restore NoF segments and replicas, DFS
// replicas or CXL segments. It drops and counts them, and drops an object
// left without a replica.
TEST_F(MasterServiceSimpleHATest, PromotionDropsNoFDfsAndCxlState) {
    auto& metrics = ha::simple_ha::SimpleHAMetrics::instance();
    MasterService standby(MakeStandbyConfig());
    auto checkpoint = standby.GetSimpleHALocalCheckpoint();
    const UUID client_id = generate_uuid();
    auto add_segment = [&](ha::simple_ha::SegmentKind kind,
                           const std::string& name, const std::string& protocol,
                           uintptr_t base) {
        ha::simple_ha::SegmentRecord record;
        record.kind = kind;
        record.id = generate_uuid();
        record.client_id = client_id;
        record.name = name;
        record.base = base;
        record.size = kSegmentSize;
        record.te_endpoint = name + "-endpoint";
        record.protocol = protocol;
        checkpoint->UpsertSegment(record);
        return record;
    };
    const auto memory = add_segment(ha::simple_ha::SegmentKind::kMemory,
                                    "memory-segment", "tcp", kSegmentBase);
    const auto nof =
        add_segment(ha::simple_ha::SegmentKind::kNoF, "nof-segment", "rdma",
                    kSegmentBase + kSegmentSize);
    const auto cxl =
        add_segment(ha::simple_ha::SegmentKind::kMemory, "cxl-segment", "cxl",
                    kSegmentBase + 2 * kSegmentSize);

    constexpr uint64_t kSize = 1024;
    ReplicaID next_id = 1;
    auto buffer_on = [](const ha::simple_ha::SegmentRecord& segment) {
        AllocatedBuffer::Descriptor buffer;
        buffer.size_ = kSize;
        buffer.buffer_address_ = segment.base;
        buffer.protocol_ = segment.protocol;
        buffer.transport_endpoint_ = segment.te_endpoint;
        return buffer;
    };
    auto replica =
        [&](decltype(Replica::Descriptor::descriptor_variant) variant) {
            Replica::Descriptor descriptor;
            descriptor.id = next_id++;
            descriptor.descriptor_variant = std::move(variant);
            descriptor.status = ReplicaStatus::COMPLETE;
            return descriptor;
        };
    auto add_object = [&](const std::string& key,
                          std::vector<Replica::Descriptor> replicas) {
        ha::simple_ha::ObjectRecord record;
        record.tenant_id = TenantId::Default();
        record.key = key;
        record.client_id = client_id;
        record.put_start_time = std::chrono::system_clock::now();
        record.size = kSize;
        record.replicas = std::move(replicas);
        checkpoint->UpsertObject(record);
    };
    DistributedFSDescriptor dfs;
    dfs.file_path = "/dfs/object";
    dfs.object_size = kSize;
    add_object("memory-and-nof", {replica(MemoryDescriptor{buffer_on(memory)}),
                                  replica(NoFDescriptor{buffer_on(nof)})});
    add_object("dfs-only", {replica(dfs)});
    add_object("cxl-only", {replica(MemoryDescriptor{buffer_on(cxl)})});

    const int64_t objects_before =
        metrics.restore_dropped_objects_total.value();
    const int64_t replicas_before =
        metrics.restore_dropped_replicas_total.value();
    const int64_t segments_before =
        metrics.restore_dropped_segments_total.value();
    ASSERT_TRUE(standby.StartSimpleHALeader("drop-incarnation"));
    const auto stats = RestoreStats(standby);
    EXPECT_EQ(stats.objects, 1u);
    EXPECT_EQ(stats.memory_segments, 1u);
    // The NoF and the CXL segment.
    EXPECT_EQ(stats.dropped_segments, 2u);
    // dfs-only and cxl-only.
    EXPECT_EQ(stats.dropped_objects, 2u);
    // The NoF, DFS and CXL replicas.
    EXPECT_EQ(stats.dropped_replicas, 3u);
    EXPECT_EQ(metrics.restore_dropped_objects_total.value() - objects_before,
              2);
    EXPECT_EQ(metrics.restore_dropped_replicas_total.value() - replicas_before,
              3);
    EXPECT_EQ(metrics.restore_dropped_segments_total.value() - segments_before,
              2);

    EXPECT_EQ(MountedSegmentNames(standby),
              std::vector<std::string>{"memory-segment"});
    const auto replicas = ServingReplicas(standby, "memory-and-nof");
    ASSERT_EQ(replicas.size(), 1u);
    EXPECT_TRUE(replicas[0].is_memory_replica());
    EXPECT_FALSE(
        standby.GetReplicaList("dfs-only", TenantId::Default()).has_value());
    EXPECT_FALSE(
        standby.GetReplicaList("cxl-only", TenantId::Default()).has_value());
}

TEST_F(MasterServiceSimpleHATest,
       FailoverServesReplicatedStateAndOldLeaderResyncs) {
    constexpr uint64_t kLeaseTtlMs = 60000;
    MasterService leader(MakeConfig(true, kLeaseTtlMs));
    MasterService standby(MakeStandbyConfig(kLeaseTtlMs));
    const auto mounted = Mount(leader, "failover-segment");
    Put(leader, mounted, "removed-later");
    Put(leader, mounted, "kept");

    // Full checkpoint, then the tail through WAL replay.
    auto standby_checkpoint = standby.GetSimpleHALocalCheckpoint();
    ASSERT_EQ(SyncCheckpoint(leader, *standby_checkpoint).status,
              ha::simple_ha::CheckpointSyncStatus::kOk);
    ASSERT_TRUE(
        leader.Remove("removed-later", TenantId::Default(), true).has_value());
    Put(leader, mounted, "after-checkpoint");
    PullAndApply(leader, *standby_checkpoint);
    EXPECT_TRUE(standby_checkpoint->wal_caught_up());
    EXPECT_EQ(standby_checkpoint->ObjectCount(), 2u);

    // The leader is lost; the standby promotes and serves the replicated
    // records from the same buffers.
    ASSERT_TRUE(standby.StartSimpleHALeader("standby-incarnation"));
    EXPECT_EQ(MemoryAddress(standby, "kept"), MemoryAddress(leader, "kept"));
    EXPECT_EQ(MemoryAddress(standby, "after-checkpoint"),
              MemoryAddress(leader, "after-checkpoint"));
    EXPECT_FALSE(standby.GetReplicaList("removed-later", TenantId::Default())
                     .has_value());

    // The old leader acked one more write before it noticed, then demotes.
    // Its drained checkpoint keeps that record until a complete merge with
    // the new leader removes it (residual cleanup).
    Put(leader, mounted, "old-leader-only");
    leader.StopSimpleHALeader();
    auto old_checkpoint = leader.GetSimpleHALocalCheckpoint();
    EXPECT_TRUE(
        old_checkpoint->FindObject(TenantId::Default(), "old-leader-only"));
    EXPECT_EQ(old_checkpoint->incarnation(), kIncarnation);

    auto resync = SyncCheckpoint(standby, *old_checkpoint);
    ASSERT_EQ(resync.status, ha::simple_ha::CheckpointSyncStatus::kOk)
        << resync.error;
    EXPECT_EQ(old_checkpoint->incarnation(), "standby-incarnation");
    EXPECT_TRUE(old_checkpoint->merge_complete());
    EXPECT_EQ(old_checkpoint->ObjectCount(), 2u);
    EXPECT_TRUE(old_checkpoint->FindObject(TenantId::Default(), "kept"));
    EXPECT_TRUE(
        old_checkpoint->FindObject(TenantId::Default(), "after-checkpoint"));
    EXPECT_FALSE(
        old_checkpoint->FindObject(TenantId::Default(), "old-leader-only"));
    EXPECT_EQ(old_checkpoint->SegmentCount(), 1u);

    // Writes on the new leader reach the old leader through the WAL.
    Put(standby, mounted, "on-new-leader");
    PullAndApply(standby, *old_checkpoint);
    EXPECT_TRUE(
        old_checkpoint->FindObject(TenantId::Default(), "on-new-leader"));
    EXPECT_TRUE(old_checkpoint->wal_caught_up());
}

TEST_F(MasterServiceSimpleHATest, MixedStatePromotionServesCheckpointedState) {
    MasterService leader(MakeConfig());
    MasterService standby(MakeStandbyConfig());
    const auto mounted = Mount(leader, "mixed-segment");
    Put(leader, mounted, "checkpointed");

    auto checkpoint = standby.GetSimpleHALocalCheckpoint();
    ASSERT_EQ(SyncCheckpoint(leader, *checkpoint).status,
              ha::simple_ha::CheckpointSyncStatus::kOk);
    // The scan finished but the standby never caught up with the WAL tail.
    Put(leader, mounted, "unreplicated-tail");
    EXPECT_TRUE(checkpoint->merge_complete());
    EXPECT_FALSE(checkpoint->wal_caught_up());

    ASSERT_TRUE(standby.StartSimpleHALeader("mixed-incarnation"));
    EXPECT_TRUE(standby.GetReplicaList("checkpointed", TenantId::Default())
                    .has_value());
    EXPECT_FALSE(
        standby.GetReplicaList("unreplicated-tail", TenantId::Default())
            .has_value());
}

// A standby (gate closed) must not tell a client to remount against it; it
// answers UNAVAILABLE so the client's ping-failure path reconnects through the
// leader view. Nothing is queued for liveness tracking on a non-serving node.
TEST_F(MasterServiceSimpleHATest, PingOnStandbyIsUnavailableNotRemount) {
    MasterService service(MakeConfig());
    const auto mounted = Mount(service, "ping-standby");
    service.SetSimpleHAServeGate([] { return false; });

    auto ping = service.Ping(mounted.client_id);
    ASSERT_FALSE(ping.has_value());
    EXPECT_EQ(ping.error(), ErrorCode::UNAVAILABLE_IN_CURRENT_STATUS);

    // Serving again, with the client remounted: it gets OK.
    service.SetSimpleHAServeGate([] { return true; });
    ASSERT_TRUE(service.ReMountSegment({mounted.segment}, mounted.client_id)
                    .has_value());
    ping = service.Ping(mounted.client_id);
    ASSERT_TRUE(ping.has_value());
    EXPECT_EQ(ping->client_status, ClientStatus::OK);
}

// A freshly mounted client is NEED_REMOUNT until it remounts once; that answer
// is unchanged by the standby fix above.
TEST_F(MasterServiceSimpleHATest, PingWhileServingStillRequestsRemountOnce) {
    MasterService service(MakeConfig());
    const auto mounted = Mount(service, "ping-serving");
    service.SetSimpleHAServeGate([] { return true; });
    auto ping = service.Ping(mounted.client_id);
    ASSERT_TRUE(ping.has_value());
    EXPECT_EQ(ping->client_status, ClientStatus::NEED_REMOUNT);

    ASSERT_TRUE(service.ReMountSegment({mounted.segment}, mounted.client_id)
                    .has_value());
    ping = service.Ping(mounted.client_id);
    ASSERT_TRUE(ping.has_value());
    EXPECT_EQ(ping->client_status, ClientStatus::OK);

    // Unknown client: the existing NEED_REMOUNT answer is unchanged.
    ping = service.Ping(generate_uuid());
    ASSERT_TRUE(ping.has_value());
    EXPECT_EQ(ping->client_status, ClientStatus::NEED_REMOUNT);
}

// -- Stage 1: serve gate, segment UPDATE, local disk WAL ordering -------------

// Client and admin RPCs that read or change serving state answer the gate on a
// non-serving node, and keep their own behavior while serving. Static master
// configuration is answered on both.
TEST_F(MasterServiceSimpleHATest, ServingStateRpcsAreGatedOnStandby) {
    MasterService service(MakeConfig());
    const TenantId tenant("tenant-a");
    TaskCompleteRequest complete{};
    complete.id = generate_uuid();
    complete.status = TaskStatus::SUCCESS;

    auto check = [&](bool serving) {
        service.SetSimpleHAServeGate([serving] { return serving; });
        const auto expect =
            serving ? &ExpectNotGated<UUID> : &ExpectGated<UUID>;
        expect(service.CreateCopyTask("key", TenantId::Default(), {"seg"}),
               "CreateCopyTask");
        expect(service.CreateMoveTask("key", TenantId::Default(), "a", "b"),
               "CreateMoveTask");
        expect(service.CreateDrainJob(CreateDrainJobRequest{}),
               "CreateDrainJob");
        if (serving) {
            ExpectNotGated(service.QueryTask(generate_uuid()), "QueryTask");
            ExpectNotGated(service.FetchTasks(generate_uuid(), 8),
                           "FetchTasks");
            ExpectNotGated(
                service.MarkTaskToComplete(generate_uuid(), complete),
                "MarkTaskToComplete");
            ExpectNotGated(service.BatchQueryIp({generate_uuid()}),
                           "BatchQueryIp");
            ExpectNotGated(service.GetAllNoFSegments(), "GetAllNoFSegments");
            ExpectNotGated(service.GetNoFSegmentsByName("nof"),
                           "GetNoFSegmentsByName");
            ExpectNotGated(service.QuerySegmentStatus("seg"),
                           "QuerySegmentStatus");
            ExpectNotGated(service.QuerySegmentStatusById(generate_uuid()),
                           "QuerySegmentStatusById");
            ExpectNotGated(service.CancelDrainJob(generate_uuid()),
                           "CancelDrainJob");
            ExpectNotGated(service.UpsertTenantQuotaPolicy(tenant, 1),
                           "UpsertTenantQuotaPolicy");
            ExpectNotGated(service.DeleteTenantQuotaPolicy(tenant),
                           "DeleteTenantQuotaPolicy");
        } else {
            ExpectGated(service.QueryTask(generate_uuid()), "QueryTask");
            ExpectGated(service.FetchTasks(generate_uuid(), 8), "FetchTasks");
            ExpectGated(service.MarkTaskToComplete(generate_uuid(), complete),
                        "MarkTaskToComplete");
            ExpectGated(service.BatchQueryIp({generate_uuid()}),
                        "BatchQueryIp");
            ExpectGated(service.GetAllNoFSegments(), "GetAllNoFSegments");
            ExpectGated(service.GetNoFSegmentsByName("nof"),
                        "GetNoFSegmentsByName");
            ExpectGated(service.QuerySegmentStatus("seg"),
                        "QuerySegmentStatus");
            ExpectGated(service.QuerySegmentStatusById(generate_uuid()),
                        "QuerySegmentStatusById");
            ExpectGated(service.CancelDrainJob(generate_uuid()),
                        "CancelDrainJob");
            ExpectGated(service.UpsertTenantQuotaPolicy(tenant, 1),
                        "UpsertTenantQuotaPolicy");
            ExpectGated(service.DeleteTenantQuotaPolicy(tenant),
                        "DeleteTenantQuotaPolicy");
        }
        EXPECT_TRUE(service.GetFsdir().has_value());
        EXPECT_TRUE(service.GetStorageConfig().has_value());
    };
    check(/*serving=*/false);
    check(/*serving=*/true);
}

// Capacity reports and offloading flag changes of a local disk registration
// are replicated as UPDATE post-images; unchanged reports append nothing.
TEST_F(MasterServiceSimpleHATest, LocalDiskChangesProduceUpdatePostImages) {
    auto config = MakeConfig();
    config.enable_offload = true;
    MasterService service(config);
    const UUID client_id = generate_uuid();
    ASSERT_TRUE(service.MountLocalDiskSegment(client_id, true).has_value());
    ASSERT_TRUE(service.ReportSsdCapacity(client_id, 4096).has_value());
    ASSERT_TRUE(service.ReportSsdCapacity(client_id, 4096).has_value());
    ASSERT_TRUE(service.OffloadObjectHeartbeat(client_id, false).has_value());
    ASSERT_TRUE(service.OffloadObjectHeartbeat(client_id, false).has_value());

    const auto entries = PullAll(service);
    ASSERT_EQ(entries.size(), 3u);
    EXPECT_EQ(entries[0]->op, ha::simple_ha::WalOp::kMountSegment);
    ASSERT_EQ(entries[1]->op, ha::simple_ha::WalOp::kUpdateSegment);
    const auto& capacity =
        std::get<ha::simple_ha::SegmentRecord>(entries[1]->payload);
    EXPECT_EQ(capacity.kind, ha::simple_ha::SegmentKind::kLocalDisk);
    EXPECT_EQ(capacity.client_id, client_id);
    EXPECT_EQ(capacity.size, 4096u);
    EXPECT_TRUE(capacity.enable_offloading);
    ASSERT_EQ(entries[2]->op, ha::simple_ha::WalOp::kUpdateSegment);
    const auto& offloading =
        std::get<ha::simple_ha::SegmentRecord>(entries[2]->payload);
    EXPECT_EQ(offloading.size, 4096u);
    EXPECT_FALSE(offloading.enable_offloading);

    // WAL replay and a full checkpoint describe the registration the same.
    ha::simple_ha::LocalCheckpoint replayed;
    ASSERT_TRUE(
        ha::simple_ha::ApplyWalBatch(replayed, Copies(entries)).success);
    ha::simple_ha::LocalCheckpoint synced;
    ASSERT_EQ(SyncCheckpoint(service, synced).status,
              ha::simple_ha::CheckpointSyncStatus::kOk);
    for (const auto* checkpoint : {&replayed, &synced}) {
        auto record = checkpoint->FindSegment(client_id);
        ASSERT_TRUE(record.has_value());
        EXPECT_EQ(record->size, 4096u);
        EXPECT_FALSE(record->enable_offloading);
    }
}

// A standby that followed the UPDATE entries restores the reported capacity
// and the offloading flag when it promotes.
TEST_F(MasterServiceSimpleHATest, LocalDiskUpdatesSurviveFailover) {
    auto leader_config = MakeConfig();
    leader_config.enable_offload = true;
    MasterService leader(leader_config);
    auto standby_config = MakeStandbyConfig();
    standby_config.enable_offload = true;
    MasterService standby(standby_config);
    const UUID client_id = generate_uuid();
    ASSERT_TRUE(leader.MountLocalDiskSegment(client_id, true).has_value());

    auto checkpoint = standby.GetSimpleHALocalCheckpoint();
    ASSERT_EQ(SyncCheckpoint(leader, *checkpoint).status,
              ha::simple_ha::CheckpointSyncStatus::kOk);
    ASSERT_TRUE(leader.ReportSsdCapacity(client_id, 8192).has_value());
    ASSERT_TRUE(leader.OffloadObjectHeartbeat(client_id, false).has_value());
    PullAndApply(leader, *checkpoint);

    ASSERT_TRUE(standby.StartSimpleHALeader("after-local-disk-updates"));
    auto usage = LocalDiskUsage(standby, client_id);
    ASSERT_TRUE(usage.has_value());
    EXPECT_EQ(usage->total_capacity_bytes, 8192);
    const auto state = LocalDiskState(standby);
    ASSERT_TRUE(state.contains(client_id));
    EXPECT_FALSE(state.at(client_id).enable_offloading);
}

// A remount of a local disk registration that is being unmounted cannot get
// its MOUNT into the WAL before the UNMOUNT; otherwise the standby would
// replay MOUNT, UNMOUNT and drop a registration the leader still has. The
// eviction thread sweeps the owner's replicas and then appends the UNMOUNT;
// until then a mount of the same client is refused, and one that arrives
// while the UNMOUNT is being appended waits for it.
TEST_F(MasterServiceSimpleHATest, LocalDiskRemountCannotOvertakeUnmount) {
    auto config = MakeConfig();
    config.enable_offload = true;
    MasterService service(config);
    const UUID client_id = generate_uuid();
    ASSERT_TRUE(service.MountLocalDiskSegment(client_id, true).has_value());

    std::future<tl::expected<void, ErrorCode>> remount;
    bool remount_finished_before_unmount = false;
    SetLocalDiskUnmountObserver(service, [&] {
        remount = std::async(std::launch::async, [&] {
            return service.MountLocalDiskSegment(client_id, true);
        });
        remount_finished_before_unmount =
            remount.wait_for(std::chrono::milliseconds(200)) ==
            std::future_status::ready;
    });
    ASSERT_TRUE(service.UnmountLocalDiskSegment(client_id).has_value());
    // Being swept: refused, the client tries again.
    const auto early = service.MountLocalDiskSegment(client_id, true);
    ASSERT_FALSE(early.has_value());
    EXPECT_EQ(early.error(), ErrorCode::UNAVAILABLE_IN_CURRENT_STATUS);
    ASSERT_TRUE(WaitForUnmountCleanup(service));
    SetLocalDiskUnmountObserver(service, nullptr);
    ASSERT_TRUE(remount.valid());
    ASSERT_TRUE(remount.get().has_value());
    EXPECT_FALSE(remount_finished_before_unmount);

    const auto entries = PullAll(service);
    ASSERT_EQ(entries.size(), 3u);
    EXPECT_EQ(entries[0]->op, ha::simple_ha::WalOp::kMountSegment);
    EXPECT_EQ(entries[1]->op, ha::simple_ha::WalOp::kUnmountSegment);
    EXPECT_EQ(entries[2]->op, ha::simple_ha::WalOp::kMountSegment);

    ha::simple_ha::LocalCheckpoint replayed;
    ASSERT_TRUE(
        ha::simple_ha::ApplyWalBatch(replayed, Copies(entries)).success);
    EXPECT_TRUE(LocalDiskUsage(service, client_id).has_value());
    EXPECT_TRUE(replayed.FindSegment(client_id).has_value());
}

// -- object entries during a cleanup sweep ------------------------------------

namespace {

// Objects on the swept segment: a cleanup of tens of milliseconds, which a
// concurrent writer is sure to overlap.
constexpr size_t kSweptObjects = 50'000;
constexpr size_t kSweepObjectSize = 1024;
constexpr size_t kLargeSegmentSize = 256ull * 1024 * 1024;

// Counts the log lines that contain `needle` while it lives; keeps the last.
class LogLineCounter : public google::LogSink {
   public:
    explicit LogLineCounter(std::string needle) : needle_(std::move(needle)) {
        google::AddLogSink(this);
    }
    ~LogLineCounter() override { google::RemoveLogSink(this); }

    void send(google::LogSeverity, const char*, const char*, int,
              const struct ::tm*, const char* message,
              size_t message_len) override {
        const std::string_view line(message, message_len);
        if (line.find(needle_) != std::string_view::npos) {
            std::lock_guard<std::mutex> lock(mutex_);
            ++count_;
            last_ = line;
        }
    }

    int count() const {
        std::lock_guard<std::mutex> lock(mutex_);
        return count_;
    }

    std::string last() const {
        std::lock_guard<std::mutex> lock(mutex_);
        return last_;
    }

   private:
    const std::string needle_;
    mutable std::mutex mutex_;
    int count_{0};
    std::string last_;
};

}  // namespace

// A segment cleanup (UnmountSegment, and the client monitor's cleanup of an
// expired client) appends no entry per removed object: the standby derives the
// same removals from the UNMOUNT entry. Writes that other threads make while
// the sweep runs are ordinary mutations and must reach the WAL.
//
// Regression: on release/v0.3.13 SimpleHAObjectSuppression sets the
// process-wide simple_ha_object_entries_suppressed_ for the whole sweep, which
// locks one metadata shard at a time, so the object entries of every other
// thread are dropped meanwhile. In a test deployment a ~100 s client-expiry
// sweep dropped ~2.1M PutStart / PutEnd / eviction entries.
TEST_F(MasterServiceSimpleHATest, WritesDuringAnUnmountCleanupReachTheStandby) {
    MasterService standby_service(MakeStandbyConfig());
    auto& standby = *standby_service.GetSimpleHALocalCheckpoint();
    MasterService leader(MakeSweepConfig());
    const auto live = MountSized(leader, "live", kLargeSegmentSize);
    const auto swept = MountSized(leader, "swept", kLargeSegmentSize);
    for (size_t i = 0; i < kSweptObjects; ++i) {
        ASSERT_TRUE(TryPut(leader, swept, "swept-" + std::to_string(i),
                           kSweepObjectSize));
    }
    ASSERT_EQ(SyncCheckpoint(leader, standby).status,
              ha::simple_ha::CheckpointSyncStatus::kOk);

    const auto key = [](size_t n) { return "written-" + std::to_string(n); };
    const auto writes = RunAlongside(
        [&](size_t n) {
            if (TryPut(leader, live, key(n), kSweepObjectSize)) {
                return true;
            }
            ADD_FAILURE() << "put " << key(n) << " failed";
            return false;
        },
        [&] {
            EXPECT_TRUE(leader.UnmountSegment(swept.segment.id, swept.client_id)
                            .has_value());
            EXPECT_TRUE(WaitForUnmountCleanup(leader));
        });
    ASSERT_FALSE(writes.during.empty())
        << "no write overlapped the cleanup; raise kSweptObjects";

    PullAllAndApply(leader, standby);
    ASSERT_FALSE(HasFatalFailure());
    size_t missing = 0;
    for (const size_t n : writes.during) {
        missing += !standby.FindObject(TenantId::Default(), key(n)).has_value();
    }
    EXPECT_EQ(missing, 0u) << missing << " of " << writes.during.size()
                           << " objects written during the cleanup are not on "
                              "the standby";
    ha::simple_ha::LocalCheckpoint quiescent;
    ASSERT_EQ(SyncCheckpoint(leader, quiescent).status,
              ha::simple_ha::CheckpointSyncStatus::kOk);
    EXPECT_EQ(DescribeDiff(Describe(standby), Describe(quiescent)), "");
}

// The chain behind a promotion that stalled for hours: objects removed (or
// evicted) during the sweep stay on the standby, the leader hands their ranges
// to new objects, each new object waits on the standby for a range that is
// never freed, and the promotion has to settle every such claim.
TEST_F(MasterServiceSimpleHATest,
       RemovalsDuringAnUnmountCleanupLeaveNoStaleRanges) {
    // The segment is filled to the brim below; once promoted, the standby's
    // eviction would take objects this test looks up.
    auto standby_config = MakeStandbyConfig();
    standby_config.eviction_high_watermark_ratio = 1.0;
    standby_config.eviction_ratio = 0.0;
    MasterService standby_service(standby_config);
    auto& standby = *standby_service.GetSimpleHALocalCheckpoint();
    // No eviction: it would remove the objects that fill the segment.
    auto config = MakeSweepConfig();
    config.eviction_high_watermark_ratio = 1.0;
    config.eviction_ratio = 0.0;
    MasterService leader(config);
    // Filled while it is the only segment: the objects put after the cleanup
    // can only take the ranges of the removed ones.
    const auto live = Mount(leader, "live");
    std::vector<std::string> held;
    while (true) {
        std::string key = "held-" + std::to_string(held.size());
        if (!TryPut(leader, live, key, kSweepObjectSize)) {
            break;
        }
        held.push_back(std::move(key));
    }
    ASSERT_GE(held.size(), 1024u);
    const auto swept = MountSized(leader, "swept", kLargeSegmentSize);
    for (size_t i = 0; i < kSweptObjects; ++i) {
        ASSERT_TRUE(TryPut(leader, swept, "swept-" + std::to_string(i),
                           kSweepObjectSize));
    }
    ASSERT_EQ(SyncCheckpoint(leader, standby).status,
              ha::simple_ha::CheckpointSyncStatus::kOk);

    // Paced to spread over the cleanup.
    const auto removals = RunAlongside(
        [&](size_t n) {
            if (n >= held.size()) {
                return false;
            }
            const auto removed =
                leader.Remove(held[n], TenantId::Default(), /*force=*/true);
            if (removed.has_value()) {
                return true;
            }
            ADD_FAILURE() << "remove " << held[n]
                          << " failed: " << toString(removed.error());
            return false;
        },
        [&] {
            EXPECT_TRUE(leader.UnmountSegment(swept.segment.id, swept.client_id)
                            .has_value());
            EXPECT_TRUE(WaitForUnmountCleanup(leader));
        },
        std::chrono::microseconds(20));
    ASSERT_FALSE(removals.during.empty())
        << "no removal overlapped the cleanup; raise kSweptObjects";
    const auto reused = [](size_t n) { return "reused-" + std::to_string(n); };
    for (size_t n = 0; n < removals.calls; ++n) {
        ASSERT_TRUE(TryPut(leader, live, reused(n), kSweepObjectSize));
    }

    PullAllAndApply(leader, standby);
    ASSERT_FALSE(HasFatalFailure());
    size_t stale = 0;
    for (const size_t n : removals.during) {
        stale += standby.FindObject(TenantId::Default(), held[n]).has_value();
    }
    EXPECT_EQ(stale, 0u) << stale << " of " << removals.during.size()
                         << " objects removed during the cleanup are still on "
                            "the standby";
    ha::simple_ha::LocalCheckpoint quiescent;
    ASSERT_EQ(SyncCheckpoint(leader, quiescent).status,
              ha::simple_ha::CheckpointSyncStatus::kOk);
    EXPECT_EQ(DescribeDiff(Describe(standby), Describe(quiescent)), "");

    LogLineCounter settles("promotion settles");
    ASSERT_TRUE(standby_service.StartSimpleHALeader("promoted-incarnation"));
    EXPECT_EQ(settles.count(), 0) << settles.last();
    EXPECT_EQ(RestoreStats(standby_service).dropped_objects, 0u);
    EXPECT_EQ(RestoreStats(standby_service).dropped_replicas, 0u);
    size_t moved = 0;
    for (size_t n = 0; n < removals.calls; ++n) {
        moved += MemoryAddress(standby_service, reused(n)) !=
                 MemoryAddress(leader, reused(n));
    }
    EXPECT_EQ(moved, 0u) << moved << " of " << removals.calls
                         << " new objects are not served at the leader's "
                            "address";
}

// The same through the client monitor's cleanup of an expired client, the
// path of the incident.
TEST_F(MasterServiceSimpleHATest,
       WritesDuringAClientExpiryCleanupReachTheStandby) {
    MasterService standby_service(MakeStandbyConfig());
    auto& standby = *standby_service.GetSimpleHALocalCheckpoint();
    auto config = MakeSweepConfig();
    config.client_live_ttl_sec = 1;
    config.simple_ha_restored_client_grace_ms = 0;
    MasterService leader(config);
    const auto live = MountSized(leader, "live", kLargeSegmentSize);
    const auto swept = MountSized(leader, "swept", kLargeSegmentSize);
    // Both clients ping until the writer runs, then only `live` does.
    std::atomic<bool> swept_pings{true};
    std::atomic<bool> stop_pings{false};
    std::thread pinger([&] {
        while (!stop_pings.load()) {
            leader.Ping(live.client_id);
            if (swept_pings.load()) {
                leader.Ping(swept.client_id);
            }
            std::this_thread::sleep_for(std::chrono::milliseconds(100));
        }
    });
    struct StopPings {
        std::atomic<bool>& stop;
        std::thread& thread;
        ~StopPings() {
            stop.store(true);
            thread.join();
        }
    } stop_pings_on_exit{stop_pings, pinger};

    for (size_t i = 0; i < kSweptObjects; ++i) {
        ASSERT_TRUE(TryPut(leader, swept, "swept-" + std::to_string(i),
                           kSweepObjectSize));
    }
    ASSERT_EQ(SyncCheckpoint(leader, standby).status,
              ha::simple_ha::CheckpointSyncStatus::kOk);

    // Paced while the client's TTL runs out, then at full speed from its
    // expiry until its segment's UNMOUNT entry is appended (logged right
    // after): the cleanup runs in between.
    ClientExpiryCounter expiries(swept.client_id);
    LogLineCounter unmounts(
        "segment_name=swept, action=unmount_expired_mem_segment");
    const auto key = [](size_t n) { return "written-" + std::to_string(n); };
    std::atomic<bool> expired{false};
    const auto writes = RunAlongside(
        [&](size_t n) {
            if (!TryPut(leader, live, key(n), kSweepObjectSize)) {
                ADD_FAILURE() << "put " << key(n) << " failed";
                return false;
            }
            if (!expired.load()) {
                std::this_thread::sleep_for(std::chrono::microseconds(50));
            }
            return true;
        },
        [&] {
            swept_pings.store(false);
            const auto deadline =
                std::chrono::steady_clock::now() + std::chrono::seconds(15);
            const auto wait = [&](const std::function<bool()>& done,
                                  const char* what) {
                while (!done()) {
                    if (std::chrono::steady_clock::now() >= deadline) {
                        ADD_FAILURE() << what;
                        return false;
                    }
                    std::this_thread::sleep_for(std::chrono::milliseconds(1));
                }
                return true;
            };
            if (!wait([&] { return expiries.count() > 0; },
                      "the swept client did not expire")) {
                return;
            }
            expired.store(true);
            wait([&] { return unmounts.count() > 0; },
                 "the swept segment was not unmounted");
        });
    ASSERT_FALSE(writes.during.empty())
        << "no write overlapped the cleanup; raise kSweptObjects";
    PullAllAndApply(leader, standby);
    ASSERT_FALSE(HasFatalFailure());
    EXPECT_FALSE(standby.FindSegment(swept.segment.id));

    size_t missing = 0;
    for (const size_t n : writes.during) {
        missing += !standby.FindObject(TenantId::Default(), key(n)).has_value();
    }
    EXPECT_EQ(missing, 0u) << missing << " of " << writes.during.size()
                           << " objects written during the cleanup are not on "
                              "the standby";
    ha::simple_ha::LocalCheckpoint quiescent;
    ASSERT_EQ(SyncCheckpoint(leader, quiescent).status,
              ha::simple_ha::CheckpointSyncStatus::kOk);
    EXPECT_EQ(DescribeDiff(Describe(standby), Describe(quiescent)), "");
}

// The objects a promotion restores carry no read lease (the WAL and the
// checkpoint do not replicate it), so they all tie at the epoch. The first
// eviction round after the promotion took every one of them: it only skipped
// candidates whose lease was strictly later than the cutoff. Large clusters evicted
// 9.49 M keys, about 90% of memory, in the first round after the 11-04 13:31
// promotion; a normal round evicts about 1 M. The round has to stop once it
// is back under the target.
TEST_F(MasterServiceSimpleHATest, FirstEvictionAfterPromotionKeepsToItsTarget) {
    constexpr size_t kObjectSize = 64 * 1024;
    // No eviction on the leader: the segment is filled to the brim.
    auto leader_config = MakeConfig();
    leader_config.eviction_high_watermark_ratio = 1.0;
    leader_config.eviction_ratio = 0.0;
    MasterService leader(leader_config);
    const auto mounted = Mount(leader, "evicted");
    size_t objects = 0;
    while (TryPut(leader, mounted, "object-" + std::to_string(objects),
                  kObjectSize)) {
        ++objects;
    }
    ASSERT_GE(objects, 200u);

    auto standby_config = MakeStandbyConfig();
    standby_config.eviction_high_watermark_ratio = 0.8;
    standby_config.eviction_ratio = 0.1;
    MasterService standby(standby_config);
    auto checkpoint = standby.GetSimpleHALocalCheckpoint();
    ASSERT_EQ(SyncCheckpoint(leader, *checkpoint).status,
              ha::simple_ha::CheckpointSyncStatus::kOk);
    ASSERT_TRUE(standby.StartSimpleHALeader("evict-incarnation"));
    ASSERT_EQ(standby.GetKeyCount(), objects);
    auto census = standby.CheckMemoryIndexesForTesting();
    ASSERT_TRUE(census.has_value());
    EXPECT_EQ(census->entries, static_cast<long>(objects));
    EXPECT_EQ(census->holders, static_cast<long>(objects));

    // The eviction thread runs once the promotion's lease floor (one default
    // lease, 50 ms here) has passed and memory is over the high watermark.
    const auto used_ratio = [&] { return MemoryUsedRatio(standby); };
    const auto deadline =
        std::chrono::steady_clock::now() + std::chrono::seconds(10);
    while (used_ratio() > 0.8 && std::chrono::steady_clock::now() < deadline) {
        std::this_thread::sleep_for(std::chrono::milliseconds(20));
    }
    // Let a round still in progress finish.
    std::this_thread::sleep_for(std::chrono::milliseconds(500));

    ASSERT_LE(used_ratio(), 0.8) << "the first round never ran";
    // From a full segment the round brings memory to 0.7, 30% of the
    // objects. Before, it took them all.
    EXPECT_GE(used_ratio(), 0.6);
    EXPECT_GE(standby.GetKeyCount(), objects * 6 / 10)
        << "the first round evicted " << objects - standby.GetKeyCount()
        << " of " << objects << " objects";
    // The round walked the index it inherited and left it exact.
    census = standby.CheckMemoryIndexesForTesting();
    ASSERT_TRUE(census.has_value());
    EXPECT_EQ(census->entries, census->holders);
    EXPECT_EQ(census->holders, static_cast<long>(standby.GetKeyCount()));
}

// -- unmount cleanup on the eviction thread ------------------------------

// UnmountSegment returns before the sweep: its UNMOUNT entry, which follows
// the sweep, is appended later by the eviction thread. Before, the call swept
// every object and appended the entry before returning.
TEST_F(MasterServiceSimpleHATest, UnmountSegmentDoesNotSweepInTheCall) {
    MasterService leader(MakeSweepConfig());
    const auto swept = Mount(leader, "sweep-later");
    for (size_t i = 0; i < 1000; ++i) {
        ASSERT_TRUE(TryPut(leader, swept, "sweep-later-" + std::to_string(i),
                           kSweepObjectSize));
    }
    const auto seq_before = WalLastSeq(leader);
    ASSERT_TRUE(
        leader.UnmountSegment(swept.segment.id, swept.client_id).has_value());
    // The eviction thread sweeps 8 shards per 10 ms loop: over a second for
    // the 1024 shards.
    EXPECT_EQ(WalLastSeq(leader), seq_before);

    const auto deadline =
        std::chrono::steady_clock::now() + std::chrono::seconds(30);
    while (WalLastSeq(leader) == seq_before &&
           std::chrono::steady_clock::now() < deadline) {
        std::this_thread::sleep_for(std::chrono::milliseconds(10));
    }
    const auto entries = PullAll(leader);
    ASSERT_FALSE(entries.empty());
    EXPECT_EQ(entries.back()->op, ha::simple_ha::WalOp::kUnmountSegment);
    EXPECT_TRUE(ServingReplicas(leader, "sweep-later-0").empty());
}

// The sweep of an unmount runs on the eviction thread: UnmountSegment and
// UnmountLocalDiskSegment return once the unmount is prepared, and nothing
// that takes the snapshot lock waits for the sweep. Before, they swept every
// object in the RPC handler, 2-3 minutes at 170 M keys.
TEST_F(MasterServiceSimpleHATest, UnmountReturnsBeforeItsSweep) {
    auto config = MakeSweepConfig();
    config.enable_offload = true;
    MasterService leader(config);
    const auto swept = MountSized(leader, "unmount-returns", kLargeSegmentSize);
    const auto live = Mount(leader, "unmount-returns-live");
    for (size_t i = 0; i < 1000; ++i) {
        ASSERT_TRUE(TryPut(leader, swept, "swept-" + std::to_string(i),
                           kSweepObjectSize));
    }
    Put(leader, live, "live-object");
    const UUID disk_client = generate_uuid();
    ASSERT_TRUE(leader.MountLocalDiskSegment(disk_client, true).has_value());
    Replica disk(disk_client, 1024, "10.0.0.9:1234", ReplicaStatus::COMPLETE);
    ASSERT_TRUE(
        leader.AddReplica(disk_client, "live-object", TenantId::Default(), disk)
            .has_value());
    const auto seq_before = WalLastSeq(leader);

    PauseUnmountCleanup(leader, true);
    ASSERT_TRUE(
        leader.UnmountSegment(swept.segment.id, swept.client_id).has_value());
    ASSERT_TRUE(leader.UnmountLocalDiskSegment(disk_client).has_value());
    // Prepared, not committed: no UNMOUNT entry yet, so a checkpoint or a
    // standby still sees both, and replays their UNMOUNT later.
    EXPECT_EQ(WalLastSeq(leader), seq_before);
    // The swept segment's replicas and the departed owner's disk replica are
    // no longer served.
    EXPECT_FALSE(
        leader.GetReplicaList("swept-0", TenantId::Default()).has_value());
    const auto served =
        leader.GetReplicaList("live-object", TenantId::Default());
    ASSERT_TRUE(served.has_value());
    ASSERT_EQ(served->replicas.size(), 1u);
    EXPECT_TRUE(served->replicas[0].is_memory_replica());
    // The snapshot lock is free: a remount of another client is not held.
    std::vector<Segment> segments{live.segment};
    EXPECT_TRUE(leader.ReMountSegment(segments, live.client_id).has_value());

    PauseUnmountCleanup(leader, false);
    ASSERT_TRUE(WaitForUnmountCleanup(leader));
    const auto entries = PullAll(leader);
    size_t unmounts = 0;
    for (const auto& entry : entries) {
        unmounts += entry->op == ha::simple_ha::WalOp::kUnmountSegment;
    }
    EXPECT_EQ(unmounts, 2u);
    EXPECT_FALSE(LocalDiskBeingCleanedUp(leader, disk_client));
    EXPECT_EQ(ServingReplicas(leader, "live-object").size(), 1u);
}

// While an owner's replicas wait for the sweep, they are no replica at all:
// eviction does not drop an object's memory copy because "a disk copy
// stays", which the sweep then removes and loses the key with it.
TEST_F(MasterServiceSimpleHATest,
       EvictionKeepsTheMemoryCopyWhoseDiskCopyIsBeingSwept) {
    auto config = MakeSweepConfig();
    config.enable_offload = true;
    config.offload_on_evict = true;
    config.offload_force_evict = false;
    config.default_kv_lease_ttl = 0;
    MasterService leader(config);
    const auto mounted = Mount(leader, "evict-departed");
    Put(leader, mounted, "both");
    const UUID disk_client = generate_uuid();
    ASSERT_TRUE(leader.MountLocalDiskSegment(disk_client, true).has_value());
    Replica disk(disk_client, 1024, "10.0.0.9:1234", ReplicaStatus::COMPLETE);
    ASSERT_TRUE(
        leader.AddReplica(disk_client, "both", TenantId::Default(), disk)
            .has_value());
    ASSERT_EQ(ServingReplicas(leader, "both").size(), 2u);

    PauseUnmountCleanup(leader, true);
    ASSERT_TRUE(leader.UnmountLocalDiskSegment(disk_client).has_value());
    // The memory copy is the object's last valid one: eviction offloads it
    // instead of dropping it (offload_force_evict is off).
    leader.RunBatchEvictForTesting(1.0, 1.0);
    PauseUnmountCleanup(leader, false);
    ASSERT_TRUE(WaitForUnmountCleanup(leader));
    const auto replicas = ServingReplicas(leader, "both");
    ASSERT_EQ(replicas.size(), 1u);
    EXPECT_TRUE(replicas[0].is_memory_replica());
}

// A standby that syncs a checkpoint while an unmount is swept ends with the
// leader's state once it replays the UNMOUNT, which follows the sweep.
TEST_F(MasterServiceSimpleHATest, CheckpointDuringAnUnmountSweepConverges) {
    auto config = MakeSweepConfig();
    config.enable_offload = true;
    MasterService leader(config);
    const auto swept = Mount(leader, "converge-swept");
    const auto live = Mount(leader, "converge-live");
    for (size_t i = 0; i < 64; ++i) {
        Put(leader, swept, "on-swept-" + std::to_string(i));
        Put(leader, live, "on-live-" + std::to_string(i));
    }
    const UUID disk_client = generate_uuid();
    ASSERT_TRUE(leader.MountLocalDiskSegment(disk_client, true).has_value());
    for (size_t i = 0; i < 64; ++i) {
        Replica disk(disk_client, 1024, "10.0.0.9:1234",
                     ReplicaStatus::COMPLETE);
        ASSERT_TRUE(leader
                        .AddReplica(disk_client, "on-live-" + std::to_string(i),
                                    TenantId::Default(), disk)
                        .has_value());
    }

    PauseUnmountCleanup(leader, true);
    ASSERT_TRUE(
        leader.UnmountSegment(swept.segment.id, swept.client_id).has_value());
    ASSERT_TRUE(leader.UnmountLocalDiskSegment(disk_client).has_value());
    auto standby_config = MakeStandbyConfig();
    standby_config.enable_offload = true;
    MasterService standby_service(standby_config);
    auto& standby = *standby_service.GetSimpleHALocalCheckpoint();
    ASSERT_EQ(SyncCheckpoint(leader, standby).status,
              ha::simple_ha::CheckpointSyncStatus::kOk);
    PauseUnmountCleanup(leader, false);
    ASSERT_TRUE(WaitForUnmountCleanup(leader));
    PullAllAndApply(leader, standby);
    ASSERT_FALSE(HasFatalFailure());

    ha::simple_ha::LocalCheckpoint quiescent;
    ASSERT_EQ(SyncCheckpoint(leader, quiescent).status,
              ha::simple_ha::CheckpointSyncStatus::kOk);
    EXPECT_EQ(DescribeDiff(Describe(standby), Describe(quiescent)), "");
    EXPECT_FALSE(standby.FindSegment(swept.segment.id));
    EXPECT_FALSE(standby.FindSegment(disk_client));
    EXPECT_FALSE(standby.FindObject(TenantId::Default(), "on-swept-0"));
    EXPECT_TRUE(standby.FindObject(TenantId::Default(), "on-live-0"));
}

// A leader whose gate closes for a while (it lost its lease, or hung) keeps
// the unmounts it has not committed and commits them once it serves again:
// dropping them would leave the segment unmounting and the standby without
// its UNMOUNT entry.
TEST_F(MasterServiceSimpleHATest, UnmountCleanupResumesWhenServingAgain) {
    auto config = MakeSweepConfig();
    config.enable_offload = true;
    MasterService leader(config);
    const UUID disk_client = generate_uuid();
    ASSERT_TRUE(leader.MountLocalDiskSegment(disk_client, true).has_value());
    PauseUnmountCleanup(leader, true);
    ASSERT_TRUE(leader.UnmountLocalDiskSegment(disk_client).has_value());
    ASSERT_TRUE(LocalDiskBeingCleanedUp(leader, disk_client));
    const auto seq_before = WalLastSeq(leader);

    leader.SetSimpleHAServeGate([] { return false; });
    PauseUnmountCleanup(leader, false);
    std::this_thread::sleep_for(std::chrono::milliseconds(300));
    EXPECT_TRUE(LocalDiskBeingCleanedUp(leader, disk_client));
    EXPECT_EQ(WalLastSeq(leader), seq_before);

    leader.SetSimpleHAServeGate(nullptr);
    ASSERT_TRUE(WaitForUnmountCleanup(leader));
    EXPECT_FALSE(LocalDiskBeingCleanedUp(leader, disk_client));
    const auto entries = PullAll(leader);
    ASSERT_FALSE(entries.empty());
    EXPECT_EQ(entries.back()->op, ha::simple_ha::WalOp::kUnmountSegment);
    ASSERT_TRUE(leader.MountLocalDiskSegment(disk_client, true).has_value());
}

// A leader that stops leading drops the unmounts it has not committed: their
// UNMOUNT entries would land in no WAL. The move-drain takes a segment left
// unmounting out of the segment manager.
TEST_F(MasterServiceSimpleHATest, UnmountCleanupIsDroppedWhenTheTermEnds) {
    auto config = MakeSweepConfig();
    config.enable_offload = true;
    MasterService leader(config);
    const auto swept = Mount(leader, "term-ends-swept");
    Put(leader, swept, "term-ends-object");
    const UUID disk_client = generate_uuid();
    ASSERT_TRUE(leader.MountLocalDiskSegment(disk_client, true).has_value());
    PauseUnmountCleanup(leader, true);
    ASSERT_TRUE(
        leader.UnmountSegment(swept.segment.id, swept.client_id).has_value());
    ASSERT_TRUE(leader.UnmountLocalDiskSegment(disk_client).has_value());

    leader.StopSimpleHALeader(/*move_drain=*/true);
    PauseUnmountCleanup(leader, false);
    ASSERT_TRUE(WaitForUnmountCleanup(leader));
    EXPECT_FALSE(LocalDiskBeingCleanedUp(leader, disk_client));
    EXPECT_TRUE(
        leader.GetAllSegments().value_or(std::vector<std::string>{}).empty());
    // The drained state does not carry the segment being unmounted.
    EXPECT_FALSE(
        leader.GetSimpleHALocalCheckpoint()->FindSegment(swept.segment.id));
}

// A leader that stops leading while a local disk's cleanup is under way
// drains the disk's registration away (it was deregistered when the cleanup
// began) but not, before the fix, the replicas the cleanup had not reached.
// A promotion from that drained state, with no peer to take over, restored
// them as readable replicas of a client it never expires again. The drain
// drops them, as a checkpoint merge does with the replicas of a disk it does
// not hold.
TEST_F(MasterServiceSimpleHATest, DrainDropsTheReplicasOfADepartedLocalDisk) {
    auto config = MakeSweepConfig();
    config.enable_offload = true;
    MasterService leader(config);
    const auto mounted = Mount(leader, "departed-drain-segment");
    Put(leader, mounted, "memory-and-departed-disk", 1024);
    const UUID departed = generate_uuid();
    const UUID kept = generate_uuid();
    ASSERT_TRUE(leader.MountLocalDiskSegment(departed, true).has_value());
    ASSERT_TRUE(leader.MountLocalDiskSegment(kept, true).has_value());
    const auto add_disk_replica = [&](const UUID& owner, const std::string& key,
                                      uint64_t size) {
        Replica replica(owner, size, "10.0.0.9:1234", ReplicaStatus::COMPLETE);
        ASSERT_TRUE(leader.AddReplica(owner, key, TenantId::Default(), replica)
                        .has_value())
            << key;
    };
    add_disk_replica(departed, "departed-disk-only", 128);
    add_disk_replica(departed, "memory-and-departed-disk", 1024);
    add_disk_replica(kept, "kept-disk-only", 128);
    ASSERT_EQ(DiskObjectCount(leader), 3);

    PauseUnmountCleanup(leader, true);
    ASSERT_TRUE(leader.UnmountLocalDiskSegment(departed).has_value());
    ASSERT_TRUE(LocalDiskBeingCleanedUp(leader, departed));
    leader.StopSimpleHALeader(/*move_drain=*/true);
    PauseUnmountCleanup(leader, false);
    ASSERT_TRUE(WaitForUnmountCleanup(leader));
    ASSERT_FALSE(LocalDiskBeingCleanedUp(leader, departed));

    // No peer: the node promotes from its own drained state.
    ASSERT_TRUE(leader.StartSimpleHALeader("after-departed-drain"));
    EXPECT_EQ(RestoreStats(leader).local_disk_segments, 1u);
    EXPECT_FALSE(
        leader.GetReplicaList("departed-disk-only", TenantId::Default())
            .has_value());
    const auto memory_only =
        ServingReplicas(leader, "memory-and-departed-disk");
    ASSERT_EQ(memory_only.size(), 1u);
    EXPECT_TRUE(memory_only[0].is_memory_replica());
    const auto kept_replicas = ServingReplicas(leader, "kept-disk-only");
    ASSERT_EQ(kept_replicas.size(), 1u);
    ASSERT_TRUE(kept_replicas[0].is_local_disk_replica());
    EXPECT_EQ(kept_replicas[0].get_local_disk_descriptor().client_id, kept);
    EXPECT_EQ(DiskObjectCount(leader), 1);
    auto usage = LocalDiskUsage(leader, kept);
    ASSERT_TRUE(usage.has_value());
    EXPECT_EQ(usage->used_bytes, 128);
}

// -- incident scenarios (2026-11-04/05) ----------------------------------
//
// The situations of the incidents at the scale a unit test affords, up to
// about 1 M keys: a rolling restart of the mc-clients, a client expiry, a
// large SSD eviction, a failover. They check that nothing waits for a whole
// sweep and that no key is lost, not how long a sweep takes in production.

namespace {

constexpr int64_t kScenarioDiskObjectSize = 4096;

// Registers the keys "<prefix><n>", n in [0, count), on `owner`'s local disk
// at `endpoint`, in batches of 10 K, as a rescan of the disk does.
bool RegisterDiskKeys(MasterService& service, const UUID& owner,
                      const std::string& prefix, size_t count,
                      const std::string& endpoint) {
    constexpr size_t kBatch = 10'000;
    for (size_t begin = 0; begin < count; begin += kBatch) {
        std::vector<OffloadTaskItem> tasks;
        std::vector<StorageObjectMetadata> metadatas;
        for (size_t i = begin; i < std::min(count, begin + kBatch); ++i) {
            tasks.push_back(
                OffloadTaskItem{.tenant_id = TenantId::Default().value(),
                                .key = prefix + std::to_string(i),
                                .size = kScenarioDiskObjectSize});
            StorageObjectMetadata metadata;
            metadata.data_size = kScenarioDiskObjectSize;
            metadata.transport_endpoint = endpoint;
            metadatas.push_back(std::move(metadata));
        }
        if (!service.NotifyOffloadSuccess(owner, tasks, metadatas)
                 .has_value()) {
            return false;
        }
    }
    return true;
}

// The owner of the LOCAL_DISK replica in `replicas`, if it is the only one.
std::optional<UUID> OnlyDiskOwner(
    const std::vector<Replica::Descriptor>& replicas) {
    if (replicas.size() != 1 || !replicas[0].is_local_disk_replica()) {
        return std::nullopt;
    }
    return replicas[0].get_local_disk_descriptor().client_id;
}

// Pings a changing set of clients on every service every 100 ms, as live
// clients do, until destroyed.
class ScenarioPinger {
   public:
    explicit ScenarioPinger(std::vector<MasterService*> services)
        : services_(std::move(services)), thread_([this] { Run(); }) {}
    ~ScenarioPinger() {
        running_.store(false);
        thread_.join();
    }
    void Add(const UUID& client) {
        std::lock_guard<std::mutex> lock(mutex_);
        clients_.insert(client);
    }
    void Remove(const UUID& client) {
        std::lock_guard<std::mutex> lock(mutex_);
        clients_.erase(client);
    }

   private:
    void Run() {
        while (running_.load()) {
            std::vector<UUID> clients;
            {
                std::lock_guard<std::mutex> lock(mutex_);
                clients.assign(clients_.begin(), clients_.end());
            }
            for (auto* service : services_) {
                for (const auto& client : clients) {
                    (void)service->Ping(client);
                }
            }
            std::this_thread::sleep_for(std::chrono::milliseconds(100));
        }
    }

    const std::vector<MasterService*> services_;
    std::mutex mutex_;
    std::set<UUID> clients_;
    std::atomic<bool> running_{true};
    std::thread thread_;  // last: it reads the members above
};

// Calls `action` every `interval` on its own thread until destroyed.
class RepeatEvery {
   public:
    RepeatEvery(std::chrono::milliseconds interval,
                std::function<void()> action)
        : interval_(interval), action_(std::move(action)), thread_([this] {
              while (running_.load()) {
                  action_();
                  std::this_thread::sleep_for(interval_);
              }
          }) {}
    ~RepeatEvery() {
        running_.store(false);
        thread_.join();
    }

   private:
    const std::chrono::milliseconds interval_;
    const std::function<void()> action_;
    std::atomic<bool> running_{true};
    std::thread thread_;  // last: it reads the members above
};

int64_t MsSince(std::chrono::steady_clock::time_point start) {
    return std::chrono::duration_cast<std::chrono::milliseconds>(
               std::chrono::steady_clock::now() - start)
        .count();
}

}  // namespace

// A rolling restart of the mc-clients: 4 clients with 20 K keys each on
// their disks. One at a time, a client restarts under a new client_id and
// registers its files again; its old id stops pinging and expires. Every key
// keeps one disk replica, owned by the new id, with the disk usage moved to
// it; the expiry of an old id appends its UNMOUNT entry and nothing per key;
// a standby that follows the WAL ends with the leader's state and, promoted,
// serves the new owners. On 2026-11-05 the expiries of the old ids dropped
// about 145 M of 175 M keys (P0-A).
TEST_F(MasterServiceSimpleHATest, RollingRestartKeepsEveryDiskKey) {
    constexpr size_t kClients = 4;
    constexpr size_t kKeysPerClient = 20'000;
    constexpr size_t kKeys = kClients * kKeysPerClient;
    std::atomic<int> swept_expiries{0};
    auto config = MakeSweepConfig();
    config.enable_offload = true;
    config.client_live_ttl_sec = 1;
    // The old ids' disks unregistered and swept at their expiry, not kept
    // (client-state.md 3.3): the sweep of the incident.
    config.client_delist_s = 0;
    MasterService leader(config);
    ObserveClientExpiries(leader, [&](ExpiryStep step) {
        if (step == ExpiryStep::kSwept) {
            swept_expiries.fetch_add(1);
        }
    });
    auto standby_config = MakeStandbyConfig();
    standby_config.enable_offload = true;
    MasterService standby(standby_config);
    auto& checkpoint = *standby.GetSimpleHALocalCheckpoint();
    ScenarioPinger pinger({&leader});

    std::vector<UUID> ids(kClients);
    std::vector<std::string> prefixes(kClients);
    for (size_t c = 0; c < kClients; ++c) {
        ids[c] = generate_uuid();
        prefixes[c] = "restarted-" + std::to_string(c) + "-";
        ASSERT_TRUE(leader.MountLocalDiskSegment(ids[c], true).has_value());
        pinger.Add(ids[c]);
        ASSERT_TRUE(RegisterDiskKeys(leader, ids[c], prefixes[c],
                                     kKeysPerClient,
                                     "10.0.0." + std::to_string(c) + ":20001"));
    }
    ASSERT_EQ(leader.GetKeyCount(), kKeys);
    ASSERT_EQ(SyncCheckpoint(leader, checkpoint).status,
              ha::simple_ha::CheckpointSyncStatus::kOk);

    for (size_t c = 0; c < kClients; ++c) {
        const UUID old_id = ids[c];
        const UUID new_id = generate_uuid();
        // The new process mounts the disk and registers its files again,
        // behind another port.
        ASSERT_TRUE(leader.MountLocalDiskSegment(new_id, true).has_value());
        pinger.Add(new_id);
        ASSERT_TRUE(RegisterDiskKeys(leader, new_id, prefixes[c],
                                     kKeysPerClient,
                                     "10.0.0." + std::to_string(c) + ":20002"));
        const auto old_usage = LocalDiskUsage(leader, old_id);
        ASSERT_TRUE(old_usage.has_value());
        EXPECT_EQ(old_usage->used_bytes, 0);
        // The old process is gone: its id stops pinging and expires.
        const auto seq_before_expiry = WalLastSeq(leader);
        pinger.Remove(old_id);
        ASSERT_TRUE(Eventually(
            [&] { return swept_expiries.load() == static_cast<int>(c) + 1; },
            std::chrono::seconds(15)));
        EXPECT_FALSE(LocalDiskUsage(leader, old_id).has_value());
        EXPECT_EQ(WalLastSeq(leader) - seq_before_expiry, 1u)
            << "the expiry of client " << c
            << " appended more than its UNMOUNT";
        EXPECT_EQ(leader.GetKeyCount(), kKeys);
        PullAllAndApply(leader, checkpoint);
        ASSERT_FALSE(HasFatalFailure());
        ids[c] = new_id;
    }

    EXPECT_EQ(DiskObjectCount(leader), static_cast<long>(kKeys));
    for (size_t c = 0; c < kClients; ++c) {
        const auto usage = LocalDiskUsage(leader, ids[c]);
        ASSERT_TRUE(usage.has_value());
        EXPECT_EQ(usage->used_bytes, static_cast<int64_t>(kKeysPerClient) *
                                         kScenarioDiskObjectSize);
        for (size_t i = 0; i < kKeysPerClient; i += 397) {
            const auto key = prefixes[c] + std::to_string(i);
            EXPECT_EQ(OnlyDiskOwner(ServingReplicas(leader, key)), ids[c])
                << key;
        }
    }

    // The standby that followed the WAL holds what the leader holds: the same
    // objects, and the local disks of the new ids only. (Its hot store keeps
    // no name for a local disk record, which the leader's records name
    // "local_disk"; a local disk is identified by its owner.)
    ha::simple_ha::LocalCheckpoint quiescent;
    ASSERT_EQ(SyncCheckpoint(leader, quiescent).status,
              ha::simple_ha::CheckpointSyncStatus::kOk);
    const auto objects_of = [](const ha::simple_ha::LocalCheckpoint& state) {
        auto described = Describe(state);
        std::erase_if(described, [](const auto& entry) {
            return entry.first.rfind("segment/", 0) == 0;
        });
        return described;
    };
    EXPECT_EQ(DescribeDiff(objects_of(checkpoint), objects_of(quiescent)), "");
    EXPECT_EQ(checkpoint.SegmentCount(), kClients);
    for (size_t c = 0; c < kClients; ++c) {
        EXPECT_TRUE(checkpoint.FindSegment(ids[c])) << "client " << c;
    }
    // ...and, promoted, serves the keys from their new owners.
    ASSERT_TRUE(standby.StartSimpleHALeader("after-rolling-restart"));
    EXPECT_EQ(standby.GetKeyCount(), kKeys);
    for (size_t c = 0; c < kClients; ++c) {
        const auto usage = LocalDiskUsage(standby, ids[c]);
        ASSERT_TRUE(usage.has_value());
        EXPECT_EQ(usage->used_bytes, static_cast<int64_t>(kKeysPerClient) *
                                         kScenarioDiskObjectSize);
        for (size_t i = 0; i < kKeysPerClient; i += 397) {
            const auto key = prefixes[c] + std::to_string(i);
            EXPECT_EQ(OnlyDiskOwner(ServingReplicas(standby, key)), ids[c])
                << key;
        }
    }
}

// A client expiry at scale: the expired client holds 500 K of 1 M keys. Its
// sweep runs on the eviction thread and blocks nothing: a client that stops
// pinging meanwhile expires on time, and a remount does not wait for the
// sweep. The sweep takes two shards per loop and each shard is held 5 ms
// longer, so that it lasts several seconds on any host (a 32-core host
// sweeps the 500 K keys in 0.8 s, before the next expiry is due). The
// expired client's replicas are not handed out from its expiry on. With
// Simple HA, a standby that follows the WAL drops what the leader dropped.
// On 2026-11-04 the sweep of one expiry, 170 M keys, held the client monitor
// thread for 2-3 minutes: no other client expired meanwhile, and a remount
// waited for the whole sweep.
void MasterServiceSimpleHATest::ClientExpiryAtScale(bool simple_ha) {
    constexpr size_t kExpiringKeys = 500'000;
    constexpr size_t kLaterKeys = 100'000;
    constexpr size_t kLiveKeys = 400'000;
    constexpr size_t kMemoryObjects = 16;
    std::atomic<int> queued_expiries{0};
    // Lengthens each shard of the sweeps until the checks made during the
    // first one are done.
    std::atomic<bool> slow_sweep{true};
    auto config = MakeSweepConfig();
    config.enable_simple_ha = simple_ha;
    config.enable_offload = true;
    config.client_live_ttl_sec = 1;
    // The expired clients' disks swept at their expiry, not kept
    // (client-state.md 3.3).
    config.client_delist_s = 0;
    config.unmount_cleanup_shards_per_round = 2;
    MasterService leader(config);
    ObserveClientExpiries(leader, [&](ExpiryStep step) {
        if (step == ExpiryStep::kQueued) {
            queued_expiries.fetch_add(1);
        }
    });
    ScenarioPinger pinger({&leader});
    leader.SetScanUnitObserverForTesting([&slow_sweep] {
        if (slow_sweep.load()) {
            std::this_thread::sleep_for(std::chrono::milliseconds(5));
        }
    });

    const auto expiring_mounted = Mount(leader, "at-scale-expiring");
    const auto live_mounted = Mount(leader, "at-scale-live");
    const UUID expiring = expiring_mounted.client_id;
    const UUID live = live_mounted.client_id;
    const UUID later = generate_uuid();
    for (const auto& client : {expiring, later, live}) {
        ASSERT_TRUE(leader.MountLocalDiskSegment(client, true).has_value());
        pinger.Add(client);
    }
    for (size_t i = 0; i < kMemoryObjects; ++i) {
        Put(leader, expiring_mounted, "at-scale-memory-" + std::to_string(i));
    }
    ASSERT_TRUE(RegisterDiskKeys(leader, expiring, "at-scale-expiring-",
                                 kExpiringKeys, "10.0.0.1:20001"));
    ASSERT_TRUE(RegisterDiskKeys(leader, later, "at-scale-later-", kLaterKeys,
                                 "10.0.0.2:20001"));
    ASSERT_TRUE(RegisterDiskKeys(leader, live, "at-scale-live-", kLiveKeys,
                                 "10.0.0.3:20001"));
    ASSERT_EQ(leader.GetKeyCount(),
              kExpiringKeys + kLaterKeys + kLiveKeys + kMemoryObjects);
    std::unique_ptr<MasterService> standby;
    if (simple_ha) {
        auto standby_config = MakeStandbyConfig();
        standby_config.enable_offload = true;
        standby = std::make_unique<MasterService>(standby_config);
        ASSERT_EQ(SyncCheckpoint(leader, *standby->GetSimpleHALocalCheckpoint())
                      .status,
                  ha::simple_ha::CheckpointSyncStatus::kOk);
    }

    // The client stops pinging; its expiry leaves the sweep to the eviction
    // thread.
    pinger.Remove(expiring);
    ASSERT_TRUE(Eventually([&] { return queued_expiries.load() == 1; },
                           std::chrono::seconds(10)));
    const auto swept_since = std::chrono::steady_clock::now();
    ASSERT_TRUE(LocalDiskBeingCleanedUp(leader, expiring));
    // None of its replicas is handed out while they wait for the sweep.
    for (size_t i = 0; i < kExpiringKeys; i += 4999) {
        const auto key = "at-scale-expiring-" + std::to_string(i);
        EXPECT_FALSE(leader.GetReplicaList(key, TenantId::Default())) << key;
    }
    for (size_t i = 0; i < kMemoryObjects; ++i) {
        const auto key = "at-scale-memory-" + std::to_string(i);
        EXPECT_FALSE(leader.GetReplicaList(key, TenantId::Default())) << key;
    }

    // Another client stops pinging during the sweep: it expires on time
    // (one client TTL and at most one client monitor loop).
    pinger.Remove(later);
    const auto later_stopped = std::chrono::steady_clock::now();
    ASSERT_TRUE(Eventually([&] { return queued_expiries.load() == 2; },
                           std::chrono::seconds(10)));
    const int64_t later_expired_ms = MsSince(later_stopped);
    EXPECT_LT(later_expired_ms, 3500);
    EXPECT_TRUE(LocalDiskBeingCleanedUp(leader, expiring))
        << "the first sweep was over before the second expiry, "
        << MsSince(swept_since) << " ms after the first";
    // A remount waits for no sweep.
    const auto remount_start = std::chrono::steady_clock::now();
    ASSERT_TRUE(
        leader.ReMountSegment({live_mounted.segment}, live).has_value());
    const int64_t remount_ms = MsSince(remount_start);
    EXPECT_LT(remount_ms, 500);
    slow_sweep.store(false);

    ASSERT_TRUE(WaitForUnmountCleanup(leader));
    LOG(INFO) << (simple_ha ? "Simple HA" : "without HA") << ": sweeps of "
              << kExpiringKeys + kLaterKeys << " of "
              << kExpiringKeys + kLaterKeys + kLiveKeys + kMemoryObjects
              << " keys done " << MsSince(swept_since)
              << " ms after the first expiry; the second expiry took "
              << later_expired_ms << " ms, a remount " << remount_ms << " ms";
    EXPECT_EQ(leader.GetKeyCount(), kLiveKeys);
    EXPECT_EQ(DiskObjectCount(leader), static_cast<long>(kLiveKeys));
    for (size_t i = 0; i < kLiveKeys; i += 4999) {
        const auto key = "at-scale-live-" + std::to_string(i);
        EXPECT_EQ(OnlyDiskOwner(ServingReplicas(leader, key)), live) << key;
    }
    if (!simple_ha) {
        return;
    }
    auto& checkpoint = *standby->GetSimpleHALocalCheckpoint();
    PullAllAndApply(leader, checkpoint);
    ASSERT_FALSE(HasFatalFailure());
    EXPECT_EQ(checkpoint.ObjectCount(), kLiveKeys);
    EXPECT_FALSE(checkpoint.FindSegment(expiring_mounted.segment.id));
    EXPECT_FALSE(checkpoint.FindSegment(expiring));
    EXPECT_FALSE(checkpoint.FindSegment(later));
    EXPECT_TRUE(checkpoint.FindSegment(live));
    EXPECT_FALSE(
        checkpoint.FindObject(TenantId::Default(), "at-scale-expiring-0"));
    EXPECT_FALSE(
        checkpoint.FindObject(TenantId::Default(), "at-scale-later-0"));
    EXPECT_TRUE(checkpoint.FindObject(TenantId::Default(), "at-scale-live-0"));
}

TEST_F(MasterServiceSimpleHATest, ClientExpiryAtScaleBlocksNothing) {
    ClientExpiryAtScale(/*simple_ha=*/true);
}

TEST_F(MasterServiceSimpleHATest, ClientExpiryAtScaleBlocksNothingWithoutHA) {
    ClientExpiryAtScale(/*simple_ha=*/false);
}

// A watermark SSD eviction reports 300 K keys in one BatchEvictDiskReplica
// while memory is over its high watermark. The eviction thread removes the
// keys a slice at a time and evicts memory meanwhile, and answers once the
// keys are removed. A retry of the same keys, by a client whose call timed
// out, finds nothing to remove: it appends no WAL entry and logs one line.
// On 2026-11-05 the handler removed the keys itself on an I/O thread, for
// 10-30 s next to a memory eviction round, and a retry logged 148 330 lines
// in one second under heavy production load.
TEST_F(MasterServiceSimpleHATest, LargeDiskEvictionDrainsBesideMemoryEviction) {
    constexpr size_t kDiskKeys = 300'000;
    constexpr size_t kObjectSize = 64 * 1024;
    auto config = MakeSweepConfig();
    config.enable_offload = true;
    config.eviction_high_watermark_ratio = 0.9;
    config.eviction_ratio = 0.1;
    MasterService leader(config);
    const UUID owner = generate_uuid();
    ASSERT_TRUE(leader.MountLocalDiskSegment(owner, true).has_value());
    ASSERT_TRUE(RegisterDiskKeys(leader, owner, "watermark-evicted-", kDiskKeys,
                                 "10.0.0.7:20001"));
    std::vector<std::string> keys;
    keys.reserve(kDiskKeys);
    for (size_t i = 0; i < kDiskKeys; ++i) {
        keys.push_back("watermark-evicted-" + std::to_string(i));
    }
    const auto mounted = Mount(leader, "watermark-memory");
    auto& metrics = MasterMetricManager::instance();
    const int64_t mem_evicted_before = metrics.get_mem_evicted_key_count();

    using Results = std::vector<tl::expected<void, ErrorCode>>;
    std::promise<Results> answer;
    auto answered = answer.get_future();
    std::atomic<int64_t> mem_evicted_at_answer{0};
    const auto call_start = std::chrono::steady_clock::now();
    leader.BatchEvictDiskReplicaAsync(
        owner, keys, TenantId::Default(), ReplicaType::LOCAL_DISK,
        [&](Results results) {
            mem_evicted_at_answer.store(metrics.get_mem_evicted_key_count());
            answer.set_value(std::move(results));
        });
    // Fill memory to 95% while the keys are being removed.
    const size_t objects = kSegmentSize * 95 / 100 / kObjectSize;
    for (size_t i = 0; i < objects; ++i) {
        ASSERT_TRUE(TryPut(leader, mounted,
                           "watermark-memory-" + std::to_string(i),
                           kObjectSize));
    }
    ASSERT_EQ(answered.wait_for(std::chrono::seconds(60)),
              std::future_status::ready);
    const int64_t answer_ms = MsSince(call_start);
    for (const auto& result : answered.get()) {
        ASSERT_TRUE(result.has_value());
    }
    // Answered once removed.
    EXPECT_EQ(PendingKeyedRequests(leader), 0u);
    for (size_t i = 0; i < kDiskKeys; i += 997) {
        EXPECT_TRUE(ServingReplicas(leader, keys[i]).empty()) << keys[i];
    }
    const auto usage = LocalDiskUsage(leader, owner);
    ASSERT_TRUE(usage.has_value());
    EXPECT_EQ(usage->used_bytes, 0);
    // A memory eviction task ran while the keys were being removed.
    EXPECT_GT(mem_evicted_at_answer.load(), mem_evicted_before);
    ASSERT_TRUE(Eventually([&] { return MemoryUsedRatio(leader) <= 0.9; },
                           std::chrono::seconds(10)));
    LOG(INFO) << "BatchEvictDiskReplica of " << kDiskKeys
              << " keys: answered once removed, " << answer_ms
              << " ms; memory used " << MemoryUsedRatio(leader);

    // The retry: nothing to remove, nothing in the WAL, one line. Memory is
    // at its low watermark (0.8) first, so no eviction appends meanwhile.
    ASSERT_TRUE(Eventually([&] { return MemoryUsedRatio(leader) <= 0.81; },
                           std::chrono::seconds(10)));
    std::this_thread::sleep_for(std::chrono::milliseconds(200));
    LogLineCounter summaries("BatchEvictDiskReplica done");
    const auto seq_before_retry = WalLastSeq(leader);
    for (const auto& result : leader.BatchEvictDiskReplica(
             owner, keys, TenantId::Default(), ReplicaType::LOCAL_DISK)) {
        ASSERT_FALSE(result.has_value());
        EXPECT_EQ(result.error(), ErrorCode::OBJECT_NOT_FOUND);
    }
    EXPECT_EQ(PendingKeyedRequests(leader), 0u);
    EXPECT_EQ(summaries.count(), 1);
    EXPECT_EQ(WalLastSeq(leader), seq_before_retry);
}

// A failover while the leader has work in flight: memory full (its own
// eviction is off), the expiry of a client that stopped pinging waiting for
// its sweep, an SSD eviction queued. The old leader drops that work with its
// term: it appends nothing, keeps no segment unmounting, and answers the
// queued eviction UNAVAILABLE. The new leader's
// first eviction round stops at the low watermark and keeps the objects in
// use since the promotion; the expired client, whose UNMOUNT never reached
// the WAL, is expired again by the new leader. On 2026-11-04 the first round
// after the failover evicted 80-90% of the objects (P0-B).
TEST_F(MasterServiceSimpleHATest, FailoverDropsTheOldTermsWorkInFlight) {
    constexpr size_t kObjectSize = 64 * 1024;
    constexpr size_t kDiskKeys = 10'000;
    auto leader_config = MakeSweepConfig();
    leader_config.enable_offload = true;
    leader_config.client_live_ttl_sec = 1;
    // The expired client's disk swept at its expiry, not kept
    // (client-state.md 3.3), on both.
    leader_config.client_delist_s = 0;
    leader_config.eviction_high_watermark_ratio = 1.0;
    leader_config.eviction_ratio = 0.0;
    MasterService leader(leader_config);
    auto standby_config = MakeStandbyConfig(/*lease_ttl_ms=*/1000);
    standby_config.enable_offload = true;
    standby_config.client_live_ttl_sec = 1;
    standby_config.client_delist_s = 0;
    // Past the first eviction round, so that it sees both segments.
    standby_config.simple_ha_restored_client_grace_ms = 4000;
    standby_config.eviction_high_watermark_ratio = 0.8;
    standby_config.eviction_ratio = 0.1;
    MasterService standby(standby_config);
    auto& checkpoint = *standby.GetSimpleHALocalCheckpoint();
    PauseUnmountCleanup(leader, true);
    ScenarioPinger pinger({&leader, &standby});

    // `kept` writes objects, `disk_owner` holds keys on its disk, `gone`
    // stops pinging. Memory is full.
    const auto kept = Mount(leader, "failover-kept");
    const auto gone = Mount(leader, "failover-gone");
    const UUID disk_owner = generate_uuid();
    pinger.Add(kept.client_id);
    pinger.Add(gone.client_id);
    pinger.Add(disk_owner);
    ASSERT_TRUE(leader.MountLocalDiskSegment(gone.client_id, true).has_value());
    ASSERT_TRUE(leader.MountLocalDiskSegment(disk_owner, true).has_value());
    std::vector<std::string> objects;
    for (const auto* mounted : {&kept, &gone}) {
        while (
            TryPut(leader, *mounted,
                   mounted->segment.name + "-" + std::to_string(objects.size()),
                   kObjectSize)) {
            objects.push_back(mounted->segment.name + "-" +
                              std::to_string(objects.size()));
        }
    }
    ASSERT_GE(MemoryUsedRatio(leader), 0.95);
    ASSERT_TRUE(RegisterDiskKeys(leader, gone.client_id, "failover-gone-disk-",
                                 kDiskKeys, "10.0.0.8:20001"));
    ASSERT_TRUE(RegisterDiskKeys(leader, disk_owner, "failover-evicted-",
                                 kDiskKeys, "10.0.0.9:20001"));
    ASSERT_EQ(SyncCheckpoint(leader, checkpoint).status,
              ha::simple_ha::CheckpointSyncStatus::kOk);

    // In flight on the old leader: the expiry of `gone`, its sweep paused...
    pinger.Remove(gone.client_id);
    ASSERT_TRUE(Eventually(
        [&] { return LocalDiskBeingCleanedUp(leader, gone.client_id); },
        std::chrono::seconds(10)));
    // ...and an SSD eviction, queued.
    PauseKeyedRequests(leader, true);
    std::vector<std::string> evicted;
    for (size_t i = 0; i < kDiskKeys; ++i) {
        evicted.push_back("failover-evicted-" + std::to_string(i));
    }
    std::promise<std::vector<tl::expected<void, ErrorCode>>> eviction;
    auto eviction_answer = eviction.get_future();
    leader.BatchEvictDiskReplicaAsync(
        disk_owner, evicted, TenantId::Default(), ReplicaType::LOCAL_DISK,
        [&eviction](std::vector<tl::expected<void, ErrorCode>> results) {
            eviction.set_value(std::move(results));
        });
    ASSERT_EQ(PendingKeyedRequests(leader), 1u);
    PullAllAndApply(leader, checkpoint);
    ASSERT_FALSE(HasFatalFailure());

    // The old leader loses its lease and steps down. It drops its work: no
    // UNMOUNT, no removal, no segment left unmounting.
    leader.SetSimpleHAServeGate([] { return false; });
    leader.StopSimpleHALeader(/*move_drain=*/true);
    PauseUnmountCleanup(leader, false);
    PauseKeyedRequests(leader, false);
    ASSERT_TRUE(WaitForUnmountCleanup(leader));
    // The queued eviction is answered UNAVAILABLE: its client keeps its
    // files and evicts them again from the new leader.
    ASSERT_EQ(eviction_answer.wait_for(std::chrono::seconds(10)),
              std::future_status::ready);
    for (const auto& result : eviction_answer.get()) {
        ASSERT_FALSE(result.has_value());
        EXPECT_EQ(result.error(), ErrorCode::UNAVAILABLE_IN_CURRENT_STATUS);
    }
    EXPECT_EQ(PendingKeyedRequests(leader), 0u);
    EXPECT_FALSE(LocalDiskBeingCleanedUp(leader, gone.client_id));
    EXPECT_TRUE(
        leader.GetAllSegments().value_or(std::vector<std::string>{}).empty());

    // The standby takes over. A tenth of the objects of `kept` are in use:
    // they are read again and again, which keeps them leased.
    ASSERT_TRUE(standby.StartSimpleHALeader("after-failover"));
    std::vector<std::string> read;
    for (size_t i = 0; i < objects.size(); i += 10) {
        if (objects[i].rfind("failover-kept-", 0) == 0) {
            read.push_back(objects[i]);
        }
    }
    for (const auto& key : read) {
        ASSERT_TRUE(standby.GetReplicaList(key, TenantId::Default())) << key;
    }
    {
        RepeatEvery reader(std::chrono::milliseconds(100), [&] {
            for (const auto& key : read) {
                (void)standby.GetReplicaList(key, TenantId::Default());
            }
        });
        // Its first round, once the promotion's lease floor has passed,
        // stops at the low watermark (0.7) and keeps what is in use.
        ASSERT_TRUE(Eventually([&] { return MemoryUsedRatio(standby) <= 0.8; },
                               std::chrono::seconds(10)));
        std::this_thread::sleep_for(std::chrono::milliseconds(500));
    }
    EXPECT_GE(MemoryUsedRatio(standby), 0.6);
    for (const auto& key : read) {
        EXPECT_FALSE(ServingReplicas(standby, key).empty()) << key;
    }
    // The client that stopped pinging is expired again, past the grace of a
    // restored client, and its replicas go.
    ASSERT_TRUE(Eventually(
        [&] { return !LocalDiskUsage(standby, gone.client_id).has_value(); },
        std::chrono::seconds(15)));
    ASSERT_TRUE(WaitForUnmountCleanup(standby));
    EXPECT_TRUE(ServingReplicas(standby, "failover-gone-disk-0").empty());
    EXPECT_EQ(MountedSegmentNames(standby),
              std::vector<std::string>{"failover-kept"});
    // The queued SSD eviction was refused with the old term: the new leader
    // lists its keys, whose files are still on the disk, until the client
    // evicts them again.
    EXPECT_EQ(OnlyDiskOwner(ServingReplicas(standby, evicted[0])), disk_owner);
}

// A leader that stops leading answers the requests it has not processed
// UNAVAILABLE_IN_CURRENT_STATUS: their WAL entries would land in no WAL. The
// client retries on the new leader. Before (P0-C), a queued disk eviction was
// answered OK at once and lost with the term.
TEST_F(MasterServiceSimpleHATest, KeyedRequestsAreRefusedWhenTheTermEnds) {
    auto config = MakeSweepConfig();
    config.enable_offload = true;
    MasterService leader(config);
    const UUID owner = generate_uuid();
    ASSERT_TRUE(leader.MountLocalDiskSegment(owner, true).has_value());
    ASSERT_TRUE(
        RegisterDiskKeys(leader, owner, "term-kept-", 4, "10.0.0.5:20001"));

    PauseKeyedRequests(leader, true);
    std::promise<tl::expected<void, ErrorCode>> registration;
    auto registered = registration.get_future();
    StorageObjectMetadata metadata;
    metadata.data_size = kScenarioDiskObjectSize;
    metadata.transport_endpoint = "10.0.0.5:20001";
    OffloadTaskItem task{.tenant_id = TenantId::Default().value(),
                         .key = "term-registered",
                         .size = kScenarioDiskObjectSize};
    leader.NotifyOffloadSuccessAsync(
        owner, {task}, {metadata},
        [&registration](tl::expected<void, ErrorCode> result) {
            registration.set_value(std::move(result));
        });
    std::promise<std::vector<tl::expected<void, ErrorCode>>> eviction;
    auto evicted = eviction.get_future();
    leader.BatchEvictDiskReplicaAsync(
        owner, {"term-kept-0", "term-kept-1"}, TenantId::Default(),
        ReplicaType::LOCAL_DISK,
        [&eviction](std::vector<tl::expected<void, ErrorCode>> results) {
            eviction.set_value(std::move(results));
        });
    ASSERT_EQ(PendingKeyedRequests(leader), 2u);

    leader.StopSimpleHALeader(/*move_drain=*/true);
    PauseKeyedRequests(leader, false);
    ASSERT_EQ(registered.wait_for(std::chrono::seconds(10)),
              std::future_status::ready);
    ASSERT_EQ(evicted.wait_for(std::chrono::seconds(10)),
              std::future_status::ready);
    const auto registration_result = registered.get();
    ASSERT_FALSE(registration_result.has_value());
    EXPECT_EQ(registration_result.error(),
              ErrorCode::UNAVAILABLE_IN_CURRENT_STATUS);
    for (const auto& result : evicted.get()) {
        ASSERT_FALSE(result.has_value());
        EXPECT_EQ(result.error(), ErrorCode::UNAVAILABLE_IN_CURRENT_STATUS);
    }
    EXPECT_EQ(PendingKeyedRequests(leader), 0u);
    // The drained state carries neither: the registration did not happen,
    // the evicted keys keep their replicas.
    const auto drained = leader.GetSimpleHALocalCheckpoint();
    EXPECT_FALSE(drained->FindObject(TenantId::Default(), "term-registered"));
    EXPECT_TRUE(drained->FindObject(TenantId::Default(), "term-kept-0"));
    EXPECT_TRUE(drained->FindObject(TenantId::Default(), "term-kept-1"));
}

// -- cross-host replicas (mem2_ssd2) ------------------------------------------

namespace {

constexpr size_t kCrossHostObjectSize = 4096;

// The replicas of an object, comparable across services: kind, ID, status and
// location (memory: transport endpoint; LOCAL_DISK: owner and endpoint).
std::vector<std::string> DescribeReplicas(
    const std::vector<Replica::Descriptor>& replicas) {
    std::vector<std::string> described;
    for (const auto& replica : replicas) {
        std::string line = std::to_string(replica.id) + ":" +
                           std::to_string(static_cast<int>(replica.status));
        if (replica.is_memory_replica()) {
            line = "memory " + line + "@" +
                   replica.get_memory_descriptor()
                       .buffer_descriptor.transport_endpoint_;
        } else if (replica.is_local_disk_replica()) {
            const auto& disk = replica.get_local_disk_descriptor();
            line = "disk " + line + "@" + UuidToString(disk.client_id) + "@" +
                   disk.transport_endpoint;
        } else {
            line = "other " + line;
        }
        described.push_back(std::move(line));
    }
    std::sort(described.begin(), described.end());
    return described;
}

size_t CountReplicas(const std::vector<Replica::Descriptor>& replicas,
                     bool memory) {
    return std::count_if(replicas.begin(), replicas.end(),
                         [memory](const Replica::Descriptor& replica) {
                             return memory ? replica.is_memory_replica()
                                           : replica.is_local_disk_replica();
                         });
}

}  // namespace

// Under mem2_ssd2 an object holds a memory replica on each of two hosts and,
// once both owners have offloaded it, a LOCAL_DISK replica on each host. Both
// the checkpoint and the WAL carry all of them: a standby that took the
// checkpoint, then replayed a memory eviction and new dual-replica puts
// (one of them with a failed second write) from the WAL, ends with the
// leader's replicas, and once promoted serves them with the same disk usage
// on both hosts. Its first put after the promotion gets a second replica on
// the other host again, under an ID none of the replicated replicas has.
TEST_F(MasterServiceSimpleHATest,
       CrossHostReplicasSurviveCheckpointWalAndPromotion) {
    auto leader_config = MakeConfig();
    leader_config.enable_offload = true;
    leader_config.cross_host_replica_mode = CrossHostReplicaMode::MEM2_SSD2;
    MasterService leader(leader_config);

    // One client per host, each with its memory segment and an offloading
    // local disk: a second replica only goes to a host whose owner offloads.
    const auto mount_on_host = [&](const std::string& name,
                                   const std::string& host) {
        Mounted mounted;
        mounted.segment.id = generate_uuid();
        mounted.segment.name = name;
        mounted.segment.base = kSegmentBase;
        mounted.segment.size = kSegmentSize;
        mounted.segment.te_endpoint = host + ":" + name;
        mounted.segment.host_id = host;
        mounted.client_id = generate_uuid();
        EXPECT_TRUE(leader.MountSegment(mounted.segment, mounted.client_id)
                        .has_value());
        EXPECT_TRUE(
            leader.MountLocalDiskSegment(mounted.client_id, true).has_value());
        return mounted;
    };
    const auto a = mount_on_host("xhost-a", "10.40.0.1");
    const auto b = mount_on_host("xhost-b", "10.40.0.2");

    // Starts a one-replica put from `a` into its own segment; the master adds
    // the second replica on b's host. Returns the replica ID on each host.
    const auto start = [&](const std::string& key) {
        ReplicateConfig config;
        config.replica_num = 1;
        config.preferred_segments = {a.segment.name};
        auto started = leader.PutStart(a.client_id, key, TenantId::Default(),
                                       kCrossHostObjectSize, config);
        EXPECT_TRUE(started.has_value()) << key;
        std::pair<ReplicaID, ReplicaID> ids{0, 0};
        for (const auto& replica :
             started.value_or(std::vector<Replica::Descriptor>{})) {
            const auto& endpoint = replica.get_memory_descriptor()
                                       .buffer_descriptor.transport_endpoint_;
            (endpoint == a.segment.te_endpoint ? ids.first : ids.second) =
                replica.id;
        }
        EXPECT_NE(ids.first, 0u) << key;
        EXPECT_NE(ids.second, 0u) << key << ": no cross-host second replica";
        return ids;
    };
    const auto end_with = [&](const std::string& key,
                              std::vector<uint64_t> succeeded,
                              std::vector<uint64_t> failed) {
        ObjectMeta meta{key, std::nullopt};
        meta.replica_outcome =
            ReplicaWriteOutcome{std::move(succeeded), std::move(failed)};
        ASSERT_TRUE(leader
                        .PutEnd(a.client_id, meta, TenantId::Default(),
                                ReplicaType::MEMORY)
                        .has_value())
            << key;
    };
    // `owner` reports the offload of `key` done: its file is on `host`.
    const auto offloaded = [&](const Mounted& owner, const std::string& key) {
        StorageObjectMetadata metadata;
        metadata.data_size = kCrossHostObjectSize;
        metadata.transport_endpoint = owner.segment.host_id + ":17813";
        OffloadTaskItem task{.tenant_id = TenantId::Default().value(),
                             .key = key,
                             .size = kCrossHostObjectSize};
        ASSERT_TRUE(
            leader.NotifyOffloadSuccess(owner.client_id, {task}, {metadata})
                .has_value())
            << key;
    };
    // Both copies written and offloaded: two memory and two disk replicas.
    const auto put_full = [&](const std::string& key) {
        const auto ids = start(key);
        end_with(key, {ids.first, ids.second}, {});
        offloaded(a, key);
        offloaded(b, key);
    };
    // The write to b failed: one memory replica, offloaded on a only.
    const auto put_partial = [&](const std::string& key) {
        const auto ids = start(key);
        end_with(key, {ids.first}, {ids.second});
        offloaded(a, key);
    };

    // Through the checkpoint.
    put_full("evicted");
    put_partial("partial");
    ASSERT_EQ(CountReplicas(ServingReplicas(leader, "evicted"), true), 2u);
    ASSERT_EQ(CountReplicas(ServingReplicas(leader, "evicted"), false), 2u);
    ASSERT_EQ(CountReplicas(ServingReplicas(leader, "partial"), true), 1u);
    ASSERT_EQ(CountReplicas(ServingReplicas(leader, "partial"), false), 1u);

    auto standby_config = MakeStandbyConfig();
    standby_config.enable_offload = true;
    standby_config.cross_host_replica_mode = CrossHostReplicaMode::MEM2_SSD2;
    MasterService standby(standby_config);
    auto checkpoint = standby.GetSimpleHALocalCheckpoint();
    ASSERT_EQ(SyncCheckpoint(leader, *checkpoint).status,
              ha::simple_ha::CheckpointSyncStatus::kOk);

    // Through the WAL: a memory eviction of both objects (both have their
    // disk copies, so every memory replica goes), then new puts.
    std::this_thread::sleep_for(std::chrono::milliseconds(200));
    leader.RunBatchEvictForTesting(1.0, 1.0);
    ASSERT_EQ(CountReplicas(ServingReplicas(leader, "evicted"), true), 0u);
    ASSERT_EQ(CountReplicas(ServingReplicas(leader, "evicted"), false), 2u);
    ASSERT_EQ(CountReplicas(ServingReplicas(leader, "partial"), true), 0u);
    ASSERT_EQ(CountReplicas(ServingReplicas(leader, "partial"), false), 1u);
    put_full("full");
    put_partial("partial-wal");
    ASSERT_EQ(CountReplicas(ServingReplicas(leader, "full"), true), 2u);
    ASSERT_EQ(CountReplicas(ServingReplicas(leader, "full"), false), 2u);
    PullAndApply(leader, *checkpoint);

    const std::vector<std::string> keys{"evicted", "partial", "full",
                                        "partial-wal"};
    std::map<std::string, std::vector<std::string>> on_leader;
    ReplicaID max_replicated_id = 0;
    for (const auto& key : keys) {
        const auto replicas = ServingReplicas(leader, key);
        on_leader[key] = DescribeReplicas(replicas);
        for (const auto& replica : replicas) {
            max_replicated_id = std::max(max_replicated_id, replica.id);
        }
        const auto record = checkpoint->FindObject(TenantId::Default(), key);
        ASSERT_TRUE(record.has_value()) << key;
        EXPECT_EQ(DescribeReplicas(record->replicas), on_leader[key]) << key;
    }
    EXPECT_EQ(checkpoint->ObjectCount(), keys.size());

    ASSERT_TRUE(standby.StartSimpleHALeader("xhost-promoted"));
    EXPECT_EQ(RestoreStats(standby).objects, keys.size());
    EXPECT_EQ(RestoreStats(standby).dropped_objects, 0u);
    EXPECT_EQ(RestoreStats(standby).dropped_replicas, 0u);
    for (const auto& key : keys) {
        EXPECT_EQ(DescribeReplicas(ServingReplicas(standby, key)),
                  on_leader[key])
            << key;
    }
    // Each disk is charged for its own copies: a has all four objects, b the
    // two whose write to b succeeded.
    for (const auto* owner : {&a, &b}) {
        const auto leader_usage = LocalDiskUsage(leader, owner->client_id);
        const auto promoted_usage = LocalDiskUsage(standby, owner->client_id);
        ASSERT_TRUE(leader_usage.has_value());
        ASSERT_TRUE(promoted_usage.has_value());
        EXPECT_EQ(promoted_usage->used_bytes, leader_usage->used_bytes)
            << owner->segment.name;
    }
    EXPECT_EQ(LocalDiskUsage(leader, a.client_id)->used_bytes,
              static_cast<int64_t>(4 * kCrossHostObjectSize));
    EXPECT_EQ(LocalDiskUsage(leader, b.client_id)->used_bytes,
              static_cast<int64_t>(2 * kCrossHostObjectSize));
    EXPECT_EQ(DiskObjectCount(standby), DiskObjectCount(leader));

    // The promoted master places a second replica on the other host again,
    // under fresh IDs.
    ReplicateConfig config;
    config.replica_num = 1;
    config.preferred_segments = {a.segment.name};
    auto fresh =
        standby.PutStart(a.client_id, "after-promotion", TenantId::Default(),
                         kCrossHostObjectSize, config);
    ASSERT_TRUE(fresh.has_value()) << fresh.error();
    ASSERT_EQ(fresh->size(), 2u);
    std::set<std::string> endpoints;
    for (const auto& replica : *fresh) {
        EXPECT_GT(replica.id, max_replicated_id);
        endpoints.insert(replica.get_memory_descriptor()
                             .buffer_descriptor.transport_endpoint_);
    }
    EXPECT_EQ(endpoints, (std::set<std::string>{a.segment.te_endpoint,
                                                b.segment.te_endpoint}));
}

// Under mem1_ssd2 the second memory replica goes once its owner has
// offloaded it. The drop reaches a standby both ways: in the checkpoint for
// an object dropped before it, in the WAL for one dropped after. A drop
// still waiting at the promotion is not carried over: that object keeps both
// memory replicas on the promoted master, which drops the second replica of
// its own puts again.
TEST_F(MasterServiceSimpleHATest, Mem1Ssd2DropsReachTheStandby) {
    auto leader_config = MakeConfig();
    leader_config.enable_offload = true;
    leader_config.cross_host_replica_mode = CrossHostReplicaMode::MEM1_SSD2;
    MasterService leader(leader_config);

    const auto mount_on_host = [&](const std::string& name,
                                   const std::string& host) {
        Mounted mounted;
        mounted.segment.id = generate_uuid();
        mounted.segment.name = name;
        mounted.segment.base = kSegmentBase;
        mounted.segment.size = kSegmentSize;
        mounted.segment.te_endpoint = host + ":" + name;
        mounted.segment.host_id = host;
        mounted.client_id = generate_uuid();
        EXPECT_TRUE(leader.MountSegment(mounted.segment, mounted.client_id)
                        .has_value());
        EXPECT_TRUE(
            leader.MountLocalDiskSegment(mounted.client_id, true).has_value());
        return mounted;
    };
    const auto a = mount_on_host("m1-a", "10.41.0.1");
    const auto b = mount_on_host("m1-b", "10.41.0.2");

    // A one-replica put from `a` into its own segment, both replicas written.
    const auto put_both = [&](MasterService& service, const std::string& key) {
        ReplicateConfig config;
        config.replica_num = 1;
        config.preferred_segments = {a.segment.name};
        auto started = service.PutStart(a.client_id, key, TenantId::Default(),
                                        kCrossHostObjectSize, config);
        ASSERT_TRUE(started.has_value()) << key;
        ASSERT_EQ(started->size(), 2u) << key;
        ObjectMeta meta{key, std::nullopt};
        meta.replica_outcome =
            ReplicaWriteOutcome{{(*started)[0].id, (*started)[1].id}, {}};
        ASSERT_TRUE(service
                        .PutEnd(a.client_id, meta, TenantId::Default(),
                                ReplicaType::MEMORY)
                        .has_value())
            << key;
    };
    const auto offloaded = [&](MasterService& service, const Mounted& owner,
                               const std::string& key) {
        StorageObjectMetadata metadata;
        metadata.data_size = kCrossHostObjectSize;
        metadata.transport_endpoint = owner.segment.host_id + ":17813";
        OffloadTaskItem task{.tenant_id = TenantId::Default().value(),
                             .key = key,
                             .size = kCrossHostObjectSize};
        ASSERT_TRUE(
            service.NotifyOffloadSuccess(owner.client_id, {task}, {metadata})
                .has_value())
            << key;
    };
    // One memory replica, in a's segment, and a disk on each host.
    const auto dropped = [&](MasterService& service, const std::string& key) {
        const auto deadline =
            std::chrono::steady_clock::now() + std::chrono::seconds(3);
        while (std::chrono::steady_clock::now() < deadline) {
            service.RunSecondMemoryDropsForTesting();
            const auto replicas = ServingReplicas(service, key);
            if (CountReplicas(replicas, true) == 1 &&
                CountReplicas(replicas, false) == 2) {
                for (const auto& replica : replicas) {
                    if (replica.is_memory_replica() &&
                        replica.get_memory_descriptor()
                                .buffer_descriptor.transport_endpoint_ !=
                            a.segment.te_endpoint) {
                        return false;
                    }
                }
                return true;
            }
            std::this_thread::sleep_for(std::chrono::milliseconds(2));
        }
        return false;
    };

    // Dropped before the checkpoint.
    put_both(leader, "in-checkpoint");
    offloaded(leader, a, "in-checkpoint");
    offloaded(leader, b, "in-checkpoint");
    ASSERT_TRUE(dropped(leader, "in-checkpoint"));

    auto standby_config = MakeStandbyConfig();
    standby_config.enable_offload = true;
    standby_config.cross_host_replica_mode = CrossHostReplicaMode::MEM1_SSD2;
    MasterService standby(standby_config);
    auto checkpoint = standby.GetSimpleHALocalCheckpoint();
    ASSERT_EQ(SyncCheckpoint(leader, *checkpoint).status,
              ha::simple_ha::CheckpointSyncStatus::kOk);

    // Dropped after it, and one whose second owner has not reported.
    put_both(leader, "in-wal");
    offloaded(leader, a, "in-wal");
    offloaded(leader, b, "in-wal");
    ASSERT_TRUE(dropped(leader, "in-wal"));
    put_both(leader, "waiting");
    offloaded(leader, a, "waiting");
    ASSERT_EQ(CountReplicas(ServingReplicas(leader, "waiting"), true), 2u);
    PullAndApply(leader, *checkpoint);

    const std::vector<std::string> keys{"in-checkpoint", "in-wal", "waiting"};
    std::map<std::string, std::vector<std::string>> on_leader;
    for (const auto& key : keys) {
        on_leader[key] = DescribeReplicas(ServingReplicas(leader, key));
        const auto record = checkpoint->FindObject(TenantId::Default(), key);
        ASSERT_TRUE(record.has_value()) << key;
        EXPECT_EQ(DescribeReplicas(record->replicas), on_leader[key]) << key;
    }

    ASSERT_TRUE(standby.StartSimpleHALeader("m1-promoted"));
    EXPECT_EQ(RestoreStats(standby).dropped_objects, 0u);
    EXPECT_EQ(RestoreStats(standby).dropped_replicas, 0u);
    for (const auto& key : keys) {
        EXPECT_EQ(DescribeReplicas(ServingReplicas(standby, key)),
                  on_leader[key])
            << key;
    }
    EXPECT_EQ(CountReplicas(ServingReplicas(standby, "in-wal"), true), 1u);
    EXPECT_EQ(CountReplicas(ServingReplicas(standby, "in-wal"), false), 2u);

    // The offload in flight at the promotion is not known to the promoted
    // master: its report registers the disk, the memory replica stays.
    offloaded(standby, b, "waiting");
    for (int i = 0; i < 10; ++i) {
        standby.RunSecondMemoryDropsForTesting();
        std::this_thread::sleep_for(std::chrono::milliseconds(5));
    }
    EXPECT_EQ(CountReplicas(ServingReplicas(standby, "waiting"), true), 2u);
    EXPECT_EQ(CountReplicas(ServingReplicas(standby, "waiting"), false), 2u);

    // Its own puts lose their second memory replica again.
    put_both(standby, "after-promotion");
    offloaded(standby, a, "after-promotion");
    offloaded(standby, b, "after-promotion");
    EXPECT_TRUE(dropped(standby, "after-promotion"));
}

// -- mem1_ssd_ecN: the values' locations --------------------------------------

namespace {

// The location of the (one) LOCAL_DISK replica of an object; nullopt without
// one.
std::optional<uint64_t> DiskLocation(
    const std::vector<Replica::Descriptor>& replicas) {
    for (const auto& replica : replicas) {
        if (replica.is_local_disk_replica()) {
            return replica.get_local_disk_descriptor().disk_loc;
        }
    }
    return std::nullopt;
}

}  // namespace

// Under mem1_ssd_ecN a new leader's bucket manager knows the local disks it
// restored (erasure-coding.md 4.3): its resync ends once they all reported,
// not at the first reports as with no disk mounted at the start (a master
// started anew), nor 20 s in.
TEST_F(MasterServiceSimpleHATest,
       EcResyncOfANewLeaderWaitsForTheRestoredDisks) {
    auto config = MakeConfig();
    config.enable_offload = true;
    config.cross_host_replica_mode = CrossHostReplicaMode::MEM1_SSD_EC;
    config.ec_max_stripe_width = 2;
    MasterService service(config);
    ASSERT_TRUE(service.IsEcMode());
    std::vector<std::pair<UUID, std::string>> clients;
    for (int i = 1; i <= 3; ++i) {
        clients.emplace_back(generate_uuid(),
                             "10.0.0." + std::to_string(i) + ":50052");
        ASSERT_TRUE(service.MountLocalDiskSegment(clients.back().first, true)
                        .has_value());
    }
    service.StopSimpleHALeader();
    ASSERT_TRUE(service.StartSimpleHALeader("ec-resync"));
    ASSERT_EQ(RestoreStats(service).local_disk_segments, 3u);
    const auto bm = service.EcBucketManagerForTesting();
    ASSERT_NE(bm, nullptr);
    // A client's probe, then its full report (one page, nothing in it).
    const auto report = [&](const std::pair<UUID, std::string>& client) {
        EcHeartbeatRequest request;
        request.client_id = client.first;
        request.rpc_endpoint = client.second;
        const auto probe = service.EcHeartbeat(request);
        ASSERT_TRUE(probe.has_value());
        request.ec_epoch_seen = probe->ec_epoch;
        request.full = true;
        request.pages = 1;
        ASSERT_TRUE(service.EcHeartbeat(request).has_value());
        bm->Flush();
    };
    report(clients[0]);
    report(clients[1]);
    EXPECT_TRUE(bm->SnapshotForTesting().resyncing);
    report(clients[2]);
    EXPECT_FALSE(bm->SnapshotForTesting().resyncing);
}

// Under mem1_ssd_ecN a LOCAL_DISK replica's location goes with it to the
// standby, in the checkpoint and in the WAL (erasure-coding.md 4.2), and the
// promoted standby has it (15.2 M7): through the serial and the concurrent
// checkpoint merge, a location updated after the checkpoint included, and a
// key reported without one has none.
TEST_F(MasterServiceSimpleHATest, EcLocationsSurviveCheckpointWalAndPromotion) {
    auto leader_config = MakeConfig();
    leader_config.enable_offload = true;
    leader_config.cross_host_replica_mode = CrossHostReplicaMode::MEM1_SSD_EC;
    MasterService leader(leader_config);
    ASSERT_TRUE(leader.IsEcMode());
    const UUID owner = generate_uuid();
    ASSERT_TRUE(leader.MountLocalDiskSegment(owner, true).has_value());
    const auto offload = [&](const std::string& key, int64_t bucket,
                             int64_t offset) {
        StorageObjectMetadata metadata;
        metadata.bucket_id = bucket;
        metadata.offset = offset;
        metadata.data_size = 1024;
        metadata.transport_endpoint = "10.0.0.9:17813";
        OffloadTaskItem task{
            .tenant_id = TenantId::Default().value(), .key = key, .size = 1024};
        ASSERT_TRUE(
            leader.NotifyOffloadSuccess(owner, {task}, {metadata}).has_value())
            << key;
    };

    offload("in-checkpoint", 7, 4096);
    offload("moved", 8, 0);
    offload("no-location", 0, 0);

    const auto make_standby = [&](uint32_t workers) {
        auto config = MakeStandbyConfig();
        config.enable_offload = true;
        config.cross_host_replica_mode = CrossHostReplicaMode::MEM1_SSD_EC;
        config.simple_ha_checkpoint_shard_worker_num = workers;
        auto standby = std::make_unique<MasterService>(config);
        EXPECT_EQ(SyncCheckpoint(leader, *standby->GetSimpleHALocalCheckpoint(),
                                 nullptr, workers,
                                 workers > 1 ? standby.get() : nullptr)
                      .status,
                  ha::simple_ha::CheckpointSyncStatus::kOk);
        return standby;
    };
    auto serial = make_standby(1);
    auto concurrent = make_standby(4);

    offload("in-wal", 9, 1 << 20);
    // Registered again by its owner: the location reported last.
    offload("moved", 10, 8192);

    const std::map<std::string, uint64_t> expected{
        {"in-checkpoint", PackDiskLocation(7, 4096)},
        {"moved", PackDiskLocation(10, 8192)},
        {"no-location", kNoDiskLocation},
        {"in-wal", PackDiskLocation(9, 1 << 20)}};
    for (const auto& [key, disk_loc] : expected) {
        EXPECT_EQ(DiskLocation(ServingReplicas(leader, key)), disk_loc) << key;
    }

    for (auto* standby : {serial.get(), concurrent.get()}) {
        auto checkpoint = standby->GetSimpleHALocalCheckpoint();
        PullAndApply(leader, *checkpoint);
        for (const auto& [key, disk_loc] : expected) {
            const auto record =
                checkpoint->FindObject(TenantId::Default(), key);
            ASSERT_TRUE(record.has_value()) << key;
            EXPECT_EQ(DiskLocation(record->replicas), disk_loc) << key;
        }
    }
    ASSERT_TRUE(serial->StartSimpleHALeader("ec-serial"));
    ASSERT_TRUE(concurrent->StartSimpleHALeader("ec-concurrent"));
    for (auto* promoted : {serial.get(), concurrent.get()}) {
        EXPECT_EQ(RestoreStats(*promoted).dropped_replicas, 0u);
        // The owner, with no memory segment, is restored as expired
        // (client-state.md 3.4): it pings, live, its replicas read.
        ASSERT_TRUE(promoted->Ping(owner).has_value());
        for (const auto& [key, disk_loc] : expected) {
            EXPECT_EQ(DiskLocation(ServingReplicas(*promoted, key)), disk_loc)
                << key;
        }
        std::vector<std::string> keys;
        for (const auto& [key, disk_loc] : expected) keys.push_back(key);
        const auto response =
            promoted->BatchGetReplicaListEc(keys, TenantId::Default());
        ASSERT_EQ(response.locations.size(), keys.size());
        for (size_t i = 0; i < keys.size(); ++i) {
            const uint64_t disk_loc = expected.at(keys[i]);
            if (disk_loc == kNoDiskLocation) {
                EXPECT_TRUE(response.locations[i].empty()) << keys[i];
                continue;
            }
            ASSERT_EQ(response.locations[i].size(), 1u) << keys[i];
            EXPECT_EQ(response.locations[i][0].bucket_id,
                      DiskLocationBucketId(disk_loc))
                << keys[i];
            EXPECT_EQ(response.locations[i][0].offset,
                      DiskLocationOffset(disk_loc))
                << keys[i];
        }
    }
}

// Under mem1_ssd_ecN the keys a rebuild made its parity host P's
// (ReplaceLocalDisk, erasure-coding.md 7.3, 15.8) are P's on a promoted
// standby: the WAL has their post-images. One moved from the degraded
// member's owner X, one P had already (X's goes), one gone at X and written
// on P since (the race: P's copy goes, and the key with it). X's key in no
// stripe stays, unreadable while X is degraded (7.1), there too.
TEST_F(MasterServiceSimpleHATest, EcRebuiltKeysArePsOnThePromotedStandby) {
    auto leader_config = MakeConfig();
    leader_config.enable_offload = true;
    leader_config.cross_host_replica_mode = CrossHostReplicaMode::MEM1_SSD_EC;
    leader_config.ec_max_stripe_width = 2;
    // The clients do not ping: none expires (degraded) under the test.
    leader_config.client_live_ttl_sec = 3600;
    MasterService leader(leader_config);
    ASSERT_TRUE(leader.IsEcMode());

    struct EcClient {
        UUID id;
        std::string endpoint;
        uint64_t epoch = 0;
    };
    // X, Y and P, a host each.
    std::vector<EcClient> clients;
    for (int i = 1; i <= 3; ++i) {
        clients.push_back(
            {generate_uuid(), "10.0.0." + std::to_string(i) + ":50052"});
        ASSERT_TRUE(
            leader.MountLocalDiskSegment(clients.back().id, true).has_value());
    }
    // No tick of its own: the bucket manager does what the test sends. Its
    // resync waits for the disks mounted at its start (4.3).
    leader.RestartEcBucketManagerForTesting(
        [](EcBucketManager::Options& options) {
            options.tick = std::chrono::milliseconds(0);
        });
    const auto bm = leader.EcBucketManagerForTesting();
    ASSERT_NE(bm, nullptr);
    EcClient& x = clients[0];
    EcClient& y = clients[1];
    EcClient& p = clients[2];
    const auto beat = [&](EcClient& client, std::vector<EcEvent> events,
                          std::vector<EcTaskResult> results, bool full) {
        EcHeartbeatRequest request;
        request.client_id = client.id;
        request.rpc_endpoint = client.endpoint;
        request.ec_epoch_seen = client.epoch;
        request.full = full;
        request.pages = full ? 1 : 0;
        request.events = std::move(events);
        request.results = std::move(results);
        auto reply = leader.EcHeartbeat(request);
        EXPECT_TRUE(reply.has_value());
        bm->Flush();
        if (!reply.has_value()) return EcHeartbeatResponse{};
        client.epoch = reply->ec_epoch;
        return *reply;
    };
    const auto sealed = [](uint64_t bucket_id) {
        EcEvent event;
        event.type = kEcEventSealed;
        event.bucket.bucket_id = bucket_id;
        event.bucket.body_len = 1 << 20;
        event.bucket.meta_len = 4096;
        event.bucket.seal_tag = static_cast<uint32_t>(0x5000 + bucket_id);
        event.bucket.seal_time_ms =
            std::chrono::duration_cast<std::chrono::milliseconds>(
                std::chrono::system_clock::now().time_since_epoch())
                .count();
        return event;
    };
    const auto offload = [&](const EcClient& client, const std::string& key,
                             int64_t bucket, int64_t offset) {
        StorageObjectMetadata metadata;
        metadata.bucket_id = bucket;
        metadata.offset = offset;
        metadata.data_size = 1024;
        metadata.transport_endpoint = client.endpoint;
        OffloadTaskItem task{
            .tenant_id = TenantId::Default().value(), .key = key, .size = 1024};
        ASSERT_TRUE(leader.NotifyOffloadSuccess(client.id, {task}, {metadata})
                        .has_value())
            << key;
    };
    // The probes, then the full reports: the resync is over.
    for (auto* client : {&x, &y, &p}) beat(*client, {}, {}, false);
    for (auto* client : {&x, &y, &p}) beat(*client, {}, {}, true);
    ASSERT_FALSE(bm->Resyncing());

    offload(x, "moved", 1, 0);
    offload(x, "both", 1, 1024);
    offload(p, "both", 60, 0);
    offload(x, "race", 1, 2048);
    ASSERT_TRUE(leader
                    .EvictDiskReplica(x.id, "race", TenantId::Default(),
                                      ReplicaType::LOCAL_DISK)
                    .has_value());
    offload(p, "race", 70, 0);
    offload(x, "unprotected", 9, 0);

    // X's and Y's buckets 1: a stripe, its parity on P.
    beat(x, {sealed(1)}, {}, false);
    beat(y, {sealed(1)}, {}, false);
    const auto encode = beat(p, {}, {}, false).tasks;
    ASSERT_EQ(encode.size(), 1u);
    ASSERT_EQ(encode[0].type, kEcTaskEncode);
    const EcStripeId stripe = encode[0].stripe;
    EcTaskResult encoded;
    encoded.task_id = encode[0].task_id;
    encoded.parity.id = stripe;
    encoded.parity.parity_bucket_id = 7;
    encoded.parity.parity_offset = 8192;
    encoded.parity.parity_seal_tag = 0x5007;
    uint64_t meta_off = 4096;
    for (EcMember member : encode[0].members) {
        member.meta_off_in_parity = meta_off;
        meta_off += member.meta_len;
        encoded.parity.xor_len =
            std::max(encoded.parity.xor_len, member.body_len);
        encoded.parity.members.push_back(std::move(member));
    }
    EcEvent parity = sealed(7);
    parity.bucket.parity = true;
    parity.bucket.parity_of = stripe;
    beat(p, {parity}, {encoded}, false);
    ASSERT_TRUE(bm->IsProtected(x.id, 1));

    auto standby_config = MakeStandbyConfig();
    standby_config.enable_offload = true;
    standby_config.cross_host_replica_mode = CrossHostReplicaMode::MEM1_SSD_EC;
    standby_config.client_live_ttl_sec = 3600;
    MasterService standby(standby_config);
    auto checkpoint = standby.GetSimpleHALocalCheckpoint();
    ASSERT_EQ(SyncCheckpoint(leader, *checkpoint).status,
              ha::simple_ha::CheckpointSyncStatus::kOk);

    // X degraded: its key in no stripe stays, unreadable; P rebuilds its
    // bucket 1 into its own bucket 50.
    DegradeEcClient(leader, x.id);
    EXPECT_EQ(ServingReplicas(leader, "unprotected").size(), 1u);
    EXPECT_FALSE(
        leader.ExistKey("unprotected", TenantId::Default()).value_or(true));
    ASSERT_EQ(ServingReplicas(leader, "moved").size(), 1u);
    const auto rebuild = beat(p, {}, {}, false).tasks;
    ASSERT_EQ(rebuild.size(), 1u);
    ASSERT_EQ(rebuild[0].type, kEcTaskRebuild);
    ReplaceLocalDiskRequest request;
    request.client_id = p.id;
    request.tenant_id = TenantId::Default().value();
    request.stripe = stripe;
    request.from_client_id = x.id;
    request.from_bucket_id = 1;
    request.from_seal_tag = 0x5001;
    request.items = {{"moved", 1024, 50, 0},
                     {"both", 1024, 50, 1024},
                     {"race", 1024, 50, 2048}};
    const auto answers = leader.ReplaceLocalDisk(request, TenantId::Default());
    ASSERT_TRUE(answers.has_value());
    EXPECT_EQ(*answers,
              (std::vector<uint8_t>{kReplaceReplaced, kReplaceAlreadyOnCaller,
                                    kReplaceGone}));

    // The one LOCAL_DISK replica of the key: P's, where the rebuild put it.
    const auto expect_on_p =
        [&](const std::vector<Replica::Descriptor>& replicas,
            const std::string& key, uint64_t offset) {
            ASSERT_EQ(replicas.size(), 1u) << key;
            ASSERT_TRUE(replicas[0].is_local_disk_replica()) << key;
            const auto& disk = replicas[0].get_local_disk_descriptor();
            EXPECT_EQ(disk.client_id, p.id) << key;
            EXPECT_EQ(disk.transport_endpoint, p.endpoint) << key;
            EXPECT_EQ(disk.disk_loc, PackDiskLocation(50, offset)) << key;
        };
    expect_on_p(ServingReplicas(leader, "moved"), "moved", 0);
    expect_on_p(ServingReplicas(leader, "both"), "both", 1024);
    EXPECT_TRUE(ServingReplicas(leader, "race").empty());
    const auto x_used = LocalDiskUsage(leader, x.id);
    const auto p_used = LocalDiskUsage(leader, p.id);
    ASSERT_TRUE(x_used.has_value() && p_used.has_value());
    EXPECT_EQ(x_used->used_bytes, 1024);  // "unprotected"
    EXPECT_EQ(p_used->used_bytes, 2 * 1024);

    PullAndApply(leader, *checkpoint);
    for (const auto& [key, offset] :
         std::vector<std::pair<std::string, uint64_t>>{{"moved", 0},
                                                       {"both", 1024}}) {
        const auto record = checkpoint->FindObject(TenantId::Default(), key);
        ASSERT_TRUE(record.has_value()) << key;
        expect_on_p(record->replicas, key, offset);
    }
    EXPECT_FALSE(checkpoint->FindObject(TenantId::Default(), "race"));
    const auto unprotected =
        checkpoint->FindObject(TenantId::Default(), "unprotected");
    ASSERT_TRUE(unprotected.has_value());
    ASSERT_EQ(unprotected->replicas.size(), 1u);
    EXPECT_EQ(unprotected->replicas[0].get_local_disk_descriptor().client_id,
              x.id);

    ASSERT_TRUE(standby.StartSimpleHALeader("ec-replace"));
    EXPECT_EQ(RestoreStats(standby).dropped_replicas, 0u);
    expect_on_p(ServingReplicas(standby, "moved"), "moved", 0);
    expect_on_p(ServingReplicas(standby, "both"), "both", 1024);
    EXPECT_TRUE(ServingReplicas(standby, "race").empty());
    // A failover while X is degraded keeps its key in no stripe.
    EXPECT_EQ(ServingReplicas(standby, "unprotected").size(), 1u);
    const auto restored_p = LocalDiskUsage(standby, p.id);
    ASSERT_TRUE(restored_p.has_value());
    EXPECT_EQ(restored_p->used_bytes, p_used->used_bytes);
    const auto restored_x = LocalDiskUsage(standby, x.id);
    ASSERT_TRUE(restored_x.has_value());
    EXPECT_EQ(restored_x->used_bytes, x_used->used_bytes);
}

// client-state.md 3.2-3.4: nothing is removed when a client expires (its
// local disk kept): the standby has its registrations as the leader does,
// and a promoted standby keeps them. The expired state is not persisted: the
// promotion enters a local disk owner with no memory segment as expired, its
// delisting timed anew, so its replicas are not read, and a put of one of
// its keys replaces its replica (not OBJECT_ALREADY_EXISTS, which a client
// takes for done). Pinging, it is back, its replicas read again; silent
// again, it expires anew, removing nothing.
TEST_F(MasterServiceSimpleHATest, AFailoverKeepsAnExpiredClientsRegistrations) {
    for (const auto mode :
         {CrossHostReplicaMode::OFF, CrossHostReplicaMode::MEM1_SSD2,
          CrossHostReplicaMode::MEM1_SSD_EC}) {
        auto leader_config = MakeConfig();
        leader_config.enable_offload = true;
        leader_config.cross_host_replica_mode = mode;
        leader_config.client_live_ttl_sec = 1;
        MasterService leader(leader_config);
        const UUID x = generate_uuid();
        ASSERT_TRUE(leader.MountLocalDiskSegment(x, true).has_value());
        for (const std::string key : {"kx", "kx2"}) {
            StorageObjectMetadata metadata{};
            metadata.bucket_id = 3;
            metadata.data_size = 1024;
            metadata.transport_endpoint = "10.0.0.9:17813";
            OffloadTaskItem task{.tenant_id = TenantId::Default().value(),
                                 .key = key,
                                 .size = 1024};
            ASSERT_TRUE(
                leader.NotifyOffloadSuccess(x, {task}, {metadata}).has_value());
        }

        auto standby_config = MakeStandbyConfig();
        standby_config.enable_offload = true;
        standby_config.cross_host_replica_mode = mode;
        standby_config.client_live_ttl_sec = 1;
        standby_config.simple_ha_restored_client_grace_ms = 0;
        MasterService standby(standby_config);
        auto checkpoint = standby.GetSimpleHALocalCheckpoint();
        ASSERT_EQ(SyncCheckpoint(leader, *checkpoint).status,
                  ha::simple_ha::CheckpointSyncStatus::kOk);

        const auto wait_expired = [](MasterService& service, const UUID& id) {
            const auto deadline =
                std::chrono::steady_clock::now() + std::chrono::seconds(15);
            while (!service.IsExpiredForTesting(id) &&
                   std::chrono::steady_clock::now() < deadline) {
                std::this_thread::sleep_for(std::chrono::milliseconds(20));
            }
            return service.IsExpiredForTesting(id);
        };
        ASSERT_TRUE(wait_expired(leader, x)) << ToString(mode);
        EXPECT_EQ(ServingReplicas(leader, "kx").size(), 1u) << ToString(mode);
        EXPECT_TRUE(LocalDiskUsage(leader, x).has_value());
        PullAndApply(leader, *checkpoint);
        const auto record = checkpoint->FindObject(TenantId::Default(), "kx");
        ASSERT_TRUE(record.has_value()) << ToString(mode);
        EXPECT_EQ(record->replicas.size(), 1u);

        ASSERT_TRUE(standby.StartSimpleHALeader("client-state"));
        EXPECT_EQ(RestoreStats(standby).dropped_replicas, 0u);
        EXPECT_EQ(RestoreStats(standby).expired_clients, 1u);
        EXPECT_EQ(ServingReplicas(standby, "kx").size(), 1u) << ToString(mode);
        EXPECT_TRUE(LocalDiskUsage(standby, x).has_value());
        // Expired at once: registered, not read.
        EXPECT_TRUE(standby.IsExpiredForTesting(x)) << ToString(mode);
        for (const std::string key : {"kx", "kx2"}) {
            EXPECT_FALSE(
                standby.GetReplicaList(key, TenantId::Default()).has_value())
                << ToString(mode) << " " << key;
            EXPECT_FALSE(
                standby.ExistKey(key, TenantId::Default()).value_or(true))
                << ToString(mode) << " " << key;
        }
        // A put of "kx" replaces X's replica.
        const auto y = Mount(standby, "client-state-y");
        ReplicateConfig config;
        config.replica_num = 1;
        config.preferred_segments = {y.segment.name};
        auto start = standby.PutStart(y.client_id, "kx", TenantId::Default(),
                                      1024, config);
        ASSERT_TRUE(start.has_value())
            << ToString(mode) << " " << start.error();
        for (const auto& replica : ServingReplicas(standby, "kx")) {
            EXPECT_FALSE(replica.is_local_disk_replica()) << ToString(mode);
        }
        ASSERT_TRUE(standby
                        .PutEnd(y.client_id, "kx", TenantId::Default(),
                                ReplicaType::MEMORY)
                        .has_value());
        // X pings: back, "kx2" read from its disk again.
        ASSERT_TRUE(standby.Ping(x).has_value());
        EXPECT_FALSE(standby.IsExpiredForTesting(x)) << ToString(mode);
        const auto kx2 = standby.GetReplicaList("kx2", TenantId::Default());
        ASSERT_TRUE(kx2.has_value()) << ToString(mode);
        ASSERT_EQ(kx2->replicas.size(), 1u);
        EXPECT_TRUE(kx2->replicas[0].is_local_disk_replica());
        // Silent again: expired anew, nothing removed.
        ASSERT_TRUE(wait_expired(standby, x)) << ToString(mode);
        EXPECT_EQ(ServingReplicas(standby, "kx2").size(), 1u) << ToString(mode);
        EXPECT_TRUE(LocalDiskUsage(standby, x).has_value());
    }
}

// client-state.md 3.3: a delisting the master cannot serve now (its Simple HA
// gate closed) leaves the client expired, its disk registered and its
// capacity out of the metric; the next round delists it.
TEST_F(MasterServiceSimpleHATest, ADelistingNotServedIsRetried) {
    auto config = MakeConfig();
    config.enable_offload = true;
    MasterService leader(config);
    const UUID x = generate_uuid();
    ASSERT_TRUE(leader.MountLocalDiskSegment(x, true).has_value());
    ASSERT_TRUE(leader.ReportSsdCapacity(x, 1 << 20).has_value());
    auto& metrics = MasterMetricManager::instance();
    MarkExpired(leader, x);
    const int64_t capacity = metrics.get_total_file_capacity();
    const auto later =
        std::chrono::steady_clock::now() + std::chrono::hours(25);

    leader.SetSimpleHAServeGate([] { return false; });
    CheckExpired(leader, later);
    EXPECT_TRUE(leader.IsExpiredForTesting(x));
    EXPECT_TRUE(LocalDiskUsage(leader, x).has_value());
    EXPECT_EQ(metrics.get_total_file_capacity(), capacity);

    leader.SetSimpleHAServeGate([] { return true; });
    CheckExpired(leader, later);
    EXPECT_FALSE(leader.IsExpiredForTesting(x));
    EXPECT_FALSE(LocalDiskUsage(leader, x).has_value());
    EXPECT_EQ(metrics.get_total_file_capacity(), capacity);
}

// In the other modes the reported locations are not taken: the WAL is as
// before them. Two keys reported at a location and at none have records
// equal but for their replica IDs and keys, with no location in the fields
// that would carry it.
TEST_F(MasterServiceSimpleHATest, WalHasNoLocationsWithoutEc) {
    for (auto mode :
         {CrossHostReplicaMode::OFF, CrossHostReplicaMode::MEM2_SSD2,
          CrossHostReplicaMode::MEM1_SSD2}) {
        auto config = MakeConfig();
        config.enable_offload = true;
        config.cross_host_replica_mode = mode;
        MasterService service(config);
        const UUID owner = generate_uuid();
        ASSERT_TRUE(service.MountLocalDiskSegment(owner, true).has_value());
        for (const auto& [key, bucket] :
             std::vector<std::pair<std::string, int64_t>>{{"reported", 7},
                                                          {"unreported", 0}}) {
            StorageObjectMetadata metadata;
            metadata.bucket_id = bucket;
            metadata.offset = bucket == 0 ? 0 : 4096;
            metadata.data_size = 1024;
            metadata.transport_endpoint = "10.0.0.9:17813";
            OffloadTaskItem task{.tenant_id = TenantId::Default().value(),
                                 .key = key,
                                 .size = 1024};
            ASSERT_TRUE(service.NotifyOffloadSuccess(owner, {task}, {metadata})
                            .has_value());
            // Again, as a rescan does: no change either.
            ASSERT_TRUE(service.NotifyOffloadSuccess(owner, {task}, {metadata})
                            .has_value());
        }
        std::map<std::string, std::vector<std::vector<uint8_t>>> records;
        for (const auto& entry : PullAll(service)) {
            if (entry->op != ha::simple_ha::WalOp::kSetObject) continue;
            ha::simple_ha::WalEntryWire wire;
            ASSERT_EQ(struct_pack::deserialize_to(
                          wire, ha::simple_ha::EncodeWalEntry(*entry)),
                      struct_pack::errc::ok);
            ASSERT_EQ(wire.object.replicas.size(), 1u);
            auto& replica = wire.object.replicas[0];
            EXPECT_EQ(replica.buffer_address, 0u) << ToString(mode);
            EXPECT_EQ(replica.offset, 0u) << ToString(mode);
            const auto& object =
                std::get<ha::simple_ha::ObjectRecord>(entry->payload);
            EXPECT_EQ(DiskLocation(object.replicas), kNoDiskLocation);
            const std::string key = wire.object.key;
            replica.id = 0;
            wire.seq = 1;
            wire.object.key.clear();
            wire.object.put_start_time_ms = 0;
            records[key].push_back(
                struct_pack::serialize<std::vector<uint8_t>>(wire));
        }
        ASSERT_EQ(records["reported"].size(), 2u) << ToString(mode);
        ASSERT_EQ(records["unreported"].size(), 2u) << ToString(mode);
        EXPECT_EQ(records["reported"], records["unreported"]) << ToString(mode);
    }
}

// Incremental unmount cleanup must increment
// simple_ha_leader_sweeps_total once per full kNumShards replica sweep pass,
// sharing a single sweep count across concurrent replica targets and skipping
// holder-promotion-only passes that do not sweep replicas.
TEST_F(MasterServiceSimpleHATest, IncrementalUnmountCleanupCountsLeaderSweeps) {
    auto config = MakeSweepConfig();
    config.enable_offload = true;
    MasterService leader(config);
    const auto live = Mount(leader, "sweep-metrics-live");
    const auto seg1 = Mount(leader, "sweep-metrics-seg1");
    const auto seg2 = Mount(leader, "sweep-metrics-seg2");
    constexpr int64_t kLiveObjects = 24;
    constexpr int64_t kSeg1Objects = 12;
    constexpr int64_t kSeg2Objects = 12;
    for (int64_t i = 0; i < kLiveObjects; ++i) {
        Put(leader, live, "sweep-live-" + std::to_string(i));
    }
    for (int64_t i = 0; i < kSeg1Objects; ++i) {
        Put(leader, seg1, "sweep-seg1-" + std::to_string(i));
    }
    for (int64_t i = 0; i < kSeg2Objects; ++i) {
        Put(leader, seg2, "sweep-seg2-" + std::to_string(i));
    }

    auto& metrics = ha::simple_ha::SimpleHAMetrics::instance();

    // 1. Single incremental memory-segment unmount = 1 full replica sweep.
    const int64_t sweeps_0 = metrics.leader_sweeps_total.value();
    const int64_t objs_0 = metrics.leader_sweep_objects_total.value();
    const int64_t us_0 = metrics.leader_sweep_us_total.value();
    ASSERT_TRUE(
        leader.UnmountSegment(seg1.segment.id, seg1.client_id).has_value());
    ASSERT_TRUE(WaitForUnmountCleanup(leader));
    EXPECT_EQ(metrics.leader_sweeps_total.value() - sweeps_0, 1);
    EXPECT_EQ(metrics.leader_sweep_objects_total.value() - objs_0,
              kLiveObjects + kSeg1Objects + kSeg2Objects);
    EXPECT_GE(metrics.leader_sweep_us_total.value() - us_0, 0);

    // 2. Two concurrent replica targets queued together share ONE 1024-shard
    // pass -> +1 sweep and 1x object count (not 2x).
    const UUID disk_client = generate_uuid();
    ASSERT_TRUE(leader.MountLocalDiskSegment(disk_client, true).has_value());
    const int64_t sweeps_1 = metrics.leader_sweeps_total.value();
    const int64_t objs_1 = metrics.leader_sweep_objects_total.value();
    PauseUnmountCleanup(leader, true);
    ASSERT_TRUE(
        leader.UnmountSegment(seg2.segment.id, seg2.client_id).has_value());
    ASSERT_TRUE(leader.UnmountLocalDiskSegment(disk_client).has_value());
    PauseUnmountCleanup(leader, false);
    ASSERT_TRUE(WaitForUnmountCleanup(leader));
    EXPECT_EQ(metrics.leader_sweeps_total.value() - sweeps_1, 1);
    EXPECT_EQ(metrics.leader_sweep_objects_total.value() - objs_1,
              kLiveObjects + kSeg2Objects);

    // 3. Pure kHolderPromotions pass sweeps no replicas -> no leader sweep
    // metric increments.
    const int64_t sweeps_2 = metrics.leader_sweeps_total.value();
    const int64_t objs_2 = metrics.leader_sweep_objects_total.value();
    const int64_t us_2 = metrics.leader_sweep_us_total.value();
    EnqueueHolderPromotionsCleanup(leader, generate_uuid());
    ASSERT_TRUE(WaitForUnmountCleanup(leader));
    EXPECT_EQ(metrics.leader_sweeps_total.value(), sweeps_2);
    EXPECT_EQ(metrics.leader_sweep_objects_total.value(), objs_2);
    EXPECT_EQ(metrics.leader_sweep_us_total.value(), us_2);
}

// Leader tracks whether a peer standby has caught up on the
// current incarnation's WAL, ignoring BaseStillAvailable probes (max_entries=1,
// wait_ms=0) and handling both idle kCaughtUp and continuous-write tail pulls.
TEST_F(MasterServiceSimpleHATest, PullWalAsyncTracksPeerCaughtUp) {
    MasterService leader(MakeConfig());
    const auto mounted = Mount(leader, "peer-caught-up");
    Put(leader, mounted, "k1");
    Put(leader, mounted, "k2");
    const uint64_t last_after_2 = WalLastSeq(leader);
    ASSERT_GE(last_after_2, 3u);
    EXPECT_FALSE(leader.SimpleHAPeerCaughtUp());

    auto pull_sync = [&](const std::string& session, uint64_t from_seq,
                         uint32_t max_entries, uint32_t wait_ms) {
        std::promise<tl::expected<SimpleHAPullWalResponse, ErrorCode>> done;
        leader.PullWalAsync(
            session, from_seq, max_entries, wait_ms,
            [&](tl::expected<SimpleHAPullWalResponse, ErrorCode> resp) {
                done.set_value(std::move(resp));
            });
        return done.get_future().get();
    };

    // BaseStillAvailable probe (max_entries=1, wait_ms=0) must not mark peer
    // caught up even when it observes kCaughtUp.
    auto probe = pull_sync(kIncarnation, last_after_2 + 1, 1, 0);
    ASSERT_TRUE(probe.has_value());
    EXPECT_EQ(probe->status,
              static_cast<uint8_t>(ha::simple_ha::SimpleHAPullStatus::kCaughtUp));
    EXPECT_FALSE(leader.SimpleHAPeerCaughtUp());

    // Partial pull (capped before last_seq) does not mark caught up.
    auto partial = pull_sync(kIncarnation, 1, 2, 100);
    ASSERT_TRUE(partial.has_value());
    EXPECT_EQ(partial->status,
              static_cast<uint8_t>(ha::simple_ha::SimpleHAPullStatus::kOk));
    EXPECT_LE(partial->next_seq, partial->last_seq);
    EXPECT_FALSE(leader.SimpleHAPeerCaughtUp());

    // First pull reaching the WAL tail under continuous writes records the tail
    // watermark without marking caught up until the peer advances past it.
    auto tail1 = pull_sync(kIncarnation, partial->next_seq, 64, 100);
    ASSERT_TRUE(tail1.has_value());
    EXPECT_EQ(tail1->status,
              static_cast<uint8_t>(ha::simple_ha::SimpleHAPullStatus::kOk));
    EXPECT_GT(tail1->next_seq, tail1->last_seq);
    EXPECT_FALSE(leader.SimpleHAPeerCaughtUp());

    // A new write lands before the next pull (simulating continuous traffic):
    // advancing from_seq past the previous tail and reaching the new tail marks
    // the peer caught up.
    Put(leader, mounted, "k3");
    auto tail2 = pull_sync(kIncarnation, tail1->next_seq, 64, 100);
    ASSERT_TRUE(tail2.has_value());
    EXPECT_EQ(tail2->status,
              static_cast<uint8_t>(ha::simple_ha::SimpleHAPullStatus::kOk));
    EXPECT_GT(tail2->next_seq, tail2->last_seq);
    EXPECT_TRUE(leader.SimpleHAPeerCaughtUp());

    // A new leader incarnation resets peer_caught_up, and a real kCaughtUp pull
    // with wait_ms > 0 and max_entries == 1 is NOT treated as a
    // BaseStillAvailable probe: it marks peer caught up immediately before
    // parking the long-poll waiter.
    leader.StopSimpleHALeader(/*move_drain=*/true);
    EXPECT_FALSE(leader.SimpleHAPeerCaughtUp());
    ASSERT_TRUE(leader.StartSimpleHALeader("test-incarnation-2"));
    EXPECT_FALSE(leader.SimpleHAPeerCaughtUp());
    std::promise<tl::expected<SimpleHAPullWalResponse, ErrorCode>> long_poll;
    leader.PullWalAsync(
        "test-incarnation-2", /*from_seq=*/1, /*max_entries=*/1,
        /*wait_ms=*/5000,
        [&](tl::expected<SimpleHAPullWalResponse, ErrorCode> resp) {
            long_poll.set_value(std::move(resp));
        });
    EXPECT_TRUE(leader.SimpleHAPeerCaughtUp());
    // Stop leader WAL to wake the parked long-poll waiter promptly.
    leader.StopSimpleHALeader(/*move_drain=*/false);
    auto long_poll_resp = long_poll.get_future().get();
    EXPECT_FALSE(long_poll_resp.has_value());
}

}  // namespace mooncake::test
