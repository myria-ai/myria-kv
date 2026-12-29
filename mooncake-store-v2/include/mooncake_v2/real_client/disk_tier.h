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

// The real client's disk tier (real-client.md 6.2): this host's local
// engine registered with today's master as its LOCAL_DISK segment, and the
// work 1.x's FileStorage did on it, with the same RPCs:
//  - MountLocalDiskSegment and ReportSsdCapacity at start, again when the
//    master lost them (SEGMENT_NOT_FOUND), then a rescan;
//  - offload: OffloadObjectHeartbeat hands out objects whose memory
//    replica is in this host's segment; each is written to the local
//    engine (Priority::kP1) straight from the segment and answered with
//    NotifyOffloadSuccess, data_size < 0 if not written;
//  - eviction: the local engine's notices become BatchEvictDiskReplica,
//    and the engine evicts only once the master took them; in groups (a
//    bucket each, OnEvictingGroups) BatchEvictDiskReplicaIfIdle when the
//    master has it, which may keep a bucket read where this disk did not
//    see (a memory hit) more recently than the engine's next bucket to go
//    (1.x master evict_disk_if_idle; off, it only counts them);
//  - rescan: the engine's keys registered again with NotifyOffloadSuccess,
//    in batches, when the master does not have them;
//  - PollRemoveAll: the master asked for the disk to be cleared;
//  - promotion: PromotionObjectHeartbeat hands out objects on this disk to
//    copy back to memory (1.x's promotion_on_hit); each is read from the
//    local engine (Priority::kP2) into the memory replica the master
//    allocates, straight when it is in this host's segment.
//  - erasure coding (erasure-coding.md), only while the master has it on
//    (EcAgent::active): where each value is goes with NotifyOffloadSuccess
//    (bucket_id, offset; R13), and a notice's parity buckets are kept while
//    their stripes' members were read more recently than the engine would
//    keep them (EcStripeIdle, R17), or while the master has their stripes
//    degraded (R3). Parity keys are reserved keys: never the master's.
//
// Coroutines on the control executor; the local engine's I/O on its own
// threads. Local engine keys are "tenant\0key", as 1.x's.
#pragma once

#include <atomic>
#include <chrono>
#include <cstdint>
#include <memory>
#include <string>
#include <string_view>
#include <unordered_set>
#include <utility>
#include <vector>

#include <async_simple/coro/Lazy.h>
#include <ylt/coro_io/io_context_pool.hpp>

#include "mooncake_v2/legacy_master/master_client.h"
#include "mooncake_v2/local_engine/local_engine.h"
#include "mooncake_v2/real_client/client_metrics.h"
#include "mooncake_v2/real_client/data_path.h"
#include "mooncake_v2/real_client/master_session.h"
#include "mooncake_v2/real_client/memory_segment_host.h"
#include "mooncake_v2/real_client/reserved_keys.h"
#include "mooncake_v2/real_client/runtime.h"

namespace mooncake::v2::real_client {

class EcAgent;
class StagingPool;

class DiskTier : public local_engine::EvictionListener {
   public:
    struct Options {
        // Take offload tasks (1.x enable_offloading).
        bool enable_offloading = true;
        // What the master records as the endpoint of this disk's replicas
        // (1.x: host:offload RPC port), where peers will read them (step 4).
        std::string endpoint;
        // The name this host's memory segment is mounted under (1.x
        // local_hostname): promotions ask for their replica there.
        std::string memory_segment_name;
        // Reported as the SSD capacity.
        uint64_t capacity_bytes = 0;
        // As 1.x's FileStorage heartbeat.
        std::chrono::milliseconds heartbeat_interval{10000};
        // A rescan registers this many keys per call, this far apart (1.x).
        size_t rescan_batch_keys = 20000;
        std::chrono::milliseconds rescan_batch_interval{10};
        // A master call that failed on the way (unreachable, failing over)
        // is tried again, this far apart, doubling (1.x: 1 s to 16 s).
        std::chrono::milliseconds retry_min{1000};
        std::chrono::milliseconds retry_max{16000};
        // Batching and concurrency quotas for L2->L1 promotion so background
        // promotion reuses the batched data path without starving P0 reads.
        size_t promote_batch_keys = 16;
        size_t promote_max_inflight_bytes = size_t{32} << 20;
        size_t promote_max_inflight_groups = 2;
        local_engine::Priority promote_priority = local_engine::Priority::kP2;
        // Where offload writes are recorded (1.x mooncake_ssd_write_*);
        // null: not recorded.
        ClientMetrics* metrics = nullptr;
    };

    // `data` writes promoted values to memory replicas in other hosts.
    // `staging` (TE- & LocalEngine-registered) and `workers` are reused by
    // batched promotion when provided.
    DiskTier(Options options, MasterSession* session, MemorySegmentHost* memory,
             local_engine::LocalEngine* engine, ReservedKeys* keys,
             DataPath* data, coro_io::ExecutorWrapper<>* control,
             StagingPool* staging = nullptr, WorkerPool* workers = nullptr);
    ~DiskTier() override;  // Stop()

    // Erasure coding's part of the disk tier; null: none. Before Start; it
    // outlives Stop.
    void SetEc(EcAgent* ec) { ec_ = ec; }
    // Registers the disk (in the background, retrying) and starts the
    // heartbeat. Not on the control executor.
    void Start();
    // Ends the loops, waits for the work in flight. The registration is
    // kept, as 1.x: a restart within the master's TTL finds it and skips
    // the rescan. Not on the control executor; once.
    void Stop();

    // The local engine's notices, on its thread.
    void OnEvicting(std::vector<local_engine::ObjectInfo> items,
                    local_engine::EvictDone done) override;
    void OnEvictingGroups(std::vector<local_engine::ObjectInfo> items,
                          std::vector<uint32_t> group_sizes,
                          std::chrono::milliseconds min_idle,
                          local_engine::EvictGroupsDone done) override;
    // master-router's callback (any thread, while running): a new leader
    // of the home cluster. The connection to another is closed now, its
    // calls in flight failing at once, not waiting on a leader gone silent
    // (a crashed master tearing down: seconds), and not made again while
    // the session is still there.
    void LeaderChanged(const master_router::Route& route);

    static std::string StorageKey(std::string_view tenant,
                                  std::string_view key) {
        std::string s;
        s.reserve(tenant.size() + 1 + key.size());
        s.append(tenant).push_back('\0');
        s.append(key);
        return s;
    }
    // Tenant and key of a storage key; nullopt for a reserved key or one
    // without a tenant.
    static std::optional<std::pair<std::string_view, std::string_view>>
    SplitStorageKey(std::string_view storage_key);

    struct Stats {
        bool registered = false;  // the master has the disk
        uint64_t mounts = 0;
        uint64_t heartbeats = 0;
        uint64_t heartbeat_failures = 0;
        uint64_t offload_tasks = 0;
        uint64_t offloaded = 0;
        uint64_t offloaded_bytes = 0;
        uint64_t offload_failures = 0;  // answered with data_size < 0
        uint64_t eviction_notices = 0;
        uint64_t evicted_keys = 0;
        uint64_t refused_notices = 0;  // answered with an error
        // Evicted while being registered: told to the master after.
        uint64_t late_evictions = 0;
        uint64_t rescans = 0;
        uint64_t rescanned_keys = 0;
        bool rescan_running = false;
        uint64_t remove_alls = 0;
        uint64_t promotions = 0;
        uint64_t promotion_failures = 0;
        uint64_t promotion_batches = 0;
        uint64_t promotion_bytes = 0;
        uint64_t promotion_staging_rejects = 0;
        // Whether the master has BatchPromotion*: -1 unknown, 0 no, 1 yes.
        int batch_promotion_rpc = -1;
        // Of the evicted keys (the master took the notice), as 1.x #30:
        // never read since written; recovered at Open and not read since,
        // their last access unknown (left out of the idle seconds).
        uint64_t evicted_never_read = 0;
        uint64_t evicted_no_access_record = 0;
        // The idle seconds' extremes of the latest notice with a key whose
        // last access is known; -1 before the first.
        int64_t evicted_idle_max_s = -1;
        int64_t evicted_idle_min_s = -1;
        // Whether the master has BatchEvictDiskReplicaIfIdle: -1 not known
        // yet, 0 no (notices go as BatchEvictDiskReplica), 1 yes.
        int evict_if_idle = -1;
        // Notices sent as BatchEvictDiskReplicaIfIdle, and the groups
        // (buckets) and keys the master kept.
        uint64_t if_idle_notices = 0;
        uint64_t if_idle_kept_groups = 0;
        uint64_t if_idle_kept_keys = 0;
    };
    Stats GetStats() const;
    // Seconds from each evicted key's last access (read, or its write) to
    // its eviction, those whose last access is known (1.x
    // mooncake_ssd_evicted_key_idle_seconds).
    const prom::Histogram& evicted_idle_s() const { return evicted_idle_s_; }

   private:
    async_simple::coro::Lazy<void> Run();
    // The master client, connected to the session's master; not to one
    // left (LeaderChanged): its calls fail at once.
    async_simple::coro::Lazy<lm::MasterClient*> Master();
    // Mounts the disk and reports its capacity, retrying while the master
    // cannot be reached. False once stopping.
    async_simple::coro::Lazy<bool> Mount();
    async_simple::coro::Lazy<void> Tick();
    async_simple::coro::Lazy<void> Offload(std::vector<lm::OffloadTaskItem>);
    async_simple::coro::Lazy<void> Promote(std::vector<lm::PromotionTaskItem>);
    async_simple::coro::Lazy<void> PromoteGroup(
        std::vector<lm::PromotionTaskItem> group, bool use_batch);
    async_simple::coro::Lazy<bool> HasBatchPromotion(lm::MasterClient* master);
    async_simple::coro::Lazy<void> Notice(
        std::vector<local_engine::ObjectInfo> items,
        local_engine::EvictDone done);
    // A notice in groups: BatchEvictDiskReplicaIfIdle when the master has
    // it and the notice can go as one call (one tenant, none of its keys
    // being registered); else as Notice, keeping none.
    async_simple::coro::Lazy<void> NoticeGroups(
        std::vector<local_engine::ObjectInfo> items,
        std::vector<uint32_t> group_sizes, std::chrono::milliseconds min_idle,
        local_engine::EvictGroupsDone done);
    // A notice with parity buckets (erasure coding): the other groups go
    // as NoticeGroups, while, EC on and some may be kept (min_idle > 0),
    // the parities' stripes are asked of the master (EcStripeIdle); a
    // parity is kept as its members were read less than `min_idle` ago, or
    // as read now while its stripe is degraded (EcAgent::Degraded, R3:
    // whatever the master answered but -1, not a stripe), else evicted,
    // never told to the master as keys. `parity`: per group, whether it is
    // a parity's.
    async_simple::coro::Lazy<void> NoticeWithParities(
        std::vector<local_engine::ObjectInfo> items,
        std::vector<uint32_t> group_sizes, std::vector<bool> parity,
        std::chrono::milliseconds min_idle, local_engine::EvictGroupsDone done);
    // Whether `master` has BatchEvictDiskReplicaIfIdle, probed once per
    // master (address and reconnect), again kIfIdleProbeRetry after a probe
    // that could not tell.
    async_simple::coro::Lazy<bool> HasEvictIfIdle(lm::MasterClient* master);
    void StartRescan();
    async_simple::coro::Lazy<void> Rescan();
    // A rescan's keys gathered from the engine's batches, not registered
    // yet: the master's items and the keys as stored, alike in order.
    struct RescanKeys {
        std::vector<lm::OffloadTaskItem> tasks;
        std::vector<lm::StorageObjectMetadata> metas;
        std::vector<std::string> storage_keys;
    };
    // Adds a batch's keys (reserved keys left out) and marks them
    // registering.
    void Gather(std::vector<local_engine::ObjectInfo> batch, RescanKeys& keys);
    // Registers the first `n` of `keys` in one call and drops them; false to
    // stop the scan (the rest are still registering).
    async_simple::coro::Lazy<bool> RescanCall(RescanKeys& keys, size_t n);
    async_simple::coro::Lazy<void> SaveRegistered(bool complete);
    // Keys on their way to the master (an offload or a rescan batch, until
    // NotifyOffloadSuccess is answered). A notice evicting one is answered
    // at once, without waiting for the registration (which may wait for
    // the room the eviction makes), and its eviction is sent to the master
    // once the registration is: after it, or the master would keep a
    // replica the disk no longer has. Meanwhile a read of it finds nothing
    // and is a miss.
    void BeginRegistering(const std::vector<std::string>& storage_keys);
    void EndRegistering(const std::vector<std::string>& storage_keys);
    // Tells the master, tenant by tenant; the first error that is not
    // OBJECT_NOT_FOUND (OK when it took them all).
    async_simple::coro::Lazy<ErrorCode> EvictOnMaster(
        std::vector<std::string> storage_keys);
    // EvictOnMaster for keys evicted while registered; kept for the next
    // heartbeat if it fails.
    async_simple::coro::Lazy<void> EvictLate(std::vector<std::string> keys);
    // Runs `lazy` on the control executor, counted in flight.
    void Spawn(async_simple::coro::Lazy<void> lazy);

    Options options_;
    EcAgent* ec_ = nullptr;
    MasterSession* session_;
    MemorySegmentHost* memory_;
    local_engine::LocalEngine* engine_;
    ReservedKeys* keys_;
    DataPath* data_;
    coro_io::ExecutorWrapper<>* control_;
    StagingPool* staging_;
    WorkerPool* workers_;

    // Control executor only.
    lm::MasterClient master_;
    uint64_t generation_ = 0;  // the session's reconnects, as DataPath's
    std::string left_;         // the leader LeaderChanged closed
    Sleeper sleeper_;
    bool rescan_running_ = false;
    bool rescan_requested_ = false;
    std::unordered_multiset<std::string> registering_;
    // Evicted while registering: sent to the master after.
    std::unordered_set<std::string> evicted_while_registering_;
    std::vector<std::string> late_retry_;
    // HasEvictIfIdle's: for this master and session generation.
    static constexpr std::chrono::seconds kIfIdleProbeRetry{30};
    std::string if_idle_address_;
    uint64_t if_idle_generation_ = 0;
    int if_idle_ = -1;  // as Stats::evict_if_idle
    std::chrono::steady_clock::time_point if_idle_retry_{};
    // HasBatchPromotion's: for this master and session generation.
    std::string batch_promote_address_;
    uint64_t batch_promote_generation_ = 0;
    int batch_promote_ = -1;
    std::chrono::steady_clock::time_point batch_promote_retry_{};

    std::atomic<bool> stopping_{false};
    InFlight in_flight_;
    bool started_ = false;
    bool stopped_ = false;

    struct Counters {
        std::atomic<bool> registered{false};
        std::atomic<uint64_t> mounts{0}, heartbeats{0}, heartbeat_failures{0},
            offload_tasks{0}, offloaded{0}, offloaded_bytes{0},
            offload_failures{0}, eviction_notices{0}, evicted_keys{0},
            refused_notices{0}, late_evictions{0}, rescans{0},
            rescanned_keys{0}, remove_alls{0}, promotions{0},
            promotion_failures{0}, promotion_batches{0}, promotion_bytes{0},
            promotion_staging_rejects{0}, evicted_never_read{0},
            evicted_no_access_record{0}, if_idle_notices{0},
            if_idle_kept_groups{0}, if_idle_kept_keys{0};
        std::atomic<int> evict_if_idle{-1}, batch_promotion_rpc{-1};
        std::atomic<int64_t> evicted_idle_max_s{-1}, evicted_idle_min_s{-1};
        std::atomic<bool> rescan_running{false};
    };
    Counters counters_;
    prom::Histogram evicted_idle_s_{prom::kSsdEvictedKeyIdleBucketsS};
};

}  // namespace mooncake::v2::real_client
