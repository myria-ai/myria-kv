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

// Simple HA hot standby store (design note 04).
//
// A standby keeps its replicated records in the serving structures: WAL
// replay and checkpoint merges build ObjectMetadata in metadata shards of the
// same type the leader serves from, and place every memory replica at its
// address in an offset allocator of its segment. A promotion moves the shards,
// the segment allocators and the group routes into the serving state, so it
// takes time proportional to the shard, segment and client counts, not to the
// object count. A move-drain moves them back.
//
// The store is a MasterService member class: it builds the serving types and
// keeps their derived state (group routes, processing keys, cache totals) the
// way the leader does. It is used only under the local checkpoint lock, which
// also serializes it with the promotion and the move-drain, hence the
// NO_THREAD_SAFETY_ANALYSIS on the functions that touch its shards.
//
// A checkpoint merge may run on several threads (design note 03, checkpoint
// fetched concurrently): between BeginParallelMerge() and EndParallelMerge()
// the checkpoint's workers call MergeShard() at once, each for a different
// shard. A shard's map is then touched by one thread only. What crosses
// shards is made safe for the window: the object and replica counts and the
// dropped / max-id tallies go to per-call accumulators, the group routes and
// the local disk usage take `shared_mutex_`, and the waiting placements are
// registered and retried after the window.

#include <glog/logging.h>

#include <algorithm>
#include <array>
#include <atomic>
#include <chrono>
#include <exception>
#include <functional>
#include <map>
#include <memory>
#include <mutex>
#include <set>
#include <unordered_map>
#include <unordered_set>
#include <utility>
#include <vector>

#include "ha/simple_ha/record_store.h"
#include "ha/simple_ha/simple_ha_metrics.h"
#include "master_service.h"
#include "task_manager.h"

namespace mooncake {
namespace {

using ha::simple_ha::ObjectRecord;
using ha::simple_ha::ParallelRunner;
using ha::simple_ha::ResidualCounts;
using ha::simple_ha::SegmentKind;
using ha::simple_ha::SegmentRecord;
using ha::simple_ha::SimpleHACheckpointServePool;
using ha::simple_ha::SimpleHADrainStats;
using ha::simple_ha::SimpleHARestoreStats;

// A replica in one of these states holds no data and is not kept.
bool IsRestorableStatus(ReplicaStatus status) {
    return status != ReplicaStatus::UNDEFINED &&
           status != ReplicaStatus::REMOVED && status != ReplicaStatus::FAILED;
}

bool RangeInSegment(uintptr_t address, uint64_t size, const Segment& segment) {
    if (size == 0 || address < segment.base) {
        return false;
    }
    const uint64_t offset = address - segment.base;
    return offset < segment.size && size <= segment.size - offset;
}

// The ranges that the waiting placements of one allocator claim, each with
// the put-start time of its object. Finds the newest claim overlapping a
// range in time logarithmic in the claim count: a promotion that settles many
// claims then scans the objects once, instead of once per claim.
class ClaimIndex {
   public:
    using Time = std::chrono::system_clock::time_point;

    explicit ClaimIndex(const BufferAllocatorBase* allocator)
        : allocator_(allocator) {}

    const BufferAllocatorBase* allocator() const { return allocator_; }

    void Add(uintptr_t begin, uintptr_t end, Time put_start_time) {
        if (begin < end) {  // always: SegmentFor rejects a zero size
            claims_.push_back({begin, end, put_start_time});
        }
    }

    // Call once, after the last Add. Records, at every claim endpoint, the
    // newest claim containing the addresses from that endpoint to the next.
    void Build() {
        std::sort(
            claims_.begin(), claims_.end(),
            [](const Claim& a, const Claim& b) { return a.begin < b.begin; });
        std::vector<std::pair<uintptr_t, Time>> ends;
        ends.reserve(claims_.size());
        for (const auto& claim : claims_) {
            ends.emplace_back(claim.end, claim.put_start_time);
        }
        std::sort(ends.begin(), ends.end(), [](const auto& a, const auto& b) {
            return a.first < b.first;
        });
        std::multiset<Time> containing;
        size_t begun = 0;
        size_t ended = 0;
        while (ended < ends.size()) {
            uintptr_t point = ends[ended].first;
            if (begun < claims_.size() && claims_[begun].begin < point) {
                point = claims_[begun].begin;
            }
            for (; begun < claims_.size() && claims_[begun].begin == point;
                 ++begun) {
                containing.insert(claims_[begun].put_start_time);
            }
            for (; ended < ends.size() && ends[ended].first == point; ++ended) {
                containing.erase(containing.find(ends[ended].second));
            }
            points_.push_back(point);
            newest_.push_back(containing.empty() ? Time::min()
                                                 : *containing.rbegin());
        }
    }

    // False if no claim can overlap [begin, end).
    bool MayOverlap(uintptr_t begin, uintptr_t end) const {
        return !points_.empty() && begin < points_.back() &&
               points_.front() < end;
    }

    // The put-start time of the newest claim that overlaps [begin, end), or
    // Time::min() if none does. The range is not empty, so a claim overlaps
    // it iff the claim contains `begin` or starts inside the range.
    Time NewestOverlapping(uintptr_t begin, uintptr_t end) const {
        Time newest = Time::min();
        const auto point =
            std::upper_bound(points_.begin(), points_.end(), begin);
        if (point != points_.begin()) {
            newest = newest_[point - points_.begin() - 1];
        }
        // Callers query the ranges of the allocator's own buffers, which do
        // not overlap: over a scan of the objects this loop stays linear in
        // the claim count.
        const auto before = [](uintptr_t address, const Claim& claim) {
            return address < claim.begin;
        };
        for (auto it = std::upper_bound(claims_.begin(), claims_.end(), begin,
                                        before);
             it != claims_.end() && it->begin < end; ++it) {
            newest = std::max(newest, it->put_start_time);
        }
        return newest;
    }

   private:
    struct Claim {
        uintptr_t begin;
        uintptr_t end;
        Time put_start_time;
    };

    const BufferAllocatorBase* allocator_;
    std::vector<Claim> claims_;  // by begin
    // points_[k]: a claim endpoint, ascending; newest_[k]: the put-start time
    // of the newest claim containing [points_[k], points_[k + 1]).
    std::vector<uintptr_t> points_;
    std::vector<Time> newest_;
};

}  // namespace

class MasterService::SimpleHAHotStore final
    : public ha::simple_ha::RecordStore {
   public:
    explicit SimpleHAHotStore(MasterService& service)
        : service_(service),
          live_(std::make_unique<Generation>()),
          local_(std::make_unique<Generation>()) {}

    ~SimpleHAHotStore() override { Clear(); }

    // -- RecordStore ---------------------------------------------------------

    void UpsertObject(ObjectRecord record) override {
        Upsert(std::move(record));
    }

    bool EraseObject(const TenantId& tenant_id,
                     std::string_view key) override NO_THREAD_SAFETY_ANALYSIS {
        return EraseKey(tenant_id, std::string(key), nullptr);
    }

    // A run of SET / DEL entries (design note 12P12D, phase 4). With a replay
    // runner and enough entries the shards are applied at once, as in a
    // concurrent shard merge: one task per partition of the shards applies
    // its entries in seq order, so every write of a key runs on one thread in
    // order. What reaches other shards (waiting placements, freed ranges,
    // tallies) is queued per task and applied afterwards; the group routes
    // and the local disk usage are taken under shared_mutex_.
    void ApplyObjectWrites(std::vector<ha::simple_ha::ObjectWrite> writes)
        override NO_THREAD_SAFETY_ANALYSIS {
        if (!replay_runner_ || parallel_ ||
            writes.size() < kParallelApplyMinWrites ||
            local_->objects.load(std::memory_order_relaxed) != 0) {
            ApplySerially(writes, 0, writes.size());
            return;
        }
        // Tag each write with its shard before any task starts, so a task
        // reads only the tags of the writes it does not own, never their
        // payloads (which the owner moves into the store).
        std::vector<uint32_t> shards(writes.size());
        std::vector<bool> crossing(writes.size(), false);
        TagShards(writes, shards, crossing);
        size_t begin = 0;
        for (size_t i = 0; i < writes.size(); ++i) {
            if (!crossing[i]) {
                continue;
            }
            // A key moving to another shard (its group changed) writes its
            // old shard too: alone, between two parallel runs.
            ApplyInParallel(writes, shards, begin, i);
            ApplySerially(writes, i, i + 1);
            begin = i + 1;
        }
        ApplyInParallel(writes, shards, begin, writes.size());
    }

    std::optional<ObjectRecord> FindObject(const TenantId& tenant_id,
                                           std::string_view key) const override
        NO_THREAD_SAFETY_ANALYSIS {
        for (const Generation* gen : Generations()) {
            if (auto location = Find(*gen, tenant_id, key)) {
                return service_.BuildSimpleHAObjectRecord(
                    tenant_id, location->it->first, location->it->second);
            }
        }
        return std::nullopt;
    }

    std::vector<ObjectRecord> SnapshotObjects() const override
        NO_THREAD_SAFETY_ANALYSIS {
        std::vector<ObjectRecord> result;
        for (const Generation* gen : Generations()) {
            for (const auto& shard : *gen->shards) {
                for (const auto& [tenant_id, tenant] : shard.tenants) {
                    for (const auto& [key, metadata] : tenant.metadata) {
                        result.push_back(service_.BuildSimpleHAObjectRecord(
                            tenant_id, key, metadata));
                    }
                }
            }
        }
        return result;
    }

    size_t ObjectCount() const override {
        return live_->objects + local_->objects;
    }

    void UpsertSegment(SegmentRecord record) override {
        PutSegment(std::move(record));
    }

    bool EraseSegment(const UUID& segment_id) override {
        return ApplyUnmount(segment_id);
    }

    std::optional<SegmentRecord> FindSegment(
        const UUID& segment_id) const override {
        for (const Generation* gen : Generations()) {
            if (auto record = gen->FindSegment(segment_id)) {
                return record;
            }
        }
        return std::nullopt;
    }

    std::vector<SegmentRecord> SnapshotSegments() const override {
        std::vector<SegmentRecord> result;
        for (const Generation* gen : Generations()) {
            gen->AppendSegments(result);
        }
        return result;
    }

    size_t SegmentCount() const override {
        return live_->SegmentCount() + local_->SegmentCount();
    }

    bool ApplyUnmount(const UUID& segment_id) override {
        for (Generation* gen : Generations()) {
            if (Unmount(*gen, segment_id)) {
                RetryAllPending();
                return true;
            }
        }
        return false;
    }

    // The current records become the local records of the merge, kept
    // aside until the checkpoint is installed.
    void BeginMerge() override {
        EndParallelMerge();
        if (merging_) {
            Fold();
        }
        std::swap(live_, local_);
        merging_ = true;
        SetCheckpointIndexFallback(true);
        // The placeholders of the local records are not retried while they
        // are aside; folding them back re-registers the ones left.
        pending_.clear();
    }

    void MergeObject(ObjectRecord record) override {
        Upsert(std::move(record));
    }

    [[nodiscard]] bool SupportsParallelMerge() const override { return true; }

    void BeginParallelMerge() override { parallel_ = true; }

    void BeginParallelMerge(SimpleHACheckpointServePool* segments) override
        NO_THREAD_SAFETY_ANALYSIS {
        segment_pool_ = segments;
        checkpoint_cleaned_ = false;
        plain_seen_.fill(false);
        for (size_t i = 0; segments && i < kNumShards; ++i) {
            // An ordinary local key may live here. No scan of its objects.
            local_was_nonempty_[i] = !(*local_->shards)[i].tenants.empty();
        }
        BeginParallelMerge();
    }

    void MergeCheckpointShard(uint32_t shard_index,
                              std::vector<ObjectRecord> records,
                              SimpleHACheckpointServePool& segments) override {
        MergeCheckpointBatch(shard_index, records, segments);
    }

    bool HasDeferredCheckpointRecords() const override {
        std::lock_guard lock(shared_mutex_);
        return !crossing_.empty();
    }

    void DrainCheckpointDeferred(const ParallelRunner& run) override {
        // The coordinator has quiesced the shard lanes. Records received
        // out of order from two physical shards use source-shard order.
        std::stable_sort(
            crossing_.begin(), crossing_.end(),
            [](const auto& a, const auto& b) { return a.first < b.first; });
        auto superseded = [&](uint32_t source, const ObjectRecord& r) {
            const auto stamp =
                exceptional_sources_.find(r.tenant_id.MakeScopedKey(r.key));
            if (stamp != exceptional_sources_.end())
                return stamp->second > source;
            const auto live = Find(*live_, r.tenant_id, r.key);
            return live && live->shard > source;
        };
        size_t completed = 0;
        try {
            while (completed < crossing_.size()) {
                const auto& [source, record] = crossing_[completed];
                const size_t target =
                    ShardOf(record.tenant_id, record.key, record.group_id);
                if (superseded(source, record)) {
                    ++completed;
                    continue;
                }
                if (!run || !segment_pool_) {
                    // Halt owns the container exclusively, and cannot wait
                    // on a shard lane blocked in an old leader's RPC.
                    // Remember the source even when no replica is restorable
                    // and there will be no live node to carry its provenance.
                    exceptional_sources_[record.tenant_id.MakeScopedKey(
                        record.key)] = source;
                    Upsert(record);
                    ++completed;
                    continue;
                }

                // Most checks are negatives (e.g. first observed grouped
                // keys whose default shard already contains ordinary keys).
                // Once all lanes are quiescent, check the actual old routes
                // and publish same-shard images in batches on their owner.
                // Preserve order across source shards.
                std::vector<ObjectRecord> ready;
                size_t ops = 0;
                for (size_t i = completed;
                     i < crossing_.size() && ready.size() < 256 && ops < 1024;
                     ++i) {
                    const auto& [from, next] = crossing_[i];
                    if (from != source || ShardOf(next.tenant_id, next.key,
                                                  next.group_id) != target)
                        break;
                    bool crossed = false;
                    for (Generation* gen : Generations()) {
                        if (auto old = Find(*gen, next.tenant_id, next.key)) {
                            crossed = old->shard != target;
                            break;
                        }
                    }
                    if (crossed || superseded(source, next)) break;
                    ready.push_back(next);
                    ops += next.replicas.size();
                }
                if (ready.empty()) {
                    std::vector<ObjectRecord> one{record};
                    MergeCheckpointBatch(target, one, *segment_pool_, &run,
                                         source);
                    ++completed;
                } else {
                    OnShard(&run, target, [&] {
                        MergeCheckpointBatch(target, ready, *segment_pool_,
                                             nullptr, source);
                    });
                    completed += ready.size();
                }
            }
        } catch (...) {
            crossing_.erase(crossing_.begin(), crossing_.begin() + completed);
            throw;
        }
        crossing_.clear();
    }

    void EndParallelMerge(const ParallelRunner& run) override {
        DrainCheckpointDeferred(run);
        EndParallelMerge();
        if (segment_pool_) RetryCheckpointPending(run);
    }

    // Merges checkpoint shard `shard_index` while other threads merge other
    // shards. The waiting placements and the freed ranges it would retry are
    // queued for EndParallelMerge(): a retry can reach another shard.
    void MergeShard(uint32_t shard_index, std::vector<ObjectRecord> records)
        override NO_THREAD_SAFETY_ANALYSIS {
        MergeContext context;
        for (auto& record : records) {
            if (ShardOf(record.tenant_id, record.key, record.group_id) !=
                shard_index) {
                // A record of another shard (not produced by a leader, which
                // serializes a shard from that shard): merge it in the serial
                // pass, which may touch any shard.
                context.deferred.push_back(std::move(record));
                continue;
            }
            Upsert(std::move(record), &context);
        }
        std::lock_guard<std::mutex> lock(shared_mutex_);
        dropped_replicas_ += context.dropped_replicas;
        dropped_objects_ += context.dropped_objects;
        max_replica_id_ = std::max(max_replica_id_, context.max_replica_id);
        for (auto& placement : context.placements) {
            deferred_placements_.push_back(std::move(placement));
        }
        for (auto& range : context.freed) {
            deferred_freed_.push_back(range);
        }
        for (auto& record : context.deferred) {
            deferred_records_.push_back(std::move(record));
        }
    }

    void EndParallelMerge() override NO_THREAD_SAFETY_ANALYSIS {
        if (!parallel_) {
            return;
        }
        DrainCheckpointDeferred({});
        exceptional_sources_.clear();
        parallel_ = false;
        for (auto& record : deferred_records_) {
            Upsert(std::move(record));
        }
        deferred_records_.clear();
        for (auto& [segment_id, placement] : deferred_placements_) {
            AddPending(segment_id, std::move(placement));
        }
        deferred_placements_.clear();
        RetryRanges(deferred_freed_);
        deferred_freed_.clear();
    }

    void MergeSegment(SegmentRecord record) override {
        PutSegment(std::move(record), /*checkpoint=*/true);
    }

    ResidualCounts EraseResiduals(
        const ha::simple_ha::ParallelRunner& run) override {
        ResidualCounts erased;
        erased.objects = local_->objects;
        erased.segments = local_->SegmentCount();
        if (segment_pool_ && !run) {
            // Forward recovery after Mark: a retired controller's pools may
            // already be gone. Remaining records still contain their handles.
            ClearGeneration(*local_);
            RetryAllPending();
            RecountLocalDiskUsage(*live_);
            checkpoint_cleaned_ = true;
        } else if (segment_pool_) {
            ClearCheckpointResiduals(run);
            RetryCheckpointPending(run);
            RecountCheckpointDisks(run);
            checkpoint_cleaned_ = true;
        } else {
            ClearGeneration(*local_, run);
            RetryAllPending();
        }
        return erased;
    }

    void EndMerge() override {
        EndParallelMerge();
        // The owner-based cleanup has already settled placements and usage.
        if (!checkpoint_cleaned_) Fold();
        SetCheckpointIndexFallback(false);
        checkpoint_cleaned_ = false;
        segment_pool_ = nullptr;
        merging_ = false;
    }

    void AbortMerge() override {
        // A halt aborts the merge while its window is open: apply what the
        // shard merges queued, then fold the local records back.
        EndParallelMerge();
        Fold();
        SetCheckpointIndexFallback(false);
        segment_pool_ = nullptr;
        merging_ = false;
    }

    void Clear() override {
        parallel_ = false;
        deferred_placements_.clear();
        deferred_freed_.clear();
        deferred_records_.clear();
        pending_.clear();
        crossing_.clear();
        exceptional_sources_.clear();
        segment_pool_ = nullptr;
        checkpoint_cleaned_ = false;
        ClearGeneration(*live_);
        ClearGeneration(*local_);
        merging_ = false;
    }

    // Runs the per-shard tasks of an UNMOUNT's replica sweep at once: the
    // standby's worker pool. Empty sweeps on the calling thread.
    void SetReplayRunner(ha::simple_ha::ParallelRunner run) override {
        replay_runner_ = std::move(run);
    }

    // -- promotion and move-drain ---------------------------------------------

    SimpleHARestoreStats MoveIntoServing() NO_THREAD_SAFETY_ANALYSIS;
    SimpleHADrainStats MoveFromServing() NO_THREAD_SAFETY_ANALYSIS;

   private:
    using MetadataMap = std::unordered_map<std::string, ObjectMetadata>;

    static bool HasCompletedLocalDiskReplica(const ObjectMetadata& metadata) {
        return metadata.HasReplica([](const Replica& replica) {
            return replica.is_local_disk_replica() && replica.is_completed();
        });
    }

    struct HotSegment {
        Segment segment;
        UUID client_id;
        std::shared_ptr<OffsetBufferAllocator> allocator;
        // Owns nothing: the buffers of replicas whose range is still taken
        // (see PendingPlacement) point at it.
        std::shared_ptr<DummyBufferAllocator> placeholder;
    };

    struct HotLocalDisk {
        UUID client_id;
        uint64_t capacity{0};
        bool enable_offloading{false};
        int64_t used_bytes{0};
    };

    // One set of records: the live records, or the local records a merge
    // keeps aside.
    struct Generation {
        Generation()
            : shards(
                  std::make_unique<std::array<MetadataShard, kNumShards>>()) {
            // As the serving shards: a promotion moves these maps there.
            ConfigureShardObjectMaps(*shards);
        }

        std::unique_ptr<std::array<MetadataShard, kNumShards>> shards;
        std::unordered_map<UUID, HotSegment, boost::hash<UUID>> memory_segments;
        // te_endpoint -> memory segments on it.
        std::unordered_map<std::string, std::vector<UUID>> endpoints;
        std::unordered_map<UUID, HotLocalDisk, boost::hash<UUID>> local_disks;
        // NoF and CXL segments: kept as records, never served.
        std::unordered_map<UUID, SegmentRecord, boost::hash<UUID>>
            other_segments;
        // Scoped key -> group id, and the scoped groups whose lease the
        // leader refreshes; the serving object_group_ids_ and
        // groups_needing_lease_refresh_.
        std::unordered_map<std::string, std::string> group_routes;
        std::unordered_set<std::string> lease_refresh_groups;
        // Atomic: concurrent shard merges add to them (relaxed, read only
        // once the merge window closed or under the container lock).
        std::atomic<size_t> objects{0};
        std::atomic<size_t> replicas{0};
        // A memory UNMOUNT's sweep threw after its segment was dropped: the
        // UNMOUNT, applied again, no longer finds the segment, so the next
        // Unmount() sweeps the replicas left without an allocator first.
        bool memory_sweep_unfinished{false};

        size_t SegmentCount() const {
            return memory_segments.size() + local_disks.size() +
                   other_segments.size();
        }

        const HotSegment* SegmentFor(const std::string& endpoint,
                                     uintptr_t address, uint64_t size) const {
            const auto ids = endpoints.find(endpoint);
            if (ids == endpoints.end()) {
                return nullptr;
            }
            for (const auto& id : ids->second) {
                const auto& hot = memory_segments.at(id);
                if (RangeInSegment(address, size, hot.segment)) {
                    return &hot;
                }
            }
            return nullptr;
        }

        std::optional<SegmentRecord> FindSegment(const UUID& id) const {
            if (const auto it = memory_segments.find(id);
                it != memory_segments.end()) {
                return MemoryRecord(it->second);
            }
            if (const auto it = local_disks.find(id); it != local_disks.end()) {
                return LocalDiskRecord(it->second);
            }
            if (const auto it = other_segments.find(id);
                it != other_segments.end()) {
                return it->second;
            }
            return std::nullopt;
        }

        void AppendSegments(std::vector<SegmentRecord>& out) const {
            for (const auto& [id, hot] : memory_segments) {
                out.push_back(MemoryRecord(hot));
            }
            for (const auto& [id, disk] : local_disks) {
                out.push_back(LocalDiskRecord(disk));
            }
            for (const auto& [id, record] : other_segments) {
                out.push_back(record);
            }
        }

        void AddEndpoint(const HotSegment& hot) {
            endpoints[hot.segment.te_endpoint].push_back(hot.segment.id);
        }

        void RemoveEndpoint(const HotSegment& hot) {
            auto it = endpoints.find(hot.segment.te_endpoint);
            if (it == endpoints.end()) {
                return;
            }
            auto& ids = it->second;
            ids.erase(std::remove(ids.begin(), ids.end(), hot.segment.id),
                      ids.end());
            if (ids.empty()) {
                endpoints.erase(it);
            }
        }

        static SegmentRecord MemoryRecord(const HotSegment& hot) {
            SegmentRecord record;
            record.kind = SegmentKind::kMemory;
            record.id = hot.segment.id;
            record.client_id = hot.client_id;
            record.name = hot.segment.name;
            record.base = hot.segment.base;
            record.size = hot.segment.size;
            record.te_endpoint = hot.segment.te_endpoint;
            record.protocol = hot.segment.protocol;
            record.host_id = hot.segment.host_id;
            return record;
        }

        static SegmentRecord LocalDiskRecord(const HotLocalDisk& disk) {
            SegmentRecord record;
            record.kind = SegmentKind::kLocalDisk;
            record.id = disk.client_id;
            record.client_id = disk.client_id;
            record.size = disk.capacity;
            record.enable_offloading = disk.enable_offloading;
            return record;
        }
    };

    struct Location {
        size_t shard{0};
        TenantState* tenant{nullptr};
        MetadataMap::iterator it;
    };

    // A memory replica whose range was still taken when its record arrived.
    // The WAL can carry the write that reuses a freed range before the entry
    // that frees it: the leader releases a buffer before it appends the
    // entry, and another shard may allocate the range in between. The replica
    // holds a placeholder buffer until the range is free.
    struct PendingPlacement {
        TenantId tenant_id;
        std::string key;
        ReplicaID replica_id{0};
        uintptr_t address{0};
        uint64_t size{0};
        // The region the placement occupies (size rounded as the allocator
        // rounds it).
        uint64_t span{0};
        bool settled{false};
    };
    // Waiting placements of one segment by address. A placement can only
    // succeed after a free of a region overlapping its own, so a free retries
    // just the placements that overlap it.
    struct SegmentPending {
        std::multimap<uintptr_t, PendingPlacement> by_address;
        uint64_t max_span{0};
    };
    // A region of a live allocator that a destroyed buffer occupied.
    struct FreedRange {
        UUID segment_id;
        uintptr_t begin{0};
        uintptr_t end{0};
    };

    std::array<Generation*, 2> Generations() {
        return {live_.get(), local_.get()};
    }
    std::array<const Generation*, 2> Generations() const {
        return {live_.get(), local_.get()};
    }

    void SetCheckpointIndexFallback(bool enable) {
        for (auto* gen : Generations()) {
            for (auto& [id, hot] : gen->memory_segments)
                hot.allocator->getOffsetAllocator()->SetCheckpointIndexFallback(
                    enable);
        }
    }

    size_t ShardOf(const TenantId& tenant_id, const std::string& key,
                   const std::string& group_id) const {
        return group_id.empty() ? service_.getShardIndex(tenant_id, key)
                                : service_.getShardIndex(group_id);
    }

    std::optional<Location> Find(Generation& gen, const TenantId& tenant_id,
                                 const std::string& key) const
        NO_THREAD_SAFETY_ANALYSIS {
        // An empty generation (the local one outside a merge) has nothing to
        // find; skip building the keys. The count covers this shard's own
        // objects even during a concurrent shard merge: only this thread
        // inserts or erases them.
        if (gen.objects.load(std::memory_order_relaxed) == 0) {
            return std::nullopt;
        }
        std::string group_id;
        {
            // Other shards' merges write the routes during the window, so even
            // the emptiness check needs the lock.
            auto shared = const_cast<SimpleHAHotStore*>(this)->LockShared(true);
            if (!gen.group_routes.empty()) {
                if (const auto route =
                        gen.group_routes.find(tenant_id.MakeScopedKey(key));
                    route != gen.group_routes.end()) {
                    group_id = route->second;
                }
            }
        }
        return FindInShard(gen, ShardOf(tenant_id, key, group_id), tenant_id,
                           key);
    }

    // The object of `key` in `shard`, which the caller knows is its shard:
    // no route lookup, so no lock while shards are written at once.
    std::optional<Location> FindInShard(
        Generation& gen, size_t shard, const TenantId& tenant_id,
        const std::string& key) const NO_THREAD_SAFETY_ANALYSIS {
        auto& tenants = (*gen.shards)[shard].tenants;
        const auto tenant = tenants.find(tenant_id);
        if (tenant == tenants.end()) {
            return std::nullopt;
        }
        const auto it = tenant->second.metadata.find(key);
        if (it == tenant->second.metadata.end()) {
            return std::nullopt;
        }
        return Location{shard, &tenant->second, it};
    }

    std::optional<Location> Find(Generation& gen, const TenantId& tenant_id,
                                 std::string_view key) const {
        return Find(gen, tenant_id, std::string(key));
    }

    std::optional<Location> Find(const Generation& gen,
                                 const TenantId& tenant_id,
                                 std::string_view key) const {
        return Find(const_cast<Generation&>(gen), tenant_id, std::string(key));
    }

    // Erases an object with its derived state; its buffers return to their
    // allocators. The regions they free in live allocators go to `freed`.
    void Erase(Generation& gen, const TenantId& tenant_id,
               const Location& location,
               std::vector<FreedRange>* freed = nullptr)
        NO_THREAD_SAFETY_ANALYSIS {
        auto& metadata = location.it->second;
        if (freed != nullptr) {
            CollectFreed(metadata, *freed);
        }
        const std::string key = location.it->first;
        TenantState& tenant = *location.tenant;
        for (const auto& replica : metadata.GetAllReplicas()) {
            if (replica.is_local_disk_replica()) {
                const auto disk =
                    gen.local_disks.find(*replica.get_local_disk_client_id());
                if (disk != gen.local_disks.end()) {
                    AddDiskUsage(disk->second,
                                 -static_cast<int64_t>(metadata.size));
                }
            }
        }
        if (HasCompletedLocalDiskReplica(metadata)) {
            --(*gen.shards)[location.shard].disk_object_count;
        }
        service_.AccountCacheTotalRemoval(metadata);
        tenant.processing_keys.erase(key);
        metadata.ClearPendingSoftPinAction(tenant.pending_soft_pin_actions,
                                           key);
        UnregisterGroup(gen, tenant, tenant_id, key, metadata.GroupId());
        gen.replicas.fetch_sub(metadata.CountReplicas(),
                               std::memory_order_relaxed);
        gen.objects.fetch_sub(1, std::memory_order_relaxed);
        tenant.metadata.erase(location.it);
    }

    // Takes `shared_mutex_` while shards are written at once (a concurrent
    // shard merge, replay or sweep) when `needed`: the group routes are
    // shared by all shards. Outside the window the local checkpoint lock
    // already excludes others.
    [[nodiscard]] std::unique_lock<std::mutex> LockShared(bool needed) {
        if (!parallel_ || !needed) {
            return {};
        }
        return std::unique_lock<std::mutex>(shared_mutex_);
    }

    void RegisterGroup(Generation& gen, TenantState& tenant,
                       const TenantId& tenant_id, const std::string& key,
                       const std::string& group_id) {
        if (group_id.empty()) {
            return;
        }
        tenant.group_members[group_id].insert(key);
        auto shared = LockShared(true);
        gen.group_routes[tenant_id.MakeScopedKey(key)] = group_id;
        gen.lease_refresh_groups.insert(tenant_id.MakeScopedKey(group_id));
    }

    void UnregisterGroup(Generation& gen, TenantState& tenant,
                         const TenantId& tenant_id, const std::string& key,
                         const std::string& group_id) {
        if (group_id.empty()) {
            return;
        }
        UnregisterGroup(gen, tenant, key, group_id,
                        tenant_id.MakeScopedKey(key),
                        tenant_id.MakeScopedKey(group_id));
    }

    void UnregisterGroup(Generation& gen, TenantState& tenant,
                         const std::string& key, const std::string& group_id,
                         const std::string& scoped_key,
                         const std::string& scoped_group) {
        bool group_emptied = false;
        auto members = tenant.group_members.find(group_id);
        if (members != tenant.group_members.end()) {
            members->second.erase(key);
            if (members->second.empty()) {
                tenant.group_members.erase(members);
                group_emptied = true;
            }
        }
        auto shared = LockShared(true);
        if (group_emptied) {
            gen.lease_refresh_groups.erase(scoped_group);
        }
        const auto route = gen.group_routes.find(scoped_key);
        if (route != gen.group_routes.end() && route->second == group_id) {
            gen.group_routes.erase(route);
        }
    }

    // A local disk's usage, which shards written at once (a concurrent
    // merge, replay or sweep) change together: added atomically.
    static void AddDiskUsage(HotLocalDisk& disk, int64_t delta) {
        std::atomic_ref<int64_t>(disk.used_bytes)
            .fetch_add(delta, std::memory_order_relaxed);
    }

    // Where a concurrent shard merge puts what crosses shards (see the file
    // comment); null outside the merge window, where everything is applied
    // at once.
    struct MergeContext {
        uint64_t dropped_replicas{0};
        uint64_t dropped_objects{0};
        ReplicaID max_replica_id{0};
        std::vector<std::pair<UUID, PendingPlacement>> placements;
        std::vector<FreedRange> freed;
        std::vector<ObjectRecord> deferred;
    };

    // A replica-to-be of an upserted record.
    struct Planned {
        const Replica::Descriptor* descriptor{nullptr};
        const HotSegment* segment{nullptr};  // memory replicas
        std::unique_ptr<AllocatedBuffer> buffer;
    };

    // Shared descriptor validation for WAL and checkpoint post-images.
    bool PlanReplica(const ObjectRecord& record, const Replica::Descriptor& d,
                     Planned& plan) const {
        plan.descriptor = &d;
        if (d.is_memory_replica()) {
            const auto& w = d.get_memory_descriptor().buffer_descriptor;
            if (w.protocol_ == "cxl" || w.size_ != record.size) {
                return false;
            }
            plan.segment = live_->SegmentFor(w.transport_endpoint_,
                                             w.buffer_address_, w.size_);
            return plan.segment != nullptr;
        }
        if (d.is_local_disk_replica()) {
            const auto& local = d.get_local_disk_descriptor();
            return local.object_size == record.size &&
                   live_->local_disks.contains(local.client_id);
        }
        return d.is_disk_replica() &&
               d.get_disk_descriptor().object_size == record.size;
    }

    using Buffer = std::unique_ptr<AllocatedBuffer>;

    // Each vector is owned by exactly one segment lane. The submitter keeps
    // the input and result slots alive until all nonempty lanes have replied.
    template <class Operation, class Apply>
    static void RunSegmentBatch(SimpleHACheckpointServePool& pool,
                                std::vector<std::vector<Operation>>& lanes,
                                Apply apply) {
        size_t operations = 0;
        for (const auto& lane : lanes)
            operations = std::max(operations, lane.size());
        // An oversize object still publishes atomically; split its work so it
        // does not monopolize a segment lane for all of its replicas.
        constexpr size_t kMaxOperations = 1024;
        for (size_t first = 0; first < operations; first += kMaxOperations) {
            std::vector<SimpleHACheckpointServePool::Task> jobs(lanes.size());
            std::vector<SimpleHACheckpointServePool::TaskSize> sizes;
            if (pool.MeasuresOwners()) sizes.resize(lanes.size());
            for (size_t i = 0; i < lanes.size(); ++i) {
                const auto last =
                    std::min(lanes[i].size(), first + kMaxOperations);
                if (first < last) {
                    if (!sizes.empty()) {
                        sizes[i] = {last - first,
                                    (last - first) * sizeof(Operation)};
                    }
                    jobs[i] = [&, i, first, last] {
                        for (size_t n = first; n < last; ++n)
                            apply(lanes[i][n]);
                    };
                }
            }
            pool.RunOnOwners(std::move(jobs), sizes);
        }
    }

    struct CheckpointReplica : Planned {
        Replica* reuse{nullptr};        // still owned by the previous image
        Replica* destination{nullptr};  // lives in the staged image
    };
    struct OldBuffer {
        const HotSegment* segment;
        Replica* source;
        Buffer retired;
        bool reused{false};
    };
    struct DiskChange {
        HotLocalDisk* disk;
        int64_t delta;
    };
    struct CheckpointImage {
        explicit CheckpointImage(ObjectRecord& r) : record(&r) {}
        ObjectRecord* record;
        Generation* old_gen{nullptr};
        size_t old_shard{};
        ObjectMetadata* old{nullptr};
        std::vector<OldBuffer> old_buffers;
        std::vector<CheckpointReplica> replicas;
        std::vector<DiskChange> disk_changes;
        MetadataMap::node_type node;
        std::string scoped_key;
        std::string old_scoped_group;
        bool published{false};
        uint64_t dropped{0};
        ReplicaID max_id{0};
    };

    // Remounts can leave different allocators with overlapping endpoint
    // ranges. The actual allocator, including one still in the local
    // generation, determines which segment owns a released buffer.
    const HotSegment* SegmentOwning(const AllocatedBuffer& buffer) const {
        const auto endpoint = buffer.get_descriptor().transport_endpoint_;
        for (const Generation* gen : Generations()) {
            const auto found = gen->endpoints.find(endpoint);
            if (found == gen->endpoints.end()) continue;
            for (const UUID& id : found->second) {
                const auto& hot = gen->memory_segments.at(id);
                if (buffer.belongsTo(hot.allocator.get()) ||
                    buffer.belongsTo(hot.placeholder.get())) {
                    return &hot;
                }
            }
        }
        return nullptr;
    }

    // Called with shared_mutex_. Install a short-lived claim before a new
    // grouped key is prepared: another shard cannot concurrently admit a
    // different route for the same key. Only grouped keys in active batches
    // need claims. An empty ordinary shard needs no cross-owner lookup.
    bool AdmitCheckpointRecord(size_t shard, const ObjectRecord& record,
                               std::vector<std::string>& claimed) {
        const size_t ordinary =
            service_.getShardIndex(record.tenant_id, record.key);
        const size_t target = record.group_id.empty()
                                  ? ordinary
                                  : service_.getShardIndex(record.group_id);
        if (target != shard) return false;
        if (record.group_id.empty() && preparing_groups_.empty() &&
            exceptional_sources_.empty() && live_->group_routes.empty() &&
            local_->group_routes.empty()) {
            return true;
        }
        auto key = record.tenant_id.MakeScopedKey(record.key);
        if (preparing_groups_.contains(key) ||
            exceptional_sources_.contains(key))
            return false;
        for (const Generation* gen : Generations()) {
            const auto route = gen->group_routes.find(key);
            if (route != gen->group_routes.end()) {
                if (service_.getShardIndex(route->second) != shard)
                    return false;
            } else if (ordinary != shard &&
                       (gen == live_.get() ? plain_seen_[ordinary]
                                           : local_was_nonempty_[ordinary])) {
                return false;
            }
        }
        if (!record.group_id.empty()) {
            preparing_groups_.emplace(key, shard);
            claimed.push_back(std::move(key));
        }
        return true;
    }

    void PrepareCheckpointImage(CheckpointImage& image, size_t shard,
                                bool exclusive) NO_THREAD_SAFETY_ANALYSIS {
        const auto& r = *image.record;
        for (Generation* gen : Generations()) {
            auto old = exclusive ? Find(*gen, r.tenant_id, r.key)
                                 : FindInShard(*gen, shard, r.tenant_id, r.key);
            if (!old) continue;
            image.old_gen = gen;
            image.old_shard = old->shard;
            image.old = &old->it->second;
            if (image.old->IsGrouped()) {
                image.old_scoped_group =
                    r.tenant_id.MakeScopedKey(image.old->GroupId());
            }
            image.old->VisitReplicas(
                [](const Replica&) { return true; },
                [&](Replica& replica) {
                    if (replica.is_memory_replica()) {
                        auto* b = replica.memory_buffer();
                        if (b != nullptr)
                            image.old_buffers.push_back(
                                {SegmentOwning(*b), &replica, {}});
                    } else if (replica.is_local_disk_replica()) {
                        const UUID id = *replica.get_local_disk_client_id();
                        // The head may have moved the old registration to live.
                        for (Generation* g : Generations()) {
                            if (auto d = g->local_disks.find(id);
                                d != g->local_disks.end()) {
                                image.disk_changes.push_back(
                                    {&d->second,
                                     -static_cast<int64_t>(image.old->size)});
                                break;
                            }
                        }
                    }
                });
            break;
        }
        if (!r.group_id.empty() || !image.old_scoped_group.empty()) {
            image.scoped_key = r.tenant_id.MakeScopedKey(r.key);
        }
        image.replicas.reserve(r.replicas.size());
        for (const auto& d : r.replicas) {
            if (!IsRestorableStatus(d.status)) continue;
            CheckpointReplica plan;
            if (!PlanReplica(r, d, plan)) {
                ++image.dropped;
                continue;
            }
            if (plan.segment) {
                const auto& w = d.get_memory_descriptor().buffer_descriptor;
                for (auto& old : image.old_buffers) {
                    auto* b = old.source->memory_buffer();
                    if (image.old_shard == shard && !old.reused &&
                        old.segment == plan.segment && b != nullptr &&
                        b->belongsTo(plan.segment->allocator.get()) &&
                        reinterpret_cast<uintptr_t>(b->data()) ==
                            w.buffer_address_ &&
                        b->size() == w.size_) {
                        plan.reuse = old.source;
                        old.reused = true;
                        break;
                    }
                }
            } else if (d.is_local_disk_replica()) {
                auto& local = d.get_local_disk_descriptor();
                image.disk_changes.push_back(
                    {&live_->local_disks.at(local.client_id),
                     static_cast<int64_t>(local.object_size)});
            }
            image.max_id = std::max(image.max_id, d.id);
            image.replicas.push_back(std::move(plan));
        }
    }

    // Build a detached map node. Until the shard commits the node, neither
    // the old object nor any reusable handle in that object is modified.
    void StageCheckpointNode(CheckpointImage& image, MetadataMap& staging,
                             MergeContext& outcomes) {
        if (image.replicas.empty()) return;
        auto& r = *image.record;
        std::vector<Replica> replicas;
        replicas.reserve(image.replicas.size());
        for (auto& plan : image.replicas) {
            const auto& d = *plan.descriptor;
            if (plan.segment) {
                if (!plan.reuse && !plan.buffer) {
                    const auto& w = d.get_memory_descriptor().buffer_descriptor;
                    plan.buffer = std::make_unique<AllocatedBuffer>(
                        plan.segment->placeholder, w);
                    outcomes.placements.emplace_back(
                        plan.segment->segment.id,
                        PendingPlacement{r.tenant_id, r.key, d.id,
                                         w.buffer_address_, w.size_,
                                         Span(*plan.segment, w.size_)});
                }
                replicas.emplace_back(Buffer{}, d.status);
            } else if (d.is_local_disk_replica()) {
                const auto& l = d.get_local_disk_descriptor();
                replicas.push_back(Replica::MakeLocalDisk(
                    l.client_id, l.transport_endpoint, d.status, l.disk_loc));
            } else {
                const auto& disk = d.get_disk_descriptor();
                replicas.emplace_back(disk.file_path, disk.object_size,
                                      d.status);
            }
            replicas.back().id_ = d.id;
        }
        auto it =
            staging
                .emplace(std::piecewise_construct, std::forward_as_tuple(r.key),
                         std::forward_as_tuple(
                             r.client_id, r.put_start_time, r.size,
                             std::move(replicas), std::nullopt, r.hard_pinned,
                             r.data_type, r.group_id))
                .first;
        // Bind destinations after ObjectMetadata has placed replicas into its
        // final inline/heap storage (stable across map node extract/insert).
        size_t replica_idx = 0;
        it->second.VisitReplicas(
            [](const Replica&) { return true; },
            [&](Replica& replica) {
                if (image.replicas[replica_idx].segment) {
                    image.replicas[replica_idx].destination = &replica;
                }
                ++replica_idx;
            });
        it->second.SetObjectChecksum(r.object_checksum);
        image.node = staging.extract(it);
    }

    // All allocating inserts precede the handle transfer. Remove any
    // partially inserted indexes on failure; old groups and routes survive.
    void PrepareCheckpointIndexes(Generation& gen, TenantState& tenant,
                                  const ObjectRecord& r,
                                  const std::string& scoped, bool processing) {
        const auto group = r.group_id.empty()
                               ? std::string{}
                               : r.tenant_id.MakeScopedKey(r.group_id);
        auto shared = LockShared(!group.empty());
        bool process_added = false, group_added = false, member_added = false;
        bool lease_added = false;
        try {
            if (processing)
                process_added = tenant.processing_keys.insert(r.key).second;
            if (group.empty()) return;
            auto [members, added] =
                tenant.group_members.try_emplace(r.group_id);
            group_added = added;
            member_added = members->second.insert(r.key).second;
            lease_added = gen.lease_refresh_groups.insert(group).second;
            gen.group_routes.insert_or_assign(scoped, r.group_id);
        } catch (...) {
            if (lease_added) gen.lease_refresh_groups.erase(group);
            if (member_added) tenant.group_members.at(r.group_id).erase(r.key);
            if (group_added) tenant.group_members.erase(r.group_id);
            if (process_added) tenant.processing_keys.erase(r.key);
            throw;
        }
    }

    void RemoveCheckpointOld(CheckpointImage& image, TenantState* tenant,
                             bool processing, const std::string& scoped)
        NO_THREAD_SAFETY_ANALYSIS {
        if (image.old) {
            auto& r = *image.record;
            for (auto& b : image.old_buffers) {
                b.retired = b.source->release_memory_buffer();
            }
            auto& old_gen = *image.old_gen;
            auto& old_shard = (*old_gen.shards)[image.old_shard];
            auto& old_tenant = old_shard.tenants.at(r.tenant_id);
            auto& old = *image.old;
            if (HasCompletedLocalDiskReplica(old))
                --old_shard.disk_object_count;
            service_.AccountCacheTotalRemoval(old);
            if (&old_tenant != tenant || !processing)
                old_tenant.processing_keys.erase(r.key);
            if (!old.GroupId().empty() &&
                (&old_tenant != tenant || old.GroupId() != r.group_id)) {
                UnregisterGroup(old_gen, old_tenant, r.key, old.GroupId(),
                                scoped, image.old_scoped_group);
            }
            old.ClearPendingSoftPinAction(old_tenant.pending_soft_pin_actions,
                                          r.key);
            old_gen.replicas.fetch_sub(old.CountReplicas(),
                                       std::memory_order_relaxed);
            old_gen.objects.fetch_sub(1, std::memory_order_relaxed);
            old_tenant.metadata.erase(r.key);
            image.old = nullptr;
        }
    }

    template <class Fn>
    static void OnShard(const ParallelRunner* run, size_t shard, Fn&& fn) {
        if (!run) {
            fn();
            return;
        }
        std::vector<std::function<void()>> tasks(shard + 1);
        tasks[shard] = std::forward<Fn>(fn);
        (*run)(std::move(tasks));
    }

    void PublishCheckpointImage(CheckpointImage& image, size_t shard,
                                std::optional<uint32_t> source)
        NO_THREAD_SAFETY_ANALYSIS {
        auto& r = *image.record;
        auto& meta_shard = (*live_->shards)[shard];
        TenantState* tenant = nullptr;
        const bool crosses = image.old && image.old_shard != shard;
        const auto& scoped = image.scoped_key;
        const bool processing = image.node && !image.node.mapped().AllReplicas(
                                                  &Replica::fn_is_completed);
        if (image.node) {
            tenant = &service_.GetOrCreateTenantState(meta_shard, r.tenant_id);
            // insert(node) below must not rehash after old buffers are moved.
            FitObjectMapForInsert(meta_shard, *tenant);
            auto& map = tenant->metadata;
            // Grows it only: reserve() also shrinks (an empty map with the
            // shard's reserved buckets to 11, to grow back with the next
            // inserts); FitObjectMapForInsert shrinks it.
            if (map.size() + 1 > map.bucket_count() * map.max_load_factor() ||
                map.bucket_count() < 8) {
                map.reserve(std::max<size_t>(8, (map.size() + 1) * 2));
            }
        }
        const bool stamp = !image.node || (source && *source != shard);
        std::string stamp_key;
        std::optional<uint32_t> previous;
        if (stamp || source) {
            stamp_key = r.tenant_id.MakeScopedKey(r.key);
            if (stamp) {
                std::lock_guard lock(shared_mutex_);
                auto [it, inserted] = exceptional_sources_.try_emplace(
                    stamp_key, source.value_or(shard));
                if (!inserted) {
                    previous = it->second;
                    it->second = source.value_or(shard);
                }
            }
        }
        if (tenant) {
            try {
                PrepareCheckpointIndexes(*live_, *tenant, r, scoped,
                                         processing);
            } catch (...) {
                if (stamp) {
                    std::lock_guard lock(shared_mutex_);
                    if (previous)
                        exceptional_sources_.at(stamp_key) = *previous;
                    else
                        exceptional_sources_.erase(stamp_key);
                }
                throw;
            }
        }
        if (source && !stamp) {
            std::lock_guard lock(shared_mutex_);
            exceptional_sources_.erase(stamp_key);
        }
        for (auto& plan : image.replicas) {
            if (plan.segment) {
                plan.destination->set_memory_buffer(
                    plan.reuse ? plan.reuse->release_memory_buffer()
                               : std::move(plan.buffer));
            }
        }
        if (!crosses) {
            RemoveCheckpointOld(image, tenant, processing, scoped);
        }
        if (image.node) {
            auto entry = tenant->metadata.insert(std::move(image.node));
            auto& meta = entry.position->second;
            if (HasCompletedLocalDiskReplica(meta))
                ++meta_shard.disk_object_count;
            service_.SyncCacheTotalAccounting(meta);
            live_->objects.fetch_add(1, std::memory_order_relaxed);
            live_->replicas.fetch_add(meta.CountReplicas(),
                                      std::memory_order_relaxed);
        }
        image.published = true;
    }

    void MergeCheckpointBatch(size_t shard, std::vector<ObjectRecord>& records,
                              SimpleHACheckpointServePool& segments,
                              const ParallelRunner* run = nullptr,
                              std::optional<uint32_t> source = std::nullopt) {
        // A chunk should contain unique keys. Flush duplicates separately so
        // every image sees its immediate predecessor rather than a stale slot.
        std::unordered_set<std::string_view> keys;
        for (auto& r : records) {
            if (!keys.insert(r.key).second) {
                for (auto& element : records) {
                    std::vector<ObjectRecord> one;
                    one.push_back(std::move(element));
                    MergeCheckpointBatch(shard, one, segments, run, source);
                }
                return;
            }
        }
        std::vector<CheckpointImage> images;
        images.reserve(records.size());
        std::vector<std::string> claims;
        claims.reserve(records.size());
        struct FinishBatch {
            SimpleHAHotStore& store;
            const std::vector<std::string>& claims;
            const std::vector<CheckpointImage>& images;
            ~FinishBatch() {
                // A later image or settlement may fail after a peer version
                // was published. Promotion must still account for its id.
                uint64_t dropped = 0, missing = 0;
                ReplicaID max_id = 0;
                for (const auto& image : images) {
                    if (!image.published) continue;
                    dropped += image.dropped;
                    missing += image.replicas.empty();
                    max_id = std::max(max_id, image.max_id);
                }
                std::lock_guard lock(store.shared_mutex_);
                store.dropped_replicas_ += dropped;
                store.dropped_objects_ += missing;
                store.max_replica_id_ = std::max(store.max_replica_id_, max_id);
                for (const auto& key : claims)
                    store.preparing_groups_.erase(key);
            }
        } finish{*this, claims, images};
        {
            std::lock_guard lock(shared_mutex_);
            for (auto& r : records) {
                if (r.group_id.empty()) {
                    plain_seen_[service_.getShardIndex(r.tenant_id, r.key)] =
                        true;
                }
                if (!run && !source &&
                    (!crossing_.empty() ||
                     !AdmitCheckpointRecord(shard, r, claims))) {
                    crossing_.emplace_back(shard, std::move(r));
                    continue;
                }
                images.emplace_back(r);
            }
        }
        // The actions refer only to private buffers and stable segment
        // descriptors. A segment lane never looks into a shard's metadata.
        using PlanLanes = std::vector<std::vector<CheckpointReplica*>>;
        PlanLanes allocs(segments.threads());
        struct Settlement {
            CheckpointImage* image;
            Buffer* retired;
            DiskChange* disk;
        };
        std::vector<std::vector<Settlement>> settle(segments.threads());
        const auto owner = [&](const UUID& id) {
            return boost::hash<UUID>{}(id) % segments.threads();
        };
        for (auto& image : images) {
            size_t old_shard = shard;
            if (run) {
                for (Generation* gen : Generations()) {
                    if (auto old = Find(*gen, image.record->tenant_id,
                                        image.record->key)) {
                        old_shard = old->shard;
                        break;
                    }
                }
            }
            OnShard(run, old_shard, [&] {
                PrepareCheckpointImage(image, shard, run != nullptr);
            });
            for (auto& plan : image.replicas) {
                if (plan.segment && !plan.reuse) {
                    allocs[owner(plan.segment->segment.id)].push_back(&plan);
                }
            }
            for (auto& old : image.old_buffers) {
                if (!old.reused && old.segment) {
                    settle[owner(old.segment->segment.id)].push_back(
                        {&image, &old.retired, nullptr});
                }
            }
            for (auto& d : image.disk_changes) {
                settle[owner(d.disk->client_id)].push_back(
                    {&image, nullptr, &d});
            }
        }
        const auto settle_one = [](Settlement& op) {
            if (op.disk && op.image->published) {
                AddDiskUsage(*op.disk->disk, op.disk->delta);
                op.disk = nullptr;
            }
            if (op.retired) op.retired->reset();
        };
        try {
            RunSegmentBatch(segments, allocs, [](CheckpointReplica* plan) {
                const auto& w =
                    plan->descriptor->get_memory_descriptor().buffer_descriptor;
                plan->buffer = plan->segment->allocator->allocateAt(
                    w.buffer_address_, w.size_);
            });
            MergeContext outcomes;
            MetadataMap staging;
            for (auto& image : images)
                StageCheckpointNode(image, staging, outcomes);
            {
                // A stale placement is harmless if a later row fails to
                // publish: PlaceholderReplica revalidates key, id, allocator,
                // address and size.
                std::lock_guard lock(shared_mutex_);
                for (auto& [id, placement] : outcomes.placements) {
                    AddPending(id, std::move(placement));
                }
            }
            OnShard(run, shard, [&] {
                for (auto& image : images)
                    PublishCheckpointImage(image, shard, source);
            });
            // Cross-shard publication runs during the exclusive rendezvous.
            // The old owner removes its version only after the new owner has
            // installed the replacement (or the authoritative empty image).
            for (auto& image : images) {
                if (!image.old || image.old_shard == shard) continue;
                auto remove = [&] {
                    RemoveCheckpointOld(image, nullptr, false,
                                        image.scoped_key);
                };
                try {
                    OnShard(run, image.old_shard, remove);
                } catch (...) {
                    // Admission failed before the old lane started. The
                    // coordinator already owns both gates and can settle it
                    // synchronously, as on Abort.
                    if (image.old) remove();
                    throw;
                }
            }
            RunSegmentBatch(segments, settle, settle_one);
        } catch (...) {
            // All submitted tasks have replied. Finish releases/usage of
            // rows already committed and return unpublished fresh buffers.
            RunSegmentBatch(segments, settle, settle_one);
            RunSegmentBatch(segments, allocs, [](CheckpointReplica* plan) {
                plan->buffer.reset();
            });
            throw;
        }
    }

    // Writes the post-image `record` into the live records, replacing the
    // object with the same key in either generation (peer wins). With a
    // `context` (shards written at once) what crosses shards goes there
    // instead of being applied. `shard` is the record's shard when the
    // caller knows its key has no version in another shard (a replay's
    // pre-scan): the old version is then looked up without the routes.
    void Upsert(ObjectRecord record, MergeContext* context = nullptr,
                std::optional<size_t> shard = std::nullopt)
        NO_THREAD_SAFETY_ANALYSIS {
        Generation& gen = *live_;
        uint64_t dropped_replicas = 0;
        // Buffers of the replaced version, by segment, address and size,
        // reused by the replicas that keep their range.
        struct Reusable {
            UUID segment_id;
            uintptr_t address;
            uint64_t size;
            std::unique_ptr<AllocatedBuffer> buffer;
        };
        std::vector<Reusable> reusable;
        std::vector<FreedRange> freed;
        for (Generation* old_gen : Generations()) {
            auto old = shard && old_gen == live_.get()
                           ? FindInShard(*old_gen, *shard, record.tenant_id,
                                         record.key)
                           : Find(*old_gen, record.tenant_id, record.key);
            if (!old) {
                continue;
            }
            old->it->second.VisitReplicas(
                [](const Replica& replica) {
                    return replica.is_memory_replica();
                },
                [&](Replica& replica) {
                    auto* buffer = replica.memory_buffer();
                    if (buffer == nullptr) {
                        return;
                    }
                    const auto address =
                        reinterpret_cast<uintptr_t>(buffer->data());
                    const HotSegment* segment = gen.SegmentFor(
                        buffer->get_descriptor().transport_endpoint_, address,
                        buffer->size());
                    if (segment != nullptr &&
                        buffer->belongsTo(segment->allocator.get())) {
                        reusable.push_back({segment->segment.id, address,
                                            buffer->size(),
                                            replica.release_memory_buffer()});
                    }
                });
            Erase(*old_gen, record.tenant_id, *old, &freed);
            break;
        }

        // Plan the replicas in record order; take reusable buffers first so
        // that the buffers left free their ranges before any placement.
        std::vector<Planned> planned;
        planned.reserve(record.replicas.size());
        for (const auto& descriptor : record.replicas) {
            if (!IsRestorableStatus(descriptor.status)) {
                continue;
            }
            Planned plan;
            if (!PlanReplica(record, descriptor, plan)) {
                ++dropped_replicas;
                continue;
            }
            if (plan.segment) {
                const auto& wanted =
                    descriptor.get_memory_descriptor().buffer_descriptor;
                for (auto& candidate : reusable) {
                    if (candidate.buffer &&
                        candidate.segment_id == plan.segment->segment.id &&
                        candidate.address == wanted.buffer_address_ &&
                        candidate.size == wanted.size_) {
                        plan.buffer = std::move(candidate.buffer);
                        break;
                    }
                }
            }
            planned.push_back(std::move(plan));
        }
        for (const auto& left : reusable) {
            if (left.buffer) {
                const auto& hot = gen.memory_segments.at(left.segment_id);
                freed.push_back({left.segment_id, left.address,
                                 left.address + Span(hot, left.size)});
            }
        }
        reusable.clear();

        std::vector<Replica> replicas;
        replicas.reserve(planned.size());
        std::vector<std::pair<UUID, PendingPlacement>> placements;
        ReplicaID max_replica_id = 0;
        for (auto& plan : planned) {
            const auto& descriptor = *plan.descriptor;
            std::optional<Replica> replica;
            if (descriptor.is_memory_replica()) {
                const auto& wanted =
                    descriptor.get_memory_descriptor().buffer_descriptor;
                if (!plan.buffer) {
                    plan.buffer = plan.segment->allocator->allocateAt(
                        wanted.buffer_address_, wanted.size_);
                }
                if (!plan.buffer) {
                    plan.buffer = std::make_unique<AllocatedBuffer>(
                        plan.segment->placeholder, wanted);
                    placements.push_back(
                        {plan.segment->segment.id,
                         {record.tenant_id, record.key, descriptor.id,
                          wanted.buffer_address_, wanted.size_,
                          Span(*plan.segment, wanted.size_)}});
                }
                replica.emplace(std::move(plan.buffer), descriptor.status);
            } else if (descriptor.is_local_disk_replica()) {
                const auto& local = descriptor.get_local_disk_descriptor();
                replica.emplace(Replica::MakeLocalDisk(
                    local.client_id, local.transport_endpoint,
                    descriptor.status, local.disk_loc));
                AddDiskUsage(gen.local_disks.at(local.client_id),
                             static_cast<int64_t>(local.object_size));
            } else {
                const auto& disk = descriptor.get_disk_descriptor();
                replica.emplace(disk.file_path, disk.object_size,
                                descriptor.status);
            }
            // Keep the leader's replica id so ids held by clients stay valid.
            replica->id_ = descriptor.id;
            max_replica_id = std::max(max_replica_id, descriptor.id);
            replicas.push_back(std::move(*replica));
        }
        // Applies (or, in a concurrent merge, queues) the tallies and the
        // work that may reach other shards.
        const auto finish = [&](bool dropped_object) {
            if (context != nullptr) {
                context->dropped_replicas += dropped_replicas;
                context->dropped_objects += dropped_object ? 1 : 0;
                context->max_replica_id =
                    std::max(context->max_replica_id, max_replica_id);
                for (auto& placement : placements) {
                    context->placements.push_back(std::move(placement));
                }
                context->freed.insert(context->freed.end(), freed.begin(),
                                      freed.end());
                return;
            }
            dropped_replicas_ += dropped_replicas;
            dropped_objects_ += dropped_object ? 1 : 0;
            max_replica_id_ = std::max(max_replica_id_, max_replica_id);
            for (auto& [segment_id, placement] : placements) {
                AddPending(segment_id, std::move(placement));
            }
            RetryRanges(freed);
        };
        if (replicas.empty()) {
            finish(/*dropped_object=*/true);
            return;
        }

        const size_t shard_index =
            shard ? *shard
                  : ShardOf(record.tenant_id, record.key, record.group_id);
        MetadataShard& metadata_shard = (*gen.shards)[shard_index];
        TenantState& tenant =
            service_.GetOrCreateTenantState(metadata_shard, record.tenant_id);
        const size_t replica_count = replicas.size();
        FitObjectMapForInsert(metadata_shard, tenant);
        auto [entry, inserted] = tenant.metadata.emplace(
            std::piecewise_construct, std::forward_as_tuple(record.key),
            std::forward_as_tuple(record.client_id, record.put_start_time,
                                  record.size, std::move(replicas),
                                  std::nullopt, record.hard_pinned,
                                  record.data_type, record.group_id));
        if (!inserted) {
            // Unreachable: the old version was erased above.
            LOG(ERROR) << "simple_ha: hot standby kept a duplicate object, key="
                       << record.key;
            placements.clear();
            finish(/*dropped_object=*/true);
            return;
        }
        auto& metadata = entry->second;
        metadata.SetObjectChecksum(record.object_checksum);
        RegisterGroup(gen, tenant, record.tenant_id, record.key,
                      record.group_id);
        // An unfinished write is cleaned up by the put-start timeout once
        // this node serves, unless its writer completes it.
        if (!metadata.AllReplicas(&Replica::fn_is_completed)) {
            tenant.processing_keys.insert(record.key);
        }
        if (HasCompletedLocalDiskReplica(metadata)) {
            ++metadata_shard.disk_object_count;
        }
        service_.SyncCacheTotalAccounting(metadata);
        gen.replicas.fetch_add(replica_count, std::memory_order_relaxed);
        gen.objects.fetch_add(1, std::memory_order_relaxed);
        finish(/*dropped_object=*/false);
    }

    void PutSegment(SegmentRecord record, bool checkpoint = false) {
        Generation& gen = *live_;
        switch (record.kind) {
            case SegmentKind::kMemory: {
                if (record.protocol == "cxl") {
                    gen.other_segments.insert_or_assign(record.id,
                                                        std::move(record));
                    return;
                }
                if (gen.memory_segments.contains(record.id)) {
                    // The same mount again (remount); the allocator stays.
                    return;
                }
                if (merging_) {
                    auto aside = local_->memory_segments.find(record.id);
                    if (aside != local_->memory_segments.end()) {
                        local_->RemoveEndpoint(aside->second);
                        auto hot = std::move(aside->second);
                        local_->memory_segments.erase(aside);
                        gen.AddEndpoint(hot);
                        gen.memory_segments.emplace(record.id, std::move(hot));
                        return;
                    }
                }
                HotSegment hot;
                hot.segment.id = record.id;
                hot.segment.name = record.name;
                hot.segment.base = record.base;
                hot.segment.size = record.size;
                hot.segment.te_endpoint = record.te_endpoint;
                hot.segment.protocol = record.protocol;
                hot.segment.host_id = record.host_id;
                hot.client_id = record.client_id;
                hot.allocator = std::make_shared<OffsetBufferAllocator>(
                    record.name, record.base, record.size, record.te_endpoint);
                // A mirror, not the serving state: leave the allocated-bytes
                // metrics to the leader.
                hot.allocator->SetReportMetrics(false);
                if (checkpoint)
                    hot.allocator->getOffsetAllocator()
                        ->SetCheckpointIndexFallback(true);
                hot.allocator->EnableFreeRegionIndex(true);
                hot.placeholder = std::make_shared<DummyBufferAllocator>(
                    record.name, record.te_endpoint);
                gen.AddEndpoint(hot);
                gen.memory_segments.emplace(record.id, std::move(hot));
                return;
            }
            case SegmentKind::kLocalDisk: {
                // A local disk registration is identified by its client.
                const UUID client_id = record.client_id;
                auto disk = gen.local_disks.find(client_id);
                if (disk == gen.local_disks.end() && merging_) {
                    auto aside = local_->local_disks.find(client_id);
                    if (aside != local_->local_disks.end()) {
                        disk = gen.local_disks.emplace(client_id, aside->second)
                                   .first;
                        local_->local_disks.erase(aside);
                    }
                }
                if (disk == gen.local_disks.end()) {
                    disk = gen.local_disks.emplace(client_id, HotLocalDisk{})
                               .first;
                    disk->second.client_id = client_id;
                }
                disk->second.capacity = record.size;
                disk->second.enable_offloading = record.enable_offloading;
                return;
            }
            case SegmentKind::kNoF:
                gen.other_segments.insert_or_assign(record.id,
                                                    std::move(record));
                return;
        }
    }

    // Erases the object of `key` from whichever generation holds it. With a
    // `context` the ranges its buffers free are queued there instead of
    // retried at once; `shard`, when known, is the key's shard (Upsert()).
    bool EraseKey(const TenantId& tenant_id, const std::string& key,
                  MergeContext* context,
                  std::optional<size_t> shard = std::nullopt)
        NO_THREAD_SAFETY_ANALYSIS {
        for (Generation* gen : Generations()) {
            auto location = shard && gen == live_.get()
                                ? FindInShard(*gen, *shard, tenant_id, key)
                                : Find(*gen, tenant_id, key);
            if (location) {
                if (context != nullptr) {
                    Erase(*gen, tenant_id, *location, &context->freed);
                    return true;
                }
                std::vector<FreedRange> freed;
                Erase(*gen, tenant_id, *location, &freed);
                RetryRanges(freed);
                return true;
            }
        }
        return false;
    }

    void ApplySerially(std::vector<ha::simple_ha::ObjectWrite>& writes,
                       size_t begin, size_t end) NO_THREAD_SAFETY_ANALYSIS {
        for (size_t i = begin; i < end; ++i) {
            auto& write = writes[i];
            if (write.erase) {
                EraseKey(write.record.tenant_id, write.record.key, nullptr);
            } else {
                Upsert(std::move(write.record));
            }
        }
    }

    // The shard of each write, as the batch's earlier writes leave the group
    // routes: a DEL carries no group, so its shard is the route its key has
    // at that point of the batch. `crossing` marks a SET whose key already
    // lives in another shard (its group changed).
    void TagShards(const std::vector<ha::simple_ha::ObjectWrite>& writes,
                   std::vector<uint32_t>& shards, std::vector<bool>& crossing)
        const NO_THREAD_SAFETY_ANALYSIS {
        const Generation& gen = *live_;
        // Scoped key -> the group it routes to after the batch's writes so
        // far ("" = none) and whether the key exists. Only keys that had or
        // got a group are kept.
        struct Route {
            std::string group;
            bool exists{false};
        };
        std::unordered_map<std::string, Route> batch_routes;
        for (size_t i = 0; i < writes.size(); ++i) {
            const auto& record = writes[i].record;
            if (gen.group_routes.empty() && batch_routes.empty() &&
                record.group_id.empty()) {
                shards[i] = static_cast<uint32_t>(
                    ShardOf(record.tenant_id, record.key, {}));
                continue;
            }
            const std::string scoped =
                record.tenant_id.MakeScopedKey(record.key);
            Route old;
            bool known = false;
            if (const auto it = batch_routes.find(scoped);
                it != batch_routes.end()) {
                old = it->second;
                known = true;
            } else if (const auto route = gen.group_routes.find(scoped);
                       route != gen.group_routes.end()) {
                old.group = route->second;
            }
            const size_t old_shard =
                ShardOf(record.tenant_id, record.key, old.group);
            if (writes[i].erase) {
                shards[i] = static_cast<uint32_t>(old_shard);
                if (known || !old.group.empty()) {
                    batch_routes[scoped] = Route{};
                }
                continue;
            }
            const size_t new_shard =
                ShardOf(record.tenant_id, record.key, record.group_id);
            shards[i] = static_cast<uint32_t>(new_shard);
            if (new_shard != old_shard) {
                const bool exists =
                    known ? old.exists
                          : ExistsInShard(gen, old_shard, record.tenant_id,
                                          record.key);
                crossing[i] = exists;
            }
            if (known || !old.group.empty() || !record.group_id.empty()) {
                batch_routes[scoped] = Route{record.group_id, true};
            }
        }
    }

    bool ExistsInShard(const Generation& gen, size_t shard,
                       const TenantId& tenant_id,
                       const std::string& key) const NO_THREAD_SAFETY_ANALYSIS {
        return FindInShard(const_cast<Generation&>(gen), shard, tenant_id, key)
            .has_value();
    }

    // Applies writes [begin, end) on the replay runner, one task per
    // partition of the shards, then what the tasks queued.
    void ApplyInParallel(std::vector<ha::simple_ha::ObjectWrite>& writes,
                         const std::vector<uint32_t>& shards, size_t begin,
                         size_t end) NO_THREAD_SAFETY_ANALYSIS {
        if (end - begin < kParallelApplyMinWrites) {
            ApplySerially(writes, begin, end);
            return;
        }
        std::vector<std::vector<size_t>> owned(kApplyPartitions);
        for (auto& list : owned) {
            list.reserve((end - begin) / kApplyPartitions * 2 + 1);
        }
        for (size_t i = begin; i < end; ++i) {
            owned[shards[i] % kApplyPartitions].push_back(i);
        }
        std::vector<MergeContext> contexts(kApplyPartitions);
        std::vector<std::function<void()>> tasks;
        tasks.reserve(kApplyPartitions);
        for (size_t part = 0; part < kApplyPartitions; ++part) {
            if (owned[part].empty()) {
                continue;
            }
            tasks.emplace_back([this, &writes, &shards, &owned, &contexts,
                                part]() NO_THREAD_SAFETY_ANALYSIS {
                MergeContext& context = contexts[part];
                for (const size_t i : owned[part]) {
                    auto& write = writes[i];
                    if (write.erase) {
                        EraseKey(write.record.tenant_id, write.record.key,
                                 &context, shards[i]);
                    } else {
                        Upsert(std::move(write.record), &context, shards[i]);
                    }
                }
            });
        }
        // Only this thread writes parallel_; the runner orders the write
        // before the tasks and their end before the reset. A task that
        // threw leaves its partition short: what the others did is folded
        // in, then the exception goes up, so the batch is not marked applied
        // and its puller applies it again (the writes are post-images).
        parallel_ = true;
        std::exception_ptr failure;
        try {
            replay_runner_(std::move(tasks));
        } catch (...) {
            failure = std::current_exception();
        }
        parallel_ = false;
        // Every placement waits before any freed range is retried: a range
        // one task freed may be what another task's placement waits for.
        for (auto& context : contexts) {
            dropped_replicas_ += context.dropped_replicas;
            dropped_objects_ += context.dropped_objects;
            max_replica_id_ = std::max(max_replica_id_, context.max_replica_id);
            for (auto& [segment_id, placement] : context.placements) {
                AddPending(segment_id, std::move(placement));
            }
        }
        for (const auto& context : contexts) {
            RetryRanges(context.freed);
        }
        if (failure) {
            std::rethrow_exception(failure);
        }
    }

    // UNMOUNT: drops the segment and the replicas on it, as the leader does
    // (allocator released, stale handles swept). False if `gen` lacks it.
    bool Unmount(Generation& gen,
                 const UUID& segment_id) NO_THREAD_SAFETY_ANALYSIS {
        const auto sweep_memory = [&] {
            gen.memory_sweep_unfinished = true;
            SweepReplicas(gen, [](const Replica& replica) {
                return replica.is_memory_replica() &&
                       replica.has_invalid_mem_handle();
            });
            gen.memory_sweep_unfinished = false;
        };
        if (gen.memory_sweep_unfinished) {
            sweep_memory();
        }
        if (auto hot = gen.memory_segments.find(segment_id);
            hot != gen.memory_segments.end()) {
            gen.RemoveEndpoint(hot->second);
            // The replicas' buffers lose their allocator: their handles turn
            // invalid, as on the leader after PrepareUnmountSegment.
            gen.memory_segments.erase(hot);
            pending_.erase(segment_id);
            sweep_memory();
            return true;
        }
        if (auto disk = gen.local_disks.find(segment_id);
            disk != gen.local_disks.end()) {
            // Dropped once swept: a sweep that throws leaves the disk, and
            // the UNMOUNT, applied again, sweeps it again.
            SweepReplicas(gen, [&](const Replica& replica) {
                return replica.is_local_disk_replica() &&
                       *replica.get_local_disk_client_id() == segment_id;
            });
            gen.local_disks.erase(segment_id);
            return true;
        }
        return gen.other_segments.erase(segment_id) > 0;
    }

    // Removes the replicas `stale` matches from every object of `gen`,
    // erasing objects left without a valid replica. An object's shard is
    // fixed by its key, not by its segment, so a segment's replicas are
    // spread over every shard and the sweep scans them all. With a
    // `replay_runner_` the shards are swept at once, as in a concurrent
    // shard merge: what crosses shards (the local disk usage, the group
    // routes) is taken under shared_mutex_; the rest of a shard is its own.
    template <typename Pred>
    void SweepReplicas(Generation& gen, Pred stale) NO_THREAD_SAFETY_ANALYSIS {
        if (!replay_runner_ || parallel_) {
            for (size_t shard_index = 0; shard_index < kNumShards;
                 ++shard_index) {
                SweepShard(gen, shard_index, stale);
            }
            return;
        }
        // Only this thread writes parallel_; the runner orders the write
        // before the tasks and their end before the reset.
        parallel_ = true;
        std::vector<std::function<void()>> tasks;
        tasks.reserve(kNumShards);
        for (size_t shard_index = 0; shard_index < kNumShards; ++shard_index) {
            tasks.emplace_back([this, &gen, &stale, shard_index] {
                SweepShard(gen, shard_index, stale);
            });
        }
        // A shard whose sweep threw keeps stale replicas: the exception goes
        // up, as from the serial sweep, so an UNMOUNT replay is applied
        // again rather than marked applied.
        try {
            replay_runner_(std::move(tasks));
        } catch (...) {
            parallel_ = false;
            throw;
        }
        parallel_ = false;
    }

    // SweepReplicas() for one shard.
    template <typename Pred>
    void SweepShard(Generation& gen, size_t shard_index,
                    const Pred& stale) NO_THREAD_SAFETY_ANALYSIS {
        auto& shard = (*gen.shards)[shard_index];
        for (auto& [tenant_id, tenant] : shard.tenants) {
            for (auto it = tenant.metadata.begin();
                 it != tenant.metadata.end();) {
                auto& metadata = it->second;
                if (!metadata.HasReplica(stale)) {
                    ++it;
                    continue;
                }
                const bool had_disk = HasCompletedLocalDiskReplica(metadata);
                const auto removed = metadata.PopReplicas(stale);
                gen.replicas.fetch_sub(removed.size(),
                                       std::memory_order_relaxed);
                for (const auto& replica : removed) {
                    if (!replica.is_local_disk_replica()) {
                        continue;
                    }
                    const auto disk = gen.local_disks.find(
                        *replica.get_local_disk_client_id());
                    if (disk != gen.local_disks.end()) {
                        AddDiskUsage(disk->second,
                                     -static_cast<int64_t>(metadata.size));
                    }
                }
                if (had_disk && !HasCompletedLocalDiskReplica(metadata)) {
                    --shard.disk_object_count;
                }
                if (metadata.CountReplicas() == 0 || !metadata.IsValid()) {
                    auto next = std::next(it);
                    Erase(gen, tenant_id, Location{shard_index, &tenant, it});
                    it = next;
                    continue;
                }
                service_.SyncCacheTotalAccounting(metadata);
                if (metadata.AllReplicas(&Replica::fn_is_completed)) {
                    tenant.processing_keys.erase(it->first);
                }
                ++it;
            }
        }
    }

    // The region a buffer of `size` occupies in the segment's allocator.
    static uint64_t Span(const HotSegment& hot, uint64_t size) {
        const uint64_t span =
            hot.allocator->getOffsetAllocator()->normalizedAllocationSize(size);
        return span == 0 ? size : span;
    }

    // The regions the live buffers of `metadata` occupy.
    void CollectFreed(const ObjectMetadata& metadata,
                      std::vector<FreedRange>& out) const {
        for (const auto& replica : metadata.GetAllReplicas()) {
            if (!replica.is_memory_replica()) {
                continue;
            }
            const auto* buffer = replica.memory_buffer();
            if (buffer == nullptr) {
                continue;
            }
            const auto address = reinterpret_cast<uintptr_t>(buffer->data());
            const HotSegment* hot =
                live_->SegmentFor(buffer->get_descriptor().transport_endpoint_,
                                  address, buffer->size());
            if (hot != nullptr && buffer->belongsTo(hot->allocator.get())) {
                out.push_back({hot->segment.id, address,
                               address + Span(*hot, buffer->size())});
            }
        }
    }

    void AddPending(const UUID& segment_id, PendingPlacement placement) {
        auto& segment = pending_[segment_id];
        segment.max_span = std::max(segment.max_span, placement.span);
        const uintptr_t address = placement.address;
        segment.by_address.emplace(address, std::move(placement));
    }

    size_t PendingCount() const {
        size_t count = 0;
        for (const auto& [segment_id, segment] : pending_) {
            count += segment.by_address.size();
        }
        return count;
    }

    static void RunShards(const ParallelRunner& run,
                          std::vector<std::function<void()>> jobs) {
        if (run) {
            run(std::move(jobs));
        } else {
            for (auto& job : jobs)
                if (job) job();
        }
    }

    void RetryCheckpointPending(const ParallelRunner& run) {
        if (pending_.empty()) return;
        struct Waiting {
            const HotSegment* segment;
            PendingPlacement* placement;
            Replica* replica{nullptr};
            Buffer buffer;
        };
        std::vector<std::vector<Waiting>> shards(kNumShards);
        for (auto& [id, segment] : pending_) {
            const auto hot = live_->memory_segments.find(id);
            for (auto& [address, p] : segment.by_address) {
                if (p.settled) continue;
                if (hot == live_->memory_segments.end()) {
                    p.settled = true;
                    continue;
                }
                auto group =
                    live_->group_routes.find(p.tenant_id.MakeScopedKey(p.key));
                const size_t shard =
                    group == live_->group_routes.end()
                        ? service_.getShardIndex(p.tenant_id, p.key)
                        : service_.getShardIndex(group->second);
                shards[shard].push_back({&hot->second, &p, nullptr, {}});
            }
        }
        auto& pool = *segment_pool_;
        std::vector<std::function<void()>> jobs(kNumShards);
        for (size_t shard = 0; shard < kNumShards; ++shard) {
            if (shards[shard].empty()) continue;
            jobs[shard] = [&, shard] {
                // Limit the working set, even if many keys await the same
                // range.
                auto& entries = shards[shard];
                for (size_t first = 0; first < entries.size(); first += 256) {
                    std::vector<std::vector<Waiting*>> lanes(pool.threads());
                    const size_t last = std::min(entries.size(), first + 256);
                    for (size_t i = first; i < last; ++i) {
                        auto& w = entries[i];
                        w.replica = PlaceholderReplica(*live_, *w.segment,
                                                       *w.placement);
                        if (!w.replica) {
                            w.placement->settled = true;
                            continue;
                        }
                        const size_t lane =
                            boost::hash<UUID>{}(w.segment->segment.id) %
                            pool.threads();
                        lanes[lane].push_back(&w);
                    }
                    RunSegmentBatch(pool, lanes, [](Waiting* w) {
                        w->buffer = w->segment->allocator->allocateAt(
                            w->placement->address, w->placement->size);
                    });
                    for (size_t i = first; i < last; ++i) {
                        auto& w = entries[i];
                        if (w.buffer) {
                            w.replica->replace_memory_buffer(
                                std::move(w.buffer));
                            w.placement->settled = true;
                        }
                    }
                }
            };
        }
        RunShards(run, std::move(jobs));
        for (auto it = pending_.begin(); it != pending_.end();) {
            std::erase_if(it->second.by_address, [](const auto& entry) {
                return entry.second.settled;
            });
            if (it->second.by_address.empty())
                it = pending_.erase(it);
            else
                ++it;
        }
    }

    template <class Map>
    static void DropResidualSegments(Map& directory,
                                     SimpleHACheckpointServePool& pool) {
        if (directory.empty()) return;
        using Node = typename Map::node_type;
        std::vector<std::vector<Node>> lanes(pool.threads());
        std::vector<size_t> counts(pool.threads());
        auto lane_for = [&](const UUID& id) {
            return boost::hash<UUID>{}(id) % pool.threads();
        };
        for (const auto& [id, segment] : directory) ++counts[lane_for(id)];
        for (size_t i = 0; i < lanes.size(); ++i) lanes[i].reserve(counts[i]);
        while (!directory.empty()) {
            auto it = directory.begin();
            lanes[lane_for(it->first)].push_back(directory.extract(it));
        }
        try {
            RunSegmentBatch(pool, lanes, [](Node& node) { node = Node{}; });
        } catch (...) {
            // The map kept its buckets. Restore the nodes not yet destroyed
            // so the forward cleanup can visit them again.
            for (auto& lane : lanes) {
                for (Node& node : lane) {
                    if (node) directory.insert(std::move(node));
                }
            }
            throw;
        }
    }

    // Forward-only, repeatable after MarkMergeInstalled. Failures before a
    // lane takes its handles leave the residual intact; after an acknowledged
    // release, erasing that object's metadata can be retried without another
    // release. Cleared shards are empty on a subsequent invocation.
    void ClearCheckpointResiduals(const ParallelRunner& run)
        NO_THREAD_SAFETY_ANALYSIS {
        auto& gen = *local_;
        auto& pool = *segment_pool_;
        std::vector<std::function<void()>> jobs(kNumShards);
        struct ReturnBuffer {
            Replica* source;
            Buffer handle;
        };
        for (size_t idx = 0; idx < kNumShards; ++idx) {
            if ((*gen.shards)[idx].tenants.empty()) continue;
            jobs[idx] = [&, idx]() NO_THREAD_SAFETY_ANALYSIS {
                auto& shard = (*gen.shards)[idx];
                for (auto& [tenant_id, tenant] : shard.tenants) {
                    while (!tenant.metadata.empty()) {
                        auto first = tenant.metadata.begin(), end = first;
                        std::vector<std::vector<ReturnBuffer>> lanes(
                            pool.threads());
                        size_t objects = 0, replicas = 0;
                        while (end != tenant.metadata.end() && objects < 256 &&
                               replicas < 1024) {
                            auto& meta = end->second;
                            meta.VisitReplicas(
                                Replica::fn_is_memory_replica,
                                [&](Replica& replica) {
                                    auto* b = replica.memory_buffer();
                                    if (b == nullptr) return;
                                    const auto* hot = SegmentOwning(*b);
                                    if (hot) {
                                        auto lane = boost::hash<UUID>{}(
                                                        hot->segment.id) %
                                                    pool.threads();
                                        lanes[lane].push_back({&replica, {}});
                                    }
                                });
                            replicas += meta.CountReplicas();
                            ++objects;
                            ++end;
                        }
                        for (auto& lane : lanes)
                            for (auto& op : lane) {
                                op.handle = op.source->release_memory_buffer();
                            }
                        try {
                            RunSegmentBatch(pool, lanes, [](ReturnBuffer& op) {
                                op.handle.reset();
                            });
                        } catch (...) {
                            for (auto& lane : lanes)
                                for (auto& op : lane) {
                                    if (op.handle)
                                        op.source->set_memory_buffer(
                                            std::move(op.handle));
                                }
                            throw;
                        }
                        for (auto it = first; it != end; ++it) {
                            service_.AccountCacheTotalRemoval(it->second);
                        }
                        tenant.metadata.erase(first, end);
                        gen.objects.fetch_sub(objects,
                                              std::memory_order_relaxed);
                        gen.replicas.fetch_sub(replicas,
                                               std::memory_order_relaxed);
                    }
                }
                shard.tenants.clear();
                shard.disk_object_count = 0;
            };
        }
        RunShards(run, std::move(jobs));
        gen.endpoints.clear();
        DropResidualSegments(gen.memory_segments, pool);
        DropResidualSegments(gen.other_segments, pool);
        DropResidualSegments(gen.local_disks, pool);
        gen.group_routes.clear();
        gen.lease_refresh_groups.clear();
    }

    void RecountCheckpointDisks(const ParallelRunner& run)
        NO_THREAD_SAFETY_ANALYSIS {
        if (live_->local_disks.empty()) return;
        auto& pool = *segment_pool_;
        std::vector<std::unordered_map<HotLocalDisk*, int64_t>> by_shard(
            kNumShards);
        std::vector<std::function<void()>> jobs(kNumShards);
        for (size_t i = 0; i < kNumShards; ++i) {
            if ((*live_->shards)[i].tenants.empty()) continue;
            jobs[i] = [&, i]() NO_THREAD_SAFETY_ANALYSIS {
                for (const auto& [tenant_id, t] : (*live_->shards)[i].tenants) {
                    for (const auto& [key, obj] : t.metadata) {
                        for (const auto& replica : obj.GetAllReplicas()) {
                            if (!replica.is_local_disk_replica()) continue;
                            const auto it = live_->local_disks.find(
                                *replica.get_local_disk_client_id());
                            if (it != live_->local_disks.end()) {
                                by_shard[i][&it->second] +=
                                    static_cast<int64_t>(obj.size);
                            }
                        }
                    }
                }
            };
        }
        RunShards(run, std::move(jobs));
        std::unordered_map<HotLocalDisk*, int64_t> totals;
        for (const auto& counts : by_shard)
            for (const auto& [disk, bytes] : counts) totals[disk] += bytes;
        std::vector<std::vector<DiskChange>> sets(pool.threads());
        for (auto& [id, disk] : live_->local_disks) {
            sets[boost::hash<UUID>{}(id) % pool.threads()].push_back(
                {&disk, totals[&disk]});
        }
        RunSegmentBatch(pool, sets, [](DiskChange& set) {
            set.disk->used_bytes = set.delta;
        });
    }

    // Places the waiting replica if its range is free now. True when the
    // placement is settled: placed, or its replica no longer waits.
    bool TryPlace(const UUID& segment_id, const PendingPlacement& placement) {
        const auto hot = live_->memory_segments.find(segment_id);
        if (hot == live_->memory_segments.end()) {
            return true;
        }
        Replica* replica = PlaceholderReplica(*live_, hot->second, placement);
        if (replica == nullptr) {
            return true;
        }
        auto buffer = hot->second.allocator->allocateAt(placement.address,
                                                        placement.size);
        if (!buffer) {
            return false;
        }
        replica->replace_memory_buffer(std::move(buffer));
        return true;
    }

    void RetryRanges(const std::vector<FreedRange>& freed) {
        for (const auto& range : freed) {
            const auto segment = pending_.find(range.segment_id);
            if (segment == pending_.end()) {
                continue;
            }
            auto& by_address = segment->second.by_address;
            const uintptr_t from = range.begin > segment->second.max_span
                                       ? range.begin - segment->second.max_span
                                       : 0;
            for (auto it = by_address.lower_bound(from);
                 it != by_address.end() && it->first < range.end;) {
                const auto& placement = it->second;
                if (placement.address + placement.span > range.begin &&
                    TryPlace(range.segment_id, placement)) {
                    it = by_address.erase(it);
                } else {
                    ++it;
                }
            }
            if (by_address.empty()) {
                pending_.erase(segment);
            }
        }
    }

    void RetryAllPending() {
        for (auto segment = pending_.begin(); segment != pending_.end();) {
            auto& by_address = segment->second.by_address;
            for (auto it = by_address.begin(); it != by_address.end();) {
                if (TryPlace(segment->first, it->second)) {
                    it = by_address.erase(it);
                } else {
                    ++it;
                }
            }
            if (by_address.empty()) {
                segment = pending_.erase(segment);
            } else {
                ++segment;
            }
        }
    }

    // The replica `placement` is for, if it still holds its placeholder.
    Replica* PlaceholderReplica(Generation& gen, const HotSegment& hot,
                                const PendingPlacement& placement)
        NO_THREAD_SAFETY_ANALYSIS {
        auto location = Find(gen, placement.tenant_id, placement.key);
        if (!location) {
            return nullptr;
        }
        Replica* found = nullptr;
        location->it->second.VisitReplicas(
            [&](const Replica& replica) {
                return replica.id() == placement.replica_id &&
                       replica.is_memory_replica();
            },
            [&](Replica& replica) {
                const auto* buffer = replica.memory_buffer();
                if (buffer != nullptr &&
                    buffer->belongsTo(hot.placeholder.get()) &&
                    reinterpret_cast<uintptr_t>(buffer->data()) ==
                        placement.address &&
                    buffer->size() == placement.size) {
                    found = &replica;
                }
            });
        return found;
    }

    // Puts the local records of a merge back into the live records; a live
    // record wins over a local one with the same key or id.
    void Fold() NO_THREAD_SAFETY_ANALYSIS {
        Generation& gen = *live_;
        Generation& aside = *local_;
        for (auto& [id, hot] : aside.memory_segments) {
            if (gen.memory_segments.contains(id)) {
                continue;
            }
            gen.AddEndpoint(hot);
            gen.memory_segments.emplace(id, std::move(hot));
        }
        for (auto& [id, disk] : aside.local_disks) {
            gen.local_disks.try_emplace(id, disk);
        }
        for (auto& [id, record] : aside.other_segments) {
            gen.other_segments.try_emplace(id, std::move(record));
        }
        aside.memory_segments.clear();
        aside.endpoints.clear();
        aside.local_disks.clear();
        aside.other_segments.clear();

        for (size_t shard_index = 0; shard_index < kNumShards; ++shard_index) {
            auto& from = (*aside.shards)[shard_index];
            auto& to = (*gen.shards)[shard_index];
            for (auto& [tenant_id, from_tenant] : from.tenants) {
                TenantState& to_tenant =
                    service_.GetOrCreateTenantState(to, tenant_id);
                while (!from_tenant.metadata.empty()) {
                    auto node = from_tenant.metadata.extract(
                        from_tenant.metadata.begin());
                    const std::string key = node.key();
                    auto& metadata = node.mapped();
                    const bool completed_disk =
                        HasCompletedLocalDiskReplica(metadata);
                    const size_t replica_count = metadata.CountReplicas();
                    if (to_tenant.metadata.contains(key)) {
                        // The merged version won; this one is dropped with
                        // its accounting.
                        service_.AccountCacheTotalRemoval(metadata);
                        continue;
                    }
                    const bool processing =
                        !metadata.AllReplicas(&Replica::fn_is_completed);
                    const std::string group_id = metadata.GroupId();
                    FitObjectMapForInsert(to, to_tenant);
                    to_tenant.metadata.insert(std::move(node));
                    RegisterGroup(gen, to_tenant, tenant_id, key, group_id);
                    if (processing) {
                        to_tenant.processing_keys.insert(key);
                    }
                    if (completed_disk) {
                        ++to.disk_object_count;
                    }
                    gen.replicas += replica_count;
                    ++gen.objects;
                    RegisterPlaceholders(gen, tenant_id, key);
                }
            }
            from.tenants.clear();
            from.disk_object_count = 0;
        }
        // The local records counted their local disk usage; recount it.
        RecountLocalDiskUsage(gen);
        aside.group_routes.clear();
        aside.lease_refresh_groups.clear();
        aside.objects = 0;
        aside.replicas = 0;
        RetryAllPending();
    }

    void RegisterPlaceholders(Generation& gen, const TenantId& tenant_id,
                              const std::string& key)
        NO_THREAD_SAFETY_ANALYSIS {
        auto location = Find(gen, tenant_id, key);
        if (!location) {
            return;
        }
        location->it->second.VisitReplicas(
            [](const Replica& replica) { return replica.is_memory_replica(); },
            [&](Replica& replica) {
                const auto* buffer = replica.memory_buffer();
                if (buffer == nullptr) {
                    return;
                }
                const auto address =
                    reinterpret_cast<uintptr_t>(buffer->data());
                const HotSegment* hot =
                    gen.SegmentFor(buffer->get_descriptor().transport_endpoint_,
                                   address, buffer->size());
                if (hot != nullptr &&
                    buffer->belongsTo(hot->placeholder.get())) {
                    AddPending(hot->segment.id,
                               {tenant_id, key, replica.id(), address,
                                buffer->size(), Span(*hot, buffer->size())});
                }
            });
    }

    void RecountLocalDiskUsage(Generation& gen) NO_THREAD_SAFETY_ANALYSIS {
        if (gen.local_disks.empty()) {
            // No local disk registration: nothing to count, and a full scan
            // of every object would be the longest step of a large fold.
            return;
        }
        for (auto& [id, disk] : gen.local_disks) {
            disk.used_bytes = 0;
        }
        for (auto& shard : *gen.shards) {
            for (auto& [tenant_id, tenant] : shard.tenants) {
                for (auto& [key, metadata] : tenant.metadata) {
                    for (const auto& replica : metadata.GetAllReplicas()) {
                        if (!replica.is_local_disk_replica()) {
                            continue;
                        }
                        const auto disk = gen.local_disks.find(
                            *replica.get_local_disk_client_id());
                        if (disk != gen.local_disks.end()) {
                            disk->second.used_bytes +=
                                static_cast<int64_t>(metadata.size);
                        }
                    }
                }
            }
        }
    }

    // Destroys every record of `gen`. Each shard's objects (and the buffers
    // they hand back to their allocators, whose locks they take) are
    // destroyed on their own, so `run` may run shards at once: the residual
    // cleanup of a sync passes the checkpoint's sync workers, as ~1e8
    // residual records (the leader started empty) take tens of seconds on
    // one thread.
    void ClearGeneration(Generation& gen,
                         const ha::simple_ha::ParallelRunner& run = {})
        NO_THREAD_SAFETY_ANALYSIS {
        const auto clear_shard =
            [&gen, this](size_t index) NO_THREAD_SAFETY_ANALYSIS {
                auto& shard = (*gen.shards)[index];
                for (auto& [tenant_id, tenant] : shard.tenants) {
                    for (auto& [key, metadata] : tenant.metadata) {
                        service_.AccountCacheTotalRemoval(metadata);
                    }
                }
                shard.tenants.clear();
                shard.disk_object_count = 0;
            };
        if (!run) {
            for (size_t index = 0; index < kNumShards; ++index) {
                clear_shard(index);
            }
        } else {
            std::vector<std::function<void()>> tasks;
            tasks.reserve(kNumShards);
            for (size_t index = 0; index < kNumShards; ++index) {
                tasks.emplace_back(
                    [&clear_shard, index] { clear_shard(index); });
            }
            run(std::move(tasks));
        }
        gen.memory_segments.clear();
        gen.endpoints.clear();
        gen.local_disks.clear();
        gen.other_segments.clear();
        gen.group_routes.clear();
        gen.lease_refresh_groups.clear();
        gen.objects = 0;
        gen.replicas = 0;
    }

    // Settles the placements still waiting at a promotion: the leader may
    // have crashed between releasing a buffer and appending the entry that
    // says so, or the standby promotes in the mixed state. Of two replicas
    // claiming a range the one of the newer write stays, as the leader's
    // allocator only reissued the range after the older one was released.
    // Scans every object, which only happens when placements wait; each
    // replica finds the claims it overlaps through a ClaimIndex, in time
    // logarithmic in the claim count.
    void ResolvePending() NO_THREAD_SAFETY_ANALYSIS;

    MasterService& service_;
    std::unique_ptr<Generation> live_;
    std::unique_ptr<Generation> local_;
    bool merging_{false};
    // True between BeginParallelMerge() and EndParallelMerge(), and during a
    // concurrent UNMOUNT sweep: shards are written at once and take
    // shared_mutex_ for what crosses shards.
    bool parallel_{false};
    // See SetReplayRunner().
    ha::simple_ha::ParallelRunner replay_runner_;
    // A SET / DEL run applied at once is split into this many tasks, each a
    // partition of the shards (shard % partitions). More tasks than threads
    // even out the load; too few writes are not worth the hand-off.
    static constexpr size_t kApplyPartitions = 64;
    static constexpr size_t kParallelApplyMinWrites = 256;
    mutable std::mutex shared_mutex_;
    SimpleHACheckpointServePool* segment_pool_{nullptr};
    bool checkpoint_cleaned_{false};
    std::array<bool, kNumShards> plain_seen_{};
    std::array<bool, kNumShards> local_was_nonempty_{};
    std::unordered_map<std::string, size_t> preparing_groups_;
    // Only filtered post-images and records delivered from another shard
    // lack a live metadata node at their source shard.
    std::unordered_map<std::string, uint32_t> exceptional_sources_;
    std::vector<std::pair<uint32_t, ObjectRecord>> crossing_;
    // Queued by the concurrent shard merges for EndParallelMerge(); guarded
    // by shared_mutex_.
    std::vector<std::pair<UUID, PendingPlacement>> deferred_placements_;
    std::vector<FreedRange> deferred_freed_;
    std::vector<ObjectRecord> deferred_records_;
    std::unordered_map<UUID, SegmentPending, boost::hash<UUID>> pending_;
    ReplicaID max_replica_id_{0};
    // Replicas and objects dropped since the last promotion (NoF, DFS, CXL,
    // unknown segment, size mismatch), reported by the promotion.
    uint64_t dropped_replicas_{0};
    uint64_t dropped_objects_{0};
};

void MasterService::SimpleHAHotStore::ResolvePending() {
    RetryAllPending();
    if (pending_.empty()) {
        return;
    }
    Generation& gen = *live_;
    LOG(WARNING) << "simple_ha: promotion settles " << PendingCount()
                 << " replica(s) whose range another replica holds";
    // The claims of each segment's allocator.
    std::vector<ClaimIndex> claims;
    claims.reserve(pending_.size());
    for (const auto& [segment_id, segment] : pending_) {
        const auto& hot = gen.memory_segments.at(segment_id);
        auto& index = claims.emplace_back(hot.allocator.get());
        for (const auto& [address, placement] : segment.by_address) {
            if (auto location = Find(gen, placement.tenant_id, placement.key)) {
                index.Add(placement.address, placement.address + placement.span,
                          location->it->second.put_start_time);
            }
        }
        index.Build();
    }

    // A holder older than an overlapping claim loses its replica there.
    uint64_t dropped = 0;
    for (size_t shard_index = 0; shard_index < kNumShards; ++shard_index) {
        auto& shard = (*gen.shards)[shard_index];
        for (auto& [tenant_id, tenant] : shard.tenants) {
            for (auto it = tenant.metadata.begin();
                 it != tenant.metadata.end();) {
                auto& metadata = it->second;
                const auto loses = [&](const Replica& replica) {
                    if (!replica.is_memory_replica()) {
                        return false;
                    }
                    const auto* buffer = replica.memory_buffer();
                    if (buffer == nullptr) {
                        return false;
                    }
                    const auto begin =
                        reinterpret_cast<uintptr_t>(buffer->data());
                    const auto end = begin + buffer->size();
                    // Addresses first: belongsTo() locks a weak_ptr.
                    for (const auto& index : claims) {
                        if (index.MayOverlap(begin, end) &&
                            buffer->belongsTo(index.allocator()) &&
                            index.NewestOverlapping(begin, end) >
                                metadata.put_start_time) {
                            return true;
                        }
                    }
                    return false;
                };
                if (!metadata.HasReplica(loses)) {
                    ++it;
                    continue;
                }
                const bool had_disk = HasCompletedLocalDiskReplica(metadata);
                const auto removed = metadata.PopReplicas(loses);
                dropped += removed.size();
                gen.replicas -= removed.size();
                if (had_disk && !HasCompletedLocalDiskReplica(metadata)) {
                    --shard.disk_object_count;
                }
                if (metadata.CountReplicas() == 0 || !metadata.IsValid()) {
                    auto next = std::next(it);
                    Erase(gen, tenant_id, Location{shard_index, &tenant, it});
                    ++dropped_objects_;
                    it = next;
                    continue;
                }
                service_.SyncCacheTotalAccounting(metadata);
                ++it;
            }
        }
    }

    // Place the claims whose range is free now; a claim younger than its
    // holder loses its replica.
    RetryAllPending();
    for (const auto& [segment_id, segment] : pending_) {
        for (const auto& [address, placement] : segment.by_address) {
            auto location = Find(gen, placement.tenant_id, placement.key);
            if (!location) {
                continue;
            }
            auto& metadata = location->it->second;
            const auto removed =
                metadata.PopReplicas([&](const Replica& replica) {
                    return replica.id() == placement.replica_id;
                });
            dropped += removed.size();
            gen.replicas -= removed.size();
            if (metadata.CountReplicas() == 0 || !metadata.IsValid()) {
                Erase(gen, placement.tenant_id, *location);
                ++dropped_objects_;
            } else {
                service_.SyncCacheTotalAccounting(metadata);
            }
        }
    }
    pending_.clear();
    dropped_replicas_ += dropped;
}

SimpleHARestoreStats MasterService::SimpleHAHotStore::MoveIntoServing() {
    SimpleHARestoreStats stats;
    // Each step's duration goes to a gauge (design note 12P12D): a restore
    // of 1e8 objects shows which step grows with them.
    auto& metrics = ha::simple_ha::SimpleHAMetrics::instance();
    const ha::simple_ha::StageTimer restore_timer;
    ha::simple_ha::StageTimer step_timer;
    if (merging_) {
        Fold();
        merging_ = false;
    }
    ResolvePending();
    metrics.promotion_last_resolve_ms.update(step_timer.ElapsedMs());
    step_timer.Restart();
    Generation& gen = *live_;
    std::unordered_set<UUID, boost::hash<UUID>> clients;

    // Memory segments: mount each one, then hand it the allocator that
    // already holds every live buffer.
    std::vector<UUID> unmountable;
    {
        ScopedSegmentAccess segment_access =
            service_.segment_manager_.getSegmentAccess();
        for (auto& [id, hot] : gen.memory_segments) {
            const ErrorCode err =
                segment_access.MountSegment(hot.segment, hot.client_id);
            auto fresh = segment_access.GetAllocator(id);
            if (err != ErrorCode::OK || !fresh ||
                !segment_access.ReplaceAllocators(
                    {{id, fresh, hot.allocator}})) {
                LOG(ERROR) << "simple_ha: promotion could not mount segment="
                           << hot.segment.name << ", error=" << toString(err);
                unmountable.push_back(id);
                continue;
            }
            hot.allocator->EnableFreeRegionIndex(false);
            hot.allocator->SetReportMetrics(true);
            ++stats.memory_segments;
            clients.insert(hot.client_id);
            if (!hot.segment.host_id.empty()) {
                service_.client_host_id_[hot.client_id] = hot.segment.host_id;
            }
        }
    }
    for (const auto& id : unmountable) {
        ++stats.dropped_segments;
        Unmount(gen, id);
    }
    stats.dropped_segments += gen.other_segments.size();
    metrics.promotion_last_mount_ms.update(step_timer.ElapsedMs());
    step_timer.Restart();
    // The owners of a memory segment, live or down less than their TTL: an
    // expired client's segments went with their UNMOUNT entries.
    const std::unordered_set<UUID, boost::hash<UUID>> memory_owners = clients;

    // Objects: the shards trade places with the (empty) serving shards.
    for (size_t shard_index = 0; shard_index < kNumShards; ++shard_index) {
        MetadataShardAccessorRW shard(&service_, shard_index);
        std::swap(shard->tenants, (*gen.shards)[shard_index].tenants);
        std::swap(shard->disk_object_count,
                  (*gen.shards)[shard_index].disk_object_count);
    }
    {
        std::unique_lock<std::shared_mutex> lock(service_.group_routing_mutex_);
        std::swap(service_.object_group_ids_, gen.group_routes);
        std::swap(service_.groups_needing_lease_refresh_,
                  gen.lease_refresh_groups);
    }
    stats.objects = gen.objects;
    stats.replicas = gen.replicas;

    // Local disk registrations, with the usage of their replicas.
    for (const auto& [client_id, disk] : gen.local_disks) {
        const ErrorCode err = service_.enable_offload_
                                  ? service_.local_ssd_manager_.RegisterClient(
                                        client_id, disk.enable_offloading)
                                  : ErrorCode::UNABLE_OFFLOAD;
        if (err != ErrorCode::OK && err != ErrorCode::SEGMENT_ALREADY_EXISTS) {
            LOG(ERROR) << "simple_ha: promotion dropped local disk segment"
                       << ", client_id=" << client_id
                       << ", error=" << toString(err);
            ++stats.dropped_segments;
            continue;
        }
        if (disk.capacity > 0) {
            auto change = service_.local_ssd_manager_.ReportCapacity(
                client_id, static_cast<int64_t>(disk.capacity));
            if (change && change->current_bytes != change->previous_bytes) {
                if (change->previous_bytes > 0) {
                    MasterMetricManager::instance().dec_total_file_capacity(
                        change->previous_bytes);
                }
                if (change->current_bytes > 0) {
                    MasterMetricManager::instance().inc_total_file_capacity(
                        change->current_bytes);
                }
            }
        }
        if (disk.used_bytes != 0) {
            service_.local_ssd_manager_.AdjustUsedBytes(client_id,
                                                        disk.used_bytes);
        }
        ++stats.local_disk_segments;
        // client-state.md 3.4: a local disk with no memory segment of its
        // owner is, but in tests, an expired client's, kept at the old
        // leader (its disk has no UNMOUNT entry): expired here too, its
        // delisting timed anew, so that its replicas are neither read nor
        // in the way of a put meanwhile. A live one pings: back at once.
        // With --client_delist_s=0 no expired client keeps its disk.
        if (service_.client_delist_s_ > 0 &&
            !memory_owners.contains(client_id)) {
            service_.MarkClientExpired(
                client_id,
                std::chrono::steady_clock::now() -
                    std::chrono::seconds(service_.client_live_ttl_sec_),
                /*new_instance=*/false);
            ++stats.expired_clients;
            continue;
        }
        clients.insert(client_id);
    }

    // New replicas must not reuse a replicated id.
    const ReplicaID next_free_id = max_replica_id_ + 1;
    ReplicaID next_id = Replica::next_id_.load();
    while (next_id < next_free_id &&
           !Replica::next_id_.compare_exchange_weak(next_id, next_free_id)) {
    }

    // Replicated clients are live: they keep their replicas through
    // stale-handle sweeps, start their liveness TTL now and are asked to
    // remount, which re-publishes their segment descriptors to this leader.
    // A client may reach this leader only once its heartbeat's ping to the
    // old leader times out (a full client RPC timeout when the old leader
    // hangs or its host is gone), so it is not expired before it remounts or
    // the grace period ends.
    service_.simple_ha_restored_client_grace_until_.store(
        (std::chrono::steady_clock::now() +
         std::chrono::milliseconds(
             service_.simple_ha_restored_client_grace_ms_))
            .time_since_epoch()
            .count(),
        std::memory_order_relaxed);
    for (const auto& client_id : clients) {
        service_.ok_client_.insert(client_id);
        service_.simple_ha_pending_remount_clients_.insert(client_id);
        PodUUID pod_client_id{client_id.first, client_id.second};
        if (!service_.client_ping_queue_.push(pod_client_id)) {
            LOG(ERROR) << "simple_ha: promotion could not start the liveness "
                          "TTL of client_id="
                       << client_id << ", error=client_ping_queue_full";
        }
    }
    stats.clients = clients.size();
    MasterMetricManager::instance().set_active_clients(
        static_cast<int64_t>(service_.ok_client_.size()));

    stats.dropped_objects = dropped_objects_;
    stats.dropped_replicas = dropped_replicas_;
    dropped_objects_ = 0;
    dropped_replicas_ = 0;
    // The serving state owns the records now; the allocators live in the
    // segment manager.
    ClearGeneration(gen);
    metrics.promotion_last_move_ms.update(step_timer.ElapsedMs());
    step_timer.Restart();

    if (service_.enable_multi_tenants_) {
        // Rebuilds the quota ledgers from every object (known O(n) step,
        // design note 12).
        try {
            service_.RebuildTenantQuotaUsageFromMetadata();
        } catch (const std::exception& e) {
            LOG(ERROR) << "simple_ha: failed to rebuild tenant quota usage "
                          "after promotion: "
                       << e.what();
        }
    }
    metrics.promotion_last_quota_ms.update(step_timer.ElapsedMs());
    metrics.promotion_last_restore_ms.update(restore_timer.ElapsedMs());
    LOG(INFO) << "simple_ha: promotion restore timing, total_ms="
              << restore_timer.ElapsedMs()
              << ", resolve_ms=" << metrics.promotion_last_resolve_ms.value()
              << ", mount_ms=" << metrics.promotion_last_mount_ms.value()
              << ", move_ms=" << metrics.promotion_last_move_ms.value()
              << ", quota_ms=" << metrics.promotion_last_quota_ms.value()
              << ", objects=" << stats.objects;
    return stats;
}

SimpleHADrainStats MasterService::SimpleHAHotStore::MoveFromServing() {
    SimpleHADrainStats stats;
    Generation& gen = *live_;
    if (gen.objects != 0 || gen.SegmentCount() != 0 || local_->objects != 0) {
        // The store is emptied by the promotion and nothing applies while
        // serving; drop anything left rather than mixing it in.
        LOG(ERROR) << "simple_ha: hot standby store not empty at move-drain";
        Clear();
    }

    // Memory segments: keep each allocator, with its live buffers, and
    // unmount the segment from the serving segment manager.
    {
        ScopedSegmentAccess segment_access =
            service_.segment_manager_.getSegmentAccess();
        std::vector<std::pair<Segment, UUID>> segments;
        segment_access.GetAllSegments(segments);
        for (const auto& [segment, client_id] : segments) {
            auto allocator = std::dynamic_pointer_cast<OffsetBufferAllocator>(
                segment_access.GetAllocator(segment.id));
            // Stop it reporting before CommitUnmountSegment drops this
            // segment's gauges: from here on its buffers are a standby's
            // mirror, and releasing them must not drive the gauges negative.
            if (allocator) allocator->SetReportMetrics(false);
            size_t capacity = 0;
            if (segment_access.PrepareUnmountSegment(segment.id, capacity) !=
                ErrorCode::OK) {
                // Already unmounting (its cleanup runs on the eviction
                // thread): not part of the serving state. This term will not
                // commit it, so take it out of the segment manager here.
                segment_access.CommitUnmountSegment(segment.id, client_id,
                                                    segment.size);
                continue;
            }
            if (allocator && segment.protocol != "cxl") {
                HotSegment hot;
                hot.segment = segment;
                hot.client_id = client_id;
                hot.allocator = std::move(allocator);
                hot.allocator->EnableFreeRegionIndex(true);
                hot.placeholder = std::make_shared<DummyBufferAllocator>(
                    segment.name, segment.te_endpoint);
                gen.AddEndpoint(hot);
                gen.memory_segments.emplace(segment.id, std::move(hot));
            }
            segment_access.CommitUnmountSegment(segment.id, client_id,
                                                capacity);
            ++stats.memory_segments;
        }
    }
    {
        std::vector<MountedNoFSegmentSnapshot> segments;
        service_.nof_segment_manager_.GetMountedSegmentsSnapshot(segments);
        ScopedNoFSegmentAccess segment_access =
            service_.nof_segment_manager_.getNoFSegmentAccess();
        for (const auto& mounted : segments) {
            size_t capacity = 0;
            if (segment_access.PrepareUnmountSegment(
                    mounted.segment.id, capacity) != ErrorCode::OK) {
                continue;
            }
            gen.other_segments.insert_or_assign(
                mounted.segment.id, service_.MakeSimpleHASegmentRecord(
                                        mounted.segment, mounted.client_id));
            segment_access.CommitUnmountSegment(mounted.segment.id,
                                                mounted.client_id, capacity);
            ++stats.nof_segments;
        }
    }
    for (const auto& [client_id, client] :
         service_.local_ssd_manager_.ExportPersistedState()) {
        HotLocalDisk disk;
        disk.client_id = client_id;
        disk.capacity = client.total_capacity_bytes;
        disk.enable_offloading = client.enable_offloading;
        gen.local_disks.emplace(client_id, disk);
        const auto capacity =
            service_.local_ssd_manager_.UnregisterClient(client_id);
        if (capacity && *capacity > 0) {
            MasterMetricManager::instance().dec_total_file_capacity(*capacity);
        }
        ++stats.local_disk_segments;
    }

    // Objects: drop the state only a serving leader has (soft pins, tasks,
    // dynamic replicas), and the replicas a standby does not keep (NoF,
    // DFS, CXL, and memory replicas of segments that were not moved), then
    // trade places with the hot shards.
    for (size_t shard_index = 0; shard_index < kNumShards; ++shard_index) {
        MetadataShardAccessorRW shard(&service_, shard_index);
        for (auto& [tenant_id, tenant] : shard->tenants) {
            while (!tenant.promotion_tasks.empty()) {
                const std::string key = tenant.promotion_tasks.begin()->first;
                service_.ErasePromotionTaskIfPresent(tenant, key);
            }
            tenant.replication_tasks.clear();
            tenant.offloading_tasks.clear();
            tenant.promotion_candidates.clear();
            tenant.pending_soft_pin_actions.clear();
            tenant.dynamic_replication_pending.clear();
            tenant.dynamic_replication_leases.clear();
            tenant.dynamic_replication_cooldowns.clear();
            for (auto it = tenant.metadata.begin();
                 it != tenant.metadata.end();) {
                auto& metadata = it->second;
                if (metadata.ClearTransientStateForDrain()) {
                    MasterMetricManager::instance().dec_soft_pin_key_count(1);
                }
                // The tasks that held replicas (offload, copy, move,
                // replication) are dropped with the serving state.
                metadata.VisitReplicas(
                    [](const Replica&) { return true; },
                    [](Replica& replica) { replica.refcnt_.store(0); });
                const bool had_completed_disk =
                    metadata.HasReplica([](const Replica& r) {
                        return r.is_local_disk_replica() && r.is_completed();
                    });
                size_t departed = 0;
                auto dropped = metadata.PopReplicas([&](const Replica& r) {
                    if (r.is_local_disk_replica()) {
                        // A disk left with no registration: deregistered
                        // when its cleanup began, the replicas that cleanup
                        // had not reached yet. As a checkpoint merge does
                        // (PlanReplica), a disk the drained state does not
                        // hold takes its replicas with it; restored, they
                        // would read as live replicas of a client no leader
                        // expires again.
                        const auto owner = r.get_local_disk_client_id();
                        if (!owner || gen.local_disks.contains(*owner)) {
                            return false;
                        }
                        ++departed;
                        return true;
                    }
                    return r.is_nof_replica() || r.is_dfs_replica() ||
                           (r.is_memory_replica() &&
                            (r.has_invalid_mem_handle() ||
                             (r.memory_buffer() != nullptr &&
                              r.memory_buffer()->is_cxl())));
                });
                if (departed != 0) {
                    stats.departed_local_disk_replicas += departed;
                    // EraseMetadata below looks at the replicas left.
                    shard.OnDiskReplicaRemoved(had_completed_disk, metadata);
                }
                service_.FreeDfsReplicas(it->first, dropped);
                if (metadata.CountReplicas() == 0 || !metadata.IsValid()) {
                    it = service_.EraseMetadata(tenant, it, tenant_id,
                                                QuotaEraseMode::kFull, &shard);
                    continue;
                }
                service_.SyncCacheTotalAccounting(metadata);
                for (const auto& replica : metadata.GetAllReplicas()) {
                    max_replica_id_ = std::max(max_replica_id_, replica.id());
                    if (!replica.is_local_disk_replica()) {
                        continue;
                    }
                    const auto disk = gen.local_disks.find(
                        *replica.get_local_disk_client_id());
                    if (disk != gen.local_disks.end()) {
                        disk->second.used_bytes +=
                            static_cast<int64_t>(metadata.size);
                    }
                }
                gen.replicas += metadata.CountReplicas();
                ++gen.objects;
                ++stats.objects;
                ++it;
            }
        }
        std::swap(shard->tenants, (*gen.shards)[shard_index].tenants);
        std::swap(shard->disk_object_count,
                  (*gen.shards)[shard_index].disk_object_count);
    }
    {
        std::unique_lock<std::shared_mutex> lock(service_.group_routing_mutex_);
        std::swap(service_.object_group_ids_, gen.group_routes);
        std::swap(service_.groups_needing_lease_refresh_,
                  gen.lease_refresh_groups);
    }

    service_.soft_pin_deadline_index_.Clear();
    {
        std::lock_guard lock(service_.discarded_replicas_mutex_);
        service_.discarded_replicas_.clear();
    }
    service_.ClearCandidatesForReload();
    // Client tasks refer to replicas and segments that are gone.
    TaskManagerSerializer(&service_.task_manager_).Reset();
    service_.graceful_unmount_scheduler_.RemoveIf(
        [](const GracefulUnmountDeadlineRecord&) { return true; });

    // A standby has no clients. Clients find the next leader through their
    // existing retry path and remount there.
    service_.ok_client_.clear();
    service_.simple_ha_pending_remount_clients_.clear();
    service_.simple_ha_restored_client_grace_until_.store(
        std::numeric_limits<std::chrono::steady_clock::rep>::min(),
        std::memory_order_relaxed);
    service_.client_host_id_.clear();
    MasterMetricManager::instance().set_active_clients(0);

    if (service_.enable_multi_tenants_) {
        try {
            service_.RebuildTenantQuotaUsageFromMetadata();
        } catch (const std::exception& e) {
            LOG(ERROR) << "simple_ha: failed to reset tenant quota usage "
                          "after move-drain: "
                       << e.what();
        }
    }
    return stats;
}

std::unique_ptr<ha::simple_ha::RecordStore>
MasterService::MakeSimpleHAHotStore() {
    auto store = std::make_unique<SimpleHAHotStore>(*this);
    simple_ha_hot_store_ = store.get();
    return store;
}

ha::simple_ha::SimpleHARestoreStats
MasterService::MoveSimpleHAHotStoreIntoServing() {
    // The serving metadata becomes the standby's: the eviction records and a
    // running task's heap describe other objects.
    NoteServingStateReplaced();
    SimpleHARestoreStats stats;
    simple_ha_local_checkpoint_->WithStore([&](ha::simple_ha::RecordStore&) {
        stats = simple_ha_hot_store_->MoveIntoServing();
    });
    return stats;
}

ha::simple_ha::SimpleHADrainStats
MasterService::MoveServingIntoSimpleHAHotStore() {
    NoteServingStateReplaced();
    SimpleHADrainStats stats;
    simple_ha_local_checkpoint_->WithStore([&](ha::simple_ha::RecordStore&) {
        stats = simple_ha_hot_store_->MoveFromServing();
    });
    return stats;
}

}  // namespace mooncake
