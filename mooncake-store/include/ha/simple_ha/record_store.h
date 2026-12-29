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

#pragma once

#include <cstddef>
#include <functional>
#include <memory>
#include <optional>
#include <string_view>
#include <vector>

#include "ha/simple_ha/simple_ha_types.h"

namespace mooncake::ha::simple_ha {

class SimpleHACheckpointServePool;

// Records erased by RecordStore::EraseResiduals().
struct ResidualCounts {
    size_t objects{0};
    size_t segments{0};
};

// Runs every task, possibly on several threads at once, and returns once all
// of them ran. An empty runner means: run them here, one after the other.
using ParallelRunner = std::function<void(std::vector<std::function<void()>>)>;

// One SET or DEL of a WAL batch: a SET carries its post-image, a DEL only the
// record's tenant_id and key.
struct ObjectWrite {
    bool erase{false};
    ObjectRecord record;
};

/**
 * Storage of the replicated object and segment records of a Simple HA node
 * while it is not serving. LocalCheckpoint keeps the applied state and the
 * merge state machine and calls the store for the records, always under its
 * own lock, so a store needs no locking of its own.
 *
 * Writes are absolute post-images (design note 03): an upsert replaces the
 * record, an UNMOUNT removes the segment and every replica on it.
 *
 * Checkpoint merge (design note 03): BeginMerge() makes the current records
 * local; MergeObject / MergeSegment bring the leader's records, replacing a
 * local record with the same key or id (peer wins); EraseResiduals() erases
 * the local records the merge did not bring, once the whole checkpoint is
 * installed; AbortMerge() keeps both, the merged records winning.
 *
 * Concurrent merge (design note 03, checkpoint fetched concurrently): between
 * BeginParallelMerge() and EndParallelMerge() several threads call
 * MergeShard() at once, each for a different checkpoint shard. The caller
 * guarantees that a shard is merged by one thread at a time, and that
 * nothing else uses the store in the window. A shard is the master's
 * metadata shard: every record of checkpoint shard i lands in metadata shard
 * i on both nodes. EndParallelMerge() runs the work that crosses shards
 * serially.
 */
class RecordStore {
   public:
    virtual ~RecordStore() = default;

    virtual void UpsertObject(ObjectRecord record) = 0;
    virtual bool EraseObject(const TenantId& tenant_id,
                             std::string_view key) = 0;
    virtual std::optional<ObjectRecord> FindObject(
        const TenantId& tenant_id, std::string_view key) const = 0;
    virtual std::vector<ObjectRecord> SnapshotObjects() const = 0;
    virtual size_t ObjectCount() const = 0;

    virtual void UpsertSegment(SegmentRecord record) = 0;
    virtual bool EraseSegment(const UUID& segment_id) = 0;
    virtual std::optional<SegmentRecord> FindSegment(
        const UUID& segment_id) const = 0;
    virtual std::vector<SegmentRecord> SnapshotSegments() const = 0;
    virtual size_t SegmentCount() const = 0;
    // UNMOUNT post-image: removes the segment and the object replicas on it,
    // erasing objects whose last replica disappears. False if unknown.
    virtual bool ApplyUnmount(const UUID& segment_id) = 0;

    virtual void BeginMerge() = 0;
    virtual void MergeObject(ObjectRecord record) = 0;
    // Opens / closes the window in which MergeShard() may run concurrently.
    // The default is the serial MergeObject() of every record.
    virtual void BeginParallelMerge() {}
    virtual void BeginParallelMerge(SimpleHACheckpointServePool*) {
        BeginParallelMerge();
    }
    virtual void MergeShard(uint32_t shard_index,
                            std::vector<ObjectRecord> records) {
        (void)shard_index;
        for (auto& record : records) {
            MergeObject(std::move(record));
        }
    }
    virtual void MergeCheckpointShard(uint32_t shard_index,
                                      std::vector<ObjectRecord> records,
                                      SimpleHACheckpointServePool&) {
        MergeShard(shard_index, std::move(records));
    }
    virtual bool HasDeferredCheckpointRecords() const { return false; }
    virtual void DrainCheckpointDeferred(const ParallelRunner&) {}
    virtual void EndParallelMerge() {}
    virtual void EndParallelMerge(const ParallelRunner&) { EndParallelMerge(); }
    // Whether MergeShard() may run on several threads at once.
    [[nodiscard]] virtual bool SupportsParallelMerge() const { return false; }
    virtual void MergeSegment(SegmentRecord record) = 0;
    // `run` may destroy the residuals of different shards at once (the
    // checkpoint's sync workers, design note 03).
    virtual ResidualCounts EraseResiduals(const ParallelRunner& run) = 0;
    // Ends a merge whose residuals were erased.
    virtual void EndMerge() = 0;
    virtual void AbortMerge() = 0;

    virtual void Clear() = 0;

    // Applies a run of a WAL batch's SET / DEL entries, in seq order, with no
    // segment entry among them. The default applies them one by one; a store
    // may apply different shards at once (SupportsParallelMerge()).
    virtual void ApplyObjectWrites(std::vector<ObjectWrite> writes) {
        for (auto& write : writes) {
            if (write.erase) {
                EraseObject(write.record.tenant_id, write.record.key);
            } else {
                UpsertObject(std::move(write.record));
            }
        }
    }

    // Where the per-shard tasks of WAL replay run (the standby's worker
    // pool): a run of SET / DEL entries and an UNMOUNT's replica sweep. A
    // store that replays on one thread ignores it.
    virtual void SetReplayRunner(ParallelRunner run) { (void)run; }
};

// Plain records in hash maps: the store of a LocalCheckpoint used on its own
// (tests and tools). A Simple HA master uses its serving-shaped hot store.
std::unique_ptr<RecordStore> MakeDataRecordStore();

}  // namespace mooncake::ha::simple_ha
