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
#include <cstdint>
#include <functional>
#include <memory>
#include <mutex>
#include <optional>
#include <shared_mutex>
#include <string>
#include <string_view>
#include <vector>

#include "ha/simple_ha/record_store.h"
#include "ha/simple_ha/simple_ha_types.h"

namespace mooncake::ha::simple_ha {

/**
 * The local checkpoint of a Simple HA node.
 *
 * The container holds the replicated object and segment metadata together with
 * the applied WAL position and the identity of the WAL instance the state
 * belongs to. Merge (checkpoint sync), WAL replay, move-drain and promotion
 * all operate on this one container so the node has a single local source of
 * truth while it is not serving. The records live in a RecordStore: plain
 * records by default, the serving-shaped hot store on a master.
 *
 * Merge semantics (design note 03):
 *  - records are merged in place; a peer record wins for the same object key
 *    or segment id;
 *  - records that exist only locally are kept until the whole checkpoint is
 *    installed, then removed by EraseResiduals();
 *  - an interrupted merge leaves merge_complete() == false and never triggers
 *    cleanup.
 *
 * Thread safety: every public method takes the container lock, and the store
 * is used only under it. The lock is a leaf lock except in WithStore(), whose
 * callback must not call back into the container.
 *
 * A checkpoint merge may run on several threads (design note 03): between
 * BeginParallelMerge() and EndParallelMerge() the fetcher's workers call
 * MergeShard() at once, each for a different shard. MergeShard() takes the
 * container lock shared, so readers (counts, the probe) proceed meanwhile;
 * every other mutation takes it exclusively and so waits for the merges in
 * flight. The fetcher guarantees one worker per shard; a store that cannot
 * merge shards concurrently (SupportsParallelMerge() false) is merged under
 * the exclusive lock instead. WAL replay's ApplyObjectWrites() takes the lock
 * shared the same way: the store writes its shards at once, and only the
 * puller (under the sync gate) mutates the checkpoint meanwhile.
 */
class LocalCheckpoint {
   public:
    using ResidualCounts = simple_ha::ResidualCounts;

    LocalCheckpoint();
    explicit LocalCheckpoint(std::unique_ptr<RecordStore> store);

    LocalCheckpoint(const LocalCheckpoint&) = delete;
    LocalCheckpoint& operator=(const LocalCheckpoint&) = delete;

    // -- object records -----------------------------------------------------
    void UpsertObject(ObjectRecord record);
    bool EraseObject(const TenantId& tenant_id, std::string_view key);
    std::optional<ObjectRecord> FindObject(const TenantId& tenant_id,
                                           std::string_view key) const;
    std::vector<ObjectRecord> ObjectsForTenant(const TenantId& tenant_id) const;

    // -- segment records ----------------------------------------------------
    void UpsertSegment(SegmentRecord record);
    bool EraseSegment(const UUID& segment_id);
    std::optional<SegmentRecord> FindSegment(const UUID& segment_id) const;

    // -- counts -------------------------------------------------------------
    size_t ObjectCount() const;
    size_t SegmentCount() const;
    // Empty means key count == 0 (invariant 08 in the design note).
    bool Empty() const;
    bool HasData() const { return !Empty(); }

    // -- applied state ------------------------------------------------------
    WalSeq applied_seq() const;
    IncarnationId incarnation() const;
    bool merge_complete() const;
    bool merge_in_progress() const;

    // True when the last successful WAL pull reached the leader's last
    // sequence, or the records are the drained state of this node's own WAL.
    // False from the start of a checkpoint merge until a pull catches up;
    // promoting in that window is the mixed state of design note 04.
    bool wal_caught_up() const;
    // Records the leader's last WAL sequence reported by a successful pull.
    void NoteWalProgress(WalSeq leader_last_seq);

    // Advance the applied WAL position. Refused while a checkpoint merge is
    // in progress because replay starts only after the merge completes.
    bool SetApplied(WalSeq seq);
    // Set the WAL instance the local applied state belongs to.
    bool SetIncarnation(IncarnationId incarnation);
    void SetMergeComplete(bool complete);

    // -- checkpoint merge ---------------------------------------------------
    // Starts (or restarts) a checkpoint merge from the checkpoint head. The
    // local records are not cleared; peer records are merged as they arrive.
    // The returned identity distinguishes retries of the same checkpoint.
    // Background fetch tasks must pass it back when admitting a batch.
    uint64_t BeginMerge(IncarnationId incarnation, WalSeq base_seq);
    // Peer wins for the same key / segment id. Returns false when no merge is
    // in progress.
    bool MergeObject(ObjectRecord record);
    bool MergeSegment(SegmentRecord record, uint64_t attempt = 0);
    // Concurrent merge window of a checkpoint merge in progress. False when
    // no merge is in progress.
    bool BeginParallelMerge(SimpleHACheckpointServePool* segments = nullptr);
    // Merges the records of checkpoint shard `shard_index`; several shards
    // may be merged at once. False when no merge is in progress.
    bool MergeShard(uint32_t shard_index, std::vector<ObjectRecord> records,
                    uint64_t attempt = 0,
                    SimpleHACheckpointServePool* segments = nullptr);
    bool HasDeferredCheckpointRecords() const;
    bool DrainCheckpointDeferred(uint64_t attempt, const ParallelRunner& run);
    bool EndParallelMerge(uint64_t attempt = 0, const ParallelRunner& run = {});
    // Marks the full checkpoint as received. Residual cleanup becomes allowed
    // but merge_complete() stays false until CompleteMerge(); replay must not
    // start in between.
    bool MarkMergeInstalled(uint64_t attempt = 0);
    // Publishes the merge result: applied = base_seq and the local checkpoint
    // incarnation becomes the leader's incarnation.
    bool CompleteMerge();
    // Before cleanup, keeps the partial merge. Once deletion has started,
    // tries to finish the installation instead; a failed recovery remains
    // pending for BeginMerge() or the next campaign.
    bool AbortMerge(uint64_t attempt = 0);
    // An irreversible install must finish before campaigning, even when
    // the promotion policy would otherwise allow degraded serving.
    bool RecoverBeforeCampaign();

    // -- WAL replay ---------------------------------------------------------
    // SET / MOUNT / UPDATE are absolute post-images and overwrite. DEL removes
    // an object. UNMOUNT removes a segment and every object replica that lives
    // on it, erasing objects whose last replica disappeared.
    void ApplySet(ObjectRecord record);
    bool ApplyDel(const TenantId& tenant_id, std::string_view key);
    // A run of SET / DEL entries of one batch, in seq order. On a store that
    // merges shards concurrently it is applied shard by shard on the replay
    // runner under the container lock taken shared, as a shard merge is.
    void ApplyObjectWrites(std::vector<ObjectWrite> writes);
    void ApplyMount(SegmentRecord record);
    bool ApplyUpdate(SegmentRecord record);
    bool ApplyUnmount(const UUID& segment_id);

    // -- snapshots / drain / promotion -------------------------------------
    std::vector<ObjectRecord> SnapshotObjects() const;
    std::vector<SegmentRecord> SnapshotSegments() const;
    // Publishes the applied state after a move-drain put this leader's
    // serving records into the store: they are the complete state of
    // `incarnation` up to `applied_seq`, so the merge is complete and the WAL
    // is caught up.
    void PublishDrainedState(IncarnationId incarnation, WalSeq applied_seq);
    // Runs `fn` on the store under the container lock, for a promotion or a
    // move-drain that moves the records between the store and the serving
    // state. The applied state is kept.
    void WithStore(const std::function<void(RecordStore&)>& fn);

    // -- residual cleanup after a complete merge ---------------------------
    // Erases the local records the installed checkpoint did not have.
    // Allowed only between MarkMergeInstalled() and CompleteMerge(): before,
    // absence from the checkpoint is not authoritative (merge in progress or
    // aborted); after, WAL replay writes records no merge brought. Refused
    // (zero counts) otherwise.
    // `run` runs the per-shard cleanup tasks, e.g. on the checkpoint sync
    // workers; empty runs them on the calling thread.
    ResidualCounts EraseResiduals(const ParallelRunner& run = {});

    // Drops every record and returns to the pristine empty/complete state.
    void Clear();

    // Runs the per-shard tasks of WAL replay on `run` (design note 12P12D,
    // phases 3 and 4): a run of SET / DEL entries and an UNMOUNT's replica
    // sweep. Set by the owner before replay starts.
    void SetReplayRunner(ParallelRunner run);

   private:
    // After the first removal the installation can only finish forward.
    // A failed runner has already joined every accepted task; cleanup may
    // resume inline without waiting for any network worker.
    enum class Cleanup { kNotStarted, kStarted, kFinished };
    Cleanup cleanup_ = Cleanup::kNotStarted;
    bool TryFinishInterruptedInstall();
    void PublishMerge();

    mutable std::shared_mutex mutex_;
    std::unique_ptr<RecordStore> store_;

    WalSeq applied_seq_{0};
    IncarnationId incarnation_;
    bool merge_complete_{true};
    bool merge_in_progress_{false};
    bool merge_installed_{false};
    bool wal_caught_up_{true};
    // Zero is reserved for synchronous callers already holding the sync gate.
    uint64_t active_attempt_{0};
    WalSeq merge_base_seq_{0};
    IncarnationId merge_incarnation_;
};

}  // namespace mooncake::ha::simple_ha
