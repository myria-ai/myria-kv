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

#include "ha/simple_ha/local_checkpoint.h"

#include <glog/logging.h>

#include <boost/functional/hash.hpp>

#include <algorithm>
#include <cstdint>
#include <stdexcept>
#include <unordered_map>
#include <utility>

namespace mooncake::ha::simple_ha {
namespace {

// Plain records. Each record carries the number of the merge that last
// brought it (0 if none did); the residuals of a merge are the records
// without its number.
class DataRecordStore final : public RecordStore {
   public:
    void UpsertObject(ObjectRecord record) override {
        ObjectRecordKey key{record.tenant_id, record.key};
        objects_.insert_or_assign(std::move(key),
                                  Entry<ObjectRecord>{std::move(record)});
    }

    bool EraseObject(const TenantId& tenant_id, std::string_view key) override {
        return objects_.erase(ObjectRecordKey{tenant_id, std::string(key)}) > 0;
    }

    std::optional<ObjectRecord> FindObject(
        const TenantId& tenant_id, std::string_view key) const override {
        const auto it =
            objects_.find(ObjectRecordKey{tenant_id, std::string(key)});
        if (it == objects_.end()) {
            return std::nullopt;
        }
        return it->second.record;
    }

    std::vector<ObjectRecord> SnapshotObjects() const override {
        std::vector<ObjectRecord> result;
        result.reserve(objects_.size());
        for (const auto& [key, entry] : objects_) {
            result.push_back(entry.record);
        }
        return result;
    }

    size_t ObjectCount() const override { return objects_.size(); }

    void UpsertSegment(SegmentRecord record) override {
        PutSegment(std::move(record), 0);
    }

    bool EraseSegment(const UUID& segment_id) override {
        return segments_.erase(segment_id) > 0;
    }

    std::optional<SegmentRecord> FindSegment(
        const UUID& segment_id) const override {
        const auto it = segments_.find(segment_id);
        if (it == segments_.end()) {
            return std::nullopt;
        }
        return it->second.record;
    }

    std::vector<SegmentRecord> SnapshotSegments() const override {
        std::vector<SegmentRecord> result;
        result.reserve(segments_.size());
        for (const auto& [id, entry] : segments_) {
            result.push_back(entry.record);
        }
        return result;
    }

    size_t SegmentCount() const override { return segments_.size(); }

    bool ApplyUnmount(const UUID& segment_id) override {
        const auto segment_it = segments_.find(segment_id);
        if (segment_it == segments_.end()) {
            return false;
        }
        const SegmentRecord segment = segment_it->second.record;

        size_t erased_objects = 0;
        for (auto it = objects_.begin(); it != objects_.end();) {
            auto& replicas = it->second.record.replicas;
            const auto removed =
                std::remove_if(replicas.begin(), replicas.end(),
                               [&segment](const Replica::Descriptor& replica) {
                                   return ReplicaOnSegment(replica, segment);
                               });
            if (removed == replicas.end()) {
                ++it;
                continue;
            }
            replicas.erase(removed, replicas.end());
            if (replicas.empty()) {
                it = objects_.erase(it);
                ++erased_objects;
            } else {
                ++it;
            }
        }

        segments_.erase(segment_it);
        LOG(INFO) << "simple_ha: applied unmount, segment_id=" << segment_id
                  << ", kind=" << SegmentKindToString(segment.kind)
                  << ", erased_objects=" << erased_objects;
        return true;
    }

    void BeginMerge() override { ++merge_number_; }

    void MergeObject(ObjectRecord record) override {
        ObjectRecordKey key{record.tenant_id, record.key};
        objects_.insert_or_assign(
            std::move(key),
            Entry<ObjectRecord>{std::move(record), merge_number_});
    }

    void MergeSegment(SegmentRecord record) override {
        PutSegment(std::move(record), merge_number_);
    }

    ResidualCounts EraseResiduals(const ParallelRunner& /*run*/) override {
        ResidualCounts erased;
        erased.objects = EraseUnmerged(objects_);
        erased.segments = EraseUnmerged(segments_);
        return erased;
    }

    void EndMerge() override {}
    void AbortMerge() override {}

    void Clear() override {
        objects_.clear();
        segments_.clear();
    }

   private:
    template <typename Record>
    struct Entry {
        Record record;
        uint64_t merge{0};
    };

    // A memory or NoF replica lives on the segment with its endpoint and
    // protocol whose address range contains it; a local disk replica on the
    // registration of its owner client.
    static bool ReplicaOnSegment(const Replica::Descriptor& replica,
                                 const SegmentRecord& segment) {
        if (segment.kind == SegmentKind::kLocalDisk) {
            const auto* local =
                std::get_if<LocalDiskDescriptor>(&replica.descriptor_variant);
            return local != nullptr && local->client_id == segment.client_id;
        }

        const AllocatedBuffer::Descriptor* buffer = nullptr;
        if (segment.kind == SegmentKind::kMemory) {
            const auto* memory =
                std::get_if<MemoryDescriptor>(&replica.descriptor_variant);
            if (memory == nullptr) {
                return false;
            }
            buffer = &memory->buffer_descriptor;
        } else {
            const auto* nof =
                std::get_if<NoFDescriptor>(&replica.descriptor_variant);
            if (nof == nullptr) {
                return false;
            }
            buffer = &nof->buffer_descriptor;
        }

        if (!segment.te_endpoint.empty() &&
            buffer->transport_endpoint_ != segment.te_endpoint) {
            return false;
        }
        if (!segment.protocol.empty() &&
            buffer->protocol_ != segment.protocol) {
            return false;
        }
        if (segment.size == 0) {
            return !segment.te_endpoint.empty();
        }
        const uintptr_t address = buffer->buffer_address_;
        if (address < segment.base) {
            return false;
        }
        return address - segment.base < segment.size;
    }

    void PutSegment(SegmentRecord record, uint64_t merge) {
        if (record.kind == SegmentKind::kLocalDisk) {
            // A local disk registration is identified by its owning client.
            record.id = record.client_id;
        }
        const UUID key = record.id;
        segments_.insert_or_assign(
            key, Entry<SegmentRecord>{std::move(record), merge});
    }

    template <typename Map>
    size_t EraseUnmerged(Map& map) {
        size_t erased = 0;
        for (auto it = map.begin(); it != map.end();) {
            if (it->second.merge == merge_number_) {
                ++it;
            } else {
                it = map.erase(it);
                ++erased;
            }
        }
        return erased;
    }

    std::unordered_map<ObjectRecordKey, Entry<ObjectRecord>,
                       ObjectRecordKeyHash>
        objects_;
    std::unordered_map<UUID, Entry<SegmentRecord>, boost::hash<UUID>> segments_;
    // Number of the current (or last) merge; incremented by BeginMerge().
    uint64_t merge_number_{0};
};

}  // namespace

std::unique_ptr<RecordStore> MakeDataRecordStore() {
    return std::make_unique<DataRecordStore>();
}

LocalCheckpoint::LocalCheckpoint() : store_(MakeDataRecordStore()) {}

LocalCheckpoint::LocalCheckpoint(std::unique_ptr<RecordStore> store)
    : store_(std::move(store)) {}

void LocalCheckpoint::UpsertObject(ObjectRecord record) {
    std::unique_lock<std::shared_mutex> lock(mutex_);
    store_->UpsertObject(std::move(record));
}

bool LocalCheckpoint::EraseObject(const TenantId& tenant_id,
                                  std::string_view key) {
    std::unique_lock<std::shared_mutex> lock(mutex_);
    return store_->EraseObject(tenant_id, key);
}

std::optional<ObjectRecord> LocalCheckpoint::FindObject(
    const TenantId& tenant_id, std::string_view key) const {
    // Parallel merge can publish objects under a shared container lock.
    std::unique_lock lock(mutex_);
    return store_->FindObject(tenant_id, key);
}

std::vector<ObjectRecord> LocalCheckpoint::ObjectsForTenant(
    const TenantId& tenant_id) const {
    std::vector<ObjectRecord> result;
    for (auto& record : SnapshotObjects()) {
        if (record.tenant_id == tenant_id) {
            result.push_back(std::move(record));
        }
    }
    return result;
}

void LocalCheckpoint::UpsertSegment(SegmentRecord record) {
    std::unique_lock<std::shared_mutex> lock(mutex_);
    store_->UpsertSegment(std::move(record));
}

bool LocalCheckpoint::EraseSegment(const UUID& segment_id) {
    std::unique_lock<std::shared_mutex> lock(mutex_);
    return store_->EraseSegment(segment_id);
}

std::optional<SegmentRecord> LocalCheckpoint::FindSegment(
    const UUID& segment_id) const {
    std::shared_lock<std::shared_mutex> lock(mutex_);
    return store_->FindSegment(segment_id);
}

size_t LocalCheckpoint::ObjectCount() const {
    std::shared_lock<std::shared_mutex> lock(mutex_);
    return store_->ObjectCount();
}

size_t LocalCheckpoint::SegmentCount() const {
    std::shared_lock<std::shared_mutex> lock(mutex_);
    return store_->SegmentCount();
}

bool LocalCheckpoint::Empty() const { return ObjectCount() == 0; }

WalSeq LocalCheckpoint::applied_seq() const {
    std::shared_lock<std::shared_mutex> lock(mutex_);
    return applied_seq_;
}

IncarnationId LocalCheckpoint::incarnation() const {
    std::shared_lock<std::shared_mutex> lock(mutex_);
    return incarnation_;
}

bool LocalCheckpoint::merge_complete() const {
    std::shared_lock<std::shared_mutex> lock(mutex_);
    return merge_complete_;
}

bool LocalCheckpoint::merge_in_progress() const {
    std::shared_lock<std::shared_mutex> lock(mutex_);
    return merge_in_progress_;
}

bool LocalCheckpoint::wal_caught_up() const {
    std::shared_lock<std::shared_mutex> lock(mutex_);
    return wal_caught_up_;
}

void LocalCheckpoint::NoteWalProgress(WalSeq leader_last_seq) {
    std::unique_lock<std::shared_mutex> lock(mutex_);
    wal_caught_up_ = !merge_in_progress_ && merge_complete_ &&
                     applied_seq_ >= leader_last_seq;
}

bool LocalCheckpoint::SetApplied(WalSeq seq) {
    std::unique_lock<std::shared_mutex> lock(mutex_);
    if (merge_in_progress_) {
        return false;
    }
    applied_seq_ = seq;
    return true;
}

bool LocalCheckpoint::SetIncarnation(IncarnationId incarnation) {
    std::unique_lock<std::shared_mutex> lock(mutex_);
    if (merge_in_progress_) {
        return false;
    }
    incarnation_ = std::move(incarnation);
    return true;
}

void LocalCheckpoint::SetMergeComplete(bool complete) {
    std::unique_lock<std::shared_mutex> lock(mutex_);
    if (merge_in_progress_) {
        return;
    }
    merge_complete_ = complete;
}

uint64_t LocalCheckpoint::BeginMerge(IncarnationId incarnation,
                                     WalSeq base_seq) {
    std::unique_lock<std::shared_mutex> lock(mutex_);
    if (!TryFinishInterruptedInstall()) {
        throw std::runtime_error("previous checkpoint installation incomplete");
    }
    store_->BeginMerge();
    merge_in_progress_ = true;
    merge_installed_ = false;
    merge_complete_ = false;
    wal_caught_up_ = false;
    merge_incarnation_ = std::move(incarnation);
    merge_base_seq_ = base_seq;
    LOG(INFO) << "simple_ha: checkpoint merge started"
              << ", base_seq=" << merge_base_seq_
              << ", incarnation=" << merge_incarnation_
              << ", local_objects=" << store_->ObjectCount()
              << ", local_segments=" << store_->SegmentCount();
    return ++active_attempt_;
}

bool LocalCheckpoint::MergeObject(ObjectRecord record) {
    std::unique_lock<std::shared_mutex> lock(mutex_);
    if (!merge_in_progress_) {
        return false;
    }
    store_->MergeObject(std::move(record));
    return true;
}

bool LocalCheckpoint::BeginParallelMerge(
    SimpleHACheckpointServePool* segments) {
    std::unique_lock<std::shared_mutex> lock(mutex_);
    if (!merge_in_progress_) {
        return false;
    }
    store_->BeginParallelMerge(segments);
    return true;
}

bool LocalCheckpoint::MergeShard(uint32_t shard_index,
                                 std::vector<ObjectRecord> records,
                                 uint64_t attempt,
                                 SimpleHACheckpointServePool* segments) {
    const auto merge = [&] {
        if (!merge_in_progress_ || (attempt && attempt != active_attempt_)) {
            return false;
        }
        if (segments) {
            store_->MergeCheckpointShard(shard_index, std::move(records),
                                         *segments);
        } else {
            store_->MergeShard(shard_index, std::move(records));
        }
        return true;
    };
    if (store_->SupportsParallelMerge()) {
        std::shared_lock lock(mutex_);
        return merge();
    }
    std::unique_lock lock(mutex_);
    return merge();
}

bool LocalCheckpoint::HasDeferredCheckpointRecords() const {
    std::shared_lock lock(mutex_);
    return store_->HasDeferredCheckpointRecords();
}

bool LocalCheckpoint::DrainCheckpointDeferred(uint64_t attempt,
                                              const ParallelRunner& run) {
    std::unique_lock lock(mutex_);
    if (!merge_in_progress_ || attempt != active_attempt_) {
        return false;
    }
    store_->DrainCheckpointDeferred(run);
    return true;
}

bool LocalCheckpoint::EndParallelMerge(uint64_t attempt,
                                       const ParallelRunner& run) {
    std::unique_lock lock(mutex_);
    if (attempt && (!merge_in_progress_ || attempt != active_attempt_)) {
        return false;
    }
    store_->EndParallelMerge(run);
    return true;
}

bool LocalCheckpoint::MergeSegment(SegmentRecord record, uint64_t attempt) {
    std::unique_lock lock(mutex_);
    if (!merge_in_progress_ || (attempt && attempt != active_attempt_)) {
        return false;
    }
    store_->MergeSegment(std::move(record));
    return true;
}

bool LocalCheckpoint::MarkMergeInstalled(uint64_t attempt) {
    std::unique_lock<std::shared_mutex> lock(mutex_);
    if (!merge_in_progress_ || (attempt && attempt != active_attempt_)) {
        return false;
    }
    merge_in_progress_ = false;
    merge_installed_ = true;
    LOG(INFO) << "simple_ha: checkpoint fully installed, residual cleanup "
                 "allowed"
              << ", base_seq=" << merge_base_seq_
              << ", incarnation=" << merge_incarnation_;
    return true;
}

bool LocalCheckpoint::CompleteMerge() {
    std::unique_lock<std::shared_mutex> lock(mutex_);
    if (!merge_in_progress_ && !merge_installed_) {
        return false;
    }
    if (cleanup_ == Cleanup::kStarted) {
        return false;
    }
    PublishMerge();
    return true;
}

bool LocalCheckpoint::RecoverBeforeCampaign() {
    std::unique_lock lock(mutex_);
    return TryFinishInterruptedInstall();
}

bool LocalCheckpoint::TryFinishInterruptedInstall() {
    if (cleanup_ == Cleanup::kNotStarted) {
        return true;
    }
    try {
        if (cleanup_ == Cleanup::kStarted) {
            store_->EraseResiduals({});
            cleanup_ = Cleanup::kFinished;
        }
        PublishMerge();
        return true;
    } catch (const std::exception& e) {
        LOG(ERROR) << "simple_ha: checkpoint installation recovery failed: "
                   << e.what();
    } catch (...) {
        LOG(ERROR) << "simple_ha: checkpoint installation recovery failed";
    }
    return false;
}

void LocalCheckpoint::PublishMerge() {
    store_->EndMerge();
    applied_seq_ = merge_base_seq_;
    incarnation_ = std::move(merge_incarnation_);
    merge_complete_ = true;
    merge_in_progress_ = false;
    merge_installed_ = false;
    cleanup_ = Cleanup::kNotStarted;
    LOG(INFO) << "simple_ha: checkpoint merge completed"
              << ", applied_seq=" << applied_seq_
              << ", incarnation=" << incarnation_
              << ", objects=" << store_->ObjectCount()
              << ", segments=" << store_->SegmentCount();
}

bool LocalCheckpoint::AbortMerge(uint64_t attempt) {
    std::unique_lock<std::shared_mutex> lock(mutex_);
    if ((!merge_in_progress_ && !merge_installed_) ||
        (attempt && attempt != active_attempt_)) {
        return false;
    }
    if (cleanup_ != Cleanup::kNotStarted) {
        TryFinishInterruptedInstall();
        return false;  // Deletion already started; this merge cannot abort.
    }
    store_->AbortMerge();
    merge_in_progress_ = false;
    merge_installed_ = false;
    merge_complete_ = false;
    LOG(WARNING) << "simple_ha: checkpoint merge aborted, keeping local records"
                 << ", objects=" << store_->ObjectCount()
                 << ", local_incarnation=" << incarnation_
                 << ", local_applied=" << applied_seq_;
    return true;
}

void LocalCheckpoint::ApplySet(ObjectRecord record) {
    UpsertObject(std::move(record));
}

bool LocalCheckpoint::ApplyDel(const TenantId& tenant_id,
                               std::string_view key) {
    return EraseObject(tenant_id, key);
}

void LocalCheckpoint::ApplyObjectWrites(std::vector<ObjectWrite> writes) {
    if (store_->SupportsParallelMerge()) {
        // As a concurrent shard merge: readers (counts, the probe) go on;
        // every other mutation takes the lock exclusively and waits.
        std::shared_lock<std::shared_mutex> lock(mutex_);
        store_->ApplyObjectWrites(std::move(writes));
        return;
    }
    std::unique_lock<std::shared_mutex> lock(mutex_);
    store_->ApplyObjectWrites(std::move(writes));
}

void LocalCheckpoint::ApplyMount(SegmentRecord record) {
    UpsertSegment(std::move(record));
}

bool LocalCheckpoint::ApplyUpdate(SegmentRecord record) {
    UpsertSegment(std::move(record));
    return true;
}

bool LocalCheckpoint::ApplyUnmount(const UUID& segment_id) {
    std::unique_lock<std::shared_mutex> lock(mutex_);
    return store_->ApplyUnmount(segment_id);
}

std::vector<ObjectRecord> LocalCheckpoint::SnapshotObjects() const {
    // Parallel merge can publish objects under a shared container lock.
    std::unique_lock lock(mutex_);
    return store_->SnapshotObjects();
}

std::vector<SegmentRecord> LocalCheckpoint::SnapshotSegments() const {
    std::shared_lock<std::shared_mutex> lock(mutex_);
    return store_->SnapshotSegments();
}

void LocalCheckpoint::PublishDrainedState(IncarnationId incarnation,
                                          WalSeq applied_seq) {
    std::unique_lock<std::shared_mutex> lock(mutex_);
    incarnation_ = std::move(incarnation);
    applied_seq_ = applied_seq;
    merge_complete_ = true;
    merge_in_progress_ = false;
    merge_installed_ = false;
    wal_caught_up_ = true;
    LOG(INFO) << "simple_ha: drained serving state into local checkpoint"
              << ", incarnation=" << incarnation_
              << ", applied_seq=" << applied_seq_
              << ", objects=" << store_->ObjectCount()
              << ", segments=" << store_->SegmentCount();
}

void LocalCheckpoint::WithStore(const std::function<void(RecordStore&)>& fn) {
    std::unique_lock<std::shared_mutex> lock(mutex_);
    fn(*store_);
}

LocalCheckpoint::ResidualCounts LocalCheckpoint::EraseResiduals(
    const ParallelRunner& run) {
    std::unique_lock<std::shared_mutex> lock(mutex_);
    if (!merge_installed_) {
        return {};
    }
    cleanup_ = Cleanup::kStarted;
    auto removed = store_->EraseResiduals(run);
    cleanup_ = Cleanup::kFinished;
    return removed;
}

void LocalCheckpoint::SetReplayRunner(ParallelRunner run) {
    std::unique_lock<std::shared_mutex> lock(mutex_);
    store_->SetReplayRunner(std::move(run));
}

void LocalCheckpoint::Clear() {
    std::unique_lock<std::shared_mutex> lock(mutex_);
    store_->Clear();
    cleanup_ = Cleanup::kNotStarted;
    applied_seq_ = 0;
    incarnation_.clear();
    merge_complete_ = true;
    merge_in_progress_ = false;
    merge_installed_ = false;
    wal_caught_up_ = true;
    merge_base_seq_ = 0;
    merge_incarnation_.clear();
}

}  // namespace mooncake::ha::simple_ha
