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

#include <utility>

#include "ha/simple_ha/record_store.h"

namespace mooncake::ha::simple_ha::test {

// Wraps a real record store so a test can override just the stage it exercises.
class ForwardingRecordStore : public RecordStore {
   public:
    explicit ForwardingRecordStore(std::unique_ptr<RecordStore> inner)
        : inner_(std::move(inner)) {}
    void UpsertObject(ObjectRecord record) override {
        inner_->UpsertObject(std::move(record));
    }
    bool EraseObject(const TenantId& tenant_id, std::string_view key) override {
        return inner_->EraseObject(tenant_id, key);
    }
    std::optional<ObjectRecord> FindObject(
        const TenantId& tenant_id, std::string_view key) const override {
        return inner_->FindObject(tenant_id, key);
    }
    std::vector<ObjectRecord> SnapshotObjects() const override {
        return inner_->SnapshotObjects();
    }
    size_t ObjectCount() const override { return inner_->ObjectCount(); }
    void UpsertSegment(SegmentRecord record) override {
        inner_->UpsertSegment(std::move(record));
    }
    bool EraseSegment(const UUID& segment_id) override {
        return inner_->EraseSegment(segment_id);
    }
    std::optional<SegmentRecord> FindSegment(
        const UUID& segment_id) const override {
        return inner_->FindSegment(segment_id);
    }
    std::vector<SegmentRecord> SnapshotSegments() const override {
        return inner_->SnapshotSegments();
    }
    size_t SegmentCount() const override { return inner_->SegmentCount(); }
    bool ApplyUnmount(const UUID& segment_id) override {
        return inner_->ApplyUnmount(segment_id);
    }
    void BeginMerge() override { inner_->BeginMerge(); }
    void MergeObject(ObjectRecord record) override {
        inner_->MergeObject(std::move(record));
    }
    void MergeSegment(SegmentRecord record) override {
        inner_->MergeSegment(std::move(record));
    }
    ResidualCounts EraseResiduals(const ParallelRunner& run) override {
        return inner_->EraseResiduals(run);
    }
    void EndMerge() override { inner_->EndMerge(); }
    void AbortMerge() override { inner_->AbortMerge(); }
    void Clear() override { inner_->Clear(); }

   private:
    std::unique_ptr<RecordStore> inner_;
};

}  // namespace mooncake::ha::simple_ha::test
