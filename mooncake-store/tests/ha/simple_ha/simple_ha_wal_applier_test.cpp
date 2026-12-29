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

#include "ha/simple_ha/simple_ha_wal_applier.h"

#include <gtest/gtest.h>

#include <utility>
#include <vector>

namespace mooncake::ha::simple_ha {
namespace {

ObjectRecord MakeObject(const std::string& key, uintptr_t address) {
    ObjectRecord record;
    record.tenant_id = TenantId("tenant");
    record.key = key;
    record.size = 128;
    MemoryDescriptor memory;
    memory.buffer_descriptor.size_ = 128;
    memory.buffer_descriptor.buffer_address_ = address;
    memory.buffer_descriptor.protocol_ = "tcp";
    memory.buffer_descriptor.transport_endpoint_ = "10.0.0.1:1234";
    Replica::Descriptor replica;
    replica.id = 1;
    replica.descriptor_variant = memory;
    replica.status = ReplicaStatus::COMPLETE;
    record.replicas.push_back(replica);
    return record;
}

SegmentRecord MakeSegment(UUID id, uintptr_t base) {
    SegmentRecord record;
    record.kind = SegmentKind::kMemory;
    record.id = id;
    record.client_id = UUID{1, 1};
    record.name = "segment";
    record.base = base;
    record.size = 0x1000;
    record.te_endpoint = "10.0.0.1:1234";
    record.protocol = "tcp";
    return record;
}

WalEntry MakeEntry(WalSeq seq, WalOp op, WalPayload payload) {
    return WalEntry{seq, op, std::move(payload)};
}

TEST(SimpleHAWalApplierTest, AppliesBatchAndAdvancesApplied) {
    LocalCheckpoint checkpoint;
    const UUID segment_id{9, 9};
    std::vector<WalEntry> entries;
    entries.push_back(
        MakeEntry(1, WalOp::kMountSegment, MakeSegment(segment_id, 0x1000)));
    entries.push_back(MakeEntry(2, WalOp::kSetObject,
                                MakeObject("object-1", 0x1800)));
    auto updated = MakeSegment(segment_id, 0x1000);
    updated.name = "segment-updated";
    entries.push_back(MakeEntry(3, WalOp::kUpdateSegment, updated));
    entries.push_back(MakeEntry(
        4, WalOp::kDelObject, WalDelObject{TenantId("tenant"), "object-1"}));
    entries.push_back(MakeEntry(5, WalOp::kSetObject,
                                MakeObject("object-2", 0x1900)));
    entries.push_back(
        MakeEntry(6, WalOp::kUnmountSegment, WalUnmountSegment{segment_id}));

    auto result = ApplyWalBatch(checkpoint, entries);
    ASSERT_TRUE(result.success) << result.error;
    EXPECT_EQ(result.applied_seq, 6u);
    EXPECT_EQ(checkpoint.applied_seq(), 6u);
    EXPECT_EQ(checkpoint.ObjectCount(), 0u);
    EXPECT_EQ(checkpoint.SegmentCount(), 0u);
    EXPECT_TRUE(checkpoint.merge_complete());
}

TEST(SimpleHAWalApplierTest, EmptyBatchIsANoOp) {
    LocalCheckpoint checkpoint;
    auto result = ApplyWalBatch(checkpoint, {});
    EXPECT_TRUE(result.success);
    EXPECT_EQ(result.applied_seq, 0u);
}

TEST(SimpleHAWalApplierTest, RejectsNonContiguousBatchBeforeMutating) {
    LocalCheckpoint checkpoint;
    std::vector<WalEntry> entries;
    entries.push_back(MakeEntry(1, WalOp::kMountSegment,
                                MakeSegment(UUID{1, 1}, 0x1000)));
    entries.push_back(MakeEntry(3, WalOp::kSetObject,
                                MakeObject("object", 0x1800)));

    auto result = ApplyWalBatch(checkpoint, entries);
    EXPECT_FALSE(result.success);
    EXPECT_EQ(result.applied_seq, 0u);
    EXPECT_EQ(checkpoint.applied_seq(), 0u);
    EXPECT_EQ(checkpoint.SegmentCount(), 0u);
    EXPECT_EQ(checkpoint.ObjectCount(), 0u);
}

TEST(SimpleHAWalApplierTest, RejectsBatchWhileMergeIncomplete) {
    LocalCheckpoint checkpoint;
    checkpoint.BeginMerge("inc-1", 10);

    std::vector<WalEntry> entries;
    entries.push_back(MakeEntry(1, WalOp::kSetObject,
                                MakeObject("object", 0x1800)));
    auto result = ApplyWalBatch(checkpoint, entries);
    EXPECT_FALSE(result.success);
    EXPECT_EQ(checkpoint.applied_seq(), 0u);
    EXPECT_EQ(checkpoint.ObjectCount(), 0u);
}

TEST(SimpleHAWalApplierTest, RejectsMismatchedPayloadKinds) {
    LocalCheckpoint checkpoint;
    std::vector<WalEntry> entries;
    entries.push_back(MakeEntry(
        1, WalOp::kSetObject, WalDelObject{TenantId("tenant"), "object"}));

    auto result = ApplyWalBatch(checkpoint, entries);
    EXPECT_FALSE(result.success);
    EXPECT_EQ(checkpoint.applied_seq(), 0u);
    EXPECT_EQ(checkpoint.ObjectCount(), 0u);
}

}  // namespace
}  // namespace mooncake::ha::simple_ha
