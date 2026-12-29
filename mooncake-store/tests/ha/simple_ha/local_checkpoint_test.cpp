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

#include <gtest/gtest.h>

namespace mooncake::ha::simple_ha {
namespace {

Replica::Descriptor MakeMemoryReplica(uintptr_t address,
                                      const std::string& endpoint,
                                      uint64_t size = 128) {
    MemoryDescriptor memory;
    memory.buffer_descriptor.size_ = size;
    memory.buffer_descriptor.buffer_address_ = address;
    memory.buffer_descriptor.protocol_ = "tcp";
    memory.buffer_descriptor.transport_endpoint_ = endpoint;

    Replica::Descriptor descriptor;
    descriptor.id = 1;
    descriptor.descriptor_variant = memory;
    descriptor.status = ReplicaStatus::COMPLETE;
    return descriptor;
}

Replica::Descriptor MakeLocalDiskReplica(const UUID& client_id,
                                         uint64_t object_size = 128) {
    LocalDiskDescriptor local;
    local.client_id = client_id;
    local.object_size = object_size;
    local.transport_endpoint = "10.0.0.9:1234";

    Replica::Descriptor descriptor;
    descriptor.id = 2;
    descriptor.descriptor_variant = local;
    descriptor.status = ReplicaStatus::COMPLETE;
    return descriptor;
}

ObjectRecord MakeObject(const std::string& tenant, const std::string& key,
                        std::vector<Replica::Descriptor> replicas,
                        uint64_t size = 128) {
    ObjectRecord record;
    record.tenant_id = TenantId(tenant);
    record.key = key;
    record.client_id = UUID{7, 7};
    record.put_start_time = std::chrono::system_clock::now();
    record.size = size;
    record.replicas = std::move(replicas);
    return record;
}

SegmentRecord MakeMemorySegment(UUID id, const std::string& endpoint,
                                uintptr_t base, size_t size) {
    SegmentRecord record;
    record.kind = SegmentKind::kMemory;
    record.id = id;
    record.client_id = UUID{9, 9};
    record.name = "segment-" + UuidToString(id);
    record.base = base;
    record.size = size;
    record.te_endpoint = endpoint;
    record.protocol = "tcp";
    record.host_id = "host-1";
    return record;
}

SegmentRecord MakeLocalDiskSegment(const UUID& client_id) {
    SegmentRecord record;
    record.kind = SegmentKind::kLocalDisk;
    record.client_id = client_id;
    record.enable_offloading = true;
    record.size = 1024;
    return record;
}

TEST(LocalCheckpointTest, UpsertFindAndEraseObjects) {
    LocalCheckpoint checkpoint;
    EXPECT_TRUE(checkpoint.Empty());
    EXPECT_FALSE(checkpoint.HasData());

    checkpoint.UpsertObject(
        MakeObject("tenant-a", "key-1",
                   {MakeMemoryReplica(0x1800, "10.0.0.1:1234")}));
    checkpoint.UpsertObject(
        MakeObject("tenant-b", "key-1",
                   {MakeMemoryReplica(0x1800, "10.0.0.1:1234")}));

    ASSERT_EQ(checkpoint.ObjectCount(), 2u);
    EXPECT_TRUE(checkpoint.HasData());
    EXPECT_TRUE(checkpoint.FindObject(TenantId("tenant-a"), "key-1"));
    EXPECT_TRUE(checkpoint.FindObject(TenantId("tenant-b"), "key-1"));
    EXPECT_FALSE(checkpoint.FindObject(TenantId("tenant-c"), "key-1"));

    EXPECT_TRUE(checkpoint.EraseObject(TenantId("tenant-a"), "key-1"));
    EXPECT_FALSE(checkpoint.EraseObject(TenantId("tenant-a"), "key-1"));
    EXPECT_EQ(checkpoint.ObjectCount(), 1u);
    ASSERT_EQ(checkpoint.ObjectsForTenant(TenantId("tenant-b")).size(), 1u);
    EXPECT_TRUE(checkpoint.ObjectsForTenant(TenantId("tenant-a")).empty());
}

TEST(LocalCheckpointTest, UpsertAndEraseSegments) {
    LocalCheckpoint checkpoint;
    checkpoint.UpsertSegment(
        MakeMemorySegment(UUID{1, 1}, "10.0.0.1:1234", 0x1000, 0x1000));
    ASSERT_EQ(checkpoint.SegmentCount(), 1u);
    EXPECT_TRUE(checkpoint.FindSegment(UUID{1, 1}));
    EXPECT_TRUE(checkpoint.EraseSegment(UUID{1, 1}));
    EXPECT_FALSE(checkpoint.EraseSegment(UUID{1, 1}));

    const UUID client{42, 42};
    checkpoint.UpsertSegment(MakeLocalDiskSegment(client));
    auto record = checkpoint.FindSegment(client);
    ASSERT_TRUE(record.has_value());
    EXPECT_EQ(record->id, client);
    EXPECT_EQ(checkpoint.SegmentCount(), 1u);
}

TEST(LocalCheckpointTest, PeerWinsAndLocalOnlyRecordsSurviveUntilCleanup) {
    LocalCheckpoint checkpoint;
    checkpoint.SetIncarnation("inc-1");
    ASSERT_TRUE(checkpoint.SetApplied(10));

    const UUID segment_id{1, 1};
    checkpoint.UpsertSegment(
        MakeMemorySegment(segment_id, "10.0.0.1:1234", 0x1000, 0x1000));
    checkpoint.UpsertObject(MakeObject(
        "t", "peer-key", {MakeMemoryReplica(0x1800, "10.0.0.1:1234")}, 1));
    checkpoint.UpsertObject(MakeObject(
        "t", "local-only", {MakeMemoryReplica(0x1900, "10.0.0.1:1234")}, 2));

    checkpoint.BeginMerge("inc-2", 100);
    EXPECT_FALSE(checkpoint.merge_complete());
    EXPECT_TRUE(checkpoint.merge_in_progress());
    EXPECT_EQ(checkpoint.applied_seq(), 10u);
    EXPECT_EQ(checkpoint.incarnation(), "inc-1");

    ASSERT_TRUE(checkpoint.MergeObject(MakeObject(
        "t", "peer-key", {MakeMemoryReplica(0x2800, "10.0.0.1:1234")}, 99)));
    const auto merged =
        checkpoint.FindObject(TenantId("t"), "peer-key");
    ASSERT_TRUE(merged.has_value());
    EXPECT_EQ(merged->size, 99u);
    // The local-only object and segment stay until the cleanup.
    EXPECT_EQ(checkpoint.ObjectCount(), 2u);
    EXPECT_TRUE(checkpoint.FindSegment(segment_id));

    ASSERT_TRUE(checkpoint.MarkMergeInstalled());
    const auto erased = checkpoint.EraseResiduals();
    EXPECT_EQ(erased.objects, 1u);
    EXPECT_EQ(erased.segments, 1u);
    EXPECT_EQ(checkpoint.ObjectCount(), 1u);
    EXPECT_FALSE(checkpoint.FindObject(TenantId("t"), "local-only"));
    EXPECT_TRUE(checkpoint.FindSegment(segment_id) == std::nullopt);

    ASSERT_TRUE(checkpoint.CompleteMerge());
    EXPECT_TRUE(checkpoint.merge_complete());
    EXPECT_FALSE(checkpoint.merge_in_progress());
    EXPECT_EQ(checkpoint.applied_seq(), 100u);
    EXPECT_EQ(checkpoint.incarnation(), "inc-2");
}

TEST(LocalCheckpointTest, EmptyPeerCheckpointCleansAllLocalObjects) {
    LocalCheckpoint checkpoint;
    checkpoint.UpsertObject(MakeObject(
        "t", "local-only", {MakeMemoryReplica(0x1800, "10.0.0.1:1234")}));

    checkpoint.BeginMerge("inc-2", 0);
    ASSERT_TRUE(checkpoint.MarkMergeInstalled());
    EXPECT_EQ(checkpoint.EraseResiduals().objects, 1u);
    ASSERT_TRUE(checkpoint.CompleteMerge());
    EXPECT_TRUE(checkpoint.Empty());
    EXPECT_TRUE(checkpoint.merge_complete());
}

TEST(LocalCheckpointTest, AbortedMergeKeepsLocalRecordsAndSkipsCleanup) {
    LocalCheckpoint checkpoint;
    checkpoint.SetIncarnation("inc-1");
    ASSERT_TRUE(checkpoint.SetApplied(10));
    checkpoint.UpsertObject(MakeObject(
        "t", "local-only", {MakeMemoryReplica(0x1800, "10.0.0.1:1234")}));

    checkpoint.BeginMerge("inc-2", 100);
    ASSERT_TRUE(checkpoint.MergeObject(MakeObject(
        "t", "peer-key", {MakeMemoryReplica(0x1900, "10.0.0.1:1234")})));
    ASSERT_TRUE(checkpoint.AbortMerge());

    EXPECT_FALSE(checkpoint.merge_complete());
    EXPECT_FALSE(checkpoint.merge_in_progress());
    EXPECT_EQ(checkpoint.applied_seq(), 10u);
    EXPECT_EQ(checkpoint.incarnation(), "inc-1");
    EXPECT_EQ(checkpoint.ObjectCount(), 2u);
    EXPECT_FALSE(checkpoint.CompleteMerge());
    EXPECT_FALSE(checkpoint.MergeObject(MakeObject(
        "t", "late", {MakeMemoryReplica(0x1a00, "10.0.0.1:1234")})));
    EXPECT_EQ(checkpoint.EraseResiduals().objects, 0u);
    EXPECT_EQ(checkpoint.ObjectCount(), 2u);
}

TEST(LocalCheckpointTest, SetAppliedIsRefusedDuringMerge) {
    LocalCheckpoint checkpoint;
    checkpoint.BeginMerge("inc-2", 100);
    EXPECT_FALSE(checkpoint.SetApplied(101));
    EXPECT_FALSE(checkpoint.SetIncarnation("inc-3"));
    EXPECT_EQ(checkpoint.applied_seq(), 0u);
    ASSERT_TRUE(checkpoint.CompleteMerge());
    EXPECT_TRUE(checkpoint.SetApplied(101));
    EXPECT_TRUE(checkpoint.SetIncarnation("inc-3"));
}

TEST(LocalCheckpointTest, UnmountMemorySegmentRemovesReplicasAndObjects) {
    LocalCheckpoint checkpoint;
    const UUID segment_one{1, 1};
    const UUID segment_two{2, 2};
    checkpoint.UpsertSegment(
        MakeMemorySegment(segment_one, "10.0.0.1:1234", 0x1000, 0x1000));
    checkpoint.UpsertSegment(
        MakeMemorySegment(segment_two, "10.0.0.2:1234", 0x2000, 0x1000));

    // Two replicas: losing one keeps the object.
    checkpoint.UpsertObject(MakeObject(
        "t", "two-replicas",
        {MakeMemoryReplica(0x1800, "10.0.0.1:1234"),
         MakeMemoryReplica(0x2800, "10.0.0.2:1234")}));
    // Last replica lives on the unmounted segment.
    checkpoint.UpsertObject(MakeObject(
        "t", "only-one",
        {MakeMemoryReplica(0x1900, "10.0.0.1:1234")}));

    ASSERT_TRUE(checkpoint.ApplyUnmount(segment_one));
    EXPECT_FALSE(checkpoint.FindSegment(segment_one));
    EXPECT_TRUE(checkpoint.FindSegment(segment_two));

    const auto kept = checkpoint.FindObject(TenantId("t"), "two-replicas");
    ASSERT_TRUE(kept.has_value());
    ASSERT_EQ(kept->replicas.size(), 1u);
    EXPECT_FALSE(checkpoint.FindObject(TenantId("t"), "only-one"));

    EXPECT_FALSE(checkpoint.ApplyUnmount(segment_one));
}

TEST(LocalCheckpointTest, UnmountLocalDiskSegmentMatchesOwnerClient) {
    LocalCheckpoint checkpoint;
    const UUID owner{42, 42};
    const UUID other_owner{43, 43};
    checkpoint.UpsertSegment(MakeLocalDiskSegment(owner));

    checkpoint.UpsertObject(MakeObject(
        "t", "mixed",
        {MakeLocalDiskReplica(owner), MakeLocalDiskReplica(other_owner)}));
    checkpoint.UpsertObject(MakeObject(
        "t", "owner-only", {MakeLocalDiskReplica(owner)}));

    ASSERT_TRUE(checkpoint.ApplyUnmount(owner));
    const auto mixed = checkpoint.FindObject(TenantId("t"), "mixed");
    ASSERT_TRUE(mixed.has_value());
    ASSERT_EQ(mixed->replicas.size(), 1u);
    const auto* local = std::get_if<LocalDiskDescriptor>(
        &mixed->replicas.front().descriptor_variant);
    ASSERT_NE(local, nullptr);
    EXPECT_EQ(local->client_id, other_owner);
    EXPECT_FALSE(checkpoint.FindObject(TenantId("t"), "owner-only"));
}

TEST(LocalCheckpointTest, SetDelMountUpdateAndSnapshot) {
    LocalCheckpoint checkpoint;
    checkpoint.ApplySet(MakeObject(
        "t", "key", {MakeMemoryReplica(0x1800, "10.0.0.1:1234")}));
    checkpoint.ApplyMount(
        MakeMemorySegment(UUID{1, 1}, "10.0.0.1:1234", 0x1000, 0x1000));
    EXPECT_TRUE(checkpoint.ApplyDel(TenantId("t"), "key"));
    EXPECT_FALSE(checkpoint.ApplyDel(TenantId("t"), "key"));

    auto segment = checkpoint.FindSegment(UUID{1, 1});
    ASSERT_TRUE(segment.has_value());
    segment->protocol = "rdma";
    EXPECT_TRUE(checkpoint.ApplyUpdate(*segment));
    EXPECT_EQ(checkpoint.FindSegment(UUID{1, 1})->protocol, "rdma");

    const auto objects = checkpoint.SnapshotObjects();
    const auto segments = checkpoint.SnapshotSegments();
    EXPECT_TRUE(objects.empty());
    ASSERT_EQ(segments.size(), 1u);

    checkpoint.Clear();
    EXPECT_TRUE(checkpoint.Empty());
    EXPECT_EQ(checkpoint.SegmentCount(), 0u);
    EXPECT_TRUE(checkpoint.merge_complete());
    EXPECT_EQ(checkpoint.applied_seq(), 0u);
    EXPECT_TRUE(checkpoint.incarnation().empty());
}

TEST(LocalCheckpointTest, SnapshotsAreCopies) {
    LocalCheckpoint checkpoint;
    checkpoint.UpsertObject(MakeObject(
        "t", "key", {MakeMemoryReplica(0x1800, "10.0.0.1:1234")}, 10));
    auto objects = checkpoint.SnapshotObjects();
    ASSERT_EQ(objects.size(), 1u);
    objects.front().size = 20;
    EXPECT_EQ(checkpoint.FindObject(TenantId("t"), "key")->size, 10u);
}

TEST(LocalCheckpointTest, LateBatchesCannotWriteOrFinishARetriedMerge) {
    LocalCheckpoint checkpoint;
    const auto old = checkpoint.BeginMerge("same-leader", 20);
    ASSERT_TRUE(checkpoint.AbortMerge(old));
    const auto retry = checkpoint.BeginMerge("same-leader", 20);
    ASSERT_NE(retry, old);
    EXPECT_FALSE(checkpoint.MergeShard(
        0, {MakeObject("t", "late", {MakeMemoryReplica(0x1000, "ep")})}, old));
    const auto segment = MakeMemorySegment({2, 3}, "ep", 0x1000, 0x1000);
    EXPECT_FALSE(checkpoint.MergeSegment(segment, old));
    EXPECT_FALSE(checkpoint.EndParallelMerge(old));
    EXPECT_FALSE(checkpoint.MarkMergeInstalled(old));
    EXPECT_FALSE(checkpoint.AbortMerge(old));
    EXPECT_TRUE(checkpoint.merge_in_progress());
    EXPECT_EQ(checkpoint.ObjectCount(), 0u);
    EXPECT_EQ(checkpoint.SegmentCount(), 0u);
    ASSERT_TRUE(checkpoint.MergeSegment(segment, retry));
    ASSERT_TRUE(checkpoint.MarkMergeInstalled(retry));
    ASSERT_TRUE(checkpoint.CompleteMerge());
}

TEST(LocalCheckpointTest, MarkMergeInstalledAllowsCleanupBeforeComplete) {
    LocalCheckpoint checkpoint;
    checkpoint.SetIncarnation("inc-1");
    ASSERT_TRUE(checkpoint.SetApplied(10));
    checkpoint.UpsertObject(MakeObject(
        "t", "local-only", {MakeMemoryReplica(0x1800, "10.0.0.1:1234")}));

    checkpoint.BeginMerge("inc-2", 100);
    ASSERT_TRUE(checkpoint.MergeObject(MakeObject(
        "t", "peer-key", {MakeMemoryReplica(0x1900, "10.0.0.1:1234")})));
    ASSERT_TRUE(checkpoint.MarkMergeInstalled());
    EXPECT_FALSE(checkpoint.merge_complete());
    EXPECT_EQ(checkpoint.applied_seq(), 10u);
    EXPECT_EQ(checkpoint.incarnation(), "inc-1");

    EXPECT_EQ(checkpoint.EraseResiduals().objects, 1u);
    EXPECT_TRUE(checkpoint.FindObject(TenantId("t"), "peer-key"));
    EXPECT_TRUE(checkpoint.CompleteMerge());
    EXPECT_TRUE(checkpoint.merge_complete());
    EXPECT_EQ(checkpoint.applied_seq(), 100u);
    EXPECT_EQ(checkpoint.incarnation(), "inc-2");
}

TEST(LocalCheckpointTest, AbortedInstalledMergeSkipsCleanup) {
    LocalCheckpoint checkpoint;
    checkpoint.UpsertObject(MakeObject(
        "t", "local-only", {MakeMemoryReplica(0x1800, "10.0.0.1:1234")}));
    checkpoint.BeginMerge("inc-2", 100);
    ASSERT_TRUE(checkpoint.MarkMergeInstalled());
    ASSERT_TRUE(checkpoint.AbortMerge());

    EXPECT_EQ(checkpoint.EraseResiduals().objects, 0u);
    EXPECT_EQ(checkpoint.ObjectCount(), 1u);
    EXPECT_FALSE(checkpoint.merge_complete());
}

// The cleanup runs only between the install and the completion: during the
// merge a record may still arrive, and after the completion WAL replay writes
// records no merge brought.
TEST(LocalCheckpointTest, ResidualCleanupOnlyBetweenInstallAndCompletion) {
    LocalCheckpoint checkpoint;
    checkpoint.UpsertObject(MakeObject(
        "t", "local-only", {MakeMemoryReplica(0x1800, "10.0.0.1:1234")}));
    EXPECT_EQ(checkpoint.EraseResiduals().objects, 0u);

    checkpoint.BeginMerge("inc-1", 0);
    EXPECT_EQ(checkpoint.EraseResiduals().objects, 0u);
    ASSERT_TRUE(checkpoint.MarkMergeInstalled());
    EXPECT_EQ(checkpoint.EraseResiduals().objects, 1u);
    ASSERT_TRUE(checkpoint.CompleteMerge());

    // Replayed after the merge: no merge number, but not a residual.
    checkpoint.ApplySet(MakeObject(
        "t", "replayed", {MakeMemoryReplica(0x1900, "10.0.0.1:1234")}));
    EXPECT_EQ(checkpoint.EraseResiduals().objects, 0u);
    EXPECT_TRUE(checkpoint.FindObject(TenantId("t"), "replayed"));
}

// Only the records of the installed merge stay: records an earlier,
// interrupted merge brought and records WAL replay wrote are residuals once
// the next checkpoint does not have them; a record the next merge brings
// again stays.
TEST(LocalCheckpointTest, ResidualCleanupKeepsOnlyTheInstalledMergeRecords) {
    const auto replica = [] {
        return std::vector<Replica::Descriptor>{
            MakeMemoryReplica(0x1800, "10.0.0.1:1234")};
    };
    LocalCheckpoint checkpoint;
    checkpoint.BeginMerge("inc-1", 10);
    ASSERT_TRUE(checkpoint.MergeObject(MakeObject("t", "first", replica())));
    ASSERT_TRUE(checkpoint.MarkMergeInstalled());
    ASSERT_TRUE(checkpoint.CompleteMerge());
    checkpoint.ApplySet(MakeObject("t", "replayed", replica()));

    // Interrupted: brings "kept" and "dropped", and a segment.
    checkpoint.BeginMerge("inc-2", 20);
    ASSERT_TRUE(checkpoint.MergeObject(MakeObject("t", "kept", replica())));
    ASSERT_TRUE(checkpoint.MergeObject(MakeObject("t", "dropped", replica())));
    ASSERT_TRUE(checkpoint.MergeSegment(
        MakeMemorySegment(UUID{1, 1}, "10.0.0.1:1234", 0x1000, 0x1000)));
    ASSERT_TRUE(checkpoint.AbortMerge());

    // The next checkpoint has "kept" and another segment only.
    checkpoint.BeginMerge("inc-2", 30);
    ASSERT_TRUE(checkpoint.MergeObject(MakeObject("t", "kept", replica())));
    ASSERT_TRUE(checkpoint.MergeSegment(
        MakeMemorySegment(UUID{2, 2}, "10.0.0.2:1234", 0x2000, 0x1000)));
    ASSERT_TRUE(checkpoint.MarkMergeInstalled());
    const auto erased = checkpoint.EraseResiduals();
    EXPECT_EQ(erased.objects, 3u);
    EXPECT_EQ(erased.segments, 1u);
    ASSERT_TRUE(checkpoint.CompleteMerge());

    EXPECT_EQ(checkpoint.ObjectCount(), 1u);
    EXPECT_TRUE(checkpoint.FindObject(TenantId("t"), "kept"));
    EXPECT_FALSE(checkpoint.FindSegment(UUID{1, 1}));
    EXPECT_TRUE(checkpoint.FindSegment(UUID{2, 2}));
    EXPECT_EQ(checkpoint.applied_seq(), 30u);
}

TEST(LocalCheckpointTest, WalCaughtUpTracksMergeAndPullProgress) {
    LocalCheckpoint checkpoint;
    EXPECT_TRUE(checkpoint.wal_caught_up());

    checkpoint.BeginMerge("inc-1", 10);
    EXPECT_FALSE(checkpoint.wal_caught_up());
    // Pull progress is ignored while the merge is running.
    checkpoint.NoteWalProgress(10);
    EXPECT_FALSE(checkpoint.wal_caught_up());
    ASSERT_TRUE(checkpoint.MarkMergeInstalled());
    ASSERT_TRUE(checkpoint.CompleteMerge());
    EXPECT_FALSE(checkpoint.wal_caught_up());

    checkpoint.NoteWalProgress(12);
    EXPECT_FALSE(checkpoint.wal_caught_up());
    ASSERT_TRUE(checkpoint.SetApplied(12));
    checkpoint.NoteWalProgress(12);
    EXPECT_TRUE(checkpoint.wal_caught_up());
    // The leader moved on and the next pull has not applied it yet.
    checkpoint.NoteWalProgress(13);
    EXPECT_FALSE(checkpoint.wal_caught_up());
}

TEST(LocalCheckpointTest, AbortedMergeIsNotCaughtUp) {
    LocalCheckpoint checkpoint;
    checkpoint.BeginMerge("inc-1", 10);
    ASSERT_TRUE(checkpoint.AbortMerge());
    checkpoint.NoteWalProgress(0);
    EXPECT_FALSE(checkpoint.merge_complete());
    EXPECT_FALSE(checkpoint.wal_caught_up());
}

TEST(LocalCheckpointTest, PublishDrainedStateCompletesInterruptedMerge) {
    LocalCheckpoint checkpoint;
    checkpoint.BeginMerge("old-leader", 7);
    ASSERT_TRUE(checkpoint.AbortMerge());
    ASSERT_FALSE(checkpoint.merge_complete());

    // A node that served its own WAL owns a complete state of that WAL.
    checkpoint.PublishDrainedState("own-wal", 99);
    EXPECT_TRUE(checkpoint.merge_complete());
    EXPECT_FALSE(checkpoint.merge_in_progress());
    EXPECT_TRUE(checkpoint.wal_caught_up());
    EXPECT_EQ(checkpoint.incarnation(), "own-wal");
    EXPECT_EQ(checkpoint.applied_seq(), 99u);
}

}  // namespace
}  // namespace mooncake::ha::simple_ha
