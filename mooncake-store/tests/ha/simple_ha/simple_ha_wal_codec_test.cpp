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

#include "ha/simple_ha/simple_ha_wal_codec.h"

#include <gtest/gtest.h>

#include <ylt/struct_pack.hpp>

namespace mooncake::ha::simple_ha {
namespace {

Replica::Descriptor MakeMemoryReplica() {
    MemoryDescriptor memory;
    memory.buffer_descriptor.size_ = 128;
    memory.buffer_descriptor.buffer_address_ = 0x1234;
    memory.buffer_descriptor.protocol_ = "tcp";
    memory.buffer_descriptor.transport_endpoint_ = "10.0.0.1:1234";
    Replica::Descriptor replica;
    replica.id = 11;
    replica.descriptor_variant = memory;
    replica.status = ReplicaStatus::COMPLETE;
    return replica;
}

Replica::Descriptor MakeNoFReplica() {
    NoFDescriptor nof;
    nof.buffer_descriptor.size_ = 256;
    nof.buffer_descriptor.buffer_address_ = 0x5678;
    nof.buffer_descriptor.protocol_ = "rdma";
    nof.buffer_descriptor.transport_endpoint_ = "10.0.0.2:1234";
    Replica::Descriptor replica;
    replica.id = 12;
    replica.descriptor_variant = nof;
    replica.status = ReplicaStatus::PROCESSING;
    return replica;
}

Replica::Descriptor MakeDiskReplica() {
    DiskDescriptor disk;
    disk.file_path = "/tmp/object";
    disk.object_size = 1024;
    Replica::Descriptor replica;
    replica.id = 13;
    replica.descriptor_variant = disk;
    replica.status = ReplicaStatus::COMPLETE;
    return replica;
}

Replica::Descriptor MakeLocalDiskReplica() {
    LocalDiskDescriptor local;
    local.client_id = UUID{21, 22};
    local.object_size = 2048;
    local.transport_endpoint = "10.0.0.3:1234";
    Replica::Descriptor replica;
    replica.id = 14;
    replica.descriptor_variant = local;
    replica.status = ReplicaStatus::COMPLETE;
    return replica;
}

Replica::Descriptor MakeDfsReplica() {
    DistributedFSDescriptor dfs;
    dfs.file_path = "/dfs/object";
    dfs.offset = 4096;
    dfs.object_size = 8192;
    dfs.aligned_size = 8192;
    dfs.shard_idx = 7;
    Replica::Descriptor replica;
    replica.id = 15;
    replica.descriptor_variant = dfs;
    replica.status = ReplicaStatus::COMPLETE;
    return replica;
}

ObjectRecord MakeObject() {
    ObjectRecord record;
    record.tenant_id = TenantId("tenant");
    record.key = "object-key";
    record.client_id = UUID{31, 32};
    record.put_start_time =
        std::chrono::system_clock::time_point(std::chrono::seconds(1234));
    record.size = 4096;
    record.object_checksum = 0xdeadbeef;
    record.data_type = ObjectDataType::KVCACHE;
    record.group_id = "group";
    record.hard_pinned = true;
    record.replicas = {MakeMemoryReplica(), MakeNoFReplica(),
                       MakeDiskReplica(), MakeLocalDiskReplica(),
                       MakeDfsReplica()};
    return record;
}

SegmentRecord MakeSegment() {
    SegmentRecord record;
    record.kind = SegmentKind::kMemory;
    record.id = UUID{41, 42};
    record.client_id = UUID{43, 44};
    record.name = "segment-name";
    record.base = 0x100000;
    record.size = 0x200000;
    record.te_endpoint = "10.0.0.4:1234";
    record.protocol = "tcp";
    record.host_id = "host";
    record.enable_offloading = true;
    return record;
}

TEST(SimpleHAWalCodecTest, RoundTripsSetObjectWithAllReplicaKinds) {
    const WalEntry entry{7, WalOp::kSetObject, MakeObject()};
    auto decoded = DecodeWalEntry(EncodeWalEntry(entry));
    ASSERT_TRUE(decoded.has_value());
    EXPECT_EQ(decoded->seq, 7u);
    EXPECT_EQ(decoded->op, WalOp::kSetObject);

    const auto& object = std::get<ObjectRecord>(decoded->payload);
    EXPECT_EQ(object.tenant_id.value(), "tenant");
    EXPECT_EQ(object.key, "object-key");
    EXPECT_EQ(object.client_id, (UUID{31, 32}));
    EXPECT_EQ(object.size, 4096u);
    EXPECT_EQ(object.object_checksum, 0xdeadbeefu);
    EXPECT_EQ(object.data_type, ObjectDataType::KVCACHE);
    EXPECT_EQ(object.group_id, "group");
    EXPECT_TRUE(object.hard_pinned);
    ASSERT_EQ(object.replicas.size(), 5u);

    ASSERT_TRUE(std::holds_alternative<MemoryDescriptor>(
        object.replicas[0].descriptor_variant));
    const auto& memory =
        std::get<MemoryDescriptor>(object.replicas[0].descriptor_variant);
    EXPECT_EQ(memory.buffer_descriptor.size_, 128u);
    EXPECT_EQ(memory.buffer_descriptor.buffer_address_, 0x1234u);
    EXPECT_EQ(memory.buffer_descriptor.transport_endpoint_, "10.0.0.1:1234");

    ASSERT_TRUE(std::holds_alternative<NoFDescriptor>(
        object.replicas[1].descriptor_variant));
    const auto& nof =
        std::get<NoFDescriptor>(object.replicas[1].descriptor_variant);
    EXPECT_EQ(nof.buffer_descriptor.protocol_, "rdma");

    ASSERT_TRUE(std::holds_alternative<DiskDescriptor>(
        object.replicas[2].descriptor_variant));
    EXPECT_EQ(std::get<DiskDescriptor>(object.replicas[2].descriptor_variant)
                  .file_path,
              "/tmp/object");

    ASSERT_TRUE(std::holds_alternative<LocalDiskDescriptor>(
        object.replicas[3].descriptor_variant));
    const auto& local =
        std::get<LocalDiskDescriptor>(object.replicas[3].descriptor_variant);
    EXPECT_EQ(local.client_id, (UUID{21, 22}));
    EXPECT_EQ(local.object_size, 2048u);

    ASSERT_TRUE(std::holds_alternative<DistributedFSDescriptor>(
        object.replicas[4].descriptor_variant));
    const auto& dfs = std::get<DistributedFSDescriptor>(
        object.replicas[4].descriptor_variant);
    EXPECT_EQ(dfs.offset, 4096u);
    EXPECT_EQ(dfs.shard_idx, 7);
}

TEST(SimpleHAWalCodecTest, RoundTripsDelMountUpdateUnmount) {
    const WalEntry del{1, WalOp::kDelObject,
                       WalDelObject{TenantId("tenant"), "key"}};
    auto decoded_del = DecodeWalEntry(EncodeWalEntry(del));
    ASSERT_TRUE(decoded_del.has_value());
    EXPECT_EQ(decoded_del->op, WalOp::kDelObject);
    EXPECT_EQ(std::get<WalDelObject>(decoded_del->payload).key, "key");

    for (WalOp op : {WalOp::kMountSegment, WalOp::kUpdateSegment}) {
        const WalEntry segment_entry{2, op, MakeSegment()};
        auto decoded = DecodeWalEntry(EncodeWalEntry(segment_entry));
        ASSERT_TRUE(decoded.has_value());
        EXPECT_EQ(decoded->op, op);
        const auto& segment = std::get<SegmentRecord>(decoded->payload);
        EXPECT_EQ(segment.id, (UUID{41, 42}));
        EXPECT_EQ(segment.client_id, (UUID{43, 44}));
        EXPECT_EQ(segment.base, 0x100000u);
        EXPECT_EQ(segment.size, 0x200000u);
        EXPECT_EQ(segment.protocol, "tcp");
        EXPECT_TRUE(segment.enable_offloading);
    }

    const WalEntry unmount{3, WalOp::kUnmountSegment,
                           WalUnmountSegment{UUID{51, 52}}};
    auto decoded_unmount = DecodeWalEntry(EncodeWalEntry(unmount));
    ASSERT_TRUE(decoded_unmount.has_value());
    EXPECT_EQ(std::get<WalUnmountSegment>(decoded_unmount->payload).segment_id,
              (UUID{51, 52}));
}

TEST(SimpleHAWalCodecTest, RejectsMalformedPayloads) {
    EXPECT_FALSE(DecodeWalEntry({1, 2, 3, 4}).has_value());

    WalEntryWire zero_seq;
    zero_seq.seq = 0;
    EXPECT_FALSE(
        DecodeWalEntry(struct_pack::serialize<std::vector<uint8_t>>(zero_seq))
            .has_value());

    WalEntryWire bad_op;
    bad_op.seq = 1;
    bad_op.op = 99;
    EXPECT_FALSE(
        DecodeWalEntry(struct_pack::serialize<std::vector<uint8_t>>(bad_op))
            .has_value());

    WalEntryWire bad_replica;
    bad_replica.seq = 1;
    bad_replica.op = static_cast<uint8_t>(WalOp::kSetObject);
    ReplicaRecordWire replica;
    replica.type = 77;
    bad_replica.object.replicas.push_back(replica);
    EXPECT_FALSE(DecodeWalEntry(
                     struct_pack::serialize<std::vector<uint8_t>>(bad_replica))
                     .has_value());

    WalEntryWire bad_kind;
    bad_kind.seq = 1;
    bad_kind.op = static_cast<uint8_t>(WalOp::kMountSegment);
    bad_kind.segment.kind = 99;
    EXPECT_FALSE(
        DecodeWalEntry(struct_pack::serialize<std::vector<uint8_t>>(bad_kind))
            .has_value());
}

// mem1_ssd_ecN (erasure-coding.md 4.2): a LOCAL_DISK record carries its
// value's location in buffer_address (the bucket) and offset, which it has
// no other use for. The format is unchanged: a record without a location is
// written as before, an older decoder skips the two fields, and an older
// encoder's record has no location.

ObjectRecord MakeLocalDiskObject(uint64_t disk_loc) {
    ObjectRecord record = MakeObject();
    auto local = MakeLocalDiskReplica();
    std::get<LocalDiskDescriptor>(local.descriptor_variant).disk_loc = disk_loc;
    record.replicas = {local};
    return record;
}

// The wire of MakeLocalDiskObject's record as the encoder wrote it before
// the locations, field by field.
WalEntryWire WireBeforeLocations(WalSeq seq) {
    WalEntryWire wire;
    wire.seq = seq;
    wire.op = static_cast<uint8_t>(WalOp::kSetObject);
    auto& object = wire.object;
    object.tenant_id = "tenant";
    object.key = "object-key";
    object.client_id_first = 31;
    object.client_id_second = 32;
    object.put_start_time_ms = 1234000;
    object.size = 4096;
    object.has_object_checksum = true;
    object.object_checksum = 0xdeadbeef;
    object.data_type = static_cast<uint8_t>(ObjectDataType::KVCACHE);
    object.group_id = "group";
    object.hard_pinned = true;
    ReplicaRecordWire replica;
    replica.type = static_cast<uint8_t>(ReplicaType::LOCAL_DISK);
    replica.status = static_cast<uint8_t>(ReplicaStatus::COMPLETE);
    replica.id = 14;
    replica.client_id_first = 21;
    replica.client_id_second = 22;
    replica.object_size = 2048;
    replica.transport_endpoint = "10.0.0.3:1234";
    object.replicas.push_back(replica);
    return wire;
}

uint64_t DecodedLocation(const std::vector<uint8_t>& encoded) {
    auto decoded = DecodeWalEntry(encoded);
    EXPECT_TRUE(decoded.has_value());
    if (!decoded.has_value()) return ~uint64_t{0};
    return std::get<ObjectRecord>(decoded->payload)
        .replicas.at(0)
        .get_local_disk_descriptor()
        .disk_loc;
}

TEST(SimpleHAWalCodecTest, LocalDiskLocationRoundTrips) {
    for (uint64_t disk_loc : {PackDiskLocation(1, 0), PackDiskLocation(7, 4096),
                              PackDiskLocation(0xffffffff, 0xffffffff)}) {
        const auto encoded = EncodeWalEntry(
            WalEntry{9, WalOp::kSetObject, MakeLocalDiskObject(disk_loc)});
        EXPECT_EQ(DecodedLocation(encoded), disk_loc);
        WalEntryWire wire;
        ASSERT_EQ(struct_pack::deserialize_to(wire, encoded),
                  struct_pack::errc::ok);
        ASSERT_EQ(wire.object.replicas.size(), 1u);
        EXPECT_EQ(wire.object.replicas[0].buffer_address,
                  DiskLocationBucketId(disk_loc));
        EXPECT_EQ(wire.object.replicas[0].offset, DiskLocationOffset(disk_loc));

        // A checkpoint page carries it the same way.
        auto records = DecodeObjectRecords(
            EncodeObjectRecords({MakeLocalDiskObject(disk_loc)}));
        ASSERT_TRUE(records.has_value());
        ASSERT_EQ(records->size(), 1u);
        EXPECT_EQ(
            (*records)[0].replicas.at(0).get_local_disk_descriptor().disk_loc,
            disk_loc);
    }
}

// Without a location (always, unless mem1_ssd_ecN), WAL entries and
// checkpoint pages are byte for byte what they were.
TEST(SimpleHAWalCodecTest, LocalDiskWithoutLocationIsEncodedAsBefore) {
    EXPECT_EQ(
        EncodeWalEntry(WalEntry{9, WalOp::kSetObject,
                                MakeLocalDiskObject(kNoDiskLocation)}),
        struct_pack::serialize<std::vector<uint8_t>>(WireBeforeLocations(9)));
    ObjectRecordsWire page;
    page.objects.push_back(WireBeforeLocations(9).object);
    EXPECT_EQ(EncodeObjectRecords({MakeLocalDiskObject(kNoDiskLocation)}),
              struct_pack::serialize<std::vector<uint8_t>>(page));
}

TEST(SimpleHAWalCodecTest, LocationAcrossVersions) {
    // From an older leader: no location.
    EXPECT_EQ(DecodedLocation(struct_pack::serialize<std::vector<uint8_t>>(
                  WireBeforeLocations(9))),
              kNoDiskLocation);

    // To an older standby: the record differs from one without a location
    // in the two fields only, which an older decoder does not read for
    // LOCAL_DISK.
    WalEntryWire wire;
    ASSERT_EQ(struct_pack::deserialize_to(
                  wire, EncodeWalEntry(WalEntry{
                            9, WalOp::kSetObject,
                            MakeLocalDiskObject(PackDiskLocation(7, 4096))})),
              struct_pack::errc::ok);
    ASSERT_EQ(wire.object.replicas.size(), 1u);
    wire.object.replicas[0].buffer_address = 0;
    wire.object.replicas[0].offset = 0;
    EXPECT_EQ(
        struct_pack::serialize<std::vector<uint8_t>>(wire),
        struct_pack::serialize<std::vector<uint8_t>>(WireBeforeLocations(9)));

    // A bucket or an offset beyond 32 bits is no location.
    for (const auto& [bucket, offset] :
         std::vector<std::pair<uint64_t, uint64_t>>{
             {uint64_t{1} << 32, 4096}, {7, uint64_t{1} << 32}, {0, 4096}}) {
        auto beyond = WireBeforeLocations(9);
        beyond.object.replicas[0].buffer_address = bucket;
        beyond.object.replicas[0].offset = offset;
        EXPECT_EQ(DecodedLocation(
                      struct_pack::serialize<std::vector<uint8_t>>(beyond)),
                  kNoDiskLocation)
            << bucket << "/" << offset;
    }
}

}  // namespace
}  // namespace mooncake::ha::simple_ha
