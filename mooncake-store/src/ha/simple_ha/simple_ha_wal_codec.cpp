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

#include <utility>

#include <ylt/struct_pack.hpp>

namespace mooncake::ha::simple_ha {
namespace {

UUID MakeUuid(uint64_t first, uint64_t second) { return UUID{first, second}; }

int64_t ToMillis(const std::chrono::system_clock::time_point& time) {
    return std::chrono::duration_cast<std::chrono::milliseconds>(
               time.time_since_epoch())
        .count();
}

std::chrono::system_clock::time_point FromMillis(int64_t millis) {
    return std::chrono::system_clock::time_point(
        std::chrono::milliseconds(millis));
}

ReplicaRecordWire ToWire(const Replica::Descriptor& replica) {
    ReplicaRecordWire wire;
    wire.id = replica.id;
    wire.status = static_cast<uint8_t>(replica.status);

    if (const auto* memory =
            std::get_if<MemoryDescriptor>(&replica.descriptor_variant)) {
        wire.type = static_cast<uint8_t>(ReplicaType::MEMORY);
        wire.buffer_size = memory->buffer_descriptor.size_;
        wire.buffer_address = memory->buffer_descriptor.buffer_address_;
        wire.protocol = memory->buffer_descriptor.protocol_;
        wire.transport_endpoint =
            memory->buffer_descriptor.transport_endpoint_;
    } else if (const auto* nof =
                   std::get_if<NoFDescriptor>(&replica.descriptor_variant)) {
        wire.type = static_cast<uint8_t>(ReplicaType::NOF_SSD);
        wire.buffer_size = nof->buffer_descriptor.size_;
        wire.buffer_address = nof->buffer_descriptor.buffer_address_;
        wire.protocol = nof->buffer_descriptor.protocol_;
        wire.transport_endpoint = nof->buffer_descriptor.transport_endpoint_;
    } else if (const auto* disk =
                   std::get_if<DiskDescriptor>(&replica.descriptor_variant)) {
        wire.type = static_cast<uint8_t>(ReplicaType::DISK);
        wire.file_path = disk->file_path;
        wire.object_size = disk->object_size;
    } else if (const auto* local =
                   std::get_if<LocalDiskDescriptor>(
                       &replica.descriptor_variant)) {
        wire.type = static_cast<uint8_t>(ReplicaType::LOCAL_DISK);
        wire.client_id_first = local->client_id.first;
        wire.client_id_second = local->client_id.second;
        wire.object_size = local->object_size;
        wire.transport_endpoint = local->transport_endpoint;
        // The value's location (mem1_ssd_ecN, erasure-coding.md 4.2), in the
        // two fields a LOCAL_DISK record has no other use for, so the format
        // stays the same and an older decoder ignores it. Both are 0 without
        // a location, as before it.
        wire.buffer_address = DiskLocationBucketId(local->disk_loc);
        wire.offset = DiskLocationOffset(local->disk_loc);
    } else if (const auto* dfs =
                   std::get_if<DistributedFSDescriptor>(
                       &replica.descriptor_variant)) {
        wire.type = static_cast<uint8_t>(ReplicaType::DFS);
        wire.file_path = dfs->file_path;
        wire.offset = dfs->offset;
        wire.object_size = dfs->object_size;
        wire.aligned_size = dfs->aligned_size;
        wire.shard_idx = dfs->shard_idx;
    }
    return wire;
}

// Takes the wire record by rvalue: its strings move into the descriptor.
tl::expected<Replica::Descriptor, std::string> FromWire(
    ReplicaRecordWire&& wire) {
    Replica::Descriptor replica;
    replica.id = wire.id;
    replica.status = static_cast<ReplicaStatus>(wire.status);

    switch (static_cast<ReplicaType>(wire.type)) {
        case ReplicaType::MEMORY: {
            MemoryDescriptor memory;
            memory.buffer_descriptor.size_ = wire.buffer_size;
            memory.buffer_descriptor.buffer_address_ = wire.buffer_address;
            memory.buffer_descriptor.protocol_ = std::move(wire.protocol);
            memory.buffer_descriptor.transport_endpoint_ =
                std::move(wire.transport_endpoint);
            replica.descriptor_variant = std::move(memory);
            break;
        }
        case ReplicaType::NOF_SSD: {
            NoFDescriptor nof;
            nof.buffer_descriptor.size_ = wire.buffer_size;
            nof.buffer_descriptor.buffer_address_ = wire.buffer_address;
            nof.buffer_descriptor.protocol_ = std::move(wire.protocol);
            nof.buffer_descriptor.transport_endpoint_ =
                std::move(wire.transport_endpoint);
            replica.descriptor_variant = std::move(nof);
            break;
        }
        case ReplicaType::DISK: {
            DiskDescriptor disk;
            disk.file_path = std::move(wire.file_path);
            disk.object_size = wire.object_size;
            replica.descriptor_variant = std::move(disk);
            break;
        }
        case ReplicaType::LOCAL_DISK: {
            LocalDiskDescriptor local;
            local.client_id =
                MakeUuid(wire.client_id_first, wire.client_id_second);
            local.object_size = wire.object_size;
            local.transport_endpoint = std::move(wire.transport_endpoint);
            // No location from an older encoder (both fields 0), nor for
            // values that do not fit.
            local.disk_loc = PackDiskLocation(wire.buffer_address, wire.offset);
            replica.descriptor_variant = std::move(local);
            break;
        }
        case ReplicaType::DFS: {
            DistributedFSDescriptor dfs;
            dfs.file_path = std::move(wire.file_path);
            dfs.offset = wire.offset;
            dfs.object_size = wire.object_size;
            dfs.aligned_size = wire.aligned_size;
            dfs.shard_idx = wire.shard_idx;
            replica.descriptor_variant = std::move(dfs);
            break;
        }
        case ReplicaType::ALL:
            return tl::make_unexpected(
                "Invalid WAL replica type: ALL is not a descriptor type");
        default:
            return tl::make_unexpected("Invalid WAL replica type");
    }
    return replica;
}

ObjectRecordWire ToWire(const ObjectRecord& record) {
    ObjectRecordWire wire;
    wire.tenant_id = record.tenant_id.value();
    wire.key = record.key;
    wire.client_id_first = record.client_id.first;
    wire.client_id_second = record.client_id.second;
    wire.put_start_time_ms = ToMillis(record.put_start_time);
    wire.size = record.size;
    wire.has_object_checksum = record.object_checksum.has_value();
    if (record.object_checksum) {
        wire.object_checksum = *record.object_checksum;
    }
    wire.data_type = static_cast<uint8_t>(record.data_type);
    wire.group_id = record.group_id;
    wire.hard_pinned = record.hard_pinned;
    wire.replicas.reserve(record.replicas.size());
    for (const auto& replica : record.replicas) {
        wire.replicas.push_back(ToWire(replica));
    }
    return wire;
}

// Takes the wire record by rvalue: its strings move into the record.
tl::expected<ObjectRecord, std::string> FromWire(ObjectRecordWire&& wire) {
    ObjectRecord record;
    record.tenant_id = TenantId(std::move(wire.tenant_id));
    record.key = std::move(wire.key);
    record.client_id = MakeUuid(wire.client_id_first, wire.client_id_second);
    record.put_start_time = FromMillis(wire.put_start_time_ms);
    record.size = wire.size;
    if (wire.has_object_checksum) {
        record.object_checksum = wire.object_checksum;
    }
    record.data_type = static_cast<ObjectDataType>(wire.data_type);
    record.group_id = std::move(wire.group_id);
    record.hard_pinned = wire.hard_pinned;
    record.replicas.reserve(wire.replicas.size());
    for (auto& replica : wire.replicas) {
        auto converted = FromWire(std::move(replica));
        if (!converted) {
            return tl::make_unexpected(converted.error());
        }
        record.replicas.push_back(std::move(*converted));
    }
    return record;
}

SegmentRecordWire ToWire(const SegmentRecord& record) {
    SegmentRecordWire wire;
    wire.kind = static_cast<uint8_t>(record.kind);
    wire.id_first = record.id.first;
    wire.id_second = record.id.second;
    wire.client_id_first = record.client_id.first;
    wire.client_id_second = record.client_id.second;
    wire.name = record.name;
    wire.base = static_cast<uint64_t>(record.base);
    wire.size = static_cast<uint64_t>(record.size);
    wire.te_endpoint = record.te_endpoint;
    wire.protocol = record.protocol;
    wire.host_id = record.host_id;
    wire.enable_offloading = record.enable_offloading;
    return wire;
}

SegmentRecord FromWire(const SegmentRecordWire& wire) {
    SegmentRecord record;
    record.kind = static_cast<SegmentKind>(wire.kind);
    record.id = MakeUuid(wire.id_first, wire.id_second);
    record.client_id =
        MakeUuid(wire.client_id_first, wire.client_id_second);
    record.name = wire.name;
    record.base = static_cast<uintptr_t>(wire.base);
    record.size = static_cast<size_t>(wire.size);
    record.te_endpoint = wire.te_endpoint;
    record.protocol = wire.protocol;
    record.host_id = wire.host_id;
    record.enable_offloading = wire.enable_offloading;
    return record;
}

WalEntryWire ToWire(const WalEntry& entry) {
    WalEntryWire wire;
    wire.seq = entry.seq;
    wire.op = static_cast<uint8_t>(entry.op);
    switch (entry.op) {
        case WalOp::kSetObject:
            if (const auto* object =
                    std::get_if<ObjectRecord>(&entry.payload)) {
                wire.object = ToWire(*object);
            }
            break;
        case WalOp::kDelObject:
            if (const auto* del = std::get_if<WalDelObject>(&entry.payload)) {
                wire.tenant_id = del->tenant_id.value();
                wire.key = del->key;
            }
            break;
        case WalOp::kMountSegment:
        case WalOp::kUpdateSegment:
            if (const auto* segment =
                    std::get_if<SegmentRecord>(&entry.payload)) {
                wire.segment = ToWire(*segment);
            }
            break;
        case WalOp::kUnmountSegment:
            if (const auto* unmount =
                    std::get_if<WalUnmountSegment>(&entry.payload)) {
                wire.segment_id_first = unmount->segment_id.first;
                wire.segment_id_second = unmount->segment_id.second;
            }
            break;
    }
    return wire;
}

}  // namespace

std::vector<uint8_t> EncodeWalEntry(const WalEntry& entry) {
    return struct_pack::serialize<std::vector<uint8_t>>(ToWire(entry));
}

tl::expected<WalEntry, std::string> DecodeWalEntry(
    const std::vector<uint8_t>& encoded) {
    WalEntryWire wire;
    if (struct_pack::deserialize_to(wire, encoded) !=
        struct_pack::errc::ok) {
        return tl::make_unexpected("Invalid Simple HA WAL entry payload");
    }
    if (wire.seq == 0) {
        return tl::make_unexpected("Invalid Simple HA WAL sequence 0");
    }

    WalEntry entry;
    entry.seq = wire.seq;
    const uint8_t op = wire.op;
    if (op > static_cast<uint8_t>(WalOp::kUpdateSegment)) {
        return tl::make_unexpected("Invalid Simple HA WAL op");
    }
    entry.op = static_cast<WalOp>(op);
    switch (entry.op) {
        case WalOp::kSetObject: {
            auto object = FromWire(std::move(wire.object));
            if (!object) {
                return tl::make_unexpected(object.error());
            }
            entry.payload = std::move(*object);
            break;
        }
        case WalOp::kDelObject:
            entry.payload = WalDelObject{TenantId(std::move(wire.tenant_id)),
                                         std::move(wire.key)};
            break;
        case WalOp::kMountSegment:
        case WalOp::kUpdateSegment:
            if (wire.segment.kind >
                static_cast<uint8_t>(SegmentKind::kLocalDisk)) {
                return tl::make_unexpected("Invalid Simple HA segment kind");
            }
            entry.payload = FromWire(wire.segment);
            break;
        case WalOp::kUnmountSegment:
            entry.payload = WalUnmountSegment{MakeUuid(
                wire.segment_id_first, wire.segment_id_second)};
            break;
    }
    return entry;
}

std::vector<uint8_t> EncodeObjectRecords(
    const std::vector<ObjectRecord>& records) {
    ObjectRecordsWire wire;
    wire.objects.reserve(records.size());
    for (const auto& record : records) {
        wire.objects.push_back(ToWire(record));
    }
    return struct_pack::serialize<std::vector<uint8_t>>(wire);
}

tl::expected<std::vector<ObjectRecord>, std::string> DecodeObjectRecords(
    const std::vector<uint8_t>& encoded) {
    ObjectRecordsWire wire;
    if (struct_pack::deserialize_to(wire, encoded) !=
        struct_pack::errc::ok) {
        return tl::make_unexpected(
            "Invalid Simple HA checkpoint object payload");
    }
    std::vector<ObjectRecord> records;
    records.reserve(wire.objects.size());
    for (auto& object : wire.objects) {
        auto decoded = FromWire(std::move(object));
        if (!decoded) {
            return tl::make_unexpected(decoded.error());
        }
        records.push_back(std::move(*decoded));
    }
    return records;
}

std::vector<uint8_t> EncodeSegmentRecords(
    const std::vector<SegmentRecord>& records) {
    SegmentRecordsWire wire;
    wire.segments.reserve(records.size());
    for (const auto& record : records) {
        wire.segments.push_back(ToWire(record));
    }
    return struct_pack::serialize<std::vector<uint8_t>>(wire);
}

tl::expected<std::vector<SegmentRecord>, std::string> DecodeSegmentRecords(
    const std::vector<uint8_t>& encoded) {
    SegmentRecordsWire wire;
    if (struct_pack::deserialize_to(wire, encoded) !=
        struct_pack::errc::ok) {
        return tl::make_unexpected(
            "Invalid Simple HA checkpoint segment payload");
    }
    std::vector<SegmentRecord> records;
    records.reserve(wire.segments.size());
    for (const auto& segment : wire.segments) {
        if (segment.kind > static_cast<uint8_t>(SegmentKind::kLocalDisk)) {
            return tl::make_unexpected("Invalid Simple HA segment kind");
        }
        records.push_back(FromWire(segment));
    }
    return records;
}

}  // namespace mooncake::ha::simple_ha
