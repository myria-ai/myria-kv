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

#include <cstdint>
#include <string>
#include <vector>

#include <ylt/util/tl/expected.hpp>

#include "ha/simple_ha/wal_ring.h"

namespace mooncake::ha::simple_ha {

// Portable representation of one replica. Replica::Descriptor contains
// uintptr_t and is only used in memory; the wire form is fixed-width.
struct ReplicaRecordWire {
    uint8_t type{0};
    uint8_t status{0};
    uint64_t id{0};
    uint64_t buffer_size{0};
    uint64_t buffer_address{0};
    std::string protocol;
    std::string transport_endpoint;
    std::string file_path;
    uint64_t object_size{0};
    uint64_t offset{0};
    uint64_t aligned_size{0};
    int32_t shard_idx{0};
    uint64_t client_id_first{0};
    uint64_t client_id_second{0};

    YLT_REFL(ReplicaRecordWire, type, status, id, buffer_size, buffer_address,
             protocol, transport_endpoint, file_path, object_size, offset,
             aligned_size, shard_idx, client_id_first, client_id_second);
};

struct ObjectRecordWire {
    std::string tenant_id;
    std::string key;
    uint64_t client_id_first{0};
    uint64_t client_id_second{0};
    int64_t put_start_time_ms{0};
    uint64_t size{0};
    bool has_object_checksum{false};
    uint64_t object_checksum{0};
    uint8_t data_type{0};
    std::string group_id;
    bool hard_pinned{false};
    std::vector<ReplicaRecordWire> replicas;

    YLT_REFL(ObjectRecordWire, tenant_id, key, client_id_first,
             client_id_second, put_start_time_ms, size, has_object_checksum,
             object_checksum, data_type, group_id, hard_pinned, replicas);
};

struct SegmentRecordWire {
    uint8_t kind{0};
    uint64_t id_first{0};
    uint64_t id_second{0};
    uint64_t client_id_first{0};
    uint64_t client_id_second{0};
    std::string name;
    uint64_t base{0};
    uint64_t size{0};
    std::string te_endpoint;
    std::string protocol;
    std::string host_id;
    bool enable_offloading{false};

    YLT_REFL(SegmentRecordWire, kind, id_first, id_second, client_id_first,
             client_id_second, name, base, size, te_endpoint, protocol,
             host_id, enable_offloading);
};

struct WalEntryWire {
    uint64_t seq{0};
    uint8_t op{0};
    ObjectRecordWire object;
    std::string tenant_id;
    std::string key;
    SegmentRecordWire segment;
    uint64_t segment_id_first{0};
    uint64_t segment_id_second{0};

    YLT_REFL(WalEntryWire, seq, op, object, tenant_id, key, segment,
             segment_id_first, segment_id_second);
};

struct ObjectRecordsWire {
    std::vector<ObjectRecordWire> objects;
    YLT_REFL(ObjectRecordsWire, objects);
};

struct SegmentRecordsWire {
    std::vector<SegmentRecordWire> segments;
    YLT_REFL(SegmentRecordsWire, segments);
};

std::vector<uint8_t> EncodeWalEntry(const WalEntry& entry);

tl::expected<WalEntry, std::string> DecodeWalEntry(
    const std::vector<uint8_t>& encoded);

// Checkpoint pages carry a batch of object records for one (tenant, shard)
// or the segment snapshot taken at BeginCheckpoint.
std::vector<uint8_t> EncodeObjectRecords(
    const std::vector<ObjectRecord>& records);
tl::expected<std::vector<ObjectRecord>, std::string> DecodeObjectRecords(
    const std::vector<uint8_t>& encoded);

std::vector<uint8_t> EncodeSegmentRecords(
    const std::vector<SegmentRecord>& records);
tl::expected<std::vector<SegmentRecord>, std::string> DecodeSegmentRecords(
    const std::vector<uint8_t>& encoded);

}  // namespace mooncake::ha::simple_ha
