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

// On-disk format of a bucket file. See local-engine.md, section 4.1.
//
//   | obj0 (4 KiB aligned) | obj1 | ... | meta region (4 KiB aligned) |
//   | trailer (last 4 KiB) |
//
// All integers are little-endian.
#pragma once

#include <cstddef>
#include <cstdint>
#include <optional>
#include <string>
#include <string_view>
#include <vector>

namespace mooncake::v2::local_engine::bucket_format {

inline constexpr size_t kBlock = 4096;
inline constexpr uint64_t kMagic = 0x3154424b3256434dULL;  // "MCV2KBT1"
inline constexpr uint32_t kVersion = 1;
// ttl_ms of a kTtlForever value.
inline constexpr int64_t kForeverTtlMs = -1;

inline constexpr uint64_t AlignUp(uint64_t n, uint64_t a = kBlock) {
    return (n + a - 1) & ~(a - 1);
}
inline constexpr uint64_t AlignDown(uint64_t n, uint64_t a = kBlock) {
    return n & ~(a - 1);
}

// One object, as the meta region records it.
struct Record {
    std::string key;
    std::string meta;
    uint64_t offset = 0;
    uint64_t size = 0;
    uint32_t value_crc = 0;
    int64_t ttl_ms = 0;
    int64_t write_time_ms = 0;

    bool operator==(const Record&) const = default;
};

struct Trailer {
    uint32_t entry_count = 0;
    uint64_t bucket_id = 0;
    uint64_t meta_offset = 0;
    uint64_t meta_len = 0;
    uint32_t meta_crc = 0;

    bool operator==(const Trailer&) const = default;
};

// Where things go in a bucket holding values of these sizes. Each value
// starts at a multiple of `unit` (the medium's direct I/O alignment, a power
// of two up to kBlock); the meta region and the trailer at multiples of
// kBlock.
struct Layout {
    std::vector<uint64_t> offsets;
    uint64_t meta_offset = 0;
    uint64_t file_size = 0;
};
// `meta_len` is the encoded size of the meta region.
Layout PlanLayout(const std::vector<uint64_t>& sizes, uint64_t meta_len,
                  uint64_t unit);

// Encoded size of one record of the meta region.
size_t RecordSize(size_t key_len, size_t meta_len);
size_t EncodedMetaSize(const std::vector<Record>& records);
void EncodeMeta(const std::vector<Record>& records, char* out);
// nullopt if the region does not hold exactly `count` well-formed records.
std::optional<std::vector<Record>> DecodeMeta(std::string_view region,
                                              uint32_t count);
// A meta region whose count is not known (a copy of one without its
// trailer: a stripe's parity, erasure-coding.md 3.4): the well-formed
// records it holds exactly, nullopt if it does not.
std::optional<std::vector<Record>> DecodeMeta(std::string_view region);

// Writes a full kBlock-sized trailer block.
void EncodeTrailer(const Trailer& trailer, char* block);
// nullopt on a wrong magic, version or checksum.
std::optional<Trailer> DecodeTrailer(const char* block);
// The trailer_crc its block holds: over its other fields, the meta region's
// crc among them, so that it tells a bucket from another of the same id.
uint32_t TrailerCrc(const Trailer& trailer);

std::string FileName(uint64_t bucket_id);
std::optional<uint64_t> ParseFileName(std::string_view name);

}  // namespace mooncake::v2::local_engine::bucket_format
