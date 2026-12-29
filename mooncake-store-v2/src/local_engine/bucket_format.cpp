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

#include "local_engine/bucket_format.h"

#include <cstring>

#include "mooncake_v2/common/crc32c.h"

namespace mooncake::v2::local_engine::bucket_format {
namespace {

// key_len, meta_len, offset, size, value_crc, reserved, ttl_ms,
// write_time_ms.
constexpr size_t kRecordHeader = 4 + 4 + 8 + 8 + 4 + 4 + 8 + 8;
// magic, version, entry_count, bucket_id, meta_offset, meta_len, meta_crc;
// trailer_crc follows.
constexpr size_t kTrailerBody = 8 + 4 + 4 + 8 + 8 + 8 + 4;

template <typename T>
void Put(char*& p, T value) {
    std::memcpy(p, &value, sizeof(value));
    p += sizeof(value);
}

template <typename T>
T Get(const char*& p) {
    T value;
    std::memcpy(&value, p, sizeof(value));
    p += sizeof(value);
    return value;
}

// The kTrailerBody bytes the trailer_crc is over.
void EncodeTrailerBody(const Trailer& trailer, char* p) {
    Put<uint64_t>(p, kMagic);
    Put<uint32_t>(p, kVersion);
    Put<uint32_t>(p, trailer.entry_count);
    Put<uint64_t>(p, trailer.bucket_id);
    Put<uint64_t>(p, trailer.meta_offset);
    Put<uint64_t>(p, trailer.meta_len);
    Put<uint32_t>(p, trailer.meta_crc);
}

}  // namespace

Layout PlanLayout(const std::vector<uint64_t>& sizes, uint64_t meta_len,
                  uint64_t unit) {
    Layout layout;
    layout.offsets.reserve(sizes.size());
    uint64_t offset = 0;
    for (uint64_t size : sizes) {
        layout.offsets.push_back(offset);
        offset += AlignUp(size, unit);
    }
    layout.meta_offset = AlignUp(offset);
    layout.file_size = layout.meta_offset + AlignUp(meta_len) + kBlock;
    return layout;
}

size_t RecordSize(size_t key_len, size_t meta_len) {
    return kRecordHeader + key_len + meta_len;
}

size_t EncodedMetaSize(const std::vector<Record>& records) {
    size_t size = 0;
    for (const auto& record : records) {
        size += kRecordHeader + record.key.size() + record.meta.size();
    }
    return size;
}

void EncodeMeta(const std::vector<Record>& records, char* out) {
    char* p = out;
    for (const auto& record : records) {
        Put<uint32_t>(p, static_cast<uint32_t>(record.key.size()));
        Put<uint32_t>(p, static_cast<uint32_t>(record.meta.size()));
        Put<uint64_t>(p, record.offset);
        Put<uint64_t>(p, record.size);
        Put<uint32_t>(p, record.value_crc);
        Put<uint32_t>(p, 0);
        Put<int64_t>(p, record.ttl_ms);
        Put<int64_t>(p, record.write_time_ms);
        std::memcpy(p, record.key.data(), record.key.size());
        p += record.key.size();
        std::memcpy(p, record.meta.data(), record.meta.size());
        p += record.meta.size();
    }
}

namespace {

// The records from the start of `region`: `count` of them, or as many as it
// holds without one; nullopt unless they end exactly where it does.
std::optional<std::vector<Record>> DecodeRecords(
    std::string_view region, std::optional<uint32_t> count) {
    std::vector<Record> records;
    if (count) records.reserve(*count);
    const char* p = region.data();
    const char* end = region.data() + region.size();
    while (count ? records.size() < *count : p != end) {
        if (static_cast<size_t>(end - p) < kRecordHeader) {
            return std::nullopt;
        }
        Record record;
        const auto key_len = Get<uint32_t>(p);
        const auto meta_len = Get<uint32_t>(p);
        record.offset = Get<uint64_t>(p);
        record.size = Get<uint64_t>(p);
        record.value_crc = Get<uint32_t>(p);
        Get<uint32_t>(p);
        record.ttl_ms = Get<int64_t>(p);
        record.write_time_ms = Get<int64_t>(p);
        if (static_cast<size_t>(end - p) < size_t{key_len} + meta_len) {
            return std::nullopt;
        }
        record.key.assign(p, key_len);
        p += key_len;
        record.meta.assign(p, meta_len);
        p += meta_len;
        records.push_back(std::move(record));
    }
    if (p != end) {
        return std::nullopt;
    }
    return records;
}

}  // namespace

std::optional<std::vector<Record>> DecodeMeta(std::string_view region,
                                              uint32_t count) {
    return DecodeRecords(region, count);
}

std::optional<std::vector<Record>> DecodeMeta(std::string_view region) {
    return DecodeRecords(region, std::nullopt);
}

void EncodeTrailer(const Trailer& trailer, char* block) {
    std::memset(block, 0, kBlock);
    EncodeTrailerBody(trailer, block);
    char* p = block + kTrailerBody;
    Put<uint32_t>(p, Crc32c(block, kTrailerBody));
}

std::optional<Trailer> DecodeTrailer(const char* block) {
    const char* p = block;
    if (Get<uint64_t>(p) != kMagic || Get<uint32_t>(p) != kVersion) {
        return std::nullopt;
    }
    Trailer trailer;
    trailer.entry_count = Get<uint32_t>(p);
    trailer.bucket_id = Get<uint64_t>(p);
    trailer.meta_offset = Get<uint64_t>(p);
    trailer.meta_len = Get<uint64_t>(p);
    trailer.meta_crc = Get<uint32_t>(p);
    if (Get<uint32_t>(p) != Crc32c(block, kTrailerBody)) {
        return std::nullopt;
    }
    return trailer;
}

uint32_t TrailerCrc(const Trailer& trailer) {
    char body[kTrailerBody];
    EncodeTrailerBody(trailer, body);
    return Crc32c(body, kTrailerBody);
}

std::string FileName(uint64_t bucket_id) {
    char name[32];
    std::snprintf(name, sizeof(name), "%016llx.bkt",
                  static_cast<unsigned long long>(bucket_id));
    return name;
}

std::optional<uint64_t> ParseFileName(std::string_view name) {
    if (name.size() != 20 || name.substr(16) != ".bkt") {
        return std::nullopt;
    }
    uint64_t id = 0;
    for (char c : name.substr(0, 16)) {
        id <<= 4;
        if (c >= '0' && c <= '9') {
            id |= c - '0';
        } else if (c >= 'a' && c <= 'f') {
            id |= c - 'a' + 10;
        } else {
            return std::nullopt;
        }
    }
    return id;
}

}  // namespace mooncake::v2::local_engine::bucket_format
