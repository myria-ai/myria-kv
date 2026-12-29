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

#include "ha/simple_ha/wal_ring.h"

#include <glog/logging.h>

#include <algorithm>
#include <array>
#include <atomic>
#include <cstring>
#include <limits>
#include <stdexcept>
#include <string>
#include <string_view>
#include <unordered_map>
#include <utility>

#include <ylt/struct_pack.hpp>

#include "ha/simple_ha/simple_ha_wal_codec.h"

namespace mooncake::ha::simple_ha {

namespace {

constexpr uint32_t kIndexStride = 64;
constexpr size_t kMaxFreeChunks = 2;
constexpr size_t kScratchShrinkThreshold = 64 * 1024;
constexpr uint16_t kInlineSentinel = 0xFFFF;
constexpr uint32_t kMaxInternedItems = kInlineSentinel;
constexpr uint32_t kLockFreeScanLimit = 64;
constexpr size_t kMaxInternedStringBytes = 256;

// Compact op-specific flags stored in bits 3..7 of the framing byte.
constexpr uint8_t kOpMask = 0x07;
// DEL flags:
constexpr uint8_t kDelHasNonDefaultTenant = 1u << 3;
// MOUNT / UPDATE flags:
constexpr uint8_t kSegEnableOffloading = 1u << 3;
// SET flags:
constexpr uint8_t kSetHasNonDefaultTenant = 1u << 3;
constexpr uint8_t kSetHasChecksum = 1u << 4;
constexpr uint8_t kSetHasGroupId = 1u << 5;
constexpr uint8_t kSetHardPinned = 1u << 6;
constexpr uint8_t kSetHasNonZeroDataType = 1u << 7;

// Compact replica kind in bits 0..2 of rep_flags.
enum class CompactReplicaKind : uint8_t {
    kMemory = 0,
    kLocalDisk = 1,
    kDisk = 2,
    kNoF = 3,
    kDfs = 4,
};

constexpr uint8_t kRepKindMask = 0x07;
constexpr uint8_t kRepStatusShift = 3;
constexpr uint8_t kRepStatusMask = 0x07;
constexpr uint8_t kRepOptSameSize = 1u << 6;
constexpr uint8_t kRepOptFlag2 = 1u << 7;  // disk_loc != 0 or protocol == "tcp"

static_assert(static_cast<uint8_t>(ReplicaStatus::FAILED) <= kRepStatusMask,
              "ReplicaStatus must fit in 3 bits");
static_assert(
    std::variant_size_v<decltype(Replica::Descriptor::descriptor_variant)> == 5,
    "Update WalRing compact replica encoder/decoder when adding a replica "
    "descriptor variant");

int64_t ToMillis(const std::chrono::system_clock::time_point& time) {
    return std::chrono::duration_cast<std::chrono::milliseconds>(
               time.time_since_epoch())
        .count();
}

std::chrono::system_clock::time_point FromMillis(int64_t millis) {
    return std::chrono::system_clock::time_point(
        std::chrono::milliseconds(millis));
}

size_t ComputeChunkTargetBytes(size_t capacity, size_t max_bytes) {
    size_t target = WalRing::kDefaultChunkBytes;
    if (capacity < WalRing::kDefaultChunkBytes / 128) {
        target = std::max(WalRing::kMinChunkBytes, capacity * 128);
    }
    if (max_bytes > 0) {
        // Keep chunks at most 1/4 of max_bytes (down to kMinChunkBytes) so
        // byte-cap eviction has reasonable granularity.
        const size_t cap_chunk =
            std::max(WalRing::kMinChunkBytes, max_bytes / 4);
        target = std::min(target, cap_chunk);
    }
    return std::clamp(target, WalRing::kMinChunkBytes,
                      WalRing::kDefaultChunkBytes);
}

// -- Little-endian & varint encoding helpers ----------------------------------

void AppendU8(std::vector<uint8_t>& out, uint8_t v) { out.push_back(v); }

void AppendU16(std::vector<uint8_t>& out, uint16_t v) {
    out.push_back(static_cast<uint8_t>(v & 0xFFu));
    out.push_back(static_cast<uint8_t>((v >> 8) & 0xFFu));
}

void AppendU32(std::vector<uint8_t>& out, uint32_t v) {
    const size_t pos = out.size();
    out.resize(pos + sizeof(v));
    std::memcpy(out.data() + pos, &v, sizeof(v));
}

void AppendU64(std::vector<uint8_t>& out, uint64_t v) {
    const size_t pos = out.size();
    out.resize(pos + sizeof(v));
    std::memcpy(out.data() + pos, &v, sizeof(v));
}

void AppendVarint(std::vector<uint8_t>& out, uint64_t v) {
    while (v >= 0x80u) {
        out.push_back(static_cast<uint8_t>((v & 0x7Fu) | 0x80u));
        v >>= 7;
    }
    out.push_back(static_cast<uint8_t>(v));
}

void AppendBytes(std::vector<uint8_t>& out, std::string_view sv) {
    if (!sv.empty()) {
        const size_t pos = out.size();
        out.resize(pos + sv.size());
        std::memcpy(out.data() + pos, sv.data(), sv.size());
    }
}

void AppendLengthPrefixedString(std::vector<uint8_t>& out,
                                std::string_view sv) {
    AppendVarint(out, sv.size());
    AppendBytes(out, sv);
}

struct ByteReader {
    const uint8_t* ptr{nullptr};
    const uint8_t* end{nullptr};

    [[nodiscard]] size_t Remaining() const noexcept {
        return static_cast<size_t>(end - ptr);
    }

    bool ReadU8(uint8_t& out) noexcept {
        if (ptr >= end) return false;
        out = *ptr++;
        return true;
    }

    bool ReadU16(uint16_t& out) noexcept {
        if (Remaining() < 2) return false;
        out = static_cast<uint16_t>(ptr[0]) |
              (static_cast<uint16_t>(ptr[1]) << 8);
        ptr += 2;
        return true;
    }

    bool ReadU32(uint32_t& out) noexcept {
        if (Remaining() < 4) return false;
        std::memcpy(&out, ptr, 4);
        ptr += 4;
        return true;
    }

    bool ReadU64(uint64_t& out) noexcept {
        if (Remaining() < 8) return false;
        std::memcpy(&out, ptr, 8);
        ptr += 8;
        return true;
    }

    bool ReadVarint(uint64_t& out) noexcept {
        uint64_t result = 0;
        unsigned shift = 0;
        while (ptr < end) {
            const uint8_t byte = *ptr++;
            if (shift >= 64 || (shift == 63 && (byte & 0x7Fu) > 1)) {
                return false;
            }
            result |= static_cast<uint64_t>(byte & 0x7Fu) << shift;
            if ((byte & 0x80u) == 0) {
                out = result;
                return true;
            }
            shift += 7;
        }
        return false;
    }

    bool ReadStringView(std::string_view& out) noexcept {
        uint64_t len = 0;
        if (!ReadVarint(len) || len > Remaining()) {
            return false;
        }
        out = std::string_view(reinterpret_cast<const char*>(ptr),
                               static_cast<size_t>(len));
        ptr += len;
        return true;
    }

    bool ReadString(std::string& out) {
        std::string_view sv;
        if (!ReadStringView(sv)) {
            return false;
        }
        out.assign(sv.data(), sv.size());
        return true;
    }
};

// -- Wait-free two-level interning pools --------------------------------------
// Readers never take a lock. Writers scan the first 64 entries lock-free
// (covering typical 8-64 node clusters with zero shared_mutex cache-line
// contention) and only lock on unseen values or large tables.

class UuidInternPool {
   public:
    static constexpr size_t kBlockShift = 8;
    static constexpr size_t kBlockSize = 1u << kBlockShift;
    static constexpr size_t kNumBlocks = 256;

    ~UuidInternPool() {
        for (auto& block : blocks_) {
            delete block.load(std::memory_order_relaxed);
        }
    }

    uint16_t Intern(const UUID& uuid) {
        const uint32_t n = count_.load(std::memory_order_acquire);
        if (n > 0 && n <= kLockFreeScanLimit) {
            const auto* block0 = blocks_[0].load(std::memory_order_acquire);
            for (uint32_t i = 0; i < n; ++i) {
                if ((*block0)[i] == uuid) {
                    return static_cast<uint16_t>(i);
                }
            }
        }
        std::lock_guard<std::mutex> lock(mutex_);
        auto it = index_.find(uuid);
        if (it != index_.end()) {
            return it->second;
        }
        const uint32_t idx = count_.load(std::memory_order_relaxed);
        if (idx >= kMaxInternedItems) {
            return kInlineSentinel;
        }
        const size_t bi = idx >> kBlockShift;
        const size_t si = idx & (kBlockSize - 1);
        auto* block = blocks_[bi].load(std::memory_order_relaxed);
        if (block == nullptr) {
            block = new std::array<UUID, kBlockSize>();
            blocks_[bi].store(block, std::memory_order_release);
            allocated_bytes_.fetch_add(sizeof(*block),
                                       std::memory_order_relaxed);
        }
        (*block)[si] = uuid;
        index_.emplace(uuid, static_cast<uint16_t>(idx));
        count_.store(idx + 1, std::memory_order_release);
        return static_cast<uint16_t>(idx);
    }

    bool Lookup(uint16_t idx, UUID& out) const noexcept {
        if (idx >= count_.load(std::memory_order_acquire)) {
            return false;
        }
        const auto* block =
            blocks_[idx >> kBlockShift].load(std::memory_order_acquire);
        if (block == nullptr) {
            return false;
        }
        out = (*block)[idx & (kBlockSize - 1)];
        return true;
    }

    [[nodiscard]] size_t bytes_used() const noexcept {
        return allocated_bytes_.load(std::memory_order_relaxed);
    }

   private:
    std::array<std::atomic<std::array<UUID, kBlockSize>*>, kNumBlocks>
        blocks_{};
    std::atomic<uint32_t> count_{0};
    std::atomic<size_t> allocated_bytes_{0};
    std::mutex mutex_;
    std::unordered_map<UUID, uint16_t, boost::hash<UUID>> index_;
};

class StringInternPool {
   public:
    static constexpr size_t kBlockShift = 8;
    static constexpr size_t kBlockSize = 1u << kBlockShift;
    static constexpr size_t kNumBlocks = 256;

    ~StringInternPool() {
        for (auto& block : blocks_) {
            delete block.load(std::memory_order_relaxed);
        }
    }

    uint16_t Intern(std::string_view value) {
        if (value.size() > kMaxInternedStringBytes) {
            return kInlineSentinel;
        }
        const uint32_t n = count_.load(std::memory_order_acquire);
        if (n > 0 && n <= kLockFreeScanLimit) {
            const auto* block0 = blocks_[0].load(std::memory_order_acquire);
            for (uint32_t i = 0; i < n; ++i) {
                if ((*block0)[i] == value) {
                    return static_cast<uint16_t>(i);
                }
            }
        }
        std::lock_guard<std::mutex> lock(mutex_);
        auto it = index_.find(value);
        if (it != index_.end()) {
            return it->second;
        }
        const uint32_t idx = count_.load(std::memory_order_relaxed);
        if (idx >= kMaxInternedItems) {
            return kInlineSentinel;
        }
        const size_t bi = idx >> kBlockShift;
        const size_t si = idx & (kBlockSize - 1);
        auto* block = blocks_[bi].load(std::memory_order_relaxed);
        if (block == nullptr) {
            block = new std::array<std::string, kBlockSize>();
            blocks_[bi].store(block, std::memory_order_release);
            allocated_bytes_.fetch_add(sizeof(*block),
                                       std::memory_order_relaxed);
        }
        std::string key(value);
        (*block)[si] = key;
        allocated_bytes_.fetch_add(key.capacity(), std::memory_order_relaxed);
        index_.emplace(std::move(key), static_cast<uint16_t>(idx));
        count_.store(idx + 1, std::memory_order_release);
        return static_cast<uint16_t>(idx);
    }

    const std::string* Lookup(uint16_t idx) const noexcept {
        if (idx >= count_.load(std::memory_order_acquire)) {
            return nullptr;
        }
        const auto* block =
            blocks_[idx >> kBlockShift].load(std::memory_order_acquire);
        if (block == nullptr) {
            return nullptr;
        }
        return &(*block)[idx & (kBlockSize - 1)];
    }

    [[nodiscard]] size_t bytes_used() const noexcept {
        return allocated_bytes_.load(std::memory_order_relaxed);
    }

   private:
    struct TransparentStringHash {
        using is_transparent = void;
        size_t operator()(std::string_view sv) const noexcept {
            return std::hash<std::string_view>{}(sv);
        }
        size_t operator()(const std::string& s) const noexcept {
            return std::hash<std::string_view>{}(s);
        }
    };

    std::array<std::atomic<std::array<std::string, kBlockSize>*>, kNumBlocks>
        blocks_{};
    std::atomic<uint32_t> count_{0};
    std::atomic<size_t> allocated_bytes_{0};
    std::mutex mutex_;
    std::unordered_map<std::string, uint16_t, TransparentStringHash,
                       std::equal_to<>>
        index_;
};

}  // namespace

struct WalRing::InternPools {
    UuidInternPool uuids;
    StringInternPool strings;

    [[nodiscard]] size_t bytes_used() const noexcept {
        return uuids.bytes_used() + strings.bytes_used();
    }
};

struct WalRing::Chunk {
    WalSeq first_seq{0};
    uint32_t entry_count{0};
    uint32_t used_bytes{0};
    uint32_t capacity_bytes{0};
    std::unique_ptr<uint8_t[]> data;
    // Byte offset of entry 0, kIndexStride, 2*kIndexStride, ... inside `data`.
    std::vector<uint32_t> stride_offsets;

    // Allocate without zero-initializing: readers only ever read
    // [start_offset, end_offset) <= used_bytes populated by memcpy, avoiding
    // 4 MiB memset / page-fault stalls while holding WalRing::mutex_.
    explicit Chunk(uint32_t cap) : capacity_bytes(cap), data(new uint8_t[cap]) {}

    void Reset(WalSeq seq) {
        first_seq = seq;
        entry_count = 0;
        used_bytes = 0;
        stride_offsets.clear();
    }
};

struct WalRing::ChunkSlice {
    std::shared_ptr<const Chunk> chunk;
    uint32_t start_offset{0};
    uint32_t end_offset{0};
    WalSeq first_seq{0};
    uint32_t entry_count{0};
};

struct WalRing::RawReadSnapshot {
    WalReadStatus status{WalReadStatus::kOk};
    std::shared_ptr<const InternPools> pools;
    std::vector<ChunkSlice> slices;
    size_t total_entries{0};
    WalSeq next_seq{0};
    WalSeq last_seq{0};
};

namespace {

void AppendInternedUuid(std::vector<uint8_t>& out, UuidInternPool& pool,
                        const UUID& uuid) {
    const uint16_t idx = pool.Intern(uuid);
    AppendU16(out, idx);
    if (idx == kInlineSentinel) {
        AppendU64(out, uuid.first);
        AppendU64(out, uuid.second);
    }
}

bool ReadInternedUuid(ByteReader& r, const UuidInternPool& pool, UUID& out) {
    uint16_t idx = 0;
    if (!r.ReadU16(idx)) return false;
    if (idx == kInlineSentinel) {
        return r.ReadU64(out.first) && r.ReadU64(out.second);
    }
    return pool.Lookup(idx, out);
}

void AppendInternedString(std::vector<uint8_t>& out, StringInternPool& pool,
                          std::string_view sv) {
    const uint16_t idx = pool.Intern(sv);
    AppendU16(out, idx);
    if (idx == kInlineSentinel) {
        AppendLengthPrefixedString(out, sv);
    }
}

bool ReadInternedString(ByteReader& r, const StringInternPool& pool,
                        std::string& out) {
    uint16_t idx = 0;
    if (!r.ReadU16(idx)) return false;
    if (idx == kInlineSentinel) {
        return r.ReadString(out);
    }
    const std::string* found = pool.Lookup(idx);
    if (found == nullptr) return false;
    out = *found;
    return true;
}

void EncodeCompactPayload(WalOp op, const WalPayload& payload,
                          UuidInternPool& uuids, StringInternPool& strings,
                          std::vector<uint8_t>& body) {
    body.clear();
    switch (op) {
        case WalOp::kSetObject: {
            const auto& rec = std::get<ObjectRecord>(payload);
            uint8_t flags = static_cast<uint8_t>(WalOp::kSetObject);
            const bool non_default_tenant = !rec.tenant_id.IsDefault();
            if (non_default_tenant) flags |= kSetHasNonDefaultTenant;
            if (rec.object_checksum.has_value()) flags |= kSetHasChecksum;
            if (!rec.group_id.empty()) flags |= kSetHasGroupId;
            if (rec.hard_pinned) flags |= kSetHardPinned;
            if (rec.data_type != ObjectDataType::UNKNOWN) {
                flags |= kSetHasNonZeroDataType;
            }
            AppendU8(body, flags);
            if (non_default_tenant) {
                AppendInternedString(body, strings, rec.tenant_id.value());
            }
            AppendLengthPrefixedString(body, rec.key);
            AppendInternedUuid(body, uuids, rec.client_id);
            AppendU64(body, static_cast<uint64_t>(ToMillis(rec.put_start_time)));
            AppendVarint(body, rec.size);
            if (rec.object_checksum.has_value()) {
                AppendU64(body, *rec.object_checksum);
            }
            if (rec.data_type != ObjectDataType::UNKNOWN) {
                AppendU8(body, static_cast<uint8_t>(rec.data_type));
            }
            if (!rec.group_id.empty()) {
                AppendLengthPrefixedString(body, rec.group_id);
            }
            AppendVarint(body, rec.replicas.size());
            for (const auto& rep : rec.replicas) {
                const uint8_t status_bits =
                    (static_cast<uint8_t>(rep.status) & kRepStatusMask)
                    << kRepStatusShift;
                if (const auto* local = std::get_if<LocalDiskDescriptor>(
                        &rep.descriptor_variant)) {
                    uint8_t rflags =
                        static_cast<uint8_t>(CompactReplicaKind::kLocalDisk) |
                        status_bits;
                    const bool same_size = (local->object_size == rec.size);
                    const bool has_disk_loc =
                        (local->disk_loc != kNoDiskLocation);
                    if (same_size) rflags |= kRepOptSameSize;
                    if (has_disk_loc) rflags |= kRepOptFlag2;
                    AppendU8(body, rflags);
                    AppendVarint(body, rep.id);
                    AppendInternedUuid(body, uuids, local->client_id);
                    AppendInternedString(body, strings,
                                         local->transport_endpoint);
                    if (!same_size) {
                        AppendVarint(body, local->object_size);
                    }
                    if (has_disk_loc) {
                        AppendU64(body, local->disk_loc);
                    }
                } else if (const auto* mem = std::get_if<MemoryDescriptor>(
                               &rep.descriptor_variant)) {
                    const auto& buf = mem->buffer_descriptor;
                    uint8_t rflags =
                        static_cast<uint8_t>(CompactReplicaKind::kMemory) |
                        status_bits;
                    const bool same_size = (buf.size_ == rec.size);
                    const bool is_tcp = (buf.protocol_ == "tcp");
                    if (same_size) rflags |= kRepOptSameSize;
                    if (is_tcp) rflags |= kRepOptFlag2;
                    AppendU8(body, rflags);
                    AppendVarint(body, rep.id);
                    AppendU64(body, static_cast<uint64_t>(buf.buffer_address_));
                    AppendInternedString(body, strings,
                                         buf.transport_endpoint_);
                    if (!same_size) {
                        AppendVarint(body, buf.size_);
                    }
                    if (!is_tcp) {
                        AppendInternedString(body, strings, buf.protocol_);
                    }
                } else if (const auto* nof = std::get_if<NoFDescriptor>(
                               &rep.descriptor_variant)) {
                    const auto& buf = nof->buffer_descriptor;
                    uint8_t rflags =
                        static_cast<uint8_t>(CompactReplicaKind::kNoF) |
                        status_bits;
                    const bool same_size = (buf.size_ == rec.size);
                    const bool is_tcp = (buf.protocol_ == "tcp");
                    if (same_size) rflags |= kRepOptSameSize;
                    if (is_tcp) rflags |= kRepOptFlag2;
                    AppendU8(body, rflags);
                    AppendVarint(body, rep.id);
                    AppendU64(body, static_cast<uint64_t>(buf.buffer_address_));
                    AppendInternedString(body, strings,
                                         buf.transport_endpoint_);
                    if (!same_size) {
                        AppendVarint(body, buf.size_);
                    }
                    if (!is_tcp) {
                        AppendInternedString(body, strings, buf.protocol_);
                    }
                } else if (const auto* disk = std::get_if<DiskDescriptor>(
                               &rep.descriptor_variant)) {
                    uint8_t rflags =
                        static_cast<uint8_t>(CompactReplicaKind::kDisk) |
                        status_bits;
                    const bool same_size = (disk->object_size == rec.size);
                    if (same_size) rflags |= kRepOptSameSize;
                    AppendU8(body, rflags);
                    AppendVarint(body, rep.id);
                    AppendLengthPrefixedString(body, disk->file_path);
                    if (!same_size) {
                        AppendVarint(body, disk->object_size);
                    }
                } else if (const auto* dfs =
                               std::get_if<DistributedFSDescriptor>(
                                   &rep.descriptor_variant)) {
                    uint8_t rflags =
                        static_cast<uint8_t>(CompactReplicaKind::kDfs) |
                        status_bits;
                    AppendU8(body, rflags);
                    AppendVarint(body, rep.id);
                    AppendLengthPrefixedString(body, dfs->file_path);
                    AppendVarint(body, dfs->offset);
                    AppendVarint(body, dfs->object_size);
                    AppendVarint(body, dfs->aligned_size);
                    AppendU32(body, static_cast<uint32_t>(dfs->shard_idx));
                } else {
                    LOG(FATAL)
                        << "Unhandled Replica::Descriptor variant index "
                        << rep.descriptor_variant.index();
                }
            }
            break;
        }
        case WalOp::kDelObject: {
            const auto& del = std::get<WalDelObject>(payload);
            uint8_t flags = static_cast<uint8_t>(WalOp::kDelObject);
            const bool non_default_tenant = !del.tenant_id.IsDefault();
            if (non_default_tenant) flags |= kDelHasNonDefaultTenant;
            AppendU8(body, flags);
            if (non_default_tenant) {
                AppendInternedString(body, strings, del.tenant_id.value());
            }
            AppendBytes(body, del.key);
            break;
        }
        case WalOp::kMountSegment:
        case WalOp::kUpdateSegment: {
            const auto& seg = std::get<SegmentRecord>(payload);
            uint8_t flags = static_cast<uint8_t>(op);
            if (seg.enable_offloading) flags |= kSegEnableOffloading;
            AppendU8(body, flags);
            AppendU8(body, static_cast<uint8_t>(seg.kind));
            AppendU64(body, seg.id.first);
            AppendU64(body, seg.id.second);
            AppendU64(body, seg.client_id.first);
            AppendU64(body, seg.client_id.second);
            AppendU64(body, static_cast<uint64_t>(seg.base));
            AppendU64(body, static_cast<uint64_t>(seg.size));
            AppendLengthPrefixedString(body, seg.name);
            AppendLengthPrefixedString(body, seg.te_endpoint);
            AppendLengthPrefixedString(body, seg.protocol);
            AppendLengthPrefixedString(body, seg.host_id);
            break;
        }
        case WalOp::kUnmountSegment: {
            const auto& unmount = std::get<WalUnmountSegment>(payload);
            AppendU8(body, static_cast<uint8_t>(WalOp::kUnmountSegment));
            AppendU64(body, unmount.segment_id.first);
            AppendU64(body, unmount.segment_id.second);
            break;
        }
    }
}

void FrameCompactRecord(const std::vector<uint8_t>& body,
                        std::vector<uint8_t>& framed) {
    framed.clear();
    AppendVarint(framed, body.size());
    const size_t pos = framed.size();
    framed.resize(pos + body.size());
    if (!body.empty()) {
        std::memcpy(framed.data() + pos, body.data(), body.size());
    }
}

bool DecodeCompactRecordToEntry(WalSeq seq, const uint8_t* data, size_t len,
                                const UuidInternPool& uuids,
                                const StringInternPool& strings,
                                WalEntry& out) {
    ByteReader r{data, data + len};
    uint8_t flags = 0;
    if (!r.ReadU8(flags)) return false;
    const uint8_t op_raw = flags & kOpMask;
    if (op_raw > static_cast<uint8_t>(WalOp::kUpdateSegment)) return false;

    out.seq = seq;
    out.op = static_cast<WalOp>(op_raw);

    switch (out.op) {
        case WalOp::kSetObject: {
            ObjectRecord rec;
            if ((flags & kSetHasNonDefaultTenant) != 0) {
                std::string tenant;
                if (!ReadInternedString(r, strings, tenant)) return false;
                rec.tenant_id = TenantId(std::move(tenant));
            } else {
                rec.tenant_id = TenantId::Default();
            }
            if (!r.ReadString(rec.key)) return false;
            if (!ReadInternedUuid(r, uuids, rec.client_id)) return false;
            uint64_t put_ms = 0;
            if (!r.ReadU64(put_ms)) return false;
            rec.put_start_time = FromMillis(static_cast<int64_t>(put_ms));
            if (!r.ReadVarint(rec.size)) return false;
            if ((flags & kSetHasChecksum) != 0) {
                uint64_t checksum = 0;
                if (!r.ReadU64(checksum)) return false;
                rec.object_checksum = checksum;
            }
            if ((flags & kSetHasNonZeroDataType) != 0) {
                uint8_t dt = 0;
                if (!r.ReadU8(dt)) return false;
                rec.data_type = static_cast<ObjectDataType>(dt);
            }
            if ((flags & kSetHasGroupId) != 0) {
                if (!r.ReadString(rec.group_id)) return false;
            }
            rec.hard_pinned = (flags & kSetHardPinned) != 0;

            uint64_t rep_count = 0;
            if (!r.ReadVarint(rep_count)) return false;
            rec.replicas.reserve(static_cast<size_t>(rep_count));
            for (uint64_t i = 0; i < rep_count; ++i) {
                uint8_t rflags = 0;
                if (!r.ReadU8(rflags)) return false;
                Replica::Descriptor rep;
                if (!r.ReadVarint(rep.id)) return false;
                rep.status = static_cast<ReplicaStatus>(
                    (rflags >> kRepStatusShift) & kRepStatusMask);
                const auto kind =
                    static_cast<CompactReplicaKind>(rflags & kRepKindMask);
                const bool same_size = (rflags & kRepOptSameSize) != 0;
                const bool flag2 = (rflags & kRepOptFlag2) != 0;

                switch (kind) {
                    case CompactReplicaKind::kLocalDisk: {
                        LocalDiskDescriptor local;
                        if (!ReadInternedUuid(r, uuids, local.client_id)) {
                            return false;
                        }
                        if (!ReadInternedString(r, strings,
                                                local.transport_endpoint)) {
                            return false;
                        }
                        if (same_size) {
                            local.object_size = rec.size;
                        } else if (!r.ReadVarint(local.object_size)) {
                            return false;
                        }
                        if (flag2) {
                            if (!r.ReadU64(local.disk_loc)) return false;
                        } else {
                            local.disk_loc = kNoDiskLocation;
                        }
                        rep.descriptor_variant = std::move(local);
                        break;
                    }
                    case CompactReplicaKind::kMemory: {
                        MemoryDescriptor mem;
                        uint64_t addr = 0;
                        if (!r.ReadU64(addr)) return false;
                        mem.buffer_descriptor.buffer_address_ =
                            static_cast<uintptr_t>(addr);
                        if (!ReadInternedString(
                                r, strings,
                                mem.buffer_descriptor.transport_endpoint_)) {
                            return false;
                        }
                        if (same_size) {
                            mem.buffer_descriptor.size_ = rec.size;
                        } else if (!r.ReadVarint(mem.buffer_descriptor.size_)) {
                            return false;
                        }
                        if (flag2) {
                            mem.buffer_descriptor.protocol_ = "tcp";
                        } else if (!ReadInternedString(
                                       r, strings,
                                       mem.buffer_descriptor.protocol_)) {
                            return false;
                        }
                        rep.descriptor_variant = std::move(mem);
                        break;
                    }
                    case CompactReplicaKind::kNoF: {
                        NoFDescriptor nof;
                        uint64_t addr = 0;
                        if (!r.ReadU64(addr)) return false;
                        nof.buffer_descriptor.buffer_address_ =
                            static_cast<uintptr_t>(addr);
                        if (!ReadInternedString(
                                r, strings,
                                nof.buffer_descriptor.transport_endpoint_)) {
                            return false;
                        }
                        if (same_size) {
                            nof.buffer_descriptor.size_ = rec.size;
                        } else if (!r.ReadVarint(nof.buffer_descriptor.size_)) {
                            return false;
                        }
                        if (flag2) {
                            nof.buffer_descriptor.protocol_ = "tcp";
                        } else if (!ReadInternedString(
                                       r, strings,
                                       nof.buffer_descriptor.protocol_)) {
                            return false;
                        }
                        rep.descriptor_variant = std::move(nof);
                        break;
                    }
                    case CompactReplicaKind::kDisk: {
                        DiskDescriptor disk;
                        if (!r.ReadString(disk.file_path)) return false;
                        if (same_size) {
                            disk.object_size = rec.size;
                        } else if (!r.ReadVarint(disk.object_size)) {
                            return false;
                        }
                        rep.descriptor_variant = std::move(disk);
                        break;
                    }
                    case CompactReplicaKind::kDfs: {
                        DistributedFSDescriptor dfs;
                        uint32_t shard_idx = 0;
                        if (!r.ReadString(dfs.file_path) ||
                            !r.ReadVarint(dfs.offset) ||
                            !r.ReadVarint(dfs.object_size) ||
                            !r.ReadVarint(dfs.aligned_size) ||
                            !r.ReadU32(shard_idx)) {
                            return false;
                        }
                        dfs.shard_idx = static_cast<int>(shard_idx);
                        rep.descriptor_variant = std::move(dfs);
                        break;
                    }
                    default:
                        return false;
                }
                rec.replicas.push_back(std::move(rep));
            }
            out.payload = std::move(rec);
            return r.Remaining() == 0;
        }
        case WalOp::kDelObject: {
            WalDelObject del;
            if ((flags & kDelHasNonDefaultTenant) != 0) {
                std::string tenant;
                if (!ReadInternedString(r, strings, tenant)) return false;
                del.tenant_id = TenantId(std::move(tenant));
            } else {
                del.tenant_id = TenantId::Default();
            }
            del.key.assign(reinterpret_cast<const char*>(r.ptr), r.Remaining());
            r.ptr = r.end;
            out.payload = std::move(del);
            return true;
        }
        case WalOp::kMountSegment:
        case WalOp::kUpdateSegment: {
            SegmentRecord seg;
            uint8_t kind = 0;
            uint64_t base = 0;
            uint64_t seg_size = 0;
            if (!r.ReadU8(kind) || !r.ReadU64(seg.id.first) ||
                !r.ReadU64(seg.id.second) || !r.ReadU64(seg.client_id.first) ||
                !r.ReadU64(seg.client_id.second) || !r.ReadU64(base) ||
                !r.ReadU64(seg_size) || !r.ReadString(seg.name) ||
                !r.ReadString(seg.te_endpoint) || !r.ReadString(seg.protocol) ||
                !r.ReadString(seg.host_id)) {
                return false;
            }
            seg.kind = static_cast<SegmentKind>(kind);
            seg.base = static_cast<uintptr_t>(base);
            seg.size = static_cast<size_t>(seg_size);
            seg.enable_offloading = (flags & kSegEnableOffloading) != 0;
            out.payload = std::move(seg);
            return r.Remaining() == 0;
        }
        case WalOp::kUnmountSegment: {
            WalUnmountSegment unmount;
            if (!r.ReadU64(unmount.segment_id.first) ||
                !r.ReadU64(unmount.segment_id.second)) {
                return false;
            }
            out.payload = unmount;
            return r.Remaining() == 0;
        }
    }
    return false;
}

void ResetWire(WalEntryWire& wire) {
    wire.seq = 0;
    wire.op = 0;
    wire.object.tenant_id.clear();
    wire.object.key.clear();
    wire.object.client_id_first = 0;
    wire.object.client_id_second = 0;
    wire.object.put_start_time_ms = 0;
    wire.object.size = 0;
    wire.object.has_object_checksum = false;
    wire.object.object_checksum = 0;
    wire.object.data_type = 0;
    wire.object.group_id.clear();
    wire.object.hard_pinned = false;
    wire.object.replicas.clear();
    wire.tenant_id.clear();
    wire.key.clear();
    wire.segment = SegmentRecordWire{};
    wire.segment_id_first = 0;
    wire.segment_id_second = 0;
}

bool DecodeCompactRecordToWire(WalSeq seq, const uint8_t* data, size_t len,
                               const UuidInternPool& uuids,
                               const StringInternPool& strings,
                               WalEntryWire& wire) {
    ResetWire(wire);
    ByteReader r{data, data + len};
    uint8_t flags = 0;
    if (!r.ReadU8(flags)) return false;
    const uint8_t op_raw = flags & kOpMask;
    if (op_raw > static_cast<uint8_t>(WalOp::kUpdateSegment)) return false;

    wire.seq = seq;
    wire.op = op_raw;

    switch (static_cast<WalOp>(op_raw)) {
        case WalOp::kSetObject: {
            auto& obj = wire.object;
            if ((flags & kSetHasNonDefaultTenant) != 0) {
                if (!ReadInternedString(r, strings, obj.tenant_id)) {
                    return false;
                }
            } else {
                obj.tenant_id.assign(TenantId::kDefaultValue.data(),
                                     TenantId::kDefaultValue.size());
            }
            if (!r.ReadString(obj.key)) return false;
            UUID cid{0, 0};
            if (!ReadInternedUuid(r, uuids, cid)) return false;
            obj.client_id_first = cid.first;
            obj.client_id_second = cid.second;
            uint64_t put_ms = 0;
            if (!r.ReadU64(put_ms)) return false;
            obj.put_start_time_ms = static_cast<int64_t>(put_ms);
            if (!r.ReadVarint(obj.size)) return false;
            if ((flags & kSetHasChecksum) != 0) {
                obj.has_object_checksum = true;
                if (!r.ReadU64(obj.object_checksum)) return false;
            }
            if ((flags & kSetHasNonZeroDataType) != 0) {
                if (!r.ReadU8(obj.data_type)) return false;
            }
            if ((flags & kSetHasGroupId) != 0) {
                if (!r.ReadString(obj.group_id)) return false;
            }
            obj.hard_pinned = (flags & kSetHardPinned) != 0;

            uint64_t rep_count = 0;
            if (!r.ReadVarint(rep_count)) return false;
            obj.replicas.resize(static_cast<size_t>(rep_count));
            for (uint64_t i = 0; i < rep_count; ++i) {
                auto& rw = obj.replicas[static_cast<size_t>(i)];
                uint8_t rflags = 0;
                if (!r.ReadU8(rflags)) return false;
                if (!r.ReadVarint(rw.id)) return false;
                rw.status = (rflags >> kRepStatusShift) & kRepStatusMask;
                const auto kind =
                    static_cast<CompactReplicaKind>(rflags & kRepKindMask);
                const bool same_size = (rflags & kRepOptSameSize) != 0;
                const bool flag2 = (rflags & kRepOptFlag2) != 0;

                switch (kind) {
                    case CompactReplicaKind::kLocalDisk: {
                        rw.type = static_cast<uint8_t>(ReplicaType::LOCAL_DISK);
                        UUID owner{0, 0};
                        if (!ReadInternedUuid(r, uuids, owner)) return false;
                        rw.client_id_first = owner.first;
                        rw.client_id_second = owner.second;
                        if (!ReadInternedString(r, strings,
                                                rw.transport_endpoint)) {
                            return false;
                        }
                        if (same_size) {
                            rw.object_size = obj.size;
                        } else if (!r.ReadVarint(rw.object_size)) {
                            return false;
                        }
                        if (flag2) {
                            uint64_t disk_loc = 0;
                            if (!r.ReadU64(disk_loc)) return false;
                            rw.buffer_address = DiskLocationBucketId(disk_loc);
                            rw.offset = DiskLocationOffset(disk_loc);
                        }
                        break;
                    }
                    case CompactReplicaKind::kMemory:
                    case CompactReplicaKind::kNoF: {
                        rw.type = static_cast<uint8_t>(
                            kind == CompactReplicaKind::kMemory
                                ? ReplicaType::MEMORY
                                : ReplicaType::NOF_SSD);
                        if (!r.ReadU64(rw.buffer_address)) return false;
                        if (!ReadInternedString(r, strings,
                                                rw.transport_endpoint)) {
                            return false;
                        }
                        if (same_size) {
                            rw.buffer_size = obj.size;
                        } else if (!r.ReadVarint(rw.buffer_size)) {
                            return false;
                        }
                        if (flag2) {
                            rw.protocol.assign("tcp", 3);
                        } else if (!ReadInternedString(r, strings,
                                                       rw.protocol)) {
                            return false;
                        }
                        break;
                    }
                    case CompactReplicaKind::kDisk: {
                        rw.type = static_cast<uint8_t>(ReplicaType::DISK);
                        if (!r.ReadString(rw.file_path)) return false;
                        if (same_size) {
                            rw.object_size = obj.size;
                        } else if (!r.ReadVarint(rw.object_size)) {
                            return false;
                        }
                        break;
                    }
                    case CompactReplicaKind::kDfs: {
                        rw.type = static_cast<uint8_t>(ReplicaType::DFS);
                        uint32_t shard_idx = 0;
                        if (!r.ReadString(rw.file_path) ||
                            !r.ReadVarint(rw.offset) ||
                            !r.ReadVarint(rw.object_size) ||
                            !r.ReadVarint(rw.aligned_size) ||
                            !r.ReadU32(shard_idx)) {
                            return false;
                        }
                        rw.shard_idx = static_cast<int32_t>(shard_idx);
                        break;
                    }
                    default:
                        return false;
                }
            }
            return r.Remaining() == 0;
        }
        case WalOp::kDelObject: {
            if ((flags & kDelHasNonDefaultTenant) != 0) {
                if (!ReadInternedString(r, strings, wire.tenant_id)) {
                    return false;
                }
            } else {
                wire.tenant_id.assign(TenantId::kDefaultValue.data(),
                                      TenantId::kDefaultValue.size());
            }
            wire.key.assign(reinterpret_cast<const char*>(r.ptr),
                            r.Remaining());
            r.ptr = r.end;
            return true;
        }
        case WalOp::kMountSegment:
        case WalOp::kUpdateSegment: {
            auto& seg = wire.segment;
            if (!r.ReadU8(seg.kind) || !r.ReadU64(seg.id_first) ||
                !r.ReadU64(seg.id_second) || !r.ReadU64(seg.client_id_first) ||
                !r.ReadU64(seg.client_id_second) || !r.ReadU64(seg.base) ||
                !r.ReadU64(seg.size) || !r.ReadString(seg.name) ||
                !r.ReadString(seg.te_endpoint) || !r.ReadString(seg.protocol) ||
                !r.ReadString(seg.host_id)) {
                return false;
            }
            seg.enable_offloading = (flags & kSegEnableOffloading) != 0;
            return r.Remaining() == 0;
        }
        case WalOp::kUnmountSegment: {
            return r.ReadU64(wire.segment_id_first) &&
                   r.ReadU64(wire.segment_id_second) && r.Remaining() == 0;
        }
    }
    return false;
}

}  // namespace

WalRing::WalRing(size_t capacity, size_t max_bytes)
    : capacity_(capacity),
      max_bytes_(max_bytes),
      chunk_target_bytes_(ComputeChunkTargetBytes(capacity, max_bytes)),
      pools_(std::make_shared<InternPools>()) {
    if (capacity_ == 0) {
        throw std::invalid_argument("Simple HA WAL ring capacity must be > 0");
    }
}

WalRing::~WalRing() = default;

bool WalRing::PayloadMatchesOp(WalOp op, const WalPayload& payload) {
    switch (op) {
        case WalOp::kSetObject:
            return std::holds_alternative<ObjectRecord>(payload);
        case WalOp::kDelObject:
            return std::holds_alternative<WalDelObject>(payload);
        case WalOp::kMountSegment:
        case WalOp::kUpdateSegment:
            return std::holds_alternative<SegmentRecord>(payload);
        case WalOp::kUnmountSegment:
            return std::holds_alternative<WalUnmountSegment>(payload);
    }
    return false;
}

size_t WalRing::SizeLocked() const {
    if (last_ < first_) {
        return 0;
    }
    return static_cast<size_t>(last_ - first_ + 1);
}

WalSeq WalRing::Append(WalOp op, WalPayload payload) {
    CHECK(PayloadMatchesOp(op, payload))
        << "Simple HA WAL payload does not match op " << WalOpToString(op);

    // Encode outside the global ring lock so mutex_ hold time is just a
    // contiguous memcpy into the active chunk.
    thread_local std::vector<uint8_t> body_buf;
    thread_local std::vector<uint8_t> framed_buf;
    EncodeCompactPayload(op, payload, pools_->uuids, pools_->strings, body_buf);
    FrameCompactRecord(body_buf, framed_buf);

    const size_t record_bytes = framed_buf.size();
    CHECK_LE(record_bytes, std::numeric_limits<uint32_t>::max())
        << "Simple HA WAL record exceeds 4 GiB";

    // Retired chunks are dropped outside mutex_ to avoid freeing 4 MiB buffers
    // under the global write lock.
    std::vector<std::shared_ptr<Chunk>> retired;
    WalSeq seq = 0;

    {
        std::unique_lock<std::shared_mutex> lock(mutex_);
        seq = last_ + 1;

        if (chunks_.empty() ||
            static_cast<size_t>(chunks_.back()->used_bytes) + record_bytes >
                chunks_.back()->capacity_bytes) {
            std::shared_ptr<Chunk> next_chunk;
            if (record_bytes <= chunk_target_bytes_ && !free_chunks_.empty()) {
                next_chunk = std::move(free_chunks_.back());
                free_chunks_.pop_back();
                free_chunk_bytes_ -= next_chunk->capacity_bytes;
                next_chunk->Reset(seq);
            } else {
                const uint32_t cap = static_cast<uint32_t>(
                    std::max(chunk_target_bytes_, record_bytes));
                next_chunk = std::make_shared<Chunk>(cap);
                next_chunk->Reset(seq);
            }
            live_chunk_bytes_ += next_chunk->capacity_bytes;
            chunks_.push_back(std::move(next_chunk));
        }

        auto& tail = *chunks_.back();
        if ((tail.entry_count % kIndexStride) == 0) {
            tail.stride_offsets.push_back(tail.used_bytes);
        }
        std::memcpy(tail.data.get() + tail.used_bytes, framed_buf.data(),
                    record_bytes);
        tail.used_bytes += static_cast<uint32_t>(record_bytes);
        ++tail.entry_count;

        const bool at_capacity = SizeLocked() >= capacity_;
        last_ = seq;
        if (at_capacity) {
            ++first_;
            ++overwritten_entries_;
        }

        auto recycle_front = [&]() {
            auto front = std::move(chunks_.front());
            chunks_.pop_front();
            live_chunk_bytes_ -= front->capacity_bytes;
            if (front.use_count() == 1 &&
                front->capacity_bytes == chunk_target_bytes_ &&
                free_chunks_.size() < kMaxFreeChunks) {
                // use_count() is a relaxed load; pair an acquire fence with the
                // release decrement performed when the last concurrent reader
                // dropped its shared_ptr<const Chunk> before reusing `data`.
                std::atomic_thread_fence(std::memory_order_acquire);
                free_chunk_bytes_ += front->capacity_bytes;
                free_chunks_.push_back(std::move(front));
            } else {
                retired.push_back(std::move(front));
            }
        };

        // Reclaim whole chunks whose entries have all fallen behind `first_`.
        while (chunks_.size() > 1) {
            const auto& front = *chunks_.front();
            if (first_ < front.first_seq + front.entry_count) {
                break;
            }
            recycle_front();
        }

        // Enforce optional safety byte ceiling (always keep at least the
        // newest chunk so the entry just appended remains readable).
        if (max_bytes_ > 0) {
            while (chunks_.size() > 1 && live_chunk_bytes_ > max_bytes_) {
                const auto& front = *chunks_.front();
                const WalSeq chunk_end_seq =
                    front.first_seq + front.entry_count;
                if (chunk_end_seq > first_) {
                    overwritten_entries_ += (chunk_end_seq - first_);
                    first_ = chunk_end_seq;
                }
                recycle_front();
            }
        }
    }

    if (body_buf.capacity() > kScratchShrinkThreshold) {
        std::vector<uint8_t>().swap(body_buf);
    }
    if (framed_buf.capacity() > kScratchShrinkThreshold) {
        std::vector<uint8_t>().swap(framed_buf);
    }

    return seq;
}

WalRing::RawReadSnapshot WalRing::SnapshotRangeLocked(
    WalSeq from_seq, size_t max_entries) const {
    RawReadSnapshot snap;
    snap.last_seq = last_;
    snap.pools = pools_;

    if (last_ < first_) {
        if (from_seq == first_) {
            snap.status = WalReadStatus::kCaughtUp;
            snap.next_seq = from_seq;
        } else if (from_seq < first_) {
            snap.status = WalReadStatus::kGap;
        } else {
            snap.status = WalReadStatus::kInvalidSequence;
        }
        return snap;
    }

    if (from_seq < first_) {
        snap.status = WalReadStatus::kGap;
        return snap;
    }
    if (from_seq > last_ + 1) {
        snap.status = WalReadStatus::kInvalidSequence;
        return snap;
    }
    if (from_seq == last_ + 1) {
        snap.status = WalReadStatus::kCaughtUp;
        snap.next_seq = from_seq;
        return snap;
    }

    const size_t readable = static_cast<size_t>(last_ - from_seq + 1);
    const size_t count =
        std::min({max_entries, readable, kPullWalBatchEntriesLimit});
    if (count == 0) {
        snap.status = WalReadStatus::kOk;
        snap.next_seq = from_seq;
        return snap;
    }

    // Binary search for the chunk containing `from_seq`.
    auto it = std::upper_bound(
        chunks_.begin(), chunks_.end(), from_seq,
        [](WalSeq seq, const std::shared_ptr<Chunk>& c) {
            return seq < c->first_seq;
        });
    if (it == chunks_.begin()) {
        snap.status = WalReadStatus::kCorruptSlot;
        return snap;
    }
    --it;

    size_t remaining = count;
    WalSeq cursor_seq = from_seq;

    for (; it != chunks_.end() && remaining > 0; ++it) {
        const auto& chunk = *it;
        if (cursor_seq < chunk->first_seq ||
            cursor_seq >= chunk->first_seq + chunk->entry_count) {
            snap.status = WalReadStatus::kCorruptSlot;
            snap.slices.clear();
            return snap;
        }

        const uint32_t local_idx =
            static_cast<uint32_t>(cursor_seq - chunk->first_seq);
        const uint32_t avail_in_chunk = chunk->entry_count - local_idx;
        const uint32_t take =
            static_cast<uint32_t>(std::min<size_t>(remaining, avail_in_chunk));

        uint32_t start_offset = 0;
        if (local_idx > 0) {
            const uint32_t stride_idx = local_idx / kIndexStride;
            if (stride_idx >= chunk->stride_offsets.size()) {
                snap.status = WalReadStatus::kCorruptSlot;
                snap.slices.clear();
                return snap;
            }
            uint32_t offset = chunk->stride_offsets[stride_idx];
            const uint32_t skip = local_idx % kIndexStride;
            ByteReader r{chunk->data.get() + offset,
                         chunk->data.get() + chunk->used_bytes};
            for (uint32_t s = 0; s < skip; ++s) {
                uint64_t rec_len = 0;
                if (!r.ReadVarint(rec_len) || rec_len > r.Remaining()) {
                    snap.status = WalReadStatus::kCorruptSlot;
                    snap.slices.clear();
                    return snap;
                }
                r.ptr += rec_len;
            }
            start_offset = static_cast<uint32_t>(r.ptr - chunk->data.get());
        }

        snap.slices.push_back(ChunkSlice{
            .chunk = chunk,
            .start_offset = start_offset,
            .end_offset = chunk->used_bytes,
            .first_seq = cursor_seq,
            .entry_count = take,
        });
        cursor_seq += take;
        remaining -= take;
    }

    if (remaining != 0) {
        snap.status = WalReadStatus::kCorruptSlot;
        snap.slices.clear();
        return snap;
    }

    snap.status = WalReadStatus::kOk;
    snap.total_entries = count;
    snap.next_seq = from_seq + count;
    return snap;
}

WalReadResult WalRing::ReadFrom(WalSeq from_seq, size_t max_entries) const {
    RawReadSnapshot snap;
    {
        std::shared_lock<std::shared_mutex> lock(mutex_);
        snap = SnapshotRangeLocked(from_seq, max_entries);
    }

    WalReadResult result;
    result.status = snap.status;
    result.next_seq = snap.next_seq;
    result.last_seq = snap.last_seq;
    if (snap.status != WalReadStatus::kOk || snap.total_entries == 0) {
        return result;
    }

    result.entries.reserve(snap.total_entries);
    for (const auto& slice : snap.slices) {
        ByteReader r{slice.chunk->data.get() + slice.start_offset,
                     slice.chunk->data.get() + slice.end_offset};
        for (uint32_t i = 0; i < slice.entry_count; ++i) {
            uint64_t body_len = 0;
            if (!r.ReadVarint(body_len) || body_len > r.Remaining()) {
                result.status = WalReadStatus::kCorruptSlot;
                result.entries.clear();
                result.next_seq = 0;
                return result;
            }
            auto entry = std::make_shared<WalEntry>();
            if (!DecodeCompactRecordToEntry(
                    slice.first_seq + i, r.ptr, static_cast<size_t>(body_len),
                    snap.pools->uuids, snap.pools->strings, *entry)) {
                result.status = WalReadStatus::kCorruptSlot;
                result.entries.clear();
                result.next_seq = 0;
                return result;
            }
            r.ptr += body_len;
            result.entries.push_back(std::move(entry));
        }
    }
    return result;
}

WalEncodedReadResult WalRing::ReadEncodedFrom(WalSeq from_seq,
                                              size_t max_entries) const {
    RawReadSnapshot snap;
    {
        std::shared_lock<std::shared_mutex> lock(mutex_);
        snap = SnapshotRangeLocked(from_seq, max_entries);
    }

    WalEncodedReadResult result;
    result.status = snap.status;
    result.next_seq = snap.next_seq;
    result.last_seq = snap.last_seq;
    if (snap.status != WalReadStatus::kOk || snap.total_entries == 0) {
        return result;
    }

    result.entries.reserve(snap.total_entries);
    WalEntryWire wire;
    for (const auto& slice : snap.slices) {
        ByteReader r{slice.chunk->data.get() + slice.start_offset,
                     slice.chunk->data.get() + slice.end_offset};
        for (uint32_t i = 0; i < slice.entry_count; ++i) {
            uint64_t body_len = 0;
            if (!r.ReadVarint(body_len) || body_len > r.Remaining()) {
                result.status = WalReadStatus::kCorruptSlot;
                result.entries.clear();
                result.next_seq = 0;
                return result;
            }
            if (!DecodeCompactRecordToWire(
                    slice.first_seq + i, r.ptr, static_cast<size_t>(body_len),
                    snap.pools->uuids, snap.pools->strings, wire)) {
                result.status = WalReadStatus::kCorruptSlot;
                result.entries.clear();
                result.next_seq = 0;
                return result;
            }
            r.ptr += body_len;
            result.entries.push_back(
                struct_pack::serialize<std::vector<uint8_t>>(wire));
        }
    }
    return result;
}

WalSeq WalRing::first_seq() const {
    std::shared_lock<std::shared_mutex> lock(mutex_);
    return first_;
}

WalSeq WalRing::last_seq() const {
    std::shared_lock<std::shared_mutex> lock(mutex_);
    return last_;
}

WalSeq WalRing::next_seq() const {
    std::shared_lock<std::shared_mutex> lock(mutex_);
    return last_ + 1;
}

size_t WalRing::size() const {
    std::shared_lock<std::shared_mutex> lock(mutex_);
    return SizeLocked();
}

size_t WalRing::capacity() const { return capacity_; }

size_t WalRing::max_bytes() const { return max_bytes_; }

size_t WalRing::bytes_used() const {
    std::shared_lock<std::shared_mutex> lock(mutex_);
    return live_chunk_bytes_ + free_chunk_bytes_ + pools_->bytes_used();
}

uint64_t WalRing::overwritten_entries() const {
    std::shared_lock<std::shared_mutex> lock(mutex_);
    return overwritten_entries_;
}

void WalRing::Clear() {
    std::deque<std::shared_ptr<Chunk>> dropped_chunks;
    std::vector<std::shared_ptr<Chunk>> dropped_free;
    {
        std::unique_lock<std::shared_mutex> lock(mutex_);
        dropped_chunks.swap(chunks_);
        dropped_free.swap(free_chunks_);
        live_chunk_bytes_ = 0;
        free_chunk_bytes_ = 0;
        first_ = kFirstWalSeq;
        last_ = 0;
        overwritten_entries_ = 0;
    }
}

}  // namespace mooncake::ha::simple_ha
