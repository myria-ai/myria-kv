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

#include <cstddef>
#include <cstdint>
#include <deque>
#include <memory>
#include <mutex>
#include <shared_mutex>
#include <variant>
#include <vector>

#include "ha/simple_ha/simple_ha_types.h"

namespace mooncake::ha::simple_ha {

// Entries one PullWal returns at most when the request does not say
// (max_entries 0), and what a standby asks for by default
// (simple_ha_pull_max_entries). Older masters cap every pull at it, whatever
// the request asks (design note 08).
inline constexpr size_t kMaxPullWalBatchEntries = 131'072;
// The most entries one PullWal returns, whatever the request asks: about
// 300 MB encoded at 300 B an entry.
inline constexpr size_t kPullWalBatchEntriesLimit = 1'048'576;

enum class WalOp : uint8_t {
    kSetObject = 0,
    kDelObject = 1,
    kMountSegment = 2,
    kUnmountSegment = 3,
    kUpdateSegment = 4,
};

inline const char* WalOpToString(WalOp op) {
    switch (op) {
        case WalOp::kSetObject:
            return "SET";
        case WalOp::kDelObject:
            return "DEL";
        case WalOp::kMountSegment:
            return "MOUNT";
        case WalOp::kUnmountSegment:
            return "UNMOUNT";
        case WalOp::kUpdateSegment:
            return "UPDATE";
    }
    return "UNKNOWN";
}

// DEL only needs the object identity; the post-image is "absence".
struct WalDelObject {
    TenantId tenant_id;
    std::string key;
};

// UNMOUNT only needs the segment identity. The object replica cleanup is
// derived from the segment record when the entry is applied, identically on
// the leader and the standby.
struct WalUnmountSegment {
    UUID segment_id{0, 0};
};

using WalPayload =
    std::variant<ObjectRecord, WalDelObject, SegmentRecord, WalUnmountSegment>;

struct WalEntry {
    WalSeq seq{0};
    WalOp op{WalOp::kSetObject};
    WalPayload payload;
};

enum class WalReadStatus : uint8_t {
    // Entries are returned and next_seq points after the last one.
    kOk = 0,
    // from_seq == last + 1: the reader is caught up, entries is empty.
    kCaughtUp = 1,
    // from_seq < first: required entries have been overwritten.
    kGap = 2,
    // from_seq > last + 1: invalid cursor for this incarnation.
    kInvalidSequence = 3,
    // A slot does not contain the entry its sequence maps to.
    kCorruptSlot = 4,
};

inline const char* WalReadStatusToString(WalReadStatus status) {
    switch (status) {
        case WalReadStatus::kOk:
            return "ok";
        case WalReadStatus::kCaughtUp:
            return "caught_up";
        case WalReadStatus::kGap:
            return "gap";
        case WalReadStatus::kInvalidSequence:
            return "invalid_sequence";
        case WalReadStatus::kCorruptSlot:
            return "corrupt_slot";
    }
    return "unknown";
}

struct WalReadResult {
    WalReadStatus status{WalReadStatus::kOk};
    // Immutable entries. The ring may overwrite their chunks after the read
    // returns.
    std::vector<std::shared_ptr<const WalEntry>> entries;
    // Sequence to request on the next pull. 0 for gap / invalid / corrupt.
    WalSeq next_seq{0};
    // The ring's `last` at the time of the read.
    WalSeq last_seq{0};
};

struct WalEncodedReadResult {
    WalReadStatus status{WalReadStatus::kOk};
    // Wire-encoded entries (same format as EncodeWalEntry), produced outside
    // the ring lock directly from the compact chunk representation.
    std::vector<std::vector<uint8_t>> entries;
    // Sequence to request on the next pull. 0 for gap / invalid / corrupt.
    WalSeq next_seq{0};
    // The ring's `last` at the time of the read.
    WalSeq last_seq{0};
};

/**
 * Compact chunked in-memory WAL ring.
 *
 * Entries are compactly binary-encoded before acquiring the ring lock and
 * appended sequentially into fixed-size chunks (up to 4 MiB each) that are
 * recycled as whole chunks once all entries in a chunk fall behind `first_`.
 * This eliminates per-entry heap allocations and the 16 B/slot pointer table.
 *
 * Capacity is enforced primarily by `capacity` (entry count); when `max_bytes`
 * is non-zero, whole oldest chunks are also evicted if live chunk memory
 * exceeds `max_bytes` (while always keeping the newest chunk).
 *
 * Reads pin immutable chunk slices under a shared lock and decode or convert
 * to wire format outside the lock.
 */
class WalRing {
   public:
    static constexpr size_t kDefaultChunkBytes = 4 * 1024 * 1024;
    static constexpr size_t kMinChunkBytes = 4096;

    explicit WalRing(size_t capacity, size_t max_bytes = 0);
    ~WalRing();

    WalRing(const WalRing&) = delete;
    WalRing& operator=(const WalRing&) = delete;

    // Assigns the next sequence and appends the entry. Never fails; logs a
    // check failure if the payload alternative does not match `op`.
    WalSeq Append(WalOp op, WalPayload payload);

    // Returns at most `max_entries` entries starting at from_seq. The batch is
    // additionally capped by the number of readable entries (last - first + 1).
    WalReadResult ReadFrom(WalSeq from_seq, size_t max_entries) const;

    // Like ReadFrom, but converts compact records directly into WalEntryWire
    // byte payloads outside the ring lock without materializing intermediate
    // WalEntry objects.
    WalEncodedReadResult ReadEncodedFrom(WalSeq from_seq,
                                         size_t max_entries) const;

    [[nodiscard]] WalSeq first_seq() const;
    [[nodiscard]] WalSeq last_seq() const;
    // Sequence the ring will assign on the next append (last + 1; 1 if empty).
    [[nodiscard]] WalSeq next_seq() const;
    [[nodiscard]] size_t size() const;
    [[nodiscard]] size_t capacity() const;
    [[nodiscard]] size_t max_bytes() const;
    // Current memory held by live and recycled chunks plus internal pools.
    [[nodiscard]] size_t bytes_used() const;
    [[nodiscard]] uint64_t overwritten_entries() const;

    // Test-only reset. A new WAL incarnation uses a new ring instead.
    void Clear();

   private:
    struct Chunk;
    struct ChunkSlice;
    struct InternPools;
    struct RawReadSnapshot;

    static bool PayloadMatchesOp(WalOp op, const WalPayload& payload);
    [[nodiscard]] size_t SizeLocked() const;
    RawReadSnapshot SnapshotRangeLocked(WalSeq from_seq,
                                        size_t max_entries) const;

    const size_t capacity_;
    const size_t max_bytes_;
    const size_t chunk_target_bytes_;

    std::shared_ptr<InternPools> pools_;

    mutable std::shared_mutex mutex_;
    std::deque<std::shared_ptr<Chunk>> chunks_;
    std::vector<std::shared_ptr<Chunk>> free_chunks_;
    size_t live_chunk_bytes_{0};
    size_t free_chunk_bytes_{0};
    WalSeq first_{kFirstWalSeq};
    WalSeq last_{0};
    uint64_t overwritten_entries_{0};
};

}  // namespace mooncake::ha::simple_ha
