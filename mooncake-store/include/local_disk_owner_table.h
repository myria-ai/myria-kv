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

#include <glog/logging.h>

#include <array>
#include <atomic>
#include <cstdint>
#include <memory>
#include <mutex>
#include <string>
#include <string_view>
#include <unordered_map>

#include <boost/functional/hash.hpp>

#include "types.h"

namespace mooncake {

// Wait-free two-level interning table mapping (UUID client_id,
// std::string transport_endpoint) to a compact 16-bit owner index.
//
// Motivation:
//   A cluster has hundreds to a few thousand distinct (client_id, endpoint)
//   pairs, whereas Master holds 10^8+ LOCAL_DISK replicas. Storing only a
//   uint16_t index in Replica shrinks Replica from 88 B + heap endpoint string
//   to 24 B inline with zero heap allocation per LOCAL_DISK replica.
//
// Concurrency contract:
//   - Slots are append-only and immutable once Intern() returns their index.
//   - Chunks are never freed while the table is alive, so Get(idx) is
//     completely lock-free / wait-free (one atomic acquire load + array index).
//   - Callers publishing an index `idx` returned by Intern() across threads
//     MUST establish a happens-before relationship (e.g., via shard mutex or
//     release/acquire synchronization) before another thread calls Get(idx),
//     because slots after the first entry in a chunk are published through the
//     caller's synchronization rather than a per-slot atomic.
//   - Intern() uses a tiny thread-local cache to avoid mutex contention on
//     batched registrations from the same client(s).
//   - If more than 65,534 distinct pairs are ever interned, Intern() returns
//     kOverflowIdx (0xFFFF) so callers fall back to heap storage cleanly
//     without any hard capacity cliff.
class LocalDiskOwnerTable {
   public:
    static constexpr uint16_t kInvalidIdx = 0;
    static constexpr uint16_t kOverflowIdx = 0xFFFF;

    struct Entry {
        UUID client_id{0, 0};
        std::string transport_endpoint;
    };

    LocalDiskOwnerTable()
        : instance_id_(next_instance_id_.fetch_add(1, std::memory_order_relaxed)) {
        for (auto& chunk : chunks_) {
            chunk.store(nullptr, std::memory_order_relaxed);
        }
    }

    ~LocalDiskOwnerTable() {
        for (auto& chunk : chunks_) {
            delete[] chunk.load(std::memory_order_relaxed);
        }
    }

    LocalDiskOwnerTable(const LocalDiskOwnerTable&) = delete;
    LocalDiskOwnerTable& operator=(const LocalDiskOwnerTable&) = delete;

    // Immortal process-wide singleton so static destruction order never races
    // with background threads or surviving Replica instances.
    static LocalDiskOwnerTable& Global() {
        static auto* instance = new LocalDiskOwnerTable();
        return *instance;
    }

    // Interns (client_id, transport_endpoint) and returns a stable index in
    // [1, 65534], or kOverflowIdx if the table is full.
    uint16_t Intern(const UUID& client_id,
                    std::string_view transport_endpoint) {
        const size_t hash = HashKey(client_id, transport_endpoint);
        auto& tls = ThreadCache();
        auto& slot = tls[hash & (kTlsCacheSize - 1)];
        if (slot.instance_id == instance_id_ && slot.idx != kInvalidIdx &&
            slot.client_id == client_id &&
            slot.endpoint == transport_endpoint) {
            return slot.idx;
        }

        const uint16_t idx = InternSlow(client_id, transport_endpoint);
        if (idx != kOverflowIdx) {
            slot.instance_id = instance_id_;
            slot.idx = idx;
            slot.client_id = client_id;
            slot.endpoint = Get(idx).transport_endpoint;
        }
        return idx;
    }

    // Wait-free lookup for an index previously returned by Intern() (and
    // != kInvalidIdx && != kOverflowIdx). Requires a happens-before edge from
    // the Intern() call that produced `idx` (e.g. shard lock or release/acquire
    // publication of the owning Replica).
    const Entry& Get(uint16_t idx) const noexcept {
        DCHECK(idx != kInvalidIdx && idx != kOverflowIdx);
        const Entry* chunk =
            chunks_[idx >> kChunkBits].load(std::memory_order_acquire);
        DCHECK(chunk != nullptr);
        return chunk[idx & kChunkMask];
    }

    size_t Size() const {
        std::lock_guard<std::mutex> lock(mutex_);
        return next_idx_ > 1 ? static_cast<size_t>(next_idx_ - 1) : 0;
    }

   private:
    static constexpr uint32_t kChunkBits = 8;
    static constexpr uint32_t kChunkSize = 1u << kChunkBits;
    static constexpr uint32_t kChunkMask = kChunkSize - 1;
    static constexpr uint32_t kNumChunks = 1u << (16 - kChunkBits);
    static constexpr size_t kTlsCacheSize = 16;

    struct Key {
        UUID client_id;
        std::string endpoint;

        bool operator==(const Key& other) const noexcept {
            return client_id == other.client_id && endpoint == other.endpoint;
        }
    };

    struct KeyView {
        UUID client_id;
        std::string_view endpoint;
    };

    struct KeyHash {
        using is_transparent = void;

        size_t operator()(const Key& k) const noexcept {
            return HashKey(k.client_id, k.endpoint);
        }
        size_t operator()(const KeyView& k) const noexcept {
            return HashKey(k.client_id, k.endpoint);
        }
    };

    struct KeyEqual {
        using is_transparent = void;

        bool operator()(const Key& lhs, const Key& rhs) const noexcept {
            return lhs == rhs;
        }
        bool operator()(const Key& lhs, const KeyView& rhs) const noexcept {
            return lhs.client_id == rhs.client_id &&
                   lhs.endpoint == rhs.endpoint;
        }
        bool operator()(const KeyView& lhs, const Key& rhs) const noexcept {
            return lhs.client_id == rhs.client_id &&
                   lhs.endpoint == rhs.endpoint;
        }
    };

    static size_t HashKey(const UUID& client_id,
                          std::string_view endpoint) noexcept {
        size_t seed = 0;
        boost::hash_combine(seed, client_id.first);
        boost::hash_combine(seed, client_id.second);
        boost::hash_combine(seed, std::hash<std::string_view>{}(endpoint));
        return seed;
    }

    struct TlsCacheSlot {
        uint64_t instance_id{0};
        uint16_t idx{kInvalidIdx};
        UUID client_id{0, 0};
        std::string_view endpoint;
    };

    static std::array<TlsCacheSlot, kTlsCacheSize>& ThreadCache() {
        thread_local std::array<TlsCacheSlot, kTlsCacheSize> cache{};
        return cache;
    }

    uint16_t InternSlow(const UUID& client_id,
                        std::string_view transport_endpoint) {
        std::lock_guard<std::mutex> lock(mutex_);
        if (auto it = index_map_.find(KeyView{client_id, transport_endpoint});
            it != index_map_.end()) {
            return it->second;
        }
        if (next_idx_ >= kOverflowIdx) {
            return kOverflowIdx;
        }

        const uint16_t idx = static_cast<uint16_t>(next_idx_);
        const uint32_t chunk_idx = idx >> kChunkBits;
        const uint32_t offset = idx & kChunkMask;

        Entry* chunk = chunks_[chunk_idx].load(std::memory_order_relaxed);
        if (chunk == nullptr) {
            auto owned = std::make_unique<Entry[]>(kChunkSize);
            owned[offset].client_id = client_id;
            owned[offset].transport_endpoint.assign(transport_endpoint);
            chunk = owned.release();
            chunks_[chunk_idx].store(chunk, std::memory_order_release);
        } else {
            chunk[offset].client_id = client_id;
            chunk[offset].transport_endpoint.assign(transport_endpoint);
        }

        index_map_.emplace(Key{client_id, std::string(transport_endpoint)},
                           idx);
        ++next_idx_;
        return idx;
    }

    inline static std::atomic<uint64_t> next_instance_id_{1};
    const uint64_t instance_id_;
    std::array<std::atomic<Entry*>, kNumChunks> chunks_;
    mutable std::mutex mutex_;
    std::unordered_map<Key, uint16_t, KeyHash, KeyEqual> index_map_;
    uint32_t next_idx_{1};
};

}  // namespace mooncake
