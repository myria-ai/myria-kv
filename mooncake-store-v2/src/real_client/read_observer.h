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

// Read coalescing's observe mode (mooncake-2.0/read-coalescing.md 3.4): how
// many SSD reads met an in-flight read of the same value, and of the same
// batch, were reads coalesced. Counts only: nothing waits, nothing is
// shared, every read goes on as without it.
#pragma once

#include <algorithm>
#include <cstdint>
#include <cstring>
#include <functional>
#include <memory>
#include <mutex>
#include <numeric>
#include <string>
#include <string_view>
#include <unordered_set>
#include <utility>
#include <vector>

#include "mooncake_v2/real_client/client_metrics.h"

namespace mooncake::v2::real_client {

// The identities of reads in flight, one entry per identity: the first
// reader of one (its leader) enters it and its guard takes it out when its
// read ended; readers that come meanwhile are told so and enter nothing.
// So an identity is in flight as long as the read of its first reader, as
// a flight would be with coalescing on, not as long as any reader's.
template <typename Key, typename Hash = std::hash<Key>>
class InflightSet {
    struct State {
        mutable std::mutex mutex;
        std::unordered_set<Key, Hash> keys;
    };

   public:
    // Movable. A leader's takes its identity out when destroyed or
    // Released; any other does nothing. Holds a weak reference so a guard
    // destroyed after its InflightSet is a harmless no-op.
    class Guard {
       public:
        Guard() = default;
        Guard(Guard&& other) noexcept
            : state_(std::move(other.state_)),
              key_(std::move(other.key_)),
              leader_(std::exchange(other.leader_, false)) {
            other.state_.reset();
        }
        Guard& operator=(Guard&& other) noexcept {
            if (this != &other) {
                Release();
                state_ = std::move(other.state_);
                other.state_.reset();
                key_ = std::move(other.key_);
                leader_ = std::exchange(other.leader_, false);
            }
            return *this;
        }
        Guard(const Guard&) = delete;
        Guard& operator=(const Guard&) = delete;
        ~Guard() { Release(); }
        bool leader() const { return leader_; }
        void Release() {
            if (!std::exchange(leader_, false)) return;
            if (auto s = state_.lock()) {
                std::lock_guard lock(s->mutex);
                s->keys.erase(key_);
            }
            state_.reset();
        }

       private:
        friend class InflightSet;
        Guard(std::weak_ptr<State> state, Key key)
            : state_(std::move(state)), key_(std::move(key)), leader_(true) {}
        std::weak_ptr<State> state_;
        Key key_{};
        bool leader_ = false;
    };

    // The guard, and whether a read of `key` was in flight already (then
    // the guard is not a leader's).
    std::pair<Guard, bool> Enter(Key key) {
        std::lock_guard lock(state_->mutex);
        if (!state_->keys.insert(key).second) return {Guard(), true};
        return {Guard(state_, std::move(key)), false};
    }
    size_t size() const {
        std::lock_guard lock(state_->mutex);
        return state_->keys.size();
    }

   private:
    std::shared_ptr<State> state_ = std::make_shared<State>();
};

// One value's identity: its storage key (tenant, '\0', key: not joined into
// one string with the size) and size; for a reader, whether it reads this
// host's disk or another's (read-coalescing.md 5.1).
struct ValueId {
    std::string storage_key;
    uint64_t size = 0;
    bool remote = false;
    bool operator==(const ValueId&) const = default;
};
struct ValueIdHash {
    size_t operator()(const ValueId& v) const {
        size_t h = std::hash<std::string>()(v.storage_key);
        h ^= std::hash<uint64_t>()(v.size) + 0x9e3779b97f4a7c15ull + (h << 6) +
             (h >> 2);
        return h ^ (v.remote ? 0x5bd1e995u : 0u);
    }
};

// Canonical sorted index order of a batch's (storage_key, size) pairs, shared
// by BatchId and whole-batch coalescing payload alignment.
inline std::vector<size_t> BatchOrder(const std::vector<std::string_view>& keys,
                                      const std::vector<uint64_t>& sizes) {
    std::vector<size_t> order(keys.size());
    std::iota(order.begin(), order.end(), 0);
    std::sort(order.begin(), order.end(), [&](size_t a, size_t b) {
        if (keys[a] != keys[b]) return keys[a] < keys[b];
        return sizes[a] < sizes[b];
    });
    return order;
}

// A batch's identity, as 1.x's coalesced SSD reads (c52401a): its (storage
// key, size) pairs sorted, length-prefixed, so that the same values asked
// in another order are the same batch; and, for a reader, which disk.
inline std::string BatchId(bool remote,
                           const std::vector<std::string_view>& keys,
                           const std::vector<uint64_t>& sizes,
                           const std::vector<size_t>& order) {
    auto put = [](std::string& out, uint64_t v) {
        char bytes[sizeof v];
        std::memcpy(bytes, &v, sizeof v);
        out.append(bytes, sizeof v);
    };
    size_t length = 1 + sizeof(uint64_t);
    for (const auto& k : keys) length += k.size() + 2 * sizeof(uint64_t);
    std::string id;
    id.reserve(length);
    id.push_back(remote ? '\1' : '\0');
    put(id, keys.size());
    for (size_t i : order) {
        put(id, keys[i].size());
        id.append(keys[i]);
        put(id, sizes[i]);
    }
    return id;
}

inline std::string BatchId(bool remote,
                           const std::vector<std::string_view>& keys,
                           const std::vector<uint64_t>& sizes) {
    return BatchId(remote, keys, sizes, BatchOrder(keys, sizes));
}

// In-flight SSD reads of a reader (DataPath::Get), by value and by batch.
class ReadObserver {
   public:
    // A batch's guards: kept until its read ended.
    struct Batch {
        std::vector<InflightSet<ValueId, ValueIdHash>::Guard> values;
        InflightSet<std::string>::Guard batch;
    };
    // Enters one batch, the values (storage key, size) one read reads
    // (read-coalescing.md 3.4): this host's disk's batch of a get, or one
    // owner's group. Adds what met reads in flight to `counted`. A value twice
    // in the batch meets its first. Empty: nothing.
    Batch Enter(bool remote, const std::vector<std::string_view>& keys,
                const std::vector<uint64_t>& sizes, ObservedReads& counted) {
        Batch out;
        if (keys.empty()) return out;
        uint64_t bytes = 0;
        out.values.reserve(keys.size());
        for (size_t i = 0; i < keys.size(); ++i) {
            bytes += sizes[i];
            auto [guard, met] =
                values_.Enter(ValueId{std::string(keys[i]), sizes[i], remote});
            if (met) {
                ++counted.dup_keys;
                counted.dup_bytes += sizes[i];
            } else {
                out.values.push_back(std::move(guard));
            }
        }
        counted.keys += keys.size();
        counted.bytes += bytes;
        auto [guard, met] = batches_.Enter(BatchId(remote, keys, sizes));
        if (met) {
            counted.dup_batch_keys += keys.size();
            counted.dup_batch_bytes += bytes;
        } else {
            out.batch = std::move(guard);
        }
        return out;
    }
    // In flight now: values, batches (tests).
    size_t values_in_flight() const { return values_.size(); }
    size_t batches_in_flight() const { return batches_.size(); }

   private:
    InflightSet<ValueId, ValueIdHash> values_;
    InflightSet<std::string> batches_;
};

}  // namespace mooncake::v2::real_client
