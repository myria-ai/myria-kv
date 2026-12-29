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

// The bucket engine's key index: kShards hash maps, a key's chosen by the
// top bits of its hash.
//
// The index lives on the engine's one IO thread, and a std::unordered_map
// that outgrows its buckets rehashes every key at once, with every read and
// write waiting: in benchmark tests 1.4 to 3.7 s at 9 to 18 million
// keys. Here a shard grows alone, with 1/kShards of the keys (about 1 ms at
// 18 million). And the shards reach their limits one after another, not
// together: they start at sizes spread over one doubling, which doubling
// keeps; and since a map rounds its size up to the next prime in a fixed
// list, about 10 per doubling, which would leave ~400 shards alike, their
// load factors differ too, by up to one prime's step (8%). Filling to 18
// million keys, the longest IO round of 256 inserts takes 3.0 ms (4.4 ms
// with the sizes spread alone, 2.9 s with one map). Nothing has to be sized
// up front.
//
// A key is found in its shard: Shard(hash).find(...). It goes in and out
// through TryEmplace and Erase, which keep size() and buckets().
#pragma once

#include <algorithm>
#include <cmath>
#include <cstddef>
#include <cstdint>
#include <memory>
#include <unordered_map>
#include <utility>

namespace mooncake::v2::local_engine::detail {

template <typename Key, typename Value, typename Hash, typename Equal>
class ShardedIndex {
   public:
    using Map = std::unordered_map<Key, Value, Hash, Equal>;
    static constexpr size_t kShardBits = 12;
    static constexpr size_t kShards = size_t{1} << kShardBits;
    // Keys a shard holds before it first grows, at least.
    static constexpr size_t kMinShardKeys = 64;
    // Shards' load factors, from 1 - kLoadSpread to 1.
    static constexpr float kLoadSpread = 0.08f;
    static_assert(sizeof(size_t) == 8, "the shard is the hash's top bits");

    ShardedIndex() : shards_(std::make_unique<Map[]>(kShards)) {
        for (size_t i = 0; i < kShards; ++i) {
            // By i's bits reversed: unrelated to the shard's size in
            // Reserve, which goes up with i.
            size_t reversed = 0;
            for (size_t b = 0; b < kShardBits; ++b) {
                reversed |= ((i >> b) & 1) << (kShardBits - 1 - b);
            }
            shards_[i].max_load_factor(
                1.0f - kLoadSpread * static_cast<float>(reversed) / kShards);
        }
    }

    // Room for `keys` without growing, the shards' sizes spread over one
    // doubling (and their load factors). On an empty index.
    void Reserve(uint64_t keys) {
        const double per_shard = std::max(static_cast<double>(keys) / kShards,
                                          static_cast<double>(kMinShardKeys));
        buckets_ = 0;
        for (size_t i = 0; i < kShards; ++i) {
            shards_[i].reserve(static_cast<size_t>(
                per_shard * std::exp2(static_cast<double>(i) / kShards)));
            buckets_ += shards_[i].bucket_count();
        }
    }

    Map& Shard(size_t hash) { return shards_[hash >> (64 - kShardBits)]; }

    template <typename... Args>
    std::pair<typename Map::iterator, bool> TryEmplace(Map& shard, Key key,
                                                       Args&&... args) {
        const size_t before = shard.bucket_count();
        auto result =
            shard.try_emplace(std::move(key), std::forward<Args>(args)...);
        size_ += result.second;
        buckets_ += shard.bucket_count() - before;
        return result;
    }
    void Erase(Map& shard, typename Map::iterator it) {
        shard.erase(it);
        --size_;
    }
    // Keeps the buckets.
    void Clear() {
        for (size_t i = 0; i < kShards; ++i) shards_[i].clear();
        size_ = 0;
    }

    size_t size() const { return size_; }
    size_t buckets() const { return buckets_; }

   private:
    std::unique_ptr<Map[]> shards_;
    size_t size_ = 0;
    size_t buckets_ = 0;
};

}  // namespace mooncake::v2::local_engine::detail
