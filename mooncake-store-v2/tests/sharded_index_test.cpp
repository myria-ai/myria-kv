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

// The bucket engine's key index (local_engine/sharded_index.h).
#include "local_engine/sharded_index.h"

#include <gtest/gtest.h>

#include <algorithm>
#include <cstdint>
#include <functional>
#include <set>
#include <vector>

namespace mooncake::v2::local_engine::detail {
namespace {

// Keys are their own hashes, spread as std::hash spreads a key's.
struct Identity {
    size_t operator()(uint64_t k) const noexcept { return k; }
};
using Index = ShardedIndex<uint64_t, int, Identity, std::equal_to<>>;
constexpr size_t kShards = Index::kShards;

uint64_t Spread(uint64_t x) {  // splitmix64
    x += 0x9e3779b97f4a7c15ULL;
    x = (x ^ (x >> 30)) * 0xbf58476d1ce4e5b9ULL;
    x = (x ^ (x >> 27)) * 0x94d049bb133111ebULL;
    return x ^ (x >> 31);
}

TEST(ShardedIndexTest, FindsWhatGoesInAndCountsIt) {
    Index index;
    index.Reserve(0);
    const size_t buckets = index.buckets();
    EXPECT_GE(buckets, kShards * Index::kMinShardKeys);
    for (uint64_t i = 0; i < 10'000; ++i) {
        const uint64_t k = Spread(i);
        EXPECT_TRUE(index.TryEmplace(index.Shard(k), k, int(i)).second);
    }
    EXPECT_FALSE(index.TryEmplace(index.Shard(Spread(7)), Spread(7), 0).second);
    EXPECT_EQ(index.size(), 10'000u);
    for (uint64_t i = 0; i < 10'000; i += 2) {
        auto& shard = index.Shard(Spread(i));
        auto it = shard.find(Spread(i));
        ASSERT_NE(it, shard.end());
        EXPECT_EQ(it->second, int(i));
        index.Erase(shard, it);
    }
    EXPECT_EQ(index.size(), 5'000u);
    auto& shard = index.Shard(Spread(2));
    EXPECT_EQ(shard.find(Spread(2)), shard.end());
    EXPECT_EQ(index.buckets(), buckets);  // under the room reserved
    index.Clear();
    EXPECT_EQ(index.size(), 0u);
    EXPECT_EQ(index.buckets(), buckets);  // kept
}

// A shard grows alone, so no insert moves more than about one shard's keys;
// and the shards start at sizes spread over a doubling, so that they grow
// one after another: here at most 200 of them within any 1% of the inserts,
// and 528 had they started alike.
TEST(ShardedIndexTest, GrowsAShardAtATimeOneAfterAnother) {
    Index index;
    index.Reserve(0);
    const uint64_t n = kShards * Index::kMinShardKeys * 4;  // two doublings
    const uint64_t window = n / 100;
    size_t growths = 0, most_in_a_window = 0, in_window = 0;
    size_t largest = 0;
    for (uint64_t i = 0; i < n; ++i) {
        if (i % window == 0) {
            most_in_a_window = std::max(most_in_a_window, in_window);
            in_window = 0;
        }
        const uint64_t k = Spread(i);
        auto& shard = index.Shard(k);
        const size_t before = index.buckets();
        index.TryEmplace(shard, k, 0);
        if (index.buckets() != before) {
            ++growths;
            ++in_window;
            largest = std::max(largest, index.buckets() - before);
            // The shard now has about twice the room for its keys.
            EXPECT_LE(shard.bucket_count(), 3 * shard.size()) << i;
        }
    }
    EXPECT_EQ(index.size(), n);
    // Each shard grew once or twice, by about one shard's keys.
    EXPECT_GE(growths, kShards);
    EXPECT_LE(growths, 3 * kShards);
    EXPECT_LE(largest, 4 * n / kShards);
    EXPECT_LE(most_in_a_window, kShards / 16) << "of " << growths;
}

TEST(ShardedIndexTest, ReserveMakesRoomSpreadOverADoubling) {
    Index index;
    index.Reserve(kShards * 1000);
    size_t least = SIZE_MAX, most = 0;
    for (uint64_t i = 0; i < kShards * 64; ++i) {
        // A key in each shard: its top bits are the shard.
        const uint64_t shard_bits = (i % kShards) << (64 - Index::kShardBits);
        auto& shard = index.Shard(shard_bits);
        least = std::min(least, shard.bucket_count());
        most = std::max(most, shard.bucket_count());
    }
    EXPECT_GE(least, 1000u);
    EXPECT_GE(most, 1900u);
    EXPECT_LE(most, 2200u);
}

// A map rounds its size up to the next prime in a fixed list, about 10 per
// doubling: the sizes alone would leave ~400 shards alike, growing at the
// same count. Their load factors set them apart.
TEST(ShardedIndexTest, ShardsOfOneSizeGrowAtDifferentCounts) {
    Index index;
    index.Reserve(0);
    std::set<size_t> sizes, limits;
    for (uint64_t i = 0; i < kShards; ++i) {
        auto& shard = index.Shard(i << (64 - Index::kShardBits));
        sizes.insert(shard.bucket_count());
        limits.insert(static_cast<size_t>(shard.bucket_count() *
                                          shard.max_load_factor()));
        EXPECT_GT(shard.max_load_factor(), 1.0f - Index::kLoadSpread - 1e-6f);
        EXPECT_LE(shard.max_load_factor(), 1.0f);
    }
    EXPECT_LE(sizes.size(), 16u);
    EXPECT_GE(limits.size(), 60u);  // nearly every count from ~62 to ~127
}

}  // namespace
}  // namespace mooncake::v2::local_engine::detail
