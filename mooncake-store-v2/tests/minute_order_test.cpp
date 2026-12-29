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

// MinuteOrder (minute_order.h): the bucket engine's eviction order.
#include "local_engine/minute_order.h"

#include <gtest/gtest.h>

#include <algorithm>
#include <cstdint>
#include <memory>
#include <random>
#include <tuple>
#include <vector>

namespace mooncake::v2::local_engine::detail {
namespace {

struct Item {
    int id = 0;
    OrderHook<Item> hook;
};
using Order = MinuteOrder<Item, &Item::hook>;
using Move = Order::Move;

std::vector<int> Ids(Order& order, int64_t now) {
    std::vector<int> ids;
    order.ForEach(now, [&](Item& item) {
        ids.push_back(item.id);
        return true;
    });
    return ids;
}

// Items 0..n-1, stable in memory.
std::vector<std::unique_ptr<Item>> MakeItems(int n) {
    std::vector<std::unique_ptr<Item>> items;
    for (int i = 0; i < n; ++i) {
        items.push_back(std::make_unique<Item>());
        items.back()->id = i;
    }
    return items;
}

TEST(MinuteOrderTest, ByMinuteThenByArrival) {
    Order order(60);
    order.Reset(100);
    auto items = MakeItems(4);
    order.Insert(*items[0], 95, 100);
    order.Insert(*items[1], 93, 100);
    order.Insert(*items[2], 95, 100);
    order.Insert(*items[3], 94, 100);
    EXPECT_EQ(Ids(order, 100), (std::vector<int>{1, 3, 0, 2}));
    EXPECT_EQ(order.size(), 4u);
    EXPECT_TRUE(order.Valid());
}

TEST(MinuteOrderTest, InsertGoesAheadOfThoseItSays) {
    Order order(60);
    order.Reset(100);
    auto items = MakeItems(6);
    auto by_id = [](const Item& item) {
        return [&item](const Item& other) { return other.id > item.id; };
    };
    order.Insert(*items[0], 99, 100, by_id(*items[0]));
    order.Insert(*items[3], 100, 100, by_id(*items[3]));
    order.Insert(*items[4], 100, 100, by_id(*items[4]));
    // Finished after 3 and 4: ahead of them, in its own minute only.
    order.Insert(*items[2], 100, 100, by_id(*items[2]));
    order.Insert(*items[1], 100, 100, by_id(*items[1]));
    EXPECT_EQ(Ids(order, 100), (std::vector<int>{0, 1, 2, 3, 4}));
    // Before the window too.
    order.Insert(*items[5], 10, 100, by_id(*items[5]));
    EXPECT_EQ(Ids(order, 100), (std::vector<int>{5, 0, 1, 2, 3, 4}));
    EXPECT_TRUE(order.Valid());
}

TEST(MinuteOrderTest, ALaterMinuteIsTheNewest) {
    Order order(60);
    order.Reset(100);
    auto items = MakeItems(2);
    order.Insert(*items[0], 100, 100);
    order.Insert(*items[1], 500, 100);  // clock skew: taken as minute 100
    EXPECT_EQ(Ids(order, 100), (std::vector<int>{0, 1}));
    EXPECT_EQ(items[1]->hook.minute, 100);
    EXPECT_TRUE(order.Valid());
}

TEST(MinuteOrderTest, TouchGoesAfterEverything) {
    Order order(60);
    order.Reset(100);
    auto items = MakeItems(3);
    for (int i = 0; i < 3; ++i) order.Insert(*items[i], 98 + i, 100);
    order.Touch(*items[0], 100);
    EXPECT_EQ(Ids(order, 100), (std::vector<int>{1, 2, 0}));
    order.Touch(*items[0], 100);  // the newest already: stays
    EXPECT_EQ(Ids(order, 100), (std::vector<int>{1, 2, 0}));
    order.Touch(*items[1], 103);  // a later minute
    EXPECT_EQ(Ids(order, 103), (std::vector<int>{2, 0, 1}));
    EXPECT_EQ(items[1]->hook.minute, 103);
    EXPECT_TRUE(order.Valid());
}

TEST(MinuteOrderTest, MoveToGoesToTheEndOfItsMinute) {
    Order order(60);
    order.Reset(100);
    auto items = MakeItems(4);
    order.Insert(*items[0], 70, 100);
    order.Insert(*items[1], 80, 100);
    order.Insert(*items[2], 85, 100);
    order.Insert(*items[3], 90, 100);
    // Read at 85, after item 2 was written then.
    EXPECT_EQ(order.MoveTo(*items[0], 85, 100), Move::kMoved);
    EXPECT_EQ(Ids(order, 100), (std::vector<int>{1, 2, 0, 3}));
    EXPECT_EQ(items[0]->hook.minute, 85);
    // Not later than what it is ordered by: left as it is.
    EXPECT_EQ(order.MoveTo(*items[0], 85, 100), Move::kNotLater);
    EXPECT_EQ(order.MoveTo(*items[0], 60, 100), Move::kNotLater);
    EXPECT_EQ(order.MoveTo(*items[3], 89, 100), Move::kNotLater);
    EXPECT_EQ(Ids(order, 100), (std::vector<int>{1, 2, 0, 3}));
    // After now: taken as now.
    EXPECT_EQ(order.MoveTo(*items[1], 1000, 100), Move::kMoved);
    EXPECT_EQ(items[1]->hook.minute, 100);
    EXPECT_EQ(Ids(order, 100), (std::vector<int>{2, 0, 3, 1}));
    EXPECT_TRUE(order.Valid());
}

TEST(MinuteOrderTest, MoveToBeforeTheWindowLeavesItWhereItIs) {
    Order order(10);  // [91, 100]
    order.Reset(100);
    auto items = MakeItems(3);
    order.Insert(*items[0], 92, 100);
    order.Insert(*items[1], 95, 100);
    order.Insert(*items[2], 99, 100);
    // At 106 the window is [97, 106]: 0 and 1 went before it.
    EXPECT_EQ(order.MoveTo(*items[0], 96, 106), Move::kBeyondWindow);
    EXPECT_EQ(Ids(order, 106), (std::vector<int>{0, 1, 2}));
    EXPECT_EQ(items[0]->hook.minute, 92);
    // Into the window: moved, from before_.
    EXPECT_EQ(order.MoveTo(*items[0], 99, 106), Move::kMoved);
    EXPECT_EQ(Ids(order, 106), (std::vector<int>{1, 2, 0}));
    EXPECT_TRUE(order.Valid());
}

TEST(MinuteOrderTest, OldBinsGoBeforeTheWindowInOrder) {
    Order order(4);
    order.Reset(10);
    auto items = MakeItems(12);
    // Minutes 10..21, one each, the window moving along; each ring slot
    // used three times.
    for (int i = 0; i < 12; ++i) {
        order.Insert(*items[i], 10 + i, 10 + i);
        EXPECT_TRUE(order.Valid());
    }
    std::vector<int> all(12);
    for (int i = 0; i < 12; ++i) all[i] = i;
    EXPECT_EQ(Ids(order, 21), all);
    // A read of the oldest, then of one in the window.
    order.Touch(*items[0], 21);
    order.Touch(*items[10], 22);
    EXPECT_EQ(Ids(order, 22),
              (std::vector<int>{1, 2, 3, 4, 5, 6, 7, 8, 9, 11, 0, 10}));
    EXPECT_TRUE(order.Valid());
}

TEST(MinuteOrderTest, ALongIdleTimeKeepsTheOrder) {
    Order order(60);
    order.Reset(1000);
    auto items = MakeItems(4);
    order.Insert(*items[0], 950, 1000);
    order.Insert(*items[1], 990, 1000);
    order.Insert(*items[2], 1000, 1000);
    // Nothing for a week: every bin left the window, in order.
    order.Insert(*items[3], 1000 + 7 * 1440, 1000 + 7 * 1440);
    EXPECT_EQ(Ids(order, 1000 + 7 * 1440), (std::vector<int>{0, 1, 2, 3}));
    EXPECT_EQ(order.first(), 1000 + 7 * 1440 - 59);
    EXPECT_TRUE(order.Valid());
    order.Remove(*items[1]);  // from before_
    EXPECT_EQ(Ids(order, 1000 + 7 * 1440), (std::vector<int>{0, 2, 3}));
    EXPECT_EQ(order.size(), 3u);
    EXPECT_TRUE(order.Valid());
}

TEST(MinuteOrderTest, AClockGoneBackALittleKeepsTheWindow) {
    Order order(60);
    order.Reset(100);
    auto items = MakeItems(3);
    order.Insert(*items[0], 100, 100);
    order.Insert(*items[1], 99, 95);  // back 5 minutes
    EXPECT_EQ(order.last(), 100);
    order.Insert(*items[2], 95, 95);
    order.Touch(*items[1], 95);  // to the newest minute, 100
    EXPECT_EQ(items[1]->hook.minute, 100);
    EXPECT_EQ(Ids(order, 95), (std::vector<int>{2, 0, 1}));
    EXPECT_TRUE(order.Valid());
}

TEST(MinuteOrderTest, AClockGoneBackPastTheWindowStartsItAgain) {
    Order order(60);
    order.Reset(10000);
    auto items = MakeItems(4);
    order.Insert(*items[0], 9990, 10000);
    order.Insert(*items[1], 10000, 10000);
    // Back a day: what was there goes first, in order.
    order.Insert(*items[2], 8560, 8560);
    EXPECT_EQ(order.last(), 8560);
    EXPECT_EQ(Ids(order, 8560), (std::vector<int>{0, 1, 2}));
    order.Insert(*items[3], 8550, 8561);
    EXPECT_EQ(Ids(order, 8561), (std::vector<int>{0, 1, 3, 2}));
    // A read moves even those from before.
    order.Touch(*items[0], 8561);
    EXPECT_EQ(Ids(order, 8561), (std::vector<int>{1, 3, 2, 0}));
    // Moves work in the new window; not for those whose minute is later.
    EXPECT_EQ(order.MoveTo(*items[3], 8555, 8561), Move::kMoved);
    EXPECT_EQ(order.MoveTo(*items[1], 8561, 8561), Move::kNotLater);
    EXPECT_TRUE(order.Valid());
}

TEST(MinuteOrderTest, ForEachStopsAndMayRemoveTheItemItIsGiven) {
    Order order(60);
    order.Reset(100);
    auto items = MakeItems(5);
    for (int i = 0; i < 5; ++i) order.Insert(*items[i], 96 + i, 100);
    std::vector<int> seen;
    order.ForEach(100, [&](Item& item) {
        seen.push_back(item.id);
        if (item.id % 2 == 0) order.Remove(item);
        return item.id < 3;
    });
    EXPECT_EQ(seen, (std::vector<int>{0, 1, 2, 3}));
    EXPECT_EQ(Ids(order, 100), (std::vector<int>{1, 3, 4}));
    EXPECT_FALSE(items[0]->hook.linked());
    EXPECT_TRUE(order.Valid());
}

TEST(MinuteOrderTest, EmptyBinsAreSkipped) {
    Order order(30 * 24 * 60);
    order.Reset(1000000);
    auto items = MakeItems(2);
    order.Insert(*items[0], 1000000 - 20 * 1440, 1000000);
    order.Insert(*items[1], 1000000, 1000000);
    EXPECT_EQ(Ids(order, 1000000), (std::vector<int>{0, 1}));
    order.Remove(*items[0]);
    EXPECT_EQ(Ids(order, 1000000), (std::vector<int>{1}));
    order.Remove(*items[1]);
    EXPECT_EQ(Ids(order, 1000000), std::vector<int>{});
    EXPECT_EQ(order.size(), 0u);
    EXPECT_TRUE(order.Valid());
}

TEST(MinuteOrderTest, AMovedHookMustBeUnlinked) {
    Item a;
    a.id = 7;
    Item b(std::move(a));  // as a bucket moved into its map
    EXPECT_FALSE(b.hook.linked());
    Order order(60);
    order.Reset(0);
    order.Insert(b, 0, 0);
    EXPECT_EQ(Ids(order, 0), std::vector<int>{7});
}

// Random operations against a plain model: each item ordered by (minute,
// the count of placements when it was last placed). The window moves with
// a clock that goes forward, sometimes far, and back a little; Insert only
// within the window (as the engine, but for recovery).
TEST(MinuteOrderTest, RandomOperationsMatchTheModel) {
    for (const int64_t window : {int64_t{1}, int64_t{7}, int64_t{60}}) {
        std::mt19937_64 rng(window * 7919);
        Order order(window);
        int64_t now = 50000;
        order.Reset(now);
        int64_t last = now;  // the window's newest minute, as the model sees
        struct Model {
            bool linked = false;
            int64_t minute = 0;
            uint64_t stamp = 0;
        };
        constexpr int kItems = 64;
        auto items = MakeItems(kItems);
        std::vector<Model> model(kItems);
        uint64_t stamps = 0;
        auto place = [&](int i, int64_t minute) {
            model[i] = Model{true, minute, ++stamps};
        };
        auto expected = [&] {
            std::vector<std::tuple<int64_t, uint64_t, int>> sorted;
            for (int i = 0; i < kItems; ++i) {
                if (model[i].linked) {
                    sorted.emplace_back(model[i].minute, model[i].stamp, i);
                }
            }
            std::sort(sorted.begin(), sorted.end());
            std::vector<int> ids;
            for (const auto& s : sorted) ids.push_back(std::get<2>(s));
            return ids;
        };
        for (int step = 0; step < 20000; ++step) {
            // The clock.
            const int r = static_cast<int>(rng() % 100);
            if (r < 30) {
                now += static_cast<int64_t>(rng() % 3);
            } else if (r < 33) {
                now += static_cast<int64_t>(rng() % (3 * window + 2));
            } else if (r < 36) {
                now -= std::min<int64_t>(
                    static_cast<int64_t>(rng() % (window + 1)),
                    now - (last - window + 1));
            }
            last = std::max(last, now);
            const int64_t first = last - window + 1;
            const int i = static_cast<int>(rng() % kItems);
            Item& item = *items[i];
            const int op = static_cast<int>(rng() % 4);
            if (!model[i].linked) {
                const int64_t minute =
                    first + static_cast<int64_t>(rng() % (window + 2));
                order.Insert(item, minute, now);
                place(i, std::min(minute, last));
            } else if (op == 0) {
                order.Remove(item);
                model[i].linked = false;
            } else if (op == 1) {
                order.Touch(item, now);
                place(i, last);
            } else {
                const int64_t minute =
                    model[i].minute - 2 +
                    static_cast<int64_t>(rng() % (2 * window + 4));
                const Move moved = order.MoveTo(item, minute, now);
                const int64_t m = std::min(minute, last);
                const Move want = m <= model[i].minute ? Move::kNotLater
                                  : m < first          ? Move::kBeyondWindow
                                                       : Move::kMoved;
                ASSERT_EQ(moved, want)
                    << "window " << window << " step " << step;
                if (want == Move::kMoved) place(i, m);
            }
            // Ids moves the window to now (Remove does not).
            ASSERT_EQ(Ids(order, now), expected())
                << "window " << window << " step " << step;
            ASSERT_EQ(order.first(), first);
            if (step % 64 == 0) {
                ASSERT_TRUE(order.Valid());
            }
        }
    }
}

}  // namespace
}  // namespace mooncake::v2::local_engine::detail
