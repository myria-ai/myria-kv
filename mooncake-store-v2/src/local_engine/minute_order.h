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

// The bucket engine's eviction order (local-engine.md 4.3): its items by
// the minute of what orders them (a bucket's latest access for kLru, its
// write for kFifo), the oldest first; within a minute, in the order they
// were put there.
//
// A ring of one-minute bins covering the latest `minutes` (30 days by
// default), each a circular doubly linked list through the items' own hooks
// with a sentinel, and `before_`, of the items older than the window. Every
// change is O(1): an item leaves its list through its own links, wherever it
// is, and goes to the end of its minute's bin. Time moves the window: the
// bins that leave it are appended to before_, oldest first, so before_ stays
// in order, and the ring slot of a minute is reused only once its items are
// there. Every call that places an item, or walks them, first moves the
// window to the minute it is given, so a slot never holds two minutes.
// Walking skips empty bins from `cursor_`, below which they are all empty.
//
// A minute before the window cannot be placed any more: MoveTo leaves the
// item where it is (kBeyondWindow), Insert appends it to before_ (recovery,
// whose input is in order; or a clock that jumped). The window never moves
// back while the clock goes back less than its length: places are taken at
// its newest minute meanwhile. A clock gone back further starts it again
// at the new minute, every item so far in before_, still in order.
//
// One thread; neither copied nor moved (the items point at its sentinels).
#pragma once

#include <algorithm>
#include <cassert>
#include <chrono>
#include <cstddef>
#include <cstdint>
#include <memory>

namespace mooncake::v2::local_engine::detail {

// Minutes since the epoch, rounded down.
inline int64_t MinuteOf(std::chrono::system_clock::time_point t) {
    return std::chrono::floor<std::chrono::minutes>(t.time_since_epoch())
        .count();
}

struct OrderLink {
    OrderLink* prev = nullptr;
    OrderLink* next = nullptr;
};

// In each item; linked while the item is in an order. Never copied: a hook
// moved from must be unlinked, and the new one is unlinked too.
template <typename T>
struct OrderHook : OrderLink {
    T* owner = nullptr;
    // The minute of its bin, or that it had when it went to before_.
    int64_t minute = 0;

    OrderHook() = default;
    OrderHook(const OrderHook&) = delete;
    OrderHook& operator=(const OrderHook&) = delete;
    OrderHook(OrderHook&& other) noexcept {
        assert(!other.linked());
        (void)other;
    }
    OrderHook& operator=(OrderHook&& other) noexcept {
        assert(!linked() && !other.linked());
        (void)other;
        return *this;
    }

    bool linked() const { return next != nullptr; }
};

template <typename T, OrderHook<T> T::* kHook>
class MinuteOrder {
   public:
    static constexpr int64_t kDefaultMinutes = 30 * 24 * 60;

    enum class Move : uint8_t {
        kMoved,
        // Not later than the minute it is ordered by: left as it is.
        kNotLater,
        // Before the window: left as it is.
        kBeyondWindow,
    };

    explicit MinuteOrder(int64_t minutes = kDefaultMinutes)
        : minutes_(std::max<int64_t>(minutes, 1)),
          bins_(std::make_unique<OrderLink[]>(minutes_)) {
        Reset(0);
    }
    MinuteOrder(const MinuteOrder&) = delete;
    MinuteOrder& operator=(const MinuteOrder&) = delete;

    // Empty, the window ending at minute `now`. Items still in it are not
    // touched: the caller drops them too.
    void Reset(int64_t now) {
        Empty(before_);
        for (int64_t i = 0; i < minutes_; ++i) {
            Empty(bins_[i]);
        }
        last_ = now;
        first_ = now - minutes_ + 1;
        cursor_ = first_;
        size_ = 0;
    }

    size_t size() const { return size_; }
    int64_t minutes() const { return minutes_; }
    // The window, [first, last].
    int64_t first() const { return first_; }
    int64_t last() const { return last_; }

    // Puts `item`, in no order, at the end of minute `minute`; it is
    // `now`. A later minute is taken as the window's newest.
    void Insert(T& item, int64_t minute, int64_t now) {
        Insert(item, minute, now, [](const T&) { return false; });
    }
    // The same, but ahead of the items at the end of its place that
    // `ahead_of(other)` says it goes before: walks back over those only
    // (kFifo: the few buckets written later that finished first).
    template <typename AheadOf>
    void Insert(T& item, int64_t minute, int64_t now, AheadOf&& ahead_of) {
        Advance(now);
        auto& hook = item.*kHook;
        assert(!hook.linked());
        hook.owner = &item;
        minute = std::min(minute, last_);
        OrderLink* list = &before_;
        if (minute >= first_) {
            list = &Bin(minute);
            cursor_ = std::min(cursor_, minute);
        }
        hook.minute = minute;
        OrderLink* at = list;  // goes before it
        while (at->prev != list &&
               ahead_of(*static_cast<const Hook*>(at->prev)->owner)) {
            at = at->prev;
        }
        LinkBefore(*at, hook);
        ++size_;
    }

    // Accessed at minute `now`: to the end of the window's newest minute,
    // after everything else.
    void Touch(T& item, int64_t now) {
        Advance(now);
        auto& hook = item.*kHook;
        assert(hook.linked());
        OrderLink& bin = Bin(last_);
        if (hook.minute == last_ && hook.next == &bin) {
            return;  // the newest already
        }
        Unlink(hook);
        LinkBin(last_, hook);
    }

    // Accessed at `minute`, which what it is ordered by does not show (a
    // read of another tier): to the end of that minute if it is later, in
    // the window, and not after `now` (taken as the newest minute).
    Move MoveTo(T& item, int64_t minute, int64_t now) {
        Advance(now);
        auto& hook = item.*kHook;
        assert(hook.linked());
        minute = std::min(minute, last_);
        if (minute <= hook.minute) {
            return Move::kNotLater;
        }
        if (minute < first_) {
            return Move::kBeyondWindow;
        }
        Unlink(hook);
        LinkBin(minute, hook);
        return Move::kMoved;
    }

    void Remove(T& item) {
        auto& hook = item.*kHook;
        assert(hook.linked());
        Unlink(hook);
        --size_;
    }

    // Calls `visit(T&)` on each item, the oldest first, while it returns
    // true; it is minute `now`. `visit` may remove the item it is given,
    // and no other, nor place any.
    template <typename Visit>
    void ForEach(int64_t now, Visit&& visit) {
        Advance(now);
        if (!Walk(before_, visit)) {
            return;
        }
        while (cursor_ <= last_ && IsEmpty(Bin(cursor_))) {
            ++cursor_;
        }
        for (int64_t m = cursor_; m <= last_; ++m) {
            if (!Walk(Bin(m), visit)) {
                return;
            }
        }
    }

    // Tests: the links agree, each bin holds its own minute only, the bins
    // below cursor_ are empty, and size() counts them.
    bool Valid() const {
        size_t n = 0;
        if (!ValidList(before_, nullptr, n)) {
            return false;
        }
        for (int64_t m = first_; m <= last_; ++m) {
            const OrderLink& bin = bins_[Slot(m)];
            if (m < cursor_ && !IsEmpty(bin)) {
                return false;
            }
            if (!ValidList(bin, &m, n)) {
                return false;
            }
        }
        return n == size_;
    }

   private:
    using Hook = OrderHook<T>;

    static void Empty(OrderLink& list) { list.prev = list.next = &list; }
    static bool IsEmpty(const OrderLink& list) { return list.next == &list; }

    int64_t Slot(int64_t minute) const {
        const int64_t s = minute % minutes_;
        return s < 0 ? s + minutes_ : s;
    }
    OrderLink& Bin(int64_t minute) { return bins_[Slot(minute)]; }

    // Before `at`: at the end of the list when `at` is its sentinel.
    static void LinkBefore(OrderLink& at, Hook& hook) {
        hook.prev = at.prev;
        hook.next = &at;
        at.prev->next = &hook;
        at.prev = &hook;
    }
    void LinkBin(int64_t minute, Hook& hook) {
        assert(minute >= first_ && minute <= last_);
        hook.minute = minute;
        LinkBefore(Bin(minute), hook);
        cursor_ = std::min(cursor_, minute);
    }
    static void Unlink(Hook& hook) {
        hook.prev->next = hook.next;
        hook.next->prev = hook.prev;
        hook.prev = hook.next = nullptr;
    }

    // Appends the items of `from` to before_, in order, and empties it.
    void Retire(OrderLink& from) {
        if (IsEmpty(from)) {
            return;
        }
        OrderLink* head = from.next;
        OrderLink* tail = from.prev;
        head->prev = before_.prev;
        before_.prev->next = head;
        tail->next = &before_;
        before_.prev = tail;
        Empty(from);
    }

    // The window to end at `now`: the bins that leave it, oldest first, to
    // before_. At most `minutes_` bins, each O(1); the empty ones below
    // cursor_ not even looked at.
    void Advance(int64_t now) {
        if (now <= last_) {
            if (now >= first_) {
                return;  // the same minute, or the clock went back a little
            }
            // Back further than the window: everything so far before it.
            for (int64_t m = std::max(first_, cursor_); m <= last_; ++m) {
                Retire(Bin(m));
            }
            last_ = now;
            first_ = now - minutes_ + 1;
            cursor_ = first_;
            return;
        }
        const int64_t first = now - minutes_ + 1;
        const int64_t leaving = std::min(last_, first - 1);
        for (int64_t m = std::max(first_, cursor_); m <= leaving; ++m) {
            Retire(Bin(m));
        }
        last_ = now;
        first_ = first;
        cursor_ = std::max(cursor_, first_);
    }

    template <typename Visit>
    static bool Walk(OrderLink& list, Visit& visit) {
        for (OrderLink* link = list.next; link != &list;) {
            OrderLink* next = link->next;
            if (!visit(*static_cast<Hook*>(link)->owner)) {
                return false;
            }
            link = next;
        }
        return true;
    }

    // `minute`: what every item of a bin must have; null for before_.
    static bool ValidList(const OrderLink& list, const int64_t* minute,
                          size_t& n) {
        const OrderLink* prev = &list;
        for (const OrderLink* link = list.next; link != &list;
             link = link->next) {
            if (link == nullptr || link->prev != prev) {
                return false;
            }
            const Hook* hook = static_cast<const Hook*>(link);
            if (hook->owner == nullptr ||
                (minute != nullptr && hook->minute != *minute)) {
                return false;
            }
            prev = link;
            ++n;
        }
        return list.prev == prev;
    }

    const int64_t minutes_;
    std::unique_ptr<OrderLink[]> bins_;
    OrderLink before_;
    // The window: [first_, last_], last_ - first_ + 1 == minutes_.
    int64_t first_ = 0;
    int64_t last_ = 0;
    // The bins of [first_, cursor_) are empty.
    int64_t cursor_ = 0;
    size_t size_ = 0;
};

}  // namespace mooncake::v2::local_engine::detail
