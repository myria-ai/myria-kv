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

// The bucket engine's disk queue (local-engine.md 3.4). Disk I/O waits here,
// one queue per Priority, and starts only while what is in flight is under
// one budget, in cost: an I/O costs its bytes plus a fixed part, so that
// small I/O is held by its number and large I/O by its bytes. The disk gets
// enough to run at full speed and no more, so that the backlog stays here,
// where the order is ours, and not in the kernel's or the device's queues,
// which serve in arrival order. Reads and writes share the queues and the
// budget: the disk is one server, and the weights share it among foreground
// reads, offload and promotion.
//
// Weighted fair queueing: each queue has its virtual time, the tag of its
// last I/O, and the system has one, V, the smallest tag queued (kept when
// nothing is: V never goes down, and is never above a queued tag). An I/O
// is tagged on arrival with
//   tag = max(its queue's virtual time, V) + bytes / weight
// and the queue head with the smallest tag starts if it fits in the
// budget; if it does not, nothing overtakes it until enough has finished.
// While every queue has a backlog each gets its weight's share of the
// bytes; one alone gets all of it. Taking V into the tag keeps a queue that
// was idle from coming back with old, small tags and taking the disk until
// it catches up, and keeps a new foreground read ahead of an older
// background backlog.
//
// The tags count bytes, not cost: the weights share the disk's bytes among
// the priorities, as before the cost.
//
// The virtual time decides what starts next; once started, an I/O is just
// in flight, whatever its priority or kind: the budget counts them all
// alike. Kept small, what is in flight drains fast, and an I/O that waits
// for room waits little.
//
// An I/O over the budget starts when nothing is in flight, alone: it is
// never stuck.
//
// Single-threaded: the engine's IO thread only.
#pragma once

#include <array>
#include <chrono>
#include <cstdint>
#include <deque>
#include <functional>

#include "mooncake_v2/local_engine/local_engine.h"

namespace mooncake::v2::local_engine::detail {

// What an I/O is, for the statistics only: the queues and the budget do not
// tell reads and writes apart.
enum class IoKind : uint8_t { kRead = 0, kWrite = 1 };

class IoScheduler {
   public:
    // In flight, of every priority and kind together: at most `cost`, an
    // I/O of n bytes costing n + io_cost.
    struct Budget {
        uint64_t cost = 0;
        uint64_t io_cost = 0;
    };
    // Weights of at least 1.
    IoScheduler(std::array<uint32_t, kPriorities> weights, Budget budget);

    // Queues an I/O of `bytes`; `start` runs inside Dispatch when its turn
    // comes, and the I/O reports its end with Finish(kind, bytes).
    void Queue(Priority priority, IoKind kind, uint64_t bytes,
               std::function<void()> start);
    // Starts the queued I/O whose turn it is, as much as fits. Returns how
    // many started.
    size_t Dispatch();
    void Finish(IoKind kind, uint64_t bytes);
    // From now on every I/O starts at once, the queued ones at the next
    // Dispatch (Close: the ring drains what is in flight, and the callbacks
    // of what finishes may queue more).
    void Unlimit() { unlimited_ = true; }

    bool Empty() const { return queued_ == 0; }
    // The disk queue's part of Stats.
    void Fill(Stats& stats) const;

    // For tests, in bytes at weight 1: V, and a queue's head tag (-1 when
    // it is empty).
    double VirtualTime() const;
    double HeadTag(Priority priority) const;

    // Tag units per byte at weight 1.
    static constexpr uint64_t kTagScale = 1024;

   private:
    using Clock = std::chrono::steady_clock;
    // Wide enough never to wrap: a disk at 10 GB/s for a century.
    using Tag = unsigned __int128;
    struct Op {
        Tag tag = 0;
        uint64_t bytes = 0;
        IoKind kind = IoKind::kRead;
        Clock::time_point queued;
        std::function<void()> start;
    };
    uint64_t CostOf(uint64_t bytes) const { return bytes + budget_.io_cost; }
    bool Fits(uint64_t bytes) const;
    void Start(size_t priority, Op op);
    // V to the smallest tag queued; kept when nothing is.
    void Advance();

    std::array<uint32_t, kPriorities> weights_;
    Budget budget_;
    bool unlimited_ = false;
    // In arrival order, so in tag order.
    std::array<std::deque<Op>, kPriorities> queues_;
    std::array<Tag, kPriorities> last_tag_{};
    Tag virtual_time_ = 0;
    size_t queued_ = 0;

    uint64_t ops_ = 0;
    uint64_t cost_ = 0;
    uint64_t reads_ = 0;
    uint64_t read_bytes_ = 0;
    uint64_t writes_ = 0;
    uint64_t write_bytes_ = 0;
    std::array<Stats::PriorityStats, kPriorities> stats_{};
};

}  // namespace mooncake::v2::local_engine::detail
