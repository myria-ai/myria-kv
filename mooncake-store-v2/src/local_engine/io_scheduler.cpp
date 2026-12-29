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

#include "local_engine/io_scheduler.h"

#include <algorithm>
#include <utility>

namespace mooncake::v2::local_engine::detail {

IoScheduler::IoScheduler(std::array<uint32_t, kPriorities> weights,
                         Budget budget)
    : weights_(weights), budget_(budget) {
    for (auto& w : weights_) w = std::max<uint32_t>(w, 1);
}

void IoScheduler::Queue(Priority priority, IoKind kind, uint64_t bytes,
                        std::function<void()> start) {
    const auto p = static_cast<size_t>(priority);
    const Tag cost = std::max<Tag>(1, Tag{bytes} * kTagScale / weights_[p]);
    const Tag tag = std::max(last_tag_[p], virtual_time_) + cost;
    last_tag_[p] = tag;
    Op op{.tag = tag,
          .bytes = bytes,
          .kind = kind,
          .queued = Clock::now(),
          .start = std::move(start)};
    if (unlimited_) {
        Start(p, std::move(op));
        return;
    }
    queues_[p].push_back(std::move(op));
    ++queued_;
    stats_[p].queued_ops += 1;
    stats_[p].queued_bytes += bytes;
    Advance();
}

void IoScheduler::Advance() {
    // Each queue is in tag order: the smallest tag queued is a head's.
    bool any = false;
    Tag smallest = 0;
    for (const auto& q : queues_) {
        if (q.empty()) continue;
        if (!any || q.front().tag < smallest) smallest = q.front().tag;
        any = true;
    }
    if (any) virtual_time_ = std::max(virtual_time_, smallest);
}

bool IoScheduler::Fits(uint64_t bytes) const {
    // Nothing in flight: anything starts, alone if it is over the budget.
    return unlimited_ || ops_ == 0 || cost_ + CostOf(bytes) <= budget_.cost;
}

size_t IoScheduler::Dispatch() {
    size_t started = 0;
    while (queued_ > 0) {
        // The head with the smallest tag starts if it fits; if it does not,
        // nothing overtakes it.
        size_t best = kPriorities;
        for (size_t p = 0; p < kPriorities; ++p) {
            if (queues_[p].empty()) continue;
            if (best == kPriorities ||
                queues_[p].front().tag < queues_[best].front().tag) {
                best = p;
            }
        }
        if (best == kPriorities || !Fits(queues_[best].front().bytes)) break;
        Op op = std::move(queues_[best].front());
        queues_[best].pop_front();
        --queued_;
        stats_[best].queued_ops -= 1;
        stats_[best].queued_bytes -= op.bytes;
        Advance();
        Start(best, std::move(op));
        ++started;
    }
    return started;
}

void IoScheduler::Start(size_t p, Op op) {
    ++ops_;
    cost_ += CostOf(op.bytes);
    if (op.kind == IoKind::kRead) {
        ++reads_;
        read_bytes_ += op.bytes;
    } else {
        ++writes_;
        write_bytes_ += op.bytes;
    }
    auto& s = stats_[p];
    s.started_ops += 1;
    s.started_bytes += op.bytes;
    s.queue_wait.Add(static_cast<uint64_t>(
        std::chrono::duration_cast<std::chrono::nanoseconds>(Clock::now() -
                                                             op.queued)
            .count()));
    op.start();
}

void IoScheduler::Finish(IoKind kind, uint64_t bytes) {
    --ops_;
    cost_ -= CostOf(bytes);
    if (kind == IoKind::kRead) {
        --reads_;
        read_bytes_ -= bytes;
    } else {
        --writes_;
        write_bytes_ -= bytes;
    }
}

void IoScheduler::Fill(Stats& stats) const {
    stats.priorities = stats_;
    stats.disk_reads_in_flight = reads_;
    stats.disk_read_bytes_in_flight = read_bytes_;
    stats.disk_writes_in_flight = writes_;
    stats.disk_write_bytes_in_flight = write_bytes_;
}

double IoScheduler::VirtualTime() const {
    return static_cast<double>(virtual_time_) / kTagScale;
}

double IoScheduler::HeadTag(Priority priority) const {
    const auto& q = queues_[static_cast<size_t>(priority)];
    return q.empty() ? -1.0 : static_cast<double>(q.front().tag) / kTagScale;
}

}  // namespace mooncake::v2::local_engine::detail
