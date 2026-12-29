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

#include "ha/simple_ha/simple_ha_wal.h"

#include <algorithm>
#include <iterator>
#include <utility>

namespace mooncake::ha::simple_ha {
namespace {

SimpleHAPullStatus MapStatus(WalReadStatus status) {
    switch (status) {
        case WalReadStatus::kOk:
            return SimpleHAPullStatus::kOk;
        case WalReadStatus::kCaughtUp:
            return SimpleHAPullStatus::kCaughtUp;
        case WalReadStatus::kGap:
            return SimpleHAPullStatus::kGap;
        case WalReadStatus::kInvalidSequence:
            return SimpleHAPullStatus::kInvalidSequence;
        case WalReadStatus::kCorruptSlot:
            return SimpleHAPullStatus::kCorruptSlot;
    }
    return SimpleHAPullStatus::kCorruptSlot;
}

}  // namespace

SimpleHAWal::SimpleHAWal(IncarnationId incarnation, size_t capacity,
                         size_t max_bytes)
    : incarnation_(std::move(incarnation)), ring_(capacity, max_bytes) {}

WalSeq SimpleHAWal::AppendSet(ObjectRecord record) {
    const WalSeq seq = ring_.Append(WalOp::kSetObject, std::move(record));
    WakePullWaiters();
    return seq;
}

WalSeq SimpleHAWal::AppendDel(const TenantId& tenant_id, std::string key) {
    const WalSeq seq = ring_.Append(WalOp::kDelObject,
                                    WalDelObject{tenant_id, std::move(key)});
    WakePullWaiters();
    return seq;
}

WalSeq SimpleHAWal::AppendMount(SegmentRecord record) {
    const WalSeq seq = ring_.Append(WalOp::kMountSegment, std::move(record));
    WakePullWaiters();
    return seq;
}

WalSeq SimpleHAWal::AppendUnmount(const UUID& segment_id) {
    const WalSeq seq =
        ring_.Append(WalOp::kUnmountSegment, WalUnmountSegment{segment_id});
    WakePullWaiters();
    return seq;
}

WalSeq SimpleHAWal::AppendUpdate(SegmentRecord record) {
    const WalSeq seq = ring_.Append(WalOp::kUpdateSegment, std::move(record));
    WakePullWaiters();
    return seq;
}

bool SimpleHAWal::AddPullWaiter(WalSeq caught_up_last,
                                std::chrono::steady_clock::time_point deadline,
                                WakeFn wake) {
    uint64_t id = 0;
    {
        std::lock_guard<std::mutex> lock(pull_waiters_mutex_);
        if (pull_waiters_closed_ || pull_waiters_.size() >= kMaxPullWaiters) {
            return false;
        }
        id = ++next_pull_waiter_id_;
        pull_waiters_.push_back(PullWaiter{id, deadline, std::move(wake)});
        has_pull_waiters_.store(true, std::memory_order_seq_cst);
    }
    // An append after the caller's pull and before the flag was set saw no
    // waiter. Take the waiter back if one happened; if an append, expiry or
    // close already took it, it has been or is being woken.
    if (ring_.last_seq() == caught_up_last) {
        return true;
    }
    std::lock_guard<std::mutex> lock(pull_waiters_mutex_);
    auto it = std::find_if(
        pull_waiters_.begin(), pull_waiters_.end(),
        [id](const PullWaiter& waiter) { return waiter.id == id; });
    if (it == pull_waiters_.end()) {
        return true;
    }
    pull_waiters_.erase(it);
    has_pull_waiters_.store(!pull_waiters_.empty(), std::memory_order_relaxed);
    return false;
}

void SimpleHAWal::WakePullWaiters() {
    // seq_cst pairs with the store in AddPullWaiter: either this load sees
    // the waiter, or AddPullWaiter's re-check sees this append.
    if (!has_pull_waiters_.load(std::memory_order_seq_cst)) {
        return;
    }
    std::vector<PullWaiter> woken;
    {
        std::lock_guard<std::mutex> lock(pull_waiters_mutex_);
        woken.swap(pull_waiters_);
        has_pull_waiters_.store(false, std::memory_order_relaxed);
    }
    RunWaiters(std::move(woken), WakeReason::kAppended);
}

void SimpleHAWal::ExpirePullWaiters(std::chrono::steady_clock::time_point now) {
    if (!has_pull_waiters_.load(std::memory_order_seq_cst)) {
        return;
    }
    std::vector<PullWaiter> expired;
    {
        std::lock_guard<std::mutex> lock(pull_waiters_mutex_);
        auto keep = std::partition(
            pull_waiters_.begin(), pull_waiters_.end(),
            [now](const PullWaiter& waiter) { return waiter.deadline > now; });
        expired.assign(std::make_move_iterator(keep),
                       std::make_move_iterator(pull_waiters_.end()));
        pull_waiters_.erase(keep, pull_waiters_.end());
        has_pull_waiters_.store(!pull_waiters_.empty(),
                                std::memory_order_relaxed);
    }
    RunWaiters(std::move(expired), WakeReason::kExpired);
}

void SimpleHAWal::ClosePullWaiters() {
    std::vector<PullWaiter> closed;
    {
        std::lock_guard<std::mutex> lock(pull_waiters_mutex_);
        pull_waiters_closed_ = true;
        closed.swap(pull_waiters_);
        has_pull_waiters_.store(false, std::memory_order_relaxed);
    }
    RunWaiters(std::move(closed), WakeReason::kClosed);
}

size_t SimpleHAWal::pull_waiter_count() const {
    std::lock_guard<std::mutex> lock(pull_waiters_mutex_);
    return pull_waiters_.size();
}

void SimpleHAWal::RunWaiters(std::vector<PullWaiter> waiters,
                             WakeReason reason) {
    for (auto& waiter : waiters) {
        waiter.wake(reason);
    }
}

SimpleHAPullResult SimpleHAWal::PullWal(const IncarnationId& session_id,
                                        WalSeq from_seq,
                                        size_t max_entries) {
    SimpleHAPullResult result;
    result.incarnation = incarnation_;
    if (session_id != incarnation_) {
        result.last_seq = ring_.last_seq();
        result.status = SimpleHAPullStatus::kSessionMismatch;
        return result;
    }

    WalReadResult read = ring_.ReadFrom(from_seq, max_entries);
    result.status = MapStatus(read.status);
    result.entries = std::move(read.entries);
    result.next_seq = read.next_seq;
    result.last_seq = read.last_seq;
    return result;
}

SimpleHAPullEncodedResult SimpleHAWal::PullWalEncoded(
    const IncarnationId& session_id, WalSeq from_seq, size_t max_entries) {
    SimpleHAPullEncodedResult result;
    result.incarnation = incarnation_;
    if (session_id != incarnation_) {
        result.last_seq = ring_.last_seq();
        result.status = SimpleHAPullStatus::kSessionMismatch;
        return result;
    }

    WalEncodedReadResult read = ring_.ReadEncodedFrom(from_seq, max_entries);
    result.status = MapStatus(read.status);
    result.entries = std::move(read.entries);
    result.next_seq = read.next_seq;
    result.last_seq = read.last_seq;
    return result;
}

IncarnationId SimpleHAWal::incarnation() const { return incarnation_; }

SimpleHAWal::CheckpointBase SimpleHAWal::SnapshotForCheckpoint() const {
    // WalRing::last_seq() takes the ring lock, so base is a linearization
    // point: every append with seq <= base has already applied.
    return CheckpointBase{incarnation_, ring_.last_seq()};
}

WalSeq SimpleHAWal::first_seq() const { return ring_.first_seq(); }

WalSeq SimpleHAWal::last_seq() const { return ring_.last_seq(); }

WalSeq SimpleHAWal::next_seq() const { return ring_.next_seq(); }

size_t SimpleHAWal::size() const { return ring_.size(); }

size_t SimpleHAWal::capacity() const { return ring_.capacity(); }

size_t SimpleHAWal::max_bytes() const { return ring_.max_bytes(); }

size_t SimpleHAWal::bytes_used() const { return ring_.bytes_used(); }

uint64_t SimpleHAWal::overwritten_entries() const {
    return ring_.overwritten_entries();
}

}  // namespace mooncake::ha::simple_ha
