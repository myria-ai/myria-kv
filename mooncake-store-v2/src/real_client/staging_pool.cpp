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

#include "real_client/staging_pool.h"

#include <sys/mman.h>

#include <algorithm>
#include <iterator>
#include <vector>

#include <glog/logging.h>

namespace mooncake::v2::real_client {

using async_simple::coro::Lazy;

namespace {

size_t RoundUp(size_t n, size_t unit) { return (n + unit - 1) / unit * unit; }

}  // namespace

StagingPool::StagingPool(size_t bytes, size_t reserved_for_p0) {
    size_ = RoundUp(bytes, kUnit);
    void* p = ::mmap(nullptr, size_, PROT_READ | PROT_WRITE,
                     MAP_PRIVATE | MAP_ANONYMOUS | MAP_POPULATE, -1, 0);
    if (p == MAP_FAILED) {
        PLOG(ERROR) << "real client: cannot map a staging buffer of " << size_
                    << " bytes";
        size_ = 0;
        return;
    }
    base_ = static_cast<char*>(p);
    reserved_for_p0_ =
        reserved_for_p0 == 0 ? 0 : std::min(RoundUp(reserved_for_p0, kUnit), size_);
    free_.emplace(0, size_);
    free_bytes_ = size_;
    largest_ = size_;
}

StagingPool::~StagingPool() {
    if (base_) ::munmap(base_, size_);
}

bool StagingPool::TakeLocked(size_t size, Block* out) {
    for (auto it = free_.begin(); it != free_.end(); ++it) {
        if (it->second < size) continue;
        const size_t offset = it->first;
        const size_t left = it->second - size;
        free_.erase(it);
        if (left > 0) free_.emplace(offset + size, left);
        free_bytes_ -= size;
        *out = Block{base_ + offset, size};
        return true;
    }
    return false;
}

Lazy<StagingPool::Block> StagingPool::Acquire(size_t size) {
    size = RoundUp(std::max<size_t>(size, 1), kUnit);
    Block block;
    if (size > size_) co_return block;
    OneShot ready;
    {
        std::lock_guard lock(mutex_);
        if (size > largest_) co_return block;
        if (waiters_.empty() && TakeLocked(size, &block)) co_return block;
        waiters_.push_back({size, &block, &ready});
    }
    co_await ready.Wait();
    co_return block;
}

StagingPool::Block StagingPool::TryAcquire(size_t size, size_t reserve_bytes) {
    size = RoundUp(std::max<size_t>(size, 1), kUnit);
    Block block;
    if (size > size_) return block;
    std::lock_guard lock(mutex_);
    if (!waiters_.empty()) return block;
    if (size > largest_) return block;
    if (free_bytes_ < size || free_bytes_ - size < reserve_bytes) return block;
    TakeLocked(size, &block);
    return block;
}

void StagingPool::FreeLocked(Block block, std::vector<OneShot*>& ready) {
    size_t offset = static_cast<size_t>(block.ptr - base_);
    size_t length = block.size;
    free_bytes_ += length;
    // Merged with its neighbours.
    auto next = free_.lower_bound(offset);
    if (next != free_.end() && offset + length == next->first) {
        length += next->second;
        next = free_.erase(next);
    }
    if (next != free_.begin()) {
        auto prev = std::prev(next);
        if (prev->first + prev->second == offset) {
            offset = prev->first;
            length += prev->second;
            free_.erase(prev);
        }
    }
    free_.emplace(offset, length);
    ServeLocked(ready);
}

void StagingPool::ServeLocked(std::vector<OneShot*>& ready) {
    // In arrival order: a large request is not passed by smaller ones.
    while (!waiters_.empty() &&
           TakeLocked(waiters_.front().size, waiters_.front().out)) {
        ready.push_back(waiters_.front().ready);
        waiters_.pop_front();
    }
}

void StagingPool::Free(Block block) {
    if (!block.ptr) return;
    std::vector<OneShot*> ready;
    {
        std::lock_guard lock(mutex_);
        FreeLocked(block, ready);
    }
    for (OneShot* r : ready) r->Set();
}

void StagingPool::FreeExcept(Block block, std::vector<Block> kept) {
    if (!block.ptr) return;
    std::sort(kept.begin(), kept.end(),
              [](const Block& a, const Block& b) { return a.ptr < b.ptr; });
    std::vector<OneShot*> ready;
    {
        std::lock_guard lock(mutex_);
        char* at = block.ptr;
        char* const end = block.ptr + block.size;
        for (const Block& k : kept) {
            if (!k.ptr) continue;
            if (k.ptr > at) {
                FreeLocked({at, static_cast<size_t>(k.ptr - at)}, ready);
            }
            at = std::max(at, k.ptr + k.size);
        }
        if (at < end) FreeLocked({at, static_cast<size_t>(end - at)}, ready);
    }
    for (OneShot* r : ready) r->Set();
}

void StagingPool::MeasureLocked() {
    size_t largest = 0, from = 0;
    for (const auto& [offset, length] : quarantined_) {
        if (offset > from) largest = std::max(largest, offset - from);
        from = std::max(from, offset + length);
    }
    largest_ = std::max(largest, size_ > from ? size_ - from : 0);
}

void StagingPool::Quarantine(Block block) {
    if (!block.ptr) return;
    std::vector<OneShot*> ready;
    {
        std::lock_guard lock(mutex_);
        quarantined_.emplace(static_cast<size_t>(block.ptr - base_),
                             block.size);
        quarantined_bytes_ += block.size;
        MeasureLocked();
        // Those never met now: woken with nothing, not holding up those
        // behind them.
        for (auto it = waiters_.begin(); it != waiters_.end();) {
            if (it->size <= largest_) {
                ++it;
                continue;
            }
            ready.push_back(it->ready);
            it = waiters_.erase(it);
        }
        ServeLocked(ready);
    }
    for (OneShot* r : ready) r->Set();
}

void StagingPool::Release(Block block) {
    if (!block.ptr) return;
    std::vector<OneShot*> ready;
    {
        std::lock_guard lock(mutex_);
        auto it = quarantined_.find(static_cast<size_t>(block.ptr - base_));
        if (it == quarantined_.end() || it->second != block.size) {
            LOG(DFATAL) << "real client: a staging block released that was "
                           "not quarantined";
            return;
        }
        quarantined_.erase(it);
        quarantined_bytes_ -= block.size;
        MeasureLocked();
        FreeLocked(block, ready);
    }
    for (OneShot* r : ready) r->Set();
}

size_t StagingPool::quarantined_bytes() const {
    std::lock_guard lock(mutex_);
    return quarantined_bytes_;
}

size_t StagingPool::largest() const {
    std::lock_guard lock(mutex_);
    return largest_;
}

size_t StagingPool::free_bytes() const {
    std::lock_guard lock(mutex_);
    return free_bytes_;
}

size_t StagingPool::waiters() const {
    std::lock_guard lock(mutex_);
    return waiters_.size();
}

}  // namespace mooncake::v2::real_client
