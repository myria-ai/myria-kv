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

// A buffer that reads are staged in: blocks of it handed out first fit, a
// 4 KiB unit, so that every block is aligned for direct I/O. The real client
// has two: other hosts' reads of this disk (RemoteReadService: read, then
// written to the reader over TE) and this host's reads of it (DataPath: read,
// then copied into the caller's buffer). Each is a fixed buffer of the local
// engine, which reads the blocks around a value straight into it
// (local-engine.md 3.0). Erasure coding has two more, TE memory that other
// hosts write into (the decode staging, the receive chunks), whose parts a
// host may still write into after the read gave up on it are quarantined.
#pragma once

#include <async_simple/coro/Lazy.h>

#include <cstddef>
#include <deque>
#include <map>
#include <mutex>
#include <vector>

#include "mooncake_v2/real_client/runtime.h"

namespace mooncake::v2::real_client {

// A caller asking for more than is free waits, in arrival order. Thread
// safe.
class StagingPool {
   public:
    static constexpr size_t kUnit = 4096;
    struct Block {
        char* ptr = nullptr;
        size_t size = 0;
    };

    // Mapped and populated here; Register makes it TE memory.
    // `reserved_for_p0`: headroom kept free for blocking P0 Acquire() calls so
    // non-blocking TryAcquireLowPriority() calls never starve foreground reads.
    explicit StagingPool(size_t bytes, size_t reserved_for_p0 = 0);
    ~StagingPool();
    bool ok() const { return base_ != nullptr; }
    char* base() const { return base_; }
    size_t size() const { return size_; }
    size_t reserved_bytes() const { return reserved_for_p0_; }

    // `size` bytes, once free; an empty block if it is more than the whole
    // buffer, or than its largest run between the parts quarantined (at
    // once, or when a quarantine makes it so while it waits): that would
    // never be free. Resumes on the awaiting coroutine's executor.
    async_simple::coro::Lazy<Block> Acquire(size_t size);
    // Non-blocking acquisition that leaves at least `reserve_bytes` free and
    // never jumps ahead of waiting Acquire() callers. Returns an empty block
    // immediately when insufficient headroom is available.
    Block TryAcquire(size_t size, size_t reserve_bytes);
    // Non-blocking acquisition for low-priority background work (e.g., promote
    // or prefetch) using the pool's configured `reserved_for_p0` headroom.
    Block TryAcquireLowPriority(size_t size) {
        return TryAcquire(size, reserved_for_p0_);
    }
    void Free(Block block);
    // `block` freed but for `kept`, parts of it in Acquire's units, which
    // the caller frees or quarantines.
    void FreeExcept(Block block, std::vector<Block> kept);

    // Quarantine (erasure-coding.md 5): a block taken, or a part of one,
    // that another host may still write into, a read of it having given up
    // without its end told; not given out again before Release, which
    // frees it. Meanwhile its bytes are neither free nor taken.
    void Quarantine(Block block);
    void Release(Block block);
    size_t quarantined_bytes() const;
    // The largest block Acquire can give: the whole buffer but for the
    // parts quarantined.
    size_t largest() const;

    size_t free_bytes() const;
    // Reads waiting for room.
    size_t waiters() const;

   private:
    struct Waiter {
        size_t size;
        Block* out;
        OneShot* ready;
    };
    // Under mutex_. `ready`: the waiters to wake once it is let go.
    bool TakeLocked(size_t size, Block* out);
    void FreeLocked(Block block, std::vector<OneShot*>& ready);
    // The waiters served, in arrival order, while they can be.
    void ServeLocked(std::vector<OneShot*>& ready);
    // largest_ from the parts quarantined.
    void MeasureLocked();

    char* base_ = nullptr;
    size_t size_ = 0;
    size_t reserved_for_p0_ = 0;
    mutable std::mutex mutex_;
    std::map<size_t, size_t> free_;  // offset → length
    size_t free_bytes_ = 0;
    std::deque<Waiter> waiters_;
    std::map<size_t, size_t> quarantined_;  // offset → length
    size_t quarantined_bytes_ = 0;
    size_t largest_ = 0;
};

}  // namespace mooncake::v2::real_client
