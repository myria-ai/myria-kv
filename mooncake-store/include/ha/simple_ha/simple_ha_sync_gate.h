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

#pragma once

#include <atomic>
#include <mutex>
#include <shared_mutex>

namespace mooncake::ha::simple_ha {

/**
 * Orders a standby sync controller's writes to the local checkpoint with its
 * halt.
 *
 * Stopping a sync controller must not wait for an RPC to the old leader in
 * flight: a frozen or partitioned leader holds it until its timeout (up to
 * 30s for a checkpoint chunk), and the role controller would not campaign
 * meanwhile. Halt() therefore returns once the writes in progress have
 * finished; every write that starts after it is skipped, so the controller's
 * threads can finish their RPCs in the background without touching the
 * checkpoint.
 *
 * A write enters exclusively (Enter) or, for the checkpoint shard merges that
 * run at once on several workers, shared (EnterShared). Halt() first raises a
 * flag that turns new entries away, then waits for the entered writes, so a
 * stream of shared entries cannot hold it off.
 */
class SimpleHASyncGate {
   public:
    // Owns the gate for one write, or owns nothing once halted.
    [[nodiscard]] std::unique_lock<std::shared_mutex> Enter() {
        std::unique_lock<std::shared_mutex> lock(mutex_);
        if (halted_) {
            lock.unlock();
        }
        return lock;
    }

    // Owns the gate shared with other shared writes, or nothing once halted.
    [[nodiscard]] std::shared_lock<std::shared_mutex> EnterShared() {
        if (halting_.load(std::memory_order_acquire)) {
            return {};
        }
        std::shared_lock<std::shared_mutex> lock(mutex_);
        if (halted_) {
            lock.unlock();
        }
        return lock;
    }

    // Runs `last` under the gate, then skips every later write.
    template <typename Fn>
    void Halt(Fn&& last) {
        halting_.store(true, std::memory_order_release);
        std::unique_lock<std::shared_mutex> lock(mutex_);
        if (!halted_) {
            halted_ = true;
            last();
        }
    }

    // Allows writes again. Only when no writer from before the halt is left.
    void Reset() {
        std::unique_lock<std::shared_mutex> lock(mutex_);
        halted_ = false;
        halting_.store(false, std::memory_order_release);
    }

    [[nodiscard]] bool halted() const {
        return halting_.load(std::memory_order_acquire);
    }

   private:
    std::shared_mutex mutex_;
    // Guarded by mutex_.
    bool halted_{false};
    // Raised by Halt() before it waits for the gate; read without it.
    std::atomic<bool> halting_{false};
};

}  // namespace mooncake::ha::simple_ha
