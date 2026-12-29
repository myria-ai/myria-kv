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

// A thread with an io_uring of its own: it runs the tasks posted to it and
// the completions of the ops they queue, one at a time, and never waits on
// either. The bucket engine's reclaim thread is one: its reads (meta regions
// for eviction notices and scans) are in flight together, not one pread
// after another. See local-engine.md, section 3.3.
#pragma once

#include <cerrno>
#include <deque>
#include <functional>
#include <memory>
#include <utility>

#include "local_engine/engine_inbox.h"
#include "local_engine/ring.h"

namespace mooncake::v2::local_engine::detail {

class AsyncLoop {
   public:
    using Task = std::function<void()>;

    AsyncLoop() : inbox_(std::make_shared<Inbox>()) {}
    ~AsyncLoop() {
        Stop();
        ring_.Exit();
    }
    AsyncLoop(const AsyncLoop&) = delete;
    AsyncLoop& operator=(const AsyncLoop&) = delete;

    // `max_io_workers` caps the kernel threads that run the ops it cannot
    // issue without blocking (openat, close). Returns 0 or -errno.
    int Start(unsigned ring_entries, unsigned max_io_workers) {
        if (inbox_->fd() < 0) {
            return -EMFILE;
        }
        if (const int ret =
                ring_.Init(ring_entries, inbox_->fd(), max_io_workers);
            ret < 0) {
            return ret;
        }
        inbox_->Open();
        thread_.Start(inbox_->fd(), [this] { return PollOnce(); });
        return 0;
    }

    // From any thread; false once stopped, the task dropped.
    bool Post(Task task) {
        Event event = TaskDone{.run = std::move(task)};
        return inbox_->Push(event);
    }
    // Posts from callers that may outlive the loop: dropped once it is gone.
    std::function<void(Task)> WeakPoster() const {
        return [weak = std::weak_ptr<Inbox>(inbox_)](Task task) {
            if (auto inbox = weak.lock()) {
                Event event = TaskDone{.run = std::move(task)};
                inbox->Push(event);
            }
        };
    }

    // Only on the loop's thread, or once it is stopped.
    Ring& ring() { return ring_; }

    // Stops the thread and returns the tasks it did not run. Ops in flight
    // stay in flight: Drain finishes them, their callbacks on the caller.
    std::deque<Task> Stop() {
        thread_.Stop([this] { inbox_->Signal(); });
        std::deque<Task> tasks;
        for (auto& event : inbox_->Close()) {
            if (auto* task = std::get_if<TaskDone>(&event)) {
                tasks.push_back(std::move(task->run));
            }
        }
        return tasks;
    }
    void Drain() {
        if (ring_.initialized()) ring_.Drain();
    }
    // Once drained.
    void Exit() { ring_.Exit(); }

   private:
    size_t PollOnce() {
        inbox_->ClearSignal();
        size_t handled = ring_.Reap(256);
        bool more = false;
        for (auto& event : inbox_->Take(256, &more)) {
            if (auto* task = std::get_if<TaskDone>(&event)) {
                task->run();
            }
            ++handled;
        }
        ring_.Submit();
        if (more || !inbox_->Empty() || ring_.Ready()) {
            inbox_->Signal();
        }
        return handled;
    }

    std::shared_ptr<Inbox> inbox_;
    IoThread thread_;
    Ring ring_;
};

}  // namespace mooncake::v2::local_engine::detail
