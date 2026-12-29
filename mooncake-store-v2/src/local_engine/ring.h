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

// A small io_uring wrapper for an engine's IO thread. Ops are queued with a
// completion callback; Submit moves them into the submission ring and Reap
// runs the callbacks of finished ones. Ops that do not fit in the ring wait
// in a backlog. Only the IO thread touches it (and Open and Close, when it
// is not running).
#pragma once

#include <liburing.h>

#include <cstddef>
#include <deque>
#include <functional>
#include <vector>

namespace mooncake::v2::local_engine {

class Ring {
   public:
    // Called with the op's result: >= 0, or -errno.
    using Done = std::function<void(int result)>;
    using Prep = std::function<void(io_uring_sqe*)>;

    Ring() = default;
    ~Ring() { Exit(); }
    Ring(const Ring&) = delete;
    Ring& operator=(const Ring&) = delete;

    // `eventfd`, if not -1, is signalled whenever a completion is posted.
    // `max_workers`, if not 0, caps the kernel's io-wq threads that run the
    // ops it cannot issue without blocking (openat, fallocate, fsync, and
    // I/O the device or file system cannot take without waiting), for each
    // of its bounded and unbounded pools. Returns 0 or -errno.
    // `sq_poll_idle_ms`, if not 0, has a kernel thread take submissions
    // (SQPOLL), sleeping after that long without any.
    int Init(unsigned entries, int eventfd, unsigned max_workers = 0,
             unsigned sq_poll_idle_ms = 0);
    // Call only once nothing is in flight.
    void Exit();
    // Registers buffers for read_fixed/write_fixed; index k is buffers[k].
    // Call once, before anything is queued. Returns 0 or -errno.
    int RegisterBuffers(const std::vector<iovec>& buffers);
    bool initialized() const { return initialized_; }

    void Queue(Prep prep, Done done);
    // Moves queued ops into the ring and submits them, as many rounds as the
    // ring takes. Never waits.
    void Submit();
    // Runs the callbacks of at most `max` finished ops. Never waits.
    size_t Reap(size_t max);
    // Blocks until every queued and submitted op has finished, running their
    // callbacks, including ops those callbacks queue. For Close.
    void Drain();

    size_t in_flight() const { return in_flight_ + backlog_.size(); }
    // Completions waiting to be reaped.
    bool Ready() { return initialized_ && io_uring_cq_ready(&ring_) > 0; }

   private:
    struct Op {
        Prep prep;
        Done done;
    };

    io_uring ring_{};
    bool initialized_ = false;
    std::deque<Op*> backlog_;
    size_t in_flight_ = 0;
};

}  // namespace mooncake::v2::local_engine
