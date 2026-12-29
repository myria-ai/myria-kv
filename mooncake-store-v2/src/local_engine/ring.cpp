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

#include "local_engine/ring.h"

namespace mooncake::v2::local_engine {

int Ring::Init(unsigned entries, int eventfd, unsigned max_workers,
               unsigned sq_poll_idle_ms) {
    if (initialized_) {
        return 0;
    }
    io_uring_params params{};
    if (sq_poll_idle_ms > 0) {
        params.flags |= IORING_SETUP_SQPOLL;
        params.sq_thread_idle = sq_poll_idle_ms;
    }
    int ret = io_uring_queue_init_params(entries, &ring_, &params);
    if (ret < 0) {
        return ret;
    }
    if (eventfd >= 0) {
        ret = io_uring_register_eventfd(&ring_, eventfd);
        if (ret < 0) {
            io_uring_queue_exit(&ring_);
            return ret;
        }
    }
    if (max_workers > 0) {
        unsigned values[2] = {max_workers, max_workers};
        ret = io_uring_register_iowq_max_workers(&ring_, values);
        if (ret < 0) {
            io_uring_queue_exit(&ring_);
            return ret;
        }
    }
    initialized_ = true;
    return 0;
}

void Ring::Exit() {
    if (!initialized_) {
        return;
    }
    io_uring_queue_exit(&ring_);
    initialized_ = false;
}

void Ring::Queue(Prep prep, Done done) {
    backlog_.push_back(new Op{std::move(prep), std::move(done)});
}

int Ring::RegisterBuffers(const std::vector<iovec>& buffers) {
    if (buffers.empty()) {
        return 0;
    }
    return io_uring_register_buffers(&ring_, buffers.data(),
                                     static_cast<unsigned>(buffers.size()));
}

void Ring::Submit() {
    while (!backlog_.empty()) {
        bool queued = false;
        while (!backlog_.empty()) {
            io_uring_sqe* sqe = io_uring_get_sqe(&ring_);
            if (sqe == nullptr) {
                break;
            }
            Op* op = backlog_.front();
            backlog_.pop_front();
            op->prep(sqe);
            io_uring_sqe_set_data(sqe, op);
            ++in_flight_;
            queued = true;
        }
        // The kernel takes the entries at once, so the ring has room again;
        // it may refuse for a while (-EBUSY when completions are not reaped
        // fast enough), and the rest waits for the next round.
        if (!queued || io_uring_submit(&ring_) <= 0) {
            return;
        }
    }
}

size_t Ring::Reap(size_t max) {
    size_t reaped = 0;
    io_uring_cqe* cqe = nullptr;
    while (reaped < max && io_uring_peek_cqe(&ring_, &cqe) == 0) {
        auto* op = static_cast<Op*>(io_uring_cqe_get_data(cqe));
        const int result = cqe->res;
        io_uring_cqe_seen(&ring_, cqe);
        --in_flight_;
        ++reaped;
        op->done(result);
        delete op;
    }
    return reaped;
}

void Ring::Drain() {
    while (in_flight() > 0) {
        Submit();
        if (in_flight_ == 0) {
            continue;
        }
        io_uring_cqe* cqe = nullptr;
        if (io_uring_wait_cqe(&ring_, &cqe) == 0) {
            Reap(in_flight_);
        }
    }
}

}  // namespace mooncake::v2::local_engine
