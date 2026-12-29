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

#include "mooncake_v2/real_client/memory_segment_host.h"

#include <algorithm>
#include <future>
#include <thread>

#include <async_simple/coro/Mutex.h>
#include <glog/logging.h>

namespace mooncake::v2::real_client {

using async_simple::coro::Lazy;
using legacy_master::Uuid;
namespace me = memory_engine;

namespace {

Uuid ToUuid(const me::SegmentId& id) { return {id.high, id.low}; }

// The master could not take it now; it may later.
bool Retryable(ErrorCode code) {
    return code == ErrorCode::RPC_FAIL || code == ErrorCode::RPC_TIMEOUT ||
           code == ErrorCode::UNAVAILABLE_IN_CURRENT_STATUS;
}

}  // namespace

MemorySegmentHost::MemorySegmentHost(Options options, MasterSession* session,
                                     ReservedKeys* keys,
                                     coro_io::ExecutorWrapper<>* control)
    : options_(std::move(options)),
      session_(session),
      keys_(keys),
      control_(control),
      sleeper_(control) {}

MemorySegmentHost::~MemorySegmentHost() { Stop(); }

void MemorySegmentHost::Spawn(Lazy<void> task) {
    in_flight_.Enter();
    std::move(task).via(control_).start([this](auto&&) { in_flight_.Leave(); });
}

void MemorySegmentHost::Start() {
    Spawn(Load());
    Spawn(RetireAfterTimeout());
}

void MemorySegmentHost::Stop() {
    if (stop_called_.exchange(true)) return;
    // Wait for this to have run: it touches the object.
    std::promise<void> flagged;
    control_->schedule([this, &flagged] {
        stopping_ = true;
        sleeper_.Stop();
        flagged.set_value();
    });
    flagged.get_future().wait();
    in_flight_.WaitIdle();
}

std::optional<me::HostedSegment> MemorySegmentHost::segment() const {
    std::lock_guard lock(mutex_);
    return segment_;
}

std::shared_ptr<const LocalSegment> MemorySegmentHost::local() const {
    std::lock_guard lock(mutex_);
    return local_;
}

std::weak_ptr<const LocalSegment> MemorySegmentHost::Retract() {
    std::lock_guard lock(mutex_);
    std::weak_ptr<const LocalSegment> weak = local_;
    local_.reset();
    return weak;
}

namespace {

// Until no copy uses the view any more: a few microseconds per copy in
// flight.
void Drain(const std::weak_ptr<const LocalSegment>& weak) {
    while (!weak.expired()) {
        std::this_thread::sleep_for(std::chrono::microseconds(100));
    }
}

}  // namespace

MemorySegmentHost::Stats MemorySegmentHost::GetStats() const {
    std::lock_guard lock(mutex_);
    return stats_;
}

Lazy<void> MemorySegmentHost::Load() {
    auto lock = co_await ops_mutex_.coScopedLock();
    if (keys_ != nullptr) {
        auto ids = co_await keys_->LoadMemorySegments();
        if (ids) {
            retired_ = std::move(*ids);
        } else {
            LOG(ERROR) << "real client: cannot read the memory segments "
                          "mounted before: "
                       << toString(ids.error());
        }
    }
    if (!retired_.empty()) {
        LOG(INFO) << "real client: " << retired_.size()
                  << " memory segment(s) mounted before this start; kept if "
                     "the memory engine registers them again";
    }
}

Lazy<void> MemorySegmentHost::Save(std::vector<Uuid> ids) {
    if (keys_ == nullptr) co_return;
    const ErrorCode saved = co_await keys_->SaveMemorySegments(std::move(ids));
    if (saved != ErrorCode::OK) {
        LOG(ERROR) << "real client: cannot record the mounted memory "
                      "segments: "
                   << toString(saved);
    }
}

Lazy<void> MemorySegmentHost::UnmountRetired(std::optional<Uuid> keep) {
    std::vector<Uuid> left;
    for (const Uuid& id : retired_) {
        if (keep && id == *keep) continue;
        auto unmounted = co_await session_->Unmount(id);
        if (unmounted) {
            LOG(INFO) << "real client: unmounted memory segment "
                      << legacy_master::ToString(id)
                      << ": its memory engine is gone";
            std::lock_guard lock(mutex_);
            ++stats_.retired;
        } else {
            // Tried again on the next change, or at the next start.
            LOG(WARNING) << "real client: cannot unmount memory segment "
                         << legacy_master::ToString(id)
                         << " yet: " << toString(unmounted.error());
            left.push_back(id);
        }
    }
    retired_ = std::move(left);
}

Lazy<void> MemorySegmentHost::RetireAfterTimeout() {
    if (!co_await sleeper_.Sleep(options_.retire_after)) co_return;
    auto lock = co_await ops_mutex_.coScopedLock();
    {
        std::lock_guard lock(mutex_);
        // A registration since Start settled them.
        if (generation_ > 0) co_return;
    }
    if (retired_.empty()) co_return;
    LOG(INFO) << "real client: the memory engine did not register within "
              << options_.retire_after.count()
              << " ms; unmounting the segments mounted before";
    co_await UnmountRetired(std::nullopt);
    co_await Save(retired_);
}

void MemorySegmentHost::OnRegister(const me::HostedSegment& segment,
                                   std::function<void(ErrorCode)> done) {
    uint64_t generation;
    {
        std::lock_guard lock(mutex_);
        generation = ++generation_;
    }
    Spawn(Register(segment, generation, std::move(done)));
}

Lazy<void> MemorySegmentHost::Register(me::HostedSegment hosted,
                                       uint64_t generation,
                                       std::function<void(ErrorCode)> done) {
    // After Load (spawned first), and never beside another change.
    auto lock = co_await ops_mutex_.coScopedLock();
    const me::SegmentInfo& info = hosted.info;
    legacy_master::Segment segment{
        .id = ToUuid(info.segment_id),
        .name = options_.local_hostname,
        .base = static_cast<uintptr_t>(info.base),
        .size = static_cast<size_t>(info.size),
        .te_endpoint = info.te_endpoint,
        .protocol = info.protocol,
        .host_id = legacy_master::HostIdOf(options_.local_hostname),
    };
    // Recorded before the mount, with the ones still to unmount: a crash
    // anywhere from here leaves the next start knowing every segment the
    // master may have under this client id.
    {
        std::vector<Uuid> ids = retired_;
        if (std::find(ids.begin(), ids.end(), segment.id) == ids.end()) {
            ids.push_back(segment.id);
        }
        co_await Save(ids);
    }
    // Any other one: its engine is gone (the engine restarted as well).
    co_await UnmountRetired(segment.id);
    co_await Save([&] {
        std::vector<Uuid> ids = retired_;
        ids.push_back(segment.id);
        return ids;
    }());

    auto backoff = options_.retry_min;
    while (true) {
        {
            std::lock_guard lock(mutex_);
            if (stopping_ || generation != generation_) break;
        }
        auto mounted = co_await session_->Mount(segment);
        if (mounted) {
            LOG(INFO) << "real client: memory segment "
                      << legacy_master::ToString(segment.id) << " mounted, "
                      << segment.size << " bytes, TE " << segment.te_endpoint;
            {
                std::lock_guard lock(mutex_);
                local_ = std::make_shared<const LocalSegment>(
                    LocalSegment{.te_endpoint = hosted.info.te_endpoint,
                                 .base = hosted.info.base,
                                 .size = hosted.info.size,
                                 .local_base = hosted.local_base});
                segment_ = std::move(hosted);
                ++stats_.registered;
            }
            done(ErrorCode::OK);
            co_return;
        }
        if (!Retryable(mounted.error())) {
            LOG(ERROR) << "real client: the master refused memory segment "
                       << legacy_master::ToString(segment.id) << ": "
                       << toString(mounted.error());
            done(mounted.error());
            co_return;
        }
        {
            std::lock_guard lock(mutex_);
            ++stats_.mount_retries;
        }
        LOG(WARNING) << "real client: mounting memory segment "
                     << legacy_master::ToString(segment.id) << " failed ("
                     << toString(mounted.error()) << "), retrying in "
                     << backoff.count() << " ms";
        if (!co_await sleeper_.Sleep(backoff)) break;
        backoff = std::min(backoff * 2, options_.retry_max);
    }
    done(ErrorCode::UNAVAILABLE_IN_CURRENT_STATUS);
}

void MemorySegmentHost::OnUnregister(std::chrono::milliseconds grace,
                                     std::function<void(ErrorCode)> done) {
    // Copies within this host stop now (reads fall back to TE, which works
    // until the engine unregisters its memory); the ones in flight finish
    // before `done`, after which the engine frees the memory.
    Spawn(Unregister(grace, Retract(), std::move(done)));
}

Lazy<void> MemorySegmentHost::Unregister(std::chrono::milliseconds grace,
                                         std::weak_ptr<const LocalSegment> view,
                                         std::function<void(ErrorCode)> done) {
    auto ops_lock = co_await ops_mutex_.coScopedLock();
    std::optional<me::HostedSegment> hosted;
    {
        std::lock_guard lock(mutex_);
        hosted = std::move(segment_);
        segment_.reset();
    }
    if (!hosted) {
        done(ErrorCode::OK);
        co_return;
    }
    const Uuid id = ToUuid(hosted->info.segment_id);
    const auto deadline =
        std::chrono::steady_clock::now() + grace + options_.unregister_margin;
    auto unmounted = co_await session_->GracefulUnmount(id, grace, deadline);
    if (unmounted) {
        LOG(INFO) << "real client: memory segment "
                  << legacy_master::ToString(id) << " unmounted, grace "
                  << grace.count() << " ms";
    } else {
        // The engine frees the memory anyway: unmount it later.
        LOG(WARNING) << "real client: unmounting memory segment "
                     << legacy_master::ToString(id)
                     << " failed: " << toString(unmounted.error());
        retired_.push_back(id);
    }
    co_await Save(retired_);
    while (!view.expired()) {
        if (!co_await sleeper_.Sleep(std::chrono::milliseconds(1))) break;
    }
    done(unmounted ? ErrorCode::OK : unmounted.error());
}

void MemorySegmentHost::OnLost() {
    // The mapping goes when this returns: no copy may use it after.
    Drain(Retract());
    uint64_t generation;
    {
        std::lock_guard lock(mutex_);
        generation = ++generation_;
        ++stats_.lost;
    }
    Spawn(Lose(generation));
}

Lazy<void> MemorySegmentHost::Lose(uint64_t generation) {
    auto ops_lock = co_await ops_mutex_.coScopedLock();
    std::optional<me::HostedSegment> hosted;
    {
        std::lock_guard lock(mutex_);
        hosted = std::move(segment_);
        segment_.reset();
    }
    if (!hosted) co_return;
    const Uuid id = ToUuid(hosted->info.segment_id);
    LOG(WARNING) << "real client: memory engine lost; unmounting segment "
                 << legacy_master::ToString(id) << " now";
    retired_.push_back(id);
    auto backoff = options_.retry_min;
    while (true) {
        co_await UnmountRetired(std::nullopt);
        if (retired_.empty()) break;
        {
            std::lock_guard lock(mutex_);
            // A new registration retires what is left.
            if (generation != generation_) co_return;
        }
        if (!co_await sleeper_.Sleep(backoff)) break;
        backoff = std::min(backoff * 2, options_.retry_max);
    }
    co_await Save(retired_);
}

}  // namespace mooncake::v2::real_client
