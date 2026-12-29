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

#include "real_client/remote_read.h"

#include <algorithm>
#include <future>

#include <async_simple/Executor.h>
#include <async_simple/coro/Collect.h>
#include <glog/logging.h>

#include "mooncake_v2/local_engine/local_engine_coro.h"

namespace mooncake::v2::real_client {

namespace le = local_engine;
namespace lm = legacy_master;
using async_simple::coro::Lazy;

namespace {

size_t RoundUp(size_t n, size_t unit) { return (n + unit - 1) / unit * unit; }

le::Priority SanitizePriority(uint8_t raw) {
    return raw < le::kPriorities ? static_cast<le::Priority>(raw)
                                 : le::Priority::kP2;
}

// One read of the local engine's of ranges of one bucket, resumed on
// `executor`.
Lazy<ErrorCode> ReadRanges(le::LocalEngine* engine, uint64_t bucket_id,
                           uint32_t seal_tag,
                           std::vector<le::BucketRange> ranges,
                           le::Priority priority,
                           async_simple::Executor* executor) {
    const ErrorCode read = co_await le::ReadBucketRange(
        *engine, bucket_id, seal_tag, std::move(ranges), priority);
    if (executor) co_await ResumeOn(executor);
    co_return read;
}

}  // namespace

// ------------------------------------------------------ RemoteReadService

RemoteReadService::RemoteReadService(le::LocalEngine* engine,
                                     StagingPool* staging, DataPath* data,
                                     std::string te_endpoint,
                                     coro_io::ExecutorWrapper<>* control,
                                     ClientMetrics* metrics,
                                     const PushClock* clock)
    : engine_(engine),
      staging_(staging),
      data_(data),
      te_endpoint_(std::move(te_endpoint)),
      control_(control),
      metrics_(metrics),
      clock_(clock ? clock : &system_clock_),
      sleeper_(control) {}

RemoteReadService::~RemoteReadService() { Stop(); }

void RemoteReadService::Start() {
    if (started_) return;
    started_ = true;
    expiring_.Enter();
    ExpirePulls().via(control_).start([this](auto&&) { expiring_.Leave(); });
}

void RemoteReadService::Stop() {
    if (!started_) return;
    started_ = false;
    std::promise<void> woken;
    control_->schedule([&] {
        sleeper_.Stop();
        woken.set_value();
    });
    woken.get_future().wait();
    expiring_.WaitIdle();
    std::lock_guard lock(pulls_mutex_);
    for (auto& [id, pulled] : pulls_) staging_->Free(pulled.block);
    pulls_.clear();
}

Lazy<void> RemoteReadService::ExpirePulls() {
    while (co_await sleeper_.Sleep(std::chrono::milliseconds(500))) {
        const auto now = std::chrono::steady_clock::now();
        std::lock_guard lock(pulls_mutex_);
        for (auto it = pulls_.begin(); it != pulls_.end();) {
            if (it->second.expires > now) {
                ++it;
                continue;
            }
            staging_->Free(it->second.block);
            ++counters_.pulls_expired;
            it = pulls_.erase(it);
        }
    }
}

Lazy<RemoteReadService::Read> RemoteReadService::ReadKeys(
    std::vector<std::string> keys, std::vector<int64_t> sizes,
    le::Priority priority) {
    Read read;
    // Each value in a slot long enough for the engine to read the blocks
    // around it straight in (LocalEngine::ReadCapacity).
    std::vector<size_t> slot(keys.size());
    size_t total = 0;
    for (size_t i = 0; i < keys.size(); ++i) {
        if (sizes[i] < 0) {
            read.result = ErrorCode::INVALID_PARAMS;
            co_return read;
        }
        slot[i] =
            RoundUp(engine_->ReadCapacity(static_cast<uint64_t>(sizes[i])),
                    StagingPool::kUnit);
        total += slot[i];
    }
    auto* executor = co_await async_simple::CurrentExecutor{};
    if (priority == le::Priority::kP0) {
        read.block = co_await staging_->Acquire(total);
        if (!read.block.ptr) {
            LOG(WARNING) << "real client: a remote read of " << keys.size()
                         << " values, " << total
                         << " bytes, is larger than the staging buffer";
            read.result = ErrorCode::INVALID_PARAMS;
            co_return read;
        }
    } else {
        read.block = staging_->TryAcquireLowPriority(total);
        if (!read.block.ptr) {
            ++counters_.low_priority_staging_rejects;
            read.result = ErrorCode::UNAVAILABLE_IN_CURRENT_STATUS;
            co_return read;
        }
    }
    std::vector<le::GetItem> items(keys.size());
    size_t at = 0;
    for (size_t i = 0; i < keys.size(); ++i) {
        items[i] = {.key = std::move(keys[i]),
                    .dest = le::Slice{read.block.ptr + at, slot[i]}};
        at += slot[i];
    }
    const auto read_start = std::chrono::steady_clock::now();
    auto got = co_await le::GetItems(*engine_, std::move(items), priority);
    const auto read_took = Since(read_start);
    if (executor) co_await ResumeOn(executor);
    if (metrics_ && priority == le::Priority::kP0) {
        // This disk's batch, as 1.x's BatchLoad: the values read.
        uint64_t values = 0, bytes = 0;
        for (const auto& g : got) {
            if (g.result != ErrorCode::OK) continue;
            ++values;
            bytes += g.value.size;
        }
        metrics_->ssd_read_ops += values;
        metrics_->ssd_read_bytes += bytes;
        metrics_->ssd_read_us.Observe(read_took.count());
    }
    for (size_t i = 0; i < got.size(); ++i) {
        if (got[i].result != ErrorCode::OK) {
            read.result = got[i].result;
            break;
        }
        if (got[i].value.size != static_cast<uint64_t>(sizes[i])) {
            LOG(WARNING) << "real client: a remote read asked for " << sizes[i]
                         << " bytes of a value of " << got[i].value.size;
            read.result = ErrorCode::INVALID_PARAMS;
            break;
        }
        read.values.push_back(got[i].value);
    }
    if (read.result != ErrorCode::OK) {
        staging_->Free(read.block);
        read.block = {};
        read.values.clear();
    }
    co_return read;
}

Lazy<ErrorCode> RemoteReadService::PushGroup(
    std::vector<std::string> keys, std::vector<int64_t> sizes,
    const std::string& endpoint,
    std::vector<std::vector<lm::OffloadDestinationSlice>> destinations,
    std::chrono::steady_clock::time_point deadline, Deadline of,
    le::Priority priority) {
    // Past the deadline the reader may use its buffers again: not read,
    // not written.
    auto late = [&] {
        if (std::chrono::steady_clock::now() < deadline) return false;
        ++counters_.push_deadline_misses;
        if (of != Deadline::kOwnerOnly) ++counters_.owner_deadline_misses;
        LOG(WARNING) << "real client: a pushed read of " << sizes.size()
                     << " values to " << endpoint << " missed its "
                     << (of == Deadline::kV4Readers
                             ? "reader's deadline"
                             : std::to_string(lm::kPushWriteDeadline.count()) +
                                   " ms deadline")
                     << "; not written";
        return true;
    };
    if (late()) co_return ErrorCode::LEASE_EXPIRED;
    Read read = co_await ReadKeys(std::move(keys), sizes, priority);
    if (read.result != ErrorCode::OK) co_return read.result;
    if (late()) {
        staging_->Free(read.block);
        co_return ErrorCode::LEASE_EXPIRED;
    }
    std::vector<DataPath::Move> moves;
    uint64_t bytes = 0;
    for (size_t i = 0; i < read.values.size(); ++i) {
        char* from = static_cast<char*>(read.values[i].ptr);
        uint64_t left = read.values[i].size;
        for (const auto& d : destinations[i]) {
            if (left == 0) break;
            const uint64_t n = std::min<uint64_t>(d.size, left);
            moves.push_back({.local = from, .remote = d.pointer, .length = n});
            from += n;
            left -= n;
        }
        bytes += read.values[i].size;
    }
    const ErrorCode moved = co_await data_->RemoteTransfer(
        /*write=*/true, endpoint, std::move(moves), /*no_retry=*/true);
    staging_->Free(read.block);
    if (moved == ErrorCode::OK) counters_.pushed_bytes += bytes;
    co_return moved;
}

lm::BatchGetIntoOffloadObjectV2Response RemoteReadService::Finish(
    const Uuid& id, ErrorCode error) {
    const auto status = error == ErrorCode::OK
                            ? lm::RemoteRestoreStatus::SUCCEEDED
                            : lm::RemoteRestoreStatus::FAILED;
    if (error != ErrorCode::OK) ++counters_.push_failures;
    std::lock_guard lock(records_mutex_);
    auto& r = records_[id];
    r.status = status;
    r.error_code = static_cast<int32_t>(error);
    r.updated = std::chrono::steady_clock::now();
    return {.error_code = r.error_code, .operation_id = id, .status = status};
}

Lazy<lm::BatchGetIntoOffloadObjectV2Response> RemoteReadService::Push(
    std::vector<std::string> keys, std::vector<int64_t> sizes,
    std::string destination_endpoint,
    std::vector<std::vector<lm::OffloadDestinationSlice>> destinations,
    Uuid operation_id, lm::OffloadDestinationVersion destination_version) {
    co_return co_await PushUntil(
        std::move(keys), std::move(sizes), std::move(destination_endpoint),
        std::move(destinations), operation_id, destination_version,
        std::chrono::steady_clock::now() + lm::kPushWriteDeadline,
        Deadline::kOwnerOnly, ErrorCode::OK, le::Priority::kP0);
}

Lazy<lm::BatchGetIntoOffloadObjectV4Response>
RemoteReadService::PushByOwnerDeadline(
    lm::BatchGetIntoOffloadObjectV4Request r) {
    const OwnerClock::Now now = clock_.Read();
    bool readers = false;
    const auto deadline =
        OwnerClock::Deadline(now, r.deadline_owner_us, &readers);
    if (now.refusing) ++counters_.clock_step_refusals;
    auto pushed = co_await PushUntil(
        std::move(r.keys), std::move(r.sizes),
        std::move(r.destination_endpoint), std::move(r.destinations),
        r.operation_id, r.destination_version, deadline,
        readers ? Deadline::kV4Readers : Deadline::kV4Owner,
        now.refusing ? ErrorCode::CLOCK_STEPPED : ErrorCode::OK,
        le::Priority::kP0);
    co_return lm::BatchGetIntoOffloadObjectV4Response{
        .error_code = pushed.error_code,
        .operation_id = pushed.operation_id,
        .status = pushed.status};
}

Lazy<lm::BatchGetIntoOffloadObjectV4Response>
RemoteReadService::PushWithPriority(lm::BatchGetIntoOffloadObjectV5Request r) {
    const OwnerClock::Now now = clock_.Read();
    bool readers = false;
    const auto deadline =
        OwnerClock::Deadline(now, r.deadline_owner_us, &readers);
    if (now.refusing) ++counters_.clock_step_refusals;
    auto pushed = co_await PushUntil(
        std::move(r.keys), std::move(r.sizes),
        std::move(r.destination_endpoint), std::move(r.destinations),
        r.operation_id, r.destination_version, deadline,
        readers ? Deadline::kV4Readers : Deadline::kV4Owner,
        now.refusing ? ErrorCode::CLOCK_STEPPED : ErrorCode::OK,
        SanitizePriority(r.priority));
    co_return lm::BatchGetIntoOffloadObjectV4Response{
        .error_code = pushed.error_code,
        .operation_id = pushed.operation_id,
        .status = pushed.status};
}

tl::expected<lm::PeerClockResponse, ErrorCode> RemoteReadService::PeerClock() {
    const OwnerClock::Now now = clock_.Read();
    return lm::PeerClockResponse{.wall_us = now.wall_us,
                                 .refusing = now.refusing};
}

Lazy<lm::BatchGetIntoOffloadObjectV2Response> RemoteReadService::PushUntil(
    std::vector<std::string> keys, std::vector<int64_t> sizes,
    std::string destination_endpoint,
    std::vector<std::vector<lm::OffloadDestinationSlice>> destinations,
    Uuid operation_id, lm::OffloadDestinationVersion destination_version,
    std::chrono::steady_clock::time_point deadline, Deadline of,
    ErrorCode refuse, le::Priority priority) {
    ++counters_.pushes;
    {
        std::lock_guard lock(records_mutex_);
        const auto now = std::chrono::steady_clock::now();
        if (now - last_cleanup_ >= std::chrono::minutes(1)) {
            for (auto it = records_.begin(); it != records_.end();) {
                if (it->second.status != lm::RemoteRestoreStatus::RUNNING &&
                    now - it->second.updated >= kRecordTtl) {
                    it = records_.erase(it);
                } else {
                    ++it;
                }
            }
            last_cleanup_ = now;
        }
        // A retry, or a call after its fence: answered as it stands, and
        // never started twice.
        if (auto it = records_.find(operation_id); it != records_.end()) {
            co_return lm::BatchGetIntoOffloadObjectV2Response{
                .error_code = it->second.error_code,
                .operation_id = operation_id,
                .status = it->second.status};
        }
        records_.emplace(operation_id, Record{.updated = now});
    }
    if (refuse != ErrorCode::OK) co_return Finish(operation_id, refuse);
    const size_t n = keys.size();
    if (sizes.size() != n || destinations.size() != n) {
        co_return Finish(operation_id, ErrorCode::INVALID_PARAMS);
    }
    for (size_t i = 0; i < n; ++i) {
        uint64_t room = 0;
        for (const auto& d : destinations[i]) room += d.size;
        if (sizes[i] < 0 || room < static_cast<uint64_t>(sizes[i])) {
            co_return Finish(operation_id, ErrorCode::INVALID_PARAMS);
        }
    }
    // Not written with what TE knew of the reader's memory before it
    // registered more: the reader pulls instead.
    if (!co_await KnowDestination(destination_endpoint, destination_version)) {
        co_return Finish(operation_id, ErrorCode::TRANSFER_FAIL);
    }
    // Groups, all at once: one group's disk reads overlap another's writes.
    std::vector<Lazy<ErrorCode>> groups;
    size_t begin = 0;
    while (begin < n) {
        size_t end = begin;
        uint64_t bytes = 0;
        while (end < n && end - begin < kGroupKeys &&
               (end == begin ||
                bytes + static_cast<uint64_t>(sizes[end]) <= kGroupBytes)) {
            bytes += static_cast<uint64_t>(sizes[end++]);
        }
        groups.push_back(PushGroup(
            {std::make_move_iterator(keys.begin() + begin),
             std::make_move_iterator(keys.begin() + end)},
            {sizes.begin() + begin, sizes.begin() + end}, destination_endpoint,
            {std::make_move_iterator(destinations.begin() + begin),
             std::make_move_iterator(destinations.begin() + end)},
            deadline, of, priority));
        begin = end;
    }
    auto done = co_await async_simple::coro::collectAll(std::move(groups));
    ErrorCode error = ErrorCode::OK;
    for (auto& d : done) {
        const ErrorCode e = d.value();
        if (e != ErrorCode::OK && error == ErrorCode::OK) error = e;
    }
    // Every write ended, failed ones too: the reader may use its buffer.
    co_return Finish(operation_id, error);
}

Lazy<bool> RemoteReadService::KnowDestination(
    const std::string& endpoint, const lm::OffloadDestinationVersion& version) {
    if (version.incarnation == Uuid{0, 0}) co_return true;  // v2: not said
    auto known = [&](const lm::OffloadDestinationVersion& at) {
        return at.incarnation == version.incarnation &&
               at.registered >= version.registered;
    };
    {
        std::lock_guard lock(destinations_mutex_);
        auto it = destinations_.find(endpoint);
        if (it != destinations_.end() && known(it->second)) co_return true;
    }
    // Fetched after the push arrived, so after the reader registered what
    // it says: what TE has then holds every destination's key.
    if (!co_await data_->RefreshSegment(endpoint)) {
        ++counters_.destination_refresh_failures;
        co_return false;
    }
    ++counters_.destination_refreshes;
    std::lock_guard lock(destinations_mutex_);
    auto& at = destinations_[endpoint];
    if (!known(at)) at = version;
    co_return true;
}

lm::QueryRemoteRestoreResponse RemoteReadService::Fence(
    const Uuid& operation_id) {
    ++counters_.fences;
    std::lock_guard lock(records_mutex_);
    auto [it, inserted] = records_.try_emplace(
        operation_id,
        Record{.status = lm::RemoteRestoreStatus::FAILED,
               .error_code = static_cast<int32_t>(ErrorCode::RPC_FAIL),
               .updated = std::chrono::steady_clock::now()});
    (void)inserted;  // a tombstone: the push, arriving late, does nothing
    return {.error_code = it->second.error_code, .status = it->second.status};
}

Lazy<tl::expected<lm::BatchGetOffloadObjectResponse, ErrorCode>>
RemoteReadService::Pull(std::vector<std::string> keys,
                        std::vector<int64_t> sizes) {
    co_return co_await PullImpl(std::move(keys), std::move(sizes),
                                le::Priority::kP0);
}

Lazy<tl::expected<lm::BatchGetOffloadObjectResponse, ErrorCode>>
RemoteReadService::PullWithPriority(lm::BatchGetOffloadObjectV2Request r) {
    co_return co_await PullImpl(std::move(r.keys), std::move(r.sizes),
                                SanitizePriority(r.priority));
}

Lazy<tl::expected<lm::BatchGetOffloadObjectResponse, ErrorCode>>
RemoteReadService::PullImpl(std::vector<std::string> keys,
                            std::vector<int64_t> sizes, le::Priority priority) {
    ++counters_.pulls;
    if (sizes.size() != keys.size()) {
        ++counters_.pull_failures;
        co_return tl::make_unexpected(ErrorCode::INVALID_PARAMS);
    }
    Read read = co_await ReadKeys(std::move(keys), std::move(sizes), priority);
    if (read.result != ErrorCode::OK) {
        ++counters_.pull_failures;
        co_return tl::make_unexpected(read.result);
    }
    lm::BatchGetOffloadObjectResponse response;
    for (const auto& v : read.values) {
        response.pointers.push_back(reinterpret_cast<uint64_t>(v.ptr));
        counters_.pulled_bytes += v.size;
    }
    response.transfer_engine_addr = te_endpoint_;
    response.gc_ttl_ms = static_cast<uint64_t>(kPullTtl.count());
    std::lock_guard lock(pulls_mutex_);
    response.batch_id = next_batch_id_++;
    pulls_.emplace(
        response.batch_id,
        Pulled{.block = read.block,
               .expires = std::chrono::steady_clock::now() + kPullTtl});
    co_return response;
}

bool RemoteReadService::Release(uint64_t batch_id) {
    std::lock_guard lock(pulls_mutex_);
    auto it = pulls_.find(batch_id);
    if (it == pulls_.end()) return false;
    staging_->Free(it->second.block);
    pulls_.erase(it);
    return true;
}

// --------------------------------------- bucket ranges (erasure coding)

Lazy<bool> RemoteReadService::KnowRangeReader(const std::string& endpoint,
                                              uint64_t process) {
    {
        std::lock_guard lock(destinations_mutex_);
        auto it = range_readers_.find(endpoint);
        if (it != range_readers_.end() && it->second == process) co_return true;
    }
    // Fetched after the call arrived, so after the caller registered the
    // memory it names: a process of it at an address another had (a
    // restart) is not written with the other's rkey.
    if (!co_await data_->RefreshSegment(endpoint)) {
        ++counters_.range_refresh_failures;
        co_return false;
    }
    ++counters_.range_refreshes;
    std::lock_guard lock(destinations_mutex_);
    range_readers_[endpoint] = process;
    co_return true;
}

Lazy<void> RemoteReadService::RangeGroup(
    const lm::ReadBucketRangesRequest& request, size_t begin, size_t end,
    std::chrono::steady_clock::time_point deadline,
    std::vector<int32_t>& results) {
    auto set = [&](size_t i, ErrorCode e) {
        results[i] = static_cast<int32_t>(e);
    };
    // Past the deadline the caller may use its memory again: not read, not
    // written.
    auto late = [&] {
        if (std::chrono::steady_clock::now() < deadline) return false;
        counters_.range_deadline_misses += end - begin;
        LOG(WARNING) << "real client: a read of " << end - begin
                     << " bucket ranges for " << request.dest_endpoint
                     << " missed its " << lm::kPushWriteDeadline.count()
                     << " ms deadline; not written";
        return true;
    };
    if (late()) {
        for (size_t i = begin; i < end; ++i) set(i, ErrorCode::LEASE_EXPIRED);
        co_return;
    }
    // Each range in a slot of one block, aligned for the engine's direct
    // reads.
    std::vector<size_t> at(end - begin);
    size_t total = 0;
    for (size_t i = begin; i < end; ++i) {
        at[i - begin] = total;
        total += RoundUp(std::max<uint64_t>(request.ranges[i].length, 1),
                         StagingPool::kUnit);
    }
    auto* executor = co_await async_simple::CurrentExecutor{};
    StagingPool::Block block = co_await staging_->Acquire(total);
    if (!block.ptr) {
        LOG(WARNING) << "real client: a read of " << end - begin
                     << " bucket ranges, " << total
                     << " bytes, is larger than the staging buffer";
        for (size_t i = begin; i < end; ++i) set(i, ErrorCode::INVALID_PARAMS);
        co_return;
    }
    // One engine read per bucket (and seal tag), all at once.
    std::map<std::pair<uint64_t, uint32_t>, std::vector<size_t>> by_bucket;
    for (size_t i = begin; i < end; ++i) {
        const auto& r = request.ranges[i];
        if (r.length == 0) {
            set(i, ErrorCode::OK);
            continue;
        }
        by_bucket[{r.bucket_id, r.seal_tag}].push_back(i);
    }
    const auto priority = static_cast<le::Priority>(request.priority);
    std::vector<Lazy<ErrorCode>> reads;
    std::vector<const std::vector<size_t>*> of;
    for (const auto& [bucket, index] : by_bucket) {
        std::vector<le::BucketRange> ranges;
        for (size_t i : index) {
            const auto& r = request.ranges[i];
            ranges.push_back(
                {.offset = r.file_offset,
                 .dest = le::Slice{block.ptr + at[i - begin], r.length}});
        }
        reads.push_back(ReadRanges(engine_, bucket.first, bucket.second,
                                   std::move(ranges), priority, executor));
        of.push_back(&index);
    }
    auto read = co_await async_simple::coro::collectAll(std::move(reads));
    for (size_t k = 0; k < read.size(); ++k) {
        for (size_t i : *of[k]) set(i, read[k].value());
    }
    std::vector<DataPath::Move> moves;
    std::vector<size_t> moved_ranges;
    uint64_t bytes = 0;
    for (size_t i = begin; i < end; ++i) {
        const auto& r = request.ranges[i];
        if (r.length == 0 ||
            results[i] != static_cast<int32_t>(ErrorCode::OK)) {
            continue;
        }
        moves.push_back({.local = block.ptr + at[i - begin],
                         .remote = r.dest_addr,
                         .length = r.length});
        moved_ranges.push_back(i);
        bytes += r.length;
    }
    if (!moves.empty() && late()) {
        for (size_t i : moved_ranges) set(i, ErrorCode::LEASE_EXPIRED);
        moves.clear();
    }
    if (!moves.empty()) {
        const ErrorCode moved = co_await data_->RemoteTransfer(
            /*write=*/true, request.dest_endpoint, std::move(moves),
            /*no_retry=*/true);
        if (moved == ErrorCode::OK) {
            counters_.range_bytes += bytes;
        } else {
            for (size_t i : moved_ranges) set(i, moved);
        }
    }
    staging_->Free(block);
}

Lazy<std::vector<int32_t>> RemoteReadService::ReadBucketRanges(
    lm::ReadBucketRangesRequest request) {
    ++counters_.range_reads;
    const size_t n = request.ranges.size();
    const Uuid id = request.operation_id;
    std::vector<int32_t> results(n, static_cast<int32_t>(ErrorCode::OK));
    auto fill = [&](ErrorCode e) {
        results.assign(n, static_cast<int32_t>(e));
    };
    std::shared_ptr<RangeHook> hook;
    {
        std::lock_guard lock(records_mutex_);
        const auto now = std::chrono::steady_clock::now();
        if (now - last_cleanup_ >= std::chrono::minutes(1)) {
            for (auto it = records_.begin(); it != records_.end();) {
                if (it->second.status != lm::RemoteRestoreStatus::RUNNING &&
                    now - it->second.updated >= kRecordTtl) {
                    it = records_.erase(it);
                } else {
                    ++it;
                }
            }
            last_cleanup_ = now;
        }
        // A retry, or a call after its fence: never started twice. The
        // outcome kept is one for every range: OK, or the first error.
        if (auto it = records_.find(id); it != records_.end()) {
            fill(it->second.status == lm::RemoteRestoreStatus::RUNNING
                     ? ErrorCode::UNAVAILABLE_IN_CURRENT_STATUS
                     : static_cast<ErrorCode>(it->second.error_code));
            co_return results;
        }
        records_.emplace(id, Record{.updated = now});
        hook = range_hook_;
    }
    if (hook) co_await (*hook)(request);
    // From the call taken: past it, nothing is written.
    const auto deadline =
        std::chrono::steady_clock::now() + lm::kPushWriteDeadline;
    if (request.priority >= le::kPriorities) {
        fill(ErrorCode::INVALID_PARAMS);
    } else if (n > 0) {
        if (!co_await KnowRangeReader(request.dest_endpoint, id.first)) {
            fill(ErrorCode::TRANSFER_FAIL);
        } else {
            // Groups of ranges, all at once: one group's disk reads overlap
            // another's writes.
            std::vector<Lazy<void>> groups;
            size_t begin = 0;
            while (begin < n) {
                size_t end = begin;
                uint64_t bytes = 0;
                while (end < n && end - begin < kGroupKeys &&
                       (end == begin ||
                        bytes + request.ranges[end].length <= kGroupBytes)) {
                    bytes += request.ranges[end++].length;
                }
                groups.push_back(
                    RangeGroup(request, begin, end, deadline, results));
                begin = end;
            }
            co_await async_simple::coro::collectAll(std::move(groups));
        }
    }
    // Every write ended: the caller may use its memory.
    ErrorCode first = ErrorCode::OK;
    for (int32_t r : results) {
        if (r != static_cast<int32_t>(ErrorCode::OK)) {
            first = static_cast<ErrorCode>(r);
            break;
        }
    }
    if (first != ErrorCode::OK) ++counters_.range_read_failures;
    {
        std::lock_guard lock(records_mutex_);
        auto& r = records_[id];
        r.status = first == ErrorCode::OK ? lm::RemoteRestoreStatus::SUCCEEDED
                                          : lm::RemoteRestoreStatus::FAILED;
        r.error_code = static_cast<int32_t>(first);
        r.updated = std::chrono::steady_clock::now();
    }
    co_return results;
}

void RemoteReadService::SetRangeHookForTesting(RangeHook hook) {
    std::lock_guard lock(records_mutex_);
    range_hook_ = hook ? std::make_shared<RangeHook>(std::move(hook)) : nullptr;
}

RemoteReadService::Stats RemoteReadService::GetStats() const {
    return Stats{
        .pushes = counters_.pushes.load(),
        .push_failures = counters_.push_failures.load(),
        .pushed_bytes = counters_.pushed_bytes.load(),
        .push_deadline_misses = counters_.push_deadline_misses.load(),
        .owner_deadline_misses = counters_.owner_deadline_misses.load(),
        .clock_step_refusals = counters_.clock_step_refusals.load(),
        .clock_steps = clock_.steps(),
        .pulls = counters_.pulls.load(),
        .pull_failures = counters_.pull_failures.load(),
        .pulled_bytes = counters_.pulled_bytes.load(),
        .pulls_expired = counters_.pulls_expired.load(),
        .fences = counters_.fences.load(),
        .destination_refreshes = counters_.destination_refreshes.load(),
        .destination_refresh_failures =
            counters_.destination_refresh_failures.load(),
        .range_reads = counters_.range_reads.load(),
        .range_read_failures = counters_.range_read_failures.load(),
        .range_bytes = counters_.range_bytes.load(),
        .range_deadline_misses = counters_.range_deadline_misses.load(),
        .range_refreshes = counters_.range_refreshes.load(),
        .range_refresh_failures = counters_.range_refresh_failures.load(),
        .low_priority_staging_rejects =
            counters_.low_priority_staging_rejects.load()};
}

}  // namespace mooncake::v2::real_client
