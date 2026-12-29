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

// Reads of values on this host's disk by other real clients, 1.x or 2.0
// (real-client.md 3.3), with 1.x's protocol: the RPCs of
// mooncake::RealClient (dummy/wire.h) that 1.x's offload RPC server has.
//
// Push (batch_get_into_offload_object_v2): the owner reads the values into
// its staging buffer and writes them over TE into the reader's memory,
// answering once every write ended; one round trip, no copy. A group not
// writing lm::kPushWriteDeadline after the push arrived does not write
// (LEASE_EXPIRED), and writes are not retried by TE: a 2.0 reader may use
// its buffers again lm::kPushReleaseAfter after it sent the push, whatever
// happened here (lm::kOffloadCapabilityPushDeadline). A reader whose call
// failed on the way fences the operation (fence_remote_restore): an
// operation unknown then is failed for good. A 2.0 reader says what its
// destinations are among (v3, lm::kOffloadCapabilityPushRefresh): when it
// registered memory since, its TE segment description is fetched again
// before anything is written into it. A 2.0 reader with v4
// (lm::kOffloadCapabilityPushOwnerDeadline, mooncake-2.0/push-deadline.md)
// also says by when, on this host's wall clock (peer_clock), the writes
// must have started: the earlier of that and the deadline above is kept,
// so that a push taken late (this process frozen with it in its socket)
// writes nothing after the reader gave up on it. For
// lm::kPushClockStepRefusal after this host's wall clock stepped, v4
// pushes are refused (CLOCK_STEPPED): the reader pulls.
// Pull (batch_get_offload_object, for 1.x readers that do not push): the
// values stay in the staging buffer until the reader releases them, or
// kPullTtl passed.
//
// Bucket ranges (batch_read_bucket_ranges, erasure-coding.md 15.7): bytes
// of this host's bucket files, checked against their seal tags, read into
// the staging buffer at the caller's priority and written into its memory
// with a push's deadline, writes and fence. The deadline runs from when the
// call is taken here, which a process frozen with it in its socket does
// late: a caller whose fence did not say the call is over keeps that memory
// out of use until one does (DataPath::QuarantineUntilSettled). The
// caller's TE description is fetched again before the first write for each
// process of it (lm::ReadBucketRangesRequest's operation_id.first).
//
// The staging buffer is registered with TE and given to the local engine as
// a fixed buffer: the engine reads the blocks around each value straight
// into it (local-engine.md 3.0), at Priority::kP0.
#pragma once

#include <async_simple/coro/Lazy.h>

#include <atomic>
#include <chrono>
#include <cstdint>
#include <deque>
#include <functional>
#include <map>
#include <memory>
#include <mutex>
#include <string>
#include <vector>

#include <ylt/coro_io/io_context_pool.hpp>

#include "dummy/wire.h"
#include "mooncake_v2/local_engine/local_engine.h"
#include "mooncake_v2/real_client/data_path.h"
#include "mooncake_v2/real_client/peer_clock.h"
#include "mooncake_v2/real_client/runtime.h"
#include "real_client/staging_pool.h"

namespace mooncake::v2::real_client {

class RemoteReadService : public mooncake::RealClient::PeerBackend {
   public:
    using Uuid = legacy_master::Uuid;
    // Pulled values are kept this long for the reader (1.x
    // client_buffer_gc_ttl_ms).
    static constexpr std::chrono::milliseconds kPullTtl{5000};
    // Push: values are read and written in groups of at most this many
    // keys and bytes, the groups at once: the disk reads of one overlap
    // the writes of the others.
    static constexpr size_t kGroupKeys = 16;
    static constexpr size_t kGroupBytes = size_t{8} << 20;
    // Push records are kept this long once finished, for fences (1.x).
    static constexpr std::chrono::minutes kRecordTtl{10};

    // `te_endpoint`: this process's TE, where pulled values are read from.
    // `metrics`: where its disk reads are recorded (1.x
    // mooncake_ssd_read_*); may be null. `clock`: the wall clock of v4's
    // deadlines and peer_clock; null: the system's.
    RemoteReadService(local_engine::LocalEngine* engine, StagingPool* staging,
                      DataPath* data, std::string te_endpoint,
                      coro_io::ExecutorWrapper<>* control,
                      ClientMetrics* metrics = nullptr,
                      const PushClock* clock = nullptr);
    ~RemoteReadService() override;  // Stop()
    // Starts expiring pulls. Stop frees them all; not on the control
    // executor.
    void Start();
    void Stop();

    async_simple::coro::Lazy<legacy_master::BatchGetIntoOffloadObjectV2Response>
    Push(std::vector<std::string> keys, std::vector<int64_t> sizes,
         std::string destination_endpoint,
         std::vector<std::vector<legacy_master::OffloadDestinationSlice>>
             destinations,
         Uuid operation_id,
         legacy_master::OffloadDestinationVersion destination_version) override;
    bool TakesOwnerDeadlines() const override { return true; }
    bool TakesReadPriority() const override { return true; }
    async_simple::coro::Lazy<legacy_master::BatchGetIntoOffloadObjectV4Response>
    PushByOwnerDeadline(
        legacy_master::BatchGetIntoOffloadObjectV4Request request) override;
    async_simple::coro::Lazy<legacy_master::BatchGetIntoOffloadObjectV4Response>
    PushWithPriority(
        legacy_master::BatchGetIntoOffloadObjectV5Request request) override;
    tl::expected<legacy_master::PeerClockResponse, ErrorCode> PeerClock()
        override;
    legacy_master::QueryRemoteRestoreResponse Fence(
        const Uuid& operation_id) override;
    async_simple::coro::Lazy<
        tl::expected<legacy_master::BatchGetOffloadObjectResponse, ErrorCode>>
    Pull(std::vector<std::string> keys, std::vector<int64_t> sizes) override;
    async_simple::coro::Lazy<
        tl::expected<legacy_master::BatchGetOffloadObjectResponse, ErrorCode>>
    PullWithPriority(
        legacy_master::BatchGetOffloadObjectV2Request request) override;
    bool Release(uint64_t batch_id) override;
    async_simple::coro::Lazy<std::vector<int32_t>> ReadBucketRanges(
        legacy_master::ReadBucketRangesRequest request) override;

    struct Stats {
        uint64_t pushes = 0, push_failures = 0, pushed_bytes = 0;
        // Push groups not written: past lm::kPushWriteDeadline.
        uint64_t push_deadline_misses = 0;
        // Of them, v4's (whichever deadline was the earlier): groups. v4
        // pushes refused as this host's clock stepped: pushes, each of one
        // or more groups. Those steps.
        uint64_t owner_deadline_misses = 0, clock_step_refusals = 0,
                 clock_steps = 0;
        uint64_t pulls = 0, pull_failures = 0, pulled_bytes = 0;
        uint64_t pulls_expired = 0;
        uint64_t fences = 0;
        // Readers' TE segment descriptions fetched again before a push, as
        // they had registered memory since (or started anew); those that
        // could not be (the push failed, nothing written).
        uint64_t destination_refreshes = 0, destination_refresh_failures = 0;
        // Reads of bucket ranges (erasure coding): calls, those with a range
        // not written, the bytes written, and ranges past the deadline.
        uint64_t range_reads = 0, range_read_failures = 0, range_bytes = 0;
        uint64_t range_deadline_misses = 0;
        // Range readers' TE descriptions fetched again (a new process of
        // one), and those that could not be.
        uint64_t range_refreshes = 0, range_refresh_failures = 0;
        // Low-priority remote reads rejected because the staging pool had no
        // headroom above its P0 reserve.
        uint64_t low_priority_staging_rejects = 0;
    };
    Stats GetStats() const;

    // Tests: awaited by each bucket range read once it is recorded (its
    // fence answering RUNNING meanwhile), before its deadline is set: as
    // by an owner that takes the call late, frozen with it in its socket.
    using RangeHook = std::function<async_simple::coro::Lazy<void>(
        const legacy_master::ReadBucketRangesRequest&)>;
    void SetRangeHookForTesting(RangeHook hook);

   private:
    struct Record {
        legacy_master::RemoteRestoreStatus status =
            legacy_master::RemoteRestoreStatus::RUNNING;
        int32_t error_code = 0;
        std::chrono::steady_clock::time_point updated;
    };
    struct Read {
        StagingPool::Block block;
        std::vector<local_engine::Slice> values;  // in the block
        ErrorCode result = ErrorCode::OK;
    };
    // Reads `keys` into one block; values checked against `sizes`.
    async_simple::coro::Lazy<Read> ReadKeys(std::vector<std::string> keys,
                                            std::vector<int64_t> sizes,
                                            local_engine::Priority priority);
    async_simple::coro::Lazy<
        tl::expected<legacy_master::BatchGetOffloadObjectResponse, ErrorCode>>
    PullImpl(std::vector<std::string> keys, std::vector<int64_t> sizes,
             local_engine::Priority priority);
    // Whose deadline a push has: its own only (v2, v3), or a v4 reader's too,
    // the earlier its own or the reader's.
    enum class Deadline : uint8_t { kOwnerOnly, kV4Owner, kV4Readers };
    // A push of any version, nothing written past `deadline`; `refuse`, not
    // OK: refused so, once recorded.
    async_simple::coro::Lazy<legacy_master::BatchGetIntoOffloadObjectV2Response>
    PushUntil(std::vector<std::string> keys, std::vector<int64_t> sizes,
              std::string destination_endpoint,
              std::vector<std::vector<legacy_master::OffloadDestinationSlice>>
                  destinations,
              Uuid operation_id,
              legacy_master::OffloadDestinationVersion destination_version,
              std::chrono::steady_clock::time_point deadline, Deadline of,
              ErrorCode refuse, local_engine::Priority priority);
    async_simple::coro::Lazy<ErrorCode> PushGroup(
        std::vector<std::string> keys, std::vector<int64_t> sizes,
        const std::string& endpoint,
        std::vector<std::vector<legacy_master::OffloadDestinationSlice>>
            destinations,
        std::chrono::steady_clock::time_point deadline, Deadline of,
        local_engine::Priority priority);
    legacy_master::BatchGetIntoOffloadObjectV2Response Finish(const Uuid& id,
                                                              ErrorCode error);
    // Before writing into `endpoint`'s memory: its description fetched
    // again unless done since it registered what `version` says. False:
    // could not be.
    async_simple::coro::Lazy<bool> KnowDestination(
        const std::string& endpoint,
        const legacy_master::OffloadDestinationVersion& version);
    async_simple::coro::Lazy<void> ExpirePulls();
    // Ranges [begin, end) of `request` read and written, their results set;
    // nothing written past `deadline`.
    async_simple::coro::Lazy<void> RangeGroup(
        const legacy_master::ReadBucketRangesRequest& request, size_t begin,
        size_t end, std::chrono::steady_clock::time_point deadline,
        std::vector<int32_t>& results);
    // Before writing into `endpoint`'s memory for a range read: its
    // description fetched again unless done since process `process`
    // (operation_id.first) of it first asked. False: could not be.
    async_simple::coro::Lazy<bool> KnowRangeReader(const std::string& endpoint,
                                                   uint64_t process);

    local_engine::LocalEngine* engine_;
    StagingPool* staging_;
    DataPath* data_;
    std::string te_endpoint_;
    coro_io::ExecutorWrapper<>* control_;
    ClientMetrics* metrics_;
    PushClock system_clock_;  // without a clock given
    OwnerClock clock_;

    std::mutex records_mutex_;
    std::map<Uuid, Record> records_;
    std::chrono::steady_clock::time_point last_cleanup_;
    std::shared_ptr<RangeHook> range_hook_;  // under records_mutex_

    // Each reader's (TE endpoint) version as of the last fetch of its
    // description here.
    std::mutex destinations_mutex_;
    std::map<std::string, legacy_master::OffloadDestinationVersion>
        destinations_;
    // Each range reader's process (KnowRangeReader), under the same mutex.
    std::map<std::string, uint64_t> range_readers_;

    struct Pulled {
        StagingPool::Block block;
        std::chrono::steady_clock::time_point expires;
    };
    std::mutex pulls_mutex_;
    std::map<uint64_t, Pulled> pulls_;
    uint64_t next_batch_id_ = 1;

    Sleeper sleeper_;
    InFlight expiring_;
    bool started_ = false;

    struct Counters {
        std::atomic<uint64_t> push_deadline_misses{0};
        std::atomic<uint64_t> owner_deadline_misses{0}, clock_step_refusals{0};
        std::atomic<uint64_t> pushes{0}, push_failures{0}, pushed_bytes{0},
            pulls{0}, pull_failures{0}, pulled_bytes{0}, pulls_expired{0},
            fences{0};
        std::atomic<uint64_t> destination_refreshes{0},
            destination_refresh_failures{0};
        std::atomic<uint64_t> range_reads{0}, range_read_failures{0},
            range_bytes{0}, range_deadline_misses{0}, range_refreshes{0},
            range_refresh_failures{0};
        std::atomic<uint64_t> low_priority_staging_rejects{0};
    } counters_;
};

}  // namespace mooncake::v2::real_client
