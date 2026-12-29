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

// Erasure coding's reads in the data path (erasure-coding.md 5, 15.4): the
// first query with the values' locations and stripes, the choice of what a
// key whose host failed reads, and the decode reads. See data_path.h.
#include "real_client/data_path_ec.h"

#include <algorithm>
#include <chrono>
#include <cstring>
#include <map>

#include <async_simple/Executor.h>
#include <async_simple/coro/Collect.h>
#include <glog/logging.h>

#include "mooncake_v2/local_engine/local_engine_coro.h"
#include "mooncake_v2/real_client/ec_agent.h"  // ec::XorInto
#include "real_client/staging_pool.h"

#include "transfer_engine.h"

namespace mooncake::v2::real_client {

using async_simple::coro::Lazy;
namespace le = local_engine;

namespace {

// D4: a decode read's time, as a push's: a wave of it (its ranges' reads)
// does not start past it, and each read ends within it.
constexpr std::chrono::milliseconds kDecodeDeadline = lm::kPushReleaseAfter;

uint64_t RoundUp(uint64_t n, uint64_t unit) {
    return (n + unit - 1) / unit * unit;
}

}  // namespace

bool DecodeSignal(ErrorCode error) {
    switch (error) {
        case ErrorCode::RPC_FAIL:
        case ErrorCode::RPC_TIMEOUT:
        case ErrorCode::TRANSFER_FAIL:
        // A push its owner could not write in time (kPushWriteDeadline).
        case ErrorCode::LEASE_EXPIRED:
        case ErrorCode::FILE_READ_FAIL:
        case ErrorCode::FILE_OPEN_FAIL:
        case ErrorCode::FILE_NOT_FOUND:
        case ErrorCode::FILE_INVALID_HANDLE:
            return true;
        default:
            return false;
    }
}

std::string_view HostPart(std::string_view endpoint) {
    if (!endpoint.empty() && endpoint.front() == '[') {
        const size_t close = endpoint.find(']');
        return close == std::string_view::npos ? endpoint
                                               : endpoint.substr(1, close - 1);
    }
    const size_t colon = endpoint.rfind(':');
    // None, or a bare IPv6 address: all of it.
    if (colon == std::string_view::npos || endpoint.find(':') != colon) {
        return endpoint;
    }
    return endpoint.substr(0, colon);
}

std::string_view HostOf(const lm::ReplicaDescriptor& replica) {
    if (const lm::MemoryDescriptor* m = replica.memory()) {
        return HostPart(m->buffer_descriptor.transport_endpoint_);
    }
    if (const lm::LocalDiskDescriptor* d = replica.local_disk()) {
        return HostPart(d->transport_endpoint);
    }
    return {};
}

DataPath::Results<lm::GetReplicaListResponse> DataPath::EcGet::Add(
    const std::vector<size_t>* at, size_t m,
    lm::BatchGetReplicaListEcResponse&& answer) {
    Answer& kept =
        answers.emplace_back(Answer{.stripes = std::move(answer.stripes),
                                    .peers = std::move(answer.peers)});
    for (size_t j = 0; j < m; ++j) {
        Key& key = keys[at ? (*at)[j] : j];
        key.answer = &kept;
        key.locations.clear();
        if (j < answer.locations.size()) {
            key.locations = std::move(answer.locations[j]);
        }
    }
    return std::move(answer.replicas);
}

// ------------------------------------------------------------ readiness

bool DataPath::PrepareEcReads(const std::string& own_endpoint,
                              size_t staging_bytes) {
    std::lock_guard lock(ec_mutex_);
    if (ec_staging_) return true;
    if (!engine_ || staging_bytes == 0) return false;
    auto pool = std::make_unique<StagingPool>(staging_bytes);
    if (!pool->ok()) return false;
    // Other hosts write the ranges of a decode into it (R8): TE memory.
    if (engine_->registerLocalMemory(pool->base(), pool->size(), "*", true,
                                     true) != 0) {
        LOG(ERROR) << "real client: cannot register the " << pool->size()
                   << " bytes of the EC decode staging with TE";
        return false;
    }
    ec_self_ = own_endpoint;
    ec_staging_ = std::move(pool);
    ec_pool_.store(ec_staging_.get(), std::memory_order_release);
    LOG(INFO) << "real client: EC decode staging of " << ec_staging_->size()
              << " bytes registered; this host's buckets read at " << ec_self_;
    return true;
}

void DataPath::SetEcReads(bool on) {
    ec_reads_.store(on && ec_pool_.load(std::memory_order_acquire) != nullptr,
                    std::memory_order_release);
}

DataPath::EcStaging DataPath::GetEcStaging() const {
    StagingPool* pool = ec_pool_.load(std::memory_order_acquire);
    if (!pool) return {};
    return {.bytes = pool->size(),
            .free_bytes = pool->free_bytes(),
            .waiters = pool->waiters()};
}

bool DataPath::EcListMissing(const std::string& master) {
    if (!any_ec_list_missing_.load(std::memory_order_acquire)) return false;
    std::lock_guard lock(ec_mutex_);
    return ec_list_missing_.count(master) > 0;
}

void DataPath::NoteEcListMissing(const std::string& master) {
    std::lock_guard lock(ec_mutex_);
    if (ec_list_missing_.insert(master).second) {
        ++counters_.ec_list_unsupported;
        LOG(INFO) << "real client: master " << master
                  << " does not have BatchGetReplicaListEc; its keys are "
                     "asked with BatchGetReplicaList, none decoded";
    }
    any_ec_list_missing_.store(true, std::memory_order_release);
}

// ---------------------------------------------------- the first query

Lazy<DataPath::Results<lm::GetReplicaListResponse>> DataPath::ListWithStripes(
    lm::MasterClient& master, std::vector<std::string> asked,
    const std::vector<size_t>* at, EcGet& ec) {
    const size_t m = asked.size();
    const std::string address = master.address();
    if (!EcListMissing(address)) {
        auto answer =
            co_await master.BatchGetReplicaListEc(asked, options_.tenant_id);
        if (answer) co_return ec.Add(at, m, std::move(*answer));
        if (answer.error() != ErrorCode::NOT_SUPPORTED) {
            co_return Results<lm::GetReplicaListResponse>(
                m, tl::make_unexpected(answer.error()));
        }
        NoteEcListMissing(address);
        // ylt closed the connection with that answer: a new one for the
        // rest.
        co_await master.Connect(address, /*force=*/true);
    }
    co_return co_await master.BatchGetReplicaList(std::move(asked),
                                                  options_.tenant_id);
}

// ------------------------------------------------- what a key reads

std::optional<DataPath::EcProtected> DataPath::ProtectedOf(
    const lm::GetReplicaListResponse& list, const EcGet& ec, size_t i) const {
    const EcGet::Key& key = ec.keys[i];
    if (!key.answer || key.locations.size() != list.replicas.size()) {
        return std::nullopt;
    }
    const auto& stripes = key.answer->stripes;
    const auto& peers = key.answer->peers;
    for (size_t r = 0; r < list.replicas.size(); ++r) {
        const lm::ReplicaDescriptor& replica = list.replicas[r];
        const lm::LocalDiskDescriptor* d = replica.local_disk();
        const lm::ReplicaLocation& at = key.locations[r];
        if (!d || replica.status != lm::ReplicaStatus::COMPLETE ||
            d->object_size == 0 || at.bucket_id == 0 ||
            at.stripe_idx == lm::kNoEcStripe ||
            at.stripe_idx >= stripes.size()) {
            continue;
        }
        const auto& members = stripes[at.stripe_idx].members;
        // k data members (at least one), then the parity.
        if (members.size() < 2 ||
            std::any_of(members.begin(), members.end(),
                        [&](const lm::EcStripeMember& member) {
                            return member.peer_idx >= peers.size();
                        })) {
            continue;
        }
        // Its own member: the data member of its owner and bucket (D0).
        size_t own = members.size();
        for (size_t j = 0; j + 1 < members.size(); ++j) {
            if (members[j].bucket_id == at.bucket_id &&
                peers[members[j].peer_idx] == d->transport_endpoint) {
                own = j;
                break;
            }
        }
        const uint64_t end = at.offset + d->object_size;
        // The value within its bucket's body, and within the parity's.
        if (own == members.size() || end < at.offset ||
            members[own].body_len < end || members.back().body_len < end) {
            continue;
        }
        return EcProtected{.replica = r,
                           .stripe = &stripes[at.stripe_idx],
                           .peers = &peers,
                           .own = own,
                           .offset = at.offset,
                           .size = d->object_size};
    }
    return std::nullopt;
}

bool DataPath::HostKnownDown(const lm::GetReplicaListResponse& list,
                             size_t replica, const LocalSegment* local) {
    // Its owner lost by the master, or its real client found unreachable.
    if (Unreadable(list, replica, local)) return true;
    // The memory there found unreachable (TE): the host, most likely.
    const std::string_view host = HostOf(list.replicas[replica]);
    for (const auto& r : list.replicas) {
        const lm::MemoryDescriptor* m = r.memory();
        if (!m) continue;
        const std::string& at = m->buffer_descriptor.transport_endpoint_;
        if (local && at == local->te_endpoint) continue;
        if (HostPart(at) == host && memory_leases_.IsDown(at)) return true;
    }
    return false;
}

const lm::ReplicaDescriptor* DataPath::ChooseEc(
    size_t i, const lm::GetReplicaListResponse& list, const LocalSegment* local,
    uint64_t capacity, EcGet& ec) {
    const lm::ReplicaDescriptor* replica = Choose(list, local);
    ec.chosen[i] = replica;
    ec.prot[i] = ProtectedOf(list, ec, i);
    if (!replica || !ec.prot[i]) return replica;
    const EcProtected& p = *ec.prot[i];
    const lm::ReplicaDescriptor& disk = list.replicas[p.replica];
    // On this host it is read (a copy; this disk, decoded after if it
    // fails, D2).
    const lm::MemoryDescriptor* m = replica->memory();
    const bool here = m ? local && m->buffer_descriptor.transport_endpoint_ ==
                                       local->te_endpoint
                        : OnThisDisk(*replica);
    if (here || OnThisDisk(disk) || capacity < p.size) return replica;
    // Read elsewhere, unless what is chosen is on the protected replica's
    // host (or no replica will do) and that host is known down: then not a
    // read bound to fail first (5.2).
    const size_t chosen = static_cast<size_t>(replica - list.replicas.data());
    if ((HostOf(*replica) == HostOf(disk) || Unreadable(list, chosen, local)) &&
        HostKnownDown(list, p.replica, local)) {
        ec.direct[i] = true;
    }
    return replica;
}

// ------------------------------------------------------- decoding

DataPath::DecodeJob DataPath::PlanDecode(size_t key, const EcProtected& p,
                                         const std::vector<Part>& parts) const {
    DecodeJob job;
    job.key = key;
    job.parts = parts;
    job.size = p.size;
    const auto& members = p.stripe->members;
    const size_t parity = members.size() - 1;
    auto add = [&](size_t j) {
        const lm::EcStripeMember& member = members[j];
        // The parity as long as the value (ProtectedOf); a data member up
        // to its body's end, zeros past it.
        uint64_t length = p.size;
        if (j != parity) {
            length = member.body_len > p.offset
                         ? std::min(p.size, member.body_len - p.offset)
                         : 0;
        }
        if (length == 0) return;
        const std::string& endpoint = (*p.peers)[member.peer_idx];
        job.ranges.push_back({.endpoint = &endpoint,
                              .local = endpoint == ec_self_,
                              .bucket_id = member.bucket_id,
                              .seal_tag = member.seal_tag,
                              .file_offset = member.offset + p.offset,
                              .length = length});
        job.staging += RoundUp(length, StagingPool::kUnit);
    };
    add(parity);
    for (size_t j = 0; j < parity; ++j) {
        if (j != p.own) add(j);
    }
    return job;
}

Lazy<void> DataPath::Decode(std::vector<DecodeJob>& jobs) {
    if (jobs.empty()) co_return;
    StagingPool* staging = ec_pool_.load(std::memory_order_acquire);
    const auto start = std::chrono::steady_clock::now();
    const auto deadline = start + kDecodeDeadline;
    ++counters_.ec_decode_reads;
    counters_.ec_decode_keys += jobs.size();
    size_t next = 0;
    while (next < jobs.size()) {
        // The most the staging gives now: all of it but what the quarantine
        // holds.
        const uint64_t room = staging ? staging->largest() : 0;
        if (jobs[next].staging > room) {
            LOG_EVERY_N(WARNING, 100)
                << "real client: an EC decode needs " << jobs[next].staging
                << " bytes of decode staging, of "
                << (staging ? staging->size() : 0) << " ("
                << (staging ? staging->quarantined_bytes() : 0)
                << " quarantined); not decoded";
            const bool fits = staging && jobs[next].staging <= staging->size();
            jobs[next++].result =
                fits ? ErrorCode::BUFFER_OVERFLOW : ErrorCode::INVALID_PARAMS;
            continue;
        }
        if (std::chrono::steady_clock::now() >= deadline) {
            for (; next < jobs.size(); ++next) {
                jobs[next].result = ErrorCode::RPC_TIMEOUT;
            }
            break;
        }
        // The keys from `next` the staging holds at once; they wait for
        // room in it, in arrival order with the other gets' (D5).
        size_t end = next;
        uint64_t bytes = 0;
        while (end < jobs.size() && jobs[end].staging <= room - bytes) {
            bytes += jobs[end++].staging;
        }
        const auto asked = std::chrono::steady_clock::now();
        StagingPool::Block block = co_await staging->Acquire(bytes);
        metrics_->ec_decode_staging_wait_us.Observe(Since(asked).count());
        // More of it quarantined meanwhile: the wave made again of what is
        // left.
        if (!block.ptr) continue;
        ++counters_.ec_decode_waves;
        if (std::chrono::steady_clock::now() >= deadline) {
            staging->Free(block);
            for (; next < jobs.size(); ++next) {
                jobs[next].result = ErrorCode::RPC_TIMEOUT;
            }
            break;
        }
        std::vector<DecodeHold> holds;
        co_await DecodeWave(jobs, next, end, block.ptr, holds);
        // What owners may still write into stays out of the staging (their
        // jobs failed: never XORed from), the rest freed.
        std::vector<StagingPool::Block> held;
        for (DecodeHold& hold : holds) {
            for (const Part& slot : hold.slots) {
                held.push_back({slot.ptr, slot.size});
            }
            QuarantineUntilSettled(std::move(hold.endpoint), hold.operation,
                                   staging, std::move(hold.slots));
        }
        staging->FreeExcept(block, std::move(held));
        next = end;
    }
    size_t ok = 0;
    for (const auto& job : jobs) ok += job.result == ErrorCode::OK;
    counters_.ec_decode_ok += ok;
    counters_.ec_decode_failed += jobs.size() - ok;
    metrics_->ec_decode_us.Observe(Since(start).count());
}

Lazy<void> DataPath::DecodeWave(std::vector<DecodeJob>& jobs, size_t begin,
                                size_t end, char* staging,
                                std::vector<DecodeHold>& holds) {
    // Each range at its place in the block; those of a host in one call to
    // it, this host's by bucket from the local engine.
    char* at = staging;
    std::map<std::string, std::vector<std::pair<size_t, size_t>>> remote;
    std::map<std::pair<uint64_t, uint32_t>,
             std::vector<std::pair<size_t, size_t>>>
        local;
    for (size_t j = begin; j < end; ++j) {
        for (size_t r = 0; r < jobs[j].ranges.size(); ++r) {
            DecodeJob::Range& range = jobs[j].ranges[r];
            range.at = at;
            at += RoundUp(range.length, StagingPool::kUnit);
            if (range.local) {
                local[{range.bucket_id, range.seal_tag}].emplace_back(j, r);
            } else {
                remote[*range.endpoint].emplace_back(j, r);
            }
        }
    }
    std::vector<Lazy<void>> reads;
    for (auto& host : remote) {
        reads.push_back(
            ReadDecodeRanges(host.first, std::move(host.second), jobs, holds));
    }
    for (auto& bucket : local) {
        reads.push_back(ReadLocalDecodeRanges(bucket.first.first,
                                              bucket.first.second,
                                              std::move(bucket.second), jobs));
    }
    if (reads.size() == 1) {
        co_await std::move(reads[0]);
    } else {
        co_await async_simple::coro::collectAll(std::move(reads));
    }
    // XORed into the parts once every range of the key is in (never
    // before: a late write goes to the staging only), on the read workers
    // (R7): the parity's copied, the others' XORed in over their lengths.
    std::vector<std::function<void()>> xors;
    for (size_t j = begin; j < end; ++j) {
        DecodeJob& job = jobs[j];
        job.result = ErrorCode::OK;
        for (const auto& range : job.ranges) {
            if (range.result != ErrorCode::OK) {
                job.result = range.result;
                LOG_EVERY_N(WARNING, 100)
                    << "real client: an EC decode read of bucket "
                    << range.bucket_id << " at " << *range.endpoint
                    << " failed: " << toString(range.result)
                    << "; the value is a miss";
                break;
            }
        }
        if (job.result != ErrorCode::OK) continue;
        for (const auto& range : job.ranges) {
            counters_.ec_decode_bytes += range.length;
        }
        xors.push_back([&job] {
            const DecodeJob::Range& parity = job.ranges.front();
            uint64_t pos = 0;
            for (const auto& part : job.parts) {
                if (pos == job.size) break;
                const uint64_t n =
                    std::min<uint64_t>(part.size, job.size - pos);
                if (n == 0) continue;
                std::memcpy(part.ptr, parity.at + pos, n);
                for (size_t r = 1; r < job.ranges.size(); ++r) {
                    const DecodeJob::Range& member = job.ranges[r];
                    if (pos >= member.length) continue;
                    ec::XorInto(part.ptr, member.at + pos,
                                std::min<uint64_t>(n, member.length - pos));
                }
                pos += n;
            }
        });
    }
    co_await read_workers_->RunAll(std::move(xors));
}

Lazy<void> DataPath::ReadDecodeRanges(
    std::string endpoint, std::vector<std::pair<size_t, size_t>> which,
    std::vector<DecodeJob>& jobs, std::vector<DecodeHold>& holds) {
    std::vector<lm::BucketRange> ranges;
    ranges.reserve(which.size());
    for (const auto& [j, r] : which) {
        const DecodeJob::Range& range = jobs[j].ranges[r];
        ranges.push_back({.bucket_id = range.bucket_id,
                          .seal_tag = range.seal_tag,
                          .file_offset = range.file_offset,
                          .length = range.length,
                          .dest_addr = reinterpret_cast<uint64_t>(range.at)});
    }
    // As a push: once it returns, nothing writes into the ranges any more,
    // but for an owner that has not said so (unsettled).
    auto got = co_await ReadBucketRanges(
        endpoint, std::move(ranges), static_cast<uint8_t>(le::Priority::kP0));
    for (size_t x = 0; x < which.size(); ++x) {
        jobs[which[x].first].ranges[which[x].second].result =
            x < got.results.size() ? got.results[x] : ErrorCode::INTERNAL_ERROR;
    }
    if (got.unsettled) {
        DecodeHold hold{.endpoint = std::move(endpoint),
                        .operation = *got.unsettled,
                        .slots = {}};
        for (const auto& [j, r] : which) {
            const DecodeJob::Range& range = jobs[j].ranges[r];
            hold.slots.push_back(
                {range.at, RoundUp(range.length, StagingPool::kUnit)});
        }
        holds.push_back(std::move(hold));
    }
}

Lazy<void> DataPath::ReadLocalDecodeRanges(
    uint64_t bucket_id, uint32_t seal_tag,
    std::vector<std::pair<size_t, size_t>> which,
    std::vector<DecodeJob>& jobs) {
    auto* executor = co_await async_simple::CurrentExecutor{};
    std::vector<le::BucketRange> ranges;
    ranges.reserve(which.size());
    for (const auto& [j, r] : which) {
        const DecodeJob::Range& range = jobs[j].ranges[r];
        ranges.push_back({.offset = range.file_offset,
                          .dest = le::Slice{range.at, range.length}});
    }
    ErrorCode read = ErrorCode::NOT_SUPPORTED;
    if (disk_) {
        read = co_await le::ReadBucketRange(
            *disk_, bucket_id, seal_tag, std::move(ranges), le::Priority::kP0);
        // Resumed on the engine's thread.
        if (executor) co_await ResumeOn(executor);
    }
    for (const auto& [j, r] : which) jobs[j].ranges[r].result = read;
}

}  // namespace mooncake::v2::real_client
