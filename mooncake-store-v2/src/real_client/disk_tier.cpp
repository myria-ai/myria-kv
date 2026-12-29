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

#include "mooncake_v2/real_client/disk_tier.h"

#include "mooncake_v2/local_engine/eviction_idle.h"

#include <stdlib.h>

#include <algorithm>
#include <cstring>
#include <future>
#include <limits>
#include <map>
#include <optional>

#include <glog/logging.h>

#include <async_simple/coro/Collect.h>

#include "mooncake_v2/local_engine/local_engine_coro.h"
#include "mooncake_v2/real_client/ec_agent.h"
#include "real_client/staging_pool.h"

namespace mooncake::v2::real_client {

namespace le = local_engine;
using async_simple::coro::Lazy;

namespace {

// As 1.x's IsTransientMasterError: tried again.
bool Transient(ErrorCode e) {
    return e == ErrorCode::RPC_FAIL || e == ErrorCode::RPC_TIMEOUT ||
           e == ErrorCode::UNAVAILABLE_IN_CURRENT_STATUS ||
           e == ErrorCode::TASK_PENDING_LIMIT_EXCEEDED;
}

// As 1.x's IsPermanentRegistrationError: a rescan batch the master will
// never take is skipped, not retried.
bool Permanent(ErrorCode e) {
    return e == ErrorCode::TENANT_NOT_REGISTERED ||
           e == ErrorCode::INVALID_PARAMS || e == ErrorCode::INVALID_KEY;
}

constexpr int kRescanBatchAttempts = 5;  // 1.x

// A rescan waits this long at most for the master to say whether EC is on
// (EcAgent::WaitKnown): one call's answer.
constexpr std::chrono::milliseconds kEcKnownWait{3000};

// A parity's stripe whose idle time the master did not tell (EcStripeIdle
// failed): kept only if degraded.
constexpr int64_t kIdleUnknown = std::numeric_limits<int64_t>::max();

// Where a value is, for the master's erasure coding (erasure-coding.md 4.2,
// R13): its bucket and offset, kept by the master in 32 bits each; none (0,
// 0) when either does not fit (R14).
void SetLocation(lm::StorageObjectMetadata& meta, uint64_t bucket_id,
                 uint64_t offset) {
    constexpr uint64_t kMax = std::numeric_limits<uint32_t>::max();
    if (bucket_id == 0 || bucket_id > kMax || offset > kMax) return;
    meta.bucket_id = static_cast<int64_t>(bucket_id);
    meta.offset = static_cast<int64_t>(offset);
}

size_t RoundUp(size_t n, size_t unit) { return (n + unit - 1) / unit * unit; }

}  // namespace

DiskTier::DiskTier(Options options, MasterSession* session,
                   MemorySegmentHost* memory, le::LocalEngine* engine,
                   ReservedKeys* keys, DataPath* data,
                   coro_io::ExecutorWrapper<>* control, StagingPool* staging,
                   WorkerPool* workers)
    : options_(std::move(options)),
      session_(session),
      memory_(memory),
      engine_(engine),
      keys_(keys),
      data_(data),
      control_(control),
      staging_(staging),
      workers_(workers),
      master_(session->client_id(), control),
      sleeper_(control) {
    master_.set_observer(session->rpc_observer());
}

DiskTier::~DiskTier() { Stop(); }

std::optional<std::pair<std::string_view, std::string_view>>
DiskTier::SplitStorageKey(std::string_view storage_key) {
    const size_t nul = storage_key.find('\0');
    if (nul == 0 || nul == std::string_view::npos) return std::nullopt;
    return std::make_pair(storage_key.substr(0, nul),
                          storage_key.substr(nul + 1));
}

void DiskTier::Spawn(Lazy<void> lazy) {
    in_flight_.Enter();
    std::move(lazy).via(control_).start([this](auto&&) { in_flight_.Leave(); });
}

void DiskTier::Start() {
    if (started_) return;
    started_ = true;
    Spawn(Run());
}

void DiskTier::Stop() {
    if (!started_ || stopped_) return;
    stopped_ = true;
    stopping_ = true;
    std::promise<void> woken;
    control_->schedule([&] {
        sleeper_.Stop();
        woken.set_value();
    });
    woken.get_future().wait();
    in_flight_.WaitIdle();
}

void DiskTier::LeaderChanged(const master_router::Route& route) {
    if (route.leader.empty() || stopping_ ||
        route.cluster_id != session_->home_cluster_id()) {
        return;
    }
    control_->schedule([this, leader = route.leader] {
        if (leader == left_) left_.clear();  // leading again
        if (master_.address().empty() || master_.address() == leader) return;
        left_ = master_.address();
        master_.Close();
    });
}

Lazy<lm::MasterClient*> DiskTier::Master() {
    // As the data path's channels: a reconnect of the session (the master
    // went away, maybe to come back at the same address) reconnects this.
    const auto state = session_->GetState();
    if (state.master_address.empty()) co_return &master_;
    // The session not at the new leader yet: none of this goes to the old.
    if (state.master_address == left_) co_return &master_;
    if (generation_ != state.reconnects) {
        generation_ = state.reconnects;
        co_await master_.Connect(state.master_address, /*force=*/true);
    } else if (!master_.connected() ||
               master_.address() != state.master_address) {
        co_await master_.Connect(state.master_address);
    }
    co_return &master_;
}

Lazy<bool> DiskTier::Mount() {
    auto backoff = options_.retry_min;
    while (!stopping_) {
        lm::MasterClient* m = co_await Master();
        auto mounted =
            co_await m->MountLocalDiskSegment(options_.enable_offloading);
        if (mounted) {
            ++counters_.mounts;
            counters_.registered = true;
            auto reported = co_await m->ReportSsdCapacity(
                static_cast<int64_t>(options_.capacity_bytes));
            if (!reported) {
                LOG(WARNING) << "real client: ReportSsdCapacity failed: "
                             << toString(reported.error());
            }
            co_return true;
        }
        LOG(WARNING) << "real client: MountLocalDiskSegment failed: "
                     << toString(mounted.error()) << "; again in "
                     << backoff.count() << " ms";
        if (!co_await sleeper_.Sleep(backoff)) break;
        backoff = std::min(backoff * 2, options_.retry_max);
    }
    co_return false;
}

Lazy<void> DiskTier::Run() {
    // As 1.x: a registration the master kept (a restart within its TTL)
    // and a disk the last process had fully registered need no rescan.
    // ReportSsdCapacity tells whether the master has it, creating nothing.
    auto complete = co_await keys_->LoadDiskRegistered();
    co_await ResumeOn(control_);
    bool kept = false;
    for (auto backoff = options_.retry_min; !stopping_;) {
        lm::MasterClient* m = co_await Master();
        auto probe = co_await m->ReportSsdCapacity(
            static_cast<int64_t>(options_.capacity_bytes));
        if (probe) {
            kept = true;
            break;
        }
        if (!Transient(probe.error())) break;  // SEGMENT_NOT_FOUND
        if (!co_await sleeper_.Sleep(backoff)) co_return;
        backoff = std::min(backoff * 2, options_.retry_max);
    }
    if (stopping_) co_return;
    if (kept && complete && *complete) {
        counters_.registered = true;
        LOG(INFO) << "real client: the master kept this disk's registration";
    } else {
        // Recorded before the mount: the registration it creates is empty
        // until the rescan has run.
        co_await SaveRegistered(false);
        if (!co_await Mount()) co_return;
        StartRescan();
    }
    while (!stopping_) {
        co_await Tick();
        if (!co_await sleeper_.Sleep(options_.heartbeat_interval)) break;
    }
}

Lazy<void> DiskTier::Tick() {
    lm::MasterClient* m = co_await Master();
    ++counters_.heartbeats;
    if (!late_retry_.empty())
        co_await EvictLate(std::exchange(late_retry_, {}));
    auto tasks = co_await m->OffloadObjectHeartbeat(options_.enable_offloading);
    if (!tasks && tasks.error() == ErrorCode::SEGMENT_NOT_FOUND) {
        // The master lost the disk (it restarted, or a new leader): mount
        // again, and register what is on it.
        LOG(WARNING) << "real client: the master does not have this disk; "
                        "mounting it again and rescanning";
        counters_.registered = false;
        co_await SaveRegistered(false);
        if (!co_await Mount()) co_return;
        if (rescan_running_) {
            rescan_requested_ = true;
        } else {
            StartRescan();
        }
        tasks = co_await m->OffloadObjectHeartbeat(options_.enable_offloading);
    }
    if (!tasks) {
        ++counters_.heartbeat_failures;
        LOG(WARNING) << "real client: OffloadObjectHeartbeat failed: "
                     << toString(tasks.error());
        co_return;
    }
    auto clear = co_await m->PollRemoveAll();
    if (clear && *clear) {
        LOG(INFO) << "real client: the master asked for the disk to be "
                     "cleared";
        ++counters_.remove_alls;
        if (data_) data_->ClearReadFlights();
        const ErrorCode cleared = co_await le::Clear(*engine_);
        co_await ResumeOn(control_);
        if (cleared != ErrorCode::OK) {
            LOG(ERROR) << "real client: clearing the disk failed: "
                       << toString(cleared);
        }
    }
    if (!tasks->empty()) co_await Offload(std::move(*tasks));
    auto promotions = co_await m->PromotionObjectHeartbeat();
    if (promotions && !promotions->empty()) {
        co_await Promote(std::move(*promotions));
    }
}

// ------------------------------------------------------------- offload

Lazy<void> DiskTier::Offload(std::vector<lm::OffloadTaskItem> tasks) {
    counters_.offload_tasks += tasks.size();
    const auto began = std::chrono::steady_clock::now();
    auto ms_since = [](std::chrono::steady_clock::time_point t) {
        return std::chrono::duration_cast<std::chrono::milliseconds>(
                   std::chrono::steady_clock::now() - t)
            .count();
    };
    lm::MasterClient* m = co_await Master();
    const auto local = memory_->local();
    // Where each memory replica is in this host's segment.
    std::vector<char*> source(tasks.size(), nullptr);
    std::map<std::string, std::vector<size_t>> by_tenant;
    for (size_t i = 0; i < tasks.size(); ++i) {
        by_tenant[tasks[i].tenant_id].push_back(i);
    }
    for (auto& [tenant, index] : by_tenant) {
        std::vector<std::string> keys;
        for (size_t i : index) keys.push_back(tasks[i].key);
        auto lists = co_await m->BatchGetReplicaList(std::move(keys), tenant);
        for (size_t j = 0; j < index.size(); ++j) {
            const auto& task = tasks[index[j]];
            if (!lists[j] || !local || task.size <= 0) continue;
            for (const auto& r : lists[j]->replicas) {
                const lm::MemoryDescriptor* mem = r.memory();
                if (!mem || r.status != lm::ReplicaStatus::COMPLETE) continue;
                const auto& d = mem->buffer_descriptor;
                if (d.transport_endpoint_ != local->te_endpoint ||
                    d.size_ != static_cast<uint64_t>(task.size)) {
                    continue;
                }
                source[index[j]] = local->At(d.buffer_address_,
                                             static_cast<uint64_t>(task.size));
                if (source[index[j]]) break;
            }
        }
    }
    // Written straight from the segment, in puts of the engine's batch size,
    // all submitted at once: the disk queue orders them.
    std::vector<ErrorCode> written(tasks.size(), ErrorCode::OBJECT_NOT_FOUND);
    // Where each value went, told to the master with EC on (R13).
    std::vector<le::Location> placed(tasks.size());
    std::vector<size_t> to_write;
    for (size_t i = 0; i < tasks.size(); ++i) {
        if (source[i]) to_write.push_back(i);
    }
    std::vector<std::string> registering;
    for (size_t i : to_write) {
        registering.push_back(StorageKey(tasks[i].tenant_id, tasks[i].key));
    }
    BeginRegistering(registering);
    const auto write_start = std::chrono::steady_clock::now();
    if (!to_write.empty()) {
        const size_t per_put =
            std::max<size_t>(1, engine_->GetBatchHint().preferred_keys);
        OneShot all_done;
        std::atomic<size_t> left{(to_write.size() + per_put - 1) / per_put};
        for (size_t at = 0; at < to_write.size(); at += per_put) {
            const size_t end = std::min(to_write.size(), at + per_put);
            std::vector<le::PutItem> items;
            for (size_t k = at; k < end; ++k) {
                const auto& task = tasks[to_write[k]];
                le::PutItem item;
                item.key = StorageKey(task.tenant_id, task.key);
                item.value = {le::Slice{source[to_write[k]],
                                        static_cast<size_t>(task.size)}};
                items.push_back(std::move(item));
            }
            engine_->SubmitPut(
                std::move(items), le::Priority::kP1,
                le::PutDoneWithLocation(
                    [&written, &placed, &to_write, &left, &all_done, at](
                        std::vector<ErrorCode> results,
                        std::vector<le::Location> locations) {
                        for (size_t k = 0; k < results.size(); ++k) {
                            written[to_write[at + k]] = results[k];
                            if (k < locations.size()) {
                                placed[to_write[at + k]] = locations[k];
                            }
                        }
                        if (left.fetch_sub(1) == 1) all_done.Set();
                    }));
        }
        co_await all_done.Wait();
    }
    const auto write_took = Since(write_start);
    const auto written_at = ms_since(began);
    // Every task answered, written or not (data_size < 0): the master
    // then releases the memory replica it pinned for it.
    std::vector<lm::StorageObjectMetadata> metas(tasks.size());
    const bool located = ec_ && ec_->active();
    for (size_t i = 0; i < tasks.size(); ++i) {
        metas[i].transport_endpoint = options_.endpoint;
        if (written[i] == ErrorCode::OK) {
            metas[i].data_size = tasks[i].size;
            if (located) {
                SetLocation(metas[i], placed[i].bucket_id, placed[i].offset);
            }
            ++counters_.offloaded;
            counters_.offloaded_bytes += static_cast<uint64_t>(tasks[i].size);
        } else {
            metas[i].data_size = -1;
            ++counters_.offload_failures;
            if (written[i] != ErrorCode::OBJECT_NOT_FOUND) {
                LOG(WARNING) << "real client: offloading " << tasks[i].key
                             << " failed: " << toString(written[i]);
            }
        }
    }
    const size_t n_tasks = tasks.size();
    const size_t n_source = to_write.size();
    size_t n_ok = 0;
    uint64_t ok_bytes = 0;
    for (const auto& meta : metas) {
        if (meta.data_size >= 0) {
            ++n_ok;
            ok_bytes += static_cast<uint64_t>(meta.data_size);
        }
    }
    if (options_.metrics && !to_write.empty()) {
        // The batch, as 1.x's BatchOffload: the values written.
        options_.metrics->ssd_write_ops += n_ok;
        options_.metrics->ssd_write_bytes += ok_bytes;
        options_.metrics->ssd_write_us.Observe(write_took.count());
    }
    auto notified =
        co_await m->NotifyOffloadSuccess(std::move(tasks), std::move(metas));
    LOG(INFO) << "real client: offload of " << n_tasks
              << " objects: " << n_source << " found in this host's memory, "
              << n_ok << " written (" << ok_bytes << " bytes) in " << written_at
              << " ms, registered after " << ms_since(began) << " ms";
    EndRegistering(registering);
    if (!notified) {
        // The master reaps the tasks after its TTL; the values written
        // stay on the disk, registered by the next rescan or evicted.
        LOG(WARNING) << "real client: NotifyOffloadSuccess failed: "
                     << toString(notified.error());
    }
}

// ------------------------------------------------------------ eviction

void DiskTier::OnEvicting(std::vector<le::ObjectInfo> items,
                          le::EvictDone done) {
    if (stopping_) {
        done(ErrorCode::UNAVAILABLE_IN_CURRENT_STATUS);
        return;
    }
    in_flight_.Enter();
    Notice(std::move(items), std::move(done))
        .via(control_)
        .start([this](auto&&) { in_flight_.Leave(); });
}

void DiskTier::BeginRegistering(const std::vector<std::string>& keys) {
    for (const auto& k : keys) registering_.insert(k);
}

void DiskTier::EndRegistering(const std::vector<std::string>& keys) {
    std::vector<std::string> late;
    for (const auto& k : keys) {
        auto it = registering_.find(k);
        if (it == registering_.end()) continue;
        registering_.erase(it);
        if (!registering_.count(k) && evicted_while_registering_.erase(k)) {
            late.push_back(k);
        }
    }
    if (late.empty()) return;
    counters_.late_evictions += late.size();
    Spawn([](DiskTier* self, std::vector<std::string> keys) -> Lazy<void> {
        co_await self->EvictLate(std::move(keys));
    }(this, std::move(late)));
}

Lazy<void> DiskTier::EvictLate(std::vector<std::string> keys) {
    std::vector<std::string> copy = keys;
    const ErrorCode e = co_await EvictOnMaster(std::move(copy));
    if (e == ErrorCode::OK) co_return;
    // Until the master takes them it lists them, and reads of them find
    // nothing and are misses; the heartbeat tries again.
    LOG(WARNING) << "real client: telling the master of " << keys.size()
                 << " keys evicted while they were registered failed: "
                 << toString(e) << "; again at the next heartbeat";
    late_retry_.insert(late_retry_.end(), std::make_move_iterator(keys.begin()),
                       std::make_move_iterator(keys.end()));
}

Lazy<ErrorCode> DiskTier::EvictOnMaster(std::vector<std::string> storage_keys) {
    std::map<std::string, std::vector<std::string>> by_tenant;
    for (const auto& k : storage_keys) {
        auto split = SplitStorageKey(k);
        if (!split) continue;  // not one of the master's
        by_tenant[std::string(split->first)].emplace_back(split->second);
    }
    lm::MasterClient* m = co_await Master();
    for (auto& [tenant, keys] : by_tenant) {
        const size_t n = keys.size();
        auto results =
            co_await m->BatchEvictDiskReplica(std::move(keys), tenant);
        for (const auto& r : results) {
            if (!r && r.error() != ErrorCode::OBJECT_NOT_FOUND) {
                co_return r.error();
            }
        }
        counters_.evicted_keys += n;
    }
    co_return ErrorCode::OK;
}

void DiskTier::OnEvictingGroups(std::vector<le::ObjectInfo> items,
                                std::vector<uint32_t> group_sizes,
                                std::chrono::milliseconds min_idle,
                                le::EvictGroupsDone done) {
    if (stopping_) {
        done(ErrorCode::UNAVAILABLE_IN_CURRENT_STATUS, {});
        return;
    }
    in_flight_.Enter();
    NoticeGroups(std::move(items), std::move(group_sizes), min_idle,
                 std::move(done))
        .via(control_)
        .start([this](auto&&) { in_flight_.Leave(); });
}

Lazy<bool> DiskTier::HasEvictIfIdle(lm::MasterClient* master) {
    if (master->address() != if_idle_address_ ||
        generation_ != if_idle_generation_) {
        if_idle_address_ = master->address();
        if_idle_generation_ = generation_;
        if_idle_ = -1;
        if_idle_retry_ = {};
    }
    const auto now = std::chrono::steady_clock::now();
    if (if_idle_ < 0 && now >= if_idle_retry_ && !if_idle_address_.empty()) {
        auto probed = co_await master->ProbeEvictIfIdle();
        if (probed) {
            if_idle_ = *probed ? 1 : 0;
            LOG(INFO) << "real client: master " << if_idle_address_
                      << (*probed ? " has" : " does not have")
                      << " BatchEvictDiskReplicaIfIdle; SSD eviction notices "
                         "go as "
                      << (*probed ? "BatchEvictDiskReplicaIfIdle"
                                  : "BatchEvictDiskReplica");
        } else {
            if_idle_retry_ = now + kIfIdleProbeRetry;
        }
        counters_.evict_if_idle = if_idle_;
    }
    co_return if_idle_ == 1;
}

Lazy<void> DiskTier::NoticeGroups(std::vector<le::ObjectInfo> items,
                                  std::vector<uint32_t> group_sizes,
                                  std::chrono::milliseconds min_idle,
                                  le::EvictGroupsDone done) {
    // EC on, parity buckets (their one key the stripe's, a reserved key):
    // not the master's to evict, decided here (R17). EC off, or none: as
    // before (a group of reserved keys only goes as a group of no key, and
    // is evicted).
    if (ec_ && ec_->active()) {
        std::vector<bool> parity(group_sizes.size(), false);
        bool any = false;
        size_t at = 0;
        for (size_t g = 0; g < group_sizes.size(); ++g) {
            bool all = group_sizes[g] > 0;
            for (uint32_t k = 0; k < group_sizes[g] && at < items.size();
                 ++k, ++at) {
                all = all && ec::ParityStripe(items[at].key).has_value();
            }
            parity[g] = all;
            any = any || all;
        }
        if (any && at == items.size()) {
            co_await NoticeWithParities(
                std::move(items), std::move(group_sizes), std::move(parity),
                min_idle, std::move(done));
            co_return;
        }
    }
    auto as_one = [&]() -> Lazy<void> {
        co_await Notice(
            std::move(items),
            [done = std::move(done)](ErrorCode result) { done(result, {}); });
    };
    // The master's keys of each group (reserved ones are not), and the
    // notice's one tenant.
    std::string tenant;
    std::vector<std::string> keys;
    std::vector<uint32_t> master_sizes;
    std::vector<uint32_t> group_of(items.size(), 0);
    master_sizes.reserve(group_sizes.size());
    keys.reserve(items.size());
    size_t at = 0;
    bool one_call = true;
    for (size_t g = 0; g < group_sizes.size() && one_call; ++g) {
        uint32_t n = 0;
        for (uint32_t k = 0; k < group_sizes[g] && at < items.size();
             ++k, ++at) {
            group_of[at] = static_cast<uint32_t>(g);
            const std::string& key = items[at].key;
            if (registering_.count(key)) {
                one_call = false;  // its eviction waits for its registration
                break;
            }
            auto split = SplitStorageKey(key);
            if (!split) continue;  // reserved: not the master's
            if (tenant.empty()) {
                tenant = std::string(split->first);
            } else if (tenant != split->first) {
                one_call = false;
                break;
            }
            keys.emplace_back(split->second);
            ++n;
        }
        master_sizes.push_back(n);
    }
    if (!one_call || at != items.size() || keys.empty()) {
        co_await as_one();
        co_return;
    }
    lm::MasterClient* m = co_await Master();
    if (!co_await HasEvictIfIdle(m)) {
        co_await as_one();
        co_return;
    }
    ++counters_.eviction_notices;
    ++counters_.if_idle_notices;
    const auto when = std::chrono::system_clock::now();
    const size_t n = keys.size();
    auto answer = co_await m->BatchEvictDiskReplicaIfIdle(
        std::move(keys), std::move(master_sizes), min_idle, tenant);
    ErrorCode result = answer ? ErrorCode::OK : answer.error();
    if (answer) {
        for (const ErrorCode code : answer->results) {
            if (code != ErrorCode::OK && code != ErrorCode::OBJECT_NOT_FOUND) {
                result = code;
                break;
            }
        }
    }
    if (result != ErrorCode::OK) {
        // The engine keeps them all, as Notice.
        ++counters_.refused_notices;
        LOG(WARNING) << "real client: the master did not take an eviction "
                        "notice of "
                     << n << " keys: " << toString(result);
        done(result, {});
        co_return;
    }
    std::vector<le::KeptGroup> kept;
    std::vector<bool> is_kept(group_sizes.size(), false);
    for (size_t g = 0; g < answer->kept_idle_ms.size(); ++g) {
        if (answer->kept_idle_ms[g] < 0) continue;
        kept.push_back(
            {.group = static_cast<uint32_t>(g),
             .idle = std::chrono::milliseconds(answer->kept_idle_ms[g])});
        is_kept[g] = true;
    }
    // What went: counted as Notice counts it.
    le::EvictionIdleSummary idle;
    uint64_t evicted = 0, kept_keys = 0;
    for (size_t i = 0; i < items.size(); ++i) {
        const bool reserved = !SplitStorageKey(items[i].key);
        if (is_kept[group_of[i]]) {
            if (!reserved) ++kept_keys;
            continue;
        }
        if (reserved) continue;
        ++evicted;
        idle.Add(items[i], when);
        if (auto s = le::IdleSeconds(items[i], when)) {
            evicted_idle_s_.Observe(uint64_t(*s));
        }
    }
    counters_.evicted_keys += evicted;
    counters_.if_idle_kept_groups += kept.size();
    counters_.if_idle_kept_keys += kept_keys;
    counters_.evicted_never_read += idle.never_read_keys;
    counters_.evicted_no_access_record += idle.no_access_record_keys;
    if (idle.known_keys > 0) {
        counters_.evicted_idle_max_s = idle.idle_max_s;
        counters_.evicted_idle_min_s = idle.idle_min_s;
    }
    done(ErrorCode::OK, std::move(kept));
}

Lazy<void> DiskTier::NoticeWithParities(std::vector<le::ObjectInfo> items,
                                        std::vector<uint32_t> group_sizes,
                                        std::vector<bool> parity,
                                        std::chrono::milliseconds min_idle,
                                        le::EvictGroupsDone done) {
    // The data groups as a notice of their own; the parity groups' stripes.
    std::vector<le::ObjectInfo> data;
    std::vector<uint32_t> data_sizes, data_group;
    std::vector<lm::EcStripeId> stripes;
    std::vector<uint32_t> parity_group;
    size_t at = 0;
    for (size_t g = 0; g < group_sizes.size(); ++g) {
        const size_t end = at + group_sizes[g];
        if (parity[g]) {
            stripes.push_back(*ec::ParityStripe(items[at].key));
            parity_group.push_back(static_cast<uint32_t>(g));
        } else {
            for (size_t i = at; i < end; ++i) {
                data.push_back(std::move(items[i]));
            }
            data_sizes.push_back(group_sizes[g]);
            data_group.push_back(static_cast<uint32_t>(g));
        }
        at = end;
    }
    struct DataAnswer {
        ErrorCode result = ErrorCode::OK;
        std::vector<le::KeptGroup> kept;
    };
    // Both at once (6, R17).
    auto data_part =
        [](DiskTier* self, std::vector<le::ObjectInfo> data,
           std::vector<uint32_t> sizes,
           std::chrono::milliseconds min_idle) -> Lazy<DataAnswer> {
        DataAnswer answer;
        if (data.empty()) co_return answer;
        co_await self->NoticeGroups(
            std::move(data), std::move(sizes), min_idle,
            [&answer](ErrorCode result, std::vector<le::KeptGroup> kept) {
                answer.result = result;
                answer.kept = std::move(kept);
            });
        co_return answer;
    };
    // Asked only while EC is on and the engine may keep some (min_idle 0:
    // none, local-engine.md 3.3); else evicted. Each stripe's idle time;
    // kIdleUnknown where the call failed.
    const bool ask = ec_->active() && min_idle.count() > 0;
    auto parity_part = [](EcAgent* ec, std::vector<lm::EcStripeId> stripes,
                          bool ask) -> Lazy<std::vector<int64_t>> {
        const size_t n = stripes.size();
        if (!ask) co_return std::vector<int64_t>(n, -1);
        auto idle = co_await ec->StripeIdle(std::move(stripes));
        // Not known: evicted, as without EC (none kept), but the degraded.
        if (!idle) co_return std::vector<int64_t>(n, kIdleUnknown);
        co_return std::move(*idle);
    };
    auto both = co_await async_simple::coro::collectAll(
        data_part(this, std::move(data), std::move(data_sizes), min_idle),
        parity_part(ec_, stripes, ask));
    DataAnswer answer = std::move(std::get<0>(both).value());
    const std::vector<int64_t> idle = std::move(std::get<1>(both).value());
    if (answer.result != ErrorCode::OK) {
        // The engine keeps them all, as Notice.
        done(answer.result, {});
        co_return;
    }
    std::vector<le::KeptGroup> kept;
    for (const auto& k : answer.kept) {
        kept.push_back({.group = data_group.at(k.group), .idle = k.idle});
    }
    std::vector<std::pair<lm::EcStripeId, std::chrono::milliseconds>> parities;
    std::vector<std::pair<lm::EcStripeId, int64_t>> degraded;
    for (size_t i = 0; i < stripes.size(); ++i) {
        // A stripe gone (-1): evicted (6).
        if (!ask || idle[i] < 0) continue;
        if (ec_->Degraded(stripes[i])) {
            // Its stripe degraded (R3): kept as if read now, whatever its
            // members' last read, for the master to have it rebuilt here
            // first (15.8); as far as the engine keeps any (min_idle > 0).
            kept.push_back({.group = parity_group[i],
                            .idle = std::chrono::milliseconds(0)});
            degraded.emplace_back(stripes[i],
                                  idle[i] == kIdleUnknown ? -1 : idle[i]);
            continue;
        }
        // Idle as long as the engine would keep, or not known: evicted.
        if (idle[i] >= min_idle.count()) continue;
        const std::chrono::milliseconds d(idle[i]);
        kept.push_back({.group = parity_group[i], .idle = d});
        parities.emplace_back(stripes[i], d);
    }
    if (!parities.empty()) ec_->ParitiesKept(parities);
    if (!degraded.empty()) ec_->DegradedKept(degraded);
    std::sort(kept.begin(), kept.end(),
              [](const le::KeptGroup& a, const le::KeptGroup& b) {
                  return a.group < b.group;
              });
    done(ErrorCode::OK, std::move(kept));
}

Lazy<void> DiskTier::Notice(std::vector<le::ObjectInfo> items,
                            le::EvictDone done) {
    ++counters_.eviction_notices;
    // How long they went unread, counted once the eviction goes ahead.
    const auto when = std::chrono::system_clock::now();
    le::EvictionIdleSummary idle;
    std::vector<int64_t> idle_s;
    idle_s.reserve(items.size());
    for (const auto& item : items) {
        if (!DiskTier::SplitStorageKey(item.key)) continue;  // reserved
        idle.Add(item, when);
        if (auto s = le::IdleSeconds(item, when)) idle_s.push_back(*s);
    }
    std::vector<std::string> now, later;
    for (auto& item : items) {
        if (registering_.count(item.key)) {
            evicted_while_registering_.insert(item.key);
            later.push_back(std::move(item.key));
        } else {
            now.push_back(std::move(item.key));
        }
    }
    // OK when the master will not route reads here: it took the notice or
    // does not have the key (local-engine.md 3.0). An error only when that
    // is not known; the engine keeps the keys and asks again later.
    const size_t n = now.size();
    const ErrorCode answer = co_await EvictOnMaster(std::move(now));
    if (answer != ErrorCode::OK) {
        // The engine keeps them all.
        for (const auto& k : later) evicted_while_registering_.erase(k);
        ++counters_.refused_notices;
        LOG(WARNING) << "real client: the master did not take an eviction "
                        "notice of "
                     << n << " keys: " << toString(answer);
    } else {
        for (int64_t s : idle_s) evicted_idle_s_.Observe(uint64_t(s));
        counters_.evicted_never_read += idle.never_read_keys;
        counters_.evicted_no_access_record += idle.no_access_record_keys;
        if (idle.known_keys > 0) {
            counters_.evicted_idle_max_s = idle.idle_max_s;
            counters_.evicted_idle_min_s = idle.idle_min_s;
        }
    }
    done(answer);
}

// -------------------------------------------------------------- rescan

void DiskTier::StartRescan() {
    rescan_running_ = true;
    rescan_requested_ = false;
    counters_.rescan_running = true;
    ++counters_.rescans;
    Spawn(Rescan());
}

Lazy<void> DiskTier::Rescan() {
    // Whether the registrations carry where the values are (EC on) is known
    // first: a rescan's keys are not registered again later.
    if (ec_) co_await ec_->WaitKnown(kEcKnownWait);
    LOG(INFO) << "real client: registering this disk's keys with the master";
    // The engine hands out batches on its thread, a few buckets each. Their
    // keys are gathered here and registered rescan_batch_keys per call, the
    // calls rescan_batch_interval apart, as 1.x does.
    struct Pending {
        std::mutex mutex;
        std::vector<le::ObjectInfo> batch;
        le::ScanNext next;
        bool has_batch = false;
        bool finished = false;
        ErrorCode result = ErrorCode::OK;
        OneShot* wake = nullptr;
    };
    auto pending = std::make_shared<Pending>();
    auto wait = [pending]() {
        auto event = std::make_unique<OneShot>();
        {
            std::lock_guard lock(pending->mutex);
            if (pending->has_batch || pending->finished) event->Set();
            pending->wake = event.get();
        }
        return event;
    };
    engine_->SubmitScan(
        [pending](std::vector<le::ObjectInfo> batch, le::ScanNext next) {
            std::lock_guard lock(pending->mutex);
            pending->batch = std::move(batch);
            pending->next = std::move(next);
            pending->has_batch = true;
            if (pending->wake) pending->wake->Set();
        },
        [pending](ErrorCode result) {
            std::lock_guard lock(pending->mutex);
            pending->finished = true;
            pending->result = result;
            if (pending->wake) pending->wake->Set();
        });
    // Gathered and not registered yet; registering from the moment they
    // are handed out, so that a notice evicting one meanwhile is sent to
    // the master after its registration (BeginRegistering).
    RescanKeys gathered;
    struct End {
        DiskTier* tier;
        RescanKeys* keys;
        ~End() { tier->EndRegistering(keys->storage_keys); }
    } end_registering{this, &gathered};
    const size_t per_call = std::max<size_t>(1, options_.rescan_batch_keys);
    bool ok = true;
    uint64_t keys = 0;
    while (true) {
        auto event = wait();
        co_await event->Wait();
        {
            std::lock_guard lock(pending->mutex);
            pending->wake = nullptr;
        }
        std::vector<le::ObjectInfo> batch;
        le::ScanNext next;
        {
            std::lock_guard lock(pending->mutex);
            if (!pending->has_batch) {
                ok = ok && pending->result == ErrorCode::OK;
                break;
            }
            batch = std::move(pending->batch);
            next = std::move(pending->next);
            pending->has_batch = false;
        }
        keys += batch.size();
        Gather(std::move(batch), gathered);
        bool go_on = !stopping_;
        while (go_on && gathered.tasks.size() >= per_call) {
            go_on = co_await RescanCall(gathered, per_call) && !stopping_;
        }
        if (!go_on) ok = false;
        next(go_on);
    }
    // The rest, fewer than one call's.
    while (ok && !stopping_ && !gathered.tasks.empty()) {
        ok = co_await RescanCall(gathered, gathered.tasks.size());
    }
    if (stopping_) ok = false;
    LOG(INFO) << "real client: rescan " << (ok ? "finished" : "stopped")
              << " after " << keys << " keys";
    if (ok) co_await SaveRegistered(true);
    rescan_running_ = false;
    counters_.rescan_running = false;
    // The master lost the disk again meanwhile.
    if (rescan_requested_ && !stopping_) StartRescan();
}

void DiskTier::Gather(std::vector<le::ObjectInfo> batch, RescanKeys& keys) {
    std::vector<std::string> registering;
    for (auto& item : batch) {
        auto split = SplitStorageKey(item.key);
        if (!split) continue;  // reserved keys
        keys.tasks.push_back({.tenant_id = std::string(split->first),
                              .key = std::string(split->second),
                              .size = static_cast<int64_t>(item.size)});
        keys.metas.push_back({.data_size = static_cast<int64_t>(item.size),
                              .transport_endpoint = options_.endpoint});
        if (ec_ && ec_->active()) {
            SetLocation(keys.metas.back(), item.bucket_id, item.offset);
        }
        registering.push_back(item.key);
        keys.storage_keys.push_back(std::move(item.key));
    }
    BeginRegistering(registering);
}

Lazy<bool> DiskTier::RescanCall(RescanKeys& keys, size_t n) {
    bool go_on = true;
    auto backoff = options_.retry_min;
    for (int attempt = 1;; ++attempt) {
        lm::MasterClient* m = co_await Master();
        auto notified = co_await m->NotifyOffloadSuccess(
            {keys.tasks.begin(), keys.tasks.begin() + n},
            {keys.metas.begin(), keys.metas.begin() + n});
        if (notified) break;
        const ErrorCode e = notified.error();
        if (Permanent(e)) {
            LOG(WARNING) << "real client: the master refused a rescan batch of "
                         << n << " keys: " << toString(e) << "; skipping it";
            break;
        }
        if (!Transient(e) || attempt == kRescanBatchAttempts) {
            // SEGMENT_NOT_FOUND: the heartbeat mounts again and asks for
            // another rescan.
            LOG(WARNING) << "real client: rescan stopped: " << toString(e);
            go_on = false;
            break;
        }
        if (!co_await sleeper_.Sleep(backoff)) {
            go_on = false;
            break;
        }
        backoff = std::min(backoff * 2, options_.retry_max);
    }
    if (!go_on) co_return false;  // End in Rescan ends them all
    counters_.rescanned_keys += n;
    // Registered (or refused for good): evictions of them go to the master
    // from now on.
    std::vector<std::string> done(keys.storage_keys.begin(),
                                  keys.storage_keys.begin() + n);
    keys.tasks.erase(keys.tasks.begin(), keys.tasks.begin() + n);
    keys.metas.erase(keys.metas.begin(), keys.metas.begin() + n);
    keys.storage_keys.erase(keys.storage_keys.begin(),
                            keys.storage_keys.begin() + n);
    EndRegistering(done);
    if (options_.rescan_batch_interval.count() > 0) {
        co_await sleeper_.Sleep(options_.rescan_batch_interval);
    }
    co_return true;
}

Lazy<void> DiskTier::SaveRegistered(bool complete) {
    const ErrorCode saved = co_await keys_->SaveDiskRegistered(complete);
    co_await ResumeOn(control_);
    if (saved != ErrorCode::OK) {
        LOG(WARNING) << "real client: cannot record the disk's registration: "
                     << toString(saved);
    }
}

// ----------------------------------------------------------- promotion

Lazy<bool> DiskTier::HasBatchPromotion(lm::MasterClient* master) {
    if (master->address() != batch_promote_address_ ||
        generation_ != batch_promote_generation_) {
        batch_promote_address_ = master->address();
        batch_promote_generation_ = generation_;
        batch_promote_ = -1;
        batch_promote_retry_ = {};
    }
    const auto now = std::chrono::steady_clock::now();
    if (batch_promote_ < 0 && now >= batch_promote_retry_ &&
        !batch_promote_address_.empty()) {
        auto probed = co_await master->ProbeBatchPromotion();
        if (probed) {
            batch_promote_ = *probed ? 1 : 0;
            LOG(INFO) << "real client: master " << batch_promote_address_
                      << (*probed ? " has" : " does not have")
                      << " BatchPromotionAllocStart; promotions use "
                      << (*probed ? "batch RPCs" : "single-key RPCs");
        } else {
            batch_promote_retry_ = now + kIfIdleProbeRetry;
        }
        counters_.batch_promotion_rpc = batch_promote_;
    }
    co_return batch_promote_ == 1;
}

Lazy<void> DiskTier::Promote(std::vector<lm::PromotionTaskItem> tasks) {
    if (tasks.empty() || stopping_) co_return;

    const size_t max_keys = std::max<size_t>(1, options_.promote_batch_keys);
    const size_t max_groups =
        std::max<size_t>(1, options_.promote_max_inflight_groups);
    size_t effective_inflight_bytes = options_.promote_max_inflight_bytes;
    if (staging_ != nullptr) {
        const size_t headroom =
            staging_->size() > staging_->reserved_bytes()
                ? staging_->size() - staging_->reserved_bytes()
                : 0;
        if (headroom > 0) {
            effective_inflight_bytes =
                std::min(effective_inflight_bytes, headroom);
        }
    }
    const size_t max_group_bytes = std::max<size_t>(
        StagingPool::kUnit, effective_inflight_bytes / max_groups);

    // Split into bounded batches so concurrent groups stay within
    // promote_max_inflight_bytes, staging low-priority headroom, and
    // promote_batch_keys.
    std::vector<std::vector<lm::PromotionTaskItem>> groups;
    size_t idx = 0;
    while (idx < tasks.size()) {
        std::vector<lm::PromotionTaskItem> group;
        size_t group_bytes = 0;
        while (idx < tasks.size() && group.size() < max_keys) {
            const uint64_t need =
                tasks[idx].size > 0
                    ? RoundUp(engine_->ReadCapacity(
                                  static_cast<uint64_t>(tasks[idx].size)),
                              StagingPool::kUnit)
                    : 0;
            if (!group.empty() && group_bytes + need > max_group_bytes) break;
            group_bytes += need;
            group.push_back(std::move(tasks[idx++]));
        }
        groups.push_back(std::move(group));
    }

    for (size_t begin = 0; begin < groups.size() && !stopping_;
         begin += max_groups) {
        lm::MasterClient* m = co_await Master();
        const bool use_batch = co_await HasBatchPromotion(m);
        const size_t end = std::min(groups.size(), begin + max_groups);
        if (end - begin == 1) {
            co_await PromoteGroup(std::move(groups[begin]), use_batch);
            continue;
        }
        std::vector<Lazy<void>> wave;
        wave.reserve(end - begin);
        for (size_t g = begin; g < end; ++g) {
            wave.push_back(PromoteGroup(std::move(groups[g]), use_batch));
        }
        co_await async_simple::coro::collectAll(std::move(wave));
    }
}

Lazy<void> DiskTier::PromoteGroup(std::vector<lm::PromotionTaskItem> group,
                                  bool use_batch) {
    if (group.empty() || stopping_) co_return;
    ++counters_.promotion_batches;

    std::vector<std::pair<std::string, std::string>> failed;
    std::vector<lm::PromotionTaskItem> valid;
    valid.reserve(group.size());
    for (auto& task : group) {
        if (task.size <= 0) {
            failed.emplace_back(std::move(task.key), std::move(task.tenant_id));
        } else {
            valid.push_back(std::move(task));
        }
    }

    struct AllocatedTask {
        lm::PromotionTaskItem task;
        uint64_t size = 0;
        lm::BufferDescriptor to;
        std::string storage_key;
        char* here = nullptr;
        bool direct = false;
        uint64_t direct_bytes = 0;
        size_t slot_bytes = 0;
        char* staged_ptr = nullptr;
        bool from_pool = false;
        std::unique_ptr<char, decltype(&::free)> owned_staging{nullptr,
                                                               &::free};
    };

    const auto local = memory_->local();
    std::vector<AllocatedTask> allocated;
    if (!valid.empty()) {
        lm::MasterClient* m = co_await Master();
        std::vector<std::string> preferred;
        if (!options_.memory_segment_name.empty() && local) {
            preferred.push_back(options_.memory_segment_name);
        }
        std::vector<tl::expected<lm::PromotionAllocStartResponse, ErrorCode>>
            allocs;
        if (use_batch) {
            allocs = co_await m->BatchPromotionAllocStart(valid, preferred);
        } else {
            allocs.reserve(valid.size());
            for (const auto& task : valid) {
                allocs.push_back(co_await m->PromotionAllocStart(
                    task.key, task.tenant_id,
                    static_cast<uint64_t>(task.size), preferred));
            }
        }

        const uint64_t align = engine_->ZeroCopyAlignment();
        allocated.reserve(valid.size());
        for (size_t i = 0; i < valid.size(); ++i) {
            const auto& task = valid[i];
            if (i >= allocs.size() || !allocs[i]) {
                failed.emplace_back(task.key, task.tenant_id);
                continue;
            }
            const lm::MemoryDescriptor* mem =
                allocs[i]->memory_descriptor.memory();
            const uint64_t size = static_cast<uint64_t>(task.size);
            if (!mem || mem->buffer_descriptor.size_ < size) {
                failed.emplace_back(task.key, task.tenant_id);
                continue;
            }
            AllocatedTask a;
            a.task = task;
            a.size = size;
            a.to = mem->buffer_descriptor;
            a.storage_key = StorageKey(task.tenant_id, task.key);
            if (local && a.to.transport_endpoint_ == local->te_endpoint) {
                a.here = local->At(a.to.buffer_address_, size);
            }
            if (a.here != nullptr) {
                if (align == 0) {
                    a.direct = true;
                    a.direct_bytes = size;
                } else {
                    const uint64_t aligned_need = RoundUp(size, align);
                    if ((reinterpret_cast<uintptr_t>(a.here) % align == 0) &&
                        a.to.size_ >= aligned_need &&
                        local->At(a.to.buffer_address_, aligned_need) !=
                            nullptr) {
                        a.direct = true;
                        a.direct_bytes = aligned_need;
                    }
                }
            }
            if (!a.direct) {
                a.slot_bytes =
                    RoundUp(engine_->ReadCapacity(size), StagingPool::kUnit);
            }
            allocated.push_back(std::move(a));
        }
    }

    size_t total_staged = 0;
    size_t staged_count = 0;
    for (const auto& a : allocated) {
        if (!a.direct) {
            total_staged += a.slot_bytes;
            ++staged_count;
        }
    }

    std::vector<StagingPool::Block> blocks;
    struct ReleaseBlocks {
        StagingPool* pool = nullptr;
        std::vector<StagingPool::Block>* blocks = nullptr;
        void Release() {
            if (!pool || !blocks) return;
            for (auto& b : *blocks) {
                if (b.ptr) pool->Free(b);
            }
            blocks->clear();
        }
        ~ReleaseBlocks() { Release(); }
    } release_blocks{staging_, &blocks};

    if (total_staged > 0 && staging_ != nullptr) {
        StagingPool::Block whole =
            staging_->TryAcquireLowPriority(total_staged);
        if (whole.ptr != nullptr) {
            blocks.push_back(whole);
            size_t offset = 0;
            for (auto& a : allocated) {
                if (a.direct) continue;
                a.staged_ptr = whole.ptr + offset;
                a.from_pool = true;
                offset += a.slot_bytes;
            }
        } else {
            // Fall back to per-task acquisition when fragmentation or transient
            // P0 traffic leaves less than the whole batch contiguous, so keys
            // that fit above the P0 reserve still make progress.
            bool any_rejected = false;
            if (staged_count > 1) {
                for (auto& a : allocated) {
                    if (a.direct) continue;
                    StagingPool::Block b =
                        staging_->TryAcquireLowPriority(a.slot_bytes);
                    if (b.ptr != nullptr) {
                        blocks.push_back(b);
                        a.staged_ptr = b.ptr;
                        a.from_pool = true;
                    } else {
                        any_rejected = true;
                    }
                }
            } else {
                any_rejected = true;
            }
            if (any_rejected) ++counters_.promotion_staging_rejects;
        }
    }

    std::vector<le::GetItem> items;
    std::vector<size_t> item_to_alloc;
    items.reserve(allocated.size());
    item_to_alloc.reserve(allocated.size());
    for (size_t i = 0; i < allocated.size(); ++i) {
        auto& a = allocated[i];
        if (a.direct) {
            items.push_back({.key = a.storage_key,
                             .dest = le::Slice{a.here, a.direct_bytes}});
            item_to_alloc.push_back(i);
            continue;
        }
        if (staging_ != nullptr) {
            if (a.staged_ptr == nullptr) {
                failed.emplace_back(a.task.key, a.task.tenant_id);
                continue;
            }
        } else {
            a.owned_staging.reset(static_cast<char*>(
                ::aligned_alloc(StagingPool::kUnit, a.slot_bytes)));
            if (!a.owned_staging) {
                failed.emplace_back(a.task.key, a.task.tenant_id);
                continue;
            }
            a.staged_ptr = a.owned_staging.get();
        }
        items.push_back({.key = a.storage_key,
                         .dest = le::Slice{a.staged_ptr, a.slot_bytes}});
        item_to_alloc.push_back(i);
    }

    std::vector<size_t> succeeded;
    if (!items.empty()) {
        auto got = co_await le::GetItems(*engine_, std::move(items),
                                         options_.promote_priority);
        co_await ResumeOn(control_);

        struct RemoteGroup {
            std::vector<size_t> alloc_indices;
            std::vector<DataPath::Move> moves;
            std::vector<char*> fallback_srcs;
            bool use_pool = false;
        };
        std::map<std::string, RemoteGroup> remote_by_endpoint;
        std::vector<std::function<void()>> local_copies;

        for (size_t k = 0; k < got.size(); ++k) {
            auto& a = allocated[item_to_alloc[k]];
            if (got[k].result != ErrorCode::OK || got[k].value.size != a.size) {
                failed.emplace_back(a.task.key, a.task.tenant_id);
                continue;
            }
            char* src = static_cast<char*>(got[k].value.ptr);
            if (a.here != nullptr) {
                if (a.direct) {
                    if (src != a.here) {
                        local_copies.push_back([dst = a.here, src, n = a.size] {
                            std::memmove(dst, src, n);
                        });
                    }
                } else {
                    local_copies.push_back([dst = a.here, src, n = a.size] {
                        std::memcpy(dst, src, n);
                    });
                }
                succeeded.push_back(item_to_alloc[k]);
            } else {
                auto& rg = remote_by_endpoint[a.to.transport_endpoint_];
                rg.use_pool = a.from_pool;
                rg.alloc_indices.push_back(item_to_alloc[k]);
                rg.moves.push_back({.local = src,
                                    .remote = a.to.buffer_address_,
                                    .length = a.size});
                rg.fallback_srcs.push_back(src);
            }
        }

        if (!local_copies.empty()) {
            if (workers_) {
                co_await workers_->RunAll(std::move(local_copies));
                co_await ResumeOn(control_);
            } else {
                for (auto& fn : local_copies) fn();
            }
        }

        if (!remote_by_endpoint.empty()) {
            std::vector<std::string> pool_endpoints;
            std::vector<Lazy<ErrorCode>> pool_transfers;
            for (auto& [ep, rg] : remote_by_endpoint) {
                if (rg.use_pool) {
                    pool_endpoints.push_back(ep);
                    pool_transfers.push_back(data_->RemoteTransfer(
                        /*write=*/true, ep, std::move(rg.moves)));
                }
            }
            if (!pool_transfers.empty()) {
                auto results = co_await async_simple::coro::collectAll(
                    std::move(pool_transfers));
                co_await ResumeOn(control_);
                for (size_t e = 0; e < pool_endpoints.size(); ++e) {
                    const ErrorCode rc = results[e].value();
                    const auto& indices =
                        remote_by_endpoint[pool_endpoints[e]].alloc_indices;
                    if (rc == ErrorCode::OK) {
                        succeeded.insert(succeeded.end(), indices.begin(),
                                         indices.end());
                    } else {
                        for (size_t idx : indices) {
                            failed.emplace_back(allocated[idx].task.key,
                                                allocated[idx].task.tenant_id);
                        }
                    }
                }
            }
            for (auto& [ep, rg] : remote_by_endpoint) {
                if (rg.use_pool) continue;
                (void)ep;
                for (size_t j = 0; j < rg.alloc_indices.size(); ++j) {
                    const size_t idx = rg.alloc_indices[j];
                    const ErrorCode rc = co_await data_->WriteReplica(
                        allocated[idx].to, rg.fallback_srcs[j],
                        allocated[idx].size);
                    co_await ResumeOn(control_);
                    if (rc == ErrorCode::OK) {
                        succeeded.push_back(idx);
                    } else {
                        failed.emplace_back(allocated[idx].task.key,
                                            allocated[idx].task.tenant_id);
                    }
                }
            }
        }
    }

    // Return staging capacity before control-plane commit/rollback RPCs.
    release_blocks.Release();

    if (!succeeded.empty()) {
        lm::MasterClient* m = co_await Master();
        std::vector<std::string> ok_keys;
        std::vector<std::string> ok_tenants;
        ok_keys.reserve(succeeded.size());
        ok_tenants.reserve(succeeded.size());
        for (size_t idx : succeeded) {
            ok_keys.push_back(allocated[idx].task.key);
            ok_tenants.push_back(allocated[idx].task.tenant_id);
        }
        std::vector<tl::expected<void, ErrorCode>> committed;
        if (use_batch) {
            committed = co_await m->BatchNotifyPromotionSuccess(ok_keys,
                                                                ok_tenants);
        } else {
            committed.reserve(succeeded.size());
            for (size_t k = 0; k < succeeded.size(); ++k) {
                committed.push_back(co_await m->NotifyPromotionSuccess(
                    ok_keys[k], ok_tenants[k]));
            }
        }
        for (size_t k = 0; k < succeeded.size(); ++k) {
            if (k < committed.size() && committed[k]) {
                ++counters_.promotions;
                counters_.promotion_bytes += allocated[succeeded[k]].size;
            } else {
                const ErrorCode err = k < committed.size()
                                          ? committed[k].error()
                                          : ErrorCode::RPC_FAIL;
                LOG(WARNING) << "real client: NotifyPromotionSuccess for "
                             << ok_keys[k] << " failed: " << toString(err);
                failed.emplace_back(ok_keys[k], ok_tenants[k]);
            }
        }
    }

    if (!failed.empty()) {
        // Re-acquire Master() in case commit dropped the connection so rollback
        // reconnects and releases PROCESSING replicas / tenant quota promptly.
        lm::MasterClient* m = co_await Master();
        counters_.promotion_failures += failed.size();
        std::vector<std::string> fail_keys;
        std::vector<std::string> fail_tenants;
        fail_keys.reserve(failed.size());
        fail_tenants.reserve(failed.size());
        for (auto& [k, t] : failed) {
            fail_keys.push_back(std::move(k));
            fail_tenants.push_back(std::move(t));
        }
        if (use_batch) {
            co_await m->BatchNotifyPromotionFailure(std::move(fail_keys),
                                                    std::move(fail_tenants));
        } else {
            for (size_t k = 0; k < fail_keys.size(); ++k) {
                co_await m->NotifyPromotionFailure(fail_keys[k],
                                                   fail_tenants[k]);
            }
        }
    }
}

DiskTier::Stats DiskTier::GetStats() const {
    return Stats{
        .registered = counters_.registered.load(),
        .mounts = counters_.mounts.load(),
        .heartbeats = counters_.heartbeats.load(),
        .heartbeat_failures = counters_.heartbeat_failures.load(),
        .offload_tasks = counters_.offload_tasks.load(),
        .offloaded = counters_.offloaded.load(),
        .offloaded_bytes = counters_.offloaded_bytes.load(),
        .offload_failures = counters_.offload_failures.load(),
        .eviction_notices = counters_.eviction_notices.load(),
        .evicted_keys = counters_.evicted_keys.load(),
        .refused_notices = counters_.refused_notices.load(),
        .late_evictions = counters_.late_evictions.load(),
        .rescans = counters_.rescans.load(),
        .rescanned_keys = counters_.rescanned_keys.load(),
        .rescan_running = counters_.rescan_running.load(),
        .remove_alls = counters_.remove_alls.load(),
        .promotions = counters_.promotions.load(),
        .promotion_failures = counters_.promotion_failures.load(),
        .promotion_batches = counters_.promotion_batches.load(),
        .promotion_bytes = counters_.promotion_bytes.load(),
        .promotion_staging_rejects = counters_.promotion_staging_rejects.load(),
        .batch_promotion_rpc = counters_.batch_promotion_rpc.load(),
        .evicted_never_read = counters_.evicted_never_read.load(),
        .evicted_no_access_record = counters_.evicted_no_access_record.load(),
        .evicted_idle_max_s = counters_.evicted_idle_max_s.load(),
        .evicted_idle_min_s = counters_.evicted_idle_min_s.load(),
        .evict_if_idle = counters_.evict_if_idle.load(),
        .if_idle_notices = counters_.if_idle_notices.load(),
        .if_idle_kept_groups = counters_.if_idle_kept_groups.load(),
        .if_idle_kept_keys = counters_.if_idle_kept_keys.load()};
}

}  // namespace mooncake::v2::real_client
