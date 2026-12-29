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

// Manual benchmark of a Simple HA full checkpoint sync between two
// MasterServices in one process (design note 03, checkpoint fetched
// concurrently): a leader holding N objects, and a standby whose hot store
// merges them. Not a ctest; build with
//   ninja simple_ha_checkpoint_bench
// and run
//   simple_ha_checkpoint_bench --objects=1000000 --workers=1,4,8 \
//       [--segments=16] [--serve_threads=8] [--segment_workers=4] [--seed=1]
// --segment_workers=0 measures fixed shard owners with direct allocator calls.
// The same benchmark source also builds on d754a857: use --segment_workers=0
// there for the resident FIFO baseline. Use identical flags for paired runs.
// --stale_objects=N adds N objects to the warmup checkpoint, then deletes
// them on the leader before measuring the next sync's residual cleanup.
// It reports the objects per second of each worker count. --residual merges
// into a standby that already holds every object (a retried sync).

#include <boost/functional/hash.hpp>
#include <gflags/gflags.h>
#include <glog/logging.h>
#include <sys/resource.h>

#include <algorithm>
#include <charconv>
#include <chrono>
#include <cstdio>
#include <future>
#include <limits>
#include <memory>
#include <sstream>
#include <string>
#include <vector>

#include "ha/simple_ha/simple_ha_checkpoint_fetcher.h"
#include "ha/simple_ha/simple_ha_checkpoint_serve_pool.h"
#include "ha/simple_ha/simple_ha_metrics.h"
#include "ha/simple_ha/simple_ha_wal_codec.h"
#include "master_service.h"
#include "random.h"
#include "types.h"

DEFINE_uint64(objects, 1000000, "objects the leader holds");
DEFINE_string(workers, "1,4,8", "comma-separated worker counts to measure");
DEFINE_uint32(serve_threads, 8, "leader checkpoint serialize threads");
DEFINE_bool(residual, false,
            "merge into a standby that already holds every object");
DEFINE_uint32(segment_workers, 2,
              "checkpoint segment workers; 0 benchmarks direct placement");
DEFINE_uint32(
    hot_segment_percent, 0,
    "percent of objects placed on segment 0; 0 uses uniform placement");
DEFINE_uint64(seed, 1, "seed for reproducible segment and client UUIDs");
DEFINE_uint64(stale_objects, 0,
              "additional standby-only records to clean in a warmed sync");
DEFINE_uint32(segments, 16,
              "segments the objects spread over (a client mounts one or more; "
              "each has its own allocator lock)");

namespace mooncake {
namespace {

constexpr uint64_t kObjectSize = 1024;

ha::simple_ha::CheckpointFetchChunk ToChunk(
    const SimpleHACheckpointChunkResponse& response) {
    ha::simple_ha::CheckpointFetchChunk chunk;
    chunk.status =
        static_cast<ha::simple_ha::CheckpointStatus>(response.status);
    chunk.checkpoint_id = response.checkpoint_id;
    chunk.incarnation = response.incarnation;
    chunk.data = response.data;
    chunk.next_offset = response.next_offset;
    chunk.total_size = response.total_size;
    chunk.done = response.done;
    return chunk;
}

// Keep the harness identical when compiling against the FIFO baseline.
template <typename Config>
void SetShardPoolSize(Config& config, uint32_t workers) {
    if constexpr (requires { config.simple_ha_checkpoint_shard_worker_num; }) {
        config.simple_ha_checkpoint_shard_worker_num = workers;
    } else {
        config.simple_ha_checkpoint_sync_worker_num = workers;
    }
}

template <typename Config>
void SetSegmentPoolSize(Config& config) {
    if constexpr (requires {
                      config.simple_ha_checkpoint_segment_worker_num;
                  }) {
        config.simple_ha_checkpoint_segment_worker_num =
            std::max<uint32_t>(FLAGS_segment_workers, 1);
    }
}

template <typename Options, typename Service>
const char* ConfigurePools(Options& options, Service& standby) {
    options.pool = standby.GetSimpleHAStandbyPool();
    options.workers = options.pool->threads();
    if constexpr (requires {
                      options.segment_pool = standby.GetSimpleHASegmentPool();
                  }) {
        if (FLAGS_segment_workers > 0) {
            options.segment_pool = standby.GetSimpleHASegmentPool();
            return "full-mesh";
        }
        return "fixed-shard";
    }
    return "fifo";
}

// Compile the paired harness on the FIFO baseline, which has no segment pool.
template <typename Options>
void MeasureOwners(const Options& options, bool start) {
    if constexpr (requires { options.segment_pool->GetOwnerStats(); }) {
        if (!options.segment_pool) return;
        if (start) {
            options.segment_pool->StartOwnerMeasurement();
            return;
        }
        const auto stats = options.segment_pool->GetOwnerStats();
        for (size_t i = 0; i < stats.size(); ++i) {
            const auto& s = stats[i];
            std::printf(
                "  segment owner %zu: %zu operations, %zu batches, "
                "mean queue wait %.2f us, peak queued commands %zu bytes\n",
                i, s.operations, s.batches,
                s.queue_wait.count() /
                    (1000.0 * std::max<size_t>(1, s.batches)),
                s.peak_queued_bytes);
        }
    }
}

ha::simple_ha::CheckpointSyncResult Sync(
    MasterService& leader, ha::simple_ha::LocalCheckpoint& target,
    const ha::simple_ha::CheckpointFetchOptions& options) {
    auto begin_fn = [&]()
        -> tl::expected<ha::simple_ha::CheckpointFetchBegin, std::string> {
        auto begin = leader.BeginCheckpoint();
        if (!begin) {
            return tl::make_unexpected(std::string("BeginCheckpoint failed"));
        }
        ha::simple_ha::CheckpointFetchBegin result;
        result.status =
            static_cast<ha::simple_ha::CheckpointStatus>(begin->status);
        result.checkpoint_id = begin->checkpoint_id;
        result.incarnation = begin->incarnation;
        result.base_seq = begin->base_seq;
        result.tenants = begin->tenants;
        result.shard_count = begin->shard_count;
        auto segments = ha::simple_ha::DecodeSegmentRecords(begin->segments);
        if (!segments) {
            return tl::make_unexpected(segments.error());
        }
        result.segments = std::move(*segments);
        return result;
    };
    // Through the leader's serialize threads, as the RPC handler does.
    auto chunk_fn = [&](const ha::simple_ha::IncarnationId& session_id,
                        const std::string& checkpoint_id, uint32_t tenant_index,
                        uint32_t shard_index, uint64_t offset,
                        uint32_t max_bytes)
        -> tl::expected<ha::simple_ha::CheckpointFetchChunk, std::string> {
        if (!options.pool->OnPoolThread()) {
            return tl::make_unexpected(std::string("not on standby worker"));
        }
        SimpleHACheckpointChunkRequest request;
        request.session_id = session_id;
        request.checkpoint_id = checkpoint_id;
        request.tenant_index = tenant_index;
        request.shard_index = shard_index;
        request.offset = offset;
        request.max_bytes = max_bytes;
        std::promise<tl::expected<SimpleHACheckpointChunkResponse, ErrorCode>>
            promise;
        auto answered = promise.get_future();
        leader.CheckpointChunkAsync(
            request,
            [&promise](
                tl::expected<SimpleHACheckpointChunkResponse, ErrorCode> r) {
                promise.set_value(std::move(r));
            });
        auto response = answered.get();
        if (!response) {
            return tl::make_unexpected(std::string("CheckpointChunk failed"));
        }
        return ToChunk(*response);
    };
    ha::simple_ha::SimpleHACheckpointFetcher fetcher(
        target, begin_fn, chunk_fn, [](ha::simple_ha::WalSeq) { return true; },
        options);
    return fetcher.Sync();
}

std::vector<uint32_t> ParseWorkers(const std::string& list) {
    std::vector<uint32_t> workers;
    std::stringstream stream(list);
    std::string item;
    while (std::getline(stream, item, ',')) {
        uint32_t count = 0;
        const char* end = item.data() + item.size();
        const auto parsed = std::from_chars(item.data(), end, count);
        if (parsed.ec != std::errc{} || parsed.ptr != end || count == 0 ||
            count > ha::simple_ha::kMaxCheckpointSyncWorkers) {
            return {};
        }
        workers.push_back(count);
    }
    return workers;
}

int Run() {
    const auto workers_to_measure = ParseWorkers(FLAGS_workers);
    constexpr auto max_workers = ha::simple_ha::kMaxCheckpointSyncWorkers;
    constexpr uint64_t max_objects =
        std::numeric_limits<uint64_t>::max() / (2 * kObjectSize);
    if (FLAGS_objects == 0 || FLAGS_objects > max_objects ||
        FLAGS_stale_objects > max_objects - FLAGS_objects ||
        FLAGS_segments == 0 || FLAGS_hot_segment_percent > 100 ||
        workers_to_measure.empty() || FLAGS_serve_threads == 0 ||
        FLAGS_serve_threads > max_workers ||
        FLAGS_segment_workers > max_workers) {
        std::fprintf(stderr, "invalid object, segment or worker count\n");
        return 1;
    }
    const uint32_t segment_count = FLAGS_segments;
    const auto segment_for = [segment_count](uint64_t object) -> size_t {
        if (FLAGS_hot_segment_percent == 0 || segment_count == 1) {
            return object % segment_count;
        }
        if (object % 100 < FLAGS_hot_segment_percent) return 0;
        // Count only the non-hot objects before choosing their round-robin
        // segment, so the tail stays evenly distributed.
        const auto cold = object / 100 * (100 - FLAGS_hot_segment_percent) +
                          object % 100 - FLAGS_hot_segment_percent;
        return 1 + cold % (segment_count - 1);
    };
    std::vector<uint64_t> segment_objects(segment_count);
    for (uint64_t i = 0; i < FLAGS_objects + FLAGS_stale_objects; ++i) {
        ++segment_objects[segment_for(i)];
    }
    auto leader_config = MasterServiceConfig::builder()
                             .set_enable_simple_ha(true)
                             .set_simple_ha_wal_slots(1 << 20)
                             .set_simple_ha_incarnation("bench-incarnation")
                             .set_client_live_ttl_sec(3600)
                             .build();
    SetShardPoolSize(leader_config, FLAGS_serve_threads);
    MasterService leader(leader_config);
    RandomEngine engine(FLAGS_seed);
    const auto uuid = [&engine]() -> UUID {
        return {randomUniform<uint64_t>(0, UINT64_MAX, engine),
                randomUniform<uint64_t>(0, UINT64_MAX, engine)};
    };
    std::vector<std::pair<Segment, UUID>> mounted;
    uintptr_t next_base = 0x100000000;
    for (uint32_t index = 0; index < segment_count; ++index) {
        Segment segment;
        segment.id = uuid();
        segment.name = "bench-segment-" + std::to_string(index);
        segment.base = next_base;
        segment.size = std::max<uint64_t>(
            segment_objects[index] * kObjectSize * 2, 64ull << 20);
        next_base += segment.size + (1ull << 30);
        segment.te_endpoint = "bench-endpoint-" + std::to_string(index);
        const UUID client_id = uuid();
        if (!leader.MountSegment(segment, client_id)) {
            std::fprintf(stderr, "mount failed\n");
            return 1;
        }
        mounted.emplace_back(segment, client_id);
    }
    if (FLAGS_segment_workers) {
        std::vector<uint32_t> owner_segments(FLAGS_segment_workers);
        std::vector<uint64_t> owner_replicas(FLAGS_segment_workers);
        for (uint64_t i = 0; i < FLAGS_objects; ++i) {
            const UUID& id = mounted[segment_for(i)].first.id;
            ++owner_replicas[boost::hash<UUID>{}(id) % FLAGS_segment_workers];
        }
        for (const auto& mount : mounted) {
            ++owner_segments[boost::hash<UUID>{}(mount.first.id) %
                             FLAGS_segment_workers];
        }
        for (uint32_t owner = 0; owner < FLAGS_segment_workers; ++owner) {
            std::printf("owner=%u segments=%u input_replicas=%llu\n", owner,
                        owner_segments[owner],
                        static_cast<unsigned long long>(owner_replicas[owner]));
        }
    }
    const auto put_started = std::chrono::steady_clock::now();
    const auto put_object = [&](uint64_t i) {
        const auto& [segment, client_id] = mounted[segment_for(i)];
        ReplicateConfig config;
        config.replica_num = 1;
        config.preferred_segments = {segment.name};
        const std::string key = "bench-key-" + std::to_string(i);
        if (!leader.PutStart(client_id, key, TenantId::Default(), kObjectSize,
                             config) ||
            !leader.PutEnd(client_id, key, TenantId::Default(),
                           ReplicaType::MEMORY)) {
            std::fprintf(stderr, "put %s failed\n", key.c_str());
            return false;
        }
        return true;
    };
    for (uint64_t i = 0; i < FLAGS_objects; ++i) {
        if (!put_object(i)) return 1;
    }
    std::printf("leader holds %lu objects on %u segments (filled in %.1f s)\n",
                static_cast<unsigned long>(FLAGS_objects), segment_count,
                std::chrono::duration<double>(std::chrono::steady_clock::now() -
                                              put_started)
                    .count());

    for (const uint32_t workers : workers_to_measure) {
        auto config = MasterServiceConfig::builder()
                          .set_enable_simple_ha(true)
                          .set_simple_ha_wal_slots(1024)
                          .set_client_live_ttl_sec(3600)
                          .build();
        SetShardPoolSize(config, workers);
        SetSegmentPoolSize(config);
        MasterService standby(config);
        auto checkpoint = standby.GetSimpleHALocalCheckpoint();
        ha::simple_ha::CheckpointFetchOptions options;
        const std::string mode = ConfigurePools(options, standby);
        if (options.workers != workers ||
            (mode == "fifo" && FLAGS_segment_workers)) {
            std::fprintf(stderr,
                         "worker pool configuration mismatch; FIFO "
                         "baseline requires --segment_workers=0\n");
            return 1;
        }
        options.max_chunk_bytes = ha::simple_ha::kCheckpointShardPageBytes;
        options.base_check_interval = std::chrono::milliseconds(0);
        if (FLAGS_residual || FLAGS_stale_objects) {
            for (uint64_t i = 0; i < FLAGS_stale_objects; ++i) {
                if (!put_object(FLAGS_objects + i)) return 1;
            }
            const auto first = Sync(leader, *checkpoint, options);
            if (first.status != ha::simple_ha::CheckpointSyncStatus::kOk) {
                std::fprintf(stderr, "first sync failed: %s\n",
                             first.error.c_str());
                return 1;
            }
            for (uint64_t i = 0; i < FLAGS_stale_objects; ++i) {
                const auto key =
                    "bench-key-" + std::to_string(FLAGS_objects + i);
                if (!leader.Remove(key, TenantId::Default(), true)) {
                    std::fprintf(stderr, "remove %s failed\n", key.c_str());
                    return 1;
                }
            }
        }
        // The stage-time counters are process wide: read them around the
        // measured sync.
        auto& metrics = ha::simple_ha::SimpleHAMetrics::instance();
        const int64_t fetch_before = metrics.checkpoint_fetch_us_total.value();
        const int64_t decode_before =
            metrics.checkpoint_decode_us_total.value();
        const int64_t merge_before = metrics.checkpoint_merge_us_total.value();
        const int64_t serialize_before =
            metrics.checkpoint_serialize_us_total.value();
        rusage usage_before{}, usage_after{};
        if (getrusage(RUSAGE_SELF, &usage_before) != 0) return 1;
        MeasureOwners(options, true);
        const auto started = std::chrono::steady_clock::now();
        const auto result = Sync(leader, *checkpoint, options);
        const double seconds = std::chrono::duration<double>(
                                   std::chrono::steady_clock::now() - started)
                                   .count();
        if (getrusage(RUSAGE_SELF, &usage_after) != 0) return 1;
        if (result.status != ha::simple_ha::CheckpointSyncStatus::kOk) {
            std::fprintf(stderr, "sync failed: %s\n", result.error.c_str());
            return 1;
        }
        if (result.objects != FLAGS_objects ||
            checkpoint->ObjectCount() != FLAGS_objects) {
            std::fprintf(stderr, "unexpected object count after sync\n");
            return 1;
        }
        std::printf(
            "mode=%s shard_workers=%u segment_workers=%u seed=%llu "
            "stale_objects=%llu %s objects=%zu bytes=%.1f MB  %.2f s  %.0f "
            "obj/s  "
            "(1e8 -> %.0f s)\n",
            mode.c_str(), workers, FLAGS_segment_workers,
            static_cast<unsigned long long>(FLAGS_seed),
            static_cast<unsigned long long>(FLAGS_stale_objects),
            FLAGS_residual || FLAGS_stale_objects ? "warm" : "empty",
            result.objects, static_cast<double>(result.bytes) / 1e6, seconds,
            static_cast<double>(result.objects) / seconds,
            1e8 * seconds / static_cast<double>(result.objects));
        const auto cpu_usec = [](const rusage& usage) {
            return (usage.ru_utime.tv_sec + usage.ru_stime.tv_sec) * 1e6 +
                   usage.ru_utime.tv_usec + usage.ru_stime.tv_usec;
        };
        // Linux ru_maxrss includes setup and any earlier worker-count runs.
        // Use a fresh process per case when comparing peak resident memory.
        std::printf(
            "  CPU s/million objects: %.2f, process peak RSS: %.1f MiB\n",
            (cpu_usec(usage_after) - cpu_usec(usage_before)) /
                static_cast<double>(result.objects),
            static_cast<double>(usage_after.ru_maxrss) / 1024.0);
        MeasureOwners(options, false);
        // Per object, summed over threads: what one object costs each stage.
        const auto per_object = [&](int64_t after, int64_t before) {
            return static_cast<double>(after - before) /
                   static_cast<double>(std::max<size_t>(result.objects, 1));
        };
        std::printf(
            "  stage us/object: leader serialize %.2f, standby fetch wait "
            "%.2f, decode %.2f, merge %.2f; serial finish %ld ms\n",
            per_object(metrics.checkpoint_serialize_us_total.value(),
                       serialize_before),
            per_object(metrics.checkpoint_fetch_us_total.value(), fetch_before),
            per_object(metrics.checkpoint_decode_us_total.value(),
                       decode_before),
            per_object(metrics.checkpoint_merge_us_total.value(), merge_before),
            static_cast<long>(metrics.checkpoint_last_finish_ms.value()));
    }
    return 0;
}

}  // namespace
}  // namespace mooncake

int main(int argc, char** argv) {
    gflags::ParseCommandLineFlags(&argc, &argv, true);
    google::InitGoogleLogging(argv[0]);
    FLAGS_minloglevel = 2;
    return mooncake::Run();
}
