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

// Manual benchmark of how fast a Simple HA standby drains a WAL backlog:
// the leader holds a backlog of N entries in its ring, and the standby pulls
// and applies it batch by batch, the way SimpleHAStandbyPuller does. Not a
// ctest; build with
//   ninja simple_ha_wal_drain_bench
// and run
//   simple_ha_wal_drain_bench --backlog=1000000 [--preload=2000000]
//       [--batch=131072] [--segments=16] [--del_ratio=0.0] [--unmount]
//       [--standby_workers=8] [--serial_replay] [--pipeline]
//       [--remote_leader]
// It times each stage per batch: leader PullWal (ring read + encode), standby
// decode, and ApplyWalBatch, and reports entries per second. With --pipeline
// the backlog is drained by SimpleHAStandbyPuller itself, which pulls and
// decodes the next batch while one is applied; it reports the drain time and
// the pull thread's share (the apply stage is the rest). --remote_leader
// encodes the leader's answers before the drain: in one process the leader's
// encoding competes with the standby for the CPUs, unlike a leader on its own
// host. The RPC itself
// is not included; the encoded bytes are reported so the wire time can be
// estimated for a given link. With --unmount the leader then unmounts one
// segment and the standby applies the single UNMOUNT, whose replica sweep
// scans every object. Measure a RelWithDebInfo or Release build: a Debug
// build understates the throughput several times.

#include <gflags/gflags.h>
#include <glog/logging.h>

#include <algorithm>
#include <chrono>
#include <cstdio>
#include <future>
#include <map>
#include <memory>
#include <string>
#include <thread>
#include <vector>

#include "ha/simple_ha/simple_ha_checkpoint_fetcher.h"
#include "ha/simple_ha/simple_ha_metrics.h"
#include "ha/simple_ha/simple_ha_standby_puller.h"
#include "ha/simple_ha/simple_ha_wal_applier.h"
#include "ha/simple_ha/simple_ha_wal_codec.h"
#include "master_service.h"
#include "types.h"

DEFINE_uint64(backlog, 2000000, "WAL entries written after the sync");
DEFINE_uint64(preload, 1000000,
              "objects the leader holds before the standby syncs");
DEFINE_uint64(batch, 131072,
              "max entries per pull (the standby's "
              "simple_ha_pull_max_entries); the leader caps it at "
              "kPullWalBatchEntriesLimit");
DEFINE_uint32(segments, 16, "segments the objects spread over");
DEFINE_double(del_ratio, 0.0,
              "share of backlog entries that delete a preloaded object");
DEFINE_uint32(standby_workers, 8,
              "the standby's worker pool, which applies a batch's shards at "
              "once and sweeps an UNMOUNT's");
DEFINE_bool(serial_replay, false,
            "replay on the puller thread alone, without the worker pool");
DEFINE_bool(pipeline, false,
            "drain with SimpleHAStandbyPuller, which overlaps pulling and "
            "decoding the next batch with applying one");
DEFINE_bool(remote_leader, false,
            "with --pipeline: encode the leader's answers before the drain, "
            "as a leader on another host does, so the pull thread only "
            "decodes");
DEFINE_bool(unmount, false,
            "after the drain, unmount one segment and time the standby "
            "applying the UNMOUNT");

namespace mooncake {
namespace {

namespace sha = ha::simple_ha;
using Clock = std::chrono::steady_clock;

constexpr uint64_t kObjectSize = 1024;

double Seconds(Clock::duration d) {
    return std::chrono::duration<double>(d).count();
}

sha::CheckpointFetchChunk ToChunk(
    const SimpleHACheckpointChunkResponse& response) {
    sha::CheckpointFetchChunk chunk;
    chunk.status = static_cast<sha::CheckpointStatus>(response.status);
    chunk.checkpoint_id = response.checkpoint_id;
    chunk.incarnation = response.incarnation;
    chunk.data = response.data;
    chunk.next_offset = response.next_offset;
    chunk.total_size = response.total_size;
    chunk.done = response.done;
    return chunk;
}

// Full checkpoint sync, as in simple_ha_checkpoint_bench, so the standby
// starts from the leader's state with a completed merge.
sha::CheckpointSyncResult Sync(MasterService& leader,
                               sha::LocalCheckpoint& target) {
    auto begin_fn =
        [&]() -> tl::expected<sha::CheckpointFetchBegin, std::string> {
        auto begin = leader.BeginCheckpoint();
        if (!begin) {
            return tl::make_unexpected(std::string("BeginCheckpoint failed"));
        }
        sha::CheckpointFetchBegin result;
        result.status = static_cast<sha::CheckpointStatus>(begin->status);
        result.checkpoint_id = begin->checkpoint_id;
        result.incarnation = begin->incarnation;
        result.base_seq = begin->base_seq;
        result.tenants = begin->tenants;
        result.shard_count = begin->shard_count;
        auto segments = sha::DecodeSegmentRecords(begin->segments);
        if (!segments) {
            return tl::make_unexpected(segments.error());
        }
        result.segments = std::move(*segments);
        return result;
    };
    auto chunk_fn = [&](const sha::IncarnationId& session_id,
                        const std::string& checkpoint_id, uint32_t tenant_index,
                        uint32_t shard_index, uint64_t offset,
                        uint32_t max_bytes)
        -> tl::expected<sha::CheckpointFetchChunk, std::string> {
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
    sha::CheckpointFetchOptions options;
    options.workers = 8;
    options.max_chunk_bytes = sha::kCheckpointShardPageBytes;
    options.base_check_interval = std::chrono::milliseconds(0);
    sha::SimpleHACheckpointFetcher fetcher(
        target, begin_fn, chunk_fn, [](sha::WalSeq) { return true; }, options);
    return fetcher.Sync();
}

struct Mounted {
    Segment segment;
    UUID client_id;
};

bool Put(MasterService& leader, const Mounted& m, const std::string& key) {
    ReplicateConfig config;
    config.replica_num = 1;
    config.preferred_segments = {m.segment.name};
    return leader.PutStart(m.client_id, key, TenantId::Default(), kObjectSize,
                           config) &&
           leader.PutEnd(m.client_id, key, TenantId::Default(),
                         ReplicaType::MEMORY);
}

struct DrainStats {
    double pull_s = 0, decode_s = 0, apply_s = 0, total_s = 0;
    // --pipeline: the pull thread's time as simple_ha_wal_pull_us_total has it.
    double counted_pull_s = 0;
    uint64_t entries = 0, bytes = 0, batches = 0;
    sha::WalSeq last_seq = 0;
};

// Drains the leader's WAL the way the puller does: pull from applied+1,
// decode, apply, until the leader answers caught up.
bool Drain(MasterService& leader, sha::LocalCheckpoint& checkpoint,
           const sha::IncarnationId& session, DrainStats& stats) {
    const auto started = Clock::now();
    for (;;) {
        const sha::WalSeq from = checkpoint.applied_seq() + 1;
        const auto t0 = Clock::now();
        auto pulled =
            leader.PullWal(session, from, static_cast<uint32_t>(FLAGS_batch));
        const auto t1 = Clock::now();
        if (!pulled) {
            std::fprintf(stderr, "PullWal failed: %s\n",
                         toString(pulled.error()).c_str());
            return false;
        }
        const auto status =
            static_cast<sha::SimpleHAPullStatus>(pulled->status);
        if (status == sha::SimpleHAPullStatus::kCaughtUp) {
            stats.last_seq = pulled->last_seq;
            break;
        }
        if (status != sha::SimpleHAPullStatus::kOk) {
            std::fprintf(stderr, "PullWal status %u\n",
                         static_cast<unsigned>(pulled->status));
            return false;
        }
        std::vector<sha::WalEntry> batch;
        batch.reserve(pulled->entries.size());
        for (const auto& encoded : pulled->entries) {
            stats.bytes += encoded.size();
            auto entry = sha::DecodeWalEntry(encoded);
            if (!entry) {
                std::fprintf(stderr, "decode failed: %s\n",
                             entry.error().c_str());
                return false;
            }
            batch.push_back(std::move(*entry));
        }
        const size_t batch_size = batch.size();
        const auto t2 = Clock::now();
        auto applied = sha::ApplyWalBatch(checkpoint, std::move(batch));
        const auto t3 = Clock::now();
        if (!applied.success) {
            std::fprintf(stderr, "apply failed: %s\n", applied.error.c_str());
            return false;
        }
        stats.pull_s += Seconds(t1 - t0);
        stats.decode_s += Seconds(t2 - t1);
        stats.apply_s += Seconds(t3 - t2);
        stats.entries += batch_size;
        ++stats.batches;
    }
    stats.total_s = Seconds(Clock::now() - started);
    return true;
}

// Drains the backlog with the standby's own puller: its pull thread pulls
// and decodes the next batch while its apply thread applies one. The pull
// thread's times are measured; the apply thread's are what is left.
bool DrainWithPuller(MasterService& leader, sha::LocalCheckpoint& checkpoint,
                     const sha::IncarnationId& session, DrainStats& stats) {
    auto probe = leader.PullWal(session, checkpoint.applied_seq() + 1, 1);
    if (!probe) {
        std::fprintf(stderr, "PullWal failed: %s\n",
                     toString(probe.error()).c_str());
        return false;
    }
    const sha::WalSeq target = probe->last_seq;
    const sha::WalSeq start = checkpoint.applied_seq();
    // --remote_leader: the answers by from_seq, encoded up front.
    std::map<sha::WalSeq, SimpleHAPullWalResponse> answers;
    for (sha::WalSeq from = start + 1; FLAGS_remote_leader && from <= target;) {
        auto answer =
            leader.PullWal(session, from, static_cast<uint32_t>(FLAGS_batch));
        if (!answer || answer->entries.empty()) {
            break;
        }
        const sha::WalSeq next = from + answer->entries.size();
        answers.emplace(from, std::move(*answer));
        from = next;
    }

    // Only the pull thread writes these; read once it is stopped.
    double pull_s = 0, decode_s = 0;
    uint64_t bytes = 0, batches = 0;
    sha::SimpleHAConfig config;
    config.pull_interval_ms = 1;
    config.pull_max_entries = static_cast<uint32_t>(FLAGS_batch);
    sha::SimpleHAStandbyPuller puller(
        config, checkpoint,
        [&](const sha::IncarnationId& id, sha::WalSeq from,
            size_t max) -> tl::expected<sha::SimpleHAPullBatch, std::string> {
            const auto t0 = Clock::now();
            tl::expected<SimpleHAPullWalResponse, ErrorCode> pulled;
            if (auto it = answers.find(from); it != answers.end()) {
                pulled = std::move(it->second);
                answers.erase(it);
            } else {
                pulled = leader.PullWal(id, from, static_cast<uint32_t>(max));
            }
            const auto t1 = Clock::now();
            if (!pulled) {
                return tl::make_unexpected(toString(pulled.error()));
            }
            sha::SimpleHAPullBatch batch;
            batch.status = static_cast<sha::SimpleHAPullStatus>(pulled->status);
            batch.next_seq = pulled->next_seq;
            batch.last_seq = pulled->last_seq;
            batch.incarnation = std::move(pulled->incarnation);
            batch.entries.reserve(pulled->entries.size());
            for (const auto& encoded : pulled->entries) {
                bytes += encoded.size();
                auto entry = sha::DecodeWalEntry(encoded);
                if (!entry) {
                    return tl::make_unexpected(entry.error());
                }
                batch.entries.push_back(std::move(*entry));
            }
            pull_s += Seconds(t1 - t0);
            decode_s += Seconds(Clock::now() - t1);
            if (!batch.entries.empty()) {
                ++batches;
            }
            return batch;
        },
        [](const sha::IncarnationId&, sha::SimpleHAPullStatus status) {
            std::fprintf(stderr, "resync: status %u\n",
                         static_cast<unsigned>(status));
        });
    auto& metrics = sha::SimpleHAMetrics::instance();
    const int64_t apply_before = metrics.wal_apply_us_total.value();
    const int64_t pull_before = metrics.wal_pull_us_total.value();
    const auto started = Clock::now();
    puller.SetSession(session);
    puller.Start();
    const auto deadline = started + std::chrono::minutes(30);
    while (checkpoint.applied_seq() < target && Clock::now() < deadline) {
        std::this_thread::sleep_for(std::chrono::microseconds(200));
    }
    stats.total_s = Seconds(Clock::now() - started);
    puller.Stop();
    if (checkpoint.applied_seq() < target) {
        std::fprintf(stderr, "drain did not reach seq %lu\n",
                     static_cast<unsigned long>(target));
        return false;
    }
    stats.entries = target - start;
    stats.last_seq = target;
    stats.pull_s = pull_s;
    stats.decode_s = decode_s;
    // The puller's own counters: the pull thread's busy time (PullWal and
    // decode, as timed above) and the apply thread's.
    stats.apply_s =
        static_cast<double>(metrics.wal_apply_us_total.value() - apply_before) /
        1e6;
    stats.counted_pull_s =
        static_cast<double>(metrics.wal_pull_us_total.value() - pull_before) /
        1e6;
    stats.bytes = bytes;
    stats.batches = batches;
    return true;
}

int Run() {
    const uint32_t segment_count = std::max<uint32_t>(FLAGS_segments, 1);
    const uint64_t total_objects = FLAGS_preload + FLAGS_backlog;
    const uint64_t segment_size = std::max<uint64_t>(
        total_objects * kObjectSize * 2 / segment_count, 64ull << 20);
    // A put logs one SET (PutStart logs nothing); twice the backlog keeps
    // the whole backlog readable with room to spare.
    const uint64_t ring_slots = std::max<uint64_t>(FLAGS_backlog * 2, 1 << 20);
    MasterService leader(MasterServiceConfig::builder()
                             .set_enable_simple_ha(true)
                             .set_simple_ha_wal_slots(ring_slots)
                             .set_simple_ha_incarnation("bench-incarnation")
                             .set_simple_ha_checkpoint_shard_worker_num(8)
                             .set_client_live_ttl_sec(3600)
                             .set_default_kv_lease_ttl(0)
                             .build());
    std::vector<Mounted> mounted;
    for (uint32_t index = 0; index < segment_count; ++index) {
        Mounted m;
        m.segment.id = generate_uuid();
        m.segment.name = "bench-segment-" + std::to_string(index);
        m.segment.base = 0x100000000 + index * (segment_size + (1ull << 30));
        m.segment.size = segment_size;
        m.segment.te_endpoint = "bench-endpoint-" + std::to_string(index);
        m.client_id = generate_uuid();
        if (!leader.MountSegment(m.segment, m.client_id)) {
            std::fprintf(stderr, "mount failed\n");
            return 1;
        }
        mounted.push_back(std::move(m));
    }
    for (uint64_t i = 0; i < FLAGS_preload; ++i) {
        if (!Put(leader, mounted[i % segment_count],
                 "bench-key-" + std::to_string(i))) {
            std::fprintf(stderr, "preload put %lu failed\n",
                         static_cast<unsigned long>(i));
            return 1;
        }
    }

    MasterService standby(
        MasterServiceConfig::builder()
            .set_enable_simple_ha(true)
            .set_simple_ha_wal_slots(1024)
            .set_simple_ha_checkpoint_shard_worker_num(FLAGS_standby_workers)
            .set_client_live_ttl_sec(3600)
            .build());
    auto checkpoint = standby.GetSimpleHALocalCheckpoint();
    if (FLAGS_serial_replay) {
        checkpoint->SetReplayRunner({});
    }
    const auto synced = Sync(leader, *checkpoint);
    if (synced.status != sha::CheckpointSyncStatus::kOk) {
        std::fprintf(stderr, "sync failed: %s\n", synced.error.c_str());
        return 1;
    }
    const sha::IncarnationId session = checkpoint->incarnation();
    const sha::WalSeq synced_seq = checkpoint->applied_seq();

    // The backlog: new objects, plus deletes of preloaded ones.
    const uint64_t dels = static_cast<uint64_t>(
        std::min<double>(FLAGS_del_ratio, 1.0) * FLAGS_backlog);
    const auto write_started = Clock::now();
    for (uint64_t i = 0; i < FLAGS_backlog - dels; ++i) {
        if (!Put(leader, mounted[i % segment_count],
                 "backlog-key-" + std::to_string(i))) {
            std::fprintf(stderr, "backlog put %lu failed\n",
                         static_cast<unsigned long>(i));
            return 1;
        }
    }
    for (uint64_t i = 0; i < dels && i < FLAGS_preload; ++i) {
        (void)leader.Remove("bench-key-" + std::to_string(i),
                            TenantId::Default(), /*force=*/true);
    }
    const double write_s = Seconds(Clock::now() - write_started);

    DrainStats d;
    if (FLAGS_pipeline ? !DrainWithPuller(leader, *checkpoint, session, d)
                       : !Drain(leader, *checkpoint, session, d)) {
        return 1;
    }

    const double per_entry_bytes =
        d.entries ? static_cast<double>(d.bytes) / d.entries : 0.0;
    std::printf(
        "leader: preload %lu objects on %u segments, ring %lu slots\n"
        "backlog: %lu entries (seq %lu..%lu) written in %.2f s "
        "(%.0f entries/s)\n",
        static_cast<unsigned long>(FLAGS_preload), segment_count,
        static_cast<unsigned long>(ring_slots),
        static_cast<unsigned long>(d.entries),
        static_cast<unsigned long>(synced_seq + 1),
        static_cast<unsigned long>(d.last_seq), write_s,
        write_s > 0 ? static_cast<double>(d.entries) / write_s : 0.0);
    if (FLAGS_pipeline) {
        std::printf(
            "drain (pipeline): %lu batches, %.2f s, %.0f entries/s\n"
            "  pull thread: PullWal %.2f s + decode %.2f s = %.2f s "
            "(%.0f entries/s; simple_ha_wal_pull_us_total %.2f s)\n"
            "  apply thread: %.2f s (%.0f entries/s; "
            "simple_ha_wal_apply_us_total)\n",
            static_cast<unsigned long>(d.batches), d.total_s,
            static_cast<double>(d.entries) / d.total_s, d.pull_s, d.decode_s,
            d.pull_s + d.decode_s,
            static_cast<double>(d.entries) / (d.pull_s + d.decode_s),
            d.counted_pull_s, d.apply_s,
            static_cast<double>(d.entries) / d.apply_s);
    } else {
        std::printf(
            "drain: %lu batches of <= %lu, %.2f s, %.0f entries/s\n"
            "  leader PullWal (ring read + encode): %6.2f s  %9.0f entries/s\n"
            "  standby decode:                      %6.2f s  %9.0f entries/s\n"
            "  standby ApplyWalBatch:               %6.2f s  %9.0f entries/s\n"
            "  encoded: %.1f MB, %.0f B/entry; at 10/25 Gbps the wire adds "
            "%.2f / %.2f s\n",
            static_cast<unsigned long>(d.batches),
            static_cast<unsigned long>(FLAGS_batch), d.total_s,
            static_cast<double>(d.entries) / d.total_s, d.pull_s,
            static_cast<double>(d.entries) / d.pull_s, d.decode_s,
            static_cast<double>(d.entries) / d.decode_s, d.apply_s,
            static_cast<double>(d.entries) / d.apply_s,
            static_cast<double>(d.bytes) / 1e6, per_entry_bytes,
            static_cast<double>(d.bytes) * 8 / 10e9,
            static_cast<double>(d.bytes) * 8 / 25e9);
    }

    if (FLAGS_unmount) {
        // One segment goes away: the leader logs a single UNMOUNT and the
        // standby derives the replica cleanup by sweeping every object.
        const size_t objects_before = checkpoint->ObjectCount();
        const auto unmount_started = Clock::now();
        auto unmounted = leader.UnmountSegment(mounted[0].segment.id,
                                               mounted[0].client_id);
        const double leader_unmount_s =
            Seconds(Clock::now() - unmount_started);
        if (!unmounted) {
            std::fprintf(stderr, "unmount failed: %s\n",
                         toString(unmounted.error()).c_str());
            return 1;
        }
        DrainStats u;
        if (!Drain(leader, *checkpoint, session, u)) {
            return 1;
        }
        const size_t objects_after = checkpoint->ObjectCount();
        std::printf(
            "unmount: 1 of %u segments; standby held %lu objects, "
            "%lu removed\n"
            "  leader UnmountSegment:               %6.2f s\n"
            "  standby: %lu entries, ApplyWalBatch %.2f s "
            "(%.0f objects scanned/s)\n",
            segment_count, static_cast<unsigned long>(objects_before),
            static_cast<unsigned long>(objects_before - objects_after),
            leader_unmount_s, static_cast<unsigned long>(u.entries),
            u.apply_s,
            u.apply_s > 0 ? static_cast<double>(objects_before) / u.apply_s
                          : 0.0);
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
