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

#include "mooncake_v2/real_client/client_metrics.h"

#include <string>

namespace mooncake::v2::real_client {

namespace {

using prom::Writer;

std::unique_ptr<std::atomic<uint64_t>> NewCounter() {
    return std::make_unique<std::atomic<uint64_t>>(0);
}
std::unique_ptr<prom::Histogram> NewLatency() {
    return std::make_unique<prom::Histogram>(prom::kLatencyBucketsUs);
}

const char* ToString(RemoteMode mode) {
    return mode == RemoteMode::kPush ? "push" : "pull";
}
const char* ToString(RemoteResult result) {
    switch (result) {
        case RemoteResult::kOk:
            return "ok";
        case RemoteResult::kMissing:
            return "missing";
        case RemoteResult::kFailed:
            return "failed";
    }
    return "?";
}

void RenderRpc(Writer& w, const char* count_name, const char* latency_name,
               const char* what, const prom::ByLabel<ClientMetrics::Counter>& count,
               const prom::ByLabel<prom::Histogram>& latency) {
    w.Header(count_name, "counter",
             std::string("Total number of RPC calls made by the client to ") +
                 what);
    count.ForEach([&](const std::string& name, const auto& n) {
        w.Sample(count_name, n.load(), Writer::Label("rpc_name", name));
    });
    w.Header(latency_name, "histogram",
             std::string("Latency of RPC calls made by the client to ") + what +
                 " (in us)");
    latency.ForEach([&](const std::string& name, const prom::Histogram& h) {
        w.HistogramSamples(latency_name, h, Writer::Label("rpc_name", name));
    });
}

void RenderOps(Writer& w, const char* kind,
               const prom::ByLabel<ClientMetrics::Operation>& ops) {
    const std::string base = std::string("mooncake_transfer_") + kind +
                             "_operation_";
    const std::string count = base + "count", bytes = base + "bytes",
                      latency = base + "latency";
    w.Header(count, "counter",
             std::string("Total ") + kind + " operations by interface type");
    ops.ForEach([&](const std::string& op, const ClientMetrics::Operation& o) {
        w.Sample(count, o.count.load(), Writer::Label("op_name", op));
    });
    w.Header(bytes, "counter",
             std::string("Total ") + kind + " bytes by interface type");
    ops.ForEach([&](const std::string& op, const ClientMetrics::Operation& o) {
        w.Sample(bytes, o.bytes.load(), Writer::Label("op_name", op));
    });
    w.Header(latency, "histogram",
             std::string(kind == std::string("read") ? "Read" : "Write") +
                 " operation latency by interface type (us)");
    ops.ForEach([&](const std::string& op, const ClientMetrics::Operation& o) {
        w.HistogramSamples(latency, o.latency_us, Writer::Label("op_name", op));
    });
}

// A local engine histogram: bounds in us, the sum in ns.
void Duration(Writer& w, const std::string& name,
              const local_engine::DurationHistogram& h,
              const std::string& labels = "") {
    static const std::vector<uint64_t> bounds(
        local_engine::DurationHistogram::kBoundsUs.begin(),
        local_engine::DurationHistogram::kBoundsUs.end());
    prom::Histogram::Snapshot s;
    s.counts.assign(h.counts.begin(), h.counts.end());
    s.count = h.count();
    s.sum = h.sum_ns / 1000;
    w.HistogramSamples(name, bounds, s, labels);
}

}  // namespace

const char* ToString(GetSource source) {
    switch (source) {
        case GetSource::kMemoryLocal:
            return "memory_local";
        case GetSource::kMemoryRemote:
            return "memory_remote";
        case GetSource::kSsdLocal:
            return "ssd_local";
        case GetSource::kSsdRemote:
            return "ssd_remote";
        case GetSource::kMiss:
            return "miss";
        case GetSource::kError:
            return "error";
    }
    return "?";
}

ClientMetrics::ClientMetrics()
    : rpc_count(NewCounter),
      rpc_latency_us(NewLatency),
      peer_rpc_count(NewCounter),
      peer_rpc_latency_us(NewLatency),
      read_ops([] { return std::make_unique<Operation>(); }),
      write_ops([] { return std::make_unique<Operation>(); }) {}

void ClientMetrics::OnRpc(std::string_view name, std::chrono::microseconds took,
                          bool ok) {
    rpc_count.At(name).fetch_add(1, std::memory_order_relaxed);
    if (ok) rpc_latency_us.At(name).Observe(took.count());
}

void ClientMetrics::OnPeerRpc(std::string_view name,
                              std::chrono::microseconds took, bool ok) {
    peer_rpc_count.At(name).fetch_add(1, std::memory_order_relaxed);
    if (ok) peer_rpc_latency_us.At(name).Observe(took.count());
}

void ClientMetrics::RemoteBatch(RemoteMode mode, RemoteResult result,
                                uint64_t bytes,
                                std::chrono::microseconds took) {
    remote_ssd_batches[static_cast<size_t>(mode) * 3 +
                       static_cast<size_t>(result)]
        .fetch_add(1, std::memory_order_relaxed);
    if (result == RemoteResult::kOk) {
        remote_ssd_bytes.fetch_add(bytes, std::memory_order_relaxed);
        remote_ssd_us.Observe(took.count());
    }
}

namespace {

// Read coalescing's observe mode (read-coalescing.md 3.4): only while on.
void RenderObserved(Writer& w, const ClientMetrics& m) {
    struct Series {
        const char* name;
        const char* help;
        const std::array<ClientMetrics::Counter, 2> ClientMetrics::Observed::*
            counters;
    };
    const Series series[] = {
        {"inflight_observed_keys_total", "SSD reads observed",
         &ClientMetrics::Observed::keys},
        {"inflight_observed_bytes_total", "Bytes of the SSD reads observed",
         &ClientMetrics::Observed::bytes},
        {"inflight_dup_keys_total",
         "SSD reads that met a read of the same value in flight",
         &ClientMetrics::Observed::dup_keys},
        {"inflight_dup_bytes_total",
         "Bytes of the SSD reads that met a read of the same value in flight",
         &ClientMetrics::Observed::dup_bytes},
        {"inflight_dup_batch_keys_total",
         "SSD reads whose batch met a read of the same batch in flight",
         &ClientMetrics::Observed::dup_batch_keys},
        {"inflight_dup_batch_bytes_total",
         "Bytes of the SSD reads whose batch met a read of the same batch in "
         "flight",
         &ClientMetrics::Observed::dup_batch_bytes},
    };
    if (m.get_observed.on.load()) {
        for (const auto& s : series) {
            const std::string name =
                std::string("mooncake_client_get_") + s.name;
            w.Header(name, "counter",
                     std::string(s.help) + ", of gets, by the disk read");
            const auto& c = m.get_observed.*(s.counters);
            for (auto source : {GetSource::kSsdLocal, GetSource::kSsdRemote}) {
                w.Sample(name, c[source == GetSource::kSsdLocal ? 0 : 1].load(),
                         Writer::Label("source", ToString(source)));
            }
        }
    }
    if (m.get_coalesced.on.load()) {
        w.Header("mooncake_client_get_coalesced_keys_total", "counter",
                 "SSD keys satisfied by joining an in-flight batch read, by "
                 "leader source");
        for (auto source : {GetSource::kSsdLocal, GetSource::kSsdRemote}) {
            w.Sample(
                "mooncake_client_get_coalesced_keys_total",
                m.get_coalesced.keys[source == GetSource::kSsdLocal ? 0 : 1]
                    .load(),
                Writer::Label("source", ToString(source)));
        }
        w.Header("mooncake_client_get_coalesced_bytes_total", "counter",
                 "SSD bytes satisfied by joining an in-flight batch read, by "
                 "leader source");
        for (auto source : {GetSource::kSsdLocal, GetSource::kSsdRemote}) {
            w.Sample(
                "mooncake_client_get_coalesced_bytes_total",
                m.get_coalesced.bytes[source == GetSource::kSsdLocal ? 0 : 1]
                    .load(),
                Writer::Label("source", ToString(source)));
        }
        w.Counter("mooncake_client_get_coalesce_fallbacks_total",
                  "SSD keys reread directly by waiters after a leader "
                  "abandoned its flight",
                  m.get_coalesced.fallbacks.load());
        w.Histogram("mooncake_client_get_coalesce_copy_us",
                    "Time spent by a coalesced read leader copying values to "
                    "waiters (us)",
                    m.get_coalesced.copy_us);
    }
    if (m.get_observed.on.load() || m.get_coalesced.on.load()) {
        const std::string skipped =
            "mooncake_client_get_coalesce_skipped_keys_total";
        w.Header(skipped, "counter",
                 "SSD reads of gets skipped by read coalescing, by why "
                 "(fallback counts only keys that still read SSD on reread)");
        w.Sample(skipped, m.coalesce_skipped[0].load(),
                 Writer::Label("reason", "ec"));
        w.Sample(skipped, m.coalesce_skipped[1].load(),
                 Writer::Label("reason", "backup_read"));
        w.Sample(skipped, m.coalesce_skipped[2].load(),
                 Writer::Label("reason", "fallback"));
    }
}

}  // namespace

void Render(Writer& w, const ClientMetrics& m) {
    // ---- as 1.x
    RenderRpc(w, "mooncake_client_rpc_count", "mooncake_client_rpc_latency",
              "the master", m.rpc_count, m.rpc_latency_us);
    w.Counter("mooncake_transfer_read_bytes", "Total bytes read",
              m.transfer_read_bytes.load());
    w.Counter("mooncake_transfer_write_bytes", "Total bytes written",
              m.transfer_write_bytes.load());
    w.Histogram("mooncake_transfer_batch_put_latency",
                "Batch Put transfer latency (us)", m.batch_put_us);
    w.Histogram("mooncake_transfer_batch_get_latency",
                "Batch Get transfer latency (us)", m.batch_get_us);
    w.Histogram("mooncake_transfer_get_latency", "Get transfer latency (us)",
                m.get_us);
    w.Histogram("mooncake_transfer_put_latency", "Put transfer latency (us)",
                m.put_us);
    RenderOps(w, "read", m.read_ops);
    RenderOps(w, "write", m.write_ops);
    w.Counter("mooncake_ssd_read_bytes_total", "Total bytes read from SSD",
              m.ssd_read_bytes.load());
    w.Counter("mooncake_ssd_write_bytes_total", "Total bytes written to SSD",
              m.ssd_write_bytes.load());
    w.Counter("mooncake_ssd_read_ops_total",
              "Total number of SSD read operations (key count)",
              m.ssd_read_ops.load());
    w.Counter("mooncake_ssd_write_ops_total",
              "Total number of SSD write operations (key count)",
              m.ssd_write_ops.load());
    w.Histogram("mooncake_ssd_read_latency_us",
                "SSD read latency per batch (us)", m.ssd_read_us);
    w.Histogram("mooncake_ssd_write_latency_us",
                "SSD offload write latency per batch (us)", m.ssd_write_us);
    w.Gauge("mooncake_client_id_reused",
            "1 when this process went on with the client id of the previous "
            "one (kept in the local engine)",
            m.client_id_reused.load() ? 1 : 0);

    // ---- 2.0's
    RenderRpc(w, "mooncake_client_peer_rpc_count",
              "mooncake_client_peer_rpc_latency", "other real clients",
              m.peer_rpc_count, m.peer_rpc_latency_us);
    w.Header("mooncake_client_get_keys_total", "counter",
             "Keys gets asked for, by where they were found");
    for (size_t k = 0; k < kGetSources; ++k) {
        w.Sample("mooncake_client_get_keys_total", m.get_keys[k].load(),
                 Writer::Label("source", ToString(static_cast<GetSource>(k))));
    }
    w.Header("mooncake_transfer_batch_get_source_latency", "histogram",
             "The part of a batch get from each source, from the start of its "
             "data moves until that part is in place; the parts run at once "
             "(us)");
    for (size_t k = 0; k < ClientMetrics::kReadSources; ++k) {
        w.HistogramSamples(
            "mooncake_transfer_batch_get_source_latency",
            m.batch_get_source_us[k],
            Writer::Label("source", ToString(static_cast<GetSource>(k))));
    }
    w.Header("mooncake_remote_ssd_read_batches_total", "counter",
             "Batches read from other hosts' disks (one per owner per get), "
             "by how they were read and how they ended");
    for (auto mode : {RemoteMode::kPush, RemoteMode::kPull}) {
        for (auto result : {RemoteResult::kOk, RemoteResult::kMissing,
                            RemoteResult::kFailed}) {
            w.Sample("mooncake_remote_ssd_read_batches_total",
                     m.remote_ssd_batches[static_cast<size_t>(mode) * 3 +
                                          static_cast<size_t>(result)]
                         .load(),
                     Writer::Label("mode", ToString(mode)) + "," +
                         Writer::Label("result", ToString(result)));
        }
    }
    w.Counter("mooncake_remote_ssd_read_bytes_total",
              "Bytes read from other hosts' disks",
              m.remote_ssd_bytes.load());
    w.Histogram("mooncake_remote_ssd_read_latency_us",
                "A batch read from another host's disk, read ones (us)",
                m.remote_ssd_us);
    RenderObserved(w, m);
}

void Render(Writer& w, const local_engine::Stats& s) {
    const std::string p = "mooncake_local_engine_";
    w.Gauge(p + "capacity_bytes", "Capacity", s.capacity_bytes);
    w.Gauge(p + "used_bytes", "Bytes of the values held", s.used_bytes);
    w.Gauge(p + "objects", "Values held", s.object_count);
    w.Gauge(p + "disk_bytes",
            "Bytes on the medium, padding, metadata and replaced values "
            "included",
            s.disk_bytes);
    w.Gauge(p + "free_disk_bytes", "Free bytes on its file system",
            s.free_disk_bytes);
    w.Gauge(p + "files", "Files holding values", s.file_count);
    w.Gauge(p + "open_files", "Of them, open", s.open_files);
    w.Gauge(p + "pending_puts", "Puts accepted and not finished",
            s.pending_puts);
    w.Gauge(p + "unpurged_evicted_keys",
            "Index entries of evicted values not removed yet",
            s.unpurged_evicted_keys);
    w.Gauge(p + "index_buckets", "Buckets of the key index", s.index_buckets);
    w.Counter(p + "write_errors_total", "Values not written: an I/O error",
              s.write_errors);
    w.Counter(p + "read_errors_total", "Values not read: an I/O error",
              s.read_errors);
    w.Counter(p + "corrupt_values_total", "Values found damaged when read",
              s.corrupt_values);
    w.Counter(p + "evictions_total", "Eviction notices answered OK",
              s.evictions);
    w.Counter(p + "evicted_values_total", "Values they evicted",
              s.evicted_values);
    w.Counter(p + "refused_evictions_total",
              "Eviction notices answered with an error", s.refused_evictions);
    w.Counter(p + "evict_kept_buckets_total",
              "LRU: buckets of eviction notices the listener kept (accessed "
              "where the engine did not see), moved to that access",
              s.evict_kept_buckets);
    w.Counter(p + "evict_kept_bytes_total", "Their value bytes",
              s.evict_kept_bytes);
    w.Counter(p + "evict_kept_reads_total",
              "LRU: values read from buckets the listener kept, promotions' "
              "reads included",
              s.evict_kept_reads);
    w.Counter(p + "evict_kept_first_reads_total",
              "LRU: of them, the first read of a value after each keep of its "
              "bucket",
              s.evict_kept_first_reads);
    w.Counter(p + "evict_unconditional_waves_total",
              "LRU: eviction waves that stopped letting the listener keep "
              "buckets, having it keep twice the bytes they set out to evict "
              "(and at least 1% of capacity)",
              s.evict_unconditional_waves);
    w.Counter(p + "evict_boundary_short_total",
              "LRU: evictions that did not reach the wave's boundary within "
              "1024 buckets, bounding what may be kept by the furthest seen",
              s.evict_boundary_short);
    if (s.evict_min_idle_s >= 0) {
        w.Gauge(p + "evict_min_idle_seconds",
                "LRU: at the latest eviction, the idle seconds below which the "
                "master could keep a bucket: from the end of the minute of the "
                "wave's boundary, or of the furthest bucket seen when 1024 "
                "were not enough (evict_boundary_short_total); 0 when none "
                "could be kept (a put waiting for room, a wave that kept too "
                "much, no bucket past the notice's)",
                s.evict_min_idle_s);
    }
    if (s.evict_front_age_s >= 0) {
        w.Gauge(p + "evict_front_age_seconds",
                "Seconds from the end of the minute of the next bucket in "
                "eviction order (latest access for LRU, write for FIFO) to "
                "the latest eviction: how long the disk still holds data",
                s.evict_front_age_s);
    }
    w.Counter(p + "access_file_writes_total",
              "LRU: snapshots of the buckets' latest accesses written",
              s.access_file_writes);
    w.Counter(p + "access_file_write_errors_total",
              "LRU: snapshots of the buckets' latest accesses not written",
              s.access_file_write_errors);
    w.Gauge(p + "access_file_recovered_buckets",
            "LRU: buckets whose latest access came from the access file at "
            "start",
            s.access_file_recovered_buckets);
    w.Counter(p + "unaligned_read_bytes_total",
              "Bytes read through a staging buffer", s.unaligned_read_bytes);
    w.Counter(p + "unaligned_write_bytes_total",
              "Bytes written through a staging buffer",
              s.unaligned_write_bytes);

    // The IO thread.
    w.Header(p + "io_round_us", "histogram",
             "The IO thread's rounds that did something (us)");
    Duration(w, p + "io_round_us", s.io_rounds);
    w.Header(p + "io_busy_seconds_total", "counter",
             "The IO thread's busy time, by what it went to");
    const std::pair<const char*, uint64_t> parts[] = {
        {"completions", s.io_completions_ns},
        {"requests", s.io_requests_ns},
        {"install", s.io_install_ns},
        {"purge", s.io_purge_ns},
        {"submit", s.io_submit_ns}};
    for (const auto& [part, ns] : parts) {
        w.Sample(p + "io_busy_seconds_total", static_cast<double>(ns) / 1e9,
                 Writer::Label("part", part));
    }
    w.Header(p + "get_queue_wait_us", "histogram",
             "The wait of a get for the IO thread (us)");
    Duration(w, p + "get_queue_wait_us", s.get_queue_wait);

    // The disk queue (local-engine.md 3.4).
    static const char* kPriority[] = {"p0", "p1", "p2"};
    w.Header(p + "disk_queued_ops", "gauge",
             "Disk I/O waiting for its turn, by priority");
    for (size_t k = 0; k < s.priorities.size(); ++k) {
        w.Sample(p + "disk_queued_ops", s.priorities[k].queued_ops,
                 Writer::Label("priority", kPriority[k]));
    }
    w.Header(p + "disk_queued_bytes", "gauge", "Their bytes");
    for (size_t k = 0; k < s.priorities.size(); ++k) {
        w.Sample(p + "disk_queued_bytes", s.priorities[k].queued_bytes,
                 Writer::Label("priority", kPriority[k]));
    }
    w.Header(p + "disk_started_ops_total", "counter",
             "Disk I/O started, by priority");
    for (size_t k = 0; k < s.priorities.size(); ++k) {
        w.Sample(p + "disk_started_ops_total", s.priorities[k].started_ops,
                 Writer::Label("priority", kPriority[k]));
    }
    w.Header(p + "disk_started_bytes_total", "counter", "Their bytes");
    for (size_t k = 0; k < s.priorities.size(); ++k) {
        w.Sample(p + "disk_started_bytes_total",
                 s.priorities[k].started_bytes,
                 Writer::Label("priority", kPriority[k]));
    }
    w.Header(p + "disk_queue_wait_us", "histogram",
             "A disk I/O's wait for its turn, by priority (us)");
    for (size_t k = 0; k < s.priorities.size(); ++k) {
        Duration(w, p + "disk_queue_wait_us", s.priorities[k].queue_wait,
                 Writer::Label("priority", kPriority[k]));
    }
    w.Header(p + "disk_in_flight_ops", "gauge",
             "Disk I/O started and not finished");
    w.Sample(p + "disk_in_flight_ops", s.disk_reads_in_flight,
             Writer::Label("kind", "read"));
    w.Sample(p + "disk_in_flight_ops", s.disk_writes_in_flight,
             Writer::Label("kind", "write"));
    w.Header(p + "disk_in_flight_bytes", "gauge", "Their bytes");
    w.Sample(p + "disk_in_flight_bytes", s.disk_read_bytes_in_flight,
             Writer::Label("kind", "read"));
    w.Sample(p + "disk_in_flight_bytes", s.disk_write_bytes_in_flight,
             Writer::Label("kind", "write"));
    w.Header(p + "disk_read_service_us", "histogram",
             "A disk read from its start to its end: the disk's and the "
             "kernel's time (us)");
    Duration(w, p + "disk_read_service_us", s.disk_read_service);
}

}  // namespace mooncake::v2::real_client
