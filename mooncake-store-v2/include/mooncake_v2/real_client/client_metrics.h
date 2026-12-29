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

// The real client's metrics (real-client.md 10): what its parts record as
// they go. RealClient::RenderMetrics writes these and the parts' Stats.
// Names, units and labels follow 1.x's where 1.x has the same thing
// (mooncake-store/include/client_metric.h), so that its panels read them.
#pragma once

#include <array>
#include <atomic>
#include <chrono>
#include <cstdint>
#include <string_view>

#include "mooncake_v2/common/prometheus.h"
#include "mooncake_v2/legacy_master/master_client.h"
#include "mooncake_v2/local_engine/local_engine.h"

namespace mooncake::v2::real_client {

// Where a get found a key (mooncake_client_get_keys_total).
enum class GetSource : uint8_t {
    kMemoryLocal = 0,  // a memory replica on this host: copied
    kMemoryRemote,     // on another host: RDMA
    kSsdLocal,         // this host's disk
    kSsdRemote,        // another host's disk, through its real client
    kMiss,             // not found
    kError,            // found, but the read failed
};
constexpr size_t kGetSources = 6;
const char* ToString(GetSource source);

// How a batch from another host's disk was read, and how it ended
// (mooncake_remote_ssd_read_batches_total).
enum class RemoteMode : uint8_t { kPush = 0, kPull };
enum class RemoteResult : uint8_t { kOk = 0, kMissing, kFailed };

// Mode of SSD read coalescing (mooncake-2.0/read-coalescing.md 3.3–3.5).
enum class ReadCoalesceMode : uint8_t { kOff = 0, kObserve, kOn };

// What one batch of SSD reads met in flight, in read coalescing's observe
// mode (mooncake-2.0/read-coalescing.md 3.4): its values and bytes; those
// whose value was being read already; those whose whole batch was.
struct ObservedReads {
    uint64_t keys = 0, bytes = 0;
    uint64_t dup_keys = 0, dup_bytes = 0;
    uint64_t dup_batch_keys = 0, dup_batch_bytes = 0;
};

// Any thread.
struct ClientMetrics : legacy_master::RpcObserver {
    using Histogram = prom::Histogram;
    using Counter = std::atomic<uint64_t>;

    ClientMetrics();

    // Calls to the master (1.x mooncake_client_rpc_count, _latency: every
    // call counted, the latency of those answered).
    prom::ByLabel<Counter> rpc_count;
    prom::ByLabel<Histogram> rpc_latency_us;
    void OnRpc(std::string_view name, std::chrono::microseconds took,
               bool ok) override;
    // Calls to other hosts' real clients, the same way.
    prom::ByLabel<Counter> peer_rpc_count;
    prom::ByLabel<Histogram> peer_rpc_latency_us;
    void OnPeerRpc(std::string_view name, std::chrono::microseconds took,
                   bool ok);

    // Bytes of memory replicas moved, by RDMA or copied in this host (1.x
    // mooncake_transfer_read_bytes, _write_bytes); not other hosts' disks.
    Counter transfer_read_bytes{0};
    Counter transfer_write_bytes{0};
    // The data moves of a get or a put, every source at once, the master's
    // calls left out (1.x mooncake_transfer_batch_get_latency ...; 1.x
    // timed the memory replicas only). The single-key calls apart.
    Histogram batch_get_us{prom::kLatencyBucketsUs};
    Histogram batch_put_us{prom::kLatencyBucketsUs};
    Histogram get_us{prom::kLatencyBucketsUs};
    Histogram put_us{prom::kLatencyBucketsUs};

    // A dummy client's calls, end to end (1.x
    // mooncake_transfer_{read,write}_operation_*, by op_name, which 1.x
    // left empty for dummy clients).
    struct Operation {
        Counter count{0};
        Counter bytes{0};
        Histogram latency_us{prom::kLatencyBucketsUs};
    };
    prom::ByLabel<Operation> read_ops;
    prom::ByLabel<Operation> write_ops;

    // Keys a get asked for, by where it found them.
    std::array<Counter, kGetSources> get_keys{};
    void Got(GetSource source) {
        get_keys[static_cast<size_t>(source)].fetch_add(
            1, std::memory_order_relaxed);
    }

    // The part of a batch get from each source it reads (the first four
    // GetSources), for batches with keys from it: from the start of the
    // batch's data moves until that part is in the caller's buffers. The
    // parts run at once, so the batch (batch_get_us) takes about the longest
    // of them. 2.0's own, so on the fine buckets: on 1.x's a local disk
    // part's p99 between 20 and 50 ms read as about 48 ms.
    static constexpr size_t kReadSources = 4;
    std::array<prom::Histogram, kReadSources> batch_get_source_us{
        prom::Histogram{prom::kFineLatencyBucketsUs},
        prom::Histogram{prom::kFineLatencyBucketsUs},
        prom::Histogram{prom::kFineLatencyBucketsUs},
        prom::Histogram{prom::kFineLatencyBucketsUs}};
    void BatchGetPart(GetSource source, std::chrono::microseconds took) {
        batch_get_source_us[static_cast<size_t>(source)].Observe(took.count());
    }

    // This host's disk, per batch: gets for this host and for others,
    // offload writes (1.x mooncake_ssd_read_* BatchLoad, _write_*
    // BatchOffload). Values and their bytes.
    Counter ssd_read_bytes{0};
    Counter ssd_read_ops{0};
    Histogram ssd_read_us{prom::kSsdLatencyBucketsUs};
    Counter ssd_write_bytes{0};
    Counter ssd_write_ops{0};
    Histogram ssd_write_us{prom::kSsdLatencyBucketsUs};

    // Batches read from other hosts' disks, one per owner per get.
    std::array<Counter, 6> remote_ssd_batches{};  // mode × result
    Counter remote_ssd_bytes{0};
    Histogram remote_ssd_us{prom::kLatencyBucketsUs};
    void RemoteBatch(RemoteMode mode, RemoteResult result, uint64_t bytes,
                     std::chrono::microseconds took);

    // Read coalescing's observe mode (read-coalescing.md 3.4), written only
    // while it is on: what SSD reads met in flight, for this host's gets
    // ([0] this host's disk, [1] other hosts').
    struct Observed {
        std::atomic<bool> on{false};
        std::array<Counter, 2> keys{}, bytes{}, dup_keys{}, dup_bytes{},
            dup_batch_keys{}, dup_batch_bytes{};
        void Add(size_t at, const ObservedReads& r) {
            keys[at].fetch_add(r.keys, std::memory_order_relaxed);
            bytes[at].fetch_add(r.bytes, std::memory_order_relaxed);
            dup_keys[at].fetch_add(r.dup_keys, std::memory_order_relaxed);
            dup_bytes[at].fetch_add(r.dup_bytes, std::memory_order_relaxed);
            dup_batch_keys[at].fetch_add(r.dup_batch_keys,
                                         std::memory_order_relaxed);
            dup_batch_bytes[at].fetch_add(r.dup_batch_bytes,
                                          std::memory_order_relaxed);
        }
        ObservedReads Snapshot(size_t at) const {
            return {.keys = keys[at].load(std::memory_order_relaxed),
                    .bytes = bytes[at].load(std::memory_order_relaxed),
                    .dup_keys = dup_keys[at].load(std::memory_order_relaxed),
                    .dup_bytes = dup_bytes[at].load(std::memory_order_relaxed),
                    .dup_batch_keys =
                        dup_batch_keys[at].load(std::memory_order_relaxed),
                    .dup_batch_bytes =
                        dup_batch_bytes[at].load(std::memory_order_relaxed)};
        }
    };
    Observed get_observed;
    // Reader-side whole-batch SSD read coalescing (read-coalescing.md 3.5, 7):
    // [0] ssd_local, [1] ssd_remote; rendered only when enabled.
    struct Coalesced {
        std::atomic<bool> on{false};
        std::array<Counter, 2> keys{}, bytes{};
        Counter fallbacks{0};
        Histogram copy_us{prom::kFineLatencyBucketsUs};
        void Add(size_t at, uint64_t k, uint64_t b) {
            keys[at].fetch_add(k, std::memory_order_relaxed);
            bytes[at].fetch_add(b, std::memory_order_relaxed);
        }
    };
    Coalesced get_coalesced;
    // SSD reads in a get that are not entered into observe/coalesce tables:
    // direct EC decode and post-failure EC rereads, Backup Read's second round,
    // and fallback rereads after a leader abandoned its flight.
    enum class Skipped : uint8_t { kEc = 0, kBackupRead, kFallback };
    std::array<Counter, 3> coalesce_skipped{};
    void Skip(Skipped why, uint64_t keys) {
        coalesce_skipped[static_cast<size_t>(why)].fetch_add(
            keys, std::memory_order_relaxed);
    }

    // Erasure coding's decode reads (erasure-coding.md 5.2, D5), 2.0's own:
    // each from its start, its waits for the decode staging included, until
    // its values are in the caller's buffers; and each of those waits.
    // Written with the EC metrics (RealClient::RenderMetrics), not by Render
    // below: nothing of EC while it has never been on.
    Histogram ec_decode_us{prom::kFineLatencyBucketsUs};
    Histogram ec_decode_staging_wait_us{prom::kFineLatencyBucketsUs};

    // 1 when this process went on with the client id of the one before.
    std::atomic<bool> client_id_reused{false};
};

// Elapsed since `start`.
inline std::chrono::microseconds Since(
    std::chrono::steady_clock::time_point start) {
    return std::chrono::duration_cast<std::chrono::microseconds>(
        std::chrono::steady_clock::now() - start);
}

// Writes `metrics`.
void Render(prom::Writer& w, const ClientMetrics& metrics);
// Writes a local engine's Stats, prefixed mooncake_local_engine_.
void Render(prom::Writer& w, const local_engine::Stats& stats);

}  // namespace mooncake::v2::real_client
