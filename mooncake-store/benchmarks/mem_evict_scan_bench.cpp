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

// Memory eviction at a production key count, for the memory-object index
// (docs/source/design/store/master-memory-object-index.md): many disk-only
// objects, a memory tier held at its high watermark by a steady stream of
// puts, every put offloaded as an mc-client would, and readers timing
// BatchGetReplicaList / BatchExistKey meanwhile.
//
// Only the public MasterService API is used, so the same source builds
// against a master with or without the index. The master's eviction thread
// runs as in production; its [EVICT-RESULT] lines go to the glog INFO file
// in --out_dir. Output there:
//   calls.csv     epoch_us,op,keys,latency_us   (op: 0 get, 1 exist)
//   progress.csv  epoch_ms,phase,keys,memory_ratio,puts,put_failures,rss_gib
//
// --global_lru turns on enable_global_lru_eviction: a read whose lease moves
// into a later 10 s cell moves the object to the tail of its memory list,
// and memory eviction goes by lease over all the shards
// (master-memory-eviction-lease-lru.md). Run with it on and off to compare
// the eviction tasks and what they cost the batch queries.
//
// Example (large-scale production cluster, about 130 GB of master memory):
//   mem_evict_scan_bench --disk_keys=120000000 --memory_gib=3072 \
//       --duration_s=1200 --out_dir=/data/run
#include <glog/logging.h>
#include <unistd.h>

#include <algorithm>
#include <atomic>
#include <chrono>
#include <cinttypes>
#include <cstdint>
#include <cstdio>
#include <fstream>
#include <memory>
#include <random>
#include <string>
#include <thread>
#include <vector>

#include "gflags/gflags.h"
#include "master_service.h"
#include "types.h"

DEFINE_uint64(disk_keys, 120000000, "Disk-only objects registered first");
DEFINE_uint64(memory_gib, 3072, "Memory tier capacity over all segments");
DEFINE_uint32(segments, 8, "Memory segments, one client each");
DEFINE_uint64(object_kib, 218, "Size of each object");
DEFINE_double(high_watermark, 0.8, "eviction_high_watermark_ratio");
DEFINE_double(eviction_ratio, 0.1, "eviction_ratio (low = high - ratio)");
DEFINE_uint32(register_threads, 8, "Threads registering disk-only objects");
DEFINE_uint32(register_batch, 20000, "Keys per NotifyOffloadSuccess");
DEFINE_uint32(writer_threads, 8, "Threads putting memory objects");
DEFINE_double(put_rate, 6500, "Puts per second in the measured phase");
DEFINE_uint32(duration_s, 1200, "Length of the measured phase");
DEFINE_uint32(reader_threads, 8, "Threads timing batch queries");
DEFINE_double(get_rate, 250, "BatchGetReplicaList calls per second");
DEFINE_double(exist_rate, 190, "BatchExistKey calls per second");
DEFINE_uint32(keys_per_call, 256, "Keys per batch query");
DEFINE_uint32(offload_interval_ms, 200, "Offload heartbeat period");
DEFINE_string(out_dir, ".", "Where calls.csv, progress.csv and logs go");
DEFINE_bool(global_lru, true, "enable_global_lru_eviction");
DEFINE_uint32(batch_window_sec, 10, "memory_eviction_batch_window_sec");
DEFINE_uint32(evict_threads, 16, "memory_eviction_threads");
DEFINE_uint32(max_per_lock, 256, "memory_eviction_max_objects_per_lock");

namespace mooncake::benchmarks {
namespace {

using Clock = std::chrono::steady_clock;

int64_t EpochUs() {
    return std::chrono::duration_cast<std::chrono::microseconds>(
               std::chrono::system_clock::now().time_since_epoch())
        .count();
}

uint64_t SplitMix64(uint64_t x) {
    x += 0x9e3779b97f4a7c15ULL;
    x = (x ^ (x >> 30)) * 0xbf58476d1ce4e5b9ULL;
    x = (x ^ (x >> 27)) * 0x94d049bb133111ebULL;
    return x ^ (x >> 31);
}

// Shaped like a production key, <tag>_<model>_<page hash>_<pp rank>_k (96
// bytes). `memory`: the objects put to memory, else the disk-only ones.
std::string MakeKey(bool memory, uint64_t i) {
    const uint64_t seed = i * 2 + (memory ? 1 : 0);
    char buf[160];
    std::snprintf(buf, sizeof(buf),
                  "bench-evict-workload-kvpage_%016" PRIx64 "%016" PRIx64
                  "%016" PRIx64 "%016" PRIx64 "_%u_k",
                  SplitMix64(seed), SplitMix64(seed + 1), SplitMix64(seed + 2),
                  SplitMix64(seed + 3), static_cast<unsigned>(i % 8));
    return buf;
}

double RssGib() {
    std::ifstream statm("/proc/self/statm");
    uint64_t pages = 0, resident = 0;
    statm >> pages >> resident;
    return static_cast<double>(resident) * sysconf(_SC_PAGESIZE) /
           (1024.0 * 1024 * 1024);
}

struct Client {
    UUID id;
    std::string segment;
};

struct Call {
    int64_t epoch_us;
    uint32_t latency_us;
    uint16_t keys;
    uint8_t op;
};

class Bench {
   public:
    Bench() : service_(MakeConfig()) {}

    bool Run() {
        if (!Mount()) return false;
        phase_ = "register";
        std::thread progress([this] { Progress(); });
        const bool ok = RegisterDiskOnly() && Fill() && Measure();
        stop_progress_ = true;
        progress.join();
        WriteCalls();
        return ok;
    }

   private:
    static MasterServiceConfig MakeConfig() {
        MasterServiceConfig config;
        config.eviction_high_watermark_ratio = FLAGS_high_watermark;
        config.eviction_ratio = FLAGS_eviction_ratio;
        config.enable_offload = true;
        config.offload_on_evict = false;
        config.enable_global_lru_eviction = FLAGS_global_lru;
        config.memory_eviction_batch_window_sec = FLAGS_batch_window_sec;
        config.memory_eviction_threads = FLAGS_evict_threads;
        config.memory_eviction_max_objects_per_lock = FLAGS_max_per_lock;
        // No pings in process: keep the clients alive for the whole run.
        config.client_live_ttl_sec = 24 * 3600;
        return config;
    }

    uint64_t ObjectSize() const { return FLAGS_object_kib * 1024; }

    bool Mount() {
        const uint64_t size = (FLAGS_memory_gib << 30) / FLAGS_segments;
        for (uint32_t i = 0; i < FLAGS_segments; ++i) {
            Client client{generate_uuid(), "bench-seg-" + std::to_string(i)};
            Segment segment;
            segment.id = generate_uuid();
            segment.name = client.segment;
            // Address space only: the master hands out ranges, nothing is
            // touched.
            segment.base = (uint64_t{1} << 44) + i * (size + (1ULL << 32));
            segment.size = size;
            segment.te_endpoint = segment.name;
            if (!service_.MountSegment(segment, client.id).has_value() ||
                !service_.MountLocalDiskSegment(client.id, true).has_value()) {
                LOG(ERROR) << "mount failed for " << segment.name;
                return false;
            }
            capacity_ += size;
            clients_.push_back(std::move(client));
        }
        return true;
    }

    StorageObjectMetadata DiskMetadata(const Client& client) const {
        StorageObjectMetadata metadata;
        metadata.bucket_id = 0;
        metadata.offset = 0;
        metadata.key_size = 96;
        metadata.data_size = static_cast<int64_t>(ObjectSize());
        metadata.transport_endpoint = client.segment + "-disk";
        return metadata;
    }

    // Disk-only objects, as a rescan of the clients' disks registers them.
    bool RegisterDiskOnly() {
        const auto start = Clock::now();
        std::atomic<bool> failed{false};
        std::vector<std::thread> threads;
        const uint64_t per_thread =
            (FLAGS_disk_keys + FLAGS_register_threads - 1) /
            FLAGS_register_threads;
        for (uint32_t t = 0; t < FLAGS_register_threads; ++t) {
            threads.emplace_back([&, t] {
                const Client& client = clients_[t % clients_.size()];
                const uint64_t begin = t * per_thread;
                const uint64_t end =
                    std::min<uint64_t>(FLAGS_disk_keys, begin + per_thread);
                std::vector<OffloadTaskItem> tasks;
                std::vector<StorageObjectMetadata> metadatas;
                for (uint64_t i = begin; i < end && !failed;) {
                    tasks.clear();
                    metadatas.clear();
                    for (; i < end && tasks.size() < FLAGS_register_batch;
                         ++i) {
                        tasks.push_back(
                            {.tenant_id = TenantId::Default().value(),
                             .key = MakeKey(false, i),
                             .size = static_cast<int64_t>(ObjectSize())});
                        metadatas.push_back(DiskMetadata(client));
                    }
                    if (!service_
                             .NotifyOffloadSuccess(client.id, tasks, metadatas)
                             .has_value()) {
                        LOG(ERROR) << "registering disk-only keys failed";
                        failed = true;
                    }
                    registered_ += tasks.size();
                }
            });
        }
        for (auto& thread : threads) thread.join();
        LOG(INFO) << "[BENCH] registered " << registered_.load()
                  << " disk-only keys in "
                  << std::chrono::duration<double>(Clock::now() - start).count()
                  << " s, key count " << service_.GetKeyCount();
        return !failed;
    }

    double MemoryRatio() {
        uint64_t used = 0;
        for (const auto& client : clients_) {
            auto usage = service_.QuerySegments(client.segment);
            if (usage.has_value()) used += usage->first;
        }
        return static_cast<double>(used) / static_cast<double>(capacity_);
    }

    void Put(uint32_t writer) {
        const Client& client = clients_[writer % clients_.size()];
        const uint64_t i = next_put_++;
        const std::string key = MakeKey(true, i);
        ReplicateConfig config;
        config.replica_num = 1;
        config.preferred_segment = client.segment;
        if (!service_
                 .PutStart(client.id, key, TenantId::Default(), ObjectSize(),
                           config)
                 .has_value()) {
            ++put_failures_;
            return;
        }
        if (!service_
                 .PutEnd(client.id, key, TenantId::Default(),
                         ReplicaType::MEMORY)
                 .has_value()) {
            ++put_failures_;
            return;
        }
        ++puts_;
    }

    // As each mc-client: offloads what the master queued for it.
    void Offload(const Client& client) {
        while (!stop_offload_) {
            auto tasks = service_.OffloadObjectHeartbeat(client.id, true);
            if (!tasks.has_value() || tasks->empty()) {
                std::this_thread::sleep_for(
                    std::chrono::milliseconds(FLAGS_offload_interval_ms));
                continue;
            }
            std::vector<StorageObjectMetadata> metadatas(tasks->size(),
                                                         DiskMetadata(client));
            service_.NotifyOffloadSuccess(client.id, *tasks, metadatas);
        }
    }

    // Puts as fast as the writers go until memory reaches the high
    // watermark, offloading meanwhile.
    bool Fill() {
        phase_ = "fill";
        for (const auto& client : clients_) {
            offloaders_.emplace_back([this, &client] { Offload(client); });
        }
        const auto start = Clock::now();
        std::atomic<bool> full{false};
        std::vector<std::thread> writers;
        for (uint32_t w = 0; w < FLAGS_writer_threads; ++w) {
            writers.emplace_back([&, w] {
                while (!full) {
                    for (int n = 0; n < 256 && !full; ++n) Put(w);
                }
            });
        }
        while (MemoryRatio() < FLAGS_high_watermark - 0.01) {
            std::this_thread::sleep_for(std::chrono::milliseconds(200));
        }
        full = true;
        for (auto& writer : writers) writer.join();
        LOG(INFO) << "[BENCH] filled to " << MemoryRatio() << " with "
                  << puts_.load() << " puts in "
                  << std::chrono::duration<double>(Clock::now() - start).count()
                  << " s, key count " << service_.GetKeyCount();
        return true;
    }

    std::vector<std::string> ReadKeys(std::mt19937_64& rng) {
        std::vector<std::string> keys;
        keys.reserve(FLAGS_keys_per_call);
        const uint64_t put = next_put_.load();
        // The memory objects are about the latest puts; reads go half to
        // them, half to the disk-only objects.
        const uint64_t window = std::max<uint64_t>(
            1, static_cast<uint64_t>(FLAGS_high_watermark *
                                     static_cast<double>(capacity_) /
                                     static_cast<double>(ObjectSize())));
        for (uint32_t k = 0; k < FLAGS_keys_per_call; ++k) {
            if (FLAGS_disk_keys == 0 || (rng() & 1)) {
                const uint64_t lo = put > window ? put - window : 0;
                keys.push_back(MakeKey(true, lo + rng() % (put - lo + 1)));
            } else {
                keys.push_back(MakeKey(false, rng() % FLAGS_disk_keys));
            }
        }
        return keys;
    }

    void Read(uint32_t reader, Clock::time_point end) {
        std::mt19937_64 rng(SplitMix64(reader + 1));
        const double rate = (FLAGS_get_rate + FLAGS_exist_rate) /
                            static_cast<double>(FLAGS_reader_threads);
        const auto period = std::chrono::duration_cast<Clock::duration>(
            std::chrono::duration<double>(1.0 / rate));
        auto next = Clock::now();
        std::vector<Call>& calls = calls_[reader];
        std::uniform_real_distribution<double> mix(
            0.0, FLAGS_get_rate + FLAGS_exist_rate);
        while (Clock::now() < end) {
            std::this_thread::sleep_until(next);
            next += period;
            auto keys = ReadKeys(rng);
            const bool get = mix(rng) < FLAGS_get_rate;
            const int64_t epoch_us = EpochUs();
            const auto t0 = Clock::now();
            if (get) {
                auto result =
                    service_.BatchGetReplicaList(keys, TenantId::Default());
                (void)result;
            } else {
                auto result = service_.BatchExistKey(keys, TenantId::Default());
                (void)result;
            }
            const auto us =
                std::chrono::duration_cast<std::chrono::microseconds>(
                    Clock::now() - t0)
                    .count();
            calls.push_back({epoch_us, static_cast<uint32_t>(us),
                             static_cast<uint16_t>(keys.size()),
                             static_cast<uint8_t>(get ? 0 : 1)});
        }
    }

    // Puts at --put_rate for --duration_s, readers timing their calls.
    bool Measure() {
        phase_ = "measure";
        // epoch_us ties the glog clock to calls.csv.
        LOG(INFO) << "[BENCH] measuring for " << FLAGS_duration_s
                  << " s, epoch_us=" << EpochUs();
        const auto end = Clock::now() + std::chrono::seconds(FLAGS_duration_s);
        calls_.resize(FLAGS_reader_threads);
        std::vector<std::thread> threads;
        for (uint32_t r = 0; r < FLAGS_reader_threads; ++r) {
            threads.emplace_back([this, r, end] { Read(r, end); });
        }
        const double per_writer =
            FLAGS_put_rate / static_cast<double>(FLAGS_writer_threads);
        const auto period = std::chrono::duration_cast<Clock::duration>(
            std::chrono::duration<double>(1.0 / per_writer));
        for (uint32_t w = 0; w < FLAGS_writer_threads; ++w) {
            threads.emplace_back([this, w, end, period] {
                auto next = Clock::now();
                while (Clock::now() < end) {
                    std::this_thread::sleep_until(next);
                    next += period;
                    Put(w);
                }
            });
        }
        for (auto& thread : threads) thread.join();
        stop_offload_ = true;
        for (auto& offloader : offloaders_) offloader.join();
        const auto touches = service_.MemoryLruTouchesForTesting();
        LOG(INFO) << "[BENCH] done: puts " << puts_.load() << ", put failures "
                  << put_failures_.load() << ", key count "
                  << service_.GetKeyCount() << ", global_lru "
                  << FLAGS_global_lru << ", touches " << touches.touches
                  << ", touch waits " << touches.waits;
        return true;
    }

    void Progress() {
        std::ofstream out(FLAGS_out_dir + "/progress.csv");
        out << "epoch_ms,phase,keys,memory_ratio,puts,put_failures,"
               "registered,rss_gib\n";
        while (!stop_progress_) {
            out << EpochUs() / 1000 << ',' << phase_.load() << ','
                << service_.GetKeyCount() << ',' << MemoryRatio() << ','
                << puts_.load() << ',' << put_failures_.load() << ','
                << registered_.load() << ',' << RssGib() << '\n';
            out.flush();
            for (int i = 0; i < 50 && !stop_progress_; ++i) {
                std::this_thread::sleep_for(std::chrono::milliseconds(100));
            }
        }
    }

    void WriteCalls() {
        std::ofstream out(FLAGS_out_dir + "/calls.csv");
        out << "epoch_us,op,keys,latency_us\n";
        for (const auto& calls : calls_) {
            for (const auto& call : calls) {
                out << call.epoch_us << ',' << static_cast<int>(call.op) << ','
                    << call.keys << ',' << call.latency_us << '\n';
            }
        }
    }

    MasterService service_;
    std::vector<Client> clients_;
    uint64_t capacity_{0};
    std::atomic<const char*> phase_{"mount"};
    std::atomic<uint64_t> registered_{0};
    std::atomic<uint64_t> next_put_{0};
    std::atomic<uint64_t> puts_{0};
    std::atomic<uint64_t> put_failures_{0};
    std::atomic<bool> stop_offload_{false};
    std::atomic<bool> stop_progress_{false};
    std::vector<std::thread> offloaders_;
    std::vector<std::vector<Call>> calls_;
};

}  // namespace
}  // namespace mooncake::benchmarks

int main(int argc, char** argv) {
    gflags::ParseCommandLineFlags(&argc, &argv, true);
    FLAGS_log_dir = FLAGS_out_dir;
    FLAGS_logtostderr = false;
    FLAGS_alsologtostderr = false;
    google::InitGoogleLogging("mem_evict_scan_bench");
    bool ok = false;
    {
        auto bench = std::make_unique<mooncake::benchmarks::Bench>();
        ok = bench->Run();
        google::FlushLogFiles(google::GLOG_INFO);
        std::fflush(nullptr);
        // Freeing a hundred million objects takes minutes and measures
        // nothing.
        _exit(ok ? 0 : 1);
    }
}
