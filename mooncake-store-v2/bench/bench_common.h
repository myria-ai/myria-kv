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

// Shared workload for comparing the 2.0 bucket local engine with the 1.x
// BucketStorageBackend (local-engine.md, step 4). Each engine gets its own
// binary, so 1.x and 2.0 code never meet in one process; both run exactly
// the workload defined here and print results in the same format.
//
// Phases, each on a fresh directory state described below:
//   write: write --data_gb of values in batches of --batch_keys, nothing
//          evicted.
//   read:  random batched reads over everything written, --read_inflight
//          batches of --read_batch keys in flight, for --read_seconds.
//   evict: capacity --evict_capacity_gb, filled to just under the high
//          watermark, then writes continue (at --evict_write_mbps, 0 for as
//          fast as possible) so eviction runs all the time, while reads like
//          the read phase hit keys written recently enough to survive. Each
//          eviction notice takes --notify_ms, standing in for the master RPC.
//
// Values follow a typical large-LLM serving workload: one page is a "k" value of
// 419,840 B and an "indexer" value of 84,480 B, keys about 110 B, 500 keys a
// bucket.
#pragma once

#include <sys/resource.h>
#include <unistd.h>

#include <algorithm>
#include <atomic>
#include <chrono>
#include <cstdint>
#include <cstdio>
#include <cstdlib>
#include <cstring>
#include <filesystem>
#include <fstream>
#include <map>
#include <mutex>
#include <string>
#include <thread>
#include <vector>

namespace bench {

inline constexpr uint64_t kGiB = 1ULL << 30;
inline constexpr uint64_t kMiB = 1ULL << 20;
inline constexpr size_t kValueSizes[2] = {419840, 84480};

struct Config {
    std::string path = "/tmp/local_engine_bench";
    std::string phases = "write,read,evict";
    double data_gb = 8;
    size_t batch_keys = 500;
    // 1.x: threads calling BatchOffload. 2.0: puts in flight.
    size_t write_concurrency = 4;
    size_t read_batch = 16;
    // 1.x: threads calling BatchLoad. 2.0: get batches in flight.
    size_t read_inflight = 64;
    double read_seconds = 20;
    double evict_capacity_gb = 8;
    double evict_seconds = 30;
    double evict_write_mbps = 0;
    double notify_ms = 1;
    // Fraction of capacity, newest first, that eviction reads come from;
    // eviction stops at 0.8, so these are not evicted. Capacity must be
    // well above write_concurrency buckets: 1.x reserves room for every
    // write in flight and evicts that much deeper.
    double evict_read_window = 0.4;
    uint64_t seed = 1;
    // 2.0: pass the read buffers and the value source to the engine as
    // Options::fixed_buffers.
    bool fixed_buffers = true;
    // 2.0: Options::max_open_files; 0 for the default.
    size_t max_open_files = 0;
    // 2.0: Options::worker_threads.
    size_t worker_threads = 4;
    // scale_write / scale_open: keys in all, and their value size (0 for
    // the prod sizes).
    uint64_t scale_keys = 16'000'000;
    size_t value_size = 0;
    // Keep the directory at exit, for a later run to open.
    bool keep = false;
    // Least recently used buckets go first (prod), not the oldest.
    bool lru = false;
    // scale_open: one full scan, started with the reads and writes, each
    // batch asked for as soon as the last one arrived.
    bool scan = false;
    // Options::sq_poll_idle_ms.
    unsigned sq_poll_ms = 1;

    static Config Parse(int argc, char** argv) {
        Config c;
        for (int i = 1; i < argc; ++i) {
            std::string arg = argv[i];
            auto eq = arg.find('=');
            if (arg.rfind("--", 0) != 0 || eq == std::string::npos) {
                Die("bad argument " + arg);
            }
            std::string name = arg.substr(2, eq - 2);
            std::string v = arg.substr(eq + 1);
            if (name == "path")
                c.path = v;
            else if (name == "phases")
                c.phases = v;
            else if (name == "data_gb")
                c.data_gb = std::stod(v);
            else if (name == "batch_keys")
                c.batch_keys = std::stoul(v);
            else if (name == "write_concurrency")
                c.write_concurrency = std::stoul(v);
            else if (name == "read_batch")
                c.read_batch = std::stoul(v);
            else if (name == "read_inflight")
                c.read_inflight = std::stoul(v);
            else if (name == "read_seconds")
                c.read_seconds = std::stod(v);
            else if (name == "evict_capacity_gb")
                c.evict_capacity_gb = std::stod(v);
            else if (name == "evict_seconds")
                c.evict_seconds = std::stod(v);
            else if (name == "evict_write_mbps")
                c.evict_write_mbps = std::stod(v);
            else if (name == "notify_ms")
                c.notify_ms = std::stod(v);
            else if (name == "evict_read_window")
                c.evict_read_window = std::stod(v);
            else if (name == "seed")
                c.seed = std::stoull(v);
            else if (name == "fixed_buffers")
                c.fixed_buffers = std::stoi(v) != 0;
            else if (name == "max_open_files")
                c.max_open_files = std::stoul(v);
            else if (name == "worker_threads")
                c.worker_threads = std::stoul(v);
            else if (name == "scale_keys")
                c.scale_keys = std::stoull(v);
            else if (name == "value_size")
                c.value_size = std::stoul(v);
            else if (name == "keep")
                c.keep = std::stoi(v) != 0;
            else if (name == "lru")
                c.lru = std::stoi(v) != 0;
            else if (name == "scan")
                c.scan = std::stoi(v) != 0;
            else if (name == "sq_poll_ms")
                c.sq_poll_ms = std::stoul(v);
            else
                Die("unknown flag --" + name);
        }
        return c;
    }
    bool Has(const std::string& phase) const {
        return ("," + phases + ",").find("," + phase + ",") !=
               std::string::npos;
    }

    [[noreturn]] static void Die(const std::string& msg) {
        std::fprintf(stderr, "bench: %s\n", msg.c_str());
        std::exit(2);
    }
};

// Keys and sizes: batch b, slot j. Even slots are "k" values, odd ones
// "indexer" values of the same page.
inline std::string Key(uint64_t batch, size_t slot) {
    char buf[160];
    const uint64_t page = batch * 100000 + slot / 2;
    std::snprintf(
        buf, sizeof(buf),
        "bench-kv-workload-01_model-large_%016llx%016llx%016llx%016llx_"
        "%d_%s",
        static_cast<unsigned long long>(page * 0x9e3779b97f4a7c15ULL),
        static_cast<unsigned long long>(page),
        static_cast<unsigned long long>(~page),
        static_cast<unsigned long long>(page ^ 0x5bd1e995ULL),
        static_cast<int>(page % 8), slot % 2 == 0 ? "k" : "indexer");
    return buf;
}
// Set from --value_size: every value is this large instead.
inline size_t g_value_size = 0;
inline size_t ValueSize(size_t slot) {
    return g_value_size ? g_value_size : kValueSizes[slot % 2];
}
inline uint64_t BatchBytes(size_t batch_keys) {
    if (g_value_size) return batch_keys * g_value_size;
    return (batch_keys / 2) * (kValueSizes[0] + kValueSizes[1]) +
           (batch_keys % 2) * kValueSizes[0];
}

inline char* AlignedAlloc(size_t size) {
    void* p = nullptr;
    if (posix_memalign(&p, 4096, (size + 4095) & ~size_t{4095}) != 0) {
        Config::Die("out of memory");
    }
    return static_cast<char*>(p);
}

// Source data for writes: one buffer per value size, shared by every key.
struct ValueSource {
    char* data[2];
    ValueSource() {
        for (int i = 0; i < 2; ++i) {
            data[i] = AlignedAlloc(kValueSizes[i]);
            for (size_t j = 0; j < kValueSizes[i]; ++j) {
                data[i][j] = static_cast<char>(j * 131 + i);
            }
        }
    }
    ~ValueSource() {
        std::free(data[0]);
        std::free(data[1]);
    }
    char* For(size_t slot) const { return data[slot % 2]; }
};

using Clock = std::chrono::steady_clock;
inline double Seconds(Clock::duration d) {
    return std::chrono::duration<double>(d).count();
}

// Latencies in microseconds; append from one thread, or lock.
struct Latencies {
    std::mutex mu;
    std::vector<uint32_t> us;
    void Add(Clock::duration d) {
        auto v =
            std::chrono::duration_cast<std::chrono::microseconds>(d).count();
        std::lock_guard lock(mu);
        us.push_back(static_cast<uint32_t>(v));
    }
    double Pct(double p) {
        if (us.empty()) return 0;
        size_t i = std::min(us.size() - 1, static_cast<size_t>(p * us.size()));
        std::nth_element(us.begin(), us.begin() + i, us.end());
        return us[i] / 1000.0;
    }
};

inline double CpuSeconds() {
    rusage ru{};
    getrusage(RUSAGE_SELF, &ru);
    return ru.ru_utime.tv_sec + ru.ru_utime.tv_usec / 1e6 + ru.ru_stime.tv_sec +
           ru.ru_stime.tv_usec / 1e6;
}

// VmRSS and VmHWM of this process, in bytes.
inline std::pair<uint64_t, uint64_t> Rss() {
    std::ifstream in("/proc/self/status");
    std::string line;
    uint64_t rss = 0, hwm = 0;
    while (std::getline(in, line)) {
        if (line.rfind("VmRSS:", 0) == 0)
            rss = std::stoull(line.substr(6)) << 10;
        if (line.rfind("VmHWM:", 0) == 0)
            hwm = std::stoull(line.substr(6)) << 10;
    }
    return {rss, hwm};
}

inline size_t OpenFds() {
    size_t n = 0;
    for ([[maybe_unused]] const auto& e :
         std::filesystem::directory_iterator("/proc/self/fd")) {
        ++n;
    }
    return n;
}

inline int ThreadCount() {
    std::ifstream in("/proc/self/status");
    std::string line;
    while (std::getline(in, line)) {
        if (line.rfind("Threads:", 0) == 0) return std::atoi(line.c_str() + 8);
    }
    return 0;
}

// Samples the thread count (io_uring io-wq workers included) during a phase.
class ThreadSampler {
   public:
    ThreadSampler()
        : thread_([this] {
              while (!stop_) {
                  max_ = std::max(max_.load(), ThreadCount());
                  std::this_thread::sleep_for(std::chrono::milliseconds(50));
              }
          }) {}
    int Stop() {
        stop_ = true;
        thread_.join();
        return max_;
    }

   private:
    std::atomic<bool> stop_{false};
    std::atomic<int> max_{0};
    std::thread thread_;
};

// What a phase measured; printed as one line of text and one JSON line.
struct Result {
    std::string engine;
    std::string phase;
    double seconds = 0;
    uint64_t bytes = 0;
    uint64_t ops = 0;          // batches
    uint64_t errors = 0;       // failed items (reads: other than not found)
    uint64_t not_found = 0;    // 2.0: per key; 1.x: per batch
    uint64_t write_bytes = 0;  // evict phase: bytes written meanwhile
    uint64_t evicted_keys = 0;
    double cpu_seconds = 0;
    int max_threads = 0;
    Latencies* lat = nullptr;

    void Print() const {
        const double gbps = bytes / seconds / kGiB;
        double p50 = 0, p99 = 0, p999 = 0, pmax = 0;
        if (lat != nullptr) {
            p50 = lat->Pct(0.5);
            p99 = lat->Pct(0.99);
            p999 = lat->Pct(0.999);
            pmax = lat->Pct(1.0);
        }
        std::printf(
            "%-3s %-6s %7.2f GiB/s  %8.0f batch/s  p50 %7.2f ms  p99 %7.2f ms  "
            "p999 %7.2f ms  max %7.2f ms  cpu %5.2f core (%.2f cpu-s/GiB)  "
            "threads %d  err %llu  nf %llu",
            engine.c_str(), phase.c_str(), gbps, ops / seconds, p50, p99, p999,
            pmax, cpu_seconds / seconds,
            bytes ? cpu_seconds / (double(bytes) / kGiB) : 0.0, max_threads,
            static_cast<unsigned long long>(errors),
            static_cast<unsigned long long>(not_found));
        if (write_bytes > 0 || evicted_keys > 0) {
            std::printf("  write %.2f GiB/s  evicted %llu",
                        write_bytes / seconds / kGiB,
                        static_cast<unsigned long long>(evicted_keys));
        }
        std::printf("\n");
        std::printf(
            "JSON {\"engine\":\"%s\",\"phase\":\"%s\",\"seconds\":%.3f,"
            "\"gibps\":%.4f,\"batch_per_s\":%.1f,\"p50_ms\":%.3f,"
            "\"p99_ms\":%.3f,\"p999_ms\":%.3f,\"max_ms\":%.3f,"
            "\"cpu_cores\":%.3f,\"max_threads\":%d,\"errors\":%llu,"
            "\"not_found\":%llu,\"write_gibps\":%.4f,\"evicted_keys\":%llu}\n",
            engine.c_str(), phase.c_str(), seconds, gbps, ops / seconds, p50,
            p99, p999, pmax, cpu_seconds / seconds, max_threads,
            static_cast<unsigned long long>(errors),
            static_cast<unsigned long long>(not_found),
            write_bytes / seconds / kGiB,
            static_cast<unsigned long long>(evicted_keys));
        std::fflush(stdout);
    }
};

// Paces a writer to `mbps`; 0 is unpaced.
class Pacer {
   public:
    explicit Pacer(double mbps) : mbps_(mbps), start_(Clock::now()) {}
    // How long to wait before writing more, given `bytes` written so far.
    Clock::duration Wait(uint64_t bytes) const {
        if (mbps_ <= 0) return Clock::duration::zero();
        auto due =
            start_ + std::chrono::duration_cast<Clock::duration>(
                         std::chrono::duration<double>(bytes / (mbps_ * kMiB)));
        auto now = Clock::now();
        return due > now ? due - now : Clock::duration::zero();
    }

   private:
    double mbps_;
    Clock::time_point start_;
};

inline void ResetDir(const std::string& path) {
    std::error_code ec;
    std::filesystem::remove_all(path, ec);
    std::filesystem::create_directories(path, ec);
    if (ec) Config::Die("cannot create " + path + ": " + ec.message());
}

// Writes back dirty pages so one phase's writeback does not land in the
// next phase's numbers.
inline void SyncDisk() { ::sync(); }

// xorshift; one per thread.
struct Rng {
    uint64_t s;
    explicit Rng(uint64_t seed) : s(seed * 0x9e3779b97f4a7c15ULL | 1) {}
    uint64_t Next() {
        s ^= s << 13;
        s ^= s >> 7;
        s ^= s << 17;
        return s;
    }
    uint64_t Below(uint64_t n) { return n == 0 ? 0 : Next() % n; }
};

}  // namespace bench
