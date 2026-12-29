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

// 1.x side of the local engine comparison; see bench_common.h. Drives
// BucketStorageBackend the way the 1.x client does: synchronous calls from
// thread pools (write_concurrency offload threads, read_inflight load
// threads, as the block I/O pool), io_uring on (buffered writes, direct
// reads, as in prod), and watermark eviction from a heartbeat-like thread
// once a second. The eviction handler blocks for --notify_ms, as the master
// RPC does.
#include <glog/logging.h>

#include <set>

#include "bench_common.h"
#include "storage_backend.h"

using namespace bench;
using mooncake::BucketBackendConfig;
using mooncake::BucketEvictionPolicy;
using mooncake::BucketStorageBackend;
using mooncake::ErrorCode;
using mooncake::FileStorageConfig;
using mooncake::Slice;
using mooncake::StorageObjectMetadata;

namespace {

// Highest n such that batches [0, n) are all written.
class Committed {
   public:
    explicit Committed(uint64_t start) : next_(start) {}
    void Done(uint64_t batch) {
        std::lock_guard lock(mu_);
        done_.insert(batch);
        while (!done_.empty() && *done_.begin() == next_) {
            done_.erase(done_.begin());
            ++next_;
        }
        value_ = next_;
    }
    uint64_t Get() const { return value_; }

   private:
    std::mutex mu_;
    std::set<uint64_t> done_;
    uint64_t next_;
    std::atomic<uint64_t> value_{next_};
};

class Driver {
   public:
    Driver(const Config& config, const ValueSource& values)
        : config_(config), values_(values) {}

    // Seconds Init took.
    double Open(uint64_t max_total_size) {
        FileStorageConfig file;
        file.storage_filepath = config_.path;
        file.use_uring = true;
        file.total_keys_limit = 1'000'000'000;
        file.total_size_limit = int64_t{1} << 50;
        BucketBackendConfig bucket;
        bucket.bucket_keys_limit = config_.batch_keys;
        bucket.max_total_size = max_total_size;
        bucket.eviction_policy = max_total_size > 0
                                     ? BucketEvictionPolicy::FIFO
                                     : BucketEvictionPolicy::NONE;
        backend_ = std::make_unique<BucketStorageBackend>(file, bucket);
        const auto start = Clock::now();
        if (!backend_->Init()) Config::Die("Init failed");
        return Seconds(Clock::now() - start);
    }

    BucketStorageBackend::EvictionHandler EvictionHandler() {
        return [this](const std::vector<std::string>& keys)
                   -> tl::expected<void, ErrorCode> {
            evicted_ += keys.size();
            std::this_thread::sleep_for(
                std::chrono::duration<double, std::milli>(config_.notify_ms));
            return {};
        };
    }

    bool WriteBatch(uint64_t batch) {
        std::unordered_map<std::string, std::vector<Slice>> objects;
        for (size_t j = 0; j < config_.batch_keys; ++j) {
            objects.emplace(Key(batch, j), std::vector<Slice>{Slice{
                                               values_.For(j), ValueSize(j)}});
        }
        auto r = backend_->BatchOffload(
            objects,
            [](const std::vector<std::string>&,
               std::vector<StorageObjectMetadata>&) { return ErrorCode::OK; },
            EvictionHandler());
        if (!r) {
            write_errors_ += config_.batch_keys;
            return false;
        }
        return true;
    }

    // Writes batches from *next up to `last` on write_concurrency threads,
    // until `stop`. Returns bytes written.
    uint64_t Write(std::atomic<uint64_t>* next, uint64_t last,
                   Committed* committed, const Pacer* pacer,
                   const std::atomic<bool>* stop) {
        std::atomic<uint64_t> bytes{0};
        std::vector<std::thread> threads;
        for (size_t t = 0; t < config_.write_concurrency; ++t) {
            threads.emplace_back([&] {
                while (stop == nullptr || !*stop) {
                    if (pacer != nullptr) {
                        auto wait = pacer->Wait(bytes);
                        if (wait > Clock::duration::zero()) {
                            std::this_thread::sleep_for(
                                std::min<Clock::duration>(
                                    wait, std::chrono::milliseconds(5)));
                            continue;
                        }
                    }
                    const uint64_t batch = (*next)++;
                    if (batch >= last) break;
                    bytes += BatchBytes(config_.batch_keys);
                    WriteBatch(batch);
                    if (committed != nullptr) committed->Done(batch);
                }
            });
        }
        for (auto& t : threads) t.join();
        return bytes;
    }

    template <typename Pick>
    Result Read(const char* phase, double seconds, Pick pick,
                std::function<uint64_t()> background) {
        Latencies lat;
        Result result;
        result.engine = "1.x";
        result.phase = phase;
        std::atomic<uint64_t> bytes{0}, ops{0}, errors{0}, not_found{0};
        std::atomic<bool> stop{false};
        const uint64_t evicted_before = evicted_;
        const double cpu_before = CpuSeconds();
        ThreadSampler sampler;
        const auto start = Clock::now();

        uint64_t write_bytes = 0;
        std::thread writer;
        if (background) {
            writer = std::thread([&] { write_bytes = background(); });
        }
        std::vector<std::thread> threads;
        for (size_t t = 0; t < config_.read_inflight; ++t) {
            threads.emplace_back([&, t] {
                Rng rng(config_.seed * 1000 + t);
                std::vector<char*> buffers;
                // 1.x direct reads land the whole aligned range in the
                // buffer, so the caller leaves room as file_storage.cpp does:
                // align_up(size) + 2 pages.
                for (size_t i = 0; i < config_.read_batch; ++i) {
                    buffers.push_back(AlignedAlloc(kValueSizes[0] + 2 * 4096));
                }
                std::vector<uint32_t> mine;
                while (!stop) {
                    std::unordered_map<std::string, Slice> slices;
                    uint64_t batch_bytes = 0;
                    for (size_t i = 0; i < config_.read_batch; ++i) {
                        const uint64_t batch = pick(rng);
                        const size_t j = rng.Below(config_.batch_keys);
                        if (slices
                                .emplace(Key(batch, j),
                                         Slice{buffers[i], ValueSize(j)})
                                .second) {
                            batch_bytes += ValueSize(j);
                        }
                    }
                    const auto t0 = Clock::now();
                    auto r = backend_->BatchLoad(slices);
                    mine.push_back(static_cast<uint32_t>(
                        std::chrono::duration_cast<std::chrono::microseconds>(
                            Clock::now() - t0)
                            .count()));
                    ++ops;
                    if (r) {
                        bytes += batch_bytes;
                    } else if (r.error() == ErrorCode::INVALID_KEY ||
                               r.error() == ErrorCode::OBJECT_NOT_FOUND ||
                               r.error() == ErrorCode::BUCKET_NOT_FOUND) {
                        // A missing key is INVALID_KEY in 1.x, and it fails
                        // the whole batch: counted per batch.
                        ++not_found;
                    } else {
                        ++errors;
                    }
                }
                for (char* p : buffers) std::free(p);
                std::lock_guard lock(lat.mu);
                lat.us.insert(lat.us.end(), mine.begin(), mine.end());
            });
        }
        std::this_thread::sleep_for(std::chrono::duration<double>(seconds));
        stop = true;
        stop_writes_ = true;
        for (auto& t : threads) t.join();
        if (writer.joinable()) writer.join();

        result.seconds = Seconds(Clock::now() - start);
        result.max_threads = sampler.Stop();
        result.cpu_seconds = CpuSeconds() - cpu_before;
        result.bytes = bytes;
        result.ops = ops;
        result.errors = errors;
        result.not_found = not_found;
        result.write_bytes = write_bytes;
        result.evicted_keys = evicted_ - evicted_before;
        result.lat = &lat;
        result.Print();
        result.lat = nullptr;
        return result;
    }

    BucketStorageBackend& backend() { return *backend_; }
    uint64_t write_errors() const { return write_errors_; }
    std::atomic<bool> stop_writes_{false};

   private:
    const Config& config_;
    const ValueSource& values_;
    std::unique_ptr<BucketStorageBackend> backend_;
    std::atomic<uint64_t> evicted_{0};
    std::atomic<uint64_t> write_errors_{0};
};

}  // namespace

int main(int argc, char** argv) {
    google::InitGoogleLogging(argv[0]);
    google::InstallFailureSignalHandler();
    FLAGS_logtostderr = true;
    FLAGS_minloglevel = 1;
    const Config config = Config::Parse(argc, argv);
    g_value_size = config.value_size;
    ValueSource values;
    const uint64_t batch_bytes = BatchBytes(config.batch_keys);

    if (config.Has("write") || config.Has("read")) {
        const uint64_t batches =
            std::max<uint64_t>(1, config.data_gb * kGiB / batch_bytes);
        ResetDir(config.path);
        Driver driver(config, values);
        driver.Open(0);

        const double cpu_before = CpuSeconds();
        ThreadSampler sampler;
        const auto start = Clock::now();
        std::atomic<uint64_t> next{0};
        driver.Write(&next, batches, nullptr, nullptr, nullptr);
        // Buffered writes are on disk only after writeback; count it.
        SyncDisk();
        Result w;
        w.engine = "1.x";
        w.phase = "write";
        w.seconds = Seconds(Clock::now() - start);
        w.max_threads = sampler.Stop();
        w.cpu_seconds = CpuSeconds() - cpu_before;
        w.bytes = batches * batch_bytes;
        w.ops = batches;
        w.errors = driver.write_errors();
        if (config.Has("write")) w.Print();

        if (config.Has("read")) {
            driver.Read(
                "read", config.read_seconds,
                [batches](Rng& rng) { return rng.Below(batches); }, nullptr);
        }
    }

    if (config.Has("evict")) {
        const uint64_t capacity = config.evict_capacity_gb * kGiB;
        const uint64_t preload = capacity * 0.88 / batch_bytes;
        const uint64_t window = std::max<uint64_t>(
            1, capacity * config.evict_read_window / batch_bytes);
        ResetDir(config.path);
        Driver driver(config, values);
        driver.Open(capacity);
        std::atomic<uint64_t> next{0};
        driver.Write(&next, preload, nullptr, nullptr, nullptr);
        SyncDisk();
        // Each writer took one number past `preload` on its way out.
        next = preload;

        Committed committed(preload);
        Pacer pacer(config.evict_write_mbps);
        driver.Read(
            "evict", config.evict_seconds,
            [&committed, window](Rng& rng) {
                const uint64_t hi = committed.Get();
                const uint64_t lo = hi > window ? hi - window : 0;
                return lo + rng.Below(hi - lo);
            },
            [&] {
                // The heartbeat thread's watermark eviction, once a second.
                std::thread heartbeat([&] {
                    while (!driver.stop_writes_) {
                        driver.backend().EvictAboveDiskWatermark(
                            0.9, 0.8, driver.EvictionHandler());
                        for (int i = 0; i < 100 && !driver.stop_writes_; ++i) {
                            std::this_thread::sleep_for(
                                std::chrono::milliseconds(10));
                        }
                    }
                });
                uint64_t bytes = driver.Write(&next, UINT64_MAX, &committed,
                                              &pacer, &driver.stop_writes_);
                heartbeat.join();
                return bytes;
            });
        if (driver.write_errors() != 0) {
            std::printf("1.x evict: %llu write errors\n",
                        static_cast<unsigned long long>(driver.write_errors()));
        }
    }
    const uint64_t scale_batches =
        std::max<uint64_t>(1, config.scale_keys / config.batch_keys);
    auto report = [&](const char* what, double seconds) {
        const auto [rss, hwm] = Rss();
        std::printf(
            "1.x %-10s %8.2f s  rss %.2f GiB (%.0f B/key)  hwm %.2f "
            "GiB  fds %zu\n",
            what, seconds, double(rss) / kGiB,
            double(rss) / (scale_batches * config.batch_keys),
            double(hwm) / kGiB, OpenFds());
        std::fflush(stdout);
    };
    if (config.Has("scale_write")) {
        ResetDir(config.path);
        Driver driver(config, values);
        report("before", 0);
        driver.Open(0);
        const auto start = Clock::now();
        std::atomic<uint64_t> next{0};
        driver.Write(&next, scale_batches, nullptr, nullptr, nullptr);
        SyncDisk();
        report("written", Seconds(Clock::now() - start));
    }
    if (config.Has("scale_open")) {
        Driver driver(config, values);
        report("before", 0);
        const double seconds = driver.Open(0);
        report("opened", seconds);
    }
    if (!config.keep) {
        std::error_code ec;
        std::filesystem::remove_all(config.path, ec);
    }
    return 0;
}
