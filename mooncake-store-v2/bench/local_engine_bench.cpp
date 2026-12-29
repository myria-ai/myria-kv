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

// 2.0 side of the local engine comparison; see bench_common.h. One driver
// thread keeps the requests in flight and answers eviction notices after
// --notify_ms. The engine runs callbacks on its own threads; they only post
// to the driver thread, which does the bookkeeping, so that the engine's
// threads do no work of the benchmark's.
#include <condition_variable>
#include <cstring>
#include <deque>
#include <set>
#include <memory>
#include <mutex>

#include "bench_common.h"
#include "mooncake_v2/local_engine/local_engine.h"

namespace le = mooncake::v2::local_engine;
using mooncake::v2::ErrorCode;
using namespace bench;

namespace {

class Driver : public le::EvictionListener {
   public:
    Driver(const Config& config, const ValueSource& values)
        : config_(config), values_(values) {
        // Read buffers: one block-aligned slot each, in one arena that the
        // engine may register, a block longer than the largest value: long
        // enough for the engine to read the blocks around a value straight
        // in (LocalEngine::ReadCapacity), as a remote read's staging is.
        slot_bytes_ = (std::max(kValueSizes[0], g_value_size) + 2 * 4096 - 1) &
                      ~size_t{4095};
        arena_bytes_ = config_.read_inflight * config_.read_batch * slot_bytes_;
        arena_ = AlignedAlloc(arena_bytes_);
        std::memset(arena_, 0, arena_bytes_);
    }
    ~Driver() override {
        Close();
        std::free(arena_);
    }

    // Seconds Open took.
    double Open(uint64_t capacity) {
        auto engine = le::CreateLocalEngine("bucket");
        if (!engine) Config::Die("CreateLocalEngine failed");
        engine_ = std::move(engine.value());
        le::Options options;
        options.path = config_.path;
        options.capacity_bytes = capacity;
        options.bucket_max_keys = config_.batch_keys;
        options.max_open_files = config_.max_open_files;
        options.worker_threads = config_.worker_threads;
        if (config_.lru) {
            options.eviction_order = le::EvictionOrder::kLru;
        }
        options.sq_poll_idle_ms = config_.sq_poll_ms;
        // As a caller would: capacity over the average value size.
        const double average = g_value_size
                                   ? g_value_size
                                   : (kValueSizes[0] + kValueSizes[1]) / 2.0;
        options.expected_keys = static_cast<uint64_t>(capacity / average);
        if (config_.fixed_buffers) {
            options.fixed_buffers = {le::Slice{arena_, arena_bytes_}};
            for (int i = 0; i < 2; ++i) {
                options.fixed_buffers.push_back(le::Slice{
                    values_.data[i], (kValueSizes[i] + 4095) & ~size_t{4095}});
            }
        }
        const auto start = Clock::now();
        auto opened = engine_->Open(options, this);
        const double seconds = Seconds(Clock::now() - start);
        if (!opened) Config::Die("Open failed");
        return seconds;
    }
    void Close() {
        if (engine_ != nullptr) {
            Drive([this] { return notices_.empty(); });
            engine_->Close();
            engine_.reset();
        }
    }

    void OnEvicting(std::vector<le::ObjectInfo> items,
                    le::EvictDone done) override {
        const auto due =
            Clock::now() +
            std::chrono::duration_cast<Clock::duration>(
                std::chrono::duration<double, std::milli>(config_.notify_ms));
        Post([this, n = items.size(), due, done = std::move(done)] {
            evicted_ += n;
            notices_.push_back({due, done});
        });
    }

    uint64_t UsedBytes() const { return engine_->GetStats().used_bytes; }
    le::Stats GetStats() const {
        return engine_ ? engine_->GetStats() : le::Stats{};
    }
    void SetCommitted(uint64_t n) { committed_ = n; }

    // Writes batches [first, last), keeping write_concurrency puts in
    // flight. Stops early when `stop` returns true.
    template <typename Stop>
    void Write(uint64_t first, uint64_t last, const Pacer* pacer,
               uint64_t* written, Stop stop) {
        uint64_t next = first;
        size_t inflight = 0;
        uint64_t bytes = 0;
        auto submit = [&] {
            std::vector<le::PutItem> items(config_.batch_keys);
            for (size_t j = 0; j < items.size(); ++j) {
                items[j].key = Key(next, j);
                items[j].value = {le::Slice{values_.For(j), ValueSize(j)}};
            }
            ++inflight;
            const uint64_t batch = next++;
            engine_->SubmitPut(
                std::move(items), le::Priority::kP1,
                [this, &inflight, batch](std::vector<ErrorCode> results) {
                    Post([this, &inflight, batch, results] {
                        --inflight;
                        for (auto r : results) {
                            if (r != ErrorCode::OK) ++write_errors_;
                        }
                        MarkCommitted(batch);
                    });
                });
        };
        Drive([&] {
            while (inflight < config_.write_concurrency && next < last &&
                   !stop() &&
                   (pacer == nullptr ||
                    pacer->Wait(bytes) == Clock::duration::zero())) {
                submit();
                bytes += BatchBytes(config_.batch_keys);
            }
            return inflight == 0 && (next >= last || stop());
        });
        if (written != nullptr) *written = bytes;
    }

    // Reads random batches for `seconds`; `pick` chooses the source batch.
    // With `writer`, writes go on meanwhile (the evict phase).
    template <typename Pick>
    Result Read(const char* phase, double seconds, Pick pick,
                const Pacer* pacer, uint64_t write_from) {
        struct Slot {
            std::vector<char*> buffers;
            Clock::time_point start;
            uint64_t bytes = 0;
            bool busy = false;
        };
        std::vector<Slot> slots(config_.read_inflight);
        char* next_slot = arena_;
        for (auto& slot : slots) {
            for (size_t i = 0; i < config_.read_batch; ++i) {
                slot.buffers.push_back(next_slot);
                next_slot += slot_bytes_;
            }
        }
        Rng rng(config_.seed);
        Latencies lat;
        Result result;
        result.engine = "2.0";
        result.phase = phase;
        result.lat = nullptr;

        // Writes for the evict phase.
        uint64_t next_write = write_from;
        size_t writes_inflight = 0;
        uint64_t write_bytes = 0;

        const uint64_t evicted_before = evicted_;
        const le::Stats stats_before = engine_->GetStats();
        const double cpu_before = CpuSeconds();
        ThreadSampler sampler;
        const auto start = Clock::now();
        const auto end = start + std::chrono::duration_cast<Clock::duration>(
                                     std::chrono::duration<double>(seconds));
        bool stopping = false;
        size_t reads_inflight = 0;
        // The scan, if asked for: started on the first round.
        bool scan_started = false, scan_done = !config_.scan;
        uint64_t scan_keys = 0, scan_batches = 0;
        Clock::time_point scan_end;
        Drive([&] {
            const auto now = Clock::now();
            stopping = stopping || now >= end;
            if (!scan_started && config_.scan) {
                scan_started = true;
                engine_->SubmitScan(
                    [&](std::vector<le::ObjectInfo> batch, le::ScanNext next) {
                        Post([&, n = batch.size(), next = std::move(next)] {
                            scan_keys += n;
                            ++scan_batches;
                            next(true);
                        });
                    },
                    [&](ErrorCode) {
                        const auto t = Clock::now();
                        Post([&, t] {
                            scan_end = t;
                            scan_done = true;
                        });
                    });
            }
            while (pacer != nullptr && !stopping &&
                   writes_inflight < config_.write_concurrency &&
                   pacer->Wait(write_bytes) == Clock::duration::zero()) {
                std::vector<le::PutItem> items(config_.batch_keys);
                for (size_t j = 0; j < items.size(); ++j) {
                    items[j].key = Key(next_write, j);
                    items[j].value = {le::Slice{values_.For(j), ValueSize(j)}};
                }
                ++writes_inflight;
                const uint64_t batch = next_write++;
                write_bytes += BatchBytes(config_.batch_keys);
                engine_->SubmitPut(
                    std::move(items), le::Priority::kP1,
                    [this, &writes_inflight,
                     batch](std::vector<ErrorCode> results) {
                        Post([this, &writes_inflight, batch, results] {
                            --writes_inflight;
                            for (auto r : results) {
                                if (r != ErrorCode::OK) ++write_errors_;
                            }
                            MarkCommitted(batch);
                        });
                    });
            }
            for (auto& slot : slots) {
                if (slot.busy || stopping) continue;
                std::vector<le::GetItem> items(config_.read_batch);
                auto sizes = std::make_shared<std::vector<size_t>>();
                for (size_t i = 0; i < items.size(); ++i) {
                    const uint64_t batch = pick(rng);
                    const size_t j = rng.Below(config_.batch_keys);
                    items[i].key = Key(batch, j);
                    items[i].dest = le::Slice{slot.buffers[i], slot_bytes_};
                    sizes->push_back(ValueSize(j));
                }
                slot.busy = true;
                slot.start = Clock::now();
                ++reads_inflight;
                // Item results are counted on the engine's thread, the batch
                // is finished on the driver thread; the end time is taken
                // where the engine reports it.
                struct Counts {
                    std::atomic<uint64_t> bytes{0}, not_found{0}, errors{0};
                };
                auto counts = std::make_shared<Counts>();
                engine_->SubmitGet(
                    std::move(items), le::Priority::kP0,
                    [counts, sizes](size_t index, ErrorCode r, le::Slice) {
                        if (r == ErrorCode::OK) {
                            counts->bytes += (*sizes)[index];
                        } else if (r == ErrorCode::OBJECT_NOT_FOUND) {
                            ++counts->not_found;
                        } else {
                            ++counts->errors;
                        }
                    },
                    [&, s = &slot, counts] {
                        const auto end = Clock::now();
                        Post([&, s, counts, end] {
                            lat.us.push_back(static_cast<uint32_t>(
                                std::chrono::duration_cast<
                                    std::chrono::microseconds>(end - s->start)
                                    .count()));
                            result.bytes += counts->bytes;
                            result.not_found += counts->not_found;
                            result.errors += counts->errors;
                            ++result.ops;
                            s->busy = false;
                            --reads_inflight;
                        });
                    });
            }
            return stopping && reads_inflight == 0 && writes_inflight == 0 &&
                   scan_done;
        });
        if (config_.scan) {
            std::printf("2.0 scan       %.2f s  keys %llu  batches %llu\n",
                        Seconds(scan_end - start),
                        static_cast<unsigned long long>(scan_keys),
                        static_cast<unsigned long long>(scan_batches));
        }
        result.seconds = Seconds(Clock::now() - start);
        result.max_threads = sampler.Stop();
        result.cpu_seconds = CpuSeconds() - cpu_before;
        result.write_bytes = write_bytes;
        result.evicted_keys = evicted_ - evicted_before;
        result.lat = &lat;
        result.Print();
        result.lat = nullptr;
        PrintIoThread(phase, stats_before, engine_->GetStats(), result.seconds);
        return result;
    }

    // The engine's IO thread over a phase: how busy, how long its rounds
    // took (p99 and p999 as the histogram bucket's upper bound), and how
    // long gets waited for it.
    static void PrintIoThread(const std::string& phase, const le::Stats& a,
                              const le::Stats& b, double seconds) {
        using H = le::DurationHistogram;
        auto delta = [](const H& x, const H& y) {
            H d;
            for (size_t k = 0; k < d.counts.size(); ++k) {
                d.counts[k] = y.counts[k] - x.counts[k];
            }
            d.sum_ns = y.sum_ns - x.sum_ns;
            d.max_ns = y.max_ns;  // since Open
            return d;
        };
        auto quantile = [](const H& h, double q) -> std::string {
            const uint64_t n = h.count();
            if (n == 0) return "-";
            uint64_t seen = 0;
            for (size_t k = 0; k < h.counts.size(); ++k) {
                seen += h.counts[k];
                if (seen >= q * n) {
                    return k < H::kBoundsUs.size()
                               ? "<" + std::to_string(H::kBoundsUs[k]) + "us"
                               : ">=" + std::to_string(H::kBoundsUs.back()) +
                                     "us";
                }
            }
            return "-";
        };
        const H rounds = delta(a.io_rounds, b.io_rounds);
        const H wait = delta(a.get_queue_wait, b.get_queue_wait);
        const double busy_ns = static_cast<double>(rounds.sum_ns);
        auto share = [&](uint64_t x, uint64_t y) {
            return busy_ns > 0 ? 100.0 * static_cast<double>(y - x) / busy_ns
                               : 0.0;
        };
        std::printf(
            "2.0 %-9s io thread busy %.0f%%  rounds %llu  p99 %s  p999 %s  "
            "max %.2f ms  (completions %.0f%% requests %.0f%% install %.0f%% "
            "purge %.0f%% submit %.0f%%)  "
            "get wait p99 %s  p999 %s  max %.2f ms  unpurged %llu\n",
            phase.c_str(), 100.0 * busy_ns / 1e9 / seconds,
            static_cast<unsigned long long>(rounds.count()),
            quantile(rounds, 0.99).c_str(), quantile(rounds, 0.999).c_str(),
            rounds.max_ns / 1e6,
            share(a.io_completions_ns, b.io_completions_ns),
            share(a.io_requests_ns, b.io_requests_ns),
            share(a.io_install_ns, b.io_install_ns),
            share(a.io_purge_ns, b.io_purge_ns),
            share(a.io_submit_ns, b.io_submit_ns), quantile(wait, 0.99).c_str(),
            quantile(wait, 0.999).c_str(), wait.max_ns / 1e6,
            static_cast<unsigned long long>(b.unpurged_evicted_keys));
    }

    // Batches [0, committed()) are all written; puts finish in any order.
    uint64_t committed() const { return committed_; }
    void MarkCommitted(uint64_t batch) {
        done_.insert(batch);
        while (!done_.empty() && *done_.begin() <= committed_) {
            committed_ = std::max(committed_, *done_.begin() + 1);
            done_.erase(done_.begin());
        }
    }
    uint64_t write_errors() const { return write_errors_; }

   private:
    // Runs `f` on the driver thread.
    void Post(std::function<void()> f) {
        {
            std::lock_guard lock(mail_mutex_);
            mail_.push_back(std::move(f));
        }
        mail_cv_.notify_one();
    }
    // Runs posted work and answers due eviction notices until `done`
    // returns true.
    template <typename Done>
    void Drive(Done done) {
        std::vector<std::function<void()>> mail;
        while (!done()) {
            const auto now = Clock::now();
            while (!notices_.empty() && notices_.front().first <= now) {
                auto answer = std::move(notices_.front().second);
                notices_.pop_front();
                answer(ErrorCode::OK);
            }
            {
                std::unique_lock lock(mail_mutex_);
                mail_cv_.wait_for(lock, std::chrono::milliseconds(1),
                                  [this] { return !mail_.empty(); });
                mail.swap(mail_);
            }
            for (auto& f : mail) f();
            mail.clear();
        }
    }

    const Config& config_;
    const ValueSource& values_;
    std::unique_ptr<le::LocalEngine> engine_;
    std::mutex mail_mutex_;
    std::condition_variable mail_cv_;
    std::vector<std::function<void()>> mail_;
    char* arena_ = nullptr;
    size_t arena_bytes_ = 0;
    size_t slot_bytes_ = 0;
    std::deque<std::pair<Clock::time_point, le::EvictDone>> notices_;
    uint64_t evicted_ = 0;
    uint64_t committed_ = 0;
    std::set<uint64_t> done_;
    uint64_t write_errors_ = 0;
};

}  // namespace

int main(int argc, char** argv) {
    const Config config = Config::Parse(argc, argv);
    g_value_size = config.value_size;
    ValueSource values;
    const uint64_t batch_bytes = BatchBytes(config.batch_keys);

    if (config.Has("write") || config.Has("read")) {
        const uint64_t batches =
            std::max<uint64_t>(1, config.data_gb * kGiB / batch_bytes);
        ResetDir(config.path);
        Driver driver(config, values);
        driver.Open(batches * batch_bytes * 2);

        const double cpu_before = CpuSeconds();
        ThreadSampler sampler;
        const auto start = Clock::now();
        driver.Write(0, batches, nullptr, nullptr, [] { return false; });
        SyncDisk();
        Result w;
        w.engine = "2.0";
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
                [batches](Rng& rng) { return rng.Below(batches); }, nullptr, 0);
        }
    }

    if (config.Has("evict")) {
        const uint64_t capacity = config.evict_capacity_gb * kGiB;
        // Fill to just under the high watermark (0.9).
        const uint64_t preload = capacity * 0.88 / batch_bytes;
        const uint64_t window = std::max<uint64_t>(
            1, capacity * config.evict_read_window / batch_bytes);
        ResetDir(config.path);
        Driver driver(config, values);
        driver.Open(capacity);
        driver.Write(0, preload, nullptr, nullptr, [] { return false; });
        SyncDisk();
        Pacer pacer(config.evict_write_mbps);
        driver.Read(
            "evict", config.evict_seconds,
            [&driver, window](Rng& rng) {
                const uint64_t hi = driver.committed();
                const uint64_t lo = hi > window ? hi - window : 0;
                return lo + rng.Below(hi - lo);
            },
            &pacer, preload);
        if (driver.write_errors() != 0) {
            std::printf("2.0 evict: %llu write errors\n",
                        static_cast<unsigned long long>(driver.write_errors()));
        }
    }
    // Prod's key and bucket counts, with small values: what recovery time,
    // index memory and fds depend on.
    const uint64_t scale_batches =
        std::max<uint64_t>(1, config.scale_keys / config.batch_keys);
    const uint64_t scale_bytes = scale_batches * batch_bytes;
    auto report = [&](const char* what, Driver& driver, double seconds) {
        const auto [rss, hwm] = Rss();
        const auto stats = driver.GetStats();
        std::printf(
            "2.0 %-10s %8.2f s  objects %llu  rss %.2f GiB (%.0f B/key)  hwm "
            "%.2f GiB  fds %zu  disk %.2f GiB\n",
            what, seconds, static_cast<unsigned long long>(stats.object_count),
            double(rss) / kGiB,
            stats.object_count ? double(rss) / stats.object_count : 0.0,
            double(hwm) / kGiB, OpenFds(), double(stats.disk_bytes) / kGiB);
        std::fflush(stdout);
    };
    if (config.Has("scale_write")) {
        ResetDir(config.path);
        Driver driver(config, values);
        report("before", driver, 0);  // the read arena, not the engine
        driver.Open(scale_bytes * 2);
        const auto start = Clock::now();
        driver.Write(0, scale_batches, nullptr, nullptr, [] { return false; });
        SyncDisk();
        report("written", driver, Seconds(Clock::now() - start));
        if (driver.write_errors() != 0) {
            std::printf("2.0 scale_write: %llu write errors\n",
                        static_cast<unsigned long long>(driver.write_errors()));
        }
    }
    if (config.Has("scale_open")) {
        // Just under the high watermark, so that writes below evict.
        const uint64_t capacity = scale_bytes / 0.89;
        Driver driver(config, values);
        report("before", driver, 0);
        const double seconds = driver.Open(capacity);
        report("opened", driver, seconds);
        if (config.Has("evict")) {
            // Handled above on a fresh directory; not combined.
        } else if (config.evict_seconds > 0) {
            driver.SetCommitted(scale_batches);
            const uint64_t window = std::max<uint64_t>(
                1, capacity * config.evict_read_window / batch_bytes);
            Pacer pacer(config.evict_write_mbps);
            driver.Read(
                "scale_ev", config.evict_seconds,
                [&driver, window](Rng& rng) {
                    const uint64_t hi = driver.committed();
                    const uint64_t lo = hi > window ? hi - window : 0;
                    return lo + rng.Below(hi - lo);
                },
                &pacer, scale_batches);
            report("after", driver, 0);
        }
    }
    if (!config.keep) {
        std::error_code ec;
        std::filesystem::remove_all(config.path, ec);
    }
    return 0;
}
