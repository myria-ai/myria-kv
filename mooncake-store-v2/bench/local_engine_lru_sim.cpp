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

// The bucket engine's LRU at prod's bucket counts, in simulated time
// (Options::clock): puts at full speed, each bucket a step of the clock
// chosen so that SSD retention comes to about --retention_h. One bucket in
// --mark_every of each kind carries a key the simulation follows:
//  - ssd_hot: read from the engine every --hot_read_min;
//  - mem_hot: never read here, but reported every --mem_hint_min as
//    accessed --mem_lag_min before (a cross-tier memory hit), through
//    BucketLocalEngine::RaiseAccessForTest (MinuteOrder::MoveTo);
//  - control: never accessed.
// At --restart_h the engine is closed and opened again; --restart_mode=drop
// removes the access file first (recovery as before it existed). Eviction
// notices say which followed keys went and how old they were.
//
// Simulated time runs as fast as the puts go, far faster than eviction can
// keep up with in wall time: a wave would span an hour of it, the reads and
// hints meanwhile saving buckets that in prod (writes ~30x slower than
// eviction) it takes at once. --pause_on_evict (default) stops the puts,
// and with them the clock, while eviction notices keep coming: until none
// came for 20 ms of wall time. The restart waits, past --restart_h, for
// usage to reach 0.89 of capacity, so that the first wave after it comes
// at once: the worst case for what a restart forgets.
//
// The restart is in this process, not a new one as in prod. At tens of
// millions of keys glibc may hand the old engine's freed index (its
// arena) to a new engine thread, whose first allocation then sorts it:
// measured 2026-11-24 at 56M keys, the first eviction came 13 s late, and
// not at all with the restart in a new process. Mind it when reading what
// the first minutes after a restart did; --restart_samples shows them.
//
//   local_engine_lru_sim --path=/data/x --value_size=16384 --capacity_gb=240
//
// Not a test: prints what happened, one line per simulated hour, then a
// summary.
#include <sys/resource.h>
#include <sys/stat.h>

#include <algorithm>
#include <atomic>
#include <chrono>
#include <condition_variable>
#include <cstdio>
#include <cstdlib>
#include <cstring>
#include <filesystem>
#include <fstream>
#include <future>
#include <map>
#include <memory>
#include <mutex>
#include <queue>
#include <string>
#include <thread>
#include <unordered_map>
#include <vector>

#include "local_engine/access_file.h"
#include "local_engine/bucket_local_engine.h"
#include "mooncake_v2/local_engine/local_engine.h"

namespace le = mooncake::v2::local_engine;
using mooncake::v2::ErrorCode;
using SysTime = std::chrono::system_clock::time_point;
using Wall = std::chrono::steady_clock;

namespace {

[[noreturn]] void Die(const std::string& why) {
    std::fprintf(stderr, "lru_sim: %s\n", why.c_str());
    std::exit(2);
}

double Seconds(Wall::duration d) {
    return std::chrono::duration<double>(d).count();
}

struct Config {
    std::string path = "/tmp/local_engine_lru_sim";
    size_t value_size = 16384;
    size_t bucket_keys = 250;
    double capacity_gb = 16;
    double retention_h = 6;
    double run_h = 18;
    double restart_h = 12;  // 0: none
    std::string restart_mode = "keep";
    bool lru = true;
    double hot_read_min = 60;
    double mem_hint_min = 30;
    double mem_lag_min = 5;
    size_t mark_every = 40;
    size_t write_concurrency = 4;
    bool keep = false;
    bool pause_on_evict = true;
    // After the restart, this many samples 0.5 s apart of usage and
    // eviction; 0 for none.
    int restart_samples = 0;

    static Config Parse(int argc, char** argv) {
        Config c;
        for (int i = 1; i < argc; ++i) {
            std::string arg = argv[i];
            const auto eq = arg.find('=');
            if (arg.rfind("--", 0) != 0 || eq == std::string::npos) {
                Die("bad argument " + arg);
            }
            const std::string n = arg.substr(2, eq - 2), v = arg.substr(eq + 1);
            if (n == "path")
                c.path = v;
            else if (n == "value_size")
                c.value_size = std::stoul(v);
            else if (n == "bucket_keys")
                c.bucket_keys = std::stoul(v);
            else if (n == "capacity_gb")
                c.capacity_gb = std::stod(v);
            else if (n == "retention_h")
                c.retention_h = std::stod(v);
            else if (n == "run_h")
                c.run_h = std::stod(v);
            else if (n == "restart_h")
                c.restart_h = std::stod(v);
            else if (n == "restart_mode")
                c.restart_mode = v;
            else if (n == "lru")
                c.lru = v == "1" || v == "true";
            else if (n == "hot_read_min")
                c.hot_read_min = std::stod(v);
            else if (n == "mem_hint_min")
                c.mem_hint_min = std::stod(v);
            else if (n == "mem_lag_min")
                c.mem_lag_min = std::stod(v);
            else if (n == "mark_every")
                c.mark_every = std::stoul(v);
            else if (n == "write_concurrency")
                c.write_concurrency = std::stoul(v);
            else if (n == "keep")
                c.keep = v == "1" || v == "true";
            else if (n == "pause_on_evict")
                c.pause_on_evict = v == "1" || v == "true";
            else if (n == "restart_samples")
                c.restart_samples = std::stoi(v);
            else
                Die("unknown flag " + n);
        }
        if (c.restart_mode != "keep" && c.restart_mode != "drop") {
            Die("--restart_mode is keep or drop");
        }
        if (c.mark_every < 4) Die("--mark_every is at least 4");
        return c;
    }
};

enum Kind : int { kSsdHot = 0, kMemHot = 1, kControl = 2, kKinds = 3 };
const char* kKindNames[kKinds] = {"ssd_hot", "mem_hot", "control"};

struct Mark {
    Kind kind;
    SysTime written;
    bool evicted = false;
};

// What eviction notices brought, of the followed keys.
struct Followed {
    std::mutex mutex;
    std::unordered_map<std::string, Mark> marks;
    uint64_t written[kKinds] = {};
    uint64_t evicted[kKinds] = {};
    // Of those evicted: their age, in hours, summed, least, after the
    // restart.
    double age_sum_h[kKinds] = {};
    double age_min_h[kKinds] = {1e9, 1e9, 1e9};
    uint64_t evicted_after_restart[kKinds] = {};
    uint64_t evicted_values = 0;
    std::atomic<uint64_t> notices{0};
    // Simulated time of the first notice after the restart; 0 before.
    std::atomic<int64_t> first_after_restart_ns{0};
    std::atomic<int64_t> first_after_restart_wall_ns{0};
};

class Listener : public le::EvictionListener {
   public:
    Listener(Followed* f, std::atomic<int64_t>* now_ns,
             std::atomic<bool>* restarted)
        : f_(f), now_ns_(now_ns), restarted_(restarted) {}
    void OnEvicting(std::vector<le::ObjectInfo> items,
                    le::EvictDone done) override {
        const SysTime now{std::chrono::nanoseconds(now_ns_->load())};
        if (restarted_->load()) {
            int64_t zero = 0;
            if (f_->first_after_restart_ns.compare_exchange_strong(
                    zero, now.time_since_epoch().count())) {
                f_->first_after_restart_wall_ns =
                    Wall::now().time_since_epoch().count();
            }
        }
        {
            std::lock_guard lock(f_->mutex);
            f_->evicted_values += items.size();
            for (const auto& item : items) {
                auto it = f_->marks.find(item.key);
                if (it == f_->marks.end() || it->second.evicted) continue;
                Mark& m = it->second;
                m.evicted = true;
                const double age =
                    std::chrono::duration<double>(now - m.written).count() /
                    3600;
                ++f_->evicted[m.kind];
                f_->age_sum_h[m.kind] += age;
                f_->age_min_h[m.kind] = std::min(f_->age_min_h[m.kind], age);
                if (restarted_->load()) ++f_->evicted_after_restart[m.kind];
            }
        }
        f_->notices.fetch_add(1);
        done(ErrorCode::OK);
    }

   private:
    Followed* f_;
    std::atomic<int64_t>* now_ns_;
    std::atomic<bool>* restarted_;
};

struct Event {
    SysTime due;
    Kind kind;
    std::string key;
    bool operator>(const Event& o) const { return due > o.due; }
};

char* AlignedAlloc(size_t size) {
    void* p = nullptr;
    if (::posix_memalign(&p, 4096, (size + 4095) / 4096 * 4096) != 0) {
        Die("out of memory");
    }
    std::memset(p, 'v', size);
    return static_cast<char*>(p);
}

uint64_t RssBytes() {
    std::ifstream in("/proc/self/status");
    std::string line;
    while (std::getline(in, line)) {
        if (line.rfind("VmRSS:", 0) == 0)
            return std::stoull(line.substr(6)) << 10;
    }
    return 0;
}

}  // namespace

int main(int argc, char** argv) {
    const Config c = Config::Parse(argc, argv);
    {
        rlimit limit{};
        if (::getrlimit(RLIMIT_NOFILE, &limit) == 0) {
            limit.rlim_cur = limit.rlim_max;
            ::setrlimit(RLIMIT_NOFILE, &limit);
        }
    }
    std::error_code ec;
    std::filesystem::remove_all(c.path, ec);
    std::filesystem::create_directories(c.path);

    const uint64_t capacity =
        static_cast<uint64_t>(c.capacity_gb * (1ull << 30));
    const uint64_t bucket_bytes = c.value_size * c.bucket_keys;
    // Watermark eviction keeps usage between 0.8 and 0.9.
    const double resident = 0.85 * capacity / bucket_bytes;
    const auto step = std::chrono::nanoseconds(
        static_cast<int64_t>(c.retention_h * 3600e9 / resident));
    const uint64_t total = static_cast<uint64_t>(
        c.run_h * 3600e9 / static_cast<double>(step.count()));
    const uint64_t restart_at =
        c.restart_h > 0
            ? static_cast<uint64_t>(c.restart_h * 3600e9 / step.count())
            : UINT64_MAX;
    std::printf(
        "lru_sim: %s, value %zu B, %zu keys a bucket (%.1f MiB), capacity "
        "%.0f GiB = %.0f resident buckets, step %.3f s, %llu buckets over "
        "%.1f h, restart at %.1f h (%s)\n",
        c.lru ? "lru" : "fifo", c.value_size, c.bucket_keys,
        bucket_bytes / 1048576.0, c.capacity_gb, resident, step.count() / 1e9,
        static_cast<unsigned long long>(total), c.run_h, c.restart_h,
        c.restart_mode.c_str());
    std::fflush(stdout);

    std::atomic<int64_t> now_ns{
        std::chrono::duration_cast<std::chrono::nanoseconds>(
            std::chrono::system_clock::now().time_since_epoch())
            .count()};
    const SysTime start{std::chrono::nanoseconds(now_ns.load())};
    auto sim_now = [&] {
        return SysTime{std::chrono::nanoseconds(now_ns.load())};
    };
    std::atomic<bool> restarted{false};
    Followed followed;
    Listener listener(&followed, &now_ns, &restarted);

    std::unique_ptr<le::LocalEngine> engine;
    auto bucket = [&] {
        return static_cast<le::BucketLocalEngine*>(engine.get());
    };
    auto open = [&] {
        engine = std::move(le::CreateLocalEngine("bucket").value());
        le::Options o;
        o.path = c.path;
        o.capacity_bytes = capacity;
        o.eviction_order =
            c.lru ? le::EvictionOrder::kLru : le::EvictionOrder::kFifo;
        o.bucket_max_keys = c.bucket_keys;
        o.expected_keys = capacity / c.value_size;
        o.clock = [&now_ns] {
            return SysTime{std::chrono::nanoseconds(now_ns.load())};
        };
        const auto t0 = Wall::now();
        if (!engine->Open(o, &listener)) Die("open failed");
        return Seconds(Wall::now() - t0);
    };
    open();

    char* value = AlignedAlloc(c.value_size);
    const size_t read_capacity = engine->ReadCapacity(c.value_size);
    char* read_buffer = AlignedAlloc(read_capacity * 256);

    std::mutex mutex;
    std::condition_variable cv;
    size_t puts_in_flight = 0;
    uint64_t put_errors = 0;
    std::atomic<size_t> hints_in_flight{0};
    uint64_t hints_moved = 0, hints_sent = 0;
    uint64_t reads[kKinds] = {}, read_misses[kKinds] = {};
    uint64_t read_misses_after_restart = 0;
    std::priority_queue<Event, std::vector<Event>, std::greater<>> events;

    auto key_of = [&](uint64_t b, size_t i) {
        return "k" + std::to_string(b * c.bucket_keys + i);
    };
    auto wait_idle = [&] {
        std::unique_lock lock(mutex);
        cv.wait(lock, [&] {
            return puts_in_flight == 0 && hints_in_flight.load() == 0;
        });
    };
    // Reads `keys` and waits for them: a miss is a followed key evicted.
    auto read_now = [&](const std::vector<std::string>& keys,
                        std::vector<bool>* hit) {
        hit->assign(keys.size(), false);
        for (size_t base = 0; base < keys.size(); base += 256) {
            const size_t n = std::min<size_t>(256, keys.size() - base);
            std::vector<le::GetItem> items(n);
            for (size_t i = 0; i < n; ++i) {
                items[i].key = keys[base + i];
                items[i].dest = {read_buffer + i * read_capacity,
                                 read_capacity};
            }
            std::promise<void> done;
            auto future = done.get_future();
            engine->SubmitGet(
                std::move(items), le::Priority::kP0,
                [&, base](size_t i, ErrorCode r, le::Slice) {
                    if (r == ErrorCode::OK) (*hit)[base + i] = true;
                },
                [&done] { done.set_value(); });
            future.wait();
        }
    };

    double open_seconds = 0;
    const auto wall_start = Wall::now();
    double next_report_h = 1;
    auto report = [&](double h) {
        const auto s = engine->GetStats();
        std::lock_guard lock(followed.mutex);
        std::printf(
            "h %5.1f  wall %6.1f s  files %6llu  evicted %9llu  io busy max "
            "%.2f ms  access writes %llu",
            h, Seconds(Wall::now() - wall_start),
            static_cast<unsigned long long>(s.file_count),
            static_cast<unsigned long long>(s.evicted_values),
            s.io_rounds.max_ns / 1e6,
            static_cast<unsigned long long>(s.access_file_writes));
        for (int k = 0; k < kKinds; ++k) {
            std::printf("  %s %llu/%llu evicted", kKindNames[k],
                        static_cast<unsigned long long>(followed.evicted[k]),
                        static_cast<unsigned long long>(followed.written[k]));
        }
        std::printf("  hot misses %llu\n",
                    static_cast<unsigned long long>(read_misses[kSsdHot]));
        std::fflush(stdout);
    };

    double paused_s = 0;
    uint64_t pauses = 0;
    uint64_t seen_notices = 0;
    bool restart_done = false;
    Wall::time_point restart_wall{};
    std::thread sampler;
    uint64_t restarted_at = UINT64_MAX;
    for (uint64_t b = 0; b < total; ++b) {
        if (c.pause_on_evict && followed.notices.load() != seen_notices) {
            // A wave: no puts, no time, until it is done.
            const auto t0 = Wall::now();
            ++pauses;
            auto quiet_since = Wall::now();
            uint64_t last = followed.notices.load();
            while (Wall::now() - quiet_since < std::chrono::milliseconds(20)) {
                std::this_thread::sleep_for(std::chrono::milliseconds(2));
                const uint64_t n = followed.notices.load();
                if (n != last) {
                    last = n;
                    quiet_since = Wall::now();
                }
            }
            seen_notices = last;
            paused_s += Seconds(Wall::now() - t0);
        }
        if (!restart_done && b >= restart_at &&
            engine->GetStats().used_bytes >= 0.89 * capacity) {
            restart_done = true;
            restarted_at = b;
            wait_idle();
            const auto before = engine->GetStats();
            engine->Close();
            const auto closed = engine->GetStats();
            uintmax_t file_bytes = 0;
            for (int i = 0; i < 2; ++i) {
                const std::string f =
                    c.path + "/" + le::access_file::FileName(i);
                std::error_code e;
                const auto size = std::filesystem::file_size(f, e);
                if (!e) file_bytes = std::max<uintmax_t>(file_bytes, size);
                if (c.restart_mode == "drop") std::filesystem::remove(f, e);
            }
            open_seconds = open();
            const auto after = engine->GetStats();
            restarted = true;
            restart_wall = Wall::now();
            // Where usage and eviction are, every 0.5 s.
            if (c.restart_samples > 0)
                sampler = std::thread([&engine, &followed, capacity,
                                       t0 = restart_wall, n = c.restart_samples,
                                       last_busy =
                                           engine->GetStats()
                                               .io_rounds.sum_ns]() mutable {
                    auto prev = Wall::now();
                    for (int i = 0; i < n; ++i) {
                        std::this_thread::sleep_for(
                            std::chrono::milliseconds(500));
                        const auto s = engine->GetStats();
                        const auto now = Wall::now();
                        std::printf(
                            "sample +%5.1f s used %.4f evictions %llu evicted "
                            "%llu "
                            "notices %llu pending puts %llu io busy %3.0f%% "
                            "writes in flight %llu\n",
                            Seconds(now - t0), double(s.used_bytes) / capacity,
                            static_cast<unsigned long long>(s.evictions),
                            static_cast<unsigned long long>(s.evicted_values),
                            static_cast<unsigned long long>(
                                followed.notices.load()),
                            static_cast<unsigned long long>(s.pending_puts),
                            100.0 * (s.io_rounds.sum_ns - last_busy) / 1e9 /
                                Seconds(now - prev),
                            static_cast<unsigned long long>(
                                s.disk_writes_in_flight));
                        std::fflush(stdout);
                        last_busy = s.io_rounds.sum_ns;
                        prev = now;
                    }
                });
            std::printf(
                "after open: used %.3f of capacity, disk %.1f GiB, objects "
                "%llu, index buckets %llu\n",
                double(after.used_bytes) / capacity,
                after.disk_bytes / 1073741824.0,
                static_cast<unsigned long long>(after.object_count),
                static_cast<unsigned long long>(after.index_buckets));
            std::printf(
                "restart at h %.2f: access file %.1f KiB (writes %llu, "
                "errors %llu before close), open %.2f s, %llu files, %llu "
                "buckets' latest access from the file\n",
                std::chrono::duration<double>(sim_now() - start).count() / 3600,
                file_bytes / 1024.0,
                static_cast<unsigned long long>(closed.access_file_writes),
                static_cast<unsigned long long>(
                    before.access_file_write_errors),
                open_seconds, static_cast<unsigned long long>(after.file_count),
                static_cast<unsigned long long>(
                    after.access_file_recovered_buckets));
            std::fflush(stdout);
        }
        now_ns += step.count();
        const SysTime now = sim_now();
        // The bucket.
        std::vector<le::PutItem> items(c.bucket_keys);
        for (size_t i = 0; i < c.bucket_keys; ++i) {
            items[i].key = key_of(b, i);
            items[i].value.push_back({value, c.value_size});
        }
        const size_t slot = b % c.mark_every;
        int kind = -1;
        if (slot == 0)
            kind = kSsdHot;
        else if (slot == c.mark_every / 4)
            kind = kMemHot;
        else if (slot == c.mark_every / 2)
            kind = kControl;
        {
            std::unique_lock lock(mutex);
            cv.wait(lock, [&] { return puts_in_flight < c.write_concurrency; });
            ++puts_in_flight;
        }
        engine->SubmitPut(std::move(items), le::Priority::kP1,
                          [&](std::vector<ErrorCode> results) {
                              std::lock_guard lock(mutex);
                              for (auto r : results) {
                                  if (r != ErrorCode::OK) ++put_errors;
                              }
                              --puts_in_flight;
                              cv.notify_all();
                          });
        if (kind >= 0) {
            const std::string key = key_of(b, 0);
            {
                std::lock_guard lock(followed.mutex);
                followed.marks.emplace(key, Mark{static_cast<Kind>(kind), now});
                ++followed.written[kind];
            }
            const double period = kind == kSsdHot   ? c.hot_read_min
                                  : kind == kMemHot ? c.mem_hint_min
                                                    : -1;
            if (period > 0) {
                events.push({now + std::chrono::seconds(
                                       static_cast<int64_t>(period * 60)),
                             static_cast<Kind>(kind), key});
            }
        }
        // What is due.
        std::vector<std::string> to_read;
        std::vector<Event> read_events;
        while (!events.empty() && events.top().due <= now) {
            Event e = events.top();
            events.pop();
            {
                std::lock_guard lock(followed.mutex);
                if (followed.marks.at(e.key).evicted) continue;  // gone
            }
            if (e.kind == kSsdHot) {
                to_read.push_back(e.key);
                read_events.push_back(std::move(e));
            } else {
                ++hints_in_flight;
                ++hints_sent;
                bucket()->RaiseAccessForTest(
                    e.key,
                    now - std::chrono::seconds(
                              static_cast<int64_t>(c.mem_lag_min * 60)),
                    [&](bool moved) {
                        std::lock_guard lock(mutex);
                        if (moved) ++hints_moved;
                        --hints_in_flight;
                        cv.notify_all();
                    });
                e.due = now + std::chrono::seconds(
                                  static_cast<int64_t>(c.mem_hint_min * 60));
                events.push(std::move(e));
            }
        }
        if (!to_read.empty()) {
            std::vector<bool> hit;
            read_now(to_read, &hit);
            for (size_t i = 0; i < to_read.size(); ++i) {
                ++reads[kSsdHot];
                if (!hit[i]) {
                    ++read_misses[kSsdHot];
                    if (restarted) ++read_misses_after_restart;
                    continue;
                }
                Event& e = read_events[i];
                e.due = now + std::chrono::seconds(
                                  static_cast<int64_t>(c.hot_read_min * 60));
                events.push(std::move(e));
            }
        }
        const double h =
            std::chrono::duration<double>(now - start).count() / 3600;
        if (h >= next_report_h) {
            report(h);
            next_report_h += 1;
        }
    }
    wait_idle();
    if (sampler.joinable()) sampler.join();
    // One write of the access file, timed.
    double write_ms = -1;
    if (c.lru) {
        std::promise<bool> written;
        auto future = written.get_future();
        const auto t0 = Wall::now();
        bucket()->WriteAccessFileForTest(
            [&written](bool w) { written.set_value(w); });
        if (future.get()) write_ms = Seconds(Wall::now() - t0) * 1e3;
    }
    const auto s = engine->GetStats();
    std::printf(
        "summary: %s restart=%s wall %.0f s, put errors %llu, files %llu, "
        "objects %llu, rss %.2f GiB, io rounds max %.2f ms, busy %.1f%%, "
        "access file writes %llu (errors %llu), one write %.1f ms, mem hints "
        "%llu (moved %llu), open after restart %.2f s\n",
        c.lru ? "lru" : "fifo",
        c.restart_h > 0 ? c.restart_mode.c_str() : "none",
        Seconds(Wall::now() - wall_start),
        static_cast<unsigned long long>(put_errors),
        static_cast<unsigned long long>(s.file_count),
        static_cast<unsigned long long>(s.object_count),
        RssBytes() / 1073741824.0, s.io_rounds.max_ns / 1e6,
        100.0 * s.io_rounds.sum_ns / 1e9 / Seconds(Wall::now() - wall_start),
        static_cast<unsigned long long>(s.access_file_writes),
        static_cast<unsigned long long>(s.access_file_write_errors), write_ms,
        static_cast<unsigned long long>(hints_sent),
        static_cast<unsigned long long>(hints_moved), open_seconds);
    {
        std::lock_guard lock(followed.mutex);
        for (int k = 0; k < kKinds; ++k) {
            std::printf(
                "summary: %-8s written %6llu evicted %6llu (after restart "
                "%6llu)  age at eviction: mean %.2f h, min %.2f h\n",
                kKindNames[k],
                static_cast<unsigned long long>(followed.written[k]),
                static_cast<unsigned long long>(followed.evicted[k]),
                static_cast<unsigned long long>(
                    followed.evicted_after_restart[k]),
                followed.evicted[k]
                    ? followed.age_sum_h[k] / followed.evicted[k]
                    : 0.0,
                followed.evicted[k] ? followed.age_min_h[k] : 0.0);
        }
    }
    std::printf("summary: eviction pauses %llu, %.1f s\n",
                static_cast<unsigned long long>(pauses), paused_s);
    if (restarted_at != UINT64_MAX &&
        followed.first_after_restart_ns.load() > 0) {
        const SysTime restart_time =
            start + step * static_cast<int64_t>(restarted_at);
        std::printf("summary: first eviction %.1f s wall after the restart, ",
                    Seconds(Wall::time_point(Wall::duration(
                                followed.first_after_restart_wall_ns.load())) -
                            restart_wall));
        std::printf("%.1f min after the restart\n",
                    std::chrono::duration<double>(
                        SysTime{std::chrono::nanoseconds(
                            followed.first_after_restart_ns.load())} -
                        restart_time)
                            .count() /
                        60);
    }
    std::printf(
        "summary: ssd_hot reads %llu, misses %llu (after restart %llu)\n",
        static_cast<unsigned long long>(reads[kSsdHot]),
        static_cast<unsigned long long>(read_misses[kSsdHot]),
        static_cast<unsigned long long>(read_misses_after_restart));
    std::fflush(stdout);
    engine->Close();
    engine.reset();
    if (!c.keep) std::filesystem::remove_all(c.path, ec);
    std::free(value);
    std::free(read_buffer);
    return 0;
}
