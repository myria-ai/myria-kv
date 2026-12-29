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

// Prometheus text format (exposition format 0.0.4): what the 2.0 processes
// serve on /metrics, and the counters behind it. Every sample carries its
// labels, a histogram's _sum and _count included (1.x's ylt metrics leave
// them out there).
#pragma once

#include <atomic>
#include <cstdint>
#include <functional>
#include <map>
#include <memory>
#include <mutex>
#include <sstream>
#include <string>
#include <string_view>
#include <type_traits>
#include <vector>

namespace mooncake::v2::prom {

// 1.x's buckets (mooncake-store/include/client_metric.h), in microseconds,
// kept so that a 1.x panel reads 2.0's histograms the same way: tuned for
// RDMA, fine under 1 ms with a tail to 20 s ...
inline const std::vector<uint64_t> kLatencyBucketsUs = {
    50,     75,     125,     150,     200,     250,     300,
    400,    500,    750,     1000,    1500,    2000,    3000,
    5000,   7000,   15000,   20000,   50000,   100000,  200000,
    500000, 1000000, 2000000, 5000000, 10000000, 20000000};
// ... and for disks, 50 us to 30 s.
inline const std::vector<uint64_t> kSsdLatencyBucketsUs = {
    50,     100,    200,     500,     1000,    2000,     5000,    10000,
    20000,  50000,  100000,  200000,  500000,  1000000,  2000000, 5000000,
    10000000, 30000000};

// Bounds from `first`, each `factor` (> 1) times the one before, rounded to
// whole units, up to the first at or above `last`. Every bucket is as fine
// for its values: a quantile interpolated within one is within `factor` of
// the truth wherever it falls. 1.x's buckets above are 2.5 times apart in
// places: a p99 anywhere from 20 ms to 50 ms reads as about 48 ms.
std::vector<uint64_t> ExponentialBuckets(uint64_t first, double factor,
                                         uint64_t last);
// For latencies of 2.0's own, which no 1.x series is summed with by `le`:
// 50 us to 20 s by 1.25, 59 bounds.
// 1.x's mooncake_ssd_evicted_key_idle_seconds bounds (client_metric.h
// kSsdEvictedKeyIdleBucketSeconds): 1 min to 7 days, an hour apart from 2
// to 12 h. Its panels sum 1.x and 2.0 by `le`: kept as they are.
inline const std::vector<uint64_t> kSsdEvictedKeyIdleBucketsS = {
    60,    300,   600,   1200,  1800,   2700,   3600,   5400,  7200,  10800,
    14400, 18000, 21600, 25200, 28800,  32400,  36000,  39600, 43200, 50400,
    57600, 64800, 72000, 86400, 129600, 172800, 345600, 604800};
inline const std::vector<uint64_t> kFineLatencyBucketsUs =
    ExponentialBuckets(50, 1.25, 20'000'000);

// Counts of values under fixed bounds. Any thread.
class Histogram {
   public:
    // `bounds` ascending, outliving this.
    explicit Histogram(const std::vector<uint64_t>& bounds);
    void Observe(uint64_t value);

    struct Snapshot {
        // Per bucket, not cumulative: counts[k] of values <= bounds[k] and
        // above the bound before; the last for the rest.
        std::vector<uint64_t> counts;
        uint64_t sum = 0;
        uint64_t count = 0;
    };
    Snapshot Get() const;
    const std::vector<uint64_t>& bounds() const { return *bounds_; }

   private:
    const std::vector<uint64_t>* bounds_;
    std::unique_ptr<std::atomic<uint64_t>[]> counts_;
    std::atomic<uint64_t> sum_{0};
};

// One T per label value, made on first use. Any thread; a T is never
// removed, so a reference stays valid.
template <typename T>
class ByLabel {
   public:
    explicit ByLabel(std::function<std::unique_ptr<T>()> make)
        : make_(std::move(make)) {}

    T& At(std::string_view label) {
        std::lock_guard lock(mutex_);
        auto it = map_.find(label);
        if (it == map_.end()) {
            it = map_.emplace(std::string(label), make_()).first;
        }
        return *it->second;
    }
    // In label order.
    template <typename F>
    void ForEach(F&& f) const {
        std::lock_guard lock(mutex_);
        for (const auto& [label, value] : map_) f(label, *value);
    }

   private:
    std::function<std::unique_ptr<T>()> make_;
    mutable std::mutex mutex_;
    std::map<std::string, std::unique_ptr<T>, std::less<>> map_;
};

// Builds the text of a scrape.
class Writer {
   public:
    // `labels` (`a="x",b="y"`, see Label) go on every sample.
    explicit Writer(std::string labels = "") : labels_(std::move(labels)) {
        out_.precision(15);
    }

    // `name="value"`, the value escaped.
    static std::string Label(std::string_view name, std::string_view value);

    void Header(std::string_view name, std::string_view type,
                std::string_view help);
    // `labels` added to the common ones. Integers as integers.
    template <typename T>
    void Sample(std::string_view name, T value, std::string_view labels = "") {
        static_assert(std::is_arithmetic_v<T>);
        Name(name, "", labels);
        if constexpr (std::is_floating_point_v<T>) {
            out_ << ' ' << static_cast<double>(value) << '\n';
        } else if constexpr (std::is_signed_v<T>) {
            out_ << ' ' << static_cast<int64_t>(value) << '\n';
        } else {
            out_ << ' ' << static_cast<uint64_t>(value) << '\n';
        }
    }
    // Header and one sample.
    template <typename T>
    void Counter(std::string_view name, std::string_view help, T value) {
        Header(name, "counter", help);
        Sample(name, value);
    }
    template <typename T>
    void Gauge(std::string_view name, std::string_view help, T value) {
        Header(name, "gauge", help);
        Sample(name, value);
    }
    // Buckets (cumulative, `le` as 1.x writes it), _sum and _count; the
    // header separately (several label sets under one).
    void HistogramSamples(std::string_view name, const Histogram& histogram,
                          std::string_view labels = "");
    // From counts kept elsewhere, as in Histogram::Snapshot.
    void HistogramSamples(std::string_view name,
                          const std::vector<uint64_t>& bounds,
                          const Histogram::Snapshot& snapshot,
                          std::string_view labels = "");
    void Histogram(std::string_view name, std::string_view help,
                   const prom::Histogram& histogram);

    std::string Take() { return out_.str(); }

   private:
    void Name(std::string_view name, std::string_view suffix,
              std::string_view labels);

    std::string labels_;
    std::ostringstream out_;
};

// mooncake_build_info{version,git_commit} 1 (common/version.h): which build
// a process runs, as Prometheus' *_build_info convention has it.
void BuildInfo(Writer& w);

}  // namespace mooncake::v2::prom
