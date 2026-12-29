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

#pragma once

#include <chrono>
#include <cstddef>
#include <cstdint>
#include <functional>
#include <mutex>
#include <optional>
#include <string>

#include "ylt/metric/gauge.hpp"

namespace mooncake {

/**
 * Process-level jemalloc memory statistics exported on /metrics alongside
 * MasterMetricManager's metrics.
 *
 * Uses runtime mallctl discovery (weak symbol + dlsym fallback) so targets
 * built without jemalloc (e.g., glibc or sanitizer builds) incur zero link
 * dependency and simply emit nothing.
 *
 * Refreshing jemalloc stats advances the global "epoch" MIB, so Sample() and
 * Serialize() throttle refresh attempts to at most once per
 * `min_refresh_interval` (default 1 s) and are only called from the /metrics
 * scrape path, never on RPC/eviction hot paths.
 */
class JemallocMetrics {
   public:
    using Clock = std::chrono::steady_clock;
    using MallctlFn = std::function<int(const char* name, void* oldp,
                                        size_t* oldlenp, void* newp,
                                        size_t newlen)>;

    static constexpr std::chrono::milliseconds kDefaultMinRefreshInterval{1000};

    struct Snapshot {
        uint64_t allocated_bytes{0};
        uint64_t active_bytes{0};
        uint64_t metadata_bytes{0};
        uint64_t resident_bytes{0};
        uint64_t mapped_bytes{0};
        uint64_t retained_bytes{0};
    };

    static JemallocMetrics& instance();

    // Custom constructor for deterministic unit testing. Negative intervals are
    // clamped to 0 ms.
    explicit JemallocMetrics(
        MallctlFn mallctl_fn,
        std::chrono::milliseconds min_refresh_interval =
            kDefaultMinRefreshInterval);

    JemallocMetrics(const JemallocMetrics&) = delete;
    JemallocMetrics& operator=(const JemallocMetrics&) = delete;

    // True when a jemalloc mallctl entry point was discovered/injected.
    [[nodiscard]] bool available() const noexcept {
        return static_cast<bool>(mallctl_fn_);
    }

    // Refreshes the cached snapshot if at least `min_refresh_interval_` has
    // elapsed since the last refresh attempt (or no attempt has been made
    // yet), and returns the cached snapshot. Returns nullopt when jemalloc is
    // unavailable or no refresh has succeeded yet.
    // The zero-argument overload samples Clock::now() after acquiring the
    // internal lock so concurrent scrapes cannot observe out-of-order
    // timestamps.
    std::optional<Snapshot> Sample();
    std::optional<Snapshot> Sample(Clock::time_point now);

    // Refreshes (subject to attempt throttling) and returns Prometheus text
    // format. Returns an empty string when jemalloc is unavailable or no
    // refresh has succeeded yet.
    std::string Serialize();
    std::string Serialize(Clock::time_point now);

   private:
    JemallocMetrics();

    bool EnsureRefreshedLocked(Clock::time_point now);
    bool RefreshLocked();
    std::string SerializeLocked();

    MallctlFn mallctl_fn_;
    std::chrono::milliseconds min_refresh_interval_;

    mutable std::mutex mutex_;
    bool has_attempt_{false};
    bool has_sample_{false};
    bool logged_refresh_failure_{false};
    Clock::time_point last_attempt_{};
    Snapshot cached_{};

    ylt::metric::gauge_t allocated_bytes_;
    ylt::metric::gauge_t active_bytes_;
    ylt::metric::gauge_t metadata_bytes_;
    ylt::metric::gauge_t resident_bytes_;
    ylt::metric::gauge_t mapped_bytes_;
    ylt::metric::gauge_t retained_bytes_;
};

}  // namespace mooncake
