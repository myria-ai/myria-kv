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

#include "jemalloc_metrics.h"

#include <glog/logging.h>

#include <algorithm>
#include <cstring>
#include <limits>
#include <utility>

#if defined(__unix__) || defined(__APPLE__)
#include <dlfcn.h>
#endif

extern "C" {
using RawMallctlFn = int (*)(const char*, void*, size_t*, void*, size_t);

#if defined(__linux__) && (defined(__GNUC__) || defined(__clang__))
int mallctl(const char* name, void* oldp, size_t* oldlenp, void* newp,
            size_t newlen) __attribute__((weak));
#endif
}

namespace mooncake {

namespace {

#if defined(__unix__) || defined(__APPLE__)
RawMallctlFn LookupMallctlSymbol(const char* symbol_name) {
    void* sym = dlsym(RTLD_DEFAULT, symbol_name);
    if (sym == nullptr) {
        return nullptr;
    }
    RawMallctlFn fn = nullptr;
    static_assert(sizeof(fn) == sizeof(sym));
    std::memcpy(&fn, &sym, sizeof(fn));
    return fn;
}
#endif

JemallocMetrics::MallctlFn DiscoverMallctl() {
    RawMallctlFn fn = nullptr;

    // On Linux, only unprefixed `mallctl` corresponds to a jemalloc instance
    // that replaces the global allocator; `je_`-prefixed builds are typically
    // private heaps inside third-party libraries and must not be mistaken for
    // the master's allocator.
#if defined(__linux__) && (defined(__GNUC__) || defined(__clang__))
    if (&mallctl != nullptr) {
        fn = &mallctl;
    }
#endif

#if defined(__unix__) || defined(__APPLE__)
    if (fn == nullptr) {
        fn = LookupMallctlSymbol("mallctl");
    }
#if defined(__APPLE__)
    if (fn == nullptr) {
        fn = LookupMallctlSymbol("je_mallctl");
    }
#endif
#endif

    if (fn == nullptr) {
        return {};
    }
    return [fn](const char* name, void* oldp, size_t* oldlenp, void* newp,
                size_t newlen) {
        return fn(name, oldp, oldlenp, newp, newlen);
    };
}

int64_t ClampToInt64(uint64_t value) noexcept {
    constexpr uint64_t kMax =
        static_cast<uint64_t>(std::numeric_limits<int64_t>::max());
    return static_cast<int64_t>(std::min(value, kMax));
}

}  // namespace

JemallocMetrics& JemallocMetrics::instance() {
    static JemallocMetrics metrics;
    return metrics;
}

JemallocMetrics::JemallocMetrics()
    : JemallocMetrics(DiscoverMallctl(), kDefaultMinRefreshInterval) {}

JemallocMetrics::JemallocMetrics(
    MallctlFn mallctl_fn, std::chrono::milliseconds min_refresh_interval)
    : mallctl_fn_(std::move(mallctl_fn)),
      min_refresh_interval_(
          std::max(min_refresh_interval, std::chrono::milliseconds(0))),
      allocated_bytes_(
          "master_jemalloc_allocated_bytes",
          "Total bytes allocated by the application reported by jemalloc "
          "(stats.allocated)"),
      active_bytes_(
          "master_jemalloc_active_bytes",
          "Total bytes in active pages allocated by the application reported "
          "by jemalloc (stats.active)"),
      metadata_bytes_(
          "master_jemalloc_metadata_bytes",
          "Total bytes dedicated to jemalloc metadata (stats.metadata)"),
      resident_bytes_(
          "master_jemalloc_resident_bytes",
          "Maximum bytes in physically resident data pages mapped by jemalloc "
          "(stats.resident)"),
      mapped_bytes_(
          "master_jemalloc_mapped_bytes",
          "Total bytes in active extents mapped by jemalloc (stats.mapped)"),
      retained_bytes_(
          "master_jemalloc_retained_bytes",
          "Total bytes in virtual memory mappings retained by jemalloc "
          "(stats.retained)") {}

bool JemallocMetrics::RefreshLocked() {
    if (!mallctl_fn_) {
        return false;
    }

    auto log_failure_once = [this](const char* mib, int rc, size_t len,
                                   size_t expected_len) {
        if (!logged_refresh_failure_) {
            logged_refresh_failure_ = true;
            LOG(WARNING) << "JemallocMetrics: mallctl(\"" << mib
                         << "\") failed: rc=" << rc << ", len=" << len
                         << ", expected_len=" << expected_len;
        }
    };

    // Advance jemalloc's stats epoch before reading stats.* MIBs.
    uint64_t epoch = 1;
    size_t epoch_len = sizeof(epoch);
    const int epoch_rc =
        mallctl_fn_("epoch", &epoch, &epoch_len, &epoch, sizeof(epoch));
    if (epoch_rc != 0) {
        log_failure_once("epoch", epoch_rc, epoch_len, sizeof(epoch));
        return false;
    }

    auto read_size_stat = [this, &log_failure_once](const char* name,
                                                    uint64_t* out) -> bool {
        size_t value = 0;
        size_t len = sizeof(value);
        const int rc = mallctl_fn_(name, &value, &len, nullptr, 0);
        if (rc != 0 || len != sizeof(value)) {
            log_failure_once(name, rc, len, sizeof(value));
            return false;
        }
        *out = static_cast<uint64_t>(value);
        return true;
    };

    Snapshot next;
    if (!read_size_stat("stats.allocated", &next.allocated_bytes) ||
        !read_size_stat("stats.active", &next.active_bytes) ||
        !read_size_stat("stats.metadata", &next.metadata_bytes) ||
        !read_size_stat("stats.resident", &next.resident_bytes) ||
        !read_size_stat("stats.mapped", &next.mapped_bytes) ||
        !read_size_stat("stats.retained", &next.retained_bytes)) {
        return false;
    }

    logged_refresh_failure_ = false;
    cached_ = next;
    allocated_bytes_.update(ClampToInt64(cached_.allocated_bytes));
    active_bytes_.update(ClampToInt64(cached_.active_bytes));
    metadata_bytes_.update(ClampToInt64(cached_.metadata_bytes));
    resident_bytes_.update(ClampToInt64(cached_.resident_bytes));
    mapped_bytes_.update(ClampToInt64(cached_.mapped_bytes));
    retained_bytes_.update(ClampToInt64(cached_.retained_bytes));
    return true;
}

bool JemallocMetrics::EnsureRefreshedLocked(Clock::time_point now) {
    if (!has_attempt_ ||
        (now >= last_attempt_ &&
         (now - last_attempt_) >= min_refresh_interval_)) {
        last_attempt_ = now;
        has_attempt_ = true;
        if (RefreshLocked()) {
            has_sample_ = true;
        }
    }
    return has_sample_;
}

std::optional<JemallocMetrics::Snapshot> JemallocMetrics::Sample() {
    if (!mallctl_fn_) {
        return std::nullopt;
    }

    std::lock_guard<std::mutex> lock(mutex_);
    if (!EnsureRefreshedLocked(Clock::now())) {
        return std::nullopt;
    }
    return cached_;
}

std::optional<JemallocMetrics::Snapshot> JemallocMetrics::Sample(
    Clock::time_point now) {
    if (!mallctl_fn_) {
        return std::nullopt;
    }

    std::lock_guard<std::mutex> lock(mutex_);
    if (!EnsureRefreshedLocked(now)) {
        return std::nullopt;
    }
    return cached_;
}

std::string JemallocMetrics::SerializeLocked() {
    std::string text;
    allocated_bytes_.serialize(text);
    active_bytes_.serialize(text);
    metadata_bytes_.serialize(text);
    resident_bytes_.serialize(text);
    mapped_bytes_.serialize(text);
    retained_bytes_.serialize(text);
    return text;
}

std::string JemallocMetrics::Serialize() {
    if (!mallctl_fn_) {
        return {};
    }

    std::lock_guard<std::mutex> lock(mutex_);
    if (!EnsureRefreshedLocked(Clock::now())) {
        return {};
    }
    return SerializeLocked();
}

std::string JemallocMetrics::Serialize(Clock::time_point now) {
    if (!mallctl_fn_) {
        return {};
    }

    std::lock_guard<std::mutex> lock(mutex_);
    if (!EnsureRefreshedLocked(now)) {
        return {};
    }
    return SerializeLocked();
}

}  // namespace mooncake
