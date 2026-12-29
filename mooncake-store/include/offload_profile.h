#pragma once

#include <chrono>
#include <cstdint>
#include <initializer_list>
#include <mutex>
#include <optional>
#include <string>
#include <type_traits>
#include <vector>

namespace mooncake {

// Reads on the SSD offload path that take at least this long are logged at
// WARNING whether or not profiling is on. MOONCAKE_OFFLOAD_SLOW_LOG_US
// overrides it.
inline constexpr uint64_t kDefaultOffloadSlowLogUs = 100000;
inline constexpr uint64_t kDefaultOffloadProfileIntervalSeconds = 10;

uint64_t OffloadSlowLogThresholdUs();

// One named value of a profiled operation. Negative values are clamped to 0.
struct OffloadProfileField {
    template <typename T, typename = std::enable_if_t<std::is_arithmetic_v<T>>>
    OffloadProfileField(const char* field_name, T field_value)
        : name(field_name), value(ToUnsigned(field_value)) {}

    const char* name;
    uint64_t value;

   private:
    template <typename T>
    static uint64_t ToUnsigned(T v) {
        if constexpr (std::is_signed_v<T>) {
            return v < 0 ? 0 : static_cast<uint64_t>(v);
        } else {
            return static_cast<uint64_t>(v);
        }
    }
};

// Aggregates the per-operation OFFLOAD_PROFILE samples of one call site.
//
// MOONCAKE_OFFLOAD_PROFILE_TIMING=1 turns profiling on. Logging every
// operation at production read rates (about 1000 lines/s per prefill client)
// makes the container log rotate within minutes, so each site instead logs
// one line per interval:
//
//   OFFLOAD_PROFILE_SUMMARY <site> window_ms=.. count=.. slow=..
//       stats=avg/max <field>=<avg>/<max> ...
//
// An operation whose duration reaches the slow threshold is still logged in
// full, in the original "OFFLOAD_PROFILE <site> <field>=<value> ..." format,
// at WARNING. MOONCAKE_OFFLOAD_PROFILE_DETAIL=1 restores the full line for
// every operation and disables the summary.
// MOONCAKE_OFFLOAD_PROFILE_INTERVAL_SECONDS sets the interval (default 10).
//
// Every Record() call of a site must pass the same field names in the same
// order. Call sites hold a leaked function-local instance
// (`static auto* profile = new OffloadProfileSite(...)`) so that I/O threads
// still running at process exit never touch a destroyed site.
class OffloadProfileSite {
   public:
    struct Options {
        std::chrono::steady_clock::duration interval;
        uint64_t slow_threshold_us;
        bool detail;
    };

    // Options from the environment.
    static Options DefaultOptions();

    explicit OffloadProfileSite(const char* name,
                                Options options = DefaultOptions());

    // `duration_us`, when given, is compared against the slow threshold.
    void Record(std::initializer_list<OffloadProfileField> fields,
                std::optional<uint64_t> duration_us = std::nullopt);

   private:
    std::string FormatSummaryLocked(
        std::chrono::steady_clock::time_point now) const;
    void ResetLocked(std::chrono::steady_clock::time_point now);

    const std::string name_;
    const Options options_;

    std::mutex mutex_;
    std::vector<const char*> field_names_;
    std::vector<uint64_t> sums_;
    std::vector<uint64_t> maxes_;
    uint64_t count_ = 0;
    uint64_t slow_count_ = 0;
    std::chrono::steady_clock::time_point window_start_;
};

}  // namespace mooncake
