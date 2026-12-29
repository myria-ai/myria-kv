#include "offload_profile.h"

#include <algorithm>
#include <iomanip>
#include <sstream>

#include <glog/logging.h>

#include "environ.h"

namespace mooncake {

uint64_t OffloadSlowLogThresholdUs() {
    static const uint64_t threshold_us = Environ::GetUInt64(
        "MOONCAKE_OFFLOAD_SLOW_LOG_US", kDefaultOffloadSlowLogUs);
    return threshold_us;
}

OffloadProfileSite::Options OffloadProfileSite::DefaultOptions() {
    static const Options options = [] {
        const uint64_t interval_seconds = std::max<uint64_t>(
            1, Environ::GetUInt64("MOONCAKE_OFFLOAD_PROFILE_INTERVAL_SECONDS",
                                  kDefaultOffloadProfileIntervalSeconds));
        return Options{
            .interval = std::chrono::seconds(interval_seconds),
            .slow_threshold_us = OffloadSlowLogThresholdUs(),
            .detail =
                Environ::GetBool("MOONCAKE_OFFLOAD_PROFILE_DETAIL", false),
        };
    }();
    return options;
}

OffloadProfileSite::OffloadProfileSite(const char* name, Options options)
    : name_(name),
      options_(options),
      window_start_(std::chrono::steady_clock::now()) {}

void OffloadProfileSite::Record(
    std::initializer_list<OffloadProfileField> fields,
    std::optional<uint64_t> duration_us) {
    const bool slow =
        duration_us.has_value() && *duration_us >= options_.slow_threshold_us;
    if (slow || options_.detail) {
        std::ostringstream line;
        line << "OFFLOAD_PROFILE " << name_;
        for (const auto& field : fields) {
            line << ' ' << field.name << '=' << field.value;
        }
        if (slow) {
            LOG(WARNING) << line.str();
        } else {
            LOG(INFO) << line.str();
        }
    }
    if (options_.detail) {
        return;
    }

    std::string summary;
    {
        std::lock_guard<std::mutex> lock(mutex_);
        if (field_names_.empty()) {
            for (const auto& field : fields) {
                field_names_.push_back(field.name);
            }
            sums_.assign(field_names_.size(), 0);
            maxes_.assign(field_names_.size(), 0);
        }
        if (fields.size() != field_names_.size()) {
            LOG_FIRST_N(ERROR, 1)
                << "OFFLOAD_PROFILE " << name_ << " got " << fields.size()
                << " fields, expected " << field_names_.size()
                << "; sample not aggregated";
            return;
        }
        size_t i = 0;
        for (const auto& field : fields) {
            sums_[i] += field.value;
            maxes_[i] = std::max(maxes_[i], field.value);
            ++i;
        }
        ++count_;
        if (slow) {
            ++slow_count_;
        }

        const auto now = std::chrono::steady_clock::now();
        if (now - window_start_ < options_.interval) {
            return;
        }
        summary = FormatSummaryLocked(now);
        ResetLocked(now);
    }
    LOG(INFO) << summary;
}

std::string OffloadProfileSite::FormatSummaryLocked(
    std::chrono::steady_clock::time_point now) const {
    std::ostringstream line;
    line << "OFFLOAD_PROFILE_SUMMARY " << name_ << " window_ms="
         << std::chrono::duration_cast<std::chrono::milliseconds>(now -
                                                                  window_start_)
                .count()
         << " count=" << count_ << " slow=" << slow_count_ << " stats=avg/max"
         << std::fixed << std::setprecision(1);
    for (size_t i = 0; i < field_names_.size(); ++i) {
        line << ' ' << field_names_[i] << '='
             << static_cast<double>(sums_[i]) / static_cast<double>(count_)
             << '/' << maxes_[i];
    }
    return line.str();
}

void OffloadProfileSite::ResetLocked(
    std::chrono::steady_clock::time_point now) {
    std::fill(sums_.begin(), sums_.end(), 0);
    std::fill(maxes_.begin(), maxes_.end(), 0);
    count_ = 0;
    slow_count_ = 0;
    window_start_ = now;
}

}  // namespace mooncake
