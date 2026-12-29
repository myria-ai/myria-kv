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

// How long evicted values had gone without an access, for eviction metrics
// (1.x #30). Engines report each value's last access in ObjectInfo; the
// eviction listener, which knows whether the eviction went ahead, sums the
// committed ones with these helpers.
#pragma once

#include <algorithm>
#include <chrono>
#include <cstdint>
#include <limits>
#include <optional>
#include <span>

#include "mooncake_v2/local_engine/local_engine.h"

namespace mooncake::v2::local_engine {

inline bool AccessKnown(const ObjectInfo& info) {
    return info.last_access != std::chrono::system_clock::time_point::min();
}

// Whole seconds from the last access to `now`. A value recovered at Open
// and not read since: from its write (reads before the restart are not
// known, so it may be counted longer than it was). nullopt when neither
// is known.
inline std::optional<int64_t> IdleSeconds(
    const ObjectInfo& info, std::chrono::system_clock::time_point now) {
    const auto from = AccessKnown(info) ? info.last_access : info.written;
    if (from == std::chrono::system_clock::time_point::min()) {
        return std::nullopt;
    }
    return std::max<int64_t>(
        0,
        std::chrono::duration_cast<std::chrono::seconds>(now - from).count());
}

struct EvictionIdleSummary {
    // Values whose idle seconds are known (IdleSeconds), and those.
    uint64_t known_keys = 0;
    int64_t idle_sum_s = 0;
    int64_t idle_min_s = std::numeric_limits<int64_t>::max();
    int64_t idle_max_s = 0;
    // Values read in this process, never read between their write and
    // their eviction.
    uint64_t never_read_keys = 0;
    // Values whose last access and write are both unknown: left out of the
    // idle seconds (as 1.x: known_keys + no_access_record_keys are all the
    // values). One recovered at Open and not read since counts from its
    // write, in known_keys.
    uint64_t no_access_record_keys = 0;

    void Add(const ObjectInfo& info,
             std::chrono::system_clock::time_point now) {
        const auto idle = IdleSeconds(info, now);
        if (!idle) {
            ++no_access_record_keys;
            return;
        }
        ++known_keys;
        idle_sum_s += *idle;
        idle_min_s = std::min(idle_min_s, *idle);
        idle_max_s = std::max(idle_max_s, *idle);
        // Whether it was read before the restart is not known.
        if (AccessKnown(info) && !info.read_since_write) {
            ++never_read_keys;
        }
    }
    void Add(std::span<const ObjectInfo> items,
             std::chrono::system_clock::time_point now) {
        for (const auto& info : items) Add(info, now);
    }
};

}  // namespace mooncake::v2::local_engine
