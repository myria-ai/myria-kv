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

#include <cstdint>

namespace mooncake::ha::simple_ha {

/**
 * Outcome of a move-drain (design note 04): the demoted leader's serving
 * metadata was moved, object by object, into its local checkpoint.
 */
struct SimpleHADrainStats {
    uint64_t objects{0};
    uint64_t memory_segments{0};
    uint64_t nof_segments{0};
    uint64_t local_disk_segments{0};
    // LOCAL_DISK replicas of disks deregistered by an unmount or expiry
    // whose cleanup had not reached them: dropped with their disk.
    uint64_t departed_local_disk_replicas{0};
};

/**
 * Outcome of a promotion restore: local checkpoint records turned back into
 * serving metadata. The dropped counters are records that cannot be served
 * by this node (unknown or unsupported segment, overlapping or invalid
 * buffer ranges); they are logged and not kept.
 */
struct SimpleHARestoreStats {
    uint64_t objects{0};
    uint64_t replicas{0};
    uint64_t memory_segments{0};
    uint64_t local_disk_segments{0};
    uint64_t clients{0};
    // Local disk owners without a memory segment, restored as expired
    // (client-state.md 3.4): their disks kept, not read until they ping.
    uint64_t expired_clients{0};
    uint64_t dropped_objects{0};
    uint64_t dropped_replicas{0};
    uint64_t dropped_segments{0};
};

}  // namespace mooncake::ha::simple_ha
