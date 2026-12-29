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
#include <optional>

#include "ha/simple_ha/simple_ha_types.h"

namespace mooncake::ha::simple_ha {

struct SimpleHAProbeState {
    bool has_data{false};
    uint64_t key_count{0};
    WalSeq applied_seq{0};
    IncarnationId incarnation;
};

struct PromotionContext {
    bool merge_complete{true};
    SimpleHAProbeState local;
    bool peer_probe_ok{false};
    std::optional<SimpleHAProbeState> peer;
    // Presence key of the peer process exists.
    bool peer_presence_exists{false};
    // The bounded presence wait (simple_ha_presence_max_wait_ms) expired.
    bool presence_wait_exhausted{false};
};

enum class PromotionAction : uint8_t {
    kServe = 0,
    // Serve from the local checkpoint while marking degraded: the merge is
    // incomplete and the reachable peer has no records.
    kServeDegraded = 1,
    // Serve with an empty local checkpoint; log the empty-start warning.
    kServeEmptyStart = 2,
    // Peer is alive (presence) but RPC is not reachable; keep retrying.
    kWaitForPeer = 3,
    // Presence is gone and the local checkpoint has data: availability first.
    kFailOpenServe = 4,
    // Presence is gone and the local checkpoint is empty: availability first.
    kFailOpenEmptyStart = 5,
    // The peer is ahead / authoritative (or this node is empty or still
    // merging while the peer has records); release leadership and follow.
    kResign = 6,
};

inline const char* PromotionActionToString(PromotionAction action) {
    switch (action) {
        case PromotionAction::kServe:
            return "serve";
        case PromotionAction::kServeDegraded:
            return "serve_degraded";
        case PromotionAction::kServeEmptyStart:
            return "serve_empty_start";
        case PromotionAction::kWaitForPeer:
            return "wait_for_peer";
        case PromotionAction::kFailOpenServe:
            return "fail_open_serve";
        case PromotionAction::kFailOpenEmptyStart:
            return "fail_open_empty_start";
        case PromotionAction::kResign:
            return "resign";
    }
    return "unknown";
}

/**
 * Implements the promotion decision table from section 04 of the Simple HA
 * design note. The caller has already won the campaign, holds the leader key
 * and has ready=false.
 */
PromotionAction DecidePromotion(const PromotionContext& context);

}  // namespace mooncake::ha::simple_ha
