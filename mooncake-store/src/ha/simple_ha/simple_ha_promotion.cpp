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

#include "ha/simple_ha/simple_ha_promotion.h"

namespace mooncake::ha::simple_ha {
namespace {

PromotionAction DecideUnreachable(const PromotionContext& context) {
    if (context.peer_presence_exists && !context.presence_wait_exhausted) {
        return PromotionAction::kWaitForPeer;
    }
    return context.local.has_data ? PromotionAction::kFailOpenServe
                                  : PromotionAction::kFailOpenEmptyStart;
}

}  // namespace

PromotionAction DecidePromotion(const PromotionContext& context) {
    if (!context.peer_probe_ok) {
        return DecideUnreachable(context);
    }

    // An incomplete merge is a partial copy of the peer's data, and its
    // applied / incarnation are still the pre-merge values, so they are not
    // compared. A reachable peer with records holds the complete data and
    // serves; an empty peer leaves the local records as the best copy.
    if (!context.merge_complete) {
        if (context.peer.has_value() && context.peer->has_data) {
            return PromotionAction::kResign;
        }
        return PromotionAction::kServeDegraded;
    }

    if (!context.peer.has_value()) {
        return context.local.has_data ? PromotionAction::kServe
                                      : PromotionAction::kServeEmptyStart;
    }

    // In one WAL instance the sequence decides, also when the newer state is
    // empty because its objects were removed: the peer's records are older.
    // An empty incarnation is no WAL state at all (a node that never synced
    // or served), so two of them are not the same instance: a fresh empty
    // node must not serve over a peer whose records come from a first merge.
    if (!context.local.incarnation.empty() &&
        context.peer->incarnation == context.local.incarnation) {
        if (context.peer->applied_seq > context.local.applied_seq) {
            return PromotionAction::kResign;
        }
        return context.local.has_data ? PromotionAction::kServe
                                      : PromotionAction::kServeEmptyStart;
    }

    // Incarnations are not comparable. Empty < has_data: an empty node (one
    // that restarted or started empty) must not become the checkpoint
    // provider while the peer has records (design note 03). If both sides
    // have records, the node holding the leader key serves and the peer
    // follows.
    if (!context.local.has_data && context.peer->has_data) {
        return PromotionAction::kResign;
    }
    if (context.local.has_data) {
        return PromotionAction::kServe;
    }
    return PromotionAction::kServeEmptyStart;
}

}  // namespace mooncake::ha::simple_ha
