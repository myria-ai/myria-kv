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

#include <gtest/gtest.h>

#include <string>
#include <vector>

namespace mooncake::ha::simple_ha {
namespace {

SimpleHAProbeState State(bool has_data, WalSeq applied,
                         IncarnationId incarnation) {
    SimpleHAProbeState state;
    state.has_data = has_data;
    state.key_count = has_data ? 1 : 0;
    state.applied_seq = applied;
    state.incarnation = std::move(incarnation);
    return state;
}

PromotionContext Context(SimpleHAProbeState local, SimpleHAProbeState peer,
                         bool same_incarnation = true) {
    PromotionContext context;
    context.local = std::move(local);
    context.peer_probe_ok = true;
    context.peer = std::move(peer);
    if (!same_incarnation && context.peer->incarnation ==
                                 context.local.incarnation) {
        context.peer->incarnation += "-old";
    }
    return context;
}

TEST(SimpleHAPromotionTest, SameIncarnationComparesApplied) {
    auto context = Context(State(true, 10, "inc"), State(true, 11, "inc"));
    EXPECT_EQ(DecidePromotion(context), PromotionAction::kResign);

    context = Context(State(true, 10, "inc"), State(true, 10, "inc"));
    EXPECT_EQ(DecidePromotion(context), PromotionAction::kServe);

    context = Context(State(true, 10, "inc"), State(true, 9, "inc"));
    EXPECT_EQ(DecidePromotion(context), PromotionAction::kServe);
}

// In one WAL instance an empty state can be the newer one: the leader removed
// every object after the standby's last pull. The applied sequence decides,
// so the empty node serves and the node with the removed records resigns,
// instead of both resigning to each other.
TEST(SimpleHAPromotionTest, SameIncarnationEmptyAheadOfRecordsServes) {
    auto context = Context(State(false, 9, "inc"), State(true, 5, "inc"));
    EXPECT_EQ(DecidePromotion(context), PromotionAction::kServeEmptyStart);

    context = Context(State(true, 5, "inc"), State(false, 9, "inc"));
    EXPECT_EQ(DecidePromotion(context), PromotionAction::kResign);
}

// An empty incarnation is no WAL state: a node restarted empty and a peer
// with records from its first, interrupted merge both report "". They are
// not in one WAL instance, so the empty node resigns instead of serving an
// empty start that the peer would merge, cleaning the only copy it holds.
TEST(SimpleHAPromotionTest, EmptyIncarnationsAreNotTheSameInstance) {
    auto context = Context(State(false, 0, ""), State(true, 0, ""));
    EXPECT_EQ(DecidePromotion(context), PromotionAction::kResign);

    context = Context(State(true, 0, ""), State(false, 0, ""));
    EXPECT_EQ(DecidePromotion(context), PromotionAction::kServe);

    context = Context(State(false, 0, ""), State(false, 0, ""));
    EXPECT_EQ(DecidePromotion(context), PromotionAction::kServeEmptyStart);
}

TEST(SimpleHAPromotionTest, DifferentIncarnationEmptyLosesToData) {
    auto context = Context(State(false, 0, "new"), State(true, 5, "old"),
                           /*same_incarnation=*/false);
    EXPECT_EQ(DecidePromotion(context), PromotionAction::kResign);

    context = Context(State(true, 0, "new"), State(false, 0, "old"),
                      /*same_incarnation=*/false);
    EXPECT_EQ(DecidePromotion(context), PromotionAction::kServe);

    context = Context(State(true, 0, "new"), State(true, 100, "old"),
                      /*same_incarnation=*/false);
    EXPECT_EQ(DecidePromotion(context), PromotionAction::kServe);

    context = Context(State(false, 0, "new"), State(false, 0, "old"),
                      /*same_incarnation=*/false);
    EXPECT_EQ(DecidePromotion(context), PromotionAction::kServeEmptyStart);
}

// An incomplete merge is a partial copy of the peer's data: it resigns to a
// reachable peer with records whatever the pre-merge applied / incarnation
// say, and serves degraded only when the peer is empty (design note 04).
TEST(SimpleHAPromotionTest, IncompleteMergeResignsToPeerWithRecords) {
    // Same incarnation and applied: a complete merge would serve.
    auto context = Context(State(true, 1, "inc"), State(true, 1, "inc"));
    context.merge_complete = false;
    EXPECT_EQ(DecidePromotion(context), PromotionAction::kResign);

    // Different incarnations with records on both sides: a complete merge
    // would let the leader key holder serve.
    context = Context(State(true, 1, "old"), State(true, 1, "peer"),
                      /*same_incarnation=*/false);
    context.merge_complete = false;
    EXPECT_EQ(DecidePromotion(context), PromotionAction::kResign);

    context = Context(State(false, 0, "inc"), State(true, 1, "inc"));
    context.merge_complete = false;
    EXPECT_EQ(DecidePromotion(context), PromotionAction::kResign);
}

TEST(SimpleHAPromotionTest, IncompleteMergeServesDegradedWithEmptyPeer) {
    auto context = Context(State(true, 1, "old"), State(false, 0, "peer"),
                           /*same_incarnation=*/false);
    context.merge_complete = false;
    EXPECT_EQ(DecidePromotion(context), PromotionAction::kServeDegraded);
}

// With an unreachable peer the presence rules apply whatever the merge state.
TEST(SimpleHAPromotionTest, IncompleteMergeWithUnreachablePeerUsesPresence) {
    PromotionContext context;
    context.merge_complete = false;
    context.local = State(true, 1, "inc");
    context.peer_probe_ok = false;
    context.peer_presence_exists = true;
    EXPECT_EQ(DecidePromotion(context), PromotionAction::kWaitForPeer);

    context.peer_presence_exists = false;
    EXPECT_EQ(DecidePromotion(context), PromotionAction::kFailOpenServe);
}

TEST(SimpleHAPromotionTest, UnreachablePeerWithPresenceWaits) {
    PromotionContext context;
    context.local = State(true, 1, "inc");
    context.peer_probe_ok = false;
    context.peer_presence_exists = true;
    context.presence_wait_exhausted = false;
    EXPECT_EQ(DecidePromotion(context), PromotionAction::kWaitForPeer);
}

TEST(SimpleHAPromotionTest, UnreachablePeerAfterWaitFailsOpen) {
    PromotionContext context;
    context.local = State(true, 1, "inc");
    context.peer_probe_ok = false;
    context.peer_presence_exists = true;
    context.presence_wait_exhausted = true;
    EXPECT_EQ(DecidePromotion(context), PromotionAction::kFailOpenServe);

    context.local = State(false, 0, "inc");
    EXPECT_EQ(DecidePromotion(context),
              PromotionAction::kFailOpenEmptyStart);
}

TEST(SimpleHAPromotionTest, MissingPresenceFailsOpen) {
    PromotionContext context;
    context.local = State(true, 1, "inc");
    context.peer_probe_ok = false;
    context.peer_presence_exists = false;
    EXPECT_EQ(DecidePromotion(context), PromotionAction::kFailOpenServe);

    context.local = State(false, 0, "inc");
    EXPECT_EQ(DecidePromotion(context),
              PromotionAction::kFailOpenEmptyStart);
}

TEST(SimpleHAPromotionTest, EmptyLocalServesEmptyStartWhenPeerAlsoEmpty) {
    auto context = Context(State(false, 0, "inc"), State(false, 0, "inc"));
    EXPECT_EQ(DecidePromotion(context), PromotionAction::kServeEmptyStart);
}

// Invariant 17: at most one side resigns. Of two nodes with complete local
// state that probe each other, the one that resigns leaves the other serving
// when that one holds the leader key.
TEST(SimpleHAPromotionTest, AtMostOneSideResigns) {
    std::vector<SimpleHAProbeState> states;
    for (const bool has_data : {false, true}) {
        for (const WalSeq applied : {0, 5, 9}) {
            for (const char* incarnation : {"", "inc-a", "inc-b"}) {
                states.push_back(State(has_data, applied, incarnation));
            }
        }
    }
    const auto describe = [](const SimpleHAProbeState& state) {
        return std::string(state.has_data ? "records" : "empty") + "@" +
               std::to_string(state.applied_seq) + "/" + state.incarnation;
    };
    for (const auto& a : states) {
        for (const auto& b : states) {
            const auto a_decides = DecidePromotion(Context(a, b));
            const auto b_decides = DecidePromotion(Context(b, a));
            EXPECT_FALSE(a_decides == PromotionAction::kResign &&
                         b_decides == PromotionAction::kResign)
                << describe(a) << " vs " << describe(b);
        }
    }
}

// An incomplete merge resigns to any peer with records, whatever its own
// applied state. The peer it merged from was serving, so that peer is
// complete and holds the merged WAL's records or a different WAL instance;
// when that peer holds the key and probes the merging node, it serves.
TEST(SimpleHAPromotionTest, PeerOfAnIncompleteMergeServes) {
    const auto leader = State(true, 9, "inc");
    // Behind in the same WAL (a resync after a ring overrun), from an older
    // WAL instance, or empty before the merge.
    for (const auto& merging : {State(true, 3, "inc"), State(true, 20, "older"),
                                State(false, 0, "")}) {
        auto resigning = Context(merging, leader);
        resigning.merge_complete = false;
        EXPECT_EQ(DecidePromotion(resigning), PromotionAction::kResign)
            << merging.applied_seq << "/" << merging.incarnation;
        EXPECT_NE(DecidePromotion(Context(leader, merging)),
                  PromotionAction::kResign)
            << merging.applied_seq << "/" << merging.incarnation;
    }
}

}  // namespace
}  // namespace mooncake::ha::simple_ha
