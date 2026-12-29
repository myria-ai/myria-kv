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

#include "ha/simple_ha/simple_ha_state_machine.h"

#include <gtest/gtest.h>

namespace mooncake::ha::simple_ha {
namespace {

using Clock = SimpleHAStateMachine::Clock;
using TimePoint = SimpleHAStateMachine::TimePoint;

TEST(SimpleHAStateMachineTest, StartsAsStandby) {
    SimpleHAStateMachine machine;
    const auto snapshot = machine.Snapshot(Clock::now());
    EXPECT_EQ(snapshot.role, Role::kStandby);
    EXPECT_FALSE(snapshot.ready);
    EXPECT_TRUE(snapshot.merge_complete);
    EXPECT_FALSE(snapshot.degraded);
    EXPECT_FALSE(machine.IsLeader());

    SimpleHAStateMachine partial(false);
    EXPECT_FALSE(partial.merge_complete());
}

TEST(SimpleHAStateMachineTest, CandidateToLeaderToReady) {
    SimpleHAStateMachine machine;
    const auto now = Clock::now();

    EXPECT_TRUE(machine.BeginCandidate());
    EXPECT_TRUE(machine.IsCandidate());
    EXPECT_FALSE(machine.BeginCandidate());

    EXPECT_FALSE(machine.BecomeLeader("", now + std::chrono::seconds(4)));
    EXPECT_TRUE(machine.BecomeLeader("inc-1", now + std::chrono::seconds(4)));
    EXPECT_TRUE(machine.IsLeader());
    EXPECT_EQ(machine.incarnation(), "inc-1");
    EXPECT_FALSE(machine.CanServe(now));

    EXPECT_TRUE(machine.SetReady(true));
    EXPECT_TRUE(machine.CanServe(now));
    EXPECT_FALSE(machine.CanServe(now + std::chrono::seconds(4)));
}

TEST(SimpleHAStateMachineTest, ReadyRequiresLeader) {
    SimpleHAStateMachine machine;
    EXPECT_FALSE(machine.SetReady(true));
    EXPECT_FALSE(machine.CanServe(Clock::now()));
}

TEST(SimpleHAStateMachineTest, TickClearsReadyAfterServeDeadline) {
    SimpleHAStateMachine machine;
    const auto now = Clock::now();
    ASSERT_TRUE(machine.BeginCandidate());
    ASSERT_TRUE(machine.BecomeLeader("inc-1", now + std::chrono::seconds(3)));
    ASSERT_TRUE(machine.SetReady(true));

    EXPECT_FALSE(machine.Tick(now + std::chrono::seconds(2)));
    EXPECT_TRUE(machine.Tick(now + std::chrono::seconds(3)));
    EXPECT_FALSE(machine.CanServe(now + std::chrono::seconds(3)));
    EXPECT_FALSE(machine.Snapshot(now + std::chrono::seconds(3)).ready);
}

TEST(SimpleHAStateMachineTest, RenewOnlyUpdatesLeaderDeadline) {
    SimpleHAStateMachine machine;
    const auto now = Clock::now();
    EXPECT_FALSE(machine.Renew(now + std::chrono::seconds(3)));

    ASSERT_TRUE(machine.BeginCandidate());
    EXPECT_FALSE(machine.Renew(now + std::chrono::seconds(3)));

    ASSERT_TRUE(machine.BecomeLeader("inc-1", now + std::chrono::seconds(1)));
    ASSERT_TRUE(machine.SetReady(true));
    const auto renewed = now + std::chrono::seconds(3);
    EXPECT_TRUE(machine.Renew(renewed));
    EXPECT_TRUE(machine.CanServe(now + std::chrono::seconds(2)));
    EXPECT_FALSE(machine.CanServe(renewed));
}

TEST(SimpleHAStateMachineTest, ResignReturnsToStandbyAndClearsDegraded) {
    SimpleHAStateMachine machine(false);
    const auto now = Clock::now();
    ASSERT_TRUE(machine.BeginCandidate());
    ASSERT_TRUE(machine.BecomeLeader("inc-1", now + std::chrono::seconds(3)));
    ASSERT_TRUE(machine.SetReady(true));
    machine.SetDegraded(true);

    machine.Resign();
    const auto snapshot = machine.Snapshot(now);
    EXPECT_EQ(snapshot.role, Role::kStandby);
    EXPECT_FALSE(snapshot.ready);
    EXPECT_FALSE(snapshot.merge_complete);
    EXPECT_FALSE(snapshot.degraded);
    EXPECT_TRUE(snapshot.incarnation.empty());
    EXPECT_FALSE(machine.Renew(now + std::chrono::seconds(3)));
    EXPECT_TRUE(machine.BeginCandidate());

    // Resign from standby also clears a stale degraded flag.
    machine.Resign();
    machine.SetDegraded(true);
    machine.Resign();
    EXPECT_FALSE(machine.degraded());
}

TEST(SimpleHAStateMachineTest, MergeAndDegradedFlagsAreIndependent) {
    SimpleHAStateMachine machine;
    machine.SetMergeComplete(false);
    EXPECT_FALSE(machine.merge_complete());
    EXPECT_FALSE(machine.degraded());

    machine.SetDegraded(true);
    EXPECT_TRUE(machine.degraded());
    machine.SetMergeComplete(true);
    EXPECT_TRUE(machine.merge_complete());
    EXPECT_TRUE(machine.degraded());

    machine.SetDegraded(false);
    EXPECT_FALSE(machine.degraded());
}

}  // namespace
}  // namespace mooncake::ha::simple_ha
