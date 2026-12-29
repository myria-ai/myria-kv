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

#include <glog/logging.h>

#include <utility>

namespace mooncake::ha::simple_ha {

SimpleHAStateMachine::SimpleHAStateMachine(bool initial_merge_complete)
    : merge_complete_(initial_merge_complete) {}

SimpleHAStateSnapshot SimpleHAStateMachine::Snapshot(TimePoint now) const {
    std::lock_guard<std::mutex> lock(mutex_);
    return SimpleHAStateSnapshot{
        .role = role_,
        .ready = CanServeLocked(now),
        .merge_complete = merge_complete_,
        .degraded = degraded_,
        .serve_until = serve_until_,
        .incarnation = incarnation_,
    };
}

Role SimpleHAStateMachine::role() const {
    std::lock_guard<std::mutex> lock(mutex_);
    return role_;
}

bool SimpleHAStateMachine::IsLeader() const { return role() == Role::kLeader; }

bool SimpleHAStateMachine::IsCandidate() const {
    return role() == Role::kCandidate;
}

bool SimpleHAStateMachine::merge_complete() const {
    std::lock_guard<std::mutex> lock(mutex_);
    return merge_complete_;
}

bool SimpleHAStateMachine::degraded() const {
    std::lock_guard<std::mutex> lock(mutex_);
    return degraded_;
}

std::string SimpleHAStateMachine::incarnation() const {
    std::lock_guard<std::mutex> lock(mutex_);
    return incarnation_;
}

bool SimpleHAStateMachine::CanServe(TimePoint now) const {
    std::lock_guard<std::mutex> lock(mutex_);
    return CanServeLocked(now);
}

bool SimpleHAStateMachine::CanServeLocked(TimePoint now) const {
    return role_ == Role::kLeader && ready_ && now < serve_until_;
}

bool SimpleHAStateMachine::Tick(TimePoint now) {
    std::lock_guard<std::mutex> lock(mutex_);
    if (role_ != Role::kLeader || !ready_ || now < serve_until_) {
        return false;
    }
    ready_ = false;
    LOG(WARNING) << "simple_ha: serve deadline passed, ready=false"
                 << ", incarnation=" << incarnation_;
    return true;
}

bool SimpleHAStateMachine::BeginCandidate() {
    std::lock_guard<std::mutex> lock(mutex_);
    if (role_ != Role::kStandby) {
        return false;
    }
    role_ = Role::kCandidate;
    LOG(INFO) << "simple_ha: role standby -> candidate";
    return true;
}

bool SimpleHAStateMachine::BecomeLeader(std::string incarnation,
                                        TimePoint serve_until) {
    std::lock_guard<std::mutex> lock(mutex_);
    if (role_ != Role::kCandidate || incarnation.empty()) {
        return false;
    }
    role_ = Role::kLeader;
    ready_ = false;
    incarnation_ = std::move(incarnation);
    serve_until_ = serve_until;
    LOG(INFO) << "simple_ha: role candidate -> leader"
              << ", incarnation=" << incarnation_
              << ", serve_until=" << serve_until_.time_since_epoch().count();
    return true;
}

bool SimpleHAStateMachine::Renew(TimePoint serve_until) {
    std::lock_guard<std::mutex> lock(mutex_);
    if (role_ != Role::kLeader) {
        return false;
    }
    serve_until_ = serve_until;
    VLOG(1) << "simple_ha: lease renewed, serve_until="
            << serve_until_.time_since_epoch().count();
    return true;
}

void SimpleHAStateMachine::Resign() {
    std::lock_guard<std::mutex> lock(mutex_);
    const Role previous = role_;
    if (previous == Role::kStandby) {
        ready_ = false;
        degraded_ = false;
        return;
    }
    role_ = Role::kStandby;
    ready_ = false;
    degraded_ = false;
    incarnation_.clear();
    serve_until_ = TimePoint{};
    LOG(INFO) << "simple_ha: role " << RoleToString(previous)
              << " -> standby (resigned)";
}

bool SimpleHAStateMachine::SetReady(bool ready) {
    std::lock_guard<std::mutex> lock(mutex_);
    if (ready && role_ != Role::kLeader) {
        return false;
    }
    if (ready_ != ready) {
        LOG(INFO) << "simple_ha: ready=" << (ready ? "true" : "false")
                  << ", role=" << RoleToString(role_);
    }
    ready_ = ready;
    return true;
}

void SimpleHAStateMachine::SetMergeComplete(bool complete) {
    std::lock_guard<std::mutex> lock(mutex_);
    if (merge_complete_ == complete) {
        return;
    }
    merge_complete_ = complete;
    LOG(INFO) << "simple_ha: merge_complete="
              << (merge_complete_ ? "true" : "false");
}

void SimpleHAStateMachine::SetDegraded(bool degraded) {
    std::lock_guard<std::mutex> lock(mutex_);
    if (degraded_ == degraded) {
        return;
    }
    degraded_ = degraded;
    if (degraded_) {
        LOG(WARNING) << "simple_ha: degraded=true";
    } else {
        LOG(INFO) << "simple_ha: degraded=false";
    }
}

}  // namespace mooncake::ha::simple_ha
