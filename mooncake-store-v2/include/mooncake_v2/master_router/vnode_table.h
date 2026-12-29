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

// The vnode table (master-router.md 3) planned and checked: what the
// planning tool, mooncake_vnode_table, is made of. master-router reads
// tables; it never writes one but the copies (master-router.md 5).
// Addresses come from the registered masters (master-router.h,
// RegisterMaster).
#pragma once

#include <cstdint>
#include <map>
#include <string>
#include <vector>

#include <ylt/util/tl/expected.hpp>

namespace mooncake::v2::master_router {

struct PlannedMaster {
    std::string cluster_id;
    // As --master_server_address: "etcd://ep1,ep2" (its master_view read
    // there) or "host:port".
    std::string address;
    // Its capacity in any unit: the vnodes are shared in proportion
    // (architecture.md 5.2).
    double weight = 1;
};

// A table at `version` giving each master vnodes in proportion to its
// weight, at least one; or why `masters` cannot have one. The same input
// gives the same table.
// The weights are kept in the table, for scaling later (PlanScale).
// - No `previous` (a table's JSON): one range each, in the order given.
// - Else as few vnodes moved as can be (each moved one's keys are misses
//   after, nothing is copied): a cluster keeps what it has up to its
//   share; those over it give their highest vnodes, the clusters gone all
//   theirs, to those under it, in the order given. A cluster's vnodes are
//   not one range any more.
tl::expected<std::string, std::string> PlanTable(
    int64_t version, const std::vector<PlannedMaster>& masters,
    const std::string& previous = "");

// How many vnodes are on another cluster in table `to` than in `from`.
tl::expected<uint32_t, std::string> VnodesMoved(const std::string& from,
                                                const std::string& to);

// Scaling (master-router.md 3.2): from the published table `from` (with
// no transition on), the clusters of `add` given vnodes and those of
// `remove` theirs given away, at once, as few moved as can be; each moved
// vnode's `previous` is its owner in `from`, which reads go to on a miss.
// The clusters removed stay in `masters` as previous only. Weights: `from`'s
// (a table without them: each cluster's vnodes now, scaled to a mean of 1);
// an added cluster's left out (0) is their mean. Version: `from`'s + 1.
struct ScalePlan {
    std::string json;
    uint32_t moved = 0;
};
tl::expected<ScalePlan, std::string> PlanScale(
    const std::string& from, const std::vector<PlannedMaster>& add,
    const std::vector<std::string>& remove);

// The end of a transition: `from` with no `previous`, the clusters that
// own no vnode (the removed) taken out of `masters` (returned), version + 1.
struct Finished {
    std::string json;
    std::vector<std::string> dropped;
};
tl::expected<Finished, std::string> FinishTable(const std::string& from);

// What a table holds, as master-router would take it; or why it would
// refuse it.
struct TableSummary {
    int64_t version = 0;
    std::map<std::string, std::string> masters;  // by cluster id
    std::map<std::string, uint32_t> vnodes;      // each cluster's count
    // In a transition: each cluster's count of vnodes it is the previous
    // owner of; their sum.
    std::map<std::string, uint32_t> previous;
    uint32_t moved = 0;
    std::map<std::string, double> weights;  // as the table has them
};
tl::expected<TableSummary, std::string> CheckTable(const std::string& json);

}  // namespace mooncake::v2::master_router
