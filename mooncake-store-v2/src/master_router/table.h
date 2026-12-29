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

// The vnode table as master-router reads it (master-router.md 3): one
// parser for the router, the copies, and the planning tool.
#pragma once

#include <array>
#include <cstdint>
#include <functional>
#include <map>
#include <optional>
#include <string>
#include <vector>

#include <async_simple/coro/Lazy.h>

#include <ylt/util/tl/expected.hpp>

#include "master_router/etcd_watch.h"
#include "mooncake_v2/master_router/master_router.h"

namespace mooncake::v2::master_router {

// What the C ABI's fixed strings hold (master-router.md 4.2).
inline constexpr size_t kMaxName = 63;

// "etcd://ep1,ep2" or "host:port", as --master_server_address.
bool GoodAddress(const std::string& a);

// A table checked: clusters by id (in order), each vnode's cluster.
inline constexpr uint16_t kNoPrevious = 0xFFFF;
struct Table {
    std::string json;  // as read: what the copies hold
    int64_t version = 0;
    std::map<std::string, std::string> masters;
    std::array<uint16_t, kVnodes> owner{};  // index into `masters`
    // In a transition (master-router.md 3.2): each vnode's previous owner,
    // index into `masters`, or kNoPrevious.
    std::array<uint16_t, kVnodes> previous{};
    bool transition = false;                // some vnode has one
    std::map<std::string, double> weights;  // as written; may be empty
};

// Why `json` is not a table, or the table.
tl::expected<Table, std::string> ParseTable(const std::string& json);

// The table put at `key` unless the one there is as new (compare-and-swap
// on its mod revision, read again after it moved, up to 8 times):
// master-router's copies, the planning tool's publishing.
enum class TablePut {
    kPut,
    kNotOlder,  // the one there is as new, or newer
    kFailed,    // no endpoint answered, or it kept moving
    kStopped,   // `stopping` said so
};
async_simple::coro::Lazy<TablePut> PutTableIfNewer(
    coro_io::ExecutorWrapper<>* executor,
    const std::vector<std::string>& endpoints, const std::string& key,
    const std::string& json, int64_t version,
    std::function<bool()> stopping = {},
    cinatra::coro_http_client** live = nullptr);

// The masters registered on the root's etcd (master-router.md 3.1): each
// cluster's address by id, as its clients put it, and the revision read at.
struct Registered {
    int64_t revision = 0;
    std::map<std::string, std::string> masters;
    // Registered once the table was out, waiting for the tool to add them
    // (master-router.md 3.2); read at their own revision.
    int64_t candidates_revision = 0;
    std::map<std::string, std::string> candidates;
};
async_simple::coro::Lazy<std::optional<Registered>> ReadRegistered(
    coro_io::ExecutorWrapper<>* executor,
    const std::vector<std::string>& endpoints,
    const std::string& root_cluster_id);

// The root's first table, put only while it has none and no registration
// changed since `registered_at` (one etcd transaction), so that the table
// holds what was read: the planning tool's publishing.
enum class FirstPut {
    kPut,
    kTableThere,  // the root has a table (published meanwhile)
    kChanged,     // a registration came or changed: read and plan again
    kFailed,      // no endpoint answered
};
async_simple::coro::Lazy<FirstPut> PutFirstTable(
    coro_io::ExecutorWrapper<>* executor,
    const std::vector<std::string>& endpoints,
    const std::string& root_cluster_id, const std::string& json,
    int64_t registered_at);

// A table after the root's first (PlanScale, FinishTable), put over the
// one read at `table_mod` in one etcd transaction, only if neither it nor
// any registration changed since `read`; `admit`'s clusters (added) moved
// from the candidates to the registered, `drop`'s (removed) registrations
// deleted, in the same transaction.
enum class ScalePut {
    kPut,
    kChanged,  // the table or a registration changed: read and plan again
    kFailed,   // no endpoint answered
};
async_simple::coro::Lazy<ScalePut> PutScaledTable(
    coro_io::ExecutorWrapper<>* executor,
    const std::vector<std::string>& endpoints,
    const std::string& root_cluster_id, const std::string& json,
    int64_t table_mod, const Registered& read,
    const std::map<std::string, std::string>& admit,
    const std::vector<std::string>& drop);

// The clusters of `masters` (id → address) whose etcd has no leader for
// them now (an id other than their master's --cluster_id, a wrong
// address, the master down), or did not answer: id → what is wrong. A
// host:port master is its own leader.
async_simple::coro::Lazy<std::map<std::string, std::string>> WithoutLeader(
    coro_io::ExecutorWrapper<>* executor,
    const std::map<std::string, std::string>& masters);

// One address one way: etcd://'s endpoints (without http:// or a trailing
// '/', lower case) sorted and ','-joined; host:port as given. Two clients of a cluster giving its etcd in another order
// register the same.
std::string CanonicalAddress(const std::string& address);

}  // namespace mooncake::v2::master_router
