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

// master-router (master-router.md): where the masters of one mooncake
// deployment are. A root cluster holds the vnode table (vnode → cluster
// id, and each cluster's address, as its clients registered it); each
// cluster's leader is read from its own etcd (Simple HA's master_view) and
// followed. No table: one master, the root.
//
// Lookups read what this process holds (no call, any thread); leader
// changes come to one callback, on master-router's own thread. The C ABI
// (mooncake_master_router.h) is this, for other languages.
#pragma once

#include <chrono>
#include <cstdint>
#include <functional>
#include <memory>
#include <optional>
#include <string>
#include <string_view>
#include <vector>

#include <ylt/util/tl/expected.hpp>

namespace mooncake::v2::prom {
class Writer;
}

namespace mooncake::v2::master_router {

inline constexpr uint32_t kVnodes = 4096;
// The vnode of a key placed on a chosen cluster: none of the 4096, never
// moved (master-router.md 4.1).
inline constexpr uint16_t kPinned = 0xFFFF;

// xxh64(route_key, seed 0) >> 52: the routing rule every language follows
// (architecture.md 5.1).
uint16_t VnodeOf(std::string_view route_key);

struct Route {
    std::string cluster_id;
    std::string leader;  // host:port; empty: no leader now (failing over)
    int64_t leader_version = 0;  // the master_view's create revision
    int64_t table_version = 0;   // of the table looked up in; 0: none
    uint16_t vnode = kPinned;    // Lookup: the route_key's
};

// A cluster without a leader now is not an error: its Route comes with
// `leader` empty (failing over; retry, as a call to it would fail).
enum class RouteError {
    kNotReady,  // the table (or that there is none) not read yet
    kNotFound,  // no such cluster in the table
};
const char* ToString(RouteError e);

struct RouterOptions {
    // This process's own cluster (a real client's --cluster_id, when the
    // host gives memory or disk): each new table is checked against the
    // copy on its etcd and put there if that copy is older (master-router.md
    // 5), so that a member can stand in as the root. Empty, or the root: no
    // copy.
    std::string home_cluster_id;
    // Its address (--master_server_address): its leader followed, and Get
    // finds it, even while the table does not have it (registered, not
    // given vnodes yet); lookups never go to it then.
    std::string home_address;
    // The check waits a random time up to this first, so that the
    // clients of a cluster do not all ask at once.
    std::chrono::milliseconds copy_jitter{10000};
};

// A cluster id as 1.x takes `given` (--cluster_id; Create's
// root_cluster_id): itself, or empty, $MC_STORE_CLUSTER_ID, or else
// "mooncake_cluster".
std::string RootClusterId(std::string_view given);

// A cluster's master registered on the root's etcd, at
// mooncake-store/<root>/masters/<cluster id> (master-router.md 3.1), by
// each of its clients as it starts: the table's tool gives vnodes to the
// registered. Put only if absent and never over another address; one etcd
// transaction each, so any number of clients at once register once. Once
// the table is out, a cluster not in it registers as a candidate
// (mooncake-store/<root>/candidates/<cluster id>) and waits: only the
// tool adds one (master-router.md 3.2), never by itself, so that a
// cluster just removed does not come back.
struct Registration {
    enum class Result {
        kRegistered,    // put now
        kAlready,       // there, at this address (another client put it)
        kInTable,       // not registered, but the table has it here
        kOtherAddress,  // registered (or in the table) elsewhere: `there`
        kCandidate,     // the table is out without it: waiting to be added
        kNoRoot,  // a member's: the root's etcd has no cluster of that id
        kNoAnswer,      // the root's etcd did not answer in time
        kBadRoot,       // the root is not etcd://...
    };
    Result result = Result::kNoAnswer;
    std::string there;  // kOtherAddress: the address the root has
    bool ok() const {
        return result == Result::kRegistered || result == Result::kAlready ||
               result == Result::kInTable;
    }
};
const char* ToString(Registration::Result r);
// A member (cluster_id not the root's) first finds the root there: its
// master's view, its clients' registration or its table; else the root's
// address or id is wrong, and its registration would be where no tool
// looks. Tries for up to `wait`.
Registration RegisterMaster(const std::string& root,
                            const std::string& root_cluster_id,
                            const std::string& cluster_id,
                            const std::string& address,
                            std::chrono::milliseconds wait);

// Whether two addresses name one etcd: both etcd://... sharing an endpoint
// (http:// and a trailing '/' aside, the host's case aside), or one
// host:port. One etcd under two names (a service's, an IP) is not seen.
bool SameEtcd(std::string_view a, std::string_view b);

class MasterRouter {
   public:
    using LeaderChanged = std::function<void(const Route&)>;

    using Options = RouterOptions;

    // `root`: "etcd://ep1,ep2" (endpoints ',' or ';' separated, host:port
    // or URLs) or "host:port" (that one master, as root_cluster_id).
    // `root_cluster_id` empty: $MC_STORE_CLUSTER_ID, else
    // "mooncake_cluster", as 1.x. Waits up to `wait` for the table and the
    // leaders; returns null only for a bad `root`. `on_leader_change`
    // (may be empty): every cluster's leader once known, then each change,
    // in order per cluster; on master-router's thread, quick, and never
    // destroying this.
    static std::unique_ptr<MasterRouter> Create(
        std::string root, std::string root_cluster_id,
        std::chrono::milliseconds wait, LeaderChanged on_leader_change = {},
        Options options = {});
    virtual ~MasterRouter() = default;

    // The cluster of `route_key`'s vnode, its leader, and the vnode.
    virtual tl::expected<Route, RouteError> Lookup(
        std::string_view route_key) const = 0;
    // Every cluster `route_key` is to be asked at, in order: its vnode's,
    // then, while the vnode is moving (master-router.md 3.2), the one it was
    // on, for what the first does not have.
    virtual tl::expected<std::vector<Route>, RouteError> LookupAll(
        std::string_view route_key) const = 0;
    // A cluster by id: the home cluster (in the table or not), a chosen
    // cluster. vnode kPinned.
    virtual tl::expected<Route, RouteError> Get(
        std::string_view cluster_id) const = 0;
    // Every cluster in the table (the root alone without one), by id.
    virtual std::vector<Route> List() const = 0;
    // For splitting a batch by master (the real client's; the C ABI looks
    // up key by key). The cluster every vnode is on, when one is and none
    // is moving (no table: the root): any key's, nothing to split. Nothing
    // before ready.
    virtual std::optional<Route> OnlyCluster() const = 0;
    // A batch's keys by cluster, from one table: keys[i] is on
    // clusters[of[i]], as Lookup says; while its vnode is moving, it was on
    // clusters[previous[i]] (else kNoPrevious), as LookupAll says.
    // `clusters`: those the keys are on (by first key), then those only
    // some were on. O(keys), no allocation per key.
    static constexpr uint32_t kNoPrevious = UINT32_MAX;
    struct Sorted {
        std::vector<Route> clusters;
        std::vector<uint32_t> of;
        std::vector<uint32_t> previous;  // empty: none is moving
    };
    virtual tl::expected<Sorted, RouteError> Sort(
        const std::vector<std::string>& keys) const = 0;
    // The root's cluster id (root_cluster_id, or the default it fell to).
    virtual const std::string& root_cluster_id() const = 0;

    // What this process routes by, for a person to look at (the real
    // client's GET /router): from what lookups read, no call.
    struct View {
        bool ready = false;
        std::string root_cluster_id;
        std::string home_cluster_id;  // RouterOptions'; empty: none
        int64_t table_version = 0;    // 0: no table (the root alone)
        uint32_t moving_vnodes = 0;   // in a transition (master-router.md 3.2)
        struct Cluster {
            std::string cluster_id;
            std::string address;  // its --master_server_address, as given
            std::string leader;   // empty: failing over
            int64_t leader_version = 0;
            uint32_t vnodes = 0;      // on it
            uint32_t moving_in = 0;   // of them, read where they were on a miss
            uint32_t moving_out = 0;  // vnodes it was on, now another's
            bool in_table = true;  // false: the home, not given vnodes yet
        };
        std::vector<Cluster> clusters;  // by id
    };
    virtual View Describe() const = 0;

    // Stats: the table's version, each cluster's leader and its changes,
    // watches renewed, tables refused.
    struct Stats {
        int64_t table_version = 0;
        uint64_t tables_refused = 0;
        uint64_t watch_restarts = 0;
        uint64_t leader_changes = 0;
        // The home cluster's copy of the table: checked, put (it was
        // older), checks that failed (its etcd not answering).
        uint64_t copies_checked = 0, copies_put = 0, copy_failures = 0;
        bool ready = false;
    };
    virtual Stats GetStats() const = 0;
    virtual void RenderMetrics(prom::Writer& w) const = 0;
};

// The real client's GET /router, as JSON: Describe(); with a route key,
// where it is asked (LookupAll): its vnode's cluster, then, while the vnode
// is moving, the one it was on ("previous", else null). `ok` false: not
// ready (the body says so).
struct Page {
    bool ok = true;
    std::string json;
};
Page RouterPage(const MasterRouter& router);
Page RouterPage(const MasterRouter& router, std::string_view route_key);

}  // namespace mooncake::v2::master_router
