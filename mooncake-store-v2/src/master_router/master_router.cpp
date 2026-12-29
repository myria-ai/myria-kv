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

#include "mooncake_v2/master_router/master_router.h"

#include <algorithm>
#include <array>
#include <atomic>
#include <condition_variable>
#include <map>
#include <mutex>
#include <optional>
#include <random>
#include <set>

#define XXH_INLINE_ALL
#include <xxhash.h>

#include <glog/logging.h>
#include <ylt/coro_http/coro_http_client.hpp>
#include <ylt/coro_io/io_context_pool.hpp>
#include <ylt/struct_json/json_writer.h>

#include "master_router/etcd_watch.h"
#include "master_router/table.h"
#include "mooncake_v2/common/prometheus.h"

namespace mooncake::v2::master_router {

namespace {

constexpr const char* kDefaultClusterId = "mooncake_cluster";  // 1.x

}  // namespace

uint16_t VnodeOf(std::string_view route_key) {
    return static_cast<uint16_t>(XXH64(route_key.data(), route_key.size(), 0) >>
                                 52);
}

std::string RootClusterId(std::string_view given) {
    if (!given.empty()) return std::string(given);
    const char* env = std::getenv("MC_STORE_CLUSTER_ID");
    return env && *env ? env : kDefaultClusterId;
}

const char* ToString(RouteError e) {
    switch (e) {
        case RouteError::kNotReady:
            return "not ready";
        case RouteError::kNotFound:
            return "not found";
    }
    return "?";
}

namespace {

// What lookups read: replaced whole on every change.
struct Snapshot {
    bool ready = false;
    int64_t table_version = 0;
    std::vector<Route> routes;  // by cluster id
    std::vector<std::string> addresses;  // routes[i]'s, as registered
    std::array<uint16_t, kVnodes> owner{};
    // In a transition: each vnode's previous owner, into routes, or
    // kNoPrevious (Table's).
    std::array<uint16_t, kVnodes> previous{};
    bool transition = false;
    int only = -1;  // the route every vnode is on, if one is and none moves
    // The home cluster while the table does not have it: Get finds it,
    // no vnode is on it.
    std::optional<Route> home;
    std::string home_address;
};

class Router final : public MasterRouter {
   public:
    Router(std::string root, std::string root_cluster_id,
           LeaderChanged on_leader_change, Options options)
        : root_(std::move(root)),
          root_id_(std::move(root_cluster_id)),
          on_leader_change_(std::move(on_leader_change)),
          options_(std::move(options)),
          pool_(1) {
        snapshot_.store(std::make_shared<const Snapshot>());
    }

    ~Router() override {
        // Watches first (each waits for itself), then the thread.
        std::map<std::string, Cluster> clusters;
        std::unique_ptr<EtcdWatch> table_watch;
        std::vector<std::unique_ptr<EtcdWatch>> retired;
        {
            std::lock_guard lock(mutex_);
            stopping_ = true;
            clusters.swap(clusters_);
            for (auto& [id, c] : pending_) clusters.emplace(id, std::move(c));
            pending_.clear();
            table_watch = std::move(table_watch_);
            retired.swap(retired_);
        }
        if (table_watch) table_watch->Stop();
        for (auto& [id, c] : clusters) {
            if (c.watch) c.watch->Stop();
        }
        for (auto& w : retired) {
            if (w) w->Stop();
        }
        // The copy check: woken from its wait or its request, then gone.
        // Closed again until over (a request closed before its connection
        // was made goes on, as in EtcdWatch::Stop).
        if (executor_) {
            std::unique_lock lock(mutex_);
            while (copying_) {
                lock.unlock();
                executor_->schedule([this] {
                    if (copy_timer_) copy_timer_->cancel();
                    if (copy_live_) copy_live_->close();
                });
                lock.lock();
                copy_cv_.wait_for(lock, std::chrono::milliseconds(50),
                                  [&] { return !copying_; });
            }
        }
        pool_.stop();
        if (thread_.joinable()) thread_.join();
    }

    bool Start(std::chrono::milliseconds wait) {
        root_id_ = RootClusterId(root_id_);
        if (root_id_.size() > kMaxName) {
            LOG(ERROR) << "master-router: cluster id '" << root_id_
                       << "' is over " << kMaxName << " bytes";
            return false;
        }
        if (!GoodAddress(root_)) {
            LOG(ERROR) << "master-router: root '" << root_
                       << "' is not etcd://... or host:port";
            return false;
        }
        thread_ = std::thread([this] { pool_.run(); });
        executor_ = pool_.get_executor();
        const auto endpoints = EtcdEndpoints(root_);
        if (!endpoints) {
            // That one master, its leader for good.
            std::lock_guard lock(mutex_);
            Cluster& c = clusters_[root_id_];
            c.address = root_;
            c.known = c.tried = true;
            c.leader = root_;
            table_known_ = true;
            Publish();
            Route r = snapshot_.load()->routes.front();
            executor_->schedule([this, r] {
                if (on_leader_change_) on_leader_change_(r);
            });
        } else {
            {
                std::lock_guard lock(mutex_);
                // The root's master view at once: no table is one master,
                // the root.
                StartCluster(clusters_, root_id_, root_);
                table_watch_ = std::make_unique<EtcdWatch>(
                    executor_, *endpoints, VnodeTableKey(root_id_),
                    [this](const EtcdWatch::Value& v) { OnTable(v); }, nullptr,
                    EtcdWatch::Options{});
                table_watch_->Start();
            }
        }
        FollowHome();
        std::unique_lock lock(mutex_);
        ready_cv_.wait_for(lock, wait, [&] { return Ready(); });
        if (!Ready()) {
            LOG(WARNING) << "master-router: not ready after " << wait.count()
                         << " ms (" << root_ << ", " << root_id_
                         << "); goes on in the background";
        }
        return true;
    }

    tl::expected<Route, RouteError> Lookup(
        std::string_view route_key) const override {
        auto s = snapshot_.load();
        if (!s->ready) return tl::make_unexpected(RouteError::kNotReady);
        const uint16_t vnode = VnodeOf(route_key);
        Route r = s->routes[s->owner[vnode]];
        r.vnode = vnode;
        return r;
    }

    tl::expected<std::vector<Route>, RouteError> LookupAll(
        std::string_view route_key) const override {
        auto s = snapshot_.load();
        if (!s->ready) return tl::make_unexpected(RouteError::kNotReady);
        const uint16_t vnode = VnodeOf(route_key);
        std::vector<Route> out(1, s->routes[s->owner[vnode]]);
        out[0].vnode = vnode;
        if (s->previous[vnode] != master_router::kNoPrevious) {
            out.push_back(s->routes[s->previous[vnode]]);
            out[1].vnode = vnode;
        }
        return out;
    }

    tl::expected<Route, RouteError> Get(
        std::string_view cluster_id) const override {
        auto s = snapshot_.load();
        if (!s->ready) return tl::make_unexpected(RouteError::kNotReady);
        auto it =
            std::lower_bound(s->routes.begin(), s->routes.end(), cluster_id,
                             [](const Route& r, std::string_view id) {
                                 return r.cluster_id < id;
                             });
        if (it == s->routes.end() || it->cluster_id != cluster_id) {
            if (s->home && s->home->cluster_id == cluster_id) return *s->home;
            return tl::make_unexpected(RouteError::kNotFound);
        }
        return *it;
    }

    const std::string& root_cluster_id() const override { return root_id_; }

    std::vector<Route> List() const override {
        auto s = snapshot_.load();
        if (!s->ready) return {};
        std::vector<Route> out = s->routes;
        if (s->home) {
            auto at = std::lower_bound(out.begin(), out.end(), *s->home,
                                       [](const Route& a, const Route& b) {
                                           return a.cluster_id < b.cluster_id;
                                       });
            out.insert(at, *s->home);
        }
        return out;
    }

    std::optional<Route> OnlyCluster() const override {
        auto s = snapshot_.load();
        if (!s->ready || s->only < 0) return std::nullopt;
        return s->routes[s->only];
    }

    tl::expected<Sorted, RouteError> Sort(
        const std::vector<std::string>& keys) const override {
        auto s = snapshot_.load();
        if (!s->ready) return tl::make_unexpected(RouteError::kNotReady);
        Sorted out;
        out.of.resize(keys.size());
        std::vector<int32_t> slot(s->routes.size(), -1);
        std::vector<uint16_t> vnodes(keys.size());
        for (size_t i = 0; i < keys.size(); ++i) {
            vnodes[i] = VnodeOf(keys[i]);
            const uint16_t c = s->owner[vnodes[i]];
            if (slot[c] < 0) {
                slot[c] = static_cast<int32_t>(out.clusters.size());
                out.clusters.push_back(s->routes[c]);
            }
            out.of[i] = static_cast<uint32_t>(slot[c]);
        }
        if (!s->transition) return out;
        out.previous.assign(keys.size(), kNoPrevious);
        for (size_t i = 0; i < keys.size(); ++i) {
            const uint16_t p = s->previous[vnodes[i]];
            if (p == master_router::kNoPrevious) continue;
            if (slot[p] < 0) {
                slot[p] = static_cast<int32_t>(out.clusters.size());
                out.clusters.push_back(s->routes[p]);
            }
            out.previous[i] = static_cast<uint32_t>(slot[p]);
        }
        return out;
    }

    View Describe() const override {
        auto s = snapshot_.load();
        View v{.ready = s->ready,
               .root_cluster_id = root_id_,
               .home_cluster_id = options_.home_cluster_id,
               .table_version = s->table_version};
        const size_t n = s->routes.size();
        for (size_t i = 0; i < n; ++i) {
            v.clusters.push_back({.cluster_id = s->routes[i].cluster_id,
                                  .address = s->addresses[i],
                                  .leader = s->routes[i].leader,
                                  .leader_version = s->routes[i].leader_version});
        }
        if (n > 0) {
            for (uint32_t vnode = 0; vnode < kVnodes; ++vnode) {
                View::Cluster& on = v.clusters[s->owner[vnode]];
                ++on.vnodes;
                const uint16_t p = s->previous[vnode];
                if (p == master_router::kNoPrevious) continue;
                ++on.moving_in;
                ++v.clusters[p].moving_out;
                ++v.moving_vnodes;
            }
        }
        if (s->home) {
            View::Cluster home{.cluster_id = s->home->cluster_id,
                               .address = s->home_address,
                               .leader = s->home->leader,
                               .leader_version = s->home->leader_version,
                               .in_table = false};
            auto at = std::lower_bound(
                v.clusters.begin(), v.clusters.end(), home.cluster_id,
                [](const View::Cluster& c, const std::string& id) {
                    return c.cluster_id < id;
                });
            v.clusters.insert(at, std::move(home));
        }
        return v;
    }

    Stats GetStats() const override {
        auto s = snapshot_.load();
        std::lock_guard lock(mutex_);
        Stats st{.table_version = s->table_version,
                 .tables_refused = tables_refused_,
                 .leader_changes = leader_changes_,
                 .copies_checked = copies_checked_,
                 .copies_put = copies_put_,
                 .copy_failures = copy_failures_,
                 .ready = s->ready};
        st.watch_restarts = watch_restarts_;
        if (table_watch_) st.watch_restarts += table_watch_->restarts();
        for (const auto& [id, c] : clusters_) {
            if (c.watch) st.watch_restarts += c.watch->restarts();
        }
        return st;
    }

    void RenderMetrics(prom::Writer& w) const override {
        const Stats st = GetStats();
        w.Gauge("mooncake_master_router_ready",
                "1 once the vnode table (or that there is none) is read",
                st.ready ? 1 : 0);
        w.Gauge("mooncake_master_router_table_version",
                "The vnode table's version; 0: none", st.table_version);
        w.Counter("mooncake_master_router_tables_refused_total",
                  "Vnode tables not taken: older, or not a table",
                  st.tables_refused);
        w.Counter("mooncake_master_router_leader_changes_total",
                  "Leaders of a cluster told, the first included",
                  st.leader_changes);
        w.Counter("mooncake_master_router_watch_restarts_total",
                  "etcd watch streams begun again (renewed or failed)",
                  st.watch_restarts);
        w.Counter("mooncake_master_router_table_copies_checked_total",
                  "Checks of the home cluster's copy of the vnode table",
                  st.copies_checked);
        w.Counter("mooncake_master_router_table_copies_put_total",
                  "Of them, the copy was older and the table put there",
                  st.copies_put);
        w.Counter("mooncake_master_router_table_copy_failures_total",
                  "Of them, the home cluster's etcd did not answer",
                  st.copy_failures);
        // Not "cluster_id": the real client puts that on every sample (its
        // root's, as 1.x), and a name twice fails the whole scrape.
        w.Header("mooncake_master_router_leader", "gauge",
                 "Each cluster: 1 with a leader, 0 failing over");
        for (const Route& r : List()) {
            w.Sample("mooncake_master_router_leader", r.leader.empty() ? 0 : 1,
                     prom::Writer::Label("master_cluster_id", r.cluster_id) +
                         "," + prom::Writer::Label("leader", r.leader));
        }
    }

   private:
    struct Cluster {
        std::string address;
        std::unique_ptr<EtcdWatch> watch;
        bool tried = false;  // its first read done, told or not
        bool known = false;  // its master view read
        std::string leader;
        int64_t leader_version = 0;
        // Its watch's: a cluster followed at two addresses at once (the
        // table's, while the one before is still in clusters_) is told
        // apart by it, not by id.
        uint64_t serial = 0;
    };

    bool Ready() const { return table_known_ && pending_.empty() && Rooted(); }
    // Without a table: the root's master view read (or tried).
    bool Rooted() const {
        if (table_) return true;
        auto it = clusters_.find(root_id_);
        return it != clusters_.end() && it->second.tried;
    }

    // The home cluster, followed apart from the table's (RouterOptions).
    bool IsHome(const std::string& id) const {
        return !options_.home_address.empty() &&
               id == options_.home_cluster_id && id != root_id_;
    }
    void FollowHome() {
        if (!IsHome(options_.home_cluster_id)) return;
        std::lock_guard lock(mutex_);
        const std::string& id = options_.home_cluster_id;
        if (clusters_.count(id) || pending_.count(id)) return;
        StartCluster(clusters_, id, CanonicalAddress(options_.home_address));
        if (!EtcdEndpoints(options_.home_address)) {
            // host:port: that one master, told once, as the root's.
            Route r{.cluster_id = id, .leader = options_.home_address};
            executor_->schedule([this, r] {
                if (on_leader_change_) on_leader_change_(r);
            });
        }
        Publish();
    }

    // Starts following `id`'s leader into `into`. Under mutex_.
    void StartCluster(std::map<std::string, Cluster>& into,
                      const std::string& id, const std::string& address) {
        Cluster& c = into[id];
        c.address = address;
        c.serial = ++serials_;
        const auto endpoints = EtcdEndpoints(address);
        if (!endpoints) {
            c.tried = c.known = true;
            c.leader = address;
            return;
        }
        c.watch = std::make_unique<EtcdWatch>(
            executor_, *endpoints, MasterViewKey(id),
            [this, id, serial = c.serial](const EtcdWatch::Value& v) {
                OnLeader(id, serial, v);
            },
            [this, id, serial = c.serial] { OnTried(id, serial); },
            EtcdWatch::Options{});
        c.watch->Start();
    }

    // The cluster `serial`'s watch follows: committed, or pending.
    Cluster* Find(const std::string& id, uint64_t serial) {
        for (auto* in : {&clusters_, &pending_}) {
            auto it = in->find(id);
            if (it != in->end() && it->second.serial == serial) {
                return &it->second;
            }
        }
        return nullptr;
    }
    bool Committed(const std::string& id, const Cluster* c) const {
        auto it = clusters_.find(id);
        return it != clusters_.end() && &it->second == c;
    }
    static bool SameAddress(const std::string& a, const std::string& b) {
        return CanonicalAddress(a) == CanonicalAddress(b);
    }

    // Cancelled now (no callback after), stopped at the end: a watch
    // cannot be waited for on its own thread, which this is.
    void Retire(std::unique_ptr<EtcdWatch> w) {
        if (!w) return;
        w->Cancel();
        retired_.push_back(std::move(w));
    }

    void Tell(const std::vector<Route>& told) {
        if (!on_leader_change_) return;
        for (const Route& r : told) on_leader_change_(r);
    }

    // On the router thread, from here on; callbacks after the lock.
    void OnLeader(const std::string& id, uint64_t serial,
                  const EtcdWatch::Value& v) {
        std::vector<Route> told;
        {
            std::lock_guard lock(mutex_);
            if (stopping_) return;
            Cluster* c = Find(id, serial);
            if (!c) return;
            c->known = c->tried = true;
            c->leader = v.exists ? v.value : "";
            c->leader_version = v.exists ? v.create_revision : 0;
            ++leader_changes_;
            if (Committed(id, c)) {
                told.push_back(
                    Route{.cluster_id = id,
                          .leader = c->leader,
                          .leader_version = c->leader_version,
                          .table_version = table_ ? table_->version : 0});
            }
            MaybeCommit(&told);
            Publish();
            ready_cv_.notify_all();
        }
        LOG(INFO) << "master-router: cluster " << id << " leader "
                  << (v.exists ? v.value : "(none)") << ", version "
                  << v.create_revision;
        Tell(told);
    }

    void OnTried(const std::string& id, uint64_t serial) {
        std::vector<Route> told;
        {
            std::lock_guard lock(mutex_);
            if (stopping_) return;
            if (Cluster* c = Find(id, serial)) c->tried = true;
            MaybeCommit(&told);
            Publish();
            ready_cv_.notify_all();
        }
        Tell(told);
    }

    void OnTable(const EtcdWatch::Value& v) {
        std::vector<Route> told;
        {
            std::lock_guard lock(mutex_);
            if (stopping_) return;
            ApplyTable(v, &told);
            Publish();
            ready_cv_.notify_all();
        }
        Tell(told);
    }

    // Under mutex_.
    void ApplyTable(const EtcdWatch::Value& v, std::vector<Route>* told) {
        if (!v.exists) {
            if (table_) {
                LOG(WARNING) << "master-router: the vnode table of " << root_id_
                             << " is gone; keeping version " << table_->version;
            }
            table_known_ = true;
            return;
        }
        auto parsed = ParseTable(v.value);
        const int64_t have = pending_table_ ? pending_table_->version
                             : table_       ? table_->version
                                            : 0;
        if (!parsed || parsed->version <= have) {
            ++tables_refused_;
            LOG(WARNING) << "master-router: vnode table of " << root_id_
                         << " refused: "
                         << (parsed ? "version " +
                                          std::to_string(parsed->version) +
                                          " is not past " + std::to_string(have)
                                    : parsed.error());
            // Never one before: the root alone, as without a table.
            table_known_ = true;
            return;
        }
        // Pending clusters the new table does not have, or elsewhere: gone.
        for (auto it = pending_.begin(); it != pending_.end();) {
            auto m = parsed->masters.find(it->first);
            if (m != parsed->masters.end() &&
                SameAddress(m->second, it->second.address)) {
                ++it;
                continue;
            }
            Retire(std::move(it->second.watch));
            it = pending_.erase(it);
        }
        for (const auto& [id, address] : parsed->masters) {
            auto it = clusters_.find(id);
            if (it != clusters_.end() && SameAddress(it->second.address, address))
                continue;
            if (pending_.count(id)) continue;
            StartCluster(pending_, id, address);
        }
        pending_table_ = std::move(*parsed);
        MaybeCommit(told);
    }

    // The pending table taken once each new cluster's leader was tried:
    // lookups never find a cluster not told yet (master-router.md 4.4).
    void MaybeCommit(std::vector<Route>* told) {
        if (!pending_table_) return;
        for (const auto& [id, c] : pending_) {
            if (!c.tried) return;
        }
        for (auto& [id, c] : pending_) {
            if (auto it = clusters_.find(id); it != clusters_.end()) {
                Retire(std::move(it->second.watch));  // moved elsewhere
                clusters_.erase(it);
            }
            if (c.known) {
                told->push_back(
                    Route{.cluster_id = id,
                          .leader = c.leader,
                          .leader_version = c.leader_version,
                          .table_version = pending_table_->version});
            }
            clusters_.emplace(id, std::move(c));
        }
        pending_.clear();
        for (auto it = clusters_.begin(); it != clusters_.end();) {
            if (pending_table_->masters.count(it->first) || IsHome(it->first)) {
                ++it;
                continue;
            }
            LOG(INFO) << "master-router: cluster " << it->first
                      << " is out of the vnode table";
            Retire(std::move(it->second.watch));
            it = clusters_.erase(it);
        }
        LOG(INFO) << "master-router: vnode table of " << root_id_
                  << ", version " << pending_table_->version << ", "
                  << pending_table_->masters.size() << " cluster(s)";
        if (IsHome(options_.home_cluster_id) &&
            !pending_table_->masters.count(options_.home_cluster_id)) {
            LOG(WARNING) << "master-router: this host's cluster "
                         << options_.home_cluster_id
                         << " is not in the table: no key is placed on it";
        }
        table_ = std::move(pending_table_);
        pending_table_.reset();
        table_known_ = true;
        WantCopy();
    }

    // The home cluster's copy of the table: checked (and put if older)
    // once per new table, one check at a time. Under mutex_.
    void WantCopy() {
        const std::string& home = options_.home_cluster_id;
        if (!table_ || home.empty() || home == root_id_) return;
        copy_wanted_ = true;
        if (copying_) return;  // it checks again when done
        copying_ = true;
        CopyLoop().via(executor_).start([](auto&&) {});
    }

    async_simple::coro::Lazy<void> CopyLoop() {
        thread_local std::mt19937_64 random{std::random_device{}()};
        const auto jitter = std::chrono::milliseconds(
            options_.copy_jitter.count() > 0
                ? std::uniform_int_distribution<int64_t>(
                      0, options_.copy_jitter.count())(random)
                : 0);
        coro_io::period_timer timer(executor_);
        copy_timer_ = &timer;
        timer.expires_after(jitter);
        co_await timer.async_await();
        copy_timer_ = nullptr;
        while (true) {
            std::string json, address;
            int64_t version = 0;
            {
                std::lock_guard lock(mutex_);
                if (stopping_ || !copy_wanted_) {
                    copying_ = false;
                    copy_cv_.notify_all();
                    co_return;
                }
                copy_wanted_ = false;
                if (auto it = table_->masters.find(options_.home_cluster_id);
                    it != table_->masters.end()) {
                    address = it->second;
                }
                json = table_->json;
                version = table_->version;
            }
            if (!address.empty()) co_await Copy(json, version, address);
        }
    }

    // One check of the home cluster's copy: read it, and if it is older
    // (or absent, or not a table), put this one unless it moved since
    // (compare-and-swap on its mod revision), again after a move.
    async_simple::coro::Lazy<void> Copy(const std::string& json,
                                        int64_t version,
                                        const std::string& address) {
        const auto endpoints = EtcdEndpoints(address);
        if (!endpoints) co_return;  // host:port: no etcd to keep it on
        const std::string& home = options_.home_cluster_id;
        const std::string key = VnodeTableKey(home);
        {
            std::lock_guard lock(mutex_);
            ++copies_checked_;
        }
        const auto put = co_await PutTableIfNewer(
            executor_, *endpoints, key, json, version,
            [this] { return stopping(); }, &copy_live_);
        if (put == TablePut::kPut) {
            LOG(INFO) << "master-router: vnode table version " << version
                      << " put on cluster " << home << "'s etcd";
            std::lock_guard lock(mutex_);
            ++copies_put_;
            co_return;
        }
        if (put != TablePut::kFailed) co_return;
        if (stopping()) co_return;
        LOG(WARNING) << "master-router: could not check cluster " << home
                     << "'s copy of the vnode table; next table, again";
        std::lock_guard lock(mutex_);
        ++copy_failures_;
    }

    bool stopping() {
        std::lock_guard lock(mutex_);
        return stopping_;
    }

    // A new snapshot from the state. Under mutex_.
    void Publish() {
        auto s = std::make_shared<Snapshot>();
        s->ready = Ready();
        s->table_version = table_ ? table_->version : 0;
        const auto add = [&](const std::string& id, const Cluster& c) {
            s->routes.push_back(Route{.cluster_id = id,
                                      .leader = c.leader,
                                      .leader_version = c.leader_version,
                                      .table_version = s->table_version});
            s->addresses.push_back(c.address);
        };
        if (table_) {
            for (const auto& [id, address] : table_->masters) {
                auto it = clusters_.find(id);
                if (it == clusters_.end()) {
                    Route r;
                    r.cluster_id = id;
                    r.table_version = s->table_version;
                    s->routes.push_back(std::move(r));
                    s->addresses.push_back(address);
                } else {
                    add(id, it->second);
                }
            }
            s->owner = table_->owner;
            s->previous = table_->previous;
            s->transition = table_->transition;
        } else {
            auto it = clusters_.find(root_id_);
            if (it != clusters_.end()) add(root_id_, it->second);
            if (s->routes.empty()) s->ready = false;
            s->owner.fill(0);
            s->previous.fill(master_router::kNoPrevious);
        }
        if (!s->routes.empty() && !s->transition &&
            std::all_of(s->owner.begin(), s->owner.end(),
                        [&](uint16_t o) { return o == s->owner[0]; })) {
            s->only = s->owner[0];
        }
        if (const std::string& home = options_.home_cluster_id; IsHome(home)) {
            auto it = clusters_.find(home);
            const bool routed = std::any_of(
                s->routes.begin(), s->routes.end(),
                [&](const Route& r) { return r.cluster_id == home; });
            if (it != clusters_.end() && !routed) {
                s->home = Route{.cluster_id = home,
                                .leader = it->second.leader,
                                .leader_version = it->second.leader_version,
                                .table_version = s->table_version};
                s->home_address = it->second.address;
            }
        }
        snapshot_.store(std::move(s));
    }

    std::string root_;
    std::string root_id_;
    LeaderChanged on_leader_change_;
    const Options options_;
    coro_io::io_context_pool pool_;
    std::thread thread_;
    coro_io::ExecutorWrapper<>* executor_ = nullptr;

    mutable std::mutex mutex_;
    std::condition_variable ready_cv_;
    bool stopping_ = false;
    bool table_known_ = false;
    std::optional<Table> table_, pending_table_;
    std::map<std::string, Cluster> clusters_, pending_;
    std::unique_ptr<EtcdWatch> table_watch_;
    std::vector<std::unique_ptr<EtcdWatch>> retired_;
    uint64_t tables_refused_ = 0, leader_changes_ = 0, watch_restarts_ = 0;
    uint64_t serials_ = 0;
    // The copy check (WantCopy): under mutex_; the timer and the request
    // on the executor.
    bool copying_ = false, copy_wanted_ = false;
    std::condition_variable copy_cv_;
    uint64_t copies_checked_ = 0, copies_put_ = 0, copy_failures_ = 0;
    coro_io::period_timer* copy_timer_ = nullptr;
    cinatra::coro_http_client* copy_live_ = nullptr;

    std::atomic<std::shared_ptr<const Snapshot>> snapshot_;
};

}  // namespace

std::unique_ptr<MasterRouter> MasterRouter::Create(
    std::string root, std::string root_cluster_id,
    std::chrono::milliseconds wait, LeaderChanged on_leader_change,
    Options options) {
    auto r = std::make_unique<Router>(
        std::move(root), std::move(root_cluster_id),
        std::move(on_leader_change), std::move(options));
    if (!r->Start(wait)) return nullptr;
    return r;
}

namespace {

using View = MasterRouter::View;

struct KeyRoute {
    std::string cluster_id;
    std::string leader;
    int64_t leader_version = 0;
};

struct KeyJson {
    std::string key;
    uint16_t vnode = 0;
    int64_t table_version = 0;
    KeyRoute cluster;
    std::optional<KeyRoute> previous;  // null: the vnode is not moving
};

struct NotReady {
    std::string error = "not ready";
};

KeyRoute Of(const Route& r) {
    return {.cluster_id = r.cluster_id,
            .leader = r.leader,
            .leader_version = r.leader_version};
}

}  // namespace

YLT_REFL(View::Cluster, cluster_id, address, leader, leader_version, vnodes,
         moving_in, moving_out, in_table);
YLT_REFL(View, ready, root_cluster_id, home_cluster_id, table_version,
         moving_vnodes, clusters);
YLT_REFL(KeyRoute, cluster_id, leader, leader_version);
YLT_REFL(KeyJson, key, vnode, table_version, cluster, previous);
YLT_REFL(NotReady, error);

Page RouterPage(const MasterRouter& router) {
    Page page;
    struct_json::to_json(router.Describe(), page.json);
    return page;
}

Page RouterPage(const MasterRouter& router, std::string_view route_key) {
    Page page;
    auto routes = router.LookupAll(route_key);
    if (!routes) {
        page.ok = false;
        struct_json::to_json(NotReady{}, page.json);
        return page;
    }
    KeyJson out{.key = std::string(route_key),
                .vnode = routes->front().vnode,
                .table_version = routes->front().table_version,
                .cluster = Of(routes->front())};
    if (routes->size() > 1) out.previous = Of((*routes)[1]);
    struct_json::to_json(out, page.json);
    return page;
}

}  // namespace mooncake::v2::master_router
