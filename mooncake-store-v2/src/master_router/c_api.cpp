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

// mooncake_master_router.h over MasterRouter.
#include "mooncake_v2/master_router/mooncake_master_router.h"

#include <cstring>

#include "mooncake_v2/master_router/master_router.h"

namespace mr = mooncake::v2::master_router;

struct master_router {
    std::unique_ptr<mr::MasterRouter> router;
};

namespace {

void Copy(char (&to)[64], const std::string& from) {
    const size_t n = std::min(from.size(), sizeof(to) - 1);
    std::memcpy(to, from.data(), n);
    to[n] = '\0';
}

void Fill(master_router_route_t* out, const mr::Route& r) {
    Copy(out->cluster_id, r.cluster_id);
    Copy(out->leader, r.leader);
    out->leader_version = r.leader_version;
    out->table_version = r.table_version;
    out->vnode = r.vnode;
}

int Result(const tl::expected<mr::Route, mr::RouteError>& r,
           master_router_route_t* out) {
    if (!r) {
        return r.error() == mr::RouteError::kNotReady ? MASTER_ROUTER_NOT_READY
                                                      : MASTER_ROUTER_NOT_FOUND;
    }
    Fill(out, *r);
    return r->leader.empty() ? MASTER_ROUTER_NO_LEADER : MASTER_ROUTER_OK;
}

}  // namespace

extern "C" {

master_router_t* master_router_create(const char* root,
                                      const char* root_cluster_id, int wait_ms,
                                      master_router_cb cb, void* user) {
    if (!root) return nullptr;
    mr::MasterRouter::LeaderChanged changed;
    if (cb) {
        changed = [cb, user](const mr::Route& r) {
            master_router_route_t now{};
            Fill(&now, r);
            cb(user, &now);
        };
    }
    auto router = mr::MasterRouter::Create(
        root, root_cluster_id ? root_cluster_id : "",
        std::chrono::milliseconds(wait_ms > 0 ? wait_ms : 0),
        std::move(changed));
    if (!router) return nullptr;
    return new master_router{std::move(router)};
}

void master_router_destroy(master_router_t* r) { delete r; }

int master_router_lookup(master_router_t* r, const void* route_key, size_t len,
                         master_router_route_t* out) {
    if (!r || !out || (!route_key && len > 0)) return MASTER_ROUTER_INVALID;
    return Result(r->router->Lookup(std::string_view(
                      static_cast<const char*>(route_key), len)),
                  out);
}

int master_router_lookup_all(master_router_t* r, const void* route_key,
                             size_t len, master_router_route_t* out,
                             size_t max) {
    if (!r || (!out && max > 0) || (!route_key && len > 0)) {
        return MASTER_ROUTER_INVALID;
    }
    auto all = r->router->LookupAll(
        std::string_view(static_cast<const char*>(route_key), len));
    if (!all) {
        return all.error() == mr::RouteError::kNotReady
                   ? MASTER_ROUTER_NOT_READY
                   : MASTER_ROUTER_NOT_FOUND;
    }
    for (size_t i = 0; i < all->size() && i < max; ++i)
        Fill(&out[i], (*all)[i]);
    return static_cast<int>(all->size());
}

int master_router_get(master_router_t* r, const char* cluster_id,
                      master_router_route_t* out) {
    if (!r || !out || !cluster_id) return MASTER_ROUTER_INVALID;
    return Result(r->router->Get(cluster_id), out);
}

int master_router_list(master_router_t* r, master_router_route_t* out,
                       size_t max) {
    if (!r || (!out && max > 0)) return MASTER_ROUTER_INVALID;
    const auto routes = r->router->List();
    if (routes.empty()) return MASTER_ROUTER_NOT_READY;
    for (size_t i = 0; i < routes.size() && i < max; ++i) {
        Fill(&out[i], routes[i]);
    }
    return static_cast<int>(routes.size());
}

}  // extern "C"
