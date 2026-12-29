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

/* master-router's C ABI (master-router.md 4.2): where the masters of one
 * mooncake deployment are, for other languages (Rust: dlopen
 * libmooncake_master_router.so). The C++ interface is
 * mooncake_v2/master_router/master_router.h; this is it.
 *
 * Lookups read what this process holds: no call, any thread. Strings are
 * '\0' terminated; the caller owns every buffer, nothing is to be freed. */
#ifndef MOONCAKE_MASTER_ROUTER_H
#define MOONCAKE_MASTER_ROUTER_H

#include <stddef.h>
#include <stdint.h>

#ifdef __cplusplus
extern "C" {
#endif

#if defined(__GNUC__)
#define MASTER_ROUTER_API __attribute__((visibility("default")))
#else
#define MASTER_ROUTER_API
#endif

typedef struct master_router master_router_t;

/* The vnode of a key placed on a chosen cluster (master_router_get, _list):
 * none of the 4096, never moved. */
#define MASTER_ROUTER_PINNED 0xFFFF

#define MASTER_ROUTER_OK 0
/* The vnode table (or that there is none) not read yet. */
#define MASTER_ROUTER_NOT_READY (-1)
/* No such cluster in the table. */
#define MASTER_ROUTER_NOT_FOUND (-2)
/* The cluster has no leader now (failing over): `cluster_id` and the
 * versions are filled, `leader` is "". Retry, as a call to it would fail. */
#define MASTER_ROUTER_NO_LEADER (-3)
#define MASTER_ROUTER_INVALID (-4)

/* A cluster (one master: a Simple HA pair) and its leader. */
typedef struct {
    char cluster_id[64];
    char leader[64];        /* host:port; "": no leader now */
    int64_t leader_version; /* one more each leader; per cluster */
    int64_t table_version;  /* of the table looked up in; 0: none */
    uint16_t vnode;         /* lookup: the route_key's, sent with the key to
                               its master; get, list: MASTER_ROUTER_PINNED */
} master_router_route_t;

/* A cluster's leader changed (or became known: each cluster's once, first).
 * On master-router's own thread, in order per cluster; quick, and never
 * destroying the router. */
typedef void (*master_router_cb)(void *user, const master_router_route_t *now);

/* `root`: the root cluster as --master_server_address is written:
 * "etcd://ep1,ep2" or "host:port". `root_cluster_id`: NULL or "" for
 * $MC_STORE_CLUSTER_ID, else "mooncake_cluster", as 1.x. Waits up to
 * `wait_ms` for the vnode table and the leaders; not ready then, the
 * lookups fail with MASTER_ROUTER_NOT_READY until it is. NULL only for a
 * bad `root`. `cb` may be NULL. */
MASTER_ROUTER_API master_router_t *master_router_create(
    const char *root, const char *root_cluster_id, int wait_ms,
    master_router_cb cb, void *user);
/* After it returns `cb` is not called again. Not from `cb`. */
MASTER_ROUTER_API void master_router_destroy(master_router_t *r);

/* The cluster of `route_key` (the block's key, by default: the vnode of
 * xxh64(route_key) >> 52), its leader, and the vnode. */
MASTER_ROUTER_API int master_router_lookup(master_router_t *r,
                                           const void *route_key, size_t len,
                                           master_router_route_t *out);
/* Every cluster `route_key` is to be asked at, in order (master-router.md
 * 3.2): out[0] is the cluster its vnode is on, where it is written; while
 * its vnode is moving (a scaling's transition), out[1] is where it was, to
 * be asked when out[0] does not have it. Returns how many (1 or 2; the
 * first `max` written to `out`), or an error as master_router_lookup. A
 * caller that asks only out[0] misses what is still at out[1], nothing
 * worse. */
MASTER_ROUTER_API int master_router_lookup_all(master_router_t *r,
                                               const void *route_key,
                                               size_t len,
                                               master_router_route_t *out,
                                               size_t max);
/* A cluster by id: registering with it, a chosen cluster. */
MASTER_ROUTER_API int master_router_get(master_router_t *r,
                                        const char *cluster_id,
                                        master_router_route_t *out);
/* Every cluster, by id: the number of them (or an error); the first `max`
 * written to `out`. */
MASTER_ROUTER_API int master_router_list(master_router_t *r,
                                         master_router_route_t *out,
                                         size_t max);

#ifdef __cplusplus
}
#endif

#endif /* MOONCAKE_MASTER_ROUTER_H */
