# Two mooncake clusters, one master-router table

The multi-master test of master-router.md 7: on each of two hosts a cluster
of its own (`mm.sh`: an etcd, a Simple HA pair of 1.x masters, one 2.0 real
client with its memory engine and local engine in its process). Each
client registers its cluster's master on the root's etcd as it starts (the
member's with `client <root ip> <root cid>`); then the vnode table is
published on the root over the registered (`mooncake_vnode_table
--root=etcd://<root ip>:23790 --root_cluster_id=<root cid> --publish`).
Dummy clients (`mm_check.py`, through the Python module sglang loads) put
values whose bytes follow from their keys and read them back from either
host, checking every byte; master-router's C ABI says where each key
routes, compared with each master's `/get_all_keys`.

Scaling (master-router.md 3.2), on the root's host: a cluster started
after the table is out waits as a candidate (`mm.sh registered` lists
them); `mooncake_vnode_table --root=... --root_cluster_id=... --add=<id>`
(or `--remove=<id>`) with `--publish` moves vnodes, reads of moved keys
going on to the cluster they were on; `--finish --publish` ends it. The
run of 2026-11-19 is in master-router.md 3.2.

| Script | What |
| --- | --- |
| `mm.sh` | one host's cluster: `etcd`, `master 1|2`, `client [<root ip> <root cid>]`, `kill`, `leader`, `registered`, `stop`; ports apart from the pods' and the fault rig's |
| `mm_check.py` | `put`, `get` (every byte checked), `which` (the failing keys), `route` (each key's cluster, through `libmooncake_master_router.so`) |

The masters are the pods' build (Simple HA needs a build with etcd; copy
the pod's `mooncake_master` and its libraries to `$RIG/ha`). Results:
master-router.md 7.
