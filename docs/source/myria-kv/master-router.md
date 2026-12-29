# Multi-Cluster Master Router & Elastic Scaling Guide

When a deployment grows beyond a single Master's memory or throughput envelope (for example, 256+ storage nodes or billions of keys), Myria-KV scales horizontally across multiple independent Simple HA Master clusters via **Master Router** (`master-router`) and the `mooncake_vnode_table` CLI.

## Design Principles

1. **Orthogonal 4096-Vnode Hash Ring**:
   - Every key (or optional `route_key`) is hashed with `xxh64(seed=0)`.
   - The **top 12 bits** pick a virtual node `vnode` in `[0, 4095]`, which maps to a target Master cluster via `vnode_table`.
   - Inside each Master, the **low bits** (`xxh64(key) % S`) select the internal shard.
   - Because top and bottom bits are orthogonal, every Master receives uniformly distributed shard traffic regardless of how many vnodes it owns.
2. **Root Cluster Federation & Fault Isolation**:
   - Each Master cluster keeps its own Simple HA etcd and `master_view` election, limiting blast radius to a single cluster.
   - One cluster is designated as the **root** cluster, whose etcd stores the atomically updated, range-compressed JSON `vnode_table`, registered cluster list (`masters/`), and scale-out waiting room (`candidates/`).
   - **Zero Master intrusion**: Masters themselves are unaware of multi-cluster routing. Without a `vnode_table`, `master-router` operates seamlessly in single-cluster (`M = 1`) mode.
3. **Zero-Migration Scale-Out & Scale-In (`previous` Fallback)**:
   - When vnodes move during `--add` or `--remove`, each moved vnode keeps its former cluster as `previous`.
   - New writes go to the new owner; reads and existence checks query the new owner first and transparently fall back to `previous` on a miss.
   - Old clusters naturally age out unreferenced keys via normal eviction—no background data migration or distributed transactions are required. Once the cache warms up (typically one retention window), `--finish` atomically drops `previous`.
4. **Candidate Quarantine**:
   - Once a `vnode_table` exists, any newly joining (or previously removed and restarted) cluster registers under `candidates/` instead of immediately receiving traffic, preventing accidental re-entry until an operator runs `--add`.

## Step-by-Step Operations (`mooncake_vnode_table`)

Assume `cluster_a` is the root cluster (etcd at `etcd://192.0.2.10:2379`) and `cluster_b` is a second independent Simple HA cluster (etcd at `etcd://192.0.2.20:2379`).

### 1. Start Clients with Root Discovery

Start clients belonging to the root cluster (`cluster_a`):

```bash
mooncake_client \
  --master_server_address=etcd://192.0.2.10:2379 \
  --cluster_id=cluster_a \
  --host=192.0.2.101 --port=50052 --protocol=rdma --device_names=mlx5_0 \
  --global_segment_size="64 GB" --local_engine_path=/mnt/nvme0/myria-kv
```

### 2. Inspect Registrations & Publish Initial Vnode Table

```bash
# Inspect registered clusters and candidates on root etcd
mooncake_vnode_table --root=etcd://192.0.2.10:2379 --root_cluster_id=cluster_a

# Dry-run plan (prints JSON to stdout, summary to stderr) and validate
mooncake_vnode_table --root=etcd://192.0.2.10:2379 --root_cluster_id=cluster_a cluster_a \
  | mooncake_vnode_table --check

# Publish v1 table (100% of 4096 vnodes assigned to cluster_a)
mooncake_vnode_table --root=etcd://192.0.2.10:2379 --root_cluster_id=cluster_a cluster_a --publish
```

### 3. Scale Out by Adding `cluster_b`

Start `cluster_b`'s clients pointing `--root_master_address` and `--root_cluster_id` at `cluster_a`. They register `cluster_b` in `candidates/`:

```bash
mooncake_client \
  --master_server_address=etcd://192.0.2.20:2379 \
  --cluster_id=cluster_b \
  --root_master_address=etcd://192.0.2.10:2379 \
  --root_cluster_id=cluster_a \
  --host=192.0.2.201 --port=50052 --protocol=rdma --device_names=mlx5_0 \
  --global_segment_size="64 GB" --local_engine_path=/mnt/nvme0/myria-kv
```

Assign vnodes to `cluster_b` (optionally weighted with `ID@WEIGHT`, e.g., `cluster_b@1.5`). `mooncake_vnode_table` uses minimal-movement incremental planning (e.g., expanding from 2 to 3 clusters moves only 33% of vnodes) and verifies leader health before publishing:

```bash
# Preview the transition plan
mooncake_vnode_table --root=etcd://192.0.2.10:2379 --root_cluster_id=cluster_a --add=cluster_b

# Publish transition table (moved vnodes carry previous=cluster_a)
mooncake_vnode_table --root=etcd://192.0.2.10:2379 --root_cluster_id=cluster_a --add=cluster_b --publish
```

Every `mooncake_client` watching the root etcd picks up the transition table automatically with zero downtime.

### 4. Finish Transition or Scale In

After one cache-warming window, drop `previous` pointers atomically:

```bash
mooncake_vnode_table --root=etcd://192.0.2.10:2379 --root_cluster_id=cluster_a --finish --publish
```

To scale in (drain a cluster cleanly):

```bash
# Step 1: Move cluster_b's vnodes back to remaining clusters with previous=cluster_b
mooncake_vnode_table --root=etcd://192.0.2.10:2379 --root_cluster_id=cluster_a --remove=cluster_b --publish

# Step 2: After warm-up, end transition and remove cluster_b's registration
mooncake_vnode_table --root=etcd://192.0.2.10:2379 --root_cluster_id=cluster_a --finish --publish
```

Every `--publish` uses an etcd compare-and-swap transaction; if registrations or the table changed concurrently, nothing is overwritten and the command returns exit code `1` for safe retry.

## Embedding `libmooncake_master_router.so` (C ABI)

External services (such as inference routers performing KV cache affinity lookups in Rust, Go, or Python) can `dlopen` `libmooncake_master_router.so` without pulling in Transfer Engine or RDMA dependencies.

- Installed header: `<prefix>/include/mooncake_v2/master_router/mooncake_master_router.h`
- Shared library: `<prefix>/lib/libmooncake_master_router.so` (also bundled inside the `myria-kv` Python wheel at `mooncake/libmooncake_master_router.so`)
- Core C ABI operations: create/watch router against root etcd, `lookup(key)` / `lookup_all(key)` (returns current owner plus `previous` during transitions), `get(cluster_id)`, `list()`, and leader-change callbacks.
