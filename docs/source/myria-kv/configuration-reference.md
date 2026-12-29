# Configuration, CLI & Metrics Reference

This page summarizes the key CLI flags, deployment presets, and Prometheus metrics introduced by Myria-KV.

## `mooncake_master` Key Flags

| Flag | Default | Description |
| :--- | :--- | :--- |
| `--rpc_address` / `--rpc_port` | `0.0.0.0` / `50051` | Client metadata RPC bind address and port. |
| `--metrics_port` | `9003` | HTTP port exposing Prometheus `/metrics` and admin endpoints. |
| `--metadata_expected_keys` | `0` | Pre-size `ObjectMap` hash buckets for expected cluster key count (set e.g. `100000000`–`1000000000` on large clusters to eliminate early rehash pauses). |
| `--memory_numa_nodes` | `all` | Interleave Master memory across NUMA nodes at startup to prevent kernel `numa_balancing` page-migration stalls. |
| `--enable_ha` | `false` | Enable Simple HA active-standby mode (uses `--ha_backend_type=etcd` and `--etcd_endpoints`). |
| `--simple_ha_replication_port` | `0` (`rpc_port + 1`) | Peer WAL/checkpoint replication port. Set explicitly (e.g. `50061`) if co-located with `mooncake_client` (`50052`). |
| `--simple_ha_wal_slots` | `31457280` | Max entries retained in the chunked `WalRing` (4 MiB chunks allocated lazily). |
| `--simple_ha_wal_max_bytes` | `0` (unbounded) | Optional byte cap on leader `WalRing` memory. |
| `--simple_ha_checkpoint_pull_rate_mb` | `5120` | Credit-paced checkpoint bandwidth limit (MiB/s) between leader and standby. |
| `--enable_offload` / `--offload_on_evict` | `false` / `false` | Enable local SSD offloading at `PutEnd` (`offload_on_evict=false`) or upon DRAM eviction (`offload_on_evict=true`). |
| `--cross_host_replica_mode` | `off` | Cross-host redundancy: `off`, `mem2_ssd2`, `mem1_ssd2`, or `mem1_ssd_ecN` (e.g. `mem1_ssd_ec6`). |
| `--ec_min_stripe_width` | `2` | Minimum data buckets required to form an EC stripe under `mem1_ssd_ecN`. |
| `--ec_fault_domain` | `host` | EC failure isolation domain: `host` (IP) or `process` (`IP:port`, for single-host tests). |
| `--ec_rebuild_read_bytes_per_host` | `209715200` (200 MiB/s) | Per-host read bandwidth cap for EC background bucket rebuilds. |
| `--skip_offload_key_suffixes` | `""` | Comma-separated key suffixes kept in DRAM only (e.g. `_swa,_swa_k,_swa_v` for hybrid sliding-window attention models). |
| `--client_ttl` / `--client_delist_s` | `10` / `86400` | Seconds before an unresponsive client's memory is unmounted (`client_ttl`) and before its SSD metadata is delisted (`client_delist_s`, enabling zero-rescan restarts). |
| `--client_heartbeat_lost_ms` | `3000` | Sub-healthy threshold shielding a silently stalled client from new allocations. |
| `--allocation_strategy` | `random` | Placement strategy: `random`, `local_first`, or `ssd_free_ratio_first`. |
| `--batch_exist_max_inline_keys` | `512` | Threshold above which `BatchExistKey` offloads to dedicated background worker threads. |
| `--dynamic_replication_mode` | `off` | Dynamic hot-key DRAM fan-out: `off`, `observe`, or `enforce`. |

Ready-to-use JSON configuration templates are provided under `deploy/`:
- `deploy/example-single-replica.json` — single-node or small dev/test deployment
- `deploy/example-ha-mem1-ssd2.json` — Simple HA pair + `mem1_ssd2` cross-host SSD redundancy
- `deploy/example-large-scale-ha.json` — billion-key Master tuning (`metadata_expected_keys`, SWA offload skip, Simple HA)

## `mooncake_client` (`mooncake_client_v2`) Key Flags

| Flag | Default | Description |
| :--- | :--- | :--- |
| `--master_server_address` | *(required)* | Master `host:port` or `etcd://ep1,ep2` (Simple HA / multi-cluster). |
| `--cluster_id` | `mooncake_cluster` | Local cluster namespace in etcd (also reads `$MC_STORE_CLUSTER_ID`). |
| `--root_master_address` / `--root_cluster_id` | `""` | Root cluster etcd and ID when participating in a multi-cluster `master-router` federation. |
| `--host` | *(required)* | Routable host address advertised to peers (`IP` or `IP:tag`). |
| `--port` | `50052` | RPC port served to local Dummy Clients (SGLang / vLLM) and peer SSD reads. |
| `--protocol` / `--device_names` | `rdma` / `""` | Transport protocol (`rdma` or `tcp`) and comma-separated RDMA devices. |
| `--global_segment_size` | `"4 GB"` | In-process Memory Engine DRAM size (ignored when `--memory_engine_socket` is set). |
| `--memory_engine_socket` | `""` | Unix socket path for connecting to a sidecar `mooncake_memory_engine_v2` process. |
| `--local_engine_path` | `""` | Directory for NVMe SSD Local Engine `.bkt` files and persisted instance ID (empty disables SSD tier). |
| `--local_engine_capacity_gb` | `1` | Local SSD tier capacity in GiB. |
| `--local_engine_eviction_order` | `lru` | Local bucket eviction policy: `lru` (cross-tier idle-aware) or `fifo`. |
| `--local_engine_weights` | `"16,4,1"` | 3-priority WFQ disk I/O shares for foreground reads (`p0`), offload writes (`p1`), and promotion/EC (`p2`). |
| `--local_engine_inflight_cost_mb` | `32` | Shared cost budget (MiB) for concurrent disk I/O in flight. |
| `--read_coalesce` | `on` | Concurrent SSD batch read coalescing: `on`, `observe`, or `off`. |
| `--coalesce_copy_worker_threads` | `8` | Dedicated worker pool for 256 KiB strip fan-out copies during read coalescing. |
| `--remote_push` | `true` | Use zero-copy pipelined remote SSD push (Push v4 with clock-skew protection); `false` forces pull mode. |
| `--enable_http_server` / `--http_port` | `false` / `9300` | Expose client Prometheus `/metrics` and `/health` endpoints. |

## Companion CLIs

### `mooncake_memory_engine_v2` (Sidecar DRAM Server)

```bash
mooncake_memory_engine_v2 \
  --size_gb=64 \
  --numa_nodes="" \          # empty = split across all usable NUMA nodes; -1 = unbound
  --protocol=rdma \
  --device_names=mlx5_0 \
  --host=192.0.2.21 \
  --socket=/var/run/myria-kv-me.sock \
  --grace_ms=2000 \
  --metrics_port=9301
```

### `mooncake_vnode_table` (Multi-Cluster Vnode Planner)

```bash
mooncake_vnode_table --root=etcd://ep1,ep2 --root_cluster_id=root_cid [ID[@WEIGHT] ...] [--publish]
mooncake_vnode_table --root=etcd://ep1,ep2 --root_cluster_id=root_cid --add=ID[@W],... --remove=ID,... [--publish]
mooncake_vnode_table --root=etcd://ep1,ep2 --root_cluster_id=root_cid --finish [--publish]
mooncake_vnode_table --check < table.json
```

## Key Prometheus Metrics

| Component | Metric Names | Purpose |
| :--- | :--- | :--- |
| **Simple HA** | `simple_ha_role`, `simple_ha_ready`, `simple_ha_degraded`, `simple_ha_wal_caught_up`, `simple_ha_replication_lag_entries`, `simple_ha_wal_bytes`, `simple_ha_checkpoint_shards_merged`, `simple_ha_checkpoint_last_duration_ms`, `simple_ha_promotions_total` | Leader/standby state, replication lag, checkpoint speed, and failover count. |
| **Master Memory (jemalloc)** | `master_jemalloc_allocated_bytes`, `master_jemalloc_active_bytes`, `master_jemalloc_resident_bytes`, `master_jemalloc_metadata_bytes`, `master_jemalloc_retained_bytes` | Real-time allocator footprint and fragmentation visibility. |
| **Master EC** | `master_ec_stripes`, `master_ec_protected_bytes`, `master_ec_unprotected_bytes`, `master_ec_parity_bytes`, `master_ec_alive_domains`, `master_ec_degraded_clients`, `master_ec_degraded_bytes`, `master_ec_encode_tasks_total`, `master_ec_rebuild_tasks_total`, `master_ec_rebuilt_bytes_total` | EC stripe health, degraded capacity, and rebuild throughput. |
| **Client Read Coalescing & Remote SSD** | `mooncake_client_get_keys_total`, `mooncake_client_get_coalesced_keys_total`, `mooncake_client_get_coalesced_bytes_total`, `mooncake_client_get_coalesce_fallbacks_total`, `mooncake_remote_ssd_read_batches_total`, `mooncake_remote_ssd_read_bytes_total`, `mooncake_client_id_reused` | Cache hit breakdown by tier, coalescing savings, push/pull remote SSD reads, and restart ID reuse. |
| **Local Engine (io_uring / WFQ)** | `mooncake_local_engine_used_bytes`, `mooncake_local_engine_capacity_bytes`, `mooncake_local_engine_objects`, `mooncake_local_engine_disk_queued_ops`, `mooncake_local_engine_disk_started_ops_total`, `mooncake_local_engine_disk_in_flight_ops`, `mooncake_local_engine_evictions_total`, `mooncake_local_engine_write_errors_total`, `mooncake_local_engine_read_errors_total` | SSD utilization, 3-priority WFQ queue depth, eviction activity, and I/O errors. |
| **Memory Engine Sidecar** | `mooncake_memory_engine_state`, `mooncake_memory_engine_segment_info` | Sidecar lifecycle state and mounted segment registration. |
