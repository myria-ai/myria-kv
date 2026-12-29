# Simple HA Operations Guide

Simple HA is Myria-KV's lightweight, in-memory active-standby high-availability architecture for `mooncake_master`, designed to replicate hundreds of millions of KV cache metadata entries without adding disk-WAL latency to the write hot path.

## Architecture & Data Flow

```mermaid
flowchart LR
    C["Clients"] -->|"Metadata RPCs"| L["Leader Master"]
    L -->|"1. Apply in memory\n2. Append compact WalRing\n3. Immediate ACK"| C
    S["Hot Standby Master"] -->|"Long-Poll PullWal\n(Double-Buffered + Parallel Replay)"| L
    S -->|"32 Shard Workers x 2 Segment Workers\nFull-Mesh Parallel Checkpoint"| L
    L <-->|"etcd Lease Election (master_view)\n+ Presence Auto-Discovery"| E["etcd"]
    S <-->|"Pre-Promotion GetState Probe\n+ 2s Presence Quiet Window"| L
```

Key design mechanisms:
1. **Zero-Config Peer Discovery**: Both nodes start as candidates against the same etcd cluster and `--cluster_id`. Each node registers an ephemeral `presence` key carrying its replication endpoint (`--simple_ha_replication_port`, defaulting to `rpc_port + 1`), eliminating manual peer IP configuration. The standby does not listen on the client RPC port until promoted.
2. **Non-Blocking Long-Poll WAL Replication**: After applying a mutation in memory, the leader appends the post-image into a 4 MiB chunked binary `WalRing` (`< 130 B` per typical SET, bounded by `--simple_ha_wal_max_bytes` and `--simple_ha_wal_slots`) and immediately ACKs the client. The standby issues callback-based long-poll `PullWal` requests: steady-state lag is `1 RTT + 1 Apply`, while write bursts coalesce naturally (up to 131,072 entries per batch by default).
3. **Parallel WAL Replay & UNMOUNT Sweep**: A coordinator pre-scans each WAL batch in O(1) per record and fans out shard updates across standby worker threads overlapped with network pull via a double-buffered pipeline, backed by jemalloc (`STORE_USE_JEMALLOC=ON`) to avoid glibc arena contention. Throughput reaches **520K–660K entries/s**, and parallel UNMOUNT sweeps run at **7.06M objects/s**.
4. **Full-Mesh Dual-Pool Parallel Checkpoint**: When a fresh or lagging standby catches up, **32 `shard_worker`s** pull and decode metadata shards in parallel while **2 `segment_worker`s** own per-segment `allocateAt` placement and accounting, eliminating allocator lock contention and achieving **4.01M keys/s** (31.15M keys / 9.09 GB synced in 7.76 s). Credit-based bandwidth pacing (`--simple_ha_checkpoint_pull_rate_mb`) prevents checkpoint traffic from starving foreground RPCs.
5. **Split-Brain & Empty-Leader Protection**:
   - Every WAL term carries a unique UUID `incarnation`; sequence numbers are never compared across incarnations.
   - After startup or an etcd disconnect, a node enforces a 2 s presence quiet period before campaigning.
   - Before accepting traffic, a newly elected leader probes its peer via `GetState` and resigns if it is empty, mid-merge, or behind on the same incarnation.
   - A lease-derived serve deadline (`--simple_ha_serve_deadline_ms`) fences an isolated leader before the standby can take over.

## Deployment Example (Two-Node Simple HA Pair)

Start etcd, then launch Master A and Master B with identical cluster parameters and distinct RPC/replication ports:

```bash
# Master A (on host A, e.g. 192.0.2.10)
mooncake_master \
  --rpc_address=192.0.2.10 \
  --rpc_port=50051 \
  --simple_ha_replication_port=50061 \
  --metrics_port=9003 \
  --enable_ha=true \
  --ha_backend_type=etcd \
  --ha_backend_connstring=192.0.2.10:2379 \
  --etcd_endpoints=192.0.2.10:2379 \
  --cluster_id=myria-kv_prod \
  --enable_http_metadata_server=false \
  --enable_snapshot=false \
  --enable_snapshot_restore=false

# Master B (on host B, e.g. 192.0.2.11)
mooncake_master \
  --rpc_address=192.0.2.11 \
  --rpc_port=50051 \
  --simple_ha_replication_port=50061 \
  --metrics_port=9003 \
  --enable_ha=true \
  --ha_backend_type=etcd \
  --ha_backend_connstring=192.0.2.10:2379 \
  --etcd_endpoints=192.0.2.10:2379 \
  --cluster_id=myria-kv_prod \
  --enable_http_metadata_server=false \
  --enable_snapshot=false \
  --enable_snapshot_restore=false
```

Point Store v2 clients to etcd so they follow leadership changes automatically:

```bash
mooncake_client \
  --master_server_address=etcd://192.0.2.10:2379 \
  --cluster_id=myria-kv_prod \
  --host=192.0.2.21 \
  --port=50052 \
  --protocol=rdma \
  --device_names=mlx5_0 \
  --global_segment_size="64 GB" \
  --local_engine_path=/mnt/nvme0/myria-kv \
  --local_engine_capacity_gb=1000
```

> **Note**: When co-locating `mooncake_master` and `mooncake_client` on the same host, always set `--simple_ha_replication_port` to a port other than `50052` (e.g., `50061`) so it does not collide with `mooncake_client`'s default RPC port.

## Rolling Upgrade Procedure

1. Verify the standby is healthy and caught up (`simple_ha_wal_caught_up == 1`, `simple_ha_merge_complete == 1`, `simple_ha_replication_lag_entries` near 0).
2. Stop, upgrade, and restart the **standby** Master first.
3. Wait until `simple_ha_merge_complete == 1` and `simple_ha_wal_caught_up == 1` on the upgraded standby (typically a few seconds to tens of seconds depending on key count).
4. Gracefully stop the **leader** Master (`SIGTERM`). The standby promotes within ~5–6 s and clients reroute automatically via etcd `master_view`.
5. Upgrade and restart the former leader as the new standby.

## Key Observability Metrics & Alerts

Scrape `http://<master>:9003/metrics` and watch:

| Metric | Healthy Expectation | Alerting Guidance |
| :--- | :--- | :--- |
| `simple_ha_role` | Exactly one leader (`2`) and one standby (`0`) per cluster | Alert if no leader (`count(simple_ha_role == 2) == 0`) for > 15 s. |
| `simple_ha_ready` | `1` on leader | Alert if `0` on elected leader for > 15 s. |
| `simple_ha_wal_caught_up` | `1` on standby | Alert if `0` on standby for > 5 min (unable to keep up with write rate). |
| `simple_ha_replication_lag_entries` | Near `0` in steady state | Investigate if monotonically growing toward `--simple_ha_wal_slots`. |
| `simple_ha_degraded` | `0` | Alert immediately if `1` (standby down or failover degraded). |
| `simple_ha_wal_bytes` | Within `--simple_ha_wal_max_bytes` | Increase cap or tune eviction/ring slots if frequent checkpoint resets occur. |
| `simple_ha_checkpoint_last_duration_ms` | Seconds to tens of seconds | Tune `--simple_ha_checkpoint_pull_rate_mb` if checkpoint throttles too aggressively. |
| `simple_ha_promotions_total` | Stable (increments only on failover) | Alert on unexpected failover flapping. |
