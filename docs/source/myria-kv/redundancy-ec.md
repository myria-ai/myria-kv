# Cross-Host Replication & Erasure Coding Guide

In single-replica deployments, losing a single storage node can immediately degrade prefix cache hit rates and spike Time-To-First-Token (TTFT). Myria-KV provides a graduated set of cross-host redundancy modes controlled by `--cross_host_replica_mode` on `mooncake_master`, allowing clusters to choose the optimal trade-off between DRAM footprint, SSD capacity, write amplification (DWPD), and fault tolerance.

## Redundancy Modes at a Glance

| Mode | DRAM Efficiency | SSD Effective Capacity | SSD Write Amplification (DWPD) | Healthy Read Overhead | Single-Node Failure Tolerance | Extra Master Metadata / Key |
| :--- | :--- | :--- | :--- | :--- | :--- | :--- |
| **`off`** (default) | 100% (1x) | 100% (1x) | 1.0x | 1x / 1 RPC | No | 0 B |
| **`mem2_ssd2`** | 50% (0.5x) | 50% (0.5x) | 2.0x | 1x / 1 RPC | Yes (2–3 node clusters) | +1 Replica |
| **`mem1_ssd2`** | **~100% (1x)** | 50% (0.5x) | 2.0x | 1x / 1 RPC | Yes (2–3 node clusters) | +1 Replica |
| **`mem1_ssd_ecN`** (e.g. `mem1_ssd_ec6`) | **100% (1x)** | **85.7% (`k/(k+1)`)** | **1.17x (`(k+1)/k`)** | **1x / 1 RPC (zero overhead)** | **Yes (<= +1 RPC decode, no Master re-query)** | **0 B (packed inline)** |

## Cross-Host Dual Replication (`mem2_ssd2` & `mem1_ssd2`)

Recommended for small clusters (2–3 storage hosts) where simplicity matters more than SSD space overhead.

- **Weighted Cross-Host Placement**: For single-replica puts, the Master allocates a second memory replica on a distinct host weighted by free memory ratio. Both hosts independently offload the key to their local SSD.
- **1x Steady-State DRAM (`mem1_ssd2`)**: Once the second replica is safely offloaded to SSD, the Master enqueues its DRAM copy onto a lease-safe FIFO deferred-drop queue (waiting one full read lease TTL and zero active references), keeping steady-state DRAM utilization equal to single-replica mode (~0.6% transient overhead).
- **Resilient Reads & Writes**:
  - **Partial-Success Put**: A put commits as long as >= 1 of the 2 memory replicas succeeds (`replica_outcome` in `PutEnd`), preventing a single failed peer from stalling cluster writes.
  - **Heartbeat-Sorted Failover**: Replicas are ordered by owner heartbeat loss (`L > 3 s`) and client-side peer circuit breakers automatically skip unhealthy owners or fall back to the surviving host's SSD copy.
  - **SSD Backup Read (Hedged Read)**: In pull mode (`--remote_push=false`), if the primary SSD read fails or exceeds `MOONCAKE_OFFLOAD_BACKUP_READ_THRESHOLD_MS` (default 1000 ms), the client hedges to the backup host; in push mode (`--remote_push=true`), it hedges after fencing/failure.

Example Master flags:

```bash
mooncake_master \
  --enable_offload=true \
  --offload_on_evict=false \
  --cross_host_replica_mode=mem1_ssd2 \
  --mem1_ssd2_drop_queue_limit=1000000
```

## Bucket-Level Erasure Coding (`mem1_ssd_ecN`)

Recommended for medium and large clusters (>= 4 hosts; e.g., `mem1_ssd_ec6` uses `k=6, m=1` across 7+ hosts). Unlike object-striping EC that splits every value across `k` nodes and amplifies healthy reads, Myria-KV computes **XOR parity across sealed `.bkt` SSD buckets on distinct fault domains**.

```mermaid
flowchart LR
    subgraph Healthy["Healthy Read Path (Identical to Single-Replica, Zero Overhead)"]
        R1["Reader Client"] -->|"BatchGetReplicaListEc\n(Replica + Deduplicated Stripe Metadata)"| M["Master + EcBucketManager"]
        R1 -->|"Zero-Copy Direct Read"| X1["Owner X1: Data Bucket"]
    end

    subgraph Degraded["Degraded Decode Read (<= +1 RPC, No Master Re-Query)"]
        R2["Reader Client"] -->|"X1 Down / Known Unreachable"| O["Parallel ReadBucketRange\nParity P + Surviving k-1 Members"]
        O -->|"Push to 64 MiB Decode Staging"| XOR["In-Memory XOR Reconstruction"]
    end
```

### How It Works

1. **Zero-Overhead Healthy Path**: Values are written intact to one host's local SSD bucket. When a bucket seals, `mooncake_client` reports it via lightweight incremental `EcHeartbeat` RPCs to the Master's lock-isolated single-threaded `EcBucketManager`.
2. **Dynamic Stripe Formation**: `EcBucketManager` groups up to `N` recently sealed buckets from distinct fault domains (`--ec_fault_domain=host` by IP in production, or `process` by `IP:port` for single-host testing), selecting a `(k+1)`-th domain as parity host `P`. `P` fetches the `k` buckets, computes XOR parity, and persists a self-describing parity bucket (`header + member metadata copies + XOR body`). Effective stripe width adapts dynamically to `min(N, alive_domains - 1)` down to `--ec_min_stripe_width`.
3. **Single-Extra-RPC Degraded Decode**: `BatchGetReplicaListEc` piggybacks `(bucket_id, offset, stripe_idx)` and batch-deduplicated stripe member lists on the initial metadata lookup (0 B extra Master memory per key). If the primary owner fails—or is already known degraded—the reader immediately issues parallel `ReadBucketRange` RPCs (guarded by `seal_tag` against bucket ID reuse) to `P` and the `k-1` surviving members, reconstructing the missing value in memory via XOR.
4. **Stateless Topology Recovery & Prioritized Rebuild**: Because every parity bucket embeds its member metadata (~0.2% overhead), the Master persists no EC stripe database; after a Master failover, client full reports reconstruct the entire EC view in 2–20 s. After `client_ttl`, parity hosts rebuild degraded buckets locally (reading `k-1` surviving peers, rate-limited by `--ec_rebuild_read_bytes_per_host`), prioritized by decode-read hotness, recency, and eviction urgency, then atomically swap metadata via `ReplaceLocalDisk`.

### Configuration Example

```bash
# Production 7+ host cluster with k=6, m=1 EC
mooncake_master \
  --enable_offload=true \
  --offload_on_evict=false \
  --cross_host_replica_mode=mem1_ssd_ec6 \
  --ec_min_stripe_width=4 \
  --ec_fault_domain=host \
  --ec_rebuild_read_bytes_per_host=209715200 \
  --client_ttl=60 \
  --client_delist_s=86400
```

> **Important**: `mem1_ssd_ecN` and `mem1_ssd2` require `--enable_offload=true` and `--offload_on_evict=false` (offload at `PutEnd`) and are mutually exclusive with legacy `--enable_oplog=true`.

### Key EC Metrics

Monitor `http://<master>:9003/metrics`:
- `master_ec_stripes{state="live|encoding|adopting"}`: active stripe count by lifecycle state
- `master_ec_protected_bytes` / `master_ec_unprotected_bytes` / `master_ec_parity_bytes`: SSD protection coverage
- `master_ec_alive_domains`: active fault domains participating in EC
- `master_ec_degraded_clients` & `master_ec_degraded_bytes`: currently degraded capacity served via XOR decode
- `master_ec_encode_tasks_total`, `master_ec_rebuild_tasks_total`, `master_ec_rebuilt_bytes_total`: background encoding and rebuild progress
