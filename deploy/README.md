# Example Production Deployment Configurations

This directory contains reference JSON configurations for deploying Myria-KV
(`mooncake_master` and `mooncake_client`). Adjust memory segment size, SSD
capacity, and replication settings to match your cluster topology.

| File | Target Cluster | Key Overrides vs Binary Defaults |
| :--- | :--- | :--- |
| `example-single-replica.json` | Small/medium RDMA + NVMe cluster (max SSD capacity) | `cross_host_replica_mode="off"`, `simple_ha_replication_port=50061`, `skip_offload_key_suffixes="_swa,_swa_k,_swa_v"` |
| `example-ha-mem1-ssd2.json` | Small HA cluster (2–3+ storage nodes, tolerant to single-host loss) | `cross_host_replica_mode="mem1_ssd2"`, `metadata_expected_keys=100000000`, `simple_ha_replication_port=50061`, `skip_offload_key_suffixes="_swa,_swa_k,_swa_v"` |
| `example-large-scale-ha.json` | Large-scale PD-disaggregated cluster (hundreds of millions to 1B+ keys) | `metadata_expected_keys=1000000000`, `cross_host_replica_mode="mem1_ssd2"` (or `"mem1_ssd_ec6"` for 7+ nodes), `simple_ha_replication_port=50061`, `skip_offload_key_suffixes="_swa,_swa_k,_swa_v"` |

## Notes on Tuned Production Flags

The binaries ship with conservative, general-purpose defaults so single-node and
small clusters run out of the box without surprises:

- **`metadata_expected_keys`** (binary default `0`): set to `1000000000` on
  high-memory master hosts managing hundreds of millions of keys to pre-size the
  1024-shard hash tables (~10 GiB per tenant on leader and standby) and avoid
  rehash latency spikes.
- **`cross_host_replica_mode`** (binary default `"off"`): set to `"mem1_ssd2"`
  for 2–3 node fault tolerance (1x steady-state DRAM, 2x SSD), or
  `"mem1_ssd_ec6"` on 7+ node clusters for bucket-level erasure coding (85.7%
  effective SSD capacity, 1.17x write amplification).
- **`skip_offload_key_suffixes`** (binary default `""`): set to
  `"_swa,_swa_k,_swa_v"` when serving hybrid-attention models with SGLang so
  short-lived sliding-window attention (SWA) pages remain in DRAM instead of
  consuming SSD endurance and retention.
- **`simple_ha_replication_port`** (binary default `0` -> `rpc_port + 1`):
  when running `mooncake_master` (`--rpc_port=50051`) co-located with
  `mooncake_client` (`--port=50052`), set `--simple_ha_replication_port=50061`
  explicitly to avoid port `50052` collision.

## Docker Compose Quickstart (etcd + Simple HA + Store v2 Client + Grafana)

To launch a complete local stack with a Simple HA Master pair, Store v2 Client (TCP + local SSD), Prometheus, and Grafana (preloaded with both `mooncake.json` and `myria-kv-v2.json` dashboards):

```bash
# Option A: Use the prebuilt multi-arch GHCR image
MYRIA_KV_IMAGE=ghcr.io/myria-ai/myria-kv:1.0.0 docker compose -f deploy/docker-compose.yml up -d

# Option B: Build a local Myria-KV runtime image from source
docker build -f docker/mooncake.Dockerfile --target runtime -t myria-kv:local .
docker compose -f deploy/docker-compose.yml up -d

# Inspect Grafana at http://localhost:3000 (admin / admin) and Prometheus at http://localhost:9090
```
