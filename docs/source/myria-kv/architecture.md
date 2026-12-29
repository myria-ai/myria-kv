# Architecture Overview

Myria-KV evolves Mooncake's distributed KV cache storage layer for large-scale prefill-decode (PD) disaggregated clusters, 100K+ long-context serving, multi-turn dialogue, and agentic workloads managing hundreds of millions to billions of KV cache keys across DRAM and NVMe SSD tiers.

## System Topology

Myria-KV keeps full wire and API compatibility with inference engines (SGLang HiCache, vLLM `MooncakeStoreConnector`, and direct `MooncakeDistributedStore` callers) while decoupling the client into three modular subsystems and scaling the master control plane horizontally:

![Myria-KV System Architecture](../image/myria-kv-architecture.svg)

## Seven Core Architectural Advances

| Area | Scale Bottleneck in Mooncake v0.3.13.post1 | Myria-KV Solution |
| :--- | :--- | :--- |
| **1. Simple HA** | Single-threaded checkpoint (~220K keys/s) and WAL replay (~100K ops/s) fall behind under burst writes; single-threaded UNMOUNT sweep blocks 330M-key clusters for 2+ min. | etcd election + zero-config `presence` discovery, 4 MiB chunked binary `WalRing`, parallel sharded WAL replay + double-buffered pipeline (**520K–660K ops/s**), parallel UNMOUNT sweep (**7.06M obj/s**), and 32×2 full-mesh dual-pool parallel checkpoint (**4.01M keys/s**, 31.15M keys in 7.76 s). |
| **2. Billion-Key Master Efficiency** | `ObjectMetadata` (352 B) and `Replica` (88 B + heap) consume 130–150+ GiB RSS at 100M+ keys; full-table eviction scans take 4.1–8.2 s with 324–873 ms query tail spikes. | Compact metadata (`ObjectMetadata` <= 80 B, `Replica` 24 B inline zero-heap, inline-1 union), default jemalloc + metrics, NUMA interleaved memory, staggered rehash, and O(evicted) global Lease-LRU min-heap eviction (**5x–10x faster**, max query tail down ~80x). |
| **3. Multi-Cluster Scale-Out** | Single-master memory, lock contention, and failover window eventually cap very large clusters. | 4096-vnode orthogonal hash ring (`xxh64` top 12 bits), Root Cluster federation with zero Master intrusion (`M=1` backward compatible), `mooncake_vnode_table` planner, zero-migration `previous`-fallback scale-out/in, and standalone C ABI `libmooncake_master_router.so`. |
| **4. Cross-Host Redundancy & EC** | Losing 1 node in single-replica mode drops cache hit rate sharply; 2x replication halves SSD capacity and doubles DWPD. | Graduated redundancy via `--cross_host_replica_mode`: `off`, `mem2_ssd2`, `mem1_ssd2` (1x steady-state DRAM + Backup Read), and bucket-level XOR erasure coding `mem1_ssd_ecN` (**85.7% SSD efficiency** at `k=6`, 1.17x DWPD, zero healthy-read overhead, <= +1 RPC degraded decode). |
| **5. Full-Async Coroutine Client** | Mooncake v0.3.13.post1 client mixes blocking `syncAwait`, blocking `pread`, per-request polling threads, and Go etcd runtime (**171–348 threads/process**). | Modular `mooncake-store-v2/` C++20 coroutine rewrite (**29–48 threads**, -80–85%), decoupled Real Client / Memory Engine / Local Engine, zero-copy `io_uring` (`SQPOLL` + fixed buffers), 4096-shard staggered index, 3-tier WFQ disk scheduler (16:4:1), cross-tier LRU, and clock-safe pipelined Push v4 remote reads. |
| **6. SSD Read Coalescing** | Concurrent TP/MLA ranks prefetch identical prefixes, amplifying SSD IOPS and cross-node traffic by `N`x. | Coroutine batch read coalescing (`--read_coalesce=on` by default) with 256 KiB strip fan-out and dedicated copy worker pool; reduces physical SSD reads by up to **1/7 at TP=8** and cuts high-SSD TTFT P99 by **43.4%**. |
| **7. End-to-End Fault Resilience** | Binary client TTL routes `1/N` writes to dead nodes for minutes and triggers full SSD rescans after restarts. | 4-state client lifecycle (Healthy -> Sub-healthy at 3 s with group-event protection -> TTL-expired retaining SSD metadata up to 24 h -> Delisted), zero-rescan restart via persisted instance ID, and dual-table peer circuit breakers (`memory_leases_` + `disk_leases_`). |

## Production Benchmark Highlights

### Master Metadata & Eviction (132M–251M Keys)

| Metric | Mooncake v0.3.13.post1 (Full-Table Scan) | Myria-KV Lease-LRU | Improvement |
| :--- | :--- | :--- | :--- |
| `ObjectMetadata` / `Replica` size | 352 B / 88 B + heap | **<= 80 B / 24 B (inline)** | **-75%+ struct memory** |
| Eviction round time (132M keys) | 4.1–4.3 s | **0.86–0.87 s** | **~5x faster** |
| Eviction round time (251M keys) | 8.2 s | **0.82–0.84 s** | **~10x faster (O(evicted))** |
| Query P99 / Max during eviction (251M) | ~50+ ms / 873 ms | **5.7–6.1 ms / 9.0–10.8 ms** | **~80x lower max tail** |
| Queries > 50 ms during eviction | 93–120 / round | **0** | **Tail spikes eliminated** |

### Client Data Path (Two-Node RDMA + NVMe Benchmark, 420 KiB x 64 Batch)

| Workload | Mooncake v0.3.13.post1 Client | Myria-KV Client (`mooncake_client_v2`) | Improvement |
| :--- | :--- | :--- | :--- |
| Remote DRAM Get (1 concurrency) | 2.5–4.5 GiB/s (p50 10.5 ms) | **8.0–9.9 GiB/s (p50 3.2 ms)** | **2.2x–3.2x throughput, -55–70% p50** |
| Local DRAM Get (multi-concurrency) | 16–17 GiB/s (NIC loopback) | **22–36 GiB/s (parallel memcpy)** | **Up to 2x+, zero NIC load** |
| Remote SSD Read (1 / 4 / 8 conc.) | 1.1–1.4 / 4.2–5.0 / 7.3–7.8 GiB/s | **2.7–4.4 / 8.2–10.8 / 10.2–11.8 GiB/s** | **1.3x–3x across all concurrencies** |
| Local SSD Read (4 concurrency) | 5.4–7.0 GiB/s | **11.3–14.6 GiB/s** | **~2x faster** |
| Client thread count | 171–348 threads | **29–48 threads** | **-80–85% threads** |
| Reader CPU cost per GiB (DRAM / SSD) | 0.5–2.5 s / 0.9–2.5 s | **0.23–0.6 s / 0.12–0.48 s** | **2x–10x lower CPU** |
