# Inside Myria-KV: Re-Architecting a Distributed KV Cache Storage Engine for Large-Scale LLM Serving

**English** | [简体中文](architecture-deep-dive-zh.md)

---

Model weights define an LLM's capability ceiling, but reusing massive historical context at low cost and tight tail latency is an infrastructure problem.

As long contexts, multi-turn chat, RAG, and multi-step agents become the default workload, a distributed DRAM + NVMe SSD KV cache pool rapidly becomes a primary determinant of end-to-end Time-to-First-Token (TTFT) and serving stability. At hundred-terabyte and multi-hundred-million-to-billion-key scale, metadata bloat, eviction stalls, failover lag, client thread explosion, concurrent read amplification, and partial hardware slowdowns compound one another directly on the critical path.

**Myria-KV** was built around four core engineering goals:

1. **A high-density, horizontally scalable control plane**: shrink per-key metadata overhead, eliminate eviction tail spikes, and scale across multiple master clusters without data migration.
2. **An end-to-end zero-copy, full-async, fault-isolated data plane**: connect directly to inference-engine shared memory, eliminate thread contention and disk write interference, and protect foreground read latency through restarts, clock jumps, and degraded hardware.
3. **LLM-aware caching and read-amplification control**: support hybrid-attention tiering, cross-tier hotness coordination, and multi-rank read coalescing.
4. **Pragmatic redundancy economics with drop-in ecosystem compatibility**: tolerate host failures at low storage overhead while preserving `import mooncake` and existing SGLang / vLLM integrations with zero application code changes.

Derived from [kvcache-ai/Mooncake](https://github.com/kvcache-ai/Mooncake) (`v0.3.13.post1`) under the Apache-2.0 license, **Myria-KV v1.0.0 is now open source** at [github.com/myria-ai/myria-kv](https://github.com/myria-ai/myria-kv), shipping prebuilt wheels (`CUDA 12` / `CUDA 13` / `Non-CUDA` × `x86_64` & `aarch64`) and multi-arch GHCR container images.

The rest of this deep dive walks through five architectural pillars — **Overall Architecture → Control Plane → Data Plane → Caching & Read Control → Redundancy & Erasure Coding** — followed by ecosystem compatibility and quick-start links. Each section starts from the production failure mode at scale before unpacking the design trade-offs.

---

## 1. Overall Architecture: Clean Separation of Control and Data Planes

**Background & Motivation**: Early distributed KV cache clients bundled protocol routing, memory-segment ownership, local disk I/O, and cluster discovery inside a single process. That tight coupling made fault isolation difficult (restarting a client wiped its local DRAM cache) and caused control-plane scaling and data-plane optimization to constrain each other.

**Core Structure**: Myria-KV separates the stack into three cleanly decoupled layers so each layer can evolve independently while remaining drop-in transparent to upper-layer inference engines:

![Myria-KV System Architecture](../image/deep-dive/en/myria-kv-architecture.svg)

- **Control Plane**: manages compact metadata, cross-shard global eviction, lightweight in-memory high availability, four-state node lifecycle tracking, and bucket-level erasure-coding orchestration.
- **Multi-Master Horizontal Scaling (Client-Embedded, Zero Proxy Hop)**: federates multiple independent HA master clusters into one logical cache pool via a consistent virtual-node table, with zero intrusion into the Master itself. Routing is embedded directly inside clients (no extra proxy hop) and packaged as a standalone, zero-dependency C shared library for reuse by inference gateways.
- **Data Plane**: splits the client into a full-async **Real Client**, an optionally persistent **Memory Engine** sidecar that keeps DRAM alive across restarts, and a zero-copy `io_uring` **Local Engine**.

---

## 2. Control Plane: Compact Metadata, Lightweight HA, and Multi-Cluster Elasticity

### 2.1 Metadata Compression and Cross-Shard Lease-LRU Merge Eviction

**Background & Pain Points**:
Once a cluster crosses hundreds of terabytes, the Master tracks hundreds of millions to billions of keys, exposing two hard limits:
1. **Memory Wall & Synchronized Rehash Stalls**: large per-key metadata structs and heap-allocated replica entries exhaust host RAM and cause allocator lock contention across threads. Under uniform hashing, shards also cross their load threshold at the same moment and trigger synchronized rehash pauses.
2. **Full-Table Eviction Tail Spikes**: scanning and sorting all in-memory objects under shard locks grows linearly with key count, stalling online lookups behind long critical sections while repeatedly scanning objects that cannot yet be evicted.

**Core Design**:
On the storage side, the common single-replica case is inlined directly into the metadata object (cutting struct footprint by more than 75%), paired with jemalloc, NUMA interleaving, and **staggered per-shard rehashing** to smooth out allocation and rehash jitter.

On the eviction side, Myria-KV replaces full-table scans with **per-shard LRU lists merged via a head-only global min-heap over batched time windows**:

![Cross-Shard Lease-LRU Merge Eviction](../image/deep-dive/en/lease-lru-eviction.svg)

Four coupled trade-offs make this path low-latency at billion-key scale:
- **Batch by Time Window Rather Than Popping One Key at a Time**: the global min-heap tracks only the **single oldest head** of each non-empty shard list — never a billion-element heap. Each eviction round computes a cutoff of `heap_top + δ` (a few seconds), pops every shard whose head falls within that window, and evicts them in parallel across worker threads up to the cutoff before re-inserting their new heads. This eliminates global sorting while bounding cross-shard ordering skew to a tiny window.
- **Coarsened Read Touches Never Mutate the Global Heap**: repeated hot reads within the same coarse time bucket do not move list nodes at all. Even when a hot read touches a shard's oldest head, it **never notifies the eviction thread or reorders the min-heap**, cutting all lock coupling between hot reads and the global heap. The eviction worker simply performs a lazy re-check once it acquires that shard's lock.
- **Per-Lock Hold Budgets & Non-Evictable Side-Queues**: under bursty writes sharing identical timestamps, each shard lock acquisition evicts at most a fixed batch cap before yielding to online queries, breaking long locks into microsecond slices. Keys that are temporarily pinned, referenced, or mid-offload are moved in O(1) to a side queue so they never block the list head; once eligible, they rejoin automatically. Only keys holding DRAM replicas allocate list nodes — SSD-only keys carry zero LRU memory overhead.
- **Failover Cold-Start Protection**: after an HA failover, the promoted standby lacks historical read leases (lightweight in-memory replication intentionally skips per-read lease updates; see Section 2.2), but its lists still preserve write order and hot keys move to the tail on their first read. Combined with a low-watermark byte budget, the first post-failover round smoothly drains back to the low watermark without wiping the cluster cache.

### 2.2 Simple HA: Lightweight In-Memory Active-Standby with Zero Disk on the Write Path

**Background & Pain Points**:
The Master holds the cluster-wide index; losing it on a single-node crash or rolling upgrade drops cache hit rates to zero. Yet putting synchronous disk WALs or heavy persistence snapshots onto a high-QPS KV cache metadata write path penalizes write latency and balloons operational complexity.

**Why Is Pure In-Memory HA Enough Without Persisting the Master?**
1. **Cache Indexes Are Reconstructible Soft State**: actual KV tensors live in storage-node DRAM and local NVMe SSDs; the Master holds only the index view and does not warrant paying database-grade persistence latency on every cache write.
2. **Simultaneous Dual-Master Failure Is Extremely Rare**: a typical Myria-KV cluster serves **12–24 GPU hosts** with active and standby Masters on separate physical hosts. Rolling upgrades and single-host failures fail over seamlessly in seconds; simultaneous loss of both Masters is rare.
3. **Reentrant SSD Re-Registration Covers Extreme Dual Failures**: even if both Masters restart empty simultaneously, clients detect the remount signal and enter a **reentrant remount and local-SSD bucket scan** flow, batch-registering on-disk bucket metadata back to the Master (and parity hosts statelessly rebuild erasure-coding views). Because long-lived hot prefixes are asynchronously offloaded to SSD, the cluster quickly recovers the vast majority of active keys.

With an in-memory design chosen, replication still faces classic tensions: fixed short polling trades off failover loss windows against idle CPU spin, whereas leader-push propagates standby stalls back into the write path. Single-threaded full sync and node unmount sweeps also stall for minutes at hundreds of millions of keys.

**Core Design**:
Simple HA combines a **pure in-memory write path, callback-based long-polling incremental catch-up, and dual-pool parallel full sync**, backed by etcd for zero-config discovery and split-brain guards:

![Simple HA Zero-Disk Write Path and Callback Long-Polling Replication](../image/deep-dive/en/simple-ha-longpoll.svg)

- **Callback Long-Polling (Low Latency, Natural Batching, Zero Backpressure)**: standby-initiated pulls isolate the leader from standby stalls. When the standby catches up, the leader neither returns an empty reply immediately nor **blocks a network thread** — it simply parks a lightweight reply callback. The moment a new write commits, the write path performs a cheap lock-free check and wakes the callback immediately (one RTT steady-state lag). During write bursts, double-buffered pull overlapped with sharded parallel replay naturally sweeps backlog in large batches.
- **Dual-Pool Parallel Full Sync & Second-Level Unmount**: cold-start full synchronization splits into a **shard decode pool** and a **segment accounting pool** running in parallel with bandwidth rate limiting, sharply easing allocator lock contention. Node unmount cleanup similarly scans shards in parallel, shrinking minute-scale stalls to seconds.
- **Zero-Config Discovery & Split-Brain Guardrails**: peers discover each other automatically via ephemeral etcd presence keys (the standby refuses client RPCs until promoted). Independent term isolation, a startup quiet window, pre-promotion peer state probing (rejecting empty or stale promotion when a fresher peer is reachable), and a local lease deadline fence work together to guard effectively against split-brain and empty-leader takeover.

### 2.3 Multi-Master Horizontal Scaling: Decoupling Upper-Layer Scheduling via Shared KV Pools

**Background & Pain Points**:
In large-scale online inference, upper-layer request schedulers (such as the SGLang router) constantly fight a hard tension between **cache affinity** (pinning shared prefixes to the same machines to keep hit rates high) and **dynamic load balancing** (spreading traffic bursts to idle machines to prevent queueing collapse). Splitting KV cache into isolated small pools forces the scheduler into a lose-lose trade-off: lean toward load balancing and hit rates plunge; lean toward affinity and hot nodes saturate.

**The cleaner architectural answer is widening the shared KV pool at the storage layer**: when a wider set of inference nodes shares one logical cache, upper-layer schedulers can relax strict affinity constraints and focus cleanly on load balancing. That shifts scaling pressure onto the Master control plane, which eventually hits single-node CPU, memory, and blast-radius ceilings — while hard-coding sharding into the Master or migrating terabytes of historical data on every scale event would explode operational risk.

**Core Principle**:
The central insight is simple: **changing which Master owns a virtual node (vnode) does not invalidate any cached data — it only changes which Master holds the index**. Myria-KV's data plane is already cluster-wide (any node can read DRAM or SSD directly from any other node via RDMA / TCP). Therefore, scale-out and scale-in are the **exact same operation**: reassigning ownership across a fixed 4096-vnode ring and recording both the new and previous owners during transition:

![Multi-Master Horizontal Scaling: Dual Vnode Ownership and Foreground Routing](../image/deep-dive/en/master-router-scaling.svg)

![4096-Vnode Routing Table Evolution During Scale-Out and Scale-In](../image/deep-dive/en/vnode-table-evolution.svg)

- **Orthogonal Hashing & Blast-Radius Isolation**: a single hash uses its high bits to pick one of 4096 vnodes (cluster selection) and its low bits to pick the Master's internal shard, guaranteeing uniform internal shard balance regardless of cluster weights. Each sub-cluster runs its own independent HA pair and etcd; the Master stays completely unaware of multi-cluster federation. Root etcd stores only the rarely modified vnode table, and clients continue serving from their cached table even if root etcd is briefly unreachable.
- **Seamless Foreground Traffic During Transition**: migrating vnodes carry both a current (`new`) and `previous` owner, routing operations cleanly by semantics:
  1. **Writes**: go only to the new owner — warming up a newly added cluster immediately on scale-out, and halting writes to a draining cluster on scale-in.
  2. **Lookups & Reads**: query the new owner first; **only keys that miss on migrating vnodes fall back serially to the previous owner**. If present on both, the new owner wins; once located, the data plane fetches directly across clusters with zero background data movement.
  3. **Deletes**: fan out to both owners to keep deletion semantics consistent.
- **Natural Convergence & Architectural Trade-Off**: old entries on the previous cluster are neither copied nor actively swept. As fresh writes land on the new cluster, fallback lookups naturally decay toward zero and old entries age out via LRU; finalizing simply drops `previous` atomically (newly joined or retired clusters sit in a candidate isolation zone so accidental restarts never leak back into production routing). Trading a brief, shrinking fallback window during transition buys **zero data migration, zero distributed transactions, and zero Master code intrusion**. The entire routing layer is embedded directly in clients (no proxy hop) and exported as a zero-dependency C shared library for inference gateways.

---

## 3. Data Plane: End-to-End Zero-Copy, Full-Async Client, and Fault Isolation

### 3.1 Co-Design with Inference Frameworks: Shared-Memory End-to-End Zero-Copy I/O

**Background & Pain Points**:
Running the storage client out-of-process decouples inference from storage and lets co-located inference workers share one DRAM and local NVMe engine. However, copying tens of megabytes of KV cache per batch over IPC between an inference worker (such as SGLang) and the storage client would immediately bottleneck host CPU and memory bandwidth.

**Core Design**:
Myria-KV and SGLang establish an **end-to-end zero-copy read/write path via cross-process shared-memory mapping and direct NIC / NVMe addressing**:

![End-to-End Zero-Copy Read and Write Path with SGLang](../image/deep-dive/en/sglang-zero-copy-path.svg)

- **Strict Control/Data Separation**: at startup, SGLang passes its Host KV shared-memory handle once over a local Unix socket to the storage client, which maps it directly and registers it as an RDMA memory region. Every subsequent batch `Put` / `Get` passes **only keys, offsets, and lengths over IPC — zero KV payload bytes are copied across processes**.
- **Direct Read/Write Paths into SGLang Memory**:
  - **Remote DRAM Put / Get**: on writes, the NIC issues `RDMA WRITE` directly out of SGLang's shared memory into the remote peer's segment; on reads, `RDMA READ` lands directly into SGLang's target memory pages, making data immediately visible to the inference engine.
  - **Remote SSD Read (Push)**: the reader embeds SGLang's shared-memory target address in the Push request; the remote disk owner reads NVMe zero-copy into a fixed registered buffer and executes `RDMA WRITE` directly into SGLang's memory, eliminating staging copies on the reader.
  - **Local SSD Read**: when SGLang's target pages meet direct-I/O alignment, the local engine uses `io_uring` to DMA directly from NVMe into SGLang's shared memory (true zero-copy). For unaligned page layouts, it reads into a kernel pre-registered aligned staging buffer (avoiding repeated per-I/O page pinning) and copies slices via a dedicated reader pool, approaching pure zero-copy throughput.
  - **Local DRAM Bypass of NIC Loopback**: when a hit resides on the local host's DRAM segment, the client holds both shared-memory mappings and performs parallel worker `memcpy`, bypassing RDMA NIC loopback so local traffic never contends for PCIe or NIC bandwidth.

### 3.2 Three-Module Decoupling, Persistent Sidecar, and Unified Disk Scheduling

**Background & Pain Points**:
Legacy clients mixed blocking waits, synchronous disk reads, and an embedded Go runtime — spawning hundreds of threads per process with heavy CPU overhead. Foreground reads and asynchronous disk offloads competed without priority on the same NVMe drive, letting write bursts starve foreground reads. Worse, every client restart flushed local registered DRAM and forced minutes-long SSD rescans.

**Core Design**:
Myria-KV splits the client data plane into three modular components powered by full-async C++20 coroutines and zero-copy `io_uring`:

![Decoupled 3-Module Data Plane and Weighted Disk Scheduler](../image/deep-dive/en/datapath-three-modules.svg)

- **Lightweight Async Threads & Zero-Loss Restarts**: C++20 coroutines sharply shrink thread counts and CPU cost. Memory segments can be hosted in an independent persistent **Sidecar** process so client upgrades or restarts never unmount DRAM — achieving **zero DRAM cache loss**. Combined with a persisted instance ID, a single client restarting reconnects to existing SSD metadata retained by the Master, skipping lengthy full-disk rescans.
- **Single-I/O-Thread Unified Disk Scheduler & Write Decoupling**: the local disk engine runs a single I/O thread owning metadata and disk scheduling, placing foreground reads, async offload writes, and background tasks under a single in-flight budget weighted **16 : 4 : 1** so write bursts never starve foreground reads. Offload writes vulnerable to filesystem journal stalls are dispatched to kernel worker threads, leaving the main I/O thread dedicated to pushing foreground reads directly to NVMe queues without waiting.
- **O(1) Whole-Bucket Eviction & Adaptive Lazy Cleanup**: data is packed into large buckets so eviction only deducts bucket accounting and unlinks the bucket file — independent of how many keys sit inside. Stale index entries are lazily purged between requests at a stride exceeding the eviction rate, preventing index accumulation and sudden rehash pauses.

### 3.3 Remote SSD Reads: Why Push Wins — and How Push Protects Memory Safety

**Background & Pain Points**:
Cross-node DRAM reads need only a single `RDMA READ` because the data already sits in registered remote memory. Cross-node NVMe SSD reads, however, require the disk owner to read from NVMe into staging memory before network transfer — splitting the design space into **Pull** vs. **Push**:

![Remote SSD Read Timeline: Pull vs. Pipelined Push](../image/deep-dive/en/remote-ssd-pull-vs-push.svg)

The trade-offs between the two paths are sharp:

| Dimension | Pull Mode | Pipelined Push Mode |
| :--- | :--- | :--- |
| **Network Round Trips** | Request disk read → receive address → RDMA READ → send release RPC | **Single combined RPC**, zero release round trip |
| **Disk / Network Overlap** | Must finish reading the full batch into staging before pulling | **Sub-batch pipelining** (read next sub-batch while pushing current one) |
| **Staging Buffer Hold Time** | Held until reader releases or TTL expires; easily exhausted under concurrency | **Immediate reuse** from fixed pre-registered zero-copy buffers |
| **Memory Safety Risk** | **Inherently safe from stray writes** (owner never writes reader memory) | **Late-write hazard**: mismatched timeout clocks can overwrite reused reader memory |

Myria-KV defaults to **Push** for lower latency, lower buffer pressure, and full disk-network pipelining. Yet Push grants the remote owner permission to write directly into the reader's memory: the reader times out from **request dispatch** and returns the buffer to the inference framework, while the disk owner times out from **handler entry**. If the owner process stalls and later resumes, a stale `RDMA WRITE` could **silently corrupt freshly reused memory on the reader** with no error reported — and wall-clock drift or NTP jumps invalidate naive absolute timestamps.

**Core Design (Clock-Safe Push + Buffer Quarantine)**:

![Clock-Safe Push: Cross-Host Clock-Skew State Machine](../image/deep-dive/en/push-clock-state.svg)

- **Lightweight NTP-Style Clock-Skew Tracking**: readers periodically sample active disk owners in the background to estimate relative clock skew (absolute wall-clock sync is never required — even a fixed offset works seamlessly). Safe deadlines are translated into the owner's local clock with safety margin, and the owner double-checks before and after reading NVMe, refusing to write once expired. Upon detecting skew drift or any local clock jump on either side, the reader seamlessly falls back to **Pull** until consecutive samples stabilize again.
- **Quarantine for Unsettled Buffers**: buffers abandoned early by the reader (such as hedged or EC-decode reads) without explicit owner completion are never returned immediately to the pool; they stay quarantined until the owner confirms writes have ceased, blocking silent cross-request corruption at the source.

### 3.4 Four-State Client Lifecycle and Dual-Channel Circuit Breakers

**Background & Pain Points**:
Binary node health ("alive / expired") creates an impossible tuning dilemma: set the TTL too short and minor network blips trigger node churn; set it too long and a hung or disk-dead node keeps absorbing new writes and stalling traffic until expiration.

**Core Design**:
The control plane introduces a **four-state client lifecycle**, paired with independent per-peer memory and disk circuit breakers on clients, isolating single-host hardware jitter within seconds:

![Four-State Client Lifecycle State Machine](../image/deep-dive/en/client-lifecycle-state.svg)

---

## 4. LLM-Aware Caching & Read-Amplification Control

### 4.1 Hybrid-Attention Tiering: Why SWA Stays in L3 DRAM Only

**Background & Pain Points**:
Modern LLMs increasingly pair a small number of global/MLA attention layers with many local Sliding Window Attention (SWA) layers. Feeding both blindly into an L3 KV cache causes severe structural imbalance:
- **Size Inversion**: global prefix KV is heavily compressed or shared across layers, whereas unshared SWA layers can make **per-token SWA KV 10×+ larger than global KV**.
- **Flood of Short-Lived Dead Pages**: as inference advances, each turn backs up its trailing SWA window pages to L3, yet L3 has no rolling-window delete semantics — **every forward slide turns previous tail pages into short-lived dead objects**. Offloading them indiscriminately to SSD burns the majority of NVMe write bandwidth and endurance (DWPD) while evicting long-lived global prefixes prematurely.

**Why Keep SWA in L3 DRAM Only — Neither Offloading to SSD Nor Skipping Cache Entirely?**
This reflects a **hot-exact / cold-replay** tiered co-design between the inference engine and storage media:
1. **Prerequisite — SGLang Bounded SWA Replay (Makes Skipping SSD Valid)**: in traditional hybrid caches, missing the trailing SWA window invalidates the entire prefix even if global KV sits safely on SSD. We adapted **SGLang to support bounded local SWA replay**: SWA misses no longer truncate global prefix hits. When a cold prefix returns from SSD, the engine locally replays only the short trailing sliding window — negligible compute compared to recomputing a long context from scratch.
2. **Why Still Cache SWA in L3 DRAM**: local replay is not strictly free — under high concurrency it still consumes prefill compute, and truncating multi-layer sliding windows mid-sequence introduces slight boundary approximation in deeper layers. For **short-horizon multi-turn sessions and cross-node scheduling hops**, keeping SWA in L3 DRAM delivers **exact, zero-replay microsecond RDMA fetches**. Because DRAM has high bandwidth and zero wearout, short-lived tail pages naturally turn over via Lease-LRU without punishing NVMe SSD endurance.
3. **Configurable Suffix Gate**: Myria-KV enforces this at the Master control plane via a configurable key-suffix gate covering standard SWA pool naming — enabled seamlessly for replay-capable SGLang clusters and easily disabled for legacy hybrid models that still require exact on-disk SWA windows.

**Core Mechanism & Impact**:

![Hybrid-Attention Tiering: Exact Hot Hits in DRAM, Cold SSD + Replay](../image/deep-dive/en/swa-dram-only.svg)

- **Drastic Cut in Wasted SSD Writes & Wear**: on representative hybrid-attention models, blocking SWA offload cuts **80%–90%+ of wasted NVMe write volume**, sharply lowering DWPD and disk write queuing.
- **Multiplied Global-Prefix Retention**: removing dead-page churn extends effective SSD retention for global prefixes by several multiples under the same disk capacity.
- **Automatic Elimination of Cross-Host Shadow Copies**: under the steady-state single-DRAM + dual-SSD redundancy mode, SWA keys automatically skip allocating the cross-host second DRAM replica — since that copy existed solely to feed remote SSD offload, skipping it eliminates wasted cross-node traffic.
- **Second-Order Metadata Closure**: replacing bulky SWA pages with compact global KV objects increases steady-state key density per terabyte of SSD — closing the architectural loop with Section 2.1's metadata compression and Section 2.3's multi-cluster scaling.

### 4.2 Cross-Tier Coordinated Eviction: DRAM Hotness Shields SSD and EC Parity Buckets

**Background & Pain Points**:
Two-tier "L3 DRAM + L3 SSD" caches suffer from a subtle **hotness inversion trap**: heavily shared prefixes stay resident in DRAM, so nearly every hit is served from RAM and never touches SSD. Blind to DRAM traffic, the local disk engine assumes the backing SSD bucket is cold and evicts it prematurely. Likewise, erasure-coding parity buckets are never read while healthy and age out faster than the hot data buckets they protect.

**Core Design**:
Before deleting aging buckets, the local disk engine queries the Master for their true recent access time across **any storage tier (including L3 DRAM)**, while EC parity buckets automatically inherit the hotness of the data members they protect:

![Cross-Tier Coordinated Eviction: DRAM Hotness Shields SSD and EC Parity](../image/deep-dive/en/cross-tier-eviction.svg)

- **Wave-Boundary Thresholding**: before evicting, the disk engine peeks ahead to the low-watermark boundary bucket `B` and shields only buckets whose cross-tier access is strictly newer than `B` — avoiding wasted checks on buckets that would still be evicted later in the same wave.
- **O(1) Repositioning & Starvation Guardrails**: shielded buckets jump in O(1) to the tail of their true recency minute slot (outside the current deletion wave) while tracking post-retention hit value. If too many buckets are shielded in one wave or urgent writes are waiting for space, eviction falls back unconditionally to guarantee strict forward space reclamation.
- **Parity Bucket Protection**: the Master cheaply tracks the latest cross-tier access minute per EC stripe; parity hosts batch-query this before evicting parity buckets, preventing hot data from losing its redundancy early.

### 4.3 TP / MLA Concurrent Read-Amplification Control: Batch SSD Read Coalescing

**Background & Pain Points**:
In Tensor Parallel (TP) or MLA deployments, multiple worker ranks on the same host frequently prefetch identical shared prefixes within the same millisecond, multiplying physical NVMe reads and cross-node traffic and pushing up TTFT tail latency during SSD-heavy periods.

**Core Design**:
The storage client enables **batch SSD read coalescing** by default, collapsing concurrent in-flight foreground SSD reads on the same host:

![TP/MLA Read-Amplification Control: Batch SSD Read Coalescing](../image/deep-dive/en/read-coalescing.svg)

- **Strict Isolation Boundaries**: at TP=8, coalescing ideally cuts physical SSD reads to **1/8** (and steadily ~**1/7** under real production traffic). Coalescing is strictly restricted to normal foreground SSD reads — never touching background low-priority reads, EC degraded decodes, or hedged reads — with safe batch fallback if the leader read fails.
- **Why Do This in the Storage Client Instead of Relying Solely on Framework Broadcast?** Framework-side single-rank read + broadcast (such as in SGLang) eliminates duplicates within a single TP group, making the two mechanisms complementary: client-side coalescing works out of the box with unmodified community SGLang, vLLM, or any other engine, and also deduplicates concurrent SSD reads **across separate DP instances or independent processes on the same host**. Furthermore, host fan-out runs entirely in CPU memory on a dedicated copy thread pool without touching GPU HBM, NVLink, or compute streams — and becomes a zero-overhead pass-through whenever upper-layer broadcast is already active.

---

## 5. Cross-Host Redundancy & Bucket-Level Erasure Coding (EC)

### 5.1 Graduated Redundancy Modes and Write-Path Defenses

**Background & Pain Points**:
Single-replica caching suffers cliff-edge hit-rate drops on any host failure or restart; naive dual replication halves both DRAM and SSD capacity while doubling write amplification. Requiring both replicas to succeed before committing also lets a single slow node stall cluster-wide writes.

**Core Design**:
Myria-KV offers four graduated redundancy modes matched to cluster scale: single replica, dual DRAM + dual SSD, **steady-state single DRAM + dual SSD** (ideal for 2–3 node clusters, paired with SSD hedged reads), and **cross-domain bucket-level erasure coding** for medium-to-large clusters.

Two key defenses harden the dual-replica write path:
- **Partial-Success Commit**: committing as soon as at least one DRAM replica succeeds prevents any single slow or failed node from blocking cluster writes.
- **Lease-Safe Deferred Drop**: in steady-state single-DRAM + dual-SSD mode, once the second DRAM copy finishes offloading to SSD, it is not violently freed immediately; it waits in a deferred queue until one read lease elapses and references drop to zero, combining 1× steady-state DRAM usage with safe in-flight reads.

### 5.2 Bucket-Level XOR Erasure Coding: Zero-Overhead Healthy Reads & In-Memory Decode

**Background & Pain Points**:
In larger clusters, 2× SSD replication wastes 50% capacity and imposes 2× write amplification. Yet conventional object-level erasure coding (splitting every object across `k` hosts) turns every healthy read into `k` cross-node RPCs, unacceptable for latency-sensitive LLM serving.

**Core Design**:
Myria-KV runs **asynchronous cross-fault-domain XOR encoding over sealed whole buckets** (with 6+1 encoding, usable SSD efficiency jumps from 50% to **85.7%** at just **1.17×** write amplification):

![Bucket-Level XOR Erasure Coding: Zero-Overhead Read vs. Degraded Decode](../image/deep-dive/en/ec-read-and-decode.svg)

- **Zero Healthy-Read Overhead & Single-Lookup Degraded Decode**: when healthy, every value sits intact on one owner node — identical to a single-replica direct read. The initial batch lookup piggybacks a deduplicated stripe membership table (zero extra per-key Master memory), so on a host failure the reader immediately fetches the parity block and `k-1` surviving members in parallel and XOR-reconstructs the value in memory without querying the Master a second time.
- **Stateless Second-Level View Recovery**: each parity bucket embeds a tiny fraction of member metadata in its header, freeing the Master from persisting a stripe database; even after failover, client reports statelessly reconstruct the full EC view.

### 5.3 In-Place Rebuild & Stripe Dissolution: Why Promoted Parity Does Not Re-Group Immediately

**Background & Pain Points**:
After a host goes down, relying indefinitely on degraded decodes creates sustained cross-node read amplification, so background rebuild is necessary. Yet traditional persistent-filesystem rebuilds (picking a fresh host and maintaining complex in-place stripe-replacement state machines) are heavy, while naively rebuilding tens of thousands of buckets at full speed introduces severe online inference jitter.

**Core Design**:
Myria-KV lets the **parity host promote its local parity bucket in place into a normal data bucket, then dissolves the old stripe immediately**:

![EC In-Place Rebuild: Parity Host P Promotes to Data and Dissolves Stripe](../image/deep-dive/en/ec-rebuild-dissolve.svg)

- **Why Promote Parity In Place on the Parity Host?**
  The parity host already resides in a distinct fault domain (no placement search) and holds the parity block locally (saving one full-bucket network read). Writing the reconstructed data bucket while deleting the old parity bucket keeps local disk usage roughly neutral, and because a failed host's parity buckets are naturally spread across the cluster, rebuild load balances itself automatically. Keys and checksums come straight from the parity bucket header (zero reverse index on the Master); metadata updates use conditional swaps to avoid resurrecting deleted or overwritten keys; and the old parity bucket is deleted only after every key has switched over — making every step idempotent and safe across interruptions or failovers.
- **Why Dissolve the Old Stripe Instead of Rewriting Parity or Re-Grouping Immediately?**
  1. **First-Principles Cache Trade-Off**: keeping stripes alive across member substitutions requires heavyweight cross-failover state machines. Because KV cache naturally ages out, **surviving the single-host failure and preserving hot prefixes already captures the core value** — dissolving the stripe buys a minimal, statelessly recoverable lifecycle.
  2. **Lifetime Alignment**: the remaining surviving buckets are typically near the tail end of their retention window. Pairing a freshly written bucket with aging peers risks premature invalidation due to lifetime mismatch, so Myria-KV intentionally skips immediate re-grouping (the reconstructed bucket enters future encoding naturally as a fresh sealed bucket).
- **Four-Dimensional Rebuild Guardrails (Skip Dying Cold Data, Protect Foreground Latency)**:
  1. **Cooldown Debounce**: degraded decode absorbs transient blips first; rebuild starts only after confirmed loss, and cancels immediately with orphan cleanup if the same instance returns.
  2. **Hot-Decode Priority**: rebuild queues prioritize buckets by degraded decode hit count first and recency second, restoring actively read prefixes first.
  3. **Pre-Eviction Emergency Rescue**: if a surviving member or parity bucket of a degraded stripe reaches the head of local disk LRU, it is shielded and fast-tracked into an emergency rebuild queue.
  4. **Cold Cutoff & Cluster Rate Limiting**: using dynamically estimated cluster retention, unread buckets near the end of their cache lifetime are skipped altogether; cluster-wide token buckets, per-host concurrency caps, lowest-priority disk reads, and exponential backoff keep foreground latency untouched.

---

## 6. Ecosystem Compatibility, Quick Start, and Looking Ahead

- **Drop-In Compatibility**: install `myria-kv` / `myria-kv-cuda13` / `myria-kv-non-cuda`; Python keeps `import mooncake` and CLIs keep `mooncake_master` / `mooncake_client`, working out of the box with SGLang HiCache, vLLM `MooncakeStoreConnector`, and the full Transfer Engine (**both RDMA and pure TCP supported**).
- **Open-Source Entry Points**:
  - **Repository**: [https://github.com/myria-ai/myria-kv](https://github.com/myria-ai/myria-kv)
  - **Prebuilt Wheels**: [GitHub Releases `v1.0.0`](https://github.com/myria-ai/myria-kv/releases/tag/v1.0.0) (`CUDA 12` / `CUDA 13` / `Non-CUDA` × `x86_64` & `aarch64`)
  - **Multi-Arch Container Images**: `ghcr.io/myria-ai/myria-kv:1.0.0` / `:1.0.0-cuda13`
  - **One-Command Local HA + Grafana Stack**:
    ```bash
    MYRIA_KV_IMAGE=ghcr.io/myria-ai/myria-kv:1.0.0 docker compose -f deploy/docker-compose.yml up -d
    ```

### Acknowledgements & What's Next

We sincerely thank the [kvcache-ai/Mooncake](https://github.com/kvcache-ai/Mooncake) authors and open-source community for pioneering the KV-cache-centric disaggregated LLM serving architecture. Looking ahead, we will continue investing in deeper inference–storage co-design. Visit [github.com/myria-ai/myria-kv](https://github.com/myria-ai/myria-kv) to try it out and join the discussion.
