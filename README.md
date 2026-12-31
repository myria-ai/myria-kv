<div align="center">

# Myria-KV

**Production-Grade Distributed KV Cache Storage Engine for Large-Scale LLM Serving**

[![License](https://img.shields.io/github/license/myria-ai/myria-kv.svg)](LICENSE-APACHE)
[![CI](https://github.com/myria-ai/myria-kv/actions/workflows/ci.yml/badge.svg)](https://github.com/myria-ai/myria-kv/actions/workflows/ci.yml)
[![Release](https://img.shields.io/github/v/release/myria-ai/myria-kv?color=00BFFF)](https://github.com/myria-ai/myria-kv/releases)
[![Wheels](https://img.shields.io/static/v1?label=wheels&message=CUDA%2012%20%7C%20CUDA%2013%20%7C%20Non-CUDA&color=76B900)](#install-prebuilt-wheels)

**English** | [简体中文](README_zh.md)

[Deep Dive](docs/source/myria-kv/architecture-deep-dive.md) · [Why Myria-KV](#why-myria-kv) · [Architecture](#architecture) · [Performance](#performance-highlights) · [Quick Start](#quick-start) · [Documentation](#documentation) · [Myria AI](https://github.com/myria-ai)

</div>

---

**Myria-KV** is an open-source, distributed DRAM + NVMe SSD KV cache store and high-speed transfer engine built for large-scale LLM inference. Developed and maintained by [Myria AI](https://github.com/myria-ai) and derived from [kvcache-ai/Mooncake](https://github.com/kvcache-ai/Mooncake) (`v0.3.13.post1`) under the Apache-2.0 license, Myria-KV re-engineers the storage control plane, high-availability replication layer, multi-cluster routing, cross-host redundancy, and async client data path for hundred-terabyte, multi-hundred-million-to-billion-key serving clusters—while remaining a **drop-in compatible backend** for [SGLang](https://github.com/sgl-project/sglang) and [vLLM](https://github.com/vllm-project/vllm).

> [!TIP]
> **Architecture Deep Dive (15 original diagrams)**: Want the full story behind Myria-KV's billion-key metadata compression, Simple HA, zero-migration multi-master scaling, SGLang shared-memory zero-copy I/O, SWA tiering, and bucket-level erasure coding? Read [**Inside Myria-KV: Re-Architecting a Distributed KV Cache Storage Engine for Large-Scale LLM Serving**](docs/source/myria-kv/architecture-deep-dive.md) ([简体中文版](docs/source/myria-kv/architecture-deep-dive-zh.md)).

---

## Why Myria-KV

### Background

Modern LLM serving is increasingly dominated by **100K+ long contexts**, **multi-turn conversations**, **retrieval-augmented generation (RAG)**, and **multi-step coding / tool-use agents**. In these workloads, the majority of input tokens repeat historical prefixes across requests and turns. Recomputing those prefixes wastes scarce accelerator compute and degrades Time-to-First-Token (TTFT).

Disaggregated KV-cache-centric serving—pioneered by Mooncake (FAST'25 Best Paper)—solves this by pooling DRAM and NVMe SSD across inference nodes into a cluster-wide prefix cache. However, when scaling a distributed KV cache pool from a handful of nodes to **hundreds of terabytes and hundreds of millions to billions of keys under heavy production traffic**, a standard KV store hits a series of hard systems bottlenecks:

| Production Bottleneck | What Goes Wrong at Scale | How Myria-KV Solves It |
| :--- | :--- | :--- |
| **HA Failover & Recovery** | Single-threaded checkpointing (~220K keys/s) and WAL replay (~100K ops/s) fall behind burst writes; single-threaded node unmount sweeps block large masters for minutes. | **Simple HA**: etcd leader election + zero-config peer discovery, 4 MiB chunked binary `WalRing`, parallel sharded WAL replay (**520K–660K ops/s**), parallel unmount sweep (**7.06M obj/s**), and 32x2 full-mesh parallel checkpoint (**4.01M keys/s**). |
| **Master Memory & Eviction Tail** | Per-key metadata (~352 B `ObjectMetadata` + 88 B heap `Replica`) consumes 130–150+ GiB RSS at 100M+ keys; full-table eviction scans stall queries for hundreds of milliseconds. | **Billion-Key Master**: `ObjectMetadata` <= 80 B, 24 B zero-heap inline `Replica` (**-75%+ struct memory**), default jemalloc + NUMA interleaving, staggered rehash, and **O(evicted) global Lease-LRU** (**5x–10x faster**, max query tail down **~80x**). |
| **Single-Master Ceiling** | A single master eventually hits CPU, lock-contention, memory, or failover-window limits in very large clusters. | **Multi-Cluster Master Router**: 4096-vnode orthogonal hash ring, Root Cluster federation with zero Master intrusion (`M=1` compatible), zero-migration scale-out/in via `previous` miss-fallback, and standalone C ABI `libmooncake_master_router.so`. |
| **Reliability vs. SSD Cost** | Single-replica caching suffers sharp hit-rate drops when a node fails; naive 2x replication halves usable SSD capacity and doubles write amplification (DWPD). | **Graduated Cross-Host Redundancy**: Choose per cluster between `off`, `mem2_ssd2`, `mem1_ssd2` (1x steady-state DRAM + dual SSD + Backup Read), and bucket-level XOR erasure coding `mem1_ssd_ecN` (**85.7% SSD efficiency** at `k=6`, **1.17x DWPD**, zero healthy-read overhead). |
| **Client Thread & I/O Overhead** | Legacy clients mix blocking RPC waits, blocking `pread`, polling threads, and embedded Go runtimes (**171–348 threads/process**), wasting CPU and starving foreground reads behind background offloads. | **Full-Async C++20 Store v2 Client**: Modular Real Client + Memory Engine + Local Engine using C++20 coroutines, zero-copy `io_uring`, 4096-shard staggered index, 3-priority WFQ disk scheduler (16:4:1), and clock-safe Push v4 reads (**-80–85% threads**, **2x–3x** throughput). |
| **TP / MLA Read Amplification** | Concurrent tensor-parallel or MLA worker ranks fetch identical prefixes simultaneously, multiplying physical SSD reads and cross-node traffic by `N`x. | **SSD Read Coalescing (`--read_coalesce=on`)**: Coroutine batch coalescing with 256 KiB strip fan-out and dedicated copy pool cuts physical SSD reads to **1/7 at TP=8** and reduces high-SSD TTFT P99 by **43.4%**. |
| **Restarts & Partial Failures** | Restarting a client flushes its DRAM cache and triggers minutes-long SSD rescans; binary client TTLs keep routing writes to unhealthy peers. | **Sidecar & 4-State Lifecycle**: Out-of-process `mooncake_memory_engine_v2` preserves DRAM across client restarts; persisted instance ID enables zero-rescan SSD recovery (24 h metadata retention); 3 s sub-healthy shielding + peer circuit breakers isolate sick nodes immediately. |

### Drop-In Compatibility by Design

Myria-KV is built so teams get the new storage architecture **without rewriting their inference stack**:

- **Zero code change for Python callers**: Package installation uses `myria-kv` / `myria-kv-cuda13` / `myria-kv-non-cuda`, while the Python import path remains `import mooncake` (`from mooncake.store import MooncakeDistributedStore`).
- **Compatible CLIs & IPC**: `mooncake_master` and `mooncake_client` preserve the SGLang HiCache and vLLM `MooncakeStoreConnector` Dummy Client IPC protocols, alongside the complete Mooncake **Transfer Engine** (`RDMA`, `TCP`, `EFA`, `NVLink`, `NVMe-oF`, `HIP`, `CXL`, `Ascend`).
- **Safe community defaults**: Binaries ship with conservative single-node-friendly defaults (`--metadata_expected_keys=0`, `--cross_host_replica_mode=off`, `--skip_offload_key_suffixes=""`), while production HA and billion-key templates live in [deploy/](deploy/README.md).

---

## Architecture

Myria-KV decouples the inference client into three clean subsystems (**Real Client**, **Memory Engine**, **Local Engine**), adds a zero-intrusion **Master Router** for horizontal multi-cluster federation, and backs every cluster with a **Simple HA** master pair:

![Myria-KV System Architecture](docs/source/image/myria-kv-architecture.svg)

- **Control Plane (`mooncake-store/`)**: Compact metadata (`<= 80 B` `ObjectMetadata`, `24 B` inline `Replica`), O(evicted) Lease-LRU min-heap eviction, Simple HA parallel WAL replay and checkpoint sync, 4-state client lifecycle, and cross-host replication / bucket-level EC coordination.
- **Routing & Scale-Out (`mooncake-store-v2/src/master_router/`)**: 4096-vnode consistent hash ring (`xxh64` top 12 bits), `mooncake_vnode_table` cluster planner, `previous` miss-fallback for zero-migration elasticity, and zero-dependency `libmooncake_master_router.so` for Rust, Go, and Python routers.
- **Data Plane (`mooncake-store-v2/`)**: Full-async C++20 coroutine `mooncake_client_v2`, optional sidecar `mooncake_memory_engine_v2` preserving registered DRAM across client restarts, and `io_uring`-based `Local Engine` with 3-tier WFQ disk scheduling (16:4:1 foreground reads / offloads / background writes) and SSD Read Coalescing.

For deep dives, see [Architecture Overview](docs/source/myria-kv/architecture.md).

---

## Performance Highlights

### Master Metadata & Lease-LRU Eviction (251M Keys)

| Metric | Mooncake v0.3.13.post1 (Full-Table Scan) | Myria-KV Lease-LRU | Improvement |
| :--- | :--- | :--- | :--- |
| `ObjectMetadata` / `Replica` size | 352 B / 88 B + heap | **<= 80 B / 24 B (inline)** | **-75%+ struct memory** |
| Eviction round latency (251M keys) | 8.2 s | **0.82–0.84 s** | **~10x faster** |
| Query P99 / Max during eviction | ~50+ ms / 873 ms | **5.7–6.1 ms / 9.0–10.8 ms** | **~80x lower max tail** |
| Queries > 50 ms during eviction | 93–120 / round | **0** | **Tail spikes eliminated** |

### Simple HA Control Plane

| Operation | Mooncake v0.3.13.post1 Baseline | Myria-KV Simple HA | Improvement |
| :--- | :--- | :--- | :--- |
| Full Checkpoint Sync | ~220K keys/s (single-threaded) | **4.01M keys/s** (31.15M keys in 7.76 s) | **~18x faster** |
| Standby WAL Replay | ~100K ops/s (single-threaded) | **520K–660K ops/s** (parallel sharded) | **5x–6x faster** |
| Client UNMOUNT Sweep | Blocks minutes at 300M+ keys | **7.06M obj/s** (parallel sweep) | **Seconds-level recovery** |

### Client Data Path (Two-Node RDMA + NVMe Benchmark, 420 KiB x 64 Batch)

| Workload | Mooncake v0.3.13.post1 Client | Myria-KV Client (`mooncake_client_v2`) | Improvement |
| :--- | :--- | :--- | :--- |
| Remote DRAM Get (1 conc.) | 2.5–4.5 GiB/s (p50 10.5 ms) | **8.0–9.9 GiB/s (p50 3.2 ms)** | **2.2x–3.2x throughput, -55–70% p50** |
| Local DRAM Get (multi-conc.) | 16–17 GiB/s (NIC loopback) | **22–36 GiB/s (parallel memcpy)** | **Up to 2x+, zero NIC load** |
| Remote SSD Read (1 / 4 / 8 conc.) | 1.1–1.4 / 4.2–5.0 / 7.3–7.8 GiB/s | **2.7–4.4 / 8.2–10.8 / 10.2–11.8 GiB/s** | **1.3x–3x across all concurrencies** |
| Local SSD Read (4 conc.) | 5.4–7.0 GiB/s | **11.3–14.6 GiB/s** | **~2x faster** |
| Client threads / CPU per GiB | 171–348 / 0.5–2.5 s | **29–48 / 0.12–0.6 s** | **-80–85% threads, 2x–10x less CPU** |

### SSD Read Coalescing & Erasure Coding

- **SSD Read Coalescing (`--read_coalesce=on`)**: Cuts physical SSD reads to **1/7 at TP=8** and reduces high-SSD-period TTFT P99 by **43.4%**.
- **Bucket-Level Erasure Coding (`mem1_ssd_ec6`)**: Delivers **85.7% usable SSD efficiency** (vs. 50% for 2x replication) and **1.17x write amplification**, with **0 B** extra Master metadata per key, zero healthy-read overhead, and **<= +1 RPC** degraded decode reads.

---

## Quick Start

### Prerequisites

| Component | Requirement | Notes |
| :--- | :--- | :--- |
| **OS / Kernel** | Linux >= 5.10 (recommended >= 5.15 / 6.8) | Store v2 Local Engine uses `io_uring` (`liburing`). |
| **Python** | Python 3.10 – 3.13 | Distribution name `myria-kv`; import path `import mooncake`. |
| **Network** | TCP (out of the box) or RDMA / InfiniBand / RoCE / EFA | Use `--protocol=tcp` for quick local testing, `--protocol=rdma` for production. |
| **Containers** | `--security-opt seccomp=unconfined --ulimit memlock=-1 --ulimit nofile=65536` | Permits `io_uring` syscalls, RDMA memory pinning, and `move_pages`. |

### Install Prebuilt Wheels

Download the prebuilt wheel matching your environment (`myria-kv` for CUDA 12.x, `myria-kv-cuda13` for CUDA 13.x, or `myria-kv-non-cuda` for CPU/non-CUDA; Python 3.10–3.13, `x86_64` & `aarch64`) from [GitHub Releases](https://github.com/myria-ai/myria-kv/releases) and install via `pip`:

```bash
# Example: install a downloaded wheel from GitHub Releases
# (replace cp312 / x86_64 with your Python version and architecture)
pip install ./myria_kv-1.0.0-cp312-cp312-manylinux_2_28_x86_64.whl
# Or CUDA 13 / Non-CUDA variants:
# pip install ./myria_kv_cuda13-1.0.0-cp312-cp312-manylinux_2_28_x86_64.whl
# pip install ./myria_kv_non_cuda-1.0.0-cp312-cp312-manylinux_2_28_x86_64.whl
```

> **Note**: Direct PyPI packages (`pip install myria-kv` / `myria-kv-cuda13` / `myria-kv-non-cuda`) are coming soon. In the meantime, install prebuilt wheels from [GitHub Releases](https://github.com/myria-ai/myria-kv/releases) or [build from source](#build-from-source) below.

Verify the installed binaries:

```bash
mooncake_master --version
mooncake_client --version
mooncake_memory_engine_v2 --version
mooncake_vnode_table --version
```

### Run a Local Cluster in 60 Seconds (TCP + Local SSD)

Start a standalone Master and Store v2 Client on localhost:

```bash
# Terminal 1: Start Master (RPC :50051, Prometheus metrics :9003)
mooncake_master \
  --rpc_port=50051 \
  --metrics_port=9003 \
  --default_kv_lease_ttl=5000 \
  --enable_offload=true
```

```bash
# Terminal 2: Start Store v2 Client (Dummy IPC :50052, HTTP metrics :9300)
mkdir -p /tmp/myria-kv-ssd
mooncake_client \
  --master_server_address=127.0.0.1:50051 \
  --host=127.0.0.1 \
  --port=50052 \
  --protocol=tcp \
  --global_segment_size="1 GB" \
  --local_engine_path=/tmp/myria-kv-ssd \
  --local_engine_capacity_gb=4 \
  --enable_http_server=true \
  --http_port=9300
```

Read and write KV entries from Python:

```python
from mooncake.store import MooncakeDistributedStore

store = MooncakeDistributedStore()
assert store.setup_dummy(256 * 1024 * 1024, 32 * 1024 * 1024, "127.0.0.1:50052") == 0

assert store.put("prefix:block-0", b"hello-myria-kv-kv-cache") == 0
assert store.is_exist("prefix:block-0") == 1
assert store.get("prefix:block-0") == b"hello-myria-kv-kv-cache"

store.close()
```

Check live health and Prometheus metrics at `http://127.0.0.1:9003/metrics` (Master) and `http://127.0.0.1:9300/metrics` (Client).

### Launch Full Simple HA + Observability Stack (Docker Compose)

Spin up **etcd + Simple HA leader/standby pair + Store v2 Client + Prometheus + Grafana** (preloaded with the 25-panel Myria-KV v2 dashboard):

```bash
# Option A: Use the prebuilt multi-arch GHCR image
MYRIA_KV_IMAGE=ghcr.io/myria-ai/myria-kv:1.0.0 docker compose -f deploy/docker-compose.yml up -d

# Option B: Build the runtime image locally from source
docker build -f docker/mooncake.Dockerfile --target runtime -t myria-kv:local .
docker compose -f deploy/docker-compose.yml up -d
```

Open **Grafana** at `http://localhost:3000` (`admin` / `admin`) and **Prometheus** at `http://localhost:9090`.

### Build from Source

Requires GCC >= 12 or Clang >= 16 (C++20 coroutines) and `liburing-dev`:

```bash
git clone --recursive https://github.com/myria-ai/myria-kv.git
cd myria-kv
sudo bash dependencies.sh -y

cmake -S . -B build -G Ninja \
  -DCMAKE_BUILD_TYPE=Release \
  -DUSE_HTTP=ON \
  -DUSE_ETCD=ON \
  -DSTORE_USE_ETCD=ON \
  -DWITH_STORE_V2=ON \
  -DUSE_CUDA=OFF            # set -DUSE_CUDA=ON for CUDA builds

cmake --build build -j"$(nproc)"
sudo cmake --install build
```

> **Binary naming note**: `cmake --install` installs the Store v2 client as `mooncake_client_v2` (alongside the legacy Mooncake v0.3.13.post1 `mooncake_client`), whereas `pip` wheel installations automatically map the `mooncake_client` entry point to `mooncake_client_v2`.

### Moving to Production

| Goal | Where to Start |
| :--- | :--- |
| **Preserve DRAM cache across client restarts** | Run `mooncake_memory_engine_v2` as a sidecar — [Quickstart & Sidecar Mode](docs/source/myria-kv/quickstart-upgrade.md#sidecar-memory-engine-mode-zero-dram-cache-loss-across-client-restarts) |
| **Production JSON presets (HA & Billion-Key)** | Ready-to-tune configs in [deploy/](deploy/README.md) (`example-single-replica.json`, `example-ha-mem1-ssd2.json`, `example-large-scale-ha.json`) |
| **Enable Simple HA leader/standby** | Set `--enable_ha=true` (and `--simple_ha_replication_port=50061` if co-located with Client `:50052`) — [Simple HA Guide](docs/source/myria-kv/simple-ha.md) |
| **Scale beyond one Master cluster** | 4096-vnode `mooncake_vnode_table` & `libmooncake_master_router.so` — [Master Router Guide](docs/source/myria-kv/master-router.md) |
| **Enable cross-host replication or EC** | Choose `mem1_ssd2` or `mem1_ssd_ec6` — [Replication & EC Guide](docs/source/myria-kv/redundancy-ec.md) |
| **Connect SGLang or vLLM** | [SGLang Integration](docs/source/deployment/integrations/sglang/index.md) · [vLLM Integration](docs/source/deployment/integrations/vllm/index.md) |
| **Upgrade from Mooncake v0.3.13.post1** | Flag differences & compatibility checklist — [Upgrade Guide](docs/source/myria-kv/quickstart-upgrade.md#upgrading-from-mooncake-v0313post1-to-myria-kv) |

---

## Documentation

| Document | Description |
| :--- | :--- |
| [Architecture Deep Dive](docs/source/myria-kv/architecture-deep-dive.md) ([简体中文](docs/source/myria-kv/architecture-deep-dive-zh.md)) | End-to-end architectural walkthrough with 15 original diagrams covering Lease-LRU, Simple HA, multi-master elasticity, SGLang zero-copy I/O, SWA tiering, and bucket-level EC |
| [Architecture Overview](docs/source/myria-kv/architecture.md) | System topology, 7 core architectural advances, and benchmark summary |
| [Quickstart & Upgrade Guide](docs/source/myria-kv/quickstart-upgrade.md) | Installation, source build, local quickstart, sidecar mode, and Mooncake v0.3.13.post1 migration |
| [Simple HA Operations Guide](docs/source/myria-kv/simple-ha.md) | Zero-config etcd discovery, parallel WAL/checkpoint tuning, rolling upgrades, and alerts |
| [Multi-Cluster Master Router](docs/source/myria-kv/master-router.md) | 4096-vnode consistent hashing, zero-migration scale-out/in, and C ABI reference |
| [Cross-Host Redundancy & EC](docs/source/myria-kv/redundancy-ec.md) | `off` / `mem2_ssd2` / `mem1_ssd2` / `mem1_ssd_ecN` deployment, capacity sizing, and degraded reads |
| [Configuration & Metrics Reference](docs/source/myria-kv/configuration-reference.md) | Complete CLI flags and Prometheus metrics catalog across Master, Client, Memory Engine, and Vnode Table |
| [Monitoring & Grafana Dashboards](monitoring/README.md) | Prometheus scrape config and prebuilt Grafana dashboards (`mooncake.json` + `myria-kv-v2.json`) |

### Included Core Components

In addition to **Myria-KV** (`mooncake-store/` + `mooncake-store-v2/`), this repository includes and maintains full compatibility with:

- **Transfer Engine (TE)**: Zero-copy data movement across RDMA (InfiniBand / RoCE), TCP, AWS EFA, NVLink, NVMe-oF, HIP, CXL, and Ascend transports with multi-NIC aggregation and topology-aware routing.
- **Mooncake EP & PG**: Fault-tolerant expert-parallel communication and PyTorch ProcessGroup backend for elastic MoE serving.
- **FAST'25 Traces**: Original open-sourced KV cache traces under [FAST25-release](FAST25-release).

---

## Upstream Attribution & Citations

**Myria-KV** is derived from [kvcache-ai/Mooncake](https://github.com/kvcache-ai/Mooncake) (`v0.3.13.post1`) under the Apache License 2.0 (see [LICENSE-APACHE](LICENSE-APACHE) and [NOTICE](NOTICE)). We gratefully acknowledge the Mooncake authors and community for pioneering the KVCache-centric disaggregated architecture.

If you use Myria-KV or the underlying Mooncake architecture/traces in your research, please cite the original Mooncake paper:

```bibtex
@inproceedings{qin2025mooncake,
  author    = {Ruoyu Qin and Zheming Li and Weiran He and Jialei Cui and Feng Ren and Mingxing Zhang and Yongwei Wu and Weimin Zheng and Xinran Xu},
  title     = {Mooncake: Trading More Storage for Less Computation {\textemdash} A {KVCache-centric} Architecture for Serving {LLM} Chatbot},
  booktitle = {23rd USENIX Conference on File and Storage Technologies (FAST 25)},
  year      = {2025},
  isbn      = {978-1-939133-45-8},
  address   = {Santa Clara, CA},
  pages     = {155--170},
  url       = {https://www.usenix.org/conference/fast25/presentation/qin},
  publisher = {USENIX Association},
  month     = {feb},
}
```

<details>
<summary>Additional Citations (ACM TOS &amp; TENT)</summary>

```bibtex
@article{qin2025mooncake_tos,
  author    = {Qin Ruoyu and Li Zheming and He Weiran and Cui Jialei and Tang Heyi and Ren Feng and Ma Teng and Cai Shangming and Zhang Yineng and Zhang Mingxing and Wu Yongwei and Zheng Weimin and Xu Xinran},
  title     = {Mooncake: A KVCache-centric Disaggregated Architecture for LLM Serving},
  year      = {2025},
  publisher = {Association for Computing Machinery},
  address   = {New York, NY, USA},
  issn      = {1553-3077},
  url       = {https://doi.org/10.1145/3773772},
  doi       = {10.1145/3773772},
  journal   = {ACM Trans. Storage},
  month     = {nov},
}

@misc{ren2026tentdeclarativeslicespraying,
  title     = {TENT: A Declarative Slice Spraying Engine for Performant and Resilient Data Movement in Disaggregated LLM Serving},
  author    = {Feng Ren and Ruoyu Qin and Teng Ma and Shangming Cai and Zheng Liu and Chao Lei and Dejiang Zhu and Ke Yang and Zheming Li and Jialei Cui and Weixiao Huang and Yikai Zhao and Yineng Zhang and Hao Wu and Xiang Gao and Yuhao Fu and Jinlei Jiang and Yongwei Wu and Mingxing Zhang},
  year      = {2026},
  eprint    = {2604.00368},
  archivePrefix = {arXiv},
  primaryClass  = {cs.DC},
  url       = {https://arxiv.org/abs/2604.00368},
}
```

</details>

---

## Community, Security & License

- **Issues & Discussions**: Please report Myria-KV bugs and feature requests at [myria-ai/myria-kv/issues](https://github.com/myria-ai/myria-kv/issues).
- **Maintainers**: See [MAINTAINERS.md](MAINTAINERS.md).
- **Security Policy**: See [SECURITY.md](SECURITY.md) for private vulnerability disclosure.
- **License**: Apache License 2.0 — see [LICENSE-APACHE](LICENSE-APACHE) and [NOTICE](NOTICE).
