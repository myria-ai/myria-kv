<div align="center">

# Myria-KV

**面向超大规模大模型推理的生产级分布式 KV Cache 存储引擎**

[![License](https://img.shields.io/github/license/myria-ai/myria-kv.svg)](LICENSE-APACHE)
[![CI](https://github.com/myria-ai/myria-kv/actions/workflows/ci.yml/badge.svg)](https://github.com/myria-ai/myria-kv/actions/workflows/ci.yml)
[![Release](https://img.shields.io/github/v/release/myria-ai/myria-kv?color=00BFFF)](https://github.com/myria-ai/myria-kv/releases)
[![Wheels](https://img.shields.io/static/v1?label=wheels&message=CUDA%2012%20%7C%20CUDA%2013%20%7C%20Non-CUDA&color=76B900)](#安装预构建-wheel)

[English](README.md) | **简体中文**

[深度解析](docs/source/myria-kv/architecture-deep-dive-zh.md) · [为什么做 Myria-KV](#为什么做-myria-kv) · [系统架构](#系统架构) · [性能亮点](#性能亮点) · [快速上手](#快速上手) · [文档导航](#文档导航) · [Myria AI](https://github.com/myria-ai)

</div>

---

**Myria-KV** 是一款面向大规模 LLM 推理场景的开源分布式 DRAM + NVMe SSD KV Cache 存储与高速传输引擎，由 [Myria AI](https://github.com/myria-ai) 团队开发维护，基于 Apache-2.0 协议衍生自 [kvcache-ai/Mooncake](https://github.com/kvcache-ai/Mooncake)（`v0.3.13.post1`）。Myria-KV 针对百 TB 容量、数亿至十亿级 KV Key 的高并发生产集群，全面重构了存储控制面、主备高可用复制层、多集群路由、跨主机容灾与全异步客户端数据面——同时保持与 [SGLang](https://github.com/sgl-project/sglang) 和 [vLLM](https://github.com/vllm-project/vllm) 的 **Drop-in 无缝兼容**。

> [!TIP]
> **深度技术解析（含 15 张原创架构原理图）**：想一次看懂 Myria-KV 在十亿级元数据瘦身、Simple HA、多 Master 零搬迁扩缩容、SGLang 共享内存零拷贝、SWA 分层与桶级纠删码背后的架构取舍？推荐阅读 [**《一文看懂 Myria-KV：大规模分布式 KV Cache 存储引擎的架构重构》**](docs/source/myria-kv/architecture-deep-dive-zh.md)（[English Version](docs/source/myria-kv/architecture-deep-dive.md)）。

---

## 为什么做 Myria-KV

### 项目背景

当前大模型在线推理正全面转向 **100K+ 超长上下文**、**多轮对话**、**检索增强生成（RAG）** 以及 **多步编码与工具调用 Agent**。在这些负载中，绝大多数输入 Token 都会跨请求、跨轮次命中历史前缀；如果每次都重新计算 Prefill，不仅浪费稀缺的算力资源，也会显著拉高首字延迟（TTFT）。

以 Mooncake（FAST'25 最佳论文）为代表的 KV-Cache-Centric 分离式架构证明了将各推理节点的 DRAM 与 NVMe SSD 池化为全局前缀缓存的价值。然而，当分布式 KV Cache 池从几台节点的验证环境扩展到 **百 TB 容量、亿级乃至十亿级 Key 的真实生产流量** 时，系统会接连撞上一系列工程极限瓶颈：

| 生产瓶颈 | 大规模场景下的真实问题 | Myria-KV 的架构解法 |
| :--- | :--- | :--- |
| **主备高可用与恢复** | 单线程 Checkpoint（~22 万 keys/s）和 WAL 回放（~10 万 ops/s）在写入突发期跟不上；单线程节点卸载清理（UNMOUNT）会在数亿 Key 规模下阻塞主节点数分钟。 | **Simple HA**：基于 etcd 选主与零配置节点互发现、4 MiB 分块紧凑二进制 `WalRing`、分片并行 WAL 回放（**52–66 万 ops/s**）、并行 UNMOUNT 清理（**706 万 obj/s**）及 32×2 全连接并行 Checkpoint（**401 万 keys/s**）。 |
| **Master 内存与淘汰毛刺** | 单 Key 元数据（`ObjectMetadata` 352 B + 堆分配 `Replica` 88 B）在亿级 Key 下吃掉 130–150+ GiB 内存；全表扫描淘汰耗时数秒，导致查询尾延迟飙升至数百毫秒。 | **十亿级 Master 优化**：`ObjectMetadata` 压缩至 **≤ 80 B**、`Replica` 压缩至 **24 B 零堆内联**（结构内存 **-75%+**），默认集成 jemalloc + NUMA 交错分配与错峰 Rehash，采用 **O(淘汰量) 全局 Lease-LRU 小顶堆淘汰**（耗时提速 **5×–10×**，最大查询尾延迟压降 **~80×**）。 |
| **单 Master 扩展天花板** | 集群规模继续扩张后，单一 Master 最终会触及 CPU、锁竞争、内存容量或故障切换窗口上限。 | **多集群 Master Router**：4096 Vnode 正交一致性哈希环、零侵入 Root 集群联邦（单集群 `M=1` 无缝兼容）、基于 `previous` 读回落的零搬迁扩缩容，并提供零重依赖的 C ABI 路由库 `libmooncake_master_router.so`。 |
| **可靠性与 SSD 成本权衡** | 单副本模式遇到单机故障会导致缓存命中率断崖下跌；传统 2 副本又让可用 SSD 容量减半、写入放大（DWPD）翻倍。 | **渐进式跨主机容灾**：按集群需求灵活选择 `off`、`mem2_ssd2`、`mem1_ssd2`（稳态 1× 内存 + 双盘 + Backup Read），以及 Bucket 级跨主机 XOR 纠删码 `mem1_ssd_ecN`（`k=6` 时 SSD 有效利用率 **85.7%**、写放大仅 **1.17×**，健康读零开销）。 |
| **客户端线程爆炸与 IO 争抢** | 旧版客户端混杂同步阻塞等待、`pread` 阻塞读盘、轮询线程与内嵌 Go 运行时（单进程 **171–348 线程**），CPU 消耗高且后台落盘写会饿死前台读请求。 | **全异步 C++20 Store v2 客户端**：解耦为 Real Client / Memory Engine / Local Engine 三模块，全面采用 C++20 协程、零拷贝 `io_uring`、4096 分片错峰索引、3 级 WFQ 磁盘调度器（16:4:1）与时钟安全 Push v4 远程读（线程数 **-80–85%**，吞吐提升 **2×–3×**）。 |
| **TP / MLA 多 Rank 读放大** | 同机多个 Tensor Parallel 或 MLA Worker 并发预取相同前缀，导致物理 NVMe SSD 读盘与跨节点网络流量放大 `N` 倍。 | **SSD 读合并（`--read_coalesce=on`）**：协程整批读合并配合 256 KiB 条带扇出与独立拷贝线程池，将 TP=8 下的物理盘读压降至 **1/7**，高 SSD 读取时段 TTFT P99 降低 **43.4%**。 |
| **重启丢缓存与故障扩散** | 客户端进程重启会清空本机 DRAM 缓存并触发数分钟 SSD 全盘扫描；二值 TTL 机制会在节点亚健康期间持续向故障机路由写入。 | **Sidecar 常驻与 4 状态生命周期**：独立进程 `mooncake_memory_engine_v2` 跨客户端重启保留 DRAM 缓存；持久化实例 ID 实现零扫描回归（SSD 元数据最长保留 24 h）；3 s 亚健康屏蔽 + 客户端对端熔断及时隔离异常节点。 |

### 为无痛接入而生：架构彻底革新，接口 Drop-in 兼容

我们希望推理团队无需改造上层引擎代码，即可直接获得超大规模 KV 存储能力：

- **Python 代码零改动**：安装分发包名为 `myria-kv` / `myria-kv-cuda13` / `myria-kv-non-cuda`，导入路径继续保持 `import mooncake`（`from mooncake.store import MooncakeDistributedStore`）。
- **CLI 与协议全兼容**：`mooncake_master` 和 `mooncake_client` 完整保留 SGLang HiCache 与 vLLM `MooncakeStoreConnector` 的 Dummy Client IPC 协议，并完整包含 Mooncake **Transfer Engine**（支持 `RDMA`、`TCP`、`EFA`、`NVLink`、`NVMe-oF`、`HIP`、`CXL`、`Ascend`）。
- **开箱友好的默认参数**：二进制默认采用保守配置（`--metadata_expected_keys=0`、`--cross_host_replica_mode=off`、`--skip_offload_key_suffixes=""`），确保单机与中小集群轻装启动；大规模高可用与十亿级 Key 生产模板开箱即用，见 [deploy/](deploy/README.md)。

---

## 系统架构

Myria-KV 将客户端解耦为三大独立模块（**Real Client**、**Memory Engine**、**Local Engine**），通过零侵入的 **Master Router** 实现多集群横向扩展，并由 **Simple HA** 主备对保障每个集群的高可用：

![Myria-KV 系统架构](docs/source/image/myria-kv-architecture-zh.svg)

- **控制面（`mooncake-store/`）**：紧凑元数据（`ObjectMetadata ≤ 80 B`、`Replica 24 B` 零堆内联）、O(淘汰量) 全局 Lease-LRU 淘汰、Simple HA 并行 WAL 回放与全量 Checkpoint、4 状态客户端生命周期以及跨主机副本/纠删码调度。
- **路由与多集群扩展（`mooncake-store-v2/src/master_router/`）**：4096 Vnode 一致性哈希环（`xxh64` 高 12 位）、`mooncake_vnode_table` 编排工具、基于 `previous` 读回落的零搬迁扩缩容，以及零重依赖的 `libmooncake_master_router.so`（便于 Rust / Go / Python 网关直接集成）。
- **数据面（`mooncake-store-v2/`）**：全异步 C++20 协程客户端 `mooncake_client_v2`、可选独立进程 Sidecar `mooncake_memory_engine_v2`（客户端升级重启不丢内存缓存），以及基于 `io_uring` 的 `Local Engine`（16:4:1 三级 WFQ 磁盘调度 + 协程整批 SSD 读合并）。

更多架构细节请参阅 [架构总览（英文）](docs/source/myria-kv/architecture.md)。

---

## 性能亮点

### Master 元数据与 Lease-LRU 淘汰（2.51 亿 Key 规模）

| 指标 | Mooncake v0.3.13.post1（全表扫描淘汰） | Myria-KV Lease-LRU | 提升幅度 |
| :--- | :--- | :--- | :--- |
| `ObjectMetadata` / `Replica` 体积 | 352 B / 88 B + 堆 | **≤ 80 B / 24 B（内联）** | **结构内存 -75%+** |
| 单轮淘汰耗时（2.51 亿 Key） | 8.2 s | **0.82–0.84 s** | **提速 ~10×** |
| 淘汰期间查询 P99 / Max 延迟 | ~50+ ms / 873 ms | **5.7–6.1 ms / 9.0–10.8 ms** | **最大尾延迟降 ~80×** |
| 淘汰期间 > 50 ms 慢查询数 | 93–120 次/轮 | **0** | **彻底消除尖刺** |

### Simple HA 控制面复制与恢复

| 关键路径 | Mooncake v0.3.13.post1 基线 | Myria-KV Simple HA | 提升幅度 |
| :--- | :--- | :--- | :--- |
| 全量 Checkpoint 同步 | ~22 万 keys/s（单线程） | **401 万 keys/s**（3,115 万 Key 仅 7.76 s） | **提速 ~18×** |
| Standby WAL 回放 | ~10 万 ops/s（单线程） | **52–66 万 ops/s**（分片并行流水线） | **提速 5×–6×** |
| 节点 UNMOUNT 清理 | 3 亿+ Key 下阻塞数分钟 | **706 万 obj/s**（并行清理） | **秒级完成恢复** |

### 客户端数据面（双节点 RDMA + NVMe 压测，420 KiB × 64 批次）

| 负载场景 | Mooncake v0.3.13.post1 客户端 | Myria-KV 客户端（`mooncake_client_v2`） | 提升幅度 |
| :--- | :--- | :--- | :--- |
| 远端 DRAM 读（1 并发） | 2.5–4.5 GiB/s（p50 10.5 ms） | **8.0–9.9 GiB/s（p50 3.2 ms）** | **吞吐 2.2×–3.2×，p50 降 55–70%** |
| 本机 DRAM 读（多并发） | 16–17 GiB/s（网卡回环） | **22–36 GiB/s（并行内存拷贝）** | **最高 2×+，零网卡开销** |
| 远端 SSD 读（1 / 4 / 8 并发） | 1.1–1.4 / 4.2–5.0 / 7.3–7.8 GiB/s | **2.7–4.4 / 8.2–10.8 / 10.2–11.8 GiB/s** | **全并发档位提速 1.3×–3×** |
| 本机 SSD 读（4 并发） | 5.4–7.0 GiB/s | **11.3–14.6 GiB/s** | **提速 ~2×** |
| 进程线程数 / 每 GiB CPU 耗时 | 171–348 线程 / 0.5–2.5 s | **29–48 线程 / 0.12–0.6 s** | **线程 -80–85%，CPU 降 2×–10×** |

### SSD 读合并与纠删码收益

- **SSD 读合并（`--read_coalesce=on`）**：TP=8 场景下物理 SSD 读取次数降至 **1/7**，高 SSD 读取时段 TTFT P99 降低 **43.4%**。
- **Bucket 级纠删码（`mem1_ssd_ec6`）**：SSD 可用容量效率达 **85.7%**（2 副本仅 50%），写放大仅 **1.17×**，Master 每 Key 零新增元数据开销，健康读零额外开销，单节点故障降级解码读最多 **+1 次 RPC**。

---

## 快速上手

### 环境要求

| 组件 | 要求 | 说明 |
| :--- | :--- | :--- |
| **操作系统与内核** | Linux >= 5.10（推荐 >= 5.15 / 6.8） | Store v2 Local Engine 依赖内核 `io_uring`（`liburing`）。 |
| **Python** | Python 3.10 – 3.13 | 安装包名为 `myria-kv`，代码中保持 `import mooncake`。 |
| **网络** | TCP（开箱即用）或 RDMA / InfiniBand / RoCE / EFA | 本地快速体验可用 `--protocol=tcp`，生产推荐 `--protocol=rdma`。 |
| **容器权限** | `--security-opt seccomp=unconfined --ulimit memlock=-1 --ulimit nofile=65536` | 允许 `io_uring` 系统调用、RDMA 锁页内存与 `move_pages`。 |

### 安装预构建 Wheel

从 [GitHub Releases](https://github.com/myria-ai/myria-kv/releases) 下载对应环境的预构建 `.whl`（`myria-kv` 对应 CUDA 12.x、`myria-kv-cuda13` 对应 CUDA 13.x、`myria-kv-non-cuda` 对应无 CUDA 环境；支持 Python 3.10–3.13 与 `x86_64` / `aarch64`）并通过 `pip` 安装：

```bash
# 示例：安装从 GitHub Releases 下载的预构建 Wheel
# （请将 cp312 / x86_64 替换为本机 Python 版本与架构）
pip install ./myria_kv-1.0.0-cp312-cp312-manylinux_2_28_x86_64.whl
# 或安装 CUDA 13 / 非 CUDA 变体：
# pip install ./myria_kv_cuda13-1.0.0-cp312-cp312-manylinux_2_28_x86_64.whl
# pip install ./myria_kv_non_cuda-1.0.0-cp312-cp312-manylinux_2_28_x86_64.whl
```

> **提示**：PyPI 在线分发包（`pip install myria-kv` / `myria-kv-cuda13` / `myria-kv-non-cuda`）即将上线；在此之前请直接通过 [GitHub Releases](https://github.com/myria-ai/myria-kv/releases) 安装预构建 Wheel 或参考下方[从源码构建](#从源码构建)。

验证已安装的命令行入口：

```bash
mooncake_master --version
mooncake_client --version
mooncake_memory_engine_v2 --version
mooncake_vnode_table --version
```

### 60 秒本机快速启动（TCP + 本地 SSD）

在两个终端中分别启动 Master 与 Store v2 Client：

```bash
# 终端 1：启动 Master（RPC :50051，Prometheus 指标 :9003）
mooncake_master \
  --rpc_port=50051 \
  --metrics_port=9003 \
  --default_kv_lease_ttl=5000 \
  --enable_offload=true
```

```bash
# 终端 2：启动 Store v2 客户端（Dummy IPC :50052，HTTP 指标 :9300）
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

在 Python 中执行读写验证：

```python
from mooncake.store import MooncakeDistributedStore

store = MooncakeDistributedStore()
assert store.setup_dummy(256 * 1024 * 1024, 32 * 1024 * 1024, "127.0.0.1:50052") == 0

assert store.put("prefix:block-0", b"hello-myria-kv-kv-cache") == 0
assert store.is_exist("prefix:block-0") == 1
assert store.get("prefix:block-0") == b"hello-myria-kv-kv-cache"

store.close()
```

启动后可直接访问 `http://127.0.0.1:9003/metrics`（Master）与 `http://127.0.0.1:9300/metrics`（Client）查看实时 Prometheus 指标。

### 通过 Docker Compose 一键体验完整高可用 + 监控栈

一条命令即可拉起 **etcd + Simple HA 主备 Master 对 + Store v2 Client + Prometheus + Grafana**（预加载 25 面板 Myria-KV v2 专属看板）：

```bash
# 方式 A：直接使用预构建多架构 GHCR 镜像
MYRIA_KV_IMAGE=ghcr.io/myria-ai/myria-kv:1.0.0 docker compose -f deploy/docker-compose.yml up -d

# 方式 B：从源码本地构建运行时镜像
docker build -f docker/mooncake.Dockerfile --target runtime -t myria-kv:local .
docker compose -f deploy/docker-compose.yml up -d
```

启动后访问 **Grafana** `http://localhost:3000`（默认账号密码 `admin` / `admin`）与 **Prometheus** `http://localhost:9090`。

### 从源码构建

需要 GCC >= 12 或 Clang >= 16（支持 C++20 协程）以及 `liburing-dev`：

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
  -DUSE_CUDA=OFF            # 需要 CUDA 支持时改为 -DUSE_CUDA=ON

cmake --build build -j"$(nproc)"
sudo cmake --install build
```

> **二进制名称说明**：源码执行 `cmake --install` 时，Store v2 客户端安装名为 `mooncake_client_v2`（同时保留原 Mooncake v0.3.13.post1 `mooncake_client`）；使用 `pip` 安装 Wheel 时，`mooncake_client` 入口已自动映射到 `mooncake_client_v2`。

### 迈向生产部署

| 目标场景 | 推荐入口 |
| :--- | :--- |
| **客户端重启不丢 DRAM 缓存** | 独立进程运行 `mooncake_memory_engine_v2` Sidecar — [快速上手与 Sidecar 模式](docs/source/myria-kv/quickstart-upgrade.md#sidecar-memory-engine-mode-zero-dram-cache-loss-across-client-restarts) |
| **高可用与十亿级 Key 生产配置模板** | 参考 [deploy/](deploy/README.md)（`example-single-replica.json`、`example-ha-mem1-ssd2.json`、`example-large-scale-ha.json`） |
| **开启 Simple HA 主备高可用** | 配置 `--enable_ha=true`（与 Client `:50052` 同机部署时显式指定 `--simple_ha_replication_port=50061`）— [Simple HA 运维指南](docs/source/myria-kv/simple-ha.md) |
| **多集群 Master 横向扩展** | 4096 Vnode `mooncake_vnode_table` 与 `libmooncake_master_router.so` — [Master Router 指南](docs/source/myria-kv/master-router.md) |
| **开启跨主机副本或纠删码（EC）** | 按规模选择 `mem1_ssd2` 或 `mem1_ssd_ec6` — [跨主机容灾与 EC 指南](docs/source/myria-kv/redundancy-ec.md) |
| **接入 SGLang 或 vLLM** | [SGLang 集成文档](docs/source/deployment/integrations/sglang/index.md) · [vLLM 集成文档](docs/source/deployment/integrations/vllm/index.md) |
| **从 Mooncake v0.3.13.post1 平滑升级** | 参数差异与兼容检查清单 — [升级迁移指南](docs/source/myria-kv/quickstart-upgrade.md#upgrading-from-mooncake-v0313post1-to-myria-kv) |

---

## 文档导航

| 文档 | 内容说明 |
| :--- | :--- |
| [深度技术解析（简体中文）](docs/source/myria-kv/architecture-deep-dive-zh.md)（[English](docs/source/myria-kv/architecture-deep-dive.md)） | 配 15 张原创原理图，系统拆解 Lease-LRU、Simple HA、多集群零搬迁扩展、SGLang 零拷贝、SWA 分层与桶级 EC 的架构取舍 |
| [Architecture Overview](docs/source/myria-kv/architecture.md) | 系统拓扑、7 大核心架构演进与性能对比汇总 |
| [Quickstart & Upgrade Guide](docs/source/myria-kv/quickstart-upgrade.md) | 安装方式、源码编译、本地体验、Sidecar 模式与 Mooncake v0.3.13.post1 升级指南 |
| [Simple HA Operations Guide](docs/source/myria-kv/simple-ha.md) | 零配置 etcd 互发现、并行 WAL/Checkpoint 调优、滚动升级与告警指标 |
| [Multi-Cluster Master Router](docs/source/myria-kv/master-router.md) | 4096 Vnode 一致性哈希、零搬迁扩缩容流程与 C ABI 接口参考 |
| [Cross-Host Redundancy & EC](docs/source/myria-kv/redundancy-ec.md) | `off` / `mem2_ssd2` / `mem1_ssd2` / `mem1_ssd_ecN` 部署选型、容量核算与降级读 |
| [Configuration & Metrics Reference](docs/source/myria-kv/configuration-reference.md) | Master / Client / Memory Engine / Vnode Table 完整启动参数与 Prometheus 指标手册 |
| [Monitoring & Grafana Dashboards](monitoring/README.md) | Prometheus 抓取配置与开箱即用的双 Grafana 看板（`mooncake.json` + `myria-kv-v2.json`） |

### 仓库包含的完整核心组件

除 **Myria-KV**（`mooncake-store/` + `mooncake-store-v2/`）外，本仓库同时保留并兼容：

- **Transfer Engine（TE）**：跨 RDMA（InfiniBand / RoCE）、TCP、AWS EFA、NVLink、NVMe-oF、HIP、CXL 与 Ascend 的高性能零拷贝数据传输引擎，支持多网卡聚合与拓扑感知路由。
- **Mooncake EP & PG**：面向弹性 MoE 推理的容错专家并行通信与 PyTorch ProcessGroup 后端。
- **FAST'25 开源数据集**：保留原开源 KV Cache 请求轨迹 [FAST25-release](FAST25-release)。

---

## 上游归属声明与学术引用

**Myria-KV** 基于 Apache License 2.0 协议衍生自 [kvcache-ai/Mooncake](https://github.com/kvcache-ai/Mooncake)（`v0.3.13.post1`，详见根目录 [LICENSE-APACHE](LICENSE-APACHE) 与 [NOTICE](NOTICE)）。衷心感谢 Mooncake 原作者与开源社区开创了以 KV Cache 为中心的分离式大模型推理架构。

如果你在研究工作中使用了 Myria-KV 或底层 Mooncake 架构与轨迹数据集，请引用原始 Mooncake 论文：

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
<summary>更多引用（ACM TOS 与 TENT）</summary>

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

## 社区、安全与开源协议

- **问题反馈与讨论**：请在 [myria-ai/myria-kv/issues](https://github.com/myria-ai/myria-kv/issues) 提交 Myria-KV 的 Bug 报告或特性建议。
- **维护者名单**：见 [MAINTAINERS.md](MAINTAINERS.md)。
- **安全漏洞披露**：请遵循 [SECURITY.md](SECURITY.md) 进行私密上报。
- **开源协议**：Apache License 2.0 — 详见 [LICENSE-APACHE](LICENSE-APACHE) 与 [NOTICE](NOTICE)。
