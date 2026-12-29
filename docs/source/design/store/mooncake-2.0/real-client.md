---
orphan: true
---

# Mooncake 2.0 real client 设计

2026-11-16 · 设计说明 · 总体设计见 [architecture.md](architecture.md)，相关模块见 [local-engine.md](local-engine.md)、[memory-engine.md](memory-engine.md)

memory engine、local engine 和 Transfer Engine（TE）都叫 engine，本文始终写全称。

## 1 目标与边界

real client 是 mooncake client 里负责路由与交互的模块（总体设计 6.1）。

- **阶段 1 的目标**：在今天的单 master 上替换 1.x 的 mc-client，sglang 和 master 都不改；功能、性能和 1.x 持平（总体设计第 13 节）。
- **负责**：
  - 服务本机 dummy client（sglang）；
  - 向 master 发元数据请求，按副本位置读写数据：内存副本经 RDMA，本机内存副本直接拷贝，SSD 副本向所在 host 发远程读；
  - 接收远端的 SSD 读请求，调用本机 local engine；
- **适配层**：代 memory engine 向 master 注册内存 segment（阶段 1），注册本地盘、心跳、offload、淘汰通知、rescan，维护实例 id 和归属信息。
- **不负责**：
  - 内存怎么分配、怎么绑 NUMA（memory engine）；
  - SSD 上怎么存（local engine）。

## 2 现状

1.x 的 mc-client 由 `real_client.cpp`、`client_service.cpp`、`file_storage.cpp`、`storage_backend.cpp` 等组成，四个文件合计约 2.3 万行。

| 现在 | 位置 | 2.0 |
| --- | --- | --- |
| dummy client 经 coro_rpc 调 real client（`--port`，默认 50052），共享内存的 fd 经 unix socket 传过去（`ipc_socket_path`）。real client 给 dummy client 提供 46 个 RPC | `real_client.cpp`、`dummy_client.cpp` | 协议兼容，阶段 1 只实现 sglang 用到的部分（3.1） |
| 调 master：`MasterClient` 用 `syncAwait` 同步等 coro_rpc 结果；etcd 经 Go 的 `libetcd_wrapper` 读 `master_view` | `master_client.cpp`、`client_service.cpp` | 协程调用；etcd 走 HTTP 接口（第 4 节） |
| 本机内存副本：副本的 TE endpoint 是本进程时直接 memcpy（`canUseLocalMemcpy`） | `transfer_task.cpp` | 判断条件改成"endpoint 是本机 memory engine 的"，按映射换算地址（5.2） |
| SSD 远程读：1.x 已支持，有两种模式，按能力位（`get_offload_capabilities`）选择。**拉取**（prod 在用）：读方发 `batch_get_offload_object`，对端读进中转缓冲区、返回地址，读方 RDMA 读回，再发 `release_offload_buffer`，对端按 `gc_ttl` 兜底回收；一次读 2 个 RPC 加 1 次 RDMA，缓冲区被占住到读方释放。**流水线推送**（`2d8125fd`，2026-09 加入，prod 的版本已带，但 `MOONCAKE_OFFLOAD_PIPELINED_REMOTE_READ` 在 prod 没开，11-13 确认）：对端读出后 RDMA 写进读方的缓冲区 | `real_client.cpp` | 默认推送，对端用 local engine 零拷贝读（3.3） |
| 等 TE 传输完成：每个等待的请求各占一个线程轮询 `getTransferStatus`，中间 `sleep_for(1ms)`，平均多等约 0.5 ms | `transfer_task.cpp` | 1 个完成线程统一轮询（4.2） |
| 线程：1.x 生产实测一个进程 199 个线程。大部分是为了等阻塞调用开的池：dummy RPC 32+1、50052 RPC server 16+1、master RPC client io 16+1、阻塞 I/O 16+1、offload I/O 32+1、Fileread 10、etcd 的 Go runtime 24 | 各处 | 约 20 个（第 4 节） |

## 3 对外接口

### 3.1 dummy client

IPC 协议保持兼容，sglang 不改。

**阶段 1 实现 sglang 实际用到的接口。** SGLang 里用到 mooncake store 的只有两处：`mooncake_store.py`（KV cache）和 `mooncake_embedding_store.py`（多模态 embedding，用到的是前者的子集）。用到的 Python 接口共 12 个：`setup`、`setup_dummy`、`register_buffer`、`put`、`get`、`is_exist`、`batch_is_exist`、`batch_put_from`、`batch_put_from_multi_buffers`、`batch_get_into`、`batch_get_into_multi_buffers`、`remove_all`。它们对应的 real client RPC，加上连接和维持连接所需的基础 RPC，都要实现：

| 用途 | real client RPC |
| --- | --- |
| 连接、心跳 | `service_ready_internal`、`ping`（dummy client 每秒一次，real client 不在时进入重连。2.0 只要 real client 在就回 `OK`，不看 master 是否可达，第 9 节第 12 条） |
| 共享内存 | 经 unix socket 注册（`register_buffer`），`unmap_shm_internal`、`unregister_shm_buffer_internal` |
| 写 | `put_dummy_helper`、`batch_put_from_dummy_helper`、`batch_put_from_multi_buffers_dummy_helper` |
| 读 | `batch_get_into_dummy_helper`、`batch_get_into_multi_buffers_dummy_helper`（`get` 经由前者） |
| 查询、清空 | `isExist_internal`、`batchIsExist_internal`、`removeAll_internal` |

**其余约 25 个返回"未实现"，用到时再补。** sglang 不用它们的原因：

| 类别 | RPC | 原因 |
| --- | --- | --- |
| upsert（9 个） | `upsert_*`、`batch_upsert_*` | KV cache 的 key 由前缀 hash 生成，内容不变，只用 put |
| 零拷贝取 buffer、hot cache（6 个） | `get_buffer`、`batch_get_buffer` 及 acquire / release、`allocate_client_buffer` | "store 借 buffer 给调用方"的模式；sglang 自己管 host 内存池，用 `batch_get_into` 读进去 |
| 读写 GPU 显存（3 个） | `*_cuda_ipc_*` | HiCache 走 host 内存池 |
| 昇腾（3 个） | `ascend_*` | prod 是 NVIDIA |
| 其他读写形态（6 个） | `put_batch`、`put_parts`、`get_into`、`get_into_ranges`、`batch_query`、`getSize` | sglang 只用 batch 版，并且用自己的 buffer |
| 删除（3 个） | `remove`、`removeByRegex`、`batchRemove` | 靠淘汰回收，只用 `remove_all` 清空 |
| 运维（5 个） | `get_replica_desc`、`batch_get_replica_desc`、`create_copy_task`、`create_move_task`、`query_task` | 查副本位置、搬迁副本，给管理工具用 |

### 3.2 master

master 接口不变，用今天的协议（mount、ping、remount、put / get 的元数据请求等）。2.0 不链接 1.x：coro_rpc 按函数全名（如 `mooncake::WrappedMasterService::MountSegment`）的 MD5 识别调用，2.0 声明同名的桩函数，线路类型照抄 1.x，就能调用今天的 master。prod 的两个版本（`59f8034a`、`d4502227`）和当前 dev 在这些类型上一致。这部分做成独立的模块，以后只跑 memory engine 的节点也能用（memory-engine.md §8 第 6 条）。唯一加的接口是 SSD 淘汰通知的 `BatchEvictDiskReplicaIfIdle`（2026-11-24，6.4）：master 有它就用，没有就照旧用 `BatchEvictDiskReplica`，所以新 client 仍能连老 master。

**发现 master**：`--master_server_address`、`--cluster_id` 是本机所在集群的（和 1.x 一样），成员集群另给 `--root_master_address`、`--root_cluster_id`（master-router.md 第 2 节）。支持直连地址（`ip:port`）和 etcd（`etcd://...`，读 Simple HA 的 `mooncake-store/<cluster_id>/master_view`）。etcd 直接调它自带的 HTTP 接口（`/v3/kv/range`），在 IO 线程上用 coro_http 完成，不再用 Go 的 `libetcd_wrapper`（少 24 个线程）。2026-11-18 起经 master-router 发现（[master-router.md](master-router.md) 第 6 节）：同样走 etcd 的 HTTP 接口，加上流式 watch；切主由事件驱动，收到新 leader 立刻重连，不再等 3 次心跳失败，心跳失败重新查找保留作兜底。注册到哪个集群由 `--home_cluster_id` 决定，不填就是 root。

### 3.3 SSD 远程读

**原则**：新接口能带来明显的性能提升就优先实现新接口，和 1.x 的兼容放在后面做。

**结论：直接用 1.x 的推送协议，不另起新协议**（2026-11-17 实现时定）。1.x 的流水线推送（`batch_get_into_offload_object_v2`，`2d8125fd`）做的正是这里原先设计的"新协议"：读方一次 RPC 发出一批 key 和自己缓冲区的地址，对端读盘、经 TE 写进读方的缓冲区，全部写完后才回复；没有"借出缓冲区、等对方释放、超时回收"。两个 prod 版本都带这套 RPC，线路类型一致（只是 prod 没开 `MOONCAKE_OFFLOAD_PIPELINED_REMOTE_READ`，读方不发）。用它的好处：新协议和"兼容 1.x"合成一步，2.0 读 1.x 的盘、1.x 读 2.0 的盘都不用额外做。性能上的改进放在实现里，而不是协议里：

- **对端（盘的主人）**：
  - 中转缓冲区一块（`--staging_mb`，默认 256 MiB），注册到 TE，同时作为 local engine 的 fixed buffer：local engine 把 value 所在的对齐块直接读进去（O_DIRECT，不拷贝），TE 直接从这里写出。1.x 是读进临时缓冲区再拷一次。
  - 一个推送请求按 16 个 key 或 8 MiB 分组，各组同时进行：一组读盘时另一组在写网络。磁盘读走 local engine 的 `kP0`（前台）。
  - 缓冲区不够时按到达顺序等，大请求不会被后来的小请求饿死。
  - 每个推送按 operation id 记结果（结束后保留 10 分钟）；`fence_remote_restore` 查结果，没见过的 id 记成失败的"墓碑"，之后迟到的同一请求不会再开始写。
  - 拉取（`batch_get_offload_object`）：读进中转缓冲区，返回地址和本机 TE endpoint，读方读完 `release_offload_buffer`，5 s 没释放就回收（同 1.x 的 `client_buffer_gc_ttl_ms`）。服务 1.x 默认的读方（不推送）。
  - `get_offload_capabilities` 报推送能力位。real client 还没开始服务远端读（启动时盘还没打开）或正在退出时，这个调用返回 coro_rpc 错误（错误码 200），不回 0（第 9 节第 11 条）。
  - 2.0 加的 `batch_get_into_offload_object_v3`（能力位第 2 位，2026-11-18）：v2 的参数之外，再带上读方进程的 incarnation 和它在 TE 注册过的段数。主人发现读方又注册了新的段，或者换了一个进程，就在写之前重新取一次读方的段描述（第 9 节第 6 条）。1.x 只认第 0 位，不受影响。
  - 这些 RPC 挂在 dummy client 用的同一个 RPC server 上（`--port`），master 里登记的 SSD 副本 endpoint 就是 `host:port`。1.x 用单独的 offload 端口，读方只用 master 给的 endpoint，没有区别。
- **读方**：
  - 一批 get 里在别的机器盘上的 key，按主人分组，每个主人一个请求，几个主人同时发，和本机内存、远端内存、本机盘的读也同时进行（5.4）。
  - 每条到主人的连接第一次用时查能力位，缓存在这条连接上；连接重建（主人重启过，可能换了版本）就重新查，查询失败不缓存（第 9 节第 11 条）。主人声明了推送和写入截止时间（第 0、1 位，2.0 的主人）就推送，否则拉取（1.x 的主人）。主人还声明了第 2 位就用 v3，否则用 v2（更早的 2.0）。`--remote_push=false` 强制拉取。
  - 推送在对端已经关掉的旧连接上丢失时（对端重启过），fence 走新连接，对端答"没见过"、记成墓碑，这时能确定没有人在写，就换一个新的 operation id 再发一次（第 9 节第 10 条）。
  - 推送的结果不知道（RPC 失败或超时）时先 fence：确认对端不会再写进 dummy client 的缓冲区，才把缓冲区还给 sglang。对端回答前最多等到推送发出后 6 s：2.0 的主人承诺之后不再写（第 9 节第 8 条）。1.x 在这里无限等，sglang 的调用跟着卡住。
  - 推送干净地失败（对端回了错误）时，同 1.x 退回拉取；对端没有这个 key（`OBJECT_NOT_FOUND`）、连不上、不回答或错过截止时间时不退。
  - 对端失联时快速失败、按对端熔断、恢复前先探测：第 9 节第 8 条。
- **还没做**：每个对端的并发上限和按请求方轮流服务（5.4 的"对端 SSD 的队头阻塞"）。现在由中转缓冲区大小和 local engine 的磁盘队列间接限制，等第 5 步的压测数据再定。

### 3.4 memory engine 和 local engine

- **memory engine**：两种形态（memory-engine.md 第 1 节），首次上线用同进程。
  - **同进程**（默认，不给 `--memory_engine_socket`）：real client 按 `--global_segment_size` 创建 `MemoryEngine`，共用自己的 TE，用 `InProcessRegistrar` 代它 mount、ping、remount、注销。
- **独立进程**：real client 实现 `SegmentHost`，用 `MemoryEngineListener` 监听 unix socket（memory-engine.md 4.4），做同样的事。
- **local engine**：异步接口（local-engine.md），real client 在 IO 线程上提交、在回调里继续协程。

### 3.5 启动参数和环境变量

目标是 prod 的启动命令只换二进制就能跑（2026-11-17 定）。prod 的命令行有一部分是运维平台加的，现在不清楚全部有哪些，所以 2.0 不认识的配置一律记告警、照常启动，以后按日志整改，避免上线因为一个参数失败。

- **和 1.x 同名同义的参数**照旧：`--master_server_address`、`--host`、`--port`、`--protocol`、`--device_names`、`--tenant_id`、`--enable_http_server`、`--http_port`。
- **内存大小** `--global_segment_size`：和 1.x 一样，写法如 `"4 GB"`、`"512MB"`、字节数，默认 `"4 GB"`（按 1.x 的 `try_string_to_byte_size` 解析）。`0` 表示这台 host 不给内存（6.3）。memory engine 在独立进程时它不起作用，显式给了会记一条告警。
- **2.0 不认识的参数**（1.x 的 `--threads`、`--metadata_server`、`--local_buffer_size`、`--enable_offload` 等，以及任何别的）：每个记一条 `unknown flag ..., ignored`，不影响启动（`command_line.h` 的 `DropUnknownFlags`，在 gflags 解析之前把它们拿掉）。写成 `--name value` 的，后面那个值一起拿掉。
- **SSD 层的配置：参数优先，没给参数时读 1.x 的环境变量**（2026-11-17 改，原来只认参数）。prod 的 SSD 路径是平台按实例注入的环境变量（`MOONCAKE_OFFLOAD_FILE_STORAGE_PATH`），不在公共配置里；只认参数的话，部署必须改，所以改成读这几个，取到哪个记一行日志：
  - 路径：`--local_engine_path`，没给时取 `MOONCAKE_OFFLOAD_FILE_STORAGE_PATH`；
  - 容量：`--local_engine_capacity_gb`，没给时取 `MOONCAKE_OFFLOAD_TOTAL_SIZE_LIMIT_BYTES`（1.x 报给 master 的容量）和 `MOONCAKE_OFFLOAD_BUCKET_MAX_TOTAL_SIZE`（1.x 淘汰用的上限，旧名 `MOONCAKE_BUCKET_MAX_TOTAL_SIZE`）里小的那个，单位字节；prod 两个都是 4 TiB；
  - offload 心跳：`--offload_heartbeat_s`，没给时取 `MOONCAKE_OFFLOAD_HEARTBEAT_INTERVAL_SECONDS`（prod 2 s）；
  - 值不能用（空路径、不是正整数）时记告警、不取。两样都没有时没有 SSD 层，记告警。
- **其余配置只从参数来**：1.x 的其他变量（`MOONCAKE_*`、`MC_STORE_*`）每个记一条告警，说明不读，比如 `MOONCAKE_OFFLOAD_BUCKET_EVICTION_POLICY=lru`（淘汰顺序由参数 `--local_engine_eviction_order` 定，默认就是 `lru`；淘汰水位和 bucket 大小上限同样只由参数定：`--local_engine_high_watermark`、`--local_engine_low_watermark`、`--local_engine_bucket_max_mb`、`--local_engine_bucket_max_keys`，见 local-engine.md 第 3、4.2 节）。例外是 2.0 和它链接的库确实读的：`MC_STORE_CLUSTER_ID`（和 1.x 一样）、`MC_STORE_RPC_CLIENT_IO_THREADS`、TE 的 `MOONCAKE_AWS_*`，以及 TE 自己的 `MC_*`。
- **核对过 prod 的配置**（2026-11-17）：在 Host A 上用 prod（典型集群 C）的命令行和环境变量原样启动，只换了地址、端口、设备和段大小：SSD 路径、4 TiB 容量、2 s 心跳都取自环境变量；`--enable_offload`、`--metadata_server`、`--threads` 三个参数和其余 18 个 1.x 变量记告警；读写和 offload 正常，SIGTERM 正常退出。
- **构建**：`WITH_STORE_V2` 默认打开，wheel 里的 `mooncake_client` 就是 2.0 的 real client（`scripts/build_wheel.sh`；没编出 2.0 时，比如没有 liburing，仍是 1.x 的），所以部署不用改。
- **ylt 的日志**（2026-11-18 修）：coro_rpc、coro_http 写 ylt 自带的日志（easylog）。easylog 没配置时，日志记录都放进一个异步队列，但写盘的线程只有调用 `easylog::init_log` 才会启动，所以记录只进不出、一直占着内存。本仓库的 Release 编译参数没有定义 `NDEBUG`（`mooncake-common/common.cmake`），easylog 的默认级别因此是 TRACE，coro_rpc 每次调用大约记 8 条。自测环境里，服务 sglang 的 real client 内存因此每小时涨约 4.7 GiB，折合每次 dummy 调用约 2.7 KB。1.x 启动时调用 `mooncake::init_ylt_log_level()` 把级别设成 WARN，所以没有这个问题。2.0 的 `mooncake_client_v2` 和 `mooncake_memory_engine_v2` 现在在 `main` 一开始调用 `ConfigureYltLog()`（`common/ylt_log.h`）：级别同样设成 WARN，并改成同步写到控制台，ylt 的告警因此能在日志里看到，不再积在队列里。不读 1.x 的 `MC_YLT_LOG_LEVEL`。本地复现：修之前每次 exist、get 涨约 2.7 KB，每次 put（两个 master RPC）涨约 4.0 KB；修之后 16.8 万次调用 RssAnon 一直是 2.8 MiB。

## 4 线程模型

### 4.1 线程

| 线程 | 数量 | 做什么 |
| --- | --- | --- |
| 完成线程 | 1 | 轮询在途的 TE batch，完成后把结果投递回发起请求的 IO 线程（4.2） |
| IO 线程 | 4 | 跑全部协程：dummy client 的 RPC、远程读服务、调 master 和对端、心跳和定时任务、metrics HTTP。**禁止阻塞**，也不做大块数据处理 |
| 写 worker 线程 | 8（`--worker_threads`） | put 的本机内存副本 memcpy、TE 握手和刷新段描述、内存注册和注销、put 按 master 分组 |
| 读 worker 线程 | 8（`--read_worker_threads`） | get 的本机内存副本 memcpy、本机 SSD 读完后从读暂存区拷到 sglang 的内存、get / exist / size 按 master 分组。读写分开，读不会排在写的大拷贝和会阻塞的 TE 调用后面（2026-11-20 加） |
| local engine | 6 | 1 个 IO、4 个 worker、1 个回收（已实现）。real client 给它的读目标都不用它拷贝（5.3），它的 worker 只做写盘组装、读后校验和 `Open` |
| TE | TE 自带 | RDMA 工作线程、握手监听 |
| 信号线程、主线程 | 2 | |

合计约 29 个。

两组 worker 都只做 IO 线程投过来的短任务，不读写 SSD：SSD 读写（包括推测性读取）由 local engine 自己的线程完成。TE 的握手、注册这些调用是同步的，在写 worker 上做，不占 IO 线程，也不占读 worker；它们只在第一次访问对端、或对端重启后发生，稳态下很少。

**为什么能这么少**：1.x 的线程多，不是因为活多，是因为每种阻塞都要一组线程去等。2.0 把这些等待都改成挂起的协程：

| 1.x 的阻塞 | 2.0 |
| --- | --- |
| `syncAwait` 等 master | 协程 `co_await` |
| 阻塞 pread 读 SSD | local engine 的异步接口 |
| 每个请求各占一个线程 `sleep_for(1ms)` 轮询 TE | 1 个完成线程统一轮询（4.2） |
| 心跳、任务轮询、GC 的 sleep 循环 | 协程定时器 |
| Go 的 etcd 客户端 | etcd HTTP 接口（3.2） |

**共享状态**：
- 每个请求的协程从头到尾在同一个 IO 线程上跑，不跨线程，不用锁。
- 读多写少的状态（segment 表、到 master 和对端的连接）做成不可变的快照，更新时整体替换。
- 有写入的控制逻辑（mount、心跳、remount、offload 调度）放在一个固定的 IO 线程上串行执行。

io_uring 的内核工作线程不在上表里：prod 的约 400 个来自 5.15 内核的 md 设备不支持 NOWAIT，每次读都转给 io-wq，是内核问题，线程模型解决不了。

### 4.2 TE 完成线程

先用风险最小的做法：不改 TE，real client 起 1 个完成线程统一轮询。

- **轮询方式**：有在途的 batch 时连续检查（`getTransferStatus`，每个任务几次原子读，不加锁、不进内核，一个 batch 不到 1 µs）；全部完成后睡眠，有新的 batch 提交时被唤醒。
- **代价**：传输进行中这个线程占满 1 个核；没有传输时不占 CPU。每个传输多出几微秒延迟（检查间隔加唤醒）。一批 64 个 420 KB 的传输本身约 1 到 3 ms，sglang 一次 prefetch 几十到几百毫秒，看不出来。和 1.x 比反而更快：1.x 每个请求 `sleep_for(1ms)` 轮询，平均多等约 0.5 ms。
- **以后视需要**：第 5 步压测时如果觉得这个核不值，改成检查之间睡几十微秒，或者给 TE 加"batch 完成时回调"。后者要打开编译选项 `USE_EVENT_DRIVEN_COMPLETION`（默认关闭，对整个仓库生效，`mooncake-common/common.cmake`），要先测对 TE 吞吐和 1.x 构建的影响。

## 5 数据路径

### 5.1 put 和 get

和 1.x 的流程相同：put 先向 master 申请副本（PutStart），写入副本，再确认（PutEnd）；get 先查副本位置，再按副本类型读。区别只在执行方式：全程协程，一次批量请求在一个 IO 线程上完成，数据搬运交给 TE、worker 或 local engine。

### 5.2 本机内存副本的拷贝

master 随机分配时，大约 1/N 的内存副本落在本机 memory engine 的 segment 上（N 是 host 数，prod 约 1/20 到 1/30）。这时数据只在本机两块共享内存之间搬，real client 两块都映射了：

| 场景 | 从 | 到 |
| --- | --- | --- |
| put：副本分到本机 | sglang 的 host 内存池 | 本机 segment |
| get：副本在本机 | 本机 segment | sglang 的 host 内存池 |

- **判断**：副本的 TE endpoint 是本机 memory engine 的（memory engine 独立进程时有自己的 endpoint，不是 real client 的），地址按 `local_base + (副本地址 − base)` 换算到 real client 自己的映射。
- **用 memcpy，不走 RDMA 环回**：环回的数据要经 PCIe 到网卡再回到内存，和跨机流量抢网卡和 PCIe 带宽，延迟也更高。1.x 也用 memcpy。
- **在 worker 线程上做**：一批 64 个 420 KB 的副本约 2.6 ms，不能放在 IO 线程上。

### 5.3 SSD 副本

- **本机**：调 local engine（优先级 `kP0`）。判断：`LocalDiskDescriptor.client_id` 是自己的实例 id。读到哪里由 real client 决定，local engine 不再替它拷贝（2026-11-20）：
  - sglang 的目标只有一段，地址按 local engine 的直接 IO 对齐（`ZeroCopyAlignment`，测试和生产环境都是 512 B）对齐，而且装得下 value 所在的整块：直接读进去，零拷贝。
  - 其余（sglang 的页大小不是 512 的倍数时，页首不对齐，尾部也装不下整块；或目标分成多段）：读进**读暂存区**，对齐的、注册给 local engine 的一块内存（默认 256 MiB，独立于远程读的暂存区），一批读一块，读完在读 worker 上拷到 sglang 的内存，跳过块内偏移、只拷 value 的长度。一批超过整个读暂存区时（罕见），退回每个 value 临时分配。
- **为什么不让 local engine 拷**：它对不对齐的目标每次现场分配一块不注册的内存，单个 SQPOLL 线程每次 IO 都要 pin 页，还多出设备命令；拷贝在它的 4 个 worker 上，排在写盘的 bucket 组装后面。在同型号企业级 NVMe 盘上（典型生产 value 大小分布、单 ring、32 MiB）实测：现在的读法 9.3 GB/s、p50 1.0 ms；全部读进注册的对齐暂存区再拷贝 12.3 GB/s、p50 0.64 ms（含拷贝），接近不拷贝的上限 12.4 GB/s；多出的 CPU 约 1 核每 4 GB/s。收益主要来自暂存区注册（+28%），尾部单独一条命令只占约 2%。
- **远端**：3.3 的远程读。第 3 步还没有，远端 SSD 副本回 miss。
- **选副本**：先内存副本（本机优先），没有再看 SSD 副本，同 1.x。

### 5.4 预取的并发

**1.x 的串行**（`batch_get_into_internal`）：一次 `batch_get` 从头到尾占一个阻塞 IO 线程（prod 80 个）；先把内存副本经 TE 传完、等待，再把 SSD 副本按所在机器分组，一台读完才发下一台。一批的延迟是"内存传完 + 各台 SSD 依次读完"之和，线程用满后新请求排队。

**2.0**：
- **请求之间**：dummy client 的请求在 real client 里是协程。coro_rpc 的协程处理函数启动后，连接接着读下一个请求，不等前一个做完（`coro_connection.hpp`），多个预取同时在途，等待期间不占线程。
- **一批之内**：查完元数据后，所有来源一次发出再一起等：本机内存副本交给 worker memcpy，远端内存副本一个 TE batch，本机 SSD 副本 `SubmitGet`，远端 SSD 副本（第 4 步）每台机器各一个请求、几台同时发。一批的延迟取最慢的一路。
- **剩下的队头阻塞在共享资源上**：线程层面的排队没有了，但本机 SSD、对端 SSD、网卡仍按到达顺序服务，一个大预取先到，小请求排在它后面；offload 和 promotion 也挤在同一块盘上。本机盘由 local engine 的磁盘队列按优先级调度（local-engine.md 3.4）；大请求切分、多个请求轮流提交，等第 5 步用 prod 的流量模式压测后再定；对端按每个请求方轮流服务，在第 4 步和中转缓冲区一起定。

## 6 适配层

### 6.1 代 memory engine 注册

阶段 1 由 real client 实现 `SegmentHost`：

- `OnRegister`：把 `SegmentInfo` 转成今天的 `Segment` 去 mount。`name`、`host_id` 由 real client 填，同 1.x：`name` 是 real client 的 `local_hostname`，`host_id` 是它去掉端口后的 host（`ResolveMooncakeHostId`）。之后用 real client 的 client_id 一起 ping，收到 `NEED_REMOUNT` 或切主后 remount。
- `OnUnregister`：`GracefulUnmountSegment`，宽限期后确认 master 已卸载，再回答。
- `OnLost`：立刻 `UnmountSegment`。
- real client 重启：memory engine 重连后重发 `Register`，segment id 不变，real client 用同一个 segment id remount；不能把它当成上一个进程留下的 segment 卸掉（memory-engine.md 4.4）。

### 6.2 本地盘、offload、淘汰、rescan、promotion

沿用 1.x master 的接口（淘汰通知另有一个可选的新接口，6.4），由 real client 调 local engine 执行。心跳、offload、promotion 都是 IO 线程上的协程，读写盘走 local engine 的异步接口，不新增线程。

- **注册本地盘**：启动时 `MountLocalDiskSegment(client_id, enable_offloading)`、`ReportSsdCapacity`。client_id 是实例 id（6.3）。心跳回 `SEGMENT_NOT_FOUND`（master 重启或切主丢了注册）时重新注册、再 rescan，同 1.x。正常退出时 `UnmountLocalDiskSegment`，不等 TTL。
- **offload**：定期 `OffloadObjectHeartbeat`，master 回一批 `{tenant, key, size}`（内存副本在本机 segment 上、还没写到 SSD 的对象）。real client 查出内存副本地址，经 `LocalSegment` 视图交给 local engine `SubmitPut`（`kP1`），写完 `NotifyOffloadSuccess`。master 下发任务时给内存副本加引用计数，回报后才减，offload 期间副本不会被淘汰，读内存不用另加保护。
- **`NotifyOffloadSuccess` 的字段**：master（dev 和 prod 的 `59f8034a`、`d4502227`）只读 `data_size` 和 `transport_endpoint`。`bucket_id`、`offset`、`key_size` 是 1.x 盘上格式的字段，2.0 不计算，填 0；字段本身留着，struct_pack 按成员类型校验，少一个字段 1.x master 就解不了。`data_size < 0` 是 offload 失败的回报（NACK），master 据此清理任务、减引用计数，2.0 失败时也必须这样回报。
- **淘汰**：local engine 超过水位后挑出要淘汰的 key，回调 `OnEvicting`；real client 调 `BatchEvictDiskReplica`，master 确认后才回 OK、真正删除（先通知、后不可读）。通知失败就不删，local engine 退避后再试（local-engine.md 3.0 的约定）。master 不认识的 key（元数据丢了）回 OK，不然会反复通知（典型集群 C 11-09 的淘汰风暴）。`kLru` 下按 bucket 分组通知，master 有新接口时改调 `BatchEvictDiskReplicaIfIdle`，master 可以留下在别处（如内存）最近访问过的 bucket（6.4）。
- **rescan**：real client 重启（盘上数据还在）或 master 丢了 SSD 注册时，`SubmitScan` 遍历 local engine，经 `NotifyOffloadSuccess` 分批重新登记，批次之间留间隔，同 1.x。"上次 rescan 是否完整"记在 local engine 的保留 key 里，用来决定重启后能不能跳过。1.x 升级到 2.0 时 SSD 数据丢弃（第 7 节），rescan 只服务 2.0 自己的重启。
- **RemoveAll**：心跳时顺带 `PollRemoveAll`，master 要求清空时 `SubmitClear`。
- **promotion**（SSD 命中后回迁内存）：1.x master 的 `promotion_on_hit` 记任务给持有 SSD 副本的 client，client 经 `PromotionObjectHeartbeat` 领任务，`PromotionAllocStart` 分配内存副本，读盘写入，再 `NotifyPromotionSuccess`（失败 `NotifyPromotionFailure`）。2.0 把它当成一次 local engine get（`kP2`）：`preferred_segments` 填本机 memory engine 的 segment，分到本机时经 `LocalSegment` 视图直接读进这块内存（对齐时零拷贝），不经 TE、不占 worker；分到别的机器时读进暂存区再经 TE 写过去。一次心跳领到的任务一起提交。接口按 hint 设计：一组 key，不返回数据。
- **sglang 发起的预热**：1.x master 的 `PromotionAllocStart` 要求 master 已有这个 key 的 promotion 任务、且持有者是调用方，client 不能自己发起。第 3 步只接 master 的 `promotion_on_hit`；client 发起的预热等 2.0 master，或给 1.x master 加一个 RPC，执行部分复用这里的。

### 6.3 实例 id 和归属

按总体设计 6.3：阶段 1 的实例 id 就是今天协议里的 client_id，由 real client 首次启动时生成，以永久保存的 key 写进 local engine 的保留 key 空间，重启读回沿用。

**为什么第 1 步就要做**：master 收到已经存在的 segment id 时按幂等返回 OK（`SEGMENT_ALREADY_EXISTS`），但 segment 仍然记在原来的 client_id 下面。real client 重启后如果换了 client_id，memory engine 重新注册的同一个 segment 不会转到新 id 下；旧 id 的 TTL（prod 300 s）一到，master 卸载旧 id 的全部 segment，这个还在用的 segment 也被卸掉，不报错。所以要做到"real client 重启不丢内存"，client_id 必须跨重启不变。

**归属**：real client 本身不属于任何集群（总体设计 6.1），归属是这台 host 给出的资源的：memory engine 的内存 segment、local engine 的本地盘。

- **没有资源就不注册**：`--global_segment_size=0`（和 1.x 一样，不给内存）、不给 `--memory_engine_socket`、也不给 SSD 目录时，real client 只读写数据：不向任何 master 注册，没有心跳，`mooncake_client_master_*` 指标不导出。`/health` 以 master-router 是否读到了表和各 leader 为准（`mooncake_master_router_ready`）；dummy client 的 ping 只要 real client 在就回 `OK`（第 9 节第 12 条）。master 在 Put 路径上用 client_id 只核对 PutEnd、PutRevoke 和 PutStart 来自同一个 client，没完成的 PutStart 按时间清理，所以不需要心跳。
- **没有 local engine**（不给 SSD 目录）：实例 id 每次启动新生成，不能开 disk tier。memory engine 在独立进程时，重启后会因为 id 变了丢掉 segment（见上），启动时有告警。
- **归属就是 `--cluster_id`，和 1.x 一样**（2026-11-18 改，原来用 `--home_cluster_id` 另给，不给就取 root）：成员集群的 client 另加 `--root_master_address`、`--root_cluster_id` 指向 root（master-router.md 第 2 节）。
- **归属记在 local engine 里**：有 disk tier，或者 memory engine 在独立进程时（这两样在 real client 重启后还在），第一次启动把 `--cluster_id` 写进保留 key `home_cluster`。以后每次启动比较：相同就照常；不同就报错退出，提示改回参数，或者先清空 local engine 再换集群。只有同进程的 memory engine、没有 disk tier 时不记录：内存随进程一起没了，换集群没有风险。
- **登记自己集群的 master**（master-router.md 3.1）：启动时在 root 的 etcd 上登记，只在不存在时写，一个集群的 client 同时启动也只写一次。成员集群的 client 在下面几种情况启动报错退出，什么都不改：已登记的地址和 `--master_server_address` 不同；第一次启动时 root 的 etcd 不回答。盘上有归属记录时 root 的 etcd 不回答，记告警后照常启动。root 集群自己的 client 遇到这些都只告警（今天的单集群部署不受影响）。
- **表已发布、表里没有这个集群**（2026-11-19 实现，master-router.md 3.2）：登记进候选区，记一条告警后照常启动，内存和盘注册到自己集群的 master，没有 key 路由过来，直到运维用工具 `--add` 加入；加入后不用重启。11-18 到 11-19 之间的做法是拒绝启动。
- **表还没发布时**：本机的内存和盘照常注册到自己集群的 master，只是没有 key 路由到它。
- **测试**：只读写的 client 不 ping、不 mount，读写照常；每次启动换新的实例 id；没有 local engine 时 disk tier 启动报错；没有 local engine 时同进程的内存照常注册和读写；归属记录跨重启保留，换集群被拒，不给参数时沿用记录，第一次不给参数记下 root，home 不在表里被拒（`ClientOnlyTest`、`NoLocalEngineTest`、`HomeClusterTest`）。

**上一个进程留下的 segment**：同 1.x 的 `UnmountRetiredMemorySegments`。real client 把自己 mount 过的内存 segment id 也记在保留 key 空间里。重启后，memory engine 重新注册了的，照常 remount；memory engine 注册的是新 segment（它也重启了），或者启动后一段时间（10 s）内没有注册，就卸掉旧的：那块内存已经不在了，master 不能再往上分配。

### 6.4 淘汰时向 master 确认闲置

2026-11-24 定稿（跨层淘汰感知）。前置的两步已完成：淘汰顺序改为按分钟分桶，可以按过去的时间放回 bucket（`MinuteOrder::MoveTo`，local-engine.md 3.3）；bucket 的最近访问每分钟落盘一次（访问时间文件，local-engine.md 4.4）。

**问题**：SSD 上 bucket 的 LRU 只看得到本机盘上的读。key 有内存副本时，读都由内存承接（数据路径优先选内存副本），SSD 副本一次也读不到。内存副本被淘汰之后 SSD 副本还在，但它所在 bucket 的最近访问仍是写入时间，在淘汰顺序里和从没读过的数据排在一起。结果是在内存里热的 key，在 SSD 上的淘汰顺序接近 FIFO，热点留不住。这种 key 任何时刻都不是"只剩内存副本"，所以在 master 上统计"只剩内存副本"的 key 看不到这个问题。

**为什么在淘汰时问 master**：
- master 的租约（`lease_timeout`）由 Get、Exist、BatchGetReplicaList 续期，与最后读的是哪一层无关，因此就是跨层的最近访问。1.x master 的 `MemoryEvictionIdle` 已经用它算内存淘汰时的闲置时长。Exist 也续期，所以 router 按前缀探测也算一次访问。
- SSD 淘汰本来就要先通知 master（6.2）。在同一次往返里让 master 判断，不多一次 RPC，内存命中的路径上也什么都不加。
- **放弃的做法**：内存命中后，由读的一方把命中提示聚合起来，发给持有 SSD 副本的 client，让它刷新 bucket。问题有三个：
  - 每次命中都有开销。典型集群 A 内存命中平均每台约 1.1k key/s，峰值时一台读方 4.3 万 key/s，要做聚合、去重和限流。
  - 两端都要升级。
  - 重启会丢掉提示。

  在淘汰时问，开销只和淘汰量相关：典型集群 A 每台平均约 920 key/s，5 分钟峰值 8.4k/s。

**接口**：在 1.x master 上新增 `mooncake::WrappedMasterService::BatchEvictDiskReplicaIfIdle`。
```
BatchEvictDiskReplicaIfIdle(client_id, keys, group_sizes, min_idle_ms, tenant_id, replica_type)
  -> BatchEvictIfIdleResponse {
       results:      vector<ErrorCode>  // 每个 key 一个
       kept_idle_ms: vector<int64_t>    // 每组一个
     }
```
- **分组**：它取代 `BatchEvictDiskReplica`，往返次数不变。key 按组排列，`group_sizes` 依次给出每组的 key 数。一组是一个 bucket：bucket 文件只能整个删，要留就整个留。
- **只传时长**：`min_idle_ms` 是期望的闲置时长，不传绝对时间。master 用自己的时钟算每个 key 闲置了多久，engine 用自己的时钟算期望值，两台机器的墙上时钟不做比较。`min_idle_ms` 为 0 表示一组也不留。
- **回答**：`results` 的含义同 `BatchEvictDiskReplica`；被留下的组里的 key 回 OK，副本不撤销。`kept_idle_ms[g]` 为 -1 表示这一组照常淘汰；不小于 0 表示留下，值是组里最近访问的那个 key 闲置了多少毫秒。
- **异常请求**：
  - 请求为空（没有 key 也没有组）：回空的回答，用于探测；
  - 各组 key 数之和与 key 数不一致，或 `replica_type` 不是 `LOCAL_DISK`：回 `INVALID_PARAMS`；
  - 不是 leader：回 `UNAVAILABLE_IN_CURRENT_STATUS`。

**master 的判断**：
- **逐个 key 只读地查**：用共享锁和 `MetadataAccessorRO`，不续租约。闲置时长 = 现在 − 由租约推出的最近访问；写入后没读过的，就是写入时间。key 不存在、没有调用方这块盘上的副本、没有租约记录的，都按无限闲置算。
- **判定**：一组里最小的闲置时长小于 `min_idle_ms`，这一组算"最近访问过"。
- **开关 `--evict_disk_if_idle`**（默认 true，2026-11-25 起；之前默认 false）：
  - 打开时，最近访问过的组留下，回答里带上它的闲置时长；
  - 关闭时照样淘汰，只计数。

  其余的组（开关关闭时是全部的组）交给原来的 `BatchEvictDiskReplicaAsync`，在淘汰线程上执行，语义和老接口完全相同。留下的组不进淘汰队列。
- **开关放在 master 的原因**：升级后的 client 总是用新接口，拒不拒绝只由 master 决定，改开关不用动 client。开关关闭时也统计"本该留下"的组，所以不改变行为，就能先量出有多少 bucket 是因为热度被内存挡住而丢掉的；打开后，同一组指标给出留下了多少。
- **默认打开**（2026-11-25）：测试环境对比过开和关（11-24/25，负载是 5 小时一轮的回放，开和关各约一轮）。打开时约 1/3 的淘汰字节被留下，淘汰前沿短 5–10%；同相位比较，sglang 的重算 token 和命中率的差别在两轮之间的波动内，没测出收益，也没测出损失。打开的代价有上限：一波留下的字节到它要淘汰的 2 倍就不再留（local-engine.md 3.3）。收益取决于负载的复用间隔，所以默认打开，用 `mooncake_local_engine_evict_kept_first_reads_total` 直接看留下的 bucket 后来有没有被读。
- **指标**（从启动起按 0 导出）：
  - `master_disk_evict_if_idle_groups_total{result}`、`master_disk_evict_if_idle_bytes_total{result}`。`result` 取值：`evicted`（闲置够久、淘汰的）、`kept`（开关打开时留下的）、`would_keep`（开关关闭时本该留下、照样淘汰的）。三者不相交，相加是新接口收到的全部组；开关关闭时，淘汰的组是 `evicted` 加 `would_keep`。字节数按调用方盘上有副本的 key 的对象大小算。
  - `master_disk_evict_if_idle_least_idle_seconds`：`kept` 和 `would_keep` 的组每组一个样本，值是组里最近访问的 key 的闲置秒数，分 1 分钟到 1 天共 11 档。

**期望闲置时长怎么定**（local engine，local-engine.md 3.3）：
- **取值**（2026-11-24 改）：B 取这一波淘汰的边界：假如这一波（从超过高水位删到低水位）不分轮、一次删完，按现在的淘汰顺序会停在哪里，停下之后的第一个可淘汰 bucket 就是 B。B 在第 m 分钟时，期望闲置时长 D = 现在 − 第 m+1 分钟的起点，即只有在 B 所在分钟之后被访问过的 bucket 才留下。每一轮按当时的顺序重新算，本轮之后最多看 1024 个 bucket，走不到边界就用走过的最远一个可淘汰 bucket（计入 `evict_boundary_short_total`）。细节见 local-engine.md 3.3。
- **为什么取边界**：留下的条件变成"按真实的跨层 LRU，这一波删完之后它还在"。原来取紧挨着本轮的下一个 bucket：真实访问落在下一个 bucket 和边界之间的 bucket 会先被留下，可挪过去的位置仍在这一波要删的范围里，这一波后面会被再问一次、删掉，白白多一轮通知，还让留下的字节变多、更早触发兜底。
- **保证往前走**：
  - 留下的 bucket 用 master 给的闲置时长算出真实的最近访问，挪到淘汰顺序里那一分钟的末尾（`MoveTo`，O(1)），于是排到了 B 之后；它的最近访问也同时更新，写进访问时间文件。
  - 淘汰一定向前推进：一个 bucket 每留下一次，都要有一次 engine 没看到、且比当时的 B 新的访问，所以不会在同几个 bucket 上反复询问；取边界时，留下的 bucket 这一波内不会再被问到。
- **不设固定的最短保留时间**：原来设想过保护 1 小时内被访问过的 bucket（`keep_recent_s`），后来去掉了。被选中淘汰的 bucket 已经在淘汰顺序的最前面。如果它的真实访问早于 B 的分钟，即使在 1 小时内，挪回去也还在 B 前面，下一轮又会被选中，留不住，只会多问一轮；比 B 新的访问已经由 D 覆盖。
- **D = 0（一个也不留）的情况**：
  - `kFifo`：顺序本来就不按访问；
  - 有写入在等空间：put 在等这次淘汰，留下 bucket 会让它失败或者再等一轮；
  - 本轮之后找不到可淘汰的 bucket，或者 B 落在当前这一分钟；
  - 兜底（2026-11-24 改）：一波淘汰里 master 留下的字节达到这一波要删的字节的 2 倍，且不少于容量的 1%，这一波剩下的都不留，这一波的额外工作量最多是平时的 2 倍。原来的条件是"留下的超过淘汰的"：在本地顺序接近 FIFO 的场景里留下的比删掉的多是正常的，测试环境里几乎每一波都因此触发兜底，最近访问过的占 46–60%，只留下了约 15%。针对的仍是时钟回拨、热数据比盘还大、master 时钟跳变等情况，避免一直留着、淘汰推不动。触发次数计入 `evict_unconditional_waves_total`。
  - 不经过新接口的通知（见下）。

**real client**：
- **探测**：第一次要按组通知时，用单独的连接向 master 发一个空的 `BatchEvictDiskReplicaIfIdle`；回 `function_not_registered` 就是老 master。单独连接的原因是 ylt 的 client 收到错误回答就关闭连接，不能让共用的连接断掉。
  - 探测结果按 master 地址和重连次数记住，切主或重连后重新探测。
  - 探测不出结果（连不上）时，这次按老接口发，30 s 后再探（`kIfIdleProbeRetry`）。
  - 每次探出结果打一行日志：`real client: master <地址> has|does not have BatchEvictDiskReplicaIfIdle; ...`。
- **仍用老接口 `BatchEvictDiskReplica`（全部淘汰）的情况**：
  - master 没有新接口；
  - 通知里有 key 正在登记：它的淘汰要等登记完成，走原来的逻辑（第 8 节第 3 步的结果里"淘汰和登记的顺序"）；
  - 一次通知里有多个租户的 key：新接口一次只带一个租户；
  - 通知里只有保留 key，没有 master 的 key。
- **处理回答**：RPC 失败，或者任何一个 key 回了 OK 和 `OBJECT_NOT_FOUND` 以外的错误，整个通知按拒绝处理：engine 全部保留，退避后重试，同老接口。留下的组里的 key 没有被淘汰，不计入 `evicted_keys` 和淘汰闲置时长的直方图。
- **版本混用**：
  - 老 client（1.x mc-client、没升级的 2.0）继续调老接口，不受开关影响，所以 master 可以先升级。
  - HA 的两台版本不同时，切到老 master 后的第一次调用失败，按拒绝处理（engine 退避 100 ms）；之后重连、重新探测，改用老接口。

**代价**：
- **master**：
  - 计算：每个 key 一次只读查找，和淘汰本来要做的查找同量级；留下的组不进淘汰线程，反而少了写操作。
  - 消息大小：请求多出 `group_sizes`（每个 bucket 4 B）和 `min_idle_ms`，回答多出 `kept_idle_ms`（每个 bucket 8 B）。一次通知最多 1024 个 key（`kEvictChunkKeys`），只涉及几个 bucket。
- **real client**：每个 master 只探测一次，内存命中的路径不变。
- **local engine**：
  - 挑选时每轮最多往后多看 1024 个 bucket（找这一波的边界），在 IO 线程上，约 0.1–0.2 ms，prod 每个 client 约每秒一轮；
  - 留下一个 bucket 是一次 O(1) 的 `MoveTo` 加一次访问数组写；
  - 留下的 bucket 多一次 meta 读和通知，次数受上面"每留下一次都对应一次新访问"的限制。

**正确性**：
- **淘汰语义不变**：留下的组 master 不撤销、engine 不删，和没发过这次通知一样；淘汰的部分走老路径，"先通知、后不可读"（local-engine.md 3.1）不变。
- **切主**：租约随 snapshot 恢复（`lease_timeout` 在 snapshot 里），新 leader 上的租约不会比真实访问新。所以闲置时长只会算长、偏向淘汰，等于退回本地的淘汰顺序，不会因此多留。没有租约记录的按无限闲置算，同样退回本地顺序。
- **时钟**：master 的时钟只用来算闲置时长，engine 的时钟只用来算 D 和放回的分钟，两边的差不进入任何比较。

**engine 接口**（local-engine.md 第 3 节）：`EvictionListener::OnEvictingGroups(items, group_sizes, min_idle, EvictGroupsDone)`，回答里带被留下的组和各自的闲置时长。默认实现调 `OnEvicting`、一组也不留，所以别的 listener 不用改。只有 bucket 实现在 `kLru` 下按组通知。

**指标**：
- **real client**：
  - `mooncake_ssd_evict_if_idle`：gauge，-1 还没探测，0 master 没有新接口，1 有；
  - `mooncake_ssd_if_idle_notices_total`：经新接口发出的通知数，同时计入 `_eviction_notices_total`；
  - `mooncake_ssd_if_idle_kept_groups_total`、`mooncake_ssd_if_idle_kept_keys_total`：master 留下的 bucket 数和 key 数。
- **local engine**：
  - `mooncake_local_engine_evict_kept_buckets_total`、`_evict_kept_bytes_total`：被留下、挪到真实访问时间的 bucket 数和它们的 value 字节；
  - `mooncake_local_engine_evict_kept_reads_total`、`_evict_kept_first_reads_total`（2026-11-25 加）：被留下过的 bucket 之后读出的 value 次数，以及其中每次留下之后每个 value 的第一次读。只计成功的读、仍存活的槽位，本机和别的主机来读都算，promotion 的读也算。
    - 用处：第一次读就是"留下才命中"的读，直接回答留下有没有用。它不等于避免的 miss：留下会让别的 bucket 更早被淘汰。
    - 不持久化：client 重启后从 0 开始，bucket 要再被留下一次才重新计数。实现和代价见 local-engine.md 3.3。
  - `_evict_unconditional_waves_total`：触发兜底的淘汰波数；
  - `_evict_boundary_short_total`：本轮之后 1024 个以内没走到这一波的边界、用走过的最远一个代替的轮次；一波超过约 1000 个 bucket 时（大型集群一波约 1400–1700 个），前面几轮都属于这种情况；
  - `_evict_min_idle_seconds`（gauge）：最近一轮发给 master 的 D。走到边界时，前沿（`_evict_front_age_seconds`）− D 就是这一波剩下要删的那段顺序跨了多久；没走到边界时只是 1024 个 bucket 的跨度。值为 0 混了几种原因：写入等空间、兜底已触发、本轮之后没有可淘汰的 bucket、B 在当前分钟；兜底能从计数器看出来，写入等空间不单独计数；15 s 抓一次时它可能在 D 和 0 之间跳。
  - 验证判据：开关打开后，除了 D = 0 的轮次，被淘汰的 bucket 里闲置最短的 key 的跨层闲置应不小于当时的 D；所以 master 的 `master_disk_evicted_key_idle_seconds` 的 P01 一般不低于这个 gauge。
- **为这件事另加的两个**（2026-11-24 加）：
  - `master_disk_evicted_key_idle_seconds`（master，直方图），配 `master_disk_evicted_keys_no_access_record_total`：
    - 含义：SSD 副本被撤销的每个 key 一个样本，值是从跨层最近访问到撤销的秒数，换算同 `master_mem_evicted_key_idle_seconds`（由租约推出，写入后没读过的按写入结束算）。没有租约记录的 key 不进直方图，计入 `_no_access_record_total`。
    - 在哪里观测：`EvictDiskReplicaImpl` 撤销成功时取值，淘汰线程处理完一个请求时批量 observe；单 key 的 `EvictDiskReplica` 当场 observe。新老接口、1.x 和 2.0 client 的淘汰都覆盖。没撤销的 key（master 没有、不归调用方、被留下）不计。
    - 分桶：直接用 1.x 的 `kSsdEvictedKeyIdleBucketSeconds`，和 `mooncake_ssd_evicted_key_idle_seconds` 相同，可以逐档对比本机盘上看到的闲置和真实闲置。
    - 用处：开关关闭时，它直接量出跨层热度未同步带来的损失，即真实闲置很短、却被 SSD 淘汰的 key；打开后看改善。
    - 代价：每个被撤销的 key 一次换算、一次 observe，在本来就持有的元数据锁内。
  - `mooncake_local_engine_evict_front_age_seconds`（local engine，gauge，`Stats::evict_front_age_s`）：
    - 含义：最近一轮淘汰时，紧挨着本轮的下一个可淘汰 bucket 所在分钟的结束距现在多少秒（`kLru` 按最近访问，`kFifo` 按写入时间）。本轮之后 1024 个以内找不到可淘汰 bucket 的轮次不更新。它不等于 D：D 按这一波的边界取（见上），前沿 ≥ D。
    - 用处：表示本机盘上的淘汰顺序现在能留多久，接替 `mooncake_ssd_evicted_key_idle_min_seconds` 原来的作用（见下）。
    - 第一次找到 B 之前为 -1，不导出；这个值本来就在算，只多导出一个数。
- **已有指标在留下 bucket 之后的语义**（2026-11-24 梳理）：
- **SSD 淘汰的闲置时长要改说明**：涉及 `mooncake_ssd_evicted_key_idle_seconds`、`_idle_max_seconds`、`_idle_min_seconds`、`mooncake_ssd_evicted_keys_never_read_total`，即面板 76、77 用的那组。
    - 原因：每个 key 的最近访问由 engine 记，是本机盘上的读，没读过就是写入时间。bucket 被留下时只改 bucket 的最近访问，不改其中每个 key 的：master 只回答一组里最近的那次，不知道是哪个 key，也不能把一个 key 的内存命中记到同一 bucket 的别的 key 上。
    - 影响：开关打开后，被留下过的 bucket 最终被淘汰时，它的 key 按本机盘上的访问算闲置，可能比跨层的真实闲置长几个小时。直方图因此右移，`_idle_min_seconds` 也不再等于淘汰前沿，看起来像是留存变长了。开关关闭时没有 bucket 被留下，语义和原来一样。
    - 处理：名字、类型、分桶都不变，因为它与 1.x 保持同名，1.x 和 2.0 的序列要按 `le` 相加。说明改为"本机盘上看到的闲置"；`never_read` 改为"没从本机盘读过"，内存命中过的也算。真实闲置看 `master_disk_evicted_key_idle_seconds`，淘汰前沿看 `mooncake_local_engine_evict_front_age_seconds`。
- **只改说明的**：
    - `mooncake_local_engine_evictions_total`（回答 OK 的淘汰通知）：现在也包括 bucket 全部被留下、什么都没淘汰的通知，留下之后多问的轮次也计入。看淘汰了多少，用 `_evicted_values_total`。
    - `mooncake_local_engine_refused_evictions_total`、`mooncake_ssd_eviction_refused_total`：仍然只算通知失败，即连不上 master 或 master 回了错误，整批保留、engine 退避。不包括 master 留下的 bucket，那些计入 `_evict_kept_buckets_total` 和 `_if_idle_kept_groups_total`。说明里写明，避免把"留下"读成"拒绝"。
- **不变**：
    - `mooncake_ssd_eviction_notices_total`：包括经新接口发的通知，其中有全部留下的。
    - `master_evict_disk_replica_requests_total`、`_failures_total`：新接口的请求也计入，探测不计；全部留下的请求也算一次请求。
    - `master_disk_evict_removed_keys_total`、`_not_found_keys_total`、`_not_owned_keys_total`、`_failed_keys_total`、`_queued_keys`：只统计交给淘汰线程的 key，留下的组不在其中。留下的 bucket 里 master 没有的 key，要等这个 bucket 以后被淘汰时才计入 `_not_found_keys_total`。
    - `master_disk_evict_request_latency_ms`：只覆盖淘汰线程上的部分。新接口在 RPC 线程上逐个查 key 的时间不在里面，全部留下的请求也没有样本；一次最多 1024 次只读查找，暂不另加指标。
    - `master_disk_evict_if_idle_least_idle_seconds`：没有 `result` 标签。开关是启动参数，一个 master 进程里的样本要么全是 `kept`，要么全是 `would_keep`。
- **不受影响**：
    - `master_mem_evicted_key_idle_*`：新接口只读查找、不续租约，不会把内存淘汰的闲置算短；
    - `mooncake_ssd_evicted_keys_total`、`mooncake_local_engine_evicted_values_total`、`_unpurged_evicted_keys`：只算真正淘汰的；
    - `access_file_*`：留下的 bucket 只是多一次访问数组的更新；
    - 1.x mc-client 的指标：它们用老接口。

**上线顺序**：
1. 先升级 master。开关默认打开；想先只计数，就传 `--evict_disk_if_idle=false`，这时新 client 虽然用新接口，淘汰结果和老接口一样。
2. 只计数时，看 `would_keep` 的组数、字节和闲置分布。
3. 打开时，看 `kept`、client 的 `evict_kept_*` 和 SSD 命中率。
4. 有问题就传 `--evict_disk_if_idle=false` 重启 master，不用动 client。
5. Simple HA 的两个 master 用同一个设置。滚动升级时旧版本默认关、新版本默认开，主备一切换行为就跟着变；要固定就显式传参。另外 Simple HA 不同步读租约，切换后约一个 D 的时间里 master 不知道切换前的读，几乎留不下 bucket。

**测试**：
- **master**（`master_service_ssd_test.cpp`，已写）：
  - 开关打开时，留下在期望闲置时长内被读过的组，其余淘汰；master 没有的 key、属于别的 client 的 key，都不能让一组留下；
  - 开关关闭时全部淘汰，计入 `would_keep`；
  - 不设开关时按打开处理（`EvictIfIdleKeepsByDefault`）；各层配置默认打开，`false` 能一路传到 `MasterServiceConfig`（`master_service_config_test.cpp`）；
  - `min_idle_ms` 为 0、空请求、组大小对不上、非 `LOCAL_DISK`；
  - 老接口、单 key 接口、新接口撤销的每个 key 各记一个闲置样本，master 没有的、别的 client 的、被留下的不记。
- **local engine**（`bucket_local_engine_test.cpp`，已写）：
  - listener 留下比下一个 bucket 新的 bucket，它挪到那次访问之后，之后照样被淘汰（每一波一轮就删完，边界就是下一个）；`evict_front_age_s`、`evict_min_idle_s` 在第一次淘汰前为 -1；
  - 一波分好几轮时，真实访问在下一个 bucket 和边界之间的 bucket 第一次被问到就删，比边界新的留下、这一波内不再被问到；D 按边界算（`ABucketIsKeptOnlyIfAccessedAfterTheWavesBoundary`）；
  - 边界超出 1024 个时，D 按第 1024 个算，计一次 `evict_boundary_short`，之后几轮走到边界（`TheBoundaryIsLookedForSoFarOnly`）；
  - 写入等空间时、FIFO 时都不留；
  - 一波里留下的达到这一波要删的 2 倍之后不再留；
  - 留下之后的读：只有被留下过的 bucket 的读计入 `evict_kept_reads`，每次留下之后每个 value 的第一次读计入 `evict_kept_first_reads`，重启后从 0 开始（`ReadsOfAKeptBucketCountFromTheKeep`）。
- **real client**（`real_client_data_test.cpp`，已写）：
  - 对 fake master 按组通知、留下一次，master 的记录和盘上一致，导出的 `evict_kept_reads`、`evict_kept_first_reads` 和 engine 的计数一致；
  - 老 master（没有新接口）走老接口，照常淘汰。
- **端到端验证**（2026-11-25，单机端到端验证，开和关各一轮）：一个 master、一个 real client（内存 512 MB，盘 4 GiB，bucket 8 MiB / 16 个 key）。1.x dummy client 以 16 MiB/s 写 512 KiB 的 value，同时每 0.5 s 读一组 32 个 key：只命中内存，本机盘上从没读过。7 分钟后停读 90 s，让这组 key 离开内存，再读一次（只剩 SSD 能命中）并校验内容。
  - 默认（打开）：这组 key 所在的 2 个 bucket 排到淘汰前沿时都被留下，共 4 次。最后一次读 32 个全部读对：30 个从 SSD 读（`evict_kept_first_reads` 为 30），2 个还在内存。
  - `--evict_disk_if_idle=false`：这 2 个 bucket 第一次排到前沿就计入 `would_keep` 并淘汰，最后一次读只读到仍在内存的 1 个。

## 7 升级

**SSD 上的数据丢弃**：2.0 local engine 的盘上格式和 1.x 不同，读不了 1.x 的 bucket 文件。升级时清空 SSD 目录，冷启动后重新填。

**部署成多集群时**：成员集群的 mc-client 都要加 `--root_master_address`、`--root_cluster_id`。漏配不报错，这个集群会悄悄成为孤岛，只表现为命中率下降；发布表之前用工具核对登记的集群齐不齐，发布之后检查各 client 的 `mooncake_master_router_table_version` 不是 0（master-router.md 3.1 的部署顺序）。各集群的 cluster id 不能重复。2026-11-19 起，以下两种配错的成员 client 会拒绝启动：用了 root 的 id；root 参数指向的 etcd 上找不到 root。工具也不给没有 leader 的集群分 vnode（master-router.md 3.1）。

## 8 实施步骤

每一步都能单独跑通、单独验证：

| 步骤 | 内容 | 验证 |
| --- | --- | --- |
| 1 ✅ | master 协议模块（桩函数、线路类型、etcd HTTP 发现）；TE 完成线程；real client 骨架（4 个 IO 线程、8 个 worker）；代 memory engine 注册（6.1）；实例 id（6.3，从第 3 步提前，见下） | 接今天的 master：mount、ping、remount、切主、engine 重启和 real client 重启 |
| 2 ✅ | dummy client 接口（3.1）和内存副本的读写（RDMA、本机 memcpy） | sglang 能跑起来，只用内存层 |
| 3 ✅ | local engine 的磁盘队列（local-engine.md 3.4）；本地盘、offload、淘汰、rescan、promotion、本机 SSD 读（6.2、5.3） | 单机：SSD 读写、命中率和 1.x 相当；重启后 rescan、master 重启后重新注册、淘汰先通知 master。多机命中率放到第 4 步：offload 写的是持有内存副本那台机器的 SSD，一个 key 的 SSD 副本只有约 1/N 在读它的机器上 |
| 4 ✅ | SSD 远程读（3.3）：用 1.x 的推送协议，同时兼容 1.x | 跨机读 SSD，2.0 和 1.x 互读 |
| 5 ✅ | 和 1.x 对比压测 | 吞吐、延迟、CPU、线程数 |

**第 1 步的结果**（2026-11-16）：

- **代码**：`mooncake_store_v2_legacy_master`（`legacy_master/`）、`mooncake_store_v2_real_client`（`real_client/`）、可执行文件 `mooncake_client_v2`（memory engine 用 `--memory_engine_socket` 连独立进程，或 `--memory_size_gb` 编进本进程；后来改成和 1.x 一样的 `--global_segment_size`，见 3.5）。
- **单测 24 个**：协议模块对一个假 master（同一个桩类注册成 coro_rpc 服务，走真实的线路格式）和一个假 etcd；完成线程用两个 TCP 的 TE 实例；保留 key 跨重开；代注册覆盖两种 memory engine 形态、master 要求 remount、master 暂时不可用时重试、master 拒绝、real client 重启（同一个 client_id，segment 保留）、两边都重启（旧 segment 被卸载）、engine 丢失（立即卸载）、经 etcd 切主。开发机重复 20 遍、ASan + UBSan 通过；TSan 下 2.0 代码没有竞态（报告都在 TE 的 TCP 传输和 asio 内部）。
- **对真实的 1.x master**（`mooncake_master` 0.3.14，`43dca9bc`）：
  - real client 先起、engine 后起：mount 成功，master 的 `/get_segments_detail` 能看到；
  - kill -9 real client，2 s 后回来（TTL 5 s 以内）：同一个 client_id，segment 保留，没有误卸；
  - kill -9 real client，9 s 后回来（超过 TTL）：master 已卸载，回来后 remount；
  - kill -9 engine：立即卸载；engine 重启：新 segment 被 mount；
  - SIGTERM engine：经 real client 优雅卸载（宽限 300 ms）。
- **对真实的 etcd（3.4）加两个 1.x master**：经 etcd 的 HTTP 接口读到 leader 并 mount；把 master_view 改指另一个 master 并 kill 原 leader，3.0 s 后新 leader 上有了这个 segment（3 次 ping 失败、重新发现、remount）。第一个 etcd 端点故意写成不可达，也能落到第二个。
- **发现的问题**：TE 只在某个任务的状态被查询时才把它标成完成，而 `freeBatchID` 要所有任务都标成完成才释放。按 batch 查询状态时遇到第一个失败的任务就返回，其余任务没被查询过，这个 batch 就永远释放不了（内存泄漏）。完成线程因此改成逐个任务查询，等所有任务都结束才回调，失败的 batch 也能释放（ASan 发现）。

**第 2 步的结果**（2026-11-16）：

- **代码**：
  - `dummy/wire.h`：1.x `RealClient` 的同名桩类，sglang 用到的 14 个 RPC；`legacy_master/wire_types.h`：put / get 用到的 1.x 线路类型。
  - `ShmRegistry` + `IpcServer`：dummy client 经抽象 unix socket（`@mooncake_client_<port>.sock`，1.x 的命名）交来的共享内存，映射后注册到 TE；dummy client 的地址经它换算成本进程地址；60 s 没有心跳的 dummy client 回收它的内存（同 1.x）。映射和 TE 注销都在 IPC 线程上做，不占 IO 线程。
  - `DataPath`：put 按 1.x 的流程（`BatchPutStart`、传输、`BatchPutEnd` 或失败时 `BatchPutRevoke`，已存在算成功，config 带上 `host_id`），get 按 1.x 的选副本规则（本机优先，再取第一个远端内存副本）、缓冲区不够时报 `INVALID_PARAMS`、读完超过租约报 `LEASE_EXPIRED`。副本在本机 memory engine 上时在 worker 上 memcpy，按字节数分给多个 worker 并行；其余经 TE，和本机拷贝同时进行。每个 IO 线程一条到 master 的连接，调用在连接上流水线发送，跟随 session 切主。
  - 线程：dummy client 的 RPC server 用 4 个线程，它们就是 IO 线程；不再另起一组。
  - memory engine 注销或丢失时，先停止本机拷贝、等在途的拷贝做完，再让 engine 释放内存（`LocalSegment` 视图）。
- **单测 37 个**（新增 13 个数据路径用例：本机拷贝、经 TE、传输失败撤销 put、已存在、各种 miss 和错误参数、租约过期、多段 buffer、put 字节 + 经 local buffer 读、exist 和 remove_all、注销共享内存、dummy client 超时回收与心跳保活、engine 丢失时等本机拷贝）。开发机重复 10 遍、ASan + UBSan 通过；TSan 下 2.0 代码没有竞态。
- **对真实的 1.x dummy client**（1.x 的 Python 绑定，和 sglang 用的同一个）和 1.x master，开发机 TCP：sglang 用到的 12 个 Python 接口全部跑通，数据逐字节核对一致；两个 real client（各带 memory engine）之间一边 put 一边 get，200 个 420 KB 全对，本机拷贝和 TE 各约一半。
- **双机 200G RoCE 验证**（1.x master 在 Host A，两台各一个 16 GiB memory engine 和 2.0 real client，1.x dummy client 在 Host A put、Host B get，420 KB、64 个一批）：
  - 正确性：put 16000 个、get 24000 个，全对。
  - 吞吐：1 个 dummy client 时 put 3.1 / get 6.0 GiB/s（一次只有一批在途，瓶颈在单个 Python 进程）；4 个时 13.1 / 19.7 GiB/s；8 个时 27.0 / 28.2 GiB/s（约一半副本在本机，走 memcpy，所以超过单条 200G 链路）。
  - 停止：SIGTERM engine 时经 real client 优雅卸载（宽限 300 ms）。
- **和 1.x 的行为差异（有意）**：hot cache 不做，dummy client 请求 hot cache 的 fd 时回失败，它照常工作（1.x 没开 hot cache 时也是这样）；put 的值不在共享内存里时（`put_dummy_helper`，sglang 只在预热时用），临时把它注册到 TE 再传输，1.x 是先拷进 real client 自己的缓冲区。
- **1.x 的语义提醒**：1.x master 的 `RemoveAll` 不带 force 时只删租约已到期的对象，刚读过的 key 不会被删（2.0 原样转发）。

**第 3 步的结果**（2026-11-16）：

- **代码**：
  - local engine：磁盘队列（`IoScheduler`，3 级加权公平队列，在途读写限量），`SubmitPut`/`SubmitGet` 带优先级，按优先级的指标（local-engine.md 3.4）。
  - `DiskTier`（`real_client/disk_tier.h`）：注册本地盘、心跳（offload、`PollRemoveAll`、promotion）、淘汰通知、rescan（6.2）。master 协议模块加了磁盘层的 11 个 RPC 和 4 个线路类型，和两个 prod 版本一致。
  - `DataPath`：本机 SSD 副本的读（5.3），多段 buffer 或不对齐时经暂存区；promotion 写到别的机器时经 TE。
  - 淘汰和登记的顺序：一个 key 的 `NotifyOffloadSuccess`（offload 或 rescan）还没回来时，它的淘汰通知等登记完成后再发给 master，不然 master 会留着盘上已经没有的副本。淘汰本身不等，避免和等空间的写互相卡住。
  - "上次 rescan 是否完整"记在保留 key 里；real client 重启时 master 还留着注册（`ReportSsdCapacity` 探测）且上次完整，就跳过 rescan，同 1.x。
- **第 2 步的一个问题，这次修了**：master 在同一个地址重启后，每个 IO 线程到 master 的连接还标着"已连接"，第一个请求失败（e2e 里一批 64 个 get 回 `RPC_FAIL`）。现在 session 重新找过 master（`reconnects` 变了）时，数据路径和磁盘层的连接都重连。新增单测，去掉修复时这个单测失败。
- **单测**：local engine 127 个（1 个按环境跳过；新增调度器 9 个：按权重分配、按字节而非个数、空闲后回来不独占、读按字节和个数限量、写单独限量、超过上限的单个 IO 照样放行、队首放不下只挡自己的队列、`Close` 时放开；引擎 2 个）；real client 51 个（新增磁盘层 13 个：注册和容量、offload 后从本机盘读回、多段 buffer、盘上已删的 key 读成 miss、淘汰先通知、通知被拒时不删、master 丢了注册后 rescan、重启跳过或不跳过 rescan、RemoveAll、promotion 到本机和到别的机器、promotion 失败释放 master 的名额；同地址重启 1 个）。开发机重复 10 遍、ASan + UBSan 通过；TSan 下 2.0 代码没有竞态（23 个报告都在 glog 的时区代码和 TE 里）。
- **对真实的 1.x master 和 1.x dummy client**（开发机，TCP；master `--enable_offload --promotion_on_hit --promotion_admission_threshold=1`，memory engine 1 GiB，SSD 1 GiB 和 2 GiB 各跑一遍，420 KB 的值 4000 个，分两轮写）：
  - offload：2340 个全部写到盘上，0 个失败；
  - SSD 1 GiB 时触发盘上淘汰：一次通知 500 个 key，master 接受，内存和盘上都淘汰了的 133 个读成 miss；
  - real client 重启（master TTL 以内）：master 保留注册，跳过 rescan；
  - master 重启：master 丢了全部元数据，real client 重新注册本地盘、rescan 登记 1840 个（盘上剩下的全部），之后 1840 个全部从本机盘读到；promotion 18 次（master 每次心跳只给 1 个）；
  - 每一轮 get 都逐字节核对：读到的值没有一个错，没有 miss 以外的错误。
- **1.x 的行为提醒**：写入快过 offload（心跳 1 s）时，master 不能淘汰还在等 offload 的内存副本，后面的 put 失败（`NO_AVAILABLE_HANDLE`），1.x 也是这样。
- **还没做**：命中率和 1.x 的对比放到第 5 步的压测里；跨机读 SSD 是第 4 步。

**第 4 步的结果**（2026-11-17）：

- **代码**：
  - `RemoteReadService`（`real_client/remote_read.h`）：主人一侧，推送、fence、拉取、释放、能力位，挂在 `--port` 的 RPC server 上；中转缓冲区 `StagingPool`（注册到 TE 和 local engine，先到先得，大请求不被饿死）。
  - `DataPath`：读方一侧，按主人分组、各主人同时、和其他来源同时；能推送就推送，否则拉取；结果不明先 fence；连不上的主人快速失败。
  - `dummy/wire.h` 加了 1.x offload RPC server 的 6 个 RPC，`wire_types.h` 加了 7 个线路类型，和两个 prod 版本一致。
  - 本地盘的 endpoint 原来对 127.0.0.1 这类回环地址会变成 `:port`（`HostIdOf` 去掉了它），已改。
- **单测**：real client 59 个（新增 8 个：推送、主人已没有这个 key 时读成 miss、拉取、能力位、1.x 读方那样直接调 RPC 拉取再释放、拉取不释放 5 s 后回收、fence 过的推送不会再写、请求不合法时拒绝且缓冲区不漏）。开发机重复 3 遍、ASan 通过；TSan 下 2.0 代码没有竞态。
- **双机 200G RoCE + NVMe RAID0 验证**：Host A 上运行 1.x master 和数据持有方，Host B 上运行读方，各 1 GiB 内存，12000 个 420 KB 的值在 Host A 上分 10 轮写入，内存放不下的 offload 到盘上；Host B 把 12000 个全部读两遍，逐个核对首尾 16 字节。
  - **所有组合数据都正确**（0 个错）：2.0 读 2.0（推送、拉取）、1.x 读 1.x（拉取，即 prod 默认；推送）、2.0 读 1.x（推送）、1.x 读 2.0（拉取、推送）。
- **写入限速相同（200 MB/s）时的对比**：

    | | 写入成功 | 读到 | 跨机读吞吐 | 一批 64 个的 p50 / p99 | 读方 real client 线程数 |
    | --- | --- | --- | --- | --- | --- |
    | 1.x 读 1.x（推送） | 12000 | 12000 | 1.12 / 1.17 GiB/s | 21 / 26 ms | 348 |
    | 2.0 读 2.0（推送） | 12000 | 12000 | 3.19 / 3.45 GiB/s | 6.5 / 9.3–14 ms | 33 |

    读里约一半在 Host B 自己的盘或内存上，另一半跨机读 Host A 的盘。
- **不限速时**：同一个写入脚本，2.0 的写入比 1.x 快约 2.3 倍（每轮约 1.0 s 对 2.3 s），超过了 master 每秒一次的内存淘汰，更多的 put 因内存满失败（`-200`，2.0 约 1700–2200 个、1.x 约 450 个）。失败的都是 master 的 `BatchPutStart`，master 日志显示两者淘汰时被挡住的对象数一样（租约中约 3600、等 offload 约 1000）。限速到相同速率后两者都 0 失败。所以这是更快的写入撞上 master 的淘汰节奏，不是命中率下降；prod 的写入速率由 sglang 决定，到时看 `put_failures`。
- **拉取和推送**：2.0 读 2.0 时推送 3.4–3.5 GiB/s，拉取 3.0–3.2 GiB/s；推送少一次 RPC、主人不用等读方释放缓冲区。
- **和 1.x 的差异（有意）**：fence 连续 60 s 得不到回答就放弃，1.x 一直等（后来改成推送发出后 6 s，见第 9 节第 8 条）；1.x 用单独的 offload RPC 端口，2.0 复用 `--port`（读方只用 master 给的 endpoint，没有区别）。

**第 5 步的结果**（2026-11-17，和 1.x 对比；同一天先跑过一版不公平的，见本节末尾）：

**环境**：
- 机器：双机 Host A / Host B，200G RoCE（约 23 GiB/s）。
- 构建：1.x 的 master 和 `mooncake_client` 都是 0.3.14 `b8abf7db`。1.x 用 prod 的配置：`--threads=80`、`MOONCAKE_BLOCK_IO_THREADS=80`、`MOONCAKE_OFFLOAD_IO_THREADS=64`、`MOONCAKE_OFFLOAD_COPY_THREADS=8`、打开本机 SSD 流水读、关闭跨机流水读，其余用默认值。2.0 用默认值。
- 客户端：sglang 加载的那个 1.x Python 绑定（dummy client），值 420 KB，64 个一批。
- 脚本：`mooncake-store-v2/bench/real_client/`，用法和前提见那里的 README。
- 副本位置：所有值都用 `preferred_segments` 指定放在哪台机器，远端读和本机读分开测；每次写完都对照 master 的 `segment_allocated_bytes` 核对放置。默认随机放置时，两台机器上有一半是本机副本，而 prod 有 20 到 30 台，几乎都是远端读。
- 电源设置：两台都是 `intel_pstate`/`powersave`，开着 C6。线程在两次请求之间睡下去，再醒来就慢。每组跑两遍：一遍用默认设置（QOS=0），一遍在发起请求的那台机器上禁止深度休眠（QOS=1）。prod 的电源设置还没核对。
- 核对：每个值都检查内容；下面所有组都是 0 个数据错、0 个失败。

**内存层**：Host A 上跑 master 和所有客户端进程，Host B 只出内存（RDMA 不用它的 CPU）。远端读写指 Host A 读写 Host B 的段，本机读写指读写自己的段。表中的数字是 GiB/s，格式为 QOS=0 / QOS=1，每格是两遍的平均。

| 并发 | get 远端 1.x | get 远端 2.0 | get 本机 1.x | get 本机 2.0 | put 远端 1.x | put 远端 2.0 |
| --- | --- | --- | --- | --- | --- | --- |
| 1 | 2.5 / 4.5 | 8.0 / 9.9 | 2.4 / 4.6 | 8.2 / 12 | 1.9 / 3.2 | 4.1 / 4.8 |
| 4 | 9.5 / 13 | 18 / 19 | 8.8 / 13 | 29 / 23 | 7.7 / 11 | 15 / 19 |
| 8 | 16 / 18 | 18 / 18 | 16 / 17 | 22–36 | 13 / 17 | 18 / 19 |
| 16、32 | 18 / 18 | 18 / 18 | 17 / 17 | 22–35 | 18 / 18 | 19 / 18 |

- **到 8 个并发以上，远端读写两边一样**：都卡在网卡上，约 18 GiB/s。
- **差距在低并发**：1 个进程时，一批 64 个的 p50 是 10.5 ms 对 3.2 ms（QOS=1 时 5.5 ms 对 2.5 ms）。1.x 对电源设置敏感得多，因为它每批要经过更多次线程交接。例如 master 处理一次 64 个 key 的 `BatchGetReplicaList`，1.x 负载下平均 1.37 ms，2.0 负载下是 0.43 ms（用 bpftrace 量的 master 函数耗时），master 是同一个。
- **本机副本**：用 RDMA 时 1.x 默认不做本机拷贝（`MC_STORE_MEMCPY` 没设），本机读走网卡回环，所以上限和远端读一样，约 17 GiB/s。设 `MC_STORE_MEMCPY=1` 反而更慢，只有 1.8–6.6 GiB/s，32 个并发时 p50 超过 130 ms，因为 1.x 只有 1 个 memcpy 线程。所以上表用的是 1.x 的默认值，这是它最好的成绩。2.0 用 8 个 worker 拷贝，不经过网卡，吞吐在 22–23 和 34–36 GiB/s 两档之间跳，原因还没查。prod 的 `MC_STORE_MEMCPY` 还没核对。
- **CPU**：读方 real client 每读 1 GiB 花的 CPU，1.x 是 0.5–2.5 s，随并发升高；2.0 是 0.23–0.6 s，基本不变。到 32 个并发、吞吐相同时，1.x 是 2.0 的 7 倍。
- **线程和内存**：1.x 有 171–252 个线程，RSS 约 19 GiB（含进程内的 16 GiB 段）。2.0 有 31–48 个线程，段在 memory engine 进程里。

**SSD 层**：
- 写入：Host A 跑 master 并做持有方，只有它有 1 GiB 内存段。15000 个值以 50 MB/s 写进去，大部分 offload 后被淘汰出内存。
- 读取：Host B 等写完才启动，所以它的内存和盘上都没有这些值。每个并发档读一组没读过的 3000 个，读之前 Host B 重启一次，原因见下面的发现 2。最后 Host A 用 4 个进程读自己盘上的另一组。
- 写入速率：200 MB/s 和 100 MB/s 时，1.x 和 2.0 都会有 11–16% 的 put 返回 `-200`。只有一个 1 GiB 的段，master 每秒一次的淘汰跟不上。所以降到 50 MB/s，两边都是 0 失败。

| | 读方 1.x，主人 1.x（prod：拉取） | 读方 2.0，主人 2.0（推送） | 读方 2.0，主人 1.x（推送） |
| --- | --- | --- | --- |
| 跨机 1 个进程 | 1.1 / 1.4 GiB/s，p50 21 / 17 ms | 2.7 / 4.4 GiB/s，p50 8.9 / 5.3 ms | 1.6 GiB/s，p50 15 ms |
| 跨机 4 个进程 | 4.2 / 5.0 GiB/s | 8.2 / 10.8 GiB/s | 5.8 GiB/s |
| 跨机 8 个进程 | 7.8 / 7.3 GiB/s，p50 19 ms | 10.2 / 11.8 GiB/s，p50 15 ms | 7.5 GiB/s |
| 主人读本机盘，4 个进程 | 5.4 / 7.0 GiB/s | 11.3 / 14.6 GiB/s | — |
| 读方 CPU（每 GiB） | 0.9–2.5 s | 0.12–0.48 s | 0.13–0.15 s |
| 主人 CPU（每档） | 0.35–0.57 s | 0.58–1.38 s | 0.96–2.11 s |

（只有一组数的是 QOS=0。每个进程的第一批要建连接，两边都是 26–80 ms，其余各批的 p99：1.x 17–33 ms，2.0 6–18 ms。）

- **SSD 层 2.0 在各并发下都更快**：跨机读快 1.3–3 倍，读本机盘快 2 倍。
- **读方和主人各占一部分**：读 1.x 主人时，只把读方换成 2.0，低并发就快 1.4 倍，读方的 CPU 降到 1/10；到 8 个并发和 1.x 读 1.x 一样，瓶颈在 1.x 主人。
- **推送的 CPU 花在主人上**：主人要做 RDMA 写，所以 2.0 主人的 CPU 比 1.x 主人（拉取）多，但加上读方，总的 CPU 少得多。

**这次压测发现的问题**：
1. **推送到已经退出的 dummy client 的缓冲区，会卡约 1 s**。一个 dummy client 退出后，新进程注册的缓冲区可能落在读方的同一个虚拟地址上。主人的 TE 还拿着旧的 rkey，RDMA 写报 access violation，要重建连接再重试，约 1 s。p99 因此到了 1.0–1.1 s，没有读失败，也没有数据错。prod 的 sglang 进程长期运行，这种情况很少，但重启时会碰到。1.x 用流水读推送时也一样，prod 用的是拉取，所以没碰到。还没修，记入第 9 节。（2026-11-17 起推送不再让 TE 重试，这个问题变成了读失败，见第 9 节第 6 条。）
2. **段名不对时，`preferred_segments` 不报错**，master 随便找一个段放。1.x 的段名是 `<ip>:<TE 端口>`，2.0 的是 `--host`。脚本里每次写完都对照 master 核对放置，原因就在这里。

**同一天先跑的那一版（已作废）**：
- 1.x 用的是 `--threads=4`。
- 副本随机放，一半在本机。2.0 本机走 memcpy，1.x 本机走网卡回环，所以"8 个并发 2.0 33 GiB/s 对 1.x 13 GiB/s"里，大部分是这个差别。
- SSD 层的读里有一半来自读方自己的内存或盘。
- 那一版的结论"全面领先、内存层 get 高 2.5–5 倍"不成立。

**结论**：
- **吞吐**：内存层到 8 个并发以上，两边都卡在网卡上，一样快；2.0 的优势在低并发，1 个进程时快 2–3 倍，4 个时快 1.4–2 倍。本机副本 2.0 快 1.3–3 倍。SSD 层 2.0 在各并发下快 1.3–3 倍。
- **延迟**：每批的延迟低一半到三分之二，对电源设置也不敏感。prod 的预取每个 rank 只有 8 个并发，单次请求的延迟比吞吐更重要。
- **资源**：线程从 171–319 个降到 31–48 个；吞吐相同时，读方的 CPU 少 2–10 倍。
- **命中率**：写入速率相同的时候两边一样，都是 100%。

**没有覆盖的**：真实 sglang 的流量（这里每个进程一次只有一批在途），多于两台机器，不同生产 NVMe 盘型和电源设置，长时间运行。

**故障场景复现**（2026-11-17，单机验证）：把 1.x 稳定性修复针对的几个 prod 事故场景，在 2.0 上重演一遍。
- **环境**：1.x master（`43dca9bc`，已带 `d8fa425a` 的 master 侧修复），2 到 3 个 2.0 实例（memory engine 加 real client，`b38685b2`）。
- **流量**：故障期间，1.x dummy client 每 50 ms 读或写一批，每次调用都记下来。
- **脚本**：`mooncake-store-v2/bench/real_client/fault/`。

| 场景（1.x 的修复） | 做法 | 结果 |
| --- | --- | --- |
| A 注册大块共享内存（`d4502227`） | 4 个 dummy 同时向一个 real client 注册 96 GiB | 4 个全部成功，在 IPC 线程上排队，依次 6.9、11.7、19.9、27.7 s（单个约 7–8 s；1.x 在 prod 上单个 28–37 s）。注册完逐个核对整块区域上的值，之后 120 s 每秒读一次，0 失败，没有 dummy 被过期。期间另一个实例和本实例 probe 的 p99 都约 5 ms |
| B master 卡住（`978d09d1`、`5ebfc39b`） | SIGSTOP master 30 s，再 120 s（超过 dummy 的 60 s TTL），8 个 dummy 持续读写 | 不经过 master 的调用照常：卡住期间新起的 dummy 注册 1 GiB 只用 0.1 s，ping 正常，**没有一个映射被回收**。要经过 master 的调用，第一批等满 10 s 回 `RPC_TIMEOUT`，3 次 ping 失败后 session 判定 master 丢了，之后立即回 `RPC_FAIL`，不再占住线程。恢复后 0.2 s（30 s 那次）或 1.4 s（120 s 那次）读写恢复，之后 0 失败 |
| C 重启有大量 SSD key 的 client（`d8fa425a`） | master `--client_ttl=10`，3 个实例各 300 万个 16 KiB 的 key 在盘上。C1：kill -9 一个，25 s 后重启；C2：kill -9 全部 3 个，同时重启 | 进程 2 s 内起来，内存段原样挂回（memory engine 没退，段 id 不变）。master 只过期被 kill 的 client，其余实例 0 次 ping 失败、probe 0 失败。盘上的 key 在后台重新注册，C1 115 s，C2 3 个并发 94 s（按 2 万个一批之后：单个 43 s，3 个并发 95 s，见下面问题 2），期间 ping 不断，读命中率从 0 逐步升到 100%。C2 里重新挂盘晚了 63 s：master 清理 3 个过期 client 的 900 万个副本用了 77 s（`cleanup_ms=77266`），这期间 `MountLocalDiskSegment` 一直回 `UNAVAILABLE_IN_CURRENT_STATUS`，1.x client 也一样 |
| C3 TTL 内重启（`937f1718` 等，client_id 复用） | master `--client_ttl=300`（prod 的值），盘都注册完以后，kill -9 一个、SIGTERM 一个，停约 5 s 后重启 | 两个都沿用了上一个进程的 client id，master 保留着盘的注册（`the master kept this disk's registration`），**不重新注册**（`rescans_total` 为 0），master 没有过期任何 client。另一台读这两块盘的 key：停机的约 7 s 里有 4 批失败（`-1010`、`-900`），重启后 6 s 内恢复到 100% |
| D NUMA 自动均衡（`2fe8c179`） | 测试机开启 `numa_balancing`，上面这些场景都在它下面跑 | memory engine 的 64 个 memfd 段在两个进程里都是 `bind:0` / `bind:1`，页全在各自的节点上，没有迁移 |

C 里重启后内存副本读成 `-704`：TTL 只有 10 s，master 过期 client 时把它的内存副本元数据也删了，是 master 的行为。prod 的 TTL 是 300 s，碰不到。

**两种形态各跑一遍**（2026-11-17，`run_all.sh`，memory engine 同进程和独立进程，各自搭一套环境）：

| 场景 | 同进程 | 独立进程 |
| --- | --- | --- |
| A | 4 个 96 GiB 都成功（8.1–30.0 s），值全对；注销时卡约 1 s，4 次 | 同左（8.3–33.4 s） |
| B | 和上面一样：先超时一次再快速失败，映射没被回收，新 dummy 注册 0.1 s | 同左 |
| C1 | 被 kill 的实例连同内存一起没了：别的实例放在它段里的 key 读成 `-800`，直到 master 清理完（41 s），之后是 miss | 内存还在，别的实例不受影响；但有一批推送读正好在读被 kill 的实例的盘，fence 等到它重启才结束（26 s），见下面问题 3 |
| C2 | 3 个并发重新注册 77–92 s | 84–98 s |
| C3 | 不重新注册，master 没过期任何 client | 同左 |
| D | 64 段都在绑定的节点上 | 同左 |

两种形态的差别和预期一致：同进程时 real client 重启，内存跟着丢（和 1.x 一样）；独立进程时内存还在。

**发现的问题**：
1. **注销大块 dummy 内存时，同一个 real client 上的 RDMA 读写卡约 1 s**（不修，记入第 9 节第 7 条）：场景 A 里每个 96 GiB 的 dummy 退出时，经 TE 的调用都卡了约 1 s，4 次退出对应 4 次。原因在 TE，`RdmaContext::unregisterMemoryRegion` 在 `memory_regions_lock_` 的写锁里调 `ibv_dereg_mr`，而注册是在锁外调 `ibv_reg_mr`。1.x 用的是同一个 TE，prod 上 prefill 重启注销 host pool 时也会这样。
2. **重新注册盘上的 key 比 1.x 慢**（已改）：原来每拿到 local engine 的一小批（1024 个）就调一次 `NotifyOffloadSuccess`，之后还 sleep 10 ms。300 万个 key 一共约 2900 次调用，每次约 17 ms。1.x 攒够 2 万个才调一次，也是每 2 万个 sleep 一次。现在和 1.x 一样：攒满 `rescan_batch_keys`（2 万个）再调，每次约 0.6 s；单个实例 300 万个 key 从 115 s 降到 43 s。3 个实例并发时还是约 95 s，瓶颈在 master。
3. **对端在推送途中崩溃，读方的一批读要等它回来或 60 s**（已改，第 9 节第 8 条）：读方不知道对端写到了哪里，要等 fence 确认它不会再写才能把缓冲区还给 dummy。对端断网或掉电时也一样，而且推送 RPC 本身先要等满 60 s，每批最长约 120 s；没有按对端熔断，master 过期它之前（prod 300 s）每一批都重来。改法见第 9 节第 8 条。
4. **对端刚崩溃时 SIGTERM 退不出去**（已随第 9 节第 8 条修掉）：C3 两种形态里，被 SIGTERM 的实例都在打出 data path 的统计之后卡住，30 s 后被 SIGKILL；没有对端出事时 SIGTERM 正常退出。
- **复现**：`fault/repro_term.sh`。实例 1 连续推送读实例 0 的盘时，kill -9 实例 0，同时 SIGTERM 实例 1。`a79c36ab` 过了 60 s 还没退出，被 SIGKILL；`8e4e0966` 三次分别在 8.7、9.98、10.9 s 退出。
   - **原因**（gdb 抓的栈）：主线程停在 `RealClient::Stop` → `coro_rpc_server::stop` → `io_context_pool::stop(force=false)`。这个 stop 关掉连接以后，要等 server 线程池上的协程都跑完。dummy 的 Get 协程就跑在这个池子上，它推送给死掉的对端后进了 fence，原来要 60 s 才放弃。
- **修复**：改成发出后 6 s 释放（第 9 节第 8 条第 3 步）以后，退出不再取决于对端。剩下的时间在退出时自己释放内存：宽限 2 s，然后是 TE 注销 16 GiB 和 munmap（4 s、6 s 抓的栈都停在这里）。比没有读时的 4 s 多出的那部分没有细查，可能是 TE 注销要等在途传输放开 MR 表的锁（第 9 节第 7 条）。

5. **对端掉电或断网后，读它内存副本的每一批都要等约 1 s**（不修，记入第 9 节第 9 条）：场景 F（两台机器）里，读方读对端内存副本的首批约 5.6 s，之后每批 1.00 s，熔断期间也不例外；读它盘的批次在熔断期间立即失败。原因在 TE，见第 9 节第 9 条。

**没有覆盖的**：除场景 F 外，master、实例和 dummy 都在一台机器上；prod 的规模（单个 client 盘上千万个 key，master 上亿个），真实 sglang 的流量。

## 9 待定问题

1. **`OnLost` 之后什么时候解除映射**（memory-engine.md §8 第 7 条）：现在 `OnLost` 返回后连接就解除映射，要求 real client 在回调里同步停掉所有还在用这块内存的拷贝。可以改成等在途的访问排空后再解除映射。
2. **首次 mount 失败**：master 暂时不可用时，real client 自己重试，只在不可重试的错误上回失败；否则 memory engine 的 `Open` 失败、进程退出，重新分配要十几秒。另外，现在启动时一直重试 mount，而 SIGTERM 在启动前就已屏蔽、启动完才开始等信号，所以 master 不可达时进程停不下来，k8s 只能等宽限期后 SIGKILL（2026-11-17 发现）。
3. ~~**prod 的 etcd 是否开了 HTTP 接口**~~：已确认（2026-11-17，生产集群核实）：etcd 3.6.1，HTTP gateway 开着，明文、无认证，`POST /v3/kv/range` 能读到 master_view。etcd 的域名只能用 pod 里的 DNS 解析，所以 2.0 要部署在 pod 里。
4. **重启后读到新内存**（memory-engine.md §8 第 5 条）：memory engine 重启后新的 MR 可能落在相同的虚拟地址上，持有旧副本地址的读者可能读到新进程的内存。可选防护：TE 段描述带 segment id 并核对，或每次启动随机基址。
5. ~~**metrics**~~：已做，见第 10 节。
6. **推送时目标缓冲区已换了 rkey**（第 5 步发现的问题 1；2026-11-18 在自测环境定向复现，机制已确认）：
- **机制**：主人的 TE 按目标地址查它缓存的读方段描述，地址在缓存里就直接用缓存的 rkey，不在才强制刷新。读方释放一个 dummy client 的映射后，下一个 dummy client 同样大小的映射总落在同一个虚拟地址上（复现时连续 25 个都是）。新 MR 的 rkey 多数时候也和原来一样：这块网卡的 rkey 低 8 位恒为 0，就是 mkey 编号，注销后常被下一次注册拿回去，这时旧缓存碰巧仍然对。编号错开时（24 轮里 4 轮），主人用旧 rkey 写，读方报 access violation。
- **出错后不会自愈**：推送不让 TE 重试（第 8 条），也就没有重试时的强制刷新，主人的缓存一直是第一次推送时取到的那份，以后编号每错开一次就再错一次。第 5 步时推送还让 TE 重试，重试会刷新，所以当时只卡约 1 s、读不失败；现在是这一批读失败。
- **后果比一次写失败大**：RC 的 QP 两端一起进入错误状态，这对网卡之间两个方向的传输都失败，直到 TE 重建连接。推送失败后的拉取走的也是这条 QP，同样失败，这一批读方要的 key 全部 `TRANSFER_FAIL`。主人这时如果正在读读方的内存，内存租约（第 8 条第 4 款）还会把健康的读方判为不可达 10 s（master-router.md 第 7 节两套集群实测时就是这样）。读方当场检测到违规，主人那边有时立刻收到 `remote access error`，有时约 4 s 后才报 `transport retry counter exceeded`，这一批因此卡约 5 s。
- **影响面**：读方的 dummy client 重启后，主人往新的 dummy client 推送时才会碰到，和单集群还是多集群无关。prod 的 sglang 进程长期运行，1.x 用的是拉取，所以 prod 没碰到。
- **已改（2026-11-18）**：在 real client 里修，不改 TE。
     - 读方：`ShmRegistry` 每在 TE 注册一个 dummy client 的段就加 1。推送改用 v3（能力位第 2 位），带上这个计数，以及本进程启动时取的 128 位随机数（incarnation），用来区分读方重启前后的计数。
     - 主人：按读方的 TE 地址，记下上次取它段描述时对应的版本。incarnation 变了，或者计数比记下的大，就先重新取一次段描述再写：在 worker 线程上调 `getSegmentDescByID(handle, /*force_update=*/true)`，和 TE 自己在地址查不到时的做法一样。取不到时这次推送返回 `TRANSFER_FAIL`，不写，读方改为拉取。每个读方第一次推送时也会取一次。
     - 没用 TE 的 `syncSegmentCache`：它失败也返回 0，而且每次都把整份段描述打进日志。
     - 推送请求直接带 rkey 的方案要改 TE 的接口，没有采用。
     - 指标：主人 `mooncake_remote_ssd_serve_refreshes_total`。
     - 单测：注册新段后主人刷新一次，没有新段时不刷新；incarnation 变了时刷新；v2 的推送不刷新；取不到段描述时不写、推送失败。单测里 TE 走 TCP，rkey 不起作用，真正的效果要在测试台上看。
     - 测试台（2026-11-18，`6cefac5b`，复现方法同下）：24 轮全部读对，B 刷新 24 次（每个新 dummy 一次），没有 access violation。其中第 3、4 轮 4 MiB 缓冲区的 rkey 是 `0x189000`，其余各轮是 `0x188f00`；按旧代码，B 会用第 1 轮缓存的 `0x188f00` 写，这两轮会失败。
- **复现方法**：两台机器各起一个全家桶 client，B 写入后重启（内存清空，数据只在盘上），A 每轮起一个新的 dummy client 读 B 盘上的 key。A 上每 100 ms 记一次 `rdma res show mr dev <网卡>` 和 real client 的 `/proc/<pid>/maps`（`rdma` 输出的 `pid` 是注册线程的 tid，不是进程号），和 B 失败日志里的 `dest_rkey` 对照。
7. **注销大块内存时 TE 的锁**（故障场景的问题 1）：`ibv_dereg_mr` 移到 `memory_regions_lock_` 外面，在锁里只把 MR 从表里摘掉。这是 TE 的改动，1.x 也受益；暂不改，先接受（2026-11-17 定），待后续在 TE 侧跟进。
8. **对端失联时快速失败**（故障场景的问题 3，2026-11-17 定并实现）：一个 client 掉电、断网或崩溃后，别的 client 读它的盘不再每批卡到超时（推送原来最长约 120 s），master 过期它之前（prod 300 s）也不再每批都重来。推送和拉取用同一套：
   1. **按对端熔断，熔断就是一个租约**（2026-11-18 改为后台续约，原来是到期后由第一个读去探测）：连不上、调用超时、判活不答，就判定不可达，租约 10 s（`peer_down_for`），期间涉及它的读一律立即失败，按读失败返回（计入 get 失败，不算 miss），读本身不再去探测。同时起一个后台协程，每 2 s（`peer_probe_every`）发一次空探测（`get_offload_capabilities`，新连接，1 s 超时，不占任何缓冲区）：不通就把租约续到"现在 + 10 s"，通了立即解除。后台协程起不来时（real client 正在停止），退回原来的做法：租约到期后第一个读先探测。内存副本的租约见第 4 条。
   2. **快速判活**：推送和拉取发出 2 s 还没回答，就每 2 s 在同一条连接上用 1 s 超时探测一次；不答就判定不可达，关掉连接，这次读随之失败。
   3. **推送的写入有截止时间**，替代原来"fence 60 s 没回答就放弃"：
      - 对端（2.0）：收到推送 3 s（`kPushWriteDeadline`）还没开始写的组不再读盘、不再写，回 `LEASE_EXPIRED`；推送的 RDMA 写不让 TE 重试，开始了的写 2 s（`kPushWriteBound`）内结束。用能力位第 1 位（`kOffloadCapabilityPushDeadline`）声明，1.x 只认第 0 位，不受影响。
      - 读方：只对声明了这一位的对端推送，对 1.x 的对端拉取（1.x 的推送没有截止时间）。推送的超时和 fence 都以发出后 6 s（`kPushReleaseAfter`，3 + 2 + 余量 1）为限：到了就把缓冲区还给 dummy，不管对端答没答。对端因为太忙错过截止时间的，不退回拉取。
      - 遗留风险：TE 握手交换的读超时写死 60 s（`transfer_metadata_plugin.cpp`），连接刚建好、握手中途断网这种双重故障下，写可能晚于截止时间；要改 TE，暂不改，待后续在 TE 侧跟进。
   4. **内存副本也按对端熔断**（2026-11-18 新增）：原来只靠 TE 的 conn pause，掉电或断网期间每批仍要约 1 s（第 9 条），prod 的 1.x 没设那两个变量，每批约 5 s。现在 real client 这一层也有租约，做在 TE 之外：
      - **按 memory engine 的 TE 地址记**（副本描述里的 `transport_endpoint_`，没有 client_id），和读盘的租约分开两张表：独立进程形态下 real client 挂了，memory engine 照样能被远端读写（memory-engine.md 4.4），只断 TCP 时 RDMA 也照样通（下面 scen_g），所以 real client 的 RPC 不通不代表内存读不了。
- **什么时候熔断**：一次 get 里发往这个地址的 TE 读全部失败；TE 握手（`openSegment`）失败；或者这次 get 发往它的读 2 s（`kMemoryStallAfter`）里一个都没成功结束、还有没结束的，并且随后用 1 s 超时 TCP 连它的 TE 握手端口也连不上、这期间也没有别的读成功。最后一种不等 TE 报错（首批要 3.7–5.6 s），这一批照样等 TE 返回，后面的 get 约从 3 s 起就立即失败。只看 2 s 没结束会误伤健康的对端：TE 的 worker 线程给刚掉线的对端刷新段描述时会卡住，同一线程上发往别的对端的传输也要等（第 9 条），所以要再用 TCP 确认一次。之后这批读有成功的，就立即解除。
- **熔断期间**：key 选中这个地址的内存副本后，在 `OpenSegment` 之前就以 `TRANSFER_FAIL` 失败，不交给 TE。本机内存副本和同批里别的对端的 key 照常读。一次 get 对一个地址只检查一次。
- **探测和解除**：离最后一次读失败超过 TE 的 conn pause（`MC_CONN_PAUSE_TTL_MS`，2.0 设 10 s）之后，后台每 2 s 用 TCP 连一次对端 TE 的握手端口（1 s 超时），连上就关掉并解除。pause 没过之前不探测：这时解除，第一批会在 TE 里直接失败、又熔断，来回抖；而且每连一次，对端 TE 的日志就多一条告警。熔断期间不交请求给 TE，TE 的 pause 不会被续，最多 10 s 就过期。解除后由第一次真实的读验证 RDMA，失败就重新熔断。
      - **忘掉不再用的对端**（2026-11-18 复测发现）：对端重启后 TE 换了一个随机端口，旧地址永远不会再通，租约不会解除，后台会一直探测下去。所以熔断中的对端超过 5 分钟（`peer_forget_after`，prod 的 client TTL）没有任何读问到它，就停止探测、删掉记录；之后再有读用到它，按正常的对端交给 TE，失败了再熔断。读盘的租约也一样。
- **已知限制**：同进程形态下对端重启，探测很快就通；master 还没卸掉旧 segment 时，读方可能读到新进程的内存（第 4 条待定问题）。这是 1.x 就有的窗口，租约不会让它更糟，但解除不代表副本有效。
      - **写对端内存（Put）也拦**（2026-11-18 加）：和读用同一张表。key 分到熔断中的对端时，在 `OpenSegment` 之前就以 `TRANSFER_FAIL` 失败并撤销（`BatchPutRevoke`），不交给 TE，同批写往别处的 key 照常写；写入在 TE 里全部失败、握手失败、2 s 卡住且 TCP 也连不上，同样熔断。不加时丢的 key 一样多（master 过期掉线节点之前，分到它上面的那部分本来也写不进去），但整批要陪着等：首批 3.7–5.6 s，之后每批约 1 s（TE 每次重新分发都刷新段描述，第 9 条），一批 32 个 key、8 个节点时几乎每批都会碰上；TE 的 worker 线程刷新时，同线程上发往健康节点的读也跟着慢。单测：`PutsToAHostDownFailAtOnce`、`FailedWritesPutTheHostDown`。

   **指标**（两类租约各一组，标签 `of="disk"` 或 `of="memory"`）：`mooncake_peer_lease_down`（当前熔断的对端数）、`_trips_total`（熔断次数）、`_releases_total`（解除次数）、`_refused_total{op}` 和 `_refused_keys_total{op}`（被拒的请求和其中的 key：读盘是 `op="get"`，调用数、key 数；读写内存分 `op="get"` 和 `op="put"`，一次 get 或 put 对一个对端算一次，key 按个数；被拒的 get 计入 get 失败，被拒的 put 被撤销）、`_forgotten_total`（熔断中被忘掉的次数）、`_probes_total`、`_probes_answered_total`。熔断和解除各打一行日志，带对端地址和原因。

   2026-11-18 的单测：读盘在熔断期间、超过 `peer_down_for` 后都立即失败，探测不通只续约、不重新熔断（`SilentOwnerProbeTest`）；对端恢复后不用读触发，一个探测间隔内解除（`AnUnreachableOwnerIsProbedInTheBackground`）；没有后台协程时到期后第一个读探测（`WithoutAProberTheFirstReadProbes`）；TE 读失败或握手失败就熔断，熔断后不再交给 TE，TE 的 pause 没过不解除，解除后下一次读失败再熔断（`MemoryLeaseTest`）；只熔断那一个对端，本机的照常读；对端 real client 熔断时照样读它的内存（`ItsMemoryIsReadWhileItsRealClientIsDown`）。"2 s 没结束就熔断"没有单测，靠下面的故障复测。

   单测（`SilentOwnerTest`、`SilentOwnerProbeTest`、`SilentPushOwnerTest`、`AnUnreachableOwnerIsProbedInTheBackground`（11-18 前叫 `AnUnreachableOwnerIsProbedBeforeTheRead`）、`APushPastItsDeadlineWritesNothing`）：对端只接连接不回答时，拉取第一批约 3 s 失败，之后立即失败；推送已经发出、对端随后不回答时 6 s 返回，不拉取；恢复时先探测、对端在恢复前收不到读；对端错过截止时间时目的缓冲区一个字节都没被写（去掉对端的检查这个单测失败）。

   | 对端故障后，第一批读 | 进程崩溃（机器在） | 掉电或断网 |
   | --- | --- | --- |
   | 内存副本，同进程形态 | 约 3.7 s（实测，C1） | 约 5.6 s（实测，F；原来推算 1.5–2 s） |
   | 内存副本，独立进程形态 | 不受影响（实测，C1） | 约 5.6 s（实测，F） |
   | 盘，拉取 | 毫秒级 | 约 3 s |
   | 盘，推送 | 没发出：毫秒级；已发出：至多 6 s | 至多 6 s |

   之后读盘在熔断期间都立即失败，直到 master 过期它、清理完它的副本（prod 约 5–6 分钟），之后是 miss。2026-11-18 以前每 10 s 有一个读花至多约 2 s 探测，对端恢复后最长约 10 s、而且要有读来触发才能读回来；改成后台续约后（第 1 条），读不再等探测，对端一回应就恢复。读内存副本原来做不到，掉电或断网时每批都要约 1 s（第 9 节第 9 条）；加了内存的租约后（第 4 条），首批不变，之后立即失败。下面三组实测先列改之前的 `8e4e0966`，复测结果在最后。

   **2026-11-18 复测**（`1943b05e`，同进程形态，推送、拉取各一次，对比改前与改后结果）：

   | 场景 | 改前 `8e4e0966` | 改后 |
   | --- | --- | --- |
   | E：对端 SIGSTOP 40 s 期间 | 约每 11 s 有一批 1 s 的探测（4 批超过 100 ms） | 只有在飞的那批（推送 6.00 s、拉取 3.00 s），其余立即失败 |
   | E：SIGCONT 之后 | 等下一次探测才恢复，这 20 s 读到 72–73% | 一回应就恢复（熔断 38 s 后解除），读到 93% |
   | E：kill -9 后重启 | 恢复 | 重启即解除（熔断 30 s 后），同左 |
   | F：读内存，首批 | 5.58–5.70 s | 5.56–5.78 s（不变） |
   | F：读内存，掉电期间 | 每批 1.00 s，约每 11 s 一批 2.01 s | 立即失败（+4.4 s 判定：卡满 2 s，再用 1 s 确认 TE 端口连不上） |
   | F：读盘，掉电期间 | 约每 11 s 一批 1.00 s | 立即失败；对端起来就恢复（+61 s 解除） |
   | F：第三台健康的对端（第三台健康节点上的实例 4，同时读它内存里的 key） | 没测 | 全程 100% 读到，没有被熔断；有 2 批约 1 s，是 TE 给掉线对端刷新段描述时卡住了同一线程（第 9 条），不是熔断 |
   | G：只断 TCP、RDMA 照样通 | 内存 100% 读到 | 同左，内存没有熔断；读盘同 F |

   复测发现并修掉两个问题：只看 2 s 没结束会误伤健康对端（改为再用 TCP 确认，`d404f35d`）；对端重启后 TE 换了端口，旧地址的熔断永不解除、一直探测（加上 5 分钟没人问就忘掉，`1943b05e`）。

   **2026-11-18 第二次复测**（`7775466e`，全家桶形态：real client、memory engine、local engine 同进程；推送、拉取各一次）。E 在单机上复测；F 加了一个写进程（`fault/writer.py`）：每 200 ms 往对端实例 3 的内存写一批 32 个新 key，测 Put 的熔断：

   | 场景 | 结果 |
   | --- | --- |
   | E：SIGSTOP 40 s 期间 | 只有在途的那批卡住（推送 6.00 s、拉取 3.00 s），其余立即失败。和第一次复测相同 |
   | E：SIGCONT 之后、kill -9 重启之后 | 立即恢复，读到 97–98% |
   | F：读内存 | 首批 5.54–5.70 s，之后立即失败（和以前一样，是 QP 重传超时） |
   | F：读盘 | 首批推送 6.00 s、拉取 3.00 s，之后立即失败；对端回来后恢复（熔断 59–61 s 后解除） |
   | F：写对端的内存（Put 熔断，第一次在真实环境测） | 首批 5.55–5.71 s，之后每批立即失败（`TRANSFER_FAIL`），每 200 ms 一批照常发；对端重启后 2 s 内恢复，之后 100% 成功 |

   Put 熔断期间，master 在 TTL 内还会把新对象分配到这台机器的内存上，这部分写入立即失败，算作没缓存上。prod 是随机分配，失败的比例约等于这台机器占全部内存的比例。

   **单机实测**（2026-11-17，`fault/scen_e.sh`，`8e4e0966`）：实例 2 一直随机读实例 1 盘上的 key（每 200 ms 一批 32 个），实例 1 先 SIGSTOP 40 s（不回答、不 RST，和断网时一样），恢复 20 s 后 kill -9，30 s 后重启；master 的 TTL 是 300 s，全程都把读路由过去。

   | | 推送 | 拉取 |
   | --- | --- | --- |
   | 失联时在飞的那批 | 6.00 s（截止时间） | 3.00 s（判活） |
   | 失联期间 | 约每 11 s 一批探测、1.00 s 失败，其余立即失败 | 同左 |
   | SIGCONT 后 | 下一次探测（6 s 后）通了就恢复 | 同左 |
   | kill -9 时在飞的那批 | 6.00 s | 0.65 s 以内（连接断开即失败） |
   | 重启后 | 恢复，读到 94% 的 key（其余是之前丢的，和故障无关） | 同左 |

   memory engine 同进程和独立进程两种形态的结果一样：读的是盘，由 real client 服务。

   **两台机器实测**（2026-11-17，`fault/scen_f.sh`，`8e4e0966`）：读方 Host A 上是 master 和实例 2；对端 Host B 上是实例 1（盘上 300 万个 key，内存里是还没淘汰的那部分，和 prod 一样）和实例 3（内存里 20 万个 key，也会 offload 到它的盘上）。实例 2 每 200 ms 各读一批 32 个盘上的 key 和内存里的 key。模拟对端掉电：先在对端用 iptables 丢掉它这些进程端口上的 TCP（TE 握手、RPC、`/metrics`，按 conntrack 方向只匹配这些连接，不影响机器上别的服务），然后 kill -9 它们（QP 随之销毁，发给它的 RDMA 包没有回应，也不会有 RST、FIN）；60 s 后撤掉规则、重启。master 的 TTL 是 300 s。

   | | 读盘，推送 | 读盘，拉取 | 读内存副本（经 TE） |
   | --- | --- | --- | --- |
   | 掉电时在飞的那批 | 6.00 s | 3.00 s | 5.58–5.70 s |
   | 掉电期间 | 约每 11 s 一批探测、1.00 s 失败，其余立即失败 | 同左 | 每批 1.00 s，约每 11 s 一批 2.01 s |
   | 恢复后 | 下一次探测通了就恢复 | 同左 | 从对端的盘读到 84–89% 的 key（内存随进程丢了） |

   四种组合（同进程、独立进程 × 推送、拉取）的读盘结果一样；读内存副本与推送还是拉取无关。内存副本首批的 5.6 s 是：kill -9 后约 1.3 s 内内核还在释放 16 GiB 内存，QP 和 MR 还在，读照常成功；之后发出的那批等了约 3.7 s 才报 `transport retry counter exceeded`（QP 的重传超时，比按 `timeout=14`、`retry_cnt=7` 算的 0.5 s 长得多），再加上 1–2 s 的段描述刷新（第 9 节第 9 条）。

   **对端网口 down、进程还在**（2026-11-17，`fault/scen_g.sh`，`8e4e0966`，同进程形态）：同样的两台机器，把对端 Host B 的 RoCE 网口 down 60 s，对端进程不动；down 之前先设好 systemd 定时器，60 s 后自动 up 并补回 networkd 配的静态路由（内核 down 口时会删掉），不依赖 ssh（ssh 走管理网）。推送、拉取各一次，每次 60 s。

   | | 读内存副本（RDMA） | 读盘，推送 | 读盘，拉取 |
   | --- | --- | --- | --- |
   | down 时在飞的那批 | 不受影响 | 6.00 s | 3.00 s |
   | down 期间 | 300 批都读到，最慢 10 ms | 约每 11 s 一批探测、1 s 失败，其余立即失败 | 同左 |
   | up 后 | 不受影响 | 下一次探测通了就恢复（up 后 10 s 内），之后和 down 前一样 | 同左 |

   - 只 down VLAN 口挡不住 RDMA：QP 在网卡里，包照样从下面的 bond 物理口收发，断的只是内核协议栈上的 TCP（RPC、握手）。所以这测的是"TCP 断了、RDMA 还通"的半故障，不是整个网口坏掉；后者要 down bond 的物理口，没有做。
   - 对端进程一直活着：down 期间连不上 master（ping、offload 心跳失败），up 后 1–2 s 重连上 master，不重新注册、不重新扫盘。
   - 机器上原有的服务：两次 up 后 RoCE ping、RDMA 端口状态、原有 mc-client 的 `/health` 都正常。
9. **对端掉线后 TE 每批都去连它**（故障场景的问题 5，2026-11-17 发现）：slice 失败后 redispatch 时，`WorkerPool` 用 `getSegmentDescByID(target_id, /*force_update=*/true)` 刷新对端的段描述；P2P 握手模式下这要连对端的握手端口，掉电或断网时等满 `handshake_connect_timeout`（2.0 设为 1 s，TE 默认 5 s）。这一步在 TE 的 worker 线程上做，期间这个线程上发往别的对端的传输也要等着。`conn_pause_ttl_ms` 只拦建 QP 连接，拦不住这次刷新。1.x 用的是同一个 TE；prod 没设 `MC_HANDSHAKE_CONNECT_TIMEOUT` 的话，每批要等 5 s，直到 master 过期这个 client。改法：对暂停中的对端不刷新、直接失败，或者刷新也按对端熔断。这是 TE 的改动，暂不改，待后续在 TE 侧跟进。prod（`59f8034a`，2026-11-17 只读核对）的 mc-client 和 sglang 都没设 `MC_HANDSHAKE_CONNECT_TIMEOUT`、`MC_CONN_PAUSE_TTL_MS`，即握手连接超时 5 s、不暂停：一个 mc-client 掉电后，读它内存副本的每批约 5 s，直到 master 过期它。
10. **对端重启后，第一次调用它用的是旧连接**（2026-11-18 复现第 6 条时发现）：读方每个 IO 线程对每个对端留一条 RPC 连接。对端 real client 重启后，每个 IO 线程下次调它时还用旧连接，报 `End of file`，这一批推送的 key 按读失败返回（`RPC_FAIL`），连接之后才重建。自测环境上 4 个 IO 线程各中一次，分散在 B 重启后的前 4 轮读里，每轮几个 key。
- **已改（2026-11-18）**：
      - 一般的调用（查能力位、fence、拉取、释放）：用的是这次调用之前建好的连接，并且报的是连接层面的错误（`io_error`、`not_connected`，不是超时），就换新连接再发一次，只再发一次。这些调用发两次没有害处。熔断在再发之前会重新检查，所以已经判定不可达的对端不会再发。
      - 推送：不能直接再发，对端可能已经开始写了。先照旧 fence，fence 走新连接。对端回答 `FAILED` 加 `RPC_FAIL`，也就是没见过这个操作、记了墓碑，之后不会再执行，这时换一个新的 operation id 再发一次。截止时间从再发时重新算。
      - 指标：读方 `mooncake_remote_ssd_read_resends_total`。
      - 单测：主人在同一端口重启后，推送和拉取都在第一次读时再发一次，读都成功，没有拉取、没有熔断。
      - 测试台（2026-11-18，`6cefac5b`）：B 重启后，A 的 4 个 IO 线程各碰到一次 `End of file`，fence 后再发，前后约 1 ms；8 轮 16000 个 key 全部读对（改之前前 4 轮各有约 19 个 key 返回 `RPC_FAIL`）。
11. **主人启动期间，读方缓存了"不推送"**（2026-11-19 自测环境巡检发现）：
- **现象**：两台 client 一起升级时，client-3 第一次读 client-1 的盘，正赶上 client-1 在加载盘索引（约 29 s）。client-1 的 RPC server 在打开盘之前就已监听，`get_offload_capabilities` 回 0。client-3 把"不推送"按地址永久缓存，从升级到它下次重启，一直用拉取。
- **熔断也提前解除了**：读方的探测用的也是 `get_offload_capabilities`，回答成功就算对端恢复。之后约 30 s 的拉取，主人都回 `UNAVAILABLE_IN_CURRENT_STATUS`。
- **回滚有风险**：主人退回 1.x 后，读方还按缓存用 v3 调它，一直失败。
- **已改（2026-11-19）**：
      - 主人：还没开始服务远端读（盘还没打开）或正在退出时，`get_offload_capabilities` 返回 coro_rpc 错误（错误码 200），不再回 0。
      - 读方收到这个错误，判定主人暂时不能服务，按第 8 条熔断：读立即失败；后台探测在主人开始服务前一直不通过，开始服务后下一次探测（2 s 内）解除熔断。
      - 读方：能力位缓存在每条连接上，连接重建就重新查；查询失败不缓存。全 0 的回答也不缓存，更早的 2.0 主人启动期间就是这样回的。
      - 回滚：主人退回 1.x 后，每个 IO 线程最多失败一批（新进程上没有 v3），之后重新查到只有第 0 位，改用拉取。
      - 等推送结果时的判活探测收到"暂不服务"，也算对端还在：主人正在退出时可能还在写，缓冲区要等到 fence 或截止时间才还。
      - 单测：
        - `StartingOwnerTest`：主人暂不服务时，读立即失败，过了熔断时长也不解除；主人开始服务后，读走推送，没有拉取。改之前读一直走拉取。
        - `ItsCapabilitiesAreAskedAgainOnANewConnection`：主人在原端口重启后，重新查一次能力位。
12. **切主时 dummy client 全部断开重连**（2026-11-19 自测环境巡检发现）：
- **现象**：每次切主，sglang 的 8 个 dummy client 都断开连接、重新注册共享内存。期间约 2–3 s 的存储调用失败，每秒 5–8 千行错误日志。
- **原因**：real client 连不上 master 时，回给 dummy 的 ping 状态是 `UNDEFINED`，这是照搬 1.x 的。1.x 的 dummy 收到一次就进入重连：所有调用直接失败，每 2 s 重新注册一遍共享内存再 ping，直到回 `OK`。2.0 里 dummy 的内存映射在 real client 本地，和 master 无关，重新注册没有意义。
- **已改（2026-11-19）**：只要 real client 在，ping 就回 `OK`，不看 master 是否可达。master 不可达时，要用 master 的调用照常失败，`/health` 仍报 `master_unreachable`。
- **对 sglang 的影响**：dummy 的 `health_check` 在 master 不可达时不再报 `HC_MASTER_UNREACHABLE`。sglang 不调 store 的 `health_check`（自测环境里 sglang 的 `mooncake_store.py` 核对过），所以没有影响。
- **单测**：`PingsAreOkWithTheMasterAway`：master 停掉后，dummy 的 ping 仍回 `OK`，映射还在，`/health` 报不健康。
13. **切主时新 leader 还没开始监听，disk tier 卡在旧 leader**（2026-11-19 自测环境巡检发现）：
- **新 leader 晚于 master_view 监听**：1.x 的 Simple HA 先写 `master_view`，约 250 ms 后新 leader 才开始监听端口。real client 收到新 leader 的回调就去连，连接被拒：
      - 数据路径：这个 master 上的 key 接下来 1 s 内全部直接失败（连不上的集群 1 s 内不重试）。正常切主一次共 8688 个 key。
      - 心跳：连接被拒后，要等 3 次 ping 失败才重新连，remount 晚了 2–3 s。正常切主在切主后 3.3 s remount，崩溃切主在 5.3 s。
- **disk tier 卡在旧 leader**：disk tier 的 offload 心跳用自己的连接，收到回调时没有关。崩溃切主时，它一直等着旧 leader，约 8 s 后才被旧进程退出时的 RST 打断。
- **已改（2026-11-19）**：
      - 连新 leader（地址或版本变了）时，连接被拒就每 50 ms 重试一次，最多 2 s（`kNewLeaderWait`）。期间同一线程上发往这个 master 的调用等着，不直接失败。期间 leader 又变了就放弃。
      - disk tier 也接 leader 回调：关掉连着旧 leader 的连接，在途调用立即失败；session 连上新 leader 之前，不再连回旧 leader。
      - 单测：
        - `RealClientTest.ANewLeaderNotListeningYetIsWaitedFor`：新 leader 晚 300 ms 才监听，心跳在 1 s 内 remount，没有 ping 失败。
        - `MultiMasterTest.ANewLeaderNotListeningYetIsWaitedFor`：数据路径的调用等到新 leader 监听后成功，没有 key 直接失败。
        - `DiskTierFailoverTest`：旧 leader 卡住不回答时，disk tier 在 1 s 内到新 leader 重新注册盘。改之前要等调用超时（10 s）。

## 10 指标

**原则**（2026-11-17 定）：尽量沿用 1.x 的指标，名字、单位、标签都不变，Grafana 面板直接可用。只在两种情况下不沿用：1.x 的指标本身不合理；或者流程是 2.0 新增的，1.x 没有对应的指标。

**接口**：
- 参数和 1.x 一样：`--enable_http_server`、`--http_port`（默认 9300，prod 用的是 9390），prod 的启动参数不用改。
- 路径：`/metrics` 用 Prometheus 文本格式；`/health` 的状态码和 body 和 1.x 一样，`{"status":"healthy","code":0}`。master 不可达时返回 503 加 `code` 2，没初始化时返回 503 加 `code` 1。不注册的 client（6.3）没有心跳，"不可达"指 master-router 还没读到表和各 leader。
- `/router`（2026-11-19 加，2.0 新增）：只读，返回 master-router 正在用的路由；带 `?key=` 时返回这个 key 的路由，字段见 master-router.md 4.3。
- 起不来时和 1.x 一样，记一行错误，进程继续跑，只是没有指标。
- 标签：每条样本都带 `client_mode="real"`，有 cluster_id 时再带 `cluster_id`（取 `--cluster_id`，没有就取 `MC_STORE_CLUSTER_ID`），和 1.x 一样。
- memory engine 和 real client 同进程时，把它的 `mooncake_memory_engine_*` 接在后面；独立进程时它用自己的 `--metrics_port`。

**沿用 1.x 的**：

| 指标 | 2.0 的统计口径 |
| --- | --- |
| `mooncake_client_rpc_count`、`mooncake_client_rpc_latency{rpc_name}` | 调 master 的每个 RPC。和 1.x 一样，每次调用都计数，延迟只统计 master 有回答的调用；`rpc_name` 是方法名 |
| `mooncake_transfer_read_bytes`、`write_bytes` | 内存副本读写的字节，RDMA 和本机拷贝都算。跨机读 SSD 的拉取和推送不算，和 1.x 一样（已用 1.x 与 2.0 跑同样负载交叉核对），它们另有 `mooncake_remote_ssd_*` |
| `mooncake_transfer_batch_get_latency`、`batch_put_latency`、`get_latency`、`put_latency` | 一次调用里搬数据的时间，不含调 master；单 key 调用另计 |
| `mooncake_transfer_{read,write}_operation_count/bytes/latency{op_name}` | dummy client 每次调用的端到端耗时，`op_name` 是 `batch_get_into`、`batch_put_from`、`put`、`get_buffer`。1.x 定义了这组指标，但 dummy client 走的路径不填，prod 上一直为空 |
| `mooncake_ssd_read_bytes_total`、`read_ops_total`、`read_latency_us` | 本机盘的每批读，本机的 get 和替别的机器读都算（1.x 的 BatchLoad） |
| `mooncake_ssd_write_bytes_total`、`write_ops_total`、`write_latency_us` | 每批 offload 写（1.x 的 BatchOffload） |
| `mooncake_client_id_reused` | 这个进程沿用了上一个进程的 client_id（存在 local engine 里） |

直方图的分桶照搬 1.x（`kLatencyBucket` 和 `kSsdLatencyBucket`），单位是 µs，`le` 的写法也和 1.x 一样（`"50.000000"`）。升级期间 1.x 和 2.0 混跑时，两边的直方图可以按 `le` 合成一个。

**改了的（1.x 的不合理）**：
1. **删掉 `mooncake_ssd_total_*`**：它把读和写的每批耗时放在一个直方图里，prod 的 p99 是 105 ms，几乎全由写决定，看不出读的情况。
2. **删掉 `mooncake_ssd_*_latency_summary_us`**：和同名直方图重复，而且 summary 的分位数没法跨机器汇总。
3. **直方图的 `_sum`、`_count` 也带上标签**：1.x 用的 ylt 库只给 `_bucket` 带标签。
4. **`batch_get_latency` 覆盖一批里的所有来源**：1.x 只计内存副本的传输，SSD 走另一条路，不计在内。2.0 一批里的内存、本机盘、远端盘是同时读的，所以改成计从开始搬数据到全部完成的时间。

**新增的（2.0 新加的流程）**：
- **构建信息**：`mooncake_build_info{version, git_commit} 1`，real client 和独立进程的 memory engine 都出，看每台机器跑的是哪个构建。1.x 只在启动日志和 `--version` 里有（`1878a6e9`）；2.0 这两处也有，和 1.x 一样：版本取 wheel 的版本号，commit 是完整的，工作区有改动时加 `-dirty`，没有 git 信息的构建用 `-DMOONCAKE_GIT_COMMIT` 或同名环境变量传入（`common/version.h`）。
- **命中来源**：`mooncake_client_get_keys_total{source}`，`source` 是 `memory_local`、`memory_remote`、`ssd_local`、`ssd_remote`、`miss`、`error` 之一。
- **batch get 按来源的耗时**（2026-11-17 加）：`mooncake_transfer_batch_get_source_latency{source}`（直方图，us），`source` 是 `memory_local`、`memory_remote`、`ssd_local`、`ssd_remote` 之一。一批里的 key 按副本位置分几路同时读；每一路从这批数据搬运开始计时，到这一路的数据全部进了 dummy client 的缓冲区为止（本机 SSD 含从中转缓冲区拷出），这批没有这一路的 key 就不计。几路同时进行，所以整批（`mooncake_transfer_batch_get_latency`）约等于最慢的一路，不是相加。之前只有整批的耗时：自测环境回放时 batch_get 从不到 1 ms 涨到约 4 ms（p99 47 ms），分不出是哪一路。为了分开计时，`Run` 里原来依次等待的三路（本机拷贝、TE 传输、本机盘）改成同时等待，各自完成时记下时间；整批的耗时不变。Grafana Mooncake Client 看板「数据传输延时」一行加了平均和 p99 两张分解图。
  - **分桶**（2026-11-18 改）：这个指标起初用 1.x 的分桶（`kLatencyBucketsUs`），20 ms 之后下一个桶就是 50 ms。本机 SSD 一路的 p99 落在 20 到 50 ms 之间时，`histogram_quantile` 只能在桶内线性插值，显示成约 48 ms 的一条平线，看不出真实值。现在改用 `kFineLatencyBucketsUs`：从 50 us 到 20 s，每个桶是前一个的 1.25 倍（`ExponentialBuckets`），共 59 个；20 到 50 ms 之间有 4 个，分位数在任何位置的误差都在 25% 以内。只改这个 2.0 新加的指标。`batch_get_latency` 等和 1.x 同名的直方图仍用 1.x 的分桶：升级期间 1.x 和 2.0 的 client 同时存在，看板按 `le` 把两边的序列加在一起算分位数，分桶必须相同。
- **跨机读 SSD**：
  - 读方：`mooncake_remote_ssd_read_batches_total{mode=push|pull, result=ok|missing|failed}`、`mooncake_remote_ssd_read_bytes_total`、`mooncake_remote_ssd_read_latency_us`、`mooncake_remote_ssd_read_resends_total`（在对端关掉的旧连接上失败后再发的调用，第 9 节第 10 条）；
  - 对端的 RPC：`mooncake_client_peer_rpc_count/latency{rpc_name}`；
  - 主人：`mooncake_remote_ssd_serve_total{mode,result}`、`_serve_bytes_total{mode}`、`_serve_pulls_expired_total`、`_serve_fences_total`、`_serve_refreshes_total`（推送前重新取读方段描述的次数，第 9 节第 6 条）；
  - 中转缓冲区：`mooncake_staging_bytes`、`_free_bytes`、`_waiters`。
  - 读暂存区（5.3）：`mooncake_read_staging_bytes`、`_free_bytes`、`_waiters`；本机 SSD 读的字节 `mooncake_client_disk_read_bytes_total`，其中经读暂存区拷贝的 `mooncake_client_disk_read_staged_bytes_total`。
- **多 master**（2026-11-18 加，master-router.md 第 6 节）：`mooncake_client_split_batches_total`、`mooncake_client_keys_without_master_total`。
- **扩缩容的过渡期**（2026-11-19 加，master-router.md 3.2）：`mooncake_client_previous_lookups_total`（在新集群确定没有、去原来的集群再查的 key 数）、`mooncake_client_previous_hits_total`（其中找到的）、`mooncake_client_previous_failures_total`（其中原来的集群没回答、按 miss 处理的），都按 `op`（`get`、`exist`、`size`）分开；`mooncake_client_get_keys_from_previous_total`（get 在原来的集群找到并读成功的 key，是 `mooncake_client_get_keys_total` 命中的一部分）。
- **对端租约**（2026-11-18 加，第 9 节第 8 条）：`mooncake_peer_lease_down`、`_trips_total`、`_releases_total`、`_forgotten_total`、`_refused_total`、`_refused_keys_total`（这两个还带 `op=get|put`）、`_probes_total`、`_probes_answered_total`，都带 `of=disk|memory`。
- **SSD 淘汰的闲置时长**（2026-11-18 加，与 1.x 同名、同类型、同分桶）：`mooncake_ssd_evicted_key_idle_seconds`（直方图，每个被淘汰的 key 一个样本：从上次读或写入到淘汰的秒数；启动时恢复、之后没读过的 key，按写入时间算；1 分钟到 7 天 28 档，2–12 h 每小时一档）、`_idle_max_seconds` 和 `_idle_min_seconds`（最近一次淘汰里的最大、最小值，第一次淘汰前不导出）、`mooncake_ssd_evicted_keys_never_read_total`（写入后从没读过的，也计入直方图）、`mooncake_ssd_evicted_keys_no_access_record_total`（连写入时间也不知道的，不计入直方图；bucket 引擎的每个 key 都记着写入时间，所以一般为 0）。这里的"读"只指读本机盘：内存命中这里看不到。master 打开 `--evict_disk_if_idle` 留下 bucket 之后（6.4），这组值比跨层的真实闲置长，真实闲置看 master 的 `master_disk_evicted_key_idle_seconds`。

  **按写入时间算的原因**（2026-11-18 改）：bucket 从旧到新淘汰，重启后最先淘汰的是恢复出来的 key。原来不计入直方图，测试环境重启后淘汰了 20 多万个 key，直方图一个样本也没有。按每秒约 420 个 key 的写入速度推算，2946 万个恢复出来的 key 要不重启跑约 20 小时才能淘汰完，面板在这之前一直没有数据。重启前有没有被读过不知道，所以这部分的闲置时长可能算长，这个偏差可以接受，不单独计数（2026-11-18 定）。直方图 `_count` 加上 `no_access_record` 仍是被淘汰 key 的总数，和 1.x 一致，panel-76 的合计不变。只算 master 接受了淘汰通知的 key（local engine 只在那之后才真正删掉）。直方图和两个 counter 从启动起就以 0 导出，第一次淘汰也能进 `rate()`。Grafana 上 Mooncake Client 看板的 panel-76、panel-77 查的就是这几个，1.x 和 2.0 的序列可以按 `le` 相加。
- **SSD 层**：`mooncake_ssd_registered`、`_heartbeats_total`、`_heartbeat_failures_total`、`_offload_tasks_total`、`_offload_failures_total`、`_eviction_notices_total`、`_evicted_keys_total`、`_eviction_refused_total`、`_late_evictions_total`、`_rescans_total`、`_rescanned_keys_total`、`_rescan_running`、`_remove_alls_total`、`_promotions_total`、`_promotion_failures_total`。淘汰时向 master 确认闲置（6.4）：`mooncake_ssd_evict_if_idle`、`_if_idle_notices_total`、`_if_idle_kept_groups_total`、`_if_idle_kept_keys_total`。
- **local engine**（`mooncake_local_engine_` 前缀）：
  - 状态：容量、已用、对象数、盘上字节、文件数；
  - 计数：错误、淘汰；
  - IO 线程：每轮耗时，忙碌时间按用途分；
  - 磁盘队列：每个优先级的排队数、已下发数、排队等待时间，在途的读和写，盘本身的读延迟。
- **连接状态**：
  - master：`mooncake_client_master_connected`、`_pings_total`、`_ping_failures_total`、`_reconnects_total`、`_remounts_total`；
  - 内存段：`mooncake_client_memory_segment_registered`、`_registrations_total`、`_mount_retries_total`、`_lost_total`；
  - dummy client：`mooncake_client_dummy_clients`、`mooncake_client_shm_mappings`、`mooncake_client_shm_mapped_bytes`。

**不做的**：
- `mooncake_ssd_evicted_key_idle_*`（面板 76、77 在用；1.x 的 dev 分支有，prod 版本没有）：2.0 的 local engine 只记每个 bucket 的最后访问时间，没有记每个 key 的。要做得先改 local engine，单独排期；首次上线 SSD 淘汰按 FIFO，不影响上线。
- `mooncake_offload_rpc_port_fallback_total`：2.0 没有单独的 offload 端口。

**代码**：
- `common/prometheus.h`：文本格式和线程安全的直方图；
- `common/metrics_server.h`：`/metrics` 和 `/health`，memory engine 也用它；
- `real_client/client_metrics.h`：各部分边跑边记的指标；
- `RealClient::RenderMetrics`：把上面这些和各部分的 Stats 一起写出来。
