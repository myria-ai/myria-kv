---
orphan: true
---

# Mooncake 2.0 memory engine 设计

2026-11-16 · 设计说明 · 总体设计见 [architecture.md](architecture.md)

memory engine 和 Transfer Engine（TE）都叫 engine，本文始终写全称。

## 1 目标与边界

memory engine 是 mooncake client 里**托管 global segment 内存**的模块（总体设计 6.1）。

- **负责**：
  - 分配 global segment 的内存，并按 NUMA 绑定；
  - 注册到 TE，成为 RDMA 的被访问端（注册 MR，握手由 TE 负责）；
  - 注册 segment，并保持注册直到退出；
  - 把内存交给 real client；
  - 退出时按顺序先注销 segment，再注销 MR、释放内存。
- **不负责**：
- **空间分配**：segment 里哪块存哪个对象由 master 决定；
- **数据读写**：远端经 RDMA 直接读写这块内存，本机由 real client 按地址访问；
- **dummy client 的共享内存和 local buffer**：属于 real client。
- **进程形态**：支持两种形态，用同一份内存管理代码，区别只在内存怎么交给 real client、注册请求怎么送到 real client（4.4）。
  - **首次上线用同进程**（2026-11-17 定，改了此前"默认独立进程"的决定）：部署和 1.x 一样，一个进程，启动参数照旧（real-client.md 3.5），不用加 sidecar 容器，上线改动最小。代价也和 1.x 一样：real client 重启时这块内存跟着丢，内存副本要重新写入。real client 不给 `--memory_engine_socket` 时就是同进程，这也是默认。
  - **独立进程**以后再切：它的好处是 real client 重启或升级时，这块内存和其他 host 对它的 RDMA 访问都不受影响。代码先按独立进程写，是为了保证两边只经接口交互，迭代中不长出直接调用。
  - 两种形态都要测：单测里交接相关的用例两种都跑；压测和故障脚本默认两种都跑（`mooncake-store-v2/bench/real_client/`），免得改坏其中一个没发现。
- **注册给谁**：
- **最终方案**：memory engine 自己向所属 master 注册（mount）、心跳，切主后 remount（总体设计 6.1）。
- **阶段 1 临时方案**：先向 real client 注册，由 real client 按今天的 master 协议代为 mount、心跳、remount。这样阶段 1 不改 master 的接口，2.0 的 client 可以直接接今天的 master，逐步迭代、沿途下蛋。
- **怎么切换**：memory engine 通过注入的注册接口（3.1 的 `SegmentRegistrar`）注册，阶段 1 的实现把请求转给 real client，阶段 2 新增一个直连 master 的实现，内存管理不变。
- **目标**：小而稳定，几乎不用升级。

## 2 现状

| 现在 | 位置 | 2.0 归属 |
| --- | --- | --- |
| 分配 global segment：按 `--memory_numa_nodes`（默认 `all`，54b3d135）把一段连续的 VMA 按节点均分并 `mbind`；大页（`MC_STORE_USE_HUGEPAGE`）；CXL、Ascend、UB、Sunrise 等协议各自的分配器；EFA、CXI、UB 有注册上限，按上限切成多个 segment | `RealClient::setup_internal`（`real_client.cpp`） | memory engine，只保留 DRAM + NUMA |
| `cudaHostRegister` 把 segment pin 住（`MC_STORE_PIN_MEMORY_MAX_BYTES`，默认关闭） | `registered_pinned_memory.*` | 不保留 |
| 注册到 TE：`registerLocalMemory(addr, size, location)`。RDMA 下 location 为 `segments:<页大小>:<节点列表>`，让 TE 为每一段选同 NUMA 的网卡 | `Client::MountSegmentAndGetId`（`client_service.cpp`） | memory engine |
| 向 master mount：`Segment{id, name, base, size, te_endpoint, protocol, host_id}` + client_id | 同上 | 阶段 1：real client（协议不变）；最终：memory engine |
| 心跳：独立线程每秒 `Ping(client_id)`；回答 `NEED_REMOUNT` 时用 `std::async` 另起线程 `ReMountSegment`；连续 3 次失败后重新解析 master view；HTTP metadata 模式下重新发布 TE 段描述 | `Client::StorageHeartbeatThreadMain` | 同上 |
| master 侧：按 client_id 计 TTL（master 启动参数 `--client_ttl`，代码默认 10 s，prod 配置 300 s），过期后卸载这个 client 的全部 segment（内存和本地盘一起），并删除上面的副本；`GracefulUnmountSegment` 先停止分配，宽限期后再卸载 | `master_service.cpp` | 阶段 1 不变 |
| 重启时复用 client_id（按 SSD 目录里的身份文件），并先卸掉上一个进程留下的内存 segment（`UnmountRetiredMemorySegments`），因为那块内存已经随进程消失 | `real_client.cpp`、`client_service.cpp` | 阶段 1：real client。独立进程形态下 memory engine 的 segment 还活着，不能当作遗留卸掉（4.4） |

**prod 的情况**（11-09、11-10 只读检查）：

- 不用大页（`HugePages_Total` = 0）；
- 每个 mc-client 只用一块存储网卡；
- TE 元数据用 `P2PHANDSHAKE`；
- segment 按默认 `all` 均分到两个 NUMA 节点，每个节点 128 GiB。

**必须保留的语义**：

- **先注册 MR、后注册 segment；先注销 segment、后注销 MR**：MR 注册成功之后，segment 才能注册到 master；master 卸载 segment（不再分配、不再路由读）之后，memory engine 才能注销 MR、释放内存。否则远端会读写到已经不属于 segment 的内存。
- **NUMA 均分**：默认把 segment 均分到全部 NUMA 节点，避免全压在网卡所在的节点上（规避单 NUMA 节点 OOM）。
- **注册即落页**：注册 MR 会 pin 住全部页面，页面按 `mbind` 的策略落到对应节点。启动时一次性完成，服务期间不再缺页。

## 3 接口

代码：`mooncake-store-v2/include/mooncake_v2/memory_engine/`（命名空间 `mooncake::v2::memory_engine`）。

### 3.1 注册接口

```cpp
// 要注册的 segment。阶段 1 由 real client 转成今天协议里的 Segment。
struct SegmentInfo {
    SegmentId segment_id;     // 128 位随机数，memory engine 每次 Open 生成，remount 沿用
    uint64_t base;            // memory engine 进程里的起始地址，master 记录的副本地址以它为准
    uint64_t size;
    std::string location;     // 注册给 TE 的 location
    std::string te_endpoint;  // memory engine 所用 TE 的握手地址（ip:port）
    std::string protocol;     // "rdma" 或 "tcp"
    uint64_t alignment;       // 希望 master 按多大对齐分配，4 KiB；阶段 1 的 master 不支持，忽略
};

// memory engine 通过它注册 segment。回调可以在任意线程上调用。
class SegmentRegistrar {
   public:
    virtual ~SegmentRegistrar() = default;
    // 注册这个 segment，并保持注册（心跳、master 要求时 remount、切主后 remount），
    // 直到 Unregister。done 在首次注册成功或失败后调用
    virtual void Register(const SegmentInfo& segment,
                          std::function<void(ErrorCode)> done) = 0;
    // 让 master 卸载这个 segment：先停止分配，宽限期后卸载，然后调用 done。
    // done 返回之后，master 不会再把读写路由到这块内存
    virtual void Unregister(std::chrono::milliseconds grace,
                            std::function<void(ErrorCode)> done) = 0;
};
```

- **"保持注册"归注册方**：阶段 1 的 real client 本来就有心跳，用同一个 client_id 一起 Ping，收到 `NEED_REMOUNT` 或切主后，用它记下的 `SegmentInfo`、同一个 segment id 重新 mount。最终方案里，直连 master 的实现自己心跳和 remount。
- **注册方的身份**：实例 id、cluster_id、master 地址都由 real client 注入给注册方（总体设计 6.3、第 13 节），memory engine 的内存管理不知道这些。
- **`alignment` 现在就带上**：阶段 2 的 master 按它分配，这样从阶段 1 到最终方案，注册接口不再变。

### 3.2 内存管理（两种形态共用）

```cpp
struct Options {
    uint64_t size_bytes = 0;  // global segment 大小，按 4 MiB × 节点数向上取整
    // 均分到哪些 NUMA 节点：空表示全部节点（默认，同 1.x 的 all）；
    // {-1} 表示不绑定，由首次访问决定
    std::vector<int> numa_nodes;
    TransferEngine* transfer_engine = nullptr;
    std::string protocol = "rdma";  // "rdma" 或 "tcp"
};

struct Region {  // 绑定在同一个 NUMA 节点上的一段
    uint64_t offset;  // 相对 segment 起点
    uint64_t size;
    int numa_node;    // -1 表示未绑定
};

struct SegmentFile {             // segment 的一个 memfd，覆盖 [offset, offset + size)
    int fd;
    uint64_t offset, size;
};

struct Layout {
    std::vector<SegmentFile> files;  // 最多 kSegmentFiles = 64 个，首尾相接
    void* base;                   // 本进程里的映射地址
    uint64_t size;
    std::vector<Region> regions;  // 按偏移排列，首尾相接
};

class MemoryEngine {
   public:
    // 同步：分配、绑定、注册 MR，然后经 registrar 注册 segment，等到注册成功。
    // 失败时不留下任何分配和注册。不能在 registrar 执行回调的线程上调用
    tl::expected<void, ErrorCode> Open(const Options& options,
                                       SegmentRegistrar* registrar);
    // 同步：经 registrar 注销 segment 并等它回调（最多等 grace + kUnregisterMargin），
    // 再注销 MR、释放内存
    void Close(std::chrono::milliseconds grace);
    const Layout& layout() const;
    const SegmentInfo& segment() const;
    Stats GetStats() const;  // 状态、segment id、大小、各段、预取和注册 MR 的耗时、是否已注册；任何线程可调
};
```

| 接口 | 说明 |
| --- | --- |
| `Open` | 分配、`mbind`、并行预取全部页面、注册 MR，最后 `Register`，等它回调成功才返回。双路测试机上 256 GiB：预取 9.2 s（32 个线程）+ 注册 MR 4.0 s，`Open` 共 13.2 s（第 6 节第 2 步）。`Open` 和 `Close` 不在热路径上，同步等待（同 local engine） |
| `Close` | 先 `Unregister` 并等它回调（master 已经不再路由到这块内存），再注销 MR、`munmap`。`Unregister` 失败（例如连不上 master），或者宽限期之后再过 `kUnregisterMargin`（5 s）还没回调（master 卡住）时，仍然注销、释放：进程马上就要退出，master 会按 TTL 卸载；远端此时的访问因为 MR 已注销而失败，不会读到错误数据 |
| `layout` | 交给 real client 的内存：同进程时直接用 `base`；独立进程时把全部 memfd 经 IPC 传过去，real client 按偏移首尾相接映射（4.4） |
| `GetStats` | 状态（closed / opening / open / closing）、segment id、大小、每个节点的字节数、预取和注册 MR 的耗时、是否已注册。任何线程随时可调（`Open` 还在等 real client 时，metrics 线程也要读），4.5 |

**先后顺序由 memory engine 保证**：先注册 MR 再注册 segment、先注销 segment 再注销 MR，都在 `Open`、`Close` 里完成，调用方不会弄错。

### 3.3 real client 看到的接口（两种形态一样）

real client 不关心 memory engine 在不在同一个进程，它拿到的是：

| 内容 | 用途 |
| --- | --- |
| 本进程里的映射地址、大小、各段的 NUMA 节点 | 本机读写内存副本：1.x 发现副本的 endpoint 是本进程时直接 memcpy（`TransferSubmitter::canUseLocalMemcpy`）；独立进程后副本的 endpoint 是 memory engine 的 TE，real client 要把它也认作本地、换算地址后 memcpy，否则会走本机 RDMA 环回。offload（从内存读出、写入 local engine）、promotion（从 local engine 读回内存）。阶段 1 不把 segment 注册成 local engine 的固定缓冲区（第 8 节第 4 条） |
| `SegmentInfo` | 阶段 1 用来 mount；用 `base` 把 master 给的副本地址换成本进程地址：`本地址 = 本进程映射地址 + (副本地址 − base)` |
| 注册、注销请求 | 阶段 1 由 real client 代为执行（3.1） |
| memory engine 是否还在 | 独立进程退出时，real client 立刻从 master 卸载这个 segment，不等 TTL |

## 4 内部设计

### 4.1 内存分配

1. 创建最多 64 个 memfd（`kSegmentFiles`），每个是 4 MiB 的整数倍、合起来是 segment 大小（按 `4 MiB × 节点数` 向上取整），在一段起点按 4 MiB 对齐的地址空间里首尾相接地 `mmap(MAP_SHARED)`（先预留再 `MAP_FIXED`，同 1.x）：今天的 master 用 cachelib 分配器时要求 segment 起点和大小按 slab（4 MiB）对齐。用 memfd 而不用匿名内存，是因为独立进程形态要把它交给 real client；同进程形态也用同一套，代码不分叉。**为什么是多个 memfd**：一个 memfd 的页只能一页一页地落（都进同一个文件的页缓存，多线程也快不起来），测试机上 64 GiB 用 32 个线程：1 个 memfd 13.4 s，64 个 memfd 4.2 s（逐页写零 1.4 s），和匿名内存一样快。64 个还在一条 unix socket 消息能带的 fd 上限（253）以内。
2. 按节点数等分，每段 `mbind(MPOL_BIND)` 到一个节点。memfd 属于 shmem，`mbind` 在共享映射上设置的是这个 memfd 对象的共享策略，real client 那边的映射也遵循它。`numa_nodes` 为空时取机器上的全部节点；只有一个节点时不绑定。
3. **并行预取**：绑定之后、注册 MR 之前，用 32 个线程按 1 GiB 一块往每页写一个零，把全部页面落下来（页按每段的策略落到对应节点）。不预取时，页由 `ibv_reg_mr` 在一个线程上逐页落：测试机上 256 GiB 单个 memfd 注册要 64 s，1.x 的匿名内存也要 9 s。逐页写零比 `MADV_POPULATE_WRITE` 快（64 GiB：1.4 s 对 3.9 s），5.14 以前的内核也能用。某个节点内存不够时，预取这一步就会 SIGBUS（同注册 MR 时一样），启动时失败，不会在服务期间才出问题。

从 1.x 拷贝按节点切分、`buildSegmentsLocation` 和解析节点列表的逻辑，登记到 `COPIED.md`。1.x 的大页、`cudaHostRegister`、各种协议专用的分配器、按注册上限切分都不拷贝（第 8 节第 1 条）。

和 1.x（匿名私有内存）相比，memfd 的 NUMA 策略和透明大页的行为不同，已在双 NUMA 节点测试机上确认：只通过 real client 那边的映射写入的页，也按 memory engine 设的策略落到绑定的节点上；256 GiB 抽样 4096 页，两个节点各一半。注意每个映射有各自的页表，从一个映射访问过的页，在另一个映射里要访问过一次才查得到（`move_pages` 之前返回 `-ENOENT`），查落页时要从访问过的映射查。

### 4.2 注册到 TE

- 调用 `registerLocalMemory(base, size, location, remote_accessible = true)` 注册一个 MR。location 的取值：
  - RDMA：`segments:4096:<节点列表>`，TE 按段选同节点的网卡；
  - TCP：`*`。
- 只支持 `P2PHANDSHAKE`：对端直接向 memory engine 所用 TE 的握手端口要段描述。不再有 HTTP metadata server，也就不需要 1.x 在 master 重启后重新发布段描述的逻辑。
- 注册失败时先 `munmap`、关闭 memfd，再返回错误，不留下半注册的状态。
- **TE 实例**：独立进程有自己的 TE 实例，用来接受远端对 segment 的访问；real client 另有一个 TE 实例，用来发起 RDMA 和注册 dummy client 的缓冲区。一台 host 上每个 mooncake client 实例有两个 TE 实例、两个握手端口。同进程形态共用 real client 的 TE 实例，和 1.x 一样。

### 4.3 线程

- **内存管理没有常驻线程**：只在 `Open` 和 `Close` 时做事（`Open` 时预取页面、`Close` 时释放页面用几十个短命线程）。服务期间远端经 RDMA 直接访问这块内存，CPU 不参与。
- **独立进程**：多 2 个线程：1 个处理和 real client 之间的 IPC，包括连接和重连（4.4）；1 个等待退出信号。开了 metrics 端口时再多 1 个 HTTP 线程（4.5）。TE 实例自己的线程另计。
- **最终方案**：直连 master 的注册方要自己心跳，需要 1 个控制线程，跑 master RPC 的协程和定时器，按 2.0 的线程原则不阻塞（总体设计 6.2）。

### 4.4 两种进程形态

**独立进程（默认）**：可执行文件 `mooncake_memory_engine_v2`，和 real client 通过一个 unix socket（`SOCK_SEQPACKET`）通信，socket 路径由两边的启动参数给出。一台 host 上有几个 mooncake client 实例（如同机混布的 prefill 和 decode），就有几对 memory engine 和 real client，各用各的 socket。

**连接方向**：real client 监听，memory engine 主动连接、注册，和 dummy client 向 real client 注册共享内存一样。
- 好处：和 dummy client 一致，real client 只当服务端；阶段 2 改成 engine 直连 master 时，"主动连接、断开后重连、连上就（重新）注册"这套逻辑不变，只是对端从 real client 换成 master，不用维护两套方向相反的代码。
- engine 连不上时（real client 还没起来或正在重启）按退避重试，间隔从 100 ms 翻倍到 2 s；real client 回答过一次之后，间隔恢复到 100 ms。所以 sidecar 里两个容器谁先启动都可以。
- real client 一次只接受一个 engine：已经连着一个时，再连上来的会被直接关闭（配置错误），记一条错误日志。
- real client 启动监听时，如果这个路径上已经有进程在监听，就启动失败，不会把正在用的 socket 抢走；没有进程监听的 socket 文件（上一个 real client 崩溃留下的）直接替换。
- **不校验对端身份**：不用 `SO_PEERCRED` 查对端的 pid、uid，基于信任原则。socket 文件在 pod 自己的 emptyDir 里，只有本 pod 的容器看得到。

| 消息 | 方向 | 内容 |
| --- | --- | --- |
| `Register` | memory engine → real client | `SegmentInfo`、各段的 NUMA 节点、各个 memfd 的偏移和大小，附带全部 memfd（`SCM_RIGHTS`，一条消息） |
| `RegisterDone` | real client → memory engine | 注册的结果 |
| `Unregister` | memory engine → real client | 退出前注销 segment，带宽限期 |
| `UnregisterDone` | real client → memory engine | 注销的结果 |

注销只由 memory engine 发起：real client 升级或重启时只是断开连接，不注销内存 segment，远端照常读写。

**版本兼容**：memory engine 很少升级，real client 经常升级，两边谁新谁旧都可能。
- 每条消息带版本号。字段只在消息末尾追加，同时升版本号；接收方接受任何不低于 1 的版本，忽略末尾不认识的字节。
- 新的消息类型只发给版本号表明支持它的对端（对端每条消息都带版本号）。
- 不兼容的改动要换 magic。收到解不开的消息时回一个错误：real client 回 `RegisterDone(INVALID_PARAMS)`，engine 收到解不开的回复时让正在等的注册失败。两边都不会一直等下去，`Open` 失败、进程退出，问题直接暴露出来。

- **real client 重启**：socket 断开后，memory engine 保持内存和 MR 不动，远端照常读写，同时按退避重连。real client 回来、重新监听后，memory engine 连上并重发 `Register`（同一个 segment id、同一个 memfd），real client 重新映射，并按 3.1 用同一个 segment id remount。
- **阶段 1 的限制**：master 仍按 client_id 计 TTL，内存和本地盘一起计（prod 的 `--client_ttl` 是 300 s）。real client 在 TTL 内回来并 remount，内存里的副本都保留；超过 TTL，master 卸载 segment、删掉上面的副本，remount 后这块内存从空开始。prod 规模下 local engine 的 `Open` 约 17 s，远小于 300 s。阶段 2 内存 segment 有了自己的租约，就不再受这个限制。
- **real client 不在期间，远端照常访问这块内存**：远端读写内存副本是单边 RDMA，直接访问 memory engine 的 TE（握手、MR、QP 都在 memory engine 进程里），不经过这台 host 的 real client；master 在 TTL 内继续把读写路由到这个 segment，也照常在上面分配新对象。受影响的只是 real client 自己的事：这台 host 上的 SSD 副本无法被远端读取、这块内存不再 offload 到 SSD、本机的 sglang 无法访问 store。memfd 只是让两个进程映射同一块物理内存，real client 退出只是去掉它自己的映射，memory engine 持有的映射和 MR 不受影响。
- **不能当作遗留卸掉**：1.x 复用 client_id 时会卸掉上一个进程的内存 segment（第 2 节）。独立进程形态下，memory engine 还活着的 segment 不能卸，只卸 memory engine 没有重新 `Register` 的那些。
- **memory engine 退出或崩溃**：socket 断开，real client 立刻从 master 卸载这个 segment（`UnmountSegment`），不等 TTL；解除自己的映射，继续监听。阶段 1 的 segment 不是 local engine 的固定缓冲区，local engine 不用动（第 8 节第 4 条）。之后 memory engine 重新启动，连上来的是一个新的 segment（新的 segment id），按正常流程注册。
- **退出顺序**：memory engine 收到 SIGTERM 后执行 `Close`：经 real client `Unregister`、等宽限期，再注销 MR、释放内存。real client 不在时，`Unregister` 失败，按 3.2 照常释放。

**同进程**：real client 直接创建 `MemoryEngine`，`SegmentRegistrar` 由 real client 直接实现，内存用 `layout().base`，不经过 socket 和 memfd 传递。

### 4.5 监控

- **独立进程**：用启动参数 `--metrics_port` 开一个端口，0 表示不开（测试时用）。端口固定配置、不随机：Prometheus 按配置的端口采集；prod 是 hostNetwork，一台 host 上多个实例按端口范围错开，同 1.x mc-client。监控不依赖 real client，engine 自己导出，进程一起来就能采集（包括还在等 real client 的时候）。
  - `GET /metrics`：Prometheus 文本格式，名字以 `mooncake_memory_engine_` 开头。

    | 指标 | 类型 | 含义 |
    | --- | --- | --- |
    | `state{state=...}` | gauge | 当前状态为 1：closed、opening、open、closing |
    | `segment_info{segment_id=...}` | gauge | 当前 segment 的 id，和 master 侧对应 |
    | `segment_bytes` | gauge | segment 大小 |
    | `region_bytes{numa_node=...}` | gauge | 每个 NUMA 节点上的字节数，-1 表示未绑定 |
    | `populate_seconds`、`te_register_seconds` | gauge | `Open` 时预取页面、注册 MR 的耗时 |
    | `registered` | gauge | segment 是否已注册到 master（real client 断开期间仍为 1，master 按 TTL 保留） |
    | `real_client_connected` | gauge | 是否连着 real client |
    | `real_client_connections_total` | counter | 连上 real client 的次数 |
    | `registrations_total`、`registration_failures_total` | counter | real client 接受、拒绝（或解不开）注册的次数 |
  - `GET /health`：状态为 open 时返回 200，其他状态返回 503，内容是 `{"status":"<状态>"}`。用作 readiness 探针，不用作 liveness 探针：`Open` 要几十秒，还会一直等 real client，这期间不能被判定为不健康而重启。liveness 看进程是否存活即可。
- **同进程**：不开端口。real client 调 `RenderMetrics(engine.GetStats())`，把 engine 的指标拼进自己的 metrics 输出（没有 registrar 那几项）。
- 冒烟测试：等 real client 时 `/health` 503（opening）；注册后 200（open），两个节点各 4 GiB；kill -9 real client 后 `real_client_connected` 变 0；退出后端口关闭。

## 5 阶段 2：切换到最终方案

- **master**：内存和本地盘分开注册、各自心跳，按实例 id 配对（总体设计第 7 节）；内存 segment 的租约只看 memory engine 自己的心跳；按 `SegmentInfo::alignment` 分配。
- **memory engine**：新增直连 master 的 `SegmentRegistrar` 实现，带控制线程和 master 连接，内存管理不变。master 地址和切主仍由 real client 注入（独立进程时经 socket 传过来），engine 不自己发现 master。
- **real client**：不再代为注册内存 segment，只注册本地盘；节点上有 real client 时，它仍然监听 socket，从 memory engine 拿 memfd 和布局。memory engine 连 master 和连 real client 的方式相同（主动连接、断开重连、连上就注册，4.4）。
- 那时 real client 重启不再受 TTL 限制：memory engine 自己心跳，segment 和上面的副本一直有效。

## 6 实施步骤

| 步骤 | 内容 |
| --- | --- |
| 1 ✅ | 内存管理：memfd 分配、NUMA 绑定、TE 注册、`SegmentRegistrar`（`mooncake_store_v2_memory_engine`，只在 `WITH_TE` 时构建；公共的 `error_code`、`crc32c` 拆成 `mooncake_store_v2_common`）。单测用两个 TCP 的 TE 实例，一个持有 segment、一个扮演远端，`SegmentRegistrar` 用测试桩。共 17 个用例：单 NUMA 开发机上 14 个通过、3 个需要两个节点的跳过，重复 50 遍通过；双 NUMA 节点测试机上 17 个全部通过，重复 10 遍通过；AddressSanitizer + UBSan 下通过 |
| 2 ✅ | RDMA 验证（2026-11-16，Host A 持有、Host B 访问，200G RoCE），工具 `bench/memory_engine_rdma_check.cpp`：256 GiB 上远端随机读 2004 页（含两个 NUMA 段的首尾和分界）全对，远端写 256 MiB 后本机逐页核对全对；420 KB 对象、16 个一批、64 批在途，远端 READ 19.7 GiB/s、WRITE 24.5–24.7 GiB/s，和 1.x 的匿名内存（19.7 / 24.7）一样；`numa_maps` 抽样两个节点各一半。启动耗时：单个 memfd 时 `Open` 64 s（全在 `ibv_reg_mr` 单线程落页），1.x 匿名内存 9.2 s；改为 64 个 memfd + 32 线程逐页写零预取后 13.2 s（预取 9.2 s + 注册 4.0 s）。`Close` 6.3 s（1.x 匿名内存 8.1 s） |
| 3 ✅ | 独立进程 `mooncake_memory_engine_v2`（参数 `--size_gb`、`--numa_nodes`、`--protocol`、`--device_names`、`--host`、`--socket`、`--grace_ms`），unix socket（`SOCK_SEQPACKET`）协议和 memfd 传递，同进程形态 `InProcessRegistrar`；real client 一侧是 `MemoryEngineListener` + `SegmentHost`（`segment_host.h`），测试用替身 `bench/memory_engine_client_check.cpp`。连接方向起初是 engine 监听、real client 连接，2026-11-16 review 后改为 real client 监听、engine 主动连接并重连（4.4），同时加了版本兼容规则、`Close` 等待上限，并修了同一个 registrar 被拒后再次 `Open`、同一连接上第二个 segment 丢失不上报的问题。交接相关的用例改成两种形态共用（同进程和独立进程各跑一遍：交出 segment 的各字段和同一块内存、注册被拒、经 real client 注销、注销失败也释放、每次 `Open` 是新 segment、real client 在其他线程回答），独立进程另有自己的用例（等 real client、重连、socket 被占用、第二个 engine、版本不兼容、engine 丢失等）。之后又加了 metrics 端口（4.5，`--metrics_port`），`GetStats` 改成任何线程可调并带状态。单测共 47 个，开发机重复 20 遍、ASan + UBSan、TSan（同上，只有 TE 和 glog 的已有竞态）下通过，双 NUMA 测试机上 47 个全部通过；独立进程和 RDMA 冒烟：engine 先起、real client 后起，以及反过来的顺序，都能注册；kill -9 real client 后 engine 自动重连，新 real client 拿到同一个 segment id；SIGTERM engine 先经 real client 注销再退出；kill -9 engine 时 real client 立刻收到"engine 丢失"。跨机验证（Host A 持有、Host B 访问，32 GiB）：client 在线时远端读写全对；kill -9 client 后 engine 照常，远端读写仍全对；新 client 连上拿到同一个 segment id，看到远端写入的数据；SIGTERM engine 时先经 client 注销（宽限 500 ms）再释放、socket 文件删除；kill -9 engine 时 client 立刻收到"engine 丢失"。单测共 26 个（同进程交接、等 client、拒绝注册、等待中停止、client 重启拿到同一 segment、经 client 注销、无 client 时也能释放、engine 丢失、多 memfd 跨文件边界读写），开发机重复 20 遍、ASan + UBSan、TSan 下通过（TSan 只报 TE 内部和 glog 的已有竞态，不涉及 2.0 代码），双 NUMA 测试机上 26 个全部通过 |
| 4 | 接入 real client：real client 实现阶段 1 的注册方，按今天的 master 协议 mount、心跳、remount（[real-client.md](real-client.md)） |
| 5（阶段 2） | 直连 master 的 `SegmentRegistrar`，和 master 的分开注册一起做 |

## 7 测试与验收

- **单测**：
  - 大小取整，以及每段和节点的对应；
  - 在 2 个节点的机器上，用 `numa_maps` 或 `move_pages` 确认每段落在对应节点上；只有一个节点时不绑定；
  - TCP 下另一个 TE 实例能读写 segment 的各个位置，包括跨段边界；
  - 注册方收到 `Register` 时 MR 已注册（远端已能访问）；`Unregister` 回调之前 MR 未注销；
  - `Register` 失败时 `Open` 失败，不留下映射、memfd 和注册；`Unregister` 失败时 `Close` 仍然释放；
  - `Close` 之后远端访问失败；
  - 反复 `Open`/`Close` 不泄漏。
- **独立进程**：
  - real client 经 memfd 映射后，写入的内容远端能读到，远端写入的内容 real client 能读到；
  - kill real client 后远端读写不中断；real client 回来后重新映射、remount 同一个 segment id；
  - kill memory engine 后 real client 立刻卸载 segment；
  - 交接相关的行为，同进程和独立进程跑同一套用例（`segment_host_test.cpp` 的 `HandoverTest`，参数化为两种形态）。
- **验收**：
  - RDMA 下远端读写吞吐和 1.x 的 global segment 持平；
  - 内存在各节点间均分；
  - `Open` 的耗时和 1.x 启动时的 mount 耗时相当；
  - 阶段 1 下 real client 在 TTL 内重启，内存命中不丢。

## 8 待定问题

1. **大页和其他协议**：prod 不用大页，也只用 RDMA。建议阶段 1 只支持 4 KiB 页的 DRAM，协议只支持 RDMA 和 TCP（TCP 用于测试）；大页等真正需要时再加。
2. **独立进程怎么部署**：real client 重启时 memory engine 要活着，所以不能由 real client 拉起子进程（同一个容器重启时会一起被杀）。生产用同一个 pod 里单独的容器（sidecar），两边通过共享的 emptyDir 访问 unix socket，都用 hostNetwork；测试阶段可以编进 real client 的进程。
3. **副本地址对齐**：阶段 1 master 不变。它的 offset allocator 分配单位随 segment 大小变化（256 GiB 时是 128 B），所以副本地址**不保证**满足 O_DIRECT 的内存对齐（典型 NVMe 为 512 B）。但它会把每个对象的大小向上取整到 bin 大小（3 位尾数），而副本地址是之前分配的取整大小之和。按典型大模型的 4 种 value 大小算，取整后都是 8 KiB 的整数倍（419,840 → 425,984，84,480 → 90,112，377,856 → 393,216，76,032 → 81,920），segment 起点又按 4 MiB 对齐，所以常见副本地址实际都是 8 KiB 对齐的，offload 从副本直接写盘、promotion 直接读进副本都满足对齐。换了模型、value 很小时不一定成立：地址不对齐时，写入整段先拷进暂存区，读出整段先读进暂存区再拷贝，结果正确，只多一次拷贝。阶段 2 由 master 按 `SegmentInfo::alignment`（4 KiB）分配，就不再依赖 value 大小。
4. **segment 是否注册成 local engine 的固定缓冲区**：
   - **阶段 1 不注册**。prod 现在没有 promotion（11-11 普查），注册了也用不上。注册还会带来问题：固定缓冲区一直 pin 着页，memory engine 重启后旧 segment 的内存释放不掉，新的又要分配，host 有 OOM 的风险；而 local engine 只在 `Open` 时注册，要换就得重新 `Open`（prod 规模约 17 s，期间本机 SSD 不可用）。
- **阶段 2 视需要**：master 按 4 KiB 对齐分配后，promotion 才能直接读进 segment。如果实测 promotion 量大、逐次 pin 页的开销明显，再给 local engine 加运行时更换固定缓冲区的接口（io_uring 的已注册缓冲区可以运行时替换，5.15 也支持），memory engine 重启时只换这一块。
   - 远端读本机 SSD 时，数据读进 real client 自己的中转缓冲区，它可以照常注册成固定缓冲区，不受 memory engine 重启影响。
5. **重启后读到新内存**：memory engine 重启后，新的 MR 可能落在和旧进程相同的虚拟地址上。如果读者在 master 卸载旧 segment 之前拿到了旧副本的地址，之后又刷新了段描述、拿到了新的 rkey，就会读到新进程的内存，内容不是那个 key 的。1.x 也有这个窗口。独立进程形态下，memory engine 重启比 1.x 的 mc-client 重启少，而且 real client 会立刻卸载 segment，窗口更小，但仍然存在。可选的防护：
   - TE 的段描述带上 segment id，读者核对副本所属的 segment，对不上就当作 miss；
   - 每次启动把 segment 映射到随机的基址。

   这件事归 real client 和 TE，在 [real-client.md](real-client.md) 第 9 节第 4 条。
6. **只有 memory engine 的节点**（2026-11-16 讨论，暂缓）：以后很可能有节点只跑 memory engine、没有 real client。那时 engine 要自己连 master 注册和心跳、自己发现 master（etcd 的 master_view 或直连地址），每次启动用新的 client_id（内存每次都是新的；以后要身份不变，前提是 segment 改成跨重启保留的共享内存，身份存在里面）。调研结论：不链接 1.x 也能用今天的 master 协议，coro_rpc 按函数全名识别调用，2.0 声明同名桩函数即可。目前先保持经 real client 代理注册；监控已经不依赖 real client（4.5）。
7. **留给 real-client.md 定的约定**（已转入 [real-client.md](real-client.md) 第 6.1 节和第 9 节）（2026-11-16 review）：
- **`OnLost` 之后什么时候解除映射**：现在 `OnLost` 返回后连接就解除映射，要求 real client 在回调里同步停掉所有还在用这块内存的 offload 和 memcpy。engine 退出后，real client 持有的 memfd 和映射仍然让这块内存有效，可以改成等在途访问排空后再解除映射。
- **首次注册失败怎么办**：master 暂时不可用时，real client 应该自己重试 mount，只在不可重试的错误上回失败；否则独立进程的 `Open` 失败、进程退出，sidecar 重启后又要重新分配和预取。
- **mount 请求里 `SegmentInfo` 没有的字段**：1.x 的 `Segment` 还有 `name`、`host_id`，由 real client 填。
- **本机 sglang 读 SSD**：直接读进 dummy client 的缓冲区，还是先读进 real client 的对齐中转区再拷贝。地址不按 512 B 对齐时，local engine 会多拷贝一次（local-engine.md）。
