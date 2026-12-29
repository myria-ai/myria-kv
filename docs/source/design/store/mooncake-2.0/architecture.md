---
orphan: true
---

# Mooncake 2.0 架构设计：master 横向扩展

2026-11-13 · 架构设计说明 · 2026-11-18 改：去掉 cluster_root，改为 root 集群（4.2），master-router 见 [master-router.md](master-router.md)

## 1 背景与目标

sglang 集群会越做越大，以增强抗浪涌能力、扩大调度空间。mooncake 集群随之变大，要管理更多的内存和 SSD。单个 master 会在三个方面遇到瓶颈：

- **内存**：master 的内存随 key 数线性增长。11-06 的 1.7 亿 key 压测中，每个 key 约 0.73–0.75 KB，leader 峰值 133 GiB，standby 118 GiB。master 和 prefill、decode、mc-client 混部，很难单独留出一大片内存。
- **QPS**：集群变大、硬件变强后，对 master 的 QPS 要求变高。
- **锁冲突**：key 规模增长后，元数据的锁冲突会限制 CPU 效率。压测中出现过：分片 rehash 卡住请求（dev 已错开）、checkpoint 期间独占锁最长等待 3.8 s，另外还有 `client_mutex_`、`snapshot_mutex_` 等全局锁。

**目标**：把 master 按 key 拆成多个，每个 master 只管一部分元数据，让容量和吞吐随 master 数横向扩展。规划规模是 256 个 mc-client（容量估算见第 9 节）。

**QPS 目标只部分达成**：一个前缀的各页按 hash 分散到所有 master，所以单个 master 收到的 **RPC 次数基本不随 M 下降**，下降的是每次 RPC 里的 key 数（约为 1/M）和逐 key 的处理开销。内存和锁冲突随 M 线性改善。如果实测发现每次 RPC 的固定开销是瓶颈，再启用按前缀链分组路由（第 11 节），是否启用以阶段 3 的测量为准（第 13 节）。

## 2 第一版不做的事

| 不做 | 原因或替代 |
| --- | --- |
| local_first 分配 | **基本放弃**：经过分析和实践，local_first 会让 cache 在各节点之间倾斜（写入集中在接流量多的 prefill 节点上，它们的空间淘汰快，其他节点的空间闲置）。2.0 只做 random，跨 sglang 实例共享也更容易 |
| 扩缩容时数据不动的拆分与合并 | 扩缩容时数据不动，移动过的 vnode 在过渡期内先查新集群、没命中再查老集群，老数据自然淘汰（8.1，master-router.md 3.2） |
| 按前缀链分组路由 | 第一版只在接口和存储格式里预留路由字段（5.1），分组规则以后再定（第 11 节） |
| 跨 master 冗余 | 每个 master 是一对 Simple HA，近似认为一直在线 |
| memory engine 升级不丢数据 | 后续演进（6.4）；memory engine 已能跑成独立进程，首次上线用同进程 |
| 整对 HA 故障的自动处理 | 由运维触发（8.4） |
| 兼容 1.x 集群 | 2.0 不兼容老集群，也不兼容老 client：不做转发入口，master 和 client 一起冷升级。代价：升级后 cache 从零开始；1.x 留在 SSD 上的数据没有 vnode 信息，放置也按旧规则，2.0 不复用，升级时清空。因此要按集群挑低峰期整体升级，接受命中率逐步恢复 |
| 多租户（含租户配额） | prod 只有 `default` 租户，2.0 第一版不考虑多租户 |
| DRAM 和本地 SSD 以外的资源 | 第一版只支持 global segment（DRAM）加本地 SSD，也就是 prod 实际在用的。NoF、DFS（3FS）、CXL 暂不支持；DFS 是共享存储，和"资源只属于一个 master"冲突，需要单独设计 |

## 3 术语

| 名称 | 含义 |
| --- | --- |
| h | key 的 64 位 hash：`xxh64(key)`，用于 master 内部分片 |
| route_key | 可选的路由字段，由调用方提供（5.1） |
| rh | 路由 hash：有 route_key 时是 `xxh64(route_key)`，否则等于 h |
| vnode | `rh >> 52`，共 4096 个，组成 DHT 环。vnode 只用于把 key 路由到 master |
| cluster_id | 一个 master 的稳定标识，也就是今天一套 mooncake 集群的 etcd 命名空间 |
| root 集群 | 被指定存放 vnode_table 的那套集群，任何一套都可以作为 root（4.2） |
| vnode_table | vnode → cluster_id 的映射表，共 4096 项，带版本（epoch），存在 root 集群的目录下 |
| master | 一对 Simple HA（leader + standby），用 cluster_id 标识，承载多个 vnode |
| dummy client | sglang 进程里的 mooncake 客户端，经 IPC 访问本机 real client，不变 |
| real client | mooncake client 里负责路由与交互的模块，不属于任何 master，能访问所有 master（第 6 节） |
| local engine | mooncake client 里可插拔的本机 KV 存储（如 SSD 上的 bucket 文件），只提供 KV 接口，不涉及网络 |
| memory engine | mooncake client 里托管共享内存、供 RDMA 访问的模块，只属于一个 master |

## 4 总体模型

```
key（+ 可选 route_key）─xxh64─▶ rh ─rh>>52─▶ vnode（4096）─vnode_table─▶ master（HA 对）─▶ master 内部分片 xxh64(key) % S
```

不变式：

1. **资源只属于一个 master**：一台 host 上的 global segment（由 memory engine 注册）和 SSD（由 real client 的适配层代 local engine 注册）都只注册到同一个 master。
2. **key 的元数据和副本在同一个 master 下**：都在 key 所属 vnode 对应的 master 上，以及这个 master 名下的 client 上。
3. **vnode 只负责路由**：vnode 和 client 没有关系，master 在自己名下的所有 client 上随机放置数据。
4. **vnode 总数固定为 4096**：扩缩容和故障处理只修改 vnode_table，从不增删 vnode。

### 4.1 组件

| 组件 | 职责 | 和今天相比 |
| --- | --- | --- |
| master（一个 cluster_id） | 承载若干 vnode 的元数据，只管理自己名下的 client | 沿用今天的实现；不感知多 master，不校验 vnode 归属（2026-11-19 定，5.1） |
| memory engine | 属于一个 cluster_id，托管共享内存供 RDMA 访问，mount 和心跳（阶段 1 临时经 real client） | 从 RealClient 拆出，可独立进程，也可编进 real client 进程；首次上线用同进程 |
| local engine | 本机 KV 存储，空间分配、索引、淘汰在内部 | 从 RealClient 拆出，可插拔，不涉及网络 |
| real client | 含适配层（向 master 注册本地盘、offload、上报）；基于 C++ 的 master-router（watch root 的 vnode_table 和各 master 的 master_view），按 vnode 把请求转发到各 master | 沿用原名，职责收窄为路由与交互 |
| sglang worker（dummy client） | 经本机 real client 读写 | 不变 |
| 直连 master 的外部组件 | 如 sglang-router 的 cache affinity | 通过 master-router 接入（5.4） |
| 运维规划工具 | 按登记的 master 生成和修改 vnode_table，扩缩容时写入 previous、结束过渡期 | 新增 |
| etcd | root 集群的 vnode_table；各 master 的选主和 master_view 仍在各自的 etcd 上 | root 的目录下多一个 key |

**部署位置**：M 对 master 部署在哪些主机上，由管控部署平台选择。

### 4.2 etcd 布局

```
root 集群的 etcd：
  mooncake-store/<root>/master_view        root 的 leader（今天就有）
  mooncake-store/<root>/vnode_table        vnode → cluster_id 和版本，以及各 master 的地址（新增）
  /simple_ha/<root>/presence/<addr>        root 的选主（今天就有）
其他集群的 etcd（各自独立，或者和 root 共用）：
  mooncake-store/<B>/master_view
  /simple_ha/<B>/presence/<addr>
```

- **一个 master 就是今天的一套集群**：cluster_id、选主和 master_view 都不变。
- **其中一套被指定为 root**：只是它的目录下多一个 vnode_table。表里除了 vnode → cluster_id，还写着每个 master 的地址（它的 etcd 端点）。任何一套集群都可以作为 root。没有 vnode_table 就是 M=1，所有 vnode 都归 root 自己，和今天一样。格式见 master-router.md 第 3 节。
- **不用 cluster_root 的原因**（11-13 版曾经在所有 cluster_id 上面加一级 cluster_root）：
  - 老集群收编不进来。它的选主和 master_view 都在 `mooncake-store/<cluster_id>/` 下，加一级目录就得改布局、改它的 master 和 client 的配置。用 root 集群的方式，老集群不用改，在 root 的表里登记一下就加入了。
  - 所有集群依赖同一套 etcd，爆炸半径太大。现在各 master 的选主和 master_view 仍在各自的 etcd 上，root 的 etcd 只多一个很少变化的表，它故障时使用方继续用缓存的表（master-router.md 第 5 节）。
- **在役的 master 以 vnode_table 为准**：表里出现的 cluster_id 就是在役的 master。新 master 分到 vnode 之前不接流量。登记（上一条）只是给工具用的候选列表，router 不读它。
- **启动参数和 1.x 一样【2026-11-18 改】**：mc-client 的 `--master_server_address` 和 `--cluster_id` 填本机所在集群的，本机的内存和本地盘注册到这个集群（6.3）。成员集群的 mc-client 再加 `--root_master_address`、`--root_cluster_id` 指向 root；不加就是自己当 root。直连组件只需要 root 的地址。原来的做法（都填 root、另用 `--home_cluster_id` 指定自己的集群）见 master-router.md 第 2 节。
- **master 登记【2026-11-18 定】**：mc-client 启动时把自己集群的 master 地址登记到 root 的 etcd 上，vnode_table 由工具按登记分配，不用手填各 master 的地址；表发布后不允许新集群加入，等支持扩缩容再放开（master-router.md 3.1）。
- ~~**master 也要知道 root**~~（原为做 vnode 归属校验时）：master 不感知多 master 后不需要（2026-11-19）。
- **更换 root**：做法建议见 master-router.md 第 2 节。

### 4.3 全局操作

需要覆盖所有 master 的操作，由发起方广播到各 master，或者把各 master 的结果汇总：

- `RemoveAllObjects`：广播；
- admin 接口（如 `/get_segments_detail`、`GetAllKeys`）：逐个 master 查询后汇总；
- 监控：指标带 cluster_id 标签，面板按 master 聚合或拆开看。

多租户（含租户配额）第一版不考虑（第 2 节）。

## 5 路由

### 5.1 hash

- 使用 xxh64，seed 固定为 0，写进协议，永不改变。client 和 master 是两个二进制，不能用 `std::hash`。
- vnode 取路由 hash 的高 12 位（`rh >> 52`），master 内部分片取 key 自身 hash 的低位（`h % S`）：
  - 用高位和低位两部分：一个 master 只承载部分 vnode 时，它的 key 在内部分片上仍然均匀。如果两者都用低位，一个只分到 128 个 vnode 的 master，用 `h % 1024` 计算分片时只能用到 1/8 的分片；
  - 内部分片用 key 自身的 hash：共用一个 route_key 的 key 不会挤进同一个分片。
- **预留路由字段**：
  - 调用方给每个 key 一个 route_key，由 master-router 算出 vnode（`xxh64(route_key) >> 52`）。没有 route_key 时用 key 自身。
  - 第一版的规则是每页都用自己的 key。
- **master 不感知多 master：请求暂时不带 vnode**：master 的请求和元数据都和今天一样，不带、不记 vnode，也不校验归属；扩缩容靠表里的 previous（8.1），不需要 master 参与。第一版 route_key 就是 key 本身，vnode 随时能从 key 算出来，不记也不丢信息。下面原来的设想（2026-11-18）留待以后按 session 放置、指定集群时再做。
  - ~~**请求带 vnode，不带 route_key**~~（2026-11-18 定，11-19 暂缓）：所有按 key 访问的请求，每个 key 带上它的 vnode（2 B）。master 不重新计算，直接按它校验归属、记进元数据。这样：
    - route_key 的规则怎么变（block 标识、session id、指定集群），都只改调用方，master 和存储格式不变；
    - master 和 SSD 上的每个 key 都记着自己的 vnode，迁移时按记下的 vnode 挑 key，不用知道当时的 route_key 是什么。只看 key 本身是算不出 vnode 的，用 session id 放置时尤其如此。
  - 字段先预留，为以后按前缀链分组路由做准备（第 11 节）。原来认为下面三处以后再加的代价很大，第一版就要支持；2026-11-19 定为暂不做：
    - 所有按 key 访问的请求（Put、Get、Exist、Remove 等）都带每个 key 的 vnode；
    - master 的元数据给每个 key 记下它的 vnode（2 B），Simple HA 的 WAL 和 checkpoint 也一并复制；
    - SSD 上的每个 key 也记下 vnode：适配层把它作为 `meta` 经 local engine 的 `SubmitPut` 写入（6.2）。迁移时要按 vnode 删除数据，rescan 时也要知道每个 key 属于哪个 vnode，都离不开它。
  - 启用分组规则后，这个规则必须全集群统一，并写进路由规范（5.4）。否则同一页会被存到两个 master 上，命中率会悄悄下降。
- **hash 的输入**：只用 route_key（未提供时用 user_key），tenant 不参与。
  - 两个 tenant 的同名 key 会落到同一个 master，master 内部仍按 tenant 分开存放，不会混在一起。
  - master-router 和直连组件因此不需要知道 tenant。
  - 开启 group 语义时，可以直接把 group id 当作 route_key。
- **route_key 的取值由调用方决定**：最常见的是 kv object 的 block 标识（随机分散到所有集群）。以后可以是 session id（一组数据随机放进同一个集群），也可以直接指定集群。指定集群时 vnode 填保留值 `kPinned`（0xFFFF），master 不校验归属，迁移也不动它（master-router.md 4.1）。

### 5.2 vnode_table

- 4096 项加一个 epoch，存在 root 集群 etcd 的**同一个值**里，原子更新。格式见 master-router.md 第 3 节：vnode 写成区间，epoch 就是表的 `version`。
- 表的内容由**运维规划工具**生成，client 只读不算，算法只在工具里，可以随时改。不让 client 用公式计算有两个原因：
  - 用 hash 计算放置时，各 master 分到的 vnode 数有随机偏差。M=11 时标准差约 5%，最多和最少相差约 ±8%，而最弱的 master 决定前缀命中率。
  - 算法一旦写进 client 就改不了，而 client 很难升级。
- **每个 master 分到的 vnode 数和它的资源容量成正比**，这样各 master 的写入量和容量匹配，淘汰速度一致。

### 5.3 real client

- 启动时读取 vnode_table，之后 watch 更新。etcd 不可用时继续使用本地缓存。
- 批量请求按 master 拆分后并行发送，再按原顺序合并结果。一个前缀的各页会分散到多个 master，延迟取决于最慢的那个。
- ~~master 校验每个 key 的 vnode 是否归自己，不归自己的返回 `WRONG_SHARD` 和当前 epoch~~：master 不感知多 master，不做（2026-11-19）。client 用了旧表时，最多查错 master 得到 miss（8.0）。
- **部分 master 失败**：对可恢复的错误（连接失败、超时、切主中）在约 1 s 的截止时间内重试，之后按失败处理。结果逐 key 返回：读算 miss，写算没缓存上。持续失败的 master 短时间内快速失败，不再让每个请求都等满窗口。
- **epoch**：表的 `version`。real client 只靠 watch 更新表（各 client 收到新表的时间相差约 20 ms），迁移期间允许短暂不一致（8.0）。原来设想的 master 按 `WRONG_SHARD` 通知刷新不做（2026-11-19）。

### 5.4 直连 master 的组件与 master-router

**绕过 mc-client 直连 master 的组件都必须按 vnode 路由**，否则只能查到一个 master 上约 1/M 的 key。因此以下这套路由规则是跨语言的公开规范：

- hash 函数和 seed；
- vnode 取哪几位；
- vnode_table 的格式和在 etcd 里的位置；
- master 的发现方式；
- 过渡期的 `previous`：读先查新集群，没命中再查 previous（8.1）。（原来列的 `WRONG_SHARD` 的语义，master 不感知多 master 后不需要。）

sglang worker 不在此列：它经 dummy client 访问本机的 real client，由 real client 负责路由。

**直连组件盘点**：

| 组件 | 现在怎么直连 | 2.0 需要什么 |
| --- | --- | --- |
| sglang-router-pro（Rust） | cache affinity 按 key 查询：用 Rust 自己实现了 coro_rpc 帧格式（`rpc/wire.rs`），另外调用 HTTP `/batch_query_keys`；通过 `--mooncake_cluster_id` 的 master view 发现 master，假设只有一对 HA（`--mooncake_master_total=2`） | 按 vnode 路由，改用 master-router |
| 服务管控平台 | 从 etcd 读 `mooncake-store/<CLUSTER_ID>/master_view`，访问 admin 端口 9003 | 只需要适配 etcd 布局（4.2） |

**接入方式：C++ 的 master-router**（详见 [master-router.md](master-router.md)，2026-11-18 改）

- 所有访问 master 的地方都通过 master-router 拿 master 地址，不再各自实现发现逻辑。master 地址、切主和多 master 只在 master-router 里处理。
- **master-router 是轻量的**：它只负责读 vnode_table、发现各 master 的 leader、按 route_key 查出所属的 master 和它的 leader，以及订阅切主和表的更新（以回调通知）。批量请求的拆分合并、重试和快速失败不在 master-router 里，由使用方自己做（real client 按 5.3）。
- C ABI 放在独立的 `libmooncake_master_router.so` 里，只依赖 ylt 和 xxhash，Rust 等其他语言用 dlopen 调用。不放进 `libmooncake_store.so`，因为那个库会带上 TE、RDMA 等一大串依赖。
- **接入顺序**：先在 2.0 的 real client 上跑通，再用到 memory engine（阶段 2 直接注册时），最后推广到其他组件。sglang-router 由它的维护方接入；改用 master-router 后，它可以去掉自己连 etcd 找 master 的两处代码，`wire.rs` 仍用于查询 key。

## 6 mooncake client：real client、local engine、memory engine

目标：持有数据的模块要简单稳定、很少升级；经常变动的逻辑放在 real client 里。

### 6.1 模块与职责

sglang（prefill、decode）侧仍然只看到 dummy client，经 IPC 访问本机的 real client，这部分不变。mooncake client 拆成三个模块：

| 模块 | 职责 |
| --- | --- |
| **real client** | 沿用原名，负责路由与交互：服务本机 dummy client；通过 master-router 向各 master 发元数据请求；内存副本用 RDMA 直接读写，SSD 副本向所在 host 的 real client 发远程读；接收远端的读请求并调用本机 local engine。内含**适配层**：持有 local engine，负责向所属 master 注册本地盘、心跳、上报容量、执行 offload（从 memory engine 读出、写入 local engine 后通知 master）、转发淘汰事件、rescan 上报、维护归属信息 |
| **local engine** | 可插拔的本机 KV 存储，只提供 KV 接口（6.2），不涉及网络，也不和 master 交互。实现可以是 bucket 文件后端，也可以是内存模拟、Redis、LevelDB 等。空间分配、索引和淘汰都在 engine 内部 |
| **memory engine** | 托管共享内存，供 RDMA 访问：分配 global segment 并做 NUMA 绑定；带 TE 的被访问端（注册 MR、提供握手端口）；向所属 master mount 内存 segment、维持心跳。不做空间分配，空间由 master 分配。阶段 1 临时先向 real client 注册，由 real client 按今天的 master 协议代为 mount 和心跳（memory-engine.md） |

- **进程形态**：memory engine 可以是独立进程（自己的 TE 实例，像 dummy client 一样主动连接 real client 监听的 unix socket，把 memfd 和布局交给它），也可以编进 real client 的进程（共用 TE 实例）；real client 和 local engine 在同一个进程里。**首次上线用同进程**（2026-11-17 定）：部署和 1.x 一样，改动最小。独立进程的好处是 real client 重启或升级时，这台 host 的内存照常可被远端读写（memory-engine.md 4.4），以后再切。模块之间只通过 6.2 的接口交互。
- **memory engine 和 local engine 在 master 那边分别注册、各自心跳**（local engine 由适配层代为注册）。协议上分开，memory engine 和 real client 各自的重启互不影响注册。**阶段 1 临时方案**：master 接口保持今天的样子，memory engine 先向 real client 注册，由 real client 代为 mount 和心跳；阶段 2 改 master 时换成上面的最终方案（第 13 节）。
- **local engine 不提供远程访问**：远端读请求由 real client 接收，再调用本机 local engine。
- **real client 不属于任何集群**：它通过 master-router 访问所有 master，按 key 把请求分到各 master。归属是资源的属性：memory engine 的内存 segment、local engine 的本地盘注册在哪个集群。`--cluster_id` 指的是这台 host 的资源注册到哪个集群（和 1.x 一样；原来另用 `--home_cluster_id`，2026-11-18 去掉）。
- **后续要支持不带 local engine 和 memory engine 的 real client**：它只访问数据，不贡献资源，只需要 root 的地址，不向任何 master 注册，也不发心跳。master 在 Put 路径上用 client_id 只做两件事：核对 PutEnd、PutRevoke 和 PutStart 是同一个 client 发的，以及记录 host_id。没完成的 PutStart 按 `put_start_discard_timeout` 清理，不依赖心跳（1.x 的 `MasterService::PutStart`、`PutEnd`）。
- **已实现（2026-11-18，real-client.md 6.3）**：
    - 注册和心跳（`MasterSession`）只在有资源时建立：有 memory engine（`--memory_engine_socket`，或 `--global_segment_size` 大于 0），或者有本地盘（disk tier）；
    - 数据路径对所有集群一视同仁，home 也一样，都从 master-router 取 leader，不借用注册会话的连接；
    - 没有 local engine 时（不给 SSD 目录），实例 id 不持久化，每次启动新生成。
- memory engine 和 Transfer Engine（TE）都叫 engine，文档和交流中始终写全称。local engine 的内存实现只供本机按 key 读写，和 memory engine 不是一回事。

### 6.2 接口

**local engine**（纯 KV 接口，所有实现必须支持）：**全异步，engine 自己起线程**：`Submit*` 提交即返回，处理和回调在 engine 的 IO 线程上，put 组装等短的数据处理在 worker 线程上，淘汰通知和以后的 compaction 在回收线程上，索引只归 IO 线程（local-engine.md 3.3）；调用方不驱动任何东西。对外是回调，real client 内部用协程（`co_await`）包一层。

| 接口 | 说明 |
| --- | --- |
| `SubmitPut(key, value, meta, ttl)` | `meta` 是对 engine 不透明的小段数据，例如 vnode 标签（2 B），原样保存。`ttl` 是保护期，见下。不同 put 之间不保证完成顺序，同一 key 最后提交的生效 |
| `SubmitGet(keys, 目标缓冲区)` | 读到调用方给的缓冲区，逐 key 回调；key 不存在返回 NOT_FOUND，不能返回错误数据 |
| `SubmitDelete(keys)` | 上层主动删除，例如迁移后按 vnode 清理（8.1） |
| `SubmitScan()` | 分批返回 key、meta、size、ttl，用于 rescan |
| `GetStats()` | 容量和已用空间 |
| `EvictionListener`（Open 时注册） | engine 可以自己淘汰，但每淘汰一批，都要**先**通知调用方（含 key、meta、size）并等待回答；回答 OK 后这批 key 才变成不可读。回答是异步的，等待期间读写照常 |

**2.0 线程原则**：从上到下都异步。今天的 mc-client 虽然 RPC 入口是协程，但下面是同步阻塞调用（`syncAwait` 调 master、pread、`std::mutex`、`sleep_for` 循环），只能靠线程池去等，prod 一个进程 199 个线程。2.0 各模块自己起少量、固定数目的线程（local engine 是 1 个 IO 线程、4 个 worker 线程和 1 个回收线程），不再按请求或按阻塞调用开线程池；所有线程上禁止阻塞调用，等待的步骤挂起后由事件唤醒。

保护期 `ttl`：是"写入后多久内不淘汰"，不是过期时间，到期也不会被删除。

| ttl | 语义 | 约束 |
| --- | --- | --- |
| `0` | 由 engine 的淘汰策略自动处理 | 默认 |
| 有限值（如 5 min） | 写入后这段时间内不淘汰 | **系统扛不住时例外**：写入没有空间、又没有别的数据可淘汰时，按保护期结束的先后淘汰。按水位的主动淘汰不动受保护的数据 |
| 永久 | 不淘汰，只能 delete 删除，用于实例 id 这类内部 meta | **保证**：所有实现都必须做到。总量设上限，超出时 put 返回空间不足 |

- 同一个 key 再次写入时，保护期按新的 ttl 从这次写入重新计算。
- 按整块淘汰的实现（如 bucket 文件后端）要按保护期分开存放，避免一块里混着受保护和不受保护的数据。这是 engine 内部的事。
- 和 master 上内存副本的 hard pin、soft pin 是两回事，二者的对应关系以后需要时再定。

淘汰通知的约定（沿用现有 bucket 后端的语义）：

- **先通知、后不可读**：适配层在回调里同步通知 master，master 停止路由读请求后，engine 才让 key 不可读、再删除数据。通知失败时 engine 恢复这批 key，稍后重试。否则 master 会继续把读请求路由过来，产生大量 NOT_FOUND。
- 只报告 engine 主动淘汰的 key，delete 不触发；永久保存的 key 不会出现在通知里。
- 写入同理：put 成功、数据可读之后，适配层才通知 master；通知失败时适配层调用 delete。

接口签名和实现细节见 [local-engine.md](local-engine.md)。

**模块之间与对外**：

| 调用方 → 被调用方 | 接口 |
| --- | --- |
| memory engine → master | mount / unmount 内存 segment、Ping，切主后 remount（阶段 1 临时由 real client 按今天的协议代做） |
| memory engine → real client（阶段 1 临时） | 注册、注销内存 segment，由 real client 转给 master |
| memory engine → real client（适配层） | 交出共享内存（独立进程：经 unix socket 传 memfd 和布局；同进程：指针）和存活状态，供 offload 读内存、promotion 写内存 |
| real client（适配层）→ master | 注册本地盘、Ping、上报容量、领取 offload 任务和通知完成、淘汰通知、rescan 上报、按 vnode 删除（8.1） |
| real client → 远端 real client | SSD 远程读：`BatchRead`（读出后推送到调用方缓冲区）、`GetCapabilities`（版本和能力位）。今天远程读用的中转缓冲区和回收机制（`gc_ttl`、`release_offload_buffer`）由 real client 接管，并发上限和缓冲区大小留到详细设计 |
| real client → 各 master | Put、Get、Exist、Remove 等元数据请求 |

两条边界规则：

- **local engine 和 memory engine 不知道路由**：不读 vnode_table。local engine 只把 meta 原样保存。
- **real client 不知道资源细节**：不碰 local engine 的存储格式，也不管内存怎么分配。

### 6.3 实例身份与归属

- **实例身份由 real client 决定**：real client 生成一个实例 id，注入给 memory engine 和适配层，两者注册时都带上它。master 按实例 id 把内存 segment 和本地盘配成一对，offload 任务只在同一实例内下发（内存 → 同实例的 local engine）。real client 由此控制两者的耦合关系。阶段 1 master 接口不变，实例 id 就是今天协议里的 client_id，real client 用它同时注册内存 segment 和本地盘。
- **实例 id 要跨重启稳定**：real client 首次启动时生成，以永久保存（ttl=永久）的 key 写进 local engine 的保留 key 空间，以后重启读回沿用。这样重启后 local engine 里的数据仍能对上同一个实例；memory engine 是独立进程，real client 重启后也能用同一个 id 重新配对。
- **同一实例的两部分必须属于同一个 master**：master 校验，实例 id 已绑定到别的 cluster_id 时拒绝注册。一台 host 上可以有多个实例（如同机混布的 prefill 和 decode），各自配对，可以属于不同的 master。
- **归属信息**：适配层以同样方式在 local engine 里记录实例 id 和所属 master 的 **cluster_id**（不能是 IP），和数据同生命周期。保留 key 空间用一个不会和数据 key 冲突的前缀（数据 key 都是 `tenant\0user_key` 形式），rescan 时适配层按前缀跳过，不上报给 master。重启时读回，回到原 master。要加入另一个 master，先清空 local engine。
- **归属信息描述的是资源，不是 real client**（6.1）：没有 local engine 和 memory engine 的 real client 不记录也不检查归属。已实现（2026-11-18，real-client.md 6.3）。不检查的话，重启时误改了 `--cluster_id` 会有两个后果：
  - 盘上的 key 被报给新的 master，但这些 key 按 vnode 仍路由到原来的 master，结果读不到，空间也白占着；
  - memory engine 是独立进程时，同一块内存 segment 会同时挂在新旧两个 master 上。旧 master 清掉它之前（最长 `client_ttl`），读旧 master 的 key 可能读到新 master 写进去的数据。
- 归属就是启动参数 `--cluster_id`，和 1.x 一样（2026-11-18 改）。local engine 为空（第一次启动）时记下它；以后和记录不一致就拒绝启动。原来用 `--home_cluster_id` 另给、不给就取 root，新机器第一次启动忘了填会被记成 root，而且不报错。

### 6.4 后续演进

1. **memory engine 拆成独立进程**：代码已经做了（6.1），首次上线先用同进程，以后切到独立进程。
2. **memory engine 升级不丢数据**：独立进程很少升级，这个需求优先级很低，做法见第 11 节。
3. **local engine 重启免 rescan**：重启后在 TTL 内用同一个实例 id 重新注册，master 保留它的 LOCAL_DISK 副本，engine 直接加载自己的索引恢复服务。local engine 不单独拆进程：重启时盘上数据不丢，只是短暂不可用。

## 7 master 内部

master 的主体沿用今天的实现：分配、内存淘汰（水位仍按整个 master 计算）、eager offload、SSD 淘汰通知、Simple HA 都原样复用，范围限定在本 master 名下的 client。需要新增或修改的部分：

| 改动 | 说明 |
| --- | --- |
| ~~vnode 归属校验~~ | 不做：master 不感知多 master（2026-11-19，5.1） |
| ~~每个 key 记录 vnode~~ | 暂不做（2026-11-19，5.1） |
| ~~请求带 vnode~~ | 暂不做（2026-11-19，5.1） |
| 内存和本地盘分开注册（阶段 2） | 内存 segment 由 memory engine 注册、本地盘由适配层注册，各自心跳；按实例 id 配对，offload 任务只在同一实例内下发；同一实例 id 绑定到别的 cluster_id 时拒绝注册（6.3） |
| ~~迁移后的清理~~ | 不做：老数据自然淘汰（2026-11-18，8.1） |
| 去掉分配策略配置 | 去掉 `--allocation_strategy`，只有 random：在本 master 名下的资源里随机或按空闲比例挑选 |
| 全局操作 | `RemoveAllObjects`、admin 接口按 master 广播或汇总，指标带 cluster_id 标签（4.3） |

## 8 扩缩容与故障

### 8.0 迁移期间的一致性原则

vnode 迁移期间，各 client 手上的表可能暂时不同，同一个 vnode 的 key 可能被不同的 client 发给不同的 master（master 不感知 vnode）。这**只影响命中，不影响正确性**：

- 租约和副本描述由各自的 master 发放；
- 数据只在各自 master 名下的 client 上；
- 所以不会读到错误的数据，最多是 miss，或者同一个 key 在两个 master 上各存一份，被淘汰前多占一些空间。

因此迁移不需要分布式事务，也不需要两阶段切换。

### 8.1 扩容：新 master 带着新 client 加入

1. 拉起一对新的 HA master，它的新 client 都 mount 到它上面，并登记它的 master（master-router.md 3.1）。
2. 运维规划工具按容量比例，从现有 master 中一次挑出要移动的 vnode 交给新 master（增量分配，移动最少），这些 vnode 的 `previous` 填原来的集群，写入新的版本。
3. real client 收到新表后，这些 vnode 的写入改到新 master；读（exist、get）先查新 master，没命中再查 previous。
4. 老数据不搬、不删，在老集群上按正常淘汰回收。"只在 previous 命中"的 key 降到阈值以下（或到了最长期限）后，工具发布不带 previous 的表，过渡期结束。

细节见 master-router.md 3.2，2026-11-19 已实现并在测试环境上验证（扩容、结束过渡期、缩容、被移出的集群重新登记进候选区）。master 不改，也不感知多 master（5.1）。

**代价【已接受】**：过渡初期新 master 几乎是空的，一批里有 key 落在移动过的 vnode 上时要多串行查一轮 previous，这一批的延迟接近翻倍；老 master 多承担这些查询。不作废数据，命中率基本不降。

**原来的做法（2026-11-18 前）**：被迁走 vnode 上的数据作废（M 扩到 M+1 约损失 1/(M+1)，M=8 时约 11%），分批迁移以摊开损失；旧 master 删除被迁走 vnode 的元数据，并通过任务通道通知名下的 client 按 `meta` 里记的 vnode 清理 SSD 上的孤儿数据。现在都不做：数据不作废、一次移完、master 不删不清，全靠自然淘汰。

### 8.2 减容

和扩容一样，也是 vnode 转移，vnode 总数不变（4096）：把待下线集群的 vnode 一次转给其余集群，`previous` 填待下线的集群。这些 vnode 在新集群上照常有写入；读先查新集群，没命中再查待下线的集群。过渡期内待下线的集群继续服务读，不接收新写入，结束条件和扩容相同；之后它下线，机器要留用的，清盘后以别的集群的 `--cluster_id` 重新加入。拆分一个集群也用这套机制。细节见 master-router.md 3.2。

### 8.3 leader 故障

master 内部由 Simple HA 切换，vnode_table 不变，和今天一样。

### 8.4 整对 HA 故障

leader 和 standby 同时挂掉的情况极少。处理方式是：

- vnode_table 不变，不删 vnode；
- 由运维用同一个 cluster_id 拉起一对替换的 master；
- 它名下的 client 重新注册：本地盘的数据通过 rescan 找回；**内存副本找不回来**，因为它们的元数据随 master 一起丢了，新 master 会从头分配这些内存 segment。eager offload 下内存对象大多已有 SSD 副本，所以主要损失的是读取速度，不是命中。

不删 vnode 的原因：SSD 数据在 client 上，master 挂掉后还在。删掉 vnode 会让这些数据作废，留下闲置的 client，master 恢复后还要再迁移一次。

在恢复之前，这个 master 负责的 vnode 全部 miss，写入直接跳过。

### 8.5 容量配平

- 运维按 master 观察淘汰闲置时间的指标：内存看 master 上的统计，SSD 看 mc-client 上的统计。
- 哪个 master 淘汰快，就给它加 client。
- 也可以用规划工具微调各 master 的 vnode 份额，但被调走的 vnode 数据会作废，应尽量少用。

## 9 容量估算

基准参考（8 节点实测与 24 节点外推）：

| 规模 | mc-client | key 数 | leader RSS | standby RSS |
| --- | --- | --- | --- | --- |
| 8 节点集群（实测） | 8 | 约 1.1 亿 | 140–149 GiB | 88–92 GiB |
| 24 节点集群（SSD 扩 3 倍，外推） | 24 | 约 3.3 亿 | 约 420–450 GiB | 约 270 GiB |

一个 master 对能扛住 24 节点（约 3.3 亿 key）的规模，大内存节点放得下。

**单个 master 的内存暂不设上限**。master 数 M 由每个 master 承载的 key 数决定。checkpoint 同步、UNMOUNT sweep、standby 回放积压这些开销都随 key 数增长，因此以约 3.3 亿 key（约 24 个 client）作为单个 master 的参考上限：

- 256 个 client 约 35 亿 key，需要约 11 个 master；
- vnode 份额按容量分配，M 不必是 2 的幂。

**M=1 是合法配置**：vnode_table 全部指向同一个 master 时，2.0 和今天的单 master 等价。小集群（如 8 个 client）可以一直这样部署；实施时先在单 master 下完成 client 拆分和路由改造，再扩到多个 master（第 13 节）。

**连接与 etcd 负载**：每个 real client 和直连组件都连所有 master，master-router 在 root 的 etcd 上 watch vnode_table，在各 master 的 etcd 上各 watch 一个 master_view（master-router.md 第 5 节）。256 个 real client、M=11 时，每个 master 约 260–300 条客户端连接；root 的 etcd 上约 300 个 watch，加上 root 自己的 master_view，约 600 个；其他 master 的 etcd 上各约 300 个。vnode_table 只在扩缩容时变化，master_view 只在切主时变化，watch 流量可以忽略。

## 10 待定问题

1. 扩缩容过渡期的结束条件（阈值、最长期限，master-router.md 3.2）；更换 root 的做法（4.2）。

## 11 后续议题

- **数据不动的拆分与合并**：需要让副本放置和路由单位对齐，比如内存按 vnode 切成子 segment，SSD 的每个 bucket 只存一个 vnode 的 key。
- **按前缀链分组路由**：同一条前缀链的若干页使用同一个 route_key，落到同一个 master 上。这样可以：
  - 减少扇出：每个请求访问的 master 少了，单个 master 收到的 RPC 也少了；
  - 降低尾延迟；
  - 缩小一个 master 挂掉时截断前缀的范围。

  sglang 拿到这个 key 很容易：页 hash 是一条 sha256 链，配置 `hicache_storage_pass_prefix_keys=true` 后，存储后端能收到全部祖先页的 hash（`extra_info.prefix_keys`）。设计规则时要注意两点：
  - route_key 只能由页在链上的位置和内容决定，不能用请求 id，否则读同一前缀的请求会找错 master，同一页也会存成多份。
  - 整条 prompt 共用第一页的 hash 会产生热点：同一个部署的第一页大多是相同的对话模板或系统提示词。可以考虑"前 H 页各用自己的 hash，之后每 B 页一组"，H 和 B 按实际负载来定。

  启用之前，先测量扇出的实际代价：比较每次 RPC 的固定开销和逐个 key 的开销。
- **元数据压缩**（可选优化）：降低每个 key 的内存，让一个 master 承载更多 key，或者减少 M。压缩空间主要在三处：
  - 约 95% 是 SSD key；
  - key 长 110 B，其中 64 位十六进制的 page hash 转为二进制只要 32 B；
  - 前缀 `default\0<tag>_<model>_` 在大量 key 之间重复。

- **memory engine 升级不丢数据**（第一版已是独立进程）：可以做到，需要四个条件：
  1. 共享内存放在 host 级别的具名文件里（tmpfs 或 hugetlbfs，通过 hostPath 挂载），进程退出、pod 重建都不释放；
  2. 新进程重新注册 MR 时保持远端地址不变（如 `ibv_reg_mr_iova` 指定原 iova），rkey 变化由远端刷新 TE 元数据处理；
  3. 用同一个 segment id、大小和基址 remount，升级前通知 master 保留 segment，以免超过 `client_ttl` 被清理；
  4. 远端断开后重连新的握手端点。

  进一步可以让新旧进程并存交接，隐藏注册 MR 的耗时（不用大页时 256 GiB 约几秒到十几秒）。整机重启仍会丢数据。

## 12 代码组织

- **全新开发**：2.0 的代码放在顶层新目录 `mooncake-store-v2/`，和 1.x 的 `mooncake-store/` 并列、区分明显，按 2.0 的模块边界组织，不在 1.x 的 `mooncake-store` 上改，原来的引擎不受影响。
- **按需拷贝，拷完不再关联**：开发到某个特性时参考 1.x 的逻辑，能复用的直接拷过来，从当时最新的 dev 拷。之后两边独立演进，没有同步义务。
  - 代码和对应的测试一起拷；Simple HA 这类大而且经过线上验证的模块整块拷贝，只改接口相关部分，不重写。
  - 被拷文件的文件头注明来源文件和 commit（如 `// copied from mooncake-store/src/storage_backend.cpp @ 5039f673`），并登记在 `mooncake-store-v2/COPIED.md`，方便追溯。
  - 每个子文档的"现状"一节列出 1.x 里必须保留的语义，评审时逐条核对。
- **定期 review 主线修改**：定期查看 dev 上 `mooncake-store` 的新提交（从上次 review 到的 commit 开始），逐个判断 2.0 的当前代码里是否存在同样的问题：
  - 不涉及（2.0 没有这个功能）：记一笔，跳过；
  - 2.0 已经覆盖：记一笔；
  - 2.0 也有这个问题：在 2.0 里按 2.0 的代码单独修。

  review 到的位置和每个提交的结论记在 `mooncake-store-v2/UPSTREAM_REVIEW.md`。
- **依赖边界**：transfer engine、`mooncake-common`、`extern` 等公共组件直接依赖，不拷贝；它们的变化通过 Myria-KV v2 合入 dev 的时机控制。2.0 不链接 1.x 的 store 库，使用自己的 CMake target 和产物名（如 `mooncake_master_v2`、`mooncake_client_v2`）。
- **sglang 侧接口不变**：dummy client 的 IPC 协议，以及 `store_py`/pybind 的 API 保持兼容，sglang 不需要修改。

## 13 实施分期

分配策略默认 random，不再做 local_first 的对比验证。**先改造 mooncake client，再做多 master**：client 改造完成后，多 master 只涉及 real client（和 master），local engine 和 memory engine 不用再改。

| 阶段 | 内容 | 验收 |
| --- | --- | --- |
| 1 client 拆分 | 在今天的单 master 上实现 real client、local engine、memory engine（按第 12 节全新开发）；master 接口不变，memory engine 临时向 real client 注册，由 real client 按今天的协议代两个 engine 注册和心跳；local engine 接口（含 `meta`、`ttl`、淘汰通知，见 [local-engine.md](local-engine.md)）；实例 id 与归属信息 | 和 1.x 功能、性能持平；bucket 文件后端和内存模拟两种 local engine 都能跑通 |
| 2 路由与 master | master-router（含 C ABI，已做）；root 集群的 vnode_table（4.2）；real client 按 vnode 把请求分到各 master（已做，单测覆盖两个 master，master-router.md 6）。**不做 master 的扩缩容，master 协议和线网一致**：请求不带 vnode，master 不做归属校验；route_key 就是 key，vnode 以后随时能从 key 算出。沿途下蛋：每一步都能单独上线。以后再做：内存和本地盘分开注册、memory engine 直接注册、vnode 归属校验和 `WRONG_SHARD` | M=1 下和阶段 1 持平；M≥2 用今天的 master 读写正确；sglang-router 通过 master-router 查询结果正确 |
| 3 多 master | master 登记和运维规划工具（`mooncake_vnode_table`，只给已登记的 master 分配 vnode，已做，master-router.md 3.1）；多 master 部署；部分 master 失败的重试与快速失败；测量批量 RPC 的固定开销和逐 key 开销 | 测试环境 M≥2 的读写、切主、整对故障恢复；根据测量决定是否启用分组路由 |
| 4 扩缩容 | 表的 previous；移动过的 vnode 先查新集群、没命中再查老集群；C ABI 的 `lookup_all`；工具的发布和结束过渡期（master-router.md 3.2）（2026-11-19 已做，单测和测试环境验证过） | 扩容、减容、拆分时无错误数据；扩容的过渡期内命中率基本不降 |

为了让阶段 2 之后不再改 local engine 和 memory engine，阶段 1 就要守住两点：

- **两个 engine 不自己发现 master**：要注册到哪个 master（地址和 cluster_id）、用哪个实例 id，都由 real client 注入。以后 master 地址的来源从单 master 换成 root 集群的 vnode_table，只改 real client。
- **engine 接口和存储格式一次到位**：memory engine 的注册接口在阶段 1 就按最终形态定义，阶段 2 只是把注册对象从 real client 换成 master（新增一个实现，内存管理不变）；实例 id、`meta`（阶段 1 写入的 vnode 可以先按规则算好，单 master 下不使用）都在阶段 1 定型，后面不再改 engine 的接口。

## 附录：讨论中否决的方案

| 方案 | 否决原因 |
| --- | --- |
| local_first 分配（含"本地 master + hash master 最多查两个"、hash master 上的指针等配套设计） | cache 在各节点之间倾斜：写入集中在流量多的节点，它们淘汰快、其他节点空间闲置。按 hash 均匀分散的 random 没有这个问题 |
| 一个 segment 按 M 切片，或由协调者租借空间块 | 违反"资源只属于一个 master" |
| 每次读都发给所有 master | QPS 放大太多 |
| client 用公式计算 vnode 放置 | 份额有随机偏差；算法写死在 client 里，改不了（5.2） |
| master 整对故障时删除它的 vnode | 数据在 client 上本可以找回，删 vnode 反而让它作废（8.4） |
| hash 函数用 `std::hash` | 不同二进制之间结果不保证一致 |
