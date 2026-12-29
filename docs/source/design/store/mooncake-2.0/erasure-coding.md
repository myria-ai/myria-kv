---
orphan: true
---

# Mooncake 2.0 SSD 层 EC（跨主机 bucket 条带）

2026-11-26 · 设计说明 · 相关：[cross-host-replica.md](cross-host-replica.md)、[local-engine.md](local-engine.md)、[real-client.md](real-client.md)

## 1 背景与目标

| | 单副本（`off`） | 双副本（`mem1_ssd2`） | EC（本文，k=6） |
| --- | --- | --- | --- |
| SSD 有效容量 | 1× | 0.5× | k/(k+1) = 0.857× |
| SSD 写放大（DWPD） | 1× | 2× | (k+1)/k = 1.17× |
| 一台 local engine 故障时的读 | 未命中 | 读另一份 | **解码读：比正常读多 1 次 RPC，不查 master** |
| 故障后恢复 | — | — | master 发起 bucket 级重建：P 用 parity 恢复出数据，写成普通 bucket，回收 parity；按新鲜度、限流 |
| 内存层 | 1 份 | 1 份 | 1 份（不保护） |

- 线上问题：双副本使 SSD 容量减半，保留时间变短，命中率下降约 5 pt；DWPD 偏高。
- 目标：
  - 容忍**一台** local engine 故障（进程、整机、盘）；
  - 容量代价接受 k/(k+1)；
  - 故障时 IO 路径的网络延时**只多一次 RPC**：第一次正常读失败后，立即发解码读。如果读方已经知道这台主机故障，就跳过第一次读，直接发解码读。

```mermaid
flowchart LR
    A["正常读 data bucket"] -->|成功| OK["返回"]
    A -->|失败| D["解码读：并行读 parity + k−1 个成员的同一区间"]
    K["读方已知 owner 故障"] --> D
    D --> X["读方 XOR"] --> OK
```

## 2 总体结构

```mermaid
flowchart LR
    subgraph hosts["同一 master 名下的主机"]
        X1["X1: data bucket a17"]
        X2["X2: data bucket b42"]
        Xk["...X6: data bucket f08"]
        P["P: parity bucket<br/>header + 成员 meta 副本 + XOR body"]
    end
    M[("master<br/>BucketManager 线程")]
    X1 & X2 & Xk & P -- "EcHeartbeat：增量事件<br/>有事件时最快 1 s，空闲时 10 s" --> M
    M -- "EncodeTask / RebuildTask" --> P
    P -. "ReadBucketRange" .-> X1 & X2 & Xk
    R["读方 real client"] -- "① BatchGetReplicaListEc<br/>每次查询都带位置和条带成员" --> M
    R -- "② 正常读失败后立即解码读<br/>ReadBucketRange" --> P & X2 & Xk
```

| 原则 | 内容 | 状态 |
| --- | --- | --- |
| 粒度 | bucket 级跨主机 XOR（m=1），不切 value |  |
| 写和读路径 | 和单副本相同（master `cross_host_replica_mode=mem1_ssd_ec6`，分配同 `off`） |  |
| 编排 | master 的 BucketManager：收集 bucket 信息、组条带、下发编码和重建任务、管理保护关系 |  |
| 执行 | mc-client：P 做编码和 bucket 级重建，读方自己解码 |  |
| 持久化 | 只持久化每个 key 自己的 `bucket_id`、`offset`；保护关系不持久化，由 mc-client 上报重建 |  |
| 新鲜度 | 组条带和重建都优先新数据 |  |

## 3 组条带与编码

### 3.1 BucketManager

| 项 | 设计 | 状态 |
| --- | --- | --- |
| 线程 | 独立 1 个线程，带 MPSC 输入队列。RPC handler 只投递事件，不拿元数据分片锁 |  |
| client 通道 | 新 RPC `EcHeartbeat`，见第 3.1.1 节 |  |
| `buckets_` | (owner, bucket_id) → {body_len, seal_tag, seal_time, stripe_id}。约 54 万条 × 48 B ≈ 26 MB |  |
| `stripes_` | stripe_id → {P, 成员 × k, state, `last_access_min`（u32，原子）}。几 MB |  |
| `pending_` | 每个故障域一个队列（第 3.1.3 节），同一台主机上多个 client 的新 bucket 进同一个队列 |  |
| 读方查询 | 两张表按 (owner, bucket) 哈希分片、读写锁，只有 BucketManager 线程写；BGRL 线程每查一次 100–200 ns |  |

#### 3.1.1 `EcHeartbeat`

| 项 | 设计 |
| --- | --- |
| 频率 | 有事件时发送，两次至少隔 1 s；空闲时每 10 s 一次，只为拉任务；回包带 `more_tasks` 时立即再拉 |
| 上行（增量） | `Sealed(bucket_id, body_len, seal_tag, seal_time)`、`Gone(bucket_id)`、任务结果（按 task_id）。每次最多 4096 条（约 100 KB）；有积压时不受 1 s 间隔限制 |
| 上行（全量） | 本机全部 data bucket + 全部 parity header + 自己的 RPC 地址（每台约 3.6 MB，1 MB 一页） |
| 回包 | 派给它的任务、`more_tasks`、`ec_epoch`、`need_full` |
| 何时报全量 | client 启动；`ec_epoch`（BucketManager 每次启动生成的随机数，第 4.3 节）变了；master 回 `need_full`；outbox 溢出（第 3.1.2 节） |
| 幂等 | Sealed 按 (owner, bucket_id, seal_tag) 插入；Gone 删除不存在的 bucket 按成功处理；任务结果按 task_id 去重。所以回包丢失后可以直接重发 |
| master 侧 | 内部队列满时拒绝这次 RPC，不会收下后丢弃，因此"成功回包 = 已处理"始终成立。每条事件 O(1) |

#### 3.1.2 client 的 outbox

client 只在内存里维护一个 FIFO 待发队列（outbox）：成功回包后出队，失败原样重发。不记录"哪些已上报"，也不持久化。

| 项 | 设计 |
| --- | --- |
| 平时规模 | 几条。事件平均每秒约 3 条（封口 + 删除）；淘汰波次时几秒内约 7000 条 |
| 本地抵消 | 同一个 bucket 的 Sealed 和 Gone 都还没发出时，两条一起删掉 |
| 上限 | 65536 条（约 2 MB） |
| 溢出 | 清空 outbox，置 `need_full`，下次联系上 master 时报全量。全量是权威状态，丢掉的增量不影响正确性 |
| 任务结果 | 单独存放，不受上限影响，最多就是同时在跑的任务数（1–2 个）。丢了也没关系：master 的任务超时后会重派 |
| 全量和增量的衔接 | 在时刻 T 从 local engine 取快照，T 之后的事件进 outbox；先发完全量各页，再发 outbox |
| 切主 | 直接清空 outbox，以全量为准 |

outbox 长时间积压，基本只发生在 master 长时间不可用的时候。而 master 恢复多半伴随切主或重启，`ec_epoch` 一变本来就要报全量，所以 outbox 只需要扛住短暂中断。

#### 3.1.3 故障域：按策略取 IP 或 IP + port

组条带时，"成员来自不同主机"里的"主机"是故障域：同一个故障域里的 client 被认为会一起失效。故障域由 master flag `--ec_fault_domain` 选：

| 策略 | 故障域标识 | 能容忍 | 用于 |
| --- | --- | --- | --- |
| `host`（默认） | client 的 IP（同 master 现有的 `ResolveMooncakeHostId`，utils.cpp:931） | 一台主机整体故障：断电、断网、所有 client 一起挂 | 生产 |
| `process` | client 的 RPC 地址 IP + port（即 LOCAL_DISK 副本的 `transport_endpoint`） | 一个 client 进程或它的盘故障 | 一台主机上起多个 client 的单机测试；或者每台主机只有一个 client 的部署（此时和 `host` 等价） |

- master 本来就知道每个 client 的 endpoint，不需要 client 上报新字段，也不需要 client 侧的配置。
- `host` 策略的部署约束：同一台主机上的多个 client 必须用同一个 `--host` IP，否则会被当成不同的主机，同一个条带可能放进同一台主机的两个成员，这台主机一挂就解不出来。常见部署满足这一点：单 client 机型每台一个 client；双 client 混布机型每台两个（prefill 和 decode），共用主机 IP、端口不同（`--port` 50052 / 50053）。
- loopback 地址（127.0.0.x）在 `host` 策略下是未知主机，这样的 client 不参与 EC。
- BucketManager 里凡是原来说"主机"的地方都按故障域：`pending_` 每个故障域一个队列；成员来自不同的故障域；P 选在不含任何成员的故障域上；`k = min(N, 存活故障域数 − 1)`（有一个 client 存活就算这个故障域存活）；重建限流按存活故障域数算。
- degraded、解码读和重建仍按 client：一台主机上的两个 client 一起挂，就是两个 client 各自 degraded。由于每个条带里同一故障域最多一个成员，每个条带最多丢一个成员，仍然能解码。P 所在主机挂了，它上面的 parity 跟着丢，对应条带变成不受保护，成员本身不受影响。
- master 现有按 IP 推导 host_id 的规则（例如每台主机一份 LOCAL_DISK）不受这个 flag 影响。

### 3.2 组条带规则：动态宽度，按新鲜度

```mermaid
flowchart TD
    E["事件：新的 Sealed，或每 1 s 的 tick"] --> C{"pending_ 非空的主机数 ≥ k？"}
    C -- 是 --> F["选 k 台主机（第 3.2 节规则），每台取它最新的 bucket"]
    C -- 否 --> T{"最老的待保护 bucket 已等待 > T，且主机数 ≥ kMin？"}
    T -- 是 --> F2["用当前全部队头组条带（宽度 < k）"]
    T -- 否 --> W["等待"]
    F & F2 --> P["选 P：存活、不在成员里、parity 字节最少"] --> S["EncodeTask 随 P 的 EcHeartbeat 回包下发"]
```

- 宽度 `k = min(N, 存活故障域数 − 1)`（第 3.1.3 节；下文的"主机"都指故障域），N 是模式名 `mem1_ssd_ecN` 里的数字，默认用 `mem1_ssd_ec6`（第 10 节）：一个条带占 k+1 台不同主机，不需要空余主机，因为重建在 P 上做（第 7 节）。
  - 8 台时 k=6，一台故障期间新写的数据仍是 6；5 台时 k=4；3 台时 k=2。
  - 推荐 N=6：再加宽，容量只多几个百分点，解码读的 IO 数和不受保护的比例却随 k 线性增长。
- kMin：master flag `--ec_min_stripe_width`，默认 2，取值 1–N，超出范围时 master 启动失败。**每个条带都至少有 kMin 个成员**：k < kMin 时不组条带；成员少于 k 个的条带只在超时后才组（R12）。
  - 默认 2：3 台主机时 k=2，也能组条带（2+1，容量 0.667×）。只剩 2 台存活时 k=1，这时不组条带，不会出现镜像。
  - kMin 管的是组条带。adopt 进来的旧条带，以及编码时 P 剔掉读失败成员后的条带，可能比 kMin 窄：它们仍然有效，随淘汰自然消失。
  - 改动原因：集成第二轮，无 HA 的 master 重启后只有 2 台先上报，k=1，3.6 s 内组出 1654 个宽度 1 的条带。宽度 1 就是镜像，容量代价和双副本一样。resync 退出条件的修正（第 4.3 节）已经避免了这个场景，kMin 再作为下限兜底。
  - 测试可以设成 1：2 台主机的测试环境 k=1，一个成员加一份 parity，parity 就是成员的完整拷贝，相当于镜像。编码、解码、重建走的都是同一套代码路径，解码时只读 parity 的区间。
  - prod 的 2 台集群不建议开 EC：默认什么都不保护；设成 1 时容量 0.5×，和 `mem1_ssd2` 一样。
- 选成员（R11）：
  - 每台主机内取**最新**的 bucket（LIFO）：贪心保护剩余寿命最长的数据，同一条带的成员封口时间也最接近。
  - 主机之间按"等待最久"挑 k 台：只按"最新"挑会饿死写得慢的主机，它的 bucket 总比别人旧，永远选不上。
  - 每台的 `pending_` 里超过 5 分钟没被选中的 bucket 直接放弃，计入指标。默认 random 分配下各主机写入量接近，队列基本只有 0–1 个，这条很少触发。
  - 以上。
- 每次组条带 O(k)。

### 3.3 编码

```mermaid
sequenceDiagram
    participant M as master BucketManager
    participant P as P
    participant Mi as 成员 Xi × k
    M->>P: EncodeTask(stripe_id, 成员 (endpoint, bucket_id, body_len, seal_tag) × k)
    P->>Mi: ReadBucketRange：meta 区 + 整个 body（4 MiB 一块，P2 优先级，校验 seal_tag）
    Note over P: read worker 做 XOR，写进累加缓冲（每台 2 × 128 MiB）
    P->>P: SubmitPut（单独一次，key 带前缀 \0\0mooncake_v2/ec/）
    P->>M: EncodeDone(stripe_id)：条带生效
```

| 情况 | 处理 |
| --- | --- |
| 某个成员读失败或 seal_tag 不匹配（已被淘汰） | 剔掉这个成员，剩下的成员数 ≥ 2 就继续；结果写进 header |
| 60 s 未完成，或 P 的编码队列已满 | master 取消任务，成员不受保护，计指标 |
| 回读盘上的 body，而不是从内存发送 | bucket 写入时尾块会带上调用方内存里的填充字节，parity 必须按盘上的真实字节计算 |

### 3.4 parity bucket

| 部分 | 内容 | 用途 |
| --- | --- | --- |
| header | stripe_id、k、成员 `(instance, bucket_id, body_len, seal_tag)` × k，以及各份 meta 副本的偏移和长度 | 切主后上报、重建保护关系 |
| 成员 meta 副本 | 每个成员 meta 区的原样拷贝（每个约 250 个 key × 150 B），parity 约多 0.2% | bucket 级重建时提供 key 列表 |
| XOR body | 各成员 body 按字节 XOR；长度取最长成员，短的成员逻辑上补零 | 解码 |

- 存在 P 的 local engine 里，用一次单 item 的 SubmitPut 写，独占一个 bucket。
- 不在 master 里登记成 key，也不作为其他条带的成员。
- 被 P 的 LRU 淘汰时上报 master，条带随之失效。

## 4 master 状态与持久化

### 4.1 哪些持久化，哪些不持久化

| 状态 | 持久化 | 恢复方式 | 状态 |
| --- | --- | --- | --- |
| 每个 key 的 `bucket_id`、`offset` | 是 | 随副本记录走 Simple HA（第 4.2 节） |  |
| `buckets_`、`stripes_`、`pending_`、client 地址 | 否 | 切主后由 mc-client 全量上报重建（第 4.3 节） |  |

### 4.2 每个 key 位置的持久化（各条路径核对结果）

| 路径 | 编码 | 做法 | 兼容 |
| --- | --- | --- | --- |
| Simple HA WAL（prod） | `ReplicaRecordWire`（struct_pack），所有副本类型共用字段 | LOCAL_DISK 记录里复用现在恒为 0 的 `offset`（存 value 偏移）和 `buffer_address`（存 bucket_id） | 格式不变；老版本解码时忽略这两个字段 |
| Simple HA checkpoint 页 | 同上（`EncodeObjectRecords` / `DecodeObjectRecords`） | 同上 | 同上 |
| 热备提升 | simple_ha_hot_standby.cpp 有两处用构造函数重建 `Replica` | 构造函数带上位置 | 只改代码 |
| oplog（`enable_oplog`） | struct_pack `Replica::Descriptor`，和 client 协议同一个结构 | 不支持：开了 `enable_oplog` 时 `mem1_ssd_ecN` 退回 `off`（第 10 节） | oplog 和快照的代码以后会移除，EC 不为它们做适配 |
| 快照（msgpack） | LOCAL_DISK 是 `array[3]`，老版本要求长度正好为 3 | 不支持：从快照恢复的 key 没有位置，不受保护 | 同上 |
| client 协议（BGRL 的 `LocalDiskDescriptor`） | YLT_REFL 3 个字段 | 不动，位置只通过新 RPC 返回 | 1.x 和 2.0 老 client 不受影响 |

- 内存：`LocalDiskReplicaData` 只加 8 B 的 `disk_loc`，打包 32 位 bucket_id + 32 位 offset（字节，最大 4 GiB）。bucket id 从 1 开始（bucket_local_engine.h:672），所以 bucket_id = 0 表示没有位置，不需要单独的有效位。bucket_id 超过 32 位，或 `bucket_max_bytes` 超过 4 GiB 时，这些 key 不带位置、不受保护，并打日志（R14）。32 位 bucket_id 够用：按 prod 每台每秒约 1.6 个 bucket，要约 85 年才用完；即使是 64 MiB 以下的小 bucket、1 GB/s 写入，也要约 2 年。WAL 里 `offset`、`buffer_address` 是完整的 u64，不受这个位数限制。它从 56 B 变成 64 B，等于现在最大的 `DfsReplicaData`，所以 variant 不变大，master 内存不增加；用 `static_assert` 守住。
- EC 模式下，master 照收 `NotifyOffloadSuccess` 里的位置，不区分 client。1.x client 填的是它自己 bucket 格式的值，存下来也不会被用到：位置只有在 (owner, bucket_id) 属于有效条带时才返回给读方，而条带的成员只来自 `EcHeartbeat` 上报的 bucket，1.x client 从不上报。
- 位置的来源（R13）：local engine 的索引条目本来就有 `bucket_id` 和 `offset`（bucket_local_engine.h:221），重启时 `Open` 从各 bucket 的 meta 区重建索引，位置也一起恢复，不需要新的持久化。只需暴露出来：
  - put 完成回调按 item 返回 `(bucket_id, offset)`；
  - `Scan` 的 `ObjectInfo` 带上这两个字段。

  offload 和 rescan 都用它们填 `NotifyOffloadSuccess`：位置和副本同一条 WAL 登记，没有额外的 master 写入；rescan 重新登记时位置不会丢。重建时 P 用普通 SubmitPut，完成回调同样返回新位置。
  - 不采用"parity 写成后由 P 上报位置"：每个 key 要多一次 master 更新和一条 WAL post-image（+5k–25k 条/s）；key 删除后又写回同一台主机时，P 晚到的上报会把位置指回旧 bucket；X rescan 后位置会丢。
- local engine 的全部改动：bucket 写成和删除的回调（`Sealed` / `Gone` 的来源）；导出 bucket（`SubmitReadBucketRange`，读 body 和 meta 区，校验 seal，不 Touch）；put 完成回调和 `Scan` 带位置。不需要导入 bucket。
- 新旧版本 HA 混跑时只会"没有位置 → EC 不保护"，不会读到错数据，也不会加载失败。用户已认可：EC 对老数据不生效可以接受。

### 4.3 切主后重建保护关系

```mermaid
sequenceDiagram
    participant M as 新 leader BucketManager
    participant C as 每个 mc-client
    Note over M: resync：不组条带、不 sweep LOCAL_DISK，查询里 EC 状态为"未知"
    C->>M: EcHeartbeat 全量上报：data bucket 列表 + parity header 列表（每台约 3.6 MB，1 MB 一页）
    M->>M: 插入 buckets_，逐个校验 parity 的成员
    Note over M: 退出 resync（条件见下表）
    M-->>C: 下发删除无效 parity 的任务；新鲜的未受保护 bucket 回到 pending_
```

| 成员状态（按 parity header） | 结论 |
| --- | --- |
| owner 已上报，bucket 存在，seal_tag 一致 | 有效 |
| owner 还没上报 | 等待，直到退出 resync |
| owner 处于 degraded（第 7.1 节） | 条带进入 degraded，排进重建队列 |
| owner 已上报，但 bucket 不存在或 seal_tag 不一致 | 条带失效，删除 parity |

退出 resync 的条件，满足任一行即可：

| 条件 | 对应场景 | 用时 |
| --- | --- | --- |
| resync 开始时已挂载的 client 不为空，且都已上报完全量；resync 开始后发过 `EcHeartbeat` 的 client 也都已上报完 | Simple HA 切主时所有 client 都活着；RemoveAll；模式切回 EC | 约 2 s |
| 已过 20 s（常量，即 2 个空闲 `EcHeartbeat` 间隔），且 resync 开始后发过 `EcHeartbeat` 的 client 都已上报完全量 | 无 HA 的重启，开始时一个盘都没挂载；切主时有 owner 已故障 | 约 20 s |
| 已过 60 s | 有 client 迟迟上报不完 | 60 s |

- "上报完"指全量的最后一页已经到达。退出时，已挂载但一直没上报的 owner，其成员按 parity header 信任（第 15.8 节）。
- 原来的条件是"所有挂载的 client 都上报过，或已过 60 s"。集成第二轮暴露了两个问题：
  - 无 HA 的重启：开始时一个盘都没挂载，条件当场成立，第 1 s 就退出了 resync。之后 client 陆续上报，组条带时只有 1–2 台存活，组出 1654 个宽度 1 的条带；后到的 parity header 发现成员已被占用，395 个旧条带被拒，parity 也删了。
  - 切主时有 owner 已故障：要等满 60 s 才信任它的成员。这 60 s 加上选主的约 5 s，它的 key 都读不到。

- `stripe_id` 的生成：
  - 128 位：`{ec_epoch: u64, seq: u64}`。
  - `ec_epoch`：BucketManager 每次启动（也就是每当选一次 leader）时生成的 64 位随机数，同时作为 `EcHeartbeat` 回包里的 `ec_epoch`。
  - `seq`：BucketManager 线程内的计数器，从 1 开始递增。只有这一个线程分配 id，所以同一个 epoch 内不会重复。
  - 不同 epoch 之间靠随机数区分。即使出现几万次切主，任意两次撞上的概率也在 1e-10 以下。不用 etcd revision 当任期：现有的 `view_version` 是 master_view key 的 revision，key 被覆盖写时可能不变，不保证每次当选都递增。
  - master 不持久化 stripe_id。新 leader 沿用 P 在 resync 时上报的旧 id；新组的条带用新 epoch，不会和旧 id 冲突。
  - P 只执行 epoch 等于最近一次回包里 `ec_epoch` 的任务；旧 epoch 派来、还没做完的任务直接放弃，已经写下的 parity 删除。所以一个 data bucket 最多属于一个条带。
  - parity 在 P 上的 key 是 `\0\0mooncake_v2/ec/<32 位十六进制 stripe_id>`。stripe 不跨 master，所以不需要再带 cluster id。
- resync 期间（约 2–20 s，见上表）查到的 key 没有 EC 信息。这时恰好有主机故障的话，按未命中处理。
- 20 s 规则的残余风险：一个活着的 P 如果在 resync 开始后 20 s 内都没发 `EcHeartbeat`，它旧条带里 5 min 以内的成员会在 resync 结束时回到 pending、被组进新条带；它的 header 之后到达时，旧条带被拒。数据仍受保护，代价是多编码一次。client 心跳重试的退避上限是 10 s，正常情况下碰不到。

### 4.4 RPC

| RPC | 方向 | 时机 |
| --- | --- | --- |
| `NotifyOffloadSuccess`（已有） | X → M | 填上现有的 `bucket_id`、`offset` 字段（2.0 现在发 0） |
| `EcHeartbeat`（新） | client → M | 增量：有事件时最快 1 s，空闲时 10 s；全量：启动、切主、`need_full`、outbox 溢出（第 3.1.1 节） |
| `BatchGetReplicaListEc`（新） | 读方 → M | 读 SSD 时的第一次查询（第 5 节） |
| `ReplaceLocalDisk`（新） | P → M | bucket 级重建写盘后，按 key 做条件替换（第 7 节） |
| `EcStripeIdle`（新） | P → M | P 的淘汰通知里有 parity 组时，按条带问成员最近一次被读的时间（第 6 节） |
| `ReadBucketRange`（新，client 之间） | P / 读方 → 成员 | 编码、重建、解码读；带 seal_tag 校验，按区间推送进请求方的 staging |

## 5 IO 路径：解码读（多 1 次 RPC）

### 5.1 第一次查询就拿到位置

```text
BatchGetReplicaListEc(keys) → {
  per_key: GetReplicaListResponse  // 同 BGRL：副本、租约、object_checksum、心跳
         + 每个受保护的 LOCAL_DISK 副本的 {bucket_id, offset, stripe_idx}   // 约 24 B
  stripes: [{members: [(peer_idx, bucket_id, body_len, seal_tag)] × (k+1)}]  // 按批去重
  peers:   [endpoint]
}
```

- 只要 LOCAL_DISK 副本所在的 bucket 受保护，就附上位置，**和这个 key 有没有内存副本无关**。单副本部署下内存副本和 SSD 副本在同一台主机上，主机挂了两个一起不可读。
- 回包开销：一批约 200 个 key 只多约 5 KB（同一个 prompt 的 page 通常落在 1–3 个 bucket 里）。master 查表在峰值时每秒约 24 ms CPU。
- 新 RPC，老 master 回答函数不存在，读方就退回 BGRL，没有 EC。

### 5.2 流程

```mermaid
sequenceDiagram
    participant R as 读方
    participant M as master
    participant X as X（data bucket）
    participant O as parity + 其余 k−1 个成员
    R->>M: BatchGetReplicaListEc
    M-->>R: 副本 + 位置 + 条带成员
    alt X 未知故障
        R->>X: ① 正常读
        X--xR: 失败（连不上约 1 s / 推送 fence 最长 6 s）
    else X 已知故障（L > 0 或在 disk_leases_ 里）
        Note over R: 跳过 ①
    end
    par ② 解码读
        R->>O: ReadBucketRange [o, o+s)，按各成员 body_len 截断，校验 seal_tag
        O-->>R: 推送进读方 staging
    end
    R->>R: XOR 写进目标 buffer（不校验 value 本身，同正常 SSD 读）
```

| 项 | 内容 |
| --- | --- |
| 不重查 master | 解码只读 LOCAL_DISK 区间，不需要租约；有 seal_tag 兜底，位置过期最坏只是读失败。有 EC 信息的 key 不再走 cross-host-replica 4.4.2 的重查 |
| 先进 staging | 成员推进读方自己的 staging（remote staging 256 MiB），不直接写 sglang buffer，迟到的推送写不坏目标。1 MiB 的 value 在 k=6 时占 6 MiB staging，按余量限流 |
| 不并行发 ① 和 ② | ① 的推送直接写目标 buffer，会和 ② 的结果冲突 |
| 延迟 | 取 k 个远端 SSD 读中最慢的一个。远端 SSD 读约 0.8% 落进 200 ms 级长尾时，k=6 下一次解码碰上长尾的概率约 5% |
| 触发条件（R4） | 只在主机或盘故障的信号下解码：`RPC_FAIL`、超时、租约拒绝、IO 错误。`OBJECT_NOT_FOUND` 通常只是淘汰竞争，不解码 |
| 失败 | 只做一轮。条带失效、P 或其他成员也不可读时，按未命中返回 |

### 5.3 不影响正常读的实现约束

| # | 约束 |
| --- | --- |
| R5 | `BatchGetReplicaListEc` 和 BGRL 共用同一个实现函数，只多一个输出参数。BGRL 的副作用一样不少：读租约、promotion 计数、跨层"读过"记录、指标、按心跳排序 |
| R6 | 编码、重建、解码对成员的 `ReadBucketRange` 不 `Touch` bucket（bucket_local_engine.cpp:2466），不计入读统计，免得把冷成员当成热数据留下、污染 `evict_kept_*` |
| R7 | 编码和重建的 XOR 放在单独的后台 worker 上；只有解码读的 XOR 用 read worker |
| R8 | 解码读用单独一块 TE 注册的 staging（例如 64 MiB），不和本机读 staging、remote staging 共用；用完就排队 |
| R9 | BucketManager 批量写分片表时，每次持锁最多处理 256 条，分片之间交替，避免淘汰波次期间拖慢 BGRL |
| R10 | 编码在存储网卡上多出约 1 倍写入量的流量：每台限制在途字节（常量），用 RDMA WRITE 推送（避开 READ 丢包放大），并放进阶段 0 一起测 |

## 6 条带生命周期

```mermaid
stateDiagram-v2
    [*] --> Pending: bucket 封口（EcHeartbeat）
    Pending --> Encoding: BucketManager 组条带，派 EncodeTask
    Encoding --> Live: EncodeDone
    Encoding --> Dropped: 成员不足 2 个 / 超时 / 队列满
    Live --> Degraded: 某个成员的 owner 离开（client_ttl 到期）
    Degraded --> Invalid: P 重建完成（第 7 节）/ 截止线外不重建、等待淘汰
    Live --> Invalid: 任一成员被删除 / parity 被淘汰
    Invalid --> [*]: master 删表，P 删 parity
    Dropped --> [*]
```

- 条带在**第一个成员被删除时**失效，不对 parity 做读改写。
- 重建后条带解散，其余 k−1 个成员不再受保护。服务器故障周期不长，保护一轮就够了。
- 重新结对：条带解散后仍持续热的 bucket，由 BucketManager 选出来，和其他 bucket 重新组条带。判断"热"的标准是离淘汰前沿两波以外（常量），按 `last_access` 所在的分钟分组。v1 不做。
- degraded 期间失效的条带：X 的副本所在 bucket 不在有效条带里，就判为不可读（第 7.1 节），读方不会再去读。这些副本在 X 的 degraded 结束、走现有卸载清理时一起删除，不需要单独的 RPC 或扫描（R1）。进入 degraded 时就不受保护的副本同样处理，进入时不删（第 7.1 节）。
- parity 的热度跟着成员走（R17）：parity 从来不会被读，按写入时间老化的话，一个保留周期后就会先于它保护的热成员被淘汰。改为复用 evict-if-idle：
  - master：`stripes_` 每条多一个 `last_access_min`（原子 u32，按分钟），表示成员 bucket 里最近一次被读的时间。在记录跨层"读过"的同一调用点（BGRL / `BatchGetReplicaListEc` 共用的实现，R5），对受保护的 LOCAL_DISK 副本本来就要查一次条带（取位置），顺手更新：只有比现值新才写，热条带不会反复写同一条缓存行。读内存副本也算，与跨层访问记录保持一致。
  - P：local engine 发出淘汰通知（`OnEvictingGroups`）时，DiskTier 按 `ec/` 前缀挑出 parity 组，批量调用新 RPC `EcStripeIdle(stripe_ids)`；data 组照常走 `BatchEvictDiskReplicaIfIdle`，两者并行。
  - master 对每个条带返回 `now − last_access_min 那一分钟的末尾`（同一分钟内为 0），条带已失效就返回"失效"。从分钟开头算会让 parity 比成员多闲最多 1 分钟，被 local engine 判到波次边界之外，先于成员淘汰（集成第一轮实测：parity_evicted 占失效 58%，修正后 30%）。
  - P 的回答：idle < `min_idle` 的组回 `KeptGroup{group, idle}`。local engine 已经支持按 idle 把 bucket 挪回对应的那一分钟（87220156），所以 parity 的时间就更新成成员里最新的访问时间，local engine 不用改。失效的条带直接淘汰。
  - 保留量受波次边界和 2 倍兜底限制，和 data bucket 一样，parity 不会挤占写入空间。
  - 切主后 `last_access_min` 不持久化：新 leader adopt 的条带，`last_access_min` 一律从 resync 的时间算起，当作刚被读过。【2026-11-27 改】
    - 原来用 P 全量上报里 parity bucket 的 `last_access` 初始化。但这个值只有 parity 被保留过才反映成员的读，否则就是写入时间。
    - 集成第二轮：切主后的第一个淘汰波次删了 724 个 parity，它们的成员 1–2 分钟前还被读过；受保护字节从 363 GB 降到 252 GB。
    - 代价：冷条带的 parity 最多多留一个波次，受波次上限约束。
  - 代价：master 每条带 +4 B；读路径每个 key 一次原子读，偶尔一次写；P 每个淘汰波次一次 RPC（parity 约占被淘汰 bucket 的 1/(k+1)）。
  - 局限：条带在**任一成员**被删除时失效，保留 parity 只在 k 个成员都还活着时才有用。按新鲜度组的条带里，成员是同一时段写入的；random 分配又会把一个热 prompt 的 page 撒到所有主机的同期 bucket 上，所以成员的冷热有相关性，预期多数热条带能整体保住。用指标 `ec_stripe_invalidated_total{cause}`（cause = member_gone / parity_evicted / rebuilt / owner_new_instance）实测。
    - 这个假设对重建出的 bucket 不成立（集成第二轮）：重建输出是被读过的热数据，却和其他主机当时刚封口的 bucket 组条带，后者多是冷数据。含重建成员的 97 个条带里，96 个在 6–12 min 内因冷搭档被淘汰而失效（测试盘的 LRU 队头只有 5–7 min，prod 是小时级），热数据从此不受保护。补救就是"重新结对"，v1 不做（见上），记入第 11 节。
- 不变量：data bucket 从写成到删除，字节不变。将来做 compaction 前，必须先让它所在的条带失效。

## 7 主机故障与 bucket 级重建

### 7.1 时间线

| 时刻 | 发生什么 |
| --- | --- |
| X 故障 | 读方第一次读失败后发解码读；之后 X 进入 `disk_leases_`，读方直接解码 |
| +3 s | master 判定 X 心跳丢失（L > 0），回包里带上 L，所有读方都直接解码 |
| +`client_ttl`（prod 300 s） | X 的内存 segment 照常卸载；**local disk segment 保留**，进入 degraded 状态（不参与分配，不要求心跳），并**触发 bucket 级重建**（R1）。X 名下所在 bucket 不在有效条带里的副本**不删**，只判为不可读，见下一行【2026-11-27 改】 |
| degraded 期间 | X 的 LOCAL_DISK 副本：所在 bucket 在有效条带里就算可读，否则不可读、算 stale（重新 put 时清掉）。进入 degraded 时就不受保护的副本，和期间条带失效的副本同样处理。只有 degraded owner 的副本要查 BucketManager。promotion 跳过 degraded owner。一个 key 只剩不可解码的 degraded 副本时，`ExistKey` 为 false；BGRL 和 `BatchGetReplicaListEc` 走空列表分支的老逻辑，返回 `REPLICA_IS_NOT_READY` 而不是 `OBJECT_NOT_FOUND`，读方都按未命中处理 |
| +`client_ttl` + `--ec_degraded_ttl_s`（默认 24 h），或 X 已没有有效条带 | 走现有的 local disk 卸载清理，删掉 X 名下剩下的副本；还没做完的重建任务取消。PR 6 起，degraded 就是 client 的"TTL 过期"状态：结束改为"除名"（TTL 后 `--client_delist_s`，默认 24 h，取代 `--ec_degraded_ttl_s`；或同一盘地址来了新 instance），不再因为没有有效条带而提前结束（[client-state.md](client-state.md) 第 3.3 节） |
| X 在 degraded 期间以同一 instance 回来 | 退出 degraded，取消还没开始的重建。X 名下没被重新 put 清掉的副本全部恢复可读，不需要 rescan。已经重建到 P 的条带里，X 上那些成员 bucket 成了孤儿：X 全量上报后，BucketManager 让 X 删掉它们（R15） |
| X 在 degraded 结束后才以同一 instance 回来（PR 6 起只会在除名之后，即超过 24 h） | master 已经卸载了 X 的 local disk，也忘掉了 X，DiskTier 走现有的 rescan。已重建到 P 的 key 会因此多一份 X 上的登记，这是允许的：多出的这份是 X 盘上本来就有的字节，P 故障时还能读。rescan 登记的副本不受保护：所在 bucket 早已超过 5 min，不会再组条带 |
| X 以新 instance 回来（盘被清空） | 旧 instance 的成员按离开处理：截止线以内的重建，其余让条带失效（同第 6 节的清理） |

触发时机定在 `client_ttl`，不在一失联就开始：重建不能太灵敏，避免系统波动引发重建流量。

为什么 degraded 要保留 local disk segment（R1）：master 现有的几处检查都要求 LOCAL_DISK 的 owner 处于挂载状态。如果 X 被整体卸载，这些检查会把 X 的副本当成无效：
- `IsReplicaReadable` 判为不可读（master_service.cpp:4426），`ExistKey` 返回 false，sglang 不会发起读，也就用不上解码读；
- stale handle 清理会删掉这些副本（:2455）；
- Simple HA 热备会丢弃 owner 未挂载的副本（simple_ha_hot_standby.cpp:950），还有两处 `local_disks.at()` 会抛异常（:1149、:1637）。

segment 保留下来，这些检查都还认它，HA 也不用改。

degraded 期间的几条规则（默认 24 h 时尤其要守住）：

| 规则 | 原因 |
| --- | --- |
| stale 判定：degraded owner 的副本，**所在条带失效才算 stale** | PutStart（master_service.cpp:5386、:6152）和后台清理（:8956）都用 `ok_client_` 判断 stale，degraded 的 X 不在其中，不改的话会把还能解码的副本删掉。改了以后，条带已失效的 key 会在 sglang 未命中后重新 put 时被清理，**不会挡住重新写入** |
| R3 的保留只用于重建队列里的条带（被读过的，或在截止线以内的） | 否则时间一长，其他主机会为不值得重建的条带一直保留容量 |
| degraded 盘不计入 SSD 容量指标 | 盘已经不在了 |
| 大多数情况下 degraded 提前结束 | 成员随自然淘汰死去，X 很快就没有有效条带，触发卸载。24 h 只是上限 |
| master 内存不增长 | X 的元数据在故障前就占着这么多；其他主机容量固定，总量不变 |
| X 在 24 h 内以同一 instance 回来，数据全部恢复 | 盘上的数据还在，master 里的副本也全部还在：进入 degraded 时不删任何副本，条带已失效的、从来没受保护的都在，所以不需要 rescan。degraded 结束后才回来的，走现有的 rescan |
| 进入 degraded 时不删不受保护的副本【2026-11-27 改】 | 原来在进入时删掉。但 X 的 local disk segment 一直挂着，同一 instance 回来时 DiskTier 看到登记还在，就不做 rescan，被删的登记再也回不来（字节还在盘上）。off 模式不会这样：它在 `client_ttl` 时整体卸载，回来时 rescan，什么都不丢。集成第二轮：2105 个热 key 重建到目标节点后，条带因冷搭档被淘汰而失效；该节点进入 degraded 时，这些 key 被删掉，它回来后也没恢复 |

degraded 状态本身不持久化：切主后新 leader 看到 X 已挂载但没有 ping，会重新走一遍 `client_ttl`，degraded 的截止时间相应往后推迟。在新 leader 重新判定 degraded 之前，X 那些不受保护的副本在新 leader 上算可读：`ExistKey` 为 true，读方要先去读 X、失败后才算未命中。原先进入 degraded 时就 sweep 掉了，是直接未命中；这是"degraded 状态不持久化"的已知代价，可以接受。

### 7.2 重建在 P 上做，完成后回收 parity

```
条带 S：  X(离开)  H2  H3  H4  H5  H6 | P=H7
重建后：  H7 上多一个普通 data bucket（X 的数据）；S 解散，parity 删除；H2…H6 的成员不再受保护
```

| 好处 | 说明 |
| --- | --- |
| 不用选位置 | parity 本来就在 P 上，而且 P 不是这个条带的数据成员 |
| 网络读流量更少 | 只读 k−1 个成员，parity 在本机 |
| 不改 parity，不记新的保护关系 | 条带直接解散，没有成员替换，切主后也不用认领替换者 |
| P 的空间基本不变 | 多了一个 data bucket，少了一个 parity |
| 负载天然分散 | X 的条带的 parity 当初分散在其余各台主机上，重建任务也就分散了 |

代价：其余 k−1 个成员失去保护，靠第 6 节的重新结对补救（v1 不做）。

### 7.3 流程

```mermaid
sequenceDiagram
    participant M as master BucketManager
    participant P as P
    participant O as 其余 k−1 个成员
    M->>P: RebuildTask(S, X 的 slot)
    P->>P: 读本机 parity：X 的 meta 副本 + parity body
    P->>O: ReadBucketRange：整个 body（P2 优先级，校验 seal_tag）
    P->>P: XOR → X 的 body；按 meta 副本切出每个 value，用 meta 副本里的 value_crc 校验
    P->>P: SubmitPut（普通写入，偏移重新排）→ 新 bucket b'
    P->>M: ReplaceLocalDisk(keys, from=(X, b), to=P 上每个 key 的新位置)
    M-->>P: 每个 key 的结果：已替换 / 已在 P 上 / 已不存在
    P->>P: "已不存在"的 key 从本机删除
    P->>M: RebuildDone(S)
    M->>M: S 失效
    M-->>P: 删除 S 的 parity
    Note over P: b' 照常发 Sealed，作为新 bucket 进入 pending_
```

- key 列表来自 parity 里的成员 meta 副本，master 不用扫描元数据，也不用常驻反向索引。
- `ReplaceLocalDisk` 是条件替换：只有当前仍指向 (X, b)、offset 一致的 key 才会改指向，已删除或被覆盖的跳过，不会复活。如果调用方在这个 key 上已有 LOCAL_DISK 副本，就更新它的位置；所以重复调用是幂等的。
- b' 写入时间就是现在，在 P 的 LRU 里按新数据排位；它和其他新 bucket 一起组条带，生命周期是对齐的。

| 中断点 | 状态 | 如何收敛 |
| --- | --- | --- |
| SubmitPut 之前 | 无变化 | master 任务超时，重派给同一个 P |
| SubmitPut 之后、`ReplaceLocalDisk` 之前 | b' 在 P 上，但还没登记；parity 还在 | 重派时 P 发现内存里有 S → b'，直接补做 `ReplaceLocalDisk`。P 重启后内存里的这条信息会丢，只能重做一遍：local engine 的索引按 key 存，后写的覆盖先写的，b' 里的旧值变成死数据，自然淘汰 |
| `ReplaceLocalDisk` 之后、`RebuildDone` 之前 | key 已指向 P；parity 还在 | 重派时 `ReplaceLocalDisk` 全部返回"已在 P 上"，P 直接发 `RebuildDone` |
| 切主 | 新 leader 在 resync 中看到 X 已离开，把 S 重新排队 | 同上 |

parity 只在 key 全部改完指向之后才删，所以任何一步中断都可以重做。

### 7.4 调度：越新越优先，控制总流量

| 项 | 设计 |
| --- | --- |
| 队列（R2） | X 名下受保护的 bucket（3–6 万个），先按**解码读次数**从多到少排，次数相同再按 `seal_time`（这个 bucket 写成、trailer 落盘的时间，也就是这批数据的写入时间）从新到老排。解码读次数：master 每次在 `BatchGetReplicaListEc` 里返回 degraded 副本时，给对应的 (owner, bucket) 计一次，O(1)。队列用按次数分档的桶，计数变化时 O(1) 挪动 |
| 紧急队列（R3） | 条带进入 degraded 后，其他成员所在主机淘汰时，用现有的 evict-if-idle 问 master。属于 degraded 条带的成员，master 回答**保留**（受波次边界限制），同时把这个条带的重建放进**紧急队列**。P 上的 parity 也一样：master 在 `EcHeartbeat` 回包里告诉 P 哪些条带已 degraded，P 淘汰到它们的 parity 时，先在本机做重建。紧急队列最先执行，和普通队列共用同一个限流预算 |
| 截止线 | 没有被解码读过、且 `seal_time` 老于"当前保留时间 × 0.8"的 bucket 不重建，等它自然淘汰；被读过的不受截止线限制。保留时间由最近被删 bucket 的年龄估算，取各主机的中位数；0.8 用常量 |
| 限流 | flag `--ec_rebuild_read_bytes_per_host`，默认 200 MiB/s，表示每台成员主机花在重建上的读带宽。master 用"存活主机数 × flag"作令牌桶，每个任务扣 `body_len × (k−1)` 个令牌（parity 在 P 本机，不计）；每台 P 同时只做 1 个重建任务。成员端读盘走 P2 优先级 |
| 速度（8 台，k=6） | 7 台合计约 1.4 GiB/s 的读，每恢复 1 份读 5 份，约 0.28 GiB/s，约 1 TB/h；X 的 3.2 TiB 约 3.3 h 恢复完 |
| 热度 | 重建出的 bucket 在 P 的 LRU 里按写入时间排位。越新的 bucket 越先重建，偏差也越小 |

## 8 安全与不变量

| 风险 | 防护 |
| --- | --- |
| bucket id 在重启后被复用 | 成员标识用 (instance, bucket_id)，`ReadBucketRange` 校验 seal_tag |
| 解码或重建时某个成员恰好被淘汰 | 读失败或 seal_tag 不匹配，按未命中处理 / 放弃这个任务 |
| 解码或重建结果错误 | 解码读：不校验 value 本身，和正常 SSD 读一致（默认 `verify_reads=false`，靠 NVMe ECC），成员身份由 seal_tag 保证。重建：P 用 meta 副本里的 value_crc 校验，校验不过的 value 不写入。put 不额外计算 crc，`object_checksum` 保持现状 |
| 迟到的推送写坏 sglang buffer | 解码读只推进 staging；正常读和解码读不并行 |
| 重建把已删除的 key 登记回来 | `ReplaceLocalDisk` 只做条件替换 |
| 两台主机同时故障 | 超出设计目标：解码失败，按未命中处理 |

## 9 代价（典型 8 节点集群，每 client 4 TiB，k=6）

| 项 | 数值 |
| --- | --- |
| 有效 key 容量 | 本地 SSD 容量按 (k+1)/k 扩大后，与单副本相同，约 1.35 亿（第 10 节）。不扩大时约 1.16 亿；`mem1_ssd2` 约 0.69 亿 |
| SSD 写 | 1.17× |
| 编码 | 跨主机网络约 1× 写入量；额外 SSD 读约 1× 写入量（P2 优先级，读不磨损 SSD）；XOR 约 2–4% 个核 / 台 |
| master | 每个 key 0 B（打包进现有 variant）；BucketManager 约 30 MB + 1 个线程；`EcHeartbeat` 白天约每台每秒 1 次、空闲时每 10 s 1 次 |
| real client 内存 | 累加缓冲 256 MiB / 台；解码 staging 64 MiB / 台。容量扩大后 data key 数和现在相同，local engine 索引不变 |
| 故障期间 | 读 X 数据的请求多 1 次 RPC；集群读 IO 增加约 62.5%（X 的读份额 1/8 × 每次多 5 个 IO） |
| 不受保护的数据 | ① 新数据从 offload 到条带写成前（十几秒，内存副本通常还在）；② 成员在不同主机的淘汰波次之间：约 0.36 × 波次周期；③ LRU 留下的热 bucket，在同条带的冷成员被删除之后（parity 本身已不会先于热成员被淘汰，第 6 节 R17） |

## 10 兼容与升级

| master | client | 结果 |
| --- | --- | --- |
| 老 | 新 | `EcHeartbeat` / `BatchGetReplicaListEc` 返回函数不存在，client 关闭 EC，回到单副本 |
| 新，EC 关闭 | 新 | `EcHeartbeat` 回答"未开启"，client 不参与，读路径用 BGRL |
| 新 | 老（1.x 或老 2.0） | 不发 `EcHeartbeat`，它的 bucket 不会进入任何条带，这台主机不参与 EC（它报上来的位置即使存下，也不会被用到） |
| 新旧 HA 主备混跑 | — | 位置可能丢失，那部分 key 按"没有 EC"处理（第 4.2 节） |

**开关：master `--cross_host_replica_mode` 新增一种模式 `mem1_ssd_ecN`**

- N = 一个条带里 data bucket 的最大个数 k，即最大宽度 N+1。例如 `mem1_ssd_ec6` 表示最多 6+1。
- 取值范围 2–16；超出范围或格式不对，master 启动失败（这是配置写错，不是条件不满足，不走退回 `off`）
- 改 N 只影响新组的条带：已有条带的宽度记在各自的 header 和 master 表里，不受影响。

| 模式 | 内存 | SSD | 容忍一台故障 |
| --- | --- | --- | --- |
| `off` | 1 份 | 1 份 | 否 |
| `mem2_ssd2` | 2 份 | 2 份 | 是 |
| `mem1_ssd2` | 1 份 | 2 份 | 是 |
| `mem1_ssd_ecN`（新，如 `mem1_ssd_ec6`） | 1 份 | 1 份 + parity（每 N 份 data 一份） | 是 |

| 项 | 设计 |
| --- | --- |
| 为什么放进这个 flag | 几种模式本来就互斥，用一个 flag 就不需要冲突检查；deploy JSON 里本来就写这个 flag |
| 分配和写入 | 和 `off` 一样只分配一份。master 里现在凡是用 `!= OFF` 判断"有没有第二副本"的地方（分配 master_service.cpp:5025、保护统计 :10257、初始化 :601），都要改成判断"是否双副本模式" |
| 打开 | BucketManager 启动。client 不需要配置：`EcHeartbeat` 的回包表明 master 开了 EC，client 就开始上报 bucket、接任务、读时改用 `BatchGetReplicaListEc` |
| 关闭（其他模式） | BucketManager 不启动，`EcHeartbeat` 回答"未开启"；client 改为每 60 s 探测一次，切主时也重新探测 |
| 从 EC 改成其他模式 | client 收到"未开启"后，删掉本机 `ec/` 前缀下的 parity。已存的每个 key 位置留在 master 里，没有影响 |
| 条件不满足 | 沿用这个 flag 现有的做法（master_service.cpp:601–624）：没开 `enable_offload`、开了 `offload_on_evict`、用 CXL 分配时，打 WARNING 并退回 `off`；开了 `enable_oplog` 时同样退回 `off` |
| 默认值 | 不变（代码默认 `mem1_ssd2`）；deploy JSON 里显式写 `mem1_ssd_ec6` |
| 其他 flag（master） | `--ec_min_stripe_width`（默认 2，第 3.2 节）、`--ec_rebuild_read_bytes_per_host`（默认 200 MiB/s，第 7.4 节）、`--ec_degraded_ttl_s`（默认 24 h，第 7.1 节）、`--ec_fault_domain`（`host` / `process`，默认 `host`，第 3.1.3 节） |
| 磁盘容量 | 开 EC 时，local engine 的容量（以及 `disk_bytes_limit`）按 (k+1)/k 扩大，k = min(N, 主机数 − 1)，让 data 部分和单副本一样大。parity 和 data 共用这份容量和水位。示例：每 client 4 TiB → 4.67 TiB，0.9 水位下约占 /data（7.0 TiB）的 60%；上线前要确认每台 /data 的余量（具体数值上线前按各集群 /data 余量确认） |
| 扩容的影响 | 唯一 key 数和单副本相同：master 内存、local engine 索引都和现在一样。SSD 写入量仍是 1.17×，由 put 速率决定，和容量无关 |

升级顺序：先升级 master（EC 保持关闭），再升级全部 client，最后把 master 的 `cross_host_replica_mode` 改成 `mem1_ssd_ec6`。

## 11 遗留问题

| # | 问题 | 当前建议 |
| --- | --- | --- |
| 7 | 无保护比例：降低淘汰波次的幅度（例如 low watermark 0.88） | 先加指标，看实测 |
| 8 | bucket 大小的实际分布（关系到补零浪费） | 加 `ec_parity_overhead_ratio` 指标 |
| 9 | 阶段 0 | 容量扩大后，命中率的 A/B 已经不需要。改为：确认各集群 /data 余量；在测试集群上测编码流量（R10）对前台读延时的影响 |
| 10 | `--remote_push=false` 下第一次失败的判定时间 | prod 没有使用这个模式 |
| 11 | 读修复：解码出的 value 是否写进本机作为真副本 | v1 不做，由 bucket 级重建负责 |
| 12 | put p99 比单副本高（第二轮 +19%，第三轮 +9.7%，同期 off 自身漂了 +9%） | 已定（2026-11-27）：put 不设硬门槛，尽力做好。第三轮实测比现网 `mem1_ssd2` 低 26.6%，第 14.2 节已按此修改 |
| 13 | 解码读 p99 未达 3 倍（RoCE 丢包时约 200 ms 的 RTO 被 k 个并行读放大） | 和环境有关：prod 开了 PFC 后 RoCE 丢包少了 97%，到正式环境复测 |
| 14 | 和 EC 无关的两个老问题（第 13 节 ①②）：推送读的迟到写造成静默错读；死节点吸走写入 | ① 已定（2026-11-27）：根治，并入这次交付，作为 PR 7，见 [push-deadline.md](push-deadline.md)。② 已定（2026-11-27）：做 client 状态管理，并入这次交付，作为 PR 6，见 [client-state.md](client-state.md) |
| 15 | 重建出的热数据很快又失去保护：它和刚封口的冷 bucket 组条带，冷搭档一被淘汰，条带就失效（第 6 节"局限"） | v1 不做"重新结对"，按原定；到 prod 规模（保留时间按小时计）再看 `member_gone` 的实际比例 |

client 状态管理（第 14 条 ②）的设计见 [client-state.md](client-state.md)。

### 11.1 整体评审发现（2026-11-26）的处理

| # | 问题 | 处理 | 状态 |
| --- | --- | --- | --- |
| R1 | X 被 sweep 后，保留的副本和 master 现有的不变量冲突 | degraded 期间保留 local disk segment，`--ec_degraded_ttl_s` 默认 24 h（第 7.1 节） | 已定 |
| R2 | 按 `seal_time` 重建会漏掉 LRU 留下的热数据 | 先按解码读次数排（第 7.4 节） | 已定 |
| R3 | degraded 条带的其他成员被淘汰 | 保留并放进紧急队列（第 7.4 节） | 已定 |
| R4 | 解码读的触发条件 | 排除 `OBJECT_NOT_FOUND`（第 5.2 节） | 已定 |
| R5–R10 | 正常读路径的实现约束 | 第 5.3 节 | 已定 |
| R11 | 写入不均时 `pending_` 积压 | 每台取最新，主机间按等待最久挑，超过 5 分钟放弃（第 3.2 节） | 已定 |
| R12 | 3 台主机组不出条带 | flag `--ec_min_stripe_width`，默认 2，测试可设 1（第 3.2 节） | 已定 |
| R13 | local engine 拿不到位置 | 暴露索引里已有的位置（第 4.2 节） | 已定 |
| R14 | offset 编码上限 | bucket_id 32 位 + offset 32 位（字节，最大 4 GiB），仍是 8 B（第 4.2 节） | 已定 |
| R15 | X 同一 instance 回来后的孤儿 bucket | X 全量上报后让它删掉（第 7.1 节） | 已定 |
| R17 | parity 从不被读，会先于它保护的热成员被淘汰 | evict-if-idle 按条带内成员最近一次被读的时间保留 parity（第 6 节） | 已定 |
| R16 | RemoveAll 之后 BucketManager 的表没跟着变 | master 执行 RemoveAll 时重置 BucketManager，对所有 client 置 `need_full` | 已定 |

**已核对、没有问题的**：切主后 master 的心跳快照不可信（`trusted=false`），没 ping 过新 leader 的 client 查不到记录，L 都按 0 处理（master_service.cpp:14135–14141），所以不会出现"切主后所有读方都去解码"的风暴。

## 12 改动范围

| 模块 | 改动 |
| --- | --- |
| local engine | bucket 写成和删除的回调；`SubmitReadBucketRange`（含 meta 区，校验 seal，不 Touch）；put 完成和 Scan 带 (bucket_id, offset)（R13） |
| real client | `EcHeartbeat` 上报；parity 组的淘汰询问（`EcStripeIdle` → `KeptGroup`）；EncodeTask（回读、XOR、写 parity）；RebuildTask（P 本机 parity + 读 k−1 个成员、XOR、普通 SubmitPut、`ReplaceLocalDisk`、按结果删本机 key）；`ReadBucketRange` 服务（推送进请求方 staging）；读路径改用 `BatchGetReplicaListEc`，加解码读；DiskTier 过滤 `ec/` 前缀，填 `bucket_id` / `offset` |
| master | BucketManager 线程及各表；`EcHeartbeat` / `BatchGetReplicaListEc` / `ReplaceLocalDisk`；任务 `EncodeTask` / `RebuildTask` / 删除 parity；`disk_loc` 及 Simple HA 编解码；degraded local disk segment 和截止时间；只对 degraded owner 查条带的可读判断；evict-if-idle 对 degraded 条带的保留和紧急队列；`stripes_.last_access_min` 和 `EcStripeIdle`；RemoveAll 重置；resync |
| 指标 | 受保护 / 未受保护字节；`ec_stripe_invalidated_total{cause}`；parity 保留次数和字节；条带数与宽度分布；`ec_parity_overhead_ratio`；编码丢弃数；解码读次数、成功数、延迟；重建排队数、字节数、因截止线跳过数 |

## 13 实施步骤

**硬约束：每个 PR 合入后，`mem1_ssd_ecN` 以外的模式（`off`、`mem1_ssd2`、`mem2_ssd2`）行为不变。**

例外：PR 6 和 PR 7 修的是所有模式都有的老问题，有意改变所有模式的行为，都是用户 2026-11-27 决定并入这次交付的。各自单独一个 PR，有自己的合入门槛；PR 1–5 仍守上面的硬约束，PR 6、PR 7 出问题不挡它们合入。
- PR 6（client 状态管理，[client-state.md](client-state.md)）：修掉死节点吸走写入，并让 TTL 后同一 instance 回来不再 rescan。合入门槛见 client-state.md 第 5 节。
- PR 7（推送读截止时间，[push-deadline.md](push-deadline.md)）：修掉推送读的迟到写导致的静默错读。只改 real client，对老 owner 行为不变。

目的是让 EC 和其他特性保持正交，现有模式的测试不用因为 EC 重做，从而压低测试代价；不是为了不变而不变。所以像下面 PR 3 的探测这种明确、可忽略的差异是允许的。

做法：所有 EC 代码路径都挂在一个判断上，不开 EC 时走原来的代码，不是"新代码在非 EC 模式下等价"。

| 位置 | 判断 | 不开 EC 时 |
| --- | --- | --- |
| master | `IsEcMode()`：`cross_host_replica_mode` 是 `mem1_ssd_ecN`，且没有退回 `off` | BucketManager 不启动；不建任何 EC 表；不接受位置（`NotifyOffloadSuccess` 里的 `bucket_id` / `offset` 不写入，WAL 和现在逐字节相同）；stale 判定、sweep、evict-if-idle 走原代码 |
| real client | `ec_active_`：只有 `EcHeartbeat` 回答"已开启"后才为真 | 读用 BGRL，不调 `BatchGetReplicaListEc`；local engine 不注册写成和删除的回调；不建 outbox；DiskTier 的淘汰通知不分组询问 parity |

每个 PR 里可能碰到其他模式的地方，以及守法：

| PR | 碰到共享路径的改动 | 守法 |
| --- | --- | --- |
| 1 | put 完成回调和 `Scan` 多带位置；新增回调 | 只加字段，不改已有字段的含义；回调没人注册时为空操作；local engine 一致性测试和 bench 的 put / get 吞吐与延时不变 |
| 2 | `LocalDiskReplicaData` 多 8 B；WAL 复用字段；`!= OFF` 改成"是否双副本模式"；BGRL 拆成共用实现（R5） | `static_assert` variant 大小不变；不开 EC 时不写位置字段，WAL 内容和现在相同；`Mem1Ssd2Test`、双副本 Simple HA 测试、全部 master 测试不改用例直接通过；BGRL 的回包、租约、promotion 计数、指标和改前逐项对比 |
| 3 | client 探测 master 是否开了 EC | 唯一的差异（已接受）：不开 EC 时，每个 client 每 60 s 一次 `EcHeartbeat` 探测；老 master 回答函数不存在，只记一次 INFO 日志。不加 client flag，开关仍只在 master 上 |
| 4 | 读路径 | `ec_active_` 为假时完全不进新代码 |
| 5 | degraded、stale 判定、sweep、evict-if-idle | degraded owner 只会在 EC 模式下出现；新增分支一律先判断 `IsEcMode()` |

**阶段 0 结果（2026-11-26）**：

① /data 余量核算：21 台运行 mc-client 的典型生产节点，/data 容量为 6.93 TiB，local engine 额定容量为 4.00 TiB。按扩容后 4.67 TiB × 0.9 水位估算，加上 /data 上其余已用空间 0.83–1.88 TiB，总需求 5.03–6.08 TiB（最高约 88%，全部小于 95% 上限），可按 4.67 TiB 部署。

② 编码流量的影响：并入集成第一轮，用真实编码测。原因：
- 磁盘侧，编码回读走 local engine 的 P2 队列和后台 8 MiB 预算，这条路径已经实测过能保护前台读（local-engine.md 3.4）。
- 网络侧，每台约 210 MB/s 的 RDMA WRITE，只占 200 Gbps 链路的约 1%。真正的风险是生产存储网的丢包行为，小型测试集群复现不了，合成流量测出来的结论不能代表生产环境。
- 超标时的几个备选（降低编码速率、低峰编码、改为从内存副本发送）都在现有架构内，不影响 PR 1–3 的接口。
- R10 的在途字节上限先取每台 32 MiB（常量），集成第一轮按实测调整。

**集成第一轮结果（2026-11-27，4 节点测试集群，k=3，每台写 250 MB/s）**：

| 项 | 结果 | 目标 | 判定 |
| --- | --- | --- | --- |
| 受保护比例 | 0.934（最低 0.900） | ≥ 0.90 | 达到 |
| parity 开销（parity / 受保护） | 0.367（理论 0.333；bucket 大小不一的补零，p50 63.5 MB、p10 24 MB） | — | 记录 |
| SSD 写入量 | off 的 1.378 倍 | ≤ 1.333 × 1.03 = 1.373 | 略超（补零） |
| 故障后受保护 key 的读成功率 | 100%（约 33 万个 key） | ≥ 99% | 达到 |
| 解码读错读 | 0（约 50 万个 key，逐字节校验） | 0 | 达到 |
| 第一次失败到解码完成 | 在途批 6.0 s；内存副本在故障机上 1.5 s | ≤ 7 s | 达到 |
| 解码读 p50 / p90 / p99 | 3.1 / 4.8 / 201 ms（远端 SSD 1.5 / 2.2 / 4.5 ms） | p99 ≤ 3× | p99 未达（1.7% 碰上 RoCE ~200 ms RTO，k 个读放大了长尾） |
| 其他模式不变（off，新旧二进制） | batch_get、BGRL、put、master/client CPU 和内存差异都在噪声内 | 噪声内 | 达到 |
| 编码流量对前台的影响（在途 32 MiB） | 远端 SSD 读 p99 +12%；put p99 +41%；BGRL p50 +24%、p99 +2.6%；NIC tx +74% | p99 ≤ +10%，put ≤ +5% | 未达，第二轮调低在途上限、加编码限速后重测 |
| master 开销 | CPU 0.353 vs 0.342 核，RSS 11.32 vs 11.30 GiB | — | 可忽略 |
| master 重启后条带恢复 | 修复后 adopt 979 / reject 2 | — | 达到 |

第一轮修掉的 bug（都在 BucketManager）：`EcStripeIdle` 从分钟开头算 idle（见第 6 节 R17）；无 Simple HA 的 master 重启后，还没重新挂载的 owner 被立即遗忘，一半 adopting 条带被拒（改为从第一次被提到起等 60 s）。

第一轮发现的两个和 EC 无关的老问题（2.0 现网也有）：① 推送读的迟到写：对端进程被冻结超过截止时间时，读方已放弃并复用缓冲区，对端恢复后仍会写入（截止时间从对端处理请求时算起），造成静默错读；老版本 dc43f64e 同样复现。② 死节点在 `client_ttl` 内吸走写入：活着的 segment 都接近满、全局又低于淘汰高水位时，分配全落到死节点的内存 segment 上，写入全部失败。两者另行处理（第 11 节）。EC 自己的 decode staging 和编码接收块也走推送，按 ① 的修法单独处理：没拿到 fence 确认的区域不再复用。

**集成第二轮结果（2026-11-27，4 节点测试集群，k=3，每台写 250 MB/s）**：

| 项 | 结果 | 目标 | 判定 |
| --- | --- | --- | --- |
| 编码流量对前台的影响（在途 8 MiB，编码读限速 400 MiB/s） | 远端 SSD 读 p99 +9%（第一轮 +12%）；batch_get、ssd_remote、ssd_local p99 分别为 −1%、0%、−1%；BGRL p99 +1%；put p99 +19%（1189 → 1412 µs，第一轮 +41%）；NIC tx +64% | p99 ≤ +5%，put 同 | put 未达；远端 SSD 读超过 5%，但在 R10 的 10% 以内 |
| 受保护比例 | 均值 0.935，最低 0.898 | ≥ 0.90 | 均值达到 |
| 降级和重建（kill -9，`client_ttl` 60 s，限速每台 100 MiB/s） | kill 后 63 s 进入 degraded；572 个条带共 34.7 GB，391 s 重建完，0 失败；134,197 个 key 全部"已替换"；重建读合计 243 MiB/s（预算 300 MiB/s）；被读的条带约 60 s 内先重建完 | 带宽 ≤ flag × 主机数；按解码读次数优先 | 达到 |
| 重建期间的前台读 | batch_get、ssd_remote、远端 SSD 读、put 的 p99 都没有升高；本机 SSD 读 p99 +16%，原因是少了一台主机后负载更重，重建结束后也一样 | ≤ +10% | 基本达到 |
| 故障后被读 key 的成功率 | 故障 10 s 后 100% | ≥ 99% | 达到 |
| degraded 期间以同一 instance 回来 | 不 rescan；取消 884 个还没开始的重建；对 136 个孤儿 bucket 下发 delete_bucket；回来后不再解码 | — | 达到 |
| 盘被清空后以新 instance 回来 | master 认出新 instance，1 个条带以 owner_new_instance 结束，其余继续重建；静置后 parity 数和条带数都是 1828 | 没有孤儿 parity | 达到 |
| 编码或重建中途 kill P | 任务超时后重派，全部收敛；1341 个重建 OK，0 个放弃；没有孤儿 parity | — | 达到 |
| Simple HA 切主（所有 client 都活着） | 4.1 s 选出新 leader，resync 2.0 s，2016 个条带全部 adopt | — | 达到 |
| 冻结成员主机再恢复（`remote_push=false`） | 3080 万个 key 逐字节校验，错读 0；隔离区生效 | 错读 0 | 达到 |
| 冻结成员主机再恢复（默认推送） | 两次分别错读 23 个、157 个，全部来自推送读的迟到写（老问题 ①）；解码读错读 0 | — | 老问题 |
| 模式切换、RemoveAll | 从 ec6 切到 off，4 s 内删掉全部 1699 个 parity；切回 ec6 后在下一次 60 s 探测时开启；RemoveAll 后 resync 0.9 s | — | 达到 |
| 解码读 p99 | 187 ms，和第一轮相同：RoCE 约 200 ms 的 RTO 被 k 个并行读放大 | ≤ 远端 SSD 读 p99 × 3 | 未达（环境的长尾） |

第二轮发现的问题，修法已定，第三轮验证：
1. 无 HA 的 master 重启后组出 1654 个宽度 1 的条带：改 resync 退出条件（第 4.3 节），kMin 改为所有条带的下限（第 3.2 节）。
2. 切主时有 owner 已故障，resync 要等满 60 s：同样由第 4.3 节的新条件解决，约 20 s 退出。
3. 切主后 R17 的初值让热条带的 parity 被淘汰：adopt 的条带从 resync 时间算起（第 6 节）。
4. 重建失败后立即重试，没有退避：改为退避重试，最多 8 次（第 15.8 节）。
5. 第二次故障时 2105 个 key 读不到（-704）。key 级追踪的结论：
   - 这些 key 在第一次重建时迁到了校验节点 P，读一直走 P 那份。之后它们的条带因冷搭档被淘汰而失效（第 6 节"局限"）。
   - P 节点故障进入 degraded 时，这些不受保护的副本被删掉。它以同一 instance 回来后没有 rescan，登记再也没回来。
   - X 回来时 rescan 多出的那份，反而让这批 key 在 P 节点故障期间仍然可读，直到 X 第二次故障。
   - 修法：进入 degraded 时不再删除不受保护的副本，只判为不可读（第 7.1 节）。原先打算的"rescan 不登记第二份副本"撤回，那样丢失会更早发生。

**集成第三轮结果（2026-11-27）**：性能对比用 4 节点，其余故障场景在 3 节点测试集群上跑（k=2）。

| 项 | 结果 | 判定 |
| --- | --- | --- |
| 三种模式性能（各 25 min，同负载） | put p99：off 1297 µs，`mem1_ssd2` 1940 µs，ec6 1423 µs；ec6 比 `mem1_ssd2` 低 26.6%，比 off 高 9.7%（这一轮 off 本身比第二轮漂了 +9%）。`mem1_ssd2` 相对 off：PutStart/PutEnd +51%/+56%，BGRL +184%，NotifyOffload +387%，master CPU +27%；ec6 的这些项都在 ±3% 以内。NIC tx：`mem1_ssd2` +25%，ec6 +64%；盘写：`mem1_ssd2` +100%，ec6 +37% | put 比 `mem1_ssd2` 好，见第 11 节第 12 条 |
| 无 HA 重启，一台一直没回来 | resync 20.0 s，宽度 1 的条带 0 个；被拒的旧条带 1342 个，其中 1037 个是 master 忘掉它的那一刻被拒的 | 达到 |
| 无 HA 重启，一台在 40 s 内回来 | resync 20.0 s，宽度 1 的条带 0 个，被拒 2 个（第二轮 395 个） | 达到 |
| Simple HA 切主，所有 client 都活着 | 4.0 s 选出新 leader，resync 0.99 s；切主后 3 波淘汰中，因 parity 被淘汰而失效的条带 160 个，切主前 3 波 242 个；受保护字节 218–230 GB | 达到（R17 初值修复生效） |
| Simple HA 切主，有一台已故障 | resync 20.0 s，信任 1273 个成员；kill leader 后 25 s 起故障机上的 key 读取成功率 ≥ 99%（第二轮约 65 s），错读 0 | 达到 |
| 冻结成员主机，验证重试退避（关推送） | 766 个条带重建，24 次失败；重试间隔：第 2 次最短 32.1 s，第 3 次 64.1 s，没有早于退避时间的；单个条带最多试 3 次，没有放弃的；错读 0 | 达到 |
| P 宕机后以同一 instance 回来 | P 宕机期间只在 P 上的 key 读不到，P 回来后全部可读，错读 0。但 P 回来时做了一次 rescan：只剩 2 台存活时组不成条带，P 被 kill 时不拥有任何条带，按 7d6eb13e 的规则 TTL 一到就卸载了盘。这正是 PR 6 要覆盖的情况（所有模式都保留盘），第四轮验证 | 符合 7d6eb13e 的行为 |
| 进入 degraded 时不删副本（补测，直接验证） | X 上 12,000 个热 key 所在的条带都已失效，X 还拥有 1218 个有效条带。进入 degraded 后 32 s 检查，12,000 个 key 都还登记着；degraded 期间读返回 `REPLICA_IS_NOT_READY`（另有约 1% 解码读到）；X 以同一 instance 回来后不 rescan，2 s 内读取 100%（第二轮同样情况下 17% 读不到） | 达到 |

**集成第四轮结果（2026-11-28，涵盖客户端四态与推送截止时间联动场景）**：在 3 节点测试集群上跑（k=1，不组新条带）。全程错读 0，没有发现代码问题。明细见 [client-state.md](client-state.md) 第 7 节和 [push-deadline.md](push-deadline.md) 第 4 节的场景，这里只列 EC 相关的和总的判定。

| 项 | 结果 | 判定 |
| --- | --- | --- |
| client 状态（off：kill、写满、清盘、除名 600 s、群体事件；`mem1_ssd2`；Simple HA 切主时有过期 client） | 3 s 后 put 100%（写满时第二轮只有 42%）；TTL 后盘登记保留、不可读；同一 instance 回来不 rescan、立即 100%；清盘的新 instance 约 2 s 内让旧的除名；冻结 3 台不阻断、2 台阻断；切主后过期 client 立即是过期状态，回来不 rescan | 达到 |
| EC 回归（degraded、重建、kill P、新 instance、冻结） | 同一 instance 回来都不 rescan（唯一一次是超过 `--client_delist_s=1800` 被除名后，符合预期）；静置后 parity 999 = 条带 999，没有孤儿；新 instance 的前任等条带结束才除名（约 4 min） | 达到 |
| 冻结 owner 15 s × 4，关推送 / 默认推送 | 错读 0（第二轮默认推送 23 和 157）；冻结窗口外推送比例 1.00 | 达到 |
| 时钟差：固定 +5 s；运行中跳 +2 s | 固定差推送比例 0.997（不偏移的 0.996）；跳变后 2–5 s 内各读方改为拉取，约 40 s 后恢复推送 | 达到 |
| off 模式稳态（PR 6、PR 7 改前改后，同负载各 25 min） | PR 6：batch_get +3.7%、BGRL −0.8%、ssd_remote +0.6%、master CPU +2.1%；PR 7：batch_get +0.7%、ssd_remote +0.6%、client CPU 不变。同一基线跑两次 put p99 就差 12%，都在噪声内 | 达到 |

- 3 台时有两处看起来像问题、实际符合设计：
  - 一台当过 P、承接了重建出的单副本，它再被 kill 时这批 key 读不到。原因是 k=1 时不组新条带，和第三轮相同；4 台以上不出现。
  - 截止线以外又没人读的条带一直留在普通队列里，不派发，直到 X 被除名（第 7.4 节，等它自然淘汰）。监控上看像重建卡住，所以把它们单独计为 `master_ec_rebuild_queue{queue="past_cutoff"}`，不再算在 `normal` 里。

**rebase 后补测（2026-11-28，7 个 PR 叠在 Myria-KV v2 基线 上，9caeb6c6）**：上游重写了内存淘汰（b8f36b1d，按租约阈值跨 shard 淘汰，`--enable_cross_shard_lru_eviction`，默认关），PR 6 的亚健康 segment 规则在新代码上重新实现，所以补测淘汰相关的场景和稳态。

| 项 | 结果 | 判定 |
| --- | --- | --- |
| 活着的 segment 接近满时 kill 一台，flag 关 | kill 后 4 s 起 put 100%（384,768 次）；每个淘汰任务都达到目标；X 回来不 rescan，没有多淘汰 | 达到，和第四轮一致 |
| 同上，flag 开 | put 同样从 4 s 起 100%；61 个淘汰任务全部达标，没有空扫；亚健康后第一个任务只释放了目标的 67%（分钟环的估计还含着亚健康 client 的内存），下一个任务恢复；X 回来后多淘汰在 ±2.3% 以内 | 达到（偏差记在 client-state.md 第 6.1 节） |
| off 模式稳态，上游 89f942c3 对比 9caeb6c6 | put p99 −4.3%、batch_get +1.9%、BGRL −0.6%、ssd_remote +1.8%、master CPU +2.2%；上游自己跑两次就差 put +5.1%、PutEnd +20% | 噪声内 |

**分阶段合入顺序**：按本文档设计依次落地阶段 1–7（Local Engine → Master Location → BucketManager → Decode Read → Rebuild → Client State → Push Deadline）。

每个 PR 的合入门槛：
1. 现有全部测试集不改用例、全部通过：master 各测试二进制、`Mem1Ssd2Test`、Simple HA、local engine 一致性、real client 测试。
2. 测试环境用 `off` 模式对比改前和改后的版本：put / get / BGRL p99、master CPU 和内存、WAL 写入字节，差异在噪声内。
3. 代码评审时逐个检查新增分支，都要挂在上面两个判断之一上。

每个 PR 带单测，并在测试环境跑一遍。

**分支与依赖**：
- 每个 PR 一个功能分支；第 13 节表里的"依赖"列就是它的基线。
- PR 1（local engine）和 PR 2（master）互不依赖：两者都从 Myria-KV v2 拉分支，可以并行开发和评审。为此"real client 填位置"挪到了 PR 3，PR 2 只改 master。
- PR 3 起是一条链：PR 3 基于 PR 1 和 PR 2 合入后的 Myria-KV v2；前一个还在评审时，后一个先基于前一个的分支开发，PR 目标先指向前一个分支（叠加 PR）。
- 依赖链上各阶段按顺序合入主干，前序合入后后续分支基于最新主干 rebase 验证。
- 设计文档先单独提一个 PR 合入 Myria-KV v2；之后实现和设计有出入时，在对应的 PR 里一起改文档。

**测试节奏：PR 只是评审和合入的单位，测试按集成分支整体做**

| 层次 | 在哪里跑 | 什么时候 |
| --- | --- | --- |
| 单测、现有测试集（"其他模式行为不变"的第 1 条门槛） | 各 PR 分支，测试节点编译运行 | 每个 PR 写完就跑，分钟级 |
| 二进制级集成测试（多节点、真实 master + 多个 real client + 测试驱动） | 全量集成验证（阶段 1–5 组合） | 两轮，见下 |

- 集成第一轮：PR 1–3 写完后。看编码路径：受保护比例、条带宽度、parity 开销、切主后条带表补齐，以及非 EC 模式（`off`）改前改后的性能对比。这一轮跑的同时，接着开发 PR 4、5。
- 集成第二轮：PR 1–5 写完后。跑第 14.3 节的故障场景。
- 集成测试中发现的问题，在集成分支上一起改；改动用 `git commit --fixup` 记到它所属的 PR 提交上，测试通过后 `rebase --autosquash` 整理回各 PR 分支。PR 保持清晰的边界，测试也不用每个 PR 重跑一遍。
- PR 按顺序提给评审，合入顺序不变。

| 步骤 | 内容 | 依赖 | 合入后的状态 | 验证 |
| --- | --- | --- | --- | --- |
| 0 | 不改代码，验证两个前提：① 各集群 /data 能否放下 (k+1)/k 的容量（Prometheus `node_filesystem` 只读查询）；② 编码流量对前台读的影响：测试集群跑 replay，同时在各主机之间按写入量 1:1 打回读 + 跨主机推送的合成流量，对比 batch_get、ssd_local、ssd_remote 的 p99 | — | 不改代码 | ① 确定各集群的容量值；② 定下 R10 的在途字节常量。p99 上涨超过 10% 时，先改设计（降低编码速率、低峰编码，或改为从内存副本发送）再写代码 |
| 1 | local engine：bucket 写成和删除的回调；`SubmitReadBucketRange`（读 body 和 meta 区，校验 seal，不 Touch）；put 完成回调和 `Scan` 带 `(bucket_id, offset)` | — | 只是多了接口，没有调用方 | local engine 一致性测试 + 新接口单测 |
| 2 | master：`disk_loc` 和 WAL / checkpoint 字段复用；解析 `mem1_ssd_ecN` 和各 flag；`ProcessOffloadNotification` 在 EC 模式下收位置；`BatchGetReplicaListEc`（这一步只返回位置）。只改 master | —（和 PR 1 并行） | 能收、能存、能返回位置，但还没有 client 发位置 | HA 新旧混跑；切主后位置不丢；BGRL 副作用不变（R5）；用 fake client 发位置的单测 |
| 3 | real client 填位置（从 PR 2 挪过来）；BucketManager、`EcHeartbeat`、组条带、编码、parity、resync；`EcStripeIdle`（R17）；RemoveAll 重置（R16） | PR 1 + PR 2 | 数据受保护，但还没有路径用它 | 受保护字节比例；编码流量对前台读的影响；切主后条带表补齐 |
| 4 | 读路径：`BatchGetReplicaListEc` 返回条带成员，加解码读（第 5 节，R4–R8） | PR 3 | 故障时能读，但不恢复冗余 | 故障注入下的解码成功率和延时 |
| 5 | degraded、bucket 级重建、紧急队列、`ReplaceLocalDisk`、X 回来的处理（R1–R3、R15） | PR 4 | 完整功能 | 第 14 节全部用例 |
| 6 | client 状态管理：亚健康时阻断分配，TTL 过期后保留盘的登记，除名（[client-state.md](client-state.md)），只改 master | PR 5 | 所有模式都按新的生命周期；EC 的 degraded 并入 TTL 过期状态 | client-state.md 第 7 节，即集成第四轮 |
| 7 | 推送读的截止时间按 owner 时钟判定，时钟差不稳定时改为拉取（[push-deadline.md](push-deadline.md)），只改 real client | PR 5（和 PR 6 无交集） | 推送读不再有迟到写；老 owner 照旧 | push-deadline.md 第 4 节，并入集成第四轮 |

## 14 测试与验收

### 14.1 单测

| 模块 | 覆盖 |
| --- | --- |
| local engine | 回调的时机和顺序（写成在 trailer 落盘后，删除在文件 unlink 前）；导出不 Touch；seal_tag 不一致时失败；put 完成和 Scan 的位置与实际读到的一致；重启后位置不变 |
| master | `disk_loc` 打包边界（bucket_id 32 位、offset 4 GiB、bucket_id = 0 表示没有位置）；WAL / checkpoint 新旧版本互读；组条带规则（每台取最新、主机间等待最久、超时、kMin、k = min(N, 存活 − 1)）；条带失效的各种原因；stale 判定对 degraded owner 只看条带；R3 保留和紧急队列；`ReplaceLocalDisk` 条件替换和幂等；`EcStripeIdle` |
| real client | outbox 抵消、上限、溢出后全量；全量和增量衔接；旧 epoch 的任务放弃；编码时成员缺失；解码读只在故障信号下触发（R4）；解码结果写进 staging 再拷进目标；重建中断后重做 |

### 14.2 验收标准

正常运行：EC 与单副本对比，EC 的容量按 (k+1)/k 扩大，同一负载，同一环境。

| 指标 | 标准 |
| --- | --- |
| L3 命中率 | 差值 ≤ 0.3 pt（同版本两次跑的噪声量级） |
| batch_get、ssd_local、ssd_remote 的 p50 / p99 | 上升 ≤ 5% |
| master BGRL p99 | 上升 ≤ 5% |
| put p99 | 尽力做好，不设硬门槛（2026-11-27 定）。第三轮：比 off 高 9.7%，比 `mem1_ssd2` 低 26.6% |
| SSD 写入量 | ≤ 单副本 × (k+1)/k × 1.03 |
| 受保护字节比例 | ≥ 90%（不含 offload 后 1 分钟内的数据） |

故障：kill -9、断电或断网一台主机。

| 指标 | 标准 |
| --- | --- |
| 读 X 上数据的成功率 | 故障 10 s 之后 ≥ 99%（超出的部分只能是条带失效或不受保护的数据） |
| 故障期间的命中率 | 比无故障同期下降 ≤ 1 pt（单副本下约下降 1/N 的命中） |
| 解码读 p99 | ≤ 正常远端 SSD 读 p99 × 3 |
| 第一次失败到解码完成 | ≤ 7 s（推送 fence 最长 6 s） |
| 重建 | 读带宽 ≤ flag × 存活主机数；重建期间前台读 p99 上升 ≤ 10%；按解码读次数优先 |
| degraded 结束后 | master 里没有 X 的副本残留，各台没有孤儿 parity |
| 数据正确性 | 测试驱动对每个读回的 value 做内容校验，错读为 0 |

### 14.3 场景用例

| 场景 | 看什么 |
| --- | --- |
| 正常写读，k 取 1、2、6（`--ec_min_stripe_width=1` 用于 2 台环境） | 条带宽度分布；受保护比例；parity 开销 |
| kill -9 一台，同一 instance 在 `client_ttl` 内回来 | 期间解码读；回来后不 rescan、没有重建 |
| kill -9 一台，超过 `client_ttl` 不回来 | degraded、重建顺序、紧急队列、截止线、24 h 上限 |
| 一台盘被清空后以新 instance 回来 | 旧成员按离开处理 |
| master 切主（期间有 / 没有主机故障） | resync 补齐时间；stale 判定不误删；`ec_epoch` 换代后旧任务放弃 |
| 编码或重建中途 kill P | 任务重派、收敛，没有孤儿 |
| 淘汰波次期间 | outbox 积压；BGRL p99；R17 的 parity 保留 |
| RemoveAll | BucketManager 重置，各台全量上报 |
| 从 `mem1_ssd_ec6` 切到 `off` 再切回 | parity 被清理；没有错读 |
| 新旧 master 主备混跑 | 位置丢失只影响保护，不影响读 |

## 15 实现要点（dry-run，2026-11-26）

按第 13 节的 PR 顺序，从设计走到代码时需要的接口形状、改动点和默认值。代码位置以 Myria-KV v2 基线 为准。其中 L5、L6、L7、B3、B8、G1，以及 M5 / M7 的简化；其余是按推荐写入的，评审有异议的逐条改。

### 15.1 PR 1：local engine

| # | 项 | 做法 |
| --- | --- | --- |
| L1 | 位置类型 | `struct Location { uint64_t bucket_id = 0; uint64_t offset = 0; }`，`bucket_id = 0` 表示没有位置 |
| L2 | put 返回位置 | 新增 `SubmitPut(items, priority, PutDoneWithLocation)` 重载，回调多一个 `std::vector<Location>`；原 `SubmitPut` 包一层调用新的，现有调用方不改 |
| L3 | Scan 返回位置 | `ObjectInfo` 加 `bucket_id`、`offset` 两个字段 |
| L4 | bucket 事件 | 新接口 `BucketObserver { OnSealed(BucketInfo); OnGone(bucket_id); }`，用 `SetBucketObserver` 注册，默认没有。在 IO 线程上调用，不能阻塞（real client 投递到自己的队列）。`OnSealed` 在 trailer 落盘后调用；`OnGone` 在文件 unlink 前调用（淘汰、key 全部删除或覆盖、Clear 都算） |
| L5 | `BucketInfo` | `{bucket_id, body_len, meta_len, seal_tag, seal_time}`（meta_len 供 P 读成员的 meta 区）。`body_len` = trailer 的 `meta_offset`；`seal_tag` = `trailer_crc`；`seal_time` = 这个 bucket 里记录的最大 `write_time_ms`。写入时就知道，重启后 `Open` 读 meta 区时一并算出，不改盘上格式 |
| L6 | 全量快照 | `SubmitListBuckets(sink)` 分页列出所有 bucket 的 `BucketInfo`，在 IO 线程上生成。observer 先注册、再列，所以列出之后的事件都会经过 observer，和快照不重不漏（第 3.1.2 节的衔接） |
| L7 | 导出 bucket | `SubmitReadBucketRange(bucket_id, seal_tag, ranges, priority, done)`：`ranges` 是字节区间，对齐由 engine 处理（各主机对齐单位可能不同，512 或 4096）；bucket 不存在或 seal_tag 不一致返回 `OBJECT_NOT_FOUND`；也可以读 meta 区；不 Touch、不计读统计（R6）。编码和重建用 P2，解码读用 P0 |
| L8 | 内存实现 | `MemoryLocalEngine` 返回空位置、不发 bucket 事件、列 bucket 直接结束；`SubmitReadBucketRange` 返回 `NOT_SUPPORTED`。用它的 client 不参与 EC |
| L9 | parity 的写入 | 一次单 item 的 SubmitPut，value 由多段 Slice 组成：header、成员 meta 副本、XOR body。XOR body 在 value 内的起点按 4 KiB 对齐。单个 item 超过 `bucket_max_bytes` 时会放进一个空的 plan（已核对 plan 循环），所以能写下 |

阶段 1（Local Engine）实现细节：
- `OnSealed` 在 trailer 写完成（O_DIRECT 完成）时发，之后不 fsync（同 local-engine.md 4.2）。掉电可能丢掉最后几个已报 Sealed 的 bucket，靠全量上报纠正。`OnSealed` 一定先于这次 put 的回调，所以 B3 里 P 拿到位置时 seal_tag 已经知道。
- `Open` 恢复不发事件，`Close` 不发 `OnGone`；observer 在 `Close` 时清掉，重新 `Open` 后要重新注册，再用 `SubmitListBuckets` 取全量。
- `SubmitListBuckets` 每页 1024 个，不排序；衔接点是第一页生成的时刻。
- `SubmitReadBucketRange`：越界 `INVALID_PARAMS`，读盘错误 `FILE_READ_FAIL`；按 1 MiB 分块进磁盘队列；计入磁盘队列统计，不计 last_access、read_since_write、evict_kept_* 等；读的过程中 bucket 被删时，fd 保持打开直到读完。
- `seal_tag` 等于盘上 trailer 里的 trailer_crc。

### 15.2 PR 2：master 位置和模式

| # | 项 | 做法 |
| --- | --- | --- |
| M1 | 模式 | `CrossHostReplicaMode` 加 `MEM1_SSD_EC`，另存宽度 N；解析 `mem1_ssd_ecN`，`ToString` 输出原样。改动点：master.cpp（7 处）、master_config.h（20 处） |
| M2 | `!= OFF` | master_service.cpp:601（初始化）、:5025（分配第二副本）、:10257（保护统计）改成 `IsDualReplicaMode()` |
| M3 | 位置的存放 | `LocalDiskReplicaData` 加 `uint64_t disk_loc`；`LocalDiskDescriptor` 也加这个成员，但**不写进** `YLT_REFL(LocalDiskDescriptor, client_id, object_size, transport_endpoint)`，所以 client 协议和 oplog 都看不到。单测要验证序列化结果和改前逐字节相同 |
| M4 | HA 编解码 | `simple_ha_wal_codec.cpp` 的 `ToWire` / `FromWire` 中，LOCAL_DISK 分支读写 `offset` 和 `buffer_address`；热备的两处构造（simple_ha_hot_standby.cpp:1149、:1637）带上位置；msgpack 快照（serializer.cpp）不改 |
| M5 | 接受位置 | `ProcessOffloadNotification` 在 `IsEcMode()` 时读 `StorageObjectMetadata.bucket_id` / `offset` 写进 `disk_loc`，不区分 client；值超过 32 位时不写。不开 EC 时不写，WAL 和现在相同。位置只在 (owner, bucket_id) 属于有效条带时才会被用到，所以 1.x client 填的旧格式值无害 |
| M6 | 新 RPC 的注册 | `BatchGetReplicaListEc`、`EcHeartbeat`、`EcStripeIdle`、`ReplaceLocalDisk` 要在 1.x 的 `WrappedMasterService`（rpc_service.h）和 2.0 的 stub（legacy_master/wire.h）里同时声明。coro_rpc 的函数 id 是限定名的 MD5，两边名字必须完全一致 |
| M7 | 切主后位置不丢 | 不需要特殊处理：位置随副本走 WAL，切主后还在；切主期间新登记的 key 照常带位置（M5 不看 client 是否上报过）。client 在 master-router 的 leader 回调里立即发 `EcHeartbeat` 全量，只是为了尽快补齐条带表 |

阶段 2（Master Location）实现细节：
- Q2 成立：`YLT_REFL` 只序列化列出的成员，`LocalDiskDescriptor` / `Replica::Descriptor` / BGRL 回包 / oplog payload 的字节和改前相同；`sizeof(Replica)` 仍是 88 B。
- N 不进枚举，另存为 `ec_max_stripe_width`；`ToString(mode, N)` 输出 `mem1_ssd_ec6`。
- :601 的外层判断保留 `!= OFF`，让 EC 和双副本共用"条件不满足退回 off"的逻辑；EC 另加 `enable_oplog` → off 的分支。:5025、:10257 改为 `IsDualReplicaMode()`。
- 参数校验：N 格式不对、`ec_min_stripe_width` 不在 1..N（非 EC 模式下按 1..16）、`ec_rebuild_read_bytes_per_host = 0`、`ec_fault_domain` 不认识，都在启动时失败。速率 0 不解释为"不限速"：重建不限速会挤占前台读，必须显式给值。
- 上报的 bucket_id 为 0、为负或超过 32 位都当作没有位置。同一 owner 重新登记时，用最新上报的位置覆盖；新上报没有位置就清掉旧的（旧位置可能指向已经不存在的 bucket）。
- `BatchGetReplicaListEc` 计入 BGRL 原有的 RPC 计数，不另开计数器；EC 关闭时 `locations` 为空。

### 15.3 PR 3：BucketManager 和编码

| # | 项 | 做法 |
| --- | --- | --- |
| B1 | `EcHeartbeat` 处理 | RPC 线程把这一批事件整批投进 MPSC 队列（容量 65536 条，放不下就整批拒绝，client 重发），然后从这个 client 的任务邮箱（互斥锁）取任务返回，不等 BucketManager 处理完。"成功回包" = 已入队；入队后 master 崩了，新 leader 靠全量补回 |
| B2 | 任务 | `task_id` u64；类型：Encode、Rebuild、DeleteParity、DeleteBucket（R15）。超时：Encode 60 s；Rebuild 按 `body_len × k ÷ 限流速率 × 2`，至少 60 s。超时后重派，迟到的结果按 task_id 忽略 |
| B3 | parity 的位置 | EncodeDone 带回 parity 的 `(bucket_id, XOR body 在 bucket 里的 offset, seal_tag)`，存进 `stripes_`。`OnSealed` 先于 put 的回调（PR 1），所以 put 完成时两者都已知道。这样读方读 parity 和读成员一样，都是 `ReadBucketRange` |
| B4 | parity bucket 被删除 | `buckets_` 的条目分 data 和 parity 两种。parity bucket 的 Gone 事件让对应条带失效，不需要单独的 `UnregisterStripe` |
| B5 | client 间的 `ReadBucketRange` | 新 RPC，走 real client 的 RPC 端口（`--port`，`RemoteReadService`）。请求带 bucket_id、seal_tag、字节区间、请求方 TE 地址和目标地址；owner 读进自己的 staging，再用 RDMA WRITE 推进请求方，复用现有推送的 fence |
| B6 | TE 注册的内存 | P：累加缓冲 2 × 128 MiB，加每个成员 2 个 4 MiB 的接收块（k=6 时 48 MiB）。读方：解码 staging 64 MiB。启动时注册，注册失败则启动失败（和现有 staging 一样） |
| B7 | 编码流水 | 每个成员 4 MiB 一块，最多 2 块在途；XOR 在后台 worker 上做（R7）；每台在途字节由阶段 0 定的常量限制（R10） |
| B8 | parity 的淘汰询问（R17） | disk_tier.cpp 的 `OnEvictingGroups`（约 481–565 行）现在把保留 key 当成"不是 master 的"跳过。改为：组里是 `\0\0mooncake_v2/ec/` 前缀的 parity，收集 stripe_id 调 `EcStripeIdle`，按返回的 idle 回 `KeptGroup`；其他保留 key 的处理不变 |
| B9 | 不同步淘汰的突发 | BucketManager 写分片表时每次持锁最多 256 条（R9） |

阶段 3（Master BucketManager）实现细节：
- 内存实测估算约 110 MB（大型集群规模），高于第 3.1 节的 30 MB：线程私有表加一份发布给读方的只读表，以及成员里的不可变信息。master 内存约 400 GiB，可以接受。
- BucketManager 线程不拿元数据分片锁；BGRL 线程持分片共享锁时再拿读表分片锁，锁顺序单向。Simple HA：成为 leader 时启动新的 BucketManager（新 epoch），drain 之前停掉；standby 不跑。
- client 存活 = 30 s 内有过 `EcHeartbeat`（常量）；不存活时它的 pending 移出；不存活且 local disk 已卸载时遗忘它，它的条带失效。
- 选 P 还要求 P 已完成全量上报；每次回包最多带 64 个任务，多了置 `more_tasks`；task_id 以 epoch 低 32 位为基数。
- RemoveAll 重置 BucketManager，epoch 不变、seq 继续递增。
- loopback client（host 策略）回 `enabled=true`，能用解码读，但不当成员也不当 P。
- `ec_stripe_invalidated_total{cause}` 多一个取值 `parity_gone`（P 的 client 被遗忘）。
- resync 中 owner 一直没上报的 adopting 条带，等 PR 5 的 degraded 接手。
- parity bucket 的 Sealed / Gone 在 client 的 outbox 里不做本地抵消；parity 在 EncodeDone 被收下之前就没了，client 把这次编码报为失败。

### 15.4 PR 4：解码读

| # | 项 | 做法 |
| --- | --- | --- |
| D0 | 条带视图的约定（`BatchGetReplicaListEcResponse`，PR 2 已定义类型） | `locations[key][i].stripe_idx` 指向 `stripes[]`，`kNoEcStripe` 表示这份副本不受保护。`stripes[j].members` 依次是 k 个 data 成员，**最后一个是 parity**。`EcStripeMember.offset` 是这个成员要 XOR 的 body 在它文件里的起点：data 成员为 0，parity 为 `parity_offset`。`peer_idx` 指向 `peers[]`，是成员所在 real client 的 RPC 地址（等于 LOCAL_DISK 的 `transport_endpoint`）。读方用 (peer, bucket_id) 等于自己这份副本的 (owner endpoint, `locations` 里的 bucket_id) 认出自己所在的成员，其余 k−1 个 data 成员加 parity 就是要读的 k 个区间。master 只给 live 条带填视图；切主后 resync 期间 `stripe_idx` 一律为 `kNoEcStripe`（第 4.3 节"未知"） |
| D1 | 接入点 | `DataPath` 里远端盘读（`ReadRemoteDisk`）和本机盘读的失败分支。错误属于 R4 的范围时：先按 4.2 的规则找另一台主机的副本（cross-host-replica 4.4.2）；找不到再解码 |
| D2 | 本机盘故障 | 读方自己就是 X、本机盘读返回 IO 错误时，同样解码 |
| D3 | 区间 | value 的 `[offset, offset + size)`，对各成员按 `body_len` 截断，超出部分按 0；parity 读 `parity_offset + offset` 起的同样长度。对齐由各 owner 的 engine 处理（L7） |
| D4 | 截止时间 | 一次解码读整体 6 s（同推送的 `kPushReleaseAfter`），超时按未命中处理 |
| D5 | staging 不够 | 按 value 排队；队列等待计入解码延时指标 |
| D6 | 内存副本读失败 | 单副本部署下，key 的内存副本和 LOCAL_DISK 通常都在 X 上。读方先读 X 的内存副本（RDMA READ）失败后，同一批里就要对这个 key 解码，不能只按未命中返回：cross-host-replica 4.4.3 规定内存读失败不补读，那样第一批会全部未命中，不满足"读失败后立即解码"。内存读由读方发起，返回时已经结束，没有迟到的写，所以接着解码是安全的。R4 的错误范围对内存读同样适用：TE 传输失败、握手失败、被租约拒绝 |

阶段 4（Client 解码读）实现细节：
- 只有 EC 开启时才走 `BatchGetReplicaListEc`；master 没有这个 RPC 时退回 BGRL，并记住这个 leader，换 leader 后重新尝试。
- R4 的错误集合：`RPC_FAIL`、`RPC_TIMEOUT`、`TRANSFER_FAIL`（TE 失败、握手失败、内存租约拒绝）、`LEASE_EXPIRED`（owner 在推送截止前没开始写，按超时算），以及 `FILE_READ_FAIL` / `FILE_OPEN_FAIL` / `FILE_NOT_FOUND` / `FILE_INVALID_HANDLE`。`OBJECT_NOT_FOUND`、`INTERNAL_ERROR`、`INVALID_PARAMS`、`NOT_SUPPORTED` 不解码。
- "同一主机"按 IP 判断（对应 `host` 故障域）；`process` 故障域的单机测试里会多解码一些，数据不会错。
- 4.2 的重选用第一次查询的列表，不重查 master；超出原租约的重读按 `LEASE_EXPIRED` 失败。
- D4 的 6 s：解码开始 6 s 后不再发新的一波；已发出的一波由推送截止和 fence 保证在 6 s 内结束；等 staging 的排队不可取消。常见的单波 ≤ 6 s，多波最坏约 12 s。可以接受：一次解码通常只有一波。
- decode staging 64 MiB，在 EC 第一次开启时注册；注册失败时 EC 保持关闭、打 ERROR，client 照常运行（不按 B6 让启动失败，同 PR 3 的接收块）。
- 单个 value 超过整个 decode staging 时按未命中处理。
- 解码成功的 key 计入 `ssd_remote` 来源。
- async_simple 的坑：在 `collectAll` 之下的协程每多 await 一次 `collectAll` 会泄漏约 104 B（`Slot::chainedSignal` 不释放旧的 handler）。解码改为在同一个 executor 上单独启动，再用 OneShot 等待（`Beside`）。写新代码时注意。
- client 侧在 `mooncake_client_rpc_count` 里用 `rpc_name="BatchGetReplicaListEc"` 单独计数；看板按 BatchGetReplicaList 汇总时要把它加上。
- 对 master 的约束：`peers[]` 和 LOCAL_DISK 的 `transport_endpoint` 逐字相同；parity 成员的 offset = parity_offset、body_len = xor_len，data 成员的 offset = 0；`locations[key]` 非空时和 `replicas[key]` 一一对应。

### 15.5 PR 5：degraded 和重建

| # | 项 | 做法 |
| --- | --- | --- |
| G1 | 进入 degraded | `ClientMonitorFunc` 处理过期 client 的地方（master_service.cpp 约 14314 行）：EC 模式下、这个 client 还有有效条带时，不调 `local_ssd_manager_.UnregisterClient`、不 `MarkLocalDiskDeparting`，记下 `degraded_since`。容量指标照常减掉。现有的 `ClearExpiredClientHandles`（:2940）在 local disk 仍挂载时本来就保留它的副本（:2951–2956），和这个做法一致 |
| G2 | 可读判断 | `IsReplicaReadable`（:4423）：owner 处于 degraded 时，按所在 bucket 的条带是否有效来判断。`ExistKey`、BGRL 都经过它，自动生效 |
| G3 | stale 判断 | PutStart（:5386、:6152）和后台清理（:8956）用 `ok_client_` 判 stale。degraded owner 的副本改成只在条带失效时才算 stale |
| G4 | 其他认定"挂载 = 活着"的地方 | 实现时逐个检查 `HasMountedLocalDiskSegment` 和 `local_ssd_manager_` 的调用方：promotion 跳过 degraded owner；分配不涉及 local disk；指标排除 degraded 盘 |
| G5 | 结束 degraded | 到达截止时间（`--ec_degraded_ttl_s`），或 X 已没有有效条带：走现有的 `UnregisterClient` + `MarkLocalDiskDeparting` → sweep |
| G6 | X 以同一 instance 回来 | X 的 ping 收到 UNHEALTHY 后重新挂载内存 segment；local disk 的登记还在，所以 DiskTier 的探测跳过 rescan（已有逻辑）。master 收到 ping 后退出 degraded |
| G7 | `ReplaceLocalDisk` | 逐个 key 做条件替换：改 owner、endpoint、`disk_loc`；写 Simple HA post-image；local disk 用量从 X 转到 P。P 所在主机已有这个 key 的 LOCAL_DISK 时，删掉 X 的那份，返回"已在 P 上" |

### 15.6 还需要定的

| # | 问题 | 当前建议 |
| --- | --- | --- |
| Q1 | 第 14.2 节的验收数值 | 按表里的建议值 |
| Q2 | M3 依赖"`YLT_REFL` 只序列化列出的成员"。PR 2 第一步先写单测验证 | 验证不过时，改为在 `Replica::Descriptor` 外另传位置，只在 HA 编解码和 `BatchGetReplicaListEc` 里使用 |
| Q3 | 测试环境 | 开发和测试在空闲的测试节点上直接编译和调试，做二进制级别的验证。k ≥ 2 的 XOR、重建、宽度变化：**优先用多台空闲测试机**，每台一个或几个 real client，跨主机的 RDMA、断网和整机故障只有这样才测得真实。空闲主机不够时再补充单机模拟：一台主机上起多个 real client 进程，各用独立的 SSD 目录和端口，master 设 `--ec_fault_domain=process`，每个进程就是一个故障域（第 3.1.3 节），不需要绑不同的 IP。 |

### 15.7 PR 3 的协议定义

PR 3 的 master 侧（BucketManager）和 real client 侧（EC 模块）按本节并行开发。类型定义放在 1.x 的 `rpc_types.h`，2.0 在 `legacy_master/wire_types.h` 拷一份（登记 COPIED.md）。`Uuid` 即 `{uint64_t, uint64_t}`。

**master RPC（WrappedMasterService）**

```text
EcStripeId   { u64 epoch; u64 seq; }
EcBucketInfo { u64 bucket_id; u64 body_len; u64 meta_len; u32 seal_tag; i64 seal_time_ms;
               bool parity; EcStripeId parity_of;          // parity bucket 才填
               i64 last_access_ms; }                       // 只在全量里填（R17 切主后初始化）
EcEvent      { u8 type /*1 sealed, 2 gone*/; EcBucketInfo bucket; }   // gone 只用 bucket.bucket_id
EcMember     { Uuid client_id; string endpoint /*real client RPC 地址*/; u64 bucket_id;
               u64 body_len; u32 seal_tag; u64 meta_off_in_parity; u64 meta_len; }
EcParityHeader { EcStripeId id; vector<EcMember> members;
                 u64 parity_bucket_id; u64 parity_offset /*XOR body 在 parity bucket 文件里的偏移*/;
                 u32 parity_seal_tag; u64 xor_len; }
EcTask       { u64 task_id; u8 type /*1 encode, 2 rebuild, 3 delete_parity, 4 delete_bucket*/;
               EcStripeId stripe; vector<EcMember> members; u32 slot /*rebuild：X 在 members 里的下标*/;
               u64 bucket_id /*delete_bucket*/; i64 deadline_ms; }
EcTaskResult { u64 task_id; i32 error /*ErrorCode*/;
               EcParityHeader parity /*encode 成功时*/; vector<u32> dropped_slots; }
EcHeartbeatRequest  { Uuid client_id; string rpc_endpoint; u64 ec_epoch_seen;
                      bool full; u32 page; u32 pages;      // 全量分页；增量 full=false
                      vector<EcEvent> events; vector<EcTaskResult> results;
                      vector<EcParityHeader> parities; }   // 只在全量里
EcHeartbeatResponse { bool enabled; u64 ec_epoch; bool need_full; bool more_tasks;
                      vector<EcTask> tasks; vector<EcStripeId> degraded; }  // degraded 供 PR 5
EcHeartbeat(EcHeartbeatRequest) -> tl::expected<EcHeartbeatResponse, ErrorCode>
EcStripeIdle(vector<EcStripeId>) -> tl::expected<vector<i64>, ErrorCode>   // idle ms；-1 = 条带已失效
```

- `EcHeartbeat` 返回函数不存在（老 master）或 `enabled=false` 时，client 关闭 EC（第 10 节），每 60 s 再探测一次。
- 全量：client 在 `ec_epoch_seen` 和回包里的 `ec_epoch` 不一致、收到 `need_full`、启动、outbox 溢出时发；各页 `full=true`，最后一页 `page+1 == pages` 之后 master 视为这个 client 全量完成。
- 增量事件按 outbox 顺序；master 侧整批入队，队列满时返回 `UNAVAILABLE_IN_CURRENT_STATUS`，client 原样重发（B1）。返回类型必须带 `tl::expected` 包装：struct_pack 会校验结果类型的哈希，两边不一致就反序列化失败。
- 实现时补充的语义（client 与 master 侧对齐语义）：
  - `need_full` 是持续标志：master 收齐一份完整全量（所有页）之前一直带着它；client 在全量进行中、以及全量完成后 10 s 内忽略它。
  - 同一请求里可能同时有 events 和 results。parity bucket 的 Sealed 事件（`parity=true`）一定先于它的 EncodeDone 到达，或者在同一请求里，所以 master 先处理 events 再处理 results。
  - EncodeDone：`parity.members` 只含参与 XOR 的成员；`dropped_slots` 是任务 members 的下标；`meta_off_in_parity`、`parity_offset` 都是 parity bucket 文件内的偏移，`parity_offset` 按 4 KiB 对齐。
  - 新 epoch 的 BucketManager 按 task_id 忽略旧 epoch 的结果。client 只要发现结果没被派任务的那个 BucketManager 收下，就删掉对应的 parity。
  - `delete_bucket` 任务必须在 `members` 里带本 client 的 `client_id`、`bucket_id`、`seal_tag`（重启后 bucket id 会复用），否则 client 回 `INVALID_PARAMS`、不删。
  - 全量里的 parity bucket 以 `parity=true` 的 Sealed 事件出现，它的 header 在后面的页里；master 不把它放进 `pending_`。
  - `deadline_ms` 是相对时长（收到任务起算）。PR 3 里 client 对 rebuild 任务回 `NOT_SUPPORTED`。
  - 第一次全量完成前收到的任务直接丢弃，等 master 超时重派；EC 开着时切主，client 清空 outbox，从头给新 leader 发全量。
  - rescan 开始前，client 最多等 3 s 拿到第一次探测结果，以决定 `NotifyOffloadSuccess` 里是否填位置。
  - 老 master（没有 `EcHeartbeat`）的 ylt 日志里，每个 client 每 60 s 多一条 `not registered` 的 WARN：这是已接受的探测副作用（第 13 节）。

**client 之间的 RPC（real client 的 `--port`，`mooncake::RealClient` 接口，和推送读同一个服务）**

```text
BucketRange  { u64 bucket_id; u32 seal_tag; u64 file_offset; u64 length;
               u64 dest_addr; }                            // 读方 / P 的 TE 注册内存
ReadBucketRangesRequest { vector<BucketRange> ranges; string dest_endpoint /*TE*/;
                          Uuid operation_id; u8 priority /*0 前台解码，2 编码和重建*/; }
batch_read_bucket_ranges(ReadBucketRangesRequest) -> vector<i32 /*ErrorCode，每个 range 一个*/>
```

- owner 用 `SubmitReadBucketRange` 读进自己的 staging，再 RDMA WRITE 到 `dest_addr`；推送截止和 fence 的语义同现有的 `batch_get_into_offload_object_v2`（remote_read.h）：截止时间后不再写，读方用 `fence_remote_restore` 收尾。
- bucket 不存在或 seal_tag 不一致：这个 range 返回 `OBJECT_NOT_FOUND`，不写。

### 15.8 PR 5 的协议补充

PR 5 的 master 侧和 client 侧按本节并行开发。

```text
// master RPC（WrappedMasterService）
ReplaceLocalDiskItem   { string key; u64 size; u64 new_bucket_id; u64 new_offset; }
ReplaceLocalDiskRequest { Uuid client_id /*P*/; string tenant_id; EcStripeId stripe;
                          Uuid from_client_id /*X*/; u64 from_bucket_id; u32 from_seal_tag;
                          vector<ReplaceLocalDiskItem> items; }
ReplaceLocalDisk(ReplaceLocalDiskRequest) -> tl::expected<vector<u8>, ErrorCode>
  // 每个 item 一个结果：1 已替换，2 已在 P 上，3 已不存在（P 删掉本机这个 key）
```

- RebuildTask（`EcTask.type = 2`）：`stripe`、`members`（同 EncodeTask，data 成员在前，最后一个是 parity，parity 的 `bucket_id` 是 parity bucket，`meta_off_in_parity` 指向 X 的 meta 副本）、`slot` = X 在 members 里的下标；`deadline_ms` 为相对时长（B2）。
- P 的执行：读本机 parity 的 X meta 副本和 parity body（`SubmitReadBucketRange`，P2）；读其余 k−1 个 data 成员的整个 body（`batch_read_bucket_ranges`，P2）；XOR 得 X 的 body；按 meta 副本切出每个 value，用 meta 里的 value_crc 校验，不过的丢掉；普通 SubmitPut（P2，key 照原样）得到新位置；分批（≤ 1024 个 key 一次）调用 `ReplaceLocalDisk`；按结果删掉"已不存在"的 key；最后在 `EcHeartbeat` 里回 `EcTaskResult{task_id, OK}`。之后 master 让条带失效、下发 delete_parity（第 7.3 节）。
- 重做：P 重启或任务被重派时，从头再做一遍，local engine 里后写的覆盖先写的，`ReplaceLocalDisk` 幂等。
- `EcHeartbeatResponse.degraded`：master 告诉 P 哪些条带已 degraded，P 淘汰到这些 parity 时先回答保留（R3），master 把它们排进紧急队列。

阶段 5（Client 重建）实现细节，以及据此对 master 侧的要求：
- P 只读到 X 的 body_len 为止（成员读 `min(成员 body_len, X body_len)`），读量比"整个 body"少；master 仍按 `body_len × (k−1)` 扣令牌，略多扣一点，可以接受。
- RebuildTask 校验：data 成员必须和本机 parity header 的成员一致（client_id、bucket_id、seal_tag、body_len），最后一个成员必须是本机该条带的 parity（bucket_id、seal_tag 都对上），否则回 `INVALID_PARAMS`。master 下发的 members 照抄 EncodeDone 或全量里的 header。
- 错误码：读不到 parity 或成员、meta 副本解不开 → `OBJECT_NOT_FOUND`；超过 deadline → `LEASE_EXPIRED`；写盘失败 → 那个写错误；`ReplaceLocalDisk` 失败（重试 3 次后）→ 它的错误。crc 不过的 value 丢掉，任务仍报 OK。同一条带重派时旧任务作废、不回结果。
- 一个任务可能多次调 `ReplaceLocalDisk`（按 tenant 分批，每批 ≤ 1024 个 key），重派时全部重发，master 必须幂等。
- **重建和期间重写的竞态**：P 先 put 再调 `ReplaceLocalDisk`。如果某个 key 在 X 故障期间被删除后又重新写入，而且新副本恰好落在 P 上，P 的 put 会用重建出的旧值覆盖它。master 的处理：
  - 只有 key 仍指向 (X, from_bucket_id) 时才回 1（已替换）或 2（已在 P 上）；否则一律回 3，P 删掉本机这个 key。
  - 回 3 时，如果这个 key 在 P 上还登记着别的 LOCAL_DISK 副本（就是被覆盖的那份新副本），master 一起删掉它的登记：P 本机已经没有新值了。结果最多是一次未命中，不会长期返回旧值。
  - 从 put 到 `ReplaceLocalDisk` 返回之间（一个 RPC 的时间），按 key 读 P 会读到重建的旧值。mooncake 在 sglang 下的 key 是内容哈希，同一个 key 的值相同，所以实际无害；记录在案。
- `EcHeartbeatResponse.degraded` 每次回包都带完整集合，只放重建队列里的条带（其余 degraded 条带不值得保留，第 7.4 节截止线）。
- `EcStripeIdle` 收到 degraded 条带时，master 把它排进紧急队列（R3）。条带已失效（-1）时 P 照常淘汰 parity，优先于 degraded 判断。

阶段 5（Master 重建）实现细节：
- 进入 degraded：X 是任一 encoding / adopting / live 条带的 data 成员，且 local disk 还登记着。只当 P 的 client 不进 degraded，照旧离开，它的条带按 `parity_gone` 结束。
- 重建队列按 P 分：每个 P 一个 urgent、一个 normal 的有序集合（解码读次数降序、seal_time 降序），插删 O(log n)；解码读计数在查询路径上是 O(1) 原子加，每个 tick 重排一次。派发时从空闲 P 的队首里取最优，urgent 优先。
- 截止线：每个 client 取最近 32 个 data bucket Gone 的年龄中位数，再对各 client 取中位数作为保留时间，cutoff = now − 0.8 × 保留时间；没有样本时不设截止线。截止线外、没被读过的条带留在队列里，被读到才派发。
- 令牌桶容量为 1 秒的预算（存活故障域数 × flag），允许欠账，单个大任务也能派出。失败或超时后，退避再重新入队：等 30 s × 2^(n−1)，最长 5 min；最多 8 次（约 20 min），之后放弃（条带仍可解码，只是不再重建和保留）。【2026-11-27 改】原来是立即重新入队、最多 3 次：集成第二轮里成员主机停顿 15 s，涉及它的重建就连续失败 49 次，13 个条带放弃重建。
  - 退避期间条带仍算在重建队列里：R3 继续保留它的成员，P 的 degraded 列表里继续带着它；期间被标为 urgent 的，到期后进紧急队列。指标 `master_ec_rebuild_queue{queue="backoff"}`。
- `ReplaceLocalDisk` 按 X 的、已完成、bucket == from_bucket_id、object_size == item.size 匹配（请求里没有旧 offset）；匹配不到当前这次重建时回 `INVALID_PARAMS`，绝不回 3（否则 P 会删掉手里的值）。
- R3 的保留不受 `--evict_disk_if_idle` 控制：它是 degraded 条带能否解码的前提，不是热度策略。
- X 以同一 instance 回来时，P 已经取走的重建任务让它跑完，条带以 `rebuilt` 结束，X 上对应的 bucket 下 delete_bucket。新 instance 的判定：另一个 client_id 用相同的 rpc_endpoint 发 `EcHeartbeat`。
- degraded 状态不持久化：`StopSimpleHALeader` 时清空。
- **切主后 X 尚未过期时的读空窗**：X 在切主前已故障时，新 leader 要等 `client_ttl` 才把 X 判为 degraded，在此之前 X 的条带停在 adopting、读不到。改为：退出 resync 时，owner 仍挂载着 local disk 但一直没上报全量的成员，按 parity header 直接信任（条带变 live）。这是安全的：X 的 key 还在 master 里就说明那个 bucket 当时存在；解码时其余成员和 parity 都校验 seal_tag，读到的不会是错数据，最坏只是读失败。
