---
orphan: true
---

# 跨主机双副本：减小 mc-client 故障对缓存命中的影响

2026-11-11，修订 2026-11-19 · 跨主机双副本与对端快速熔断设计

master 为每个单副本 put 在另一台主机上多分配一份内存副本，两份各自落盘；master 按 owner 心跳把失联副本排到后面；client 的 put 只要一份写成功就算成功，读时跳过失联主机上的副本，SSD 读在慢或失败时向另一份副本补发；发往已判定不可达的对端的请求立即失败（熔断）。目标是 mc-client 故障后命中率尽量少受影响。master 侧由 flag `--cross_host_replica_mode` 控制，默认关闭。

## 背景

实测：停掉一个 mc-client 后，引擎命中率从 99.56% 降到 45.61%（故障初期 5 分钟），平均 TTFT 从 8.81 秒升到 52.63 秒。原因：

- 每个对象只有一份副本，内存副本和 SSD 副本在同一台主机上。
- 客户端只读一个副本，读失败不换；put 要求所有副本都写成功。
- master 要等 `client_ttl`（生产为 300 秒）到期才摘除故障 client，在这之前读写会持续失败。

单副本时，`random` 下同一前缀的页分散在所有主机上，几乎每个长前缀都会缺页；`local_first` 下页集中在写入方主机上，故障主机写入的前缀整体丢失。

## 目标与范围

mc-client 故障（一台机器上多个 client 一起故障，或多台机器同时故障）后，L3 命中率尽量少受影响：

- 每个对象尽量在两台不同主机上都有可读副本，退回单副本的对象不超过 1%。
- 故障后，读请求尽快切到存活副本，不必等 TTL 过期。
- 新 client 的写入不会因为故障主机而整体失败。

同时故障的主机数无法预知，双副本只能减少损失。N 台主机中随机 k 台同时故障时，丢失对象比例的期望：

| | 单副本 | 双副本 |
| --- | --- | --- |
| 丢失比例 | k/N | 约 (k/N)·((k−1)/(N−1)) |
| N=6，k=1 | 16.7% | 0 |
| N=6，k=2 | 33.3% | 6.7% |
| N=6，k=3 | 50% | 20% |

这是期望值，不是上界。N 是主机数；只算两台主机上都有可读副本的对象，退回单副本的按单副本计。第二副本按空闲比例加权分配，不是均匀分布，故障的恰好是承担第二副本最多的主机时，损失会高于表中的值。

**图 1** 一台主机故障后的时间线

```mermaid
flowchart LR
    T0["t = 0<br/>主机 B 故障"] --> T1["约 4–5 秒<br/>master：B 的心跳丢失时间超过 3 秒<br/>B 上的副本排到同类型的后面"]
    T1 -.-> C3["读跳过心跳丢失的副本<br/>有另一台主机的副本就读它"]
    T1 --> T2["300 秒<br/>client_ttl 到期<br/>摘除 B 的 segment"]
    T2 --> T3["之后约 2 分钟<br/>sweep 删除 B 上的副本<br/>双副本对象保留"]
    T0 -.-> C1["读写 B 上的内存副本<br/>第一次传输失败后熔断 B<br/>之后发往 B 的传输立即失败，读改选另一台主机的副本"]
    T0 -.-> C2["读 B 上的 SSD 副本<br/>第一段失败或超过 1 秒时补发到另一台主机"]
```

**非目标**：多台同时故障时完全避免损失；`offload_on_evict=true` 模式；DFS / NOF_SSD；故障后自动补齐副本（缓存对象随淘汰自然更替）。

## 现状

| 环节 | 现状 |
| --- | --- |
| 分配 | 只保证副本落在不同 segment，不保证不同主机。`local_first` 是 `RandomAllocationStrategy` 加写入方主机优先的 `preferred_segments`，写满时按 `host_id` 顺序溢出 |
| offload 钉住 | PutEnd 给每个内存副本的 owner 都派 offload，但只钉住第一个源副本；任一 client 回报就删除整条任务。client 过期或 unmount 时不清理，残留任务由 TTL reaper（默认 600 秒）回收 |
| LOCAL_DISK | 每个对象最多一份，其他 owner 的副本一律被替换 |
| 读 | 只选一个副本，读失败不换。master 按存储顺序返回副本，不考虑 owner 心跳 |
| put | 全部副本成功才算成功，否则全部回滚 |
| 读 LOCAL_DISK | 两段式：第一段 RPC 让 owner 把数据从 SSD 读到自己的缓冲区，第二段读方用 RDMA 读进目标 buffer。第一段不写目标 buffer |

## 设计

### 1. 分配

**图 2** 副本分布

```mermaid
flowchart LR
    W["写入方 mc-client"]
    M["master<br/>对象元数据"]
    subgraph HA["主机 A：第一副本"]
        direction TB
        A_MEM["内存副本 1"] -->|"落盘"| A_SSD["LOCAL_DISK 副本 1"]
    end
    subgraph HB["主机 B：第二副本"]
        direction TB
        B_MEM["内存副本 2"] -->|"落盘"| B_SSD["LOCAL_DISK 副本 2"]
    end
    W -->|"PutStart / PutEnd"| M
    W -->|"写副本 1"| A_MEM
    W -->|"跨机 RDMA 写副本 2"| B_MEM
```

**图 3** 写入流程

```mermaid
sequenceDiagram
    autonumber
    participant W as 写入方 client
    participant M as master
    participant A as 主机 A 的 client
    participant B as 主机 B 的 client
    W->>M: PutStart（replica_num 为 1）
    Note over M: 第一副本按分配策略原有的规则选（A）<br/>第二副本在 A 以外的合格主机中按空闲比例加权选 B
    M-->>W: 两个副本描述符
    par 写两份内存
        W->>A: 写副本 1
    and
        W->>B: 写副本 2
    end
    W->>M: PutEnd（成功、失败的副本 ID 集合）
    Note over M: 成功的副本置为 COMPLETE<br/>两个源副本各自钉住，分别派 offload
    A->>M: 落盘后 NotifyOffloadSuccess
    B->>M: 落盘后 NotifyOffloadSuccess
```

**作用范围**：flag 取 `mem2_ssd2` 时，master 为 `replica_num==1` 且只有内存副本的请求额外分配第二副本；显式 `replica_num>1` 保持原语义。`cxl`、未开启 `enable_offload`、开启 `offload_on_evict` 时 flag 不生效，启动时打 WARNING。在 `mem1_ssd2` 下 key 命中 `--skip_offload_key_suffixes` 时不分配第二副本：它永不落盘，第二副本永远不会被 offload 丢弃，要多占一份内存约一个租约时长（删除队列满时留到淘汰），还为它多付一次跨机写（见第 11 节例外表）；`mem2_ssd2` 下仍照常分配，这份副本作为永不 offload 的跨机内存副本保留到淘汰。

**第一副本**：按分配策略原有的规则选，与关闭 flag 时相同：`local_first` 优先写入方主机上的 segment，写满时溢出到其他主机；`random` 在所有主机中随机选；请求显式指定的 segment 仍然优先。

**第二副本**：在第一副本所在主机以外、挂载了 LOCAL_DISK 且 offload 开启的 client 中选：

- 按主机的内存空闲比例（主机上各 segment 的空闲字节之和除以容量之和）加权随机选一台，主机 i 被选中的概率为 f(i)/Σf；主机内再按 segment 的空闲比例加权选 segment。所有主机空闲比例都为 0 时等概率选。空间不足时依次换 segment、换主机，都失败才退回单副本。
- 偏向空闲主机，是因为 `local_first` 下第一副本集中在写入方主机上（PD 分离下的 P 主机），第二副本要把各主机的使用率拉平。
- 主机就是去掉端口的 IP。这要求一台物理机上的所有 mc-client 使用同一个 IP（不同端口），现网满足。

**分配失败**：第二副本分配失败时退回单副本，put 不失败。按原因计入 `master_second_replica_alloc_fail_total`：

| 原因 | 情况 | 处理 |
| --- | --- | --- |
| `no_space` | 有合格主机，但空间都不足 | 触发内存淘汰 |
| `no_eligible_host` | 第一副本所在主机以外，没有挂盘且 offload 开启的 client | 只记指标 |
| `no_quota` | 开启多租户时，租户配额只够一份 | 释放已分配的第二副本，只记指标 |

开启多租户时，第二副本一并预扣配额，分配失败或在 PutEnd 中被释放时退款，最终按实际留下的副本数结算。

### 2. offload 与 LOCAL_DISK

**每个源副本各自钉住**：`OffloadingTask` 改为按 client 记录源副本。每个内存副本由自己的 owner 落盘，在 owner 回报前保持钉住。某个 client 的成功、NACK 或关闭 offload 只释放它自己那份；TTL reaper、BatchEvict、`CancelQueuedOffloadTask` 释放全部。client 过期或 unmount 时，unmount sweep 顺带移除它的条目，否则另一侧落盘后任务仍在，这个 key 的 Upsert 会被拒绝到 TTL reaper 回收为止。

**LOCAL_DISK 每台主机一份**：原规则"每个对象最多一份"会让后登记的副本顶掉先登记的，跨主机的两份 SSD 只剩一份。改为：

| 已有的副本 | 处理 |
| --- | --- |
| 调用方自己的 | 不变（同一个文件登记了两次） |
| 同一台主机、另一个 client_id 的 | 替换（同一个 mc-client 重启后换了 client_id，旧副本就是同一块盘上的同一个文件） |
| 另一台主机的 | 保留 |

任一方取不到主机时按老规则替换。成立的前提是同机多个 client 使用不同的 SSD 目录，而分配规则保证两份副本不会落在同一台主机上。

### 3. 内存淘汰

淘汰逻辑不变：触发条件、候选和顺序都和现在一样，轮到一个对象时删除它全部可淘汰的内存副本。双副本对象落盘后被淘汰，两份内存一起删，只剩两台主机上的两份 SSD，跨主机保护仍在。

没落盘的副本仍被 offload 钉住，不会被删。一份已落盘、另一份还在落盘时，这一轮只删前一份，这个 key 计入 `master_mem_trimmed_keys_total` 和 `master_mem_trimmed_key_idle_seconds`；删掉最后一份内存的 key 仍计入原有的淘汰指标。

### 4. 保护状态

| 状态 | 含义 |
| --- | --- |
| 待建立 | 两台主机上都有可读副本，但至少一台只有内存副本、还没落盘 |
| 已建立 | 两台主机上都有 LOCAL_DISK 副本 |
| 降级 | 只剩一台主机上有可读副本 |

降级的原因：第二副本分配失败或写入失败；offload 失败后内存被淘汰；两台主机各自按水位淘汰 SSD，其中一份先被淘汰；切主时在途的 offload 丢失。eviction 线程按 shard 抽样统计各状态、各年龄段的对象数和字节数（`master_object_protection_objects`、`master_object_protection_bytes`），用来评估实际保护时长。

开启 `--skip_offload_key_suffixes` 后，`mem1_ssd2` 下的 skip key 只有一台主机上的一份内存副本、没有 LOCAL_DISK，按定义计入"降级"。这是设计使然（它不落盘），不是异常；看降级时要按 skip 池的规模扣除，可对照 `master_offload_skipped_keys_total` 的速率估算。

### 5. 副本返回顺序：按心跳丢失时间排序

故障后到 TTL 到期之前，master 仍会返回失联 client 上的副本。master 按 owner 的心跳丢失时间在每种副本类型内部排序，让 client 不改选择逻辑也先选心跳新鲜的副本。只调整顺序，不过滤副本，不改判活和 TTL 清理。

- **心跳丢失时间 L**：监控线程每秒发布一份只读快照，L = now − owner 最近一次 ping。L ≤ 3 秒记为 0（在线），超过 3 秒向下取整到秒，约在故障后 4–5 秒生效。监控线程卡顿或 ping 队列溢出时，所有 L 记为 0。
- **排序方向**按 client 现有的读取逻辑确定：

  | 副本类型 | client 的选择 | master 的排序 | client 选中 |
  | --- | --- | --- | --- |
  | MEMORY、NOF_SSD | 本地优先，否则第一个远端 | L 从小到大 | 心跳最新鲜的远端副本 |
  | LOCAL_DISK | 最后一个 | L 从大到小 | 心跳最新鲜的 LOCAL_DISK |
  | DFS、DISK | — | 不变 | 不变 |

  双副本都在线时 L 都是 0，顺序与现在一致。不同类型之间的位置不变。
- **告知 client**：`GetReplicaListResponse` 末尾用 `struct_pack::compatible` 追加每个副本的 `{L, host_id}`，Backup Read 用它挑选在线、在另一台主机上的备份副本。
- **只在类型内排序的局限**：client 先按类型选副本（本地内存 > 远端内存 > LOCAL_DISK > …），只靠这个顺序时，对象只剩一份内存副本、它的 owner 失联、另一台主机只有 LOCAL_DISK 时，仍会先读这份失联的内存副本。新 client 选副本时还会按 `{L, host_id}` 跳过失联的副本（第 6 节），不受这个限制；老 client 仍受。

### 6. 读：跳过失联的副本

client 每次读仍只选一份副本，读失败后不换副本重读；但选副本时会先跳过"不宜读"的副本（`SelectAvoiding`）：

- **不宜读**：master 返回的心跳丢失时间 L > 0（owner 失联超过 3 秒），或者副本是内存、NoF 副本且它的 segment 已被熔断（第 9 节）。
- **选法**：先按 `SelectBestReplica` 选；选中的副本不宜读时，在其余副本中按同样的优先级重选，可以换成另一台主机上的副本，也可以换类型（例如本地或远端内存都不宜读时，改读另一台主机上的 LOCAL_DISK）。没有可换的副本时保留原来的选择：它已被熔断时请求会立即失败，否则照常读。
- **范围**：覆盖全部 6 条读路径：`get_buffer`、`batch_get_buffer`、按范围读、`batch_get_into`、`batch_get_into_multi_buffers`，以及 batch get session（只在内存副本中选）。
- 读方自己的本地内存副本，在读方自身心跳丢失时也会被跳过。
- LOCAL_DISK 副本只按 L 判断，不看 client 之间 RPC 的熔断表：一台主机的 RPC 已被熔断、心跳仍正常时，它上面的 LOCAL_DISK 仍可能被选中，请求随即失败；`batch_get_into` 会由 Backup Read 补发（第 8 节），其他读接口按 miss 处理。
- 换选计入 `client_replica_breaker_reselected_total`。

老 master 不返回 L，此时只按熔断表跳过。

### 7. put 部分成功

- **只用于 Put**。Upsert 一律全成全败：Case B 原地覆盖，写失败的副本里是新旧混合的数据。
- **开启条件**：分配到的内存副本数大于请求的 `replica_num` 时，client 才按部分成功处理：每份内存副本都照常写，至少一份写成功 put 就成功。老 master 或 flag 关闭时分配数不会超过请求数，这个条件本身就是能力探测，不需要新增协议字段来协商。
- **提交**：PutEnd 用 `struct_pack::compatible` 追加写成功和写失败的副本 ID 集合。master 校验成功集合非空、两集合不相交、合起来等于当前处于写入中的内存副本，否则拒绝。副本 ID 来自进程内的全局计数器，可以识别被新 PutStart 抢占后的过期 PutEnd。成功的副本置为 COMPLETE 并派 offload，失败的副本删除并释放。
- PutStart 和 PutEnd 之间切主时，新 leader 上没有这个对象，PutEnd 返回 `OBJECT_NOT_FOUND`，put 失败，不会发布未写完的副本。

### 8. Backup Read：SSD 读向第二副本补发

LOCAL_DISK 读的第一段超过阈值（默认 1 秒）仍未返回，或者在阈值之前就返回了失败时，向另一台主机上的副本补发，以先读到完整数据的一方为准。主候选失联或卡住时，调用方最多多等一个阈值，不必等 RPC 超时；owner 进程崩溃时也不会直接 miss。这与业界的 hedged request（《The Tail at Scale》、HDFS hedged read、gRPC hedging）是同一类做法。

**适用范围**：只补发第一段，因为第一段不写目标 buffer，输掉的一方只占它自己 owner 的缓冲区。内存副本读和 pipelined 读直接写目标 buffer，补发没有收益，不做；本机主候选也不做。生产开启了本机 pipelined 读，所以 Backup Read 主要作用于远端 SSD 读。目前接入的读接口是 `batch_get_into`（sglang 的主路径）。

**触发**：

| 触发 | 条件 |
| --- | --- |
| 慢 | 第一段超过阈值仍未返回，对所有批次大小用同一个阈值。主机断网、进程卡住时第一段要等 RPC 超时才失败，在这之前按"慢"补发。正常时第一段远低于 1 秒，几乎不触发 |
| 失败 | 第一段在阈值之前就返回失败，立即补发。owner 进程崩溃、主机还在时最常见：已发出的请求和复用旧连接的请求几毫秒内收到连接断开 |

补发对象是每个 key 在另一台主机上、心跳在线的另一份 LOCAL_DISK 副本，按 endpoint 分组发送。补发不设比例和在途数量的上限：读本来就均衡地分布在各主机上，补发只落到另一台主机。

**结算**：

**图 4** Backup Read：主候选失联或变慢，补发一方读到数据

```mermaid
sequenceDiagram
    participant R as 读方 client
    participant A as 主候选的 owner（主机 A）
    participant B as 备份候选的 owner（主机 B）
    R->>A: 第一段 RPC（批次 a）
    Note over R: 超过阈值（默认 1 秒）仍未返回，或已返回失败
    R->>B: 补发第一段 RPC（批次 b）
    B-->>R: 成功，返回缓冲区地址
    R->>B: 第二段 RDMA 读，校验 checksum
    R-)B: 批次 b 的 key 全部结算后，异步 release
    alt 主候选后来返回
        A-->>R: 迟到返回，只释放缓冲区
    else 主候选一直不返回
        Note over A: 批次 a 由 owner 的 GC TTL 回收
    end
```

- 按 key 结算，以读到数据为准：先从第一段先成功返回的一方做第二段 RDMA 并校验 checksum，两步都成功才算读到。读失败时不放弃这个 key，等另一方返回后再从它读；两方都读不出来，这个 key 才失败。
- owner 的缓冲区按批次释放，读方在一批的 key 全部结算后才释放这一批；一直不返回的批由 owner 的 GC TTL 回收。
- 第一段 RPC 和补发后的释放都以协程异步发出，挂起的 RPC 不占线程。回调在 RPC 的 I/O 线程上执行，不能阻塞，也不能发同步 RPC。

指标：按"慢"补发计入 `client_offload_backup_read_on_slow_total`，按"失败"补发计入 `client_offload_backup_read_on_failure_total`。开关和阈值见"配置项"。

### 9. 熔断：发往不可达对端的请求立即失败

master 要等 `client_ttl`（生产 300 秒）到期才摘除失联的 client，在这之前读写仍会发往它。没有熔断时，每个发往它的 TE 传输都要等握手连接超时，而且占着 RDMA posting worker，排在后面、发往其他对端的传输也跟着变慢；每个发往它的 client 之间 RPC（读它的 SSD：`batch_get_offload_object`、推送式读、`fence_remote_restore` 等）都要等连接超时，dev 上最坏约 120 秒（4 次连接各 30 秒）。

client 维护两张表（`PeerHealthTable`），记录已判定不可达的对端。发往表中对端的请求立即失败；请求本身从不探测，由后台线程定期探测，探测通过后从表中移除、恢复放行：

| | 内存 segment（`SegmentHealth`） | client 之间 RPC（`ClientRequester`） |
| --- | --- | --- |
| 粒度 | segment 的 endpoint（`ip:port`），进程内所有 client 共用；只在 P2P 握手模式下启用 | 对端 client 的 RPC 地址（`ip:port`），每个 `ClientRequester` 一张 |
| 判定不可达 | TE 传输返回 `TRANSFER_FAIL`（批次只涉及这一个远端 segment 时），或 segment 打不开 | 连接失败（重试用完），或请求超时 |
| 被拒的请求 | `TransferSubmitter` 不把传输交给 TE，提交直接失败 | RPC 立即返回 `RPC_FAIL`，同步、异步调用相同 |
| 探测 | 1 秒 TCP 连接 segment 的 endpoint（P2P 模式下就是 owner 的握手地址） | 在单独的连接上发一次空调用 `get_offload_capabilities`，连接和调用各 1 秒 |
| 指标 | `client_segment_breaker_{opened,refused,recovered}_total` | 无指标，只打日志 |

- **探测周期**：每个不可达的对端每 3 秒探测一次，多个对端并发探测。探测失败继续保持不可达；成功则移除。
- **遗忘**：60 秒内没有任何请求发往它（包括选副本时的判断）的对端，从表中移除、不再探测；之后的第一个请求照常发出。
- **单机多 client**：按 `ip:port` 记录，一个 client 失联不影响同机的其他 client。
- **和其他机制的配合**：
  - put 部分成功（第 7 节）：分到被熔断主机的那份副本提交时立即失败，记入失败的副本 ID，另一份写成功 put 就成功，不必等写超时。
  - 读（第 6 节）：被熔断 segment 上的内存副本会被跳过。
  - Backup Read（第 8 节）：主候选的 RPC 被熔断时第一段立即失败，随即按"失败"补发。

**连接超时**：client 之间 RPC 的连接超时设为 3 秒，`mooncake_client` 进程里 TE 的握手连接超时也设为 3 秒（TE 默认 5 秒）。3 秒能扛过一次 SYN 丢包（Linux 在第 1 秒重传），不会因为偶发丢包把健康的对端判为不可达。client 之间 RPC 的连接池保持 3 次重试：对端断电、断网（SYN 无回应）时，第一次请求约 12 秒（4 次连接各 3 秒）判为不可达；对端进程崩溃（连接被拒）时约 4 秒。

**TE 的连接暂停**：`mooncake_client` 把 TE 的 `conn_pause_ttl_ms` 设为 3000：TE 拆掉到某个对端的连接后，3 秒内再连这个对端直接失败。3 秒不超过探测周期，熔断恢复时 TE 的暂停已经结束，恢复的对端不会被 TE 拒掉。以后改探测周期时要同时检查这一项。

**已知限制**：

- 已建立的连接上发生故障（断电、断网时最常见）收不到 RST：client 之间 RPC 要等请求超时（默认 30 秒）才熔断，RDMA 要等 TE 报错（store 层最多等 60 秒）。在这之前跳过失联副本只靠心跳（约 4–5 秒生效），只对还有其他副本的对象有效。
- 一次 `TRANSFER_FAIL` 就熔断整个 segment，瞬时故障也会让一个健康的对端被拒约 3 秒；这期间单副本的读写落到它上面会失败。
- segment 探测只确认握手端口能连上，确认不了 RDMA 数据面；没有半开状态，数据面故障、管理网正常时会反复熔断、恢复。
- 熔断打开之前已发出的请求，可能在探测恢复之后才超时，把已恢复的对端再次熔断。
- `MC_STORE_PEER_BREAKER=0` 只关闭两张表，不关闭按心跳跳过副本，也不恢复上面的超时和 TE 参数。
- 推送式远端读的 fence 循环在对端不回时会一直重试（生产未开启推送式读）。

### 10. 失败延迟

store 层不能提前放弃仍在进行中的传输：`batch_get_into` 直接写 sglang 的 host 内存池，提前返回后迟到的 RDMA 完成会写坏已被复用的 buffer。读写碰到故障主机时，要等底层传输自己报错，失败延迟由超时和重试参数决定。

默认配置下第一次访问失联主机的估算（未实测，括号内为 dev 的值）：

| 读的副本 | 进程崩溃、主机还在 | 拔网卡、断电 |
| --- | --- | --- |
| 内存副本（RDMA） | 约 1 秒到几秒 | 新建连接约 3 秒（TE 握手，dev 5 秒）；已有连接十几秒到 60 秒（store 层最多等 60 秒） |
| SSD 副本，第一段 RPC | 复用旧连接时几毫秒；新建连接约 4 秒（连接被拒，重试 3 次） | 已有连接约 30 秒（请求超时）；新建连接约 12 秒（4 次连接各 3 秒，dev 约 120 秒） |
| SSD 副本，有 Backup Read | 失败即补发：几毫秒加一次正常读 | 约 1 秒（阈值）加一次正常读 |

第一次失败之后，熔断打开（第 9 节），之后发往这台主机的请求立即失败，读会改选另一台主机上的副本；心跳排序约 4–5 秒生效后，读也会跳过它（第 6 节）。内存读没有补发。上线前按 kill -9、拔网卡、断电三种情况实测，再用"配置项"中的超时和重试参数把首次失败延迟压到 Router 门控的 10 秒以内。`MC_RETRY_CNT` 不能过低：prod 的 100.60 网卡有丢包，也没开 PFC，重试太少会把瞬时丢包当成故障。

### 11. `mem1_ssd2`：内存只留第一副本

2026-11-20 新增，并成为默认值。`mem2_ssd2` 下新写入的对象在两台主机上各占一份内存，能放下的不同对象数约为基线的一半（见"代价"）。自测环境实测（2 台主机）：写完同一批数据后内存占用从 89 GB 升到 157 GB，到了淘汰水位，内存读那一轮约 1600 次退回 SSD 读。

`mem1_ssd2` 两台主机上仍各有一份 SSD，但内存只留第一副本。第二副本照常分配、写入、落盘，落盘后 master 删掉它的内存副本。只改 master，client 和协议都不变。

**流程**（和 `mem2_ssd2` 相比）：

| 步骤 | 做法 |
| --- | --- |
| PutStart | 相同：按第 1 节分配第二副本。另外在对象上记一位，表示这次写入带第二副本。key 命中 `--skip_offload_key_suffixes` 时不分配，只返回第一副本（见例外表） |
| 写入、PutEnd | 相同：两份都写，部分成功按第 7 节处理 |
| 派 offload | 两份都写成功时，给第二副本的 offload 来源标上"落盘后删内存"。只有一份写成功时不标，那份照常保留 |
| 第二副本的 owner 回报 | 不论落盘成功、失败（NACK），还是关闭了 offload，master 都把这份内存副本放进延后删除队列 |
| 删除 | eviction 线程删除到期的条目（见下） |

**稳态**：第一副本所在的主机有一份内存，两台主机各有一份 LOCAL_DISK。
- 内存占用和 `off` 相同，SSD 占用和 `mem2_ssd2` 相同。
- put 返回时两台主机上都有数据，没有只有一份的窗口。

**哪份是第二副本**：
- PutStart 先分配第一副本，再分配第二副本。副本 ID 来自递增的全局计数器，所以第二副本的 ID 较大。PutEnd 时，如果对象带着这一位、又有两份写成功的内存副本，就给 ID 较大的那份标记。
- 这一位放在 `ObjectMetadata` 已有的对齐空隙里，不增加每个对象的内存。它不进 snapshot，也不随 Simple HA 同步：PutStart 和 PutEnd 之间切主时，put 本来就会失败（第 7 节）。
- 显式 `replica_num>1` 的 put 不带这一位，不受影响。

**延后删除**：对象的读租约（`default_kv_lease_ttl`，默认 10 秒）过期之前，可能有 client 正在读这份内存副本，所以要等租约过期才能删。owner 落盘前会查一次副本列表，这次查询本身就续了租约，因此每次都要等。做法如下：

- owner 回报时，把这份副本放进一个先进先出的队列，到期时间是"进队列的时间 + 一个租约时长"。
  - 所有租约的时长都是 `default_kv_lease_ttl`，所以到期时，进队列那一刻的租约一定已经过期。
  - 先进队列的先到期，eviction 线程每次周期检查（10 毫秒）只看队头：队头没到期，这一轮结束。
- 队头到期后取出，在 shard 锁里核对：

  | 情况 | 处理 |
  | --- | --- |
  | 副本已经不在（被淘汰、对象被删，或者已是新的一次写入） | 丢掉这一条 |
  | 进队列之后又被读过，租约还没过期 | 放回队尾，再等一个租约时长，计入 requeued |
  | 副本被钉住（refcnt > 0，例如另一个任务正在读它） | 同上 |
  | 除了这份内存，对象没有别的可读副本 | 保留，计入 kept |
  | 其余 | 删除这份内存副本，计入 dropped |

- 到期但不能删的条目放回队尾，不留在队头，所以一直被读的 key 不会挡住它后面的 key。它每个租约时长被核对一次，直到不再被读，或者它的内存副本被正常淘汰。
- 第一副本的 owner 落盘前也要查一次副本列表。这次查询如果发生在第二副本的 owner 回报之后，第一轮到期时租约还没过期，这个 key 要多等一轮。两个 owner 各按自己的心跳取任务，估计接近一半的 key 属于这种情况，实际比例看 `requeued` 和 `dropped` 的比值。
- 每轮最多处理 4096 条。

**队列上限**：`--mem1_ssd2_drop_queue_limit`，默认 100 万条。

- 队列满时，新来的第二副本不进队列，留在内存里，计入 skipped。这个对象保持两份内存，等正常淘汰时一起删，相当于退回 `mem2_ssd2`。
- 放回队尾的条目不受上限限制。
- 估算：队列长度约为"每秒 put 的 key 数 × 租约时长"，全部多等一轮时翻倍。上限应是它的几倍。
  - 线上典型集群（2026-11-20）：平均约 5,300 key/s，一分钟峰值约 25,000 key/s。
  - 租约 10 秒时，队列平时约 5 万条，峰值约 25 万条，全部多等一轮时约 50 万条。
- 每条约 200 字节，100 万条约 200 MB。队列占的内存取决于实际长度，不取决于上限。
- 修改 `default_kv_lease_ttl` 时要同步检查这个上限。

- 删除时用和内存淘汰相同的函数处理 cache 统计、租户配额退款、动态副本记录和 Simple HA post-image。buffer 在 shard 锁外释放。对象删除后仍然有效，所以不发 KV 删除事件。
- 队列只在内存里，不随 Simple HA 同步。leader 暂时停止服务时保留队列，恢复服务后继续；卸任时清空。新 leader 上来不及删的对象退回 `mem2_ssd2` 的状态，按正常淘汰处理。

**代价**：第二副本的内存要多留一个 offload 心跳加一到两个租约，约 12–22 秒。按每个 client 单份写入 100–130 MiB/s、一半的 key 多等一轮估算，每台主机约 2.3 GiB，占 384 GiB 的 0.6%。一直有人读的 key 会一直留着，直到不再被读，这和淘汰要等租约是同一条规则。

**例外**：

| 情况 | 处理 |
| --- | --- |
| 第二副本写失败 | 只剩第一副本，同单副本 |
| 第一副本写失败，第二副本写成功 | 第二副本是唯一的内存副本，不标记，保留 |
| 第二副本落盘失败 | 照样删内存（第一副本还在），这个对象降级为只在一台主机上 |
| PutEnd 时第二副本的 offload 没派上（例如 offload 队列满） | 当场放进删除队列，同样等一个租约时长 |
| 删除队列满 | 不进队列，留在内存里，这个对象按 `mem2_ssd2` 处理到淘汰 |
| 第二副本落盘前，第一副本的内存已被淘汰 | 对象还有别的可读副本（任一台主机上的 LOCAL_DISK）时照样删；两份都没落盘成功时，这份是唯一的可读副本，保留 |
| offload 任务被 TTL reaper、BatchEvict 回收 | 不删，这个对象按 `mem2_ssd2` 处理到淘汰 |
| key 命中 `--skip_offload_key_suffixes` | 不分配第二副本，只写第一副本；不派 eager offload，随最后一个内存副本淘汰消失（跳过次数见 `master_offload_skipped_keys_total`） |

**生效条件**：同 `mem2_ssd2`（第 1 节）。开启 `enable_oplog` 时按 `mem2_ssd2` 运行并打 WARNING，因为 oplog 下删除副本要先持久化，而延后删除没有接入这条路径。现网 deploy 都没有开 oplog。

**指标**：

| 指标 | 含义 |
| --- | --- |
| `master_mem1_ssd2_dropped_replicas_total` | 删掉的第二副本内存数 |
| `master_mem1_ssd2_kept_replicas_total` | 因为没有别的可读副本而保留的第二副本内存数 |
| `master_mem1_ssd2_requeued_total` | 到期时不能删（又被读过，或被钉住）、放回队尾的次数 |
| `master_mem1_ssd2_skipped_replicas_total` | 因为队列满而没有进队列的第二副本数。不为 0 说明删除跟不上，或上限太小 |
| `master_mem1_ssd2_drop_pending_replicas` | 队列中等待删除的条数 |
| `master_mem1_ssd2_drop_pending_bytes` | 队列中等待删除的字节数 |

这些指标从 master 启动起就导出，初始为 0。

**兼容**：
- wire 不变。能跑 `mem2_ssd2` 的 client 都能跑 `mem1_ssd2`，包括带 put 部分成功的 1.x client 和 2.0 real client，升级顺序同"兼容、升级与回滚"。
- 在 `mem2_ssd2` 和 `mem1_ssd2` 之间切换只需重启 master，已有的对象保持原状。
- 不认识 `mem1_ssd2` 的老 master 会按 `off` 运行并打 WARNING。所以要先升级 master，再改配置。

**以后可选的一步**：put 只写第一副本，PutEnd 时让第二副本所在的主机从第一副本所在主机的内存读过来再落盘。这样 put 延迟和写入方的出口流量都会回到单副本的水平，代价有三：
- PutEnd 到落盘之间约 1–3 秒只有一份；
- 要改 client 的 offload；
- 要走 RDMA READ。

等 put 延迟成为问题时再考虑。

## 代价

按 11-11 SSD 盘点时的白天写入速率估算：

- **SSD**：写入和磨损翻倍，每个 client 约 200–260 MiB/s；保留时长从约 9 小时降到约 4.5 小时。每块盘的 key 数翻倍，没有开启 bucket 淘汰时，可能更早达到 `total_keys_limit` 而停止 offload。
- **内存**：新写入的对象占 2 倍内存，淘汰时两份一起删，能放下的不同对象数约为基线的一半。`mem1_ssd2`（第 11 节）第二副本落盘后删内存，除了等待删除的约 12 秒，内存与基线相同。
- **写入方网卡**：第二副本使出口增加约 1 倍写入量：`local_first` 从约 0 涨到约 1 倍；`random` 的第一副本本来大多跨机，从约 1 倍涨到约 2 倍。put 尾延迟由跨机的副本决定。
- **master**：每次 put 多一次 `NotifyOffloadSuccess`，WAL 条数从约 2 条增加到约 3 条，post-image 也变大，standby 回放 WAL 的速率（Simple HA 容量估算 的主要风险）会进一步承压；元数据、checkpoint、sweep 和磁盘淘汰请求的量都增加。

SSD 容量减半是永久代价，故障是偶发事件。值不值得做，取决于命中率对容量的敏感程度，先用容量敏感性测试评估。

## 配置项

| 配置 | 组件 | 默认值 | 说明 |
| --- | --- | --- | --- |
| `--cross_host_replica_mode` | master | `mem1_ssd2` | `off`、`mem2_ssd2`、`mem1_ssd2`（第 11 节）；cxl、未开 `enable_offload` 或开了 `offload_on_evict` 时不生效；`mem1_ssd2` 开了 `enable_oplog` 时按 `mem2_ssd2` 运行 |
| `--mem1_ssd2_drop_queue_limit` | master | 1000000 | `mem1_ssd2` 下等待删除的第二副本内存的最大条数（第 11 节） |
| `MOONCAKE_OFFLOAD_BACKUP_READ` | client（新增） | 开启 | Backup Read 开关 |
| `MOONCAKE_OFFLOAD_BACKUP_READ_THRESHOLD_MS` | client（新增） | 1000 | 第一段超过这个时长仍未返回时按"慢"补发 |
| `MC_STORE_PEER_BREAKER` | client（新增） | 开启 | 熔断开关，`0`、`false`、`no`、`off` 关闭两张表（第 9 节） |
| `MC_RPC_CONNECT_TIMEOUT_MS`、`MC_RPC_TIMEOUT_MS` | client（已有） | 3 秒、30 秒 | client 之间 RPC 的连接超时（未设置时改为 3 秒，dev 为 30 秒）和请求超时 |
| `MC_HANDSHAKE_CONNECT_TIMEOUT`、`MC_CONN_PAUSE_TTL_MS` | client（已有） | 3 秒、3000 | TE 握手超时和连接暂停时长；未设置时 `mooncake_client` 改为这两个值（TE 默认 5 秒、0） |
| `MC_RETRY_CNT` | client（已有） | 9 | TE 重试次数，按实测设置 |

client 侧的改动（put 部分成功、读时跳过失联副本、Backup Read、熔断）不受 master flag 控制，单副本时行为与现在一致。

## 兼容、升级与回滚

- 先升级 master（flag 关闭），再升级全部 client，最后打开 flag。新老 client 混跑期间不打开 flag。master 默认开启，所以升级期间要显式写 `--cross_host_replica_mode=off`。
- 新增字段都用 `struct_pack::compatible` 追加，新老双向都能解析：老 client 忽略心跳字段；老 master 不返回这个字段，新 client 把 L 按 0 处理；老 master 忽略 PutEnd 追加的副本 ID 集合。client 之间的 offload 读 RPC 没有改动。
- **老 master + 新 client**：老 master 不多分配副本、每个对象最多一份 LOCAL_DISK，新 client 的 put 部分成功和 Backup Read 都不触发；老 master 不返回 L，读只按熔断表跳过副本。熔断只在 client 侧，和 master 版本无关。
- **新 master（flag 关闭）+ 老 client**：分配与现在一致；副本排序与 flag 无关，单副本时不起作用。LOCAL_DISK 每台主机一份的规则也与 flag 无关：显式 `replica_num ≥ 2` 的对象，两台主机上的 LOCAL_DISK 都会保留，不再互相替换。
- **新 master（flag 打开）+ 老 client**，已知限制：
  - put 写全部副本、全成全败，没有部分成功：任一副本落在故障主机上，这个 put 就失败。
  - 显式 `prefer_alloc_in_same_node` 的批量写只写第一份副本，按副本数校验不过，全部失败。
  - 老 client 的 `batch_get_into` 读 LOCAL_DISK 时取列表中的第一份，而 master 把失联的 LOCAL_DISK 排在前面（按 `SelectBestReplica` 取最后一份的规则），故障后会先读到失联的副本。其他读接口按 `SelectBestReplica` 选副本，不受影响。
  - 没有 Backup Read。
- Simple HA 新老混跑：老 standby 原样保存两份 LOCAL_DISK 的 post-image；切到老 master 后，LOCAL_DISK 按老规则互相替换，退化为单份 SSD，不影响正确性。
- 回滚时关闭 flag，已有的两份副本对象保留到自然淘汰。

## 测试与验收

### 测试

单测覆盖以下几类，`local_first` 和 `random` 都测：

- **分配**：第二副本不与第一副本同主机（包括同机两个 client、第一副本溢出到其他主机）；第一副本与关闭 flag 时的规则相同（`local_first` 落在写入方主机，`random` 分散到所有主机）；第二副本按主机、segment 的空闲比例加权分布，空闲比例相同时均匀、不偏向固定邻居；不合格的 client 不被选中；flag 关闭时落点与改动前一致。
- **offload 与 LOCAL_DISK**：各释放路径只释放应释放的源副本；client 离开后任务被清理；两台主机各保留一份 LOCAL_DISK，同机换 client_id 时替换。
- **PutEnd**：ID 集合的各种非法组合被拒绝；重复提交的处理；Upsert 始终全成全败。
- **淘汰**：已建立对象两份内存一起删；一份被 offload 钉住时只删另一份；保留一份和删掉最后一份分开计数。
- **副本顺序**：L 的量化和类型内排序；用 `SelectBestReplica` 验证选中心跳最新鲜的副本；字段新老互通。
- **Backup Read**：备份副本的挑选（另一台主机、心跳在线）；阈值前成功不补发、超过阈值补发，阈值可配置；失败立即补发；补发方先读到数据；先读的一方读失败时改从另一方读。
- **读时跳过副本**：选中的副本正常时不换；换到另一台主机的内存副本；换成别处的 LOCAL_DISK；没有可换的副本时保留原选择；本地副本不因远端副本不宜读而被换掉。
- **熔断**：表的行为用假时钟测（请求不探测、探测周期、并发探测、恢复、遗忘、关闭开关）；client 之间 RPC 用真实 socket 测（对端拒绝连接、连上不回、恢复、异步调用，以及第一次调用的耗时）；被熔断的 segment 的传输不交给 TE。

进程级 e2e（一个 master 加四个 RealClient 进程，`tests/e2e/cross_host_replica_e2e.py`）：

| 场景 | 覆盖 |
| --- | --- |
| 默认（`all`） | 跨主机分布、kill 后心跳排序生效再读、put 部分成功、TTL sweep、offload 任务清理 |
| `eviction` | 真实高水位淘汰：已建立的对象两份内存一起删，之后从两份 SSD 读 |
| `backup_on_failure` | SSD 读的主候选 owner 进程被 kill，第一段失败后立即补发 |
| `backup_on_slow` | SSD 读的主候选 owner 进程被 SIGSTOP 冻结，第一段不返回，到 1 秒阈值时按"慢"补发 |

默认场景中 kill 写入方后，第一次传输失败即熔断这个 segment，之后分到它的副本提交时立即失败，部分成功的 put 约 0.25 ms 返回。

### 故障复验

在测试集群上用上述故障场景的数据和压力跑以下几组：

| 组 | master | client | flag | 分配策略 |
| --- | --- | --- | --- | --- |
| 基线 | 新 | 新 | `off` | `local_first`、`random` |
| A | 新 | 新 | `mem2_ssd2` | `local_first` |
| 兼容 | 新 | 老 | `off` | `local_first` |
| 滚动升级 | 新 | 一半新、一半老 | `off` | `local_first` |
| 老 master | 老 | 新 | — | `local_first` |

每组做 kill -9 一个 mc-client 和拔掉一台主机的网卡两类故障，各持续 15 分钟、期间阻止重建；A 组另做一次两台主机同时拔网卡，其中一台选承担第二副本最多的主机，核对损失估算表。另做一次不阻止重建的 kill -9。兼容、滚动升级和老 master 三组 flag 关闭或不支持，只验证新老混跑时没有回归，指标与基线组持平。Simple HA 新老混跑的两个方向各在 flag 打开时切主一次。同时实测三种故障下的失败延迟，确定超时参数。

### 验收标准

故障窗口内（A 组）：

| 项 | 标准 |
| --- | --- |
| 命中 | P0/P1 故障初期 5 分钟和完整窗口内的存储命中占比不低于故障前的 90% |
| 延迟 | 故障初期 5 分钟的平均 TTFT 不高于故障前的 1.2 倍 |
| 读写 | 故障 5 秒后（心跳排序生效后），存活 client 不经查询缓存的读失败为 0；put 失败只出现在退回单副本、且副本在故障主机上的 put |
| 首次失败延迟 | 第一次访问失联主机的读写失败延迟不超过 10 秒 |
| 清理 | sweep 删除的对象数不超过当时的单副本对象数；失联 client 的 offload 任务在 sweep 后清空 |

正常运行时（与基线组对比）：

| 项 | 标准 |
| --- | --- |
| 回归 | flag 关闭时命中率、TTFT、put 延迟 P99 与升级前持平；无故障时 `master_heartbeat_lost_clients` 始终为 0 |
| 写入 | flag 打开时 put 延迟 P99 不高于基线的 1.5 倍；退回单副本的 put 合计不超过 1% |
| 保护 | 写入 1 分钟后仍"待建立"的对象不超过 1% |
| 容量与流量 | 各主机内存使用率极差不超过 15 个百分点；写入方跨机出口比基线增加约 1 倍写入量；SSD 写带宽约为基线 2 倍且不积压 |
| Backup Read | 无故障时按"慢"补发不超过第一段 RPC 的 0.1%；单盘注入 3 秒读延迟时，这块盘上的 LOCAL_DISK 读 P99 不超过约 1 秒加一次正常读的耗时 |
| 内存命中 | 用客户端实际读成功的层级和字节数统计（master 的 `mem_cache_hit_bytes_total` 在传输前计数，不能用），与基线对比 |
| 正确性 | SSD checksum 失败为 0；没有 refcnt 残留的副本 |

## 实施与上线

| PR | 组件 | 内容 | 依赖 |
| --- | --- | --- | --- |
| M1 | master | 按 client 钉住源副本、client 离开时清理任务、LOCAL_DISK 每台主机一份 | — |
| M2 | master | 心跳快照与副本排序、响应追加 `{L, host_id}`、PutEnd 按副本 ID 提交 | — |
| M3 | master | 第二副本分配、flag、保护状态统计 | M1 |
| C1 | client | 查询结果透传 `{L, host_id}` | M2 |
| C2 | client | put 部分成功 | M2、C1 |
| C3 | client | Backup Read（慢补发、失败即补发） | C1 |
| C4 | client | 熔断、读时跳过失联副本、连接超时 3 秒 | C1 |

每个 PR 合入后，flag 关闭时行为与合入前一致（M2 的副本排序除外）。

| 阶段 | 内容 | 进入下一阶段的条件 |
| --- | --- | --- |
| 1. 升级 master | 含 M1–M3，flag 保持 `off`，先升 standby 再升 leader | 指标与升级前持平；切主一次后服务正常 |
| 2. 滚动升级 client | 含 C1–C4，超时参数按实测写入部署配置 | 滚动升级组验收通过；无 RPC 反序列化错误 |
| 3. 测试集群开启 flag | 跑完整故障复验和容量敏感性测试 | 验收标准全部通过；容量代价可以接受 |
| 4. 首个集群灰度 | 观察至少 7 天，覆盖昼夜流量和一次 SSD 水位淘汰 | 指标在"代价"估算范围内；退回单副本不超过 1% |
| 5. 推广 | 依次推广至其余生产集群，各观察 3 天 | — |

阶段 3 之后出现 checksum 失败、put 延迟 P99 超过基线 1.5 倍、offload 持续积压或 refcnt 残留时，关闭 flag 并重启 master。client 侧问题先用 `MOONCAKE_OFFLOAD_BACKUP_READ=0` 关闭 Backup Read、`MC_STORE_PEER_BREAKER=0` 关闭熔断，其余随版本逐台回退。

**实现状态**：M1–M3、C1–C4 均已实现并合入主干。相关单测、完整 ctest 和上述四个 e2e 场景在测试机上通过（失败即补发从 kill 到读成功约 1.5 ms，按"慢"补发约 1.0 秒）。
