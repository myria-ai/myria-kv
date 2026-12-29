---
orphan: true
---

# Mooncake 2.0 master 的 client 状态管理

2026-11-27 · 第 1 版 · 客户端四态生命周期设计（与 [erasure-coding.md](erasure-coding.md) 协同交付）

## 1 背景

master 现在对 client 只有一个 TTL：TTL 以内算活着，TTL 一到，内存和盘的登记一起删掉。这带来三个问题：

| 问题 | 现象 | 来源 |
| --- | --- | --- |
| 死节点吸走写入 | 分配不看心跳。random 策略下约 1/N 的写入落到死节点，client 侧熔断让它们快速失败、put 撤销，一直持续到 TTL（prod 300 s）。活着的 segment 都满时接近 100%：死节点的空闲算在全局容量里，淘汰不触发 | EC 集成第一轮发现，2.0 基线 dc43f64e 同样复现 |
| TTL 后回来要全量 rescan | 盘的登记已删，回来时逐个 key 重新登记：没登记到的 key 都未命中，master 逐 key 写 WAL | 所有模式 |
| EC 单独有一套 degraded | 只有 EC 的条带成员在 TTL 后保留盘，其他模式没有 | EC 设计第 7.1 节 |

目标：一套所有模式共用的 client 生命周期。EC 的 degraded 变成其中"TTL 过期"状态的特例。

## 2 状态

```mermaid
stateDiagram-v2
    [*] --> 健康
    健康 --> 亚健康: 心跳丢失超过 client_heartbeat_lost_ms（默认 3 s）
    亚健康 --> 健康: 心跳恢复
    亚健康 --> TTL过期: 心跳丢失 ≥ client_ttl（prod 300 s）
    TTL过期 --> 健康: 同一 instance 回来（不 rescan）
    TTL过期 --> 除名: TTL 后再过 24 h，或同一盘地址来了新 instance
    除名 --> [*]
```

| 状态 | 新分配 | 读 | 内存 segment | 盘的登记 |
| --- | --- | --- | --- | --- |
| 健康 | 正常 | 正常 | 正常 | 正常 |
| 亚健康 | **不分配**给它（群体事件除外） | 不变 | 保留 | 保留 |
| TTL 过期 | 不分配 | 盘副本不可读；EC 下在有效条带里的照样解码 | 卸载，副本删除 | **保留**，不可读，对 put 算 stale |
| 除名 | — | — | — | 全部删除，之后回来走 rescan |

## 3 规则

### 3.1 亚健康

- 判定：沿用 master 现有的心跳快照。`ClientMonitorFunc` 每 1 s 发布一次，心跳丢失超过 `--client_heartbeat_lost_ms`（默认 3000 ms）即为亚健康。
- 阈值可调（2026-11-30）：网络抖动时心跳可能短暂延迟，阈值太小时会误判、误伤分配；调大可以容忍更长的抖动。判定粒度是 1 s 一轮，调到 1000 ms 以下没有意义。
- 阈值达到或超过 `client_ttl` 时，client 会先进入 TTL 过期，亚健康档不会被进入，等于关闭 fencing（master 启动时打 WARNING）；`0` 是非法配置，启动失败。
- 群体事件：同时亚健康的**主机**（一台主机上的多个 client 算一台）≥ 3 台时，这一轮不阻断，打 WARNING、计指标。master 自己卡住时所有 client 会一起超时，真实故障通常只有一两台。群体事件只影响这一档，TTL 照常。
- 切主后心跳快照还不可信（`trusted=false`）时也不阻断。
- 阻断的分配：
  - put 的内存分配：PutStart 把亚健康 client 的 segment 作为 `excluded_segments` 传给分配器。接口现成，现在传的是空集合。
  - `mem1_ssd2` 的第二副本（`AllocateCrossHostReplica`）。
  - promotion（`PromotionAllocStart`）。
  - EC 选 P（`ChooseParity`）。
- 淘汰水位：亚健康 client 的 segment 不计入 `memory_ratio` 的容量和用量。否则活着的 segment 都满了，全局比例仍低于高水位、不触发淘汰，阻断分配之后写入照样失败（只是错误码从 `TRANSFER_FAIL` 变成 `NO_AVAILABLE_HANDLE`）。
- 读：不变。读路径已经按心跳丢失给副本排序，client 侧熔断负责 master 还没发现的头 `client_heartbeat_lost_ms`（默认 3 s）。

### 3.2 TTL 过期

- 内存 segment 照常卸载，副本删除（现有逻辑）。
- local disk segment **不卸载**，client 记入过期表，也就是现在 EC 的 degraded 表，推广到所有有盘的 client：
  - 盘副本不可读：`ExistKey`、BGRL、`BatchGetReplicaListEc` 都不返回，sglang 按未命中处理。EC 模式下，所在 bucket 在有效条带里的照样解码读、照样重建（EC 设计第 7 节）。
  - 对 put 算 stale：重新写入时替换掉，不会挡住写入。这是必须严格成立的不变量：否则这些 key 会卡住 24 h，既读不到也写不进。
  - 后台清理不删它们：`ClearExpiredClientHandles` 只删 local disk 已卸载的 owner 的副本。
  - 不计入 SSD 容量指标，promotion 跳过，和现在的 EC degraded 一样。
- 同一 instance 回来：ping 恢复后离开过期表，盘副本恢复可读。DiskTier 看到 master 还保留着登记，不 rescan（现有逻辑）。
- 进入时不删任何副本（EC 集成第二轮的修复，EC 设计第 7.1 节）。

### 3.3 除名

- 时机，二者取先到的：
  - TTL 过期后再过 `--client_delist_s`（默认 86400）。这个 flag 取代 EC 的 `--ec_degraded_ttl_s`，测试里可以调短。
  - 同一盘地址上来了新的 client_id，说明盘被清空或换了盘。盘地址取 LOCAL_DISK 副本的 `transport_endpoint`（ip:port），和 EC 判定新 instance 的规则一致。用 ip:port 而不用主机：一台主机跑多个 client 时，不会误伤同主机的其他 client。
- 动作：走现有的 local disk 卸载清理，删掉剩下的登记。之后再回来，走 rescan。
- EC 原来"X 已没有有效条带就提前结束 degraded"的规则取消。提前结束会让同一 instance 回来时又要 rescan，而省下的只是元数据。

### 3.4 不持久化

状态都只在内存里。切主后新 leader 按心跳重建：没有 ping 新 leader 的 client，过 `client_ttl` 后再进入 TTL 过期，除名计时重新开始，只会往后推迟。

## 4 实现

| 项 | 数据结构 | 单次开销 | 线程 | 内存 |
| --- | --- | --- | --- | --- |
| 亚健康集合 | 心跳快照里增加 `fenced_segments`（`std::set<std::string>`，亚健康 client 的内存 segment；群体事件或快照不可信时为空） | 每 1 s 计算一次，O(client 数) | `ClientMonitorFunc` | 几个 segment 名 |
| 分配 | PutStart 每批取一次快照（原子读），传给分配器 | 每探测一个 segment 多一次集合查找，集合通常只有 0–2 个元素 | RPC 线程 | 0 |
| 淘汰水位 | 求和时跳过 `fenced_segments` | 每次检查 O(segment 数) | 淘汰线程 | 0 |
| 过期表 | 现在的 `ec_degraded_`（UUID → 进入时间、最后一次 ping、扣掉的容量）改名，推广到所有模式 | 每个过期 client 每秒检查一次 | `ClientMonitorFunc` | 每个过期 client 约 64 B |
| 盘地址 | `client_disk_endpoint_`（UUID → ip:port），收到某 client 第一批盘登记时写入 | 每批一次哈希查找 | RPC 线程 | 每个 client 约 64 B |
| 指标 | `master_client_state{state}`、`master_fenced_segments`、`master_allocation_fence_suspended_total` | — | — | — |

- 不新增线程，读路径不变。
- 已接受的代价：TTL 过期主机的元数据最多多留 24 h。这些元数据故障前就在，总量不增长；但如果补上来的是另一台新主机，就多一台的量。
- 只改 master；client 的"登记还在就不 rescan"已经有了。

## 5 对现有行为的改变

PR 6 是这次交付里唯一有意改变所有模式行为的 PR（用户 2026-11-27 决定）。PR 1–5 仍保持"其他模式行为不变"；PR 6 出了问题，不挡 PR 1–5 合入。

| 场景 | 现在 | PR 6 之后 |
| --- | --- | --- |
| 一台宕机，3 s 到 TTL 之间 | random 下约 1/N 的写入落到死节点上失败 | 不再分配给它 |
| 同上，活着的 segment 都满 | 几乎全部写入失败，因为不触发淘汰 | 按活着的容量触发淘汰，写入正常 |
| TTL 到期 | 内存和盘的登记全删 | 内存照删；盘的登记保留 24 h，不可读 |
| 24 h 内以同一 instance 回来 | 全量 rescan，没登记到的 key 都未命中 | 立即可读，不 rescan；`mem1_ssd2` 立即恢复两份 |
| 同一盘地址来了新 instance | 新 instance rescan 时按 key 替换；旧登记到 TTL 才删 | 旧 instance 立即除名 |
| EC degraded | 只对条带成员；没有有效条带就提前结束；`--ec_degraded_ttl_s` | 就是 TTL 过期状态；不提前结束；`--client_delist_s` |

PR 6 的合入门槛：
- 现有测试里断言"TTL 时删掉盘登记"的用例要改，逐个列在 PR 描述里并说明原因；其余全部通过。
- 新增单测，覆盖每个状态 × off / `mem1_ssd2` / EC。
- 测试集群上 off 模式的稳态性能不变：put、get、BGRL 的 p99，master CPU。

## 6 遗留问题（2026-11-27 已定）

| # | 问题 | 结论 |
| --- | --- | --- |
| 1 | 淘汰水位排除亚健康 segment（第 3.1 节） | 做。不排除的话，第一轮遇到的最坏情况修不掉 |
| 2 | 亚健康期间，只在这个 client 上的 key 写不进：PutStart 看到已有完整副本就回 `OBJECT_ALREADY_EXISTS`，要等 TTL（300 s）后才能重写，这期间每次读失败都要重算 | 这次不做。要安全地替换，得先隔离旧副本的内存 buffer：对端可能只是慢，还有读在进行。影响限于 ≤ `client_ttl` 的重算，只出现在 off 模式和 EC 里最新、还没组成条带的数据上；`mem1_ssd2` 有第二份，不受影响 |

## 6.1 实现时补充（2026-11-27，PR 6 开发中）

| 项 | 规则 |
| --- | --- |
| 切主后的豁免 | 心跳快照的 `trusted` 只在 master 卡住或 ping 队列溢出时为 false，切主不会让它变 false。所以另加按 client 的豁免：切主时恢复出来、grace 期内还没重新挂载的 client，不阻断，也不计入群体事件的主机数 |
| EC 下的新 instance | 不立即除名：旧 instance 保持 TTL 过期，标记为新 instance，等它不再拥有有效条带后再除名。值得重建的条带照常重建（EC 设计第 7.1 节） |
| 盘地址表 | 不持久化。切主后，只有在新 leader 上登记过盘的 client 才能被识别为新 instance |
| 阻断的分配路径 | 第 3.1 节的四条，再加动态复制：它的目标也是 master 自动挑的。Copy 和 Move 由调用方指定目标，不阻断 |
| 不改的 | promotion 准入时的水位判断。CXL 共享的全局 allocator 不扣除亚健康 client |
| promotion 任务 | 原来 TTL 时副本一删，任务跟着取消。现在副本保留，任务会一直占着 `promotion_queue_limit` 的槽，直到 reaper 超时（600 s）。所以 TTL 过期时按 shard 扫一遍，取消持有者是它的 promotion 任务。这一遍和现有的过期清理一样在后台跑，不持有 client 锁 |
| `--client_delist_s=0` | 不是特殊值。这个 flag 表示 TTL 之后再等多久除名，设为 0 就是 TTL 一到就除名，即原来的行为，所有模式一样（EC 因此没有 degraded 期，只用于测试）。只测"TTL 时删盘"的老用例这样设置，不需要额外加配置 |
| 群体事件的补充 | 除了 ≥ 3 台主机，亚健康的主机覆盖了所有有内存 segment 的主机时（没有健康主机剩下），也不阻断。主机少于 3 台的集群里，master 的 RPC 线程饱和导致 ping 延迟超过 3 s 时，快照仍然可信，否则会把所有写入都挡掉 |
| 切主时的过期 client | 新 leader 把只剩盘、没有内存 segment 的 client 直接记为 TTL 过期（除名计时从切主时重新开始），不当成活 client。否则切主后约一个 `client_ttl` 内它的盘副本又变成可读，并且挡住 put（`OBJECT_ALREADY_EXISTS`） |
| 亚健康 segment 上的淘汰 | 淘汰跳过亚健康 segment 上的副本，它们也不计入淘汰量，和水位的算法一致。按比例和按 lease（`--enable_global_lru_eviction`）两种淘汰共用这条规则。按 lease 时，只剩亚健康 segment 上内存副本的对象挪进 pending 链表：否则它们一直是链表头，每轮都从这里开始，淘汰不动 |
| 按阈值淘汰的已知偏差 | 亚健康开始后的第一个按阈值任务还按含亚健康内存的分钟环规划，释放得不够（rebase 后补测：目标的 67%），下一个任务就恢复；client 恢复后它较新的对象要等被读到或分钟环重建才回到环里，这期间单次最多多淘汰到目标的 1.1 倍，下一次 trim 纠正 |
| 过期期间被重写的 key | 过期期间被重写或删除的 key，master 会删掉它在过期 client 上的登记。这个 client 以同一 instance 回来时不 rescan，这些文件成了 master 不知道的孤儿，要等它自己的盘淘汰才回收；这些 key 在 `mem1_ssd2` 下也不会"回来立即两份" |
| 日志 | 保留盘时打 `action=local_disk_kept`，原有的 `action=client_expired` 那一行不变。另有 `client_back`、`client_delisted`、`client_new_instance` |

## 7 验证（EC 集成第四轮）

| 场景 | 看什么 |
| --- | --- |
| off，kill -9 一台 | 3 s 后写成功率恢复（现在约 (N−1)/N）；活着的都满时不再全部失败；TTL 后盘登记还在、不可读；同一 instance 回来不 rescan，立即命中 |
| off，盘清空后以新 instance 回来 | 旧 instance 立即除名 |
| off，除名时间调短（如 600 s） | 到期后登记清理干净，回来走 rescan |
| 群体事件 | 测试环境只有 3 台：在其中一台上再起一个 client 专门写入（同一 host_id，算同一台主机）。同时冻结 3 台的 client 10 s：不阻断，有 WARNING 和指标；只冻结 2 台：阻断，新写入落到别的 segment，写入成功率接近 100% |
| `mem1_ssd2`，一台宕机 | 第二副本不选它；回来后两份立即恢复 |
| EC | 第二轮故障场景回归：degraded、重建、kill P、新 instance、冻结（关推送） |
| Simple HA 切主时有 TTL 过期的 client | 登记保留，新 leader 重新计时 |
| 稳态 | off 模式改前改后的 put / get / BGRL p99、CPU |
