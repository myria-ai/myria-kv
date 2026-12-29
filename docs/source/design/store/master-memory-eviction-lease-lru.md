---
orphan: true
---

# Master 内存淘汰：每个 ObjectMap 一条 LRU，按最旧元素跨 shard 归并

*Design note（草案，讨论中）* · 2026-11

现在的内存淘汰在每个 shard 的独占锁内扫描全部内存对象，再用 `nth_element` 排序。本文换成：

- **每个 ObjectMap 一条按 lease 排序的 LRU 链表**，链表头最旧。读路径在 lease 跨进更晚的 10 s 格时，把对象挪到链尾。
- **用每条链表的头（最旧元素）代表它所在的 ObjectMap，放进一个小顶堆**。淘汰按轮进行：每一轮的上界是“堆顶的 lease + 批量窗口”，所有链表头不晚于上界的 ObjectMap 都淘汰到这个上界为止，按 shard 分给多个线程并行；每条链表淘汰完，再用它的新链表头重新入堆。
- **淘汰不掉的对象先挪到 pending 链表**，等它变得可回收（offload 完成、引用归零、soft pin 到期等）再放回 LRU。

这样淘汰不再全量扫描、不再排序，全局顺序由轮上界保证，误差在一个批量窗口加一个 10 s 格以内。[跨分片统一时间阈值](master-memory-eviction-global-cutoff.md) 的分钟环和 `enable_cross_shard_lru_eviction` 开关随之下线。

术语：

- **格**：10 s 的时间区间，`Cell(t) = floor(t.time_since_epoch() / 10 s)`，从 Unix epoch 起算。
- **ObjectMap**：每个 shard 的每个 tenant 一份（`MetadataShard::tenants` → `TenantState::metadata`），单租户时就是每个 shard 一份。
- **批量窗口** δ：一轮的上界是“这一轮开始时堆顶的 lease + δ”，默认 10 s，可配置。
- **轮**：上界相同的一批淘汰。所有链表头不晚于上界的 ObjectMap 都淘汰到上界为止；一轮结束后用新的堆顶算下一轮的上界。

## 现状与问题

`EvictMemoryFromShard`（`master_service.cpp:13220`）在持 shard 独占锁时：

1. 遍历该 shard 每个 tenant 的全部内存对象（典型大集群每个 shard 约 1.2 万个），挑出候选；
2. 对候选做 `nth_element` 加部分 `sort`，按 lease 从旧到新淘汰；
3. 每个 shard 淘汰的量由“相同比例”或者分钟环算出的统一阈值决定。

存在的问题：

- 一个任务在 prod 规模下要 2–3 s，耗时随内存对象数增长，而不是随淘汰量增长；期间 put 持续失败，batch 查询落在正被扫描的 shard 上会等待（84052912、cf3f10dd）。
- 不可淘汰的对象（被引用、soft-pinned、等待 offload）每轮都被重新走到。
- 跨 shard 的顺序要么没有（按比例），要么靠分钟环估计（按阈值，1 分钟粒度）；分钟环要在读路径上做原子加减，还有构建、修剪、估计误差一整套维护成本。

## 目标

- 淘汰按全局 lease 顺序进行，跨 shard、跨 tenant 的误差在一个批量窗口加一个格（默认 20 s）以内。
- 耗时与淘汰量成正比，并能用多个线程分摊；每次拿 shard 锁只处理一小批对象，持锁时间在几十 µs 量级，内存从任务开始就逐步释放。
- 不可淘汰的对象不在 LRU 里反复被走到。
- 读路径只在 lease 跨进更晚的 10 s 格时拿一次叶子锁；去掉分钟环之后，读路径上的原子操作比现在少。
- 每个对象不增加字节：`ObjectMetadata` 仍是 352 B，复用现有的 4 字节 `memory_index_slot_`。
- 不修改 checkpoint、WAL 和快照格式，链表和堆都是派生数据。

不在本文范围内：租户配额淘汰（`[TENANT-EVICT]`），SSD 淘汰，高低水位的含义。

## 数据结构

### ObjectMap 的成员

```cpp
class ObjectMap {
    // 不变
    Map map_;                              // unordered_map<string, ObjectMetadata>

    // 删除：std::vector<value_type*> memory_objects_;

    struct Node {
        uint32_t prev;                     // 节点池下标，kNil 表示无
        uint32_t next;                     // 空闲时复用为空闲链的 next
        value_type* node;                  // 指向 map_ 的节点；空闲时为 nullptr
    };                                     // 16 B
    struct List { uint32_t head = kNil, tail = kNil, size = 0; };

    mutable std::vector<Node> pool_;       // 节点池，下标稳定
    uint32_t free_head_ = kNil;            // 空闲节点链
    mutable List lru_;                     // 可淘汰候选，头最旧、尾最新
    List pinned_;                          // hard-pinned 内存对象，从不淘汰
    mutable List pending_;                 // 暂时淘汰不掉的对象
    mutable SpinLock lru_lock_;            // 叶子锁：持 shard 共享锁时改链表用
};
```

**图 1 · 一个 ObjectMap 内，三条链表共用一个节点池**

```mermaid
flowchart TB
    O["map_ 中的对象条目<br/>ObjectMetadata<br/>memory_index_slot_ = (00, 42)"]
    L["lru_<br/>head = 7, tail = 9, size = 3"]
    P["pending_<br/>head = 3, tail = 18, size = 2"]
    H["pinned_<br/>head = tail = 5, size = 1"]
    subgraph POOL["共享节点池 pool_"]
        N7["pool_[7]"] <--> N42["pool_[42]<br/>prev = 7, next = 9"]
        N42 <--> N9["pool_[9]"]
        N3["pool_[3]"] <--> N18["pool_[18]"]
        N5["pool_[5]"]
    end
    L -->|head| N7
    P -->|head| N3
    H -->|head| N5
    O -->|槽位低 30 位：42| N42
    N42 -.->|Node::node 回指| O
```

图中池内双向连线表示 `prev` / `next`，按链表关系排列节点，不代表它们在 vector 中连续相邻。`lru_`、`pending_`、`pinned_` 各自只保存头、尾和长度；节点实际都在 `pool_` 里。槽位负责定位节点，前后连接保存在节点的 `prev` / `next` 中。

**槽位编码**（`ObjectMetadata::memory_index_slot_`，仍是 4 B）：

**图 2 · 一个 32 位槽位同时记录链表类型和节点池下标**

```text
 31       30 29                                           0
+-----------+---------------------------------------------+
| list: 2 b |                 index: 30 b                 |
+-----------+---------------------------------------------+
      |                           |
      |                           +--> pool_[index]
      +--> 00: lru_ / 01: pinned_ / 10: pending_

例：pending_ 中的 pool_[42]
    slot = (2u << 30) | 42u = 0x8000002A
    list = slot >> 30             = 2
    index = slot & 0x3FFFFFFFu     = 42

kNotIndexed = UINT32_MAX = 0xFFFFFFFF
```

正常节点不使用 `11` 作为链表类型；解码前先判断 `kNotIndexed`，它表示不在任何链表里。低 30 位可表示约 10.7 亿个节点池下标，单个 ObjectMap 远用不到。

- **只有持有内存副本的对象有节点**。盘上注册的对象走 `RegisterLocalDiskReplicaLocked`（`master_service.cpp:9092`）→ `ObjectMap::AddNonMemoryReplicas`（`:9152`），不进链表。
- **按 key 查询不变**：`map_.find(key)` → 节点 → 槽位 → `pool_[i]`，全程 O(1)。
- **内存**：每个内存对象一个 16 B 节点，约 1200 万个内存对象仅占约 190 MB；没有每个 tenant 的固定数组。链表钩子如果放在 `ObjectMetadata` 上，所有 key 都要多 16 B（1.32 亿 key 约 2.1 GB，3.3 亿 key 约 5 GB），所以放在节点池里。

### 换链只改连接，不搬节点

**图 3 · 把图 1 的节点 42 从 LRU 移到 pending 尾部**

```text
移动前：
  lru_       head -> [7] <-> [42] <-> [9] <- tail    size = 3
  pending_   head -> [3] <-> [18]         <- tail    size = 2
  slot(42) = (00, 42) = 0x0000002A

移动后：
  lru_       head -> [7] <-> [9]          <- tail    size = 2
  pending_   head -> [3] <-> [18] <-> [42] <- tail    size = 3
  slot(42) = (10, 42) = 0x8000002A

节点始终是 pool_[42]，Node::node 仍指向同一个 map_ 条目。
pinned_ 不变；图中的 [i] 都表示 pool_[i]，不是另一份节点。
```

本例只修改 `pool_[7].next = 9`、`pool_[9].prev = 7`，再设置 `pool_[18].next = 42`、`pool_[42].prev = 18`、`pool_[42].next = kNil`，更新 pending 尾节点、两条链表的长度，以及对象槽位的高 2 位。若摘下的是头或尾，还要更新对应的头尾下标。整个换链是 O(1)，不复制 `Node` 或 `ObjectMetadata`，不分配新节点；这不等于保证 vector 扩容时底层地址也不变，扩容规则见下文。

### 锁

| 谁改链表 | 持什么锁 | 要不要拿 `lru_lock_` |
|---|---|---|
| 写路径（登记、删除、加副本） | shard 独占锁 | 不需要：独占锁已经排除所有读线程 |
| 淘汰线程 | shard 独占锁 | 不需要 |
| 读路径 touch | shard 共享锁 | 需要 |
| 持共享锁的其他路径把对象移出 pending（如 soft pin 到期，见下文） | shard 共享锁 | 需要 |

规则：

- 锁顺序固定为 shard 锁 → `lru_lock_`，持 `lru_lock_` 期间不拿其他锁；
- 持共享锁时只**重新链接**已有节点，从不分配或释放节点，也不改节点下标；分配和释放（`pool_` 扩容）只在持独占锁时发生；
- 所以 `lru_lock_` 只在“同一个 ObjectMap 上同时持共享锁改链表的线程”之间竞争。

### 节点池扩容与 map rehash

- **`pool_` 扩容**：vector 搬迁所有 `Node`，但下标不变。`prev`/`next`、三条链表的头尾、`free_head_`、对象的槽位都存下标，不受影响；`Node::node` 指向 `map_` 的节点，随 Node 原样拷贝，仍然有效。只有 `Index` 会扩容，它持独占锁。任何代码都不能跨过 `Index` 持有 `Node&`，只持下标。每个 shard 约 1.2 万个节点，最坏一次拷贝约 20–40 µs；必要时换成分块池，接口不变。
- **空闲节点回收**：空闲节点超过 3/4 时，在独占锁内压缩一次，思路同 `ShrinkObjectMapIfSparse`。
- **`map_` rehash**：`std::unordered_map` 是基于节点的容器，rehash 不移动节点，`Node::node` 仍然有效。
- **节点离开 `map_`**（`erase`、`extract`、`clear`）都经过 `ObjectMap`，先摘链表再删。整个 `ObjectMap` 移动时（Simple HA 升主换入 tenant），`map_`、`pool_` 一起移动，链表原样保留，`lru_lock_` 重新构造。

## 维护 LRU

| 时机 | 做什么 | 锁 |
|---|---|---|
| 对象开始持有内存副本（`emplace`、`insert`、`AddReplicas` → `SyncMemoryIndex`） | 分配节点，挂到 `lru_` 尾；hard-pinned 挂到 `pinned_` | shard 独占锁 |
| 对象从 map 中删除 | 摘下节点，归还空闲链 | shard 独占锁 |
| 删除副本、内存副本没了 | 不更新：淘汰走到它时摘掉 | — |
| **读：lease 跨进更晚的 10 s 格** | 挪到 `lru_` 尾 | shard 共享锁 + `lru_lock_` |
| 读：同一格内重复读 | 不动 | shard 共享锁 |
| 读：对象在 `pending_` 或 `pinned_` 里 | 不动 | shard 共享锁 |

**图 4 · 读路径：跨格才 touch，pending 检查不是普通 touch**

```mermaid
flowchart TD
    R["读路径持 shard 共享锁<br/>GrantReadLease 得到 before / after"] --> Q{"对象在 lru_ 且需要 touch？<br/>首次 lease 或跨入更晚的格"}
    Q -->|是| T["拿 lru_lock_<br/>将已有节点移到 lru_ 尾部<br/>释放 lru_lock_"]
    Q -->|否| P{"对象在 pending_？"}
    P -->|否| K["不改链表<br/>同格 LRU / pinned / 未索引对象"]
    P -->|是| E{"除 lease 外已可淘汰？"}
    E -->|否| W["留在 pending_"]
    E -->|是| B["ReturnFromPendingIfEvictable<br/>共享锁路径拿 lru_lock_ 放回 LRU<br/>按当前 lease 选头部或尾部"]
```

这里的“跨格”看的是 **lease 到期时间**，不是请求次数：例如 `before = 12:00:12`、`after = 12:00:18` 仍在同一格，不 touch；延长到 `12:00:21` 才跨格。同格不 touch 不代表不续 lease。pending 的放回条件和兜底见下文。

**为什么要挪**：淘汰从链表头取，要求链表大致按 lease 排序。被读过的对象如果不挪，会停在写入时的位置，挡在链表头附近。

**为什么只在跨格时挪、为什么是 10 s**：每次读都挪就要每次拿锁；只在 `Cell(after) > Cell(before)` 时挪，一个热对象不管被读多少次，约每 10 s 拿一次锁。默认 lease ttl 是 10 s（`DEFAULT_DEFAULT_KV_LEASE_TTL`，`types.h:84`），一次读本来就把 lease 延长约 10 s，更细没有意义。判断只用 `GrantReadLease` 已经返回的 `before`、`after`，不增加字段。

**第一次 lease 也挪**：`before` 为 epoch（从未发过 lease）时视为跨格。新写入的对象本来就在链尾，挪动只是确认一下；关键是升主、恢复之后的对象：standby 上读 lease 不复制，所有对象的 lease 都是 epoch，链表只是写入顺序。如果第一次读不挪，被读到的热对象会留在链表前部，在堆里一会儿“新”一会儿“旧”，挡住同一条链表里真正没被读过的对象。第一次读就挪到链尾后，留在链表头的都是升主以来没被读过的对象，按写入顺序先淘汰。

**不变式**：`lru_` 从头到尾按 lease 从旧到新排列，误差在一个 10 s 格以内。唯一的例外是从 pending 放回的对象，见“pending”。

**拿锁频率**：拿锁次数 ≈ 每 10 s 内被读到的不同内存对象数 / 10 s。假设每 10 s 有 100 万个不同热对象被读到，就是每秒 10 万次，分到 1024 个 shard，每个 shard 每秒约 100 次，每次持锁几十到一百 ns。这由第 0 步的 bench 实测。

## 淘汰：链表头小顶堆归并

**图 5 · 每个非空 LRU 只贡献一个链表头；一轮里所有不晚于上界的链表并行淘汰到上界**

```mermaid
flowchart TB
    A["shard 0 / tenant A<br/>LRU：100 → 115 → 128 → 160"]
    B["shard 0 / tenant B<br/>LRU：120 → 145"]
    C["shard 1 / tenant A<br/>LRU：105 → 135 → 150"]
    A -->|头：100| H["小顶堆<br/>(100, 0, A) 为堆顶<br/>其余：(105, 1, A)、(120, 0, B)"]
    B -->|头：120| H
    C -->|头：105| H
    H --> R1["第 1 轮：上界 = 100 + δ = 110<br/>取出头 ≤ 110 的 (100, 0, A)、(105, 1, A)"]
    R1 --> W0["worker 0（shard 0）<br/>锁 shard 0，淘汰 100<br/>115 > 110，停"]
    R1 --> W1["worker 1（shard 1）<br/>锁 shard 1，淘汰 105<br/>135 > 110，停"]
    W0 --> N["新头 (115, 0, A)、(135, 1, A) 入堆<br/>堆顶 115：第 2 轮上界 = 125<br/>取出 (115, 0, A)、(120, 0, B)，都在 shard 0，同一个 worker 依次处理"]
    W1 --> N
```

数值是相对于同一时间原点的 lease 到期秒数，δ = 10，并假设 now 足够大、没有并发 touch、分组和不可淘汰对象，目标字节数尚未达到。一轮里所有链表都停在同一个上界，所以无论目标在哪个 worker 处理到一半时达到，被淘汰的对象都不晚于上界，留下的链表头都不早于这一轮开始时的堆顶，误差不超过 δ（再加链表自身最多一个格的误差）。堆条目对应 **ObjectMap**，锁对应 **shard**：同一个 shard 的不同 tenant 也各有一个堆条目，按 shard 分给 worker，所以一个 shard 同一时刻只被一个 worker 锁住。

### 任务开始

1. 按水位算出 `target_bytes`，和现在一样。
2. **建堆**：对每个 shard 拿共享锁，读每个 ObjectMap 的 `lru_` 头的 `lease_timeout`，作为它的 key 放进小顶堆。堆里的条目是 `(lease, shard_idx, tenant)`，单租户 1024 个，建堆是 1024 次短暂的共享锁，毫秒级。`lru_` 为空的 ObjectMap 不入堆。
3. 如果任务是“忽略 soft pin”的重试（上一个任务因 soft pin 没淘汰够），先把各 ObjectMap 的 `pending_` 里 soft-pinned 的对象放回 `lru_` 头，见“pending”。

### 每一步

```text
while freed < target_bytes and heap 非空:
    if heap.top().lease > round_bound:          // 开始新一轮
        if heap.top().lease > now: break        // 最旧的都还在 lease 内：没有可淘汰的了
        round_bound = min(heap.top().lease + δ, now)
    jobs = 弹出所有 lease ≤ round_bound 的堆条目（最多 threads × 16 个，分段处理）
    按 shard_idx % threads 分给 worker，并行：
        for (k, S) in 本 worker 的条目:
            lock S exclusive
                h = S.lru_.head 的当前 lease
                if Cell(h) > Cell(k):            // 链表头被 touch 走了
                    k = h; 若 h ≤ round_bound 重新走一次，否则放回
                while S.lru_ 非空 and 共享预算 > 0 and 本次已走 < max_per_lock:
                    o = S.lru_.head; L = o 的当前 lease
                    if L > round_bound: break
                    if o 已不持有内存副本: Unlink(o); continue
                    if o 可淘汰: 淘汰 o（整组对象整组淘汰）; 预算 -= …
                    else:        挪到 S.pending_（见下文）
                检查 S.pending_ 里最多 kPendingRecheckPerLock 个对象，条件解除的放回
            unlock S；在锁外释放淘汰的副本
    join；每个条目按新链表头放回堆（没走到的按原值放回，空链表不放回）
    // 因上限停下的链表，新头仍不晚于上界，同一轮里会再被取出
    一段结束后，如有排队的请求（offload 通知等），先处理请求再继续
```

- **轮上界**：一轮开始时取堆顶的 lease + δ。这一轮里所有链表头不晚于上界的 ObjectMap 都淘汰到上界为止。一条链表在一轮里可能被处理多次：一次拿锁走满单次上限（`memory_eviction_max_objects_per_lock`）、或链表头被 touch 走时，只要新头仍不晚于上界，同一轮里再取出、再拿一次锁接着走；新头晚于上界才留到下一轮。δ = 10 s 时，一个任务覆盖 3–4 分钟的 lease 跨度，约 20 轮。
- **并行**：一轮的条目按 `shard_idx % threads` 分给 `memory_eviction_threads` 个 worker，所以同一个 shard 的多个 tenant 在同一个 worker 上依次处理，一个 shard 同一时刻只被一个 worker 锁住。worker 共用一个原子预算，预算用完各自停下。开了 oplog（etcd HA）时只用 1 个 worker，和按比例淘汰一样：第一次 reservation 失败要立即停住整个任务。
- **分段**：一轮最多先取 `threads × kMemEvictMapsPerWorker`（16）个条目，处理完一段，如果有排队的请求就先让请求处理，再继续这一轮。淘汰线程每一步最多处理 1024 个条目。
- **持锁时间由批量窗口和单次上限共同决定**：每次拿锁淘汰到上界为止，但最多走 `memory_eviction_max_objects_per_lock`（默认 256）个对象；走满时这条链表的新头仍不晚于上界，同一轮里会再被取出，下一次拿锁接着走。稳态下一次拿锁只淘汰几十个对象，碰不到上限。上限针对的是**突发写入**：同一时间段写入的大量对象 lease 挤在同一个窗口里（bench 的填充阶段、升主后的 epoch 对象、大批量写入），没有上限时一次拿锁要淘汰这个 shard 里的整批，实测平均 17–29 ms、最长 42 ms。多个 worker 互不同步时，一次批量查询会依次碰到好几把这样的长锁，等待叠加：16 线程时淘汰期间 P99 到 47 ms、最大 88 ms，全部出在前 3 个任务里，任务 4–6 的 P99 只有 2.7–3.9 ms。δ 越小，每次拿锁淘汰得越少、轮数越多；δ 越大则相反；并行不改变单次持锁时间。由 `[EVICT-RESULT]` 的 `lock_us_avg/max`、`capped_locks` 观察。
- **停止条件**：淘汰够了 `target_bytes`；堆空；或者堆顶的 lease 还没到期（全局最旧的对象都还在被使用）。
- **堆里的 key 过期**：读路径 touch 可能把链表头挪到链尾，堆里记的 key 就比实际的链表头旧。处理时重新读链表头，比记的新就按新值处理或放回（延迟校验），不需要读路径通知淘汰线程。key 只会变新不会变旧（除非 pending 放回到链表头，那时链表头变旧，最多导致这条链表晚一点被处理，下一次放回堆时纠正）。
- **分组对象**：组成员路由到同一个 shard（`getShardIndex(group_id)`），在同一个 ObjectMap 里。走到一个成员时整组判断、整组淘汰，和现在一样，用 `evicted_groups` 去重；整组里有成员 lease 未到期时整组保留，这个成员所在位置的链表头 lease 未到期，也就停在这里。
- **每个 shard 第一次被锁到时**做现在那些按 shard 的前置工作（`DiscardExpiredProcessingReplicas`）；任务结束后对动过的 shard 做 `ShrinkObjectMapIfSparse`。oplog、Simple HA post image、KV 事件、租户配额释放按对象做，和现在相同；oplog 写失败时停止任务，和现在相同。

### 不可淘汰的对象：pending

走到链表头时淘汰不掉的对象，挪到同一个 ObjectMap 的 `pending_`，O(1)。这样它们不会挡住链表头，也不会每轮被重复走到。

| 原因 | 判断（现有代码） | 放回 LRU 的时机 |
|---|---|---|
| offload 引用了内存副本（含 offload-on-evict 排队） | `get_refcnt() > 0`（`IsEvictableMemoryReplica`） | offload 完成或失败释放引用时（`ReleaseOffloadSourceOf`） |
| 复制、迁移的源被引用 | 同上 | 下一次读到它时（`GrantObjectReadLease`），或兜底检查 |
| 副本不可读（PutStart 后还没 PutEnd，`PROCESSING`） | `!IsReplicaReadable(replica)` | `PutEnd` 给它发 lease 时（`GrantObjectReadLease`）；PutRevoke 会直接删对象 |
| soft-pinned（且本任务不忽略 soft pin） | `IsSoftPinActive` | soft pin 到期（`ExpireSoftPinIfDeadlineMatches`，持 shard **共享**锁，所以拿 `lru_lock_` 放回）；“忽略 soft pin”的任务开始时全部放回；显式 unpin 靠兜底检查 |

事件钩子统一走 `ReturnFromPendingIfEvictable`：对象在 pending 里、且除 lease 之外已经可以淘汰（`EvictableButForLease`），就放回 LRU，计入 `master_mem_evict_pending_returned_total`。`GrantObjectReadLease` 里对每次没挪动的读都检查一次，只有 pending 里的对象才多做这个判断。

**不进 pending 的**：

- lease 还没到期的链表头：它说明这条链表最旧的对象都还在使用，这条链表本轮就该停下；它会随时间自然变成可淘汰，不需要事件。
- hard-pinned：一直在 `pinned_`，从不进 LRU。

**放回到哪里**：放回时按对象当前的 lease 决定：lease 不晚于 `lru_` 头的 lease 就放到头部（它本来就是旧对象，下一次就会被淘汰），否则放到尾部。在 pending 期间被读过的对象 lease 变新了，放到尾部；这时它的真实 lease 可能比尾部旧一些，结果是它比应该的晚一点被淘汰，偏保守。用 `master_mem_evict_pending_returned_total` 观察。

**兜底**：事件钩子可能漏（没挂钩的 refcnt 路径、异常路径）。任务开始建堆时，每个 ObjectMap 检查 `pending_` 头部最多 `kPendingRecheckAtTaskStart`（64）个对象；每次淘汰线程锁住一个 shard 时，再检查它最多 `kPendingRecheckPerLock`（16）个。条件已解除的放回，没解除的挪到 pending 尾部（轮转），已经没有内存副本的直接摘掉。这保证任何 pending 对象最终都会被重新检查，事件钩子只是让它更及时。

**pending 期间的对象**：仍然持有内存，计入 `memory_bytes`；读路径不 touch 它（槽位显示在 `pending_`）；被删除时照常从 `pending_` 摘掉。

**图 6 · pending 的进入、唤醒与轮转兜底**

```mermaid
flowchart TD
    L["lru_ 头：lease 已到期<br/>但因引用 / PROCESSING / soft pin 暂不可淘汰"] --> P["摘出 LRU，挂入 pending_<br/>节点下标不变，仍计入内存占用"]
    P --> E["事件触发<br/>offload 释放引用 / 读或 PutEnd / soft pin 到期"]
    P --> R["轮转兜底<br/>任务开始：每个 ObjectMap 最多 64 个<br/>每次淘汰持锁：最多 16 个"]
    E --> Q{"除 lease 外已可淘汰？"}
    Q -->|否| S["留在 pending_ 等待"]
    R --> M{"仍有内存副本？"}
    M -->|否| U["摘除索引节点"]
    M -->|是| C{"除 lease 外已可淘汰？"}
    C -->|否| T["挪到 pending_ 尾部<br/>下次轮转继续检查"]
    Q -->|是| B["放回 LRU<br/>不晚于当前头：放头部<br/>否则：放尾部；空表直接接入"]
    C -->|是| B
```

放回 LRU 只表示解除 pending 阻塞，**不等于立即淘汰**：实际淘汰仍需检查 lease 和其他条件。“忽略 soft pin”的重试还有前文所述的任务起始批量放回；hard-pinned 始终在独立的 `pinned_` 中，不进入这张图的流程。

### 和现在的对比

| | 现在 | 本方案 |
|---|---|---|
| 跨 shard 顺序 | 按比例：无；按阈值：分钟环估计，1 分钟粒度 | 按轮归并，误差一个批量窗口加一个格（默认 ≤ 20 s） |
| 每轮走过的对象 | 全部内存对象 | 被淘汰的 + 移进 pending 的 + 链表头的延迟校验 |
| 排序 | 每个 shard `nth_element` | 无（堆只有 1024 × tenant 个条目） |
| 持锁 | 一个 shard 一次持完，扫描全部对象 | 每次一小批，不超过批量窗口 δ，也不超过单次上限（默认 256 个对象） |
| 不可淘汰的对象 | 每轮重复走到 | 移到 pending，可回收时放回 |
| 读路径 | 分钟环：跨分钟时两次原子操作 | 跨 10 s 格时一次叶子锁；分钟环去掉 |
| 并行 | 16 个 shard 一批，多线程 | 一轮的 ObjectMap 按 shard 分给 `memory_eviction_threads` 个 worker（默认 16） |

## 下线分钟环和 cutoff 开关

本方案上线后，下列内容删除：

- **配置**：`enable_cross_shard_lru_eviction`（`MasterConfig` 等 4 处、gflag、JSON 配置、启动日志），部署文档里的那一行。
- **代码**：`MemoryLeaseRing` 和 `mem_lease_ring_*`、`NoteLeaseGrant`、`AddToMemoryLeaseRing` / `SubtractFromMemoryLeaseRing` / `TrimMemoryLeaseRing` / `AdvanceMemoryLeaseRing` / `BuildMemoryLeaseRingShard` / `StepMemoryLeaseRingBuild`、`InvalidateMemoryLeaseRing`（含 Simple HA 的 `simple_ha_hot_standby.cpp`、`simple_ha_serving_state.cpp` 调用点）、`MemoryEvictionThreshold` 和 `PlanMemoryEvictionThreshold`、`EvictMemoryFromShard` 里的阈值分支、`mem_evict_shard_records_`。
- **指标**：`master_mem_evict_ring_estimate_ratio`、`master_mem_evict_threshold_fallback_total`，`[EVICT-RESULT]` 的 `threshold`、`threshold_lo_age_s`、`threshold_hi_age_s`、`boundary_fraction`、`threshold_unplanned`、`ring_estimate_bytes`、`ring_measured_bytes`。
- **测试**：`MemoryEvictionThresholdTest` 整组。
- **设计文档**：`master-memory-eviction-global-cutoff.md` 开头注明已被本文取代。

保留并改为由归并计算的指标：

- `master_mem_evict_round_inversion_seconds`：本任务淘汰的最新 lease 减去任务结束时堆顶的 lease，≤ 0 表示没有逆序，应在一个批量窗口加一个格以内；
- `master_mem_evict_round_inverted_bytes`、每轮闲置时长 max/min：口径不变。

## 配置

| 配置 | 默认 | 说明 |
|---|---|---|
| `enable_global_lru_eviction` | `true` | 打开时读路径 touch 链表，内存淘汰按堆归并；关闭时读路径不动链表，淘汰按原来的“每个 shard 相同比例”（`--enable_global_lru_eviction=false`）。命令行和配置文件都支持，修改后需要重启 |
| `memory_eviction_batch_window_sec` | `10` | 批量窗口 δ，单位秒，≥ 0。一轮的上界是堆顶的 lease 加上它。每次拿 shard 锁淘汰到上界为止，同时受 `memory_eviction_max_objects_per_lock` 限制，两者先到为准；稳态下由 δ 决定，突发写入时由对象数上限决定。取值小于 10 s 不会让顺序更精确（链表本身的误差是一个 10 s 格），只会增加轮数和拿锁次数；取值远大于 10 s 会让一次拿锁淘汰更多对象，直到碰到对象数上限 |
| `memory_eviction_threads` | `16` | 一轮的 ObjectMap 按 shard 分给多少个 worker，1–64。任务耗时随它缩短（实测 1 → 8 → 16 个 worker：6.3 s → 1.4 s → 0.87 s），单次持锁时间不变。开了 oplog 时固定为 1 |
| `memory_eviction_max_objects_per_lock` | `256` | 一次拿 shard 锁最多走多少个链表对象，0 表示不限。只在突发写入时起作用，限制单次持锁时间（256 × 约 3.7 µs ≈ 1 ms） |

`kPendingRecheckPerLock`（每次锁 shard 时 16 个）、`kPendingRecheckAtTaskStart`（任务开始时每个 ObjectMap 64 个）是代码常量，不对外暴露。

两个 Simple HA master 应使用相同的设置。默认打开，所以升级后不加参数就按 lease 淘汰；滚动升级期间旧 master 没有这个开关，按比例淘汰，两边短时间内淘汰方式不同，不影响正确性。要保持原来的行为，显式传 `--enable_global_lru_eviction=false`。

## 特殊场景

- **升主、恢复、启动**：standby 上读 lease 不复制，对象 lease 都是 epoch，链表是写入顺序。不需要整体排序：epoch 对象的 key 都相同，按链表顺序先进先出；第一次读把对象挪到链尾。升主后不需要任何重建步骤，开启开关的 master 一升主就按堆归并淘汰。
- **`ReMountSegment`**：同一时刻给整段对象发 lease（`master_service.cpp:1580`），这些对象一起挪到链尾。调用方持 shard 独占锁，不拿 `lru_lock_`。统一发 lease 会丢掉这些对象原来的先后顺序，这是现有行为。
- **时钟回拨**：`Cell(after) <= Cell(before)` 时不挪；堆里 key 只做比较，回拨不影响正确性，只影响一次批量的范围。
- **分配失败触发的淘汰**：和现在一样触发一个任务，任务从第一批起就开始释放内存，不必等全部 shard 扫描完。

## 度量

- `[EVICT-RESULT]` 新增：`mode=`（`by_lease` / `by_fraction`）、`popped=`（取出的堆条目数）、`rounds=`（轮数）、`evict_threads=`（worker 数）、`stale_heads=`（延迟校验重新入堆的次数）、`locks=`（拿 shard 锁的次数）、`lock_us_avg=`、`lock_us_max=`（单次持锁时长）、`to_pending=`、`from_pending=`、`pending_recheck_returned=`（兜底检查放回的数量，应远小于 `from_pending`，偏高说明有事件钩子漏了）。`shards=` 按 lease 时是锁到过的 shard 数。分钟环和阈值的字段已删除。
- 已有的 `scanned=` 按 lease 时是走过的对象数，应接近被淘汰的数量加上挪进 pending 的数量。
- 新增 `master_mem_lru_touch_total`、`master_mem_lru_lock_contended_total`：读路径挪节点的次数和 `lru_lock_` 发生竞争的次数。
- 新增 `master_mem_evict_pending_objects`：任务开始时 pending 链表里的对象数；`master_mem_evict_pending_returned_total`：事件钩子放回的数量。
- 删除 `master_mem_evict_ring_estimate_ratio`、`master_mem_evict_threshold_fallback_total`。
- 暂未实现：持锁时长直方图（先看 `[EVICT-RESULT]` 的 `lock_us_max`）、pending 字节数、链表顺序误差计数、节点池扩容耗时计数。

## 实测（prod 规模）

2026-11-27 到 11-29，测试节点上的 bench pod（内存 280 GiB、CPU 上限 64 核），`mem_evict_scan_bench`：1.2 亿个只在 SSD 上的 key 加约 1170 万个内存对象，共 1.317 亿个 key；8 × 384 GiB segment，218 KiB 对象，每秒 6500 次 put，batch 查询每秒 250 + 190 次、每次 256 个 key，jemalloc，每轮测 20 分钟、6 个淘汰任务，每个任务淘汰 148 万个对象。`frac` 是按比例淘汰（内存对象索引，16 线程一批）。

| 配置 | 每个任务耗时（中位数） | 淘汰期间查询 P99 | P99.9 | 最大 | >10 ms / >50 ms | 逆序 |
|---|---|---|---|---|---|---|
| frac（两轮） | 2.0 s | 27.6–29.4 ms | 31.6–31.8 ms | 34.6–34.8 ms | 约 2700 / 0 | 52–102 s |
| 1 worker，无上限 | 6.4 s | 14.0 ms | 20.8 ms | 30.2 ms | 296 / 0 | ≤ 10.6 s |
| 8 worker，无上限（两轮） | 1.35–1.56 s | 24.2–30.2 ms | 38.2–52.3 ms | 49.1–61.1 ms | 283–321 / 0–6 | ≤ 19.8 s |
| 16 worker，无上限 | 0.94 s | 46.7 ms | 70.8 ms | 87.7 ms | 366 / 18 | ≤ 18.8 s |
| 1 worker，上限 256 | 6.3 s | 3.5 ms | 7.4 ms | 9.8 ms | 0 / 0 | ≤ 10.0 s |
| 8 worker，上限 256 | 1.41 s | 4.6 ms | 8.6 ms | 11.5 ms | 1 / 0 | ≤ 18.6 s |
| **16 worker，上限 256（默认）** | **0.87 s** | **5.8 ms** | **7.0 ms** | **8.2 ms** | **0 / 0** | ≤ 16.3 s |

- 淘汰之外的查询 P99 在所有配置下都是 3.1–3.4 ms，RSS 117.7–117.9 GiB。
- 无上限时，并行的尾延迟全部出在前 3 个任务：bench 填充阶段 16 s 内写入的 1170 万个对象 lease 挤在同一个窗口里，一次拿锁要淘汰整批（平均 17–29 ms），多个互不同步的 worker 让一次 batch 查询依次碰到好几把长锁。任务 4–6 的 P99 在 16 worker 下也只有 2.7–3.9 ms。
- 上限 256 只在这段突发里起作用：任务 1–3 各约 5780 次拿锁走满上限，任务 4–6 为 0；单次持锁从 12–29 ms 降到 0.6–1.2 ms，任务耗时不变。
- 每个任务两种方式都淘汰容量的 10%（高水位 0.8 到低水位 0.7，约 3299 亿字节、148 万个对象），实际淘汰量和目标相差不到一个对象。

### 最终 A/B（默认配置，两种规模）

同一个二进制，frac 和 lease（16 worker、上限 256）交替各跑两轮；2.51 亿 key 是 2.39 亿个只在 SSD 上的 key 加约 1170 万个内存对象，其他参数同上。

| 规模 | 指标 | frac（两轮） | **lease（两轮）** |
|---|---|---|---|
| 1.317 亿 | 每个任务耗时（中位数） | 1.95 / 2.00 s | **0.86 / 0.87 s** |
| | 淘汰期间查询 P50 / P99 | 10.5 / 27.9 ms，4.2 / 28.4 ms | **2.1 / 6.4 ms，1.9 / 5.2 ms** |
| | 淘汰期间最大 | 48.2 / 41.0 ms | **8.9 / 9.8 ms** |
| | 淘汰期间 >10 ms / >50 ms | 2637–2715 / 0 | **0 / 0** |
| | 逆序 | 0.7–103 s | ≤ 15.8 s |
| | RSS | 117.7 GiB | 117.7 GiB |
| 2.51 亿 | 每个任务耗时（中位数） | 2.05 / 1.91 s | **0.84 / 0.82 s** |
| | 淘汰期间查询 P50 / P99 | 11.3 / 29.0 ms，10.8 / 28.7 ms | **2.0 / 5.7 ms，2.1 / 6.1 ms** |
| | 淘汰期间最大 | 35.6 / 37.0 ms | **9.0 / 10.8 ms** |
| | 淘汰期间 >10 ms / >50 ms | 2715–2864 / 0 | **0–2 / 0** |
| | 逆序 | 0.5–116 s | ≤ 19.0 s |
| | RSS | 207.4 GiB | 207.4 GiB |

- 淘汰之外的查询 P99 在所有轮次都是 3.1–3.7 ms。lease 的单次持锁最长 4.5–8.0 ms。
- lease 的耗时和延迟不随 key 数变化：它的开销只和淘汰量有关；frac 每个任务要扫描全部内存对象再排序。
- 和另一台测试机上的历史 A/B 对照（同样规模和参数，机器不同，只作背景）：base（扫描整个 map）在 1.317 亿时每个任务 4.1–4.3 s、最大 324–373 ms，2.51 亿时 8.2 s、最大 873 ms；内存对象索引（即这里的 frac）为 1.9–2.9 s / 50–61 ms 和 1.8 s / 50 ms。

## 分阶段

0. **测读路径的代价**：在 `mem_evict_scan_bench` 里打开 touch（`--lru_touch`），在同一台机器上交替跑关和开，对比 batch 查询的 P50/P99、touch 次数和锁等待次数。测得出明显影响就重新评估。
1. **结构替换**：`memory_objects_` 换成节点池加 `lru_`、`pinned_` 链表，读路径 touch，淘汰仍按现有逻辑遍历链表，行为不变。
2. **pending 和第一次 lease 也挪**：加 `pending_` 链表、槽位改为 2 位链表号，`dec_refcnt`、`PutEnd`、soft pin 到期、unpin 的放回钩子；touch 的 epoch 规则。
3. **堆归并淘汰**：在 `enable_global_lru_eviction` 后面实现归并、批量窗口、兜底检查、新指标。对照测试：对同一份状态，归并淘汰的对象集合等于“全部内存对象按 lease 排序后取前 N 个”，误差在一个批量窗口以内。跑 TSan 的多线程读写加淘汰测试。
4. **下线分钟环和 cutoff 开关**：删除上一节列出的代码、配置、指标和测试。
5. **在测试集群上开启**：观察 `[EVICT-RESULT]`、单次持锁时长、pending 规模、读路径锁竞争和 batch 查询延迟，与关闭时对比。
6. **按轮并行和单次拿锁上限**：`memory_eviction_threads`（默认 16）、`memory_eviction_max_objects_per_lock`（默认 256），实测见上节。

## 兼容性

链表、pending 和堆都是派生数据，不进 checkpoint、WAL 和快照。`ObjectMetadata` 大小不变。Simple HA standby 通过同一个 `ObjectMap` 维护链表，升主时随 shard 的 tenant 一起换入。

**下线 `enable_cross_shard_lru_eviction` 对部署的影响**：gflag 直接删除，不保留废弃开关。命令行上还带着 `--enable_cross_shard_lru_eviction` 的部署升级后照常启动：master 对不认识的 flag 记一条 `Unknown flag ..., ignored` 的 WARNING 后忽略；配置文件里的这个键同样记一条 `unknown config ..., ignored` 的 WARNING。升级后从启动参数和配置文件里去掉它。发布说明里写明这一点。

## 已定

- **每个 ObjectMap 一条 LRU，链表头小顶堆跨 shard 归并**，按轮进行，淘汰顺序由轮上界保证，误差在一个批量窗口加一个格以内。
- **一轮的 ObjectMap 按 shard 分给多个 worker 并行**（`memory_eviction_threads`，默认 16；开 oplog 时为 1）。
- **单次拿锁最多走 256 个对象**（`memory_eviction_max_objects_per_lock`），压住突发写入时的长锁。
- **淘汰不掉的对象移到 pending**，由事件放回，每次锁住 shard 时检查少量 pending 作为兜底。
- **下线分钟环和 `enable_cross_shard_lru_eviction`**。
- **批量窗口默认 10 s，可配置**（`memory_eviction_batch_window_sec`）。
- **节点放在每个 ObjectMap 的节点池里，用下标串联**：每个 key 零新增字节，节点池扩容不改槽位。
- **读路径只在 lease 跨进更晚的 10 s 格时挪到链尾**，第一次 lease 也算跨格。
- **叶子锁 `lru_lock_`**：只在持 shard 共享锁改链表时拿；持独占锁的路径不拿；持锁期间不拿其他锁。
- **hard-pinned 放在单独的 `pinned_` 链表**，从不进堆。
