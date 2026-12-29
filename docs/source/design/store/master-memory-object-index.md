---
orphan: true
---

# Master 内存淘汰：只扫描持有内存的对象

*Design note* · 2026-11

master 的内存淘汰每轮都要遍历全部 object metadata，其中九成以上只有 SSD 副本，和内存淘汰无关。本文记录问题、原因和改法：给每个租户的 object map 加一个“持有内存副本的对象”索引，淘汰只扫描这个索引。

## 问题

### 生产现象（大规模生产集群，2026-11-24）

- 内存层 3 TB，水位 0.8 → 0.7。下午每 3.5–9 分钟淘汰一轮，每轮淘汰 151 万个对象、约 330 GB。
- 每轮耗时 4.8–5.7 s，日志 `[EVICT-RESULT]` 的 `candidates` 一直是 1140 万–1200 万。
- 淘汰期间 master RPC 变慢。按分钟统计，耗时超过 50 ms 的调用比例：

  | RPC | 有内存淘汰的分钟 | 其余分钟 |
  | --- | --- | --- |
  | BatchGetReplicaList | 2.10% | 0.17% |
  | BatchExistKey | 1.26% | 0.16% |
  | BatchPutEnd | 1.36% | 0.04% |

  折算到每轮那 5 s 里，约四分之一的查询受影响。SSD 淘汰的分钟和其余分钟没有差别。

### 耗时随 key 总数增长，而不是随内存对象数增长

用 leader 日志里 11-23 22:57 到 11-24 15:23 的 104 轮淘汰做线性回归：

```
elapsed_ms ≈ 1528 + 26.7 × key 总数（百万） + 26 × RPC 速率（每 100 次/s）
```

残差标准差 434 ms。这段时间 key 总数从 7000 万涨到 1.32 亿，候选数基本不变，每轮耗时从 3.6 s 涨到 5.2 s。负载的影响很小：key 数相近时，负载高一倍只多 0.2–0.3 s。

按这个结果，1.32 亿 key 时约 3.2 s 花在遍历不在内存里的 key 上。按 3.3 亿 key 规模外推，每轮会到 10 s 左右，每批持锁时间也会翻倍。

### 原因（代码已核实）

`EvictMemoryFromShard` 每处理一个 shard，就在 `MetadataShardAccessorRW`（shard 独占锁）下遍历这个 shard 里所有租户的整个 `metadata` map：

```cpp
for (auto& [tenant_id, tenant_state] : shard->tenants) {
    for (auto it = tenant_state.metadata.begin(); it != tenant_state.metadata.end(); ++it) {
        const size_t memory_replicas =
            it->second.CountReplicas(&Replica::fn_is_memory_replica);
        if (memory_replicas == 0) continue;  // holds no memory
        ...
```

一轮淘汰按 16 个 shard 一批并行处理全部 1024 个 shard，共 64 批，每批约 80 ms，这期间这 16 个 shard 被独占。批量 RPC 的 key 散布在大多数 shard 上，所以很容易撞上其中一个。

遍历一个只有 SSD 副本的 key，要访问 map 节点和副本数组两处随机内存，每个 key 约 415 ns。生产上 91% 的 key 只有 SSD 副本（1.32 亿个中约 1.2 亿个），这部分扫描对淘汰没有任何作用。

## 目标

- 淘汰的耗时和持锁时间只和持有内存的对象数有关，和 SSD-only key 的数量无关。
- 淘汰语义不变：仍然是在持有内存的对象中，按 lease 从旧到新淘汰；配额、batch budget、分组和 soft pin 的处理都不变。
- 不改 checkpoint / WAL 格式，不加配置项。

## 方案：每个租户维护“持有内存副本的对象”索引

### 数据结构

| 位置 | 新增内容 | 大小 |
| --- | --- | --- |
| `TenantState::metadata` | 类型从 `std::unordered_map<std::string, ObjectMetadata>` 改为 `MasterService::ObjectMap`：内部仍是同一个 `std::unordered_map`，外加索引 `std::vector<value_type*> memory_objects_` | 每个索引项 8 B |
| `ObjectMetadata` | `uint32_t memory_index_slot_`：对象在索引中的位置，不在索引中时为 `kNotIndexed` | 0 B，放在已有的对齐空隙里（见“开销”） |

索引项指向 map 节点（`std::pair<const std::string, ObjectMetadata>`），所以既能拿到 key，也能拿到 metadata。下面几点保证指针稳定：

- `std::unordered_map` 是节点式容器，rehash（`ShrinkBucketsIfSparse`、`PrepareObjectMapInsert`）只重排桶，不搬动节点；
- `ObjectMetadata` 禁止了拷贝和移动；
- 整个 map 被移动或交换时（standby 升主时交换 `shard->tenants`），节点不动，索引随 `TenantState` 一起移动。

“持有内存”的判定和现在的淘汰扫描完全一致：副本数组里至少有一个 `MemoryReplicaData` 类型的副本，状态不限。副本类型只在构造时确定，`VisitReplicas` 里的修改只改状态，不改类型。所以对象是否持有内存，只会在副本数组增删时变化。

### 不变式

1. map 里每个持有内存副本的对象都在索引里（不漏）。
2. 索引第 i 项指向的对象，其 `memory_index_slot_ == i`；不在索引里的对象，`memory_index_slot_ == kNotIndexed`。
3. 对象离开 map 之前（erase、extract、clear），一定先从索引移除，所以索引里不会有悬空指针。
4. 允许索引里暂时有“已经不持有内存”的项（stale），下一轮淘汰扫描时清掉。

### 维护点

| 操作 | 索引动作 | 代价 |
| --- | --- | --- |
| `emplace` / `try_emplace` / `insert(node)` 成功 | 对象持有内存则加入 | O(1) 均摊（`push_back`） |
| `erase(it)` / `erase(key)` / `erase(first, last)` / `extract` | 在索引中则移除 | O(1)：和末项交换后 `pop_back`，并改写被换来那一项的槽位号（一次随机访存） |
| `clear` / 整个 `TenantState` 销毁 | 索引一起清空 | 无额外代价 |
| 添加副本 | 只能经过 `ObjectMap::AddReplicas(it, ...)`，由它在 0 → 1 时加入索引；`ObjectMetadata::AddReplicas` 改为私有 | O(1) |
| 添加非内存副本（`RegisterLocalDiskReplicaLocked`，只有 `ObjectMetadata&`） | 经 `ObjectMap::AddNonMemoryReplicas`，运行时检查确实没有内存副本 | 无 |
| 删除副本（`PopReplicas`，1 → 0） | 不强制。淘汰自己删掉内存副本后立即同步；其它路径留下 stale 项，由下一轮淘汰清掉 | 无 |

删除类操作和添加副本都必须经过 `ObjectMap`：底层 map 是私有成员，`ObjectMetadata::AddReplicas` 也是私有的，漏掉的调用点会编译失败。删除副本不需要强制，因为 stale 项只多扫一次，不会出错。

需要改的调用点（以 24f075d9 为准）：

- leader（`master_service.cpp`）：
  - 添加副本 4 处：`CopyStart`、`MoveStart`、`PromotionAllocStart` 通过 `MetadataAccessorRW` 持有迭代器；`RegisterLocalDiskReplicaLocked` 只加本地盘副本。
  - 新建对象 3 处，删除对象统一经过 `EraseMetadata`，另有 `AllocateAndInsertMetadata` 回滚时直接 erase 1 处。这些都已经是 map 的成员调用，改了类型后自动经过封装。
- standby（`simple_ha_hot_standby.cpp`）：WAL 回放和 checkpoint 合并直接改 shard，包括 emplace、范围 erase、extract 后插入另一个 map、`tenants.clear()`。这些也都是 map 的成员调用，改类型后自动维护索引。checkpoint 暂存 map（`MetadataMap staging`）仍是普通 `std::unordered_map`：它的 `node_type` 和封装内部 map 的类型相同，节点插入租户 map 时由 `insert(node)` 建索引。

### 淘汰扫描

`EvictMemoryFromShard` 把“遍历整个 map”改成“倒序遍历索引”：

- 遇到 stale 项（已经没有内存副本）就从索引移除。倒序遍历时，换到当前位置的是已经访问过的末项，所以每项恰好访问一次。
- 对持有内存的对象，计算 `memory_bytes` 和筛选候选的逻辑不变（hard pin、lease、busy、soft pin）。
- 候选从 map 迭代器改为节点指针。只有对象淘汰后已经没有任何副本、需要 `EraseMetadata` 时，才用 `find(key)` 取一次迭代器。生产上大多数对象有 SSD 副本，淘汰后只是删掉内存副本，用不到这一步。
- 淘汰后仍留在 map 里的对象（变成 SSD-only），立即从索引移除。
- `[EVICT-RESULT]` 日志增加 `scanned=`：本轮访问的索引项数。

排序（lease 最旧优先、`nth_element` 后部分排序）、配额、batch budget、分组淘汰的跳过规则都不变。

### 锁与线程

- **不加锁，也不用原子操作。** 索引属于 `TenantState`，和 map 由同一把 shard 锁保护。所有维护点已核实都在 shard 独占的上下文里：
  - leader：持有 `MetadataShardAccessorRW`；
  - standby：持 checkpoint 锁，并行合并时每个 shard 只由一个线程改（hot standby 的设计约定）；
  - 快照恢复：在开始服务之前执行。
- **读路径不变。** `GetReplicaList`、`BatchExistKey` 只持读锁，不碰索引。

### 开销

**内存**

- `memory_index_slot_`：0 B。用 clang 导出 3f2d8321 的 `ObjectMetadata` 布局，结构体 352 B，`hard_pinned` 和三个 bool（偏移 232–235）之后有 4 B 对齐空隙（236–239），新字段放在这里，结构体大小不变，map 节点仍是 400 B。
- 索引：8 B × 持有内存的对象数。生产上约 1200 万个对象，约 96 MB；按 vector 翻倍扩容的余量，最多约 190 MB；3 TB 全部用满（约 1500 万个对象）时最多约 240 MB。相对 leader 172 GiB 的 RSS 约 0.1%。standby 同样多一份。

**CPU 和持锁时间**（以下为设计时的估算，实测见“实测结果”）

- 新增或删除对象时，在原有的写锁内多一次 O(1) 的索引操作，约 5–100 ns。按今天的峰值，每秒约新增和淘汰各 7k 个内存对象，合计约 1.4 万次，总计每秒约 1.4 ms CPU，分摊到每个 shard 每秒约 1.4 µs。
- vector 扩容时复制约 92 KB，耗时 10–20 µs，只在增长阶段发生十几次。容量不回收，稳定后基本不再发生。
- 淘汰：每个 shard 只访问约 1.15 万个持有内存的对象，不再访问约 13 万个 key。按回归结果，每批持锁时间从约 80 ms 降到约 31 ms，每轮从 5.2 s 降到约 2 s；剩下的约 1.5 s 固定部分（检查候选、淘汰 151 万个对象、写 post image）不受影响。

### HA、快照与兼容性

- 索引是派生数据，不序列化，checkpoint / WAL 格式不变，两台 master 版本不一致时也没有问题。
- standby 通过同一个 `ObjectMap` 维护索引，升主时交换 `shard->tenants` 就把索引一起带过去，升主耗时仍只和 shard 数有关，不用重建。move-drain 同理。
- 快照恢复经过 `emplace`，恢复完索引就是完整的。

### 不在本次范围

- 租户配额淘汰（`EvictTenantMemoryForQuota`）仍按 map 顺序遍历整个租户。它只在配置了租户配额时运行；它的删除经过 `ObjectMap`，索引保持一致。
- NoF / DFS 淘汰、unmount 时的 `ClearStaleHandlesInShard`、`RunProtectionStatsStep` 的抽样都不变，它们需要的是全部对象。

## 放弃的方案

- **把 metadata 拆成 memory meta 和 ssd meta 两张表。** 淘汰的收益和索引一样，但：
  - 查询时 SSD-only 和不存在的 key 要查两张表，而查询是 master 最主要的负载；
  - size、lease、pin、group、ttl、租户配额等是整个对象的属性，拆开后放哪里、怎么保持一致都要重新设计；
  - 约 30 处 `EraseMetadata` 和大量 `find` 都要改，checkpoint 格式也会变。
- **侵入式双向链表。** 每个对象要两个指针（16 B），对齐空隙放不下；遍历也比 vector 更分散。
- **按 shard 而不是按租户建索引。** 淘汰按租户处理候选，需要 `TenantState`；生产只有一个租户，两者开销相同。按租户放，索引和 map 是同一个对象，移动、交换、销毁时天然一致。

## 正确性保障

- **编译期**：底层 map 和 `ObjectMetadata::AddReplicas` 都是私有的，绕过索引的删除和添加副本无法编译。
- **自检**：`ObjectMap::MemoryIndexConsistent()` 检查不变式 1–3，测试在每个场景后调用。
- **单元测试**：
  - 写入、淘汰（变成 SSD-only）、删除、提升到内存（`PromotionAllocStart`）后，索引和全表扫描的结果一致；
  - 已有的淘汰测试（按 lease 从旧到新、每个 shard 按比例、soft pin、配额、退避等）不改动，全部通过，即淘汰的对象和顺序不变；
  - standby 回放、合并、升主之后，新 leader 的索引一致，并且能正常淘汰。

## 验证计划

在测试主机上用同一份 bench 源码，分别编进基线版本和本方案：

- **bench**：`mooncake-store/benchmarks/mem_evict_scan_bench.cpp`，进程内构造 `MasterService`，按生产参数（水位 0.8 / 0.7，单租户，`enable_offload`）运行：
  - 用 `NotifyOffloadSuccess` 注册 1.2 亿个只有 SSD 副本的 key；
  - 挂 8 个各 384 GiB 的内存 segment（只占地址空间），以 218 KiB 的对象写满到高水位，再按每秒 6500 次持续写入，使内存层保持约 1200 万个对象并不断触发淘汰；每个 segment 一个模拟 mc-client 的 offload 线程，写入的对象都会得到 SSD 副本，和生产一样；
  - 同时按生产速率调用 `BatchGetReplicaList`（250 次/s）和 `BatchExistKey`（190 次/s），每次 256 个 key，一半是内存对象，一半是 SSD-only 对象，记录每次调用的耗时；
  - 和生产的 master 一样使用 jemalloc（`LD_PRELOAD`）。
- **对比指标**：
  - 每轮淘汰耗时，和 `scanned` / `candidates`；
  - 淘汰期间和其余时间的查询延迟分布（p50 / p99 / max，以及超过 10 ms、50 ms 的比例）；
  - master 进程 RSS。
- 两个版本交替各跑两次（base、new、base、new），每次测量 20 分钟。

## 实测结果

2026-11-24，128 核测试主机，对比基线版本与本方案，参数如“验证计划”。每次运行：1.2 亿个 SSD-only key 加约 1170 万个内存对象，共 1.317 亿个 key；测量 20 分钟，淘汰 6 轮，每轮淘汰 148 万个对象、释放 330 GB。

| 指标 | base（b1 / b2） | new（n1 / n2 / n3） |
| --- | --- | --- |
| 每轮淘汰耗时 | 3.6–4.9 s，中位数 4.3 / 4.1 s | 1.5–3.1 s，中位数 1.9 / 2.9 / 2.5 s |
| 每轮访问的对象 | 1.317 亿（整个 map） | 1183 万（`scanned`），`index_dropped=0` |
| 每轮超过 50 ms 的查询 | 120 / 93 次 | 0 / 3 / 0 次 |
| 每轮超过 100 ms 的查询 | 26 / 26 次 | 0 |
| 查询最长耗时 | 373 / 324 ms | 50 / 61 / 55 ms |
| 全程查询 p99.9 | 57.6 / 50.7 ms | 28.8 / 30.8 / 30.7 ms |
| 每轮读线程累计多等待（超过 5 ms 的部分） | 25.4 / 23.3 s | 8.0 / 10.1 / 10.2 s |
| 进程 RSS | 117.1 GiB | 117.1–117.3 GiB |
| 写满内存层（1170 万次 put） | 16.4 / 16.0 s | 16.5 / 16.2 / 16.0 s |

- 淘汰之外的时间，两者的查询延迟相同（p99 约 4–5 ms）。
- base 每轮约 4.2 s、64 批，折算每批持锁约 65 ms。new 用 bpftrace 测了每个 shard 的 `EvictMemoryFromShard`：p50 21 ms（快的轮次）或 40 ms（慢的轮次）。
- new 的轮次耗时分成 1.5–2 s 和 2.3–3 s 两组。慢的一组里同一轮所有 shard 一起从 21 ms 变成 40 ms，批与批之间的空档不变（合计 34–105 ms），所以是主机负载造成的（同时运行着单元测试和他人的进程），不是代码路径不同。即便如此，查询仍然很少超过 50 ms。
- 内存：索引约 1183 万 × 8 B ≈ 95 MB，在 RSS 的噪声范围内；`ObjectMetadata` 仍是 352 B（clang 布局导出确认）。
