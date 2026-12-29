---
orphan: true
---

# Mooncake 2.0 local engine 设计

2026-11-13 · 设计说明 · 总体设计见 [architecture.md](architecture.md)

## 1 目标与边界

local engine 是 mooncake client 里**可插拔的本机 KV 存储**（总体设计 6.1、6.2）：

- **负责**：按 key 持久化 value；空间分配、索引、淘汰；重启后恢复自己的数据；淘汰前通知调用方。
- **不负责**：网络（远端读由 real client 接收后调用本机 engine）；和 master 交互（由 real client 的适配层负责）；路由（不读 vnode_table，`meta` 原样保存）。
- **目标**：接口小到 bucket 文件、内存模拟、Redis、LevelDB 都能实现；改淘汰算法只改 engine，不影响适配层。

第一版的实现：**bucket 文件后端**（prod 在用，从 dev 上的 `BucketStorageBackend` 拷贝后改造，代码组织见总体设计第 12 节）和**内存实现**（新增，用于测试和验证接口是否足够通用）。

## 2 现状

| 现在 | 位置 | 2.0 归属 |
| --- | --- | --- |
| `StorageBackendInterface`（`BatchOffload`、`BatchLoad`、`BatchLoadWithCallback`、`IsExist`、`ScanMeta`、`EvictAboveDiskWatermark`、`RemoveAll` 等） | `include/storage_backend.h` | 收敛成 local engine 接口（第 3 节） |
| `BucketStorageBackend`：bucket 写入、`.bucket`/`.meta` 文件、key 索引、FIFO/LRU 淘汰、rescan 游标、淘汰闲置时间统计 | `storage_backend.h/cpp` | local engine 的 bucket 实现，内部逻辑基本保留 |
| `FileStorage`：注册本地盘、心跳、领取 offload 任务、从内存 segment 拷贝到暂存缓冲区、调用 `BatchOffload`、通知 master、淘汰通知、rescan 上报、触发水位淘汰 | `file_storage.h/cpp` | real client 的适配层（见 real-client.md） |
| `StorageBackendAdaptor`（file-per-key）、`OffsetAllocatorStorageBackend`、`NvmeKvStorageBackend`、`DistributedStorageBackend`（DFS） | `storage_backend.h/cpp`、`nvme_kv_*` | 不移植，见第 8 节第 1 条 |

**现有接口和目标的差距**：

1. **适配层依赖 bucket 实现的细节**：`FileStorage` 通过 `dynamic_pointer_cast<BucketStorageBackend>` 调用 `AllocateOffloadingBuckets`、`UngroupedOffloadingObjectKeys`（把凑不满一个 bucket 的尾部 key 推迟到下次）、`ClearUngroupedOffloadingObjects`、`BatchQuery`、`SetSsdMetric`；rescan 也按"是不是 bucket 后端"走不同分支。
2. **通知 master 的回调嵌在写入里**：`BatchOffload` 先提交本地索引，再同步调用 `complete_handler`（适配层在里面调 `NotifyOffloadSuccess`），失败则回滚本地提交。
3. **淘汰由两处触发**：写入时空间不够，`BatchOffload` 内部淘汰；适配层心跳线程定期调用 `EvictAboveDiskWatermark`。两处都传入 `eviction_handler`。
4. **没有 `meta` 和淘汰类别**：盘上只记 key 和位置（`StorageObjectMetadata`：bucket_id、offset、key_size、data_size）。
5. **接口暴露了实现细节**：`StorageObjectMetadata` 里的 bucket_id、offset 会经 `ScanMeta` 和 `complete_handler` 交给适配层（master 只用 size 和 transport_endpoint，不用位置）。

**必须保留的语义**（来自现有实现和线上事故）：

- **写**：本地提交成功、能读到之后才通知 master；通知失败就删除本地数据。这样 master 只会把读路由到真的存在的数据。
- **淘汰**：先同步通知 master、master 停止路由读请求之后，key 才变成不可读、文件才删除；通知失败就恢复，下一轮再淘汰。否则 master 继续把读请求路由过来，会出现大量 NOT_FOUND（避免 SSD 孤儿与 NOT_FOUND 淘汰风暴拖慢 prefill）。

## 3 接口

代码：`mooncake-store-v2/include/mooncake_v2/local_engine/local_engine.h`（命名空间 `mooncake::v2::local_engine`），协程适配在同目录的 `local_engine_coro.h`。

### 3.0 异步模型

- **全异步，engine 自己起线程**：`Submit*` 只把请求放进 IO 线程的收件箱、立刻返回，可以在任意线程、任意多个线程同时调用；状态处理、IO 的提交与收割、完成回调都在 engine 的 IO 线程上进行，重的数据处理在 worker 线程上，回收在回收线程上（3.3）。调用方不驱动任何东西。
- **回调在 IO 线程上执行，不能阻塞**：回调里可以再提交请求。要做重活的调用方在回调里把工作转交给自己的线程。`OnEvicting` 在回收线程上调用，同样必须立刻返回。
- **前台不阻塞**：IO 线程上不做同步 IO、同步 RPC、sleep，不持有长时间的锁。需要等待的步骤（磁盘 IO、等空间、淘汰通知）挂起，完成后由 IO 线程接着做。内核里不能直接下发的 IO 由 io_uring 的 io-wq 线程执行，数量有上限（4.3）。回收线程可以做长时间的 CPU 工作（排序、compaction），不影响前台。
- **对外是回调，对内可以是协程**：回调不依赖任何协程框架，以后 C ABI、Redis 等实现都容易对接；real client 用 `local_engine_coro.h` 把回调包成 `co_await`，协程在 engine 的 IO 线程上直接恢复，恢复后要做重活的，自己转回 real client 的 executor。
- `Open`/`Close` 不在热路径上，保持同步；`GetStats`/`GetBatchHint` 是快照，可在任意线程调用。

| 接口 | 说明 |
| --- | --- |
| `Open(Options, EvictionListener*)` / `Close()` | 打开时恢复已有数据，然后启动 IO 线程和回收线程。`Close` 停止这两个线程，让所有未完成的请求以 `UNAVAILABLE_IN_CURRENT_STATUS` 结束（回调在 `Close` 返回前、在调用 `Close` 的线程上执行），之后到达的淘汰回答被忽略；不能在回调里调用 |
| `SubmitPut(items, priority, PutDone)` | `priority` 是这次写盘的优先级（3.4）。`PutItem` = key、value（多段 `Slice` 拼接，回调前必须有效）、`meta`（不透明，≤ `kMaxMetaBytes` = 64 B）、`ttl`。逐 key 返回结果，OK 表示已持久化且可读。不同 put 之间不保证完成顺序；同一 key 多次写入时最后提交的生效（3.1） |
| `SubmitGet(items, priority, GetItemDone, GetDone)` | `priority` 同上。读到调用方给的缓冲区，缓冲区不小于 value；每个 key 完成时回调一次（可以乱序），回调带出 value 在缓冲区里的位置，全部结束后回调 `GetDone`。缓冲区对齐、且不小于 `ReadCapacity(value 大小)` 时，engine 把 value 所在的对齐块整段直接读进去，value 在其中某个偏移处，完全不拷贝；这是远程读的用法（real client 的中转缓冲区，RDMA 时按位置和长度发送）。缓冲区对齐但只有 value 大小时，value 放在开头，最后不满一块的部分经暂存块拷贝；不对齐时整段经暂存区拷贝（worker 上） |
| `SubmitDelete(keys, DeleteDone)` | 不存在的 key 也返回 OK；不触发淘汰通知 |
| `SubmitScan(ScanSink, ScanDone)` | 列出当前全部 key，分批交给 sink，每项含 key、meta、size、ttl、保护期结束时间、最近访问时间。sink 在 engine 的线程上调用、立刻返回，拿到一个 `ScanNext`：调用方处理完这一批（例如 master 收下）后在任意线程调用 `next(true)` 才给下一批，`next(false)` 停止；engine 在两批之间预读，有上限。扫描开始后才写成的 key 不保证列出（它们的 put 自己会上报）；扫描期间被淘汰的 key，要么在它的 `OnEvicting` 之前列出，要么不列出；`Close` 让未结束的扫描以 `UNAVAILABLE_IN_CURRENT_STATUS` 结束 |
| `SubmitClear(ClearDone)` | 清空全部数据，含永久数据 |
| `GetStats()` / `GetBatchHint()` | 容量、已用、对象数、永久数据量，磁盘队列的指标（3.4）；建议的批大小 |
| `EvictionListener::OnEvicting(items, EvictDone)` | 淘汰前在回收线程上调用，立刻返回；调用方通知 master 后（任意线程）调用 `done`。OK 才真正淘汰，其他错误码则保留、稍后重试。等待回答期间读写照常进行。只要 master 不会再把读路由到这些副本就回答 OK：master 收下了通知，或者 master 没有这个 key（它丢了元数据、key 已删、副本已撤销），或者 key 的 vnode 已经不归它管；只有不知道结果时才回答错误，即连不上 master 或超时。把"没有这个 key"回答成错误，engine 会一直保留这些没人能找到的 key 并反复询问，1.x 在 master 丢元数据后就出现过这种淘汰风暴 |
| `EvictionListener::OnEvictingGroups(items, group_sizes, min_idle, EvictGroupsDone)` | 2026-11-24 新增（跨层淘汰感知，见 real-client.md 6.4）。同 `OnEvicting`，只是 items 按组排列，`group_sizes` 依次是每组的条数；一组是实现的一个淘汰单位（bucket 实现里是一个 bucket），要么整组淘汰，要么整组留下。知道 engine 看不到的访问的 listener（master 知道内存命中）可以留下这样的组：组里有一条在不到 `min_idle` 之前被访问过。回答 OK 时一并给出留下的组和各自的闲置时长，留下的组一条也不淘汰。`min_idle` 为 0 表示一组也不能留。默认实现调 `OnEvicting`、一组也不留，所以不关心这件事的 listener 不用改 |
| `CreateLocalEngine(type)` | 按类型创建实现：`"memory"`、`"bucket"` |

**最近访问时间与淘汰闲置时间**：`ObjectInfo` 带 `last_access`（最近一次读，没读过则是写入时间；重启后恢复出来、还没读过的为 `min()`，表示未知）和 `read_since_write`。淘汰通知里的每个 key 都带这两项，所以 1.x 同名指标的"淘汰闲置时间"由**收到通知的适配层**统计：master 回答 OK、淘汰真正发生后，用 `eviction_idle.h` 里的 `EvictionIdleSummary` 累加，导出直方图、最大最小值、"从未读过"和"无访问记录"计数。engine 不依赖指标库。

**淘汰顺序 `eviction_order`**：`kFifo`（默认，按写入顺序）或 `kLru`（按最近访问）。按块淘汰的实现对块排序：bucket 的最近访问是其中任一 value 的最近一次读写。real client 的参数是 `--local_engine_eviction_order`，取 `lru`（默认，和 prod 的 1.x 一样）或 `fifo`，其他值启动失败；启动日志 `real client: local engine at ...` 带出实际的淘汰顺序（2026-11-23 改，原来 real client 固定用 engine 的默认 FIFO）。

**FIFO 和按 bucket 的 LRU 的取舍**（2026-11-17 的分析，当时 real client 定为 FIFO；2026-11-23 real client 改为默认 LRU）：
- **FIFO 保证最短停留时间**：每个 value 至少留"容量 ÷ 写入速率"这么久（prod 约 10 小时以上），和读的情况无关。
- **按 bucket 做 LRU 保证不了停留时间**：一个 bucket 平均约 280 个 value，其中任一个被读到，整个 bucket 就挪到表尾，排在它前面、还没被读过的 bucket 就更快轮到淘汰。最坏情况下，给 3.2 万个 bucket 各读一个 value（约 13 GB），就能把约 4 TB 的数据全部重排，写入后还没被读过的数据下一轮就可能被淘汰。prod 每天从 SSD 读出的字节数和写入的差不多，10 小时内大部分 bucket 都会被读到，LRU 的顺序基本只反映"最近有没有读到其中任一个 value"。
- **FIFO 放弃的只是很旧的热数据**：L3 是兜底，prod 的命中占比最高不到一半，而且命中的数据越旧占比越低，写入超过 10 小时还被读的更少。要留住这部分数据，靠按 value 判断的方式（下一阶段：淘汰时把仍热的 value 搬到新 bucket），不靠按 bucket 的 LRU。
- **和 1.x 的差别**：生产 1.x 部署常配置 `MOONCAKE_OFFLOAD_BUCKET_EVICTION_POLICY=lru`，代码默认是 fifo。2.0 的 real client 现在默认也是 LRU，升级不改变淘汰顺序；要按 FIFO，启动参数加 `--local_engine_eviction_order=fifo`。

**淘汰水位 `high_watermark` / `low_watermark`**：已用字节超过 `capacity_bytes × high_watermark` 时开始淘汰，一直淘汰到 `capacity_bytes × low_watermark` 为止（`disk_bytes_limit` 同样按这两个水位）。默认 0.9 / 0.8。real client 的参数是 `--local_engine_high_watermark` 和 `--local_engine_low_watermark`（2026-11-23 加，原来 real client 固定用默认值），要求 0 < low ≤ high ≤ 1，否则启动失败；启动日志 `real client: local engine at ...` 带出实际的水位。
- **低水位决定平均占用**：占用在两个水位之间来回，平均约是两者的中点。默认 0.9 / 0.8 平均约 0.85，一轮淘汰掉容量的 10%（prod 4 TiB 一轮约 400 GiB）。
- **和 1.x 的差别**：1.x 的水位也是 0.9 / 0.8，但 `PrepareEviction` 一轮最多淘汰 1000 个 bucket（约 114 GiB，4 TiB 的 2.8%），实际只降到约 0.87，占用在 0.87–0.90 之间，平均约 0.885（典型生产集群观测值）。2.0 要得到同样的占用，把低水位设到 0.87 左右：平均多留约 4% 的数据，每轮淘汰也更小。低水位等于高水位时每次只淘汰刚好够的 bucket。

**盘上空间上限 `disk_bytes_limit`**：限制 `Stats::disk_bytes`（engine 在介质上实际占用的字节，含对齐补齐、meta、trailer 和被覆盖还没回收的旧值），0 表示不限。淘汰按同样的水位把它和 `used_bytes` 一起压在上限以下；写入放不下时先淘汰。对应 1.x 的 `max_physical_bytes`，但不用扫目录：1.x 按对象记账，对象删掉就减，而 bucket 文件要等对象全没了才删，计数比实际占用小（上游 #3220/#3221），只能扫目录按 `st_blocks` 对齐 kubelet；2.0 按文件记账，文件写成时加整个文件大小、unlink 时才减，文件先 `fallocate` 到最终大小、对齐写一次写完，目录里也没有别的文件，计数就是 kubelet 看到的占用。文件 unlink 后仍有读在途时块要等 fd 关闭才释放，这段很短，不单独计。设为目录真实配额减去余量。

**保护期 `ttl`**（`Ttl` = 毫秒）：不是过期时间，到期也不会被删除。

| 取值 | 语义 |
| --- | --- |
| `kTtlAuto`（0） | 由 engine 的淘汰策略决定 |
| 有限值 | 写入后这段时间内不淘汰。写入没有空间、又没有别的数据可淘汰时例外，按淘汰顺序（LRU 或 FIFO）淘汰，不按保护期另排；按水位的主动淘汰不动受保护的数据 |
| `kTtlForever` | 永不淘汰，只能删除；总量受 `Options::forever_bytes_limit` 限制，超出时 `SubmitPut` 返回 `NO_AVAILABLE_HANDLE` |

### 3.1 所有实现必须遵守的约定

| 约定 | 说明 |
| --- | --- |
| 不返回错误数据 | key 不存在返回 `OBJECT_NOT_FOUND`；不能把别的 key 的数据或半写入的数据交给调用方 |
| Put 即可读 | put 对某个 key 报告 OK 后，之后提交的 get 一定能读到（直到被删除或淘汰） |
| 覆盖写 | 同一 key 再次 put 覆盖旧值、meta 和 ttl（保护期从这次写入重新计算）；读到的要么是旧值要么是新值 |
| 同 key 后提交者胜出 | 不同 put 之间不保证完成顺序。同一 key 的 put、delete、clear 无论哪个先完成，最终生效的都是最后提交的那次（按提交时分配的序号判断）：先提交、后完成的 put 不会覆盖之后的 put，也不会让之后 delete 或 clear 掉的 key 复活（这时它仍报告 OK） |
| 淘汰先通知 | engine 主动淘汰的 key，必须先经 `OnEvicting` 得到 OK 的回答，之后才不可读；delete 和 clear 不触发通知 |
| 通知期间不阻塞读写 | 回答可能要等一次 master RPC，等待发生在回收线程上。等待期间 get、delete 和不缺空间的 put 照常处理；只有需要这块空间的 put 排队等待 |
| `kTtlForever` 不淘汰 | 只能被 `SubmitDelete`/`SubmitClear` 删除；总量受 `forever_bytes_limit` 限制 |
| 保护期 | 有限 ttl 的数据在保护期内只在没有别的数据可淘汰时才淘汰 |
| 线程模型 | `Submit*` 可在任意线程调用，立刻返回，不在里面执行回调；回调在 engine 的 IO 线程上执行，回调里可以再提交请求；`OnEvicting` 在 engine 的线程上调用；engine 的线程数固定（bucket 实现：IO、worker、回收，另有 io_uring 的 io-wq 内核线程，有上限）；`Close` 之后不再回调，之后的 `Submit*` 立刻以 `UNAVAILABLE_IN_CURRENT_STATUS` 失败 |
| 重启恢复 | `Open` 后 `SubmitScan` 能列出重启前已经 Put 成功、未被删除或淘汰的 key |

### 3.2 和现有接口的对应

| 现有 | local engine |
| --- | --- |
| `BatchOffload` + `complete_handler` | `SubmitPut`；返回后由适配层通知 master，通知失败时适配层调用 delete |
| `BatchOffload` / `EvictAboveDiskWatermark` 的 `eviction_handler` | `EvictionListener::OnEvicting`（Open 时注册一次） |
| `EvictAboveDiskWatermark`（适配层心跳触发） | engine 在 put 完成后按水位淘汰，水位在 `Options` 里配置（real client 的 `--local_engine_high_watermark` / `--local_engine_low_watermark`） |
| `BatchLoad` / `BatchLoadWithCallback` | `SubmitGet`（逐 key 完成回调，支持流水线远程读） |
| `ScanMeta` + `ResetScanIterator` | `SubmitScan` |
| `IsExist` | 去掉。需要时用 `SubmitGet`，或由适配层自己维护 |
| `IsEnableOffloading` / `KEYS_ULTRA_LIMIT` | `SubmitPut` 返回错误码；容量用 `GetStats` |
| `AllocateOffloadingBuckets`、`UngroupedOffloadingObjectKeys` | 去掉。适配层按 `GetBatchHint` 攒批，推迟尾部的逻辑留在适配层 |
| `RemoveAll` | `SubmitClear` |
| `SetSsdMetric` | `Options` 里传入指标对象 |

### 3.3 线程与共享状态

**engine 自己起线程**：`Open` 时创建 1 个 IO 线程、`Options::worker_threads` 个 worker 线程（默认 4）和 1 个回收线程，`Close` 时停止并等它们退出。接口只剩 `Submit*` 和回调，调用方不用驱动任何东西；以后要扩成多个 IO 线程，也只是 engine 内部的事，接口不变。曾经让调用方驱动 `Poll`，理由是回调在调用方的事件循环里执行，省一次线程切换，并由调用方决定忙轮询和绑核；一次 eventfd 唤醒只要几微秒，相对毫秒级的读延迟可以忽略，忙轮询和绑核以后需要时放进 `Options`，所以不值得为此让接口变复杂。

**为什么要单独的回收线程**：以后回收不再是整个 bucket 删除，bucket 里还在保护期内的 kv 要保留下来，需要遍历、比较、读出、重写（类似 LevelDB 的 compaction）。这类长任务不能和前台放在一个线程里，也不能和 worker 共用队列，否则 put 的组装会排到它后面。

**回收线程和 worker 是同一种线程**：都只执行 IO 线程投过来的任务，不保存任何状态，结果投回 IO 线程的收件箱。区别只在队列：put 相关的短任务投给 worker（默认 4 个），回收任务投给回收线程（1 个）。淘汰的决策（水位、挑选哪些 bucket）在 IO 线程上做，它本来就拥有索引和记账，不需要另一个线程维护一份 bucket 表的镜像，也不需要两边同步用量。

| 线程 | 做什么 |
| --- | --- |
| IO 线程（1 个） | 元数据的唯一 owner：索引、bucket 的运行时状态、fd 缓存、空间预留和记账、淘汰顺序。处理所有请求的状态部分：查改索引、规划 bucket、分配 bucket id、预留空间；按水位或写入缺空间挑选要淘汰的 bucket，提交或放弃淘汰；提交和收割前台 IO（读、写、bucket 文件的 unlink 和 close）；执行所有回调 |
| worker 线程（默认 4 个） | 短任务：组装 bucket（拷贝不对齐的 value、算 value crc、编码 meta 区和 trailer）；`verify_reads` 时读后的 crc 校验；`dest` 不对齐时的整段拷贝；`Open` 时读 meta 区并校验 crc |
| 回收线程（1 个） | 长任务，带自己的 io_uring（不阻塞地并发读）：淘汰通知（读要淘汰的 bucket 的 meta 区，生成 `ObjectInfo`，调用 `OnEvicting`）；扫描（按批向 IO 线程要 bucket，流水地读 meta 区、分批交给 sink）；以后的 compaction（IO 线程交给它一个 bucket 的存活 key 和位置，它读出、写新 bucket，结果交回 IO 线程，IO 线程只改仍指向旧 bucket 的 key） |

**put 的流程**：IO 线程上只做按 bucket 计的事和最后的装载，按 key 计的准备都在别处。
1. 调用方线程（`SubmitPut` 里）：校验、去重、按 ttl 和上限分成 bucket，算出每个 bucket 的文件大小和暂存区大小。不碰 engine 状态。
2. IO 线程：按到达顺序给这些 bucket 分配 id（决定"后提交者胜出"）、预留空间（按新值的全部大小，不逐 key 查被覆盖的旧值；永久数据例外，它的上限是硬的、量也小）。空间不够就当场淘汰，put 排队等回答（先预留再组装，缺空间时不占组装缓冲区）。
3. worker：生成 meta 记录、拷贝不对齐的 value、算 crc、编码 meta 区和 trailer、算每个 key 的哈希。
4. IO 线程：提交 openat、fallocate、writev、fdatasync、trailer（写入带 `IOSQE_ASYNC`，在 io-wq 上执行）。每个 bucket 几个提交，每秒几千个，不值得为它另起带 ring 的线程。
5. IO 线程装载：写完后 bucket 立刻记账，它的 key 进入装载队列，每轮最多 256 个（`kInstallKeysPerRound`），用 worker 算好的哈希插入索引，插不完下一轮继续，中间照常处理读写。被覆盖的旧值此时才退回预留。一个 bucket 的 key 全部装完，put 才回调 OK；装载中的 bucket 不会被淘汰，也不会因为被覆盖写清空而提前删除。
6. 删除和 Clear 挡住在途 put：按 put id 记下（`deleted_before_`、`cleared_before_`），比它早提交的 put 装载时跳过这些 key；没有更早的在途 put 后按顺序丢掉记录。原来按 key 计数的 `planned_keys_`、`writing_keys_` 两张表去掉了。
- get 和 delete 的 key 哈希在 `Submit*` 里、调用方线程上算好，IO 线程查索引时不再算。
- 索引的 key 仍在 IO 线程上拷贝分配：glibc 的内存只回到分配它的线程的 arena，索引条目要随写入和淘汰不停替换，必须都在 IO 线程上分配和释放（见下）。
- 索引条目只存位置、大小、value crc、ttl 和保护期结束时间，不存 `meta`：扫描和淘汰通知都从盘上的 meta 区读。原来条目里留着一份没人读的 `meta`（`std::string`），去掉后每个 key 少 32 B（本机 200 万个 key 实测），16M 个 key 约省 0.5 GiB。

**worker 和回收线程的规则**：只访问交给它的数据，以及调用方的 value 和 `dest`（回调前都有效）；结果只经 IO 线程的收件箱回来，不直接回调。

**索引只归 IO 线程所有**，读路径不加锁。索引也只在 IO 线程上**分配**：`Open` 的恢复在 IO 线程上做（调用方等它完成），worker 只读 meta 区、校验 crc，解码出 key 和建索引都回到 IO 线程。glibc 里线程释放的内存只给分配它的那个 arena 复用；索引若在别的线程上建、之后由 IO 线程随写入和淘汰整体换掉，旧内存回不到 IO 线程手里，常驻内存会涨到接近两倍（prod 规模实测 1 GB/s 写 60 s 从 7.0 涨到 8.7 GiB，修正后不涨）。

- **Clear 的方案（还没用到，暂不实现）**：现在的 `HandleClear` 在 IO 线程上一次清空索引、逐个删除 bucket。要用时改成 O(1)：索引整体 `swap` 到待释放区，新索引立刻为空（分片后逐片扩容，代价小，不必预留）；待释放区像清理淘汰残留的 key 一样每轮释放一批（必须在 IO 线程上释放，见上面的 arena）；全部 bucket 标记删除，unlink 分批排队；在途的 put 仍由 `cleared_before_` 挡住。
- **淘汰流程**：IO 线程上不做按 key 计的工作，读请求最多被一次淘汰耽误几微秒。
  1. IO 线程按水位（每轮处理 put 之后检查）或写入缺空间挑出 bucket（存活 key 累计到 1024 个为止），标成淘汰中，每个 bucket 交给回收线程的只有路径、trailer 和槽位状态（每个 key 16 字节：是否存活、最近访问、写后读过没有）。不查索引，不拷 key。
  2. 回收线程经自己的 ring 异步 openat、read 这些 bucket 的 meta 区（同时在途），校验 crc，只为存活的槽位生成 `ObjectInfo`（meta 里记的是写入时的全部 key，被覆盖写或删除的不报），调用 `OnEvicting`；回答（任意线程）连同这批 key 投回 IO 线程。没有 listener 时也读，key 列表用来清理。meta 读不出来（文件损坏）就不通知，这个 bucket 照样淘汰，计一次 `read_errors`，它的 key 只能在访问时清理。
  3. 回答 OK：IO 线程按 bucket 扣掉存活字节数和 key 数，unlink、close，工作量和 key 数无关。索引里指向它的条目成为过期条目：查到就当作不存在并删掉，此外每轮最多删 128 个加上本轮装载 key 数的两倍（`kPurgeKeysPerRound`），排在请求之后，空闲时一轮接一轮删完。淘汰掉多少 key 就装进多少，所以清理能力至少是淘汰速度的两倍；固定每轮 128 个时，4 KiB value、每秒淘汰约 30 万个 key 的情况下 60 s 积压了 900 万条，索引超过预留的桶数后整表扩容，一轮卡了 1.7 s。`Stats::stale_keys` 是还没删的条目数，`object_count` 不含它们。
  4. 回答不是 OK：取消淘汰中标记，在等这块空间的那个 bucket 失败。之后一段时间不发起任何淘汰（100 ms 起，连续失败时翻倍，最长 5 s，`kEvictBackoffFirst`/`kEvictBackoffLast`），期间需要空间的 put 直接返回空间不足；等待结束后自动再试，成功一次就恢复正常。这样适配层对连不上的 master 立刻失败时，engine 不会空转着反复读 meta、反复调用 `OnEvicting`。同一时刻只有一次淘汰。
- **按组通知，让 listener 留下最近访问过的 bucket**（2026-11-24 新增，跨层淘汰感知；为什么问 master、master 怎么判断，见 real-client.md 6.4）：
- **范围**：只在 `kLru` 下按组通知（`OnEvictingGroups`），一个有存活 key 的 bucket 一组；`kFifo` 仍调 `OnEvicting`。
  - **期望闲置时长 D**（2026-11-24 改为按这一波的边界取 B，原来取紧挨着本轮的下一个 bucket）：第 1 步取够 bucket 之后，接着往后走，把可以淘汰的 bucket 的存活字节和文件大小继续往上累加，累加到这一波的目标（已用和盘上字节降到低水位）为止。也就是：假如这一波不分轮、一次删完，会停在哪里。停下之后的第一个可淘汰 bucket 就是这一波的边界 B。B 在第 m 分钟时，D = 现在 − 第 m+1 分钟的起点，用的是 engine 自己的时钟。每一轮都按当时的顺序重新算。
- **含义**：留下一个 bucket 的条件是：按真实的跨层 LRU，这一波删完之后它还在。真实访问比 B 新的留下，挪到 B 之后，这一波内不会再被问到；真实访问比 B 旧的现在就删，因为留下只是把它挪到这一波的删除区域里的另一个位置，这一波后面还会再问一次、再删掉。原来取下一个 bucket 时，这种先留后删的 bucket 会多一轮通知，还会让留下的字节变多、更早触发兜底。
- **这一波进行中 B 的变化**：删掉的 bucket 让前沿前进、要删的字节同步变少，边界大致不动，这一波快结束时 B 就是紧挨着本轮的下一个。留下的 bucket 不减少已用字节，又挪出了删除区域，所以边界会往新的方向移一点：按真实 LRU，有 bucket 留下，就要往更新的地方多删一些。
- **上限**：本轮之后最多看 `kBoundaryLookahead` = 1024 个节点（可淘汰和不可淘汰的都算，约 0.1–0.2 ms）。走到上限或链表末尾还没到边界，就用走过的最远一个可淘汰 bucket 作为 B，D 偏大、留得偏松，计一次 `evict_boundary_short`。一波超过约 1000 个 bucket 时（大型集群一波约 1400–1700 个），这一波前面的几轮都属于这种情况；剩下要删的不到 1024 个时就是精确的边界。
  - **D 为 0 的情况**（一个也不留）：
    - 淘汰是为了在等空间的写入（`for_put`）：留下会让 put 失败或者再等一轮；
    - 本轮之后找不到可淘汰的 bucket（上限以内都不可淘汰，或者本轮已经取到了链表末尾）；
    - B 落在当前这一分钟；
    - 兜底已触发（见下）。
  - **留下的 bucket**（第 3 步）：取消淘汰中标记，key 留在索引里。最近访问改为现在 − listener 给的闲置时长（只往新的方向改），按这个时间挪到淘汰顺序里那一分钟的末尾（`MoveTo`，O(1)），也就排到了 B 之后；访问时间数组同时更新，下次写进访问时间文件。淘汰一定向前推进：一个 bucket 每留下一次，都要有一次 engine 没看到、且比当时的 B 新的访问。
  - **兜底**（2026-11-24 改）：一波开始时记下这一波要删的字节（已用和盘上字节超出低水位的部分，取较大的）。这一波留下的 value 字节达到它的 2 倍（`kKeptPerWave`），并且不少于容量的 1%（`kUnconditionalFloor`）时，这一波剩下的淘汰都按 D = 0，计一次 `evict_unconditional_waves`。2 倍意味着前沿上最多约三分之二的 bucket 可以留下，这一波的通知、读 meta 和 master 查询最多是平时的 3 倍。原来的条件是"留下的超过淘汰的，且不少于容量的 1%"：B 取边界之后，留下的都是这一波本来就不该删的 bucket，在 SSD 读很少、本地顺序接近 FIFO 的场景里（跨层命中为主正是这种场景），留下的比删掉的多是正常的。测试环境里，最近访问过的 bucket 占 46–60%，按原来的条件几乎每一波都触发兜底，只留下了约 15%。兜底针对的仍是"处处都是访问"：时钟回拨、热数据比盘还大等，避免一直留着、淘汰推不动。新的一波重新开始计算。
- **代价**：IO 线程上每轮最多多看 1024 个节点，约 0.1–0.2 ms，prod 每个 client 约每秒一轮；每留下一个 bucket 是一次 `MoveTo` 加一次访问数组写；留下的 bucket 下次还要再读一次 meta、再通知一次，次数受"每次留下对应一次新访问"和兜底的限制。
- **指标**：`evict_kept_buckets`、`evict_kept_bytes`（留下的 bucket 数和它们的 value 字节）、`evict_unconditional_waves`、`evict_boundary_short`（走不到边界、用最远一个代替的轮次）、`evict_kept_reads`、`evict_kept_first_reads`（见下），real client 导出为 `mooncake_local_engine_evict_kept_buckets_total` 等。两个 gauge：
    - `evict_front_age_s`：紧挨着本轮的下一个可淘汰 bucket 所在分钟的结束距现在的秒数，即盘现在能留多久；`kFifo` 下按写入时间同样计算；还没找到过时为 -1。导出为 `mooncake_local_engine_evict_front_age_seconds`。
    - `evict_min_idle_s`：本轮发给 listener 的 D，导出为 `mooncake_local_engine_evict_min_idle_seconds`。走到边界时，前沿 − D 就是这一波剩下要删的那段顺序跨了多久；没走到边界时只是 1024 个 bucket 的跨度。值为 0 的原因见上面"D 为 0 的情况"，兜底能从 `evict_unconditional_waves` 看出来，等空间的写入不单独计数。15 s 抓一次时，它可能在 D 和 0 之间跳。
  - **留下之后的读**（2026-11-25 加）：`evict_kept_reads` 是被留下过的 bucket 之后读出的 value 次数，`evict_kept_first_reads` 是其中每次留下之后每个 value 的第一次读，导出为 `mooncake_local_engine_evict_kept_reads_total`、`_evict_kept_first_reads_total`。
    - 实现：`Bucket` 加一个 `kept`，`Slot` 加一个 `read_since_kept`，都放在原有的对齐空隙里，`Slot` 仍是 16 字节。`KeepBucket` 置 `kept`、把这个 bucket 的槽位全部标成没读过（最多 `bucket_max_keys` 个，IO 线程上）；读成功、槽位仍存活时计数，在 IO 线程的读完成路径上 O(1)。
    - 含义：不留下，这个 bucket 就被淘汰了，所以第一次读是"留下才命中"的读；它不等于避免的 miss，因为留下会让别的 bucket 更早被淘汰。promotion 的读也计入。不写访问文件，重启后要再被留下一次才重新计数。
- **索引的大小**（2026-11-18 改为分片）：索引是 4096 个 `std::unordered_map`，按 key 哈希值的高 12 位选分片（`local_engine/sharded_index.h`）。原来是一个 `unordered_map`，装满时一次把所有 key 重新散列，期间 IO 线程上的读写全都要等：自测环境里 real client 没有设置 `expected_keys`，索引从小表逐级翻倍，900 万到 1800 万个 key 时每次卡 1.4 到 3.7 s；单独测 1800 万个约 110 B 的 key，最长的一次插入 2.98 s。分片后每次只扩容一个分片，即 1/4096 的 key，同样测试最长的一次插入 1.6 ms，总插入时间多约 7%，内存不变。各分片不同时扩容，靠两处错开：一是起始大小在一倍的范围内错开（第 i 个是最小值的 2^(i/4096) 倍），翻倍后仍然错开，测试里任意 1% 的插入中最多 200 个分片扩容，起始大小相同时是 528 个；二是负载因子错开（0.92 到 1.0，按分片号的位反转取值）。原因是 `unordered_map` 会把桶数向上取到固定素数表里的值，一倍的范围内只有约 10 档，只错开起始大小的话约 400 个分片大小相同、同时扩容；负载因子在一档素数间隔（约 8%）内错开后，同样大小的分片扩容时的 key 数也各不相同。按一轮 IO（最多装 256 个 key）算，装到 1800 万个 key 时最长的一轮 3.0 ms（只错开起始大小时 4.4 ms，原来 2.9 s），没有超过 5 ms 的轮次；负载因子错开多用约 4% 的桶。`Open` 时按恢复出的 key 数和 `Options::expected_keys`（可选，real client 不设置）中较大者的 1.25 倍预留，每个分片至少 64 个，留出未清理的淘汰残留；重启时盘上已满的话一次到位，不再扩容。之后桶数只增不减：删除、淘汰和 clear 都不缩小（`unordered_map` 本身不缩，只在 `Open` 预留一次），所以不会反复扩缩；盘满之后写入和淘汰持平，key 数不再涨，也就不再扩容。代价：清空 1800 万个 key 的索引多花约 1.8 s（7.8 s，原来 6.0 s），只在关闭时发生。
- **同时在写的 bucket**：至少 4 个；bucket 小时（小 value）在途文件字节不超过 512 MB 就可以再加，最多 64 个。大 bucket 的行为不变；小 bucket 每个都要在 IO 线程上来回几轮，只允许 4 个在途时，4 KiB value 的写入只有 0.34 GiB/s。它们的组装、打开和 fsync 照常并行，body 写盘经磁盘队列，受 `kDiskWriteBytes` 限制（3.4）。
- **SQPOLL**：IO 线程的 ring 默认开 SQPOLL（`Options::sq_poll_idle_ms` = 1），由内核线程替它提交 IO，空闲 1 ms 后休眠。满载时提交约占 IO 线程 40%；开启后 4 KiB 读吞吐约翻倍，代价是请求不断时这个内核线程占满一个核，设为 0 关闭。
- **淘汰顺序**（`minute_order.h`，2026-11-24 改）：IO 线程上按分钟分桶的侵入式链表，所有改动都是 O(1)。
- **结构**：最近 30 天每分钟一个桶，组成一个环（43200 个哨兵，约 691 KB），每个桶是一条双向循环链表；比窗口更早的 bucket 放在环外一条 `before_` 链表里。每个 bucket 自带一个 32 字节的节点（前后指针、所属 bucket、所在分钟），不另外分配内存；摘下时只用自己的前后指针，不需要知道它在哪个桶。
- **排序键**：LRU 按 bucket 的最近访问，FIFO 按写入时间。同一分钟内按进入的先后：LRU 是写完或读完的先后；FIFO 按 bucket id，写完顺序乱了的几个从桶尾往前挪几步（同时在写的 bucket 最多 64 个）。
- **操作**：写成时放到写入时间所在的分钟；LRU 读完成时挪到当前分钟的末尾，已经在那里就不动；删除时摘掉；淘汰从 `before_` 开始，再从最老的非空桶往新取，前面的空桶由游标跳过。
- **窗口随时间前移**：每次操作先把滑出窗口的桶按分钟顺序整条接到 `before_` 末尾，所以 `before_` 始终有序，环上一个槽只会放一个分钟的 bucket。长时间没有操作时，最多处理 43200 个槽（约 50–100 µs）。时钟回拨不超过 30 天时窗口不动，新的放到最新的分钟；超过 30 天时把已有的全部接到 `before_`，从新时间重建窗口，顺序不变。
  - **按过去的时间修正**（`MoveTo`，跨层热度同步）：bucket 在别处被访问过（如内存命中），可以把它放到那次访问所在分钟的末尾，只往新的方向挪，O(1)。修正的时间早于 30 天就不动。由淘汰流程调用：listener 留下的 bucket 按它的真实访问放回（3.3 淘汰流程的"按组通知"）；测试另有入口 `RaiseAccessForTest`。
- **其他**：bucket 表是哈希表，读请求带着 bucket 指针（在途读计数保证它不被释放），读完成时不再查表。恢复时 `kLru` 的最近访问取访问时间文件里的值，文件里没有的取 bucket 里最晚的写入时间（4.4），`Open` 末尾按（时间，id）排一次序，依次放入。永久 bucket 不进淘汰顺序；保护期内的 bucket 留在里面，挑选时跳过；只在写入没有别的空间时，再走一遍连它们一起取，顺序同样是 LRU 或 FIFO，不另设按保护期排序的维度。保护期靠尽量不走到这一步来保证：容量和负载匹配时，LRU 或 FIFO 都能按量按期淘汰。
- **剩余空间**：`statvfs` 在 IO 线程上、每写一个 bucket 前调用一次（每秒几十次，约 1 µs）。
- **扫描**：IO 线程收到 `SubmitScan` 时只记下当前全部 bucket id（按 id 排序），之后回收线程每次要 64 个，IO 线程交出它们的路径、trailer 和槽位状态（跳过已删除和淘汰中的），每批几十微秒，和 key 个数无关。回收线程同时读最多 16 个 meta 区，读出的存活值攒够 1024 个交给 sink 一批；等 `next` 期间继续读，攒到 4 批为止，读完一批 bucket 之前就要下一批。和淘汰的先后：两者都在回收线程上，淘汰通知发出前，把扫描里还没交出的、属于这些 bucket 的值丢掉（在读的读完即丢），所以一个 key 不会在它的淘汰通知之后才被列出；适配层按收到的顺序把扫描结果和淘汰通知转给 master，master 就是先登记、后撤销。等 `next` 的扫描不挡淘汰通知。
- **io_uring**：IO 线程和回收线程各一个 ring，各自限制 io-wq 线程数（IO 线程 32，回收线程 8，4.3）。bucket 的写入（writev 和 trailer）带 `IOSQE_ASYNC`，总在 io-wq 线程上执行：直接写进 fallocate 出来的未写入 extent 时，ext4 可能在提交线程里等日志（开发机上实测 IO 线程因此单轮卡到 1 s），交给 io-wq 后 IO 线程不再陪着等；读仍在 IO 线程上直接提交（NVMe 每个硬件队列 1023 个槽位，不会因为槽位不够而阻塞）。回收线程的 openat 和 close 由它的 io-wq 线程执行，读走自己的 ring，和前台 IO 分开；以后 compaction 的读写也走这里。
- **Clear**：在 IO 线程上清空索引并删除文件；进行中的淘汰回答到来后，只取消淘汰中标记。
- **Close**：先停 IO 线程，再停回收线程和 worker（排队的任务执行完，结果留在收件箱里），然后收完在途的 IO，进行中的淘汰放弃，未完成的请求以 `UNAVAILABLE_IN_CURRENT_STATUS` 结束，它们的回调在 `Close` 的调用线程上执行。

**以后扩多个 IO 线程**：按 key 的哈希把索引分给各个 IO 线程，每个线程只管自己那部分 key，仍然不加锁；bucket 跨线程共享时用引用计数。到时再细化，接口不变。

**线程总数**：IO 1 + worker 4 + 回收 1，共 6 个，固定，不随负载增长；另有 io_uring 的 io-wq 内核线程，每个 ring 有上限。

**内存实现**：只起一个 IO 线程，拷贝和淘汰都在 IO 线程上做（值都在内存里，很便宜），对外行为和 bucket 实现一致。

### 3.4 磁盘队列与优先级

前台读、offload 写、promotion 读共用一块盘。不加控制时，请求一到就交给 io_uring，排队发生在内核和盘里，那里按到达顺序服务，一轮 offload 写就会拖慢前台读。bucket 实现在 IO 线程上加一个磁盘队列（`IoScheduler`，`src/local_engine/io_scheduler.h`），排队留在这里，顺序由我们定。

**为什么放在 IO 线程上**：所有数据读写都由 IO 线程交给它的 ring，它知道在途的全部 IO，而且是单线程，判断"现在能不能再发"没有竞争。调用方各自限流的话，A 不知道 B 手上还有没有高优先级的读，判断不准，每加一个调用方还要多管一处。调用方只标优先级。

**优先级**（`Priority`，3 级）：调用方决定每级用来做什么，real client 的用法：

| 优先级 | 请求 | 理由 |
| --- | --- | --- |
| `kP0` | 有人在等的读：dummy client 的 get、替别的机器做的远程读 | sglang 在等。1.x 协议分不出预取和同步读，合成一级 |
| `kP1` | offload 写 | 推迟期间 master 的内存副本一直被钉住（offload 期间引用计数不为 0），钉得越多越容易 put 失败 |
| `kP2` | promotion、以后的预热 hint、其他后台工作 | 推迟只少一次命中 |

**3 个队列、一个服务端**（2026-11-17 改）：盘只有一块，读和写共用 3 个队列（按优先级分，不按读写分）和一个在途额度。第一版读写各 3 个队列、各自限量，等于假装有两个独立的服务端，带来两个问题：系统虚拟时间说不通（写把读的标签抬高；一个时钟或两个时钟都不对），权重 16/4/1 只在同类之内起作用、读写之间的比例由两个上限常数决定。现在权重直接作用在前台读、offload 和 promotion 之间。

**调度：加权公平队列**：
- 每个队列有自己的虚拟时间：本队列上一个 IO 的 tag。系统虚拟时间 V 取所有排队 IO 里最小的 tag；没有排队的 IO 时保持不变。不变式：V 不超过任何排队 IO 的 tag，单调不减。
- 打标签：`tag = max(本队列虚拟时间, V) + 字节数 / 权重`。
- 下发：取 tag 最小的队首，额度放得下就发；放不下就等，后面的不能插队（读写都一样）。不加"tag ≤ V 才能下发"的条件。
- 效果：三个队列都有积压时按权重分盘的字节；只有一个队列有请求时它独占整块盘。空闲很久的队列回来时，标签从 V 起算，不会带着很小的旧标签连续独占盘。新来的前台读从 V（最小的排队标签）起算，排在后台积压前面；第一版的 V 取"已发出的最大 tag"，大写一发出 V 就被抬高，新来的读要排到后台积压后面。
- 标签用 128 位整数，按字节计，永不回绕，不需要归零。
- 权重 `Options::priority_weights`，默认 16 / 4 / 1：三级都积压时 P0 约 76%、P1 约 19%、P2 约 5%。按测试 NVMe 盘（写 6 到 7 GB/s）估算，P1 的一份约 1.2 GB/s，远高于 prod 每个 client 平均往 SSD 写的约 100 MB/s。

**控制下发总量是前提**：不限总量的话，IO 一到就进了 io_uring，队列一直是空的，没有东西可排。所有优先级、读和写共用一个在途额度，按 cost 计（2026-11-19 改，原来是 `kDiskBytes` = 16 MiB 和 `kDiskOps` = 128 个两个上限，见下面的"额度按 cost 计"）：一个 n 字节的 IO 的 cost 是 n + 170 KiB（`kIoCost`），在途 IO 的 cost 之和不超过 `Options::disk_inflight_cost`，默认 32 MiB，real client 的参数是 `--local_engine_inflight_cost_mb`。**超过额度的单个 IO 照样放行，不会卡死**：没有任何在途 IO 时，队首不管多大都放行，它单独在途。严格按 tag 顺序下发同时保证它不会被饿死：它是 tag 最小的队首时，后面的不插队，在途的完成后就轮到它；等待有上界，新来的 IO 的 tag 不小于 V 加它的长度，比它小的只有有限个。

**进了盘就一视同仁**（2026-11-17 改）：谁先下发由虚拟时间决定；下发以后，在途的 IO 不再分优先级、也不分读写，额度只看总量。所以不给哪一级预留额度：写的积压可以占满额度，新来的读排到队首后，等的只是某个在途 IO 完成腾出空间。在途总量小，在途的很快就完成，这个等待等得起。之前一版另给后台（P1、P2）设了 8 MiB 的上限、其余留给前台，等于在盘里也按优先级分，而且上限是按 测试主机 A 的盘定的字节数：盘慢时，8 MiB 要等的时间就长得多。已删除。

**额度按 cost 计**（2026-11-19 优化）：
- **原来的两个上限顾此失彼**：小 IO 要很多个同时在途才能把盘读满，受个数限制；大 IO 少数几个就够，受字节限制。两个上限取较小的那个，要照顾两头，中等大小的 IO 两个都碰不到，放进去的就太多。
- **实测**：O_DIRECT 随机读，8 线程 io_uring，看每种大小的 IO 要多少个同时在途，吞吐才到盘上限的 95%（N95）：

  | IO 大小 | 盘型 A（2× 企业级 NVMe，RAID0） | 盘型 B（2× 企业级 NVMe，RAID0） |
  | --- | --- | --- |
  | 4 KiB | 约 240 | 450 以上（512 个时还在涨，201 万 IOPS） |
  | 16 KiB | 约 230 | 约 500 |
  | 32 KiB | 约 153 | 约 220 |
  | 68 KiB | 150–175 | 约 130 |
  | 82.5 KiB（典型小 value） | — | 约 115 |
  | 256 KiB | 约 94 | 约 62 |
  | 410 KiB（典型大 value） | 约 70 | 约 49 |
  | 带宽上限 | 14.9 GB/s | 12.2 GB/s |

  用两个上限照顾两头：盘型 A 要设 240 个 + 26 MiB，32–68 KiB 的 IO 多放进 37–60%，p99 从 1–2 ms 涨到 3–6 ms；盘型 B 要设 450 个以上 + 约 20 MiB，32–68 KiB 多放进一倍以上。
- **按 cost 计**：每个 IO 的 cost 是字节数加一个固定部分 K，在途 cost 的总和不超过额度 C。同时在途的个数是 C / (n + K) = 1 / (1/(C/K) + n/C)，相当于个数上限 C/K 和字节上限 C 的倒数相加：小 IO 接近按个数限，大 IO 接近按字节限，中间平滑过渡，不会出现两个上限取小时的尖角。K 取 170 KiB 时，盘型 A 从 4 KiB 到 410 KiB、盘型 B 从 68 KiB 到 410 KiB（生产实际读的大小）的 N95 × (n + K) 都约等于同一个总额（盘型 A 约 41 MiB，盘型 B 约 28 MiB），误差在 ±10% 左右（盘型 A 的 32 KiB 是 +36%）。盘型 B 的 IOPS 比带宽高，更小的 IO 放进去的比它能用的少（偏保守，只少用 IOPS，不加延迟）；以后 value 小于 32 KiB 时要在这种盘上重新拟合 K。
- **默认 32 MiB**：两种盘上各种大小的在途个数都不少于原来的 128 个 / 16 MiB（4 KiB 188 个，82.5 KiB 129 个，410 KiB 56 个，1 MiB 写块 27 个）；代价是盘型 B 上 410 KiB 的读略过拐点（49 个），p99 约从 3 ms 升到 4.6 ms。28 MiB 正好在盘型 B 大 value 的拐点上，但 68–82 KiB 的在途少约 10%。上线以盘型 B 为主。
- **标签还按字节**：虚拟时间仍按字节打标签，各优先级按字节分盘的比例和原来一样；cost 只决定能不能下发。
- **参考了内核 blk-iocost**：它的 cost 也是"每个 IO 的固定部分 + 按页的部分"，读写、顺序随机分开定系数；但它限的是速率（每秒能花多少 cost），并用延迟目标自动调速率。这里限的是在途量，一个完成才放下一个，不靠自动调整也稳定；按延迟自动调额度不做。
- **待做**：写的 cost 还没单独测，先用同一个公式（offload 按 1 MiB 切块，一块 cost 约 1.17 MiB）。

**写切块**（2026-11-17，推翻 11-16 的"写不切块"）：一个 bucket 的 body 切成不超过 `kWriteChunkBytes` = 1 MiB 的块（块越小，一个写占的额度越少，读等它的时间也越短），每块单独打标签、占额度，同一个文件的块按顺序排队（同一队列先到先出，所以按顺序下发）；所有块写完再 fsync、再写 trailer，恢复时的规则不变。不切块时一个 bucket（prod 平均约 116 MiB、最大 256 MiB）超过额度，只能在没有任何在途 IO 时单独下发，期间读全部排在它后面。11-16 的 fio 实测（测试主机 A，md RAID0，内核 6.8；随机读 420 KB、每秒 2000 次，同时顺序写）也说明影响读的是在途写的总量：

| 写的方式 | 写的在途量 | 写吞吐 | 读 p50 | 读 p99 | 读 p99.9 |
| --- | --- | --- | --- | --- | --- |
| 不写 | 0 | – | 0.32 ms | 0.41 ms | 0.43 ms |
| 116 MiB × 1 | 116 MiB | 4.4 GB/s | 0.40 | 0.74 | 0.89 |
| 116 MiB × 4 | 464 MiB | 7.5 GB/s | 0.53 | 1.84 | 2.44 |
| 4 MiB × 4 | 16 MiB | 7.2 GB/s | 0.43 | 0.82 | 0.96 |
| 1 MiB × 16 | 16 MiB | 7.9 GB/s | 0.46 | 0.83 | 0.96 |

**实测**（NVMe RAID0 测试机，`store_v2_local_engine_bench` 的 evict 阶段：64 GiB 容量，写入不限速、一直触发淘汰，同时 4 批、每批 4 个读，每轮前空闲 60 s，各两轮）：

| 方案 | 前台读 | 读 p50 | 读 p99 | 读 p99.9 | 读 max | 写 |
| --- | --- | --- | --- | --- | --- | --- |
| 改前：不排队 | 2.83 / 2.94 GiB/s | 0.94 ms | 6.3 / 6.0 ms | 20 / 9.7 ms | 127 / 115 ms | 2.5 GiB/s |
| 第一版：读写各自限量，不切块 | 4.2 / 4.3 GiB/s | 0.66–0.68 ms | 1.91 / 1.95 ms | 2.2 / 2.7 ms | 5.5 / 3.7 ms | 2.0–2.1 GiB/s |
| 共用 16/32/64 MiB，不切块 | 0.06–0.07 GiB/s | 50 ms | 111–135 ms | 140–181 ms | 140–183 ms | 2.1–2.3 GiB/s |
| 共用 32 MiB，切 4 MiB | 2.43 / 2.36 GiB/s | 1.4 ms | 3.3 / 3.6 ms | 4.1 / 5.4 ms | 6.3 / 7.2 ms | 2.8–2.9 GiB/s |
| 共用 16 MiB，切 1 MiB | 4.58 / 4.83 GiB/s | 0.72–0.76 ms | 1.67 / 1.58 ms | 2.3 / 2.2 ms | 6.2 / 4.3 ms | 2.4–2.5 GiB/s |
| **共用 32 MiB，切 4 MiB，后台 ≤ 8 MiB（采用）** | **7.01 / 7.04 GiB/s** | **0.50 ms** | **0.98 / 0.95 ms** | **1.7 / 1.6 ms** | **4.4 / 3.9 ms** | **2.6–2.7 GiB/s** |
| 共用 32 MiB，切 1 MiB，后台 ≤ 4 MiB | 6.93 / 6.79 GiB/s | 0.50 ms | 0.99 / 1.00 ms | 1.7 / 1.8 ms | 4.0 / 3.8 ms | 2.7–3.2 GiB/s |

- 不切块时共用额度完全不可用：一个 bucket 单独在途时读全部等它，读掉到 0.07 GiB/s。
- 切块但不限后台：写的积压占满 32 MiB，读每次都要等其中一部分写完，比第一版还差。
- 加上后台上限后，读比第一版高约 65%、p99 减半，写也比第一版高约 25%：读写不再各被一个常数卡住，盘用得更满。
- 只读（13.7–13.8 GiB/s）和写入限速时各方案一样，没有竞争时不损失。
- 1 MiB 块加 4 MiB 后台上限和 4 MiB 块加 8 MiB 差别在噪声内，取块数少的那个（每个 bucket 的提交次数少 4 倍）。

上表"采用"的那一行是当时的方案；后台上限随后去掉（"进了盘就一视同仁"）。**去掉后台上限后的实测**（2026-11-17，同一个测试，另加 write+read 阶段：先写 32 GiB，再 64 个读并发只读 15 s；各两轮）：

| 方案 | 只写 | 只读 | evict 前台读 | 读 p50 | 读 p99 | 读 p99.9 | 读 max | evict 写 |
| --- | --- | --- | --- | --- | --- | --- | --- | --- |
| 之前：32 MiB，后台 ≤ 8 MiB，切 4 MiB | 2.26 / 1.50 GiB/s | 13.79 / 13.83 GiB/s | 7.00 / 6.95 GiB/s | 0.50 ms | 0.97 / 0.98 ms | 1.5 / 1.6 ms | 6.0 / 3.6 ms | 2.5 / 2.9 GiB/s |
| 总额度 32 MiB，切 1 MiB | 2.66 / 2.72 | 13.83 / 13.83 | 4.69 / 4.75 | 0.72 ms | 1.61 / 1.66 ms | 2.2 / 2.3 ms | 5.9 / 4.4 ms | 2.6 / 3.0 |
| **总额度 16 MiB，切 1 MiB（采用）** | **2.53 / 2.15** | **13.71 / 13.71** | **4.68 / 4.68** | **0.74 ms** | **1.64 / 1.59 ms** | **2.3 / 2.2 ms** | **6.1 / 4.2 ms** | **2.6 / 2.7** |
| 总额度 8 MiB，切 1 MiB | 2.32 / 2.58 | 13.48 / 13.44 | 4.67 / 4.71 | 0.74 ms | 1.66 / 1.59 ms | 2.4 / 2.2 ms | 4.4 / 4.6 ms | 2.5 / 3.0 |
| 总额度 4 MiB，切 1 MiB | 2.41 / 2.46 | 11.30 / 11.32 | 4.83 / 4.57 | 0.71–0.74 ms | 1.57 / 1.73 ms | 2.3 / 2.3 ms | 4.2 / 5.1 ms | 2.9 / 3.1 |

- **8 到 32 MiB，evict 时的前台读一样**（约 4.7 GiB/s，p99 约 1.6 ms）：额度在这个范围里都"等得起"，结果由"读要等一个在途 IO 完成"决定，不由额度大小决定。
- **额度太小喂不饱盘**：4 MiB 时只读掉到 11.3 GiB/s，8 MiB 少 2%，16 MiB 和 32 MiB 只差 1%。取 16 MiB：只读基本不损失，在途量又小一半，盘慢时读等的也少一半。
- **代价**：写一直积压的最坏情况下，前台读从 7.0 降到 4.7 GiB/s，p99 从 0.97 升到 1.6 ms，因为读不再有预留的额度。测试里前台读只有 16 个在途、读完才补，自己积压不起来，权重 16 用不满。仍比不排队好得多（2.9 GiB/s、p99 6 ms）。prod 每个 client 平均往盘上写约 100 MB/s，写很少一直积压；只读和写入限速时没有区别。

**待定**：
- 给写的长度乘一个代价系数：写比读贵，还会触发盘内 GC。
- 生产 NVMe 盘（如盘型 B）与单测盘性能不同，额度要在测试环境再验证；盘慢时 16 MiB 的在途要等得更久，到时看 `queue_wait` 和 `disk_read_service`。（已在生产规格空闲机上实测，见上面的"额度按 cost 计"。）
- **自测环境的第一次观察**（2026-11-17，sglang 回放，Grafana Mooncake Client 看板「本地 SSD：磁盘队列」一行）：P1 每秒写约 200 MiB（每个 IO 约 1 MiB）时，P0 读平均排队 5.6–7.7 ms、p99 35–46 ms，而盘读一次平均只要 0.9 ms、p99 4.4 ms，前台读慢在排队，不在盘；P1 平均排队约 46–50 ms。原因还没查。
- **耗时直方图的分桶**：原来只到 50 ms，P1 一半以上的排队超过 50 ms，p99 只能显示成 50 ms 的直线；改为到 5 s（`DurationHistogram::kBoundsUs`，16 个桶），所有 local engine 的耗时直方图（`io_round_us`、`get_queue_wait_us`、`disk_queue_wait_us`、`disk_read_service_us`）一起改。

**不经过队列的 IO**：openat、fallocate、fsync、close 这类元数据操作不占额度；回收线程自己的 ring（淘汰通知读 meta 区、扫描，最多 16 个读在途）也不经过队列，只读元数据、单次很小，先当作固定的后台负载；测 rescan 时看前台读延迟有没有被拉高，再决定要不要让它向 IO 线程申请额度。worker 不提交 IO（只有 `Open` 恢复时直接读 meta 区，那时还没开始服务）。

**指标**（`Stats`）：每级的排队 IO 数和字节数、已发出的 IO 数和字节数、排队时间直方图；在途的读写个数和字节数；读的服务时间（发出到完成）直方图。压满时 P0 的延迟应当主要是服务时间，积压出现在 P1、P2。

**内存实现**：没有盘，忽略优先级。

## 4 bucket 实现的内部设计

数据结构和算法参考 1.x 的 `BucketStorageBackend`，执行流程按第 3.0 节的异步模型重写。

### 4.1 盘上格式

**单文件 bucket**：每个 bucket 一个文件 `<bucket_id 十六进制 16 位>.bkt`，不再有单独的 `.meta` 文件。

```
| obj0（4K 对齐，补齐到 4K） | obj1 | ... | meta 区（4K 对齐） | trailer（最后 4 KiB） |
```

- **对象**：value 原样存放，起始偏移是介质 direct IO 对齐单位（`statx` 实测，512 B 扇区盘上为 512 B，4K 扇区盘上为 4 KiB）的整数倍，长度补齐到这个单位。prod 的 value 大小大多是 512 B 的整数倍（4 种里 3 种），所以基本不补；之前写死 4 KiB 时，每个 419,840 B 的 value 要补 2,048 B。恢复时不检查 value 偏移的对齐，读的时候总是取它周围的对齐块。meta 区和 trailer 仍按 4 KiB 对齐。
- **meta 区**：每个对象一条记录，小端编码：`key_len(u32) meta_len(u32) offset(u64) size(u64) value_crc(u32) reserved(u32) ttl_ms(i64，-1 表示永久) write_time_ms(i64，unix 毫秒)`，后跟 key 和 meta 字节。
- **trailer**：`magic(u64) version(u32) entry_count(u32) bucket_id(u64) meta_offset(u64) meta_len(u64) meta_crc(u32) trailer_crc(u32)`，其余补零。
- **校验**：对象 value、meta 区、trailer 各自带 crc32c。value crc 写入时算一次，读时默认不校验（`verify_reads`，4.3）；trailer 在其余部分落盘之后才写（4.2），所以 trailer 完整就说明整个 bucket 完整。

### 4.2 写入

1. 组装 bucket，尽量不拷贝：value 是一段起点按对齐单位对齐的调用方内存时，**整段直接从调用方内存写**，长度向上取整到对齐单位，最后不满一块的部分连同内存里紧跟着的几百字节一起写下去。这些字节一定和 value 的最后一个字节在同一页里（value 起点对齐，对齐单位整除页大小），所以一定可读；它们只是填充，读的时候永远不会返回。其他 value（起点不对齐或由多段内存拼成）整段拷进暂存缓冲区并补零，拷贝在 worker 线程上。value crc 在这一步按 value 的真实长度算。meta 区和 trailer 放在暂存缓冲区里，value 和 meta 区之间不满 4 KiB 的空隙写零。暂存缓冲区复用，不每次分配。
2. 经 io_uring 依次提交：`openat`（`O_CREAT | O_EXCL | O_DIRECT`）→ `fallocate` 预分配到最终大小 → 用 `writev` 写数据和 meta 区（每次最多 512 个 iovec，多次并发提交）→ `fdatasync` → 写 trailer。**先预分配再写**，避免 ext4 上越过文件末尾的 direct 写需要分配 extent、拿 inode 锁而退化。**先落盘再写 trailer**，掉电后 trailer 完整的 bucket 一定是完整的；每个 bucket 多一次 flush，按 prod 的写入速度每秒几十次，可以忽略。
3. 写完后提交本地索引，put 报告 OK，之后由适配层通知 master（第 2 节的写入顺序）。
4. trailer 之后不再 fsync：最后写的几个 bucket 掉电时可能丢失（恢复时按不完整删除），对 cache 可以接受。

一个 put 请求按 ttl 分组，每组写成一个或多个 bucket（单个 bucket 不超过 `bucket_max_bytes` / `bucket_max_keys`）；一个 bucket 要么整个写成功，要么整个失败。多个 bucket 可以同时在写，不同 put 之间不保证完成顺序（3.1）。

**bucket 的大小上限**（2026-11-23 改）：`bucket_max_bytes` 默认 128 MiB，`bucket_max_keys` 默认 250，是 1.x（256 MiB、500 个 key）的一半；real client 的参数是 `--local_engine_bucket_max_mb` 和 `--local_engine_bucket_max_keys`，都至少为 1。
- **为什么减半**：淘汰和 LRU 都以 bucket 为单位。bucket 小一半，一次读连带留住的 value 少一半，淘汰的步子也小一半。prod 的 value 平均约 214 KiB、最大约 410 KiB，先到的是 key 数上限：原来一个 bucket 约 465 个 value、97 MiB，减半后约 250 个、50 MiB，最大的 value 也只到约 100 MiB，不会碰到 128 MiB。
- **上限只管新写的 bucket**：盘上已有的 bucket 不重写，大小不变。读、恢复、淘汰都按文件自己的 trailer 和 meta 来，不依赖当前的上限，所以改上限（包括升级、回退）之后新旧 bucket 可以并存（单测 `BucketsOfOtherLimitsLiveTogether`）。旧的大 bucket 写得早，按 FIFO 或 LRU 都先轮到淘汰，容量周转一遍之后就只剩新大小的。并存期间一轮淘汰仍然按存活 key 累计到 1024 个为止，通知的大小不变。
- **代价**：文件数翻倍。prod 每个 client 从约 3.6 万个到约 7.2 万个，全部保持打开（fd 上限是 `RLIMIT_NOFILE` 的一半，prod 是 52 万）；每个 bucket 的内存开销和 key 数比可以忽略；启动时恢复要多打开一倍的文件（没有实测）。写入时每个 bucket 有固定的几轮 IO（建文件、写 meta 和 trailer），prod 的写入速率下每台每秒约 2 个 bucket，不构成负担。offload 一次 put 的 key 数取 `GetBatchHint().preferred_keys`，跟着上限变。

### 4.3 读取、淘汰和删除

- **读**：取 value 周围的对齐块：起点向前、终点向后各扩展到对齐单位的边界。三种情况：
  - 目标缓冲区对齐、且不小于对齐块的长度（`ReadCapacity`）：整段直接读进目标缓冲区，回调里给出 value 在其中的位置。远程读走这条路：读进 real client 的中转缓冲区，再按位置和长度 RDMA 给远端，CPU 不碰数据，多读的只有尾部不满一块的部分（512 B 单位下平均约 256 B）。
  - 目标缓冲区对齐但只有 value 大小（例如读回某个固定地址，real client 读进 sglang 的缓冲区）：value 放在缓冲区开头，整块的部分直接读，最后不满一块的部分读进复用的暂存块再拷过去，CPU 只碰尾部。两部分在盘上是连续的，用一次 `readv` 读（2026-11-19 优化）：原来是两个读，各占一份额度、各自排队，value 要等后完成的那个；盘型 A 上 82.5 KiB 的 value 在旧额度下每秒能读的个数因此少 24%，22 KiB 的少 39%（盘型 B 上少 17% 和 55%）。自测环境的回放里约 26% 的 value 走这条路。
  - 目标缓冲区不对齐（或 value 不在块边界上、缓冲区又不够长）：对齐块整段读进暂存缓冲区，再把 value 拷到目标缓冲区开头，拷贝在 worker 上。

  后两种留作接口的兜底。real client 不再用它们（2026-11-20）：读不进 sglang 内存的 value 读进 real client 自己注册的读暂存区，第一种情况，再由它的读 worker 拷过去（real-client.md 5.3）。这样读不占 engine 的 worker，不排在 bucket 组装后面，也不现场分配内存。

  然后校验 value crc（3 路交错计算，单核从计算瓶颈推到内存带宽上限）。校验不通过就丢弃这个 key，返回 `OBJECT_NOT_FOUND`，不交出错误数据。 **默认不校验 value crc**（`verify_reads = false`）：半写已由 trailer 的写入顺序排除，剩下的介质损坏由 NVMe 自身的 ECC 兜底；打开 `verify_reads` 后每次读都校验，坏的值返回 `OBJECT_NOT_FOUND` 并从索引删除，代价是 CPU 读一遍每个读出的值（单核约 12 GiB/s）。
- **注册固定缓冲区（`fixed_buffers`）**：direct IO 每次都要由内核逐页 pin 住用户内存再组 bio，这部分在 io_uring 提交时就地执行，原来占 IO 线程 CPU 的三成以上。调用方把读目标所在的大块内存（如 real client 远程读用的中转缓冲区；memory engine 的 segment 阶段 1 不注册，见 memory-engine.md 第 8 节第 4 条）放进 `Options::fixed_buffers`，`Open` 时注册到 io_uring（超过 1 GiB 自动切开），落在里面的读用 `read_fixed`，不再逐次 pin 页；读尾块用的 4 KiB 暂存块也是一个注册过的池子。例外是上面那种只有 value 大小、最后一块不满的目标：它用 `readv`，6.15 之前的内核没有注册缓冲区版的 readv（`IORING_OP_READV_FIXED`），所以即使落在注册的内存里也要逐次 pin 页；real client 里这种目标是 sglang 的缓冲区，本来就没注册，中转缓冲区的读是整段读，仍用 `read_fixed`。写不用：`write_fixed` 一次只能写一段内存，一个 bucket 会拆成上百个写，而 fallocate 出来的是未写入 extent，ext4 往里 direct 写要拿 inode 独占锁，并发写抢不到锁就被交给 io-wq，线程反而翻倍（测试主机 B 实测 99 → 243）。
- **io-wq 线程上限**：io_uring 对不能直接下发的操作（`openat`、`fallocate`、`fdatasync`、写进未写入 extent 的 direct 写）交给内核 io-wq 线程，默认上限很高。用 `io_uring_register_iowq_max_workers` 把每个池限制在 32 个（`kMaxIoWorkers`）。md RAID0 在 5.18 之前没有 NOWAIT，5.15 上每次读也会交给 io-wq，这时它同时限制了读的并发，需要在 5.15 上实测确认 32 是否够用。
- **盘满保护**：除了 `disk_bytes_limit`，每次写入前用 `statvfs` 看文件系统剩余空间，至少留 256 MB（`kMinFreeDiskBytes`，同 1.x）；不够就按差额淘汰自己的 bucket，淘汰完也不够（别的进程占满了）就拒绝写入，不白白淘汰。还没 fallocate 的写入和已删除但还没释放块的文件（unlink 或 close 未完成）都计入，避免重复计算或漏算。`fallocate` 返回 `ENOSPC`/`EDQUOT` 时这次 put 返回 `NO_AVAILABLE_HANDLE`。
- **对齐按实测**：`Open` 时用 `statx(STATX_DIOALIGN)` 查 direct IO 的内存和长度对齐（512 B 扇区 NVMe 上均为 512 B）。查不到时（6.1 之前的内核没有这个查询，prod 的 5.15 就是）实际读一次：在目录里写一个 8 KiB 的探测文件、落盘，再用 O_DIRECT 依次试 512 B、1、2、4 KiB，地址、偏移和长度都只按这个值对齐，第一个读成功的就是对齐单位，探测文件随即删掉；都失败才用 4 KiB（2026-11-20 加）。5.15 上原来查不到就用 4 KiB，而 prod 的 md 实际只要 512 B：GLM 的 value 大多是 512 B 而不是 4 KiB 的整数倍，按 4 KiB 时约一半的字节读不进 sglang 的内存、要拷贝，盘上每个 value 还多补约 2 KiB。按 4 KiB 写下的旧 bucket 偏移也是 512 B 的整数倍，改单位后照样能读。对齐单位经 `ZeroCopyAlignment()` 给调用方（和 `Stats::zero_copy_alignment` 相同，不用取快照），real client 据此决定直接读进目标还是读进它的读暂存区（real-client.md 5.3）。读的目标缓冲区和写的 value 满足内存对齐就零拷贝，否则经暂存区拷贝，拷贝的字节数计入 `Stats`。
- **读写全部 direct**，不经过 page cache；同一个文件不混用 buffered 和 direct。只给不支持 O_DIRECT 的测试环境（如 tmpfs）提供 `direct_io = false`。
- **淘汰以 bucket 为单位**：保护期已结束的 bucket 按淘汰顺序先淘汰（`kFifo` 按写入时间，同一分钟内按 bucket id；`kLru` 按 bucket 的最近访问；精度都是 1 分钟；重启后 `kLru` 的最近访问取访问时间文件里的值，文件里没有的取其中最晚的写入时间，见 4.4）；写入没有空间、又没有别的可淘汰时，再按同样的淘汰顺序淘汰受保护的 bucket；永久 bucket 不淘汰。通知 master 得到 OK 后，从索引删除这些 key，再删除文件。
- **删除和覆盖写**：只改内存索引；一个 bucket 里的 key 全部失效后删除文件。正在读的 bucket 文件被删除时，已打开的 fd 仍然可读，读完再关闭。
- **容量**：`capacity_bytes` 按 value 字节计算（和接口定义一致）；对齐补齐、meta、trailer 和被覆盖的旧值占用的盘上空间计入 `disk_bytes`，由 `disk_bytes_limit` 约束。淘汰一个 bucket 释放它整个文件；被覆盖的值在旧文件清空前不释放盘上空间，写入时按不释放计算。

### 4.4 恢复（`Open`，同步）

1. 列出目录下的 `.bkt` 文件，逐个读最后 4 KiB 的 trailer，校验 magic、版本、trailer crc、文件名与 bucket id 一致，再读 meta 区并校验 meta crc。任何一项不通过就删除这个文件（写到一半掉电的 bucket）。打不开文件或读出错（fd 用完、内存不足、IO 错误）不是坏 bucket：`Open` 直接失败并返回错误，不删除任何文件。先读完所有 trailer，按其中的 key 总数一次性预留索引，再逐个读 meta 区建索引。
2. 同一个 key 出现在多个 bucket 里时，**bucket id 大的胜出**（bucket id 单调递增，大的更新）。
3. 保护期按 `write_time + ttl` 恢复。
4. 打开时不读对象数据。value crc 只在打开 `verify_reads` 时于读时校验。
5. 单个 key 的删除不写回盘上，重启后会从 meta 区复活。对 cache 来说复活的数据仍然正确（bucket 写完后不再修改）；迁移后的 vnode 清理在 rescan 时由 master 按"不属于自己的 vnode"忽略。
6. `kLru` 下 bucket 的最近访问从**访问时间文件**恢复（2026-11-24 加，见下）；文件里没有的 bucket（上次写文件之后才写成的，或者两个文件都坏了、不存在），仍取其中最晚的写入时间。

**访问时间文件**（`access_file.h`，只在 `kLru` 下写）：重启前的读命中原来全部丢失，LRU 重启后退化成按写入时间排序；现在每分钟把每个可淘汰 bucket 的最近访问落一次盘。
- **文件**：数据目录下 `access.0` 和 `access.1` 两个普通文件，轮流写，每个都是完整快照：32 字节头（magic、版本、序号、条数、记录 crc、头 crc），后面每个 bucket 一条 12 字节的记录（bucket id、最近访问的秒数）。序号为奇数的写 `access.1`，偶数写 `access.0`。恢复时取两个文件里校验通过、序号最大的那个；写到一半崩溃的那个 crc 不过，自然用另一个，也就是上一份快照。bucket 文件的恢复只认 `ParseFileName` 能解析的名字，不会把它们当成 bucket。
- **内存里**：IO 线程维护一个紧凑数组，每个可淘汰的 bucket 一条记录，bucket 里记着自己记录的下标。进入淘汰顺序时追加，离开时把最后一条挪到它的位置，读命中时改它的秒数，都是 O(1)，每次读命中多一次写数组（实测 2–4 ns）。
- **写**：IO 线程每轮检查，距上次写满 `kAccessFileInterval`（60 秒）且数组有变化，就把整个数组（每条 16 字节，含对齐）拷贝一份交给回收线程，IO 线程只花一次拷贝（6 万个 bucket 约 0.05 ms，24 万个约 0.35 ms，按实测的拷贝速度折算）。回收线程经 io_uring 依次 open（截断）、一次 write、fdatasync、close，每次固定 4 个系统调用，和 bucket 数无关。写失败计数，下一分钟再写。`Close` 时再同步写一次，正常重启只丢最后一次读之后的零头，崩溃最多丢一分钟。
- **代价**：6 万个 bucket 的文件约 703 KB，每分钟写一次约 1 GB/天；24 万个约 2.8 MB，约 4 GB/天，相对每台约 8.6 TB/天的数据写入可以忽略。bucket 再做小，也只是文件变大，系统调用次数不变；这是没有用文件 atime 的原因（每个 bucket 一次 `utimensat`，文件越多越贵）。
- **精度**：秒，进淘汰顺序时按分钟分桶。`kFifo` 不写这个文件，读了也不用。
- **指标**：`mooncake_local_engine_access_file_writes_total`、`..._access_file_write_errors_total`，以及启动时从文件恢复了最近访问的 bucket 数 `..._access_file_recovered_buckets`。
- **模拟验证**（2026-11-24，`store_v2_local_engine_lru_sim`）：用模拟时钟按 prod 的 bucket 数跑 18 小时，SSD 保留约 6 小时，第 12 小时重启。每 40 个 bucket 各跟踪一个“每小时从 SSD 读一次”的、一个“只在内存命中、每 30 分钟用 `MoveTo` 补记访问”的、一个“从不访问”的。
  - 16 KB value（240 GiB，约 5.3 万个 bucket），各约 4000 个：有访问时间文件时，两类热 bucket 被淘汰 0 个；重启前删掉文件，重启后第一波就淘汰了 1470 个和 1397 个；FIFO 下三类都在约 6 小时淘汰。
  - 4 KB value（约 21 万个 bucket），有文件时同样是 0。
  - 模拟里的重启在同一进程内。几千万个 key 时，glibc 可能把旧 engine 释放掉的索引所在的 arena 交给新 engine 的线程，那个线程第一次分配内存时要整理全部空闲块：5600 万个 key 时第一次淘汰因此晚了约 13 秒，重启换成新进程（prod 的情形）就没有。

**fd 缓存**：bucket 文件的 fd 按 LRU 缓存，最多 `Options::max_open_files` 个（0 表示取 nofile 软上限的一半，同 1.x 的默认值）。容量足够时等于全部常开；超出时关掉最久没读过的，下次读到时经 io_uring 异步重新 open，同一文件同时等 open 的读只 open 一次。正在读的文件不关。`Open` 只给最新的 `max_open_files` 个 bucket 保留 fd，读 trailer 和 meta 时逐个开关，不再需要 nofile 大于 bucket 数。1.x 的缓存满了是随机换出（`unordered_map::begin()`），不是 LRU。

**部署前提**：md RAID0 + 5.15 内核不支持 NOWAIT，direct IO 仍会被内核交给 io-wq 线程。要真正减少线程，需要升级内核或不用 md（由 engine 管理多盘）。

## 5 内存实现

- 用于测试，以及验证接口是否足够通用；不用于生产。
- 所有状态只在它自己的 IO 线程上访问，不加锁；`Submit*` 只把请求放进一个加锁的收件箱并写 eventfd。淘汰回答也经收件箱回到 IO 线程，收件箱用 `weak_ptr` 共享，engine 销毁后到达的回答直接丢弃。
- 一个加锁的 `unordered_map`，加一条按写入顺序的淘汰队列（永久数据不入队）。淘汰时先按写入顺序取保护期已结束的数据；写入没有空间时，再按保护期结束时间取受保护的数据。容量和水位由 `Options` 配置。
- 时钟可以注入，测试用它推进时间验证保护期。
- 不持久化：重启后为空。
- 和 bucket 实现跑同一套一致性测试（第 6 节）。

## 6 实施步骤

按总体设计第 12 节全新开发：从 dev 拷贝需要的代码和测试到 2.0 目录，直接按新接口改造，不包装 1.x 的类。

| 步骤 | 内容 |
| --- | --- |
| 1 ✅ | 定义 `local_engine` 异步接口、协程适配和一致性测试套件；实现内存版，先让一致性测试跑通（已完成：25 个用例，重复 200 遍、ThreadSanitizer、AddressSanitizer + UBSan 下均通过） |
| 2 ✅ | `BucketLocalEngine`：参考 1.x `BucketStorageBackend` 的设计（先提交再通知、先通知再淘汰、按 bucket FIFO 淘汰、从 bucket 元数据恢复）按异步模型重写，没有直接拷贝代码。IO 全部经 io_uring 提交、在 `Poll` 里收割；淘汰用异步 `EvictionListener`；水位检查放在 put 完成之后。之后补上了 1.x 的三项：淘汰闲置时间统计（由适配层按通知里的 `last_access` 统计）、盘上空间上限（`disk_bytes_limit`）、LRU 淘汰顺序（已完成：共 73 个用例，重复 30 遍、TSan、ASan + UBSan 下均通过） |
| 3 ✅ | 第 4 节的单文件 bucket 格式：数据 + 尾部 meta + trailer、读写全部 direct、对象级 crc、预分配后再写、bucket id 大者胜出（和第 2 步一起实现） |
| 4 ✅ | 和 1.x 的 bucket 后端跑同样的负载，对比写入吞吐、读延迟和淘汰期间的读延迟。对比程序在 `mooncake-store-v2/bench/`。第一轮（2026-11-15，双盘 NVMe md RAID0，ext4，内核 6.8）2.0 落后：64 批在途随机读 3.7 vs 13.6 GiB/s，写入 1.95 vs 4.57 GiB/s。2.0 的 Poll 线程 CPU 打满（1.00 核），perf：crc32c 41%、中转缓冲区 memcpy 约 23%、每次读新分配缓冲区的缺页若干。待第 5 步后重测 |
| 5 ✅ | 单线程下的数据路径：读默认不校验 crc、直接读进目标缓冲区；写从调用方内存 writev、先 fdatasync 再写 trailer；crc 3 路交错；缓冲区复用；最多同时写 4 个 bucket；去掉"put 按序完成"。3.3 的多线程设计暂缓，单线程不够时再做。第二轮结果（2026-11-15，单个 Poll 线程）：64 批在途随机读 13.8 vs 1.x 13.6 GiB/s，p99 21 vs 28 ms，CPU 0.96 vs 1.95 核；写入 8.2 vs 3.5 GiB/s；淘汰期间读（写限速 1 GB/s）13.6 vs 13.4 GiB/s，p99 24 vs 46 ms，CPU 1.0 vs 3.6 核，线程峰值约 100 vs 8379（几乎都是 io_uring 的 io-wq 内核线程；2.0 读时只有 1 个，写入时的 openat、fallocate、fdatasync 总会交给 io-wq）|
| 6 ✅ | 读用注册固定缓冲区、写退回每个 bucket 一个 writev、io-wq 线程上限 32。第三轮结果（2026-11-15，单个 Poll 线程，和 1.x 对比）：64 批在途随机读 13.8 vs 13.6 GiB/s，p99 22.6 vs 28 ms，CPU 0.62 vs 1.95 核；写入 7.3 vs 3.5 GiB/s；写限速 1 GB/s 时淘汰期间读 13.7 vs 13.4 GiB/s，p99 29 vs 46 ms，CPU 0.68 vs 3.6 核；线程峰值 34 vs 8379（34 = Poll 线程 + bench 采样线程 + 至多 32 个 io-wq）。待做：5.15 内核上复测（测试机都是 6.8，prod 不能压测） |
| 7 ✅ | 收尾：delete 和 clear 也按"后提交者胜出"，在途或等空间的 put 稍后完成时不让已删除的 key 复活（两种实现都记墓碑：delete 只给还有未完成 put 的 key 记，put 全部结束后清掉；clear 记一条全局界线）；文档与实现对齐 |
| 8 ✅ | 大规模容量验证（2026-11-15）：1600 万个 key、3.2 万个 bucket（key 数、bucket 数和 key 格式同 prod，value 4 KiB）。2.0 vs 1.x：写入 50 vs 73 s；内存都是约 446 B/key；冷启动 `Open` 17.1 vs 20.6 s，热启动 16.7 vs 17.7 s（先前 24.8 s，改为预留索引、合并查找和插入、少拷一次 key 之后）；fd 32007 vs 5；从水位附近以 1 GB/s 持续写 60 s，单次 Poll 最长 9.2 ms（先前 12.7 ms，FIFO 淘汰改为按 id 顺序取够即停）。恢复时打不开文件不再当坏 bucket 删除 |
| 9 ✅ | 补齐 1.x：fd 改为 LRU 缓存（`max_open_files`）；文件系统剩余空间保护（`statvfs` + 256 MB 余量，`ENOSPC` 不再当作 IO 错误）；对齐要求按 `statx` 实测；`Stats` 增加在途 put、文件数、打开的 fd 数、剩余空间、零拷贝对齐、读写错误、坏值、淘汰次数和个数、被拒的淘汰、非对齐拷贝字节数 |
| 10 ✅ | 按 3.3 改线程模型：engine 自己起 IO 线程（接口去掉 `Poll`/`EventFd`）、4 个 worker（bucket 组装、读后校验和非对齐拷贝、`Open` 时并行读 meta）和回收线程（调用 `OnEvicting`；挑选和提交留在 IO 线程上，回收线程和 worker 一样不保存状态，LRU 用有序集合，不再每次排序）；索引只在 IO 线程上分配和修改。prod 规模单次 Poll 9.2 ms 的构成：收割 5.0、淘汰挑选 2.8、淘汰提交 4.2、写完插入 2.5、组装 2.0 ms（各自最长），组装已离开 IO 线程；挑选在 IO 线程上，FIFO 按 id 取够即停，LRU 走有序集合 |
| 11 ✅ | IO 线程上只做按 bucket 计的事（2026-11-16，测试主机 B，prod 规模，结果都是和第 10 步比）：淘汰交给回收线程的是 bucket 的文件、trailer 和槽位状态，不再给 key 列表，被淘汰的索引条目变成过期条目分批清理，bucket 不再保存 key 列表，16M key 的常驻内存从 7.07 降到 4.77 GiB；淘汰顺序改成侵入式双向链表，LRU 的读写淘汰都是 O(1)，1 GB/s 写入时读从 0.56–0.60 升到 0.85–0.87 GiB/s。扫描从回收线程流水地读 meta 区，每次 `next` 给一批，16M key 全量扫描约 2.1 s，IO 线程最长一轮不变。写入的规划移到调用方线程，组装和 key 哈希在 worker 上，装载每轮最多 256 个 key：写 16M key 从 57 s 降到 32 s。bucket 写入带 `IOSQE_ASYNC`，避免 ext4 在提交线程里等日志。IO 线程默认开 SQPOLL，同时在写的 bucket 按在途字节放宽到最多 64 个，清理过期条目跟上装载速度，`expected_keys` 在 `Open` 时预留索引：不限速写入时读保持 13 GiB/s、写 3.3 GiB/s，IO 线程忙 14–17%，最长一轮 3–5 ms（原来 40–88 ms）；4 KiB value 读写各 1.1 GiB/s。`Stats` 增加 IO 线程每轮耗时直方图（分收割、请求、清理、提交）和 get 排队等待直方图。淘汰被拒后退避（3.3 淘汰流程第 4 步），`OnEvicting` 的回答规则写进接口（第 3 节）；索引条目不再保存 `meta`，每个 key 少 32 B |
| 12 ✅ | 盘上 value 起点改按实测 direct IO 对齐单位（512 B）存放，不再写死 4 KiB；起点对齐的 value 整段直接写，尾部连同同一页里紧跟的字节一起写下，不再拷贝；读一律取 value 周围的对齐块，缓冲区够长时整段直接读入、回调给出 value 的位置（远程读的用法），接口增加 `ReadCapacity`。测试主机 B 上用 prod 的 value 大小对比（各两轮，改动前 → 改动后）：不限速写入 9.9–10.0 → 10.4–10.8 GiB/s；64 批在途随机读 13.9 → 13.9 GiB/s，p99 21.1–21.2 → 20.8–21.0 ms，CPU 1.29–1.30 → 1.30 核；写限速 1 GB/s 时淘汰期间读 13.8 → 13.8 GiB/s，p99 21.2 → 21.0–21.1 ms。读已经到盘的上限，原来的尾部拷贝很小，所以读的吞吐和 CPU 看不出变化；写入快约 5–8%，盘上每个 value 平均少占约 1.8 KB（约 0.7%） |

拷贝时对照第 2 节"必须保留的语义"逐条核对，并登记来源（`COPIED.md`）。

## 7 测试与验收

- **一致性测试**（`mooncake-store-v2/tests/local_engine_conformance_test.cpp`，每种实现都跑）：不返回错误数据；Put 即可读；覆盖写；`OnEvicting` 先于不可读；`OnEvicting` 返回错误时 key 仍可读、稍后重试；永久数据从不出现在 `OnEvicting` 里且受上限约束；保护期内只在没有别的数据可淘汰时才淘汰、到期后按普通顺序淘汰；`SubmitScan` 返回 meta 和 ttl、每次 `next` 才给下一批、`next(false)` 停止、`Close` 结束等 `next` 的扫描；同 key 后提交者胜出（含乱序完成）；Close 让在途请求失败、迟到的淘汰回答被忽略；多线程同时提交；回调在 engine 线程上、不在 `Submit*` 里执行；慢通知不阻塞读；通知期间重写的 key 不被误删；并发读写不超容量；最近访问时间随读写更新、淘汰通知带出闲置时间；`kLru` 淘汰最久未访问的、`kFifo` 不受读影响；重启后 `SubmitScan` 结果正确（bucket 实现）。
- **bucket 实现的测试**（`mooncake-store-v2/tests/bucket_local_engine_test.cpp`）：crc32c 与逐位参考实现在各分段边界一致；格式编解码、布局、文件名；按 ttl 和 key 数拆 bucket；恢复、id 大者胜出、清空的文件删除、半写文件丢弃；`verify_reads` 开关；从调用方内存多 iovec 写；注册固定缓冲区内外的读；盘上空间上限；淘汰通知只含存活的 key、过期条目分批清理、meta 读不出时照样淘汰；扫描期间淘汰的 key 不会在通知之后才被列出；大 bucket 分多轮装载、装载期间的 delete 胜出；SQPOLL 下正常工作；按 `expected_keys` 预留索引且不缩小；IO 线程每轮耗时和 get 排队统计；淘汰被拒后退避、不空转。1.x 的 `storage_backend` 单测不迁移：它们测的是 1.x 的接口（`BatchOffload`、`ScanMeta` 等），对应的语义已由一致性测试和上面这些覆盖。
- **当前状态**：共 115 个用例（1 个只对内存实现跳过），重复 30 遍、ThreadSanitizer、AddressSanitizer + UBSan 下均通过。
- **性能**：和 1.x 的 `BatchOffload`、`BatchLoad` 对比写入吞吐、读延迟和淘汰期间的读延迟，不低于 1.x。已在 测试主机 B（6.8 内核）达到，结果见第 6 节第 6 步；5.15 内核待测（第 8 节）。

## 8 待定问题

1. **其他后端怎么处理**：file-per-key、offset allocator、NVMe KV 都不移植到 2.0（prod 只用 bucket 后端）；DFS 已在 2.0 范围之外（总体设计第 2 节）。1.x 里的代码不在这里处理。
2. **部分成功**：bucket 实现里一个 bucket 全成功或全失败，同一个 bucket 里的 key 结果相同。接口保留逐 key 结果，给 Redis、LevelDB 这类实现用。
3. **`OnEvicting` 一直失败时**：只有连不上 master 才会持续失败（"没有这个 key / 不归它管"要回答 OK，见第 3 节接口表）。这时 engine 按退避停止淘汰（第 3.3 节淘汰流程第 4 步），空间满后 `SubmitPut` 返回空间不足，适配层停止 offload；不为了腾空间而跳过通知。master 都连不上时，新 offload 本来也注册不到 master，停掉的代价不大；不通知就淘汰虽然不会返回错误数据，但 master 会留着这些副本的记录，路由过来的读都会 miss，直到 master 恢复后纠正。
4. **`kMaxMetaBytes` 和 `forever_bytes_limit` 的取值**：分别为 64 B 和 1 MiB。meta 由适配层写入、engine 不解释，原来设想放 key 所属的 vnode（2 B），供 rescan 时 master 跳过不归自己的 key、vnode 迁走后清理旧数据；master 不感知多 master、老数据自然淘汰之后（2026-11-19，architecture.md 5.1、8.1）暂时不放，real client 现在也没有写；上限让 meta 区大小可预算，并挡住把大数据塞进 meta 的误用。永久数据只给很小的内部记录用（目前是 instance id），上限让误用 `kTtlForever` 时只是多出的 put 失败，不会占满盘、让所有写入失败。
5. **5.15 内核上的性能**【遗留】：prod 是 5.15 + md RAID0，不支持 NOWAIT，每次 direct 读也会交给 io-wq，`kMaxIoWorkers` = 32 同时限制了读的并发。测试机都是 6.8，prod 不能压测；找到 5.15 的机器后复测读吞吐和线程数，必要时调整上限。
6. **读的目标缓冲区最好对齐**：只有读对调用方内存有要求。`dest` 满足 O_DIRECT 的内存对齐（`Stats::zero_copy_alignment`，测试主机 B 上为 512 B）、并且不小于 `ReadCapacity` 时完全不拷贝；只有 value 大小时只拷尾部；不对齐时整段经暂存区拷贝（在 worker 上）。不对齐不影响正确性。写入：value 起点对齐时整段零拷贝，不对齐时拷贝这一个 value（在 worker 上），不影响同一 bucket 里的其他 value。
7. **写入的 crc 在 IO 线程上算**【已解决】：第 10、11 步把组装和 crc 移到了 worker 上，不限速写入时读保持 13 GiB/s、写 3.3 GiB/s，IO 线程忙 14–17%（第 6 节第 11 步）。
