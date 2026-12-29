---
orphan: true
---

# Mooncake 2.0 SSD 读合并设计

2026-12-09 · 相关模块见 [real-client.md](real-client.md)（3.3、5.3、5.4）、[local-engine.md](local-engine.md)（3.0、4.3）

当前已落地读方在途观测（`observe`）与读方整批合并（`on`，默认开启）；持有方暂不实现观测与合并。

## 1 背景与目标

### 1.1 与 1.x 的差异

1.x（`c52401a`）通过 `ReadSingleFlight`（key → `std::shared_future`）合并在途 SSD/DFS 读。2.0 不能照搬：

| 1.x | 2.0 | 设计约束 |
| --- | --- | --- |
| 阻塞线程等 `shared_future::get()` | 协程模型，IO 线程禁止阻塞（real-client.md 4.1） | 登记表改为协程挂起（`OneShot`） |
| 读入 staging，按 batch 释放 | 本机 SSD 直接读进 sglang 内存（或经读暂存区再拷）；远端 SSD 默认推送写入目标 | leader 返回后目标缓冲区即失效，交付需在返回前完成 |
| 单点合并 | 读方（`DataPath::Get`）与持有方（`RemoteReadService`）分离 | 两层独立观测与演进 |
| 源数据可能被改写 | sglang key 为内容哈希，值不变（master-router.md 3.2） | 失效作为兜底保障线性一致性 |

### 1.2 重复读来源与边界

- **来源**：同机多个 dummy client（如 MLA 下的多 TP rank）并发 prefetch 同一批前缀（读方合并）；多台读方并发读同一持有方的盘（当前实测重叠接近 0，暂不做持有方侧）。
- **目标**：同机同时在途、读同一批 key 的 SSD 读（本机盘、远端盘）只执行一次盘读与一次远端传输。
- **范围**：仅限 SSD 读（本机盘、远端盘），不合并内存副本读。
- **不做**：不缓存已读完结果；不改 dummy client / master / peer 协议与 local engine 接口；不合并直接 EC 解码读、`ec_round` 二次读、Backup Read 第二轮与 `batch_read_bucket_ranges`。

## 2 现状

- **读方**（`DataPath::Get`，`src/real_client/data_path.cpp`）：查副本列表 → `plan` 选副本（先内存后 SSD；本机盘进 `Transfers::disk_reads`，远端盘按持有方分组进 `remote_reads`）→ `read(t)` 并发执行本机盘读与各持有方 `ReadRemoteDisk` → 失败项走 Backup Read 或 EC 解码 → 统一判定并返回。
- **持有方**（`RemoteReadService`，`src/real_client/remote_read.cpp`）：推送按 16 key 或 8 MiB 分组，每组 `ReadKeys` 取 `StagingPool` 块读盘后 `RemoteTransfer` 写出并释放；拉取同样调用 `ReadKeys`，由 `pulls_` 持有至对端释放或 5 s 过期。

未开启合并时，N 个并发读者会触发 N 次盘读及（远端场景下）N 次网络推送。

## 3 总体方案

### 3.1 架构与粒度选择

```mermaid
flowchart LR
    subgraph R["读方 real client"]
        D["dummy A / B / C"] --> G["DataPath::Get<br/>读方整批合并（off / observe / on）"]
    end
    G --> LD[("本机盘")]
    G -- "推送 / 拉取" --> S
    O["其他读方"] -- "推送 / 拉取" --> S
    subgraph H["持有方 real client"]
        S["RemoteReadService::ReadKeys<br/>暂不合并"] --> HD[("持有方的盘")]
    end
```

- **读方（`--read_coalesce=off|observe|on`）**：落地**整批合并**。一次 `Get` 的本机盘读是一批，每个远端持有方组各是一批；同机并发读同一批时，仅 leader 读盘/发远端读，读完拷贝给各 waiter。
- **持有方（`RemoteReadService`）**：保持不变。前期实测表明开启读方合并后，单机并发推送已在读方消除，持有方并发重叠直接归零，因此当前未引入持有方侧开关与合并逻辑。

### 3.2 关键取舍

- **选整批不选按 key**：整批合并中每批要么整批为 leader、要么整批为 waiter，无需逐 key 发布、跨 key `Notifier` 或按 value 拆分中转段引用，实现简洁且实测覆盖了 `99.86%` 的按 key 重叠机会。
- **放在 real client，不放 local engine**：放在 engine 层无法省掉远端读的网络与持有方开销，且拷贝不应占用 engine IO 线程（local-engine.md 4.3）。

### 3.3 观测选型依据

在 2P2D 自测集群（`tp=2, dp=1`，连续运行约 7.7 h，总计 2.06 亿次 get、SSD 占 `33.16%` / `5,313 GiB`）前期摸底测得：

- **读方**：总 SSD 重叠率 **`30.55%`**（`ssd_local 26.88%`、`ssd_remote 31.72%`），其中整批重叠覆盖了按 key 重叠的 **`99.86%`**（差值仅占全部 SSD 读 `0.042%`）。
- **持有方**：总重叠率 **`18.40%`**，但仅被 1 个 prefill 读的节点（`18.393%`）与被 2 个 prefill 同时读的节点（`18.401%`）几乎无差，表明重叠几乎全来自单 prefill 内部并发 push；后续开启读方 `on` 后，持有方重叠率直接降至 **`0.000%`**。

据此确定仅落地**读方整批合并**（及读方 `observe`），持有方侧不加观测与合并代码。

### 3.4 观察模式（`observe`）

新增头文件 `src/real_client/read_observer.h`，不挂起、不改变任何读写路径，仅统计在途重叠：

```cpp
template <typename Key, typename Hash = std::hash<Key>>
class InflightSet {
   public:
    class Guard;  // 仅 leader 的 guard 析构/Release 时摘表；持 weak_ptr 防悬空
    std::pair<Guard, bool> Enter(Key key);
};
```

- **只登记 leader**：首个读者入表并在读完时摘除，后续到达的读者只计数不延长窗口，口径与真实 single-flight 窗口一致。
- **双表口径**：同时维护按 value（`ValueId{storage_key, size, remote}`）与按整批（`BatchId`，规范排序后的 `(storage_key, size)` 长度前缀编码 + `remote` 标志，兼容含 `'\0'` 的 `storage_key`）两张表，同时入表、同时释放。两表 leader 窗口独立，整批计数不是按 key 计数的严格数学上界。
- **窗口位置**：`plan` 结束、`read(t)` 前登记；本机盘在 `RunAll(moves)` 后释放，远端盘在该持有方 `ReadRemoteDisk` 结束后释放。跳过项按 `reason` 计入跳过指标。
- 仅在 `observe` 模式下建表；`off` 与 `on` 均不建表。

### 3.5 读方整批合并概要

`--read_coalesce=on` 时，读方在 `DataPath::Get` 中对本机盘批和各远端持有方组分别通过 `ReadFlights`（第 4 节）整批 `Acquire`；详情见第 5 节。

## 4 公共组件：`ReadFlights`

新增 `src/real_client/read_flights.h`，面向读方整批合并的协程 single-flight 登记表：

```cpp
template <typename Key, typename Value, typename Payload = std::monostate,
          typename Hash = std::hash<Key>>
class ReadFlights {
   public:
    class Ticket {  // move-only
       public:
        bool IsLeader() const;
        // Leader：摘表并取走所有已 join waiter 的 payload（此后不可撤回）。
        // 若无 waiter 则直接结束 flight，后续 Publish/Abandon 为空操作。
        std::vector<Payload> Retire();
        // Leader：唤醒所有 waiter；未 Retire 时先隐式摘表。
        void Publish(Value value);
        void Abandon();  // waiter 收到 std::nullopt，自行回退重读

        // Waiter：挂起等待结果，或主动撤离。
        async_simple::coro::Lazy<std::optional<Value>> Wait();
        // payload 未被 Retire 取走时立即摘除返回；已被取走则挂起至
        // leader Publish/Abandon，确保返回后 leader 不再写入调用方内存。
        async_simple::coro::Lazy<void> Leave();

        // 未发布 leader 析构自动 Abandon；未 Wait/Leave 的 waiter 析构记 DFATAL。
        ~Ticket();
    };

    // 加入在途批或成为新 leader，同时按 members 建 storage_key 反向索引。
    Ticket Acquire(const Key& key, Payload payload,
                   const std::vector<std::string_view>& members = {});
    bool has_indexed_members() const;  // 无锁快路径
    template <typename Fn>
    void DetachMembers(Fn&& for_each);  // 单锁整批摘除
    void Clear();
};
```

waiter 状态转换：

```mermaid
stateDiagram-v2
    [*] --> kJoined: Acquire 命中在途 flight
    kJoined --> kTaken: leader Retire 取走 payload
    kJoined --> kLeft: Leave，立即返回
    kJoined --> kDone: leader Publish / Abandon（未 Retire）
    kTaken --> kDone: leader Publish / Abandon
    kDone --> [*]: Wait 取走结果，或 Leave 清空
    kLeft --> [*]
    note right of kTaken
        leader 正在拷贝进 payload：
        Leave 必须等到 kDone 才返回
    end note
```

实现要点：

- **两级锁序与锁外唤醒**：`Table::mutex` 保护活跃表 `active` 与反向索引 `by_member`，每个 `Flight` 持独立 `Flight::mu`，严格遵守 `Table::mutex -> Flight::mu` 单向锁序；`ready.Set()` 始终在解锁后对拷出的 `shared_ptr<Waiter>` 执行。
- **异常安全**：`Acquire` 填充 `by_member` 途中若抛出异常，由 RAII rollback 自动回滚已插入项，避免残留悬垂 `Flight*`。
- **反向索引无锁快路径**：`Table::indexed_members` 为原子计数，写路径（`Put`）在无活跃索引时零锁开销；非空时通过 `DetachMembers` 单次加锁整批摘除。
- **修复 `OneShot` 数据竞争**（`include/mooncake_v2/real_client/runtime.h`）：`OneShot::Awaiter::coAwait()` 不再无锁写 `event_->executor_`，改为在 awaiter 上暂存 `executor_`，在 `await_suspend` 持 event 锁时与 `handle` 一起发布，`Set()` 在同一把锁下取走并恢复协程。
- **停机与协程生命周期**：`Ticket` 持 `weak_ptr<Table>`，`Stop()` 先 `Clear()`；调用方协程持有 waiter `Ticket` 时必须正常走到 `Wait()`/`Leave()`（`async_simple` 停机停 IO 线程后不销毁挂起帧，不触发 `kTaken` 析构竞态）。

## 5 读方合并：`DataPath::Get`

### 5.1 身份与范围

- **批身份**：`BatchId`——本批次参与合并的 `(storage_key, value_size)` 列表经 `BatchOrder` 规范排序后做长度前缀编码，附带 `remote` 标志（本机盘与远端盘互不合并；不同远端持有方的同一批 key 因值不变允许合并；同批重复 key 保留在规范序中）。
- **不登记项**：
  - `value_size == 0`；
  - 非 `kP0` 的低优先级后台读（如 Promote，避免优先级反转或污染前台指标）；
  - 已知宿主故障需直接 EC 解码的 key（`ec->prot[i] && ec->direct[i]`）及失败后的 `ec_round` 二次读（计 `reason="ec"`）；
  - Backup Read 第二轮（计 `reason="backup_read"`）；
  - 合并失败回退重读（计 `reason="fallback"`）。
- **健康 EC key 首读**：无故障时走正常 SSD 读路径，照常参与读方整批合并；首读失败时整批 `Abandon`，leader 走 `ec_round` 解码，waiter 走 fallback 重读/解码。

### 5.2 流程

```mermaid
sequenceDiagram
    participant A as 批 A（leader）
    participant F as 读方 ReadFlights
    participant B as 批 B（waiter）
    participant W as coalesce_copy_workers
    A->>F: Acquire(BatchId, parts_A, members) → leader
    B->>F: Acquire(BatchId, parts_B, members) → waiter
    Note over B: 不进 Transfers；先完成并发布自己所有 leader 批
    A->>A: 执行本机盘读或远端组 ReadRemoteDisk
    A->>F: Retire() → 取走 parts_B
    A->>W: RunAll：按 key 256 KiB strip 扇出 + 动态抢占并行拷贝进 parts_B
    W-->>A: 拷贝完成
    A->>F: Publish(OK, done_at)
    B->>F: Wait() → OK，数据已就位
```

1. **整批登记**：`plan` 全部结束后、`read(t)` 之前，对本机盘批和每个远端持有方组构造规范顺序的 `BatchId`（一次排序同时复用于 `BatchId` 与 payload 对齐）并同步 `Acquire`。
   - leader：保留在 `t.disk_reads` / `t.remote_reads` 中并记录 leader ticket。
   - waiter：从 `t` 摘除（不发起盘读/远端读），记录到 `waiter_batches`。
2. **执行读取**：`read(t)` 只处理 leader 批与未合并项。
3. **整批结算**：
   - 本机盘批在 `RunAll(moves)` 且 `read_staging_->Free` 完成后结算；远端组在对应 `ReadRemoteDisk` 返回后结算。
   - 若批内全部 key 成功且未过租约：`Retire()` 取走所有 waiter 的规范序目标 parts，经独立 `coalesce_copy_workers_->RunAll` 并行拷贝（5.3），再 `Publish(OK, done_at)`；无 waiter 时直接结束。
   - 否则整批 `Abandon()`。
4. **统一等待与回退**：所有 leader 批结算完毕后，统一 `co_await Wait()` 所有 `waiter_batches`。收到 `OK` 则记入合并指标并沿用 leader 的 `done_at` 更新源延迟；收到 `nullopt`（`Abandon`）则把该批 key 合并走一次 `allow_coalesce=false, count_stats=false` 的内部 `GetImpl` 回退重读。

### 5.3 数据交付：leader 拷贝

- leader 的目标内存属于 sglang，返回后即复用，因此由 leader 在 `Publish` 前完成拷贝，waiter 在 `Wait()` 返回前其 parts 持续有效。
- **独立拷贝线程池**：仅当 `--read_coalesce=on` 时，`RealClient` 额外创建独立的 `coalesce_copy_workers_`（线程数由 `--coalesce_copy_worker_threads` 独立配置，默认 `8`，与 `--read_worker_threads` 解耦；设 `0` 时退化为 inline 拷贝；`off`/`observe` 模式不创建、零额外线程），使大批量多 waiter 扇出不与 `memory_local` / `read_staging` 读拷贝争抢 `read_workers_` 队列。
- **按 key 256 KiB strip 扇出 + 动态抢占**：工作线程通过原子游标 `next_key.fetch_add(1)` 动态领取 key（避免静态分片偏斜与尾部空闲，也免去 IO 线程预构造全量切片列表）。单个 key 连续扇出给全部 waiter：单段无部分重叠快路径上，多 waiter 且 `size > 256 KiB` 时按 `256 KiB` strip 将源块留在每核 L2 内连续写入全部 waiter，单 waiter 或 `size <= 256 KiB` 整块一次 `memmove`；多段 scatter/gather 或源/目标部分重叠时退回按 key 展开的 `AppendPartCopies` + `memmove`；`dst == src` 时跳过且不计入拷贝字节。
- 拷贝耗时记入 `mooncake_client_get_coalesce_copy_us`，拷贝字节记入 `DataPath::Stats::local_copy_bytes`（不计入 `transfer_read_bytes`）。

### 5.4 失败与回退

- 整批合并采用保守的**全或无**语义：批内任一 key 读取失败或超租约，即整批 `Abandon()`，不向 waiter 传播可能与 leader 批次相关的错误，也不等待 Backup Read。
- waiter 收到 `nullopt` 后走内部 `GetImpl(..., allow_coalesce=false, count_stats=false)` 重读，保证 `gets` / `get_misses` / `get_failures` 与 `Got()` 每个 key 仅计一次；外层凭 `!coalesced_ok[i]` 避免对 fallback 失败项重复执行 `ec_round`。
- 读暂存区不足时读方回退 `aligned_alloc`，不算失败。

### 5.5 等待环与异常收尾

- **无死锁**：一次 `Get` 永远先完成并结算自己所有 leader 批（结算仅依赖自身 I/O 与拷贝，不等待任何其他 flight），最后才统一 `Wait()` 自己的 waiter 批，从结构上杜绝多组交叉等待环。
- **异常安全收尾**：`GetImpl` 将登记后逻辑包在统一异常边界内（`catch` 暂存 `std::exception_ptr`，出 `catch` 后收敛再重抛），收尾顺序严格为：
  1. 同步 `Abandon()` 所有尚未结算的 leader ticket；
  2. 再 `co_await Leave()` 所有尚未离开的 waiter ticket（确保已 `Retire` 处于 `kTaken` 的 waiter 等到 leader 拷贝完成再归还缓冲区）。
- EC 路径中构造的 `Beside` 后台协程在异常路径上先 `co_await Wait()` 收敛后再向上抛，避免栈展开触发 UAF。

### 5.6 失效

- `DataPath::Put`：在发起 `BatchPutStart` 前与 `BatchPutEnd` 提交成功后，各对涉及 `storage_key` 执行一次 `DetachMembers`（既尽早阻断并发 join，又封住跨 RPC 的 TOCTOU 窗口）。
- `DataPath::RemoveAll`：在发送 RPC 前后各 `Clear()` 一次。
- 清盘与停机：`DiskTier` 收到 `PollRemoveAll` 执行 `le::Clear` 前调用 `ClearReadFlights()`；`DataPath::Stop()` 时 `Clear()`。
- 盘上淘汰/删除不单独 `Detach`：在途 flight 仅存活至本次读结束。

## 6 持有方：`RemoteReadService`（暂不改动）

3.3 与第 8 节实测表明，开启读方合并后持有方并发重叠已归零，因此当前未修改 `RemoteReadService`，也不提供持有方侧开关。

## 7 配置与指标

### 7.1 CLI 与选项

- `--read_coalesce=off|observe|on`（默认 `on`）：控制读方 `DataPath::Options::read_coalesce`。
- `--coalesce_copy_worker_threads=<N>`（默认 `8`）：独立控制 `--read_coalesce=on` 时合并扇出拷贝线程池 `coalesce_copy_workers_` 的线程数（设 `0` 为 inline 拷贝；`off`/`observe` 模式下不创建）。

### 7.2 指标

仅在对应模式开启时渲染：

| 指标 | 模式 | 含义 |
| --- | --- | --- |
| `mooncake_client_get_inflight_{observed,dup,dup_batch}_{keys,bytes}_total{source}` | `observe` | 读方观察的 SSD key/字节，以及按 key / 按整批遇到在途读的重叠量（`source="ssd_local"\|"ssd_remote"`） |
| `mooncake_client_get_coalesced_{keys,bytes}_total{source}` | `on` | 读方成功合并（交付 OK）的 key 数与字节数（`source="ssd_local"\|"ssd_remote"`） |
| `mooncake_client_get_coalesce_fallbacks_total` | `on` | 读方 waiter 因 leader `Abandon` 回退重读的 key 数 |
| `mooncake_client_get_coalesce_copy_us` | `on` | leader 向 waiter 并行拷贝耗时直方图（µs） |
| `mooncake_client_get_coalesce_skipped_keys_total{reason}` | `observe`/`on` | 未参与登记的 SSD key 数，`reason` 为 `ec`、`backup_read`、`fallback`（`fallback` 仅统计重读仍落到 SSD 的项，可小于 `fallbacks_total`） |

已有指标口径：`mooncake_ssd_read_ops_total` / `_bytes_total` 与远端 SSD 读计数仅统计实际发出的盘读/远端读；`batch_get_us` 在第 4 步等待结束后打点；waiter 的 `batch_get_source_latency{source}` 沿用 leader 的交付时间，避免被同批慢源拖尾失真。`DataPath::Stats` 同步暴露对应快照字段。

## 8 测试与实测结果

### 8.1 自动化测试覆盖

测试位于 `mooncake-store-v2/tests/`（`real_client_test.cpp`、`real_client_data_test.cpp`、`real_client_ec_test.cpp`、`command_line_test.cpp`）：

- **基础并发**：`OneShot` `Set` 与 `co_await` 并发竞态回归；`ReadFlights` 多线程唤醒、`Retire`/`Publish`/`Abandon`/`Leave`（`Retire` 前后）、`DetachMembers`/`Clear`、异常回滚。
- **观测模式**：`InflightSet` 仅首读者持窗与 guard 移动语义；读方 `observe` 本机/远端确定性并发重叠、不延长窗口、异常退出无残留、`off` 不输出指标、CLI 合法/非法值校验。
- **读方整批合并**：本机盘/远端盘合并（含对齐读、多段非对齐目标、乱序与重复 key）、`256 KiB` strip 扇出边界尺寸/部分重叠保护/inline 回退与 `coalesce_copy_workers` / `read_workers` 双向隔离、交叉合并无死锁、失败 `Abandon` 与 fallback 重读单次计数、异常展开与 `Stop` 收尾无泄漏、`Put`/`RemoveAll`/清盘 TOCTOU 失效、EC 健康首读合并与故障降级解码。

### 8.2 实测报告

#### 1. 测试集群 `TP=8, PP=1` 双轮整轮 5 小时同流量 A/B 回放

环境：2P2D（Prefill `tp=8, pp=1`、Decode `tp=8, attn_dp=4`，EC 关闭），Myria-KV 4 节点（单节点 `96 GB` RAM + `2 TB` NVMe，`eviction_high_watermark_ratio=0.8`）。回放：线上真实长上下文 trace 整轮 `29,748` 条、`0.2x`（窗口 `17,978 s`，约 5 h），每轮启用独立 `ROUND_BASE` 冷启动前缀。两轮均完成全量 `29,748` 条并正常退出，全程 10 h 四节点 **`0` 重启、`0` 严重日志、`0` miss/error/fallback/resend/fence**，结束时 `staging_free` / `read_staging_free` 全为 `256/256 MiB`。

- **负载对齐度**：`ON` vs `OFF` 成功率 `67.77%` vs `67.85%`、Cache 命中 `77.95%` vs `77.97%`、总 GET `88.40M` vs `88.19M`（`+0.24%`）、SSD GET `17.17M`（`19.42%`）vs `16.93M`（`19.20%`）、总读写字节偏差 `< 0.2%`。
- **SSD I/O 与跨机网络（5 小时整轮）**：合并率 **`86.06%`**（`ssd_local 85.50%`、`ssd_remote 86.25%`，达 `TP=8` 理论上限 `87.5%` 的 **`98.4%`**），物理 SSD 读降 **`-85.9%`**（`5,266.1 → 743.9 GiB`，实省 **`4.49 TiB`**），物理 SSD 读 IOPS 降 **`-85.9%`**（`939.3 → 132.5 ops/s`，每 1k SSD key 仅 `139.4 ops`），远端 SSD RPC 批次数降 **`-83.5%`**（`247,265 → 40,867`），跨机 SSD 读流量降 **`-86.0%`**（`3,936.1 → 549.3 GiB`）。

分小时 SSD 演进（第 1 小时写满 `~304 GiB` 内存淘汰线后进入稳态 SSD 读）：

| 时段 | SSD 占比（ON / OFF） | ON 合并率 | ON 节省量 | ON 物理 SSD 读 | OFF 物理 SSD 读 |
| --- | --- | ---: | ---: | ---: | ---: |
| H1（`0–1h`） | `1.96%` / `1.16%` | `85.85%` | `89.4 GiB` | `14.7 GiB`（`4.1 MiB/s`） | `63.7 GiB`（`17.9 MiB/s`） |
| H2（`1–2h`） | `11.06%` / `10.68%` | `85.18%` | `483.9 GiB` | `84.2 GiB`（`23.7 MiB/s`） | `529.4 GiB`（`150.6 MiB/s`） |
| H3（`2–3h`） | `23.04%` / `21.72%` | `86.38%` | `1,131.5 GiB` | `178.5 GiB`（`50.8 MiB/s`） | `1,197.9 GiB`（`341.1 MiB/s`） |
| H4（`3–4h`） | `28.32%` / `28.10%` | `86.30%` | `1,251.7 GiB` | `198.5 GiB`（`56.5 MiB/s`） | `1,475.6 GiB`（`420.1 MiB/s`） |
| H5（`4–5h`） | `30.58%` / `32.11%` | `85.93%` | `1,640.0 GiB`（`471.3 MiB/s`） | `268.0 GiB`（`77.0 MiB/s`） | `1,999.5 GiB`（`571.2 MiB/s`） |

全 5 小时存储与读链路延迟对比（单位 `µs`）：

| 指标 | `off`（mean / P50 / P95 / P99） | `on`（mean / P50 / P95 / P99） | 变化（mean / P50 / P95 / P99） |
| --- | --- | --- | --- |
| `disk_queue_p0` | `6,445` / `4,738` / `18,847` / `33,945` | `761` / `156` / `3,961` / `4,797` | **`-88.2%` / `-96.7%` / `-79.0%` / `-85.9%`** |
| `disk_read_service_us` | `1,727` / `1,500` / `4,744` / `8,274` | `1,704` / `1,657` / `4,542` / `4,909` | `-1.3%` / `+10.5%` / `-4.3%` / **`-40.7%`** |
| `ssd_read_us` | `9,133` / `7,343` / `33,731` / `46,747` | `2,790` / `2,945` / `4,857` / `6,935` | **`-69.5%` / `-59.9%` / `-85.6%` / `-85.2%`** |
| `remote_ssd_read_us` | `21,743` / `14,787` / `73,171` / `145,416` | `6,377` / `4,899` / `14,437` / `32,182` | **`-70.7%` / `-66.9%` / `-80.3%` / `-77.9%`** |
| `src: ssd_remote` | `30,417` / `22,633` / `81,085` / `214,664` | `17,969` / `12,927` / `33,448` / `195,371` | **`-40.9%` / `-42.9%` / `-58.7%` / `-9.0%`**（H5 P99 `-58.9%`） |
| `src: ssd_local` | `9,547` / `6,701` / `25,239` / `31,853` | `8,518` / `7,867` / `20,158` / `30,116` | **`-10.8%`** / `+17.4%` / **`-20.1%` / `-5.5%`** |
| `src: memory_remote` | `21,492` / `19,021` / `56,133` / `81,796` | `19,660` / `18,226` / `48,407` / `67,253` | **`-8.5%` / `-4.2%` / `-13.8%` / `-17.8%`** |
| `src: memory_local` | `1,822` / `1,637` / `4,353` / `5,604` | `1,948` / `1,695` / `4,813` / `6,463` | `+6.9%` / `+3.5%` / `+10.6%` / `+15.3%` |
| `batch_get_us`（全部源） | `24,632` / `22,409` / `76,151` / `99,976` | `20,956` / `20,624` / `49,389` / `90,623` | **`-14.9%` / `-8.0%` / `-35.1%` / `-9.4%`**（H5 P95 `-39.3%`） |
| `coalesce_copy_us` | — | `6,202` / `4,045` / `19,300` / `24,399` | 7 waiter 扇出 × 4× 单 key 大小 |

- **业务侧回放 TTFT**：全 5 h 均值 `6.12 s` vs `6.19 s`（`-1.1%`）、SSD 稳态（`1–5h`）均值 `5.77 s` vs `5.86 s`（`-1.5%`）、H5 高 SSD 占比时段均值 `5.48 s` vs `6.04 s`（`-9.4%`）且 P99 `15.38 s` vs `27.18 s`（`-43.4%`）。
- **结论与边界**：`TP=8` 除将物理盘读与跨机 SSD 传输压低至约 `1/7` 外，还释放大量网卡与对端带宽，带动 `src: memory_remote` P99 同步下降 `17.8%`（H5 `-22.9%`）；主要开销集中在 7 路同步扇出拷贝（`coalesce_copy_us` 均值 `6.2 ms`，引起 `src: ssd_local` P50 `+1.17 ms` 与 `src: memory_local` 均值 `+0.13 ms`）。

#### 2. 测试集群 `TP=2, PP=4` 稳态 A/B 与 EC 实测

- **EC 关闭稳态（`on` 61m / 8.15h 过夜 vs 同压 `off` 31m，SSD 读需求同为 `~4,265–4,301 keys/s`）**：
  - 61m 终版验证合并率 **`44.15%`**（`ssd_local 42.75%`、`ssd_remote 44.61%`；8.15h 过夜 `46.7%–47.4%`，逼近 `tp=2` 理论上限 `50%`），物理 SSD 读 IOPS/带宽降 **`-44.6% / -44.7%`**（省 `149.7 MiB/s ≈ 12.34 TiB/天`），远端 SSD RPC 降 **`-47.0%`**，4 节点字节对账偏差 `0 B`；持有方重叠率降至 **`0.000%`**。
  - 延迟对比（61m `on` vs 31m `off`，单位 `µs`）：

| 指标 | `off`（mean / P50 / P95 / P99） | `on`（mean / P50 / P95 / P99） | 变化（mean / P50 / P95 / P99） |
| --- | --- | --- | --- |
| `disk_queue_p0` | `917` / `285` / `4,314` / `6,515` | `327` / `93` / `1,615` / `3,435` | **`-64.4%` / `-67.5%` / `-62.6%` / `-47.3%`** |
| `ssd_read_us` | `2,685` / `2,395` / `7,724` / `9,577` | `1,938` / `1,788` / `4,630` / `4,949` | **`-27.8%` / `-25.4%` / `-40.1%` / `-48.3%`** |
| `remote_ssd_read_us` | `9,286` / `4,896` / `33,703` / `49,886` | `5,359` / `3,569` / `13,011` / `24,810` | **`-42.3%` / `-27.1%` / `-61.4%` / `-50.3%`** |
| `src: ssd_remote` | `14,127` / `6,528` / `31,878` / `224,215` | `8,565` / `4,962` / `15,130` / `200,708` | **`-39.4%` / `-24.0%` / `-52.5%` / `-10.5%`** |
| `src: ssd_local` | `3,418` / `3,043` / `7,182` / `9,105` | `3,470` / `3,429` / `6,212` / `7,742` | `+1.5%` / `+12.7%` / **`-13.5%` / `-15.0%`** |
| `coalesce_copy_us` | — | `662` / `563` / `1,546` / `2,061` | 单 waiter 拷贝 P99 `~2 ms` |

- **EC 开启（`mem1_ssd_ec3`，受保护盘面 26%–35%）**：健康首读参与合并后，`skipped{reason="ec"}` 仅 `0.00%–0.02%`，SSD 合并率保持 **`43.2%–43.8%`**，持有方重复率维持 **`0.000%`**；期间自然命中一次 2 s 对端超时，EC 解码 `3,986 / 3,986` 全部成功、`0` 泄漏。

#### 3. `par.py` 单机受控压测（8 vCPU，`O_DIRECT`，`--read_worker_threads=8`，`BATCH=64, SYNC=1, SHUFFLE=1`）

- **2 / 4 / 8 路纯共享 SSD**：盘读字节精确降至 `1/N`；`80 KiB × 64` 8 路逻辑吞吐 `0.28 → 5.46 GiB/s`（`19.5x`），batch P50/P99 `69.3/188.3 → 5.4/11.8 ms`，RealClient CPU `-36%`；`420 KiB × 64` 8 路吞吐 `12.4x`，`copy_avg = 14.70 ms`。
- **8 共享 SSD + 4 独享 `memory_local`（`read_workers` 竞争与拷贝优化对比）**：优化前（waiter-major 静态切片 + 共用 `read_workers`），`420 KiB × 64` 单次拷 7 份达 `184 MiB`，`solo` 内存读均值 `+68.2%`（P99 `27.8 → 49.4 ms`）。引入按 key `256 KiB` strip 扇出 + 动态抢占 + 独立拷贝线程池后（同机 8 vCPU 复测，`326 KiB × 50` 与 `420 KiB × 64`）：`coalesce_copy_us` 均值降 **`-26% ~ -30%`**、P50 降 **`-33% ~ -35%`**，混跑 `src: memory_local` P95/P99 降 **`-30% ~ -40%`**、`solo` batch P99 降 **`-20% ~ -35%`**（`41.3 → 26.7 ms`），RealClient CPU 同步降 **`-6% ~ -7%`**。

## 9 后续演进

- **leader 异步发布**：若未来在超大扇出下需进一步消除 leader 自身等待全部 waiter 拷贝的延迟，可评估将拷贝源改为独立生命周期缓冲（由 leader 异步提交后立即返回）。
- **登记表分片**：当前单锁在实测中无瓶颈；若高并发压测观测到 `Table::mutex` 争用，再按 `BatchId` 哈希分片。
- **持有方整批合并**：若未来大规模多 P 集群出现显著跨机冷热点重叠，可复用 `ReadFlights` 在 `RemoteReadService::ReadKeys` 补做整批共享 `StagingPool::Block`。
