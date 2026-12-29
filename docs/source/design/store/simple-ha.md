---
orphan: true
---

# Simple HA 复制设计

*Design note* · 2026-10

Simple HA 是一套全新的内存 HA 方案：双节点、etcd 选主、leader 持有内存 WAL ring，standby 从 leader pull checkpoint / WAL。本文的 object 记录指 object metadata以及segment metadata。payload 仍在 client segment / storage，不在 Simple HA 复制范围。目标是尽最大努力少丢记录，不追求完备的一致性状态机。

## 设计基本准则

| # | 准则 |
| --- | --- |
| 01 | **方案独立，实现复用**：Simple HA 是独立于现有 HA 的方案，不兼容其数据格式与同步流程，两者不同时运行；开启 `enable_ha` 的 master 默认运行 Simple HA 代替现有 HA（见 01 启用与升级）；本文不做方案对比。实现上不为"全新"而重写：选主 / lease、etcd 访问、RPC、segment / allocator、指标、管理面等既有机制（包括现有 HA 的组件）能满足需求的，直接复用。 |
| 02 | **记录不丢**：内存方案下最大化保证记录不丢；不因 HA 状态变化（降备、失去 lease、切主、对端不可达）主动放弃自己保存的 object 记录；正常 eviction、显式删除、lease 过期清理照常执行；进程重启导致 object 信息丢失属于可接受损失。例外：完整 checkpoint merge 完成后，清理本地有而主 checkpoint 没有的 object / segment，避免残留；merge 未完成不清理。 |
| 03 | **影响可控**：目标是减少对现有代码路径的影响，让回归测试聚焦在明确的改动点上，而不是禁止改动既有代码。Simple HA 专有逻辑放在 Simple HA 模块；为复用而修改或扩展共享代码是允许的，前提是未开启 Simple HA 时行为不变、改动点列入 08 的共享路径清单并有对应回归测试；确需改变既有行为的，单独说明并经评审。 |
| 04 | **机制需落地并验证**：本文列出的机制都必须落地；由既有组件提供的，复用并注明对应组件，同样要在 Simple HA 场景下有测试覆盖，不因"已有"而免测。 |
| 05 | **复用优先**：有满足需求的既有组件时默认复用，必要时在原组件上做小幅、向后兼容的扩展（参数、回调、接口），不另起一套；只有语义不匹配、或改造会明显影响既有路径时才新建，并在本文写明原因。 |

> 2026-10 修订：01、03、04、05 原先强调不改动既有机制，出发点是减少新特性对现有分支的影响、让测试更有针对性；实践中这导致选主等机制被重复实现，违背了初衷，因此改为"复用优先、影响可控"。
>
> 2026-10-28 修订：为了让现有 HA 的部署不改任何参数升级即启用 Simple HA（用户决定），`enable_ha` 改为默认运行 Simple HA，两个节点经 etcd 的 presence key 互相发现、不再配置对端地址；这改变了 `enable_ha` 的既有行为（准则 03），见 08。

**术语：**

| 名称 | 含义 | 谁维护 |
| --- | --- | --- |
| checkpoint | 全量状态同步（object 记录） | leader |
| WAL | leader 内存有序日志 ring （记录了object记录的增删改查） | leader |
| first / last | ring 当前可读的最早 / 最新 WAL 序号 | leader |
| applied | standby 已连续应用到的最后一个 WAL 序号 | standby |
| base_seq | checkpoint 覆盖到的最后一个 WAL 序号 | leader |
| entry | 单条 WAL 记录 | leader |
| slot | ring 的内部位置（0..N-1），放一条变长 WAL entry；由 seq 计算，不跨 RPC 传输 | leader |
| batch | PullWal 的传输分组，不是 ring 位置 | leader |
| incarnation | 一次 WAL 实例 / 同步 session 的身份；新 WAL 实例创建时生成 UUID；只判断是否相同，不比较大小 | leader |
| 本地 checkpoint incarnation | 本地 applied 状态对应的 WAL 实例；probe 比较用 | 节点 |
| session id | 备从 `BeginCheckpoint` 获取的 leader incarnation；后续同步请求携带 | 备携带 / 主校验 |

## 01 架构

> 两节点均为候选；etcd 负责选主和互相发现；object metadata 在内存；备从主拉 checkpoint 和 WAL；每个进程另有 presence key（独立 lease，值为本节点的复制地址）：升主前 probe 对方、备向主同步都从它取对方的复制地址，不配置对端地址。

![etcd 下方两个节点，主节点持有 KV 与 WAL，备节点从主拉取 checkpoint 和 WAL](../../image/simple-ha-architecture.svg)

*图：角色由 election 决定；checkpoint 由当前 leader 提供。*

| 监听 | 端口 | 何时监听 | 承载 |
| --- | --- | --- | --- |
| 客户端 RPC | `rpc_port` | 仅本节点服务时（serve 门禁打开后开启，门禁关闭后、Move-drain 前关闭） | 全部客户端 RPC，与不开 HA 时相同 |
| 复制 | `simple_ha_replication_port`（默认 `rpc_port + 1`） | 进程运行期间始终监听 | `GetState`（probe）、`BeginCheckpoint` / `CheckpointChunk`、`PullWal` |

> 与现有 HA 一致，备节点不监听客户端 RPC 端口：客户端发到备节点的请求在传输层失败（连接被拒绝），客户端按原有的连接失败路径重连 leader，不需要改动。leader key（`master_view`）写的是客户端 RPC 地址（`simple_ha_local_address`，默认 `rpc_address:rpc_port`，与现有 HA 写入 leader key 的地址相同）；两个节点之间只通过复制端口通信。每个节点把自己的复制地址写进自己的 presence key（`/simple_ha/<cluster_id>/presence/<客户端地址>`，值为复制地址）：复制端口未配置时取 `rpc_port + 1`，复制地址默认是客户端地址的主机加复制端口，对端经 NAT 或代理访问时用 `simple_ha_replication_address` 指定。对端从 presence key 找到本节点，与现有 HA 一样只经 etcd 互相发现；第一版的 `simple_ha_peer_address` / `simple_ha_peer_replication_address` 已删除。本节点的客户端地址与复制地址必须不同，启动时校验；两节点在同一主机时客户端端口不能相邻（一方的默认复制端口会是另一方的客户端端口，启动时绑定失败）。同一 `cluster_id` 下多于一个对端（第三个 master，或误用同一 `cluster_id` 的其他集群）不受支持：按地址取第一个并记 ERROR。

### 启用与升级

| 配置 | 运行 |
| --- | --- |
| `enable_ha=false`（默认） | 不开 HA，与原来相同 |
| `enable_ha=true`（`enable_simple_ha` 默认 true） | Simple HA，代替现有 HA |
| `enable_ha=true`、`enable_simple_ha=false` | 现有 HA |
| `enable_ha=true`，但 `enable_oplog=true`、`enable_snapshot=true` 或 `enable_snapshot_restore=true`、`memory_allocator` 不是 offset、HA 后端不是 etcd 或程序未编译 etcd 支持 | 现有 HA；启动日志 WARNING 给出原因 |
| 只开 `enable_simple_ha`、未开 `enable_ha`（第一版的配置） | 不开 HA；第一版的对端地址参数已删除：命令行或配置文件（`--config_path`）中再出现时启动报错退出（别的不认识的参数只记 WARNING、不退出，这两个例外） |

- 现有 HA（v0.3.13）的部署不改任何参数即启用 Simple HA：选主沿用 `ha_backend_type`、`ha_backend_connstring`（etcd 时可退回 `etcd_endpoints`）与 `cluster_id`，leader key 仍是 `master_view`，客户端不用改；Simple HA 参数都有默认值（lease TTL 默认 4s，见 05），两个节点经 presence key 互相发现。部署要求：复制端口（默认 `rpc_port + 1`）在每台 master 上空闲、不等于 `metrics_port`（相等时启动报错退出），且两个 master 之间互通（防火墙、安全组、NetworkPolicy 放行）；两台 master 在同一主机时客户端端口不能相邻；`rpc_address` / `rpc_interface` 是对端与客户端可达的地址（现有 HA 写入 leader key 的也是它）；同一 `cluster_id` 只有这两个 master。快照（`enable_snapshot` / `enable_snapshot_restore`）不切换：Simple HA 的两个节点从启动起都运行 MasterService，开快照时备也会周期性地把自己空的 serving 状态写进共享快照存储（按保留数量轮换时会挤掉主的有效快照），启动时的快照恢复也会在升主时作为残留丢弃，因此这类部署保持现有 HA（发现 18）。
- 整体重启升级（两台 master 都停掉、换成新版本、再启动）：与重启现有 HA 一样，内存中的记录全部丢失，客户端按原有路径重新挂载、重新写入；启动后先等 presence 静默时间（2s，04）再选主，比原来多约 2s；之后的切主保留记录。升级后确认：启动日志有 `Simple HA enabled`，备的 `/health` 中 `ha_state` 从 `catching_up` 变为 `standby`，`simple_ha_wal_caught_up` 为 1。
- 滚动升级同样会丢一次内存中的记录：现有 HA 的备没有副本，没有可接管的数据。滚动升级时，先升级的节点跟随旧版 leader，旧版没有 presence key，无从同步；旧版 leader 退出后，新节点以空数据接管（与现有 HA 的一次切主相同）。第二个节点升级后从新 leader 全量同步，此后切主保留记录。第一版 Simple HA 的节点把客户端地址写在 presence key 的值里，新版本按它的端口 + 1（第一版的默认复制端口）连接，所以从第一版滚动升级时（复制端口用默认值）仍能互相 probe 和同步，不丢记录。

## 02 写路径

![写请求经过 leader 与 ready 门禁、应用 map、分配索引并追加 WAL，再返回客户端；备定时拉取并应用](../../image/simple-ha-write-path.svg)

| 步骤 | 行为 |
| --- | --- |
| 1 | leader 检查 `leader && ready`；不满足则返回 not-ready。为了更好的兼容性，不新增错误码，复用当前系统比较合适的错误码。 |
| 2 | apply；分配索引并追加 WAL（同一 key / segment 的 apply 与 append 同临界区；索引分配与 append 同 WAL 锁） |
| 3 | 立即 ack；不等备；不做 group commit |
| 4 | 备长轮询 pull（追平时 leader 挂起请求，append 后立即回包，见 03 WAL 拉取）并顺序 apply；不参与写，不提供读 |

- 丢窗口：已 ack、尚未复制的尾部；备追平时约为一个网络往返加一次 apply，备落后或拉取失败时更长。
- 非 leader 与未 ready 的 leader 统一返回 一个错误码，错误码需要复用当前系统错误码，选择语意合适的错误码。
- 客户端继续使用现有 LB / 重试；维持当前系统现有行为，不做改变。
- WAL append 不会失败；ring 满时覆盖最旧 slot。slot 数由 `simple_ha_wal_slots`（31,457,280 = 1,048,576 × 30）配置；被覆盖的备走 checkpoint。
- apply 是内存操作，正常不会失败；若失败则不分配索引、不追加 WAL、不 ack。

## 03 追平

![WAL 环形缓冲区：first 101、last 200；applied 150 追得上，applied 95 出现 gap 需要全量 checkpoint](../../image/simple-ha-catchup.svg)

| 备的状态 | 行为 |
| --- | --- |
| 本地非空、merge_complete=true、first ≤ applied + 1 ≤ last + 1 | 从 applied+1 追 WAL |
| 本地空或 merge_complete=false | 先拉 checkpoint merge；装好后从 base+1 回放 |
| applied + 1 < first、applied + 1 > last + 1、session id 不一致、incarnation 变化、索引不连续 | 作废会话，重新 checkpoint，直接 merge 到本地 checkpoint |
| 本地序号更大、incarnation 不同 | 不按数值判断领先；向当前 leader 重新 checkpoint |
| 重装失败 | backoff 重试，不退出进程；backoff 期间不丢弃本地记录；重试从 checkpoint 头重新拉取（不续传），再与本地 merge |

> 同步请求（`CheckpointChunk` / `PullWal`）带 `BeginCheckpoint` 返回的 incarnation 作为 session id。leader 发现自己 incarnation 与请求不一致 → 返回现有错误码 `UNAVAILABLE_IN_CURRENT_STATUS`（sync 语义为 session 失效，不新增错误码）；备作废会话，重新 `BeginCheckpoint`。

### WAL 序号与 slot

PullWal 的进度是 **seq**，不是 slot。为了防止溢出问题，seq采用Uint64类型，认为永远不会溢出。备请求 `from_seq = applied + 1`，并带 `BeginCheckpoint` 返回的 session id（leader incarnation）；响应返回 `next_seq`（本批最后一条的 seq + 1；空批时为 `from_seq`）和读取时的 `last`。备整批 apply 成功后才把 `applied` 推进到 `next_seq - 1`；中途失败按旧 `from_seq` 重拉，WAL 可重复应用。

- 每个 WAL 实例的 seq 从 1 开始，单调递增；`slot = (seq - 1) % simple_ha_wal_slots`。slot 是 ring 的内部位置，不跨 RPC 传输。
- 备接触新 leader 时先 `BeginCheckpoint` 获取 incarnation 作为 session id；只追 WAL 时可以不请求 `CheckpointChunk`，checkpoint 会话按超时释放。备保存的本地 checkpoint incarnation 就是同步时 leader 的 serving incarnation，下次升主 probe 用它。
- PullWal 无会话状态：leader 只按 `from_seq`、`first` / `last` 和 session id 判断，不保存每个备的 slot 游标。
- 每个 slot 保存 entry 和它的 seq；读取时校验 slot 里的 seq，避免公式或实现错误导致误读。
- `first ≤ seq ≤ last` 才可读。`from_seq < first`：所需的 entry 已被覆盖，返回 gap，备作废会话并重新 checkpoint；`from_seq == last + 1`：已追平，返回空；`from_seq > last + 1`：同一 incarnation 下非法，返回错误并触发重新同步。
- ring 满时 append 在同一 WAL 锁内覆盖 `slot(first)`，随后 `first++`；`last` 随 append 递增。两次 PullWal 之间即使 ring 绕过一圈，下一次用 seq 和新的 `first` 比较即可发现 gap，不会把 slot 当成稳定游标。
- 单批在 WAL 锁内校验 session id、取 entry 的不可变引用并确定 `next_seq`，序列化在锁外；ring 覆盖只释放 slot 引用，不会破坏本批已取出的 entry。批次上限 131,072 条，且不超过 `last - first + 1`。

### WAL 拉取（长轮询）

备追平时，leader 把这次 `PullWal` 挂起，等到下一次 append 或 `simple_ha_pull_interval_ms`（默认 1s）到期再回包；备拿到回包就立刻发下一次。这样备平时只落后一个网络往返加一次 apply，而不是平均半个拉取间隔；拉取仍由备发起，备不在时 leader 没有额外开销。

**leader**：

| 项 | 行为 |
| --- | --- |
| 何时挂起 | 只有请求带 `wait_ms > 0`、且按 WAL 序号与 slot 的规则判定为已追平时才挂起；有新数据、gap、session 不一致、`wait_ms = 0` 都当场回包，与原来相同 |
| handler | coro_rpc 的回调式 handler（`coro_rpc::context`）：挂起时把回包回调登记到 WAL 实例的等待队列后立刻返回，IO 线程继续处理其他请求；不引入协程 |
| 唤醒 | 每次 append 在 ring 写锁释放后检查一个原子标志；没有等待者只多一次原子读。有等待者时由这次 append 的线程把它们取下，重做一遍 PullWal 并回包（读 ring 只用 ring 的读锁，不取 MasterService 的锁）。每轮拉取最多唤醒一次；写入密集时备每次来都有现成数据，不会挂起 |
| 到期 | leader 的角色控制器每个 tick（≤100ms）检查等待项，到期的回 caught_up；实际挂起时长为请求值加至多一个 tick。不另起线程 |
| 先登记再复查 | 登记后再读一次 `last`，若已有新的 append，撤回等待项当场回包，避免漏掉在“判断已追平”和“登记”之间发生的 append |
| 重做 | 回包时重新取当前 WAL、校验 session、读取、编码；降级后取不到 WAL，回 `UNAVAILABLE_IN_CURRENT_STATUS`（session 失效），备重新同步 |
| 关闭 | 降级换下 WAL 时、master 退出前都关闭这个 WAL 的等待队列：唤醒全部等待项并拒绝新的；等待项不比 master service 和复制监听活得长 |
| 上限 | 每个 WAL 最多 4 个等待项（正常只有一个备）；超出的当场回包。备断线重连后旧连接的等待项在到期或下一次 append 时回包，连接已关闭则框架丢弃 |

**备**：

| 拉取结果 | 下一次 |
| --- | --- |
| 拉到数据 | 立刻再拉；每批最多 131,072 条，不再受“每个间隔一批”的吞吐上限 |
| caught_up，且 leader 至少挂起了半个拉取间隔 | 立刻再拉 |
| caught_up 但提前返回（leader 不挂起）、RPC 失败、需要重同步、没有 session | 等一个拉取间隔，避免空转 |

- 请求的 `wait_ms` 取 `simple_ha_pull_interval_ms`；RPC 超时为 `wait_ms + 5s`。
- checkpoint 收尾时检查 base+1 是否被覆盖的那次 PullWal 传 `wait_ms = 0`，不等待。
- 不做攒批窗口：leader 回包、备 apply、再发请求这一轮本身就是聚合窗口，期间的 append 都留在 ring 里，下一次拉取一并带走；写入越快每批越大，RPC 次数不随写入速率增长。
- 指标：`simple_ha_pull_waits_total`（挂起次数）、`simple_ha_pull_waits_woken_total`（被 append 唤醒）、`simple_ha_pull_waits_expired_total`（到期回 caught_up），见 10。

### checkpoint

| 项 | 设计 |
| --- | --- |
| 入口 | `BeginCheckpoint` → checkpoint_id / incarnation（session id）/ base_seq / segments |
| 内容 | HA 复制范围内的元信息：object metadata（包括object本身和segment） |
| base | `BeginCheckpoint` 在 WAL 锁内取 `base_seq = last`；写路径 apply 后在同一 WAL 锁内分配索引并 append，因此 ≤ base 的写都已 apply + append；扫描期间的变化由 base+1 修正 |
| 扫描顺序 | 任务 = (tenant, shard)，tenant 排序 × 1024 shard；备的调度点按顺序派发给 worker 并发拉取，完成顺序不定（见下文"checkpoint 并发拉取"） |
| 序列化 | 对象级：有 completed replica 才序列化；无 completed replica 的对象在 leader 本地保留，但不进入 checkpoint。完整 merge 后，备侧对应本地副本按残留清理删除；若要保留，需让 checkpoint 携带其元数据（不带 payload） |
| segment | 随入口一并返回；base 之后取快照；merge 规则与 object 相同 |
| 分页 | 请求自带 `tenant_index` / `shard_index` / `offset` / `max_bytes`，leader 只按请求读对应的 shard，不分配也不记录哪个 shard 给了谁。新备把 `max_bytes` 设为上限（256 MiB），一次取回整个 shard；leader 在 shard 读锁内把该 shard 的 object 复制成传输结构，在锁外编码后返回（1 亿对象时一个 shard 约 21–33 MB）。shard 大于 `max_bytes`（老版本备按 4 MiB 分页，或 shard 超过上限）时按 offset 分页：会话保留最近一次序列化的 (tenant, shard)，同一 shard 的后续 offset 直接从中切出，不重新序列化；换了 shard 或会话作废时释放 |
| chunk | session_id / checkpoint_id / tenant_index / shard_index / offset / max_bytes（请求格式不变，新老版本相同）；同一时刻只有一个会话，属于对端当前的同步控制器；不同 shard 的请求可以同时在途，互不影响；无效游标或会话超时作废 |
| session 校验 | session_id = `BeginCheckpoint` 返回的 incarnation；leader 发现自己 incarnation 不一致 → `UNAVAILABLE_IN_CURRENT_STATUS`（session 失效），备重新 `BeginCheckpoint` |
| 并发 | 只允许一个 active checkpoint 会话；新的 `BeginCheckpoint` 替换当前会话（两节点下它只可能来自对端当前的同步控制器，原会话已不再使用：已完成、已失败或属于对端的上一个进程），旧 checkpoint_id 随之作废 |
| 会话超时 | 30s 空闲（自 `BeginCheckpoint` 或最后一次收到 `CheckpointChunk` 起算；处理中和排队中的请求不计超时）；每次 `CheckpointChunk` 刷新；超时后旧 checkpoint_id 作废，释放保留的 shard，允许新会话；`simple_ha_checkpoint_session_timeout_ms` |
| 序列化 worker | leader 的复制端口 IO 线程只校验会话，把请求放进序列化队列就返回；`simple_ha_checkpoint_shard_worker_num` 个常驻线程（与备的 worker 数用同一个配置）从队列取请求，谁空闲谁取，序列化后回包（回调式 handler，与 PullWal 长轮询相同，不引入协程）。线程都忙时请求在队列中等待，不回 busy、不设上限：在途请求数受对端 worker 数限制，排队只占内存不占线程，RPC 超时（30s）之内总能排上。序列化不持会话锁与 `simple_ha_state_mutex_`，只持该 shard 的读锁；回包前再校验一次会话，会话已作废（降备、超时、被替换）则回 session 失效 |
| 安装 | 直接 merge 到本地 checkpoint；装好前不服务；checkpoint 安装完成且 base+1 未被覆盖后先做残留清理，再从 base+1 回放，不边扫边回放 |
| 覆盖 | base+1 被 ring 覆盖 → 会话作废，不执行残留清理，重新 merge；拉取期间备每 2s 检查一次 base+1（PullWal 1 条、不等待），一被覆盖就中止，不等拉完全部 shard。检查本身在传输层失败（超时、断连）不算覆盖：拉取中的检查跳过、下一个 2s 再查；全部 shard 拉完后的最后一次检查失败时不安装、不计覆盖指标，重新 `BeginCheckpoint` |

> 同一同步控制器重试时复用自己持有的 checkpoint_id，不再发起 `BeginCheckpoint`；新的 `BeginCheckpoint` 替换旧会话（leader 记 WARNING 并计入 `simple_ha_checkpoint_sessions_replaced_total`），因此备重启、ring 覆盖后重同步都无需等待旧会话的空闲超时（若回 busy，备在超时前约 30s 无法同步，期间主故障会丢掉主上的全部记录）。备本地 checkpoint 完整且 incarnation 相同时，用 `BeginCheckpoint` 返回的 incarnation 直接追 WAL，不取 chunk。
>
> session id（leader incarnation）标识 WAL 实例 / 同步 term；checkpoint_id 标识一次 checkpoint 分页会话。两者独立，`CheckpointChunk` 同时携带；session id 不一致优先返回 `UNAVAILABLE_IN_CURRENT_STATUS`。
>
> 写路径不需要额外的全局 barrier：apply 先于 append，索引分配与 append 同锁。`BeginCheckpoint` 在 WAL 锁内读 `last`，此时所有 ≤ base 的写都已 apply + append；apply 后尚未 append 的写会拿到 > base 的序号，由 WAL 回放覆盖。
>
> 锁顺序：写路径先持 shard / segment 临界区，再取 WAL 锁；`BeginCheckpoint` 只取 WAL 锁，扫描只取 shard 锁，不存在反向嵌套。序列化池的线程只持一个 shard 的读锁，不取会话锁与 `simple_ha_state_mutex_`，降备关闭会话时不必等在途的序列化。
>
> shard 由备分配，leader 不分配、不记录：每个请求自带要读的 shard，leader 按请求读，线程之间不协调。备保证同一时刻一个 shard 只在一个 worker 上（见下文），leader 侧不需要按 shard 互斥：两个请求读同一个 shard 也只各持一次读锁。保留的 (tenant, shard) 只为分页（老版本备）而设，整 shard 一次取回的请求不读也不替换它。
>
> 重装/重试时 WAL 已接不上，只有重新拉 checkpoint 才能恢复；因此从 checkpoint 头开始，不按断点续传。

### checkpoint 并发拉取

全量同步期间备不消费 WAL，base+1 之后的写都留在 leader 的 ring 里；同步要成功，ring 必须装下全量同步期间与随后回放追平前的全部写入。全量同步原先单线程逐 shard 拉取、合并，端到端约 22 万对象/s，1 亿对象约 7.5 分钟（备本地有约 1 亿条残留记录时约 15 分钟）。测试环境压测中两个 master 先后重启，客户端重放约 1 亿对象，写入峰值约 45 万/s、持续约 25–57k/s，每次全量同步期间都写入 1,400 万–4,900 万条，ring（当时 5,242,880）每次都被覆盖，备一直追不上。线上 ring 为 3,000 万条，按峰值 50 万/s 约能覆盖 60s，因此目标是 **1 亿对象的全量同步在 60s 内完成**（扣除回放积压，按 40s 设计）；回放保持单线程，要求快于 leader 的写入速率（见本节最后）。

| 项 | 设计 |
| --- | --- |
| 任务 | 一个 (tenant, shard) 是一个任务；一次请求取回整个 shard（见上文分页） |
| worker 数 | `simple_ha_checkpoint_shard_worker_num` 默认 32，决定主侧序列化池和备侧 shard 池各自的常驻线程数。备侧 shard 池也用于 WAL 并行回放与 UNMOUNT 清理。同一物理 shard 的 checkpoint 拉取、解码和发布由同一线程完成；在途拉取数受备侧池大小限制。主备可分别配置，升级期间备侧并发超过主侧并发时，请求在主侧排队。另设常驻 segment 池，`simple_ha_checkpoint_segment_worker_num` 默认 2，与 shard 池配合并发完成对象与 segment 元数据合并。 |
| 派发 | 一个调度点主动把任务推给空闲的 worker，worker 不轮询、不抢任务：满足"有空闲 worker、有未派发任务、没有欠款"时派发一个，能派几个就连续派几个 |
| 唤醒调度点 | worker 交回一个 shard（还款、回到空闲）；欠款到期的定时器；下一次 base+1 检查到期；同步停止。最长睡眠 50ms，停止同步不必等欠款或检查到期 |
| 一个 shard 一个 worker | 调度点只派发一次；同一时刻一个 shard 只在一个 worker 上，worker 之间不会写同一个 shard。worker 发请求时带上派给它的 `tenant_index` / `shard_index`（请求原有字段），主只按请求读 |
| leader 侧 | 请求按到达顺序交给空闲的序列化线程，按请求个数均衡，不按 shard 绑定线程（见上文"序列化 worker"）；leader 不依赖备的 worker 数 |
| 合并 | worker 拿到 shard 后自己解码并写入本地 checkpoint；主备按同一函数划分 shard，leader 第 i 个 shard 的记录在备上也只落到第 i 个 shard，worker 之间只在跨 shard 的共享状态上同步（见"多线程合并"） |
| 完成 | 所有任务完成后检查 base+1，再做收尾（见"多线程合并"），然后与原来相同：残留清理、`applied = base`、从 base+1 单线程回放 |
| 失败 | 任一 shard 失败（RPC 失败、会话失效、解码失败）或 base+1 被覆盖：中止全部 worker，整次 merge 作废，按原来的规则重来（不清理、保留本地记录、从头重拉，不续传） |
| 停止 | 停止同步不等在途的 RPC（与原来相同，冻结的老主会让它挂到超时）：每次同步有一个代号，停止时代号加一，过期代号的 worker 结果直接丢弃，不写本地 checkpoint |

**流控**：

调度点用"先消费、后还款"的信用控制带宽，不按单位时间发放令牌：拉之前不知道 shard 有多大，令牌桶在一个 shard 大于一个单位时间的令牌时会卡死。

| 项 | 规则 |
| --- | --- |
| 发放 | `now ≥ debt_until` 时可以派发（没有欠款）；在途任务数不超过 worker 数 |
| 还款 | shard 拉回后：`debt_until = max(now, debt_until) + bytes / rate`，并按 `debt_until` 设定时器 |
| 例 | 速率 10 MB/s：0s 派发；1s 拉回 50 MB，`debt_until = 6s`，6s 前不再派发 |
| 速率 | `simple_ha_checkpoint_pull_rate_mb`（MiB/s，1 MiB = 1,048,576 字节；默认 5120 即 5 GiB/s，0 = 不限）：所有 worker 共用一个限速点，不是每个 worker 各自限速 |
| 首轮突发 | 开始时没有欠款，会连续派满全部 worker；突发上限是 worker 数 × shard 大小（1 亿对象、16 个 worker 约 0.5 GB）。这是"先消费"的预期行为 |
| 精度（UT 实测） | shard 大小 46 B–11.5 KiB、中位数 288 B（最大的约为中位数 40 倍）时，整次同步实际速率为目标的 98%，扣除首轮突发后为 95%；低于目标的部分来自还款只在 shard 回来后计入、首轮突发，以及每次派发的调度开销。不会超过目标 |
| 最低速率 | 限速太低时全量同步本身就会被覆盖。开始同步前估算：所需时长 ≈ max(上次同步用时, 上次同步的字节数 ÷ 速率)，ring 能撑的时长 ≈ `simple_ha_wal_slots` ÷ 当前写入速率（写入速率取相邻两次 `BeginCheckpoint` 的 base 之差 ÷ 间隔，即 leader 的 `last_seq` 增速；从 base 起再写满整个 ring 才会覆盖 base+1，与 ring 当前占用无关）；前者超过后者的 0.8 倍时记 WARNING 并计入 `simple_ha_checkpoint_ring_risk_total`，提示调高速率或调大 ring；只告警，不阻止同步 |
| leader CPU | 带宽由备的速率控制，leader CPU 由主自己的 `simple_ha_checkpoint_shard_worker_num` 封顶；两者独立，备的 worker 再多，主同时序列化的 shard 也不超过主的线程数 |

**多线程合并**：

worker 就是写入线程。备的本地 checkpoint 原先只有一个写入者，以下共享状态要改：

| 共享状态 | 原来 | 改为 |
| --- | --- | --- |
| 同步门禁（`SimpleHASyncGate`） | 一把 mutex，每个 shard 写入时持有 | 读写锁：worker 写入时共享持有，Halt 独占 |
| `LocalCheckpoint` 容器锁 | 每条 `MergeObject` 独占 | 按 shard 批量写入（一个 shard 一次），共享持有；Begin / Abort / Install / Complete 与 WAL 回放独占 |
| 热备存储的对象数、副本数、丢弃计数、最大副本 id | 普通成员 | worker 本地累加，每个 shard 结束时原子汇总 |
| shard 内的 metadata map | — | 不加锁：一个 shard 只有一个 worker |
| segment / endpoint 表 | — | segment 在 `BeginCheckpoint` 后先合并完，对象阶段只读 |
| segment allocator | 自带 mutex | 不变 |
| group 路由、本地盘用量 | 全局 map | 一把小锁，只有 group 对象与本地盘副本会取 |
| 等待占地址的副本（04 热备存储） | 写入时就近重试，会访问其他 shard | 并行阶段只记录释放的地址区间，收尾时串行重试一遍 |
| 旧版本在其他 shard 的同一 key | — | 收尾时串行处理（group 关系在对象存在期间不可改，正常不会出现） |
| tenant 配额句柄 | 首次访问时创建 | 不变：配额表按 tenant 分片加锁，并发创建是安全的 |
| 收尾：残留清理、本地盘用量重算 | 单线程扫描全部对象 | 残留清理按 shard 拆成任务，交给备侧常驻线程池执行（全部 shard 合并完后 worker 空闲，不另起线程；清理使用全部配置的线程数，即使拉取阶段同时拉取的 shard 较少——如 checkpoint 没有 tenant）；没有本地盘 segment 时跳过用量重算 |

> 已知限制：安装、残留清理与完成 merge 是一次写入（持同步门禁与本地 checkpoint 容器锁），停止同步要看到 merge 要么完成、要么未安装。清理期间：停止同步（升主的第一步）要等清理结束；备的角色循环（读 `merge_complete`）与对端的 `GetState` 探测也要等这把锁。等待时长与残留数成正比，残留多只发生在 leader 缺少备的大部分记录时；正常重试时残留很少。并发拉取之前清理是单线程，同样如此。

**预期与前提**：

| 项 | 数值 | 来源 |
| --- | --- | --- |
| 每对象传输字节 | 211–225 B（64 B key、1 副本），307–327 B（2 副本）；1 亿对象 21–33 GB | 开发机按传输结构实测 |
| leader 序列化 | 单线程 1.1–1.4µs/对象；8 线程 3.8M 对象/s | 开发机实测（8 vCPU） |
| 备合并 | 约 3µs/对象（备为空）、约 7.5µs/对象（本地有约 1 亿条残留：先删旧版本再重建） | 测试环境日志反推 |
| 原 leader + 多 worker | 1 / 4 / 8 个 worker 0.50 / 0.57 / 0.56M 对象/s：序列化在会话锁内，无加速 | 开发机实测 |
| leader 并行序列化 + 多 worker | 1 / 4 / 8 个 worker 0.49 / 1.51 / 2.30M 对象/s | 开发机实测 |
| 实现后实测：同一进程内主备（`simple_ha_checkpoint_bench`，200 万对象、16 个 segment、1 KiB、1 副本） | 备为空：1 / 2 / 4 / 8 个 worker 12.0 / 21.7 / 36.1 / 47.6 万对象/s；备有全部残留（重试）：1 / 4 / 8 个 worker 14.5 / 49.3 / 59.8 万对象/s | 开发机实测（8 vCPU，主备共用） |
| 1 亿对象（按开发机实测外推） | 8 个 worker 约 170–210s；主备分在两台机器、16–24 个 worker，按每核吞吐不变估算 40–60s | 估算，需在生产规格主机实测 |
| segment 数的影响 | 所有对象在 1 个 segment 上时，8 个 worker 只有 16.9 万对象/s：同一 segment 的 allocator 一把锁，每个副本按地址占用都要取它。线上每个客户端挂 1 个 segment、几十个客户端，锁是分散的 | 开发机实测 |
| CPU | 100 万对象全量同步：1 个 worker 用户态 20.9s，8 个 worker 23.1s；并发不增加总 CPU，只缩短时间 | 开发机实测（含灌数据） |
| 内存分配器 | 预加载 jemalloc 时 8 个 worker 55.4 万对象/s，glibc 47.6 万；master 默认用 jemalloc 构建（`STORE_USE_JEMALLOC`，默认 ON） | 开发机实测 |
| 代价 | leader 每次全量同步 110–140 CPU·s（序列化池 8 线程约 15s）；网络 3–13 Gbps；leader 临时内存约 1 GB，备 2–4 GB | 估算 |
| 进程级（`concurrent_scan`，100 万对象、16 个 worker、ring 2^20、持续写入约 2 万/s） | 扫描 + 合并 6.8s，一次完成，无覆盖、无提前中止；`scan_overrun`（ring 4096）停写后收敛由 6.9s 降到 1.35s | 故障注入实测 |

- 有残留时原以为瓶颈是"先删旧版本再重建"，实测并发后反而比备为空快（重用了旧 buffer 的地址，少一次 allocator 占用）；"相同记录快速合并"暂不需要。
- 回放速率：全量同步后的回放保持单线程（拉取、解码、逐条写入，按 key 顺序），要求快于 leader 的写入速率，否则追平后也会被覆盖。回放速率由 `simple_ha_wal_replay_entries_total` 的增速给出（10），压测时一并确认。

**新老版本混部**：

请求与响应格式、RPC 名字都不变（coro_rpc 按函数的限定名生成 ID，handler 改成回调式不影响），新老版本可以互相同步，结果都正确，只是速度不同：

| leader | 备 | 行为 | 1 亿对象 |
| --- | --- | --- | --- |
| 新 | 新 | 并发拉取，整 shard 一次取回 | 目标 ≤ 60s |
| 新 | 老 | 老备单线程、按 4 MiB 分页请求；新主按请求分页，同一 shard 的后续 offset 从会话保留的 shard 中切出，每个 shard 只序列化一次 | 与原来相同（约 7.5 分钟） |
| 老 | 新 | 老主在会话锁内序列化、只保留一个 shard：新备的并发请求在老主上排队，只有备的合并与老主的序列化重叠；新备整 shard 取回，每个 shard 在老主上也只序列化一次 | 约 2 分钟（受老主单线程序列化限制） |

> 新备不应按 offset 分页向老主并发请求：不同 shard 的请求交替会让老主反复替换保留的 shard，每一页都重新序列化整个 shard。整 shard 一次取回时不存在这个问题；shard 超过上限（256 MiB）时该 shard 的分页请求由同一个 worker 连续发出，与其他 worker 的请求交替时仍可能重复序列化，只影响速度。

### merge（本地 checkpoint + 拉取的 checkpoint）

checkpoint 包含 HA 复制范围内的元信息（object + segment），不包含 REMOVE / DEL 操作。

| 顺序 | 情况 | 处理 |
| --- | --- | --- |
| 1 | 拉取 checkpoint 有、本地没有 | 新增 |
| 2 | 拉取 checkpoint 有、本地也有 | 按照object记录级别进行对比，peer wins，覆盖本地值 |
| 3 | 拉取 checkpoint 没有、本地有 | 标记为本地独有；完整 merge 完成后删除；merge 未完成则保留 |
| 4 | merge 中断 | 已完成部分生效；未完成部分保留本地记录；不做残留清理；升主时对端可达且有记录则让位，否则可用本地记录升主并标记 degraded（见 04） |

### merge 完成后的残留清理

| 步骤 | 行为 |
| --- | --- |
| 1 | checkpoint 的所有 tenant / shard 安装完成，且 base+1 未被 ring 覆盖 |
| 2 | 按 shard 扫描本地 HA 复制范围，删除 checkpoint 中没有出现的 object / segment；本地 checkpoint incarnation 更新为 leader incarnation，applied = base_seq |
| 3 | 清理完成后从 base+1 回放 WAL；base 之后新建的记录由 SET / MOUNT 重新加入 |
| 4 | merge 中断、会话超时、base+1 被覆盖 → 不清理，保留本地记录，重新 checkpoint |

> 清理是 HA 复制范围的权威替换：checkpoint 的 object / segment 集合就是“主有”的集合。无 completed replica 的对象不进入 checkpoint，因此备本地对应副本也会在完整 merge 后清理；如果这是不希望的行为，需要让 checkpoint 携带这类对象的元数据（不带 payload），把“删除”和“暂不可读”区分开。
>
> 前提：空 / 落后节点不能成为 checkpoint 提供者（同一 WAL 实例中较新的空状态除外：对象已被删除，序号仍可比较，见 04）。升主检查中的“本地无记录、对端有记录 → 让位”和空节点规则必须先于 checkpoint merge 生效；否则一个刚重启 / fail-open 空启动的 leader 会让备在完整 merge 后清掉唯一的数据副本。
>
> 清理是备本地 reconcile：不生成 WAL entry、不通知客户端；删除时一并更新派生状态（副本 buffer 归还 allocator，group 路由与成员、processing key、cache 计数同步更新）；配额与读租约不在备上维护，升主时重建配额、设全局租约下限（04 热备存储）。
>
> 实现上不保存 checkpoint 的 key 集合（只把 key 集合按 shard 拆开并不省内存，因为清理要等全部 shard 安装完成）。master 的热备存储（04）分两代：开始 merge 时把现有记录整体挪到一边，merge 进来的记录接管同 key 的对象、同 id 的 segment（从挪开的一边取走）；checkpoint 全部安装完成后，挪开的一边剩下的就是残留，整体销毁，不需要再扫描全部记录；merge 中断则并回（merge 进来的优先）。纯数据记录的存储（`LocalCheckpoint` 的默认存储，master 不用它保存备的记录）扫描两遍：merge 时给 checkpoint 中出现的每条记录打上本次同步的编号（每次开始 merge 时递增，中断的 merge 留下的旧编号自然不算数），安装完成后逐 shard 删除没有本次编号的记录。清理必须发生在 checkpoint 安装完成之后、base+1 回放之前（`LocalCheckpoint::EraseResiduals` 只在这两步之间执行）。

### WAL 回放（merge 之后）

| WAL 操作 | 处理 |
| --- | --- |
| SET / MOUNT / UPDATE | 新增或覆盖 |
| DEL | 删除 object |
| UNMOUNT | 删除 segment；扫描该 segment 上的 object replica，按主侧同一清理逻辑删除：部分 replica 删除则更新 object，最后一个 replica 删除则删除 object |

> UNMOUNT 的 object replica 清理由备 apply 时扫描推导，主侧不为受影响的 object 追加 SET/DEL。因此主侧 UNMOUNT 的 apply 也必须在 WAL append 前完成同一清理（apply-before-append），否则 checkpoint 扫描可能仍包含未清理 replica，merge 后重新带回。
>
> checkpoint 不表达删除；merge 未完成时 checkpoint 缺席不作为删除依据；完整 merge 完成后，本地有而 checkpoint 没有的 object / segment 作为残留清理删除。WAL 回放的 DEL / UNMOUNT 仍表达运行时删除。无 completed replica 的对象不进入 checkpoint。segment 与 object 使用同一 merge 规则；正常 eviction / lease 清理是独立规则。

### 序号比较

| 情况 | 判断 |
| --- | --- |
| 同 incarnation | 序号可直接比较；大者新 |
| incarnation 本身 | 新 WAL 实例创建时生成 UUID；只用于身份 / session，不比较大小 |
| incarnation 不同 | 序号不可比；不比较 UUID 大小；按 04 的规则判断谁服务。 |
| 本地序号更大但 incarnation 不同 | 不能判定本地领先；按 04 的规则处理 |

> 例：A 主 @100，B 备 @90。A 断网；B 从 90 升主（生成新的 incarnation）并写到 95。A 恢复后 A=100 属于旧 WAL，B=95 属于新 WAL；两个 incarnation 不同，序号不可比。A 作为备向当前 leader B 同步，不能按 100 > 95 认为 A 领先。

## 04 升主

![升主决策流程：campaign 成功后先关 ready，probe 对端比较 applied / has_data；本地落后则 Resign 让位并同步](../../image/simple-ha-promotion.svg)

### probe 响应

| 字段 | 用途 |
| --- | --- |
| has_data / key_count | has_data = key_count != 0；跨 incarnation 只用 has_data |
| applied_seq | 同 incarnation 序号比较 |
| incarnation | applied 状态对应的 WAL 实例；只判断是否相同，不比较大小；为空表示本地没有 WAL 状态（从未完成同步，也从未服务），两个空 incarnation 不算相同 |

> `GetState` 由 leader 和 standby 都响应（经复制端口，地址取自对端 presence key），用于 probe 对端 object 信息；`PullWal` 只由当前 leader 提供。probe 的 incarnation 是本地 applied 状态对应的 WAL 实例；候选者在确认服务前不生成新的 incarnation，因此同 incarnation 比较仍然有效。同步 session id 以 `BeginCheckpoint` 返回的 incarnation 为准。

### 升主前检查

probe 使用本地 checkpoint 的 incarnation（本地 applied 状态对应的 WAL 实例）；campaign 成功且确认服务后、创建新 WAL 实例前，才生成新的 incarnation（UUID）作为本任期 session id。检查发生在 campaign 成功、`ready=false` 之后；campaign 之前若 leader key 已存在，直接按 03 作为 standby 跟随，不进入本表。

> presence 静默时间：节点自己的 presence key 连续存在满一个 presence TTL（默认 2s）之后才 campaign；key 不存在或 etcd 确认不了它（向 etcd 查询该 lease 的剩余 TTL）时不 campaign，等待期间每个 campaign 间隔检查一次，满 2s 立即 campaign。原因：etcd 故障超过 presence TTL 时两个节点的 presence key 都会过期，etcd 恢复后两边各自重新注册；先抢到 leader key 的节点若在对端的 key 回来之前做升主检查，会找不到对端、不 probe 就 fail-open，丢掉只在对端的记录（11 实测：etcd 恢复后约 0.09s 就有节点以 `fail_open_serve` 接管，此时对端的 presence key 还要再过 0.1s 才重新注册）。等满 2s 时对端的 key 已经回来，按 04 检查表 probe 后由记录更新的一方服务。连续：同一个 lease 的 key 一直存在才算，etcd store client 重置后续用同一个 lease 的不重新计时；lease 过期后重新注册的 key 从注册时重新计时。影响：只在 key 刚注册时生效，即进程启动后、etcd 故障使 key 过期后的首次 campaign 多等约 2s；正常切主时备的 key 早已存在，campaign 前只多一次 etcd 查询，不受影响。局限：这是一个时间窗口，不是保证；对端在 etcd 恢复后比本节点晚 2s 以上才重新注册时（例如它到 etcd 的连接恢复更晚），本节点仍会找不到它而 fail-open。

| 检查 | 动作 |
| --- | --- |
| 同 incarnation、对端 applied 更大 | 让位 |
| 同 incarnation、对端 applied 不大于本地 | 本地服务（已持 leader key）；本地为空时（对象已被删除）同时空启动告警 |
| incarnation 不同、本节点无记录、对端有记录 | 让位 |
| incarnation 不同、本节点有记录、对端无记录 | 本地服务 |
| incarnation 不同、双方都有记录 | 不比较 UUID；本轮持 leader key 的一方服务，对端随后同步 |
| 双方都无记录 | 本地服务，空启动告警 |
| 对端 presence key 存在、RPC 失败 | 每 200ms 重试，最多到 presence 上限（默认 5s），到期 fail-open + degraded（见下） |
| 对端 presence key 不存在（不 probe）、本地有记录 | fail-open，用本地 checkpoint 服务 + 告警 |
| 对端 presence key 不存在（不 probe）、本地无记录 | 空启动，可用性优先 + 告警 |
| 本地 merge_complete=false（本地 checkpoint 未完成与对端的同步）、RPC 成功 | 对端有记录：让位，不比较 applied / incarnation（本地只是对端数据的不完整副本）；对端无记录：本地 checkpoint 服务 + degraded；RPC 失败时按上面 RPC 失败各行处理 |

> probe 比较：同 incarnation 先比 applied，大者胜，较新的一方为空（对象已被删除）也是如此；不同 incarnation 时，空 < 有记录，双方都有记录时由持 leader key 的一方服务（不比较 UUID），对端按当前 leader 同步。本地 merge 未完成时不做这些比较：merge 完成前本地的 applied / incarnation 仍是 merge 前的值，本地记录只是对端数据的不完整副本，因此对端有记录就让位，对端为空才用本地记录降级服务；这时对端就是本节点正在同步的一方，它停服 drain 后 merge 状态为完成，按其余规则自己服务。这样同一时刻最多一方让位，不会互相让位活锁；对端本地记录在同步前保留，完整 checkpoint merge 后按 03 节清理本地独有记录。
>
> presence key 存在但 probe RPC 不通：每 200ms 重试，最多等 `simple_ha_presence_max_wait_ms`（默认 5s），到期 fail-open + degraded，可用性优先，代价是可能缺对端未同步的记录。本节点已持 leader key，对端不可能同时提供服务；等待只为在 RPC 恢复后完成 probe，决定是否需要让位，不涉及防双主。设为 0 则一直重试（一致性优先），超过 30s 记录 ERROR 和 `simple_ha_peer_probe_stuck` 指标，运维按 runbook 处理。

merge_complete 是本地状态，不通过 probe 返回。

| 本地 | 对端 | merge_complete |
| --- | --- | --- |
| 空 | 空 | true |
| 空 | 有数据 | false，直到对端 checkpoint 全部 merge；本地无独有记录，无需 cleanup |
| 有数据 | 空 | true，完成 merge 后本地独有记录被清理，本地变为空；依赖对端 checkpoint 是权威快照 |
| 有数据 | 有数据 | true，仅当本地已包含对端 checkpoint 的全部 key / segment，且本地独有记录已清理 |
| merge 中断 | — | false；不做 cleanup |

> “有数据 | 空”的 true 表示 peer checkpoint 已完整安装；按残留清理规则，本地独有记录随后被删除，本地变为空。升主检查看到的是清理后的状态。
>
> presence key 表示进程存活并给出它的复制地址，不表示角色；进程退出后 lease 过期自动删除。升主时先查对端的 presence key：不存在就不 probe，直接 fail-open（本地有记录用本地 checkpoint，无记录空启动）；存在才按其中的复制地址 probe，probe 不通时用它区分“暂时网络不通”，等到上限。角色（是否 leader）从 etcd leader key 判断。代价：对端进程还活着、只是和 etcd 断开（presence 已过期）时不再 probe 它，可能缺它最后确认、本节点还没拉到的写（07 部分网络分区）。

### 让位动作

| 步骤 | 行为 |
| --- | --- |
| 1 | `ready` 保持 false；关闭本节点 checkpoint 会话 |
| 2 | 释放 leadership：停止 keepalive 并 revoke lease，etcd 立即删除 leader key；失败则停止续租，等 lease 自然过期（≤T），期间不服务 |
| 3 | 进入 standby，保留本地 checkpoint；按第 4 步同步完成前不重新 campaign，以下三种情况除外：对端 presence key 消失；无 leader 时 probe 到对端为空而本节点有记录（对端重启过，它 campaign 也会让位，继续等会两边互等）；无 leader 的等待超过 presence 上限（默认 5s，设为 0 时不适用；从让位或最后一次看到对端 leader key 起算）。例外时重新 campaign 并记 WARNING，是否 degraded 由升主检查表决定 |
| 4 | 等对端成为 leader 后，按 03 从对端 merge / 追 WAL；同步完成（完整 merge 对端新任期的 checkpoint，且 WAL 追平过一次）后才允许下一次 campaign，避免本节点追平前抢回 leadership、来回切换 |

> 让位在 `ready` 之前，不执行 Move-drain；本地 checkpoint 在 merge 前原地保留，完整 merge 后按 03 节清理本地独有记录。流程图是简化路径：“state valid”按本表理解为本节点按 04 的规则可以服务（同 incarnation applied 不落后，或不同 incarnation 持 leader key 方服务），不是仅指本地非空。

### 降备：Move-drain

| 步骤 | 行为 |
| --- | --- |
| 1 | 停 writer，等待已入队回调执行完 |
| 2 | 关闭本节点 checkpoint 会话 |
| 3 | 逐 shard 把 metadata 容器整体换进热备存储（见下节），对象不复制，副本的 buffer 地址不变；清掉只有 leader 才有的状态（soft pin、任务、动态副本），丢弃备不保留的副本（NoF、DFS、CXL） |
| 4 | 各内存 segment 的 allocator 连同已占地址一起移入热备存储，segment 从 serving 卸载；本地盘注册同样移入；PullWal 由当前 leader 提供，GetState 各节点均可响应 |

> Move-drain 是纯内存操作，不处理失败。drain 前关闭 checkpoint 会话，避免对端按旧 base 合并被截断的 checkpoint。

- 发现新 leader：不释放本地 checkpoint，按 03 的 merge 规则原地合并。
- 读租约：备不保存每个 object 的租约；升主时设一个全局租约下限 = 升主时刻 + 默认读租约，所有对象在此之前都视为有租约（`IsObjectLeaseExpired`），组对象自然共享；不逐个对象写租约。
- 扫描完成但 WAL 未追平：允许混合状态升主，记录 WARN 和 degraded 计数；缺失尾部不可恢复。

### 热备存储

备的本地 checkpoint 不存纯数据记录，而是直接维护 serving 同款结构，升主时整体换入 serving，耗时只与 shard、segment、client 数有关，与对象数无关（11 实测原做法 100 万对象需约 6s）。

| 项 | 做法 |
| --- | --- |
| 对象 | 与 serving 同类型的 1024 个 metadata shard（`ObjectMetadata`），按 leader 相同的 shard 规则存放；group 路由、processing key、cache 计数同步维护 |
| 内存副本 | 每个 segment 一个 offset allocator（只支持 offset，见 08），副本的 buffer 按 leader 给的地址用 `allocateAt` 占住；SET 时同地址的旧 buffer 直接复用 |
| 地址冲突 | leader 先释放地址、后写 WAL，另一个 shard 可能在这之间复用该地址并先写进 WAL。备占不上时先挂一个占位 buffer 并登记，等占用者的 DEL / 覆盖到达后再占；升主时仍有登记的，按 put 时间保留较新的一方 |
| UNMOUNT | 与 leader 相同：先丢 allocator，再清掉句柄失效的副本；本地盘按 owner client 清理 |
| 全量同步 | 开始 merge 时把现有记录整体挪到一边；merge 进来的对象接管同 key 的旧对象；安装完成后挪在一边的剩余部分即残留，整体销毁；merge 中断则并回（merge 进来的优先） |
| 升主 | 逐 shard swap 进 serving；segment 先 `MountSegment`，再用 `ReplaceAllocators` 换上已占好地址的 allocator；注册本地盘与 client；设全局租约下限 |
| 恢复出来的 client | 升主时加入存活集合并开始计时，同时标为待重新挂载（Ping 回 NEED_REMOUNT，让 client 重新挂载、重新发布传输层描述）。还没重新挂载的 client 在升主后的宽限期（`simple_ha_restored_client_grace_ms`，默认 60s）内不判定超时：老主卡死或整机宕机时连接不断开，store client 的心跳会卡在发往老主的 Ping 上，直到 RPC 超时（默认 30s）才发到新主。宽限期结束仍没回来的按正常流程卸载。不服务的节点不判定 client 超时：门禁关闭的 leader（失去 lease、卡死后恢复、正在升主）保留计时，随后降备或恢复服务；备直接丢弃过期的计时（没有 serving 状态；下次升主会给恢复的 client 重新计时），避免升主后集中过期、全量扫描一遍对象 |
| 降备 | 反向：metadata 容器与 allocator 整体换回热备存储 |
| 备上的后台线程 | eviction 线程在备上不运行（备上的内存用量包含热备存储的 allocator）；其余线程只处理 serving 结构，备上为空 |
| 未消除的 O(n) | 多 tenant 开启时升主仍全量重建配额（`RebuildTenantQuotaUsageFromMetadata`）；有地址冲突登记时升主扫描一次对象；降备清理 leader 状态是 O(n)，不在 crash 切换路径上 |
| 代价 | 备内存约为原纯数据记录的 1.7 倍；每条 WAL 的 apply 和全量同步的每条记录都要建对象、占地址（100 万对象的全量同步多约 3s，见 11） |

## 05 故障切换预算

| 参数 | 取值 | 约束 |
| --- | --- | --- |
| T：lease TTL | 4s | `simple_ha_lease_ttl_ms` 默认 4s；现有 HA 的 5s 不满足预算 |
| K：keepalive | ~1s | 2K < D < T |
| D：local serve deadline | 3–3.2s | 从最后一次成功续约起算；D < T 防双主；D > 2K 防误停 |
| P：感知 → ready | 0.5s | 备已在 campaign 队列 |
| R：ready → 路由 | 1s | 客户端 / LB 重试 |
| presence TTL | max(1s, min(4s, T/2)) | 先于 leader lease 过期 |
| peer probe | 两次，每次 200ms | presence 门控重试不计入单次 probe |
| promotion budget | 0.5s | 覆盖两次 probe、状态检查、状态切换与让位 release；presence 等待与 release 失败后的 lease 过期不计入；热备存储下升主与对象数无关（04 热备存储，100 万对象 0.22s，见 11） |
| pull interval | 1s | `--simple_ha_pull_interval_ms`；长轮询的最长挂起时长，以及拉取失败后的重试间隔（见 03 WAL 拉取） |
| pull max entries | 131072 | `--simple_ha_pull_max_entries`（1–1048576）；备一次拉取请求的最大条数，经 `PullWal` 请求的 `max_entries` 字段带给主，所以是备侧的配置。主按它返回，上限 1048576；老版本的主仍按 131072 截断；老版本的备总是请求 131072，`max_entries` 为 0 时主也按 131072 处理 |
| checkpoint session idle timeout | 30s | `simple_ha_checkpoint_session_timeout_ms` |
| restored client grace | 60s | `simple_ha_restored_client_grace_ms`；需大于 store client 的 RPC 超时（默认 30s，`MC_RPC_TIMEOUT_MS`）加心跳间隔 1s；0 = 只按 client TTL |
| presence 静默时间 | 2s | 等于 presence TTL，不单独配置；节点自己的 presence key 连续存在满这么久才 campaign（04）；只影响进程启动与 etcd 故障恢复后的首次 campaign |
| presence retry cap | 5s | `simple_ha_presence_max_wait_ms`；可用性优先：对端存活但 probe 不通时最多等这么久，到期 fail-open + degraded；让位后无 leader 也最多等这么久再 campaign；0 = 无限等待（一致性优先）；不小于 probe 超时 × 次数 |
| ring slots | 31,457,280 | `simple_ha_wal_slots`（1,048,576 × 30，与线上配置相同）；满时覆盖最旧 |
| checkpoint 同步 worker | 32 个 shard worker、2 个 segment worker，限速 5 GiB/s | `simple_ha_checkpoint_shard_worker_num`（主备同一个配置：备的拉取 worker 数、主的序列化线程数）、`simple_ha_checkpoint_segment_worker_num`（备侧 segment worker 数）、`simple_ha_checkpoint_pull_rate_mb`（03 checkpoint 并发拉取）；全量同步时长须小于 ring ÷ 峰值写入速率（线上 3,000 万条、50 万/s 时约 60s，按 40s 设计） |

- ring 按 entry 数计（31,457,280），entry 变长；不预分配固定 slot 字节；满时覆盖最旧，append 不会失败。
- 最坏（不含 frozen peer）：crash → 感知 4.7s（lease 在最后一次续约后 T 到期；etcd 每 0.5s 检查一次过期 lease，回收时删除 leader key；备经 watch 看到后 campaign ≤ 0.2s），感知 → ready 0.5s，ready → 路由 1s，合计 6.2s；crash 空窗 3.0–4.6s，分区空窗 1.1–2.3s（etcd 实测，见 11）。
- 分区空窗是老主停服到新主服务之间两边都不服务的时间：T − D（0.9s）之外，etcd 回收过期 lease 还有至多约 0.5s 延迟。1.1–2.3s 是改为一次性续约（见下一条）之前的实测：当时 etcd 只按整秒报告 lease 剩余时间（向下取整），老主比 lease 实际到期早至多 1s 停服；改后老主在最后一次续约发送后 D 停服，空窗预计约 0.9–1.4s（未实测）。
- 让位路径：本节点 release 后对端重新 campaign，额外 ≈ P + R；数据完整优先，不压缩该预算。
- D 从最后一次成功续约起算：每 min(K, 250ms) 发一次一次性续约，成功后更新 `serve_until = 发送时刻 + D`（服务端从收到续约时起重新计时，不早于发送时刻，所以 serve_until 至少比 lease 到期早 T − D）；写路径门禁检查该 deadline，到期立即 `ready=false`，不依赖 lease-loss 回调。任一时刻剩余的服务时间约为 D − 250ms − 续约往返，约 2.85s，能扛过 3 节点 etcd 杀主后的选主（实测 1.8–2.3s）。
- presence：进程级 key + 独立 lease，值为复制地址。升主先查对端 presence key：不在则不 probe，立即 fail-open；在则按其中的复制地址 probe，不通时重试到 presence 上限（`simple_ha_presence_max_wait_ms`，默认 5s，0 = 无上限），到期 fail-open + degraded。对端崩溃时 presence（TTL 2s）先于 leader key（4s）过期，接管时已不 probe。节点自己的 presence key 连续存在满 2s（静默时间）才 campaign：正常切主不受影响；etcd 故障超过 2s、恢复后两边的 key 都要重新注册，首次 campaign 多等约 2s，集群启动时同样多等约 2s。
- frozen peer（presence 在、probe RPC 不通）：默认等满上限 5s 后 fail-open + degraded，上限计入切换时间（感知 + 两次 probe 0.4s + 5s；presence_cap 实测服务端不可用约 8.7s，见 11）；上限设为 0 时安全优先、无限等待，不计入切换预算。
- 前提：etcd quorum 健康，keepalive p99 ≪1s；备健康、非空、不在全量 resync。

## 06 状态与不变量

| 信号 | 含义 |
| --- | --- |
| leader | leader key + lease 健康 |
| ready | 对外服务；且 now < last_successful_renew + D |
| serve | `leader && ready` |

| # | 不变量 |
| --- | --- |
| 01 | WAL 只记绝对 post-image：object 用 SET / DEL，segment 用 MOUNT / UNMOUNT / UPDATE；UNMOUNT 的 post-image 包含该 segment 上的 object replica 清理（apply 时扫描；主备都清理该 segment 的 allocator 上的副本，备在 apply SET 时按传输端点与地址范围把副本放进所属 segment 的 allocator，同一端点的地址同一时刻只属于一个 segment 时两者结果相同，例外见 07；主侧不追加受影响 object 的 SET/DEL）；可重复应用。 |
| 02 | checkpoint 带 base_seq；`BeginCheckpoint` 在 WAL 锁内取 base = last；索引分配与 append 同锁且 apply 先于 append，因此 base 之前的写都已进入 WAL；从 base+1 追。 |
| 03 | gap、session id 不一致或 incarnation 变化：作废会话，重新 checkpoint，merge 后再追。 |
| 04 | incarnation 变化 = 换了 WAL 实例 / 同步 session，不能盲信索引连续；incarnation 是新 WAL 实例创建时生成的 UUID，不比较大小。 |
| 05 | ring 覆盖 pull 间隔、备短暂停机与全量扫描耗时；按 `simple_ha_wal_slots`（31,457,280）定容；满时覆盖最旧。 |
| 06 | 领导权跟数据走；本节点 presence key 连续存在满静默时间（2s）才 campaign；升主前按对端 presence key 中的复制地址 probe 对端；key 不在不 probe、立即 fail-open；key 在而 probe 不通就重试到上限（默认 5s，0 = 无上限）；上限到期 fail-open 必须 degraded + 告警。 |
| 07 | checkpoint / WAL 只由 leader 提供；只有 `leader && ready` 接流量。 |
| 08 | 空 = 本地 checkpoint 的 key count = 0。 |
| 09 | 最后一次成功续约后 D 内必须停服（即使尚未检测到 lease 丢失）；降备时把 serving 状态 move 到本地 checkpoint；发现新 leader 原地 merge，不释放本地记录。 |
| 10 | 全量扫描按 tenant / shard 分批；批次间不做 checkpoint 隔离；先扫完再回放；shard 可由多个 worker 并发拉取、合并，同一时刻一个 shard 只在一个 worker 上，全部完成后才回放。 |
| 11 | 升主时设全局读租约下限（升主时刻 + 默认读租约），所有对象在此之前视为有租约；组对象共享。 |
| 12 | 全量同步未完成（merge 未完成）时，对端可达且有记录则让位，对端为空或按 presence 规则判定不可达时允许升主；merge 完成但 WAL 未追平时允许混合状态升主；两者都记录 degraded 指标并告警；不承诺跨 key 一致性。 |
| 13 | Move-drain 逐 shard 把 metadata 容器整体换入热备存储，allocator 随之移入；对象不复制，峰值 1x。 |
| 14 | checkpoint 包含 object + segment，不含删除操作；merge 是并集 + 同 key peer wins；merge 未完成时 checkpoint 缺席不删除本地；完整 merge 完成后，本地有而 checkpoint 没有的 object / segment 作为残留清理删除；WAL 回放中的 DEL 删除 object，UNMOUNT 删除 segment 并触发该 segment 上 replica 清理（最后一个 replica 删除 object）；正常 eviction / lease 清理不受此限。 |
| 15 | 本地 checkpoint 的 applied seq 不能和新主直接比较；第一次接触 leader 先 merge checkpoint。 |
| 16 | 只向当前 leader 的 session（`BeginCheckpoint` 返回的 incarnation）merge；session id 不一致 → leader 返回 `UNAVAILABLE_IN_CURRENT_STATUS`（session 失效），备重新 `BeginCheckpoint`；不按 UUID 大小判断新旧。 |
| 17 | 升主 probe 比较：本地 merge 未完成且对端有记录时让位；否则同 incarnation（非空）比 applied，大者胜；不同 incarnation 时空 < 有记录，双方都有记录时持 leader key 的一方服务；同一时刻最多一方让位。 |
| 18 | checkpoint 会话 30s 空闲超时；超时后旧 checkpoint_id 作废。 |
| 19 | `BeginCheckpoint` 返回 leader incarnation 作为 session id；`CheckpointChunk` / `PullWal` 请求都带该 id；leader 发现自己 incarnation 与请求不一致 → `UNAVAILABLE_IN_CURRENT_STATUS`（session 失效）；备作废会话，重新 `BeginCheckpoint`。 |

## 07 故障与代价

| 场景 | 行为 | 数据影响 |
| --- | --- | --- |
| 主进程崩溃 | 备升主 | 丢未复制尾部（备追平时约一个往返加一次 apply） |
| 主进程卡死或主机宕机（连接不断开） | 备升主；store client 经 leader watch 立刻切到新主，但心跳线程卡在发往老主的 Ping 上，直到 RPC 超时（默认 30s）才发到新主。新主对升主恢复、还没重新挂载的 client 在宽限期（默认 60s）内不判定超时；卡死的老主恢复后不判定 client 超时，随后作为备重新同步 | 同主进程崩溃；切换中真正死掉的 client 要到宽限期结束才卸载，期间读它上面的对象失败 |
| 备落后被 ring 覆盖 | 进程内重装 → 重新全量 checkpoint | 主 checkpoint 内不丢；本地独有记录在完整 merge 后清理；备短暂不可用 |
| 全量同步完成、WAL 未追平即升主 | 混合状态服务；degraded 告警 | 丢扫描后未复制的写；无跨 key 一致性 |
| 全量同步未完成（merge 中断）时抢到 leader key，如同步期间主短暂续不上 lease | 对端可达且有记录：让位，由对端服务，本节点随后重新同步；对端为空：本地记录服务 + degraded；对端不可达：按 presence 规则等待或 fail-open + degraded | 对端可达时不丢；对端为空或 fail-open 时丢未 merge 的部分与同步开始后的写 |
| 部分网络分区：老主与 etcd 不通、与备互通，备落后（同 incarnation applied 更小）或 merge 未完成 | 老主在 D 内停服；它的 presence key（TTL 2s）先于 leader key 过期，备抢到 key 时找不到它，不 probe，用本地记录 fail-open + degraded 服务（merge 未完成时只服务已 merge 的部分；老主 presence 偶尔还没过期时先 probe、让位，过期后再接管）；老主恢复 etcd 后作为备全量同步 | 丢老主最后确认、备还没拉到的写（长轮询下通常只有在途的那次应答；merge 未完成时丢未 merge 的部分）；不再反复让位 |
| 主重启空 / 两边重启空 | 让位 / 空启动告警；空节点不得成为 checkpoint 提供者 | 丢尾部 / 全丢（全内存） |
| 从现有 HA 不改参数滚动升级 | 先升级的节点跟随旧版 leader，旧版没有 presence key，无从同步；旧版 leader 退出后它空启动接管，另一节点升级后全量同步 | 升级时内存中的记录丢一次，与现有 HA 的一次切主相同；之后切主保留记录 |
| 全量扫描慢于 ring | 拉取期间一发现 base+1 被覆盖就中止，退避重试；开始同步前估算时长超过 ring 能撑的时长时告警；处理：调高 checkpoint 拉取并发 / 速率、扩 ring（03 checkpoint 并发拉取） | 主 checkpoint 内不丢；本地独有记录在完整 merge 后清理；可能反复重装 |
| 主备短暂断连 | 重连后追 WAL | 不丢；延迟增加 |
| 使用 NoF SSD 池（`USE_NOF`）、DFS 副本（`MOONCAKE_ENABLE_DFS`）或 CXL 时切主 | 新主不恢复 NoF 段与 NoF 副本、DFS 副本、CXL 段，丢弃并计数；NoF 池由一次性的 `mooncake_ssd_register` 注册，切主后需要运维重新注册；DFS 的分配器状态本就不随切主恢复（DFS 文档的既有限制），恢复其副本会让新分配覆盖已有区间，因此不恢复 | 这些副本丢失；只剩这些副本的对象丢失（数据仍在 SSD / DFS 上但不再被引用）；重新注册前新写入拿不到 NoF 副本 |
| 开启多 tenant（`enable_multi_tenants`）时切主 | 配额策略（tenant → quota）只在进程启动时从 connector 加载一次；leader 写入的新策略存进 connector 并在本机生效，备不重新加载，升主后沿用自己启动时读到的策略，直到进程重启（现有 HA 每个任期新建 MasterService，会重新加载）；配额用量在升主时按对象重建 | 记录不丢；新主可能按过期的配额准入或拒绝写入，见 12 |
| 客户端请求发到备节点（如切主后仍连着老主） | 备节点不监听客户端 RPC 端口，连接被拒绝；客户端按原有的连接失败路径重连 leader，与现有 HA 相同 | 不丢；请求失败后重试 |
| leader incarnation 变化 / session id 不一致 | leader 返回 `UNAVAILABLE_IN_CURRENT_STATUS`（session 失效）；备重新 `BeginCheckpoint` | 同步短暂中断；完整 merge 后清理本地独有记录 |
| 对端进程存活但 probe RPC 持续不通 | 默认等满上限 5s 后 fail-open + degraded；上限设为 0 时一直等待 | 默认可能缺对端未同步的记录；设为 0 时不丢、期间不可用 |
| 让位后对端存活（presence key 在）却一直不接管 | 默认无 leader 满 5s 后重新 campaign：对端可达且记录更新则再次让位，不可达则再等满上限后 fail-open + degraded；上限设为 0 时一直等待 | 对端可达时不丢、期间不可用；fail-open 时缺对端未同步的记录；设为 0 时不丢、期间不可用 |
| 老主脑裂后重连 | 停服保留本地 checkpoint，merge 新主 checkpoint | ack 写被覆盖 / 回退；完整 merge 后本地独有 key 清理，merge 未完成保留 |
| 在任主丢 lease 且对端不可达 | 用自己本地 checkpoint 升主 | 丢本地 WAL 未覆盖尾部 |
| 两个节点都与 etcd 断开（etcd 故障）后恢复 | leader 在 D 内停服，期间无人服务；etcd 恢复后两边重新注册 presence key，各自等满静默时间（2s）再 campaign；先 campaign 的一方 probe 到对端，记录更新的一方服务（另一方让位） | 不丢；etcd 恢复后约 2.2s 才服务。对端比本节点晚 2s 以上重新注册时仍会不 probe 就 fail-open，丢只在对端的记录 |
| 优雅卸载宽限期内切主 | 宽限期的开始（`GRACEFULLY_UNMOUNTING` 与截止时间）不复制，到期完成时照常写 UNMOUNT；新主上该 segment 为正常状态，继续接收新分配，不会到期卸载；客户端轮询超时后放弃 | 已有数据不丢；卸载意图丢失，空间要到客户端退出、心跳超时后才释放 |
| client 崩溃（或退出时仍有 segment 在优雅卸载宽限期内）后，在旧 client 心跳超时前以同一端点重新挂载，地址与旧 segment 重叠 | master 挂载只按 segment id 判重（沿用现有行为），新旧 segment 并存到旧 segment 卸载；卸载时主侧按 allocator 只清理旧 segment 的副本，备侧在 apply 时按端点与地址范围归属副本，新 segment 上与旧 segment 地址重叠的副本可能被归到旧 segment，随旧 segment 一起清理 | 主备不一致：切主后这些对象少副本或缺失，不会读错；重叠期间主节点自身的行为与不开 HA 相同 |

> 丢窗口 = 已 ack、未复制的尾部（备追平时约一个往返加一次 apply）+ 脑裂期间老主 ack 的写。ring 覆盖本身不丢历史，只触发重同步；完整 merge 后的残留清理会删除主 checkpoint 没有的本地记录（见 03 节）。

## 08 模块边界与工程实践

| 项 | 约束 |
| --- | --- |
| 代码位置 | `mooncake-store/{include,src}/ha/simple_ha/` |
| 共享路径 | 已确认：配置透传、WAL writer 初始化、写路径接入（apply 后在同一 WAL 锁内分配索引并 append）、move-drain 与升主（热备存储换出 / 换入 serving 结构）、全局读租约下限、RPC 注册、错误码、etcd / 管理面。热备存储（04）的共享路径改动：`OffsetAllocator` / `OffsetBufferAllocator` 新增 `allocateAt`（按地址占用，与 `allocate` 同样取整、同样计入指标）与 `EnableFreeRegionIndex`（空闲块地址索引，默认关闭，只有热备存储打开，不开时分配路径不变）；`AllocatedBuffer::belongsTo`；对象租约判断统一走 `MasterService::IsObjectLeaseExpired`（对象租约过期且已过全局下限；下限默认为最小值，未开启 Simple HA 时与原判断相同）；eviction 线程在 `SimpleHAServeAllowed()` 为 false 时跳过（未开启 Simple HA 时恒为 true）；client 超时线程（`ClientMonitorFunc`）在 `SimpleHAServeAllowed()` 为 false 时不判定超时（备节点丢弃过期的计时），并对升主恢复、还没重新挂载的 client 在宽限期内推迟判定（未开启 Simple HA 时门禁恒为 true、宽限期结束时刻为最小值，行为不变）；热备存储需要访问 MasterService 的私有 serving 结构，声明为其嵌套类 `MasterService::SimpleHAHotStore`，实现在 `ha/simple_ha/simple_ha_hot_standby.cpp`。选主复用的 HA 组件改动（回归测试见下）：`HABackendSpec::lease_ttl`（默认 0 = 后端默认 5s，行为不变）；`LeaderCoordinator::GetLeaseRemaining`（默认返回不支持）；etcd / redis / k8s 后端实现 TTL 配置与剩余 lease 查询（redis 用 PTTL，k8s 用 Lease 的 RenewTime）；k8s wrapper 新增 `K8sLeaseGetRemaining`；`master.cpp` 的 HA 后端告警与 Simple HA 后端配置接线；启动参数（改变既有行为，用户决定，见准则 01 的 2026-10-28 修订）：`enable_simple_ha` 默认 true，`enable_ha=true` 时默认运行 Simple HA（`DecideSimpleHAMode` 判定，`FinalizeSimpleHAConfig` 随后把 `enable_ha` 置为 false，其余启动流程即 Simple HA 模式），`enable_oplog`、`enable_snapshot` / `enable_snapshot_restore`、非 offset allocator、非 etcd 后端或未编译 etcd 时仍运行现有 HA 并告警；`simple_ha_lease_ttl_ms` 默认改为 4000；`simple_ha_peer_address` / `simple_ha_peer_replication_address` 已删除；新增 `simple_ha_replication_address`；对端发现用 `EtcdHaKvBackend::Range` 列出 presence key；serve gate 覆盖到 task（Copy / Move / Query / Fetch / MarkComplete）、segment / NoF 状态查询、BatchQueryIp、drain job 与 tenant quota 策略写入，非服务节点的 Ping 返回 `UNAVAILABLE_IN_CURRENT_STATUS`（GetFsdir / GetStorageConfig 是静态配置，不加门禁）；管理面（admin server）的可用性与运行状态跟随 Simple HA 角色；`LocalSsdManager::IsOffloadingEnabled`；RPC 注册拆为 `RegisterClientRpcService` 与 `RegisterSimpleHAReplicationRpcService`（`RegisterRpcService` 仍注册两者，原调用方不变），Simple HA 的客户端 RPC 端口只在服务时监听（见 01），不开 HA（`enable_ha=false`）或 `enable_simple_ha=false` 时的启动路径与原来完全相同；门禁仍保留，覆盖监听开启前、关闭前的短窗口；`RemoveAll` 的返回值是标量，被拒时在 RPC 层失败（客户端得到 `RPC_FAIL`，与连不上 master 时相同），不再返回 0，管理面的 remove_all 被拒时返回 503；`MasterService::SimpleHAServeAllowed` 改为公有；`HAMetricManager::serialize_metrics` 末尾追加 Simple HA 指标（未开启 Simple HA 时为空，输出不变，见 10）；`PullWal` 改为回调式 handler、请求增加 `wait_ms`（两节点需同版本），`SimpleHAWal` 每次 append 后多一次原子读（03 WAL 拉取）；`CheckpointChunk` 改为回调式 handler，序列化交给常驻的序列化池，`SerializeSimpleHATenantShard` 在 shard 读锁内直接复制成传输结构、锁外编码，请求与响应格式不变（03 checkpoint 并发拉取）；热备存储支持多个 worker 按 shard 并发合并（计数改为原子汇总，group 路由与本地盘用量加锁，见 03）；新老版本可以互相同步（03 新老版本混部）。回归：`high_availability_test`（etcd / redis 的 lease 测试与既有 master view 测试）、`ha_backend_availability_test`、`leader_label_reconciler_test`、k8s-lease 的 `TestGetLeaseRemaining`、`offset_allocator_test` 与 `buffer_allocator_test`（`allocateAt` 与空闲块地址索引） |
| 改动方式 | Simple HA 专有的逻辑、状态与数据结构放在 `ha/simple_ha/`；接入 MasterService 等现有文件以薄接入为主（注册、调用点、编排）；复用既有组件时在原组件上做向后兼容的扩展，不在 `ha/simple_ha/` 里另写一份 |
| 写路径接入点 | 所有产生 WAL entry 的路径：object SET / DEL、segment MOUNT / UNMOUNT / UPDATE，含 eviction / lease 清理；UNMOUNT 的 object replica 清理由 apply 时扫描推导，主侧不为受影响 object 追加 SET/DEL；UPDATE 目前由 local disk 注册的容量上报与 offloading 开关变化产生（记录本身只有这两项可变）；同一 client 的 local disk 注册 / 注销 / 过期 / 更新按 client 串行化到追加 WAL，保证 WAL 顺序与 apply 顺序一致；读路径、扫描不接入 |
| incarnation | 新 WAL 实例创建时生成 UUID；只作 WAL 实例 / session id，不持久化、不比较大小 |
| memory allocator | 只支持 `memory_allocator=offset`（默认值）：备要在 segment allocator 中按地址占住 leader 分配的每个 buffer，只有 offset allocator 能做到；配置为 cachelib 时 `enable_ha` 的 master 运行现有 HA（启动 WARNING），Simple HA 的 MasterService 构造时也会拒绝 |
| 复用 | 默认复用既有组件（准则 05）：选主 / lease 复用 `ha::LeaderCoordinator`，跟随时用其 `WaitForViewChange` 等待 leader key 变化（etcd 为 watch，redis / k8s 为 200ms 轮询），Simple HA 只保留 presence（仅 etcd，兼作对端发现，因此 Simple HA 只用 etcd 后端）与 serve deadline 推导；新建同类机制时在本文写明原因 |
| 编译并发 | ≤ `nproc/2`，避免编译期 OOM |
| PullWal | 请求带 session id + seq + `wait_ms`；单次响应最多 131,072 条 entry（约 128K），且不超过 `last - first + 1`；超时为 `wait_ms + 5s`；追平时长轮询（03 WAL 拉取）；后续按字节分页 |

## 09 落地计划

按里程碑交付，每个里程碑的出口标准通过后再进入下一个；测试随里程碑并行，不集中到最后。实现按 08 的改动方式：Simple HA 专有逻辑放 `ha/simple_ha/`，既有组件优先复用；共享路径改动点维护在 08。

### 09.1 里程碑

| # | 里程碑 | 依赖 | 出口标准 |
| --- | --- | --- | --- |
| M1 | 骨架与本地 checkpoint | — | 配置校验 / 状态迁移 / 容器单测通过；关闭开关时零行为变化 |
| M2 | WAL ring 与写路径 | M1 | ring / 并发 / 幂等单测通过；全部写路径产生预期 entry；PullWal gap 行为符合 03 |
| M3 | checkpoint、merge 与残留清理 | M2 | 空备在持续写下追平；会话替换 / 超时 / 中断不清理 / 覆盖不清理 / 空 peer 清理用例通过 |
| M4 | presence、probe 与升主 | M1、M3 | 04 决策表全覆盖；分区 / frozen peer 下不双主；让位后可按 03 追平；切换预算符合 05（不含 frozen peer） |
| M5 | Move-drain、升主与租约 | M3、M4 | drain 不复制对象（峰值 1x）；升主耗时与对象数无关；全局读租约下限正确；混合状态升主带 degraded |
| M6 | 可观测性与 runbook | M1–M5 | 指标 / 日志 / runbook 评审通过 |
| M7 | 测试与验收 | M2–M6 | 不变量 01–19 与 07 故障矩阵逐条有覆盖 |
| M8 | checkpoint 并发拉取 | M7 | 1 亿对象的全量同步在生产规格主机上 ≤ 40s（备为空）、≤ 60s（备有约 1 亿条残留）；持续写入下一次收敛，`simple_ha_ring_overruns_total` 不增长（03 checkpoint 并发拉取） |

**M1 骨架与本地 checkpoint**：

- 新增 `mooncake-store/{include,src}/ha/simple_ha/`；配置结构、校验与开关：`enable_simple_ha`（默认 true，随 `enable_ha` 生效，见 01 启用与升级）、本节点的客户端 / 复制地址（不配置对端）、`simple_ha_pull_interval_ms`（1000）、`simple_ha_wal_slots`（31,457,280）、lease TTL（默认 4s）、serve deadline D（3–3.2s）、`simple_ha_checkpoint_session_timeout_ms`（30000）、`simple_ha_restored_client_grace_ms`（60000）、`simple_ha_presence_max_wait_ms`（5000；0 = 无限）。
- 状态机：角色（standby / candidate / leader）、`ready`、`serve_until`、`merge_complete`、degraded 标记；迁移互斥与锁顺序约定。
- 本地 checkpoint 容器：object / segment 记录、`applied`、本地 checkpoint incarnation（下次升主 probe 用）、`merge_complete`；merge、replay、drain、升主共用同一容器；记录的存放方式可替换，master 上是热备存储（M5，04）。
- 线程模型与关闭顺序：pull loop、keepalive、checkpoint 会话清理互不阻塞；进程重启丢失 object 信息属于可接受损失。

**M2 WAL ring 与写路径**：

- ring：seq 为 uint64，从 1 开始且不认为会溢出；`slot = (seq - 1) % simple_ha_wal_slots` 且不跨 RPC 传输，entry 带自身 seq 校验；entry 变长、按 entry 数计容（不预分配固定 slot 字节）；维护 `first` / `last`；满时同锁覆盖最旧 slot，append 不失败；entry 编解码只记绝对 post-image。
- 写路径：apply 后在同一 WAL 锁内分配索引并 append；apply 失败不分配索引、不 append、不 ack；立即 ack，不等备、不做 group commit；UNMOUNT 的 replica 清理在 append 前由 apply 扫描推导，不为受影响 object 追加 SET / DEL。
- `PullWal`：只由 leader 提供；请求带 session id + `from_seq` + `wait_ms`；响应 `next_seq` / `last`；单批 ≤131,072 条且 ≤ `last - first + 1`；锁内校验并取 entry 不可变引用，序列化在锁外；超时 `wait_ms + 5s`；追平时长轮询（03 WAL 拉取）；leader 不保存每个备的游标；gap、`from_seq > last + 1`、session id 不一致按 03 处理。
- 备 pull loop：1s 间隔，整批 apply 成功后推进 `applied = next_seq - 1`；失败按旧 `from_seq` 重拉，可重复应用；备不参与写、不提供读；session id 由 M3 的 `BeginCheckpoint` 提供。

**M3 checkpoint、merge 与残留清理**：

- `BeginCheckpoint`：WAL 锁内取 `base_seq = last`，返回 checkpoint_id / incarnation（session id）/ base_seq / segments；segment 在 base 之后取快照；单 active 会话，新的 `BeginCheckpoint` 替换当前会话（旧 checkpoint_id 作废，见 03 并发）；30s 空闲超时（自 `BeginCheckpoint` 或最后一次 `CheckpointChunk` 起算，处理中的请求不计），超时释放 staged buffer 并作废旧 checkpoint_id；只追 WAL 时可以不取 Chunk，会话按超时释放。
- 扫描：tenant 排序 → 1024 shard；shard 读锁内序列化到临时 buffer，`CheckpointChunk` 按 offset 分页发送，发送期间不持 shard 锁；有 completed replica 才序列化；一次只 stage 一个 shard，同游标重试 / 后续 offset 复用，切换游标或超时释放（M8 起新备整 shard 一次取回；会话只在按 offset 分页时保留一个 shard，兼容老版本备，见 03 checkpoint 并发拉取）。
- `CheckpointChunk`：校验 session id、checkpoint_id、tenant / shard / offset；session id 不一致返回 `UNAVAILABLE_IN_CURRENT_STATUS`；无效游标或会话作废。
- merge：直接 merge 到本地 checkpoint；checkpoint 只含 object / segment 记录，不含删除；同 key peer wins，本地独有记录先保留；不保存 checkpoint 的 key 集合（热备存储开始 merge 时把现有记录挪到一边，安装完成后剩下的整体销毁；纯数据记录的存储用同步编号标记、安装后删除未标记的，见 03）；清理时一并更新派生状态，不生成 WAL entry、不通知客户端；完整安装且 base+1 未被覆盖后先残留清理，再更新本地 checkpoint incarnation、`applied = base_seq`，最后从 base+1 回放，不边扫边回放。
- 回放：SET / MOUNT / UPDATE 新增或覆盖；DEL 删除 object；UNMOUNT 删除 segment，并按主侧同一逻辑扫描该 segment 上的 object replica（部分 replica 删除则更新 object，最后一个 replica 删除则删除 object）。
- 失败：merge 中断 / 会话超时 / base+1 被覆盖 → 不清理、保留本地记录、从 checkpoint 头重新拉取（不续传），backoff 重试，不退出进程。

**M4 presence、probe 与升主**：

- 选主与 lease：经现有 HA 的 `ha::LeaderCoordinator` 适配为 Simple HA 的选主接口（对端发现依赖 etcd 的 presence key，因此只用 etcd 后端）；leader key 即 `master_view`，HA 客户端据此跟随切主；T=4s（默认值），keepalive ~1s；serve deadline 由一次性续约（`RenewLeaseOnce`，etcd 为 `KeepAliveOnce`，单次最多等 1s）推导：每次成功续约更新 `serve_until = 续约发送时刻 + D`（D=3–3.2s）；不支持一次性续约的后端按其报告的剩余 lease（`GetLeaseRemaining`）推导；写路径门禁检查 `leader && ready`，`ready` 包含 `now < last_successful_renew + D`，到期立即 `ready=false`，不依赖 lease-loss 回调。
- presence：进程级 key + 独立 lease，TTL `max(1s, min(4s, T/2))`；只表示进程存活，不表示角色。
- `GetState`：leader 与 standby 都响应（经复制端口）；返回 has_data / key_count / applied_seq / incarnation；incarnation 为本地 applied 状态对应的 WAL 实例。
- 监听：复制端口（`simple_ha_replication_port`，默认 `rpc_port + 1`；复制地址写进本节点 presence key，对端从中读取）始终监听，只注册 probe / checkpoint / WAL pull；客户端 RPC 端口只在服务时监听，备节点上客户端请求在传输层失败，与现有 HA 一致。
- campaign：本节点 presence key 连续存在满静默时间（presence TTL，2s）才 campaign，key 是否存在向 etcd 确认（lease 剩余 TTL）。
- probe：先查对端 presence key，不存在就不 probe，立即 fail-open + degraded；存在则按其中的复制地址 probe 两次、每次 200ms，不通再查一次 key（已过期就 fail-open），仍在则每 200ms 重试，最多 `simple_ha_presence_max_wait_ms`（默认 5s），到期 fail-open + degraded（设为 0 时不设上限，超过 30s 记 ERROR + `simple_ha_peer_probe_stuck`）。备跟随 leader 时按 leader key 中的地址找到它的 presence key，从其复制地址同步；还没有 presence key 时（如旧版 leader）每次循环重试。
- 升主：campaign 成功且 `ready=false` 后按 04 检查表决策，覆盖同 / 异 incarnation、空 / 有记录、merge_complete、RPC 失败、fail-open；“本地无记录、对端有记录 → 让位”和空节点规则先于 checkpoint merge 生效；确认服务之后、创建新 WAL 实例之前生成新 incarnation。停止跟随时不等待在途的同步 RPC（冻结或分区的老主会让它挂到超时，最长 30s），已停止的同步不再写本地 checkpoint，在途的 checkpoint merge 作废；probe 两次尝试按开始时间间隔 probe 超时，超时的 probe 后不再额外等待。
- 让位：按 04 动作表保持 `ready=false`、关闭 checkpoint 会话、停止 keepalive 并 revoke lease；revoke 失败则停止续租、等 lease 自然过期（≤T），期间不服务；随后按 03 merge / 追 WAL；同步完成（完整 merge 对端新任期的 checkpoint 且 WAL 追平过一次）前不重新 campaign，对端 presence key 消失、对端重启后为空或无 leader 超过 presence 上限（默认 5s）除外。

**M5 Move-drain、升主与租约**：

- 热备存储（04）：备 apply 的记录直接存成 serving 同款结构（metadata shard、按地址占好 buffer 的 segment allocator、group 路由）；只支持 offset allocator（08），offset allocator 新增按地址占用 `allocateAt`；处理 WAL 顺序与地址复用顺序不一致时的地址冲突。
- 降备：停 writer、等待已入队回调、关闭 checkpoint 会话；逐 shard 把 metadata 容器整体换入热备存储，allocator 随之移入，对象不复制（峰值 1x）。
- 升主：热备存储逐 shard 换入 serving，segment 挂载后换上已占好地址的 allocator，耗时与对象数无关；设全局读租约下限（升主时刻 + 默认读租约），组对象自然共享，不逐个对象写租约；扫描完成但 WAL 未追平时允许混合状态升主，记 WARN + degraded 计数，缺失尾部不可恢复，不承诺跨 key 一致性。保留内存、DISK、LOCAL_DISK 副本；NoF 段与 NoF 副本、DFS 副本、CXL 段不恢复（这些副本在备 apply 时丢弃，这些段在升主时丢弃，都在升主时计数，见 07）。
- 路由：非 leader / 未 ready 统一返回现有语义合适的错误码；客户端沿用现有 LB / 重试，不改变客户端行为。

**M6 可观测性与 runbook**：

- 指标：角色 / ready / serve_until、applied 与 first / last 的差距、pull 错误与重同步次数、checkpoint 进度与 merge_complete、残留清理数量、session 失效次数、ring 覆盖次数、degraded、`simple_ha_peer_probe_stuck`。
- 日志：状态迁移、让位、fail-open、空启动、清理摘要、会话作废原因。
- 管理面与 runbook：复用现有 HA 状态接口暴露 Simple HA 状态；runbook 覆盖空启动、probe stuck、反复重装、degraded、ring 定容、etcd quorum 异常。

**M7 测试与验收**：

- L1：状态机、ring、checkpoint、merge、probe、让位、session id、UNMOUNT replica 清理、残留清理、配置校验；测试放在 `mooncake-store/tests/ha/simple_ha/`，沿用 `add_ha_test`。
- L2 e2e：crash、分区、presence、frozen peer、混合状态升主、大 ring / 全量扫描、多 tenant、会话超时、session id 不一致重同步、会话替换、merge 中断不清理、空 peer 清理、base+1 覆盖不清理。
- 性能与验收：写路径 WAL 开销、checkpoint 扫描对读路径的影响、大规模 drain 耗时、ring 定容与内存占用；编译并发 ≤ `nproc/2`；06 的 19 条不变量与 07 的故障矩阵逐条映射到测试用例，缺口需显式记录后再放行。

**M8 checkpoint 并发拉取**：

- leader：`CheckpointChunk` 回调式 handler + 常驻序列化线程（`simple_ha_checkpoint_shard_worker_num` 个，线程都忙时请求排队等待，不回 busy）；序列化不持会话锁与 `simple_ha_state_mutex_`，回包前复核会话；`SerializeSimpleHATenantShard` 锁内复制成传输结构、锁外编码；请求的 `max_bytes` 不小于 shard 时整 shard 返回，否则按 offset 分页并在会话中保留该 shard（兼容老版本备）。
- 新配置（都有默认值，不配置即可使用）：`simple_ha_checkpoint_shard_worker_num`（32，主备同一个配置：备的拉取 worker 数、主的序列化线程数；升级等原因主备的值可能暂时不同，结果都正确）、`simple_ha_checkpoint_pull_rate_mb`（5120，即 5 GiB/s；0 = 不限；备的拉取限速，MiB/s）。
- 备：每次同步创建的 worker + 调度点（主动派发、先消费后还款的流控、首轮派满）；worker 请求带派给它的 tenant / shard，`max_bytes` 设为上限；同步代号，停止不等在途 RPC；拉取期间每 2s 检查 base+1；开始前按 ring 估算告警。注：worker 按次创建与设计（备侧常驻池）不符，待修正，见 03"checkpoint 并发拉取"中的"worker 数"。
- 多线程合并：同步门禁与 `LocalCheckpoint` 改读写锁、按 shard 批量写入；热备存储计数原子汇总、group 路由与本地盘用量加锁、等待占地址的副本收尾时串行重试；残留清理按 shard 交给同步 worker 并行，没有本地盘时跳过用量重算。
- 测试：L1 覆盖调度点（派发条件、还款、定时器、首轮突发、失败中止、代号过期丢弃）、并发合并与串行合并结果一致（含 group 对象、本地盘副本、地址冲突）、leader 序列化线程（线程都忙时排队、会话作废回 session 失效、降备不等序列化、按 offset 分页时只序列化一次）、新老版本混部（新主 + 老备按 4 MiB 分页、老主 + 新备并发请求，结果一致）；L2 在持续写入下对 1 亿对象（生产规格主机）测备为空与有残留两种全量同步，记录耗时、leader CPU 与 shard 读锁持有时间、写入 p99 增量、回放速率；`scan_overrun` 预期改为写入期间一次收敛。

### 09.2 顺序与并行

M1 完成后 M2 与 M4 的选主 / lease 骨架可并行，M4 的 probe / 升主部分依赖 M3；M3 依赖 M2；M5 依赖 M3 + M4；M6 随各里程碑补指标；M7 从 M2 开始持续；M8 在 M7 之后单独交付，leader 序列化池与备的多线程合并可并行开发。`12 后续工作` 中的各项不在本计划内。

## 10 运维：指标、日志与 runbook

### 指标

开启 Simple HA 后，管理面 `/metrics` 在现有 HA 指标之后输出以下指标；不开 Simple HA 时不输出。计数器从进程启动起累计。

| 指标 | 类型 | 含义 |
| --- | --- | --- |
| `simple_ha_role` | gauge | 0 = standby，1 = candidate，2 = leader |
| `simple_ha_ready` | gauge | 1 = 正在服务 |
| `simple_ha_serve_remaining_ms` | gauge | 距本地 serve deadline 的剩余时间；不服务时为 0 |
| `simple_ha_degraded` | gauge | 1 = 以 degraded 状态服务（fail-open、merge 未完成或混合状态），待对端备完成同步并追平 WAL 或本节点退位后清零 |
| `simple_ha_merge_complete`、`simple_ha_wal_caught_up` | gauge | 本地 checkpoint 已完成 merge / WAL 追平过一次；leader 为 1 |
| `simple_ha_applied_seq` | gauge | 已应用的 WAL 序号；leader 为自身 WAL 的 last |
| `simple_ha_replication_lag_entries` | gauge | 备：上次拉取时 leader 比本地多出的 entry 数 |
| `simple_ha_wal_first_seq`、`simple_ha_wal_last_seq` | gauge | leader：ring 中最早、最新的序号；`last - first + 1` 是 ring 实际覆盖的 entry 数（ring 为空时 first = last + 1） |
| `simple_ha_peer_applied_seq` | gauge | leader：对端上次拉取请求的起点减一。备边应用上一批边拉下一批，所以它最多比备实际应用的位置领先一批（`simple_ha_pull_max_entries`）；看落后量用备侧的 `simple_ha_replication_lag_entries` |
| `simple_ha_checkpoint_shards_total`、`simple_ha_checkpoint_shards_merged` | gauge | 备：当前（或上次）全量同步的 shard 进度；总数 = 有对象的 tenant 数 × shard 数，无对象时为 0 |
| `simple_ha_checkpoint_inflight_shards`、`simple_ha_checkpoint_debt_ms` | gauge | 备：在途的 shard 数；当前欠款还需多久还清（0 = 可派发）（03 checkpoint 并发拉取） |
| `simple_ha_checkpoint_last_duration_ms`、`simple_ha_checkpoint_last_bytes` | gauge | 备：上次完成的全量同步用时与拉取字节数，用于估算下次同步时长 |
| `simple_ha_checkpoint_serve_queue_depth` | gauge | leader：等待序列化线程的请求数 |
| `simple_ha_peer_probe_stuck` | gauge | 1 = 升主时对端 presence key 在、probe 超过 30s 仍不通；presence 上限小于 30s（默认 5s）时不会出现 |
| `simple_ha_promotions_total`、`simple_ha_degraded_promotions_total`、`simple_ha_mixed_state_promotions_total`、`simple_ha_fail_open_promotions_total`、`simple_ha_empty_start_promotions_total` | counter | 升主次数，及其中 degraded、混合状态、fail-open、空启动的次数 |
| `simple_ha_resigns_total`、`simple_ha_serving_stops_total` | counter | 让位次数、停服次数 |
| `simple_ha_checkpoint_syncs_total`、`simple_ha_checkpoint_sync_failures_total` | counter | 完成、失败（退避重试）的全量同步 |
| `simple_ha_resyncs_total` | counter | WAL 拉取触发的全量重同步 |
| `simple_ha_session_invalidations_total` | counter | 同步会话被 leader 作废（会话超时、leader 换任期） |
| `simple_ha_checkpoint_sessions_replaced_total` | counter | leader：未超时的 checkpoint 会话被新的 `BeginCheckpoint` 替换（备重启或开始新的同步；见 03 并发） |
| `simple_ha_pull_waits_total`、`simple_ha_pull_waits_woken_total`、`simple_ha_pull_waits_expired_total` | counter | leader：挂起的 PullWal 次数，及其中被 append 唤醒、到期回 caught_up 的次数（03 WAL 拉取） |
| `simple_ha_ring_overruns_total` | counter | ring 覆盖了备还需要的 entry（拉取 gap，或全量同步期间 base+1 被覆盖） |
| `simple_ha_checkpoint_bytes_total`、`simple_ha_checkpoint_objects_total` | counter | 备：全量同步拉取的字节数与对象数，求增速得到拉取速率 |
| `simple_ha_checkpoint_early_aborts_total` | counter | 备：拉取期间发现 base+1 已被覆盖而提前中止的全量同步 |
| `simple_ha_checkpoint_ring_risk_total` | counter | 备：开始全量同步时，估算时长超过 ring 能撑的时长 × 0.8 |
| `simple_ha_wal_replay_entries_total` | counter | 备：回放的 WAL entry 数；求增速得到回放速率，须高于 leader 的写入速率 |
| `simple_ha_wal_apply_failures_total` | counter | 备：应用时抛出异常的 WAL 批次（串行或并行回放）；这批不算已应用，从上次应用的位置重新拉取、重新应用 |
| `simple_ha_pull_errors_total` | counter | WAL 拉取在传输层失败 |
| `simple_ha_residual_cleanup_objects_total`、`simple_ha_residual_cleanup_segments_total` | counter | 完整 merge 后清理的本地独有记录 |
| `simple_ha_restore_dropped_objects_total`、`simple_ha_restore_dropped_replicas_total`、`simple_ha_restore_dropped_segments_total` | counter | 新主不能服务而丢弃的记录，升主时计入：备 apply 时丢弃的副本（NoF、DFS、CXL，所属 segment 未知或大小不符）与因此没有副本的对象；升主时丢弃的段（NoF、CXL，挂载或注册失败）；地址冲突结算中较旧的一方（04 热备存储、07） |

建议告警：两个节点的 `simple_ha_ready` 之和为 0 超过切换预算（05）；`simple_ha_peer_probe_stuck` 为 1；`simple_ha_degraded` 持续为 1（对端长时间未恢复同步）或 `simple_ha_degraded_promotions_total` / `simple_ha_mixed_state_promotions_total` 增长（单次降级升主事件通知）；`simple_ha_resyncs_total` 或 `simple_ha_ring_overruns_total` 持续增长；`simple_ha_replication_lag_entries` 长时间高于阈值；`simple_ha_restore_dropped_objects_total` 增长；`simple_ha_checkpoint_ring_risk_total` 增长；备的 `simple_ha_wal_replay_entries_total` 增速持续低于 leader 的 `simple_ha_wal_last_seq` 增速。

> 热备存储（04）下，备节点上的 master 通用指标反映热备的副本：`master_key_count`、`master_allocated_mem_size`、cache 数等计入备维护的对象与 buffer，而 segment 容量只在服务时计入；按集群求和这些指标时只取 leader（`simple_ha_role` = 2）。

### 管理面

沿用现有 HA 的状态接口：`/health` 的 `ha_state` 为 `serving` / `candidate`（正在 probe 对端）/ `catching_up`（本地 checkpoint 未完成 merge 或 WAL 未追平）/ `standby`，`role` 为 `leader` / `standby`，`service_ready` 只在服务时为 true；`/ha_status`、`/role` 返回同样的状态；`/leader` 和 `/health` 返回观察到的 leader key（`master_view`）。客户端 RPC 端口只在服务时监听，复制端口始终监听（01）。

### 日志

关键日志都以 `simple_ha:` 开头：

| 场景 | 日志 | 级别 |
| --- | --- | --- |
| 角色迁移 | `role standby -> candidate`、`role candidate -> leader`、`role ... -> standby (resigned)`、`serving as leader` | INFO |
| 升主决策 | `promotion decision=...`（含 merge_complete、peer_has_data、peer_presence） | INFO |
| 让位 | `resigning to peer=...` | WARNING |
| fail-open | `serving without a successful peer probe (fail-open)` | WARNING |
| 空启动 | `serving with an empty local checkpoint (empty-start warning)` | WARNING |
| 混合状态 | `promoting in mixed state` | WARNING |
| probe stuck | `peer probe stuck for ...s` | ERROR |
| 同步完成与残留清理 | `checkpoint sync completed ..., residual_objects=..., residual_segments=...`（含用时、字节数、worker 数） | INFO |
| 全量同步风险 | `checkpoint may outrun the WAL ring: estimated ...s at ... MB/s, ring covers ...s at ... entries/s` | WARNING |
| 提前中止 | `checkpoint aborted: base+1 was overwritten during checkpoint`（含已完成的 shard 数） | WARNING |
| 会话作废、重同步 | `checkpoint requested: pull resync: <原因>`、`sync failure status=..., error=...` | INFO / WARNING |
| 会话替换（leader） | `checkpoint session replaced by a new BeginCheckpoint before it expired`（含旧 checkpoint_id、空闲时长、进行到的 tenant / shard） | WARNING |
| WAL 拉取失败 | `WAL pull failed`（每段连续失败记一次）、`WAL pull recovered after N failures` | WARNING / INFO |
| 升主丢弃 | `promotion restore dropped records that cannot be served` | ERROR |
| 地址冲突结算 | `promotion settles N replica(s) whose range another replica holds`（升主时仍有等待占地址的副本，按 put 时间保留较新的一方，04 热备存储） | WARNING |
| 启动选择（启动日志，无 `simple_ha:` 前缀） | `Simple HA enabled: local_address=..., replication_address=...`；`enable_ha` 却不能用 Simple HA 时 `Simple HA is not used: <原因>; this master runs the existing HA`；配置文件设置了已删除的对端参数时 `... sets simple_ha_peer_address, which was removed`，启动退出 | INFO / WARNING / FATAL |
| 静默等待 | `not campaigning until this node's presence key has existed for 2000ms, registered_for=...`（`none` 表示 key 不存在或 etcd 确认不了）；满 2s 后 `presence key has existed for ...ms, campaigning` | INFO |
| 对端发现 | `following leader=..., replication=...`；leader 没有 presence key 时 `leader=... has no presence key ...; retrying`；同一 cluster_id 下多于一个对端时 `N other masters have a presence key in cluster ...` | INFO / WARNING / ERROR |

### Runbook

| 现象 | 判断 | 处理 |
| --- | --- | --- |
| 空启动 | `simple_ha_empty_start_promotions_total` 增长；日志 `empty-start warning` | 首次部署或两个节点都重启后属正常；记录全在内存，两边都重启时数据全部丢失，需要客户端重新写入。只有一个节点重启却出现空启动，说明存活节点找不到对端的 presence key（不 probe，fail-open），检查对端进程及其到 etcd 的连接；从现有 HA 升级后的第一次接管也是空启动（01 启用与升级） |
| 开了 `enable_ha` 却运行现有 HA | 启动日志 `Simple HA is not used: <原因>`；没有 `simple_ha_*` 指标 | 按原因调整（关闭 `enable_oplog`、`memory_allocator` 改为 offset、HA 后端改为 etcd、使用编译了 etcd 的程序），或保持现有 HA |
| 备一直不同步 | 备的 `ha_state` 长时间为 `catching_up`；日志 `leader=... has no presence key` | leader 是旧版（升级过程中，无 presence key）或其 presence 注册失败；leader 升级或恢复后自动开始同步 |
| 多于一个对端 | ERROR `other masters have a presence key in cluster` | 同一 `cluster_id` 下有第三个 master 或其他集群；Simple HA 只支持两个 master，为其他集群换 `cluster_id` |
| probe stuck | `simple_ha_peer_probe_stuck` 为 1；日志 `peer probe stuck` | 只在 `simple_ha_presence_max_wait_ms` 设为 0 或大于 30s 时出现（默认 5s 时到期直接 fail-open，见 degraded）。本节点持有 leader key 但不服务，在等对端回复 `GetState`；对端 presence key 在，说明对端进程仍连着 etcd。检查两节点之间的复制端口是否互通、对端进程是否卡死。恢复连通后自动继续；要立即恢复服务，可停掉对端进程（presence key 随 lease 过期消失后 fail-open），或把上限改为有限值后重启本节点，代价是可能缺对端未同步的记录 |
| 反复重装 | `simple_ha_resyncs_total` 或 `simple_ha_checkpoint_syncs_total` 持续增长；备的 `ha_state` 长时间为 `catching_up` | 按计数器区分原因：`simple_ha_ring_overruns_total` 增长是 ring 太小（见 ring 定容）；`simple_ha_session_invalidations_total` 增长是会话超时（全量同步慢，或备卡住超过 30s）或 leader 频繁换任期；`simple_ha_checkpoint_sync_failures_total`、`simple_ha_pull_errors_total` 增长是网络或对端问题。备追平前主故障，升主会 degraded |
| degraded | `simple_ha_degraded` 为 1 | 由 `promotion decision=` 日志和 `simple_ha_fail_open_promotions_total`、`simple_ha_mixed_state_promotions_total` 区分：fail-open（对端不可达，或对端存活但 probe 不通、等满 presence 上限）、merge 未完成（对端为空）、混合状态（WAL 未追平）。可能缺少对端未同步的记录（07）；对端恢复并完成全量同步且追平 WAL（或本节点退位）后自动清零，无需手动操作，若持续为 1 则排查对端不可达或无法追平的原因；历史降级升主事件由 `simple_ha_degraded_promotions_total` 等计数器保留 |
| ring 定容 | `simple_ha_ring_overruns_total` 增长 | ring 需覆盖拉取间隔、备短暂停机与全量同步期间的写入：`simple_ha_wal_slots` ≥ 峰值写入速率（entry/s）× 最长全量同步时间（s）× 2。用 leader 的 `simple_ha_wal_last_seq` 增速估算写入速率，用 `simple_ha_wal_last_seq - simple_ha_wal_first_seq + 1` 确认 ring 实际窗口，用备的 `simple_ha_checkpoint_last_duration_ms` 得到全量同步时间；先调高 `simple_ha_checkpoint_shard_worker_num` / `simple_ha_checkpoint_pull_rate_mb` 缩短全量同步（两个节点都改，滚动重启，先备后主），不够再调大 `simple_ha_wal_slots` 后滚动重启（先备后主）。ring 内存与 entry 数和 entry 大小成正比 |
| 全量同步跟不上 ring | `simple_ha_checkpoint_ring_risk_total` 或 `simple_ha_checkpoint_early_aborts_total` 增长；WARNING `checkpoint may outrun the WAL ring` | 限速太低或并发不够：调高 `simple_ha_checkpoint_pull_rate_mb`（0 = 不限）、`simple_ha_checkpoint_shard_worker_num`（两个节点都改，CPU 允许时；leader 的 `simple_ha_checkpoint_serve_queue_depth` 持续大于 0 说明主的线程不够）；写入洪峰（如 master 重启后客户端重放）期间可等洪峰过后自动收敛 |
| 备追平后又落后 | 备的 `simple_ha_wal_replay_entries_total` 增速低于 leader 的 `simple_ha_wal_last_seq` 增速，`simple_ha_replication_lag_entries` 持续上升 | 回放是单线程，速率低于写入速率时追平后也会被覆盖；记录两者的数值，按 12 后续工作评估回放加速 |
| etcd quorum 异常 | 两个节点的 `simple_ha_ready` 都为 0；`simple_ha_serving_stops_total` 增长 | leader 续约失败后，最迟在 D（`simple_ha_serve_deadline_ms`，默认 3.1s）内停服；etcd 恢复前两个节点都无法当选，集群不可用，但不会双主。恢复 etcd quorum 即可，无需重启 master；presence key 自动重新注册，etcd 故障超过 2s 时恢复后约 2s（presence 静默时间）才有节点服务 |
| 使用 NoF 时切主 | `simple_ha_restore_dropped_segments_total` 增长 | 新主不恢复 NoF 段（07），切主后重新执行 `mooncake_ssd_register` 注册 SSD 池 |
| 手工切主 | — | 不要手工删除 leader key（`mooncake-store/<cluster>/master_view`）：在任 leader 的 lease 仍有效、仍在续约，它察觉不到 key 被删而继续服务；另一个节点抢到 key 后，若记录不落后（如没有在途写入）也会服务，形成双主（现有 HA 同样如此）。需要切主时停止 leader 进程，由对端按正常路径接管 |

## 11 验收：故障注入与切换预算

### 方法

- 工具：`mooncake-store/tests/ha/simple_ha/fault/run_fault_injection.py`，客户端为 `simple_ha_fault_driver`（不进 ctest）。两个 master 和单成员 etcd 跑在同一主机上；master 以现有 HA 的配置启动（`--enable_ha`，Simple HA 参数除时间参数外取默认值），经 presence key 互相发现。每个 master 到 etcd 的连接、两个 master 之间的复制连接都经过工具内的 TCP 代理（每个 master 用 `simple_ha_replication_address` 公布自己复制端口前的代理，对端从 presence key 读到后经代理连接），可以丢包（对端超时）或重置连接，不需要 root 就能制造分区；一端断开时代理随即断开另一端，与进程退出时内核关闭连接一致。故障手段：SIGKILL、SIGSTOP / SIGCONT、代理分区、重启、由工具持有对端的 presence key（模拟“进程在、RPC 不通”）。
- 客户端每 20ms 经当前服务节点写一个 4 KiB 对象（只走 master 元数据，不搬数据），每 500ms Ping，收到 NEED_REMOUNT 时 remount；只有服务节点监听客户端端口，客户端轮流尝试两个节点。记录每个已确认写的 key、节点、时间和副本地址。
- 每个场景都检查：切换后已确认的写全部存在且副本地址不变，只有设计允许的丢失窗口内的写可以缺失；已确认写的节点在每次预期切换时最多换一次（两个节点的任期不重叠）；切换时间对照 05。
- 故障时刻：crash、freeze、etcd_cut_idle 注入前随机等待 0–3s。注入前的步骤从选主起耗时几乎固定，不随机时每次故障都落在 lease 续约周期的同一相位，切换时间几乎不变；3s 覆盖 etcd 客户端的续约周期（约 1.5s 一次）和 lease 刷新间隔（1s）。
- 规模场景（large_scan、scan_overrun、merge_interrupted、session_timeout）先由客户端批量写入（每批 1000 个 1 KiB 对象）`--scale-objects` 个对象，默认 1,000,000，正好写满默认 ring；批量写入的对象另行校验副本地址。工具同时记录 master 进程的 RSS。
- store_client_freeze 改用真实 store client（`simple_ha_store_client_driver`，即 `mooncake::Client`）：经 etcd 跟随 leader key，心跳与 RPC 超时都用默认值（RPC 超时 30s），在自己挂载的 segment 上读写 4 KiB 对象并校验内容。
- 运行：`cmake --build <build> --target mooncake_master simple_ha_fault_driver simple_ha_store_client_driver`，然后 `python3 -I run_fault_injection.py --build-dir <build> [--scenario NAME] [--budget-repeats N] [--scale-objects N] [--report FILE]`；需要本机 etcd（127.0.0.1:2379）和 etcdctl。

### 场景与结果

| 场景 | 注入 | 检查 | 结果 |
| --- | --- | --- | --- |
| crash | 写入中 SIGKILL leader | 备 5.2s 内服务、升主 0.5s 内、客户端 6.2s 内；只丢最后一个拉取间隔内的写 | 通过；11 次都未丢已确认写（长轮询之前丢失数取决于故障落在 1s 拉取周期的哪个位置，每次 0–49 个，即至多 1s 的写入） |
| freeze | SIGSTOP leader 8s 后 SIGCONT | 老主恢复后不接受写（直接写老主 0/60 成功），以备的身份重新同步；新主不受影响；只丢最后一个拉取间隔内的写 | 通过；服务端不可用 3.6–4.5s（2 次，随故障时刻变化），其中升主 0.42s（两次 probe 都超时）。经 presence 发现后（发现 15）老主的 presence 先过期，不再 probe：升主 0.06s，服务端不可用 4.0s；该次冻结落在老主确认一个写之后、把它推给备之前，丢 1 个写（允许的尾部窗口） |
| etcd_cut_idle | 已追平、无写入时 leader 与 etcd 断开 | 老主在 D + 0.6s 内、且先于新主停服；接管不丢写；etcd 恢复后老主重新同步 | 通过。原先备经复制端口 probe 到老主后 `serve`；经 presence 发现后（发现 15）老主的 presence 先过期，备不 probe，`fail_open_serve` + degraded 接管（3 次）：老主停服 2.0s，服务端不可用 3.5–4.1s，空窗 1.5–2.2s，不丢写 |
| etcd_cut_busy | 写入中 leader 与 etcd 断开 | 原先：不丢已确认写，接管或按 07 部分分区反复让位直到 etcd 恢复；经 presence 发现后：接管，只允许丢老主最后确认、备还没拉到的写 | 通过；原先两种结果都出现过，长轮询后 3 次运行都是接管（见发现 7）。经 presence 发现后 3 次都是 `fail_open_serve` 接管，接管 3.6–4.0s，3 次都未丢写 |
| replication_partition | 复制连接断开 8s | 不切换；恢复后经 WAL 追平，不触发全量同步 | 通过；最多落后约 370 entry；恢复后约 1s 一次拉回（断开期间发出的那次拉取失败后，按拉取间隔重试），工具判定追平 1.9–2.0s（含两次读数间隔 0.6s） |
| ring_overrun | ring 256 entry，复制断开 5s | 检测到 ring 覆盖，全量同步后收敛 | 通过 |
| partition_then_crash | 复制断开后 SIGKILL leader | fail-open + degraded；只丢分区期间确认的写 | 通过 |
| standby_restart | 备重启为空 | 全量同步后再接管，不丢写 | 通过（会话改为替换后；之前因 busy 失败，丢失全部 600 个写） |
| leader_restart | leader 被杀后立即重启为空 | 有记录的节点服务，空节点从不服务 | 通过 |
| probe_stuck | presence 上限设为 0；工具持有 leader 的 presence key、复制断开、SIGKILL leader | 等待期间无人服务；30s 时记 ERROR 并置 `simple_ha_peer_probe_stuck`；presence key 消失后 fail-open、degraded | 通过；key 消失后 0.2s 服务 |
| presence_cap | 同 probe_stuck，presence 上限用默认值 5s | 抢到 key 后等满上限才服务，期间无人服务；上限一到即 fail-open（日志 `presence_wait_exhausted=1`）、degraded；不报 probe stuck；不丢写 | 通过（6 次）；抢到 key → 服务 5.45–5.52s（首轮两次 probe 0.4s + 上限 5s），服务端不可用 8.6–9.6s |
| resign_no_leader | 复制断开（重置连接）后老主再确认 20 个写；工具持有老主的 presence key、老主与 etcd 断开；老主停服后复制恢复，备抢到 key、probe 到老主记录更新而让位；随后 SIGKILL 老主 | 让位后无 leader 满上限（5s）重新 campaign；对端仍有 presence key、probe 不通，再等满上限后 fail-open、degraded；只丢复制断开后老主确认的写 | 通过（3 次）；让位 → 再次 campaign 5.24–5.44s，campaign → 服务 5.40–5.45s，服务端不可用 14.0–14.3s，丢那 20 个写 |
| etcd_outage | 两个节点都与 etcd 断开 | leader 在 D + 0.6s 内停服；期间无人服务；etcd 恢复后服务且不丢写；每次 campaign 都在本节点 presence key 重新注册满 2s 之后，且 probe 到了对端 | 通过；原先 etcd 恢复后 0.1–0.2s 服务，最后一次（加静默时间前）以 `fail_open_serve` 接管时对端的 presence key 还没回来。加静默时间后（3 次）：重新注册 → 抢到 key 2.05–2.11s，决策 `serve`（probe 到对端），etcd 恢复后 2.30–2.35s 服务，不丢写 |
| etcd_outage_behind | 先断开复制（重置连接），leader 再确认 20 个写，然后两个节点都与 etcd 断开；leader 停服后恢复复制，etcd 断开共 7s | etcd 恢复后先 campaign 的一方等满静默时间、probe 到对端；记录更新的 leader 服务，备让位；不丢任何已确认写 | 通过（3 次）：每次先抢到 key 的都是落后的备，等满 2.05–2.10s 后 probe 到 leader 更新而让位；leader 等满 2.07–2.57s 后抢到 key，`serve`；etcd 恢复后 2.96–3.07s 服务，不丢写（加静默时间前同样的时序下，备会在 etcd 恢复后约 0.1s 以 `fail_open_serve` 接管，丢掉那 20 个写） |
| lease_loss_alone | 备已退出后，leader 与 etcd 断开 5.5s | 停服并 move-drain；etcd 恢复后用自己的本地 checkpoint fail-open 服务，不丢写 | 通过；停服 2.0–2.1s，etcd 恢复后 0.3–0.4s 服务；加静默时间后（5 次中 4 次运行到场景本身）：老主的 presence key 在断开 etcd 期间过期，etcd 恢复后等满 2s 才 campaign，etcd 恢复后 2.23–2.27s 抢到 key、2.29s 服务，不丢写（第 5 次在场景开始前失败，见发现 17） |
| both_restart_empty | 两个节点同时被杀后重启为空 | 一方空启动服务（告警、计数），另一方跟随；记录全部丢失（全内存） | 通过 |
| large_scan | leader 持有 100 万对象；备重启为空，在写入中全量同步；随后 SIGKILL leader | 一次全量同步完成，不重同步；新主恢复全部 100 万对象且副本地址不变；不丢写 | 通过；见下面的规模测试 |
| scan_overrun | ring 4096 entry，leader 持有 20 万对象；备重启为空后全量同步，期间每 50ms 写 1000 个对象（约 1.7 万/s），持续 12s | 每次扫描结束时 base+1 已被覆盖：merge 不完成、不做残留清理、重新扫描；写入停止后收敛，不丢写 | 通过；写入期间 3 次扫描都因覆盖重来，停止写入后 6.9s 收敛（热备存储；原纯数据记录 4.5–5.5s，见规模测试） ；并发拉取后（M8）停止写入后 1.35s 收敛 |
| concurrent_scan | ring 2^20 entry，leader 持有 100 万对象；备重启为空后以 16 个 worker 全量同步，期间每 50ms 写 1000 个对象（约 2 万/s） | 一次完成：无覆盖、无提前中止、无重同步；随后主崩溃，备服务全部对象 | 通过；扫描 + 合并 6.8s，重启到追平 9.7s，写入 15.3 万对象全部可读（M8） |
| merge_interrupted | 100 万对象；备重启为空，merge 到 25%–75% 时 SIGKILL leader | 以未完成的 merge fail-open 服务、degraded；只服务已 merge 的部分，不做残留清理 | 通过；服务约 25 万对象，副本地址不变 |
| session_timeout | 会话超时 2s；备在全量同步中被冻结 4s | leader 作废会话；备恢复后 chunk 被拒，从新的 checkpoint 重新同步；leader 不受影响 | 通过 |
| store_client_freeze | 真实 store client（leader watch、每秒心跳、默认 30s RPC 超时）写入 200 个对象；SIGSTOP leader 40s 后 SIGCONT | client 的心跳卡在发往老主的 Ping 上（≥ 25s）；两个节点都不判定该 client 超时；client 重新挂载后 200 个对象都能读到且内容正确 | 通过（修复后）；心跳卡住 30.5s，服务端不可用 3.9s。修复前新主在故障后 13.7s 判定 client 超时，200 个对象全部丢失（见发现 14） |

### 切换预算（各 11 次，中位数与范围，单位 s）

| 指标 | crash | 分区（etcd_cut_idle） | 05 |
| --- | --- | --- | --- |
| 故障 → 抢到 leader key | 3.52（2.80–4.36） | 3.56（2.84–4.21） | 感知 ≤ 4.7 |
| 其中：故障 → leader key 被删 | 3.43（2.80–4.27） | — | — |
| 其中：key 被删 → 抢到 | 0.09（0.004–0.13） | — | — |
| 抢到 key → 服务（升主） | 0.219（0.22–0.22） | 0.018 | ≤ 0.5 |
| 服务端不可用 | 3.74（3.02–4.58） | 3.58（2.86–4.23） | ≤ 5.2 |
| 客户端不可用 | 3.74（3.02–4.58） | — | ≤ 6.2 |
| 老主停服（断开 etcd 后） | — | 2.10（0.95–2.15） | ≤ D = 3.1 |
| 两个节点都不服务的空窗 | 同服务端不可用 | 1.87（1.15–2.33） | 1.1–2.3 |

- crash 的升主 0.22s 是两次 probe（死进程立即拒绝连接，按 200ms 间隔）加 fail-open；分区时一次 probe 就成功，0.02s；freeze 时两次 probe 都等到超时，0.42s。对端改为经 presence key 发现后（发现 15），死去或卡死的对端的 presence（TTL 2s）在其 leader key（4s）之前过期，接管时不再 probe：crash 升主 0.016s、freeze 0.055s（各 1 次，本表其余数字仍是改动前的 11 次）。
- 切换时间主要取决于故障落在 lease 续约周期的哪个位置。etcd 客户端约每 1.5s 续约一次，lease 在最后一次续约后 T = 4s 到期；etcd 每 0.5s 检查一次过期 lease，回收时删除 leader key。故障 → key 被删 = 4s − 距上次续约的时间（0–1.5s）+ 等待回收检查的时间（0–0.5s），即 2.5–4.5s，实测 2.80–4.27s；之后备经 watch 抢到 key 只需 0.004–0.13s。
- 05 的 crash 感知原为 4.3s，没有计入 etcd 回收过期 lease 的 0.5s 检查间隔：按上面的分解最坏约 4 + 0.5 + 0.13 ≈ 4.63s，本轮 11 次中 2 次超过 4.3s（4.31、4.36）。05 已改为 4.7s，服务端预算 5.2s、合计 6.2s；按此最坏 crash 约 4.85s、freeze（升主 0.42s）约 5.05s，都在 5.2s 内。
- 备在跟随时用现有 HA 的 `WaitForViewChange` 等待 leader key（etcd watch），key 一消失就 campaign。改用之前按 campaign 间隔（0.4s）轮询，当时（故障时刻未随机）测得：crash 服务端不可用 3.93（3.57–4.11），分区空窗 2.11（1.68–2.36）。
- 05 的分区空窗原为 0.8–1s（只计 T − D），现按本节实测记为 1.1–2.3s；超出部分 watch 消除不了：`GetLeaseRemaining` 只能拿到 etcd 按整秒向下取整的 TTL，老主比 lease 实际到期早停服（偏安全）；etcd 回收过期 lease 还有最多约 0.5s 延迟。
- 客户端数字来自每 20ms 重试一次的测试客户端，未测量 store 客户端。HA 模式的 store 客户端用现有 HA 的 `WaitForViewChange` 监听 leader key，key 变化后立即切换；但 key 在新主抢到时就已写入，客户端端口要到升主完成后（约 0.02–0.22s）才监听，首次连接通常失败，客户端 1s 后重试。因此 store 客户端的不可用时间约为服务端不可用时间加 1s 以内，与 05 的 R = 1s 一致；现有 HA 同样如此（抢到 key 时写入，恢复完成后才启动 RPC 服务）。老主卡死的情况用真实 store client 测过（store_client_freeze）：读写随 leader watch 立刻切到新主，心跳线程则要等卡在老主上的那次 Ping 超时（约 30s）才到新主（见发现 14）。

### 规模测试（large_scan，100 万对象）

| 指标 | 热备存储（2 次） | 原纯数据记录（10 次） |
| --- | --- | --- |
| 写入 100 万对象（每批 1000） | 8.0–8.1s；备经 WAL 跟上 1.1s | 7.9–9.4s；0.7–1.1s |
| 备重启为空后全量同步（写入中） | 扫描 + merge 7.4–7.5s，重启到追平 9.4–9.5s；一次完成，不重同步 | 4.1–4.3s（残留清理改为标记扫描后，见发现 12），6.2–6.7s |
| 升主 | 0.22s | 5.9–7.3s（restore） |
| 服务端不可用（SIGKILL → 服务） | 4.4–4.5s | 9.2–10.7s |
| RSS | leader 1.09 GB；跟随的备 0.74 GB，全量同步后 0.75 GB；升主后 0.77 GB | leader 1.10 GB；备 0.44 GB，全量同步后 0.43 GB；升主后 1.13 GB |

- 热备存储下升主只换入 shard、segment 和 client，与对象数无关：merge_interrupted 约 25 万对象 0.26s（原 1.8–2.0s），scan_overrun 约 37 万对象 0.20s（原 2.3–2.8s），与空节点的 0.22s 相同（见发现 13）。
- 代价在备上：内存约为原纯数据记录的 1.7 倍（升主后 leader 反而更少，因为不再同时持有两份）；全量同步多约 3s，因为每条记录要建对象并在 allocator 中占地址。
- 只测了时间和内存；写路径 WAL 开销、扫描对读路径的影响未测（性能项，见 09 M7）。

### 不变量与故障矩阵覆盖

L1 列为 `mooncake-store/tests/ha/simple_ha/` 下的 gtest 用例名，L2 列为上表的故障注入场景；“—”表示没有该层的用例或没有已知缺口。

| 06 | 要点 | L1 | L2 | 缺口 |
| --- | --- | --- | --- | --- |
| 01 | 绝对 post-image，可重复应用；UNMOUNT 的副本清理由 apply 推导 | `MountPutRemoveProducePostImages`、`UnmountCarriesReplicaCleanupWithoutObjectEntries`、`UpsertStartAndEndEmitPostImages`、`LocalDiskChangesProduceUpdatePostImages`、`UnmountMemorySegmentRemovesReplicasAndObjects`、`UnmountLocalDiskSegmentMatchesOwnerClient`、`UnmountReplayMatchesTheLeaderCleanup`、`WritesDuringTheScanConvergeAfterReplay`、`RoundTripsDelMountUpdateUnmount`、`HotStorePlacesAReusedRangeOnceItIsFree`、`HotStorePromotionKeepsTheNewerClaim`、`HotStorePromotionSettlesClaimsByRangeAndSegment`、`HotStorePromotionSettlesAgainstTheNewestOverlappingClaim`、`HotStorePromotionSettlesManyClaimsQuickly`、`WritesDuringAnUnmountCleanupReachTheStandby`、`RemovalsDuringAnUnmountCleanupLeaveNoStaleRanges`、`WritesDuringAClientExpiryCleanupReachTheStandby` | 所有场景（副本地址校验） | 07 的地址重叠例外未测（已接受的限制） |
| 02 | base 在 WAL 锁内取；apply 先于 append，索引分配与 append 同锁 | `CheckpointSyncInstallsLeaderAndCleansResiduals`、`WritesDuringTheScanConvergeAfterReplay`、`ConcurrentAppendsProduceContiguousSequences`、`LocalDiskRemountCannotOvertakeUnmount`、`FreshStandbySyncsThenReplaysWal` | standby_restart、large_scan | — |
| 03 | gap、session 不一致、incarnation 变化 → 重新 checkpoint | `GapTriggersCheckpointAndResetsCursor`、`GapRequestsResyncAndClearsSession`、`CountsResyncsByCause` | ring_overrun、scan_overrun、freeze | — |
| 04 | incarnation 标识 WAL 实例，不比较大小 | `StateAndLeaderWiring`、`ServesWhenPeerBehindSameIncarnation`、`WiresLeaderServeGateAndLeaseLoss`、`DifferentIncarnationEmptyLosesToData` | freeze | — |
| 05 | ring 覆盖拉取间隔、停机与全量扫描；满时覆盖最旧 | `OverwriteAdvancesFirstAndCreatesGap`、`PullStatusesTrackRingWindow`、`ReportsRingCapacityAndProgress` | large_scan（默认 ring 覆盖 100 万对象的全量同步）、ring_overrun、scan_overrun | — |
| 06 | 领导权跟数据走；presence 规则（经 presence key 发现对端，key 不在不 probe）；fail-open 必须 degraded | `UnreachablePeerWithPresenceWaits`、`UnreachablePeerAfterWaitFailsOpen`、`MissingPresenceFailsOpen`、`UnreachableLivePeerFailsOpenAfterWait`、`UnknownPresenceWaitsThenFailsOpen`、`ProbeStuckIsReportedAndCleared`、`NoPresenceKeySkipsTheProbe`、`ProbesThePeerAtItsPresenceEndpoint`、`CampaignsOnlyAfterItsPresenceKeyLastedOneTtl`、`ParsesPresenceKeys`、`RequiresEtcdBackendWithConnstring`、`RejectsPresenceCapShorterThanTheProbes` | crash、probe_stuck、presence_cap、resign_no_leader、partition_then_crash、etcd_cut_idle、etcd_outage、etcd_outage_behind | — |
| 07 | 只有 `leader && ready` 服务；checkpoint / WAL 只由 leader 提供 | `ReadyRequiresLeader`、`ServeGateRejectsWhenClosed`、`ServingStateRpcsAreGatedOnStandby`、`MoveDrainMovesServingStateIntoCheckpoint`、`SlowRestoreOpensTheGateOnTheRenewedDeadline`、`ClientListenerReopens` | 所有场景（任期不重叠）、freeze（老主恢复后不接受写） | — |
| 08 | 空 = key count 为 0 | `StateAndLeaderWiring`、`DifferentIncarnationEmptyLosesToData` | leader_restart、both_restart_empty | — |
| 09 | 最后一次成功续约后 D 内停服；降备 move 到本地 checkpoint；原地 merge 新主 | `StopsServingDAfterLastConfirmedRenewal`、`TickClearsReadyAfterServeDeadline`、`MoveDrainMovesServingStateIntoCheckpoint`、`FailoverServesReplicatedStateAndOldLeaderResyncs`、`NonServingNodeExpiresNoClient`、`StandbyForgetsTheClientTtlsOfItsLastTerm` | etcd_cut_idle、etcd_outage、freeze、lease_loss_alone、store_client_freeze | — |
| 10 | 按 tenant / shard 分批扫描，不隔离写入；先扫完再回放 | `BeginReturnsSortedTenantsAndBase`、`PagesWithinOneStagedShard`、`CheckpointCarriesEveryTenant`、`WritesDuringTheScanConvergeAfterReplay`、`RejectsBatchWhileMergeIncomplete` | large_scan | 故障注入只用默认 tenant |
| 11 | 升主时全局读租约下限，组对象共享 | `PromotionRestoresServingStateWithReadLeases`、`PromotionLeaseFloorExpires` | — | 只有单测 |
| 12 | merge 未完成：对端有记录则让位，否则降级服务；混合状态 degraded | `IncompleteMergeResignsToPeerWithRecords`、`IncompleteMergeServesDegradedWithEmptyPeer`、`IncompleteMergeWithUnreachablePeerUsesPresence`、`PeerOfAnIncompleteMergeServes`、`MixedStatePromotionServesDegraded`、`MixedStatePromotionServesCheckpointedState` | merge_interrupted、partition_then_crash | 对端可达、有记录时的让位只有单测 |
| 13 | move-drain 整体换入热备存储，不复制对象 | `MoveDrainMovesServingStateIntoCheckpoint` | — | 100 万对象的 drain 未测（性能项） |
| 14 | 并集 + peer wins；完整 merge 后清理；回放 DEL / UNMOUNT | `PeerWinsAndLocalOnlyRecordsSurviveUntilCleanup`、`MergesPeerWinsAndCleansResiduals`、`AbortedMergeKeepsLocalRecordsAndSkipsCleanup`、`EmptyCheckpointCleansAllLocalRecords`、`BaseOverwrittenAbortsWithoutCleanup`、`ResidualCleanupKeepsOnlyTheInstalledMergeRecords`、`NextSyncCleansRecordsOfAnInterruptedOne`、`HotStoreMergeKeepsLocalRecordsUntilInstall`、`AppliesBatchAndAdvancesApplied` | merge_interrupted、scan_overrun、standby_restart | — |
| 15 | 本地 applied 不与新主直接比较；第一次接触先 merge | `SetAppliedIsRefusedDuringMerge`、`FreshStandbySyncsThenReplaysWal`、`FailoverServesReplicatedStateAndOldLeaderResyncs` | freeze | — |
| 16 | 只向当前 leader 的 session merge；不一致返回 UNAVAILABLE 后重新 `BeginCheckpoint` | `RejectsInvalidSessionCheckpointAndCursor`、`CheckpointChunkRejectsStaleAndExpiredSessions`、`PullWalReturnsEncodedEntriesAndSessionErrors`、`RejectsStaleSessionBeforeReadingRing` | freeze、session_timeout | — |
| 17 | probe 比较；同一时刻最多一方让位 | `SameIncarnationComparesApplied`、`SameIncarnationEmptyAheadOfRecordsServes`、`EmptyIncarnationsAreNotTheSameInstance`、`DifferentIncarnationEmptyLosesToData`、`AtMostOneSideResigns`、`ResignWaitsForResyncBeforeCampaigningAgain`、`PeerRestartedEmptyEndsResignWait`、`ResignWaitIsBoundedByPresenceCap`、`ResignWaitCapStartsWhenLeaderKeyDisappears` | leader_restart、etcd_cut_idle、resign_no_leader | — |
| 18 | 会话空闲超时，旧 checkpoint_id 作废 | `IdleTimeoutInvalidatesSession`、`CheckpointChunkRejectsStaleAndExpiredSessions` | session_timeout | staged buffer 的释放只间接验证（M8 后只在按 offset 分页时保留一个 shard，同样随会话超时释放） |
| 19 | session id = `BeginCheckpoint` 返回的 incarnation | `BeginReturnsSortedTenantsAndBase`、`RejectsInvalidSessionCheckpointAndCursor`、`CheckpointChunkRejectsStaleAndExpiredSessions` | 所有场景的同步路径 | — |

| 07 场景 | L1 | L2 | 缺口 |
| --- | --- | --- | --- |
| 主进程崩溃 | `FailoverServesReplicatedStateAndOldLeaderResyncs` | crash、large_scan；冒烟脚本 | — |
| 主进程卡死或主机宕机（连接不断开） | `RestoredClientsOutliveTheTtlUntilTheGraceEnds`、`RemountEndsTheRestoredClientGrace`、`NonServingNodeExpiresNoClient`、`StandbyForgetsTheClientTtlsOfItsLastTerm` | store_client_freeze（真实 store client） | 只用 SIGSTOP（连接保持）模拟，未模拟主机断网（新连接无响应） |
| 备落后被 ring 覆盖 | `GapTriggersCheckpointAndResetsCursor`、`GapRequestsResyncAndClearsSession` | ring_overrun | — |
| 全量同步完成、WAL 未追平即升主 | `MixedStatePromotionServesCheckpointedState`、`MixedStatePromotionServesDegraded` | partition_then_crash | — |
| 全量同步未完成（merge 中断）时抢到 leader key | `IncompleteMergeResignsToPeerWithRecords`、`IncompleteMergeServesDegradedWithEmptyPeer`、`HaltDuringChunkAbortsMergeAndSkipsLateData` | merge_interrupted | 对端可达、有记录时的让位只有单测 |
| 部分网络分区 | `NoPresenceKeySkipsTheProbe` | etcd_cut_busy、etcd_cut_idle | 老主 presence 尚未过期、备先让位再接管的路径未在工具中稳定复现 |
| 从现有 HA 不改参数升级 | `EnableHaRunsSimpleHaByDefault`、`EnableHaKeepsTheExistingHaWhenNeeded`、`EnableSimpleHaAloneDoesNotRunSimpleHa`、`DefaultsNeedNoPeerSettings` | 所有场景（以现有 HA 的配置启动）；冒烟脚本；启动模式检查（命令行与 release/v0.3.13 的 `master.yaml` 只改 `enable_ha`、快照配置保持现有 HA） | 未测新旧版本混合运行（滚动升级过程中） |
| 主重启空 / 两边重启空 | `EmptyLocalResignsWhenPeerHasDataDifferentIncarnation`、`EmptyIncarnationsAreNotTheSameInstance`、`EmptyLocalServesEmptyStartWhenPeerAlsoEmpty` | leader_restart、both_restart_empty | — |
| 全量扫描慢于 ring | `BaseOverwrittenAbortsWithoutCleanup` | scan_overrun | — |
| 主备短暂断连 | `RetriesSameFromSeqAfterTransportFailure` | replication_partition | — |
| NoF / DFS / CXL 时切主 | `PromotionDropsNoFDfsAndCxlState` | — | 工具不创建 NoF / DFS / CXL，只有单测 |
| 客户端请求发到备节点 | `ClientListenerReopens`、`RemoveAllRejectedFailsAtRpcLayer`、`ServingStateRpcsAreGatedOnStandby`、`PingOnStandbyIsUnavailableNotRemount` | 所有切换场景 | 未测量 store 客户端（见切换预算） |
| leader incarnation 变化 / session id 不一致 | `PullWalReturnsEncodedEntriesAndSessionErrors`、`CheckpointChunkRejectsStaleAndExpiredSessions`、`CountsResyncsByCause` | freeze、session_timeout | — |
| 对端进程存活但 probe RPC 持续不通 | `ProbeStuckIsReportedAndCleared`、`UnreachableLivePeerFailsOpenAfterWait` | probe_stuck（上限设为 0）、presence_cap（默认上限 5s） | — |
| 让位后对端存活却一直不接管 | `ResignWaitIsBoundedByPresenceCap`、`ResignWaitCapStartsWhenLeaderKeyDisappears` | resign_no_leader | 工具只模拟对端与 etcd 断开（presence key 由工具持有）后被杀；对端仍可达、再次让位的路径只有单测（`ResignWaitIsBoundedByPresenceCap`） |
| 老主脑裂后重连 | `FailoverServesReplicatedStateAndOldLeaderResyncs` | freeze | — |
| 在任主丢 lease 且对端不可达 | `LeaseLossStopsServingAndBecomesStandby` | lease_loss_alone | — |
| 两个节点都与 etcd 断开后恢复 | `CampaignsOnlyAfterItsPresenceKeyLastedOneTtl`、`PresenceSurvivesStoreClientReset`（client 重置不重新计时） | etcd_outage、etcd_outage_behind | 只测了两边同时恢复 etcd；一边恢复晚 2s 以上的情况没有覆盖（已知局限，04） |
| 优雅卸载宽限期内切主 | — | — | 已接受的限制，未测 |
| client 重启后以同一端点重新挂载、地址重叠 | — | — | 已接受的限制，未测 |

### 发现与处理

本轮修复：

<!-- markdownlint-disable MD029 -->

1. 停止同步时等待在途 RPC：freeze 场景中，升主要等同步控制器向冻结老主发出的 RPC 超时（PullWal 5s），服务端不可用 6.6s、升主 0.6s。改为停止时不等待（`SimpleHASyncController::Halt`，后台回收线程，停止后的同步不再写本地 checkpoint）后为 3.4s / 0.42s。
2. probe 间隔：第一次 probe 超时后又等 200ms，两次 probe 用 0.6s；改为按开始时间间隔，用 0.4s。
3. checkpoint 会话 busy：备重启或 ring 覆盖后的重同步要等旧会话空闲超时（30s）加退避（≤ 10s），期间主故障时备为空启动，主上的记录全部丢失。改为新的 `BeginCheckpoint` 替换旧会话（03 并发），leader 记 WARNING 并计数；ring_overrun 从 35.8s 降到 11.7s。
4. 跟随时轮询 leader key：改为复用现有 HA 的 `WaitForViewChange`（见上），crash 与分区的服务端不可用各缩短约 0.5s。
5. 崩溃后立即重启的 master 启动失败：presence 注册只申请一次 lease，等待上一个进程的 presence key 过期期间这个 lease 没有续约，TTL 相同，常常先过期，随后的注册报 lease not found，master 以 FATAL 退出，要靠外部进程管理再次拉起。改为每次尝试都申请新的 lease（此前 leader_restart 3 次运行中失败 1 次）。

已知、未改动：

6. 分区空窗超出原设计的 0.8–1s，05 已按实测改为 1.1–2.3s。原因是 etcd 只能按整秒报告 lease 剩余时间，查询只给 1.1–2.1s 的服务窗口。当时考虑到续约更频繁会让 lease 在主崩溃后更晚过期，没有改；后来 3 节点 etcd 杀主（选主 1.8–2.3s）时，健康的 leader 5 次中 4 次因此自己降级，于是改为每 250ms 一次性续约、按续约发送时刻推算（见 05）。代价：主崩溃前的最后一次续约离崩溃更近（0–0.25s，原为 0–1.5s），lease 平均晚约 0.5s 过期，crash 切换平均变慢约 0.5s；最坏仍是最后一次续约后 T 加回收延迟，05 的预算不变。均未实测。
7. 有写入在途时老主单独失去 etcd（etcd_cut_busy）：老主停服、move-drain 后不再提供 WAL，备缺老主停服前最后的写。原先备 probe 到老主更全就让位，每次 campaign 都让位，etcd 恢复前不可用（长轮询之前 4 次运行中 3 次如此；长轮询后备只差在途的那次应答，3 次运行都是接管）。对端改为经 presence key 发现后（发现 15），老主的 presence 在备抢到 key 前已过期，备不再 probe 它，直接 fail-open 接管，代价是丢在途的那次应答（07 部分网络分区）。可能的改进仍是降备后保留 WAL 只读，直到对端拉完尾部。
8. 手工删除 leader key 会形成双主（10 runbook）。
9. 新主刚抢到 key、还没开始服务时，备的第一个 `BeginCheckpoint` 会被拒绝，按 1s 退避重试，备晚约 1s 才开始同步；这 1s 内新主故障会丢这段时间的写。冒烟脚本原先在此之前检查同步计数，偶发失败，已改为等待。

不变量映射与规模测试中修复：

10. 升主时两边互相让位：`AtMostOneSideResigns` 成对枚举两个节点的状态时发现，同一 WAL 实例中较新的一方为空（对象已被删除）、另一方落后但仍有记录时，空的一方按“本节点无记录、对端有记录”让位，有记录的一方按“同 incarnation、对端 applied 更大”也让位，没有节点服务。改为按 04 检查表先比较同 incarnation 的 applied，“空 < 有记录”只用于 incarnation 不同时；空 incarnation（从未同步或服务）不算同一实例，刚重启的空节点仍向第一次 merge 中的对端让位。
11. 升主 restore 期间 serve deadline 过期：100 万对象的 restore 用约 6s，超过 D；候选者在抢到 key 时取的 deadline 已过，打开门禁时节点仍不能服务，要等下一个 leader tick（≤ 100ms）续上，期间请求返回 UNAVAILABLE（merge_interrupted 中 17,000 次读失败）。改为打开门禁前按当前续约结果更新 deadline（`SlowRestoreOpensTheGateOnTheRenewedDeadline`）。热备存储（发现 13）之后升主约 0.22s，不再超过 D；这一修复保留，覆盖多 tenant 配额重建等其余随对象数增长的步骤。
12. 残留清理原先用全局 key 集合：备在全量同步期间把收到的每个 (tenant, key) 记入一个集合，全部 shard 安装完成后删除本地不在集合中的记录，同步期间多保存一份 leader checkpoint 全部 key 的副本（100 万个短 key 估计约 90 MB）。已改为 03 的两遍标记扫描，每条记录只多一个 merge 编号；large_scan（100 万对象，3 次）全量同步后的 RSS 从 509–519 MB 降到 432–433 MB（跟随时 440–447 MB），扫描 + merge 从 5.1–5.7s 降到 4.1–4.3s。热备存储（发现 13）之后 master 不再用编号：开始 merge 时把现有记录挪到一边，安装完成后剩下的整体销毁（03）；编号只留在纯数据记录的存储中。
13. 升主 restore 随对象数线性增长（约 6–8μs/对象，100 万对象约 6s），线上 1300 万对象时约 80s：备 apply WAL 维护的是本地 checkpoint 的纯数据记录，不是 serving 结构（每个内存副本持有 allocator 分配的 buffer，另有租约、group 登记、metrics 等），升主时要整体转换一次；100 万对象、1 个 segment 的临时计时为收集副本 buffer 0.6s、按存活地址段重建 allocator 1.9s、逐个对象构建 serving 元数据 3.4s。改为热备存储（04）：备直接维护 serving 结构，offset allocator 新增按地址占用（`allocateAt`，配合空闲块地址索引），读租约改为升主时的全局下限，Simple HA 只支持 offset allocator（08）；升主降为 0.22s，与对象数无关，代价是备内存约 1.7 倍、全量同步多约 3s（见规模测试）。

真实 store client 场景中修复：

14. 老主卡死或主机宕机时，新主把升主恢复出来的 client 判定超时：恢复的 client 从升主时刻开始按 client TTL（10s）计时；真实 store client 的读写随 leader watch 立刻切到新主，但读写不刷新存活计时（只有 Ping 和挂载刷新），而心跳线程卡在发往老主的那次 Ping 上，要等 RPC 超时（默认 30s）才发到新主。store_client_freeze 复现：服务端 3.4s 后服务，新主在故障后 13.7s 判定 client 超时并卸载其 segment；client 的心跳 30.3s 后才到新主，重新挂载出一个空 segment，200 个对象全部丢失。原有场景测不到：crash 用 SIGKILL，连接立即断开，Ping 立刻失败；freeze 只冻结 8s，测试客户端的 RPC 超时是 500ms，也不是真实 store client。改为升主恢复、还没重新挂载的 client 在宽限期（`simple_ha_restored_client_grace_ms`，默认 60s）内不判定超时（04；`RestoredClientsOutliveTheTtlUntilTheGraceEnds`、`RemountEndsTheRestoredClientGrace`）。同一次运行中还发现：老主 SIGCONT 之后、降备之前，它的 client 超时线程立即把同一个 client 判定超时（冻结期间 TTL 早已过期）并卸载其 segment。随后的重新同步会覆盖这部分本地状态，但若新主在同步完成前故障，这个节点会用已被清理的本地记录服务；改为不服务的节点不判定 client 超时（`NonServingNodeExpiresNoClient`）；其中备节点直接丢弃过期的计时，否则它会把上一任期 client 的计时一直留到下次升主，届时已经不在的 client 集中过期，在刚升主时全量扫描一遍对象（`StandbyForgetsTheClientTtlsOfItsLastTerm`）。修复后 store_client_freeze 通过：心跳仍卡住 30.5s，两个节点都没有判定超时，200 个对象完好。

对端发现与默认启用（2026-10-28）：

15. 对端改为经 presence key 发现，`enable_ha` 默认运行 Simple HA：为了让现有 HA 的部署不改任何参数升级即启用（用户决定），不再配置对端地址，每个节点把复制地址写进自己的 presence key，升主 probe 和备同步都从对端的 presence key 取地址，key 不在就不 probe（04、06 不变量 06）；`enable_simple_ha` 默认 true，`simple_ha_lease_ttl_ms` 默认 4000（01 启用与升级、08）。随之改变的行为：（1）对端崩溃或卡死时它的 presence（TTL 2s）先于 leader key（4s）过期，接管时不再做两次注定失败的 probe：crash 原先两次被拒绝（约 0.22s）、freeze 两次超时（约 0.42s）后才 fail-open，现在直接 fail-open，决策仍是 `fail_open_serve`；（2）老主只与 etcd 断开时（etcd_cut_idle、etcd_cut_busy，07 部分网络分区）它的 presence 同样先过期：原先备经复制端口 probe 到老主，同 incarnation 且不落后时 `serve`（不 degraded），落后时让位并反复 campaign；现在不 probe，`fail_open_serve` + degraded 接管，丢老主最后确认、备还没拉到的写（长轮询下通常只有在途的那次应答，发现 7）；（3）两个节点同时失去 etcd、etcd 恢复后（etcd_outage），先 campaign 的节点可能还看不到对端重新注册的 presence key，不 probe 就 fail-open，对端若有更新的记录（失去 etcd 时有写入在途）这部分会丢，由 presence 静默时间修复（发现 16）；（4）Simple HA 只用 etcd 后端，redis / k8s 后端的 `enable_ha` master 运行现有 HA；（5）同一 `cluster_id` 下多于一个对端不受支持。故障注入与冒烟脚本改为以现有 HA 的配置启动（只有 `--enable_ha` 和时间参数）。
16. etcd 恢复后先抢到 key 的节点看不到对端的 presence key：etcd_outage 中 etcd 恢复后 0.09s，一个节点就抢到 leader key 并以 `fail_open_serve` 接管，两个节点的 presence key 要再过 0.08s、0.10s 才重新注册（两边重新注册相差约 20ms）；对端若有更新的记录就会丢。改为节点自己的 presence key 连续存在满一个 presence TTL（2s，静默时间）才 campaign（04，`CampaignsOnlyAfterItsPresenceKeyLastedOneTtl`）；etcd_outage 与新增的 etcd_outage_behind（备落后 20 个写）中 etcd 恢复后的每次 campaign 都在本节点重新注册 2s 之后、都 probe 到了对端，后者由记录更新的老 leader 服务，不丢写（11）。
17. 故障注入工具给两个 master 分配了同一个端口：工具用“绑定 0 端口、读出端口号、释放”的方式分配端口，内核可能把刚释放的端口再分给下一次绑定；lease_loss_alone 的一次运行中两个 master 的复制端口都是 58143，后启动的进程绑定失败退出，场景开始前的同步检查报 `standby did not sync`。改为工具在一次运行内不重复分配端口；之后重跑 2 次通过。只影响测试工具，与产品代码无关。
18. 开快照的现有 HA 部署升级后被切到 Simple HA：现有 HA 只在服务期间创建 MasterService，快照线程只在主上运行；Simple HA 的两个节点从启动起都运行 MasterService。复现：两个 master 以 `--enable_ha --enable_snapshot`（本地快照存储，间隔 3s）启动 15s，两边都运行 Simple HA，跟随的备也写了 3 次快照（写的是自己空的 serving 状态，按 `snapshot_retention_count` 轮换时会挤掉主的有效快照）；`enable_snapshot_restore` 则在两个节点启动时都把快照恢复进 serving 状态，升主时作为残留丢弃。改为 `enable_snapshot` / `enable_snapshot_restore` 与 `enable_oplog` 一样保持现有 HA（`DecideSimpleHAMode`，`EnableHaKeepsTheExistingHaWhenNeeded`）；修复后同样的启动两边都运行现有 HA，只有主写快照（2 次），备 0 次。

<!-- markdownlint-enable MD029 -->

### 覆盖范围与限制

单主机、单成员 etcd；未覆盖跨主机网络、etcd 成员故障（以断开连接代替 quorum 丢失）、时钟偏差；除 store_client_freeze 用真实 store client 搬数据外，只覆盖 master 元数据，不搬数据。多 tenant 只有单测（`CheckpointCarriesEveryTenant`），故障注入只用默认 tenant。M7 未完成的部分：性能（写路径 WAL 开销、扫描对读路径的影响、大规模 drain 耗时）；规模测试只记录了时间和 RSS。

## 12 后续工作

- **PullWal 按字节分页**：当前单次最多 131,072 条 entry、5s 超时；后续按字节分页，避免大 entry 撑爆响应。
- **回放加速（按需）**：全量同步后的 WAL 回放是单线程（拉取、解码、逐条写入串行），要求快于 leader 写入速率（03 checkpoint 并发拉取）。若实测（`simple_ha_wal_replay_entries_total` 增速）低于峰值写入速率，先把拉取与写入做成流水线（拉下一批时写当前批），再考虑按 key 分 shard 并行：同一 key 的 entry 必须按 WAL 顺序应用，MOUNT / UNMOUNT / UPDATE 作为全局屏障，跨 shard 的地址复用乱序由热备存储的等待占地址机制处理（04）。
- **热备存储剩下的 O(n) 步骤**（见 04 热备存储）：多 tenant 开启时升主全量重建配额，可改为备 apply 时增量记账；降备清理 leader 才有的状态是 O(n)，不在 crash 切换路径上，但会拖慢让位，100 万对象规模未测。
- **升主时重新加载 tenant 配额策略**（见 07）：开启多 tenant 时，升主在打开门禁前从 connector 重新加载一次策略（`LoadTenantQuotaPoliciesFromStoreOrThrow`），与现有 HA 每个任期重新加载的效果一致；加载失败时沿用当前策略并记 ERROR，不阻塞升主。两个节点要读同一份策略：etcd connector 天然共享，file connector 需要两节点指向同一个文件。
- **store client 切主时不再卡住心跳（可选）**：老主卡死或主机宕机时，store client 的心跳线程卡在发往老主的 Ping 上直到 RPC 超时（默认 30s），新主靠恢复 client 的宽限期（04）保住它的记录。若要缩短，可在 leader 切换时放弃在途的心跳 Ping，或给心跳单独设较短的 RPC 超时；这是客户端改动。
- **显式 redirect（可选）**：当前不引入；若后续需要向非 HA 客户端返回 leader hint，再扩展响应字段 / 错误码。
- **挂载时按端点与地址判重（可选）**：当前沿用只按 segment id 判重，07 中 client 重启后地址重叠的场景会让备侧多清理副本。若要消除，可在挂载时发现同端点、地址重叠、属于另一 client 的旧 segment，先按超时清理的同一路径卸载（写 UNMOUNT），再挂新 segment；检测只比较 segment 元数据，副本扫描是把超时清理本来要做的那次提前。这是共享路径的行为变化，需评审。
- **部分网络分区下的可用性**：老主与 etcd 不通、与备互通时，备按数据完整优先反复让位，老主恢复与 etcd 的连接前没有节点服务（见 07）；当前不处理。实测（11）长轮询之前只要失去 etcd 时有写入在途就会发生，长轮询后备只差在途的那次应答，3 次运行都是接管；可能的改进是降备后保留 WAL 只读，直到对端拉完尾部。
- **分区空窗**：复用 `WaitForViewChange` 后实测 1.1–2.3s，05 按此记录（见 11）；改为一次性续约后不再受 etcd 整秒 TTL 影响，剩余部分来自 T − D 与 lease 回收延迟，代价见 11 第 6 条。
- **NoF / DFS 副本的恢复（可选）**：当前切主后不恢复（见 07）。NoF 可按内存 segment 的做法恢复 NoF 段并按已恢复副本重建分配器；DFS 需要先复制其分配器状态。

2026-10
