---
orphan: true
---

# Mooncake 2.0 跨主机双副本与熔断：从 1.x 迁移

2026-11-19 · 设计说明 · 分支 `feat/multi-replica-2.0` · 1.x 的设计见 [跨主机双副本](../cross-host-replica.md)，2.0 real client 见 [real-client.md](real-client.md)

memory engine、local engine 和 Transfer Engine（TE）都叫 engine，本文始终写全称。

## 1 背景与结论

1.x 的跨主机双副本和熔断机制已合入当前代码基线：

| 2.0 上的提交 | dev 上的提交 | 内容 |
| --- | --- | --- |
| `27c6b864` | `6a47b907` | 跨主机双副本（master + 1.x client） |
| `12821982` | `8b0ae355` | 双副本过 Simple HA 的测试（master） |
| `3992baa8` | `0309bcf9` | 熔断：发往不可达对端的请求立即失败（1.x client） |
| `4802c246`、`9c0489e7` | `71c14335`、`6d8e48f7` | deploy：SSD bucket 按 FIFO 淘汰；各集群显式写 `cross_host_replica_mode=off` |
| `368fb5f5` | — | `UPSTREAM_REVIEW.md` 登记以上提交 |

2.0 的 master 就是 1.x 的 master（总体设计 4.1），master 侧的改动随合并全部到位；1.x client 侧的改动只在 `mooncake-store/` 里，2.0 real client（`mooncake-store-v2/`）一行没变。逐项核对后：

- **2.0 已有、不用再做**：master 侧全部；熔断（2.0 的对端租约，real-client.md 第 9 节第 8 条）；1.x 为双副本修的几个 client 问题，在 2.0 里不存在（第 3 节）。
- **要在 2.0 real client 上做**：协议字段、选副本时跳过不可读的副本、put 部分成功、SSD 读的 Backup Read（`--remote_push=false` 时失败和慢都补发，`true` 时只在失败时补读，第 4 节）。

第 4 节的改动已全部合入。`--cross_host_replica_mode` 支持 `off` / `mem2_ssd2` / `mem1_ssd2` / `mem1_ssd_ecN`：当设为 `off` 时每个 key 只留一份 SSD，去重后能存的 key 翻倍，配合 real client 的 SSD LRU 淘汰可显著延长 SSD 保留时间（解决大集群下双盘副本导致 SSD 保留时间缩短、命中率下降约 3 pt 的问题），代价是单机故障时无第二份副本；小集群或对高可用要求更高时可启用 `mem1_ssd2`，中大集群推荐启用 `mem1_ssd_ecN`。

## 2 1.x 实现梳理

master 侧（`27c6b864`、`12821982`，2.0 原样使用）：

| 项 | 1.x 设计文档 | 做法 |
| --- | --- | --- |
| 第二副本分配 | 第 1 节 | flag `mem2_ssd2` 时，为 `replica_num==1` 的纯内存 put 在第一副本所在主机以外按空闲比例加权选第二份；失败退回单副本 |
| offload 与 LOCAL_DISK | 第 2 节 | 每个源副本各自钉住、各自落盘；LOCAL_DISK 每台主机一份 |
| 内存淘汰 | 第 3 节 | 轮到的对象删除全部可淘汰的内存副本 |
| 保护状态统计 | 第 4 节 | `master_object_protection_*` |
| 副本按心跳排序 | 第 5 节 | 同类型内按 owner 心跳丢失时间 L 排序，LOCAL_DISK 把失联的排在**前面**（1.x client 取最后一份）；`GetReplicaListResponse` 末尾追加每个副本的 `{L, host_id}` |
| PutEnd 按副本提交 | 第 7 节 | `ObjectMeta` 末尾追加写成功、写失败的副本 ID 集合，master 校验后提交成功的、释放失败的 |

1.x client 侧（`27c6b864`、`3992baa8`）：

| 项 | 1.x 设计文档 | 做法 |
| --- | --- | --- |
| C1 透传 `{L, host_id}` | 第 5 节 | `QueryResult::HeartbeatOf` |
| C2 put 部分成功 | 第 7 节 | `IsCrossHostPartialPut`：分到的内存副本数大于 `replica_num` 且没有 NoF/DFS 副本时，每份照写，至少一份成功就 PutEnd 带上副本 ID 集合；Upsert 全成全败 |
| C3 Backup Read | 第 8 节 | 远端 LOCAL_DISK 读（拉取的第一段）超过 1 s 未返回或返回失败时，向另一台主机上心跳在线的副本补发，按 key 以先读到完整数据的一方为准 |
| C4 熔断 | 第 9 节 | `SegmentHealth`（TE）和 `PeerHealthTable`（client 之间 RPC）：判定不可达后请求立即失败，后台每 3 s 探测，60 s 没人问就忘掉 |
| C4 读时跳过 | 第 6 节 | `SelectAvoiding`：选中的副本 L > 0 或 segment 被熔断时，在其余副本中按同样优先级重选，可以换主机、换类型；没有可换的保留原选择 |
| C4 超时 | 第 9 节 | client 之间 RPC 连接 3 s；TE 握手 3 s、连接暂停 3000 ms |
| 修正 | — | 同节点批量写（`prefer_alloc_in_same_node`）跳过 DFS 副本；BatchUpsert 不走部分成功 |

指标（1.x client）：`client_replica_breaker_reselected_total`、`client_offload_backup_read_on_{slow,failure}_total`、`client_offload_backup_read_won_total`、`client_segment_breaker_{opened,refused,recovered}_total`。

## 3 2.0 已有的部分

### 3.1 master 侧

全部随合并到位，2.0 不再改 master（总体设计第 7 节）。多 master 下 flag 按 master 生效：第二副本只放在这个 master 名下的主机上，每个集群至少要有两台主机，各 master 的 flag 应一致；master 之间仍互不感知。

`mem1_ssd2`（1.x 设计文档第 11 节，2026-11-20）只改 master：第二副本落盘后，master 删掉它的内存副本。2.0 real client 不用改。它看到的分配、写入和 PutEnd 都和 `mem2_ssd2` 一样，只是之后查副本时，第二副本只剩 LOCAL_DISK。key 命中 `--skip_offload_key_suffixes` 时 master 不分配第二副本，client 看到的就是单副本写入。

### 3.2 熔断

2.0 的对端租约（`PeerLeases`，real-client.md 第 9 节第 8 条）覆盖了 1.x 的 C4 熔断，而且范围更大，不移植 1.x 的 `PeerHealthTable` 和 `SegmentHealth`：

| | 1.x | 2.0 |
| --- | --- | --- |
| 表 | 内存 segment（TE endpoint）、client 之间 RPC，两张 | `memory_leases_`（memory engine 的 TE 地址）、`disk_leases_`（对端 real client 的 RPC 地址），两张 |
| 判定不可达：内存 | `TRANSFER_FAIL`（批次只涉及一个远端 segment 时）、segment 打不开 | 一批里发往它的 TE 传输全部失败、握手失败、2 s 内一个都没结束且 TCP 连不上它的握手端口（`NoteMemoryPeers`、`NoteStalledPeers`），读写都算 |
| 判定不可达：RPC | 连接失败、请求超时 | 连不上、调用超时、判活不答、对端不服务读 |
| 被拒的请求 | 不交给 TE / RPC 立即失败 | 读写内存在 `OpenSegment` 之前以 `TRANSFER_FAIL` 失败（put 随之撤销）；读盘整组以 `RPC_FAIL` 失败 |
| 探测与恢复 | 每 3 s 探测 | 后台每 2 s 探测；内存在 TE 的连接暂停过后才探测 |
| 遗忘 | 60 s 没人问 | 5 min（`peer_forget_after`） |
| 超时 | RPC 连接 3 s；TE 握手 3 s、暂停 3000 ms | RPC 连接 1 s、探测 1 s；TE 握手 1 s、暂停 10 s（`real_client_main.cpp`） |
| 开关 | `MC_STORE_PEER_BREAKER` | 无，常开 |
| 指标 | `client_segment_breaker_*` | `mooncake_peer_lease_*{of="disk"\|"memory"}` |

两边的超时和探测参数各自保持，不对齐（`UPSTREAM_REVIEW.md` 已登记）。2.0 不加 `MC_STORE_PEER_BREAKER`，也不加 `client_segment_breaker_*` 这组指标名：它们是 1.x 这次新加的，线上面板还没有在用，2.0 已有自己的一组。

### 3.3 不存在的问题

| 1.x 的问题 | 2.0 |
| --- | --- |
| 同节点批量写和 DFS 副本、`prefer_alloc_in_same_node` 下只写第一份（1.x 评审 R3） | 2.0 的 put 对 `prefer_alloc_in_same_node` 返回 `INVALID_PARAMS`，非内存副本按 `INVALID_REPLICA` 失败（`DataPath::Put`） |
| BatchUpsert 不能走部分成功 | 2.0 没有 Upsert |
| 6 条读路径都要接跳过逻辑、batch get session 只在内存副本中选 | 2.0 的读都经 `DataPath::Get`（`Size` 也用同一个 `Choose`），没有 session |
| offload 时每个 owner 只落自己那份 | 2.0 的 offload 只从本机 segment 上的副本读（`DiskTier`），天然只落自己那份 |
| LOCAL_DISK 每台主机一份要求 segment 带 `host_id` | 2.0 mount 时带 `HostIdOf(local_hostname)`，put 也带 `host_id`；实例 id 跨重启稳定，不会因 client_id 变化被同机替换以外的规则误删 |

### 3.4 写两份已经在做，只是全成全败

2.0 的 `Put` 本来就把 PutStart 给的每份内存副本都写一遍（`data_path.cpp:703`），只是任何一份失败（包括被租约拒绝）整个 key 就撤销。所以 flag 打开后 2.0 不会少写一份，缺的是部分成功（4.3）。

## 4 要在 2.0 上做的部分

按依赖分四步，每步一个提交，带单测。flag 关闭时每一步合入前后的行为都不变。

### 4.1 协议字段

`legacy_master/wire_types.h` 跟 1.x 的 `rpc_types.h` 对齐，都用 `struct_pack::compatible` 追加在末尾，新老 master 双向兼容：

```cpp
struct ReplicaWriteOutcome { std::vector<uint64_t> succeeded, failed; };
struct ObjectMeta {
    std::string key;
    std::optional<uint64_t> object_checksum;
    struct_pack::compatible<ReplicaWriteOutcome, 1> replica_outcome;
};
struct ReplicaHeartbeat { uint64_t heartbeat_lost_ms{0}; std::string host_id; };
struct GetReplicaListResponse {
    std::vector<ReplicaDescriptor> replicas;
    uint64_t lease_ttl_ms = 0;
    std::optional<uint64_t> object_checksum;
    struct_pack::compatible<std::vector<ReplicaHeartbeat>, 1> replica_heartbeats;
};
```

- 老 master 不返回 `replica_heartbeats`，2.0 把每个副本的 L 按 0 处理；条数和 `replicas` 不一致时也按 0 处理。
- `tests/fake_master.h` 要能：按 `replica_num` 分配并可配成多给一份跨主机副本；返回 `replica_heartbeats`，单测可以把某个 owner 标成失联；按 master 的规则校验 `replica_outcome`（成功集合非空、两集合不相交、合起来等于写入中的内存副本），提交成功的、释放失败的。
- `COPIED.md` 登记 `wire_types.h` 新拷的两个结构。

### 4.2 选副本：跳过不可读的副本

**这是 flag 打开后 2.0 的一个真问题**：master 把失联主机的 LOCAL_DISK 排在前面（为 1.x 取最后一份而设计），而 2.0 的 `DataPath::Choose`（`data_path.cpp:674`）取的是**第一个**远端 LOCAL_DISK。故障后，2.0 会恰好选中失联的那份。

改法同 1.x 的 `SelectAvoiding`：先按现有规则选（本机内存 > 远端内存 > 本机 LOCAL_DISK > 远端 LOCAL_DISK）；选中的副本不宜读时，在其余副本里按同样优先级重选，可以换主机，也可以换类型（例如远端内存都不宜读，改读另一台主机的 LOCAL_DISK）；都不宜读时保留原来的选择。

**不宜读**：

| 副本 | 条件 |
| --- | --- |
| 任何副本 | `replica_heartbeats` 里它的 L > 0（owner 失联超过 3 s） |
| 内存副本（远端） | 它的 TE 地址在 `memory_leases_` 里 |
| LOCAL_DISK（远端） | 它的 owner RPC 地址（`local_disk()->transport_endpoint`）在 `disk_leases_` 里 |

- 第三条 1.x 没有（1.x 读 LOCAL_DISK 只看 L，被熔断的会被选中再失败，靠 Backup Read 补救）。2.0 两张表都有，一起用，少一次失败。
- 查租约不能用 `Admit` 或 `Refuse`：前者可能返回 `kProbeFirst`、把这次请求变成探测，两者都计入被拒次数（`mooncake_peer_lease_refused_total`）。在 `PeerLeases` 上加一个 `IsDown(endpoint)`：只回答是否在熔断中，更新最近被问的时间（选副本也算有人问，同 1.x），不计被拒、不触发探测。
- 本机内存和本机 LOCAL_DISK 只看 L：读方自己失联时它们也会被换掉，同 1.x。
- `Get` 和 `Size` 都用新的 `Choose`；previous 集群（master-router.md 3.2）返回的列表同样处理。
- 换选计入 `client_replica_breaker_reselected_total`（1.x 的名字，2.0 的指标按 1.x 的名字导出，`fd35a828`）。

### 4.3 put 部分成功

- **开启条件**同 1.x 的 `IsCrossHostPartialPut`：PutStart 给的内存副本数大于请求的 `replica_num`，且没有 NoF、DFS 副本。flag 关闭或老 master 时不会多给，这个条件本身就是能力探测。
- **逐副本记录成败**：现在 `Transfers` 只记到 key（`copy_key`、`request_key`、`failed`）。改成同时记到副本：`copy_replica`、`request_replica`，以及每个 key 的副本 ID 列表和每份的成败。
  - 被租约拒绝、握手失败的副本：记为失败，**继续**写同一 key 的其他副本（现在是 `break` 出副本循环）。
  - 本机 memcpy 的副本和经 TE 的副本一样记。
- **提交**：
  - 部分成功的 key，一份以上写成功：PutEnd 带上 `replica_outcome`；
  - 全部失败：照旧 `BatchPutRevoke`；
  - 不满足开启条件的 key：照旧全成全败，PutEnd 不带这个字段。
- master 要求 client 等所有传输结束后再上报失败的副本（它随即释放这些 buffer）。2.0 的 `Run` 本来就等所有传输结束、释放 batch 后才返回，满足。
- PutEnd 被拒（`INVALID_PARAMS`，副本集合对不上；`OBJECT_NOT_FOUND`，PutStart 和 PutEnd 之间切主）时，这个 key 按失败返回，不撤销，同 1.x 和今天的 2.0：master 按 `put_start_discard_timeout` 清理没完成的 put。
- master 侧已有 `master_put_replica_write_failed_total`，client 不加新指标。

### 4.4 SSD 读的 Backup Read：按 `remote_push` 分两种

1.x 的 Backup Read（1.x 设计文档第 8 节）在远端 LOCAL_DISK 读的第一段**失败**或**慢**（超过阈值未返回）时，向另一台主机上的副本补发。它安全的前提是：拉取的第一段只把数据读进 owner 自己的中转缓冲区，不写读方的目标 buffer，输掉的一方只占它自己 owner 的缓冲区。

2.0 远端读有两种方式（real-client.md 3.3），由读方的启动参数 `--remote_push` 和对端的能力位共同决定（`DataPath::PushCapabilities`）：

| `--remote_push` | 对端 | 实际读法 |
| --- | --- | --- |
| `false` | 任何 | 拉取，同 1.x：第一段 `batch_get_offload_object` 读进对端的中转缓冲区，第二段读方 RDMA 读回，再 `release_offload_buffer` |
| `true`（默认，现网 deploy 没设） | 2.0（声明了推送和推送截止时间两位） | 推送：对端直接 RDMA 写进 dummy client 的 buffer |
| `true` | 1.x，或没回答能力位 | 拉取 |
| `true` | 2.0，推送失败但不像对端挂了（不是 `RPC_FAIL`、超时、`OBJECT_NOT_FOUND`、`LEASE_EXPIRED`） | 推送后回退成拉取 |

**Backup Read 只看 `--remote_push` 一个参数**，不看这一次实际走了哪种读法：

| | `--remote_push=false` | `--remote_push=true` |
| --- | --- | --- |
| 失败 | 立即向另一台主机补发 | 补读一次 |
| 慢（超过阈值） | 向另一台主机补发，两边并行 | 不补发 |
| 推送失败后回退拉取 | —（不推送） | 不补读，回退拉取的结果就是这次读的结果 |

#### 4.4.1 `--remote_push=false`：失败和慢都补发，同 1.x

**补发对象**：从这次查询返回的副本列表里，按 4.2 的规则选另一台主机上的 LOCAL_DISK（L 为 0、owner 不在 `disk_leases_` 里），排除主候选的 owner；按 owner 分组发送。没有这样的副本，就不补发。不重新查 master：慢的阈值是 1 s，失败在阈值之前就返回，租约（默认 10 s，`default_kv_lease_ttl`）都还够用。

**触发**：

- **失败**：主候选的第一段在阈值之前返回失败，包括 owner 被租约拒绝（`ReadRemoteDisk` 开头的 `Refuse`），立即补发。
- **慢**：主候选的第一段超过 `MOONCAKE_OFFLOAD_BACKUP_READ_THRESHOLD_MS`（默认 1000）还没返回，补发，主候选不取消。拉取的第一段有快速判活（发出 2 s 后每 2 s 探测一次），对端失联时约 3 s 失败，所以"慢"能把它缩短到约 1 s 加一次正常读。

**结算**，按 key，同 1.x：

- 先从第一段先成功返回的一方做第二段 RDMA，成功才算读到；失败不放弃这个 key，等另一方的第一段返回后再从它读；两方都读不出来才失败，返回最后一个错误。
- 每个第一段的中转缓冲区，在它的第二段做完后就 `release_offload_buffer`：之后不会再从这一方读（第二段失败的 key 改从另一方读）。输掉的一方返回后只释放；一直不返回的由 owner 按 `gc_ttl` 回收。
- 所有 key 读到（或两方都结束）就返回，不等还没回答的主候选：它的第一段在后台等完，回来时只释放缓冲区，不再写目标 buffer（第一段由 `watches` 跟踪，`Stop` 等它们结束）。
- 第二段按 key 读进目标 buffer，同一个 key 只有一方做第二段，所以目标 buffer 只写一次。
- `PullRemoteDisk` 拆成第一段（`PullAsk`）、第二段（`PullMove`）和释放（`PullRelease`）三步；`HedgedPull` 用它们，第二段一次只做一个，同一个 key 的目标 buffer 只写一次。

**计数**：按"慢"补发的 key 计入 `client_offload_backup_read_on_slow_total`，按"失败"补发的计入 `client_offload_backup_read_on_failure_total`，最终由备份方读到的计入 `client_offload_backup_read_won_total`。

#### 4.4.2 `--remote_push=true`：只在失败时补读

**慢了不补发**：推送时对端直接写目标 buffer，两边并行会写同一块 buffer，迟到的一方可能把已经交给 sglang 的数据写坏。在推送下做慢补发，得让备份方先拉进暂存区、按 key 结算后再拷进目标 buffer，多一次拷贝和一套结算，而它只缩短故障刚发生时在途那几批的延迟（见下面"和 1.x 的差别"），不做。

**触发**：主候选的远端读最终失败，并且这次读**没有**经过"推送失败后回退拉取"。也就是：

- owner 被租约拒绝；
- 推送没发出去、连不上、超时，或 fence 到 `kPushReleaseAfter`（6 s）对端仍未结束；
- 推送返回 `OBJECT_NOT_FOUND`、`LEASE_EXPIRED`（对端的副本可能已经淘汰，另一台主机的还在）；
- 对端不推送（1.x、没回答能力位）时直接拉取，拉取失败。

推送失败后回退成拉取的，不论回退的拉取成败，都不补读：回退本身已经是对同一个对端的一次重试，再补读只多一层逻辑，而这种失败（对端在线、推送失败）不是双副本要应对的主机故障。

**为什么补读是安全的**：`ReadRemoteDisk` 返回失败时，对端已经不会再写这批 buffer：

- 推送没发出去（`!sent`）：对端什么也没收到；
- 推送发出去了但失败或没回答：fence 等到对端确认结束，最长到 `kPushReleaseAfter`，之后对端不会再写（`kOffloadCapabilityPushDeadline`）；
- 拉取：读方自己发起 RDMA，返回时已经结束。

**做法**：

1. 第一轮照常：本机内存、远端内存、本机盘、远端盘一起读完（`Run` 和 `ReadRemoteDisk`）。`ReadRemoteDisk` 给每个失败的 key 标上能不能补读（经过回退拉取的不能）。
2. 对能补读的 key，重新向它们的 master 查一次副本列表（`BatchGetReplicaList`，previous 也照常查）：第一轮推送最长卡 6 s，原来的租约所剩无几；重查也能拿到最新的心跳和租约状态。
3. 按 4.2 的规则选副本，排除刚失败的 owner；选到的不是第一轮读的那份才补读，否则按第一轮的结果失败。补读可以落在本机盘、另一台主机的盘，也可以是期间回迁出来的内存副本。
4. 补读走和第一轮一样的读路径，只补一轮，补读里再失败不再补。成功按成功返回，失败按补读的错误返回。
5. 发起补读的 key 计入 `client_offload_backup_read_on_failure_total`，补读成功的计入 `client_offload_backup_read_won_total`。

**和 1.x 的差别**：主候选的主机断电、断网、进程卡住时，1.x 到 1 s 阈值就补发；这里要等这批推送超时（最长 6 s）才补读。之后租约生效，发往它的读立即失败，并由 4.2 在选副本时直接避开，所以只影响故障刚发生时在途的那几批。

#### 4.4.3 两种模式共同的部分

- **范围**：只针对远端 LOCAL_DISK 的读。内存副本读失败不补读，同 1.x（1.x 设计文档第 10 节）：第一次失败后租约随即生效，之后的读由 4.2 避开它。本机盘读失败也不补读。
- **开关**：沿用 1.x 的 `MOONCAKE_OFFLOAD_BACKUP_READ`，默认开，`0`、`false`、`no`、`off` 关闭，两种模式都关。
- **阈值**：`MOONCAKE_OFFLOAD_BACKUP_READ_THRESHOLD_MS` 只在 `--remote_push=false` 时生效；`--remote_push=true` 时读到它打一条 INFO 说明不生效。
- **升级期间的代价**：`--remote_push=true` 读 1.x 对端时实际走拉取，但仍按 4.4.2 只在失败时补读，没有"慢"的补发。只影响新老混跑的那段时间，换来的是判断只看一个启动参数。

## 5 指标与配置

| 指标 | 来源 | 2.0 |
| --- | --- | --- |
| `client_replica_breaker_reselected_total` | 1.x C4 | 新增（4.2） |
| `client_offload_backup_read_on_failure_total` | 1.x C3 | 新增，两种模式都计（4.4） |
| `client_offload_backup_read_on_slow_total` | 1.x C3 | 新增，只在 `--remote_push=false` 时计（4.4.1） |
| `client_offload_backup_read_won_total` | 1.x C3 | 新增，两种模式都计（4.4） |
| `client_segment_breaker_*` | 1.x C4 | 不加，用已有的 `mooncake_peer_lease_*`（3.2） |

| 配置 | 2.0 |
| --- | --- |
| `--cross_host_replica_mode`（master） | 已有，默认 `off`，另可按需配置 `mem1_ssd2` / `mem2_ssd2` / `mem1_ssd_ecN` |
| `--remote_push`（2.0 real client，已有） | 决定 Backup Read 的模式：`false` 失败和慢都补发，`true`（默认）只在失败时补读（4.4） |
| `MOONCAKE_OFFLOAD_BACKUP_READ` | 新增读取，默认开，两种模式都受它控制 |
| `MOONCAKE_OFFLOAD_BACKUP_READ_THRESHOLD_MS` | 新增读取，默认 1000，只在 `--remote_push=false` 时生效；`true` 时读到打 INFO |
| `MC_STORE_PEER_BREAKER`、`MC_RPC_CONNECT_TIMEOUT_MS` | 不读，2.0 用自己的租约和超时 |

## 6 兼容、升级与回滚

| master | client | 结果 |
| --- | --- | --- |
| 不带双副本的老 master | 2.0（本文改动后） | 不返回心跳（L 按 0）、不多分配（不走部分成功）；Backup Read 只有在对象本来就有两份 LOCAL_DISK 时才有副本可补 |
| 带双副本，flag 关 | 2.0（改动前或后） | 和今天一样 |
| 带双副本，flag 开 | 2.0（**改动前**） | **不能这样部署**：故障后先读失联主机的 LOCAL_DISK（4.2），一份写失败整个 put 失败（3.4），没有补读 |
| 带双副本，flag 开 | 2.0（改动后） | 本文的目标状态 |
| 带双副本，flag 开 | 1.x client 和 2.0 client 混跑 | 两边都带双副本即可；1.x 老 client 的限制见 1.x 设计文档"兼容、升级与回滚" |

- 升级顺序同 1.x：先升级 master（flag 关），再升级全部 client，最后打开 flag。master 默认开启，所以升级期间要显式写 `--cross_host_replica_mode=off`，client 全部升级后再去掉或改成 `mem1_ssd2`。
- 2.0 real client 之间的远程读协议不变；读 1.x 对端时照旧拉取。
- 回滚：关 flag。已有的双副本对象保留到自然淘汰。

## 7 测试与验收

**单测**（`real_client_data_test`，用 4.1 的 fake master）：

- 4.1：新老字段互通（老 master 不带心跳；PutEnd 带不带 outcome）。
- 4.2：选中的副本正常时不换；L > 0、内存租约、读盘租约三种情况各换一次；换到另一台主机的内存副本；内存都不宜读时换成 LOCAL_DISK；都不宜读时保留原选择；本机副本不因远端副本不宜读被换掉；`IsDown` 不计被拒、不触发探测。
- 4.3：一份成功一份失败（TE 失败、被租约拒绝、握手失败、本机 memcpy 一份）都提交成功；全部失败撤销；不满足开启条件时全成全败；PutEnd 被拒时按失败返回；副本 ID 集合正确。
- 4.4.1（`--remote_push=false`）：阈值前成功不补发；超过阈值补发、备份方先读到；第一段失败立即补发；owner 被租约拒绝立即补发；先成功的一方第二段失败后改从另一方读；两方都失败返回最后的错误；目标 buffer 每个 key 只写一次；两边的中转缓冲区都释放；阈值可配。
- 4.4.2（`--remote_push=true`）：推送失败（没发出去、超时、fence 到截止时间、`OBJECT_NOT_FOUND`）后补读另一台成功；对端是 1.x、直接拉取失败也补读；推送失败后回退拉取的，不论成败都不补读；超过阈值不补发；fence 结束前不补读；补读也失败时返回补读的错误；只补一轮。
- 4.4.3：没有别的副本时不补读；开关关闭时两种模式都不补；内存副本、本机盘读失败不补读。

**测试环境**（1.x master 开 `mem2_ssd2`，两台以上主机跑 2.0 real client，复用 real-client.md 第 9 节第 8 条的故障脚本）：

| 场景 | 看什么 |
| --- | --- |
| 正常写读 | 两份副本落在不同主机、各自落盘；put 延迟和单副本相比 |
| kill -9 一台的 real client | 故障后约 5 s 内读切到另一台；在途那批的补读；put 部分成功 |
| SIGSTOP 一台，`--remote_push=true` | 在途推送最长 6 s 后补读成功；之后的读直接避开 |
| SIGSTOP 一台，`--remote_push=false` | 在途拉取到 1 s 阈值按"慢"补发、读到；之后的读直接避开 |
| 断网（down RoCE 口或整机断网） | 同上；内存副本的读、写按租约失败或避开 |
| M=2 个 master | 每个集群的第二副本只落在自己名下的主机上 |

验收沿用 1.x 设计文档"验收标准"里故障窗口的命中、读写和首次失败延迟三项；首次失败延迟按 2.0 的推送截止时间放宽到 10 s 以内。

## 8 待定问题

1. **内存副本读失败后补读**（4.4 范围）：1.x 不做。2.0 的内存读是读方自己发起的，结束后没有迟到的写，补读是安全的，代价是失败路径上多一轮。如果测试环境里在途批次的失败占比明显，再加。
