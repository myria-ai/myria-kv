---
orphan: true
---

# Mooncake 2.0 推送读的截止时间：按对端时钟判定

2026-11-27 · 第 1 版 · 跨节点时钟差感知的推送截止时间设计（[erasure-coding.md](erasure-coding.md) 配套改动，仅改 real client）

核心方案：不要求两边时钟一致，只要求时钟差稳定；时钟差一变就对那个 owner 暂停推送，稳定后自动恢复。

## 1 问题

推送读：读方把自己内存里的目标地址发给 owner，owner 从盘上读出 value，用 RDMA WRITE 写进这块地址。2.0 默认 `--remote_push=true`。

| 一方 | 约定 | 计时起点 |
| --- | --- | --- |
| 读方 | 发出请求 6 s 后（`kPushReleaseAfter`）不管有没有应答，都放弃这次读，缓冲区交还给 sglang 复用 | 读方**发出**请求时 |
| owner | 3 s 内（`kPushWriteDeadline`）没开始写就不写，写最多再 2 s | owner **开始处理**请求时 |

两边的起点不一致。owner 进程卡顿超过 6 s 时，请求一直在 socket 或 RPC 队列里等；owner 恢复后从头计 3 s，照常写进去，而这块缓冲区早已装了别的数据。

```text
读方:  发请求 ────── 6 s 无应答，放弃 ── 缓冲区装上 key B ──────── sglang 用它
owner: （卡住，请求在队列里）        恢复 ── 重新计 3 s ── RDMA 写入 key A ──┘ 覆盖
```

整条路径没有内容校验，sglang 拿到错的 KV 不会报错。

- 证据：EC 集成第二轮冻结成员主机 15 s，开推送时两次分别错读 23 个和 157 个 value，关推送时 3080 万次读错读 0。错的 value 逐字节等于同一批在途请求里另一个 key 的值。2.0 基线 dc43f64e 同样复现。
- 现网：触发要求从读方发出到 owner 开始处理超过 6 s，概率小，但一旦发生就是静默错误。
- EC 自己的解码缓冲区和编码接收区已经单独做了隔离，不受影响，也不在本 PR 范围内。

## 2 方案

截止时间改由读方定、按 owner 的时钟表示：owner 只要发现已经过了读方给的截止时间，就不写。读方持续测量自己和每个 owner 的时钟差，时钟差不稳定时，对这个 owner 改用拉取（owner 不往读方内存里写，从根上没有这个问题）。

```mermaid
stateDiagram-v2
    [*] --> 未知: 第一次要读这个 owner
    未知 --> 稳定: 连续 3 个样本一致
    稳定 --> 不稳定: 新样本偏离超过容差
    不稳定 --> 稳定: 30 s 内至少 4 个样本都一致
    note right of 稳定: 推送（带截止时间）
    note right of 不稳定: 拉取
    note right of 未知: 先采样，采到之前拉取
```

### 2.1 测量时钟差

- 新增一个很小的 client 间 RPC `peer_clock()`，返回 owner 的墙钟（`system_clock`，µs）。
- 读方在 t1 发出，在 t4 收到 owner 的时间 t_o，得到一个样本：
  - 时钟差 θ = t_o − (t1 + t4) / 2（owner 减读方）；
  - 误差上限 e = (t4 − t1) / 2，即往返时间的一半。
- 每个 owner 保留最近 8 个样本，取往返时间最短的那个作为当前估计 θ̂（误差 ê），和 NTP 的做法一样。
- 采样频率：最近 60 s 内读过的 owner 每 10 s 一次；不稳定的 owner 每 2 s 一次；不在读的 owner 不采样，60 s 没读过就忘掉。在后台的 control 线程上跑，不占读路径。
- 第一次要读某个 owner 时，连发 3 个样本（约 3 个往返，亚毫秒级）。一致就直接进入"稳定"；这之前的那一批读用拉取。

### 2.2 判定稳定

- 容差 τ = 100 ms（常量）。
- 新样本满足 |θ − θ̂| ≤ τ + e + ê 算一致，否则这个 owner 进入"不稳定"：改用拉取，清空样本窗口。
- 不稳定的 owner 在 30 s 内攒到至少 4 个一致的样本，回到"稳定"，恢复推送。
- 固定的时钟差没有问题，例如两边总是差 5 s：θ̂ 就是 5 s，判定时扣掉。只有时钟差**变化**才会暂停推送，例如一方 NTP 步进、手工改时间。

### 2.3 截止时间

- 读方发推送请求时带上 `deadline_owner_us = t_send + θ̂ + kPushWriteDeadline − ê − 100 ms`，即按 owner 时钟表示的"发出后 3 s"，再保守地减去误差和余量。
- owner 处理请求时，把它换算成自己的 steady 时钟：`deadline = min(到达 + 3 s, steady_now + (deadline_owner_us − system_now))`。原有的相对 3 s 判定保留，取两者中早的那个。
- owner 在读盘前、读盘后各检查一次（原有的 `late()` 位置）；过了就不写，回 `LEASE_EXPIRED`，读方按现有逻辑处理，不再拉取。
- 安全边界：截止时间（发出后 3 s）+ 写入上限 2 s = 5 s，读方 6 s 才复用缓冲区，留出 1 s 吸收时钟差估计误差。估计误差 ê 通常是几十微秒，远小于 1 s。

### 2.4 本机时钟跳变

两次采样之间，一方的墙钟被步进（NTP step），而恰好 owner 又卡顿超过 6 s，这种重叠的情况仍可能漏判。两边各自再做一层本机检测：

- owner：每次处理推送请求时比较墙钟和 steady 时钟的差值，和上一次相比变化超过 100 ms，就认为本机时钟跳过。之后 30 s 内拒绝带截止时间的推送，回一个专门的错误码，读方收到后对它改用拉取，并把它标为不稳定。
- 读方：后台采样线程同样检测本机时钟跳变，一旦发现，把所有 owner 标为不稳定。

### 2.5 兼容

- 新增能力位 `kOffloadCapabilityPushOwnerDeadline`，和新的推送 RPC `batch_get_into_offload_object_v4`（v3 加一个 `deadline_owner_us` 字段）。`peer_clock()` 只在 owner 带这个能力位时调用。
- 对老 owner（没有这个能力位），读方照旧用 v3 推送，行为和现在一样，残留风险也和现在一样，不倒退。所有 client 升级完后即全部覆盖。
- 读方在 `--remote_push=false` 时行为不变（一直拉取）。

## 3 实现

| 项 | 数据结构 | 单次开销 | 线程 | 内存 |
| --- | --- | --- | --- | --- |
| 时钟差估计 | `ClockOffsets`：owner endpoint → 最近 8 个样本、θ̂、ê、状态、最后读取时间 | 每次推送查一次（加锁的哈希查找） | 读路径查、control 线程写 | 每个 owner 约 300 B |
| 采样 | 每个活跃 owner 每 10 s 一个 `peer_clock()` RPC（不稳定时每 2 s） | 8 台集群每台每秒约 1 个 RPC | control 线程 | 0 |
| owner 端检查 | 在 `Push()` 开头换算截止时间；本机时钟跳变检测记最近一次的差值 | 两次时钟读取 | RPC 线程 | 几个字 |
| 指标 | 读方：`mooncake_client_push_clock_state{state}`（各状态的 owner 数）、`mooncake_client_push_fallback_pulls_total{reason=clock_unknown\|clock_unstable\|owner_clock_stepped}`、`mooncake_client_push_gave_up_total`（读方 6 s 放弃，原来只有日志；不含 EC 的 fence）、`mooncake_client_push_clock_samples_total`、`mooncake_client_push_clock_local_steps_total`；owner：`mooncake_client_push_owner_deadline_refused_total{reason=deadline\|clock_stepped}` | — | — | — |

- 测试用的时钟偏移：flag `--peer_clock_skew_for_testing=<ms>[@<s>]`（默认空），从启动后第 s 秒起（不写就是一开始），在本机制读到的墙钟上加 ms 毫秒。用来在测试环境模拟固定时钟差和运行中的时钟跳变，不用改主机的系统时间。只影响这个机制，不影响日志和其他逻辑。
- 只改 real client（mooncake-store-v2），和 PR 6（只改 master）没有交集。

### 3.1 实现时补充（2026-11-27）

| 项 | 规则 |
| --- | --- |
| `peer_clock()` 的应答 | 除了墙钟，还带 `refusing`：owner 处在本机时钟跳变后的 30 s 拒绝期内时为真，这期间它的样本不计入恢复。否则读方约 8 s 就能攒够 4 个一致样本，回到稳定，然后在拒绝期里反复被拒 |
| 恢复 | 触发"不稳定"的那个样本不算进恢复需要的 4 个 |
| 丢弃的样本 | 往返超过 200 ms（误差上限超过 100 ms）的样本直接丢弃 |
| 采样失败 | 稳定的 owner 连续 60 s 采样都失败，降为不稳定 |
| 本机跳变判定 | 固定 100 ms，不随空闲时间放宽（Linux 上 slew 同时作用于墙钟和 steady 时钟，两者之差只在步进时变化）。读方除了采样线程，每次计算截止时间时也检测一次 |
| 估计的年龄和 slew 漂移 | NTP 的 slew 本机检测不到，两台主机的时钟差却会按 slew 速率漂移（chrony 最大 83333 ppm）。截止时间改为 `t_send + θ + 3 s − τ − min(e_i + age_i × 83333 ppm)`，窗口里每个样本按自己的误差加上它之后可能的漂移算界，取最紧的那个。这样 owner 开始写最晚在发出后 2.9 s（按真实时钟），1 s 余量不被漂移吃掉。剩余预算不足 1 s 时这次改为拉取（`reason=clock_stale`）；最后一个被接受的样本超过 30 s（被丢弃的样本不算刷新）就转为不稳定 |
| 拉取分块 | 回退到拉取时，一个 owner 组按推送的分组上限（`kGroupKeys`、8 MiB）切块并发拉取。否则一个大组要一次占一整块 owner staging：超过最大块直接失败，排队时还挡住别人的推送。`--remote_push=false` 走同一个函数，也一样分块，其他行为不变 |
| 采样线程 | 跑在第一个 IO 线程上，用独立的连接 |
| 错误码 | owner 拒绝时回 `CLOCK_STEPPED`（−1800）；能力位是 `1 << 3` |
| 第一次读 | 每个 owner 第一次被读，或 60 s 没读被忘掉后再读，那一批用拉取（第 2.1 节）。已有的两个默认"第一次读就推送"的测试，在 SetUp 里先等时钟进入稳定 |

## 4 验证

| 场景 | 看什么 |
| --- | --- |
| 单测 | 估计器（注入时钟）：固定差、抖动、跳变、恢复；owner 截止时间换算；能力位和老 owner；本机跳变检测 |
| 冻结 owner 15 s × 4 次，默认推送（EC 第二轮的 s7 场景） | 错读 0（第二轮是 23 和 157） |
| 一台设固定 +5 s 偏移 | 推送照常，推送比例和不设偏移时一样，错读 0 |
| 一台设 `--peer_clock_skew_for_testing=2000@600`（运行 10 分钟后跳 +2 s） | 这台进入不稳定、改为拉取；约 30 s 后恢复推送 |
| 新读方配老 owner | 照旧 v3 推送 |
| 稳态性能 | off 模式改前改后：batch_get 和 ssd_remote 的 p99、推送比例、client CPU |
