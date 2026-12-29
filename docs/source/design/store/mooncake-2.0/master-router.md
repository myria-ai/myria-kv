---
orphan: true
---

# Mooncake 2.0 master-router 设计

2026-11-18 · 设计说明 · 总体设计见 [architecture.md](architecture.md)（4.2 root 集群、5.4 直连组件），real client 见 [real-client.md](real-client.md)

**名称**：叫 master-router，不叫 router，以免和 sglang-router 混淆。sglang-router 把请求分给 sglang worker，master-router 只负责找到 master。

## 1 目标与边界

**目标**：所有要访问 master 的地方都通过一个轻量级的库拿到 master 的地址，不再各自实现发现逻辑。**master-router 只提供路由**：告诉使用方一个 key 或一个集群该找哪个 master、它现在的 leader 是谁；请求由使用方自己发。它提供：

- 多套 mooncake 集群（多个 master）的地址：root 集群的 vnode_table 里列出的每个 master，以及它们当前的 leader；
- vnode 到 master 的查询，以及 vnode_table 的版本；
- 订阅某个 master 的 leader change 和 vnode_table 的更新，以回调方式通知。

**使用方，按接入顺序**：

1. 2.0 的 real client：先在它上面跑通；
2. memory engine：阶段 2 改为直接向 master 注册时使用（architecture.md 第 13 节）；
3. 其他直连 master 的组件，如 sglang-router 查询 cache 命中、管控平台：master-router 提供 C ABI，由这些组件的维护方接入。sglang-router 的代码不由本项目修改（8 节）。

**要收敛**：master 地址、切主、多 master 这三件事只在 master-router 里处理。不收敛的话，每个组件都要各自感知 master 地址、跟踪切主、理解多 master 的布局，以后任何一处变化都要改所有组件。

**不做**：

- 不发 master 的业务 RPC（Put、Get、Exist 等），也不做批量请求的拆分、合并和重试。替业务发查询，就要在调用方的进程里占用线程、连接池等资源，还要和调用方的异步模型、超时和取消配合（2026-11-19 再次确认）。这些由使用方自己做：real client 有自己的实现（architecture.md 5.3），外部组件的协议各不相同（如 router 走 HTTP `/batch_query_keys`）。
- 不写 etcd：vnode_table 由运维规划工具写入（3.1），master_view 由各 master 的 Simple HA 写入。master-router 只读，例外是两样路由元数据，都由 real client 经 C++ 接口写：表的备份（第 5 节），以及启动时登记自己集群的 master（3.1）。C ABI 只读。

## 2 etcd 布局：root 集群

一套 mooncake 集群就是今天的样子：一对 Simple HA master，加上它名下的 mc-client，用 cluster_id 标识，用自己的 etcd（也可以和别的集群共用一套）。其中**一套被指定为 root 集群**，它的目录下多一个 vnode_table：

```
root 集群的 etcd：
  mooncake-store/<root>/master_view        root 的 leader（今天就有）
  mooncake-store/<root>/vnode_table        vnode → master 的映射和版本（新增）
  mooncake-store/<root>/masters/<id>       各集群登记的 master 地址（新增，3.1）
其他集群的 etcd（各自独立，或者和 root 共用）：
  mooncake-store/<B>/master_view           B 的 leader（今天就有）
```

- **任何一套集群都可以作为 root**：一套集群写入 vnode_table 后就成为 root。今天的集群不改布局，就可以被列进 root 的 vnode_table（**收编**）。
- **没有 vnode_table 就是单 master**：所有 vnode 都指向 root 自己（M=1），和今天的单集群一样。所以 master-router 对今天的集群直接可用，不依赖 master 的改造。
- **爆炸半径**：每套集群的选主和 master_view 仍在它自己的 etcd 上。root 的 etcd 只多承担一个很少变化的 vnode_table；它不可用时，master-router 继续使用缓存的表（5 节），各 master 照常工作。
- **配置**：`--master_server_address` 和 `--cluster_id` 和 1.x 一样，填本机所在集群的；本机的内存和本地盘注册到这个集群（architecture.md 6.3）。成员集群的 mc-client 再加 `--root_master_address`（root 的 etcd）和 `--root_cluster_id`；不加就是自己当 root，也就是今天的单集群。所以今天的部署参数一个都不用改，收编一套集群只给它的 mc-client 加这两个参数。
  - 原来的做法是所有 mc-client 都填 root 的地址，自己的集群用 `--home_cluster_id` 另给，不填就取 root。改掉的原因有两个：成员集群要改原有的参数；新机器第一次启动忘了填 home，会被记成 root，不报错，以后每次重启都沿用。
- **master 登记**：mc-client 启动时把自己集群的 master 地址登记到 root 的 etcd 上（`mooncake-store/<root>/masters/<cluster_id>`），vnode_table 由工具按登记分配（3.1），不用手填每个 master 的地址。

**更换 root**：所有使用方都配置了 root 的地址，换成另一套集群当 root，就要改所有使用方的配置。建议做法：

1. 把 vnode_table 原样复制到新 root；
2. 在旧 root 的 vnode_table 里加上 `moved_to`（新 root 的地址），master-router 读到后改为跟随新 root；
3. 使用方的配置按各自的节奏逐步改成新 root。

在这之前，旧 root 的 vnode_table 要一直保留。

难点是让所有 mc-client 都知道 root 换了：root 是启动参数，不改配置的 client 每次启动仍然先读旧 root。按上面的做法，在跑的 client 读到 `moved_to` 就跟过去；新启动的 client 先读旧 root 再跳转，所以旧 root 的 etcd 要一直保留，直到所有配置都改完。另一种做法是 root 的 etcd 地址用一个稳定的域名或 VIP，换 root 只改解析，client 的配置不变。两种做法都还没定，等多集群部署时再定（2026-11-18 暂缓）。

## 3 vnode_table 的格式

存在 etcd 的一个值里，原子更新，JSON 格式：

```json
{
  "version": 7,
  "masters": {
    "A": "etcd://10.0.0.1:2379,10.0.0.2:2379",
    "B": "etcd://198.51.100.1:2379"
  },
  "vnodes": [{"from": 0, "to": 2047, "master": "A"},
             {"from": 2048, "to": 4095, "master": "B"}]
}
```

- **`version`**：由规划工具写入，每次修改加一。master-router 只接受比手上的更大的版本，使用方用它判断表是否更新过。（原来还设想作为 master 返回 `WRONG_SHARD` 时带的 epoch；master 不感知多 master 后不需要，architecture.md 5.3。）
- **`masters`**：cluster_id → 这个 master 的地址。写法和 mc-client 的 `--master_server_address` 一样：`etcd://端点,...` 表示读那套 etcd 上的 `mooncake-store/<cluster_id>/master_view`，`host:port` 表示直连。root 自己也在里面。
- **`vnodes`**：闭区间 `from`–`to` 归 `master`，按顺序覆盖 0–4095，不重不漏。用区间而不是 4096 项的数组，表小，也方便人看；写成对象而不是 `[起, 止, id]` 数组（2026-11-18 实现时改），各字段有名字，也能直接按结构体解析。
- **校验**：版本不比手上的大、区间不完整、引用了 `masters` 里没有的 cluster_id、cluster_id 为空或超过 63 字节（C ABI 的定长字符串）、地址写法不对，master-router 都整张表拒绝，继续使用旧表，记一条告警，计数加一。
- **表被删掉**：继续用最后一张表，记一条告警。只有启动时就没有表，才当作只有 root 一个 master。
- vnode 的算法不在表里：`vnode = xxh64(rh, seed=0) >> 52`（architecture.md 5.1）。master-router 在查路由时计算，使用方不必自己实现（第 4 节）。

### 3.1 master 登记和规划工具 `mooncake_vnode_table`

各集群的 mc-client 自己登记 master 的地址，工具只负责给已登记的 master 分配 vnode，不用再手填每个 master 的地址。实现和 master-router 在同一处（`vnode_table.h`、`master_router.h` 的 `RegisterMaster`），共用表的解析和校验：工具能生成的表，master-router 一定接受。

**登记（mc-client 启动时）**：
- **谁登记**：给了内存或本地盘的 mc-client，在 root 的 etcd 上写 `mooncake-store/<root>/masters/<自己的 cluster_id>`，值是 `--master_server_address`。etcd 地址先规整（端点排序去重），同一集群的 client 端点顺序写得不同也算同一个。不给内存也不给盘的 client 不属于任何集群（architecture.md 6.1），不登记。
- **一个集群有很多 client，同时启动也只写一次，不会互相覆盖**：每次登记是一个 etcd 事务，条件是"这个 key 不存在、并且 root 还没有表"，满足才写。
  - 第一个写成功的返回"已登记"；其余的条件不满足，读回来是同一个地址，返回"已经登记过"。
  - 读回来的地址不同（另一套集群用了同一个 id，或者地址填错）：启动失败，日志里给出已登记的地址，已有的登记不动。
  - 单测：32 个 client 同时登记同一个地址，1 个写入、31 个"已经登记过"；16 个 client 同时用同一个 id、不同的地址，1 个写入、其余 15 个都报地址不同，且报出的就是写入的那个。
- **表发布后登记的进候选区**：root 上已有表、表里又没有这个集群时，它的 client 把 master 登记到 `mooncake-store/<root>/candidates/<cluster_id>`，照常启动，由运维用工具指定它加入（3.2）。表里已有的集群照常启动（重启、加机器都不受影响）。
  - 2026-11-18 到 11-19 之间的做法是拒绝启动，提示"不能加入已发布的表"；用户定了候选区之后改掉。
- **不挂租约**：一个集群的 client 全部停掉，登记也保留。集群暂时没有 client 不该影响路由；登记的删除由运维来做。
- **root 的 etcd 不回答**：等 `router_wait`（3 s）。盘上没有归属记录（第一次启动）就启动失败；有记录说明以前登记过，记一条告警，继续启动，和 root 的 etcd 坏了时已在运行的 client 一样（第 5 节）。
- **root 集群自己的 client 只告警、不失败**：root 不存在"加入"表的问题，它的启动也不依赖登记。上面几种情况（地址不同、表里没有它、etcd 不回答）对 root 自己的 client 都只记告警，照常启动，已有的登记不动。这样今天的单集群部署不受登记影响：第一次启动时 etcd 恰好不可用，或者改了 `--master_server_address`，都和以前一样能启动。改了地址之后，要让登记跟上，由运维删掉旧的登记再重启。
- **root 参数的防呆【2026-11-19 加】**：两种配错过去不报错，现在成员集群的 client 拒绝启动，日志写明原因和改法：
- **成员集群用了 root 的 cluster id**：比如照抄了 root 的配置，或者两边都没配 id、都用了默认的 `mooncake_cluster`。`--root_cluster_id` 等于本机的 cluster id 时，client 会把自己当成 root，忽略 `--root_master_address`，悄悄成为孤岛。现在这时还要求 `--root_master_address` 和 `--master_server_address` 是同一组 etcd，否则拒绝启动，日志里写明本机的 id 从哪里来（`--cluster_id`、`MC_STORE_CLUSTER_ID` 还是默认值）。"同一组"的判断是：有一个 endpoint 相同就算，不管顺序、分隔符（`;` 或 `,`）、有没有 `http://`、末尾有没有 `/`、主机名大小写。同一组 etcd 一处写服务名、一处写 IP 时看不出来，也会被拒绝；root 集群的 client 本来就不需要这两个参数，不配就行。
- **root 参数指向的地方没有 root**：`--root_cluster_id` 写错，或者 `--root_master_address` 指错了 etcd，登记就会写到工具看不到的地方。现在成员集群登记之前，先在 root 的 etcd 上找 root 集群：它的表、它的 master 的登记、它的 master 的 leader（`master_view`），有一个就算找到。在 `router_wait` 内没找到，就拒绝启动（`kNoRoot`）。root 的 master 和成员同时启动时，可能因为 root 还没起来而失败，重启之后就好了。etcd 不回答的情况照旧（上一条）。
  - 这两项只查会登记的 client，也就是提供内存或盘的 client；prod 上的 mc-client 都提供内存。root 集群自己的 client 不受影响。

**工具**：

```
# 看登记了哪些 master，以及分配的结果（不发布）
mooncake_vnode_table --root=etcd://10.0.0.1:2379 --root_cluster_id=A
# 只给列出的集群分配，带权重（不写就是 1）；不列就是全部已登记的
mooncake_vnode_table --root=etcd://10.0.0.1:2379 --root_cluster_id=A A@3 B
# 发布 root 的第一张表
mooncake_vnode_table --root=etcd://10.0.0.1:2379 --root_cluster_id=A --publish
# 扩容、缩容（3.2）：指定候选加入（可带权重）、指定集群移出，可以一起做；不加 --publish 只看计划
mooncake_vnode_table --root=etcd://10.0.0.1:2379 --root_cluster_id=A --add=D@2 --remove=C --publish
# 结束过渡期
mooncake_vnode_table --root=etcd://10.0.0.1:2379 --root_cluster_id=A --finish --publish
# 校验一张表
mooncake_vnode_table --check < table.json
```

- **不带参数**：列出已登记的 master、候选区里等候的集群，以及 root 上的表（各集群的 vnode 数、权重、过渡期中各集群是多少 vnode 的 previous）。
- **退出码**：0 完成；1 没做成（etcd 不回答、表或登记在读和写之间变了、规则不允许）；2 命令行有误（id 没登记、表已发布时还给了位置参数等）。

- **地址从登记里取**：列出的 id 没有登记就拒绝，退出码 2，写错的 id 能当场发现。
- **没有 leader 的集群不分 vnode【2026-11-19 加】**：发布前（第一张表、`--add`、`--remove`），工具到每个要分到 vnode 的集群自己的 etcd 上读它的 `master_view`。读不到 leader 或者 etcd 不回答，就列出这些集群并拒绝发布（退出码 1）；不带 `--publish` 时只列出来。原因是：成员 client 的 `--cluster_id` 和它的 master 的 `--cluster_id` 不一致时（比如写错了），登记会照常成功，但这个 id 下没有 master；发布后分给它的 key 会全部失败。处理办法：启动它的 master，或者改正它的 client 的 `--cluster_id` 并删掉错误的登记；第一张表也可以只列出要分配的集群，把它排除在外。`--finish` 不移动 vnode，不检查。
- **发布和登记之间不会漏**：工具读登记时记下 etcd 的 revision，发布也是一个事务，条件是"root 还没有表、并且登记目录下没有比这个 revision 新的修改"。读完之后又有集群登记进来，就不发布，提示重新运行。这样发布出去的表一定包含发布那一刻所有已登记的集群，不会出现"登记成功、却不在表里"的集群。
- **成员 etcd 上的副本**：工具不写，交给各 client 的 router（第 5 节，发现新表后检查自己集群上的那份），发布后 10 s 内补齐。
- **分配**：每个集群的 vnode 数和权重成正比（architecture.md 5.2，权重填资源容量，单位随意）。用最大余数法取整，每个集群至少 1 个，相同的输入总是得到相同的表。第一张表按给出的顺序（不列就按 id）各占一段连续区间。
- **增量分配**：root 上已有表时，工具在它的基础上规划，尽量少移动 vnode。没有数据迁移，换了归属的 vnode 上的 key 全部会 miss，所以移动越少越好。
  - 做法：每个集群保留原有的 vnode，最多保留到新份额；超出份额的集群让出编号最大的那部分，移出的集群让出全部；让出来的 vnode 从小到大依次补给不足份额的集群。代价是一个集群的 vnode 不再是一段连续区间。
  - 对比（4096 个 vnode，等权重）：2 个集群加到 3 个，重新切区间移动 2047 个（50%），增量分配移动 1365 个（33%，也就是最少的）；再去掉第 3 个，移动 1365 个；权重从 1:1 改成 3:1，移动 1024 个（25%）。
  - 扩缩容（3.2）用的就是它：`--add`、`--remove` 在现有的表上增量分配，移动的 vnode 记下 previous。
- **权重存在表里【2026-11-19 定】**：表多一个 `weights` 字段（cluster_id → 权重），扩缩容时现有集群的权重从这里取。没有这个字段的表（11-19 以前发布的），按各集群现有的 vnode 数推出权重（缩放到平均为 1），保持原来的比例。

**部署顺序**：
1. 各集群照 1.x 的方式部署，成员集群的 mc-client 加上 `--root_master_address`、`--root_cluster_id`。client 一启动就登记，内存和盘注册到自己集群的 master。这时还没有表，所有 key 都在 root 上，成员集群的内存先空着。
2. 运维用工具确认登记齐了，再 `--publish`。各 client 在约 20 ms 内读到新表，不用重启，开始按 vnode 分发。
3. **成员集群漏配 root 参数不会报错，要靠检查发现**：成员集群的 client 没给 `--root_master_address`、`--root_cluster_id`，就把自己的集群当成 root，启动时它自己无从知道配错了（它不知道 root 是谁）。按启动的时机，后果不同：
   - 表发布前：登记写到了自己的 etcd 上，不在 root 的登记里，工具就把这个集群漏掉了；表发布后，这个集群里配对了的 client 反而启动失败（不能加入已发布的表）。发布前用工具看一眼登记的列表，就能发现少了谁。
   - 表发布后，同一集群里有别的 client 配对了：它们会把表的副本写到这个集群的 etcd 上，配错的 client 读到这份副本，路由是对的，没有影响。
   - 表发布后，这个集群的 client 全都漏配：这个集群的 etcd 上没有表，所有 key 都只发给自己的 master，成了孤岛。它写的别的集群找不到，别的集群写的它也读不到，只表现为命中率下降，不会读错数据，也没有任何报错或日志。
- **检查**：有表的部署里，`mooncake_master_router_table_version` 一直是 0 的 client 就是漏配了 root 参数，可以配一条告警。升级到多集群时把这一项列进检查清单（real-client.md 第 7 节）。

**测试环境验证（2026-11-18，双节点测试环境 Host A 和 Host B）**：两台机器各起一套集群（A=`mm-a` 当 root，B=`mm-b` 当成员），状态全部清空后重新开始：
- 两边的 client 启动时都登记成功，工具读到 2 个 master，各分 2048 个 vnode，发布成功。两边 client 在同一毫秒读到新表，9 s 后 B 的 etcd 上有了副本。
- 两边各写 4000 个 128 KiB 的 key，再各自把两边写的 8000 个 key 读回，字节全对。每批都拆到两个 master，没有找不到 master 的 key；C ABI 算出的路由（A 1960 个、B 2040 个）和两个 master 上的 key 数对得上。
- 发布后起一个新集群 `mm-c` 的 client：启动失败，提示不能加入已发布的表（当时的规则；11-19 起改为进候选区，见 3.2 的验证）。用 `mm-b` 的 id、但填另一个 etcd 地址：启动失败，报出已登记的地址。两次都没有改动登记。
- B 重启：返回"已经登记过"，正常启动。
- 再次发布（权重改成 3:1）：工具算出要移动 1024 个 vnode，拒绝发布，root 上的表仍是 version 1。

### 3.2 扩缩容：老位置回落

**问题**：集群里已有数据时，增删集群会让换了归属的 vnode 上的 key 全部 miss（增量分配也要移动 1/(M+1)，3.1）。但 vnode 换了归属，失效的只是"去哪个 master 查"，数据还在老集群的机器上；数据面不区分集群，两套集群实测时跨集群的 RDMA 读写都是通的（第 7 节）。所以只要还能找到老位置，数据就不必作废。

**已定（用户，2026-11-18、11-19）**：
1. 移动过的 vnode 同时指向新位置和老位置：表里加 `previous` 字段。
2. 移动过的 vnode 上的 key，exist / get 串行查：先查新分配的集群，没命中再查 previous 集群（11-19 定；11-18 曾写成两边并行）。
3. 缩容和扩容一样，都是 vnode 转移：vnode 总数不变（4096），缩容就是把待下线集群的 vnode 转给其余集群，这些 vnode 在新集群上照常有写入。用同一套机制；拆分一个已有集群也用它。
4. vnode 工具只负责分配 vnode，只对已登记的 master 分配；增量分配，只移动必要的 vnode（已实现，3.1）。
5. master-router 不替外部组件发查询。不用 master-router 查询接口的组件（如 sglang-router 走自己的协议），自己适配多 master：按 master-router 给出的集群拆分、依次查询（11-19 定）。
6. 老数据自然淘汰：不做后台复制，master 不删除、也不清理老数据。
7. 一次移完，不分批。
8. 缩容的过渡期内，待下线集群的内存只存旧数据、不接收新写入，可以接受。
9. master 不感知多 master：请求暂时不带 vnode，master 不校验归属（11-19 定，architecture.md 5.1）。所以 master 不改。
10. 结束过渡期先人工判断：运维在 Grafana 上看各集群的压力，再用工具结束（11-19 定）。
11. 候选区：表发布后才登记的集群进候选区等候；被移除的集群再登记，也进候选区。候选只有被工具明确指定才能加入扩容，工具从不自动把候选区的集群加进表，以免刚减容的集群又被自动加回来（11-19 定）。
12. `master_router_lookup_all` 的形式可以，具体等 router 团队接入多 master 时一起定（11-19）。

**表格式**：以 3 个集群缩成 2 个、去掉 c 为例：

```json
{"version": 8,
 "masters": {"a": "etcd://...", "b": "etcd://...", "c": "etcd://..."},
 "vnodes": [{"from": 0,    "to": 1365, "master": "a"},
            {"from": 1366, "to": 2730, "master": "b"},
            {"from": 2731, "to": 3413, "master": "a", "previous": "c"},
            {"from": 3414, "to": 4095, "master": "b", "previous": "c"}]}
```

- c 已经不拥有任何 vnode，只作为 previous 出现，但要留在 `masters` 里，router 才会继续跟踪它的 leader。所以"每个集群至少 1 个 vnode"要放宽为"至少 1 个 vnode，或者是某个 vnode 的 previous"。
- 扩容的写法相同：`master` 填新集群，`previous` 填原集群。

**数据面（real client）**：
- **exist / get**：先按当前的表查新分配的集群；这一轮里没命中、并且所在 vnode 有 previous 的 key，再发一轮给 previous 集群。两边都有时用新集群的，previous 只补 miss。
- **代价【已接受】**：过渡初期新集群几乎是空的，一批里只要有 key 落在移动过的 vnode 上，就要多串行一轮，这一批的延迟接近翻倍；previous 的 master 多承担这些 miss 的查询。随着新集群写入增多，第二轮的 key 逐渐变少。没有移动的 vnode 不受影响。
- **put**：只写当前集群。
- **remove / RemoveAll**：当前集群和 previous 集群都删。
- **previous 不可达**（没有 leader，或连不上、超时）：那一边按 miss 处理，另记一个指标，不把读变成错误；也不等它，按现有的快速失败（连不上的 master 1 s 内直接失败）。
- **router 的 `Sort`** 给每个 key 返回当前集群，以及有 previous 时的 previous，按查询的先后顺序。
- **切表时各 client 不同步**：各 client 收到新表的时间最多相差约 20 ms，这期间落后的 client 写到老集群的 key，之后两边一起查也能读到（architecture.md 8.0）。

**外部组件：自己适配多 master**：
- master-router 不发业务请求（第 1 节），也不替外部组件查询：替它们查询就要在它们的进程里占用线程、连接等资源；各组件的查询协议也不同（sglang-router 走 coro_rpc 的 `BatchExistKey` 或 HTTP `/batch_query_keys`）。由组件自己按集群拆分、查询和合并。
- master-router 只告诉它"这个 key 依次查哪几个集群"。不知道过渡期的组件只查第一个，结果是低估命中，不会出错。
  ```c
  // 形式已认可，细节等 router 团队接入多 master 时一起定（2026-11-19）。
  // route_key 要查的集群，按查询的先后写进 out[0..n)，返回 n（1 或 2；超过 max 时只填前 max 个）。
  // out[0] 是新分配的集群，写入只发给它；读先查 out[0]，没命中再查下一个。
  int master_router_lookup_all(master_router_t *r, const void *route_key, size_t len,
                               master_router_route_t *out, size_t max);
  ```
- 没有过渡期时它总是返回 1 个，和 `master_router_lookup` 一样。sglang-router 还没接入多 master，建议直接按 `lookup_all` 接入：每个 key 查出 1–2 个集群，先按 out[0] 分拣查询，没命中的再按下一个查。这样以后扩缩容、拆分集群，它都不用再改。
- 不改 `master_router_route_t`、不改 `master_router_lookup`：结构体加字段会改变大小，已编译的调用方会出错。

**结束过渡期**：
- 不做后台复制，previous 上的老数据不会被搬到新集群：sglang 在 exist 命中后不会再写一遍，只要还在 previous 上，就一直从 previous 读。
- 扩容和缩容一样：移动过的 vnode 的新写入都落在新集群上，新数据越积越多；previous 上的老数据不再增加，按正常淘汰逐渐减少，被淘汰的 key 下次 miss，sglang 重算后写进新集群。previous 集群为这些 vnode 承担的查询也随之减少。
- **判断**：运维在 Grafana 上看各集群的压力（previous 集群的 master 查询量、命中等），判断可以结束时，用工具发布一张不带 previous 的表。以后需要时再做自动判断。
- 扩容时老集群剩下的老数据成了不可达的冷数据，按正常淘汰回收；缩容时待下线的集群随之下线（见下面的收尾）。

**缩容特有的要求**：
- 过渡期内 c 的 master 和机器都要保持运行。c 不再接收新写入，已有数据照常读、照常 offload 和淘汰。
- a、b 的容量要装得下 c 原有的那份负载（新写入全部落到 a、b）。
- c 的机器要留下继续用时，过渡期结束后逐台操作：正常停机，从 c 的 master 卸载内存和盘；清空 local engine；以 `--cluster_id=a`（或 b，连同它的 `--master_server_address`）启动，加入时是空的。不清盘直接换集群，现有的检查会拒绝启动（real-client.md 6.3）。
- **收尾**：结束过渡期时，工具把 c 从表的 `masters` 和登记里一起删掉。c 的机器之后再启动、再登记，就进候选区等候，不会自动回到表里。

**候选区**：
- **进入**：表已发布、表里没有这个集群时，它的 client 启动时把 master 登记到 `mooncake-store/<root>/candidates/<cluster_id>`（和 `masters/` 一样，只在不存在时写、不覆盖别的地址），照常启动。本机的内存和盘注册到自己集群的 master，router 跟踪它的 leader（6 节），但表里没有它，没有 key 路由过去，资源先空着，记一条告警"在候选区等候"。被移除的集群再登记，也是这样。
- **加入**：只能由运维用工具指定，例如 `mooncake_vnode_table ... --add=D[@权重]`：工具从候选区读出 D 的地址，按增量分配从现有集群移一部分 vnode 给 D（`previous` 填原来的集群），发布新表，并把 D 从候选区移到 `masters/`。没被指定的候选一直等着；工具从不自动加入候选区的集群。
- **为什么要指定**：自动加入的话，刚减容下去的集群，机器一重启就又被加回表里，减容白做了。
- **减容**：同样由运维指定，例如 `--remove=c`：c 的 vnode 转给其余集群，`previous` 填 c；结束过渡期时按上面的收尾删掉 c。
- 表还没发布时没有候选区：登记都进 `masters/`，第一张表默认包含全部已登记的（3.1）。

**拆分一个已有集群**：比如 A 的 master 元数据成了瓶颈，拆出 A2：
1. 拉起 A2 的一对 master，从 A 挑一部分机器逐台迁过去：正常停机（从 A 卸载，A 的 master 随即丢掉这些机器上的副本）、清空 local engine、以 `--cluster_id=A2` 和 A2 的 master 地址启动。这些机器上原有的数据丢失，其余 A 机器上的数据不动。
2. 用工具把一部分 vnode 分给 A2，`previous` 填 A。A 剩下的机器上属于这些 vnode 的数据，过渡期内照样能读到。
3. A 的元数据先按迁走机器的比例下降，之后随着移动过的 vnode 的老数据被淘汰继续下降。
- 和扩容一样：A2 先登记进候选区，再由工具指定加入。

**限制**：同一时间只允许一个过渡期：表里还有 previous 时，工具拒绝新的扩缩（`--add`、`--remove`），所以一个 vnode 最多回落一层。

**前提**：
- 同一个 key 的值不变。KV cache 的 key 是 token 前缀的哈希，满足这一点；以后有覆盖写时要另外考虑。
- 权重按各集群的容量设定。
- 机器的归属记在盘上，换集群必须清盘，迁移机器上的数据不保留。

**改动范围**（master 不改）：
- 表格式加 `previous`，校验放宽（上面）；
- master-router：`Sort` 返回 previous，C ABI 加 `master_router_lookup_all`；
- real client：移动过的 vnode 上先查新集群、没命中再查 previous，删除两边都删；
- 登记：表发布后登记进候选区，不再拒绝启动（3.1）；
- 工具：`--add` 指定候选加入、`--remove` 指定集群移出，发布带 previous 的表；结束过渡期；缩容收尾时删掉被移除集群的登记；过渡期内拒绝新的扩缩。

**实现（2026-11-19）**：
- **表**：`vnodes` 的区间多一个可选的 `previous`；`previous` 必须在 `masters` 里、并且不是这个区间的 `master`，否则整张表拒绝。没有 previous 的区间不写这个字段。表多一个 `weights`（3.1）。
- **兼容**：11-19 以前的 client 读到带 `previous` 的表，会忽略这个字段照常使用（ylt 的 JSON 解析跳过不认识的字段，已验证）：它们只查新集群，移动过的 key 对它们是 miss，不会出错。所以扩缩容之前，所有 client 都要先升级到支持 previous 的版本。
- **master-router**：`LookupAll(route_key)` 依次返回 1–2 个集群；`Sort` 给每个 key 多返回一个 previous 下标（`clusters` 先列 key 所在的集群，再列只作为 previous 出现的）；过渡期内 `OnlyCluster` 总是空的，即使所有 vnode 都在一个集群上。C ABI 加了 `master_router_lookup_all`（4.2）。
- **real client**：
  - get、exist、取大小（dummy 的零拷贝读用到）：第一轮照常按 master 拆分；这一轮里确定没有的 key（get 是 `OBJECT_NOT_FOUND`，exist 是 false），如果所在 vnode 有 previous，再按 previous 拆分发第二轮，命中的替换掉原来的结果。
  - 只在"确定没有"时才查 previous：新集群出错（连不上、超时）时照常报错，不去 previous 补。
  - previous 连不上、超时或出错：这些 key 仍按 miss 返回。
  - put 只按新表写；RemoveAll 本来就发给表里所有的集群，过渡期里 previous 集群也在 `masters` 里，所以两边都删。没有单个 key 的删除。
  - 指标：`mooncake_client_previous_lookups_total`（在新集群没找到、去 previous 查的 key 数）、`mooncake_client_previous_hits_total`（其中在 previous 找到的）、`mooncake_client_previous_failures_total`（其中 previous 没回答的，按 miss 处理）。运维可以对照 previous 集群的压力，判断什么时候结束过渡期。
  - 2026-11-19 起，这三个指标按请求类型带 `op` 标签（`get`、`exist`、`size`）：sglang 先 exist 再 get，同一个 key 会各算一次；而且大部分查询本来就是 miss（sglang 的投机读），所以不分类型时，"补查"甚至"补到"都可能比 get 命中还多。另加 `mooncake_client_get_keys_from_previous_total`：get 在 previous 找到、并且读成功的 key，口径和 `mooncake_client_get_keys_total` 的命中一致。get 命中减去它，就是在新集群首轮命中的。自测环境扩容时，用户在面板上看到补查高于 get 命中，问起才改。
- **登记**：表发布后、不在表里的集群登记进候选区（上面），启动时记一条告警"waiting for mooncake_vnode_table --add=<id>"。router 照样跟踪它自己的 leader，内存和盘注册到自己的 master，`--add` 发布之后，key 立即开始路由过去，不用重启。
- **工具**：
  - `--add`：候选区里的集群，或者表发布前就登记了、但当时没被列进第一张表的集群。没给权重时取现有集群权重的平均。
  - `--remove`：不能移出 root（root 存着表，更换 root 不支持），也不能把所有集群都移出。`--add` 和 `--remove` 可以一起做，每个 vnode 只移动一次，previous 填它原来的集群。
  - 过渡期内（表里还有 previous）拒绝新的 `--add`、`--remove`。
  - `--finish`：去掉所有 previous，把没有 vnode 的集群（被移出的）从 `masters` 里去掉，同时删掉它们的登记。
  - 每次发布都是一个 etcd 事务：条件是表的 mod_revision 和读的时候一样、登记目录和候选区目录下都没有更新的修改；写入新表，`--add` 的集群同时从候选区移到 `masters/`，`--finish` 同时删掉被移出集群的登记。中间有变化就不写，提示重新运行。
- **单测**：master-router 36 个（新增：previous 的解析和校验、扩容和缩容各自只移动应有的 vnode 并记下 previous、没有权重的旧表保持比例、`LookupAll`/`Sort`/C ABI、候选区的登记、加入和移出后再登记的完整流程，包括读写之间有人登记时不发布）；real client 115 个（新增：过渡期内老集群的 key 能读到、字节正确，新集群有的 key 不问老集群，新写入只到新集群，老集群不可达时是 miss 不是错误，候选区的 client 内存注册到自己的 master、`--add` 后不重启就开始路由）。
- **真实 etcd**：前缀范围比较在 3.4.30 上验证过：前缀下有比读的时候更新的 key 时事务不执行；没有时执行，表、登记、候选区的写和删在一个事务里完成；空范围按 revision 0 比较。

**测试环境验证（2026-11-19，双节点测试环境 Host A 和 Host B，`mm.sh`）**：A=`mm-a`（root）在 Host A，B=`mm-b` 在 Host B，状态清空后重新开始：
1. **先只有 A**：A 的 client 登记，发布只有 `mm-a` 的表（4096 个 vnode）。再起 B 的 client：进候选区，日志提示等候 `--add=mm-b`，B 的内存和盘注册到 B 的 master。
2. **写入**：两边各写 4000 个 128 KiB 的 key（s1、s2），全部在 A 的 master 上。
3. **扩容** `--add=mm-b --publish`：移动 2048 个 vnode（50%），previous 是 `mm-a`；同一个事务里 `mm-b` 从候选区移到 `masters/`。两边 client 同一毫秒读到新表。
   - 两边各自读回 s1、s2 全部 8000 个 key，字节全对；每边有 4073 个（移到 B 的 vnode 上的）在 A 上找到，没有失败。一批 4000 个 key 的读从约 0.6 s 变成 0.8–0.9 s（多一轮查询，已接受）。
   - 新写入 s3、s4 各 4000 个：A 的 master 上 4100 个（2010+2090），B 的 3900 个（1990+1910），和 C ABI 算出的路由对得上；两边读回都对。
4. **结束** `--finish --publish`：之后 s1 里 2035 个落在移走的 vnode 上的 key 变成 miss（`OBJECT_NOT_FOUND`，没有错误数据），新写入的全部能读。过渡期就是为了在这之前让老数据自然淘汰。
5. **缩容** `--remove=mm-b --publish`：`--remove=mm-a`（root）被拒绝；B 的 2048 个 vnode 回到 A，previous 是 `mm-b`，B 在 `masters` 里只作为 previous（0 个 vnode）。s3、s4 共 8000 个 key 两边都读对，其中 3900 个是在 B 上找到的；新写入 2000 个全在 A。
6. **结束** `--finish --publish`：`mm-b` 从表和登记里删掉。重启 B 的 client：进候选区等候，没有自己回到表里。
- 另外 `--add=mm-c`（没登记）被拒绝，退出码 2。

**和原来设想的区别**（architecture.md 8.1、8.2 原来的做法，2026-11-18 改）：原来被迁走 vnode 的数据直接作废、分批迁移以摊开损失，旧 master 删除这些 vnode 的元数据，并通知名下的 client 清理 SSD 上的孤儿数据。现在数据不作废、不分批、master 不删不清，全靠自然淘汰。

## 4 接口

只做三件事：按 route_key 查 master，按 cluster_id 查 master，以及 leader 变化时回调。C ABI 共 6 个函数和 1 个回调（2026-11-19 加了 `master_router_lookup_all`，3.2）；C++ 接口和它一一对应，给 real client 和 memory engine 使用。

### 4.1 route_key：放置由调用方决定

master-router 只按 route_key 查 master，不关心 route_key 是什么。数据放在哪里，由调用方选什么作为 route_key 来决定：

| 调用方想要的放置 | route_key 取什么 | 用哪个接口 |
| --- | --- | --- |
| 随机分散到所有集群（第一版） | kv object 的 block 标识，也就是 key 本身 | `lookup` |
| 一组数据随机放进同一个集群 | 这组数据的标识，如 session id | `lookup` |
| 放在指定的集群 | 不用 route_key，直接给 cluster_id | `get` |

- 内部做的是：`xxh64(route_key) >> 52` 得到 vnode，查 vnode_table 得到 cluster_id，再从缓存中取出它当前的 leader（architecture.md 5.1）。tenant 不参与。
- **结果里带 vnode**：原来设想以后扩缩容时调用方把它随请求发给 master，由 master 校验归属、给每个 key 记下来。**master 不感知多 master**：请求暂时不带 vnode，master 不校验、不记录，扩缩容也不需要它（3.2）。route_key 就是 key 本身，vnode 随时能从 key 算出来，所以不记也不丢信息；指定集群（`kPinned`）和按 session 放置要等以后加回 vnode 时再做。
- **第一版按 key 路由**：route_key 就是写进 mooncake 的 key 本身（user_key 原样，不带 tenant）。sglang 的一页 KV 有多个 key（MHA 下每个 rank 的 K、V 各一个，后缀如 `_0_k`、`_0_v`），它们各自路由，会分到不同的集群；一页要全部 key 都在才算命中，所以一个集群故障或 vnode 迁走时，失效的页比按页路由多（TP=8 的 MHA 一页 16 个 key，M=11 时一个集群故障约 78% 的页受影响，按页路由约 9%；推算）。按页路由（route_key 取去掉分量后缀的页 key）以后可以改，只改调用方的取值规则，master-router、master 和存储格式都不变。
- **`Create` 的两个参数**：`root` 是 root 集群的 etcd 地址（或直连地址），`root_cluster_id` 是它在这套 etcd 里的目录名，和 mc-client 现有的 `--master_server_address`、`--cluster_id` 一一对应，升级时不用改配置。
- **读写必须用同一个规则**：读的一方要用和写的一方相同的 route_key，否则查到的是别的集群，表现为 miss（architecture.md 5.1、第 11 节）。比如用 session id 放置时，别的 session 共享同一段前缀也读不到。
- **指定集群的 key**：`get` 返回的 vnode 是保留值 `kPinned`（0xFFFF，正常的 vnode 是 0–4095）。master 收到这样的 key 不校验归属，迁移 vnode 时也不动它；它随这个集群一起存在，只能按普通的淘汰离开。

### 4.2 C ABI（`mooncake_master_router.h`）

```c
typedef struct master_router master_router_t;
#define MASTER_ROUTER_PINNED 0xFFFF  // C++ 的 kPinned

// 查询结果：一个 master 和它当前的 leader。定长字符串，以 '\0' 结尾。
typedef struct {
    char cluster_id[64];
    char leader[64];         // leader 的 host:port；空串表示切主中，暂时没有 leader
    int64_t leader_version;  // 每任 leader 一个新值，单调递增
    int64_t table_version;   // 查询所用 vnode_table 的版本；没有表时为 0
    uint16_t vnode;          // lookup：route_key 的 vnode，随请求发给 master（4.1）；
                             // get、list：MASTER_ROUTER_PINNED
} master_router_route_t;

// 某个 master 的 leader 变了。在 master-router 自己的线程上执行，必须很快返回（4.4）。
typedef void (*master_router_cb)(void *user, const master_router_route_t *now);

// root：root 集群的地址，写法和 --master_server_address 一样（etcd://端点,... 或 host:port）。
// root_cluster_id：空串表示 $MC_STORE_CLUSTER_ID，再没有就用 "mooncake_cluster"，和 1.x 一样。
// 最多等 wait_ms，直到读到 vnode_table（或确认没有表）和各 master 的 leader；
// 读不到也会返回实例，查询返回 MASTER_ROUTER_NOT_READY，后台继续重试。
// cb 可以为 NULL。
master_router_t *master_router_create(const char *root, const char *root_cluster_id,
                                      int wait_ms, master_router_cb cb, void *user);
// 返回后 cb 不会再被调用。不能在 cb 里调用。
void master_router_destroy(master_router_t *r);

// 以下三个只读本地缓存，不阻塞，任何线程都可以调用。
int master_router_lookup(master_router_t *r, const void *route_key, size_t len,
                         master_router_route_t *out);
// route_key 依次要查的集群（3.2）：out[0] 是它的 vnode 现在所在的集群，写只写这里；
// 过渡期内 vnode 正在移动时，out[1] 是它原来的集群，out[0] 没有时再查。返回个数（1 或 2）。
int master_router_lookup_all(master_router_t *r, const void *route_key, size_t len,
                             master_router_route_t *out, size_t max);
int master_router_get(master_router_t *r, const char *cluster_id,
                      master_router_route_t *out);
// 所有 master，用于全局操作的广播和汇总（architecture.md 4.3）。返回个数；超过 max 时只填前 max 个。
int master_router_list(master_router_t *r, master_router_route_t *out, size_t max);
```

- **返回码**：
  - `0`：成功；
  - `MASTER_ROUTER_NOT_READY`：还没读到 vnode_table 或 leader；
  - `MASTER_ROUTER_NOT_FOUND`：`get` 的 cluster_id 不在表里；
  - `MASTER_ROUTER_NO_LEADER`：这个 master 正在切主，`cluster_id` 已填好，`leader` 为空串。使用方按可恢复错误处理（architecture.md 5.3）。
  - `MASTER_ROUTER_INVALID`：参数为空等。
  - `list` 成功时返回集群个数（可能大于 `max`），表还没读到时返回 `MASTER_ROUTER_NOT_READY`。
- **内存**：结果是定长结构体，由调用方提供，master-router 不向外分配内存，没有要调用方释放的东西。cluster_id 和 leader 地址最长 63 字节；vnode_table 里 cluster_id 更长时整张表拒绝（第 3 节）。
- **表的版本**：每个结果都带 `table_version`，使用方要判断表是否更新过，比较它就行，不需要单独的接口或事件。
- 一个进程可以创建多个实例，比如分别指向几个互不相关的 root，实例之间互不影响。

**相比上一版去掉了什么，以及为什么**：

| 去掉 | 原因 |
| --- | --- |
| 批量查询 | 由调用方按路由规则把 key 分拣好，再发给各自的 master。单次查询只是一次 hash 加两次查表，逐 key 调用就够了。表在一批 key 中途更新时，前后几个 key 可能按不同的表分拣，结果只是少数 miss（architecture.md 8.0） |
| 表更新的订阅 | 查询总是用最新的表，结果里带着表的版本 |
| 订阅和退订函数 | 回调在创建时给定，所有 master 的 leader 变化都走这一个回调，按 `cluster_id` 区分，生命周期和实例相同 |
| `wait_ready` | 合进 `create` 的 `wait_ms` |
| 回调里的旧 leader | 调用方自己知道它之前用的 leader |
| 指标和日志接口 | 只在 C++ 接口里提供（4.3）；C ABI 第一版只写 stderr |

### 4.3 C++ 接口

`include/mooncake_v2/master_router/master_router.h`，和 C ABI 一一对应：

```cpp
namespace mooncake::v2::master_router {
inline constexpr uint16_t kPinned = 0xFFFF;  // 指定集群的 key，不属于任何 vnode
uint16_t VnodeOf(std::string_view route_key);  // xxh64(route_key, 0) >> 52

struct Route {
    std::string cluster_id;
    std::string leader;  // 空：切主中
    int64_t leader_version = 0;
    int64_t table_version = 0;
    uint16_t vnode = kPinned;
};
enum class RouteError { kNotReady, kNotFound };

class MasterRouter {
   public:
    static std::unique_ptr<MasterRouter> Create(
        std::string root, std::string root_cluster_id,
        std::chrono::milliseconds wait, std::function<void(const Route&)> on_leader_change);

    tl::expected<Route, RouteError> Lookup(std::string_view route_key) const;
    tl::expected<Route, RouteError> Get(std::string_view cluster_id) const;
    std::vector<Route> List() const;
    // 只给 real client 拆分批次用，C ABI 不提供
    std::optional<Route> OnlyCluster() const;      // 所有 vnode 都在一个集群时返回它
    tl::expected<Sorted, RouteError> Sort(const std::vector<std::string>& keys) const;  // 一张表分完整批

    Stats GetStats() const;
    void RenderMetrics(prom::Writer& w) const;  // 给 real client 的 /metrics
    View Describe() const;  // 给人看的路由现状，real client 的 GET /router
};
// GET /router 的 JSON：不带 key 是 Describe()，带 key 是这个 key 的路由
Page RouterPage(const MasterRouter& router);
Page RouterPage(const MasterRouter& router, std::string_view route_key);
}
```

- **没有 leader 不算错误**：C++ 接口照常返回 `Route`，`leader` 为空，调用方按切主中处理；C ABI 把这种情况变成 `MASTER_ROUTER_NO_LEADER`（同时填好结构体）。错误码用自己的 `RouteError`，不用 `ErrorCode`：只有两种，都和 master 的协议无关。
- **指标**：`mooncake_master_router_ready`、`_table_version`、`_tables_refused_total`、`_leader_changes_total`、`_watch_restarts_total`、`_leader{master_cluster_id,leader}`（有 leader 为 1，切主中为 0）。标签不叫 `cluster_id`：real client 的每条指标都带 `cluster_id`（root 的，和 1.x 一样），同一行出现两次时 Prometheus 拒收整个 scrape。2026-11-18 在测试环境出过这个问题，d893c740 起两台 client 的 scrape 全部失败，现在单测检查 real client 的每条指标没有重复的标签。
- 日志用 glog，和 2.0 的其他模块一样；动态库里没有初始化 glog 时写到 stderr。
- **查看路由**（2026-11-19 加）：real client 的 HTTP 端口（`--http_port`，和 `/metrics` 同一个）上有只读的 `GET /router`，返回这个 client 正在用的路由，取自查找用的快照，不访问 etcd，也不占额外的线程。可以看出 etcd 上看不出的问题，比如某个 client 还停在旧的表上，或者跟的 leader 不对。
  - `GET /router`：`ready`、`root_cluster_id`、`home_cluster_id`、`table_version`（0 表示没有表）、`moving_vnodes`（过渡期内正在移动的 vnode 数），以及每个集群的 `cluster_id`、`address`、`leader`、`leader_version`、`vnodes`、`moving_in`（其中 miss 时要去原来的集群再查的）、`moving_out`（原来在它上面、现在归别人的）、`in_table`（`false` 表示本机所属的集群还在候选区，没有 vnode）。
  - `GET /router?key=<key>`（key 要 URL 编码）：这个 key 的 `vnode`、`table_version`、`cluster`（归属的集群），以及 `previous`（过渡期内原来所在的集群，不在移动时为 `null`）。还没 ready 时返回 503。
  - 登记和候选区不在这里：client 平时不读这两个目录，要显示就得每次请求都访问 root 的 etcd。查看它们用 `mooncake_vnode_table --root=... --root_cluster_id=...`，不带其他参数时只读。master 也不加这个接口，保持 master 不感知多 master。

### 4.4 回调的语义

- **创建时先报一次当前状态**：读到每个 master 的 leader 时都回调一次，之后才是变化。这样使用方不会漏掉 create 和第一次查询之间的切主。
- **同一个集群换地址时不丢回调【2026-11-19 修】**：新表里某个集群的地址和手上的不同时，先在新地址上起一个 watch，读到 leader 后再换掉旧的。之前两个 watch 的回调都按 cluster id 找集群，找到的总是旧的那个，新的一直不算读过，新表也就一直不生效，router 停在 not ready，所有查找都返回"未就绪"。root 的地址写法和表里不同就会触发：表里的地址是登记时规范化的（endpoint 排序、用 `,` 分隔），client 拿到的 `--master_server_address` 却是原样，比如某些部署里写的是 `etcd://…-0…:2379;…-1…:2379`，用的是 `;`。所以在这种环境里发布第一张表，所有 client 都会停在未就绪。测试环境之前没发现，是因为 mm.sh 只给了一个 endpoint。现在每个 watch 带一个序号，回调按序号找到对应的那个；地址按规范化后的形式比较，只是写法不同就不再换 watch。单测 `TheRootSpelledAnotherWayIsTheTablesRoot` 覆盖了这个场景。
- **按顺序、不重复**：同一个 master 的回调按发生顺序送达，`leader_version` 单调递增。它是 master_view 这个 key 的 create revision，每任 leader 一个新值，real-client.md 已经这样使用。不同 master 在不同的 etcd 上，它们之间的版本不能比较，也不需要比较。
- **没有 leader 也回调**：1.x 切主时，旧 leader 的 master_view 随 lease 删除，新 leader 再创建。中间这段 `leader` 是空串，使用方按切主中处理。
- **表里新加的 master**：读到它的 leader 之后，才把新表用于查询。所以查询结果里的 master 一定已经回调过一次。移出表的 master 不再跟踪，也不再回调。
- **回调都在 master-router 的线程上执行**：必须很快返回，不能阻塞。可以在回调里调用查询接口，但不能调用 `destroy`。Rust 侧通常只往 channel 里投一条消息；real client 把它投递到自己的控制 IO 线程上。

## 5 实现

- **一个线程**：一个 asio io_context，跑所有 etcd 请求、watch 和回调，和 real client 的线程规划一致（real-client.md 第 4 节）。
- **etcd 走 HTTP 接口**：先 `/v3/kv/range` 读当前值，再用 `/v3/watch` 的流式接口从这个 revision 之后 watch。用 coro_http 实现，和 real client 现在读 master_view 的方式一样。prod 的 etcd 已确认开了 HTTP 接口（real-client.md 第 9 节第 3 条）。
- **watch 的数量**：vnode_table 一个，每个 master 的 master_view 各一个，M=11 时共 12 条 HTTP 长连接，和使用方的个数无关（一个实例里的所有查询和回调都共用这些 watch）。
- **断线和恢复**（`src/master_router/etcd_watch.cpp`，每个 key 一个 `EtcdWatch`）：
  - watch 的流每 60 s 主动断开一次，从读到的最新 revision 接着 watch：一条连接不报错、但静默不再推送时，最多 60 s 就会发现。这比 etcd 的 progress_notify（默认 10 分钟）快，也不依赖服务端配置。
  - 流出错（连不上、HTTP 不是 200、消息解析失败）时，换下一个端点，先 range 再 watch。
  - etcd 返回 compacted（这个 revision 已被清掉）时，重新 range 一次，和缓存比较，有变化就照常回调。
  - 退避重试，从 100 ms 开始，翻倍，最长 5 s。
- **换表的顺序**：新表里新增的集群，先开始读它的 master_view；每个新集群都读过一次（读到或者失败）之后，才用新表查询，并按顺序回调这些集群的 leader。读失败的集群照样进表，没有 leader；不让一个连不上的成员 etcd 卡住整张表。移出表的集群，它的 watch 立刻取消（之后不再回调），实例销毁时再回收。
- **etcd 不可用时用缓存**：已读到的表和 leader 一直有效，直到读到新的。root 的 etcd 故障不影响已在运行的使用方，只影响表的更新。
- **root 的 etcd 故障：路由表的备份**：
- **已在运行的 client 不受影响**：表和各成员集群的 leader 都在进程里缓存着，成员集群的切主照常收到（它们在自己的 etcd 上）。受影响的只有 root 集群自己的切主（它的选主也在这套 etcd 上，同样停摆）、新启动的 client 和表的更新。
- **备份**：每个成员集群的 etcd 上存一份同样的表，key 和 root 的一样，就叫 `mooncake-store/<成员>/vnode_table`。这样任何一个成员随时可以当 root：root 的 etcd 坏了，临时把 client 的 `--root_master_address`、`--root_cluster_id` 改指这个成员即可（root 集群自己的 client 加上这两个参数），不用额外搬数据。平时 client 只读自己配置的 root 的表，成员目录下有表不影响任何人。
- **谁来写**：每个 real client 发现新表时（启动时读到第一张也算），检查自己 home 集群上的那份，比自己手上的旧才补写。工具只写 root（3.1，2026-11-18 改；原来工具也给每个成员写一份）。已实现：`MasterRouter::Options::home_cluster_id`，real client 传自己的 `--cluster_id`；home 就是 root 时不补写。C ABI 不提供，外部组件没有 home 集群。
- **避免惊群**：同一张新表，一个集群下的所有 client 几乎同时发现。每个 client 先随机等 0–10 s（`copy_jitter`）再检查，第一个写完后，其余的大多只要读一次。
  - **并发写用 etcd 的 CAS**（Txn，`/v3/kv/txn`）：读副本，记下它的 `mod_revision`；副本版本不比自己手上的旧就结束；否则带条件写：`mod_revision` 没变才写，副本还不存在时用 `create_revision == 0`。写失败说明别人先写了，重读再判断。每个 client 只在副本比自己的旧时才写，所以旧表写不回去；同时写的几个，最后剩下的一定是它们中最高的版本。不需要单独的版本 key，也不需要锁。2026-11-18 用 HTTP 接口在 etcd 3.4.30 和测试环境的 3.6.14（与 prod 的 3.6.1 同属 3.6）上验证过：不存在才写、`mod_revision` 一致才写都生效，revision 过期时写不进去。条件不满足时，响应里没有 `succeeded` 字段（proto3 省略了 false），代码按 false 处理。
- **指标**：`mooncake_master_router_table_copies_checked_total`、`_table_copies_put_total`、`_table_copy_failures_total`。
- **切换期间发布了新表**：新表写到临时 root 上；原来的 root 恢复后，root 是临时 root、home 是原 root 的那些 client 会按上面的规则把新表补写回去，所以各处最终都是最高版本。切回原 root 之前，确认它的表已经是最新版本。期间不同 client 手上的表版本可能暂时不同，只影响命中，不影响正确性（architecture.md 8.0）。
- **不需要本地存表**：原来设想的"表存进 local engine 的保留 key、启动时先用它"可以不做。切 root 是改配置，client 从配置就知道该读哪套 etcd。
- **直连地址**：root 写成 `host:port` 时，没有 vnode_table，只有一个 master（cluster_id 取 root_cluster_id），leader 就是这个地址，永远不变。
- **库的形态**：`libmooncake_master_router.so`，加一个给 2.0 进程内链接的静态库（`mooncake_store_v2_master_router`）。只依赖 ylt（header-only）、xxhash（`XXH_INLINE_ALL`，只用头文件）和 glog，不依赖 TE 和 1.x 的代码。动态库把 asio 的实现编进自己里面，用 version script 只导出 6 个 `master_router_*` 函数，运行时只依赖 glog、gflags 和系统库，其他语言直接 dlopen 即可（Python ctypes 已验证）。不放进 `libmooncake_store.so`，因为那个库会带上 TE、RDMA 等一大串依赖。
- **指标和日志**：见 4.3。

## 6 real client 接入

- **已接入（2026-11-18）**：real client 本身不属于任何集群（architecture.md 6.1），`--cluster_id` 是本机资源（内存 segment、本地盘）的归属。real client 启动时先登记自己集群的 master（3.1），再用 root（`--root_master_address`、`--root_cluster_id`，没有就是自己的集群）创建 master-router（最多等 3 s）。`MasterSession` 不再用 `MasterLocator`，从 master-router 取自己 home 集群的 leader。
  - 自己的集群已登记、表里还没有它时（表还没发布），router 照样跟踪它的 leader（`RouterOptions::home_address`），本机的内存和盘照常注册上去，只是没有 key 路由到它。单测：`AMemberRegistersItsMasterBeforeTheTable`、`TheHomeClusterIsFollowedBeforeTheTableHasIt`。
  - 原来是 `--home_cluster_id`，2026-11-18 改为参数和 1.x 一样（第 2 节）。
- **切主由事件驱动**：home 集群的 leader 回调到来时（地址或版本和连着的不同），心跳协程立刻被唤醒、重连，新 leader 的第一次 ping 回 `NEED_REMOUNT`，随即 remount。新 leader 还没开始监听时（Simple HA 先写 master_view，约 250 ms 后才监听），连接被拒就重试，最多 2 s（2026-11-19 起，real-client.md 第 9 节第 13 条）。心跳连续 3 次失败后重新查找 leader 的逻辑保留，作为兜底。原来对真实 etcd 测的切主要 3.0 s（real-client.md 第 8 节第 1 步），大部分在等心跳失败。单测：旧 leader 仍在回答 ping 时，写入新的 master_view 后 0.5 s 内新 leader 上就有了这个 segment，没有一次 ping 失败（`ANewLeaderIsFollowedWithoutWaitingForPingsToFail`）；home 集群是表里另一个用自己 etcd 的成员时，注册到它而不是 root（`RegistersWithItsHomeCluster`）。
- **注意**：etcd 里覆盖写一个已存在的 key 不会改变它的 create revision，所以判断 leader 是否换了要同时比较地址和版本。
- **旧 leader 不回答时立刻放弃它（2026-11-18 实测后改）**：
- **在途的请求**：收到新 leader 的回调时，心跳和数据路径上发往旧 leader 的请求立刻失败（关掉那条连接），不等超时。旧 leader 在租约到期前就已停止服务，新 leader 是在那之后才选出的，所以这些请求不会再成功。
- **原因**：被 kill -9 的大 master 要花几秒拆进程，期间连接还开着、什么都不回答；主机断网时也一样。原来心跳要等 ping 超时（5 s），数据路径的请求要等调用超时（10 s）。
- **同时修了**：心跳在不睡眠时收到的唤醒会丢失，要到下一次睡眠满 1 s 才处理。
- **单测**：`AFrozenLeaderIsLeftAtOnce`、`CallsInFlightToAFrozenLeaderFailAtOnce`。旧 leader 卡住不回答，改之前分别要 6.0 s、10 s；改之后 0.5 s、1 s 内完成。
  - **disk tier**（2026-11-19 起）：offload 心跳的连接原来没有关，崩溃切主时卡在旧 leader 上约 8 s。现在也接 leader 回调，见 real-client.md 第 9 节第 13 条。
- **指标**：`mooncake_client_master_leader_changes_total`（因为 leader 回调而重连的次数），以及 master-router 自己的指标（4.3）。
- **多 master**（已做，2026-11-18，`src/real_client/data_path.cpp`）：
- **快速分支**：所有 vnode 都在同一个集群时（没有表就是 root），`OnlyCluster()` 直接给出这个集群，整批照原样发出，不逐 key 计算，和接入前的代码路径相同。只多一次快照读取。
- **拆分**：否则用 `Sort(keys)` 按同一张表把整批 key 分到各集群。超过 16 个 key 的批次在 worker 线程上做，IO 线程上不做逐 key 的计算。之后各集群的请求在 IO 线程上并行发出，结果按原顺序合并。
- **连接**：所有集群一视同仁，home 也一样（real client 不属于任何集群，architecture.md 6.1）。leader 从 master-router 取，每个 IO 线程在第一次用到时建立连接，leader 的地址或版本变了就重连。连不上的集群 1 s 内不再重试，它的 key 直接失败（`RPC_FAIL`），不让每个请求都等连接超时。新 leader 例外：连接被拒时先重试，最多 2 s，等它开始监听（2026-11-19 起，real-client.md 第 9 节第 13 条）。
- **master 在原地址重启**：用 etcd 时 master_view 会重建，leader 版本变了，照常重连。直连地址的版本不变，所以有注册会话时，会话的心跳发现 master 断开、重连上之后通知数据路径（`MastersMayHaveGone`），各 IO 线程在下一次调用前重连，重启后没有一次调用失败。没有注册会话又是直连地址时，每个 IO 线程重启后的第一次调用会失败，之后重连。
- **Put**：一个 key 的 start、end、revoke 都发给同一个 master，中途换表也不变。
- **全局操作**：`RemoveAll` 发给每个 master，返回删除数的合计；任何一个失败就返回错误，其他 master 照常删除。
  - **`Size`**（单个 key）：在 IO 线程上直接 `Lookup`。
- **指标**：`mooncake_client_split_batches_total`（拆到多个 master 的批次）、`mooncake_client_keys_without_master_total`（因 master 没有 leader 或连不上而直接失败的 key）。
  - **还没做**（阶段 3，architecture.md 5.3）：部分 master 失败时在约 1 s 内重试。（原来还有 `WRONG_SHARD` 带回更新的 epoch 时重新拆分、重试；master 不感知多 master 后不做。）
- **单测**：两个 master，B 在表里写成 host:port：每个 key 只写到自己 vnode 所在的 master、两边都能读回、Exist 按原顺序返回、RemoveAll 返回两边的合计；B 停掉时只有 B 的 key 失败，再次请求时直接失败，不等连接；表里有两个集群但所有 vnode 都在 home 时不拆分。
- **memory engine 和适配层仍不自己发现 master**：阶段 1 由 real client 告诉它们注册到哪个 master，master-router 不进 memory engine 的进程。阶段 2 memory engine 改为直接注册时，才在它的进程里使用 master-router（architecture.md 第 13 节）。

## 7 验证

**单测**（`tests/master_router_test.cpp`，22 个）：自带一个假 etcd，支持 range、分块流式的 watch、compact 和断开所有流。覆盖：
- xxh64 用 xxHash 公布的测试向量核对；
- 直连地址；坏的 root 被拒绝；etcd 连不上时等满 `wait`、查询返回 `kNotReady`；
- 没有表时跟随 root 的切主，中间没有 leader 的那段也回调；
- 有表时按 vnode 路由，成员集群在自己的 etcd 上切主；
- 换表：新表移动 vnode；旧版本、区间不全、引用未知集群、不是 JSON 的表都被拒绝；集群移出表后不再回调；
- 成员集群的 etcd 连不上时不卡住整张表；
- 流断开后从原来的 revision 接着收；compact 之后重新读；
- 销毁时有 watch 在跑，1 s 内返回；
- 指标；C ABI 和 C++ 接口一致，销毁后不再回调；
- 表的备份：没有或更旧时写入，更新的不动，同一集群的多个 client 只写一次；
- 规划工具：按权重分配、覆盖全部 vnode、坏输入被拒绝，生成的表 master-router 接受；发布只覆盖更旧的表。

**对真实的 etcd**（3.4.30，开发机上起两个，2026-11-18，经 Python ctypes dlopen 动态库）：
- 删掉 master_view 再写入新 leader：两次回调分别在约 18 ms、36 ms 后到达；
- root 的表 version 1 在 2048 处切分，1 万个 key 约一半一半；换成 version 2、在 1024 处切分后是 25% 和 75%；再写回 version 1 被拒绝，继续用 version 2；
- 成员集群 B 用自己的 etcd：在它上面 compact，然后切主，仍按顺序收到。

**测试环境切主（2026-11-18）**：在 Host A 上 kill -9 leader master（58.9M 个对象），Host B 接任：
- etcd：kill 后 3.89 s 旧 leader 的租约到期、master_view 被删，8 ms 后新 leader 写入。这 3.9 s 是 Simple HA 的租约（`simple_ha_lease_ttl_ms`=4000），和 client 无关。
- master-router：kill 后 3.89 s 两台 client 同时收到"没有 leader"，7 ms 后收到新 leader。新 leader 恢复用了 7 ms，210 ms 后开始服务。
- 心跳：一台 6.0 s（kill 后 6.48 s）、一台 6.5 s（kill 后 6.97 s）才连到新 leader 并 remount，比 router 收到事件晚 2.6–3.1 s。原因是当时的 ping 一直在等不回答的旧 leader，到 5 s 超时；ping 返回后又睡了 1 s 才处理唤醒。
- 数据路径：kill 后约 8.2 s，在途的请求被旧 master 进程退出时的 RST 打断。prefill 那台 BatchExistKey、BatchGetReplicaList 一共失败 12 次，影响 3072 个 key（计为 get 错误）；put 没有失败；1 分钟内 get 的 p99 是 14 ms。
- 改后（见上，单测验证）：心跳和数据路径都在收到新 leader 的回调后立刻放弃旧 leader，切主总耗时预计约等于租约的 3.9 s 加上建连和 remount 的几毫秒。实测要等下次出包后再做。
- 2026-11-19 实测（双节点切主）：kill -9 leader 后 3.28 s 租约到期，3.55 s 新 leader 开始服务；但 remount 在 5.3 s 才完成，disk tier 的心跳在旧 leader 上卡了约 8 s。原因是新 leader 晚约 250 ms 才开始监听，以及 disk tier 没接 leader 回调，已改，见 real-client.md 第 9 节第 13 条。

**两套集群实测（2026-11-18，双节点测试环境 Host A 和 Host B，脚本 `mooncake-store-v2/bench/real_client/multi_master/`）**：
- **搭建**：每台机器一套独立的集群，A（`mm-a`）在 Host A，B（`mm-b`）在 Host B。
  - 每套是单节点 etcd、一对 Simple HA master（pod 里的 1.x master，`37705aae`）、一个全家桶 mc-client（内存 16 GiB，本地盘 32 GiB）。
  - 端口和现有的 pod、故障测试台都错开，没有影响 pod。
- **先各自单独跑**：两边各写 2000 个 key，都能读回、字节全对。B 读 A 写的 key 是 miss，A 读 B 的也一样，说明两套集群互相隔离。
- **加路由**：在 A 上用 `mooncake_vnode_table --publish` 发布一张包含 A、B 的表（version 1，各 2048 个 vnode），client 不重启。
  - 工具先写 A，再给 B 写一份副本；两台 client 在 20 ms 内读到新表，并开始跟踪对方集群的 leader。
  - 这时 B 的 client 的 root 还是 B，读的就是这份副本，正好验证了"任何成员都能临时当 root"（第 5 节）。
- **双集群读写**：A、B 的 client 各写 4000 个 128 KiB 的 key，再各自把两边的 8000 个 key 全部读回，字节全对。
  - 每个 key 都只在它的 vnode 所在的 master 上：用 C ABI 算出的路由，和两个 master 的 `/get_all_keys` 逐个对上（A 3982 个，B 4018 个），没有一个 key 同时在两边。
  - 每批都拆到两个 master（`split_batches` 375），没有因为找不到 master 而失败的 key。
  - 发给另一个集群的 key，数据经 RDMA 直接写进对方机器的内存，读回同样经 RDMA。
- **按设计的配置重启 B**：B 的 root 改为 A（当时的参数；`--home_cluster_id` 之后已去掉，见第 2 节）。
  - 不给 `--home_cluster_id`：沿用盘上记的 `mm-b`。
  - 给 `--home_cluster_id=mm-a`：启动报错，提示盘属于 `mm-b`。
  - 给 `--home_cluster_id=mm-b`：正常启动，注册到 B，内存 segment 和本地盘的归属都对。
- **RemoveAll**：从 B 发出，两个 master 上的 12000 个 key 都清空了，之后读是 miss。
- **发现的问题**：B 的 real client 重启后约 15 s 内，A、B 之间的传输失败了一阵，原因在 TE，与多 master 无关。
  - 经过：A 读 B 盘上的 key 时，B 往 A 的 dummy 缓冲区推送，在 A 上触发了 access violation，那条 QP 随之出错。
  - 后果：B 从 A 的内存读数据也失败，B 的内存熔断把健康的 A 判为不可达，10 s 内的读全部直接失败。A 读 B 的 1977 个 key、B 读 A 的 3982 个 key 都返回 `TRANSFER_FAIL`。
  - 之后恢复正常：换新的 dummy 交叉读了 3 轮，全部正确。原因是新 dummy 的缓冲区碰巧拿回了 B 缓存里的那个 rkey，不是问题自己好了。
  - 原因：就是 real-client.md 第 9 节第 6 条（推送时目标缓冲区的 rkey 已更换），单集群下两台机器之间也会出现。同一天在这套环境上定向复现了 24 轮，失败的 4 轮都是新 dummy 的缓冲区换了 rkey、B 还用旧的。
  - 后果被放大的一点：一次推送失败让整条 QP 出错，熔断把一台健康的对端停了一个租约周期。

**还要做**：
- **暂缓（2026-11-18）**：先在单集群上跑通多集群的代码，以下等以后部署多集群时再做：
  - 两套及以上集群的读写、切主和整对故障；
  - 停掉 root 的 etcd，确认成员 master 的切主仍能收到；
  - 更换 root（第 2 节）。

## 8 外部组件接入

sglang-router 的代码由它的维护方修改，本项目只提供 master-router、C ABI 和本文。供接入参考：

- router 今天有两处各自连 etcd 找 master：cache affinity 的 `EtcdDiscovery` 和 `StatedDiscovery`（缓存一个 TTL，查询失败后再读一次 etcd），以及 `mooncake_monitor` 里的健康检查和指标。两处都可以换成 master-router 的同一个实例：用 `master_router_get` 取地址，在回调里让旧地址失效（它已有按 generation 失效的机制）。
- 多 master 之后，由 router 自己适配（3.2，2026-11-19 定）：对每个 key 调用 `master_router_lookup_all`（暂定），得到依次要查的 1–2 个集群，先按第一个集群分拣、并行查询，没命中的再查下一个。这样扩缩容的过渡期也不用另外处理。route_key 要和 mc-client 写入时用的一致（4.1）。
- 它的 `--mooncake_cluster_id` 和 etcd 端点改成填 root 的，`--mooncake_master_total=2`（只认一对 HA）就不再需要了。
