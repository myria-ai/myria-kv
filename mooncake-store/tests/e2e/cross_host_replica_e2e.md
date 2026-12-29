# 跨主机双副本：进程级 TCP / SSD 测试

`cross_host_replica_e2e.py` 使用一个真实 master 和四个独立 RealClient 进程，
分别声明主机 `127.0.0.2`、`127.0.0.2`、`127.0.0.3`、`127.0.0.4`。
每个进程有独立 SSD 目录，内存 segment 64 MiB，buffer 16 MiB，使用 TCP。
这些 loopback 地址测试 master 的主机归属逻辑；不模拟物理主机、RDMA 或真实网络分区。

仅使用 Python 标准库和仓库已有的 C++ 依赖，不下载工具。
驱动目标 `cross_host_replica_driver` 为 `EXCLUDE_FROM_ALL`，不自动加入 ctest。
脚本默认用两个编译任务构建 master 和驱动，再运行测试。

## 一条命令重跑

在已配置的 Linux 构建容器内执行（结果目录必须不存在）：

```bash
python3 /src/mooncake-store/tests/e2e/cross_host_replica_e2e.py --build /build --work-dir /build/xhost-e2e-run1
```

在指定测试机 `172.23.80.76` 上，通过已有的受限构建容器后台运行：

```bash
setsid nohup /data/jay-mc-xhost/run.sh 'python3 /src/mooncake-store/tests/e2e/cross_host_replica_e2e.py --build /build --work-dir /build/xhost-e2e-run1 > /build/xhost-e2e-run1.console.log 2>&1' > /data/jay-mc-xhost/build/xhost-e2e-run1.launcher.log 2>&1 < /dev/null &
```

随后轮询 `/data/jay-mc-xhost/build/xhost-e2e-run1.console.log`，查看最终
`report.json`。已构建时加 `--no-build`。每次换一个新结果目录；脚本不删除结果。
只向自己 `Popen` 创建的 PID 发信号，不按名字杀进程，不管理其他容器。

运行环境固定 `DEFAULT_KV_LEASE_TTL=500`（毫秒），master 同时设置
`--default_kv_lease_ttl=500`、`--enable_offload=true`、`--client_ttl=30`
（秒，可通过脚本参数调整）。RPC、master metrics 和各 client HTTP 端口自动选择。
client 启用 HTTP metrics 和 `MC_STORE_CLIENT_METRIC=1`。
传输元数据使用 `P2PHANDSHAKE`，此 E2E 不依赖 HTTP metadata server 或 etcd；
这与部分 store ctest 所需的 `MC_METADATA_SERVER` 环境不同。
确切的启动命令和显式设置的环境变量保存在 `report.json`。

## 场景与判定

默认 `--mode mem2_ssd2 --scenario all --allocation-strategy random`。
可改成 `--allocation-strategy local_first` 重跑同一矩阵。

| 检查 | 实际证据 |
| --- | --- |
| 两份内存、两份 SSD 分别跨主机 | 每个进程写三个 64 KiB key，通过正常 `batch_query` 记录副本类型、endpoint、host 和副本 ID；等待两份 SSD 后检查内存/SSD 的主机集合一致 |
| 第一份在 writer 自己进程 | 比对第一内存副本 endpoint 与 writer SSD identity 文件里的 TE endpoint；同一 IP 的两个 writer 分别检查 |
| 正常读写和故障后读 | 使用 `batch_get_into`，逐字节校验由 key 派生的内容；故障期间及 sweep 后，三个存活 client 各自读取全部受保护 key |
| SIGKILL 后的读 | kill writer，立即由同机 sibling 读 writer 的 key：client 不换副本，这次读可能失败，只记录不判定；心跳排序生效后再读一次，必须成功（master 已把存活副本排在前面） |
| 心跳排序 | 故障 5 秒时保留正常 RPC 的快照；允许额外 1 秒调度容差；内存在线在前，SSD 在线在后，失联 owner 的 `lost_ms` 大于等于 3000 |
| put 部分成功 | 请求首选 dead segment；要求 put 成功、最终只有一个内存副本、master failed-replica 计数增长，以排除“只分配了一份”的假阳性 |
| TTL 和 sweep | `client_ttl` 默认 30 秒；测试专用 `unmount_cleanup_shards_per_round=1024` 加速小数据清理；失联 endpoint 消失，cleanup targets 为 0，全部受保护对象仍能读 |
| offload 清理 | 写一个 writer 侧尚未落盘的双内存副本 key，最多重试三个新 key 排除心跳边界竞争，随后 kill；TTL/sweep 和存活方 offload 后，对这个 key 的 Upsert 必须成功 |

**offloading_tasks 的观测边界：** 当前公共接口没有内部任务数。
最后一项是功能性 oracle：避免残留任务使 Upsert 长期返回
`OBJECT_HAS_REPLICATION_TASK`，且在默认 600 秒任务 reaper 前完成检查。
它不等价于直接读取内部容器大小或证明所有源副本 refcnt 都是零。
`pending_offload_precondition` 失败表示本次没有建立目标故障前置条件，应重跑；
不能把这一项本身当成产品缺陷。

另外包含两个健康期回归探测，失败时继续运行恢复场景，最终仍返回非零：

1. 底层公开 `Client::BatchPut`，`replica_num=1` 且
   `prefer_alloc_in_same_node=true`。此检查直接调用 RealClient 持有的公开
   Client 接口，仍使用真实 master 和 TCP 传输；未逐一验证各高层封装入口。
2. 对另一台主机设置 preferred segment 后调用 BatchUpsert，同配置 SingleUpsert
   作为对照，两者都应成功。

只运行核心故障场景用 `--scenario recovery`；只运行布局与健康期回归用
`--scenario regressions`。

## 内存淘汰：已建立的对象两份内存一起删

独立运行 `--scenario eviction`（不包含在 `all` 中，因为需要独立的水位配置）：

```bash
python3 /src/mooncake-store/tests/e2e/cross_host_replica_e2e.py --build /build --work-dir /build/xhost-eviction-random --scenario eviction --allocation-strategy random
```

```bash
python3 /src/mooncake-store/tests/e2e/cross_host_replica_e2e.py --build /build --work-dir /build/xhost-eviction-local-first --scenario eviction --allocation-strategy local_first
```

只支持 `mem2_ssd2`。复用真实 master、四个 TCP 客户端及 SSD，不调用
`RunBatchEvictForTesting`，也不增加产品接口。此场景仅写一个 64 KiB 对象，
等两份跨主机内存及两份 SSD 都建立后，停止不持有该对象任何副本的同机
sibling；其空闲 segment 经正常 TTL/sweep 清理后，总内存容量下降，触发
master 的高水位淘汰线程。

- 四个 64 MiB segment 时，两份内存占比约 `0.000488`，低于高水位 `0.0006`。
- sibling 清理后剩 192 MiB，占比约 `0.000651`，超过高水位。
- 对象两台主机都已落盘，淘汰和其他对象一样删除两份内存，占比降到 0，低于低水位 `0.0004`。

检查真实内存淘汰计数增加 1、释放字节增加 131072（两份 64 KiB）、不再有
内存副本，以及原来的两份 SSD ID 和跨主机布局不变。再停止对象查询 3 秒
（超过 500 ms 读租约与多个 1 秒淘汰退避周期），确认没有继续淘汰、仍为两份
SSD，最后从 writer 和另一主机经 SSD 逐字节校验读取结果。等待淘汰时只轮询
metrics，避免查询续租阻止淘汰。

额外产物：`placements-before.json`、`placements-after.json`、
`placements-stable.json`，以及对应的 `master-*.metrics`。低水位参数是为了
小数据量验证设置的测试值，不是生产配置建议。该场景不覆盖 tenant quota、
oplog/HA。

## SSD 读的主候选进程崩溃：失败即补发

独立运行 `--scenario backup_on_failure`（不包含在 `all` 中，同样需要独立的水位配置）：

```bash
python3 /src/mooncake-store/tests/e2e/cross_host_replica_e2e.py --build /build --work-dir /build/xhost-backup-on-failure --scenario backup_on_failure
```

只支持 `mem2_ssd2`。水位与 `eviction` 场景相同：淘汰删掉两份内存，
对象只剩两台主机上的两份 SSD。

1. 写一个 64 KiB 对象，等两份 SSD 建立；停止不持有副本的同机 sibling，
   触发高水位淘汰；等淘汰发生后再查询，确认没有内存副本、两份 SSD 在两台
   主机上、owner 心跳都在线。
2. 读方选不持有任何副本的那个 client。它读 LOCAL_DISK 时取 master 列表里
   的最后一份（`SelectBestReplica`）；故障后 master 要约 4 秒才按心跳重排，
   所以 kill 这一份的 owner 后立即读，读方的主候选一定是已经死掉的进程。
3. kill 前读方先读一次这个 key，和死进程之间建立并缓存一条连接，和生产一致。kill 后的第一段复用这条连接，几毫秒内就收到连接断开而失败。第一段在 1 秒阈值之前就失败，
   不会按"慢"补发；只有"失败即补发"能读到另一份 SSD。

判定：读成功并逐字节校验通过；读方的
`client_offload_backup_read_on_failure_total` 增加、`client_offload_backup_read_on_slow_total` 不变；从 kill 到读返回不超过
10 秒（测试环境的 RPC 超时已调小，不是生产参数）。

额外产物：`placements-disk-only.json`。

## SSD 读的主候选进程卡住：超过阈值补发

独立运行 `--scenario backup_on_slow`：

```bash
python3 /src/mooncake-store/tests/e2e/cross_host_replica_e2e.py --build /build --work-dir /build/xhost-backup-on-slow --scenario backup_on_slow
```

步骤与 `backup_on_failure` 相同，只是不 kill 主候选的 owner，而是用 SIGSTOP
冻结它：连接仍在，第一段一直不返回。测试环境的 RPC 超时是 2 秒，Backup Read
的阈值是默认的 1 秒，所以读必须在阈值到达时按"慢"补发，从另一份 SSD 读到。

判定：读成功并逐字节校验通过；读方的 `client_offload_backup_read_on_slow_total` 增加、
`client_offload_backup_read_on_failure_total` 不变；从 SIGSTOP 到读返回在
0.9–1.9 秒之间（补发发生在阈值处，而不是 RPC 超时之后）。

## mem1_ssd2：内存只留第一副本

独立运行 `--mode mem1_ssd2 --scenario placement`（`mem1_ssd2` 只支持这个场景）：

```bash
python3 /src/mooncake-store/tests/e2e/cross_host_replica_e2e.py --build /build --work-dir /build/xhost-mem1-placement --mode mem1_ssd2 --scenario placement
```

`placement` 只做布局和健康期读的检查，三种 mode 都能跑。`mem1_ssd2` 下的判定：

| 检查 | 实际证据 |
| --- | --- |
| 内存只剩第一副本 | 每个进程写三个 key；等到每个 key 有两份 SSD、一份内存，这份内存的 endpoint 是 writer 自己的 |
| 两份 SSD 跨主机 | 两份 SSD 的主机不同，其中一台是内存副本所在的主机 |
| 健康期读 | 另一个进程用 `batch_get_into` 读每个 key，逐字节校验 |
| master 计数 | `master_mem1_ssd2_dropped_replicas_total` 等于 key 数，`master_mem1_ssd2_drop_pending_bytes` 为 0，`master_mem1_ssd2_kept_replicas_total` 为 0 |

## flag off 与基线

HEAD 的关闭模式：

```bash
python3 /src/mooncake-store/tests/e2e/cross_host_replica_e2e.py --build /build --work-dir /build/xhost-off-head --mode off
```

驱动通过模板检测新增 API，可以针对基线 `8e2fbd13` 编译。
在基线源码副本中只加入同一驱动文件及其测试 CMake target，构建后运行：

```bash
python3 /src/mooncake-store/tests/e2e/cross_host_replica_e2e.py --build /build --work-dir /build/xhost-off-baseline --mode off --legacy-master
```

`--legacy-master` 省略基线不识别的 flag，只允许与 `--mode off` 一起使用。
也支持 `--master-bin`、`--driver-bin`、`--no-build` 来选择另一个已构建版本。
关闭模式检查每个 key 单份内存、单份 SSD、健康期数据读取和 BatchPut；
比较 HEAD 与基线的 `report.json`。这不是性能、故障命中率或完整滚动升级兼容验证。

## 产物与退出码

- `report.json`：每项的通过状态和原始观测、命令、显式设置的测试环境变量。
- `placements.json`：故障前所有 key 的副本明细。
- `master.log`、`client*/stderr.log`：进程日志。
- `client*/commands.jsonl`：发给驱动的命令及返回数据，命令带时间戳。
- `master-after-sweep.metrics`、`reader-after-fault.metrics`：故障检查的指标快照。
- `client*/ssd/`：独立 SSD 文件及客户端 identity。

所有检查通过返回 0；断言失败、前置条件失败、进程退出或超时返回非零。
驱动与 master 的日志保留，用于区分产品错误、环境错误与测试时序问题。
脚本将连接/RPC 超时和 TE 重试调小来控制测试时间；这些不是生产参数建议。
本测试没有覆盖 Backup Read 的延迟注入、整个主机多进程同时失联、RDMA、
Simple HA 切主或大规模性能验收。

## 当前产品版本的已知失败复现

对 `ca3d4f40` 的实测中，`--scenario all` 会报告两个产品回归并返回 1：
健康双副本环境的同节点 BatchPut 返回 `TRANSFER_FAIL`；显式注入降级状态后，
BatchUpsert 错误跳过该主机并返回 `TRANSFER_FAIL`，单 key Upsert 对照成功。
（client 侧的换副本和按主机降级后来已去掉，降级注入这一项也随之删除。）
故障恢复检查全部通过；`--allocation-strategy local_first --scenario recovery` 为 129/129 检查通过。
HEAD `--mode off` 与基线 `8e2fbd13 --mode off --legacy-master` 均为 37/37 通过。
这些检查数是脚本断言数，不是 CTest 或 GoogleTest 用例数。

本次另保留两个默认禁用、须显式运行的单元测试复现。它们没有修复产品代码，
失败仍代表缺陷；禁用仅防止测试增补把普通回归套件变成必然失败。

```bash
DEFAULT_KV_LEASE_TTL=500 /build/mooncake-store/tests/cross_host_replica_test --gtest_also_run_disabled_tests --gtest_filter='*DiskOnlyProtectionUsesEndpointHosts'
DEFAULT_KV_LEASE_TTL=500 /build/mooncake-store/tests/replica_selection_test --gtest_also_run_disabled_tests --gtest_filter='*CandidateOrderPreservesSubMicroScoreDifferences'
```

第一项在 Release 中把两台主机的 SSD 副本误统计为 degraded；对真实
`master_service.cpp` 单独插桩的 ASan 验证确认了 descriptor 临时对象析构后的
heap-use-after-free。第二项显示微小自定义评分差被候选下标覆盖，首选与旧接口不一致。
