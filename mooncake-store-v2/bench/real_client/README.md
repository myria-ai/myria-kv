# Real client benchmarks: 1.x against 2.0

These scripts compare the 1.x real client (`mooncake_client`) with the 2.0
one (`mooncake_client_v2`, with its memory engine in its process or in
`mooncake_memory_engine_v2`). They drive both
the way sglang does. Each benchmark process is a 1.x dummy client, loaded
through the 1.x Python module `store`, which calls `setup_dummy`,
`register_buffer`, `batch_put_from` and `batch_get_into` against the real
client on its host. Values are 420 KiB (430080 bytes), in batches of 64.

The 1.x master serves both sides. The 2.0 real client speaks the 1.x
protocol to it and to the dummy clients (real-client.md).

## The rig

You need two hosts with RDMA between them. On both, the rig directory
(`RIG`, default `/tmp/rc2`) holds the following, all built from one tree:

- `mooncake_master`, the 1.x master, the same binary on both sides;
- `mooncake_client_v1`, the 1.x real client;
- `mooncake_client_v2` and `mooncake_memory_engine_v2`;
- `store.cpython-*.so`, the 1.x Python module;
- the shared libraries they need, if the hosts lack them;
- these scripts.

The drivers run from a third machine and reach the hosts with
`RUN <host> '<command>'` (default `ssh`). Set the hosts, their RDMA
addresses and their devices in `rig.env` or in the environment.

| Script | Where | What |
| --- | --- | --- |
| `mem_bench.sh <kind> [procs...]` | driver | Memory tier: put, then get, remote and local. |
| `ssd_bench.sh <owner> <reader>` | driver | SSD tier: reads from the owner's disk only, remote and local; any mix of kinds. |
| `fault/` | host | Fault scenarios on one host (fault/README.md). |

A kind is `v1`, `v2e` (2.0, the memory engine in the real client's process,
what goes to prod first), `v2s` (2.0, the memory engine in its own process)
or `v2`: both 2.0 forms, one after the other, so that a change that breaks
either shows.
| `node.sh`, `stop.sh` | host | Start or stop one node (master optional). |
| `par.sh`, `par.py` | host | N dummy clients at once, plus a summary line. |
| `qos.sh start\|stop` | host | Hold deep C-states off while a run lasts. |

Examples:

```bash
RUN=/path/to/ssh-wrapper ./mem_bench.sh v1
QOS=1 ./mem_bench.sh v2 1 8 32
./ssd_bench.sh v1 v1        # 1.x as in prod
./ssd_bench.sh v1 v2        # a 2.0 reader against a 1.x owner
```

To compare 2.0 SSD read coalescing (`off` vs `on`), start `node.sh` with
`READ_COALESCE=off|on` and run `par.sh get` with `SHARED=<k>` (processes `1..k`
read the same key range; `k+1..procs` read disjoint ranges to check leader-copy
impact on uncoalesced callers). Set `SYNC=1` for a per-batch barrier across the
shared processes and `SHUFFLE=1` to reverse batch key order on even ones:

```bash
READ_COALESCE=on bash node.sh v2e node "$IPB" "$DEVB" "$IPA" 1
SHARED=4 SYNC=1 SHUFFLE=1 bash par.sh get 8 256 s "$IPB" 2
```

## Making it fair

**1.x runs with the prod settings.** `node.sh` sets them:

- `--threads=80`;
- `MOONCAKE_BLOCK_IO_THREADS=80`;
- `MOONCAKE_OFFLOAD_IO_THREADS=64`;
- `MOONCAKE_OFFLOAD_COPY_THREADS=8`;
- pipelined local SSD reads on, pipelined remote reads off;
- everything else at its default, as in prod.

2.0 runs with its defaults.

**Replicas are placed on purpose.** With the default random placement over
two hosts, half the reads are local copies. With the 20–30 hosts of prod,
almost all are remote. So every value is put with `preferred_segments`, and
remote and local reads are measured apart.

The segment names differ:

- 1.x names its segment after its TE endpoint (`<ip>:<TE port>`);
- 2.0 names its segment after `--host` (`<ip>:17777` here).

`node.sh` writes the name to `segment.txt`. A name that matches no segment
is ignored without a word: the master places the value anywhere. So
`mem_bench.sh` checks the placement against the master's
`segment_allocated_bytes` after every put, and flags a miss with
`NOT ALL THERE`.

**1.x local replicas go through the NIC.** With RDMA, 1.x leaves local
copies off unless `MC_STORE_MEMCPY` is set. Its log says so:
`MC_STORE_MEMCPY not set, ... memcpy disabled`. A local read is then an
RDMA loopback, and its ceiling is the NIC's. `V1_MEMCPY=1` turns the copies
on, for comparison. We have not checked prod's setting.

**The CPU work is on one host.** In the memory benchmark:

- host A runs the master and every client;
- host B only holds memory, which RDMA reaches without B's CPU.

**Power settings change the result.** Under `intel_pstate`/`powersave` with
C6, a thread that sleeps between requests wakes slowly. That makes each
request slower, and the slower side sleeps more between requests, so it pays
more. On the 2026-11-17 rig, the 1.x master took 1.37 ms per 64-key
`BatchGetReplicaList` under 1.x load and 0.43 ms under 2.0 load. Holding
C-states off on the master's host alone raised 1.x from 2.4 to 3.5 GiB/s.

Run each comparison with `QOS=0` and with `QOS=1`, and report both. The QoS
request is dropped when its holder exits.

**Everything is checked.** Every get compares the stamp in its value, and the
`wrong` column counts the values whose data is wrong. Failed operations are
listed by error code.

## Reading the output

One line per run:

- ok / total;
- GiB/s, as bytes of all processes over the slowest one's time;
- batch p50 and p99;
- the local real client's CPU seconds, also per GiB;
- its threads and RSS at the end.

`ssd_bench.sh` also prints the owner's CPU during each remote read level,
and the 2.0 statistics lines from the logs. The `data path:` line on a 2.0
reader tells where its reads came from: memory, this host's disk, or
other hosts' disks.

## What these do not measure

- Real sglang traffic. The benchmark runs one batch in flight per process,
  all the same size, with no prefetch pipeline.
- More than two hosts: there is no many-to-many traffic and no master load
  from many clients.
- Prod's memory and disk sizes, hours of uptime, or a full disk.

## Results

The results of 2026-11-17, and what they did and did not show, are in
`docs/source/design/store/mooncake-2.0/real-client.md` §8, step 5.
