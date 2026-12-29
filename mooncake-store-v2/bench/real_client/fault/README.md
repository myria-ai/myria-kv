# Fault scenarios on one host

Replays, against the 2.0 real client, the failures that led to 1.x's
stability fixes (results: real-client.md, the fault scenarios at the end of
section 8), on one host with the 1.x master and several 2.0 instances (a memory engine and a real client each). 1.x dummy
clients, through the Python module sglang loads, keep calling while the fault
happens and record every call.

| Script | What |
| --- | --- |
| `rig.sh` | the master and instance *i* (dummy port 50162+10*i*, TE `IP:17777+i`, `/metrics` 9390+*i*, files in `$WORK/i<i>`); kills by PID |
| `probe.py` | a dummy that reads (and every 4th call writes) small batches every 50 ms; CSV of every call and a summary: failures by code, p99, the longest time without a good call |
| `bigreg.py` | a dummy that registers a large buffer, as an sglang host KV pool, checks values across it, then reads one every second |
| `fill.py`, `reader.py` | fill an instance's disk with many small values; read random ones of them |
| `writer.py` | put new keys into one host's memory in batches, recording every call as `reader.py` does |
| `scen_a.sh` | A: several dummies register large buffers at once (1.x `d4502227`) |
| `scen_b.sh` | B: the master stalls, 30 s then 120 s, past the dummy TTL (`978d09d1`, `5ebfc39b`) |
| `scen_c.sh` | C: instances with full disks crash and start again: past the master's client TTL, one then all (`d8fa425a`), and within prod's TTL, which keeps their registration (`937f1718`) |
| `scen_d.sh` | D: with automatic NUMA balancing on, the segment stays on the nodes it was bound to (`2fe8c179`) |
| `scen_e.sh` | E: another host's disk read while its real client goes silent (SIGSTOP) and then crashes; push and pull (`WAYS`) |
| `scen_f.sh` | F: across two hosts, the owner host drops off at once (iptables on its processes' ports, then kill -9), as after a power cut, while the other host reads its memory and its disk and puts into its memory; push and pull (`WAYS`) |
| `scen_g.sh` | G: across two hosts, the owner host's RoCE VLAN interface goes down for 60 s, its processes alive (a systemd timer brings it back, with its static routes); push and pull (`WAYS`) |
| `repro_term.sh` | a real client stopped (SIGTERM) while it reads a peer's disk that has just crashed: how long it takes to exit, every thread's stack if it is still there after `STUCK_AFTER` s (real-client.md 8, problem 4) |
| `run_all.sh` | all of them |

Every scenario runs once per form of the memory engine, in the real
client's process (`EMBED=1`, what goes to prod first) and in its own
(`EMBED=0`), each on a rig of its own: `MODES` (default `"embed socket"`),
so that a change that breaks either form shows. Results go to
`$WORK/<scenario>-<form>`.

The rig directory (`RIG`, default `/tmp/rc5`) holds the 2.0 binaries, the 1.x
master, its libraries and the 1.x Python module, as in `../README.md`.

```
./run_all.sh > $WORK/run_all.out 2>&1    # ~1.5 h on a typical test host
MODES=embed ./scen_b.sh 8                # one scenario, one form
```

`rig.sh` lifts the memory lock limit of what it starts (`prlimit`, needs
sudo, before the process starts: an embedded memory engine registers its
segment at once): prod runs as root; as a user, the 64 GiB limit fails a large dummy
buffer's RDMA registration with ENOMEM.
