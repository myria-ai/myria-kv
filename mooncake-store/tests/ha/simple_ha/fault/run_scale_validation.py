#!/usr/bin/env python3
# Copyright 2026 Myria AI
#
# Licensed under the Apache License, Version 2.0 (the "License");
# you may not use this file except in compliance with the License.
# You may obtain a copy of the License at
#
#     http://www.apache.org/licenses/LICENSE-2.0
#
# Unless required by applicable law or agreed to in writing, software
# distributed under the License is distributed on an "AS IS" BASIS,
# WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
# See the License for the specific language governing permissions and
# limitations under the License.

"""Scale validation of the master at production size (manual, not ctest).

Runs a Simple HA pair (two mooncake_master processes on a local etcd) with
the production flags, and simple_ha_fault_driver processes in place of the
mc-clients: each mounts a memory segment and a local disk, writes memory
objects and registers disk objects, so the master holds what a production
cluster held on 2026-11-04/05 (1.7e8 keys, most only on SSD). A further
driver times master calls from connections of their own (pings, reads,
puts, remounts, single-key registrations) through every phase.

Phases (--phases, default all, in this order):
  load            memory objects, then every driver registers its disk keys
                  in 20,000-key batches with a 10 ms pause, as after both
                  masters lost their state (a full re-registration)
  idle            nothing but the probes
  mem_evict       usage pushed over the high watermark: one memory eviction
                  task down to the low watermark
  disk_evict      500,000-key BatchEvictDiskReplica: alone, during a memory
                  eviction, and four at once
  restart_rescan  a client is killed and comes back under a new id: it
                  registers its disk again; then its old id expires
  restart_reuse   a client is killed and comes back under the same id: it
                  unmounts its old memory segment and registers nothing
  expiry          a client is killed for good; its id expires and the
                  master removes its disk keys and memory replicas; while
                  that cleanup runs, another client restarts under a new id
                  and registers its disk again (a rolling restart)
  failover        the leader is killed; the standby promotes; then the
                  first memory eviction after the promotion
  checkpoint      the old leader restarts empty and full-syncs as standby
                  under a light write load; a memory eviction runs on the
                  leader meanwhile

Writes <work>/report.json, <work>/samples.jsonl (both masters' metrics
every second) and the logs. Needs etcd, and bpftrace with passwordless sudo
for the eviction thread timeline (--no-bpf to skip).
"""

import argparse
import json
import os
import re
import signal
import socket
import subprocess
import threading
import time
import traceback
import urllib.request

GB = 1 << 30


def now():
    return time.time()


def mono_ns():
    return time.monotonic_ns()


def free_port():
    s = socket.socket()
    s.bind(("127.0.0.1", 0))
    port = s.getsockname()[1]
    s.close()
    return port


def wait_until(predicate, timeout, interval=0.1):
    deadline = now() + timeout
    while True:
        value = predicate()
        if value:
            return value
        if now() >= deadline:
            return None
        time.sleep(interval)


def log(message):
    print("[%s] %s" % (time.strftime("%H:%M:%S"), message), flush=True)


def percentiles(values):
    values = sorted(values)
    if not values:
        return {"n": 0}

    def at(q):
        return values[min(len(values) - 1, int(q * len(values)))]

    return {
        "n": len(values),
        "p50": at(0.5),
        "p90": at(0.9),
        "p99": at(0.99),
        "p999": at(0.999),
        "max": values[-1],
    }


# --------------------------------------------------------------------------
# Processes


class Etcd:
    def __init__(self, binary, work):
        self.client_port = free_port()
        self.peer_port = free_port()
        self.endpoint = "http://127.0.0.1:%d" % self.client_port
        data = os.path.join(work, "etcd")
        peer = "http://127.0.0.1:%d" % self.peer_port
        self.proc = subprocess.Popen(
            [
                binary,
                "--name=scale",
                "--data-dir=" + data,
                "--listen-client-urls=" + self.endpoint,
                "--advertise-client-urls=" + self.endpoint,
                "--listen-peer-urls=" + peer,
                "--initial-advertise-peer-urls=" + peer,
                "--initial-cluster=scale=" + peer,
            ],
            stdout=open(os.path.join(work, "etcd.log"), "w"),
            stderr=subprocess.STDOUT,
            start_new_session=True,
        )

        def healthy():
            try:
                with urllib.request.urlopen(self.endpoint + "/health", timeout=1) as r:
                    return b"true" in r.read()
            except Exception:
                return False

        if not wait_until(healthy, 30):
            raise RuntimeError("etcd did not start")

    def stop(self):
        if self.proc.poll() is None:
            self.proc.kill()
            self.proc.wait()


class Master:
    def __init__(self, run, index, binary, cpus):
        self.run = run
        self.index = index
        self.name = "ab"[index]
        self.binary = binary
        self.cpus = cpus
        self.rpc_port = free_port()
        self.metrics_port = free_port()
        self.replication_port = free_port()
        self.proc = None
        self.generation = 0
        self.log_path = None

    @property
    def address(self):
        return "127.0.0.1:%d" % self.rpc_port

    def start(self):
        self.generation += 1
        self.log_path = os.path.join(
            self.run.work, "master_%s.%d.log" % (self.name, self.generation)
        )
        args = list(self.run.args.master_flags) + [
            "--rpc_port=%d" % self.rpc_port,
            "--rpc_address=127.0.0.1",
            "--metrics_port=%d" % self.metrics_port,
            "--enable_ha=true",
            "--simple_ha_replication_port=%d" % self.replication_port,
            "--simple_ha_replication_address=127.0.0.1:%d" % self.replication_port,
            "--ha_backend_type=etcd",
            "--ha_backend_connstring=" + self.run.etcd.endpoint,
            "--etcd_endpoints=" + self.run.etcd.endpoint,
            "--cluster_id=" + self.run.cluster_id,
            "--client_ttl=%d" % self.run.args.client_ttl,
            "--logtostderr",
        ]
        prefix = []
        if self.cpus:
            prefix = ["numactl", "--cpunodebind=" + self.cpus]
        self.proc = subprocess.Popen(
            prefix + [self.binary] + args,
            stdout=open(self.log_path, "w"),
            stderr=subprocess.STDOUT,
            start_new_session=True,
        )

    def alive(self):
        return self.proc is not None and self.proc.poll() is None

    def kill(self):
        if self.alive():
            os.kill(self.proc.pid, signal.SIGKILL)
            self.proc.wait(timeout=60)

    def _get(self, path, timeout):
        try:
            with urllib.request.urlopen(
                "http://127.0.0.1:%d%s" % (self.metrics_port, path), timeout=timeout
            ) as resp:
                return resp.read().decode()
        except Exception:
            return None

    def ready(self):
        text = self._get("/health", 0.5)
        try:
            return bool(text and json.loads(text).get("service_ready"))
        except ValueError:
            return False

    def metrics(self, timeout=2.0):
        text = self._get("/metrics", timeout) or ""
        values = {}
        for line in text.splitlines():
            if not line or line.startswith("#"):
                continue
            parts = line.rsplit(" ", 1)
            if len(parts) != 2:
                continue
            try:
                values[parts[0]] = float(parts[1])
            except ValueError:
                pass
        return values

    def proc_stats(self):
        """RSS and peak RSS in MiB, CPU seconds (user + system)."""
        stats = {}
        if not self.alive():
            return stats
        pid = self.proc.pid
        try:
            with open("/proc/%d/status" % pid) as status:
                for line in status:
                    if line.startswith(("VmRSS:", "VmHWM:")):
                        name, kib, _unit = line.split()
                        stats[name.rstrip(":").lower() + "_mb"] = int(kib) // 1024
            with open("/proc/%d/stat" % pid) as stat:
                fields = stat.read().rsplit(")", 1)[1].split()
                ticks = os.sysconf("SC_CLK_TCK")
                stats["cpu_s"] = (int(fields[11]) + int(fields[12])) / ticks
        except OSError:
            pass
        return stats

    def log_size(self):
        if not self.log_path:
            return 0
        try:
            return os.path.getsize(self.log_path)
        except OSError:
            return 0

    def read_log(self, offset):
        with open(self.log_path, "rb") as f:
            f.seek(offset)
            return f.read().decode("utf-8", "replace")


class Driver:
    """simple_ha_fault_driver, one command line in, one reply line out."""

    def __init__(self, run, name, segment, base, te_endpoint, extra_env=None):
        self.run = run
        self.name = name
        self.segment = segment
        env = dict(os.environ)
        env.update(
            {
                "MC_DRIVER_SEGMENT_SIZE": str(run.segment_bytes),
                "MC_DRIVER_BULK_VALUE_SIZE": str(run.args.value_kb * 1024),
                "MC_DRIVER_DISK_VALUE_SIZE": str(run.args.value_kb * 1024),
                "MC_DRIVER_OFFLOAD_MS": str(run.args.offload_ms),
            }
        )
        env.update(extra_env or {})
        self.log_path = os.path.join(run.work, "driver_%s.log" % name)
        self.proc = subprocess.Popen(
            [run.driver_bin]
            + [m.address for m in run.masters]
            + [segment, hex(base), te_endpoint],
            stdin=subprocess.PIPE,
            stdout=subprocess.PIPE,
            stderr=open(self.log_path, "w"),
            text=True,
            bufsize=1,
            env=env,
            start_new_session=True,
        )
        self.lock = threading.Lock()
        line = self.proc.stdout.readline().strip()
        if line != "READY":
            raise RuntimeError("driver %s: %r" % (name, line))

    def cmd(self, line):
        with self.lock:
            self.proc.stdin.write(line + "\n")
            self.proc.stdin.flush()
            reply = self.proc.stdout.readline().strip()
        if not reply:
            raise RuntimeError("driver %s died on: %s" % (self.name, line))
        return reply

    def ok(self, line):
        reply = self.cmd(line)
        if not reply.startswith("OK"):
            raise RuntimeError("driver %s: %s -> %s" % (self.name, line, reply))
        return parse_reply(reply)

    def kill(self):
        if self.proc.poll() is None:
            os.kill(self.proc.pid, signal.SIGKILL)
            self.proc.wait()

    def alive(self):
        return self.proc.poll() is None

    def close(self):
        try:
            with self.lock:
                self.proc.stdin.write("quit\n")
                self.proc.stdin.flush()
            self.proc.wait(timeout=30)
        except Exception:
            self.kill()


def parse_reply(reply):
    values = {}
    for token in reply.split()[1:]:
        if "=" in token:
            k, v = token.split("=", 1)
            values[k] = int(v) if re.fullmatch(r"-?\d+", v) else v
    return values


# --------------------------------------------------------------------------
# Measurement


class Sampler(threading.Thread):
    """Both masters' metrics and process stats every second."""

    KEEP = re.compile(
        r"^(simple_ha_|master_key_count|master_allocated_bytes|"
        r"master_total_capacity_bytes|master_keyed_requests|"
        r"master_unmount_cleanup|master_mem_evict|master_disk_evict|"
        r"master_offload_notify_request_latency_ms_(sum|count)|"
        r"master_evicted_key_count |master_active_clients|"
        r"master_ping_requests_total|master_unmount_segment_requests_total)"
    )

    def __init__(self, owner):
        super().__init__(daemon=True)
        self.owner = owner
        self.stop_event = threading.Event()
        self.rows = []
        self.out = open(os.path.join(owner.work, "samples.jsonl"), "a")

    def sample_once(self):
        t = now()
        mono = mono_ns()
        for master in self.owner.masters:
            if not master.alive():
                continue
            metrics = master.metrics(timeout=2.0)
            row = {
                "t": round(t, 3),
                "mono": mono,
                "node": master.name,
                "gen": master.generation,
            }
            row.update({k: v for k, v in metrics.items() if self.KEEP.match(k)})
            row.update(master.proc_stats())
            self.rows.append(row)
            self.out.write(json.dumps(row) + "\n")
        self.out.flush()

    def mem_available_gb(self):
        with open("/proc/meminfo") as f:
            for line in f:
                if line.startswith("MemAvailable:"):
                    return int(line.split()[1]) / (1 << 20)
        return 1e9

    def run(self):
        while not self.stop_event.is_set():
            start = now()
            try:
                self.sample_once()
                available = self.mem_available_gb()
                if available < self.owner.args.min_available_gb:
                    log("ABORT: %.1f GB available; killing the masters" % available)
                    for m in self.owner.masters:
                        m.kill()
                    os.kill(os.getpid(), signal.SIGTERM)
                    return
            except Exception:
                traceback.print_exc()
            self.stop_event.wait(max(0.0, 1.0 - (now() - start)))

    def window(self, node, t0, t1):
        return [r for r in self.rows if r["node"] == node and t0 <= r["t"] <= t1]


class Bpf:
    """Entry timestamps of the eviction thread's steps, from uprobes:
    S StepMemoryEvictionTask, K RunKeyedRequests, C RunUnmountCleanupStep,
    H EvictMemoryFromShard (worker threads)."""

    SYMBOLS = {
        "S": "_ZN8mooncake13MasterService22StepMemoryEvictionTaskERNS0_18Memory"
        "EvictionTaskEm",
        "K": "_ZN8mooncake13MasterService16RunKeyedRequestsENSt6chrono8duration"
        "IlSt5ratioILl1ELl1000000000EEEE",
        "C": "_ZN8mooncake13MasterService21RunUnmountCleanupStepEm",
        "H": "_ZN8mooncake13MasterService20EvictMemoryFromShardEmmbRKNSt6chrono"
        "10time_pointINS1_3_V212system_clockENS1_8durationIlSt5ratioILl1ELl1000"
        "000000EEEEEERSt6atomicIlESE_RNS0_19MemoryEvictionStatsE",
    }

    def __init__(self, run, master):
        self.path = os.path.join(
            run.work, "bpf_%s_%d.txt" % (master.name, master.generation)
        )
        nm = subprocess.run(
            ["nm", master.binary], capture_output=True, text=True
        ).stdout
        present = set(line.split()[-1] for line in nm.splitlines() if line.strip())
        probes = []
        for tag, symbol in self.SYMBOLS.items():
            if symbol in present:
                probes.append(
                    'uprobe:%s:%s /pid == $1/ { printf("%s %%lld %%d\\n", '
                    "nsecs, tid); }" % (master.binary, symbol, tag)
                )
        self.proc = None
        if not probes:
            return
        script = os.path.join(run.work, "probes_%s.bt" % master.name)
        with open(script, "w") as f:
            f.write("\n".join(probes) + "\n")
        self.proc = subprocess.Popen(
            [
                "sudo",
                "-n",
                "bpftrace",
                "-q",
                "-o",
                self.path,
                script,
                str(master.proc.pid),
            ],
            stdout=subprocess.DEVNULL,
            stderr=open(self.path + ".err", "w"),
            start_new_session=True,
        )
        time.sleep(3)

    def stop(self):
        if self.proc and self.proc.poll() is None:
            subprocess.run(["sudo", "-n", "kill", "-INT", str(self.proc.pid)])
            try:
                self.proc.wait(timeout=30)
            except subprocess.TimeoutExpired:
                subprocess.run(["sudo", "-n", "kill", "-KILL", str(self.proc.pid)])


def bpf_events(paths, mono0, mono1):
    events = []
    for path in paths:
        try:
            with open(path, errors="replace") as f:
                for line in f:
                    parts = line.split()
                    if len(parts) == 3 and parts[0] in "SKCH":
                        ts = int(parts[1])
                        if mono0 <= ts <= mono1:
                            events.append((ts, parts[0], int(parts[2])))
        except OSError:
            pass
    events.sort()
    return events


def eviction_thread_timeline(events):
    """Durations (ms) of the eviction thread's memory eviction steps,
    cleanup steps and keyed request slices, and of the memory eviction
    batches (a batch: shard entries within 2 ms of the first)."""
    loop = [e for e in events if e[1] in "SKC"]
    durations = {"S": [], "C": [], "K": []}
    for (ts, tag, _tid), (next_ts, next_tag, _n) in zip(loop, loop[1:]):
        if tag == "K" and next_tag == "K":
            continue  # an idle loop: no scan step after the slice
        durations[tag].append((next_ts - ts) / 1e6)
    shard_starts = [e[0] for e in events if e[1] == "H"]
    batches = []
    group_start = None
    for ts in shard_starts:
        if group_start is None or ts - group_start > 2_000_000:
            if group_start is not None:
                batches.append(group_start)
            group_start = ts
    if group_start is not None:
        batches.append(group_start)
    steps = [e[0] for e in events if e[1] == "S"]
    batch_ms = []
    for a, b in zip(batches, batches[1:]):
        # A batch ends where the next begins, unless a step boundary lies
        # between them (the last batch of a step).
        boundary = [s for s in steps if a < s < b]
        end = boundary[0] if boundary else b
        batch_ms.append((end - a) / 1e6)
    return {
        "mem_evict_step_ms": percentiles(durations["S"]),
        "mem_evict_batch_ms": percentiles(batch_ms),
        "cleanup_step_ms": percentiles(durations["C"]),
        "keyed_slice_ms_between_steps": percentiles(durations["K"]),
        "shard_calls": len(shard_starts),
    }


GLOG = re.compile(r"^[IWEF](\d{8}) (\d\d:\d\d:\d\d\.\d+)\s+\d+\s+\S+\]\s?(.*)$")


def glog_lines(text):
    for line in text.splitlines():
        m = GLOG.match(line)
        if not m:
            continue
        date, clock, message = m.groups()
        t = time.mktime(
            time.strptime(date + " " + clock.split(".")[0], "%Y%m%d %H:%M:%S")
        )
        yield t + float("0." + clock.split(".")[1]), message


def kv(message):
    return dict(re.findall(r"(\w+)=([^,\s]+)", message))


class Probes:
    """Latency probes on the probe driver, per phase."""

    def __init__(self, run):
        self.run = run
        self.driver = run.probe_driver
        self.names = []
        self.load_names = []

    def start(self, tag):
        self.tag = tag
        self.names = []
        exist_prefix = self.run.disk_prefix(0)
        specs = [("ping%d" % i, "ping 10") for i in range(self.run.args.ping_probes)]
        specs += [
            ("exist", "exist 10 %s %d" % (exist_prefix, self.run.disk_keys)),
            ("put", "put 100 probe-put-%s" % tag),
            ("notify", "notify 100 probe-notify-%s" % tag),
            ("remount", "remount 1000"),
            ("report_ssd", "report_ssd 1000"),
        ]
        for name, spec in specs:
            self.driver.ok("lat_start %s %s" % (name, spec))
            self.names.append(name)
        self.load_names = []
        for i in range(self.run.args.load_threads):
            name = "load%d" % i
            self.driver.ok(
                "lat_start %s get %d %s %d"
                % (
                    name,
                    self.run.args.load_interval_ms,
                    exist_prefix,
                    self.run.disk_keys,
                )
            )
            self.load_names.append(name)

    def stop(self):
        results = {}
        directory = os.path.join(self.run.work, "probes", self.tag)
        os.makedirs(directory, exist_ok=True)
        for name in self.names:
            path = os.path.join(directory, name + ".txt")
            reply = self.driver.cmd("lat_stop %s %s" % (name, path))
            results[name] = (path, reply)
        self.names = []
        summary = {}
        load = []
        for name in self.load_names:
            load.append(parse_reply(self.driver.cmd("lat_stop %s" % name)))
        self.load_names = []
        if load:
            summary["load_get"] = {
                "threads": len(load),
                "n": sum(r.get("n", 0) for r in load),
                "failed": sum(r.get("failed", 0) for r in load),
                "p50_max_of_threads": max(r.get("p50_us", 0) for r in load) / 1000.0,
                "p99_max_of_threads": max(r.get("p99_us", 0) for r in load) / 1000.0,
                "max": max(r.get("max_us", 0) for r in load) / 1000.0,
            }
        grouped = {}
        for name, (path, reply) in results.items():
            op = re.sub(r"\d+$", "", name)
            grouped.setdefault(op, []).append(path)
        for op, paths in grouped.items():
            us = []
            failed = 0
            worst = []
            for path in paths:
                with open(path) as f:
                    for line in f:
                        unix_ms, sample_us, ok = line.split()
                        us.append(int(sample_us))
                        failed += ok != "1"
                        worst.append((int(sample_us), int(unix_ms)))
            worst.sort(reverse=True)
            stats = percentiles([u / 1000.0 for u in us])
            stats["failed"] = failed
            stats["over_100ms"] = sum(1 for u in us if u > 100_000)
            stats["over_1s"] = sum(1 for u in us if u > 1_000_000)
            stats["worst"] = [
                {
                    "ms": round(u / 1000.0, 1),
                    "at": time.strftime("%H:%M:%S", time.localtime(t / 1000)),
                }
                for u, t in worst[:3]
            ]
            summary[op] = stats
        return summary


# --------------------------------------------------------------------------
# The run


class Run:
    def __init__(self, args):
        self.args = args
        self.work = os.path.abspath(args.work_dir)
        os.makedirs(self.work, exist_ok=True)
        self.cluster_id = "scale_%d" % os.getpid()
        self.segment_bytes = int(args.segment_gb * GB)
        self.capacity = self.segment_bytes // (args.value_kb * 1024)
        self.disk_keys = args.disk_keys
        self.mem_keys = int(self.capacity * args.mem_fill)
        self.driver_bin = os.path.join(
            args.build, "mooncake-store/tests/simple_ha_fault_driver"
        )
        master_bin = args.master_bin or os.path.join(
            args.build, "mooncake-store/src/mooncake_master"
        )
        self.etcd = Etcd(args.etcd_bin, self.work)
        cpus = args.numa.split("/") if args.numa else [None, None]
        self.masters = [Master(self, i, master_bin, cpus[i]) for i in range(2)]
        self.drivers = []
        self.probe_driver = None
        self.sampler = None
        self.bpfs = []
        self.report = {
            "config": {
                "master_bin": master_bin,
                "drivers": args.drivers,
                "disk_keys_per_driver": self.disk_keys,
                "mem_keys_per_driver": self.mem_keys,
                "segment_gb": args.segment_gb,
                "value_kb": args.value_kb,
                "segment_capacity_objects": self.capacity,
                "client_ttl": args.client_ttl,
                "master_flags": args.master_flags,
                "key_prefix_len": len(self.disk_prefix(0)),
            },
            "phases": {},
        }
        self.extra_round = 0

    # Long keys, as sglang's ("<64 hex>_<rank>_k"): about 70 bytes.
    KEY_STEM = "6f1c3e9a0b7d2c48e5f1a3b9c7d0e2f46a8b1c3d5e7f9a0b2c4d6e8f"

    def disk_prefix(self, i):
        return "%s_d%02d" % (self.KEY_STEM, i)

    def mem_prefix(self, i, tag="m"):
        return "%s_%s%02d" % (self.KEY_STEM, tag, i)

    def leader(self):
        for m in self.masters:
            if m.alive() and m.ready():
                return m
        return None

    def standby(self):
        leader = self.leader()
        return next((m for m in self.masters if m is not leader and m.alive()), None)

    # ---- helpers ----

    def start_cluster(self):
        self.masters[0].start()
        if not wait_until(self.masters[0].ready, 60):
            raise RuntimeError("master a did not lead")
        self.masters[1].start()
        standby = self.masters[1]
        if not wait_until(
            lambda: standby.metrics().get("simple_ha_checkpoint_syncs_total", 0) >= 1,
            120,
        ):
            raise RuntimeError("standby did not sync")
        self.sampler = Sampler(self)
        self.sampler.start()
        self.attach_bpf(self.masters[0])

    def attach_bpf(self, master):
        if self.args.no_bpf:
            return
        self.bpfs.append(Bpf(self, master))

    def new_driver(self, name, index, extra_env=None):
        return Driver(
            self,
            name,
            "seg-%s" % name,
            0x100000000000 + index * 0x10000000000,
            "127.0.0.1:%d" % (17000 + index),
            extra_env,
        )

    def parallel(self, items, fn):
        results = [None] * len(items)
        errors = []

        def work(i, item):
            try:
                results[i] = fn(item)
            except Exception as exc:  # noqa: BLE001 - reported below
                errors.append(repr(exc))

        threads = [
            threading.Thread(target=work, args=(i, item))
            for i, item in enumerate(items)
        ]
        for t in threads:
            t.start()
        for t in threads:
            t.join()
        if errors:
            raise RuntimeError("; ".join(errors[:3]))
        return results

    def wait_synced(self, timeout=1800):
        """Seconds until the standby applied every WAL entry the leader had
        written when the wait began (writes go on meanwhile), or None."""
        leader = self.leader()
        if not leader:
            return None
        target = leader.metrics().get("simple_ha_wal_last_seq")
        if target is None:
            return None

        def synced():
            standby = self.standby()
            if not standby:
                return False
            sm = standby.metrics()
            return sm.get("simple_ha_applied_seq", -1) >= target

        start = now()
        ok = wait_until(synced, timeout, 0.5)
        return round(now() - start, 1) if ok else None

    def usage(self):
        m = self.leader().metrics()
        total = m.get("master_total_capacity_bytes", 0)
        return m.get("master_allocated_bytes", 0) / total if total else 0.0

    def push_usage(self, target, exclude=()):
        """Writes objects to the drivers (but `exclude`) until usage reaches
        `target`."""
        self.extra_round += 1
        tag = "e%d" % self.extra_round
        m = self.leader().metrics()
        total = m.get("master_total_capacity_bytes", 0)
        used = m.get("master_allocated_bytes", 0)
        writers = [d for d in self.drivers if d not in exclude and d.alive()]
        missing = max(0.0, target * total - used)
        count = int(missing / (self.args.value_kb * 1024) / len(writers)) + 1
        replies = self.parallel(
            writers,
            lambda d: d.ok(
                "bulk_put %s %d 1000 %d"
                % (
                    self.mem_prefix(self.drivers.index(d), tag),
                    count,
                    self.args.put_pause_ms,
                )
            ),
        )
        return {
            "tag": tag,
            "per_driver": count,
            "failed": sum(r["failed"] for r in replies),
            "ms_max": max(r["ms"] for r in replies),
        }

    def evict_results(self, master, offset):
        results = []
        for t, message in glog_lines(master.read_log(offset)):
            if "[EVICT-RESULT]" in message:
                values = kv(message)
                values["at"] = time.strftime("%H:%M:%S", time.localtime(t))
                results.append(values)
        return results

    def wait_evict_result(self, master, offset, timeout=1800):
        found = wait_until(lambda: self.evict_results(master, offset), timeout, 1.0)
        return found or []

    # ---- phase bookkeeping ----

    def phase(self, name, fn):
        log("phase %s: start" % name)
        leader = self.leader()
        record = {
            "start": time.strftime("%H:%M:%S"),
            "leader": leader.name if leader else None,
        }
        t0, mono0 = now(), mono_ns()
        offsets = {m.name: (m.generation, m.log_size()) for m in self.masters}
        start_metrics = {m.name: m.metrics() for m in self.masters if m.alive()}
        start_stats = {m.name: m.proc_stats() for m in self.masters if m.alive()}
        probes = Probes(self) if name not in ("failover",) else None
        if probes:
            probes.start(name)
        try:
            record["result"] = fn(offsets) or {}
        except Exception as exc:
            record["error"] = repr(exc)
            traceback.print_exc()
        if probes:
            try:
                record["probes"] = probes.stop()
            except Exception as exc:
                record["probes_error"] = repr(exc)
        t1, mono1 = now(), mono_ns()
        record["seconds"] = round(t1 - t0, 1)
        record["masters"] = self.master_window(t0, t1, start_metrics, start_stats)
        record["lock_fallbacks"] = self.count_log(
            offsets, "action=lock_client_then_snapshot"
        )
        if self.bpfs:
            record["eviction_thread"] = eviction_thread_timeline(
                bpf_events([b.path for b in self.bpfs], mono0, mono1)
            )
        self.report["phases"][name] = record
        self.save()
        log(
            "phase %s: %.0f s %s"
            % (name, t1 - t0, json.dumps(record.get("result"))[:400])
        )
        return record

    def count_log(self, offsets, needle):
        count = 0
        for m in self.masters:
            gen, offset = offsets.get(m.name, (None, 0))
            if m.log_path and gen == m.generation:
                try:
                    count += m.read_log(offset).count(needle)
                except OSError:
                    pass
        return count

    def master_window(self, t0, t1, start_metrics, start_stats):
        out = {}
        lags = []
        if self.sampler:
            by_time = {}
            for r in self.sampler.rows:
                if t0 <= r["t"] <= t1:
                    by_time.setdefault(r["t"], []).append(r)
            for rows_at in by_time.values():
                # The leader publishes wal_last_seq; the standby's
                # applied_seq is what it has replayed.
                leader = [r for r in rows_at if r.get("simple_ha_wal_last_seq")]
                standby = [
                    r
                    for r in rows_at
                    if not r.get("simple_ha_wal_last_seq")
                    and r.get("simple_ha_applied_seq") is not None
                ]
                if leader and standby:
                    lags.append(
                        leader[0]["simple_ha_wal_last_seq"]
                        - standby[0]["simple_ha_applied_seq"]
                    )
        out["lag_entries_peak"] = max(lags) if lags else None
        for m in self.masters:
            rows = self.sampler.window(m.name, t0, t1) if self.sampler else []
            if not rows:
                continue
            first, last = start_metrics.get(m.name, rows[0]), rows[-1]

            def delta(key):
                if key in last and key in first:
                    return last[key] - first[key]
                return None

            def peak(key):
                values = [r[key] for r in rows if key in r]
                return max(values) if values else None

            rates = []
            for a, b in zip(rows, rows[1:]):
                if "simple_ha_wal_last_seq" in a and "simple_ha_wal_last_seq" in b:
                    dt = b["t"] - a["t"]
                    if dt > 0:
                        rates.append(
                            (b["simple_ha_wal_last_seq"] - a["simple_ha_wal_last_seq"])
                            / dt
                        )
            applied = []
            for a, b in zip(rows, rows[1:]):
                if "simple_ha_applied_seq" in a and "simple_ha_applied_seq" in b:
                    dt = b["t"] - a["t"]
                    if dt > 0:
                        applied.append(
                            (b["simple_ha_applied_seq"] - a["simple_ha_applied_seq"])
                            / dt
                        )
            stats0 = start_stats.get(m.name, {})
            out[m.name] = {
                "key_count": [
                    first.get("master_key_count"),
                    last.get("master_key_count"),
                ],
                "wal_entries": delta("simple_ha_wal_last_seq"),
                "wal_rate_peak_per_s": round(max(rates)) if rates else None,
                "applied_rate_peak_per_s": round(max(applied)) if applied else None,
                "replication_lag_peak": peak("simple_ha_replication_lag_entries"),
                "ring_overruns": delta("simple_ha_ring_overruns_total"),
                "resyncs": delta("simple_ha_resyncs_total"),
                "checkpoint_syncs": delta("simple_ha_checkpoint_syncs_total"),
                "keyed_pending_peak": peak("master_keyed_requests_pending"),
                "keyed_refused": delta("master_keyed_requests_refused_total"),
                "rss_mb": [stats0.get("vmrss_mb"), last.get("vmrss_mb")],
                "rss_peak_mb": peak("vmrss_mb"),
                "hwm_mb": last.get("vmhwm_mb"),
                "cpu_s": round(last["cpu_s"] - stats0["cpu_s"], 1)
                if "cpu_s" in last and "cpu_s" in stats0
                else None,
                "usage": round(
                    last.get("master_allocated_bytes", 0)
                    / last["master_total_capacity_bytes"],
                    4,
                )
                if last.get("master_total_capacity_bytes")
                else None,
            }
        return out

    def save(self):
        with open(os.path.join(self.work, "report.json"), "w") as f:
            json.dump(self.report, f, indent=1)

    # ---- phases ----

    def phase_idle(self, _offsets):
        time.sleep(self.args.idle_seconds)
        return {"usage": round(self.usage(), 4)}

    def phase_mem_evict(self, offsets):
        leader = self.leader()
        offset = offsets[leader.name][1]
        before = self.usage()
        pushed = self.push_usage(self.args.high_watermark + 0.02)
        results = self.wait_evict_result(leader, offset)
        time.sleep(2)
        return {
            "usage_before": round(before, 4),
            "pushed": pushed,
            "evict_results": results,
            "usage_after": round(self.usage(), 4),
        }

    def phase_disk_evict(self, offsets):
        count = min(self.args.big_evict_keys, self.disk_keys // 4)
        out = {"keys": count}
        # Alone.
        out["alone"] = self.drivers[0].ok(
            "evict_disk %s 0 %d" % (self.disk_prefix(0), count)
        )
        # During a memory eviction task.
        leader = self.leader()
        offset = leader.log_size()
        pusher = threading.Thread(
            target=lambda: self.push_usage(
                self.args.high_watermark + 0.02, exclude=[self.drivers[1]]
            )
        )
        pusher.start()
        triggered = wait_until(
            lambda: "[EVICT-TRIGGER]" in leader.read_log(offset), 600, 0.05
        )
        out["during_mem_evict_trigger_seen"] = bool(triggered)
        out["during_mem_evict"] = self.drivers[1].ok(
            "evict_disk %s 0 %d" % (self.disk_prefix(1), count)
        )
        pusher.join()
        out["mem_evict_results"] = self.wait_evict_result(leader, offset)
        # Four at once (the clients' SSDs fill at about the same rate).
        out["four_at_once"] = self.parallel(
            self.drivers[5:9],
            lambda d: d.ok(
                "evict_disk %s 0 %d" % (self.disk_prefix(self.drivers.index(d)), count)
            ),
        )
        out["log_done"] = [
            kv(m)
            for _t, m in glog_lines(leader.read_log(offsets[leader.name][1]))
            if "BatchEvictDiskReplica done" in m or "refused unstarted" in m
        ][-8:]
        return out

    def wait_cleanup(self, master, offset, client_id, timeout):
        """Waits until the master expired `client_id` and cleaned up after
        it. This release logs a commit line with cleanup_ms per target and
        publishes master_unmount_cleanup_targets; 0b27592d cleans up
        synchronously and logs unmount_expired_mem_segment when done."""

        def lines():
            found = {"expired": None, "commits": [], "old_style_done": None}
            for t, m in glog_lines(master.read_log(offset)):
                if client_id not in m:
                    continue
                if "action=client_expired" in m:
                    found["expired"] = t
                elif "cleanup_ms=" in m:
                    values = kv(m)
                    values["at"] = t
                    found["commits"].append(values)
                elif "action=unmount_expired_mem_segment" in m:
                    found["old_style_done"] = t
            return found

        def done():
            found = lines()
            if not found["expired"]:
                return None
            targets = master.metrics().get("master_unmount_cleanup_targets")
            if targets is None:  # a release without the asynchronous cleanup
                return found if found["old_style_done"] else None
            return found if found["commits"] and targets == 0 else None

        return wait_until(done, timeout, 2.0) or lines()

    def phase_restart_rescan(self, offsets):
        victim = self.drivers[2]
        info = victim.ok("info")
        leader = self.leader()
        offset = offsets[leader.name][1]
        wal0 = leader.metrics().get("simple_ha_wal_last_seq", 0)
        killed = now()
        victim.kill()
        restarted = self.new_driver("02b", 30)
        restarted.ok("wait_serving 60000")
        restarted.ok("mount_disk")
        t = now()
        reply = restarted.ok(
            "register_disk %s %d 20000 10" % (self.disk_prefix(2), self.disk_keys)
        )
        rescan_s = round(now() - t, 1)
        wal1 = leader.metrics().get("simple_ha_wal_last_seq", 0)
        sample = restarted.ok("count_keys 30000 %s 20000" % self.disk_prefix(2))
        self.drivers[2] = restarted
        out = {
            "old_client_id": info["client_id"],
            "rescan_s": rescan_s,
            "rescan_reply": reply,
            "wal_entries_of_rescan": wal1 - wal0,
            "first_20000_keys": sample,
        }
        log("rescan done in %.0f s; waiting for the old id to expire" % rescan_s)
        found = self.wait_cleanup(
            leader, offset, info["client_id"], self.args.client_ttl + 1800
        )
        out["expired_after_kill_s"] = (
            round(found["expired"] - killed, 1) if found["expired"] else None
        )
        out["cleanup_commits"] = found["commits"]
        out["old_style_done_after_expiry_s"] = (
            round(found["old_style_done"] - found["expired"], 1)
            if found.get("old_style_done") and found["expired"]
            else None
        )
        # After the old id's cleanup: the keys must still be there, held by
        # the new id (a master without P0-A lost them here).
        out["first_20000_keys_after_expiry"] = restarted.ok(
            "count_keys 30000 %s 20000" % self.disk_prefix(2)
        )
        out["wal_entries_total"] = (
            leader.metrics().get("simple_ha_wal_last_seq", 0) - wal0
        )
        out["synced_after_s"] = self.wait_synced(600)
        return out

    def phase_restart_reuse(self, offsets):
        victim = self.drivers[3]
        info = victim.ok("info")
        leader = self.leader()
        offset = offsets[leader.name][1]
        wal0 = leader.metrics().get("simple_ha_wal_last_seq", 0)
        victim.kill()
        start = now()
        restarted = self.new_driver(
            "03b", 31, {"MC_DRIVER_CLIENT_ID": info["client_id"]}
        )
        self.drivers[3] = restarted
        restarted.ok("wait_serving 60000")
        mounted_s = round(now() - start, 3)
        attempts = []
        backoff = 1.0
        done = False
        for attempt in range(1, 7):
            reply = restarted.cmd("unmount_segment_id %s" % info["segment_id"])
            attempts.append({"at_s": round(now() - start, 1), "reply": reply[:80]})
            if reply.startswith("OK") or any(
                code in reply
                for code in ("SEGMENT_NOT_FOUND", "UNAVAILABLE_IN_CURRENT_STATUS")
            ):
                done = True
                break
            if attempt < 6:
                time.sleep(backoff)
                backoff = min(backoff * 2, 16.0)
        ready_s = round(now() - start, 3)
        unmount = {"done": done, "attempts": attempts}
        sample = restarted.ok("count_keys 30000 %s 20000" % self.disk_prefix(3))

        def committed():
            for t, m in glog_lines(leader.read_log(offset)):
                if "segment_name=seg-03" in m and "cleanup_ms=" in m:
                    values = kv(m)
                    values["at_s"] = round(t - start, 1)
                    return values
            return None

        if leader.metrics().get("master_unmount_cleanup_targets") is None:
            commit = {"synchronous": True}
        else:
            commit = wait_until(committed, 1800, 1.0)
        return {
            "client_id": info["client_id"],
            "restart_to_mounted_s": mounted_s,
            "restart_to_old_segment_unmounted_s": ready_s,
            "unmount_rpc": unmount,
            "first_20000_keys": sample,
            "old_segment_cleanup": commit,
            "wal_entries": leader.metrics().get("simple_ha_wal_last_seq", 0) - wal0,
            "synced_after_s": self.wait_synced(600),
        }

    def phase_expiry(self, offsets):
        victim = self.drivers[4]
        info = victim.ok("info")
        other = self.drivers[5]
        other_info = other.ok("info")
        leader = self.leader()
        offset = offsets[leader.name][1]
        wal0 = leader.metrics().get("simple_ha_wal_last_seq", 0)
        keys0 = leader.metrics().get("master_key_count")
        killed = now()
        victim.kill()

        def expired():
            for _t, m in glog_lines(leader.read_log(offset)):
                if info["client_id"] in m and "action=client_expired" in m:
                    return True
            return None

        wait_until(expired, self.args.client_ttl + 600, 0.5)
        # Another client restarts as the cleanup begins and registers its
        # disk again under a new id.
        overlap = {}
        other.kill()
        restarted = self.new_driver("05b", 32)
        restarted.ok("wait_serving 60000")
        restarted.ok("mount_disk")
        t = now()
        overlap["rescan_reply"] = restarted.ok(
            "register_disk %s %d 20000 10" % (self.disk_prefix(5), self.disk_keys)
        )
        overlap["rescan_s"] = round(now() - t, 1)
        overlap["cleanup_targets_when_rescan_ended"] = leader.metrics().get(
            "master_unmount_cleanup_targets"
        )
        self.drivers[5] = restarted
        found = self.wait_cleanup(
            leader, offset, info["client_id"], self.args.client_ttl + 3600
        )
        sample = self.drivers[0].ok("count_keys 30000 %s 20000" % self.disk_prefix(4))
        self.drivers.pop(4)
        return {
            "client_id": info["client_id"],
            "expired_after_kill_s": round(found["expired"] - killed, 1)
            if found["expired"]
            else None,
            "cleanup_commits": found["commits"],
            "old_style_done_after_expiry_s": round(
                found["old_style_done"] - found["expired"], 1
            )
            if found.get("old_style_done") and found["expired"]
            else None,
            "rescan_during_cleanup": overlap,
            "other_old_client_id": other_info["client_id"],
            "key_count": [keys0, leader.metrics().get("master_key_count")],
            "victim_first_20000_keys": sample,
            "wal_entries": leader.metrics().get("simple_ha_wal_last_seq", 0) - wal0,
            "synced_after_s": self.wait_synced(1200),
        }

    def phase_failover(self, _offsets):
        old = self.leader()
        new = self.standby()
        synced = self.wait_synced(600)
        before = old.metrics()
        fault = now()
        old.kill()
        promoted = wait_until(new.ready, 300, 0.05)
        promote_s = round(now() - fault, 2) if promoted else None
        self.attach_bpf(new)
        time.sleep(5)
        after = new.metrics()
        remounted = wait_until(
            lambda: all(
                "OK" in d.cmd("wait_serving 1000") for d in self.drivers if d.alive()
            ),
            300,
            1.0,
        )
        remounted_s = round(now() - fault, 2) if remounted else None
        offset = new.log_size()
        # The first memory eviction after the promotion: it must stop at
        # the low watermark, not evict every object not read since.
        time.sleep(self.args.lease_floor_wait)
        pushed = self.push_usage(self.args.high_watermark + 0.02)
        results = self.wait_evict_result(new, offset)
        return {
            "standby_synced_before_s": synced,
            "key_count_before": before.get("master_key_count"),
            "key_count_after": after.get("master_key_count"),
            "promotion_s": promote_s,
            "promotion_metrics": {
                k: v
                for k, v in after.items()
                if k.startswith("simple_ha_promotion_last")
            },
            "drivers_serving": bool(remounted),
            "drivers_serving_after_s": remounted_s,
            "first_evict_pushed": pushed,
            "first_evict_results": results,
            "usage_after": round(self.usage(), 4),
        }

    def phase_checkpoint(self, _offsets):
        restarted = next(m for m in self.masters if not m.alive())
        leader = self.leader()
        leader_offset = leader.log_size()
        writer = self.drivers[0]
        writer.ok("bulk_writer_start %s 50 50" % self.mem_prefix(0, "w"))
        start = now()
        restarted.start()
        pusher = threading.Thread(
            target=lambda: self.push_usage(
                self.args.high_watermark + 0.02, exclude=[writer]
            )
        )
        pusher.start()

        def synced():
            m = restarted.metrics()
            return (
                m.get("simple_ha_checkpoint_syncs_total", 0) >= 1
                and m.get("simple_ha_merge_complete") == 1
                and m.get("simple_ha_wal_caught_up") == 1
            )

        ok = wait_until(synced, 3600, 1.0)
        full_sync_s = round(now() - start, 1) if ok else None
        pusher.join()
        written = writer.ok("bulk_writer_stop")
        evictions = self.evict_results(leader, leader_offset)
        m = restarted.metrics()
        events = {}
        for t, message in glog_lines(restarted.read_log(0)):
            for needle in ("checkpoint merge started", "checkpoint sync completed"):
                if needle in message and needle not in events:
                    events[needle] = round(t - start, 1)
        return {
            "full_sync_s": full_sync_s,
            "events_s": events,
            "writer": written,
            "checkpoint_last_duration_ms": m.get(
                "simple_ha_checkpoint_last_duration_ms"
            ),
            "checkpoint_last_bytes": m.get("simple_ha_checkpoint_last_bytes"),
            "checkpoint_objects_total": m.get("simple_ha_checkpoint_objects_total"),
            "resyncs": m.get("simple_ha_resyncs_total"),
            "ring_overruns": m.get("simple_ha_ring_overruns_total"),
            "standby_stats": restarted.proc_stats(),
            "leader_evictions_during_sync": evictions,
        }

    # ---- driver ----

    def execute(self):
        self.start_cluster()
        phases = self.args.phases.split(",")
        # load creates the drivers; probes need the probe driver, so load
        # runs its probes from a second driver started first.
        if "load" in phases:
            self.probe_driver = self.new_driver("probe", 90)
            self.probe_driver.ok("wait_serving 60000")
            self.probe_driver.ok("mount_disk")
            self.phase("load", self.phase_load)
        for name in phases:
            if name == "load":
                continue
            self.phase(name, getattr(self, "phase_" + name))

    def phase_load(self, offsets):
        n = self.args.drivers
        self.drivers = self.parallel(
            list(range(n)), lambda i: self.new_driver("%02d" % i, i)
        )
        for d in self.drivers:
            d.ok("wait_serving 60000")
            d.ok("mount_disk")
        mem = self.parallel(
            self.drivers,
            lambda d: d.ok(
                "bulk_put %s %d 1000 %d"
                % (
                    self.mem_prefix(self.drivers.index(d)),
                    self.mem_keys,
                    self.args.put_pause_ms,
                )
            ),
        )
        log("memory objects written: %s" % mem[0])
        offload_idle = self.parallel(
            self.drivers, lambda d: d.ok("offload_idle 600000")
        )
        offload = [d.ok("offload_stats") for d in self.drivers]
        t = now()
        disk = self.parallel(
            self.drivers,
            lambda d: d.ok(
                "register_disk %s %d 20000 10"
                % (self.disk_prefix(self.drivers.index(d)), self.disk_keys)
            ),
        )
        register_s = round(now() - t, 1)
        log("disk keys registered in %.0f s; waiting for the standby" % register_s)
        caught_up_s = self.wait_synced()
        return {
            "memory_put_ms_max": max(r["ms"] for r in mem),
            "offload_idle_after_ms_max": max(r["after_ms"] for r in offload_idle),
            "offloaded_keys": sum(o["ok"] for o in offload),
            "offload_failed_keys": sum(o["failed"] for o in offload),
            "register_s": register_s,
            "register_keys": self.disk_keys * n,
            "register_keys_per_s": round(self.disk_keys * n / register_s),
            "register_batch_ms_worst_driver": {
                k: max(r[k] for r in disk)
                for k in (
                    "batch_p50_ms",
                    "batch_p90_ms",
                    "batch_p99_ms",
                    "batch_max_ms",
                )
            },
            "register_failed": sum(r["failed"] for r in disk),
            "first_errors": sorted({r.get("first_error") for r in disk} - {None}),
            "standby_caught_up_after_s": caught_up_s,
            "usage": round(self.usage(), 4),
        }

    def shutdown(self):
        for b in self.bpfs:
            b.stop()
        if self.sampler:
            self.sampler.stop_event.set()
        for d in self.drivers + ([self.probe_driver] if self.probe_driver else []):
            try:
                d.kill()
            except Exception:
                pass
        for m in self.masters:
            m.kill()
        self.etcd.stop()
        self.save()


def main():
    parser = argparse.ArgumentParser(
        description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter
    )
    parser.add_argument("--build", required=True)
    parser.add_argument("--master-bin", help="default: the build's mooncake_master")
    parser.add_argument("--etcd-bin", default="etcd")
    parser.add_argument("--work-dir", required=True)
    parser.add_argument("--drivers", type=int, default=12)
    parser.add_argument("--disk-keys", type=int, default=13_300_000)
    parser.add_argument("--segment-gb", type=float, default=256)
    parser.add_argument("--value-kb", type=int, default=256)
    parser.add_argument(
        "--mem-fill", type=float, default=0.76, help="memory usage after the load"
    )
    parser.add_argument("--high-watermark", type=float, default=0.8)
    parser.add_argument(
        "--offload-ms",
        type=int,
        default=1000,
        help="the drivers' offload heartbeat interval (an SSD store: 10 s)",
    )
    parser.add_argument(
        "--put-pause-ms",
        type=int,
        default=20,
        help="pause between two 1000-object put batches of a driver",
    )
    parser.add_argument("--client-ttl", type=int, default=300)
    parser.add_argument("--big-evict-keys", type=int, default=500_000)
    parser.add_argument("--ping-probes", type=int, default=32)
    parser.add_argument(
        "--load-threads",
        type=int,
        default=16,
        help="background GetReplicaList loops (an RPC load), percentiles only",
    )
    parser.add_argument("--load-interval-ms", type=int, default=1)
    parser.add_argument(
        "--min-available-gb",
        type=float,
        default=12,
        help="kill the masters when the host has less memory available",
    )
    parser.add_argument("--idle-seconds", type=int, default=60)
    parser.add_argument("--lease-floor-wait", type=int, default=15)
    parser.add_argument(
        "--numa", default="0,1/2,3", help="cpu nodes of master a / b ('' for none)"
    )
    parser.add_argument("--no-bpf", action="store_true")
    parser.add_argument(
        "--phases",
        default="load,idle,mem_evict,disk_evict,restart_rescan,restart_reuse,"
        "expiry,failover,checkpoint",
    )
    parser.add_argument(
        "--master-flag",
        action="append",
        dest="master_flags",
        default=None,
        help="extra master flag (default: the production set)",
    )
    args = parser.parse_args()
    if args.master_flags is None:
        args.master_flags = [
            "--rpc_thread_num=32",
            "--simple_ha_wal_slots=31457280",
            "--eviction_high_watermark_ratio=%g" % args.high_watermark,
            "--eviction_ratio=0.1",
            "--allocation_strategy=local_first",
            "--enable_offload=true",
        ]
    run = Run(args)

    def on_signal(signum, _frame):
        raise KeyboardInterrupt("signal %d" % signum)

    signal.signal(signal.SIGTERM, on_signal)
    try:
        run.execute()
    finally:
        run.shutdown()
    log("report: %s" % os.path.join(run.work, "report.json"))


if __name__ == "__main__":
    main()
