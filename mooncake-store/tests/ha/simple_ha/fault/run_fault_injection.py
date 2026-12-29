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

"""Simple HA process-level fault injection and failover budget (M7, manual).

Not part of ctest. Each scenario starts two masters with an existing-HA
configuration (--enable_ha, which runs Simple HA by default) on a local etcd;
they find each other through their presence keys. It routes each master's
etcd traffic and the replication traffic between the masters through TCP
proxies (each master publishes the proxy in front of its replication port)
so partitions can be injected without root, and runs a client
(simple_ha_fault_driver) that writes and verifies keys
while masters are killed, frozen, partitioned or restarted. The
store_client_freeze scenario runs a real store client
(simple_ha_store_client_driver) instead, with its default RPC timeouts.

Every scenario checks, as far as the design promises it:
  * no acknowledged write is lost, or only writes in the documented window
    (the unreplicated tail before a crash, writes during a partition before a
    fail-open);
  * the two masters never accept writes in overlapping terms (the ack log of
    the client, including direct probe writes to the old leader, changes
    node at most once per expected failover);
  * failover timings against design note 05.

usage: python3 -I run_fault_injection.py --build-dir BUILD
           [--scenario NAME ...] [--budget-repeats N] [--report FILE]
           [--master-binary-a PATH] [--master-binary-b PATH]
           [--first-leader a|b]

--master-binary-a / -b run node a / b from another mooncake_master, such as
the release in production, for a mixed-version pair (the client drivers
still come from --build-dir), and --first-leader picks which node leads
first. disk_expiry_failover is meant for such a pair: each node leads once,
so the records cross both ways.
"""

import argparse
import datetime
import json
import os
import random
import re
import shutil
import signal
import socket
import statistics
import struct
import subprocess
import sys
import threading
import time
import traceback
import urllib.request

# MC_FAULT_ETCD_PORT runs against an etcd on another port, e.g. on a host
# whose 2379 belongs to something else.
ETCD_PORT = int(os.environ.get("MC_FAULT_ETCD_PORT", "2379"))
ETCD_ENDPOINT = "http://127.0.0.1:%d" % ETCD_PORT
# MC_FAULT_OOM_SCORE_ADJ (e.g. 1000) makes the masters and drivers the
# first processes the kernel kills when the host runs out of memory, so a
# scale run cannot push out the host's other workloads.
OOM_SCORE_ADJ = os.environ.get("MC_FAULT_OOM_SCORE_ADJ")


def protect_host(pid):
    if OOM_SCORE_ADJ is None:
        return
    with open("/proc/%d/oom_score_adj" % pid, "w") as f:
        f.write(OOM_SCORE_ADJ)


# Failover timing parameters (design note 05).
LEASE_TTL_MS = 4000
KEEPALIVE_MS = 1000
SERVE_DEADLINE_MS = 3100
PULL_INTERVAL_MS = 1000
# Budgets: crash -> detection 4.7s worst case (the lease TTL, etcd's 0.5s
# check for expired leases, watch and campaign), detection -> ready 0.5s,
# ready -> routed 1s.
SERVER_BUDGET_S = 4.7 + 0.5
PROMOTION_BUDGET_S = 0.5
CLIENT_BUDGET_S = SERVER_BUDGET_S + 1.0
# Writes the standby may not have pulled yet: one pull interval plus margin.
TAIL_WINDOW_MS = PULL_INTERVAL_MS + 300
# Objects of the scale scenarios (--scale-objects); the default fills the
# default ring (1,048,576 entries) with one SET per object.
SCALE_OBJECTS = 1000000
BULK_BATCH = 1000
WRITE_INTERVAL_MS = 20
# The steps before a fault take a nearly fixed time from the election, so
# without a random delay every run would hit the lease at the same phase and
# repeat one failover time. The delay spans the etcd client's keepalive cycle
# (TTL/3 rounded up to its 500ms send loop: 1.5s) and the lease refresh
# (KEEPALIVE_MS).
FAULT_JITTER_S = 3.0
# store_client_freeze: the store client's ping timeout. A client built before
# d8fa425a pings with the 30s RPC timeout; later clients default to 5s
# (MC_PING_RPC_TIMEOUT_MS), shorter than the master's client TTL (10s here),
# which would leave the new leader's wait for a stalled client untested. The
# scenario sets the 30s of an older client, still in production.
STORE_PING_TIMEOUT_S = 30
# The leader stays frozen past the ping timeout, so the heartbeat ping to the
# frozen leader times out.
STORE_FREEZE_S = STORE_PING_TIMEOUT_S + 10
STORE_OBJECTS = 200
# scan_overrun: the leader's replication link while the writes churn the ring.
SCAN_OVERRUN_LINK_BYTES_PER_S = 16 << 20
# Presence lease TTL, max(1s, min(4s, T/2)): a master campaigns only once its
# own presence key has existed this long.
PRESENCE_TTL_S = max(1.0, min(4.0, LEASE_TTL_MS / 2000))
# The default simple_ha_presence_max_wait_ms, well below the 30s after which
# the wait for a live but unreachable peer is reported as probe stuck
# (presence_cap, resign_no_leader; probe_stuck sets it to 0).
PRESENCE_CAP_MS = 5000


# --------------------------------------------------------------------------
# Utilities


def now():
    return time.time()


def wait_until(predicate, timeout, interval=0.05):
    """Returns the first truthy value of predicate(), or None on timeout."""
    deadline = time.monotonic() + timeout
    while True:
        value = predicate()
        if value:
            return value
        if time.monotonic() >= deadline:
            return None
        time.sleep(interval)


_handed_out_ports = set()


def free_port():
    """A port free now and not handed out before in this run. The kernel can
    give a just-released ephemeral port to the next bind, so without the set
    two masters could be given the same port."""
    while True:
        with socket.socket() as sock:
            sock.bind(("127.0.0.1", 0))
            port = sock.getsockname()[1]
        if port not in _handed_out_ports:
            _handed_out_ports.add(port)
            return port


def parse_reply(line):
    """'OK a=1 b=x' -> {'a': '1', 'b': 'x'}."""
    fields = {}
    for token in line.split()[1:]:
        if "=" in token:
            key, value = token.split("=", 1)
            fields[key] = value
    return fields


GLOG_LINE = re.compile(
    r"^[IWEF](\d{4}|\d{8}) (\d{2}:\d{2}:\d{2}\.\d{6})\s+\d+ [^\]]+\] (.*)$"
)


def glog_time(date, clock):
    # glog before 0.6 (Ubuntu 22.04's 0.4) writes MMDD, without the year.
    if len(date) == 4:
        date = time.strftime("%Y") + date
    return datetime.datetime.strptime(
        date + " " + clock, "%Y%m%d %H:%M:%S.%f"
    ).timestamp()


def glog_events(paths, needle, since=0.0):
    """(unix_time, message) of the glog lines in paths containing needle."""
    events = []
    for path in paths:
        try:
            with open(path, errors="replace") as log:
                for line in log:
                    if needle not in line:
                        continue
                    match = GLOG_LINE.match(line.rstrip("\n"))
                    if not match:
                        continue
                    stamp = glog_time(match.group(1), match.group(2))
                    if stamp >= since:
                        events.append((stamp, match.group(3)))
        except OSError:
            pass
    return events


def etcdctl(*args):
    env = dict(os.environ, ETCDCTL_API="3")
    return subprocess.run(
        ["etcdctl", "--endpoints", ETCD_ENDPOINT, *args],
        env=env,
        capture_output=True,
        text=True,
        timeout=10,
    )


# --------------------------------------------------------------------------
# TCP proxy with injectable faults


class Proxy:
    """Forwards 127.0.0.1:<port> to 127.0.0.1:<target_port>.

    Modes: "pass" forwards; "blackhole" stops relaying in both directions
    and holds new connections without forwarding (a partition that drops
    packets: peers see timeouts); "reject" resets every connection (peers
    see connection refused / reset). Back to "pass", relaying resumes on the
    held connections.

    set_rate() limits the bytes relayed per second, both directions and all
    connections together (None: no limit), like a slower link to a peer in
    another data center.
    """

    def __init__(self, name, target_port):
        self.name = name
        self.target_port = target_port
        self.mode = "pass"
        self._flowing = threading.Event()
        self._flowing.set()
        self._lock = threading.Lock()
        self._pairs = set()
        self._held = []
        self._closed = False
        self._rate = None
        # End of the time the bytes relayed so far take at the rate.
        self._paced_until = 0.0
        self._listener = socket.socket()
        self._listener.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
        self._listener.bind(("127.0.0.1", 0))
        self._listener.listen(128)
        self.port = self._listener.getsockname()[1]
        threading.Thread(target=self._accept_loop, daemon=True).start()

    @staticmethod
    def _reset(sock):
        try:
            sock.setsockopt(
                socket.SOL_SOCKET, socket.SO_LINGER, struct.pack("ii", 1, 0)
            )
            sock.close()
        except OSError:
            pass

    def set_mode(self, mode):
        assert mode in ("pass", "blackhole", "reject")
        with self._lock:
            self.mode = mode
            if mode == "blackhole":
                self._flowing.clear()
                return
            self._flowing.set()
            held, self._held = self._held, []
            pairs = list(self._pairs) if mode == "reject" else []
        for sock in held:
            self._reset(sock)
        for pair in pairs:
            self._close_pair(pair, reset=True)

    def set_rate(self, bytes_per_s):
        with self._lock:
            self._rate = bytes_per_s
            self._paced_until = time.monotonic()

    def _pace(self, size):
        with self._lock:
            if not self._rate:
                return
            start = max(self._paced_until, time.monotonic())
            self._paced_until = start + size / self._rate
            until = self._paced_until
        delay = until - time.monotonic()
        if delay > 0:
            time.sleep(delay)

    def close(self):
        self._closed = True
        self._flowing.set()
        try:
            self._listener.close()
        except OSError:
            pass
        with self._lock:
            pairs = list(self._pairs)
            held, self._held = self._held, []
        for sock in held:
            self._reset(sock)
        for pair in pairs:
            self._close_pair(pair, reset=True)

    def _accept_loop(self):
        while not self._closed:
            try:
                client, _ = self._listener.accept()
            except OSError:
                return
            with self._lock:
                mode = self.mode
                if mode == "blackhole":
                    self._held.append(client)
                    continue
            if mode == "reject":
                self._reset(client)
                continue
            try:
                upstream = socket.create_connection(
                    ("127.0.0.1", self.target_port), timeout=2
                )
                upstream.settimeout(None)
            except OSError:
                self._reset(client)
                continue
            pair = (client, upstream)
            with self._lock:
                self._pairs.add(pair)
            for src, dst in ((client, upstream), (upstream, client)):
                threading.Thread(
                    target=self._pump, args=(src, dst, pair), daemon=True
                ).start()

    def _pump(self, src, dst, pair):
        try:
            while True:
                self._flowing.wait()
                data = src.recv(65536)
                if not data:
                    break
                self._pace(len(data))
                self._flowing.wait()
                dst.sendall(data)
        except OSError:
            pass
        finally:
            self._close_pair(pair)

    def _close_pair(self, pair, reset=False):
        with self._lock:
            if pair not in self._pairs:
                return
            self._pairs.discard(pair)
        for sock in pair:
            # close() does not wake the other pump thread blocked in recv()
            # on this socket, and the kernel closes the connection only once
            # that recv() returns: a peer waiting for an answer, like a held
            # WAL pull, would not see the other master crash.
            try:
                sock.shutdown(socket.SHUT_RD)
            except OSError:
                pass
            if reset:
                self._reset(sock)
            else:
                try:
                    sock.close()
                except OSError:
                    pass


# --------------------------------------------------------------------------
# Masters


class Master:
    def __init__(self, cluster, index):
        self.cluster = cluster
        self.index = index
        self.name = "abcdefgh"[index]
        self.rpc_port = free_port()
        self.replication_port = free_port()
        self.metrics_port = free_port()
        self.proc = None
        self.generation = 0
        self.log_path = None
        self.log_paths = []

    @property
    def address(self):
        return "127.0.0.1:%d" % self.rpc_port

    def args(self):
        etcd = "http://127.0.0.1:%d" % self.cluster.etcd_proxies[self.index].port
        # An existing-HA configuration: enable_ha runs Simple HA by default,
        # and the masters find each other through their presence keys. Each
        # publishes the proxy in front of its replication port, so the peer
        # connects through it.
        args = [
            self.cluster.harness.master_binaries[self.index],
            "--rpc_port=%d" % self.rpc_port,
            "--rpc_address=127.0.0.1",
            "--metrics_port=%d" % self.metrics_port,
            "--enable_ha=true",
            "--simple_ha_replication_port=%d" % self.replication_port,
            "--simple_ha_replication_address=127.0.0.1:%d"
            % self.cluster.replication_proxies[self.index].port,
            "--simple_ha_lease_ttl_ms=%d" % LEASE_TTL_MS,
            "--simple_ha_keepalive_interval_ms=%d" % KEEPALIVE_MS,
            "--simple_ha_serve_deadline_ms=%d" % SERVE_DEADLINE_MS,
            "--simple_ha_pull_interval_ms=%d" % PULL_INTERVAL_MS,
            "--ha_backend_type=etcd",
            "--ha_backend_connstring=" + etcd,
            "--etcd_endpoints=" + etcd,
            "--cluster_id=" + self.cluster.cluster_id,
            "--default_kv_lease_ttl=10000",
            "--client_ttl=10",
            "--logtostderr",
        ]
        for flag in self.cluster.extra_flags:
            match = re.match(r"^--?([^=]+)", flag)
            if (
                match
                and match.group(1) in OPTIONAL_MASTER_FLAGS
                and not self.cluster.harness.master_supports_flag(
                    self.index, match.group(1)
                )
            ):
                continue
            args.append(flag)
        return args

    def start(self):
        self.generation += 1
        self.log_path = os.path.join(
            self.cluster.log_dir, "master_%s.%d.log" % (self.name, self.generation)
        )
        self.log_paths.append(self.log_path)
        log = open(self.log_path, "w")
        self.proc = subprocess.Popen(
            self.args(), stdout=log, stderr=subprocess.STDOUT, start_new_session=True
        )
        log.close()
        protect_host(self.proc.pid)

    def alive(self):
        return self.proc is not None and self.proc.poll() is None

    def kill(self):
        if self.alive():
            os.kill(self.proc.pid, signal.SIGCONT)
            os.kill(self.proc.pid, signal.SIGKILL)
            self.proc.wait(timeout=10)

    def freeze(self):
        os.kill(self.proc.pid, signal.SIGSTOP)

    def thaw(self):
        os.kill(self.proc.pid, signal.SIGCONT)

    def _get(self, path, timeout):
        try:
            with urllib.request.urlopen(
                "http://127.0.0.1:%d%s" % (self.metrics_port, path), timeout=timeout
            ) as resp:
                return resp.read().decode()
        except Exception:
            return None

    def health(self, timeout=0.3):
        text = self._get("/health", timeout)
        try:
            return json.loads(text) if text else None
        except ValueError:
            return None

    def ready(self):
        health = self.health()
        return bool(health and health.get("service_ready"))

    def metrics(self, timeout=1.0):
        text = self._get("/metrics", timeout) or ""
        values = {}
        for line in text.splitlines():
            if not line.startswith(("simple_ha_", "master_key_count ")):
                continue
            parts = line.split()
            if len(parts) == 2:
                values[parts[0]] = float(parts[1])
        return values

    def metric(self, name, default=None):
        return self.metrics().get(name, default)

    def memory_mb(self):
        """Resident and peak resident memory of the process, in MiB."""
        values = {}
        try:
            with open("/proc/%d/status" % self.proc.pid) as status:
                for line in status:
                    if line.startswith(("VmRSS:", "VmHWM:")):
                        name, kib, _unit = line.split()
                        values[name.rstrip(":")] = round(int(kib) / 1024)
        except OSError:
            pass
        return values

    def log_events(self, needle, since=0.0, all_generations=False):
        """(unix_time, message) of log lines containing needle."""
        paths = self.log_paths if all_generations else [self.log_path]
        return glog_events(paths, needle, since)

    def first_event(self, needle, since=0.0):
        events = self.log_events(needle, since)
        return events[0][0] if events else None


class Cluster:
    def __init__(self, harness, name, extra_flags=()):
        self.harness = harness
        self.name = name
        self.cluster_id = "simple_ha_fault_%d_%s" % (os.getpid(), name)
        self.extra_flags = extra_flags
        self.log_dir = os.path.join(harness.log_dir, name)
        os.makedirs(self.log_dir, exist_ok=True)
        self.masters = [Master(self, 0), Master(self, 1)]
        self.etcd_proxies = [Proxy("etcd-%s" % m.name, ETCD_PORT) for m in self.masters]
        # replication_proxies[i] carries the peer's traffic to node i.
        self.replication_proxies = [
            Proxy("repl-%s" % m.name, m.replication_port) for m in self.masters
        ]

    def start(self):
        first = self.harness.first_leader
        if first is None:
            for master in self.masters:
                master.start()
        else:
            # That node leads: it starts alone and serves before its peer
            # starts (a mixed-version pair picks which version leads).
            self.masters[first].start()
            if wait_until(self.masters[first].ready, 20) is None:
                raise RuntimeError("node %s did not lead" % self.masters[first].name)
            self.masters[1 - first].start()
        if wait_until(self.leader_index_or_none, 20) is None:
            raise RuntimeError("no leader elected")
        standby = 1 - self.leader_index()
        if not wait_until(
            lambda: self.masters[standby].metric("simple_ha_checkpoint_syncs_total", 0)
            >= 1,
            20,
        ):
            raise RuntimeError("standby did not sync")
        return self.leader_index()

    def leader_index_or_none(self):
        # 1-based so that node 0 is truthy for wait_until.
        for master in self.masters:
            if master.alive() and master.ready():
                return master.index + 1
        return None

    def leader_index(self):
        value = self.leader_index_or_none()
        return None if value is None else value - 1

    def wait_synced(self, leader, min_last, timeout=15):
        """The standby applied the leader's whole WAL, which holds at least
        min_last entries. The gauges are published periodically (leader tick
        100ms, standby loop <= 400ms), so the condition must hold on two reads
        0.6s apart."""
        standby = self.masters[1 - leader]

        def synced():
            last = self.masters[leader].metric("simple_ha_wal_last_seq")
            applied = standby.metric("simple_ha_applied_seq")
            caught_up = standby.metric("simple_ha_wal_caught_up")
            return (
                last is not None
                and last >= min_last
                and applied == last
                and caught_up == 1
            )

        def stable():
            if not synced():
                return False
            time.sleep(0.6)
            return synced()

        return wait_until(stable, timeout, 0.1) is not None

    def set_replication(self, mode):
        for proxy in self.replication_proxies:
            proxy.set_mode(mode)

    def hold_presence(self, index):
        """Re-attaches node index's presence key, and the replication endpoint
        it holds, to a harness lease, so it outlives the process: the node
        looks alive in etcd."""
        address = self.masters[index].address
        key = "/simple_ha/%s/presence/%s" % (self.cluster_id, address)
        value = etcdctl("get", "--print-value-only", key).stdout.strip()
        if not value:
            raise RuntimeError("no presence key " + key)
        granted = etcdctl("lease", "grant", "300")
        lease = granted.stdout.split()[1]
        put = etcdctl("put", "--lease=" + lease, key, value)
        if put.returncode != 0:
            raise RuntimeError("presence put failed: " + put.stderr)
        return lease

    def release_presence(self, lease):
        etcdctl("lease", "revoke", lease)

    def stop(self):
        for master in self.masters:
            master.kill()
        for proxy in self.etcd_proxies + self.replication_proxies:
            proxy.close()
        etcdctl("del", "--prefix", "mooncake-store/%s/" % self.cluster_id)
        etcdctl("del", "--prefix", "/simple_ha/%s/" % self.cluster_id)


# --------------------------------------------------------------------------
# Client drivers


class LineProcess:
    """A client process that prints READY, then answers each stdin command
    line with one stdout line."""

    def __init__(self, args, env, log_path):
        self.log_path = log_path
        self._stderr = open(log_path, "w")
        self.proc = subprocess.Popen(
            args,
            stdin=subprocess.PIPE,
            stdout=subprocess.PIPE,
            stderr=self._stderr,
            text=True,
            bufsize=1,
            env=env,
        )
        protect_host(self.proc.pid)
        self._lines = []
        self._cv = threading.Condition()
        threading.Thread(target=self._read, daemon=True).start()
        if self._next(30) != "READY":
            raise RuntimeError("%s did not start" % os.path.basename(args[0]))

    def _read(self):
        for line in self.proc.stdout:
            with self._cv:
                self._lines.append(line.rstrip("\n"))
                self._cv.notify_all()

    def _next(self, timeout):
        with self._cv:
            if not self._cv.wait_for(lambda: self._lines, timeout):
                return None
            return self._lines.pop(0)

    def cmd(self, line, timeout=60):
        self.proc.stdin.write(line + "\n")
        self.proc.stdin.flush()
        reply = self._next(timeout)
        if reply is None:
            raise RuntimeError("driver timed out on: " + line)
        return reply

    def ok(self, line, timeout=60):
        reply = self.cmd(line, timeout)
        if not reply.startswith("OK"):
            raise RuntimeError("driver: %s -> %s" % (line, reply))
        return parse_reply(reply)

    def close(self):
        try:
            self.proc.stdin.write("quit\n")
            self.proc.stdin.flush()
            self.proc.wait(timeout=10)
        except Exception:
            self.proc.kill()
        self._stderr.close()


class Driver(LineProcess):
    """simple_ha_fault_driver: MasterClient calls to whichever node serves.
    A second driver passes its own segment (name, base, endpoint) in
    segment_args."""

    def __init__(self, harness, cluster, segment_args=(), log_name="driver.log"):
        self.cluster = cluster
        env = dict(os.environ, MC_RPC_TIMEOUT_MS="500", MC_RPC_CONNECT_TIMEOUT_MS="300")
        super().__init__(
            [harness.driver_binary]
            + [m.address for m in cluster.masters]
            + list(segment_args),
            env,
            os.path.join(cluster.log_dir, log_name),
        )

    def register_disk(self, prefix, count, batch):
        reply = self.ok("register_disk %s %d %d" % (prefix, count, batch), 1800)
        if reply["failed"] != "0":
            raise RuntimeError(
                "register_disk %s: %s failed (%s)"
                % (prefix, reply["failed"], reply.get("first_error"))
            )
        return reply

    def count_keys(self, prefix, count, timeout_ms=30000):
        reply = self.ok(
            "count_keys %d %s %d" % (timeout_ms, prefix, count),
            timeout_ms / 1000 + 600,
        )
        return {k: (v if k == "node" else int(v)) for k, v in reply.items()}

    def put(self, prefix, count):
        reply = self.ok("put %s %d" % (prefix, count), 120)
        if reply["failed"] != "0":
            raise RuntimeError("put %s: %s failed" % (prefix, reply["failed"]))

    def bulk_put(self, prefix, count):
        reply = self.ok("bulk_put %s %d %d" % (prefix, count, BULK_BATCH), 1800)
        if reply["failed"] != "0":
            raise RuntimeError("bulk_put %s: %s failed" % (prefix, reply["failed"]))
        return int(reply["ms"]) / 1000

    def verify_bulk(self, prefix, timeout_ms=30000):
        return self.ok("verify_bulk %d %s" % (timeout_ms, prefix), 1800)

    def min_wal(self):
        """Lower bound of the first leader's WAL: mount + one SET per ack."""
        return len(self.acks()) + 1

    def acks(self):
        path = os.path.join(self.cluster.log_dir, "acks.txt")
        self.ok("dump_acks " + path)
        acks = []
        with open(path) as f:
            for line in f:
                key, node, unix_ms = line.split()
                acks.append((key, int(node), int(unix_ms)))
        return acks

    def verify(self, timeout_ms=30000):
        path = os.path.join(self.cluster.log_dir, "missing.txt")
        reply = self.ok("verify %d %s" % (timeout_ms, path), timeout_ms / 1000 + 120)
        bad = []
        with open(path) as f:
            for line in f:
                key, node, unix_ms, kind = line.split()
                bad.append((key, int(node), int(unix_ms), kind))
        return reply, bad


class StoreClient(LineProcess):
    """simple_ha_store_client_driver: a real store client (mooncake::Client).
    It follows the leader key through etcd, pings the master from its
    heartbeat thread and remounts on NEED_REMOUNT, with the default RPC
    timeouts (30s) and a ping timeout of STORE_PING_TIMEOUT_S."""

    def __init__(self, harness, cluster):
        env = dict(
            os.environ,
            MC_STORE_CLUSTER_ID=cluster.cluster_id,
            MC_PING_RPC_TIMEOUT_MS=str(STORE_PING_TIMEOUT_S * 1000),
        )
        env.pop("MC_RPC_TIMEOUT_MS", None)
        env.pop("MC_RPC_CONNECT_TIMEOUT_MS", None)
        super().__init__(
            [harness.store_driver_binary, ETCD_ENDPOINT.replace("http://", "etcd://")],
            env,
            os.path.join(cluster.log_dir, "store_client.log"),
        )

    def log_events(self, needle, since=0.0):
        return glog_events([self.log_path], needle, since)


# --------------------------------------------------------------------------
# Checks shared by scenarios


class Result:
    def __init__(self, name):
        self.name = name
        self.checks = []
        self.timings = {}
        self.info = {}
        self.error = None

    def check(self, name, ok, detail=""):
        self.checks.append({"name": name, "ok": bool(ok), "detail": str(detail)})
        return bool(ok)

    @property
    def passed(self):
        return self.error is None and all(c["ok"] for c in self.checks)

    def to_dict(self):
        return {
            "name": self.name,
            "passed": self.passed,
            "error": self.error,
            "checks": self.checks,
            "timings": self.timings,
            "info": self.info,
        }


def ack_runs(acks):
    """Consecutive runs of the acking node in time order."""
    runs = []
    for _key, node, unix_ms in sorted(acks, key=lambda a: a[2]):
        if runs and runs[-1]["node"] == node:
            runs[-1]["last_ms"] = unix_ms
            runs[-1]["count"] += 1
        else:
            runs.append(
                {"node": node, "first_ms": unix_ms, "last_ms": unix_ms, "count": 1}
            )
    return runs


def check_no_overlap(result, acks, max_runs):
    """The masters accepted writes in disjoint terms."""
    runs = ack_runs(acks)
    result.info["ack_runs"] = runs
    result.check(
        "acks change node at most %d time(s)" % (max_runs - 1),
        len(runs) <= max_runs,
        " -> ".join("%s x%d" % ("ab"[r["node"]], r["count"]) for r in runs),
    )
    return runs


def check_loss(result, bad, allowed=None):
    """Missing / mismatched acked keys; allowed(node, unix_ms) excuses one."""
    mismatched = [b for b in bad if b[3] == "mismatched"]
    missing = [b for b in bad if b[3] == "missing"]
    unexpected = [b for b in missing if allowed is None or not allowed(b[1], b[2])]
    result.info["lost_acked_writes"] = len(missing)
    result.check(
        "no acked write lost outside the allowed window",
        not unexpected,
        "%d missing, %d outside window%s"
        % (
            len(missing),
            len(unexpected),
            (", first: %s" % (unexpected[0],)) if unexpected else "",
        ),
    )
    result.check(
        "restored replicas keep their buffers",
        not mismatched,
        "%d mismatched" % len(mismatched),
    )


def tail_window(node, fault_unix):
    """Allows losing writes the failed node acked in the last pull window."""
    lo = fault_unix * 1000 - TAIL_WINDOW_MS
    hi = fault_unix * 1000 + 200
    return lambda n, ms: n == node and lo <= ms <= hi


def record_promotion_timings(result, survivor, fault_unix):
    acquired = survivor.first_event("simple_ha: leadership acquired", fault_unix)
    serving = survivor.first_event("simple_ha: serving as leader", fault_unix)
    opened = survivor.first_event("simple_ha: client RPC listener opened", fault_unix)
    if acquired:
        result.timings["fault_to_acquire_s"] = round(acquired - fault_unix, 3)
    if acquired and serving:
        result.timings["promotion_s"] = round(serving - acquired, 3)
    if serving:
        result.timings["server_unavailable_s"] = round(serving - fault_unix, 3)
    if serving and opened:
        result.timings["serving_to_listener_s"] = round(opened - serving, 3)
    decisions = survivor.log_events("simple_ha: promotion decision=", fault_unix)
    if decisions:
        result.info["promotion_decision"] = (
            decisions[-1][1].split("decision=")[1].split(",")[0]
        )
    return serving


def check_budget(result, server_budget=SERVER_BUDGET_S):
    unavailable = result.timings.get("server_unavailable_s")
    result.check(
        "survivor serves within %.1fs (design 05)" % server_budget,
        unavailable is not None and unavailable <= server_budget,
        "%ss" % unavailable,
    )
    promotion = result.timings.get("promotion_s")
    result.check(
        "promotion within %.1fs" % PROMOTION_BUDGET_S,
        promotion is not None and promotion <= PROMOTION_BUDGET_S,
        "%ss" % promotion,
    )


def random_fault_delay(result):
    delay = random.uniform(0, FAULT_JITTER_S)
    result.info["fault_delay_s"] = round(delay, 3)
    time.sleep(delay)


def check_campaigns_after_presence_settles(result, cluster, since):
    """Every campaign since `since` came at least one presence TTL after the
    campaigner registered its presence key again (both keys expired while
    etcd was down), and probed the peer, whose key was back by then."""
    waits = []
    decisions = []
    for master in cluster.masters:
        registered = master.first_event("simple_ha: presence key re-registered", since)
        for acquired, _ in master.log_events("simple_ha: leadership acquired", since):
            waits.append(
                None if registered is None else round(acquired - registered, 3)
            )
        decisions += [
            line
            for _, line in master.log_events("simple_ha: promotion decision=", since)
        ]
    result.info["presence_settle_waits_s"] = waits
    result.check(
        "campaigns only once its own presence key has existed for %.1fs"
        % PRESENCE_TTL_S,
        waits and all(w is not None and w >= PRESENCE_TTL_S - 0.05 for w in waits),
        "re-registered -> acquired %s" % waits,
    )
    result.check(
        "every campaign after etcd returned probed the peer",
        decisions and all("peer_probe_ok=1" in line for line in decisions),
        "; ".join(line.split(",")[0] for line in decisions),
    )


def write_gap(acks, from_node, to_node):
    last = max((a[2] for a in acks if a[1] == from_node), default=None)
    first = min((a[2] for a in acks if a[1] == to_node), default=None)
    if last is None or first is None:
        return None
    return round((first - last) / 1000, 3)


# --------------------------------------------------------------------------
# Scenarios


def scenario_crash(cluster, driver, result):
    """SIGKILL the leader while the client writes."""
    leader = cluster.leader_index()
    standby = 1 - leader
    driver.ok("wait_serving 10000")
    driver.put("base", 100)
    result.check(
        "standby synced before the fault", cluster.wait_synced(leader, driver.min_wal())
    )
    driver.ok("writer_start w %d" % WRITE_INTERVAL_MS)
    time.sleep(2)
    random_fault_delay(result)
    fault = now()
    cluster.masters[leader].kill()
    serving = driver.ok("wait_serving 30000", 40)
    result.timings["client_unavailable_s"] = int(serving["after_ms"]) / 1000
    time.sleep(2)
    driver.ok("writer_stop")
    record_promotion_timings(result, cluster.masters[standby], fault)
    check_budget(result)
    result.check(
        "client served within %.1fs" % CLIENT_BUDGET_S,
        result.timings["client_unavailable_s"] <= CLIENT_BUDGET_S,
        "%ss" % result.timings["client_unavailable_s"],
    )
    acks = driver.acks()
    result.timings["write_gap_s"] = write_gap(acks, leader, standby)
    check_no_overlap(result, acks, 2)
    reply, bad = driver.verify()
    result.check("survivor serves the client", reply["node"] == str(standby), reply)
    check_loss(result, bad, tail_window(leader, fault))


def scenario_freeze(cluster, driver, result):
    """SIGSTOP the leader past the lease TTL, then SIGCONT it: it must not
    accept writes after resuming and must rejoin as standby."""
    freeze_s = 8
    leader = cluster.leader_index()
    standby = 1 - leader
    old, new = cluster.masters[leader], cluster.masters[standby]
    driver.ok("wait_serving 10000")
    driver.put("base", 100)
    result.check(
        "standby synced before the fault", cluster.wait_synced(leader, driver.min_wal())
    )
    driver.ok("writer_start w %d" % WRITE_INTERVAL_MS)
    time.sleep(2)
    random_fault_delay(result)
    fault = now()
    old.freeze()
    if wait_until(new.ready, 20, 0.02):
        result.timings["admin_ready_s"] = round(now() - fault, 3)
    time.sleep(max(0.0, fault + freeze_s - now()))
    stops_before = new.metric("simple_ha_serving_stops_total", 0)
    resume = now()
    old.thaw()
    probes_ok = 0
    probes = 0
    while now() < resume + 3:
        probes += 1
        if driver.cmd("probe_write %d resume-%d" % (leader, probes), 10).startswith(
            "OK"
        ):
            probes_ok += 1
        time.sleep(0.05)
    result.check(
        "old leader rejects writes after resuming",
        probes_ok == 0,
        "%d/%d probe writes accepted" % (probes_ok, probes),
    )

    def rejoined():
        health = old.health()
        return (
            health
            and health.get("role") == "standby"
            and not health.get("service_ready")
        )

    result.check("old leader rejoins as standby", wait_until(rejoined, 15))
    result.check(
        "new leader keeps serving",
        new.ready() and new.metric("simple_ha_serving_stops_total", 0) == stops_before,
    )
    driver.ok("writer_stop")
    result.check(
        "old leader resyncs from the new term", cluster.wait_synced(standby, 1, 20)
    )
    record_promotion_timings(result, new, fault)
    check_budget(result)
    acks = driver.acks()
    result.timings["write_gap_s"] = write_gap(acks, leader, standby)
    check_no_overlap(result, acks, 2)
    _reply, bad = driver.verify()
    check_loss(result, bad, tail_window(leader, fault))


def scenario_etcd_cut_idle(cluster, driver, result):
    """The synced leader loses etcd: it stops within D, its presence key
    expires before its leader key, and the standby takes over with every
    record, normally without probing it (fail-open); the old leader rejoins
    after etcd returns."""
    leader = cluster.leader_index()
    standby = 1 - leader
    old, new = cluster.masters[leader], cluster.masters[standby]
    driver.ok("wait_serving 10000")
    driver.put("base", 200)
    result.check(
        "standby synced before the fault", cluster.wait_synced(leader, driver.min_wal())
    )
    random_fault_delay(result)
    fault = now()
    cluster.etcd_proxies[leader].set_mode("blackhole")
    stopped = wait_until(lambda: not old.ready() and now(), 15, 0.02)
    serving = wait_until(lambda: new.ready() and now(), 20, 0.02)
    if stopped:
        result.timings["old_leader_stop_s"] = round(stopped - fault, 3)
    limit = SERVE_DEADLINE_MS / 1000 + 0.6
    result.check(
        "old leader stops within D + refresh + tick (%.1fs)" % limit,
        stopped and stopped - fault <= limit,
        result.timings.get("old_leader_stop_s"),
    )
    result.check(
        "old leader stops before the new one serves",
        stopped and serving and stopped < serving,
    )
    if stopped and serving:
        result.timings["partition_gap_s"] = round(serving - stopped, 3)
    record_promotion_timings(result, new, fault)
    check_budget(result, LEASE_TTL_MS / 1000 + 1.0)
    # Probing happens only if the old leader's presence key outlived its
    # leader key, which its shorter TTL makes rare.
    result.check(
        "standby takes over, probing the old leader only while its key lasts",
        result.info.get("promotion_decision") in ("fail_open_serve", "serve"),
        result.info.get("promotion_decision"),
    )
    driver.ok("wait_serving 10000")
    driver.put("after", 50)
    cluster.etcd_proxies[leader].set_mode("pass")
    result.check(
        "old leader resyncs after etcd returns", cluster.wait_synced(standby, 1, 30)
    )
    _reply, bad = driver.verify()
    check_loss(result, bad)


def scenario_etcd_cut_busy(cluster, driver, result):
    """The leader loses etcd while the client writes. It stops within D and
    its presence key expires, so the standby takes over without probing it
    and serves what it pulled: only writes the old leader acked after the
    standby's last pull may be lost."""
    leader = cluster.leader_index()
    standby = 1 - leader
    old, new = cluster.masters[leader], cluster.masters[standby]
    driver.ok("wait_serving 10000")
    driver.ok("writer_start w %d" % WRITE_INTERVAL_MS)
    time.sleep(2)
    fault = now()
    cluster.etcd_proxies[leader].set_mode("blackhole")
    stopped = wait_until(lambda: not old.ready() and now(), 15, 0.02)
    took_over = wait_until(lambda: new.ready() and now(), 12, 0.05)
    cluster.etcd_proxies[leader].set_mode("pass")
    result.check("standby takes over while the old leader lacks etcd", took_over)
    if took_over:
        result.timings["takeover_s"] = round(took_over - fault, 3)
    record_promotion_timings(result, new, fault)
    driver.ok("wait_serving 20000", 30)
    time.sleep(2)
    driver.ok("writer_stop")
    acks = driver.acks()
    check_no_overlap(result, acks, 2)
    _reply, bad = driver.verify()
    # The old leader acks until it stops; the standby misses what it acked
    # after the last pull the standby applied.
    lo = fault * 1000 - TAIL_WINDOW_MS
    hi = (stopped or now()) * 1000 + 200
    check_loss(result, bad, lambda node, ms: node == leader and lo <= ms <= hi)


def scenario_replication_partition(cluster, driver, result):
    """Replication between the masters drops for 8s while the leader keeps
    etcd: no failover, the standby catches up over the WAL afterwards."""
    leader = cluster.leader_index()
    standby = 1 - leader
    old, new = cluster.masters[leader], cluster.masters[standby]
    driver.ok("wait_serving 10000")
    driver.ok("writer_start w %d" % WRITE_INTERVAL_MS)
    time.sleep(1)
    resyncs_before = new.metric("simple_ha_resyncs_total", 0)
    cluster.set_replication("blackhole")
    lag_seen = 0
    leader_kept = True
    end = now() + 8
    while now() < end:
        lag = old.metric("simple_ha_wal_last_seq", 0) - new.metric(
            "simple_ha_applied_seq", 0
        )
        lag_seen = max(lag_seen, lag)
        leader_kept = leader_kept and old.ready() and not new.ready()
        time.sleep(0.5)
    cluster.set_replication("pass")
    result.check("leader keeps serving, no failover", leader_kept)
    result.info["max_lag_entries"] = lag_seen
    result.check("standby falls behind during the partition", lag_seen > 0, lag_seen)
    driver.ok("writer_stop")
    caught_up = now()
    result.check(
        "standby catches up after the partition",
        cluster.wait_synced(leader, driver.min_wal(), 30),
    )
    result.timings["catch_up_s"] = round(now() - caught_up, 3)
    result.check(
        "caught up over the WAL, no full resync",
        new.metric("simple_ha_resyncs_total", 0) == resyncs_before,
    )
    fault = now()
    old.kill()
    driver.ok("wait_serving 30000", 40)
    acks = driver.acks()
    check_no_overlap(result, acks, 1)
    _reply, bad = driver.verify()
    check_loss(result, bad, tail_window(leader, fault))


def scenario_ring_overrun(cluster, driver, result):
    """A 256-entry ring overflows while replication is cut: the standby
    resyncs from a new checkpoint and converges."""
    leader = cluster.leader_index()
    standby = 1 - leader
    old, new = cluster.masters[leader], cluster.masters[standby]
    driver.ok("wait_serving 10000")
    syncs_before = new.metric("simple_ha_checkpoint_syncs_total", 0)
    driver.ok("writer_start w 10")
    time.sleep(1)
    cluster.set_replication("blackhole")
    time.sleep(5)
    cluster.set_replication("pass")
    driver.ok("writer_stop")
    result.check(
        "standby converges after the overrun",
        cluster.wait_synced(leader, driver.min_wal(), 30),
    )
    metrics = new.metrics()
    result.info["standby_metrics"] = {
        k: metrics.get(k)
        for k in (
            "simple_ha_ring_overruns_total",
            "simple_ha_resyncs_total",
            "simple_ha_checkpoint_syncs_total",
            "simple_ha_residual_cleanup_objects_total",
        )
    }
    result.check(
        "ring overrun detected",
        metrics.get("simple_ha_ring_overruns_total", 0) >= 1,
        metrics.get("simple_ha_ring_overruns_total"),
    )
    result.check(
        "standby resynced from a new checkpoint",
        metrics.get("simple_ha_checkpoint_syncs_total", 0) > syncs_before,
    )
    fault = now()
    old.kill()
    driver.ok("wait_serving 30000", 40)
    acks = driver.acks()
    check_no_overlap(result, acks, 1)
    _reply, bad = driver.verify()
    check_loss(result, bad, tail_window(leader, fault))


def scenario_partition_then_crash(cluster, driver, result):
    """Replication is cut, then the leader crashes: the standby fails open
    degraded and loses exactly the writes acked during the partition."""
    leader = cluster.leader_index()
    standby = 1 - leader
    old, new = cluster.masters[leader], cluster.masters[standby]
    driver.ok("wait_serving 10000")
    driver.put("base", 100)
    result.check(
        "standby synced before the fault", cluster.wait_synced(leader, driver.min_wal())
    )
    partition = now()
    cluster.set_replication("blackhole")
    driver.ok("writer_start w %d" % WRITE_INTERVAL_MS)
    time.sleep(4)
    fault = now()
    old.kill()
    driver.ok("wait_serving 30000", 40)
    time.sleep(1)
    driver.ok("writer_stop")
    cluster.set_replication("pass")
    metrics = new.metrics()
    result.check(
        "standby serves degraded after failing open",
        metrics.get("simple_ha_degraded") == 1
        and metrics.get("simple_ha_fail_open_promotions_total", 0) >= 1,
    )
    record_promotion_timings(result, new, fault)
    acks = driver.acks()
    check_no_overlap(result, acks, 2)
    _reply, bad = driver.verify()
    lo = partition * 1000 - TAIL_WINDOW_MS
    hi = fault * 1000 + 200
    check_loss(result, bad, lambda n, ms: n == leader and lo <= ms <= hi)
    acked_in_partition = sum(1 for a in acks if a[1] == leader and lo <= a[2] <= hi)
    result.info["acked_during_partition"] = acked_in_partition


def scenario_standby_restart(cluster, driver, result):
    """The standby restarts empty, resyncs from a full checkpoint, and then
    takes over without loss."""
    leader = cluster.leader_index()
    standby = 1 - leader
    old, new = cluster.masters[leader], cluster.masters[standby]
    driver.ok("wait_serving 10000")
    driver.put("base", 300)
    result.check(
        "standby synced before the fault", cluster.wait_synced(leader, driver.min_wal())
    )
    new.kill()
    driver.put("more", 300)
    new.start()
    result.check(
        "restarted standby resyncs", cluster.wait_synced(leader, driver.min_wal(), 30)
    )
    metrics = new.metrics()
    result.check(
        "full checkpoint merged",
        metrics.get("simple_ha_checkpoint_shards_total", 0) > 0
        and metrics.get("simple_ha_checkpoint_shards_merged")
        == metrics.get("simple_ha_checkpoint_shards_total"),
        "%s/%s shards"
        % (
            metrics.get("simple_ha_checkpoint_shards_merged"),
            metrics.get("simple_ha_checkpoint_shards_total"),
        ),
    )
    fault = now()
    old.kill()
    driver.ok("wait_serving 30000", 40)
    record_promotion_timings(result, new, fault)
    _reply, bad = driver.verify()
    check_loss(result, bad)


def scenario_leader_restart(cluster, driver, result):
    """The leader crashes and restarts empty at once: the empty node must
    not serve while its peer holds the records."""
    leader = cluster.leader_index()
    standby = 1 - leader
    old, new = cluster.masters[leader], cluster.masters[standby]
    driver.ok("wait_serving 10000")
    driver.put("base", 300)
    result.check(
        "standby synced before the fault", cluster.wait_synced(leader, driver.min_wal())
    )
    fault = now()
    old.kill()
    old.start()
    serving = wait_until(cluster.leader_index_or_none, 30)
    result.check(
        "the node with the records serves",
        serving and serving - 1 == standby,
        "serving=%s" % (None if not serving else serving - 1),
    )
    result.check(
        "restarted empty node never served",
        old.metric("simple_ha_promotions_total", 0) == 0,
    )
    result.info["restarted_node_resigns"] = old.metric("simple_ha_resigns_total", 0)
    record_promotion_timings(result, new, fault)
    result.check(
        "restarted node resyncs as standby", cluster.wait_synced(standby, 1, 30)
    )
    driver.ok("wait_serving 10000")
    _reply, bad = driver.verify()
    check_loss(result, bad)


def scenario_probe_stuck(cluster, driver, result):
    """Frozen peer (design 04 / 05): the leader is gone for the campaign
    winner (its lease expired and its replication endpoint does not answer)
    but its presence key stays, as for a process that is alive in etcd but
    stuck. The harness holds that presence key and cuts replication, then
    kills the leader. With the wait unbounded (simple_ha_presence_max_wait_ms
    set to 0) the winner must wait (safety first, nobody serves), report
    probe stuck after 30s, and fail open once the key disappears."""
    leader = cluster.leader_index()
    standby = 1 - leader
    old, new = cluster.masters[leader], cluster.masters[standby]
    driver.ok("wait_serving 10000")
    driver.put("base", 100)
    result.check(
        "standby synced before the fault", cluster.wait_synced(leader, driver.min_wal())
    )
    lease = cluster.hold_presence(leader)
    cluster.set_replication("blackhole")
    fault = now()
    old.kill()
    served_early = False

    def stuck():
        nonlocal served_early
        served_early = served_early or new.ready()
        return new.metric("simple_ha_peer_probe_stuck", 0) == 1 and now()

    stuck_at = wait_until(stuck, 45, 0.5)
    result.check(
        "probe stuck reported after 30s",
        stuck_at and stuck_at - fault >= 30,
        None if not stuck_at else "%.1fs" % (stuck_at - fault),
    )
    result.check(
        "nobody serves while the live peer cannot be probed",
        not served_early and not new.ready(),
    )
    result.check(
        "probe stuck logged at ERROR",
        new.log_events("simple_ha: peer probe stuck", fault),
    )
    heal = now()
    cluster.release_presence(lease)
    serving = wait_until(lambda: new.ready() and now(), 15, 0.05)
    result.check("fails open once the presence key is gone", serving)
    if serving:
        result.timings["heal_to_serving_s"] = round(serving - heal, 3)

    # The gauges are published at the end of the promotion, just after the
    # gate opens, and on every loop pass.
    def gauges():
        metrics = new.metrics()
        return (
            metrics.get("simple_ha_degraded") == 1
            and metrics.get("simple_ha_peer_probe_stuck") == 0
        )

    result.check("serves degraded and clears probe stuck", wait_until(gauges, 2))
    driver.ok("wait_serving 10000")
    _reply, bad = driver.verify()
    check_loss(result, bad)


def scenario_presence_cap(cluster, driver, result):
    """probe_stuck with the default simple_ha_presence_max_wait_ms (design
    04 / 05): the campaign winner waits for the live but unreachable peer
    only up to the cap, then fails open and serves its synced records
    degraded."""
    leader = cluster.leader_index()
    standby = 1 - leader
    old, new = cluster.masters[leader], cluster.masters[standby]
    driver.ok("wait_serving 10000")
    driver.put("base", 100)
    result.check(
        "standby synced before the fault", cluster.wait_synced(leader, driver.min_wal())
    )
    lease = cluster.hold_presence(leader)
    cluster.set_replication("blackhole")
    fault = now()
    old.kill()
    cap_s = PRESENCE_CAP_MS / 1000
    serving = wait_until(lambda: new.ready() and now(), cap_s + 20, 0.05)
    result.check("serves once the wait reaches the cap", serving)
    record_promotion_timings(result, new, fault)
    # The wait starts after the first probe round (two probe timeouts) and
    # ends at the first check past the cap, at most one probe round later.
    promotion = result.timings.get("promotion_s")
    result.check(
        "nobody serves before the cap, the survivor serves right after it",
        promotion is not None and cap_s <= promotion <= cap_s + 1.0,
        "acquire -> serving %ss" % promotion,
    )
    result.check(
        "fails open because the wait reached the cap",
        result.info.get("promotion_decision") == "fail_open_serve"
        and new.log_events("presence_wait_exhausted=1", fault),
    )
    result.check(
        "no probe stuck report below its 30s threshold",
        not new.log_events("simple_ha: peer probe stuck", fault),
    )
    result.check(
        "serves degraded",
        wait_until(lambda: new.metric("simple_ha_degraded") == 1, 2),
    )
    cluster.release_presence(lease)
    driver.ok("wait_serving 10000")
    _reply, bad = driver.verify()
    check_loss(result, bad)


def scenario_resign_no_leader(cluster, driver, result):
    """The peer a node resigned to never takes over (design 04, resign step
    3). The standby falls behind with replication cut, wins the key once the
    leader is cut from etcd, probes the leader's newer records and resigns.
    The old leader cannot campaign and is then killed, but its presence key
    stays (held by the harness). With the default presence cap the standby
    campaigns again once the leaderless wait reaches the cap, waits the cap
    again for the unreachable peer and fails open degraded, without the
    writes the old leader acked after replication was cut."""
    leader = cluster.leader_index()
    standby = 1 - leader
    old, new = cluster.masters[leader], cluster.masters[standby]
    cap_s = PRESENCE_CAP_MS / 1000
    driver.ok("wait_serving 10000")
    driver.put("base", 100)
    result.check(
        "standby synced before the fault", cluster.wait_synced(leader, driver.min_wal())
    )
    # Reset rather than hold the connections, so no reply held by the proxy
    # reaches the standby when replication passes again.
    cluster.set_replication("reject")
    # Acks carry whole milliseconds.
    cut_ms = int(now() * 1000)
    driver.put("ahead", 20)
    lease = cluster.hold_presence(leader)
    fault = now()
    cluster.etcd_proxies[leader].set_mode("blackhole")
    # The old leader stops at least T - D before its lease expires and the
    # standby can campaign. Once stopped it serves neither checkpoint nor
    # WAL, so with replication back the standby stays behind and its probe
    # sees the newer records.
    stopped = wait_until(
        lambda: old.first_event("simple_ha: stopped serving", fault), 15, 0.02
    )
    result.check("old leader stops serving", stopped)
    cluster.set_replication("pass")
    resigned = wait_until(
        lambda: new.metric("simple_ha_resigns_total", 0) >= 1 and now(), 15, 0.05
    )
    result.check("standby resigns to the old leader's newer records", resigned)
    old.kill()
    serving = wait_until(lambda: new.ready() and now(), 2 * cap_s + 15, 0.05)
    result.check("serves after the leaderless wait and the peer wait", serving)

    resign_at = new.first_event("simple_ha: resigning to peer", fault)
    acquired = [t for t, _ in new.log_events("simple_ha: leadership acquired", fault)]
    served_at = new.first_event("simple_ha: serving as leader", fault)
    again = next((t for t in acquired if resign_at and t > resign_at), None)
    if resign_at and again:
        result.timings["resign_to_campaign_s"] = round(again - resign_at, 3)
    if again and served_at:
        result.timings["campaign_to_serving_s"] = round(served_at - again, 3)
    if served_at:
        result.timings["server_unavailable_s"] = round(served_at - fault, 3)
    # Each wait ends at the first check past the cap: the leaderless wait is
    # checked every campaign interval (0.4s), the peer wait after each probe.
    waited = result.timings.get("resign_to_campaign_s")
    result.check(
        "campaigns again once the leaderless wait reaches the cap",
        waited is not None
        and cap_s <= waited <= cap_s + 1.0
        and new.log_events("no leader for simple_ha_presence_max_wait_ms", fault),
        "resign -> campaign %ss" % waited,
    )
    promotion = result.timings.get("campaign_to_serving_s")
    decisions = new.log_events("simple_ha: promotion decision=", fault)
    result.check(
        "then waits the cap for the unreachable peer and fails open",
        promotion is not None
        and cap_s <= promotion <= cap_s + 1.0
        and decisions
        and "decision=fail_open_serve" in decisions[-1][1]
        and new.log_events("presence_wait_exhausted=1", fault),
        "campaign -> serving %ss" % promotion,
    )
    result.check(
        "serves degraded",
        wait_until(lambda: new.metric("simple_ha_degraded") == 1, 2),
    )
    cluster.release_presence(lease)
    driver.ok("wait_serving 10000")
    _reply, bad = driver.verify()
    check_loss(result, bad, lambda node, ms: node == leader and ms >= cut_ms)


def scenario_etcd_outage(cluster, driver, result):
    """etcd is unreachable for both masters: the leader stops within D,
    nobody serves until etcd returns, then a master serves without loss.
    Both presence keys expire meanwhile; a master campaigns only once its own
    key has existed for one presence TTL, by which time the peer's is back,
    so it probes the peer instead of failing open."""
    leader = cluster.leader_index()
    old = cluster.masters[leader]
    driver.ok("wait_serving 10000")
    driver.put("base", 200)
    result.check(
        "standby synced before the fault", cluster.wait_synced(leader, driver.min_wal())
    )
    fault = now()
    for proxy in cluster.etcd_proxies:
        proxy.set_mode("blackhole")
    stopped = wait_until(lambda: not old.ready() and now(), 15, 0.02)
    limit = SERVE_DEADLINE_MS / 1000 + 0.6
    result.check(
        "leader stops within D + refresh + tick (%.1fs)" % limit,
        stopped and stopped - fault <= limit,
        None if not stopped else "%.3fs" % (stopped - fault),
    )
    time.sleep(6)
    result.check("nobody serves while etcd is down", cluster.leader_index() is None)
    heal = now()
    for proxy in cluster.etcd_proxies:
        proxy.set_mode("pass")
    serving = wait_until(cluster.leader_index_or_none, 30)
    result.check("a node serves after etcd returns", serving)
    if serving:
        result.timings["recover_s"] = round(now() - heal, 3)
    check_campaigns_after_presence_settles(result, cluster, heal)
    driver.ok("wait_serving 20000", 30)
    _reply, bad = driver.verify()
    check_loss(result, bad)


def scenario_etcd_outage_behind(cluster, driver, result):
    """etcd is unreachable for both masters while the standby is behind:
    replication was reset first and the leader acked 20 more writes. Once
    etcd returns, the first campaigner waits for its own presence key to
    exist for one presence TTL, sees the peer's key and probes it, so the
    leader, which has the newer records, serves and no acked write is lost.
    A campaigner that decided before the peer's key was back would fail open
    without probing, and the standby would serve without those writes."""
    leader = cluster.leader_index()
    old = cluster.masters[leader]
    driver.ok("wait_serving 10000")
    driver.put("base", 100)
    result.check(
        "standby synced before the fault", cluster.wait_synced(leader, driver.min_wal())
    )
    # Reset rather than hold the connections, so no reply held by the proxy
    # reaches the standby when replication passes again.
    cluster.set_replication("reject")
    driver.put("ahead", 20)
    fault = now()
    for proxy in cluster.etcd_proxies:
        proxy.set_mode("blackhole")
    # Once stopped the leader serves neither checkpoint nor WAL, so with
    # replication back the standby stays behind.
    stopped = wait_until(
        lambda: old.first_event("simple_ha: stopped serving", fault), 15, 0.02
    )
    result.check("leader stops serving", stopped)
    cluster.set_replication("pass")
    # Both presence keys (TTL 2s) and the leader key (4s) expire.
    time.sleep(max(0.0, fault + 7 - now()))
    result.check("nobody serves while etcd is down", cluster.leader_index() is None)
    heal = now()
    for proxy in cluster.etcd_proxies:
        proxy.set_mode("pass")
    serving = wait_until(cluster.leader_index_or_none, 30)
    result.check("a node serves after etcd returns", serving)
    if serving:
        result.timings["recover_s"] = round(now() - heal, 3)
    result.check(
        "the node with the newer records serves",
        cluster.leader_index() == leader,
        "node %s" % cluster.leader_index(),
    )
    check_campaigns_after_presence_settles(result, cluster, heal)
    driver.ok("wait_serving 20000", 30)
    _reply, bad = driver.verify()
    check_loss(result, bad)


def scenario_lease_loss_alone(cluster, driver, result):
    """The leader loses its lease while the peer is down (design 07): it
    stops serving and moves its state into its local checkpoint; once etcd
    is back it takes the key again and fails open on that checkpoint (the
    peer is gone) without losing an acked write."""
    leader = cluster.leader_index()
    old, peer = cluster.masters[leader], cluster.masters[1 - leader]
    driver.ok("wait_serving 10000")
    driver.put("base", 200)
    peer.kill()
    driver.put("alone", 100)
    cut = now()
    cluster.etcd_proxies[leader].set_mode("blackhole")
    stopped = wait_until(lambda: not old.ready() and now(), 15, 0.02)
    result.check("leader stops serving", stopped)
    if stopped:
        result.timings["old_leader_stop_s"] = round(stopped - cut, 3)
    # The lease expires meanwhile and etcd deletes the leader key.
    time.sleep(LEASE_TTL_MS / 1000 + 1.5)
    restored = now()
    cluster.etcd_proxies[leader].set_mode("pass")
    result.check("serves again after etcd returns", wait_until(old.ready, 30))
    record_promotion_timings(result, old, restored)
    result.check(
        "fails open on its own drained checkpoint",
        result.info.get("promotion_decision") == "fail_open_serve",
        result.info.get("promotion_decision"),
    )
    driver.ok("wait_serving 10000")
    _reply, bad = driver.verify()
    check_loss(result, bad)


def scenario_both_restart_empty(cluster, driver, result):
    """Both masters restart empty (design 07): one of them serves an empty
    start (warning and counter) and the other follows it, instead of both
    waiting for the other's records; the records are lost (memory only)."""
    driver.ok("wait_serving 10000")
    driver.put("base", 50)
    for master in cluster.masters:
        master.kill()
    for master in cluster.masters:
        master.start()
    serving = wait_until(cluster.leader_index_or_none, 30)
    result.check("a node serves", serving)
    if not serving:
        return
    leader = serving - 1
    result.check(
        "it serves an empty start",
        cluster.masters[leader].metric("simple_ha_empty_start_promotions_total", 0)
        >= 1,
    )
    driver.ok("wait_serving 10000")
    result.check("the other node follows it", cluster.wait_synced(leader, 1, 30))
    reply, bad = driver.verify()
    result.check(
        "the records are gone",
        reply["found"] == "0" and len(bad) == 50,
        reply,
    )


def merge_progress(master, low, high):
    """Waits until the full sync on master has merged between low and high
    of its shards; returns (merged, total) or None."""

    def within():
        metrics = master.metrics(timeout=0.5)
        total = metrics.get("simple_ha_checkpoint_shards_total", 0)
        merged = metrics.get("simple_ha_checkpoint_shards_merged", 0)
        if total > 0 and low * total <= merged <= high * total:
            return (int(merged), int(total))
        return None

    return wait_until(within, 300, 0.02)


def restart_empty(master):
    master.kill()
    restarted = now()
    master.start()
    return restarted


def scenario_large_scan(cluster, driver, result):
    """Large ring and full scan (09 M7): the leader holds SCALE_OBJECTS
    objects, which fill the default ring; the standby restarts empty and
    full-syncs them while the client writes; then the leader crashes and the
    standby restores all of them."""
    leader = cluster.leader_index()
    standby = 1 - leader
    old, new = cluster.masters[leader], cluster.masters[standby]
    driver.ok("wait_serving 10000")
    result.timings["bulk_put_s"] = driver.bulk_put("bulk", SCALE_OBJECTS)
    caught_up = now()
    result.check(
        "standby follows the bulk writes over the WAL",
        cluster.wait_synced(leader, SCALE_OBJECTS, 600),
    )
    result.timings["wal_catch_up_s"] = round(now() - caught_up, 3)
    result.info["leader_memory_mb"] = old.memory_mb()
    result.info["standby_memory_mb_following"] = new.memory_mb()

    driver.ok("writer_start w %d" % WRITE_INTERVAL_MS)
    restarted = restart_empty(new)

    def synced():
        metrics = new.metrics()
        return (
            new.first_event("simple_ha: checkpoint sync completed", restarted)
            and metrics.get("simple_ha_merge_complete") == 1
            and metrics.get("simple_ha_wal_caught_up") == 1
        )

    result.check("restarted standby full-syncs under writes", wait_until(synced, 600))
    result.timings["full_sync_s"] = round(now() - restarted, 3)
    begun = new.first_event("simple_ha: checkpoint merge started", restarted)
    completed = new.first_event("simple_ha: checkpoint sync completed", restarted)
    if begun and completed:
        result.timings["scan_and_merge_s"] = round(completed - begun, 3)
    metrics = new.metrics()
    result.check(
        "one full sync, no resync",
        metrics.get("simple_ha_checkpoint_syncs_total") == 1
        and metrics.get("simple_ha_resyncs_total", 0) == 0
        and metrics.get("simple_ha_ring_overruns_total", 0) == 0,
        "syncs=%s resyncs=%s overruns=%s"
        % (
            metrics.get("simple_ha_checkpoint_syncs_total"),
            metrics.get("simple_ha_resyncs_total"),
            metrics.get("simple_ha_ring_overruns_total"),
        ),
    )
    result.info["standby_memory_mb_after_full_sync"] = new.memory_mb()
    result.info["leader_memory_mb_after_scan"] = old.memory_mb()

    time.sleep(1)
    fault = now()
    old.kill()
    driver.ok("wait_serving 120000", 130)
    driver.ok("writer_stop")
    record_promotion_timings(result, new, fault)
    result.info["survivor_memory_mb"] = new.memory_mb()
    reply = driver.verify_bulk("bulk", 60000)
    result.check(
        "survivor serves every bulk object from its buffer",
        reply["found"] == str(SCALE_OBJECTS)
        and reply["missing"] == "0"
        and reply["mismatched"] == "0",
        reply,
    )
    acks = driver.acks()
    check_no_overlap(result, acks, 2)
    _reply, bad = driver.verify()
    check_loss(result, bad, tail_window(leader, fault))


# A stall of the leader's etcd traffic longer than D but shorter than T, as
# Regression (observed under lease stall with a 1.46 s TimeToLive):
# the leader stops on its serve deadline (at most D after the last renewal
# it sent) while its lease outlives the stall (at least T after that
# renewal). The serve window is refreshed to about D by one-shot renewals,
# so shorter stalls no longer stop it (see etcd_short_stall). The stall is
# repeated, with a pause for renewals in between, until the leader stops on
# its deadline.
ETCD_STALL_S = 3.4
ETCD_STALL_GAP_S = 1.5
ETCD_STALL_ATTEMPTS = 20


# Stalls of the leader's etcd traffic as long as an etcd leader election
# after its leader is killed (failover budget: 1.8-2.3 s from the kill to a new
# etcd leader on 3-node etcd 3.6). One-shot renewals every 250 ms keep the
# serve window above D minus the refresh interval, about 2.85 s, so the
# leader keeps serving through each stall.
ETCD_SHORT_STALL_S = 2.3
ETCD_SHORT_STALL_GAP_S = 3.0
ETCD_SHORT_STALL_COUNT = 5


def scenario_etcd_short_stall(cluster, driver, result):
    """Repeated etcd stalls shorter than D do not stop the leader or move
    leadership, and no acknowledged write is lost."""
    leader = cluster.leader_index()
    old = cluster.masters[leader]
    driver.ok("wait_serving 10000")
    driver.ok("writer_start w %d" % WRITE_INTERVAL_MS)
    time.sleep(2)
    begin = now()
    for _ in range(ETCD_SHORT_STALL_COUNT):
        cluster.etcd_proxies[leader].set_mode("blackhole")
        time.sleep(ETCD_SHORT_STALL_S)
        cluster.etcd_proxies[leader].set_mode("pass")
        time.sleep(ETCD_SHORT_STALL_GAP_S)
    result.info["etcd_stall_s"] = ETCD_SHORT_STALL_S
    result.info["etcd_stalls"] = ETCD_SHORT_STALL_COUNT
    result.check(
        "leader never passes its serve deadline",
        not old.first_event("simple_ha: serve deadline passed", begin),
    )
    result.check(
        "leadership does not move",
        cluster.leader_index_or_none() == leader + 1,
        cluster.leader_index_or_none(),
    )
    driver.ok("writer_stop")
    acks = driver.acks()
    check_no_overlap(result, acks, 1)
    _reply, bad = driver.verify()
    check_loss(result, bad)


def scenario_etcd_stall_drain(cluster, driver, result):
    """The leader of SCALE_OBJECTS objects stops serving after an etcd stall
    longer than D while its lease is still valid, and demotes with a move-drain that
    takes seconds. The caught-up standby must take over without waiting for
    that drain: the old leader releases the leader key before it
    drains and answers the probe with the drained state, so the standby
    serves instead of waiting out the drain. Before the fix the standby
    waits for the whole drain. No acknowledged write is lost and the terms
    do not overlap."""
    leader = cluster.leader_index()
    standby = 1 - leader
    old, new = cluster.masters[leader], cluster.masters[standby]
    driver.ok("wait_serving 10000")
    result.timings["bulk_put_s"] = driver.bulk_put("bulk", SCALE_OBJECTS)
    caught_up = now()
    result.check(
        "standby follows the bulk writes over the WAL",
        cluster.wait_synced(leader, SCALE_OBJECTS, 3600),
    )
    result.timings["wal_catch_up_s"] = round(now() - caught_up, 3)
    result.info["leader_memory_mb"] = old.memory_mb()
    result.info["standby_memory_mb"] = new.memory_mb()

    driver.ok("writer_start w %d" % WRITE_INTERVAL_MS)
    time.sleep(2)
    begin = now()
    fault = None
    for attempt in range(1, ETCD_STALL_ATTEMPTS + 1):
        start = now()
        cluster.etcd_proxies[leader].set_mode("blackhole")
        time.sleep(ETCD_STALL_S)
        cluster.etcd_proxies[leader].set_mode("pass")
        if wait_until(
            lambda: old.first_event("simple_ha: serve deadline passed", begin),
            ETCD_STALL_GAP_S,
            0.05,
        ):
            fault = start
            result.info["etcd_stall_attempts"] = attempt
            break
    result.info["etcd_stall_s"] = ETCD_STALL_S
    result.check("an etcd stall longer than D stops the leader", fault is not None)
    if fault is None:
        return

    stopped = old.first_event("simple_ha: serve deadline passed", fault)
    serving = wait_until(lambda: new.ready() and now(), 600, 0.02)
    result.check("standby serves", serving)
    if stopped:
        result.timings["old_leader_stop_s"] = round(stopped - fault, 3)
    result.check(
        "old leader stops on its serve deadline, its lease still valid",
        stopped is not None
        and not old.first_event("simple_ha: leader lease expired", fault),
    )
    record_promotion_timings(result, new, fault)
    released = wait_until(
        lambda: old.first_event("simple_ha: leadership released", fault), 600, 0.1
    )
    drained = wait_until(
        lambda: old.first_event("simple_ha: move-drain completed", fault), 600, 0.1
    )
    if released:
        result.timings["old_leader_release_s"] = round(released - fault, 3)
    if drained:
        result.timings["old_leader_drain_done_s"] = round(drained - fault, 3)
        line = old.log_events("simple_ha: move-drain completed", fault)[0][1]
        for field in ("fence_ms", "release_ms", "drain_ms", "wal_free_ms"):
            match = re.search(field + r"=(\d+)", line)
            if match:
                result.timings["old_" + field] = int(match.group(1))
    result.check(
        "leader key released before the move-drain completed",
        released and drained and released <= drained,
    )
    # Only a drain slower than a promotion (seconds, from a few million
    # objects) can show that the standby no longer waits for it.
    if serving and drained:
        result.info["standby_served_before_drain_done"] = serving < drained
        result.timings["drain_done_minus_serving_s"] = round(drained - serving, 3)
    if result.timings.get("old_drain_ms", 0) >= 5000:
        result.check(
            "standby serves before the old leader's long drain completes",
            serving and drained and serving < drained,
        )
    # The stall can also outlast the old leader's presence key (TTL T/2,
    # renewed over the same etcd connection), and the standby then fails
    # open instead of probing it; either way it must not resign or wait for
    # the drain. In the original incident the presence key outlived the stall.
    result.check(
        "caught-up standby serves (probe serve, or fail-open without presence)",
        result.info.get("promotion_decision") in ("serve", "fail_open_serve"),
        result.info.get("promotion_decision"),
    )

    driver.ok("wait_serving 120000", 130)
    driver.ok("writer_stop")
    reply = driver.verify_bulk("bulk", 600000)
    result.check(
        "the new leader serves every bulk object",
        reply["found"] == str(SCALE_OBJECTS)
        and reply["missing"] == "0"
        and reply["mismatched"] == "0",
        reply,
    )
    acks = driver.acks()
    check_no_overlap(result, acks, 2)
    _reply, bad = driver.verify()
    check_loss(result, bad)


def scenario_scan_overrun(cluster, driver, result):
    """Full scan slower than the ring (design 07): a standby restarted empty
    scans the leader's objects while a bulk writer overwrites the 4096-entry
    ring. base+1 is gone when each scan ends, so the merge is not completed
    (no residual cleanup) and the standby starts over, until the writes
    stop; then it converges without loss. The leader's replication link is
    limited meanwhile, so that a scan is slower than the ring on any host
    (unlimited, a 32-core host fetches the 245,000 objects in 0.18s, before
    the ring wraps)."""
    leader = cluster.leader_index()
    standby = 1 - leader
    old, new = cluster.masters[leader], cluster.masters[standby]
    count = max(SCALE_OBJECTS // 5, 20000)
    driver.ok("wait_serving 10000")
    driver.bulk_put("bulk", count)
    result.check(
        "standby synced before the restart", cluster.wait_synced(leader, count, 300)
    )
    # 20,000 objects/s: the ring is overwritten every 0.2s, far faster than a
    # scan, while the leader's object count grows slowly enough for several
    # scans to end in the window.
    driver.ok("bulk_writer_start churn %d 50" % BULK_BATCH)
    # A checkpoint takes about 160 bytes per object: at least 2.4s for the
    # first scan, more for each retry as the writes add objects. At least
    # three scans end in the window.
    link = cluster.replication_proxies[leader]
    link.set_rate(SCAN_OVERRUN_LINK_BYTES_PER_S)
    restart_empty(new)
    time.sleep(12)
    during = new.metrics()
    written = driver.ok("bulk_writer_stop")
    link.set_rate(None)
    result.info["churn_written"] = int(written["ok"])
    result.info["overruns_during_writes"] = during.get("simple_ha_ring_overruns_total")
    result.check(
        "scans end with base+1 overwritten and start over",
        during.get("simple_ha_ring_overruns_total", 0) >= 2,
        "overruns=%s (fewer than 2: the scans were not slower than the ring, "
        "the premise of this scenario)" % during.get("simple_ha_ring_overruns_total"),
    )
    result.check(
        "no merge completed while the ring was overrun",
        during.get("simple_ha_checkpoint_syncs_total", 0) == 0
        and during.get("simple_ha_residual_cleanup_objects_total", 0) == 0,
        "syncs=%s cleaned=%s"
        % (
            during.get("simple_ha_checkpoint_syncs_total"),
            during.get("simple_ha_residual_cleanup_objects_total"),
        ),
    )
    converged = now()
    result.check(
        "standby converges once the writes stop",
        cluster.wait_synced(leader, count + int(written["ok"]), 300),
    )
    result.timings["converge_s"] = round(now() - converged, 3)
    fault = now()
    old.kill()
    driver.ok("wait_serving 120000", 130)
    record_promotion_timings(result, new, fault)
    for prefix in ("bulk", "churn"):
        reply = driver.verify_bulk(prefix, 60000)
        result.check(
            "survivor serves every %s object" % prefix,
            reply["missing"] == "0" and reply["mismatched"] == "0",
            reply,
        )


def scenario_concurrent_scan(cluster, driver, result):
    """Concurrent checkpoint fetch (design 03): a standby restarted empty
    full-syncs SCALE_OBJECTS objects with 16 workers while a bulk writer
    keeps writing about 20,000 objects/s. The ring holds 2^20 entries,
    about 50 s of those writes, so the sync must finish in one pass: no
    overrun, no early abort, then the leader crashes and the standby serves
    every object."""
    leader = cluster.leader_index()
    standby = 1 - leader
    old, new = cluster.masters[leader], cluster.masters[standby]
    driver.ok("wait_serving 10000")
    driver.bulk_put("bulk", SCALE_OBJECTS)
    result.check(
        "standby synced before the restart",
        cluster.wait_synced(leader, SCALE_OBJECTS, 600),
    )
    driver.ok("bulk_writer_start churn %d 50" % BULK_BATCH)
    restarted = restart_empty(new)

    def synced():
        metrics = new.metrics()
        return (
            new.first_event("simple_ha: checkpoint sync completed", restarted)
            and metrics.get("simple_ha_merge_complete") == 1
            and metrics.get("simple_ha_wal_caught_up") == 1
        )

    result.check("full sync completes under writes", wait_until(synced, 600))
    result.timings["full_sync_s"] = round(now() - restarted, 3)
    begun = new.first_event("simple_ha: checkpoint merge started", restarted)
    completed = new.first_event("simple_ha: checkpoint sync completed", restarted)
    if begun and completed:
        result.timings["scan_and_merge_s"] = round(completed - begun, 3)
    during = new.metrics()
    result.info["checkpoint_last_duration_ms"] = during.get(
        "simple_ha_checkpoint_last_duration_ms"
    )
    result.info["checkpoint_last_bytes"] = during.get("simple_ha_checkpoint_last_bytes")
    result.check(
        "one pass: no overrun, no early abort, no resync",
        during.get("simple_ha_checkpoint_syncs_total") == 1
        and during.get("simple_ha_ring_overruns_total", 0) == 0
        and during.get("simple_ha_checkpoint_early_aborts_total", 0) == 0,
        "syncs=%s overruns=%s early_aborts=%s"
        % (
            during.get("simple_ha_checkpoint_syncs_total"),
            during.get("simple_ha_ring_overruns_total"),
            during.get("simple_ha_checkpoint_early_aborts_total"),
        ),
    )
    written = driver.ok("bulk_writer_stop")
    result.info["churn_written"] = int(written["ok"])
    result.check(
        "standby follows the writes after the sync",
        cluster.wait_synced(leader, SCALE_OBJECTS + int(written["ok"]), 300),
    )
    fault = now()
    old.kill()
    driver.ok("wait_serving 120000", 130)
    record_promotion_timings(result, new, fault)
    for prefix in ("bulk", "churn"):
        reply = driver.verify_bulk(prefix, 60000)
        result.check(
            "survivor serves every %s object" % prefix,
            reply["missing"] == "0" and reply["mismatched"] == "0",
            reply,
        )


def scenario_merge_interrupted(cluster, driver, result):
    """Merge interrupted (design 04 / 07): the leader crashes while a standby
    restarted empty is in the middle of its full sync. The standby takes the
    key with an incomplete merge and an unreachable peer, fails open degraded
    on the shards merged so far, and cleans nothing."""
    leader = cluster.leader_index()
    standby = 1 - leader
    old, new = cluster.masters[leader], cluster.masters[standby]
    driver.ok("wait_serving 10000")
    driver.bulk_put("bulk", SCALE_OBJECTS)
    result.check(
        "standby synced before the restart",
        cluster.wait_synced(leader, SCALE_OBJECTS, 600),
    )
    restart_empty(new)
    progress = merge_progress(new, 0.25, 0.75)
    result.check("leader crashes in the middle of the merge", progress, progress)
    fault = now()
    old.kill()
    driver.ok("wait_serving 120000", 130)
    record_promotion_timings(result, new, fault)
    decisions = new.log_events("simple_ha: promotion decision=", fault)
    decision = decisions[-1][1] if decisions else ""
    result.check(
        "fails open on the incomplete merge",
        "decision=fail_open_serve" in decision and "merge_complete=0" in decision,
        decision,
    )

    # The gauges are published at the end of the promotion, just after the
    # gate opens.
    def degraded_metrics():
        metrics = new.metrics()
        return metrics if metrics.get("simple_ha_degraded") == 1 else None

    metrics = wait_until(degraded_metrics, 2) or new.metrics()
    served = int(metrics.get("master_key_count", -1))
    result.info["served_objects"] = served
    result.check("serves degraded", metrics.get("simple_ha_degraded") == 1)
    result.check("serves the merged part only", 0 < served < SCALE_OBJECTS, served)
    result.check(
        "no residual cleanup after the incomplete merge",
        metrics.get("simple_ha_residual_cleanup_objects_total", 0) == 0,
    )
    reply = driver.verify_bulk("bulk", 60000)
    result.check(
        "the merged objects keep their buffers",
        reply["found"] == str(served) and reply["mismatched"] == "0",
        reply,
    )


def scenario_session_timeout(cluster, driver, result):
    """Checkpoint session timeout (invariant 18): the standby freezes in the
    middle of its full sync for longer than the leader's session timeout
    (2s here). The leader expires the session, the standby's next chunk is
    refused, and it syncs again from a new checkpoint."""
    leader = cluster.leader_index()
    standby = 1 - leader
    old, new = cluster.masters[leader], cluster.masters[standby]
    count = max(SCALE_OBJECTS // 2, 20000)
    driver.ok("wait_serving 10000")
    driver.bulk_put("bulk", count)
    result.check(
        "standby synced before the restart", cluster.wait_synced(leader, count, 300)
    )
    restarted = restart_empty(new)
    progress = merge_progress(new, 0.05, 0.5)
    result.check("standby frozen in the middle of the merge", progress, progress)
    new.freeze()
    time.sleep(4)
    new.thaw()
    result.check(
        "standby syncs again from a new checkpoint",
        cluster.wait_synced(leader, count, 300),
    )
    result.check(
        "the leader expired the session",
        old.first_event("simple_ha: checkpoint session expired", restarted),
    )
    metrics = new.metrics()
    result.check(
        "the standby saw the session invalidated",
        metrics.get("simple_ha_session_invalidations_total", 0) >= 1,
        metrics.get("simple_ha_session_invalidations_total"),
    )
    result.check(
        "the leader kept serving",
        old.ready() and old.metric("simple_ha_serving_stops_total", 0) == 0,
    )


def scenario_store_client_freeze(cluster, _driver, result):
    """A real store client while the leader hangs (SIGSTOP; a host failure
    behaves alike) past the client's RPC timeout. The client's leader watch
    switches it to the new leader at once, but its heartbeat thread is stuck
    in a ping to the hung leader until the ping times out (30s, as for a
    client built before d8fa425a; longer than the client TTL), so the new
    leader hears from it only then. The new leader must keep the
    client, its restored segment and its objects until it does."""
    leader = cluster.leader_index()
    standby = 1 - leader
    old, new = cluster.masters[leader], cluster.masters[standby]
    client = StoreClient(cluster.harness, cluster)
    try:
        reply = client.ok("put obj %d" % STORE_OBJECTS, 120)
        result.check("objects written", reply.get("failed") == "0", reply)
        reply = client.ok("verify obj %d" % STORE_OBJECTS, 120)
        result.check(
            "objects readable before the fault",
            reply.get("found") == str(STORE_OBJECTS),
            reply,
        )
        result.check(
            "standby synced before the fault",
            cluster.wait_synced(leader, STORE_OBJECTS + 1),
        )
        random_fault_delay(result)
        fault = now()
        old.freeze()
        result.check("standby takes over", wait_until(new.ready, 20, 0.02))
        time.sleep(max(0.0, fault + STORE_FREEZE_S - now()))
        old.thaw()
        record_promotion_timings(result, new, fault)

        stalls = client.log_events("Failed to ping master", fault)
        if stalls:
            result.timings["client_ping_stall_s"] = round(stalls[0][0] - fault, 3)
        result.check(
            "the client's heartbeat was stuck on the hung leader",
            stalls and stalls[0][0] - fault >= STORE_PING_TIMEOUT_S - 5,
            result.timings.get("client_ping_stall_s"),
        )
        # The client is back once its pings reach the new leader; reads may
        # fail at the RPC layer until then.
        reply = {}
        deadline = now() + 30
        while now() < deadline:
            reply = client.ok("verify obj %d" % STORE_OBJECTS, 300)
            if reply.get("errors") == "0":
                break
            time.sleep(1)
        result.info["verify_after"] = reply
        result.info["new_leader_key_count"] = new.metric("master_key_count")
        expired = new.log_events("action=client_expired", fault)
        result.check(
            "the new leader did not expire the client",
            not expired,
            "%d expiry(ies)%s"
            % (
                len(expired),
                (", first %.1fs after the fault" % (expired[0][0] - fault))
                if expired
                else "",
            ),
        )
        result.check(
            "every object is readable with its data",
            reply.get("found") == str(STORE_OBJECTS),
            reply,
        )
    finally:
        client.close()


# disk_expiry_failover: keys per client.
DISK_KEYS = 20000
VICTIM_DISK_KEYS = 5000
VICTIM_MEMORY_KEYS = 200


def expire_victim(cluster, driver, result, tag, index):
    """A second client puts memory keys and registers disk-only keys on the
    current leader, then exits without unmounting, as a killed store does:
    the leader expires it (--client_ttl) and sweeps its replicas. The
    victim's memory keys come before its disk mount, so none is queued for
    offload."""
    victim = Driver(
        cluster.harness,
        cluster,
        (
            "victim-segment-%s" % tag,
            "0x%x" % (0x600000000 + index * 0x300000000),
            "127.0.0.1:%d" % (17790 + index),
        ),
        "victim_%s.log" % tag,
    )
    try:
        victim.ok("wait_serving 10000")
        victim.put("vmem_" + tag, VICTIM_MEMORY_KEYS)
        victim.ok("mount_disk")
        victim.register_disk("vdisk_" + tag, VICTIM_DISK_KEYS, 1000)
    finally:
        victim.close()
    registered = driver.count_keys("vdisk_" + tag, VICTIM_DISK_KEYS)
    result.check(
        "%s: the victim's disk keys are registered" % tag,
        registered["disk_other"] == VICTIM_DISK_KEYS,
        registered,
    )
    started = now()
    swept = wait_until(
        lambda: driver.count_keys("vdisk_" + tag, VICTIM_DISK_KEYS)["missing"]
        == VICTIM_DISK_KEYS,
        90,
        1.0,
    )
    result.timings["%s_victim_swept_s" % tag] = round(now() - started, 1)
    result.check(
        "%s: the leader expired the victim and swept its disk keys" % tag,
        swept is not None,
    )


def scenario_disk_expiry_failover(cluster, driver, result):
    """Disk-only registrations and a client expiry under each node as
    leader, each followed by a SIGKILL of that leader: the survivor holds the
    client's memory and disk-only keys and no replica of the expired
    victims. Meant for a mixed-version pair (--master-binary-a / -b): each
    node leads once, and the killed node resyncs from the other as standby,
    so the WAL and the checkpoint go both ways."""
    driver.ok("wait_serving 10000")
    driver.put("base", 100)
    driver.ok("mount_disk")
    driver.register_disk("disk", DISK_KEYS, 2000)
    tags = []
    for index in range(2):
        tag = "r%d" % index
        leader = cluster.leader_index()
        standby = 1 - leader
        result.info["%s_leader" % tag] = cluster.masters[leader].name
        expire_victim(cluster, driver, result, tag, index)
        tags.append(tag)
        result.check(
            "%s: standby synced before the fault" % tag,
            cluster.wait_synced(leader, driver.min_wal() if index == 0 else 1, 60),
        )
        cluster.masters[leader].kill()
        serving = driver.ok("wait_serving 30000", 40)
        result.check(
            "%s: the standby serves" % tag, serving["node"] == str(standby), serving
        )
        _reply, bad = driver.verify()
        check_loss(result, bad)
        disk = driver.count_keys("disk", DISK_KEYS)
        result.check(
            "%s: the client's disk keys are on the new leader" % tag,
            disk["disk_mine"] == DISK_KEYS and disk["missing"] == 0,
            disk,
        )
        for done in tags:
            vdisk = driver.count_keys("vdisk_" + done, VICTIM_DISK_KEYS)
            vmem = driver.count_keys("vmem_" + done, VICTIM_MEMORY_KEYS)
            result.check(
                "%s: no replica of victim %s on the new leader" % (tag, done),
                vdisk["missing"] == VICTIM_DISK_KEYS
                and vmem["missing"] == VICTIM_MEMORY_KEYS,
                {"disk": vdisk, "memory": vmem},
            )
        # The killed node restarts empty and resyncs from the new leader as
        # its standby: the next round fails over to it.
        cluster.masters[leader].start()
        result.check(
            "%s: the restarted node resyncs as standby" % tag,
            cluster.wait_synced(standby, 1, 60),
        )


SCENARIOS = {
    "crash": (scenario_crash, ()),
    "freeze": (scenario_freeze, ()),
    "etcd_cut_idle": (scenario_etcd_cut_idle, ()),
    "etcd_cut_busy": (scenario_etcd_cut_busy, ()),
    "replication_partition": (scenario_replication_partition, ()),
    "ring_overrun": (scenario_ring_overrun, ("--simple_ha_wal_slots=256",)),
    "partition_then_crash": (scenario_partition_then_crash, ()),
    "standby_restart": (scenario_standby_restart, ()),
    "leader_restart": (scenario_leader_restart, ()),
    "probe_stuck": (scenario_probe_stuck, ("--simple_ha_presence_max_wait_ms=0",)),
    "presence_cap": (scenario_presence_cap, ()),
    "resign_no_leader": (scenario_resign_no_leader, ()),
    "etcd_outage": (scenario_etcd_outage, ()),
    "etcd_outage_behind": (scenario_etcd_outage_behind, ()),
    "lease_loss_alone": (scenario_lease_loss_alone, ()),
    "both_restart_empty": (scenario_both_restart_empty, ()),
    "etcd_short_stall": (scenario_etcd_short_stall, ()),
    # Scale scenarios: --scale-objects objects (default 1,000,000).
    "large_scan": (scenario_large_scan, ()),
    # A 1M-entry ring bounds the leader's memory at scale (the drain time
    # depends on the objects, not the ring); the standby resyncs from a
    # checkpoint if a bulk put outruns it.
    "etcd_stall_drain": (
        scenario_etcd_stall_drain,
        ("--simple_ha_wal_slots=1048576",),
    ),
    "scan_overrun": (scenario_scan_overrun, ("--simple_ha_wal_slots=4096",)),
    "concurrent_scan": (
        scenario_concurrent_scan,
        (
            "--simple_ha_wal_slots=1048576",
            "--simple_ha_checkpoint_shard_worker_num=16",
        ),
    ),
    "merge_interrupted": (scenario_merge_interrupted, ()),
    "session_timeout": (
        scenario_session_timeout,
        ("--simple_ha_checkpoint_session_timeout_ms=2000",),
    ),
    # Runs the real store client instead of simple_ha_fault_driver.
    "store_client_freeze": (scenario_store_client_freeze, ()),
    # Disk registrations and client expiry; for mixed-version pairs.
    # client_delist_s defaults to 24 h (client-state.md 3.3); 0 restores the
    # sweep-at-TTL behaviour that this scenario checks (omitted on older
    # binaries that predate the flag and already sweep at client_ttl).
    "disk_expiry_failover": (
        scenario_disk_expiry_failover,
        ("--enable_offload=true", "--client_delist_s=0"),
    ),
}
STORE_CLIENT_SCENARIOS = {"store_client_freeze"}
# Flags in a scenario's extra_flags that an older --master-binary-a / -b may
# not define yet, and whose omission preserves the scenario's behaviour on that
# older binary.
OPTIONAL_MASTER_FLAGS = {"client_delist_s"}


# --------------------------------------------------------------------------
# Runner


class Harness:
    def __init__(self, args):
        build = os.path.abspath(args.build_dir)
        self.master_binary = os.path.join(build, "mooncake-store/src/mooncake_master")
        # Which node leads first (None: whichever wins the election).
        self.first_leader = (
            None if args.first_leader is None else "ab".index(args.first_leader)
        )
        # Per node: a mixed-version pair runs one of them from another build.
        self.master_binaries = [
            os.path.abspath(path) if path else self.master_binary
            for path in (args.master_binary_a, args.master_binary_b)
        ]
        self.driver_binary = os.path.join(
            build, "mooncake-store/tests/simple_ha_fault_driver"
        )
        self.store_driver_binary = os.path.join(
            build, "mooncake-store/tests/simple_ha_store_client_driver"
        )
        self.log_dir = args.log_dir or "/tmp/mooncake-simple-ha-fault-%d" % (int(now()))
        os.makedirs(self.log_dir, exist_ok=True)
        self._flag_support = {}

    def master_supports_flag(self, index, flag_name):
        binary = self.master_binaries[index]
        key = (binary, flag_name)
        if key in self._flag_support:
            return self._flag_support[key]
        supported = True
        try:
            proc = subprocess.run(
                [binary, "--help"],
                stdout=subprocess.PIPE,
                stderr=subprocess.STDOUT,
                text=True,
                errors="replace",
                timeout=10,
            )
            if re.search(r"^\s*--?client_ttl(?:\s|\(|$)", proc.stdout, re.MULTILINE):
                supported = (
                    re.search(
                        r"^\s*--?%s(?:\s|\(|$)" % re.escape(flag_name),
                        proc.stdout,
                        re.MULTILINE,
                    )
                    is not None
                )
        except (OSError, subprocess.SubprocessError):
            supported = True
        self._flag_support[key] = supported
        return supported

    def run(self, name, run_name=None):
        function, flags = SCENARIOS[name]
        result = Result(run_name or name)
        cluster = Cluster(self, run_name or name, flags)
        driver = None
        started = now()
        try:
            cluster.start()
            if name not in STORE_CLIENT_SCENARIOS:
                driver = Driver(self, cluster)
            function(cluster, driver, result)
        except Exception as e:
            result.error = "%s: %s" % (type(e).__name__, e)
            result.info["traceback"] = traceback.format_exc()
        finally:
            if driver:
                driver.close()
            cluster.stop()
        result.timings["scenario_s"] = round(now() - started, 1)
        return result


def summarize(values):
    values = [v for v in values if v is not None]
    if not values:
        return None
    values.sort()
    p90 = values[min(len(values) - 1, int(round(0.9 * (len(values) - 1))))]
    return {
        "n": len(values),
        "min": values[0],
        "median": round(statistics.median(values), 3),
        "p90": p90,
        "max": values[-1],
    }


def main():
    global SCALE_OBJECTS
    parser = argparse.ArgumentParser(description=__doc__.split("\n")[0])
    parser.add_argument("--build-dir", required=True)
    parser.add_argument(
        "--scenario", action="append", choices=sorted(SCENARIOS), help="default: all"
    )
    parser.add_argument(
        "--budget-repeats",
        type=int,
        default=0,
        help="extra crash and etcd_cut_idle runs for the "
        "failover budget distribution",
    )
    parser.add_argument(
        "--scale-objects",
        type=int,
        default=SCALE_OBJECTS,
        help="objects of the scale scenarios (large_scan, scan_overrun, concurrent_scan, "
        "merge_interrupted, session_timeout)",
    )
    parser.add_argument("--report", help="write the JSON report here")
    parser.add_argument(
        "--master-binary-a",
        help="mooncake_master to run node a from (default: the build's)",
    )
    parser.add_argument(
        "--master-binary-b",
        help="mooncake_master to run node b from (default: the build's)",
    )
    parser.add_argument(
        "--first-leader",
        choices=("a", "b"),
        help="start this node first and let it lead before its peer starts",
    )
    parser.add_argument("--log-dir")
    args = parser.parse_args()
    SCALE_OBJECTS = args.scale_objects

    if shutil.which("etcdctl") is None:
        sys.exit("etcdctl is required")
    try:
        urllib.request.urlopen(ETCD_ENDPOINT + "/health", timeout=3)
    except Exception:
        sys.exit("etcd is not reachable at " + ETCD_ENDPOINT)
    harness = Harness(args)
    names = args.scenario or list(SCENARIOS)
    binaries = list(harness.master_binaries) + [harness.driver_binary]
    if STORE_CLIENT_SCENARIOS.intersection(names):
        binaries.append(harness.store_driver_binary)
    for binary in binaries:
        if not os.access(binary, os.X_OK):
            sys.exit("missing binary: " + binary)

    results = []
    for name in names:
        print("=== %s" % name, flush=True)
        result = harness.run(name)
        results.append(result)
        print_result(result)
    budget_runs = {"crash": [], "etcd_cut_idle": []}
    for result in results:
        if result.name in budget_runs:
            budget_runs[result.name].append(result)
    for i in range(args.budget_repeats):
        for base in budget_runs:
            name = "%s_%02d" % (base, i + 1)
            print("=== %s" % name, flush=True)
            result = harness.run(base, name)
            results.append(result)
            budget_runs[base].append(result)
            print_result(result)

    budget = {}
    keys = {
        "crash": (
            "fault_to_acquire_s",
            "promotion_s",
            "server_unavailable_s",
            "client_unavailable_s",
            "write_gap_s",
        ),
        "etcd_cut_idle": (
            "old_leader_stop_s",
            "fault_to_acquire_s",
            "promotion_s",
            "server_unavailable_s",
            "partition_gap_s",
        ),
    }
    for base, runs in budget_runs.items():
        if not runs:
            continue
        budget[base] = {
            key: summarize([r.timings.get(key) for r in runs]) for key in keys[base]
        }
        print("=== %s failover budget (%d runs)" % (base, len(runs)))
        for key, value in budget[base].items():
            print("  %-24s %s" % (key, value))
    passed = sum(1 for r in results if r.passed)
    print(
        "=== %d/%d scenarios passed; logs in %s"
        % (passed, len(results), harness.log_dir)
    )
    if args.report:
        with open(args.report, "w") as f:
            json.dump(
                {"results": [r.to_dict() for r in results], "budget": budget},
                f,
                indent=2,
            )
    sys.exit(0 if passed == len(results) else 1)


def print_result(result):
    status = "PASS" if result.passed else "FAIL"
    print("  %s  %s" % (status, json.dumps(result.timings)), flush=True)
    for check in result.checks:
        if not check["ok"] or check["detail"]:
            print(
                "    [%s] %s %s"
                % ("ok" if check["ok"] else "FAIL", check["name"], check["detail"]),
                flush=True,
            )
    if result.error:
        print("    ERROR %s" % result.error, flush=True)
        print(result.info.get("traceback", ""), flush=True)
    for key in (
        "outcome",
        "promotion_decision",
        "presence_settle_waits_s",
        "lost_acked_writes",
        "acked_during_partition",
        "max_lag_entries",
        "served_objects",
        "churn_written",
        "overruns_during_writes",
        "verify_after",
        "new_leader_key_count",
    ):
        if key in result.info:
            print("    %s: %s" % (key, result.info[key]), flush=True)


if __name__ == "__main__":
    main()
