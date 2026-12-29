#!/usr/bin/env python3
"""Real TCP/SSD cross-host replica test, using only Python's standard library.

Run in an isolated Linux container. Each invocation owns one master and four
RealClient processes. Logs, commands, observations and failures are retained.
"""

import argparse
import json
import os
from pathlib import Path
import selectors
import signal
import socket
import subprocess
import time
import urllib.request


def free_port():
    with socket.socket() as sock:
        sock.bind(("0.0.0.0", 0))
        return sock.getsockname()[1]


def http(url):
    with urllib.request.urlopen(url, timeout=5) as response:
        return response.read().decode()


def metric(text, name):
    values = [
        float(line.split()[-1])
        for line in text.splitlines()
        if line.startswith(name + " ") or line.startswith(name + "{")
    ]
    return sum(values) if values else None


def wait_for(predicate, timeout, message):
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        result = predicate()
        if result:
            return result
        time.sleep(0.2)
    raise RuntimeError(message)


class Driver:
    def __init__(self, binary, host, master, path, env):
        self.path, self.host = path, host
        path.mkdir()
        self.ssd = path / "ssd"
        self.ssd.mkdir()
        self.http_port = free_port()
        self.log = (path / "stderr.log").open("w")
        self.transcript = (path / "commands.jsonl").open("w")
        self.process = subprocess.Popen(
            [str(binary), host, master, str(self.ssd), str(self.http_port)],
            stdin=subprocess.PIPE,
            stdout=subprocess.PIPE,
            stderr=self.log,
            bufsize=0,
            env=env,
        )
        self.selector = selectors.DefaultSelector()
        self.selector.register(self.process.stdout, selectors.EVENT_READ)
        self.output = b""
        try:
            response = self.receive(60)
            if not response.get("ready"):
                raise RuntimeError(f"{path}: setup failed: {response}")
            identity = wait_for(
                self.identity, 30, f"{path}: missing SSD identity / mount registration"
            )
            self.endpoint = identity["te_endpoint"]
            self.segment = identity["memory_segments"][0]["name"]
        except Exception:
            self.stop()
            raise

    def identity(self):
        path = self.ssd / "mooncake_client_identity.json"
        if not path.exists():
            return None
        value = json.loads(path.read_text())
        return value if value.get("memory_segments") else None

    def send(self, command):
        self.transcript.write(
            json.dumps({"command": command, "time": time.time()}) + "\n"
        )
        self.transcript.flush()
        self.process.stdin.write((command + "\n").encode())
        self.process.stdin.flush()

    def receive(self, timeout=45):
        deadline = time.monotonic() + timeout
        while time.monotonic() < deadline:
            while b"\n" in self.output:
                raw, self.output = self.output.split(b"\n", 1)
                line = raw.decode(errors="replace")
                self.transcript.write(line + "\n")
                self.transcript.flush()
                if line.startswith("{"):
                    return json.loads(line)
            if not self.selector.select(max(0, deadline - time.monotonic())):
                break
            chunk = os.read(self.process.stdout.fileno(), 65536)
            if not chunk:
                raise RuntimeError(f"{self.path}: driver exited {self.process.poll()}")
            self.output += chunk
        raise RuntimeError(f"{self.path}: command timeout")

    def command(self, command, timeout=45):
        self.send(command)
        return self.receive(timeout)

    def query(self, key):
        return self.command("query " + key).get("replicas", [])

    def metrics(self):
        return http(f"http://127.0.0.1:{self.http_port}/metrics")

    def stop(self):
        if self.process.poll() is None:
            self.process.kill()
        self.process.wait(timeout=10)
        self.selector.close()
        self.process.stdin.close()
        self.process.stdout.close()
        self.transcript.close()
        self.log.close()


def run_eviction(args, clients, admin, work, check):
    """Withdraw unused capacity to trigger the real high-watermark worker.

    Four 64 MiB segments: two 64 KiB copies use 0.000488 of capacity,
    below high=0.0006. Losing the empty same-host sibling leaves 192 MiB:
    usage becomes 0.000651. The object is on disk on two hosts; eviction
    drops both memory copies, as for any other object, bringing usage to 0,
    below low=0.0004. The object stays readable from its two SSDs.
    No polling of object metadata during eviction: queries renew read leases.
    """
    writer, sibling, observer, other = clients
    key = "eviction-writer-local"

    def require(name, passed, observed):
        check(name, passed, observed)
        if not passed:
            raise RuntimeError("eviction precondition/assertion failed: " + name)

    # Named explicitly: the strategy places an unnamed first replica anywhere.
    response = writer.command(f"put {key} {writer.segment}")
    require("eviction_put", response["ok"], response)

    def established():
        replicas = observer.query(key)
        return replicas if sum(r["type"] == "disk" for r in replicas) == 2 else None

    before = wait_for(established, 70, "eviction object did not establish two SSDs")
    (work / "placements-before.json").write_text(json.dumps(before, indent=2) + "\n")
    memory = [r for r in before if r["type"] == "memory"]
    disk = [r for r in before if r["type"] == "disk"]
    require(
        "eviction_established_2x2",
        len(memory) == len(disk) == 2
        and len({r["host"] for r in memory}) == 2
        and len({r["host"] for r in disk}) == 2
        and memory[0]["endpoint"] == writer.endpoint
        and {r["host"] for r in memory} == {r["host"] for r in disk},
        before,
    )
    require(
        "eviction_capacity_owner_has_no_replica",
        all(r["endpoint"] != sibling.endpoint for r in before),
        {"empty_owner": sibling.endpoint, "replicas": before},
    )
    disk_ids = {r["id"] for r in disk}
    before_metrics = http(f"http://127.0.0.1:{admin}/metrics")
    (work / "master-before-eviction.metrics").write_text(before_metrics)
    count_before = metric(before_metrics, "master_evicted_key_count_mem") or 0
    bytes_before = metric(before_metrics, "master_evicted_size_bytes_mem") or 0
    require("eviction_not_started_early", count_before == 0, count_before)

    # The sibling owns no replica of this sole key. Its TTL cleanup only
    # removes empty capacity; the object owners and their SSDs remain live.
    sibling.process.kill()
    sibling.process.wait(timeout=10)

    def evicted():
        text = http(f"http://127.0.0.1:{admin}/metrics")
        count = metric(text, "master_evicted_key_count_mem")
        return text if count is not None and count > count_before else None

    after_metrics = wait_for(
        evicted, args.client_ttl + 30, "no high-watermark memory eviction occurred"
    )
    (work / "master-after-eviction.metrics").write_text(after_metrics)
    require(
        "eviction_freed_both_copies",
        metric(after_metrics, "master_evicted_key_count_mem") - count_before == 1
        and metric(after_metrics, "master_evicted_size_bytes_mem") - bytes_before
        == 2 * 64 * 1024,
        {
            "keys_before": count_before,
            "keys_after": metric(after_metrics, "master_evicted_key_count_mem"),
            "bytes_before": bytes_before,
            "bytes_after": metric(after_metrics, "master_evicted_size_bytes_mem"),
        },
    )

    def verify_replicas(stage):
        replicas = observer.query(key)
        (work / f"placements-{stage}.json").write_text(
            json.dumps(replicas, indent=2) + "\n"
        )
        remaining = [r for r in replicas if r["type"] == "memory"]
        disks = [r for r in replicas if r["type"] == "disk"]
        require("eviction_no_memory_copy_" + stage, not remaining, replicas)
        require(
            "eviction_two_ssds_preserved_" + stage,
            len(disks) == 2
            and {r["id"] for r in disks} == disk_ids
            and len({r["host"] for r in disks}) == 2,
            disks,
        )

    verify_replicas("after")
    # Longer than the 500 ms read lease and multiple 1 s eviction backoffs.
    # Do not query/get the object until this unprotected interval has elapsed.
    time.sleep(3)
    stable_metrics = http(f"http://127.0.0.1:{admin}/metrics")
    (work / "master-stable.metrics").write_text(stable_metrics)
    require(
        "eviction_stopped_below_watermark",
        metric(stable_metrics, "master_evicted_key_count_mem") == count_before + 1
        and metric(stable_metrics, "master_mem_evict_last_task_start_ratio") > 0.0006
        and metric(stable_metrics, "master_mem_evict_last_task_end_ratio") < 0.0004,
        {
            "evicted_keys": metric(stable_metrics, "master_evicted_key_count_mem"),
            "start_ratio": metric(
                stable_metrics, "master_mem_evict_last_task_start_ratio"
            ),
            "end_ratio": metric(stable_metrics, "master_mem_evict_last_task_end_ratio"),
        },
    )
    verify_replicas("stable")
    for label, client in (("writer", writer), ("remote", other)):
        response = client.command("get " + key)
        require("eviction_read_" + label, response["ok"], response)


def run_backup_on_failure(args, clients, admin, work, check, stall=False):
    """A LOCAL_DISK read whose primary owner process was just killed.

    Same capacity setup as run_eviction: eviction drops both memory copies,
    leaving the object on two SSDs only. The reader then reads it right after the owner of the
    LOCAL_DISK replica it will pick (the last one the master lists, before the
    master reorders by heartbeat) is killed. The first phase to the dead owner
    fails (connection refused) and Backup Read must read the key from the
    other SSD: the read succeeds and the reader's
    client_offload_backup_read_on_failure_total grows: the first phase fails
    within milliseconds, well before the 1 s threshold of a slow backup.

    With `stall` (scenario backup_on_slow) the owner is frozen with SIGSTOP
    instead: the connection stays open and the first phase never answers, so
    the read must be backed up as slow once the 1 s threshold passes, before
    the 2 s RPC timeout would fail it.
    """
    writer, sibling, observer, other = clients
    key = "backup-on-slow" if stall else "backup-on-failure"
    prefix = "bos_" if stall else "bof_"
    counter = (
        "client_offload_backup_read_on_slow_total"
        if stall
        else "client_offload_backup_read_on_failure_total"
    )

    def require(name, passed, observed):
        name = prefix + name[len("bof_") :] if name.startswith("bof_") else name
        check(name, passed, observed)
        if not passed:
            raise RuntimeError(key + " assertion failed: " + name)

    # Named explicitly: the strategy places an unnamed first replica anywhere.
    response = writer.command(f"put {key} {writer.segment}")
    require("bof_put", response["ok"], response)

    def established():
        replicas = observer.query(key)
        return replicas if sum(r["type"] == "disk" for r in replicas) == 2 else None

    before = wait_for(established, 70, "object did not establish two SSDs")
    disk_hosts = {r["host"] for r in before if r["type"] == "disk"}
    require(
        "bof_established_on_two_hosts",
        len(disk_hosts) == 2 and all(r["endpoint"] != sibling.endpoint for r in before),
        before,
    )
    count_before = (
        metric(
            http(f"http://127.0.0.1:{admin}/metrics"), "master_evicted_key_count_mem"
        )
        or 0
    )
    # As in run_eviction: losing the empty sibling's capacity pushes usage
    # over the high watermark.
    sibling.process.kill()
    sibling.process.wait(timeout=10)

    def evicted():
        text = http(f"http://127.0.0.1:{admin}/metrics")
        count = metric(text, "master_evicted_key_count_mem")
        return text if count is not None and count > count_before else None

    wait_for(evicted, args.client_ttl + 30, "no high-watermark memory eviction")
    # Let the eviction settle; queries renew read leases, so wait first.
    time.sleep(3)
    replicas = observer.query(key)
    (work / "placements-disk-only.json").write_text(
        json.dumps(replicas, indent=2) + "\n"
    )
    disks = [r for r in replicas if r["type"] == "disk"]
    require(
        "bof_disk_only",
        not any(r["type"] == "memory" for r in replicas)
        and len(disks) == 2
        and len({r["host"] for r in disks}) == 2
        and all(r["lost_ms"] == 0 for r in disks),
        replicas,
    )

    # The surviving client on each host; the sibling is gone.
    by_host = {c.host: c for c in (writer, observer, other)}
    victim = by_host[disks[-1]["host"]]  # the replica SelectBestReplica picks
    reader = next(
        c for c in (writer, observer, other) if c.host not in {d["host"] for d in disks}
    )
    # A read before the kill opens (and pools) the reader's connection to the
    # victim, as in production: the read after the kill then fails on that
    # connection within milliseconds, the common case of a crashed owner.
    require("bof_warm_read", (warm := reader.command("get " + key))["ok"], warm)
    metrics_before = reader.metrics()
    raw_before = metric(metrics_before, counter)
    before_count = 0 if raw_before is None else raw_before
    other_counter = (
        "client_offload_backup_read_on_failure_total"
        if stall
        else "client_offload_backup_read_on_slow_total"
    )
    other_before = metric(metrics_before, other_counter) or 0

    if stall:
        victim.process.send_signal(signal.SIGSTOP)
    else:
        victim.process.kill()
        victim.process.wait(timeout=10)
    killed = time.monotonic()
    response = reader.command("get " + key, timeout=60)
    elapsed = time.monotonic() - killed
    metrics_after = reader.metrics()
    after_count = metric(metrics_after, counter)
    other_after = metric(metrics_after, other_counter) or 0
    observed = {
        "victim_host": victim.host,
        "reader_host": reader.host,
        "disks": disks,
        "get": response,
        "elapsed_s": elapsed,
        "warm_read": warm,
        "counter": counter,
        "raw_before": raw_before,
        "after": after_count,
        "other_counter": other_counter,
        "other_before": other_before,
        "other_after": other_after,
    }
    require(
        "bof_read_after_primary_owner_" + ("stopped" if stall else "killed"),
        response["ok"],
        observed,
    )
    require(
        "bof_backed_up_" + ("as_slow" if stall else "on_failure"),
        after_count is not None
        and after_count > before_count
        and other_after == other_before,
        observed,
    )
    if stall:
        # Served by the hedge at the 1 s threshold, not after the 2 s RPC
        # timeout failed the primary.
        require(
            "bof_after_threshold_before_rpc_timeout", 0.9 <= elapsed < 1.9, observed
        )
    else:
        require("bof_within_10s", elapsed < 10, observed)


def run(args):
    work = args.work_dir.resolve()
    work.mkdir(parents=True, exist_ok=False)
    result = {
        "mode": args.mode,
        "scenario": args.scenario,
        "allocation_strategy": args.allocation_strategy,
        "legacy_master": args.legacy_master,
        "checks": [],
    }

    def check(name, passed, observed):
        item = {"name": name, "passed": bool(passed), "observed": observed}
        result["checks"].append(item)
        print(json.dumps(item), flush=True)

    env = dict(os.environ)
    env.update(
        DEFAULT_KV_LEASE_TTL="500",
        MC_STORE_MEMCPY="1",
        MC_STORE_CLIENT_METRIC="1",
        MC_RPC_TIMEOUT_MS="2000",
        MC_RPC_CONNECT_TIMEOUT_MS="1000",
        MC_HANDSHAKE_CONNECT_TIMEOUT="1",
        MC_RETRY_CNT="2",
        MOONCAKE_OFFLOAD_STORAGE_BACKEND_DESCRIPTOR="bucket_storage_backend",
        MOONCAKE_OFFLOAD_TOTAL_SIZE_LIMIT_BYTES=str(1 << 30),
        MOONCAKE_OFFLOAD_BUCKET_MAX_TOTAL_SIZE=str(1 << 30),
        MOONCAKE_OFFLOAD_BUCKET_KEYS_LIMIT="4",
        MOONCAKE_OFFLOAD_HEARTBEAT_INTERVAL_SECONDS="10",
    )
    rpc, admin = free_port(), free_port()
    master_args = [
        str(args.master_bin),
        f"--rpc_port={rpc}",
        f"--metrics_port={admin}",
        "--enable_offload=true",
        f"--client_ttl={args.client_ttl}",
        "--default_kv_lease_ttl=500",
        "--unmount_cleanup_shards_per_round=1024",
        f"--allocation_strategy={args.allocation_strategy}",
    ]
    if args.scenario in ("backup_on_failure", "backup_on_slow"):
        # Eviction drops both memory copies, leaving the object on SSDs only.
        master_args += [
            "--eviction_high_watermark_ratio=0.0006",
            "--eviction_low_watermark_ratio=0.0004",
        ]
    if args.scenario == "eviction":
        master_args += [
            "--eviction_high_watermark_ratio=0.0006",
            "--eviction_low_watermark_ratio=0.0004",
        ]
    if not args.legacy_master:
        master_args.append("--cross_host_replica_mode=" + args.mode)
    result["master_command"] = master_args
    result["test_environment"] = {
        k: env[k] for k in env if k not in os.environ or env[k] != os.environ[k]
    }
    master_log = (work / "master.log").open("w")
    master = subprocess.Popen(
        master_args, stdout=master_log, stderr=subprocess.STDOUT, env=env
    )
    clients = []
    try:

        def ready():
            if master.poll() is not None:
                raise RuntimeError("master exited; inspect master.log")
            try:
                return http(f"http://127.0.0.1:{admin}/health")
            except OSError:
                return False

        wait_for(ready, 30, "master did not become ready")
        for i, host in enumerate(("127.0.0.2", "127.0.0.2", "127.0.0.3", "127.0.0.4")):
            clients.append(
                Driver(
                    args.driver_bin, host, f"127.0.0.1:{rpc}", work / f"client{i}", env
                )
            )
        writer, reader, observer, other = clients
        result["clients"] = [
            {
                "pid": c.process.pid,
                "host": c.host,
                "endpoint": c.endpoint,
                "segment": c.segment,
            }
            for c in clients
        ]
        if args.scenario == "eviction":
            run_eviction(args, clients, admin, work, check)
            return 0
        if args.scenario in ("backup_on_failure", "backup_on_slow"):
            run_backup_on_failure(
                args,
                clients,
                admin,
                work,
                check,
                stall=args.scenario == "backup_on_slow",
            )
            return 0

        # Each process writes its first replica into its own segment, named
        # explicitly (the strategy places an unnamed one anywhere); the second
        # must go to another host.
        keys = [f"layout-{i}-{j}" for i in range(4) for j in range(3)]
        for i, client in enumerate(clients):
            for j in range(3):
                key = f"layout-{i}-{j}"
                response = client.command(f"put {key} {client.segment}")
                check("put:" + key, response["ok"], response)
        replicas_expected = 1 if args.mode == "off" else 2
        # mem1_ssd2: the second memory replica goes once its owner offloaded
        # it and the read lease (500 ms, renewed by each query here) ended.
        memory_expected = 2 if args.mode == "mem2_ssd2" else 1

        def offloaded():
            placements = {key: observer.query(key) for key in keys}
            done = all(
                sum(r["type"] == "disk" for r in rs) == replicas_expected
                and (
                    args.mode != "mem1_ssd2"
                    or sum(r["type"] == "memory" for r in rs) == memory_expected
                )
                for rs in placements.values()
            )
            if not done and args.mode == "mem1_ssd2":
                # Past the lease the queries renewed.
                time.sleep(0.6)
            return placements if done else None

        placements = wait_for(offloaded, 70, "expected SSD replicas not established")
        (work / "placements.json").write_text(json.dumps(placements, indent=2))
        for key, replicas in placements.items():
            memory = [r for r in replicas if r["type"] == "memory"]
            disk = [r for r in replicas if r["type"] == "disk"]
            expected_writer = clients[int(key.split("-")[1])]
            valid = len(memory) == memory_expected and len(disk) == replicas_expected
            if args.mode == "mem1_ssd2":
                # One memory replica, the writer's; a disk on two hosts, one
                # of them the writer's.
                valid = (
                    valid
                    and memory[0]["endpoint"] == expected_writer.endpoint
                    and len({r["host"] for r in disk}) == 2
                    and memory[0]["host"] in {r["host"] for r in disk}
                )
            if args.mode == "mem2_ssd2":
                valid = (
                    valid
                    and len({r["host"] for r in memory}) == 2
                    and len({r["host"] for r in disk}) == 2
                )
                valid = valid and memory[0]["endpoint"] == expected_writer.endpoint
                valid = valid and {r["host"] for r in memory} == {
                    r["host"] for r in disk
                }
            check("placement:" + key, valid, replicas)
            check("healthy_read:" + key, reader.command("get " + key)["ok"], key)

        if args.mode == "mem1_ssd2":
            metrics = http(f"http://127.0.0.1:{admin}/metrics")
            dropped = metric(metrics, "master_mem1_ssd2_dropped_replicas_total")
            pending = metric(metrics, "master_mem1_ssd2_drop_pending_bytes")
            kept = metric(metrics, "master_mem1_ssd2_kept_replicas_total")
            check(
                "mem1_ssd2_dropped_each_second_replica",
                dropped == len(keys) and pending == 0 and not kept,
                {"dropped": dropped, "pending_bytes": pending, "kept": kept},
            )
        # --scenario placement ends here: the blocks below name theirs.

        if args.scenario in ("all", "regressions"):
            response = other.command("batch_same_node batch-same " + other.segment)
            check("batch_put_prefer_same_node", response["ok"], response)
            if args.mode == "mem2_ssd2":
                response = other.command(
                    "batch_upsert batch-upsert " + observer.segment
                )
                check("batch_upsert_control", response["ok"], response)
                response = other.command("upsert single-upsert " + observer.segment)
                check("single_upsert_control", response["ok"], response)

        if args.mode == "mem2_ssd2" and args.scenario in ("all", "recovery"):
            # The completed set proves durable 2x2 protection. This extra key
            # deliberately has an outstanding writer-side offload at SIGKILL.
            for attempt in range(3):
                pending = f"pending-offload-{attempt}"
                response = writer.command(f"put {pending} {writer.segment}")
                check("put_pending:" + pending, response["ok"], response)
                before = observer.query(pending)
                pending_at_kill = sum(
                    r["type"] == "memory" for r in before
                ) == 2 and not any(
                    r["type"] == "disk" and r["host"] == writer.host for r in before
                )
                if pending_at_kill:
                    break
            check("pending_offload_precondition", pending_at_kill, before)
            killed = time.monotonic()
            writer.process.send_signal(signal.SIGKILL)
            writer.process.wait(timeout=10)
            reader.send("get layout-0-0")
            # Query through a second process while the reader may still be
            # waiting for the first transfer to reach a terminal failure.
            time.sleep(max(0, killed + 5 - time.monotonic()))
            heartbeat = observer.query("layout-0-0")
            snapshot_5s = heartbeat

            def ordered(replicas):
                memory = [r for r in replicas if r["type"] == "memory"]
                disk = [r for r in replicas if r["type"] == "disk"]
                return (
                    len(memory) == 2
                    and memory[0]["lost_ms"] == 0
                    and memory[1]["lost_ms"] >= 3000
                    and len(disk) == 2
                    and disk[0]["lost_ms"] >= 3000
                    and disk[1]["lost_ms"] == 0
                )

            while not ordered(heartbeat) and time.monotonic() < killed + 6:
                time.sleep(0.1)
                heartbeat = observer.query("layout-0-0")
            check(
                "heartbeat_order_5s_with_1s_scheduling_tolerance",
                ordered(heartbeat),
                {
                    "elapsed_s": time.monotonic() - killed,
                    "snapshot_5s": snapshot_5s,
                    "replicas": heartbeat,
                },
            )
            # The read sent right after the kill goes to the replica the master
            # listed first, still the killed writer's: without read failover it
            # may fail, which is recorded, not checked. Once the master has
            # ordered by heartbeat (checked above), a new query picks the
            # surviving replica.
            response = reader.receive()
            check("read_right_after_sigkill_recorded", True, response)
            response = reader.command("get layout-0-0")
            check("read_after_heartbeat_order", response["ok"], response)
            master_before = http(f"http://127.0.0.1:{admin}/metrics")
            response = reader.command("put partial-put " + writer.segment)
            partial = observer.query("partial-put")
            master_after = http(f"http://127.0.0.1:{admin}/metrics")
            # YLT counter serialization omits an untouched zero (also documented
            # by MasterMetricManager::serialize_metrics). Normalize only the
            # pre-event value; a missing post-event counter must still fail.
            failed_raw_before = metric(
                master_before, "master_put_replica_write_failed_total"
            )
            failed_before = 0 if failed_raw_before is None else failed_raw_before
            failed_after = metric(master_after, "master_put_replica_write_failed_total")
            check(
                "partial_put_with_failed_replica_id",
                response["ok"]
                and sum(r["type"] == "memory" for r in partial) == 1
                and failed_after is not None
                and failed_after > failed_before,
                {
                    "put": response,
                    "replicas": partial,
                    "failed_raw_before": failed_raw_before,
                    "failed_before": failed_before,
                    "failed_after": failed_after,
                },
            )
            survivors = list(enumerate(clients[1:], start=1))
            protected_keys = keys + [pending, "partial-put"]
            for client_index, client in survivors:
                for key in protected_keys:
                    response = client.command("get " + key)
                    check(
                        f"read_during_fault:client{client_index}:{key}",
                        response["ok"],
                        response,
                    )
            dead_endpoints = {
                r["endpoint"]
                for r in placements["layout-0-0"]
                if r["host"] == writer.host
            }

            def swept():
                replicas = observer.query("layout-0-0")
                return (
                    replicas
                    if replicas
                    and all(r["endpoint"] not in dead_endpoints for r in replicas)
                    else None
                )

            cleaned = wait_for(
                swept, args.client_ttl + 20, "dead replicas remain after TTL/sweep"
            )
            wait_for(
                lambda: (
                    metric(
                        http(f"http://127.0.0.1:{admin}/metrics"),
                        "master_unmount_cleanup_targets",
                    )
                    == 0
                ),
                15,
                "unmount sweep did not finish",
            )
            metrics = http(f"http://127.0.0.1:{admin}/metrics")
            (work / "master-after-sweep.metrics").write_text(metrics)
            (work / "reader-after-fault.metrics").write_text(reader.metrics())
            check(
                "ttl_sweep",
                metric(metrics, "master_unmount_cleanup_targets") == 0,
                {"elapsed_s": time.monotonic() - killed, "replicas": cleaned},
            )
            for client_index, client in survivors:
                for key in protected_keys:
                    response = client.command("get " + key)
                    check(
                        f"read_after_sweep:client{client_index}:{key}",
                        response["ok"],
                        response,
                    )
            # Public APIs do not expose offloading_tasks. Upsert used to reject
            # a stranded task with OBJECT_HAS_REPLICATION_TASK until its 600s
            # reaper. Check well before that deadline, after live offload ends.
            wait_for(
                lambda: any(r["type"] == "disk" for r in observer.query(pending)),
                30,
                "surviving pending key did not offload",
            )
            response = reader.command("upsert " + pending)
            check(
                "pending_offload_cleanup_upsert_oracle",
                response["ok"] and pending_at_kill,
                {
                    "result": response,
                    "scope": "functional oracle; internal task count not exposed",
                },
            )
    except Exception as error:
        check("harness_completed", False, str(error))
    finally:
        for client in reversed(clients):
            client.stop()
        if master.poll() is None:
            master.kill()
        master.wait(timeout=10)
        master_log.close()
        result["passed"] = all(c["passed"] for c in result["checks"])
        (work / "report.json").write_text(json.dumps(result, indent=2) + "\n")
        print(
            json.dumps(
                {"report": str(work / "report.json"), "passed": result["passed"]}
            ),
            flush=True,
        )
    return 0 if result["passed"] else 1


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--build", type=Path, required=True)
    parser.add_argument(
        "--work-dir",
        type=Path,
        required=True,
        help="new directory; never reused or removed",
    )
    parser.add_argument(
        "--mode", choices=("mem2_ssd2", "mem1_ssd2", "off"), default="mem2_ssd2"
    )
    parser.add_argument(
        "--scenario",
        choices=(
            "all",
            "placement",
            "recovery",
            "regressions",
            "eviction",
            "backup_on_failure",
            "backup_on_slow",
        ),
        default="all",
    )
    parser.add_argument(
        "--allocation-strategy", choices=("random", "local_first"), default="random"
    )
    parser.add_argument("--client-ttl", type=int, default=30)
    parser.add_argument("--master-bin", type=Path)
    parser.add_argument("--driver-bin", type=Path)
    parser.add_argument(
        "--legacy-master",
        action="store_true",
        help="omit the new flag for baseline master; requires --mode off",
    )
    parser.add_argument("--no-build", action="store_true")
    args = parser.parse_args()
    if args.legacy_master and args.mode != "off":
        parser.error("--legacy-master requires --mode off")
    if (
        args.scenario in ("eviction", "backup_on_failure", "backup_on_slow")
        and args.mode != "mem2_ssd2"
    ):
        parser.error(f"--scenario {args.scenario} requires --mode mem2_ssd2")
    if args.mode == "mem1_ssd2" and args.scenario != "placement":
        parser.error("--mode mem1_ssd2 runs --scenario placement only")
    if args.client_ttl < 15:
        parser.error("--client-ttl must be >=15 for the 5s ordering/partial-put checks")
    args.build = args.build.resolve()
    args.master_bin = (
        args.master_bin or args.build / "mooncake-store/src/mooncake_master"
    ).resolve()
    args.driver_bin = (
        args.driver_bin or args.build / "mooncake-store/tests/cross_host_replica_driver"
    ).resolve()
    if not args.no_build:
        subprocess.run(
            [
                "cmake",
                "--build",
                str(args.build),
                "--parallel",
                "2",
                "--target",
                "mooncake_master",
                "cross_host_replica_driver",
            ],
            check=True,
        )
    return run(args)


if __name__ == "__main__":
    raise SystemExit(main())
