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

"""End-to-end regression tests for Myria-KV (Store v2) capabilities.

Runs purely on localhost over TCP (no RDMA hardware or internal cluster needed):
  1. Sidecar memory engine (`mooncake_memory_engine_v2`): verifies cached objects
     in the global memory segment survive a `mooncake_client_v2` restart.
  2. Multi-cluster master router (`mooncake_vnode_table` + `master-router`):
     verifies initial vnode table publish, scale-out transition with miss
     fallback to the previous cluster, and `--finish`.
  3. SSD read coalescing (`--read_coalesce=on`): verifies concurrent dummy
     client reads of SSD-only keys return identical bytes and expose coalescing
     metrics.
  4. Erasure coding (`--cross_host_replica_mode=mem1_ssd_ec2` with
     `--ec_fault_domain=process`): verifies stripe encoding across 3 client
     processes and degraded decode read after one data owner is killed.

Usage:
  python3 mooncake-wheel/tests/test_store_v2_e2e.py
  python3 mooncake-wheel/tests/test_store_v2_e2e.py --build-dir /path/to/build
"""

from __future__ import annotations

import argparse
import ctypes
import hashlib
import os
import shutil
import signal
import socket
import subprocess
import sys
import tempfile
import time
import unittest
import urllib.error
import urllib.request
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path

from mooncake.store import MooncakeDistributedStore

BUILD_DIR: Path | None = None
REQUIRE_ETCD: bool = False


def free_port() -> int:
    with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as sock:
        sock.bind(("127.0.0.1", 0))
        return sock.getsockname()[1]


def wait_for_port(port: int, timeout: float = 20.0, proc: subprocess.Popen | None = None) -> None:
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        if proc is not None and proc.poll() is not None:
            raise RuntimeError(f"process exited early with rc={proc.returncode} while waiting for port {port}")
        try:
            with socket.create_connection(("127.0.0.1", port), timeout=0.2):
                return
        except OSError:
            time.sleep(0.1)
    raise TimeoutError(f"127.0.0.1:{port} did not open within {timeout:.1f}s")


def wait_for_http(url: str, timeout: float = 20.0, proc: subprocess.Popen | None = None) -> str:
    deadline = time.monotonic() + timeout
    last_err: Exception | None = None
    while time.monotonic() < deadline:
        if proc is not None and proc.poll() is not None:
            raise RuntimeError(f"process exited early with rc={proc.returncode} while waiting for {url}")
        try:
            with urllib.request.urlopen(url, timeout=1.0) as resp:
                if resp.status == 200:
                    return resp.read().decode("utf-8", errors="replace")
        except Exception as exc:  # noqa: BLE001
            last_err = exc
        time.sleep(0.2)
    raise TimeoutError(f"{url} did not return HTTP 200 within {timeout:.1f}s (last error: {last_err})")


def fetch_metrics(port: int) -> str:
    with urllib.request.urlopen(f"http://127.0.0.1:{port}/metrics", timeout=2.0) as resp:
        return resp.read().decode("utf-8", errors="replace")


def parse_metric_sum(metrics_text: str, name: str, label_substr: str | None = None) -> float:
    total = 0.0
    found = False
    for line in metrics_text.splitlines():
        if not line or line.startswith("#"):
            continue
        if not line.startswith((name + " ", name + "{")):
            continue
        if label_substr is not None and label_substr not in line:
            continue
        parts = line.split()
        if len(parts) >= 2:
            total += float(parts[-1])
            found = True
    return total if found else 0.0


def wait_until(predicate, timeout: float, desc: str, interval: float = 0.25):
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        val = predicate()
        if val:
            return val
        time.sleep(interval)
    raise TimeoutError(f"Timed out after {timeout:.1f}s waiting for: {desc}")


def resolve_binary(name: str, build_rel_paths: tuple[str, ...]) -> str:
    if BUILD_DIR is not None:
        for rel in build_rel_paths:
            candidate = BUILD_DIR / rel
            if candidate.is_file() and os.access(candidate, os.X_OK):
                return str(candidate)
    found = shutil.which(name)
    if found:
        return found
    raise FileNotFoundError(
        f"Binary {name!r} not found in PATH"
        + (f" or build dir {BUILD_DIR}" if BUILD_DIR else "")
    )


def payload_for(key: str, size: int) -> bytes:
    seed = hashlib.sha256(key.encode("utf-8")).digest()
    repeats = (size + len(seed) - 1) // len(seed)
    return (seed * repeats)[:size]


def connect_dummy(port: int, local_buffer_mb: int = 32) -> MooncakeDistributedStore:
    store = MooncakeDistributedStore()
    rc = store.setup_dummy(
        256 * 1024 * 1024,
        local_buffer_mb * 1024 * 1024,
        f"127.0.0.1:{port}",
    )
    if rc != 0:
        raise RuntimeError(f"setup_dummy(127.0.0.1:{port}) failed with rc={rc}")
    return store


class ProcessGroup:
    """Tracks subprocesses for a test case and dumps log tails on failure."""

    def __init__(self, workdir: Path):
        self.workdir = workdir
        self._procs: list[tuple[str, subprocess.Popen, Path]] = []

    def spawn(self, name: str, cmd: list[str], env: dict[str, str] | None = None) -> subprocess.Popen:
        log_path = self.workdir / f"{name}.log"
        log_file = log_path.open("wb")
        proc = subprocess.Popen(
            cmd,
            stdout=log_file,
            stderr=subprocess.STDOUT,
            env=env,
        )
        log_file.close()
        self._procs.append((name, proc, log_path))
        return proc

    def stop(self, proc: subprocess.Popen, sig: int = signal.SIGTERM, timeout: float = 10.0) -> None:
        if proc.poll() is not None:
            return
        proc.send_signal(sig)
        try:
            proc.wait(timeout=timeout)
        except subprocess.TimeoutExpired:
            proc.kill()
            proc.wait(timeout=5.0)

    def stop_all(self) -> None:
        for _, proc, _ in reversed(self._procs):
            if proc.poll() is None:
                try:
                    proc.terminate()
                except OSError:
                    pass
        deadline = time.monotonic() + 8.0
        for _, proc, _ in reversed(self._procs):
            if proc.poll() is None:
                rem = max(0.2, deadline - time.monotonic())
                try:
                    proc.wait(timeout=rem)
                except subprocess.TimeoutExpired:
                    proc.kill()
                    proc.wait(timeout=3.0)

    def dump_logs(self, tail_lines: int = 40) -> str:
        chunks = []
        for name, _, log_path in self._procs:
            if not log_path.exists():
                continue
            lines = log_path.read_text(errors="replace").splitlines()
            chunks.append(f"--- {name}.log (last {min(tail_lines, len(lines))}/{len(lines)}) ---")
            chunks.extend(lines[-tail_lines:])
        return "\n".join(chunks)


class StoreV2E2ETest(unittest.TestCase):
    @classmethod
    def setUpClass(cls) -> None:
        cls.master_bin = resolve_binary(
            "mooncake_master",
            ("mooncake-store/src/mooncake_master",),
        )
        # Prefer explicit mooncake_client_v2 in build tree; wheel exposes it as mooncake_client.
        if BUILD_DIR is not None and (BUILD_DIR / "mooncake-store-v2/mooncake_client_v2").is_file():
            cls.client_bin = str(BUILD_DIR / "mooncake-store-v2/mooncake_client_v2")
        else:
            cls.client_bin = resolve_binary(
                "mooncake_client",
                ("mooncake-store-v2/mooncake_client_v2",),
            )
        cls.memory_engine_bin = resolve_binary(
            "mooncake_memory_engine_v2",
            ("mooncake-store-v2/mooncake_memory_engine_v2",),
        )
        cls.vnode_table_bin = resolve_binary(
            "mooncake_vnode_table",
            ("mooncake-store-v2/mooncake_vnode_table",),
        )
        cls.etcd_bin = shutil.which("etcd")

    def setUp(self) -> None:
        self._tmp = tempfile.TemporaryDirectory(prefix="myria_kv_v2_e2e_")
        self.workdir = Path(self._tmp.name)
        self.procs = ProcessGroup(self.workdir)

    def tearDown(self) -> None:
        self.procs.stop_all()
        self._tmp.cleanup()

    def _run_with_logs(self, fn):
        try:
            return fn()
        except Exception:
            print(self.procs.dump_logs(), file=sys.stderr)
            raise

    # ------------------------------------------------------------------
    # Scenario 1: Sidecar memory_engine_v2 survives real-client restart
    # ------------------------------------------------------------------
    def test_01_sidecar_memory_engine_survives_client_restart(self) -> None:
        def body():
            master_port = free_port()
            master_metrics_port = free_port()
            client_port = free_port()
            client_http_port = free_port()
            me_metrics_port = free_port()
            me_socket = self.workdir / "me.sock"
            le_dir = self.workdir / "le"
            le_dir.mkdir()

            master = self.procs.spawn(
                "master",
                [
                    self.master_bin,
                    f"--rpc_port={master_port}",
                    f"--metrics_port={master_metrics_port}",
                    "--default_kv_lease_ttl=500",
                    "--client_ttl=60",
                    "--enable_http_metadata_server=false",
                ],
            )
            wait_for_port(master_port, proc=master)

            client_cmd = [
                self.client_bin,
                f"--master_server_address=127.0.0.1:{master_port}",
                f"--host=127.0.0.1:{client_port}",
                f"--port={client_port}",
                "--protocol=tcp",
                f"--memory_engine_socket={me_socket}",
                f"--local_engine_path={le_dir}",
                "--local_engine_capacity_gb=1",
                "--enable_offloading=false",
                "--enable_http_server=true",
                f"--http_port={client_http_port}",
            ]
            client1 = self.procs.spawn("client1", client_cmd)
            wait_until(lambda: me_socket.exists(), 15.0, "memory_engine unix socket")

            me = self.procs.spawn(
                "memory_engine",
                [
                    self.memory_engine_bin,
                    "--size_gb=1",
                    "--numa_nodes=-1",
                    "--protocol=tcp",
                    "--host=127.0.0.1",
                    f"--socket={me_socket}",
                    f"--metrics_port={me_metrics_port}",
                    "--grace_ms=500",
                ],
            )
            wait_for_port(client_port, timeout=30.0, proc=client1)
            wait_for_http(f"http://127.0.0.1:{me_metrics_port}/health", timeout=30.0, proc=me)
            wait_for_http(f"http://127.0.0.1:{client_http_port}/health", timeout=30.0, proc=client1)

            # Write keys through real client #1 into sidecar memory engine.
            store1 = connect_dummy(client_port)
            expected = {f"sidecar_k_{i}": payload_for(f"sidecar_k_{i}", 65536) for i in range(16)}
            for key, data in expected.items():
                self.assertEqual(store1.put(key, data), 0, f"put failed for {key}")
            for key, data in expected.items():
                self.assertEqual(store1.get(key), data, f"initial get mismatch for {key}")
            store1.close()

            # Restart mooncake_client_v2 while mooncake_memory_engine_v2 stays alive.
            self.procs.stop(client1, signal.SIGTERM, timeout=15.0)
            self.assertIsNone(me.poll(), "memory_engine_v2 should remain alive across client restart")

            client2 = self.procs.spawn("client2", client_cmd)
            wait_for_port(client_port, timeout=30.0, proc=client2)
            wait_for_http(f"http://127.0.0.1:{client_http_port}/health", timeout=30.0, proc=client2)
            self.assertEqual(
                parse_metric_sum(fetch_metrics(client_http_port), "mooncake_client_id_reused"),
                1.0,
                "restarted client should reuse the persisted client ID",
            )

            # Verify every key written before the restart is still readable from memory.
            store2 = connect_dummy(client_port)
            for key, data in expected.items():
                self.assertEqual(store2.is_exist(key), 1, f"{key} lost across client restart")
                self.assertEqual(store2.get(key), data, f"{key} data mismatch after restart")
            store2.close()

        self._run_with_logs(body)

    # ------------------------------------------------------------------
    # Scenario 2: Multi-cluster master-router + mooncake_vnode_table
    # ------------------------------------------------------------------
    def test_02_multi_cluster_master_router_scale_out(self) -> None:
        if not self.etcd_bin:
            if REQUIRE_ETCD:
                self.fail("etcd binary not found in PATH (--require-etcd was set)")
            self.skipTest("etcd binary not installed; skipping multi-cluster master-router test")

        def body():
            etcd_client_port = free_port()
            etcd_peer_port = free_port()
            etcd_dir = self.workdir / "etcd"
            etcd = self.procs.spawn(
                "etcd",
                [
                    self.etcd_bin,
                    "--name=e2e-etcd",
                    f"--data-dir={etcd_dir}",
                    f"--listen-client-urls=http://127.0.0.1:{etcd_client_port}",
                    f"--advertise-client-urls=http://127.0.0.1:{etcd_client_port}",
                    f"--listen-peer-urls=http://127.0.0.1:{etcd_peer_port}",
                    f"--initial-advertise-peer-urls=http://127.0.0.1:{etcd_peer_port}",
                    f"--initial-cluster=e2e-etcd=http://127.0.0.1:{etcd_peer_port}",
                ],
            )
            wait_for_port(etcd_client_port, timeout=20.0, proc=etcd)

            etcd_ep = f"127.0.0.1:{etcd_client_port}"
            etcd_uri = f"etcd://{etcd_ep}"
            cid_a = "e2e_cluster_a"
            cid_b = "e2e_cluster_b"

            def start_ha_master(name: str, cid: str):
                rpc_port = free_port()
                repl_port = free_port()
                metrics_port = free_port()
                proc = self.procs.spawn(
                    name,
                    [
                        self.master_bin,
                        "--rpc_address=127.0.0.1",
                        f"--rpc_port={rpc_port}",
                        f"--metrics_port={metrics_port}",
                        "--enable_ha=true",
                        "--ha_backend_type=etcd",
                        f"--ha_backend_connstring={etcd_ep}",
                        f"--etcd_endpoints={etcd_ep}",
                        f"--cluster_id={cid}",
                        "--default_kv_lease_ttl=500",
                        "--client_ttl=60",
                        "--enable_http_metadata_server=false",
                        "--enable_snapshot=false",
                        "--enable_snapshot_restore=false",
                        f"--simple_ha_replication_port={repl_port}",
                    ],
                )
                wait_for_port(rpc_port, timeout=25.0, proc=proc)
                return proc, rpc_port

            start_ha_master("master_a", cid_a)
            start_ha_master("master_b", cid_b)

            port_a = free_port()
            le_a = self.workdir / "le_a"
            le_a.mkdir()
            client_a = self.procs.spawn(
                "client_a",
                [
                    self.client_bin,
                    f"--master_server_address={etcd_uri}",
                    f"--cluster_id={cid_a}",
                    f"--host=127.0.0.1:{port_a}",
                    f"--port={port_a}",
                    "--protocol=tcp",
                    "--global_segment_size=64MB",
                    f"--local_engine_path={le_a}",
                    "--local_engine_capacity_gb=1",
                    "--enable_offloading=false",
                ],
            )
            wait_for_port(port_a, timeout=30.0, proc=client_a)

            def run_vnode(*extra_args: str, stdin_text: str | None = None) -> subprocess.CompletedProcess:
                return subprocess.run(
                    [self.vnode_table_bin, *extra_args],
                    check=False,
                    input=stdin_text,
                    capture_output=True,
                    text=True,
                    timeout=20,
                )

            # Wait for cluster A to register on root etcd, then publish v1 table.
            def publish_v1():
                res = run_vnode(
                    f"--root={etcd_uri}",
                    f"--root_cluster_id={cid_a}",
                    cid_a,
                    "--publish",
                )
                return res if res.returncode == 0 else None

            res_v1 = wait_until(publish_v1, 25.0, "publish v1 vnode table for cluster_a")
            chk_v1 = run_vnode("--check", stdin_text=res_v1.stdout)
            self.assertEqual(chk_v1.returncode, 0, f"v1 table check failed: {chk_v1.stderr}")

            # Write initial keys while cluster_a owns 100% of vnodes.
            store_a = connect_dummy(port_a)
            initial_keys = {f"mr_init_{i}": payload_for(f"mr_init_{i}", 16384) for i in range(32)}
            for key, data in initial_keys.items():
                self.assertEqual(store_a.put(key, data), 0, f"put {key} failed")

            # Start client_b pointing at root cluster_a; it registers cluster_b as a candidate.
            port_b = free_port()
            le_b = self.workdir / "le_b"
            le_b.mkdir()
            client_b = self.procs.spawn(
                "client_b",
                [
                    self.client_bin,
                    f"--master_server_address={etcd_uri}",
                    f"--cluster_id={cid_b}",
                    f"--root_master_address={etcd_uri}",
                    f"--root_cluster_id={cid_a}",
                    f"--host=127.0.0.1:{port_b}",
                    f"--port={port_b}",
                    "--protocol=tcp",
                    "--global_segment_size=64MB",
                    f"--local_engine_path={le_b}",
                    "--local_engine_capacity_gb=1",
                    "--enable_offloading=false",
                ],
            )
            wait_for_port(port_b, timeout=30.0, proc=client_b)

            # Scale out: add cluster_b (enters transition with previous=cluster_a).
            def add_cluster_b():
                res = run_vnode(
                    f"--root={etcd_uri}",
                    f"--root_cluster_id={cid_a}",
                    f"--add={cid_b}",
                    "--publish",
                )
                return res if res.returncode == 0 else None

            res_v2 = wait_until(add_cluster_b, 25.0, "publish v2 transition table adding cluster_b")
            chk_v2 = run_vnode("--check", stdin_text=res_v2.stdout)
            self.assertEqual(chk_v2.returncode, 0, f"v2 table check failed: {chk_v2.stderr}")
            self.assertIn("in a transition", chk_v2.stderr)

            # Give clients a brief moment to watch the updated table, then verify:
            # (a) all pre-scale keys remain readable via previous-cluster fallback,
            # (b) new keys written during transition are readable from both clients.
            time.sleep(1.5)
            store_b = connect_dummy(port_b)
            for key, data in initial_keys.items():
                self.assertEqual(store_a.get(key), data, f"transition read via A failed for {key}")
                self.assertEqual(store_b.get(key), data, f"transition read via B failed for {key}")

            new_keys = {f"mr_after_{i}": payload_for(f"mr_after_{i}", 16384) for i in range(32)}
            for key, data in new_keys.items():
                self.assertEqual(store_b.put(key, data), 0, f"post-scale put failed for {key}")
            for key, data in new_keys.items():
                self.assertEqual(store_a.get(key), data, f"cross-cluster read via A failed for {key}")

            # Finish transition (drop `previous`).
            res_v3 = run_vnode(
                f"--root={etcd_uri}",
                f"--root_cluster_id={cid_a}",
                "--finish",
                "--publish",
            )
            self.assertEqual(res_v3.returncode, 0, f"--finish failed: {res_v3.stderr}")
            chk_v3 = run_vnode("--check", stdin_text=res_v3.stdout)
            self.assertEqual(chk_v3.returncode, 0, f"v3 table check failed: {chk_v3.stderr}")
            self.assertNotIn("in a transition", chk_v3.stderr)

            store_a.close()
            store_b.close()

        self._run_with_logs(body)

    # ------------------------------------------------------------------
    # Scenario 3: Concurrent SSD Read Coalescing (--read_coalesce=on)
    # ------------------------------------------------------------------
    def test_03_ssd_read_coalescing(self) -> None:
        def body():
            master_port = free_port()
            master_metrics_port = free_port()
            client_port = free_port()
            client_http_port = free_port()
            le_dir = self.workdir / "le_coalesce"
            le_dir.mkdir()

            master = self.procs.spawn(
                "master",
                [
                    self.master_bin,
                    f"--rpc_port={master_port}",
                    f"--metrics_port={master_metrics_port}",
                    "--default_kv_lease_ttl=500",
                    "--enable_offload=true",
                    "--offload_on_evict=true",
                    "--eviction_high_watermark_ratio=0.5",
                    "--eviction_ratio=0.6",
                    "--enable_http_metadata_server=false",
                ],
            )
            wait_for_port(master_port, proc=master)

            client = self.procs.spawn(
                "client",
                [
                    self.client_bin,
                    f"--master_server_address=127.0.0.1:{master_port}",
                    f"--host=127.0.0.1:{client_port}",
                    f"--port={client_port}",
                    "--protocol=tcp",
                    "--global_segment_size=32MB",
                    f"--local_engine_path={le_dir}",
                    "--local_engine_capacity_gb=1",
                    "--local_engine_bucket_max_mb=1",
                    "--local_engine_bucket_max_keys=4",
                    "--offload_heartbeat_s=1",
                    "--read_coalesce=on",
                    "--enable_http_server=true",
                    f"--http_port={client_http_port}",
                ],
            )
            wait_for_port(client_port, timeout=30.0, proc=client)
            wait_for_http(f"http://127.0.0.1:{client_http_port}/health", timeout=30.0, proc=client)

            writer = connect_dummy(client_port, local_buffer_mb=32)

            # Seed target keys (512 KiB each), then push enough filler keys to force
            # memory eviction + offload of target keys onto the SSD local engine.
            target_size = 512 * 1024
            targets = {f"rc_target_{i}": payload_for(f"rc_target_{i}", target_size) for i in range(12)}
            for key, data in targets.items():
                self.assertEqual(writer.put(key, data), 0, f"put {key} failed")

            # Wait past lease TTL so targets are eligible for eviction, then fill memory.
            time.sleep(1.0)
            filler_blob = b"F" * (512 * 1024)
            for i in range(64):
                writer.put(f"rc_filler_{i}", filler_blob)

            # Wait until local engine has flushed offloaded values to disk.
            def disk_has_offloaded():
                m = fetch_metrics(client_http_port)
                objs = parse_metric_sum(m, "mooncake_local_engine_objects")
                writes = parse_metric_sum(m, "mooncake_ssd_write_ops_total")
                return objs > 0 or writes > 0

            wait_until(disk_has_offloaded, 30.0, "local engine SSD offload completion")

            # Identify target keys that are still present (now on SSD) and read them
            # concurrently across 8 dummy clients to exercise read coalescing.
            alive_keys = [k for k in targets if writer.is_exist(k) == 1]
            self.assertGreater(len(alive_keys), 0, "expected target keys to survive on SSD tier")
            writer.close()

            def reader_worker(worker_id: int) -> None:
                st = connect_dummy(client_port, local_buffer_mb=32)
                spacing = 1024 * 1024  # 1 MiB stride >= target_size (512 KiB)
                total_buf_size = spacing * len(alive_keys)
                base_ptr = st.alloc_from_mem_pool(total_buf_size)
                self.assertNotEqual(base_ptr, 0, f"worker {worker_id} alloc_from_mem_pool failed")
                self.assertEqual(st.register_buffer(base_ptr, total_buf_size), 0)
                try:
                    raw = (ctypes.c_char * total_buf_size).from_address(base_ptr)
                    ptrs = [base_ptr + idx * spacing for idx in range(len(alive_keys))]
                    sizes = [spacing] * len(alive_keys)
                    for _ in range(4):
                        results = st.batch_get_into(alive_keys, ptrs, sizes)
                        self.assertEqual(len(results), len(alive_keys))
                        for idx, (key, got_len) in enumerate(zip(alive_keys, results)):
                            self.assertEqual(got_len, target_size, f"worker {worker_id} short read on {key}: {got_len}")
                            off = idx * spacing
                            self.assertEqual(
                                bytes(raw[off : off + got_len]),
                                targets[key],
                                f"worker {worker_id} corrupted bytes on {key}",
                            )
                finally:
                    st.unregister_buffer(base_ptr)
                    st.close()

            with ThreadPoolExecutor(max_workers=8) as pool:
                futs = [pool.submit(reader_worker, i) for i in range(8)]
                for f in futs:
                    f.result()

            metrics_text = fetch_metrics(client_http_port)
            self.assertIn("mooncake_client_get_coalesced_keys_total", metrics_text)

        self._run_with_logs(body)

    # ------------------------------------------------------------------
    # Scenario 4: EC (mem1_ssd_ec2) stripe encoding & degraded decode read
    # ------------------------------------------------------------------
    def test_04_ec_degraded_decode_read(self) -> None:
        def body():
            master_port = free_port()
            master_metrics_port = free_port()

            master = self.procs.spawn(
                "master",
                [
                    self.master_bin,
                    f"--rpc_port={master_port}",
                    f"--metrics_port={master_metrics_port}",
                    "--default_kv_lease_ttl=500",
                    "--client_ttl=5",
                    "--client_delist_s=60",
                    "--allocation_strategy=local_first",
                    "--enable_offload=true",
                    "--offload_on_evict=false",
                    "--cross_host_replica_mode=mem1_ssd_ec2",
                    "--ec_min_stripe_width=2",
                    "--ec_fault_domain=process",
                    "--enable_http_metadata_server=false",
                ],
            )
            wait_for_port(master_port, proc=master)

            clients = []
            ports = []
            http_ports = []
            for idx in range(3):
                cport = free_port()
                hport = free_port()
                le_dir = self.workdir / f"ec_le_{idx}"
                le_dir.mkdir()
                # Clients 0 and 1 provide DRAM + SSD for data writes; client 2
                # provides SSD only (--global_segment_size=0) so it never receives
                # spilled data writes and deterministically holds EC parity.
                seg_size = "64MB" if idx < 2 else "0"
                proc = self.procs.spawn(
                    f"ec_client_{idx}",
                    [
                        self.client_bin,
                        f"--master_server_address=127.0.0.1:{master_port}",
                        f"--host=127.0.0.1:{cport}",
                        f"--port={cport}",
                        "--protocol=tcp",
                        f"--global_segment_size={seg_size}",
                        f"--local_engine_path={le_dir}",
                        "--local_engine_capacity_gb=1",
                        "--local_engine_bucket_max_mb=1",
                        "--local_engine_bucket_max_keys=4",
                        "--offload_heartbeat_s=1",
                        "--enable_http_server=true",
                        f"--http_port={hport}",
                    ],
                )
                wait_for_port(cport, timeout=30.0, proc=proc)
                wait_for_http(f"http://127.0.0.1:{hport}/health", timeout=30.0, proc=proc)
                clients.append(proc)
                ports.append(cport)
                http_ports.append(hport)

            # Wait until master EC manager sees all 3 process fault domains alive.
            wait_until(
                lambda: parse_metric_sum(fetch_metrics(master_metrics_port), "master_ec_alive_domains") >= 3,
                30.0,
                "3 EC alive process fault domains",
            )

            # With local_first allocation, write batches through clients 0 and 1 only so
            # their SSD buckets form data members while client 2 holds parity.
            val_size = 512 * 1024
            written_by_client: list[dict[str, bytes]] = [{}, {}]
            stores = [connect_dummy(ports[0], local_buffer_mb=16), connect_dummy(ports[1], local_buffer_mb=16)]
            try:
                for round_idx in range(4):
                    for c_idx, st in enumerate(stores):
                        for j in range(12):
                            key = f"ec_r{round_idx}_c{c_idx}_k{j}"
                            data = payload_for(key, val_size)
                            if st.put(key, data) == 0:
                                written_by_client[c_idx][key] = data
                    time.sleep(1.0)
                    if (
                        parse_metric_sum(
                            fetch_metrics(master_metrics_port),
                            "master_ec_stripes",
                            'state="live"',
                        )
                        >= 1
                    ):
                        break

                wait_until(
                    lambda: parse_metric_sum(
                        fetch_metrics(master_metrics_port),
                        "master_ec_stripes",
                        'state="live"',
                    )
                    >= 1,
                    45.0,
                    "at least one live EC stripe formed",
                )
            finally:
                for st in stores:
                    st.close()

            # Pick the data-holding client with the most local SSD objects to kill so
            # we deterministically degrade a data member rather than the parity holder.
            c0_objs = parse_metric_sum(fetch_metrics(http_ports[0]), "mooncake_local_engine_objects")
            c1_objs = parse_metric_sum(fetch_metrics(http_ports[1]), "mooncake_local_engine_objects")
            victim_idx = 0 if c0_objs >= c1_objs else 1
            reader_idx = 1 - victim_idx

            self.procs.stop(clients[victim_idx], signal.SIGKILL, timeout=5.0)
            wait_until(
                lambda: parse_metric_sum(fetch_metrics(master_metrics_port), "master_ec_degraded_clients") >= 1
                and parse_metric_sum(fetch_metrics(master_metrics_port), "master_ec_degraded_bytes") > 0,
                30.0,
                "master_ec_degraded_clients >= 1 and master_ec_degraded_bytes > 0",
            )

            # Read keys originally written by the killed victim through the surviving
            # reader client; this exercises EC degraded decode read using surviving data
            # + parity on client 2.
            survivor = connect_dummy(ports[reader_idx], local_buffer_mb=16)
            try:
                decoded = 0
                for key, data in written_by_client[victim_idx].items():
                    if survivor.is_exist(key) == 1:
                        got = survivor.get(key)
                        self.assertEqual(got, data, f"EC degraded decode mismatch for {key}")
                        decoded += 1
                self.assertGreater(
                    decoded,
                    0,
                    "expected at least one key from the killed victim to be recovered via EC degraded decode",
                )
            finally:
                survivor.close()

        self._run_with_logs(body)


def main() -> int:
    global BUILD_DIR, REQUIRE_ETCD

    parser = argparse.ArgumentParser(description="Myria-KV Store v2 E2E regression tests")
    parser.add_argument(
        "--build-dir",
        type=Path,
        default=Path(os.environ["MOONCAKE_BUILD_DIR"]) if "MOONCAKE_BUILD_DIR" in os.environ else None,
        help="Optional CMake build directory containing binaries (defaults to PATH)",
    )
    parser.add_argument(
        "--require-etcd",
        action="store_true",
        help="Fail instead of skipping if etcd is not installed",
    )
    args, remaining = parser.parse_known_args()
    BUILD_DIR = args.build_dir.resolve() if args.build_dir else None
    REQUIRE_ETCD = args.require_etcd

    suite = unittest.defaultTestLoader.loadTestsFromTestCase(StoreV2E2ETest)
    if remaining:
        unittest.main(argv=[sys.argv[0], *remaining], verbosity=2)
        return 0
    result = unittest.TextTestRunner(verbosity=2).run(suite)
    return 0 if result.wasSuccessful() else 1


if __name__ == "__main__":
    raise SystemExit(main())
