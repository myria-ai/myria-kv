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

"""Unit tests for the pre-upgrade client identity tool, on a fake /proc."""

from __future__ import annotations

import fcntl
import io
import json
import os
from pathlib import Path
import sys
import tempfile
import unittest
from contextlib import redirect_stderr, redirect_stdout


sys.path.insert(0, str(Path(__file__).resolve().parent))
import mooncake_client_identity_export as tool  # noqa: E402


HOST = "100.70.1.18"
LISTEN = "0A"
BOUND = "07"
ESTABLISHED = "01"


def tcp_line(
    slot: int, port: int, state: str, inode: int, ip_hex: str = "00000000"
) -> str:
    return (
        f"{slot:4d}: {ip_hex}:{port:04X} 00000000:0000 {state} "
        f"00000000:00000000 00:00000000 00000000     0        0 "
        f"{inode} 1 0000000000000000 100 0 0 10 0"
    )


class FakeHost:
    """A /proc with mooncake_client processes and the files they see."""

    def __init__(self, base: Path) -> None:
        self.proc = base / "proc"
        self.proc.mkdir()
        self.ticks = os.sysconf("SC_CLK_TCK")
        # The host booted 40 h ago.
        (self.proc / "uptime").write_text(f"{40 * 3600:.2f} 1.00\n")
        self.rootfs = base / "rootfs"
        (self.rootfs / "proc/sys/net/ipv4").mkdir(parents=True)
        (self.rootfs / "proc/sys/net/ipv4/ip_local_port_range").write_text(
            "32768\t60999\n"
        )
        self.next_inode = 1000

    def add_process(
        self,
        pid: int,
        flags: list,
        env: dict,
        sockets: list,
        comm: str = "mooncake_client",
        uptime_s: float = 35 * 3600,
    ) -> None:
        """sockets: (port, state) of the process's TCP sockets."""
        d = self.proc / str(pid)
        (d / "fd").mkdir(parents=True)
        (d / "net").mkdir()
        (d / "comm").write_text(comm + "\n")
        self.set_uptime(pid, uptime_s, comm)
        argv = ["/opt/mooncake/" + comm] + flags
        (d / "cmdline").write_bytes(b"\0".join(a.encode() for a in argv) + b"\0")
        (d / "environ").write_bytes(
            b"\0".join(f"{k}={v}".encode() for k, v in env.items()) + b"\0"
        )
        (d / "status").write_text(
            f"Uid:\t{os.getuid()}\t0\t0\t0\n" f"Gid:\t{os.getgid()}\t0\t0\t0\n"
        )
        os.symlink(self.rootfs, d / "root")
        lines = ["  sl  local_address rem_address   st ..."]
        for i, (port, state) in enumerate(sockets):
            inode = self.next_inode
            self.next_inode += 1
            os.symlink(f"socket:[{inode}]", d / "fd" / str(10 + i))
            lines.append(tcp_line(i, port, state, inode))
        # A socket of another process on the host, visible in the netns.
        lines.append(tcp_line(99, 50060, LISTEN, 999999))
        (d / "net/tcp").write_text("\n".join(lines) + "\n")
        os.symlink("/dev/null", d / "fd" / "0")

    def set_uptime(self, pid: int, uptime_s: float, comm: str = "mooncake_client"):
        start_ticks = int((40 * 3600 - uptime_s) * self.ticks)
        # Fields 3..21 before starttime (field 22); comm with a space.
        fields = ["S"] + ["0"] * 18 + [str(start_ticks), "0", "0"]
        (self.proc / str(pid) / "stat").write_text(
            f"{pid} ({comm} x) {' '.join(fields)}\n"
        )

    def ssd(self, path: str) -> Path:
        directory = self.rootfs / path.lstrip("/")
        directory.mkdir(parents=True, exist_ok=True)
        return directory


def master_answers(leader: str, segments: list, standby: str = "") -> dict:
    answers = {
        f"http://{leader}/role": b"leader",
        f"http://{leader}/get_segments_detail": json.dumps(
            {"total_segments": len(segments), "segments": segments}
        ).encode(),
    }
    if standby:
        answers[f"http://{standby}/role"] = b"standby"
    return answers


def segment(name: str, te: str, client_id: str, segment_id: str) -> dict:
    return {
        "segment_name": name,
        "segment_id": segment_id,
        "client_id": client_id,
        "te_endpoint": te,
        "status": "OK",
    }


PREFILL_ID = "10181946910053150041-5944405268689361288"
DECODE_ID = "7587441755682751478-16053385947311233178"


class ExportTest(unittest.TestCase):
    def setUp(self) -> None:
        self.tmp = tempfile.TemporaryDirectory()
        self.host = FakeHost(Path(self.tmp.name))
        self.env = {
            "MOONCAKE_OFFLOAD_FILE_STORAGE_PATH": "/data/ssd/prefill",
            "MOONCAKE_OFFLOAD_STORAGE_BACKEND_DESCRIPTOR": "bucket_storage_backend",
        }
        # The production layout: --port, --http_port, the transfer engine
        # handshake port, the offload RPC server on an ephemeral port, the
        # store client port bound but not listening, and connections.
        self.host.add_process(
            4001,
            [
                f"--host={HOST}",
                "--port=50052",
                "--enable_offload=true",
                "--http_port=9390",
                "--enable_http_server=true",
            ],
            self.env,
            [
                (50052, LISTEN),
                (9390, LISTEN),
                (16256, LISTEN),
                (41459, LISTEN),
                (13043, BOUND),
                (45000, ESTABLISHED),
            ],
        )
        self.ssd = self.host.ssd("/data/ssd/prefill")
        self.answers = master_answers(
            "10.0.0.2:9003",
            [
                segment(f"{HOST}:13043", f"{HOST}:16256", PREFILL_ID, "1-2"),
                segment("100.70.1.19:13001", "100.70.1.19:16256", DECODE_ID, "3-4"),
            ],
            standby="10.0.0.1:9003",
        )

    def tearDown(self) -> None:
        self.tmp.cleanup()

    def run_tool(self, *args: str) -> tuple:
        out, err = io.StringIO(), io.StringIO()

        def http_get(url: str) -> bytes:
            if url not in self.answers:
                raise OSError(f"connection refused: {url}")
            return self.answers[url]

        with redirect_stdout(out), redirect_stderr(err):
            rc = tool.main(
                ["--masters", "10.0.0.1:9003,10.0.0.2:9003", *args],
                proc=self.host.proc,
                http_get=http_get,
            )
        return rc, out.getvalue(), err.getvalue()

    def identity(self, directory: Path = None) -> dict:
        return json.loads(((directory or self.ssd) / tool.IDENTITY_FILE).read_text())

    def test_writes_the_identity_of_the_client(self) -> None:
        rc, _, err = self.run_tool("--port", "50052")
        self.assertEqual(rc, 0, err)
        identity = self.identity()
        self.assertEqual(identity["version"], 1)
        self.assertEqual(identity["source"], "preupgrade")
        self.assertEqual(identity["client_id"], PREFILL_ID)
        self.assertEqual(identity["host"], HOST)
        self.assertEqual(identity["offload_port"], 41459)
        self.assertEqual(identity["te_endpoint"], f"{HOST}:16256")
        self.assertEqual(
            identity["memory_segments"], [{"id": "1-2", "name": f"{HOST}:13043"}]
        )
        self.assertEqual(identity["retired_segments"], [])
        # Up for 35 h: its startup rescan is long done.
        self.assertTrue(identity["resync_complete"])
        self.assertFalse((self.ssd / (tool.IDENTITY_FILE + ".tmp")).exists())

    def test_dry_run_writes_nothing(self) -> None:
        rc, out, _ = self.run_tool("--port", "50052", "--dry-run")
        self.assertEqual(rc, 0)
        self.assertEqual(json.loads(out)["client_id"], PREFILL_ID)
        self.assertFalse((self.ssd / tool.IDENTITY_FILE).exists())

    def test_two_clients_on_a_host_are_told_apart_by_port(self) -> None:
        env = dict(self.env)
        env["MOONCAKE_OFFLOAD_FILE_STORAGE_PATH"] = "/data/ssd/decode"
        self.host.add_process(
            4002,
            [
                f"--host={HOST}",
                "--port=50053",
                "--enable_offload=true",
                "--http_port=9391",
            ],
            env,
            [(50053, LISTEN), (9391, LISTEN), (16877, LISTEN), (42663, LISTEN)],
        )
        decode_ssd = self.host.ssd("/data/ssd/decode")
        self.answers = master_answers(
            "10.0.0.2:9003",
            [
                segment(f"{HOST}:13043", f"{HOST}:16256", PREFILL_ID, "1-2"),
                segment(f"{HOST}:14059", f"{HOST}:16877", DECODE_ID, "5-6"),
            ],
        )

        rc, _, err = self.run_tool()
        self.assertEqual(rc, 1)
        self.assertIn("select one with --port", err)

        self.assertEqual(self.run_tool("--port", "50053")[0], 0)
        self.assertEqual(self.identity(decode_ssd)["client_id"], DECODE_ID)
        self.assertEqual(self.identity(decode_ssd)["offload_port"], 42663)
        self.assertFalse((self.ssd / tool.IDENTITY_FILE).exists())
        self.assertEqual(self.run_tool("--port", "50052")[0], 0)
        self.assertEqual(self.identity()["client_id"], PREFILL_ID)

    def test_ambiguous_offload_port_writes_nothing(self) -> None:
        self.host.add_process(
            4003,
            [f"--host={HOST}", "--port=50054", "--enable_offload=true"],
            self.env,
            [(50054, LISTEN), (16300, LISTEN), (40001, LISTEN), (40002, LISTEN)],
        )
        rc, _, err = self.run_tool("--port", "50054")
        self.assertEqual(rc, 1)
        self.assertIn("expected one listener in the ephemeral range", err)
        self.assertFalse((self.ssd / tool.IDENTITY_FILE).exists())

    def test_segments_of_two_client_ids_write_nothing(self) -> None:
        # A previous process on the same ports, not yet expired.
        self.answers = master_answers(
            "10.0.0.2:9003",
            [
                segment(f"{HOST}:13043", f"{HOST}:16256", PREFILL_ID, "1-2"),
                segment(f"{HOST}:13999", f"{HOST}:16256", DECODE_ID, "7-8"),
            ],
        )
        rc, _, err = self.run_tool("--port", "50052")
        self.assertEqual(rc, 1)
        self.assertIn("segments of 2 client_ids", err)
        self.assertFalse((self.ssd / tool.IDENTITY_FILE).exists())

    def test_no_matching_segment_writes_nothing(self) -> None:
        self.answers = master_answers(
            "10.0.0.2:9003",
            [segment("100.70.1.19:13001", "100.70.1.19:16256", DECODE_ID, "3-4")],
        )
        rc, _, err = self.run_tool("--port", "50052")
        self.assertEqual(rc, 1)
        self.assertIn("no memory segment", err)

    def test_no_leader_writes_nothing(self) -> None:
        self.answers = {"http://10.0.0.1:9003/role": b"standby"}
        rc, _, err = self.run_tool("--port", "50052")
        self.assertEqual(rc, 1)
        self.assertIn("no master leader", err)

    def test_recently_started_client_gets_a_rescan(self) -> None:
        self.host.set_uptime(4001, 5 * 60)
        rc, _, err = self.run_tool("--port", "50052")
        self.assertEqual(rc, 0, err)
        self.assertIn("started 5.0 min ago", err)
        self.assertFalse(self.identity()["resync_complete"])
        self.assertEqual(self.identity()["client_id"], PREFILL_ID)
        rc, _, err = self.run_tool("--port", "50052", "--min-uptime-minutes", "4")
        self.assertEqual(rc, 0, err)
        self.assertTrue(self.identity()["resync_complete"])

    def test_rescan_flag_writes_an_incomplete_registration(self) -> None:
        rc, _, err = self.run_tool("--port", "50052", "--rescan")
        self.assertEqual(rc, 0, err)
        self.assertFalse(self.identity()["resync_complete"])

    def test_unreadable_start_time_gets_a_rescan(self) -> None:
        (self.host.proc / "4001" / "stat").write_text("garbage")
        rc, _, err = self.run_tool("--port", "50052")
        self.assertEqual(rc, 0, err)
        self.assertIn("cannot read the client's start time", err)
        self.assertFalse(self.identity()["resync_complete"])

    def test_file_of_an_earlier_process_is_replaced(self) -> None:
        # Left by a client from before a rollback: another id.
        (self.ssd / tool.IDENTITY_FILE).write_text(
            json.dumps({"source": "client", "client_id": "9-9"})
        )
        rc, _, err = self.run_tool("--port", "50052")
        self.assertEqual(rc, 0, err)
        self.assertIn("warning: replacing", err)
        self.assertIn("client_id=9-9", err)
        self.assertEqual(self.identity()["client_id"], PREFILL_ID)

    def test_file_of_the_same_client_is_rewritten_quietly(self) -> None:
        self.assertEqual(self.run_tool("--port", "50052", "--rescan")[0], 0)
        rc, _, err = self.run_tool("--port", "50052")
        self.assertEqual(rc, 0, err)
        self.assertNotIn("warning: replacing", err)
        self.assertTrue(self.identity()["resync_complete"])

    def test_directory_of_a_running_new_client_is_left_alone(self) -> None:
        (self.ssd / tool.IDENTITY_FILE).write_text(
            json.dumps({"source": "client", "client_id": "9-9"})
        )
        fd = os.open(self.ssd / tool.LOCK_FILE, os.O_RDWR | os.O_CREAT, 0o644)
        try:
            fcntl.flock(fd, fcntl.LOCK_EX)
            rc, _, err = self.run_tool("--port", "50052")
        finally:
            os.close(fd)
        self.assertEqual(rc, 1)
        self.assertIn("a running client holds", err)
        self.assertEqual(self.identity()["client_id"], "9-9")
        # Unlocked (that client is gone), the file is replaced.
        self.assertEqual(self.run_tool("--port", "50052")[0], 0)
        self.assertEqual(self.identity()["client_id"], PREFILL_ID)

    def test_other_backends_are_refused(self) -> None:
        env = dict(self.env)
        env["MOONCAKE_OFFLOAD_STORAGE_BACKEND_DESCRIPTOR"] = (
            "offset_allocator_storage_backend"
        )
        self.host.add_process(
            4004,
            [f"--host={HOST}", "--port=50055", "--enable_offload=true"],
            env,
            [(50055, LISTEN), (16400, LISTEN), (40100, LISTEN)],
        )
        rc, _, err = self.run_tool("--port", "50055")
        self.assertEqual(rc, 1)
        self.assertIn("offset_allocator_storage_backend", err)

    def test_client_without_offload_is_refused(self) -> None:
        self.host.add_process(
            4005,
            [f"--host={HOST}", "--port=50056"],
            self.env,
            [(50056, LISTEN), (16500, LISTEN)],
        )
        rc, _, err = self.run_tool("--port", "50056")
        self.assertEqual(rc, 1)
        self.assertIn("--enable_offload", err)

    def test_configured_offload_port_is_used(self) -> None:
        self.host.add_process(
            4006,
            [
                f"--host={HOST}",
                "--port=50057",
                "--enable_offload=true",
                "--offload_rpc_port=18500",
            ],
            dict(self.env, MOONCAKE_OFFLOAD_FILE_STORAGE_PATH="/data/ssd/f"),
            [(50057, LISTEN), (16600, LISTEN), (18500, LISTEN), (40200, ESTABLISHED)],
        )
        fixed_ssd = self.host.ssd("/data/ssd/f")
        self.answers = master_answers(
            "10.0.0.2:9003",
            [segment(f"{HOST}:13100", f"{HOST}:16600", DECODE_ID, "9-1")],
        )
        self.assertEqual(self.run_tool("--port", "50057")[0], 0)
        self.assertEqual(self.identity(fixed_ssd)["offload_port"], 18500)


class FlagsTest(unittest.TestCase):
    def test_parses_gflags_forms(self) -> None:
        flags = tool.parse_flags(
            ["bin", "--host=h", "-port=1", "--a", "b", "--enable_offload"]
        )
        self.assertEqual(
            flags, {"host": "h", "port": "1", "a": "b", "enable_offload": "true"}
        )

    def test_strips_ports(self) -> None:
        self.assertEqual(tool.strip_port("10.0.0.1:123"), "10.0.0.1")
        self.assertEqual(tool.strip_port("10.0.0.1"), "10.0.0.1")
        self.assertEqual(tool.strip_port("[fe80::1]:123"), "[fe80::1]")


if __name__ == "__main__":
    unittest.main()
