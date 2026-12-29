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

"""Write the client identity file for a running mooncake_client before upgrade.

A mooncake_client restarted on the same SSD directory reuses the client_id of
the previous process when the directory holds an identity file, and skips the
full re-report of the objects on disk. Clients from this release on write the
file themselves. Older clients do not, and expose their client_id nowhere but
in their startup log; run this tool on the client's host shortly before
upgrading the client, so the upgraded process can reuse the id.

What it reads:
  - the process: /proc/<pid>/cmdline (--host, --port, --http_port),
    /proc/<pid>/environ (SSD directory, storage backend, transfer engine port
    range), and its TCP listeners (/proc/<pid>/net/tcp{,6} and fd links);
  - the master leader's admin API (--masters, the masters' --metrics_port):
    /role, then /get_segments_detail for the client's client_id and memory
    segments, matched on the client's transfer engine endpoint.

It writes <SSD directory>/mooncake_client_identity.json through
/proc/<pid>/root, so it can run on the host or inside the client's container.
It writes nothing and exits non-zero when any value is ambiguous: the
upgraded client then registers its disk again, as without this tool.

An existing identity file is replaced: an old client never writes one, so a
file found next to it describes an earlier process (a client from before a
rollback, an earlier run of this tool), and the running process is what the
upgraded one takes over. The one exception is a directory whose lock a
running client holds: that client is new, writes the file itself, and the
tool leaves it alone.

resync_complete tells the upgraded client whether it may skip its rescan of
the disk: true when the client has run for --min-uptime-minutes (its startup
rescan is long done), false otherwise or with --rescan. False still reuses the
id; the upgraded client then registers its disk again under it. Pass
--rescan when the masters lost their state (every client rescanning) within
that time: an old client's rescan after a master restart is not visible here.

Run it as root (or as the client's user), right before restarting the client.
If the client restarts in between, run it again.

Example:
  mooncake_client_identity_export.py --port 50052 \\
      --masters 100.70.1.18:9003,100.70.1.19:9003 --dry-run
"""

from __future__ import annotations

import argparse
import errno
import fcntl
import json
import os
from pathlib import Path
import sys
import time
from typing import Callable, Dict, List, Optional, Sequence, Set, Tuple
import urllib.request


IDENTITY_FILE = "mooncake_client_identity.json"
LOCK_FILE = ".mooncake_client.lock"
IDENTITY_VERSION = 1
CLIENT_COMM = "mooncake_client"
DEFAULT_CLIENT_PORT = 50052
DEFAULT_HTTP_PORT = 9300
DEFAULT_STORAGE_PATH = "/data/file_storage"
DEFAULT_TE_PORT_RANGE = (15000, 17000)
DEFAULT_EPHEMERAL_RANGE = (32768, 60999)
# A full disk (about 14 M keys) registers in a few minutes.
DEFAULT_MIN_UPTIME_MINUTES = 30
TCP_LISTEN = "0A"
TCP_CLOSE = "07"  # bound, not listening


class ToolError(Exception):
    """A value could not be determined unambiguously; nothing is written."""


# ---- the process -----------------------------------------------------------


def read_text(path: Path) -> str:
    return path.read_text(encoding="utf-8", errors="replace")


def read_cmdline(proc: Path, pid: int) -> List[str]:
    raw = (proc / str(pid) / "cmdline").read_bytes()
    return [a.decode("utf-8", "replace") for a in raw.split(b"\0") if a]


def parse_flags(argv: Sequence[str]) -> Dict[str, str]:
    """gflags: --name=value, -name=value, --name value, --name (true)."""
    flags: Dict[str, str] = {}
    i = 1
    while i < len(argv):
        arg = argv[i]
        if arg.startswith("-"):
            name = arg.lstrip("-")
            if "=" in name:
                key, value = name.split("=", 1)
                flags[key] = value
            elif i + 1 < len(argv) and not argv[i + 1].startswith("-"):
                flags[name] = argv[i + 1]
                i += 1
            else:
                flags[name] = "true"
        i += 1
    return flags


def read_environ(proc: Path, pid: int) -> Dict[str, str]:
    raw = (proc / str(pid) / "environ").read_bytes()
    env: Dict[str, str] = {}
    for entry in raw.split(b"\0"):
        if b"=" in entry:
            key, value = entry.split(b"=", 1)
            env[key.decode("utf-8", "replace")] = value.decode("utf-8", "replace")
    return env


def is_client_process(proc: Path, pid: int) -> bool:
    try:
        if read_text(proc / str(pid) / "comm").strip() == CLIENT_COMM:
            return True
        argv = read_cmdline(proc, pid)
    except OSError:
        return False
    return bool(argv) and os.path.basename(argv[0]) == CLIENT_COMM


def client_port_of(flags: Dict[str, str]) -> int:
    return int(flags.get("port", DEFAULT_CLIENT_PORT))


def find_client(proc: Path, port: Optional[int], pid: Optional[int]) -> int:
    if pid is not None:
        if not is_client_process(proc, pid):
            raise ToolError(f"process {pid} is not a {CLIENT_COMM}")
        return pid
    matches = []
    for entry in proc.iterdir():
        if not entry.name.isdigit():
            continue
        candidate = int(entry.name)
        if not is_client_process(proc, candidate):
            continue
        try:
            flags = parse_flags(read_cmdline(proc, candidate))
        except OSError:
            continue
        if port is None or client_port_of(flags) == port:
            matches.append(candidate)
    if not matches:
        raise ToolError(
            f"no {CLIENT_COMM} process" + (f" with --port={port}" if port else "")
        )
    if len(matches) > 1:
        raise ToolError(
            f"{len(matches)} {CLIENT_COMM} processes "
            f"({', '.join(map(str, sorted(matches)))}); "
            "select one with --port or --pid"
        )
    return matches[0]


def socket_inodes(proc: Path, pid: int) -> Set[str]:
    inodes = set()
    fd_dir = proc / str(pid) / "fd"
    for fd in fd_dir.iterdir():
        try:
            target = os.readlink(fd)
        except OSError:
            continue
        if target.startswith("socket:[") and target.endswith("]"):
            inodes.add(target[len("socket:[") : -1])
    return inodes


def bound_ports(proc: Path, pid: int) -> Dict[int, str]:
    """Local TCP ports of the process's listening or bound-only sockets,
    with their state (LISTEN "0A" or bound "07")."""
    inodes = socket_inodes(proc, pid)
    ports: Dict[int, str] = {}
    for name in ("tcp", "tcp6"):
        path = proc / str(pid) / "net" / name
        if not path.exists():
            continue
        for line in read_text(path).splitlines()[1:]:
            fields = line.split()
            if len(fields) < 10 or fields[9] not in inodes:
                continue
            state = fields[3]
            if state not in (TCP_LISTEN, TCP_CLOSE):
                continue
            port = int(fields[1].rsplit(":", 1)[1], 16)
            if port == 0:
                continue
            if ports.get(port) != TCP_LISTEN:
                ports[port] = state
    return ports


def ephemeral_range(proc: Path, pid: int) -> Tuple[int, int]:
    for path in (
        proc / str(pid) / "root" / "proc/sys/net/ipv4/" "ip_local_port_range",
        proc / "sys/net/ipv4/ip_local_port_range",
    ):
        try:
            low, high = read_text(path).split()[:2]
            return int(low), int(high)
        except (OSError, ValueError):
            continue
    return DEFAULT_EPHEMERAL_RANGE


def te_port_range(env: Dict[str, str]) -> Tuple[int, int]:
    low = env.get("MC_MIN_RPC_PORT", env.get("MC_MIN_PRC_PORT"))
    high = env.get("MC_MAX_RPC_PORT")
    try:
        low_port = int(low) if low else DEFAULT_TE_PORT_RANGE[0]
        high_port = int(high) if high else DEFAULT_TE_PORT_RANGE[1]
    except ValueError:
        return DEFAULT_TE_PORT_RANGE
    if 1024 < low_port < high_port < 65536:
        return low_port, high_port
    return DEFAULT_TE_PORT_RANGE


def strip_port(host: str) -> str:
    if host.startswith("["):
        return host[: host.index("]") + 1]
    if host.count(":") == 1:
        return host.split(":", 1)[0]
    return host


# ---- the master --------------------------------------------------------------


HttpGet = Callable[[str], bytes]


def default_http_get(url: str) -> bytes:
    with urllib.request.urlopen(url, timeout=10) as resp:
        return resp.read()


def find_leader(masters: Sequence[str], http_get: HttpGet) -> str:
    seen = []
    for master in masters:
        try:
            body = http_get(f"http://{master}/role").decode().strip()
        except Exception as exc:  # noqa: BLE001 - report and try the next one
            seen.append(f"{master}: {exc}")
            continue
        role = body
        if body.startswith("{"):
            role = str(json.loads(body).get("role", ""))
        seen.append(f"{master}: {role}")
        if role == "leader":
            return master
    raise ToolError("no master leader among " + "; ".join(seen))


def segments_detail(leader: str, http_get: HttpGet) -> List[dict]:
    data = json.loads(http_get(f"http://{leader}/get_segments_detail"))
    if "segments" not in data:
        raise ToolError(
            f"unexpected /get_segments_detail answer from "
            f"{leader}: {str(data)[:200]}"
        )
    return data["segments"]


# ---- the identity ------------------------------------------------------------


def build_identity(
    proc: Path,
    pid: int,
    masters: Sequence[str],
    http_get: HttpGet,
    log: Callable[[str], None],
) -> Tuple[dict, str]:
    """Returns (identity, SSD directory as the client sees it)."""
    argv = read_cmdline(proc, pid)
    flags = parse_flags(argv)
    env = read_environ(proc, pid)
    log(f"process: pid={pid} {' '.join(argv)[:300]}")

    if flags.get("enable_offload", "false").lower() not in ("true", "1", "yes"):
        raise ToolError("the client runs without --enable_offload")
    if flags.get("start_offload_rpc_server", "true").lower() in ("false", "0", "no"):
        raise ToolError("the client runs without the offload RPC server")
    backend = env.get(
        "MOONCAKE_OFFLOAD_STORAGE_BACKEND_DESCRIPTOR", "bucket_storage_backend"
    )
    if backend != "bucket_storage_backend":
        raise ToolError(
            f"storage backend {backend}: only "
            "bucket_storage_backend keeps its objects across a "
            "restart"
        )
    ssd_dir = env.get("MOONCAKE_OFFLOAD_FILE_STORAGE_PATH", DEFAULT_STORAGE_PATH)
    host = strip_port(flags.get("host", ""))
    if not host or host == "0.0.0.0":
        raise ToolError(f"cannot use --host={flags.get('host', '')}")
    log(f"host={host} ssd_dir={ssd_dir} (MOONCAKE_OFFLOAD_FILE_STORAGE_PATH)")

    ports = bound_ports(proc, pid)
    listening = sorted(p for p, s in ports.items() if s == TCP_LISTEN)
    log(
        f"listening ports: {listening}; bound only: "
        f"{sorted(p for p, s in ports.items() if s != TCP_LISTEN)}"
    )

    # The offload RPC server: --offload_rpc_port when the client has one,
    # otherwise the one listener in the ephemeral range (port 0 asks the OS
    # for an ephemeral port).
    excluded = {client_port_of(flags), int(flags.get("http_port", DEFAULT_HTTP_PORT))}
    configured = int(flags.get("offload_rpc_port", "0") or 0)
    if configured and configured in listening:
        offload_port = configured
        log(f"offload_port={offload_port} (--offload_rpc_port)")
    else:
        low, high = ephemeral_range(proc, pid)
        candidates = [p for p in listening if low <= p <= high and p not in excluded]
        if len(candidates) != 1:
            raise ToolError(
                f"expected one listener in the ephemeral range "
                f"{low}-{high} (the offload RPC server), found "
                f"{candidates}"
            )
        offload_port = candidates[0]
        log(f"offload_port={offload_port} (only listener in {low}-{high})")

    leader = find_leader(masters, http_get)
    segments = segments_detail(leader, http_get)
    # The client's memory segments: their transfer engine endpoint (P2P
    # handshake) or name (the store client port) is a port this process
    # holds. Ports are exclusive on the host, so only this process's
    # segments, or a dead predecessor's still on the master, can match.
    own = {f"{host}:{p}" for p in ports}
    low_te, high_te = te_port_range(env)
    matched = [
        s
        for s in segments
        if s.get("te_endpoint") in own or s.get("segment_name") in own
    ]
    client_ids = sorted({s["client_id"] for s in matched})
    if not matched:
        raise ToolError(
            f"no memory segment on {leader} matches this "
            f"client's ports {sorted(own)}"
        )
    if len(client_ids) != 1:
        raise ToolError(
            f"segments of {len(client_ids)} client_ids match "
            f"this client: {client_ids} (a previous process may "
            "not have expired yet; retry later)"
        )
    te_endpoints = sorted({s["te_endpoint"] for s in matched})
    if len(te_endpoints) != 1:
        raise ToolError(
            f"the client's segments have {len(te_endpoints)} "
            f"transfer engine endpoints: {te_endpoints}"
        )
    te_port = int(te_endpoints[0].rsplit(":", 1)[1])
    if not (low_te <= te_port <= high_te) and te_port not in listening:
        log(f"note: transfer engine port {te_port} is outside {low_te}-" f"{high_te}")
    log(
        f"leader={leader} client_id={client_ids[0]} "
        f"te_endpoint={te_endpoints[0]} segments="
        f"{[s['segment_name'] for s in matched]}"
    )

    identity = {
        "version": IDENTITY_VERSION,
        "source": "preupgrade",
        "client_id": client_ids[0],
        "host": host,
        "offload_port": offload_port,
        "te_endpoint": te_endpoints[0],
        "memory_segments": [
            {"id": s["segment_id"], "name": s["segment_name"]} for s in matched
        ],
        "retired_segments": [],
        "resync_complete": False,
        "written_at_ms": int(time.time() * 1000),
        "written_by": "mooncake_client_identity_export",
        "pid": pid,
    }
    return identity, ssd_dir


def process_uptime_seconds(proc: Path, pid: int) -> Optional[float]:
    """Seconds since the process started, or None when it cannot be read."""
    try:
        stat = read_text(proc / str(pid) / "stat")
        # The fields after "(comm)"; comm may hold spaces and parentheses.
        fields = stat[stat.rindex(")") + 2 :].split()
        start_ticks = int(fields[19])  # field 22, starttime
        boot_uptime = float(read_text(proc / "uptime").split()[0])
        return boot_uptime - start_ticks / os.sysconf("SC_CLK_TCK")
    except (OSError, ValueError, IndexError):
        return None


def directory_locked(directory: Path) -> bool:
    """Whether a running client holds the SSD directory's lock."""
    try:
        fd = os.open(directory / LOCK_FILE, os.O_RDONLY | os.O_CLOEXEC)
    except FileNotFoundError:
        return False
    try:
        fcntl.flock(fd, fcntl.LOCK_EX | fcntl.LOCK_NB)
    except OSError as exc:
        if exc.errno in (errno.EWOULDBLOCK, errno.EAGAIN):
            return True
        raise
    finally:
        os.close(fd)  # also releases a lock taken above
    return False


def process_ids(proc: Path, pid: int) -> Tuple[int, int]:
    uid = gid = -1
    for line in read_text(proc / str(pid) / "status").splitlines():
        if line.startswith("Uid:"):
            uid = int(line.split()[1])
        elif line.startswith("Gid:"):
            gid = int(line.split()[1])
    return uid, gid


def write_identity(
    proc: Path,
    pid: int,
    ssd_dir: str,
    identity: dict,
    log: Callable[[str], None],
) -> Path:
    directory = proc / str(pid) / "root" / ssd_dir.lstrip("/")
    if not directory.is_dir():
        raise ToolError(f"{directory} is not a directory")
    if directory_locked(directory):
        raise ToolError(
            f"a running client holds {directory / LOCK_FILE}: it is a "
            "client of this release or later, which writes the identity "
            "file itself"
        )
    path = directory / IDENTITY_FILE
    if path.exists():
        try:
            existing = json.loads(read_text(path))
            previous = existing.get("client_id")
            source = existing.get("source")
        except (OSError, ValueError, AttributeError):
            previous, source = None, "unreadable"
        if previous != identity["client_id"]:
            # Left by an earlier process: a client from before a rollback,
            # or a run of this tool before the old client restarted.
            log(
                f"warning: replacing {path} (source={source}, "
                f"client_id={previous}): it is not the running client's"
            )
    uid, gid = process_ids(proc, pid)
    tmp = directory / (IDENTITY_FILE + ".tmp")
    data = (json.dumps(identity, indent=1) + "\n").encode()
    fd = os.open(tmp, os.O_WRONLY | os.O_CREAT | os.O_TRUNC, 0o644)
    try:
        os.write(fd, data)
        os.fsync(fd)
    finally:
        os.close(fd)
    if uid >= 0 and os.geteuid() == 0:
        os.chown(tmp, uid, gid)
    os.replace(tmp, path)
    dir_fd = os.open(directory, os.O_RDONLY)
    try:
        os.fsync(dir_fd)
    finally:
        os.close(dir_fd)
    return path


def main(
    argv: Optional[Sequence[str]] = None,
    proc: Path = Path("/proc"),
    http_get: HttpGet = default_http_get,
) -> int:
    parser = argparse.ArgumentParser(
        description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter
    )
    target = parser.add_mutually_exclusive_group()
    target.add_argument(
        "--port",
        type=int,
        help="the client's --port (default 50052); selects "
        "the client when a host runs several",
    )
    target.add_argument("--pid", type=int, help="the client's pid")
    parser.add_argument(
        "--masters",
        required=True,
        help="comma-separated master admin addresses " "(host:metrics_port)",
    )
    parser.add_argument(
        "--dry-run",
        action="store_true",
        help="print what would be written; write nothing",
    )
    parser.add_argument(
        "--min-uptime-minutes",
        type=float,
        default=DEFAULT_MIN_UPTIME_MINUTES,
        help="write resync_complete=true only when the client has run this "
        f"long (default {DEFAULT_MIN_UPTIME_MINUTES}); its startup rescan is "
        "then done",
    )
    parser.add_argument(
        "--rescan",
        action="store_true",
        help="write resync_complete=false whatever the uptime: the upgraded "
        "client reuses the id and registers its disk again. Use it when the "
        "masters lost their state recently",
    )
    parser.add_argument(
        "--force",
        action="store_true",
        help="accepted for compatibility; an existing file is always replaced",
    )
    args = parser.parse_args(argv)

    def log(message: str) -> None:
        print(message, file=sys.stderr)

    masters = [m.strip() for m in args.masters.split(",") if m.strip()]
    try:
        pid = find_client(proc, args.port, args.pid)
        identity, ssd_dir = build_identity(proc, pid, masters, http_get, log)
        uptime = process_uptime_seconds(proc, pid)
        if args.rescan:
            log("resync_complete=false (--rescan)")
        elif uptime is None:
            log(
                "warning: cannot read the client's start time; writing "
                "resync_complete=false"
            )
        elif uptime < args.min_uptime_minutes * 60:
            log(
                f"warning: the client started {uptime / 60:.1f} min ago, "
                f"under {args.min_uptime_minutes:g} min: its rescan may not "
                "be done; writing resync_complete=false (the upgraded client "
                "reuses the id and registers its disk again)"
            )
        else:
            identity["resync_complete"] = True
            log(f"client up {uptime / 60:.0f} min: resync_complete=true")
        if args.dry_run:
            print(json.dumps(identity, indent=1))
            log(f"dry run: would write {ssd_dir}/{IDENTITY_FILE}")
            return 0
        path = write_identity(proc, pid, ssd_dir, identity, log)
        log(f"wrote {path}")
        print(json.dumps(identity, indent=1))
        return 0
    except ToolError as exc:
        log(f"error: {exc}; nothing written")
        return 1
    except (OSError, ValueError, KeyError) as exc:
        log(f"error: {type(exc).__name__}: {exc}; nothing written")
        return 1


if __name__ == "__main__":
    sys.exit(main())
