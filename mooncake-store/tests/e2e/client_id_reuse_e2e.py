#!/usr/bin/env python3
"""End-to-end check of client_id reuse across a mooncake_client restart.

One mooncake_master and one SSD-owning mooncake_client, run as real
processes. A store client in a separate process puts keys on the owner's
segment; the owner offloads them to its SSD. The owner is killed with
SIGKILL and started again on the same SSD directory; the master's admin API
and the restarted owner's log say what happened. Each scenario checks its
expectations and exits non-zero on a mismatch.

Scenarios:
  reuse        the restarted owner reuses the client_id: the LOCAL_DISK
               replicas keep their owner and endpoint, no rescan, the old
               memory segment is unmounted, every key reads back
  tool         as reuse, for an owner that writes no identity file (a
               release before client_id reuse): the pre-upgrade tool writes
               it before the kill
  no_identity  no identity file: a new id and the full rescan
  ttl_expired  the old id expires before the restart: a new id, the full
               rescan, every key reads back

Scenarios that run three owners in turn, with --client-ttl (default 45 s)
and a wait for the expiries before the checks:
  rescan_expire      the restarted owner rescans under a new id; after the
                     old id expires, every key is still held, by the new id
                     (a master with P0-A; a master without it drops them)
  rollback           a new owner (writes its identity file), a release
                     before client_id reuse (--middle-owner-bin; ignores the
                     file, rescans under a new id), then a new owner again
                     within the first id's ttl: it reuses the first id,
                     which holds no replica any more; once the middle id
                     expires, the keys are gone (the accepted case of the
                     design, here reached by a rollback)
  tool_then_restart  the pre-upgrade tool runs, the old owner restarts on
                     its own before the upgrade (the middle owner), then the
                     upgraded owner starts within the first id's ttl: as
                     rollback on a master with P0-A; a master without it
                     keeps the replicas under the first id

Binaries default to the build's; mixed versions (an older master or first
owner) are given with --master-bin, --first-owner-bin, --middle-owner-bin
and --second-owner-bin. The store client always comes from the build's
Python module.

Example (the old release built in /tmp/old/build):
  client_id_reuse_e2e.py --build build --scenario tool \\
      --master-bin /tmp/old/build/mooncake-store/src/mooncake_master \\
      --first-owner-bin /tmp/old/build/mooncake-store/src/mooncake_client
"""

import argparse
import json
import os
import signal
import socket
import subprocess
import sys
import tempfile
import time
import urllib.request

N_KEYS = 40
VALUE_SIZE = 64 * 1024
REPO = os.path.abspath(os.path.join(os.path.dirname(__file__), "../../.."))
TOOL = os.path.join(REPO, "scripts", "mooncake_client_identity_export.py")
IDENTITY_FILE = "mooncake_client_identity.json"


def free_port():
    s = socket.socket()
    s.bind(("0.0.0.0", 0))
    port = s.getsockname()[1]
    s.close()
    return port


def http_json(url):
    with urllib.request.urlopen(url, timeout=10) as resp:
        return json.loads(resp.read())


class Cluster:
    def __init__(self, args, work, ttl):
        self.args = args
        self.work = work
        self.ssd = os.path.join(work, "ssd")
        os.makedirs(self.ssd)
        self.rpc, self.admin, self.meta = free_port(), free_port(), free_port()
        self.client_port = free_port()
        self.master = subprocess.Popen(
            [
                args.master_bin,
                f"--rpc_port={self.rpc}",
                f"--metrics_port={self.admin}",
                "--enable_offload=true",
                f"--client_ttl={ttl}",
                "--enable_http_metadata_server=true",
                f"--http_metadata_server_port={self.meta}",
                "--default_kv_lease_ttl=10",
            ],
            stdout=open(os.path.join(work, "master.log"), "w"),
            stderr=subprocess.STDOUT,
        )
        time.sleep(2)
        self.owner = None
        self.runs = 0

    def start_owner(self, binary):
        self.runs += 1
        log = os.path.join(self.work, f"owner{self.runs}.log")
        env = dict(os.environ)
        env.update(
            {
                "MOONCAKE_OFFLOAD_FILE_STORAGE_PATH": self.ssd,
                "MOONCAKE_OFFLOAD_STORAGE_BACKEND_DESCRIPTOR": "bucket_storage_backend",
                "MOONCAKE_OFFLOAD_TOTAL_SIZE_LIMIT_BYTES": str(1 << 30),
                "MOONCAKE_OFFLOAD_BUCKET_MAX_TOTAL_SIZE": str(1 << 30),
                "MOONCAKE_OFFLOAD_HEARTBEAT_INTERVAL_SECONDS": "1",
                "MOONCAKE_OFFLOAD_BUCKET_KEYS_LIMIT": "4",
            }
        )
        self.owner = subprocess.Popen(
            [
                binary,
                "--host=127.0.0.1",
                f"--master_server_address=127.0.0.1:{self.rpc}",
                "--metadata_server=P2PHANDSHAKE",
                "--protocol=tcp",
                "--global_segment_size=64MB",
                f"--port={self.client_port}",
                "--enable_offload=true",
            ],
            stdout=open(log, "w"),
            stderr=subprocess.STDOUT,
            env=env,
        )
        deadline = time.time() + 60
        while time.time() < deadline:
            text = open(log, errors="replace").read()
            if "Starting real client service" in text:
                return log
            if self.owner.poll() is not None:
                sys.exit(f"owner exited:\n{text[-3000:]}")
            time.sleep(0.5)
        sys.exit("owner did not start")

    def kill_owner(self):
        self.owner.send_signal(signal.SIGKILL)
        self.owner.wait()

    def segments(self):
        url = f"http://127.0.0.1:{self.admin}/get_segments_detail"
        return http_json(url)["segments"]

    def replicas(self, keys):
        url = f"http://127.0.0.1:{self.admin}/batch_query_keys?keys=" + ",".join(keys)
        data = http_json(url)["data"]
        disk = {k: data.get(k, {}).get("local_disk_values") or [] for k in keys}
        return disk

    def owner_ids(self):
        return {
            s["client_id"]
            for s in self.segments()
            if s["te_endpoint"].startswith("127.0.0.1:")
        }

    def new_owner_segment(self, known_ids):
        """The memory segment of an owner whose client_id is not in
        known_ids (dead owners' segments stay until their id expires)."""
        deadline = time.time() + 30
        while time.time() < deadline:
            for s in self.segments():
                if (
                    s["te_endpoint"].startswith("127.0.0.1:")
                    and s["client_id"] not in known_ids
                ):
                    return s
            time.sleep(0.5)
        sys.exit("no memory segment for a new owner id")

    def owner_segment_of_live(self, known_ids, reused_id=None):
        """The live owner's memory segment: the reused id's when it reused
        one (it unmounted that id's old segment), else a new id's."""
        deadline = time.time() + 30
        while time.time() < deadline:
            segments = [
                s for s in self.segments() if s["te_endpoint"].startswith("127.0.0.1:")
            ]
            for s in segments:
                if reused_id and s["client_id"] == reused_id:
                    return s
                if not reused_id and s["client_id"] not in known_ids:
                    return s
            time.sleep(0.5)
        sys.exit("no memory segment for the live owner")

    def owner_segment(self):
        deadline = time.time() + 20
        while time.time() < deadline:
            for s in self.segments():
                if s["te_endpoint"].startswith("127.0.0.1:"):
                    return s
            time.sleep(0.5)
        sys.exit("no memory segment for the owner")

    def stop(self):
        for p in (self.owner, self.master):
            if p and p.poll() is None:
                p.send_signal(signal.SIGKILL)
                p.wait()


def store_client(args, cluster, mode, keys, segment_name):
    """Puts or reads the keys from a separate store client process."""
    code = f"""
import sys, store
m = store.MooncakeDistributedStore()
if m.setup("127.0.0.1:{free_port()}", "P2PHANDSHAKE", 16 << 20, 16 << 20,
           "tcp", "", "127.0.0.1:{cluster.rpc}") != 0:
    print("result setup_failed"); sys.exit(2)
keys = {keys!r}
def value(k):
    return (k.encode() * ({VALUE_SIZE} // len(k) + 1))[:{VALUE_SIZE}]
if "{mode}" == "write":
    cfg = store.ReplicateConfig()
    cfg.replica_num = 1
    cfg.preferred_segment = sys.argv[1]
    print("result", sum(1 for k in keys if m.put(k, value(k), cfg) == 0))
else:
    print("result", sum(1 for k in keys if m.get(k) == value(k)))
m.close()
"""
    env = dict(os.environ)
    env["PYTHONPATH"] = os.path.join(args.build, "mooncake-integration")
    env["LD_LIBRARY_PATH"] = os.path.join(args.build, "mooncake-common")
    r = subprocess.run(
        [sys.executable, "-c", code, segment_name],
        env=env,
        capture_output=True,
        text=True,
        timeout=180,
    )
    lines = [line for line in r.stdout.splitlines() if line.startswith("result ")]
    if not lines or not lines[-1].split()[1].isdigit():
        sys.exit(
            f"store client {mode} failed:\n{r.stdout[-2000:]}\n" f"{r.stderr[-2000:]}"
        )
    return int(lines[-1].split()[1])


def wait_on_disk(cluster, keys, timeout=60):
    deadline = time.time() + timeout
    while time.time() < deadline:
        disk = cluster.replicas(keys)
        if all(disk[k] for k in keys):
            return disk
        time.sleep(1)
    disk = cluster.replicas(keys)
    sys.exit(f"{sum(1 for k in keys if disk[k])}/{len(keys)} keys on disk")


def run(args, work):
    ttl = 4 if args.scenario == "ttl_expired" else 300
    cluster = Cluster(args, work, ttl)
    keys = [f"reuse-{i}" for i in range(N_KEYS)]
    seen = {}
    try:
        cluster.start_owner(args.first_owner_bin)
        old = cluster.owner_segment()
        if store_client(args, cluster, "write", keys, old["segment_name"]) != N_KEYS:
            sys.exit("puts failed")
        before = wait_on_disk(cluster, keys)
        identity = os.path.join(cluster.ssd, IDENTITY_FILE)
        if args.scenario == "tool":
            if os.path.exists(identity):
                os.remove(identity)  # as an owner before client_id reuse
            r = subprocess.run(
                [
                    sys.executable,
                    "-I",
                    TOOL,
                    "--pid",
                    str(cluster.owner.pid),
                    "--masters",
                    f"127.0.0.1:{cluster.admin}",
                ],
                capture_output=True,
                text=True,
                timeout=60,
            )
            seen["tool_rc"] = r.returncode
            if r.returncode != 0:
                sys.exit(f"tool failed:\n{r.stderr}")
        cluster.kill_owner()
        if args.scenario == "no_identity" and os.path.exists(identity):
            os.remove(identity)
        if args.scenario == "ttl_expired":
            time.sleep(ttl + 6)

        log = cluster.start_owner(args.second_owner_bin)
        time.sleep(3)
        new = cluster.owner_segment()
        after = wait_on_disk(cluster, keys)
        text = open(log, errors="replace").read()
        seen.update(
            {
                "old_client_id": old["client_id"],
                "new_client_id": new["client_id"],
                "same_id": old["client_id"] == new["client_id"],
                "disk_owners": sorted({d["client_id"] for k in keys for d in after[k]}),
                "endpoint_kept": [
                    d["transport_endpoint"] for k in keys for d in before[k]
                ]
                == [d["transport_endpoint"] for k in keys for d in after[k]],
                "owner_segments": sum(
                    1
                    for s in cluster.segments()
                    if s["te_endpoint"].startswith("127.0.0.1:")
                ),
                "rescanned": "Starting background metadata rescan" in text,
                "reuse_result": [
                    line.split("result=", 1)[1].strip()
                    for line in text.splitlines()
                    if "client_identity: result=" in line
                ],
                "read_back": store_client(
                    args, cluster, "read", keys, new["segment_name"]
                ),
            }
        )
    finally:
        cluster.stop()
    return seen


def disk_owners(disk, keys):
    return sorted({d["client_id"] for k in keys for d in disk[k]})


def wait_owned_by(cluster, keys, client_id, timeout=60):
    """Until every key has a LOCAL_DISK replica of client_id, or the
    timeout (a master without P0-A never moves them)."""
    deadline = time.time() + timeout
    while time.time() < deadline:
        disk = cluster.replicas(keys)
        if all(any(d["client_id"] == client_id for d in disk[k]) for k in keys):
            return True
        time.sleep(0.5)
    return False


def log_facts(log):
    text = open(log, errors="replace").read()
    return {
        "rescanned": "Starting background metadata rescan" in text,
        "reuse_result": [
            line.split("result=", 1)[1].strip()
            for line in text.splitlines()
            if "client_identity: result=" in line
        ],
    }


def run_chain(args, work):
    """rescan_expire, rollback, tool_then_restart."""
    ttl = args.client_ttl
    cluster = Cluster(args, work, ttl)
    keys = [f"reuse-{i}" for i in range(N_KEYS)]
    identity = os.path.join(cluster.ssd, IDENTITY_FILE)
    seen = {"client_ttl": ttl}
    try:
        cluster.start_owner(args.first_owner_bin)
        first = cluster.owner_segment()
        seen["first_id"] = first["client_id"]
        if store_client(args, cluster, "write", keys, first["segment_name"]) != N_KEYS:
            sys.exit("puts failed")
        wait_on_disk(cluster, keys)
        seen["identity_after_first"] = os.path.exists(identity)
        if args.scenario == "tool_then_restart":
            r = subprocess.run(
                [
                    sys.executable,
                    "-I",
                    TOOL,
                    "--pid",
                    str(cluster.owner.pid),
                    "--masters",
                    f"127.0.0.1:{cluster.admin}",
                ],
                capture_output=True,
                text=True,
                timeout=60,
            )
            seen["tool_rc"] = r.returncode
            if r.returncode != 0:
                sys.exit(f"tool failed:\n{r.stderr}")
        known = {first["client_id"]}
        cluster.kill_owner()
        killed_first = time.time()

        if args.scenario == "rescan_expire":
            if os.path.exists(identity):
                os.remove(identity)
            log = cluster.start_owner(args.second_owner_bin)
            second = cluster.new_owner_segment(known)
            seen["second_id"] = second["client_id"]
            seen.update(log_facts(log))
            seen["moved_to_second_id"] = wait_owned_by(
                cluster, keys, second["client_id"]
            )
            time.sleep(max(0.0, killed_first + ttl + 10 - time.time()))
            last = second
        else:
            # The middle owner: an old release, which ignores the file.
            cluster.start_owner(args.middle_owner_bin)
            middle = cluster.new_owner_segment(known)
            seen["middle_id"] = middle["client_id"]
            known.add(middle["client_id"])
            seen["moved_to_middle_id"] = wait_owned_by(
                cluster, keys, middle["client_id"], timeout=15
            )
            cluster.kill_owner()
            killed_middle = time.time()
            log = cluster.start_owner(args.second_owner_bin)
            seen["third_started_after_first_kill_s"] = round(
                time.time() - killed_first, 1
            )
            seen.update(log_facts(log))
            reused = [
                r.split("client_id=", 1)[1]
                for r in seen["reuse_result"]
                if r.startswith("reused, client_id=")
            ]
            last = cluster.owner_segment_of_live(known, reused[0] if reused else None)
            seen["third_id"] = last["client_id"]
            time.sleep(max(0.0, killed_middle + ttl + 10 - time.time()))
        after = cluster.replicas(keys)
        seen.update(
            {
                "disk_owners_after_expiry": disk_owners(after, keys),
                "keys_without_disk_replica": sum(1 for k in keys if not after[k]),
                "read_back": store_client(
                    args, cluster, "read", keys, last["segment_name"]
                ),
            }
        )
    finally:
        cluster.stop()
    return seen


def check(scenario, seen):
    reused = {
        "same_id": True,
        "endpoint_kept": True,
        "owner_segments": 1,
        "rescanned": False,
        "read_back": N_KEYS,
        "disk_owners": [seen.get("old_client_id")],
    }
    expected = {
        "reuse": reused,
        "tool": reused,
        "no_identity": {"same_id": False, "rescanned": True},
        "ttl_expired": {
            "same_id": False,
            "rescanned": True,
            "read_back": N_KEYS,
            "disk_owners": [seen.get("new_client_id")],
        },
        # A master with P0-A; one without it drops the keys (P0-2).
        "rescan_expire": {
            "rescanned": True,
            "moved_to_second_id": True,
            "disk_owners_after_expiry": [seen.get("second_id")],
            "keys_without_disk_replica": 0,
            "read_back": N_KEYS,
        },
        # The design's accepted case, on a master with P0-A: the first id is
        # reused, its replicas went to the middle id, which then expired.
        "rollback": {
            "identity_after_first": True,
            "reuse_result": ["reused, client_id=" + str(seen.get("first_id"))],
            "rescanned": False,
            "keys_without_disk_replica": N_KEYS,
            "read_back": 0,
        },
        "tool_then_restart": {
            "tool_rc": 0,
            "reuse_result": ["reused, client_id=" + str(seen.get("first_id"))],
            "rescanned": False,
        },
    }[scenario]
    return {k: (seen.get(k), v) for k, v in expected.items() if seen.get(k) != v}


def main():
    parser = argparse.ArgumentParser(
        description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter
    )
    parser.add_argument("--build", required=True, help="the build directory")
    parser.add_argument(
        "--scenario",
        required=True,
        choices=[
            "reuse",
            "tool",
            "no_identity",
            "ttl_expired",
            "rescan_expire",
            "rollback",
            "tool_then_restart",
        ],
    )
    parser.add_argument(
        "--client-ttl",
        type=int,
        default=45,
        help="the master's --client_ttl in the three-owner scenarios",
    )
    parser.add_argument("--middle-owner-bin")
    parser.add_argument("--master-bin")
    parser.add_argument("--first-owner-bin")
    parser.add_argument("--second-owner-bin")
    parser.add_argument("--work-dir", help="kept for inspection when set")
    args = parser.parse_args()
    binaries = os.path.join(args.build, "mooncake-store", "src")
    args.master_bin = args.master_bin or os.path.join(binaries, "mooncake_master")
    args.first_owner_bin = args.first_owner_bin or os.path.join(
        binaries, "mooncake_client"
    )
    args.second_owner_bin = args.second_owner_bin or os.path.join(
        binaries, "mooncake_client"
    )
    args.middle_owner_bin = args.middle_owner_bin or os.path.join(
        binaries, "mooncake_client"
    )
    runner = (
        run_chain
        if args.scenario in ("rescan_expire", "rollback", "tool_then_restart")
        else run
    )

    if args.work_dir:
        os.makedirs(args.work_dir, exist_ok=True)
        seen = runner(args, args.work_dir)
    else:
        with tempfile.TemporaryDirectory() as work:
            seen = runner(args, work)
    mismatches = check(args.scenario, seen)
    print(
        json.dumps(
            {
                "scenario": args.scenario,
                "seen": seen,
                "mismatches": {
                    k: {"seen": s, "expected": e} for k, (s, e) in mismatches.items()
                },
            },
            indent=1,
        )
    )
    return 1 if mismatches else 0


if __name__ == "__main__":
    sys.exit(main())
