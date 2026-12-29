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

"""Smoke test verifying Myria-KV CLI entry points are installed and runnable."""

import shutil
import subprocess
import sys
import time

REQUIRED_ENTRY_POINTS = (
    "mooncake_master",
    "mooncake_client",
    "mooncake_memory_engine_v2",
    "mooncake_vnode_table",
    "transfer_engine_bench",
)

VERSION_CHECK_ENTRY_POINTS = (
    "mooncake_master",
    "mooncake_client",
    "mooncake_memory_engine_v2",
    "mooncake_vnode_table",
)


def test_entry_point_installed():
    """Verify all expected CLI entry points exist in PATH and report version."""
    ok = True
    for name in REQUIRED_ENTRY_POINTS:
        path = shutil.which(name)
        if not path:
            print(f"❌ {name} entry point not found in PATH")
            ok = False
        else:
            print(f"✅ {name} entry point found at: {path}")

    if not ok:
        return False

    for name in VERSION_CHECK_ENTRY_POINTS:
        res = subprocess.run(
            [name, "--version"],
            check=False,
            capture_output=True,
            text=True,
            timeout=15,
        )
        output = (res.stdout + res.stderr).strip()
        if res.returncode != 0:
            print(f"❌ {name} --version failed (rc={res.returncode}): {output}")
            ok = False
        else:
            print(f"✅ {name} --version: {output.splitlines()[0] if output else 'ok'}")

    return ok


def test_run_master_and_client():
    """Start mooncake_master and connect mooncake_client over TCP."""
    master_proc = None
    client_proc = None
    try:
        # Non-default ports avoid collisions with other processes in the CI job.
        master_proc = subprocess.Popen(
            [
                "mooncake_master",
                "--port=61351",
                "--max_threads=2",
                "--metrics_port=19003",
            ],
            stdout=subprocess.PIPE,
            stderr=subprocess.PIPE,
        )
        time.sleep(2)

        if master_proc.poll() is not None:
            stdout, stderr = master_proc.communicate()
            print("❌ mooncake_master failed to start")
            print(f"stdout: {stdout.decode(errors='replace')}")
            print(f"stderr: {stderr.decode(errors='replace')}")
            return False

        print("✅ mooncake_master started successfully")

        client_proc = subprocess.Popen(
            [
                "mooncake_client",
                "--master_server_address=127.0.0.1:61351",
                "--host=127.0.0.1",
                "--protocol=tcp",
                "--port=61352",
                "--global_segment_size=64MB",
            ],
            stdout=subprocess.PIPE,
            stderr=subprocess.PIPE,
        )
        time.sleep(2)

        if client_proc.poll() is not None:
            stdout, stderr = client_proc.communicate()
            print("❌ mooncake_client failed to start")
            print(f"stdout: {stdout.decode(errors='replace')}")
            print(f"stderr: {stderr.decode(errors='replace')}")
            return False

        print("✅ mooncake_client connected to mooncake_master successfully")
        return True
    except (OSError, subprocess.SubprocessError) as exc:
        print(f"❌ Error running master/client: {exc}")
        return False
    finally:
        for proc, label in ((client_proc, "mooncake_client"), (master_proc, "mooncake_master")):
            if proc is not None and proc.poll() is None:
                proc.terminate()
                try:
                    proc.wait(timeout=5)
                    print(f"✅ {label} terminated cleanly")
                except subprocess.TimeoutExpired:
                    proc.kill()
                    proc.wait(timeout=5)


if __name__ == "__main__":
    print("Testing Myria-KV CLI entry points...")
    entry_ok = test_entry_point_installed()
    run_ok = test_run_master_and_client() if entry_ok else False

    print("\nTest Summary:")
    print(f"Entry points installed: {'✅' if entry_ok else '❌'}")
    print(f"Run master & client:    {'✅' if run_ok else '❌'}")

    sys.exit(0 if (entry_ok and run_ok) else 1)
