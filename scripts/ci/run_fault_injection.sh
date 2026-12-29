#!/bin/bash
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

# Runs the Simple HA process-level fault injection scenarios
# (mooncake-store/tests/ha/simple_ha/fault/run_fault_injection.py) in nightly CI.
#
# Runs in docker/mooncake-ci.Dockerfile or natively on a Linux runner. Builds
# mooncake_master and the two client drivers, starts etcd on 127.0.0.1:2379
# and runs every scenario: two masters on the local etcd, with faults
# injected through TCP proxies and signals (no root needed).
#
# Writes to REPORT_DIR (default /report): build.log, fault-report.json, the
# logs of every scenario (fault-logs/) and etcd.log. Prints the result of each
# scenario and, for a failed one, the tail of its logs.
set -euo pipefail

REPORT_DIR="${REPORT_DIR:-/report}"
FAILED_LOG_LINES="${FAILED_LOG_LINES:-60}"
REPO_ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/../.." && pwd)"
BUILD_DIR="${BUILD_DIR:-${REPO_ROOT}/build}"
SKIP_BUILD="${SKIP_BUILD:-0}"

mkdir -p "${REPORT_DIR}"
cd "${REPO_ROOT}"

ETCD_PID=""
cleanup() {
    if [ -n "${ETCD_PID}" ]; then
        kill "${ETCD_PID}" 2>/dev/null || true
    fi
}
trap cleanup EXIT

# shellcheck source=scripts/ci/build_env.sh
source "${REPO_ROOT}/scripts/ci/build_env.sh"

if [ "${SKIP_BUILD}" != "1" ]; then
    echo "=== Build ==="
    configure_build
    BUILD_LOG="${REPORT_DIR}/build.log" build --target \
        mooncake_master simple_ha_fault_driver simple_ha_store_client_driver
    if command -v ccache >/dev/null 2>&1; then
        ccache -s
    fi
fi

echo "=== Fault injection ==="
start_etcd "${REPORT_DIR}/etcd.log"
set +e
python3 -I mooncake-store/tests/ha/simple_ha/fault/run_fault_injection.py \
    --build-dir "${BUILD_DIR}" \
    --report "${REPORT_DIR}/fault-report.json" \
    --log-dir "${REPORT_DIR}/fault-logs"
rc=$?
set -e

python3 - "${REPORT_DIR}" "${FAILED_LOG_LINES}" <<'EOF'
import json
import os
import sys

report_dir, tail = sys.argv[1], int(sys.argv[2])
try:
    with open(os.path.join(report_dir, "fault-report.json")) as f:
        results = json.load(f)["results"]
except (OSError, ValueError) as exc:
    sys.exit(f"no report: {exc!r}")
failed = [r for r in results if not r.get("passed")]
print(f"scenarios={len(results)} failures={len(failed)}")
for result in failed:
    name = result["name"]
    log_dir = os.path.join(report_dir, "fault-logs", name)
    if not os.path.isdir(log_dir):
        continue
    for log in sorted(os.listdir(log_dir)):
        with open(os.path.join(log_dir, log), errors="replace") as f:
            lines = f.read().splitlines()
        print(f"\n=== FAILED: {name}/{log}, last {min(tail, len(lines))} "
              f"of {len(lines)} lines ===")
        print("\n".join(lines[-tail:]))
EOF

exit "${rc}"
