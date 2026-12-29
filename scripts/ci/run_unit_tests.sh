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

# Builds Myria-KV with BUILD_UNIT_TESTS=ON and runs ctest in CI.
#
# Runs in docker/mooncake-ci.Dockerfile (CUDA 13 + stub) or natively on Linux
# runners (e.g. USE_CUDA=OFF on GitHub Actions ubuntu-24.04 / ubuntu-24.04-arm).
# Starts etcd on 127.0.0.1:2379 and the HTTP metadata server on port 8080.
#
# Writes to REPORT_DIR (default /report): build.log, ctest.xml (JUnit),
# ctest.log (the full output of every test), etcd.log and metadata-server.log.
# Only the tail of the build, the per-test results and the tail of each
# failed test go to stdout to keep CI logs compact.
set -euo pipefail

REPORT_DIR="${REPORT_DIR:-/report}"
CTEST_PARALLEL="${CTEST_PARALLEL:-8}"
CTEST_TIMEOUT="${CTEST_TIMEOUT:-900}"
FAILED_LOG_LINES="${FAILED_LOG_LINES:-200}"
REPO_ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/../.." && pwd)"
BUILD_DIR="${BUILD_DIR:-${REPO_ROOT}/build}"
SKIP_BUILD="${SKIP_BUILD:-0}"
SKIP_INSTALL="${SKIP_INSTALL:-0}"
INSTALL_PREFIX="${INSTALL_PREFIX:-}"
CTEST_REGEX="${CTEST_REGEX:-}"
CTEST_EXCLUDE_LABELS="${CTEST_EXCLUDE_LABELS:-}"

mkdir -p "${REPORT_DIR}"
cd "${REPO_ROOT}"
# Several local-engine tests open >1024 bucket files concurrently, and
# io_uring_register_buffers requires RLIMIT_MEMLOCK > 8 MiB for staging pools.
ulimit -n 65536 2>/dev/null || true
ulimit -l unlimited 2>/dev/null || true

ETCD_PID=""
META_PID=""
cleanup() {
    for pid in "${META_PID}" "${ETCD_PID}"; do
        if [ -n "${pid}" ]; then
            kill "${pid}" 2>/dev/null || true
        fi
    done
    sleep 1
    for pid in "${META_PID}" "${ETCD_PID}"; do
        if [ -n "${pid}" ]; then
            kill -9 "${pid}" 2>/dev/null || true
            wait "${pid}" 2>/dev/null || true
        fi
    done
    # Ensure no stray test child processes keep GitHub Actions "Complete job" hanging.
    pkill -9 -x etcd 2>/dev/null || true
    pkill -9 -x mooncake_master 2>/dev/null || true
    pkill -9 -x mooncake_client_v2 2>/dev/null || true
    pkill -9 -x mooncake_memory_engine_v2 2>/dev/null || true
}
trap cleanup EXIT

# shellcheck source=scripts/ci/build_env.sh
source "${REPO_ROOT}/scripts/ci/build_env.sh"

if [ "${SKIP_BUILD}" != "1" ]; then
    echo "=== Build ==="
    configure_build
    BUILD_LOG="${REPORT_DIR}/build.log" build
    if [ "${SKIP_INSTALL}" != "1" ]; then
        if [ -n "${INSTALL_PREFIX}" ]; then
            cmake --install "${BUILD_DIR}" --prefix "${INSTALL_PREFIX}" > /dev/null
        else
            cmake --install "${BUILD_DIR}" > /dev/null
        fi
    fi
    if command -v ccache >/dev/null 2>&1; then
        ccache -s
    fi
fi

echo "=== Test environment ==="
start_etcd "${REPORT_DIR}/etcd.log"
python3 mooncake-transfer-engine/example/http-metadata-server-python/bootstrap_server.py \
    </dev/null > "${REPORT_DIR}/metadata-server.log" 2>&1 &
META_PID=$!
wait_for_port "metadata server" 8080

echo "=== Unit tests ==="
# GTEST_EXCLUDE (colon-separated gtest cases, empty by default) skips cases
# while they are being fixed. GTEST_FILTER applies to every gtest binary run
# without its own --gtest_filter; a leading "-" only excludes.
GTEST_EXCLUDE="${GTEST_EXCLUDE:-}"
if [ -n "${GTEST_EXCLUDE}" ]; then
    export GTEST_FILTER="-${GTEST_EXCLUDE}"
    echo "Skipped gtest cases: ${GTEST_EXCLUDE//:/, }"
fi
ctest_extra=()
if [ -n "${CTEST_REGEX}" ]; then
    ctest_extra+=(-R "${CTEST_REGEX}")
fi
if [ -n "${CTEST_EXCLUDE_LABELS}" ]; then
    ctest_extra+=(-LE "${CTEST_EXCLUDE_LABELS}")
fi
set +e
MC_METADATA_SERVER=http://127.0.0.1:8080/metadata \
DEFAULT_KV_LEASE_TTL=500 \
    ctest --test-dir "${BUILD_DIR}" \
        --parallel "${CTEST_PARALLEL}" --timeout "${CTEST_TIMEOUT}" \
        --test-output-size-failed 67108864 \
        --output-junit "${REPORT_DIR}/ctest.xml" \
        --output-log "${REPORT_DIR}/ctest.log" \
        "${ctest_extra[@]}" \
        > "${REPORT_DIR}/ctest-console.log" 2>&1
ctest_rc=$?
set -e

grep -E "Test +#[0-9]+:|tests passed|Total Test time" "${REPORT_DIR}/ctest-console.log" || true

python3 - "${REPORT_DIR}/ctest.xml" "${FAILED_LOG_LINES}" <<'EOF'
import sys
import xml.etree.ElementTree as ET

path, tail = sys.argv[1], int(sys.argv[2])
suite = ET.parse(path).getroot()
failed = [c for c in suite.iter("testcase")
          if c.get("status") == "fail" or c.find("failure") is not None]
print(f"tests={suite.get('tests')} failures={len(failed)}")
for case in failed:
    out = (case.findtext("system-out") or "").splitlines()
    print(f"\n=== FAILED: {case.get('name')} ({case.get('time')}s), "
          f"last {min(tail, len(out))} of {len(out)} lines ===")
    print("\n".join(out[-tail:]))
EOF

exit "${ctest_rc}"
