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

# Runs the Python end-to-end tests in nightly CI: scripts/run_tests.sh, the
# standalone-master Python API checks, and the Store v2 E2E regression suite.
#
# Works both in docker/mooncake-e2e.Dockerfile (CUDA stub) and natively on a
# Linux runner (non-CUDA or CUDA) with the myria-kv wheel installed.
#
# Writes the output of each step to REPORT_DIR (default /report), and the
# names of the failed steps to failed.txt there. Prints the result of each
# step and the tail of each failed one. Exits non-zero if a step failed.
set -uo pipefail

REPORT_DIR="${REPORT_DIR:-/report}"
FAILED_LOG_LINES="${FAILED_LOG_LINES:-80}"
REPO_ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/../.." && pwd)"

mkdir -p "${REPORT_DIR}"
cd "${REPO_ROOT}"
# Store v2 local engine io_uring_register_buffers needs RLIMIT_MEMLOCK > 8 MiB.
ulimit -n 65536 2>/dev/null || true
ulimit -l unlimited 2>/dev/null || true

if [ -f /usr/local/cuda/lib64/stubs/libcuda.so ]; then
    if [ -w /opt ] || [ -w /opt/cuda-stub ]; then
        cuda_stub_dir="/opt/cuda-stub"
    else
        cuda_stub_dir="${TMPDIR:-/tmp}/myria-kv-cuda-stub"
    fi
    mkdir -p "${cuda_stub_dir}"
    ln -sf /usr/local/cuda/lib64/stubs/libcuda.so "${cuda_stub_dir}/libcuda.so.1"
    export LD_LIBRARY_PATH="${cuda_stub_dir}:${LD_LIBRARY_PATH:-}:/usr/local/lib"
else
    export LD_LIBRARY_PATH="${LD_LIBRARY_PATH:-}:/usr/local/lib"
fi

failed=()
step() {
    local name="$1" start rc
    shift
    start=$(date +%s)
    "$@" > "${REPORT_DIR}/${name}.log" 2>&1
    rc=$?
    if [ "${rc}" -eq 0 ]; then
        echo "PASS  ${name} ($(( $(date +%s) - start ))s)"
    else
        echo "FAIL  ${name} (exit ${rc}, $(( $(date +%s) - start ))s)"
        failed+=("${name}")
    fi
}

wait_for_port() {
    local name="$1" port="$2" attempt
    for attempt in $(seq 1 100); do
        if (exec 3<>"/dev/tcp/127.0.0.1/${port}") 2>/dev/null; then
            return 0
        fi
        sleep 0.1
    done
    echo "ERROR: ${name} did not listen on port ${port} within 10 seconds"
    return 1
}

# scripts/run_tests.sh starts and stops its own masters; the metadata server
# is managed here (RUN_TESTS_METADATA_SERVER_MODE=external).
mooncake_http_metadata_server --port 8080 > "${REPORT_DIR}/metadata-server.log" 2>&1 &
metadata_pid=$!
wait_for_port "metadata server" 8080 || exit 1
step run_tests env \
    MC_METADATA_SERVER=http://127.0.0.1:8080/metadata \
    RUN_TESTS_METADATA_SERVER_MODE=external \
    DEFAULT_KV_LEASE_TTL=500 \
    MC_STORE_MEMCPY=false \
    TEST_SSD_OFFLOAD_IN_EVICT=1 \
    TEST_PROMOTION_ON_HIT=1 \
    bash scripts/run_tests.sh
killall mooncake_master 2>/dev/null || true
kill "${metadata_pid}" 2>/dev/null || true
wait "${metadata_pid}" 2>/dev/null || true

# Standalone master with embedded HTTP metadata server.
mkdir -p /tmp/mooncake_storage
mooncake_master \
    --default_kv_lease_ttl=500 \
    --eviction_high_watermark_ratio=0.95 \
    --cluster_id=ci_test_cluster \
    --port 50051 \
    --enable_http_metadata_server=true \
    > "${REPORT_DIR}/master.log" 2>&1 &
master_pid=$!
wait_for_port master 50051 || exit 1
wait_for_port "master metadata server" 8080 || exit 1
export MOONCAKE_MASTER=127.0.0.1:50051 \
    MOONCAKE_PROTOCOL=tcp \
    MOONCAKE_TE_META_DATA_SERVER=http://127.0.0.1:8080/metadata \
    LOCAL_HOSTNAME=127.0.0.1 \
    MC_FORCE_TCP=true
step tensor_api python3 scripts/test_tensor_api.py -n 1
step async_store python3 scripts/test_async_store.py
step copy_move_api python3 scripts/test_copy_move_api.py
step drain_http_api timeout 300 python3 scripts/test_drain_http_api.py --timeout-sec 90
kill "${master_pid}" 2>/dev/null || true
wait "${master_pid}" 2>/dev/null || true

# Store v2 end-to-end suite (sidecar memory engine, multi-cluster router,
# SSD read coalescing, and EC degraded decode read).
store_v2_args=(mooncake-wheel/tests/test_store_v2_e2e.py)
if command -v etcd >/dev/null 2>&1; then
    store_v2_args+=(--require-etcd)
fi
step store_v2_e2e python3 "${store_v2_args[@]}"

for name in "${failed[@]}"; do
    total=$(wc -l < "${REPORT_DIR}/${name}.log")
    echo
    echo "=== FAILED: ${name}, last ${FAILED_LOG_LINES} of ${total} lines ==="
    tail -n "${FAILED_LOG_LINES}" "${REPORT_DIR}/${name}.log"
done
echo "steps failed: ${#failed[@]}"
printf '%s\n' "${failed[@]}" > "${REPORT_DIR}/failed.txt"
[ "${#failed[@]}" -eq 0 ]
