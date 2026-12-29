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

# Sourced by the CI scripts that build and run C++ test suites:
# scripts/ci/run_unit_tests.sh and scripts/ci/run_fault_injection.sh.
#
# Works both inside docker/mooncake-ci.Dockerfile (CUDA 13 + stub) and natively
# on Linux runners (e.g. GitHub Actions ubuntu-24.04 / ubuntu-24.04-arm with
# USE_CUDA=OFF).

: "${BUILD_DIR:?BUILD_DIR must be set}"

USE_CUDA="${USE_CUDA:-ON}"
WITH_STORE_V2="${WITH_STORE_V2:-ON}"
CMAKE_BUILD_TYPE="${CMAKE_BUILD_TYPE:-Release}"

export CCACHE_DIR="${CCACHE_DIR:-${HOME}/.cache/ccache}" CCACHE_MAXSIZE="${CCACHE_MAXSIZE:-30G}"

# Set LD_LIBRARY_PATH before configuring: some tests (tcp_instance_binding_test)
# capture $ENV{LD_LIBRARY_PATH} into their command line at configure time.
if [ "${USE_CUDA}" = "ON" ] && [ -f /usr/local/cuda/lib64/stubs/libcuda.so ]; then
    if [ -n "${CUDA_STUB_DIR:-}" ]; then
        cuda_stub_dir="${CUDA_STUB_DIR}"
    elif [ -w /opt ] || [ -w /opt/cuda-stub ]; then
        cuda_stub_dir="/opt/cuda-stub"
    else
        cuda_stub_dir="${TMPDIR:-/tmp}/myria-kv-cuda-stub"
    fi
    mkdir -p "${cuda_stub_dir}"
    ln -sf /usr/local/cuda/lib64/stubs/libcuda.so "${cuda_stub_dir}/libcuda.so.1"
    export LD_LIBRARY_PATH="${cuda_stub_dir}:${BUILD_DIR}/mooncake-common/etcd:${LD_LIBRARY_PATH:-}:/usr/local/lib"
    export LIBRARY_PATH="/usr/local/cuda/lib64/stubs:${LIBRARY_PATH:-}"
else
    export LD_LIBRARY_PATH="${BUILD_DIR}/mooncake-common/etcd:${LD_LIBRARY_PATH:-}:/usr/local/lib"
fi

PYTHON_BIN="${PYTHON_EXECUTABLE:-$(command -v python3)}"

configure_build() {
    local cmake_args=(
        -S . -B "${BUILD_DIR}" -G Ninja
        -DBUILD_UNIT_TESTS=ON
        -DUSE_HTTP=ON
        -DUSE_ETCD=ON
        -DUSE_CUDA="${USE_CUDA}"
        -DWITH_STORE_V2="${WITH_STORE_V2}"
        -DWITH_EP=OFF
        -DWITH_STORE_RUST=OFF
        -DSTORE_USE_ETCD=ON
        -DPython3_EXECUTABLE="${PYTHON_BIN}"
        -DCMAKE_BUILD_TYPE="${CMAKE_BUILD_TYPE}"
    )
    if command -v ccache >/dev/null 2>&1; then
        cmake_args+=(
            -DCMAKE_C_COMPILER_LAUNCHER=ccache
            -DCMAKE_CXX_COMPILER_LAUNCHER=ccache
        )
    fi
    if [ -n "${EXTRA_CMAKE_ARGS:-}" ]; then
        # shellcheck disable=SC2206
        cmake_args+=(${EXTRA_CMAKE_ARGS})
    fi
    cmake "${cmake_args[@]}"
}

# Runs cmake --build with the given arguments, its output in $BUILD_LOG.
# Keeps CI job logs concise: only the tail goes to stdout, along with errors
# when the build fails.
build() {
    local log="${BUILD_LOG:?BUILD_LOG must be set}" rc=0
    local jobs="${BUILD_JOBS:-}"
    if [ -z "${jobs}" ]; then
        local cpus mem_mb mem_jobs
        cpus=$(nproc 2>/dev/null || echo 2)
        mem_mb=$(awk '/MemTotal:/ {print int($2/1024)}' /proc/meminfo 2>/dev/null || echo 8192)
        # Allow ~3 GiB RAM per parallel C++20 compile job to avoid OOM/SIGTERM
        # on memory-constrained runners (e.g. 2-core / 7 GiB ARM64 runners where
        # Ninja's default nproc+2 = 4 jobs can trigger systemd-oomd).
        mem_jobs=$(( mem_mb / 3000 ))
        [ "${mem_jobs}" -lt 1 ] && mem_jobs=1
        if [ "${mem_jobs}" -lt "${cpus}" ]; then
            jobs="${mem_jobs}"
        else
            jobs="${cpus}"
        fi
        echo "Auto-selected BUILD_JOBS=${jobs} (cpus=${cpus}, mem=${mem_mb} MiB)"
    fi
    : > "${log}"
    # Emit one compact progress line per minute so long cold builds on 2-core
    # runners stay observable without flooding CI logs.
    (
        while sleep 60; do
            last=$(grep -E '^\[[0-9]+/[0-9]+\]' "${log}" 2>/dev/null | tail -n 1 || true)
            [ -n "${last}" ] && echo "  build progress: ${last}"
        done
    ) </dev/null &
    local hb_pid=$!
    cmake --build "${BUILD_DIR}" -j "${jobs}" "$@" > "${log}" 2>&1 || rc=$?
    kill "${hb_pid}" 2>/dev/null || true
    wait "${hb_pid}" 2>/dev/null || true
    if [ "${rc}" -ne 0 ]; then
        echo "Build failed (exit ${rc}); errors:"
        grep -E "error:|FAILED:|Error [0-9]+" "${log}" | head -200 || true
    fi
    echo "Last 50 lines of ${log}:"
    tail -n 50 "${log}" || true
    return "${rc}"
}

# Waits up to 10 seconds for a local TCP port to accept connections.
wait_for_port() {
    local name="$1" port="$2" attempt
    for attempt in $(seq 1 100); do
        if (exec 3<>"/dev/tcp/127.0.0.1/${port}") 2>/dev/null; then
            echo "${name} is listening on port ${port}"
            return 0
        fi
        sleep 0.1
    done
    echo "ERROR: ${name} did not listen on port ${port} within 10 seconds"
    return 1
}

# Starts etcd on 127.0.0.1:2379, logging to $1, storing PID in ETCD_PID.
start_etcd() {
    local data_dir="${ETCD_DATA_DIR:-/tmp/etcd-data-$$}"
    rm -rf "${data_dir}"
    etcd --data-dir "${data_dir}" \
        --listen-client-urls http://127.0.0.1:2379 \
        --advertise-client-urls http://127.0.0.1:2379 \
        </dev/null > "$1" 2>&1 &
    ETCD_PID=$!
    wait_for_port etcd 2379
}
