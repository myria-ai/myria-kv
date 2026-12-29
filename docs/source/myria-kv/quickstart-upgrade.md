# Quickstart & Upgrade Guide

This guide covers installing Myria-KV, building from source, launching a local cluster, and upgrading existing Mooncake v0.3.13.post1 deployments smoothly.

## System Requirements

| Requirement | Minimum / Recommended | Notes |
| :--- | :--- | :--- |
| **OS / Kernel** | Linux >= 5.10 (recommended Ubuntu 22.04 / 24.04, Linux >= 5.15 / 6.8) | `io_uring` (`liburing-dev`) is required by Store v2 Local Engine (`SQPOLL` and fixed buffers). |
| **Compiler** | GCC >= 12 or Clang >= 16 (C++20 coroutines) | Verified with GCC 13.3 on Ubuntu 24.04 (x86_64). |
| **Core Native Deps** | `liburing-dev`, `libjemalloc-dev`, `libxxhash-dev`, `libzstd-dev`, `libibverbs-dev`, `libnuma-dev` | Installed automatically by `bash dependencies.sh -y`. |
| **Python** | Python 3.10–3.13 | Package distribution name is `myria-kv`; import module remains `mooncake` for SGLang/vLLM compatibility. |

## Installation

### From Prebuilt Wheels (`pip`)

Download the prebuilt wheel matching your CUDA toolkit (or CPU/non-CUDA environment) from [GitHub Releases](https://github.com/myria-ai/myria-kv/releases) (`myria-kv` for CUDA 12.x, `myria-kv-cuda13` for CUDA 13.x, `myria-kv-non-cuda` for CPU/non-CUDA) and install with `pip`:

```bash
# Install a wheel downloaded from GitHub Releases
pip install ./myria_kv-1.0.0-cp312-cp312-manylinux_2_28_x86_64.whl
# Or CUDA 13 / Non-CUDA:
# pip install ./myria_kv_cuda13-1.0.0-cp312-cp312-manylinux_2_28_x86_64.whl
# pip install ./myria_kv_non_cuda-1.0.0-cp312-cp312-manylinux_2_28_x86_64.whl
```

> **Note**: Direct PyPI publishing (`pip install myria-kv` / `myria-kv-cuda13` / `myria-kv-non-cuda`) is coming soon; use GitHub Releases wheels or source builds in the meantime.

Verify the installed CLI entry points:

```bash
mooncake_master --version
mooncake_client --version
mooncake_memory_engine_v2 --version
mooncake_vnode_table --version
```

### Build from Source

```bash
git clone --recursive https://github.com/myria-ai/myria-kv.git
cd myria-kv
sudo bash dependencies.sh -y

cmake -S . -B build -G Ninja \
  -DCMAKE_BUILD_TYPE=Release \
  -DUSE_HTTP=ON \
  -DUSE_ETCD=ON \
  -DSTORE_USE_ETCD=ON \
  -DWITH_STORE_V2=ON \
  -DUSE_CUDA=OFF            # set -DUSE_CUDA=ON for CUDA builds

cmake --build build -j"$(nproc)"
sudo cmake --install build
```

Build option notes:
- `-DWITH_STORE_V2=AUTO` (default): builds Store v2 when `liburing` is found, or warns and falls back to the legacy Mooncake v0.3.13.post1 `mooncake_client`.
- `-DWITH_STORE_V2=ON`: requires `liburing` and fails fast at configure time if missing.
- `-DSTORE_USE_JEMALLOC=ON` (default): links jemalloc into `mooncake_master` (bundled in wheels) and exports `master_jemalloc_*` metrics.
- Binary naming: `cmake --install` installs the Store v2 client as `mooncake_client_v2` alongside the legacy Mooncake v0.3.13.post1 `mooncake_client`; `pip` wheels map the `mooncake_client` entry point directly to `mooncake_client_v2`.

## Single-Node Quickstart (TCP)

Start a standalone Master and Store v2 Client on localhost:

```bash
# Terminal 1: Start Master (RPC :50051, Metrics :9003)
mooncake_master \
  --rpc_port=50051 \
  --metrics_port=9003 \
  --default_kv_lease_ttl=5000 \
  --enable_offload=true

# Terminal 2: Start Store v2 Real Client (Dummy IPC RPC :50052, HTTP Metrics :9300)
mkdir -p /tmp/myria-kv-ssd
mooncake_client \
  --master_server_address=127.0.0.1:50051 \
  --host=127.0.0.1 \
  --port=50052 \
  --protocol=tcp \
  --global_segment_size="1 GB" \
  --local_engine_path=/tmp/myria-kv-ssd \
  --local_engine_capacity_gb=4 \
  --enable_http_server=true \
  --http_port=9300
```

Test read/write from Python via the Dummy Client protocol:

```python
from mooncake.store import MooncakeDistributedStore

store = MooncakeDistributedStore()
assert store.setup_dummy(256 * 1024 * 1024, 32 * 1024 * 1024, "127.0.0.1:50052") == 0
assert store.put("hello-myria-kv", b"kv-cache-payload") == 0
assert store.get("hello-myria-kv") == b"kv-cache-payload"
store.close()
```

### Sidecar Memory Engine Mode (Zero DRAM Cache Loss Across Client Restarts)

To keep the registered DRAM segment alive when upgrading or restarting `mooncake_client`, run `mooncake_memory_engine_v2` as a sidecar process:

```bash
# Terminal 2a: Start Real Client listening on a Unix socket for the Memory Engine
mooncake_client \
  --master_server_address=127.0.0.1:50051 \
  --host=127.0.0.1 \
  --port=50052 \
  --protocol=tcp \
  --memory_engine_socket=/tmp/myria-kv-me.sock \
  --local_engine_path=/tmp/myria-kv-ssd \
  --local_engine_capacity_gb=4

# Terminal 2b: Start Sidecar Memory Engine (persists DRAM across mooncake_client restarts)
mooncake_memory_engine_v2 \
  --size_gb=1 \
  --numa_nodes=-1 \
  --protocol=tcp \
  --host=127.0.0.1 \
  --socket=/tmp/myria-kv-me.sock \
  --metrics_port=9301
```

Make sure `--local_engine_path` is persisted across `mooncake_client` restarts so the client reuses the same instance ID (`mooncake_client_id_reused == 1`).

## Upgrading from Mooncake v0.3.13.post1 to Myria-KV

Myria-KV is designed as a drop-in replacement for SGLang HiCache, vLLM, and existing `mooncake` Python integrations:

1. **Python & IPC Compatibility**:
   - The Python import path (`import mooncake`, `from mooncake.store import MooncakeDistributedStore`) and CLI names (`mooncake_master`, `mooncake_client`) are preserved.
   - `mooncake_client` serves the production SGLang/vLLM Dummy Client RPCs (`setup_dummy`, `register_buffer`, `put`, `get`, `is_exist`, `batch_is_exist`, `batch_put_from*`, `batch_get_into*`, `remove_all`).
2. **Required Flags on `mooncake_client` (`mooncake_client_v2`)**:
   - Unlike Mooncake v0.3.13.post1, Store v2 requires explicit `--master_server_address` and `--host`, and defaults to `--protocol=rdma` (pass `--protocol=tcp` in non-RDMA environments).
   - Known deprecated Mooncake v0.3.13.post1 flags (such as `--threads`, `--metadata_server`, `--enable_offload`) are logged and ignored for backward compatibility, while unrecognized/misspelled flags now **fail fast** at startup.
   - Mooncake v0.3.13.post1 SSD environment variables (`MOONCAKE_OFFLOAD_FILE_STORAGE_PATH`, `MOONCAKE_OFFLOAD_TOTAL_SIZE_LIMIT_BYTES`, `MOONCAKE_OFFLOAD_HEARTBEAT_INTERVAL_SECONDS`) are automatically honored when their Store v2 CLI flags are not explicitly set.
3. **Simple HA Port Planning**:
   - Enabling `--enable_ha=true` activates Simple HA by default and opens a replication port at `rpc_port + 1` (e.g., `50052` when `--rpc_port=50051`).
   - If `mooncake_master` and `mooncake_client` (default `--port=50052`) are co-located on the same host, set `--simple_ha_replication_port=50061` explicitly.
4. **Community Defaults vs. Large-Cluster Presets**:
   - Myria-KV ships conservative out-of-the-box defaults (`--metadata_expected_keys=0`, `--cross_host_replica_mode=off`, `--skip_offload_key_suffixes=""`) so small clusters start cleanly with minimal memory footprint.
   - For medium and large production clusters, start from the ready-to-use JSON templates in `deploy/` (`example-single-replica.json`, `example-ha-mem1-ssd2.json`, `example-large-scale-ha.json`).
5. **Container Permissions for `io_uring` & NUMA**:
   - When running in Docker or Kubernetes, ensure the container seccomp profile permits `io_uring_setup` / `io_uring_enter` / `io_uring_register` and `move_pages` (for example, `--security-opt seccomp=unconfined --ulimit memlock=-1`), and raise the open-file limit (`ulimit -n 65536`).
