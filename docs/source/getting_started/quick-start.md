# Quick Start

This document describes how to quickly start using Myria-KV (Mooncake Transfer Engine and Mooncake Store). For Myria-KV v2 features (Simple HA, Sidecar Memory Engine, Master Router, Cross-Host Redundancy / EC, and upgrading from Mooncake v0.3.13.post1), see the [Myria-KV Quickstart & Upgrade Guide](../myria-kv/quickstart-upgrade.md).

## Before using Mooncake

Install the following prerequisites before running any Mooncake component:
- Python 3.10 or later; a virtual environment is recommended.
- RDMA driver and SDK (for example, Mellanox OFED), if you plan to use RDMA for data transfer.
- CUDA 12.1 or later, if the package is built with `-DUSE_CUDA` (disabled by default). For most CUDA-enabled use cases, such as RDMA-based KV cache transfer between GPUs or between GPU and DRAM, NVIDIA GPUDirect support is also required. *You may install them from [here](https://developer.nvidia.com/cuda-downloads)*.
- Cambricon Neuware, if the package is built with `-DUSE_MLU`. By default Mooncake looks for Neuware under `NEUWARE_HOME` or `/usr/local/neuware`.
- Hygon DTK SDK, if the package is built with `-DUSE_HYGON`. By default Mooncake looks for DTK under `DTK_HOME` or `/opt/dtk`.
- Iluvatar CoreX SDK, if the package is built with `-DUSE_COREX`. By default Mooncake looks for CoreX under `COREX_HOME` or `/usr/local/corex`.

## Installation

Install the prebuilt Myria-KV wheel from [GitHub Releases](https://github.com/myria-ai/myria-kv/releases) (direct PyPI publishing is coming soon), or build from source. The same package provides:

- Mooncake Store Python bindings for vLLM and SGLang HiCache integrations.
- Transfer Engine Python bindings and runtime components for direct
  `mooncake.engine.TransferEngine` usage.

Choose the package variant that matches your runtime environment. Install only one
variant in an environment.

| Runtime environment | Package variant | Installation method |
|---------------------|-----------------|---------------------|
| NVIDIA CUDA 12.1–12.9 | `myria-kv` | Download `.whl` from [GitHub Releases](https://github.com/myria-ai/myria-kv/releases) (PyPI coming soon) |
| NVIDIA CUDA 13.0/13.1 | `myria-kv-cuda13` | Download `.whl` from [GitHub Releases](https://github.com/myria-ai/myria-kv/releases) (PyPI coming soon) |
| Non-CUDA | `myria-kv-non-cuda` | Download `.whl` from [GitHub Releases](https://github.com/myria-ai/myria-kv/releases) (PyPI coming soon) |
| Ascend NPU | `myria-kv-npu` | Build from source (`NPU_BUILD=1`) |
| Moore Threads MUSA | `myria-kv-musa` | Build from source (`MUSA_BUILD=1`) |
| AWS EFA with CUDA 12 | `myria-kv-efa` | Build from source (`EFA_BUILD=1`) |
| AWS EFA without CUDA | `myria-kv-efa-non-cuda` | Build from source (`EFA_NON_CUDA_BUILD=1`) |

> **Important**:
> - The CUDA version (`myria-kv` / `myria-kv-cuda13`) includes GPU topology detection and CUDA-enabled Transfer Engine, requiring CUDA 12.1+ / 13.0+.
> - The non-CUDA version (`myria-kv-non-cuda`) is for environments without CUDA dependencies, but it still needs system runtime libraries such as `libcurl4`, `libibverbs1`, `rdma-core`, `librdmacm1`, `libnuma1`, and `liburing2` on Ubuntu. In a fresh environment, run `sudo apt-get update` before installing them:
>   ```bash
>   sudo apt-get update && sudo apt-get install -y libcurl4 libibverbs1 rdma-core librdmacm1 libnuma1 liburing2
>   ```
> - The EFA variants require the AWS EFA driver and libfabric at runtime. See the [EFA transport guide](../design/transfer-engine/efa_transport.md) for prerequisites and configuration.
> - MLU support is currently available through source builds with `-DUSE_MLU=ON`; there is no dedicated prebuilt MLU wheel yet.
> - If users encounter problems such as missing `lib*.so`, first install the corresponding system runtime libraries. If the issue persists, uninstall the package and build the binaries manually.

## Connect vLLM or SGLang

Choose the integration path that matches your serving deployment.

### PD Disaggregation

PD disaggregation paths use Mooncake Transfer Engine for direct KV transfer
between prefill and decode workers. Configure these paths through the serving
framework guides, not by calling Transfer Engine APIs directly:

- [SGLang Integration Overview](../deployment/integrations/sglang/index.md)
- [vLLM Integration Overview](../deployment/integrations/vllm/index.md)

### Mooncake Store

Mooncake Store provides distributed KV cache storage for vLLM and SGLang
HiCache:

| Framework | Use case | Setup guide |
|-----------|----------|-------------|
| SGLang | HiCache L3 storage backend with Mooncake Store | [SGLang HiCache Quick Start](../deployment/integrations/sglang/hicache-quick-start.md) |
| vLLM | KV cache storage and sharing with `MooncakeStoreConnector` | [vLLM KV Cache Storage & Sharing](../deployment/integrations/vllm/kv-cache-storage.md) |

The serving framework guides include the required Mooncake Store service
startup and connector configuration for each path.

## Optional Python Smoke Test

If you want to verify the Store Python API without a serving framework, run this
single-node `put`/`get` example after starting `mooncake_master`. It uses
`P2PHANDSHAKE`, so no separate Transfer Engine metadata service is required.

```python
from mooncake.store import MooncakeDistributedStore

store = MooncakeDistributedStore()
store.setup(
    local_hostname="localhost",
    metadata_server="P2PHANDSHAKE",
    global_segment_size=512 * 1024 * 1024,
    local_buffer_size=128 * 1024 * 1024,
    protocol="tcp",
    rdma_devices="",
    master_server_addr="127.0.0.1:50051",
)

store.put("hello_key", b"Hello, Mooncake Store!")

data = store.get("hello_key")
print(data.decode())  # Output: Hello, Mooncake Store!

store.close()
```

## AI Coding Assistant Skills

If you use Claude Code or another coding assistant that supports reusable
skills, Mooncake provides built-in playbooks for common development tasks:

| Skill | Use it for |
|-------|------------|
| `/mooncake-troubleshoot` | Diagnose services, RDMA, environment variables, and runtime logs. |
| `/mooncake-ci-local` | Run pre-PR local validation with Mooncake's CI script. |
| `/mooncake-api` | Work with Mooncake Store, Transfer Engine, and EP/Backend Python APIs. |

Install them from the Claude Code plugin marketplace without cloning the full
repository:

```text
/plugin marketplace add myria-ai/myria-kv --sparse .claude-plugin
/plugin install mooncake-troubleshoot@myria-kv
/plugin install mooncake-ci-local@myria-kv
/plugin install mooncake-api@myria-kv
```

## Next Steps

For production deployment, standalone store services, high availability,
allocation strategies, SSD offload, and runtime tuning, continue to the
[Mooncake Store Deployment & Tuning Guide](../deployment/mooncake-store-deployment-guide.md).

For API details, see the [Mooncake Store Python API](../api-reference/python/mooncake-store.md)
and [Mooncake Store design](../design/store/mooncake-store.md).
