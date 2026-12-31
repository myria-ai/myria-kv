# Myria-KV Documentation

Myria-KV is a production-hardened, distributed KV cache storage engine built on [Mooncake](https://github.com/kvcache-ai/Mooncake) (Apache-2.0) and maintained by [Myria AI](https://github.com/myria-ai). It preserves 100% compatibility with upstream Mooncake Transfer Engine, Python APIs (`import mooncake`), and SGLang / vLLM Dummy Client IPC protocols while introducing a redesigned Store architecture validated at hundred-terabyte, multi-hundred-million-key LLM serving scale.

:::{toctree}
:maxdepth: 2

architecture-deep-dive
architecture-deep-dive-zh
architecture
quickstart-upgrade
simple-ha
master-router
redundancy-ec
configuration-reference
:::
