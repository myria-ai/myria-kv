# syntax=docker/dockerfile:1
#
# Test environment for the Python end-to-end tests in nightly CI.
#
# RUNTIME_IMAGE is the "runtime" stage of docker/mooncake.Dockerfile, the
# release image, so the tests run against the wheel that ships. The tests
# run with TCP transport and the CUDA driver stub; there is no GPU.
# scripts/ci/run_python_e2e.sh runs them.

ARG RUNTIME_IMAGE
FROM ${RUNTIME_IMAGE} AS python-e2e-env

# ss (iproute2) and killall (psmisc) for scripts/run_tests.sh.
RUN apt-get update \
    && DEBIAN_FRONTEND=noninteractive apt-get install -y --no-install-recommends \
        iproute2 psmisc \
    && rm -rf /var/lib/apt/lists/*

# The tensor tests need torch, which the release image does not ship (sglang
# brings its own). The CPU build is enough without a GPU. The pip cache stays
# in the BuildKit cache between nightly builds.
ARG TORCH_VERSION=2.15.0
RUN --mount=type=cache,target=/root/.cache/pip \
    python3 -m pip install --index-url https://download.pytorch.org/whl/cpu \
        "torch==${TORCH_VERSION}" \
    && python3 -m pip install safetensors==0.8.0

WORKDIR /workspace
COPY . /workspace

ENTRYPOINT []
CMD ["bash", "scripts/ci/run_python_e2e.sh"]
