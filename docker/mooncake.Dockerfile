# syntax=docker/dockerfile:1.7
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

###############################################################################
# Myria-KV (based on Mooncake) source-built Docker image.
#   - nvidia/cuda:13.0.3-cudnn-devel-ubuntu24.04 base
#   - Python 3.12 virtual environment at /opt/myria-kv
#   - CUDA 13 wheel with Mooncake Store v2 & RDMA runtime libraries
###############################################################################
ARG CUDA_VERSION=13.0.3
ARG UBUNTU_VERSION=24.04

###############################################################################
# Stage 1: shared base (CUDA devel, Python, system and RDMA packages)
###############################################################################
FROM nvidia/cuda:${CUDA_VERSION}-cudnn-devel-ubuntu${UBUNTU_VERSION} AS base

ARG PYTHON_VERSION=3.12
ARG GDRCOPY_VERSION=2.5.1
ARG GITHUB_ARTIFACTORY=github.com
ARG UBUNTU_MIRROR
ARG PIP_DEFAULT_INDEX

ENV DEBIAN_FRONTEND=noninteractive \
    PYTHONUNBUFFERED=1 \
    CUDA_HOME=/usr/local/cuda \
    GDRCOPY_HOME=/usr/src/gdrdrv-${GDRCOPY_VERSION}/
ENV PATH="${PATH}:/usr/local/nvidia/bin" \
    LD_LIBRARY_PATH="${LD_LIBRARY_PATH}:/usr/local/nvidia/lib:/usr/local/nvidia/lib64"

# Optional apt mirror, e.g. --build-arg UBUNTU_MIRROR=https://mirrors.aliyun.com/ubuntu
RUN if [ -n "$UBUNTU_MIRROR" ]; then \
        for f in /etc/apt/sources.list /etc/apt/sources.list.d/ubuntu.sources; do \
            [ -f "$f" ] || continue; \
            sed -i "s|http://.*archive.ubuntu.com/ubuntu/\?|$UBUNTU_MIRROR/|g; s|http://.*security.ubuntu.com/ubuntu/\?|$UBUNTU_MIRROR/|g" "$f"; \
        done; \
    fi

# Python ${PYTHON_VERSION} with a virtual environment at /opt/myria-kv
RUN --mount=type=cache,target=/var/cache/apt,id=myria-kv-base-apt \
    apt-get update && apt-get install -y --no-install-recommends wget software-properties-common \
    && apt-get install -y --no-install-recommends python${PYTHON_VERSION}-full python${PYTHON_VERSION}-dev \
    && update-alternatives --install /usr/bin/python3 python3 /usr/bin/python${PYTHON_VERSION} 2 \
    && update-alternatives --set python3 /usr/bin/python${PYTHON_VERSION} \
    && cd /usr/lib/python3/dist-packages/ \
    && ln -sf apt_pkg.cpython-312-*-linux-gnu.so apt_pkg.so \
    && rm -rf /var/lib/apt/lists/*

RUN python3 -m venv /opt/myria-kv
ENV PATH="/opt/myria-kv/bin:${PATH}"

# System, build, and RDMA packages
RUN --mount=type=cache,target=/var/cache/apt,id=myria-kv-base-apt \
    apt-get update && apt-get install -y --no-install-recommends \
    ca-certificates \
    software-properties-common \
    netcat-openbsd \
    kmod \
    unzip \
    curl \
    wget \
    lsof \
    locales \
    build-essential \
    cmake \
    ninja-build \
    perl \
    patchelf \
    ccache \
    git \
    git-lfs \
    libopenmpi-dev \
    libnuma1 \
    libnuma-dev \
    numactl \
    libibverbs-dev \
    libibverbs1 \
    libibumad3 \
    librdmacm1 \
    libnl-3-200 \
    libnl-route-3-200 \
    libnl-route-3-dev \
    libnl-3-dev \
    ibverbs-providers \
    infiniband-diags \
    perftest \
    libgoogle-glog-dev \
    libgtest-dev \
    libjsoncpp-dev \
    libunwind-dev \
    libboost-all-dev \
    libssl-dev \
    libgrpc-dev \
    libgrpc++-dev \
    libprotobuf-dev \
    protobuf-compiler \
    protobuf-compiler-grpc \
    pybind11-dev \
    libhiredis-dev \
    libcurl4-openssl-dev \
    libczmq4 \
    libczmq-dev \
    libfabric-dev \
    liburing-dev \
    libjemalloc-dev \
    linux-libc-dev \
    devscripts \
    debhelper \
    fakeroot \
    dkms \
    check \
    libsubunit0 \
    libsubunit-dev \
    && ln -sf /usr/bin/python${PYTHON_VERSION} /usr/bin/python \
    && rm -rf /var/lib/apt/lists/* \
    && apt-get clean

RUN if [ -n "${PIP_DEFAULT_INDEX}" ]; then \
        python3 -m pip config set global.index-url ${PIP_DEFAULT_INDEX}; \
    fi

# GDRCopy (libgdrapi + gdrcopy tools)
RUN mkdir -p /tmp/gdrcopy && cd /tmp \
    && curl --retry 3 --retry-delay 2 -fsSL -o v${GDRCOPY_VERSION}.tar.gz \
        https://${GITHUB_ARTIFACTORY}/NVIDIA/gdrcopy/archive/refs/tags/v${GDRCOPY_VERSION}.tar.gz \
    && tar -xzf v${GDRCOPY_VERSION}.tar.gz && rm v${GDRCOPY_VERSION}.tar.gz \
    && cd gdrcopy-${GDRCOPY_VERSION}/packages \
    && CUDA=/usr/local/cuda ./build-deb-packages.sh \
    && dpkg -i gdrdrv-dkms_*.deb libgdrapi_*.deb gdrcopy-tests_*.deb gdrcopy_*.deb \
    && cd / && rm -rf /tmp/gdrcopy

RUN ln -sf /usr/lib/$(uname -m)-linux-gnu/libmlx5.so.1 /usr/lib/$(uname -m)-linux-gnu/libmlx5.so

RUN locale-gen en_US.UTF-8
ENV LANG=en_US.UTF-8 \
    LANGUAGE=en_US:en \
    LC_ALL=en_US.UTF-8

###############################################################################
# Stage 2: build from source and produce the CUDA 13 wheel
###############################################################################
FROM base AS builder

ARG PYTHON_VERSION=3.12
ARG CMAKE_BUILD_TYPE=Release
ARG USE_CUDA=ON
ARG WITH_EP=OFF
ARG EP_TORCH_VERSIONS=""
ARG TORCH_CUDA_ARCH_LIST=""
ARG CLEAN_BUILD_ARTIFACTS=0
ARG MOONCAKE_GIT_COMMIT=""

ENV PYTHON_VERSION=${PYTHON_VERSION} \
    EP_TORCH_VERSIONS=${EP_TORCH_VERSIONS} \
    TORCH_CUDA_ARCH_LIST=${TORCH_CUDA_ARCH_LIST} \
    PATH="/usr/local/go/bin:${PATH}"

WORKDIR /workspace
COPY . /workspace

# Install remaining dependencies (submodules, Go, etc.)
RUN bash dependencies.sh -y

RUN if [ -z "${MOONCAKE_GIT_COMMIT}" ]; then \
        MOONCAKE_GIT_COMMIT="$(git -c safe.directory=/workspace rev-parse HEAD 2>/dev/null || true)"; \
    fi && \
    export MOONCAKE_GIT_COMMIT && \
    echo "Myria-KV commit for this image: ${MOONCAKE_GIT_COMMIT:-unknown}" && \
    mkdir -p build && \
    cd build && \
    cmake -G Ninja .. \
        -DBUILD_UNIT_TESTS=OFF \
        -DUSE_HTTP=ON \
        -DUSE_ETCD=ON \
        -DUSE_CUDA=${USE_CUDA} \
        -DWITH_STORE_V2=ON \
        -DWITH_EP=${WITH_EP} \
        -DWITH_STORE_RUST=OFF \
        -DSTORE_USE_ETCD=ON \
        -DPython3_EXECUTABLE=/opt/myria-kv/bin/python3 \
        -DCMAKE_BUILD_TYPE=${CMAKE_BUILD_TYPE} && \
    export LIBRARY_PATH=/usr/local/cuda/lib64/stubs:$LIBRARY_PATH && \
    cmake --build . && \
    cd /workspace && \
    export LD_LIBRARY_PATH=/usr/local/cuda/lib64/stubs:$LD_LIBRARY_PATH && \
    if [ "${USE_CUDA}" = "ON" ]; then \
        CU13_BUILD=1 OUTPUT_DIR=dist ./scripts/build_wheel.sh; \
    else \
        NON_CUDA_BUILD=1 OUTPUT_DIR=dist ./scripts/build_wheel.sh; \
    fi && \
    sha256sum mooncake-wheel/dist/*.whl > /workspace/mooncake-wheel.sha256 && \
    printf '%s\n' "${MOONCAKE_GIT_COMMIT:-unknown}" > /workspace/mooncake-commit && \
    if [ "${CLEAN_BUILD_ARTIFACTS}" = "1" ]; then \
        rm -rf build; \
    fi

###############################################################################
# Stage 3: runtime image with the freshly built wheel and RDMA tools
###############################################################################
FROM base AS runtime

WORKDIR /workspace

RUN --mount=type=cache,target=/var/cache/apt,id=myria-kv-runtime-apt \
    apt-get update && apt-get install -y --no-install-recommends \
    gdb \
    htop \
    less \
    rdma-core \
    infiniband-diags \
    perftest \
    ibverbs-providers \
    libibumad3 \
    libibverbs1 \
    libnl-3-200 \
    libnl-route-3-200 \
    librdmacm1 \
    && rm -rf /var/lib/apt/lists/* \
    && apt-get clean

RUN --mount=type=cache,target=/root/.cache/pip \
    python3 -m pip install --upgrade pip setuptools wheel

COPY --from=builder /workspace/mooncake-wheel/dist /tmp/mooncake-wheel
RUN python3 -m pip install --no-cache-dir /tmp/mooncake-wheel/*.whl \
    && rm -rf /tmp/mooncake-wheel /root/.cache/pip
COPY --chmod=755 scripts/check_hicache_hugepage_requirements.py /usr/local/bin/mooncake-hicache-sizing

# Expose a libcuda.so.1 stub symlink inside the stubs directory only (never
# in /usr/local/lib), so GPU containers still bind the real host driver while
# CPU-only containers (e.g. Docker Compose TCP quickstart) can opt in via
# LD_LIBRARY_PATH=/usr/local/cuda/lib64/stubs.
RUN if [ -f /usr/local/cuda/lib64/stubs/libcuda.so ]; then \
        ln -sf /usr/local/cuda/lib64/stubs/libcuda.so /usr/local/cuda/lib64/stubs/libcuda.so.1; \
    fi && \
    mkdir -p /var/lib/myria-kv/ssd

# Build provenance
RUN mkdir -p /opt/source
COPY --from=builder /workspace/mooncake-wheel.sha256 /opt/source/mooncake-wheel.sha256
COPY --from=builder /workspace/mooncake-commit /opt/source/mooncake-commit

ARG MYRIA_KV_IMAGE_TAG=local/myria-kv:dev
ENV MYRIA_KV_IMAGE_TAG=${MYRIA_KV_IMAGE_TAG}
LABEL org.opencontainers.image.source="https://github.com/myria-ai/myria-kv" \
      org.opencontainers.image.version="${MYRIA_KV_IMAGE_TAG}"

ENTRYPOINT ["/opt/nvidia/nvidia_entrypoint.sh"]
CMD ["/bin/bash"]
