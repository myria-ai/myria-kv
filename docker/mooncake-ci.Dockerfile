# syntax=docker/dockerfile:1
#
# Test environment for the C++ unit tests in CI.
#
# BASE_IMAGE is the "base" stage of docker/mooncake.Dockerfile, so the
# toolchain (CUDA 13, Ubuntu 24.04, Python 3.12) matches the release image.
# The image only holds the sources and dependencies; the build and the tests
# run in a container (scripts/ci/run_unit_tests.sh) because several tests
# need io_uring and move_pages, which a docker build step cannot allow.

ARG BASE_IMAGE
FROM ${BASE_IMAGE} AS unit-test-env

ARG GITHUB_ARTIFACTORY=github.com
# Same etcd as the upstream nightly job, for the etcd-backed HA tests.
ARG ETCD_VERSION=v3.6.1

RUN arch="$(dpkg --print-architecture)" \
    && curl --retry 3 --retry-delay 2 -fsSL \
        "https://${GITHUB_ARTIFACTORY}/etcd-io/etcd/releases/download/${ETCD_VERSION}/etcd-${ETCD_VERSION}-linux-${arch}.tar.gz" \
        | tar -xz -C /tmp \
    && mv "/tmp/etcd-${ETCD_VERSION}-linux-${arch}/etcd" \
        "/tmp/etcd-${ETCD_VERSION}-linux-${arch}/etcdctl" /usr/local/bin/ \
    && rm -rf "/tmp/etcd-${ETCD_VERSION}-linux-${arch}"

# The HTTP metadata server used by the transfer engine tests.
RUN python3 -m pip install --no-cache-dir aiohttp

ENV PATH="/usr/local/go/bin:${PATH}"
WORKDIR /workspace
COPY . /workspace
RUN bash dependencies.sh -y

ENTRYPOINT []
CMD ["bash", "scripts/ci/run_unit_tests.sh"]
