#!/bin/bash
# Removes the containers and images that earlier runs of ci.yml and
# nightly.yml left on the runner host: a cancelled run skips its cleanup
# steps, and each run tags its images with its own run id. The mooncake-build
# runner runs one job at a time (capacity 1), so no other job uses them.
# The ccache volume stays. A failure here only warns: an image still in use
# outside the CI must not fail the job.
set -euo pipefail

containers=$(docker ps -a --format '{{.Names}}' \
    | grep -E '^mooncake-(ci|nightly)-[a-z0-9-]+-[0-9]+$' || true)
if [ -n "${containers}" ]; then
    echo "Removing containers left by earlier runs:"
    echo "${containers}"
    # shellcheck disable=SC2086
    docker rm -f ${containers} || echo "warning: could not remove every container"
fi
images=$(docker images --format '{{.Repository}}:{{.Tag}}' \
    | grep -E '^mooncake-(ci|nightly)(-[a-z0-9-]+)?:[0-9]+$' || true)
if [ -n "${images}" ]; then
    echo "Removing images left by earlier runs:"
    echo "${images}"
    # shellcheck disable=SC2086
    docker image rm ${images} || echo "warning: could not remove every image"
fi
