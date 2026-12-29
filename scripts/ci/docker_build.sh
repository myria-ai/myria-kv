#!/bin/bash
# Wrapper around `docker build` for CI, keeping verbose compiler warnings out
# of the job log. Runs `docker build --progress=plain "$@"` to a temporary
# file, printing the last 30 lines on success or the last 400 lines on failure.
set -uo pipefail

log=$(mktemp)
trap 'rm -f "${log}"' EXIT
docker build --progress=plain "$@" > "${log}" 2>&1
rc=$?
if [ "${rc}" -ne 0 ]; then
    echo "docker build failed (exit ${rc}); last 400 lines:"
    tail -n 400 "${log}"
else
    tail -n 30 "${log}"
fi
exit "${rc}"
