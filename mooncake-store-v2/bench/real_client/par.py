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

# One dummy client of par.sh, through the 1.x Python module (the one sglang
# loads), against the real client on this host: put or get in batches, each
# batch timed. Process <proc> (from 1) of <keys> keys each has keys
# (proc-1)*keys .. proc*keys-1, so a set put by one process can be read by
# several. Values carry a stamp, checked on get.
#   par.py <put|get> <proc> <keys> <value bytes> <batch> <start time> [passes]
# Environment: RC the real client's IP (it listens on that address, not on
# 127.0.0.1), TAG a key prefix, PREFER a segment name for every put (all the
# replicas there), RATE a put rate cap in MB/s for this process, KEY_BASE
# added to every key index, RIG the rig directory.
# Read-coalescing mode (get only):
#   SHARED    procs 1..SHARED read the same key range (starting at KEY_BASE);
#             procs SHARED+1.. read disjoint ranges after it so coalesced and
#             uncoalesced traffic can be mixed (default 0: all disjoint).
#   SHUFFLE   1 to reverse batch key order on even shared procs (default 0).
#   SYNC_DIR  directory used as a per-batch barrier across procs 1..SHARED so
#             multi-batch runs stay aligned (default unset: align at start only).
# Prints: role proc ok total seconds wrong batch-latencies(comma separated)
# error-counts(code:count, comma separated, or -)
import ctypes
import os
import sys
import time


def _sync_batch(sync_dir, step, proc, shared, timeout=5.0):
    step_dir = os.path.join(sync_dir, str(step))
    os.makedirs(step_dir, exist_ok=True)
    with open(os.path.join(step_dir, str(proc)), "w"):
        pass
    deadline = time.time() + timeout
    while time.time() < deadline:
        if len(os.listdir(step_dir)) >= shared:
            return
        time.sleep(0.0005)
    sys.stderr.write("par.py: sync barrier timeout at step %d proc %d\n" % (step, proc))


def _key_range_start(role, proc, n, key_base, shared):
    if role == "get" and shared > 0:
        return key_base if proc <= shared else key_base + (proc - shared) * n
    return key_base + (proc - 1) * n


def main():
    sys.path.insert(0, os.environ.get("RIG", "/tmp/rc2"))
    import store  # noqa: E402

    role, proc, n, size, batch = (
        sys.argv[1],
        int(sys.argv[2]),
        int(sys.argv[3]),
        int(sys.argv[4]),
        int(sys.argv[5]),
    )
    start = float(sys.argv[6])
    passes = int(sys.argv[7]) if len(sys.argv) > 7 else 1
    shared = int(os.environ.get("SHARED", "0"))
    shuffle = os.environ.get("SHUFFLE", "0") == "1"
    sync_dir = os.environ.get("SYNC_DIR", "")
    is_shared = role == "get" and shared > 0 and proc <= shared

    s = store.MooncakeDistributedStore()
    assert (
        s.setup_dummy(256 << 20, 16 << 20, os.environ.get("RC", "127.0.0.1") + ":50162")
        == 0
    )
    pool = store.MooncakeHostMemAllocator().alloc(n * size)
    assert s.register_buffer(pool, n * size) == 0
    key_base = int(os.environ.get("KEY_BASE", "0"))
    first = _key_range_start(role, proc, n, key_base, shared)
    keys = ["rc_%s_%d" % (os.environ.get("TAG", ""), first + i) for i in range(n)]
    bufs = [pool + i * size for i in range(n)]
    stamp = [b"%016d" % (first + i) for i in range(n)]
    rate = float(os.environ.get("RATE", "0")) * 1e6
    if role == "put":
        for i in range(n):
            ctypes.memmove(bufs[i], stamp[i], 16)
    else:
        ctypes.memset(pool, 0, n * size)
    config = None
    if os.environ.get("PREFER"):
        config = store.ReplicateConfig()
        config.replica_num = 1
        config.preferred_segments = [os.environ["PREFER"]]

    time.sleep(max(0.0, start - time.time()))
    t0 = time.time()
    ok = 0
    lat = []
    errors = {}
    got = [False] * n  # read in the last pass
    step = 0
    reverse_batch = is_shared and shuffle and proc % 2 == 0
    for _ in range(passes if role == "get" else 1):
        for j in range(0, n, batch):
            k, b = keys[j : j + batch], bufs[j : j + batch]
            if reverse_batch:
                k, b = k[::-1], b[::-1]
            if is_shared and shared > 1 and sync_dir:
                _sync_batch(sync_dir, step, proc, shared)
            step += 1
            t = time.time()
            if role == "put":
                res = (
                    s.batch_put_from(k, b, [size] * len(k), config)
                    if config
                    else s.batch_put_from(k, b, [size] * len(k))
                )
                good = 0
            else:
                res = s.batch_get_into(k, b, [size] * len(k))
                good = size
            lat.append(time.time() - t)
            for i, r in enumerate(res):
                idx = j + (len(k) - 1 - i if reverse_batch else i)
                got[idx] = r == good
                if r == good:
                    ok += 1
                else:
                    errors[r] = errors.get(r, 0) + 1
            if role == "put" and rate > 0:
                time.sleep(max(0.0, len(k) * size / rate - lat[-1]))
    dt = time.time() - t0
    wrong = 0
    if role == "get":
        wrong = sum(
            1 for i in range(n) if got[i] and ctypes.string_at(bufs[i], 16) != stamp[i]
        )
    total = n * (passes if role == "get" else 1)
    print(
        "%s %d %d %d %.4f %d %s %s"
        % (
            role,
            proc,
            ok,
            total,
            dt,
            wrong,
            ",".join("%.5f" % x for x in lat),
            ",".join("%d:%d" % e for e in sorted(errors.items())) or "-",
        )
    )


if __name__ == "__main__":
    main()
