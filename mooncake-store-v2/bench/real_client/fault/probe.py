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

# A 1.x dummy client (the module sglang loads) that keeps reading and writing
# small batches through one real client and records every call, to see stalls
# while something else happens (README.md).
#   probe.py <port> <tag> <keys> <value bytes> <batch> <interval ms> <seconds>
#            <out csv>
# It puts <keys> keys first (PREFER: a segment name for all their replicas),
# then every interval reads the next batch of them and checks their stamps;
# every PUT_EVERY-th call (default 4) puts a batch of new keys instead.
# CSV: start (unix s), op, seconds, ok, n, error codes ("-" or code:count;...).
# Prints a summary at the end (summarize() also reads a CSV back).
import ctypes
import os
import sys
import time

sys.path.insert(0, os.environ.get("RIG", "/tmp/rc5"))


def summarize(path, since=0.0):
    rows = []
    with open(path) as f:
        for line in f:
            t, op, dt, ok, n, err = line.rstrip("\n").split(",")
            if float(t) >= since:
                rows.append((float(t), op, float(dt), int(ok), int(n), err))
    if not rows:
        return "no calls"
    lat = sorted(r[2] for r in rows)
    bad = sum(r[4] - r[3] for r in rows)
    errors = {}
    for r in rows:
        if r[5] != "-":
            for kv in r[5].split(";"):
                k, v = kv.split(":")
                errors[k] = errors.get(k, 0) + int(v)
    # The longest time without a call ending well.
    ends = sorted(r[0] + r[2] for r in rows if r[3] == r[4])
    gap = max((b - a for a, b in zip(ends, ends[1:])), default=0.0)
    slow = [r for r in rows if r[2] > 0.1]
    out = "%d calls, %d keys failed %s, p50 %.2f ms p99 %.2f ms max %.0f ms, " % (
        len(rows),
        bad,
        errors or "",
        lat[len(lat) // 2] * 1e3,
        lat[int(len(lat) * 0.99)] * 1e3,
        lat[-1] * 1e3,
    )
    out += "longest gap between good calls %.2f s, %d calls > 100 ms" % (gap, len(slow))
    if slow:
        out += " (first at +%.1f s)" % (slow[0][0] - rows[0][0])
    return out


def main():
    import store

    port, tag, n, size, batch = (
        int(sys.argv[1]),
        sys.argv[2],
        int(sys.argv[3]),
        int(sys.argv[4]),
        int(sys.argv[5]),
    )
    interval, seconds, out = float(sys.argv[6]) / 1e3, float(sys.argv[7]), sys.argv[8]
    put_every = int(os.environ.get("PUT_EVERY", "4"))
    s = store.MooncakeDistributedStore()
    assert s.setup_dummy(64 << 20, 16 << 20, "127.0.0.1:%d" % port) == 0
    pool_keys = n + batch  # the read set and one batch of new keys
    pool = store.MooncakeHostMemAllocator().alloc(pool_keys * size)
    assert s.register_buffer(pool, pool_keys * size) == 0
    keys = ["pr_%s_%d" % (tag, i) for i in range(n)]
    bufs = [pool + i * size for i in range(n)]
    put_bufs = [pool + (n + i) * size for i in range(batch)]
    config = None
    if os.environ.get("PREFER"):
        config = store.ReplicateConfig()
        config.replica_num = 1
        config.preferred_segments = [os.environ["PREFER"]]

    def put(k, b):
        return (
            s.batch_put_from(k, b, [size] * len(k), config)
            if config
            else (s.batch_put_from(k, b, [size] * len(k)))
        )

    for i in range(n):
        ctypes.memmove(bufs[i], b"%016d" % i, 16)
    for j in range(0, n, batch):
        res = put(keys[j : j + batch], bufs[j : j + batch])
        assert all(r == 0 for r in res), res
    f = open(out, "w", buffering=1)
    end = time.time() + seconds
    call = 0
    j = 0
    new = 0
    while time.time() < end:
        t = time.time()
        if put_every and call % put_every == put_every - 1:
            k = ["pr_%s_new_%d" % (tag, new + i) for i in range(batch)]
            new += batch
            res = put(k, put_bufs)
            good = [r == 0 for r in res]
            op = "put"
        else:
            idx = [(j + i) % n for i in range(batch)]
            j += batch
            for i in idx:
                ctypes.memset(bufs[i], 0, 16)
            res = s.batch_get_into(
                [keys[i] for i in idx], [bufs[i] for i in idx], [size] * batch
            )
            good = [
                r == size and ctypes.string_at(bufs[i], 16) == b"%016d" % i
                for r, i in zip(res, idx)
            ]
            op = "get"
        dt = time.time() - t
        errors = {}
        for r, g in zip(res, good):
            if not g:
                code = "wrong" if r == size else str(r)
                errors[code] = errors.get(code, 0) + 1
        f.write(
            "%.3f,%s,%.6f,%d,%d,%s\n"
            % (
                t,
                op,
                dt,
                sum(good),
                len(res),
                ";".join("%s:%d" % e for e in errors.items()) or "-",
            )
        )
        call += 1
        time.sleep(max(0.0, interval - (time.time() - t)))
    f.close()
    print("probe %s: %s" % (tag, summarize(out)), flush=True)


if __name__ == "__main__":
    main()
