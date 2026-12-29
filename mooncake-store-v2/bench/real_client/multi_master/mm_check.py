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

# Dummy-client traffic for the multi-master test, through the Python module
# sglang loads: puts values whose bytes follow from their keys, reads them
# back and checks every byte; and, through master-router's C ABI, which
# cluster each key routes to.
#   mm_check.py put <dummy port> <tag> <n> <value bytes>
#   mm_check.py get <dummy port> <tag> <n> <value bytes>
#   mm_check.py route <root etcd ip> <root cid> <tag> <n> <out prefix>
#       writes <out prefix>.<cluster id> with that cluster's keys, sorted
#   mm_check.py which <dummy port> <tag> <n> <value bytes> <out>
#       as get, key by key: the failing keys and their codes into <out>
import ctypes
import hashlib
import os
import sys
import time

RIG = os.environ.get("RIG", "/tmp/rc6")
BATCH = 32


def key(tag, i):
    return "mm_%s_%d" % (tag, i)


def value(k, size):
    h = hashlib.sha256(k.encode()).digest()
    return (h * (size // len(h) + 1))[:size]


def store_for(port, size):
    sys.path.insert(0, RIG)
    import store  # noqa: E402

    s = store.MooncakeDistributedStore()
    assert s.setup_dummy(64 << 20, 16 << 20, "127.0.0.1:%d" % port) == 0
    pool = store.MooncakeHostMemAllocator().alloc(BATCH * size)
    assert s.register_buffer(pool, BATCH * size) == 0
    return store, s, pool


def put(port, tag, n, size):
    store, s, pool = store_for(port, size)
    config = store.ReplicateConfig()
    config.replica_num = 1
    codes = {}
    t0 = time.time()
    for j in range(0, n, BATCH):
        keys = [key(tag, i) for i in range(j, min(n, j + BATCH))]
        for i, k in enumerate(keys):
            ctypes.memmove(pool + i * size, value(k, size), size)
        res = s.batch_put_from(
            keys,
            [pool + i * size for i in range(len(keys))],
            [size] * len(keys),
            config,
        )
        for r in res:
            codes[r] = codes.get(r, 0) + 1
    print("put %s: %d keys in %.1f s, results %s" % (tag, n, time.time() - t0, codes))


def get(port, tag, n, size):
    store, s, pool = store_for(port, size)
    ok = bad = 0
    codes = {}
    t0 = time.time()
    for j in range(0, n, BATCH):
        keys = [key(tag, i) for i in range(j, min(n, j + BATCH))]
        ctypes.memset(pool, 0, BATCH * size)
        res = s.batch_get_into(
            keys, [pool + i * size for i in range(len(keys))], [size] * len(keys)
        )
        for i, (k, r) in enumerate(zip(keys, res)):
            if r != size:
                codes[r] = codes.get(r, 0) + 1
            elif ctypes.string_at(pool + i * size, size) == value(k, size):
                ok += 1
            else:
                bad += 1
    print(
        "get %s: %d keys in %.1f s: %d read and right, %d WRONG BYTES, others %s"
        % (tag, n, time.time() - t0, ok, bad, codes)
    )


class Route(ctypes.Structure):
    _fields_ = [
        ("cluster_id", ctypes.c_char * 64),
        ("leader", ctypes.c_char * 64),
        ("leader_version", ctypes.c_int64),
        ("table_version", ctypes.c_int64),
        ("vnode", ctypes.c_uint16),
    ]


def route(root, cid, tag, n, out):
    lib = ctypes.CDLL(os.path.join(RIG, "libmooncake_master_router.so"))
    lib.master_router_create.restype = ctypes.c_void_p
    lib.master_router_create.argtypes = [
        ctypes.c_char_p,
        ctypes.c_char_p,
        ctypes.c_int,
        ctypes.c_void_p,
        ctypes.c_void_p,
    ]
    lib.master_router_lookup.argtypes = [
        ctypes.c_void_p,
        ctypes.c_char_p,
        ctypes.c_size_t,
        ctypes.POINTER(Route),
    ]
    lib.master_router_destroy.argtypes = [ctypes.c_void_p]
    r = lib.master_router_create(
        ("etcd://%s:23790" % root).encode(), cid.encode(), 3000, None, None
    )
    assert r
    by = {}
    version = 0
    for i in range(n):
        k = key(tag, i).encode()
        o = Route()
        assert lib.master_router_lookup(r, k, len(k), ctypes.byref(o)) == 0
        by.setdefault(o.cluster_id.decode(), []).append(k.decode())
        version = o.table_version
    lib.master_router_destroy(r)
    for c, keys in sorted(by.items()):
        with open("%s.%s" % (out, c), "w") as f:
            f.write("".join(k + "\n" for k in sorted(keys)))
    print(
        "route %s (table version %d): %s"
        % (
            tag,
            version,
            ", ".join("%s %d" % (c, len(v)) for c, v in sorted(by.items())),
        )
    )


def which(port, tag, n, size, out):
    # Like get, one key at a time: the failing keys' names into `out`.
    store, s, pool = store_for(port, size)
    bad = []
    for i in range(n):
        k = key(tag, i)
        r = s.batch_get_into([k], [pool], [size])[0]
        if r != size:
            bad.append("%s %d" % (k, r))
    open(out, "w").write("".join(b + "\n" for b in sorted(bad)))
    print("which %s: %d failing" % (tag, len(bad)))


cmd = sys.argv[1]
if cmd == "put":
    put(int(sys.argv[2]), sys.argv[3], int(sys.argv[4]), int(sys.argv[5]))
elif cmd == "get":
    get(int(sys.argv[2]), sys.argv[3], int(sys.argv[4]), int(sys.argv[5]))
elif cmd == "route":
    route(sys.argv[2], sys.argv[3], sys.argv[4], int(sys.argv[5]), sys.argv[6])
elif cmd == "which":
    which(
        int(sys.argv[2]), sys.argv[3], int(sys.argv[4]), int(sys.argv[5]), sys.argv[6]
    )
