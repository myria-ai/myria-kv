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

# A 1.x dummy client registering a large buffer, as an sglang host KV pool
# does (README.md, scenario A): allocate <GiB> of shared memory, touch it,
# register it, then put and read back values at offsets across the whole
# buffer, and keep reading one every second for <hold> seconds (a mapping the
# real client dropped shows up here).
#   bigreg.py <port> <GiB> <tag> <hold s>
# Prints unix times, so that the lines line up with probe.py's CSV.
import ctypes
import os
import sys
import threading
import time

sys.path.insert(0, os.environ.get("RIG", "/tmp/rc5"))
import store  # noqa: E402

port, gib, tag, hold = (
    int(sys.argv[1]),
    int(sys.argv[2]),
    sys.argv[3],
    float(sys.argv[4]),
)
size = gib << 30
value = 1 << 20
spots = 32


def log(msg):
    print("%.3f bigreg %s: %s" % (time.time(), tag, msg), flush=True)


s = store.MooncakeDistributedStore()
assert s.setup_dummy(64 << 20, 16 << 20, "127.0.0.1:%d" % port) == 0
pool = store.MooncakeHostMemAllocator().alloc(size)
assert pool
# Touch every page, as a pinned pool would be (ctypes calls drop the GIL).
chunk = size // 16
threads = [
    threading.Thread(target=ctypes.memset, args=(pool + k * chunk, 0, chunk))
    for k in range(16)
]
t = time.time()
for th in threads:
    th.start()
for th in threads:
    th.join()
log("%d GiB touched in %.1f s" % (gib, time.time() - t))
t = time.time()
rc = s.register_buffer(pool, size)
log("register_buffer -> %d in %.1f s" % (rc, time.time() - t))
if rc != 0:
    sys.exit(1)

# Values at offsets across the buffer, the last one at its end.
step = (size - value) // (spots - 1) // 4096 * 4096
offs = [k * step for k in range(spots - 1)] + [size - value]
keys = ["big_%s_%d" % (tag, k) for k in range(spots)]
for k, off in enumerate(offs):
    ctypes.memmove(pool + off, b"%016d" % k, 16)
    ctypes.memmove(pool + off + value - 16, b"%016d" % (k * 7), 16)
res = s.batch_put_from(keys, [pool + o for o in offs], [value] * spots)
log("put %d/%d" % (sum(1 for r in res if r == 0), spots))
for off in offs:
    ctypes.memset(pool + off, 0, value)
res = s.batch_get_into(keys, [pool + o for o in offs], [value] * spots)
good = sum(
    1
    for k, (r, off) in enumerate(zip(res, offs))
    if r == value
    and ctypes.string_at(pool + off, 16) == b"%016d" % k
    and ctypes.string_at(pool + off + value - 16, 16) == b"%016d" % (k * 7)
)
log("read back %d/%d correct" % (good, spots))

end = time.time() + hold
reads = failed = 0
first_fail = None
k = 0
while time.time() < end:
    off = offs[k % spots]
    r = s.batch_get_into([keys[k % spots]], [pool + off], [value])[0]
    reads += 1
    if r != value or ctypes.string_at(pool + off, 16) != b"%016d" % (k % spots):
        failed += 1
        if first_fail is None:
            first_fail = (time.time(), r)
    k += 1
    time.sleep(1)
log(
    "held %.0f s: %d reads, %d failed%s"
    % (
        hold,
        reads,
        failed,
        "" if not first_fail else ", first at %.3f code %d" % first_fail,
    )
)
