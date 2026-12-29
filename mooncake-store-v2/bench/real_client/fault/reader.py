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

# Reads random keys of fill.py's (README.md, scenario C) and records every
# call in probe.py's CSV, to see how many of them the master knows about while
# a restarted real client registers its disk again.
#   reader.py <port> <tag> <keys> <value bytes> <batch> <interval ms> <seconds>
#             <out csv>
import os
import random
import sys
import time

sys.path.insert(0, os.environ.get("RIG", "/tmp/rc5"))
import store  # noqa: E402

port, tag, n, size, batch = (
    int(a) if k != 1 else a for k, a in enumerate(sys.argv[1:6])
)
interval, seconds, out = float(sys.argv[6]) / 1e3, float(sys.argv[7]), sys.argv[8]
s = store.MooncakeDistributedStore()
assert s.setup_dummy(64 << 20, 16 << 20, "127.0.0.1:%d" % port) == 0
pool = store.MooncakeHostMemAllocator().alloc(batch * size)
assert s.register_buffer(pool, batch * size) == 0
bufs = [pool + i * size for i in range(batch)]
f = open(out, "w", buffering=1)
end = time.time() + seconds
while time.time() < end:
    keys = ["fill_%s_%d" % (tag, random.randrange(n)) for _ in range(batch)]
    t = time.time()
    res = s.batch_get_into(keys, bufs, [size] * batch)
    dt = time.time() - t
    errors = {}
    for r in res:
        if r != size:
            errors[str(r)] = errors.get(str(r), 0) + 1
    f.write(
        "%.3f,get,%.6f,%d,%d,%s\n"
        % (
            t,
            dt,
            sum(1 for r in res if r == size),
            batch,
            ";".join("%s:%d" % e for e in errors.items()) or "-",
        )
    )
    time.sleep(max(0.0, interval - (time.time() - t)))
