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

# Puts batches into one host's memory throughout (scenario F, real-client.md
# 9.8: the Put lease), every call recorded as reader.py does: a put of a
# host gone fails at once once its memory lease is down, not each batch
# waiting on TE. All replicas in PREFER (that host's segment); new keys
# every batch.
#   writer.py <port> <tag> <value bytes> <batch> <interval ms> <seconds>
#             <out csv>
import os
import sys
import time

sys.path.insert(0, os.environ.get("RIG", "/tmp/rc5"))
import store  # noqa: E402

port, tag, size, batch = (int(a) if k != 1 else a for k, a in enumerate(sys.argv[1:5]))
interval, seconds, out = float(sys.argv[5]) / 1e3, float(sys.argv[6]), sys.argv[7]
s = store.MooncakeDistributedStore()
assert s.setup_dummy(64 << 20, 16 << 20, "127.0.0.1:%d" % port) == 0
pool = store.MooncakeHostMemAllocator().alloc(batch * size)
assert s.register_buffer(pool, batch * size) == 0
bufs = [pool + i * size for i in range(batch)]
config = store.ReplicateConfig()
config.replica_num = 1
config.preferred_segments = [os.environ["PREFER"]]
f = open(out, "w", buffering=1)
end = time.time() + seconds
j = 0
while time.time() < end:
    keys = ["put_%s_%d" % (tag, j + i) for i in range(batch)]
    j += batch
    t = time.time()
    res = s.batch_put_from(keys, bufs, [size] * batch, config)
    dt = time.time() - t
    errors = {}
    for r in res:
        if r != 0:
            errors[str(r)] = errors.get(str(r), 0) + 1
    f.write(
        "%.3f,put,%.6f,%d,%d,%s\n"
        % (
            t,
            dt,
            sum(1 for r in res if r == 0),
            batch,
            ";".join("%s:%d" % e for e in errors.items()) or "-",
        )
    )
    time.sleep(max(0.0, interval - (time.time() - t)))
