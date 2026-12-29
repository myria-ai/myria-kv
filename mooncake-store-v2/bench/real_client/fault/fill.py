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

# Fills a real client's disk tier with many small values (README.md, scenario
# C): <keys> keys of <value bytes>, in batches, all replicas in PREFER (its
# own segment), retrying the batches the master turns away while offload
# catches up. The offload heartbeat then writes them to that host's disk.
#   fill.py <port> <tag> <keys> <value bytes> <batch>
import os
import sys
import time

sys.path.insert(0, os.environ.get("RIG", "/tmp/rc5"))
import store  # noqa: E402

port, tag, n, size, batch = (
    int(a) if k != 1 else a for k, a in enumerate(sys.argv[1:6])
)
s = store.MooncakeDistributedStore()
assert s.setup_dummy(64 << 20, 16 << 20, "127.0.0.1:%d" % port) == 0
pool = store.MooncakeHostMemAllocator().alloc(batch * size)
assert s.register_buffer(pool, batch * size) == 0
config = store.ReplicateConfig()
config.replica_num = 1
config.preferred_segments = [os.environ["PREFER"]]
t0 = time.time()
done = retries = 0
last = t0
for j in range(0, n, batch):
    keys = ["fill_%s_%d" % (tag, j + i) for i in range(min(batch, n - j))]
    bufs = [pool + i * size for i in range(len(keys))]
    while keys:
        res = s.batch_put_from(keys, bufs[: len(keys)], [size] * len(keys), config)
        left = [k for k, r in zip(keys, res) if r != 0 and r != -705]  # -705: exists
        done += len(keys) - len(left)
        if left:
            retries += 1
            time.sleep(0.2)
        keys = left
    if time.time() - last > 10:
        last = time.time()
        print(
            "%s: %d keys, %.0f keys/s, %d retries"
            % (tag, done, done / (last - t0), retries),
            flush=True,
        )
print(
    "%s: done, %d keys in %.0f s, %d retries" % (tag, done, time.time() - t0, retries),
    flush=True,
)
