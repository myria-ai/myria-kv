"""CPU TCP regression tests for the generation-aware Python binding.

Run with PYTHONPATH pointing to the built engine module and LD_LIBRARY_PATH
pointing to the built libasio directory (also registered with CTest).
"""

import ctypes
import os
import time
import unittest
import uuid
from unittest.mock import patch

from engine import TransferEngine


class TcpInstanceBindingTest(unittest.TestCase):
    def setUp(self):
        self.env = patch.dict(
            os.environ, {"MC_FORCE_TCP": "1", "MC_TCP_WORKER_THREADS": "4"}
        )
        self.env.start()
        self.addCleanup(self.env.stop)
        self.engines = []
        self.buffers = []

    def tearDown(self):
        # Destroy engines before freeing registered memory.
        self.engines.clear()
        self.buffers.clear()

    def engine(self):
        engine = TransferEngine()
        self.assertEqual(engine.initialize("127.0.0.1", "P2PHANDSHAKE", "tcp", ""), 0)
        self.engines.append(engine)
        return engine

    def buffer(self, engine, size, fill):
        buffer = ctypes.create_string_buffer(bytes([fill]) * size)
        self.assertEqual(engine.register_memory(ctypes.addressof(buffer), size), 0)
        self.buffers.append(buffer)
        return buffer

    def test_uuid_is_per_engine_and_stable_across_registration(self):
        a, b = self.engine(), self.engine()
        before = a.get_instance_id()
        self.assertNotEqual(before, b.get_instance_id())
        self.assertEqual(uuid.UUID(hex=before).version, 4)
        self.assertEqual(uuid.UUID(hex=before).variant, uuid.RFC_4122)
        self.buffer(a, 4096, 0)
        self.assertEqual(before, a.get_instance_id())

    def test_real_write_with_and_without_pool(self):
        for pooled in ("0", "1"):
            with self.subTest(pooled=pooled), patch.dict(
                os.environ, {"MC_TCP_ENABLE_CONNECTION_POOL": pooled}
            ):
                a, b = self.engine(), self.engine()
                src = self.buffer(a, 131072, 0x53)
                dst = self.buffer(b, 131072, 0)
                for _ in range(2):
                    rc = a.batch_transfer_sync_write_instance(
                        f"127.0.0.1:{b.get_rpc_port()}",
                        b.get_instance_id(),
                        [ctypes.addressof(src)],
                        [ctypes.addressof(dst)],
                        [131072],
                    )
                    self.assertEqual(rc, 0)
                    self.assertEqual(dst.raw[:131072], src.raw[:131072])

    def test_wrong_generation_never_writes(self):
        a, b = self.engine(), self.engine()
        src, dst = self.buffer(a, 4096, 0x53), self.buffer(b, 4096, 0)
        rc = a.batch_transfer_sync_write_instance(
            f"127.0.0.1:{b.get_rpc_port()}",
            a.get_instance_id(),
            [ctypes.addressof(src)],
            [ctypes.addressof(dst)],
            [4096],
        )
        self.assertEqual(rc, -1)
        self.assertEqual(dst.raw[:4096], bytes(4096))

    def test_status_distinguishes_drain_from_resumed_instance(self):
        a, b = self.engine(), self.engine()
        address = f"127.0.0.1:{b.get_rpc_port()}"
        instance = b.get_instance_id()
        self.buffer(b, 4096, 0)
        self.assertEqual(a.control_instance(address, instance, "status"), 0)
        self.assertGreaterEqual(a.control_instance(address, instance, "drain"), 0)
        self.assertEqual(a.control_instance(address, instance, "status"), 2)
        self.assertEqual(a.control_instance(address, instance, "resume"), 0)
        self.assertEqual(a.control_instance(address, instance, "status"), 0)

    def test_partial_batch_failure_drains_before_return_and_does_not_retry(self):
        a, b = self.engine(), self.engine()
        size = 8 * 1024 * 1024
        src, dst = self.buffer(a, size, 0x53), self.buffer(b, size, 0)
        address = f"127.0.0.1:{b.get_rpc_port()}"
        rc = a.batch_transfer_sync_write_instance(
            address,
            b.get_instance_id(),
            [ctypes.addressof(src)] * 2,
            [0, ctypes.addressof(dst)],
            [16, size],
        )
        self.assertEqual(rc, -1)
        # The caller can reuse its source immediately after failure. There
        # must be no outstanding source reads, nor automatic WRITE replay.
        ctypes.memset(ctypes.addressof(src), 0x24, size)
        after = dst.raw[:size]
        time.sleep(0.1)
        self.assertEqual(dst.raw[:size], after)
        # Request failure no longer invalidates the peer generation. The PD
        # caller owns quarantine; explicitly quiesce the receiver before
        # asserting that subsequent writes are rejected until resume.
        self.assertGreaterEqual(
            a.control_instance(address, b.get_instance_id(), "drain"), 0
        )
        self.assertEqual(
            a.control_instance(address, b.get_instance_id(), "status"), 2
        )
        self.assertEqual(
            a.batch_transfer_sync_write_instance(
                address,
                b.get_instance_id(),
                [ctypes.addressof(src)],
                [ctypes.addressof(dst)],
                [size],
            ),
            -1,
        )
        self.assertEqual(dst.raw[:size], after)
        self.assertEqual(
            a.control_instance(address, b.get_instance_id(), "resume"), 0
        )
        self.assertEqual(
            a.batch_transfer_sync_write_instance(
                address,
                b.get_instance_id(),
                [ctypes.addressof(src)],
                [ctypes.addressof(dst)],
                [size],
            ),
            0,
        )
        self.assertEqual(dst.raw[:size], src.raw[:size])


if __name__ == "__main__":
    unittest.main()
