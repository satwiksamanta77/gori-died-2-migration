"""Fake tests for gori_deploy.parallel_transfer.

No telethon, no network: part engine, sender pool and transferrer
glue are exercised with injected fakes. Run from deploy/:
  PYTHONPATH=src python3 -m unittest discover -s tests \
      -p test_parallel_transfer.py -v
"""
import asyncio
import hashlib
import os
import sys
import tempfile
import unittest
from types import SimpleNamespace

sys.path.insert(0, os.path.join(os.path.dirname(__file__), "..", "src"))

from gori_deploy.parallel_transfer import (
    BIG_FILE_THRESHOLD, CdnRedirectError, ParallelTransferError,
    ParallelTransferrer, SenderPool, connection_count_for,
    download_parts, plan_parts, upload_parts)

MB = 1024 * 1024


def run(coro):
    return asyncio.run(coro)


class PlanTests(unittest.TestCase):
    def test_plan_parts_exact_cover(self):
        parts = plan_parts(10, part_size=4)
        self.assertEqual(parts, [(0, 0, 4), (1, 4, 4), (2, 8, 2)])
        self.assertEqual(plan_parts(8, part_size=4),
                         [(0, 0, 4), (1, 4, 4)])
        with self.assertRaises(ValueError):
            plan_parts(0)

    def test_connection_count_scaling_and_clamps(self):
        self.assertEqual(connection_count_for(133 * MB, 0, 8 * MB), 0)
        self.assertEqual(connection_count_for(4 * MB, 4, 8 * MB), 0)
        self.assertEqual(connection_count_for(20 * MB, 4, 8 * MB), 3)
        self.assertEqual(connection_count_for(50 * MB, 4, 8 * MB), 4)
        self.assertEqual(connection_count_for(133 * MB, 4, 8 * MB), 4)
        self.assertEqual(connection_count_for(900 * MB, 99, 8 * MB), 8)


class PartEngineTests(unittest.TestCase):
    def test_download_out_of_order_writes_exact_bytes(self):
        data = bytes(range(256)) * 40          # 10240 bytes
        with tempfile.TemporaryDirectory() as td:
            path = os.path.join(td, "f.bin")

            async def fetch(worker, index, offset, length):
                # Later parts finish first: offsets must still land.
                await asyncio.sleep(0.01 * (5 - index))
                return data[offset:offset + length]

            written = run(download_parts(fetch, len(data), path, 4,
                                         part_size=2048))
            self.assertEqual(written, len(data))
            with open(path, "rb") as fh:
                self.assertEqual(fh.read(), data)

    def test_download_short_part_fails_and_removes_partial(self):
        with tempfile.TemporaryDirectory() as td:
            path = os.path.join(td, "f.bin")

            async def fetch(worker, index, offset, length):
                return b"x" * (length - 1)

            with self.assertRaises(ParallelTransferError):
                run(download_parts(fetch, 4096, path, 2, part_size=2048))
            # Sparse preallocated file must not survive to pass a
            # later size check with zero holes.
            self.assertFalse(os.path.exists(path))

    def test_download_worker_failure_cancels_and_propagates(self):
        calls = []

        async def fetch(worker, index, offset, length):
            calls.append(index)
            if index == 1:
                raise RuntimeError("boom")
            await asyncio.sleep(0.05)
            return b"x" * length

        with tempfile.TemporaryDirectory() as td:
            with self.assertRaises(RuntimeError):
                run(download_parts(fetch, 8192, os.path.join(td, "f"),
                                   2, part_size=2048))

    def test_upload_parts_data_and_order(self):
        data = os.urandom(10000)
        sent = {}
        with tempfile.TemporaryDirectory() as td:
            path = os.path.join(td, "f.bin")
            with open(path, "wb") as fh:
                fh.write(data)

            async def send(worker, index, chunk):
                await asyncio.sleep(0.001 * (index % 3))
                sent[index] = chunk
                return True

            count = run(upload_parts(send, len(data), path, 3,
                                     part_size=2048))
            self.assertEqual(count, 5)
            rebuilt = b"".join(sent[i] for i in range(count))
            self.assertEqual(rebuilt, data)

    def test_upload_false_part_and_size_change_refused(self):
        with tempfile.TemporaryDirectory() as td:
            path = os.path.join(td, "f.bin")
            with open(path, "wb") as fh:
                fh.write(b"x" * 4096)

            async def send_false(worker, index, chunk):
                return False

            with self.assertRaises(ParallelTransferError):
                run(upload_parts(send_false, 4096, path, 2,
                                 part_size=2048))
            with self.assertRaises(ParallelTransferError):
                run(upload_parts(send_false, 8192, path, 2,
                                 part_size=2048))


class FakeSender:
    def __init__(self, dc_id):
        self.dc_id = dc_id
        self.disconnected = False

    async def disconnect(self):
        self.disconnected = True


class PoolTests(unittest.TestCase):
    def test_pool_reuses_and_drops_broken(self):
        created = []

        async def factory(client, dc_id, dc_port):
            sender = FakeSender(dc_id)
            created.append((dc_id, dc_port, sender))
            return sender

        async def scenario():
            pool = SenderPool(object(), dc_port=443, max_senders=4,
                              sender_factory=factory)
            first = await pool.acquire(2, 3)
            pool.release(2, first, broken=[first[0]])
            await asyncio.sleep(0.01)  # broken disconnect is scheduled
            second = await pool.acquire(2, 3)
            # 2 reused + 1 fresh; broken one disconnected, not reused.
            self.assertEqual(len(created), 4)
            self.assertTrue(created[0][2].disconnected)
            self.assertNotIn(created[0][2], second)
            self.assertTrue(all(port == 443 for _, port, _ in created))
            pool.release(2, second)
            await pool.close()
            self.assertTrue(all(s.disconnected for _, _, s in created))

        run(scenario())

    def test_pool_acquire_failure_returns_partial(self):
        attempts = []

        async def factory(client, dc_id, dc_port):
            attempts.append(dc_id)
            if len(attempts) == 2:
                raise ConnectionError("dc unreachable")
            return FakeSender(dc_id)

        async def scenario():
            pool = SenderPool(object(), sender_factory=factory)
            with self.assertRaises(ConnectionError):
                await pool.acquire(1, 3)
            # The one created sender went back to idle, not leaked:
            # next acquire reuses it (factory called once more only
            # for the second slot).
            senders = await pool.acquire(1, 2)
            self.assertEqual(len(senders), 2)
            self.assertEqual(len(attempts), 3)
            await pool.close()

        run(scenario())


# ------------------------------------------------------------ transferrer
class FloodWaitError(Exception):
    def __init__(self, seconds):
        super().__init__(f"flood {seconds}")
        self.seconds = seconds


class FileReferenceExpiredError(Exception):
    pass


def fake_builders():
    return {
        "get_file": lambda loc, off, lim: ("get", loc, off, lim),
        "save_big": lambda fid, i, n, data: ("big", fid, i, n, data),
        "save_small": lambda fid, i, data: ("small", fid, i, data),
        "input_big": lambda fid, n, name: SimpleNamespace(
            kind="big", id=fid, parts=n, name=name),
        "input_small": lambda fid, n, name, md5: SimpleNamespace(
            kind="small", id=fid, parts=n, name=name, md5=md5),
        "is_cdn_redirect": lambda r: getattr(r, "cdn", False),
        "result_bytes": lambda r: r.bytes,
    }


class FakeClient:
    """_call(sender, request) over an in-memory file store."""

    def __init__(self, data=b""):
        self.data = data
        self.session = SimpleNamespace(dc_id=2, auth_key=object())
        self.calls = []
        self.errors = {}        # request kind -> [exceptions to raise]
        self.cdn = False
        self.concurrent = 0
        self.max_concurrent = 0

    async def _call(self, sender, request):
        self.concurrent += 1
        self.max_concurrent = max(self.max_concurrent, self.concurrent)
        try:
            await asyncio.sleep(0.001)
            self.calls.append((sender.dc_id, request))
            queue = self.errors.get(request[0])
            if queue:
                raise queue.pop(0)
            if request[0] == "get":
                _, _loc, offset, limit = request
                if self.cdn:
                    return SimpleNamespace(cdn=True, bytes=b"")
                return SimpleNamespace(
                    bytes=self.data[offset:offset + limit])
            return True
        finally:
            self.concurrent -= 1


def make_transferrer(client, **over):
    async def factory(_client, dc_id, dc_port):
        return FakeSender(dc_id)

    kwargs = dict(dc_port=443, max_connections=4, min_bytes=1024,
                  part_size=2048,
                  pool=SenderPool(client, dc_port=443,
                                  sender_factory=factory),
                  builders=fake_builders(),
                  location_resolver=lambda raw: (4, "LOC"),
                  file_id_factory=lambda: 424242)
    kwargs.update(over)
    return ParallelTransferrer(client, **kwargs)


class TransferrerTests(unittest.TestCase):
    def test_download_parallel_exact_and_pooled(self):
        data = os.urandom(9 * MB + 123)
        client = FakeClient(data)
        transferrer = make_transferrer(
            client, part_size=None, download_part_size=MB)
        with tempfile.TemporaryDirectory() as td:
            path = os.path.join(td, "lec.mp4")
            run(transferrer.download(object(), len(data), path))
            with open(path, "rb") as fh:
                self.assertEqual(fh.read(), data)
        # Parts really overlapped and went to the file DC (4).
        self.assertGreater(client.max_concurrent, 1)
        self.assertTrue(all(dc == 4 for dc, _ in client.calls))
        offsets = sorted(req[2] for _, req in client.calls)
        self.assertEqual(offsets, [i * MB for i in range(10)])

    def test_download_below_threshold_refused(self):
        transferrer = make_transferrer(FakeClient(b"x" * 10))
        with tempfile.TemporaryDirectory() as td:
            with self.assertRaises(ParallelTransferError):
                run(transferrer.download(object(), 10,
                                         os.path.join(td, "f")))

    def test_download_cdn_redirect_aborts(self):
        client = FakeClient(os.urandom(20000))
        client.cdn = True
        transferrer = make_transferrer(client)
        with tempfile.TemporaryDirectory() as td:
            path = os.path.join(td, "f")
            with self.assertRaises(CdnRedirectError):
                run(transferrer.download(object(), 20000, path))
            self.assertFalse(os.path.exists(path))

    def test_download_flood_and_ref_propagate_without_retry(self):
        for exc in (FloodWaitError(30), FileReferenceExpiredError()):
            client = FakeClient(os.urandom(20000))
            client.errors["get"] = [exc]
            transferrer = make_transferrer(client)
            with tempfile.TemporaryDirectory() as td:
                with self.assertRaises(type(exc)):
                    run(transferrer.download(
                        object(), 20000, os.path.join(td, "f")))
            # Exactly the in-flight batch, no retry storm.
            self.assertLessEqual(len(client.calls), 4)

    def test_download_transient_part_retried(self):
        data = os.urandom(20000)
        client = FakeClient(data)
        client.errors["get"] = [TimeoutError("getfile timeout")]
        transferrer = make_transferrer(client)
        with tempfile.TemporaryDirectory() as td:
            path = os.path.join(td, "f")
            run(transferrer.download(object(), len(data), path))
            with open(path, "rb") as fh:
                self.assertEqual(fh.read(), data)

    def test_upload_big_handle_parts(self):
        size = BIG_FILE_THRESHOLD + 5000
        client = FakeClient()
        # Upload parts are capped at 512KiB (official rule), so a
        # 10MiB+5000 file is 21 SaveBigFilePart parts, not 11x1MiB.
        transferrer = make_transferrer(
            client, min_bytes=1024, part_size=None,
            upload_part_size=512 * 1024)
        with tempfile.TemporaryDirectory() as td:
            path = os.path.join(td, "lec.mp4")
            with open(path, "wb") as fh:
                fh.write(os.urandom(size))
            handle = run(transferrer.upload(path, size, "lec.mp4"))
        self.assertEqual(handle.kind, "big")
        self.assertEqual(handle.id, 424242)
        self.assertEqual(handle.name, "lec.mp4")
        self.assertEqual(handle.parts, 21)
        sent = sorted(req[2] for _, req in client.calls)
        self.assertEqual(sent, list(range(21)))
        self.assertTrue(all(req[0] == "big" and req[3] == 21
                            for _, req in client.calls))
        # Upload parts go to the home DC (2), not the file DC.
        self.assertTrue(all(dc == 2 for dc, _ in client.calls))

    def test_upload_small_handle_md5(self):
        data = os.urandom(20000)
        client = FakeClient()
        transferrer = make_transferrer(client)
        with tempfile.TemporaryDirectory() as td:
            path = os.path.join(td, "a.bin")
            with open(path, "wb") as fh:
                fh.write(data)
            handle = run(transferrer.upload(path, len(data), "a.bin"))
        self.assertEqual(handle.kind, "small")
        self.assertEqual(handle.md5, hashlib.md5(data).hexdigest())
        self.assertTrue(all(req[0] == "small"
                            for _, req in client.calls))


if __name__ == "__main__":
    unittest.main()
