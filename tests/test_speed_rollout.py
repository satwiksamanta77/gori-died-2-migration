"""Gemini speed rollout tests: cryptg gate, DL 1MiB precise /
UL 512KiB chunks, AIMD flood buckets, per-file JSON timing,
prefetch depth-2 pipeline (prepare/commit split, pace, disk
budget, expiry reprepare, ambiguous verify), and the explicit
slot-recovery append bypass (gate default 0).

No network/Telegram/Turso: fakes + sqlite + Turso fake pipeline.
Run: cd deploy && PYTHONPATH=src python3 -m unittest discover \
         -s tests -p 'test_speed_rollout.py' -v
"""
import asyncio
import os
import sys
import tempfile
import threading
import unittest
from pathlib import Path
from types import SimpleNamespace

sys.path.insert(0, os.path.join(os.path.dirname(__file__), "..", "src"))
sys.path.insert(0, os.path.dirname(__file__))

from gori_fixed.engine import Engine, EngineConfig
from gori_fixed.flood_control import FloodController
from gori_fixed.ledger import Ledger
from gori_fixed.models import (AmbiguousSendError, DefiniteSendError,
                               DestMessage, FloodWaitError,
                               PreparedHandleExpiredError, SourceMessage)
from gori_fixed.slots import slot_recovery_refusal
from gori_deploy import cli
from gori_deploy.parallel_transfer import (
    DOWNLOAD_PART_SIZE, UPLOAD_PART_SIZE, ParallelTransferrer,
    SenderPool)
from gori_deploy.telethon_adapter import TelethonTransport, crypto_backend

MB = 1024 * 1024
DEPLOY = Path(__file__).resolve().parent.parent


def run(coro):
    return asyncio.new_event_loop().run_until_complete(coro)


class FloodWaitFake(Exception):
    def __init__(self, seconds):
        super().__init__(f"flood wait {seconds}")
        self.seconds = seconds


FloodWaitFake.__name__ = "FloodWaitError"


class LimitInvalidError(Exception):
    pass


# ------------------------------------------------------------------- AIMD
class AimdTest(unittest.TestCase):
    def test_concurrency_halve_and_additive_recover(self):
        c = FloodController(max_connections=4, recover_after=2)
        self.assertEqual(c.cap("getfile"), 4)
        c.on_flood("getfile", 30)
        self.assertEqual(c.cap("getfile"), 2)
        self.assertEqual(c.cap("savepart"), 4)   # bucket isolation
        c.on_flood("getfile", 30)
        self.assertEqual(c.cap("getfile"), 1)
        c.on_flood("getfile", 30)
        self.assertEqual(c.cap("getfile"), 1)    # floor
        c.on_success("getfile")
        self.assertEqual(c.cap("getfile"), 1)    # streak < recover_after
        c.on_success("getfile")
        self.assertEqual(c.cap("getfile"), 2)    # additive +1
        for _ in range(10):
            c.on_success("getfile")
        self.assertEqual(c.cap("getfile"), 4)    # ceiling

    def test_send_pace_double_and_recover_to_floor(self):
        c = FloodController(base_pace_seconds=3.2, pace_recover_step=0.2)
        self.assertEqual(c.pace("send"), 3.2)
        c.on_flood("send", 60)
        self.assertEqual(c.pace("send"), 6.4)
        self.assertEqual(c.pace("edit"), 3.2)    # bucket isolation
        c.on_success("send")
        self.assertAlmostEqual(c.pace("send"), 6.2)
        for _ in range(100):
            c.on_success("send")
        self.assertEqual(c.pace("send"), 3.2)    # never below base
        snap = c.snapshot()
        self.assertEqual(snap["send"]["floods"], 1)
        self.assertEqual(snap["send"]["flood_seconds"], 60.0)

    def test_unknown_bucket_refused(self):
        c = FloodController()
        with self.assertRaises(ValueError):
            c.on_flood("nope", 1)


# ------------------------------------------------------------- chunk sizes
class ChunkSizeTest(unittest.TestCase):
    def _transferrer(self, client, builders, **over):
        async def factory(_c, dc_id, _port):
            return SimpleNamespace(dc_id=dc_id)
        kwargs = dict(dc_port=443, max_connections=4, min_bytes=1024,
                      pool=SenderPool(client, dc_port=443,
                                      sender_factory=factory),
                      builders=builders,
                      location_resolver=lambda raw: (4, "LOC"),
                      file_id_factory=lambda: 7)
        kwargs.update(over)
        return ParallelTransferrer(client, **kwargs)

    def _builders(self, calls):
        def get_file(loc, off, lim, precise=False):
            calls.append((off, lim, precise))
            return ("get", loc, off, lim)
        return {
            "get_file": get_file,
            "save_big": lambda fid, i, n, d: ("big", fid, i, n, d),
            "save_small": lambda fid, i, d: ("small", fid, i, d),
            "input_big": lambda fid, n, name: SimpleNamespace(
                kind="big", parts=n, name=name),
            "input_small": lambda fid, n, name, md5: SimpleNamespace(
                kind="small", parts=n, name=name, md5=md5),
            "is_cdn_redirect": lambda r: False,
            "result_bytes": lambda r: r.bytes,
        }

    def test_official_caps(self):
        self.assertEqual(DOWNLOAD_PART_SIZE, 1048576)
        self.assertEqual(UPLOAD_PART_SIZE, 524288)
        client = SimpleNamespace(session=SimpleNamespace(dc_id=2))
        with self.assertRaises(ValueError):
            self._transferrer(client, self._builders([]),
                              upload_part_size=MB)
        with self.assertRaises(ValueError):
            self._transferrer(client, self._builders([]),
                              download_part_size=2 * MB)
        with self.assertRaises(ValueError):
            self._transferrer(client, self._builders([]),
                              upload_part_size=1000)

    def test_download_1mib_precise_tail_full_limit(self):
        data = os.urandom(2 * MB + 123)
        calls = []

        class Client:
            session = SimpleNamespace(dc_id=2)

            async def _call(self, sender, request):
                _k, _loc, off, lim = request
                return SimpleNamespace(bytes=data[off:off + lim])

        tr = self._transferrer(Client(), self._builders(calls))
        with tempfile.TemporaryDirectory() as td:
            path = os.path.join(td, "f")
            run(tr.download(object(), len(data), path))
            with open(path, "rb") as fh:
                self.assertEqual(fh.read(), data)
        self.assertEqual(sorted(c[0] for c in calls), [0, MB, 2 * MB])
        # Every request (incl. tail) asks the full 1MiB precise limit.
        self.assertTrue(all(c[1] == MB and c[2] is True for c in calls))

    def test_limit_invalid_falls_back_512k_parallel(self):
        data = os.urandom(2 * MB + 123)
        calls = []
        state = {"failed": False}

        class Client:
            session = SimpleNamespace(dc_id=2)

            async def _call(self, sender, request):
                _k, _loc, off, lim = request
                if lim == MB and not state["failed"]:
                    state["failed"] = True
                    raise LimitInvalidError("LIMIT_INVALID")
                return SimpleNamespace(bytes=data[off:off + lim])

        tr = self._transferrer(Client(), self._builders(calls))
        with tempfile.TemporaryDirectory() as td:
            path = os.path.join(td, "f")
            run(tr.download(object(), len(data), path))
            with open(path, "rb") as fh:
                self.assertEqual(fh.read(), data)
        limits = {c[1] for c in calls}
        self.assertIn(MB, limits)
        self.assertIn(512 * 1024, limits)   # retried parallel at 512KiB


# ------------------------------------------------------- adapter prepare
def raw_msg(old_id=100, size=20 * MB):
    doc = SimpleNamespace(id=987654, size=size, mime_type="video/mp4",
                          attributes=[], thumbs=[])
    return SimpleNamespace(
        id=old_id, message="Lecture",
        media=SimpleNamespace(document=doc), document=doc, photo=None,
        poll=None, action=None,
        file=SimpleNamespace(name="lec.mp4", size=size,
                             mime_type="video/mp4", duration=60,
                             width=1280, height=720),
        grouped_id=None, sender_id=4242, thumb=None,
        reply_to=SimpleNamespace(reply_to_top_id=10))


def source(old_id=100, size=20 * MB):
    return SourceMessage(topic_root=10, old_msg_id=old_id, kind="media",
                         file_name="lec.mp4", size=size, duration=60,
                         caption="Lecture", width=1280, height=720,
                         mime="video/mp4", media_kind="video",
                         content_id="987654")


class FakeClient:
    def __init__(self):
        self.source_msgs = {100: raw_msg()}
        self.sent_files = []
        self.next_id = 9000
        self.send_errors = []
        self.dc_options = [SimpleNamespace(port=443)]

    async def connect(self):
        return True

    async def is_user_authorized(self):
        return True

    async def get_me(self):
        return SimpleNamespace(id=4242)

    async def get_messages(self, entity, ids=None):
        if isinstance(ids, (list, tuple)):
            return [self.source_msgs.get(i) for i in ids]
        return self.source_msgs.get(ids)

    async def download_media(self, message, file=None, thumb=None):
        with open(file, "wb") as fh:
            fh.truncate(message.file.size)
        return file

    async def iter_messages(self, entity, search=None, reply_to=None,
                            limit=None):
        raise FloodWaitFake(5)

    async def send_file(self, entity, file, caption=None, reply_to=None,
                        attributes=None, thumb=None, random_id=None,
                        force_document=None, mime_type=None,
                        file_name=None):
        self.sent_files.append(file)
        if self.send_errors:
            raise self.send_errors.pop(0)
        self.next_id += 1
        return SimpleNamespace(id=self.next_id)


class FakeTransferrer:
    def __init__(self):
        self.download_calls = []
        self.upload_calls = []
        self.max_connections = 4

    async def download(self, raw, size, path):
        self.download_calls.append(raw.id)
        with open(path, "wb") as fh:
            fh.truncate(size)
        return size

    async def upload(self, path, size, file_name):
        self.upload_calls.append(size)
        return SimpleNamespace(kind="handle", name=file_name, size=size)

    async def close(self):
        pass


class AdapterPrepareTest(unittest.TestCase):
    def setUp(self):
        self.client = FakeClient()
        self.transferrer = FakeTransferrer()
        self.records = []
        self.transport = TelethonTransport(
            client=self.client, source_chat_id=-100111,
            dest_chat_id=-100222, allowed_topics={10: 20},
            parallel_transferrer=self.transferrer,
            parallel_min_bytes=8 * MB,
            stats_sink=self.records.append)
        self.transport.download_retry_delay = 0

    def tearDown(self):
        self.transport.close()

    def timing(self, outcome=None):
        rows = [r for r in self.records
                if r.get("event") == "file_timing"
                and (outcome is None or r["outcome"] == outcome)]
        return rows

    def test_prepare_no_message_then_commit_timing(self):
        msg = source()
        prepared = self.transport.prepare(20, msg)
        self.assertEqual(self.client.sent_files, [])   # no message yet
        self.assertTrue(os.path.exists(prepared.path))
        new_id = self.transport.commit_prepared(
            20, msg, "Lecture [gori:v1:x]", prepared)
        self.assertEqual(new_id, 9001)
        self.assertEqual(self.client.sent_files[0].kind, "handle")
        self.assertFalse(os.path.exists(prepared.directory))
        rows = self.timing("sent")
        self.assertEqual(len(rows), 1)
        row = rows[0]
        self.assertEqual(row["bytes"], 20 * MB)
        for phase in ("dl", "ul", "send"):
            self.assertIsNotNone(row[f"{phase}_s"], phase)
        self.assertEqual(row["flood_getfile_count"], 0)
        self.assertIn("aimd", row)
        self.assertEqual(self.transport._prepared_reserved, 0)

    def test_discard_cleans_and_budget_refuses(self):
        prepared = self.transport.prepare(20, source())
        directory = prepared.directory
        self.transport.discard_prepared(prepared)
        self.transport.discard_prepared(prepared)   # idempotent
        self.assertFalse(os.path.exists(directory))
        self.assertEqual(len(self.timing("discarded")), 1)
        self.transport.prefetch_disk_budget_bytes = 10
        with self.assertRaises(DefiniteSendError) as cm:
            self.transport.prepare(20, source())
        self.assertEqual(cm.exception.meta["phase"], "prefetch_budget")

    def test_commit_flood_keeps_prepared_retry_succeeds(self):
        msg = source()
        prepared = self.transport.prepare(20, msg)
        self.client.send_errors = [FloodWaitFake(42)]
        with self.assertRaises(FloodWaitError):
            self.transport.commit_prepared(20, msg, "cap", prepared)
        self.assertTrue(os.path.exists(prepared.path))  # kept
        self.assertEqual(self.timing(), [])             # line still open
        self.assertEqual(self.transport.flood_controller.pace("send"),
                         6.4)                            # AIMD doubled
        new_id = self.transport.commit_prepared(20, msg, "cap", prepared)
        self.assertEqual(new_id, 9001)
        rows = self.timing("sent")
        self.assertEqual(len(rows), 1)
        self.assertEqual(rows[0]["flood_send_count"], 1)
        self.assertEqual(rows[0]["flood_send_seconds"], 42.0)
        self.assertEqual(rows[0]["send_attempts"], 2)

    def test_expired_and_filepart_rejection_are_expired_error(self):
        msg = source()
        prepared = self.transport.prepare(20, msg)
        prepared.created_at -= 100000
        with self.assertRaises(PreparedHandleExpiredError):
            self.transport.commit_prepared(20, msg, "cap", prepared)
        self.assertEqual(self.client.sent_files, [])
        prepared2 = self.transport.prepare(20, msg)
        self.client.send_errors = [
            RuntimeError("FILE_PART_INVALID part expired")]
        with self.assertRaises(PreparedHandleExpiredError):
            self.transport.commit_prepared(20, msg, "cap", prepared2)

    def test_search_flood_bucket_timing(self):
        with self.assertRaises(FloodWaitError):
            self.transport.search_dest(20, fingerprint="x")
        rows = [r for r in self.records
                if r.get("event") == "phase_timing"
                and r["bucket"] == "search"]
        self.assertEqual(len(rows), 1)
        self.assertEqual(rows[0]["flood_seconds"], 5)
        self.assertEqual(
            self.transport.flood_controller.snapshot()
            ["search"]["floods"], 1)

    def test_cryptg_backend_and_require_gate(self):
        self.assertIn(crypto_backend(),
                      ("cryptg", "pyaes-fallback-or-none"))
        if crypto_backend() == "cryptg":
            self.skipTest("cryptg installed here; gate passes")
        t = TelethonTransport(client=FakeClient(), require_cryptg=True,
                              stats_sink=lambda r: None)
        with self.assertRaises(DefiniteSendError):
            t.connect()
        t.close()


# -------------------------------------------------------- engine pipeline
class PipeTransport:
    def __init__(self, ledger):
        self.ledger = ledger
        self.dest = []
        self.next_id = 9000
        self.events = []
        self.prepare_calls = []
        self.commit_calls = []
        self.send_calls = []
        self.discarded = []
        self.intent_at_commit = {}
        self.prepare_errors = {}
        self.commit_errors = {}
        self.prepare_started = threading.Event()

    def _land(self, dest_topic_id, msg, caption):
        self.next_id += 1
        self.dest.append(DestMessage(
            self.next_id, dest_topic_id, msg.fingerprint, caption,
            msg.file_name, msg.size, duration=msg.duration,
            kind="video"))
        return self.next_id

    def list_dest(self, dest_topic_id):
        return [d for d in self.dest if d.dest_topic_id == dest_topic_id]

    def search_dest(self, dest_topic_id, fingerprint="",
                    marker_prefix=""):
        out = self.list_dest(dest_topic_id)
        if marker_prefix:
            out = [d for d in out
                   if d.marker_key_prefix == marker_prefix]
        if fingerprint:
            out = [d for d in out if d.fingerprint == fingerprint]
        return out

    def get_message(self, new_msg_id):
        return next((d for d in self.dest
                     if d.new_msg_id == new_msg_id), None)

    def prepare(self, dest_topic_id, msg):
        self.prepare_calls.append(msg.old_msg_id)
        self.events.append(("prepare", msg.old_msg_id))
        self.prepare_started.set()
        errors = self.prepare_errors.get(msg.old_msg_id)
        if errors:
            raise errors.pop(0)
        return {"old": msg.old_msg_id}

    def commit_prepared(self, dest_topic_id, msg, caption, prepared):
        self.commit_calls.append(msg.old_msg_id)
        self.events.append(("commit", msg.old_msg_id))
        row = self.ledger.upload(msg.topic_root, msg.old_msg_id)
        self.intent_at_commit[msg.old_msg_id] = (
            row["status"] if row else None)
        errors = self.commit_errors.get(msg.old_msg_id)
        if errors:
            exc = errors.pop(0)
            if isinstance(exc, AmbiguousSendError):
                self._land(dest_topic_id, msg, caption)
            raise exc
        return self._land(dest_topic_id, msg, caption)

    def discard_prepared(self, prepared):
        self.discarded.append(prepared["old"])

    def send(self, dest_topic_id, msg, caption):
        self.send_calls.append(msg.old_msg_id)
        self.events.append(("send", msg.old_msg_id))
        return self._land(dest_topic_id, msg, caption)

    def bot_copy(self, dest_topic_id, msg, caption):
        raise DefiniteSendError("no bot", meta={})

    def send_album(self, dest_topic_id, msgs, captions):
        return [self._land(dest_topic_id, m, c)
                for m, c in zip(msgs, captions)]

    def send_placeholder(self, dest_topic_id, msg, text):
        self.next_id += 1
        return self.next_id

    def find_topics(self, title):
        return []

    def create_topic(self, title, random_id):
        return 555

    def delete_messages(self, dest_topic_id, ids):
        return {}


def pipe_msg(old, size=100):
    return SourceMessage(10, old, "media", f"f{old}.mp4", size, 60,
                         "cap", media_kind="video", mime="video/mp4")


class EnginePipelineTest(unittest.TestCase):
    def setup(self, cfg=None):
        self.now = [1_700_000_000.0]
        self.sleeps = []
        led = Ledger()
        led.upsert_topic(10, "course", True, True, top_msg=999)
        led.set_dest_mapping(10, 555, "course")
        tr = PipeTransport(led)

        def sleeper(seconds):
            self.sleeps.append(seconds)
            self.now[0] += seconds

        eng = Engine(led, tr, cfg or EngineConfig(prefetch_depth=2),
                     sleeper=sleeper, clock=lambda: self.now[0])
        claim = led.claim(10, "shard-0", eng.cfg.lease_seconds,
                          eng.cfg.budget_seconds, now=self.now[0])
        return led, tr, eng, claim

    def test_depth2_overlap_order_pace_intent(self):
        led, tr, eng, claim = self.setup()
        orig_commit = tr.commit_prepared

        def commit101_waits_prepare(dest, msg, caption, prepared):
            if msg.old_msg_id == 101:
                # First file has no prepared handle (normal send);
                # this branch is for later commits.
                pass
            return orig_commit(dest, msg, caption, prepared)

        tr.commit_prepared = commit101_waits_prepare
        orig_send = tr.send

        def send101_waits(dest, msg, caption):
            if msg.old_msg_id == 101:
                # Prepare of 102 must overlap the current commit.
                assert tr.prepare_started.wait(timeout=5), \
                    "prefetch did not overlap current send"
            return orig_send(dest, msg, caption)

        tr.send = send101_waits
        r = eng.process_topic(
            claim, 555, [pipe_msg(i) for i in (101, 102, 103, 104)])
        self.assertIsNone(r.parked_at, r.reason)
        self.assertEqual(r.confirmed, 4)
        # Ordered commits: 101 normal (nothing prefetched before it),
        # then prepared commits in old-id order.
        self.assertEqual(tr.send_calls, [101])
        self.assertEqual(tr.commit_calls, [102, 103, 104])
        self.assertEqual(tr.prepare_calls, [102, 103, 104])
        # Intent ledgered before every prepared commit.
        self.assertTrue(all(v == "intent"
                            for v in tr.intent_at_commit.values()))
        # Pace >= 3.2s between commits (3 gaps, fake clock).
        self.assertEqual(len([s for s in self.sleeps if s >= 3.2]), 3)
        self.assertTrue(all(s >= 3.2 for s in self.sleeps))

    def test_depth0_status_quo_no_prepare_no_pace(self):
        led, tr, eng, claim = self.setup(EngineConfig())
        r = eng.process_topic(claim, 555,
                              [pipe_msg(i) for i in (101, 102)])
        self.assertEqual(r.confirmed, 2)
        self.assertEqual(tr.prepare_calls, [])
        self.assertEqual(tr.send_calls, [101, 102])
        self.assertEqual(self.sleeps, [])

    def test_disk_budget_stops_prefetch_not_send(self):
        led, tr, eng, claim = self.setup(EngineConfig(
            prefetch_depth=2, prefetch_disk_budget_bytes=150))
        r = eng.process_topic(
            claim, 555, [pipe_msg(i) for i in (101, 102, 103, 104)])
        self.assertEqual(r.confirmed, 4)
        # 102 prepared (100<=150); 103 would exceed with 102 held, so
        # it sends normally; 104 prepares after.
        self.assertNotIn(103, tr.prepare_calls)
        self.assertIn(103, tr.send_calls)

    def test_prepare_flood_sleeps_then_normal_send(self):
        led, tr, eng, claim = self.setup()
        tr.prepare_errors = {102: [FloodWaitError(7)]}
        r = eng.process_topic(claim, 555,
                              [pipe_msg(i) for i in (101, 102, 103)])
        self.assertEqual(r.confirmed, 3)
        self.assertIn(7, self.sleeps)
        self.assertIn(102, tr.send_calls)   # fallback, no attempt burn
        self.assertEqual(led.upload(10, 102)["status"], "done")

    def test_prepare_definite_falls_back(self):
        led, tr, eng, claim = self.setup()
        tr.prepare_errors = {102: [DefiniteSendError(
            "disk", meta={"phase": "disk"})]}
        r = eng.process_topic(claim, 555,
                              [pipe_msg(i) for i in (101, 102)])
        self.assertEqual(r.confirmed, 2)
        self.assertIn(102, tr.send_calls)
        self.assertTrue(any("prefetch failed" in w
                            for w in r.warnings))

    def test_commit_expired_reprepares_once(self):
        led, tr, eng, claim = self.setup()
        tr.commit_errors = {102: [PreparedHandleExpiredError(
            "expired", meta={"phase": "prepared_expired"})]}
        r = eng.process_topic(claim, 555,
                              [pipe_msg(i) for i in (101, 102, 103)])
        self.assertEqual(r.confirmed, 3)
        self.assertEqual(tr.prepare_calls.count(102), 2)
        self.assertEqual(tr.commit_calls.count(102), 2)
        self.assertNotIn(102, tr.send_calls)

    def test_commit_ambiguous_verify_adopt_no_resend(self):
        led, tr, eng, claim = self.setup()
        tr.commit_errors = {102: [AmbiguousSendError("timeout")]}
        r = eng.process_topic(claim, 555,
                              [pipe_msg(i) for i in (101, 102, 103)])
        self.assertEqual(r.confirmed, 3)
        self.assertEqual(tr.commit_calls.count(102), 1)
        self.assertNotIn(102, tr.send_calls)
        self.assertEqual(led.upload(10, 102)["status"], "done")
        # Exactly one dest copy of 102's fingerprint.
        fp = pipe_msg(102).fingerprint
        self.assertEqual(
            len([d for d in tr.dest if d.fingerprint == fp]), 1)


# ------------------------------------------------------- slot recovery
TOPIC, DEST = 61731, 4137


def slot_msg(old):
    return SourceMessage(topic_root=TOPIC, old_msg_id=old,
                         file_name=f"lec{old}.mp4", size=1000,
                         duration=60, caption=f"Lecture {old}",
                         media_kind="video", mime="video/mp4")


def setup_slot_recovery():
    """64546-shape in miniature: 100,101 settled (cursor 101),
    102,103 created dummies (9002,9003), 104 settled after dummies
    (9004), 105,106 normal pending."""
    from gori_fixed.slots import placeholder_text
    led = Ledger()
    led.upsert_topic(TOPIC, "Pratham", closed=True, allowed=True,
                     top_msg=200)
    led.set_dest_mapping(TOPIC, DEST)
    msgs = [slot_msg(i) for i in range(100, 107)]
    claim = led.claim(TOPIC, "coord", 3600, 2700, now=1000.0)
    led.register_manifest(claim, msgs, now=1000.0)
    for m in msgs:
        led.begin_intent(claim, m, now=1000.0)
    led.confirm(claim, msgs[0], 9000, now=1000.0)
    led.confirm(claim, msgs[1], 9001, now=1000.0)
    assert led.topic(TOPIC)["cursor"] == 101
    led.reserve_slot_batch(claim, "pilot3-a", msgs[2:5],
                           shard_count=5, now=1001.0)
    led.release(claim, flush_confirmed=True, now=1002.0)
    # Create dummies 102,103,104 in turn (shards 0,1,2), settle 104.
    for idx, old in enumerate((102, 103, 104)):
        sc = led.claim_slot_shard("pilot3-a", idx, f"w{idx}", 3600,
                                  2700, now=1010.0)
        led.begin_slot_create(sc, msgs[2 + idx], now=1011.0)
        led.confirm_slot_created(sc, msgs[2 + idx], 9002 + idx,
                                 now=1012.0)
        if old == 104:
            led.settle_slot_done(sc, msgs[4], 9004, now=1013.0)
        led.release_slot(sc)
    dest = []
    for old, nid in ((100, 9000), (101, 9001), (104, 9004)):
        m = slot_msg(old)
        dest.append(DestMessage(nid, DEST, m.fingerprint,
                                m.caption_with_marker(True),
                                m.file_name, m.size, kind="video"))
    for old, nid in ((102, 9002), (103, 9003)):
        m = slot_msg(old)
        dest.append(DestMessage(
            nid, DEST, "placeholder:" + m.fingerprint,
            placeholder_text(m), f"placeholder-{old}.txt", 0,
            kind="placeholder"))
    return led, msgs, dest


class SlotRecoveryTransport(PipeTransport):
    pass


class SlotRecoveryTest(unittest.TestCase):
    def test_validator_refusals(self):
        rows = [{"old_msg_id": 102, "status": "slot", "new_msg_id": 9002}]
        self.assertEqual(
            slot_recovery_refusal(rows, 101, [], 105, False), "")
        self.assertIn("no dummy yet", slot_recovery_refusal(
            [{"old_msg_id": 102, "status": "slot_reserved",
              "new_msg_id": None}], 101, [], 105, False))
        self.assertIn("no dest dummy", slot_recovery_refusal(
            [{"old_msg_id": 102, "status": "slot", "new_msg_id": None}],
            101, [], 105, False))
        self.assertIn("pending head", slot_recovery_refusal(
            rows, 101, [], 102, False))
        self.assertIn("lease live", slot_recovery_refusal(
            rows, 101, [], 105, True))
        self.assertIn("cursor", slot_recovery_refusal(
            rows, 102, [], 105, False))
        self.assertIn("prefix holes", slot_recovery_refusal(
            rows, 101, [100], 105, False))

    def test_append_after_dummies_cursor_held_slots_untouched(self):
        led, msgs, dest = setup_slot_recovery()
        # Gate off (normal claim): refused, status quo.
        self.assertIsNone(led.claim(TOPIC, "wave", 3600, 2700,
                                    now=2000.0))
        claim = led.claim(TOPIC, "wave", 3600, 2700, now=2000.0,
                          slot_recovery=True)
        self.assertIsNotNone(claim)
        self.assertTrue(claim.slot_recovery)
        tr = PipeTransport(led)
        tr.dest = list(dest)
        tr.next_id = 9004
        eng = Engine(led, tr, EngineConfig(prefetch_depth=2),
                     sleeper=lambda s: None,
                     clock=lambda: 2000.0)
        r = eng.process_topic(claim, DEST, msgs[5:7])
        self.assertIsNone(r.parked_at, r.reason)
        self.assertEqual(r.confirmed, 2)
        # Sent after dummy anchor 9003 (and settled 9004), in order.
        self.assertEqual([d.new_msg_id for d in tr.dest[-2:]],
                         [9005, 9006])
        # Cursor held at settled prefix; slot rows untouched, never
        # sent/placeholder-created by the normal wave.
        self.assertEqual(led.topic(TOPIC)["cursor"], 101)
        for old, nid in ((102, 9002), (103, 9003)):
            row = led.upload(TOPIC, old)
            self.assertEqual((row["status"], row["new_msg_id"]),
                             ("slot", nid))
        self.assertTrue(any("slot_recovery" in w for w in r.warnings))
        # Completeness still not done (slots pending).
        self.assertIn(102, r.pending)
        self.assertIn(103, r.pending)

    def test_anchor_missing_in_dest_parks_sends_none(self):
        led, msgs, dest = setup_slot_recovery()
        claim = led.claim(TOPIC, "wave", 3600, 2700, now=2000.0,
                          slot_recovery=True)
        tr = PipeTransport(led)
        tr.dest = [d for d in dest if d.new_msg_id != 9002]
        tr.next_id = 9004
        eng = Engine(led, tr, EngineConfig(),
                     sleeper=lambda s: None, clock=lambda: 2000.0)
        r = eng.process_topic(claim, DEST, msgs[5:7])
        self.assertIsNotNone(r.parked_at)
        self.assertIn("anchor missing", r.reason)
        self.assertEqual(tr.send_calls, [])
        self.assertEqual(tr.commit_calls, [])

    def test_bulk_settle_slot_row_refused(self):
        led, msgs, _dest = setup_slot_recovery()
        claim = led.claim(TOPIC, "wave", 3600, 2700, now=2000.0,
                          slot_recovery=True)
        from gori_fixed.models import HeadOfLineError
        with self.assertRaises(HeadOfLineError):
            led.confirm(claim, msgs[2], 9999, now=2001.0)
        row = led.upload(TOPIC, 102)
        self.assertEqual((row["status"], row["new_msg_id"]),
                         ("slot", 9002))

    def test_live_slot_lease_blocks_recovery_claim(self):
        led, msgs, _dest = setup_slot_recovery()
        sc = led.claim_slot_shard("pilot3-a", 0, "editor", 3600, 2700,
                                  now=1999.0)
        self.assertIsNotNone(sc)
        self.assertIsNone(led.claim(TOPIC, "wave", 3600, 2700,
                                    now=2000.0, slot_recovery=True))

    def test_turso_recovery_claim_and_confirm_cursor_held(self):
        from test_turso_ledger import FakePipeline
        from gori_deploy.turso_ledger import (TursoClient, TursoLedger,
                                              apply_migration)
        fake = FakePipeline()
        client = TursoClient("https://fake.invalid", token="x",
                             http_post=fake, sleep=lambda s: None)
        db = fake.db
        db.execute("INSERT INTO topics VALUES "
                   "(100, 'Pratham', 4137, NULL, NULL, 1, 0, 0, 101, "
                   "200)")
        for old in range(100, 107):
            db.execute(
                "INSERT INTO uploads (topic_root, old_msg_id, status) "
                "VALUES (100, ?, 'pending')", (old,))
        apply_migration(client)
        ledger = TursoLedger(client)
        msgs = [SourceMessage(100, old, file_name=f"l{old}.mp4",
                              size=10, duration=5, caption="c",
                              media_kind="video")
                for old in range(100, 107)]
        claim = ledger.claim(100, "coord", 3600, 2700, now=1000.0)
        ledger.register_manifest(claim, msgs, now=1000.0)
        for m in msgs:
            ledger.begin_intent(claim, m, now=1000.0)
        ledger.confirm(claim, msgs[0], 9000, now=1000.0)
        ledger.confirm(claim, msgs[1], 9001, now=1000.0)
        ledger.reserve_slot_batch(claim, "pilot3-a", msgs[2:5],
                                  shard_count=5, now=1001.0)
        ledger.release(claim, flush_confirmed=True, now=1002.0)
        for idx in range(3):
            sc = ledger.claim_slot_shard("pilot3-a", idx, f"w{idx}",
                                         3600, 2700, now=1010.0)
            ledger.begin_slot_create(sc, msgs[2 + idx], now=1011.0)
            ledger.confirm_slot_created(sc, msgs[2 + idx],
                                        9002 + idx, now=1012.0)
            if idx == 2:
                ledger.settle_slot_done(sc, msgs[4], 9004, now=1013.0)
            ledger.release_slot(sc)
        self.assertIsNone(ledger.claim(100, "wave", 3600, 2700,
                                       now=2000.0))
        claim = ledger.claim(100, "wave", 3600, 2700, now=2000.0,
                             slot_recovery=True)
        self.assertIsNotNone(claim)
        self.assertTrue(claim.slot_recovery)
        self.assertTrue(ledger.confirm(claim, msgs[5], 9005,
                                       now=2001.0))
        self.assertEqual(ledger.topic(100)["cursor"], 101)
        row = ledger.upload(100, 102)
        self.assertEqual((row["status"], row["new_msg_id"]),
                         ("slot", 9002))


# ------------------------------------------------------------ gates / yaml
class GateTest(unittest.TestCase):
    def test_speed_env_defaults_and_validation(self):
        self.assertEqual(cli._speed_env({}), (0, False))
        self.assertEqual(
            cli._speed_env({"GORI_PREFETCH_DEPTH": "2",
                            "GORI_SLOT_RECOVERY_BYPASS": "1"}),
            (2, True))
        for env in ({"GORI_PREFETCH_DEPTH": "9"},
                    {"GORI_PREFETCH_DEPTH": "x"},
                    {"GORI_SLOT_RECOVERY_BYPASS": "yes"}):
            with self.assertRaises(ValueError):
                cli._speed_env(env)

    def test_workflow_gates(self):
        append = (DEPLOY / ".github/workflows/append-pratham.yml") \
            .read_text()
        slots = (DEPLOY / ".github/workflows/append-pratham-slots.yml") \
            .read_text()
        req = (DEPLOY / "requirements.txt").read_text()
        self.assertIn("cryptg==0.6.1", req)
        self.assertIn("GORI_PREFETCH_DEPTH: ${{ inputs.prefetch_depth }}", append)
        self.assertIn('GORI_REQUIRE_CRYPTG: "1"', append)
        # Gate stays 0 until audit.
        self.assertIn('GORI_SLOT_RECOVERY_BYPASS: "0"', append)
        self.assertIn("import cryptg", append)
        self.assertIn("crypto_backend=", append)
        self.assertEqual(slots.count("import cryptg"), 6)
        self.assertEqual(slots.count('GORI_REQUIRE_CRYPTG: "1"'), 6)
        # Slot edit wave: no prefetch pipeline, no bypass.
        self.assertNotIn("GORI_PREFETCH_DEPTH", slots)
        self.assertNotIn("GORI_SLOT_RECOVERY_BYPASS", slots)


if __name__ == "__main__":
    unittest.main()
