"""B2 seam simulations (pre-start audit 2026-12-23).

Middle-skip at the CLI seam, wrong-topic, album straddle, slice
false-alarm, discovery diff/apply. All fake/SQLite: no Telegram, no
Turso network, no prod writes. Run from deploy/:
  PYTHONPATH=src python3 -m unittest discover -s tests -p test_b2_seam.py -v
"""
import io
import json
import os
import sys
import tempfile
import unittest
from contextlib import redirect_stdout
from types import SimpleNamespace

sys.path.insert(0, os.path.join(os.path.dirname(__file__), "..", "src"))
sys.path.insert(0, os.path.dirname(__file__))

from gori_deploy import cli, discovery  # noqa: E402
from gori_fixed.guard import DestGuard  # noqa: E402
from gori_fixed.ledger import Ledger  # noqa: E402
from gori_fixed.models import DestMessage, SourceMessage  # noqa: E402

TOPIC, DEST = 100, 9001


def msg(old, name=None, size=10, caption=None, grouped=None):
    return SourceMessage(TOPIC, old, file_name=name or f"f{old}.mp4",
                         size=size, caption=caption or f"lec {old}",
                         media_kind="video", grouped_id=grouped)


class LedgerAdapter:
    """TursoLedger-shaped wrapper over the sqlite reference ledger."""

    def __init__(self, inner):
        self.inner = inner

    def __getattr__(self, name):
        return getattr(self.inner, name)

    def pending_topics(self, limit=20, only_unsettled=False):
        t = self.inner.topic(TOPIC)
        if not t:
            return []
        if only_unsettled and not self.pending_uploads(TOPIC, 1):
            return []
        return [t]

    def unsettled_wait_hint(self, now=None):
        rows = self.pending_uploads(TOPIC, 500)
        return (1 if rows else 0, None)

    def pending_uploads(self, topic_root, limit=500):
        rows = [r for r in self.inner.uploads_light(topic_root)
                if r["status"] in ("intent", "sent_unverified", "parked",
                                   "pending", "failed")]
        return [{"old_msg_id": r["old_msg_id"]} for r in rows][:limit]

    def checkpoint(self, topic_root, limit=None):
        c = self.inner.checkpoint(topic_root)
        return {"cursor": c["cursor"], "pending": c["pending"],
                "status": c["status"]}


class Transport:
    """Fake transport: absent/wrong-topic ids are omitted (or, with
    detailed=True, reported in their buckets; foreign=True returns a
    message stamped with another topic)."""

    def __init__(self, msgs, absent=(), wrong=(), detailed=False,
                 foreign=False):
        self.msgs = {m.old_msg_id: m for m in msgs}
        self.absent, self.wrong = set(absent), set(wrong)
        self.detailed, self.foreign = detailed, foreign
        self.dest, self.next_id = [], 9000
        self.sends, self.album_calls = [], []
        if detailed:
            self.fetch_source_messages_detailed = self._detailed

    def _fetch(self, topic_root, ids):
        out, missing, wrong = [], [], []
        for old in ids:
            if old in self.absent or old not in self.msgs:
                missing.append(old)
            elif old in self.wrong:
                wrong.append(old)
                if self.foreign:
                    m = self.msgs[old]
                    out.append(SourceMessage(
                        999, old, file_name=m.file_name, size=m.size,
                        caption=m.caption, media_kind="video"))
            else:
                out.append(self.msgs[old])
        return out, missing, wrong

    def fetch_source_messages(self, topic_root, ids):
        return self._fetch(topic_root, ids)[0]

    def _detailed(self, topic_root, ids):
        out, missing, wrong = self._fetch(topic_root, ids)
        return {"messages": out, "missing": missing,
                "wrong_topic": wrong}

    def list_dest(self, dest_topic_id):
        return list(self.dest)

    def search_dest(self, dest_topic_id, fingerprint="",
                    marker_prefix=""):
        return [d for d in self.dest
                if not marker_prefix
                or d.marker_key_prefix == marker_prefix]

    def _commit(self, dest_topic_id, m, caption):
        self.next_id += 1
        self.dest.append(DestMessage(
            self.next_id, dest_topic_id, m.fingerprint, caption,
            m.file_name, m.size, kind=m.media_kind,
            grouped_id=m.grouped_id))
        return self.next_id

    def send(self, dest_topic_id, m, caption):
        self.sends.append(m.old_msg_id)
        return self._commit(dest_topic_id, m, caption)

    def send_album(self, dest_topic_id, msgs, captions):
        self.album_calls.append(tuple(m.old_msg_id for m in msgs))
        return [self._commit(dest_topic_id, m, c)
                for m, c in zip(msgs, captions)]

    def get_message(self, new_msg_id):
        return next((d for d in self.dest
                     if d.new_msg_id == new_msg_id), None)

    def bot_copy(self, *a):
        raise AssertionError("bot fallback must not run")

    def send_placeholder(self, *a):
        raise AssertionError("no placeholder expected")

    def find_topics(self, title):
        return []

    def create_topic(self, title, random_id):
        raise AssertionError("mapping exists")

    def delete_messages(self, dest_topic_id, ids):
        return {"confirmed_gone": []}


class SeamTest(unittest.TestCase):
    def setUp(self):
        self.inner = Ledger()
        self.inner.set_epoch("epoch-test")
        self.inner.upsert_topic(TOPIC, "Course", closed=True,
                                allowed=True, top_msg=100000)
        self.inner.set_dest_mapping(TOPIC, DEST)

    def seed_pending(self, ids):
        self.inner.insert_pending_ids(
            TOPIC, [{"old_msg_id": i, "media_kind": "video"}
                    for i in ids])

    def run_execute(self, transport, *extra):
        env = {"GORI_EXECUTE_CONFIRM": "1",
               "EXPECTED_DB_EPOCH": "epoch-test",
               **{n: "x" for n in cli.REQUIRED_ENV}}
        args = cli.build_parser().parse_args(
            ["--execute", "--shard", "0", "--topic", str(TOPIC),
             *extra])
        buf = io.StringIO()
        with redirect_stdout(buf):
            code = cli.execute(args, env=env,
                               ledger=LedgerAdapter(self.inner),
                               transport=transport)
        return code, buf.getvalue()

    # -- missing head / middle-skip ------------------------------------
    def test_middle_missing_parks_never_processes_past(self):
        msgs = [msg(i) for i in (10, 11, 12, 13)]
        self.seed_pending([10, 11, 12, 13])
        transport = Transport(msgs, absent={11})
        code, out = self.run_execute(transport)
        self.assertEqual(code, 2, out)
        self.assertEqual(transport.sends, [10])     # strict prefix only
        self.assertIn('"event": "missing_head"', out)
        self.assertIn('"missing_head": 11', out)
        t = self.inner.topic(TOPIC)
        self.assertEqual(t["cursor"], 10)           # never jumps hole
        self.assertEqual(t["park_old_msg_id"], 11)
        self.assertIn("missing_head", t["park_reason"])
        # Manifest came from pending ids: hole is visible to HOL.
        self.assertEqual(self.inner.manifest_ids(TOPIC),
                         [10, 11, 12, 13])
        self.assertEqual(self.inner.manifest_unsettled(TOPIC),
                         [11, 12, 13])
        # Resume after source fix: exactly-once completion.
        transport.absent.clear()
        self.inner.clear_park(TOPIC)
        code, out = self.run_execute(transport)
        self.assertEqual(code, 0, out)
        self.assertEqual(transport.sends, [10, 11, 12, 13])
        self.assertEqual(self.inner.topic(TOPIC)["cursor"], 13)
        self.assertEqual(self.inner.manifest_unsettled(TOPIC), [])

    def test_missing_first_head_sends_nothing(self):
        msgs = [msg(i) for i in (10, 11)]
        self.seed_pending([10, 11])
        transport = Transport(msgs, absent={10})
        code, out = self.run_execute(transport)
        self.assertEqual(code, 2, out)
        self.assertEqual(transport.sends, [])
        self.assertEqual(self.inner.topic(TOPIC)["park_old_msg_id"], 10)
        self.assertEqual(self.inner.topic(TOPIC)["cursor"], 0)

    def test_wrong_topic_detailed_parks_at_head(self):
        msgs = [msg(i) for i in (10, 11, 12)]
        self.seed_pending([10, 11, 12])
        transport = Transport(msgs, wrong={11}, detailed=True)
        code, out = self.run_execute(transport)
        self.assertEqual(code, 2, out)
        self.assertEqual(transport.sends, [10])
        self.assertIn('"reason": "wrong_topic"', out)
        self.assertEqual(self.inner.topic(TOPIC)["cursor"], 10)

    def test_wrong_topic_foreign_return_refused(self):
        msgs = [msg(i) for i in (10, 11, 12)]
        self.seed_pending([10, 11, 12])
        transport = Transport(msgs, wrong={11}, foreign=True)
        code, out = self.run_execute(transport)
        self.assertEqual(code, 2, out)
        self.assertEqual(transport.sends, [10])     # 12 never processed
        self.assertIn('"reason": "wrong_topic"', out)

    def test_register_expected_then_fill_no_conflict(self):
        claim = self.inner.claim(TOPIC, "w", 3600, 60)
        self.assertEqual(
            self.inner.register_expected_ids(claim, [11, 10, 10]), 2)
        self.assertEqual(self.inner.manifest_unsettled(TOPIC), [10, 11])
        # Real registration fills the unknown fingerprint, no poison.
        self.inner.register_manifest(claim, [msg(10)])
        counts = self.inner.expected_fingerprint_counts(TOPIC)
        self.assertEqual(counts, {msg(10).fingerprint: 1})
        self.inner.release(claim, flush_confirmed=True)

    # -- album boundary --------------------------------------------------
    def test_album_straddle_batch_never_splits(self):
        msgs = [msg(10), msg(11, grouped=777), msg(12, grouped=777),
                msg(13, grouped=777), msg(14)]
        self.seed_pending([10, 11, 12, 13, 14])
        transport = Transport(msgs)
        code, out = self.run_execute(transport, "--batch-size", "2")
        self.assertEqual(code, 0, out)
        self.assertEqual(transport.album_calls, [(11, 12, 13)])
        self.assertEqual(sorted(transport.sends), [10, 14])
        self.assertEqual(self.inner.manifest_unsettled(TOPIC), [])

    def test_album_straddle_pilot_defers_whole_album(self):
        msgs = [msg(10, grouped=777), msg(11, grouped=777),
                msg(12, grouped=777), msg(13)]
        self.seed_pending([10, 11, 12, 13])
        transport = Transport(msgs)
        code, out = self.run_execute(transport, "--pilot", "2")
        self.assertEqual(code, 0, out)              # defer, not park
        self.assertEqual(transport.album_calls, [])
        self.assertEqual(transport.sends, [])
        self.assertIn('"event": "album_deferred"', out)
        # Pilot covering the whole album sends it atomically.
        code, out = self.run_execute(transport, "--pilot", "3")
        self.assertEqual(code, 0, out)
        self.assertEqual(transport.album_calls, [(10, 11, 12)])

    def test_album_missing_member_defers_and_parks(self):
        msgs = [msg(10, grouped=777), msg(11, grouped=777),
                msg(12, grouped=777)]
        self.seed_pending([10, 11, 12])
        transport = Transport(msgs, absent={11})
        code, out = self.run_execute(transport)
        self.assertEqual(code, 2, out)
        self.assertEqual(transport.album_calls, [])  # no partial album
        self.assertEqual(transport.sends, [])
        self.assertEqual(self.inner.topic(TOPIC)["park_old_msg_id"], 11)

    def test_oversize_album_parks_never_splits(self):
        ids = list(range(10, 10 + cli.ALBUM_MAX_ITEMS + 1))
        msgs = [msg(i, grouped=777) for i in ids]
        self.seed_pending(ids)
        transport = Transport(msgs)
        code, out = self.run_execute(transport, "--batch-size", "100")
        self.assertEqual(code, 2, out)
        self.assertEqual(transport.album_calls, [])
        self.assertIn("album_too_large", out)

    def test_continuous_album_larger_than_window_expands(self):
        # 60-item album vs CONTINUOUS_WINDOW=50: must expand the
        # cap and send whole, never defer forever / split.
        from unittest import mock
        ids = list(range(10, 70))
        msgs = [msg(i, grouped=777) for i in ids] + [msg(70)]
        self.seed_pending(ids + [70])
        transport = Transport(msgs)
        with mock.patch.object(cli, "FETCH_PACE_SECONDS", 0.0):
            code, out = self.run_execute(
                transport, "--continuous", "--batch-size", "25",
                "--budget-minutes", "5", "--lease-minutes", "10")
        self.assertEqual(code, 0, out)
        self.assertIn('"event": "album_window_expand"', out)
        self.assertEqual(transport.album_calls, [tuple(ids)])
        self.assertEqual(transport.sends, [70])
        self.assertEqual(self.inner.manifest_unsettled(TOPIC), [])

    def test_album_chunks_unit(self):
        msgs = [msg(10), msg(11, grouped=5), msg(12, grouped=5),
                msg(13)]
        chunks, oversize = cli.album_chunks(msgs, 2)
        self.assertIsNone(oversize)
        self.assertEqual([[m.old_msg_id for m in c] for c in chunks],
                         [[10, 11, 12], [13]])
        prefix, head, reason, _ = cli.split_strict_prefix(
            TOPIC, [10, 11, 12], [msgs[0], msgs[2]])
        self.assertEqual([m.old_msg_id for m in prefix], [10])
        self.assertEqual((head, reason), (11, "absent_or_wrong_topic"))

    # -- slice false alarm ------------------------------------------------
    def test_slice_vs_full_topic_no_false_alarm(self):
        # 15 settled legit repeats already in dest (claimed), slice =
        # 1 more repeat, 5 pending beyond the slice. Old slice-only
        # guard: excess 15-1=14 > alarm 10 -> park. B2: no alarm, no
        # warning excess, pending beyond = not-done only.
        repeat = dict(name="repeat.mp4", size=42, caption="same")
        history = [msg(1000 + i, **repeat) for i in range(15)]
        claim = self.inner.claim(TOPIC, "setup", 3600, 60)
        self.inner.register_manifest(claim, history)
        transport = Transport([])
        for m in history:
            self.inner.begin_intent(claim, m)
            nid = transport._commit(DEST, m, m.caption)
            self.inner.confirm(claim, m, nid)
        self.inner.release(claim, flush_confirmed=True)
        slice_msg = msg(2000, **repeat)
        beyond = [msg(2001 + i, **repeat) for i in range(5)]
        self.seed_pending([2000] + [m.old_msg_id for m in beyond])
        transport.msgs = {m.old_msg_id: m for m in [slice_msg] + beyond}
        code, out = self.run_execute(transport, "--pilot", "1")
        self.assertEqual(code, 0, out)
        self.assertEqual(transport.sends, [2000])
        self.assertNotIn("loop-alarm", out)
        self.assertNotIn("duplicate-excess", out)
        self.assertIn("manifest_pending_beyond_slice", out)
        self.assertIn("not an alarm", out)

    def test_guard_slice_counts_unit(self):
        fp = msg(10).fingerprint
        claimed = [DestMessage(5000 + i, DEST, fp, "c", "f.mp4", 10,
                               kind="video") for i in range(15)]
        guard = DestGuard({fp: 1}, claimed,
                          {d.new_msg_id for d in claimed},
                          alarm_expected_counts={fp: 16})
        self.assertEqual(guard.check_snapshot_alarms(), [])
        self.assertEqual(guard.check_snapshot_warnings(), [])
        # Loop shape still alarms: many UNCLAIMED copies.
        loop = [DestMessage(6000 + i, DEST, fp, "c", "f.mp4", 10,
                            kind="video") for i in range(25)]
        guard = DestGuard({fp: 1}, loop, set(),
                          alarm_expected_counts={fp: 1})
        self.assertTrue(guard.check_snapshot_alarms())


class DiscoveryTest(unittest.TestCase):
    def snapshot(self):
        source_topics = [
            {"topic_root": 500, "title": "New Course", "closed": True},
            {"topic_root": 100, "title": "Renamed Course",
             "closed": True},
            {"topic_root": 200, "title": "General", "closed": False},
            {"topic_root": 300, "title": "Held", "closed": True},
            {"topic_root": 600, "title": "Empty New", "closed": True},
            {"topic_root": 700, "title": "Empty Old", "closed": True},
            {"topic_root": 800, "title": "Vanished", "closed": True},
        ]
        source_messages = [
            {"topic_root": 500, "old_msg_id": 500,
             "media_kind": "service"},              # root: excluded
            {"topic_root": 500, "old_msg_id": 501,
             "media_kind": "video"},
            {"topic_root": 500, "old_msg_id": 502,
             "media_kind": "video"},                # legit repeat id
            {"topic_root": 100, "old_msg_id": 101,
             "media_kind": "video"},                # already done
            {"topic_root": 100, "old_msg_id": 102,
             "media_kind": "video"},                # already pending
            {"topic_root": 100, "old_msg_id": 103,
             "media_kind": "document"},             # new
            {"topic_root": 100, "old_msg_id": 104,
             "media_kind": "service"},              # planned (placeholder)
            {"topic_root": 200, "old_msg_id": 201,
             "media_kind": "video"},                # open: excluded
            {"topic_root": 300, "old_msg_id": 301,
             "media_kind": "video"},                # held: excluded
            {"topic_root": 900, "old_msg_id": 901,
             "media_kind": "video"},                # unknown topic
        ]
        ledger_topics = [
            {"topic_root": 100, "title": "Old Course", "closed": 1,
             "allowed": 1, "skip": 0, "dest_topic_id": 9001,
             "top_msg": 102},
            {"topic_root": 300, "title": "Held", "closed": 1,
             "allowed": 0, "skip": 1},
            {"topic_root": 700, "title": "Empty Old", "closed": 1,
             "allowed": 1, "skip": 0},
            {"topic_root": 800, "title": "Vanished", "closed": 1,
             "allowed": 1, "skip": 0},
        ]
        ledger_uploads = [
            {"topic_root": 100, "old_msg_id": 101, "status": "done"},
            {"topic_root": 100, "old_msg_id": 102, "status": "pending"},
            {"topic_root": 800, "old_msg_id": 801, "status": "pending"},
        ]
        return source_topics, source_messages, ledger_topics, ledger_uploads

    def test_discovery_diff(self):
        plan = discovery.plan_discovery(*self.snapshot())
        self.assertEqual(plan["writes"], 0)
        self.assertEqual([t["topic_root"] for t in plan["new_topics"]],
                         [500])
        self.assertTrue(plan["new_topics"][0]["held"])
        self.assertEqual(
            [(m["topic_root"], m["old_msg_id"])
             for m in plan["new_media"]],
            [(100, 103), (100, 104), (500, 501), (500, 502)])
        self.assertEqual(
            [t["topic_root"]
             for t in plan["empty_closed_topics_park"]], [600, 700])
        self.assertEqual(plan["renamed"][0]["topic_root"], 100)
        self.assertEqual(plan["renamed"][0]["dest_topic_id"], 9001)
        reasons = {e["topic_root"]: e["reason"]
                   for e in plan["excluded"]}
        self.assertEqual(reasons[200], "open")
        self.assertEqual(reasons[300], "held_skip")
        self.assertEqual(reasons[800], "source_empty_but_pending")
        self.assertEqual(reasons[900], "unknown_topic")
        self.assertEqual(plan["topic_updates"],
                         [{"topic_root": 100, "top_msg": 104,
                           "old_top_msg": 102}])

    def test_discovery_apply_sqlite_gated_idempotent(self):
        inner = Ledger()
        inner.upsert_topic(100, "Old Course", closed=True, allowed=True,
                           top_msg=102)
        inner.set_dest_mapping(100, 9001)
        inner.insert_pending_ids(100, [101, 102])
        inner.upsert_topic(700, "Empty Old", closed=True, allowed=True)
        plan = discovery.plan_discovery(*self.snapshot())
        with self.assertRaises(discovery.DiscoveryRefused):
            discovery.apply_plan(inner, plan, env={})
        self.assertIsNone(inner.topic(500))          # nothing written
        env = {discovery.APPLY_CONFIRM_ENV: "1"}
        applied = discovery.apply_plan(inner, plan, env=env)
        self.assertEqual(applied["new_topics"], 1)
        self.assertEqual(applied["new_media_inserted"], 4)
        self.assertEqual(applied["empty_parked"], 2)
        new_topic = inner.topic(500)
        self.assertEqual((new_topic["closed"], new_topic["allowed"]),
                         (1, 0))                     # held, not copyable
        self.assertIsNone(inner.claim(500, "w", 3600, 60))
        self.assertEqual(inner.topic(100)["title"], "Renamed Course")
        self.assertEqual(inner.topic(100)["top_msg"], 104)
        self.assertEqual(inner.topic(700)["park_reason"],
                         "empty_closed_topic")
        # Idempotent re-apply: zero new inserts.
        again = discovery.apply_plan(inner, plan, env=env)
        self.assertEqual(again["new_topics"], 0)
        self.assertEqual(again["new_media_inserted"], 0)

    def test_discovery_apply_turso_fake_sqlite(self):
        from test_turso_ledger import FakePipeline
        from gori_deploy.turso_ledger import (TursoClient, TursoLedger,
                                              apply_migration)
        fake = FakePipeline()
        client = TursoClient("https://fake.invalid",
                             token="test-token-not-real",
                             http_post=fake, sleep=lambda s: None)
        fake.db.execute(
            "INSERT INTO topics VALUES (100,'Old Course',9001,NULL,"
            "NULL,1,0,0,0,102)")
        fake.db.execute(
            "INSERT INTO uploads(topic_root,old_msg_id,new_msg_id,"
            "status) VALUES (100,101,7001,'done')")
        apply_migration(client, epoch="epoch-1", now=1000.0)
        ledger = TursoLedger(client)
        plan = discovery.plan_discovery(*self.snapshot())
        env = {discovery.APPLY_CONFIRM_ENV: "1"}
        applied = discovery.apply_plan(ledger, plan, env=env)
        self.assertEqual(applied["new_media_inserted"], 4)
        rows = fake.db.execute(
            "SELECT topic_root, old_msg_id, status FROM uploads "
            "WHERE status IN ('pending','skipped') "
            "ORDER BY topic_root, old_msg_id"
        ).fetchall()
        # 104 is a service event: ledgered skipped, no placeholder send
        self.assertEqual(rows, [(100, 103, "pending"),
                                (100, 104, "skipped"),
                                (500, 501, "pending"),
                                (500, 502, "pending")])
        t = ledger.topic(500)
        self.assertEqual((t["closed"], t["skip"], t["allowed"]),
                         (1, 1, 0))                  # held
        again = discovery.apply_plan(ledger, plan, env=env)
        self.assertEqual(again["new_media_inserted"], 0)

    def test_cli_discover_plan_writes_nothing(self):
        snap = dict(zip(
            ("source_topics", "source_messages", "ledger_topics",
             "ledger_uploads"), self.snapshot()))
        with tempfile.NamedTemporaryFile(
                "w", suffix=".json", delete=False) as fh:
            json.dump(snap, fh)
            path = fh.name
        try:
            buf = io.StringIO()
            with redirect_stdout(buf):
                code = cli.main(["--discover-plan", path])
            out = buf.getvalue()
            self.assertEqual(code, 0, out)
            self.assertIn("DISCOVER-PLAN", out)
            self.assertIn('"new_media": 4', out)
            self.assertIn("no writes", out)
            self.assertNotIn("New Course", out)      # title hashed (B6)
            # Plan-only cannot combine with execute.
            buf = io.StringIO()
            with redirect_stdout(buf):
                code = cli.main(["--discover-plan", path, "--execute"])
            self.assertEqual(code, 4)
        finally:
            os.unlink(path)


class AdapterDetailedTest(unittest.TestCase):
    def test_fetch_detailed_buckets(self):
        from gori_deploy.telethon_adapter import TelethonTransport

        def raw(mid, top):
            return SimpleNamespace(
                id=mid, message="notes", media=None, document=None,
                photo=None, poll=None, action=None, file=None,
                grouped_id=None, sender_id=4242, thumb=None,
                reply_to=SimpleNamespace(reply_to_top_id=top))

        class Client:
            async def get_messages(self, entity, ids=None):
                pool = {10: raw(10, 100), 11: raw(11, 999)}
                return [pool.get(i) for i in ids]

        transport = TelethonTransport(
            client=Client(), source_chat_id=-100111,
            dest_chat_id=-100222, allowed_topics={100: 9001})
        try:
            got = transport.fetch_source_messages_detailed(
                100, [10, 11, 12])
        finally:
            transport.close()
        self.assertEqual([m.old_msg_id for m in got["messages"]], [10])
        self.assertEqual(got["wrong_topic"], [11])
        self.assertEqual(got["missing"], [12])


if __name__ == "__main__":
    unittest.main()
