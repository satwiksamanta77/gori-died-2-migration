"""Daily discovery cycle simulations (lane D).

Full cycle with fake transport + sqlite reference ledger behind a
TursoLedger-shaped discovery-read adapter: dry writes 0, apply
inserts pending + held new topics, idempotent re-apply inserts 0,
truncated/epoch/lock refusals write nothing. Plus adapter source
listing/extraction and workflow YAML contract. No Telegram, no
Turso network, no prod writes. Run from deploy/:
  PYTHONPATH=src python3 -m unittest discover -s tests -p test_discovery_daily.py -v
"""
import io
import os
import sys
import tempfile
import unittest
from contextlib import redirect_stdout
from types import SimpleNamespace

sys.path.insert(0, os.path.join(os.path.dirname(__file__), "..", "src"))
sys.path.insert(0, os.path.dirname(__file__))

from gori_deploy import cli, discovery, snapshot  # noqa: E402
from gori_fixed.ledger import Ledger  # noqa: E402
from gori_fixed.models import FloodWaitError  # noqa: E402

EPOCH = "epoch-daily"
BIG = 2 * 1024 ** 3 + 12345     # >2GiB


def smsg(root, old, kind="video", size=1000, grouped=None):
    return {"topic_root": root, "old_msg_id": old, "media_kind": kind,
            "grouped_id": grouped, "size": size}


class FakeLedger:
    """TursoLedger-shaped: discovery reads + apply primitives +
    dispatch lock, over the sqlite reference ledger. Counts writes
    through the apply primitives so dry/refusal tests can prove 0."""

    UNSETTLED = ("intent", "sent_unverified", "parked", "pending",
                 "failed")

    def __init__(self, inner):
        self.inner = inner
        self.writes = 0

    def __getattr__(self, name):
        return getattr(self.inner, name)

    # discovery reads (mirror turso_ledger SQL semantics)
    def discovery_topics(self):
        from gori_fixed.topic_policy import START_ROOTS, is_hard_skip
        rows = self.inner.db.execute(
            "SELECT topic_root, title, dest_topic_id, closed, skip,"
            " allow_override, park_reason, top_msg, cursor"
            " FROM topics ORDER BY topic_root")
        out = []
        for r in rows:
            t = dict(r)
            t["allowed"] = int(
                not is_hard_skip(t["topic_root"]) and not t["skip"]
                and (t["closed"] or t["allow_override"] == 1
                     or t["topic_root"] in START_ROOTS))
            out.append(t)
        return out

    def discovery_watermarks(self):
        out = {}
        for t in self.discovery_topics():
            root = t["topic_root"]
            row = self.inner.db.execute(
                "SELECT MAX(old_msg_id) AS m,"
                " SUM(status IN ('intent','sent_unverified','parked',"
                "'pending','failed')) AS u,"
                " SUM(status='pending') AS p FROM uploads"
                " WHERE topic_root=?", (root,)).fetchone()
            out[root] = {"max_old_msg_id": row["m"],
                         "unsettled_count": row["u"] or 0,
                         "pending_count": row["p"] or 0}
        return out

    def discovery_known_ids(self, scanned):
        out = []
        for root, watermark in sorted(scanned.items()):
            rows = self.inner.db.execute(
                "SELECT topic_root, old_msg_id, status FROM uploads"
                " WHERE topic_root=? AND old_msg_id>?"
                " ORDER BY old_msg_id", (root, watermark))
            out.extend(dict(r) for r in rows)
        return out

    def discovery_pending_mapped_count(self, now=None):
        import time
        now = time.time() if now is None else now
        row = self.inner.db.execute(
            "SELECT COUNT(*) AS n FROM uploads u JOIN topics t"
            " ON t.topic_root=u.topic_root WHERE t.skip=0"
            " AND (t.closed=1 OR t.allow_override=1)"
            " AND u.status IN ('intent','sent_unverified','parked',"
            "'pending','failed')"
            " AND (u.retry_after IS NULL OR u.retry_after<=?)"
            " AND (t.retry_after IS NULL OR t.retry_after<=?)",
            (now, now)).fetchone()
        return row["n"]

    # apply primitives: count, then delegate
    def insert_pending_ids(self, *a, **kw):
        self.writes += 1
        return self.inner.insert_pending_ids(*a, **kw)

    def upsert_discovered_topic(self, *a, **kw):
        self.writes += 1
        return self.inner.upsert_discovered_topic(*a, **kw)

    def park_empty_topic(self, *a, **kw):
        self.writes += 1
        return self.inner.park_empty_topic(*a, **kw)

    def rename_topic(self, *a, **kw):
        self.writes += 1
        return self.inner.rename_topic(*a, **kw)

    def update_topic_top_msg(self, *a, **kw):
        self.writes += 1
        return self.inner.update_topic_top_msg(*a, **kw)


class FakeTransport:
    """Source listing + bounded incremental scan, adapter-shaped."""

    def __init__(self, topics, messages, truncated_roots=(),
                 flood_roots=()):
        self.topics = topics            # [{topic_root,title,closed,top_msg}]
        self.messages = messages        # root -> [smsg,...]
        self.truncated_roots = set(truncated_roots)
        self.flood_roots = set(flood_roots)
        self.scan_calls = []
        self.connected = False

    def connect(self):
        self.connected = True
        return self

    def close(self):
        self.connected = False

    def list_source_topics(self):
        return [dict(t) for t in self.topics]

    def iter_source_topic_messages(self, topic_root, min_id=0,
                                   limit=5000):
        self.scan_calls.append((topic_root, min_id, limit))
        if topic_root in self.flood_roots:
            raise FloodWaitError(3600)
        msgs = [m for m in self.messages.get(topic_root, [])
                if m["old_msg_id"] > min_id]
        msgs.sort(key=lambda m: m["old_msg_id"])
        return {"messages": msgs[:limit],
                "truncated": topic_root in self.truncated_roots
                or len(msgs) > limit,
                "foreign_ids": []}


def seed_world():
    """Mapped closed 100 (renamed at source, new media incl. album +
    >2GiB), new closed 500, open 200, held 300, empty-known 700."""
    inner = Ledger()
    inner.set_epoch(EPOCH)
    inner.upsert_topic(100, "Old Course", closed=True, allowed=True,
                       top_msg=102)
    inner.set_dest_mapping(100, 9001)
    inner.insert_pending_ids(100, [{"old_msg_id": 101,
                                    "media_kind": "video"},
                                   {"old_msg_id": 102,
                                    "media_kind": "video"}])
    inner.db.execute("UPDATE uploads SET status='done'"
                     " WHERE topic_root=100 AND old_msg_id=101")
    inner.upsert_topic(300, "Held", closed=True, allowed=False,
                       top_msg=301)
    inner.upsert_topic(700, "Empty Known", closed=True, allowed=True)
    topics = [
        {"topic_root": 100, "title": "Renamed Course", "closed": True,
         "top_msg": 107},
        {"topic_root": 200, "title": "General", "closed": False,
         "top_msg": 210},
        {"topic_root": 300, "title": "Held", "closed": True,
         "top_msg": 305},
        {"topic_root": 500, "title": "New Course", "closed": True,
         "top_msg": 502},
        {"topic_root": 700, "title": "Empty Known", "closed": True,
         "top_msg": 700},
    ]
    messages = {
        100: [smsg(100, 103, "text", 0), smsg(100, 104, "photo", 5000),
              smsg(100, 105, "document", 7000, grouped=777),
              smsg(100, 106, "video", 9000, grouped=777),
              smsg(100, 107, "video", BIG)],
        200: [smsg(200, 201)],
        300: [smsg(300, 302), smsg(300, 305)],
        500: [smsg(500, 501), smsg(500, 502, "document", 42)],
        700: [],
    }
    return inner, FakeTransport(topics, messages)


class DailyCycleTest(unittest.TestCase):
    def setUp(self):
        self.inner, self.transport = seed_world()
        self.ledger = FakeLedger(self.inner)

    def env(self, **extra):
        return {**{n: "x" for n in cli.REQUIRED_ENV},
                "EXPECTED_DB_EPOCH": EPOCH,
                "GORI_DISCOVERY_LOCK_WAIT_SECONDS": "0", **extra}

    def run_live(self, apply_mode=False, env=None, transport=None):
        argv = ["--shard", "0", "--discover-live"]
        if apply_mode:
            argv.append("--discover-apply")
        args = cli.build_parser().parse_args(argv)
        buf = io.StringIO()
        with redirect_stdout(buf):
            code = cli.discover_live(
                args, env=env if env is not None else self.env(),
                ledger=self.ledger,
                transport=transport or self.transport)
        return code, buf.getvalue()

    def pending_ids(self, root):
        return [r[0] for r in self.inner.db.execute(
            "SELECT old_msg_id FROM uploads WHERE topic_root=?"
            " AND status='pending' ORDER BY old_msg_id", (root,))]

    def test_dry_scan_plan_writes_zero(self):
        with tempfile.NamedTemporaryFile(
                "w", suffix=".out", delete=False) as fh:
            out_path = fh.name
        try:
            code, out = self.run_live(
                env=self.env(GITHUB_OUTPUT=out_path))
            with open(out_path, encoding="utf-8") as fh:
                gh_out = fh.read()
        finally:
            os.unlink(out_path)
        self.assertEqual(code, 0, out)
        self.assertEqual(self.ledger.writes, 0)
        self.assertIn("DISCOVER-LIVE DRY", out)
        self.assertIn("writes=0", out)
        self.assertNotIn("Renamed Course", out)   # titles never logged
        self.assertNotIn("New Course", out)
        # Eligible scans (day-rotated order): mapped 100 above
        # watermark 102, new 500 above its root; held 300 count-only
        # above 300; below-watermark audit re-scan of 100 from 100.
        # Open 200 / proven-empty 700 are not scanned.
        self.assertEqual(sorted(self.transport.scan_calls),
                         [(100, 100, 5200), (100, 102, 5000),
                          (300, 300, 5000), (500, 500, 5000)])
        self.assertIn('"held_accumulation"', out)
        # pending_before=1 (102); planned mapped new=5 -> projected 6.
        self.assertIn("pending_after=6", gh_out)
        self.assertIn('"new_media": 7', out)      # 5 mapped + 2 new topic
        self.assertIn('"oversize_count": 1', out)

    def test_apply_then_idempotent_second_run(self):
        env = self.env(GORI_DISCOVERY_APPLY_CONFIRM="1")
        code, out = self.run_live(apply_mode=True, env=env)
        self.assertEqual(code, 0, out)
        self.assertIn("new_media_inserted=7", out)
        self.assertIn("pending_after=6", out)
        self.assertEqual(self.pending_ids(100),
                         [102, 103, 104, 105, 106, 107])
        kinds = dict(self.inner.db.execute(
            "SELECT old_msg_id, media_kind FROM uploads"
            " WHERE topic_root=100 AND old_msg_id>102"))
        self.assertEqual(kinds, {103: "text", 104: "photo",
                                 105: "document", 106: "video",
                                 107: "video"})
        # Renamed keeps mapping; top_msg advanced.
        t100 = self.inner.topic(100)
        self.assertEqual(t100["title"], "Renamed Course")
        self.assertEqual(t100["dest_topic_id"], 9001)
        self.assertEqual(t100["top_msg"], 107)
        # New closed topic held, not copyable, media pending under it.
        t500 = self.inner.topic(500)
        self.assertEqual((t500["closed"], t500["allowed"]), (1, 0))
        self.assertIsNone(t500["dest_topic_id"])
        self.assertIsNone(self.inner.claim(500, "w", 3600, 60))
        self.assertEqual(self.pending_ids(500), [501, 502])
        # Open/held excluded: nothing inserted, held untouched.
        self.assertIsNone(self.inner.topic(200))
        self.assertEqual(self.pending_ids(300), [])
        # Empty known topic parked, not spun on.
        self.assertEqual(self.inner.topic(700)["park_reason"],
                         "empty_closed_topic")
        # Lock released fenced after apply.
        lock = self.inner.db.execute(
            "SELECT holder FROM dispatch_lock WHERE id=1").fetchone()
        self.assertIsNone(lock[0])
        # Second full cycle: watermark moved, inserts 0, still ok.
        code, out = self.run_live(apply_mode=True, env=env)
        self.assertEqual(code, 0, out)
        self.assertIn("new_media_inserted=0", out)
        self.assertIn("pending_after=6", out)
        self.assertEqual(self.pending_ids(100),
                         [102, 103, 104, 105, 106, 107])

    def test_plan_preserves_album_and_oversize_size(self):
        snap = snapshot.build_snapshot(self.ledger, self.transport)
        plan = discovery.plan_discovery(
            snap["source_topics"], snap["source_messages"],
            snap["ledger_topics"], snap["ledger_uploads"])
        by_id = {m["old_msg_id"]: m for m in plan["new_media"]
                 if m["topic_root"] == 100}
        self.assertEqual(by_id[105]["grouped_id"], 777)
        self.assertEqual(by_id[106]["grouped_id"], 777)
        self.assertEqual(by_id[107]["size"], BIG)
        report = discovery.plan_report(plan)
        entry = next(e for e in report["per_topic"]
                     if e["topic_root"] == 100)
        self.assertEqual(entry["oversize_count"], 1)
        self.assertEqual(entry["bytes"], 5000 + 7000 + 9000 + BIG)
        self.assertEqual(entry["kinds"], {"text": 1, "photo": 1,
                                          "document": 1, "video": 2})
        self.assertEqual(report["new_topics_held"], [500])
        self.assertEqual(report["renamed"], [100])
        reasons = {e["topic_root"]: e["reason"]
                   for e in report["excluded"]}
        self.assertEqual(reasons, {200: "open", 300: "held_skip"})

    def test_truncated_scan_isolated_chunk_applies(self):
        # Bounds isolation (audit 2026-12-27): a truncated topic
        # contributes its chunk and resumes next cycle; it must not
        # park the whole cycle or deadlock the watermark.
        transport = FakeTransport(self.transport.topics,
                                  self.transport.messages,
                                  truncated_roots={100})
        code, out = self.run_live(
            apply_mode=True,
            env=self.env(GORI_DISCOVERY_APPLY_CONFIRM="1"),
            transport=transport)
        self.assertEqual(code, 0, out)
        self.assertIn('"scan_chunks"', out)
        self.assertEqual(self.pending_ids(100),
                         [102, 103, 104, 105, 106, 107])
        self.assertIsNotNone(self.inner.topic(500))

    def test_flood_scan_parks_no_apply(self):
        transport = FakeTransport(self.transport.topics,
                                  self.transport.messages,
                                  flood_roots={500})
        code, out = self.run_live(
            apply_mode=True,
            env=self.env(GORI_DISCOVERY_APPLY_CONFIRM="1"),
            transport=transport)
        self.assertEqual(code, 2, out)
        self.assertEqual(self.ledger.writes, 0)

    def test_epoch_mismatch_refuses_before_scan(self):
        code, out = self.run_live(
            apply_mode=True,
            env=self.env(GORI_DISCOVERY_APPLY_CONFIRM="1",
                         EXPECTED_DB_EPOCH="wrong-epoch"))
        self.assertEqual(code, 3, out)
        self.assertEqual(self.transport.scan_calls, [])
        self.assertEqual(self.ledger.writes, 0)

    def test_lock_held_refuses_no_writes(self):
        token = self.inner.acquire_dispatch("cron-discovery", 600)
        self.assertIsNotNone(token)
        code, out = self.run_live(
            apply_mode=True,
            env=self.env(GORI_DISCOVERY_APPLY_CONFIRM="1"))
        self.assertEqual(code, 3, out)
        self.assertEqual(self.ledger.writes, 0)
        self.assertEqual(self.pending_ids(100), [102])
        self.inner.release_dispatch("cron-discovery", token)

    def test_apply_config_gates(self):
        # No confirm env.
        code, _ = self.run_live(apply_mode=True, env=self.env())
        self.assertEqual(code, 4)
        # Confirm but no epoch.
        env = self.env(GORI_DISCOVERY_APPLY_CONFIRM="1")
        del env["EXPECTED_DB_EPOCH"]
        code, _ = self.run_live(apply_mode=True, env=env)
        self.assertEqual(code, 4)
        # Missing secret names (names only in output).
        code, out = self.run_live(env={})
        self.assertEqual(code, 4)
        self.assertIn("TELEGRAM_SESSION", out)
        self.assertEqual(self.ledger.writes, 0)

    def test_cli_combo_validation(self):
        for argv in (["--discover-live", "--execute"],
                     ["--discover-live", "--slot-phase", "work",
                      "--topic", "100", "--pilot", "1",
                      "--slot-batch-id", "b1"],
                     ["--discover-live", "--discover-plan", "x.json"],
                     ["--discover-apply"],
                     ["--discover-live", "--discover-apply",
                      "--dry-run"]):
            buf = io.StringIO()
            with redirect_stdout(buf):
                code = cli.main(argv)
            self.assertEqual(code, 4, argv)


class AdapterSourceTest(unittest.TestCase):
    def make_transport(self, client):
        from gori_deploy.telethon_adapter import TelethonTransport
        return TelethonTransport(client=client, source_chat_id=-100111,
                                 dest_chat_id=-100222)

    def raw(self, mid, top=100, **kw):
        base = dict(id=mid, message="", media=None, document=None,
                    photo=None, poll=None, action=None, file=None,
                    grouped_id=None, sender_id=4242,
                    reply_to=SimpleNamespace(reply_to_top_id=top))
        base.update(kw)
        return SimpleNamespace(**base)

    def test_list_source_topics_closed_and_top(self):
        # Raw GetForumTopics paging only, with server-count proof;
        # a high-level get_forum_topics must NOT be used for source.
        import sys
        import types as _types
        class Req:
            def __init__(self, peer=None, offset_date=0, offset_id=0,
                         offset_topic=0, limit=100):
                self.peer = peer
        fake_tl = _types.ModuleType("telethon.tl")
        fake_tl.functions = SimpleNamespace(
            messages=SimpleNamespace(GetForumTopicsRequest=Req))
        fake_pkg = _types.ModuleType("telethon")
        fake_pkg.tl = fake_tl
        old = {k: sys.modules.get(k)
               for k in ("telethon", "telethon.tl")}
        sys.modules["telethon"] = fake_pkg
        sys.modules["telethon.tl"] = fake_tl
        self.addCleanup(lambda: [sys.modules.pop(k, None) if v is None
                                 else sys.modules.update({k: v})
                                 for k, v in old.items()])
        class Client:
            async def get_forum_topics(self, chat):
                raise AssertionError("high-level source listing used")
            async def __call__(self, request):
                assert request.peer == -100111, request.peer
                return SimpleNamespace(count=3, messages=[], topics=[
                    SimpleNamespace(id=100, title="Course", closed=True,
                                    top_message=107),
                    SimpleNamespace(id=200, title="General",
                                    closed=False, top_message=210),
                    SimpleNamespace(id=500, title="New", closed=True,
                                    top_message=None),
                ])
        transport = self.make_transport(Client())
        try:
            topics = transport.list_source_topics()
        finally:
            transport.close()
        self.assertEqual(topics, [
            {"topic_root": 100, "title": "Course", "closed": True,
             "top_msg": 107},
            {"topic_root": 200, "title": "General", "closed": False,
             "top_msg": 210},
            {"topic_root": 500, "title": "New", "closed": True,
             "top_msg": None}])

    def test_iter_source_messages_kinds_grouped_size_truncated(self):
        doc = SimpleNamespace(size=BIG, mime_type="video/mp4",
                              attributes=[], id=99)
        pool = [
            self.raw(103, message="hello"),
            self.raw(104, photo=SimpleNamespace(
                id=7, sizes=[SimpleNamespace(size=5000)])),
            self.raw(105, document=SimpleNamespace(
                size=7000, mime_type="application/pdf",
                attributes=[], id=98), grouped_id=777),
            self.raw(106, document=doc, grouped_id=777),
            self.raw(107, message="later"),
        ]

        class Client:
            async def iter_messages(self, entity, limit=None, min_id=0,
                                    reply_to=None, reverse=False):
                assert (entity, reply_to, reverse) == (-100111, 100, True)
                msgs = [m for m in pool if m.id > min_id]
                msgs.sort(key=lambda m: m.id, reverse=not reverse)
                for m in msgs[:limit]:
                    yield m
        transport = self.make_transport(Client())
        try:
            got = transport.iter_source_topic_messages(
                100, min_id=102, limit=10)
            cut = transport.iter_source_topic_messages(
                100, min_id=102, limit=3)
        finally:
            transport.close()
        self.assertFalse(got["truncated"])
        self.assertEqual(
            [(m["old_msg_id"], m["media_kind"], m["grouped_id"],
              m["size"]) for m in got["messages"]],
            [(103, "text", None, 0), (104, "photo", None, 5000),
             (105, "document", 777, 7000), (106, "video", 777, BIG),
             (107, "text", None, 0)])
        self.assertTrue(cut["truncated"])
        self.assertEqual(len(cut["messages"]), 3)

    def test_iter_source_messages_flood_bounded_retry(self):
        import gori_deploy.telethon_adapter as adapter
        calls = {"n": 0}

        class FloodWait(Exception):
            seconds = 0

        class Client:
            async def iter_messages(self, entity, limit=None, min_id=0,
                                    reply_to=None, reverse=False):
                calls["n"] += 1
                if calls["n"] == 1:
                    raise FloodWait("flood wait 0s")
                yield SimpleNamespace(
                    id=103, message="hi", media=None, document=None,
                    photo=None, poll=None, action=None, file=None,
                    grouped_id=None, sender_id=1,
                    reply_to=SimpleNamespace(reply_to_top_id=100))
        sleeps = []
        old_sleep = adapter._sleep
        adapter._sleep = sleeps.append
        transport = self.make_transport(Client())
        try:
            got = transport.iter_source_topic_messages(100, min_id=102)
        finally:
            transport.close()
            adapter._sleep = old_sleep
        self.assertEqual([m["old_msg_id"] for m in got["messages"]],
                         [103])
        self.assertEqual(sleeps, [1])   # flood 0 + 1s guard


class TursoDiscoveryReadsTest(unittest.TestCase):
    def test_discovery_reads_on_fake_pipeline(self):
        from test_turso_ledger import FakePipeline
        from gori_deploy.turso_ledger import (TursoClient, TursoLedger,
                                              apply_migration)
        fake = FakePipeline()
        client = TursoClient("https://fake.invalid", token="t",
                             http_post=fake, sleep=lambda s: None)
        fake.db.execute(
            "INSERT INTO topics VALUES (100,'Course',9001,NULL,"
            "NULL,1,0,0,0,107)")
        fake.db.execute(
            "INSERT INTO topics VALUES (500,'Held',NULL,NULL,"
            "NULL,1,1,0,0,502)")
        for old, status in ((101, "done"), (102, "pending"),
                            (103, "pending")):
            fake.db.execute(
                "INSERT INTO uploads(topic_root,old_msg_id,new_msg_id,"
                "status) VALUES (100,?,NULL,?)", (old, status))
        fake.db.execute(
            "INSERT INTO uploads(topic_root,old_msg_id,new_msg_id,"
            "status) VALUES (500,501,NULL,'pending')")
        apply_migration(client, epoch=EPOCH, now=1000.0)
        ledger = TursoLedger(client)
        topics = ledger.discovery_topics()
        self.assertEqual([t["topic_root"] for t in topics], [100, 500])
        self.assertEqual(topics[0]["allowed"], 1)
        self.assertEqual(topics[1]["skip"], 1)
        wm = ledger.discovery_watermarks()
        self.assertEqual(wm[100], {"max_old_msg_id": 103,
                                   "unsettled_count": 2,
                                   "pending_count": 2})
        known = ledger.discovery_known_ids({100: 102, 500: 500})
        self.assertEqual([(r["topic_root"], r["old_msg_id"])
                          for r in known], [(100, 103), (500, 501)])
        # Only mapped closed topic 100 counts (500 is held/unmapped).
        self.assertEqual(ledger.discovery_pending_mapped_count(), 2)


class WorkflowYamlTest(unittest.TestCase):
    def setUp(self):
        path = os.path.join(os.path.dirname(__file__), "..", ".github",
                            "workflows", "discovery.yml")
        with open(path, encoding="utf-8") as fh:
            self.yaml = fh.read()

    def test_workflow_contract(self):
        y = self.yaml
        self.assertIn("repository_dispatch:", y)
        self.assertIn("types: [discovery]", y)
        self.assertNotIn("schedule:", y)      # CF cron is the timer
        self.assertIn("workflow_dispatch:", y)
        self.assertIn("default: true", y)     # dry_run default
        self.assertIn("group: gori2-shard-0", y)
        self.assertIn("cancel-in-progress: false", y)
        self.assertIn("timeout-minutes: 55", y)
        self.assertIn('EXPECTED_DB_EPOCH: ${{ vars.EXPECTED_DB_EPOCH }}',
                      y)
        self.assertIn('GORI_DC_PORT: "443"', y)
        self.assertIn('GORI_PARALLEL_CONNECTIONS: "4"', y)
        self.assertIn('GORI_PREFETCH_DEPTH: "2"', y)
        self.assertIn('GORI_REQUIRE_CRYPTG: "1"', y)
        self.assertIn("import cryptg", y)
        self.assertIn("secrets.TELEGRAM_SESSION_0", y)
        for other in ("TELEGRAM_SESSION_1", "TELEGRAM_SESSION_2",
                      "TELEGRAM_SESSION_3", "TELEGRAM_SESSION_4"):
            self.assertNotIn(other, y)
        self.assertIn("--discover-live", y)
        self.assertIn("--discover-apply", y)
        self.assertIn("GORI_DISCOVERY_APPLY_CONFIRM=1", y)
        self.assertIn("steps.discovery.outputs.pending_after", y)
        self.assertIn("--shard 0 --execute", y)
        # Wave pilot defaults 200 (cron payload cannot change it);
        # manual dispatch may scope wave to one topic for pilots.
        self.assertIn('--pilot "$WAVE_PILOT" --budget-minutes 45 '
                      "--lease-minutes 60", y)
        self.assertIn("wave_topic", y)
        self.assertIn("inputs.wave_pilot || '200'", y)
        self.assertIn("success-with-park", y)
        # Wave secrets conditional on explicit dry_run=false, and
        # BOT_TOKEN exists only on the wave step (discovery never
        # sends): exactly one BOT_TOKEN secret mapping.
        self.assertEqual(y.count("secrets.BOT_TOKEN"), 1)
        self.assertIn("inputs.dry_run == false", y)
        self.assertIn("client_payload.dry_run == false", y)


if __name__ == "__main__":
    unittest.main()
