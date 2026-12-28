"""Missing-topics fix tests (audit 2026-12-27, lane A).

User decision: SKIP ONLY 37758,37761,105647,1,93448,141377;
START 12 open + held closed 141378,141379. Covers allowlist in
snapshot+plan+ledger allowed/claim, hard-skip exclusion, auto-park
vs operator hold, empty-new scannable, held count-only visible,
dest auto-create+unskip with dup guard, closed-flag refresh both
ways, per-topic chunked bounds isolation + resume watermark,
total-bound deferral rotation, below-watermark rotating audit,
service+media -> pending, raw paging count proof, and session
exclusivity unchanged. No Telegram, no Turso network.
"""
import os
import sys
import unittest
from types import SimpleNamespace

sys.path.insert(0, os.path.join(os.path.dirname(__file__), "..", "src"))
sys.path.insert(0, os.path.dirname(__file__))

from gori_deploy import discovery, snapshot  # noqa: E402
from gori_fixed import topic_policy as pol  # noqa: E402
from gori_fixed.ledger import Ledger  # noqa: E402
from test_discovery_daily import FakeLedger, FakeTransport, smsg  # noqa: E402

ENV = {discovery.APPLY_CONFIRM_ENV: "1"}
DAY = 86400.0


def plan_of(inner, transport, **kw):
    snap = snapshot.build_snapshot(FakeLedger(inner), transport, **kw)
    plan = discovery.plan_discovery(
        snap["source_topics"], snap["source_messages"],
        snap["ledger_topics"], snap["ledger_uploads"],
        held_messages=snap["held_messages"], scan_meta=snap["meta"])
    return snap, plan


class PolicyTest(unittest.TestCase):
    def test_exact_user_lists(self):
        self.assertEqual(pol.HARD_SKIP_ROOTS, frozenset(
            (37758, 37761, 105647, 1, 93448, 141377)))
        self.assertEqual(pol.START_OPEN_ROOTS, frozenset((
            120116, 120122, 124552, 125300, 129396, 130231, 132517,
            133409, 138930, 139798, 141258, 141767)))
        self.assertEqual(pol.START_HELD_CLOSED_ROOTS,
                         frozenset((141378, 141379)))
        self.assertFalse(pol.HARD_SKIP_ROOTS & pol.START_ROOTS)

    def test_eligibility_matrix(self):
        # hard-skip wins over closed, override, everything
        self.assertEqual(pol.eligibility(
            141377, True, {"skip": 0, "allow_override": 1}),
            (False, "hard_skip"))
        # start open / start held override operator hold
        self.assertTrue(pol.eligibility(
            120116, False, {"skip": 1})[0])
        self.assertTrue(pol.eligibility(
            141378, True, {"skip": 1})[0])
        # allow_override honoured for open
        self.assertTrue(pol.eligibility(
            555, False, {"skip": 0, "allow_override": 1})[0])
        # operator hold beats allow_override (panel sets both)
        self.assertEqual(pol.eligibility(
            555, False, {"skip": 1, "allow_override": 1}),
            (False, "held_skip"))
        # auto-park is eligible; open unlisted is not
        self.assertTrue(pol.eligibility(
            555, True, {"skip": 1,
                        "park_reason": "auto_new_topic_awaiting_dest"})[0])
        self.assertEqual(pol.eligibility(555, False, None),
                         (False, "open"))
        self.assertEqual(pol.hold_kind(
            555, {"skip": 1, "park_reason": "auto_empty_topic"}),
            "auto")
        self.assertEqual(pol.hold_kind(555, {"skip": 1}), "operator")


class SnapshotPlanTest(unittest.TestCase):
    def world(self):
        inner = Ledger()
        # start-listed open, mapped, legacy skip=1
        inner.upsert_topic(120116, "railway", closed=False,
                           allowed=False, top_msg=120117)
        inner.set_dest_mapping(120116, 9100)
        # held closed start topic, unmapped skip=1
        inner.upsert_topic(141378, "cds 2027", closed=True,
                           allowed=False, top_msg=141380)
        # operator-held closed
        inner.upsert_topic(300, "Held", closed=True, allowed=False,
                           top_msg=301)
        # auto-parked new closed awaiting dest
        inner.upsert_discovered_topic(
            500, "Auto", closed=True, held=True, top_msg=501,
            park_reason=pol.AUTO_NEW_PARK)
        inner.insert_pending_ids(500, [{"old_msg_id": 501,
                                        "media_kind": "video"}])
        topics = [
            {"topic_root": 120116, "title": "railway", "closed": False,
             "top_msg": 120119},
            {"topic_root": 141378, "title": "cds 2027", "closed": True,
             "top_msg": 141382},
            {"topic_root": 141767, "title": "brand new open",
             "closed": False, "top_msg": 141769},
            {"topic_root": 141377, "title": "cds 2026", "closed": True,
             "top_msg": 141390},
            {"topic_root": 300, "title": "Held v2", "closed": True,
             "top_msg": 305},
            {"topic_root": 500, "title": "Auto", "closed": True,
             "top_msg": 503},
            {"topic_root": 600, "title": "Empty New", "closed": True,
             "top_msg": 600},
        ]
        messages = {
            120116: [smsg(120116, 120118), smsg(120116, 120119)],
            141378: [smsg(141378, 141381), smsg(141378, 141382)],
            141767: [smsg(141767, 141768), smsg(141767, 141769)],
            141377: [smsg(141377, 141389)],
            300: [smsg(300, 302), smsg(300, 305)],
            500: [smsg(500, 502), smsg(500, 503)],
            600: [],
        }
        return inner, FakeTransport(topics, messages)

    def test_start_hardskip_held_autopark(self):
        inner, transport = self.world()
        snap, plan = plan_of(inner, transport, now=DAY * 10)
        scanned = {c[0] for c in transport.scan_calls}
        self.assertIn(120116, scanned)      # start open scanned
        self.assertIn(141767, scanned)      # new start open scanned
        self.assertIn(141378, scanned)      # start held scanned
        self.assertIn(500, scanned)         # auto-park scanned
        self.assertNotIn(141377, scanned)   # hard-skip never scanned
        planned = {(m["topic_root"], m["old_msg_id"])
                   for m in plan["new_media"]}
        self.assertIn((120116, 120118), planned)
        self.assertIn((141767, 141768), planned)
        self.assertIn((141378, 141381), planned)
        self.assertNotIn((300, 302), planned)   # held count-only
        reasons = {e["topic_root"]: e["reason"]
                   for e in plan["excluded"]}
        self.assertEqual(reasons[141377], "hard_skip")
        self.assertEqual(reasons[300], "held_skip")
        held = {h["topic_root"]: h["count"]
                for h in plan["held_accumulation"]}
        self.assertEqual(held[300], 2)      # accumulation visible
        self.assertEqual({a["topic_root"] for a in plan["dest_create"]},
                         {141378, 141767, 500})
        self.assertEqual([a["topic_root"] for a in plan["unskip"]],
                         [120116])          # mapped start: unskip
        self.assertEqual(
            [t["topic_root"] for t in plan["empty_closed_topics_park"]],
            [600])
        # rename refresh even for held topic
        self.assertIn(300, [r["topic_root"] for r in plan["renamed"]])

    def test_apply_dest_create_unskip_and_empty_scannable(self):
        inner, transport = self.world()
        _snap, plan = plan_of(inner, transport, now=DAY * 10)
        created = {}

        def creator(root, title):
            dest = 9200 + len(created)
            created[root] = dest
            assert inner.set_dest_mapping(root, dest, title)
            return dest

        applied = discovery.apply_plan(
            FakeLedger(inner), plan, env=ENV, dest_creator=creator)
        self.assertEqual(applied["dest_created"], 3)
        self.assertEqual(applied["dest_create_parked"], [])
        for root in (120116, 141378, 141767, 500):
            t = inner.topic(root)
            self.assertEqual((t["skip"], t["allowed"]), (0, 1), root)
            self.assertIsNotNone(t["dest_topic_id"], root)
            self.assertIsNotNone(
                inner.claim(root, "w", 3600, 60), root)
        self.assertEqual(inner.topic(141767)["allow_override"], 1)
        self.assertEqual(inner.topic(120116)["allow_override"], 1)
        # hard-skip untouched, held still held
        self.assertIsNone(inner.topic(141377))
        self.assertEqual(inner.topic(300)["skip"], 1)
        # empty new: skip=0 auto-park, scannable when media arrives
        t600 = inner.topic(600)
        self.assertEqual((t600["skip"], t600["park_reason"]),
                         (0, pol.AUTO_EMPTY_PARK))
        transport.topics = [dict(t, top_msg=602) if
                            t["topic_root"] == 600 else t
                            for t in transport.topics]
        transport.messages[600] = [smsg(600, 601), smsg(600, 602)]
        _snap2, plan2 = plan_of(inner, transport, now=DAY * 11)
        self.assertIn((600, 601), {(m["topic_root"], m["old_msg_id"])
                                   for m in plan2["new_media"]})
        self.assertIn(600, {a["topic_root"]
                            for a in plan2["dest_create"]})

    def test_dest_create_failure_parks_one_topic_only(self):
        inner, transport = self.world()
        _snap, plan = plan_of(inner, transport, now=DAY * 10)

        def creator(root, title):
            if root == 141378:
                raise RuntimeError("sole title match, no proof")
            dest = 9300 + root % 100
            inner.set_dest_mapping(root, dest, title)
            return dest

        applied = discovery.apply_plan(
            FakeLedger(inner), plan, env=ENV, dest_creator=creator)
        self.assertEqual(applied["dest_created"], 2)
        self.assertEqual(
            [p["topic_root"] for p in applied["dest_create_parked"]],
            [141378])
        # failed topic stays auto/start scannable, not operator-held
        # into invisibility: next cycle re-plans dest-create
        _snap2, plan2 = plan_of(inner, transport, now=DAY * 11)
        self.assertIn(141378, {a["topic_root"]
                               for a in plan2["dest_create"]})

    def test_no_creator_keeps_autopark_marker(self):
        inner = Ledger()
        transport = FakeTransport(
            [{"topic_root": 500, "title": "New", "closed": True,
              "top_msg": 502}],
            {500: [smsg(500, 501), smsg(500, 502)]})
        _snap, plan = plan_of(inner, transport, now=DAY)
        applied = discovery.apply_plan(FakeLedger(inner), plan, env=ENV)
        self.assertEqual(applied["dest_created"], 0)
        t = inner.topic(500)
        # insert_pending must not erase the auto marker
        self.assertEqual((t["skip"], t["park_reason"]),
                         (1, pol.AUTO_NEW_PARK))
        _snap2, plan2 = plan_of(inner, transport, now=DAY * 2)
        self.assertIn(500, {a["topic_root"]
                            for a in plan2["dest_create"]})


class ClosedFlipTest(unittest.TestCase):
    def test_open_to_closed_and_closed_to_open(self):
        inner = Ledger()
        inner.upsert_topic(100, "Was Open", closed=False, allowed=True)
        inner.set_dest_mapping(100, 9100)
        inner.upsert_topic(200, "Was Closed", closed=True, allowed=True)
        inner.set_dest_mapping(200, 9200)
        transport = FakeTransport(
            [{"topic_root": 100, "title": "Was Open", "closed": True,
              "top_msg": 102},
             {"topic_root": 200, "title": "Was Closed", "closed": False,
              "top_msg": 202}],
            {100: [smsg(100, 101), smsg(100, 102)],
             200: [smsg(200, 201)]})
        _snap, plan = plan_of(inner, transport, now=DAY)
        flips = {u["topic_root"]: u["closed"]
                 for u in plan["topic_updates"] if "closed" in u}
        self.assertEqual(flips, {100: True, 200: False})
        # closed->open unlisted: excluded this cycle, parks after
        self.assertIn(200, {e["topic_root"] for e in plan["excluded"]})
        discovery.apply_plan(FakeLedger(inner), plan, env=ENV)
        self.assertEqual(inner.topic(100)["closed"], 1)
        self.assertEqual(inner.topic(200)["closed"], 0)
        self.assertEqual(inner.topic(200)["allowed"], 0)
        self.assertIsNone(inner.claim(200, "w", 3600, 60))


class BoundsTest(unittest.TestCase):
    def test_per_topic_chunk_resume_watermark(self):
        inner = Ledger()
        inner.upsert_topic(100, "Big", closed=True, allowed=True,
                           top_msg=100)
        inner.set_dest_mapping(100, 9100)
        msgs = [smsg(100, i) for i in range(101, 111)]
        transport = FakeTransport(
            [{"topic_root": 100, "title": "Big", "closed": True,
              "top_msg": 110}], {100: msgs})
        snap, plan = plan_of(inner, transport, now=DAY,
                             max_per_topic=4, audit_topics_per_cycle=0)
        self.assertEqual([m["old_msg_id"] for m in plan["new_media"]],
                         [101, 102, 103, 104])
        self.assertEqual(plan["scan_chunks"][0]["scanned_to"], 104)
        # top_msg update must not jump past the chunk
        self.assertEqual(
            [u["top_msg"] for u in plan["topic_updates"]
             if "top_msg" in u], [104])
        discovery.apply_plan(FakeLedger(inner), plan, env=ENV)
        # next cycle resumes from watermark 104, no deadlock
        _snap, plan2 = plan_of(inner, transport, now=DAY * 2,
                               max_per_topic=4, audit_topics_per_cycle=0)
        self.assertEqual([m["old_msg_id"] for m in plan2["new_media"]],
                         [105, 106, 107, 108])

    def test_total_bound_deferral_rotates(self):
        inner = Ledger()
        topics, messages = [], {}
        for root in (100, 200, 300):
            inner.upsert_topic(root, f"T{root}", closed=True,
                               allowed=True, top_msg=root)
            inner.set_dest_mapping(root, 9000 + root)
            topics.append({"topic_root": root, "title": f"T{root}",
                           "closed": True, "top_msg": root + 3})
            messages[root] = [smsg(root, root + i) for i in (1, 2, 3)]
        deferred = []
        for day in range(3):
            transport = FakeTransport(topics, messages)
            snap, plan = plan_of(
                inner, transport, now=DAY * day, max_per_topic=10,
                max_total_messages=6, audit_topics_per_cycle=0)
            deferred.append(tuple(sorted(
                int(r) for r in snap["meta"]["scan_deferred"])))
            self.assertTrue(plan["new_media"])  # cycle still applies
        # rotation: not the same topic starved every cycle
        self.assertGreater(len(set(deferred)), 1)

    def test_foreign_messages_park_one_topic(self):
        inner = Ledger()
        for root in (100, 200):
            inner.upsert_topic(root, "T", closed=True, allowed=True,
                               top_msg=root)
            inner.set_dest_mapping(root, 9000 + root)
        transport = FakeTransport(
            [{"topic_root": 100, "title": "T", "closed": True,
              "top_msg": 102},
             {"topic_root": 200, "title": "T", "closed": True,
              "top_msg": 202}],
            {100: [smsg(100, 101)], 200: [smsg(200, 201)]})

        orig = transport.iter_source_topic_messages

        def poisoned(root, min_id=0, limit=5000):
            if root == 100:
                return {"messages": [smsg(100, 101)],
                        "truncated": False, "foreign_ids": [999]}
            return orig(root, min_id=min_id, limit=limit)
        transport.iter_source_topic_messages = poisoned
        snap, plan = plan_of(inner, transport, now=DAY,
                             audit_topics_per_cycle=0)
        self.assertIn("100", snap["meta"]["scan_parked"])
        self.assertEqual([(m["topic_root"], m["old_msg_id"])
                          for m in plan["new_media"]], [(200, 201)])


class AuditBelowWatermarkTest(unittest.TestCase):
    def test_hole_and_service_requeue_and_stale_top(self):
        inner = Ledger()
        inner.upsert_topic(100, "Course", closed=True, allowed=True,
                           top_msg=110)
        inner.set_dest_mapping(100, 9100)
        inner.insert_pending_ids(100, [
            {"old_msg_id": 105, "media_kind": "service",
             "status": "skipped"},
            {"old_msg_id": 110, "media_kind": "video"}])
        # source: hole at 107 (no ledger row), 105 now has media,
        # top_msg stale-low (110) but 111 exists above watermark
        transport = FakeTransport(
            [{"topic_root": 100, "title": "Course", "closed": True,
              "top_msg": 110}],
            {100: [smsg(100, 105, "video"), smsg(100, 107),
                   smsg(100, 110), smsg(100, 111)]})
        snap, plan = plan_of(inner, transport, now=DAY,
                             audit_topics_per_cycle=1, audit_window=20)
        self.assertEqual(snap["meta"]["audit_topics"], [100])
        self.assertIn((100, 107), {(m["topic_root"], m["old_msg_id"])
                                   for m in plan["new_media"]})
        self.assertIn((100, 111), {(m["topic_root"], m["old_msg_id"])
                                   for m in plan["new_media"]})
        self.assertEqual([(r["topic_root"], r["old_msg_id"])
                          for r in plan["requeue"]], [(100, 105)])
        discovery.apply_plan(FakeLedger(inner), plan, env=ENV)
        row = inner.db.execute(
            "SELECT status, media_kind FROM uploads WHERE topic_root=100"
            " AND old_msg_id=105").fetchone()
        self.assertEqual(tuple(row), ("pending", "video"))


class ServiceMediaTest(unittest.TestCase):
    def test_classification(self):
        from gori_deploy.telethon_adapter import extract_message_fields
        from gori_fixed.guarantees import classify_message
        doc = SimpleNamespace(size=10, mime_type="video/mp4",
                              attributes=[], id=9)
        msg = SimpleNamespace(
            id=5, message="", media=object(), document=doc, photo=None,
            poll=None, action=object(), file=None, grouped_id=None,
            sender_id=1, is_service=True)
        self.assertEqual(extract_message_fields(msg)["media_kind"],
                         "video")
        pure = SimpleNamespace(
            id=6, message="", media=None, document=None, photo=None,
            poll=None, action=object(), file=None, grouped_id=None,
            sender_id=1, is_service=True)
        self.assertEqual(extract_message_fields(pure)["media_kind"],
                         "service")
        self.assertEqual(classify_message(
            {"service": True, "video": True}).media_kind, "video")
        self.assertEqual(classify_message(
            {"service": True}).media_kind, "service")


class LedgerClaimTest(unittest.TestCase):
    def test_sqlite_allowed_claim_matrix(self):
        inner = Ledger()
        # open + allow_override + mapped: claimable
        inner.upsert_topic(100, "Open", closed=False, allowed=True)
        inner.db.execute("UPDATE topics SET allow_override=1"
                         " WHERE topic_root=100")
        inner.set_dest_mapping(100, 9100)
        self.assertEqual(inner.topic(100)["allowed"], 1)
        self.assertIsNotNone(inner.claim(100, "w", 3600, 60))
        # hard-skip closed mapped skip=0: never claimable
        inner.upsert_topic(93448, "Doubt", closed=True, allowed=True)
        inner.set_dest_mapping(93448, 9200)
        self.assertEqual(inner.topic(93448)["allowed"], 0)
        self.assertIsNone(inner.claim(93448, "w", 3600, 60))
        self.assertFalse(inner.unskip_topic(93448, allow_override=1))
        # start open mapped skip=0 claimable without override row
        inner.upsert_topic(130231, "Parmar", closed=False, allowed=True)
        inner.set_dest_mapping(130231, 9300)
        self.assertIsNotNone(inner.claim(130231, "w", 3600, 60))
        # unmapped closed: allowed but not claimable
        inner.upsert_topic(200, "Unmapped", closed=True, allowed=True)
        self.assertEqual(inner.topic(200)["allowed"], 1)
        self.assertIsNone(inner.claim(200, "w", 3600, 60))

    def test_turso_allowed_claim_unskip_requeue(self):
        from test_turso_ledger import FakePipeline
        from gori_deploy.turso_ledger import (TursoClient, TursoLedger,
                                              apply_migration)
        fake = FakePipeline()
        client = TursoClient("https://fake.invalid", token="x",
                             http_post=fake, sleep=lambda s: None)
        # legacy cols: old_root,title,new_topic_id,claimed_by,
        # claimed_at,closed,skip,allow_override,?,top_msg -- mirror
        # test_turso_ledger seed shape
        fake.db.executemany(
            "INSERT INTO topics VALUES (?,?,?,?,?,?,?,?,?,?)", [
                (120116, "railway", 9100, None, None, 0, 1, 0, 0, 30),
                (93448, "Doubt", 9200, None, None, 1, 0, 1, 0, 30),
                (141378, "cds27", None, None, None, 1, 1, 0, 0, 30),
            ])
        fake.db.execute(
            "INSERT INTO uploads(topic_root,old_msg_id,new_msg_id,"
            "status) VALUES (120116,10,NULL,'skipped')")
        apply_migration(client, epoch="e1", now=1000.0)
        ledger = TursoLedger(client)
        self.assertEqual(ledger.topic(93448)["allowed"], 0)
        self.assertIsNone(ledger.claim(93448, "w", 100, 10, now=1000.0))
        self.assertFalse(ledger.unskip_topic(93448, allow_override=1))
        # start topic unskip + override -> allowed + claimable
        self.assertTrue(ledger.unskip_topic(120116, allow_override=1))
        self.assertEqual(ledger.topic(120116)["allowed"], 1)
        self.assertIsNotNone(ledger.claim(120116, "w", 100, 10,
                                          now=1000.0))
        # pending_topics: mapped allowed only
        roots = [t["topic_root"] for t in ledger.pending_topics(10,
                                                               now=2000.0)]
        self.assertNotIn(93448, roots)
        self.assertNotIn(141378, roots)  # unmapped held
        # refresh closed + requeue
        self.assertTrue(ledger.refresh_topic_closed(141378, False))
        self.assertEqual(ledger.topic(141378)["closed"], 0)
        self.assertEqual(ledger.requeue_skipped_media(
            120116, [10], media_kind="video"), 1)
        row = fake.db.execute(
            "SELECT status FROM uploads WHERE topic_root=120116"
            " AND old_msg_id=10").fetchone()
        self.assertEqual(row[0], "pending")


class RawPagingProofTest(unittest.TestCase):
    def make(self, pages):
        import sys
        import types as _types
        class Req:
            def __init__(self, peer=None, offset_date=0, offset_id=0,
                         offset_topic=0, limit=100):
                self.peer, self.offset_topic = peer, offset_topic
        fake_tl = _types.ModuleType("telethon.tl")
        fake_tl.functions = SimpleNamespace(
            messages=SimpleNamespace(GetForumTopicsRequest=Req))
        fake_pkg = _types.ModuleType("telethon")
        fake_pkg.tl = fake_tl
        old = {k: sys.modules.get(k) for k in ("telethon", "telethon.tl")}
        sys.modules["telethon"] = fake_pkg
        sys.modules["telethon.tl"] = fake_tl
        self.addCleanup(lambda: [sys.modules.pop(k, None) if v is None
                                 else sys.modules.update({k: v})
                                 for k, v in old.items()])
        calls = {"n": 0}

        class Client:
            async def __call__(self, request):
                page = pages[min(calls["n"], len(pages) - 1)]
                calls["n"] += 1
                return page
        from gori_deploy.telethon_adapter import TelethonTransport
        return TelethonTransport(client=Client(), source_chat_id=-100111,
                                 dest_chat_id=-100222)

    def topic(self, tid):
        return SimpleNamespace(id=tid, title="T", closed=True,
                               top_message=tid + 1)

    def test_count_mismatch_and_missing_count_refuse(self):
        from gori_deploy.telethon_adapter import SourceScanIncomplete
        for count in (5, None, 0):
            page = SimpleNamespace(
                count=count, messages=[],
                topics=[self.topic(100), self.topic(200)])
            transport = self.make([page])
            try:
                with self.assertRaises(SourceScanIncomplete):
                    transport.list_source_topics()
            finally:
                transport.close()

    def test_offset_date_stall_refuses(self):
        from gori_deploy.telethon_adapter import SourceScanIncomplete
        full = SimpleNamespace(
            count=200, messages=[],
            topics=[self.topic(1000 + i) for i in range(100)])
        transport = self.make([full])
        try:
            with self.assertRaises(SourceScanIncomplete):
                transport.list_source_topics()
        finally:
            transport.close()

    def test_general_topic_count_plus_one_ok(self):
        # Live 2026-12-28: count excludes General (id 1).
        page = SimpleNamespace(
            count=2, messages=[],
            topics=[self.topic(1), self.topic(100), self.topic(200)])
        transport = self.make([page])
        try:
            self.assertEqual(
                [t["topic_root"] for t in transport.list_source_topics()],
                [1, 100, 200])
        finally:
            transport.close()
        # count+1 without General still refuses
        from gori_deploy.telethon_adapter import SourceScanIncomplete
        page = SimpleNamespace(
            count=2, messages=[],
            topics=[self.topic(100), self.topic(200), self.topic(300)])
        transport = self.make([page])
        try:
            with self.assertRaises(SourceScanIncomplete):
                transport.list_source_topics()
        finally:
            transport.close()

    def test_exact_count_ok(self):
        page = SimpleNamespace(
            count=2, messages=[],
            topics=[self.topic(100), self.topic(200)])
        transport = self.make([page])
        try:
            self.assertEqual(
                [t["topic_root"] for t in transport.list_source_topics()],
                [100, 200])
        finally:
            transport.close()


class CreateTopicRawTest(unittest.TestCase):
    def test_messages_create_forum_topic_peer_kwarg(self):
        # Telethon 1.46 live pilot 52274397235: channels.* missing.
        import sys
        import types as _types
        seen = {}

        class Req:
            def __init__(self, peer=None, title=None, random_id=None):
                seen.update(peer=peer, title=title, random_id=random_id)
        fake_tl = _types.ModuleType("telethon.tl")
        fake_tl.functions = SimpleNamespace(
            messages=SimpleNamespace(CreateForumTopicRequest=Req),
            channels=SimpleNamespace())
        fake_pkg = _types.ModuleType("telethon")
        fake_pkg.tl = fake_tl
        old = {k: sys.modules.get(k) for k in ("telethon", "telethon.tl")}
        sys.modules["telethon"] = fake_pkg
        sys.modules["telethon.tl"] = fake_tl
        self.addCleanup(lambda: [sys.modules.pop(k, None) if v is None
                                 else sys.modules.update({k: v})
                                 for k, v in old.items()])

        class Client:
            async def __call__(self, request):
                return SimpleNamespace(id=4242)
        from gori_deploy.telethon_adapter import TelethonTransport
        transport = TelethonTransport(client=Client(),
                                      dest_chat_id=-100222)
        try:
            result = transport._create_topic_raw("Fresh", 777)
            self.assertEqual(result.id, 4242)
            self.assertEqual(seen, {"peer": -100222, "title": "Fresh",
                                    "random_id": 777})
        finally:
            transport.close()


class SessionExclusivityTest(unittest.TestCase):
    def test_discovery_workflow_shard0_only(self):
        path = os.path.join(os.path.dirname(__file__), "..", ".github",
                            "workflows", "discovery.yml")
        with open(path, encoding="utf-8") as fh:
            y = fh.read()
        self.assertIn("group: gori2-shard-0", y)
        self.assertIn("cancel-in-progress: false", y)
        self.assertIn("secrets.TELEGRAM_SESSION_0", y)
        for other in ("TELEGRAM_SESSION_1", "TELEGRAM_SESSION_2",
                      "TELEGRAM_SESSION_3", "TELEGRAM_SESSION_4",
                      "TELEGRAM_SESSION_5"):
            self.assertNotIn(other, y)
        # dest-create happens inside the same discovery job/step,
        # not a new parallel job touching the session
        self.assertEqual(y.count("runs-on:"), 1)


if __name__ == "__main__":
    unittest.main()


class EngineDestCreatorTest(unittest.TestCase):
    """apply_plan dest_creator = Engine.ensure_dest_topic: intent +
    deterministic random_id + first-writer mapping dup guard."""

    def test_create_once_then_adopt_no_duplicate(self):
        from gori_fixed.engine import Engine, EngineConfig
        inner = Ledger()
        transport = FakeTransport(
            [{"topic_root": 500, "title": "New Course", "closed": True,
              "top_msg": 502}],
            {500: [smsg(500, 501), smsg(500, 502)]})
        created = []
        transport.find_topics = lambda title: list(created)
        transport.find_topic_by_random_id = lambda rid: None

        def create_topic(title, random_id):
            created.append(9500)
            return 9500
        transport.create_topic = create_topic
        _snap, plan = plan_of(inner, transport, now=DAY)
        engine = Engine(FakeLedger(inner), transport, EngineConfig())
        applied = discovery.apply_plan(
            FakeLedger(inner), plan, env=ENV,
            dest_creator=engine.ensure_dest_topic)
        self.assertEqual(applied["dest_created"], 1)
        self.assertEqual(inner.topic(500)["dest_topic_id"], 9500)
        self.assertEqual(inner.topic(500)["skip"], 0)
        # re-apply same plan: mapping exists, no second create
        applied2 = discovery.apply_plan(
            FakeLedger(inner), plan, env=ENV,
            dest_creator=engine.ensure_dest_topic)
        self.assertEqual(created, [9500])
        self.assertEqual(applied2["new_media_inserted"], 0)

    def test_sole_title_match_without_proof_parks(self):
        from gori_fixed.engine import Engine, EngineConfig
        inner = Ledger()
        transport = FakeTransport(
            [{"topic_root": 500, "title": "New Course", "closed": True,
              "top_msg": 501}],
            {500: [smsg(500, 501)]})
        transport.find_topics = lambda title: [9600]  # pre-existing
        transport.find_topic_by_random_id = lambda rid: None
        transport.create_topic = lambda title, rid: 9700
        _snap, plan = plan_of(inner, transport, now=DAY)
        engine = Engine(FakeLedger(inner), transport, EngineConfig())
        applied = discovery.apply_plan(
            FakeLedger(inner), plan, env=ENV,
            dest_creator=engine.ensure_dest_topic)
        self.assertEqual(applied["dest_created"], 0)
        self.assertEqual(len(applied["dest_create_parked"]), 1)
        self.assertIsNone(inner.topic(500)["dest_topic_id"])
        self.assertEqual(inner.topic(500)["park_reason"],
                         pol.AUTO_NEW_PARK)
