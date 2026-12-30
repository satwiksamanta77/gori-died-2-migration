"""TursoLedger tests: fake HTTP transport backed by sqlite3 executing
real SQL through pipeline-shaped payloads. No network, no live Turso.

Run: cd deploy && PYTHONPATH=src python3 -m unittest discover \
       -s tests -p 'test_turso_ledger.py' -v
"""
import sqlite3
import unittest

from gori_deploy.turso_ledger import (
    TursoClient, TursoError, TursoLedger, apply_migration,
    decode_value, encode_arg, shared_new_export, sibling_collapse_export)
from gori_fixed.models import FencingError, HeadOfLineError, SourceMessage

LEGACY_SCHEMA = """
CREATE TABLE topics (
  old_root INTEGER PRIMARY KEY, title TEXT, new_topic_id INTEGER,
  claimed_by TEXT, claimed_at REAL, closed INTEGER, skip INTEGER,
  allow_override INTEGER, cursor INTEGER, top_msg INTEGER);
CREATE TABLE uploads (
  id INTEGER PRIMARY KEY AUTOINCREMENT, topic_root INTEGER,
  old_msg_id INTEGER, new_msg_id INTEGER, status TEXT, kind TEXT);
CREATE TABLE meta (key TEXT PRIMARY KEY, value TEXT);
"""


class FakePipeline:
    """http_post(url, headers, payload) -> (status, body), executing
    each pipeline request against one sqlite3 connection. Baton is
    honoured: a mismatched baton is an error, close clears it. This
    is what makes BEGIN IMMEDIATE...COMMIT span requests for real."""

    def __init__(self):
        self.db = sqlite3.connect(":memory:", isolation_level=None)
        self.db.executescript(LEGACY_SCHEMA)
        self.baton = None
        self.session_seq = 0
        self.requests = []          # (url, payload) for assertions
        self.fail_busy_on = None    # substring: error busy once
        self._busy_failed = False

    def __call__(self, url, headers, payload):
        assert url.endswith("/v2/pipeline"), url
        assert headers.get("Authorization", "").startswith("Bearer ")
        self.requests.append((url, payload))
        if payload.get("baton") != self.baton:
            return 200, {"baton": self.baton, "results": [
                {"type": "error",
                 "error": {"message": "baton mismatch (fake)"}}]}
        results = []
        for req in payload["requests"]:
            if req["type"] == "close":
                self.baton = None
                results.append({"type": "ok",
                                "response": {"type": "close"}})
                continue
            sql = req["stmt"]["sql"]
            args = [decode_value(a) for a in req["stmt"].get("args", [])]
            if (self.fail_busy_on and not self._busy_failed
                    and self.fail_busy_on in sql):
                self._busy_failed = True
                results.append({"type": "error", "error": {
                    "message": "database is locked (fake busy)"}})
                continue
            try:
                cur = self.db.execute(sql, args)
                cols = [{"name": d[0]} for d in cur.description or []]
                rows = [[encode_arg(v) for v in row]
                        for row in cur.fetchall()]
                results.append({"type": "ok", "response": {
                    "type": "execute", "result": {
                        "cols": cols, "rows": rows,
                        "affected_row_count": max(cur.rowcount, 0),
                        "last_insert_rowid": cur.lastrowid}}})
            except sqlite3.Error as e:
                results.append({"type": "error",
                                "error": {"message": str(e)}})
        if self.baton is None and any(
                r["type"] == "execute" for r in payload["requests"]) \
                and not any(r["type"] == "close"
                            for r in payload["requests"]):
            self.session_seq += 1
            self.baton = f"baton-{self.session_seq}"
        return 200, {"baton": self.baton, "base_url": None,
                     "results": results}


def msg(topic, old, name="f.mp4", size=10):
    return SourceMessage(topic_root=topic, old_msg_id=old,
                         file_name=name, size=size, caption="c")


class TursoLedgerTest(unittest.TestCase):
    def setUp(self):
        self.fake = FakePipeline()
        self.client = TursoClient("https://fake.invalid",
                                  token="test-token-not-real",
                                  http_post=self.fake, sleep=lambda s: None)
        self.ledger = TursoLedger(self.client)
        db = self.fake.db
        # Topic 100: closed, mapped, top 30. 200: open. 300: skipped.
        # 400: closed with a stale legacy claim (NULL lease post-add).
        db.executemany(
            "INSERT INTO topics VALUES (?,?,?,?,?,?,?,?,?,?)", [
                (100, "Course A", 9001, None, None, 1, 0, 0, 0, 30),
                (200, "General", None, None, None, 0, 0, 1, 0, 30),
                (300, "Skipped", 9003, None, None, 1, 1, 0, 0, 30),
                (400, "Stale claim", 9004, "old-worker", 100.0, 1, 0, 0,
                 0, 30),
                # duplicate dest mapping gates topics_new_topic_uq
                (500, "Dup dest", 9001, None, None, 1, 0, 0, 0, 30),
            ])
        # Legacy pending row (adoptable) + sibling pair + shared new.
        db.executemany(
            "INSERT INTO uploads(topic_root, old_msg_id, new_msg_id, "
            "status) VALUES (?,?,?,?)", [
                (100, 10, None, "pending"),
                (100, 20, 7002, "failed"),   # sibling, loses to done
                (100, 20, 7001, "done"),     # sibling winner
                (100, 30, 7001, "done"),     # shared new_msg_id excess
            ])
        self.report = apply_migration(
            self.client, approve_collapse=True, approve_shared_new=True,
            epoch="epoch-1", now=1000.0)

    def claim100(self, worker="w1", now=1000.0):
        c = self.ledger.claim(100, worker, 100, 10, now=now)
        self.assertIsNotNone(c)
        return c

    # -- migration ------------------------------------------------------
    def test_migration_collapse_exports_and_blocked_index(self):
        self.assertEqual(len(self.report["collapse_export"]), 1)
        self.assertEqual(self.report["collapse_export"][0]["status"],
                         "failed")
        self.assertEqual(len(self.report["shared_new_export"]), 1)
        self.assertEqual(self.report["shared_new_export"][0]["old_msg_id"],
                         30)  # earliest old_msg_id (20) kept
        self.assertEqual(self.report["collapsed"], 1)
        self.assertEqual(self.report["shared_new_removed"], 1)
        blocked = {b["index"] for b in self.report["blocked_indexes"]}
        self.assertEqual(blocked, {"topics_new_topic_uq"})  # 9001 x2
        rows = self.fake.db.execute(
            "SELECT old_msg_id, status, new_msg_id FROM uploads "
            "ORDER BY old_msg_id").fetchall()
        self.assertEqual(rows, [(10, "pending", None),
                                (20, "done", 7001)])

    def test_migration_apply_twice_idempotent(self):
        again = apply_migration(
            self.client, approve_collapse=True, approve_shared_new=True,
            epoch="epoch-1", now=1000.0)
        self.assertEqual(again["added_columns"], [])
        self.assertEqual(again["collapse_export"], [])
        self.assertEqual(again["shared_new_export"], [])
        self.assertEqual(again["collapsed"], 0)
        self.assertEqual(sibling_collapse_export(self.client), [])
        self.assertEqual(shared_new_export(self.client), [])
        idx = {r[0] for r in self.fake.db.execute(
            "SELECT name FROM sqlite_master WHERE type='index'")}
        self.assertTrue({"uploads_topic_old_uq", "uploads_idem_uq",
                         "uploads_new_uq"} <= idx)

    def test_migration_unapproved_collapse_blocks_unique_index(self):
        fake = FakePipeline()
        client = TursoClient("https://fake.invalid", token="t",
                             http_post=fake, sleep=lambda s: None)
        fake.db.execute("INSERT INTO topics VALUES "
                        "(1,'T',2,NULL,NULL,1,0,0,0,9)")
        fake.db.executemany(
            "INSERT INTO uploads(topic_root,old_msg_id,new_msg_id,status)"
            " VALUES (1,5,?,?)", [(50, "done"), (51, "failed")])
        report = apply_migration(client, now=1000.0)  # no approvals
        self.assertEqual(len(report["collapse_export"]), 1)
        self.assertEqual(report["collapsed"], 0)
        blocked = {b["index"] for b in report["blocked_indexes"]}
        self.assertIn("uploads_topic_old_uq", blocked)
        n = fake.db.execute("SELECT COUNT(*) FROM uploads").fetchone()[0]
        self.assertEqual(n, 2)  # nothing deleted without approval

    # -- client protocol --------------------------------------------------
    def test_typed_args_roundtrip_and_token_not_in_payload(self):
        r = self.client.execute("SELECT ? AS a, ? AS b, ? AS c, ? AS d, "
                                "? AS e", (42, 1.5, "txt", b"\x00\x01",
                                           None))
        self.assertEqual(r.rows, [{"a": 42, "b": 1.5, "c": "txt",
                                   "d": b"\x00\x01", "e": None}])
        for _url, payload in self.fake.requests:
            self.assertNotIn("test-token-not-real", str(payload))
        self.assertNotIn("test-token-not-real", repr(self.client))

    def test_transaction_rollback_on_error(self):
        def unit(s):
            s.execute("INSERT INTO uploads(topic_root, old_msg_id, "
                      "status) VALUES (100, 99, 'intent')")
            raise RuntimeError("boom")
        with self.assertRaises(RuntimeError):
            self.client.run_transaction(unit)
        n = self.fake.db.execute(
            "SELECT COUNT(*) FROM uploads WHERE old_msg_id=99"
        ).fetchone()[0]
        self.assertEqual(n, 0)

    def test_transaction_busy_retries_whole_unit(self):
        self.fake.fail_busy_on = "INSERT INTO meta"
        calls = []

        def unit(s):
            calls.append(1)
            s.execute("INSERT INTO meta(key, value) VALUES ('k', 'v') "
                      "ON CONFLICT(key) DO UPDATE SET value='v'")
            return "ok"
        self.assertEqual(self.client.run_transaction(unit), "ok")
        self.assertEqual(len(calls), 2)  # whole unit re-run once

    # -- claim / fencing / heartbeat ---------------------------------------
    def test_claim_fencing_heartbeat_expiry(self):
        c1 = self.claim100()
        self.assertEqual(c1.fencing_token, 1)
        self.assertIsNone(self.ledger.claim(100, "w2", 100, 10,
                                            now=1001.0))
        self.assertTrue(self.ledger.heartbeat(c1, 100, now=1050.0))
        # Lease now expires 1150; after that heartbeat cannot resurrect.
        self.assertFalse(self.ledger.heartbeat(c1, 100, now=1200.0))
        c2 = self.ledger.claim(100, "w2", 100, 10, now=1200.0)
        self.assertIsNotNone(c2)
        self.assertEqual(c2.fencing_token, 2)  # increments per claim
        self.assertFalse(self.ledger.heartbeat(c1, 100, now=1201.0))
        with self.assertRaises(FencingError):  # zombie write refused
            self.ledger.begin_intent(c1, msg(100, 10), now=1201.0)

    def test_claim_rules(self):
        with self.assertRaises(ValueError):  # budget must be < lease
            self.ledger.claim(100, "w", 40, 48, now=1000.0)
        self.assertIsNone(self.ledger.claim(200, "w", 100, 10,
                                            now=1000.0))  # open+override, unmapped
        self.assertIsNone(self.ledger.claim(300, "w", 100, 10,
                                            now=1000.0))  # skipped
        # Stale legacy claim (NULL lease) is claimable, token minted.
        c = self.ledger.claim(400, "w", 100, 10, now=1000.0)
        self.assertIsNotNone(c)
        t = self.ledger.topic(100)
        self.assertEqual((t["topic_root"], t["dest_topic_id"],
                          t["allowed"]), (100, 9001, 1))
        # allow_override=1 honoured (2026-12-27): open topic 200 is
        # allowed, but claim above still refused: no dest mapping.
        self.assertEqual(self.ledger.topic(200)["allowed"], 1)

    def test_release_unconfirmed_quarantines(self):
        c = self.claim100()
        self.assertFalse(self.ledger.release(c, False, now=1001.0))
        self.assertEqual(self.ledger.topic(100)["status"], "quarantined")
        self.assertIsNone(self.ledger.claim(100, "w2", 100, 10,
                                            now=2000.0))
        c4 = self.ledger.claim(400, "w", 100, 10, now=1000.0)
        self.assertTrue(self.ledger.release(c4, True, now=1001.0))
        self.assertIsNotNone(self.ledger.claim(400, "w2", 100, 10,
                                               now=1002.0))

    # -- intent / confirm / cursor / HOL -------------------------------------
    def test_intent_first_and_settled_not_overwritten(self):
        c = self.claim100()
        row = self.ledger.begin_intent(c, msg(100, 10), now=1001.0)
        self.assertEqual(row["status"], "intent")  # legacy pending adopted
        self.assertTrue(self.ledger.confirm(c, msg(100, 10), 8001,
                                            now=1002.0))
        again = self.ledger.begin_intent(c, msg(100, 10), now=1003.0)
        self.assertEqual((again["status"], again["new_msg_id"]),
                         ("done", 8001))  # settled row untouched
        self.assertFalse(self.ledger.confirm(c, msg(100, 10), 8002,
                                             now=1004.0))
        self.assertEqual(self.ledger.upload(100, 10)["new_msg_id"], 8001)
        self.assertEqual(self.ledger.known_new_ids(100), {7001, 8001})

    def test_confirm_refuses_shared_new_msg_id(self):
        c = self.claim100()
        self.ledger.begin_intent(c, msg(100, 10), now=1001.0)
        with self.assertRaises(ValueError):  # 7001 owned by old 20 (F4)
            self.ledger.confirm(c, msg(100, 10), 7001, now=1002.0)
        self.assertEqual(self.ledger.upload(100, 10)["status"], "intent")

    def test_head_of_line_refusal_and_cursor_prefix(self):
        c = self.claim100()
        msgs = [msg(100, i) for i in (10, 20, 30)]
        # 20 already done in legacy; manifest still orders 10 < 20 < 30.
        self.ledger.register_manifest(c, msgs, now=1001.0)
        self.assertEqual(self.ledger.first_unsettled(100), 10)
        with self.assertRaises(HeadOfLineError):
            self.ledger.confirm(c, msg(100, 30), 8003, now=1002.0)
        # Whole bulk rolled back: 30 not settled, cursor unmoved.
        self.assertIsNone(self.ledger.upload(100, 30))
        self.assertEqual(self.ledger.topic(100)["cursor"], 0)
        self.assertTrue(self.ledger.confirm(c, msg(100, 10), 8001,
                                            now=1003.0))
        self.assertEqual(self.ledger.topic(100)["cursor"], 20)
        self.assertTrue(self.ledger.confirm(c, msg(100, 30), 8003,
                                            now=1004.0))
        self.assertEqual(self.ledger.topic(100)["cursor"], 30)
        self.assertIsNone(self.ledger.first_unsettled(100))
        self.assertEqual(self.ledger.manifest_unsettled(100), [])

    def test_bulk_all_seen_retry_no_rewind(self):
        c = self.claim100()
        items = [{"msg": msg(100, 10), "new_msg_id": 8001, "cursor": 10}]
        first = self.ledger.bulk_apply(c, items, now=1001.0)
        self.assertEqual((first["settled"], first["cursor"]), (1, 10))
        retry = self.ledger.bulk_apply(c, items, now=1002.0)
        self.assertEqual((retry["settled"], retry["duplicates"],
                          retry["cursor"]), (0, 1, 10))
        self.assertEqual(self.ledger.topic(100)["cursor"], 10)

    def test_park_and_checkpoint(self):
        c = self.claim100()
        self.ledger.begin_intent(c, msg(100, 10), now=1001.0)
        self.ledger.park(c, msg(100, 10), now=1002.0, reason="poison",
                         retry_after=5000.0)
        t = self.ledger.topic(100)
        self.assertEqual((t["park_old_msg_id"], t["park_reason"],
                          t["cursor"]), (10, "poison", 0))
        cp = self.ledger.checkpoint(100)
        self.assertEqual([p["old_msg_id"] for p in cp["pending"]], [10])
        self.assertEqual(cp["pending"][0]["status"], "parked")
        # Parked topic is gated out of pending_topics until retry_after.
        roots = [r["topic_root"] for r in
                 self.ledger.pending_topics(10, now=1003.0)]
        self.assertNotIn(100, roots)
        roots = [r["topic_root"] for r in
                 self.ledger.pending_topics(10, now=5001.0)]
        self.assertIn(100, roots)

    def test_pending_topics_only_unsettled_skips_empty_topics(self):
        # 400/500: cursor < top_msg but no unsettled upload (the
        # 2026-12-30 empty-topic churn). Default keeps them;
        # only_unsettled (continuous) returns just topic 100.
        default = [r["topic_root"] for r in
                   self.ledger.pending_topics(10, now=1003.0)]
        self.assertIn(400, default)
        only = [r["topic_root"] for r in self.ledger.pending_topics(
            10, now=1003.0, only_unsettled=True)]
        self.assertEqual(only, [100])
        with self.assertRaises(ValueError):
            self.ledger.pending_topics(10, now=1003.0,
                                       only_unsettled="yes")

    def test_unsettled_wait_hint_and_intent_head(self):
        # Intent row left by a cancelled shard (133409/133411 shape):
        # it is unsettled work, heads pending_uploads, and
        # begin_intent re-adopts it under the new claim (engine then
        # verify+adopts in dest before any send; no blind resend).
        self.fake.db.execute(
            "INSERT INTO uploads(topic_root, old_msg_id, status) "
            "VALUES (400, 11, 'intent')")
        only = [r["topic_root"] for r in self.ledger.pending_topics(
            10, now=1003.0, only_unsettled=True)]
        self.assertIn(400, only)
        head = self.ledger.pending_uploads(400, limit=5)[0]
        self.assertEqual((head["old_msg_id"], head["status"]),
                         (11, "intent"))
        c = self.ledger.claim(400, "w-next", 100, 10, now=1004.0)
        self.assertIsNotNone(c)
        row = self.ledger.begin_intent(c, msg(400, 11), now=1005.0)
        self.assertEqual(row["status"], "intent")
        self.assertEqual(row["fencing_token"], c.fencing_token)
        # Parked topic: hint still reports the work + nearest retry
        # so continuous waits instead of exiting.
        c100 = self.claim100(now=1006.0)
        self.ledger.park(c100, msg(100, 10), now=1007.0,
                         reason="flood_wait_fetch: 30s",
                         retry_after=5000.0)
        topics, nearest = self.ledger.unsettled_wait_hint(now=1008.0)
        self.assertGreaterEqual(topics, 2)
        self.assertEqual(nearest, 5000.0)

    def test_supersede_placeholder(self):
        c = self.claim100()
        self.ledger.begin_intent(c, msg(100, 10), now=1001.0)
        self.assertTrue(self.ledger.confirm(
            c, msg(100, 10), 8000, status="dead", placeholder=True,
            now=1002.0))
        ph = self.ledger.supersede_placeholder(c, msg(100, 10), 8001,
                                               now=1003.0)
        self.assertEqual(ph, 8000)
        row = self.ledger.upload(100, 10)
        self.assertEqual((row["status"], row["new_msg_id"],
                          row["placeholder"]), ("done", 8001, 0))

    # -- dispatch / epoch / mapping / pending --------------------------------
    def test_dispatch_lock_cas(self):
        tok = self.ledger.acquire_dispatch("cron", 600, now=1000.0)
        self.assertIsNotNone(tok)
        self.assertIsNone(self.ledger.acquire_dispatch("panel", 600,
                                                       now=1001.0))
        self.assertTrue(self.ledger.assert_dispatch("cron", tok,
                                                    now=1002.0))
        self.assertFalse(self.ledger.assert_dispatch("cron", tok + 1,
                                                     now=1002.0))
        self.assertFalse(self.ledger.release_dispatch("panel", tok))
        self.assertTrue(self.ledger.release_dispatch("cron", tok))
        tok2 = self.ledger.acquire_dispatch("panel", 600, now=1003.0)
        self.assertEqual(tok2, tok + 1)

    def test_dispatch_lock_worker_columns_present(self):
        # B1: panel.js/cron.js use last_dispatch/last_shards/
        # last_results; the migrated schema must carry them.
        cols = [r[1] for r in self.fake.db.execute(
            "PRAGMA table_info(dispatch_lock)")]
        self.assertEqual(cols, ["id", "holder", "fencing_token",
                                "expires_at", "last_dispatch",
                                "last_shards", "last_results"])

    def test_migration_adds_worker_columns_to_existing_lock(self):
        # B1 existing-table path: a dispatch_lock created by the
        # pre-fix migration (4 columns, live fencing state) gains
        # the 3 Worker columns via PRAGMA-checked ALTER, row kept,
        # and a second apply adds nothing.
        fake = FakePipeline()
        client = TursoClient("https://fake.invalid", token="<redacted>",
                             http_post=fake, sleep=lambda s: None)
        fake.db.execute("INSERT INTO topics VALUES "
                        "(1,'T',2,NULL,NULL,1,0,0,0,9)")
        fake.db.execute(
            "CREATE TABLE dispatch_lock ("
            "id INTEGER PRIMARY KEY CHECK (id = 1), holder TEXT, "
            "fencing_token INTEGER NOT NULL DEFAULT 0, "
            "expires_at REAL NOT NULL DEFAULT 0)")
        fake.db.execute(
            "INSERT INTO dispatch_lock VALUES (1, 'old', 7, 0)")
        report = apply_migration(client, now=1000.0)
        for col in ("last_dispatch", "last_shards", "last_results"):
            self.assertIn(f"dispatch_lock.{col}",
                          report["added_columns"])
        row = fake.db.execute(
            "SELECT holder, fencing_token, last_dispatch, "
            "last_shards, last_results FROM dispatch_lock "
            "WHERE id=1").fetchone()
        self.assertEqual(row, ("old", 7, None, None, None))
        again = apply_migration(client, now=1000.0)
        self.assertEqual(
            [c for c in again["added_columns"]
             if c.startswith("dispatch_lock.")], [])

    def test_epoch_mismatch_refuses(self):
        self.ledger.assert_epoch("epoch-1")  # stamped by migration
        with self.assertRaises(FencingError):
            self.ledger.assert_epoch("other-db")

    def test_dest_mapping_first_writer_wins(self):
        self.assertFalse(self.ledger.set_dest_mapping(100, 9999))
        self.assertEqual(self.ledger.topic(100)["dest_topic_id"], 9001)
        self.fake.db.execute(
            "INSERT INTO topics(old_root, title, closed, skip, "
            "allow_override, cursor, top_msg) "
            "VALUES (600, 'New', 1, 0, 0, 0, 5)")
        self.assertTrue(self.ledger.set_dest_mapping(600, 9006, "New"))
        self.assertFalse(self.ledger.set_dest_mapping(600, 9007))
        intent = self.ledger.topic_create_intent(600, "New", 12345)
        again = self.ledger.topic_create_intent(600, "New", 99999)
        self.assertEqual(intent["random_id"], again["random_id"])

    def test_pending_uploads_bounded(self):
        rows = self.ledger.pending_uploads(100, 10)
        self.assertEqual([r["old_msg_id"] for r in rows], [10])
        with self.assertRaises(ValueError):
            self.ledger.pending_uploads(100, 0)
        with self.assertRaises(ValueError):
            self.ledger.pending_topics(501, now=1000.0)
        light = self.ledger.uploads_map(100)
        self.assertEqual(light[20]["status"], "done")
        self.assertNotIn("caption", light[20])


if __name__ == "__main__":
    unittest.main()
