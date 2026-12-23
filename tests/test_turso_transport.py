"""TursoClient transport-resilience tests (Gate 1, 2026-12-23).

Fake pipeline with REAL multi-session semantics (one sqlite connection
per baton, shared-cache DB) plus the failure modes proven live on the
Gate 2 scratch DB:

  * ~20% of requests dropped AMBIGUOUSLY: the statement executed,
    the response is lost (RemoteDisconnected raised to the client);
  * baton streams die: HTTP 404 "stream not found", the interactive
    transaction is rolled back server-side;
  * blob values come back as UNPADDED base64.

The client must absorb all of it internally: idempotent-statement
retry, whole-unit retry, CAS reconcile-by-reread. No harness retries
in these tests -- each ledger call is made exactly once.

Run: cd deploy && PYTHONPATH=src python3 -m unittest discover \
       -s tests -p 'test_turso_transport.py' -v
"""
import base64
import http.client
import itertools
import random
import sqlite3
import unittest

from gori_deploy.turso_ledger import (
    TursoClient, TursoError, TursoLedger, apply_migration,
    decode_value, encode_arg)
from gori_fixed.models import SourceMessage

LEGACY_SCHEMA = """
CREATE TABLE topics (
  old_root INTEGER PRIMARY KEY, title TEXT, new_topic_id INTEGER,
  claimed_by TEXT, claimed_at REAL, closed INTEGER, skip INTEGER,
  allow_override INTEGER, cursor INTEGER, top_msg INTEGER);
CREATE TABLE uploads (
  id INTEGER PRIMARY KEY AUTOINCREMENT, topic_root INTEGER,
  old_msg_id INTEGER, new_msg_id INTEGER, caption TEXT,
  file_name TEXT, size INTEGER, kind TEXT, status TEXT, ts REAL);
CREATE TABLE meta (key TEXT PRIMARY KEY, value TEXT);
"""

_seq = itertools.count()


def wire_value(v):
    """Python -> pipeline value, blob base64 UNPADDED like live Turso."""
    enc = encode_arg(v)
    if enc["type"] == "blob":
        enc = {"type": "blob", "base64": enc["base64"].rstrip("=")}
    return enc


class DroppingPipeline:
    """http_post(url, headers, payload) -> (status, body).

    drop_rate: probability a request executes then raises
    RemoteDisconnected (response lost). Deterministic via seed.
    drop_on: substring; the first request whose SQL contains it is
    executed then dropped, exactly once (targeted CAS/commit drops).
    kill_stream_on: substring; first matching request kills its
    session (rollback) and returns 404 stream-not-found WITHOUT
    executing -- the live baton-death mode.
    Sessions idle for >idle_expire requests are rolled back and
    closed, modelling server-side stream expiry (orphan lock release).
    """

    def __init__(self, drop_rate=0.0, seed=1, drop_on=None,
                 kill_stream_on=None, idle_expire=25):
        self.uri = f"file:fake{_seq.__next__()}?mode=memory&cache=shared"
        self.anchor = sqlite3.connect(self.uri, uri=True,
                                      isolation_level=None)
        self.anchor.executescript(LEGACY_SCHEMA)
        self.sessions = {}          # baton -> [conn, last_seen_req]
        self.baton_seq = 0
        self.requests = 0
        self.drops = 0
        self.rng = random.Random(seed)
        self.drop_rate = drop_rate
        self.drop_on = drop_on
        self.kill_stream_on = kill_stream_on
        self.idle_expire = idle_expire
        self.sql_seen = []

    # -- seeding / inspection straight on the anchor connection
    def seed(self):
        db = self.anchor
        db.executemany(
            "INSERT INTO topics VALUES (?,?,?,?,?,?,?,?,?,?)", [
                (100, "Course A", 9001, None, None, 1, 0, 0, 0, 30),
                (400, "Stale claim", 9004, "old-worker", 100.0, 1, 0, 0,
                 0, 30),
                (500, "Dup dest", 9001, None, None, 1, 0, 0, 0, 30),
                (600, "Bulk", 9006, None, None, 1, 0, 0, 0, 1000),
            ])
        db.executemany(
            "INSERT INTO uploads(topic_root, old_msg_id, new_msg_id, "
            "status) VALUES (?,?,?,?)", [
                (100, 10, None, "pending"),
                (100, 20, 7002, "failed"),
                (100, 20, 7001, "done"),
                (100, 30, 7001, "done"),
            ])

    def query(self, sql, args=()):
        return self.anchor.execute(sql, args).fetchall()

    def _expire_idle(self, keep=None):
        for baton, (conn, seen) in list(self.sessions.items()):
            if baton != keep and self.requests - seen > self.idle_expire:
                try:
                    conn.execute("ROLLBACK")
                except sqlite3.Error:
                    pass
                conn.close()
                del self.sessions[baton]

    def __call__(self, url, headers, payload):
        assert url.endswith("/v2/pipeline"), url
        self.requests += 1
        baton = payload.get("baton")
        reqs = payload["requests"]
        first_sql = ((reqs[0].get("stmt") or {}).get("sql") or "")
        self.sql_seen.append(first_sql)
        self._expire_idle(keep=baton)

        if baton is not None and baton not in self.sessions:
            return 404, {"error": f"stream not found: {baton}"}
        if baton is None:
            self.baton_seq += 1
            baton = f"baton-{self.baton_seq}"
            conn = sqlite3.connect(self.uri, uri=True,
                                   isolation_level=None, timeout=0.2)
            self.sessions[baton] = [conn, self.requests]
        conn = self.sessions[baton][0]
        self.sessions[baton][1] = self.requests

        if (self.kill_stream_on and first_sql
                and self.kill_stream_on in first_sql):
            self.kill_stream_on = None
            try:
                conn.execute("ROLLBACK")
            except sqlite3.Error:
                pass
            conn.close()
            del self.sessions[baton]
            return 404, {"error": "stream not found: killed (fake)"}

        results = []
        closed = False
        for req in reqs:
            if req["type"] == "close":
                try:
                    conn.execute("ROLLBACK")
                except sqlite3.Error:
                    pass
                conn.close()
                self.sessions.pop(baton, None)
                closed = True
                results.append({"type": "ok",
                                "response": {"type": "close"}})
                continue
            sql = req["stmt"]["sql"]
            args = [decode_value(a) for a in req["stmt"].get("args", [])]
            try:
                try:
                    cur = conn.execute(sql, args)
                except sqlite3.OperationalError as e:
                    # Live Turso queues BEGIN IMMEDIATE behind an
                    # orphaned stream and idle-rolls it back (Gate 2:
                    # 16.3s queue, then proceeded). Model that: expire
                    # other sessions and retry the BEGIN once.
                    if "locked" not in str(e) \
                            or not sql.upper().startswith("BEGIN"):
                        raise
                    for other, (oconn, _seen) in list(
                            self.sessions.items()):
                        if other != baton:
                            try:
                                oconn.execute("ROLLBACK")
                            except sqlite3.Error:
                                pass
                            oconn.close()
                            del self.sessions[other]
                    cur = conn.execute(sql, args)
                cols = [{"name": d[0]} for d in cur.description or []]
                rows = [[wire_value(v) for v in row]
                        for row in cur.fetchall()]
                results.append({"type": "ok", "response": {
                    "type": "execute", "result": {
                        "cols": cols, "rows": rows,
                        "affected_row_count": max(cur.rowcount, 0),
                        "last_insert_rowid": cur.lastrowid}}})
            except sqlite3.Error as e:
                results.append({"type": "error",
                                "error": {"message": str(e)}})
        body = {"baton": None if closed else baton, "base_url": None,
                "results": results}

        targeted = bool(self.drop_on and first_sql
                        and self.drop_on in first_sql)
        if targeted:
            self.drop_on = None
        if targeted or self.rng.random() < self.drop_rate:
            self.drops += 1
            raise http.client.RemoteDisconnected(
                "response lost after execute (fake)")
        return 200, body


def make_client(fake, **kw):
    kw.setdefault("sleep", lambda s: None)
    return TursoClient("https://fake.invalid", token="test-token",
                       http_post=fake, **kw)


def msg(topic, old):
    return SourceMessage(topic_root=topic, old_msg_id=old,
                         file_name="f.mp4", size=10, caption="c")


class BlobDecodeTest(unittest.TestCase):
    def test_unpadded_base64_blob_decodes(self):
        for raw in (b"\x00\x01", b"\x00", b"hello world", b""):
            unpadded = base64.b64encode(raw).decode().rstrip("=")
            self.assertEqual(
                decode_value({"type": "blob", "base64": unpadded}), raw)

    def test_padded_base64_blob_still_decodes(self):
        self.assertEqual(
            decode_value({"type": "blob", "base64": "AAE="}), b"\x00\x01")


class StatementRetryTest(unittest.TestCase):
    def test_read_retries_after_ambiguous_drop(self):
        fake = DroppingPipeline(drop_on="SELECT value FROM meta")
        fake.seed()
        fake.anchor.execute("INSERT INTO meta VALUES ('k', 'v')")
        client = make_client(fake)
        row = client.execute(
            "SELECT value FROM meta WHERE key='k'").one()
        self.assertEqual(row, {"value": "v"})
        self.assertEqual(fake.drops, 1)

    def test_non_idempotent_insert_never_blind_retried(self):
        fake = DroppingPipeline(drop_on="INSERT INTO meta")
        fake.seed()
        client = make_client(fake)
        with self.assertRaises(TursoError) as ctx:
            client.execute("INSERT INTO meta(key, value) VALUES ('k','v')")
        self.assertTrue(ctx.exception.ambiguous)
        # Executed exactly once server-side; client did not re-send.
        self.assertEqual(fake.query("SELECT COUNT(*) FROM meta"), [(1,)])
        sends = [s for s in fake.sql_seen if "INSERT INTO meta" in s]
        self.assertEqual(len(sends), 1)

    def test_alter_add_column_drop_then_duplicate_is_applied(self):
        fake = DroppingPipeline(drop_on="ADD COLUMN extra")
        fake.seed()
        client = make_client(fake)
        client.execute("ALTER TABLE topics ADD COLUMN extra INTEGER")
        cols = {r[1] for r in fake.query("PRAGMA table_info(topics)")}
        self.assertIn("extra", cols)

    def test_create_if_not_exists_and_drop_if_exists_retry(self):
        fake = DroppingPipeline(drop_rate=0.2, seed=7)
        fake.seed()
        client = make_client(fake)
        client.execute("CREATE TABLE IF NOT EXISTS t1 (id INTEGER)")
        client.execute("DROP TABLE IF EXISTS t1")
        client.execute("DELETE FROM meta WHERE key IN ('db_epoch')")


class WholeUnitRetryTest(unittest.TestCase):
    def migrated(self, fake):
        fake.seed()
        client = make_client(fake)
        apply_migration(client, approve_collapse=True,
                        approve_shared_new=True, epoch="e1", now=1000.0)
        return client, TursoLedger(client)

    def test_migration_under_20pct_drops(self):
        fake = DroppingPipeline(drop_rate=0.2, seed=42)
        client, _ledger = self.migrated(fake)
        self.assertGreater(fake.drops, 0)  # drops really happened
        rows = fake.query(
            "SELECT old_msg_id, status, new_msg_id FROM uploads "
            "WHERE topic_root=100 ORDER BY old_msg_id")
        self.assertEqual(rows, [(10, "pending", None),
                                (20, "done", 7001)])
        again = apply_migration(client, approve_collapse=True,
                                approve_shared_new=True, epoch="e1",
                                now=1000.0)
        self.assertEqual(again["added_columns"], [])
        self.assertEqual(again["collapsed"], 0)
        self.assertEqual(again["shared_new_removed"], 0)
        idx = {r[0] for r in fake.query(
            "SELECT name FROM sqlite_master WHERE type='index'")}
        self.assertTrue({"uploads_topic_old_uq", "uploads_idem_uq",
                         "uploads_new_uq"} <= idx)

    def test_transaction_commit_drop_retries_whole_unit_once_effect(self):
        fake = DroppingPipeline()
        client, _ledger = self.migrated(fake)
        fake.drop_on = "COMMIT"  # commit lands, response lost

        def unit(s):
            s.execute("INSERT INTO meta(key, value) VALUES ('u', '1') "
                      "ON CONFLICT(key) DO UPDATE SET value='1'")
            s.execute("UPDATE topics SET cursor=5 WHERE old_root=600")
            return "ok"
        self.assertEqual(client.run_transaction(unit), "ok")
        self.assertEqual(
            fake.query("SELECT value FROM meta WHERE key='u'"),
            [("1",)])
        self.assertEqual(
            fake.query("SELECT cursor FROM topics WHERE old_root=600"),
            [(5,)])

    def test_begin_drop_retries_establishment_not_body(self):
        fake = DroppingPipeline()
        client, _ledger = self.migrated(fake)
        fake.drop_on = "BEGIN IMMEDIATE"  # BEGIN lands, response lost
        calls = []

        def unit(s):
            calls.append(1)
            s.execute("INSERT INTO meta(key, value) VALUES ('u', '1') "
                      "ON CONFLICT(key) DO UPDATE SET value='1'")
            return "ok"
        self.assertEqual(client.run_transaction(unit), "ok")
        self.assertEqual(len(calls), 1)  # body ran once

    def test_stream_not_found_mid_txn_retries_whole_unit(self):
        fake = DroppingPipeline()
        client, _ledger = self.migrated(fake)
        fake.kill_stream_on = "INSERT INTO meta"
        calls = []

        def unit(s):
            calls.append(1)
            s.execute("INSERT INTO meta(key, value) VALUES ('u', '1') "
                      "ON CONFLICT(key) DO UPDATE SET value='1'")
            return "ok"
        self.assertEqual(client.run_transaction(unit), "ok")
        self.assertGreaterEqual(len(calls), 2)  # whole unit re-ran
        self.assertEqual(
            fake.query("SELECT COUNT(*) FROM meta WHERE key='u'"),
            [(1,)])

    def test_bulk_under_20pct_drops_exactly_once(self):
        fake = DroppingPipeline(drop_rate=0.2, seed=1234)
        _client, ledger = self.migrated(fake)
        claim = ledger.claim(600, "w1", 3600, 60, now=1000.0)
        self.assertIsNotNone(claim)
        items = [{"msg": msg(600, 100 + i), "new_msg_id": 9000 + i,
                  "cursor": 100 + i} for i in range(65)]
        ledger.bulk_apply(claim, items, now=1001.0)
        self.assertGreater(fake.drops, 0)
        self.assertEqual(
            fake.query("SELECT COUNT(*) FROM uploads "
                       "WHERE topic_root=600 AND status='done'"),
            [(65,)])
        self.assertEqual(
            fake.query("SELECT cursor FROM topics WHERE old_root=600"),
            [(164,)])
        replay = ledger.bulk_apply(claim, items, now=1002.0)
        self.assertEqual((replay["settled"], replay["duplicates"]),
                         (0, 65))
        self.assertEqual(
            fake.query("SELECT COUNT(*) FROM uploads "
                       "WHERE topic_root=600"), [(65,)])


class CasReconcileTest(unittest.TestCase):
    def migrated(self, fake):
        fake.seed()
        client = make_client(fake)
        apply_migration(client, approve_collapse=True,
                        approve_shared_new=True, epoch="e1", now=1000.0)
        return TursoLedger(client)

    def test_claim_ambiguous_drop_reconciles_by_reread(self):
        fake = DroppingPipeline()
        ledger = self.migrated(fake)
        fake.drop_on = "SET claimed_by"  # claim lands, response lost
        claim = ledger.claim(100, "w1", 3600, 60, now=1000.0)
        self.assertIsNotNone(claim)
        self.assertEqual(claim.fencing_token, 1)
        self.assertEqual(claim.lease_expires_at, 4600.0)
        # A rival still cannot claim; our token is the live one.
        self.assertIsNone(ledger.claim(100, "w2", 3600, 60, now=1001.0))
        self.assertTrue(ledger.heartbeat(claim, 3600, now=1002.0))

    def test_dispatch_ambiguous_drop_reconciles_by_reread(self):
        fake = DroppingPipeline()
        ledger = self.migrated(fake)
        fake.drop_on = "SET holder"  # acquire lands, response lost
        tok = ledger.acquire_dispatch("cron", 600, now=1000.0)
        self.assertIsNotNone(tok)
        self.assertTrue(ledger.assert_dispatch("cron", tok, now=1001.0))
        self.assertIsNone(ledger.acquire_dispatch("panel", 600,
                                                  now=1001.0))

    def test_set_dest_mapping_ambiguous_drop_reconciles(self):
        fake = DroppingPipeline()
        ledger = self.migrated(fake)
        fake.anchor.execute(
            "INSERT INTO topics(old_root, title, closed, skip, "
            "allow_override, cursor, top_msg) "
            "VALUES (700, 'New', 1, 0, 0, 0, 5)")
        fake.drop_on = "SET new_topic_id"
        self.assertTrue(ledger.set_dest_mapping(700, 9007, "New"))
        self.assertEqual(ledger.topic(700)["dest_topic_id"], 9007)

    def test_claim_and_bulk_under_20pct_drops(self):
        fake = DroppingPipeline(drop_rate=0.2, seed=99)
        ledger = self.migrated(fake)
        claim = ledger.claim(100, "w1", 3600, 60, now=1000.0)
        self.assertIsNotNone(claim)
        row = ledger.begin_intent(claim, msg(100, 10), now=1001.0)
        self.assertEqual(row["status"], "intent")
        self.assertTrue(ledger.confirm(claim, msg(100, 10), 8001,
                                       now=1002.0))
        self.assertEqual(ledger.upload(100, 10)["new_msg_id"], 8001)


if __name__ == "__main__":
    unittest.main()
