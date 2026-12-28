"""Ledger: intent-first, unique identity, fencing, atomic cursor+rows.

SQLite here is the reference implementation and the local checkpoint store.
The same statements map onto Turso/libSQL (see gori_deploy/turso_ledger.py) provided the
adapter runs them in ONE real transaction -- the old pipeline `batch()` did
not, which is a root cause this design removes.

Invariants enforced by schema + transactions, not by caller discipline:
  * UNIQUE(topic_root, old_msg_id) and UNIQUE(idempotency_key): one settled
    row per source message, ever. In-batch and concurrent duplicates collapse.
  * Intent row is written BEFORE any Telegram send (ledger-first). A crash
    after send therefore leaves a findable intent to reconcile, not an orphan.
  * Every write carries the claim's fencing token and is checked inside the
    same transaction as the write. A zombie shard cannot heartbeat, bulk,
    release, or quarantine over a newer owner.
  * Cursor only moves forward: cursor = MAX(cursor, max over ALL items),
    including already-seen items in a retried bulk (old panel bug rewound it).
  * Release requires a confirmed flush; unconfirmed => quarantine, not release.
"""
from __future__ import annotations

import json
import math
import sqlite3
import time
from typing import Iterable, Optional

from .topic_policy import START_ROOTS, is_hard_skip, sqlite_allowed_sql
from .models import (Claim, FencingError, HeadOfLineError, LeaseLost,
                     SlotClaim,
                     SourceMessage)

SCHEMA = """
CREATE TABLE IF NOT EXISTS topics (
  topic_root INTEGER PRIMARY KEY,
  title TEXT NOT NULL DEFAULT '',
  dest_topic_id INTEGER UNIQUE,
  dest_title TEXT NOT NULL DEFAULT '',
  closed INTEGER NOT NULL DEFAULT 0,
  allowed INTEGER NOT NULL DEFAULT 0,
  skip INTEGER NOT NULL DEFAULT 1,
  allow_override INTEGER,
  cursor INTEGER NOT NULL DEFAULT 0,
  top_msg INTEGER,
  status TEXT NOT NULL DEFAULT 'open',
  claimed_by TEXT,
  fencing_token INTEGER NOT NULL DEFAULT 0,
  lease_expires_at REAL
);
CREATE TABLE IF NOT EXISTS uploads (
  topic_root INTEGER NOT NULL,
  old_msg_id INTEGER NOT NULL,
  idempotency_key TEXT NOT NULL UNIQUE,
  fingerprint TEXT NOT NULL DEFAULT '',
  status TEXT NOT NULL DEFAULT 'intent',
  new_msg_id INTEGER,
  placeholder INTEGER NOT NULL DEFAULT 0,
  attempts INTEGER NOT NULL DEFAULT 0,
  worker_id TEXT,
  fencing_token INTEGER NOT NULL DEFAULT 0,
  file_name TEXT NOT NULL DEFAULT '',
  size INTEGER NOT NULL DEFAULT 0,
  caption TEXT NOT NULL DEFAULT '',
  kind TEXT NOT NULL DEFAULT '',
  media_kind TEXT NOT NULL DEFAULT '',
  updated_at REAL NOT NULL DEFAULT 0,
  slot_batch_id TEXT,
  slot_shard INTEGER,
  slot_created_at REAL,
  PRIMARY KEY (topic_root, old_msg_id)
);
CREATE TABLE IF NOT EXISTS slot_batches (
  batch_id TEXT PRIMARY KEY,
  topic_root INTEGER NOT NULL,
  first_old_msg_id INTEGER NOT NULL,
  last_old_msg_id INTEGER NOT NULL,
  shard_count INTEGER NOT NULL,
  state TEXT NOT NULL DEFAULT 'reserved',
  created_at REAL NOT NULL DEFAULT 0,
  updated_at REAL NOT NULL DEFAULT 0
);
CREATE TABLE IF NOT EXISTS slot_claims (
  batch_id TEXT NOT NULL,
  shard INTEGER NOT NULL,
  worker_id TEXT,
  fencing_token INTEGER NOT NULL DEFAULT 0,
  lease_expires_at REAL,
  PRIMARY KEY (batch_id, shard)
);
CREATE INDEX IF NOT EXISTS uploads_fp ON uploads(topic_root, fingerprint);
-- Optimization indexes (docs/OPTIMIZATION.md): covering, so the hot
-- per-topic reads never touch the table (captions) or scan settled rows.
-- known_new_ids / verify exclusion set:
CREATE INDEX IF NOT EXISTS uploads_known_new
  ON uploads(topic_root, new_msg_id) WHERE new_msg_id IS NOT NULL;
-- checkpoint pending + first-unsettled status probes:
CREATE INDEX IF NOT EXISTS uploads_topic_status
  ON uploads(topic_root, status, old_msg_id);
-- site dedupe window (partition/order) + repair suffix scans:
CREATE INDEX IF NOT EXISTS uploads_site
  ON uploads(topic_root, old_msg_id, status, new_msg_id);
CREATE TABLE IF NOT EXISTS topic_create_intents (
  topic_root INTEGER PRIMARY KEY,
  random_id INTEGER NOT NULL,
  title TEXT NOT NULL,
  state TEXT NOT NULL DEFAULT 'intent',
  dest_topic_id INTEGER
);
CREATE TABLE IF NOT EXISTS repairs (
  repair_id TEXT PRIMARY KEY,
  topic_root INTEGER NOT NULL,
  hole_old_msg_id INTEGER NOT NULL,
  state TEXT NOT NULL DEFAULT 'planned',
  delete_new_ids TEXT NOT NULL DEFAULT '[]',
  planned_old_ids TEXT NOT NULL DEFAULT '[]',
  created_at REAL NOT NULL DEFAULT 0
);
CREATE TABLE IF NOT EXISTS meta (key TEXT PRIMARY KEY, value TEXT NOT NULL);
CREATE TABLE IF NOT EXISTS dispatch_lock (
  id INTEGER PRIMARY KEY CHECK (id = 1),
  holder TEXT,
  fencing_token INTEGER NOT NULL DEFAULT 0,
  expires_at REAL NOT NULL DEFAULT 0,
  last_dispatch INTEGER,
  last_shards TEXT,
  last_results TEXT
);
INSERT OR IGNORE INTO dispatch_lock(id) VALUES (1);
CREATE TABLE IF NOT EXISTS source_manifest (
  topic_root INTEGER NOT NULL,
  old_msg_id INTEGER NOT NULL,
  fingerprint TEXT NOT NULL DEFAULT '',
  kind TEXT NOT NULL DEFAULT 'media',
  media_kind TEXT NOT NULL DEFAULT '',
  PRIMARY KEY (topic_root, old_msg_id)
);
"""

SETTLED = ("done", "dead", "skipped")  # legacy 'skipped' rows read as settled
WRITABLE_SETTLED = ("done", "dead")  # new writes never CREATE skipped (hole seal)
INT64_MAX = (1 << 63) - 1


def _pos_int(name, v):
    if isinstance(v, bool) or not isinstance(v, int) or v <= 0 or v > INT64_MAX:
        raise ValueError(f"{name} must be a positive int64, got {v!r}")
    return v


def _finite(name, v):
    if (isinstance(v, bool) or not isinstance(v, (int, float))
            or not math.isfinite(v)):
        raise ValueError(f"{name} must be a finite number, got {v!r}")
    return float(v)

# Batch sizing (docs/OPTIMIZATION.md). Panel bulk cap is 500 items
# (panel.validate_bulk_payload); ledger writes chunk executemany at the
# same bound so one logical bulk stays one transaction with bounded
# statement/parameter counts on Turso (100-row multi-VALUES upserts
# there: 100 x 9 params = 900 < 999; verify live before deploy).
BULK_MAX_ITEMS = 500
MANIFEST_CHUNK = 500
DELETE_CHUNK = 500


class Ledger:
    def __init__(self, path: str = ":memory:"):
        self.db = sqlite3.connect(path, isolation_level=None, timeout=30)
        self.db.row_factory = sqlite3.Row
        self.db.execute("PRAGMA journal_mode=WAL")
        self.db.execute("PRAGMA synchronous=FULL")
        self.db.execute("PRAGMA busy_timeout=30000")
        self.db.execute("PRAGMA foreign_keys=ON")
        self.db.executescript(SCHEMA)
        # Additive migration for pre-existing checkpoint DBs (park state).
        for table, col, ddl in (
                ("topics", "skip", "INTEGER NOT NULL DEFAULT 1"),
                ("topics", "allow_override", "INTEGER"),
                ("topics", "park_old_msg_id", "INTEGER"),
                ("topics", "park_reason", "TEXT NOT NULL DEFAULT ''"),
                ("topics", "retry_after", "REAL"),
                ("topics", "park_count", "INTEGER NOT NULL DEFAULT 0"),
                ("uploads", "park_reason", "TEXT NOT NULL DEFAULT ''"),
                ("uploads", "retry_after", "REAL"),
                ("uploads", "media_kind", "TEXT NOT NULL DEFAULT ''"),
                ("uploads", "slot_batch_id", "TEXT"),
                ("uploads", "slot_shard", "INTEGER"),
                ("uploads", "slot_created_at", "REAL"),
                ("uploads", "kind", "TEXT NOT NULL DEFAULT ''"),
                # Worker dispatch state (panel.js/cron.js); a
                # pre-existing dispatch_lock gains these in place.
                ("dispatch_lock", "last_dispatch", "INTEGER"),
                ("dispatch_lock", "last_shards", "TEXT"),
                ("dispatch_lock", "last_results", "TEXT")):
            cols = {r[1] for r in self.db.execute(f"PRAGMA table_info({table})")}
            if col not in cols:
                self.db.execute(f"ALTER TABLE {table} ADD COLUMN {col} {ddl}")
        # One dest copy, one source row (sweep2 F4) at schema level.
        # A legacy checkpoint already containing duplicate new_msg_id
        # rows must still OPEN (bulk checks below refuse new dupes);
        # index creation then fails soft and is reported, not hidden.
        try:
            self.db.execute(
                "CREATE UNIQUE INDEX IF NOT EXISTS uploads_new_uq "
                "ON uploads(topic_root, new_msg_id) "
                "WHERE new_msg_id IS NOT NULL AND new_msg_id > 0")
            self.dest_unique_index_ok = True
        except sqlite3.IntegrityError:
            self.dest_unique_index_ok = False

    # -- topics / mapping -------------------------------------------------
    def upsert_topic(self, topic_root, title, closed, allowed, top_msg=None):
        """Closed-topic allowlist is data, checked at claim AND at send time.
        Renamed topics are handled by dest_title/dest_topic_id mapping rows,
        never by title matching at copy time."""
        _pos_int("topic_root", topic_root)
        if not isinstance(title, str):
            raise ValueError("title must be str")
        for name, v in (("closed", closed), ("allowed", allowed)):
            if v not in (True, False, 0, 1):
                raise ValueError(f"{name} must be bool/0/1, got {v!r}")
        if top_msg is not None:
            _pos_int("top_msg", top_msg)
        self.db.execute(
            """INSERT INTO topics(topic_root,title,closed,allowed,skip,top_msg)
               VALUES (?,?,?,?,?,?)
               ON CONFLICT(topic_root) DO UPDATE SET title=excluded.title,
                 closed=excluded.closed, allowed=excluded.allowed,
                 skip=excluded.skip,
                 top_msg=MAX(COALESCE(topics.top_msg,0), COALESCE(excluded.top_msg,0))""",
            (topic_root, title, int(closed), int(allowed),
             0 if allowed else 1, top_msg))

    def set_dest_mapping(self, topic_root, dest_topic_id, dest_title="") -> bool:
        """Conditional save: first writer wins; a loser re-reads the winner
        instead of overwriting (old unfenced /api/update overwrote freely)."""
        _pos_int("topic_root", topic_root)
        _pos_int("dest_topic_id", dest_topic_id)
        if not isinstance(dest_title, str):
            raise ValueError("dest_title must be str")
        try:
            cur = self.db.execute(
                """UPDATE topics SET dest_topic_id=?, dest_title=?
                   WHERE topic_root=? AND dest_topic_id IS NULL""",
                (dest_topic_id, dest_title, topic_root))
        except sqlite3.IntegrityError:
            return False  # dest already mapped to another source topic (split)
        return cur.rowcount == 1

    def topic(self, topic_root) -> Optional[dict]:
        r = self.db.execute("SELECT * FROM topics WHERE topic_root=?",
                            (topic_root,)).fetchone()
        if not r:
            return None
        t = dict(r)
        # allowed is computed (topic_policy), never trusted stored:
        # hard-skip excluded, skip=0, closed OR allow_override=1 OR
        # start-listed. Mirrors TursoLedger._TOPIC_COLS.
        t["allowed"] = int(
            not is_hard_skip(topic_root) and not t.get("skip")
            and (t.get("closed") or t.get("allow_override") == 1
                 or topic_root in START_ROOTS))
        return t

    # -- DB epoch (split-brain guard, audit #18) ---------------------------
    def set_epoch(self, epoch):
        self.db.execute("INSERT INTO meta(key,value) VALUES('epoch',?) "
                        "ON CONFLICT(key) DO UPDATE SET value=excluded.value",
                        (str(epoch),))

    def assert_epoch(self, expected):
        r = self.db.execute("SELECT value FROM meta WHERE key='epoch'").fetchone()
        if r is None or r[0] != str(expected):
            raise FencingError(
                f"DB epoch mismatch: ledger={r[0] if r else None!r} "
                f"expected={expected!r}; refusing (split-brain guard)")

    def set_allowed(self, topic_root, allowed):
        """setallow/setskip must NOT clear a live claim (audit #12: clearing
        let a second shard claim mid-copy). Disallow takes effect at the
        engine's per-message check; the holder stops, nobody else starts."""
        _pos_int("topic_root", topic_root)
        if allowed not in (True, False, 0, 1):
            raise ValueError(f"allowed must be bool/0/1, got {allowed!r}")
        self.db.execute(
            "UPDATE topics SET allowed=?, skip=? WHERE topic_root=?",
            (int(bool(allowed)), 0 if allowed else 1, topic_root))

    # -- claim / lease / fencing ------------------------------------------
    def claim(self, topic_root, worker_id, lease_seconds, budget_seconds,
              now=None, slot_recovery=False) -> Optional[Claim]:
        """slot_recovery=True is the explicit append-wave bypass
        (gate GORI_SLOT_RECOVERY_BYPASS, default 0 until audit):
        claim succeeds past CREATED dummies only when
        slots.slot_recovery_refusal validates the settled+slot
        prefix shape; the returned Claim carries the flag so engine
        + bulk_apply allow exactly those dummy holes. Any other
        slot shape returns None exactly like a normal claim."""
        if not isinstance(slot_recovery, bool):
            raise ValueError("slot_recovery must be bool")
        _pos_int("topic_root", topic_root)
        if not isinstance(worker_id, str) or not worker_id:
            raise ValueError("worker_id must be a non-empty str")
        lease_seconds = _finite("lease_seconds", lease_seconds)
        budget_seconds = _finite("budget_seconds", budget_seconds)
        if lease_seconds <= 0 or budget_seconds < 0:
            raise ValueError("lease must be > 0 and budget >= 0 "
                             "(NaN/inf/negative lease = zombie forever)")
        if budget_seconds >= lease_seconds:
            raise ValueError(
                f"budget {budget_seconds}s must be < lease {lease_seconds}s "
                "(old system: 48min budget > 40min lease, by design broken)")
        now = time.time() if now is None else _finite("now", now)
        t = self.topic(topic_root)
        if not t or not t["allowed"] or not t.get("dest_topic_id"):
            return None  # policy-allowed + dest-mapped only;
            # hard-skip/open-unlisted/held/unmapped never claimable
        slot_rows = [dict(r) for r in self.db.execute(
            "SELECT old_msg_id, status, new_msg_id FROM uploads "
            "WHERE topic_root=? AND status IN ('slot','slot_reserved') "
            "ORDER BY old_msg_id", (topic_root,))]
        recovery = False
        if slot_rows:
            if not slot_recovery:
                return None  # slot batch active: normal wave must
                # not race it (status quo)
            from .slots import slot_recovery_refusal
            last_slot = max(r["old_msg_id"] for r in slot_rows)
            prefix_holes = [r[0] for r in self.db.execute(
                "SELECT m.old_msg_id FROM source_manifest m "
                "LEFT JOIN uploads u ON u.topic_root=m.topic_root "
                "AND u.old_msg_id=m.old_msg_id "
                "WHERE m.topic_root=? AND m.old_msg_id<=? "
                "AND (u.status IS NULL OR u.status NOT IN "
                "('done','dead','skipped')) "
                "AND NOT (u.status='slot' AND u.new_msg_id>0) "
                "ORDER BY m.old_msg_id LIMIT 6",
                (topic_root, last_slot))]
            # Uploads-side prefix holes too (manifest may lag):
            # a normal pending row at/below the last dummy is a hole
            # even if the manifest never registered it.
            prefix_holes += [r[0] for r in self.db.execute(
                "SELECT old_msg_id FROM uploads WHERE topic_root=? "
                "AND old_msg_id<=? AND status IN ('intent',"
                "'sent_unverified','parked','pending','failed') "
                "ORDER BY old_msg_id LIMIT 6",
                (topic_root, last_slot))]
            pending = self.db.execute(
                "SELECT MIN(old_msg_id) FROM uploads WHERE "
                "topic_root=? AND status IN ('intent',"
                "'sent_unverified','parked','pending','failed')",
                (topic_root,)).fetchone()[0]
            live_lease = bool(self.db.execute(
                "SELECT 1 FROM slot_claims sc JOIN slot_batches sb "
                "ON sb.batch_id=sc.batch_id WHERE sb.topic_root=? "
                "AND sc.worker_id IS NOT NULL "
                "AND sc.lease_expires_at>? LIMIT 1",
                (topic_root, now)).fetchone())
            refusal = slot_recovery_refusal(
                slot_rows, t["cursor"], sorted(set(prefix_holes)),
                pending, live_lease)
            if refusal:
                return None
            recovery = True
        if t["status"] == "quarantined":
            return None
        cur = self.db.execute(
            "UPDATE topics SET claimed_by=?, "
            "fencing_token=fencing_token+1, lease_expires_at=?, "
            "status='claimed' WHERE topic_root=? AND "
            + sqlite_allowed_sql()
            + " AND dest_topic_id IS NOT NULL "
            "AND status!='quarantined' "
            "AND (lease_expires_at IS NULL OR lease_expires_at<=?)",
            (worker_id, now + lease_seconds, topic_root, now))
        if cur.rowcount != 1:
            return None
        t = self.topic(topic_root)
        return Claim(topic_root, worker_id, t["fencing_token"],
                     t["lease_expires_at"], slot_recovery=recovery)

    def heartbeat(self, claim: Claim, lease_seconds, now=None) -> bool:
        """Renew only if still owner AND lease not yet expired. An expired
        owner cannot resurrect its lease (old heartbeat had no expiry check),
        and a zombie with an old token cannot renew over the new owner."""
        lease_seconds = _finite("lease_seconds", lease_seconds)
        if lease_seconds <= 0:
            raise ValueError("lease_seconds must be > 0")
        now = time.time() if now is None else _finite("now", now)
        cur = self.db.execute(
            """UPDATE topics SET lease_expires_at=?
               WHERE topic_root=? AND claimed_by=? AND fencing_token=?
                 AND lease_expires_at>?""",
            (now + lease_seconds, claim.topic_root, claim.worker_id,
             claim.fencing_token, now))
        return cur.rowcount == 1

    def _assert_fencing(self, claim: Claim, now: float):
        t = self.topic(claim.topic_root)
        if (not t or t["claimed_by"] != claim.worker_id
                or t["fencing_token"] != claim.fencing_token
                or not t["lease_expires_at"] or t["lease_expires_at"] <= now):
            raise FencingError(
                f"stale claim topic={claim.topic_root} worker={claim.worker_id} "
                f"token={claim.fencing_token}")
        return t  # callers reuse cursor/top_msg; no second topic() read

    def release(self, claim: Claim, flush_confirmed: bool, now=None) -> bool:
        """Release ONLY on confirmed flush. Unconfirmed bulk => quarantine the
        topic and alarm; never hand an unledgered stretch to the next shard
        (old finally-block released unconditionally)."""
        now = time.time() if now is None else _finite("now", now)
        if not flush_confirmed:
            # Only a live owner may quarantine: an expired zombie must not
            # block reclaim by quarantining after its lease died.
            self.db.execute(
                """UPDATE topics SET status='quarantined'
                   WHERE topic_root=? AND claimed_by=? AND fencing_token=?
                     AND lease_expires_at>?""",
                (claim.topic_root, claim.worker_id, claim.fencing_token, now))
            return False
        cur = self.db.execute(
            """UPDATE topics SET claimed_by=NULL, lease_expires_at=NULL, status='open'
               WHERE topic_root=? AND claimed_by=? AND fencing_token=?""",
            (claim.topic_root, claim.worker_id, claim.fencing_token))
        return cur.rowcount == 1

    def unquarantine(self, topic_root):
        """Manual, after reconciliation. Never automatic."""
        self.db.execute(
            "UPDATE topics SET status='open', claimed_by=NULL, lease_expires_at=NULL "
            "WHERE topic_root=? AND status='quarantined'", (topic_root,))

    # -- intent / confirm ---------------------------------------------------
    def begin_intent(self, claim: Claim, msg: SourceMessage, now=None) -> dict:
        """Ledger-first: intent row exists before any send is attempted."""
        self._check_msg_topic(claim, msg)
        now = time.time() if now is None else _finite("now", now)
        self.db.execute("BEGIN IMMEDIATE")
        try:
            self._assert_fencing(claim, now)
            # One upsert: insert intent, or re-adopt a prior unsettled
            # intent under the current fencing token. A settled row
            # matches neither branch (WHERE false) and RETURNING yields
            # nothing; only then re-read it. Was insert+update+re-read.
            row = self.db.execute(
                """INSERT INTO uploads
                   (topic_root,old_msg_id,idempotency_key,fingerprint,status,
                    worker_id,fencing_token,file_name,size,caption,updated_at,
                    media_kind)
                   VALUES (?,?,?,?, 'intent', ?,?,?,?,?,?,?)
                   ON CONFLICT(topic_root, old_msg_id) DO UPDATE SET
                     worker_id=excluded.worker_id,
                     fencing_token=excluded.fencing_token,
                     updated_at=excluded.updated_at
                   WHERE uploads.status IN ('intent','sent_unverified','parked')
                   RETURNING *""",
                (msg.topic_root, msg.old_msg_id, msg.idempotency_key,
                 msg.fingerprint, claim.worker_id, claim.fencing_token,
                 msg.file_name, msg.size, msg.caption, now,
                 getattr(msg, "media_kind", ""))).fetchone()
            # Fingerprint conflict: same old_msg_id, different content
            # (edited/renamed under a known id) must park, never settle
            # new content onto the old row. Checked inside the txn so
            # the re-adopt update rolls back too.
            check = dict(row) if row is not None else self.upload(
                msg.topic_root, msg.old_msg_id)
            if check is not None and check["status"] in (
                    "slot", "slot_reserved"):
                raise HeadOfLineError(
                    f"old_msg_id={msg.old_msg_id} is in a placeholder "
                    "slot batch; normal send refused")
            if check is not None and check["fingerprint"] not in ("", msg.fingerprint):
                raise HeadOfLineError(
                    f"intent conflict old_msg_id={msg.old_msg_id}: ledger "
                    "fingerprint differs from source; park")
            self.db.execute("COMMIT")
        except Exception:
            self.db.execute("ROLLBACK")
            raise
        if row is not None:
            return dict(row)
        return self.upload(msg.topic_root, msg.old_msg_id)

    def upload(self, topic_root, old_msg_id) -> Optional[dict]:
        r = self.db.execute(
            "SELECT * FROM uploads WHERE topic_root=? AND old_msg_id=?",
            (topic_root, old_msg_id)).fetchone()
        return dict(r) if r else None

    def known_new_ids(self, topic_root) -> set:
        return {r[0] for r in self.db.execute(
            "SELECT new_msg_id FROM uploads WHERE topic_root=? AND new_msg_id IS NOT NULL",
            (topic_root,))}

    @staticmethod
    def _check_msg_topic(claim, msg):
        if not isinstance(msg, SourceMessage):
            raise ValueError("msg must be a SourceMessage")
        if msg.topic_root != claim.topic_root:
            raise ValueError("cross-topic write (IDOR): msg topic != claim topic")

    def mark_sent_unverified(self, claim, msg, now=None):
        self._check_msg_topic(claim, msg)
        now = time.time() if now is None else _finite("now", now)
        self.db.execute("BEGIN IMMEDIATE")
        try:
            self._assert_fencing(claim, now)
            self.db.execute(
                """UPDATE uploads SET status='sent_unverified', attempts=attempts+1,
                     updated_at=? WHERE topic_root=? AND old_msg_id=?
                     AND status NOT IN ('done','dead','skipped','slot','slot_reserved')""",
                (now, msg.topic_root, msg.old_msg_id))
            self.db.execute("COMMIT")
        except Exception:
            self.db.execute("ROLLBACK")
            raise

    def note_attempt(self, claim, msg, now=None):
        # Fenced: a zombie must not burn the new owner's attempt budget.
        self._check_msg_topic(claim, msg)
        now = time.time() if now is None else _finite("now", now)
        self.db.execute("BEGIN IMMEDIATE")
        try:
            self._assert_fencing(claim, now)
            self.db.execute(
                "UPDATE uploads SET attempts=attempts+1, updated_at=? "
                "WHERE topic_root=? AND old_msg_id=?",
                (now, msg.topic_root, msg.old_msg_id))
            self.db.execute("COMMIT")
        except Exception:
            self.db.execute("ROLLBACK"); raise

    def park(self, claim, msg, now=None, reason="", retry_after=None):
        """Park-don't-skip: cursor does NOT advance, topic stays pending
        with reason + retry_after (backoff gate for the scheduler; other
        topics keep moving). Fenced. Settling the head clears the park."""
        self._check_msg_topic(claim, msg)
        if retry_after is not None:
            retry_after = _finite("retry_after", retry_after)
        now = time.time() if now is None else _finite("now", now)
        self.db.execute("BEGIN IMMEDIATE")
        try:
            self._assert_fencing(claim, now)
            self.db.execute(
                "UPDATE uploads SET status='parked', park_reason=?, "
                "retry_after=?, updated_at=? "
                "WHERE topic_root=? AND old_msg_id=? AND status NOT IN ('done','dead','skipped','slot','slot_reserved')",
                (str(reason)[:500], retry_after, now,
                 msg.topic_root, msg.old_msg_id))
            self.db.execute(
                "UPDATE topics SET park_old_msg_id=?, park_reason=?, "
                "retry_after=?, park_count=park_count+1 WHERE topic_root=?",
                (msg.old_msg_id, str(reason)[:500], retry_after,
                 claim.topic_root))
            self.db.execute("COMMIT")
        except Exception:
            self.db.execute("ROLLBACK"); raise

    def clear_park(self, topic_root):
        """Human/scheduler resume: drop the backoff gate (attempts and
        parked status stay; the head is re-verified before any re-send)."""
        _pos_int("topic_root", topic_root)
        self.db.execute(
            "UPDATE topics SET retry_after=NULL WHERE topic_root=?",
            (topic_root,))

    def reset_attempts(self, topic_root, old_msg_id):
        """Human reset after fixing a poison file / loop-breaker park.
        Never automatic: the timer must not resurrect a loop."""
        _pos_int("topic_root", topic_root); _pos_int("old_msg_id", old_msg_id)
        self.db.execute(
            "UPDATE uploads SET attempts=0, status='intent', park_reason='', "
            "retry_after=NULL WHERE topic_root=? AND old_msg_id=? "
            "AND status NOT IN ('done','dead','skipped','slot','slot_reserved')",
            (topic_root, old_msg_id))
        self.clear_park(topic_root)

    # -- source manifest: the strict head-of-line sequence ----------------
    def register_manifest(self, claim, messages, now=None):
        """Record the topic's source sequence (fenced, idempotent).
        Once a manifest exists, bulk_apply refuses to settle any message
        while an earlier manifest message is unsettled, and the cursor
        is the settled PREFIX of the manifest -- it can never jump a
        hole, whatever the caller passes. A changed fingerprint for a
        known old_msg_id is a conflict: raise, never silently re-point."""
        now = time.time() if now is None else _finite("now", now)
        messages = list(messages)
        for m in messages:
            self._check_msg_topic(claim, m)
        self.db.execute("BEGIN IMMEDIATE")
        try:
            t = self._assert_fencing(claim, now)
            # Batched (was SELECT+INSERT per message = 2N queries/wave,
            # 66,967 for a 33,482-file topic): one read of the existing
            # manifest, conflict check in memory, executemany only the
            # NEW rows, chunked. Steady-state wave = 1 read query.
            existing = {r[0]: r[1] for r in self.db.execute(
                "SELECT old_msg_id, fingerprint FROM source_manifest "
                "WHERE topic_root=?", (claim.topic_root,))}
            new_rows, fill_rows = [], []
            for m in messages:
                fp = existing.get(m.old_msg_id)
                if fp is None:
                    new_rows.append((m.topic_root, m.old_msg_id,
                                     m.fingerprint, m.kind,
                                     getattr(m, "media_kind", "")))
                    existing[m.old_msg_id] = m.fingerprint
                elif fp == "":
                    # Expected-id row registered before fetch (B2 seam:
                    # register_expected_ids). Fingerprint was unknown,
                    # not conflicting: fill it in now that the real
                    # message is in hand. A placeholder fingerprint
                    # here would poison every later real registration.
                    fill_rows.append((m.fingerprint, m.kind,
                                      getattr(m, "media_kind", ""),
                                      m.topic_root, m.old_msg_id))
                    existing[m.old_msg_id] = m.fingerprint
                elif fp != m.fingerprint:
                    raise HeadOfLineError(
                        f"manifest conflict old_msg_id={m.old_msg_id}: "
                        "source content changed under a known id; park")
            for i in range(0, len(new_rows), MANIFEST_CHUNK):
                self.db.executemany(
                    "INSERT OR IGNORE INTO source_manifest"
                    "(topic_root,old_msg_id,fingerprint,kind,media_kind) "
                    "VALUES (?,?,?,?,?)",
                    new_rows[i:i + MANIFEST_CHUNK])
            for i in range(0, len(fill_rows), MANIFEST_CHUNK):
                self.db.executemany(
                    "UPDATE source_manifest SET fingerprint=?, kind=?, "
                    "media_kind=? WHERE topic_root=? AND old_msg_id=? "
                    "AND fingerprint=''",
                    fill_rows[i:i + MANIFEST_CHUNK])
            if new_rows and min(r[1] for r in new_rows) <= t["cursor"]:
                # New manifest ids under the cursor (e.g. cursor advanced
                # by a pre-manifest bulk): cursor must again be the
                # settled prefix, never sealing these unsettled ids.
                self._clamp_cursor_to_prefix(claim.topic_root)
            self.db.execute("COMMIT")
        except Exception:
            self.db.execute("ROLLBACK"); raise
        return len(new_rows)

    def _clamp_cursor_to_prefix(self, topic_root):
        """cursor := min(cursor, settled manifest prefix). Caller holds
        the transaction. One O(topic) probe, only when ids land under
        the cursor or on explicit legacy repair -- never per file."""
        head = self.first_unsettled(topic_root)
        if head is None:
            prefix = self.db.execute(
                "SELECT COALESCE(MAX(old_msg_id),0) FROM source_manifest "
                "WHERE topic_root=?", (topic_root,)).fetchone()[0]
        else:
            prefix = self.db.execute(
                "SELECT COALESCE(MAX(old_msg_id),0) FROM source_manifest "
                "WHERE topic_root=? AND old_msg_id<?",
                (topic_root, head)).fetchone()[0]
        if head is not None:
            settled = self.db.execute(
                "SELECT COALESCE(MAX(old_msg_id),0) FROM uploads "
                "WHERE topic_root=? AND old_msg_id<? "
                "AND status IN ('done','dead','skipped')",
                (topic_root, head)).fetchone()[0]
            prefix = max(prefix, settled)
        self.db.execute(
            "UPDATE topics SET cursor=MIN(cursor, ?) WHERE topic_root=?",
            (prefix, topic_root))
        return prefix

    def repair_cursor_prefix(self, topic_root):
        """One-time legacy-checkpoint repair: if a pre-fix cursor jumped
        an unsettled manifest hole, pull it back to the settled prefix
        so bounded hole probes are sound. Idempotent; returns prefix."""
        self.db.execute("BEGIN IMMEDIATE")
        try:
            prefix = self._clamp_cursor_to_prefix(topic_root)
            self.db.execute("COMMIT")
            return prefix
        except Exception:
            self.db.execute("ROLLBACK"); raise

    def register_expected_ids(self, claim, old_msg_ids, now=None):
        """B2 seam: register pending ids in the manifest BEFORE fetch.

        The manifest must be built from the ledger's pending ids, not
        from whatever the fetch happened to return: a fetch that omits
        an absent/wrong-topic id otherwise erases the hole and the
        cursor jumps it (middle-skip). Rows land with fingerprint=''
        (unknown, fillable by register_manifest once fetched); the
        head-of-line probes treat them as unsettled immediately, so
        completeness and bulk_apply see the hole even if the message
        never arrives. Fenced, idempotent, schema-free."""
        now = time.time() if now is None else _finite("now", now)
        ids = sorted({_pos_int("old_msg_id", i) for i in old_msg_ids})
        self.db.execute("BEGIN IMMEDIATE")
        try:
            t = self._assert_fencing(claim, now)
            before = self.db.execute(
                "SELECT COUNT(*) FROM source_manifest WHERE topic_root=?",
                (claim.topic_root,)).fetchone()[0]
            for i in range(0, len(ids), MANIFEST_CHUNK):
                self.db.executemany(
                    "INSERT OR IGNORE INTO source_manifest"
                    "(topic_root,old_msg_id,fingerprint,kind,media_kind) "
                    "VALUES (?,?,'','media','')",
                    [(claim.topic_root, x) for x in ids[i:i + MANIFEST_CHUNK]])
            after = self.db.execute(
                "SELECT COUNT(*) FROM source_manifest WHERE topic_root=?",
                (claim.topic_root,)).fetchone()[0]
            if ids and ids[0] <= t["cursor"]:
                self._clamp_cursor_to_prefix(claim.topic_root)
            self.db.execute("COMMIT")
        except Exception:
            self.db.execute("ROLLBACK"); raise
        return after - before

    def expected_fingerprint_counts(self, topic_root):
        """Full-topic expected fingerprint multiset for slice guarding.

        One count per old_msg_id across manifest + uploads (manifest
        fingerprint wins, uploads fingerprint is the legacy fallback);
        unknown ('') fingerprints are excluded -- the guard subtracts
        ledger-claimed dest copies, so legacy rows with no fingerprint
        do not become false excess. This is what lets a 100-message
        slice be judged against the whole topic instead of alarming
        on every legit repeat already in dest."""
        _pos_int("topic_root", topic_root)
        rows = self.db.execute(
            """SELECT fp, COUNT(*) FROM (
                 SELECT m.old_msg_id AS oid,
                        COALESCE(NULLIF(m.fingerprint, ''),
                                 u.fingerprint, '') AS fp
                 FROM source_manifest m
                 LEFT JOIN uploads u ON u.topic_root=m.topic_root
                   AND u.old_msg_id=m.old_msg_id
                 WHERE m.topic_root=?
                 UNION ALL
                 SELECT u.old_msg_id, COALESCE(u.fingerprint, '')
                 FROM uploads u WHERE u.topic_root=? AND NOT EXISTS (
                   SELECT 1 FROM source_manifest m
                   WHERE m.topic_root=u.topic_root
                     AND m.old_msg_id=u.old_msg_id)
               ) WHERE fp != '' GROUP BY fp""",
            (topic_root, topic_root)).fetchall()
        return {r[0]: r[1] for r in rows}

    # -- discovery apply primitives (gated caller: discovery.apply_plan)
    def insert_pending_ids(self, topic_root, items, now=None):
        """INSERT OR IGNORE pending rows for discovered ids. Idempotent:
        an id with any existing row (settled or not) inserts nothing.
        Returns rows actually inserted. Never touches settled rows."""
        _pos_int("topic_root", topic_root)
        now = time.time() if now is None else _finite("now", now)
        rows = []
        for it in items:
            old = _pos_int("old_msg_id",
                           it["old_msg_id"] if isinstance(it, dict) else it)
            kind = it.get("media_kind", "") if isinstance(it, dict) else ""
            if not isinstance(kind, str):
                kind = ""
            status = it.get("status", "pending") if isinstance(it, dict) \
                else "pending"
            if status not in ("pending", "skipped"):
                raise ValueError("discovery insert status must be "
                                 "pending or skipped")
            size = it.get("size", 0) if isinstance(it, dict) else 0
            size = size if isinstance(size, int) and size > 0 else 0
            rows.append((topic_root, old,
                         SourceMessage(topic_root, old).idempotency_key,
                         status, kind[:32], kind[:32], size, now))
        inserted = 0
        self.db.execute("BEGIN IMMEDIATE")
        try:
            for i in range(0, len(rows), MANIFEST_CHUNK):
                cur = self.db.executemany(
                    "INSERT OR IGNORE INTO uploads(topic_root,old_msg_id,"
                    "idempotency_key,fingerprint,status,media_kind,kind,"
                    "size,updated_at) VALUES (?,?,?,'',?,?,?,?,?)",
                    rows[i:i + MANIFEST_CHUNK])
                inserted += cur.rowcount
            if inserted:
                # New work un-parks an empty-topic park, but never
                # erases the auto_new awaiting-dest marker: that
                # marker is what keeps the topic scannable (vs an
                # operator hold) until dest-create + unskip lands.
                self.db.execute(
                    "UPDATE topics SET park_reason='', retry_after=NULL "
                    "WHERE topic_root=? AND park_old_msg_id IS NULL "
                    "AND park_reason IN ('', 'empty_closed_topic', "
                    "'auto_empty_topic')",
                    (topic_root,))
            self.db.execute("COMMIT")
        except Exception:
            self.db.execute("ROLLBACK"); raise
        return inserted

    def upsert_discovered_topic(self, topic_root, title, closed=True,
                                held=True, top_msg=None,
                                allow_override=0, park_reason=""):
        """Insert a discovered topic (held=auto-park skip=1 with an
        auto_* park_reason, or held=False skip=0 empty auto-park) or
        refresh title/top_msg of a known one. Never flips skip/closed
        on an existing topic here; unskip/refresh are separate
        explicit plan actions. True only when a row was inserted."""
        _pos_int("topic_root", topic_root)
        if not isinstance(title, str):
            raise ValueError("title must be str")
        if top_msg is not None:
            _pos_int("top_msg", top_msg)
        cur = self.db.execute(
            "INSERT OR IGNORE INTO topics(topic_root,title,closed,"
            "allowed,skip,allow_override,park_reason,top_msg) "
            "VALUES (?,?,?,0,?,?,?,?)",
            (topic_root, title, int(bool(closed)),
             1 if held else 0, int(bool(allow_override)),
             str(park_reason or "")[:500], top_msg))
        if cur.rowcount == 1:
            return True
        self.db.execute(
            "UPDATE topics SET title=CASE WHEN ? != '' THEN ? "
            "ELSE title END, top_msg=CASE WHEN ? IS NULL "
            "THEN top_msg ELSE MAX(COALESCE(top_msg,0), ?) END "
            "WHERE topic_root=?",
            (title, title, top_msg, top_msg, topic_root))
        return False

    def unskip_topic(self, topic_root, allow_override=0):
        """Start a topic: skip=0, record allow_override, clear park.
        Refuses hard-skip roots outright."""
        _pos_int("topic_root", topic_root)
        if is_hard_skip(topic_root):
            return False
        cur = self.db.execute(
            "UPDATE topics SET skip=0, allowed=1, "
            "allow_override=CASE WHEN ? THEN 1 ELSE allow_override END, "
            "park_reason='', retry_after=NULL WHERE topic_root=?",
            (int(bool(allow_override)), topic_root))
        return cur.rowcount == 1

    def refresh_topic_closed(self, topic_root, closed):
        _pos_int("topic_root", topic_root)
        cur = self.db.execute(
            "UPDATE topics SET closed=? WHERE topic_root=?",
            (int(bool(closed)), topic_root))
        return cur.rowcount == 1

    def requeue_skipped_media(self, topic_root, old_msg_ids,
                              media_kind=""):
        """Skipped service row that now carries media -> pending.
        Only status='skipped' rows move; settled done/dead never."""
        _pos_int("topic_root", topic_root)
        moved = 0
        for old in old_msg_ids:
            _pos_int("old_msg_id", old)
            cur = self.db.execute(
                "UPDATE uploads SET status='pending', media_kind=?, "
                "kind=? WHERE topic_root=? AND old_msg_id=? "
                "AND status='skipped'",
                (str(media_kind or "")[:32],
                 str(media_kind or "")[:32], topic_root, old))
            moved += cur.rowcount
        return moved

    def park_empty_topic(self, topic_root, reason="", now=None):
        """Park an empty closed topic so the scheduler stops spinning:
        park_reason + 1d retry_after, no park_old_msg_id (nothing is
        head-of-line; discovery inserting media clears it)."""
        _pos_int("topic_root", topic_root)
        now = time.time() if now is None else _finite("now", now)
        cur = self.db.execute(
            "UPDATE topics SET park_reason=?, park_old_msg_id=NULL, "
            "retry_after=? WHERE topic_root=?",
            (str(reason or "empty_closed_topic")[:500], now + 86400.0,
             topic_root))
        return cur.rowcount == 1

    def rename_topic(self, topic_root, new_title):
        _pos_int("topic_root", topic_root)
        if not isinstance(new_title, str) or not new_title:
            raise ValueError("new_title must be a non-empty str")
        cur = self.db.execute(
            "UPDATE topics SET title=? WHERE topic_root=?",
            (new_title, topic_root))
        return cur.rowcount == 1

    def update_topic_top_msg(self, topic_root, top_msg):
        _pos_int("topic_root", topic_root)
        _pos_int("top_msg", top_msg)
        cur = self.db.execute(
            "UPDATE topics SET top_msg=MAX(COALESCE(top_msg,0), ?) "
            "WHERE topic_root=?", (top_msg, topic_root))
        return cur.rowcount == 1

    def manifest_ids(self, topic_root) -> list:
        return [r[0] for r in self.db.execute(
            "SELECT old_msg_id FROM source_manifest WHERE topic_root=? "
            "ORDER BY old_msg_id", (topic_root,))]

    def first_unsettled(self, topic_root, after=None):
        """Earliest manifest message not settled (the head), or None.
        `after` seeks the manifest PK past a known-settled prefix instead
        of rescanning it: bulk_apply passes its furthest settled id, so
        the probe is O(distance to head), not O(topic) per file."""
        if after is None:
            r = self.db.execute(
                """SELECT m.old_msg_id FROM source_manifest m
                   LEFT JOIN uploads u ON u.topic_root=m.topic_root
                     AND u.old_msg_id=m.old_msg_id
                   WHERE m.topic_root=?
                     AND (u.status IS NULL OR u.status NOT IN ('done','dead','skipped'))
                   ORDER BY m.old_msg_id LIMIT 1""", (topic_root,)).fetchone()
        else:
            r = self.db.execute(
                """SELECT m.old_msg_id FROM source_manifest m
                   LEFT JOIN uploads u ON u.topic_root=m.topic_root
                     AND u.old_msg_id=m.old_msg_id
                   WHERE m.topic_root=? AND m.old_msg_id>?
                     AND (u.status IS NULL OR u.status NOT IN ('done','dead','skipped'))
                   ORDER BY m.old_msg_id LIMIT 1""",
                (topic_root, after)).fetchone()
        return r[0] if r else None

    def manifest_unsettled(self, topic_root, after=None) -> list:
        """All unsettled manifest ids in order (holes beyond the caller's
        slice must still block a 'done' verdict). `after=cursor` seeks
        past the settled prefix (cursor invariant) instead of probing
        every settled manifest row each wave."""
        if after is None:
            return [r[0] for r in self.db.execute(
                """SELECT m.old_msg_id FROM source_manifest m
                   LEFT JOIN uploads u ON u.topic_root=m.topic_root
                     AND u.old_msg_id=m.old_msg_id
                   WHERE m.topic_root=?
                     AND (u.status IS NULL OR u.status NOT IN ('done','dead','skipped'))
                   ORDER BY m.old_msg_id""", (topic_root,))]
        return [r[0] for r in self.db.execute(
            """SELECT m.old_msg_id FROM source_manifest m
               LEFT JOIN uploads u ON u.topic_root=m.topic_root
                 AND u.old_msg_id=m.old_msg_id
               WHERE m.topic_root=? AND m.old_msg_id>?
                 AND (u.status IS NULL OR u.status NOT IN ('done','dead','skipped'))
               ORDER BY m.old_msg_id""", (topic_root, after))]

    def uploads_for(self, topic_root) -> list:
        return [dict(r) for r in self.db.execute(
            "SELECT * FROM uploads WHERE topic_root=? ORDER BY old_msg_id",
            (topic_root,))]

    # Token-light reads: status accounting never needs caption/file_name.
    _LIGHT_COLS = "old_msg_id,status,attempts,placeholder,new_msg_id"

    def uploads_light(self, topic_root) -> list:
        return [dict(r) for r in self.db.execute(
            f"SELECT {self._LIGHT_COLS} FROM uploads WHERE topic_root=? "
            "ORDER BY old_msg_id", (topic_root,))]

    def pending_uploads(self, topic_root, limit) -> list:
        """Unsettled uploads in a topic (incl. parked + legacy
        pending/failed), light columns + park gate, bounded.
        Mirrors TursoLedger.pending_uploads: slot reserve selection
        needs status/retry_after/new_msg_id to tell a parked
        retry-due head (eligible) from parked-not-due or a parked
        row already holding a dest id (both block, never skip)."""
        _pos_int("topic_root", topic_root)
        if isinstance(limit, bool) or not isinstance(limit, int) \
                or not (1 <= limit <= 500):
            raise ValueError("pending_uploads limit must be in 1..500")
        return [dict(r) for r in self.db.execute(
            f"SELECT {self._LIGHT_COLS}, park_reason, retry_after "
            "FROM uploads WHERE topic_root=? AND status IN "
            "('intent','sent_unverified','parked','pending','failed') "
            "ORDER BY old_msg_id LIMIT ?", (topic_root, limit))]

    def uploads_map(self, topic_root) -> dict:
        """{old_msg_id: light row} in ONE query. The engine prefetches
        this per topic/wave instead of upload() per message (33,482
        point queries -> 1); the claim holder is the only writer, and
        it mirrors its own confirms into the map."""
        return {r["old_msg_id"]: r for r in self.uploads_light(topic_root)}

    def confirm(self, claim, msg, new_msg_id, status="done", placeholder=False,
                now=None) -> bool:
        """One transaction: settle row + advance cursor monotonically.
        Returns True only if this call settled it (idempotent re-confirm of
        the same row returns False and changes nothing)."""
        return self.bulk_apply(claim, [{
            "msg": msg, "new_msg_id": new_msg_id, "status": status,
            "placeholder": placeholder, "cursor": msg.old_msg_id}], now=now)["settled"] == 1

    def bulk_apply(self, claim: Claim, items: Iterable[dict], now=None) -> dict:
        """Atomic ledger+cursor. All items or none; fencing checked inside.

        Cursor = MAX(current, max cursor over ALL items) -- including items
        already seen. An all-seen retry therefore cannot rewind the cursor
        (old panel maxCursor bug). Counters count only rows this call settled,
        so in-batch duplicates and retries cannot double-count.
        """
        items = list(items)
        if len(items) > BULK_MAX_ITEMS:
            raise ValueError(f"bulk too large: {len(items)} > {BULK_MAX_ITEMS}")
        # Validate EVERYTHING before opening the transaction: malformed /
        # mass-assigned / cross-topic items fail closed, nothing partial.
        # Malformed means ValueError, never KeyError/AttributeError leaking
        # a half-understood payload shape to the caller.
        t = self.topic(claim.topic_root)
        seen_old, seen_new = {}, {}
        for it in items:
            if not isinstance(it, dict) or set(it) - {"msg", "new_msg_id", "status", "placeholder", "cursor"}:
                raise ValueError("bulk item fields not allowed (mass assignment)")
            if "msg" not in it or "new_msg_id" not in it:
                raise ValueError("bulk item requires msg and new_msg_id")
            msg = it["msg"]
            self._check_msg_topic(claim, msg)
            status = it.get("status", "done")
            if status not in WRITABLE_SETTLED:
                raise ValueError(
                    f"bulk status {status!r} not writable "
                    "('skipped' would seal a hole past the cursor)")
            nid = _pos_int("new_msg_id", it["new_msg_id"])
            placeholder = it.get("placeholder", False)
            if not isinstance(placeholder, bool):
                raise ValueError("placeholder must be bool")
            if placeholder and status != "dead":
                raise ValueError("placeholder copy must settle 'dead', not 'done'")
            cur_v = it.get("cursor", msg.old_msg_id)
            if (isinstance(cur_v, bool) or not isinstance(cur_v, int)
                    or cur_v < 0 or cur_v > INT64_MAX):
                raise ValueError("cursor must be a non-negative int64")
            if cur_v > msg.old_msg_id:
                raise ValueError("cursor beyond item seals un-copied messages")
            if t and t["top_msg"] and cur_v > t["top_msg"]:
                raise ValueError("cursor beyond top_msg seals the topic")
            identity = (nid, status, placeholder, msg.fingerprint)
            prior = seen_old.get(msg.old_msg_id)
            if prior is not None and prior != identity:
                # Same old_msg_id, conflicting settle in one bulk:
                # first-wins silently hid the conflict (F4/F6).
                raise ValueError(
                    f"conflicting duplicate old_msg_id={msg.old_msg_id} "
                    "in one bulk")
            seen_old[msg.old_msg_id] = identity
            # One dest copy, one source row: same new_msg_id for two old
            # ids would show one copy as two files (missing file hidden).
            other = seen_new.get(nid)
            if other is not None and other != msg.old_msg_id:
                raise ValueError(
                    f"new_msg_id={nid} claimed by two source messages")
            seen_new[nid] = msg.old_msg_id
        now = time.time() if now is None else _finite("now", now)
        self.db.execute("BEGIN IMMEDIATE")
        try:
            t = self._assert_fencing(claim, now)
            if items:
                # In-txn identity checks (race-safe under BEGIN IMMEDIATE):
                # fingerprint conflict vs existing row, dest id already
                # claimed by another row, item outside registered manifest.
                old_ids = sorted({it["msg"].old_msg_id for it in items})
                new_ids = sorted({it["new_msg_id"] for it in items})
                om = ",".join("?" * len(old_ids))
                nm = ",".join("?" * len(new_ids))
                # Two indexed probes, NOT one OR query: the OR form
                # cannot use either index and scans the whole topic
                # per bulk (per FILE via confirm = O(topic^2)).
                # old_msg_id IN -> PK; new_msg_id IN -> uploads_known_new.
                by_old = {}
                for r in self.db.execute(
                        f"SELECT old_msg_id,fingerprint,new_msg_id,status "
                        f"FROM uploads WHERE topic_root=? "
                        f"AND old_msg_id IN ({om})",
                        (claim.topic_root, *old_ids)):
                    by_old[r[0]] = (r[1], r[2], r[3])
                old_id_set = set(old_ids)
                # Dest ids are unique across the whole dest group:
                # a new_msg_id claimed by ANY topic's row (F4
                # cross-topic) can never settle this topic's row.
                for r in self.db.execute(
                        f"SELECT topic_root,old_msg_id,new_msg_id "
                        f"FROM uploads WHERE new_msg_id IN ({nm})",
                        (*new_ids,)):
                    if not (r[0] == claim.topic_root
                            and r[1] in old_id_set):
                        raise ValueError(
                            f"new_msg_id={r[2]} already claimed by "
                            f"topic={r[0]} old_msg_id={r[1]}")
                for it in items:
                    row = by_old.get(it["msg"].old_msg_id)
                    if row and row[2] in ("slot", "slot_reserved"):
                        raise HeadOfLineError(
                            f"old_msg_id={it['msg'].old_msg_id} is a "
                            "slot row; normal settle refused (author "
                            "shard edits the dummy in place)")
                    if row and row[0] not in ("", it["msg"].fingerprint):
                        raise HeadOfLineError(
                            f"bulk conflict old_msg_id={it['msg'].old_msg_id}: "
                            "ledger fingerprint differs from source; park")
                    if (row and row[1] not in (None, it["new_msg_id"])
                            and row[2] in SETTLED):
                        pass  # settled replay with other id: duplicate, no-op
                has_manifest = self.db.execute(
                        "SELECT 1 FROM source_manifest WHERE topic_root=? LIMIT 1",
                        (claim.topic_root,)).fetchone()
                if has_manifest:
                    in_manifest = {r[0] for r in self.db.execute(
                        f"SELECT old_msg_id FROM source_manifest "
                        f"WHERE topic_root=? AND old_msg_id IN ({om})",
                        (claim.topic_root, *old_ids))}
                    outside = [i for i in old_ids if i not in in_manifest]
                    if outside:
                        raise HeadOfLineError(
                            f"bulk items {outside} not in registered "
                            "manifest; park, do not settle unknown")
            # executemany both writes, chunked (was 2 statements/item
            # issued one by one; same rows, same order, same txn).
            # rowcount sums rows actually settled: an in-batch duplicate
            # or retry updates 0 rows (already settled), as before.
            settled = 0
            for i in range(0, len(items), BULK_MAX_ITEMS):
                chunk = items[i:i + BULK_MAX_ITEMS]
                self.db.executemany(
                    """INSERT OR IGNORE INTO uploads
                       (topic_root,old_msg_id,idempotency_key,fingerprint,status,
                        worker_id,fencing_token,file_name,size,caption,updated_at)
                       VALUES (?,?,?,?, 'intent', ?,?,?,?,?,?)""",
                    [(it["msg"].topic_root, it["msg"].old_msg_id,
                      it["msg"].idempotency_key, it["msg"].fingerprint,
                      claim.worker_id, claim.fencing_token,
                      it["msg"].file_name, it["msg"].size,
                      it["msg"].caption, now) for it in chunk])
                cur = self.db.executemany(
                    """UPDATE uploads SET status=?, new_msg_id=?, placeholder=?,
                         kind=CASE WHEN ? = 1 THEN 'placeholder'
                                   ELSE kind END,
                         worker_id=?, fencing_token=?, updated_at=?
                       WHERE topic_root=? AND old_msg_id=?
                         AND status NOT IN ('done','dead','skipped','slot','slot_reserved')""",
                    [(it.get("status", "done"), it["new_msg_id"],
                      int(bool(it.get("placeholder"))),
                      int(bool(it.get("placeholder"))), claim.worker_id,
                      claim.fencing_token, now, it["msg"].topic_root,
                      it["msg"].old_msg_id) for it in chunk])
                settled += cur.rowcount
            duplicates = len(items) - settled
            applied_cursor = None
            if not items:
                has_manifest = None
            if has_manifest:
                furthest = max(it["msg"].old_msg_id for it in items)
                # Strict head-of-line, bounded probe (was: read the whole
                # manifest + whole settled set and scan both, PER FILE
                # via confirm() -- O(topic^2) per topic). The join seeks
                # the manifest PK and stops at the first holes; in-order
                # processing finds none without scanning settled rows
                # beyond the join's index probes. Cap the list in the
                # error at 20 (+ marker) -- the verdict is unchanged.
                # Lower bound is the cursor: cursor IS the settled
                # manifest prefix (bulk_apply sets it to the prefix,
                # repair rewinds it below the hole, register_manifest
                # clamps it when new ids land under it), so manifest
                # ids <= cursor are settled by invariant and only
                # (cursor, furthest) needs probing -- in-order that
                # range is ~empty. Legacy checkpoint DBs whose cursor
                # jumped a hole must run repair_cursor_prefix() once
                # before resume (docs/OPTIMIZATION.md).
                hole_rows = [(r[0], r[1], r[2]) for r in self.db.execute(
                    """SELECT m.old_msg_id, u.status, u.new_msg_id
                       FROM source_manifest m
                       LEFT JOIN uploads u ON u.topic_root=m.topic_root
                         AND u.old_msg_id=m.old_msg_id
                       WHERE m.topic_root=? AND m.old_msg_id>? AND m.old_msg_id<?
                         AND (u.status IS NULL
                              OR u.status NOT IN ('done','dead','skipped'))
                       ORDER BY m.old_msg_id LIMIT 21""",
                    (claim.topic_root, t["cursor"], furthest))]
                holes = [r[0] for r in hole_rows]
                # Slot-recovery: holes that are ALL created dummies
                # (status='slot' WITH dest id) may be settled past;
                # cursor still pins to the settled prefix below.
                dummy_holes = bool(holes) and getattr(
                    claim, "slot_recovery", False) and all(
                        status == "slot" and isinstance(nid, int)
                        and nid > 0
                        for _oid, status, nid in hole_rows)
                if holes and not dummy_holes:
                    shown = holes[:20] + (["..."] if len(holes) > 20 else [])
                    raise HeadOfLineError(
                        f"head-of-line: cannot settle up to {furthest} "
                        f"while manifest {shown} unsettled; park, do not skip")
                # Cursor = settled manifest prefix. With dummy holes
                # the first unsettled is the dummy itself, so the
                # prefix (and cursor) stays before it -- never jumps
                # a slot row. Without holes, head is past `furthest`.
                head = self.first_unsettled(
                    claim.topic_root,
                    after=t["cursor"] if dummy_holes else furthest)
                if head is None:
                    prefix = self.db.execute(
                        "SELECT COALESCE(MAX(old_msg_id),0) FROM source_manifest "
                        "WHERE topic_root=?", (claim.topic_root,)).fetchone()[0]
                    self.db.execute(
                        "UPDATE topics SET park_old_msg_id=NULL, "
                        "park_reason='', retry_after=NULL WHERE topic_root=?",
                        (claim.topic_root,))
                else:
                    prefix = self.db.execute(
                        "SELECT COALESCE(MAX(old_msg_id),0) FROM source_manifest "
                        "WHERE topic_root=? AND old_msg_id<?",
                        (claim.topic_root, head)).fetchone()[0]
                applied_cursor = prefix
            elif items:
                applied_cursor = max(
                    it.get("cursor", it["msg"].old_msg_id) for it in items)
            if applied_cursor is not None:
                self.db.execute(
                    "UPDATE topics SET cursor=MAX(cursor, ?) WHERE topic_root=?",
                    (applied_cursor, claim.topic_root))
            self.db.execute("COMMIT")
        except Exception:
            self.db.execute("ROLLBACK")
            raise
        cursor = t["cursor"] if applied_cursor is None else max(
            t["cursor"], applied_cursor)
        return {"settled": settled, "duplicates": duplicates,
                "cursor": cursor}

    def supersede_placeholder(self, claim, msg, real_new_msg_id, now=None):
        """Placeholder + real file both present (audit #14): when the real
        copy is verified in dest, flip dead-placeholder -> done(real) in one
        fenced txn and return the placeholder id for verified deletion, so
        site/engine never show or re-copy both. Returns placeholder id/None."""
        self._check_msg_topic(claim, msg)
        _pos_int("real_new_msg_id", real_new_msg_id)
        now = time.time() if now is None else _finite("now", now)
        self.db.execute("BEGIN IMMEDIATE")
        try:
            self._assert_fencing(claim, now)
            row = self.upload(msg.topic_root, msg.old_msg_id)
            if not row or row["status"] != "dead" or not row["placeholder"]:
                self.db.execute("ROLLBACK"); return None
            if real_new_msg_id == row["new_msg_id"]:
                raise ValueError("real copy id == placeholder id")
            clash = self.db.execute(
                "SELECT topic_root,old_msg_id FROM uploads "
                "WHERE new_msg_id=? AND NOT (topic_root=? AND old_msg_id=?)",
                (real_new_msg_id, claim.topic_root,
                 msg.old_msg_id)).fetchone()
            if clash is not None:
                raise ValueError("real copy already claimed by another row")
            self.db.execute(
                "UPDATE uploads SET status='done', new_msg_id=?, placeholder=0, kind=CASE WHEN media_kind IN ('video','document','photo') THEN media_kind WHEN kind='placeholder' THEN 'document' ELSE kind END, "
                "updated_at=? WHERE topic_root=? AND old_msg_id=?",
                (real_new_msg_id, now, msg.topic_root, msg.old_msg_id))
            self.db.execute("COMMIT")
            return row["new_msg_id"]
        except Exception:
            try: self.db.execute("ROLLBACK")
            except Exception: pass
            raise

    # -- checkpoint / resume ------------------------------------------------
    def checkpoint(self, topic_root) -> dict:
        t = self.topic(topic_root)
        # Narrow columns (was SELECT * incl. captions): resume needs
        # identity/status/attempts/retry, not file metadata.
        pending = [dict(r) for r in self.db.execute(
            """SELECT old_msg_id,status,attempts,placeholder,new_msg_id,
                      park_reason,retry_after
               FROM uploads WHERE topic_root=?
               AND status IN ('intent','sent_unverified','parked','slot','slot_reserved')
               ORDER BY old_msg_id""", (topic_root,))]
        return {"cursor": t["cursor"] if t else 0, "pending": pending,
                "status": t["status"] if t else None}

    # -- topic creation intent ----------------------------------------------
    def topic_create_intent(self, topic_root, title, random_id) -> dict:
        _pos_int("topic_root", topic_root)
        _pos_int("random_id", random_id)
        if not isinstance(title, str) or not title:
            raise ValueError("title must be a non-empty str")
        self.db.execute(
            "INSERT OR IGNORE INTO topic_create_intents(topic_root,random_id,title) "
            "VALUES (?,?,?)", (topic_root, random_id, title))
        r = self.db.execute(
            "SELECT * FROM topic_create_intents WHERE topic_root=?",
            (topic_root,)).fetchone()
        return dict(r)

    # -- repairs --------------------------------------------------------------
    def save_repair(self, repair_id, topic_root, hole_old_msg_id, delete_new_ids,
                    planned_old_ids=()):
        if not isinstance(repair_id, str) or not repair_id:
            raise ValueError("repair_id must be a non-empty str")
        _pos_int("topic_root", topic_root)
        _pos_int("hole_old_msg_id", hole_old_msg_id)
        delete_new_ids = sorted({_pos_int("delete_new_id", i)
                                 for i in delete_new_ids})
        planned_old_ids = sorted({_pos_int("planned_old_id", i)
                                  for i in planned_old_ids})
        existing = self.repair(repair_id)
        if existing and (existing["topic_root"] != topic_root
                         or existing["hole_old_msg_id"] != hole_old_msg_id
                         or json.loads(existing["delete_new_ids"]) != delete_new_ids
                         or json.loads(existing.get("planned_old_ids") or "[]")
                         != planned_old_ids):
            # Same id, different delete/purge set: silently keeping the
            # old plan would delete/purge a different set than approved.
            raise ValueError("repair_id re-used with a different plan")
        self.db.execute(
            """INSERT OR IGNORE INTO repairs
               (repair_id,topic_root,hole_old_msg_id,state,delete_new_ids,
                planned_old_ids,created_at)
               VALUES (?,?,?,'planned',?,?,?)""",
            (repair_id, topic_root, hole_old_msg_id,
             json.dumps(sorted(delete_new_ids)),
             json.dumps(sorted(planned_old_ids)), time.time()))
        r = self.db.execute("SELECT * FROM repairs WHERE repair_id=?",
                            (repair_id,)).fetchone()
        return dict(r)

    def repair(self, repair_id):
        r = self.db.execute("SELECT * FROM repairs WHERE repair_id=?",
                            (repair_id,)).fetchone()
        return dict(r) if r else None

    # -- placeholder slots (multi-shard append, default off) -------------
    def _assert_slot_fencing(self, slot_claim, now):
        r = self.db.execute(
            "SELECT * FROM slot_claims WHERE batch_id=? AND shard=?",
            (slot_claim.batch_id, slot_claim.shard)).fetchone()
        b = self.db.execute(
            "SELECT * FROM slot_batches WHERE batch_id=?",
            (slot_claim.batch_id,)).fetchone()
        if (not r or not b or b["state"] not in ("reserved", "active")
                or r["worker_id"] != slot_claim.worker_id
                or r["fencing_token"] != slot_claim.fencing_token
                or not r["lease_expires_at"]
                or r["lease_expires_at"] <= now):
            raise FencingError(
                f"stale slot claim batch={slot_claim.batch_id} "
                f"shard={slot_claim.shard} worker={slot_claim.worker_id}")
        return dict(b)

    def reserve_slot_batch(self, claim, batch_id, messages,
                           shard_count=5, now=None):
        """Coordinator (topic claim holder) reserves a strict-prefix
        batch: rows pending/intent/parked/failed -> slot_reserved,
        assigned shard i % shard_count (creator == editor, author-
        required edit). A parked row is eligible only when retry-due
        (retry_after NULL or <= now) and holding no dest id: slotting
        must not bypass the park backoff or duplicate a copy that
        already landed. Refuses settled/slot rows, fingerprint
        drift, an unsettled manifest head before the batch, or any
        other active batch/slot rows in the topic. Cursor untouched:
        slot rows are unsettled, so head-of-line holds."""
        from .slots import slot_ineligible_reason, valid_batch_id
        if not valid_batch_id(batch_id):
            raise ValueError(f"invalid slot batch_id {batch_id!r}")
        if isinstance(shard_count, bool) or not (1 <= shard_count <= 8):
            raise ValueError("shard_count must be 1..8")
        messages = sorted(messages, key=lambda m: m.old_msg_id)
        if not messages:
            raise ValueError("slot batch needs at least one message")
        for m in messages:
            self._check_msg_topic(claim, m)
            bad = slot_ineligible_reason(m)
            if bad:
                raise ValueError(
                    f"old_msg_id={m.old_msg_id} slot-ineligible: {bad}")
        if len({m.old_msg_id for m in messages}) != len(messages):
            raise ValueError("duplicate old_msg_id in slot batch")
        now = time.time() if now is None else _finite("now", now)
        self.db.execute("BEGIN IMMEDIATE")
        try:
            self._assert_fencing(claim, now)
            if self.db.execute(
                    "SELECT 1 FROM slot_batches WHERE topic_root=? "
                    "AND state IN ('reserved','active') LIMIT 1",
                    (claim.topic_root,)).fetchone():
                raise HeadOfLineError(
                    "another slot batch is active for this topic")
            if self.db.execute(
                    "SELECT 1 FROM uploads WHERE topic_root=? AND "
                    "status IN ('slot','slot_reserved') LIMIT 1",
                    (claim.topic_root,)).fetchone():
                raise HeadOfLineError("slot rows already exist")
            head = self.first_unsettled(claim.topic_root)
            if head is not None and head < messages[0].old_msg_id:
                raise HeadOfLineError(
                    f"manifest head {head} unsettled before slot "
                    "batch; batch must be the strict prefix")
            for i, m in enumerate(messages):
                row = self.upload(m.topic_root, m.old_msg_id)
                if row is None:
                    raise HeadOfLineError(
                        f"old_msg_id={m.old_msg_id} has no ledger row; "
                        "register manifest/intent first")
                if row["status"] not in (
                        "pending", "intent", "parked", "failed",
                        "sent_unverified"):
                    raise HeadOfLineError(
                        f"old_msg_id={m.old_msg_id} status "
                        f"{row['status']!r} cannot reserve a slot")
                if row["status"] == "parked" \
                        and row.get("retry_after") is not None \
                        and row["retry_after"] > now:
                    raise HeadOfLineError(
                        f"old_msg_id={m.old_msg_id} parked_not_due "
                        f"retry_after={row['retry_after']} now={now}; "
                        "park backoff holds, never skip past it")
                if row["fingerprint"] not in ("", m.fingerprint):
                    raise HeadOfLineError(
                        f"old_msg_id={m.old_msg_id} fingerprint drift")
                if row.get("new_msg_id"):
                    raise HeadOfLineError(
                        f"old_msg_id={m.old_msg_id} already has a dest "
                        "id; adopt/repair before slotting")
            self.db.execute(
                "INSERT INTO slot_batches (batch_id, topic_root, "
                "first_old_msg_id, last_old_msg_id, shard_count, state, "
                "created_at, updated_at) VALUES (?,?,?,?,?,'reserved',"
                "?,?)",
                (batch_id, claim.topic_root, messages[0].old_msg_id,
                 messages[-1].old_msg_id, shard_count, now, now))
            for i, m in enumerate(messages):
                self.db.execute(
                    "UPDATE uploads SET status='slot_reserved', "
                    "placeholder=1, kind='placeholder', "
                    "slot_batch_id=?, slot_shard=?, slot_created_at=NULL, "
                    "park_reason='', retry_after=NULL, updated_at=? "
                    "WHERE topic_root=? AND old_msg_id=?",
                    (batch_id, i % shard_count, now, m.topic_root,
                     m.old_msg_id))
            self.db.execute("COMMIT")
        except Exception:
            self.db.execute("ROLLBACK"); raise
        return {"batch_id": batch_id, "topic_root": claim.topic_root,
                "first_old_msg_id": messages[0].old_msg_id,
                "last_old_msg_id": messages[-1].old_msg_id,
                "count": len(messages), "shard_count": shard_count}

    def claim_slot_shard(self, batch_id, shard, worker_id,
                         lease_seconds, budget_seconds, now=None):
        """CAS claim of one (batch, shard) range. Refuses while a
        normal topic lease is live (wave racing slots) or the batch
        is complete/aborted. Fencing token increments per claim."""
        if isinstance(shard, bool) or not isinstance(shard, int) \
                or shard < 0:
            raise ValueError("shard must be a non-negative int")
        if not isinstance(worker_id, str) or not worker_id:
            raise ValueError("worker_id must be a non-empty str")
        lease_seconds = _finite("lease_seconds", lease_seconds)
        budget_seconds = _finite("budget_seconds", budget_seconds)
        if lease_seconds <= 0 or budget_seconds >= lease_seconds:
            raise ValueError("budget must be < lease")
        now = time.time() if now is None else _finite("now", now)
        self.db.execute("BEGIN IMMEDIATE")
        try:
            b = self.db.execute(
                "SELECT * FROM slot_batches WHERE batch_id=?",
                (batch_id,)).fetchone()
            if not b or b["state"] not in ("reserved", "active") \
                    or shard >= b["shard_count"]:
                self.db.execute("ROLLBACK"); return None
            t = self.topic(b["topic_root"])
            if t and t["lease_expires_at"] \
                    and t["lease_expires_at"] > now \
                    and t["claimed_by"]:
                self.db.execute("ROLLBACK"); return None
            self.db.execute(
                "INSERT OR IGNORE INTO slot_claims (batch_id, shard) "
                "VALUES (?,?)", (batch_id, shard))
            cur = self.db.execute(
                "UPDATE slot_claims SET worker_id=?, "
                "fencing_token=fencing_token+1, lease_expires_at=? "
                "WHERE batch_id=? AND shard=? AND "
                "(lease_expires_at IS NULL OR lease_expires_at<=?)",
                (worker_id, now + lease_seconds, batch_id, shard, now))
            if cur.rowcount != 1:
                self.db.execute("ROLLBACK"); return None
            self.db.execute(
                "UPDATE slot_batches SET state='active', updated_at=? "
                "WHERE batch_id=?", (now, batch_id))
            r = self.db.execute(
                "SELECT * FROM slot_claims WHERE batch_id=? AND shard=?",
                (batch_id, shard)).fetchone()
            self.db.execute("COMMIT")
            return SlotClaim(batch_id, b["topic_root"], shard, worker_id,
                             r["fencing_token"], r["lease_expires_at"])
        except Exception:
            try: self.db.execute("ROLLBACK")
            except Exception: pass
            raise

    def heartbeat_slot(self, slot_claim, lease_seconds, now=None):
        lease_seconds = _finite("lease_seconds", lease_seconds)
        now = time.time() if now is None else _finite("now", now)
        cur = self.db.execute(
            "UPDATE slot_claims SET lease_expires_at=? WHERE batch_id=? "
            "AND shard=? AND worker_id=? AND fencing_token=? "
            "AND lease_expires_at>?",
            (now + lease_seconds, slot_claim.batch_id, slot_claim.shard,
             slot_claim.worker_id, slot_claim.fencing_token, now))
        if cur.rowcount != 1:
            raise LeaseLost(
                f"slot lease lost batch={slot_claim.batch_id} "
                f"shard={slot_claim.shard}")
        return True

    def release_slot(self, slot_claim):
        cur = self.db.execute(
            "UPDATE slot_claims SET worker_id=NULL, "
            "lease_expires_at=NULL WHERE batch_id=? AND shard=? "
            "AND worker_id=? AND fencing_token=?",
            (slot_claim.batch_id, slot_claim.shard,
             slot_claim.worker_id, slot_claim.fencing_token))
        return cur.rowcount == 1

    def slot_rows(self, batch_id):
        return [dict(r) for r in self.db.execute(
            "SELECT * FROM uploads WHERE slot_batch_id=? "
            "ORDER BY old_msg_id", (batch_id,))]

    def slot_batch(self, batch_id):
        r = self.db.execute(
            "SELECT * FROM slot_batches WHERE batch_id=?",
            (batch_id,)).fetchone()
        return dict(r) if r else None

    def _slot_row_checked(self, slot_claim, msg, now):
        self._assert_slot_fencing(slot_claim, now)
        if msg.topic_root != slot_claim.topic_root:
            raise ValueError("cross-topic slot write")
        row = self.upload(msg.topic_root, msg.old_msg_id)
        if not row or row.get("slot_batch_id") != slot_claim.batch_id:
            raise HeadOfLineError(
                f"old_msg_id={msg.old_msg_id} not in slot batch")
        if row.get("slot_shard") != slot_claim.shard:
            raise FencingError(
                f"old_msg_id={msg.old_msg_id} assigned shard "
                f"{row.get('slot_shard')}, not {slot_claim.shard} "
                "(creator must be editor: author-required)")
        if row["fingerprint"] not in ("", msg.fingerprint):
            raise HeadOfLineError("slot fingerprint drift; park")
        return row

    def begin_slot_create(self, slot_claim, msg, now=None):
        """Turn gate: this slot may be created only when every
        earlier batch row is already created (slot/done). This is
        what makes dummy creation order == source order across 5
        concurrent shard jobs."""
        now = time.time() if now is None else _finite("now", now)
        self.db.execute("BEGIN IMMEDIATE")
        try:
            row = self._slot_row_checked(slot_claim, msg, now)
            if row["status"] == "slot_reserved":
                earlier = self.db.execute(
                    "SELECT old_msg_id FROM uploads WHERE "
                    "slot_batch_id=? AND old_msg_id<? AND "
                    "status='slot_reserved' ORDER BY old_msg_id "
                    "LIMIT 1", (slot_claim.batch_id,
                                msg.old_msg_id)).fetchone()
                if earlier:
                    raise HeadOfLineError(
                        f"slot creation turn: {earlier[0]} not yet "
                        "created; dummy order would break")
            self.db.execute("COMMIT")
            return row
        except Exception:
            self.db.execute("ROLLBACK"); raise

    def confirm_slot_created(self, slot_claim, msg, new_msg_id,
                             now=None):
        _pos_int("new_msg_id", new_msg_id)
        now = time.time() if now is None else _finite("now", now)
        self.db.execute("BEGIN IMMEDIATE")
        try:
            row = self._slot_row_checked(slot_claim, msg, now)
            if row["status"] in ("slot", "done"):
                if row["new_msg_id"] != new_msg_id:
                    raise HeadOfLineError(
                        "slot already created with a different dummy id")
                self.db.execute("COMMIT"); return True
            if row["status"] != "slot_reserved":
                raise HeadOfLineError(
                    f"cannot confirm dummy from status {row['status']}")
            clash = self.db.execute(
                "SELECT topic_root, old_msg_id FROM uploads WHERE "
                "new_msg_id=? AND NOT (topic_root=? AND old_msg_id=?)",
                (new_msg_id, msg.topic_root, msg.old_msg_id)).fetchone()
            if clash:
                raise HeadOfLineError(
                    "dummy id already claimed by another row")
            self.db.execute(
                "UPDATE uploads SET status='slot', new_msg_id=?, "
                "placeholder=1, kind='placeholder', slot_created_at=?, "
                "park_reason='', updated_at=? WHERE topic_root=? "
                "AND old_msg_id=? AND status='slot_reserved'",
                (new_msg_id, now, now, msg.topic_root, msg.old_msg_id))
            self.db.execute("COMMIT")
            return True
        except Exception:
            self.db.execute("ROLLBACK"); raise

    def settle_slot_done(self, slot_claim, msg, new_msg_id, now=None):
        """Edited dummy -> done, SAME new_msg_id. Out-of-order
        settle is allowed inside the batch (order is in dest, not
        in completion); cursor advances only over the settled
        manifest prefix, never past an unsettled slot."""
        _pos_int("new_msg_id", new_msg_id)
        now = time.time() if now is None else _finite("now", now)
        self.db.execute("BEGIN IMMEDIATE")
        try:
            row = self._slot_row_checked(slot_claim, msg, now)
            if row["status"] == "done":
                if row["new_msg_id"] != new_msg_id:
                    raise HeadOfLineError(
                        "slot done with a different dest id")
                self.db.execute("COMMIT"); return True
            if row["status"] != "slot" \
                    or row["new_msg_id"] != new_msg_id:
                raise HeadOfLineError(
                    "settle requires status='slot' with the dummy id "
                    "(edit in place, never a second message)")
            self.db.execute(
                "UPDATE uploads SET status='done', placeholder=0, "
                "kind=CASE WHEN media_kind IN "
                "('video','document','photo','audio','animation') "
                "THEN media_kind ELSE 'document' END, park_reason='', "
                "retry_after=NULL, updated_at=? WHERE topic_root=? "
                "AND old_msg_id=? AND status='slot'",
                (now, msg.topic_root, msg.old_msg_id))
            head = self.first_unsettled(slot_claim.topic_root)
            if head is None:
                prefix = self.db.execute(
                    "SELECT COALESCE(MAX(old_msg_id),0) FROM "
                    "source_manifest WHERE topic_root=?",
                    (slot_claim.topic_root,)).fetchone()[0]
            else:
                prefix = self.db.execute(
                    "SELECT COALESCE(MAX(old_msg_id),0) FROM "
                    "source_manifest WHERE topic_root=? "
                    "AND old_msg_id<?",
                    (slot_claim.topic_root, head)).fetchone()[0]
                settled = self.db.execute(
                    "SELECT COALESCE(MAX(old_msg_id),0) FROM uploads "
                    "WHERE topic_root=? AND old_msg_id<? AND status "
                    "IN ('done','dead','skipped')",
                    (slot_claim.topic_root, head)).fetchone()[0]
                prefix = max(prefix, settled)
            if prefix:
                self.db.execute(
                    "UPDATE topics SET cursor=MAX(cursor, ?) "
                    "WHERE topic_root=?",
                    (prefix, slot_claim.topic_root))
            self.db.execute("COMMIT")
            return True
        except Exception:
            self.db.execute("ROLLBACK"); raise

    def park_slot(self, slot_claim, msg, reason="", retry_after=None,
                  now=None):
        now = time.time() if now is None else _finite("now", now)
        self.db.execute("BEGIN IMMEDIATE")
        try:
            self._slot_row_checked(slot_claim, msg, now)
            self.db.execute(
                "UPDATE uploads SET park_reason=?, retry_after=?, "
                "updated_at=? WHERE topic_root=? AND old_msg_id=? "
                "AND status IN ('slot','slot_reserved')",
                (str(reason)[:500], retry_after, now, msg.topic_root,
                 msg.old_msg_id))
            self.db.execute("COMMIT")
        except Exception:
            self.db.execute("ROLLBACK"); raise

    def note_slot_attempt(self, slot_claim, msg, now=None):
        now = time.time() if now is None else _finite("now", now)
        self.db.execute("BEGIN IMMEDIATE")
        try:
            self._slot_row_checked(slot_claim, msg, now)
            self.db.execute(
                "UPDATE uploads SET attempts=attempts+1, updated_at=? "
                "WHERE topic_root=? AND old_msg_id=? AND status IN "
                "('slot','slot_reserved')",
                (now, msg.topic_root, msg.old_msg_id))
            self.db.execute("COMMIT")
        except Exception:
            self.db.execute("ROLLBACK"); raise

    def revert_slot_row(self, slot_claim, msg, now=None):
        """Rollback one row to pending. CONTRACT: caller has already
        deleted the dummy/edited message and verified it gone (or
        the row was only reserved, nothing created). Ledger cannot
        verify Telegram; reverting a live dummy would orphan it and
        break order on re-append."""
        now = time.time() if now is None else _finite("now", now)
        self.db.execute("BEGIN IMMEDIATE")
        try:
            row = self._slot_row_checked(slot_claim, msg, now)
            if row["status"] not in ("slot", "slot_reserved", "done"):
                raise HeadOfLineError(
                    f"cannot revert slot row in status {row['status']}")
            self.db.execute(
                "UPDATE uploads SET status='pending', new_msg_id=NULL, "
                "placeholder=0, kind=CASE WHEN media_kind IN "
                "('video','document','photo','audio','animation') "
                "THEN media_kind ELSE kind END, slot_batch_id=NULL, "
                "slot_shard=NULL, slot_created_at=NULL, "
                "park_reason='', retry_after=NULL, updated_at=? "
                "WHERE topic_root=? AND old_msg_id=?",
                (now, msg.topic_root, msg.old_msg_id))
            self.db.execute("COMMIT")
            return True
        except Exception:
            self.db.execute("ROLLBACK"); raise

    def complete_slot_batch(self, batch_id, now=None):
        """Mark batch complete/aborted when no slot rows remain.
        Returns the state, or None while work remains."""
        now = time.time() if now is None else _finite("now", now)
        rows = self.slot_rows(batch_id)
        if any(r["status"] in ("slot", "slot_reserved") for r in rows):
            return None
        state = "complete" if rows and all(
            r["status"] == "done" for r in rows) else "aborted"
        self.db.execute(
            "UPDATE slot_batches SET state=?, updated_at=? "
            "WHERE batch_id=? AND state IN ('reserved','active')",
            (state, now, batch_id))
        return state


    # -- dispatch single lock ---------------------------------------------------
    def acquire_dispatch(self, holder, ttl_seconds, now=None) -> Optional[int]:
        """One lock for cron + panel Wave + trigger-now. CAS on expiry;
        returns fencing token or None. Old system had three unlocked doors."""
        if not isinstance(holder, str) or not holder:
            raise ValueError("holder must be a non-empty str")
        ttl_seconds = _finite("ttl_seconds", ttl_seconds)
        if ttl_seconds <= 0:
            raise ValueError("ttl_seconds must be > 0")
        now = time.time() if now is None else _finite("now", now)
        cur = self.db.execute(
            """UPDATE dispatch_lock SET holder=?, fencing_token=fencing_token+1,
                 expires_at=? WHERE id=1 AND expires_at<=?""",
            (holder, now + ttl_seconds, now))
        if cur.rowcount != 1:
            return None
        return self.db.execute(
            "SELECT fencing_token FROM dispatch_lock WHERE id=1").fetchone()[0]

    def assert_dispatch(self, holder, token, now=None) -> bool:
        """Check before EACH shard dispatch: an expired/stolen lock must
        stop the wave mid-loop, not just at acquisition."""
        if isinstance(token, bool) or not isinstance(token, int):
            return False
        now = time.time() if now is None else _finite("now", now)
        r = self.db.execute("SELECT holder,fencing_token,expires_at "
                            "FROM dispatch_lock WHERE id=1").fetchone()
        return bool(r and r[0] == holder and r[1] == token and r[2] > now)

    def release_dispatch(self, holder, token) -> bool:
        cur = self.db.execute(
            """UPDATE dispatch_lock SET holder=NULL, expires_at=0
               WHERE id=1 AND holder=? AND fencing_token=?""", (holder, token))
        return cur.rowcount == 1
