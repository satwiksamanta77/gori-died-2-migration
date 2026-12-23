"""Turso/libSQL deploy ledger for the Gori died fixed system.

LOCAL CODE ONLY. Nothing here has run against live Turso. Before the
first live write the runbook still requires, on a SCRATCH Turso DB:
insert-then-throw inside ``run_transaction`` leaves zero rows and an
unchanged cursor, kill-mid-bulk is all-or-nothing, and baton session
behaviour (below) matches this client's assumptions. Until that proof
exists, treat atomicity as designed, not proven.

Atomicity, exactly
------------------
``TursoClient`` speaks the libSQL HTTP pipeline protocol:
``POST {TURSO_URL}/v2/pipeline`` with a Bearer token read from the
environment variable NAMED ``TURSO_DB_TOKEN`` (value never logged,
never in ``repr``, never in an exception message). A transaction is
ONE pipeline session: the first request carries ``baton: null`` and
``BEGIN IMMEDIATE``; every later statement of the same logical
mutation is sent with the server-returned ``baton`` (and ``base_url``
if the server redirects the session), so all statements execute on
the same server-side connection inside the same SQLite transaction;
the unit ends with ``COMMIT`` (or ``ROLLBACK`` on any error) followed
by a ``close`` request that ends the session. Fencing check, row
writes and cursor update therefore commit or roll back together --
never the old panel behaviour of independent pipeline executes
chunked at 50 with no BEGIN/COMMIT. If the process dies mid-unit the
session close / baton expiry must roll the transaction back server
side; that is part of the scratch-DB proof still owed.

Retry: ``run_transaction(fn)`` retries the WHOLE unit, bounded, only
on busy/locked errors (``database is locked`` / ``SQLITE_BUSY``).
``fn`` must therefore be safe to re-run from scratch; every
``TursoLedger`` mutation is (it re-reads fencing/cursor state inside
the new transaction, settles via conflict-guarded upserts, and counts
only rows the successful attempt settled). A busy error surfacing at
COMMIT is ambiguous (the commit may have landed); re-running is safe
for these operations for the same reasons, and a re-claim simply
mints a newer fencing token that invalidates the ambiguous one.
Non-busy errors are never retried. Single-statement CAS operations
(claim, heartbeat, release, dispatch) are one UPDATE ... RETURNING,
atomic without an explicit transaction.

Schema mapping (post-migration; see ../../turso/migration.sql)
--------------------------------------------------------------
Legacy names are KEPT in the DB; this layer aliases them:
``topics.old_root`` -> ``topic_root``, ``topics.new_topic_id`` ->
``dest_topic_id``. ``allowed`` is computed, never stored:
``allowed = (closed = 1 AND skip = 0)``. ``allow_override`` is a
legacy panel flag and is deliberately NOT consulted: it must not make
a non-closed (General/open/chat) topic claimable, and a skipped topic
stays unclaimable until ``skip`` itself is cleared by an approved
panel action. The raw flag is still returned in topic dicts so the
panel can display it. Legacy upload statuses ``pending``/``failed``
are unsettled (the 678 pending rows are adoptable intent); settled is
``done``/``dead``/``skipped`` exactly as the sqlite reference ledger.
A NULL ``lease_expires_at`` means unclaimed or a pre-migration stale
claim (3 known); claiming is a single atomic UPDATE, so two racers
cannot both win, and every post-migration claim sets a real lease.

Quota / rows-read design
------------------------
Turso bills rows read, and this DB's history includes a 5.1B
rows/day full-scan incident, so every hot-path statement here is an
indexed probe, never a scan:
  * topic / upload point reads: PK (``old_root``) and the unique
    ``(topic_root, old_msg_id)`` index; explicit column lists, no
    ``SELECT *``, and captions/file names only in the single-row
    ``upload()`` read, never in list/status paths.
  * ``known_new_ids``: ``SELECT DISTINCT new_msg_id`` on the partial
    ``(topic_root, new_msg_id)`` index (sibling-collapse aware: even
    if duplicate rows somehow remain, the set dedupes).
  * bulk identity checks: two indexed probes (``old_msg_id IN (...)``
    on the unique index, ``new_msg_id IN (...)`` on the partial
    index), never one OR query and never a topic scan; chunked
    multi-row upserts of <=60 rows (14 cols x 60 = 840 bound params,
    under the 999 default; verify live) with ``RETURNING`` counting.
  * head-of-line: manifest PK seek over ``(cursor, furthest)`` with
    ``NOT EXISTS`` settled probes (collapse-aware), ``LIMIT 21``;
    ``first_unsettled`` is ``LIMIT 1``. In-order work probes ~nothing.
  * ``pending_topics`` / ``pending_uploads`` require an explicit
    ``limit`` (1..500) and use the topics pending index plus indexed
    EXISTS probes; topics are ~126 rows, uploads are never scanned.
  * Whole-topic reads (``uploads_light``/``uploads_map``/
    ``manifest_unsettled``/``checkpoint``) are per-wave prefetches on
    the ``(topic_root, status, old_msg_id)`` covering index with
    light columns only; pass ``limit`` to bound them. They replace
    per-message point queries, which is the quota win.
Migration-time scans (collapse export, dup checks) are one-off,
frozen-window operations and are labelled as such in migration.sql.
"""
from __future__ import annotations

import base64
import json
import math
import os
import time
import urllib.request
from contextlib import contextmanager
from dataclasses import dataclass, field
from typing import Callable, Iterable, Optional

from gori_fixed.models import Claim, FencingError, HeadOfLineError, SourceMessage

SETTLED = ("done", "dead", "skipped")
WRITABLE_SETTLED = ("done", "dead")
UNSETTLED = ("intent", "sent_unverified", "parked", "pending", "failed")
INT64_MAX = (1 << 63) - 1
BULK_MAX_ITEMS = 500
UPSERT_ROWS_PER_STATEMENT = 60  # 14 cols * 60 = 840 params < 999
MANIFEST_ROWS_PER_STATEMENT = 100  # 5 cols * 100 = 500 params
SCHEMA_VERSION = "gori-deploy-1"
EPOCH_KEY = "db_epoch"


def _pos_int(name, v):
    if isinstance(v, bool) or not isinstance(v, int) or v <= 0 or v > INT64_MAX:
        raise ValueError(f"{name} must be a positive int64, got {v!r}")
    return v


def _finite(name, v):
    if (isinstance(v, bool) or not isinstance(v, (int, float))
            or not math.isfinite(v)):
        raise ValueError(f"{name} must be a finite number, got {v!r}")
    return float(v)


def _limit(limit, default=None):
    if limit is None:
        return default
    if isinstance(limit, bool) or not isinstance(limit, int) or not 1 <= limit <= 5000:
        raise ValueError(f"limit must be an int in 1..5000, got {limit!r}")
    return limit


# --------------------------------------------------------------------------
# libSQL HTTP pipeline client
# --------------------------------------------------------------------------

class TursoError(RuntimeError):
    """Pipeline/transport failure. Message carries server error text and
    HTTP status only -- never the token, never bound argument values."""

    def __init__(self, message, *, busy=False, status=None):
        super().__init__(message)
        self.busy = busy
        self.status = status


def _is_busy(message):
    m = (message or "").lower()
    return ("busy" in m or "locked" in m or "sqlite_busy" in m
            or "database is locked" in m)


def encode_arg(v):
    """Python value -> libSQL typed pipeline argument."""
    if v is None:
        return {"type": "null"}
    if isinstance(v, bool):  # before int: bool is an int subclass
        return {"type": "integer", "value": "1" if v else "0"}
    if isinstance(v, int):
        if not -INT64_MAX - 1 <= v <= INT64_MAX:
            raise ValueError(f"integer arg out of int64 range: {v!r}")
        return {"type": "integer", "value": str(v)}
    if isinstance(v, float):
        if not math.isfinite(v):
            raise ValueError(f"float arg must be finite, got {v!r}")
        return {"type": "float", "value": v}
    if isinstance(v, str):
        return {"type": "text", "value": v}
    if isinstance(v, (bytes, bytearray)):
        return {"type": "blob",
                "base64": base64.b64encode(bytes(v)).decode("ascii")}
    raise ValueError(f"unsupported arg type: {type(v).__name__}")


def decode_value(v):
    """libSQL typed pipeline value -> Python value."""
    if not isinstance(v, dict) or "type" not in v:
        raise TursoError(f"malformed pipeline value: {type(v).__name__}")
    t = v["type"]
    if t == "null":
        return None
    if t == "integer":
        return int(v["value"])  # wire format is a decimal string
    if t == "float":
        return float(v["value"])
    if t == "text":
        return v["value"]
    if t == "blob":
        return base64.b64decode(v["base64"])
    raise TursoError(f"unknown pipeline value type: {t!r}")


@dataclass
class ExecuteResult:
    rows: list = field(default_factory=list)  # list[dict]
    rows_written: int = 0
    last_insert_rowid: Optional[int] = None

    def __iter__(self):
        return iter(self.rows)

    def __len__(self):
        return len(self.rows)

    def one(self):
        return self.rows[0] if self.rows else None


def _urllib_post(url, headers, payload, timeout):
    req = urllib.request.Request(
        url, data=json.dumps(payload).encode("utf-8"), method="POST",
        headers={"Content-Type": "application/json", **headers})
    try:
        with urllib.request.urlopen(req, timeout=timeout) as resp:
            return resp.status, json.loads(resp.read().decode("utf-8"))
    except urllib.error.HTTPError as e:  # body may carry error text only
        try:
            return e.code, json.loads(e.read().decode("utf-8"))
        except Exception:
            return e.code, {}


class _Session:
    """One pipeline session (baton). Statements run on the same
    server-side connection; used for interactive transactions."""

    def __init__(self, client):
        self._client = client
        self._baton = None
        self._base_url = client.base_url
        self._closed = False

    def execute(self, sql, args=()):
        if self._closed:
            raise TursoError("pipeline session already closed")
        payload = {"baton": self._baton, "requests": [
            {"type": "execute",
             "stmt": {"sql": sql, "args": [encode_arg(a) for a in args]}}]}
        status, body = self._client._post(self._base_url, payload)
        self._absorb(body)
        return self._client._parse_execute(status, body)

    def _absorb(self, body):
        if isinstance(body, dict):
            if "baton" in body:
                self._baton = body["baton"]
            if body.get("base_url"):
                self._base_url = body["base_url"].rstrip("/")

    def close(self):
        if self._closed:
            return
        self._closed = True
        try:
            self._client._post(self._base_url, {
                "baton": self._baton, "requests": [{"type": "close"}]})
        except Exception:
            pass  # session expiry server-side is the backstop
        self._baton = None


class TursoClient:
    """Minimal libSQL HTTP pipeline client.

    ``http_post(url, headers, payload) -> (status, body_dict)`` is
    injectable for tests. The default uses urllib. ``base_url`` is the
    database URL (env name ``TURSO_URL`` by convention at call sites);
    the token comes from env ``TURSO_DB_TOKEN`` unless passed
    explicitly by a caller that already holds it -- it is stored only
    to build the Authorization header and is never logged.
    """

    def __init__(self, base_url=None, token=None, http_post=None,
                 timeout=30.0, max_txn_retries=3, sleep=time.sleep):
        base_url = base_url or os.environ.get("TURSO_URL", "")
        if not base_url:
            raise ValueError("TURSO_URL not set (env name only; no value logged)")
        self.base_url = base_url.rstrip("/")
        self._token = token if token is not None else os.environ.get(
            "TURSO_DB_TOKEN", "")
        if not self._token and http_post is None:
            raise ValueError(
                "TURSO_DB_TOKEN not set (env name only; no value logged)")
        self._http_post = http_post
        self.timeout = timeout
        if isinstance(max_txn_retries, bool) or not isinstance(
                max_txn_retries, int) or not 0 <= max_txn_retries <= 10:
            raise ValueError("max_txn_retries must be an int in 0..10")
        self.max_txn_retries = max_txn_retries
        self._sleep = sleep

    def __repr__(self):
        return f"TursoClient(base_url={self.base_url!r}, token=<redacted>)"

    def _post(self, base_url, payload):
        url = f"{base_url}/v2/pipeline"
        headers = {"Authorization": f"Bearer {self._token}"}
        if self._http_post is not None:
            return self._http_post(url, headers, payload)
        return _urllib_post(url, headers, payload, self.timeout)

    @staticmethod
    def _parse_execute(status, body):
        if status != 200 or not isinstance(body, dict):
            msg = ""
            if isinstance(body, dict):
                msg = str(body.get("error") or body.get("message") or "")[:300]
            raise TursoError(f"pipeline HTTP {status}: {msg}",
                             busy=_is_busy(msg), status=status)
        results = body.get("results") or []
        if not results:
            raise TursoError("pipeline response had no results")
        first = results[0]
        if first.get("type") == "error":
            msg = str((first.get("error") or {}).get("message", ""))[:500]
            raise TursoError(f"pipeline execute error: {msg}",
                             busy=_is_busy(msg))
        result = ((first.get("response") or {}).get("result") or {})
        cols = [c.get("name") for c in result.get("cols") or []]
        rows = [dict(zip(cols, (decode_value(v) for v in row)))
                for row in result.get("rows") or []]
        rowid = result.get("last_insert_rowid")
        return ExecuteResult(
            rows=rows,
            rows_written=int(result.get("affected_row_count") or 0),
            last_insert_rowid=int(rowid) if rowid is not None else None)

    def execute(self, sql, args=()):
        """One statement, its own short-lived session (autocommit).
        Returns ExecuteResult(rows=[dict, ...], rows_written=n)."""
        session = _Session(self)
        try:
            return session.execute(sql, args)
        finally:
            session.close()

    @contextmanager
    def transaction(self):
        """Interactive transaction context: BEGIN IMMEDIATE ... COMMIT,
        ROLLBACK on error, session closed either way. No retry here --
        a context body cannot be re-run; use run_transaction for the
        bounded busy/locked whole-unit retry."""
        session = _Session(self)
        try:
            session.execute("BEGIN IMMEDIATE")
            try:
                yield session
            except BaseException:
                try:
                    session.execute("ROLLBACK")
                except Exception:
                    pass  # close/expiry rolls back server-side
                raise
            session.execute("COMMIT")
        finally:
            session.close()

    def run_transaction(self, fn: Callable):
        """Run ``fn(session)`` in one transaction; on busy/locked,
        retry the WHOLE unit up to max_txn_retries times with short
        backoff. Any other error propagates after rollback."""
        attempt = 0
        while True:
            try:
                with self.transaction() as session:
                    return fn(session)
            except TursoError as e:
                if not e.busy or attempt >= self.max_txn_retries:
                    raise
                attempt += 1
                self._sleep(min(0.05 * (2 ** attempt), 1.0))


# --------------------------------------------------------------------------
# Ledger over the post-migration legacy schema
# --------------------------------------------------------------------------

_TOPIC_COLS = (
    "old_root AS topic_root, old_root, title, new_topic_id AS dest_topic_id, "
    "new_topic_id, dest_title, closed, skip, allow_override, "
    "(closed = 1 AND skip = 0) AS allowed, COALESCE(cursor, 0) AS cursor, "
    "top_msg, claimed_by, claimed_at, fencing_token, lease_expires_at, "
    "status, park_old_msg_id, park_reason, retry_after, park_count")
_UPLOAD_COLS = (
    "id, topic_root, old_msg_id, idempotency_key, fingerprint, status, "
    "new_msg_id, placeholder, attempts, worker_id, fencing_token, "
    "file_name, size, caption, media_kind, park_reason, retry_after, "
    "updated_at")
_LIGHT_COLS = "old_msg_id, status, attempts, placeholder, new_msg_id"


class TursoLedger:
    """Engine-facing ledger; semantics mirror gori_fixed.ledger.Ledger
    (the sqlite reference), adapted to legacy column names and to
    sibling-collapse-aware probes. Target schema is POST-migration:
    run apply_migration() (approved, frozen) before first use."""

    def __init__(self, client: TursoClient):
        self.client = client

    @classmethod
    def from_env(cls, env=None):
        """Env NAMES only: TURSO_URL + TURSO_DB_TOKEN. Values never
        logged; missing names raise via TursoClient."""
        env = os.environ if env is None else env
        return cls(TursoClient(base_url=env.get("TURSO_URL", ""),
                               token=env.get("TURSO_DB_TOKEN", "")))

    # -- helpers -----------------------------------------------------------
    def _one(self, sql, args=()):
        return self.client.execute(sql, args).one()

    @staticmethod
    def _check_msg_topic(claim, msg):
        if not isinstance(msg, SourceMessage):
            raise ValueError("msg must be a SourceMessage")
        if msg.topic_root != claim.topic_root:
            raise ValueError("cross-topic write (IDOR): msg topic != claim topic")

    def _assert_fencing(self, session, claim, now):
        """Checked INSIDE the write transaction, same session."""
        t = session.execute(
            f"SELECT {_TOPIC_COLS} FROM topics WHERE old_root=?",
            (claim.topic_root,)).one()
        if (not t or t["claimed_by"] != claim.worker_id
                or t["fencing_token"] != claim.fencing_token
                or not t["lease_expires_at"] or t["lease_expires_at"] <= now):
            raise FencingError(
                f"stale claim topic={claim.topic_root} "
                f"worker={claim.worker_id} token={claim.fencing_token}")
        return t

    # -- topics / epoch ------------------------------------------------------
    def topic(self, topic_root):
        _pos_int("topic_root", topic_root)
        return self._one(
            f"SELECT {_TOPIC_COLS} FROM topics WHERE old_root=?",
            (topic_root,))

    def assert_epoch(self, expected):
        row = self._one("SELECT value FROM meta WHERE key=?", (EPOCH_KEY,))
        if row is None or row["value"] != str(expected):
            raise FencingError(
                f"DB epoch mismatch: ledger="
                f"{row['value'] if row else None!r} expected={expected!r}; "
                "refusing (split-brain guard)")

    def set_epoch(self, epoch):
        """Migration/runbook only, frozen window. Writes db_epoch; the
        sqlite reference used key 'epoch', so that key is mirrored for
        any tool still reading it."""
        for key in (EPOCH_KEY, "epoch"):
            self.client.execute(
                "INSERT INTO meta(key, value) VALUES (?, ?) "
                "ON CONFLICT(key) DO UPDATE SET value=excluded.value",
                (key, str(epoch)))

    def set_dest_mapping(self, topic_root, dest_topic_id, dest_title=""):
        """First writer wins (conditional UPDATE); a loser re-reads the
        winner. False also when dest already maps to another topic
        (partial unique index on new_topic_id, once created)."""
        _pos_int("topic_root", topic_root)
        _pos_int("dest_topic_id", dest_topic_id)
        if not isinstance(dest_title, str):
            raise ValueError("dest_title must be str")
        try:
            r = self.client.execute(
                "UPDATE topics SET new_topic_id=?, dest_title=? "
                "WHERE old_root=? AND new_topic_id IS NULL",
                (dest_topic_id, dest_title, topic_root))
        except TursoError as e:
            if "unique" in str(e).lower() or "constraint" in str(e).lower():
                return False
            raise
        return r.rows_written == 1

    def topic_create_intent(self, topic_root, title, random_id):
        _pos_int("topic_root", topic_root)
        _pos_int("random_id", random_id)
        if not isinstance(title, str) or not title:
            raise ValueError("title must be a non-empty str")

        def unit(s):
            s.execute(
                "INSERT OR IGNORE INTO topic_create_intents"
                "(topic_root, random_id, title) VALUES (?, ?, ?)",
                (topic_root, random_id, title))
            return s.execute(
                "SELECT topic_root, random_id, title, state, dest_topic_id "
                "FROM topic_create_intents WHERE topic_root=?",
                (topic_root,)).one()
        return self.client.run_transaction(unit)

    # -- claim / lease / fencing ---------------------------------------------
    def claim(self, topic_root, worker_id, lease_seconds, budget_seconds,
              now=None):
        _pos_int("topic_root", topic_root)
        if not isinstance(worker_id, str) or not worker_id:
            raise ValueError("worker_id must be a non-empty str")
        lease_seconds = _finite("lease_seconds", lease_seconds)
        budget_seconds = _finite("budget_seconds", budget_seconds)
        if lease_seconds <= 0 or budget_seconds < 0:
            raise ValueError("lease must be > 0 and budget >= 0")
        if budget_seconds >= lease_seconds:
            raise ValueError(
                f"budget {budget_seconds}s must be < lease {lease_seconds}s "
                "(old system: 48min budget > 40min lease, by design broken)")
        now = time.time() if now is None else _finite("now", now)
        # One atomic CAS: allowed (closed, not skipped), not quarantined,
        # lease free/expired/legacy-NULL. Fencing token increments per
        # claim, invalidating every earlier holder.
        row = self.client.execute(
            "UPDATE topics SET claimed_by=?, claimed_at=?, "
            "fencing_token=fencing_token+1, lease_expires_at=?, "
            "status='claimed' "
            "WHERE old_root=? AND closed=1 AND skip=0 "
            "AND COALESCE(status, 'open') != 'quarantined' "
            "AND (lease_expires_at IS NULL OR lease_expires_at <= ?) "
            "RETURNING fencing_token, lease_expires_at",
            (worker_id, now, now + lease_seconds, topic_root, now)).one()
        if row is None:
            return None
        return Claim(topic_root, worker_id, row["fencing_token"],
                     row["lease_expires_at"])

    def heartbeat(self, claim, lease_seconds, now=None):
        """Renew only if still owner AND lease unexpired: an expired
        owner cannot resurrect, a zombie token cannot renew."""
        lease_seconds = _finite("lease_seconds", lease_seconds)
        if lease_seconds <= 0:
            raise ValueError("lease_seconds must be > 0")
        now = time.time() if now is None else _finite("now", now)
        r = self.client.execute(
            "UPDATE topics SET lease_expires_at=? "
            "WHERE old_root=? AND claimed_by=? AND fencing_token=? "
            "AND lease_expires_at > ?",
            (now + lease_seconds, claim.topic_root, claim.worker_id,
             claim.fencing_token, now))
        return r.rows_written == 1

    def release(self, claim, flush_confirmed, now=None):
        """Release ONLY on confirmed flush; unconfirmed => quarantine
        (live owner only, so an expired zombie cannot block reclaim)."""
        now = time.time() if now is None else _finite("now", now)
        if not flush_confirmed:
            self.client.execute(
                "UPDATE topics SET status='quarantined' "
                "WHERE old_root=? AND claimed_by=? AND fencing_token=? "
                "AND lease_expires_at > ?",
                (claim.topic_root, claim.worker_id, claim.fencing_token,
                 now))
            return False
        r = self.client.execute(
            "UPDATE topics SET claimed_by=NULL, lease_expires_at=NULL, "
            "status='open' WHERE old_root=? AND claimed_by=? "
            "AND fencing_token=?",
            (claim.topic_root, claim.worker_id, claim.fencing_token))
        return r.rows_written == 1

    # -- intent / single-row state -------------------------------------------
    def begin_intent(self, claim, msg, now=None):
        """Ledger-first: intent row exists before any send. Re-adopts a
        prior unsettled row (incl. legacy pending/failed) under the
        current fencing token; a settled row is returned unchanged."""
        self._check_msg_topic(claim, msg)
        now = time.time() if now is None else _finite("now", now)

        def unit(s):
            self._assert_fencing(s, claim, now)
            row = s.execute(
                "INSERT INTO uploads (topic_root, old_msg_id, "
                "idempotency_key, fingerprint, status, worker_id, "
                "fencing_token, file_name, size, caption, media_kind, "
                "updated_at) VALUES (?, ?, ?, ?, 'intent', ?, ?, ?, ?, ?, "
                "?, ?) ON CONFLICT(topic_root, old_msg_id) DO UPDATE SET "
                "status=CASE WHEN uploads.status IN ('pending', 'failed') "
                "THEN 'intent' ELSE uploads.status END, "
                "worker_id=excluded.worker_id, "
                "fencing_token=excluded.fencing_token, "
                "updated_at=excluded.updated_at "
                "WHERE uploads.status IN ('intent', 'sent_unverified', "
                "'parked', 'pending', 'failed') "
                f"RETURNING {_UPLOAD_COLS}",
                (msg.topic_root, msg.old_msg_id, msg.idempotency_key,
                 msg.fingerprint, claim.worker_id, claim.fencing_token,
                 msg.file_name, msg.size, msg.caption,
                 getattr(msg, "media_kind", ""), now)).one()
            check = row or s.execute(
                f"SELECT {_UPLOAD_COLS} FROM uploads "
                "WHERE topic_root=? AND old_msg_id=?",
                (msg.topic_root, msg.old_msg_id)).one()
            if check is not None and check["fingerprint"] not in (
                    "", None, msg.fingerprint):
                raise HeadOfLineError(
                    f"intent conflict old_msg_id={msg.old_msg_id}: ledger "
                    "fingerprint differs from source; park")
            return check
        return self.client.run_transaction(unit)

    def upload(self, topic_root, old_msg_id):
        _pos_int("topic_root", topic_root)
        _pos_int("old_msg_id", old_msg_id)
        return self._one(
            f"SELECT {_UPLOAD_COLS} FROM uploads "
            "WHERE topic_root=? AND old_msg_id=? ORDER BY id DESC LIMIT 1",
            (topic_root, old_msg_id))

    def known_new_ids(self, topic_root):
        """Dest ids already ledgered in this topic (verify exclusion
        set). DISTINCT: sibling duplicates, if any survive, collapse."""
        _pos_int("topic_root", topic_root)
        return {r["new_msg_id"] for r in self.client.execute(
            "SELECT DISTINCT new_msg_id FROM uploads "
            "WHERE topic_root=? AND new_msg_id IS NOT NULL "
            "AND new_msg_id > 0", (topic_root,)).rows}

    def _fenced_update(self, claim, msg, sql, args, now):
        self._check_msg_topic(claim, msg)
        now = time.time() if now is None else _finite("now", now)

        def unit(s):
            self._assert_fencing(s, claim, now)
            return s.execute(sql, args(now)).rows_written
        return self.client.run_transaction(unit)

    def mark_sent_unverified(self, claim, msg, now=None):
        return self._fenced_update(
            claim, msg,
            "UPDATE uploads SET status='sent_unverified', "
            "attempts=attempts+1, updated_at=? "
            "WHERE topic_root=? AND old_msg_id=? "
            "AND status NOT IN ('done', 'dead', 'skipped')",
            lambda now: (now, msg.topic_root, msg.old_msg_id), now)

    def note_attempt(self, claim, msg, now=None):
        # Fenced: a zombie must not burn the new owner's attempt budget.
        return self._fenced_update(
            claim, msg,
            "UPDATE uploads SET attempts=attempts+1, updated_at=? "
            "WHERE topic_root=? AND old_msg_id=?",
            lambda now: (now, msg.topic_root, msg.old_msg_id), now)

    def park(self, claim, msg, now=None, reason="", retry_after=None):
        """Park-don't-skip: cursor does not advance, topic stays pending
        with reason + retry_after; other topics keep moving. Fenced."""
        self._check_msg_topic(claim, msg)
        if retry_after is not None:
            retry_after = _finite("retry_after", retry_after)
        now = time.time() if now is None else _finite("now", now)

        def unit(s):
            self._assert_fencing(s, claim, now)
            s.execute(
                "UPDATE uploads SET status='parked', park_reason=?, "
                "retry_after=?, updated_at=? WHERE topic_root=? "
                "AND old_msg_id=? "
                "AND status NOT IN ('done', 'dead', 'skipped')",
                (str(reason)[:500], retry_after, now,
                 msg.topic_root, msg.old_msg_id))
            s.execute(
                "UPDATE topics SET park_old_msg_id=?, park_reason=?, "
                "retry_after=?, park_count=park_count+1 WHERE old_root=?",
                (msg.old_msg_id, str(reason)[:500], retry_after,
                 claim.topic_root))
        return self.client.run_transaction(unit)

    # -- manifest / head-of-line ---------------------------------------------
    def register_manifest(self, claim, messages, now=None):
        """Record the source sequence (fenced, idempotent). Once a
        manifest exists, settling past an unsettled earlier manifest
        message is refused and cursor is the settled prefix."""
        now = time.time() if now is None else _finite("now", now)
        messages = list(messages)
        for m in messages:
            self._check_msg_topic(claim, m)

        def unit(s):
            t = self._assert_fencing(s, claim, now)
            # One indexed read of existing fingerprints for the ids in
            # this wave (not the whole manifest), conflict-check in
            # memory, insert only new rows, chunked.
            ids = sorted({m.old_msg_id for m in messages})
            existing = {}
            for i in range(0, len(ids), 400):
                chunk = ids[i:i + 400]
                marks = ",".join("?" * len(chunk))
                for r in s.execute(
                        "SELECT old_msg_id, fingerprint FROM source_manifest "
                        f"WHERE topic_root=? AND old_msg_id IN ({marks})",
                        (claim.topic_root, *chunk)).rows:
                    existing[r["old_msg_id"]] = r["fingerprint"]
            new_rows = []
            for m in messages:
                fp = existing.get(m.old_msg_id)
                if fp is None:
                    new_rows.append((m.topic_root, m.old_msg_id,
                                     m.fingerprint, m.kind,
                                     getattr(m, "media_kind", "")))
                    existing[m.old_msg_id] = m.fingerprint
                elif fp != m.fingerprint:
                    raise HeadOfLineError(
                        f"manifest conflict old_msg_id={m.old_msg_id}: "
                        "source content changed under a known id; park")
            for i in range(0, len(new_rows), MANIFEST_ROWS_PER_STATEMENT):
                chunk = new_rows[i:i + MANIFEST_ROWS_PER_STATEMENT]
                values = ", ".join(["(?, ?, ?, ?, ?)"] * len(chunk))
                s.execute(
                    "INSERT OR IGNORE INTO source_manifest (topic_root, "
                    "old_msg_id, fingerprint, kind, media_kind) "
                    f"VALUES {values}",
                    tuple(v for row in chunk for v in row))
            if new_rows and min(r[1] for r in new_rows) <= t["cursor"]:
                self._clamp_cursor_to_prefix(s, claim.topic_root)
            return len(new_rows)
        return self.client.run_transaction(unit)

    def _settled_exists(self):
        return ("NOT EXISTS (SELECT 1 FROM uploads u "
                "WHERE u.topic_root=m.topic_root "
                "AND u.old_msg_id=m.old_msg_id "
                "AND u.status IN ('done', 'dead', 'skipped'))")

    def _first_unsettled(self, ex, topic_root, after=None):
        sql = ("SELECT m.old_msg_id FROM source_manifest m "
               f"WHERE m.topic_root=? AND {self._settled_exists()}")
        args = [topic_root]
        if after is not None:
            sql += " AND m.old_msg_id > ?"
            args.append(after)
        row = ex.execute(sql + " ORDER BY m.old_msg_id LIMIT 1",
                         tuple(args)).one()
        return row["old_msg_id"] if row else None

    def first_unsettled(self, topic_root, after=None):
        _pos_int("topic_root", topic_root)
        return self._first_unsettled(self.client, topic_root, after)

    def manifest_unsettled(self, topic_root, after=None, limit=None):
        _pos_int("topic_root", topic_root)
        limit = _limit(limit)
        sql = ("SELECT m.old_msg_id FROM source_manifest m "
               f"WHERE m.topic_root=? AND {self._settled_exists()}")
        args = [topic_root]
        if after is not None:
            sql += " AND m.old_msg_id > ?"
            args.append(after)
        sql += " ORDER BY m.old_msg_id"
        if limit is not None:
            sql += " LIMIT ?"
            args.append(limit)
        return [r["old_msg_id"] for r in
                self.client.execute(sql, tuple(args)).rows]

    def _clamp_cursor_to_prefix(self, s, topic_root):
        head = self._first_unsettled(s, topic_root)
        if head is None:
            prefix = s.execute(
                "SELECT COALESCE(MAX(old_msg_id), 0) AS p "
                "FROM source_manifest WHERE topic_root=?",
                (topic_root,)).one()["p"]
        else:
            prefix = s.execute(
                "SELECT COALESCE(MAX(old_msg_id), 0) AS p "
                "FROM source_manifest WHERE topic_root=? AND old_msg_id < ?",
                (topic_root, head)).one()["p"]
        s.execute(
            "UPDATE topics SET cursor=MIN(COALESCE(cursor, 0), ?) "
            "WHERE old_root=?", (prefix, topic_root))
        return prefix

    # -- light reads -----------------------------------------------------------
    def uploads_light(self, topic_root, limit=None):
        _pos_int("topic_root", topic_root)
        limit = _limit(limit)
        sql = (f"SELECT {_LIGHT_COLS} FROM uploads WHERE topic_root=? "
               "ORDER BY old_msg_id")
        args = [topic_root]
        if limit is not None:
            sql += " LIMIT ?"
            args.append(limit)
        return self.client.execute(sql, tuple(args)).rows

    def uploads_map(self, topic_root, limit=None):
        """{old_msg_id: light row}, one indexed query per wave. If
        sibling rows somehow remain, the settled/latest row wins."""
        out = {}
        rank = {"done": 3, "dead": 2, "skipped": 1}
        for r in self.uploads_light(topic_root, limit=limit):
            prior = out.get(r["old_msg_id"])
            if prior is None or rank.get(r["status"], 0) >= rank.get(
                    prior["status"], 0):
                out[r["old_msg_id"]] = r
        return out

    # -- confirm / bulk ---------------------------------------------------------
    def confirm(self, claim, msg, new_msg_id, status="done",
                placeholder=False, now=None):
        """Settle one row + advance cursor, one transaction. True only
        if this call settled it; idempotent replay returns False."""
        return self.bulk_apply(claim, [{
            "msg": msg, "new_msg_id": new_msg_id, "status": status,
            "placeholder": placeholder, "cursor": msg.old_msg_id}],
            now=now)["settled"] == 1

    def bulk_apply(self, claim, items: Iterable[dict], now=None):
        """Atomic ledger+cursor: all items or none, fencing checked
        inside. Cursor = MAX(current, max over ALL items incl.
        already-seen), clamped to the settled manifest prefix when a
        manifest exists; settling past an unsettled head is refused
        (whole bulk rolls back). Counters count only rows this call
        settled, so retries/in-batch duplicates cannot double-count."""
        items = list(items)
        if len(items) > BULK_MAX_ITEMS:
            raise ValueError(f"bulk too large: {len(items)} > {BULK_MAX_ITEMS}")
        t0 = self.topic(claim.topic_root)
        seen_old, seen_new = {}, {}
        for it in items:  # validate everything before opening the txn
            if not isinstance(it, dict) or set(it) - {
                    "msg", "new_msg_id", "status", "placeholder", "cursor"}:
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
            if t0 and t0["top_msg"] and cur_v > t0["top_msg"]:
                raise ValueError("cursor beyond top_msg seals the topic")
            identity = (nid, status, placeholder, msg.fingerprint)
            prior = seen_old.get(msg.old_msg_id)
            if prior is not None and prior != identity:
                raise ValueError(
                    f"conflicting duplicate old_msg_id={msg.old_msg_id} "
                    "in one bulk")
            seen_old[msg.old_msg_id] = identity
            other = seen_new.get(nid)
            if other is not None and other != msg.old_msg_id:
                raise ValueError(
                    f"new_msg_id={nid} claimed by two source messages")
            seen_new[nid] = msg.old_msg_id
        now = time.time() if now is None else _finite("now", now)

        def unit(s):
            t = self._assert_fencing(s, claim, now)
            if t["top_msg"]:
                for it in items:
                    if it.get("cursor", it["msg"].old_msg_id) > t["top_msg"]:
                        raise ValueError("cursor beyond top_msg seals the topic")
            has_manifest = None
            if items:
                old_ids = sorted({it["msg"].old_msg_id for it in items})
                new_ids = sorted({it["new_msg_id"] for it in items})
                om = ",".join("?" * len(old_ids))
                nm = ",".join("?" * len(new_ids))
                by_old = {}
                for r in s.execute(
                        "SELECT old_msg_id, fingerprint, new_msg_id, status "
                        f"FROM uploads WHERE topic_root=? "
                        f"AND old_msg_id IN ({om})",
                        (claim.topic_root, *old_ids)).rows:
                    by_old.setdefault(r["old_msg_id"], []).append(r)
                # F4: one dest copy, one source row IN THIS TOPIC. A
                # new_msg_id already owned by another old_msg_id here
                # can never settle this row; same-row replay is fine.
                # (Reference ledger also checks cross-topic; the unique
                # index and legacy shared rows are per-topic, so this
                # layer enforces the per-topic rule -- see report.)
                for r in s.execute(
                        "SELECT old_msg_id, new_msg_id FROM uploads "
                        f"WHERE topic_root=? AND new_msg_id IN ({nm})",
                        (claim.topic_root, *new_ids)).rows:
                    if r["old_msg_id"] not in seen_old or \
                            seen_new.get(r["new_msg_id"]) != r["old_msg_id"]:
                        raise ValueError(
                            f"new_msg_id={r['new_msg_id']} already owned by "
                            f"old_msg_id={r['old_msg_id']} in topic "
                            f"{claim.topic_root}")
                for it in items:
                    for row in by_old.get(it["msg"].old_msg_id, []):
                        if row["fingerprint"] not in (
                                "", None, it["msg"].fingerprint):
                            raise HeadOfLineError(
                                f"bulk conflict "
                                f"old_msg_id={it['msg'].old_msg_id}: ledger "
                                "fingerprint differs from source; park")
                has_manifest = s.execute(
                    "SELECT 1 AS x FROM source_manifest "
                    "WHERE topic_root=? LIMIT 1",
                    (claim.topic_root,)).one()
                if has_manifest:
                    in_manifest = {r["old_msg_id"] for r in s.execute(
                        "SELECT old_msg_id FROM source_manifest "
                        f"WHERE topic_root=? AND old_msg_id IN ({om})",
                        (claim.topic_root, *old_ids)).rows}
                    outside = [i for i in old_ids if i not in in_manifest]
                    if outside:
                        raise HeadOfLineError(
                            f"bulk items {outside} not in registered "
                            "manifest; park, do not settle unknown")
            settled = 0
            for i in range(0, len(items), UPSERT_ROWS_PER_STATEMENT):
                chunk = items[i:i + UPSERT_ROWS_PER_STATEMENT]
                values = ", ".join(
                    ["(?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)"] * len(chunk))
                args = []
                for it in chunk:
                    m = it["msg"]
                    args += [m.topic_root, m.old_msg_id, m.idempotency_key,
                             m.fingerprint, it.get("status", "done"),
                             it["new_msg_id"],
                             int(bool(it.get("placeholder"))),
                             claim.worker_id, claim.fencing_token,
                             m.file_name, m.size, m.caption,
                             getattr(m, "media_kind", ""), now]
                # Settled rows match neither branch (WHERE false) and
                # are never overwritten; RETURNING counts real settles.
                settled += len(s.execute(
                    "INSERT INTO uploads (topic_root, old_msg_id, "
                    "idempotency_key, fingerprint, status, new_msg_id, "
                    "placeholder, worker_id, fencing_token, file_name, "
                    "size, caption, media_kind, updated_at) "
                    f"VALUES {values} "
                    "ON CONFLICT(topic_root, old_msg_id) DO UPDATE SET "
                    "status=excluded.status, "
                    "new_msg_id=excluded.new_msg_id, "
                    "placeholder=excluded.placeholder, "
                    "worker_id=excluded.worker_id, "
                    "fencing_token=excluded.fencing_token, "
                    "updated_at=excluded.updated_at "
                    "WHERE uploads.status NOT IN ('done', 'dead', 'skipped') "
                    "RETURNING old_msg_id", tuple(args)).rows)
            applied_cursor = None
            if has_manifest:
                furthest = max(it["msg"].old_msg_id for it in items)
                holes = [r["old_msg_id"] for r in s.execute(
                    "SELECT m.old_msg_id FROM source_manifest m "
                    "WHERE m.topic_root=? AND m.old_msg_id > ? "
                    f"AND m.old_msg_id < ? AND {self._settled_exists()} "
                    "ORDER BY m.old_msg_id LIMIT 21",
                    (claim.topic_root, t["cursor"], furthest)).rows]
                if holes:
                    shown = holes[:20] + (["..."] if len(holes) > 20 else [])
                    raise HeadOfLineError(
                        f"head-of-line: cannot settle up to {furthest} "
                        f"while manifest {shown} unsettled; park, do not skip")
                head = self._first_unsettled(s, claim.topic_root,
                                             after=furthest)
                if head is None:
                    applied_cursor = s.execute(
                        "SELECT COALESCE(MAX(old_msg_id), 0) AS p "
                        "FROM source_manifest WHERE topic_root=?",
                        (claim.topic_root,)).one()["p"]
                    s.execute(
                        "UPDATE topics SET park_old_msg_id=NULL, "
                        "park_reason='', retry_after=NULL WHERE old_root=?",
                        (claim.topic_root,))
                else:
                    applied_cursor = s.execute(
                        "SELECT COALESCE(MAX(old_msg_id), 0) AS p "
                        "FROM source_manifest WHERE topic_root=? "
                        "AND old_msg_id < ?",
                        (claim.topic_root, head)).one()["p"]
            elif items:
                applied_cursor = max(
                    it.get("cursor", it["msg"].old_msg_id) for it in items)
            if applied_cursor is not None:
                s.execute(
                    "UPDATE topics SET cursor=MAX(COALESCE(cursor, 0), ?) "
                    "WHERE old_root=?", (applied_cursor, claim.topic_root))
            cursor = t["cursor"] if applied_cursor is None else max(
                t["cursor"], applied_cursor)
            return {"settled": settled,
                    "duplicates": len(items) - settled, "cursor": cursor}
        return self.client.run_transaction(unit)

    def supersede_placeholder(self, claim, msg, real_new_msg_id, now=None):
        """Dead-placeholder -> done(real) in one fenced txn; returns the
        placeholder id for verified deletion, or None."""
        self._check_msg_topic(claim, msg)
        _pos_int("real_new_msg_id", real_new_msg_id)
        now = time.time() if now is None else _finite("now", now)

        def unit(s):
            self._assert_fencing(s, claim, now)
            row = s.execute(
                f"SELECT {_UPLOAD_COLS} FROM uploads "
                "WHERE topic_root=? AND old_msg_id=?",
                (msg.topic_root, msg.old_msg_id)).one()
            if not row or row["status"] != "dead" or not row["placeholder"]:
                return None
            if real_new_msg_id == row["new_msg_id"]:
                raise ValueError("real copy id == placeholder id")
            clash = s.execute(
                "SELECT old_msg_id FROM uploads WHERE topic_root=? "
                "AND new_msg_id=? AND old_msg_id != ? LIMIT 1",
                (claim.topic_root, real_new_msg_id,
                 msg.old_msg_id)).one()
            if clash is not None:
                raise ValueError("real copy already claimed by another row")
            s.execute(
                "UPDATE uploads SET status='done', new_msg_id=?, "
                "placeholder=0, updated_at=? "
                "WHERE topic_root=? AND old_msg_id=?",
                (real_new_msg_id, now, msg.topic_root, msg.old_msg_id))
            return row["new_msg_id"]
        return self.client.run_transaction(unit)

    def checkpoint(self, topic_root, limit=None):
        _pos_int("topic_root", topic_root)
        limit = _limit(limit)
        t = self.topic(topic_root)
        sql = ("SELECT old_msg_id, status, attempts, placeholder, "
               "new_msg_id, park_reason, retry_after FROM uploads "
               "WHERE topic_root=? AND status IN ('intent', "
               "'sent_unverified', 'parked', 'pending', 'failed') "
               "ORDER BY old_msg_id")
        args = [topic_root]
        if limit is not None:
            sql += " LIMIT ?"
            args.append(limit)
        pending = self.client.execute(sql, tuple(args)).rows
        return {"cursor": t["cursor"] if t else 0, "pending": pending,
                "status": t["status"] if t else None}

    # -- dispatch single lock --------------------------------------------------
    def acquire_dispatch(self, holder, ttl_seconds, now=None):
        """CAS lock shared by cron + panel Wave + trigger-now. Returns
        the fencing token, or None if another door holds it."""
        if not isinstance(holder, str) or not holder:
            raise ValueError("holder must be a non-empty str")
        ttl_seconds = _finite("ttl_seconds", ttl_seconds)
        if ttl_seconds <= 0:
            raise ValueError("ttl_seconds must be > 0")
        now = time.time() if now is None else _finite("now", now)
        row = self.client.execute(
            "UPDATE dispatch_lock SET holder=?, "
            "fencing_token=fencing_token+1, expires_at=? "
            "WHERE id=1 AND expires_at <= ? RETURNING fencing_token",
            (holder, now + ttl_seconds, now)).one()
        return row["fencing_token"] if row else None

    def assert_dispatch(self, holder, token, now=None):
        if isinstance(token, bool) or not isinstance(token, int):
            return False
        now = time.time() if now is None else _finite("now", now)
        row = self._one(
            "SELECT holder, fencing_token, expires_at FROM dispatch_lock "
            "WHERE id=1")
        return bool(row and row["holder"] == holder
                    and row["fencing_token"] == token
                    and row["expires_at"] > now)

    def release_dispatch(self, holder, token):
        r = self.client.execute(
            "UPDATE dispatch_lock SET holder=NULL, expires_at=0 "
            "WHERE id=1 AND holder=? AND fencing_token=?", (holder, token))
        return r.rows_written == 1

    # -- pending work discovery --------------------------------------------------
    def pending_topics(self, limit, now=None):
        """Claimable topics with work left, oldest cursor first.
        Allowed, not quarantined, lease free, park backoff elapsed,
        and (cursor below top_msg, top unknown, or an unsettled upload
        / manifest hole exists -- the hole-below-cursor case)."""
        limit = _limit(limit)
        if limit is None or limit > 500:
            raise ValueError("pending_topics limit must be in 1..500")
        now = time.time() if now is None else _finite("now", now)
        return self.client.execute(
            f"SELECT {_TOPIC_COLS} FROM topics t "
            "WHERE t.closed=1 AND t.skip=0 "
            "AND COALESCE(t.status, 'open') != 'quarantined' "
            "AND (t.lease_expires_at IS NULL OR t.lease_expires_at <= ?) "
            "AND (t.retry_after IS NULL OR t.retry_after <= ?) "
            "AND (t.top_msg IS NULL OR COALESCE(t.cursor, 0) < t.top_msg "
            "OR EXISTS (SELECT 1 FROM uploads u "
            "WHERE u.topic_root=t.old_root AND u.status IN "
            "('intent', 'sent_unverified', 'parked', 'pending', 'failed')) "
            "OR EXISTS (SELECT 1 FROM source_manifest m "
            "WHERE m.topic_root=t.old_root AND NOT EXISTS "
            "(SELECT 1 FROM uploads u2 WHERE u2.topic_root=m.topic_root "
            "AND u2.old_msg_id=m.old_msg_id "
            "AND u2.status IN ('done', 'dead', 'skipped')))) "
            "ORDER BY COALESCE(t.cursor, 0), t.old_root LIMIT ?",
            (now, now, limit)).rows

    def pending_uploads(self, topic_root, limit):
        """Unsettled uploads in a topic (incl. legacy pending/failed),
        light columns, bounded."""
        _pos_int("topic_root", topic_root)
        limit = _limit(limit)
        if limit is None or limit > 500:
            raise ValueError("pending_uploads limit must be in 1..500")
        return self.client.execute(
            f"SELECT {_LIGHT_COLS}, park_reason, retry_after FROM uploads "
            "WHERE topic_root=? AND status IN ('intent', "
            "'sent_unverified', 'parked', 'pending', 'failed') "
            "ORDER BY old_msg_id LIMIT ?", (topic_root, limit)).rows


# --------------------------------------------------------------------------
# Migration runner (mirrors ../../turso/migration.sql)
# --------------------------------------------------------------------------

# ADD COLUMN is NOT idempotent in SQLite/libSQL: the runner checks
# PRAGMA table_info first and skips columns that already exist, which
# is what makes apply_migration safe to run twice. Columns that may
# already exist in legacy (fingerprint, file_name, ...) are listed
# anyway; the PRAGMA check makes that harmless.
TOPIC_ADD_COLUMNS = {
    "fencing_token": "INTEGER NOT NULL DEFAULT 0",
    "lease_expires_at": "REAL",
    "status": "TEXT NOT NULL DEFAULT 'open'",
    "dest_title": "TEXT NOT NULL DEFAULT ''",
    "park_old_msg_id": "INTEGER",
    "park_reason": "TEXT NOT NULL DEFAULT ''",
    "retry_after": "REAL",
    "park_count": "INTEGER NOT NULL DEFAULT 0",
}
UPLOAD_ADD_COLUMNS = {
    "idempotency_key": "TEXT",  # NULL when absent, never '' (unique idx)
    "fencing_token": "INTEGER NOT NULL DEFAULT 0",
    "attempts": "INTEGER NOT NULL DEFAULT 0",
    "placeholder": "INTEGER NOT NULL DEFAULT 0",
    "park_reason": "TEXT NOT NULL DEFAULT ''",
    "retry_after": "REAL",
    "media_kind": "TEXT NOT NULL DEFAULT ''",
    "file_name": "TEXT NOT NULL DEFAULT ''",
    "size": "INTEGER NOT NULL DEFAULT 0",
    "caption": "TEXT NOT NULL DEFAULT ''",
    "fingerprint": "TEXT NOT NULL DEFAULT ''",
    "updated_at": "REAL NOT NULL DEFAULT 0",
    "worker_id": "TEXT",
}
NEW_TABLES = [
    "CREATE TABLE IF NOT EXISTS source_manifest ("
    "topic_root INTEGER NOT NULL, old_msg_id INTEGER NOT NULL, "
    "fingerprint TEXT NOT NULL DEFAULT '', "
    "kind TEXT NOT NULL DEFAULT 'media', "
    "media_kind TEXT NOT NULL DEFAULT '', "
    "PRIMARY KEY (topic_root, old_msg_id))",
    "CREATE TABLE IF NOT EXISTS topic_create_intents ("
    "topic_root INTEGER PRIMARY KEY, random_id INTEGER NOT NULL, "
    "title TEXT NOT NULL, state TEXT NOT NULL DEFAULT 'intent', "
    "dest_topic_id INTEGER)",
    "CREATE TABLE IF NOT EXISTS dispatch_lock ("
    "id INTEGER PRIMARY KEY CHECK (id = 1), holder TEXT, "
    "fencing_token INTEGER NOT NULL DEFAULT 0, "
    "expires_at REAL NOT NULL DEFAULT 0)",
    "CREATE TABLE IF NOT EXISTS meta ("
    "key TEXT PRIMARY KEY, value TEXT NOT NULL)",
]
_STATUS_RANK = {"done": 5, "dead": 4, "skipped": 3, "failed": 2,
                "pending": 1}


def _table_columns(client, table):
    rows = client.execute(f"PRAGMA table_info({table})").rows
    return {r["name"] for r in rows}


def sibling_collapse_export(client):
    """Rows that sibling collapse WOULD remove (export for approval):
    one winner per (topic_root, old_msg_id) -- done > dead > skipped >
    failed > pending > other, then latest new_msg_id (the copy the
    site links to), then max id. Read-only. One-off frozen-window
    scan of duplicate groups only."""
    rows = client.execute(
        "SELECT id, topic_root, old_msg_id, new_msg_id, status FROM uploads "
        "WHERE (topic_root, old_msg_id) IN ("
        "SELECT topic_root, old_msg_id FROM uploads "
        "GROUP BY topic_root, old_msg_id HAVING COUNT(*) > 1) "
        "ORDER BY topic_root, old_msg_id, id").rows
    keep, removed = {}, []
    for r in rows:
        key = (r["topic_root"], r["old_msg_id"])
        score = (_STATUS_RANK.get(r["status"], 0), r["new_msg_id"] or 0,
                 r["id"])
        if key not in keep or score > keep[key][0]:
            if key in keep:
                removed.append(keep[key][1])
            keep[key] = (score, r)
        else:
            removed.append(r)
    return removed


def shared_new_export(client):
    """Excess rows sharing one (topic_root, new_msg_id): the 231-row
    legacy class. Keep site-linked/earliest: best status, then
    earliest old_msg_id (the source the copy belongs to), then
    earliest id. Export the rest; deleting them makes those
    old_msg_ids honestly missing again (re-copyable via manifest),
    which is why this is approval-gated, never automatic."""
    rows = client.execute(
        "SELECT id, topic_root, old_msg_id, new_msg_id, status FROM uploads "
        "WHERE new_msg_id IS NOT NULL AND new_msg_id > 0 "
        "AND (topic_root, new_msg_id) IN ("
        "SELECT topic_root, new_msg_id FROM uploads "
        "WHERE new_msg_id IS NOT NULL AND new_msg_id > 0 "
        "GROUP BY topic_root, new_msg_id HAVING COUNT(*) > 1) "
        "ORDER BY topic_root, new_msg_id, old_msg_id, id").rows
    keep, removed = {}, []
    for r in rows:
        key = (r["topic_root"], r["new_msg_id"])
        score = (_STATUS_RANK.get(r["status"], 0), -r["old_msg_id"],
                 -r["id"])
        if key not in keep or score > keep[key][0]:
            if key in keep:
                removed.append(keep[key][1])
            keep[key] = (score, r)
        else:
            removed.append(r)
    return removed


def _delete_ids(client, ids):
    def unit(s):
        n = 0
        for i in range(0, len(ids), 400):
            chunk = ids[i:i + 400]
            marks = ",".join("?" * len(chunk))
            n += s.execute(f"DELETE FROM uploads WHERE id IN ({marks})",
                           tuple(chunk)).rows_written
        return n
    return client.run_transaction(unit) if ids else 0


def apply_migration(client, *, approve_collapse=False,
                    approve_shared_new=False, epoch=None, now=None):
    """Idempotent migration runner. Safe to run twice: PRAGMA-checked
    ADD COLUMNs, IF NOT EXISTS tables/indexes, and collapse steps
    that find nothing the second time. Destructive steps are gated:
    sibling collapse and shared-new removal delete ONLY with the
    matching approve flag (after the export was reviewed); otherwise
    the export is returned and the dependent unique index is skipped
    and reported in ``blocked_indexes`` -- never silently forced.
    The topics.new_topic_id partial unique index is likewise created
    only when its duplicate check returns zero groups. Stale-claim
    cleanup clears only claims whose lease has actually expired.
    Frozen window + backup first; this function does not check that.
    """
    now = time.time() if now is None else _finite("now", now)
    report = {"added_columns": [], "created": [], "collapse_export": [],
              "shared_new_export": [], "collapsed": 0,
              "shared_new_removed": 0, "blocked_indexes": [],
              "stale_claims_cleared": 0}
    for table, adds in (("topics", TOPIC_ADD_COLUMNS),
                        ("uploads", UPLOAD_ADD_COLUMNS)):
        existing = _table_columns(client, table)
        if not existing:
            raise TursoError(f"migration: table {table} not found")
        for col, ddl in adds.items():
            if col not in existing:
                client.execute(f"ALTER TABLE {table} ADD COLUMN {col} {ddl}")
                report["added_columns"].append(f"{table}.{col}")
    for stmt in NEW_TABLES:
        client.execute(stmt)
    client.execute("INSERT OR IGNORE INTO dispatch_lock(id) VALUES (1)")
    client.execute(
        "INSERT INTO meta(key, value) VALUES ('schema_version', ?) "
        "ON CONFLICT(key) DO NOTHING", (SCHEMA_VERSION,))
    if epoch is not None:
        TursoLedger(client).set_epoch(epoch)

    # Collapse BEFORE unique indexes; export first, delete only approved.
    report["collapse_export"] = sibling_collapse_export(client)
    if report["collapse_export"] and approve_collapse:
        report["collapsed"] = _delete_ids(
            client, [r["id"] for r in report["collapse_export"]])
    report["shared_new_export"] = shared_new_export(client)
    if report["shared_new_export"] and approve_shared_new:
        report["shared_new_removed"] = _delete_ids(
            client, [r["id"] for r in report["shared_new_export"]])

    dup_siblings = client.execute(
        "SELECT COUNT(*) AS n FROM (SELECT 1 FROM uploads "
        "GROUP BY topic_root, old_msg_id HAVING COUNT(*) > 1)").one()["n"]
    dup_shared = client.execute(
        "SELECT COUNT(*) AS n FROM (SELECT 1 FROM uploads "
        "WHERE new_msg_id IS NOT NULL AND new_msg_id > 0 "
        "GROUP BY topic_root, new_msg_id HAVING COUNT(*) > 1)").one()["n"]
    dup_dest_topic = client.execute(
        "SELECT COUNT(*) AS n FROM (SELECT 1 FROM topics "
        "WHERE new_topic_id IS NOT NULL "
        "GROUP BY new_topic_id HAVING COUNT(*) > 1)").one()["n"]

    indexes = [
        ("uploads_idem_uq",
         "CREATE UNIQUE INDEX IF NOT EXISTS uploads_idem_uq "
         "ON uploads(idempotency_key) WHERE idempotency_key IS NOT NULL",
         None),
        ("uploads_topic_status",
         "CREATE INDEX IF NOT EXISTS uploads_topic_status "
         "ON uploads(topic_root, status, old_msg_id)", None),
        ("uploads_site",
         "CREATE INDEX IF NOT EXISTS uploads_site "
         "ON uploads(topic_root, old_msg_id, status, new_msg_id)", None),
        ("uploads_new_msg",
         "CREATE INDEX IF NOT EXISTS uploads_new_msg "
         "ON uploads(new_msg_id) WHERE new_msg_id IS NOT NULL", None),
        ("uploads_fp",
         "CREATE INDEX IF NOT EXISTS uploads_fp "
         "ON uploads(topic_root, fingerprint)", None),
        ("topics_pending",
         "CREATE INDEX IF NOT EXISTS topics_pending "
         "ON topics(skip, closed, cursor)", None),
        ("topics_claim",
         "CREATE INDEX IF NOT EXISTS topics_claim "
         "ON topics(closed, skip, lease_expires_at)", None),
        ("uploads_topic_old_uq",
         "CREATE UNIQUE INDEX IF NOT EXISTS uploads_topic_old_uq "
         "ON uploads(topic_root, old_msg_id)",
         dup_siblings),
        ("uploads_new_uq",
         "CREATE UNIQUE INDEX IF NOT EXISTS uploads_new_uq "
         "ON uploads(topic_root, new_msg_id) "
         "WHERE new_msg_id IS NOT NULL AND new_msg_id > 0",
         dup_shared),
        ("topics_new_topic_uq",
         "CREATE UNIQUE INDEX IF NOT EXISTS topics_new_topic_uq "
         "ON topics(new_topic_id) WHERE new_topic_id IS NOT NULL",
         dup_dest_topic),
    ]
    for name, stmt, blockers in indexes:
        if blockers:
            report["blocked_indexes"].append(
                {"index": name, "duplicate_groups": blockers})
            continue
        client.execute(stmt)
        report["created"].append(name)
    if dup_shared:
        # known_new_ids still needs its covering probe until the
        # unique index can exist.
        client.execute(
            "CREATE INDEX IF NOT EXISTS uploads_known_new "
            "ON uploads(topic_root, new_msg_id) "
            "WHERE new_msg_id IS NOT NULL")
        report["created"].append("uploads_known_new")

    report["stale_claims_cleared"] = client.execute(
        "UPDATE topics SET claimed_by=NULL, lease_expires_at=NULL, "
        "status='open' WHERE claimed_by IS NOT NULL "
        "AND lease_expires_at IS NOT NULL AND lease_expires_at <= ? "
        "AND COALESCE(status, 'open') != 'quarantined'", (now,)).rows_written
    return report
