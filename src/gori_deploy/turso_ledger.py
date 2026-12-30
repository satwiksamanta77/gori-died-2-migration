"""Turso/libSQL deploy ledger for the Gori died fixed system.

Atomicity and transport resilience were proven live on scratch Turso
DBs (Gate 2 semantics 2026-12-23; Gate 1 client fix re-proof, see
../../docs/TURSOCLIENT-FIX-2026-12-23.md). Prod migration is a
separate gated step; nothing here writes prod by itself.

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

Retry (the live pipeline drops ~15-20% of requests AMBIGUOUSLY --
statement executed, response lost -- and baton streams die with
``404 stream not found`` / idle-transaction rollback; Gate 2):
  * Idempotent statements (reads, PRAGMA, CREATE/DROP ... IF
    [NOT] EXISTS, INSERT OR IGNORE, ON CONFLICT DO NOTHING, ALTER
    ADD COLUMN, DELETE by predicate, plus caller-asserted absolute
    updates) retry at statement level, bounded. An already-applied
    error on retry (duplicate column / already exists) is success.
  * Non-idempotent statements are NEVER blind-retried: an ambiguous
    drop raises ``TursoError(ambiguous=True)`` after exactly one send.
  * ``run_transaction(fn)`` retries the WHOLE unit, bounded, on
    busy/locked, transport drops, stream-not-found and idle-rollback.
    ``fn`` must be safe to re-run from scratch; every ``TursoLedger``
    mutation is (it re-reads fencing/cursor state inside the new
    transaction and settles via conflict-guarded upserts). A drop at
    COMMIT is ambiguous (the commit may have landed): re-running is
    safe for these operations, though settle counters may then report
    the replay as duplicates and attempt/park counters may count the
    landed attempt twice -- bounded counter inflation, never a
    duplicate row or a rewound cursor.
  * Single-statement CAS operations (claim, dispatch acquire,
    set_dest_mapping) reconcile by re-read after an ambiguous drop:
    if the row shows this caller's exact lease/holder/dest, the CAS
    landed and its fencing token is recovered from the row; blind
    retry would wrongly report "someone else holds it".
  * ``apply_migration`` reruns whole on a retryable failure (every
    step is PRAGMA/IF-NOT-EXISTS/export-gated idempotent).
Deterministic errors (constraint, fencing, validation, auth) are
never retried.

Schema mapping (post-migration; see ../../turso/migration.sql)
--------------------------------------------------------------
Legacy names are KEPT in the DB; this layer aliases them:
``topics.old_root`` -> ``topic_root``, ``topics.new_topic_id`` ->
``dest_topic_id``. ``allowed`` is computed, never stored, by
gori_fixed.topic_policy: not hard-skip, skip=0, and (closed=1 OR
allow_override=1 OR start-listed). ``allow_override`` is the panel
start flag, honoured again per user decision 2026-12-27; hard-skip
roots stay unclaimable even with allow_override=1, and a skipped
topic stays unclaimable until unskip (discovery auto-start after
dest mapping, or an approved panel action). Legacy upload statuses ``pending``/``failed``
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
import binascii
import http.client
import json
import math
import os
import re
import time
import urllib.error
import urllib.request
from contextlib import contextmanager
from dataclasses import dataclass, field
from typing import Callable, Iterable, Optional

from gori_fixed.models import (Claim, FencingError, HeadOfLineError,
                               LeaseLost, SlotClaim, SourceMessage)
from gori_fixed.topic_policy import allowed_sql, is_hard_skip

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
    HTTP status only -- never the token, never bound argument values.

    ``busy``: server asked us to back off (locked/busy/429).
    ``ambiguous``: the statement may have executed but the outcome is
    unknown (transport drop, 5xx, stream death at COMMIT).
    ``retryable``: safe to retry the whole unit / idempotent statement
    (busy, ambiguous, stream-not-found, idle-transaction rollback)."""

    def __init__(self, message, *, busy=False, status=None,
                 ambiguous=False, retryable=None):
        super().__init__(message)
        self.busy = busy
        self.status = status
        self.ambiguous = ambiguous
        self.retryable = (busy or ambiguous) if retryable is None \
            else retryable


def _is_busy(message):
    m = (message or "").lower()
    return ("busy" in m or "locked" in m or "sqlite_busy" in m
            or "database is locked" in m)


def _is_stream_dead(message):
    """Baton stream gone / interactive txn rolled back server-side.
    The transaction definitely did NOT commit; whole-unit retry is
    the only correct move (statement retry on a dead stream is not)."""
    m = (message or "").lower()
    return ("stream not found" in m or "idle for too long" in m
            or "retry the transaction" in m
            or "interactive transaction was rolled back" in m)


def _is_already_applied(message):
    m = (message or "").lower()
    return "duplicate column" in m or "already exists" in m


def _is_no_transaction(message):
    m = (message or "").lower()
    return ("no transaction" in m or "cannot commit" in m
            or "cannot rollback" in m)


_IDEMPOTENT_PREFIXES = (
    "SELECT", "PRAGMA", "EXPLAIN",
    "CREATE TABLE IF NOT EXISTS", "CREATE INDEX IF NOT EXISTS",
    "CREATE UNIQUE INDEX IF NOT EXISTS",
    "DROP TABLE IF EXISTS", "DROP INDEX IF EXISTS",
    "INSERT OR IGNORE", "DELETE ",
)


def _is_idempotent_sql(sql):
    """Conservative auto-classification for statement-level retry.
    Anything not provably replay-safe returns False; callers that know
    a statement is an absolute-value update pass idempotent=True.
    UPDATE is never auto-idempotent (fencing_token+1, attempts+1 and
    the CAS statements all live there)."""
    norm = " ".join((sql or "").split()).upper()
    if norm.startswith("WITH "):
        return not re.search(r"\b(INSERT|UPDATE|DELETE)\b", norm)
    if norm.startswith("ALTER TABLE") and "ADD COLUMN" in norm:
        return True  # retry yields duplicate-column == applied
    if norm.startswith("INSERT ") and "ON CONFLICT" in norm \
            and "DO NOTHING" in norm:
        return True
    return norm.startswith(_IDEMPOTENT_PREFIXES)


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
        # Live Turso returns UNPADDED base64 (Gate 2: b"\x00\x01" ->
        # "AAE", b64decode raised Incorrect padding). Pad to a
        # multiple of 4; padded input is unchanged by this.
        raw = v.get("base64") or ""
        raw += "=" * (-len(raw) % 4)
        try:
            return base64.b64decode(raw)
        except (binascii.Error, ValueError) as e:
            raise TursoError(f"malformed blob value: {e}") from e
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

    def execute(self, sql, args=(), idempotent=None):
        return self.execute_many([(sql, args)], idempotent=idempotent)[0]

    def execute_many(self, statements, idempotent=None):
        """Several statements in ONE pipeline request on this session.
        The live pipeline drops ~15-20% of REQUESTS and a lost baton
        response kills the stream, so request count -- not statement
        count -- decides a unit's survival; batching independent
        statements is the difference between a bulk unit succeeding
        ~7% and ~40% per attempt. Retry rule unchanged: only an
        all-idempotent batch retries on the same baton; anything else
        is sent exactly once and an ambiguous drop restarts the
        whole unit. Statements execute sequentially server-side; an
        error mid-batch raises (earlier statements are inside the
        caller's transaction and roll back with it)."""
        if self._closed:
            raise TursoError("pipeline session already closed")
        if idempotent is None:
            idempotent = all(_is_idempotent_sql(sql)
                             for sql, _args in statements)
        payload = {"baton": self._baton, "requests": [
            {"type": "execute",
             "stmt": {"sql": sql,
                      "args": [encode_arg(a) for a in args]}}
            for sql, args in statements]}
        attempt = 0
        while True:
            try:
                status, body = self._client._post(self._base_url, payload)
                self._absorb(body)
                return self._client._parse_results(
                    status, body, len(statements))
            except TursoError as e:
                if attempt and _is_already_applied(str(e)):
                    return [ExecuteResult() for _ in statements]
                if (not idempotent or not e.retryable
                        or _is_stream_dead(str(e))
                        or attempt >= self._client.max_statement_retries):
                    raise
                attempt += 1
                self._client.stats["statement_retries"] += 1
                payload["baton"] = self._baton
                self._client._sleep(min(0.1 * (2 ** attempt), 2.0))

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
    ``stats`` counts requests/drops/retries (no secrets, no SQL text)
    so a proof run can report exactly what the transport did.
    """

    def __init__(self, base_url=None, token=None, http_post=None,
                 timeout=30.0, max_txn_retries=20,
                 max_statement_retries=10, sleep=time.sleep):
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
        for name, v, hi in (("max_txn_retries", max_txn_retries, 30),
                            ("max_statement_retries",
                             max_statement_retries, 30)):
            if isinstance(v, bool) or not isinstance(v, int) \
                    or not 0 <= v <= hi:
                raise ValueError(f"{name} must be an int in 0..{hi}")
        self.max_txn_retries = max_txn_retries
        self.max_statement_retries = max_statement_retries
        self._sleep = sleep
        self.stats = {"requests": 0, "transport_drops": 0,
                      "stream_errors": 0, "statement_retries": 0,
                      "txn_retries": 0}

    def __repr__(self):
        return f"TursoClient(base_url={self.base_url!r}, token=<redacted>)"

    def _post(self, base_url, payload):
        """One pipeline POST via urllib (honours env egress proxies;
        a raw keep-alive http.client connection bypassed the VM proxy
        and failed TLS -- batching, not connection reuse, is the
        request-count fix). Transport failures become
        TursoError(ambiguous=True, retryable=True): the request may
        have executed, the response is simply unknown."""
        url = f"{base_url}/v2/pipeline"
        headers = {"Authorization": f"Bearer {self._token}"}
        self.stats["requests"] += 1
        try:
            if self._http_post is not None:
                return self._http_post(url, headers, payload)
            return _urllib_post(url, headers, payload, self.timeout)
        except TursoError:
            raise
        except (OSError, http.client.HTTPException,
                json.JSONDecodeError) as e:
            # RemoteDisconnected / URLError / timeout / truncated body.
            self.stats["transport_drops"] += 1
            raise TursoError(
                f"pipeline transport drop: {type(e).__name__}",
                ambiguous=True, retryable=True) from e

    @staticmethod
    def _parse_execute(status, body):
        return TursoClient._parse_results(status, body, 1)[0]

    @staticmethod
    def _parse_results(status, body, count):
        if status != 200 or not isinstance(body, dict):
            msg = ""
            if isinstance(body, dict):
                msg = str(body.get("error") or body.get("message") or "")[:300]
            stream_dead = _is_stream_dead(msg)
            ambiguous = status >= 500 or status == 429 or stream_dead
            raise TursoError(
                f"pipeline HTTP {status}: {msg}",
                busy=_is_busy(msg) or status == 429, status=status,
                ambiguous=ambiguous,
                retryable=ambiguous or _is_busy(msg))
        results = body.get("results") or []
        if len(results) < count:
            raise TursoError("pipeline response had too few results",
                             ambiguous=True, retryable=True)
        out = []
        for first in results[:count]:
            if first.get("type") == "error":
                msg = str((first.get("error") or {}).get(
                    "message", ""))[:500]
                stream_dead = _is_stream_dead(msg)
                raise TursoError(
                    f"pipeline execute error: {msg}",
                    busy=_is_busy(msg), ambiguous=stream_dead,
                    retryable=_is_busy(msg) or stream_dead)
            result = ((first.get("response") or {}).get("result") or {})
            cols = [c.get("name") for c in result.get("cols") or []]
            rows = [dict(zip(cols, (decode_value(v) for v in row)))
                    for row in result.get("rows") or []]
            rowid = result.get("last_insert_rowid")
            out.append(ExecuteResult(
                rows=rows,
                rows_written=int(result.get("affected_row_count") or 0),
                last_insert_rowid=(int(rowid)
                                   if rowid is not None else None)))
        return out

    def execute(self, sql, args=(), idempotent=None):
        """One autocommit statement (execute+close in ONE pipeline
        request). Idempotent statements retry bounded after ambiguous
        drops, each attempt a fresh session; already-applied on retry
        is success. Non-idempotent statements are sent exactly once
        and an ambiguous drop raises TursoError(ambiguous=True) for
        the caller to reconcile. Returns ExecuteResult."""
        if idempotent is None:
            idempotent = _is_idempotent_sql(sql)
        payload = {"baton": None, "requests": [
            {"type": "execute",
             "stmt": {"sql": sql, "args": [encode_arg(a) for a in args]}},
            {"type": "close"}]}
        attempt = 0
        while True:
            try:
                status, body = self._post(self.base_url, payload)
                return self._parse_execute(status, body)
            except TursoError as e:
                if attempt and _is_already_applied(str(e)):
                    return ExecuteResult()
                if (not idempotent or not e.retryable
                        or attempt >= self.max_statement_retries):
                    raise
                attempt += 1
                self.stats["statement_retries"] += 1
                self._sleep(min(0.1 * (2 ** attempt), 2.0))

    def open_session(self):
        """A session with BEGIN IMMEDIATE already executed. BEGIN
        establishment retries internally on fresh sessions: the unit
        body has not run yet, so an ambiguous BEGIN drop (orphan
        stream may hold the write lock until server idle-rollback;
        the next BEGIN queues behind it) is safe to retry here
        instead of consuming a whole-unit attempt."""
        attempt = 0
        while True:
            session = _Session(self)
            try:
                session.execute("BEGIN IMMEDIATE", idempotent=False)
                return session
            except TursoError as e:
                session.close()
                if not e.retryable \
                        or attempt >= self.max_statement_retries:
                    raise
                attempt += 1
                self.stats["statement_retries"] += 1
                self._sleep(min(0.25 * (2 ** attempt), 5.0))

    @contextmanager
    def transaction(self):
        """Interactive transaction context: BEGIN IMMEDIATE ... COMMIT,
        ROLLBACK on error, session closed either way. No whole-unit
        retry here -- a context body cannot be re-run; use
        run_transaction for that. A COMMIT whose response is lost is
        re-sent on the same session: success or no-transaction means
        it landed; stream death raises ambiguous for the caller."""
        session = self.open_session()
        try:
            try:
                yield session
            except BaseException:
                try:
                    session.execute("ROLLBACK", idempotent=False)
                except Exception:
                    pass  # close/expiry rolls back server-side
                raise
            try:
                session.execute("COMMIT", idempotent=False)
            except TursoError as e:
                if not e.ambiguous:
                    raise
                # Commit may have landed. Re-send on the same baton:
                # if it lands now, or the server says no transaction
                # is active, the unit is committed. Anything else
                # (stream dead) stays ambiguous -> whole-unit retry.
                try:
                    session.execute("COMMIT", idempotent=False)
                except TursoError as e2:
                    if not _is_no_transaction(str(e2)):
                        raise e from e2
        finally:
            session.close()

    def run_transaction(self, fn: Callable):
        """Run ``fn(session)`` in one transaction; on busy/locked,
        transport drop, stream-not-found or idle-rollback, retry the
        WHOLE unit up to max_txn_retries times with backoff. ``fn``
        must be safe to re-run from scratch (every TursoLedger unit
        is). Deterministic errors propagate after rollback."""
        attempt = 0
        while True:
            try:
                with self.transaction() as session:
                    return fn(session)
            except TursoError as e:
                if _is_stream_dead(str(e)):
                    self.stats["stream_errors"] += 1
                if not e.retryable or attempt >= self.max_txn_retries:
                    raise
                attempt += 1
                self.stats["txn_retries"] += 1
                self._sleep(min(0.25 * (2 ** attempt), 5.0))


# --------------------------------------------------------------------------
# Ledger over the post-migration legacy schema
# --------------------------------------------------------------------------

_TOPIC_COLS = (
    "old_root AS topic_root, old_root, title, new_topic_id AS dest_topic_id, "
    "new_topic_id, dest_title, closed, skip, allow_override, "
    + allowed_sql() + " AS allowed, COALESCE(cursor, 0) AS cursor, "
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
                (key, str(epoch)), idempotent=True)

    def set_dest_mapping(self, topic_root, dest_topic_id, dest_title=""):
        """First writer wins (conditional UPDATE); a loser re-reads the
        winner. False also when dest already maps to another topic
        (partial unique index on new_topic_id, once created). An
        ambiguous drop reconciles by re-read: dest == ours means the
        UPDATE landed (blind retry would report False)."""
        _pos_int("topic_root", topic_root)
        _pos_int("dest_topic_id", dest_topic_id)
        if not isinstance(dest_title, str):
            raise ValueError("dest_title must be str")
        saw_ambiguous = False
        for _attempt in range(10):
            try:
                r = self.client.execute(
                    "UPDATE topics SET new_topic_id=?, dest_title=? "
                    "WHERE old_root=? AND new_topic_id IS NULL",
                    (dest_topic_id, dest_title, topic_root),
                    idempotent=False)
            except TursoError as e:
                if "unique" in str(e).lower() \
                        or "constraint" in str(e).lower():
                    return False
                if e.busy and not e.ambiguous:
                    self.client._sleep(0.25)  # not landed; CAS again
                    continue
                if not e.ambiguous:
                    raise
                saw_ambiguous = True
                t = self.topic(topic_root)
                if t and t["dest_topic_id"] == dest_topic_id:
                    return True
                if t and t["dest_topic_id"] is not None:
                    return False
                continue  # not landed; CAS again
            if r.rows_written == 1:
                return True
            if saw_ambiguous:
                t = self.topic(topic_root)
                return bool(t and t["dest_topic_id"] == dest_topic_id)
            return False
        raise TursoError("set_dest_mapping: ambiguous after retries",
                         ambiguous=True, retryable=True)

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
              now=None, slot_recovery=False):
        """slot_recovery=True: explicit append-wave bypass past
        CREATED dummies only, validated by
        gori_fixed.slots.slot_recovery_refusal (mirror of sqlite
        Ledger.claim). Gate GORI_SLOT_RECOVERY_BYPASS default 0
        until audit; any other slot shape returns None."""
        if not isinstance(slot_recovery, bool):
            raise ValueError("slot_recovery must be bool")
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
        # claim, invalidating every earlier holder. The CAS is NOT
        # blind-retried (fencing_token+1, and a retry after a landed
        # claim returns no row): an ambiguous drop reconciles by
        # re-read -- claimed_by/claimed_at/lease exactly ours means
        # we hold it and the fencing token is recovered from the row.
        slot_rows = self.client.execute(
            "SELECT old_msg_id, status, new_msg_id FROM uploads "
            "WHERE topic_root=? AND status IN ('slot', 'slot_reserved') "
            "ORDER BY old_msg_id", (topic_root,)).rows
        recovery = False
        if slot_rows:
            if not slot_recovery:
                return None  # slot batch active: normal wave must
                # not race it (status quo)
            from gori_fixed.slots import slot_recovery_refusal
            t0 = self.topic(topic_root)
            if t0 is None:
                return None
            last_slot = max(r["old_msg_id"] for r in slot_rows)
            prefix_holes = [r["old_msg_id"] for r in
                            self.client.execute(
                "SELECT m.old_msg_id FROM source_manifest m "
                "LEFT JOIN uploads u ON u.topic_root=m.topic_root "
                "AND u.old_msg_id=m.old_msg_id "
                "WHERE m.topic_root=? AND m.old_msg_id<=? "
                "AND (u.status IS NULL OR u.status NOT IN "
                "('done', 'dead', 'skipped')) "
                "AND NOT (u.status='slot' AND u.new_msg_id>0) "
                "ORDER BY m.old_msg_id LIMIT 6",
                (topic_root, last_slot)).rows]
            prefix_holes += [r["old_msg_id"] for r in
                             self.client.execute(
                "SELECT old_msg_id FROM uploads WHERE topic_root=? "
                "AND old_msg_id<=? AND status IN ('intent', "
                "'sent_unverified', 'parked', 'pending', 'failed') "
                "ORDER BY old_msg_id LIMIT 6",
                (topic_root, last_slot)).rows]
            pending_row = self._one(
                "SELECT MIN(old_msg_id) AS p FROM uploads WHERE "
                "topic_root=? AND status IN ('intent', "
                "'sent_unverified', 'parked', 'pending', 'failed')",
                (topic_root,))
            # Slot tables exist iff slot mode was ever ensured; slot
            # rows without them is inconsistent state: refuse.
            if not self._one(
                    "SELECT name FROM sqlite_master WHERE "
                    "type='table' AND name='slot_claims'"):
                return None
            live_lease = bool(self._one(
                "SELECT 1 AS x FROM slot_claims sc "
                "JOIN slot_batches sb ON sb.batch_id=sc.batch_id "
                "WHERE sb.topic_root=? AND sc.worker_id IS NOT NULL "
                "AND sc.lease_expires_at>? LIMIT 1",
                (topic_root, now)))
            refusal = slot_recovery_refusal(
                slot_rows, t0["cursor"], sorted(set(prefix_holes)),
                pending_row["p"] if pending_row else None, live_lease)
            if refusal:
                return None
            recovery = True
        expires = now + lease_seconds
        saw_ambiguous = False
        for _attempt in range(10):
            try:
                row = self.client.execute(
                    "UPDATE topics SET claimed_by=?, claimed_at=?, "
                    "fencing_token=fencing_token+1, lease_expires_at=?, "
                    "status='claimed' "
                    "WHERE old_root=? AND " + allowed_sql()
                    + " AND new_topic_id IS NOT NULL "
                    "AND COALESCE(status, 'open') != 'quarantined' "
                    "AND (lease_expires_at IS NULL OR lease_expires_at <= ?) "
                    "RETURNING fencing_token, lease_expires_at",
                    (worker_id, now, expires, topic_root, now),
                    idempotent=False).one()
            except TursoError as e:
                if e.busy and not e.ambiguous:
                    self.client._sleep(0.25)  # not landed; CAS again
                    continue
                if not e.ambiguous:
                    raise
                saw_ambiguous = True
                row = None
            if row is not None:
                return Claim(topic_root, worker_id, row["fencing_token"],
                             row["lease_expires_at"],
                             slot_recovery=recovery)
            if not saw_ambiguous:
                return None  # clean CAS loss: held / not claimable
            t = self.topic(topic_root)
            if (t and t["claimed_by"] == worker_id
                    and t["claimed_at"] is not None
                    and abs(t["claimed_at"] - now) < 1e-6
                    and t["lease_expires_at"] is not None
                    and abs(t["lease_expires_at"] - expires) < 1e-6):
                return Claim(topic_root, worker_id, t["fencing_token"],
                             t["lease_expires_at"],
                             slot_recovery=recovery)
            if (t and t["lease_expires_at"] is not None
                    and t["lease_expires_at"] > now
                    and t["claimed_by"] != worker_id):
                return None  # a rival holds it
            # Not landed (or our lease already superseded): CAS again.
        raise TursoError("claim: ambiguous after retries",
                         ambiguous=True, retryable=True)

    def heartbeat(self, claim, lease_seconds, now=None):
        """Renew only if still owner AND lease unexpired: an expired
        owner cannot resurrect, a zombie token cannot renew."""
        lease_seconds = _finite("lease_seconds", lease_seconds)
        if lease_seconds <= 0:
            raise ValueError("lease_seconds must be > 0")
        now = time.time() if now is None else _finite("now", now)
        # Absolute lease value + owner/token guard: replay-safe.
        r = self.client.execute(
            "UPDATE topics SET lease_expires_at=? "
            "WHERE old_root=? AND claimed_by=? AND fencing_token=? "
            "AND lease_expires_at > ?",
            (now + lease_seconds, claim.topic_root, claim.worker_id,
             claim.fencing_token, now), idempotent=True)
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
                 now), idempotent=True)
            return False
        r = self.client.execute(
            "UPDATE topics SET claimed_by=NULL, lease_expires_at=NULL, "
            "status='open' WHERE old_root=? AND claimed_by=? "
            "AND fencing_token=?",
            (claim.topic_root, claim.worker_id, claim.fencing_token),
            idempotent=True)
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
                 getattr(msg, "media_kind", ""), now),
                idempotent=True).one()
            check = row or s.execute(
                f"SELECT {_UPLOAD_COLS} FROM uploads "
                "WHERE topic_root=? AND old_msg_id=?",
                (msg.topic_root, msg.old_msg_id)).one()
            if check is not None and check["status"] in (
                    "slot", "slot_reserved"):
                raise HeadOfLineError(
                    f"old_msg_id={msg.old_msg_id} is in a placeholder "
                    "slot batch; normal send refused")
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
            "AND status NOT IN ('done', 'dead', 'skipped', 'slot', 'slot_reserved')",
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
                "AND status NOT IN ('done', 'dead', 'skipped', 'slot', 'slot_reserved')",
                (str(reason)[:500], retry_after, now,
                 msg.topic_root, msg.old_msg_id), idempotent=True)
            # park_count increments only when the park target/reason
            # changes, so an ambiguous-drop replay cannot double-count.
            s.execute(
                "UPDATE topics SET park_count=park_count + CASE WHEN "
                "park_old_msg_id IS NOT ? OR park_reason != ? "
                "THEN 1 ELSE 0 END, park_old_msg_id=?, park_reason=?, "
                "retry_after=? WHERE old_root=?",
                (msg.old_msg_id, str(reason)[:500], msg.old_msg_id,
                 str(reason)[:500], retry_after, claim.topic_root),
                idempotent=True)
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
            new_rows, fill_rows = [], []
            for m in messages:
                fp = existing.get(m.old_msg_id)
                if fp is None:
                    new_rows.append((m.topic_root, m.old_msg_id,
                                     m.fingerprint, m.kind,
                                     getattr(m, "media_kind", "")))
                    existing[m.old_msg_id] = m.fingerprint
                elif fp == "":
                    # Expected-id row from register_expected_ids (B2):
                    # fingerprint unknown, not conflicting; fill it.
                    fill_rows.append(m)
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
            for m in fill_rows:
                s.execute(
                    "UPDATE source_manifest SET fingerprint=?, kind=?, "
                    "media_kind=? WHERE topic_root=? AND old_msg_id=? "
                    "AND fingerprint=''",
                    (m.fingerprint, m.kind,
                     getattr(m, "media_kind", ""),
                     m.topic_root, m.old_msg_id), idempotent=True)
            if new_rows and min(r[1] for r in new_rows) <= t["cursor"]:
                self._clamp_cursor_to_prefix(s, claim.topic_root)
            return len(new_rows)
        return self.client.run_transaction(unit)

    def register_expected_ids(self, claim, old_msg_ids, now=None):
        """B2 seam: manifest from pending ids BEFORE fetch, so an
        absent/wrong-topic fetch omission cannot erase the hole.
        fingerprint='' = unknown, filled by register_manifest when
        the real message arrives. Fenced, idempotent, schema-free.
        Mirrors gori_fixed.ledger.Ledger.register_expected_ids."""
        now = time.time() if now is None else _finite("now", now)
        ids = sorted({_pos_int("old_msg_id", i) for i in old_msg_ids})

        def unit(s):
            t = self._assert_fencing(s, claim, now)
            inserted = 0
            for i in range(0, len(ids), MANIFEST_ROWS_PER_STATEMENT):
                chunk = ids[i:i + MANIFEST_ROWS_PER_STATEMENT]
                values = ", ".join(["(?, ?, '', 'media', '')"] * len(chunk))
                r = s.execute(
                    "INSERT OR IGNORE INTO source_manifest (topic_root, "
                    f"old_msg_id, fingerprint, kind, media_kind) "
                    f"VALUES {values}",
                    tuple(v for x in chunk
                          for v in (claim.topic_root, x)))
                inserted += r.rows_written
            if ids and ids[0] <= t["cursor"]:
                self._clamp_cursor_to_prefix(s, claim.topic_root)
            return inserted
        return self.client.run_transaction(unit)

    def expected_fingerprint_counts(self, topic_root):
        """Full-topic expected fingerprint multiset (slice guarding).
        One count per old_msg_id across manifest + uploads; unknown
        ('') fingerprints excluded. Mirrors the sqlite reference."""
        _pos_int("topic_root", topic_root)
        rows = self.client.execute(
            """SELECT fp, COUNT(*) AS n FROM (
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
            (topic_root, topic_root)).rows
        return {r["fp"]: r["n"] for r in rows}

    # -- discovery apply primitives (gated caller: discovery.apply_plan)
    def insert_pending_ids(self, topic_root, items, now=None):
        """INSERT OR IGNORE pending rows for discovered ids; an id
        with any existing row inserts nothing. Returns inserted count.
        Post-migration uploads columns only; scratch-proof before any
        prod apply (discovery apply is gated + library-only)."""
        _pos_int("topic_root", topic_root)
        now = time.time() if now is None else _finite("now", now)
        rows = []
        for it in items:
            old = _pos_int("old_msg_id",
                           it["old_msg_id"] if isinstance(it, dict) else it)
            kind = it.get("media_kind", "") if isinstance(it, dict) else ""
            status = it.get("status", "pending") if isinstance(it, dict) \
                else "pending"
            if status not in ("pending", "skipped"):
                raise ValueError("discovery insert status must be "
                                 "pending or skipped")
            kind = kind[:32] if isinstance(kind, str) else ""
            size = it.get("size", 0) if isinstance(it, dict) else 0
            size = size if isinstance(size, int) and size > 0 else 0
            # kind/size MUST be non-NULL: topic_stats triggers compute
            # (status='done' AND kind='video'); kind NULL makes that
            # NULL and confirm-done fails NOT NULL (live 2026-12-27).
            rows.append((topic_root, old,
                         SourceMessage(topic_root, old).idempotency_key,
                         status, kind, kind, size, now))

        def unit(s):
            inserted = 0
            for i in range(0, len(rows), 100):
                chunk = rows[i:i + 100]
                values = ", ".join(
                    ["(?, ?, ?, '', ?, ?, ?, ?, ?)"] * len(chunk))
                r = s.execute(
                    "INSERT OR IGNORE INTO uploads (topic_root, "
                    "old_msg_id, idempotency_key, fingerprint, status, "
                    f"media_kind, kind, size, updated_at) VALUES {values}",
                    tuple(v for row in chunk for v in row))
                inserted += r.rows_written
            if inserted:
                # Clear empty parks only; never erase the auto_new
                # awaiting-dest marker (keeps topic scannable vs an
                # operator hold until dest-create + unskip lands).
                s.execute(
                    "UPDATE topics SET park_reason='', retry_after=NULL "
                    "WHERE old_root=? AND park_old_msg_id IS NULL "
                    "AND park_reason IN ('', 'empty_closed_topic', "
                    "'auto_empty_topic')",
                    (topic_root,), idempotent=True)
            return inserted
        return self.client.run_transaction(unit)

    def upsert_discovered_topic(self, topic_root, title, closed=True,
                                held=True, top_msg=None,
                                allow_override=0, park_reason=""):
        """Insert discovered topic (held=auto-park skip=1 with an
        auto_* park_reason, or held=False skip=0 empty auto-park) or
        refresh title/top_msg of a known one. Never flips skip/closed
        on an existing topic here. True only when a row inserted."""
        _pos_int("topic_root", topic_root)
        if not isinstance(title, str):
            raise ValueError("title must be str")
        if top_msg is not None:
            _pos_int("top_msg", top_msg)

        def unit(s):
            r = s.execute(
                "INSERT OR IGNORE INTO topics (old_root, title, closed, "
                "skip, allow_override, park_reason, top_msg) "
                "VALUES (?, ?, ?, ?, ?, ?, ?)",
                (topic_root, title, int(bool(closed)),
                 1 if held else 0, int(bool(allow_override)),
                 str(park_reason or "")[:500], top_msg))
            if r.rows_written == 1:
                return True
            s.execute(
                "UPDATE topics SET title=CASE WHEN ? != '' THEN ? "
                "ELSE title END, top_msg=CASE WHEN ? IS NULL "
                "THEN top_msg ELSE MAX(COALESCE(top_msg,0), ?) END "
                "WHERE old_root=?",
                (title, title, top_msg, top_msg, topic_root),
                idempotent=True)
            return False
        return self.client.run_transaction(unit)

    def unskip_topic(self, topic_root, allow_override=0):
        """Start a topic: skip=0, record allow_override, clear park.
        Refuses hard-skip roots outright."""
        _pos_int("topic_root", topic_root)
        if is_hard_skip(topic_root):
            return False
        r = self.client.execute(
            "UPDATE topics SET skip=0, "
            "allow_override=CASE WHEN ? THEN 1 ELSE allow_override END, "
            "park_reason='', retry_after=NULL WHERE old_root=?",
            (int(bool(allow_override)), topic_root), idempotent=True)
        return r.rows_written == 1

    def refresh_topic_closed(self, topic_root, closed):
        _pos_int("topic_root", topic_root)
        r = self.client.execute(
            "UPDATE topics SET closed=? WHERE old_root=?",
            (int(bool(closed)), topic_root), idempotent=True)
        return r.rows_written == 1

    def requeue_skipped_media(self, topic_root, old_msg_ids,
                              media_kind=""):
        """Skipped service row that now carries media -> pending.
        Only status='skipped' rows move; done/dead never."""
        _pos_int("topic_root", topic_root)
        moved = 0
        for old in old_msg_ids:
            _pos_int("old_msg_id", old)
            r = self.client.execute(
                "UPDATE uploads SET status='pending', media_kind=?, "
                "kind=? WHERE topic_root=? AND old_msg_id=? "
                "AND status='skipped'",
                (str(media_kind or "")[:32],
                 str(media_kind or "")[:32], topic_root, old),
                idempotent=True)
            moved += r.rows_written
        return moved

    def park_empty_topic(self, topic_root, reason="", now=None):
        _pos_int("topic_root", topic_root)
        now = time.time() if now is None else _finite("now", now)
        r = self.client.execute(
            "UPDATE topics SET park_reason=?, park_old_msg_id=NULL, "
            "retry_after=? WHERE old_root=?",
            (str(reason or "empty_closed_topic")[:500], now + 86400.0,
             topic_root), idempotent=True)
        return r.rows_written == 1

    def rename_topic(self, topic_root, new_title):
        _pos_int("topic_root", topic_root)
        if not isinstance(new_title, str) or not new_title:
            raise ValueError("new_title must be a non-empty str")
        r = self.client.execute(
            "UPDATE topics SET title=? WHERE old_root=?",
            (new_title, topic_root), idempotent=True)
        return r.rows_written == 1

    def update_topic_top_msg(self, topic_root, top_msg):
        _pos_int("topic_root", topic_root)
        _pos_int("top_msg", top_msg)
        r = self.client.execute(
            "UPDATE topics SET top_msg=MAX(COALESCE(top_msg,0), ?) "
            "WHERE old_root=?", (top_msg, topic_root), idempotent=True)
        return r.rows_written == 1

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
        # Lane A: manifest is slice-only; settled uploads before the
        # hole are also prefix (middle-hole topic cursor 61373 was
        # rewound to 0 by a 61252-only manifest slice).
        if head is not None:
            settled = s.execute(
                "SELECT COALESCE(MAX(old_msg_id), 0) AS p FROM uploads "
                "WHERE topic_root=? AND old_msg_id < ? "
                "AND status IN ('done', 'dead', 'skipped')",
                (topic_root, head)).one()["p"]
            prefix = max(prefix, settled)
        s.execute(
            "UPDATE topics SET cursor=MIN(COALESCE(cursor, 0), ?) "
            "WHERE old_root=?", (prefix, topic_root), idempotent=True)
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
        """Settle one row + advance cursor, one transaction. True if
        the row is settled with exactly this new_msg_id/status after
        the call -- including when an ambiguous COMMIT landed and the
        whole-unit retry reported it as a duplicate (settled=0);
        False when a different copy already settled the row."""
        result = self.bulk_apply(claim, [{
            "msg": msg, "new_msg_id": new_msg_id, "status": status,
            "placeholder": placeholder, "cursor": msg.old_msg_id}],
            now=now)
        if result["settled"] == 1:
            return True
        row = self.upload(msg.topic_root, msg.old_msg_id)
        return bool(row and row["status"] == status
                    and row["new_msg_id"] == new_msg_id)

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
            # Batched pipeline requests (see _Session.execute_many):
            # fencing + identity probes in ONE request, upsert chunks
            # in ONE, holes/prefix/cursor in ONE. Request count is
            # what the dropping transport kills.
            old_ids = sorted({it["msg"].old_msg_id for it in items})
            new_ids = sorted({it["new_msg_id"] for it in items})
            om = ",".join("?" * len(old_ids)) or "NULL"
            nm = ",".join("?" * len(new_ids)) or "NULL"
            reads = s.execute_many([
                (f"SELECT {_TOPIC_COLS} FROM topics WHERE old_root=?",
                 (claim.topic_root,)),
                ("SELECT old_msg_id, fingerprint, new_msg_id, status "
                 f"FROM uploads WHERE topic_root=? "
                 f"AND old_msg_id IN ({om})",
                 (claim.topic_root, *old_ids)),
                ("SELECT old_msg_id, new_msg_id FROM uploads "
                 f"WHERE topic_root=? AND new_msg_id IN ({nm})",
                 (claim.topic_root, *new_ids)),
                ("SELECT 1 AS x FROM source_manifest "
                 "WHERE topic_root=? LIMIT 1", (claim.topic_root,)),
                ("SELECT old_msg_id FROM source_manifest "
                 f"WHERE topic_root=? AND old_msg_id IN ({om})",
                 (claim.topic_root, *old_ids)),
            ])
            t = reads[0].one()
            if (not t or t["claimed_by"] != claim.worker_id
                    or t["fencing_token"] != claim.fencing_token
                    or not t["lease_expires_at"]
                    or t["lease_expires_at"] <= now):
                raise FencingError(
                    f"stale claim topic={claim.topic_root} "
                    f"worker={claim.worker_id} token={claim.fencing_token}")
            if t["top_msg"]:
                for it in items:
                    if it.get("cursor", it["msg"].old_msg_id) > t["top_msg"]:
                        raise ValueError("cursor beyond top_msg seals the topic")
            has_manifest = reads[3].one() if items else None
            if items:
                by_old = {}
                for r in reads[1].rows:
                    by_old.setdefault(r["old_msg_id"], []).append(r)
                # F4: one dest copy, one source row IN THIS TOPIC. A
                # new_msg_id already owned by another old_msg_id here
                # can never settle this row; same-row replay is fine.
                for r in reads[2].rows:
                    if r["old_msg_id"] not in seen_old or \
                            seen_new.get(r["new_msg_id"]) != r["old_msg_id"]:
                        raise ValueError(
                            f"new_msg_id={r['new_msg_id']} already owned by "
                            f"old_msg_id={r['old_msg_id']} in topic "
                            f"{claim.topic_root}")
                for it in items:
                    for row in by_old.get(it["msg"].old_msg_id, []):
                        if row["status"] in ("slot", "slot_reserved"):
                            raise HeadOfLineError(
                                f"old_msg_id={it['msg'].old_msg_id} "
                                "is a slot row; normal settle refused "
                                "(author shard edits dummy in place)")
                        if row["fingerprint"] not in (
                                "", None, it["msg"].fingerprint):
                            raise HeadOfLineError(
                                f"bulk conflict "
                                f"old_msg_id={it['msg'].old_msg_id}: ledger "
                                "fingerprint differs from source; park")
                if has_manifest:
                    in_manifest = {r["old_msg_id"] for r in reads[4].rows}
                    outside = [i for i in old_ids if i not in in_manifest]
                    if outside:
                        raise HeadOfLineError(
                            f"bulk items {outside} not in registered "
                            "manifest; park, do not settle unknown")
            upserts = []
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
                upserts.append((
                    "INSERT INTO uploads (topic_root, old_msg_id, "
                    "idempotency_key, fingerprint, status, new_msg_id, "
                    "placeholder, worker_id, fencing_token, file_name, "
                    "size, caption, media_kind, updated_at) "
                    f"VALUES {values} "
                    "ON CONFLICT(topic_root, old_msg_id) DO UPDATE SET "
                    "status=excluded.status, "
                    "new_msg_id=excluded.new_msg_id, "
                    "placeholder=excluded.placeholder, "
                    # Lane A: dead placeholder hidden from site/catalog
                    # (items query is status IN done/dead AND kind IN
                    # video/document/photo); supersede restores kind.
                    "kind=CASE WHEN excluded.placeholder=1 "
                    "THEN 'placeholder' ELSE uploads.kind END, "
                    "worker_id=excluded.worker_id, "
                    "fencing_token=excluded.fencing_token, "
                    "updated_at=excluded.updated_at "
                    "WHERE uploads.status NOT IN ('done', 'dead', 'skipped', 'slot', 'slot_reserved') "
                    "RETURNING old_msg_id", tuple(args)))
            settled = 0
            if upserts:
                settled = sum(len(r.rows)
                              for r in s.execute_many(upserts))
            applied_cursor = None
            if has_manifest:
                furthest = max(it["msg"].old_msg_id for it in items)
                # Settled-prefix computed in SQL so holes + prefix +
                # cursor + park-clear ride ONE request; a holes
                # refusal raises and the whole batch rolls back.
                prefix_sql = (
                    "(SELECT COALESCE(MAX(old_msg_id), 0) "
                    "FROM source_manifest WHERE topic_root=? "
                    "AND old_msg_id < COALESCE((SELECT MIN(m.old_msg_id) "
                    "FROM source_manifest m WHERE m.topic_root=? "
                    f"AND m.old_msg_id > ? AND {self._settled_exists()}), "
                    f"{INT64_MAX}))")
                # Slot-recovery: prefix is the settled prefix from
                # the cursor (first unsettled = dummy), never past
                # it. Non-recovery keeps the furthest-based prefix
                # (holes raise + roll back below either way).
                prefix_after = (t["cursor"] if getattr(
                    claim, "slot_recovery", False) else furthest)
                prefix_args = (claim.topic_root, claim.topic_root,
                               prefix_after)
                tail = s.execute_many([
                    ("SELECT m.old_msg_id, u.status, u.new_msg_id "
                     "FROM source_manifest m "
                     "LEFT JOIN uploads u "
                     "ON u.topic_root=m.topic_root "
                     "AND u.old_msg_id=m.old_msg_id "
                     "WHERE m.topic_root=? AND m.old_msg_id > ? "
                     "AND m.old_msg_id < ? "
                     "AND (u.status IS NULL OR u.status NOT IN "
                     "('done', 'dead', 'skipped')) "
                     "ORDER BY m.old_msg_id LIMIT 21",
                     (claim.topic_root, t["cursor"], furthest)),
                    (f"SELECT {prefix_sql} AS p", prefix_args),
                    ("UPDATE topics SET cursor=MAX(COALESCE(cursor, 0), "
                     f"{prefix_sql}) WHERE old_root=?",
                     (*prefix_args, claim.topic_root)),
                    ("UPDATE topics SET park_old_msg_id=NULL, "
                     "park_reason='', retry_after=NULL WHERE old_root=? "
                     "AND NOT EXISTS (SELECT 1 FROM source_manifest m "
                     "WHERE m.topic_root=? AND "
                     f"{self._settled_exists()})",
                     (claim.topic_root, claim.topic_root)),
                ], idempotent=True)
                hole_rows = tail[0].rows
                holes = [r["old_msg_id"] for r in hole_rows]
                dummy_holes = bool(holes) and getattr(
                    claim, "slot_recovery", False) and all(
                        r["status"] == "slot"
                        and isinstance(r["new_msg_id"], int)
                        and r["new_msg_id"] > 0 for r in hole_rows)
                if holes and not dummy_holes:
                    shown = holes[:20] + (["..."] if len(holes) > 20 else [])
                    raise HeadOfLineError(
                        f"head-of-line: cannot settle up to {furthest} "
                        f"while manifest {shown} unsettled; park, do not skip")
                applied_cursor = tail[1].one()["p"]
            elif items:
                applied_cursor = max(
                    it.get("cursor", it["msg"].old_msg_id) for it in items)
                s.execute(
                    "UPDATE topics SET cursor=MAX(COALESCE(cursor, 0), ?) "
                    "WHERE old_root=?", (applied_cursor, claim.topic_root),
                    idempotent=True)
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
                "placeholder=0, kind=CASE "
                "WHEN media_kind IN ('video','document','photo') "
                "THEN media_kind WHEN kind='placeholder' "
                "THEN 'document' ELSE kind END, updated_at=? "
                "WHERE topic_root=? AND old_msg_id=?",
                (real_new_msg_id, now, msg.topic_root, msg.old_msg_id),
                idempotent=True)
            return row["new_msg_id"]
        return self.client.run_transaction(unit)

    def checkpoint(self, topic_root, limit=None):
        _pos_int("topic_root", topic_root)
        limit = _limit(limit)
        t = self.topic(topic_root)
        sql = ("SELECT old_msg_id, status, attempts, placeholder, "
               "new_msg_id, park_reason, retry_after FROM uploads "
               "WHERE topic_root=? AND status IN ('intent', "
               "'sent_unverified', 'parked', 'pending', 'failed', "
               "'slot', 'slot_reserved') "
               "ORDER BY old_msg_id")
        args = [topic_root]
        if limit is not None:
            sql += " LIMIT ?"
            args.append(limit)
        pending = self.client.execute(sql, tuple(args)).rows
        return {"cursor": t["cursor"] if t else 0, "pending": pending,
                "status": t["status"] if t else None}

    # -- placeholder slots (multi-shard append, default off) -------------
    # Slot DDL runs ONLY from slot methods (operator-gated slot mode):
    # normal waves never reference slot tables/columns, so pushing
    # this code cannot break a running append wave against a DB that
    # has not had the slot schema ensured yet. The one normal-path
    # guard (claim refuses a topic with slot rows) reads only the
    # pre-existing uploads.status column.
    _SLOT_COLS = ("old_msg_id, status, attempts, placeholder, "
                  "new_msg_id, fingerprint, slot_batch_id, slot_shard, "
                  "slot_created_at, park_reason, retry_after")

    def ensure_slot_schema(self):
        cols = {r["name"] for r in self.client.execute(
            "PRAGMA table_info(uploads)").rows}
        for col, ddl in (("slot_batch_id", "TEXT"),
                         ("slot_shard", "INTEGER"),
                         ("slot_created_at", "REAL")):
            if col not in cols:
                self.client.execute(
                    f"ALTER TABLE uploads ADD COLUMN {col} {ddl}",
                    idempotent=False)
        self.client.execute(
            "CREATE TABLE IF NOT EXISTS slot_batches ("
            "batch_id TEXT PRIMARY KEY, topic_root INTEGER NOT NULL, "
            "first_old_msg_id INTEGER NOT NULL, "
            "last_old_msg_id INTEGER NOT NULL, "
            "shard_count INTEGER NOT NULL, "
            "state TEXT NOT NULL DEFAULT 'reserved', "
            "created_at REAL NOT NULL DEFAULT 0, "
            "updated_at REAL NOT NULL DEFAULT 0)", idempotent=True)
        self.client.execute(
            "CREATE TABLE IF NOT EXISTS slot_claims ("
            "batch_id TEXT NOT NULL, shard INTEGER NOT NULL, "
            "worker_id TEXT, fencing_token INTEGER NOT NULL DEFAULT 0, "
            "lease_expires_at REAL, PRIMARY KEY (batch_id, shard))",
            idempotent=True)

    def _assert_slot_fencing(self, s, slot_claim, now):
        rows = s.execute_many([
            ("SELECT * FROM slot_claims WHERE batch_id=? AND shard=?",
             (slot_claim.batch_id, slot_claim.shard)),
            ("SELECT * FROM slot_batches WHERE batch_id=?",
             (slot_claim.batch_id,))])
        r, b = rows[0].one(), rows[1].one()
        if (not r or not b or b["state"] not in ("reserved", "active")
                or r["worker_id"] != slot_claim.worker_id
                or r["fencing_token"] != slot_claim.fencing_token
                or not r["lease_expires_at"]
                or r["lease_expires_at"] <= now):
            raise FencingError(
                f"stale slot claim batch={slot_claim.batch_id} "
                f"shard={slot_claim.shard} worker={slot_claim.worker_id}")
        return b

    def _slot_row_checked(self, s, slot_claim, msg, now):
        self._assert_slot_fencing(s, slot_claim, now)
        if msg.topic_root != slot_claim.topic_root:
            raise ValueError("cross-topic slot write")
        row = s.execute(
            f"SELECT {self._SLOT_COLS} FROM uploads WHERE topic_root=? "
            "AND old_msg_id=? ORDER BY id DESC LIMIT 1",
            (msg.topic_root, msg.old_msg_id)).one()
        if not row or row.get("slot_batch_id") != slot_claim.batch_id:
            raise HeadOfLineError(
                f"old_msg_id={msg.old_msg_id} not in slot batch")
        if row.get("slot_shard") != slot_claim.shard:
            raise FencingError(
                f"old_msg_id={msg.old_msg_id} assigned shard "
                f"{row.get('slot_shard')}, not {slot_claim.shard} "
                "(creator must be editor: author-required)")
        if row["fingerprint"] not in ("", None, msg.fingerprint):
            raise HeadOfLineError("slot fingerprint drift; park")
        return row

    def reserve_slot_batch(self, claim, batch_id, messages,
                           shard_count=5, now=None):
        from gori_fixed.slots import (slot_ineligible_reason,
                                      valid_batch_id)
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
        self.ensure_slot_schema()
        now = time.time() if now is None else _finite("now", now)

        def unit(s):
            self._assert_fencing(s, claim, now)
            reads = s.execute_many([
                ("SELECT 1 AS x FROM slot_batches WHERE topic_root=? "
                 "AND state IN ('reserved','active') LIMIT 1",
                 (claim.topic_root,)),
                ("SELECT 1 AS x FROM uploads WHERE topic_root=? AND "
                 "status IN ('slot','slot_reserved') LIMIT 1",
                 (claim.topic_root,)),
                ("SELECT old_msg_id, status, fingerprint, new_msg_id, "
                 "retry_after "
                 "FROM uploads WHERE topic_root=? AND old_msg_id IN ("
                 + ",".join("?" * len(messages)) + ")",
                 (claim.topic_root,
                  *[m.old_msg_id for m in messages]))])
            if reads[0].one():
                raise HeadOfLineError(
                    "another slot batch is active for this topic")
            if reads[1].one():
                raise HeadOfLineError("slot rows already exist")
            head = self._first_unsettled(s, claim.topic_root)
            if head is not None and head < messages[0].old_msg_id:
                raise HeadOfLineError(
                    f"manifest head {head} unsettled before slot "
                    "batch; batch must be the strict prefix")
            by_old = {r["old_msg_id"]: r for r in reads[2].rows}
            for m in messages:
                row = by_old.get(m.old_msg_id)
                if row is None:
                    raise HeadOfLineError(
                        f"old_msg_id={m.old_msg_id} has no ledger row")
                if row["status"] not in (
                        "pending", "intent", "parked", "failed",
                        "sent_unverified"):
                    raise HeadOfLineError(
                        f"old_msg_id={m.old_msg_id} status "
                        f"{row['status']!r} cannot reserve a slot")
                # Parked is eligible only retry-due (retry_after
                # NULL or <= now); reserve clears retry_after, so
                # without this gate slotting bypasses park backoff.
                if row["status"] == "parked" \
                        and row.get("retry_after") is not None \
                        and row["retry_after"] > now:
                    raise HeadOfLineError(
                        f"old_msg_id={m.old_msg_id} parked_not_due "
                        f"retry_after={row['retry_after']} now={now}; "
                        "park backoff holds, never skip past it")
                if row["fingerprint"] not in ("", None, m.fingerprint):
                    raise HeadOfLineError(
                        f"old_msg_id={m.old_msg_id} fingerprint drift")
                if row.get("new_msg_id"):
                    raise HeadOfLineError(
                        f"old_msg_id={m.old_msg_id} already has a "
                        "dest id; adopt/repair before slotting")
            stmts = [(
                "INSERT INTO slot_batches (batch_id, topic_root, "
                "first_old_msg_id, last_old_msg_id, shard_count, "
                "state, created_at, updated_at) VALUES "
                "(?,?,?,?,?,'reserved',?,?)",
                (batch_id, claim.topic_root, messages[0].old_msg_id,
                 messages[-1].old_msg_id, shard_count, now, now))]
            for i, m in enumerate(messages):
                stmts.append((
                    "UPDATE uploads SET status='slot_reserved', "
                    "placeholder=1, kind='placeholder', "
                    "slot_batch_id=?, slot_shard=?, "
                    "slot_created_at=NULL, park_reason='', "
                    "retry_after=NULL, updated_at=? WHERE topic_root=? "
                    "AND old_msg_id=?",
                    (batch_id, i % shard_count, now, m.topic_root,
                     m.old_msg_id)))
            s.execute_many(stmts, idempotent=True)
            return {"batch_id": batch_id,
                    "topic_root": claim.topic_root,
                    "first_old_msg_id": messages[0].old_msg_id,
                    "last_old_msg_id": messages[-1].old_msg_id,
                    "count": len(messages), "shard_count": shard_count}
        return self.client.run_transaction(unit)

    def claim_slot_shard(self, batch_id, shard, worker_id,
                         lease_seconds, budget_seconds, now=None):
        if isinstance(shard, bool) or not isinstance(shard, int) \
                or shard < 0:
            raise ValueError("shard must be a non-negative int")
        if not isinstance(worker_id, str) or not worker_id:
            raise ValueError("worker_id must be a non-empty str")
        lease_seconds = _finite("lease_seconds", lease_seconds)
        budget_seconds = _finite("budget_seconds", budget_seconds)
        if lease_seconds <= 0 or budget_seconds >= lease_seconds:
            raise ValueError("budget must be < lease")
        self.ensure_slot_schema()
        now = time.time() if now is None else _finite("now", now)

        def unit(s):
            b = s.execute(
                "SELECT * FROM slot_batches WHERE batch_id=?",
                (batch_id,)).one()
            if not b or b["state"] not in ("reserved", "active") \
                    or shard >= b["shard_count"]:
                return None
            t = s.execute(
                f"SELECT {_TOPIC_COLS} FROM topics WHERE old_root=?",
                (b["topic_root"],)).one()
            if t and t["lease_expires_at"] \
                    and t["lease_expires_at"] > now \
                    and t["claimed_by"]:
                return None  # normal wave holds the topic
            s.execute(
                "INSERT OR IGNORE INTO slot_claims (batch_id, shard) "
                "VALUES (?,?)", (batch_id, shard), idempotent=True)
            r = s.execute(
                "UPDATE slot_claims SET worker_id=?, "
                "fencing_token=fencing_token+1, lease_expires_at=? "
                "WHERE batch_id=? AND shard=? AND "
                "(lease_expires_at IS NULL OR lease_expires_at<=?) "
                "RETURNING fencing_token, lease_expires_at",
                (worker_id, now + lease_seconds, batch_id, shard, now),
                idempotent=False).one()
            if r is None:
                return None
            s.execute(
                "UPDATE slot_batches SET state='active', updated_at=? "
                "WHERE batch_id=?", (now, batch_id), idempotent=True)
            return SlotClaim(batch_id, b["topic_root"], shard,
                             worker_id, r["fencing_token"],
                             r["lease_expires_at"])
        return self.client.run_transaction(unit)

    def heartbeat_slot(self, slot_claim, lease_seconds, now=None):
        lease_seconds = _finite("lease_seconds", lease_seconds)
        now = time.time() if now is None else _finite("now", now)
        r = self.client.execute(
            "UPDATE slot_claims SET lease_expires_at=? WHERE batch_id=? "
            "AND shard=? AND worker_id=? AND fencing_token=? "
            "AND lease_expires_at>?",
            (now + lease_seconds, slot_claim.batch_id, slot_claim.shard,
             slot_claim.worker_id, slot_claim.fencing_token, now),
            idempotent=True)
        if r.rows_written != 1:
            raise LeaseLost(
                f"slot lease lost batch={slot_claim.batch_id} "
                f"shard={slot_claim.shard}")
        return True

    def release_slot(self, slot_claim):
        r = self.client.execute(
            "UPDATE slot_claims SET worker_id=NULL, "
            "lease_expires_at=NULL WHERE batch_id=? AND shard=? "
            "AND worker_id=? AND fencing_token=?",
            (slot_claim.batch_id, slot_claim.shard,
             slot_claim.worker_id, slot_claim.fencing_token),
            idempotent=True)
        return r.rows_written == 1

    def slot_rows(self, batch_id):
        self.ensure_slot_schema()
        return self.client.execute(
            f"SELECT {self._SLOT_COLS} FROM uploads "
            "WHERE slot_batch_id=? ORDER BY old_msg_id",
            (batch_id,)).rows

    def slot_batch(self, batch_id):
        self.ensure_slot_schema()
        return self._one(
            "SELECT * FROM slot_batches WHERE batch_id=?", (batch_id,))

    def begin_slot_create(self, slot_claim, msg, now=None):
        now = time.time() if now is None else _finite("now", now)

        def unit(s):
            row = self._slot_row_checked(s, slot_claim, msg, now)
            if row["status"] == "slot_reserved":
                earlier = s.execute(
                    "SELECT old_msg_id FROM uploads WHERE "
                    "slot_batch_id=? AND old_msg_id<? AND "
                    "status='slot_reserved' ORDER BY old_msg_id "
                    "LIMIT 1", (slot_claim.batch_id,
                                msg.old_msg_id)).one()
                if earlier:
                    raise HeadOfLineError(
                        f"slot creation turn: {earlier['old_msg_id']} "
                        "not yet created; dummy order would break")
            return row
        return self.client.run_transaction(unit)

    def confirm_slot_created(self, slot_claim, msg, new_msg_id,
                             now=None):
        _pos_int("new_msg_id", new_msg_id)
        now = time.time() if now is None else _finite("now", now)

        def unit(s):
            row = self._slot_row_checked(s, slot_claim, msg, now)
            if row["status"] in ("slot", "done"):
                if row["new_msg_id"] != new_msg_id:
                    raise HeadOfLineError(
                        "slot already created with a different dummy id")
                return True
            if row["status"] != "slot_reserved":
                raise HeadOfLineError(
                    f"cannot confirm dummy from status {row['status']}")
            clash = s.execute(
                "SELECT old_msg_id FROM uploads WHERE topic_root=? "
                "AND new_msg_id=? AND old_msg_id != ? LIMIT 1",
                (msg.topic_root, new_msg_id, msg.old_msg_id)).one()
            if clash:
                raise HeadOfLineError(
                    "dummy id already claimed by another row")
            s.execute(
                "UPDATE uploads SET status='slot', new_msg_id=?, "
                "placeholder=1, kind='placeholder', "
                "slot_created_at=?, park_reason='', updated_at=? "
                "WHERE topic_root=? AND old_msg_id=? AND "
                "status='slot_reserved'",
                (new_msg_id, now, now, msg.topic_root, msg.old_msg_id),
                idempotent=True)
            return True
        return self.client.run_transaction(unit)

    def settle_slot_done(self, slot_claim, msg, new_msg_id, now=None):
        _pos_int("new_msg_id", new_msg_id)
        now = time.time() if now is None else _finite("now", now)

        def unit(s):
            row = self._slot_row_checked(s, slot_claim, msg, now)
            if row["status"] == "done":
                if row["new_msg_id"] != new_msg_id:
                    raise HeadOfLineError(
                        "slot done with a different dest id")
                return True
            if row["status"] != "slot" \
                    or row["new_msg_id"] != new_msg_id:
                raise HeadOfLineError(
                    "settle requires status='slot' with the dummy id "
                    "(edit in place, never a second message)")
            s.execute(
                "UPDATE uploads SET status='done', placeholder=0, "
                "kind=CASE WHEN media_kind IN "
                "('video','document','photo','audio','animation') "
                "THEN media_kind ELSE 'document' END, park_reason='', "
                "retry_after=NULL, updated_at=? WHERE topic_root=? "
                "AND old_msg_id=? AND status='slot'",
                (now, msg.topic_root, msg.old_msg_id),
                idempotent=True)
            head = self._first_unsettled(s, slot_claim.topic_root)
            if head is None:
                prefix = s.execute(
                    "SELECT COALESCE(MAX(old_msg_id),0) AS p FROM "
                    "source_manifest WHERE topic_root=?",
                    (slot_claim.topic_root,)).one()["p"]
            else:
                reads = s.execute_many([
                    ("SELECT COALESCE(MAX(old_msg_id),0) AS p FROM "
                     "source_manifest WHERE topic_root=? AND "
                     "old_msg_id<?", (slot_claim.topic_root, head)),
                    ("SELECT COALESCE(MAX(old_msg_id),0) AS p FROM "
                     "uploads WHERE topic_root=? AND old_msg_id<? AND "
                     "status IN ('done','dead','skipped')",
                     (slot_claim.topic_root, head))])
                prefix = max(reads[0].one()["p"], reads[1].one()["p"])
            if prefix:
                s.execute(
                    "UPDATE topics SET cursor=MAX(COALESCE(cursor,0),"
                    "?) WHERE old_root=?",
                    (prefix, slot_claim.topic_root), idempotent=True)
            return True
        return self.client.run_transaction(unit)

    def park_slot(self, slot_claim, msg, reason="", retry_after=None,
                  now=None):
        now = time.time() if now is None else _finite("now", now)

        def unit(s):
            self._slot_row_checked(s, slot_claim, msg, now)
            s.execute(
                "UPDATE uploads SET park_reason=?, retry_after=?, "
                "updated_at=? WHERE topic_root=? AND old_msg_id=? "
                "AND status IN ('slot','slot_reserved')",
                (str(reason)[:500], retry_after, now, msg.topic_root,
                 msg.old_msg_id), idempotent=True)
        return self.client.run_transaction(unit)

    def note_slot_attempt(self, slot_claim, msg, now=None):
        now = time.time() if now is None else _finite("now", now)

        def unit(s):
            self._slot_row_checked(s, slot_claim, msg, now)
            s.execute(
                "UPDATE uploads SET attempts=attempts+1, updated_at=? "
                "WHERE topic_root=? AND old_msg_id=? AND status IN "
                "('slot','slot_reserved')",
                (now, msg.topic_root, msg.old_msg_id),
                idempotent=False)
        return self.client.run_transaction(unit)

    def revert_slot_row(self, slot_claim, msg, now=None):
        """Rollback to pending; caller must have deleted + verified
        the dummy/edited message gone first (see sqlite reference)."""
        now = time.time() if now is None else _finite("now", now)

        def unit(s):
            row = self._slot_row_checked(s, slot_claim, msg, now)
            if row["status"] not in ("slot", "slot_reserved", "done"):
                raise HeadOfLineError(
                    f"cannot revert slot row in status {row['status']}")
            s.execute(
                "UPDATE uploads SET status='pending', new_msg_id=NULL, "
                "placeholder=0, kind=CASE WHEN media_kind IN "
                "('video','document','photo','audio','animation') "
                "THEN media_kind ELSE kind END, slot_batch_id=NULL, "
                "slot_shard=NULL, slot_created_at=NULL, "
                "park_reason='', retry_after=NULL, updated_at=? "
                "WHERE topic_root=? AND old_msg_id=?",
                (now, msg.topic_root, msg.old_msg_id),
                idempotent=True)
            return True
        return self.client.run_transaction(unit)

    def complete_slot_batch(self, batch_id, now=None):
        now = time.time() if now is None else _finite("now", now)
        rows = self.slot_rows(batch_id)
        if any(r["status"] in ("slot", "slot_reserved") for r in rows):
            return None
        state = "complete" if rows and all(
            r["status"] == "done" for r in rows) else "aborted"
        self.client.execute(
            "UPDATE slot_batches SET state=?, updated_at=? "
            "WHERE batch_id=? AND state IN ('reserved','active')",
            (state, now, batch_id), idempotent=True)
        return state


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
        # Same CAS-reconcile rule as claim(): ambiguous drop -> re-read;
        # holder + exact expiry ours means the token is recovered.
        expires = now + ttl_seconds
        saw_ambiguous = False
        for _attempt in range(10):
            try:
                row = self.client.execute(
                    "UPDATE dispatch_lock SET holder=?, "
                    "fencing_token=fencing_token+1, expires_at=? "
                    "WHERE id=1 AND expires_at <= ? RETURNING fencing_token",
                    (holder, expires, now), idempotent=False).one()
            except TursoError as e:
                if e.busy and not e.ambiguous:
                    self.client._sleep(0.25)  # not landed; CAS again
                    continue
                if not e.ambiguous:
                    raise
                saw_ambiguous = True
                row = None
            if row is not None:
                return row["fencing_token"]
            if not saw_ambiguous:
                return None
            cur = self._one(
                "SELECT holder, fencing_token, expires_at "
                "FROM dispatch_lock WHERE id=1")
            if (cur and cur["holder"] == holder
                    and abs(cur["expires_at"] - expires) < 1e-6):
                return cur["fencing_token"]
            if cur and cur["expires_at"] > now \
                    and cur["holder"] != holder:
                return None
        raise TursoError("acquire_dispatch: ambiguous after retries",
                         ambiguous=True, retryable=True)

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
            "WHERE id=1 AND holder=? AND fencing_token=?", (holder, token),
            idempotent=True)
        return r.rows_written == 1

    # -- pending work discovery --------------------------------------------------
    def pending_topics(self, limit, now=None, only_unsettled=False):
        """Claimable topics with work left, oldest cursor first.
        Allowed, not quarantined, lease free, park backoff elapsed,
        and (cursor below top_msg, top unknown, or an unsettled upload
        / manifest hole exists -- the hole-below-cursor case).

        only_unsettled=True (continuous backfill): additionally
        require an EXISTS unsettled upload (pending/failed/intent/
        sent_unverified/parked). Live 2026-12-30: pending lived in
        only 10 topics but the cursor<top_msg clause returned ~40
        empty topics first, so every round churned claims on topics
        with nothing to copy. Default behaviour is unchanged for
        other callers (discovery-adjacent waves still see
        cursor-behind topics whose rows discovery has not created).
        """
        if not isinstance(only_unsettled, bool):
            raise ValueError("only_unsettled must be bool")
        limit = _limit(limit)
        if limit is None or limit > 500:
            raise ValueError("pending_topics limit must be in 1..500")
        now = time.time() if now is None else _finite("now", now)
        unsettled = ("EXISTS (SELECT 1 FROM uploads u "
                     "WHERE u.topic_root=t.old_root AND u.status IN "
                     "('intent', 'sent_unverified', 'parked', "
                     "'pending', 'failed'))")
        work = (unsettled if only_unsettled else
                "(t.top_msg IS NULL OR COALESCE(t.cursor, 0) < t.top_msg "
                f"OR {unsettled} "
                "OR EXISTS (SELECT 1 FROM source_manifest m "
                "WHERE m.topic_root=t.old_root AND NOT EXISTS "
                "(SELECT 1 FROM uploads u2 "
                "WHERE u2.topic_root=m.topic_root "
                "AND u2.old_msg_id=m.old_msg_id "
                "AND u2.status IN ('done', 'dead', 'skipped'))))")
        return self.client.execute(
            f"SELECT {_TOPIC_COLS} FROM topics t "
            "WHERE " + allowed_sql("t.")
            + " AND t.new_topic_id IS NOT NULL "
            "AND COALESCE(t.status, 'open') != 'quarantined' "
            "AND (t.lease_expires_at IS NULL OR t.lease_expires_at <= ?) "
            "AND (t.retry_after IS NULL OR t.retry_after <= ?) "
            f"AND {work} "
            "ORDER BY COALESCE(t.cursor, 0), t.old_root LIMIT ?",
            (now, now, limit)).rows

    def unsettled_wait_hint(self, now=None):
        """(unsettled_topics, nearest_retry_after) over allowed,
        mapped, non-quarantined topics with unsettled uploads --
        regardless of lease/backoff. Continuous backfill uses this
        to tell 'no work at all' (stop) from 'work exists but every
        topic is leased or in park backoff' (wait until the nearest
        retry_after, capped, instead of exiting with budget left).
        nearest_retry_after is the smallest future topic retry_after
        among those topics, or None."""
        now = time.time() if now is None else _finite("now", now)
        row = self._one(
            "SELECT COUNT(DISTINCT t.old_root) AS topics, "
            "MIN(CASE WHEN t.retry_after > ? THEN t.retry_after END) "
            "AS nearest_retry FROM topics t "
            "JOIN uploads u ON u.topic_root=t.old_root "
            "WHERE " + allowed_sql("t.")
            + " AND t.new_topic_id IS NOT NULL "
            "AND COALESCE(t.status, 'open') != 'quarantined' "
            "AND u.status IN ('intent', 'sent_unverified', 'parked', "
            "'pending', 'failed')", (now,))
        if not row:
            return (0, None)
        return (int(row["topics"] or 0), row["nearest_retry"])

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

    # -- discovery reads (daily producer; additive, read-only) -------------
    # Rows-read discipline: topics are ~126 rows; every uploads probe
    # below is an indexed seek per topic (unique (topic_root,
    # old_msg_id) for MAX/known-ids, (topic_root, status, old_msg_id)
    # for unsettled counts). Nothing scans the ~75k uploads table and
    # no caption/file_name column is ever selected here.
    def discovery_topics(self):
        """All ledger topics, light columns, for the discovery diff."""
        return self.client.execute(
            f"SELECT {_TOPIC_COLS} FROM topics ORDER BY old_root").rows

    def discovery_watermarks(self):
        """{topic_root: {max_old_msg_id, unsettled_count,
        pending_count}} via per-topic correlated index seeks (MAX is
        the last entry of the (topic_root, old_msg_id) index; the
        counts seek (topic_root, status, ...)). Topics with no
        uploads get max None / counts 0."""
        rows = self.client.execute(
            "SELECT t.old_root AS topic_root, "
            "(SELECT MAX(u.old_msg_id) FROM uploads u "
            "WHERE u.topic_root = t.old_root) AS max_old_msg_id, "
            "(SELECT COUNT(*) FROM uploads u "
            "WHERE u.topic_root = t.old_root AND u.status IN "
            "('intent', 'sent_unverified', 'parked', 'pending', "
            "'failed')) AS unsettled_count, "
            "(SELECT COUNT(*) FROM uploads u "
            "WHERE u.topic_root = t.old_root "
            "AND u.status = 'pending') AS pending_count "
            "FROM topics t ORDER BY t.old_root").rows
        return {r["topic_root"]: {
            "max_old_msg_id": r["max_old_msg_id"],
            "unsettled_count": r["unsettled_count"] or 0,
            "pending_count": r["pending_count"] or 0} for r in rows}

    def discovery_known_ids(self, scanned):
        """Existing upload rows strictly above each scanned topic's
        watermark: ``scanned`` is {topic_root: watermark}. This is
        the only known-ids read the incremental plan needs -- ids at
        or below the watermark are never re-scanned from source, so
        their rows are never loaded. Chunked OR-of-seeks, each branch
        an index range on (topic_root, old_msg_id)."""
        items = []
        for root, watermark in sorted((scanned or {}).items()):
            _pos_int("topic_root", root)
            if isinstance(watermark, bool) \
                    or not isinstance(watermark, int) or watermark < 0:
                raise ValueError("watermark must be an int >= 0")
            items.append((root, watermark))
        out = []
        for i in range(0, len(items), 50):
            chunk = items[i:i + 50]
            where = " OR ".join(
                "(topic_root = ? AND old_msg_id > ?)" for _ in chunk)
            args = tuple(v for pair in chunk for v in pair)
            out.extend(self.client.execute(
                "SELECT topic_root, old_msg_id, status, media_kind FROM uploads "
                f"WHERE {where} ORDER BY topic_root, old_msg_id",
                args).rows)
        return out

    def discovery_pending_mapped_count(self, now=None):
        """Unsettled rows in mapped closed topics (closed + not
        skipped + dest mapping) whose retry time has elapsed -- the
        pending_after signal for running a copy wave. Parked rows
        still inside their backoff do not count, so a parked head
        alone does not trigger a wave every day."""
        now = time.time() if now is None else _finite("now", now)
        row = self._one(
            "SELECT COUNT(*) AS n FROM uploads u "
            "JOIN topics t ON t.old_root = u.topic_root "
            "WHERE " + allowed_sql("t.")
            + " AND t.new_topic_id IS NOT NULL "
            "AND u.status IN ('intent', 'sent_unverified', 'parked', "
            "'pending', 'failed') "
            "AND (u.retry_after IS NULL OR u.retry_after <= ?) "
            "AND (t.retry_after IS NULL OR t.retry_after <= ?)",
            (now, now))
        return int(row["n"]) if row else 0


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
    "kind": "TEXT NOT NULL DEFAULT ''",  # prod has it; placeholder hide
    "file_name": "TEXT NOT NULL DEFAULT ''",
    "size": "INTEGER NOT NULL DEFAULT 0",
    "caption": "TEXT NOT NULL DEFAULT ''",
    "fingerprint": "TEXT NOT NULL DEFAULT ''",
    "updated_at": "REAL NOT NULL DEFAULT 0",
    "worker_id": "TEXT",
    "slot_batch_id": "TEXT",
    "slot_shard": "INTEGER",
    "slot_created_at": "REAL",
}
# Worker dispatch state (panel.js/cron.js): last_dispatch (unixepoch
# seconds, NULL = never dispatched), last_shards (csv), last_results
# (JSON). A dispatch_lock created before these columns existed gains
# them via the same PRAGMA-checked ALTER in _apply_migration_once.
DISPATCH_LOCK_ADD_COLUMNS = {
    "last_dispatch": "INTEGER",
    "last_shards": "TEXT",
    "last_results": "TEXT",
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
    "expires_at REAL NOT NULL DEFAULT 0, "
    "last_dispatch INTEGER, last_shards TEXT, last_results TEXT)",
    "CREATE TABLE IF NOT EXISTS slot_batches ("
    "batch_id TEXT PRIMARY KEY, topic_root INTEGER NOT NULL, "
    "first_old_msg_id INTEGER NOT NULL, "
    "last_old_msg_id INTEGER NOT NULL, shard_count INTEGER NOT NULL, "
    "state TEXT NOT NULL DEFAULT 'reserved', "
    "created_at REAL NOT NULL DEFAULT 0, "
    "updated_at REAL NOT NULL DEFAULT 0)",
    "CREATE TABLE IF NOT EXISTS slot_claims ("
    "batch_id TEXT NOT NULL, shard INTEGER NOT NULL, worker_id TEXT, "
    "fencing_token INTEGER NOT NULL DEFAULT 0, "
    "lease_expires_at REAL, PRIMARY KEY (batch_id, shard))",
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


def _apply_migration_once(client, *, approve_collapse=False,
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
    # Existing dispatch_lock (created before the Worker columns):
    # CREATE IF NOT EXISTS above was a no-op for it, so add any
    # missing last_* columns PRAGMA-checked, preserving the row and
    # its fencing token. Fresh tables already have them: no ALTER.
    existing = _table_columns(client, "dispatch_lock")
    for col, ddl in DISPATCH_LOCK_ADD_COLUMNS.items():
        if col not in existing:
            client.execute(
                f"ALTER TABLE dispatch_lock ADD COLUMN {col} {ddl}")
            report["added_columns"].append(f"dispatch_lock.{col}")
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
        "AND COALESCE(status, 'open') != 'quarantined'", (now,),
        idempotent=True).rows_written
    return report


def _merge_migration_reports(total, part):
    """Union a failed attempt's partial progress into the final
    report so added_columns/collapse counts stay truthful across a
    rerun-whole (attempt 1 may have added columns attempt 2 skips)."""
    for col in part["added_columns"]:
        if col not in total["added_columns"]:
            total["added_columns"].append(col)
    for name in part["created"]:
        if name not in total["created"]:
            total["created"].append(name)
    for key in ("collapse_export", "shared_new_export"):
        seen = {r["id"] for r in total[key]}
        total[key] += [r for r in part[key] if r["id"] not in seen]
    for key in ("collapsed", "shared_new_removed",
                "stale_claims_cleared"):
        total[key] += part[key]
    total["blocked_indexes"] = part["blocked_indexes"]
    return total


def apply_migration(client, *, approve_collapse=False,
                    approve_shared_new=False, epoch=None, now=None,
                    max_attempts=6):
    """apply_migration with rerun-whole on retryable transport
    failure. Every step is idempotent (PRAGMA-checked ADD COLUMN,
    IF NOT EXISTS, export-gated collapse that finds nothing the
    second time), so a rerun after an ambiguous drop converges;
    the merged report counts work from every attempt and carries
    ``attempts``. Deterministic errors propagate immediately."""
    total = {"added_columns": [], "created": [], "collapse_export": [],
             "shared_new_export": [], "collapsed": 0,
             "shared_new_removed": 0, "blocked_indexes": [],
             "stale_claims_cleared": 0, "attempts": 0}
    for attempt in range(1, max_attempts + 1):
        total["attempts"] = attempt
        try:
            part = _apply_migration_once(
                client, approve_collapse=approve_collapse,
                approve_shared_new=approve_shared_new, epoch=epoch,
                now=now)
        except TursoError as e:
            if not e.retryable or attempt >= max_attempts:
                raise
            client._sleep(min(0.5 * attempt, 3.0))
            continue
        return _merge_migration_reports(total, part)
    raise AssertionError("unreachable")  # pragma: no cover
