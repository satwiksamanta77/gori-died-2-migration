"""Turso/libSQL adapter DESIGN (not deployed, no network code here).

Why this file exists: the old panel/cron `batch()` sent plain pipeline
executes chunked at 50 with no BEGIN/COMMIT, so bulk inserts could commit
without the cursor update and repair deletes without the rewind. Any adapter
used in production MUST provide real transaction semantics and prove it with
a live rollback test before first write (see docs/PANEL_CRON_SITE_PATCHES.md).

Contract for the real adapter:
  * One interactive transaction per bulk_apply / repair / claim mutation:
    BEGIN IMMEDIATE; fencing check; row writes; cursor MAX update; COMMIT.
    On any error: ROLLBACK, nothing partial.
  * Never chunk a logical bulk across transactions. If a bulk is too large
    for one request, split it into smaller logical bulks, each atomic, each
    with its own cursor advance -- never rows-without-cursor.
  * Unique index on (topic_root, old_msg_id) + INSERT ... ON CONFLICT, so
    concurrent/in-batch duplicates collapse in the DB, not in caller memory.
  * Fencing token is a column checked in the same transaction; heartbeat is
    conditional on token AND unexpired lease.
  * DB epoch: panel, cron, site, engine all read/write ONE database and
    assert a stored epoch value at startup (old split-brain: independent
    TURSO_URL env picks). Mismatch = refuse to dispatch/copy.
"""
from __future__ import annotations

import re

MIGRATION_SQL = [
    # Columns BEFORE indexes on them (index on a not-yet-added column
    # fails), and dedupe (migrations.dedupe_legacy_uploads, keep the row
    # the site links to) BEFORE the unique indexes; run only frozen,
    # after backup, with the deletion list approved. ADD COLUMN is not
    # idempotent in SQLite/libSQL: check PRAGMA table_info first and
    # skip columns that already exist.
    "ALTER TABLE topics ADD COLUMN fencing_token INTEGER NOT NULL DEFAULT 0",
    "ALTER TABLE topics ADD COLUMN lease_expires_at REAL",
    "ALTER TABLE uploads ADD COLUMN idempotency_key TEXT",
    "ALTER TABLE uploads ADD COLUMN fencing_token INTEGER NOT NULL DEFAULT 0",
    "CREATE UNIQUE INDEX IF NOT EXISTS uploads_topic_old_uq "
    "ON uploads(topic_root, old_msg_id)",
    "CREATE UNIQUE INDEX IF NOT EXISTS uploads_idem_uq "
    "ON uploads(idempotency_key) WHERE idempotency_key IS NOT NULL",
    # One dest copy, one source row (sweep2 F4); creation fails if
    # duplicate new_msg_id groups remain -- export + approve first,
    # never silently delete the site-linked copy.
    "CREATE UNIQUE INDEX IF NOT EXISTS uploads_new_uq "
    "ON uploads(topic_root, new_msg_id) "
    "WHERE new_msg_id IS NOT NULL AND new_msg_id > 0",
    # Optimization indexes (docs/OPTIMIZATION.md), same set as ledger
    # SCHEMA: covering probes for known ids, checkpoint/status, site.
    "CREATE INDEX IF NOT EXISTS uploads_fp ON uploads(topic_root, fingerprint)",
    "CREATE INDEX IF NOT EXISTS uploads_known_new "
    "ON uploads(topic_root, new_msg_id) WHERE new_msg_id IS NOT NULL",
    "CREATE INDEX IF NOT EXISTS uploads_topic_status "
    "ON uploads(topic_root, status, old_msg_id)",
    "CREATE INDEX IF NOT EXISTS uploads_site "
    "ON uploads(topic_root, old_msg_id, status, new_msg_id)",
]

# Batch sizing (docs/OPTIMIZATION.md): panel bulk cap 500 items/logical
# bulk, sent as multi-row upserts of <=100 rows (100x9=900 params,
# under SQLite/libSQL's 999 default -- verify live) inside ONE
# transaction: a 500-item bulk = 5 upsert statements + ~8 fixed
# probes, not 1,000 single-row statements.
BULK_MAX_ITEMS = 500
UPSERT_ROWS_PER_STATEMENT = 100

# Single-statement shapes the adapter must use (parameterised in real code).
BULK_UPSERT_SQL = """
INSERT INTO uploads (topic_root, old_msg_id, idempotency_key, fingerprint,
                     status, new_msg_id, placeholder, worker_id, fencing_token)
VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)
ON CONFLICT(topic_root, old_msg_id) DO UPDATE SET
  status=excluded.status, new_msg_id=excluded.new_msg_id,
  placeholder=excluded.placeholder, worker_id=excluded.worker_id,
  fencing_token=excluded.fencing_token
WHERE uploads.status NOT IN ('done','dead','skipped')
RETURNING old_msg_id
"""

def bulk_upsert_sql(n_rows: int) -> str:
    """Multi-row form of BULK_UPSERT_SQL for n_rows (1..100) items.
    Pure string builder; caller binds 9*n_rows params in item order
    and runs it inside the bulk transaction with the fencing check,
    bounded hole probe (cursor, furthest) and cursor-prefix update
    exactly as ledger.bulk_apply does."""
    if (isinstance(n_rows, bool) or not isinstance(n_rows, int)
            or not 1 <= n_rows <= UPSERT_ROWS_PER_STATEMENT):
        raise ValueError(
            f"n_rows must be 1..{UPSERT_ROWS_PER_STATEMENT}, got {n_rows!r}")
    values = ", ".join(["(?, ?, ?, ?, ?, ?, ?, ?, ?)"] * n_rows)
    return f"""
INSERT INTO uploads (topic_root, old_msg_id, idempotency_key, fingerprint,
                     status, new_msg_id, placeholder, worker_id, fencing_token)
VALUES {values}
ON CONFLICT(topic_root, old_msg_id) DO UPDATE SET
  status=excluded.status, new_msg_id=excluded.new_msg_id,
  placeholder=excluded.placeholder, worker_id=excluded.worker_id,
  fencing_token=excluded.fencing_token
WHERE uploads.status NOT IN ('done','dead','skipped')
RETURNING old_msg_id
"""


CURSOR_SQL = "UPDATE topics SET cursor=MAX(cursor, ?) WHERE topic_root=?"

FENCING_CHECK_SQL = """
SELECT 1 FROM topics WHERE topic_root=? AND claimed_by=?
  AND fencing_token=? AND lease_expires_at > unixepoch()
"""

HEARTBEAT_SQL = """
UPDATE topics SET lease_expires_at=unixepoch()+?
WHERE topic_root=? AND claimed_by=? AND fencing_token=?
  AND lease_expires_at > unixepoch()
"""


def transaction_payload(statements):
    """Shape of one atomic unit. The real adapter must send these inside a
    single interactive transaction (libSQL `transaction()` / batch with
    transaction semantics verified live), NOT as independent pipeline
    executes. Kept pure so tests can assert BEGIN/COMMIT wrapping."""
    if isinstance(statements, (str, bytes)) or not statements:
        raise ValueError("statements must be a non-empty list of SQL strings")
    for st in statements:
        if not isinstance(st, str) or not st.strip():
            raise ValueError("statement must be a non-empty str")
        # Strip comments, then: single statement only (embedded ';'
        # could smuggle a COMMIT past a head-word check, F16), and
        # no transaction-control keyword anywhere.
        body = re.sub(r"--[^\n]*", " ", st)
        body = re.sub(r"/\*.*?\*/", " ", body, flags=re.S).strip()
        if body.endswith(";"):
            body = body[:-1].strip()
        if ";" in body:
            raise ValueError("multi-statement payload; one statement "
                             "per entry, wrapper owns BEGIN/COMMIT")
        if re.search(r"\b(BEGIN|COMMIT|ROLLBACK|END\s+TRANSACTION|"
                     r"ATTACH|DETACH|VACUUM)\b", body, re.I):
            raise ValueError("transaction control inside payload; "
                             "the wrapper owns BEGIN/COMMIT")
    return ["BEGIN IMMEDIATE", *statements, "COMMIT"]


def apply_migration_sql(db):
    """Idempotent migration runner (sweep2 F16), sqlite-shaped so
    the Turso adapter mirrors it statement-for-statement:
    add columns (skip existing) -> dedupe legacy siblings (export
    returned) -> refuse duplicate dest ids -> unique indexes.
    Running it twice is a no-op the second time. Returns
    {"removed": [...export...], "applied": [statements run]}.
    Frozen + backup + approved export only, per runbook."""
    applied = []
    tables = {r[0] for r in db.execute(
        "SELECT name FROM sqlite_master WHERE type='table'")}
    for stmt in MIGRATION_SQL:
        m = re.match(r"ALTER TABLE (\w+) ADD COLUMN (\w+)", stmt)
        if m:
            table, col = m.groups()
            if table not in tables:
                continue
            cols = {r[1] for r in db.execute(f"PRAGMA table_info({table})")}
            if col in cols:
                continue  # ADD COLUMN is not idempotent; skip existing
            db.execute(stmt); applied.append(stmt)
    removed = []
    if "uploads" in tables:
        cols = {r[1] for r in db.execute("PRAGMA table_info(uploads)")}
        if {"status", "new_msg_id"} <= cols:
            dup_old = db.execute(
                "SELECT COUNT(*) FROM (SELECT 1 FROM uploads "
                "GROUP BY topic_root, old_msg_id HAVING COUNT(*) > 1)"
            ).fetchone()[0]
            if dup_old:
                from .migrations import dedupe_legacy_uploads
                removed = dedupe_legacy_uploads(db)
        if "new_msg_id" in cols:
            dup_new = db.execute(
                "SELECT topic_root, new_msg_id, COUNT(*) c FROM uploads "
                "WHERE new_msg_id IS NOT NULL AND new_msg_id > 0 "
                "GROUP BY topic_root, new_msg_id HAVING c > 1 LIMIT 1"
            ).fetchone()
            if dup_new is not None:
                raise RuntimeError(
                    f"duplicate dest copy topic={dup_new[0]} "
                    f"new_msg_id={dup_new[1]} x{dup_new[2]} remains; "
                    "export + approved keep-which decision required "
                    "before uploads_new_uq (site-linked copy wins)")
    for stmt in MIGRATION_SQL:
        if stmt.startswith("CREATE"):
            # Index on a missing table/column is a schema mismatch:
            # fail loudly rather than silently skip a unique index.
            db.execute(stmt); applied.append(stmt)
    return {"removed": removed, "applied": applied}


class TursoLedger:
    """Placeholder enforcing the contract; network implementation is a
    deploy-time task behind approvals + a live rollback proof."""

    def __init__(self, *args, **kwargs):
        raise NotImplementedError(
            "Turso adapter not implemented/deployed in this task; "
            "use Ledger (sqlite) semantics as the reference and implement "
            "against docs/PANEL_CRON_SITE_PATCHES.md with a rollback test")
