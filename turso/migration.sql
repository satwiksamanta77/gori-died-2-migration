-- Gori died deploy migration: legacy Turso `ssc` -> fixed-system schema.
-- LOCAL REFERENCE ONLY. Nothing here has run live.
--
-- ORDER OF OPERATIONS (frozen window, backup/export first, approvals
-- in the runbook; workflow disabled, cron paused, leases expired):
--   1. Run prechecks.sql, review every count.
--   2. Export sibling-collapse + shared-new rows (queries in section 4)
--      and get the keep/delete decision approved. Known live shape
--      2026-12-23: done 67,508 / pending 678 / skipped 7,126, zero
--      duplicate (topic_root, old_msg_id) done groups, 231 excess
--      rows sharing a new_msg_id (429 rows / 198 groups), 3 stale
--      claims, no unique index yet.
--   3. Apply sections 1-3 (columns, new tables) via the python runner
--      gori_deploy.turso_ledger.apply_migration(), NOT by pasting this
--      file: ADD COLUMN is NOT idempotent in SQLite/libSQL, so the
--      runner checks PRAGMA table_info first and skips existing
--      columns. Running this file twice by hand WILL fail on the
--      second ADD COLUMN. The runner is the idempotent path; this
--      file documents exact statements and order.
--   4. Approved collapse deletes (section 4, commented = gated).
--   5. Unique + quota indexes (section 5). Each unique index is
--      created only after its duplicate check returns zero groups;
--      the runner reports blocked indexes instead of forcing them.
--   6. Stale-claim cleanup (section 6), epoch stamp (section 7).
--   7. Scratch-DB rollback proof + one-topic proof before any
--      production write path is enabled. See rollback.sql for what
--      can and cannot be undone (collapse cannot, without the export).
--
-- Legacy names are KEPT: topics.old_root (PK), topics.new_topic_id,
-- uploads.topic_root/old_msg_id/new_msg_id/status, uploads.id.
-- The deploy ledger aliases old_root->topic_root and
-- new_topic_id->dest_topic_id; allowed = (closed=1 AND skip=0);
-- allow_override is displayed but never makes a topic claimable.

-- =====================================================================
-- 1. topics: fencing / lease / park columns
-- =====================================================================
ALTER TABLE topics ADD COLUMN fencing_token INTEGER NOT NULL DEFAULT 0;
ALTER TABLE topics ADD COLUMN lease_expires_at REAL;
ALTER TABLE topics ADD COLUMN status TEXT NOT NULL DEFAULT 'open';
ALTER TABLE topics ADD COLUMN dest_title TEXT NOT NULL DEFAULT '';
ALTER TABLE topics ADD COLUMN park_old_msg_id INTEGER;
ALTER TABLE topics ADD COLUMN park_reason TEXT NOT NULL DEFAULT '';
ALTER TABLE topics ADD COLUMN retry_after REAL;
ALTER TABLE topics ADD COLUMN park_count INTEGER NOT NULL DEFAULT 0;

-- =====================================================================
-- 2. uploads: idempotency / fencing / attempts / placeholder / park /
--    media + file metadata. idempotency_key stays NULL when absent
--    (never '') or the partial unique index collides on ''.
--    fingerprint/file_name/size/caption may already exist in legacy;
--    the runner's PRAGMA check skips them if so.
-- =====================================================================
ALTER TABLE uploads ADD COLUMN idempotency_key TEXT;
ALTER TABLE uploads ADD COLUMN fencing_token INTEGER NOT NULL DEFAULT 0;
ALTER TABLE uploads ADD COLUMN attempts INTEGER NOT NULL DEFAULT 0;
ALTER TABLE uploads ADD COLUMN placeholder INTEGER NOT NULL DEFAULT 0;
ALTER TABLE uploads ADD COLUMN park_reason TEXT NOT NULL DEFAULT '';
ALTER TABLE uploads ADD COLUMN retry_after REAL;
ALTER TABLE uploads ADD COLUMN media_kind TEXT NOT NULL DEFAULT '';
ALTER TABLE uploads ADD COLUMN file_name TEXT NOT NULL DEFAULT '';
ALTER TABLE uploads ADD COLUMN size INTEGER NOT NULL DEFAULT 0;
ALTER TABLE uploads ADD COLUMN caption TEXT NOT NULL DEFAULT '';
ALTER TABLE uploads ADD COLUMN fingerprint TEXT NOT NULL DEFAULT '';
ALTER TABLE uploads ADD COLUMN updated_at REAL NOT NULL DEFAULT 0;
ALTER TABLE uploads ADD COLUMN worker_id TEXT;

-- =====================================================================
-- 3. New tables: source manifest (head-of-line), topic-create intents,
--    dispatch single-lock, meta (db_epoch + schema_version).
-- =====================================================================
CREATE TABLE IF NOT EXISTS source_manifest (
  topic_root INTEGER NOT NULL,
  old_msg_id INTEGER NOT NULL,
  fingerprint TEXT NOT NULL DEFAULT '',
  kind TEXT NOT NULL DEFAULT 'media',
  media_kind TEXT NOT NULL DEFAULT '',
  PRIMARY KEY (topic_root, old_msg_id)
);
CREATE TABLE IF NOT EXISTS topic_create_intents (
  topic_root INTEGER PRIMARY KEY,
  random_id INTEGER NOT NULL,
  title TEXT NOT NULL,
  state TEXT NOT NULL DEFAULT 'intent',
  dest_topic_id INTEGER
);
CREATE TABLE IF NOT EXISTS dispatch_lock (
  id INTEGER PRIMARY KEY CHECK (id = 1),
  holder TEXT,
  fencing_token INTEGER NOT NULL DEFAULT 0,
  expires_at REAL NOT NULL DEFAULT 0,
  -- Worker dispatch state (panel.js/cron.js write these inside the
  -- lock CAS): last_dispatch unixepoch seconds (NULL = never),
  -- last_shards csv, last_results JSON.
  last_dispatch INTEGER,
  last_shards TEXT,
  last_results TEXT
);
-- Existing dispatch_lock created before the last_* columns: the
-- CREATE above is a no-op for it. The runner adds them PRAGMA-checked
-- (apply_migration); by hand, run only the missing ones:
-- ALTER TABLE dispatch_lock ADD COLUMN last_dispatch INTEGER;
-- ALTER TABLE dispatch_lock ADD COLUMN last_shards TEXT;
-- ALTER TABLE dispatch_lock ADD COLUMN last_results TEXT;
INSERT OR IGNORE INTO dispatch_lock(id) VALUES (1);
CREATE TABLE IF NOT EXISTS meta (
  key TEXT PRIMARY KEY,
  value TEXT NOT NULL
);
INSERT INTO meta(key, value) VALUES ('schema_version', 'gori-deploy-1')
  ON CONFLICT(key) DO NOTHING;

-- =====================================================================
-- 4. APPROVAL-GATED collapse. Export first, review, approve, then run
--    the deletes (runner: apply_migration(approve_collapse=True,
--    approve_shared_new=True) after reviewing its export lists).
--    These statements stay commented so this file can never delete
--    by being pasted whole.
--
-- 4a. Sibling collapse: one row per (topic_root, old_msg_id).
--     Winner: done > dead > skipped > failed > pending > other,
--     then latest new_msg_id (the copy the site links to), then max id.
--     Failed/pending-only keys keep their row: they are live holes
--     (the 678 pending must survive migration untouched).
--
-- EXPORT (run + save before deleting):
-- SELECT id, topic_root, old_msg_id, new_msg_id, status FROM uploads
-- WHERE (topic_root, old_msg_id) IN (
--   SELECT topic_root, old_msg_id FROM uploads
--   GROUP BY topic_root, old_msg_id HAVING COUNT(*) > 1)
-- ORDER BY topic_root, old_msg_id, id;
--
-- DELETE (approved only):
-- DELETE FROM uploads WHERE id IN (
--   SELECT id FROM (
--     SELECT id, ROW_NUMBER() OVER (
--       PARTITION BY topic_root, old_msg_id
--       ORDER BY CASE status WHEN 'done' THEN 5 WHEN 'dead' THEN 4
--                WHEN 'skipped' THEN 3 WHEN 'failed' THEN 2
--                WHEN 'pending' THEN 1 ELSE 0 END DESC,
--                COALESCE(new_msg_id, 0) DESC, id DESC) AS rn
--     FROM uploads) WHERE rn > 1);
--
-- 4b. Shared new_msg_id excess (231 rows live): several old_msg_id
--     rows point at ONE dest copy. Keep site-linked/earliest: best
--     status, then earliest old_msg_id (the source the copy belongs
--     to), then earliest id. Deleting the excess makes those
--     old_msg_ids honestly missing again (re-copyable via manifest);
--     keeping them blocks uploads_new_uq forever. Approval decides.
--
-- EXPORT (run + save before deleting):
-- SELECT id, topic_root, old_msg_id, new_msg_id, status FROM uploads
-- WHERE new_msg_id IS NOT NULL AND new_msg_id > 0
--   AND (topic_root, new_msg_id) IN (
--     SELECT topic_root, new_msg_id FROM uploads
--     WHERE new_msg_id IS NOT NULL AND new_msg_id > 0
--     GROUP BY topic_root, new_msg_id HAVING COUNT(*) > 1)
-- ORDER BY topic_root, new_msg_id, old_msg_id, id;
--
-- DELETE (approved only):
-- DELETE FROM uploads WHERE id IN (
--   SELECT id FROM (
--     SELECT id, ROW_NUMBER() OVER (
--       PARTITION BY topic_root, new_msg_id
--       ORDER BY CASE status WHEN 'done' THEN 5 WHEN 'dead' THEN 4
--                WHEN 'skipped' THEN 3 WHEN 'failed' THEN 2
--                WHEN 'pending' THEN 1 ELSE 0 END DESC,
--                old_msg_id ASC, id ASC) AS rn
--     FROM uploads
--     WHERE new_msg_id IS NOT NULL AND new_msg_id > 0) WHERE rn > 1);
-- =====================================================================

-- =====================================================================
-- 5. Indexes. Unique indexes AFTER collapse; each creation fails
--    loudly if duplicate groups remain (intended). The runner checks
--    first and reports blocked indexes instead of erroring mid-way.
--    topics_new_topic_uq additionally waits on resolving the known
--    duplicate new_topic_id (92585 x2 documented) by approval.
-- =====================================================================
CREATE UNIQUE INDEX IF NOT EXISTS uploads_topic_old_uq
  ON uploads(topic_root, old_msg_id);
CREATE UNIQUE INDEX IF NOT EXISTS uploads_idem_uq
  ON uploads(idempotency_key) WHERE idempotency_key IS NOT NULL;
CREATE UNIQUE INDEX IF NOT EXISTS uploads_new_uq
  ON uploads(topic_root, new_msg_id)
  WHERE new_msg_id IS NOT NULL AND new_msg_id > 0;
-- GATED on duplicate new_topic_id check = 0 groups (prechecks.sql):
-- CREATE UNIQUE INDEX IF NOT EXISTS topics_new_topic_uq
--   ON topics(new_topic_id) WHERE new_topic_id IS NOT NULL;

-- Quota indexes: covering probes so hot paths never scan or read
-- captions (see turso_ledger module docstring for the rows-read map).
CREATE INDEX IF NOT EXISTS uploads_topic_status
  ON uploads(topic_root, status, old_msg_id);
CREATE INDEX IF NOT EXISTS uploads_site
  ON uploads(topic_root, old_msg_id, status, new_msg_id);
CREATE INDEX IF NOT EXISTS uploads_new_msg
  ON uploads(new_msg_id) WHERE new_msg_id IS NOT NULL;
CREATE INDEX IF NOT EXISTS uploads_fp
  ON uploads(topic_root, fingerprint);
-- Only needed while uploads_new_uq is blocked by shared-new rows:
CREATE INDEX IF NOT EXISTS uploads_known_new
  ON uploads(topic_root, new_msg_id) WHERE new_msg_id IS NOT NULL;
CREATE INDEX IF NOT EXISTS topics_pending
  ON topics(skip, closed, cursor);
CREATE INDEX IF NOT EXISTS topics_claim
  ON topics(closed, skip, lease_expires_at);

-- =====================================================================
-- 6. Stale-claim cleanup: EXPIRED LEASE ONLY. The 3 known stale
--    claims predate lease_expires_at (NULL after section 1); they are
--    claimable as-is (NULL lease = unclaimed in the deploy ledger)
--    and must NOT be bulk-cleared here without verifying claimed_at
--    format + age in prechecks.sql first. Quarantined topics are
--    never auto-cleared.
-- =====================================================================
UPDATE topics SET claimed_by = NULL, lease_expires_at = NULL,
       status = 'open'
WHERE claimed_by IS NOT NULL
  AND lease_expires_at IS NOT NULL
  AND lease_expires_at <= unixepoch()
  AND COALESCE(status, 'open') != 'quarantined';

-- =====================================================================
-- 7. DB epoch (split-brain guard). Value chosen at deploy time and
--    configured identically in panel/cron/site/engine; every surface
--    asserts it at startup and refuses on mismatch. Placeholder here
--    on purpose: the runner stamps it via apply_migration(epoch=...)
--    or TursoLedger.set_epoch(); do not invent a value in this file.
-- =====================================================================
-- INSERT INTO meta(key, value) VALUES ('db_epoch', '<deploy-chosen>')
--   ON CONFLICT(key) DO UPDATE SET value = excluded.value;
