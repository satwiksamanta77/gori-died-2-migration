-- Gori died deploy prechecks: SELECT-only, run before migration.sql.
-- LOCAL REFERENCE ONLY. Every query is read-only; the grouped scans
-- are one-off frozen-window checks, not hot-path shapes.
-- Expected live shape 2026-12-23 (verify, do not assume):
-- uploads done 67,508 / pending 678 / skipped 7,126 / total 75,312;
-- duplicate (topic_root, old_msg_id) done groups 0; shared new_msg_id
-- 429 rows / 198 groups = 231 excess; topics 126 (110 mapped,
-- 108 closed, 6 skip); 3 stale claims; no unique index; meta has no
-- db_epoch. Any drift = stop and reconcile before migrating.

-- 1. Schema as found ---------------------------------------------------
PRAGMA table_info(topics);
PRAGMA table_info(uploads);
SELECT type, name, tbl_name FROM sqlite_master
WHERE type IN ('table', 'index') ORDER BY type, name;
-- Schema version / epoch (meta may not exist pre-migration; if this
-- errors, that itself is the finding -- migration creates it):
SELECT key, value FROM meta ORDER BY key;

-- 2. Upload counts ------------------------------------------------------
SELECT status, COUNT(*) AS n FROM uploads GROUP BY status ORDER BY status;
SELECT COUNT(*) AS total FROM uploads;
-- Pending must be exactly the approved append set (678) before deploy:
SELECT topic_root, COUNT(*) AS pending FROM uploads
WHERE status = 'pending' GROUP BY topic_root ORDER BY pending DESC;
-- Settled rows must always carry a real dest id:
SELECT COUNT(*) AS done_without_new_id FROM uploads
WHERE status = 'done' AND (new_msg_id IS NULL OR new_msg_id <= 0);
-- Uploads pointing at topics that do not exist (FK audit; export,
-- never silently delete):
SELECT COUNT(*) AS orphan_uploads FROM uploads u
WHERE NOT EXISTS (SELECT 1 FROM topics t WHERE t.old_root = u.topic_root);

-- 3. Duplicate groups that gate the unique indexes ----------------------
-- Sibling groups (gate uploads_topic_old_uq): count + bounded sample.
SELECT COUNT(*) AS sibling_groups FROM (
  SELECT 1 FROM uploads
  GROUP BY topic_root, old_msg_id HAVING COUNT(*) > 1);
SELECT topic_root, old_msg_id, COUNT(*) AS c FROM uploads
GROUP BY topic_root, old_msg_id HAVING c > 1
ORDER BY c DESC LIMIT 20;
-- Shared new_msg_id (gates uploads_new_uq): groups, rows, excess.
SELECT COUNT(*) AS shared_new_groups,
       COALESCE(SUM(c), 0) AS shared_new_rows,
       COALESCE(SUM(c - 1), 0) AS shared_new_excess
FROM (SELECT COUNT(*) AS c FROM uploads
      WHERE new_msg_id IS NOT NULL AND new_msg_id > 0
      GROUP BY topic_root, new_msg_id HAVING c > 1);
SELECT topic_root, new_msg_id, COUNT(*) AS c FROM uploads
WHERE new_msg_id IS NOT NULL AND new_msg_id > 0
GROUP BY topic_root, new_msg_id HAVING c > 1
ORDER BY c DESC LIMIT 20;
-- Duplicate dest topic mapping (gates topics_new_topic_uq; known
-- documented case: one new_topic_id value x2 -- resolve by approval):
SELECT new_topic_id, COUNT(*) AS c FROM topics
WHERE new_topic_id IS NOT NULL
GROUP BY new_topic_id HAVING c > 1 ORDER BY c DESC LIMIT 20;

-- 4. Topics / claims ------------------------------------------------------
SELECT COUNT(*) AS topics,
       SUM(closed = 1) AS closed,
       SUM(skip = 1) AS skipped,
       SUM(allow_override = 1) AS allow_override,
       SUM(new_topic_id IS NOT NULL) AS mapped
FROM topics;
-- Allowed predicate cross-check: allowed = closed=1 AND skip=0.
-- allow_override rows that are NOT allowed need a human look before
-- deploy (the deploy ledger ignores allow_override for claiming):
SELECT old_root, closed, skip, allow_override, new_topic_id
FROM topics
WHERE allow_override = 1 AND NOT (closed = 1 AND skip = 0)
ORDER BY old_root LIMIT 50;
-- Cursor sanity: cursor past top_msg would seal un-copied messages.
SELECT old_root, cursor, top_msg FROM topics
WHERE top_msg IS NOT NULL AND COALESCE(cursor, 0) > top_msg
ORDER BY old_root LIMIT 50;
SELECT COUNT(*) AS topics_without_top_msg FROM topics
WHERE top_msg IS NULL OR top_msg <= 0;
-- Stale claims, pre-migration shape (no lease_expires_at column yet):
-- verify claimed_at format/age here before any cleanup decision.
SELECT old_root, claimed_by, claimed_at FROM topics
WHERE claimed_by IS NOT NULL ORDER BY claimed_at LIMIT 50;
-- Post-section-1 shape (run after columns exist; errors before):
-- SELECT old_root, claimed_by, claimed_at, lease_expires_at, status
-- FROM topics WHERE claimed_by IS NOT NULL
--   AND (lease_expires_at IS NULL OR lease_expires_at <= unixepoch())
-- ORDER BY old_root LIMIT 50;

-- 5. Post-migration verification (run after migration, before enable) ----
-- SELECT key, value FROM meta WHERE key IN ('db_epoch', 'schema_version');
-- SELECT name FROM sqlite_master WHERE type = 'index'
--   AND name IN ('uploads_topic_old_uq', 'uploads_idem_uq',
--                'uploads_new_uq', 'topics_new_topic_uq');
-- SELECT COUNT(*) AS dispatch_lock_rows FROM dispatch_lock;  -- expect 1
