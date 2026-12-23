-- Gori died deploy rollback: undo migration.sql structure.
-- LOCAL REFERENCE ONLY. Run only frozen, with the pre-migration
-- backup/export at hand, and only after the new write paths are
-- stopped (workflow disabled, cron paused, panel dispatch off).
--
-- WHAT THIS CANNOT UNDO:
--   * Sibling collapse and shared-new deletes are IRREVERSIBLE
--     without the section-4 export from migration.sql. With the
--     export saved, removed rows can be re-inserted by id; without
--     it, restore from the pre-migration backup is the only path.
--   * Stale-claim cleanup (cleared claimed_by/lease) is not restored;
--     claims are leases, not data -- affected topics simply become
--     claimable again, which is the safe direction.
--   * Rows written by the fixed system after migration (intents,
--     manifest rows, fencing tokens) stay in uploads/topics. Rolling
--     back structure does not un-copy Telegram messages; any dest
--     copies made post-migration need the repair/delete flow, not
--     this file.
--   * Added columns are LEFT IN PLACE deliberately: DROP COLUMN on
--     libSQL/Turso is not proven here, the columns are nullable or
--     defaulted, and legacy code ignoring them is safer than a
--     half-applied column drop. Remove them only via a separately
--     approved, scratch-proven change.

-- 1. Unique + quota indexes added by migration section 5.
DROP INDEX IF EXISTS uploads_topic_old_uq;
DROP INDEX IF EXISTS uploads_idem_uq;
DROP INDEX IF EXISTS uploads_new_uq;
DROP INDEX IF EXISTS topics_new_topic_uq;
DROP INDEX IF EXISTS uploads_topic_status;
DROP INDEX IF EXISTS uploads_site;
DROP INDEX IF EXISTS uploads_new_msg;
DROP INDEX IF EXISTS uploads_fp;
DROP INDEX IF EXISTS uploads_known_new;
DROP INDEX IF EXISTS topics_pending;
DROP INDEX IF EXISTS topics_claim;

-- 2. New tables. WARNING: dropping source_manifest /
--    topic_create_intents destroys head-of-line and topic-create
--    state; export them first if any fixed-system wave has run.
--    dispatch_lock is pure coordination state and safe to drop once
--    every door is stopped; its last_dispatch/last_shards/
--    last_results Worker columns go with it (no data loss: they only
--    record the most recent dispatch wave for interval suppression
--    and status, and a recreated lock starts NULL = never).
DROP TABLE IF EXISTS dispatch_lock;
DROP TABLE IF EXISTS source_manifest;
DROP TABLE IF EXISTS topic_create_intents;

-- 3. Epoch / schema stamps. Removing db_epoch makes every fixed
--    surface refuse to start (assert_epoch fails closed) -- that is
--    intended during rollback, but panel/cron/site must be reverted
--    to legacy builds in the same window or they will alarm-refuse.
DELETE FROM meta WHERE key IN ('db_epoch', 'epoch', 'schema_version');

-- 4. Added columns: intentionally NOT dropped (see header).
--    topics:  fencing_token, lease_expires_at, status, dest_title,
--             park_old_msg_id, park_reason, retry_after, park_count
--    uploads: idempotency_key, fencing_token, attempts, placeholder,
--             park_reason, retry_after, media_kind, file_name, size,
--             caption, fingerprint, updated_at, worker_id
--    dispatch_lock last_dispatch/last_shards/last_results: dropped
--             with the table in section 2; if the table is kept
--             instead, leave the columns (nullable, legacy-safe).
--    (whichever of these the runner actually added; pre-existing
--    legacy columns must never be dropped by rollback.)
