-- Lane C rollback: drops ONLY Lane C objects. uploads/topics untouched.
DROP TRIGGER IF EXISTS topic_stats_ai;
DROP TRIGGER IF EXISTS topic_stats_ad;
DROP TRIGGER IF EXISTS topic_stats_au;
DROP TRIGGER IF EXISTS uploads_fts_ai;
DROP TRIGGER IF EXISTS uploads_fts_ad;
DROP TRIGGER IF EXISTS uploads_fts_au;
DROP TRIGGER IF EXISTS topics_fts_ai;
DROP TRIGGER IF EXISTS topics_fts_ad;
DROP TRIGGER IF EXISTS topics_fts_au;
DROP TABLE IF EXISTS uploads_fts;
DROP TABLE IF EXISTS topics_fts;
DROP TABLE IF EXISTS topic_stats;
DROP INDEX IF EXISTS uploads_done_media_keyset;
