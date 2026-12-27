-- Lane C staged migration: topic_stats + FTS5(trigram) + keyset index.
-- STAGED ONLY 2026-12-23: NOT applied to prod ssc. Pilot queue is parked
-- (done 67508 / pending 677 / parked 1 / skipped 7116, epoch
-- gori-2026-12-23-1); triggers add one stats-row write per uploads write
-- and FTS triggers index caption/file_name, so applying while the pilot
-- lane may resume would add write amplification + lock contention to the
-- exact queue being debugged. Prod gate: frozen window + full backup +
-- counts re-asserted unchanged + scratch proof (docs/GEMINI-PLAN-LANE-C.md)
-- + API flags flipped only after (TOPIC_STATS / SEARCH_FTS), one at a time.
-- Idempotent: IF NOT EXISTS + backfill upsert + FTS rebuild. Re-running
-- after triggers exist is safe (backfill recomputes from uploads).
-- Rollback: lane_c_rollback.sql (drops triggers/FTS/stats/index only;
-- uploads/topics rows untouched).

CREATE TABLE IF NOT EXISTS topic_stats (
  topic_root INTEGER PRIMARY KEY,
  total INTEGER NOT NULL DEFAULT 0,
  done INTEGER NOT NULL DEFAULT 0,
  pending INTEGER NOT NULL DEFAULT 0,
  parked INTEGER NOT NULL DEFAULT 0,
  skipped INTEGER NOT NULL DEFAULT 0,
  other_status INTEGER NOT NULL DEFAULT 0,
  done_bytes INTEGER NOT NULL DEFAULT 0,
  pending_bytes INTEGER NOT NULL DEFAULT 0,
  parked_bytes INTEGER NOT NULL DEFAULT 0,
  total_bytes INTEGER NOT NULL DEFAULT 0,
  done_video INTEGER NOT NULL DEFAULT 0,
  done_document INTEGER NOT NULL DEFAULT 0,
  done_photo INTEGER NOT NULL DEFAULT 0,
  done_text INTEGER NOT NULL DEFAULT 0,
  updated_at INTEGER NOT NULL DEFAULT 0
);

-- Backfill (raw ledger counts; NOT deduped-by-new_msg_id display counts.
-- The 231 shared-new excess rows are counted raw here on purpose: admin/
-- status/pending arithmetic is raw, course display dedupe stays read-side
-- until the shared-new decision lands.)
INSERT INTO topic_stats(topic_root,total, done, pending, parked, skipped, other_status, done_bytes, pending_bytes, parked_bytes, total_bytes, done_video, done_document, done_photo, done_text,updated_at)
SELECT topic_root,COALESCE(SUM(1),0), COALESCE(SUM((status='done')),0), COALESCE(SUM((status='pending')),0), COALESCE(SUM((status='parked')),0), COALESCE(SUM((status='skipped')),0), COALESCE(SUM((status NOT IN ('done','pending','parked','skipped'))),0), COALESCE(SUM((CASE WHEN status='done' THEN COALESCE(size,0) ELSE 0 END)),0), COALESCE(SUM((CASE WHEN status='pending' THEN COALESCE(size,0) ELSE 0 END)),0), COALESCE(SUM((CASE WHEN status='parked' THEN COALESCE(size,0) ELSE 0 END)),0), COALESCE(SUM(COALESCE(size,0)),0), COALESCE(SUM((status='done' AND COALESCE(kind,'')='video')),0), COALESCE(SUM((status='done' AND COALESCE(kind,'')='document')),0), COALESCE(SUM((status='done' AND COALESCE(kind,'')='photo')),0), COALESCE(SUM((status='done' AND COALESCE(kind,'')='text')),0),unixepoch() FROM uploads GROUP BY topic_root
ON CONFLICT(topic_root) DO UPDATE SET
total=excluded.total, done=excluded.done, pending=excluded.pending, parked=excluded.parked, skipped=excluded.skipped, other_status=excluded.other_status, done_bytes=excluded.done_bytes, pending_bytes=excluded.pending_bytes, parked_bytes=excluded.parked_bytes, total_bytes=excluded.total_bytes, done_video=excluded.done_video, done_document=excluded.done_document, done_photo=excluded.done_photo, done_text=excluded.done_text,updated_at=unixepoch();

DROP TRIGGER IF EXISTS topic_stats_ai;
DROP TRIGGER IF EXISTS topic_stats_ad;
DROP TRIGGER IF EXISTS topic_stats_au;
CREATE TRIGGER topic_stats_ai AFTER INSERT ON uploads BEGIN
  INSERT INTO topic_stats(topic_root,total, done, pending, parked, skipped, other_status, done_bytes, pending_bytes, parked_bytes, total_bytes, done_video, done_document, done_photo, done_text,updated_at) VALUES(NEW.topic_root,(1), ((NEW.status='done')), ((NEW.status='pending')), ((NEW.status='parked')), ((NEW.status='skipped')), ((NEW.status NOT IN ('done','pending','parked','skipped'))), ((CASE WHEN NEW.status='done' THEN COALESCE(NEW.size,0) ELSE 0 END)), ((CASE WHEN NEW.status='pending' THEN COALESCE(NEW.size,0) ELSE 0 END)), ((CASE WHEN NEW.status='parked' THEN COALESCE(NEW.size,0) ELSE 0 END)), (COALESCE(NEW.size,0)), ((NEW.status='done' AND COALESCE(NEW.kind,'')='video')), ((NEW.status='done' AND COALESCE(NEW.kind,'')='document')), ((NEW.status='done' AND COALESCE(NEW.kind,'')='photo')), ((NEW.status='done' AND COALESCE(NEW.kind,'')='text')),unixepoch()) ON CONFLICT(topic_root) DO UPDATE SET total=total+excluded.total, done=done+excluded.done, pending=pending+excluded.pending, parked=parked+excluded.parked, skipped=skipped+excluded.skipped, other_status=other_status+excluded.other_status, done_bytes=done_bytes+excluded.done_bytes, pending_bytes=pending_bytes+excluded.pending_bytes, parked_bytes=parked_bytes+excluded.parked_bytes, total_bytes=total_bytes+excluded.total_bytes, done_video=done_video+excluded.done_video, done_document=done_document+excluded.done_document, done_photo=done_photo+excluded.done_photo, done_text=done_text+excluded.done_text,updated_at=unixepoch();
END;
CREATE TRIGGER topic_stats_ad AFTER DELETE ON uploads BEGIN
  INSERT INTO topic_stats(topic_root,total, done, pending, parked, skipped, other_status, done_bytes, pending_bytes, parked_bytes, total_bytes, done_video, done_document, done_photo, done_text,updated_at) VALUES(OLD.topic_root,-1*(1), -1*((OLD.status='done')), -1*((OLD.status='pending')), -1*((OLD.status='parked')), -1*((OLD.status='skipped')), -1*((OLD.status NOT IN ('done','pending','parked','skipped'))), -1*((CASE WHEN OLD.status='done' THEN COALESCE(OLD.size,0) ELSE 0 END)), -1*((CASE WHEN OLD.status='pending' THEN COALESCE(OLD.size,0) ELSE 0 END)), -1*((CASE WHEN OLD.status='parked' THEN COALESCE(OLD.size,0) ELSE 0 END)), -1*(COALESCE(OLD.size,0)), -1*((OLD.status='done' AND COALESCE(OLD.kind,'')='video')), -1*((OLD.status='done' AND COALESCE(OLD.kind,'')='document')), -1*((OLD.status='done' AND COALESCE(OLD.kind,'')='photo')), -1*((OLD.status='done' AND COALESCE(OLD.kind,'')='text')),unixepoch()) ON CONFLICT(topic_root) DO UPDATE SET total=total+excluded.total, done=done+excluded.done, pending=pending+excluded.pending, parked=parked+excluded.parked, skipped=skipped+excluded.skipped, other_status=other_status+excluded.other_status, done_bytes=done_bytes+excluded.done_bytes, pending_bytes=pending_bytes+excluded.pending_bytes, parked_bytes=parked_bytes+excluded.parked_bytes, total_bytes=total_bytes+excluded.total_bytes, done_video=done_video+excluded.done_video, done_document=done_document+excluded.done_document, done_photo=done_photo+excluded.done_photo, done_text=done_text+excluded.done_text,updated_at=unixepoch();
END;
CREATE TRIGGER topic_stats_au AFTER UPDATE OF status,kind,size,topic_root ON uploads BEGIN
  INSERT INTO topic_stats(topic_root,total, done, pending, parked, skipped, other_status, done_bytes, pending_bytes, parked_bytes, total_bytes, done_video, done_document, done_photo, done_text,updated_at) VALUES(OLD.topic_root,-1*(1), -1*((OLD.status='done')), -1*((OLD.status='pending')), -1*((OLD.status='parked')), -1*((OLD.status='skipped')), -1*((OLD.status NOT IN ('done','pending','parked','skipped'))), -1*((CASE WHEN OLD.status='done' THEN COALESCE(OLD.size,0) ELSE 0 END)), -1*((CASE WHEN OLD.status='pending' THEN COALESCE(OLD.size,0) ELSE 0 END)), -1*((CASE WHEN OLD.status='parked' THEN COALESCE(OLD.size,0) ELSE 0 END)), -1*(COALESCE(OLD.size,0)), -1*((OLD.status='done' AND COALESCE(OLD.kind,'')='video')), -1*((OLD.status='done' AND COALESCE(OLD.kind,'')='document')), -1*((OLD.status='done' AND COALESCE(OLD.kind,'')='photo')), -1*((OLD.status='done' AND COALESCE(OLD.kind,'')='text')),unixepoch()) ON CONFLICT(topic_root) DO UPDATE SET total=total+excluded.total, done=done+excluded.done, pending=pending+excluded.pending, parked=parked+excluded.parked, skipped=skipped+excluded.skipped, other_status=other_status+excluded.other_status, done_bytes=done_bytes+excluded.done_bytes, pending_bytes=pending_bytes+excluded.pending_bytes, parked_bytes=parked_bytes+excluded.parked_bytes, total_bytes=total_bytes+excluded.total_bytes, done_video=done_video+excluded.done_video, done_document=done_document+excluded.done_document, done_photo=done_photo+excluded.done_photo, done_text=done_text+excluded.done_text,updated_at=unixepoch();
  INSERT INTO topic_stats(topic_root,total, done, pending, parked, skipped, other_status, done_bytes, pending_bytes, parked_bytes, total_bytes, done_video, done_document, done_photo, done_text,updated_at) VALUES(NEW.topic_root,(1), ((NEW.status='done')), ((NEW.status='pending')), ((NEW.status='parked')), ((NEW.status='skipped')), ((NEW.status NOT IN ('done','pending','parked','skipped'))), ((CASE WHEN NEW.status='done' THEN COALESCE(NEW.size,0) ELSE 0 END)), ((CASE WHEN NEW.status='pending' THEN COALESCE(NEW.size,0) ELSE 0 END)), ((CASE WHEN NEW.status='parked' THEN COALESCE(NEW.size,0) ELSE 0 END)), (COALESCE(NEW.size,0)), ((NEW.status='done' AND COALESCE(NEW.kind,'')='video')), ((NEW.status='done' AND COALESCE(NEW.kind,'')='document')), ((NEW.status='done' AND COALESCE(NEW.kind,'')='photo')), ((NEW.status='done' AND COALESCE(NEW.kind,'')='text')),unixepoch()) ON CONFLICT(topic_root) DO UPDATE SET total=total+excluded.total, done=done+excluded.done, pending=pending+excluded.pending, parked=parked+excluded.parked, skipped=skipped+excluded.skipped, other_status=other_status+excluded.other_status, done_bytes=done_bytes+excluded.done_bytes, pending_bytes=pending_bytes+excluded.pending_bytes, parked_bytes=parked_bytes+excluded.parked_bytes, total_bytes=total_bytes+excluded.total_bytes, done_video=done_video+excluded.done_video, done_document=done_document+excluded.done_document, done_photo=done_photo+excluded.done_photo, done_text=done_text+excluded.done_text,updated_at=unixepoch();
END;

-- FTS5 trigram = substring search, the LIKE '%term%' semantics the API
-- uses today, without scanning file_name/caption/title. External-content
-- so no text is duplicated beyond the index. Term length >= 3 only;
-- shorter/numeric terms keep the existing LIKE/id path in the API.
CREATE VIRTUAL TABLE IF NOT EXISTS uploads_fts USING fts5(
  file_name, caption, content='uploads', content_rowid='id',
  tokenize='trigram');
CREATE VIRTUAL TABLE IF NOT EXISTS topics_fts USING fts5(
  title, content='topics', content_rowid='old_root',
  tokenize='trigram');
INSERT INTO uploads_fts(uploads_fts) VALUES('rebuild');
INSERT INTO topics_fts(topics_fts) VALUES('rebuild');

DROP TRIGGER IF EXISTS uploads_fts_ai;
DROP TRIGGER IF EXISTS uploads_fts_ad;
DROP TRIGGER IF EXISTS uploads_fts_au;
CREATE TRIGGER uploads_fts_ai AFTER INSERT ON uploads BEGIN
  INSERT INTO uploads_fts(rowid,file_name,caption)
  VALUES(NEW.id,NEW.file_name,NEW.caption);
END;
CREATE TRIGGER uploads_fts_ad AFTER DELETE ON uploads BEGIN
  INSERT INTO uploads_fts(uploads_fts,rowid,file_name,caption)
  VALUES('delete',OLD.id,OLD.file_name,OLD.caption);
END;
CREATE TRIGGER uploads_fts_au AFTER UPDATE OF file_name,caption ON uploads BEGIN
  INSERT INTO uploads_fts(uploads_fts,rowid,file_name,caption)
  VALUES('delete',OLD.id,OLD.file_name,OLD.caption);
  INSERT INTO uploads_fts(rowid,file_name,caption)
  VALUES(NEW.id,NEW.file_name,NEW.caption);
END;
DROP TRIGGER IF EXISTS topics_fts_ai;
DROP TRIGGER IF EXISTS topics_fts_ad;
DROP TRIGGER IF EXISTS topics_fts_au;
CREATE TRIGGER topics_fts_ai AFTER INSERT ON topics BEGIN
  INSERT INTO topics_fts(rowid,title) VALUES(NEW.old_root,NEW.title);
END;
CREATE TRIGGER topics_fts_ad AFTER DELETE ON topics BEGIN
  INSERT INTO topics_fts(topics_fts,rowid,title)
  VALUES('delete',OLD.old_root,OLD.title);
END;
CREATE TRIGGER topics_fts_au AFTER UPDATE OF title ON topics BEGIN
  INSERT INTO topics_fts(topics_fts,rowid,title)
  VALUES('delete',OLD.old_root,OLD.title);
  INSERT INTO topics_fts(rowid,title) VALUES(NEW.old_root,NEW.title);
END;

-- Keyset pagination support for /api/search: outer order is
-- (tier, course_title NOCASE, old_msg_id, id); tier/title are computed/
-- joined, so the index that helps the dedupe+scan side is the covering
-- done-media probe below. Cursor predicate itself needs no OFFSET scan.
CREATE INDEX IF NOT EXISTS uploads_done_media_keyset
  ON uploads(status,kind,topic_root,old_msg_id,id,new_msg_id);
