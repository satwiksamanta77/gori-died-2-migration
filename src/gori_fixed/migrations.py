"""Legacy-ledger migration simulation: dedupe, THEN unique index.

Old ledger had no UNIQUE(topic_root, old_msg_id): read-then-write bulk
inserted duplicate done rows (concurrent, in-batch, done-after-dead).
Migration order matters: adding the index first fails on existing dupes;
deduping keep-earliest deletes the site-linked copy. Keep rule: done
beats dead/skipped, then latest new_msg_id (the copy the site links to).
Run frozen, after backup, with the removed-row export reviewed.
"""
from __future__ import annotations


def dedupe_legacy_uploads(db):
    """Return removed rows (export for review); keep site-linked copy."""
    # Stream the scan (was: materialise every row incl. captions);
    # only the keep-map (one row per identity) + removed export stay.
    keep, removed = {}, []
    rank = {"done": 2, "dead": 1, "skipped": 0}
    for row in db.execute(
            "SELECT rowid AS _rid, * FROM uploads "
            "ORDER BY topic_root, old_msg_id"):
        r = dict(row)
        key = (r["topic_root"], r["old_msg_id"])
        score = (rank.get(r["status"], 0), r["new_msg_id"] or 0)
        if key not in keep or score > keep[key][0]:
            if key in keep:
                removed.append(keep[key][1])
            keep[key] = (score, r)
        else:
            removed.append(r)
    if db.in_transaction:
        db.execute("COMMIT")  # frozen migration: flush pending legacy rows
    db.execute("BEGIN IMMEDIATE")
    try:
        for i in range(0, len(removed), 500):
            db.executemany("DELETE FROM uploads WHERE rowid=?",
                           [(r["_rid"],) for r in removed[i:i + 500]])
        db.execute("COMMIT")
    except Exception:
        db.execute("ROLLBACK")
        raise
    return removed


def add_unique_index(db):
    dup = db.execute(
        "SELECT topic_root, old_msg_id, COUNT(*) c FROM uploads "
        "GROUP BY topic_root, old_msg_id HAVING c > 1 LIMIT 1").fetchone()
    if dup is not None:
        raise RuntimeError(
            "duplicate (topic_root, old_msg_id) rows remain; run "
            "dedupe_legacy_uploads first, then add the unique index")
    db.execute("CREATE UNIQUE INDEX IF NOT EXISTS uploads_topic_old_uq "
               "ON uploads(topic_root, old_msg_id)")
