"""Tail/middle repair: verified deletes first, then ONE ledger transaction.

Old tail-repair trusted the caller, never verified Telegram deletes, purged
rows for placeholders it never deleted, and a retry after a lost response
purged replayed rows and rewound again. Rules here:
  * repair_id is idempotent: re-applying an applied repair is a no-op.
  * Delete set includes done + dead placeholders + skipped rows with a real
    new_msg_id, plus scan-supplied orphan ids. Nothing is purged from the
    ledger that was not in the verified delete set.
  * Deletes are verified per id (transport returns confirmed-gone ids, or a
    re-search confirms absence). Incomplete verification => no purge, no
    cursor rewind, repair stays 'planned' for retry.
  * Purge + cursor rewind happen in one transaction, cursor rewinds only to
    the predecessor of the hole (middle-skip: replay hole..suffix in order).
  * No deletes run from this module without the caller passing an approved
    plan; planning itself is read-only.
"""
from __future__ import annotations

import hashlib
import json

from .ledger import Ledger
from .models import INT64_MAX, Claim


def plan_hash(topic_root, hole_old_msg_id, delete_new_ids,
              planned_old_ids) -> str:
    """Canonical hash of the exact approved plan (sweep2 F1): the
    approver signs THIS set; apply refuses if the stored plan
    differs from the hash that was approved."""
    canonical = json.dumps(
        {"topic_root": topic_root, "hole": hole_old_msg_id,
         "delete": sorted(delete_new_ids),
         "planned": sorted(planned_old_ids)},
        sort_keys=True, separators=(",", ":"))
    return hashlib.sha256(canonical.encode()).hexdigest()


def _valid_ids(name, ids):
    if isinstance(ids, (str, bytes)) or ids is None:
        raise ValueError(f"{name} must be an iterable of positive ints")
    try:
        items = list(ids)
    except TypeError:
        raise ValueError(f"{name} must be an iterable of positive ints")
    for i in items:
        if type(i) is not int or i <= 0 or i > INT64_MAX:
            raise ValueError(f"{name} entry {i!r} is not a positive int64")
    return items


def plan_repair(ledger: Ledger, repair_id: str, topic_root: int,
                hole_old_msg_id: int, orphan_new_ids=(),
                verified_dest_ids=None) -> dict:
    """verified_dest_ids: ids from a fresh snapshot of the MAPPED
    dest topic. Orphan ids (no ledger row) are delete targets with
    no other provenance, so each must be verified present in that
    snapshot at plan time (sweep2 F1) -- an unverified orphan id
    could be another topic's/site-linked message."""
    if (isinstance(topic_root, bool) or not isinstance(topic_root, int)
            or topic_root <= 0 or isinstance(hole_old_msg_id, bool)
            or not isinstance(hole_old_msg_id, int) or hole_old_msg_id <= 0):
        raise ValueError("topic_root/hole_old_msg_id must be positive ints")
    if ledger.topic(topic_root) is None:
        raise ValueError(f"unknown topic_root={topic_root}; refusing repair plan")
    orphans = _valid_ids("orphan_new_ids", orphan_new_ids)
    if orphans:
        if verified_dest_ids is None:
            raise ValueError(
                "orphan_new_ids require verified_dest_ids from a fresh "
                "mapped-dest snapshot; unverified orphans refused")
        verified = set(_valid_ids("verified_dest_ids", verified_dest_ids))
        unverified = [i for i in orphans if i not in verified]
        if unverified:
            raise ValueError(
                f"orphan ids {unverified} not present in verified dest "
                "snapshot; refusing plan")
    # Planned purge set = ALL suffix rows (incl. intent/parked/skipped/
    # dead-without-id): leaving a settled skipped/dead suffix row behind
    # would keep the hole sealed after repair. Delete set = real dest
    # ids only, verified before purge.
    rows = ledger.db.execute(
        """SELECT old_msg_id, new_msg_id, status FROM uploads
           WHERE topic_root=? AND old_msg_id>=? ORDER BY old_msg_id""",
        (topic_root, hole_old_msg_id)).fetchall()
    delete_ids = sorted({r[1] for r in rows if r[1] and r[1] > 0}
                        | set(orphans))
    saved = ledger.save_repair(repair_id, topic_root, hole_old_msg_id, delete_ids,
                               planned_old_ids=[r[0] for r in rows])
    planned_ids = json.loads(saved["planned_old_ids"])
    delete_saved = json.loads(saved["delete_new_ids"])
    return {"repair_id": repair_id, "topic_root": topic_root,
            "hole_old_msg_id": hole_old_msg_id,
            "delete_new_ids": delete_saved,
            "planned_old_ids": planned_ids,
            "plan_hash": plan_hash(topic_root, hole_old_msg_id,
                                   delete_saved, planned_ids),
            "state": saved["state"],
            "suffix_rows": [{"old_msg_id": r[0], "new_msg_id": r[1], "status": r[2]}
                            for r in rows]}


def apply_repair(ledger: Ledger, claim: Claim, transport, dest_topic_id: int,
                 repair_id: str, approved: bool = False, now=None,
                 approved_plan_hash=None) -> dict:
    import time as _time
    now = _time.time() if now is None else now
    if approved is not True:
        raise PermissionError("repair deletes require explicit approval of the plan")
    rep = ledger.repair(repair_id)
    if rep is None:
        raise KeyError(repair_id)
    if rep["topic_root"] != claim.topic_root:
        raise PermissionError("repair topic != claim topic (IDOR)")
    if rep["state"] == "applied":
        return {"repair_id": repair_id, "state": "already_applied", "purged": 0}
    delete_ids = json.loads(rep["delete_new_ids"])
    planned_pre = json.loads(rep.get("planned_old_ids") or "[]")
    if (not isinstance(delete_ids, list)
            or any(type(i) is not int or i <= 0 or i > INT64_MAX
                   for i in delete_ids)
            or len(set(delete_ids)) != len(delete_ids)
            or not isinstance(planned_pre, list)
            or any(type(i) is not int or i <= 0 for i in planned_pre)):
        raise ValueError("repair plan malformed; refusing")
    if approved_plan_hash is not None and approved_plan_hash != plan_hash(
            rep["topic_root"], rep["hole_old_msg_id"], delete_ids,
            planned_pre):
        raise PermissionError(
            "stored repair plan != approved plan hash; refusing deletes")
    # Dest must BE the mapped dest (F1/F3): deleting by id in a
    # caller-supplied wrong topic can destroy another course's copies.
    topic_row = ledger.topic(rep["topic_root"])
    mapped = topic_row["dest_topic_id"] if topic_row else None
    if not mapped or dest_topic_id != mapped:
        raise PermissionError(
            f"repair dest_topic_id={dest_topic_id!r} != mapped dest "
            f"{mapped!r}; refusing deletes")
    # Fencing BEFORE any delete: a zombie/expired claim must not delete
    # dest messages and only then fail the ledger transaction.
    ledger._assert_fencing(claim, now)
    if delete_ids:
        result = transport.delete_messages(dest_topic_id, delete_ids)
        if not isinstance(result, dict):
            return {"repair_id": repair_id, "state": "deletes_unverified",
                    "unverified": delete_ids, "purged": 0}
        confirmed = {i for i in result.get("confirmed_gone", [])
                     if type(i) is int}
        # Verify by re-search too: anything still present blocks the purge.
        still = {d.new_msg_id for d in transport.list_dest(dest_topic_id)}
        missing_confirm = [i for i in delete_ids if i not in confirmed or i in still]
        if missing_confirm:
            return {"repair_id": repair_id, "state": "deletes_unverified",
                    "unverified": missing_confirm, "purged": 0}
    hole = rep["hole_old_msg_id"]
    ledger.db.execute("BEGIN IMMEDIATE")
    try:
        ledger._assert_fencing(claim, now)
        pred = ledger.db.execute(
            """SELECT COALESCE(MAX(old_msg_id),0) FROM uploads
               WHERE topic_root=? AND old_msg_id<? AND status IN ('done','dead','skipped')""",
            (rep["topic_root"], hole)).fetchone()[0]
        # Purge ONLY rows in the approved plan. Rows inserted between
        # plan and apply were never delete-verified in Telegram; purging
        # them (old >=hole delete) orphans their dest copies.
        planned = json.loads(rep.get("planned_old_ids") or "[]")
        if (not isinstance(planned, list)
                or any(type(i) is not int or i <= 0 for i in planned)):
            raise ValueError("repair planned set malformed; refusing purge")
        purged = 0
        if planned:
            # Chunked IN lists: a suffix repair over a large topic
            # would exceed the 999-parameter limit in one statement.
            for i in range(0, len(planned), 500):
                chunk = planned[i:i + 500]
                marks = ",".join("?" * len(chunk))
                purged += ledger.db.execute(
                    f"DELETE FROM uploads WHERE topic_root=? "
                    f"AND old_msg_id IN ({marks})",
                    (rep["topic_root"], *chunk)).rowcount
        # Empty plan purges NOTHING. The old >=hole fallback purged
        # rows inserted between plan and apply whose dest copies
        # were never delete-verified (orphaned copies).
        # Rewind only: never raise cursor past an earlier hole.
        ledger.db.execute(
            "UPDATE topics SET cursor=MIN(cursor, ?) WHERE topic_root=?",
            (pred, rep["topic_root"]))
        ledger.db.execute("UPDATE repairs SET state='applied' WHERE repair_id=?",
                          (repair_id,))
        ledger.db.execute("COMMIT")
    except Exception:
        ledger.db.execute("ROLLBACK")
        raise
    return {"repair_id": repair_id, "state": "applied", "purged": purged,
            "cursor": ledger.topic(rep["topic_root"])["cursor"], "replay_from": hole}
