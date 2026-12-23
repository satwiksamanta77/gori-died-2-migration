"""Placeholder-slot CLI phases (reserve / work / rollback).

Default OFF: cli.execute refuses slot phases unless
GORI_SLOT_MODE=1, --topic and --pilot are set, and --shard is a
real shard 0-4. One process = one shard = one session, as always.

reserve (shard 0, topic claim): fetch the strict unsettled prefix
-- a parked head is part of that prefix and is eligible when
retry-due (retry_after NULL/past) with no dest id; a parked
not-due head, or any candidate already holding a dest id, BLOCKS
the batch (trim/refuse, never skip to the pending tail). Trim at
the first slot-ineligible message, refuse if a real copy or dummy
already exists in dest for any candidate, register the manifest,
reserve the batch, release the topic claim. No dummy is created
here (creator must be the editing shard), so a clean refusal has
sent nothing and must release flush-confirmed: releasing
unconfirmed quarantines the topic and every retry then fails
slot_not_claimed with counts frozen (pilot10-a).

work (each shard): claim the (batch, shard) range, fetch own
source messages, create own dummies in turn order, barrier, edit
own dummies in parallel with the other shard jobs.

rollback (each shard): delete own dummy/edited messages in
reverse order, verify gone, revert rows to pending. Reserved-only
rows revert without a delete. Rolling back after partial edits
must include the edited rows too, or re-append order breaks.
"""
from __future__ import annotations

import os
import time

from gori_fixed.models import FencingError, HeadOfLineError, LeaseLost
from gori_fixed.slots import (SlotConfig, SlotEngine,
                              slot_ineligible_reason)


def _fetch(transport, topic_root, ids):
    detailed = getattr(transport, "fetch_source_messages_detailed",
                       None)
    if callable(detailed):
        got = detailed(topic_root, ids)
        return (got.get("messages") or [], got.get("missing") or [],
                got.get("wrong_topic") or [])
    return transport.fetch_source_messages(topic_root, ids), [], []


def execute_slots(args, ledger, transport, topic_entries,
                  expected_epoch, log):
    from .cli import Heartbeat, split_strict_prefix
    phase = args.slot_phase
    topic_root = args.topic
    entry = next((t for t in topic_entries
                  if t and t["topic_root"] == topic_root), None)
    if not entry or not entry.get("closed") \
            or not entry.get("allowed") \
            or not entry.get("dest_topic_id"):
        log("slot_refused", phase=phase, topic_root=topic_root,
            reason="topic not closed+allowed+mapped")
        return 2
    dest_topic_id = entry["dest_topic_id"]
    budget_s, lease_s = args.budget_minutes * 60, args.lease_minutes * 60
    deadline = time.time() + budget_s
    shard = int(args.shard)
    worker_id = f"slot-shard-{shard}-{os.getpid()}"
    if hasattr(transport, "set_wave_deadline"):
        transport.set_wave_deadline(deadline)

    if phase == "reserve":
        if shard != 0:
            log("slot_refused", phase=phase,
                reason="reserve is shard 0 only (coordinator)")
            return 4
        claim = ledger.claim(topic_root, worker_id, lease_s, budget_s)
        if claim is None:
            log("slot_not_claimed", phase=phase, topic_root=topic_root)
            return 2
        hb = Heartbeat(ledger, claim, lease_s)
        hb.start()
        flush = False
        try:
            ledger.assert_epoch(expected_epoch)
            # Strict unsettled prefix, status-aware. The old code
            # kept only old_msg_id from pending_uploads, discarding
            # status/retry_after/new_msg_id: a parked head was
            # neither explicitly admitted when retry-due nor
            # cleanly blocked when not-due / already holding a
            # dest id -- it surfaced only as a late generic
            # refusal (dest-marker hit / reserve HeadOfLine).
            # Group siblings by old_msg_id: any sibling holding a
            # dest id, or parked not-due, blocks that id.
            now = time.time()
            by_old = {}
            for r in ledger.pending_uploads(
                    topic_root, limit=min(500, args.pilot + 11)):
                by_old.setdefault(r["old_msg_id"], []).append(r)
            ids, blocked = [], None
            for old in sorted(by_old):
                if len(ids) >= args.pilot:
                    break
                sibs = by_old[old]
                if any(s.get("new_msg_id") for s in sibs):
                    blocked = (old, "already has a dest id; "
                               "adopt/repair via normal wave first")
                    break
                not_due = [s["retry_after"] for s in sibs
                           if s.get("status") == "parked"
                           and s.get("retry_after") is not None
                           and s["retry_after"] > now]
                if not_due:
                    blocked = (old, f"parked_not_due "
                               f"retry_after={min(not_due)}")
                    break
                if not any(s.get("status") in (
                        "pending", "intent", "parked", "failed",
                        "sent_unverified") for s in sibs):
                    blocked = (old, "status "
                               f"{sibs[0].get('status')!r} cannot "
                               "reserve a slot")
                    break
                ids.append(old)
            if blocked and not ids:
                log("slot_reserve_refused", topic_root=topic_root,
                    head=blocked[0], reason=blocked[1])
                flush = not hb.lost
                return 2
            if blocked:
                log("slot_batch_trimmed", at=blocked[0],
                    reason=blocked[1], kept=len(ids))
            if not ids:
                log("slot_reserve_empty", topic_root=topic_root)
                flush = not hb.lost
                return 2
            if hasattr(ledger, "register_expected_ids"):
                ledger.register_expected_ids(claim, ids)
            fetched, missing, wrong = _fetch(transport, topic_root, ids)
            prefix, missing_head, reason, _extra = split_strict_prefix(
                topic_root, ids, fetched, missing, wrong)
            batch = []
            for m in prefix:
                bad = slot_ineligible_reason(m)
                if bad:
                    log("slot_batch_trimmed", at=m.old_msg_id,
                        reason=bad, kept=len(batch))
                    break
                batch.append(m)
            if not batch:
                log("slot_reserve_refused", topic_root=topic_root,
                    head=ids[0],
                    reason=reason or "head slot-ineligible")
                flush = not hb.lost
                return 2
            # No real copy / dummy may already exist for a candidate:
            # slotting beside one duplicates content in dest.
            for m in batch:
                hits = transport.search_dest(
                    dest_topic_id,
                    marker_prefix=m.idempotency_key[:16])
                if hits:
                    log("slot_reserve_refused", topic_root=topic_root,
                        old_msg_id=m.old_msg_id,
                        reason="dest already has marker copy/dummy; "
                               "adopt/repair via normal wave first")
                    flush = not hb.lost
                    return 2
            ledger.register_manifest(claim, batch)
            # Intent rows must exist before reserve (ledger-first).
            for m in batch:
                ledger.begin_intent(claim, m)
            info = ledger.reserve_slot_batch(
                claim, args.slot_batch_id, batch, shard_count=5)
            flush = not hb.lost
            log("slot_reserved", **info)
            return 0
        except HeadOfLineError as exc:
            # Clean refusal: reserve sends nothing to dest, and
            # manifest/intent registration is ledgered + idempotent.
            # Release flush-confirmed (unless the lease was lost)
            # or the topic quarantines and no retry can ever claim.
            log("slot_alarm", phase=phase,
                error=f"{type(exc).__name__}: {exc}")
            flush = not hb.lost
            return 3
        except (FencingError, LeaseLost) as exc:
            log("slot_alarm", phase=phase,
                error=f"{type(exc).__name__}: {exc}")
            return 3
        finally:
            hb.stop()
            ledger.release(claim, flush_confirmed=flush)

    # work / rollback: per-(batch, shard) claim, no topic claim.
    slot_claim = ledger.claim_slot_shard(
        args.slot_batch_id, shard, worker_id, lease_s, budget_s)
    if slot_claim is None:
        log("slot_not_claimed", phase=phase, shard=shard,
            batch_id=args.slot_batch_id)
        return 2
    if slot_claim.topic_root != topic_root:
        log("slot_refused", phase=phase,
            reason="batch topic != --topic")
        ledger.release_slot(slot_claim)
        return 4

    class _SlotHeartbeat:
        """Heartbeat thread adapter: ledger.heartbeat_slot raises
        LeaseLost instead of returning False."""
        def __init__(self):
            self.lost = False
        def heartbeat(self, claim, lease_seconds):
            try:
                return ledger.heartbeat_slot(claim, lease_seconds)
            except Exception:
                self.lost = True
                return False

    hb_adapter = _SlotHeartbeat()
    hb = Heartbeat(hb_adapter, slot_claim, lease_s)
    hb.start()
    try:
        ledger.assert_epoch(expected_epoch)
        rows = [r for r in ledger.slot_rows(args.slot_batch_id)
                if r.get("slot_shard") == shard]
        ids = [r["old_msg_id"] for r in rows]
        fetched, missing, wrong = _fetch(transport, topic_root, ids)
        msgs_by_id = {m.old_msg_id: m for m in fetched
                      if m.topic_root == topic_root}
        if phase == "work":
            engine = SlotEngine(ledger, transport, SlotConfig(
                shard_count=5, flood_cap_s=budget_s))
            result = engine.work_shard(
                slot_claim, dest_topic_id, msgs_by_id,
                deadline=deadline)
            log("slot_work_done", batch_id=result.batch_id,
                shard=result.shard, created=result.created,
                edited=result.edited, adopted=result.adopted,
                parked_at=result.parked_at, reason=result.reason,
                budget_stop=result.budget_stop)
            if result.alarms:
                return 3
            return 2 if result.parked_at is not None else 0
        # rollback, reverse order, delete-verify before revert
        worst = 0
        for row in reversed(rows):
            msg = msgs_by_id.get(row["old_msg_id"])
            if msg is None:
                log("slot_rollback_refused",
                    old_msg_id=row["old_msg_id"],
                    reason="source not fetched; cannot revert safely")
                worst = max(worst, 2)
                continue
            if row["status"] in ("slot", "done") \
                    and row.get("new_msg_id"):
                gone = transport.delete_messages(
                    dest_topic_id, [row["new_msg_id"]])
                if row["new_msg_id"] not in (
                        gone.get("confirmed_gone") or []):
                    log("slot_rollback_unconfirmed",
                        old_msg_id=row["old_msg_id"],
                        new_msg_id=row["new_msg_id"])
                    worst = max(worst, 2)
                    continue
            ledger.revert_slot_row(slot_claim, msg)
            log("slot_rolled_back", old_msg_id=row["old_msg_id"])
        state = ledger.complete_slot_batch(args.slot_batch_id)
        log("slot_rollback_done", shard=shard, batch_state=state)
        return worst
    except (FencingError, LeaseLost, HeadOfLineError) as exc:
        log("slot_alarm", phase=phase,
            error=f"{type(exc).__name__}: {exc}")
        return 3
    finally:
        hb.stop()
        ledger.release_slot(slot_claim)
