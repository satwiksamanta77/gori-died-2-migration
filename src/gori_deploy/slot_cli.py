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
here (creator must be the editing shard) and nothing is sent to
dest on ANY reserve path (fetch/search are read-only;
manifest/intent/reserve are ledger-only), so EVERY reserve exit
-- clean refusal, epoch/fencing alarm, transient or unexpected
exception, heartbeat loss, even a reserved batch -- releases
flush-confirmed. Releasing unconfirmed quarantines the topic,
retains claimed_by/lease, and every retry then fails
slot_not_claimed forever (claim CAS excludes quarantined even
after lease expiry; pilot10-a, then slot-shard-0-2493 fencing 15).
Confirmed release is CAS-guarded on claimed_by+fencing_token, so
it is a no-op if a newer owner superseded this claim: it can
never clear someone else's lease. Quarantine semantics (unledgered
sends in flight) simply do not exist in reserve.

FloodWait on the reserve fetch / dest marker search is likewise
not an alarm (live: 3-4s flood during marker search exited 3
slot_alarm, topic correctly open/released, counts unchanged --
the work was simply lost). Both read-only calls sleep the flood
(+1s buffer, as engine verify does) and retry, sharing ONE
cumulative budget across fetch + every search: at most
RESERVE_FLOOD_CAP_S slept and RESERVE_FLOOD_MAX_WAITS waits, and
never sleeping past the wave deadline. Exhaustion / malformed /
storm is a transient refusal (exit 2, slot_reserve_transient),
still pre-manifest/pre-intent, so counts are unchanged and the
topic releases open for a later retry.

work (each shard): claim the (batch, shard) range, fetch own
source messages, create own dummies in turn order, barrier, edit
own dummies in parallel with the other shard jobs.

rollback (each shard): delete own dummy/edited messages in
reverse order, verify gone, revert rows to pending. Reserved-only
rows revert without a delete. Rolling back after partial edits
must include the edited rows too, or re-append order breaks.
"""
from __future__ import annotations

import math
import os
import time

from gori_fixed.models import (FencingError, FloodWaitError,
                               HeadOfLineError, LeaseLost)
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


# Reserve flood budget, shared across the fetch and every dest
# marker search in one reserve (a per-call reset would let a
# 50-candidate batch sleep 50x the cap; the wave deadline is the
# other bound). 300s matches engine verify's per-search ceiling:
# a longer flood is a retry-later refusal, not a claim held open.
RESERVE_FLOOD_CAP_S = 300.0
# 10, not 100: same storm bound as slot edit (SlotConfig
# flood_max_waits). Reserve/work-fetch reads are retry-later
# transient on exhaustion, so a short-flood loop must park
# after 10 waits instead of hammering search/fetch 100x.
RESERVE_FLOOD_MAX_WAITS = 10


class _ReserveFloodExhausted(RuntimeError):
    """Reserve flood budget spent / malformed / storm. Transient
    exit-2 refusal, never slot_alarm: nothing was sent or
    ledgered yet, so a later reserve retry is the whole fix."""


def _reserve_flood_retry(call, what, state, deadline, log,
                         sleeper, clock):
    """Run one read-only reserve call, sleeping out FloodWaits.

    `state` ({total_s, waits}) is shared by every reserve call so
    the cap is cumulative. Sleeps seconds+1 (buffer against
    re-flooding on a truncated wait, as engine verify does) and
    counts the full sleep toward cap and deadline. Refuses --
    without sleeping -- when the wait is malformed, would exceed
    the cumulative cap, is a storm, or would end past `deadline`:
    a partial sleep only re-floods, and holding the claim for a
    long flood blocks work shards for no benefit."""
    while True:
        try:
            return call()
        except FloodWaitError as exc:
            seconds = exc.seconds
            if isinstance(seconds, bool) or not isinstance(
                    seconds, (int, float)) \
                    or not math.isfinite(seconds) or seconds < 0:
                raise _ReserveFloodExhausted(
                    f"malformed flood wait {seconds!r} during "
                    f"reserve {what}; refusing to sleep/retry"
                ) from None
            sleep_s = float(seconds) + 1.0
            waits = state["waits"] + 1
            total_s = state["total_s"] + sleep_s
            if waits > RESERVE_FLOOD_MAX_WAITS:
                raise _ReserveFloodExhausted(
                    f"flood storm during reserve {what} "
                    f"(>{RESERVE_FLOOD_MAX_WAITS} waits, "
                    f"{state['total_s']:.0f}s slept); retry later"
                ) from None
            if total_s > RESERVE_FLOOD_CAP_S:
                raise _ReserveFloodExhausted(
                    f"cumulative reserve flood {total_s:.0f}s "
                    f"would exceed cap {RESERVE_FLOOD_CAP_S:.0f}s "
                    f"during {what} (wait {seconds}s); retry later"
                ) from None
            if clock() + sleep_s > deadline:
                raise _ReserveFloodExhausted(
                    f"reserve flood wait {seconds}s during {what} "
                    "would sleep past the wave deadline; "
                    "retry later") from None
            state["waits"], state["total_s"] = waits, total_s
            log("slot_reserve_flood_wait", phase="reserve", what=what,
                wait_s=float(seconds), sleep_s=sleep_s,
                cumulative_s=total_s, waits=waits)
            sleeper(sleep_s)


def execute_slots(args, ledger, transport, topic_entries,
                  expected_epoch, log, sleeper=None, clock=None):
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
    sleeper = time.sleep if sleeper is None else sleeper
    clock = time.time if clock is None else clock
    deadline = clock() + budget_s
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
        # One cumulative flood budget for fetch + all searches.
        flood_state = {"total_s": 0.0, "waits": 0}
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
            now = clock()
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
                return 2
            if blocked:
                log("slot_batch_trimmed", at=blocked[0],
                    reason=blocked[1], kept=len(ids))
            if not ids:
                log("slot_reserve_empty", topic_root=topic_root)
                return 2
            if hasattr(ledger, "register_expected_ids"):
                ledger.register_expected_ids(claim, ids)
            fetched, missing, wrong = _reserve_flood_retry(
                lambda: _fetch(transport, topic_root, ids),
                "fetch", flood_state, deadline, log, sleeper, clock)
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
                return 2
            # No real copy / dummy may already exist for a candidate:
            # slotting beside one duplicates content in dest.
            for m in batch:
                hits = _reserve_flood_retry(
                    lambda m=m: transport.search_dest(
                        dest_topic_id,
                        marker_prefix=m.idempotency_key[:16]),
                    "search_dest", flood_state, deadline, log,
                    sleeper, clock)
                if hits:
                    log("slot_reserve_refused", topic_root=topic_root,
                        old_msg_id=m.old_msg_id,
                        reason="dest already has marker copy/dummy; "
                               "adopt/repair via normal wave first")
                    return 2
            ledger.register_manifest(claim, batch)
            # Intent rows must exist before reserve (ledger-first).
            for m in batch:
                ledger.begin_intent(claim, m)
            info = ledger.reserve_slot_batch(
                claim, args.slot_batch_id, batch, shard_count=5)
            log("slot_reserved", **info)
            return 0
        except HeadOfLineError as exc:
            # Clean refusal: reserve sends nothing to dest, and
            # manifest/intent registration is ledgered + idempotent.
            log("slot_alarm", phase=phase,
                error=f"{type(exc).__name__}: {exc}")
            return 3
        except (FencingError, LeaseLost) as exc:
            # Includes assert_epoch: FencingError while this claim
            # is still the live owner. Finally still releases
            # flush-confirmed (CAS no-op if truly superseded);
            # unconfirmed here quarantined a healthy topic.
            log("slot_alarm", phase=phase,
                error=f"{type(exc).__name__}: {exc}")
            return 3
        except (_ReserveFloodExhausted, FloodWaitError) as exc:
            # Flood budget spent (or a flood escaping a future
            # unwrapped read): expected Telegram throttling, not
            # an alarm. Pre-manifest/pre-intent, so counts are
            # unchanged; finally releases open for a later retry.
            log("slot_reserve_transient", phase=phase,
                topic_root=topic_root,
                error=f"{type(exc).__name__}: {exc}",
                flood_total_s=flood_state["total_s"],
                flood_waits=flood_state["waits"])
            return 2
        except (ConnectionError, TimeoutError, OSError) as exc:
            # Transient fetch/search failure, pre-send by
            # construction: retryable park outcome, no quarantine.
            log("slot_reserve_transient", phase=phase,
                topic_root=topic_root,
                error=f"{type(exc).__name__}: {exc}")
            return 2
        except Exception as exc:  # noqa: BLE001 - must not quarantine
            # Unexpected (ledger/Turso error, invalid batch id,
            # transport bug): reserve sent nothing, so alarm +
            # confirmed release in finally, never quarantine. An
            # ambiguous reserve_slot_batch write may still have
            # landed: check slot_batches/slot_rows before any
            # re-reserve (landed batch -> work/rollback, and a
            # re-reserve correctly gets slot_not_claimed).
            log("slot_alarm", phase=phase, topic_root=topic_root,
                error=f"{type(exc).__name__}: {exc}",
                detail="reserve sent nothing; check slot batch "
                       "state before re-reserve")
            return 3
        finally:
            hb.stop()
            try:
                ledger.release(claim, flush_confirmed=True)
            except Exception as exc:  # noqa: BLE001 - surface it
                # Release itself failed (ledger down after its own
                # idempotent retries): status stays 'claimed', NOT
                # quarantined, so lease expiry is the backstop and
                # the topic is claimable again after it. Log +
                # raise so the job fails visibly instead of
                # reporting a reserve whose lease still blocks
                # work shards / retries until expiry.
                log("slot_release_failed", phase=phase,
                    topic_root=topic_root,
                    worker_id=claim.worker_id,
                    fencing_token=claim.fencing_token,
                    lease_expires_at=claim.lease_expires_at,
                    error=f"{type(exc).__name__}: {exc}")
                raise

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
        # Source fetch is direct get_messages by id in the adapter;
        # bound its flood like reserve (shared 300s/10-wait budget,
        # +1s buffer) instead of crashing the shard job into a
        # resume that re-fetches into the same flood. Exhaustion is
        # transient exit 2: nothing sent, dummy/edit state intact,
        # resume re-verifies direct-by-dest-id first.
        try:
            fetched, missing, wrong = _reserve_flood_retry(
                lambda: _fetch(transport, topic_root, ids),
                "work_fetch", {"total_s": 0.0, "waits": 0},
                deadline, log, sleeper, clock)
        except (_ReserveFloodExhausted, FloodWaitError) as exc:
            log("slot_work_transient", phase=phase, shard=shard,
                error=f"{type(exc).__name__}: {exc}")
            return 2
        msgs_by_id = {m.old_msg_id: m for m in fetched
                      if m.topic_root == topic_root}
        if phase == "work":
            # Bounded flood per slot, NOT the whole wave budget:
            # pilot10 shards 2/3 burned >100 waits on 64547/64548
            # (each edit retry re-downloads+re-uploads). 900s
            # cumulative + SlotConfig.flood_max_waits=10 across
            # verify+edit, then park; resume adopts direct-by-id.
            # Resumable edit download: flood retries continue at
            # byte offset, so a higher wait bound progresses
            # instead of restarting. 60 waits / 2400s cap.
            engine = SlotEngine(ledger, transport, SlotConfig(
                shard_count=5, flood_max_waits=60,
                flood_cap_s=min(budget_s, 2400.0)),
                sleeper=sleeper, clock=clock)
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
