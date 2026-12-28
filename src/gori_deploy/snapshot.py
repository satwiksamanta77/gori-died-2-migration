"""Live discovery snapshot producer (daily cycle, lane D).

Builds the incremental snapshot ``discovery.plan_discovery`` diffs,
without loading the whole ledger or the whole source:

* Ledger side: all topics (~126 rows), per-topic watermark
  (MAX(old_msg_id) + unsettled/pending counts, indexed seeks), and
  known upload rows ONLY above each scanned topic's scan floor. The
  ~75k settled history rows are never read.
* Source side: every forum topic (id/title/closed/top_msg) via the
  adapter, then bounded message scans by eligibility
  (gori_fixed.topic_policy):
    - eligible (closed, allow_override=1, or start-listed; auto-park
      included): scan above the watermark, chunked per topic;
    - operator-held: count-only scan above the watermark so
      accumulation is visible, messages never planned;
    - hard-skip / open-not-allowlisted: no scan, excluded by reason.
* Bounds isolation (audit 2026-12-27): a topic over the per-topic
  bound contributes its oldest chunk now and resumes from the new
  watermark next cycle -- it never parks the whole cycle, and the
  watermark always advances, so no whole-cycle deadlock. The total
  bound defers whole topics visibly (scan_deferred) in a day-rotated
  order so the same topics are not starved every cycle. A
  foreign-topic message parks only its own topic. FloodWait still
  propagates: it is account-wide, and applying a partial snapshot
  planned as complete would park live topics as "empty".
* Below-watermark rotating audit: each cycle a rotating slice of
  eligible known topics is re-scanned from (watermark - window), so
  holes, service->media edits and a stale/low top_msg below or at
  the watermark are eventually seen instead of never. Known rows in
  the window are loaded so the plan can tell hole/edit from known.

The snapshot carries no captions or file names: source messages are
{topic_root, old_msg_id, media_kind, grouped_id, size} only.
"""
from __future__ import annotations

import time

from gori_fixed.topic_policy import (eligibility, hold_kind,
                                     is_hard_skip, is_start_listed)

MAX_PER_TOPIC = 5000        # bounded scan chunk per topic per cycle
MAX_TOTAL_MESSAGES = 20000  # bounded scan across all topics
AUDIT_TOPICS_PER_CYCLE = 3  # below-watermark rotating audit slice
AUDIT_WINDOW = 200          # messages below the watermark re-seen


class ScanIncomplete(RuntimeError):
    """The scan cannot be proven complete; apply nothing. Reserved
    for structural failures (missing ledger reads); per-topic bound
    hits are isolated in meta instead of aborting the cycle."""

    def __init__(self, reason, topic_root=None):
        super().__init__(reason)
        self.reason = reason
        self.topic_root = topic_root


def _pos_int(value):
    return (isinstance(value, int) and not isinstance(value, bool)
            and value > 0)


def _truthy(value):
    return value in (True, 1, "1", "true", "True")


def _normalize_ledger_topic(row, watermark):
    root = row.get("topic_root") or row.get("old_root")
    # Turso rows carry skip + computed allowed; the sqlite reference
    # carries allowed only. Held means skip=1 OR not allowed.
    if "skip" in row and row.get("skip") is not None:
        skip = _truthy(row.get("skip"))
    elif "allowed" in row:
        skip = not _truthy(row.get("allowed"))
    else:
        skip = False
    wm = watermark or {}
    topic = {
        "topic_root": root,
        "title": row.get("title") or "",
        "closed": _truthy(row.get("closed")),
        "skip": skip,
        "held": skip,
        "allowed": _truthy(row.get("allowed"))
        if "allowed" in row else not skip,
        "allow_override": row.get("allow_override"),
        "park_reason": row.get("park_reason") or "",
        "dest_topic_id": row.get("dest_topic_id")
        or row.get("new_topic_id"),
        "top_msg": row.get("top_msg") if _pos_int(row.get("top_msg"))
        else None,
        "cursor": row.get("cursor"),
        "known_max": wm.get("max_old_msg_id")
        if _pos_int(wm.get("max_old_msg_id")) else None,
        "pending_count": wm.get("unsettled_count") or 0,
    }
    topic["hold_kind"] = hold_kind(root, topic)
    topic["hard_skip"] = is_hard_skip(root)
    topic["start_listed"] = is_start_listed(root)
    return topic


def _scan_decision(src, led):
    """(kind, min_id, skip_reason). kind: 'scan' (plan messages),
    'count' (held accumulation only), or None (do not scan).
    min_id is the exclusive scan floor."""
    root = src["topic_root"]
    eligible, reason = eligibility(root, src["closed"], led)
    if not eligible:
        if reason == "held_skip":
            watermark = (led or {}).get("known_max") or root
            return "count", watermark, reason
        return None, None, reason
    if led is None:
        # New eligible topic: full scan above the root event. A
        # top_msg at/below the root proves it empty without a scan;
        # it still parks auto (scannable), never operator-held.
        if src["top_msg"] is not None and src["top_msg"] <= root:
            return None, None, "new_empty_proven"
        return "scan", root, ""
    watermark = led["known_max"] or root
    if src["top_msg"] is not None and src["top_msg"] <= watermark:
        return None, None, "no_new_proven"
    return "scan", watermark, ""


def _rotated(items, day_number):
    if not items:
        return items
    offset = day_number % len(items)
    return items[offset:] + items[:offset]


def build_snapshot(ledger, transport, max_per_topic=MAX_PER_TOPIC,
                   max_total_messages=MAX_TOTAL_MESSAGES, now=None,
                   audit_topics_per_cycle=AUDIT_TOPICS_PER_CYCLE,
                   audit_window=AUDIT_WINDOW):
    """Incremental snapshot dict for plan_discovery + meta.

    Per-topic truncation/foreign/total-bound hits are isolated and
    reported in meta (scan_chunks / scan_parked / scan_deferred);
    the rest of the cycle still applies. FloodWaitError propagates
    (account-wide). Writes nothing.
    """
    if not _pos_int(max_per_topic) or not _pos_int(max_total_messages):
        raise ValueError("scan bounds must be positive ints")
    for name in ("discovery_topics", "discovery_watermarks",
                 "discovery_known_ids"):
        if not callable(getattr(ledger, name, None)):
            raise ScanIncomplete(
                f"ledger lacks {name}(); refusing to guess a snapshot")
    now = time.time() if now is None else now
    day_number = int(now // 86400)
    watermarks = ledger.discovery_watermarks() or {}
    ledger_topics, led_by_root = [], {}
    for row in ledger.discovery_topics() or []:
        root = row.get("topic_root") or row.get("old_root")
        if not _pos_int(root):
            continue
        topic = _normalize_ledger_topic(row, watermarks.get(root))
        ledger_topics.append(topic)
        led_by_root[root] = topic

    source_topics, seen_roots = [], set()
    for row in transport.list_source_topics() or []:
        root = row.get("topic_root") or row.get("id")
        if not _pos_int(root) or root in seen_roots:
            continue
        seen_roots.add(root)
        top = row.get("top_msg", row.get("top_message"))
        source_topics.append({
            "topic_root": root,
            "title": row.get("title") or "",
            "closed": _truthy(row.get("closed")),
            "top_msg": top if _pos_int(top) else None,
            "incremental": True,
        })

    # Decide every topic first, then scan eligible (day-rotated so
    # total-bound deferral rotates), then held count-only, then the
    # below-watermark audit slice.
    decisions = {}
    for src in source_topics:
        decisions[src["topic_root"]] = _scan_decision(
            src, led_by_root.get(src["topic_root"]))
    audit_roots = []
    if audit_topics_per_cycle and audit_window:
        candidates = sorted(
            src["topic_root"] for src in source_topics
            if led_by_root.get(src["topic_root"]) is not None
            and led_by_root[src["topic_root"]]["known_max"]
            and eligibility(src["topic_root"], src["closed"],
                            led_by_root[src["topic_root"]])[0])
        if candidates:
            start = (day_number * audit_topics_per_cycle) \
                % len(candidates)
            audit_roots = [candidates[(start + i) % len(candidates)]
                           for i in range(min(audit_topics_per_cycle,
                                              len(candidates)))]

    source_messages, held_messages = [], []
    scanned, scan_skipped, scan_chunks = {}, {}, {}
    scan_parked, scan_deferred, held_accumulation = {}, {}, {}
    budget = max_total_messages

    def run_scan(src, kind, floor, limit):
        """One bounded scan; returns messages or None when parked."""
        nonlocal budget
        root = src["topic_root"]
        if budget <= 0:
            scan_deferred[root] = "total_bound"
            return None
        limit = min(limit, budget)
        result = transport.iter_source_topic_messages(
            root, min_id=floor, limit=limit)
        if isinstance(result, dict):
            messages = result.get("messages") or []
            truncated = bool(result.get("truncated"))
            foreign = result.get("foreign_ids") or []
        else:   # tolerate a bare list from a simple fake
            messages, truncated, foreign = list(result or []), False, []
        budget -= len(messages)
        if foreign:
            # IDOR guard, isolated: park this topic only.
            scan_parked[root] = f"foreign_messages:{len(foreign)}"
            return None
        if truncated or len(messages) > limit:
            messages = messages[:limit]
            scan_chunks[root] = {
                "floor": floor,
                "scanned_to": max((m["old_msg_id"] for m in messages),
                                  default=floor),
                "truncated": True,
                "kind": kind}
        return messages

    eligible_src = [s for s in source_topics
                    if decisions[s["topic_root"]][0] == "scan"]
    for src in _rotated(sorted(eligible_src,
                               key=lambda s: s["topic_root"]),
                        day_number):
        root = src["topic_root"]
        _kind, floor, _why = decisions[root]
        messages = run_scan(src, "scan", floor, max_per_topic)
        if messages is None:
            continue
        scanned[root] = floor
        source_messages.extend(messages)

    for src in sorted(source_topics, key=lambda s: s["topic_root"]):
        root = src["topic_root"]
        kind, floor, why = decisions[root]
        if kind is None:
            scan_skipped[root] = why
        elif kind == "count":
            messages = run_scan(src, "count", floor, max_per_topic)
            if messages is None:
                held_accumulation[root] = {
                    "count": None, "truncated": True,
                    "reason": scan_parked.get(root)
                    or scan_deferred.get(root) or "not_scanned"}
                continue
            chunk = scan_chunks.get(root) or {}
            held_accumulation[root] = {
                "count": len(messages),
                "truncated": bool(chunk.get("truncated")),
                "top_msg": src["top_msg"],
                "watermark": floor}
            held_messages.extend(messages)

    audit_scanned = []
    for root in audit_roots:
        led = led_by_root[root]
        watermark = led["known_max"]
        floor = max(root, watermark - audit_window)
        if root in scanned and scanned[root] <= floor:
            audit_scanned.append(root)  # normal scan covered window
            continue
        src = next(s for s in source_topics
                   if s["topic_root"] == root)
        # Window below the watermark plus a normal chunk above it:
        # catches holes/edits below and a stale-low top_msg above.
        messages = run_scan(src, "audit", floor,
                            audit_window + max_per_topic)
        if messages is None:
            continue
        audit_scanned.append(root)
        if root in scanned:
            have = {m["old_msg_id"] for m in source_messages
                    if m["topic_root"] == root}
            source_messages.extend(
                m for m in messages if m["old_msg_id"] not in have)
            scanned[root] = min(scanned[root], floor)
        else:
            scanned[root] = floor
            source_messages.extend(messages)
            scan_skipped.pop(root, None)

    ledger_uploads = ledger.discovery_known_ids(scanned) or []
    pending_before = pending_mapped_count(ledger, ledger_topics,
                                          watermarks)
    return {
        "source_topics": source_topics,
        "source_messages": source_messages,
        "held_messages": held_messages,
        "ledger_topics": ledger_topics,
        "ledger_uploads": ledger_uploads,
        "meta": {
            "scanned_topics": sorted(scanned),
            "scan_skipped": {str(r): why
                             for r, why in sorted(scan_skipped.items())},
            "watermarks": {str(r): scanned[r] for r in sorted(scanned)},
            "scan_chunks": {str(r): scan_chunks[r]
                            for r in sorted(scan_chunks)},
            "scan_parked": {str(r): scan_parked[r]
                            for r in sorted(scan_parked)},
            "scan_deferred": {str(r): scan_deferred[r]
                              for r in sorted(scan_deferred)},
            "held_accumulation": {
                str(r): held_accumulation[r]
                for r in sorted(held_accumulation)},
            "audit_topics": sorted(audit_scanned),
            "source_topic_count": len(source_topics),
            "ledger_topic_count": len(ledger_topics),
            "scanned_message_count": len(source_messages),
            "known_rows_above_watermark": len(ledger_uploads),
            "pending_mapped_before": pending_before,
        },
    }


def pending_mapped_count(ledger, ledger_topics=None, watermarks=None):
    """Pending/unsettled rows in mapped copyable topics. Prefers the
    ledger's retry-aware count; falls back to watermark counts."""
    counter = getattr(ledger, "discovery_pending_mapped_count", None)
    if callable(counter):
        return int(counter())
    total = 0
    for topic in ledger_topics or []:
        if topic.get("allowed") and topic.get("dest_topic_id") \
                and not topic.get("hard_skip"):
            total += topic.get("pending_count") or 0
    return total


def projected_pending_after(plan, ledger_topics, pending_before):
    """Dry-run pending_after: current mapped pending + planned new
    media in already-mapped copyable topics (unmapped topics are not
    copyable until dest-create + unskip lands)."""
    mapped = {t["topic_root"] for t in ledger_topics or []
              if t.get("allowed") and t.get("dest_topic_id")
              and not t.get("hard_skip")}
    return pending_before + sum(
        1 for m in plan.get("new_media", [])
        if m["topic_root"] in mapped
        and m.get("status", "pending") == "pending")
