"""Live discovery snapshot producer (daily cycle, lane D).

Builds the incremental snapshot ``discovery.plan_discovery`` diffs,
without loading the whole ledger or the whole source:

* Ledger side: all topics (~126 rows), per-topic watermark
  (MAX(old_msg_id) + unsettled/pending counts, indexed seeks), and
  known upload rows ONLY above each scanned topic's watermark. The
  ~75k settled history rows are never read.
* Source side: every forum topic (id/title/closed/top_msg) via the
  adapter, then a bounded message scan ONLY where new messages can
  exist: closed topics that are unknown to the ledger (full scan
  above the topic root) or whose top_msg is past the watermark
  (or unknown, so newness cannot be disproven). Open topics,
  held/skipped ledger topics and ledger-not-closed topics are not
  scanned at all -- the plan excludes them by reason, and if an
  operator later unholds one its watermark is still behind, so the
  next scan picks everything up then.
* Fail closed: a truncated per-topic scan, a foreign-topic message
  in a scan, a total-scan bound, or an unprovable topic list raises
  ScanIncomplete / propagates FloodWaitError. The caller must not
  apply anything from an incomplete scan -- a partial snapshot
  planned as complete would park live topics as "empty" and miss
  media silently. Dry-run reports the same failure (exit 2).

The snapshot carries no captions or file names: source messages are
{topic_root, old_msg_id, media_kind, grouped_id, size} only.
"""
from __future__ import annotations

MAX_PER_TOPIC = 5000        # bounded scan per topic per day
MAX_TOTAL_MESSAGES = 20000  # bounded scan across all topics


class ScanIncomplete(RuntimeError):
    """The scan cannot be proven complete; apply nothing."""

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
    return {
        "topic_root": root,
        "title": row.get("title") or "",
        "closed": _truthy(row.get("closed")),
        "skip": skip,
        "held": skip,
        "allowed": _truthy(row.get("allowed"))
        if "allowed" in row else not skip,
        "dest_topic_id": row.get("dest_topic_id")
        or row.get("new_topic_id"),
        "top_msg": row.get("top_msg") if _pos_int(row.get("top_msg"))
        else None,
        "cursor": row.get("cursor"),
        "known_max": wm.get("max_old_msg_id")
        if _pos_int(wm.get("max_old_msg_id")) else None,
        "pending_count": wm.get("unsettled_count") or 0,
    }


def _scan_decision(src, led):
    """(min_id or None, skip_reason). min_id is the exclusive scan
    floor; None means do not scan (plan still excludes/reports)."""
    root = src["topic_root"]
    if not src["closed"]:
        return None, "open"
    if led is not None and led["skip"]:
        return None, "held_skip"
    if led is not None and not led["closed"]:
        return None, "ledger_not_closed"
    if led is None:
        # New closed topic: full scan above the root event. A
        # top_msg at/below the root proves it empty without a scan.
        if src["top_msg"] is not None and src["top_msg"] <= root:
            return None, "new_empty_proven"
        return root, ""
    watermark = led["known_max"] or root
    if src["top_msg"] is not None and src["top_msg"] <= watermark:
        return None, "no_new_proven"
    return watermark, ""


def build_snapshot(ledger, transport, max_per_topic=MAX_PER_TOPIC,
                   max_total_messages=MAX_TOTAL_MESSAGES):
    """Incremental snapshot dict for plan_discovery + meta.

    Raises ScanIncomplete on any unprovable/truncated part and
    propagates FloodWaitError from the transport; writes nothing.
    """
    if not _pos_int(max_per_topic) or not _pos_int(max_total_messages):
        raise ValueError("scan bounds must be positive ints")
    for name in ("discovery_topics", "discovery_watermarks",
                 "discovery_known_ids"):
        if not callable(getattr(ledger, name, None)):
            raise ScanIncomplete(
                f"ledger lacks {name}(); refusing to guess a snapshot")
    watermarks = ledger.discovery_watermarks() or {}
    ledger_topics = []
    led_by_root = {}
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

    source_messages, scanned, scan_skipped = [], {}, {}
    for src in source_topics:
        root = src["topic_root"]
        min_id, skip_reason = _scan_decision(src, led_by_root.get(root))
        if min_id is None:
            scan_skipped[root] = skip_reason
            continue
        result = transport.iter_source_topic_messages(
            root, min_id=min_id, limit=max_per_topic)
        if isinstance(result, dict):
            messages = result.get("messages") or []
            truncated = bool(result.get("truncated"))
            foreign = result.get("foreign_ids") or []
        else:   # tolerate a bare list from a simple fake
            messages, truncated, foreign = list(result or []), False, []
        if truncated or len(messages) > max_per_topic:
            raise ScanIncomplete(
                f"topic {root} scan truncated at {max_per_topic} "
                "messages above its watermark; refusing partial "
                "apply (raise the bound or split the topic)",
                topic_root=root)
        if foreign:
            raise ScanIncomplete(
                f"topic {root} scan returned {len(foreign)} "
                "foreign-topic messages; refusing (IDOR guard)",
                topic_root=root)
        scanned[root] = min_id
        source_messages.extend(messages)
        if len(source_messages) > max_total_messages:
            raise ScanIncomplete(
                f"total scan bound {max_total_messages} messages "
                "exceeded; refusing partial apply")

    ledger_uploads = ledger.discovery_known_ids(scanned) or []
    pending_before = pending_mapped_count(ledger, ledger_topics,
                                          watermarks)
    return {
        "source_topics": source_topics,
        "source_messages": source_messages,
        "ledger_topics": ledger_topics,
        "ledger_uploads": ledger_uploads,
        "meta": {
            "scanned_topics": sorted(scanned),
            "scan_skipped": {str(r): why
                             for r, why in sorted(scan_skipped.items())},
            "watermarks": {str(r): scanned[r] for r in sorted(scanned)},
            "source_topic_count": len(source_topics),
            "ledger_topic_count": len(ledger_topics),
            "scanned_message_count": len(source_messages),
            "known_rows_above_watermark": len(ledger_uploads),
            "pending_mapped_before": pending_before,
        },
    }


def pending_mapped_count(ledger, ledger_topics=None, watermarks=None):
    """Pending/unsettled rows in mapped closed topics. Prefers the
    ledger's retry-aware count; falls back to watermark counts."""
    counter = getattr(ledger, "discovery_pending_mapped_count", None)
    if callable(counter):
        return int(counter())
    total = 0
    for topic in ledger_topics or []:
        if topic["closed"] and not topic["skip"] \
                and topic.get("dest_topic_id"):
            total += topic.get("pending_count") or 0
    return total


def projected_pending_after(plan, ledger_topics, pending_before):
    """Dry-run pending_after: current mapped pending + planned new
    media in already-mapped closed topics (new held topics are not
    copyable, so their media never counts until mapped+unskipped)."""
    mapped = {t["topic_root"] for t in ledger_topics or []
              if t["closed"] and not t["skip"]
              and t.get("dest_topic_id")}
    return pending_before + sum(
        1 for m in plan.get("new_media", [])
        if m["topic_root"] in mapped
        and m.get("status", "pending") == "pending")
