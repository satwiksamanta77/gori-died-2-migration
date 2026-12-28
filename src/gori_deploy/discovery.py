"""Source discovery: pure diff -> plan. Plan-only by default (B2).

Why this exists: the copy engine only ever sees ledger ``pending``
rows. Without discovery, new source uploads, brand new topics, and
empty topics are never found and ``top_msg`` goes stale -- the
append would finish and the system would silently stop seeing the
live source.

Eligibility (gori_fixed.topic_policy, user decision 2026-12-27):
hard-skip roots are never planned; operator-held topics are
count-only visible; closed topics, allow_override=1 topics and the
start-listed open/held topics are planned. New eligible topics with
media auto-start: dest topic auto-create (duplicate-guarded by
engine.ensure_dest_topic: intent + deterministic random_id +
first-writer mapping) then unskip. Without a dest creator wired,
they park auto (park_reason auto_*, distinct from operator hold)
and stay scannable, retrying dest-create next cycle. Empty new
topics park auto with skip=0 so later messages are scanned.

Safety contract (pre-start audit B2, 2026-12-23, kept):

* ``plan_discovery`` is a PURE function: snapshot dicts in, plan dict
  out. It writes nothing, opens nothing, needs no env/network.
* The CLI ``--discover-plan <snapshot.json>`` prints the plan and
  writes NOTHING (no Turso, no Telegram, no sends).
* ``apply_plan`` is the only write path, gated by
  GORI_DISCOVERY_APPLY_CONFIRM=1 (daily door: cli --discover-live
  --discover-apply under epoch + dispatch lock). Dest-create is a
  Telegram send and happens only through the dest_creator callable
  the CLI wires in apply mode; a dest-create failure parks that one
  topic, never the whole apply.
* Apply inserts are idempotent (``INSERT OR IGNORE`` on
  ``(topic_root, old_msg_id)``): re-running a plan inserts 0 new
  rows. Settled rows are never touched, except a skipped service
  row whose source message now carries media (service+media edit):
  it is requeued to pending, never silently sealed.
* Identity is ``topic_root`` only. A renamed topic keeps its dest
  mapping; the plan only reports the rename. Ledger closed flag is
  refreshed from source both ways (open->closed becomes eligible,
  closed->open parks unless allowlisted).
* Legit repeats are preserved: dedupe is by ``old_msg_id``, never by
  fingerprint/file name.

Snapshot shapes (JSON-friendly dicts):

    source_topics:   [{topic_root, title, closed, top_msg?}]
    source_messages: [{topic_root, old_msg_id, media_kind?/kind?,
                       grouped_id?, size?, fingerprint?}]
    held_messages:   count-only messages of operator-held topics
    ledger_topics:   [{topic_root, title, closed, allowed?, skip?,
                       held?, allow_override?, park_reason?,
                       dest_topic_id?, top_msg?, cursor?,
                       known_max?, pending_count?}]
    ledger_uploads:  [{topic_root, old_msg_id, status, media_kind?}]
    scan_meta:       snapshot.py meta (chunks/deferred/parked/audit)

Incremental snapshots (snapshot.py) only carry source messages
above each topic's scan floor and ledger rows above that floor, so
"no media in this snapshot" does NOT mean "empty topic": a known
topic with history and no new media is a no-op, never an
empty-topic park. Only a topic with no history anywhere parks.

Pure service events are ledgered skipped (no placeholder send);
service+media is planned pending by its media kind (adapter
classification), and a previously skipped row that now has media
is requeued. The topic-root message itself is not planned as
media; dest topic creation covers it.
"""
from __future__ import annotations

import os
import time

from gori_fixed.topic_policy import (AUTO_EMPTY_PARK, AUTO_NEW_PARK,
                                     allow_override_for, eligibility,
                                     hold_kind, is_hard_skip,
                                     is_start_listed)

APPLY_CONFIRM_ENV = "GORI_DISCOVERY_APPLY_CONFIRM"

_KNOWN_KINDS = frozenset((
    "photo", "video", "document", "audio", "voice", "sticker",
    "animation", "poll", "text", "media", "service", "placeholder",
    "unknown", ""))


class DiscoveryRefused(RuntimeError):
    """Apply attempted without its separate confirm env."""


def _pos_int(value):
    return (isinstance(value, int) and not isinstance(value, bool)
            and value > 0)


def _truthy(value):
    return value in (True, 1, "1", "true", "True")


def _kind_of(msg):
    kind = msg.get("media_kind") or msg.get("kind") or ""
    return kind if isinstance(kind, str) else "unknown"


def plan_discovery(source_topics, source_messages,
                   ledger_topics, ledger_uploads,
                   held_messages=None, scan_meta=None):
    """Pure diff. Returns a JSON-serialisable plan dict; writes 0."""
    scan_meta = scan_meta or {}
    chunks = {int(r): c for r, c in
              (scan_meta.get("scan_chunks") or {}).items()}
    deferred = {int(r): why for r, why in
                (scan_meta.get("scan_deferred") or {}).items()}
    parked = {int(r): why for r, why in
              (scan_meta.get("scan_parked") or {}).items()}
    src_topics = {}
    for t in source_topics or []:
        root = t.get("topic_root")
        if _pos_int(root):
            src_topics[root] = t
    led_topics = {}
    for t in ledger_topics or []:
        root = t.get("topic_root")
        if _pos_int(root):
            led_topics[root] = t
    known = {}              # topic_root -> {old_msg_id: row}
    pending_ids = {}
    for r in ledger_uploads or []:
        root, old = r.get("topic_root"), r.get("old_msg_id")
        if _pos_int(root) and _pos_int(old):
            known.setdefault(root, {})[old] = r
            if r.get("status") not in ("done", "dead", "skipped"):
                pending_ids.setdefault(root, set()).add(old)

    src_msgs, conflicts = {}, []
    for m in source_messages or []:
        root, old = m.get("topic_root"), m.get("old_msg_id")
        if not (_pos_int(root) and _pos_int(old)):
            conflicts.append({"topic_root": root, "old_msg_id": old,
                              "reason": "malformed source message id"})
            continue
        per = src_msgs.setdefault(root, {})
        kind = _kind_of(m)
        if kind not in _KNOWN_KINDS:
            kind = "unknown"
        if old in per:
            if per[old]["media_kind"] != kind:
                conflicts.append({
                    "topic_root": root, "old_msg_id": old,
                    "reason": "duplicate source id with conflicting "
                              f"kind {per[old]['media_kind']!r} vs "
                              f"{kind!r}; first wins, park for review"})
            continue
        size = m.get("size")
        per[old] = {"topic_root": root, "old_msg_id": old,
                    "media_kind": kind,
                    "grouped_id": m.get("grouped_id")
                    if _pos_int(m.get("grouped_id")) else None,
                    "size": size if _pos_int(size) else 0}
    held_counts = {}
    for m in held_messages or []:
        root = m.get("topic_root")
        if _pos_int(root) and m.get("old_msg_id") != root:
            held_counts[root] = held_counts.get(root, 0) + 1

    plan = {"new_topics": [], "new_media": [],
            "empty_closed_topics_park": [], "renamed": [],
            "topic_updates": [], "excluded": [], "conflicts": conflicts,
            "dest_create": [], "unskip": [], "requeue": [],
            "held_accumulation": [], "scan_chunks": [],
            "writes": 0}

    for root in sorted(set(src_topics) | set(src_msgs)):
        src = src_topics.get(root)
        msgs = src_msgs.get(root, {})
        media = [msgs[i] for i in sorted(msgs) if i != root]
        if src is None:
            plan["excluded"].append({
                "topic_root": root, "reason": "unknown_topic",
                "detail": "source messages without a source topic "
                          "snapshot row; fail closed, not planned",
                "message_count": len(media)})
            continue
        led = led_topics.get(root)
        title = src.get("title") or ""
        src_closed = _truthy(src.get("closed"))

        # Rename + closed-flag refresh for every known topic, even
        # excluded ones: identity is topic_root, and a frozen
        # title/closed flag was an audit bug.
        if led is not None:
            old_title = led.get("title") or ""
            if title and old_title and title.strip() != old_title.strip():
                plan["renamed"].append({
                    "topic_root": root, "old_title": old_title,
                    "new_title": title,
                    "dest_topic_id": led.get("dest_topic_id"),
                    "detail": "identity is topic_root; dest mapping "
                              "unchanged, title only"})
            if "closed" in led and _truthy(led.get("closed")) != src_closed:
                plan["topic_updates"].append({
                    "topic_root": root, "closed": src_closed,
                    "old_closed": _truthy(led.get("closed")),
                    "detail": "ledger closed refreshed from source"})

        eligible, reason = eligibility(root, src_closed, led)
        if not eligible:
            entry = {"topic_root": root, "title": title,
                     "reason": reason,
                     "message_count": held_counts.get(root, len(media))}
            if reason == "hard_skip":
                entry["detail"] = ("hard-excluded by user decision; "
                                   "never scanned or copied")
            elif reason == "held_skip":
                entry["detail"] = ("operator-held; count-only scan, "
                                   "accumulation visible, not planned")
                plan["held_accumulation"].append({
                    "topic_root": root,
                    "count": held_counts.get(root, 0),
                    "truncated": bool(
                        (chunks.get(root) or {}).get("truncated")),
                    "top_msg": src.get("top_msg")})
            elif reason == "open":
                entry["detail"] = ("source topic is not closed and "
                                   "not allowlisted; excluded")
            plan["excluded"].append(entry)
            continue
        if root in parked:
            plan["excluded"].append({
                "topic_root": root, "title": title,
                "reason": "scan_parked",
                "detail": f"scan parked this cycle: {parked[root]}; "
                          "other topics proceed",
                "message_count": 0})
            continue
        if root in deferred and not media:
            plan["excluded"].append({
                "topic_root": root, "title": title,
                "reason": "scan_deferred",
                "detail": "total scan bound reached; deferred to a "
                          "later cycle (rotating order)",
                "message_count": 0})
            continue

        chunk = chunks.get(root)
        if chunk:
            plan["scan_chunks"].append({
                "topic_root": root, "floor": chunk.get("floor"),
                "scanned_to": chunk.get("scanned_to"),
                "detail": "per-topic bound: oldest chunk planned "
                          "now, resume from new watermark next cycle"})
        # top_msg update never jumps past a truncated chunk.
        scanned_top = chunk.get("scanned_to") if chunk else None
        top_candidates = [m["old_msg_id"] for m in media]
        if _pos_int(scanned_top):
            top_candidates.append(scanned_top)
        elif _pos_int(src.get("top_msg")):
            top_candidates.append(src["top_msg"])
        top_msg = max(top_candidates, default=None)

        if led is None:
            if not media:
                if _pos_int(src.get("top_msg")) \
                        and src["top_msg"] > root and not chunk:
                    plan["excluded"].append({
                        "topic_root": root, "title": title,
                        "reason": "source_top_but_no_messages",
                        "detail": "new eligible topic top_msg is "
                                  "past the root but no source "
                                  "messages were scanned; fail closed",
                        "top_msg": src["top_msg"]})
                    continue
                plan["empty_closed_topics_park"].append({
                    "topic_root": root, "title": title, "is_new": True,
                    "closed": src_closed,
                    "allow_override": allow_override_for(
                        root, src_closed),
                    "reason": "empty_closed_topic",
                    "detail": "new eligible topic with no source "
                              "messages; auto-park skip=0, stays "
                              "scannable when media arrives"})
                continue
            plan["new_topics"].append({
                "topic_root": root, "title": title,
                "closed": src_closed, "held": True,
                "auto_park": True, "needs_dest_mapping": True,
                "needs_dest_create": True,
                "allow_override": allow_override_for(root, src_closed),
                "top_msg": top_msg,
                "detail": "auto-parked until dest auto-create + "
                          "unskip; scannable meanwhile"})
            plan["dest_create"].append({
                "topic_root": root, "title": title,
                "allow_override": allow_override_for(root, src_closed),
                "reason": "new_topic_media"})
        else:
            if _pos_int(top_msg) and top_msg > (led.get("top_msg") or 0):
                plan["topic_updates"].append({
                    "topic_root": root, "top_msg": top_msg,
                    "old_top_msg": led.get("top_msg")})
            # Start-listed / auto-parked / allowlisted topics that
            # are still skipped or unmapped get their start action.
            kind = hold_kind(root, led)
            needs_unskip = _truthy(led.get("skip")) and (
                kind == "auto" or is_start_listed(root))
            if not led.get("dest_topic_id") and (
                    media or pending_ids.get(root)
                    or (led.get("pending_count") or 0) > 0
                    or needs_unskip):
                plan["dest_create"].append({
                    "topic_root": root, "title": title,
                    "allow_override": allow_override_for(
                        root, src_closed, led),
                    "reason": ("start_listed" if is_start_listed(root)
                               else "auto_park_media"
                               if kind == "auto" else "unmapped_media")})
            elif needs_unskip:
                plan["unskip"].append({
                    "topic_root": root,
                    "allow_override": allow_override_for(
                        root, src_closed, led),
                    "reason": ("start_listed" if is_start_listed(root)
                               else "auto_park_mapped")})
            elif is_start_listed(root) and not _truthy(
                    led.get("allow_override")) and not src_closed:
                # Already mapped+unskipped open start topic: record
                # the override so allowed survives policy edits.
                plan["unskip"].append({
                    "topic_root": root, "allow_override": 1,
                    "reason": "start_listed_record_override"})
            if not media:
                pending_n = len(pending_ids.get(root) or ()) \
                    or (led.get("pending_count")
                        if _pos_int(led.get("pending_count")) else 0)
                watermark = led.get("known_max") \
                    if _pos_int(led.get("known_max")) else root
                if _pos_int(src.get("top_msg")) \
                        and src["top_msg"] > watermark \
                        and _truthy(src.get("incremental")) \
                        and not chunk and root not in deferred:
                    plan["excluded"].append({
                        "topic_root": root, "title": title,
                        "reason": "source_top_but_no_messages",
                        "detail": "source top_msg is past the known "
                                  "watermark but no source messages "
                                  "were scanned; fail closed",
                        "top_msg": src["top_msg"],
                        "watermark": watermark})
                    continue
                nothing_new = bool(
                    (_pos_int(led.get("known_max"))
                     and led["known_max"] > root)
                    or (_pos_int(led.get("top_msg"))
                        and led["top_msg"] > root)
                    or (_pos_int(src.get("top_msg"))
                        and src["top_msg"] > root))
                source_emptied = _pos_int(src.get("top_msg")) \
                    and src["top_msg"] <= root
                if nothing_new and not (source_emptied and pending_n):
                    continue
                if pending_n:
                    plan["excluded"].append({
                        "topic_root": root, "title": title,
                        "reason": "source_empty_but_pending",
                        "detail": "source snapshot is empty but the "
                                  "ledger still has pending rows; "
                                  "discovery must not park/delete them",
                        "pending_count": pending_n})
                else:
                    plan["empty_closed_topics_park"].append({
                        "topic_root": root, "title": title,
                        "is_new": False, "closed": src_closed,
                        "reason": "empty_closed_topic",
                        "detail": "eligible topic with no source "
                                  "messages and nothing pending; "
                                  "auto-park, stays scannable"})
                continue

        known_rows = known.get(root, {})
        for m in media:
            row = known_rows.get(m["old_msg_id"])
            if row is not None:
                # Service+media edit: a row sealed skipped as a pure
                # service event now carries media -> requeue pending.
                if row.get("status") == "skipped" \
                        and m["media_kind"] not in ("service", ""):
                    plan["requeue"].append({
                        "topic_root": root,
                        "old_msg_id": m["old_msg_id"],
                        "media_kind": m["media_kind"],
                        "reason": "service_row_now_has_media"})
                continue
            plan["new_media"].append({
                "topic_root": root, "old_msg_id": m["old_msg_id"],
                "media_kind": m["media_kind"],
                "grouped_id": m["grouped_id"],
                "size": m["size"],
                "status": ("skipped" if m["media_kind"] == "service"
                           else "pending"),
                "is_new_topic": led is None})

    plan["counts"] = {
        "new_topics": len(plan["new_topics"]),
        "new_media": len(plan["new_media"]),
        "empty_closed_topics_park":
            len(plan["empty_closed_topics_park"]),
        "renamed": len(plan["renamed"]),
        "topic_updates": len(plan["topic_updates"]),
        "excluded": len(plan["excluded"]),
        "conflicts": len(plan["conflicts"]),
        "dest_create": len(plan["dest_create"]),
        "unskip": len(plan["unskip"]),
        "requeue": len(plan["requeue"]),
        "held_accumulation": len(plan["held_accumulation"]),
        "scan_chunks": len(plan["scan_chunks"]),
    }
    return plan


OVERSIZE_BYTES = 2 * 1024 ** 3   # >2GiB: recorded, engine decides


def plan_report(plan):
    """Redacted operator report: roots/counts/kinds/bytes only, no
    titles/captions/file names (public-repo log safe). Pure."""
    per_topic = {}
    kinds_total, total_bytes, oversize = {}, 0, 0
    for m in plan.get("new_media", []):
        entry = per_topic.setdefault(m["topic_root"], {
            "topic_root": m["topic_root"], "new_count": 0,
            "bytes": 0, "kinds": {}, "oversize_count": 0,
            "is_new_topic": bool(m.get("is_new_topic"))})
        size = m.get("size") if _pos_int(m.get("size")) else 0
        entry["new_count"] += 1
        entry["bytes"] += size
        entry["kinds"][m["media_kind"]] = \
            entry["kinds"].get(m["media_kind"], 0) + 1
        kinds_total[m["media_kind"]] = \
            kinds_total.get(m["media_kind"], 0) + 1
        total_bytes += size
        if size > OVERSIZE_BYTES:
            entry["oversize_count"] += 1
            oversize += 1
    return {
        "counts": dict(plan.get("counts") or {}),
        "new_media_bytes": total_bytes,
        "oversize_count": oversize,
        "kinds": kinds_total,
        "per_topic": [per_topic[r] for r in sorted(per_topic)],
        "new_topics_held": [t["topic_root"]
                            for t in plan.get("new_topics", [])],
        "empty_park": [t["topic_root"] for t in
                       plan.get("empty_closed_topics_park", [])],
        "renamed": [t["topic_root"] for t in plan.get("renamed", [])],
        "dest_create": [t["topic_root"]
                        for t in plan.get("dest_create", [])],
        "unskip": [t["topic_root"] for t in plan.get("unskip", [])],
        "requeue": [{"topic_root": r["topic_root"],
                     "old_msg_id": r["old_msg_id"]}
                    for r in plan.get("requeue", [])],
        "held_accumulation": plan.get("held_accumulation", []),
        "scan_chunks": plan.get("scan_chunks", []),
        "excluded": [{"topic_root": e["topic_root"],
                      "reason": e.get("reason", "")}
                     for e in plan.get("excluded", [])],
        "conflicts": [{"topic_root": c.get("topic_root"),
                       "old_msg_id": c.get("old_msg_id"),
                       "reason": c.get("reason", "")}
                      for c in plan.get("conflicts", [])],
        "writes": 0,
    }


def apply_plan(ledger, plan, env=None, now=None, dest_creator=None):
    """Gated apply; daily door is --discover-live --discover-apply.

    Requires env[GORI_DISCOVERY_APPLY_CONFIRM] == "1". Inserts are
    INSERT OR IGNORE idempotent. dest_creator(topic_root, title) ->
    dest_topic_id is the duplicate-guarded auto-create (engine
    ensure_dest_topic); when None, dest-create actions park auto and
    retry next cycle. A dest-create failure parks only that topic.
    Unskip happens only after a dest mapping exists (or was already
    mapped), and never for hard-skip roots (plan never emits them).
    """
    env = os.environ if env is None else env
    if env.get(APPLY_CONFIRM_ENV) != "1":
        raise DiscoveryRefused(
            f"discovery apply requires {APPLY_CONFIRM_ENV}=1; "
            "plan-only is the default, nothing written")
    now = time.time() if now is None else now
    applied = {"new_topics": 0, "new_media_inserted": 0,
               "empty_parked": 0, "renamed": 0, "topic_updates": 0,
               "dest_created": 0, "dest_create_parked": [],
               "unskipped": 0, "requeued": 0}
    for t in plan.get("new_topics", []):
        if ledger.upsert_discovered_topic(
                t["topic_root"], t.get("title", ""),
                closed=bool(t.get("closed", True)), held=True,
                top_msg=t.get("top_msg"),
                allow_override=t.get("allow_override", 0),
                park_reason=AUTO_NEW_PARK):
            applied["new_topics"] += 1
    for t in plan.get("empty_closed_topics_park", []):
        if t.get("is_new"):
            # skip=0 auto-park: known-empty but scannable, so media
            # arriving later is discovered (audit bug 1).
            ledger.upsert_discovered_topic(
                t["topic_root"], t.get("title", ""),
                closed=bool(t.get("closed", True)), held=False,
                top_msg=None,
                allow_override=t.get("allow_override", 0),
                park_reason=AUTO_EMPTY_PARK)
        if ledger.park_empty_topic(
                t["topic_root"],
                reason=AUTO_EMPTY_PARK if t.get("is_new")
                else "empty_closed_topic", now=now):
            applied["empty_parked"] += 1
    by_topic = {}
    for m in plan.get("new_media", []):
        by_topic.setdefault(m["topic_root"], []).append(m)
    for root, items in sorted(by_topic.items()):
        applied["new_media_inserted"] += ledger.insert_pending_ids(
            root, items, now=now)
    for r in plan.get("requeue", []):
        applied["requeued"] += ledger.requeue_skipped_media(
            r["topic_root"], [r["old_msg_id"]],
            media_kind=r.get("media_kind", ""))
    # Dest auto-create + unskip, per topic isolated.
    for action in plan.get("dest_create", []):
        root = action["topic_root"]
        if is_hard_skip(root):
            continue
        if dest_creator is None:
            applied["dest_create_parked"].append(
                {"topic_root": root, "reason": "no_dest_creator_wired"})
            continue
        try:
            dest_id = dest_creator(root, action.get("title", ""))
        except Exception as exc:  # noqa: BLE001 - park topic only
            applied["dest_create_parked"].append({
                "topic_root": root,
                "reason": f"{type(exc).__name__}: {exc}"[:300]})
            continue
        if not _pos_int(dest_id):
            applied["dest_create_parked"].append(
                {"topic_root": root, "reason": "malformed_dest_id"})
            continue
        applied["dest_created"] += 1
        if ledger.unskip_topic(
                root, allow_override=action.get("allow_override", 0)):
            applied["unskipped"] += 1
    for action in plan.get("unskip", []):
        root = action["topic_root"]
        if is_hard_skip(root):
            continue
        if ledger.unskip_topic(
                root, allow_override=action.get("allow_override", 0)):
            applied["unskipped"] += 1
    for t in plan.get("renamed", []):
        if ledger.rename_topic(t["topic_root"], t["new_title"]):
            applied["renamed"] += 1
    for t in plan.get("topic_updates", []):
        if "closed" in t:
            if ledger.refresh_topic_closed(t["topic_root"],
                                           bool(t["closed"])):
                applied["topic_updates"] += 1
        elif ledger.update_topic_top_msg(t["topic_root"], t["top_msg"]):
            applied["topic_updates"] += 1
    return applied
