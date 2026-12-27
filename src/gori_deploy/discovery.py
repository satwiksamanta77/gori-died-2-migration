"""Source discovery: pure diff -> plan. Plan-only by default (B2).

Why this exists: the copy engine only ever sees ledger ``pending``
rows. Without discovery, new source uploads in closed topics, brand
new closed topics, and empty closed topics are never found and
``top_msg`` goes stale -- the 678-row append would finish and the
system would silently stop seeing the live source.

Safety contract (pre-start audit B2, 2026-12-23):

* ``plan_discovery`` is a PURE function: snapshot dicts in, plan dict
  out. It writes nothing, opens nothing, needs no env/network.
* The CLI ``--discover-plan <snapshot.json>`` prints the plan and
  writes NOTHING (no Turso, no Telegram, no sends).
* ``apply_plan`` is the only write path. It is NOT wired into
  ``--execute``; the daily door is the separate CLI
  ``--discover-live --discover-apply`` (snapshot.py producer +
  epoch assert + dispatch lock around apply, cli.py), which sets
  ``GORI_DISCOVERY_APPLY_CONFIRM=1`` only on an explicit
  dry_run=false. ``apply_plan`` itself refuses unless the caller
  passes an env containing that confirm, so no other caller can
  turn discovery into an ungated prod write door.
* Apply inserts are idempotent (``INSERT OR IGNORE`` on
  ``(topic_root, old_msg_id)``): re-running a plan inserts 0 new
  rows. Settled rows are never touched; a discovered id that already
  has ANY ledger row (done/dead/skipped/pending/...) is not planned
  again.
* Fail closed: open (not closed) source topics, held/skipped ledger
  topics, and messages for unknown topics are excluded with a
  reason, never planned. New closed topics are planned held
  (``skip=1`` / ``allowed=0``) until an operator maps a destination
  and unskips -- discovery alone never makes a topic copyable.
* Identity is ``topic_root`` only. A renamed topic keeps its dest
  mapping; the plan only reports the rename.
* Legit repeats are preserved: dedupe is by ``old_msg_id``, never by
  fingerprint/file name, so two identical files with different ids
  are both planned.

Snapshot shapes (JSON-friendly dicts):

    source_topics:   [{topic_root, title, closed, top_msg?}]
    source_messages: [{topic_root, old_msg_id, media_kind?/kind?,
                       grouped_id?, size?, fingerprint?}]
    ledger_topics:   [{topic_root, title, closed, allowed?, skip?,
                       held?, dest_topic_id?, top_msg?, cursor?,
                       known_max?, pending_count?}]
    ledger_uploads:  [{topic_root, old_msg_id, status, fingerprint?}]

Incremental snapshots (snapshot.py) only carry source messages
above each topic's known watermark and ledger rows above that
watermark, so "no media in this snapshot" does NOT mean "empty
topic": a known topic with history (known_max / ledger top_msg /
source top_msg beyond the root, or pending rows) and no new media
is a no-op, never an empty-topic park. Only a topic with no
history anywhere parks as empty.

``media_kind`` values are the guarantees kinds (photo/video/document/
audio/voice/sticker/animation/poll/text/service/placeholder/unknown).
Unknown/service messages are still planned as pending inserts: the
engine parks/placeholders them visibly instead of discovery silently
dropping them (never-skip). The topic-root message itself
(``old_msg_id == topic_root``, the topic-created service event) is
not planned as media; dest topic creation covers it.
"""
from __future__ import annotations

import os
import time

APPLY_CONFIRM_ENV = "GORI_DISCOVERY_APPLY_CONFIRM"

# Kinds discovery plans as pending inserts. Everything recognised is
# planned (engine classifies copy vs placeholder vs park); only the
# topic-root service event is excluded, in plan_discovery itself.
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
                   ledger_topics, ledger_uploads):
    """Pure diff. Returns a JSON-serialisable plan dict; writes 0."""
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
    known_ids = {}          # topic_root -> {old_msg_id}
    pending_ids = {}        # topic_root -> {old_msg_id} unsettled
    for r in ledger_uploads or []:
        root, old = r.get("topic_root"), r.get("old_msg_id")
        if _pos_int(root) and _pos_int(old):
            known_ids.setdefault(root, set()).add(old)
            if r.get("status") not in ("done", "dead", "skipped"):
                pending_ids.setdefault(root, set()).add(old)

    # Group source messages per topic, dedupe by id, flag conflicts.
    src_msgs = {}
    conflicts = []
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

    plan = {"new_topics": [], "new_media": [],
            "empty_closed_topics_park": [], "renamed": [],
            "topic_updates": [], "excluded": [], "conflicts": conflicts,
            "writes": 0}

    for root in sorted(set(src_topics) | set(src_msgs)):
        src = src_topics.get(root)
        msgs = src_msgs.get(root, {})
        # Media = every source message except the topic-root event.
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
        if not _truthy(src.get("closed")):
            plan["excluded"].append({
                "topic_root": root, "title": title, "reason": "open",
                "detail": "source topic is not closed; open/chat "
                          "topics are never discovered for copying",
                "message_count": len(media)})
            continue
        if led is not None and (_truthy(led.get("skip"))
                                or _truthy(led.get("held"))):
            plan["excluded"].append({
                "topic_root": root, "title": title,
                "reason": "held_skip",
                "detail": "ledger topic is held/skipped by operator "
                          "decision; discovery never unholds it",
                "message_count": len(media)})
            continue
        if led is not None and not _truthy(led.get("closed")) \
                and "closed" in led:
            plan["excluded"].append({
                "topic_root": root, "title": title,
                "reason": "ledger_not_closed",
                "detail": "ledger does not mark this topic closed; "
                          "allowlist decision is the operator's",
                "message_count": len(media)})
            continue

        top_msg = max([m["old_msg_id"] for m in media]
                      + [src.get("top_msg")] if _pos_int(src.get("top_msg"))
                      else [m["old_msg_id"] for m in media], default=None)

        if led is None:
            if not media:
                if _pos_int(src.get("top_msg")) \
                        and src["top_msg"] > root:
                    # Source says messages exist but the scan found
                    # none (all deleted, or a scan hole): fail
                    # closed, do not record it as a known-empty
                    # topic and do not plan anything.
                    plan["excluded"].append({
                        "topic_root": root, "title": title,
                        "reason": "source_top_but_no_messages",
                        "detail": "new closed topic top_msg is past "
                                  "the root but no source messages "
                                  "were scanned; fail closed",
                        "top_msg": src["top_msg"]})
                    continue
                plan["empty_closed_topics_park"].append({
                    "topic_root": root, "title": title, "is_new": True,
                    "reason": "empty_closed_topic",
                    "detail": "new closed topic with no source "
                              "messages; park it held, do not create "
                              "a copyable topic or dest mapping"})
                continue
            plan["new_topics"].append({
                "topic_root": root, "title": title, "closed": True,
                "held": True, "needs_dest_mapping": True,
                "top_msg": top_msg,
                "detail": "inserted held (skip=1) until operator "
                          "maps a dest topic and unskips"})
        else:
            old_title = led.get("title") or ""
            if title and old_title and title.strip() != old_title.strip():
                plan["renamed"].append({
                    "topic_root": root, "old_title": old_title,
                    "new_title": title,
                    "dest_topic_id": led.get("dest_topic_id"),
                    "detail": "identity is topic_root; dest mapping "
                              "unchanged, title only"})
            if _pos_int(top_msg) and top_msg > (led.get("top_msg") or 0):
                plan["topic_updates"].append({
                    "topic_root": root, "top_msg": top_msg,
                    "old_top_msg": led.get("top_msg")})
            if not media:
                # Incremental snapshots carry only messages above the
                # watermark: no media here usually means "nothing
                # new", NOT "empty topic". History anywhere (known
                # rows, pending count, ledger/source top past the
                # root) makes this a no-op; parking a live mapped
                # topic as empty would stall its copy wave.
                pending_n = len(pending_ids.get(root) or ()) \
                    or (led.get("pending_count")
                        if _pos_int(led.get("pending_count")) else 0)
                # Source top past the watermark but the scan found
                # nothing: messages were deleted before discovery
                # (or a scan hole). Fail closed and visible; never
                # park as empty, never invent pending ids.
                watermark = led.get("known_max") \
                    if _pos_int(led.get("known_max")) else root
                if _pos_int(src.get("top_msg")) \
                        and src["top_msg"] > watermark \
                        and _truthy(src.get("incremental")):
                    plan["excluded"].append({
                        "topic_root": root, "title": title,
                        "reason": "source_top_but_no_messages",
                        "detail": "source top_msg is past the known "
                                  "watermark but no source messages "
                                  "were scanned; fail closed",
                        "top_msg": src["top_msg"],
                        "watermark": watermark})
                    continue
                # "Nothing new" is only proven by history markers
                # (known_max / a top_msg past the root). A plain
                # full snapshot with no media keeps the old
                # meaning: source is empty. An incremental topic
                # with no history anywhere is genuinely empty and
                # parks below.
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
                    continue    # nothing new; rename/update stand
                if pending_n:
                    plan["excluded"].append({
                        "topic_root": root, "title": title,
                        "reason": "source_empty_but_pending",
                        "detail": "source snapshot is empty but the "
                                  "ledger still has pending rows; "
                                  "missing-head territory, discovery "
                                  "must not park/delete them",
                        "pending_count": pending_n})
                else:
                    plan["empty_closed_topics_park"].append({
                        "topic_root": root, "title": title,
                        "is_new": False,
                        "reason": "empty_closed_topic",
                        "detail": "closed topic with no source "
                                  "messages and nothing pending; "
                                  "park so the scheduler stops "
                                  "spinning on it"})
                continue

        known = known_ids.get(root, set())
        for m in media:
            if m["old_msg_id"] in known:
                continue    # any existing row wins; idempotent
            plan["new_media"].append({
                "topic_root": root, "old_msg_id": m["old_msg_id"],
                "media_kind": m["media_kind"],
                "grouped_id": m["grouped_id"],
                "size": m["size"],
                # Service events (pin/edit/topic events) are ledgered
                # skipped directly: never dropped, but no dummy
                # placeholder send polluting the dest topic daily.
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
    }
    return plan


OVERSIZE_BYTES = 2 * 1024 ** 3   # >2GiB: recorded, engine decides


def plan_report(plan):
    """Redacted operator report for a plan: counts, per-topic new
    media (count / kinds / bytes / oversize), held new topics,
    renames, exclusions, conflicts. Topic roots and numbers only --
    no titles, captions or file names, so it is safe to log verbatim
    on the public repo. Pure; writes nothing."""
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
        "excluded": [{"topic_root": e["topic_root"],
                      "reason": e.get("reason", "")}
                     for e in plan.get("excluded", [])],
        "conflicts": [{"topic_root": c.get("topic_root"),
                       "old_msg_id": c.get("old_msg_id"),
                       "reason": c.get("reason", "")}
                      for c in plan.get("conflicts", [])],
        "writes": 0,
    }


def apply_plan(ledger, plan, env=None, now=None):
    """Gated apply; never called by --execute (daily door is
    --discover-live --discover-apply in cli.py).

    Requires env[GORI_DISCOVERY_APPLY_CONFIRM] == "1" (separate from
    GORI_EXECUTE_CONFIRM: approving a copy run must not silently
    approve discovery writes, and vice versa). Every insert is
    INSERT OR IGNORE idempotent; re-applying the same plan is a
    no-op. Returns per-section applied counts.
    """
    env = os.environ if env is None else env
    if env.get(APPLY_CONFIRM_ENV) != "1":
        raise DiscoveryRefused(
            f"discovery apply requires {APPLY_CONFIRM_ENV}=1; "
            "plan-only is the default, nothing written")
    now = time.time() if now is None else now
    applied = {"new_topics": 0, "new_media_inserted": 0,
               "empty_parked": 0, "renamed": 0, "topic_updates": 0}
    for t in plan.get("new_topics", []):
        if ledger.upsert_discovered_topic(
                t["topic_root"], t.get("title", ""), closed=True,
                held=True, top_msg=t.get("top_msg")):
            applied["new_topics"] += 1
    by_topic = {}
    for m in plan.get("new_media", []):
        by_topic.setdefault(m["topic_root"], []).append(m)
    for root, items in sorted(by_topic.items()):
        applied["new_media_inserted"] += ledger.insert_pending_ids(
            root, items, now=now)
    for t in plan.get("empty_closed_topics_park", []):
        if t.get("is_new"):
            # Record it held+parked so the next scan sees a known
            # empty topic instead of re-discovering it forever.
            ledger.upsert_discovered_topic(
                t["topic_root"], t.get("title", ""), closed=True,
                held=True, top_msg=None)
        if ledger.park_empty_topic(t["topic_root"],
                                   reason=t.get("reason", ""), now=now):
            applied["empty_parked"] += 1
    for t in plan.get("renamed", []):
        if ledger.rename_topic(t["topic_root"], t["new_title"]):
            applied["renamed"] += 1
    for t in plan.get("topic_updates", []):
        if ledger.update_topic_top_msg(t["topic_root"], t["top_msg"]):
            applied["topic_updates"] += 1
    return applied
