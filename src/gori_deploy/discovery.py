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
* ``apply_plan`` is the only write path and is library-only on
  purpose: it is NOT wired into ``--execute`` (678-only v1 stays the
  default scope) and NOT exposed as a CLI flag until the epoch door
  (audit B3) lands, so discovery cannot become a second ungated prod
  write door. It refuses unless the caller passes an env containing
  ``GORI_DISCOVERY_APPLY_CONFIRM=1``.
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
                       grouped_id?, fingerprint?}]
    ledger_topics:   [{topic_root, title, closed, allowed?, skip?,
                       held?, dest_topic_id?, top_msg?, cursor?}]
    ledger_uploads:  [{topic_root, old_msg_id, status, fingerprint?}]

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
        per[old] = {"topic_root": root, "old_msg_id": old,
                    "media_kind": kind,
                    "grouped_id": m.get("grouped_id")
                    if _pos_int(m.get("grouped_id")) else None}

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
                if pending_ids.get(root):
                    plan["excluded"].append({
                        "topic_root": root, "title": title,
                        "reason": "source_empty_but_pending",
                        "detail": "source snapshot is empty but the "
                                  "ledger still has pending rows; "
                                  "missing-head territory, discovery "
                                  "must not park/delete them",
                        "pending_count": len(pending_ids[root])})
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
                "status": "pending",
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


def apply_plan(ledger, plan, env=None, now=None):
    """Gated apply. Library-only; never called by --execute.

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
