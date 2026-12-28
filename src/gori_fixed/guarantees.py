"""Never-again guarantees: classification, backoff, loop breaker,
completeness / missing / duplicate verification.

User rule (verbatim intent): if anything has an issue it will NOT skip
that file and move to the next in the same topic; keep waiting, keep that
topic pending, move to OTHER topics. Future: never missing, never
duplicate, never wrong. This module is the pure, testable half of that
rule; ledger.py enforces head-of-line in transactions and engine.py
enforces park-don't-skip + multi-topic scheduling.

Nothing here talks to Telegram. Classification input is a plain dict of
adapter-extracted attributes, so the Telethon adapter (deploy-time) only
has to fill fields, never invent policy.
"""
from __future__ import annotations

import hashlib
import math
from collections import Counter
from dataclasses import dataclass, field

# Every Telegram message shape the migration can meet. `media_kind` is the
# fine kind; coarse `kind` stays media/text/missing for ledger compat.
MEDIA_KINDS = ("photo", "video", "document", "audio", "voice", "sticker",
               "animation", "poll", "service", "text", "placeholder",
               "missing", "unknown")
# Fingerprint groups: video<->document MUST match (11,480 duration-lost
# pairs landed as documents); every other fine kind is its own group so a
# sticker can never satisfy a photo (wrong-copy guard).
_FP_GROUP = {"video": "file", "document": "file", "": "file",
             "photo": "photo", "audio": "audio", "voice": "voice",
             "sticker": "sticker", "animation": "animation",
             "poll": "poll", "service": "service", "text": "text",
             "placeholder": "placeholder", "missing": "missing",
             "unknown": "unknown"}


def fp_group(media_kind: str) -> str:
    return _FP_GROUP.get((media_kind or "").casefold(), "unknown")


@dataclass(frozen=True)
class Classification:
    kind: str          # media | text | missing
    media_kind: str    # fine kind above
    action: str        # copy | placeholder | park
    reason: str = ""


def classify_message(raw) -> Classification:
    """Map adapter attributes -> copy policy. Fail-closed: anything
    unrecognised PARKS the topic head (pending, human/alarm), it is
    never silently skipped and never guessed into a copy.

    raw keys (all optional): text, media_kind / kind, file_name, size,
    mime, is_service/service, poll, sticker, voice, audio, video, photo,
    animation/gif, document, deleted/missing, oversize.
    """
    if raw is None or not isinstance(raw, dict):
        return Classification("missing", "unknown", "park",
                              "unclassifiable message (no attributes); park")
    for flag in ("deleted", "missing"):
        v = raw.get(flag)
        if v is True:
            return Classification("missing", "missing", "park",
                                  "source message missing/deleted; park, cursor held")
        if v not in (None, False):
            # e.g. deleted="false" from a JSON adapter: truthy string must
            # not be read as deleted, nor ignored -- park unclassifiable.
            return Classification("missing", "unknown", "park",
                                  f"non-bool {flag}={v!r}; park for human")
    size = raw.get("size")
    if size is not None and (isinstance(size, bool)
                             or not isinstance(size, int) or size < 0):
        return Classification("missing", "unknown", "park",
                              f"malformed size {size!r}; park for human")
    raw_mk = raw.get("media_kind") or raw.get("kind") or ""
    if not isinstance(raw_mk, str):
        return Classification("missing", "unknown", "park",
                              f"non-str media_kind {raw_mk!r}; park for human")
    mk = raw_mk.casefold()
    # Boolean attribute flags (Telethon-style) if no explicit kind.
    if mk in ("", "media"):
        # Media flags win over service: a service+media message must
        # copy as media, never seal as a skipped service event.
        # Pure service (no media flag) still classifies service.
        for flag, name in (("poll", "poll"), ("sticker", "sticker"),
                           ("voice", "voice"), ("animation", "animation"),
                           ("gif", "animation"), ("video", "video"),
                           ("audio", "audio"), ("photo", "photo"),
                           ("document", "document"),
                           ("service", "service"),
                           ("is_service", "service")):
            if raw.get(flag) is True:
                mk = name
                break
            if raw.get(flag) not in (None, False):
                return Classification(
                    "missing", "unknown", "park",
                    f"non-bool flag {flag}={raw.get(flag)!r}; park for human")
    if mk == "service":
        # Join/pin/topic-created events cannot be recreated as themselves.
        # Represented by ONE ledgered placeholder (counted, visible,
        # supersede-able) -- never dropped, never faked as a file/text.
        return Classification("media", "service", "placeholder",
                              "service event; placeholder, not a silent skip")
    if mk == "text" or (mk in ("", "media") and raw.get("text")
                        and not raw.get("file_name") and not raw.get("size")):
        return Classification("text", "text", "copy")
    if mk in ("photo", "video", "document", "audio", "voice", "sticker",
              "animation", "poll"):
        return Classification("media", mk, "copy")
    if mk == "placeholder":
        return Classification("media", "placeholder", "placeholder",
                              "source is itself a placeholder")
    if mk == "missing":
        return Classification("missing", "missing", "park",
                              "source message missing; park, cursor held")
    return Classification("missing", "unknown", "park",
                          f"unknown message kind {mk!r}; park for human, never skip")


# ---------------------------------------------------------------- backoff
def backoff_delay(attempt: int, key: str, base: float = 60.0,
                  cap: float = 3600.0) -> float:
    """Exponential backoff with DETERMINISTIC jitter (hash of the
    idempotency key + attempt): parked topics spread their retries
    instead of thundering on the timer tick (uploader hourly loop), and
    tests/replays compute the identical schedule. attempt>=1."""
    if isinstance(attempt, bool) or not isinstance(attempt, int):
        raise ValueError(f"attempt must be int, got {attempt!r}")
    for name, v in (("base", base), ("cap", cap)):
        if (isinstance(v, bool) or not isinstance(v, (int, float))
                or not math.isfinite(v) or v <= 0):
            raise ValueError(f"backoff {name} must be finite > 0, got {v!r}")
    attempt = max(1, attempt)
    # Cap the exponent BEFORE pow: attempt=10**6 must not build a
    # million-bit int (overflow/DoS) just to clamp to cap.
    raw = cap if attempt > 62 else min(cap, base * (2 ** (attempt - 1)))
    frac = int(hashlib.sha256(f"{key}:{attempt}".encode()).hexdigest()[:8],
               16) / 0xFFFFFFFF
    return raw * (0.5 + frac)          # 0.5x .. 1.5x of the capped base


# ------------------------------------------------------------ loop breaker
@dataclass
class LoopBreaker:
    """Same old_msg_id attempted/posted beyond threshold => park + alarm,
    never re-post. Threshold is on ATTEMPTS (ledger-persisted, so it
    holds across waves/restarts) and on dest copies carrying this
    message's marker. Legit repeats are different old_msg_ids, so they
    are never throttled by this breaker."""
    threshold: int = 5

    def __post_init__(self):
        if (isinstance(self.threshold, bool)
                or not isinstance(self.threshold, int) or self.threshold < 1):
            raise ValueError("loop threshold must be a positive int")

    def check(self, old_msg_id: int, attempts: int, marker_copies: int = 0):
        """Return alarm reason or None."""
        if marker_copies > 1:
            return (f"loop-breaker: old_msg_id={old_msg_id} already has "
                    f"{marker_copies} dest copies with its marker; "
                    "park + alarm, never re-post")
        if attempts >= self.threshold:
            return (f"loop-breaker: old_msg_id={old_msg_id} attempted "
                    f"{attempts}x (>= {self.threshold}); park + alarm, "
                    "never re-post without human reset")
        return None


# ------------------------------------------------------- completeness etc.
@dataclass
class CompletenessReport:
    topic_root: int
    source_count: int
    matched: int = 0                 # settled done/dead with a dest id
    placeholders: int = 0
    pending: list = field(default_factory=list)     # old_msg_ids not settled
    missing: list = field(default_factory=list)     # settled but dest gone / unledgered
    duplicate_excess: dict = field(default_factory=dict)  # fingerprint -> excess
    wrong_topic: list = field(default_factory=list)
    done: bool = False
    fully_real: bool = False         # done AND zero placeholders

    def summary(self) -> str:
        return (f"topic={self.topic_root} source={self.source_count} "
                f"matched={self.matched} pending={len(self.pending)} "
                f"missing={len(self.missing)} placeholders={self.placeholders} "
                f"dup_excess={sum(self.duplicate_excess.values())} "
                f"done={self.done}")


def verify_completeness(topic_root, source_messages, ledger_rows,
                        dest_messages, dest_topic_id=None,
                        expected_counts=None,
                        claimed_new_ids=None) -> CompletenessReport:
    """The done gate. A topic is done ONLY when:
        source_count == matched + pending   (accounting identity), AND
        pending == 0, missing == 0, duplicate excess == 0,
        wrong-topic == 0.
    matched = settled ledger row whose new_msg_id is present in dest
    (placeholder rows count as matched but clear `fully_real`).
    Anything else is pending/missing -- reported, never waved through.
    Duplicate excess compares dest fingerprint multiset to source
    expected multiset (legit repeats counted in expected)."""
    src = list(source_messages)
    # Rows from another topic must never satisfy this topic (cross-topic
    # old_msg_id collision), and one dest copy must never satisfy two
    # source messages (legit repeats need one copy EACH).
    rows = {r["old_msg_id"]: r for r in ledger_rows
            if r.get("topic_root", topic_root) == topic_root}
    dest_by_id = {}
    for d in dest_messages:
        dest_by_id.setdefault(d.new_msg_id, d)  # repeated snapshot row = 1 copy
    rep = CompletenessReport(topic_root=topic_root, source_count=len(src))
    seen_src, claimed_dest = set(), set()
    for m in src:
        if m.old_msg_id in seen_src or getattr(m, "topic_root", topic_root) != topic_root:
            rep.missing.append(m.old_msg_id)   # duplicate/foreign source id
            continue
        seen_src.add(m.old_msg_id)
        row = rows.get(m.old_msg_id)
        if row is None or row.get("status") not in ("done", "dead", "skipped"):
            rep.pending.append(m.old_msg_id)
            continue
        nid = row.get("new_msg_id")
        d = dest_by_id.get(nid) if nid else None
        if row.get("status") == "skipped":
            # A skipped row is a hole wearing a settled costume.
            rep.missing.append(m.old_msg_id)
            continue
        if d is None or nid in claimed_dest:
            rep.missing.append(m.old_msg_id)   # dest gone, or already claimed
            continue
        if dest_topic_id is not None and d.dest_topic_id != dest_topic_id:
            rep.wrong_topic.append(m.old_msg_id)
            continue
        # The ledgered dest copy must BE this file: swapped/wrong copies
        # (row points at another message's copy) are missing, not matched.
        # Placeholder copies carry placeholder:<fingerprint>.
        if d.fingerprint not in (m.fingerprint,
                                 "placeholder:" + m.fingerprint):
            rep.missing.append(m.old_msg_id)
            continue
        claimed_dest.add(nid)
        rep.matched += 1
        if row.get("placeholder") or d.fingerprint.startswith("placeholder:"):
            rep.placeholders += 1
    # Slice scoping (B2): when the caller processed a slice of a
    # larger topic it passes the full-topic expected_counts and the
    # ledger-claimed dest ids; duplicate excess then counts only
    # UNCLAIMED copies beyond what the topic still owes, so settled
    # legit repeats outside the slice are not false excess. Pending
    # beyond the slice is reported via pending/manifest_pending by
    # the caller as not-done, never as duplicate excess/alarm.
    expected = Counter(m.fingerprint for m in src)
    if expected_counts is not None:
        alarm_expected = Counter(expected_counts)
        for fp, n in expected.items():
            if alarm_expected.get(fp, 0) < n:
                alarm_expected[fp] = n
    else:
        alarm_expected = expected
    claimed = set(claimed_new_ids or ())
    claimed_counts, unclaimed_counts = Counter(), Counter()
    for d in dest_by_id.values():
        if not d.fingerprint or d.fingerprint.startswith("placeholder:"):
            continue
        if d.new_msg_id in claimed:
            claimed_counts[d.fingerprint] += 1
        else:
            unclaimed_counts[d.fingerprint] += 1
    for fp, count in unclaimed_counts.items():
        owed = max(0, alarm_expected.get(fp, 0) - claimed_counts.get(fp, 0))
        excess = count - owed
        if excess > 0:
            rep.duplicate_excess[fp] = excess
    identity = (rep.source_count ==
                rep.matched + len(rep.pending) + len(rep.missing)
                + len(rep.wrong_topic))
    rep.done = bool(identity and not rep.pending and not rep.missing
                    and not rep.wrong_topic and not rep.duplicate_excess
                    and rep.matched == rep.source_count)
    rep.fully_real = bool(rep.done and rep.placeholders == 0)
    return rep


def find_missing(source_messages, ledger_rows, dest_messages,
                 dest_topic_id=None, topic_root=None) -> list:
    """Missing-file detector: source ids with no settled ledger row
    pointing at a live dest copy. Includes never-ledgered (crash before
    intent / truncated source list), parked, and settled-but-dest-gone."""
    rows = {}
    for r in ledger_rows:
        if topic_root is not None and r.get("topic_root", topic_root) != topic_root:
            continue  # cross-topic row never satisfies this topic
        rows.setdefault(r["old_msg_id"], r)
    dest_by_id = {}
    for d in dest_messages:
        dest_by_id.setdefault(d.new_msg_id, d)
    out, seen, claimed = [], set(), set()
    for m in source_messages:
        if m.old_msg_id in seen:
            continue
        seen.add(m.old_msg_id)
        row = rows.get(m.old_msg_id)
        d = dest_by_id.get(row.get("new_msg_id")) if row else None
        if (row is None or row.get("status") not in ("done", "dead")
                or d is None or d.new_msg_id in claimed
                or (dest_topic_id is not None
                    and d.dest_topic_id != dest_topic_id)
                or d.fingerprint not in (m.fingerprint,
                                         "placeholder:" + m.fingerprint)):
            out.append(m.old_msg_id)
        else:
            claimed.add(d.new_msg_id)
    return sorted(out)
