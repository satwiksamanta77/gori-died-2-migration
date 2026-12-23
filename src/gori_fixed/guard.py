"""Pre-upload duplicate guard + loop/superseded detector.

Per fingerprint: dest_count >= source_expected => adopt, never upload.
Legit repeats preserved (expected counts them). Loop alarm: excess over
alarm_excess. Small excess (1..alarm_excess) is a warning, not silence:
copies already duplicated need repair even when copying may proceed.
Superseded ('vivid') alarm: dest holds a copy whose vivid-stripped name
key matches a source file but fingerprint differs, in excess of the
expected count for that name key -- uploading the new version beside it
without a repair decision is how GK topics accumulated both encodes.
Marker adoption never adopts a copy already claimed by another ledger row
(that would point two source messages at one dest message).
"""
from __future__ import annotations

from collections import Counter, defaultdict, deque

from .models import DestMessage, LoopAlarm, SourceMessage, superseded_key


class DestGuard:
    def __init__(self, expected_counts, dest_snapshot, known_new_ids,
                 alarm_excess=10, expected_name_keys=None,
                 expected_author_id=None, alarm_expected_counts=None):
        # Slice guarding (B2): expected_counts is the slice being
        # processed (adoption / note_sent semantics), while
        # alarm_expected_counts is the FULL-topic expected multiset
        # (manifest+uploads) used only for snapshot excess alarms.
        # Without it, a 100-message slice judged against a dest topic
        # holding thousands of settled copies false-alarms on every
        # legit repeat. Defaults to expected_counts (full-list mode,
        # unchanged behaviour).
        # Marker presence is not authenticity (F7): when the adapter
        # fills author_id and an expected migration author is set, a
        # copy posted by anyone else is never adoptable.
        if expected_author_id is not None and (
                isinstance(expected_author_id, bool)
                or not isinstance(expected_author_id, int)
                or expected_author_id <= 0):
            raise ValueError("expected_author_id must be a positive int")
        self.expected_author_id = expected_author_id
        if (isinstance(alarm_excess, bool) or not isinstance(alarm_excess, int)
                or alarm_excess < 0):
            raise ValueError("alarm_excess must be a non-negative int")
        for fp, n in dict(expected_counts).items():
            if isinstance(n, bool) or not isinstance(n, int) or n < 0:
                raise ValueError(f"expected count for {fp!r} must be >= 0 int")
        self.expected = Counter(expected_counts)
        if alarm_expected_counts is None:
            self.alarm_expected = self.expected
        else:
            for fp, n in dict(alarm_expected_counts).items():
                if isinstance(n, bool) or not isinstance(n, int) or n < 0:
                    raise ValueError(
                        f"alarm expected count for {fp!r} must be >= 0 int")
            # The slice is part of the topic: alarm expectation can
            # never be below the slice expectation for a fingerprint.
            self.alarm_expected = Counter(alarm_expected_counts)
            for fp, n in self.expected.items():
                if self.alarm_expected.get(fp, 0) < n:
                    self.alarm_expected[fp] = n
        self.known_new_ids = set(known_new_ids)
        # Snapshot may repeat a row (paginated list_dest overlap): the same
        # new_msg_id is ONE dest message. Counting it twice fabricates a
        # loop alarm, and adopting it twice points two source rows at one
        # dest copy. Conflicting rows for one id = corrupt snapshot: alarm.
        self._snapshot_conflicts = []
        seen, deduped = {}, []  # id -> fingerprint (not whole rows)
        for d in dest_snapshot:
            prev = seen.get(d.new_msg_id)
            if prev is not None:
                if prev != d.fingerprint:
                    self._snapshot_conflicts.append(
                        f"snapshot-conflict new_msg_id={d.new_msg_id} has two "
                        "fingerprints; park, do not adopt from a corrupt list")
                continue
            seen[d.new_msg_id] = d.fingerprint
            deduped.append(d)
        dest_snapshot = deduped
        # Single pass (was: real list + real_ids set + second loop).
        # _snapshot keeps only references (dest rows are the caller's);
        # superseded aggregates are computed in check_snapshot_alarms
        # once per wave -- precomputing them here tripled peak memory
        # (one set per name key) for no total-time saving (measured).
        self.dest_counts = Counter()
        self.claimed_counts = Counter()   # ledger-claimed dest copies
        self.unclaimed_counts = Counter()
        self.unclaimed = defaultdict(list)
        self.by_marker = {}
        self.by_marker_placeholder = {}
        self.marker_counts = Counter()
        self.expected_name_keys = Counter(expected_name_keys or {})
        self._snapshot = []
        for d in dest_snapshot:
            is_real = bool(d.fingerprint) and not d.fingerprint.startswith(
                "placeholder:")
            if is_real:
                self.dest_counts[d.fingerprint] += 1
                if d.new_msg_id in self.known_new_ids:
                    self.claimed_counts[d.fingerprint] += 1
                else:
                    self.unclaimed_counts[d.fingerprint] += 1
                self._snapshot.append(d)
            if d.marker_key_prefix:
                # Count ALL copies incl. claimed: >1 REAL copy of one
                # old_msg_id's marker is a loop, whoever ledgered it.
                # Placeholder+real is the known supersede shape, not a
                # loop; >1 placeholder is.
                kind = ("placeholder" if d.fingerprint.startswith("placeholder:")
                        else "real")
                self.marker_counts[(d.marker_key_prefix, kind)] += 1
            # Marker adoption pool: REAL copies only. A placeholder carries
            # the same marker; adopting it as 'done' would ledger a
            # placeholder as the real file (missing file, shown as copied).
            if d.marker_key_prefix and d.new_msg_id not in self.known_new_ids:
                if d.fingerprint.startswith("placeholder:"):
                    self.by_marker_placeholder[d.marker_key_prefix] = d
                else:
                    self.by_marker[d.marker_key_prefix] = d
            if d.new_msg_id not in self.known_new_ids and is_real:
                self.unclaimed[d.fingerprint].append(d)
        # Only multi-copy pools become deques: a deque per fingerprint
        # at 33k pools cost ~25MB and most of init time (measured);
        # singleton lists pop(0) in O(1) anyway.
        for fp, v in self.unclaimed.items():
            if len(v) > 1:
                v.sort(key=lambda d: d.new_msg_id)
                self.unclaimed[fp] = deque(v)
        self.alarm_excess = alarm_excess
        self.sends_this_run = Counter()

    def _excess(self, fp):
        """Unclaimed copies beyond what the full topic still owes.

        excess = unclaimed - max(0, alarm_expected - claimed).
        Ledger-claimed copies are accounted history, never excess --
        this is what stops a slice (or legacy rows with unknown
        fingerprints, absent from alarm_expected) false-alarming on
        settled repeats, while a loop's unclaimed copies still count
        in full. In full-list mode this equals dest - expected
        whenever claimed <= expected."""
        owed = max(0, self.alarm_expected.get(fp, 0)
                   - self.claimed_counts.get(fp, 0))
        return self.unclaimed_counts.get(fp, 0) - owed

    def check_snapshot_alarms(self):
        alarms = list(self._snapshot_conflicts)
        for (prefix, kind), count in self.marker_counts.items():
            if count > 1:
                alarms.append(
                    f"loop-alarm marker={prefix} {kind}_dest_copies={count}; "
                    "same old_msg_id posted more than once; park + alarm, "
                    "never re-post")
        for fp, count in self.dest_counts.items():
            excess = self._excess(fp)
            if excess > self.alarm_excess:
                alarms.append(f"loop-alarm fingerprint={fp[:12]} dest={count} "
                              f"expected={self.alarm_expected.get(fp, 0)} "
                              f"claimed={self.claimed_counts.get(fp, 0)} "
                              f"excess={excess}")
        # Superseded versions: name-key excess with a fingerprint that no
        # expected source file has (vivid encode beside captioned source).
        if self.expected_name_keys:
            by_key = defaultdict(list)
            for d in self._snapshot:
                if d.file_name:
                    by_key[superseded_key(d.file_name)].append(d)
            for key, ds in by_key.items():
                exp = self.expected_name_keys.get(key, 0)
                # Any same-name-key copy whose fingerprint matches NO
                # expected source file is a superseded/other encode
                # occupying the slot -- vivid-in-dest OR vivid-in-source
                # (reverse shape) OR caption/size drift. Uploading beside
                # it duplicates; park for a repair decision.
                # Only UNCLAIMED copies can be a superseded surprise:
                # claimed same-name history (legit repeats, earlier
                # lectures) is ledger-accounted. An unclaimed vivid
                # copy beside/besides the slice still alarms.
                unclaimed_ds = [d for d in ds
                                if d.new_msg_id not in self.known_new_ids]
                unknown = [d for d in unclaimed_ds
                           if d.fingerprint not in self.expected
                           and d.fingerprint not in self.alarm_expected]
                if exp and (len(unclaimed_ds) > exp or unknown):
                    fps = {d.fingerprint for d in ds}
                    alarms.append(
                        f"superseded-alarm name={key!r} dest={len(ds)} "
                        f"expected={exp} distinct_fingerprints={len(fps)}; "
                        "repair decision needed before uploading beside it")
        return alarms

    def check_snapshot_warnings(self):
        out = []
        for fp, count in self.dest_counts.items():
            excess = self._excess(fp)
            if 0 < excess <= self.alarm_excess:
                out.append(f"duplicate-excess fingerprint={fp[:12]} dest={count} "
                           f"expected={self.alarm_expected.get(fp, 0)} "
                           f"claimed={self.claimed_counts.get(fp, 0)} "
                           f"excess={excess}")
        return out

    def _identity_ok(self, msg, dest) -> bool:
        """Content/author identity beyond fingerprint (F7): when both
        sides carry a content_id they must match; a known author
        other than the expected migration author never adopts."""
        mc = getattr(msg, "content_id", "") or ""
        dc = getattr(dest, "content_id", "") or ""
        if mc and dc and mc != dc:
            return False
        if (self.expected_author_id is not None
                and dest.author_id is not None
                and dest.author_id != self.expected_author_id):
            return False
        return True

    def adoptable(self, msg: SourceMessage, intent_preexisted: bool):
        prefix = msg.idempotency_key[:16]
        # >1 real marker copy = loop/forgery shape: adopt NONE of
        # them (last-wins silently picked one, and the fingerprint
        # pool below would pick one anyway); snapshot alarm parks.
        if self.marker_counts.get((prefix, "real"), 0) > 1:
            return None
        marked = self.by_marker.get(prefix)
        # Marker alone is not proof: a copy carrying this marker
        # but a different fingerprint is the wrong file (edited/
        # spoofed caption). Adopting it ledgers the wrong copy.
        if (marked is not None
                and marked.fingerprint == msg.fingerprint
                and marked.new_msg_id not in self.known_new_ids
                and self._identity_ok(msg, marked)):
            return marked
        pool = self.unclaimed.get(msg.fingerprint)
        if not pool:
            return None
        if not (intent_preexisted
                or self.dest_counts[msg.fingerprint]
                >= self.expected[msg.fingerprint]):
            return None
        # First unclaimed, identity-compatible copy. Claimed heads
        # are popped lazily (legit-repeat pool was O(k^2) filtered).
        while pool and pool[0].new_msg_id in self.known_new_ids:
            if isinstance(pool, deque):
                pool.popleft()
            else:
                pool.pop(0)
        for dest in pool:
            if (dest.new_msg_id not in self.known_new_ids
                    and self._identity_ok(msg, dest)):
                return dest
        return None

    def adoptable_placeholder(self, msg: SourceMessage):
        """Orphan placeholder carrying this marker: adopt as dead+
        placeholder (visible incompleteness), never send a real copy
        beside it and never ledger it as done."""
        prefix = msg.idempotency_key[:16]
        if self.marker_counts.get((prefix, "placeholder"), 0) > 1:
            return None  # duplicate placeholders: alarm parks, no pick
        d = self.by_marker_placeholder.get(prefix)
        if (d is not None
                and d.fingerprint == "placeholder:" + msg.fingerprint
                and d.new_msg_id not in self.known_new_ids
                and self._identity_ok(msg, d)):
            return d
        return None

    def note_adopted(self, dest: DestMessage):
        # Snapshot is deduped by new_msg_id, so dest sits in at most
        # ONE pool (its fingerprint's) and under at most its own
        # marker prefix. Was: rebuild every pool + scan both marker
        # dicts per adoption = O(dest) per file, O(dest^2) per topic.
        pool = self.unclaimed.get(dest.fingerprint)
        if pool:
            if pool[0].new_msg_id == dest.new_msg_id:
                if isinstance(pool, deque):
                    pool.popleft()
                else:
                    pool.pop(0)
            elif isinstance(pool, deque):
                self.unclaimed[dest.fingerprint] = deque(
                    d for d in pool if d.new_msg_id != dest.new_msg_id)
            else:
                pool[:] = [d for d in pool
                           if d.new_msg_id != dest.new_msg_id]
        if dest.new_msg_id not in self.known_new_ids and dest.fingerprint \
                and not dest.fingerprint.startswith("placeholder:"):
            # Adoption moves the copy unclaimed -> claimed so later
            # _excess checks in this run stay exact.
            self.unclaimed_counts[dest.fingerprint] -= 1
            self.claimed_counts[dest.fingerprint] += 1
        self.known_new_ids.add(dest.new_msg_id)
        prefix = dest.marker_key_prefix
        if prefix:
            for marker_pool in (self.by_marker, self.by_marker_placeholder):
                cur = marker_pool.get(prefix)
                if cur is not None and cur.new_msg_id == dest.new_msg_id:
                    marker_pool.pop(prefix, None)

    def note_sent(self, msg: SourceMessage, new_msg_id: int):
        self.dest_counts[msg.fingerprint] += 1
        self.sends_this_run[msg.fingerprint] += 1
        self.known_new_ids.add(new_msg_id)
        # Any send beyond the source-expected count in one run is a loop
        # by construction (legit repeats are counted in expected; each
        # old_msg_id sends at most once). This is also the repeated-text
        # guard: identical text sent more times than it occurs in source.
        if self.sends_this_run[msg.fingerprint] > self.expected[msg.fingerprint]:
            raise LoopAlarm(f"same content sent {self.sends_this_run[msg.fingerprint]}x "
                            f"in one run (expected {self.expected[msg.fingerprint]}): "
                            f"{msg.file_name or msg.caption[:40]!r}; loop-breaker")
        # Slice-scoped: claimed history must not trip this; only
        # unclaimed excess over the full-topic expectation counts.
        self.unclaimed_counts[msg.fingerprint] += 1
        if self._excess(msg.fingerprint) > self.alarm_excess:
            raise LoopAlarm(f"dest excess for {msg.file_name!r}: "
                            f"dest={self.dest_counts[msg.fingerprint]} "
                            f"expected={self.alarm_expected[msg.fingerprint]}")
