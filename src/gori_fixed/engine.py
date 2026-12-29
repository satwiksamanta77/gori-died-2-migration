"""Corrected copy engine core (transport-agnostic, synchronous).

Send protocol per message -- the order is the fix:
  1. begin_intent (ledger row first, fencing checked)
  2. if intent pre-existed / sent_unverified: VERIFY in destination
     (marker, then fingerprint multiset) and adopt; never blind-resend
  3. pre-upload duplicate guard against dest multiset snapshot
  4. heartbeat check immediately before send; lease loss = stop, no send
  5. send with deterministic random_id + idempotency key
       - FloodWait: sleep, does NOT consume an attempt, cursor untouched,
         re-check lease; flood longer than remaining budget => park
       - Ambiguous (timeout): mark sent_unverified, verify-search, adopt if
         found; retry ONLY after a verify that found nothing; if verify
         itself fails, park -- an unverified retry is how doubles are born
       - Definite failure: bot-copy fallback; payload built meta-None-safe
  6. confirm in one transaction (row settle + monotonic cursor)
  7. any unrecoverable failure: park-don't-skip, topic stops head-of-line

Real adapter note (later, approved deploy): Telethon is async; run heartbeat
as a task that cancels the copy loop on failure, and never do blocking sync
HTTP inside the event loop (old api_post blocked heartbeat). This core stays
sync so every bug shape is a deterministic unit test.
"""
from __future__ import annotations

import math
import time
from collections import Counter
from dataclasses import dataclass
from typing import Callable, Optional, Protocol

from .guard import DestGuard
from .guarantees import LoopBreaker, backoff_delay, verify_completeness
from .ledger import Ledger, SETTLED
from .models import (UPLOAD_CEILING_BYTES, AmbiguousSendError, Claim,
                     superseded_key,
                     DefiniteSendError, DestMessage, FloodWaitError,
                     FencingError, HeadOfLineError, LeaseLost, LoopAlarm,
                     PreparedHandleExpiredError,
                     SourceMessage, TopicResult, build_payload,
                     strip_marker, topic_random_id)

# Gemini speed rollout: minimum spacing between SendMedia commits
# when the prefetch pipeline is on. Floods raise the pace above this
# floor via the transport's AIMD controller; it never drops below.
PREFETCH_MIN_SEND_PACE_SECONDS = 3.2
PREFETCH_DEFAULT_DISK_BUDGET_BYTES = 6 * 1024 ** 3


class Transport(Protocol):
    def list_dest(self, dest_topic_id: int) -> list: ...
    def search_dest(self, dest_topic_id: int, fingerprint: str = "",
                    marker_prefix: str = "") -> list: ...
    def send(self, dest_topic_id: int, msg: SourceMessage, caption: str) -> int: ...
    def bot_copy(self, dest_topic_id: int, msg: SourceMessage, caption: str) -> int: ...
    def send_placeholder(self, dest_topic_id: int, msg: SourceMessage, text: str) -> int: ...
    def edit_placeholder(self, dest_topic_id: int, new_msg_id: int, msg: SourceMessage, caption: str) -> int: ...
    def edit_caption(self, dest_topic_id: int, new_msg_id: int, caption: str) -> int: ...
    def find_topics(self, title: str) -> list: ...
    def create_topic(self, title: str, random_id: int) -> int: ...
    def delete_messages(self, dest_topic_id: int, new_msg_ids: list) -> dict: ...
    def get_message(self, new_msg_id: int): ...
    def send_album(self, dest_topic_id: int, msgs: list, captions: list) -> list: ...
    # Optional prefetch split (duck-typed; pipeline stays off when
    # absent): prepare = download + upload-parts ONLY, no message;
    # commit_prepared = the single ordered SendMedia gate;
    # discard_prepared = cleanup, idempotent.
    def prepare(self, dest_topic_id: int, msg: SourceMessage): ...
    def commit_prepared(self, dest_topic_id: int, msg: SourceMessage,
                        caption: str, prepared) -> int: ...
    def discard_prepared(self, prepared) -> None: ...


@dataclass
class EngineConfig:
    lease_seconds: float = 3600.0      # 60 min lease
    budget_seconds: float = 2700.0     # 45 min budget, strictly < lease
    max_attempts: int = 3
    marker_enabled: bool = False       # DEPRECATED/ignored: final captions are exact original or blank, never marker-bearing
    alarm_excess: int = 10
    bot_fallback: bool = True
    loop_threshold: int = 5        # same old_msg_id attempts => breaker
    backoff_base: float = 60.0     # parked-topic retry backoff (jittered)
    backoff_cap: float = 3600.0
    expected_epoch: object = None   # split-brain guard; None = unchecked (tests)
    expected_author_id: object = None  # migration account/bot id (F7);
    # when set + adapter fills DestMessage.author_id, copies by any
    # other author are never adopted (marker is predictable)
    expected_fingerprint_counts: object = None
    max_wave_bytes: int = 0   # 0 = unlimited; stop BEFORE starting a message/album that would exceed it (first unsettled always runs, else HoL deadlock)
    max_album_bytes: int = 0  # 0 = unlimited; album over cap parks whole, never splits (adapter disk precheck is the hard limit)
    placeholder_old_msg_ids: object = None  # operator-approved placeholder for these old_msg_ids ONLY (Lane A 64503: GetFile server hang on every route, diag 2026-12-23); None/empty = none, never a skip
    # B2 slice guarding: full-topic expected fingerprint multiset
    # (ledger.expected_fingerprint_counts) when `messages` is only a
    # slice of the topic. Guard/completeness excess alarms judge
    # against this, not the slice, so settled legit repeats outside
    # the slice never false-alarm. None = messages is the full list.
    prefetch_depth: int = 0   # 0 = OFF (status quo sequential send);
    # >0 = prepare up to N next single files (download + upload
    # parts, NO message) in one background worker while the ordered
    # commit gate sends the current file. Opt-in per wave via
    # GORI_PREFETCH_DEPTH (append workflow sets 2).
    prefetch_disk_budget_bytes: int = PREFETCH_DEFAULT_DISK_BUDGET_BYTES
    max_flood_sleep_seconds: float = 1200.0  # single FloodWait longer than this parks+rotates instead of sleeping the budget away (backfill 5.5h)
    send_pace_seconds: float = 0.0  # min spacing between commits;
    # forced to >= PREFETCH_MIN_SEND_PACE_SECONDS when prefetch on.
    # The transport AIMD controller may raise it after send floods.

    def __post_init__(self):
        for name in ("lease_seconds", "budget_seconds",
                     "backoff_base", "backoff_cap"):
            v = getattr(self, name)
            if (isinstance(v, bool) or not isinstance(v, (int, float))
                    or not math.isfinite(v) or v <= 0):
                raise ValueError(f"{name} must be finite > 0, got {v!r}")
        for name in ("max_attempts", "alarm_excess", "loop_threshold"):
            v = getattr(self, name)
            if isinstance(v, bool) or not isinstance(v, int) or v < 1:
                if name == "alarm_excess" and v == 0:
                    continue
                raise ValueError(f"{name} must be a positive int, got {v!r}")
        for name in ("marker_enabled", "bot_fallback"):
            if not isinstance(getattr(self, name), bool):
                raise ValueError(f"{name} must be bool")
        if self.expected_author_id is not None and (
                isinstance(self.expected_author_id, bool)
                or not isinstance(self.expected_author_id, int)
                or self.expected_author_id <= 0):
            raise ValueError("expected_author_id must be a positive int")
        if self.expected_fingerprint_counts is not None:
            if not isinstance(self.expected_fingerprint_counts, dict):
                raise ValueError(
                    "expected_fingerprint_counts must be a dict or None")
            for fp, n in self.expected_fingerprint_counts.items():
                if not isinstance(fp, str) or isinstance(n, bool) \
                        or not isinstance(n, int) or n < 0:
                    raise ValueError(
                        "expected_fingerprint_counts values must be "
                        ">= 0 ints keyed by fingerprint str")
        for name in ("max_wave_bytes", "max_album_bytes"):
            v = getattr(self, name)
            if isinstance(v, bool) or not isinstance(v, int) or v < 0:
                raise ValueError(f"{name} must be an int >= 0, got {v!r}")
        if self.placeholder_old_msg_ids is not None:
            ids = self.placeholder_old_msg_ids
            if not isinstance(ids, (set, frozenset, tuple, list)) or any(
                    isinstance(i, bool) or not isinstance(i, int) or i <= 0
                    for i in ids):
                raise ValueError(
                    "placeholder_old_msg_ids must be positive ints")
            self.placeholder_old_msg_ids = frozenset(ids)
        if isinstance(self.prefetch_depth, bool) \
                or not isinstance(self.prefetch_depth, int) \
                or not 0 <= self.prefetch_depth <= 4:
            raise ValueError("prefetch_depth must be an int 0..4")
        if isinstance(self.prefetch_disk_budget_bytes, bool) \
                or not isinstance(self.prefetch_disk_budget_bytes, int) \
                or self.prefetch_disk_budget_bytes <= 0:
            raise ValueError(
                "prefetch_disk_budget_bytes must be a positive int")
        if isinstance(self.send_pace_seconds, bool) \
                or not isinstance(self.send_pace_seconds, (int, float)) \
                or not math.isfinite(self.send_pace_seconds) \
                or self.send_pace_seconds < 0:
            raise ValueError("send_pace_seconds must be finite >= 0")
        self.send_pace_seconds = float(self.send_pace_seconds)
        if self.prefetch_depth > 0:
            # Pipeline commits are paced, always: preparing ahead
            # must not turn into burst-sending into a send flood.
            self.send_pace_seconds = max(
                self.send_pace_seconds, PREFETCH_MIN_SEND_PACE_SECONDS)
        if self.budget_seconds >= self.lease_seconds:
            raise ValueError("budget must be < lease (old: 48 > 40)")


class _PrefetchPipeline:
    """Depth-N prepare-ahead for single files, one worker thread.

    Prepare is PRE-COMMIT ONLY (download + Save(Big)FilePart parts;
    no message exists), so it may run before the file's ledger
    intent: a crash leaves orphan parts that expire server-side,
    never a copy. Intent -> guard/verify -> paced commit -> confirm
    still happen in the existing order on the main thread, one
    commit at a time, in old_msg_id order. One worker (not N) keeps
    pooled part-connections (DL 4 / UL 4 inside each prepare) from
    oversubscribing and bounds disk to the budget: scheduled +
    ready bytes never exceed ``budget_bytes``; a file that does not
    fit is simply not prefetched and sends the normal way.
    """

    def __init__(self, transport, dest_topic_id, depth, budget_bytes,
                 max_attempts, placeholder_old_msg_ids):
        from concurrent.futures import ThreadPoolExecutor
        self.transport = transport
        self.dest_topic_id = dest_topic_id
        self.depth = depth
        self.budget_bytes = budget_bytes
        self.max_attempts = max_attempts
        self.placeholder_old_msg_ids = placeholder_old_msg_ids or frozenset()
        self._executor = ThreadPoolExecutor(
            max_workers=1, thread_name_prefix="gori-prefetch")
        self._futures = {}       # old_msg_id -> (msg, future)
        self._reserved = 0       # scheduled+ready bytes (engine side)
        self._closed = False

    def _eligible(self, msg, uploads_map):
        if msg.grouped_id is not None or msg.kind != "media":
            return False
        if msg.media_kind in ("unknown", "missing", "service",
                              "placeholder", "poll", "text"):
            return False
        if not msg.size or msg.size > UPLOAD_CEILING_BYTES:
            return False
        if msg.old_msg_id in self.placeholder_old_msg_ids:
            return False
        row = uploads_map.get(msg.old_msg_id) or {}
        if row.get("status") in SETTLED + ("slot", "slot_reserved"):
            return False   # settled needs no file; slot rows are
            # NEVER prepared/sent by a normal wave (author edits)
        if (row.get("attempts") or 0) >= self.max_attempts:
            return False
        return True

    def schedule_ahead(self, messages, from_index, uploads_map):
        """Prepare the next contiguous eligible singles after
        ``from_index`` until depth/budget. Settled rows are stepped
        over; the first unsettled ineligible row (album/text/park
        shape) stops the scan -- preparing past a head that may park
        only wastes disk/bandwidth."""
        if self._closed:
            return
        j = from_index + 1
        while len(self._futures) < self.depth and j < len(messages):
            msg = messages[j]
            j += 1
            row = uploads_map.get(msg.old_msg_id) or {}
            if row.get("status") in SETTLED:
                continue
            if msg.old_msg_id in self._futures:
                continue
            if not self._eligible(msg, uploads_map):
                break
            if self._reserved + msg.size > self.budget_bytes:
                break   # budget stop: normal send when reached
            future = self._executor.submit(
                self.transport.prepare, self.dest_topic_id, msg)
            self._futures[msg.old_msg_id] = (msg, future)
            self._reserved += msg.size

    def take(self, msg):
        """Prepared handle for msg, or None if not prefetched.
        Blocks only if its prepare is still running (that download/
        upload time is owed either way). Prepare exceptions
        propagate: FloodWait -> engine flood policy; anything else
        -> caller falls back to the normal send path."""
        entry = self._futures.pop(msg.old_msg_id, None)
        if entry is None:
            return None
        _m, future = entry
        self._reserved -= msg.size
        return future.result()

    def drop_before(self, old_msg_id):
        """Discard prepared work for ids the loop has passed
        (adopted/settled without a commit): frees depth + disk."""
        for oid in [o for o in self._futures if o < old_msg_id]:
            msg, future = self._futures.pop(oid)
            self._reserved -= msg.size
            self._discard_future(future)

    def _discard_future(self, future):
        if future.cancel():
            return
        if future.done():
            if future.exception() is None:
                self._discard(future.result())
            return
        # Still preparing: discard on completion (worker thread).
        # The prepare call itself is wave-deadline capped in the
        # adapter, so this cannot run unbounded past the budget.
        def _later(fut):
            if fut.exception() is None:
                self._discard(fut.result())
        future.add_done_callback(_later)

    def _discard(self, prepared):
        if prepared is None:
            return
        try:
            self.transport.discard_prepared(prepared)
        except Exception:
            pass   # cleanup must never mask the wave outcome

    def close(self):
        if self._closed:
            return
        self._closed = True
        futures = [f for _m, f in self._futures.values()]
        self._futures.clear()
        self._reserved = 0
        for future in futures:
            self._discard_future(future)
        self._executor.shutdown(wait=False, cancel_futures=True)


class Engine:
    def __init__(self, ledger: Ledger, transport: Transport,
                 config: EngineConfig = EngineConfig(),
                 sleeper: Callable[[float], None] = time.sleep,
                 clock: Callable[[], float] = time.time):
        self.ledger, self.transport, self.cfg = ledger, transport, config
        self.sleeper, self.clock = sleeper, clock
        self._pipeline = None
        self._last_commit_at = None

    def _pace_gate(self):
        """Single ordered commit gate pacing: at least
        cfg.send_pace_seconds (and the transport AIMD send pace,
        which floods raise) between commit starts. No-op at pace 0
        (prefetch off, status quo)."""
        pace = self.cfg.send_pace_seconds
        current = getattr(self.transport, "current_send_pace", None)
        if callable(current):
            try:
                pace = max(pace, float(current() or 0.0))
            except Exception:
                pass
        if pace <= 0:
            return
        now = self.clock()
        if self._last_commit_at is not None:
            wait = pace - (now - self._last_commit_at)
            if wait > 0:
                self.sleeper(wait)
        self._last_commit_at = self.clock()

    # -- topic creation: intent + verify + conditional save -----------------
    def ensure_dest_topic(self, topic_root: int, title: str,
                          operator_approved_dest_id=None) -> int:
        """Dest topic identity, never title matching (sweep2 F3).

        A sole existing topic with this title is NOT adopted on title
        alone: it may be a renamed/duplicate/wrong course topic, and
        first-writer-wins mapping would lock the error in forever.
        Adoption requires identity proof, one of:
          * random_id echo: transport.find_topic_by_random_id(
            topic_random_id(topic_root)) returns it -- we created it
            before a crash and the deterministic random_id proves it;
          * operator_approved_dest_id == that id (manual mapping
            import, operator verified the topic out of band).
        No existing title match -> create with the deterministic
        random_id (crash retry echoes the same topic). >1 title
        match -> LoopAlarm split. Sole match without proof ->
        LoopAlarm park for manual mapping; nothing is created or
        copied into it."""
        if not isinstance(title, str) or not title:
            raise ValueError("title must be a non-empty str")
        if operator_approved_dest_id is not None and (
                isinstance(operator_approved_dest_id, bool)
                or not isinstance(operator_approved_dest_id, int)
                or operator_approved_dest_id <= 0):
            raise ValueError("operator_approved_dest_id must be a positive int")
        t = self.ledger.topic(topic_root)
        if t is None:
            raise ValueError(f"unknown topic_root={topic_root}; refusing to "
                             "create a dest topic for an unregistered topic")
        if t["dest_topic_id"]:
            return t["dest_topic_id"]
        random_id = topic_random_id(topic_root)
        intent = self.ledger.topic_create_intent(topic_root, title, random_id)
        # Proof 1: random_id echo (our own crash-interrupted create,
        # possibly under the intent's original pre-rename title).
        echo = getattr(self.transport, "find_topic_by_random_id", None)
        dest_id = echo(random_id) if echo is not None else None
        if dest_id is not None and (isinstance(dest_id, bool)
                                    or not isinstance(dest_id, int)
                                    or dest_id <= 0):
            raise LoopAlarm(f"malformed random_id echo {dest_id!r}")
        if dest_id is None:
            titles = [title]
            if intent.get("title") and intent["title"] != title:
                titles.append(intent["title"])
            existing = []
            for cand in titles:
                for x in self.transport.find_topics(cand):
                    if (isinstance(x, bool) or not isinstance(x, int)
                            or x <= 0):
                        raise LoopAlarm(
                            f"malformed dest topic id {x!r} for {cand!r}")
                    if x not in existing:
                        existing.append(x)
            if len(existing) > 1:
                raise LoopAlarm(
                    f"split dest topics {existing} for {title!r}; manual "
                    "merge, do not copy into both")
            if existing:
                if operator_approved_dest_id == existing[0]:
                    dest_id = existing[0]  # proof 2: operator import
                else:
                    raise LoopAlarm(
                        f"sole title match dest_topic_id={existing[0]} for "
                        f"{title!r} adopted WITHOUT identity proof refused; "
                        "park for manual mapping (operator_approved_dest_id) "
                        "or random_id echo -- title is not identity")
            else:
                dest_id = self.transport.create_topic(title, random_id)
                if (isinstance(dest_id, bool)
                        or not isinstance(dest_id, int) or dest_id <= 0):
                    raise LoopAlarm(
                        f"create_topic returned malformed id {dest_id!r}")
        if not self.ledger.set_dest_mapping(topic_root, dest_id, title):
            winner_row = self.ledger.topic(topic_root)
            winner = winner_row["dest_topic_id"] if winner_row else None
            if winner != dest_id:
                raise LoopAlarm(
                    f"duplicate dest topic candidate {dest_id} for {topic_root}; "
                    f"mapping already {winner}; manual merge, do not copy into both")
            return winner
        return dest_id

    # -- exact-caption clean-up -------------------------------------------
    def _clean_caption(self, dest_topic_id, msg, new_msg_id,
                       current_caption):
        """Edit a dest post whose caption is not exactly the original
        (legacy/temporary [gori:v1:...] marker, or markdown-mangled)
        back to exact original / blank. Returns True when the final
        caption is exact (or already was). A transport without
        edit_caption, or a failed edit, returns False: callers park
        rather than ledger a marker-bearing post done, and the row
        stays sent_unverified/intent so the next wave re-verifies
        and retries the clean instead of re-sending (no duplicate).
        Crash between clean edit and ledger confirm is safe: the
        cleaned copy fingerprint-matches and is adopted next wave."""
        exact = msg.exact_caption()
        if current_caption == exact:
            return True
        edit = getattr(self.transport, "edit_caption", None)
        if not callable(edit):
            return False
        try:
            edit(dest_topic_id, new_msg_id, exact)
        except Exception:
            return False
        get = getattr(self.transport, "get_message", None)
        if callable(get):
            try:
                d = get(new_msg_id)
            except Exception:
                return False
            if d is None or d.caption != exact:
                return False
        return True

    # -- verify / adopt --------------------------------------------------------
    def _verify(self, dest_topic_id, msg, known_new_ids, include_placeholder=False) -> Optional[DestMessage]:
        """Search destination before any resend. Marker first (exact), then
        fingerprint copies not already claimed by another ledger row."""
        def identity_ok(h):
            mc = getattr(msg, "content_id", "") or ""
            dc = getattr(h, "content_id", "") or ""
            if mc and dc and mc != dc:
                return False
            if (self.cfg.expected_author_id is not None
                    and h.author_id is not None
                    and h.author_id != self.cfg.expected_author_id):
                return False
            return True
        def search(**kw):
            # FloodWait on verify is not a failure (pilot rerun
            # 51348642736 parked on flood 3s): sleep + retry search,
            # bounded. Never blind-resend on a flood.
            waits = 0
            while True:
                try:
                    return self.transport.search_dest(dest_topic_id, **kw)
                except FloodWaitError as e:
                    waits += 1
                    if waits > 6 or e.seconds > 300:
                        raise
                    # Backoff: search quota needs real recovery,
                    # flood+1s retries re-flooded 11x per wave.
                    self.sleeper(min(120.0, (e.seconds + 1) * waits))
        hits = search(marker_prefix=msg.idempotency_key[:16])
        marker_matches, placeholder_match = [], None
        for h in hits:
            if h.marker_key_prefix != msg.idempotency_key[:16]:
                continue
            if h.dest_topic_id != dest_topic_id:
                continue  # wrong-topic copy never satisfies this topic
            # A placeholder carries the same marker; it must not shadow a
            # real copy (placeholder+real both present shape).
            if h.fingerprint.startswith("placeholder:"):
                if (include_placeholder
                        and h.fingerprint == "placeholder:" + msg.fingerprint
                        and identity_ok(h)):
                    placeholder_match = h
                continue
            # Marker + fingerprint must both match: wrong file carrying
            # the marker (edited/spoofed caption) is not this message.
            if h.fingerprint != msg.fingerprint or not identity_ok(h):
                continue
            if h.new_msg_id in known_new_ids and not include_placeholder:
                continue
            if h.new_msg_id not in {m.new_msg_id for m in marker_matches}:
                marker_matches.append(h)
        if len(marker_matches) > 1:
            return None  # duplicate marker copies: park/alarm, no pick
        if marker_matches:
            found = marker_matches[0]
            # Legacy/temporary marker copy (crash after an old-code
            # send, or before its clean edit): adopt the SAME post
            # after editing its caption exact/blank. Never resend
            # beside it; a failed clean parks via the caller.
            if not self._clean_caption(dest_topic_id, msg,
                                       found.new_msg_id, found.caption):
                raise DefiniteSendError(
                    f"dest copy {found.new_msg_id} carries a legacy "
                    "marker caption and clean edit to exact/blank "
                    "failed; park, never duplicate or ledger marker")
            return found
        if placeholder_match is not None:
            return placeholder_match
        hits = search(fingerprint=msg.fingerprint)
        for h in sorted(hits, key=lambda d: d.new_msg_id):
            if (h.new_msg_id not in known_new_ids
                    and h.dest_topic_id == dest_topic_id
                    and h.fingerprint == msg.fingerprint
                    and identity_ok(h)):
                # Fingerprint strips markers, so this hit may still
                # carry a legacy marker caption: clean before adopt.
                if h.caption != msg.exact_caption() and not \
                        self._clean_caption(dest_topic_id, msg,
                                            h.new_msg_id, h.caption):
                    raise DefiniteSendError(
                        f"dest copy {h.new_msg_id} caption is not "
                        "exact/blank and clean edit failed; park, "
                        "never duplicate or ledger marker")
                return h
        return None

    def _heartbeat_or_stop(self, claim: Claim, topic_row=None):
        """Ownership is READ-checked before every send (stolen/expired
        lease stops copying exactly as before); the lease is only
        WRITE-renewed when less than half of it remains. Was one
        fsync'd write transaction per file. Fencing is still asserted
        inside begin_intent/confirm transactions, so a lease lost
        between check and send cannot ledger a copy."""
        now = self.clock()
        # topic_row: the allowlist read from moments ago in the same
        # iteration; reusing it saves one point read per file. Retry
        # attempts pass None and re-read (lease may have moved).
        t = topic_row if topic_row is not None else self.ledger.topic(
            claim.topic_root)
        if (not t or t["claimed_by"] != claim.worker_id
                or t["fencing_token"] != claim.fencing_token
                or not t["lease_expires_at"] or t["lease_expires_at"] <= now):
            raise LeaseLost(f"lease lost topic={claim.topic_root} token={claim.fencing_token}")
        if t["lease_expires_at"] - now < self.cfg.lease_seconds / 2:
            if not self.ledger.heartbeat(claim, min(self.cfg.lease_seconds, 1800.0), now=now):
                raise LeaseLost(f"lease lost topic={claim.topic_root} token={claim.fencing_token}")

    # -- park / completeness helpers --------------------------------------
    def _park(self, claim, msg, result, reason, alarm=False):
        """Park head-of-line: reason + jittered retry_after persisted,
        cursor held, topic pending. Ledger failure while parking (DB
        down) still parks in the result -- never skip, never send next."""
        attempts = 1
        try:
            row = self.ledger.upload(msg.topic_root, msg.old_msg_id)
            if row:
                attempts = max(1, row["attempts"] + 1)
        except Exception:
            pass
        retry_after = self.clock() + backoff_delay(
            attempts, msg.idempotency_key,
            self.cfg.backoff_base, self.cfg.backoff_cap)
        try:
            self.ledger.park(claim, msg, now=self.clock(), reason=reason,
                             retry_after=retry_after)
        except Exception as e:
            reason = f"{reason} (park persist failed: {type(e).__name__}: {e})"
        result.parked_at, result.reason = msg.old_msg_id, reason
        result.retry_after = retry_after
        if alarm:
            result.alarms.append(reason)
        return result

    def _finish(self, claim, dest_topic_id, messages, result):
        """Attach pending list + completeness verdict to every result.
        Done is only ever the verifier's call (equality + no pending)."""
        try:
            rows = self.ledger.uploads_light(claim.topic_root)  # no captions
            dest = self.transport.list_dest(dest_topic_id)
            rep = verify_completeness(
                claim.topic_root, messages, rows, dest, dest_topic_id,
                expected_counts=self.cfg.expected_fingerprint_counts,
                claimed_new_ids={r["new_msg_id"] for r in rows
                                 if r.get("new_msg_id") is not None})
            # Holes in the registered manifest BEYOND this slice, and an
            # empty slice, can never be 'done' -- the verifier only sees
            # what it was handed.
            manifest_pending = []
            try:
                _t = self.ledger.topic(claim.topic_root)
                manifest_pending = self.ledger.manifest_unsettled(
                    claim.topic_root,
                    after=_t["cursor"] if _t else None)
            except Exception:
                manifest_pending = []
            if manifest_pending or not messages:
                # Pending beyond the slice = NOT DONE, not an alarm:
                # a slice smaller than the topic with work beyond it
                # is the normal append shape (B2). It must never park
                # or alarm the slice that just processed cleanly.
                rep.done = False
                rep.fully_real = False
                beyond = [i for i in manifest_pending
                          if i not in {m.old_msg_id for m in messages}]
                if beyond:
                    result.warnings.append(
                        f"manifest_pending_beyond_slice={len(beyond)} "
                        f"first={beyond[0]}; topic not done, not an alarm")
            result.completeness = rep
            result.pending = sorted(set(rep.pending) | set(rep.missing)
                                    | set(rep.wrong_topic)
                                    | set(manifest_pending))
        except Exception as e:
            result.warnings.append(
                f"completeness unverified ({type(e).__name__}: {e}); "
                "topic NOT done")
            if result.parked_at is None and messages:
                result.pending = [m.old_msg_id for m in messages]
        return result

    def process_many(self, jobs, force_topics=()):
        """Multi-topic scheduler -- the user's smart way: a topic with an
        issue stays pending (reason + retry_after backoff) and OTHER
        topics keep progressing. jobs = [(claim, dest_topic_id, msgs)].
        A parked topic inside its backoff window is not re-attempted
        (no timer re-post loop) unless forced (human fixed it / manual
        resume). One topic's exception -- incl. ledger DB down for its
        intent -- parks that topic only; it never blocks or skips into
        another topic, and nothing is sent for a topic whose intent
        could not be ledgered. Returns {topic_root: TopicResult}."""
        out = {}
        for job in jobs:
            try:
                claim, dest_topic_id, messages = job
                msgs = sorted(messages, key=lambda m: m.old_msg_id)
                topic_key = claim.topic_root
            except Exception as e:
                # One malformed job must not kill the whole scheduler wave
                # (other topics continue). Keyed negative: no topic to park.
                r = TopicResult(topic_root=-len(out) - 1)
                r.parked_at = -1
                r.reason = f"malformed job ({type(e).__name__}: {e}); skipped job only"
                r.alarms.append(r.reason)
                out[r.topic_root] = r
                continue
            if topic_key in out:
                # Same topic twice in one wave: processing both could
                # double-send under two claims; keep first, alarm second.
                out[topic_key].warnings.append(
                    "duplicate job for topic in same wave; second refused")
                continue
            try:
                t = self.ledger.topic(claim.topic_root)
            except Exception as e:
                r = TopicResult(topic_root=claim.topic_root)
                r.parked_at = msgs[0].old_msg_id if msgs else -1
                r.reason = f"ledger unavailable: {type(e).__name__}: {e}; pending"
                r.pending = [m.old_msg_id for m in msgs]
                out[claim.topic_root] = r
                continue
            if (t and t.get("retry_after") and t["retry_after"] > self.clock()
                    and claim.topic_root not in force_topics
                    and t.get("park_old_msg_id") is not None):
                head = None
                try:
                    head = self.ledger.first_unsettled(claim.topic_root)
                except Exception:
                    head = t["park_old_msg_id"]
                if head is not None:
                    r = TopicResult(topic_root=claim.topic_root)
                    r.parked_at = head
                    r.reason = (f"pending (backoff): {t.get('park_reason') or 'parked'}")
                    r.retry_after = t["retry_after"]
                    r.pending = [m.old_msg_id for m in msgs
                                 if m.old_msg_id >= head]
                    out[claim.topic_root] = r
                    continue
            try:
                out[claim.topic_root] = self.process_topic(
                    claim, dest_topic_id, msgs)
            except (LeaseLost, FencingError) as e:
                r = TopicResult(topic_root=claim.topic_root)
                r.parked_at = msgs[0].old_msg_id if msgs else -1
                r.reason = f"{type(e).__name__}: {e}; pending, other topics continue"
                r.pending = [m.old_msg_id for m in msgs]
                out[claim.topic_root] = r
            except Exception as e:  # ledger down etc: park this topic only
                r = TopicResult(topic_root=claim.topic_root)
                r.parked_at = msgs[0].old_msg_id if msgs else -1
                r.reason = (f"{type(e).__name__}: {e}; topic pending, "
                            "nothing skipped, other topics continue")
                r.pending = [m.old_msg_id for m in msgs]
                out[claim.topic_root] = r
        return out

    def _dest_mapping_error(self, claim, dest_topic_id):
        """Caller-supplied dest must BE the mapped dest (sweep2 F3):
        mapping 7 + caller 999 previously sent to 999 and ledgered
        done. Unmapped topic copies nowhere until ensure_dest_topic
        establishes a mapping with identity proof."""
        if (isinstance(dest_topic_id, bool)
                or not isinstance(dest_topic_id, int)
                or dest_topic_id <= 0):
            return f"malformed dest_topic_id {dest_topic_id!r}; refusing"
        t = self.ledger.topic(claim.topic_root)
        if t is None:
            return (f"unknown topic_root={claim.topic_root}; refusing "
                    "to copy without a registered mapping")
        mapped = t["dest_topic_id"]
        if not mapped:
            return ("no dest mapping for topic; refusing to copy into "
                    f"caller-supplied dest {dest_topic_id} -- establish "
                    "mapping via ensure_dest_topic/manual import first")
        if dest_topic_id != mapped:
            return (f"dest mismatch: caller dest_topic_id={dest_topic_id} "
                    f"!= mapped dest {mapped}; refusing, nothing sent")
        return None

    # -- main loop ---------------------------------------------------------------
    def process_topic(self, claim: Claim, dest_topic_id: int,
                      messages: list) -> TopicResult:
        messages = list(messages)  # materialize: generator must not exhaust
        msgs = sorted(messages, key=lambda m: m.old_msg_id)
        uniq, seen = [], set()
        for m in msgs:  # first occurrence wins; key includes topic so a
            # cross-topic duplicate old_msg_id is not hidden by dedupe
            key = (getattr(m, "topic_root", None), m.old_msg_id)
            if key not in seen:
                seen.add(key); uniq.append(m)
        foreign = [m for m in uniq
                   if not isinstance(m, SourceMessage)
                   or m.topic_root != claim.topic_root]
        if foreign:
            result = TopicResult(topic_root=claim.topic_root)
            result.parked_at = foreign[0].old_msg_id
            result.reason = ("cross-topic message in slice (IDOR); "
                             "refusing whole slice, nothing sent")
            result.alarms.append(result.reason)
            result.pending = [m.old_msg_id for m in uniq]
            return self._finish(claim, dest_topic_id, uniq, result)
        dest_error = self._dest_mapping_error(claim, dest_topic_id)
        if dest_error:
            result = TopicResult(topic_root=claim.topic_root)
            result.parked_at = uniq[0].old_msg_id if uniq else -1
            result.reason = dest_error
            result.alarms.append(dest_error)
            result.pending = [m.old_msg_id for m in uniq]
            t = self.ledger.topic(claim.topic_root)
            finish_dest = (t["dest_topic_id"] if t and t["dest_topic_id"]
                           else dest_topic_id
                           if isinstance(dest_topic_id, int)
                           and not isinstance(dest_topic_id, bool)
                           and dest_topic_id > 0 else 1)
            result = self._finish(claim, finish_dest, uniq, result)
            if result.completeness is not None and not (
                    t and t["dest_topic_id"]):
                result.completeness.done = False
                result.completeness.fully_real = False
            result.parked_at = uniq[0].old_msg_id if uniq else -1
            result.reason = dest_error
            if dest_error not in result.alarms:
                result.alarms.append(dest_error)
            return result
        try:
            result = self._process_topic_inner(claim, dest_topic_id, messages)
        except (LeaseLost, FencingError):
            raise
        except Exception as e:
            # Ledger DB down / confirm failure / verify transport failure:
            # park at the earliest unsettled message, send nothing more.
            # A copy that already committed is adopted next wave by
            # verify (intent-first), never re-posted.
            result = TopicResult(topic_root=claim.topic_root)
            head = uniq[0] if uniq else None
            try:
                unsettled = self.ledger.first_unsettled(claim.topic_root)
                for m in uniq:
                    if m.old_msg_id == unsettled:
                        head = m
            except Exception:
                pass
            if head is not None:
                self._park(claim, head, result,
                           f"{type(e).__name__}: {e}; parked, cursor held")
            else:
                result.parked_at = -1
                result.reason = f"{type(e).__name__}: {e}"
        return self._finish(claim, dest_topic_id, uniq, result)

    def _process_topic_inner(self, claim: Claim, dest_topic_id: int,
                      messages: list) -> TopicResult:
        """Pipeline lifecycle wrapper: every return path of the impl
        (park, budget stop, alarm, exception) discards prepared
        work and frees its disk before the wave ends."""
        pipeline = None
        if self.cfg.prefetch_depth > 0 and all(
                callable(getattr(self.transport, name, None))
                for name in ("prepare", "commit_prepared",
                             "discard_prepared")):
            pipeline = _PrefetchPipeline(
                self.transport, dest_topic_id, self.cfg.prefetch_depth,
                self.cfg.prefetch_disk_budget_bytes,
                self.cfg.max_attempts,
                self.cfg.placeholder_old_msg_ids)
        previous, self._pipeline = self._pipeline, pipeline
        try:
            return self._process_topic_inner_impl(
                claim, dest_topic_id, messages)
        finally:
            self._pipeline = previous
            if pipeline is not None:
                pipeline.close()

    def _process_topic_inner_impl(self, claim: Claim, dest_topic_id: int,
                      messages: list) -> TopicResult:
        """messages: full source list for the topic, any order; processed in
        old_msg_id order, head-of-line. Checkpoint resume = settled rows and
        cursor are read from ledger, pending intents reconciled first."""
        result = TopicResult(topic_root=claim.topic_root)
        if self.cfg.expected_epoch is not None:
            self.ledger.assert_epoch(self.cfg.expected_epoch)
        t = self.ledger.topic(claim.topic_root)
        if not t or not t["allowed"]:
            result.parked_at = -1
            result.reason = "not in topic allowlist; refusing"
            return result
        dest_error = self._dest_mapping_error(claim, dest_topic_id)
        if dest_error:
            result.parked_at = -1
            result.reason = dest_error
            result.alarms.append(dest_error)
            return result
        messages = sorted(messages, key=lambda m: m.old_msg_id)
        seen_ids = {}
        for m in messages:
            if m.old_msg_id in seen_ids and seen_ids[m.old_msg_id] != m.fingerprint:
                result.alarms.append(
                    f"duplicate source old_msg_id={m.old_msg_id} with different "
                    "content; refusing to guess which is real")
                result.parked_at = m.old_msg_id
                return result
            seen_ids[m.old_msg_id] = m.fingerprint
        deduped, seen2 = [], set()
        for m in messages:
            key = (m.topic_root, m.old_msg_id)
            if key not in seen2:
                seen2.add(key); deduped.append(m)
        messages = deduped
        # Register the source sequence: from now the ledger itself
        # refuses any settle/cursor that jumps an unsettled earlier id.
        self.ledger.register_manifest(claim, messages, now=self.clock())
        # ONE light read for the whole topic (see guard note below);
        # loaded before the hole check so slot-recovery can tell a
        # created dummy (status='slot' WITH dest id) from a real hole.
        uploads_map = self.ledger.uploads_map(claim.topic_root)
        slot_anchor_max = None
        if messages:
            # Caller handed us a slice with a hole: an unsettled manifest
            # id at/below the slice max that is NOT in the slice (earlier
            # slice, or gap inside the range). Sending the tail would
            # post it before the hole (wrong order + ledger HOL rollback
            # after the send). Park, send none.
            # Slot-recovery exception (claim.slot_recovery, explicit
            # append-wave opt-in validated in ledger.claim): a hole
            # that is a CREATED placeholder dummy already occupies
            # its dest position, so normal pending after the
            # settled+slot prefix sends after it and dest order is
            # preserved while the dummy awaits in-place edit by its
            # author shard. slot_reserved (no dummy yet), a slot row
            # without dest id, or any non-slot hole still parks.
            # Slot rows themselves are never in the slice/send path.
            in_slice = {m.old_msg_id for m in messages}
            holes = [i for i in self.ledger.manifest_unsettled(
                     claim.topic_root, after=t["cursor"])
                     if i <= messages[-1].old_msg_id and i not in in_slice]
            if holes and getattr(claim, "slot_recovery", False):
                def _is_created_dummy(i):
                    row = uploads_map.get(i) or {}
                    return (row.get("status") == "slot"
                            and isinstance(row.get("new_msg_id"), int)
                            and row["new_msg_id"] > 0)
                dummy_holes = [i for i in holes if _is_created_dummy(i)]
                if len(dummy_holes) == len(holes):
                    slot_anchor_max = max(
                        uploads_map[i]["new_msg_id"] for i in dummy_holes)
                    result.warnings.append(
                        f"slot_recovery: sending after created dummies "
                        f"{dummy_holes} (dest anchor "
                        f"{slot_anchor_max}); slot rows stay unsettled "
                        "for author in-place edit, cursor held at "
                        "settled prefix")
                    holes = []
            if holes:
                result.parked_at = holes[0]
                result.reason = (f"head-of-line: old_msg_id={holes[0]} still "
                                 "pending and not in slice; refusing to "
                                 "skip to later messages")
                result.alarms.append(result.reason)
                return result
            slot_in_slice = [m.old_msg_id for m in messages
                             if (uploads_map.get(m.old_msg_id) or {}).get(
                                 "status") in ("slot", "slot_reserved")]
            if slot_in_slice:
                # Never create/send/edit a slot row from a normal
                # wave, recovery or not: only its author shard may
                # edit the dummy in place.
                return self._park(
                    claim, messages[0], result,
                    f"slot row old_msg_id={slot_in_slice[0]} in normal "
                    "slice; refusing to send slot rows in append wave",
                    alarm=True)
        expected = Counter(m.fingerprint for m in messages)
        try:
            snapshot = self.transport.list_dest(dest_topic_id)
        except Exception as e:
            if messages:
                return self._park(claim, messages[0], result,
                                  f"dest snapshot failed ({type(e).__name__}: {e}); "
                                  "parked, no blind upload")
            raise
        # uploads_map (loaded above): the claim holder is the only
        # writer, so mirroring its own confirms into this map and
        # guard.known_new_ids is exact, not a stale cache.
        if slot_anchor_max is not None:
            # The bypass is only sound while the dummies actually
            # occupy their dest positions. A deleted/moved dummy
            # means edit-in-place is impossible and sending past it
            # would misorder: park, send none.
            snap_by_id = {d.new_msg_id: d for d in snapshot}
            missing_anchor = [
                i for i, row in uploads_map.items()
                if row.get("status") == "slot"
                and i <= messages[-1].old_msg_id
                and (row.get("new_msg_id") not in snap_by_id
                     or not snap_by_id[row["new_msg_id"]].fingerprint
                     .startswith("placeholder:"))]
            if missing_anchor:
                return self._park(
                    claim, messages[0], result,
                    f"slot_recovery anchor missing in dest for "
                    f"old_msg_id={sorted(missing_anchor)}; dummy "
                    "deleted/moved, refusing to send past it",
                    alarm=True)
        guard = DestGuard(expected, snapshot,
                          {r["new_msg_id"] for r in uploads_map.values()
                           if r["new_msg_id"] is not None},
                          alarm_excess=self.cfg.alarm_excess,
                          alarm_expected_counts=(
                              self.cfg.expected_fingerprint_counts),
                          expected_name_keys=Counter(
                              superseded_key(m.file_name) for m in messages
                              if m.kind == "media" and m.file_name),
                          expected_author_id=self.cfg.expected_author_id)
        result.warnings.extend(guard.check_snapshot_warnings())
        result.alarms.extend(guard.check_snapshot_alarms())
        if result.alarms:
            # Loop-shaped destination: alarm + park before uploading anything.
            if messages:
                head_msg = messages[0]
                unsettled = self.ledger.first_unsettled(claim.topic_root)
                for m in messages:
                    if m.old_msg_id == unsettled:
                        head_msg = m; break
                try:
                    self.ledger.begin_intent(claim, head_msg, now=self.clock())
                except Exception:
                    pass
                return self._park(claim, head_msg, result,
                                  "loop alarm on snapshot; parked for manual repair")
            result.reason = "loop alarm on snapshot; parked for manual repair"
            return result

        i = 0
        wave_deadline = self.clock() + self.cfg.budget_seconds
        wave_bytes = 0
        wave_started = 0
        while i < len(messages):
            msg = messages[i]
            # Per-message wave budget (Lane C): checked BEFORE intent/send,
            # so a stop burns no attempt and parks nothing; next wave
            # resumes at the same head. A single call already in flight is
            # bounded by the transport deadline (adapter), not here.
            _album_end = i + 1
            if msg.grouped_id is not None:
                while (_album_end < len(messages)
                       and messages[_album_end].grouped_id == msg.grouped_id):
                    _album_end += 1
            _unit = messages[i:_album_end]
            _unit_bytes = sum(max(m.size or 0, 0) for m in _unit)
            _unsettled = [m for m in _unit if not (
                (uploads_map.get(m.old_msg_id) or {}).get("status") in SETTLED)]
            if _unsettled and wave_started:
                if self.clock() >= wave_deadline:
                    result.parked_at = msg.old_msg_id
                    result.budget_stop = True
                    result.reason = ("wave_budget: time budget exhausted; "
                                     "resume next wave at head")
                    return result
                if (self.cfg.max_wave_bytes
                        and wave_bytes + _unit_bytes > self.cfg.max_wave_bytes):
                    result.parked_at = msg.old_msg_id
                    result.budget_stop = True
                    result.reason = (f"wave_budget: byte budget "
                                     f"{self.cfg.max_wave_bytes} would be exceeded "
                                     f"({wave_bytes}+{_unit_bytes}); resume next wave")
                    return result
            if (self.cfg.max_album_bytes and len(_unit) > 1
                    and _unit_bytes > self.cfg.max_album_bytes and _unsettled):
                return self._park(
                    claim, msg, result,
                    f"album_too_large_bytes: {_unit_bytes} > "
                    f"{self.cfg.max_album_bytes}; album parked whole, never split") or result
            if _unsettled:
                wave_started += 1
                wave_bytes += _unit_bytes
            if self._pipeline is not None:
                # Prepare next singles while this unit commits.
                # Scheduling is after the budget checks above, so a
                # budget stop never starts a prepare it then drops.
                self._pipeline.drop_before(msg.old_msg_id)
                self._pipeline.schedule_ahead(
                    messages, _album_end - 1, uploads_map)
            # Album: consecutive same grouped_id = one intent set, one send.
            if msg.grouped_id is not None:
                j = i
                while j < len(messages) and messages[j].grouped_id == msg.grouped_id:
                    j += 1
                if j - i > 1:
                    stop = self._process_album(claim, dest_topic_id,
                                               messages[i:j], guard, result,
                                               uploads_map)
                    if stop:
                        return result
                    i = j
                    continue
            i += 1
            existing = uploads_map.get(msg.old_msg_id)
            # Allowlist re-check gates ACTING (intent/send/park), not
            # skipping settled rows: setallow-off mid-copy still stops
            # the holder before the next send, but a settled-resume
            # wave no longer pays a topic() read per message.
            if not (existing and existing["status"] in SETTLED
                    and msg.kind != "missing"
                    and msg.media_kind != "unknown"):
                t_now = self.ledger.topic(claim.topic_root)
                if not t_now or not t_now["allowed"]:
                    result.parked_at, result.reason = msg.old_msg_id, "topic disallowed mid-copy; stopping"
                    return result
            if msg.kind == "missing" or msg.media_kind == "unknown":
                # Deleted-at-source / unclassifiable must NOT advance
                # cursor as 'skipped' (missing hole). Park for a verdict.
                self.ledger.begin_intent(claim, msg, now=self.clock())
                return self._park(
                    claim, msg, result,
                    "source message missing/unclassifiable; parked, cursor held")
            if existing and existing["status"] in SETTLED:
                if existing["status"] == "dead" and existing["placeholder"]:
                    # Crash/failure after placeholder ledger but before
                    # its caption clean: finish the clean now (same
                    # post, exact/blank), never a second placeholder.
                    ph_id = existing.get("new_msg_id")
                    get = getattr(self.transport, "get_message", None)
                    if ph_id and callable(get):
                        try:
                            d = get(ph_id)
                        except Exception:
                            d = None
                        if d is not None and d.caption != \
                                msg.exact_caption():
                            if not self._clean_caption(
                                    dest_topic_id, msg, ph_id,
                                    d.caption):
                                result.warnings.append(
                                    f"placeholder {ph_id} caption "
                                    "clean still failing; marker may "
                                    "remain until author edit works")
                    # Real copy may have arrived (manual/bot): supersede the
                    # placeholder instead of showing/copying both.
                    found = self._verify(dest_topic_id, msg,
                                         guard.known_new_ids)
                    if found is not None and not found.fingerprint.startswith("placeholder:"):
                        ph = self.ledger.supersede_placeholder(
                            claim, msg, found.new_msg_id, now=self.clock())
                        if ph:
                            result.warnings.append(
                                f"placeholder {ph} superseded by real {found.new_msg_id}; "
                                "delete placeholder via repair")
                            result.adopted += 1
                            guard.known_new_ids.add(found.new_msg_id)
                            uploads_map[msg.old_msg_id] = {
                                **existing, "status": "done",
                                "placeholder": 0,
                                "new_msg_id": found.new_msg_id}
                continue
            # 'intent'/'parked' rows predate this wave's begin_intent:
            # a crash after send but before confirm/attempt-count
            # leaves exactly that shape, so verify+adopt (fingerprint)
            # before any resend. 'pending' is discovery-only, no send
            # can have happened under it.
            intent_preexisted = bool(existing and (
                existing["attempts"] > 0 or existing["status"] in
                ("intent", "sent_unverified", "parked")))
            row = self.ledger.begin_intent(claim, msg, now=self.clock())
            if row["status"] in SETTLED:
                continue

            # Crash-after-send / ambiguous prior attempt: verify, adopt, no resend.
            if intent_preexisted:
                try:
                    found = self._verify(dest_topic_id, msg,
                                         guard.known_new_ids)
                except Exception as e:
                    return self._park(
                        claim, msg, result,
                        f"verify failed ({type(e).__name__}: {e}); parked, "
                        "never blind-retry")
                if found is not None:
                    self.ledger.confirm(claim, msg, found.new_msg_id, now=self.clock())
                    uploads_map[msg.old_msg_id] = {
                        "old_msg_id": msg.old_msg_id, "status": "done",
                        "attempts": existing["attempts"] if existing else 0,
                        "placeholder": 0, "new_msg_id": found.new_msg_id}
                    guard.note_adopted(found)
                    result.adopted += 1
                    result.confirmed += 1
                    continue

            # Pre-upload duplicate guard (orphan copies, loop files).
            adopt = guard.adoptable(msg, intent_preexisted)
            if adopt is not None:
                if not self._clean_caption(dest_topic_id, msg,
                                           adopt.new_msg_id,
                                           adopt.caption):
                    return self._park(
                        claim, msg, result,
                        f"adoptable dest copy {adopt.new_msg_id} "
                        "caption not exact/blank and clean edit "
                        "failed; park, never duplicate", alarm=True)
                self.ledger.confirm(claim, msg, adopt.new_msg_id, now=self.clock())
                uploads_map[msg.old_msg_id] = {
                    "old_msg_id": msg.old_msg_id, "status": "done",
                    "attempts": existing["attempts"] if existing else 0,
                    "placeholder": 0, "new_msg_id": adopt.new_msg_id}
                guard.note_adopted(adopt)
                result.adopted += 1
                result.confirmed += 1
                continue

            ph = guard.adoptable_placeholder(msg)
            if ph is not None:
                self.ledger.confirm(claim, msg, ph.new_msg_id, status="dead",
                                    placeholder=True, now=self.clock())
                uploads_map[msg.old_msg_id] = {
                    "old_msg_id": msg.old_msg_id, "status": "dead",
                    "attempts": existing["attempts"] if existing else 0,
                    "placeholder": 1, "new_msg_id": ph.new_msg_id}
                guard.note_adopted(ph)
                result.adopted += 1
                result.placeholders += 1
                result.warnings.append(
                    f"orphan placeholder {ph.new_msg_id} adopted as "
                    "dead+placeholder; supersede with real copy via repair")
                continue

            # Attempt cap + loop breaker gate the SEND, not adoption:
            # a copy that already landed can still be adopted at cap,
            # but no new send happens past cap whatever the row status
            # (sent_unverified at cap previously re-sent next wave).
            attempts_so_far = existing["attempts"] if existing else 0
            marker_copies = guard.marker_counts.get(
                (msg.idempotency_key[:16], "real"), 0)
            breaker = LoopBreaker(self.cfg.loop_threshold).check(
                msg.old_msg_id, attempts_so_far, marker_copies)
            if breaker and attempts_so_far >= self.cfg.loop_threshold:
                return self._park(claim, msg, result, breaker, alarm=True)
            if attempts_so_far >= self.cfg.max_attempts:
                return self._park(
                    claim, msg, result,
                    f"attempt cap {self.cfg.max_attempts} reached across "
                    "waves; parked for human, timer will not re-send",
                    alarm=True)
            if breaker:
                return self._park(claim, msg, result, breaker, alarm=True)

            # Intent is already ledgered above; only now take the
            # prefetched handle (prepare itself was pre-commit).
            # A prepare flood goes through _send_one's flood policy;
            # any other prepare failure falls back to normal send
            # (which re-derives the real error and parks as today,
            # attempt counted there, never by the prepare).
            prepared, prepare_flood = None, None
            if self._pipeline is not None:
                try:
                    prepared = self._pipeline.take(msg)
                except FloodWaitError as e:
                    prepare_flood = e
                except Exception as e:
                    result.warnings.append(
                        f"prefetch failed old_msg_id={msg.old_msg_id} "
                        f"({type(e).__name__}: {e}); normal send fallback")
            try:
                new_id, status, placeholder = self._send_one(
                    claim, dest_topic_id, msg, guard.known_new_ids,
                    topic_row=t_now, prepared=prepared,
                    prepare_flood=prepare_flood)
            except LeaseLost:
                raise
            except LoopAlarm as e:
                return self._park(claim, msg, result, str(e), alarm=True)
            except Exception as e:  # park-don't-skip: stop at head of line
                return self._park(claim, msg, result,
                                  f"{type(e).__name__}: {e}")

            if isinstance(new_id, bool) or not isinstance(new_id, int) or new_id <= 0:
                # Transport returned a malformed id: a copy may have
                # committed under an unknown id. Park sent-unverified so
                # next wave verifies/adopts instead of blind re-sending.
                self.ledger.mark_sent_unverified(claim, msg, now=self.clock())
                return self._park(
                    claim, msg, result,
                    f"malformed new_msg_id {new_id!r} from transport; park",
                    alarm=True)
            if slot_anchor_max is not None and new_id <= slot_anchor_max:
                # Telegram ids increase, so a recovery send must land
                # after every dummy anchor; anything else means the
                # copy is not where order requires it. Park
                # sent-unverified for repair, never ledger done.
                self.ledger.mark_sent_unverified(claim, msg, now=self.clock())
                return self._park(
                    claim, msg, result,
                    f"slot_recovery order violated: new_msg_id={new_id} "
                    f"<= dummy anchor {slot_anchor_max}; park",
                    alarm=True)
            bad = self._post_send_check(dest_topic_id, msg, new_id, placeholder)
            if bad:
                self.ledger.mark_sent_unverified(claim, msg, now=self.clock())
                return self._park(claim, msg, result, bad, alarm=True)
            if not placeholder:
                try:
                    guard.note_sent(msg, new_id)   # loop-breaker, pre-ledger
                except LoopAlarm as e:
                    self.ledger.mark_sent_unverified(claim, msg, now=self.clock())
                    return self._park(claim, msg, result, str(e), alarm=True)
            self.ledger.confirm(claim, msg, new_id, status=status,
                                placeholder=placeholder, now=self.clock())
            uploads_map[msg.old_msg_id] = {
                "old_msg_id": msg.old_msg_id, "status": status,
                "attempts": existing["attempts"] if existing else 0,
                "placeholder": int(bool(placeholder)),
                "new_msg_id": new_id}
            guard.known_new_ids.add(new_id)
            if placeholder:
                result.placeholders += 1
                # Dummy identity (marker+fp) was temporary only:
                # final placeholder caption is exact original/blank.
                # Ledger is already settled, so a crash/failure here
                # is recovered by the settled dead+placeholder clean
                # on a later wave, never by re-sending.
                get = getattr(self.transport, "get_message", None)
                cur = None
                if callable(get):
                    try:
                        d = get(new_id)
                        cur = d.caption if d is not None else None
                    except Exception:
                        cur = None
                if cur is not None and not self._clean_caption(
                        dest_topic_id, msg, new_id, cur):
                    result.warnings.append(
                        f"placeholder {new_id} caption clean to "
                        "exact/blank failed; recovery clean next wave")
            result.confirmed += 1
        return result

    def _post_send_check(self, dest_topic_id, msg, new_id, placeholder=False):
        """Wrong-topic (landed in General) and truncated uploads must not be
        ledgered done. Returns a park reason or None."""
        get = getattr(self.transport, "get_message", None)
        if get is None:
            return None
        d = get(new_id)
        if d is None:
            return f"post-send verify: new_msg_id={new_id} not found; park"
        if d.dest_topic_id != dest_topic_id:
            return (f"wrong-topic: copy {new_id} landed in topic "
                    f"{d.dest_topic_id}, expected {dest_topic_id}; park for repair")
        if not placeholder and msg.kind == "media" and msg.size and d.size != msg.size:
            return (f"truncated/mismatched upload {new_id}: dest size {d.size} "
                    f"!= source {msg.size}; park, do not ledger done")
        if not placeholder and d.caption != msg.exact_caption():
            # Final caption must be exact original / blank. A marker
            # or markdown-mangled caption is edited clean in place
            # (same post, no duplicate); only an uncleanable caption
            # parks sent-unverified for verify/clean next wave.
            if self._clean_caption(dest_topic_id, msg, new_id,
                                   d.caption):
                return None
            return (f"caption mismatch on copy {new_id}: dest caption "
                    "is not exact original/blank and clean edit "
                    "failed; park, do not ledger done")
        return None

    def _process_album(self, claim, dest_topic_id, album, guard, result,
                       uploads_map=None):
        """Album as one intent set: intents for ALL items first, verify/
        adopt any already-sent items, send the missing as ONE album,
        confirm all in ONE bulk transaction. A crash mid-album therefore
        resumes by adoption, never by splitting/re-posting singles.
        Returns True if the topic must stop (parked)."""
        t_now = self.ledger.topic(claim.topic_root)
        if not t_now or not t_now["allowed"]:
            result.parked_at = album[0].old_msg_id
            result.reason = "topic disallowed mid-copy; stopping"
            return True
        pending = []
        pending_attempts = {}
        for msg in album:
            existing = (uploads_map.get(msg.old_msg_id)
                        if uploads_map is not None else
                        self.ledger.upload(msg.topic_root, msg.old_msg_id))
            if existing and existing["status"] in SETTLED:
                continue
            pre = bool(existing and (existing["attempts"] > 0
                                     or existing["status"] in
                                     ("intent", "sent_unverified",
                                      "parked")))
            self.ledger.begin_intent(claim, msg, now=self.clock())
            found = None
            if pre:
                found = self._verify(dest_topic_id, msg,
                                     guard.known_new_ids)
            if found is None:
                found = guard.adoptable(msg, pre)
            if found is None:
                ph = guard.adoptable_placeholder(msg)
                if ph is not None:
                    self.ledger.confirm(claim, msg, ph.new_msg_id,
                                        status="dead", placeholder=True,
                                        now=self.clock())
                    if uploads_map is not None:
                        uploads_map[msg.old_msg_id] = {
                            "old_msg_id": msg.old_msg_id, "status": "dead",
                            "attempts": existing["attempts"] if existing else 0,
                            "placeholder": 1, "new_msg_id": ph.new_msg_id}
                    guard.note_adopted(ph)
                    result.adopted += 1
                    result.placeholders += 1
                    continue
            if found is not None:
                if not self._clean_caption(dest_topic_id, msg,
                                           found.new_msg_id,
                                           found.caption):
                    return self._park(
                        claim, msg, result,
                        f"adoptable album dest copy {found.new_msg_id} "
                        "caption not exact/blank and clean edit "
                        "failed; park, never duplicate",
                        alarm=True) or True
                self.ledger.confirm(claim, msg, found.new_msg_id, now=self.clock())
                if uploads_map is not None:
                    uploads_map[msg.old_msg_id] = {
                        "old_msg_id": msg.old_msg_id, "status": "done",
                        "attempts": existing["attempts"] if existing else 0,
                        "placeholder": 0, "new_msg_id": found.new_msg_id}
                guard.note_adopted(found)
                result.adopted += 1
                result.confirmed += 1
            else:
                pending.append(msg)
                pending_attempts[msg.old_msg_id] = (
                    existing["attempts"] if existing else 0)
        if not pending:
            return False
        # Album must not bypass single-message policy: missing/unknown
        # parks, service/placeholder/oversize need placeholder/bot route,
        # attempt cap / loop breaker gate the send. Park whole album at
        # its head; nothing sent, tail not skipped.
        for m in pending:
            if (m.kind == "missing" or m.media_kind in
                    ("unknown", "service", "placeholder")
                    or m.size > UPLOAD_CEILING_BYTES):
                return self._park(
                    claim, pending[0], result,
                    f"album item old_msg_id={m.old_msg_id} needs "
                    "single-message route (missing/unknown/service/"
                    "placeholder/oversize); album parked, nothing sent") or True
            if pending_attempts[m.old_msg_id] >= min(
                    self.cfg.max_attempts, self.cfg.loop_threshold):
                return self._park(
                    claim, pending[0], result,
                    f"album item old_msg_id={m.old_msg_id} attempt cap / "
                    "loop breaker reached; parked for human",
                    alarm=True) or True
        captions = [m.exact_caption() for m in pending]
        flood_total, flood_waits = 0.0, 0
        while True:
            self._heartbeat_or_stop(claim)
            try:
                self._pace_gate()
                ids = self.transport.send_album(dest_topic_id, pending, captions)
                break
            except FloodWaitError as e:
                flood_waits += 1
                if (isinstance(e.seconds, bool)
                        or not isinstance(e.seconds, (int, float))
                        or not math.isfinite(e.seconds) or e.seconds < 0
                        or flood_waits > 100):
                    self._park(claim, pending[0], result,
                               f"album flood wait malformed/storm ({e.seconds!r}); park")
                    return True
                if e.seconds > self.cfg.max_flood_sleep_seconds:
                    self._park(claim, pending[0], result,
                               f"album flood wait {e.seconds}s exceeds "
                               "max flood sleep; park and rotate")
                    return True
                flood_total += e.seconds
                if flood_total > self.cfg.budget_seconds:
                    self._park(claim, pending[0], result,
                               "album cumulative flood exceeds budget; park")
                    return True
                self.sleeper(e.seconds)
                continue
            except AmbiguousSendError:
                ids = None
                break
            except LeaseLost:
                raise
            except Exception as e:
                # Definite album failure consumes an attempt per pending
                # item (previously 0 forever: timer re-sent album endlessly).
                for m in pending:
                    try:
                        self.ledger.note_attempt(claim, m, now=self.clock())
                    except Exception:
                        pass
                self._park(claim, pending[0], result,
                           f"album {type(e).__name__}: {e}")
                return True
        if ids is None:  # ambiguous: verify each item, adopt, never resend
            for m in pending:
                self.ledger.mark_sent_unverified(claim, m, now=self.clock())
            ids, claimed = [], set()
            for m in pending:
                try:
                    found = self._verify(
                        dest_topic_id, m,
                        guard.known_new_ids | claimed)
                except Exception as ve:
                    self._park(claim, m, result,
                               f"album ambiguous and verify failed ({ve}); park")
                    return True
                if found is None:
                    self._park(claim, m, result,
                               "album ambiguous, item unverified; park whole album")
                    return True
                claimed.add(found.new_msg_id)
                ids.append(found.new_msg_id)
        # Partial / malformed album return: NEVER zip-truncate and move
        # on (that skips the tail of the album). Adopt the verified
        # prefix in order, park at the first unverified item, stop.
        if (not isinstance(ids, (list, tuple))
                or len(ids) != len(pending) or len(set(ids)) != len(ids)
                or any(type(i) is not int or i <= 0 for i in ids)
                or set(ids) & guard.known_new_ids):
            for m in pending:
                self.ledger.mark_sent_unverified(claim, m, now=self.clock())
            for m in pending:
                found = None
                try:
                    found = self._verify(
                        dest_topic_id, m,
                        guard.known_new_ids)
                except Exception:
                    found = None
                if found is None:
                    self._park(claim, m, result,
                               f"album partial return ({len(ids)}/{len(pending)} "
                               "ids); item unverified, park whole album")
                    return True
                self.ledger.confirm(claim, m, found.new_msg_id, now=self.clock())
                guard.note_adopted(found)
                result.adopted += 1
                result.confirmed += 1
            return False
        for m, nid in zip(pending, ids):
            bad = self._post_send_check(dest_topic_id, m, nid)
            if bad:
                # Mark ALL pending sent-unverified: the good prefix copies
                # already landed; leaving them plain 'intent' risks a
                # blind re-send next wave (duplicate).
                for mm in pending:
                    self.ledger.mark_sent_unverified(claim, mm, now=self.clock())
                self._park(claim, m, result, bad, alarm=True)
                return True
        try:
            for m, nid in zip(pending, ids):
                guard.note_sent(m, nid)  # loop-breaker BEFORE ledgering
        except LoopAlarm as e:
            for mm in pending:
                self.ledger.mark_sent_unverified(claim, mm, now=self.clock())
            self._park(claim, pending[0], result, str(e), alarm=True)
            return True
        self.ledger.bulk_apply(claim, [
            {"msg": m, "new_msg_id": nid, "cursor": m.old_msg_id}
            for m, nid in zip(pending, ids)], now=self.clock())
        if uploads_map is not None:
            for m, nid in zip(pending, ids):
                uploads_map[m.old_msg_id] = {
                    "old_msg_id": m.old_msg_id, "status": "done",
                    "attempts": pending_attempts.get(m.old_msg_id, 0),
                    "placeholder": 0, "new_msg_id": nid}
        result.confirmed += len(pending)
        return False

    def _send_one(self, claim, dest_topic_id, msg, known_new_ids=(),
                  topic_row=None, prepared=None, prepare_flood=None):
        # prepared: prefetched handle (download+parts done, NO
        # message yet). Commit below is the only send; intent was
        # ledgered by the caller before this call. A commit flood
        # keeps the handle for the retry (server rejected, parts
        # unconsumed); ambiguous/definite consumes/discards it and
        # any retry is the normal send path after verify. Handle
        # expiry (definite, pre-commit) reprepares exactly once.
        reprepared = False
        caption = msg.exact_caption()
        oversize = msg.size > UPLOAD_CEILING_BYTES
        # Service events / source placeholders cannot be recreated as
        # themselves: ONE ledgered placeholder, counted by completeness,
        # never silently dropped and never faked as a real copy.
        placeholder_only = msg.media_kind in ("service", "placeholder")
        # Operator-approved placeholder (undownloadable source file):
        # same ledgered dead+placeholder settle, order preserved, bot
        # copy NOT tried (bot is not in the source chat; diag proved
        # the file bytes hang server-side on every route).
        forced_placeholder = bool(
            self.cfg.placeholder_old_msg_ids
            and msg.old_msg_id in self.cfg.placeholder_old_msg_ids)
        attempts = 0
        flood_total = 0.0
        flood_waits = 0
        while attempts < self.cfg.max_attempts:
            self._heartbeat_or_stop(claim, topic_row=topic_row)
            topic_row = None  # retries re-read the lease
            try:
                if prepare_flood is not None:
                    # Prefetch leg flooded (getfile/savepart): same
                    # policy as a send flood -- sleep, no attempt
                    # consumed -- then normal send (prepare again
                    # inside send; parts are idempotent/orphaned).
                    flood, prepare_flood = prepare_flood, None
                    raise flood
                if oversize or placeholder_only or forced_placeholder:
                    # Bot copy has no 2GB ceiling: try it before placeholder
                    # (not for service events -- bot cannot recreate those).
                    if self.cfg.bot_fallback and not placeholder_only \
                            and not forced_placeholder:
                        try:
                            self._pace_gate()
                            return self.transport.bot_copy(dest_topic_id, msg, caption), "done", False
                        except DefiniteSendError:
                            pass
                        except AmbiguousSendError:
                            self.ledger.mark_sent_unverified(claim, msg, now=self.clock())
                            found = self._verify(dest_topic_id, msg,
                                                 known_new_ids)
                            if found is not None:
                                return found.new_msg_id, "done", False
                            raise DefiniteSendError("oversize bot copy ambiguous, unverified; park")
                    text = (f"[placeholder] {msg.media_kind or 'file'} "
                            f"{msg.file_name} ({msg.size} bytes) "
                            f"{'service event; cannot be recreated' if placeholder_only else 'source file undownloadable (GetFile server hang, diag 2026-12-23); placeholder preserves order, edit/replace with real file when available' if forced_placeholder else 'exceeds upload ceiling; manual upload needed'}. "
                            f"{msg.caption} {msg.marker}")
                    if len(text) > 4096:  # truncate body, never the marker
                        suffix = " " + msg.marker
                        text = text[:4096 - len(suffix)].rstrip() + suffix
                    try:
                        self._pace_gate()
                        return self.transport.send_placeholder(dest_topic_id, msg, text), "dead", True
                    except AmbiguousSendError:
                        # Placeholder may exist: verify by marker, never post
                        # a second placeholder beside it.
                        self.ledger.mark_sent_unverified(claim, msg, now=self.clock())
                        found = self._verify(dest_topic_id, msg,
                                             known_new_ids,
                                             include_placeholder=True)
                        if found is not None:
                            return found.new_msg_id, "dead", True
                        raise DefiniteSendError("placeholder ambiguous, unverified; park")
                self._pace_gate()
                if prepared is not None:
                    try:
                        return (self.transport.commit_prepared(
                            dest_topic_id, msg, caption, prepared),
                            "done", False)
                    except PreparedHandleExpiredError:
                        # Definite pre-commit: no message exists.
                        # Discard + reprepare ONCE, commit that;
                        # a second expiry falls to definite/bot
                        # handling below (never a reprepare loop).
                        if reprepared:
                            raise
                        reprepared = True
                        try:
                            self.transport.discard_prepared(prepared)
                        except Exception:
                            pass
                        prepared = None
                        prepared = self.transport.prepare(
                            dest_topic_id, msg)
                        self._pace_gate()
                        return (self.transport.commit_prepared(
                            dest_topic_id, msg, caption, prepared),
                            "done", False)
                return self.transport.send(dest_topic_id, msg, caption), "done", False
            except FloodWaitError as e:
                # FloodWait is not a failure: no attempt consumed, no cursor
                # movement (old bug advanced cursor past never-copied msgs).
                flood_waits += 1
                if (isinstance(e.seconds, bool)
                        or not isinstance(e.seconds, (int, float))
                        or not math.isfinite(e.seconds) or e.seconds < 0):
                    raise DefiniteSendError(
                        f"malformed flood wait {e.seconds!r}; park")
                if flood_waits > 100:
                    # Zero/short flood storm: cumulative seconds never
                    # exceed budget and attempts never consume -- without
                    # an iteration cap this loops forever inside the claim.
                    raise DefiniteSendError("flood storm (>100 waits); park")
                if e.seconds > self.cfg.max_flood_sleep_seconds:
                    raise DefiniteSendError(
                        f"flood wait {e.seconds}s exceeds max flood "
                        "sleep; park and rotate topic")
                flood_total += e.seconds
                if flood_total > self.cfg.budget_seconds:
                    # Repeated floods must not loop forever inside one claim
                    # (attempts never consumed) while the lease burns.
                    raise DefiniteSendError(
                        f"cumulative flood {flood_total}s exceeds budget; park")
                self.sleeper(e.seconds)
                continue
            except AmbiguousSendError:
                attempts += 1
                prepared = None  # may have committed; handle spent
                self.ledger.mark_sent_unverified(claim, msg, now=self.clock())
                try:
                    found = self._verify(dest_topic_id, msg,
                                         known_new_ids)
                except Exception as ve:
                    raise DefiniteSendError(
                        f"ambiguous send and verify failed ({ve}); park, never blind-retry")
                if found is not None:
                    return found.new_msg_id, "done", False
                # Verified absent: retry with SAME idempotency key/random_id.
                continue
            except DefiniteSendError as e:
                attempts += 1
                prepared = None  # adapter discarded it; retry is
                # the normal send path, never the same handle
                self.ledger.note_attempt(claim, msg, now=self.clock())
                if self.cfg.bot_fallback and not oversize and not placeholder_only:
                    try:
                        self._pace_gate()
                        new_id = self.transport.bot_copy(dest_topic_id, msg, caption)
                    except DefiniteSendError as bot_exc:
                        # Both routes definite-failed: consume the attempt
                        # and park (caller), cursor held, never skip.
                        # Preserve BOTH errors: bot "message to copy not
                        # found" (bot not in source) must not mask the
                        # primary download/send failure (pilot rerun).
                        self.ledger.note_attempt(claim, msg, now=self.clock())
                        raise DefiniteSendError(
                            f"primary failed: {e}; "
                            f"bot fallback failed: {bot_exc}",
                            meta=e.meta if isinstance(e.meta, dict)
                            else {"phase": "send"}) from None
                    except AmbiguousSendError:
                        self.ledger.mark_sent_unverified(claim, msg, now=self.clock())
                        try:
                            found = self._verify(dest_topic_id, msg,
                                                 known_new_ids)
                        except Exception as ve:
                            raise DefiniteSendError(
                                f"bot copy ambiguous and verify failed ({ve}); park")
                        if found is not None:
                            return found.new_msg_id, "done", False
                        raise DefiniteSendError("bot copy ambiguous, verify found nothing; park")
                    # Regression: e.meta may be None here. Payload must build.
                    payload = build_payload(msg, e.meta, new_id)
                    assert payload["new_msg_id"] == new_id
                    return new_id, "done", False
                if attempts >= self.cfg.max_attempts:
                    raise
        raise DefiniteSendError(f"max attempts {self.cfg.max_attempts} exhausted")
