"""Placeholder-slot multi-shard append (DEFAULT OFF, opt-in only).

Idea: reserve a strict prefix batch of pending messages, pre-create
dummy DOCUMENT placeholders in destination order, then let N shard
accounts edit their own placeholders in parallel with the real files.
Destination order is fixed by the dummy positions; edits never move
a message, so out-of-order completion cannot break order.

Hard Telegram constraints this design is built around (official
MTProto docs, messages.editMessage):
  * MESSAGE_AUTHOR_REQUIRED -- only the author can edit a message in
    a supergroup/forum. The 5 shard sessions are 5 distinct
    accounts, so a placeholder MUST be created by the same shard
    that will edit it. One coordinator creating all dummies and 5
    shards editing them cannot work. Creation is therefore
    round-robin: slot i is assigned shard i % shard_count, and
    creation is turn-gated in ledger order (slot k may be created
    only after k-1 is ledgered), while edits run in parallel.
  * MESSAGE_EDIT_TIME_EXPIRED -- edits die ~48h after creation in
    groups. Pre-creating placeholders for the whole pending tail
    (hundreds of files, days of edits) would strand expired
    dummies. Batches are small (pilot 10, then 25/50), sized so
    the slowest shard finishes well inside the window, and the
    engine refuses to START an edit after `edit_start_deadline_s`
    (default 36h) so an upload cannot straddle expiry.

Ledger states (uploads.status): pending -> slot_reserved (assigned,
no dummy yet, intent-first) -> slot (dummy ledgered, new_msg_id =
dummy id, placeholder=1, kind='placeholder', hidden from site) ->
done (edited + verified, same new_msg_id, placeholder=0). Slot
rows are UNSETTLED: cursor/head-of-line do not jump them, normal
append waves refuse the topic while slot rows exist, and settling
one slot out of order is allowed only through settle_slot_done,
which recomputes the cursor as the settled manifest prefix.

Ambiguity is asymmetric and favourable: an ambiguous dummy CREATE
is verify/adopt-or-park (never a blind second dummy, which would
duplicate the slot); an ambiguous EDIT is verify-then-retry on the
SAME message id, which can never duplicate a message.

Flood discipline (live pilot10 shards 2/3, old 64547/64548: >100
waits editing/verifying while 8/10 settled): verify NEVER searches
when the dest id is known -- pre/post/ambiguous edit verify and
known-id create verify are direct get_message(new_msg_id) only.
search_dest (server marker search, empty -> 200-message topic list
fallback) runs only when no dest id exists yet (pre-create adopt
check / ambiguous create). ALL flood in one create/edit -- verify
reads, search, send/edit -- shares ONE cumulative budget: at most
flood_max_waits waits (default 10, was 100), verify-bucket sleeps
capped at verify_flood_cap_s, total capped at flood_cap_s, sleep is
seconds+1 (exact-seconds sleep wakes inside the flood window and
re-floods instantly, as reserve/engine-verify already knew), and
exhaustion parks WITHOUT consuming an attempt: resume re-verifies
direct-by-id first, so a landed edit adopts and an unlanded one
retries the same id. Unbounded verify flood previously escaped
work_shard entirely (only Definite/LeaseLost caught), crashing the
shard job into a resume that re-searched/re-verified into the same
flood; each edit flood retry also re-downloads + re-uploads the
whole file in the adapter, so storming is self-inflicting.

Slot-recovery append bypass (explicit, gate default OFF): when the
only unsettled prefix rows are CREATED dummies (status='slot' WITH
dest id, e.g. 64547/64548 -> dummies 122686/122687, cursor 64546,
next settled dest 122688), a normal append wave may send pending
head 64550+ AFTER those dummies -- dest order is preserved because
the dummies already occupy their positions and Telegram ids only
increase -- while the slot rows stay unsettled for in-place edit.
ledger.claim(slot_recovery=True) validates the exact shape
(slot_recovery_refusal below); engine + bulk_apply then allow ONLY
created-dummy holes, cursor stays at the settled prefix, and a
normal wave NEVER creates/sends/edits a slot row. Gate:
GORI_SLOT_RECOVERY_BYPASS stays 0 until the operator audit is done.
Recovery of the dummies themselves is case 2: ONE edit at a time,
by the author shard only (64547 shard2 / 64548 shard3), no parallel
edits, after flood cooldown, direct-by-id verify before/after;
only then does the cursor advance over the settled prefix.

Albums (grouped_id), text, poll, service, photo/sticker/voice,
missing/unknown and oversize messages are ineligible: a single
dummy cannot be edited into an album member or a photo. A batch
stops at the first ineligible message (strict prefix, never skip).
"""
from __future__ import annotations

import math
import re
import time
from dataclasses import dataclass, field

from .models import (CAPTION_LIMIT, UPLOAD_CEILING_BYTES,
                     AmbiguousSendError, DefiniteSendError,
                     FloodWaitError, LeaseLost, normalize_name,
                     strip_marker)

SLOT_ELIGIBLE_MEDIA_KINDS = ("video", "document", "audio",
                             "animation", "")
_BATCH_ID_RE = re.compile(r"^[A-Za-z0-9][A-Za-z0-9_-]{0,63}$")


def valid_batch_id(batch_id) -> bool:
    return isinstance(batch_id, str) and bool(_BATCH_ID_RE.match(batch_id))


def slot_ineligible_reason(msg) -> str:
    """'' if msg may occupy a slot, else the refusal reason."""
    if getattr(msg, "kind", None) != "media":
        return f"kind={getattr(msg, 'kind', None)!r} is not media"
    if getattr(msg, "grouped_id", None) is not None:
        return "album member (grouped_id): dummy cannot become album"
    mk = getattr(msg, "media_kind", "") or ""
    if mk not in SLOT_ELIGIBLE_MEDIA_KINDS:
        return f"media_kind={mk!r} cannot replace a document dummy"
    if not msg.size or msg.size <= 0:
        return "size unknown/zero: edit verify would be blind"
    if msg.size > UPLOAD_CEILING_BYTES:
        return "oversize: exceeds upload ceiling, bot/manual route"
    return ""


def slot_recovery_refusal(slot_rows, cursor, prefix_holes,
                          pending_head, live_slot_lease):
    """'' if a slot-recovery append claim may proceed, else reason.

    slot_rows: [{old_msg_id,status,new_msg_id}] for every
    slot/slot_reserved row in the topic, old-id order.
    prefix_holes: manifest ids <= max slot id that are neither
    settled nor created dummies. pending_head: first normal pending
    old_msg_id (intent/parked/pending/failed/sent_unverified) or
    None. live_slot_lease: a slot shard claim is unexpired.

    All must hold: at least one slot row; EVERY slot row is a
    created dummy (status='slot', dest id > 0) -- a slot_reserved
    row has no dest position yet, sending past it would misorder;
    dummy dest ids strictly increase with old id; cursor is still
    before the first dummy (settled prefix intact); no non-dummy
    hole inside the prefix; normal pending starts strictly after
    the last dummy; no slot edit wave is concurrently leased."""
    rows = list(slot_rows or [])
    if not rows:
        return "no slot rows: normal claim, no bypass needed"
    for r in rows:
        if r.get("status") != "slot":
            return (f"old_msg_id={r.get('old_msg_id')} status="
                    f"{r.get('status')!r} has no dummy yet; "
                    "sending past it would break dest order")
        nid = r.get("new_msg_id")
        if isinstance(nid, bool) or not isinstance(nid, int) or nid <= 0:
            return (f"slot old_msg_id={r.get('old_msg_id')} has no "
                    "dest dummy id; refusing bypass")
    dest_ids = [r["new_msg_id"] for r in rows]
    if dest_ids != sorted(dest_ids) or len(set(dest_ids)) != len(dest_ids):
        return f"dummy dest ids {dest_ids} not strictly increasing"
    first_slot = min(r["old_msg_id"] for r in rows)
    last_slot = max(r["old_msg_id"] for r in rows)
    if cursor is not None and int(cursor) >= first_slot:
        return (f"cursor {cursor} already at/past first slot "
                f"{first_slot}; settled-prefix invariant broken, audit")
    if prefix_holes:
        return (f"non-dummy unsettled prefix holes "
                f"{list(prefix_holes)[:5]} at/below last slot "
                f"{last_slot}; pending does not start after a "
                "settled+slot prefix")
    if pending_head is not None and int(pending_head) <= last_slot:
        return (f"normal pending head {pending_head} is not after "
                f"last slot {last_slot}; refusing bypass")
    if live_slot_lease:
        return ("slot shard lease live: append wave must not race "
                "an in-flight slot edit wave")
    return ""


def placeholder_text(msg) -> str:
    """Dummy caption, <= CAPTION_LIMIT (media caption limit; the old
    4096 cap risked MEDIA_CAPTION_TOO_LONG). Must start with
    '[placeholder]' and carry marker + fp token: message_to_dest
    derives fingerprint 'placeholder:<fp>' from exactly that shape,
    which is how verify/adopt tells dummy from real copy."""
    suffix = f"\n{msg.marker} [gori:fp:{msg.fingerprint}]"
    head = f"[placeholder] {msg.media_kind or 'file'} {msg.file_name} " \
           f"({msg.size} bytes) slot reserved; real file replaces " \
           f"this dummy in place."
    room = CAPTION_LIMIT - len(suffix)
    return head[:max(0, room)].rstrip() + suffix


def verify_placeholder(dest, msg, dest_topic_id) -> str:
    """'' if dest is exactly this msg's dummy, else reason."""
    if dest is None:
        return "placeholder not found in dest"
    if dest.dest_topic_id != dest_topic_id:
        return (f"placeholder {dest.new_msg_id} in topic "
                f"{dest.dest_topic_id}, expected {dest_topic_id}")
    if dest.fingerprint != "placeholder:" + msg.fingerprint:
        return (f"message {dest.new_msg_id} is not this slot's dummy "
                f"(fingerprint {dest.fingerprint!r})")
    if dest.marker_key_prefix != msg.idempotency_key[:16]:
        return f"placeholder {dest.new_msg_id} marker mismatch"
    return ""


def verify_edited(dest, msg, dest_topic_id) -> str:
    """'' if dest is exactly the real copy of msg, else reason.
    Size + fingerprint (name/size/caption/kind-group) + EXACT
    caption (original or blank, never a visible marker) +
    duration: fingerprint deliberately excludes duration, so a
    duration-lost document edit must be caught here, not ledgered."""
    if dest is None:
        return "edited message not found in dest"
    if dest.dest_topic_id != dest_topic_id:
        return (f"edited {dest.new_msg_id} in topic "
                f"{dest.dest_topic_id}, expected {dest_topic_id}")
    if dest.fingerprint.startswith("placeholder:"):
        return "still the placeholder dummy (edit did not land)"
    if dest.fingerprint != msg.fingerprint:
        return (f"edited fingerprint mismatch for {dest.new_msg_id} "
                f"(wrong file/caption/name/size/kind)")
    if msg.size and dest.size != msg.size:
        return (f"edited size {dest.size} != source {msg.size} "
                f"(truncated/mismatched upload)")
    if dest.caption != msg.exact_caption():
        return (f"edited {dest.new_msg_id} caption is not exact "
                "original/blank (marker or mangled caption)")
    if normalize_name(dest.file_name) != normalize_name(msg.file_name):
        return f"edited file_name {dest.file_name!r} != source"
    if msg.duration and not dest.duration:
        return ("edited copy lost duration (landed as plain "
                "document); park, do not ledger done")
    return ""


class FloodParkError(DefiniteSendError):
    """Flood budget exhausted: park for resume. Distinct so callers
    never count it as a definite attempt (3 storms must not kill a
    slot whose dummy/edit is perfectly healthy)."""


@dataclass
class SlotConfig:
    shard_count: int = 5
    max_attempts: int = 3          # definite edit/create failures
    edit_start_deadline_s: float = 36 * 3600.0   # refuse edit start
    edit_hard_deadline_s: float = 48 * 3600.0    # Telegram expiry
    flood_cap_s: float = 2700.0    # cumulative flood per message
    flood_max_waits: int = 10      # waits per create/edit, ALL phases
    verify_flood_cap_s: float = 300.0  # verify/search bucket cap
    poll_s: float = 5.0            # creation-turn / barrier polling
    marker_enabled: bool = False  # DEPRECATED/ignored: exact/blank final captions

    def __post_init__(self):
        if isinstance(self.shard_count, bool) or not (
                1 <= self.shard_count <= 8):
            raise ValueError("shard_count must be 1..8")
        if isinstance(self.max_attempts, bool) or self.max_attempts < 1:
            raise ValueError("max_attempts must be >= 1")
        if isinstance(self.flood_max_waits, bool) or not isinstance(
                self.flood_max_waits, int) \
                or not (1 <= self.flood_max_waits <= 100):
            raise ValueError("flood_max_waits must be int 1..100")
        for name in ("edit_start_deadline_s", "edit_hard_deadline_s",
                     "flood_cap_s", "verify_flood_cap_s", "poll_s"):
            v = getattr(self, name)
            if isinstance(v, bool) or not isinstance(v, (int, float)) \
                    or not math.isfinite(v) or v <= 0:
                raise ValueError(f"{name} must be finite > 0")
        if self.edit_start_deadline_s >= self.edit_hard_deadline_s:
            raise ValueError("edit start deadline must precede hard "
                             "expiry (upload must not straddle it)")


@dataclass
class SlotResult:
    batch_id: str = ""
    shard: int = -1
    created: int = 0
    edited: int = 0
    adopted: int = 0
    parked_at: object = None
    reason: str = ""
    budget_stop: bool = False
    alarms: list = field(default_factory=list)
    warnings: list = field(default_factory=list)


class SlotEngine:
    """One shard's slot work. Ledger + transport are injected; the
    ledger enforces fencing/turn/order, this class owns Telegram
    outcome policy (flood/ambiguous/definite) exactly like Engine."""

    def __init__(self, ledger, transport, config=None,
                 sleeper=time.sleep, clock=time.time):
        self.ledger, self.transport = ledger, transport
        self.cfg = config or SlotConfig()
        self.sleeper, self.clock = sleeper, clock

    # -- helpers ------------------------------------------------------
    @staticmethod
    def _flood_state():
        return {"waits": 0, "total_s": 0.0, "verify_s": 0.0}

    def _flood_gate(self, exc, state, deadline, bucket, what):
        """Sleep out one FloodWait inside the shared per-slot budget,
        or raise FloodParkError (no sleep) when malformed / storm /
        over the total or verify cap / past deadline. Sleep is
        seconds+1: exact-seconds wakes inside the flood window and
        re-floods at once (the >100-wait storm shape). Flood never
        consumes an attempt and never moves a cursor."""
        seconds = exc.seconds
        if isinstance(seconds, bool) or not isinstance(
                seconds, (int, float)) \
                or not math.isfinite(seconds) or seconds < 0:
            raise FloodParkError(
                f"malformed flood wait {seconds!r} during {what}; park")
        sleep_s = float(seconds) + 1.0
        if state["waits"] + 1 > self.cfg.flood_max_waits:
            raise FloodParkError(
                f"flood storm during {what} "
                f"(>{self.cfg.flood_max_waits} waits, "
                f"{state['total_s']:.0f}s slept); park for resume, "
                "verify direct-by-id before any retry")
        if state["total_s"] + sleep_s > self.cfg.flood_cap_s:
            raise FloodParkError(
                f"cumulative flood {state['total_s'] + sleep_s:.0f}s "
                f"would exceed cap {self.cfg.flood_cap_s:.0f}s "
                f"during {what}; park for resume")
        if bucket == "verify" and state["verify_s"] + sleep_s \
                > self.cfg.verify_flood_cap_s:
            raise FloodParkError(
                f"verify flood {state['verify_s'] + sleep_s:.0f}s "
                f"would exceed cap {self.cfg.verify_flood_cap_s:.0f}s "
                f"during {what}; park for resume (direct get_message "
                "by dest id, never a search loop)")
        if deadline is not None and self.clock() + sleep_s > deadline:
            raise FloodParkError(
                f"flood wait during {what} would exceed deadline; "
                "park for resume")
        state["waits"] += 1
        state["total_s"] += sleep_s
        if bucket == "verify":
            state["verify_s"] += sleep_s
        self.sleeper(sleep_s)

    def _bounded_read(self, call, state, deadline, what):
        """One read-only verify call, sleeping out FloodWaits inside
        the shared budget. Non-flood errors propagate to the caller."""
        while True:
            try:
                return call()
            except FloodWaitError as e:
                self._flood_gate(e, state, deadline, "verify", what)

    def _get_direct(self, new_msg_id, state, deadline, what):
        """Direct get_messages by known dest id -- the ONLY verify
        read once an id exists. Never search_dest/list fallback."""
        return self._bounded_read(
            lambda: self.transport.get_message(new_msg_id),
            state, deadline, what)

    def _search_placeholder(self, dest_topic_id, msg, state, deadline):
        # Search ONLY because no dest id is known yet (adopt check).
        hits = self._bounded_read(
            lambda: self.transport.search_dest(
                dest_topic_id, marker_prefix=msg.idempotency_key[:16]),
            state, deadline, "placeholder search")
        dummies = [h for h in hits
                   if h.fingerprint == "placeholder:" + msg.fingerprint
                   and h.dest_topic_id == dest_topic_id]
        reals = [h for h in hits
                 if h.fingerprint == msg.fingerprint
                 and h.dest_topic_id == dest_topic_id]
        return dummies, reals

    # -- creation -------------------------------------------------------
    def create_slot(self, slot_claim, dest_topic_id, msg, deadline=None):
        """Create (or adopt) this shard's dummy for msg. Returns the
        dummy new_msg_id. Raises DefiniteSendError to park; the
        caller must not create later slots past a parked create
        (creation order is destination order)."""
        row = self.ledger.begin_slot_create(
            slot_claim, msg, now=self.clock())
        state = self._flood_state()   # one budget: verify+search+send
        known_id = row.get("new_msg_id")
        if known_id:
            # Dest id known (created, or confirm crashed after the
            # id was ledgered): direct get_message by id ONLY.
            # Searching here was the flood loop -- marker search +
            # 200-message list fallback on every resume, for a
            # message whose id we already hold.
            if row["status"] == "done":
                return known_id
            dest = self._get_direct(known_id, state, deadline,
                                    "known-id placeholder verify")
            if row["status"] not in ("slot", "slot_reserved"):
                raise DefiniteSendError(
                    f"known dest id {known_id} with status "
                    f"{row['status']!r}; park for repair, never "
                    "search/create beside it")
            if dest is not None and not verify_edited(
                    dest, msg, dest_topic_id):
                # Edit already landed; ledger the slot so edit_slot
                # adopts it direct-by-id. Never dummy beside it.
                self.ledger.confirm_slot_created(
                    slot_claim, msg, known_id, now=self.clock())
                return known_id
            bad = verify_placeholder(dest, msg, dest_topic_id)
            if bad:
                raise DefiniteSendError(
                    f"known-id placeholder verify: {bad}; park, "
                    "never search/create a second dummy beside a "
                    "known dest id")
            if row["status"] != "slot":
                self.ledger.confirm_slot_created(
                    slot_claim, msg, known_id, now=self.clock())
            return known_id
        # No dest id yet. Prior ambiguous create may have landed:
        # bounded marker search to adopt, never post a second dummy
        # beside it. Flood here parks (FloodParkError), it does not
        # crash the shard into a re-search resume loop.
        try:
            dummies, reals = self._search_placeholder(
                dest_topic_id, msg, state, deadline)
        except FloodParkError:
            raise
        except Exception as e:
            raise DefiniteSendError(
                f"placeholder verify search failed ({type(e).__name__}: "
                f"{e}); park, never blind-create") from None
        if reals:
            raise DefiniteSendError(
                "real copy already in dest for reserved slot; park "
                "for adopt/repair, do not dummy beside it")
        if len(dummies) > 1:
            raise DefiniteSendError(
                f"{len(dummies)} placeholder dummies for one slot; "
                "loop alarm, park for repair")
        if dummies:
            bad = verify_placeholder(dummies[0], msg, dest_topic_id)
            if bad:
                raise DefiniteSendError(bad)
            self.ledger.confirm_slot_created(
                slot_claim, msg, dummies[0].new_msg_id, now=self.clock())
            return dummies[0].new_msg_id
        text = placeholder_text(msg)
        while True:
            self.ledger.heartbeat_slot(
                slot_claim, self.cfg.flood_cap_s + 3600.0,
                now=self.clock())
            try:
                new_id = self.transport.send_placeholder(
                    dest_topic_id, msg, text)
                break
            except FloodWaitError as e:
                self._flood_gate(e, state, deadline, "send",
                                 "placeholder create")
                continue
            except AmbiguousSendError:
                # Dummy may exist, id unknown: bounded search/adopt;
                # if it finds nothing the outcome is still unproven
                # (indexing lag), so park instead of a second dummy.
                try:
                    dummies, _ = self._search_placeholder(
                        dest_topic_id, msg, state, deadline)
                except FloodParkError:
                    raise
                except Exception as ve:
                    raise DefiniteSendError(
                        f"placeholder create ambiguous and verify "
                        f"failed ({ve}); park") from None
                if len(dummies) == 1:
                    new_id = dummies[0].new_msg_id
                    break
                raise DefiniteSendError(
                    "placeholder create ambiguous, unverified; park "
                    "(no blind second dummy)") from None
            except DefiniteSendError:
                self.ledger.note_slot_attempt(
                    slot_claim, msg, now=self.clock())
                raise
        if isinstance(new_id, bool) or not isinstance(new_id, int) \
                or new_id <= 0:
            raise DefiniteSendError(
                f"malformed placeholder id {new_id!r}; park")
        dest = self._get_direct(new_id, state, deadline,
                                "post-create verify")
        bad = verify_placeholder(dest, msg, dest_topic_id)
        if bad:
            # Dummy landed somewhere/wrong shape: ledger it anyway
            # if it is in the right topic (edit can fix caption),
            # else park without ledgering a wrong-topic id as slot.
            if dest is None or dest.dest_topic_id != dest_topic_id:
                raise DefiniteSendError(
                    f"post-create verify: {bad}; park")
        self.ledger.confirm_slot_created(
            slot_claim, msg, new_id, now=self.clock())
        return new_id

    # -- edit -----------------------------------------------------------
    def edit_slot(self, slot_claim, dest_topic_id, msg, row,
                  deadline=None):
        """Edit this shard's dummy into the real file and settle
        done. Returns 'edited' or 'adopted'. Raises
        DefiniteSendError to park this slot (other slots of this
        shard may continue: order is already fixed by dummies)."""
        new_id = row.get("new_msg_id")
        if not new_id:
            raise DefiniteSendError("slot row has no dummy id; park")
        created_at = row.get("slot_created_at")
        if created_at:
            age = self.clock() - float(created_at)
            if age > self.cfg.edit_start_deadline_s:
                raise DefiniteSendError(
                    f"slot age {age:.0f}s past edit-start deadline "
                    f"{self.cfg.edit_start_deadline_s:.0f}s (Telegram "
                    "edit expiry ~48h); park for rollback decision, "
                    "do not start an upload that may straddle expiry")
        # One flood budget for pre-verify + edit + post-verify, and
        # every verify is direct get_message(new_id): no search.
        state = self._flood_state()
        dest = self._get_direct(new_id, state, deadline,
                                "pre-edit verify")
        if dest is not None and not verify_edited(dest, msg,
                                                  dest_topic_id):
            # Crash/ambiguous edit already landed: adopt, no re-edit.
            self.ledger.settle_slot_done(
                slot_claim, msg, new_id, now=self.clock())
            return "adopted"
        if (dest is not None
                and dest.fingerprint == msg.fingerprint
                and dest.caption != msg.exact_caption()
                and strip_marker(dest.caption)
                == strip_marker(msg.exact_caption())):
            # Edit landed under old marker-caption code, crash before
            # ledger: clean the SAME post to exact/blank and adopt.
            # Never re-edit media or post a second copy.
            edit = getattr(self.transport, "edit_caption", None)
            if callable(edit):
                try:
                    edit(dest_topic_id, new_id, msg.exact_caption())
                except Exception:
                    edit = None
            if edit is not None:
                dest = self._get_direct(new_id, state, deadline,
                                        "post-clean verify")
                if dest is not None and not verify_edited(
                        dest, msg, dest_topic_id):
                    self.ledger.settle_slot_done(
                        slot_claim, msg, new_id, now=self.clock())
                    return "adopted"
            raise DefiniteSendError(
                "pre-edit verify: edited copy carries marker caption "
                "and clean edit failed; park, never duplicate")
        bad = verify_placeholder(dest, msg, dest_topic_id)
        if bad:
            raise DefiniteSendError(f"pre-edit verify: {bad}; park")
        attempts = int(row.get("attempts") or 0)
        if attempts >= self.cfg.max_attempts:
            raise DefiniteSendError(
                f"slot attempt cap {self.cfg.max_attempts} reached; "
                "parked for human")
        caption = msg.exact_caption()
        tries = 0
        while True:
            tries += 1
            self.ledger.heartbeat_slot(
                slot_claim, self.cfg.flood_cap_s + 3600.0,
                now=self.clock())
            try:
                self.transport.edit_placeholder(
                    dest_topic_id, new_id, msg, caption)
            except FloodWaitError as e:
                # Bounded: storm parks for resume instead of
                # re-downloading + re-uploading the whole file on
                # every wait (adapter edit retry shape).
                self._flood_gate(e, state, deadline, "edit",
                                 "placeholder edit")
                continue
            except AmbiguousSendError:
                # Same message id: verify, then retry is safe (edit
                # cannot duplicate a message). Still-dummy = edit
                # did not land; real = adopt; anything else parks.
                dest = self._get_direct(new_id, state, deadline,
                                        "ambiguous-edit verify")
                if dest is not None and not verify_edited(
                        dest, msg, dest_topic_id):
                    self.ledger.settle_slot_done(
                        slot_claim, msg, new_id, now=self.clock())
                    return "adopted"
                if verify_placeholder(dest, msg, dest_topic_id):
                    raise DefiniteSendError(
                        "edit ambiguous and dest is neither dummy "
                        "nor verified real copy; park") from None
                if tries >= self.cfg.max_attempts:
                    raise DefiniteSendError(
                        "edit ambiguous repeatedly, still dummy; "
                        "park for resume") from None
                continue
            except DefiniteSendError as e:
                # Author-required / edit-expired / media-invalid:
                # definite, consumes an attempt, parks. Retrying a
                # wrong-author edit can never succeed.
                self.ledger.note_slot_attempt(
                    slot_claim, msg, now=self.clock())
                raise
            break
        dest = self._get_direct(new_id, state, deadline,
                                "post-edit verify")
        bad = verify_edited(dest, msg, dest_topic_id)
        if bad:
            if not verify_placeholder(dest, msg, dest_topic_id):
                raise DefiniteSendError(
                    "edit returned ok but dest still dummy; park "
                    "for resume (no blind re-edit loop)")
            raise DefiniteSendError(
                f"post-edit verify: {bad}; park, do not ledger done")
        self.ledger.settle_slot_done(
            slot_claim, msg, new_id, now=self.clock())
        return "edited"

    # -- one shard's whole batch -----------------------------------------
    def work_shard(self, slot_claim, dest_topic_id, msgs_by_id,
                   deadline=None):
        """Create this shard's dummies in turn order, barrier until
        every slot in the batch is created, then edit own slots in
        source order. A parked create stops creation (order); a
        parked edit does not stop other edits (order already fixed)
        but is reported. Budget stop is clean resume, not a park."""
        result = SlotResult(batch_id=slot_claim.batch_id,
                            shard=slot_claim.shard)
        while True:
            rows = self.ledger.slot_rows(slot_claim.batch_id)
            own = [r for r in rows
                   if r.get("slot_shard") == slot_claim.shard]
            pending_create = [r for r in own
                              if r["status"] == "slot_reserved"]
            if not pending_create:
                break
            if deadline is not None and self.clock() >= deadline:
                result.budget_stop = True
                result.reason = "wave budget during slot creation"
                return result
            nxt = pending_create[0]
            earlier = [r for r in rows
                       if r["old_msg_id"] < nxt["old_msg_id"]
                       and r["status"] == "slot_reserved"]
            if earlier:
                if any(r.get("park_reason") for r in earlier):
                    result.parked_at = earlier[0]["old_msg_id"]
                    result.reason = ("earlier slot create parked; "
                                     "creation order held, aborting "
                                     "this shard's wait")
                    return result
                # Another shard's turn. Poll; its create is a tiny
                # dummy send, so this wait is seconds, not minutes.
                self.sleeper(self.cfg.poll_s)
                continue
            msg = msgs_by_id.get(nxt["old_msg_id"])
            if msg is None:
                result.parked_at = nxt["old_msg_id"]
                result.reason = "source message not fetched for slot"
                return result
            try:
                self.create_slot(slot_claim, dest_topic_id, msg,
                                 deadline=deadline)
                result.created += 1
            except (DefiniteSendError, LeaseLost) as e:
                result.parked_at = nxt["old_msg_id"]
                result.reason = f"{type(e).__name__}: {e}"
                self._park_quiet(slot_claim, msg, result.reason)
                return result
        # Barrier: edits may start before other shards finish
        # creating (dummy order is already fixed for created slots),
        # but waiting for the full batch proves the whole range is
        # order-locked before real bytes land, and surfaces a stuck
        # creator while rollback is still cheap. Bounded by deadline.
        while True:
            rows = self.ledger.slot_rows(slot_claim.batch_id)
            if all(r["status"] in ("slot", "done") for r in rows):
                break
            stuck = [r for r in rows
                     if r["status"] == "slot_reserved"
                     and r.get("park_reason")]
            if stuck:
                result.parked_at = stuck[0]["old_msg_id"]
                result.reason = ("slot creation parked in another "
                                 "shard; barrier abort, rollback or "
                                 "resume creator first")
                return result
            if deadline is not None and self.clock() >= deadline:
                result.budget_stop = True
                result.reason = "wave budget at creation barrier"
                return result
            self.sleeper(self.cfg.poll_s)
        for row in [r for r in rows
                    if r.get("slot_shard") == slot_claim.shard
                    and r["status"] == "slot"]:
            if deadline is not None and self.clock() >= deadline:
                result.budget_stop = True
                result.reason = "wave budget during slot edits"
                return result
            msg = msgs_by_id.get(row["old_msg_id"])
            if msg is None:
                result.parked_at = row["old_msg_id"]
                result.reason = "source message not fetched for slot"
                continue
            try:
                outcome = self.edit_slot(
                    slot_claim, dest_topic_id, msg, row,
                    deadline=deadline)
                if outcome == "adopted":
                    result.adopted += 1
                else:
                    result.edited += 1
            except (DefiniteSendError, LeaseLost) as e:
                if result.parked_at is None:
                    result.parked_at = row["old_msg_id"]
                    result.reason = f"{type(e).__name__}: {e}"
                self._park_quiet(slot_claim, msg, str(e))
        self.ledger.complete_slot_batch(slot_claim.batch_id,
                                        now=self.clock())
        return result

    def _park_quiet(self, slot_claim, msg, reason):
        try:
            self.ledger.park_slot(slot_claim, msg, reason=reason,
                                  now=self.clock())
        except Exception:
            pass  # fencing loss already reported via result
