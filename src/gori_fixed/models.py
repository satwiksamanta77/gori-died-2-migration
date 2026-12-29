"""Core value objects. Fresh code; no Telegram library dependency here.

Identity is (topic_root, old_msg_id). Content fingerprint is secondary and
deliberately EXCLUDES duration/kind: the deep scan found 11,480 matched
pairs where a source video landed as a document with duration lost
(dst duration present on only 100/38,507). A fingerprint containing
duration can never match those copies, so verify/adopt fails and the file
is re-uploaded every wave -- a loop generator. Duration is instead carried
as a send attribute so the adapter re-attaches it (video, not document).
"""
from __future__ import annotations

import hashlib
import re
import unicodedata
from dataclasses import dataclass, field
from functools import cached_property
from typing import Optional

UPLOAD_CEILING_BYTES = 2_097_152_000 - 4 * 1024 * 1024
CAPTION_LIMIT = 1024
TEXT_LIMIT = 4096
_KINDS = ("media", "text", "missing")


INT64_MAX = (1 << 63) - 1
FILE_NAME_MAX = 255
CAPTION_MAX = 16384
_MIME_RE = re.compile(
    r"^[A-Za-z0-9!#$&^_.+\-]+/[A-Za-z0-9!#$&^_.+\-]+"
    r"(\s*;\s*[A-Za-z0-9!#$&^_.+\-]+=[A-Za-z0-9!#$&^_.+\-]+)*$")


def _h(*parts: object) -> str:
    # Length-prefixed parts (sweep2 F7): a bare separator join let
    # ("a<US>b","c") and ("a","b<US>c") hash identically. Each part is
    # framed as <byte-length>:<bytes> so boundaries are unambiguous.
    # MIGRATION IMPACT: this changes every fingerprint/idempotency
    # key/marker/topic random_id vs the pre-sweep2 formula. Safe only
    # because the fixed system has never deployed/copied: source and
    # dest fingerprints are both computed by this code. After the
    # first real copy this formula is FROZEN -- changing it would
    # orphan ledger rows + dest markers and re-upload everything.
    # surrogatepass: a lone surrogate in a caption/name must hash
    # deterministically, not crash the fingerprint (crash = park loop).
    h = hashlib.sha256()
    for part in parts:
        b = str(part).encode("utf-8", "surrogatepass")
        h.update(str(len(b)).encode("ascii")); h.update(b":"); h.update(b)
    return h.hexdigest()


def topic_random_id(topic_root: int) -> int:
    """Deterministic createForumTopic random_id for a source topic.
    Adapter contract: creating with the same random_id must return
    the SAME dest topic (random_id echo = identity proof, F3)."""
    _check_id("topic_root", topic_root)
    return int(_h("topic", topic_root)[:15], 16) & INT64_MAX or 1


def sanitize_file_name(name) -> str:
    """Basename-only, control-free file name (sweep2 F12). Telegram
    file names are attacker/course-author controlled: a traversal
    name (../../x, C:\\x, NUL/CRLF) must never reach a filesystem,
    a Content-Disposition header, or a shell. Applied at Source/
    Dest construction so fingerprints see the same sanitised name
    on both sides."""
    if name is None:
        name = ""
    if not isinstance(name, str):
        raise ValueError(f"file_name must be str, got {type(name).__name__}")
    name = unicodedata.normalize("NFC", name)
    name = name.replace("\\", "/").rsplit("/", 1)[-1]
    name = "".join(c for c in name if ord(c) >= 0x20 and ord(c) != 0x7F)
    name = name.strip().strip(".").strip()
    if len(name) > FILE_NAME_MAX:
        raise ValueError(f"file_name exceeds {FILE_NAME_MAX} chars")
    return name


def _check_caption(caption):
    if not isinstance(caption, str):
        raise ValueError("caption must be str")
    if len(caption) > CAPTION_MAX:
        raise ValueError(f"caption exceeds {CAPTION_MAX} chars")
    if "\x00" in caption:
        raise ValueError("caption contains NUL")


def _check_mime(mime):
    if not isinstance(mime, str):
        raise ValueError("mime must be str")
    if mime and (len(mime) > 128 or not _MIME_RE.match(mime)):
        raise ValueError(f"mime not a plain type/subtype: {mime!r}")


def _check_content_id(name, v):
    if not isinstance(v, str) or len(v) > 256 or any(
            ord(c) < 0x20 or ord(c) == 0x7F for c in v):
        raise ValueError(f"{name} must be a short control-free str")


# Precompiled: fingerprint/superseded paths run these per file per wave;
# re.sub() pattern-cache lookups were ~10% of guard init at 38k dest rows.
_RE_NAME_SEP = re.compile(r"[_\s]+")
_RE_VIVID = re.compile(r"\bvivid\b")
_RE_SPACE_DOT = re.compile(r"\s+([.])")
_RE_SPACES = re.compile(r"\s+")
_RE_MARKER = re.compile(r"\s*\[gori:v1:[0-9a-fA-F]+\]\s*")


def normalize_name(name: str) -> str:
    """STRICT adoption-equality name (sweep2 F7): NFC + casefold +
    whitespace collapse only. Underscores are PRESERVED: "a_b.mp4"
    and "a b.mp4" are different files and must not fingerprint
    alike (the old [_\\s]+ collapse made them collide, so a wrong
    copy could be adopted). The loose underscore/space folding
    lives in superseded_key(), for alarms only, never adoption."""
    if name is None:
        name = ""
    if not isinstance(name, str):
        raise ValueError(f"file_name must be str, got {type(name).__name__}")
    return _RE_SPACES.sub(
        " ", unicodedata.normalize("NFC", name).casefold()).strip()


def _loose_name(name: str) -> str:
    if name is None:
        name = ""
    if not isinstance(name, str):
        raise ValueError(f"file_name must be str, got {type(name).__name__}")
    return _RE_NAME_SEP.sub(
        " ", unicodedata.normalize("NFC", name).casefold()).strip()


def superseded_key(name: str) -> str:
    """Name key ignoring the 'vivid' tag: same key + different fingerprint
    = superseded earlier encode in dest, not a match for the source file."""
    n = _loose_name(name)  # loose: alarm key only (F7)
    if "vivid" not in n:
        # Fast path (exact): normalize already collapsed separators to
        # single spaces and stripped; only " ." -> "." can remain.
        return _RE_SPACE_DOT.sub(r"\1", n) if " ." in n else n
    n = _RE_VIVID.sub(" ", n)
    return _RE_SPACE_DOT.sub(r"\1", _RE_SPACES.sub(" ", n)).strip()


def strip_marker(caption: str) -> str:
    if caption is None:
        caption = ""
    if not isinstance(caption, str):
        raise ValueError(f"caption must be str, got {type(caption).__name__}")
    caption = unicodedata.normalize("NFC", caption)
    if "[gori:v1:" not in caption:
        return caption.strip()
    return _RE_MARKER.sub("\n", caption).strip()


def fingerprint_for(file_name, size, caption, kind="media", media_kind="") -> str:
    """Computable identically from source AND dest rows: marker stripped,
    name normalized, duration excluded (see header). Fine kind enters
    only as its fingerprint GROUP (guarantees.fp_group): video==document
    (duration-lost copies must match), but sticker!=photo, voice!=audio
    etc. (wrong-kind copy must never satisfy a source message).
    media_kind="" (legacy rows) groups as "file". NOTE (F7): the
    length-prefixed hash + strict name changed every fingerprint vs
    pre-sweep2; safe pre-deploy only, frozen after first copy."""
    if isinstance(size, bool) or not isinstance(size, int) or size < 0:
        raise ValueError(f"size must be a non-negative int, got {size!r}")
    if kind == "text" or media_kind == "text":
        return _h("text", strip_marker(caption))
    from .guarantees import fp_group
    group = fp_group(media_kind)
    if group == "file":
        return _h("media", normalize_name(file_name), size,
                  _h(strip_marker(caption)))
    return _h(group, normalize_name(file_name), size,
              _h(strip_marker(caption)))


def _check_id(name, v):
    if isinstance(v, bool) or not isinstance(v, int) or v <= 0 or v > INT64_MAX:
        raise ValueError(f"{name} must be a positive int64, got {v!r}")


@dataclass(frozen=True)
class SourceMessage:
    topic_root: int
    old_msg_id: int
    kind: str = "media"
    file_name: str = ""
    size: int = 0
    duration: int = 0
    caption: str = ""
    grouped_id: Optional[int] = None
    width: int = 0
    height: int = 0
    mime: str = ""
    supports_streaming: bool = True
    # Fine kind: photo/video/document/audio/voice/sticker/animation/
    # poll/service/text/placeholder/unknown (guarantees.classify_message).
    # "" = legacy/unspecified file. Coarse `kind` stays media/text/missing.
    media_kind: str = ""
    # Telegram file_unique_id / document id when the adapter has it
    # (sweep2 F7): content-derived identity. Adoption requires it to
    # match when BOTH sides carry one; absent on either side falls
    # back to fingerprint (legacy copies), never the reverse.
    content_id: str = ""

    def __post_init__(self):
        _check_id("topic_root", self.topic_root)
        _check_id("old_msg_id", self.old_msg_id)
        if self.kind not in _KINDS:
            raise ValueError(f"kind must be one of {_KINDS}, got {self.kind!r}")
        for f in ("size", "duration", "width", "height"):
            v = getattr(self, f)
            if (isinstance(v, bool) or not isinstance(v, int) or v < 0
                    or v > INT64_MAX):
                raise ValueError(f"{f} must be a non-negative int64, got {v!r}")
        _check_caption(self.caption)
        if not isinstance(self.file_name, str):
            raise ValueError("file_name must be str")
        object.__setattr__(self, "file_name",
                           sanitize_file_name(self.file_name))
        _check_mime(self.mime)
        _check_content_id("content_id", self.content_id)
        if not isinstance(self.supports_streaming, bool):
            raise ValueError("supports_streaming must be bool")
        if self.grouped_id is not None:
            _check_id("grouped_id", self.grouped_id)
        from .guarantees import MEDIA_KINDS
        if self.media_kind not in MEDIA_KINDS + ("",):
            raise ValueError(f"media_kind must be one of {MEDIA_KINDS}, "
                             f"got {self.media_kind!r}")

    @cached_property
    def fingerprint(self) -> str:
        return fingerprint_for(self.file_name, self.size, self.caption,
                               self.kind, self.media_kind)

    @cached_property
    def idempotency_key(self) -> str:
        return _h("gori:v1", self.topic_root, self.old_msg_id)

    @property
    def random_id(self) -> int:
        return int(self.idempotency_key[:15], 16) & ((1 << 63) - 1) or 1

    @property
    def marker(self) -> str:
        # Predictable by design (deterministic ids): a SEARCH AID,
        # never authenticity proof (sweep2 F7). Adoption additionally
        # requires fingerprint equality + content_id/author checks.
        return f"[gori:v1:{self.idempotency_key[:16]}]"

    def exact_caption(self) -> str:
        """Final dest caption: EXACTLY the original source caption,
        blank when the source had none. No visible marker is ever
        appended (user requirement 2026-12-28: marker-only captions
        on captionless files, and marker suffixes on captioned ones,
        are both wrong). Identity/adoption is fingerprint-based
        (name+size+caption+kind-group) plus ledger intent state;
        legacy marker copies are recognised on verify and edited
        clean before they are ledgered done. A source caption that
        itself carries this message's legacy marker (re-copy of an
        already-migrated post) has that token removed so the final
        post never shows it. Truncation only above the Telegram
        limit (media 1024 / text 4096), which a real source caption
        cannot exceed."""
        limit = TEXT_LIMIT if self.kind == "text" else CAPTION_LIMIT
        caption = self.caption
        if self.marker in caption:
            caption = caption.replace("\n" + self.marker, "")
            caption = caption.replace(self.marker, "")
            caption = caption.rstrip("\n")
        return caption[:limit]

    def caption_with_marker(self, enabled: bool = False) -> str:
        """Deprecated alias: markers are no longer appended to final
        captions regardless of `enabled`; returns exact_caption()."""
        return self.exact_caption()

    def send_attributes(self) -> dict:
        """Adapter MUST re-attach these; dropping duration/width/height/mime
        is how videos landed as documents with duration lost."""
        return {"duration": self.duration, "width": self.width,
                "height": self.height, "mime": self.mime,
                "supports_streaming": self.supports_streaming,
                "media_kind": self.media_kind,
                "grouped_id": self.grouped_id, "random_id": self.random_id,
                "idempotency_key": self.idempotency_key}


@dataclass(frozen=True)
class DestMessage:
    new_msg_id: int
    dest_topic_id: int
    fingerprint: str = ""
    caption: str = ""
    file_name: str = ""
    size: int = 0
    duration: int = 0
    kind: str = "media"
    grouped_id: Optional[int] = None
    content_id: str = ""      # file_unique_id/document id (F7)
    author_id: Optional[int] = None  # poster id; marker != auth (F7)

    def __post_init__(self):
        # A malformed dest row (id 0/negative, caption None, negative size)
        # must fail closed at construction, not crash the guard/verifier
        # mid-wave or be adopted as a real copy.
        _check_id("new_msg_id", self.new_msg_id)
        _check_id("dest_topic_id", self.dest_topic_id)
        from .guarantees import MEDIA_KINDS
        if self.kind not in _KINDS + MEDIA_KINDS:
            raise ValueError(f"kind not recognised: {self.kind!r}")
        if not isinstance(self.fingerprint, str) or len(self.fingerprint) > 128:
            raise ValueError("fingerprint must be a short str")
        _check_caption(self.caption)
        if not isinstance(self.file_name, str):
            raise ValueError("file_name must be str")
        object.__setattr__(self, "file_name",
                           sanitize_file_name(self.file_name))
        _check_content_id("content_id", self.content_id)
        if self.author_id is not None:
            _check_id("author_id", self.author_id)
        for f in ("size", "duration"):
            v = getattr(self, f)
            if (isinstance(v, bool) or not isinstance(v, int) or v < 0
                    or v > INT64_MAX):
                raise ValueError(f"{f} must be a non-negative int64, got {v!r}")
        if self.grouped_id is not None:
            _check_id("grouped_id", self.grouped_id)

    @cached_property
    def marker_key_prefix(self) -> Optional[str]:
        if "[gori:v1:" in self.caption:
            return self.caption.split("[gori:v1:", 1)[1].split("]", 1)[0]
        return None


@dataclass(frozen=True)
class Claim:
    topic_root: int
    worker_id: str
    fencing_token: int
    lease_expires_at: float
    # Explicit slot-recovery append wave (see ledger.claim): the
    # claim holder may settle normal pending rows AFTER created
    # placeholder dummies (status='slot' WITH dest id) while those
    # slot rows stay unsettled for in-place edit by their author
    # shards. Default False = normal wave refuses slot topics.
    # Only ledger.claim(slot_recovery=True) may set this, after
    # validating the settled+slot prefix shape; never set it by
    # hand to bypass the gate.
    slot_recovery: bool = False


@dataclass(frozen=True)
class SlotClaim:
    """Per-(batch, shard) fencing claim for placeholder-slot work.
    Distinct from the per-topic Claim: 5 shards edit one topic's
    slot range concurrently, each fenced to its own assigned rows,
    while the topic claim stays free (normal waves refuse the topic
    while slot rows exist)."""
    batch_id: str
    topic_root: int
    shard: int
    worker_id: str
    fencing_token: int
    lease_expires_at: float


@dataclass
class TopicResult:
    topic_root: int
    confirmed: int = 0
    adopted: int = 0
    placeholders: int = 0
    parked_at: Optional[int] = None
    reason: str = ""
    retry_after: Optional[float] = None   # scheduler backoff gate
    pending: list = field(default_factory=list)  # unsettled old_msg_ids
    completeness: object = None           # guarantees.CompletenessReport
    alarms: list = field(default_factory=list)
    budget_stop: bool = False  # wave time/byte budget hit; resume next wave, not a park/alarm
    warnings: list = field(default_factory=list)


class FencingError(RuntimeError):
    pass


class LeaseLost(RuntimeError):
    pass


class LoopAlarm(RuntimeError):
    pass


class HeadOfLineError(RuntimeError):
    """Settling/cursor would jump past an unsettled earlier manifest
    message. Raised inside the ledger transaction; nothing applies."""


class AmbiguousSendError(RuntimeError):
    """Timeout after send may have committed. Verify before any retry."""


class DefiniteSendError(RuntimeError):
    def __init__(self, message="definite send failure", meta=None):
        super().__init__(message)
        self.meta = meta


class PreparedHandleExpiredError(DefiniteSendError):
    """A prefetched upload handle (InputFileBig parts) was rejected
    or aged out BEFORE any message committed. Definite by
    construction: the engine may reprepare once (fresh download +
    parts upload) and commit that, with no duplicate risk -- the
    expired handle created no message. Never raise this for an
    outcome that might have committed; that stays Ambiguous."""


class FloodWaitError(RuntimeError):
    def __init__(self, seconds: float):
        super().__init__(f"flood wait {seconds}s")
        self.seconds = seconds


def build_payload(msg, meta, new_msg_id, status="done") -> dict:
    """meta=None/non-dict must not crash (old: bot rescue ok, **meta raised
    before ledgering, next wave re-copied). Duration/grouped_id come from
    the source message, surviving absent meta."""
    payload = {"topic_root": msg.topic_root, "old_msg_id": msg.old_msg_id,
               "idempotency_key": msg.idempotency_key,
               "fingerprint": msg.fingerprint, "status": status,
               "new_msg_id": new_msg_id, "file_name": msg.file_name,
               "size": msg.size, "caption": msg.caption,
               "duration": msg.duration, "grouped_id": msg.grouped_id,
               "media_kind": getattr(msg, "media_kind", "")}
    if isinstance(meta, dict):
        # Malformed meta values must not overwrite good source attributes
        # (negative/string duration or dimensions poison the ledger row).
        if isinstance(meta.get("mime"), str) and meta["mime"]:
            try:
                _check_mime(meta["mime"])
                payload["mime"] = meta["mime"]
            except ValueError:
                pass  # CRLF/garbage mime never reaches the ledger
        for k in ("width", "height", "duration"):
            v = meta.get(k)
            if (isinstance(v, int) and not isinstance(v, bool)
                    and 0 < v <= INT64_MAX):
                payload[k] = v
    return payload
