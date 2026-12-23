"""Telethon transport adapter for the fixed Gori died copy engine.

Local/deploy layer only. This module imports cleanly WITHOUT telethon
installed: telethon is imported lazily inside ``from_env`` / ``connect``
and inside the few raw-request branches. Tests inject a fake async client.

Contract with ``gori_fixed.engine.Transport`` (sync): every method here is
synchronous; the async Telethon client is bridged through one dedicated
event-loop thread (``asyncio.run_coroutine_threadsafe``).

Safety rules baked in (see PRE-ENABLE report blockers + MTProto lesson):
  * Intent/verify/adopt policy lives in the engine; this adapter only
    reports outcomes honestly:
      - FloodWait            -> FloodWaitError(seconds)   (no attempt used)
      - timeout/connection/unknown AFTER a send started
                             -> AmbiguousSendError (engine verifies/adopts;
                                never blind-retry from here)
      - provably-not-committed failure (download phase, size mismatch,
        known RPC rejection, definite Bot API error)
                             -> DefiniteSendError with meta ALWAYS a dict
                                (the old meta=None crash re-copied files)
  * DC options are forced to port 80 on connect and re-asserted before
    every download/upload/copy: help.getConfig rewrites DC ports to 443
    on new connections, and the InstaBox direct-secrets proxy closes
    non-HTTPS MTProto on 443 (lesson 2026-12-20). Telegram DCs serve
    MTProto on port 80.
  * Allowlist: when ``allowed_topics`` {topic_root: dest_topic_id} is
    provided, sends refuse a dest_topic_id outside its values and source
    fetches refuse a topic_root outside its keys. Nothing copies into a
    topic the operator did not map.
  * Secrets are read by env NAME only in ``from_env`` and never logged;
    a missing-env error names the missing variables, never values.

Parallel transfer (opt-in, default OFF; GORI_PARALLEL_CONNECTIONS=1..8,
GORI_PARALLEL_MIN_MB, GORI_RAW_SEND=1): FastTelethon-style 512KB parts
over N pooled MTProto connections (parallel_transfer.py) for download
and for upload-parts, because sequential Telethon parts (128-256KB,
one connection) cap a leg near 1MB/s at wave RTTs. Parallel phases are
pre-commit only: download writes a local file, upload returns an
InputFileBig handle committed through the SAME send_file path (same
caption/reply_to/attributes/thumb semantics), so order, ledger intent,
verify/adopt and marker dedupe are unchanged. Any parallel failure
before commit falls back to the sequential path for that file (flood
and file-reference expiry never fall back: engine sleep / refresh
owns them); 3 consecutive parallel failures disable parallel for the
process. GORI_RAW_SEND=1 additionally commits a single file via raw
messages.SendMediaRequest carrying the deterministic random_id
(send_file silently drops random_id); construction/thumb failures
fall back pre-commit, dispatch failures map exactly like send_file
(ambiguous = verify/adopt, never a fallback resend).

Known gaps needing live Telethon proof (do not call this done without it):
  * Parallel transfer and raw SendMedia are fake-tested only. Pilot
    one file per flag (parallel first, then raw) and verify dest
    topic/order/caption/size/duration before enabling for a wave.
    If the injected client exposes ``send_media_raw``/
    ``send_message_raw`` hooks they are used; otherwise ``random_id``
    is passed only when the client's signature accepts it, and
    marker+fingerprint verify/adopt is the dedupe net.
  * Forum-topic raw requests (CreateForumTopic/GetForumTopics), topic
    search indexing lag, album caption/attribute alignment, sticker /
    animation / poll recreation, caption entities (formatting) and
    thumbnail re-attach all need a live pilot topic to prove.
  * content_id is the document id / file_unique_id when present. A bot
    copy preserves it; a re-upload mints a NEW document id, so after an
    ambiguous upload the engine's identity check may park instead of
    adopt. That is safe (no duplicate) but may need a human verdict.
"""
from __future__ import annotations

import asyncio
import hashlib
import inspect
import json
import os
import re
import shutil
import tempfile
import threading
import time
import urllib.error
import urllib.request

from gori_fixed.guarantees import classify_message
from gori_fixed.models import (AmbiguousSendError, DefiniteSendError,
                               DestMessage, FloodWaitError, SourceMessage,
                               fingerprint_for, sanitize_file_name)

__all__ = ["TelethonTransport", "MissingEnvError", "force_dc_port",
           "session_hash", "fingerprint_profile",
           "force_dc_port_80",
           "extract_message_fields", "message_to_source", "message_to_dest",
           "normalize_chat_id"]

_FP_TOKEN_RE = re.compile(r"\[gori:fp:([0-9a-fA-F]+)\]")
# RPC-style rejections that prove nothing committed. Anything else during
# the send phase is treated as ambiguous (safe: engine verifies first).
_DEFINITE_HINTS = ("forbidden", "invalid", "empty", "toolarge", "too_large",
                   "captiontoolong", "caption_too_long", "chatwriteforbidden",
                   "banned", "peeridinvalid", "messageidinvalid",
                   "mediainvalid", "filepart", "filereferenceinvalid",
                   "slowmode", "restricted", "notmodified", "topicclosed",
                   "authorrequired", "messageauthorrequired",
                   "edittimeexpired", "messageedittimeexpired",
                   "topicdeleted", "messagetoolong", "message_too_long")


class MissingEnvError(ValueError):
    """Required env vars absent. Carries NAMES only, never values."""

    def __init__(self, missing):
        self.missing = tuple(missing)
        super().__init__(
            "missing required environment variables: "
            + ", ".join(self.missing))


def session_hash(session_value: str) -> str:
    """One-way id for duplicate-session guard. Compare hashes across
    shards to prove no two shards share one auth key (the real cause of
    AuthKeyDuplicated) WITHOUT printing/storing the session itself.
    Never log the return value next to an account name in public logs;
    equality comparison is the only intended use."""
    return hashlib.sha256((session_value or "").encode()).hexdigest()


_FINGERPRINT_PROFILES = {
    # Stable per-shard device fingerprints. Pin ONLY at session rotation:
    # changing device_model/system_version under a live auth key can look
    # like a new device and invite re-auth; existing sessions keep
    # Telethon defaults until rotated (Gemini verify, Lane C).
    "desktop-linux": {"device_model": "Desktop", "system_version": "Linux",
                      "app_version": "1.0", "lang_code": "en",
                      "system_lang_code": "en"},
    "desktop-windows": {"device_model": "Desktop", "system_version": "Windows 11",
                        "app_version": "1.0", "lang_code": "en",
                        "system_lang_code": "en"},
}


def fingerprint_profile(name: str) -> dict:
    if name not in _FINGERPRINT_PROFILES:
        raise ValueError(f"unknown fingerprint profile {name!r} "
                         f"(want one of {sorted(_FINGERPRINT_PROFILES)})")
    return dict(_FINGERPRINT_PROFILES[name])


def normalize_chat_id(value):
    """Bare 100xxxxxxxxxx peer ids need the -100 prefix (lesson)."""
    v = int(value)
    s = str(abs(v))
    if v > 0 and s.startswith("100") and len(s) >= 13:
        return -v
    return v


# ---------------------------------------------------------------- DC port 80
def _rewrite_dc_options(options, port=80) -> int:
    """Set port=80 on every DC option in a list/tuple/dict of options."""
    count = 0
    if isinstance(options, dict):
        items = list(options.items())
    elif isinstance(options, (list, tuple)):
        items = list(enumerate(options))
    else:
        return 0
    for key, opt in items:
        try:
            if isinstance(opt, dict):
                if opt.get("port") != port:
                    opt["port"] = port
                    count += 1
            elif hasattr(opt, "_replace"):          # namedtuple
                if getattr(opt, "port", None) != port:
                    new = opt._replace(port=port)
                    if isinstance(options, dict):
                        options[key] = new
                    elif isinstance(options, list):
                        options[key] = new
                    count += 1
            elif hasattr(opt, "port"):
                if opt.port != port:
                    opt.port = port
                    count += 1
        except Exception:
            continue  # one weird option must not block the rest
    return count


def force_dc_port(client_or_session, port=80) -> int:
    """Rewrite every reachable DC option's port to 80. Returns count.

    Telethon/grammers keep DC options in different places and getConfig
    clobbers them back to 443, so search the known locations and call
    this on connect AND before each download/upload/copy. Never raises
    on an unfamiliar shape; 0 means 'nothing found to rewrite'."""
    seen, total = set(), 0
    stack = [client_or_session]
    while stack:
        obj = stack.pop()
        if obj is None or id(obj) in seen:
            continue
        seen.add(id(obj))
        for attr in ("dc_options", "_dc_options"):
            opts = getattr(obj, attr, None)
            if opts is not None:
                total += _rewrite_dc_options(opts, port)
        for attr in ("session", "_session", "config", "_config",
                     "_sender", "sender", "_connection"):
            child = getattr(obj, attr, None)
            if child is not None and not callable(child):
                stack.append(child)
    return total


def force_dc_port_80(client_or_session) -> int:
    return force_dc_port(client_or_session, 80)

# ------------------------------------------------------------------ helpers
def _get(obj, *names, default=None):
    for name in names:
        if obj is None:
            break
        if isinstance(obj, dict):
            if obj.get(name) is not None:
                return obj[name]
        else:
            v = getattr(obj, name, None)
            if v is not None and not callable(v):
                return v
    return default


def _as_int(v, default=0):
    if isinstance(v, bool):
        return default
    try:
        return int(v)
    except (TypeError, ValueError):
        return default


def _supported_kwargs(func, kwargs):
    """Filter kwargs to what func's signature accepts (fake or Telethon)."""
    try:
        params = inspect.signature(func).parameters
    except (TypeError, ValueError):
        return dict(kwargs)
    if any(p.kind is inspect.Parameter.VAR_KEYWORD for p in params.values()):
        return dict(kwargs)
    return {k: v for k, v in kwargs.items() if k in params}


def _flood_seconds(exc):
    name = type(exc).__name__.lower()
    if "flood" in name or "flood" in str(exc).lower()[:80]:
        for attr in ("seconds", "retry_after", "wait"):
            v = getattr(exc, attr, None)
            if isinstance(v, (int, float)) and not isinstance(v, bool):
                return float(v)
        m = re.search(r"(\d+)\s*(?:s|sec|second)", str(exc).lower())
        if m:
            return float(m.group(1))
        return 60.0
    return None


def _is_file_ref_expired(exc):
    text = (type(exc).__name__ + " " + str(exc)).lower()
    return ("filereference" in text.replace("_", "").replace(" ", "")
            or "file reference" in text) and (
                "expired" in text or "invalid" in text or "reference" in text)


def _is_transient_download(exc):
    """Pre-send download transient: safe to retry download (never send).
    Pilot rerun 51347130576: GetFileRequest internal timeout with
    request_retries=0 killed the head file with zero retries."""
    if isinstance(exc, (TimeoutError, ConnectionError, OSError)):
        return True
    text = (type(exc).__name__ + " " + str(exc)).lower()
    return any(h in text for h in (
        "timeout", "timed out", "internal issues", "getfile",
        "connection", "disconnected", "temporarily",
        "unsuccessful", "request was"))


def _definite_meta(exc, phase):
    return {"phase": phase, "error_type": type(exc).__name__,
            "error": str(exc)[:300]}


def _map_send_error(exc, phase="send"):
    """Translate a send-phase exception; returns the exception to raise."""
    if isinstance(exc, (AmbiguousSendError, FloodWaitError)):
        return exc
    if isinstance(exc, DefiniteSendError):
        if not isinstance(exc.meta, dict):
            exc.meta = {"phase": phase}
        return exc
    flood = _flood_seconds(exc)
    if flood is not None:
        return FloodWaitError(flood)
    name = type(exc).__name__.lower().replace("_", "")
    # RPC error codes also arrive in the message text (Telethon
    # class names vary by version); these specific codes prove the
    # server rejected the request and nothing committed.
    text = str(exc).lower().replace("_", "").replace(" ", "")
    if any(hint.replace("_", "") in name for hint in _DEFINITE_HINTS) \
            or any(code in text for code in (
                "messageauthorrequired", "messageedittimeexpired",
                "messagenotmodified", "mediacaptiontoolong",
                "chatwriteforbidden", "messageidinvalid")):
        return DefiniteSendError(str(exc)[:300] or name,
                                 meta=_definite_meta(exc, phase))
    # Timeout / connection / unknown after send started: may have
    # committed. Ambiguous -> engine verify/adopt, never blind resend.
    return AmbiguousSendError(
        f"{phase} outcome unknown ({type(exc).__name__}: "
        f"{str(exc)[:200]}); verify before any retry")


def _map_download_error(exc):
    if isinstance(exc, (AmbiguousSendError, FloodWaitError)):
        return exc
    if isinstance(exc, DefiniteSendError):
        if not isinstance(exc.meta, dict):
            exc.meta = {"phase": "download"}
        return exc
    flood = _flood_seconds(exc)
    if flood is not None:
        return FloodWaitError(flood)
    # Download happens before any send: provably not committed.
    return DefiniteSendError(
        f"download failed ({type(exc).__name__}: {str(exc)[:200]})",
        meta=_definite_meta(exc, "download"))


# ------------------------------------------------------- message extraction
def _document_of(msg):
    doc = _get(msg, "document")
    if doc is not None:
        return doc
    media = _get(msg, "media")
    return _get(media, "document") if media is not None else None


def _photo_of(msg):
    photo = _get(msg, "photo")
    if photo is not None:
        return photo
    media = _get(msg, "media")
    return _get(media, "photo") if media is not None else None


def _webpage_of(msg):
    for cand in (_get(msg, "webpage"), _get(msg, "web_preview"),
                 _get(_get(msg, "media"), "webpage")):
        if cand is not None:
            return cand
    media = _get(msg, "media")
    if media is not None and "webpage" in type(media).__name__.lower():
        return media
    return None


def _attr_fields(doc):
    """DocumentAttribute* list -> plain fields (class-name based, so it
    works for Telethon types and test fakes alike)."""
    out = {}
    for attr in (_get(doc, "attributes") or []):
        name = type(attr).__name__.lower()
        if "filename" in name:
            out["file_name"] = _get(attr, "file_name", "filename") or ""
        elif "video" in name:
            out["video"] = True
            out["duration"] = _as_int(_get(attr, "duration"))
            out["width"] = _as_int(_get(attr, "w", "width"))
            out["height"] = _as_int(_get(attr, "h", "height"))
            out["supports_streaming"] = bool(
                _get(attr, "supports_streaming", default=True))
        elif "audio" in name:
            out["voice"] = bool(_get(attr, "voice", default=False))
            out["audio"] = not out["voice"]
            out["duration"] = _as_int(_get(attr, "duration"))
            out["title"] = _get(attr, "title") or ""
            out["performer"] = _get(attr, "performer") or ""
        elif "sticker" in name:
            out["sticker"] = True
        elif "animated" in name:
            out["animation"] = True
        elif "imagesize" in name:
            out["width"] = _as_int(_get(attr, "w", "width"))
            out["height"] = _as_int(_get(attr, "h", "height"))
    return out


def extract_message_fields(msg) -> dict:
    """Telethon-like message -> plain fields + guarantees classification.

    Kind order: service > poll > sticker > voice > animation > video >
    audio > photo > document > webpage > text > unknown. Webpage with
    attached media is a document; webpage with only text is a text copy;
    anything unrecognised is media_kind='unknown' so the engine parks.
    """
    if msg is None:
        return {"kind": "missing", "media_kind": "missing", "action": "park",
                "file_name": "", "size": 0, "duration": 0, "width": 0,
                "height": 0, "mime": "", "caption": "", "grouped_id": None,
                "content_id": "", "author_id": None, "supports_streaming": True}
    text = _get(msg, "message", "text", "raw_text", "caption") or ""
    if not isinstance(text, str):
        text = str(text)
    doc = _document_of(msg)
    photo = _photo_of(msg)
    media = _get(msg, "media")
    fileinfo = _get(msg, "file")
    attrs = _attr_fields(doc) if doc is not None else {}

    mime = (_get(doc, "mime_type", "mime") or _get(fileinfo, "mime_type", "mime")
            or _get(msg, "mime_type", "mime") or "")
    if not isinstance(mime, str) or len(mime) > 128 or (
            mime and not re.match(r"^[\w.+-]+/[\w.+-]+$", mime)):
        mime = ""
    size = _as_int(_get(doc, "size") or _get(fileinfo, "size")
                   or _get(msg, "size"))
    if size == 0 and photo is not None:
        sizes = _get(photo, "sizes") or []
        size = max((_as_int(_get(s, "size")) for s in sizes), default=0)
    file_name = (attrs.get("file_name") or _get(fileinfo, "name", "file_name")
                 or _get(msg, "file_name") or "")
    if not isinstance(file_name, str):
        file_name = ""
    try:
        file_name = sanitize_file_name(file_name)[:255]
    except ValueError:
        file_name = sanitize_file_name(file_name[:200])
    duration = _as_int(attrs.get("duration") or _get(fileinfo, "duration")
                       or _get(msg, "duration"))
    width = _as_int(attrs.get("width") or _get(fileinfo, "width")
                    or _get(msg, "width"))
    height = _as_int(attrs.get("height") or _get(fileinfo, "height")
                     or _get(msg, "height"))

    webpage = _webpage_of(msg)
    webpage_media = None
    if webpage is not None:
        webpage_media = (_get(webpage, "document") or _get(webpage, "photo")
                         or _get(webpage, "media"))
    media_name = type(media).__name__.lower() if media is not None else ""
    action = _get(msg, "action")
    is_service = bool(_get(msg, "is_service", "service", default=False)
                      or action is not None
                      or "messageservice" in type(msg).__name__.lower())
    poll = _get(msg, "poll") or _get(media, "poll")
    flags = {
        "service": is_service,
        "poll": bool(poll) or "poll" in media_name,
        "sticker": bool(attrs.get("sticker") or _get(msg, "sticker")
                        or mime == "image/webp" and attrs.get("sticker")),
        "voice": bool(attrs.get("voice") or _get(msg, "voice")),
        "animation": bool(attrs.get("animation") or _get(msg, "animation")
                          or _get(msg, "gif") or mime == "image/gif"),
        "video": bool(attrs.get("video") or _get(msg, "video")
                      or mime.startswith("video/")),
        "audio": bool(attrs.get("audio") or _get(msg, "audio")
                      or mime.startswith("audio/")),
        "photo": photo is not None or bool(_get(msg, "photo")),
        "document": doc is not None or bool(_get(msg, "document")),
    }
    # A plain document whose mime is video/audio is still video/audio
    # above; a document with no finer signal stays document.
    if flags["voice"]:
        flags["audio"] = False
    if flags["animation"] and mime.startswith("video/"):
        flags["video"] = False

    raw = {"text": text, "file_name": file_name, "size": size, "mime": mime}
    if _get(msg, "deleted", "missing") is True:
        raw["deleted"] = True
    elif webpage is not None and not any(flags.values()):
        if webpage_media is not None:
            raw["media_kind"] = "document"
            if not size:
                size = _as_int(_get(webpage_media, "size"))
        elif text:
            raw["media_kind"] = "text"
        else:
            raw["media_kind"] = "unknown"
    elif any(flags.values()) or media is not None:
        for name in ("service", "poll", "sticker", "voice", "animation",
                     "video", "audio", "photo", "document"):
            if flags[name]:
                raw["media_kind"] = name
                break
        else:
            raw["media_kind"] = "unknown"   # media we cannot classify
    elif text:
        raw["media_kind"] = "text"
    else:
        raw["media_kind"] = "unknown"
    cls = classify_message(raw)

    content_id = ""
    for cand in (_get(msg, "file_unique_id"), _get(fileinfo, "file_unique_id"),
                 _get(doc, "file_unique_id"), _get(doc, "id"),
                 _get(photo, "id")):
        if cand is not None and str(cand):
            content_id = str(cand)[:256]
            break
    grouped = _get(msg, "grouped_id")
    grouped = grouped if (isinstance(grouped, int)
                          and not isinstance(grouped, bool)
                          and 0 < grouped <= (1 << 63) - 1) else None
    author = _get(msg, "sender_id", "author_id")
    if author is None:
        from_id = _get(msg, "from_id")
        author = _get(from_id, "user_id", "channel_id", "chat_id")
    author = author if (isinstance(author, int)
                        and not isinstance(author, bool) and author > 0) else None
    return {"kind": cls.kind, "media_kind": cls.media_kind,
            "action": cls.action, "reason": cls.reason,
            "file_name": file_name, "size": max(0, size),
            "duration": max(0, duration), "width": max(0, width),
            "height": max(0, height), "mime": mime,
            "caption": text[:16384], "grouped_id": grouped,
            "content_id": content_id, "author_id": author,
            "supports_streaming": bool(attrs.get("supports_streaming", True)),
            "title": attrs.get("title", ""), "performer": attrs.get("performer", "")}


def message_to_source(topic_root: int, msg) -> SourceMessage:
    f = extract_message_fields(msg)
    return SourceMessage(
        topic_root=topic_root, old_msg_id=_as_int(_get(msg, "id")),
        kind=f["kind"], file_name=f["file_name"], size=f["size"],
        duration=f["duration"], caption=f["caption"],
        grouped_id=f["grouped_id"], width=f["width"], height=f["height"],
        mime=f["mime"], supports_streaming=f["supports_streaming"],
        media_kind=f["media_kind"], content_id=f["content_id"])


def message_to_dest(dest_topic_id: int, msg) -> DestMessage:
    """Dest row with fingerprint computed exactly as the source side
    (models.fingerprint_for, marker stripped inside). Placeholder text
    carries an explicit [gori:fp:...] token appended by send_placeholder
    because a placeholder's source fingerprint is not derivable from the
    placeholder text alone."""
    f = extract_message_fields(msg)
    caption = f["caption"]
    fp_match = _FP_TOKEN_RE.search(caption)
    if caption.lstrip().startswith("[placeholder]") and fp_match:
        fingerprint = "placeholder:" + fp_match.group(1).lower()
        return DestMessage(
            new_msg_id=_as_int(_get(msg, "id")), dest_topic_id=dest_topic_id,
            fingerprint=fingerprint, caption=caption,
            file_name=f["file_name"], size=0, duration=0,
            kind="placeholder", grouped_id=f["grouped_id"],
            content_id="", author_id=f["author_id"])
    fingerprint = fingerprint_for(f["file_name"], f["size"], caption,
                                  f["kind"], f["media_kind"])
    return DestMessage(
        new_msg_id=_as_int(_get(msg, "id")), dest_topic_id=dest_topic_id,
        fingerprint=fingerprint, caption=caption,
        file_name=f["file_name"], size=f["size"], duration=f["duration"],
        kind=f["media_kind"] or f["kind"], grouped_id=f["grouped_id"],
        content_id=f["content_id"], author_id=f["author_id"])


def _topic_id_of(msg, fallback=None):
    reply = _get(msg, "reply_to")
    for cand in (_get(reply, "reply_to_top_id"), _get(msg, "reply_to_top_id"),
                 _get(msg, "message_thread_id"), _get(msg, "topic_id")):
        if isinstance(cand, int) and not isinstance(cand, bool) and cand > 0:
            return cand
    # Forum-topic root reply: Telethon sets forum_topic=True and
    # reply_to_msg_id=<topic id>, reply_to_top_id=None (live proof
    # 2026-12-23 placeholder 122637 in topic 4137 misread as General).
    if _get(reply, "forum_topic"):
        cand = _get(reply, "reply_to_msg_id")
        if isinstance(cand, int) and not isinstance(cand, bool) and cand > 0:
            return cand
    return fallback


# ----------------------------------------------------------------- transport
class TelethonTransport:
    """Sync engine.Transport over an async Telethon-like client.

    Injection for tests: ``client=`` fake async client, ``bot_client=``
    callable/object for Bot API copyMessage, chat ids, ``allowed_topics``
    {topic_root: dest_topic_id}, ``renamed`` {old_title: new_title} (or
    {topic_root: new_title}), ``author_id`` (migration account id)."""

    def __init__(self, client=None, bot_client=None, source_chat_id=None,
                 dest_chat_id=None, allowed_topics=None, renamed=None,
                 author_id=None, timeout=1800.0, send_timeout=None, dc_port=80,
                 read_timeout=300.0, bot_timeout=120.0,
                 disk_reserve_bytes=512 * 1024 * 1024,
                 parallel_connections=0,
                 parallel_min_bytes=8 * 1024 * 1024,
                 raw_send=False, parallel_transferrer=None):
        self.client = client
        self.bot_client = bot_client
        self.source_chat_id = (normalize_chat_id(source_chat_id)
                               if source_chat_id is not None else None)
        self.dest_chat_id = (normalize_chat_id(dest_chat_id)
                             if dest_chat_id is not None else None)
        self.allowed_topics = dict(allowed_topics) if allowed_topics else None
        if self.allowed_topics is not None:
            for k, v in self.allowed_topics.items():
                if not (isinstance(k, int) and isinstance(v, int)
                        and k > 0 and v > 0):
                    raise ValueError("allowed_topics must map positive "
                                     "topic_root -> positive dest_topic_id")
        self.renamed = dict(renamed) if renamed else {}
        self.author_id = author_id
        self.timeout = float(timeout)
        self.send_timeout = float(send_timeout) if send_timeout else self.timeout
        self.read_timeout = float(read_timeout)
        self.bot_timeout = float(bot_timeout)
        self.dc_port = int(dc_port)
        self.last_bot_meta = {}          # ALWAYS a dict, never None
        self._raw_cache = {}             # (topic_root, old_msg_id) -> raw msg
        self._topic_by_random = {}       # random_id -> dest id (this process)
        self._loop = None
        self._loop_thread = None
        self._connected = False
        self.disk_reserve_bytes = int(disk_reserve_bytes)
        self.wave_deadline = None  # epoch seconds; set by cli per wave
        # Parallel transfer: 0 connections = OFF (sequential status quo).
        # An injected transferrer (tests) also enables it.
        if isinstance(parallel_connections, bool) or not (
                0 <= int(parallel_connections) <= 8):
            raise ValueError("parallel_connections must be 0..8")
        self.parallel_connections = int(parallel_connections)
        self.parallel_min_bytes = int(parallel_min_bytes)
        if self.parallel_min_bytes <= 0:
            raise ValueError("parallel_min_bytes must be positive")
        self.raw_send = bool(raw_send)
        self._transferrer = parallel_transferrer
        self._parallel_failures = {}      # phase -> consecutive; breaker at 3
        self._parallel_disabled = False   # circuit breaker (process)
        self.last_parallel_error = ""     # diagnostics only, no secrets
        # Single-entry prepared-edit cache (see edit_placeholder):
        # download/thumb/uploaded handle survive a FloodWait retry
        # so the retry is the edit commit only, never a re-download
        # + re-upload storm. Bounded to ONE file; evicted on any
        # other edit, on success, and on definite/ambiguous outcome.
        self._edit_prepared = None

    # ------------------------------------------------------------ env factory
    @classmethod
    def from_env(cls, session_env="TELEGRAM_SESSION",
                 api_id_env="TELEGRAM_API_ID",
                 api_hash_env="TELEGRAM_API_HASH",
                 bot_token_env="BOT_TOKEN",
                 old_chat_env="OLD_CHAT_ID", new_chat_env="NEW_CHAT_ID",
                 environ=None, **kwargs):
        """Build from env NAMES only. Missing vars are named, values are
        never logged or included in errors. Telethon is imported here,
        after the env check, so a missing-env error works without it."""
        env = os.environ if environ is None else environ
        names = [session_env, api_id_env, api_hash_env, old_chat_env,
                 new_chat_env]
        if bot_token_env:
            names.append(bot_token_env)
        missing = [n for n in names if not env.get(n)]
        if missing:
            raise MissingEnvError(missing)

        def _int_env(name):
            try:
                return int(env[name])
            except (TypeError, ValueError):
                raise ValueError(f"environment variable {name} must be an "
                                 "integer") from None

        api_id = _int_env(api_id_env)
        source_chat_id = _int_env(old_chat_env)
        dest_chat_id = _int_env(new_chat_env)
        # Duplicate-session guard (opt-in): operator pins the expected
        # hash at rotation; a swapped/duplicated session env refuses
        # BEFORE connect instead of AuthKeyDuplicated mid-wave. Hash and
        # session values are never logged.
        expected_hash = (env.get("GORI_SESSION_HASH_EXPECTED") or "").strip().lower()
        if expected_hash and session_hash(env[session_env]) != expected_hash:
            raise ValueError(
                f"{session_env} does not match GORI_SESSION_HASH_EXPECTED; "
                "refusing to connect (possible duplicated/swapped session)")
        # Fingerprint pin (opt-in, rotation only): default keeps Telethon
        # defaults exactly as today, so the parked pilot is unchanged.
        fp_kwargs = {}
        if (env.get("GORI_FINGERPRINT_PIN") or "").strip() == "1":
            fp_kwargs = fingerprint_profile(
                (env.get("GORI_FINGERPRINT_PROFILE") or "desktop-linux").strip())
        # Lazy import: module must import cleanly without telethon.
        from telethon import TelegramClient
        from telethon.sessions import StringSession
        client = TelegramClient(
            StringSession(env[session_env]), api_id, env[api_hash_env],
            flood_sleep_threshold=0,      # engine owns FloodWait policy
            request_retries=0,            # old retry-12 looped copies
            connection_retries=1, retry_delay=1, **fp_kwargs)
        bot_client = (_default_bot_http(env[bot_token_env])
                      if bot_token_env else None)
        # DC port: 80 only where 443 is proxied/blocked (InstaBox).
        # GitHub runners have open 443; forcing 80 there makes
        # GetFileRequest time out (pilot reruns 2026-12-23).
        kwargs.setdefault("dc_port",
                          int(env.get("GORI_DC_PORT") or 80))
        # Parallel transfer opt-in (default OFF = sequential status
        # quo). Invalid values refuse before connect, naming the var.
        if "parallel_connections" not in kwargs:
            raw_conn = (env.get("GORI_PARALLEL_CONNECTIONS") or "0").strip()
            try:
                conn = int(raw_conn)
            except ValueError:
                raise ValueError(
                    "environment variable GORI_PARALLEL_CONNECTIONS "
                    "must be an integer 0..8") from None
            if not 0 <= conn <= 8:
                raise ValueError(
                    "environment variable GORI_PARALLEL_CONNECTIONS "
                    "must be an integer 0..8")
            kwargs["parallel_connections"] = conn
        if "parallel_min_bytes" not in kwargs and env.get(
                "GORI_PARALLEL_MIN_MB"):
            try:
                min_mb = float(env["GORI_PARALLEL_MIN_MB"])
            except ValueError:
                raise ValueError(
                    "environment variable GORI_PARALLEL_MIN_MB must "
                    "be a positive number") from None
            if min_mb <= 0:
                raise ValueError(
                    "environment variable GORI_PARALLEL_MIN_MB must "
                    "be a positive number")
            kwargs["parallel_min_bytes"] = int(min_mb * 1024 * 1024)
        kwargs.setdefault("raw_send",
                          (env.get("GORI_RAW_SEND") or "").strip() == "1")
        transport = cls(client=client, bot_client=bot_client,
                        source_chat_id=source_chat_id,
                        dest_chat_id=dest_chat_id, **kwargs)
        force_dc_port(client, transport.dc_port)
        return transport

    # ------------------------------------------------------------- loop bridge
    def _ensure_loop(self):
        if self._loop is not None and self._loop.is_running():
            return self._loop
        loop = asyncio.new_event_loop()
        thread = threading.Thread(target=self._run_loop, args=(loop,),
                                  name="gori-telethon-loop", daemon=True)
        thread.start()
        self._loop, self._loop_thread = loop, thread
        return loop

    @staticmethod
    def _run_loop(loop):
        asyncio.set_event_loop(loop)
        loop.run_forever()

    def _run(self, coro, timeout, timeout_error):
        """Bridge one coroutine to sync. Timeout cancels the task and
        raises timeout_error() -- Ambiguous for sends, TimeoutError for
        reads, so a hung read never masquerades as a committed send."""
        if threading.current_thread() is self._loop_thread:
            coro.close()
            raise RuntimeError("TelethonTransport called from its own "
                               "event-loop thread (deadlock refused)")
        loop = self._ensure_loop()
        future = asyncio.run_coroutine_threadsafe(coro, loop)
        try:
            return future.result(timeout)
        except TimeoutError:
            future.cancel()
            raise timeout_error() from None

    def set_wave_deadline(self, deadline_epoch):
        """Bound in-flight calls by the wave budget: downloads (definite,
        nothing sent) cap at the deadline; sends get deadline+600s grace
        so a send already committing is not cut into ambiguity early."""
        self.wave_deadline = float(deadline_epoch) if deadline_epoch else None

    def _deadline_cap(self, limit, phase):
        if not self.wave_deadline:
            return limit
        remaining = self.wave_deadline - time.time()
        if phase == "download":
            if remaining <= 0:
                raise DefiniteSendError(
                    "wave budget exhausted before download; nothing sent",
                    meta={"phase": "download", "error_type": "WaveBudget"})
            return min(limit, remaining)
        if phase == "send":
            return min(limit, max(remaining + 600.0, 60.0))
        return limit

    def _check_disk(self, directory, total_bytes):
        """Refuse BEFORE downloading when free disk cannot hold the file
        (album: all members at once) plus reserve. Definite: nothing
        sent, engine parks head instead of dying mid-download."""
        total = int(total_bytes or 0)
        if total <= 0:
            return
        try:
            usage = shutil.disk_usage(directory)
            free = usage.free
        except OSError:
            return  # cannot measure: old behaviour, download decides
        # Reserve capped at 5% of the filesystem: a fixed 512MiB reserve
        # would refuse every send on a small tmpfs (this VM: 512M /tmp).
        reserve = min(self.disk_reserve_bytes, usage.total // 20)
        need = total + reserve
        if free < need:
            raise DefiniteSendError(
                f"insufficient disk: need {need} bytes "
                f"(file {total} + reserve {reserve}), "
                f"free {free}; nothing downloaded or sent",
                meta={"phase": "disk", "need_bytes": need, "free_bytes": free})

    def _call(self, func, *args, timeout=None, phase="read", **kwargs):
        """Call an async (or sync-returning) client method via the loop."""
        async def _invoke():
            result = func(*args, **_supported_kwargs(func, kwargs))
            if inspect.isawaitable(result):
                result = await result
            return result
        if phase == "send":
            err = lambda: AmbiguousSendError(  # noqa: E731
                "send timed out; may have committed, verify before retry")
            limit = self._deadline_cap(timeout or self.send_timeout, phase)
        elif phase == "download":
            err = lambda: DefiniteSendError(  # noqa: E731
                "download timed out before any send",
                meta={"phase": "download", "error_type": "TimeoutError"})
            limit = self._deadline_cap(timeout or self.timeout, phase)
        else:
            err = lambda: TimeoutError("telegram read timed out")  # noqa: E731
            limit = timeout or self.read_timeout
        return self._run(_invoke(), limit, err)

    def _collect(self, func, *args, **kwargs):
        """Collect an async-iterable / list / coroutine result to a list."""
        async def _invoke():
            result = func(*args, **_supported_kwargs(func, kwargs))
            if inspect.isawaitable(result):
                result = await result
            if result is None:
                return []
            if hasattr(result, "__aiter__"):
                return [item async for item in result]
            return list(result)
        return self._run(_invoke(), self.read_timeout,
                         lambda: TimeoutError("telegram read timed out"))

    def _require_client(self):
        if self.client is None:
            raise DefiniteSendError(
                "no telegram client configured (inject client= or use "
                "from_env)", meta={"phase": "config"})
        return self.client

    def connect(self):
        """Connect (lazy telethon already imported by from_env for real
        clients) and force DC port 80 before AND after connect, because
        getConfig during connect clobbers DC options back to 443."""
        client = self._require_client()
        force_dc_port(client, self.dc_port)
        connect = getattr(client, "connect", None)
        if callable(connect):
            self._call(connect, phase="read")
        force_dc_port(client, self.dc_port)
        authorized = getattr(client, "is_user_authorized", None)
        if callable(authorized):
            try:
                ok = self._call(authorized, phase="read")
            except Exception:
                ok = None      # unknown != unauthorized; pilot must prove
            if ok is False:
                raise DefiniteSendError(
                    "telegram session is not authorized; fresh session "
                    "provisioning is an operator step",
                    meta={"phase": "connect"})
        if self.author_id is None:
            get_me = getattr(client, "get_me", None)
            if callable(get_me):
                try:
                    me = self._call(get_me, phase="read")
                    author = _as_int(_get(me, "id"))
                    if author > 0:
                        self.author_id = author
                except Exception:
                    pass  # unknown author != wrong author; verify
                    # still gates on fingerprint/marker/size
        self._connected = True
        return self

    # ------------------------------------------------------ parallel transfer
    def _parallel_eligible(self, size):
        return (not self._parallel_disabled
                and (self.parallel_connections > 0
                     or self._transferrer is not None)
                and int(size or 0) >= self.parallel_min_bytes)

    def _get_transferrer(self):
        if self._transferrer is None:
            from gori_deploy.parallel_transfer import ParallelTransferrer
            self._transferrer = ParallelTransferrer(
                self._require_client(), dc_port=self.dc_port,
                max_connections=self.parallel_connections or 4,
                min_bytes=self.parallel_min_bytes)
        return self._transferrer

    def _note_parallel_ok(self, phase):
        # Per-phase: a healthy download must not reset the upload
        # failure streak (and vice versa) or the breaker never trips
        # when exactly one leg is systematically broken.
        self._parallel_failures[phase] = 0

    def _note_parallel_failure(self, exc, phase):
        """Circuit breaker: a systematically broken parallel path must
        not tax every file in the wave with a failed attempt first."""
        self._parallel_failures[phase] = \
            self._parallel_failures.get(phase, 0) + 1
        self.last_parallel_error = (
            f"{phase} {type(exc).__name__}: {str(exc)[:200]}")
        if self._parallel_failures[phase] >= 3:
            self._parallel_disabled = True

    def close(self):
        self._drop_edit_prepared()
        if self._transferrer is not None and self._loop is not None:
            try:
                self._call(self._transferrer.close, timeout=30,
                           phase="read")
            except Exception:
                pass
        client, self._connected = self.client, False
        disconnect = getattr(client, "disconnect", None) if client else None
        if callable(disconnect) and self._loop is not None:
            try:
                self._call(disconnect, timeout=30, phase="read")
            except Exception:
                pass
        if self._loop is not None:
            loop = self._loop
            loop.call_soon_threadsafe(loop.stop)
            if self._loop_thread is not None:
                self._loop_thread.join(timeout=5)
            if not loop.is_running():
                loop.close()
            self._loop = self._loop_thread = None

    def __enter__(self):
        return self.connect()

    def __exit__(self, *exc):
        self.close()
        return False

    # --------------------------------------------------------------- allowlist
    def _check_dest_allowed(self, dest_topic_id):
        if self.allowed_topics is not None and (
                dest_topic_id not in self.allowed_topics.values()):
            raise DefiniteSendError(
                f"dest_topic_id={dest_topic_id} is not in the allowed "
                "topic mapping; refusing to copy into an unmapped topic",
                meta={"phase": "allowlist", "dest_topic_id": dest_topic_id})

    def _check_source_allowed(self, topic_root):
        if self.allowed_topics is not None and (
                topic_root not in self.allowed_topics):
            raise DefiniteSendError(
                f"topic_root={topic_root} is not in the allowed topic "
                "mapping; refusing to fetch from an unmapped topic",
                meta={"phase": "allowlist", "topic_root": topic_root})

    def _effective_title(self, title):
        return self.renamed.get(title, title)

    # ------------------------------------------------------------ source fetch
    def _get_messages(self, chat_id, ids):
        client = self._require_client()
        force_dc_port(client, self.dc_port)
        try:
            result = self._call(client.get_messages, chat_id, ids=ids,
                                phase="read")
        except Exception as exc:
            flood = _flood_seconds(exc)
            if flood is not None:
                raise FloodWaitError(flood) from None
            raise
        if result is None:
            return []
        if isinstance(result, (list, tuple)):
            return list(result)
        return [result]

    def fetch_source_message(self, topic_root, old_msg_id):
        """One source message as SourceMessage, or None if absent / not
        in this topic. Caller must park on None (never skip)."""
        self._check_source_allowed(topic_root)
        msgs = self._get_messages(self.source_chat_id, old_msg_id)
        msg = msgs[0] if msgs else None
        if msg is None or _as_int(_get(msg, "id")) != old_msg_id:
            return None
        top = _topic_id_of(msg)
        if top is not None and top != topic_root and old_msg_id != topic_root:
            return None        # belongs to another topic: refuse (IDOR)
        self._raw_cache[(topic_root, old_msg_id)] = msg
        return message_to_source(topic_root, msg)

    def fetch_source_messages_detailed(self, topic_root, old_msg_ids):
        """Batch fetch with the B2 seam contract made explicit.

        Returns {"messages": [...], "missing": [...],
        "wrong_topic": [...]}. ``messages`` preserves input order and
        contains ONLY ids that exist AND belong to ``topic_root``.
        Every requested id lands in exactly one bucket: a deleted /
        absent id is ``missing``; an id that exists but belongs to
        another topic is ``wrong_topic`` (IDOR refusal, never copied
        under this topic). The caller MUST compare against the
        requested ids and park at the first missing/wrong-topic id,
        processing only the strict prefix before it -- omitting a
        hole and continuing is the middle-skip this contract exists
        to prevent."""
        self._check_source_allowed(topic_root)
        ids = list(old_msg_ids)
        result = {"messages": [], "missing": [], "wrong_topic": []}
        if not ids:
            return result
        by_id = {}
        for msg in self._get_messages(self.source_chat_id, ids):
            if msg is not None:
                by_id[_as_int(_get(msg, "id"))] = msg
        for old_msg_id in ids:
            msg = by_id.get(old_msg_id)
            if msg is None:
                result["missing"].append(old_msg_id)
                continue
            top = _topic_id_of(msg)
            if top is not None and top != topic_root and old_msg_id != topic_root:
                result["wrong_topic"].append(old_msg_id)
                continue
            self._raw_cache[(topic_root, old_msg_id)] = msg
            result["messages"].append(message_to_source(topic_root, msg))
        return result

    def fetch_source_messages(self, topic_root, old_msg_ids):
        """Batch fetch, input order preserved, absent/wrong-topic ids
        omitted. WARNING: omission is not permission to skip -- the
        caller compares fetched vs requested and parks at the first
        hole (see fetch_source_messages_detailed, preferred)."""
        return self.fetch_source_messages_detailed(
            topic_root, old_msg_ids)["messages"]

    def source_topic_closed(self, topic_root) -> bool:
        """Allowlist hook: True only when the topic is mapped AND (the
        client proves it closed, or no client proof exists but the
        operator mapping itself is the allowlist decision). Unmapped
        topics are never closed/allowed here."""
        if self.allowed_topics is not None and (
                topic_root not in self.allowed_topics):
            return False
        client = self.client
        if client is not None:
            for name in ("topic_closed", "get_forum_topic", "get_topic"):
                func = getattr(client, name, None)
                if not callable(func):
                    continue
                try:
                    result = self._call(func, self.source_chat_id,
                                        topic_root, phase="read")
                except TypeError:
                    try:
                        result = self._call(func, topic_root, phase="read")
                    except Exception:
                        return False
                except Exception:
                    return False    # cannot prove closed: fail closed
                if isinstance(result, bool):
                    return result
                closed = _get(result, "closed", "is_closed")
                if isinstance(closed, bool):
                    return closed
                return False
        return self.allowed_topics is not None and (
            topic_root in self.allowed_topics)

    # --------------------------------------------------------------- dest read
    def list_dest(self, dest_topic_id, limit=None):
        """Snapshot of one dest topic as DestMessages. Service events
        (topic-created root, pins) are not copies and are excluded;
        unknown media is included so the guard can alarm on it."""
        client = self._require_client()
        force_dc_port(client, self.dc_port)
        try:
            kw = {"reply_to": dest_topic_id}
            if limit:
                kw["limit"] = limit
            raw_msgs = self._collect(client.iter_messages,
                                     self.dest_chat_id, **kw)
        except Exception as exc:
            flood = _flood_seconds(exc)
            if flood is not None:
                raise FloodWaitError(flood) from None
            raise
        out = []
        for msg in raw_msgs:
            if msg is None or _as_int(_get(msg, "id")) <= 0:
                continue
            fields = extract_message_fields(msg)
            if fields["media_kind"] == "service":
                continue
            topic = _topic_id_of(msg, fallback=dest_topic_id)
            out.append(message_to_dest(topic, msg))
        return out

    def search_dest(self, dest_topic_id, fingerprint="", marker_prefix=""):
        """Verify search. Marker text search first (server-side when the
        client supports it), exact marker-prefix filter after; an empty
        or unsupported server search falls back to a full topic list so
        indexing lag cannot hide a committed copy. Fingerprint search
        filters the topic list. Correctness over cost: this is the
        duplicate-prevention path."""
        if marker_prefix:
            marker_text = f"[gori:v1:{marker_prefix}]"
            hits = []
            client = self._require_client()
            iter_messages = getattr(client, "iter_messages", None)
            params = {}
            try:
                params = inspect.signature(iter_messages).parameters
            except (TypeError, ValueError):
                params = {}
            if iter_messages is not None and (
                    "search" in params or any(
                        p.kind is inspect.Parameter.VAR_KEYWORD
                        for p in params.values())):
                try:
                    force_dc_port(client, self.dc_port)
                    raw_msgs = self._collect(
                        iter_messages, self.dest_chat_id,
                        search=marker_text, reply_to=dest_topic_id)
                    for msg in raw_msgs:
                        if msg is None or _as_int(_get(msg, "id")) <= 0:
                            continue
                        if extract_message_fields(msg)["media_kind"] == "service":
                            continue
                        topic = _topic_id_of(msg, fallback=dest_topic_id)
                        hits.append(message_to_dest(topic, msg))
                except Exception as exc:
                    flood = _flood_seconds(exc)
                    if flood is not None:
                        # Flooded search: propagate at once. The
                        # old except-FloodWaitError never matched
                        # Telethon's own flood class, so the flood
                        # was swallowed and the empty-hits path
                        # below immediately issued a 200-message
                        # list_dest into the same flood -- every
                        # search_dest cost 2 flooded heavy reads.
                        # List fallback is for empty/unsupported
                        # search (indexing lag), never for flood.
                        raise FloodWaitError(flood) from None
                    hits = []      # fall through to list; never guess
            hits = [h for h in hits
                    if h.marker_key_prefix == marker_prefix
                    and h.dest_topic_id == dest_topic_id]
            if not hits:
                hits = [h for h in self.list_dest(dest_topic_id, limit=200)
                        if h.marker_key_prefix == marker_prefix
                        and h.dest_topic_id == dest_topic_id]
            if fingerprint:
                hits = [h for h in hits if h.fingerprint == fingerprint]
            return hits
        hits = self.list_dest(dest_topic_id, limit=200)
        if fingerprint:
            hits = [h for h in hits if h.fingerprint == fingerprint]
        return hits

    def get_message(self, new_msg_id):
        """One dest message for the engine's post-send check, or None.
        Topic comes from the message itself; no reply info means the
        General topic (1), so a copy that landed there parks, not passes."""
        msgs = self._get_messages(self.dest_chat_id, new_msg_id)
        msg = msgs[0] if msgs else None
        if msg is None or _as_int(_get(msg, "id")) != new_msg_id:
            return None
        if extract_message_fields(msg)["media_kind"] == "service":
            return None
        return message_to_dest(_topic_id_of(msg, fallback=1), msg)

    # ---------------------------------------------------------------- download
    def _raw_source(self, msg: SourceMessage):
        raw = self._raw_cache.get((msg.topic_root, msg.old_msg_id))
        if raw is not None:
            return raw
        fetched = self.fetch_source_message(msg.topic_root, msg.old_msg_id)
        if fetched is None:
            raise DefiniteSendError(
                f"source message {msg.old_msg_id} not found in topic "
                f"{msg.topic_root}; nothing sent",
                meta={"phase": "fetch", "old_msg_id": msg.old_msg_id})
        return self._raw_cache[(msg.topic_root, msg.old_msg_id)]

    def _refresh_raw(self, msg: SourceMessage):
        self._raw_cache.pop((msg.topic_root, msg.old_msg_id), None)
        return self._raw_source(msg)

    def _download_one(self, msg: SourceMessage, directory: str) -> str:
        """Download to a sanitized temp path, size-verified. File-
        reference expiry / transient GetFile timeout refreshes the
        source message and retries the download up to 5 attempts
        (never the send). All failures here are definite: nothing
        has been sent yet."""
        client = self._require_client()
        name = sanitize_file_name(msg.file_name) or f"{msg.old_msg_id}.bin"
        path = os.path.join(directory, name)
        raw = self._raw_source(msg)
        parallel_tried = False
        for attempt in (1, 2, 3, 4, 5):
            force_dc_port(client, self.dc_port)   # getConfig may have clobbered 443
            if not parallel_tried and self._parallel_eligible(msg.size):
                # Parallel parts first; failure here is pre-commit and
                # falls back to download_media in the same attempt,
                # EXCEPT flood / file-reference expiry, which keep
                # their existing policy (engine sleep / refresh-retry
                # below) instead of hammering the sequential path.
                parallel_tried = True
                try:
                    self._call(self._get_transferrer().download,
                               raw, msg.size, path, phase="download")
                    self._note_parallel_ok("download")
                    break
                except Exception as exc:
                    if _flood_seconds(exc) is not None:
                        raise _map_download_error(exc) from None
                    if _is_file_ref_expired(exc):
                        if attempt < 5:
                            time.sleep(getattr(
                                self, "download_retry_delay", 5.0) * attempt)
                            raw = self._refresh_raw(msg)
                            parallel_tried = False
                            continue
                        raise _map_download_error(exc) from None
                    self._note_parallel_failure(exc, "download")
                    try:
                        if os.path.exists(path):
                            os.remove(path)
                    except OSError:
                        pass
                    # fall through to sequential download_media
            try:
                result = self._call(client.download_media, raw, file=path,
                                    phase="download")
            except Exception as exc:
                if attempt < 5 and (_is_file_ref_expired(exc)
                                    or _is_transient_download(exc)):
                    # Refresh reference + drop partial file, retry
                    # DOWNLOAD only. Nothing sent yet: definite-safe.
                    try:
                        if os.path.exists(path):
                            os.remove(path)
                    except OSError:
                        pass
                    time.sleep(getattr(self, "download_retry_delay", 5.0)
                               * attempt)
                    raw = self._refresh_raw(msg)
                    continue
                raise _map_download_error(exc) from None
            if isinstance(result, (bytes, bytearray)):
                with open(path, "wb") as fh:
                    fh.write(result)
            elif isinstance(result, str) and result and result != path:
                if os.path.exists(result):
                    path = result
            break
        if not os.path.exists(path):
            raise DefiniteSendError(
                f"download produced no file for old_msg_id={msg.old_msg_id}",
                meta={"phase": "download", "old_msg_id": msg.old_msg_id})
        actual = os.path.getsize(path)
        if msg.size and actual != msg.size:
            raise DefiniteSendError(
                f"download size mismatch old_msg_id={msg.old_msg_id}: "
                f"got {actual} bytes, source is {msg.size}; not sending "
                "a truncated file",
                meta={"phase": "download", "old_msg_id": msg.old_msg_id,
                      "actual_size": actual, "expected_size": msg.size})
        return path

    def _thumb_for(self, msg: SourceMessage, directory: str):
        raw = self._raw_cache.get((msg.topic_root, msg.old_msg_id))
        if raw is None:
            return None
        thumb = _get(raw, "thumb")
        if isinstance(thumb, (str, bytes)) and thumb:
            return thumb
        thumbs = _get(_document_of(raw), "thumbs") or _get(raw, "thumbs")
        if not thumbs:
            return None
        # Best effort only: a missing thumb must never block the copy.
        try:
            path = os.path.join(directory, f"thumb-{msg.old_msg_id}.jpg")
            result = self._call(self.client.download_media, raw, file=path,
                                thumb=0, phase="download")
            if isinstance(result, (bytes, bytearray)):
                with open(path, "wb") as fh:
                    fh.write(result)
                return path
            return path if os.path.exists(path) else None
        except Exception:
            return None

    @staticmethod
    def _attributes_for(msg: SourceMessage):
        """Send attributes preserving duration/dimensions/streaming --
        dropping these is how videos landed as documents with duration
        lost. Real Telethon attribute objects when telethon is present,
        plain dict descriptors for fakes otherwise."""
        specs = []
        if msg.file_name:
            specs.append(("filename", {"file_name": msg.file_name}))
        if msg.media_kind in ("video", "animation") or (
                msg.duration and msg.width and msg.height):
            specs.append(("video", {
                "duration": msg.duration, "w": msg.width, "h": msg.height,
                "supports_streaming": msg.supports_streaming}))
        elif msg.media_kind in ("audio", "voice"):
            specs.append(("audio", {
                "duration": msg.duration,
                "voice": msg.media_kind == "voice",
                "title": msg.file_name or None, "performer": None}))
        elif msg.width and msg.height:
            specs.append(("imagesize", {"w": msg.width, "h": msg.height}))
        try:
            from telethon.tl import types as tl_types
        except Exception:
            return [{"type": kind, **fields} for kind, fields in specs]
        classes = {"filename": tl_types.DocumentAttributeFilename,
                   "video": tl_types.DocumentAttributeVideo,
                   "audio": tl_types.DocumentAttributeAudio,
                   "imagesize": tl_types.DocumentAttributeImageSize}
        out = []
        for kind, fields in specs:
            try:
                out.append(classes[kind](**fields))
            except Exception:
                out.append({"type": kind, **fields})
        return out

    def _parallel_upload_or_none(self, msg, path):
        """Parallel-upload parts, return InputFile(Big) handle or None
        to fall back to send_file(path). Pre-commit only: a failed
        parts upload created no message (orphan parts expire), so
        fallback cannot duplicate. FloodWait propagates (engine
        sleeps); wave-deadline exhaustion stays definite (park /
        resume next wave) instead of falling back past the budget."""
        if not self._parallel_eligible(msg.size):
            return None
        force_dc_port(self._require_client(), self.dc_port)
        try:
            handle = self._call(self._get_transferrer().upload,
                                path, msg.size, os.path.basename(path),
                                phase="download")
        except Exception as exc:
            flood = _flood_seconds(exc)
            if flood is not None:
                raise FloodWaitError(flood) from None
            if self.wave_deadline and time.time() >= self.wave_deadline:
                raise DefiniteSendError(
                    "wave budget exhausted during parallel upload; "
                    "nothing committed, resume next wave",
                    meta={"phase": "upload",
                          "error_type": type(exc).__name__}) from None
            self._note_parallel_failure(exc, "upload")
            return None
        self._note_parallel_ok("upload")
        return handle

    async def _raw_prepare(self, dest_topic_id, handle_or_path, caption,
                           msg, attributes, thumb):
        """Build (but do NOT dispatch) a raw SendMediaRequest carrying
        the deterministic random_id. Everything here is pre-commit
        (entity resolve, thumb/sequential upload, media construction
        via Telethon's own utils.get_attributes/is_image, mirroring
        _file_to_media), so any failure may safely fall back to
        send_file. Caption is plain text: send_file's default
        parse_mode=() also sends it unparsed, entities=None."""
        from telethon import utils
        from telethon.tl import functions, types
        client = self.client
        entity = await client.get_input_entity(self.dest_chat_id)
        handle = handle_or_path
        if isinstance(handle, str):
            handle = await client.upload_file(
                handle, file_name=msg.file_name or None)
        force_document = msg.media_kind == "document"
        is_image = utils.is_image(handle)
        if is_image and not force_document:
            media = types.InputMediaUploadedPhoto(handle)
        else:
            attrs, mime = utils.get_attributes(
                handle, attributes=attributes,
                mime_type=msg.mime or None,
                force_document=force_document and not is_image,
                thumb=thumb)
            thumb_handle = (await client.upload_file(thumb)
                            if thumb else None)
            media = types.InputMediaUploadedDocument(
                file=handle, mime_type=mime, attributes=attrs,
                thumb=thumb_handle,
                force_file=force_document and not is_image,
                nosound_video=(True if mime.split("/")[0] == "video"
                               else None))
        request = functions.messages.SendMediaRequest(
            entity, media, message=caption,
            reply_to=types.InputReplyToMessage(dest_topic_id),
            random_id=msg.random_id)
        return request, entity

    async def _raw_dispatch(self, request, entity):
        """Dispatch the prepared SendMediaRequest. From here the
        outcome mapping is identical to send_file: unknown =
        ambiguous, verify/adopt, never a fallback resend."""
        result = await self.client(request)
        get_response = getattr(self.client, "_get_response_message", None)
        if callable(get_response):
            message = get_response(request, result, entity)
            if message is not None:
                return message
        return result

    def _send_file_once(self, dest_topic_id, files, captions, msgs,
                        attributes, thumb=None, allow_raw=True):
        """One grouped/single file send. Returns list of new ids as-is
        (short/partial lists are returned untouched: the engine parks
        and adopts, this adapter never splits an album silently)."""
        client = self._require_client()
        force_dc_port(client, self.dc_port)       # re-assert before upload/copy
        single = not isinstance(files, (list, tuple))
        random_id = msgs[0].random_id if msgs else 0
        kwargs = {"caption": captions, "reply_to": dest_topic_id,
                  "attributes": attributes, "random_id": random_id,
                  "force_document": bool(msgs) and all(
                      m.media_kind == "document" for m in msgs)}
        if thumb is not None:
            kwargs["thumb"] = thumb
        if single and msgs and msgs[0].mime:
            kwargs["mime_type"] = msgs[0].mime
        if single and msgs and msgs[0].file_name:
            kwargs["file_name"] = msgs[0].file_name
        # Raw hook first: the only route that can honour deterministic
        # random_id with real Telethon (high-level send_file cannot).
        raw_hook = getattr(client, "send_media_raw", None)
        if (self.raw_send and allow_raw and single and msgs
                and not callable(raw_hook)):
            # Raw SendMedia commit (opt-in). Prepare is pre-commit:
            # failure falls back to send_file below. Dispatch is the
            # commit: failure maps like send_file, never falls back.
            try:
                request, entity = self._call(
                    self._raw_prepare, dest_topic_id, files, captions,
                    msgs[0], attributes, thumb, phase="download")
            except Exception as exc:
                flood = _flood_seconds(exc)
                if flood is not None:
                    raise FloodWaitError(flood) from None
                self.last_parallel_error = (
                    f"raw_prepare {type(exc).__name__}: "
                    f"{str(exc)[:200]}")
            else:
                try:
                    result = self._call(self._raw_dispatch, request,
                                        entity, phase="send")
                except Exception as exc:
                    raise _map_send_error(exc, phase="send_media_raw") \
                        from None
                return _ids_from_result(result)
        try:
            if callable(raw_hook):
                result = self._call(raw_hook, self.dest_chat_id, files,
                                    phase="send", **kwargs)
            else:
                result = self._call(client.send_file, self.dest_chat_id,
                                    files, phase="send", **kwargs)
        except Exception as exc:
            raise _map_send_error(exc, phase="send_file") from None
        return _ids_from_result(result)

    def _send_text_once(self, dest_topic_id, text, msg=None):
        client = self._require_client()
        force_dc_port(client, self.dc_port)
        kwargs = {"reply_to": dest_topic_id}
        if msg is not None:
            kwargs["random_id"] = msg.random_id
        raw_hook = getattr(client, "send_message_raw", None)
        try:
            if callable(raw_hook):
                result = self._call(raw_hook, self.dest_chat_id, text,
                                    phase="send", **kwargs)
            else:
                result = self._call(client.send_message, self.dest_chat_id,
                                    text, phase="send", **kwargs)
        except Exception as exc:
            raise _map_send_error(exc, phase="send_message") from None
        ids = _ids_from_result(result)
        if not ids:
            raise AmbiguousSendError(
                "text send returned no message id; verify before retry")
        return ids[0]

    # -------------------------------------------------------------------- send
    def send(self, dest_topic_id, msg: SourceMessage, caption: str) -> int:
        """Download + re-upload one message, preserving caption, file
        name, mime and video attributes. Returns the new id only; the
        engine post-send-verifies topic and size."""
        self._check_dest_allowed(dest_topic_id)
        if msg.kind == "text" or msg.media_kind == "text":
            return self._send_text_once(dest_topic_id, caption, msg)
        if msg.kind == "missing" or msg.media_kind in (
                "unknown", "missing", "service", "placeholder"):
            raise DefiniteSendError(
                f"media_kind={msg.media_kind or msg.kind} cannot be sent "
                "as a file; engine placeholder/park route owns this",
                meta={"phase": "classify", "media_kind": msg.media_kind})
        if msg.media_kind == "poll":
            # Polls cannot be recreated from a download; bot copy can.
            raise DefiniteSendError(
                "poll requires bot copy", meta={"phase": "classify",
                                                "media_kind": "poll"})
        with tempfile.TemporaryDirectory(prefix="gori-send-") as directory:
            self._check_disk(directory, msg.size)
            path = self._download_one(msg, directory)
            thumb = self._thumb_for(msg, directory)
            handle = self._parallel_upload_or_none(msg, path)
            ids = self._send_file_once(
                dest_topic_id, handle if handle is not None else path,
                caption, [msg],
                self._attributes_for(msg), thumb=thumb)
        # Temp dir (download + thumb) is always cleaned up above.
        if not ids:
            raise AmbiguousSendError(
                "send returned no message id; verify before any retry")
        return ids[0]

    def send_album(self, dest_topic_id, msgs, captions) -> list:
        """Download all, then ONE grouped send. Partial/short id lists
        return as-is for the engine's adopt/park logic."""
        self._check_dest_allowed(dest_topic_id)
        msgs, captions = list(msgs), list(captions)
        if not msgs:
            return []
        with tempfile.TemporaryDirectory(prefix="gori-album-") as directory:
            self._check_disk(directory, sum(max(m.size or 0, 0) for m in msgs))
            subdirs = []
            for index in range(len(msgs)):
                subdir = os.path.join(directory, str(index))
                os.makedirs(subdir, exist_ok=True)
                subdirs.append(subdir)
            if any(self._parallel_eligible(m.size) for m in msgs):
                # Parts already parallelize each member; members stay
                # sequential so pooled senders are never oversubscribed.
                paths = [self._download_one(msg, subdirs[i])
                         for i, msg in enumerate(msgs)]
            else:
                # Sequential-parts mode: overlap member downloads
                # (bounded 3; each bridges to the same event loop).
                # Order is preserved by index; the grouped commit
                # below is still the single send, so album order and
                # atomicity semantics are unchanged. Any failure is
                # definite (nothing sent) and parks the album whole.
                from concurrent.futures import ThreadPoolExecutor
                paths = [None] * len(msgs)
                with ThreadPoolExecutor(
                        max_workers=min(3, len(msgs))) as pool:
                    futures = [pool.submit(self._download_one, msg,
                                           subdirs[i])
                               for i, msg in enumerate(msgs)]
                    for i, future in enumerate(futures):
                        paths[i] = future.result()
            attributes = [self._attributes_for(m) for m in msgs]
            files = []
            for msg, path in zip(msgs, paths):
                handle = self._parallel_upload_or_none(msg, path)
                files.append(handle if handle is not None else path)
            return self._send_file_once(dest_topic_id, files, captions,
                                        msgs, attributes)

    def send_placeholder(self, dest_topic_id, msg: SourceMessage,
                         text: str) -> int:
        """Dummy DOCUMENT placeholder (Lane A): a small .txt document
        carrying the placeholder caption+marker, so the real file can
        later replace it in place via edit-media at the same topic
        position (order preserved). Ledger settles dead+placeholder
        and kind='placeholder', so site/catalog hide it."""
        self._check_dest_allowed(dest_topic_id)
        token = f"[gori:fp:{msg.fingerprint}]"
        if token not in text:
            suffix = "\n" + token
            text = text[:max(0, 1024 - len(suffix))].rstrip() + suffix
        elif len(text) > 1024:
            # Media caption limit is 1024, not 4096: truncate the
            # body, never the marker/fp token (verify/adopt keys).
            tail = text[text.rfind("[gori:"):]
            text = text[:max(0, 1024 - len(tail) - 1)].rstrip() \
                + "\n" + tail
        with tempfile.TemporaryDirectory(
                prefix="gori-placeholder-") as directory:
            path = os.path.join(
                directory, f"placeholder-{msg.old_msg_id}.txt")
            with open(path, "w", encoding="utf-8") as fh:
                fh.write(text + "\n")
            # Dummy identity, not the source file's: .txt name/mime,
            # force_document; random_id stays msg's (dedupe).
            import dataclasses
            dummy = dataclasses.replace(
                msg, file_name=f"placeholder-{msg.old_msg_id}.txt",
                mime="text/plain", media_kind="document")
            # Placeholder commit stays on the pilot-proven send_file
            # path even when raw_send is on (order-critical dummy).
            ids = self._send_file_once(
                dest_topic_id, path, text, [dummy], None, allow_raw=False)
        if not ids:
            raise AmbiguousSendError(
                "placeholder send returned no message id; "
                "verify before any retry")
        return ids[0]

    def _drop_edit_prepared(self):
        prep, self._edit_prepared = self._edit_prepared, None
        if prep:
            shutil.rmtree(prep["directory"], ignore_errors=True)

    def edit_placeholder(self, dest_topic_id, new_msg_id, msg,
                         caption: str) -> int:
        """Replace a dummy placeholder's media in place with the real
        file (slot mode). Direct-by-id commit: client.edit_message
        on the EXISTING dummy id only -- no search_dest, no topic
        list, no verify read in here (slot engine verifies direct
        get_message(new_msg_id) pre/post). Destination order cannot
        move and an ambiguous outcome can be verified/retried on
        the same id without ever duplicating a message.

        Flood shape (shards 2/3, >10 waits, FloodPark): the flood
        is not a search -- it is this method's own legs. Download
        (parallel GetFile parts), thumb download, parallel upload
        (SaveBigFilePart parts) and the edit commit can each flood,
        and the old TemporaryDirectory body meant EVERY engine
        FloodWait retry re-ran all of them: re-download + re-thumb
        + re-upload the whole file to retry one edit_message, each
        leg re-flooding the account/dest. Prepared state is now
        cached (single entry, keyed by dest+dummy+source+size):
        a flood after download retries upload/edit from the local
        file, a flood after parallel upload retries ONLY the edit
        commit with the same InputFile(Big) handle (server rejected
        the edit, handle unconsumed), thumb is fetched at most
        once. Success / definite / ambiguous drops the cache (an
        ambiguous edit is verified direct-by-id by the engine
        before any retry, which then re-prepares cleanly). The
        engine still bounds total waits (10) and cumulative sleep;
        this only stops each wait costing a whole file transfer.
        Sequential path (no parallel handle): Telethon re-uploads
        internally on edit retry, but download/thumb/search/verify
        are still never repeated.

        Author rule: Telegram requires the message author to edit
        (MESSAGE_AUTHOR_REQUIRED) and edits expire ~48h after
        creation in groups (MESSAGE_EDIT_TIME_EXPIRED); both map to
        DefiniteSendError via _map_send_error hints. The slot engine
        guarantees creator == editor shard and refuses late starts.
        """
        self._check_dest_allowed(dest_topic_id)
        if isinstance(new_msg_id, bool) \
                or not isinstance(new_msg_id, int) or new_msg_id <= 0:
            raise DefiniteSendError(
                f"edit_placeholder bad new_msg_id {new_msg_id!r}",
                meta={"phase": "edit"})
        if msg.kind != "media" or msg.media_kind in (
                "unknown", "missing", "service", "placeholder",
                "poll", "photo", "sticker", "voice", "text"):
            raise DefiniteSendError(
                f"media_kind={msg.media_kind or msg.kind} cannot "
                "replace a document dummy via edit",
                meta={"phase": "classify", "media_kind": msg.media_kind})
        client = self._require_client()
        edit = getattr(client, "edit_message", None)
        if not callable(edit):
            raise DefiniteSendError(
                "client has no edit_message; slot mode unavailable",
                meta={"phase": "edit"})
        key = (dest_topic_id, new_msg_id, msg.topic_root,
               msg.old_msg_id, msg.size, msg.file_name)
        prep = self._edit_prepared
        if prep is not None and (prep["key"] != key or (
                prep["path"] is not None and not (
                    os.path.exists(prep["path"]) and (
                        not msg.size or os.path.getsize(
                            prep["path"]) == msg.size)))):
            self._drop_edit_prepared()
            prep = None
        if prep is None:
            prep = {"key": key,
                    "directory": tempfile.mkdtemp(
                        prefix="gori-edit-"),
                    "path": None, "thumb": None, "thumb_done": False,
                    "handle": None, "upload_done": False}
            self._edit_prepared = prep
        try:
            if prep["path"] is None:
                self._check_disk(prep["directory"], msg.size)
                prep["path"] = self._download_one(
                    msg, prep["directory"])
            if not prep["thumb_done"]:
                prep["thumb"] = self._thumb_for(
                    msg, prep["directory"])
                prep["thumb_done"] = True
            if not prep["upload_done"]:
                prep["handle"] = self._parallel_upload_or_none(
                    msg, prep["path"])
                prep["upload_done"] = True
            force_dc_port(client, self.dc_port)
            kwargs = {
                "text": caption,
                "file": (prep["handle"] if prep["handle"] is not None
                         else prep["path"]),
                "attributes": self._attributes_for(msg),
                "force_document": msg.media_kind == "document",
                "parse_mode": (),
            }
            if prep["thumb"] is not None:
                kwargs["thumb"] = prep["thumb"]
            if msg.media_kind in ("video", "animation"):
                kwargs["supports_streaming"] = msg.supports_streaming
            try:
                result = self._call(
                    edit, self.dest_chat_id, new_msg_id,
                    phase="send", **_supported_kwargs(edit, kwargs))
            except Exception as exc:
                raise _map_send_error(exc, phase="edit_message") \
                    from None
        except FloodWaitError:
            raise      # keep prepared download/handle for the retry
        except BaseException:
            self._drop_edit_prepared()
            raise
        ids = _ids_from_result(result)
        self._drop_edit_prepared()
        if ids and ids[0] != new_msg_id:
            raise AmbiguousSendError(
                f"edit returned id {ids[0]} != placeholder "
                f"{new_msg_id}; verify before any retry")
        return new_msg_id

    # ---------------------------------------------------------------- bot copy
    def bot_copy(self, dest_topic_id, msg: SourceMessage,
                 caption: str) -> int:
        """Bot API copyMessage: no 2GB ceiling, caption override carries
        the marker. meta is ALWAYS a dict (self.last_bot_meta and every
        DefiniteSendError.meta) so build_payload can never crash on it."""
        self._check_dest_allowed(dest_topic_id)
        force_dc_port(self.client, self.dc_port)
        payload = {"chat_id": self.dest_chat_id,
                   "from_chat_id": self.source_chat_id,
                   "message_id": msg.old_msg_id,
                   "message_thread_id": dest_topic_id}
        if msg.kind == "media":
            payload["caption"] = caption
        meta = {"phase": "bot_copy", "old_msg_id": msg.old_msg_id,
                "size": msg.size, "duration": msg.duration,
                "width": msg.width, "height": msg.height,
                "mime": msg.mime, "media_kind": msg.media_kind}
        self.last_bot_meta = dict(meta)
        if self.bot_client is None:
            raise DefiniteSendError(
                "no bot client configured for copyMessage",
                meta=dict(meta))
        try:
            result = self._invoke_bot(payload)
        except Exception as exc:
            raise self._map_bot_error(exc, meta) from None
        # Bot API envelope: {ok, result:{message_id}} / {ok:false,...}
        if isinstance(result, dict) and result.get("ok") is False:
            error_code = _as_int(result.get("error_code"))
            params = result.get("parameters") or {}
            retry_after = params.get("retry_after") if isinstance(
                params, dict) else None
            if error_code == 429 and retry_after is not None:
                raise FloodWaitError(float(retry_after))
            raise DefiniteSendError(
                f"bot copyMessage failed ({error_code}): "
                f"{str(result.get('description') or '')[:200]}",
                meta={**meta, "error_code": error_code,
                      "description": str(
                          result.get("description") or "")[:200]})
        ids = _ids_from_result(result)
        if not ids:
            raise AmbiguousSendError(
                "bot copyMessage returned no message id; verify before "
                "any retry")
        self.last_bot_meta = {**meta, "new_msg_id": ids[0]}
        return ids[0]

    def _invoke_bot(self, payload):
        bot = self.bot_client
        func = None
        for name in ("copy_message", "copyMessage"):
            if callable(getattr(bot, name, None)):
                func = getattr(bot, name)
                break
        if func is not None:
            kwargs = {"chat_id": payload["chat_id"],
                      "from_chat_id": payload["from_chat_id"],
                      "message_id": payload["message_id"],
                      "message_thread_id": payload["message_thread_id"]}
            if "caption" in payload:
                kwargs["caption"] = payload["caption"]
            if inspect.iscoroutinefunction(func):
                return self._call(func, phase="send",
                                  timeout=self.bot_timeout, **kwargs)
            return func(**_supported_kwargs(func, kwargs))
        if callable(bot):
            # HTTP callable injection: one payload dict in, dict/int out.
            if inspect.iscoroutinefunction(bot):
                return self._call(bot, payload, phase="send",
                                  timeout=self.bot_timeout)
            return bot(payload)
        for name in ("post", "request", "call"):
            func = getattr(bot, name, None)
            if callable(func):
                return func("copyMessage", payload)
        raise DefiniteSendError("bot client has no copyMessage route",
                                meta={"phase": "bot_copy"})

    def _map_bot_error(self, exc, meta):
        if isinstance(exc, (AmbiguousSendError, FloodWaitError)):
            return exc
        if isinstance(exc, DefiniteSendError):
            if not isinstance(exc.meta, dict):
                exc.meta = dict(meta)
            return exc
        flood = _flood_seconds(exc)
        if flood is not None:
            return FloodWaitError(flood)
        error_code = _as_int(getattr(exc, "error_code", None)
                             or getattr(exc, "status_code", None)
                             or getattr(exc, "status", None))
        if error_code == 429:
            retry = getattr(exc, "retry_after", None)
            return FloodWaitError(float(retry) if retry else 60.0)
        if error_code:      # definite Bot API rejection: nothing copied
            return DefiniteSendError(
                f"bot copyMessage failed ({error_code}): "
                f"{str(exc)[:200]}",
                meta={**meta, "error_code": error_code,
                      "description": str(exc)[:200]})
        if isinstance(exc, (TimeoutError, ConnectionError, OSError)):
            return AmbiguousSendError(
                f"bot copyMessage outcome unknown "
                f"({type(exc).__name__}); verify before any retry")
        name = type(exc).__name__.lower()
        if "timeout" in name or "connection" in name or "network" in name:
            return AmbiguousSendError(
                f"bot copyMessage outcome unknown "
                f"({type(exc).__name__}); verify before any retry")
        return DefiniteSendError(
            f"bot copyMessage failed ({type(exc).__name__}: "
            f"{str(exc)[:200]})",
            meta={**meta, "error_type": type(exc).__name__})

    # ------------------------------------------------------------------ topics
    def find_topics(self, title: str) -> list:
        """Dest topic ids with exactly this (renamed) title. Title is a
        search aid only; the engine refuses adoption without identity
        proof, and so does this adapter."""
        client = self._require_client()
        wanted = self._effective_title(title)
        topics = self._list_forum_topics()
        return [tid for tid, ttitle, _closed, _rand in topics
                if ttitle == wanted]

    def find_topic_by_random_id(self, random_id: int):
        """Identity proof for our own crash-interrupted topic create.
        Returns the dest topic id ONLY when proven (this process created
        it, the client echoes it, or a listed topic carries the
        random_id); otherwise None -- never guess by title."""
        if random_id in self._topic_by_random:
            return self._topic_by_random[random_id]
        client = self.client
        if client is not None:
            func = getattr(client, "find_topic_by_random_id", None)
            if callable(func):
                try:
                    result = self._call(func, random_id, phase="read")
                except Exception:
                    return None
                if isinstance(result, int) and result > 0:
                    return result
                return None
            try:
                for tid, _title, _closed, rand in self._list_forum_topics():
                    if rand is not None and rand == random_id:
                        return tid
            except Exception:
                return None
        return None

    def create_topic(self, title: str, random_id: int) -> int:
        """Create a dest forum topic with the deterministic random_id
        passed through, so a crash retry echoes the same topic instead
        of minting a split duplicate."""
        if random_id in self._topic_by_random:
            return self._topic_by_random[random_id]
        client = self._require_client()
        force_dc_port(client, self.dc_port)
        wanted = self._effective_title(title)
        result = None
        for name in ("create_forum_topic", "create_topic"):
            func = getattr(client, name, None)
            if not callable(func):
                continue
            params = list(inspect.signature(func).parameters)
            kwargs = {"title": wanted, "random_id": random_id}
            try:
                if params and params[0] in ("title", "name"):
                    result = self._call(func, phase="send", **kwargs)
                else:
                    result = self._call(func, self.dest_chat_id,
                                        phase="send", **kwargs)
            except Exception as exc:
                raise _map_send_error(exc, phase="create_topic") from None
            break
        if result is None:
            result = self._create_topic_raw(wanted, random_id)
        topic_id = _extract_topic_id(result)
        if not topic_id:
            raise AmbiguousSendError(
                "create_topic returned no topic id; verify by random_id "
                "before creating another")
        self._topic_by_random[random_id] = topic_id
        return topic_id

    def _create_topic_raw(self, title, random_id):
        """Raw CreateForumTopicRequest. Needs live proof: Updates
        extraction and random_id echo behaviour are unproven offline."""
        from telethon.tl import functions  # lazy: telethon may be absent
        client = self._require_client()
        request = functions.channels.CreateForumTopicRequest(
            channel=self.dest_chat_id, title=title, random_id=random_id)
        try:
            return self._call(client, request, phase="send")
        except Exception as exc:
            raise _map_send_error(exc, phase="create_topic") from None

    def _list_forum_topics(self):
        """[(topic_id, title, closed, random_id)] via high-level client
        methods when present, else raw GetForumTopicsRequest paging."""
        client = self._require_client()
        force_dc_port(client, self.dc_port)
        for name in ("get_forum_topics", "list_topics", "find_topics"):
            func = getattr(client, name, None)
            if not callable(func):
                continue
            try:
                if name == "find_topics":
                    continue    # title-filtered; not a full listing
                result = self._call(func, self.dest_chat_id, phase="read")
            except TypeError:
                result = self._call(func, phase="read")
            return [_topic_tuple(t) for t in _as_list(result)
                    if _topic_tuple(t)[0]]
        return self._list_forum_topics_raw()

    def _list_forum_topics_raw(self):
        from telethon.tl import functions  # lazy import, live-proof gap
        client = self._require_client()
        topics, offset_topic, offset_id = [], 0, 0
        for _page in range(20):
            request = functions.channels.GetForumTopicsRequest(
                channel=self.dest_chat_id, offset_date=0,
                offset_id=offset_id, offset_topic=offset_topic, limit=100)
            result = self._call(client, request, phase="read")
            batch = [_topic_tuple(t)
                     for t in _as_list(_get(result, "topics"))]
            batch = [t for t in batch if t[0]]
            if not batch:
                break
            topics.extend(batch)
            if len(batch) < 100:
                break
            offset_topic = batch[-1][0]
            offset_id = batch[-1][0]
        return topics

    # ------------------------------------------------------------------ delete
    def delete_messages(self, dest_topic_id, new_msg_ids) -> dict:
        """Delete in the DEST chat only, then re-fetch and report only
        ids confirmed gone. Unconfirmed ids are simply absent from
        confirmed_gone (repair must not assume)."""
        client = self._require_client()
        ids = [int(i) for i in new_msg_ids]
        if not ids:
            return {"confirmed_gone": []}
        force_dc_port(client, self.dc_port)
        try:
            self._call(client.delete_messages, self.dest_chat_id, ids,
                       phase="read")
        except Exception as exc:
            flood = _flood_seconds(exc)
            if flood is not None:
                raise FloodWaitError(flood) from None
            raise
        remaining = set()
        for msg in self._get_messages(self.dest_chat_id, ids):
            if msg is None:
                continue
            if _get(msg, "deleted") is True:
                continue
            if "messageempty" in type(msg).__name__.lower():
                continue
            remaining.add(_as_int(_get(msg, "id")))
        return {"confirmed_gone": [i for i in ids if i not in remaining]}


def _as_list(result):
    if result is None:
        return []
    if isinstance(result, (list, tuple)):
        return list(result)
    topics = _get(result, "topics")
    if topics is not None:
        return list(topics)
    return [result]


def _topic_tuple(topic):
    if isinstance(topic, (list, tuple)) and topic:
        tid = _as_int(topic[0])
        title = topic[1] if len(topic) > 1 else ""
        return (tid, title if isinstance(title, str) else "", False, None)
    tid = _as_int(_get(topic, "id", "topic_id", "message_id"))
    title = _get(topic, "title", "name") or ""
    closed = _get(topic, "closed", "is_closed")
    rand = _get(topic, "random_id")
    return (tid, title if isinstance(title, str) else "",
            bool(closed) if isinstance(closed, bool) else False,
            rand if isinstance(rand, int) else None)


def _extract_topic_id(result, _depth=0):
    if isinstance(result, int) and not isinstance(result, bool):
        return result if result > 0 else None
    if result is None or _depth > 4:
        return None
    if isinstance(result, dict):
        for key in ("topic_id", "message_thread_id", "id", "message_id"):
            if isinstance(result.get(key), int) and result[key] > 0:
                return result[key]
        for value in result.values():
            found = _extract_topic_id(value, _depth + 1)
            if found:
                return found
        return None
    if isinstance(result, (list, tuple)):
        for item in result:
            found = _extract_topic_id(item, _depth + 1)
            if found:
                return found
        return None
    # ForumTopic-like object (has a title): its id IS the topic id.
    if _get(result, "title") is not None:
        tid = _as_int(_get(result, "id", "topic_id"))
        return tid or None
    # Message whose action created the topic: message id is topic root.
    action = _get(result, "action")
    if action is not None and "topiccreate" in type(action).__name__.lower():
        return _as_int(_get(result, "id")) or None
    for attr in ("updates", "messages", "message"):
        child = _get(result, attr)
        if child is not None:
            found = _extract_topic_id(child, _depth + 1)
            if found:
                return found
    return None


def _ids_from_result(result):
    """Message / [Message] / dict envelope / int -> [new_msg_id, ...]."""
    if result is None:
        return []
    if isinstance(result, bool):
        return []
    if isinstance(result, int):
        return [result] if result > 0 else []
    if isinstance(result, dict):
        inner = result.get("result", result)
        if inner is not result:
            return _ids_from_result(inner)
        for key in ("message_id", "id", "new_msg_id"):
            if isinstance(result.get(key), int) and result[key] > 0:
                return [result[key]]
        return []
    if isinstance(result, (list, tuple)):
        ids = []
        for item in result:
            ids.extend(_ids_from_result(item))
        return ids
    mid = _get(result, "id", "message_id")
    return [mid] if isinstance(mid, int) and mid > 0 else []


def _default_bot_http(bot_token):
    """Bot API copyMessage over HTTPS. The token lives only in this
    closure; errors are scrubbed so it can never reach a log."""
    def _post(payload):
        request = urllib.request.Request(
            f"https://api.telegram.org/bot{bot_token}/copyMessage",
            data=json.dumps(payload).encode("utf-8"),
            headers={"Content-Type": "application/json"}, method="POST")
        try:
            with urllib.request.urlopen(request, timeout=120) as response:
                return json.loads(response.read().decode("utf-8"))
        except urllib.error.HTTPError as exc:
            try:
                return json.loads(exc.read().decode("utf-8"))
            except Exception:
                raise ConnectionError(
                    "bot api http error; outcome unknown") from None
        except Exception:
            raise ConnectionError(
                "bot api connection failed; outcome unknown") from None
    return _post
