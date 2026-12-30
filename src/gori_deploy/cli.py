"""Entrypoint CLI for the fixed Gori died migration engine.

Dry-run is the DEFAULT and needs no env, no network, no session: with
--plan-json it prints that plan file; without one it prints an empty
plan marked live-read-required (pending is unknown offline -- there is
no baked-in snapshot; a real count needs a live Turso read) and exits 0. A real run needs
BOTH --execute and GORI_EXECUTE_CONFIRM=1 in the environment (the
workflow sets the latter only when dry_run=false was chosen), plus
every required secret NAME present and EXPECTED_DB_EPOCH set (the
split-brain guard: asserted against the ledger before any claim and
passed to the engine, which re-asserts in process; missing/blank =
config exit 4, mismatch = fencing exit 3). Secret values are never
printed.

One process = one shard = one Telegram session. The workflow maps
TELEGRAM_SESSION_<shard> into TELEGRAM_SESSION for that job only.
Budget (45m) is strictly below lease (60m); validated at startup.
Exit codes: 0 ok/dry-run, 2 parked (head-of-line, other topics may
continue next wave), 3 loop alarm / fencing / lease lost, 4 config.

B2 seam rules (pre-start audit): the manifest is registered from the
ledger's pending ids BEFORE fetch, fetched ids are compared against
requested ids, and the first absent/wrong-topic id parks the topic at
that head -- only the strict prefix before it is processed, never
past it. Batches never split a grouped_id album. Guard/completeness
excess is judged against full-topic expected counts, so a slice
smaller than the topic does not false-alarm on settled repeats, and
pending beyond the slice is not-done, not an alarm. Discovery:
--discover-plan <snapshot.json> prints the pure diff plan and writes
nothing; --discover-live scans the source incrementally (snapshot.py)
and prints the redacted report with writes=0, and only
--discover-live --discover-apply writes, gated by
GORI_DISCOVERY_APPLY_CONFIRM=1 + EXPECTED_DB_EPOCH (asserted before
the scan) + the dispatch lock around apply. Discovery is never wired
into --execute; the daily workflow runs discovery, then a separate
copy-wave step in the same job (same shard-0 session, sequential).
"""
from __future__ import annotations

import argparse
import hashlib
import json
import os
import re
import signal
import sys
import threading
import time

REQUIRED_ENV = ("TELEGRAM_SESSION", "TELEGRAM_API_ID", "TELEGRAM_API_HASH",
                "OLD_CHAT_ID", "NEW_CHAT_ID", "TURSO_URL", "TURSO_DB_TOKEN")
OPTIONAL_ENV = ("BOT_TOKEN",)  # bot-copy fallback; absent = disabled

# No baked-in pending snapshot: counts go stale the moment a wave
# runs. Dry-run without --plan-json is an empty, live-read-required
# plan (see load_plan); --execute always re-reads Turso live.


# --- Log redaction (B6, public repo) ---------------------------------
# Actions logs on a public repo are world-readable, so log() itself
# scrubs: secret-looking values/patterns, live env secret values, and
# course content fields (caption/filename/title/message/text/note are
# hashed, never printed). Callers still must not pass secret values;
# this is the second line of defence, not permission to log them.
_SENSITIVE_KEY = re.compile(
    r"(?i)(token|secret|password|passwd|api[_-]?hash|authorization|"
    r"cookie|credential|private[_-]?key|session(?!_env))")
_CONTENT_KEY = re.compile(
    r"(?i)^(caption|file_?name|title|message|text|note|body)$")
_SECRET_ENV_NAME = re.compile(
    r"(?i)(TOKEN|SESSION|SECRET|PASSWORD|API_HASH|CREDENTIAL)")
_LOG_PATTERNS = (
    re.compile(r"\b\d{6,}:[A-Za-z0-9_-]{30,}\b"),           # bot token
    re.compile(r"\beyJ[A-Za-z0-9_-]+\.[A-Za-z0-9_-]+\.[A-Za-z0-9_-]+\b"),  # JWT
    re.compile(r"(?i)\bBearer\s+\S+"),
    re.compile(r"(?i)\b(token|session|secret|password|api[_-]?hash|"
               r"authorization)\s*[:=]\s*\S+"),
    re.compile(r"://[^/\s:@]+:[^/\s@]+@"),                  # URL creds
    re.compile(r"\b[0-9a-fA-F]{32,}\b"),                     # long hex
    re.compile(r"\b[A-Za-z0-9+/_-]{40,}={0,2}\b"),           # long b64-ish
)
_MAX_LOG_STR = 300


_FILENAME_IN_TEXT = re.compile(
    r"[^\s\"']+\.(?:mp4|mkv|avi|mov|webm|pdf|zip|rar|mp3|m4a|ogg|"
    r"jpg|jpeg|png|webp|gif|txt|docx?|xlsx?|pptx?)\b", re.I)


def _scrub_log_text(text):
    text = str(text)
    # Filenames embedded in free text (errors/reasons) are hashed too.
    text = _FILENAME_IN_TEXT.sub(
        lambda m: "<file sha256:%s>" % hashlib.sha256(
            m.group(0).encode("utf-8", "replace")).hexdigest()[:12],
        text)
    for name, value in os.environ.items():
        if (value and len(value) >= 8
                and _SECRET_ENV_NAME.search(name)):
            text = text.replace(value, "<redacted>")
    for pat in _LOG_PATTERNS:
        text = pat.sub("<redacted>", text)
    if len(text) > _MAX_LOG_STR:
        digest = hashlib.sha256(text.encode("utf-8", "replace")).hexdigest()
        text = text[:_MAX_LOG_STR] + f"…<truncated sha256:{digest[:12]}>"
    return text


def redact_log_value(value, key=""):
    """Return a log-safe copy of value (recursive for dict/list)."""
    if key and _SENSITIVE_KEY.search(str(key)):
        return "<redacted>"
    if isinstance(value, dict):
        return {str(k): redact_log_value(v, str(k))
                for k, v in value.items()}
    if isinstance(value, (list, tuple)):
        return [redact_log_value(v, key) for v in value]
    if isinstance(value, str):
        if key and _CONTENT_KEY.match(str(key)):
            digest = hashlib.sha256(
                value.encode("utf-8", "replace")).hexdigest()
            return f"<{key} sha256:{digest[:12]} len={len(value)}>"
        return _scrub_log_text(value)
    if value is None or isinstance(value, (bool, int, float)):
        return value
    return _scrub_log_text(str(value))


def log(event, **fields):
    """Structured log line, redacted for public-repo Actions logs."""
    safe = {k: redact_log_value(v, k) for k, v in fields.items()}
    print(json.dumps({"ts": round(time.time(), 3),
                      "event": _scrub_log_text(event), **safe},
                     sort_keys=True), flush=True)


def build_parser():
    p = argparse.ArgumentParser(prog="gori-deploy")
    p.add_argument("--shard", default="manual",
                   help="0-4 or manual (one session per process)")
    p.add_argument("--execute", action="store_true",
                   help="real run; default is dry-run")
    p.add_argument("--dry-run", action="store_true",
                   help="explicit dry-run (the default)")
    p.add_argument("--pilot", type=int, default=0,
                   help="process at most N pending messages (0 = all)")
    p.add_argument("--topic", type=int, default=0,
                   help="only this topic_root (0 = all pending topics)")
    p.add_argument("--batch-size", type=int, default=100)
    p.add_argument("--budget-minutes", type=float, default=45.0)
    p.add_argument("--max-wave-gb", type=float, default=0.0,
                   help="wave byte budget in GiB (0=unlimited; engine stops before exceeding, resume next wave)")
    p.add_argument("--max-album-gb", type=float, default=0.0,
                   help="album byte cap in GiB (0=unlimited; over-cap album parks whole)")
    p.add_argument("--lease-minutes", type=float, default=60.0)
    p.add_argument("--continuous", action="store_true",
                   help="backfill mode: refresh claimable topic list "
                        "and keep claiming distinct topics until the "
                        "budget deadline or no claimable/progress; "
                        "requires --pilot 0, no --topic, shard 0-4")
    p.add_argument("--alarm-excess", type=int, default=10,
                   help="guard duplicate-excess alarm threshold "
                        "(operator override for legacy-duplicate "
                        "dest topics; requires --topic and --pilot)")
    p.add_argument("--placeholder-head", type=int, action="append",
                   default=[], metavar="OLD_MSG_ID",
                   help="operator-approved placeholder for this exact "
                        "old_msg_id only (undownloadable source; "
                        "requires --topic and --pilot)")
    p.add_argument("--slot-phase", default="",
                   choices=("", "reserve", "work", "rollback"),
                   help="placeholder-slot phase (default off; requires "
                        "GORI_SLOT_MODE=1, --topic, --pilot, shard 0-4)")
    p.add_argument("--slot-batch-id", default="",
                   help="slot batch id (required with --slot-phase)")
    p.add_argument("--plan-json", default="",
                   help="dry-run plan file (list of topic dicts)")
    p.add_argument("--session-env", default="TELEGRAM_SESSION",
                   help="env NAME holding this shard's StringSession")
    p.add_argument("--discover-plan", default="", metavar="SNAPSHOT_JSON",
                   help="print discovery plan from a snapshot JSON "
                        "(source_topics/source_messages/ledger_topics/"
                        "ledger_uploads); writes NOTHING, no env/network")
    p.add_argument("--discover-live", action="store_true",
                   help="live daily discovery: scan source topics "
                        "incrementally, print the redacted plan "
                        "report, writes=0 unless --discover-apply")
    p.add_argument("--discover-apply", action="store_true",
                   help="apply the live discovery plan (requires "
                        "--discover-live, GORI_DISCOVERY_APPLY_CONFIRM=1 "
                        "and EXPECTED_DB_EPOCH; epoch asserted before "
                        "the scan, dispatch lock held around apply)")
    return p


def validate_args(args):
    if args.shard not in ("0", "1", "2", "3", "4", "manual"):
        return f"invalid shard {args.shard!r} (want 0-4 or manual)"
    if args.pilot < 0 or args.batch_size < 1 or args.batch_size > 500:
        return "pilot must be >=0 and batch-size 1..500"
    if args.budget_minutes <= 0 or args.lease_minutes <= 0:
        return "budget/lease minutes must be > 0"
    if getattr(args, "max_wave_gb", 0) < 0 or getattr(args, "max_album_gb", 0) < 0:
        return "max-wave-gb/max-album-gb must be >= 0"
    if args.budget_minutes >= args.lease_minutes:
        return (f"budget {args.budget_minutes}m must be < lease "
                f"{args.lease_minutes}m (old system: 48 > 40)")
    if args.execute and args.dry_run:
        return "--execute and --dry-run are mutually exclusive"
    if getattr(args, "continuous", False):
        if args.shard not in ("0", "1", "2", "3", "4"):
            return "--continuous requires --shard 0-4 (one session)"
        if args.pilot or args.topic:
            return "--continuous requires --pilot 0 and no --topic"
        if getattr(args, "slot_phase", "") or \
                getattr(args, "placeholder_head", None):
            return "--continuous cannot combine with slot/placeholder"
    if getattr(args, "alarm_excess", 10) != 10 and (
            not args.topic or not args.pilot
            or args.alarm_excess < 0):
        return ("--alarm-excess override requires --topic, "
                "--pilot >= 1 and value >= 0")
    ph = getattr(args, "placeholder_head", []) or []
    if ph and (not args.topic or not args.pilot
               or any(i <= 0 for i in ph)):
        return ("--placeholder-head requires --topic, --pilot >= 1 "
                "and positive old_msg_ids")
    slot_phase = getattr(args, "slot_phase", "") or ""
    if slot_phase:
        from gori_fixed.slots import valid_batch_id
        if args.shard not in ("0", "1", "2", "3", "4"):
            return "--slot-phase requires --shard 0-4 (one session)"
        if not args.topic or not args.pilot or args.pilot > 50:
            return ("--slot-phase requires --topic and --pilot 1..50 "
                    "(batch must finish edits inside 48h expiry)")
        if not valid_batch_id(getattr(args, "slot_batch_id", "")):
            return "--slot-phase requires a valid --slot-batch-id"
        if getattr(args, "placeholder_head", None):
            return "--slot-phase cannot combine with --placeholder-head"
    if getattr(args, "discover_plan", "") and args.execute:
        return "--discover-plan is plan-only and cannot combine with --execute"
    if getattr(args, "discover_live", False):
        if args.execute:
            return ("--discover-live cannot combine with --execute "
                    "(discovery and the copy wave are separate steps)")
        if getattr(args, "slot_phase", ""):
            return "--discover-live cannot combine with --slot-phase"
        if getattr(args, "discover_plan", ""):
            return "--discover-live cannot combine with --discover-plan"
        if getattr(args, "placeholder_head", None):
            return "--discover-live cannot combine with --placeholder-head"
    if getattr(args, "discover_apply", False) \
            and not getattr(args, "discover_live", False):
        return "--discover-apply requires --discover-live"
    if getattr(args, "discover_apply", False) and args.dry_run:
        return "--discover-apply cannot combine with --dry-run"
    return ""


def load_plan(args):
    if args.plan_json:
        with open(args.plan_json, encoding="utf-8") as fh:
            plan = json.load(fh)
        source = f"plan file {args.plan_json}"
    else:
        # Empty plan, honestly labelled: pending is a live Turso fact,
        # never a constant in this file.
        plan, source = [], ("live-read-required (no --plan-json; "
                            "dry-run reads no Turso/Telegram, "
                            "pending unknown)")
    if args.topic:
        plan = [t for t in plan if t["topic_root"] == args.topic]
    return plan, source


def dry_run(args):
    plan, source = load_plan(args)
    total = sum(t["pending"] for t in plan)
    shown = min(total, args.pilot) if args.pilot else total
    log("dry_run_plan", shard=args.shard, session_env=args.session_env,
        plan_source=source, topics=len(plan), pending_total=total,
        pilot=args.pilot, would_process=shown,
        batch_size=args.batch_size, budget_minutes=args.budget_minutes,
        lease_minutes=args.lease_minutes, sends=0, writes=0)
    for t in plan:
        first = t.get("first_old_msg_id")
        log("dry_run_topic", topic_root=t["topic_root"],
            dest_topic_id=t.get("dest_topic_id"), title=t.get("title", ""),
            pending=t["pending"], first_old_msg_id=first,
            last_old_msg_id=t.get("last_old_msg_id"),
            cursor=t.get("cursor"), note=t.get("note", ""))
    if getattr(args, "slot_phase", ""):
        log("dry_run_slot", phase=args.slot_phase,
            batch_id=args.slot_batch_id, shard=args.shard,
            topic=args.topic, pilot=args.pilot, sends=0, writes=0)
        print(f"DRY-RUN SLOT: phase={args.slot_phase} "
              f"batch={args.slot_batch_id} shard={args.shard} "
              f"topic={args.topic} pilot={args.pilot}. "
              "No sends, no writes, no session used.")
        return 0
    if not plan and not args.plan_json:
        print("DRY-RUN live-read-required: empty plan, pending unknown "
              "offline; pass --plan-json <file> for an offline plan or "
              "run a live read. Nothing was read, sent or written.")
    print(f"DRY-RUN: shard={args.shard} session_env={args.session_env} "
          f"topics={len(plan)} pending={total} would_process={shown} "
          f"(pilot={args.pilot or 'all'}, batch={args.batch_size}). "
          "No sends, no writes, no session used.")
    return 0


# --- B2 seam helpers ---------------------------------------------------
ALBUM_LOOKAHEAD = 11    # pending ids fetched past the cap to see an
                        # album straddling the pilot/window boundary
ALBUM_MAX_ITEMS = 100   # sanity cap: a grouped run larger than this
                        # parks, never splits and never bulk-sends

# Continuous backfill fetch discipline (2026-12-30 live failure:
# 500-id windows in batch-100 getMessages flooded, every shard
# parked the same topic heads, rounds processed 0). Small window,
# small batches (workflow passes --batch-size 25), paced batches,
# and fetch FloodWait sleeps in place + retries the SAME batch
# instead of parking the head for all four shards to re-flood.
CONTINUOUS_WINDOW = 50        # pending ids per fetch/process window
FETCH_PACE_SECONDS = 1.5      # min gap between fetch batches
FETCH_FLOOD_MAX_WAIT = 600.0  # total in-place flood sleep per window
CONTINUOUS_WAIT_CAP = 600.0   # max sleep between zero-progress rounds
CONTINUOUS_WAIT_DEFAULT = 300.0


def rotation_offset(shard_i, count, shards=4):
    """Spread shard starting points across the topic list.

    Old rot=shard_i % len offset shards by 1, so 4 shards marched
    the same sequence one step apart and collided on the same
    heads. (shard-1)*count//shards gives distinct starts among
    the ~10 pending topics (count=10 -> 0, 2, 5, 7)."""
    if count <= 1:
        return 0
    return ((int(shard_i) - 1) % shards) * count // shards


def rotate_entries(entries, shard_i):
    entries = list(entries)
    rot = rotation_offset(shard_i, len(entries))
    return entries[rot:] + entries[:rot]


def fetch_window(transport, topic_root, window_ids, batch_size,
                 deadline, pace=0.0, sleep=time.sleep, now=time.time,
                 max_flood_wait=FETCH_FLOOD_MAX_WAIT):
    """Fetch one window in paced batches; FloodWait sleeps in place.

    On FloodWaitError: sleep seconds+5 and retry the SAME batch,
    up to max_flood_wait total sleep for the window and never past
    the deadline; only then re-raise so the caller parks the head.
    No send has happened for this window, so retrying the fetch is
    always duplicate-safe. Returns (fetched, missing_ids, wrong_ids).
    """
    from gori_fixed.models import FloodWaitError
    fetched, missing_ids, wrong_ids = [], [], []
    detailed = getattr(transport, "fetch_source_messages_detailed",
                       None)
    waited = 0.0
    first_batch = True
    for i in range(0, len(window_ids), batch_size):
        part = window_ids[i:i + batch_size]
        if pace and not first_batch:
            sleep(min(pace, max(0.0, deadline - now())))
        first_batch = False
        while True:
            try:
                if callable(detailed):
                    got = detailed(topic_root, part)
                    fetched += got.get("messages") or []
                    missing_ids += got.get("missing") or []
                    wrong_ids += got.get("wrong_topic") or []
                else:
                    fetched += transport.fetch_source_messages(
                        topic_root, part)
                break
            except FloodWaitError as exc:
                wait = float(exc.seconds) + 5.0
                if (waited + wait > max_flood_wait
                        or now() + wait >= deadline):
                    raise
                log("fetch_flood_sleep", topic_root=topic_root,
                    flood_seconds=exc.seconds, sleep_seconds=wait,
                    waited_total=waited + wait)
                sleep(wait)
                waited += wait
    return fetched, missing_ids, wrong_ids


def continuous_wait_seconds(ledger, deadline, now=None):
    """Seconds to wait before the next continuous round, or None
    to stop. None only when no unsettled topic exists at all (or
    the deadline has passed). Work that exists but is leased /
    in park backoff waits until the nearest retry_after, capped
    at CONTINUOUS_WAIT_CAP (default CONTINUOUS_WAIT_DEFAULT when
    no retry_after is known, e.g. all topics leased by others)."""
    now = time.time() if now is None else now
    if deadline - now <= 0:
        return None
    hint = getattr(ledger, "unsettled_wait_hint", None)
    if not callable(hint):
        return None
    try:
        topics, nearest = hint(now=now)
    except Exception as exc:  # noqa: BLE001 - bounded wait, retry
        log("continuous_wait_hint_failed",
            error=f"{type(exc).__name__}: {exc}")
        return max(1.0, min(CONTINUOUS_WAIT_DEFAULT, deadline - now))
    if not topics:
        return None
    if nearest and nearest > now:
        wait = min(CONTINUOUS_WAIT_CAP, nearest - now + 5.0)
    else:
        wait = CONTINUOUS_WAIT_DEFAULT
    return max(1.0, min(wait, deadline - now))


def split_strict_prefix(topic_root, requested_ids, fetched_msgs,
                        missing_ids=(), wrong_topic_ids=()):
    """Compare fetched vs requested; return (prefix, missing_head,
    reason, extra_ids). Prefix = fetched messages for requested ids
    strictly before the first absent/wrong-topic id, in requested
    order. Anything at/past the hole is excluded even if fetched --
    processing past a missing head is the middle-skip (B2)."""
    missing_set, wrong_set = set(missing_ids), set(wrong_topic_ids)
    by_id, extra = {}, []
    requested = list(requested_ids)
    requested_set = set(requested)
    for m in fetched_msgs or []:
        old = getattr(m, "old_msg_id", None)
        if old not in requested_set:
            extra.append(old)
            continue
        if getattr(m, "topic_root", None) != topic_root:
            wrong_set.add(old)     # foreign message for a requested id
            continue
        if old not in by_id:       # duplicate fetch row: first wins
            by_id[old] = m
    prefix = []
    for old in requested:
        if old in by_id and old not in wrong_set:
            prefix.append(by_id[old])
            continue
        reason = ("wrong_topic" if old in wrong_set
                  else "absent" if old in missing_set
                  else "absent_or_wrong_topic")
        return prefix, old, reason, extra
    return prefix, None, "", extra


def trim_trailing_album(msgs):
    """Split off a trailing grouped_id run. Returns (kept,
    album_start_old_msg_id or None). Used when the album may
    continue past the known boundary (missing head / pilot cap /
    full window): defer the whole album, never split it."""
    if not msgs or getattr(msgs[-1], "grouped_id", None) is None:
        return list(msgs), None
    gid = msgs[-1].grouped_id
    start = len(msgs) - 1
    while start > 0 and getattr(msgs[start - 1], "grouped_id", None) == gid:
        start -= 1
    return list(msgs[:start]), msgs[start].old_msg_id


def album_chunks(msgs, batch_size):
    """Chunk msgs into batches that never split a grouped_id album.

    A boundary inside an album extends the batch to the album end
    (bounded by the 500 bulk cap); if extension would exceed that,
    the album is deferred whole to the next batch. An album larger
    than batch_size travels alone, whole. A grouped run over
    ALBUM_MAX_ITEMS is not chunked at all: returns (chunks_before,
    oversize_head_old_msg_id) so the caller parks at its head.
    Returns (chunks, oversize_head_or_None)."""
    msgs = list(msgs)
    # Oversize pre-scan: first run over the sanity cap stops chunking.
    i = 0
    while i < len(msgs):
        gid = getattr(msgs[i], "grouped_id", None)
        if gid is None:
            i += 1
            continue
        j = i
        while j < len(msgs) and getattr(msgs[j], "grouped_id", None) == gid:
            j += 1
        if j - i > ALBUM_MAX_ITEMS:
            chunks, _ = album_chunks(msgs[:i], batch_size)
            return chunks, msgs[i].old_msg_id
        i = j
    chunks, i = [], 0
    while i < len(msgs):
        j = min(i + batch_size, len(msgs))
        if j < len(msgs):
            gid = getattr(msgs[j - 1], "grouped_id", None)
            if gid is not None and getattr(msgs[j], "grouped_id", None) == gid:
                k = j
                while k < len(msgs) and \
                        getattr(msgs[k], "grouped_id", None) == gid:
                    k += 1
                start = j - 1
                while start > i and \
                        getattr(msgs[start - 1], "grouped_id", None) == gid:
                    start -= 1
                if k - i <= 500:
                    j = k              # extend: whole album in batch
                elif start > i:
                    j = start          # defer whole album to next batch
                else:
                    j = k              # album alone, whole (<= cap)
        chunks.append(msgs[i:j])
        i = j
    return chunks, None


def discover_plan(args):
    """--discover-plan: pure diff, prints plan, writes NOTHING.

    Snapshot JSON: {source_topics, source_messages, ledger_topics,
    ledger_uploads} (see discovery.py). No env, no network, no
    ledger construction -- plan-only is the whole point (B2)."""
    try:
        with open(args.discover_plan, encoding="utf-8") as fh:
            snap = json.load(fh)
    except (OSError, ValueError) as exc:
        log("config_error", error=f"discover-plan snapshot unreadable: {exc}")
        return 4
    if not isinstance(snap, dict):
        log("config_error",
            error="discover-plan snapshot must be a JSON object with "
                  "source_topics/source_messages/ledger_topics/"
                  "ledger_uploads")
        return 4
    from .discovery import plan_discovery
    plan = plan_discovery(snap.get("source_topics") or [],
                          snap.get("source_messages") or [],
                          snap.get("ledger_topics") or [],
                          snap.get("ledger_uploads") or [],
                          held_messages=snap.get("held_messages"),
                          scan_meta=snap.get("meta"))
    log("discover_plan", counts=plan["counts"], writes=0, sends=0)
    # Titles/content hashed for public logs (B6 redaction); ids,
    # counts and reasons stay readable for the operator decision.
    print(json.dumps(redact_log_value(plan), indent=2, sort_keys=True))
    print(f"DISCOVER-PLAN: new_topics={plan['counts']['new_topics']} "
          f"new_media={plan['counts']['new_media']} "
          f"empty_park={plan['counts']['empty_closed_topics_park']} "
          f"renamed={plan['counts']['renamed']} "
          f"excluded={plan['counts']['excluded']}. "
          "Plan only: no writes, no sends, no session used.")
    return 0


DISCOVERY_LOCK_HOLDER = "discovery"
DISCOVERY_LOCK_TTL_SECONDS = 2700


def _write_github_output(env, **values):
    path = env.get("GITHUB_OUTPUT")
    if not path:
        return
    try:
        with open(path, "a", encoding="utf-8") as fh:
            for key, value in values.items():
                fh.write(f"{key}={value}\n")
    except OSError as exc:
        log("github_output_failed", error=f"{type(exc).__name__}: {exc}")


def discover_live(args, env=None, ledger=None, transport=None):
    """--discover-live [--discover-apply]: the daily producer.

    Dry (default): live scan + plan + redacted report, writes=0.
    Apply: epoch asserted BEFORE the scan, then the dispatch lock
    (holder "discovery", ttl 2700) is held around apply_plan only
    and released fenced; inserts are idempotent, so a second run
    inserts 0. An incomplete/truncated/flooded scan applies NOTHING.
    pending_after (unsettled in mapped closed topics; projected in
    dry, re-read after apply) goes to GITHUB_OUTPUT when present.
    Exit: 0 ok, 2 scan incomplete/flood/connect (park, retry next
    cycle), 3 epoch mismatch or dispatch lock held/lost, 4 config.
    """
    env = os.environ if env is None else env
    apply_mode = bool(getattr(args, "discover_apply", False))
    expected_epoch = str(env.get("EXPECTED_DB_EPOCH") or "").strip()
    if apply_mode:
        if env.get("GORI_DISCOVERY_APPLY_CONFIRM") != "1":
            log("config_error",
                error="--discover-apply requires "
                      "GORI_DISCOVERY_APPLY_CONFIRM=1")
            return 4
        if not expected_epoch:
            log("config_error",
                error="--discover-apply requires EXPECTED_DB_EPOCH "
                      "(fail closed)")
            return 4
    missing = [n for n in REQUIRED_ENV if not env.get(n)]
    if missing:
        log("config_error", error="missing required env names",
            missing=missing)
        return 4
    try:
        lock_wait = float(env.get("GORI_DISCOVERY_LOCK_WAIT_SECONDS")
                          or 120)
    except ValueError:
        log("config_error",
            error="GORI_DISCOVERY_LOCK_WAIT_SECONDS must be a number "
                  "0..600")
        return 4
    if not 0 <= lock_wait <= 600:
        log("config_error",
            error="GORI_DISCOVERY_LOCK_WAIT_SECONDS must be 0..600")
        return 4
    if ledger is None:
        from .turso_ledger import TursoLedger
        ledger = TursoLedger.from_env(env)
    # Epoch door before any scan/write: apply always, dry whenever an
    # epoch is configured (a split-brain DB must not even report).
    if expected_epoch:
        from gori_fixed.models import FencingError
        try:
            ledger.assert_epoch(expected_epoch)
        except FencingError as exc:
            log("loop_alarm", kind="epoch_mismatch", error=str(exc))
            return 3
    if transport is None:
        from .telethon_adapter import TelethonTransport
        # No allowlist and no bot: discovery reads the source only,
        # including unmapped topics it exists to find. Sends are
        # impossible here -- nothing in this path calls them.
        transport = TelethonTransport.from_env(
            session_env=args.session_env, environ=env,
            bot_token_env=None, allowed_topics=None)
    connect = getattr(transport, "connect", None)
    if callable(connect):
        try:
            connect()
        except Exception as exc:  # noqa: BLE001 - flood/connect park
            from gori_fixed.models import FloodWaitError as _FWE
            if isinstance(exc, _FWE):
                log("transport_connect_flood", seconds=exc.seconds)
                _close_transport(transport)
                return 2
            log("transport_connect_failed",
                error=f"{type(exc).__name__}: {exc}")
            _close_transport(transport)
            return 5  # distinct from park(2): dead session must fail visibly
    try:
        from gori_fixed.models import FencingError, FloodWaitError
        from .discovery import (DiscoveryRefused, apply_plan,
                                plan_discovery, plan_report)
        from .snapshot import (ScanIncomplete, build_snapshot,
                               pending_mapped_count,
                               projected_pending_after)
        try:
            snap = build_snapshot(ledger, transport)
        except FloodWaitError as exc:
            log("discover_scan_parked", kind="flood",
                flood_seconds=exc.seconds, writes=0)
            print(f"DISCOVER-LIVE PARKED: flood wait {exc.seconds}s; "
                  "scan incomplete, nothing applied.")
            return 2
        except ScanIncomplete as exc:
            log("discover_scan_parked", kind="scan_incomplete",
                topic_root=exc.topic_root, error=exc.reason, writes=0)
            print("DISCOVER-LIVE PARKED: scan incomplete, nothing "
                  f"applied. {exc.reason}")
            return 2
        except (ConnectionError, TimeoutError, OSError) as exc:
            log("discover_scan_parked", kind="connection",
                error=f"{type(exc).__name__}: {exc}", writes=0)
            print("DISCOVER-LIVE PARKED: connection failure during "
                  "scan, nothing applied.")
            return 2
        except Exception as exc:  # noqa: BLE001 - park, never partial
            # Any other scan failure (ledger read, adapter, RPC):
            # completeness is unproven, so nothing applies and the
            # cycle retries tomorrow instead of crashing the job.
            log("discover_scan_parked", kind="scan_error",
                error=f"{type(exc).__name__}: {exc}", writes=0)
            print("DISCOVER-LIVE PARKED: scan failed, nothing "
                  "applied.")
            return 2
        plan = plan_discovery(snap["source_topics"],
                              snap["source_messages"],
                              snap["ledger_topics"],
                              snap["ledger_uploads"],
                              held_messages=snap.get("held_messages"),
                              scan_meta=snap["meta"])
        report = plan_report(plan)
        pending_before = snap["meta"]["pending_mapped_before"]
        log("discover_live", mode="apply" if apply_mode else "dry",
            counts=report["counts"],
            new_media_bytes=report["new_media_bytes"],
            oversize_count=report["oversize_count"],
            kinds=report["kinds"],
            scanned_topics=len(snap["meta"]["scanned_topics"]),
            scanned_messages=snap["meta"]["scanned_message_count"],
            source_topics=snap["meta"]["source_topic_count"],
            ledger_topics=snap["meta"]["ledger_topic_count"],
            pending_mapped_before=pending_before,
            writes=0, sends=0)
        for entry in report["per_topic"]:
            log("discover_topic", **entry)
        log("discover_held_excluded",
            new_topics_held=report["new_topics_held"],
            empty_park=report["empty_park"],
            renamed=report["renamed"],
            dest_create=report["dest_create"],
            unskip=report["unskip"],
            requeue=report["requeue"],
            held_accumulation=report["held_accumulation"],
            scan_chunks=report["scan_chunks"],
            scan_parked=snap["meta"]["scan_parked"],
            scan_deferred=snap["meta"]["scan_deferred"],
            audit_topics=snap["meta"]["audit_topics"],
            excluded=report["excluded"],
            conflicts=report["conflicts"])
        if not apply_mode:
            pending_after = projected_pending_after(
                plan, snap["ledger_topics"], pending_before)
            _write_github_output(env, pending_after=pending_after)
            print(f"DISCOVER-LIVE DRY: new_topics_held="
                  f"{report['counts']['new_topics']} new_media="
                  f"{report['counts']['new_media']} bytes="
                  f"{report['new_media_bytes']} excluded="
                  f"{report['counts']['excluded']} conflicts="
                  f"{report['counts']['conflicts']} "
                  f"pending_after={pending_after}. "
                  "Plan only: writes=0, sends=0.")
            return 0
        # Apply under the single dispatch lock. The cron/panel door
        # holds it only for the dispatch moment and releases right
        # after, so a bounded wait absorbs that lag instead of
        # failing the daily cycle; a genuinely held lock still
        # refuses (exit 3) with nothing written.
        token, waited = None, 0.0
        while True:
            token = ledger.acquire_dispatch(
                DISCOVERY_LOCK_HOLDER, DISCOVERY_LOCK_TTL_SECONDS)
            if token is not None or waited >= lock_wait:
                break
            step = min(5.0, lock_wait - waited)
            time.sleep(step)
            waited += step
        if token is None:
            log("loop_alarm", kind="dispatch_lock_held",
                holder=DISCOVERY_LOCK_HOLDER, waited_seconds=waited,
                writes=0)
            print("DISCOVER-LIVE REFUSED: dispatch lock held; "
                  "nothing applied.")
            return 3
        released = False
        try:
            # Re-assert epoch inside the lock: the DB generation
            # must not have changed between scan and apply.
            try:
                ledger.assert_epoch(expected_epoch)
            except FencingError as exc:
                log("loop_alarm", kind="epoch_mismatch",
                    error=str(exc), writes=0)
                return 3
            if not ledger.assert_dispatch(DISCOVERY_LOCK_HOLDER, token):
                log("loop_alarm", kind="dispatch_lock_lost", writes=0)
                return 3
            dest_creator = None
            if callable(getattr(transport, "create_topic", None)) \
                    and callable(getattr(transport, "find_topics", None)):
                from gori_fixed.engine import Engine, EngineConfig
                _engine = Engine(ledger, transport, EngineConfig(
                    expected_epoch=expected_epoch))
                dest_creator = _engine.ensure_dest_topic
            try:
                applied = apply_plan(ledger, plan, env=env,
                                     dest_creator=dest_creator)
            except DiscoveryRefused as exc:
                log("config_error", error=str(exc))
                return 4
            except Exception as exc:  # noqa: BLE001 - idempotent retry
                # Partial apply is safe: every insert is INSERT OR
                # IGNORE and the next cycle re-plans from the new
                # watermark. Park instead of crashing.
                log("discover_apply_failed",
                    error=f"{type(exc).__name__}: {exc}")
                print("DISCOVER-LIVE PARKED: apply failed partway; "
                      "inserts are idempotent, retry next cycle.")
                return 2
        finally:
            released = ledger.release_dispatch(
                DISCOVERY_LOCK_HOLDER, token)
            if not released:
                log("loop_alarm", kind="dispatch_lock_release_failed",
                    holder=DISCOVERY_LOCK_HOLDER)
        try:
            pending_after = pending_mapped_count(ledger)
        except Exception as exc:  # noqa: BLE001 - projection fallback
            log("pending_recount_failed",
                error=f"{type(exc).__name__}: {exc}")
            pending_after = projected_pending_after(
                plan, snap["ledger_topics"], pending_before)
        _write_github_output(env, pending_after=pending_after)
        log("discover_applied", applied=applied,
            pending_after=pending_after, lock_released=released)
        print(f"DISCOVER-LIVE APPLIED: new_topics="
              f"{applied['new_topics']} new_media_inserted="
              f"{applied['new_media_inserted']} empty_parked="
              f"{applied['empty_parked']} renamed={applied['renamed']} "
              f"topic_updates={applied['topic_updates']} "
              f"dest_created={applied['dest_created']} "
              f"dest_parked={len(applied['dest_create_parked'])} "
              f"unskipped={applied['unskipped']} "
              f"requeued={applied['requeued']} "
              f"pending_after={pending_after}.")
        return 0 if released else 3
    finally:
        _close_transport(transport)


class Heartbeat(threading.Thread):
    """Renew lease while copying; failure sets stop flag + logs alarm.
    Engine also heartbeats before every send (sync check)."""

    def __init__(self, ledger, claim, lease_seconds, interval=60.0,
                 deadline=None):
        super().__init__(daemon=True)
        self.ledger, self.claim = ledger, claim
        self.lease_seconds, self.interval = lease_seconds, interval
        self.deadline = deadline
        self.stop_flag = threading.Event()
        self.lost = False

    def run(self):
        transient_failures = 0
        while not self.stop_flag.wait(self.interval):
            # Cap lease expiry at deadline + 15m grace: a killed
            # runner must not leave the topic unclaimable for the
            # full lease (345m in backfill mode) after death.
            # Renew to at most 30m ahead: heartbeat every 60s keeps
            # it alive; a dead runner frees the topic in <=30m,
            # not after the full 345m lease.
            renew = min(self.lease_seconds, 1800.0)
            if self.deadline is not None:
                renew = min(renew, max(
                    120.0, self.deadline - time.time() + 900.0))
            try:
                ok = self.ledger.heartbeat(self.claim, renew)
            except Exception as exc:  # noqa: BLE001 - transient?
                # One Turso blip must not quarantine the topic:
                # tolerate 4 consecutive transient failures (lease
                # is long, interval 60s); fencing False is instant.
                transient_failures += 1
                if transient_failures < 5:
                    log("heartbeat_transient_failure",
                        topic_root=self.claim.topic_root,
                        failures=transient_failures,
                        error=f"{type(exc).__name__}: {exc}")
                    continue
                ok, err = False, f"{type(exc).__name__}: {exc}"
            else:
                err = ""
                transient_failures = 0
            if not ok:
                self.lost = True
                log("loop_alarm", kind="heartbeat_lost",
                    topic_root=self.claim.topic_root, error=err)
                return

    def stop(self):
        self.stop_flag.set()


def _close_transport(transport):
    close = getattr(transport, "close", None)
    if callable(close):
        try:
            close()
        except Exception as exc:  # noqa: BLE001 - close must not mask result
            log("transport_close_failed",
                error=f"{type(exc).__name__}: {exc}")


def _speed_env(env):
    """(prefetch_depth, slot_recovery_bypass) or raise ValueError.

    GORI_PREFETCH_DEPTH default 0 (pipeline off; append workflow
    sets 2). GORI_SLOT_RECOVERY_BYPASS default 0 and ONLY the exact
    value "1" enables the created-dummy bypass -- gate stays 0
    until the operator audit is done, then flip in the append
    workflow only. Slot recovery of the dummies themselves is a
    separate single-edit author-shard run after flood cooldown."""
    raw_depth = str(env.get("GORI_PREFETCH_DEPTH") or "0").strip()
    try:
        depth = int(raw_depth)
    except ValueError:
        raise ValueError(
            "GORI_PREFETCH_DEPTH must be an integer 0..4") from None
    if not 0 <= depth <= 4:
        raise ValueError("GORI_PREFETCH_DEPTH must be an integer 0..4")
    raw_gate = str(env.get("GORI_SLOT_RECOVERY_BYPASS") or "0").strip()
    if raw_gate not in ("0", "1"):
        raise ValueError(
            "GORI_SLOT_RECOVERY_BYPASS must be exactly 0 or 1")
    return depth, raw_gate == "1"


def run_continuous(args, ledger, transport, expected_epoch,
                   prefetch_depth=0, slot_bypass=False, deadline=None,
                   sleep=time.sleep, now=time.time, execute_round=None):
    """Backfill loop: one shared budget deadline; refresh the
    unsettled-topic list each round, rotated so shards start on
    distinct topics; claim CAS makes same-topic double-copy
    impossible.

    No early exit (2026-12-30: shards quit after 3 zero-progress
    waits with 250+ min of budget left): while the deadline remains
    and unsettled topics exist, a zero-progress round (all topics
    leased by other shards or in park backoff) waits until the
    nearest retry_after (capped) and retries. Stop only on: no
    unsettled topics at all, alarm exit >= 3, or deadline."""
    if deadline is None:
        deadline = now() + args.budget_minutes * 60
    if execute_round is None:
        def execute_round(entries, stats):
            return _execute_connected(
                args, ledger, transport, entries, expected_epoch,
                prefetch_depth=prefetch_depth,
                slot_recovery_bypass=slot_bypass,
                deadline=deadline, stats=stats)
    shard_i = int(args.shard)
    worst, round_no, waits = 0, 0, 0
    while now() < deadline:
        round_no += 1
        try:
            entries = [t for t in ledger.pending_topics(
                limit=50, only_unsettled=True) if t]
        except Exception as exc:  # noqa: BLE001 - bounded retry
            log("continuous_topics_failed",
                error=f"{type(exc).__name__}: {exc}")
            entries = []
            wait = max(1.0, min(CONTINUOUS_WAIT_DEFAULT,
                                deadline - now()))
            waits += 1
            log("continuous_wait", waits=waits, wait_seconds=wait,
                reason="topics_read_failed")
            sleep(wait)
            continue
        if entries:
            entries = rotate_entries(entries, shard_i)
            # Keep transport allowlist in sync with ledger-verified
            # allowed+mapped topics (refreshed rounds may surface
            # topics not in the initial snapshot).
            if getattr(transport, "allowed_topics", None) is not None:
                for t in entries:
                    if t.get("allowed") and t.get("dest_topic_id"):
                        transport.allowed_topics[t["topic_root"]] = \
                            t["dest_topic_id"]
            stats = {}
            code = execute_round(entries, stats)
            worst = max(worst, code)
            log("continuous_round", round=round_no,
                processed=stats.get("processed", 0),
                topics_claimed=stats.get("topics_claimed", 0),
                exit_code=code,
                minutes_left=round((deadline - now()) / 60, 1))
            if code >= 3:
                log("continuous_stop", reason="alarm_exit",
                    rounds=round_no)
                break
            if stats.get("processed"):
                waits = 0
                continue
        wait = continuous_wait_seconds(ledger, deadline, now=now())
        if wait is None:
            log("continuous_stop", reason="no_unsettled_topics",
                rounds=round_no)
            break
        waits += 1
        log("continuous_wait", waits=waits, wait_seconds=round(wait, 1),
            reason="all_claimed_or_parked",
            minutes_left=round((deadline - now()) / 60, 1))
        sleep(wait)
    return worst


def execute(args, env=None, ledger=None, transport=None):
    env = os.environ if env is None else env
    try:
        prefetch_depth, slot_bypass = _speed_env(env)
    except ValueError as exc:
        log("config_error", error=str(exc))
        return 4
    if getattr(args, "slot_phase", "") and slot_bypass:
        log("config_error",
            error="GORI_SLOT_RECOVERY_BYPASS is append-wave only; "
                  "refusing with --slot-phase")
        return 4
    if env.get("GORI_EXECUTE_CONFIRM") != "1":
        log("config_error", error="--execute requires GORI_EXECUTE_CONFIRM=1")
        return 4
    missing = [n for n in REQUIRED_ENV if not env.get(n)]
    if missing:
        log("config_error", error="missing required env names",
            missing=missing)
        return 4
    # Epoch door (fail closed): no EXPECTED_DB_EPOCH, no execute --
    # checked before the ledger is even constructed/read, so a
    # manual run can never copy against an unverified DB generation.
    expected_epoch = str(env.get("EXPECTED_DB_EPOCH") or "").strip()
    if not expected_epoch:
        log("config_error",
            error="--execute requires EXPECTED_DB_EPOCH (fail closed)")
        return 4
    if ledger is None:
        from .turso_ledger import TursoLedger
        ledger = TursoLedger.from_env(env)
    # Pre-claim epoch assert: refuse before pending reads/claims.
    # Engine re-asserts via EngineConfig(expected_epoch=...) in
    # process_topic, so a mid-run epoch change also stops copying.
    from gori_fixed.models import FencingError
    try:
        ledger.assert_epoch(expected_epoch)
    except FencingError as exc:
        log("loop_alarm", kind="epoch_mismatch", error=str(exc))
        return 3
    # Allowlist mapping comes from the ledger (policy-allowed topics
    # with a dest mapping; open allowlisted included), never titles.
    topic_entries = ([ledger.topic(args.topic)] if args.topic
                     else ledger.pending_topics(
                         limit=50, only_unsettled=True)
                     if getattr(args, "continuous", False)
                     else ledger.pending_topics(limit=20))
    topic_entries = [t for t in topic_entries if t]
    if transport is None:
        from .telethon_adapter import TelethonTransport
        allowed = {t["topic_root"]: t["dest_topic_id"]
                   for t in topic_entries
                   if t.get("allowed") and t.get("dest_topic_id")}
        transport = TelethonTransport.from_env(
            session_env=args.session_env, environ=env,
            allowed_topics=allowed)
    # Connect BEFORE any claim/fetch: a disconnected client crashed
    # pilot run 51346101881 pre-send and quarantined the topic via
    # unconfirmed release. Connect failure = park outcome (exit 2),
    # no claim taken, nothing quarantined.
    connect = getattr(transport, "connect", None)
    if callable(connect):
        try:
            connect()
        except Exception as exc:  # noqa: BLE001 - flood/connect park
            from gori_fixed.models import FloodWaitError as _FWE
            if isinstance(exc, _FWE):
                log("transport_connect_flood", seconds=exc.seconds)
                _close_transport(transport)
                return 2
            log("transport_connect_failed",
                error=f"{type(exc).__name__}: {exc}")
            _close_transport(transport)
            return 5  # distinct from park(2): dead session must fail visibly
    try:
        if getattr(args, "slot_phase", ""):
            if env.get("GORI_SLOT_MODE") != "1":
                log("config_error",
                    error="slot phase requires GORI_SLOT_MODE=1 "
                          "(default off)")
                return 4
            from .slot_cli import execute_slots
            return execute_slots(args, ledger, transport,
                                 topic_entries, expected_epoch, log)
        if getattr(args, "continuous", False):
            return run_continuous(
                args, ledger, transport, expected_epoch,
                prefetch_depth=prefetch_depth,
                slot_bypass=slot_bypass)
        return _execute_connected(args, ledger, transport,
                                  topic_entries, expected_epoch,
                                  prefetch_depth=prefetch_depth,
                                  slot_recovery_bypass=slot_bypass)
    finally:
        _close_transport(transport)


def _execute_connected(args, ledger, transport, topic_entries,
                       expected_epoch, prefetch_depth=0,
                       slot_recovery_bypass=False, deadline=None,
                       stats=None):
    from gori_fixed.engine import Engine, EngineConfig
    from gori_fixed.guarantees import backoff_delay
    from gori_fixed.models import (FencingError, FloodWaitError,
                                   HeadOfLineError, LeaseLost,
                                   LoopAlarm, SourceMessage)

    budget_s, lease_s = args.budget_minutes * 60, args.lease_minutes * 60
    if deadline is None:
        deadline = time.time() + budget_s
    stopping = {"flag": False}

    def _sigterm(_sig, _frm):
        stopping["flag"] = True
        log("graceful_stop_requested")
    try:
        signal.signal(signal.SIGTERM, _sigterm)
    except (ValueError, OSError):
        pass  # not main thread (tests)

    topics = topic_entries
    remaining = args.pilot or None
    worst = 0
    for entry in topics:
        if stopping["flag"] or time.time() >= deadline:
            log("budget_or_stop", remaining_topics=True)
            break
        if remaining is not None and remaining <= 0:
            break
        topic_root = entry["topic_root"]
        topic = ledger.topic(topic_root)
        if not topic or not topic.get("allowed"):
            log("topic_refused", topic_root=topic_root,
                reason="not policy-allowed")
            continue
        if getattr(args, "continuous", False):
            retry_after = topic.get("retry_after")
            if retry_after and retry_after > time.time():
                log("topic_in_park_backoff", topic_root=topic_root,
                    retry_after=retry_after)
                continue
        dest_topic_id = topic.get("dest_topic_id")
        if not dest_topic_id:
            log("topic_refused", topic_root=topic_root,
                reason="no dest mapping; manual mapping required")
            worst = max(worst, 2)
            continue
        worker_id = f"shard-{args.shard}-{os.getpid()}"
        if slot_recovery_bypass:
            # Explicit gate=1 only. Ledger validates the exact
            # created-dummy prefix shape; anything else claims
            # nothing. Normal waves never send slot rows.
            claim = ledger.claim(topic_root, worker_id, lease_s,
                                 budget_s, slot_recovery=True)
            log("slot_recovery_claim", topic_root=topic_root,
                claimed=claim is not None,
                bypass=bool(getattr(claim, "slot_recovery", False)))
        else:
            claim = ledger.claim(topic_root, worker_id, lease_s,
                                 budget_s)
        if claim is None:
            log("topic_not_claimed", topic_root=topic_root)
            continue
        hb = Heartbeat(ledger, claim, lease_s, deadline=deadline)
        hb.start()
        flush_confirmed = False

        def park_head(old_msg_id, reason):
            """Park topic at old_msg_id (missing/oversize head) with
            jittered backoff. Fencing loss propagates (exit 3); other
            park failures are logged -- the topic stops either way,
            nothing past the head is ever processed."""
            attempts = 1
            try:
                row = ledger.upload(topic_root, old_msg_id)
                if row:
                    attempts = max(1, int(row.get("attempts") or 0) + 1)
            except Exception:
                pass
            head = SourceMessage(topic_root, old_msg_id, kind="missing")
            retry_after = time.time() + backoff_delay(
                attempts, head.idempotency_key, 60.0, 3600.0)
            try:
                ledger.park(claim, head, reason=reason,
                            retry_after=retry_after)
            except FencingError:
                raise
            except Exception as exc:  # noqa: BLE001 - stop topic anyway
                log("park_failed", topic_root=topic_root,
                    parked_at=old_msg_id,
                    error=f"{type(exc).__name__}: {exc}")
            return retry_after

        try:
            processed = 0
            last_window_head = None
            cap_boost = 0  # album larger than the window: expand cap
            while not stopping["flag"] and not hb.lost \
                    and time.time() < deadline:
                window_cap = min(500, (CONTINUOUS_WINDOW
                                       if getattr(args, "continuous",
                                                  False)
                                       else 500) + cap_boost)
                cap = (min(remaining - processed, window_cap)
                       if remaining is not None else window_cap)
                if cap <= 0:
                    break
                fetch_limit = min(500, cap + ALBUM_LOOKAHEAD)
                window_ids = sorted({r["old_msg_id"] for r in
                                     ledger.pending_uploads(
                                         topic_root, limit=fetch_limit)})
                if not window_ids:
                    break
                if window_ids[0] == last_window_head:
                    # Same head after a processed window: pending did
                    # not advance (ledger/transport inconsistency).
                    # Stop the topic instead of spinning fetch/process
                    # until the budget deadline.
                    log("topic_no_progress", topic_root=topic_root,
                        head=window_ids[0],
                        detail="pending head unchanged after processed "
                               "window; stopping topic")
                    worst = max(worst, 2)
                    break
                last_window_head = window_ids[0]
                process_ids = window_ids[:cap]
                lookahead_ids = window_ids[cap:]
                # B2: manifest from pending ids BEFORE fetch, so an
                # absent/wrong-topic omission cannot erase the hole
                # from completeness / head-of-line probes.
                if hasattr(ledger, "register_expected_ids"):
                    ledger.register_expected_ids(claim, window_ids)
                else:
                    log("manifest_expected_unavailable",
                        topic_root=topic_root,
                        detail="ledger lacks register_expected_ids; "
                               "compare+park still enforced")
                try:
                    fetched, missing_ids, wrong_ids = fetch_window(
                        transport, topic_root, window_ids,
                        args.batch_size, deadline,
                        pace=(FETCH_PACE_SECONDS
                              if getattr(args, "continuous", False)
                              else 0.0))
                except FloodWaitError as exc:
                    # Fetch flood beyond the in-place sleep cap /
                    # deadline (fetch_window already slept+retried):
                    # park head with flood-length backoff, rotate to
                    # next topic. No send happened in this window;
                    # flush is confirmed, never quarantine for a flood.
                    flush_confirmed = True
                    reason = f"flood_wait_fetch: {exc.seconds}s"
                    retry_after = time.time() + float(exc.seconds) + 120
                    try:
                        ledger.park(claim, SourceMessage(
                            topic_root, process_ids[0], kind="missing"),
                            reason=reason, retry_after=retry_after)
                    except Exception as pexc:  # noqa: BLE001
                        log("park_failed", topic_root=topic_root,
                            error=f"{type(pexc).__name__}: {pexc}")
                    log("flood_park", topic_root=topic_root,
                        parked_at=process_ids[0], reason=reason,
                        retry_after=retry_after)
                    worst = max(worst, 2)
                    break
                except (ConnectionError, TimeoutError, OSError) as exc:
                    # Pre-send fetch failure: park at head, stop topic,
                    # release confirmed (no quarantine crash). Nothing
                    # past the head is processed; retry next wave.
                    reason = (f"connection_error_fetch: "
                              f"{type(exc).__name__}: {exc}")
                    retry_after = park_head(process_ids[0], reason)
                    log("connection_park", topic_root=topic_root,
                        parked_at=process_ids[0], reason=reason,
                        retry_after=retry_after)
                    worst = max(worst, 2)
                    break
                prefix, missing_head, missing_reason, extra = \
                    split_strict_prefix(topic_root, process_ids, fetched,
                                        missing_ids, wrong_ids)
                if extra:
                    log("fetch_extra_ids_ignored", topic_root=topic_root,
                        extra_count=len(extra))
                # Album boundary deferral: never split grouped_id.
                deferred_album, defer_reason = None, ""
                if prefix and prefix[-1].grouped_id is not None:
                    gid = prefix[-1].grouped_id
                    if missing_head is not None:
                        # Album may continue into the missing id.
                        prefix, deferred_album = trim_trailing_album(prefix)
                        defer_reason = "album_may_continue_into_missing_head"
                    elif lookahead_ids:
                        nxt = next((m for m in fetched
                                    if m.old_msg_id == lookahead_ids[0]
                                    and m.topic_root == topic_root), None)
                        if nxt is None or nxt.grouped_id == gid:
                            # Straddles pilot/window cap, or the next
                            # pending id is absent/wrong-topic and may
                            # be an album member: defer whole album.
                            prefix, deferred_album = \
                                trim_trailing_album(prefix)
                            defer_reason = "album_straddles_cap_or_hole"
                    elif len(window_ids) >= fetch_limit:
                        # Full window, next pending unknown: album may
                        # continue past the window. Defer, re-read.
                        prefix, deferred_album = trim_trailing_album(prefix)
                        defer_reason = "album_may_continue_past_window"
                # Fill manifest fingerprints for the prefix, then judge
                # guard/completeness excess against FULL-topic counts.
                if prefix:
                    try:
                        ledger.register_manifest(claim, prefix)
                    except HeadOfLineError as exc:
                        park_head(prefix[0].old_msg_id,
                                  f"manifest_conflict: {exc}")
                        log("missing_head", topic_root=topic_root,
                            missing_head=prefix[0].old_msg_id,
                            reason="manifest_conflict")
                        worst = max(worst, 2)
                        break
                counts = (ledger.expected_fingerprint_counts(topic_root)
                          if hasattr(ledger,
                                     "expected_fingerprint_counts")
                          else None)
                if hasattr(transport, "set_wave_deadline"):
                    transport.set_wave_deadline(deadline)
                engine = Engine(ledger, transport, EngineConfig(
                    lease_seconds=lease_s,
                    budget_seconds=max(60.0, min(budget_s, deadline - time.time())),
                    expected_epoch=expected_epoch,
                    max_wave_bytes=int(getattr(args, "max_wave_gb", 0) * 1024**3),
                    max_album_bytes=int(getattr(args, "max_album_gb", 0) * 1024**3),
                    expected_fingerprint_counts=counts,
                    alarm_excess=getattr(args, "alarm_excess", 10),
                    placeholder_old_msg_ids=(
                        frozenset(args.placeholder_head)
                        if getattr(args, "placeholder_head", None)
                        else None),
                    prefetch_depth=prefetch_depth,
                    send_pace_seconds=3.2 if prefetch_depth else 0.0))
                chunks, oversize_head = album_chunks(prefix,
                                                     args.batch_size)
                window_processed, stop_topic = 0, False
                for chunk in chunks:
                    if stopping["flag"] or hb.lost \
                            or time.time() >= deadline:
                        stop_topic = True
                        break
                    result = engine.process_topic(claim, dest_topic_id,
                                                  chunk)
                    if result.parked_at is None:
                        window_processed += len(chunk)
                    else:
                        window_processed += (result.confirmed
                                             + result.adopted
                                             + result.placeholders)
                    log("topic_batch", topic_root=topic_root,
                        confirmed=result.confirmed,
                        adopted=result.adopted,
                        parked_at=result.parked_at, reason=result.reason,
                        alarms=result.alarms, warnings=result.warnings,
                        pending_count=len(result.pending))
                    if result.alarms:
                        log("loop_alarm", kind="engine_alarm",
                            topic_root=topic_root, alarms=result.alarms)
                        worst = max(worst, 3)
                        stop_topic = True
                        break
                    if getattr(result, "budget_stop", False):
                        stop_topic = True
                        break  # wave budget: clean stop, resume next wave
                    if result.parked_at is not None:
                        worst = max(worst, 2)
                        stop_topic = True
                        break  # head-of-line: other topics continue
                processed += window_processed
                if stop_topic:
                    break
                if oversize_head is not None:
                    reason = (f"album_too_large: grouped run over "
                              f"{ALBUM_MAX_ITEMS} items at "
                              f"old_msg_id={oversize_head}; park, "
                              "never split")
                    park_head(oversize_head, reason)
                    log("missing_head", topic_root=topic_root,
                        missing_head=oversize_head,
                        reason="album_too_large")
                    worst = max(worst, 2)
                    break
                if missing_head is not None:
                    reason = (f"missing_head: old_msg_id={missing_head} "
                              f"{missing_reason} at source; parked, "
                              "cursor held, nothing past it processed")
                    retry_after = park_head(missing_head, reason)
                    log("missing_head", topic_root=topic_root,
                        missing_head=missing_head, reason=missing_reason,
                        deferred_album_start=deferred_album,
                        retry_after=retry_after)
                    worst = max(worst, 2)
                    break
                if deferred_album is not None:
                    log("album_deferred", topic_root=topic_root,
                        album_start=deferred_album, reason=defer_reason,
                        processed=processed)
                    if defer_reason == "album_may_continue_past_window" \
                            and window_processed > 0:
                        continue  # re-read: album head is now first
                    if (not prefix and window_processed == 0
                            and remaining is None and cap < 500):
                        # Album fills the whole (continuous 50-id)
                        # window: expand the cap and re-read, else
                        # a >50-item album would defer forever.
                        # Pilot caps (remaining set) still defer.
                        cap_boost = min(500, max(cap * 2,
                                                 ALBUM_MAX_ITEMS + 1)) \
                            - (CONTINUOUS_WINDOW
                               if getattr(args, "continuous", False)
                               else 500)
                        last_window_head = None
                        log("album_window_expand", topic_root=topic_root,
                            album_start=deferred_album, new_cap=cap_boost
                            + (CONTINUOUS_WINDOW
                               if getattr(args, "continuous", False)
                               else 500))
                        continue
                    break  # pilot/cap boundary: stop topic this run
                if len(window_ids) < fetch_limit:
                    break  # no more pending known for this topic
                if window_processed == 0:
                    log("topic_no_progress", topic_root=topic_root,
                        detail="full window processed nothing; stopping "
                               "topic to avoid a spin loop")
                    worst = max(worst, 2)
                    break
                # else: more pending beyond window; loop re-reads.
            flush_confirmed = not hb.lost
            if stats is not None:
                stats["processed"] = stats.get("processed", 0) + processed
                stats["topics_claimed"] = \
                    stats.get("topics_claimed", 0) + 1
            if remaining is not None:
                remaining -= processed
            comp = ledger.checkpoint(topic_root, limit=500)
            pend = comp.get("pending") or []
            log("topic_checkpoint", topic_root=topic_root,
                cursor=comp.get("cursor"),
                pending_count=len(pend) if isinstance(pend, list) else pend,
                status=comp.get("status"))
        except (FencingError, LeaseLost, LoopAlarm) as exc:
            log("loop_alarm", kind=type(exc).__name__,
                topic_root=topic_root, error=str(exc))
            worst = max(worst, 3)
        finally:
            hb.stop()
            ledger.release(claim, flush_confirmed=flush_confirmed)
    log("run_finished", shard=args.shard, exit_code=worst)
    return worst


def main(argv=None):
    args = build_parser().parse_args(argv)
    err = validate_args(args)
    if err:
        log("config_error", error=err)
        return 4
    if getattr(args, "discover_plan", ""):
        return discover_plan(args)
    if getattr(args, "discover_live", False):
        return discover_live(args)
    if not args.execute:
        return dry_run(args)
    return execute(args)


if __name__ == "__main__":
    sys.exit(main())
