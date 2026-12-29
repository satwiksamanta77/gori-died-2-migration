#!/usr/bin/env python3
"""TEMPORARY read-only marker scan (2026-12-28 caption bug, Phase 2).

Dest mode: Pass 1 explicit Tier1 id range fetch, Pass 2 whole dest
chat sweep (all topics incl. General) + forum topic list cross-check.
Source mode: fetch exact source ids given by env, hash-only output.
Output artifact: ids / topics / dates / kinds / classes / lengths /
sha256 hashes ONLY. No caption text, no file names, no titles.
Counters sends/deletes/writes/edits are hard 0: this file contains
no mutating Telegram call (workflow greps for them before running).
Removed from the repo after the scan artifact is saved locally.
"""
from __future__ import annotations
import asyncio, collections, hashlib, json, os, re, sys, time
sys.path.insert(0, os.path.join(os.path.dirname(os.path.abspath(__file__)), "src"))
from gori_deploy.telethon_adapter import force_dc_port_80  # noqa: E402

CONFIRM = "MARKER-SCAN-READONLY"
TIER1_LO, TIER1_HI = 122638, 123840
OUT = os.environ.get("MARKER_SCAN_OUT", "marker-scan-out")
MARKER_RE = re.compile(r"\[gori:v1:([0-9a-fA-F]+)\]")
GORI_TOKEN_RE = re.compile(r"\[gori:[^\]\s]*\]")
FP_RE = re.compile(r"\[gori:fp:[0-9a-fA-F]+\]")


def sha(text):
    return hashlib.sha256((text or "").encode("utf-8")).hexdigest()


def strip_markers_exact(text):
    """Remove marker tokens the way exact_caption() would: the
    newline+marker suffix first, then bare markers, then trailing
    newlines. Recovers the pre-marker caption body."""
    out = text or ""
    for m in MARKER_RE.findall(out):
        out = out.replace("\n[gori:v1:%s]" % m, "")
        out = out.replace("[gori:v1:%s]" % m, "")
    return out.rstrip("\n")


def classify(text, is_service, has_media):
    markers = MARKER_RE.findall(text or "")
    tokens = GORI_TOKEN_RE.findall(text or "")
    other_tokens = [t for t in tokens if not MARKER_RE.fullmatch(t)]
    bare = ("gori:v1:" in (text or "")) and not markers
    stripped = strip_markers_exact(text)
    if is_service:
        cls = "service"
    elif markers and stripped.strip() == "":
        cls = "marker_only"
    elif markers:
        cls = "marker_plus_text"
    elif other_tokens or bare or (text or "").lstrip().startswith("[placeholder]"):
        cls = "other_gori_token"
    elif has_media and not (text or ""):
        cls = "media_no_caption"
    elif (text or ""):
        cls = "caption_no_marker"
    elif has_media:
        cls = "media_no_caption"
    else:
        cls = "empty_other"
    return cls, markers, other_tokens, bare, stripped


def kind_of(msg):
    if getattr(msg, "action", None):
        return "service"
    for name in ("video", "document", "photo", "audio", "voice",
                 "animation", "sticker", "poll", "web_preview"):
        if getattr(msg, name, None):
            return name
    if getattr(msg, "media", None):
        return "other_media"
    if (getattr(msg, "message", "") or ""):
        return "text"
    return "empty"


def topic_of(msg):
    reply = getattr(msg, "reply_to", None)
    for cand in (getattr(reply, "reply_to_top_id", None),
                 getattr(msg, "reply_to_top_id", None)):
        if isinstance(cand, int) and cand > 0:
            return cand
    if getattr(reply, "forum_topic", False):
        cand = getattr(reply, "reply_to_msg_id", None)
        if isinstance(cand, int) and cand > 0:
            return cand
    action = getattr(msg, "action", None)
    if action is not None and type(action).__name__ in (
            "MessageActionTopicCreate", "MessageActionTopicEdit"):
        return msg.id
    return 1  # General topic / no thread


def record(msg):
    text = getattr(msg, "message", "") or ""
    cls, markers, other_tokens, bare, stripped = classify(
        text, bool(getattr(msg, "action", None)),
        bool(getattr(msg, "media", None)))
    date = getattr(msg, "date", None)
    rec = {
        "id": msg.id,
        "topic": topic_of(msg),
        "date": date.date().isoformat() if date else None,
        "ts": int(date.timestamp()) if date else None,
        "kind": kind_of(msg),
        "class": cls,
        "cap_len": len(text),
        "stripped_len": len(stripped),
    }
    if markers or other_tokens or bare or cls == "other_gori_token":
        rec.update({
            "markers": markers,
            "other_token_kinds": sorted({
                "gori_fp" if FP_RE.fullmatch(t) else "gori_other"
                for t in other_tokens}),
            "bare_gori_v1": bool(bare),
            "placeholder_prefix": text.lstrip().startswith("[placeholder]"),
            "cap_sha256": sha(text),
            "stripped_sha256": sha(stripped),
            "stripped_ws_sha256": sha(stripped.strip()),
            "sender_id": getattr(msg, "sender_id", None),
            "grouped_id": getattr(msg, "grouped_id", None),
            "edit_ts": (int(msg.edit_date.timestamp())
                        if getattr(msg, "edit_date", None) else None),
        })
    return rec


async def flood_retry(coro_factory, label, stats):
    for attempt in range(12):
        try:
            return await coro_factory()
        except Exception as exc:
            secs = getattr(exc, "seconds", None)
            if secs is None or type(exc).__name__ != "FloodWaitError":
                raise
            stats["flood_waits"] += 1
            stats["flood_seconds"] += int(secs)
            print(json.dumps({"event": "flood_wait", "label": label,
                              "seconds": int(secs)}), flush=True)
            if secs > 900:
                raise
            await asyncio.sleep(int(secs) + 5)
    raise RuntimeError("flood retry exhausted: " + label)


async def get_batch(client, entity, ids, label, stats):
    return await flood_retry(
        lambda: client.get_messages(entity, ids=ids), label, stats)


async def list_topics(client, entity, stats):
    """Forum topic ids/top/closed only (no titles). Raw paging,
    same cursor discipline as telethon_adapter._list_forum_topics_raw."""
    from telethon.tl import functions
    topics, seen = [], set()
    offset_topic = offset_id = offset_date = 0
    server_count = None
    for _page in range(20):
        req = functions.messages.GetForumTopicsRequest(
            peer=entity, offset_date=offset_date, offset_id=offset_id,
            offset_topic=offset_topic, limit=100)
        result = await flood_retry(lambda: client(req), "topics", stats)
        count = getattr(result, "count", None)
        if isinstance(count, int) and count > 0:
            server_count = count
        batch = []
        for t in getattr(result, "topics", []) or []:
            tid = getattr(t, "id", None)
            if isinstance(tid, int) and tid > 0:
                batch.append({"topic": tid,
                              "closed": bool(getattr(t, "closed", False)),
                              "top_message": getattr(t, "top_message", None)})
        if not batch:
            break
        for t in batch:
            if t["topic"] not in seen:
                seen.add(t["topic"])
                topics.append(t)
        if len(batch) < 100:
            break
        offset_topic = batch[-1]["topic"]
        offset_id = batch[-1]["top_message"] or batch[-1]["topic"]
        dates = {}
        for m in getattr(result, "messages", []) or []:
            d = getattr(m, "date", None)
            if getattr(m, "id", None) and d is not None:
                dates[m.id] = int(d.timestamp())
        offset_date = dates.get(offset_id, 0)
        if not offset_date:
            break
    return {"server_count": server_count, "topics": topics}


async def dest_scan(client, dest_id, stats):
    dst = await client.get_entity(dest_id)
    os.makedirs(OUT, exist_ok=True)
    # Pass 1: explicit Tier1 range fetch (missing ids prove as None).
    tier1_ids = list(range(TIER1_LO, TIER1_HI + 1))
    tier1 = []
    for i in range(0, len(tier1_ids), 100):
        chunk = tier1_ids[i:i + 100]
        msgs = await get_batch(client, dst, chunk, "tier1", stats)
        by_id = {m.id: m for m in msgs if m is not None}
        for mid in chunk:
            m = by_id.get(mid)
            tier1.append({"id": mid, "found": m is not None,
                          **({"rec": record(m)} if m is not None else {})})
    with open(os.path.join(OUT, "tier1.json"), "w") as fh:
        json.dump(tier1, fh)
    print(json.dumps({"event": "pass1_tier1_done",
                      "requested": len(tier1_ids),
                      "found": sum(1 for r in tier1 if r["found"])}),
          flush=True)
    # Pass 2: whole-chat sweep, newest first, flood-resume by offset.
    rows, seen = [], set()
    offset_id = 0
    while True:
        try:
            kwargs = {"wait_time": 0.5}
            if offset_id:
                kwargs["offset_id"] = offset_id
            async for msg in client.iter_messages(dst, **kwargs):
                if msg.id in seen:
                    continue
                seen.add(msg.id)
                rows.append(record(msg))
                offset_id = msg.id
                if len(rows) % 5000 == 0:
                    print(json.dumps({"event": "sweep_progress",
                                      "rows": len(rows),
                                      "last_id": msg.id}), flush=True)
            break
        except Exception as exc:
            secs = getattr(exc, "seconds", None)
            if type(exc).__name__ != "FloodWaitError" or secs is None \
                    or secs > 900:
                # Save partial rows before failing loud.
                with open(os.path.join(OUT, "dest_rows_partial.json"),
                          "w") as fh:
                    json.dump(rows, fh)
                raise
            stats["flood_waits"] += 1
            stats["flood_seconds"] += int(secs)
            print(json.dumps({"event": "flood_wait", "label": "sweep",
                              "seconds": int(secs), "rows": len(rows),
                              "resume_offset_id": offset_id}), flush=True)
            await asyncio.sleep(int(secs) + 5)
    rows.sort(key=lambda r: r["id"])
    with open(os.path.join(OUT, "dest_rows.json"), "w") as fh:
        json.dump(rows, fh)
    topics = await list_topics(client, dst, stats)
    with open(os.path.join(OUT, "dest_topics.json"), "w") as fh:
        json.dump(topics, fh)
    by_class = collections.Counter(r["class"] for r in rows)
    by_kind = collections.Counter(r["kind"] for r in rows)
    per_topic_max = {}
    for r in rows:
        per_topic_max[r["topic"]] = max(per_topic_max.get(r["topic"], 0),
                                        r["id"])
    summary = {
        "mode": "dest", "complete": True,
        "sends": 0, "deletes": 0, "writes": 0, "edits": 0,
        "tier1_requested": len(tier1_ids),
        "tier1_found": sum(1 for r in tier1 if r["found"]),
        "sweep_rows": len(rows),
        "sweep_min_id": rows[0]["id"] if rows else None,
        "sweep_max_id": rows[-1]["id"] if rows else None,
        "by_class": dict(sorted(by_class.items())),
        "by_kind": dict(sorted(by_kind.items())),
        "topics_listed": len(topics["topics"]),
        "topics_server_count": topics["server_count"],
        "topics_in_sweep": len(per_topic_max),
        "topic_top_mismatch": [
            {"topic": t["topic"], "listed_top": t["top_message"],
             "sweep_max": per_topic_max.get(t["topic"])}
            for t in topics["topics"]
            if t["top_message"] and per_topic_max.get(t["topic"], 0)
            < t["top_message"]],
        **stats,
    }
    with open(os.path.join(OUT, "summary.json"), "w") as fh:
        json.dump(summary, fh, indent=1)
    print(json.dumps({"event": "summary", **summary}), flush=True)
    return summary


async def source_scan(client, source_id, ids, stats):
    src = await client.get_entity(source_id)
    os.makedirs(OUT, exist_ok=True)
    rows = []
    for i in range(0, len(ids), 100):
        chunk = ids[i:i + 100]
        msgs = await get_batch(client, src, chunk, "source", stats)
        by_id = {m.id: m for m in msgs if m is not None}
        for mid in chunk:
            m = by_id.get(mid)
            if m is None:
                rows.append({"id": mid, "found": False})
                continue
            text = getattr(m, "message", "") or ""
            cls, markers, other_tokens, bare, stripped = classify(
                text, bool(getattr(m, "action", None)),
                bool(getattr(m, "media", None)))
            date = getattr(m, "date", None)
            rows.append({
                "id": mid, "found": True, "topic": topic_of(m),
                "date": date.date().isoformat() if date else None,
                "kind": kind_of(m), "class": cls,
                "cap_len": len(text), "cap_empty": text == "",
                "cap_sha256": sha(text),
                "cap_ws_sha256": sha(text.strip()),
                "stripped_sha256": sha(stripped),
                "markers_in_source": markers,
                "other_token_kinds": sorted({
                    "gori_fp" if FP_RE.fullmatch(t) else "gori_other"
                    for t in other_tokens}),
                "bare_gori_v1": bool(bare),
                "sender_id": getattr(m, "sender_id", None),
                "grouped_id": getattr(m, "grouped_id", None),
            })
        if (i // 100) % 5 == 0:
            print(json.dumps({"event": "source_progress",
                              "done": min(i + 100, len(ids)),
                              "total": len(ids)}), flush=True)
    with open(os.path.join(OUT, "source_rows.json"), "w") as fh:
        json.dump(rows, fh)
    summary = {
        "mode": "source", "complete": True,
        "sends": 0, "deletes": 0, "writes": 0, "edits": 0,
        "requested": len(ids),
        "found": sum(1 for r in rows if r["found"]),
        "cap_empty": sum(1 for r in rows if r.get("cap_empty")),
        "cap_nonempty": sum(1 for r in rows
                            if r["found"] and not r.get("cap_empty")),
        **stats,
    }
    with open(os.path.join(OUT, "summary.json"), "w") as fh:
        json.dump(summary, fh, indent=1)
    print(json.dumps({"event": "summary", **summary}), flush=True)
    return summary


async def main():
    if os.environ.get("GORI_MARKER_SCAN_CONFIRM") != CONFIRM:
        print(json.dumps({"event": "refused",
                          "reason": "confirm env mismatch"}), flush=True)
        return 2
    mode = os.environ.get("MARKER_SCAN_MODE", "")
    if mode not in ("dest", "source"):
        print(json.dumps({"event": "refused", "reason": "bad mode"}),
              flush=True)
        return 2
    from telethon import TelegramClient
    from telethon.sessions import StringSession
    client = TelegramClient(
        StringSession(os.environ["TELEGRAM_SESSION"]),
        int(os.environ["TELEGRAM_API_ID"]),
        os.environ["TELEGRAM_API_HASH"],
        flood_sleep_threshold=0, request_retries=0,
        connection_retries=1, retry_delay=1)
    stats = {"flood_waits": 0, "flood_seconds": 0,
             "started_ts": int(time.time())}
    try:
        force_dc_port_80(client)
        await client.connect()
        force_dc_port_80(client)
        me = await client.get_me()
        if me is None:
            raise RuntimeError("get_me None (not authorized)")
        stats["account_id"] = me.id
        if mode == "dest":
            await dest_scan(client, int(os.environ["NEW_CHAT_ID"]), stats)
        else:
            raw = os.environ.get("SOURCE_IDS", "")
            ids = [int(x) for x in re.split(r"[,\s]+", raw.strip()) if x]
            if not ids or len(ids) > 20000:
                raise RuntimeError("source ids empty or over cap")
            await source_scan(client, int(os.environ["OLD_CHAT_ID"]),
                              ids, stats)
        return 0
    except Exception as exc:
        os.makedirs(OUT, exist_ok=True)
        err = {"mode": mode, "complete": False, "sends": 0, "deletes": 0,
               "writes": 0, "edits": 0,
               "error": "%s: %s" % (type(exc).__name__, str(exc)[:300]),
               **stats}
        with open(os.path.join(OUT, "summary.json"), "w") as fh:
            json.dump(err, fh, indent=1)
        print(json.dumps({"event": "error", **err}), flush=True)
        return 1
    finally:
        try:
            await client.disconnect()
        except Exception:
            pass


if __name__ == "__main__":
    raise SystemExit(asyncio.run(main()))
