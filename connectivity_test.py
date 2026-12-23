#!/usr/bin/env python3
"""Gori connectivity test -- READ-ONLY. No send/delete/upload/write.

Modes: account (get_me + source/dest entity + newest ids), bot
(get_me only), turso (SELECT counts only via pipeline HTTP).
Dry-run default; real needs --execute + GORI_CONNECTIVITY_CONFIRM=
CONNECTIVITY-ONLY. Secrets by env name only, scrubbed from output.
"""
from __future__ import annotations
import argparse, asyncio, json, os, re, sys, time, urllib.request, urllib.error
sys.path.insert(0, os.path.join(os.path.dirname(os.path.abspath(__file__)), "src"))
from gori_deploy.telethon_adapter import force_dc_port_80  # noqa: E402

CONFIRM = "CONNECTIVITY-ONLY"

# Read-only helpers inlined 2026-12-23 (B5): the former session-test
# send/delete door was retired; nothing here can send or delete.
_SECRET_PATTERNS = (
    re.compile(r"\b\d{6,}:[A-Za-z0-9_-]{30,}\b"),          # bot token
    re.compile(r"\beyJ[A-Za-z0-9_-]+\.[A-Za-z0-9_-]+\.[A-Za-z0-9_-]+\b"),  # JWT
    re.compile(r"(?i)\bBearer\s+\S+"),
    re.compile(r"\b[0-9a-fA-F]{32,}\b"),                    # long hex
    re.compile(r"\b[A-Za-z0-9+/_-]{40,}={0,2}\b"),          # long base64-ish
)

def scrub(text, env):
    text = str(text)
    for value in (env or {}).values():
        if value and len(str(value)) >= 6:
            text = text.replace(str(value), "<redacted>")
    for pat in _SECRET_PATTERNS:
        text = pat.sub("<redacted>", text)
    return text

def emit(env, **fields):
    print(scrub(json.dumps(fields, default=str), env), flush=True)

async def _newest_id(client, entity):
    async for msg in client.iter_messages(entity, limit=1):
        return msg.id
    return None

def build_client(env, mode):
    """Real Telethon client from env NAMES only (lazy import)."""
    from telethon import TelegramClient
    from telethon.sessions import StringSession
    api_id = int(env["TELEGRAM_API_ID"])
    if mode == "bot":
        _sess = StringSession()
        _sess.set_dc(5, "91.108.56.130", 80)  # empty bot session defaults DC2; port80/DC2 fails (gori-watch lesson, DC5 verified)
        client = TelegramClient(_sess, api_id, env["TELEGRAM_API_HASH"],
                                flood_sleep_threshold=0, request_retries=0,
                                connection_retries=1, retry_delay=1)
        orig_connect = client.connect
        async def _connect():
            await orig_connect()
            if not await client.is_user_authorized():
                await client.sign_in(bot_token=env["BOT_TOKEN"])
        client.connect = _connect
        return client
    return TelegramClient(StringSession(env["TELEGRAM_SESSION"]), api_id,
                          env["TELEGRAM_API_HASH"],
                          flood_sleep_threshold=0, request_retries=0,
                          connection_retries=1, retry_delay=1)

async def run_account(client, *, shard, source_id, dest_id, env):
    r = {"shard": shard, "pass": False, "sends": 0, "writes": 0}
    try:
        force_dc_port_80(client); await client.connect(); force_dc_port_80(client)
        me = await client.get_me()
        if me is None: raise RuntimeError("get_me None (not authorized)")
        r.update(account_id=me.id, username=getattr(me, "username", None))
        src = await client.get_entity(source_id); dst = await client.get_entity(dest_id)
        r["source_title"] = getattr(src, "title", None); r["dest_title"] = getattr(dst, "title", None)
        r["source_newest_id"] = await _newest_id(client, src)
        r["dest_newest_id"] = await _newest_id(client, dst)
        r["pass"] = True
    except Exception as e:
        r["error"] = scrub(f"{type(e).__name__}: {e}", env)
    finally:
        try: await client.disconnect()
        except Exception: pass
    emit(env, event="summary", **r); return r

async def run_bot(client, *, env):
    r = {"shard": "bot", "pass": False, "sends": 0}
    try:
        force_dc_port_80(client); await client.connect(); force_dc_port_80(client)
        me = await client.get_me()
        if me is None: raise RuntimeError("bot get_me None")
        r.update(account_id=me.id, username=getattr(me, "username", None), **{"pass": True})
    except Exception as e:
        r["error"] = scrub(f"{type(e).__name__}: {e}", env); r["error_class"] = type(e).__name__
        # Distinguish invalid token vs MTProto/DC failure: Bot API getMe
        # is read-only, sends nothing.
        try:
            import urllib.request as u
            with u.urlopen("https://api.telegram.org/bot" + env["BOT_TOKEN"] + "/getMe", timeout=20) as resp:
                d = json.loads(resp.read())
            r["bot_api_ok"] = bool(d.get("ok")); r["bot_api_username"] = (d.get("result") or {}).get("username")
        except Exception as e2:
            r["bot_api_ok"] = False; r["bot_api_error"] = scrub(f"{type(e2).__name__}: {e2}", env)
    finally:
        try: await client.disconnect()
        except Exception: pass
    emit(env, event="summary", **r); return r

async def run_dest_topic(client, *, shard, dest_id, topic_id, limit, env):
    """READ-ONLY dest topic tail: id/date/size/Index/marker only."""
    import hashlib
    r = {"shard": shard, "pass": False, "sends": 0, "writes": 0,
         "dest_topic_id": topic_id, "messages": []}
    try:
        force_dc_port_80(client); await client.connect(); force_dc_port_80(client)
        me = await client.get_me()
        if me is None: raise RuntimeError("get_me None")
        r["username"] = getattr(me, "username", None)
        dst = await client.get_entity(dest_id)
        async for msg in client.iter_messages(dst, limit=limit,
                                              reply_to=topic_id):
            cap = getattr(msg, "message", "") or ""
            m = re.search(r"Index:\s*(\d+)", cap)
            doc = getattr(msg, "document", None)
            size = getattr(doc, "size", None) if doc else None
            if size is None:
                media = getattr(msg, "media", None)
                size = getattr(media, "size", None) if media else None
            r["messages"].append({
                "id": msg.id,
                "date": str(getattr(msg, "date", "")),
                "size": size,
                "index": int(m.group(1)) if m else None,
                "marker": "[gori:v1:" in cap,
                "caption_sha256": hashlib.sha256(
                    cap.encode()).hexdigest()[:12],
                "caption_len": len(cap)})
        r["count"] = len(r["messages"])
        r["pass"] = True
    except Exception as e:
        r["error"] = scrub(f"{type(e).__name__}: {e}", env)
    finally:
        try: await client.disconnect()
        except Exception: pass
    emit(env, event="dest_topic", **r); return r


async def run_dest_check(client, *, shard, dest_id, topic_id, msg_id,
                         limit, env):
    """READ-ONLY: one dest message's reply/topic fields + topic tail."""
    import hashlib
    r = {"shard": shard, "pass": False, "sends": 0, "writes": 0,
         "msg_id": msg_id, "dest_topic_id": topic_id, "tail": []}
    try:
        force_dc_port_80(client); await client.connect(); force_dc_port_80(client)
        me = await client.get_me()
        if me is None: raise RuntimeError("get_me None")
        r["username"] = getattr(me, "username", None)
        dst = await client.get_entity(dest_id)
        msgs = await client.get_messages(dst, ids=msg_id)
        msg = msgs[0] if isinstance(msgs, list) else msgs
        if msg is None:
            r["found"] = False
        else:
            reply = getattr(msg, "reply_to", None)
            cap = getattr(msg, "message", "") or ""
            doc = getattr(msg, "document", None)
            r.update(found=True,
                     reply_to_msg_id=getattr(reply, "reply_to_msg_id", None),
                     reply_to_top_id=getattr(reply, "reply_to_top_id", None),
                     forum_topic=bool(getattr(reply, "forum_topic", False)),
                     size=getattr(doc, "size", None) if doc else None,
                     caption_sha256=hashlib.sha256(cap.encode()).hexdigest()[:12],
                     caption_prefix=cap[:40])
        async for m in client.iter_messages(dst, limit=limit,
                                            reply_to=topic_id):
            cap = getattr(m, "message", "") or ""
            r["tail"].append({"id": m.id,
                              "index": (re.search(r"Index:\s*(\d+)", cap)
                                        .group(1) if re.search(
                                            r"Index:\s*(\d+)", cap)
                                        else None),
                              "placeholder": cap.lstrip().startswith(
                                  "[placeholder]")})
        r["pass"] = True
    except Exception as e:
        r["error"] = scrub(f"{type(e).__name__}: {e}", env)
    finally:
        try: await client.disconnect()
        except Exception: pass
    emit(env, event="dest_check", **r); return r


async def run_download_probe(client, *, shard, source_id, msg_id, env):
    """READ-ONLY: first-chunk probes across port/retries configs.
    Each config is a fresh client, sequential, same session."""
    r = {"shard": shard, "pass": False, "sends": 0, "writes": 0,
         "msg_id": msg_id, "probes": []}
    from telethon import TelegramClient
    from telethon.sessions import StringSession
    from gori_deploy.telethon_adapter import force_dc_port
    for port, retries in ((443,0),):
        c = TelegramClient(StringSession(env["TELEGRAM_SESSION"]),
            int(env["TELEGRAM_API_ID"]), env["TELEGRAM_API_HASH"],
            flood_sleep_threshold=0, request_retries=retries,
            connection_retries=2, retry_delay=1)
        t0=time.time()
        try:
            force_dc_port(c, port); await c.connect(); force_dc_port(c, port)
            me=await c.get_me(); r["username"]=getattr(me,"username",None)
            r["session_dc"]=getattr(c.session,"dc_id",None)
            src=await c.get_entity(source_id)
            msgs=await c.get_messages(src, ids=msg_id)
            msg=msgs[0] if isinstance(msgs,list) else msgs
            doc=getattr(msg,"document",None)
            r["doc_dc"]=getattr(doc,"dc_id",None); r["doc_size"]=getattr(doc,"size",None)
            got=False
            for cs,off in ((128*1024,0),(32*1024,0),(128*1024,1024*1024)):
                tt=time.time()
                try:
                    async for chunk in c.iter_download(msg, chunk_size=cs, offset=off):
                        r["probes"].append({"port":port,"retries":retries,"ok":True,
                            "chunk":cs,"offset":off,
                            "bytes":len(chunk),"secs":round(time.time()-tt,2)})
                        got=True; break
                except Exception as e:
                    r["probes"].append({"port":port,"retries":retries,"ok":False,
                        "chunk":cs,"offset":off,
                        "error":scrub(f"{type(e).__name__}: {e}",env),
                        "secs":round(time.time()-tt,2)})
            if not got: raise RuntimeError("all chunk probes failed")
        except Exception as e:
            r["probes"].append({"port":port,"retries":retries,"ok":False,
                "error":scrub(f"{type(e).__name__}: {e}",env),
                "secs":round(time.time()-t0,2)})
        finally:
            try: await c.disconnect()
            except Exception: pass
    r["pass"]=any(p["ok"] for p in r["probes"])
    emit(env, event="download_probe", **r); return r

# --- Lane A diagnostic probe (2026-12-23): READ-ONLY GetFile matrix ---
# Target vs control message, fresh sequential client per config (same
# session, never parallel), request_retries=0, connection_retries=0,
# flood_sleep_threshold=0. Control is probed FIRST in every client so a
# hanging target cannot poison the control result. No sends/writes.
DIAG_TIMEOUT_S = 15

def _diag_media_info(msg):
    doc = getattr(msg, "document", None)
    photo = getattr(msg, "photo", None)
    media = getattr(msg, "media", None)
    info = {"msg_id": getattr(msg, "id", None),
            "date": str(getattr(msg, "date", "")),
            "grouped": bool(getattr(msg, "grouped_id", None)),
            "media_type": type(media).__name__ if media else None,
            "ttl_seconds": getattr(media, "ttl_seconds", None)}
    obj = doc or photo
    if obj is not None:
        info.update(dc_id=getattr(obj, "dc_id", None),
                    size=getattr(obj, "size", None),
                    mime=getattr(obj, "mime_type", None),
                    has_file_reference=bool(
                        getattr(obj, "file_reference", None)))
        attrs = []
        for a in (getattr(obj, "attributes", None) or []):
            attrs.append({"cls": type(a).__name__,
                          "w": getattr(a, "w", None),
                          "h": getattr(a, "h", None),
                          "duration": getattr(a, "duration", None),
                          "voice": getattr(a, "voice", None),
                          "round_message": getattr(
                              a, "round_message", None)})
        info["attributes"] = attrs
        for key in ("thumbs", "video_thumbs", "sizes"):
            vals = getattr(obj, key, None)
            if vals:
                info[key] = [{"cls": type(t).__name__,
                              "type": getattr(t, "type", None),
                              "w": getattr(t, "w", None),
                              "h": getattr(t, "h", None),
                              "size": getattr(t, "size", None)}
                             for t in vals]
    return info

def _diag_location(msg, thumb_size=""):
    from telethon.tl.types import (InputDocumentFileLocation,
                                   InputPhotoFileLocation)
    doc = getattr(msg, "document", None)
    if doc is not None:
        return InputDocumentFileLocation(
            id=doc.id, access_hash=doc.access_hash,
            file_reference=doc.file_reference, thumb_size=thumb_size)
    photo = getattr(msg, "photo", None)
    if photo is not None:
        return InputPhotoFileLocation(
            id=photo.id, access_hash=photo.access_hash,
            file_reference=photo.file_reference,
            thumb_size=thumb_size or "m")
    raise RuntimeError("message has no document/photo")

async def _diag_getfile(client, msg, *, sender_kind, cdn, env,
                        thumb_size="", precise=None, offset=0,
                        limit=131072):
    """One raw upload.GetFile. sender_kind: direct (exported sender to
    the document DC, Telethon's own route; main sender when same DC),
    main (session-DC sender regardless), other (exported sender to a
    DC that is neither session nor document DC). Follows a CDN
    redirect with one GetCdnFile when the server returns one."""
    import asyncio as _a
    from telethon.tl.functions.upload import (GetCdnFileRequest,
                                              GetFileRequest)
    doc = getattr(msg, "document", None) or getattr(msg, "photo", None)
    doc_dc = getattr(doc, "dc_id", None)
    session_dc = getattr(client.session, "dc_id", None)
    sender, borrowed_dc = None, None
    t0 = time.time()
    out = {"sender": sender_kind, "cdn_supported": cdn,
           "thumb_size": thumb_size or None, "precise": precise,
           "offset": offset, "limit": limit, "doc_dc": doc_dc,
           "session_dc": session_dc, "ok": False}
    try:
        if sender_kind == "main" or doc_dc == session_dc and \
                sender_kind == "direct":
            sender = client._sender
            out["sender_dc"] = session_dc
        else:
            if sender_kind == "direct":
                borrowed_dc = doc_dc
            else:  # other
                borrowed_dc = next(
                    d for d in (2, 5, 4, 3, 1)
                    if d not in (doc_dc, session_dc))
            sender = await _a.wait_for(
                client._borrow_exported_sender(borrowed_dc),
                DIAG_TIMEOUT_S)
            out["sender_dc"] = borrowed_dc
        req = GetFileRequest(location=_diag_location(msg, thumb_size),
                             offset=offset, limit=limit,
                             precise=precise, cdn_supported=cdn)
        result = await _a.wait_for(client._call(sender, req),
                                   DIAG_TIMEOUT_S)
        out["result_type"] = type(result).__name__
        data = getattr(result, "bytes", None)
        if data is not None:
            out["bytes"] = len(data)
            out["ok"] = len(data) > 0
        elif type(result).__name__ == "FileCdnRedirect":
            out["cdn_redirect_dc"] = getattr(result, "dc_id", None)
            cdn_client = await _a.wait_for(
                client._get_cdn_client(result), DIAG_TIMEOUT_S)
            for attr in ("request_retries", "_request_retries"):
                if hasattr(cdn_client, attr):
                    setattr(cdn_client, attr, 0)
            cdn_client.flood_sleep_threshold = 0
            try:
                cres = await _a.wait_for(
                    cdn_client._call(
                        cdn_client._sender,
                        GetCdnFileRequest(
                            file_token=result.file_token,
                            offset=offset, limit=limit)),
                    DIAG_TIMEOUT_S)
                out["cdn_result_type"] = type(cres).__name__
                cdata = getattr(cres, "bytes", None)
                out["bytes"] = len(cdata) if cdata is not None else 0
                out["ok"] = bool(cdata)
            finally:
                try: await cdn_client.disconnect()
                except Exception: pass
        else:
            out["bytes"] = 0
    except Exception as e:
        out["error"] = scrub(f"{type(e).__name__}: {e}", env)
        out["error_class"] = type(e).__name__
        secs = getattr(e, "seconds", None)
        if secs is not None:
            out["flood_seconds"] = secs
    finally:
        if borrowed_dc is not None and sender is not None:
            try: client._return_exported_sender(borrowed_dc)
            except Exception: pass
        out["secs"] = round(time.time() - t0, 2)
    return out

def _diag_client(env, conn_name, port):
    from telethon import TelegramClient
    from telethon.network.connection.http import ConnectionHttp
    from telethon.network.connection.tcpabridged import \
        ConnectionTcpAbridged
    from telethon.network.connection.tcpfull import ConnectionTcpFull
    from telethon.network.connection.tcpintermediate import \
        ConnectionTcpIntermediate
    from telethon.sessions import StringSession
    conns = {"tcp-full": ConnectionTcpFull,
             "tcp-abridged": ConnectionTcpAbridged,
             "tcp-intermediate": ConnectionTcpIntermediate,
             "http": ConnectionHttp}
    sess = StringSession(env["TELEGRAM_SESSION"])
    # Main connection must really use the probed port: rewrite the
    # session DC port (force_dc_port only rewrites DC options, which
    # govern exported/cross-DC senders).
    if sess.dc_id and sess.server_address:
        sess.set_dc(sess.dc_id, sess.server_address, port)
    return TelegramClient(
        sess, int(env["TELEGRAM_API_ID"]), env["TELEGRAM_API_HASH"],
        connection=conns[conn_name], flood_sleep_threshold=0,
        request_retries=0, connection_retries=0, retry_delay=1,
        timeout=10, receive_updates=False, auto_reconnect=False)

async def run_diag_probe(*, shard, source_id, target_id, control_id,
                         env):
    """READ-ONLY matrix: media info, transport x port, then (only if
    the target fails everywhere and the control works) CDN / sender /
    thumb / precise / offset / limit variants. Stops early on a
    working target route (confirmed with a second chunk) or on any
    FloodWait. pass = matrix completed, route_found says whether any
    route returned target bytes."""
    import asyncio as _a
    from gori_deploy.telethon_adapter import force_dc_port
    r = {"shard": shard, "pass": False, "sends": 0, "writes": 0,
         "target_id": target_id, "control_id": control_id,
         "route_found": False, "probes": []}
    flood = {"hit": False}

    async def fresh(conn, port):
        c = _diag_client(env, conn, port)
        force_dc_port(c, port)
        await _a.wait_for(c.connect(), DIAG_TIMEOUT_S)
        force_dc_port(c, port)
        src = await _a.wait_for(c.get_entity(source_id),
                                DIAG_TIMEOUT_S)
        msgs = await _a.wait_for(
            c.get_messages(src, ids=[target_id, control_id]),
            DIAG_TIMEOUT_S)
        by_id = {m.id: m for m in msgs if m is not None}
        return c, by_id

    def record(phase, conn, port, msg_id, res):
        row = {"phase": phase, "conn": conn, "port": port,
               "msg_id": msg_id, **res}
        r["probes"].append(row)
        emit(env, event="diag_probe", **row)
        if res.get("flood_seconds") is not None or \
                "Flood" in str(res.get("error_class", "")):
            flood["hit"] = True
        return row

    async def probe_pair(phase, conn, port, **kw):
        """Fresh client; control first, then target. Returns target
        row or None when the client itself failed."""
        c = None
        try:
            c, by_id = await fresh(conn, port)
            r.setdefault("session_dc",
                         getattr(c.session, "dc_id", None))
            for mid in (control_id, target_id):
                msg = by_id.get(mid)
                if msg is None:
                    row = record(phase, conn, port, mid,
                                 {"ok": False,
                                  "error": "message not fetched"})
                    if mid == target_id:
                        return row
                    continue
                # Thumb/offset variants are per-message sized.
                mkw = dict(kw)
                if mkw.pop("thumb_smallest", False):
                    doc = getattr(msg, "document", None)
                    thumbs = getattr(doc, "thumbs", None) or []
                    mkw["thumb_size"] = (
                        getattr(thumbs[0], "type", "") if thumbs
                        else "")
                    if not mkw["thumb_size"]:
                        row = record(phase, conn, port, mid,
                                     {"ok": False,
                                      "error": "no thumb available"})
                        if mid == target_id:
                            return row
                        continue
                if mkw.pop("offset_mid", False):
                    doc = getattr(msg, "document", None)
                    size = getattr(doc, "size", 0) or 0
                    mkw["offset"] = (size // 2) // 4096 * 4096
                res = await _diag_getfile(c, msg, env=env, **mkw)
                row = record(phase, conn, port, mid, res)
                if flood["hit"]:
                    return row if mid == target_id else None
                if mid == target_id:
                    return row
            return None
        except Exception as e:
            row = record(phase, conn, port, target_id,
                         {"ok": False,
                          "error": scrub(
                              f"client: {type(e).__name__}: {e}", env),
                          "error_class": type(e).__name__,
                          "flood_seconds": getattr(e, "seconds", None)})
            return row
        finally:
            if c is not None:
                try: await c.disconnect()
                except Exception: pass
            await _a.sleep(1)

    try:
        # Phase M: media info + DC options (tcp-full 443).
        c, by_id = await fresh("tcp-full", 443)
        try:
            me = await _a.wait_for(c.get_me(), DIAG_TIMEOUT_S)
            r["username"] = getattr(me, "username", None)
            r["session_dc"] = getattr(c.session, "dc_id", None)
            r["media"] = [_diag_media_info(by_id[i])
                          for i in (target_id, control_id)
                          if i in by_id]
            from telethon.tl.functions.help import GetConfigRequest
            cfg = await _a.wait_for(c(GetConfigRequest()),
                                    DIAG_TIMEOUT_S)
            r["dc_options"] = [
                {"id": o.id, "port": o.port, "cdn": bool(o.cdn),
                 "media_only": bool(getattr(o, "media_only", False)),
                 "ipv6": bool(o.ipv6),
                 "static": bool(getattr(o, "static", False))}
                for o in cfg.dc_options if not o.ipv6]
            force_dc_port(c, 443)
        finally:
            try: await c.disconnect()
            except Exception: pass
            await _a.sleep(1)
        emit(env, event="diag_media", shard=shard,
             session_dc=r.get("session_dc"), media=r.get("media"),
             dc_options=r.get("dc_options"), sends=0, writes=0)

        # Phase T: transport x port, direct sender, cdn off.
        for conn in ("tcp-full", "tcp-abridged", "tcp-intermediate",
                     "http"):
            for port in (443, 80):
                if flood["hit"] or r["route_found"]:
                    break
                row = await probe_pair(
                    "transport", conn, port, sender_kind="direct",
                    cdn=False)
                if row and row.get("ok"):
                    r["route_found"] = True
                    r["route"] = {k: row.get(k) for k in
                                  ("phase", "conn", "port", "sender",
                                   "cdn_supported", "bytes", "secs")}
                    # Confirm with a second chunk on the same route.
                    await probe_pair(
                        "confirm", conn, port, sender_kind="direct",
                        cdn=False, offset=131072)
            if flood["hit"] or r["route_found"]:
                break

        control_ok = any(p["msg_id"] == control_id and p.get("ok")
                         for p in r["probes"])
        r["control_ok"] = control_ok
        # Phase V: variants, only when target failed everywhere but
        # the control proves the route class works.
        if not r["route_found"] and not flood["hit"] and control_ok:
            variants = [
                ("cdn-true", dict(sender_kind="direct", cdn=True)),
                ("cdn-none", dict(sender_kind="direct", cdn=None)),
                ("main-sender", dict(sender_kind="main", cdn=False)),
                ("other-dc", dict(sender_kind="other", cdn=False)),
                ("thumb", dict(sender_kind="direct", cdn=False,
                               thumb_smallest=True)),
                ("precise", dict(sender_kind="direct", cdn=False,
                                 precise=True)),
                ("offset-mid", dict(sender_kind="direct", cdn=False,
                                    offset_mid=True)),
                ("limit-4096", dict(sender_kind="direct", cdn=False,
                                    limit=4096)),
            ]
            for phase, kw in variants:
                if flood["hit"] or r["route_found"]:
                    break
                if phase == "main-sender" and \
                        r.get("session_dc") == next(
                            (m.get("dc_id") for m in r.get("media", [])
                             if m["msg_id"] == target_id), None):
                    emit(env, event="diag_probe", phase=phase,
                         msg_id=target_id, ok=False,
                         skipped="session_dc == doc_dc (same as direct)")
                    continue
                row = await probe_pair(phase, "tcp-full", 443, **kw)
                if row and row.get("ok") and not kw.get(
                        "thumb_smallest"):
                    r["route_found"] = True
                    r["route"] = {k: row.get(k) for k in
                                  ("phase", "conn", "port", "sender",
                                   "cdn_supported", "bytes", "secs",
                                   "cdn_redirect_dc")}
        r["flood_hit"] = flood["hit"]
        r["target_ok_count"] = sum(
            1 for p in r["probes"]
            if p["msg_id"] == target_id and p.get("ok"))
        r["control_ok"] = any(p["msg_id"] == control_id and p.get("ok")
                              for p in r["probes"])
        r["pass"] = not flood["hit"]
    except Exception as e:
        r["error"] = scrub(f"{type(e).__name__}: {e}", env)
        if getattr(e, "seconds", None) is not None:
            r["flood_hit"] = True
    emit(env, event="diag_summary", **{k: v for k, v in r.items()
                                       if k != "probes"},
         probe_count=len(r["probes"]))
    return r


def turso_select(url, token, sql):
    base = url.strip().rstrip("/")
    if base.startswith("libsql://"): base = "https://" + base[len("libsql://"):]
    body = json.dumps({"requests": [
        {"type": "execute", "stmt": {"sql": sql}}, {"type": "close"}]}).encode()
    last = None
    for attempt in range(6):  # read-only SELECT: retry ambiguous drops safely
        try:
            req = urllib.request.Request(base + "/v2/pipeline", data=body, method="POST")
            req.add_header("Authorization", "Bearer " + token)
            req.add_header("Content-Type", "application/json")
            with urllib.request.urlopen(req, timeout=30) as resp:
                data = json.loads(resp.read())
            res = data["results"][0]
            if res["type"] == "error": raise RuntimeError(str(res["error"]))
            rows = res["response"]["result"]["rows"]
            return [[c.get("value") for c in row] for row in rows]
        except Exception as e:
            last = e; time.sleep(1 + attempt)
    raise last

def run_turso(env):
    r = {"shard": "turso", "pass": False, "writes": 0}
    try:
        url, token = env["TURSO_URL"].strip().strip("\"\x27"), env["TURSO_DB_TOKEN"].strip().strip("\"\x27")
        r["token_len"]=len(token); r["token_dots"]=token.count("."); r["url_scheme"]=url.split("://")[0] if "://" in url else "none"
        try:
            import base64 as b64
            payload = token.split(".")[1]; payload += "=" * (-len(payload) % 4)
            claims = json.loads(b64.urlsafe_b64decode(payload))
            r["jwt_claim_keys"] = sorted(claims.keys()); r["jwt_exp"] = claims.get("exp"); r["jwt_iat"] = claims.get("iat")
        except Exception: r["jwt_claim_keys"] = "undecodable"
        if not url or not token: raise RuntimeError("TURSO_URL/TURSO_DB_TOKEN empty")
        r["host"] = url.split("://")[-1].split("/")[0]
        r["uploads_by_status"] = {row[0]: int(row[1]) for row in turso_select(
            url, token, "SELECT status, COUNT(*) FROM uploads GROUP BY status")}
        r["topics"] = int(turso_select(url, token, "SELECT COUNT(*) FROM topics")[0][0])
        r["pending_by_topic"] = [
            {"topic_root": row[0], "pending": int(row[1])} for row in turso_select(
                url, token,
                "SELECT topic_root, COUNT(*) FROM uploads WHERE status='pending' "
                "GROUP BY topic_root ORDER BY COUNT(*) DESC")]
        r["pass"] = True
    except Exception as e:
        r["error"] = scrub(f"{type(e).__name__}: {e}", env); r["error_class"] = type(e).__name__
    emit(env, event="summary", **r); return r

def main(argv=None, environ=None) -> int:
    env = os.environ if environ is None else environ
    p = argparse.ArgumentParser(); p.add_argument("--mode", choices=("account","bot","turso","dest-topic","download-probe","diag-probe","dest-check"), required=True)
    p.add_argument("--shard", default="0"); p.add_argument("--execute", action="store_true")
    p.add_argument("--topic", type=int, default=4137); p.add_argument("--limit", type=int, default=15); p.add_argument("--msg", type=int, default=64503); p.add_argument("--chat", choices=("old","new"), default="old"); p.add_argument("--control", type=int, default=64504)
    a = p.parse_args(argv)
    if not a.execute:
        print(json.dumps({"event":"dry_run_plan","mode":a.mode,"sends":0,"writes":0})); return 0
    if env.get("GORI_CONNECTIVITY_CONFIRM") != CONFIRM:
        print(json.dumps({"event":"config_error","error":"confirm mismatch"})); return 4
    need = {"account": ("TELEGRAM_SESSION","TELEGRAM_API_ID","TELEGRAM_API_HASH","OLD_CHAT_ID","NEW_CHAT_ID"),
            "dest-topic": ("TELEGRAM_SESSION","TELEGRAM_API_ID","TELEGRAM_API_HASH","NEW_CHAT_ID"),
            "download-probe": ("TELEGRAM_SESSION","TELEGRAM_API_ID","TELEGRAM_API_HASH","OLD_CHAT_ID","NEW_CHAT_ID"),
            "diag-probe": ("TELEGRAM_SESSION","TELEGRAM_API_ID","TELEGRAM_API_HASH","OLD_CHAT_ID"),
            "dest-check": ("TELEGRAM_SESSION","TELEGRAM_API_ID","TELEGRAM_API_HASH","NEW_CHAT_ID"),
            "bot": ("BOT_TOKEN","TELEGRAM_API_ID","TELEGRAM_API_HASH"),
            "turso": ("TURSO_URL","TURSO_DB_TOKEN")}[a.mode]
    missing = [k for k in need if not env.get(k)]
    if missing:
        print(json.dumps({"event":"config_error","missing":missing})); return 4
    env = dict(env)
    for k in ("BOT_TOKEN","TURSO_URL","TURSO_DB_TOKEN"):
        if env.get(k): env[k] = env[k].strip().strip('"').strip("'")
    if a.mode == "bot":
        t = env.get("BOT_TOKEN","")
        print(json.dumps({"event":"bot_token_shape","len":len(t),"colon":t.count(":"),"digits_before_colon":t.split(":")[0].isdigit()}))
    if a.mode == "turso": r = run_turso(env)
    elif a.mode == "bot": r = asyncio.run(run_bot(build_client(env, "bot"), env=env))
    elif a.mode == "dest-check": r = asyncio.run(run_dest_check(
        build_client(env, "account"), shard=a.shard,
        dest_id=int(env["NEW_CHAT_ID"]), topic_id=a.topic,
        msg_id=a.msg, limit=a.limit, env=env))
    elif a.mode == "diag-probe": r = asyncio.run(run_diag_probe(
        shard=a.shard, source_id=int(env["OLD_CHAT_ID"]),
        target_id=a.msg, control_id=a.control, env=env))
    elif a.mode == "download-probe": r = asyncio.run(run_download_probe(
        build_client(env, "account"), shard=a.shard,
        source_id=int(env["OLD_CHAT_ID"] if a.chat=="old" else env["NEW_CHAT_ID"]), msg_id=a.msg, env=env))
    elif a.mode == "dest-topic": r = asyncio.run(run_dest_topic(
        build_client(env, "account"), shard=a.shard,
        dest_id=int(env["NEW_CHAT_ID"]), topic_id=a.topic,
        limit=a.limit, env=env))
    else: r = asyncio.run(run_account(build_client(env, "account"), shard=a.shard,
                                      source_id=int(env["OLD_CHAT_ID"]), dest_id=int(env["NEW_CHAT_ID"]), env=env))
    return 0 if r["pass"] else 2

if __name__ == "__main__":
    raise SystemExit(main())
