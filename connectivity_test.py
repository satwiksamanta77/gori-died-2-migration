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
    p = argparse.ArgumentParser(); p.add_argument("--mode", choices=("account","bot","turso","dest-topic","download-probe"), required=True)
    p.add_argument("--shard", default="0"); p.add_argument("--execute", action="store_true")
    p.add_argument("--topic", type=int, default=4137); p.add_argument("--limit", type=int, default=15); p.add_argument("--msg", type=int, default=64503); p.add_argument("--chat", choices=("old","new"), default="old")
    a = p.parse_args(argv)
    if not a.execute:
        print(json.dumps({"event":"dry_run_plan","mode":a.mode,"sends":0,"writes":0})); return 0
    if env.get("GORI_CONNECTIVITY_CONFIRM") != CONFIRM:
        print(json.dumps({"event":"config_error","error":"confirm mismatch"})); return 4
    need = {"account": ("TELEGRAM_SESSION","TELEGRAM_API_ID","TELEGRAM_API_HASH","OLD_CHAT_ID","NEW_CHAT_ID"),
            "dest-topic": ("TELEGRAM_SESSION","TELEGRAM_API_ID","TELEGRAM_API_HASH","NEW_CHAT_ID"),
            "download-probe": ("TELEGRAM_SESSION","TELEGRAM_API_ID","TELEGRAM_API_HASH","OLD_CHAT_ID","NEW_CHAT_ID"),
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
