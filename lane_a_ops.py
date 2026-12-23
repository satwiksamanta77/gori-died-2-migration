#!/usr/bin/env python3
"""Lane A operator ops (2026-12-23) -- narrow, confirm-gated.

Modes:
  backup-edit-test  Dummy DOCUMENT in Backup topic 4119 (dest chat):
                    send -> edit media+caption in place -> verify ->
                    delete -> verify gone. Proves a document
                    placeholder can later be replaced by the real
                    file at the same topic position. Shard session
                    only, flood_sleep_threshold=0, retries=0.
  doubt-skip        CAS toggle topics.skip for Doubt 93448 only
                    (1->0 before mini-append, 0->1 restore after),
                    epoch-asserted, meta-audited. Refuses while the
                    topic is claimed.

Dry-run is the default (plan only, no secrets needed). Real run
needs --execute + GORI_LANE_A_CONFIRM matching the mode.
"""
from __future__ import annotations
import argparse, asyncio, json, os, sys, tempfile, time
sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
from connectivity_test import emit, scrub  # noqa: E402

BACKUP_TOPIC_ID = 4119
DOUBT_TOPIC_ROOT = 93448
CONFIRMS = {"backup-edit-test": "BACKUP-EDIT-TEST",
            "doubt-skip": "DOUBT-SKIP",
            "cursor-restore": "CURSOR-RESTORE"}


async def run_backup_edit_test(env):
    from telethon import TelegramClient
    from telethon.sessions import StringSession
    sys.path.insert(0, os.path.join(
        os.path.dirname(os.path.abspath(__file__)), "src"))
    from gori_deploy.telethon_adapter import force_dc_port
    r = {"pass": False, "topic_id": BACKUP_TOPIC_ID}
    sess = StringSession(env["TELEGRAM_SESSION"])
    if sess.dc_id and sess.server_address:
        sess.set_dc(sess.dc_id, sess.server_address, 443)
    client = TelegramClient(
        sess, int(env["TELEGRAM_API_ID"]), env["TELEGRAM_API_HASH"],
        flood_sleep_threshold=0, request_retries=0,
        connection_retries=0, retry_delay=1, timeout=15,
        receive_updates=False, auto_reconnect=False)
    msg_id = None
    stamp = int(time.time())
    try:
        force_dc_port(client, 443)
        await asyncio.wait_for(client.connect(), 20)
        force_dc_port(client, 443)
        me = await client.get_me()
        if me is None:
            raise RuntimeError("get_me None (not authorized)")
        r["username"] = getattr(me, "username", None)
        dest = await client.get_entity(int(env["NEW_CHAT_ID"]))
        with tempfile.TemporaryDirectory(
                prefix="gori-backup-test-") as td:
            p1 = os.path.join(td, "placeholder-test.txt")
            with open(p1, "w", encoding="utf-8") as fh:
                fh.write(f"dummy v1 {stamp}\n")
            cap1 = f"[placeholder-test] dummy v1 {stamp}"
            sent = await asyncio.wait_for(client.send_file(
                dest, p1, caption=cap1, reply_to=BACKUP_TOPIC_ID,
                force_document=True), 30)
            msg_id = sent.id
            r["sent_id"] = msg_id
            r["sent_topic"] = getattr(
                getattr(sent, "reply_to", None), "reply_to_top_id",
                None) or getattr(
                getattr(sent, "reply_to", None), "reply_to_msg_id",
                None)
            p2 = os.path.join(td, "placeholder-test-v2.txt")
            with open(p2, "w", encoding="utf-8") as fh:
                fh.write(f"dummy v2 edited {stamp}\n" * 4)
            cap2 = f"[placeholder-test] dummy v2 edited {stamp}"
            edited = await asyncio.wait_for(client.edit_message(
                dest, msg_id, text=cap2, file=p2,
                force_document=True), 30)
            r["edited_id"] = edited.id
            got = await client.get_messages(dest, ids=msg_id)
            got = got[0] if isinstance(got, list) else got
            doc = getattr(got, "document", None)
            r["verify_caption_v2"] = cap2 in (
                getattr(got, "message", "") or "")
            r["verify_document"] = doc is not None
            r["verify_size"] = getattr(doc, "size", None)
            r["verify_same_id"] = bool(got and got.id == msg_id)
            if not (r["verify_caption_v2"] and r["verify_document"]
                    and r["verify_same_id"]):
                raise RuntimeError("edit verify failed")
        await asyncio.wait_for(
            client.delete_messages(dest, [msg_id], revoke=True), 30)
        r["deleted_id"] = msg_id
        msg_id = None
        gone = await client.get_messages(dest, ids=r["deleted_id"])
        gone = gone[0] if isinstance(gone, list) else gone
        r["verify_gone"] = gone is None or bool(
            getattr(gone, "action", None)) and not getattr(
                gone, "document", None)
        # get_messages on a deleted id returns None in Telethon;
        # anything with a document/caption means it survived.
        if gone is not None and (getattr(gone, "document", None)
                                 or getattr(gone, "message", "")):
            r["verify_gone"] = False
        r["pass"] = bool(r["verify_gone"])
    except Exception as e:
        r["error"] = scrub(f"{type(e).__name__}: {e}", env)
        if msg_id is not None:
            r["leftover_id"] = msg_id
            try:
                dest = await client.get_entity(int(env["NEW_CHAT_ID"]))
                await client.delete_messages(dest, [msg_id],
                                             revoke=True)
                r["leftover_deleted"] = True
            except Exception as e2:
                r["leftover_deleted"] = False
                r["cleanup_error"] = scrub(
                    f"{type(e2).__name__}: {e2}", env)
    finally:
        try:
            await client.disconnect()
        except Exception:
            pass
    emit(env, event="backup_edit_test", **r)
    return r


def _turso(env, sql, args=()):
    import urllib.request
    base = env["TURSO_URL"].strip().strip("\"'").rstrip("/")
    if base.startswith("libsql://"):
        base = "https://" + base[len("libsql://"):]
    stmt = {"sql": sql}
    if args:
        stmt["args"] = [
            {"type": "integer", "value": str(a)}
            if isinstance(a, int) else {"type": "text", "value": str(a)}
            for a in args]
    body = json.dumps({"requests": [
        {"type": "execute", "stmt": stmt}, {"type": "close"}]}).encode()
    req = urllib.request.Request(base + "/v2/pipeline", data=body,
                                 method="POST")
    req.add_header("Authorization",
                   "Bearer " + env["TURSO_DB_TOKEN"].strip().strip("\"'"))
    req.add_header("Content-Type", "application/json")
    with urllib.request.urlopen(req, timeout=30) as resp:
        data = json.loads(resp.read())
    res = data["results"][0]
    if res["type"] == "error":
        raise RuntimeError(str(res["error"]))
    result = res["response"]["result"]
    cols = [c["name"] for c in result["cols"]]
    rows = [dict(zip(cols, [c.get("value") for c in row]))
            for row in result["rows"]]
    return rows, result.get("affected_row_count", 0)


def run_doubt_skip(env, target):
    r = {"pass": False, "topic_root": DOUBT_TOPIC_ROOT,
         "target_skip": target, "writes": 0}
    try:
        epoch_rows, _ = _turso(
            env, "SELECT value FROM meta WHERE key='epoch'")
        epoch = epoch_rows[0]["value"] if epoch_rows else None
        r["epoch"] = epoch
        if epoch != env.get("EXPECTED_DB_EPOCH"):
            raise RuntimeError("epoch mismatch, refusing")
        rows, _ = _turso(
            env, "SELECT skip, claimed_by, status FROM topics "
                 "WHERE old_root=?", (DOUBT_TOPIC_ROOT,))
        if not rows:
            raise RuntimeError("doubt topic row missing")
        cur = int(rows[0]["skip"])
        r["current_skip"] = cur
        r["claimed_by"] = rows[0]["claimed_by"]
        if cur == target:
            r["pass"] = True
            r["note"] = "already at target, no write"
            emit(env, event="doubt_skip", **r)
            return r
        if rows[0]["claimed_by"]:
            raise RuntimeError("topic claimed, refusing toggle")
        _, affected = _turso(
            env, "UPDATE topics SET skip=? WHERE old_root=? "
                 "AND skip=? AND claimed_by IS NULL",
            (target, DOUBT_TOPIC_ROOT, cur))
        if affected != 1:
            raise RuntimeError(f"CAS affected {affected}, refusing")
        r["writes"] = 1
        key = f"lane_a_doubt_skip_{cur}_to_{target}_{int(time.time())}"
        _turso(env, "INSERT INTO meta(key, value) VALUES(?, ?)",
               (key, json.dumps({"topic_root": DOUBT_TOPIC_ROOT,
                                  "from": cur, "to": target,
                                  "epoch": epoch})))
        r["audit_key"] = key
        rows, _ = _turso(
            env, "SELECT skip FROM topics WHERE old_root=?",
            (DOUBT_TOPIC_ROOT,))
        r["pass"] = int(rows[0]["skip"]) == target
    except Exception as e:
        r["error"] = scrub(f"{type(e).__name__}: {e}", env)
    emit(env, event="doubt_skip", **r)
    return r


def run_cursor_restore(env):
    """Restore Up police 60985 cursor to max settled (61373) after
    the slice-manifest clamp rewind to 0 (2026-12-23). CAS, epoch
    asserted, meta-audited, refuses while claimed or if any row in
    the topic is unsettled."""
    r = {"pass": False, "topic_root": 60985, "writes": 0}
    try:
        epoch_rows, _ = _turso(
            env, "SELECT value FROM meta WHERE key='epoch'")
        epoch = epoch_rows[0]["value"] if epoch_rows else None
        if epoch != env.get("EXPECTED_DB_EPOCH"):
            raise RuntimeError("epoch mismatch, refusing")
        rows, _ = _turso(
            env, "SELECT cursor, claimed_by FROM topics "
                 "WHERE old_root=60985")
        cur = int(rows[0]["cursor"] or 0)
        r["current_cursor"] = cur
        if rows[0]["claimed_by"]:
            raise RuntimeError("topic claimed, refusing")
        agg, _ = _turso(
            env, "SELECT MAX(old_msg_id) AS mx, "
                 "SUM(CASE WHEN status NOT IN "
                 "('done','dead','skipped') THEN 1 ELSE 0 END) AS open_n "
                 "FROM uploads WHERE topic_root=60985")
        target = int(agg[0]["mx"])
        r["target_cursor"] = target
        r["unsettled"] = int(agg[0]["open_n"] or 0)
        if r["unsettled"]:
            raise RuntimeError("unsettled rows remain, refusing")
        if cur == target:
            r["pass"] = True
            r["note"] = "already at target, no write"
            emit(env, event="cursor_restore", **r)
            return r
        _, affected = _turso(
            env, "UPDATE topics SET cursor=? WHERE old_root=60985 "
                 "AND COALESCE(cursor,0)=? AND claimed_by IS NULL",
            (target, cur))
        if affected != 1:
            raise RuntimeError(f"CAS affected {affected}, refusing")
        r["writes"] = 1
        key = f"lane_a_cursor_restore_60985_{int(time.time())}"
        _turso(env, "INSERT INTO meta(key, value) VALUES(?, ?)",
               (key, json.dumps({"topic_root": 60985, "from": cur,
                                  "to": target, "epoch": epoch})))
        r["audit_key"] = key
        r["pass"] = True
    except Exception as e:
        r["error"] = scrub(f"{type(e).__name__}: {e}", env)
    emit(env, event="cursor_restore", **r)
    return r


def main(argv=None, environ=None) -> int:
    env = os.environ if environ is None else environ
    p = argparse.ArgumentParser()
    p.add_argument("--mode", choices=tuple(CONFIRMS), required=True)
    p.add_argument("--execute", action="store_true")
    p.add_argument("--set", type=int, choices=(0, 1), default=None,
                   dest="set_skip")
    a = p.parse_args(argv)
    if a.mode == "doubt-skip" and a.set_skip is None:
        print(json.dumps({"event": "config_error",
                          "error": "--set 0|1 required"}))
        return 4
    if not a.execute:
        print(json.dumps({"event": "dry_run_plan", "mode": a.mode,
                          "set": a.set_skip, "sends": 0,
                          "writes": 0}))
        return 0
    if env.get("GORI_LANE_A_CONFIRM") != CONFIRMS[a.mode]:
        print(json.dumps({"event": "config_error",
                          "error": "confirm mismatch"}))
        return 4
    need = {"backup-edit-test": ("TELEGRAM_SESSION", "TELEGRAM_API_ID",
                                 "TELEGRAM_API_HASH", "NEW_CHAT_ID"),
            "doubt-skip": ("TURSO_URL", "TURSO_DB_TOKEN",
                           "EXPECTED_DB_EPOCH"),
            "cursor-restore": ("TURSO_URL", "TURSO_DB_TOKEN",
                               "EXPECTED_DB_EPOCH")}[a.mode]
    missing = [k for k in need if not env.get(k)]
    if missing:
        print(json.dumps({"event": "config_error",
                          "missing": missing}))
        return 4
    if a.mode == "backup-edit-test":
        r = asyncio.run(run_backup_edit_test(env))
    elif a.mode == "cursor-restore":
        r = run_cursor_restore(env)
    else:
        r = run_doubt_skip(env, a.set_skip)
    return 0 if r["pass"] else 2


if __name__ == "__main__":
    raise SystemExit(main())
