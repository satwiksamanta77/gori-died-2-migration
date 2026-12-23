#!/usr/bin/env python3
"""Gori died session test -- one account, send/verify/delete/verify-gone.

Proves an EXISTING GitHub Actions session secret is still valid and
exclusive enough to use, without touching any course topic:

  get_me -> source+dest access -> newest source/dest message ids
  -> send ONE marked text + ONE small marked file to the destination
     Backup topic (4119, empty, not a course topic)
  -> verify both exist -> delete both (revoke) -> verify both gone
     AS THE SENDER -> disconnect cleanly.

Delete-verify scope (lesson, Gate 3 rescan 2026-12-23): the verify-gone
step above reads through the SENDER's own account. That proved nothing
for shard 0: its pair (122624/122625) was "deleted verified" yet still
existed for every other account -- the delete had removed it for the
sender only. A single-account job can never prove "gone for everyone",
and putting a second session in the same job would break session
isolation. So `deleted_verified` here means SENDER-ONLY, the result
carries `cross_account_verified: False`, and any future session-test
run MUST be followed by a separate sequential read-only verify job on
a DIFFERENT account (own session secret) checking the sent ids absent
-- see residue_cleanup.py --mode verify for the pattern. Do not report
test messages "deleted + verified gone" without that cross-check.

Safety:
  * Dry-run is the DEFAULT: prints the plan, reads no env, no network.
  * Real run needs --execute AND env GORI_SESSION_TEST_CONFIRM=SEND-TEST
    (the workflow sets it only from its explicit confirm input).
  * Each send is attempted exactly ONCE. No blind retry, ever. On any
    failure, anything already sent still gets a delete attempt.
  * Secrets are read by env NAME only and never printed; error text is
    scrubbed of every env value before printing.
  * DC port 80 forcing (MTProto lesson) via gori_deploy adapter helper.
  * Bot mode (--mode bot): get_me only, never sends.

Exit codes: 0 pass, 2 test failure, 4 config/confirm error.
"""
from __future__ import annotations

import argparse
import asyncio
import io
import json
import os
import sys
from datetime import datetime, timezone

sys.path.insert(0, os.path.join(os.path.dirname(os.path.abspath(__file__)),
                                "src"))
from gori_deploy.telethon_adapter import force_dc_port_80  # noqa: E402

BACKUP_TOPIC_ID = 4119
CONFIRM_VALUE = "SEND-TEST"
ACCOUNT_ENV = ("TELEGRAM_SESSION", "TELEGRAM_API_ID", "TELEGRAM_API_HASH",
               "OLD_CHAT_ID", "NEW_CHAT_ID")
BOT_ENV = ("BOT_TOKEN", "TELEGRAM_API_ID", "TELEGRAM_API_HASH")


def _now() -> str:
    return datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")


def marker(shard: str, run_id: str) -> str:
    return f"GORI-SESSION-TEST shard={shard} run={run_id} ts={_now()}"


def scrub(text: str, env) -> str:
    for value in env.values():
        if value and len(str(value)) >= 6:
            text = text.replace(str(value), "<redacted>")
    return text


def emit(env, **fields) -> None:
    print(scrub(json.dumps(fields, default=str), env), flush=True)


async def _newest_id(client, entity):
    async for msg in client.iter_messages(entity, limit=1):
        return msg.id
    return None


async def _exists(client, entity, msg_id) -> bool:
    got = await client.get_messages(entity, ids=msg_id)
    if got is None:
        return False
    if isinstance(got, (list, tuple)):
        return any(m is not None for m in got)
    return True


async def run_account_test(client, *, shard, run_id, source_id, dest_id,
                           backup_topic=BACKUP_TOPIC_ID, env=None):
    """Full account test on an injected (real or fake) async client."""
    env = env or {}
    mark = marker(shard, run_id)
    sent: list[int] = []
    result = {"shard": shard, "marker": mark, "pass": False,
              "sent_ids": sent, "deleted_verified": False,
              # Sender-view only (see module docstring): a different
              # account must re-check these ids absent before anyone
              # claims the test messages are gone for everyone.
              "deleted_verified_scope": "sender_only",
              "cross_account_verified": False}
    try:
        force_dc_port_80(client)
        await client.connect()
        force_dc_port_80(client)
        me = await client.get_me()
        if me is None:
            raise RuntimeError("get_me returned None (session not authorized)")
        result["account_id"] = me.id
        result["username"] = getattr(me, "username", None)
        emit(env, event="get_me", shard=shard, account_id=me.id,
             username=result["username"])

        source = await client.get_entity(source_id)
        dest = await client.get_entity(dest_id)
        result["source_newest_id"] = await _newest_id(client, source)
        result["dest_newest_id"] = await _newest_id(client, dest)
        emit(env, event="access", shard=shard,
             source_newest_id=result["source_newest_id"],
             dest_newest_id=result["dest_newest_id"])

        # ONE text send, exactly one attempt.
        text_msg = await client.send_message(dest, mark,
                                             reply_to=backup_topic)
        sent.append(text_msg.id)
        if not await _exists(client, dest, text_msg.id):
            raise RuntimeError(f"text {text_msg.id} not found after send")
        emit(env, event="text_verified", shard=shard, id=text_msg.id)

        # ONE small file send, exactly one attempt.
        payload = io.BytesIO((mark + "\n").encode())
        payload.name = f"gori-session-test-{shard}-{run_id}.txt"
        file_msg = await client.send_file(dest, payload, caption=mark,
                                          reply_to=backup_topic)
        sent.append(file_msg.id)
        if not await _exists(client, dest, file_msg.id):
            raise RuntimeError(f"file {file_msg.id} not found after send")
        emit(env, event="file_verified", shard=shard, id=file_msg.id)

        await client.delete_messages(dest, list(sent), revoke=True)
        # Sender-view check ONLY: shard 0 passed exactly this while its
        # pair still existed for everyone else. Cross-account verify
        # (separate job, different session) is required -- see docstring.
        remaining = [i for i in sent if await _exists(client, dest, i)]
        if remaining:
            raise RuntimeError(f"messages still present after delete: "
                               f"{remaining}")
        result["deleted_verified"] = True
        result["pass"] = True
        emit(env, event="deleted_verified_sender_only", shard=shard,
             ids=list(sent), cross_account_verified=False,
             warning="different account must re-check ids absent")
    except Exception as exc:  # noqa: BLE001 - report exact failure
        result["error"] = scrub(f"{type(exc).__name__}: {exc}", env)
        emit(env, event="failure", shard=shard, error=result["error"])
        # Cleanup: delete anything sent, even after a failure. One
        # attempt per id batch; never re-send anything.
        if sent and not result["deleted_verified"]:
            try:
                dest = await client.get_entity(dest_id)
                await client.delete_messages(dest, list(sent), revoke=True)
                remaining = [i for i in sent
                             if await _exists(client, dest, i)]
                result["deleted_verified"] = not remaining
                result["cleanup_remaining"] = remaining
                emit(env, event="cleanup", shard=shard,
                     deleted_verified=result["deleted_verified"],
                     remaining=remaining)
            except Exception as cleanup_exc:  # noqa: BLE001
                result["cleanup_error"] = scrub(
                    f"{type(cleanup_exc).__name__}: {cleanup_exc}", env)
                emit(env, event="cleanup_failure", shard=shard,
                     error=result["cleanup_error"])
    finally:
        try:
            await client.disconnect()
        except Exception:  # noqa: BLE001 - disconnect is best-effort
            pass
    emit(env, event="summary", **result)
    return result


async def run_bot_test(client, *, env=None):
    """Bot token check: get_me only, never sends."""
    env = env or {}
    result = {"shard": "bot", "pass": False}
    try:
        force_dc_port_80(client)
        await client.connect()
        force_dc_port_80(client)
        me = await client.get_me()
        if me is None:
            raise RuntimeError("bot get_me returned None")
        result.update(account_id=me.id,
                      username=getattr(me, "username", None), **{"pass": True})
        emit(env, event="bot_get_me", account_id=me.id,
             username=result["username"])
    except Exception as exc:  # noqa: BLE001
        result["error"] = scrub(f"{type(exc).__name__}: {exc}", env)
        emit(env, event="failure", shard="bot", error=result["error"])
    finally:
        try:
            await client.disconnect()
        except Exception:  # noqa: BLE001
            pass
    emit(env, event="summary", **result)
    return result


def build_client(env, mode):
    """Real Telethon client from env NAMES only (lazy import)."""
    from telethon import TelegramClient
    from telethon.sessions import StringSession
    api_id = int(env["TELEGRAM_API_ID"])
    if mode == "bot":
        _sess = StringSession()
        _sess.set_dc(5, "91.108.56.130", 80)  # empty bot session defaults DC2; port80/DC2 fails (gori-watch lesson, DC5 verified)
        client = TelegramClient(_sess, api_id,
                                env["TELEGRAM_API_HASH"],
                                flood_sleep_threshold=0, request_retries=0,
                                connection_retries=1, retry_delay=1)
        # Bot login happens on connect via start(bot_token=...); wrap
        # connect so run_bot_test stays client-agnostic.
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


def main(argv=None, environ=None, client_factory=None) -> int:
    env = os.environ if environ is None else environ
    p = argparse.ArgumentParser(description=__doc__)
    p.add_argument("--shard", default="0",
                   help="shard label: 0-4, shared, or bot")
    p.add_argument("--mode", choices=("account", "bot"), default="account")
    p.add_argument("--run-id", default="local")
    p.add_argument("--backup-topic", type=int, default=BACKUP_TOPIC_ID)
    p.add_argument("--execute", action="store_true",
                   help="real run (default is dry-run plan only)")
    args = p.parse_args(argv)

    if not args.execute:
        print(json.dumps({
            "event": "dry_run_plan", "shard": args.shard, "mode": args.mode,
            "backup_topic": args.backup_topic, "sends": 0, "deletes": 0,
            "plan": ("get_me, source/dest access + newest ids, send 1 "
                     "marked text + 1 small file to Backup topic, verify, "
                     "delete, verify gone" if args.mode == "account"
                     else "bot get_me only"),
        }))
        print("DRY-RUN: no env read, no network, nothing sent.")
        return 0

    if env.get("GORI_SESSION_TEST_CONFIRM") != CONFIRM_VALUE:
        print(f"::error::GORI_SESSION_TEST_CONFIRM must be {CONFIRM_VALUE}",
              file=sys.stderr)
        return 4
    required = BOT_ENV if args.mode == "bot" else ACCOUNT_ENV
    missing = [n for n in required if not env.get(n)]
    if missing:
        print(f"::error::missing env names: {', '.join(missing)}",
              file=sys.stderr)
        return 4

    factory = client_factory or build_client
    client = factory(env, args.mode)
    if args.mode == "bot":
        result = asyncio.run(run_bot_test(client, env=env))
    else:
        result = asyncio.run(run_account_test(
            client, shard=args.shard, run_id=args.run_id,
            source_id=int(env["OLD_CHAT_ID"]),
            dest_id=int(env["NEW_CHAT_ID"]),
            backup_topic=args.backup_topic, env=env))
    return 0 if result["pass"] else 2


if __name__ == "__main__":
    raise SystemExit(main())
