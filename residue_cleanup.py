#!/usr/bin/env python3
"""Gori died ONE-OFF residue cleanup -- dest Backup topic test pair.

Deletes exactly the shard-0 session-test residue left in the destination
Backup topic (4119): messages 122624 (marked text) + 122625 (66 B marked
file), sent 2026-12-23 by shard 0 (gogibeta) in session-test run
51273657271. The original delete removed them for the sender only; they
are still visible to other accounts (Gate 3 pre-pilot rescan).

Two modes, run as two SEQUENTIAL workflow jobs, each job seeing only its
own session secret (one session = one run at a time, never parallel):

  --mode delete   shared account (akaswapan, TELEGRAM_SESSION secret):
                  read both ids, marker+topic check, ONE
                  delete_messages(revoke=True) call for the verified
                  present ids, verify gone as the shared account.
  --mode verify   shard 2 account (shvembldr07, TELEGRAM_SESSION_2),
                  READ-ONLY cross-account proof: both ids absent,
                  Backup topic clean, dest newest id reported. This --
                  not the deleter's own view -- is the authoritative
                  "gone for everyone" check (the lesson of the residue:
                  sender-only delete-verify proved nothing).

Hardcoded scope, no CLI overrides: dest chat, topic, message ids,
expected marker/file name, and the expected account id per mode are
constants below. The script refuses any other chat (NEW_CHAT_ID must
normalize to the constant), any other account, and deletes nothing
unless every present message matches id + Backup topic 4119 + the
session-test marker. No blind retry: the delete is attempted exactly
once; an admin-rights failure is reported with the exact exception.

Safety:
  * Dry-run is the DEFAULT: prints the plan, reads no env, no network.
  * Real run needs --execute AND env
    GORI_RESIDUE_CLEANUP_CONFIRM=DELETE-RESIDUE (the workflow sets it
    only from its explicit confirm input).
  * Secrets are read by env NAME only and never printed; error text is
    scrubbed of every env value before printing.
  * DC port 80 forcing (MTProto lesson) via gori_deploy adapter helper.

Exit codes: 0 pass, 2 cleanup/verify failure, 4 config/confirm error.
"""
from __future__ import annotations

import argparse
import asyncio
import json
import os
import sys

sys.path.insert(0, os.path.join(os.path.dirname(os.path.abspath(__file__)),
                                "src"))
from gori_deploy.telethon_adapter import (  # noqa: E402
    extract_message_fields, force_dc_port_80, normalize_chat_id)

# --- hardcoded one-off scope: deliberately NOT parameters -------------------
DEST_CHAT_ID = -1003743422681          # destination ("My courses")
BACKUP_TOPIC_ID = 4119                 # dest Backup topic (not a course)
RESIDUE_IDS = (122624, 122625)         # shard-0 text + file, nothing else
TEXT_ID, FILE_ID = RESIDUE_IDS
EXPECTED_MARKER = "GORI-SESSION-TEST shard=0 run=51273657271"
EXPECTED_FILE_NAME = "gori-session-test-0-51273657271.txt"
EXPECTED_FILE_SIZE = 66                # bytes, per Gate 3 rescan
CONFIRM_VALUE = "DELETE-RESIDUE"
# Expected account per mode (session-test plan, live-proven 2026-12-23).
# Delete must NOT run as shard 0 (the sender: its view already shows the
# pair gone, so it can neither see nor prove anything); verify must NOT
# run as the deleter. A mismatched session secret mapping refuses here.
EXPECTED_ACCOUNT_ID = {"delete": 1995120006,    # shared akaswapan
                       "verify": 6913098952}    # shard 2 shvembldr07
ENV_NAMES = ("TELEGRAM_SESSION", "TELEGRAM_API_ID", "TELEGRAM_API_HASH",
             "NEW_CHAT_ID")
_ADMIN_HINTS = ("admin", "forbidden", "authorrequired", "rights",
                "bannedinchannel", "chatwriteforbidden")


def scrub(text: str, env) -> str:
    for value in env.values():
        if value and len(str(value)) >= 6:
            text = text.replace(str(value), "<redacted>")
    return text


def emit(env, **fields) -> None:
    print(scrub(json.dumps(fields, default=str), env), flush=True)


def _get(obj, *names):
    for name in names:
        if obj is None:
            break
        v = obj.get(name) if isinstance(obj, dict) else getattr(obj, name, None)
        if v is not None and not callable(v):
            return v
    return None


def topic_id_of(msg):
    """Forum topic id of a message, or None if not readable.

    Accepts reply_to.reply_to_top_id (the normal forum shape) and the
    flat aliases; falls back to reply_to_msg_id only when it IS the
    topic root (a message sent with reply_to=<topic root>)."""
    reply = _get(msg, "reply_to")
    for cand in (_get(reply, "reply_to_top_id"), _get(msg, "reply_to_top_id"),
                 _get(msg, "message_thread_id"), _get(msg, "topic_id")):
        if isinstance(cand, int) and not isinstance(cand, bool) and cand > 0:
            return cand
    reply_msg = _get(reply, "reply_to_msg_id")
    if reply_msg == BACKUP_TOPIC_ID:
        return BACKUP_TOPIC_ID
    return None


def check_residue_message(msg) -> list:
    """Problems list for one readable residue message ([] = safe to delete).

    Exact id, Backup topic 4119, session-test marker, and per-id kind
    (122624 text-only, 122625 the 66 B marked file) must all match."""
    problems = []
    msg_id = _get(msg, "id")
    if msg_id not in RESIDUE_IDS:
        return [f"id {msg_id!r} is not a residue id {RESIDUE_IDS}"]
    topic = topic_id_of(msg)
    if topic != BACKUP_TOPIC_ID:
        problems.append(f"id {msg_id}: topic {topic!r} != Backup "
                        f"{BACKUP_TOPIC_ID} (or unreadable) -- refusing")
    fields = extract_message_fields(msg)
    text = fields["caption"] or ""
    if EXPECTED_MARKER not in text:
        problems.append(f"id {msg_id}: marker {EXPECTED_MARKER!r} not in "
                        f"text/caption -- refusing")
    if msg_id == TEXT_ID and fields["media_kind"] != "text":
        problems.append(f"id {msg_id}: kind {fields['media_kind']!r} != 'text' "
                        f"-- refusing")
    if msg_id == FILE_ID:
        if fields["media_kind"] not in ("document", "file"):
            problems.append(f"id {msg_id}: kind {fields['media_kind']!r} != "
                            f"document -- refusing")
        if fields["file_name"] and fields["file_name"] != EXPECTED_FILE_NAME:
            problems.append(f"id {msg_id}: file_name "
                            f"{fields['file_name']!r} != "
                            f"{EXPECTED_FILE_NAME!r} -- refusing")
        if fields["size"] and fields["size"] != EXPECTED_FILE_SIZE:
            problems.append(f"id {msg_id}: size {fields['size']} != "
                            f"{EXPECTED_FILE_SIZE} -- refusing")
    return problems


async def _fetch_residue(client, dest) -> dict:
    """{id: msg-or-None} for exactly RESIDUE_IDS, one read."""
    got = await client.get_messages(dest, ids=list(RESIDUE_IDS))
    if got is None:
        return {i: None for i in RESIDUE_IDS}
    if not isinstance(got, (list, tuple)):
        got = [got]
    by_id = {}
    for msg in got:
        if msg is not None and _get(msg, "id") in RESIDUE_IDS:
            by_id[_get(msg, "id")] = msg
    # Telethon returns None placeholders aligned with the requested ids;
    # anything not positively returned counts as absent for THIS account.
    return {i: by_id.get(i) for i in RESIDUE_IDS}


async def _connect_as(client, mode, env, result):
    force_dc_port_80(client)
    await client.connect()
    force_dc_port_80(client)
    me = await client.get_me()
    if me is None:
        raise RuntimeError("get_me returned None (session not authorized)")
    result["account_id"] = me.id
    result["username"] = getattr(me, "username", None)
    emit(env, event="get_me", mode=mode, account_id=me.id,
         username=result["username"])
    expected = EXPECTED_ACCOUNT_ID[mode]
    if me.id != expected:
        raise RuntimeError(
            f"account {me.id} != expected {mode} account {expected} -- "
            f"refusing (wrong session secret mapping?)")


async def _admin_diagnostic(client, dest, me_id, env):
    """Best-effort read-only admin-rights report. Never gates the delete:
    the delete attempt itself is the proof, and anon-admin shapes can
    mislead a permissions read."""
    try:
        perms = await client.get_permissions(dest, me_id)
        info = {name: bool(getattr(perms, name, False))
                for name in ("is_admin", "is_creator", "delete_messages")}
        emit(env, event="admin_diagnostic", **info)
        return info
    except Exception as exc:  # noqa: BLE001 - diagnostic only
        emit(env, event="admin_diagnostic_unavailable",
             error=scrub(f"{type(exc).__name__}: {exc}", env))
        return None


def _is_admin_failure(exc) -> bool:
    text = (type(exc).__name__ + " " + str(exc)).lower().replace("_", "")
    return any(hint.replace("_", "") in text for hint in _ADMIN_HINTS)


async def run_delete(client, *, dest_id=DEST_CHAT_ID, env=None):
    """Shared-account delete of the verified residue pair. One attempt."""
    env = env or {}
    result = {"mode": "delete", "pass": False, "ids": list(RESIDUE_IDS),
              "dest_chat_id": dest_id, "topic_id": BACKUP_TOPIC_ID,
              "deleted_verified_as_deleter": False,
              "cross_account_verified": False,
              "note": ("deleter-view verify only; the shard-2 verify job "
                       "is the authoritative gone-for-everyone proof")}
    try:
        if dest_id != DEST_CHAT_ID:
            raise RuntimeError(f"dest {dest_id} != hardcoded "
                               f"{DEST_CHAT_ID} -- refusing")
        await _connect_as(client, "delete", env, result)
        dest = await client.get_entity(dest_id)
        result["admin_diagnostic"] = await _admin_diagnostic(
            client, dest, result["account_id"], env)

        before = await _fetch_residue(client, dest)
        present = [i for i in RESIDUE_IDS if before[i] is not None]
        result["present_before"] = present
        result["absent_before"] = [i for i in RESIDUE_IDS
                                   if before[i] is None]
        emit(env, event="residue_read", present=present,
             absent=result["absent_before"])
        if not present:
            # Already gone as the shared (non-sender) account. Not a
            # success claim by itself: the cross-account verify job
            # decides. Exit 0 so the workflow verdict rests on verify.
            result["state"] = "already_absent_as_shared"
            result["pass"] = True
            emit(env, event="already_absent", ids=list(RESIDUE_IDS))
            return result

        problems = []
        for msg_id in present:
            problems.extend(check_residue_message(before[msg_id]))
        if problems:
            raise RuntimeError("marker/topic check failed, nothing "
                               "deleted: " + "; ".join(problems))
        emit(env, event="marker_topic_check_pass", ids=present)

        # Exactly ONE delete attempt, revoke=True (for everyone).
        try:
            affected = await client.delete_messages(dest, list(present),
                                                    revoke=True)
        except Exception as exc:  # noqa: BLE001 - report exactly, no retry
            result["admin_rights_failure"] = _is_admin_failure(exc)
            raise RuntimeError(
                f"delete_messages(revoke=True) failed once, not retried "
                f"(admin_rights_failure={result['admin_rights_failure']}): "
                f"{type(exc).__name__}: {exc}") from exc
        result["delete_attempted_ids"] = list(present)
        pts = _get(affected, "pts_count")
        if pts is not None:
            result["affected_pts_count"] = pts
        emit(env, event="delete_attempted", ids=present,
             affected_pts_count=pts)

        after = await _fetch_residue(client, dest)
        remaining = [i for i in RESIDUE_IDS if after[i] is not None]
        result["remaining_as_deleter"] = remaining
        if remaining:
            result["admin_rights_failure"] = True
            raise RuntimeError(
                f"ids {remaining} still present as deleter after one "
                f"revoke delete -- likely missing admin delete rights "
                f"or sender-only delete; not retried")
        result["deleted_verified_as_deleter"] = True
        result["state"] = "deleted"
        result["pass"] = True
        emit(env, event="deleted_verified_as_deleter", ids=present)
    except Exception as exc:  # noqa: BLE001 - report exact failure
        result["error"] = scrub(f"{type(exc).__name__}: {exc}", env)
        emit(env, event="failure", mode="delete", error=result["error"])
    finally:
        try:
            await client.disconnect()
        except Exception:  # noqa: BLE001 - disconnect is best-effort
            pass
    emit(env, event="summary", **result)
    return result


async def run_verify(client, *, dest_id=DEST_CHAT_ID, env=None):
    """Shard-2 READ-ONLY cross-account verify. Sends/deletes nothing."""
    env = env or {}
    result = {"mode": "verify", "pass": False, "ids": list(RESIDUE_IDS),
              "dest_chat_id": dest_id, "topic_id": BACKUP_TOPIC_ID,
              "read_only": True}
    try:
        if dest_id != DEST_CHAT_ID:
            raise RuntimeError(f"dest {dest_id} != hardcoded "
                               f"{DEST_CHAT_ID} -- refusing")
        await _connect_as(client, "verify", env, result)
        dest = await client.get_entity(dest_id)

        found = await _fetch_residue(client, dest)
        present = [i for i in RESIDUE_IDS if found[i] is not None]
        result["present_cross_account"] = present
        result["absent_cross_account"] = [i for i in RESIDUE_IDS
                                          if found[i] is None]
        emit(env, event="cross_account_read", present=present,
             absent=result["absent_cross_account"])

        # Backup topic clean: no message above the topic root itself.
        backup_ids = []
        async for msg in client.iter_messages(dest, limit=50,
                                              reply_to=BACKUP_TOPIC_ID):
            if _get(msg, "id") is not None:
                backup_ids.append(_get(msg, "id"))
        result["backup_topic_ids"] = backup_ids
        result["backup_topic_clean"] = all(
            i <= BACKUP_TOPIC_ID for i in backup_ids)
        emit(env, event="backup_topic_read", ids=backup_ids,
             clean=result["backup_topic_clean"])

        newest = None
        async for msg in client.iter_messages(dest, limit=1):
            newest = _get(msg, "id")
            break
        result["dest_newest_id"] = newest
        emit(env, event="dest_newest", id=newest)

        if present:
            raise RuntimeError(f"residue ids {present} STILL present "
                               f"cross-account (shard 2 view)")
        if not result["backup_topic_clean"]:
            raise RuntimeError(f"Backup topic not clean: ids "
                               f"{backup_ids} (above root "
                               f"{BACKUP_TOPIC_ID})")
        result["state"] = "residue_gone_cross_account"
        result["pass"] = True
        emit(env, event="cross_account_verified_gone",
             ids=list(RESIDUE_IDS), dest_newest_id=newest)
    except Exception as exc:  # noqa: BLE001 - report exact failure
        result["error"] = scrub(f"{type(exc).__name__}: {exc}", env)
        emit(env, event="failure", mode="verify", error=result["error"])
    finally:
        try:
            await client.disconnect()
        except Exception:  # noqa: BLE001 - disconnect is best-effort
            pass
    emit(env, event="summary", **result)
    return result


def build_client(env):
    """Real Telethon client from env NAMES only (lazy import)."""
    from telethon import TelegramClient
    from telethon.sessions import StringSession
    return TelegramClient(StringSession(env["TELEGRAM_SESSION"]),
                          int(env["TELEGRAM_API_ID"]),
                          env["TELEGRAM_API_HASH"],
                          flood_sleep_threshold=0, request_retries=0,
                          connection_retries=1, retry_delay=1)


def main(argv=None, environ=None, client_factory=None) -> int:
    env = os.environ if environ is None else environ
    p = argparse.ArgumentParser(description=__doc__)
    p.add_argument("--mode", choices=("delete", "verify"), required=True,
                   help="delete = shared account; verify = shard 2, "
                        "read-only cross-account")
    p.add_argument("--run-id", default="local")
    p.add_argument("--execute", action="store_true",
                   help="real run (default is dry-run plan only)")
    args = p.parse_args(argv)

    if not args.execute:
        print(json.dumps({
            "event": "dry_run_plan", "mode": args.mode,
            "dest_chat_id": DEST_CHAT_ID, "topic_id": BACKUP_TOPIC_ID,
            "ids": list(RESIDUE_IDS),
            "expected_account_id": EXPECTED_ACCOUNT_ID[args.mode],
            "sends": 0,
            "deletes": 1 if args.mode == "delete" else 0,
            "plan": ("read ids, marker+topic check, ONE revoke delete, "
                     "verify gone as deleter" if args.mode == "delete"
                     else "read-only: ids absent cross-account, Backup "
                          "topic clean, dest newest"),
        }))
        print("DRY-RUN: no env read, no network, nothing deleted.")
        return 0

    if env.get("GORI_RESIDUE_CLEANUP_CONFIRM") != CONFIRM_VALUE:
        print(f"::error::GORI_RESIDUE_CLEANUP_CONFIRM must be "
              f"{CONFIRM_VALUE}", file=sys.stderr)
        return 4
    missing = [n for n in ENV_NAMES if not env.get(n)]
    if missing:
        print(f"::error::missing env names: {', '.join(missing)}",
              file=sys.stderr)
        return 4
    try:
        dest_id = normalize_chat_id(int(env["NEW_CHAT_ID"]))
    except (TypeError, ValueError):
        print("::error::NEW_CHAT_ID is not an integer chat id",
              file=sys.stderr)
        return 4
    if dest_id != DEST_CHAT_ID:
        print(f"::error::NEW_CHAT_ID does not match the hardcoded dest "
              f"{DEST_CHAT_ID} -- refusing", file=sys.stderr)
        return 4

    factory = client_factory or build_client
    client = factory(env)
    runner = run_delete if args.mode == "delete" else run_verify
    result = asyncio.run(runner(client, dest_id=dest_id, env=env))
    return 0 if result["pass"] else 2


if __name__ == "__main__":
    raise SystemExit(main())
