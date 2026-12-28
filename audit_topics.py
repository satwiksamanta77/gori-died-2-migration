"""Temporary read-only missing-topics audit. Sends 0, writes 0.
Prints roots/closed/top only (no titles/captions) for source+dest,
plus bounded message counts for topics discovery would exclude."""
import json, os, sys
sys.path.insert(0, "src")
from gori_deploy.telethon_adapter import TelethonTransport
from gori_deploy.turso_ledger import TursoLedger

env = os.environ
ledger = TursoLedger.from_env(env)
transport = TelethonTransport.from_env(
    session_env="TELEGRAM_SESSION", environ=env,
    bot_token_env=None, allowed_topics=None)
transport.connect()
try:
    source = transport.list_source_topics()
    dest = transport._list_forum_topics(chat_id=None)
    led = {r.get("topic_root") or r.get("old_root"): r
           for r in ledger.discovery_topics()}
    excluded_counts = {}
    for t in source:
        root = t["topic_root"]
        row = led.get(root)
        reason = None
        if not t["closed"]:
            reason = "open"
        elif row is None:
            reason = "new_closed"
        elif row.get("skip"):
            reason = "held_skip"
        elif not row.get("closed"):
            reason = "ledger_not_closed"
        if reason in ("new_closed","held_skip"):
            try:
                res = transport.iter_source_topic_messages(
                    root, min_id=root, limit=200)
                msgs = res["messages"]
                kinds = {}
                for m in msgs:
                    kinds[m["media_kind"]] = kinds.get(m["media_kind"], 0) + 1
                excluded_counts[str(root)] = {
                    "reason": reason, "count_bounded": len(msgs),
                    "truncated": res["truncated"], "kinds": kinds,
                    "max_id": max([m["old_msg_id"] for m in msgs], default=None)}
            except Exception as exc:
                excluded_counts[str(root)] = {
                    "reason": reason, "error": type(exc).__name__}
    print("AUDIT_JSON_BEGIN")
    print(json.dumps({
        "source": [{"root": t["topic_root"], "closed": t["closed"],
                    "top": t["top_msg"]} for t in source],
        "dest": [{"root": t[0], "closed": t[2], "top": t[4]}
                 for t in dest],
        "excluded_counts": excluded_counts,
        "writes": 0, "sends": 0}))
    print("AUDIT_JSON_END")
finally:
    close = getattr(transport, "close", None)
    if callable(close):
        close()
