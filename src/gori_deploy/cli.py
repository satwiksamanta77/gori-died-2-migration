"""Entrypoint CLI for the fixed Gori died migration engine.

Dry-run is the DEFAULT and needs no env, no network, no session: it
prints the exact plan (topic, pending count, first items, shard,
session env NAME) from a plan snapshot and exits 0. A real run needs
BOTH --execute and GORI_EXECUTE_CONFIRM=1 in the environment (the
workflow sets the latter only when dry_run=false was chosen), plus
every required secret NAME present. Secret values are never printed.

One process = one shard = one Telegram session. The workflow maps
TELEGRAM_SESSION_<shard> into TELEGRAM_SESSION for that job only.
Budget (45m) is strictly below lease (60m); validated at startup.
Exit codes: 0 ok/dry-run, 2 parked (head-of-line, other topics may
continue next wave), 3 loop alarm / fencing / lease lost, 4 config.
"""
from __future__ import annotations

import argparse
import json
import os
import signal
import sys
import threading
import time

REQUIRED_ENV = ("TELEGRAM_SESSION", "TELEGRAM_API_ID", "TELEGRAM_API_HASH",
                "OLD_CHAT_ID", "NEW_CHAT_ID", "TURSO_URL", "TURSO_DB_TOKEN")
OPTIONAL_ENV = ("BOT_TOKEN",)  # bot-copy fallback; absent = disabled

# Pending snapshot from the 2026-12-23 pre-enable full check (Turso
# live SELECT). Dry-run only; --execute always re-reads Turso live.
SNAPSHOT_DATE = "2026-12-23"
SNAPSHOT_PLAN = [
    {"topic_root": 61731, "dest_topic_id": 4137,
     "title": "SSC Pratham 2026 (VOD Batch)", "pending": 673,
     "first_old_msg_id": 64503, "last_old_msg_id": 65177,
     "cursor": 64502, "note": "Index 2545 tail append"},
    {"topic_root": 60985, "dest_topic_id": 4133,
     "title": "Up police sub inspector", "pending": 1,
     "first_old_msg_id": 61252, "last_old_msg_id": 61252,
     "cursor": 61373, "note": "middle hole PDF"},
    {"topic_root": 93448, "dest_topic_id": 51273,
     "title": "Doubt only section", "pending": 4,
     "first_old_msg_id": 98873, "last_old_msg_id": 113502,
     "cursor": None, "note": "4 pending"},
]


def log(event, **fields):
    """Structured log line; callers must never pass secret values."""
    print(json.dumps({"ts": round(time.time(), 3), "event": event,
                      **fields}, sort_keys=True), flush=True)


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
    p.add_argument("--lease-minutes", type=float, default=60.0)
    p.add_argument("--plan-json", default="",
                   help="dry-run plan file (list of topic dicts)")
    p.add_argument("--session-env", default="TELEGRAM_SESSION",
                   help="env NAME holding this shard's StringSession")
    return p


def validate_args(args):
    if args.shard not in ("0", "1", "2", "3", "4", "manual"):
        return f"invalid shard {args.shard!r} (want 0-4 or manual)"
    if args.pilot < 0 or args.batch_size < 1 or args.batch_size > 500:
        return "pilot must be >=0 and batch-size 1..500"
    if args.budget_minutes <= 0 or args.lease_minutes <= 0:
        return "budget/lease minutes must be > 0"
    if args.budget_minutes >= args.lease_minutes:
        return (f"budget {args.budget_minutes}m must be < lease "
                f"{args.lease_minutes}m (old system: 48 > 40)")
    if args.execute and args.dry_run:
        return "--execute and --dry-run are mutually exclusive"
    return ""


def load_plan(args):
    if args.plan_json:
        with open(args.plan_json, encoding="utf-8") as fh:
            plan = json.load(fh)
        source = f"plan file {args.plan_json}"
    else:
        plan, source = SNAPSHOT_PLAN, f"snapshot {SNAPSHOT_DATE} (dry-run only)"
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
    print(f"DRY-RUN: shard={args.shard} session_env={args.session_env} "
          f"topics={len(plan)} pending={total} would_process={shown} "
          f"(pilot={args.pilot or 'all'}, batch={args.batch_size}). "
          "No sends, no writes, no session used.")
    return 0


class Heartbeat(threading.Thread):
    """Renew lease while copying; failure sets stop flag + logs alarm.
    Engine also heartbeats before every send (sync check)."""

    def __init__(self, ledger, claim, lease_seconds, interval=60.0):
        super().__init__(daemon=True)
        self.ledger, self.claim = ledger, claim
        self.lease_seconds, self.interval = lease_seconds, interval
        self.stop_flag = threading.Event()
        self.lost = False

    def run(self):
        while not self.stop_flag.wait(self.interval):
            try:
                ok = self.ledger.heartbeat(self.claim, self.lease_seconds)
            except Exception as exc:  # noqa: BLE001 - alarm, stop copying
                ok, err = False, f"{type(exc).__name__}: {exc}"
            else:
                err = ""
            if not ok:
                self.lost = True
                log("loop_alarm", kind="heartbeat_lost",
                    topic_root=self.claim.topic_root, error=err)
                return

    def stop(self):
        self.stop_flag.set()


def execute(args, env=None, ledger=None, transport=None):
    env = os.environ if env is None else env
    if env.get("GORI_EXECUTE_CONFIRM") != "1":
        log("config_error", error="--execute requires GORI_EXECUTE_CONFIRM=1")
        return 4
    missing = [n for n in REQUIRED_ENV if not env.get(n)]
    if missing:
        log("config_error", error="missing required env names",
            missing=missing)
        return 4
    if ledger is None:
        from .turso_ledger import TursoLedger
        ledger = TursoLedger.from_env(env)
    # Allowlist mapping comes from the ledger (closed+allowed topics
    # with a dest mapping), never from titles at copy time.
    topic_entries = ([ledger.topic(args.topic)] if args.topic
                     else ledger.pending_topics(limit=20))
    topic_entries = [t for t in topic_entries if t]
    if transport is None:
        from .telethon_adapter import TelethonTransport
        allowed = {t["topic_root"]: t["dest_topic_id"]
                   for t in topic_entries
                   if t.get("closed") and t.get("allowed")
                   and t.get("dest_topic_id")}
        transport = TelethonTransport.from_env(
            session_env=args.session_env, environ=env,
            allowed_topics=allowed)
    from gori_fixed.engine import Engine, EngineConfig
    from gori_fixed.models import FencingError, LeaseLost, LoopAlarm

    budget_s, lease_s = args.budget_minutes * 60, args.lease_minutes * 60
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
        if not topic or not topic.get("closed") or not topic.get("allowed"):
            log("topic_refused", topic_root=topic_root,
                reason="not closed+allowed")
            continue
        dest_topic_id = topic.get("dest_topic_id")
        if not dest_topic_id:
            log("topic_refused", topic_root=topic_root,
                reason="no dest mapping; manual mapping required")
            worst = max(worst, 2)
            continue
        worker_id = f"shard-{args.shard}-{os.getpid()}"
        claim = ledger.claim(topic_root, worker_id, lease_s, budget_s)
        if claim is None:
            log("topic_not_claimed", topic_root=topic_root)
            continue
        hb = Heartbeat(ledger, claim, lease_s)
        hb.start()
        flush_confirmed = False
        try:
            limit = min(remaining, 500) if remaining is not None else 500
            pending_ids = [r["old_msg_id"] for r in
                           ledger.pending_uploads(topic_root, limit=limit)]
            engine = Engine(ledger, transport, EngineConfig(
                lease_seconds=lease_s, budget_seconds=budget_s))
            processed = 0
            for i in range(0, len(pending_ids), args.batch_size):
                if stopping["flag"] or hb.lost or time.time() >= deadline:
                    break
                chunk = pending_ids[i:i + args.batch_size]
                msgs = transport.fetch_source_messages(topic_root, chunk)
                result = engine.process_topic(claim, dest_topic_id, msgs)
                processed += result.confirmed
                log("topic_batch", topic_root=topic_root,
                    confirmed=result.confirmed, adopted=result.adopted,
                    parked_at=result.parked_at, reason=result.reason,
                    alarms=result.alarms)
                if result.alarms:
                    log("loop_alarm", kind="engine_alarm",
                        topic_root=topic_root, alarms=result.alarms)
                    worst = max(worst, 3)
                if result.parked_at is not None:
                    worst = max(worst, 2)
                    break  # head-of-line: other topics continue
            flush_confirmed = not hb.lost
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
    if not args.execute:
        return dry_run(args)
    return execute(args)


if __name__ == "__main__":
    sys.exit(main())
