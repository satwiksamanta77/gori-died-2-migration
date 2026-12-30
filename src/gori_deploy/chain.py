"""Continuous backfill chain control (2026-12-29, user-approved).

One backfill.yml run = 5 parallel shard jobs, each budget 330 min
(5.5 h, under the GitHub 6 h job cap), pilot 0 (as much as possible).
When the run ends, the chain job calls ``--chain-next`` here: if
actionable pending remains and the last run made progress, exactly
one next run is dispatched (generation CAS in Turso ``chain_state``
makes double-start impossible: two racing chain jobs, only one CAS
wins). Stop rules, all proven in tests/test_continuous_chain.py:

- enabled=0 (manual stop)            -> stop, dispatch nothing
- actionable pending = 0, total = 0  -> complete: disable, stop
- actionable = 0, total > 0          -> parked/retry-only: stop this
  chain but stay enabled; the 30-min recovery schedule restarts
  when retry_after elapses (no spin)
- no done-progress in 2 chain checks -> alarm stop + disable
  (manual re-enable after looking; never spin forever)
- otherwise                          -> cooldown, dispatch next

Manual stop doors: workflow_dispatch mode=disable on backfill.yml,
disabling the backfill workflow, or setting chain_state.enabled=0.
Discovery cron (08:00+20:00 IST) is untouched and remains the
daily-new-files path after the backfill completes.

Recovery reclaim (2026-12-30): a run cancelled before its chain job
(gen3: shards cancelled, chain never ran) left
claimed_generation == generation forever, so every recovery tick
no-opped and the chain was dead until manual surgery. Preflight now
reclaims: schedule/manual preflight (no --generation) that finds the
generation already claimed asks the GitHub API whether any OTHER
backfill run is in_progress/queued; if none is (and enabled and
actionable > 0) it CAS-bumps generation and claims the new one.
Unknown API state fails closed (no reclaim). A chain-dispatched run
(--generation given) never reclaims: stale generation still no-ops,
so a queued dispatched run cannot be double-started by a tick --
the tick sees it queued/in_progress and stands down, and the
preflight concurrency group serialises claimants anyway.
"""
from __future__ import annotations

import json
import os
import time
import urllib.request

MAX_NO_PROGRESS = 2
COOLDOWN_SECONDS = 120

DDL = ("CREATE TABLE IF NOT EXISTS chain_state ("
       "id INTEGER PRIMARY KEY CHECK (id = 1), "
       "enabled INTEGER NOT NULL DEFAULT 0, "
       "generation INTEGER NOT NULL DEFAULT 0, "
       "last_done INTEGER, "
       "no_progress INTEGER NOT NULL DEFAULT 0, "
       "claimed_generation INTEGER NOT NULL DEFAULT -1, "
       "claimed_at REAL, "
       "updated_at REAL, note TEXT)")


def decide(enabled, pending_actionable, pending_total, done_now,
           last_done, no_progress, max_no_progress=MAX_NO_PROGRESS):
    """Pure chain decision. Returns (action, reason, new_no_progress,
    new_enabled). action in {dispatch, stop}."""
    if not enabled:
        return ("stop", "disabled", no_progress, 0)
    if pending_total <= 0:
        return ("stop", "complete_pending_zero", 0, 0)
    if pending_actionable <= 0:
        # Only parked/retry/quarantined work remains right now.
        # Stay enabled for the recovery schedule; do not spin.
        return ("stop", "parked_only_wait_retry", no_progress, 1)
    progress = last_done is None or done_now > last_done
    if progress:
        return ("dispatch", "pending_with_progress", 0, 1)
    new_np = no_progress + 1
    if new_np >= max_no_progress:
        return ("stop", "no_progress_alarm", new_np, 0)
    return ("dispatch", "pending_no_progress_retry_once", new_np, 1)


def ensure_state(client):
    client.execute(DDL)
    cols = [r["name"] for r in
            client.execute("PRAGMA table_info(chain_state)").rows]
    if "claimed_generation" not in cols:
        client.execute("ALTER TABLE chain_state ADD COLUMN "
                       "claimed_generation INTEGER NOT NULL DEFAULT -1")
    if "claimed_at" not in cols:
        client.execute("ALTER TABLE chain_state ADD COLUMN "
                       "claimed_at REAL")
    client.execute("INSERT OR IGNORE INTO chain_state(id) VALUES (1)")


def read_state(client):
    ensure_state(client)
    row = client.execute(
        "SELECT enabled, generation, claimed_generation, claimed_at, "
        "last_done, no_progress, note "
        "FROM chain_state WHERE id=1").one()
    return row


def counts(client, now=None):
    """(pending_actionable, pending_total, done) over allowed topics.

    Allowed = topic_policy (hard-skip-6 excluded, skip=0, closed or
    allow_override). Actionable excludes quarantined topics and
    topics still inside park retry_after. Parked rows themselves are
    not actionable; pending rows behind a parked head count in total
    but their topic retry_after excludes them from actionable.
    """
    from gori_fixed.topic_policy import allowed_sql
    now = time.time() if now is None else now
    base = ("FROM uploads u JOIN topics t ON t.old_root=u.topic_root "
            "WHERE " + allowed_sql("t."))
    total = client.execute(
        "SELECT COUNT(*) n " + base +
        " AND u.status IN ('pending','failed','intent',"
        "'sent_unverified','parked')").one()["n"]
    actionable = client.execute(
        "SELECT COUNT(*) n " + base +
        " AND u.status IN ('pending','failed','intent',"
        "'sent_unverified')"
        " AND t.new_topic_id IS NOT NULL"
        " AND COALESCE(t.status,'open') != 'quarantined'"
        " AND (t.retry_after IS NULL OR t.retry_after <= ?)",
        (now,)).one()["n"]
    done = client.execute(
        "SELECT COUNT(*) n FROM uploads WHERE status='done'"
    ).one()["n"]
    return int(actionable), int(total), int(done)


def cas_update(client, generation, enabled, last_done, no_progress, note):
    """Generation-CAS state write. True iff this caller won."""
    try:
        res = client.execute(
            "UPDATE chain_state SET enabled=?, generation=generation+1, "
            "last_done=?, no_progress=?, updated_at=?, note=? "
            "WHERE id=1 AND generation=?",
            (enabled, last_done, no_progress, time.time(), note,
             generation), idempotent=False)
    except Exception:
        # Ambiguous drop: reconcile by re-read (same rule as claim /
        # dispatch_lock). Generation moved + our note = CAS landed.
        row = read_state(client)
        return (row["generation"] == generation + 1
                and row["note"] == note)
    return getattr(res, "rows_written", 0) == 1


def dispatch_next(env=None, generation=None):
    """Dispatch backfill.yml mode=run via the GitHub API.

    Uses the workflow's own GITHUB_TOKEN (actions:write). GitHub
    explicitly allows GITHUB_TOKEN-triggered workflow_dispatch runs
    to start (exception to the no-recursive-trigger rule).
    """
    env = os.environ if env is None else env
    repo = env.get("GITHUB_REPOSITORY", "")
    token = env.get("GH_TOKEN") or env.get("GITHUB_TOKEN") or ""
    if not repo or not token:
        raise RuntimeError("GITHUB_REPOSITORY/GH_TOKEN missing")
    inputs = {"mode": "run"}
    if generation is not None:
        inputs["generation"] = str(generation)
    body = json.dumps({"ref": "main", "inputs": inputs}).encode()
    req = urllib.request.Request(
        f"https://api.github.com/repos/{repo}/actions/workflows/"
        "backfill.yml/dispatches", data=body, method="POST",
        headers={"Authorization": f"Bearer {token}",
                 "Accept": "application/vnd.github+json",
                 "Content-Type": "application/json",
                 "User-Agent": "gori-backfill-chain"})
    with urllib.request.urlopen(req, timeout=30) as resp:
        return resp.status


def chain_next(client, env=None, cooldown=COOLDOWN_SECONDS,
               dispatch=dispatch_next, sleep=time.sleep, log=print):
    """One chain step. Returns (action, reason). Idempotent: the
    generation CAS is taken BEFORE dispatch, so a racing second
    chain job loses the CAS and dispatches nothing. If dispatch
    itself fails after the CAS, state stays enabled and the
    30-min recovery schedule restarts the chain."""
    state = read_state(client)
    actionable, total, done = counts(client)
    action, reason, new_np, new_enabled = decide(
        state["enabled"], actionable, total, done,
        state["last_done"], state["no_progress"])
    log(f"chain_decision action={action} reason={reason} "
        f"pending_actionable={actionable} pending_total={total} "
        f"done={done} last_done={state['last_done']} "
        f"no_progress={state['no_progress']}->{new_np} "
        f"generation={state['generation']}")
    run_tag = (os.environ.get("GITHUB_RUN_ID", "local") + ":"
               + os.environ.get("GITHUB_RUN_ATTEMPT", "1"))
    won = cas_update(client, state["generation"], new_enabled, done,
                     new_np, f"{reason}@{run_tag}")
    if not won:
        log("chain_cas_lost another chain job won; dispatching nothing")
        return ("stop", "cas_lost")
    if action != "dispatch":
        return (action, reason)
    if cooldown:
        sleep(cooldown)
    # Manual disable during cooldown must win.
    if not read_state(client)["enabled"]:
        log("chain_disabled_during_cooldown dispatching nothing")
        return ("stop", "disabled_during_cooldown")
    status = dispatch(env, generation=state["generation"] + 1)
    log(f"chain_dispatched_next status={status}")
    return (action, reason)


def other_runs_running(env=None, opener=None):
    """True/False/None: is another backfill run in_progress/queued?

    Excludes the current run (GITHUB_RUN_ID). None = cannot tell
    (no repo/token, API error): callers must fail closed and NOT
    reclaim, so an API outage can never double-start a generation
    that is genuinely running. Needs actions:read on the job.
    """
    env = os.environ if env is None else env
    repo = env.get("GITHUB_REPOSITORY", "")
    token = env.get("GH_TOKEN") or env.get("GITHUB_TOKEN") or ""
    if not repo or not token:
        return None
    try:
        current = int(env.get("GITHUB_RUN_ID") or 0)
    except (TypeError, ValueError):
        current = 0
    open_url = opener or urllib.request.urlopen
    try:
        for status in ("in_progress", "queued"):
            req = urllib.request.Request(
                f"https://api.github.com/repos/{repo}/actions/"
                f"workflows/backfill.yml/runs?status={status}"
                "&per_page=20",
                headers={"Authorization": f"Bearer {token}",
                         "Accept": "application/vnd.github+json",
                         "User-Agent": "gori-backfill-chain"})
            with open_url(req, timeout=30) as resp:
                payload = json.loads(resp.read().decode("utf-8"))
            for run in payload.get("workflow_runs") or []:
                if int(run.get("id") or 0) != current:
                    return True
    except Exception:  # noqa: BLE001 - unknown state: fail closed
        return None
    return False


def _claim_generation(client, generation, now):
    """CAS-claim an unclaimed generation. True iff this caller won."""
    try:
        res = client.execute(
            "UPDATE chain_state SET claimed_generation=?, "
            "claimed_at=? WHERE id=1 AND generation=? "
            "AND claimed_generation<? AND enabled=1",
            (generation, now, generation, generation),
            idempotent=False)
    except Exception:  # noqa: BLE001 - ambiguous drop: reconcile
        row = read_state(client)
        return (row["generation"] == generation
                and row["claimed_generation"] == generation
                and row.get("claimed_at") == now)
    return getattr(res, "rows_written", 0) == 1


def _reclaim_dead_generation(client, generation, now, note):
    """CAS-bump past a claimed-but-dead generation and claim the new
    one atomically. Only one racing tick can win: the loser sees the
    generation moved. True iff this caller won."""
    try:
        res = client.execute(
            "UPDATE chain_state SET generation=?, "
            "claimed_generation=?, claimed_at=?, updated_at=?, "
            "note=? WHERE id=1 AND generation=? "
            "AND claimed_generation>=? AND enabled=1",
            (generation + 1, generation + 1, now, now, note,
             generation, generation), idempotent=False)
    except Exception:  # noqa: BLE001 - ambiguous drop: reconcile
        row = read_state(client)
        return (row["generation"] == generation + 1
                and row["claimed_generation"] == generation + 1
                and row["note"] == note)
    return getattr(res, "rows_written", 0) == 1


def preflight(client, generation=None, env=None,
              runs_running=other_runs_running, now=None, log=print):
    """Decide go/no-go for this run and claim its generation.

    - disabled or no actionable pending -> False.
    - --generation (chain-dispatched): must equal current generation
      (stale guard) and be unclaimed; never reclaims.
    - no --generation (schedule/manual): claim current if unclaimed;
      if already claimed, reclaim ONLY when the GitHub API proves no
      other backfill run is in_progress/queued (dead generation:
      cancelled before its chain job). API unknown -> False.
    """
    env = os.environ if env is None else env
    now = time.time() if now is None else now
    state = read_state(client)
    actionable, total, done = counts(client)
    go = bool(state["enabled"]) and actionable > 0
    if go and generation is not None:
        if generation != state["generation"]:
            go = False
            log(f"chain_preflight stale generation want={generation} "
                f"current={state['generation']}")
        elif state["claimed_generation"] >= state["generation"]:
            go = False
            log("chain_preflight generation already claimed "
                f"generation={state['generation']}")
        else:
            go = _claim_generation(client, state["generation"], now)
            log(f"chain_preflight generation_claim won={go} "
                f"generation={state['generation']}")
    elif go:
        if state["claimed_generation"] < state["generation"]:
            go = _claim_generation(client, state["generation"], now)
            log(f"chain_preflight generation_claim won={go} "
                f"generation={state['generation']}")
        else:
            running = runs_running(env)
            if running is not False:
                go = False
                log("chain_preflight generation already claimed "
                    f"generation={state['generation']} "
                    f"other_runs_running={running} reclaim=no")
            else:
                run_tag = (env.get("GITHUB_RUN_ID", "local") + ":"
                           + env.get("GITHUB_RUN_ATTEMPT", "1"))
                go = _reclaim_dead_generation(
                    client, state["generation"], now,
                    f"recovery_reclaim@{run_tag}")
                log(f"chain_preflight recovery_reclaim won={go} "
                    f"generation={state['generation']}->"
                    f"{state['generation'] + 1}")
    log(f"chain_preflight enabled={state['enabled']} "
        f"pending_actionable={actionable} pending_total={total} "
        f"done={done} go={1 if go else 0}")
    return go


def set_enabled(client, enabled, note):
    state = read_state(client)
    won = cas_update(client, state["generation"], 1 if enabled else 0,
                     state["last_done"],
                     0 if enabled else state["no_progress"], note)
    return won


def main(argv=None):
    import argparse
    p = argparse.ArgumentParser(prog="gori-chain")
    p.add_argument("mode", choices=("preflight", "next", "enable",
                                    "disable", "status", "repair"))
    p.add_argument("--cooldown", type=float, default=COOLDOWN_SECONDS)
    p.add_argument("--generation", type=int, default=None)
    args = p.parse_args(argv)
    from .turso_ledger import TursoLedger
    client = TursoLedger.from_env().client
    if args.mode == "preflight":
        go = preflight(client, generation=args.generation)
        out = os.environ.get("GITHUB_OUTPUT")
        if out:
            with open(out, "a", encoding="utf-8") as fh:
                fh.write(f"go={'true' if go else 'false'}\n")
        return 0
    if args.mode == "next":
        action, reason = chain_next(client, cooldown=args.cooldown)
        print(f"chain_next action={action} reason={reason}")
        return 0
    if args.mode in ("enable", "disable"):
        won = set_enabled(client, args.mode == "enable",
                          f"manual_{args.mode}")
        print(f"chain_{args.mode} cas_won={won}")
        return 0 if won else 3
    if args.mode == "repair":
        # Unquarantine topics quarantined by the 2026-12-29 fetch
        # flood crash (unhandled FloodWait -> unconfirmed release).
        # Only quarantined rows; claimed/running topics untouched.
        rows = client.execute(
            "SELECT old_root FROM topics WHERE status='quarantined'"
        ).rows
        res = client.execute(
            "UPDATE topics SET status='open', claimed_by=NULL, "
            "lease_expires_at=NULL, retry_after=NULL "
            "WHERE status='quarantined'", idempotent=True)
        print(f"chain_repair unquarantined={res.rows_written} "
              f"roots={[r['old_root'] for r in rows]}")
        return 0
    state = read_state(client)
    actionable, total, done = counts(client)
    print(f"chain_status enabled={state['enabled']} "
          f"generation={state['generation']} "
          f"claimed_generation={state['claimed_generation']} "
          f"claimed_at={state.get('claimed_at')} "
          f"last_done={state['last_done']} "
          f"no_progress={state['no_progress']} note={state['note']} "
          f"pending_actionable={actionable} pending_total={total} "
          f"done={done}")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
