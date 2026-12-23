# Gori died 2 — migration (fixed system)

Rescues closed topics from the protected source group **Gori died 2**
into the private destination group **My courses**, one file at a time,
in order, with captions preserved. State lives in Turso; the site
(ssccourses) reads the same ledger.

> **Status: migration workflow DISABLED.** Pushing this tree does not
> start anything. The `migrate` workflow has no schedule trigger and
> stays `disabled_manually` in the repo until the owner enables it
> manually after the one-shard pilot proof. The old October fleet
> (`migrate.py`) is gone — it created 6,064 duplicates and must never
> run again.

## Architecture

```
Cloudflare cron/panel Workers ──dispatch (single Turso lock)──▶
GitHub Actions migrate workflow (5 shard jobs, one session each)
        │                                   │
        ▼                                   ▼
   Turso ledger                      Telegram source → destination
   (intent-first, fencing,           (download → re-upload,
    head-of-line, park-never-skip)    verify/adopt, album-safe)
```

- `src/gori_fixed/` — simulation-proven core engine (153 tests).
- `src/gori_deploy/` — Telethon adapter, Turso ledger, CLI.
  Dry-run is the default; `--execute` needs an explicit confirm env.
- `.github/workflows/migrate.yml` — dispatch-only, dry-run default,
  each shard job sees **only its own** `TELEGRAM_SESSION_<n>` secret.
- `.github/workflows/connectivity-test.yml` + `connectivity_test.py`
  — manual-only, READ-ONLY connectivity proof (get_me, source/dest
  entities + newest ids, bot get_me, Turso SELECT counts). No send,
  no delete, no writes. Requires confirm input `CONNECTIVITY-ONLY`.
  The former session-test send/delete door and the one-off
  residue-cleanup delete door were retired 2026-12-23 (B5) so no
  send/delete workflow remains except `migrate` (disabled).
- `cloudflare/` — panel/cron Worker sources (deployed separately,
  schedules stay paused until unfreeze).
- `turso/` — migration SQL, **not applied** by pushing this repo.
- `tests/` — fake-based tests, no network, no secrets.

## Safety guards (why duplicates cannot refill)

Ledger-first intent · idempotency on `(topic_root, old_msg_id)` ·
send-verify/adopt by marker+fingerprint before any retry · no blind
retry double-post · atomic ledger+cursor · lease fencing with
heartbeat (budget 45m < lease 60m) · strict head-of-line,
park-pending-with-reason and continue other topics (never skip) ·
duplicate guard + loop breaker · closed-topic allowlist with renamed
mapping · album atomicity (partial album parks, never splits) ·
FloodWait discipline · >2GB placeholder path · one session per job,
sessions never run in parallel.

## Secret names (values only in GitHub Actions secrets)

Per-shard session: `TELEGRAM_SESSION_0` … `TELEGRAM_SESSION_4`
(each job gets exactly one). Shared: `TELEGRAM_API_ID`,
`TELEGRAM_API_HASH`, `OLD_CHAT_ID`, `NEW_CHAT_ID`, `BOT_TOKEN`.
Migration execute additionally needs `TURSO_URL`, `TURSO_DB_TOKEN`.
Retired: shared `TELEGRAM_SESSION` (connectivity-test only, to
prove/disprove it), `MIGRATE_KEY`, `WORKER_URL`.

Existing sessions are used if the read-only connectivity test proves
them valid — fresh sessions are only needed for accounts that fail
or are not exclusive. Dry-run migrate runs receive no secret values
at all (secret env mappings are conditional on `dry_run=false`),
no log artifact is uploaded, and `cli.log()` redacts secrets,
captions and filenames (public repo, B6).

## Run

```bash
# Dry-run plan (no env, no network, nothing sent)
PYTHONPATH=src python3 -m gori_deploy.cli --shard 0 --pilot 10
python3 connectivity_test.py --mode account --shard 0  # dry-run plan

# Tests
PYTHONPATH=src python3 -m unittest discover -s tests
```

Real runs are gated: connectivity test → panel/cron deploy while frozen →
Turso migration → one-shard pilot (Pratham pilot 10) → append →
owner manually enables the workflow → one shard → cron → all shards.
