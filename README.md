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
- `.github/workflows/session-test.yml` — manual-only session proof:
  sequential (max-parallel 1), each account sends 1 marked text +
  1 small file to the destination Backup topic, verifies, deletes,
  verifies gone **as the sender only** (that check proved nothing for
  shard 0 — its pair stayed visible to everyone else; a separate
  cross-account verify job is required). Bot job is get_me only.
  Requires confirm input `SEND-TEST`.
- `session_test.py` — the per-account test (dry-run by default).
- `.github/workflows/residue-cleanup.yml` + `residue_cleanup.py` —
  one-off manual cleanup of the shard-0 session-test residue
  (dest Backup topic 4119, messages 122624+122625): shared account
  deletes (revoke), shard 2 verifies gone cross-account, sequential,
  each job only its own session. Requires confirm input
  `DELETE-RESIDUE`. Scope is hardcoded; delete after use.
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
Migration execute additionally needs `TURSO_URL`, `TURSO_DB_TOKEN`
(not needed for the session test). Retired: shared
`TELEGRAM_SESSION` (session-test only, to prove/disprove it),
`MIGRATE_KEY`, `WORKER_URL`.

Existing sessions are used if the session test proves them valid and
exclusive — fresh sessions are only needed for accounts that fail.

## Run

```bash
# Dry-run plan (no env, no network, nothing sent)
PYTHONPATH=src python3 -m gori_deploy.cli --shard 0 --pilot 10
python3 session_test.py --shard 0

# Tests
PYTHONPATH=src python3 -m unittest discover -s tests
```

Real runs are gated: session test → panel/cron deploy while frozen →
Turso migration → one-shard pilot (Pratham pilot 10) → append →
owner manually enables the workflow → one shard → cron → all shards.
