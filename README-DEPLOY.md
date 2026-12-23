# Gori died fixed system — deploy layer (LOCAL BUILD, NOT DEPLOYED)

Built 2026-12-23 after the pre-enable full check
(`../PRE-ENABLE-FULL-CHECK-2026-12-23.md` verdict: NOT READY).
**The migrate workflow stays `disabled_manually`. The YAML alone
runs nothing; session-test is manual-dispatch only.**

This tree is repo-ready: pushing it (approval-gated, see below) to
`satwiksamanta77/gori-died-2-migration` (PUBLIC) replaces the October
`migrate.py` fleet. Assume everything here is public; secret NAMES
only, never values.

## Layout

```
.github/workflows/migrate.yml   dispatch-only, dry-run default, 5 shard
                                jobs, each job sees ONLY its own session
requirements.txt                telethon==1.46.0 (box version)
src/gori_fixed/                 simulation-proven core (copy of ../src;
                                keep in sync until push, then this wins)
src/gori_deploy/
  cli.py                        entrypoint, dry-run DEFAULT
  telethon_adapter.py           engine.Transport over Telethon (lazy
                                import, DC port 80, marker verify/adopt)
  turso_ledger.py               Turso HTTP ledger (fencing, HOL, CAS)
cloudflare/panel.js, cron.js    dispatch-only Workers (NOT deployed)
turso/migration.sql             ready, NOT applied (see its header)
turso/prechecks.sql             SELECT-only pre-migration checks
turso/rollback.sql              index/lock rollback notes
tests/                          fake-based deploy tests
```

## Secret names (values via GitHub Actions secrets / secure capture only)

Per-shard session (each job gets exactly one, mapped to
`TELEGRAM_SESSION`): `TELEGRAM_SESSION_0` … `TELEGRAM_SESSION_4`.
Shared non-session: `TELEGRAM_API_ID`, `TELEGRAM_API_HASH`,
`OLD_CHAT_ID`, `NEW_CHAT_ID`, `BOT_TOKEN` (bot-copy fallback),
`TURSO_URL`, `TURSO_DB_TOKEN`.
Retired: shared `TELEGRAM_SESSION`, `MIGRATE_KEY`, `WORKER_URL`
(engine talks to Turso directly; panel bulk door returns 410).
Cloudflare Workers additionally: `ADMIN_PROXY_SECRET`,
`EXPECTED_DB_EPOCH`, `GH_TOKEN_GORI` (fine-grained, this repo only).
Existing per-shard sessions are proved first by session-test.yml
(sequential send/verify/delete in Backup topic). Fresh sessions are
only needed for accounts that fail that test or are not exclusive
(AuthKeyDuplicated risk if a session also runs elsewhere).

## Run locally (dry-run, no env, no network)

```bash
cd deploy
PYTHONPATH=src python3 -m gori_deploy.cli --shard 0 --pilot 10
PYTHONPATH=src python3 -m unittest discover -s tests
```

Real run (only after every approval below): workflow_dispatch with
`dry_run=false`, or CLI `--execute` with `GORI_EXECUTE_CONFIRM=1`.
Budget 45m < lease 60m, job timeout 55m, batch 100, pilot cap,
head-of-line park-never-skip, loop alarm exit code 3.

## Deploy order (each step its own user approval)

1. DONE 2026-12-23: Action SHAs pinned (checkout v7.0.1,
   setup-python v7.1.0, upload-artifact v7.0.2, full SHAs).
2. Fresh Telegram newest-id check (resume Prasan box, session
   exclusive) — data freshness gap from pre-enable check.
3. Push this tree to the PUBLIC repo; workflow stays disabled.
4. Deploy cloudflare/panel.js + cron.js while frozen (schedules
   stay `[]`; remove D1 + PANEL_PASSWORD bindings; panel-v2 retired).
5. Turso scratch-DB rollback proof, then migration window:
   prechecks → backup/export → sibling-collapse review (231 shared
   `new_msg_id` rows) → apply_migration with approval flags → epoch.
6. Session test proves existing sessions; fresh sessions/rotation
   only for failed or non-exclusive accounts.
7. One-shard pilot: Pratham pilot 10 from src 64503 / Index 2545
   (or Up police 1 PDF), cron paused, one session only. Pass =
   exactly-once in dest, 1 ledger row/key, cursor = settled prefix.
8. Append 678 in batches of 100 (Pratham 673, Up police 1, Doubt 4),
   rescan per topic.
9. **User manually enables the Action**, cron still paused, dispatch
   ONE shard, watch wave + rescan, then cron on, then all shards.

Rollback: freeze doors first (panel OFF + cron pause; user disables
workflow), snapshot, delete nothing until join identifies keep-copy
(site-linked wins). DB: rollback.sql; sibling-collapse needs the
approved export. Workers: redeploy previous version.

## Honest gaps (plain words)

- No live proof yet: Telethon random_id raw path, Turso baton
  rollback, Worker pipeline shapes, album/sticker/poll recreation —
  all fake-tested only. Pilot step 7 is the first real proof.
- Marker/fingerprint hash must freeze before first real copy.
- Mobile ssccourses retest still owed (separate from this layer).
