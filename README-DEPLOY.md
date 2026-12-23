# Gori died fixed system — deploy layer (LOCAL BUILD, NOT DEPLOYED)

Built 2026-12-23 after the pre-enable full check
(`../PRE-ENABLE-FULL-CHECK-2026-12-23.md` verdict: NOT READY).
**The migrate workflow stays `disabled_manually`. The YAML alone
runs nothing; connectivity-test is manual-dispatch, read-only.**

This tree is repo-ready: pushing it (approval-gated, see below) to
`satwiksamanta77/gori-died-2-migration` (PUBLIC) replaces the October
`migrate.py` fleet. Assume everything here is public; secret NAMES
only, never values.

## Layout

```
.github/workflows/migrate.yml   dispatch-only, dry-run default, 5 shard
                                jobs, each job sees ONLY its own session
.github/workflows/pilot.yml     GATE4 pilot ONLY: dispatch-only,
                                confirm PILOT10, dry-run default,
                                hard-coded shard 0 / Pratham
                                topic_root 61731 / --pilot 10
requirements.txt                telethon==1.46.0 (box version)
src/gori_fixed/                 simulation-proven core (copy of ../src;
                                keep in sync until push, then this wins)
src/gori_deploy/
  cli.py                        entrypoint, dry-run DEFAULT
  telethon_adapter.py           engine.Transport over Telethon (lazy
                                import, DC port 80, marker verify/adopt)
  turso_ledger.py               Turso HTTP ledger (fencing, HOL, CAS)
  discovery.py                  source discovery pure diff (plan-only)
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
`EXPECTED_DB_EPOCH` is not a secret: it is the DB generation stamp
(`meta.db_epoch`) every surface asserts. In GitHub it is the
repository variable `vars.EXPECTED_DB_EPOCH`, passed to every shard
job; a `repository_dispatch` payload epoch is never read and cannot
override it. The CLI refuses `--execute` without it (exit 4) and on
mismatch before any claim (exit 3).
Existing per-shard sessions are proved first by connectivity-test.yml
(read-only get_me/entities/newest-ids; the old session-test
send/delete door and residue-cleanup delete door were retired
2026-12-23, B5 — no send/delete workflow remains except the
disabled migrate). Fresh sessions are only needed for accounts that
fail that test or are not exclusive (AuthKeyDuplicated risk if a
session also runs elsewhere).

### Shared-token risk + log exposure (B6, public repo)

`BOT_TOKEN`, `TURSO_DB_TOKEN` and `TELEGRAM_API_HASH` are shared by
all five shard jobs: GitHub Actions secrets cannot be scoped to a
single job beyond the env mapping in the workflow, so any shard job
that runs with secrets can read the same bot/DB tokens (only the
Telegram session is per-shard). A compromised or misbehaving shard
therefore exposes the bot and the whole Turso ledger, not just its
own topic. Mitigations in code: dry-run runs get NO secret values
(every secret env mapping is conditional on explicit
`dry_run=false`; the validate step has none), secrets exist only in
the engine step's env, execute runs `::add-mask::` every secret
value before the engine starts, NO log artifact is uploaded (logs
live only in Actions), and `cli.log()` redacts token/session/secret
patterns, long hex/base64, and hashes captions/filenames/titles.
Recommended follow-up (owner decision, cannot be done in code):
issue scoped tokens if the providers allow it — e.g. a Turso token
scoped to this one database with the least privilege the ledger
needs, a dedicated bot used for nothing else, and rotate both if a
shard run is ever suspected; making the repo private would also
remove the public-log exposure. Until then treat every execute run
as holding full bot+DB credentials.

## Run locally (dry-run, no env, no network)

```bash
cd deploy
PYTHONPATH=src python3 -m gori_deploy.cli --shard 0 --pilot 10
PYTHONPATH=src python3 -m unittest discover -s tests
```

Real run (only after every approval below): panel/cron dispatch
(normal door: dispatch_lock CAS + cron interval enforced inside the
CAS + epoch), workflow_dispatch with `dry_run=false`, or CLI
`--execute` with `GORI_EXECUTE_CONFIRM=1` and `EXPECTED_DB_EPOCH`
set. Budget 45m < lease 60m, job timeout 55m, batch 100, pilot cap,
head-of-line park-never-skip, loop alarm exit code 3.

**Break-glass manual door:** workflow_dispatch execute (and a direct
CLI `--execute`) bypasses the Workers' dispatch_lock and cron
interval only — do not use it to race a panel/cron wave. It still
requires the epoch (`vars.EXPECTED_DB_EPOCH` in Actions; shell
validation refuses `dry_run=false` when empty; CLI asserts pre-claim
and the engine re-asserts) and per-topic claim fencing still
prevents same-topic double-copy. Use it for pilot/recovery, not as
the normal wave path.

## B2 seam: missing head, albums, slice guard, discovery scope

Fixed 2026-12-23 (pre-start audit B2; `tests/test_b2_seam.py`):

- **Manifest from pending ids, before fetch.** `cli.execute`
  registers the window's pending ids via
  `ledger.register_expected_ids` (fingerprint unknown/`''`, filled
  by `register_manifest` when the real message arrives — never a
  placeholder fingerprint, which would poison later registration),
  then compares fetched vs requested ids. The first absent or
  wrong-topic id parks the topic at that head (`missing_head` log,
  `park_reason` + jittered `retry_after`, exit 2); only the strict
  prefix before it is processed, never anything past it, and the
  cursor cannot jump the hole. Adapter contract:
  `fetch_source_messages_detailed` buckets every requested id as
  message / missing / wrong_topic.
- **Albums never split.** Batches extend or defer whole at a
  `grouped_id` boundary; an album straddling the pilot/window cap
  (11-id lookahead) or possibly continuing into a missing head is
  deferred whole (`album_deferred`, exit unchanged for pilot cap);
  a grouped run over 100 parks (`album_too_large`), never splits.
- **Slice guard.** Guard/completeness duplicate excess is judged
  against full-topic expected counts
  (`ledger.expected_fingerprint_counts`: manifest + uploads, one
  per old_msg_id) minus ledger-claimed dest copies, so a
  100-message slice of a topic with thousands of settled copies
  does not false-alarm on legit repeats. Pending beyond the slice
  is reported not-done (`manifest_pending_beyond_slice` warning),
  never an alarm or park. Unclaimed loop-shaped excess still
  alarms; superseded (vivid) alarms only on unclaimed copies.
- **Discovery: 678-only v1 vs discovery decision.** V1 scope is
  the known 678 pending rows only; `--execute` never discovers.
  Discovery exists as a safe plan-only path: `discovery.py`
  `plan_discovery` is a pure diff (new closed topics held,
  new media pending inserts, empty closed topics park, renamed by
  topic_root, open/held-skipped/unknown excluded), and
  `cli --discover-plan <snapshot.json>` prints the plan (titles
  hashed, B6) and writes NOTHING — no env, network, or ledger.
  Apply (`discovery.apply_plan`) is library-only on purpose, gated
  by its own `GORI_DISCOVERY_APPLY_CONFIRM=1` (separate from
  execute confirm), `INSERT OR IGNORE` idempotent, tested on
  SQLite + fake-pipeline Turso only. It is deliberately NOT a CLI
  flag and NOT wired into execute/cron: enabling discovery writes
  (and any cron that depends on fresh discovery) is a separate
  user decision after the 678 append + rescan, with a scratch-DB
  apply proof first. New topics land held (`skip=1`) until an
  operator maps a dest and unskips. Until that decision, cron
  stays off after append — the engine only sees ledger pending
  rows, so new source uploads would otherwise be silently missed.

## Deploy order (each step its own user approval)

1. DONE 2026-12-23: Action SHAs pinned (checkout v7.0.1,
   setup-python v7.1.0, full SHAs; no upload-artifact — B6).
2. Fresh Telegram newest-id check (resume Prasan box, session
   exclusive) — data freshness gap from pre-enable check.
3. Push this tree to the PUBLIC repo; workflow stays disabled.
4. Deploy cloudflare/panel.js + cron.js while frozen (schedules
   stay `[]`; remove D1 + PANEL_PASSWORD bindings; panel-v2 retired).
5. Turso scratch-DB rollback proof, then migration window:
   prechecks → backup/export → sibling-collapse review (231 shared
   `new_msg_id` rows) → apply_migration with approval flags → epoch.
6. Connectivity test proves existing sessions; fresh sessions/rotation
   only for failed or non-exclusive accounts.
7. One-shard pilot: Pratham pilot 10 from src 64503 / Index 2545,
   cron paused, one session only, via `.github/workflows/pilot.yml`
   (GATE4 prep; pushing it runs nothing, migrate stays
   `disabled_manually`, cron schedules stay `[]`). Dispatch inputs:
   dry proof `confirm=PILOT10`, `dry_run=true` (no secret values,
   CLI `--shard 0 --pilot 10 --topic 61731 --dry-run`, sends=0);
   real pilot only after its own approval + epoch variable set:
   `confirm=PILOT10`, `dry_run=false` (secrets conditional on
   execute, `vars.EXPECTED_DB_EPOCH` required, same hard-coded CLI
   scope with `--execute`). Doubt (skip=1, 4 pending) is held in
   queue, not in the pilot; discovery stays plan-only. An album
   straddling the cap defers whole, so confirmed may be <10.
   Pass = exactly-once in dest, 1 ledger row/key, cursor = settled
   prefix.
8. Append 678 in batches of 100 (Pratham 673, Up police 1, Doubt 4),
   rescan per topic.
9. **User manually enables the Action**, cron still paused, dispatch
   ONE shard, watch wave + rescan, then cron on, then all shards.

Rollback: freeze doors first (panel OFF + cron pause; user disables
workflow), snapshot, delete nothing until join identifies keep-copy
(site-linked wins). DB: rollback.sql; sibling-collapse needs the
approved export. Workers: redeploy previous version.

## Gemini speed rollout (2026-12-23, local only, not dispatched)

- cryptg==0.6.1 pinned (py>=3.11, workflows 3.12). Append + slots
  workflows assert `import cryptg`, log `crypto_backend=...`, and set
  `GORI_REQUIRE_CRYPTG=1`: missing Rust AES backend fails the wave
  instead of silently running pure-Python pyaes.
- Chunk sizes by direction (official core.telegram.org/api/files):
  download `upload.getFile` precise=True 1MiB chunks x4 connections
  (limit<=1048576; a LIMIT_INVALID rejection retries once at 512KiB
  parallel, then sequential fallback); upload SaveBigFilePart stays
  512KiB x4 (524288 % part_size == 0, FILE_PART_TOO_BIG above).
  Telethon's 512KiB download cap is client-side only; raw
  GetFileRequest is used. `flood_sleep_threshold=0` retained.
- Prefetch pipeline: append workflow `GORI_PREFETCH_DEPTH=2`
  (default 0 everywhere else). Adapter prepare/commit split:
  prepare = download + upload-parts, NO message; one worker prepares
  next singles while the single ordered commit gate sends current,
  pace >=3.2s between commits, 6GiB prepared-disk budget
  (`GORI_PREFETCH_DISK_GB`). Intent before commit, ambiguous =
  verify/adopt, expired handle = reprepare once, prepare flood =
  engine flood sleep then normal send, definite prepare failure =
  normal-send fallback. Albums/text/oversize/slot rows never
  prefetch.
- AIMD flood buckets getfile/savepart/send/edit/search: flood halves
  that bucket's part concurrency / doubles send pace; additive
  recovery on flood-free successes only. Per-file JSON
  `file_timing` lines: dl/ul/send/edit seconds + MB/s, bytes, flood
  count/seconds by bucket, AIMD snapshot; `phase_timing` for search.
- Slot-recovery bypass: `GORI_SLOT_RECOVERY_BYPASS=0` in the append
  workflow — GATE STAYS 0 UNTIL OPERATOR AUDIT DONE. When flipped to
  1 for an append wave only, ledger claim validates the exact shape
  (every slot row a created dummy with increasing dest id, cursor
  before first dummy, no non-dummy prefix hole, normal pending after
  last dummy, no live slot lease) and the engine sends pending after
  the dummies (order preserved; dummy anchor verified in dest
  snapshot; new id must exceed anchor). Cursor stays at the settled
  prefix; slot rows are never created/sent/edited by a normal wave.
  Dummy recovery itself (64547 shard2 / 64548 shard3) is case 2:
  ONE edit at a time by the author shard, no parallel edits, after
  flood cooldown, direct-by-id verify; cursor advances only when the
  prefix actually settles.

## Honest gaps (plain words)

- No live proof yet: Telethon random_id raw path, Turso baton
  rollback, Worker pipeline shapes, album/sticker/poll recreation —
  all fake-tested only. Pilot step 7 is the first real proof.
- Marker/fingerprint hash must freeze before first real copy.
- Mobile ssccourses retest still owed (separate from this layer).
