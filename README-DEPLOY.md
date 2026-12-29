# Gori died fixed system — operator runbook

Current truth (2026-12-27): **append complete** — ledger done 68,184 /
dead 2 / skipped 7,116 / pending 0, duplicate excess 0. Ongoing copying
is **scheduled discovery**; migrate waves are manual/panel only.
Epoch `gori-2026-12-23-1` (`vars.EXPECTED_DB_EPOCH`). System map for
agents: [`llms.txt`](llms.txt). Overview: [`README.md`](README.md).
This repo is **public** — secret names only, never values, in files,
logs, commits or dispatch inputs.

## Doors (what can start a run)

| Door | Trigger | Scope |
|---|---|---|
| `discovery.yml` | CF cron Worker 02:30 + 14:30 UTC | shard 0: scan → apply → wave, pilot 200 |
| `migrate.yml` | panel Worker (`dispatch_lock`) or manual dispatch | one shard job, dry-run default |
| `append-pratham.yml` | manual, confirm `APPEND-PRATHAM` | shard 0, one topic, max_files 1..100 |
| `append-pratham-slots.yml` | manual, confirm `APPEND-PRATHAM-SLOTS` | slot parallel append, default off |
| `verify-dest.yml` | manual | read-only dest tail / diag probe |
| `connectivity-test.yml` | manual, confirm `CONNECTIVITY-ONLY` | read-only session proof |

Retired 2026-12-27: `pilot.yml`, `lane-a.yml`, `lane_a_ops.py` (one-off
doors). Do not recreate send/delete test doors.

**Break-glass manual door:** `workflow_dispatch` with `dry_run=false`
(and a direct CLI `--execute`) bypasses the Workers' `dispatch_lock`
and cron interval only — never race a panel/cron/discovery wave with
it. It does **not** bypass the epoch: `EXPECTED_DB_EPOCH` comes from
`vars.EXPECTED_DB_EPOCH`, shell validation refuses execute when it is
empty, the CLI asserts it pre-claim (exit 4 missing, exit 3 mismatch)
and the engine re-asserts in process. Per-topic claim fencing still
prevents same-topic double-copy.

## Discovery contract

- Cron Worker schedules: `30 2 * * *` and `30 14 * * *` (UTC). These
  are the only schedules in the system. Migrate has no schedule.
- Each tick dispatches `discovery.yml` once. The job is shard 0 only:
  scan source closed topics/messages → apply diff (idempotent
  `INSERT OR IGNORE` on `(topic_root, old_msg_id)`; settled rows never
  touched; new closed topics land held `skip=1` until an operator maps
  a dest and unskips; open/held/unknown excluded with a reason) →
  copy wave capped pilot 200 under the normal engine guarantees.
- After the wave, the box catalog auto-supplement must run (topic
  stats / FTS / topic-bound signed URLs) or new files stream-404.
- A tick that finds nothing new is a no-op success, not an error.
- Freeze: disable `discovery.yml` + set cron schedules to `[]`
  (Rollback, below).

## Guarantees to not weaken

- **Head-of-line / park-never-skip:** manifest registered from pending
  ids before fetch; first absent/wrong-topic id parks the topic at
  that head (`park_reason`, jittered `retry_after`, exit 2); only the
  strict prefix before it is processed; cursor never jumps a hole;
  other topics continue next wave. Problem topics are parked pending,
  never skipped.
- **Exact caption + verify/adopt:** final caption is the exact
  original or blank, never a visible marker; send/edit parse_mode=None
  (Telethon () = default markdown, mangles text). Intent row before
  any send; ambiguous outcomes reconciled by fingerprint (legacy
  marker copies clean-edited by author before ledgering) +
  fingerprint before any retry. No blind retry double-post.
- **Fencing:** every ledger write carries the claim fencing token,
  checked in the same transaction; budget 45m < lease 60m < job
  timeout 55m; a zombie shard cannot heartbeat/bulk/release over a
  newer owner. Dispatch waves additionally take the single Turso
  `dispatch_lock` CAS (interval enforced inside the CAS).
- **Albums:** grouped albums defer whole at cap/head boundaries,
  never split; a grouped run over 100 parks.
- **Slice guard:** duplicate excess judged against full-topic expected
  counts, so a capped slice does not false-alarm on settled repeats.
- **Placeholders:** exact operator-approved head only, after diag hang
  proof, or the slot flow (dummy created in dest order by the shard
  that will edit it; edits expire ~48h, batches finish same day).
  Placeholder rows are hidden dead (`kind=placeholder`); site/catalog
  never show them as content. Current dead 2: Pratham 64503 → 122637,
  Up police 61252 → 122648. Retry only on owner decision if the
  source `GetFile` hang clears.
- **Sessions exclusive:** one job = one `TELEGRAM_SESSION_<n>`, mapped
  to `TELEGRAM_SESSION` for that job only. Shard 1 was the retired
  Prasan scanner session; that machine was deleted 2026-12-27
  (single Dibakar `gori-watch` box, account kept), so shard 1 now
  lives only as a GitHub secret with no scanner collision. Same
  session in two places = `AuthKeyDuplicated` = dead session. Bot
  token alone serves the site under the bot-only hard gate
  (`GORI_WATCH_USER_SESSION_ENABLED=0`); the Telegram user session is
  not a serving path. On-box scan-tools are disabled/flock-guarded
  and refuse live probe while the server bot is connected.

## Secrets and log exposure

Names: `TELEGRAM_SESSION_0`…`_4`, `TELEGRAM_API_ID`,
`TELEGRAM_API_HASH`, `OLD_CHAT_ID`, `NEW_CHAT_ID`, `BOT_TOKEN`,
`TURSO_URL`, `TURSO_DB_TOKEN`; Workers: `ADMIN_PROXY_SECRET`,
`GH_TOKEN_GORI`, `EXPECTED_DB_EPOCH` (variable). Values live only in
GitHub Actions secrets / Cloudflare bindings / the box's direct-secret
store — never in this repo, never in chat, never in dispatch inputs.
Direct secrets only on the box (dashboard/proxy injection breaks
MTProto); DC port 80 on the box, 443 on Actions runners.

### Shared-token risk + log exposure (B6, public repo)

`BOT_TOKEN`, `TURSO_DB_TOKEN` and `TELEGRAM_API_HASH` are shared by
all shard jobs: GitHub Actions secrets cannot be scoped to a single
job beyond the env mapping, so any shard job that runs with secrets
can read the same bot/DB tokens (only the Telegram session is
per-shard). A compromised shard exposes the bot and the whole ledger.
Mitigations in code: dry-run runs get NO secret values (every secret
env mapping is conditional on explicit `dry_run=false`; validate steps
have none), secrets exist only in the engine step's env, execute runs
`::add-mask::` every secret value first, NO log artifact is uploaded
(logs live only in Actions), and `cli.log()` redacts
token/session/secret patterns, long hex/base64, and hashes
captions/filenames/titles. Recommended follow-up (owner decision):
scoped tokens where providers allow (Turso token scoped to this one
database, dedicated bot), rotate on suspicion, and make the repo
private to remove public-log exposure. Until then treat every execute
run as holding full bot+DB credentials.

## Run locally / tests

```bash
cd deploy
# Dry-run, no env/network: empty live-read-required plan without a
# plan file; pending is never a baked-in constant.
PYTHONPATH=src python3 -m gori_deploy.cli --shard 0 --pilot 10
PYTHONPATH=src python3 -m gori_deploy.cli --plan-json plan.json
python3 connectivity_test.py --mode account --shard 0   # dry-run plan

# Full fake-based suite (no network, no secrets)
PYTHONPATH=src python3 -m unittest discover -s tests
# Focused: workflow guards, CLI, workers
PYTHONPATH=src python3 -m unittest tests.test_b5_b6 tests.test_cli \
    tests.test_workflow_and_workers
```

Exit codes: 0 ok/dry-run · 2 parked (head-of-line; other topics may
continue) · 3 loop alarm / fencing / lease lost / epoch mismatch ·
4 config (incl. missing epoch/confirm/env names).

## Quotas

- InstaBox egress: 100 GiB/month/account, ingress free; watching,
  downloading, seeks and torrent upload count on every route
  (tunnel/direct/VPN/VNC). Recheck live usage before quoting; the
  Single Dibakar account/box since 2026-12-27 (Prasan machine
  deleted); Admin egress meter is single-account live v24, no
  second-account secret step.
- Actions: one discovery job twice daily + manual waves; 45m budget
  per wave is the cost ceiling per run.
- Turso: lane-C triggers add one stats-row write per uploads write;
  FTS/topic_stats are maintained by the catalog supplement, not by
  hand. Future appends/discovery must repeat the supplement.
- Telegram: FloodWait is obeyed, never slept through silently
  (`flood_sleep_threshold=0`); pace/AIMD buckets are in the adapter.

## Rollback / freeze

1. **Freeze automation:** disable `discovery.yml` in Actions and set
   the cron Worker schedules to `[]`. Disable `migrate.yml` too if no
   wave may start. Site + ledger keep serving copied content.
2. **Workers:** redeploy the previous panel/cron version from
   Cloudflare version history. Never re-add the D1 binding or
   `PANEL_PASSWORD` — that reopens split-brain/auth doors.
3. **Lock stuck:** `dispatch_lock` self-expires in 600s. Manual clear
   only fenced by the token seen in `/status`, never blind.
4. **Data:** delete nothing until a ledger join identifies the
   keep-copy (site-linked wins). DB structure rollback is
   `turso/rollback.sql` / `turso/lane_c_rollback.sql` (see
   `turso/README.md`); sibling-collapse reversal needs the approved
   pre-migration export. Epoch changes are a new generation stamp,
   never an edit in place without a freeze.

## Held owner decisions

Placeholder retry (2 dead) · ssccourses phone retest
(login-while-asleep + playback; not "fully done" until it passes) ·
repo-private · held topics 141377-141379 mapping · discovery scope changes beyond
pilot 200 / twice-daily. Do not act on these unasked; do not restart
retired doors or schedules unasked.
