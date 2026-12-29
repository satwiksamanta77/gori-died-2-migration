# Gori died 2 — migration (fixed system)

Rescues closed topics from the protected source group **Gori died 2**
into the private destination group **My courses**, one file at a time,
in order, captions preserved. State lives in Turso; the site
(ssccourses) reads the same ledger and streams from the InstaBox box.

> **Status (2026-12-29): continuous backfill live (user-approved).**
> backfill.yml: shards 1-4 parallel, 5.5 h budget/run, no pilot cap,
> auto-chained next run until pending 0 (chain_state generation CAS,
> stop on complete/parked-only/2x no-progress; manual stop =
> backfill mode=disable). Shard 0 stays discovery-only so daily
> 08:00+20:00 IST discovery is never queued/cancelled. Marker-caption
> bug fixed 2026-12-29 (exact/blank captions, zero settled markers).
>
> **Status (2026-12-28): missing-topics fix live, automation re-enabled.**
> User decision: hard-skip ONLY 1, 37758, 37761, 93448, 105647, 141377;
> start 14 (120116, 120122, 124552, 125300, 129396, 130231, 132517,
> 133409, 138930, 139798, 141258, 141767 "Parmar mains re-uploaded",
> 141378, 141379) — all dest-created (123430–123443), allowed, audit 14.
> Dry-run volume: 6,775 media / 628.5 GB (125300 alone 476.6 GB), so
> backfill runs in bounded waves: ledger **done 68,571 / dead 2 /
> skipped 7,192 / pending 6,472** at re-enable, dup 0, catalog
> 36,363/98. Discovery+migrate active, CF cron `30 2,14 * * *` UTC,
> wave pilot 200/cycle. Admin topic Start gate ON (audit-first).
> Report: fixed-system/docs/MISSING-TOPICS-FIX-2026-12-27.md. The Prasan
> `gori-scan` machine was retired and deleted 2026-12-27 (account kept)
> after a 783-file hash-verified backup; everything box-side runs on
> the single Dibakar `gori-watch` box (bot-only hard gate, scan-tools
> disabled/flock-guarded, single Admin egress meter). The 6,064 duplicates the old October fleet created were
> deleted (excess 0); that fleet (`migrate.py`) is gone and must never
> run again. New source uploads are found by scheduled discovery
> (below), not by hand. Agents: read [`llms.txt`](llms.txt) first —
> it is the full system map. Operators: [`README-DEPLOY.md`](README-DEPLOY.md)
> is the runbook.

## How it runs now

```
Cloudflare cron Worker ── 02:30 + 14:30 UTC ──▶ discovery.yml (shard 0)
                                                  scan → apply → wave (pilot 200)
Panel (ssccourses admin) ── dispatch_lock ─────▶ migrate.yml (manual/panel waves)
Operator (break-glass) ─── workflow_dispatch ──▶ migrate / append-pratham / slots
        │                                              │
        ▼                                              ▼
   Turso ledger (epoch gori-2026-12-23-1)      Telegram source → destination
   intent-first, fencing, head-of-line,        download → re-upload,
   park-never-skip                             verify/adopt, album-safe
        │
        ▼
   Box catalog auto-supplement → ssccourses site (signed stream/download)
```

- **Discovery (daily automation):** the Cloudflare cron Worker
  dispatches `.github/workflows/discovery.yml` at **02:30 and 14:30
  UTC**. One shard-0 job: scan the source for new/changed eligible
  topics and messages (topic_policy: closed + allow_override=1 +
  start-listed open/held, hard-skip list excluded), apply the diff
  to the ledger (idempotent inserts; new topics auto-create dest +
  unskip, duplicate-guarded), then run a copy wave
  capped at **pilot 200**. Nothing else is scheduled.
- **Migrate waves:** `.github/workflows/migrate.yml` runs only when
  dispatched — by the panel Worker (behind the single Turso
  `dispatch_lock`) or manually by the operator. There is no migrate
  schedule; do not add one.
- **Manual doors:** `append-pratham.yml` (bounded shard-0 append wave,
  confirm `APPEND-PRATHAM`), `append-pratham-slots.yml` (placeholder-
  slot parallel append, default off), `verify-dest.yml` and
  `connectivity-test.yml` (read-only proofs). The one-off `pilot.yml`
  and `lane-a.yml` doors were retired 2026-12-27.
- **Epoch:** every execute surface asserts
  `vars.EXPECTED_DB_EPOCH` = `gori-2026-12-23-1` against
  `meta.db_epoch` before any claim (missing = exit 4, mismatch =
  exit 3) and the engine re-asserts in process. The epoch is never
  taken from a dispatch payload.

## Guarantees (why duplicates cannot refill)

Ledger-first intent · idempotency on `(topic_root, old_msg_id)` ·
exact-caption send (parse_mode=None; () is Telethon default markdown), verify/adopt by fingerprint (legacy marker recognised + clean-edited) before any retry · no blind
retry double-post · atomic ledger + cursor · lease fencing with
heartbeat (budget 45m < lease 60m < job timeout 55m) · strict
head-of-line: a missing/wrong-topic head **parks** the topic with a
reason and other topics continue — never skip, cursor never jumps a
hole · duplicate guard + loop breaker · closed-topic allowlist with
renamed mapping (identity is `topic_root`, renames only reported) ·
album atomicity (a grouped album defers whole, never splits) ·
FloodWait discipline (`flood_sleep_threshold=0`, AIMD buckets) ·
>2GB and undownloadable-head placeholder path (below).

**Placeholders:** only for an exact operator-approved head id after a
diag hang proof, or the slot flow. A placeholder is a hidden dead row
(`kind=placeholder`, site/catalog hide it) so order is preserved
without faking content. The 2 dead rows are exactly this: Pratham
64503 → dest 122637 and Up police 61252 → dest 122648 (source
`GetFile` hangs). Retrying them is an owner decision, held.

**Sessions:** one process = one shard = one Telegram session; each
Actions job receives only its own `TELEGRAM_SESSION_<n>`. Sessions are
exclusive — the same session running anywhere else risks
`AuthKeyDuplicated` and kills it. Shard 1's session was the retired
Prasan scanner's; that machine is deleted, so the session now lives
only as a GitHub secret and there is no scanner collision. Never run
two jobs on one session in parallel (job-level concurrency groups
`gori2-shard-<n>` / `gori2-shared` / `gori2-bot` / `gori2-turso`,
cancel-in-progress false, enforce this in Actions). **Box hard gate:**
the Dibakar streaming server is bot-only by default
(`GORI_WATCH_USER_SESSION_ENABLED=0`; a user session loads only with
an explicit dedicated single-holder session), and on-box scan-tools
are disabled, flock single-flight, and refuse a live probe while the
server bot is connected.

**Catalog:** after any append/discovery wave the box auto-supplements
its catalog from the ledger (topic stats / FTS / topic-bound signed
URLs). A wave that adds files without the supplement leaves them
stream-404 on the site — if supplement did not run, run it before
calling a wave done.

## Layout

```
.github/workflows/   discovery (scheduled via CF cron) · migrate
                     (manual/panel) · append-pratham · append-pratham-slots
                     · verify-dest · connectivity-test (last two read-only)
src/gori_fixed/      core engine: engine, ledger (SQLite reference),
                     guarantees, guard, flood_control, models, slots
src/gori_deploy/     cli (dry-run default), telethon_adapter,
                     turso_ledger, discovery, parallel_transfer, slot_cli
cloudflare/          panel.js + cron.js dispatch Workers (see its README)
turso/               applied migration SQL + rollback (kept in place;
                     tests reference these paths — see turso/README.md)
docs/reference/      retired simulation modules (panel/site/repair),
                     zero imports, kept for reference only
tests/               fake-based tests, no network, no secrets
connectivity_test.py read-only connectivity / diag-probe helper
llms.txt             agent-readable full system map — read first
```

## Secrets (names only; values never in this repo)

Per-shard session `TELEGRAM_SESSION_0` … `TELEGRAM_SESSION_4` (each job
gets exactly one). Shared: `TELEGRAM_API_ID`, `TELEGRAM_API_HASH`,
`OLD_CHAT_ID`, `NEW_CHAT_ID`, `BOT_TOKEN`, `TURSO_URL`,
`TURSO_DB_TOKEN`. Workers additionally: `ADMIN_PROXY_SECRET`,
`GH_TOKEN_GORI`, `EXPECTED_DB_EPOCH` (a variable, not a secret).
Dry-run runs receive **no** secret values (env mappings are conditional
on `dry_run=false`), no log artifact is uploaded, and `cli.log()`
redacts secrets/captions/filenames — this repo is public, assume every
log line is world-readable. See the shared-token risk note in
`README-DEPLOY.md`.

## Run / test locally

```bash
# Dry-run: no env, no network. Without --plan-json it prints an empty
# live-read-required plan (pending is a live Turso fact, not a constant).
PYTHONPATH=src python3 -m gori_deploy.cli --shard 0 --pilot 10
PYTHONPATH=src python3 -m gori_deploy.cli --plan-json plan.json --pilot 10

# Tests (fake-based, no network/secrets)
PYTHONPATH=src python3 -m unittest discover -s tests
PYTHONPATH=src python3 -m unittest tests.test_b5_b6 tests.test_cli
```

## Rollback / freeze

Fastest freeze, in order: **disable the discovery workflow** in
Actions, **set the cron Worker's schedules to `[]`**, then disable
`migrate` if a wave must not start at all. That stops all automation;
the ledger and site keep serving what is already copied. Details and
the data-rollback path are in `README-DEPLOY.md`.

## Held owner decisions

- Retry the 2 dead placeholders if/when the source hang clears.
- Phone retest of ssccourses (login-while-asleep, playback) — site is
  not called fully done until it passes on the owner's phone.
- Make this repo private (currently public; logs are redacted for it).
- Held topics 141377-141379 mapping decision.
- Quotas to watch: InstaBox egress 100 GiB/month/account (watching,
  downloading and torrent upload all count, on every route); GitHub
  Actions minutes per wave (45m budget); Turso row writes (one stats
  write per uploads write). Recheck live numbers before quoting them.
