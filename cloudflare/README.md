# Gori died dispatch Workers — deploy-later source, NOT deployed

`panel.js` and `cron.js` in this folder are ready-to-deploy-later
Cloudflare Worker source for the fixed system. Nothing here is live:
no Worker was deployed, no schedule was set, no secret was read or
written while building this. Names only below, never values.

Design in one paragraph: there are three dispatch doors (panel Wave,
cron tick, `/trigger-now`) and they all funnel into one
`dispatchWave()` that takes a single CAS `dispatch_lock` row in Turso
before dispatching GitHub `repository_dispatch` type `migrate`, one
dispatch per shard, with per-shard results recorded back into the lock
row. The engine (GitHub Actions) owns the ledger and talks to Turso
directly, so these Workers do **no ledger writes at all** — the old
bulk/claim doors return `410 gone` instead of being patched. There is
no D1 binding and no fallback store: missing `TURSO_URL` or a
`meta.db_epoch` mismatch refuses dispatch (fail closed). There is no
`PANEL_PASSWORD` door: dispatch requires the `ADMIN_PROXY_SECRET`
header, presented server-side by the ssc-api proxy; a browser never
holds it.

## Routes

### panel.js (dispatch-only panel)

| Route | Auth | Behaviour |
|---|---|---|
| `GET /health` | none | `{ok:true}` only — no state, no counts, no epoch |
| `POST /dispatch` | `x-admin-secret` | body `{shard\|shards, dry_run, pilot, topic}` allowlist-validated; dry-run unless `dry_run:false` explicit; one lock wave |
| `GET /status?cursor=N` | `x-admin-secret` | lock holder/expiry, `last_dispatch`, `last_shards`, `last_results`; cursor monotonic (never rewinds) |
| `POST /api/bulk`, `/api/claim`, `/bulk`, `/claim`, `/api/update`, `/api/heartbeat`, `/api/release` | — | `410 gone` (engine owns the ledger) |
| anything else | — | `404` / `405` |

### cron.js

| Route | Auth | Behaviour |
|---|---|---|
| `scheduled()` | cron trigger | refuses unless `CRON_ENABLED="true"`; dry-run unless `CRON_DRY_RUN="false"`; min-interval enforced inside the dispatch_lock CAS against `last_dispatch` (no read-then-dispatch); all 5 shards, one lock wave |
| `GET /health` | none | `{ok:true}` only |
| `POST /trigger-now` | `x-admin-secret` | same lock + epoch + active-run checks as cron; "force" bypasses the cron interval only |
| anything else | — | `404` / `405` |

Both files share an identical duplicated core block (single-file
Workers, no build step). Keep the copies in sync; the test suite
asserts the key invariants in both.

## Bindings / secret names to set at deploy time

Set these per Worker in the Cloudflare dashboard (or wrangler secret);
values never go in this repo/folder.

| Name | Kind | panel | cron | Notes |
|---|---|---|---|---|
| `TURSO_URL` | secret/var | yes | yes | libsql:// or https:// Turso DB URL |
| `TURSO_DB_TOKEN` | secret | yes | yes | DB token for the `ssc` database, least privilege that can update `dispatch_lock` + read `meta` |
| `EXPECTED_DB_EPOCH` | var | yes | yes | must equal `meta.db_epoch` written by the Turso migration; mismatch = refuse |
| `GH_TOKEN_GORI` | secret | yes | yes | fine-grained PAT, this repo only, Actions + Contents, expiry set (public-repo crown jewel — see patch doc §14 W1) |
| `GH_REPO` | var | optional | optional | defaults to `satwiksamanta77/gori-died-2-migration` |
| `ADMIN_PROXY_SECRET` | secret | yes | yes | existing binding name; presented by ssc-api proxy / operator, constant-time compared |
| `CRON_ENABLED` | var | — | yes | leave unset/`false` while frozen; `"true"` only at unfreeze |
| `CRON_DRY_RUN` | var | — | optional | unset = dry-run waves; `"false"` only for real execute waves |
| `MIN_DISPATCH_INTERVAL_SEC` | var | — | optional | default 900; cron tick only, enforced in the lock CAS; invalid value = refuse |

Bindings to **remove** from the live Workers at deploy time (split-brain
and extra doors, patch doc §10/§13 T5, §9 P13/P14): the D1 `DB`
binding, `PANEL_PASSWORD`, `MIGRATE_KEY`, `GH_TOKEN_MOCK`,
`MOCK_CF_TOKEN`, `INSTABOX_API_KEY`, `NEW_CHAT_ID` (panel does not need
chat ids). Decommission or redirect `gori-died-2-panel-v2` so only one
panel artifact exists.

## Turso schema this code assumes

Created by the Turso migration step (separate approval, not done
here). If these do not exist, dispatch fails closed with `db_error`:

- `meta(key, value)` containing `db_epoch` = `EXPECTED_DB_EPOCH`.
- `dispatch_lock(id=1, holder, fencing_token, expires_at,
  last_dispatch, last_shards, last_results)` — exactly one row, id 1,
  `expires_at` initialised in the past so the first CAS can take it.

## Deploy order while frozen

Everything stays frozen through all of this; nothing dispatches.

1. Turso migration applied + epoch row written (separate approval),
   `dispatch_lock` row seeded.
2. Deploy `panel.js` and `cron.js` with the bindings above.
   **Cron schedules stay `[]`** — do not add a cron trigger. Verify in
   the dashboard that schedules are still `[]` after deploy.
3. Remove the dead bindings listed above; retire panel-v2.
4. Smoke while frozen: `GET /health` = `{ok:true}` on both;
   `POST /dispatch` without admin header = 401; with admin header and
   `dry_run:true`, one shard — this dispatches into the still-disabled
   GitHub workflow, so expect a recorded 204 with no run (see gaps);
   confirm `last_results` recorded and the lock released.
5. Workflow YAML pushed (separate approval) with action SHAs pinned,
   workflow still `disabled_manually`.
6. One-shard proof per runbook. Only then: user enables the workflow
   manually, one manual shard, watch, then set `CRON_ENABLED="true"`
   + cron schedule last.

## ⚠ Schedules warning

Cron `schedules` must remain `[]` until the unfreeze step. Adding a
schedule (e.g. `*/10 * * * *`) is what arms the timer; `CRON_ENABLED`
is a second gate, not a substitute for keeping schedules empty while
frozen. If a schedule ever appears unexpectedly, remove it first,
then investigate — do not just flip `CRON_ENABLED`.

## Gaps vs the live panel (honest list)

- **No admin UI here.** The live panel serves pages/progress/search;
  in the fixed system the admin UI stays in ssccourses behind the
  ssc-api proxy, and this panel is dispatch + status only. Anything
  the old panel UI did beyond dispatch (progress, search, setallow,
  repair buttons) must be confirmed present in ssccourses/ssc-api
  before the old panel is retired — not verified by this task.
- **204 ≠ run started.** Per-shard results record GitHub's dispatch
  acceptance; bounded run-appearance polling + alarm (patch doc §10
  C3/W6) is not implemented. While the workflow is disabled,
  dispatches are silently dropped by GitHub — the smoke in step 4
  above proves recording, not execution.
- **Rate limiting is a stub.** In-isolate bucket only; real per-IP
  limiting needs a Cloudflare rate-limiting rule/binding at deploy.
- **Retry-missing-shards is manual.** Results are recorded in
  `last_results`; re-dispatching only failed shards is an operator
  action (read status, dispatch those shards), not automatic.
- **No quota/recount/sample/bridge-ping.** Old cron side jobs are not
  ported; if still wanted they belong in the engine or a separate
  read-only job, inside the lock, at most once per tick.
- **Turso HTTP shape assumed.** `/v2/pipeline` execute + `RETURNING`
  over HTTP must be proven against a scratch DB before deploy; this
  code was only syntax/smoke tested locally, never run against Turso
  or GitHub.
- **Action SHA pinning** for the workflow is still a placeholder
  (`MUST-PIN-BEFORE-PUSH`); see the workflow header.

## Rollback

- Fastest freeze: set cron schedules back to `[]`, set
  `CRON_ENABLED` unset, and have the user disable the GitHub workflow.
  Dispatch doors then cannot start runs even if called.
- Worker rollback: redeploy the previous panel/cron version from
  Cloudflare version history. Do **not** re-add the D1 binding or
  `PANEL_PASSWORD` as part of a rollback — that reopens the
  split-brain/auth doors this design removes; if the old panel must
  return temporarily, treat it as a fresh freeze incident, not a
  rollback step.
- Lock stuck: it self-expires in 600 s. Manual clear only with the
  fencing token checked (`UPDATE dispatch_lock SET expires_at =
  unixepoch() WHERE id=1 AND fencing_token=<seen in /status>`), never
  blind.
- Data rollback is the pre-migration Turso export (runbook), not
  anything in these Workers — they write only the lock row.
