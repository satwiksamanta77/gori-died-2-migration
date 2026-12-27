# Gori died dispatch Workers — panel + cron

`panel.js` and `cron.js` are the Cloudflare Worker sources for the
fixed system. The cron Worker carries the system's only schedules —
**discovery dispatch at 02:30 and 14:30 UTC** — and the panel Worker
is dispatch-only for manual/panel migrate waves. Names only below,
never values.

Design in one paragraph: every dispatch door (panel Wave, cron tick,
`/trigger-now`, discovery tick) funnels into one `dispatchWave()` that
takes a single CAS `dispatch_lock` row in Turso before dispatching
GitHub `repository_dispatch`, with per-shard results recorded back
into the lock row. The engine (GitHub Actions) owns the ledger and
talks to Turso directly, so these Workers do **no ledger writes at
all** — the old bulk/claim doors return `410 gone`. No D1 binding, no
fallback store: missing `TURSO_URL` or a `meta.db_epoch` mismatch
refuses dispatch (fail closed). No `PANEL_PASSWORD` door: dispatch
requires the `ADMIN_PROXY_SECRET` header, presented server-side by the
ssc-api proxy; a browser never holds it. Epoch:
`EXPECTED_DB_EPOCH` = `gori-2026-12-23-1` on every surface.

## Schedules (current truth)

| Schedule (UTC) | Dispatches | Notes |
|---|---|---|
| `30 2 * * *` | `discovery.yml`, shard 0 | scan → apply → wave pilot 200 |
| `30 14 * * *` | `discovery.yml`, shard 0 | same |
| — | `migrate.yml` | **no schedule, ever**; panel/manual waves only |

These two discovery ticks are the only automation. Adding any other
schedule (e.g. a migrate cron) is a new owner decision, not a config
tweak. Freeze = schedules back to `[]` + disable `discovery.yml`
(Rollback below).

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
| `scheduled()` 02:30/14:30 UTC | cron trigger | discovery dispatch (shard 0, pilot 200 contract); refuses unless enabled; dry-run unless explicitly execute |
| `GET /health` | none | `{ok:true}` only |
| `POST /trigger-now` | `x-admin-secret` | same lock + epoch + active-run checks; "force" bypasses the cron interval only |
| anything else | — | `404` / `405` |

Both files share an identical duplicated core block (single-file
Workers, no build step). Keep the copies in sync; the test suite
asserts the key invariants in both. Do not edit one without the other.

## Bindings / secret names

Set per Worker in the Cloudflare dashboard (or wrangler secret);
values never go in this repo/folder.

| Name | Kind | panel | cron | Notes |
|---|---|---|---|---|
| `TURSO_URL` | secret/var | yes | yes | libsql:// or https:// Turso DB URL |
| `TURSO_DB_TOKEN` | secret | yes | yes | least privilege that can update `dispatch_lock` + read `meta` |
| `EXPECTED_DB_EPOCH` | var | yes | yes | `gori-2026-12-23-1`; must equal `meta.db_epoch`; mismatch = refuse |
| `GH_TOKEN_GORI` | secret | yes | yes | fine-grained PAT, this repo only, Actions + Contents, expiry set |
| `GH_REPO` | var | optional | optional | defaults to `satwiksamanta77/gori-died-2-migration` |
| `ADMIN_PROXY_SECRET` | secret | yes | yes | presented by ssc-api proxy / operator, constant-time compared |
| `CRON_ENABLED` | var | — | yes | `"true"` arms discovery ticks; unset/`false` = ticks refuse |
| `CRON_DRY_RUN` | var | — | optional | unset = dry-run; `"false"` only for real execute |
| `MIN_DISPATCH_INTERVAL_SEC` | var | — | optional | default 900; enforced in the lock CAS; invalid = refuse |

Bindings that must **not** exist (split-brain / extra doors): D1 `DB`,
`PANEL_PASSWORD`, `MIGRATE_KEY`, `GH_TOKEN_MOCK`, `MOCK_CF_TOKEN`,
`NEW_CHAT_ID` on the panel. `INSTABOX_API_KEY` belongs to the site's
auto-wake/egress surfaces, not to dispatch; the egress-meter secret is
still held by the owner.

## Turso schema this code assumes

Applied by `turso/migration.sql` (+ lane-C stats/FTS); see
`../turso/README.md`. If these do not exist, dispatch fails closed
with `db_error`:

- `meta(key, value)` containing `db_epoch` = `EXPECTED_DB_EPOCH`.
- `dispatch_lock(id=1, holder, fencing_token, expires_at,
  last_dispatch, last_shards, last_results)` — exactly one row.

## Rollback

- Fastest freeze: set cron schedules back to `[]`, unset
  `CRON_ENABLED`, and disable the `discovery.yml` workflow (and
  `migrate.yml` if no wave may start). Dispatch doors then cannot
  start runs even if called. The site keeps serving copied content.
- Worker rollback: redeploy the previous panel/cron version from
  Cloudflare version history. Do **not** re-add the D1 binding or
  `PANEL_PASSWORD` — that reopens the split-brain/auth doors.
- Lock stuck: self-expires in 600 s. Manual clear only fenced by the
  token seen in `/status`, never blind.
- Data rollback is the ledger join + `turso/rollback.sql` path in
  `../README-DEPLOY.md`, not anything in these Workers — they write
  only the lock row.

## Known limits (plain words)

- **204 ≠ run started.** Per-shard results record GitHub's dispatch
  acceptance, not run appearance; check Actions for the actual run.
- **Retry-missing-shards is manual.** Read `last_results`, re-dispatch
  only failed shards; nothing retries automatically.
- **Rate limiting is a stub** (in-isolate bucket); real per-IP
  limiting needs a Cloudflare rate-limiting rule.
- **No admin UI here.** Admin stays in ssccourses behind the ssc-api
  proxy; this panel is dispatch + status only.
