// Gori died cron dispatch Worker -- DEPLOYED as gori-died-2-cron.
// Schedules are set by the coordinator in Cloudflare, not by this
// source file; deploying this source changes no schedule.
//
// Daily discovery design: schedules 02:30 + 14:30 UTC
// ("30 2,14 * * *") -> scheduled() -> runCronTick() ->
// dispatchDiscovery() -> repository_dispatch event_type "discovery",
// client_payload {dry_run} -> discovery.yml (scan/apply, then its
// shard-0 wave). The tick no longer dispatches migrate shards;
// panel dispatchWave (migrate) is unchanged.
//
// Gates, all fail-closed: schedules [] = no timer at all;
// scheduled() refuses unless CRON_ENABLED === "true"; dry-run
// unless CRON_DRY_RUN === "false" explicitly;
// MIN_DISPATCH_INTERVAL_SEC (21600 = 6h at deploy) is enforced
// inside the dispatch_lock CAS, so the two daily ticks cannot
// double-fire inside the window. Note the lock is shared: any
// door's dispatch writes last_dispatch, so a panel/trigger wave
// <6h before a tick suppresses that tick (interval_not_elapsed);
// the next tick fires once the interval has elapsed.
//
// Routes:
//   scheduled()       cron tick -> one discovery dispatch
//                     (holder "cron-discovery", shards recorded [0])
//   GET  /health      unauthenticated, {ok:true} only
//   POST /trigger-now admin secret header; body mode "discovery" |
//                     "migrate" (default "migrate"); bypasses the
//                     cron interval only, never lock/epoch/active
//   everything else   -> 404
//
// Live cron bindings include GITHUB_PAT + GITHUB_REPO (not
// GH_TOKEN_GORI/GH_REPO); the shared core accepts either name pair.
// See README.md in this folder for binding/secret NAMES and
// rollback (README deploy-state text predates deployment).
// ---------------------------------------------------------------------
// Shared dispatch core. This block is duplicated verbatim in panel.js
// and cron.js on purpose: each Worker deploys as ONE self-contained
// file with no build step, so there is no shared module to drift.
// Keep the two copies identical; tests assert the key invariants.
//
// Doors unified here (docs/PANEL_CRON_SITE_PATCHES.md sections 5, 10):
// panel Wave and /trigger-now mode=migrate go through dispatchWave();
// the cron tick and /trigger-now mode=discovery go through
// dispatchDiscovery(). Both take the single Turso dispatch_lock CAS
// before dispatching, so no two doors can dispatch at once.
// There is no second database and no fallback store: if TURSO_URL is
// missing or the DB epoch does not match, dispatch refuses (fail
// closed) instead of writing somewhere else.
// ---------------------------------------------------------------------

const GH_REPO_DEFAULT = "satwiksamanta77/gori-died-2-migration";
const GH_WORKFLOW_FILE = "migrate.yml";
const GH_DISCOVERY_WORKFLOW_FILE = "discovery.yml";
const GH_WORKFLOW_FILES = new Set(
  [GH_WORKFLOW_FILE, GH_DISCOVERY_WORKFLOW_FILE]);
const ACTIVE_RUN_STATUSES = new Set([
  "queued", "waiting", "pending", "requested", "in_progress",
]);
const LOCK_TTL_SECONDS = 600;
const FETCH_TIMEOUT_MS = 10000;

// --- pure helpers (exported for tests) -------------------------------

// Accept only a single shard digit 0-4, as number or string.
export function validateShard(value) {
  if (typeof value === "number" && Number.isInteger(value)
      && value >= 0 && value <= 4) return value;
  if (typeof value === "string" && /^[0-4]$/.test(value)) {
    return Number(value);
  }
  return null;
}

// Constant-time string compare; length difference is folded in and
// the loop always runs over the longer input.
export function constantTimeEqual(a, b) {
  const enc = new TextEncoder();
  const ba = enc.encode(String(a ?? ""));
  const bb = enc.encode(String(b ?? ""));
  let diff = ba.length ^ bb.length;
  const len = Math.max(ba.length, bb.length);
  for (let i = 0; i < len; i++) {
    diff |= (ba[i % Math.max(ba.length, 1)] ?? 0)
          ^ (bb[i % Math.max(bb.length, 1)] ?? 0);
  }
  return diff === 0 && ba.length > 0;
}

// The one dispatch lock. last_dispatch + holder + shard set are
// written INSIDE the CAS, before any GitHub dispatch, never after an
// unlocked read. Zero rows back = another door holds it (or the
// interval has not elapsed); do nothing.
//
// minIntervalSec is enforced INSIDE the CAS WHERE clause, against
// the last_dispatch the previous wave wrote in its own CAS. The cron
// tick passes MIN_DISPATCH_INTERVAL_SEC; manual admin doors (panel
// /dispatch, cron /trigger-now) pass 0, bypassing the interval only
// -- never the lock, epoch, or active-run checks. (This replaces a
// read-then-dispatch interval check two ticks could both pass, then
// dispatch back to back once the first released the lock.)
export function dispatchLockSql(minIntervalSec = 0) {
  const interval = Number.isFinite(minIntervalSec)
    && minIntervalSec > 0 ? Math.floor(minIntervalSec) : 0;
  // Interval 0 = manual door: no last_dispatch restriction at all
  // (a future last_dispatch from a DB clock step must not block the
  // admin door). The lock expiry CAS above still applies.
  const intervalClause = interval > 0
    ? "AND (last_dispatch IS NULL "
      + "OR last_dispatch <= unixepoch() - " + interval + ") "
    : "";
  return "UPDATE dispatch_lock SET holder = ?, "
    + "fencing_token = fencing_token + 1, "
    + "expires_at = unixepoch() + " + LOCK_TTL_SECONDS + ", "
    + "last_dispatch = unixepoch(), last_shards = ? "
    + "WHERE id = 1 AND expires_at <= unixepoch() "
    + intervalClause
    + "RETURNING fencing_token";
}

// Fenced record/release + state read, as exported pure SQL builders
// so tests execute the Workers' actual statements against the
// migrated schema instead of a copied string.
export function recordDispatchResultsSql() {
  return "UPDATE dispatch_lock SET last_results = ? "
    + "WHERE id = 1 AND holder = ? AND fencing_token = ?";
}

export function releaseDispatchLockSql() {
  return "UPDATE dispatch_lock SET expires_at = unixepoch() "
    + "WHERE id = 1 AND holder = ? AND fencing_token = ?";
}

export function readDispatchStateSql() {
  return "SELECT holder, fencing_token, expires_at, last_dispatch, "
    + "last_shards, last_results FROM dispatch_lock WHERE id = 1";
}

// Cursor for status reads only ever moves forward: a client echoing
// an older cursor can never rewind the reported position.
export function monotonicCursor(clientCursor, serverCursor) {
  const c = Number.isFinite(clientCursor) ? clientCursor : 0;
  const s = Number.isFinite(serverCursor) ? serverCursor : 0;
  return Math.max(c, s);
}

// --- structured errors (never leak secret values or upstream bodies) -

class DispatchError extends Error {
  constructor(code, status, message) {
    super(message);
    this.code = code;
    this.status = status;
  }
}

function jsonResponse(body, status = 200) {
  return new Response(JSON.stringify(body), {
    status,
    headers: {
      "content-type": "application/json",
      "cache-control": "private, no-store",
      "x-content-type-options": "nosniff",
      "x-frame-options": "DENY",
    },
  });
}

function errorResponse(err) {
  if (err instanceof DispatchError) {
    return jsonResponse({ ok: false, error: err.code, detail: err.message },
      err.status);
  }
  // Unknown failure: generic body, no stack, no env, no upstream text.
  return jsonResponse({ ok: false, error: "internal" }, 500);
}

// --- Turso HTTP (single store, epoch-asserted) ------------------------

function typedArg(value) {
  if (value === null || value === undefined) return { type: "null" };
  if (typeof value === "number" && Number.isInteger(value)) {
    return { type: "integer", value: String(value) };
  }
  return { type: "text", value: String(value) };
}

function cellValue(cell) {
  if (!cell || cell.type === "null") return null;
  if (cell.type === "integer") return Number(cell.value);
  return cell.value;
}

// One statement per call over the Turso pipeline HTTP API.
// Returns rows as arrays of plain values.
async function tursoExecute(env, sql, args = []) {
  if (!env.TURSO_URL || !env.TURSO_DB_TOKEN) {
    throw new DispatchError("db_not_configured", 503,
      "TURSO_URL/TURSO_DB_TOKEN missing; refusing (no fallback store)");
  }
  const base = String(env.TURSO_URL).replace(/\/+$/, "")
    .replace(/^libsql:\/\//, "https://");
  let res;
  try {
    res = await fetch(base + "/v2/pipeline", {
      method: "POST",
      headers: {
        "authorization": "Bearer " + env.TURSO_DB_TOKEN,
        "content-type": "application/json",
      },
      body: JSON.stringify({
        requests: [
          { type: "execute",
            stmt: { sql, args: args.map(typedArg) } },
          { type: "close" },
        ],
      }),
      signal: AbortSignal.timeout(FETCH_TIMEOUT_MS),
    });
  } catch {
    throw new DispatchError("db_unreachable", 503, "Turso fetch failed");
  }
  if (!res.ok) {
    throw new DispatchError("db_error", 503,
      "Turso HTTP " + res.status);
  }
  const data = await res.json().catch(() => null);
  const first = data && Array.isArray(data.results) ? data.results[0] : null;
  if (!first || first.type === "error") {
    throw new DispatchError("db_error", 503, "Turso statement failed");
  }
  const rows = first.response && first.response.result
    ? first.response.result.rows : [];
  return rows.map((row) => row.map(cellValue));
}

// Refuse to dispatch against the wrong database generation. The epoch
// lives in meta.db_epoch (written by the Turso migration); the Worker
// expects EXPECTED_DB_EPOCH. Either missing = refuse, fail closed.
async function assertEpoch(env) {
  const expected = env.EXPECTED_DB_EPOCH;
  if (!expected) {
    throw new DispatchError("epoch_not_configured", 503,
      "EXPECTED_DB_EPOCH missing; refusing to dispatch");
  }
  const rows = await tursoExecute(env,
    "SELECT value FROM meta WHERE key = 'db_epoch'");
  const actual = rows.length ? String(rows[0][0]) : null;
  if (actual !== String(expected)) {
    throw new DispatchError("epoch_mismatch", 503,
      "db_epoch mismatch; refusing to dispatch");
  }
}

// --- dispatch lock -----------------------------------------------------

async function acquireDispatchLock(env, holder, shards,
    minIntervalSec = 0) {
  const rows = await tursoExecute(env,
    dispatchLockSql(minIntervalSec), [holder, shards.join(",")]);
  if (!rows.length) return null; // held, or interval not elapsed
  return { holder, fencingToken: rows[0][0] };
}

async function recordDispatchResults(env, lock, results) {
  await tursoExecute(env, recordDispatchResultsSql(),
    [JSON.stringify(results), lock.holder, lock.fencingToken]);
}

async function releaseDispatchLock(env, lock) {
  // Fenced release: only the current holder can free the lock early.
  // last_dispatch stays, so interval suppression still applies.
  await tursoExecute(env, releaseDispatchLockSql(),
    [lock.holder, lock.fencingToken]);
}

async function readDispatchState(env) {
  const rows = await tursoExecute(env, readDispatchStateSql());
  if (!rows.length) return null;
  const [holder, fencingToken, expiresAt, lastDispatch, lastShards,
    lastResults] = rows[0];
  return { holder, fencingToken, expiresAt, lastDispatch,
    lastShards, lastResults };
}

// --- GitHub ------------------------------------------------------------

// Live binding names differ per Worker: panel has GH_TOKEN_GORI,
// cron has GITHUB_PAT (secret) + GITHUB_REPO (plain). Accept either
// name pair in both files so the shared core stays identical;
// neither token set = refuse (fail closed). GH_TOKEN_GORI wins if
// both are set.
function githubRepo(env) {
  return env.GH_REPO || env.GITHUB_REPO || GH_REPO_DEFAULT;
}

function githubHeaders(env) {
  const token = env.GH_TOKEN_GORI || env.GITHUB_PAT;
  if (!token) {
    throw new DispatchError("github_not_configured", 503,
      "GH_TOKEN_GORI/GITHUB_PAT missing; refusing to dispatch");
  }
  return {
    "authorization": "Bearer " + token,
    "accept": "application/vnd.github+json",
    "x-github-api-version": "2022-11-28",
    "user-agent": "gori-died-dispatch-worker",
  };
}

// Count active runs of one workflow file (migrate.yml by default,
// discovery.yml for the discovery door), paginating fully. The old
// per_page=30 first-page check missed waiting/pending runs and let a
// stale queued run wake up as an extra wave. Unknown workflow file
// = refuse, so a caller typo cannot check the wrong workflow and
// dispatch anyway.
async function countActiveRuns(env,
    workflowFile = GH_WORKFLOW_FILE) {
  if (!GH_WORKFLOW_FILES.has(workflowFile)) {
    throw new DispatchError("github_not_configured", 503,
      "unknown workflow file; refusing to dispatch");
  }
  const repo = githubRepo(env);
  const headers = githubHeaders(env);
  let active = 0;
  for (let page = 1; page <= 10; page++) {
    const url = "https://api.github.com/repos/" + repo
      + "/actions/workflows/" + workflowFile
      + "/runs?per_page=100&page=" + page;
    let res;
    try {
      res = await fetch(url, {
        headers,
        signal: AbortSignal.timeout(FETCH_TIMEOUT_MS),
      });
    } catch {
      throw new DispatchError("github_unreachable", 503,
        "GitHub runs fetch failed");
    }
    if (!res.ok) {
      throw new DispatchError("github_error", 503,
        "GitHub runs HTTP " + res.status);
    }
    const data = await res.json().catch(() => null);
    const runs = data && Array.isArray(data.workflow_runs)
      ? data.workflow_runs : [];
    for (const run of runs) {
      if (ACTIVE_RUN_STATUSES.has(run.status)) active++;
    }
    if (runs.length < 100) return active;
  }
  // More than 1000 recent runs: cannot prove quiescence, fail closed.
  throw new DispatchError("github_error", 503,
    "too many workflow runs to verify active set");
}

async function dispatchShard(env, shard, opts) {
  const repo = githubRepo(env);
  const headers = { ...githubHeaders(env),
    "content-type": "application/json" };
  let res;
  try {
    res = await fetch(
      "https://api.github.com/repos/" + repo + "/dispatches", {
        method: "POST",
        headers,
        body: JSON.stringify({
          event_type: "migrate",
          client_payload: {
            shard: String(shard),
            dry_run: opts.dryRun,
            pilot: String(opts.pilot),
            topic: opts.topic === null ? "" : String(opts.topic),
          },
        }),
        signal: AbortSignal.timeout(FETCH_TIMEOUT_MS),
      });
  } catch {
    return { shard, ok: false, status: 0, error: "fetch_failed" };
  }
  // 204 = accepted by GitHub, NOT proof a run started (a disabled
  // workflow silently drops it). Run-appearance polling is a
  // deploy-time gap; see cloudflare/README.md.
  return { shard, ok: res.status === 204, status: res.status };
}

// --- the one wave path every door uses ---------------------------------
// opts: { holder, shards, dryRun, pilot, topic, minIntervalSec? }
// minIntervalSec defaults to 0 (manual doors bypass interval only);
// the cron tick passes its configured interval, enforced in the CAS.
// Returns a plain result object; throws DispatchError on config/epoch/
// upstream failures (fail closed, nothing dispatched).
async function dispatchWave(env, opts) {
  await assertEpoch(env);
  const minIntervalSec = opts.minIntervalSec || 0;
  const lock = await acquireDispatchLock(
    env, opts.holder, opts.shards, minIntervalSec);
  if (!lock) {
    // Classify for the caller only (never a gate): a fresh
    // last_dispatch means the CAS interval refused this wave.
    let reason = "lock_held";
    if (minIntervalSec > 0) {
      const state = await readDispatchState(env).catch(() => null);
      if (state && state.lastDispatch
          && Math.floor(Date.now() / 1000) - state.lastDispatch
            < minIntervalSec) {
        reason = "interval_not_elapsed";
      }
    }
    return { dispatched: false, reason, results: [] };
  }
  try {
    const active = await countActiveRuns(env);
    if (active > 0) {
      const results = opts.shards.map((shard) => ({
        shard, ok: false, status: 0, error: "active_run_exists",
      }));
      await recordDispatchResults(env, lock, results);
      return { dispatched: false, reason: "active_run_exists",
        active, results };
    }
    const results = [];
    for (const shard of opts.shards) {
      // Per-shard result recorded even if a later shard throws, so a
      // retry can send only the missing shards (read last_results).
      results.push(await dispatchShard(env, shard, opts));
    }
    await recordDispatchResults(env, lock, results);
    return {
      dispatched: results.some((r) => r.ok),
      dry_run: opts.dryRun,
      results,
    };
  } finally {
    // Best-effort fenced release; expiry (600s) is the backstop.
    await releaseDispatchLock(env, lock).catch(() => {});
  }
}

// --- the discovery door (daily cron tick) ------------------------------
// One repository_dispatch "discovery" with payload {dry_run} only;
// discovery.yml owns scan/apply and its own shard-0 wave. Same
// epoch + dispatch_lock CAS + active-run discipline as dispatchWave,
// but the active check is against discovery.yml: an active migrate
// run does not block discovery and vice versa (the lock still
// serializes the dispatch moments themselves). Recorded as shards
// [0] so the lock row / status shape is unchanged.
async function dispatchDiscoveryEvent(env, dryRun) {
  const repo = githubRepo(env);
  const headers = { ...githubHeaders(env),
    "content-type": "application/json" };
  let res;
  try {
    res = await fetch(
      "https://api.github.com/repos/" + repo + "/dispatches", {
        method: "POST",
        headers,
        body: JSON.stringify({
          event_type: "discovery",
          client_payload: { dry_run: dryRun },
        }),
        signal: AbortSignal.timeout(FETCH_TIMEOUT_MS),
      });
  } catch {
    return { shard: 0, mode: "discovery", ok: false, status: 0,
      error: "fetch_failed" };
  }
  // 204 = accepted by GitHub, NOT proof a run started (see
  // dispatchShard). Run-appearance polling is a deploy-time gap.
  return { shard: 0, mode: "discovery",
    ok: res.status === 204, status: res.status };
}

// opts: { holder?, dryRun, minIntervalSec? } -- holder defaults to
// "cron-discovery"; dryRun is dry-run unless exactly false;
// minIntervalSec defaults to 0 (manual door bypasses interval only),
// the cron tick passes its configured interval, enforced in the CAS.
// Throws DispatchError on config/epoch/upstream failures (fail
// closed, nothing dispatched).
export async function dispatchDiscovery(env, opts) {
  await assertEpoch(env);
  const holder = opts.holder || "cron-discovery";
  const dryRun = opts.dryRun !== false;
  const minIntervalSec = opts.minIntervalSec || 0;
  const lock = await acquireDispatchLock(
    env, holder, [0], minIntervalSec);
  if (!lock) {
    // Classify for the caller only (never a gate), as dispatchWave.
    let reason = "lock_held";
    if (minIntervalSec > 0) {
      const state = await readDispatchState(env).catch(() => null);
      if (state && state.lastDispatch
          && Math.floor(Date.now() / 1000) - state.lastDispatch
            < minIntervalSec) {
        reason = "interval_not_elapsed";
      }
    }
    return { dispatched: false, mode: "discovery", reason,
      results: [] };
  }
  try {
    const active = await countActiveRuns(
      env, GH_DISCOVERY_WORKFLOW_FILE);
    if (active > 0) {
      const results = [{ shard: 0, mode: "discovery", ok: false,
        status: 0, error: "active_run_exists" }];
      await recordDispatchResults(env, lock, results);
      return { dispatched: false, mode: "discovery",
        reason: "active_run_exists", active, results };
    }
    const result = await dispatchDiscoveryEvent(env, dryRun);
    await recordDispatchResults(env, lock, [result]);
    return {
      dispatched: result.ok,
      mode: "discovery",
      dry_run: dryRun,
      shards: [0],
      results: [result],
    };
  } finally {
    // Best-effort fenced release; expiry (600s) is the backstop.
    await releaseDispatchLock(env, lock).catch(() => {});
  }
}

// --- admin auth + rate-limit stub ---------------------------------------
// One admin secret name: ADMIN_PROXY_SECRET (the existing binding).
// There is no human-password door into dispatch: the ssccourses admin
// UI reaches this Worker through the ssc-api proxy, which presents
// this secret server-side. A browser never holds it.
function requireAdmin(request, env) {
  // ssc-api proxy presents x-admin-proxy-secret (live contract);
  // x-admin-secret kept as alias. Same ADMIN_PROXY_SECRET binding.
  const presented = request.headers.get("x-admin-secret")
    || request.headers.get("x-admin-proxy-secret") || "";
  const expected = env.ADMIN_PROXY_SECRET || "";
  if (!expected || !constantTimeEqual(presented, expected)) {
    throw new DispatchError("unauthorized", 401, "admin auth required");
  }
}

// Isolate-local stub only. Real limiting must be a Cloudflare rate
// limiting rule/binding at deploy time (see README gaps); this stops
// a naive burst inside one isolate and nothing more.
const rateBuckets = new Map();
function rateLimitStub(request, limit = 10, windowMs = 60000) {
  const ip = request.headers.get("cf-connecting-ip") || "unknown";
  const now = Date.now();
  const bucket = (rateBuckets.get(ip) || [])
    .filter((t) => now - t < windowMs);
  if (bucket.length >= limit) {
    throw new DispatchError("rate_limited", 429, "too many requests");
  }
  bucket.push(now);
  rateBuckets.set(ip, bucket);
}

// Validate a dispatch request body: allowlist fields only, dry-run
// unless execute is explicit (dry_run === false), pilot/topic bounded.
function parseDispatchBody(body) {
  if (!body || typeof body !== "object" || Array.isArray(body)) {
    throw new DispatchError("bad_request", 400, "JSON object required");
  }
  const allowed = new Set(["shard", "shards", "dry_run", "pilot", "topic"]);
  for (const key of Object.keys(body)) {
    if (!allowed.has(key)) {
      throw new DispatchError("bad_request", 400,
        "unknown field: " + key);
    }
  }
  let rawShards;
  if (Array.isArray(body.shards)) rawShards = body.shards;
  else if (body.shard !== undefined) rawShards = [body.shard];
  else rawShards = [0, 1, 2, 3, 4];
  if (!rawShards.length || rawShards.length > 5) {
    throw new DispatchError("bad_request", 400, "shards must be 1-5");
  }
  const shards = [];
  for (const raw of rawShards) {
    const shard = validateShard(raw);
    if (shard === null) {
      throw new DispatchError("bad_request", 400, "invalid shard");
    }
    if (!shards.includes(shard)) shards.push(shard);
  }
  if (body.dry_run !== undefined && typeof body.dry_run !== "boolean") {
    throw new DispatchError("bad_request", 400,
      "dry_run must be boolean");
  }
  const dryRun = body.dry_run !== false; // execute only when explicit
  let pilot = 0;
  if (body.pilot !== undefined) {
    if (!Number.isInteger(body.pilot) || body.pilot < 0
        || body.pilot > 100000) {
      throw new DispatchError("bad_request", 400, "invalid pilot");
    }
    pilot = body.pilot;
  }
  let topic = null;
  if (body.topic !== undefined && body.topic !== null
      && body.topic !== "") {
    const t = String(body.topic);
    if (!/^[0-9]{1,12}$/.test(t)) {
      throw new DispatchError("bad_request", 400, "invalid topic");
    }
    topic = t;
  }
  return { shards, dryRun, pilot, topic };
}

// --- cron tick + trigger door ------------------------------------------

export async function runCronTick(env) {
  if (env.CRON_ENABLED !== "true") {
    return { dispatched: false, reason: "cron_disabled" };
  }
  const minInterval = Number(env.MIN_DISPATCH_INTERVAL_SEC || 900);
  if (!Number.isFinite(minInterval) || minInterval < 0) {
    // A garbage interval must not silently become "no interval".
    throw new DispatchError("interval_not_configured", 503,
      "MIN_DISPATCH_INTERVAL_SEC invalid; refusing to dispatch");
  }
  // No read-then-dispatch interval check here: the interval is
  // enforced inside the dispatch_lock CAS (dispatchLockSql), against
  // the last_dispatch written by the previous wave's CAS, so two
  // ticks can never both pass and dispatch back to back. A refused
  // tick writes nothing, so it cannot push the next wave out.
  // dispatchDiscovery also asserts the epoch before taking the
  // lock, and checks active discovery.yml runs (not migrate.yml).
  return dispatchDiscovery(env, {
    holder: "cron-discovery",
    dryRun: env.CRON_DRY_RUN !== "false",
    minIntervalSec: minInterval,
  });
}

// /trigger-now body: optional mode "discovery" | "migrate"
// (default "migrate", the pre-discovery behaviour). Discovery mode
// accepts dry_run only -- shard/shards/pilot/topic have no meaning
// there and are refused rather than silently ignored, so an
// operator cannot believe a pilot/topic bound applied. Migrate
// mode keeps the shared parseDispatchBody allowlist unchanged.
export function parseTriggerBody(body) {
  if (!body || typeof body !== "object" || Array.isArray(body)) {
    throw new DispatchError("bad_request", 400, "JSON object required");
  }
  const mode = body.mode === undefined ? "migrate" : body.mode;
  if (mode !== "discovery" && mode !== "migrate") {
    throw new DispatchError("bad_request", 400,
      'mode must be "discovery" or "migrate"');
  }
  const { mode: _mode, ...rest } = body;
  if (mode === "discovery") {
    for (const key of Object.keys(rest)) {
      if (key !== "dry_run") {
        throw new DispatchError("bad_request", 400,
          "field not allowed for discovery mode: " + key);
      }
    }
    if (rest.dry_run !== undefined
        && typeof rest.dry_run !== "boolean") {
      throw new DispatchError("bad_request", 400,
        "dry_run must be boolean");
    }
    return { mode, dryRun: rest.dry_run !== false };
  }
  return { mode, ...parseDispatchBody(rest) };
}

async function handleCronFetch(request, env) {
  const url = new URL(request.url);
  if (url.pathname === "/health" && request.method === "GET") {
    return jsonResponse({ ok: true });
  }
  if (url.pathname === "/trigger-now" && request.method === "POST") {
    rateLimitStub(request);
    requireAdmin(request, env);
    const body = await request.json().catch(() => ({}));
    const parsed = parseTriggerBody(body ?? {});
    // Manual door: same lock, active-run check and epoch assert as
    // cron; bypasses the cron interval only (minIntervalSec 0).
    // Holder names the door+mode in /status; the scheduled tick
    // itself is "cron-discovery".
    const result = parsed.mode === "discovery"
      ? await dispatchDiscovery(env, {
          holder: "trigger-now-discovery",
          dryRun: parsed.dryRun,
        })
      : await dispatchWave(env, {
          holder: "trigger-now",
          shards: parsed.shards,
          dryRun: parsed.dryRun,
          pilot: parsed.pilot,
          topic: parsed.topic,
        });
    return jsonResponse({ ok: true, ...result },
      result.dispatched || result.reason ? 200 : 502);
  }
  if (url.pathname === "/health" || url.pathname === "/trigger-now") {
    return jsonResponse({ ok: false, error: "method_not_allowed" }, 405);
  }
  return jsonResponse({ ok: false, error: "not_found" }, 404);
}

export default {
  async fetch(request, env) {
    try {
      return await handleCronFetch(request, env);
    } catch (err) {
      return errorResponse(err);
    }
  },
  async scheduled(event, env, ctx) {
    // Errors are logged as codes only; a failed tick dispatches
    // nothing and the next tick retries through the same lock.
    ctx.waitUntil(runCronTick(env).catch((err) => {
      console.log("cron tick refused:",
        err instanceof DispatchError ? err.code : "internal");
    }));
  },
};
