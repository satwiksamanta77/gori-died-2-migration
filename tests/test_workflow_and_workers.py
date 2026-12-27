"""Text-assertion tests for the deploy layer: workflow YAML, Workers,
requirements, README. Local only -- no network, no secrets, no deploy.

Run: cd deploy && PYTHONPATH=src python3 -m unittest discover \
         -s tests -p 'test_workflow_and_workers.py' -v
"""
import json
import re
import shutil
import sqlite3
import subprocess
import sys
import tempfile
import unittest
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent.parent / "src"))

DEPLOY = Path(__file__).resolve().parent.parent
WORKFLOW = DEPLOY / ".github" / "workflows" / "migrate.yml"
REQUIREMENTS = DEPLOY / "requirements.txt"
PANEL = DEPLOY / "cloudflare" / "panel.js"
CRON = DEPLOY / "cloudflare" / "cron.js"
README = DEPLOY / "cloudflare" / "README.md"


def read(path):
    return path.read_text(encoding="utf-8")


def job_blocks(yaml_text):
    """Split the jobs: section into {shard_n: block_text} by job header."""
    blocks = {}
    parts = re.split(r"(?m)^  shard-([0-4]):\s*$", yaml_text)
    # parts: [prefix, '0', body0, '1', body1, ...]
    for i in range(1, len(parts), 2):
        blocks[int(parts[i])] = parts[i + 1]
    return blocks


def run_blocks(yaml_text):
    """Extract literal block scalars following `run: |` lines."""
    lines = yaml_text.splitlines()
    blocks, current, indent = [], None, None
    for line in lines:
        m = re.match(r"^(\s*)run: \|\s*$", line)
        if m:
            indent = len(m.group(1))
            current = []
            blocks.append(current)
            continue
        if current is not None:
            if line.strip() and (len(line) - len(line.lstrip())) <= indent:
                current = None
            else:
                current.append(line)
    return ["\n".join(b) for b in blocks]


class TestWorkflow(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.yaml = read(WORKFLOW)
        cls.jobs = job_blocks(cls.yaml)

    def test_triggers_only_dispatch_no_schedule(self):
        self.assertIn("repository_dispatch:", self.yaml)
        self.assertIn("types: [migrate]", self.yaml)
        self.assertIn("workflow_dispatch:", self.yaml)
        self.assertNotRegex(self.yaml, r"(?m)^\s*schedule:")
        self.assertNotIn("pull_request_target", self.yaml)
        self.assertNotIn("cron:", self.yaml)

    def test_inputs_and_dry_run_default_true(self):
        for name in ("shard:", "dry_run:", "pilot:", "topic:"):
            self.assertIn(name, self.yaml)
        self.assertIsNotNone(re.search(r"dry_run:.*?default: true", self.yaml, re.S))
        self.assertIsNotNone(re.search(r'pilot:.*?default: "0"', self.yaml, re.S))
        self.assertIsNotNone(re.search(r'topic:.*?default: ""', self.yaml, re.S))
        self.assertIn('options: ["0", "1", "2", "3", "4"]', self.yaml)

    def test_permissions_least_privilege(self):
        self.assertRegex(self.yaml, r"(?m)^permissions:\n  contents: read$")
        self.assertNotIn("contents: write", self.yaml)
        self.assertNotIn("write-all", self.yaml)

    def test_five_shard_jobs_each_isolated_session(self):
        self.assertEqual(sorted(self.jobs), [0, 1, 2, 3, 4])
        for n, block in self.jobs.items():
            with self.subTest(shard=n):
                # Exactly its own session secret, no other shard's.
                self.assertIn(f"secrets.TELEGRAM_SESSION_{n}", block)
                for other in range(5):
                    if other != n:
                        self.assertNotIn(
                            f"secrets.TELEGRAM_SESSION_{other}", block)
                # Shared non-session secrets present in each job.
                for name in ("BOT_TOKEN", "TELEGRAM_API_ID",
                             "TELEGRAM_API_HASH", "OLD_CHAT_ID",
                             "NEW_CHAT_ID", "TURSO_URL", "TURSO_DB_TOKEN"):
                    self.assertIn(f"secrets.{name}", block)

    def test_no_shared_session_or_retired_secrets(self):
        # Bare shared session secret (not TELEGRAM_SESSION_<n>).
        self.assertNotRegex(self.yaml, r"secrets\.TELEGRAM_SESSION(?![_0-9])")
        self.assertNotIn("secrets.MIGRATE_KEY", self.yaml)
        self.assertNotIn("secrets.WORKER_URL", self.yaml)

    def test_concurrency_per_shard_no_cancel(self):
        for n, block in self.jobs.items():
            with self.subTest(shard=n):
                self.assertIn(f"group: gori2-shard-{n}", block)
                self.assertIn("cancel-in-progress: false", block)

    def test_timeout_budget_lease(self):
        self.assertEqual(self.yaml.count("timeout-minutes: 55"), 5)
        self.assertIn("--budget-minutes 45", self.yaml)
        self.assertIn("--lease-minutes 60", self.yaml)

    def test_inputs_via_env_validated_never_in_run(self):
        for var in ("SHARD_RAW", "DRY_RUN_RAW", "PILOT_RAW", "TOPIC_RAW"):
            self.assertIn(var + ":", self.yaml)
        self.assertIn("^[0-4]$", self.yaml)
        self.assertIn("^(true|false)$", self.yaml)
        for block in run_blocks(self.yaml):
            # No GitHub expression interpolation inside shell text.
            self.assertNotIn("${{", block)
            self.assertNotIn("client_payload", block)
            self.assertNotIn("inputs.", block)

    def test_no_secret_echo(self):
        for block in run_blocks(self.yaml):
            for line in block.splitlines():
                if "echo" in line:
                    self.assertNotRegex(
                        line,
                        r"TELEGRAM|BOT_TOKEN|TURSO|API_HASH|SECRET")

    def test_execute_only_on_explicit_false(self):
        self.assertIn('if [ "$DRY_RUN" = "false" ]', self.yaml)
        self.assertIn("GORI_EXECUTE_CONFIRM=1", self.yaml)
        self.assertIn("--dry-run", self.yaml)
        self.assertIn("--execute", self.yaml)
        self.assertIn("PYTHONPATH=src python -m gori_deploy.cli", self.yaml)

    def test_checkout_hardening_and_pinned_shas(self):
        self.assertEqual(self.yaml.count("persist-credentials: false"), 5)
        # Actions pinned to full SHAs resolved via GitHub API 2026-12-23.
        self.assertNotIn("MUST-PIN-BEFORE-PUSH", self.yaml)
        uses = re.findall(r"uses: (actions/[\w-]+)@(\S+)", self.yaml)
        self.assertEqual(len(uses), 10)  # checkout+setup-python x5; no artifact (B6)
        for _action, ref in uses:
            self.assertRegex(ref, r"^[0-9a-f]{40}$")
        self.assertIn('python-version: "3.12"', self.yaml)
        self.assertIn("pip install", self.yaml)
        self.assertIn("-r requirements.txt", self.yaml)
        self.assertNotIn("upload-artifact", self.yaml)  # B6: no log artifact
        self.assertNotIn("retention-days", self.yaml)

    def test_daily_header_present(self):
        self.assertIn("discovery.yml", self.yaml)
        self.assertIn("manual/panel wave door", self.yaml)
        # speed env on every shard job (shards 1-4 previously lacked
        # GORI_DC_PORT=443 and would default to port 80 on runners)
        self.assertEqual(self.yaml.count('GORI_DC_PORT: "443"'), 5)
        self.assertEqual(self.yaml.count('GORI_PARALLEL_CONNECTIONS: "4"'), 5)

    def test_epoch_var_each_job_payload_cannot_override(self):
        # B3: epoch comes ONLY from the repository variable, in every
        # shard job's env; a repository_dispatch payload epoch is
        # never read, so it cannot override the configured epoch.
        self.assertEqual(
            self.yaml.count("EXPECTED_DB_EPOCH: ${{ vars.EXPECTED_DB_EPOCH }}"),
            5)
        for n, block in self.jobs.items():
            with self.subTest(shard=n):
                self.assertIn(
                    "EXPECTED_DB_EPOCH: ${{ vars.EXPECTED_DB_EPOCH }}",
                    block)
        self.assertNotIn("client_payload.epoch", self.yaml)
        self.assertNotIn("client_payload.EXPECTED_DB_EPOCH", self.yaml)
        self.assertNotIn("inputs.epoch", self.yaml)
        self.assertNotIn("secrets.EXPECTED_DB_EPOCH", self.yaml)

    def test_epoch_validated_nonempty_when_execute(self):
        # Shell validation in every job: dry_run=false + empty epoch
        # variable fails before checkout/engine (fail closed).
        self.assertEqual(self.yaml.count(
            'if [ "$dry_run" = "false" ] && '
            '[ -z "${EXPECTED_DB_EPOCH:-}" ]'), 5)

    def test_manual_dispatch_break_glass_documented(self):
        header = self.yaml.split("name: migrate")[0]
        self.assertIn("break-glass", header)
        self.assertIn("workflow_dispatch", header)
        # Still epoch + fencing; bypasses lock/interval only.
        self.assertIn("EXPECTED_DB_EPOCH", header)
        self.assertIn("fencing", header)
        self.assertIn("lock", header)
        self.assertIn("interval", header)


class TestRequirements(unittest.TestCase):
    def test_pinned_telethon_no_requests(self):
        text = read(REQUIREMENTS)
        self.assertIn("telethon==1.46.0", text)
        self.assertIn("cryptg==0.6.1", text)
        self.assertNotRegex(text, r"(?m)^requests")
        for line in text.splitlines():
            line = line.strip()
            if line and not line.startswith("#"):
                self.assertIn("==", line, f"unpinned requirement: {line}")


class TestWorkers(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.panel = read(PANEL)
        cls.cron = read(CRON)
        cls.both = {"panel.js": cls.panel, "cron.js": cls.cron}

    def test_no_forbidden_doors(self):
        for name, src in self.both.items():
            with self.subTest(file=name):
                self.assertNotIn("PANEL_PASSWORD", src)
                self.assertNotRegex(src, r"\bD1\b")
                self.assertNotIn("env.DB", src)
                self.assertNotIn("MIGRATE_KEY", src)

    def test_single_lock_epoch_and_timeouts(self):
        for name, src in self.both.items():
            with self.subTest(file=name):
                self.assertIn("dispatch_lock", src)
                self.assertIn("RETURNING fencing_token", src)
                self.assertIn("db_epoch", src)
                self.assertIn("EXPECTED_DB_EPOCH", src)
                self.assertIn("AbortSignal.timeout", src)
                self.assertIn("constantTimeEqual", src)
                self.assertIn("validateShard", src)
                self.assertIn("dispatchLockSql", src)
                self.assertIn("ADMIN_PROXY_SECRET", src)
                # Active-run check paginates and counts waiting states.
                self.assertIn("per_page=100", src)
                for status in ("queued", "waiting", "pending",
                               "requested", "in_progress"):
                    self.assertIn(f'"{status}"', src)

    def test_panel_routes(self):
        self.assertIn('"/health"', self.panel)
        self.assertIn("{ ok: true }", self.panel)
        self.assertIn('"/dispatch"', self.panel)
        self.assertIn('"/status"', self.panel)
        self.assertIn("410", self.panel)  # old bulk/claim doors gone
        self.assertIn("/api/bulk", self.panel)
        self.assertIn("monotonicCursor", self.panel)

    def test_cron_freeze_gates(self):
        self.assertIn("scheduled", self.cron)
        self.assertIn('CRON_ENABLED !== "true"', self.cron)
        self.assertIn('CRON_DRY_RUN !== "false"', self.cron)
        self.assertIn('"/trigger-now"', self.cron)
        self.assertIn("{ ok: true }", self.cron)

    def test_cron_tick_dispatches_discovery_not_migrate_shards(self):
        # Daily design: tick -> dispatchDiscovery (holder
        # cron-discovery, shards [0], discovery.yml active check),
        # never the 5-shard migrate wave. Panel wave unchanged.
        self.assertIn('"cron-discovery"', self.cron)
        self.assertIn('event_type: "discovery"', self.cron)
        self.assertIn('"discovery.yml"', self.cron)
        self.assertIn("dispatchDiscovery(env, {", self.cron)
        tick = self.cron.split("export async function runCronTick")[1]
        tick = tick.split("export function parseTriggerBody")[0]
        self.assertNotIn("dispatchWave", tick)
        self.assertNotIn("[0, 1, 2, 3, 4]", tick)
        # Header no longer claims undeployed; schedules are the
        # coordinator's to set (02:30 + 14:30 UTC).
        self.assertIn("DEPLOYED as gori-died-2-cron", self.cron)
        self.assertIn('"30 2,14 * * *"', self.cron)
        self.assertNotIn("READY TO DEPLOY LATER, NOT DEPLOYED",
                         self.cron)
        # Panel migrate door untouched by the discovery lane.
        self.assertIn('event_type: "migrate"', self.panel)
        self.assertIn('holder: "panel"', self.panel)

    def test_github_binding_name_fallbacks(self):
        # Live cron has GITHUB_PAT + GITHUB_REPO, panel has
        # GH_TOKEN_GORI; shared core accepts either pair in both
        # files and fails closed when neither token is set.
        for name, src in self.both.items():
            with self.subTest(file=name):
                self.assertIn(
                    "env.GH_TOKEN_GORI || env.GITHUB_PAT", src)
                self.assertIn(
                    "env.GH_REPO || env.GITHUB_REPO", src)
                self.assertIn("github_not_configured", src)

    def test_shared_core_block_identical(self):
        def core(src, tail):
            start = src.index("// Shared dispatch core.")
            return src[start:src.index(tail)]
        self.assertEqual(
            core(self.panel, "// --- panel routes"),
            core(self.cron, "// --- cron tick"))

    def test_dry_run_default_in_workers(self):
        for name, src in self.both.items():
            with self.subTest(file=name):
                # Execute only when dry_run is explicitly false.
                self.assertIn("body.dry_run !== false", src)

    def test_node_syntax_check(self):
        node = shutil.which("node")
        if not node:
            self.skipTest("node not available")
        for name, src in self.both.items():
            with self.subTest(file=name):
                with tempfile.NamedTemporaryFile(
                        "w", suffix=".mjs", delete=False) as fh:
                    fh.write(src)
                    tmp = fh.name
                try:
                    proc = subprocess.run(
                        [node, "--check", tmp],
                        capture_output=True, text=True, timeout=30)
                    self.assertEqual(proc.returncode, 0, proc.stderr)
                finally:
                    Path(tmp).unlink(missing_ok=True)


    def test_interval_inside_lock_cas_not_read_then_dispatch(self):
        # B3: the cron min-interval used to be a read-then-dispatch
        # check (two ticks could both pass, then dispatch back to
        # back after release). It must live in the CAS WHERE clause.
        for name, src in self.both.items():
            with self.subTest(file=name):
                self.assertIn("last_dispatch IS NULL", src)
                self.assertIn("last_dispatch <= unixepoch() -", src)
        self.assertNotIn("nowSec - state.lastDispatch", self.cron)
        self.assertIn("minIntervalSec: minInterval", self.cron)


def worker_sql_via_node():
    """Import panel.js + cron.js in node and return their actual
    exported dispatch SQL builders' output (not a Python copy)."""
    node = shutil.which("node")
    if not node:
        raise unittest.SkipTest("node not available")
    script = (
        'import * as panel from %s;\n'
        'import * as cron from %s;\n'
        'const pick = (m) => ({\n'
        '  lock900: m.dispatchLockSql(900),\n'
        '  lock0: m.dispatchLockSql(0),\n'
        '  record: m.recordDispatchResultsSql(),\n'
        '  release: m.releaseDispatchLockSql(),\n'
        '  read: m.readDispatchStateSql(),\n'
        '});\n'
        'console.log(JSON.stringify({panel: pick(panel),'
        ' cron: pick(cron)}));\n'
    ) % (json.dumps(PANEL.as_uri()), json.dumps(CRON.as_uri()))
    with tempfile.NamedTemporaryFile(
            "w", suffix=".mjs", delete=False) as fh:
        fh.write(script)
        tmp = fh.name
    try:
        proc = subprocess.run([node, tmp], capture_output=True,
                              text=True, timeout=30)
    finally:
        Path(tmp).unlink(missing_ok=True)
    if proc.returncode != 0:
        raise AssertionError(f"node import failed: {proc.stderr}")
    return json.loads(proc.stdout)


class TestWorkerSqlAgainstMigratedSchema(unittest.TestCase):
    """B1+B3: execute the Workers' real dispatch SQL against the
    migrated dispatch_lock schema and simulate a dispatchWave lock
    CAS + interval sequence."""

    @classmethod
    def setUpClass(cls):
        cls.sql = worker_sql_via_node()

    def migrated_db(self):
        # Schema exactly as turso/migration.sql creates it.
        migration = read(DEPLOY / "turso" / "migration.sql")
        m = re.search(r"CREATE TABLE IF NOT EXISTS dispatch_lock \(.*?\);",
                      migration, re.S)
        self.assertIsNotNone(m, "dispatch_lock CREATE in migration.sql")
        db = sqlite3.connect(":memory:")
        db.execute(m.group(0))
        db.execute("INSERT OR IGNORE INTO dispatch_lock(id) VALUES (1)")
        return db

    def test_migration_and_new_tables_schema_agree(self):
        from gori_deploy.turso_ledger import NEW_TABLES
        db = self.migrated_db()
        cols = [r[1] for r in db.execute("PRAGMA table_info(dispatch_lock)")]
        self.assertEqual(cols, ["id", "holder", "fencing_token",
                                "expires_at", "last_dispatch",
                                "last_shards", "last_results"])
        stmt = next(s for s in NEW_TABLES if "dispatch_lock" in s)
        db2 = sqlite3.connect(":memory:")
        db2.execute(stmt)
        cols2 = [r[1] for r in
                 db2.execute("PRAGMA table_info(dispatch_lock)")]
        self.assertEqual(cols2, cols)

    def test_panel_and_cron_sql_identical(self):
        self.assertEqual(self.sql["panel"], self.sql["cron"])

    def test_dispatch_wave_cas_interval_sequence(self):
        for name in ("panel", "cron"):
            with self.subTest(file=name):
                sql = self.sql[name]
                db = self.migrated_db()
                # First wave (last_dispatch NULL): CAS wins, token 1.
                row = db.execute(sql["lock900"],
                                 ("cron", "0,1,2,3,4")).fetchone()
                self.assertEqual(row, (1,))
                # While held: second CAS loses.
                self.assertIsNone(db.execute(
                    sql["lock900"], ("panel", "0")).fetchone())
                # Record results is fenced by holder+token.
                self.assertEqual(db.execute(
                    sql["record"], ('[{"shard":0,"ok":true}]',
                                    "cron", 99)).rowcount, 0)
                self.assertEqual(db.execute(
                    sql["record"], ('[{"shard":0,"ok":true}]',
                                    "cron", 1)).rowcount, 1)
                state = db.execute(sql["read"]).fetchone()
                self.assertEqual(state[0], "cron")
                self.assertEqual(state[1], 1)
                self.assertIsNotNone(state[3])  # last_dispatch
                self.assertEqual(state[4], "0,1,2,3,4")
                self.assertEqual(json.loads(state[5]),
                                 [{"shard": 0, "ok": True}])
                last_dispatch = state[3]
                # Fenced release: wrong holder cannot, holder can.
                self.assertEqual(db.execute(
                    sql["release"], ("panel", 1)).rowcount, 0)
                self.assertEqual(db.execute(
                    sql["release"], ("cron", 1)).rowcount, 1)
                # Interval recheck INSIDE the CAS: released but
                # last_dispatch is fresh, so a 900s-interval wave
                # loses even though the lock itself is free. This
                # is the read-then-dispatch race B3 closes.
                self.assertIsNone(db.execute(
                    sql["lock900"], ("cron", "0,1,2,3,4")).fetchone())
                self.assertEqual(
                    db.execute(sql["read"]).fetchone()[3], last_dispatch)
                # Manual door (interval 0) bypasses interval only,
                # still takes the lock CAS and bumps fencing.
                self.assertEqual(db.execute(
                    sql["lock0"], ("panel", "0")).fetchone(), (2,))
                self.assertEqual(db.execute(
                    sql["release"], ("panel", 2)).rowcount, 1)
                # Interval elapsed: cron CAS wins again.
                db.execute("UPDATE dispatch_lock SET "
                           "last_dispatch = unixepoch() - 901, "
                           "expires_at = 0 WHERE id = 1")
                self.assertEqual(db.execute(
                    sql["lock900"],
                    ("cron", "0,1,2,3,4")).fetchone(), (3,))



class TestCronDiscoveryBehavior(unittest.TestCase):
    """Behavioural: import cron.js in node with a mocked fetch
    (Turso pipeline + GitHub) and drive runCronTick / /trigger-now.
    No network, dummy binding values only."""

    @classmethod
    def setUpClass(cls):
        node = shutil.which("node")
        if not node:
            raise unittest.SkipTest("node not available")
        script = r"""
import cronDefault, { runCronTick } from %s;
let calls = [], cfg = {};
const resp = (body, status = 200) => new Response(
  JSON.stringify(body),
  { status, headers: { "content-type": "application/json" } });
globalThis.fetch = async (url, init = {}) => {
  const u = String(url);
  const body = init.body ? JSON.parse(init.body) : null;
  const call = { url: u, method: init.method || "GET", body,
    auth: (init.headers && init.headers.authorization) || null,
    sql: null, args: null };
  calls.push(call);
  if (u.includes("/v2/pipeline")) {
    const stmt = body.requests[0].stmt;
    call.sql = stmt.sql;
    call.args = stmt.args.map((a) => a.value ?? null);
    let rows = [];
    if (stmt.sql.includes("FROM meta")) {
      rows = [[{ type: "text", value: cfg.epoch ?? "epoch1" }]];
    } else if (stmt.sql.includes("RETURNING fencing_token")) {
      rows = cfg.lockFree === false
        ? [] : [[{ type: "integer", value: "7" }]];
    } else if (stmt.sql.startsWith("SELECT holder")) {
      rows = [[
        { type: "text", value: "cron-discovery" },
        { type: "integer", value: "7" },
        { type: "integer", value: "0" },
        { type: "integer",
          value: String(Math.floor(Date.now() / 1000)) },
        { type: "text", value: "0" },
        { type: "text", value: "[]" }]];
    }
    return resp({ results: [{ type: "ok",
      response: { result: { rows } } }] });
  }
  if (u.includes("/actions/workflows/")) {
    return resp({ workflow_runs:
      cfg.active ? [{ status: "in_progress" }] : [] });
  }
  if (u.endsWith("/dispatches")) {
    return new Response(null, { status: 204 });
  }
  throw new Error("unexpected fetch " + u);
};
const base = {
  TURSO_URL: "https://db.example", TURSO_DB_TOKEN: "t",
  EXPECTED_DB_EPOCH: "epoch1",
  GITHUB_PAT: "pat-dummy", GITHUB_REPO: "owner/repo-x",
  CRON_ENABLED: "true", CRON_DRY_RUN: "false",
  MIN_DISPATCH_INTERVAL_SEC: "21600",
  ADMIN_PROXY_SECRET: "admin-dummy",
};
const out = {};
async function tick(name, env, cfgIn = {}) {
  calls = []; cfg = cfgIn;
  try {
    out[name] = { result: await runCronTick(env), calls };
  } catch (err) {
    out[name] = { error: err.code || "internal", calls };
  }
}
await tick("tick", { ...base });
const dry = { ...base }; delete dry.CRON_DRY_RUN;
await tick("tickDry", dry);
const off = { ...base }; delete off.CRON_ENABLED;
await tick("tickDisabled", off);
await tick("tickInterval", { ...base }, { lockFree: false });
await tick("tickActive", { ...base }, { active: true });
const noTok = { ...base }; delete noTok.GITHUB_PAT;
await tick("tickNoToken", noTok);
await tick("tickBothTokens", { ...base,
  GH_TOKEN_GORI: "gori-dummy", GH_REPO: "owner/repo-y" });
await tick("tickEpochMismatch", { ...base }, { epoch: "other" });
async function trigger(name, body, headers = {}) {
  calls = []; cfg = {};
  const res = await cronDefault.fetch(new Request(
    "https://worker.example/trigger-now", {
      method: "POST",
      headers: { "content-type": "application/json", ...headers },
      body: JSON.stringify(body),
    }), { ...base });
  out[name] = { status: res.status,
    json: await res.json(), calls };
}
const admin = { "x-admin-secret": "admin-dummy" };
await trigger("trigDiscovery",
  { mode: "discovery", dry_run: false }, admin);
await trigger("trigBadMode", { mode: "bogus" }, admin);
await trigger("trigDiscoveryShard",
  { mode: "discovery", shard: 0 }, admin);
await trigger("trigDiscoveryDryType",
  { mode: "discovery", dry_run: "false" }, admin);
await trigger("trigDefaultMigrate",
  { shard: 2, dry_run: true }, admin);
await trigger("trigUnauthorized", { mode: "discovery" });
console.log(JSON.stringify(out));
""" % json.dumps(CRON.as_uri())
        with tempfile.NamedTemporaryFile(
                "w", suffix=".mjs", delete=False) as fh:
            fh.write(script)
            tmp = fh.name
        try:
            proc = subprocess.run([node, tmp], capture_output=True,
                                  text=True, timeout=30)
        finally:
            Path(tmp).unlink(missing_ok=True)
        if proc.returncode != 0:
            raise AssertionError(f"node harness failed: {proc.stderr}")
        cls.out = json.loads(proc.stdout)

    @staticmethod
    def dispatches(scenario):
        return [c for c in scenario["calls"]
                if c["url"].endswith("/dispatches")]

    @staticmethod
    def lock_call(scenario):
        return next(c for c in scenario["calls"]
                    if c["sql"] and "RETURNING" in c["sql"])

    def test_tick_one_discovery_dispatch_not_five_shards(self):
        s = self.out["tick"]
        self.assertTrue(s["result"]["dispatched"])
        self.assertEqual(s["result"]["mode"], "discovery")
        self.assertEqual(s["result"]["shards"], [0])
        self.assertFalse(s["result"]["dry_run"])
        disp = self.dispatches(s)
        self.assertEqual(len(disp), 1)  # not 5 migrate shards
        self.assertEqual(disp[0]["body"], {
            "event_type": "discovery",
            "client_payload": {"dry_run": False}})
        # Live cron binding names: GITHUB_REPO + GITHUB_PAT used.
        self.assertIn("/repos/owner/repo-x/dispatches", disp[0]["url"])
        self.assertEqual(disp[0]["auth"], "Bearer pat-dummy")
        # Active check against discovery.yml, not migrate.yml.
        gets = [c["url"] for c in s["calls"]
                if "/actions/workflows/" in c["url"]]
        self.assertEqual(len(gets), 1)
        self.assertIn("/workflows/discovery.yml/runs", gets[0])
        # Lock CAS: holder cron-discovery, shards recorded "0",
        # interval 21600 inside the CAS WHERE clause.
        lock = self.lock_call(s)
        self.assertEqual(lock["args"], ["cron-discovery", "0"])
        self.assertIn("last_dispatch <= unixepoch() - 21600",
                      lock["sql"])

    def test_tick_gates_refuse(self):
        off = self.out["tickDisabled"]
        self.assertEqual(off["result"],
                         {"dispatched": False,
                          "reason": "cron_disabled"})
        self.assertEqual(off["calls"], [])  # no fetch at all
        dry = self.out["tickDry"]  # CRON_DRY_RUN unset = dry-run
        self.assertTrue(dry["result"]["dry_run"])
        self.assertEqual(
            self.dispatches(dry)[0]["body"]["client_payload"],
            {"dry_run": True})

    def test_tick_interval_cas_refuses_without_dispatch(self):
        s = self.out["tickInterval"]
        self.assertFalse(s["result"]["dispatched"])
        self.assertEqual(s["result"]["reason"],
                         "interval_not_elapsed")
        self.assertEqual(self.dispatches(s), [])
        self.assertFalse(any("api.github.com" in c["url"]
                             for c in s["calls"]))

    def test_tick_active_discovery_run_refuses(self):
        s = self.out["tickActive"]
        self.assertFalse(s["result"]["dispatched"])
        self.assertEqual(s["result"]["reason"], "active_run_exists")
        self.assertEqual(self.dispatches(s), [])

    def test_token_fallback_fail_closed_and_precedence(self):
        s = self.out["tickNoToken"]  # neither token name set
        self.assertEqual(s["error"], "github_not_configured")
        self.assertEqual(self.dispatches(s), [])
        both = self.out["tickBothTokens"]
        disp = self.dispatches(both)
        self.assertEqual(len(disp), 1)
        # GH_TOKEN_GORI / GH_REPO win when both pairs are set.
        self.assertEqual(disp[0]["auth"], "Bearer gori-dummy")
        self.assertIn("/repos/owner/repo-y/dispatches", disp[0]["url"])

    def test_tick_epoch_mismatch_fail_closed(self):
        s = self.out["tickEpochMismatch"]
        self.assertEqual(s["error"], "epoch_mismatch")
        self.assertFalse(any("api.github.com" in c["url"]
                             for c in s["calls"]))

    def test_trigger_discovery_mode(self):
        s = self.out["trigDiscovery"]
        self.assertEqual(s["status"], 200)
        self.assertTrue(s["json"]["dispatched"])
        self.assertEqual(s["json"]["mode"], "discovery")
        disp = self.dispatches(s)
        self.assertEqual(len(disp), 1)
        self.assertEqual(disp[0]["body"]["event_type"], "discovery")
        lock = self.lock_call(s)
        self.assertEqual(lock["args"],
                         ["trigger-now-discovery", "0"])
        # Interval bypass only: no interval clause in the CAS.
        self.assertNotIn("last_dispatch IS NULL", lock["sql"])

    def test_trigger_mode_validation(self):
        for name in ("trigBadMode", "trigDiscoveryShard",
                     "trigDiscoveryDryType"):
            with self.subTest(scenario=name):
                s = self.out[name]
                self.assertEqual(s["status"], 400)
                self.assertEqual(s["calls"], [])
        unauth = self.out["trigUnauthorized"]
        self.assertEqual(unauth["status"], 401)
        self.assertEqual(unauth["calls"], [])

    def test_trigger_default_mode_is_migrate_unchanged(self):
        s = self.out["trigDefaultMigrate"]
        self.assertEqual(s["status"], 200)
        disp = self.dispatches(s)
        self.assertEqual(len(disp), 1)
        self.assertEqual(disp[0]["body"]["event_type"], "migrate")
        self.assertEqual(
            disp[0]["body"]["client_payload"]["shard"], "2")
        gets = [c["url"] for c in s["calls"]
                if "/actions/workflows/" in c["url"]]
        self.assertIn("/workflows/migrate.yml/runs", gets[0])
        self.assertEqual(self.lock_call(s)["args"],
                         ["trigger-now", "2"])


class TestReadme(unittest.TestCase):
    def test_readme_covers_freeze_and_gaps(self):
        text = read(README)
        self.assertIn("schedules", text)
        self.assertIn("[]", text)  # rollback freeze
        self.assertIn("02:30", text)
        self.assertIn("14:30", text)
        self.assertIn("discovery.yml", text)
        self.assertIn("ADMIN_PROXY_SECRET", text)
        self.assertIn("EXPECTED_DB_EPOCH", text)
        self.assertIn("Rollback", text)
        self.assertIn("dispatch-only", text)

    def test_deploy_readme_break_glass_and_epoch(self):
        text = read(DEPLOY / "README-DEPLOY.md")
        self.assertIn("break-glass", text.lower())
        self.assertIn("EXPECTED_DB_EPOCH", text)
        self.assertIn("vars.EXPECTED_DB_EPOCH", text)


class TestSessionConcurrencyHardGate(unittest.TestCase):
    """Exactly one runner per Telegram session, across ALL workflows.

    Regression: connectivity-test / verify-dest once used disjoint
    workflow-level groups (gori2-connectivity-test / gori2-verify-dest),
    so they could run a shard session in parallel with
    discovery/migrate/append (gori2-shard-<n>) -- two runners, one
    session. Every job that touches TELEGRAM_SESSION_<n> must carry
    job-level group gori2-shard-<n>, cancel-in-progress false; no
    workflow may declare a top-level concurrency group.
    """

    WF = DEPLOY / ".github" / "workflows"

    @classmethod
    def job_map(cls, name):
        text = read(cls.WF / name)
        jobs_section = text.split("\njobs:\n", 1)[1]
        parts = re.split(r"(?m)^  ([a-z0-9_-]+):\s*$", jobs_section)
        return text, {parts[i]: parts[i + 1]
                      for i in range(1, len(parts), 2)}

    def test_no_workflow_level_concurrency_anywhere(self):
        for path in sorted(self.WF.glob("*.yml")):
            with self.subTest(workflow=path.name):
                text = read(path)
                self.assertNotRegex(text, r"(?m)^concurrency:")
                self.assertNotIn("gori2-connectivity-test", text)
                self.assertNotIn("gori2-verify-dest", text)
                self.assertNotIn("cancel-in-progress: true", text)

    def test_every_shard_session_job_in_its_shard_group(self):
        for path in sorted(self.WF.glob("*.yml")):
            _text, jobs = self.job_map(path.name)
            for job, block in jobs.items():
                shards = set(re.findall(
                    r"secrets\.TELEGRAM_SESSION_([0-4])", block))
                for n in shards:
                    with self.subTest(workflow=path.name, job=job, shard=n):
                        self.assertIn(f"group: gori2-shard-{n}", block)
                        self.assertIn("cancel-in-progress: false", block)

    def test_connectivity_matrix_legs_per_session_group(self):
        _text, jobs = self.job_map("connectivity-test.yml")
        account = jobs["account"]
        self.assertIn("group: ${{ matrix.group }}", account)
        self.assertIn("cancel-in-progress: false", account)
        for n in range(5):
            self.assertIn(
                f'{{shard: "{n}", secret_name: TELEGRAM_SESSION_{n}, '
                f"group: gori2-shard-{n}}}", account)
        self.assertIn(
            '{shard: "shared", secret_name: TELEGRAM_SESSION, '
            "group: gori2-shared}", account)
        self.assertIn("group: gori2-bot", jobs["bot"])
        self.assertIn("cancel-in-progress: false", jobs["bot"])
        self.assertIn("group: gori2-turso", jobs["turso"])
        self.assertIn("cancel-in-progress: false", jobs["turso"])

    def test_verify_dest_jobs_grouped_by_session(self):
        _text, jobs = self.job_map("verify-dest.yml")
        expected = {"dest-topic": 2, "download-probe": 0,
                    "download-probe-shard2": 2, "diag-probe-shard0": 0,
                    "diag-probe-shard2": 2, "dest-check": 2}
        self.assertEqual(set(jobs), set(expected))
        for job, n in expected.items():
            with self.subTest(job=job):
                self.assertIn(f"secrets.TELEGRAM_SESSION_{n}", jobs[job])
                self.assertIn(f"group: gori2-shard-{n}", jobs[job])
                self.assertIn("cancel-in-progress: false", jobs[job])


if __name__ == "__main__":
    unittest.main()
