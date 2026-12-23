"""Text-assertion tests for the deploy layer: workflow YAML, Workers,
requirements, README. Local only -- no network, no secrets, no deploy.

Run: cd deploy && PYTHONPATH=src python3 -m unittest discover \
         -s tests -p 'test_workflow_and_workers.py' -v
"""
import re
import shutil
import subprocess
import tempfile
import unittest
from pathlib import Path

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
        self.assertEqual(len(uses), 15)
        for _action, ref in uses:
            self.assertRegex(ref, r"^[0-9a-f]{40}$")
        self.assertIn('python-version: "3.12"', self.yaml)
        self.assertIn("pip install", self.yaml)
        self.assertIn("-r requirements.txt", self.yaml)
        self.assertIn("retention-days: 7", self.yaml)

    def test_freeze_header_present(self):
        self.assertIn("disabled_manually", self.yaml)
        self.assertIn("USER enables it manually", self.yaml)


class TestRequirements(unittest.TestCase):
    def test_pinned_telethon_no_requests(self):
        text = read(REQUIREMENTS)
        self.assertIn("telethon==1.46.0", text)
        self.assertNotRegex(text, r"(?m)^requests")
        self.assertNotRegex(text, r"(?m)^cryptg")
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


class TestReadme(unittest.TestCase):
    def test_readme_covers_freeze_and_gaps(self):
        text = read(README)
        self.assertIn("schedules", text)
        self.assertIn("[]", text)
        self.assertIn("NOT deployed", text)
        self.assertIn("ADMIN_PROXY_SECRET", text)
        self.assertIn("EXPECTED_DB_EPOCH", text)
        self.assertIn("Rollback", text)
        self.assertIn("dispatch-only", text)


if __name__ == "__main__":
    unittest.main()
