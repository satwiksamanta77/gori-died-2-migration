"""GATE4 pilot workflow tests: pilot.yml YAML + guards.

Local only -- no network, no secrets, no dispatch, no deploy.
The validate-step shell is executed locally with fake env values to
prove the guards fail closed; the engine step is never executed.

Run: cd deploy && PYTHONPATH=src python3 -m unittest \
         discover -s tests -p 'test_pilot_workflow.py' -v
"""
import os
import re
import subprocess
import tempfile
import unittest
from pathlib import Path

DEPLOY = Path(__file__).resolve().parent.parent
PILOT = DEPLOY / ".github" / "workflows" / "pilot.yml"
MIGRATE = DEPLOY / ".github" / "workflows" / "migrate.yml"


def read(path):
    return path.read_text(encoding="utf-8")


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
    # Dedent by the smallest non-empty indent.
    out = []
    for block in blocks:
        indents = [len(l) - len(l.lstrip()) for l in block if l.strip()]
        cut = min(indents) if indents else 0
        out.append("\n".join(l[cut:] if len(l) >= cut else l
                             for l in block))
    return out


class TestPilotYaml(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.yaml = read(PILOT)
        try:
            import yaml
        except ImportError:
            cls.doc = None
        else:
            cls.doc = yaml.safe_load(cls.yaml)

    def test_yaml_parses_single_job_dispatch_only(self):
        if self.doc is None:
            self.skipTest("PyYAML not available")
        doc = self.doc
        self.assertEqual(doc["name"], "pilot")
        # YAML 1.1: bare `on:` parses as boolean True.
        triggers = doc.get("on", doc.get(True))
        self.assertEqual(list(triggers), ["workflow_dispatch"])
        inputs = triggers["workflow_dispatch"]["inputs"]
        self.assertEqual(sorted(inputs), ["confirm", "dry_run"])
        self.assertEqual(inputs["confirm"]["default"], "")
        self.assertTrue(inputs["confirm"]["required"])
        self.assertIs(inputs["dry_run"]["default"], True)
        self.assertEqual(inputs["dry_run"]["type"], "boolean")
        self.assertEqual(doc["permissions"], {"contents": "read"})
        self.assertEqual(list(doc["jobs"]), ["pilot-shard-0"])
        job = doc["jobs"]["pilot-shard-0"]
        self.assertEqual(job["timeout-minutes"], 55)
        self.assertEqual(job["concurrency"],
                         {"group": "gori2-shard-0",
                          "cancel-in-progress": False})
        self.assertEqual(
            job["env"]["EXPECTED_DB_EPOCH"],
            "${{ vars.EXPECTED_DB_EPOCH }}")

    def test_no_other_triggers(self):
        # Header comments name the absent triggers; check YAML keys.
        body = self.yaml.split("\nname: pilot", 1)[1]
        self.assertIn("workflow_dispatch:", body)
        self.assertNotRegex(body, r"(?m)^\s*repository_dispatch:")
        self.assertNotRegex(body, r"(?m)^\s*schedule:")
        self.assertNotRegex(body, r"(?m)^\s*pull_request")
        self.assertNotRegex(body, r"(?m)^\s*push:")
        self.assertNotIn("cron:", body)

    def test_hard_coded_scope_shard0_pratham10(self):
        # Exact CLI arg names (cli.py: --shard/--pilot/--topic).
        self.assertIn("args=(--shard 0 --pilot 10 --topic 61731",
                      self.yaml)
        self.assertIn("--budget-minutes 45", self.yaml)
        self.assertIn("--lease-minutes 60", self.yaml)
        self.assertIn("PYTHONPATH=src python -m gori_deploy.cli",
                      self.yaml)
        # No dispatch input can widen shard/pilot/topic.
        for name in ("inputs.shard", "inputs.pilot", "inputs.topic",
                     "inputs.epoch", "client_payload"):
            self.assertNotIn(name, self.yaml)

    def test_only_shard0_session_secret(self):
        self.assertIn("secrets.TELEGRAM_SESSION_0", self.yaml)
        for other in range(1, 5):
            self.assertNotIn(f"secrets.TELEGRAM_SESSION_{other}",
                             self.yaml)
        self.assertNotRegex(self.yaml,
                            r"secrets\.TELEGRAM_SESSION(?![_0-9])")
        self.assertNotIn("secrets.MIGRATE_KEY", self.yaml)
        self.assertNotIn("secrets.WORKER_URL", self.yaml)
        self.assertNotIn("secrets.EXPECTED_DB_EPOCH", self.yaml)

    def test_every_secret_conditional_on_execute(self):
        lines = [ln for ln in self.yaml.splitlines()
                 if "secrets." in ln]
        self.assertEqual(len(lines), 8)  # session0 + 7 shared
        for ln in lines:
            self.assertIn("inputs.dry_run == false", ln, ln)
            self.assertIn("|| ''", ln, ln)
        for name in ("TELEGRAM_API_ID", "TELEGRAM_API_HASH",
                     "BOT_TOKEN", "OLD_CHAT_ID", "NEW_CHAT_ID",
                     "TURSO_URL", "TURSO_DB_TOKEN"):
            self.assertIn(f"secrets.{name}", self.yaml)

    def test_validate_step_has_no_secrets_and_runs_first(self):
        validate = self.yaml.split("actions/checkout")[0]
        self.assertIn("Validate pilot guards", validate)
        self.assertNotIn("secrets.", validate)

    def test_guards_text(self):
        self.assertIn('[ "$confirm" = "PILOT10" ]', self.yaml)
        self.assertIn("^(true|false)$", self.yaml)
        self.assertIn(
            'if [ "$dry_run" = "false" ] && '
            '[ -z "${EXPECTED_DB_EPOCH:-}" ]', self.yaml)
        self.assertEqual(
            self.yaml.count(
                "EXPECTED_DB_EPOCH: ${{ vars.EXPECTED_DB_EPOCH }}"), 1)
        self.assertIn('if [ "$DRY_RUN" = "false" ]', self.yaml)
        self.assertIn("GORI_EXECUTE_CONFIRM=1", self.yaml)
        self.assertIn("--dry-run", self.yaml)
        self.assertIn("--execute", self.yaml)

    def test_inputs_via_env_never_in_run_no_secret_echo(self):
        for block in run_blocks(self.yaml):
            self.assertNotIn("${{", block)
            self.assertNotIn("inputs.", block)
            for line in block.splitlines():
                if "echo" in line and "::add-mask::" not in line:
                    self.assertNotRegex(
                        line, r"TELEGRAM|BOT_TOKEN|TURSO|API_HASH")
        self.assertIn('echo "::add-mask::', self.yaml)

    def test_pinned_actions_no_artifact_least_privilege(self):
        uses = re.findall(r"uses: (actions/[\w-]+)@(\S+)", self.yaml)
        self.assertEqual(len(uses), 2)
        for _action, ref in uses:
            self.assertRegex(ref, r"^[0-9a-f]{40}$")
        # Same pins as migrate.yml.
        migrate = read(MIGRATE)
        for _action, ref in uses:
            self.assertIn(ref, migrate)
        self.assertEqual(self.yaml.count("persist-credentials: false"), 1)
        self.assertIn('python-version: "3.12"', self.yaml)
        self.assertNotIn("upload-artifact", self.yaml)
        self.assertNotIn("retention-days", self.yaml)
        self.assertNotIn("contents: write", self.yaml)
        self.assertNotIn("write-all", self.yaml)

    def test_scope_documented_doubt_and_discovery_excluded(self):
        header = self.yaml.split("name: pilot")[0]
        for needle in ("61731", "64503", "PILOT10",
                       "disabled_manually", "Doubt",
                       "plan-only", "break-glass", "fencing"):
            self.assertIn(needle, header)

    def test_shell_blocks_parse(self):
        for block in run_blocks(self.yaml):
            proc = subprocess.run(["bash", "-n"], input=block,
                                  capture_output=True, text=True)
            self.assertEqual(proc.returncode, 0, proc.stderr)


class TestPilotValidateShell(unittest.TestCase):
    """Execute ONLY the validate step locally with fake env."""

    @classmethod
    def setUpClass(cls):
        cls.validate = run_blocks(read(PILOT))[0]
        assert "PILOT10" in cls.validate

    def run_validate(self, confirm, dry_run, epoch):
        with tempfile.TemporaryDirectory() as td:
            env = dict(os.environ)
            env.update({"CONFIRM_RAW": confirm,
                        "DRY_RUN_RAW": dry_run,
                        "EXPECTED_DB_EPOCH": epoch,
                        "GITHUB_ENV": str(Path(td) / "github_env")})
            Path(env["GITHUB_ENV"]).touch()
            proc = subprocess.run(["bash", "-c", self.validate],
                                  capture_output=True, text=True,
                                  env=env, timeout=30)
            written = Path(env["GITHUB_ENV"]).read_text()
            return proc.returncode, proc.stdout + proc.stderr, written

    def test_dry_run_ok_without_epoch(self):
        code, out, written = self.run_validate("PILOT10", "true", "")
        self.assertEqual(code, 0, out)
        self.assertIn("DRY_RUN=true", written)

    def test_execute_ok_with_epoch(self):
        code, out, written = self.run_validate(
            "PILOT10", "false", "epoch-test-value")
        self.assertEqual(code, 0, out)
        self.assertIn("DRY_RUN=false", written)

    def test_execute_refused_without_epoch(self):
        code, out, _ = self.run_validate("PILOT10", "false", "")
        self.assertEqual(code, 1)
        self.assertIn("EXPECTED_DB_EPOCH", out)

    def test_wrong_confirm_refused_both_modes(self):
        for dry in ("true", "false"):
            code, out, _ = self.run_validate(
                "PILOT", dry, "epoch-test-value")
            self.assertEqual(code, 1, dry)
            self.assertIn("PILOT10", out)
        code, _, _ = self.run_validate("", "true", "")
        self.assertEqual(code, 1)

    def test_invalid_dry_run_refused(self):
        code, out, _ = self.run_validate(
            "PILOT10", "yes", "epoch-test-value")
        self.assertEqual(code, 1)
        self.assertIn("invalid dry_run", out)


if __name__ == "__main__":
    unittest.main()
