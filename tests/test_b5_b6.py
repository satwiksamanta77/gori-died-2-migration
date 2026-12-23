"""B5+B6 prestart tests (2026-12-23): no send/delete test doors,
log redaction, no log artifact, dry-run gets no secret values.

Local only -- no network, no secrets, no deploy.
Run: cd deploy && PYTHONPATH=src python3 -m unittest tests.test_b5_b6
"""
import io
import json
import os
import re
import sys
import unittest
from contextlib import redirect_stdout
from pathlib import Path

DEPLOY = Path(__file__).resolve().parent.parent
sys.path.insert(0, str(DEPLOY / "src"))
sys.path.insert(0, str(DEPLOY))
from gori_deploy import cli  # noqa: E402
import connectivity_test  # noqa: E402


def read(rel):
    return (DEPLOY / rel).read_text(encoding="utf-8")


class TestB5DoorsRetired(unittest.TestCase):
    def test_files_gone(self):
        for rel in ("residue_cleanup.py", "session_test.py",
                    ".github/workflows/residue-cleanup.yml",
                    ".github/workflows/session-test.yml",
                    "tests/test_residue_cleanup.py",
                    "tests/test_session_test.py"):
            self.assertFalse((DEPLOY / rel).exists(), rel)

    def test_only_migrate_connectivity_and_pilot_workflows(self):
        # GATE4: pilot.yml added (dispatch-only, confirm PILOT10,
        # hard-coded shard 0 / Pratham 10; see test_pilot_workflow).
        # No send/delete test door returns with it.
        names = sorted(p.name for p in
                       (DEPLOY / ".github/workflows").glob("*.yml"))
        # verify-dest.yml: read-only dest tail, shard2, no send door.
        self.assertEqual(names, ["append-pratham-slots.yml", "append-pratham.yml",
                          "connectivity-test.yml", "lane-a.yml",
                                 "migrate.yml", "pilot.yml",
                                 "verify-dest.yml"])
        vd = (DEPLOY / ".github/workflows/verify-dest.yml").read_text()
        self.assertIn("--mode dest-topic", vd)
        self.assertNotIn("dry_run", vd)

    def test_no_imports_of_retired_modules(self):
        for path in DEPLOY.rglob("*.py"):
            if "__pycache__" in path.parts or path.name == "test_b5_b6.py":
                continue
            src = path.read_text(encoding="utf-8")
            self.assertNotRegex(
                src, r"(?m)^\s*(from|import)\s+(session_test|residue_cleanup)\b",
                str(path))

    def test_connectivity_is_read_only(self):
        src = read("connectivity_test.py")
        for door in ("send_message", "send_file", "delete_messages",
                     "upload_file", "forward_messages"):
            self.assertNotIn(door, src)
        # Inlined read-only helpers present and usable.
        for name in ("build_client", "scrub", "emit", "_newest_id"):
            self.assertTrue(callable(getattr(connectivity_test, name)), name)
        self.assertEqual(
            connectivity_test.scrub("x SECRETVALUE y",
                                    {"K": "SECRETVALUE"}),
            "x <redacted> y")

    def test_connectivity_dry_run_plan(self):
        buf = io.StringIO()
        with redirect_stdout(buf):
            code = connectivity_test.main(["--mode", "account"])
        self.assertEqual(code, 0)
        plan = json.loads(buf.getvalue())
        self.assertEqual((plan["sends"], plan["writes"]), (0, 0))

    def test_no_send_delete_workflow_except_disabled_migrate(self):
        for name in ("connectivity-test.yml",):
            y = read(f".github/workflows/{name}")
            self.assertNotIn("send", y.lower().replace("no send", ""))
        migrate = read(".github/workflows/migrate.yml")
        self.assertIn("disabled_manually", migrate)
        self.assertNotRegex(migrate, r"(?m)^\s*schedule:")


class TestB6LogRedaction(unittest.TestCase):
    def capture(self, event, **fields):
        buf = io.StringIO()
        with redirect_stdout(buf):
            cli.log(event, **fields)
        return buf.getvalue()

    def test_sensitive_keys_redacted(self):
        out = self.capture("x", bot_token="abc", session="def",
                           api_hash="ghi", turso_db_token="jkl",
                           fencing_token=7, session_env="TELEGRAM_SESSION")
        for leaked in ('"abc"', '"def"', '"ghi"', '"jkl"'):
            self.assertNotIn(leaked, out)
        self.assertIn("TELEGRAM_SESSION", out)  # env NAME is fine

    def test_secret_patterns_in_free_text(self):
        fake_bot = "123456789:" + "A" * 35
        fake_jwt = "eyJ" + "a" * 10 + "." + "b" * 10 + "." + "c" * 10
        out = self.capture(
            "alarm", error=f"failed {fake_bot} {fake_jwt} "
                           f"Bearer {'z' * 30} hash={'ab' * 32} "
                           f"b64={'Q' * 48} token=hunter2value")
        for leaked in (fake_bot, fake_jwt, "z" * 30, "ab" * 32,
                       "Q" * 48, "hunter2value"):
            self.assertNotIn(leaked, out)
        self.assertIn("<redacted>", out)

    def test_live_env_secret_value_scrubbed(self):
        os.environ["GORI_TEST_BOT_TOKEN"] = "live-secret-value-123"
        try:
            out = self.capture("alarm",
                               error="boom live-secret-value-123 end")
        finally:
            del os.environ["GORI_TEST_BOT_TOKEN"]
        self.assertNotIn("live-secret-value-123", out)

    def test_caption_filename_title_hashed(self):
        out = self.capture("batch", caption="Lecture 5 secret topic",
                           file_name="lecture-5.mp4",
                           title="SSC Pratham 2026",
                           error="placeholder for lecture-5.mp4 failed")
        for leaked in ("Lecture 5", "lecture-5", "SSC Pratham"):
            self.assertNotIn(leaked, out)
        self.assertIn("sha256:", out)

    def test_long_text_truncated_and_nested(self):
        out = self.capture("x", alarms=["word " * 150],
                           nested={"caption": "hi", "count": 3})
        self.assertNotIn("word " * 100, out)
        self.assertIn("truncated", out)
        self.assertIn('"count": 3', out)

    def test_normal_fields_survive(self):
        out = self.capture("topic_batch", topic_root=61731,
                           confirmed=10, reason="ok")
        data = json.loads(out)
        self.assertEqual(data["topic_root"], 61731)
        self.assertEqual(data["confirmed"], 10)
        self.assertEqual(data["reason"], "ok")


class TestB6Workflow(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.migrate = read(".github/workflows/migrate.yml")
        cls.conn = read(".github/workflows/connectivity-test.yml")

    def test_no_artifact_upload_anywhere(self):
        for y in (self.migrate, self.conn):
            self.assertNotIn("upload-artifact", y)
            self.assertNotIn("retention-days", y)
            self.assertNotIn("tee ", y)

    def test_every_migrate_secret_conditional_on_execute(self):
        known = ("TELEGRAM_SESSION", "TELEGRAM_API", "BOT_TOKEN",
                 "OLD_CHAT_ID", "NEW_CHAT_ID", "TURSO_")
        lines = [ln for ln in self.migrate.splitlines()
                 if "secrets." in ln and any(k in ln for k in known)]
        self.assertEqual(len(lines), 40)  # 8 secrets x 5 shards
        for ln in lines:
            self.assertIn("dry_run == false", ln, ln)
            self.assertIn("|| ''", ln, ln)

    def test_validate_step_has_no_secrets(self):
        # Secrets appear only in engine-step env, after validation.
        for block in re.split(r"(?m)^  shard-[0-4]:$", self.migrate)[1:]:
            validate = block.split("Run migration engine")[0]
            self.assertNotIn("secrets.", validate)

    def test_add_mask_present(self):
        self.assertEqual(self.migrate.count('echo "::add-mask::'), 5)
        self.assertEqual(self.conn.count('echo "::add-mask::'), 3)

    def test_shared_token_risk_documented(self):
        readme = read("README-DEPLOY.md")
        for needle in ("Shared-token risk", "BOT_TOKEN",
                       "TURSO_DB_TOKEN", "scoped", "dry-run",
                       "NO log artifact"):
            self.assertIn(needle, readme)


class TestDiagProbeReadOnly(unittest.TestCase):
    """Lane A diag-probe: read-only GetFile matrix, retries/flood 0."""

    def test_diag_dry_run_plan(self):
        buf = io.StringIO()
        with redirect_stdout(buf):
            code = connectivity_test.main(
                ["--mode", "diag-probe", "--msg", "64503",
                 "--control", "64504"])
        self.assertEqual(code, 0)
        plan = json.loads(buf.getvalue())
        self.assertEqual((plan["sends"], plan["writes"]), (0, 0))

    def test_diag_matrix_shape(self):
        src = read("connectivity_test.py")
        for needle in ("run_diag_probe", "GetFileRequest",
                       "tcp-abridged", "tcp-intermediate", "http",
                       "cdn-true", "other-dc", "thumb_smallest",
                       "request_retries=0", "connection_retries=0",
                       "flood_sleep_threshold=0"):
            self.assertIn(needle, src)
        vd = read(".github/workflows/verify-dest.yml")
        self.assertIn("DIAG-64503", vd)
        self.assertIn("DIAG-64503-S2", vd)
        self.assertIn("--mode diag-probe --shard 0", vd)
        self.assertIn("--mode diag-probe --shard 2", vd)


class TestLaneAPlaceholder(unittest.TestCase):
    """Lane A: forced placeholder + lane-a workflow guards."""

    def test_lane_a_workflow_hard_coded(self):
        y = read(".github/workflows/lane-a.yml")
        for needle in ("BACKUP-EDIT-TEST", "PLACEHOLDER-64503",
                       "APPEND-UP-POLICE", "APPEND-DOUBT",
                       "--placeholder-head 64503", "--topic 61731",
                       "--topic 60985", "--topic 93448",
                       "TELEGRAM_SESSION_0", "TELEGRAM_SESSION_2",
                       "doubt-skip --set 0", "doubt-skip --set 1"):
            self.assertIn(needle, y)
        # Dry-run gets no secrets.
        for ln in y.splitlines():
            if "secrets." in ln:
                self.assertIn("dry_run == false", ln, ln)

    def test_placeholder_head_validation(self):
        from gori_deploy import cli as _cli
        args = _cli.build_parser().parse_args(
            ["--shard", "0", "--topic", "61731", "--pilot", "1",
             "--placeholder-head", "64503", "--dry-run"])
        self.assertEqual(_cli.validate_args(args), "")
        bad = _cli.build_parser().parse_args(
            ["--placeholder-head", "64503", "--dry-run"])
        self.assertIn("placeholder-head", _cli.validate_args(bad))

    def test_forced_placeholder_config(self):
        from gori_fixed.engine import EngineConfig
        cfg = EngineConfig(placeholder_old_msg_ids=[64503])
        self.assertEqual(cfg.placeholder_old_msg_ids,
                         frozenset({64503}))
        with self.assertRaises(ValueError):
            EngineConfig(placeholder_old_msg_ids=[0])
        src = read("src/gori_fixed/engine.py")
        self.assertIn("forced_placeholder", src)
        adapter = read("src/gori_deploy/telethon_adapter.py")
        self.assertIn("Dummy DOCUMENT placeholder", adapter)
        self.assertIn("placeholder-{msg.old_msg_id}.txt", adapter)
        for rel in ("src/gori_deploy/turso_ledger.py",
                    "src/gori_fixed/ledger.py"):
            self.assertIn("kind=CASE", read(rel), rel)


    def test_topic_id_forum_root_reply(self):
        # Live 2026-12-23: placeholder 122637 in topic 4137 had
        # forum_topic=True, reply_to_msg_id=4137, top=None and was
        # misread as General (1), parking a correct send.
        from types import SimpleNamespace
        from gori_deploy.telethon_adapter import _topic_id_of
        msg = SimpleNamespace(reply_to=SimpleNamespace(
            reply_to_top_id=None, reply_to_msg_id=4137,
            forum_topic=True))
        self.assertEqual(_topic_id_of(msg, fallback=1), 4137)
        plain = SimpleNamespace(reply_to=SimpleNamespace(
            reply_to_top_id=None, reply_to_msg_id=999,
            forum_topic=False))
        self.assertEqual(_topic_id_of(plain, fallback=1), 1)

if __name__ == "__main__":
    unittest.main()
