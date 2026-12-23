import io
import os
import sys
import unittest
from contextlib import redirect_stdout

sys.path.insert(0, os.path.join(os.path.dirname(__file__), "..", "src"))
from gori_deploy import cli  # noqa: E402


class CliTest(unittest.TestCase):
    def run_cli(self, argv, env=None):
        buf = io.StringIO()
        with redirect_stdout(buf):
            code = cli.main(argv) if env is None else None
        return code, buf.getvalue()

    def test_dry_run_default_no_env(self):
        code, out = self.run_cli(["--shard", "0", "--pilot", "10"])
        self.assertEqual(code, 0)
        self.assertIn("DRY-RUN", out)
        self.assertIn("pending=678", out)
        self.assertIn("would_process=10", out)
        self.assertIn("64503", out)
        self.assertIn("No sends, no writes", out)

    def test_dry_run_topic_filter(self):
        code, out = self.run_cli(["--topic", "60985"])
        self.assertEqual(code, 0)
        self.assertIn("pending=1", out)

    def test_budget_must_be_below_lease(self):
        code, out = self.run_cli(
            ["--budget-minutes", "48", "--lease-minutes", "40"])
        self.assertEqual(code, 4)
        self.assertIn("must be < lease", out)

    def test_invalid_shard(self):
        code, _ = self.run_cli(["--shard", "9"])
        self.assertEqual(code, 4)

    def test_execute_requires_confirm_and_env_names_only(self):
        args = cli.build_parser().parse_args(["--execute", "--shard", "0"])
        buf = io.StringIO()
        with redirect_stdout(buf):
            code = cli.execute(args, env={})
        self.assertEqual(code, 4)
        self.assertIn("GORI_EXECUTE_CONFIRM", buf.getvalue())
        with redirect_stdout(buf):
            code = cli.execute(args, env={"GORI_EXECUTE_CONFIRM": "1"})
        self.assertEqual(code, 4)
        self.assertIn("TELEGRAM_SESSION", buf.getvalue())


class ExecuteEpochTest(unittest.TestCase):
    """B3: --execute fails closed without EXPECTED_DB_EPOCH, and a
    mismatched epoch refuses before any claim."""

    def full_env(self, **extra):
        return {"GORI_EXECUTE_CONFIRM": "1",
                **{n: "x" for n in cli.REQUIRED_ENV}, **extra}

    def test_execute_missing_epoch_config_exit4_ledger_untouched(self):
        args = cli.build_parser().parse_args(
            ["--execute", "--shard", "0"])
        for env in (self.full_env(),
                    self.full_env(EXPECTED_DB_EPOCH=""),
                    self.full_env(EXPECTED_DB_EPOCH="   ")):
            buf = io.StringIO()
            with redirect_stdout(buf):
                # object() ledger: any touch would AttributeError,
                # proving the refusal happens before ledger reads.
                code = cli.execute(args, env=env, ledger=object(),
                                   transport=object())
            self.assertEqual(code, 4)
            self.assertIn("EXPECTED_DB_EPOCH", buf.getvalue())

    def test_execute_epoch_mismatch_refuses_before_claim(self):
        from gori_fixed.models import FencingError
        calls = []

        class Ledger:
            def assert_epoch(self, expected):
                calls.append(("assert_epoch", expected))
                raise FencingError("DB epoch mismatch (test)")

            def __getattr__(self, name):
                raise AssertionError(f"ledger.{name} before epoch ok")

        args = cli.build_parser().parse_args(
            ["--execute", "--shard", "0"])
        buf = io.StringIO()
        with redirect_stdout(buf):
            code = cli.execute(
                args, env=self.full_env(EXPECTED_DB_EPOCH="epoch-1"),
                ledger=Ledger(), transport=object())
        self.assertEqual(code, 3)  # fencing / loop alarm
        self.assertEqual(calls, [("assert_epoch", "epoch-1")])
        self.assertIn("epoch", buf.getvalue())


class ExecuteWiringTest(unittest.TestCase):
    """CLI + real Engine + sqlite reference ledger + fake transport."""

    def test_pilot_execute_exactly_once(self):
        from gori_fixed.ledger import Ledger
        from gori_fixed.models import DestMessage, SourceMessage

        inner = Ledger()
        inner.set_epoch("epoch-test")
        inner.upsert_topic(61731, "Pratham", closed=True, allowed=True)
        inner.set_dest_mapping(61731, 4137)
        order = []
        msgs = [SourceMessage(61731, 64503 + i, file_name=f"f{i}.mp4",
                              size=100 + i, caption=f"lec {i}",
                              media_kind="video") for i in range(3)]

        class LedgerAdapter:
            def __getattr__(self, name):
                return getattr(inner, name)

            def assert_epoch(self, expected):
                order.append("assert_epoch")
                return inner.assert_epoch(expected)

            def claim(self, *a, **kw):
                order.append("claim")
                return inner.claim(*a, **kw)

            def pending_topics(self, limit=20):
                return [inner.topic(61731)]

            def pending_uploads(self, topic_root, limit=500):
                done = {r["old_msg_id"] for r in inner.uploads_light(topic_root)
                        if r["status"] in ("done", "dead", "skipped")}
                return [{"old_msg_id": m.old_msg_id} for m in msgs
                        if m.old_msg_id not in done][:limit]

            def checkpoint(self, topic_root, limit=None):
                return {"cursor": inner.topic(topic_root)["cursor"],
                        "pending": [], "status": "open"}

        class Transport:
            def __init__(self):
                self.dest, self.next_id, self.sends = [], 9000, 0

            def fetch_source_messages(self, topic_root, ids):
                return [m for m in msgs if m.old_msg_id in ids]

            def list_dest(self, dest_topic_id):
                return list(self.dest)

            def search_dest(self, dest_topic_id, fingerprint="",
                            marker_prefix=""):
                return [d for d in self.dest
                        if not marker_prefix
                        or d.marker_key_prefix == marker_prefix]

            def send(self, dest_topic_id, msg, caption):
                self.sends += 1
                self.next_id += 1
                self.dest.append(DestMessage(
                    self.next_id, dest_topic_id, msg.fingerprint, caption,
                    msg.file_name, msg.size, kind=msg.kind))
                return self.next_id

            def get_message(self, new_msg_id):
                return next((d for d in self.dest
                             if d.new_msg_id == new_msg_id), None)

            def bot_copy(self, *a):
                raise AssertionError("bot fallback must not run")

            def send_placeholder(self, *a):
                raise AssertionError("no placeholder expected")

            def send_album(self, *a):
                raise AssertionError("no album expected")

            def find_topics(self, title):
                return []

            def create_topic(self, title, random_id):
                raise AssertionError("mapping exists")

            def delete_messages(self, dest_topic_id, ids):
                return {"confirmed_gone": []}

        env = {"GORI_EXECUTE_CONFIRM": "1",
               "EXPECTED_DB_EPOCH": "epoch-test",
               **{n: "x" for n in cli.REQUIRED_ENV}}
        args = cli.build_parser().parse_args(
            ["--execute", "--shard", "0", "--pilot", "2",
             "--topic", "61731"])
        transport = Transport()
        # B3: CLI must pass the epoch into EngineConfig too (engine
        # re-asserts in process), not only assert pre-claim itself.
        import gori_fixed.engine as engine_mod
        captured = {}
        real_config = engine_mod.EngineConfig

        def capturing_config(*a, **kw):
            captured.update(kw)
            return real_config(*a, **kw)

        engine_mod.EngineConfig = capturing_config
        buf = io.StringIO()
        try:
            with redirect_stdout(buf):
                code = cli.execute(args, env=env,
                                   ledger=LedgerAdapter(),
                                   transport=transport)
        finally:
            engine_mod.EngineConfig = real_config
        self.assertEqual(code, 0, buf.getvalue())
        self.assertEqual(transport.sends, 2)  # pilot cap honoured
        self.assertEqual(len(transport.dest), 2)
        self.assertEqual(captured.get("expected_epoch"), "epoch-test")
        self.assertLess(order.index("assert_epoch"),
                        order.index("claim"))


if __name__ == "__main__":
    unittest.main()
