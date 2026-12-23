"""Fake-Telethon tests for session_test.py + session-test.yml.

Local only: no network, no real session, nothing sent anywhere.
"""
import asyncio
import importlib.util
import re
import unittest
from pathlib import Path
from types import SimpleNamespace

DEPLOY = Path(__file__).resolve().parent.parent
spec = importlib.util.spec_from_file_location(
    "session_test", DEPLOY / "session_test.py")
st = importlib.util.module_from_spec(spec)
spec.loader.exec_module(st)

YAML = (DEPLOY / ".github" / "workflows" / "session-test.yml").read_text()


class FakeClient:
    def __init__(self, fail_on=None, me=True):
        self.fail_on = fail_on
        self.me = SimpleNamespace(id=111, username="fakeuser") if me else None
        self.messages = {}          # id -> SimpleNamespace
        self.next_id = 1000
        self.calls = []
        self.dc_options = [SimpleNamespace(port=443)]
        self.disconnected = False

    async def connect(self):
        self.calls.append("connect")

    async def disconnect(self):
        self.disconnected = True

    async def get_me(self):
        self.calls.append("get_me")
        return self.me

    async def get_entity(self, chat_id):
        self.calls.append(("get_entity", chat_id))
        return SimpleNamespace(id=chat_id)

    async def iter_messages(self, entity, limit=1):
        yield SimpleNamespace(id=424242 if entity.id < -200 else 313131)

    async def send_message(self, entity, text, reply_to=None):
        self.calls.append(("send_message", reply_to))
        if self.fail_on == "text":
            raise RuntimeError("boom text")
        self.next_id += 1
        msg = SimpleNamespace(id=self.next_id, message=text)
        self.messages[msg.id] = msg
        return msg

    async def send_file(self, entity, payload, caption=None, reply_to=None):
        self.calls.append(("send_file", reply_to, payload.name))
        if self.fail_on == "file":
            raise RuntimeError("boom file")
        self.next_id += 1
        msg = SimpleNamespace(id=self.next_id, message=caption)
        self.messages[msg.id] = msg
        return msg

    async def get_messages(self, entity, ids=None):
        return self.messages.get(ids)

    async def delete_messages(self, entity, ids, revoke=True):
        self.calls.append(("delete", tuple(ids), revoke))
        if self.fail_on == "delete":
            raise RuntimeError("boom delete")
        for i in ids:
            self.messages.pop(i, None)


def run(client, **kw):
    return asyncio.run(st.run_account_test(
        client, shard="0", run_id="999", source_id=-100111,
        dest_id=-100222, env={}, **kw))


class TestAccountFlow(unittest.TestCase):
    def test_happy_path_send_verify_delete_gone(self):
        c = FakeClient()
        r = run(c)
        self.assertTrue(r["pass"])
        self.assertTrue(r["deleted_verified"])
        self.assertEqual(len(r["sent_ids"]), 2)
        self.assertEqual(c.messages, {})          # nothing remains
        self.assertTrue(c.disconnected)
        self.assertEqual(r["account_id"], 111)
        self.assertIn("GORI-SESSION-TEST shard=0 run=999", r["marker"])
        sends = [x for x in c.calls if isinstance(x, tuple)
                 and x[0].startswith("send")]
        self.assertEqual(len(sends), 2)            # exactly one attempt each
        self.assertTrue(all(s[1] == 4119 for s in sends))  # Backup topic
        self.assertTrue(all(o.port == 80 for o in c.dc_options))

    def test_deleted_verified_is_sender_only_not_cross_account(self):
        # Gate 3 lesson: shard 0 passed sender-view verify while its
        # pair still existed for everyone else. The result must say so.
        r = run(FakeClient())
        self.assertTrue(r["deleted_verified"])
        self.assertEqual(r["deleted_verified_scope"], "sender_only")
        self.assertFalse(r["cross_account_verified"])

    def test_file_failure_still_deletes_text_no_retry(self):
        c = FakeClient(fail_on="file")
        r = run(c)
        self.assertFalse(r["pass"])
        self.assertIn("boom file", r["error"])
        self.assertTrue(r["deleted_verified"])     # cleanup worked
        self.assertEqual(c.messages, {})
        sends = [x for x in c.calls if isinstance(x, tuple)
                 and x[0].startswith("send")]
        self.assertEqual(len(sends), 2)            # no blind retry

    def test_text_failure_sends_nothing_else(self):
        c = FakeClient(fail_on="text")
        r = run(c)
        self.assertFalse(r["pass"])
        self.assertEqual(r["sent_ids"], [])
        self.assertEqual(c.messages, {})

    def test_unauthorized_session_fails_clean(self):
        c = FakeClient(me=False)
        r = run(c)
        self.assertFalse(r["pass"])
        self.assertIn("not authorized", r["error"])
        self.assertEqual(c.messages, {})

    def test_delete_failure_reported_not_hidden(self):
        c = FakeClient(fail_on="delete")
        r = run(c)
        self.assertFalse(r["pass"])
        self.assertFalse(r["deleted_verified"])
        self.assertEqual(len(c.messages), 2)       # honestly still there


class TestBotAndCli(unittest.TestCase):
    def test_bot_get_me_only(self):
        c = FakeClient()
        r = asyncio.run(st.run_bot_test(c, env={}))
        self.assertTrue(r["pass"])
        self.assertFalse(any(isinstance(x, tuple) and x[0].startswith("send")
                             for x in c.calls))

    def test_dry_run_default_no_env(self):
        self.assertEqual(st.main(["--shard", "0"], environ={}), 0)

    def test_execute_requires_confirm(self):
        env = {n: "x" for n in st.ACCOUNT_ENV}
        self.assertEqual(
            st.main(["--execute"], environ=env), 4)

    def test_execute_missing_env_names_only(self):
        env = {"GORI_SESSION_TEST_CONFIRM": "SEND-TEST"}
        self.assertEqual(st.main(["--execute"], environ=env), 4)

    def test_execute_with_fake_factory(self):
        env = {n: "1" for n in st.ACCOUNT_ENV}
        env["GORI_SESSION_TEST_CONFIRM"] = "SEND-TEST"
        env["OLD_CHAT_ID"] = "-100111"
        env["NEW_CHAT_ID"] = "-100222"
        rc = st.main(["--execute", "--shard", "2", "--run-id", "7"],
                     environ=env,
                     client_factory=lambda e, m: FakeClient())
        self.assertEqual(rc, 0)


class TestSessionWorkflowYaml(unittest.TestCase):
    def test_dispatch_only_no_schedule(self):
        self.assertIn("workflow_dispatch:", YAML)
        triggers = [ln.strip() for ln in YAML.splitlines()
                    if ln.strip() in ("schedule:", "repository_dispatch:",
                                      "push:", "pull_request:")]
        self.assertEqual(triggers, [])

    def test_sequential_matrix_fail_fast_false(self):
        self.assertIn("max-parallel: 1", YAML)
        self.assertIn("fail-fast: false", YAML)
        for n in range(5):
            self.assertIn(f"secret_name: TELEGRAM_SESSION_{n}", YAML)
        self.assertIn("secret_name: TELEGRAM_SESSION\n", YAML)

    def test_each_job_only_own_session(self):
        self.assertIn("secrets[matrix.secret_name]", YAML)
        # No hard-coded per-shard session secret anywhere in the file.
        self.assertNotRegex(YAML, r"secrets\.TELEGRAM_SESSION")
        # Bot token only in bot job, after account matrix.
        self.assertEqual(YAML.count("secrets.BOT_TOKEN"), 1)
        self.assertIn("needs: account", YAML)

    def test_confirm_gate_and_permissions_and_pins(self):
        self.assertIn("inputs.confirm == 'SEND-TEST'", YAML)
        self.assertIn("permissions:\n  contents: read", YAML)
        self.assertIn("timeout-minutes: 10", YAML)
        uses = re.findall(r"uses: (actions/[\w-]+)@(\S+)", YAML)
        self.assertEqual(len(uses), 4)
        for _a, ref in uses:
            self.assertRegex(ref, r"^[0-9a-f]{40}$")
        self.assertNotIn("MUST-PIN", YAML)

    def test_no_migrate_or_turso_secrets(self):
        for name in ("TURSO", "MIGRATE_KEY", "WORKER_URL"):
            self.assertNotIn(name, YAML)


if __name__ == "__main__":
    unittest.main()
