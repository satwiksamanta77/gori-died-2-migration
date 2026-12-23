"""Fake-Telethon tests for residue_cleanup.py + residue-cleanup.yml.

Local only: no network, no real session, nothing deleted anywhere.
The fake store is keyed by the exact residue ids 122624/122625.
"""
import asyncio
import importlib.util
import re
import unittest
from pathlib import Path
from types import SimpleNamespace

DEPLOY = Path(__file__).resolve().parent.parent
spec = importlib.util.spec_from_file_location(
    "residue_cleanup", DEPLOY / "residue_cleanup.py")
rc = importlib.util.module_from_spec(spec)
spec.loader.exec_module(rc)

YAML = (DEPLOY / ".github" / "workflows" /
        "residue-cleanup.yml").read_text()
MARK = rc.EXPECTED_MARKER + " ts=2026-12-23T07:13:36Z"


class DocumentAttributeFilename:
    def __init__(self, file_name):
        self.file_name = file_name


def text_msg(topic=4119, text=MARK, msg_id=122624):
    return SimpleNamespace(
        id=msg_id, message=text,
        reply_to=SimpleNamespace(reply_to_top_id=topic,
                                 reply_to_msg_id=topic))


def file_msg(topic=4119, caption=MARK, name=rc.EXPECTED_FILE_NAME,
             size=66, msg_id=122625):
    return SimpleNamespace(
        id=msg_id, message=caption,
        reply_to=SimpleNamespace(reply_to_top_id=topic,
                                 reply_to_msg_id=topic),
        document=SimpleNamespace(
            size=size, mime_type="text/plain",
            attributes=[DocumentAttributeFilename(name)]))


class ChatAdminRequiredError(Exception):
    pass


class FakeClient:
    def __init__(self, account_id, messages=None, fail_delete=None,
                 delete_noop=False, backup_ids=(4119,), newest=122623):
        self.me = SimpleNamespace(id=account_id, username="fakeuser")
        self.messages = dict(messages or {})
        self.fail_delete = fail_delete
        self.delete_noop = delete_noop
        self.backup_ids = list(backup_ids)
        self.newest = newest
        self.calls = []
        self.dc_options = [SimpleNamespace(port=443)]
        self.disconnected = False

    async def connect(self):
        self.calls.append("connect")

    async def disconnect(self):
        self.disconnected = True

    async def get_me(self):
        return self.me

    async def get_entity(self, chat_id):
        self.calls.append(("get_entity", chat_id))
        return SimpleNamespace(id=chat_id)

    async def get_permissions(self, entity, user_id):
        return SimpleNamespace(is_admin=True, is_creator=False,
                               delete_messages=True)

    async def get_messages(self, entity, ids=None):
        self.calls.append(("get_messages", tuple(ids)))
        return [self.messages.get(i) for i in ids]

    async def delete_messages(self, entity, ids, revoke=True):
        self.calls.append(("delete", tuple(ids), revoke))
        if self.fail_delete:
            raise self.fail_delete
        if not self.delete_noop:
            for i in ids:
                self.messages.pop(i, None)
        return SimpleNamespace(pts_count=len(ids))

    async def iter_messages(self, entity, limit=1, reply_to=None):
        if reply_to is not None:
            for i in self.backup_ids[:limit]:
                yield SimpleNamespace(id=i)
        elif self.newest is not None:
            yield SimpleNamespace(id=self.newest)

    def delete_calls(self):
        return [c for c in self.calls
                if isinstance(c, tuple) and c[0] == "delete"]


def pair():
    return {122624: text_msg(), 122625: file_msg()}


def run_delete(client):
    return asyncio.run(rc.run_delete(client, env={}))


def run_verify(client):
    return asyncio.run(rc.run_verify(client, env={}))


SHARED = rc.EXPECTED_ACCOUNT_ID["delete"]
SHARD2 = rc.EXPECTED_ACCOUNT_ID["verify"]


class TestDelete(unittest.TestCase):
    def test_happy_path_one_revoke_delete(self):
        c = FakeClient(SHARED, pair())
        r = run_delete(c)
        self.assertTrue(r["pass"], r)
        self.assertEqual(r["state"], "deleted")
        self.assertTrue(r["deleted_verified_as_deleter"])
        self.assertFalse(r["cross_account_verified"])
        self.assertEqual(c.messages, {})
        self.assertEqual(c.delete_calls(),
                         [("delete", (122624, 122625), True)])
        self.assertTrue(all(o.port == 80 for o in c.dc_options))
        self.assertTrue(c.disconnected)

    def test_already_absent_no_delete_claimed(self):
        c = FakeClient(SHARED, {})
        r = run_delete(c)
        self.assertTrue(r["pass"])
        self.assertEqual(r["state"], "already_absent_as_shared")
        self.assertEqual(c.delete_calls(), [])

    def test_partial_present_deletes_only_present(self):
        c = FakeClient(SHARED, {122625: file_msg()})
        r = run_delete(c)
        self.assertTrue(r["pass"], r)
        self.assertEqual(c.delete_calls(), [("delete", (122625,), True)])

    def test_marker_mismatch_refuses_nothing_deleted(self):
        msgs = pair()
        msgs[122624] = text_msg(text="some other message")
        c = FakeClient(SHARED, msgs)
        r = run_delete(c)
        self.assertFalse(r["pass"])
        self.assertIn("marker", r["error"])
        self.assertEqual(c.delete_calls(), [])
        self.assertEqual(len(c.messages), 2)

    def test_wrong_topic_refuses(self):
        msgs = pair()
        msgs[122625] = file_msg(topic=4137)
        c = FakeClient(SHARED, msgs)
        r = run_delete(c)
        self.assertFalse(r["pass"])
        self.assertIn("topic 4137", r["error"])
        self.assertEqual(c.delete_calls(), [])

    def test_unreadable_topic_refuses(self):
        msgs = pair()
        msgs[122624] = SimpleNamespace(id=122624, message=MARK,
                                       reply_to=None)
        c = FakeClient(SHARED, msgs)
        r = run_delete(c)
        self.assertFalse(r["pass"])
        self.assertEqual(c.delete_calls(), [])

    def test_wrong_file_name_or_size_refuses(self):
        for bad in (file_msg(name="course-video.mp4"),
                    file_msg(size=123456)):
            c = FakeClient(SHARED, {122624: text_msg(), 122625: bad})
            r = run_delete(c)
            self.assertFalse(r["pass"], r)
            self.assertEqual(c.delete_calls(), [])

    def test_wrong_account_refuses(self):
        # Shard 0 (the sender) or shard 2 must never run the delete.
        for acct in (5229484463, SHARD2):
            c = FakeClient(acct, pair())
            r = run_delete(c)
            self.assertFalse(r["pass"])
            self.assertIn("expected delete account", r["error"])
            self.assertEqual(c.delete_calls(), [])

    def test_admin_rights_failure_exact_no_retry(self):
        c = FakeClient(SHARED, pair(),
                       fail_delete=ChatAdminRequiredError(
                           "Chat admin privileges are required"))
        r = run_delete(c)
        self.assertFalse(r["pass"])
        self.assertTrue(r["admin_rights_failure"])
        self.assertIn("ChatAdminRequiredError", r["error"])
        self.assertIn("not retried", r["error"])
        self.assertEqual(len(c.delete_calls()), 1)   # exactly one attempt
        self.assertEqual(len(c.messages), 2)

    def test_still_present_after_delete_fails(self):
        c = FakeClient(SHARED, pair(), delete_noop=True)
        r = run_delete(c)
        self.assertFalse(r["pass"])
        self.assertIn("still present as deleter", r["error"])
        self.assertEqual(len(c.delete_calls()), 1)


class TestVerify(unittest.TestCase):
    def test_gone_clean_newest_passes_read_only(self):
        c = FakeClient(SHARD2, {})
        r = run_verify(c)
        self.assertTrue(r["pass"], r)
        self.assertEqual(r["absent_cross_account"], [122624, 122625])
        self.assertTrue(r["backup_topic_clean"])
        self.assertEqual(r["dest_newest_id"], 122623)
        self.assertEqual(c.delete_calls(), [])

    def test_still_present_cross_account_fails(self):
        c = FakeClient(SHARD2, pair())
        r = run_verify(c)
        self.assertFalse(r["pass"])
        self.assertIn("STILL present cross-account", r["error"])
        self.assertEqual(c.delete_calls(), [])

    def test_backup_topic_dirty_fails(self):
        c = FakeClient(SHARD2, {}, backup_ids=[122700, 4119])
        r = run_verify(c)
        self.assertFalse(r["pass"])
        self.assertIn("Backup topic not clean", r["error"])

    def test_wrong_account_refuses(self):
        # The deleter (shared) verifying its own delete proves nothing.
        c = FakeClient(SHARED, {})
        r = run_verify(c)
        self.assertFalse(r["pass"])
        self.assertIn("expected verify account", r["error"])


class TestCli(unittest.TestCase):
    ENV = {"TELEGRAM_SESSION": "x", "TELEGRAM_API_ID": "1",
           "TELEGRAM_API_HASH": "h",
           "NEW_CHAT_ID": str(rc.DEST_CHAT_ID),
           "GORI_RESIDUE_CLEANUP_CONFIRM": "DELETE-RESIDUE"}

    def test_dry_run_default_no_env(self):
        self.assertEqual(rc.main(["--mode", "delete"], environ={}), 0)
        self.assertEqual(rc.main(["--mode", "verify"], environ={}), 0)

    def test_execute_requires_confirm(self):
        env = {k: v for k, v in self.ENV.items()
               if k != "GORI_RESIDUE_CLEANUP_CONFIRM"}
        self.assertEqual(
            rc.main(["--mode", "delete", "--execute"], environ=env), 4)

    def test_wrong_dest_chat_refuses(self):
        env = dict(self.ENV, NEW_CHAT_ID="-1009999999999")
        self.assertEqual(
            rc.main(["--mode", "delete", "--execute"], environ=env,
                    client_factory=lambda e: FakeClient(SHARED, pair())),
            4)

    def test_bare_dest_id_normalizes(self):
        env = dict(self.ENV, NEW_CHAT_ID="1003743422681")
        rc_code = rc.main(
            ["--mode", "delete", "--execute"], environ=env,
            client_factory=lambda e: FakeClient(SHARED, pair()))
        self.assertEqual(rc_code, 0)

    def test_no_scope_overrides_in_cli(self):
        # ids/topic/dest/account are constants: no flags may widen them.
        src = (DEPLOY / "residue_cleanup.py").read_text()
        for flag in ("--ids", "--topic", "--chat", "--account",
                     "--message"):
            self.assertNotIn(flag, src)
        self.assertEqual(rc.RESIDUE_IDS, (122624, 122625))
        self.assertEqual(rc.BACKUP_TOPIC_ID, 4119)
        self.assertEqual(rc.DEST_CHAT_ID, -1003743422681)


class TestResidueWorkflowYaml(unittest.TestCase):
    def test_dispatch_only_no_schedule(self):
        self.assertIn("workflow_dispatch:", YAML)
        triggers = [ln.strip() for ln in YAML.splitlines()
                    if ln.strip() in ("schedule:", "repository_dispatch:",
                                      "push:", "pull_request:")]
        self.assertEqual(triggers, [])

    def test_confirm_gate_and_permissions_and_pins(self):
        self.assertIn("inputs.confirm == 'DELETE-RESIDUE'", YAML)
        self.assertIn("permissions:\n  contents: read", YAML)
        self.assertEqual(YAML.count("timeout-minutes: 10"), 2)
        uses = re.findall(r"uses: (actions/[\w-]+)@(\S+)", YAML)
        self.assertEqual(len(uses), 4)
        for _a, ref in uses:
            self.assertRegex(ref, r"^[0-9a-f]{40}$")
        # Same pinned SHAs as session-test/migrate.
        self.assertIn("actions/checkout@"
                      "3d3c42e5aac5ba805825da76410c181273ba90b1", YAML)
        self.assertIn("actions/setup-python@"
                      "6d4fd22b20465ccc0f7354476588e8df7c9ca0e0", YAML)

    def test_sequential_jobs_verify_always(self):
        self.assertIn("needs: delete-residue", YAML)
        self.assertIn("always() && inputs.confirm == 'DELETE-RESIDUE'",
                      YAML)
        self.assertIn("group: gori2-session-test", YAML)
        self.assertIn("group: gori2-shard-2", YAML)
        self.assertNotIn("max-parallel", YAML)  # two fixed jobs, no matrix

    def test_each_job_only_own_session(self):
        delete_job, verify_job = YAML.split("\n  verify-cross-account:")
        self.assertIn("secrets.TELEGRAM_SESSION }}", delete_job)
        self.assertNotIn("TELEGRAM_SESSION_", delete_job.split("steps:")[1]
                         .replace("TELEGRAM_SESSION:", ""))
        self.assertIn("secrets.TELEGRAM_SESSION_2", verify_job)
        self.assertNotIn("secrets.TELEGRAM_SESSION }}", verify_job)
        for shard in ("_0", "_1", "_3", "_4"):
            self.assertNotIn(f"secrets.TELEGRAM_SESSION{shard}", YAML)

    def test_no_other_secrets_or_doors(self):
        for name in ("BOT_TOKEN", "TURSO", "MIGRATE_KEY", "WORKER_URL",
                     "OLD_CHAT_ID"):
            self.assertNotIn(name, YAML)
        self.assertIn("residue_cleanup.py --execute --mode delete", YAML)
        self.assertIn("residue_cleanup.py --execute --mode verify", YAML)


if __name__ == "__main__":
    unittest.main()
