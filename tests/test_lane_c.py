"""Lane C: wave/disk budget, fingerprint/session guard. No network/secrets."""
import os, sys, time, unittest
sys.path.insert(0, os.path.join(os.path.dirname(__file__), "..", "src"))

from gori_fixed.engine import Engine, EngineConfig
from gori_fixed.ledger import Ledger
from gori_fixed.models import DefiniteSendError, DestMessage, SourceMessage
from gori_deploy.telethon_adapter import (TelethonTransport, fingerprint_profile,
                                          session_hash)
from gori_deploy import cli

NOW = [1_700_000_000.0]
clock = lambda: NOW[0]


class FakeTransport:
    def __init__(self):
        self.sent = []
        self.dest = []
        self.next_id = 9000
    def _commit(self, dest_topic_id, msg, caption):
        self.sent.append(msg.old_msg_id); self.next_id += 1
        self.dest.append(DestMessage(self.next_id, dest_topic_id,
                                     msg.fingerprint, caption, msg.file_name,
                                     msg.size, duration=msg.duration,
                                     kind=msg.kind, grouped_id=msg.grouped_id))
        return self.next_id
    def list_dest(self, dest_topic_id):
        return [d for d in self.dest if d.dest_topic_id == dest_topic_id]
    def search_dest(self, dest_topic_id, fingerprint="", marker_prefix=""):
        out = self.list_dest(dest_topic_id)
        if fingerprint:
            out = [d for d in out if d.fingerprint == fingerprint]
        return out
    def send(self, dest_topic_id, msg, caption):
        return self._commit(dest_topic_id, msg, caption)
    def bot_copy(self, dest_topic_id, msg, caption):
        raise DefiniteSendError("no bot", meta={})
    def send_album(self, dest_topic_id, msgs, captions):
        return [self._commit(dest_topic_id, m, c) for m, c in zip(msgs, captions)]
    def send_placeholder(self, dest_topic_id, msg, text):
        self.next_id += 1; return self.next_id
    def find_topics(self, title): return []
    def create_topic(self, title, random_id): return 555
    def delete_messages(self, dest_topic_id, ids): return {}
    def get_message(self, new_msg_id):
        for d in self.dest:
            if d.new_msg_id == new_msg_id:
                return d
        return None


def msg(old, size=100, grouped=None):
    return SourceMessage(10, old, "media", f"f{old}.mp4", size, 60, "cap",
                         grouped_id=grouped)


def setup(cfg=None):
    NOW[0] = 1_700_000_000.0
    led, tr = Ledger(), FakeTransport()
    led.upsert_topic(10, "course", True, True, top_msg=999)
    led.set_dest_mapping(10, 555, "course")
    eng = Engine(led, tr, cfg or EngineConfig(), sleeper=lambda s: None, clock=clock)
    claim = led.claim(10, "shard-1", eng.cfg.lease_seconds,
                      eng.cfg.budget_seconds, now=clock())
    return led, tr, eng, claim


class TestWaveBudget(unittest.TestCase):
    def test_byte_budget_stops_before_exceeding_no_attempt_burned(self):
        led, tr, eng, claim = setup(EngineConfig(max_wave_bytes=250))
        r = eng.process_topic(claim, 555, [msg(1), msg(2), msg(3)])
        self.assertEqual(tr.sent, [1, 2])
        self.assertTrue(r.budget_stop)
        self.assertEqual(r.parked_at, 3)
        self.assertIn("wave_budget", r.reason)
        row = led.upload(10, 3)
        self.assertTrue(row is None or row["attempts"] == 0)

    def test_first_message_over_budget_still_runs_no_deadlock(self):
        led, tr, eng, claim = setup(EngineConfig(max_wave_bytes=50))
        r = eng.process_topic(claim, 555, [msg(1, size=100)])
        self.assertEqual(tr.sent, [1])
        self.assertFalse(r.budget_stop)

    def test_time_budget_stops_at_head(self):
        led, tr, eng, claim = setup(EngineConfig(budget_seconds=10,
                                                 lease_seconds=3600))
        orig_send = tr.send
        def slow_send(d, m, c):
            NOW[0] += 20
            return orig_send(d, m, c)
        tr.send = slow_send
        r = eng.process_topic(claim, 555, [msg(1), msg(2)])
        self.assertEqual(tr.sent, [1])
        self.assertTrue(r.budget_stop)
        self.assertEqual(r.parked_at, 2)

    def test_album_byte_cap_parks_whole_never_splits(self):
        led, tr, eng, claim = setup(EngineConfig(max_album_bytes=150))
        r = eng.process_topic(claim, 555,
                              [msg(1, grouped=7), msg(2, grouped=7)])
        self.assertEqual(tr.sent, [])
        self.assertEqual(r.parked_at, 1)
        self.assertIn("album_too_large_bytes", r.reason)

    def test_bad_budget_config_refused(self):
        with self.assertRaises(ValueError):
            EngineConfig(max_wave_bytes=-1)
        with self.assertRaises(ValueError):
            EngineConfig(max_album_bytes=True)


class TestAdapterBudgetFingerprint(unittest.TestCase):
    def test_disk_precheck_refuses_before_download(self):
        t = TelethonTransport(client=object())
        with self.assertRaises(DefiniteSendError) as cm:
            t._check_disk("/tmp", 10**15)
        self.assertEqual(cm.exception.meta["phase"], "disk")

    def test_disk_precheck_passes_small(self):
        t = TelethonTransport(client=object(), disk_reserve_bytes=0)
        t._check_disk("/tmp", 1)  # no raise

    def test_deadline_caps_download_not_send_grace(self):
        t = TelethonTransport(client=object())
        t.set_wave_deadline(time.time() + 30)
        self.assertLessEqual(t._deadline_cap(1800, "download"), 30)
        self.assertGreater(t._deadline_cap(1800, "send"), 30)
        t.set_wave_deadline(time.time() - 1)
        with self.assertRaises(DefiniteSendError):
            t._deadline_cap(1800, "download")

    def test_session_hash_equality_only(self):
        self.assertEqual(session_hash("abc"), session_hash("abc"))
        self.assertNotEqual(session_hash("abc"), session_hash("abd"))
        self.assertEqual(len(session_hash("abc")), 64)

    def test_fingerprint_profile_known_and_unknown(self):
        p = fingerprint_profile("desktop-linux")
        self.assertEqual(p["device_model"], "Desktop")
        with self.assertRaises(ValueError):
            fingerprint_profile("nope")

    def test_from_env_session_hash_mismatch_refuses_before_telethon(self):
        env = {"TELEGRAM_SESSION": "x", "TELEGRAM_API_ID": "1",
               "TELEGRAM_API_HASH": "h", "OLD_CHAT_ID": "-1001",
               "NEW_CHAT_ID": "-1002", "BOT_TOKEN": "b",
               "GORI_SESSION_HASH_EXPECTED": "0" * 64}
        with self.assertRaises(ValueError):
            TelethonTransport.from_env(environ=env)

    def test_cli_wave_args_validate(self):
        args = cli.build_parser().parse_args(["--max-wave-gb", "2",
                                              "--max-album-gb", "1"])
        self.assertEqual(cli.validate_args(args), "")
        bad = cli.build_parser().parse_args(["--max-wave-gb", "-1"])
        self.assertIn(">= 0", cli.validate_args(bad))


if __name__ == "__main__":
    unittest.main()
