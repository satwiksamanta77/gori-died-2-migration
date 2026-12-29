"""Continuous backfill chain simulation (2026-12-29).

Pure decide() stop rules + fake-client CAS double-start + CLI
continuous validation. No network, no Telegram, no Turso.
"""
import os
import sys
import unittest

sys.path.insert(0, os.path.join(os.path.dirname(__file__), "..", "src"))

from gori_deploy import chain
from gori_deploy.cli import build_parser, validate_args


class DecideTests(unittest.TestCase):
    def test_disabled_stops(self):
        self.assertEqual(chain.decide(0, 100, 100, 10, 5, 0)[0], "stop")

    def test_pending_zero_completes_and_disables(self):
        action, reason, np_, enabled = chain.decide(1, 0, 0, 10, 5, 0)
        self.assertEqual((action, enabled), ("stop", 0))
        self.assertIn("complete", reason)

    def test_parked_only_stops_but_stays_enabled(self):
        action, reason, np_, enabled = chain.decide(1, 0, 7, 10, 5, 0)
        self.assertEqual((action, enabled), ("stop", 1))
        self.assertIn("parked", reason)

    def test_progress_dispatches_and_resets_no_progress(self):
        action, reason, np_, enabled = chain.decide(1, 50, 50, 200, 100, 1)
        self.assertEqual((action, np_, enabled), ("dispatch", 0, 1))

    def test_first_no_progress_retries_once(self):
        action, reason, np_, enabled = chain.decide(1, 50, 50, 100, 100, 0)
        self.assertEqual((action, np_), ("dispatch", 1))

    def test_second_no_progress_alarm_stops_and_disables(self):
        action, reason, np_, enabled = chain.decide(1, 50, 50, 100, 100, 1)
        self.assertEqual((action, enabled), ("stop", 0))
        self.assertIn("no_progress", reason)

    def test_first_run_no_baseline_dispatches(self):
        action, *_ = chain.decide(1, 50, 50, 100, None, 0)
        self.assertEqual(action, "dispatch")


class FakeResult:
    def __init__(self, rows=None, rows_written=0):
        self.rows = rows or []
        self.rows_written = rows_written

    def one(self):
        return self.rows[0] if self.rows else None


class FakeClient:
    """Minimal chain_state + counts fake with real CAS semantics."""

    def __init__(self, enabled=1, actionable=50, total=50, done=100,
                 last_done=50):
        self.state = {"enabled": enabled, "generation": 0,
                      "last_done": last_done, "no_progress": 0,
                      "claimed_generation": -1,
                      "note": None}
        self.actionable, self.total, self.done = actionable, total, done

    def execute(self, sql, args=(), idempotent=None):
        s = " ".join(sql.split())
        if s.startswith("CREATE TABLE") or s.startswith("INSERT OR IGNORE"):
            return FakeResult()
        if s.startswith("PRAGMA"):
            return FakeResult([{"name": n} for n in
                               ("id", "enabled", "generation",
                                "claimed_generation", "last_done",
                                "no_progress", "updated_at", "note")])
        if s.startswith("SELECT enabled"):
            return FakeResult([dict(self.state)])
        if s.startswith("UPDATE chain_state"):
            enabled, last_done, np_, _ts, note, gen = args
            if self.state["generation"] != gen:
                return FakeResult(rows_written=0)
            self.state.update(enabled=enabled, last_done=last_done,
                              no_progress=np_, note=note,
                              generation=gen + 1)
            return FakeResult(rows_written=1)
        if "COUNT(*) n" in s and "status='done'" in s:
            return FakeResult([{"n": self.done}])
        if "retry_after" in s:
            return FakeResult([{"n": self.actionable}])
        if "COUNT(*) n" in s:
            return FakeResult([{"n": self.total}])
        raise AssertionError(sql)


class ChainNextTests(unittest.TestCase):
    def test_dispatch_once_and_cas_blocks_double_start(self):
        client = FakeClient()
        dispatched = []
        fake_dispatch = lambda env=None, generation=None: dispatched.append(1) or 204
        action, _ = chain.chain_next(client, cooldown=0,
                                     dispatch=fake_dispatch,
                                     sleep=lambda s: None,
                                     log=lambda *a: None)
        self.assertEqual(action, "dispatch")
        self.assertEqual(len(dispatched), 1)
        # Racing second chain job with stale generation: CAS loses.
        won = chain.cas_update(client, 0, 1, 100, 0, "racer")
        self.assertFalse(won)

    def test_complete_stops_without_dispatch(self):
        client = FakeClient(actionable=0, total=0)
        dispatched = []
        action, reason = chain.chain_next(
            client, cooldown=0,
            dispatch=lambda env=None, generation=None: dispatched.append(1) or 204,
            sleep=lambda s: None, log=lambda *a: None)
        self.assertEqual(action, "stop")
        self.assertEqual(dispatched, [])
        self.assertEqual(client.state["enabled"], 0)

    def test_parked_only_no_dispatch_stays_enabled(self):
        client = FakeClient(actionable=0, total=9)
        action, reason = chain.chain_next(
            client, cooldown=0,
            dispatch=lambda env=None, generation=None: 204,
            sleep=lambda s: None, log=lambda *a: None)
        self.assertEqual(action, "stop")
        self.assertEqual(client.state["enabled"], 1)

    def test_no_progress_twice_stops(self):
        client = FakeClient(done=100, last_done=100)
        a1, _ = chain.chain_next(client, cooldown=0,
                                 dispatch=lambda env=None, generation=None: 204,
                                 sleep=lambda s: None, log=lambda *a: None)
        self.assertEqual(a1, "dispatch")  # one retry
        a2, reason = chain.chain_next(client, cooldown=0,
                                      dispatch=lambda env=None, generation=None: 204,
                                      sleep=lambda s: None,
                                      log=lambda *a: None)
        self.assertEqual(a2, "stop")
        self.assertEqual(client.state["enabled"], 0)


class ContinuousValidationTests(unittest.TestCase):
    def parse(self, argv):
        return build_parser().parse_args(argv)

    def test_continuous_ok(self):
        args = self.parse(["--shard", "2", "--execute", "--continuous",
                           "--pilot", "0", "--budget-minutes", "330",
                           "--lease-minutes", "345"])
        self.assertEqual(validate_args(args), "")

    def test_continuous_rejects_pilot_topic_manual(self):
        for argv in (["--shard", "0", "--continuous", "--pilot", "5"],
                     ["--shard", "0", "--continuous", "--topic", "123"],
                     ["--shard", "manual", "--continuous"]):
            self.assertNotEqual(validate_args(self.parse(argv)), "", argv)

    def test_budget_must_stay_below_lease(self):
        args = self.parse(["--shard", "0", "--continuous",
                           "--budget-minutes", "345",
                           "--lease-minutes", "345"])
        self.assertNotEqual(validate_args(args), "")


if __name__ == "__main__":
    unittest.main()
