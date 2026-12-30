"""Continuous backfill chain simulation (2026-12-29).

Pure decide() stop rules + fake-client CAS double-start + CLI
continuous validation. No network, no Telegram, no Turso.
"""
import os
import sys
import unittest

sys.path.insert(0, os.path.join(os.path.dirname(__file__), "..", "src"))

from gori_deploy import chain
from gori_deploy import cli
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
                      "claimed_generation": -1, "claimed_at": None,
                      "note": None}
        self.actionable, self.total, self.done = actionable, total, done

    def execute(self, sql, args=(), idempotent=None):
        s = " ".join(sql.split())
        if s.startswith("CREATE TABLE") or s.startswith("INSERT OR IGNORE"):
            return FakeResult()
        if s.startswith("PRAGMA"):
            return FakeResult([{"name": n} for n in
                               ("id", "enabled", "generation",
                                "claimed_generation", "claimed_at",
                                "last_done", "no_progress",
                                "updated_at", "note")])
        if s.startswith("SELECT enabled"):
            return FakeResult([dict(self.state)])
        if s.startswith("UPDATE chain_state") and \
                "generation=generation+1" in s:
            enabled, last_done, np_, _ts, note, gen = args
            if self.state["generation"] != gen:
                return FakeResult(rows_written=0)
            self.state.update(enabled=enabled, last_done=last_done,
                              no_progress=np_, note=note,
                              generation=gen + 1)
            return FakeResult(rows_written=1)
        if s.startswith("UPDATE chain_state") and \
                "claimed_generation<?" in s:
            gen_claim, claimed_at, gen, _lt = args
            if (self.state["generation"] != gen
                    or self.state["claimed_generation"] >= gen
                    or not self.state["enabled"]):
                return FakeResult(rows_written=0)
            self.state.update(claimed_generation=gen_claim,
                              claimed_at=claimed_at)
            return FakeResult(rows_written=1)
        if s.startswith("UPDATE chain_state") and \
                "claimed_generation>=?" in s:
            new_gen, gen_claim, claimed_at, _ts, note, gen, _ge = args
            if (self.state["generation"] != gen
                    or self.state["claimed_generation"] < gen
                    or not self.state["enabled"]):
                return FakeResult(rows_written=0)
            self.state.update(generation=new_gen,
                              claimed_generation=gen_claim,
                              claimed_at=claimed_at, note=note)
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


class PreflightRecoveryTests(unittest.TestCase):
    """2026-12-30 gen3: claimed generation, run cancelled before
    chain job, recovery ticks no-opped forever."""

    def dead_client(self):
        client = FakeClient()
        client.state.update(generation=3, claimed_generation=3)
        return client

    def test_reclaim_when_no_other_run_running(self):
        client = self.dead_client()
        go = chain.preflight(client, env={"GITHUB_RUN_ID": "99"},
                             runs_running=lambda env: False,
                             now=1000.0, log=lambda *a: None)
        self.assertTrue(go)
        self.assertEqual(client.state["generation"], 4)
        self.assertEqual(client.state["claimed_generation"], 4)
        self.assertEqual(client.state["claimed_at"], 1000.0)
        self.assertIn("recovery_reclaim", client.state["note"])

    def test_no_reclaim_while_other_run_running(self):
        client = self.dead_client()
        go = chain.preflight(client, env={},
                             runs_running=lambda env: True,
                             now=1000.0, log=lambda *a: None)
        self.assertFalse(go)
        self.assertEqual(client.state["generation"], 3)

    def test_no_reclaim_when_api_unknown(self):
        client = self.dead_client()
        go = chain.preflight(client, env={},
                             runs_running=lambda env: None,
                             now=1000.0, log=lambda *a: None)
        self.assertFalse(go)
        self.assertEqual(client.state["generation"], 3)

    def test_reclaim_cas_only_one_tick_wins(self):
        client = self.dead_client()
        won = chain._reclaim_dead_generation(client, 3, 1000.0, "a")
        lost = chain._reclaim_dead_generation(client, 3, 1001.0, "b")
        self.assertTrue(won)
        self.assertFalse(lost)
        self.assertEqual(client.state["generation"], 4)

    def test_chain_dispatched_run_never_reclaims(self):
        client = self.dead_client()
        # Stale generation: no-op even though nothing is running.
        self.assertFalse(chain.preflight(
            client, generation=2, env={},
            runs_running=lambda env: False, now=1.0,
            log=lambda *a: None))
        # Current but already claimed: no reclaim via --generation.
        self.assertFalse(chain.preflight(
            client, generation=3, env={},
            runs_running=lambda env: False, now=1.0,
            log=lambda *a: None))
        self.assertEqual(client.state["generation"], 3)

    def test_unclaimed_generation_claims_without_api(self):
        client = FakeClient()
        client.state.update(generation=5, claimed_generation=4)
        def boom(env):
            raise AssertionError("API must not be consulted")
        go = chain.preflight(client, generation=5, env={},
                             runs_running=boom, now=7.0,
                             log=lambda *a: None)
        self.assertTrue(go)
        self.assertEqual(client.state["claimed_generation"], 5)
        self.assertEqual(client.state["claimed_at"], 7.0)

    def test_disabled_or_no_actionable_never_reclaims(self):
        for kwargs in ({"enabled": 0}, {"actionable": 0}):
            client = FakeClient(**kwargs)
            client.state.update(generation=3, claimed_generation=3)
            self.assertFalse(chain.preflight(
                client, env={}, runs_running=lambda env: False,
                now=1.0, log=lambda *a: None))
            self.assertEqual(client.state["generation"], 3)


class OtherRunsRunningTests(unittest.TestCase):
    def opener(self, pages):
        import io
        import json as _json
        calls = []
        def _open(req, timeout=None):
            calls.append(req.full_url)
            status = ("in_progress" if "in_progress" in req.full_url
                      else "queued")
            body = _json.dumps(
                {"workflow_runs": pages.get(status, [])}).encode()
            return io.BytesIO(body)
        _open.calls = calls
        return _open

    ENV = {"GITHUB_REPOSITORY": "o/r", "GH_TOKEN": "t",
           "GITHUB_RUN_ID": "99"}

    def test_only_self_running_is_false(self):
        op = self.opener({"in_progress": [{"id": 99}], "queued": []})
        self.assertIs(chain.other_runs_running(self.ENV, opener=op),
                      False)

    def test_other_queued_run_is_true(self):
        op = self.opener({"in_progress": [{"id": 99}],
                          "queued": [{"id": 100}]})
        self.assertIs(chain.other_runs_running(self.ENV, opener=op),
                      True)

    def test_missing_token_or_api_error_is_none(self):
        self.assertIsNone(chain.other_runs_running({}))
        def boom(req, timeout=None):
            raise OSError("api down")
        self.assertIsNone(chain.other_runs_running(self.ENV,
                                                   opener=boom))


class RotationTests(unittest.TestCase):
    def test_distinct_starts_among_ten_topics(self):
        entries = list(range(10))
        starts = [cli.rotate_entries(entries, shard)[0]
                  for shard in (1, 2, 3, 4)]
        self.assertEqual(starts, [0, 2, 5, 7])
        self.assertEqual(len(set(starts)), 4)

    def test_small_lists_do_not_crash(self):
        self.assertEqual(cli.rotate_entries([], 2), [])
        self.assertEqual(cli.rotate_entries([7], 4), [7])


class FetchWindowTests(unittest.TestCase):
    def transport(self, floods):
        from gori_fixed.models import FloodWaitError, SourceMessage
        state = {"calls": []}
        class T:
            def fetch_source_messages(self, topic_root, part):
                state["calls"].append(list(part))
                if floods:
                    raise FloodWaitError(floods.pop(0))
                return [SourceMessage(topic_root, i)
                        for i in part]
        return T(), state

    def test_flood_sleeps_in_place_and_retries_same_batch(self):
        transport, state = self.transport([30, 10])
        slept = []
        fetched, missing, wrong = cli.fetch_window(
            transport, 100, [1, 2, 3], 25, deadline=10_000.0,
            sleep=slept.append, now=lambda: 0.0)
        self.assertEqual([m.old_msg_id for m in fetched], [1, 2, 3])
        self.assertEqual(slept, [35.0, 15.0])  # seconds + 5
        self.assertEqual(state["calls"], [[1, 2, 3]] * 3)
        self.assertEqual((missing, wrong), ([], []))

    def test_flood_beyond_cap_reraises_for_park(self):
        from gori_fixed.models import FloodWaitError
        transport, _ = self.transport([500, 500])
        slept = []
        with self.assertRaises(FloodWaitError):
            cli.fetch_window(transport, 100, [1], 25,
                             deadline=100_000.0, sleep=slept.append,
                             now=lambda: 0.0, max_flood_wait=600.0)
        self.assertEqual(slept, [505.0])  # second wait exceeds cap

    def test_flood_past_deadline_reraises_without_sleep(self):
        from gori_fixed.models import FloodWaitError
        transport, _ = self.transport([30])
        slept = []
        with self.assertRaises(FloodWaitError):
            cli.fetch_window(transport, 100, [1], 25, deadline=20.0,
                             sleep=slept.append, now=lambda: 0.0)
        self.assertEqual(slept, [])

    def test_batches_are_paced(self):
        transport, state = self.transport([])
        slept = []
        cli.fetch_window(transport, 100, list(range(1, 61)), 25,
                         deadline=10_000.0, pace=1.5,
                         sleep=slept.append, now=lambda: 0.0)
        self.assertEqual([len(c) for c in state["calls"]],
                         [25, 25, 10])
        self.assertEqual(slept, [1.5, 1.5])


class ContinuousNoEarlyExitTests(unittest.TestCase):
    """Zero-progress rounds wait/retry until deadline or no work;
    the old loop quit after 3 waits with budget left."""

    def run_loop(self, hint_seq, round_results, budget_s=2000.0):
        clock = {"t": 0.0}
        hints = list(hint_seq)
        results = list(round_results)
        class Ledger:
            def pending_topics(self, limit, only_unsettled=False):
                assert only_unsettled
                return [{"topic_root": 100, "allowed": 1,
                         "dest_topic_id": 9001}]
            def unsettled_wait_hint(self, now=None):
                return hints.pop(0) if len(hints) > 1 else hints[0]
        class Transport:
            allowed_topics = {}
        args = build_parser().parse_args(
            ["--shard", "1", "--execute", "--continuous",
             "--pilot", "0", "--budget-minutes", "330",
             "--lease-minutes", "345", "--batch-size", "25"])
        rounds = []
        def execute_round(entries, stats):
            # Exhausted script = zero-progress rounds (hint decides).
            code, processed = results.pop(0) if results else (2, 0)
            stats["processed"] = processed
            stats["topics_claimed"] = 1 if processed else 0
            rounds.append(clock["t"])
            return code
        code = cli.run_continuous(
            args, Ledger(), Transport(), "epoch",
            deadline=budget_s,
            sleep=lambda s: clock.__setitem__("t", clock["t"] + s),
            now=lambda: clock["t"], execute_round=execute_round)
        return code, rounds, clock["t"]

    def test_waits_past_three_zero_progress_rounds_until_work(self):
        # 5 parked rounds (retry in 100s each), then progress, then
        # hint says no unsettled topics -> stop before deadline.
        hints = [(10, 100.0), (10, 205.0), (10, 310.0), (10, 415.0),
                 (10, 520.0), (0, None)]
        results = [(2, 0)] * 5 + [(0, 7)]
        code, rounds, elapsed = self.run_loop(hints, results)
        self.assertEqual(code, 2)
        # 5 parked + 1 progress + 1 confirming zero round; no quit at 3
        self.assertEqual(len(rounds), 7)
        self.assertLess(elapsed, 2000.0)

    def test_stops_when_no_unsettled_topics(self):
        code, rounds, elapsed = self.run_loop(
            [(0, None)], [(2, 0)])
        self.assertEqual(len(rounds), 1)
        self.assertEqual(elapsed, 0.0)

    def test_waits_until_deadline_not_beyond(self):
        code, rounds, elapsed = self.run_loop(
            [(10, None)], [(2, 0)], budget_s=1000.0)
        self.assertGreater(len(rounds), 3)
        self.assertLessEqual(elapsed, 1000.0)

    def test_alarm_stops_immediately(self):
        code, rounds, _ = self.run_loop([(10, None)], [(3, 0)])
        self.assertEqual(code, 3)
        self.assertEqual(len(rounds), 1)


class WorkflowShapeTests(unittest.TestCase):
    def test_backfill_recovery_cron_and_fetch_discipline(self):
        path = os.path.join(os.path.dirname(__file__), "..",
                            ".github", "workflows", "backfill.yml")
        with open(path, encoding="utf-8") as fh:
            text = fh.read()
        self.assertIn('cron: "17,47 * * * *"', text)
        self.assertIn("actions: read", text)
        self.assertIn("--batch-size 25", text)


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
