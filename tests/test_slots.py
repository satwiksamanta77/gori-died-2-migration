"""Placeholder-slot multi-shard append tests. Fake transport +
sqlite ledger + Turso fake pipeline. No network/Telegram/Turso.

Run: cd deploy && PYTHONPATH=src python3 -m unittest discover \
       -s tests -p 'test_slots.py' -v
"""
import os
import re
import subprocess
import unittest
from pathlib import Path

from gori_fixed.ledger import Ledger
from gori_fixed.models import (AmbiguousSendError, DefiniteSendError,
                               DestMessage, FencingError, FloodWaitError,
                               HeadOfLineError, SourceMessage)
from gori_fixed.slots import (FloodParkError, SlotConfig, SlotEngine,
                              placeholder_text,
                              slot_ineligible_reason, verify_edited)

DEPLOY = Path(__file__).resolve().parent.parent
TOPIC, DEST = 61731, 4137


def msg(old, size=1000, **kw):
    return SourceMessage(topic_root=TOPIC, old_msg_id=old,
                         file_name=f"lec{old}.mp4", size=size,
                         duration=60, caption=f"Lecture {old}",
                         media_kind="video", mime="video/mp4", **kw)


class FakeTransport:
    """In-memory dest. Author = shard that created the dummy; edit
    by another author raises author-required like Telegram."""

    def __init__(self, author=0):
        self.author = author
        self.dest = {}          # new_id -> DestMessage
        self.next_id = 9000
        self.created_order = []
        self.edited = []
        self.edit_script = []   # exceptions to raise on edit
        self.create_script = []
        self.get_script = []    # exc to raise / None = normal get
        self.search_script = []  # exc to raise on search_dest
        self.search_calls = 0
        self.get_calls = []

    def _dummy(self, m, new_id):
        return DestMessage(
            new_msg_id=new_id, dest_topic_id=DEST,
            fingerprint="placeholder:" + m.fingerprint,
            caption=placeholder_text(m),
            file_name=f"placeholder-{m.old_msg_id}.txt", size=0,
            kind="placeholder", author_id=100 + self.author)

    def send_placeholder(self, dest_topic_id, m, text):
        if self.create_script:
            exc = self.create_script.pop(0)
            if isinstance(exc, AmbiguousSendError):
                # landed but response lost
                self.next_id += 1
                self.dest[self.next_id] = self._dummy(m, self.next_id)
                self.created_order.append(m.old_msg_id)
            raise exc
        self.next_id += 1
        self.dest[self.next_id] = self._dummy(m, self.next_id)
        self.created_order.append(m.old_msg_id)
        return self.next_id

    def edit_placeholder(self, dest_topic_id, new_id, m, caption):
        if self.edit_script:
            exc = self.edit_script.pop(0)
            if isinstance(exc, AmbiguousSendError):
                self._apply_edit(new_id, m, caption)
            raise exc
        self._apply_edit(new_id, m, caption)
        return new_id

    def _apply_edit(self, new_id, m, caption):
        cur = self.dest[new_id]
        if cur.author_id != 100 + self.author:
            raise DefiniteSendError(
                "MESSAGE_AUTHOR_REQUIRED",
                meta={"phase": "edit_message"})
        self.dest[new_id] = DestMessage(
            new_msg_id=new_id, dest_topic_id=DEST,
            fingerprint=m.fingerprint, caption=caption,
            file_name=m.file_name, size=m.size, duration=m.duration,
            kind="video", author_id=cur.author_id)
        self.edited.append(m.old_msg_id)

    def get_message(self, new_id):
        self.get_calls.append(new_id)
        if self.get_script:
            exc = self.get_script.pop(0)
            if exc is not None:
                raise exc
        return self.dest.get(new_id)

    def search_dest(self, dest_topic_id, fingerprint="",
                    marker_prefix=""):
        self.search_calls += 1
        if self.search_script:
            exc = self.search_script.pop(0)
            if exc is not None:
                raise exc
        return [d for d in self.dest.values()
                if d.dest_topic_id == dest_topic_id
                and (not marker_prefix
                     or d.marker_key_prefix == marker_prefix)]

    def delete_messages(self, dest_topic_id, ids):
        gone = []
        for i in ids:
            if self.dest.pop(i, None) is not None:
                gone.append(i)
        return {"confirmed_gone": gone}


def setup_ledger(n=10, start=100):
    ledger = Ledger()
    ledger.upsert_topic(TOPIC, "Pratham", closed=True, allowed=True,
                        top_msg=start + n + 50)
    ledger.set_dest_mapping(TOPIC, DEST)
    claim = ledger.claim(TOPIC, "coord", 3600, 2700, now=1000.0)
    msgs = [msg(start + i) for i in range(n)]
    ledger.register_manifest(claim, msgs, now=1000.0)
    for m in msgs:
        ledger.begin_intent(claim, m, now=1000.0)
    info = ledger.reserve_slot_batch(claim, "pilot10-a", msgs,
                                     shard_count=5, now=1001.0)
    ledger.release(claim, flush_confirmed=True, now=1002.0)
    return ledger, msgs, info


class SlotLedgerTest(unittest.TestCase):
    def test_reserve_assigns_round_robin_and_blocks_normal_claim(self):
        ledger, msgs, info = setup_ledger()
        rows = ledger.slot_rows("pilot10-a")
        self.assertEqual([r["slot_shard"] for r in rows],
                         [0, 1, 2, 3, 4, 0, 1, 2, 3, 4])
        self.assertTrue(all(r["status"] == "slot_reserved"
                            and r["placeholder"] == 1
                            and r["kind"] == "placeholder"
                            for r in rows))
        # Normal append wave cannot race the slot batch.
        self.assertIsNone(ledger.claim(TOPIC, "wave", 3600, 2700,
                                       now=1003.0))
        # Cursor did not jump unsettled slots.
        self.assertEqual(ledger.topic(TOPIC)["cursor"], 0)

    def test_reserve_refuses_ineligible_and_second_batch(self):
        ledger = Ledger()
        ledger.upsert_topic(TOPIC, "P", closed=True, allowed=True)
        ledger.set_dest_mapping(TOPIC, DEST)
        claim = ledger.claim(TOPIC, "c", 3600, 2700, now=1.0)
        album = msg(100, grouped_id=7)
        ledger.register_manifest(claim, [album], now=1.0)
        ledger.begin_intent(claim, album, now=1.0)
        with self.assertRaises(ValueError):
            ledger.reserve_slot_batch(claim, "b1", [album], now=2.0)
        self.assertIn("album", slot_ineligible_reason(album))
        self.assertIn("photo", slot_ineligible_reason(
            SourceMessage(TOPIC, 1, file_name="x.jpg", size=5,
                          media_kind="photo")))

    def test_turn_gate_and_shard_fencing(self):
        ledger, msgs, _ = setup_ledger()
        sc1 = ledger.claim_slot_shard("pilot10-a", 1, "w1", 3600,
                                      2700, now=1010.0)
        self.assertIsNotNone(sc1)
        # Second claim same shard while lease live: refused.
        self.assertIsNone(ledger.claim_slot_shard(
            "pilot10-a", 1, "w1b", 3600, 2700, now=1011.0))
        # Shard 1's first slot is old 101, but 100 not created yet.
        with self.assertRaises(HeadOfLineError):
            ledger.begin_slot_create(sc1, msgs[1], now=1012.0)
        # Wrong shard for a row: fencing error (author rule).
        with self.assertRaises(FencingError):
            ledger.begin_slot_create(sc1, msgs[0], now=1012.0)
        sc0 = ledger.claim_slot_shard("pilot10-a", 0, "w0", 3600,
                                      2700, now=1010.0)
        ledger.begin_slot_create(sc0, msgs[0], now=1013.0)
        ledger.confirm_slot_created(sc0, msgs[0], 9001, now=1014.0)
        # Now shard 1's turn opens.
        ledger.begin_slot_create(sc1, msgs[1], now=1015.0)

    def test_out_of_order_settle_cursor_is_prefix_only(self):
        ledger, msgs, _ = setup_ledger(n=5)
        claims = {}
        for shard in range(5):
            claims[shard] = ledger.claim_slot_shard(
                "pilot10-a", shard, f"w{shard}", 3600, 2700,
                now=1010.0)
            ledger.confirm_slot_created(
                claims[shard], msgs[shard], 9001 + shard, now=1011.0)
        # Settle shard 4 (old 104) first: cursor must not jump.
        ledger.settle_slot_done(claims[4], msgs[4], 9005, now=1012.0)
        self.assertEqual(ledger.topic(TOPIC)["cursor"], 0)
        ledger.settle_slot_done(claims[0], msgs[0], 9001, now=1013.0)
        self.assertEqual(ledger.topic(TOPIC)["cursor"], 100)
        for shard in (1, 2, 3):
            ledger.settle_slot_done(claims[shard], msgs[shard],
                                    9001 + shard, now=1014.0)
        self.assertEqual(ledger.topic(TOPIC)["cursor"], 104)
        self.assertEqual(ledger.complete_slot_batch(
            "pilot10-a", now=1015.0), "complete")
        # Normal claim works again after completion.
        self.assertIsNotNone(ledger.claim(TOPIC, "wave", 3600, 2700,
                                          now=1016.0))

    def test_settle_requires_same_dummy_id(self):
        ledger, msgs, _ = setup_ledger(n=5)
        sc0 = ledger.claim_slot_shard("pilot10-a", 0, "w0", 3600,
                                      2700, now=1010.0)
        ledger.confirm_slot_created(sc0, msgs[0], 9001, now=1011.0)
        with self.assertRaises(HeadOfLineError):
            ledger.settle_slot_done(sc0, msgs[0], 9999, now=1012.0)

    def test_revert_rollback_to_pending(self):
        ledger, msgs, _ = setup_ledger(n=5)
        sc0 = ledger.claim_slot_shard("pilot10-a", 0, "w0", 3600,
                                      2700, now=1010.0)
        ledger.confirm_slot_created(sc0, msgs[0], 9001, now=1011.0)
        ledger.revert_slot_row(sc0, msgs[0], now=1012.0)
        row = ledger.upload(TOPIC, 100)
        self.assertEqual(row["status"], "pending")
        self.assertIsNone(row["new_msg_id"])
        self.assertEqual(row["placeholder"], 0)


class SlotReserveParkedHeadTest(unittest.TestCase):
    """pilot10-a regression: parked head 64540 + pending tail.
    Reserve selection must admit a parked retry-due head as the
    strict-prefix head, block (never skip) a parked not-due or
    dest-id-holding head, and a clean refusal must not quarantine
    the topic (flush=False release froze every retry at
    slot_not_claimed with counts unchanged)."""

    def _setup(self, retry_after, head_new_id=None, n=10,
               start=64540):
        ledger = Ledger()
        ledger.set_epoch("e1")
        ledger.upsert_topic(TOPIC, "Pratham", closed=True,
                            allowed=True, top_msg=start + n + 50)
        ledger.set_dest_mapping(TOPIC, DEST)
        claim = ledger.claim(TOPIC, "coord", 3600, 2700, now=1000.0)
        msgs = [msg(start + i) for i in range(n)]
        ledger.register_manifest(claim, msgs, now=1000.0)
        for m in msgs:
            ledger.begin_intent(claim, m, now=1000.0)
        ledger.park(claim, msgs[0], now=1000.0,
                    reason="flood_wait", retry_after=retry_after)
        # Tail back to legacy pending, like the live 635.
        ledger.db.execute(
            "UPDATE uploads SET status='pending' WHERE topic_root=? "
            "AND old_msg_id>?", (TOPIC, start))
        if head_new_id is not None:
            ledger.db.execute(
                "UPDATE uploads SET new_msg_id=? WHERE topic_root=? "
                "AND old_msg_id=?", (head_new_id, TOPIC, start))
        ledger.release(claim, flush_confirmed=True, now=1001.0)
        return ledger, msgs

    def _reserve(self, ledger, msgs, batch="pilot10-a", pilot=10,
                 transport=None, epoch="e1", budget_minutes=45,
                 sleeper=None, clock=None):
        from types import SimpleNamespace
        from gori_deploy.slot_cli import execute_slots
        by_id = {m.old_msg_id: m for m in msgs}

        class Transport:
            def fetch_source_messages(self, topic_root, ids):
                return [by_id[i] for i in ids if i in by_id]

            def search_dest(self, dest_topic_id, marker_prefix=""):
                return []

        args = SimpleNamespace(
            slot_phase="reserve", topic=TOPIC, pilot=pilot, shard=0,
            slot_batch_id=batch, budget_minutes=budget_minutes,
            lease_minutes=60)
        logs = []
        code = execute_slots(
            args, ledger, transport or Transport(),
            [{"topic_root": TOPIC, "closed": 1, "allowed": 1,
              "dest_topic_id": DEST}], epoch,
            lambda event, **kw: logs.append((event, kw)),
            sleeper=sleeper, clock=clock)
        return code, logs

    def test_parked_retry_due_head_reserves_strict_prefix(self):
        ledger, msgs = self._setup(retry_after=1.0)  # long past
        code, logs = self._reserve(ledger, msgs)
        self.assertEqual(code, 0, logs)
        rows = ledger.slot_rows("pilot10-a")
        self.assertEqual([r["old_msg_id"] for r in rows],
                         [m.old_msg_id for m in msgs])
        self.assertEqual(rows[0]["old_msg_id"], 64540)
        self.assertTrue(all(r["status"] == "slot_reserved"
                            for r in rows))
        self.assertIsNone(rows[0]["retry_after"])

    def test_parked_not_due_head_blocks_never_skips_no_quarantine(
            self):
        import time as _time
        ledger, msgs = self._setup(
            retry_after=_time.time() + 3600)
        code, logs = self._reserve(ledger, msgs)
        self.assertEqual(code, 2, logs)
        self.assertTrue(any(
            e == "slot_reserve_refused"
            and "parked_not_due" in kw.get("reason", "")
            and kw.get("head") == 64540 for e, kw in logs), logs)
        # Nothing skipped, nothing converted, no batch.
        self.assertEqual(ledger.slot_rows("pilot10-a"), [])
        self.assertEqual(ledger.upload(TOPIC, 64540)["status"],
                         "parked")
        self.assertTrue(all(
            ledger.upload(TOPIC, m.old_msg_id)["status"] == "pending"
            for m in msgs[1:]))
        # Clean refusal must not quarantine: claimable again, and
        # once retry-due the same reserve succeeds.
        self.assertNotEqual(ledger.topic(TOPIC)["status"],
                            "quarantined")
        ledger.db.execute(
            "UPDATE uploads SET retry_after=1.0 WHERE topic_root=? "
            "AND old_msg_id=64540", (TOPIC,))
        code, logs = self._reserve(ledger, msgs)
        self.assertEqual(code, 0, logs)
        self.assertEqual(len(ledger.slot_rows("pilot10-a")), 10)

    def test_parked_due_head_with_dest_id_blocks_early(self):
        ledger, msgs = self._setup(retry_after=1.0,
                                   head_new_id=777001)
        code, logs = self._reserve(ledger, msgs)
        self.assertEqual(code, 2, logs)
        self.assertTrue(any(
            "dest id" in kw.get("reason", "") for _e, kw in logs),
            logs)
        self.assertEqual(ledger.slot_rows("pilot10-a"), [])
        self.assertTrue(all(
            ledger.upload(TOPIC, m.old_msg_id)["status"] == "pending"
            for m in msgs[1:]))
        self.assertNotEqual(ledger.topic(TOPIC)["status"],
                            "quarantined")

    def test_ledger_reserve_parked_gate_direct(self):
        # Defense in depth: direct reserve_slot_batch callers get
        # the same parked retry-due gate as slot_cli selection.
        for retry_after, ok in ((1.0, True), (999999.0, False)):
            ledger, msgs = self._setup(retry_after=retry_after, n=3)
            claim = ledger.claim(TOPIC, "c2", 3600, 2700,
                                 now=2000.0)
            self.assertIsNotNone(claim)
            if ok:
                info = ledger.reserve_slot_batch(
                    claim, "pilot3-a", msgs, shard_count=5,
                    now=2001.0)
                self.assertEqual(info["first_old_msg_id"], 64540)
            else:
                with self.assertRaises(HeadOfLineError) as ctx:
                    ledger.reserve_slot_batch(
                        claim, "pilot3-a", msgs, shard_count=5,
                        now=2001.0)
                self.assertIn("parked_not_due", str(ctx.exception))
                self.assertEqual(ledger.slot_rows("pilot3-a"), [])

    def test_reserve_failures_never_quarantine_or_retain_lease(self):
        # Live regression (slot-shard-0-2493, fencing 15): a reserve
        # failure released unconfirmed -> status quarantined with
        # claimed_by/lease retained, and every retry slot_not_claimed
        # forever (claim CAS excludes quarantined even post-expiry).
        # Reserve sends nothing on any path, so transient, fencing
        # (epoch), generic and validation failures must all release
        # flush-confirmed: status open, claim/lease cleared, and an
        # immediate retry reserve succeeds.
        def fetch_boom(msgs):
            class T:
                def fetch_source_messages(self, topic_root, ids):
                    raise ConnectionError("disconnected")
                def search_dest(self, dest_topic_id, marker_prefix=""):
                    return []
            return T()

        def search_boom(msgs):
            by_id = {m.old_msg_id: m for m in msgs}
            class T:
                def fetch_source_messages(self, topic_root, ids):
                    return [by_id[i] for i in ids if i in by_id]
                def search_dest(self, dest_topic_id, marker_prefix=""):
                    raise RuntimeError("search exploded")
            return T()

        cases = [
            # (name, kwargs-builder, expected code)
            ("fetch_connection", lambda msgs: {
                "transport": fetch_boom(msgs)}, 2),
            ("search_generic", lambda msgs: {
                "transport": search_boom(msgs)}, 3),
            ("epoch_fencing_live_claim", lambda msgs: {
                "epoch": "wrong-epoch"}, 3),
            ("invalid_batch_id", lambda msgs: {
                "batch": "../x"}, 3),
        ]
        for name, build, want in cases:
            with self.subTest(case=name):
                ledger, msgs = self._setup(retry_after=1.0)
                code, logs = self._reserve(ledger, msgs, **build(msgs))
                self.assertEqual(code, want, logs)
                topic = ledger.topic(TOPIC)
                self.assertEqual(topic["status"], "open", topic)
                self.assertIsNone(topic["claimed_by"], topic)
                self.assertIsNone(topic["lease_expires_at"], topic)
                self.assertEqual(ledger.slot_rows("pilot10-a"), [])
                # Retry is claimable and reserves (no frozen topic).
                code, logs = self._reserve(ledger, msgs)
                self.assertEqual(code, 0, logs)
                self.assertEqual(len(ledger.slot_rows("pilot10-a")), 10)
                topic = ledger.topic(TOPIC)
                self.assertEqual(topic["status"], "open", topic)
                self.assertIsNone(topic["claimed_by"], topic)

    def test_reserve_heartbeat_lost_success_no_quarantine(self):
        # hb.lost (one transient heartbeat failure) used to flip
        # even a SUCCESSFUL reserve to unconfirmed release:
        # quarantined + lease retained, work shards blocked.
        # Confirmed release is CAS-guarded, so heartbeat state
        # must not gate it.
        import gori_deploy.cli as cli_mod

        class LostHeartbeat:
            lost = True
            def __init__(self, *a, **kw):
                pass
            def start(self):
                pass
            def stop(self):
                pass

        ledger, msgs = self._setup(retry_after=1.0)
        orig = cli_mod.Heartbeat
        cli_mod.Heartbeat = LostHeartbeat
        try:
            code, logs = self._reserve(ledger, msgs)
        finally:
            cli_mod.Heartbeat = orig
        self.assertEqual(code, 0, logs)
        self.assertEqual(len(ledger.slot_rows("pilot10-a")), 10)
        topic = ledger.topic(TOPIC)
        self.assertEqual(topic["status"], "open", topic)
        self.assertIsNone(topic["claimed_by"], topic)
        self.assertIsNone(topic["lease_expires_at"], topic)

    def test_reserve_release_failure_surfaces_not_quarantine(self):
        # Release itself failing (ledger down) must fail visibly
        # and leave status claimed (lease-expiry backstop), never
        # quarantined (which no expiry can heal).
        ledger, msgs = self._setup(retry_after=1.0)
        orig_release = ledger.release
        def boom(claim, flush_confirmed, now=None):
            raise RuntimeError("ledger down")
        ledger.release = boom
        try:
            with self.assertRaises(RuntimeError):
                self._reserve(ledger, msgs)
        finally:
            ledger.release = orig_release
        topic = ledger.topic(TOPIC)
        self.assertEqual(topic["status"], "claimed", topic)
        self.assertTrue(
            topic["claimed_by"].startswith("slot-shard-0-"), topic)
        self.assertIsNotNone(topic["lease_expires_at"], topic)
        # After lease expiry the topic is claimable again (slot
        # rows exist, so this is via expiry + slot-row gate, not
        # quarantine): simulate expiry, normal claim still refuses
        # only because the batch is active.
        ledger.db.execute(
            "UPDATE topics SET lease_expires_at=1.0 "
            "WHERE topic_root=?", (TOPIC,))
        self.assertIsNone(ledger.claim(TOPIC, "wave", 3600, 2700))
        self.assertEqual(len(ledger.slot_rows("pilot10-a")), 10)

    # -- reserve FloodWait (live: 3-4s during dest marker search
    # exited 3 slot_alarm; topic open/released, counts unchanged,
    # reserve simply lost). Fetch/search are read-only and
    # pre-manifest, so sleep+retry bounded, exhaustion exit 2.

    def _fake_time(self):
        sleeps, now = [], [1000000.0]

        def sleeper(seconds):
            sleeps.append(seconds)
            now[0] += seconds
        return sleeps, sleeper, lambda: now[0]

    def _flood_transport(self, msgs, fetch_script=(),
                         search_script=(), search_always=None):
        by_id = {m.old_msg_id: m for m in msgs}
        fetch_script, search_script = (list(fetch_script),
                                       list(search_script))

        class Transport:
            def fetch_source_messages(self, topic_root, ids):
                if fetch_script:
                    raise fetch_script.pop(0)
                return [by_id[i] for i in ids if i in by_id]

            def search_dest(self, dest_topic_id, marker_prefix=""):
                if search_always is not None:
                    raise search_always
                if search_script:
                    raise search_script.pop(0)
                return []
        return Transport()

    def _assert_open_released(self, ledger):
        topic = ledger.topic(TOPIC)
        self.assertEqual(topic["status"], "open", topic)
        self.assertIsNone(topic["claimed_by"], topic)
        self.assertIsNone(topic["lease_expires_at"], topic)

    def test_reserve_search_flood_sleeps_retries_reserves(self):
        # The live shape: marker search floods 3s, then 4s.
        ledger, msgs = self._setup(retry_after=1.0)
        sleeps, sleeper, clock = self._fake_time()
        code, logs = self._reserve(
            ledger, msgs, sleeper=sleeper, clock=clock,
            transport=self._flood_transport(
                msgs, search_script=[FloodWaitError(3),
                                     FloodWaitError(4)]))
        self.assertEqual(code, 0, logs)
        self.assertEqual(sleeps, [4.0, 5.0])  # wait + 1s buffer
        waits = [kw for e, kw in logs
                 if e == "slot_reserve_flood_wait"]
        self.assertEqual([w["what"] for w in waits],
                         ["search_dest", "search_dest"])
        self.assertEqual([w["cumulative_s"] for w in waits],
                         [4.0, 9.0])
        self.assertFalse(any(e == "slot_alarm" for e, _ in logs),
                         logs)
        self.assertEqual(len(ledger.slot_rows("pilot10-a")), 10)
        self._assert_open_released(ledger)

    def test_reserve_fetch_and_search_share_flood_budget(self):
        ledger, msgs = self._setup(retry_after=1.0)
        sleeps, sleeper, clock = self._fake_time()
        code, logs = self._reserve(
            ledger, msgs, sleeper=sleeper, clock=clock,
            transport=self._flood_transport(
                msgs, fetch_script=[FloodWaitError(2)],
                search_script=[FloodWaitError(2)]))
        self.assertEqual(code, 0, logs)
        self.assertEqual(sleeps, [3.0, 3.0])
        waits = [kw for e, kw in logs
                 if e == "slot_reserve_flood_wait"]
        # Cumulative does not reset between fetch and search.
        self.assertEqual([(w["what"], w["cumulative_s"])
                          for w in waits],
                         [("fetch", 3.0), ("search_dest", 6.0)])
        self.assertEqual(len(ledger.slot_rows("pilot10-a")), 10)
        self._assert_open_released(ledger)

    def test_reserve_flood_cap_exhaustion_transient_then_retry(self):
        # 200s floods: first sleeps 201 (<=300 cap), second would
        # reach 402 cumulative -> refuse WITHOUT sleeping, exit 2
        # transient (never alarm), counts/statuses unchanged.
        ledger, msgs = self._setup(retry_after=1.0)
        sleeps, sleeper, clock = self._fake_time()
        code, logs = self._reserve(
            ledger, msgs, sleeper=sleeper, clock=clock,
            transport=self._flood_transport(
                msgs, search_always=FloodWaitError(200)))
        self.assertEqual(code, 2, logs)
        self.assertEqual(sleeps, [201.0])
        self.assertTrue(any(
            e == "slot_reserve_transient"
            and "cumulative reserve flood" in kw.get("error", "")
            and kw.get("flood_total_s") == 201.0
            and kw.get("flood_waits") == 1 for e, kw in logs), logs)
        self.assertFalse(any(e == "slot_alarm" for e, _ in logs),
                         logs)
        self.assertEqual(ledger.slot_rows("pilot10-a"), [])
        self.assertEqual(ledger.upload(TOPIC, 64540)["status"],
                         "parked")
        self.assertTrue(all(
            ledger.upload(TOPIC, m.old_msg_id)["status"] == "pending"
            for m in msgs[1:]))
        self._assert_open_released(ledger)
        # Retryable for real: same reserve now succeeds.
        sleeps, sleeper, clock = self._fake_time()
        code, logs = self._reserve(ledger, msgs, sleeper=sleeper,
                                   clock=clock)
        self.assertEqual(code, 0, logs)
        self.assertEqual(sleeps, [])
        self.assertEqual(len(ledger.slot_rows("pilot10-a")), 10)
        self._assert_open_released(ledger)

    def test_reserve_flood_deadline_bound_before_cap(self):
        # 1-minute budget: first 30s flood sleeps 31, second would
        # end at +62 past the +60 deadline (cumulative 62 is far
        # under the 300 cap, so the deadline is the binding bound).
        ledger, msgs = self._setup(retry_after=1.0)
        sleeps, sleeper, clock = self._fake_time()
        code, logs = self._reserve(
            ledger, msgs, budget_minutes=1, sleeper=sleeper,
            clock=clock,
            transport=self._flood_transport(
                msgs, search_always=FloodWaitError(30)))
        self.assertEqual(code, 2, logs)
        self.assertEqual(sleeps, [31.0])
        self.assertTrue(any(
            e == "slot_reserve_transient"
            and "deadline" in kw.get("error", "")
            for e, kw in logs), logs)
        self.assertFalse(any(e == "slot_alarm" for e, _ in logs),
                         logs)
        self.assertEqual(ledger.slot_rows("pilot10-a"), [])
        self._assert_open_released(ledger)

    def test_reserve_flood_malformed_huge_and_storm_refuse(self):
        # Malformed waits and a single wait over the cap refuse
        # without sleeping at all; a zero-wait storm is bounded by
        # the waits cap. All exit 2 transient, never alarm.
        for label, seconds in (("nan", float("nan")),
                               ("inf", float("inf")),
                               ("negative", -1), ("bool", True),
                               ("text", "3"), ("over_cap", 400)):
            with self.subTest(case=label):
                ledger, msgs = self._setup(retry_after=1.0)
                sleeps, sleeper, clock = self._fake_time()
                code, logs = self._reserve(
                    ledger, msgs, sleeper=sleeper, clock=clock,
                    transport=self._flood_transport(
                        msgs,
                        search_always=FloodWaitError(seconds)))
                self.assertEqual(code, 2, logs)
                self.assertEqual(sleeps, [])
                self.assertFalse(
                    any(e == "slot_alarm" for e, _ in logs), logs)
                self.assertEqual(ledger.slot_rows("pilot10-a"), [])
                self._assert_open_released(ledger)
        ledger, msgs = self._setup(retry_after=1.0)
        sleeps, sleeper, clock = self._fake_time()
        code, logs = self._reserve(
            ledger, msgs, sleeper=sleeper, clock=clock,
            transport=self._flood_transport(
                msgs, search_always=FloodWaitError(0)))
        self.assertEqual(code, 2, logs)
        self.assertEqual(sleeps, [1.0] * 10)  # storm bound, was 100
        self.assertTrue(any(
            e == "slot_reserve_transient"
            and "flood storm" in kw.get("error", "")
            for e, kw in logs), logs)
        self.assertEqual(ledger.slot_rows("pilot10-a"), [])
        self._assert_open_released(ledger)



class SlotEngineTest(unittest.TestCase):
    def _run_all_shards(self, ledger, msgs, transports):
        # Interleave shard work like concurrent jobs: creation turns
        # force order; run work_shard per shard sequentially with a
        # poll sleeper that lets earlier shards create first. To
        # simulate concurrency simply create in order via engines,
        # then edit per shard.
        results = []
        claims = [ledger.claim_slot_shard("pilot10-a", s, f"w{s}",
                                          3600, 2700, now=2000.0)
                  for s in range(5)]
        engines = [SlotEngine(ledger, transports[s],
                              SlotConfig(poll_s=0.01),
                              sleeper=lambda _: None,
                              clock=lambda: 2000.0) for s in range(5)]
        # Creation in source order, each by its assigned shard.
        for i, m in enumerate(msgs):
            engines[i % 5].create_slot(claims[i % 5], DEST, m)
        for s in range(5):
            rows = [r for r in ledger.slot_rows("pilot10-a")
                    if r["slot_shard"] == s]
            for row in rows:
                m = msgs[row["old_msg_id"] - 100]
                outcome = engines[s].edit_slot(
                    claims[s], DEST, m, row)
                results.append(outcome)
        return results

    def test_full_batch_order_preserved_done(self):
        ledger, msgs, _ = setup_ledger()
        # One shared dest, author per shard via separate transports
        # sharing state: use one transport, flip author per edit is
        # wrong; instead share dest dict across transports.
        transports = [FakeTransport(author=s) for s in range(5)]
        shared = {}
        for t in transports:
            t.dest = shared
        # next_id must be shared too: patch via counter object
        counter = [9000]
        for t in transports:
            orig = t.send_placeholder
            def make(orig, t):
                def send(dest_topic_id, m, text):
                    counter[0] += 1
                    t.dest[counter[0]] = t._dummy(m, counter[0])
                    t.created_order.append(m.old_msg_id)
                    return counter[0]
                return send
            t.send_placeholder = make(orig, t)
        outcomes = self._run_all_shards(ledger, msgs, transports)
        self.assertEqual(outcomes, ["edited"] * 10)
        rows = ledger.slot_rows("pilot10-a")
        self.assertTrue(all(r["status"] == "done"
                            and r["placeholder"] == 0 for r in rows))
        # Dest order == source order by new_msg_id.
        self.assertEqual([r["old_msg_id"] for r in sorted(
            rows, key=lambda r: r["new_msg_id"])],
            [m.old_msg_id for m in msgs])
        for r in rows:
            m = msgs[r["old_msg_id"] - 100]
            self.assertEqual(verify_edited(
                shared[r["new_msg_id"]], m, DEST), "")

    def test_ambiguous_create_adopts_no_second_dummy(self):
        ledger, msgs, _ = setup_ledger(n=5)
        t = FakeTransport(author=0)
        t.create_script = [AmbiguousSendError("lost")]
        sc0 = ledger.claim_slot_shard("pilot10-a", 0, "w0", 3600,
                                      2700, now=2000.0)
        eng = SlotEngine(ledger, t, clock=lambda: 2000.0,
                         sleeper=lambda _: None)
        new_id = eng.create_slot(sc0, DEST, msgs[0])
        self.assertEqual(len(t.dest), 1)
        self.assertEqual(ledger.upload(TOPIC, 100)["new_msg_id"],
                         new_id)

    def test_ambiguous_edit_adopts_and_flood_retries(self):
        ledger, msgs, _ = setup_ledger(n=5)
        t = FakeTransport(author=0)
        sc0 = ledger.claim_slot_shard("pilot10-a", 0, "w0", 3600,
                                      2700, now=2000.0)
        eng = SlotEngine(ledger, t, clock=lambda: 2000.0,
                         sleeper=lambda _: None)
        eng.create_slot(sc0, DEST, msgs[0])
        row = ledger.slot_rows("pilot10-a")[0]
        t.edit_script = [FloodWaitError(5), AmbiguousSendError("lost")]
        outcome = eng.edit_slot(sc0, DEST, msgs[0], row)
        self.assertEqual(outcome, "adopted")
        self.assertEqual(ledger.upload(TOPIC, 100)["status"], "done")
        self.assertEqual(len(t.dest), 1)  # never duplicated

    def test_edit_verify_flood_direct_by_id_never_searches(self):
        # 64547/64548 shape: verify reads flood. Direct
        # get_message(new_id) sleeps seconds+1 inside the shared
        # budget and succeeds; search_dest must never run once the
        # dest id is known.
        ledger, msgs, _ = setup_ledger(n=5)
        t = FakeTransport(author=0)
        sc0 = ledger.claim_slot_shard("pilot10-a", 0, "w0", 3600,
                                      2700, now=2000.0)
        sleeps = []
        eng = SlotEngine(ledger, t, clock=lambda: 2000.0,
                         sleeper=sleeps.append)
        eng.create_slot(sc0, DEST, msgs[0])
        row = ledger.slot_rows("pilot10-a")[0]
        t.search_calls = 0
        # pre-edit get floods 3s, post-edit get floods 4s
        t.get_script = [FloodWaitError(3), None,
                        FloodWaitError(4), None]
        outcome = eng.edit_slot(sc0, DEST, msgs[0], row)
        self.assertEqual(outcome, "edited")
        self.assertEqual(sleeps, [4.0, 5.0])   # seconds+1 buffer
        self.assertEqual(t.search_calls, 0)
        self.assertTrue(all(i == row["new_msg_id"]
                            for i in t.get_calls[-4:]))
        self.assertEqual(ledger.upload(TOPIC, 100)["status"], "done")

    def test_edit_flood_storm_parks_at_10_waits_no_attempt_burn(self):
        # Was >100 waits re-downloading/re-uploading per retry.
        ledger, msgs, _ = setup_ledger(n=5)
        t = FakeTransport(author=0)
        sc0 = ledger.claim_slot_shard("pilot10-a", 0, "w0", 3600,
                                      2700, now=2000.0)
        sleeps = []
        eng = SlotEngine(ledger, t, clock=lambda: 2000.0,
                         sleeper=sleeps.append)
        eng.create_slot(sc0, DEST, msgs[0])
        row = ledger.slot_rows("pilot10-a")[0]
        t.edit_script = [FloodWaitError(1)] * 50
        with self.assertRaises(FloodParkError) as ctx:
            eng.edit_slot(sc0, DEST, msgs[0], row)
        self.assertIn("flood storm", str(ctx.exception))
        self.assertEqual(len(sleeps), 10)      # not 100+
        self.assertEqual(sleeps, [2.0] * 10)
        up = ledger.upload(TOPIC, 100)
        self.assertEqual(up["status"], "slot")  # resume-able dummy
        self.assertEqual(up["attempts"], 0)     # flood != attempt
        # Resume with flood gone: same id edits, no duplicate.
        t.edit_script = []
        self.assertEqual(eng.edit_slot(sc0, DEST, msgs[0], row),
                         "edited")
        self.assertEqual(len(t.dest), 1)

    def test_create_known_dest_id_direct_verify_no_search(self):
        # Confirm-crash shape: id ledgered, status back at
        # slot_reserved. Verify direct-by-id, adopt, never search
        # and never create a second dummy.
        ledger, msgs, _ = setup_ledger(n=5)
        t = FakeTransport(author=0)
        sc0 = ledger.claim_slot_shard("pilot10-a", 0, "w0", 3600,
                                      2700, now=2000.0)
        eng = SlotEngine(ledger, t, clock=lambda: 2000.0,
                         sleeper=lambda _: None)
        new_id = eng.create_slot(sc0, DEST, msgs[0])
        ledger.db.execute(
            "UPDATE uploads SET status='slot_reserved' WHERE "
            "topic_root=? AND old_msg_id=?", (TOPIC, 100))
        t.search_calls = 0
        t.search_script = [AssertionError("search must not run")]
        self.assertEqual(eng.create_slot(sc0, DEST, msgs[0]), new_id)
        self.assertEqual(t.search_calls, 0)
        self.assertEqual(len(t.dest), 1)
        self.assertEqual(ledger.upload(TOPIC, 100)["status"], "slot")

    def test_create_search_flood_bounded_by_verify_cap(self):
        # Id unknown: search is allowed but bounded -- 200s floods
        # sleep 201 once (<=300 verify cap), second parks, and no
        # dummy is blind-created.
        ledger, msgs, _ = setup_ledger(n=5)
        t = FakeTransport(author=0)
        t.search_script = [FloodWaitError(200)] * 10
        sc0 = ledger.claim_slot_shard("pilot10-a", 0, "w0", 3600,
                                      2700, now=2000.0)
        sleeps = []
        eng = SlotEngine(ledger, t, clock=lambda: 2000.0,
                         sleeper=sleeps.append)
        with self.assertRaises(FloodParkError) as ctx:
            eng.create_slot(sc0, DEST, msgs[0])
        self.assertIn("verify flood", str(ctx.exception))
        self.assertEqual(sleeps, [201.0])
        self.assertEqual(t.dest, {})
        self.assertEqual(ledger.upload(TOPIC, 100)["status"],
                         "slot_reserved")

    def test_verify_and_edit_share_one_flood_budget(self):
        # Waits do not reset per phase: 6 verify floods + edit
        # floods park at 10 total, not 10 per phase.
        ledger, msgs, _ = setup_ledger(n=5)
        t = FakeTransport(author=0)
        sc0 = ledger.claim_slot_shard("pilot10-a", 0, "w0", 3600,
                                      2700, now=2000.0)
        sleeps = []
        eng = SlotEngine(ledger, t, clock=lambda: 2000.0,
                         sleeper=sleeps.append)
        eng.create_slot(sc0, DEST, msgs[0])
        row = ledger.slot_rows("pilot10-a")[0]
        t.get_script = [FloodWaitError(1)] * 6 + [None]
        t.edit_script = [FloodWaitError(1)] * 50
        with self.assertRaises(FloodParkError):
            eng.edit_slot(sc0, DEST, msgs[0], row)
        self.assertEqual(len(sleeps), 10)

    def test_wrong_author_edit_parks_definite(self):
        ledger, msgs, _ = setup_ledger(n=5)
        t0, t1 = FakeTransport(author=0), FakeTransport(author=1)
        t1.dest = t0.dest
        sc0 = ledger.claim_slot_shard("pilot10-a", 0, "w0", 3600,
                                      2700, now=2000.0)
        eng0 = SlotEngine(ledger, t0, clock=lambda: 2000.0,
                          sleeper=lambda _: None)
        eng0.create_slot(sc0, DEST, msgs[0])
        row = ledger.slot_rows("pilot10-a")[0]
        eng1 = SlotEngine(ledger, t1, clock=lambda: 2000.0,
                          sleeper=lambda _: None)
        with self.assertRaises(DefiniteSendError):
            eng1.edit_slot(sc0, DEST, msgs[0], row)
        self.assertEqual(ledger.upload(TOPIC, 100)["status"], "slot")
        self.assertEqual(ledger.upload(TOPIC, 100)["attempts"], 1)

    def test_edit_start_deadline_refuses_old_slot(self):
        ledger, msgs, _ = setup_ledger(n=5)
        t = FakeTransport(author=0)
        sc0 = ledger.claim_slot_shard("pilot10-a", 0, "w0", 3600,
                                      2700, now=2000.0)
        eng = SlotEngine(ledger, t, clock=lambda: 2000.0,
                         sleeper=lambda _: None)
        eng.create_slot(sc0, DEST, msgs[0])
        row = dict(ledger.slot_rows("pilot10-a")[0])
        row["slot_created_at"] = 2000.0 - 37 * 3600
        with self.assertRaises(DefiniteSendError) as ctx:
            eng.edit_slot(sc0, DEST, msgs[0], row)
        self.assertIn("expiry", str(ctx.exception))
        self.assertEqual(t.edited, [])

    def test_placeholder_text_within_caption_limit(self):
        m = SourceMessage(TOPIC, 5, file_name="x" * 200 + ".mp4",
                          size=123, caption="c" * 900,
                          media_kind="video")
        text = placeholder_text(m)
        self.assertLessEqual(len(text), 1024)
        self.assertTrue(text.startswith("[placeholder]"))
        self.assertIn(m.marker, text)
        self.assertIn("[gori:fp:", text)


class SlotCliGateTest(unittest.TestCase):
    def test_validate_args_slot_gates(self):
        from gori_deploy.cli import build_parser, validate_args
        base = ["--shard", "0", "--topic", "61731", "--pilot", "10",
                "--slot-phase", "work", "--slot-batch-id", "pilot10-a"]
        self.assertEqual(validate_args(
            build_parser().parse_args(base)), "")
        for bad in (["--shard", "manual"], ["--pilot", "51"],
                    ["--pilot", "0"], ["--slot-batch-id", "../x"]):
            args = list(base)
            for i in range(0, len(bad), 2):
                args[args.index(bad[i]) + 1] = bad[i + 1]
            self.assertNotEqual(validate_args(
                build_parser().parse_args(args)), "", bad)

    def test_execute_slot_requires_env_gate(self):
        from gori_deploy.cli import build_parser, execute
        args = build_parser().parse_args(
            ["--shard", "0", "--topic", "61731", "--pilot", "10",
             "--slot-phase", "work", "--slot-batch-id", "pilot10-a",
             "--execute"])
        env = {"GORI_EXECUTE_CONFIRM": "1",
               "TELEGRAM_SESSION": "x", "TELEGRAM_API_ID": "1",
               "TELEGRAM_API_HASH": "x", "OLD_CHAT_ID": "-1",
               "NEW_CHAT_ID": "-2", "TURSO_URL": "https://x",
               "TURSO_DB_TOKEN": "x", "EXPECTED_DB_EPOCH": "e1"}

        class FakeLedger:
            def assert_epoch(self, epoch):
                pass
            def topic(self, topic_root):
                return {"topic_root": topic_root, "closed": 1,
                        "allowed": 1, "dest_topic_id": DEST}

        class FakeTransport2:
            def connect(self):
                pass
            def close(self):
                pass
        # No GORI_SLOT_MODE -> config refusal, nothing runs.
        self.assertEqual(execute(args, env=env, ledger=FakeLedger(),
                                 transport=FakeTransport2()), 4)


class SlotWorkflowTest(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.yaml = (DEPLOY / ".github" / "workflows"
                    / "append-pratham-slots.yml").read_text()

    def test_dispatch_only_dry_default_session_isolation(self):
        y = self.yaml
        self.assertIn("workflow_dispatch:", y)
        for banned in ("schedule:", "repository_dispatch:",
                       "pull_request:", "upload-artifact"):
            self.assertNotIn(banned, y)
        self.assertIn('default: true', y)  # dry_run
        self.assertIn("APPEND-PRATHAM-SLOTS", y)
        self.assertIn("GORI_SLOT_MODE=1", y)
        for shard in range(5):
            self.assertIn(f"secrets.TELEGRAM_SESSION_{shard}", y)
            self.assertIn(f"group: gori2-shard-{shard}", y)
        # Each job block references exactly one shard session.
        for block in re.split(r"\n  slots-", y)[1:]:
            sessions = set(re.findall(
                r"secrets\.TELEGRAM_SESSION_(\d)", block))
            self.assertEqual(len(sessions), 1, block[:80])

    def test_validate_shell_fails_closed(self):
        blocks = re.findall(r"run: \|\n((?:          .*\n)+)",
                            self.yaml)
        validate = [b for b in blocks if "APPEND-PRATHAM-SLOTS" in b]
        self.assertTrue(validate)
        script = "\n".join(line[10:] for line in
                           validate[0].splitlines())
        env = dict(os.environ, CONFIRM_RAW="wrong", DRY_RUN_RAW="true",
                   PHASE_RAW="work", BATCH_RAW="pilot10-a",
                   PILOT_RAW="10", EXPECTED_DB_EPOCH="")
        proc = subprocess.run(["bash", "-c", script], env=env,
                              capture_output=True, text=True)
        self.assertNotEqual(proc.returncode, 0)


class SlotTursoTest(unittest.TestCase):
    def test_turso_slot_round_trip(self):
        from test_turso_ledger import FakePipeline
        from gori_deploy.turso_ledger import (TursoClient, TursoLedger,
                                              apply_migration)
        fake = FakePipeline()
        client = TursoClient("https://fake.invalid", token="t",
                             http_post=fake, sleep=lambda s: None)
        db = fake.db
        db.execute("INSERT INTO topics VALUES "
                   "(100, 'Pratham', 4137, NULL, NULL, 1, 0, 0, 0, 200)")
        for old in range(11, 16):
            db.execute(
                "INSERT INTO uploads (topic_root, old_msg_id, status) "
                "VALUES (100, ?, 'pending')", (old,))
        apply_migration(client)
        ledger = TursoLedger(client)
        claim = ledger.claim(100, "coord", 3600, 2700, now=1000.0)
        self.assertIsNotNone(claim)
        msgs = [SourceMessage(100, old, file_name=f"l{old}.mp4",
                              size=10, duration=5, caption="c",
                              media_kind="video")
                for old in range(11, 16)]
        ledger.register_manifest(claim, msgs, now=1000.0)
        for m in msgs:
            ledger.begin_intent(claim, m, now=1000.0)
        info = ledger.reserve_slot_batch(claim, "pilot5-a", msgs,
                                         shard_count=5, now=1001.0)
        self.assertEqual(info["count"], 5)
        ledger.release(claim, flush_confirmed=True, now=1002.0)
        # Normal claim blocked by slot rows; pending_uploads hides them.
        self.assertIsNone(ledger.claim(100, "wave", 3600, 2700,
                                       now=1003.0))
        self.assertEqual(ledger.pending_uploads(100, limit=10), [])
        sc = ledger.claim_slot_shard("pilot5-a", 0, "w0", 3600, 2700,
                                     now=1010.0)
        self.assertIsNotNone(sc)
        ledger.begin_slot_create(sc, msgs[0], now=1011.0)
        ledger.confirm_slot_created(sc, msgs[0], 9001, now=1012.0)
        ledger.settle_slot_done(sc, msgs[0], 9001, now=1013.0)
        rows = ledger.slot_rows("pilot5-a")
        self.assertEqual(rows[0]["status"], "done")
        self.assertEqual(ledger.topic(100)["cursor"], 11)

    def test_turso_reserve_parked_retry_due_gate(self):
        # Production ledger: parked head reserves only retry-due.
        from test_turso_ledger import FakePipeline
        from gori_deploy.turso_ledger import (TursoClient, TursoLedger,
                                              apply_migration)
        for retry_after, ok in ((1.0, True), (999999.0, False)):
            fake = FakePipeline()
            client = TursoClient("https://fake.invalid", token="t",
                                 http_post=fake, sleep=lambda s: None)
            db = fake.db
            db.execute("INSERT INTO topics VALUES "
                       "(100, 'Pratham', 4137, NULL, NULL, 1, 0, 0, "
                       "0, 200)")
            for old in range(11, 14):
                db.execute(
                    "INSERT INTO uploads (topic_root, old_msg_id, "
                    "status) VALUES (100, ?, 'pending')", (old,))
            apply_migration(client)
            ledger = TursoLedger(client)
            claim = ledger.claim(100, "coord", 3600, 2700,
                                 now=1000.0)
            msgs = [SourceMessage(100, old,
                                  file_name=f"l{old}.mp4", size=10,
                                  duration=5, caption="c",
                                  media_kind="video")
                    for old in range(11, 14)]
            ledger.register_manifest(claim, msgs, now=1000.0)
            for m in msgs:
                ledger.begin_intent(claim, m, now=1000.0)
            db.execute(
                "UPDATE uploads SET status='parked', retry_after=? "
                "WHERE topic_root=100 AND old_msg_id=11",
                (retry_after,))
            # pending_uploads must surface the parked head + gate.
            rows = ledger.pending_uploads(100, limit=10)
            self.assertEqual(rows[0]["old_msg_id"], 11)
            self.assertEqual(rows[0]["status"], "parked")
            self.assertEqual(rows[0]["retry_after"], retry_after)
            if ok:
                info = ledger.reserve_slot_batch(
                    claim, "pilot3-a", msgs, shard_count=5,
                    now=1001.0)
                self.assertEqual(info["first_old_msg_id"], 11)
            else:
                with self.assertRaises(HeadOfLineError) as ctx:
                    ledger.reserve_slot_batch(
                        claim, "pilot3-a", msgs, shard_count=5,
                        now=1001.0)
                self.assertIn("parked_not_due", str(ctx.exception))
                self.assertEqual(ledger.slot_rows("pilot3-a"), [])


if __name__ == "__main__":
    unittest.main()
