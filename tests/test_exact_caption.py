"""Exact/blank final caption tests (2026-12-28 marker-caption bug).

Final dest caption must be EXACTLY the original source caption, blank
when the source had none. No visible [gori:v1:...] marker in final
posts. Identity is fingerprint + ledger intent; legacy marker copies
are adopted and edited clean, never duplicated beside.
"""
import os
import sys
import unittest

sys.path.insert(0, os.path.join(os.path.dirname(__file__), "..", "src"))
sys.path.insert(0, os.path.dirname(__file__))

from gori_fixed.engine import Engine, EngineConfig
from gori_fixed.ledger import Ledger
from gori_fixed.models import (AmbiguousSendError, DefiniteSendError,
                               DestMessage, SourceMessage)
from gori_fixed.slots import SlotEngine, placeholder_text, verify_edited

TOPIC, DEST = 10, 555


def src(old, caption="Pronoun_lec_7 notes", kind="video",
        name=None, size=100, grouped_id=None):
    return SourceMessage(
        TOPIC, old, "media", name or f"f{old}.mp4", size, 60, caption,
        grouped_id=grouped_id, media_kind=kind,
        mime="video/mp4" if kind == "video" else "application/pdf")


class FakeTransport:
    def __init__(self):
        self.dest = []
        self.next_id = 9000
        self.send_calls = []
        self.album_calls = []
        self.edit_caption_calls = []
        self.ambiguous_next = False

    def _land(self, dest_topic_id, msg, caption):
        self.next_id += 1
        self.dest.append(DestMessage(
            self.next_id, dest_topic_id, msg.fingerprint, caption,
            msg.file_name, msg.size, duration=msg.duration,
            kind=msg.media_kind or "media",
            grouped_id=msg.grouped_id))
        return self.next_id

    def list_dest(self, dest_topic_id):
        return [d for d in self.dest if d.dest_topic_id == dest_topic_id]

    def search_dest(self, dest_topic_id, fingerprint="",
                    marker_prefix=""):
        out = self.list_dest(dest_topic_id)
        if marker_prefix:
            out = [d for d in out
                   if d.marker_key_prefix == marker_prefix]
        if fingerprint:
            out = [d for d in out if d.fingerprint == fingerprint]
        return out

    def get_message(self, new_msg_id):
        return next((d for d in self.dest
                     if d.new_msg_id == new_msg_id), None)

    def send(self, dest_topic_id, msg, caption):
        self.send_calls.append(msg.old_msg_id)
        new_id = self._land(dest_topic_id, msg, caption)
        if self.ambiguous_next:
            self.ambiguous_next = False
            raise AmbiguousSendError("landed, response lost")
        return new_id

    def bot_copy(self, dest_topic_id, msg, caption):
        raise DefiniteSendError("no bot", meta={})

    def send_album(self, dest_topic_id, msgs, captions):
        self.album_calls.append([m.old_msg_id for m in msgs])
        return [self._land(dest_topic_id, m, c)
                for m, c in zip(msgs, captions)]

    def send_placeholder(self, dest_topic_id, msg, text):
        self.next_id += 1
        self.dest.append(DestMessage(
            self.next_id, dest_topic_id,
            "placeholder:" + msg.fingerprint, text,
            f"placeholder-{msg.old_msg_id}.txt", 0, kind="placeholder"))
        return self.next_id

    def edit_caption(self, dest_topic_id, new_msg_id, caption):
        self.edit_caption_calls.append((new_msg_id, caption))
        for i, d in enumerate(self.dest):
            if d.new_msg_id == new_msg_id:
                self.dest[i] = DestMessage(
                    d.new_msg_id, d.dest_topic_id, d.fingerprint,
                    caption, d.file_name, d.size,
                    duration=d.duration, kind=d.kind,
                    grouped_id=d.grouped_id)
                return new_msg_id
        raise DefiniteSendError("not found", meta={})

    def find_topics(self, title):
        return []

    def create_topic(self, title, random_id):
        return DEST

    def delete_messages(self, dest_topic_id, ids):
        return {}


class ExactCaptionTest(unittest.TestCase):
    def setup(self):
        self.now = [1_700_000_000.0]
        led = Ledger()
        led.upsert_topic(TOPIC, "course", True, True, top_msg=999)
        led.set_dest_mapping(TOPIC, DEST, "course")
        tr = FakeTransport()
        eng = Engine(led, tr, EngineConfig(),
                     sleeper=lambda s: None,
                     clock=lambda: self.now[0])
        claim = led.claim(TOPIC, "shard-0", eng.cfg.lease_seconds,
                          eng.cfg.budget_seconds, now=self.now[0])
        return led, tr, eng, claim

    def run_msgs(self, msgs):
        led, tr, eng, claim = self.setup()
        result = eng.process_topic(claim, DEST, msgs)
        return led, tr, result

    def assert_no_marker(self, tr):
        for d in tr.dest:
            self.assertNotIn("[gori:v1:", d.caption)
            self.assertNotIn("[gori:fp:", d.caption)

    def test_real_caption_exact_video_and_pdf(self):
        msgs = [src(101), src(102, caption="Pronoun_lec_7.pdf notes",
                               kind="document", name="Pronoun_lec_7.pdf")]
        led, tr, result = self.run_msgs(msgs)
        self.assertEqual(result.confirmed, 2)
        self.assertEqual([d.caption for d in tr.dest],
                         ["Pronoun_lec_7 notes",
                          "Pronoun_lec_7.pdf notes"])
        self.assert_no_marker(tr)

    def test_empty_caption_blank_not_marker(self):
        led, tr, result = self.run_msgs([src(101, caption="")])
        self.assertEqual(result.confirmed, 1)
        self.assertEqual(tr.dest[0].caption, "")
        self.assert_no_marker(tr)

    def test_long_caption_near_and_at_1024_exact(self):
        cap = "x" * 1020 + "_end"          # exactly 1024
        self.assertEqual(len(cap), 1024)
        led, tr, result = self.run_msgs([src(101, caption=cap)])
        self.assertEqual(result.confirmed, 1)
        self.assertEqual(tr.dest[0].caption, cap)
        self.assert_no_marker(tr)

    def test_album_captions_exact_and_blank(self):
        msgs = [src(101, caption="Album title", grouped_id=777),
                src(102, caption="", grouped_id=777),
                src(103, caption="third", grouped_id=777)]
        led, tr, result = self.run_msgs(msgs)
        self.assertEqual(tr.album_calls, [[101, 102, 103]])
        self.assertEqual([d.caption for d in tr.dest],
                         ["Album title", "", "third"])
        self.assert_no_marker(tr)

    def test_ambiguous_send_adopted_no_duplicate(self):
        led, tr, eng, claim = self.setup()
        tr.ambiguous_next = True
        result = eng.process_topic(claim, DEST, [src(101)])
        self.assertEqual(len(tr.dest), 1)          # no second copy
        self.assertEqual(tr.send_calls, [101])     # never resent
        self.assertEqual(tr.dest[0].caption, "Pronoun_lec_7 notes")
        self.assertEqual(led.upload(TOPIC, 101)["status"], "done")
        self.assert_no_marker(tr)

    def test_crash_after_send_before_ledger_adopted(self):
        # Send landed exact, process died before confirm: intent row
        # (attempts=0) + dest copy. Next wave must adopt, not resend.
        led, tr, eng, claim = self.setup()
        m = src(101, caption="")
        led.begin_intent(claim, m, now=self.now[0])
        tr._land(DEST, m, "")
        result = eng.process_topic(claim, DEST, [m])
        self.assertEqual(tr.send_calls, [])
        self.assertEqual(len(tr.dest), 1)
        self.assertEqual(tr.dest[0].caption, "")
        self.assertEqual(led.upload(TOPIC, 101)["status"], "done")
        self.assert_no_marker(tr)

    def test_crash_after_legacy_marker_send_cleaned_adopted(self):
        # Old-code send landed with marker, crash before ledger/clean:
        # adopt SAME post after editing caption exact/blank.
        for caption, expected in (("Pronoun_lec_7 notes",
                                   "Pronoun_lec_7 notes"), ("", "")):
            with self.subTest(caption=caption):
                led, tr, eng, claim = self.setup()
                m = src(101, caption=caption)
                led.begin_intent(claim, m, now=self.now[0])
                legacy = (caption + "\n" + m.marker) if caption \
                    else m.marker
                tr._land(DEST, m, legacy)
                result = eng.process_topic(claim, DEST, [m])
                self.assertEqual(tr.send_calls, [])
                self.assertEqual(len(tr.dest), 1)
                self.assertEqual(tr.dest[0].caption, expected)
                self.assertEqual(led.upload(TOPIC, 101)["status"],
                                 "done")
                self.assert_no_marker(tr)

    def test_exact_caption_model(self):
        self.assertEqual(src(1, caption="a_b **c**").exact_caption(),
                         "a_b **c**")
        self.assertEqual(src(1, caption="").exact_caption(), "")
        m = src(1, caption="hi")
        self.assertEqual(
            SourceMessage(TOPIC, 1, caption="hi\n" + m.marker,
                          media_kind="video").exact_caption(), "hi")


class PlaceholderEditExactTest(unittest.TestCase):
    def test_placeholder_edit_final_exact(self):
        from test_slots import FakeTransport as SlotFake, setup_ledger
        for caption in ("Lecture 100",):
            with self.subTest(caption=caption):
                ledger, msgs, _ = setup_ledger(n=5)
                m = msgs[0]
                t = SlotFake(author=0)
                sc = ledger.claim_slot_shard(
                    "pilot10-a", 0, "w0", 3600, 2700, now=2000.0)
                eng = SlotEngine(ledger, t, clock=lambda: 2000.0,
                                 sleeper=lambda _: None)
                eng.create_slot(sc, 4137, m)
                row = dict(ledger.slot_rows("pilot10-a")[0])
                self.assertEqual(eng.edit_slot(sc, 4137, m, row),
                                 "edited")
                dest = list(t.dest.values())[0]
                self.assertEqual(dest.caption, caption)
                self.assertNotIn("[gori:v1:", dest.caption)

    def test_verify_edited_requires_exact_blank(self):
        m = src(101, caption="")
        exact = DestMessage(9001, DEST, m.fingerprint, "",
                            m.file_name, m.size, duration=60,
                            kind="video")
        self.assertEqual(verify_edited(exact, m, DEST), "")
        marked = DestMessage(9001, DEST, m.fingerprint, m.marker,
                             m.file_name, m.size, duration=60,
                             kind="video")
        self.assertIn("not exact", verify_edited(marked, m, DEST))

    def test_crash_after_edit_before_ledger_adopted(self):
        # Edit landed exact, crash before settle: next edit_slot
        # adopts the same post, no re-edit, no duplicate.
        from test_slots import FakeTransport as SlotFake, setup_ledger
        ledger, msgs, _ = setup_ledger(n=5)
        m = msgs[0]
        t = SlotFake(author=0)
        sc = ledger.claim_slot_shard("pilot10-a", 0, "w0", 3600,
                                     2700, now=2000.0)
        eng = SlotEngine(ledger, t, clock=lambda: 2000.0,
                         sleeper=lambda _: None)
        eng.create_slot(sc, 4137, m)
        row = dict(ledger.slot_rows("pilot10-a")[0])
        # Simulate landed edit + crash before ledger settle.
        t._apply_edit(row["new_msg_id"], m, m.exact_caption())
        t.edited.clear()
        self.assertEqual(eng.edit_slot(sc, 4137, m, row), "adopted")
        self.assertEqual(t.edited, [])
        dest = list(t.dest.values())[0]
        self.assertEqual(dest.caption, m.caption)
        self.assertNotIn("[gori:v1:", dest.caption)

    def test_crash_after_marker_edit_before_ledger_cleaned(self):
        from test_slots import FakeTransport as SlotFake, setup_ledger
        ledger, msgs, _ = setup_ledger(n=5)
        m = msgs[0]
        t = SlotFake(author=0)

        def edit_caption(dest_topic_id, new_id, caption):
            cur = t.dest[new_id]
            t.dest[new_id] = DestMessage(
                new_id, cur.dest_topic_id, cur.fingerprint, caption,
                cur.file_name, cur.size, duration=cur.duration,
                kind=cur.kind, author_id=cur.author_id)
            return new_id
        t.edit_caption = edit_caption
        sc = ledger.claim_slot_shard("pilot10-a", 0, "w0", 3600,
                                     2700, now=2000.0)
        eng = SlotEngine(ledger, t, clock=lambda: 2000.0,
                         sleeper=lambda _: None)
        eng.create_slot(sc, 4137, m)
        row = dict(ledger.slot_rows("pilot10-a")[0])
        t._apply_edit(row["new_msg_id"], m,
                      m.caption + "\n" + m.marker)
        self.assertEqual(eng.edit_slot(sc, 4137, m, row), "adopted")
        dest = list(t.dest.values())[0]
        self.assertEqual(dest.caption, m.caption)
        self.assertNotIn("[gori:v1:", dest.caption)


class AdapterExactCaptionTest(unittest.TestCase):
    def make(self):
        from test_telethon_adapter import FakeClient
        from gori_deploy.telethon_adapter import TelethonTransport
        client = FakeClient()
        transport = TelethonTransport(
            client=client, source_chat_id=-100111,
            dest_chat_id=-100222, allowed_topics={10: 20})
        self.addCleanup(transport.close)
        return client, transport

    def test_send_file_parse_mode_off_exact_caption(self):
        from test_telethon_adapter import video_raw, video_source
        client, transport = self.make()
        client.source_msgs[100] = video_raw(caption="Pronoun_lec_7")
        msg = video_source(caption="Pronoun_lec_7")
        transport.send(20, msg, msg.exact_caption())
        (record,) = client.sent_files
        self.assertEqual(record["caption"], "Pronoun_lec_7")
        self.assertIsNone(record["parse_mode"])  # () = Telethon default markdown, None = off

    def test_edit_caption_to_blank_and_exact(self):
        from test_telethon_adapter import raw_msg
        client, transport = self.make()
        client.dest_msgs = [raw_msg(500, "[gori:v1:abc]", reply_top=20)]
        transport.edit_caption(20, 500, "")
        self.assertEqual(client.dest_msgs[0].message, "")
        transport.edit_caption(20, 500, "Pronoun_lec_7")
        self.assertEqual(client.dest_msgs[0].message, "Pronoun_lec_7")
        self.assertEqual(client.edited_messages[-1]["text"],
                         "Pronoun_lec_7")


if __name__ == "__main__":
    unittest.main()
