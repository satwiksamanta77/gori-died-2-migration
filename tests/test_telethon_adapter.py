"""Fake-client tests for gori_deploy.telethon_adapter.

No telethon, no network, no secrets: the adapter must import and behave
with an injected fake async client. Run from deploy/:
  PYTHONPATH=src python3 -m unittest discover -s tests -p test_telethon_adapter.py -v
"""
import asyncio
import os
import sys
import time
import unittest
from collections import namedtuple
from types import SimpleNamespace

sys.path.insert(0, os.path.join(os.path.dirname(__file__), "..", "src"))

from gori_fixed.models import (AmbiguousSendError, DefiniteSendError,
                               FloodWaitError, SourceMessage, build_payload)
from gori_deploy.telethon_adapter import (MissingEnvError, TelethonTransport,
                                         extract_message_fields,
                                         force_dc_port_80, message_to_source)


# ------------------------------------------------------------- fake types
class DocumentAttributeFilename:
    def __init__(self, file_name):
        self.file_name = file_name


class DocumentAttributeVideo:
    def __init__(self, duration, w, h, supports_streaming=True):
        self.duration, self.w, self.h = duration, w, h
        self.supports_streaming = supports_streaming


class DocumentAttributeAudio:
    def __init__(self, duration, voice=False, title=None, performer=None):
        self.duration, self.voice = duration, voice
        self.title, self.performer = title, performer


class DocumentAttributeSticker:
    pass


class DocumentAttributeAnimated:
    pass


class FloodWaitErrorFake(Exception):
    def __init__(self, seconds):
        super().__init__(f"flood wait {seconds}")
        self.seconds = seconds


# Adapter maps by class NAME containing 'flood'; give it the real shape.
FloodWaitErrorFake.__name__ = "FloodWaitError"


class FileReferenceExpiredError(Exception):
    pass


class ChatWriteForbiddenError(Exception):
    pass


def raw_msg(mid, text="", reply_top=None, **kw):
    msg = SimpleNamespace(id=mid, message=text, media=None, document=None,
                          photo=None, poll=None, action=None, file=None,
                          grouped_id=None, sender_id=4242, thumb=None,
                          reply_to=(SimpleNamespace(reply_to_top_id=reply_top)
                                    if reply_top else None))
    for key, value in kw.items():
        setattr(msg, key, value)
    return msg


def video_raw(mid=100, size=11, reply_top=10, caption="Lecture"):
    doc = SimpleNamespace(
        id=987654, size=size, mime_type="video/mp4",
        attributes=[DocumentAttributeFilename("lec.mp4"),
                    DocumentAttributeVideo(60, 1280, 720, True)],
        thumbs=[])
    return raw_msg(mid, caption, reply_top=reply_top, document=doc,
                   media=SimpleNamespace(document=doc),
                   file=SimpleNamespace(name="lec.mp4", size=size,
                                        mime_type="video/mp4", duration=60,
                                        width=1280, height=720),
                   grouped_id=555)


def video_source(**over):
    fields = dict(topic_root=10, old_msg_id=100, kind="media",
                  file_name="lec.mp4", size=11, duration=60,
                  caption="Lecture", width=1280, height=720,
                  mime="video/mp4", media_kind="video", content_id="987654")
    fields.update(over)
    return SourceMessage(**fields)


class FakeClient:
    """Async Telethon-like client. Records everything, commits to dest."""

    def __init__(self):
        self.source_msgs = {}
        self.dest_msgs = []
        self.topics = []            # SimpleNamespace(id,title,closed,random_id)
        self.topic_closed_map = {}
        self.next_id = 9000
        self.sent_files = []
        self.sent_messages = []
        self.downloads = []
        self.deleted = []
        self.created_topics = []
        self.edited_messages = []
        self.edit_behaviour = "ok"  # ok|author|expired|flood|unknown
        self.get_calls = []
        self.download_errors = []
        self.send_behaviour = "ok"  # ok|flood|hang|forbidden|unknown
        self.album_return_ids = None
        self.delete_set = None      # None = delete all requested
        self.search_returns_empty = False
        self.dc_options = [SimpleNamespace(port=443),
                           SimpleNamespace(port=443)]
        self.session = SimpleNamespace(
            dc_options={1: SimpleNamespace(port=443)})
        self._config = SimpleNamespace(
            dc_options=[SimpleNamespace(port=5222)])

    async def connect(self):
        return True

    async def is_user_authorized(self):
        return True

    async def get_messages(self, entity, ids=None):
        self.get_calls.append((entity, ids))
        pool = (self.source_msgs if entity == -100111
                else {m.id: m for m in self.dest_msgs})
        if isinstance(ids, (list, tuple)):
            return [pool.get(i) for i in ids]
        return pool.get(ids)

    async def iter_messages(self, entity, reply_to=None, search=None):
        for msg in list(self.dest_msgs):
            top = msg.reply_to.reply_to_top_id if msg.reply_to else None
            if reply_to is not None and top != reply_to:
                continue
            if search is not None:
                if self.search_returns_empty:
                    continue
                if search not in (msg.message or ""):
                    continue
            yield msg

    async def download_media(self, message, file=None, thumb=None):
        self.downloads.append((message.id, file))
        if self.download_errors:
            raise self.download_errors.pop(0)
        size = getattr(message, "download_size", None)
        if size is None:
            size = message.file.size if message.file else 0
        with open(file, "wb") as fh:
            fh.write(b"x" * size)
        return file

    async def send_file(self, entity, file, caption=None, reply_to=None,
                        attributes=None, thumb=None, random_id=None,
                        force_document=None, mime_type=None, file_name=None,
                        parse_mode=None):
        files = file if isinstance(file, list) else [file]
        record = {"entity": entity, "file": file, "caption": caption,
                  "parse_mode": parse_mode,
                  "reply_to": reply_to, "attributes": attributes,
                  "thumb": thumb, "random_id": random_id,
                  "force_document": force_document, "mime_type": mime_type,
                  "file_name": file_name,
                  "existed": [os.path.exists(f) for f in files],
                  "sizes": [os.path.getsize(f) if os.path.exists(f) else -1
                            for f in files]}
        self.sent_files.append(record)
        if self.send_behaviour == "flood":
            raise FloodWaitErrorFake(42)
        if self.send_behaviour == "hang":
            await asyncio.sleep(5)
        if self.send_behaviour == "forbidden":
            raise ChatWriteForbiddenError("write forbidden")
        if self.send_behaviour == "unknown":
            raise RuntimeError("socket exploded mid-send")
        if self.album_return_ids is not None:
            return [SimpleNamespace(id=i) for i in self.album_return_ids]
        captions = caption if isinstance(caption, list) else [caption]
        out = []
        for cap in captions:
            self.next_id += 1
            self.dest_msgs.append(raw_msg(self.next_id, cap or "",
                                          reply_top=reply_to))
            out.append(SimpleNamespace(id=self.next_id))
        return out if isinstance(file, list) else out[0]

    async def send_message(self, entity, text, reply_to=None, random_id=None,
                           parse_mode=None):
        self.sent_messages.append({"entity": entity, "text": text,
                                   "reply_to": reply_to,
                                   "parse_mode": parse_mode,
                                   "random_id": random_id})
        if self.send_behaviour == "flood":
            raise FloodWaitErrorFake(7)
        if self.send_behaviour == "hang":
            await asyncio.sleep(5)
        self.next_id += 1
        self.dest_msgs.append(raw_msg(self.next_id, text, reply_top=reply_to))
        return SimpleNamespace(id=self.next_id)

    async def edit_message(self, entity, message, text=None, file=None,
                           attributes=None, thumb=None,
                           force_document=False, parse_mode=None,
                           supports_streaming=False):
        self.edited_messages.append(
            {"entity": entity, "message": message, "text": text,
             "file": file, "attributes": attributes, "thumb": thumb,
             "force_document": force_document,
             "supports_streaming": supports_streaming,
             "existed": os.path.exists(file) if isinstance(file, str)
             else None})
        if self.edit_behaviour == "author":
            raise RuntimeError("MESSAGE_AUTHOR_REQUIRED")
        if self.edit_behaviour == "expired":
            raise RuntimeError("MESSAGE_EDIT_TIME_EXPIRED")
        if self.edit_behaviour == "flood":
            raise FloodWaitErrorFake(30)
        if self.edit_behaviour == "unknown":
            raise RuntimeError("socket exploded mid-edit")
        for d in self.dest_msgs:
            if d.id == message and text is not None:
                d.message = text
        return SimpleNamespace(id=message)

    async def delete_messages(self, entity, ids):
        self.deleted.append((entity, list(ids)))
        doomed = set(ids) if self.delete_set is None else self.delete_set
        self.dest_msgs = [m for m in self.dest_msgs if m.id not in doomed]
        return True

    async def get_forum_topics(self, entity):
        return list(self.topics)

    async def get_forum_topic(self, entity, topic_id):
        return SimpleNamespace(id=topic_id,
                               closed=self.topic_closed_map.get(topic_id,
                                                                False))

    async def create_forum_topic(self, entity, title=None, random_id=None):
        self.created_topics.append((entity, title, random_id))
        self.next_id += 1
        topic = SimpleNamespace(id=self.next_id, title=title, closed=False,
                                random_id=random_id)
        self.topics.append(topic)
        return topic


class AdapterTestCase(unittest.TestCase):
    def setUp(self):
        self.client = FakeClient()
        self.transports = []

    def tearDown(self):
        for transport in self.transports:
            transport.close()

    def make(self, **kw):
        kw.setdefault("client", self.client)
        kw.setdefault("source_chat_id", -100111)
        kw.setdefault("dest_chat_id", -100222)
        kw.setdefault("allowed_topics", {10: 20})
        transport = TelethonTransport(**kw)
        self.transports.append(transport)
        return transport


class TestImportAndEnv(AdapterTestCase):
    def test_import_without_telethon(self):
        self.assertNotIn("telethon", sys.modules)

    def test_env_missing_names_only(self):
        env = {"TELEGRAM_SESSION": "secret-value-must-not-appear"}
        with self.assertRaises(MissingEnvError) as ctx:
            TelethonTransport.from_env(environ=env)
        message = str(ctx.exception)
        for name in ("TELEGRAM_API_ID", "TELEGRAM_API_HASH", "BOT_TOKEN",
                     "OLD_CHAT_ID", "NEW_CHAT_ID"):
            self.assertIn(name, message)
        self.assertNotIn("secret-value-must-not-appear", message)
        self.assertNotIn("telethon", sys.modules)   # env checked first


class TestClassify(AdapterTestCase):
    def kinds(self, msg):
        f = extract_message_fields(msg)
        return f["kind"], f["media_kind"]

    def test_all_kinds(self):
        doc = lambda mime, attrs=(): SimpleNamespace(  # noqa: E731
            id=1, size=10, mime_type=mime, attributes=list(attrs), thumbs=[])
        cases = [
            (video_raw(), ("media", "video")),
            (raw_msg(1, "c", document=doc("application/pdf",
                     [DocumentAttributeFilename("a.pdf")])),
             ("media", "document")),
            (raw_msg(1, "c", photo=SimpleNamespace(
                id=5, sizes=[SimpleNamespace(size=99)])),
             ("media", "photo")),
            (raw_msg(1, "c", document=doc("video/mp4",
                     [DocumentAttributeAnimated()])),
             ("media", "animation")),
            (raw_msg(1, "c", document=doc("audio/mpeg",
                     [DocumentAttributeAudio(30)])),
             ("media", "audio")),
            (raw_msg(1, "c", document=doc("audio/ogg",
                     [DocumentAttributeAudio(9, voice=True)])),
             ("media", "voice")),
            (raw_msg(1, "c", document=doc("image/webp",
                     [DocumentAttributeSticker()])),
             ("media", "sticker")),
            (raw_msg(1, "just text"), ("text", "text")),
            (raw_msg(1, "see link", media=SimpleNamespace(
                webpage=SimpleNamespace(url="https://example.invalid"))),
             ("text", "text")),
            (raw_msg(1, "", media=SimpleNamespace(webpage=SimpleNamespace(
                document=SimpleNamespace(size=123)))),
             ("media", "document")),
            (raw_msg(1, "", poll=SimpleNamespace()), ("media", "poll")),
            (raw_msg(1, "", action=SimpleNamespace()), ("media", "service")),
            (raw_msg(1, "", media=SimpleNamespace()), ("missing", "unknown")),
            (raw_msg(1, ""), ("missing", "unknown")),
        ]
        for msg, expected in cases:
            with self.subTest(expected=expected):
                self.assertEqual(self.kinds(msg), expected)

    def test_video_fields_extracted(self):
        src = message_to_source(10, video_raw())
        self.assertEqual(
            (src.file_name, src.size, src.duration, src.width, src.height,
             src.mime, src.grouped_id, src.content_id, src.caption),
            ("lec.mp4", 11, 60, 1280, 720, "video/mp4", 555, "",
             "Lecture"))  # doc id is per-upload, not content_id


class TestDcPort(AdapterTestCase):
    def test_force_dc_port_80_all_shapes(self):
        DcOption = namedtuple("DcOption", ["id", "ip_address", "port"])
        holder = SimpleNamespace(
            dc_options=[SimpleNamespace(port=443), {"port": 443},
                        DcOption(2, "1.2.3.4", 443)],
            session=SimpleNamespace(dc_options={4: SimpleNamespace(port=5222)}),
            _config=SimpleNamespace(dc_options=[SimpleNamespace(port=443)]))
        rewritten = force_dc_port_80(holder)
        self.assertGreaterEqual(rewritten, 5)
        self.assertEqual([o.port if not isinstance(o, dict) else o["port"]
                          for o in holder.dc_options], [80, 80, 80])
        self.assertEqual(holder.session.dc_options[4].port, 80)
        self.assertEqual(holder._config.dc_options[0].port, 80)

    def test_connect_and_send_reassert_port_80(self):
        transport = self.make()
        transport.connect()
        self.assertTrue(all(o.port == 80 for o in self.client.dc_options))
        # Simulate getConfig clobbering back to 443 before the send.
        for option in self.client.dc_options:
            option.port = 443
        self.client.source_msgs[100] = video_raw()
        msg = video_source()
        transport.send(20, msg, msg.caption_with_marker(True))
        self.assertTrue(all(o.port == 80 for o in self.client.dc_options))


class TestSend(AdapterTestCase):
    def test_send_ok_preserves_attrs_and_cleans_temp(self):
        transport = self.make()
        raw = video_raw()
        raw.thumb = "thumb-bytes"
        self.client.source_msgs[100] = raw
        msg = video_source()
        caption = msg.caption_with_marker(True)
        new_id = transport.send(20, msg, caption)
        self.assertGreater(new_id, 9000)
        (record,) = self.client.sent_files
        self.assertEqual(record["entity"], -100222)
        self.assertEqual(record["reply_to"], 20)
        self.assertEqual(record["caption"], caption)
        self.assertEqual(record["random_id"], msg.random_id)
        self.assertEqual(record["mime_type"], "video/mp4")
        self.assertEqual(record["file_name"], "lec.mp4")
        self.assertEqual(record["thumb"], "thumb-bytes")
        self.assertFalse(record["force_document"])
        self.assertEqual(record["existed"], [True])
        self.assertEqual(record["sizes"], [11])
        attrs = {a["type"]: a for a in record["attributes"]}
        self.assertEqual(attrs["video"]["duration"], 60)
        self.assertEqual((attrs["video"]["w"], attrs["video"]["h"]),
                         (1280, 720))
        self.assertTrue(attrs["video"]["supports_streaming"])
        self.assertEqual(attrs["filename"]["file_name"], "lec.mp4")
        self.assertFalse(os.path.exists(record["file"]))   # temp cleaned

    def test_text_send(self):
        transport = self.make()
        msg = SourceMessage(topic_root=10, old_msg_id=101, kind="text",
                            caption="hello class", media_kind="text")
        new_id = transport.send(20, msg, msg.caption_with_marker(True))
        self.assertGreater(new_id, 9000)
        (record,) = self.client.sent_messages
        self.assertEqual(record["reply_to"], 20)
        self.assertEqual(record["text"], "hello class")  # exact, no marker
        self.assertEqual(record["random_id"], msg.random_id)

    def test_floodwait_mapping(self):
        transport = self.make()
        self.client.source_msgs[100] = video_raw()
        self.client.send_behaviour = "flood"
        msg = video_source()
        with self.assertRaises(FloodWaitError) as ctx:
            transport.send(20, msg, msg.caption_with_marker(True))
        self.assertEqual(ctx.exception.seconds, 42)

    def test_ambiguous_timeout(self):
        transport = self.make(send_timeout=0.2)
        self.client.source_msgs[100] = video_raw()
        self.client.send_behaviour = "hang"
        msg = video_source()
        started = time.time()
        with self.assertRaises(AmbiguousSendError):
            transport.send(20, msg, msg.caption_with_marker(True))
        self.assertLess(time.time() - started, 3)

    def test_unknown_send_error_is_ambiguous_forbidden_is_definite(self):
        transport = self.make()
        self.client.source_msgs[100] = video_raw()
        msg = video_source()
        self.client.send_behaviour = "unknown"
        with self.assertRaises(AmbiguousSendError):
            transport.send(20, msg, "cap")
        self.client.send_behaviour = "forbidden"
        with self.assertRaises(DefiniteSendError) as ctx:
            transport.send(20, msg, "cap")
        self.assertIsInstance(ctx.exception.meta, dict)

    def test_file_reference_refresh_once(self):
        transport = self.make()
        self.client.source_msgs[100] = video_raw()
        self.client.download_errors = [FileReferenceExpiredError("expired")]
        msg = video_source()
        new_id = transport.send(20, msg, msg.caption_with_marker(True))
        self.assertGreater(new_id, 9000)
        self.assertEqual(len(self.client.downloads), 2)
        source_gets = [c for c in self.client.get_calls if c[0] == -100111]
        self.assertGreaterEqual(len(source_gets), 2)   # initial + refresh

    def test_transient_download_timeout_retries_then_sends(self):
        # Pilot rerun 51347130576: GetFile internal timeout, 0 retries.
        transport = self.make()
        transport.download_retry_delay = 0
        self.client.source_msgs[100] = video_raw()
        self.client.download_errors = [
            TimeoutError("Timeout while fetching data (GetFileRequest)"),
            ConnectionError("disconnected")]
        msg = video_source()
        new_id = transport.send(20, msg, msg.caption_with_marker(True))
        self.assertGreater(new_id, 9000)
        self.assertEqual(len(self.client.downloads), 3)

    def test_size_mismatch_is_definite_and_nothing_sent(self):
        transport = self.make()
        raw = video_raw()
        raw.download_size = 5
        self.client.source_msgs[100] = raw
        with self.assertRaises(DefiniteSendError) as ctx:
            transport.send(20, video_source(), "cap")
        self.assertIsInstance(ctx.exception.meta, dict)
        self.assertEqual(ctx.exception.meta["actual_size"], 5)
        self.assertEqual(self.client.sent_files, [])
        self.assertFalse(os.path.exists(self.client.downloads[0][1]))


class TestBotCopy(AdapterTestCase):
    def test_bot_copy_oversize_and_meta_dict(self):
        payloads = []

        def bot(payload):
            payloads.append(payload)
            return {"ok": True, "result": {"message_id": 777}}

        transport = self.make(bot_client=bot)
        msg = video_source(size=3_000_000_000)
        caption = msg.caption_with_marker(True)
        self.assertEqual(transport.bot_copy(20, msg, caption), 777)
        (payload,) = payloads
        self.assertEqual(payload["chat_id"], -100222)
        self.assertEqual(payload["from_chat_id"], -100111)
        self.assertEqual(payload["message_id"], 100)
        self.assertEqual(payload["message_thread_id"], 20)
        self.assertEqual(payload["caption"], caption)
        self.assertIsInstance(transport.last_bot_meta, dict)
        payload_built = build_payload(msg, transport.last_bot_meta, 777)
        self.assertEqual(payload_built["new_msg_id"], 777)
        self.assertEqual(payload_built["duration"], 60)

    def test_bot_definite_error_meta_always_dict(self):
        transport = self.make(bot_client=lambda p: {
            "ok": False, "error_code": 400,
            "description": "message to copy not found"})
        with self.assertRaises(DefiniteSendError) as ctx:
            transport.bot_copy(20, video_source(), "cap")
        self.assertIsInstance(ctx.exception.meta, dict)
        self.assertEqual(ctx.exception.meta["error_code"], 400)

    def test_bot_meta_none_from_client_is_wrapped(self):
        class Bot:
            def copy_message(self, **kwargs):
                raise DefiniteSendError("boom", meta=None)

        transport = self.make(bot_client=Bot())
        with self.assertRaises(DefiniteSendError) as ctx:
            transport.bot_copy(20, video_source(), "cap")
        self.assertIsInstance(ctx.exception.meta, dict)

    def test_bot_ambiguous_timeout_and_flood(self):
        def timeout_bot(payload):
            raise TimeoutError("read timed out")

        transport = self.make(bot_client=timeout_bot)
        with self.assertRaises(AmbiguousSendError):
            transport.bot_copy(20, video_source(), "cap")

        transport2 = self.make(bot_client=lambda p: {
            "ok": False, "error_code": 429, "description": "Too Many",
            "parameters": {"retry_after": 13}})
        with self.assertRaises(FloodWaitError) as ctx:
            transport2.bot_copy(20, video_source(), "cap")
        self.assertEqual(ctx.exception.seconds, 13)


class TestAlbum(AdapterTestCase):
    def album_msgs(self):
        msgs = []
        for i in range(3):
            self.client.source_msgs[100 + i] = video_raw(100 + i)
            msgs.append(video_source(old_msg_id=100 + i))
        return msgs

    def test_album_one_grouped_send(self):
        transport = self.make()
        msgs = self.album_msgs()
        ids = transport.send_album(
            20, msgs, [m.caption_with_marker(True) for m in msgs])
        self.assertEqual(len(ids), 3)
        self.assertEqual(len(self.client.sent_files), 1)
        self.assertIsInstance(self.client.sent_files[0]["file"], list)
        self.assertEqual(len(self.client.sent_files[0]["file"]), 3)

    def test_album_partial_returns_short_list_as_is(self):
        transport = self.make()
        msgs = self.album_msgs()
        self.client.album_return_ids = [9101]
        ids = transport.send_album(20, msgs, ["a", "b", "c"])
        self.assertEqual(ids, [9101])   # engine parks/adopts, never split


class TestAllowlistSearchDeleteTopics(AdapterTestCase):
    def test_allowlist_refusals(self):
        transport = self.make(bot_client=lambda p: {"ok": True, "result": {
            "message_id": 1}})
        msg = video_source()
        with self.assertRaises(DefiniteSendError):
            transport.send(21, msg, "cap")
        with self.assertRaises(DefiniteSendError):
            transport.bot_copy(21, msg, "cap")
        with self.assertRaises(DefiniteSendError):
            transport.send_placeholder(21, msg, "text")
        with self.assertRaises(DefiniteSendError):
            transport.send_album(21, [msg], ["cap"])
        with self.assertRaises(DefiniteSendError):
            transport.fetch_source_message(11, 100)
        self.assertEqual(self.client.sent_files, [])
        self.assertEqual(self.client.sent_messages, [])

    def seed_dest(self):
        msg = video_source()
        # Legacy marker-bearing copy (old code): search must still find it
        # so verify can adopt + clean it, never duplicate beside it.
        marked = raw_msg(500, msg.caption + "\n" + msg.marker, reply_top=20,
                         document=video_raw().document,
                         file=video_raw().file)
        other = raw_msg(501, "unrelated", reply_top=20)
        service = raw_msg(20, "", reply_top=20, action=SimpleNamespace())
        self.client.dest_msgs = [marked, other, service]
        return msg

    def test_list_dest_excludes_service_and_computes_fingerprint(self):
        transport = self.make()
        msg = self.seed_dest()
        dest = transport.list_dest(20)
        self.assertEqual([d.new_msg_id for d in dest], [500, 501])
        self.assertEqual(dest[0].fingerprint, msg.fingerprint)
        self.assertEqual(dest[0].author_id, 4242)
        self.assertEqual(dest[0].content_id, "")  # per-upload doc id ignored

    def test_search_dest_by_marker(self):
        transport = self.make()
        msg = self.seed_dest()
        hits = transport.search_dest(
            20, marker_prefix=msg.idempotency_key[:16])
        self.assertEqual([h.new_msg_id for h in hits], [500])
        hits = transport.search_dest(20, fingerprint=msg.fingerprint)
        self.assertEqual([h.new_msg_id for h in hits], [500])

    def test_search_dest_marker_falls_back_to_list(self):
        transport = self.make()
        msg = self.seed_dest()
        self.client.search_returns_empty = True   # indexing lag shape
        hits = transport.search_dest(
            20, marker_prefix=msg.idempotency_key[:16])
        self.assertEqual([h.new_msg_id for h in hits], [500])

    def test_placeholder_fingerprint_round_trip(self):
        transport = self.make()
        msg = video_source()
        text = f"[placeholder] video lec.mp4 {msg.marker}"
        new_id = transport.send_placeholder(20, msg, text)
        dest = transport.list_dest(20)
        self.assertEqual(len(dest), 1)
        self.assertEqual(dest[0].new_msg_id, new_id)
        self.assertEqual(dest[0].fingerprint,
                         "placeholder:" + msg.fingerprint)
        self.assertEqual(dest[0].marker_key_prefix,
                         msg.idempotency_key[:16])

    def test_edit_placeholder_replaces_media_same_id(self):
        transport = self.make()
        msg = video_source(grouped_id=None)
        self.client.source_msgs = {100: video_raw()}
        caption = msg.caption_with_marker(True)
        out = transport.edit_placeholder(20, 9001, msg, caption)
        self.assertEqual(out, 9001)
        self.assertEqual(len(self.client.edited_messages), 1)
        rec = self.client.edited_messages[0]
        self.assertEqual(rec["message"], 9001)
        self.assertEqual(rec["text"], caption)
        self.assertTrue(rec["existed"])
        self.assertTrue(rec["supports_streaming"])

    def test_edit_download_resumes_partial_after_flood(self):
        # Slot 64547: GetFile flood deleted partial + restarted
        # from byte 0 every retry. Resumable edit download must
        # keep .part and continue at exact offset.
        import os, tempfile
        transport = self.make()
        msg = video_source(grouped_id=None, size=3072)
        transport._raw_source = lambda m: object()
        offsets = []
        calls = {"n": 0}
        async def iter_dl(target, offset=0, chunk_size=None,
                          request_size=None):
            offsets.append(offset)
            calls["n"] += 1
            data = b"x" * 3072
            if calls["n"] == 1:
                yield data[offset:offset + 1024]
                raise FloodWaitErrorFake(14)
            yield data[offset:]
        self.client.iter_download = iter_dl
        with tempfile.TemporaryDirectory() as d:
            with self.assertRaises(FloodWaitError):
                transport._download_resumable_edit(msg, d)
            path = transport._download_resumable_edit(msg, d)
            self.assertEqual(os.path.getsize(path), 3072)
        self.assertEqual(offsets, [0, 1024])

    def test_edit_placeholder_error_mapping(self):
        transport = self.make()
        msg = video_source(grouped_id=None)
        self.client.source_msgs = {100: video_raw()}
        for behaviour, exc_type in (
                ("author", DefiniteSendError),
                ("expired", DefiniteSendError),
                ("flood", FloodWaitError),
                ("unknown", AmbiguousSendError)):
            self.client.edit_behaviour = behaviour
            with self.assertRaises(exc_type, msg=behaviour):
                transport.edit_placeholder(20, 9001, msg, "cap")

    def test_search_dest_flood_propagates_no_list_fallback(self):
        # Raw Telethon flood class != our FloodWaitError: the old
        # except swallowed it and issued list_dest(limit=200) into
        # the same flood. Flood must propagate, one call total.
        transport = self.make()
        msg = self.seed_dest()
        calls = []
        orig = self.client.iter_messages
        async def flooding(entity, reply_to=None, search=None):
            calls.append(search)
            if search is not None:
                raise FloodWaitErrorFake(9)
            async for m in orig(entity, reply_to=reply_to):
                yield m
        self.client.iter_messages = flooding
        with self.assertRaises(FloodWaitError) as ctx:
            transport.search_dest(
                20, marker_prefix=msg.idempotency_key[:16])
        self.assertEqual(ctx.exception.seconds, 9)
        self.assertEqual(len(calls), 1)   # no 200-message fallback
        self.assertIsNotNone(calls[0])

    def test_edit_flood_retry_reuses_download_no_research(self):
        # Shards 2/3 shape: edit commit floods. Retry must be the
        # edit_message commit only -- no re-download, no search,
        # no list, same prepared file, same dummy id.
        transport = self.make()
        msg = video_source(grouped_id=None)
        self.client.source_msgs = {100: video_raw()}
        self.client.edit_behaviour = "flood"
        with self.assertRaises(FloodWaitError):
            transport.edit_placeholder(20, 9001, msg, "cap")
        self.client.edit_behaviour = "ok"
        self.assertEqual(
            transport.edit_placeholder(20, 9001, msg, "cap"), 9001)
        self.assertEqual(len(self.client.downloads), 1)
        self.assertEqual(len(self.client.edited_messages), 2)
        first, second = self.client.edited_messages
        self.assertEqual(first["file"], second["file"])
        self.assertTrue(second["existed"])
        self.assertEqual(
            [r["message"] for r in self.client.edited_messages],
            [9001, 9001])
        # Success dropped the prepared cache/temp file.
        self.assertIsNone(transport._edit_prepared)
        self.assertFalse(os.path.exists(second["file"]))

    def test_edit_flood_retry_reuses_uploaded_handle(self):
        # Flood after parallel upload: retry reuses the uploaded
        # handle; upload parts are not re-sent.
        transport = self.make()
        msg = video_source(grouped_id=None)
        self.client.source_msgs = {100: video_raw()}
        handle = object()
        uploads = []
        transport._parallel_upload_or_none = (
            lambda m, path: uploads.append(path) or handle)
        self.client.edit_behaviour = "flood"
        with self.assertRaises(FloodWaitError):
            transport.edit_placeholder(20, 9001, msg, "cap")
        self.client.edit_behaviour = "ok"
        transport.edit_placeholder(20, 9001, msg, "cap")
        self.assertEqual(len(uploads), 1)
        self.assertEqual(len(self.client.downloads), 1)
        self.assertTrue(all(
            r["file"] is handle
            for r in self.client.edited_messages))

    def test_upload_flood_retry_keeps_download(self):
        # Flood during parallel upload: retry uploads again from
        # the cached local file, never re-downloads.
        transport = self.make()
        msg = video_source(grouped_id=None)
        self.client.source_msgs = {100: video_raw()}
        attempts = []
        def upload(m, path):
            attempts.append(path)
            if len(attempts) == 1:
                raise FloodWaitError(5)
            return object()
        transport._parallel_upload_or_none = upload
        with self.assertRaises(FloodWaitError):
            transport.edit_placeholder(20, 9001, msg, "cap")
        transport.edit_placeholder(20, 9001, msg, "cap")
        self.assertEqual(len(attempts), 2)
        self.assertEqual(attempts[0], attempts[1])
        self.assertEqual(len(self.client.downloads), 1)
        self.assertEqual(len(self.client.edited_messages), 1)

    def test_edit_definite_drops_prepared_cache(self):
        transport = self.make()
        msg = video_source(grouped_id=None)
        self.client.source_msgs = {100: video_raw()}
        self.client.edit_behaviour = "author"
        with self.assertRaises(DefiniteSendError):
            transport.edit_placeholder(20, 9001, msg, "cap")
        self.assertIsNone(transport._edit_prepared)
        self.client.edit_behaviour = "ok"
        transport.edit_placeholder(20, 9001, msg, "cap")
        self.assertEqual(len(self.client.downloads), 2)

    def test_delete_verify_confirmed_gone_only(self):
        transport = self.make()
        self.client.dest_msgs = [raw_msg(i, "x", reply_top=20)
                                 for i in (1, 2, 3)]
        self.client.delete_set = {1, 3}
        result = transport.delete_messages(20, [1, 2, 3])
        self.assertEqual(result, {"confirmed_gone": [1, 3]})

    def test_topics_find_create_random_id(self):
        transport = self.make(renamed={"Old Name": "New Name"})
        self.client.topics = [
            SimpleNamespace(id=20, title="New Name", closed=True,
                            random_id=None),
            SimpleNamespace(id=21, title="Other", closed=False,
                            random_id=12345)]
        self.assertEqual(transport.find_topics("Old Name"), [20])
        self.assertEqual(transport.find_topic_by_random_id(12345), 21)
        self.assertIsNone(transport.find_topic_by_random_id(99999))
        created = transport.create_topic("Fresh", 777)
        self.assertEqual(self.client.created_topics,
                         [(-100222, "Fresh", 777)])
        self.assertEqual(transport.find_topic_by_random_id(777), created)
        # Same random_id again: echo, no second create.
        self.assertEqual(transport.create_topic("Fresh", 777), created)
        self.assertEqual(len(self.client.created_topics), 1)

    def test_get_message_wrong_topic_visible(self):
        transport = self.make()
        self.client.dest_msgs = [raw_msg(600, "landed general", reply_top=1)]
        dest = transport.get_message(600)
        self.assertEqual(dest.dest_topic_id, 1)
        self.assertIsNone(transport.get_message(601))


class TestFetch(AdapterTestCase):
    def test_fetch_source_message_and_batch(self):
        transport = self.make()
        self.client.source_msgs[100] = video_raw(100)
        self.client.source_msgs[101] = raw_msg(101, "notes", reply_top=10)
        src = transport.fetch_source_message(10, 100)
        self.assertEqual((src.old_msg_id, src.media_kind), (100, "video"))
        batch = transport.fetch_source_messages(10, [101, 100, 999])
        self.assertEqual([m.old_msg_id for m in batch], [101, 100])
        self.assertIsNone(transport.fetch_source_message(10, 999))

    def test_fetch_wrong_topic_refused(self):
        transport = self.make()
        self.client.source_msgs[100] = video_raw(100, reply_top=99)
        self.assertIsNone(transport.fetch_source_message(10, 100))

    def test_source_topic_closed_hook(self):
        transport = self.make()
        self.client.topic_closed_map = {10: True}
        self.assertTrue(transport.source_topic_closed(10))
        self.assertFalse(transport.source_topic_closed(11))  # unmapped
        self.client.topic_closed_map = {10: False}
        self.assertFalse(transport.source_topic_closed(10))


if __name__ == "__main__":
    unittest.main()
