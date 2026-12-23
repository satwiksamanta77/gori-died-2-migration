"""Fake tests for parallel-transfer + raw-send adapter integration.

No telethon, no network: a fake transferrer and fake client prove
fallback / flood / order / commit semantics; a stubbed telethon
module proves the raw SendMediaRequest shape (deterministic
random_id, topic reply_to) and from_env flag parsing.
"""
import asyncio
import os
import sys
import types as pytypes
import unittest
from types import SimpleNamespace
from unittest import mock

sys.path.insert(0, os.path.join(os.path.dirname(__file__), "..", "src"))

from gori_fixed.models import (AmbiguousSendError, DefiniteSendError,
                               FloodWaitError, SourceMessage)
from gori_deploy.telethon_adapter import TelethonTransport

MB = 1024 * 1024


class FloodWaitFake(Exception):
    def __init__(self, seconds):
        super().__init__(f"flood wait {seconds}")
        self.seconds = seconds


FloodWaitFake.__name__ = "FloodWaitError"


class FileReferenceExpiredError(Exception):
    pass


def source(old_id=100, size=20 * MB, **over):
    fields = dict(topic_root=10, old_msg_id=old_id, kind="media",
                  file_name="lec.mp4", size=size, duration=60,
                  caption="Lecture", width=1280, height=720,
                  mime="video/mp4", media_kind="video",
                  content_id="987654")
    fields.update(over)
    return SourceMessage(**fields)


def raw_source_msg(old_id=100, size=20 * MB):
    doc = SimpleNamespace(id=987654, size=size, mime_type="video/mp4",
                          attributes=[], thumbs=[])
    return SimpleNamespace(
        id=old_id, message="Lecture", media=SimpleNamespace(document=doc),
        document=doc, photo=None, poll=None, action=None,
        file=SimpleNamespace(name="lec.mp4", size=size,
                             mime_type="video/mp4", duration=60,
                             width=1280, height=720),
        grouped_id=None, sender_id=4242, thumb=None,
        reply_to=SimpleNamespace(reply_to_top_id=10))


class FakeClient:
    def __init__(self):
        self.source_msgs = {}
        self.sent_files = []
        self.downloads = []
        self.next_id = 9000
        self.send_behaviour = "ok"
        self.dc_options = [SimpleNamespace(port=443)]

    async def connect(self):
        return True

    async def is_user_authorized(self):
        return True

    async def get_messages(self, entity, ids=None):
        if isinstance(ids, (list, tuple)):
            return [self.source_msgs.get(i) for i in ids]
        return self.source_msgs.get(ids)

    async def download_media(self, message, file=None, thumb=None):
        self.downloads.append(message.id)
        size = message.file.size if message.file else 0
        with open(file, "wb") as fh:
            fh.truncate(size)
        return file

    async def send_file(self, entity, file, caption=None, reply_to=None,
                        attributes=None, thumb=None, random_id=None,
                        force_document=None, mime_type=None,
                        file_name=None):
        self.sent_files.append({
            "entity": entity, "file": file, "caption": caption,
            "reply_to": reply_to, "attributes": attributes,
            "random_id": random_id, "force_document": force_document,
            "mime_type": mime_type, "file_name": file_name})
        if self.send_behaviour == "unknown":
            raise RuntimeError("socket exploded mid-send")
        if self.send_behaviour == "flood":
            raise FloodWaitFake(42)
        files = file if isinstance(file, list) else [file]
        out = []
        for _ in files:
            self.next_id += 1
            out.append(SimpleNamespace(id=self.next_id))
        return out if isinstance(file, list) else out[0]


class FakeTransferrer:
    """download writes a sparse file of the right size; upload returns
    a handle object. Errors are queued per phase."""

    def __init__(self):
        self.download_calls = []
        self.upload_calls = []
        self.download_errors = []
        self.upload_errors = []
        self.closed = False

    async def download(self, raw, size, path):
        self.download_calls.append((raw.id, size))
        if self.download_errors:
            raise self.download_errors.pop(0)
        with open(path, "wb") as fh:
            fh.truncate(size)
        return size

    async def upload(self, path, size, file_name):
        self.upload_calls.append((size, file_name))
        if self.upload_errors:
            raise self.upload_errors.pop(0)
        return SimpleNamespace(kind="handle", name=file_name, size=size)

    async def close(self):
        self.closed = True


def make_transport(client=None, transferrer=None, **over):
    client = client or FakeClient()
    kwargs = dict(client=client, source_chat_id=-100111,
                  dest_chat_id=-100222, allowed_topics={10: 20},
                  parallel_transferrer=transferrer,
                  parallel_min_bytes=8 * MB)
    kwargs.update(over)
    transport = TelethonTransport(**kwargs)
    transport.download_retry_delay = 0
    return transport


class ParallelSendTests(unittest.TestCase):
    def setUp(self):
        self.client = FakeClient()
        self.client.source_msgs[100] = raw_source_msg()
        self.transferrer = FakeTransferrer()
        self.transport = make_transport(self.client, self.transferrer)

    def tearDown(self):
        self.transport.close()

    def test_parallel_down_up_handle_commit(self):
        msg = source()
        new_id = self.transport.send(20, msg, "Lecture [gori:v1:x]")
        self.assertEqual(new_id, 9001)
        self.assertEqual(self.transferrer.download_calls,
                         [(100, 20 * MB)])
        self.assertEqual(self.client.downloads, [])   # no sequential dl
        self.assertEqual(self.transferrer.upload_calls,
                         [(20 * MB, "lec.mp4")])
        sent = self.client.sent_files[0]
        self.assertEqual(sent["file"].kind, "handle")
        self.assertEqual(sent["caption"], "Lecture [gori:v1:x]")
        self.assertEqual(sent["reply_to"], 20)
        self.assertEqual(sent["random_id"], msg.random_id)
        self.assertEqual(sent["mime_type"], "video/mp4")
        self.assertEqual(sent["file_name"], "lec.mp4")

    def test_small_file_stays_sequential(self):
        self.client.source_msgs[100] = raw_source_msg(size=1000)
        self.transport.send(20, source(size=1000), "cap")
        self.assertEqual(self.transferrer.download_calls, [])
        self.assertEqual(self.transferrer.upload_calls, [])
        self.assertEqual(self.client.downloads, [100])
        self.assertIsInstance(self.client.sent_files[0]["file"], str)

    def test_parallel_download_failure_falls_back(self):
        self.transferrer.download_errors = [RuntimeError("dc dead")]
        self.transport.send(20, source(), "cap")
        self.assertEqual(self.client.downloads, [100])  # sequential dl
        self.assertEqual(len(self.client.sent_files), 1)
        self.assertEqual(self.transport._parallel_failures.get("upload"), 0)

    def test_parallel_upload_failure_falls_back_to_path(self):
        self.transferrer.upload_errors = [RuntimeError("parts dead")]
        self.transport.send(20, source(), "cap")
        sent = self.client.sent_files[0]
        self.assertIsInstance(sent["file"], str)  # path, re-uploaded
        self.assertEqual(self.transport._parallel_failures.get("upload"), 1)

    def test_parallel_flood_never_falls_back(self):
        self.transferrer.download_errors = [FloodWaitFake(30)]
        with self.assertRaises(FloodWaitError) as ctx:
            self.transport.send(20, source(), "cap")
        self.assertEqual(ctx.exception.seconds, 30)
        self.assertEqual(self.client.downloads, [])
        self.assertEqual(self.client.sent_files, [])

        self.transferrer.upload_errors = [FloodWaitFake(45)]
        with self.assertRaises(FloodWaitError):
            self.transport.send(20, source(), "cap")
        self.assertEqual(self.client.sent_files, [])  # no fallback send

    def test_file_ref_expiry_refreshes_and_retries_parallel(self):
        self.transferrer.download_errors = [FileReferenceExpiredError()]
        self.transport.send(20, source(), "cap")
        self.assertEqual(len(self.transferrer.download_calls), 2)
        self.assertEqual(self.client.downloads, [])

    def test_commit_ambiguous_no_fallback_resend(self):
        self.client.send_behaviour = "unknown"
        with self.assertRaises(AmbiguousSendError):
            self.transport.send(20, source(), "cap")
        self.assertEqual(len(self.client.sent_files), 1)  # exactly once

    def test_circuit_breaker_disables_parallel(self):
        self.transferrer.upload_errors = [RuntimeError("x")] * 3
        for _ in range(3):
            self.transport.send(20, source(), "cap")
        self.assertTrue(self.transport._parallel_disabled)
        calls = len(self.transferrer.download_calls)
        self.transport.send(20, source(), "cap")
        # 4th file: fully sequential, parallel not even attempted.
        self.assertEqual(len(self.transferrer.download_calls), calls)
        self.assertEqual(self.client.downloads[-1], 100)

    def test_album_parallel_handles_order_preserved(self):
        msgs = []
        for i, old_id in enumerate((100, 101, 102)):
            self.client.source_msgs[old_id] = raw_source_msg(old_id)
            msgs.append(source(old_id=old_id))
        ids = self.transport.send_album(20, msgs, ["a", "b", "c"])
        self.assertEqual(ids, [9001, 9002, 9003])
        sent = self.client.sent_files[0]
        self.assertEqual([f.kind for f in sent["file"]],
                         ["handle"] * 3)
        self.assertEqual(sent["caption"], ["a", "b", "c"])
        self.assertEqual(sent["reply_to"], 20)
        self.assertEqual([c[0] for c in
                          self.transferrer.download_calls],
                         [100, 101, 102])

    def test_album_sequential_concurrent_downloads_order(self):
        transport = make_transport(self.client, None)
        msgs = []
        for old_id in (100, 101, 102):
            self.client.source_msgs[old_id] = raw_source_msg(
                old_id, size=1000)
            msgs.append(source(old_id=old_id, size=1000))
        try:
            ids = transport.send_album(20, msgs, ["a", "b", "c"])
        finally:
            transport.close()
        self.assertEqual(ids, [9001, 9002, 9003])
        sent = self.client.sent_files[0]
        self.assertEqual([os.path.basename(os.path.dirname(f))
                          for f in sent["file"]], ["0", "1", "2"])


# ------------------------------------------------------------- raw send
def stub_telethon():
    """Minimal telethon stub recording raw request construction."""
    telethon = pytypes.ModuleType("telethon")
    tl = pytypes.ModuleType("telethon.tl")
    types_mod = pytypes.ModuleType("telethon.tl.types")
    functions_mod = pytypes.ModuleType("telethon.tl.functions")
    messages_mod = pytypes.ModuleType("telethon.tl.functions.messages")
    utils_mod = pytypes.ModuleType("telethon.utils")
    sessions_mod = pytypes.ModuleType("telethon.sessions")

    class DocumentAttributeFilename:
        def __init__(self, file_name):
            self.file_name = file_name

    class DocumentAttributeVideo:
        def __init__(self, duration, w, h, supports_streaming=True):
            self.duration, self.w, self.h = duration, w, h
            self.supports_streaming = supports_streaming

    class DocumentAttributeAudio:
        def __init__(self, duration, voice=False, title=None,
                     performer=None):
            self.duration, self.voice = duration, voice

    class DocumentAttributeImageSize:
        def __init__(self, w, h):
            self.w, self.h = w, h

    class InputReplyToMessage:
        def __init__(self, reply_to_msg_id):
            self.reply_to_msg_id = reply_to_msg_id

    class InputMediaUploadedPhoto:
        def __init__(self, file, ttl_seconds=None):
            self.file = file

    class InputMediaUploadedDocument:
        def __init__(self, file, mime_type, attributes, thumb=None,
                     force_file=None, ttl_seconds=None,
                     nosound_video=None):
            self.file, self.mime_type = file, mime_type
            self.attributes, self.thumb = attributes, thumb
            self.force_file, self.nosound_video = force_file, nosound_video

    class SendMediaRequest:
        def __init__(self, peer, media, message=None, reply_to=None,
                     random_id=None, **kw):
            self.peer, self.media, self.message = peer, media, message
            self.reply_to, self.random_id = reply_to, random_id

    for name, cls in list(locals().items()):
        if name[0].isupper():
            setattr(types_mod, name, cls)
    messages_mod.SendMediaRequest = SendMediaRequest
    functions_mod.messages = messages_mod
    tl.types, tl.functions = types_mod, functions_mod
    utils_mod.is_image = lambda f: str(
        getattr(f, "name", f)).lower().endswith((".jpg", ".png"))
    utils_mod.get_attributes = lambda f, attributes=None, mime_type=None, \
        force_document=False, thumb=None: (attributes, mime_type or
                                           "application/octet-stream")
    telethon.tl, telethon.utils = tl, utils_mod
    telethon.sessions = sessions_mod

    class StringSession:
        def __init__(self, value):
            self.value = value

    class TelegramClient:
        def __init__(self, session, api_id, api_hash, **kw):
            self.session, self.kwargs = session, kw
            self.dc_options = [SimpleNamespace(port=443)]

    sessions_mod.StringSession = StringSession
    telethon.TelegramClient = TelegramClient
    return {
        "telethon": telethon, "telethon.tl": tl,
        "telethon.tl.types": types_mod,
        "telethon.tl.functions": functions_mod,
        "telethon.tl.functions.messages": messages_mod,
        "telethon.utils": utils_mod,
        "telethon.sessions": sessions_mod,
    }


class RawClient(FakeClient):
    def __init__(self):
        super().__init__()
        self.requests = []
        self.dispatch_behaviour = "ok"
        self.prepare_error = None

    async def get_input_entity(self, chat_id):
        if self.prepare_error:
            raise self.prepare_error
        return ("peer", chat_id)

    async def upload_file(self, path, file_name=None):
        return SimpleNamespace(kind="handle", name=file_name or path)

    async def __call__(self, request):
        self.requests.append(request)
        if self.dispatch_behaviour == "unknown":
            raise RuntimeError("socket exploded mid-send")
        if self.dispatch_behaviour == "flood":
            raise FloodWaitFake(9)
        return SimpleNamespace(id=7777)

    def _get_response_message(self, request, result, entity):
        return result


class RawSendTests(unittest.TestCase):
    def setUp(self):
        self.client = RawClient()
        self.client.source_msgs[100] = raw_source_msg()
        self.transferrer = FakeTransferrer()
        self.transport = make_transport(self.client, self.transferrer,
                                        raw_send=True)

    def tearDown(self):
        self.transport.close()

    def test_raw_commit_carries_random_id_and_topic(self):
        msg = source()
        with mock.patch.dict(sys.modules, stub_telethon()):
            new_id = self.transport.send(20, msg, "Lecture [gori:v1:x]")
        self.assertEqual(new_id, 7777)
        self.assertEqual(self.client.sent_files, [])  # no send_file
        request = self.client.requests[0]
        self.assertEqual(request.random_id, msg.random_id)
        self.assertEqual(request.reply_to.reply_to_msg_id, 20)
        self.assertEqual(request.message, "Lecture [gori:v1:x]")
        self.assertEqual(request.peer, ("peer", -100222))
        self.assertEqual(request.media.mime_type, "video/mp4")
        self.assertEqual(request.media.file.kind, "handle")
        self.assertTrue(request.media.nosound_video)

    def test_raw_prepare_failure_falls_back_precommit(self):
        self.client.prepare_error = RuntimeError("entity resolve dead")
        with mock.patch.dict(sys.modules, stub_telethon()):
            new_id = self.transport.send(20, source(), "cap")
        self.assertEqual(new_id, 9001)               # via send_file
        self.assertEqual(len(self.client.sent_files), 1)
        self.assertEqual(self.client.requests, [])   # nothing dispatched

    def test_raw_dispatch_unknown_ambiguous_no_fallback(self):
        self.client.dispatch_behaviour = "unknown"
        with mock.patch.dict(sys.modules, stub_telethon()):
            with self.assertRaises(AmbiguousSendError):
                self.transport.send(20, source(), "cap")
        self.assertEqual(len(self.client.requests), 1)
        self.assertEqual(self.client.sent_files, [])  # never resent

    def test_raw_dispatch_flood_propagates(self):
        self.client.dispatch_behaviour = "flood"
        with mock.patch.dict(sys.modules, stub_telethon()):
            with self.assertRaises(FloodWaitError):
                self.transport.send(20, source(), "cap")
        self.assertEqual(self.client.sent_files, [])


class FromEnvFlagTests(unittest.TestCase):
    ENV = {"TELEGRAM_SESSION": "s", "TELEGRAM_API_ID": "1",
           "TELEGRAM_API_HASH": "h", "BOT_TOKEN": "b",
           "OLD_CHAT_ID": "-100111", "NEW_CHAT_ID": "-100222"}

    def build(self, extra):
        env = {**self.ENV, **extra}
        with mock.patch.dict(sys.modules, stub_telethon()):
            return TelethonTransport.from_env(environ=env)

    def test_defaults_off(self):
        transport = self.build({})
        self.assertEqual(transport.parallel_connections, 0)
        self.assertFalse(transport.raw_send)

    def test_flags_parsed(self):
        transport = self.build({"GORI_PARALLEL_CONNECTIONS": "4",
                                "GORI_PARALLEL_MIN_MB": "16",
                                "GORI_RAW_SEND": "1"})
        self.assertEqual(transport.parallel_connections, 4)
        self.assertEqual(transport.parallel_min_bytes, 16 * MB)
        self.assertTrue(transport.raw_send)

    def test_invalid_flags_refuse_naming_var(self):
        for extra in ({"GORI_PARALLEL_CONNECTIONS": "99"},
                      {"GORI_PARALLEL_CONNECTIONS": "fast"},
                      {"GORI_PARALLEL_MIN_MB": "-1"}):
            with self.assertRaises(ValueError) as ctx:
                self.build(extra)
            self.assertIn("GORI_PARALLEL", str(ctx.exception))


if __name__ == "__main__":
    unittest.main()
