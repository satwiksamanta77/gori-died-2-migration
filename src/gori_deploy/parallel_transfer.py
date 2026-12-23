"""FastTelethon-style parallel chunk transfer for the Gori copy adapter.

Why: Telethon's download_media/send_file move ONE part at a time on ONE
MTProto connection, with part size 128KB (<=100MB) / 256KB (<=750MB)
(telethon.utils.get_appropriated_part_size). At ~250ms effective
per-part latency that caps a leg near 1MB/s regardless of bandwidth --
the observed wave rate (~3 files/13min at ~133MB avg = ~0.5MB/s
combined down+up) matches that model exactly.

Chunk sizes differ by direction (verified 2026-12-23 against
core.telegram.org/api/files): UPLOAD parts are capped at 512KiB
(``524288 % part_size == 0``; FILE_PART_TOO_BIG above 512KB), while
DOWNLOAD ``upload.getFile`` with ``precise=True`` allows
``limit <= 1048576`` (offset/limit divisible by 1KB; without precise,
offset/limit divisible by 4KB and 1MiB divisible by limit -- an
aligned 1MiB chunk satisfies both). Telethon's high-level
download_media caps chunks at 512KiB client-side
(telethon/client/downloads.py MAX_CHUNK_SIZE); the raw
GetFileRequest used here does not. Pyrogram likewise documents a
1MiB download chunk maximum. So: download 1MiB precise chunks,
upload 512KiB Save(Big)FilePart parts, over N parallel MTProtoSender
connections to the file's DC (download) / home DC (upload), the
same approach as FastTelethon / mautrix-telegram's
parallel_file_transfer. If a DC still rejects limit=1MiB
(LIMIT_INVALID), download retries once at 512KiB parallel chunks
before the adapter's sequential fallback. It is deliberately
PRE-COMMIT ONLY:

  * download_parts writes a local file; nothing is sent.
  * upload_parts uploads Save(Big)FilePart parts and returns an
    InputFile(Big) handle; no message exists until the caller commits
    through the existing send_file path (or the raw SendMedia path).
    Abandoned parts/handles expire server-side; a failed parallel
    upload can therefore fall back to sequential send_file(path)
    without any duplicate risk.
  * FloodWait and file-reference expiry propagate to the caller
    (engine sleep / refresh-retry); they never trigger a fallback
    hammer. CDN redirects and DC migration abort to the sequential
    path, which already handles them via Telethon's borrowed sender.

Telethon is imported lazily in the glue functions only; the part
engine and pool take injected callables so tests run with fakes and
no telethon installed. One transfer runs at a time per transferrer
(asyncio.Lock): parallelism is within a file's parts, never across
files, so dest order / head-of-line semantics are untouched.
"""
from __future__ import annotations

import asyncio
import copy
import hashlib
import inspect
import math
import os

__all__ = ["ParallelTransferError", "CdnRedirectError", "PART_SIZE",
           "DOWNLOAD_PART_SIZE", "UPLOAD_PART_SIZE",
           "BIG_FILE_THRESHOLD", "plan_parts", "connection_count_for",
           "download_parts", "upload_parts", "SenderPool",
           "ParallelTransferrer"]

UPLOAD_PART_SIZE = 512 * 1024   # Save(Big)FilePart cap (official)
DOWNLOAD_PART_SIZE = 1024 * 1024  # getFile precise limit cap (official)
PART_SIZE = UPLOAD_PART_SIZE     # back-compat alias (upload part size)
BIG_FILE_THRESHOLD = 10 * 1024 * 1024     # >10MB => SaveBigFilePart
MAX_CONNECTIONS = 8


class ParallelTransferError(Exception):
    """Parallel transfer failed BEFORE any commit. Safe for the caller
    to fall back to the sequential path; nothing was sent."""


class CdnRedirectError(ParallelTransferError):
    """Server redirected the download to a CDN DC. Sequential
    download_media handles CDN (encryption keys, reupload); the
    parallel path refuses rather than reimplementing it."""


def plan_parts(size, part_size=PART_SIZE):
    """[(index, offset, length)] covering exactly ``size`` bytes.
    All parts are part_size except the last (MTProto requirement)."""
    size, part_size = int(size), int(part_size)
    if size <= 0 or part_size <= 0:
        raise ValueError("size and part_size must be positive")
    parts = []
    offset = 0
    while offset < size:
        length = min(part_size, size - offset)
        parts.append((len(parts), offset, length))
        offset += length
    return parts


def connection_count_for(size, max_connections, min_bytes,
                         part_size=PART_SIZE):
    """0 = do not parallelize (too small / disabled). Otherwise scale
    with size (FastTelethon shape, full count at 32MB here because our
    max is 4-8 connections, not upstream's 20), clamped to
    [1, MAX_CONNECTIONS] and never more connections than parts."""
    max_connections = max(0, min(int(max_connections), MAX_CONNECTIONS))
    if not max_connections or int(size) < int(min_bytes) or int(size) <= 0:
        return 0
    scaled = math.ceil((int(size) / (32 * 1024 * 1024)) * max_connections)
    part_count = math.ceil(int(size) / int(part_size))
    return max(1, min(max_connections, scaled, part_count))


def _is_flood(exc):
    return "flood" in type(exc).__name__.lower()


def _is_file_ref(exc):
    text = (type(exc).__name__ + " " + str(exc)).lower().replace("_", "")
    return "filereference" in text


def _is_transient(exc):
    if isinstance(exc, (TimeoutError, ConnectionError, OSError)):
        return True
    text = (type(exc).__name__ + " " + str(exc)).lower()
    return any(h in text for h in (
        "timeout", "timed out", "internal issues", "connection",
        "disconnected", "temporarily", "unsuccessful", "request was"))


def _is_limit_invalid(exc):
    text = (type(exc).__name__ + " " + str(exc)).lower().replace("_", "")
    return "limitinvalid" in text or "limit invalid" in str(exc).lower()


async def download_parts(fetch, size, path, connections,
                         part_size=DOWNLOAD_PART_SIZE):
    """Fetch all parts concurrently, pwrite each at its offset.

    ``fetch(worker_id, index, offset, length) -> bytes`` must return
    exactly ``length`` bytes. Any worker failure cancels the rest,
    removes the partial file (a preallocated sparse file must never
    pass a later size check) and propagates the original exception.
    Returns total bytes written == size."""
    parts = plan_parts(size, part_size)
    workers = max(1, min(int(connections), len(parts)))
    fd = os.open(path, os.O_WRONLY | os.O_CREAT | os.O_TRUNC, 0o600)
    try:
        os.ftruncate(fd, int(size))
        iterator = iter(parts)
        written = 0

        async def _worker(worker_id):
            nonlocal written
            for index, offset, length in iterator:
                data = await fetch(worker_id, index, offset, length)
                if data is None or len(data) != length:
                    raise ParallelTransferError(
                        f"download part {index}: got "
                        f"{0 if data is None else len(data)} bytes, "
                        f"want {length}")
                view = memoryview(data)
                done = 0
                while done < length:
                    done += os.pwrite(fd, view[done:], offset + done)
                written += length

        tasks = [asyncio.ensure_future(_worker(w)) for w in range(workers)]
        try:
            await asyncio.gather(*tasks)
        except BaseException:
            for task in tasks:
                task.cancel()
            await asyncio.gather(*tasks, return_exceptions=True)
            raise
        if written != int(size):
            raise ParallelTransferError(
                f"download wrote {written} bytes, want {size}")
        os.fsync(fd)
        return written
    except BaseException:
        try:
            os.close(fd)
        finally:
            fd = None
            try:
                os.remove(path)
            except OSError:
                pass
        raise
    finally:
        if fd is not None:
            os.close(fd)


async def upload_parts(send, size, path, connections,
                       part_size=UPLOAD_PART_SIZE):
    """Read parts from ``path`` (pread) and send concurrently.

    ``send(worker_id, index, data)`` returns truthy/None on success,
    False on a definite part failure. Retrying a part with the same
    file_id/index/data is idempotent server-side, so transient
    retries live in the caller's send wrapper. Returns part_count."""
    parts = plan_parts(size, part_size)
    workers = max(1, min(int(connections), len(parts)))
    fd = os.open(path, os.O_RDONLY)
    try:
        if os.fstat(fd).st_size != int(size):
            raise ParallelTransferError(
                f"upload source size changed: {os.fstat(fd).st_size} "
                f"!= {size}; refusing to upload a shifting file")
        iterator = iter(parts)

        async def _worker(worker_id):
            for index, offset, length in iterator:
                data = os.pread(fd, length, offset)
                if len(data) != length:
                    raise ParallelTransferError(
                        f"upload part {index}: read {len(data)} bytes, "
                        f"want {length}")
                result = await send(worker_id, index, data)
                if result is False:
                    raise ParallelTransferError(
                        f"upload part {index} rejected by server")

        tasks = [asyncio.ensure_future(_worker(w)) for w in range(workers)]
        try:
            await asyncio.gather(*tasks)
        except BaseException:
            for task in tasks:
                task.cancel()
            await asyncio.gather(*tasks, return_exceptions=True)
            raise
        return len(parts)
    finally:
        os.close(fd)


class SenderPool:
    """Reusable MTProtoSender pool keyed by DC id.

    Creating a sender costs a TCP+MTProto handshake plus, cross-DC, an
    export/import authorization round trip; pooling across files in a
    wave avoids paying that per file and avoids export-auth flood.
    All methods run on the adapter's single event-loop thread.
    ``sender_factory(client, dc_id, dc_port)`` is injectable for tests;
    the default builds a real Telethon sender."""

    def __init__(self, client, dc_port=80, max_senders=MAX_CONNECTIONS,
                 sender_factory=None):
        self.client = client
        self.dc_port = int(dc_port)
        self.max_senders = max(1, min(int(max_senders), MAX_CONNECTIONS))
        self._factory = sender_factory or _create_telethon_sender
        self._idle = {}          # dc_id -> [sender, ...]
        self._lock = asyncio.Lock()

    async def acquire(self, dc_id, count):
        """Borrow ``count`` senders for dc_id, creating as needed.
        Serialized by the transferrer lock, so no partial-acquire
        deadlock between competing transfers."""
        count = max(1, min(int(count), self.max_senders))
        async with self._lock:
            idle = self._idle.setdefault(dc_id, [])
            senders = []
            try:
                while len(senders) < count:
                    if idle:
                        senders.append(idle.pop())
                    else:
                        senders.append(await self._factory(
                            self.client, dc_id, self.dc_port))
            except BaseException:
                for sender in senders:
                    idle.append(sender)
                raise
            return senders

    def release(self, dc_id, senders, broken=()):
        """Return senders to the pool; ``broken`` ones are disconnected
        and dropped instead of poisoning the next file."""
        broken_ids = {id(s) for s in broken}
        idle = self._idle.setdefault(dc_id, [])
        for sender in senders:
            if id(sender) in broken_ids:
                disconnect = getattr(sender, "disconnect", None)
                if callable(disconnect):
                    try:
                        result = disconnect()
                        if asyncio.iscoroutine(result):
                            asyncio.ensure_future(_swallow(result))
                    except Exception:
                        pass
            elif len(idle) < self.max_senders:
                idle.append(sender)

    async def close(self):
        idle, self._idle = self._idle, {}
        for senders in idle.values():
            for sender in senders:
                disconnect = getattr(sender, "disconnect", None)
                if callable(disconnect):
                    try:
                        result = disconnect()
                        if asyncio.iscoroutine(result):
                            await result
                    except Exception:
                        pass


async def _swallow(coro):
    try:
        await coro
    except Exception:
        pass


async def _create_telethon_sender(client, dc_id, dc_port):
    """One extra MTProto connection to dc_id, FastTelethon-style.

    Same-DC senders share the session auth key (what official clients
    do for media connections; AuthKeyDuplicated is the same key used
    from a different device/IP, not extra connections in-process).
    Cross-DC senders start keyless and import an exported
    authorization. The DC port is forced to dc_port BEFORE connecting:
    getConfig rewrites DC options to 443, which the InstaBox proxy
    closes (adapter lesson); on GitHub runners dc_port is 443."""
    from telethon.network import MTProtoSender
    from telethon.tl import functions
    from telethon.tl.alltlobjects import LAYER

    dc = await client._get_dc(dc_id)
    dc.port = int(dc_port)
    home_dc = client.session.dc_id
    auth_key = client.session.auth_key if dc_id == home_dc else None
    sender = MTProtoSender(auth_key, loggers=client._log)
    await sender.connect(client._connection(
        dc.ip_address, dc.port, dc.id, loggers=client._log,
        proxy=client._proxy, local_addr=client._local_addr))
    if dc_id != home_dc:
        auth = await client(
            functions.auth.ExportAuthorizationRequest(dc_id))
        # Copy the init request: mutating client._init_request.query
        # (Telethon's own borrowed-sender code does) races with any
        # concurrent sender creation.
        init = copy.copy(client._init_request)
        init.query = functions.auth.ImportAuthorizationRequest(
            id=auth.id, bytes=auth.bytes)
        await sender.send(functions.InvokeWithLayerRequest(LAYER, init))
    sender.dc_id = dc_id
    return sender


def _default_builders():
    from telethon.tl import functions, types
    return {
        # precise=True: official rule allows limit up to 1MiB with
        # 1KB divisibility (aligned 1MiB chunks satisfy it exactly).
        "get_file": lambda location, offset, limit, precise=True:
            functions.upload.GetFileRequest(
                location, offset=offset, limit=limit, precise=precise),
        "save_big": lambda file_id, index, count, data:
            functions.upload.SaveBigFilePartRequest(
                file_id, index, count, data),
        "save_small": lambda file_id, index, data:
            functions.upload.SaveFilePartRequest(file_id, index, data),
        "input_big": lambda file_id, count, name:
            types.InputFileBig(file_id, count, name),
        "input_small": lambda file_id, count, name, md5:
            types.InputFile(file_id, count, name, md5),
        "is_cdn_redirect": lambda result:
            type(result).__name__ == "FileCdnRedirect",
        "result_bytes": lambda result: result.bytes,
    }


def _default_location(raw_msg):
    from telethon import utils
    return utils.get_input_location(raw_msg)


class ParallelTransferrer:
    """Parallel download/upload bound to one Telethon-like client.

    Injection for tests: ``pool=`` (SenderPool with fake factory),
    ``builders=`` (request/handle constructors), ``location_resolver``
    (raw_msg -> (dc_id, location)), ``file_id_factory``.
    ``client`` must expose ``_call(sender, request)`` and
    ``session.dc_id`` (real Telethon does)."""

    def __init__(self, client, dc_port=80, max_connections=4,
                 min_bytes=8 * 1024 * 1024, part_size=None,
                 download_part_size=DOWNLOAD_PART_SIZE,
                 upload_part_size=UPLOAD_PART_SIZE,
                 pool=None, builders=None, location_resolver=None,
                 file_id_factory=None, part_retries=3):
        self.client = client
        self.dc_port = int(dc_port)
        self.max_connections = max(
            1, min(int(max_connections), MAX_CONNECTIONS))
        self.min_bytes = int(min_bytes)
        if part_size is not None:
            # Legacy single knob (tests): applies to both directions,
            # still bound by the official caps below.
            download_part_size = upload_part_size = int(part_size)
        self.download_part_size = int(download_part_size)
        self.upload_part_size = int(upload_part_size)
        if not (0 < self.download_part_size <= DOWNLOAD_PART_SIZE
                and self.download_part_size % 1024 == 0):
            raise ValueError(
                "download_part_size must be <= 1MiB and divisible "
                "by 1KB (getFile precise rule)")
        if not (0 < self.upload_part_size <= UPLOAD_PART_SIZE
                and UPLOAD_PART_SIZE % self.upload_part_size == 0):
            raise ValueError(
                "upload_part_size must divide 512KiB "
                "(Save(Big)FilePart official rule)")
        self.part_size = self.upload_part_size  # back-compat
        self.pool = pool or SenderPool(
            client, dc_port=dc_port, max_senders=self.max_connections)
        self._builders = builders
        self._location_resolver = location_resolver or _default_location
        self._file_id_factory = file_id_factory or (
            lambda: int.from_bytes(os.urandom(8), "big", signed=True))
        self.part_retries = max(1, int(part_retries))
        self._lock = asyncio.Lock()

    def connections_for(self, size, part_size=None):
        return connection_count_for(
            size, self.max_connections, self.min_bytes,
            part_size=part_size or self.upload_part_size)

    def _b(self):
        if self._builders is None:
            self._builders = _default_builders()
        return self._builders

    async def _call_part(self, sender, request):
        """One part request with transient retries on the same sender.
        Flood / file-reference / definite RPC errors propagate at once:
        retrying those here would hammer or mask the caller's policy.
        Re-sending the same GetFile offset or the same SaveFilePart
        (file_id, index, data) is idempotent."""
        last = None
        for attempt in range(1, self.part_retries + 1):
            try:
                return await self.client._call(sender, request)
            except Exception as exc:
                if _is_flood(exc) or _is_file_ref(exc) or not _is_transient(exc):
                    raise
                last = exc
                if attempt < self.part_retries:
                    await asyncio.sleep(float(attempt))
        raise last

    async def download(self, raw_msg, size, path):
        """Parallel-download raw_msg's media to path in 1MiB precise
        getFile chunks. Raises ParallelTransferError (fallback-safe),
        FloodWait-shaped or file-reference errors (caller policy)
        unchanged. A LIMIT_INVALID rejection of the 1MiB limit
        retries ONCE at 512KiB parallel chunks (pre-commit, partial
        file already removed); flood/file-ref never retry here."""
        try:
            return await self._download_chunks(
                raw_msg, size, path, self.download_part_size)
        except Exception as exc:
            if (self.download_part_size > UPLOAD_PART_SIZE
                    and _is_limit_invalid(exc)
                    and not _is_flood(exc) and not _is_file_ref(exc)):
                return await self._download_chunks(
                    raw_msg, size, path, UPLOAD_PART_SIZE)
            raise

    async def _download_chunks(self, raw_msg, size, path, chunk_size):
        connections = self.connections_for(size, part_size=chunk_size)
        if not connections:
            raise ParallelTransferError(
                f"size {size} below parallel threshold {self.min_bytes}")
        dc_id, location = self._location_resolver(raw_msg)
        if dc_id is None:
            dc_id = self.client.session.dc_id
        builders = self._b()
        async with self._lock:
            senders = await self.pool.acquire(dc_id, connections)
            broken = []
            try:
                get_file = builders["get_file"]
                try:
                    _params = inspect.signature(get_file).parameters
                    _precise_ok = ("precise" in _params or any(
                        p.kind is inspect.Parameter.VAR_KEYWORD
                        for p in _params.values()))
                except (TypeError, ValueError):
                    _precise_ok = False

                async def fetch(worker_id, index, offset, length):
                    sender = senders[worker_id]
                    # Request the FULL chunk limit even for the tail
                    # part: limit stays 1KB-divisible under precise
                    # (tail length is arbitrary); server returns the
                    # short remainder at EOF.
                    if _precise_ok:
                        request = get_file(location, offset, chunk_size,
                                           precise=True)
                    else:
                        request = get_file(location, offset, chunk_size)
                    try:
                        result = await self._call_part(sender, request)
                    except Exception as exc:
                        if not (_is_flood(exc) or _is_file_ref(exc)):
                            broken.append(sender)
                        raise
                    if builders["is_cdn_redirect"](result):
                        raise CdnRedirectError(
                            "server redirected download to CDN DC; "
                            "sequential path owns CDN handling")
                    data = builders["result_bytes"](result)
                    # Tail request asked for a full chunk; keep
                    # exactly this part's bytes (download_parts
                    # verifies the length, so a short read errors).
                    return data[:length] if data is not None else data

                return await download_parts(
                    fetch, size, path, connections, chunk_size)
            finally:
                self.pool.release(dc_id, senders, broken=broken)

    async def upload(self, path, size, file_name):
        """Parallel-upload path's parts; return the InputFile(Big)
        handle. No message is created; the caller commits the handle
        through send_file / raw SendMedia, or abandons it (parts
        expire) and falls back. file_name rides on the handle:
        Telethon's send_file derives filename/image/video detection
        from handle.name, exactly as from a path."""
        connections = self.connections_for(
            size, part_size=self.upload_part_size)
        if not connections:
            raise ParallelTransferError(
                f"size {size} below parallel threshold {self.min_bytes}")
        builders = self._b()
        file_id = self._file_id_factory()
        part_count = math.ceil(int(size) / self.upload_part_size)
        is_big = int(size) > BIG_FILE_THRESHOLD
        md5 = ""
        if not is_big:
            digest = hashlib.md5()
            with open(path, "rb") as fh:
                for chunk in iter(lambda: fh.read(1024 * 1024), b""):
                    digest.update(chunk)
            md5 = digest.hexdigest()
        dc_id = self.client.session.dc_id
        async with self._lock:
            senders = await self.pool.acquire(dc_id, connections)
            broken = []
            try:
                async def send(worker_id, index, data):
                    sender = senders[worker_id]
                    if is_big:
                        request = builders["save_big"](
                            file_id, index, part_count, data)
                    else:
                        request = builders["save_small"](
                            file_id, index, data)
                    try:
                        return await self._call_part(sender, request)
                    except Exception as exc:
                        if not _is_flood(exc):
                            broken.append(sender)
                        raise

                await upload_parts(send, size, path, connections,
                                   self.upload_part_size)
            finally:
                self.pool.release(dc_id, senders, broken=broken)
        if is_big:
            return builders["input_big"](file_id, part_count, file_name)
        return builders["input_small"](file_id, part_count, file_name, md5)

    async def close(self):
        await self.pool.close()
