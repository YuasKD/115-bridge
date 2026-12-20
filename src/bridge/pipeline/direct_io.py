"""直连 CDN 的零拷贝分段下载器。

用标准库 ``socket`` / ``ssl`` 直接读响应体到可复用的 ``bytearray``，再通过
``write_at``（POSIX 上为 ``os.pwrite``）直接写进文件偏移，绕过 ``httpx`` /
``httpcore`` / ``h11`` 的解析与拷贝开销。线程只负责网络读和写盘，通过事件队列
把响应头、写入进度与结果交回事件循环；事件循环一侧负责校验与进度记录。

不变量 8：链接不落盘、不进日志；不变量 9：永不写入超过 ``end - start + 1`` 的字节。
"""

from __future__ import annotations

import asyncio
import contextlib
import errno
import os
import re
import select
import socket
import ssl
import threading
import time
import urllib.parse
import urllib.request
from collections.abc import Callable, Mapping
from dataclasses import dataclass
from typing import IO, Any

import httpx

from bridge.cloud.protocol import NetworkError

DIRECT_BLOCK_BYTES = 2 * 1024 * 1024
MAX_HEADER_BYTES = 64 * 1024
MAX_HEADER_LINES = 256

_STATUS_LINE_RE = re.compile(r"HTTP/1\.\d (\d{3})(?: .*)?")
_OUR_HEADERS = frozenset({"host", "connection", "accept-encoding"})


class ExtraBytesError(Exception):
    """CDN 发来的正文比请求的范围更长。"""


class DirectProtocolError(Exception):
    """响应状态行/头部不合法，或响应分帧不受支持。"""


@dataclass(frozen=True, slots=True)
class ResponseHead:
    status_code: int
    headers: httpx.Headers


def url_uses_proxy(url: str, *, trust_env: bool) -> bool:
    if not trust_env:
        return False
    parsed = urllib.parse.urlsplit(url)
    if not parsed.hostname:
        return False
    proxies = urllib.request.getproxies()
    if not proxies:
        return False
    if urllib.request.proxy_bypass(parsed.hostname):
        return False
    return bool(proxies.get(parsed.scheme.lower()) or proxies.get("all"))


def write_at(handle: IO[bytes], offset: int, data: memoryview | bytes) -> None:
    """在指定偏移写满全部数据，不依赖文件当前位置。"""
    view = memoryview(data)
    pwrite = getattr(os, "pwrite", None)
    if pwrite is not None:
        fd = handle.fileno()
        written = 0
        while written < len(view):
            n = pwrite(fd, view[written:], offset + written)
            if n <= 0:
                raise OSError(errno.ENOSPC, "short write")
            written += n
        return
    handle.seek(offset)
    written = 0
    while written < len(view):
        n = handle.write(view[written:])
        if not n:
            raise OSError(errno.ENOSPC, "short write")
        written += n


def _recv_into_wait(
    sock: socket.socket,
    buf: memoryview,
    wake_r: socket.socket,
    timeout: float,
    stop: threading.Event,
) -> int:
    """读最多 ``len(buf)`` 字节；返回 ``-1`` 表示被要求停止。"""
    deadline = time.monotonic() + timeout
    while True:
        try:
            return sock.recv_into(buf)
        except (ssl.SSLWantReadError, BlockingIOError):
            if stop.is_set():
                return -1
            remaining = deadline - time.monotonic()
            if remaining <= 0:
                raise TimeoutError("timed out") from None
            readable, _, _ = select.select([sock, wake_r], [], [], remaining)
            if wake_r in readable or stop.is_set():
                return -1
        except ssl.SSLWantWriteError:
            if stop.is_set():
                return -1
            remaining = deadline - time.monotonic()
            if remaining <= 0:
                raise TimeoutError("timed out") from None
            readable, _, _ = select.select([wake_r], [sock], [], remaining)
            if wake_r in readable or stop.is_set():
                return -1


def _parse_headers(raw_head: bytes) -> ResponseHead:
    lines = raw_head.decode("latin-1").split("\r\n")
    if len(lines) > MAX_HEADER_LINES:
        raise DirectProtocolError("too many response header lines")
    if not lines:
        raise DirectProtocolError("empty response headers")
    m = _STATUS_LINE_RE.fullmatch(lines[0])
    if m is None:
        raise DirectProtocolError("malformed status line")
    status_code = int(m.group(1))
    pairs: list[tuple[str, str]] = []
    for line in lines[1:]:
        if ":" not in line:
            raise DirectProtocolError("malformed header line")
        k, v = line.split(":", 1)
        pairs.append((k.strip(), v.strip()))
    return ResponseHead(status_code=status_code, headers=httpx.Headers(pairs))


class DirectSegmentWriter:
    """一个分段请求的直连线程：直读 socket、直接写盘。

    线程通过 ``_events`` 向事件循环投递 ``("head", ResponseHead)``、
    ``("written", n)``、``("end", None)``、``("error", exc)``，连接阶段的失败
    投递 ``("connect_error", exc)``。
    """

    def __init__(
        self,
        *,
        url: str,
        headers: Mapping[str, str],
        start: int,
        end: int,
        fs_io_lock: threading.Lock,
        get_handle: Callable[[], IO[bytes] | None],
        loop: asyncio.AbstractEventLoop,
        ssl_context: ssl.SSLContext | None = None,
        connect_timeout: float = 15.0,
        read_timeout: float = 60.0,
        block_bytes: int = DIRECT_BLOCK_BYTES,
    ) -> None:
        self._url = url
        self._headers = dict(headers)
        self._start = start
        self._end = end
        self._fs_io_lock = fs_io_lock
        self._get_handle = get_handle
        self._loop = loop
        self._ssl_context = ssl_context
        self._connect_timeout = connect_timeout
        self._read_timeout = read_timeout
        self._block_bytes = block_bytes
        self._events: asyncio.Queue[tuple[str, Any]] = asyncio.Queue()
        self._stop = threading.Event()
        self._proceed = threading.Event()
        self._closed: asyncio.Future[None] = loop.create_future()
        self._wake_r, self._wake_w = socket.socketpair()
        self._wake_r.setblocking(False)
        self._wake_w.setblocking(False)
        self._wake_lock = threading.Lock()
        self._wake_closed = False
        self._thread = threading.Thread(target=self._run, name="cdn-reader", daemon=True)

    # -- 事件循环一侧 --

    def start(self) -> None:
        self._thread.start()

    async def head(self) -> ResponseHead:
        kind, payload = await self._events.get()
        if kind == "connect_error":
            raise NetworkError(f"cdn connection failed: {payload!r}") from payload
        if kind == "error":
            raise payload
        head: ResponseHead = payload
        return head

    def proceed(self) -> None:
        self._proceed.set()

    async def next_event(self) -> tuple[str, Any]:
        return await self._events.get()

    def stop(self) -> None:
        self._stop.set()
        self._proceed.set()
        with self._wake_lock:
            if not self._wake_closed:
                with contextlib.suppress(OSError):
                    self._wake_w.send(b"\x01")

    async def wait_closed(self) -> None:
        await self._closed

    # -- 线程一侧 --

    def _post(self, kind: str, payload: Any) -> None:
        with contextlib.suppress(RuntimeError):
            self._loop.call_soon_threadsafe(self._events.put_nowait, (kind, payload))

    def _set_closed(self) -> None:
        if not self._closed.done():
            self._closed.set_result(None)

    def _build_request(self, parsed: urllib.parse.SplitResult, host: str, port: int) -> bytes:
        scheme = parsed.scheme.lower()
        default_port = 443 if scheme == "https" else 80
        host_header = f"[{host}]" if ":" in host else host
        if port != default_port:
            host_header = f"{host_header}:{port}"
        target = parsed.path or "/"
        if parsed.query:
            target = f"{target}?{parsed.query}"
        merged: dict[str, tuple[str, str]] = {}
        order: list[str] = []

        def put(name: str, value: str) -> None:
            key = name.lower()
            if key not in merged:
                order.append(key)
            merged[key] = (name, value)

        put("Host", host_header)
        put("Accept-Encoding", "identity")
        put("Connection", "close")
        for name, value in self._headers.items():
            if name.lower() in _OUR_HEADERS:
                continue
            put(name, value)
        lines = [f"{merged[key][0]}: {merged[key][1]}" for key in order]
        request = f"GET {target} HTTP/1.1\r\n" + "\r\n".join(lines) + "\r\n\r\n"
        return request.encode("latin-1")

    def _run(self) -> None:
        sock: socket.socket | None = None
        raw: socket.socket | None = None
        try:
            try:
                parsed = urllib.parse.urlsplit(self._url)
                scheme = parsed.scheme.lower()
                host = parsed.hostname
                if scheme not in ("http", "https") or not host:
                    self._post("connect_error", ValueError("unsupported cdn url"))
                    return
                port = parsed.port or (443 if scheme == "https" else 80)
                request = self._build_request(parsed, host, port)
            except ValueError as exc:
                self._post("connect_error", exc)
                return

            try:
                raw = socket.create_connection((host, port), timeout=self._connect_timeout)
                raw.settimeout(self._connect_timeout)
                with contextlib.suppress(OSError):
                    raw.setsockopt(socket.IPPROTO_TCP, socket.TCP_NODELAY, 1)
                if scheme == "https":
                    ctx = self._ssl_context or ssl.create_default_context()
                    sock = ctx.wrap_socket(raw, server_hostname=host)
                else:
                    sock = raw
                sock.settimeout(self._connect_timeout)
                sock.sendall(request)
                sock.setblocking(False)
            except (OSError, TimeoutError, ssl.SSLError) as exc:
                if not self._stop.is_set():
                    self._post("connect_error", exc)
                return
            if self._stop.is_set():
                return
            if sock is None:
                return

            try:
                self._read_response(sock)
            except BaseException as exc:  # noqa: BLE001 - 原样带回事件循环一侧分类
                if not self._stop.is_set():
                    self._post("error", exc)
        except BaseException as exc:  # noqa: BLE001 - 兜底：不能让事件循环永远等不到结果
            if not self._stop.is_set():
                self._post("error", exc)
        finally:
            if sock is not None:
                with contextlib.suppress(OSError):
                    sock.close()
            if raw is not None and raw is not sock:
                with contextlib.suppress(OSError):
                    raw.close()
            with self._wake_lock:
                self._wake_closed = True
                with contextlib.suppress(OSError):
                    self._wake_r.close()
                with contextlib.suppress(OSError):
                    self._wake_w.close()
            with contextlib.suppress(RuntimeError):
                self._loop.call_soon_threadsafe(self._set_closed)

    def _read_response(self, sock: socket.socket) -> None:
        hdr_buf = bytearray()
        scratch = bytearray(4096)
        scratch_mv = memoryview(scratch)
        while True:
            idx = hdr_buf.find(b"\r\n\r\n")
            if idx != -1:
                if idx > MAX_HEADER_BYTES:
                    raise DirectProtocolError("response headers too large")
                break
            if len(hdr_buf) > MAX_HEADER_BYTES:
                raise DirectProtocolError("response headers too large")
            n = _recv_into_wait(sock, scratch_mv, self._wake_r, self._read_timeout, self._stop)
            if n == -1:
                return
            if n == 0:
                raise EOFError("connection closed before response headers")
            hdr_buf.extend(scratch[:n])
        raw_head = bytes(hdr_buf[:idx])
        leftover = bytes(hdr_buf[idx + 4 :])
        head = _parse_headers(raw_head)
        self._post("head", head)
        self._proceed.wait()
        if self._stop.is_set():
            return

        offset = self._start
        rem = self._end - self._start + 1
        write_failed = False

        def commit(data: memoryview) -> bool:
            nonlocal offset, rem, write_failed
            try:
                with self._fs_io_lock:
                    if self._stop.is_set():
                        return False
                    handle = self._get_handle()
                    if handle is None:
                        raise OSError("file handle closed")
                    write_at(handle, offset, data)
            except BaseException:
                write_failed = True
                raise
            n = len(data)
            offset += n
            rem -= n
            self._post("written", n)
            return True

        buf = bytearray(max(1, self._block_bytes))
        mv = memoryview(buf)
        pos = 0
        try:
            if leftover:
                if len(leftover) > rem:
                    if rem > 0 and not commit(memoryview(leftover)[:rem]):
                        return
                    self._post("error", ExtraBytesError("cdn sent more bytes than requested"))
                    return
                if not commit(memoryview(leftover)):
                    return
            eof = False
            while rem > 0:
                want = min(len(buf), rem)
                while pos < want:
                    n = _recv_into_wait(
                        sock, mv[pos:want], self._wake_r, self._read_timeout, self._stop
                    )
                    if n == -1:
                        return
                    if n == 0:
                        eof = True
                        break
                    pos += n
                if pos == 0:
                    break
                if not commit(mv[:pos]):
                    return
                pos = 0
                if eof:
                    break
            if rem == 0:
                extra = bytearray(1)
                extra_mv = memoryview(extra)
                try:
                    n_extra = sock.recv_into(extra_mv)
                except OSError:
                    n_extra = 0
                if n_extra > 0:
                    self._post("error", ExtraBytesError("cdn sent more bytes than requested"))
                    return
            self._post("end", None)
        except BaseException as exc:  # noqa: BLE001 - 原样带回事件循环一侧分类
            if pos > 0 and not self._stop.is_set() and not write_failed:
                with contextlib.suppress(Exception):
                    commit(mv[:pos])
            if not self._stop.is_set():
                self._post("error", exc)
