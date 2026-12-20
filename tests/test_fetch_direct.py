"""Acceptance tests for direct socket/TLS zero-copy Range downloader and SHA-1 helper."""

from __future__ import annotations

import asyncio
import contextlib
import hashlib
import re
import shutil
import socket
import ssl
import subprocess
import threading
import time
from collections.abc import Callable
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any

import httpx
import pytest

import test_fetch as _tf
from bridge.cloud.fake import make_content
from bridge.cloud.protocol import DownloadLink, NetworkError
from bridge.config import FetchConfig
from bridge.db.repo import Stage
from bridge.pipeline.fetch import GIB, Fetcher, FetchStatus
from bridge.pipeline.verify import _sha1_file
from cdn_sync import join_readers
from test_fetch import H, drive, fetch_retries, wait_until

# Re-export fixtures from test_fetch
cdn = _tf.cdn
clock = _tf.clock
cloud = _tf.cloud
env = _tf.env
incomplete = _tf.incomplete
repo = _tf.repo

SIZE_DIRECT = 3 * 1024 * 1024 + 12345  # > 3 MiB, uneven length
_RANGE_RE = re.compile(rb"Range:\s*bytes=(\d+)-(\d+)", re.I)


@dataclass(slots=True)
class RecordedRequest:
    path: str
    headers: dict[str, str]
    range_header: str | None
    status: int


@dataclass(slots=True)
class ScriptRule:
    status: int = 206
    cut_after: int | None = None
    bad_range: str | None = None
    bad_length_delta: int = 0
    extra_bytes: bytes = b""
    block_after: int | None = None
    reached: threading.Event | None = None
    gate: threading.Event | None = None
    chunk_size: int = 16384
    pack_body_with_headers: bool = False
    chunked: bool = False


@dataclass(slots=True)
class _LinkCloud:
    url: str
    user_agent: str = "DirectTest-UA/1"
    size: int = 0
    calls: int = 0
    extra_headers: dict[str, str] = field(default_factory=dict)

    async def download_link(self, pickcode: str) -> DownloadLink:
        self.calls += 1
        hdrs = {"user-agent": self.user_agent, **self.extra_headers}
        return DownloadLink(url=self.url, headers=hdrs, size=self.size)


class LoopbackRangeServer:
    """Offline loopback HTTP/1.1 or HTTPS/1.1 Range server for deterministic tests."""

    def __init__(
        self,
        data: bytes,
        *,
        ssl_context: ssl.SSLContext | None = None,
        rules: list[ScriptRule] | None = None,
        rule_fn: Callable[[RecordedRequest], ScriptRule] | None = None,
    ) -> None:
        self._data = data
        self._ssl = ssl_context
        self._rules = list(rules or [])
        self._rule_fn = rule_fn
        self._lock = threading.Lock()
        self.requests: list[RecordedRequest] = []
        self._active = 0
        self.peak_active = 0
        self._stop = threading.Event()
        self._sock = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
        self._sock.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
        self._sock.bind(("127.0.0.1", 0))
        self._sock.listen(32)
        self._sock.settimeout(0.2)
        self.port: int = self._sock.getsockname()[1]
        self._threads: list[threading.Thread] = []
        self._accept_thread = threading.Thread(
            target=self._accept_loop, name="loopback-accept", daemon=True
        )
        self._accept_thread.start()

    @property
    def url(self) -> str:
        scheme = "https" if self._ssl is not None else "http"
        return f"{scheme}://127.0.0.1:{self.port}/dl/file.bin"

    def close(self) -> None:
        self._stop.set()
        self._accept_thread.join(timeout=3.0)
        with contextlib.suppress(OSError):
            self._sock.close()
        for t in list(self._threads):
            t.join(timeout=3.0)

    def _accept_loop(self) -> None:
        while not self._stop.is_set():
            try:
                conn, _ = self._sock.accept()
            except TimeoutError:
                continue
            except OSError:
                break
            t = threading.Thread(target=self._handle, args=(conn,), daemon=True)
            with self._lock:
                self._threads.append(t)
            t.start()

    def _next_rule(self, rec: RecordedRequest) -> ScriptRule:
        with self._lock:
            if self._rule_fn is not None:
                return self._rule_fn(rec)
            if self._rules:
                return self._rules.pop(0)
        return ScriptRule()

    def _handle(self, raw_conn: socket.socket) -> None:
        conn: socket.socket | ssl.SSLSocket = raw_conn
        counted = False
        try:
            conn.settimeout(5.0)
            if self._ssl is not None:
                conn = self._ssl.wrap_socket(raw_conn, server_side=True)
            raw_req = bytearray()
            while b"\r\n\r\n" not in raw_req:
                chunk = conn.recv(4096)
                if not chunk:
                    return
                raw_req.extend(chunk)
            head_bytes = bytes(raw_req[: raw_req.index(b"\r\n\r\n")])
            lines = head_bytes.decode("latin-1").split("\r\n")
            path = lines[0].split(" ", 2)[1] if len(lines[0].split(" ")) >= 2 else "/"
            headers: dict[str, str] = {}
            for line in lines[1:]:
                if ":" in line:
                    k, v = line.split(":", 1)
                    headers[k.strip().lower()] = v.strip()
            rng_m = _RANGE_RE.search(head_bytes)
            range_hdr = headers.get("range")
            rec = RecordedRequest(path=path, headers=headers, range_header=range_hdr, status=0)
            rule = self._next_rule(rec)
            rec.status = rule.status

            with self._lock:
                self.requests.append(rec)
                self._active += 1
                counted = True
                self.peak_active = max(self.peak_active, self._active)

            if rule.status in (403, 500):
                conn.sendall(
                    f"HTTP/1.1 {rule.status} Error\r\nContent-Length: 0\r\n"
                    "Connection: close\r\n\r\n".encode("ascii")
                )
                return

            if rule.status == 200:
                body = self._data
                hdr = (
                    f"HTTP/1.1 200 OK\r\nContent-Length: {len(body)}\r\nConnection: close\r\n\r\n"
                ).encode("ascii")
                conn.sendall(hdr + body[: min(len(body), 1024)])
                return

            if rng_m is not None:
                start, end = int(rng_m.group(1)), int(rng_m.group(2))
            else:
                start, end = 0, len(self._data) - 1
            body = self._data[start : end + 1]
            cr = rule.bad_range or f"bytes {start}-{end}/{len(self._data)}"
            cl = len(body) + rule.bad_length_delta
            if rule.chunked:
                hdr = (
                    "HTTP/1.1 206 Partial Content\r\n"
                    f"Content-Range: {cr}\r\n"
                    "Transfer-Encoding: chunked\r\n"
                    "Connection: close\r\n\r\n"
                ).encode("ascii")
                conn.sendall(hdr + b"5\r\nhello\r\n0\r\n\r\n")
                return

            hdr = (
                "HTTP/1.1 206 Partial Content\r\n"
                f"Content-Range: {cr}\r\n"
                f"Content-Length: {cl}\r\n"
                "Connection: close\r\n\r\n"
            ).encode("ascii")

            pos = 0
            if rule.pack_body_with_headers and body:
                initial = min(len(body), 4096)
                conn.sendall(hdr + body[:initial])
                pos = initial
            else:
                conn.sendall(hdr)

            limit = len(body) if rule.cut_after is None else min(rule.cut_after, len(body))
            while pos < limit:
                step = min(rule.chunk_size, limit - pos)
                conn.sendall(body[pos : pos + step])
                pos += step
                if rule.block_after is not None and pos >= rule.block_after:
                    if rule.reached is not None:
                        rule.reached.set()
                    if rule.gate is not None:
                        rule.gate.wait(timeout=5.0)
                    rule.block_after = None

            if rule.cut_after is not None:
                return
            if rule.extra_bytes:
                conn.sendall(rule.extra_bytes)
        except OSError:
            pass
        finally:
            if counted:
                with self._lock:
                    self._active -= 1
            with contextlib.suppress(OSError):
                conn.close()


def _make_self_signed_tls(tmp_path: Path) -> tuple[ssl.SSLContext, ssl.SSLContext]:
    openssl = shutil.which("openssl")
    assert openssl is not None, "openssl is required for HTTPS loopback tests"
    cert = tmp_path / "cert.pem"
    key = tmp_path / "key.pem"
    subprocess.run(
        [
            openssl,
            "req",
            "-x509",
            "-newkey",
            "rsa:2048",
            "-keyout",
            str(key),
            "-out",
            str(cert),
            "-days",
            "1",
            "-nodes",
            "-subj",
            "/CN=127.0.0.1",
            "-addext",
            "subjectAltName=IP:127.0.0.1",
        ],
        check=True,
        capture_output=True,
    )
    server_ctx = ssl.SSLContext(ssl.PROTOCOL_TLS_SERVER)
    server_ctx.load_cert_chain(str(cert), str(key))
    client_ctx = ssl.create_default_context(cafile=str(cert))
    return server_ctx, client_ctx


def _make_direct_fetcher(
    env: Any,
    cloud_client: Any,
    *,
    conns: int = 2,
    max_retries: int = 5,
    direct_io: bool | None = True,
    ssl_context: ssl.SSLContext | None = None,
    direct_block_bytes: int = 512 * 1024,
    checkpoint_bytes: int = 1024 * 1024,
    on_cdn_403: Callable[[str, str], None] | None = None,
    on_file_done: Callable[[str, str], None] | None = None,
    http: httpx.Client | None = None,
) -> Fetcher:
    return Fetcher(
        repo=env.repo,
        cloud=cloud_client,
        http=http or httpx.Client(),
        clock=env.clock,
        config=FetchConfig(connections_per_file=conns, max_files=1, max_retries=max_retries),
        incomplete_dir=env.incomplete,
        free_space=lambda _p: 10_000 * GIB,
        checkpoint_bytes=checkpoint_bytes,
        direct_io=direct_io,
        ssl_context=ssl_context,
        direct_block_bytes=direct_block_bytes,
        on_cdn_403=on_cdn_403,
        on_file_done=on_file_done,
    )


async def test_direct_http_2conn_download_and_headers(env: Any) -> None:
    data = make_content("direct-http", SIZE_DIRECT)
    await env.setup([("a.mkv", 10)])
    await env.repo.put_task_files(
        H,
        [
            type(env.files[0])(
                rel_path="a.mkv",
                size=len(data),
                sha1=hashlib.sha1(data).hexdigest(),
                pickcode="pc-http",
            )
        ],
    )
    srv = LoopbackRangeServer(data, rules=[ScriptRule(pack_body_with_headers=True), ScriptRule()])
    client = httpx.Client()
    lc = _LinkCloud(srv.url, size=len(data), extra_headers={"x-custom": "ok"})
    done_events: list[tuple[str, str]] = []
    try:
        f = _make_direct_fetcher(
            env, lc, conns=2, http=client, on_file_done=lambda h, p: done_events.append((h, p))
        )
        res = await drive(env.clock, f.fetch(H))
        assert res.status is FetchStatus.DONE
        out = env.path("a.mkv").read_bytes()
        assert len(out) == len(data)
        assert hashlib.sha1(out).hexdigest() == hashlib.sha1(data).hexdigest()
        assert len(srv.requests) == 2
        assert all(r.range_header is not None for r in srv.requests)
        assert all(r.headers.get("user-agent") == "DirectTest-UA/1" for r in srv.requests)
        assert all(r.headers.get("x-custom") == "ok" for r in srv.requests)
        assert done_events == [(H, "a.mkv")]
        await join_readers()
    finally:
        await asyncio.to_thread(client.close)
        srv.close()


async def test_direct_https_2conn_download(env: Any, tmp_path: Path) -> None:
    data = make_content("direct-https", SIZE_DIRECT)
    server_ctx, client_ctx = _make_self_signed_tls(tmp_path)
    await env.setup([("b.mkv", 10)])
    await env.repo.put_task_files(
        H,
        [
            type(env.files[0])(
                rel_path="b.mkv",
                size=len(data),
                sha1=hashlib.sha1(data).hexdigest(),
                pickcode="pc-https",
            )
        ],
    )
    srv = LoopbackRangeServer(
        data, ssl_context=server_ctx, rules=[ScriptRule(pack_body_with_headers=True), ScriptRule()]
    )
    client = httpx.Client()
    lc = _LinkCloud(srv.url, size=len(data))
    try:
        f = _make_direct_fetcher(env, lc, conns=2, ssl_context=client_ctx, http=client)
        res = await drive(env.clock, f.fetch(H))
        assert res.status is FetchStatus.DONE
        out = env.path("b.mkv").read_bytes()
        assert len(out) == len(data)
        assert hashlib.sha1(out).hexdigest() == hashlib.sha1(data).hexdigest()
        assert len(srv.requests) == 2
        await join_readers()
    finally:
        await asyncio.to_thread(client.close)
        srv.close()


async def test_direct_cut_resumes_with_zero_retries(env: Any) -> None:
    data = make_content("direct-cut", 512 * 1024)
    await env.setup([("c.mkv", 10)])
    await env.repo.put_task_files(
        H,
        [
            type(env.files[0])(
                rel_path="c.mkv",
                size=len(data),
                sha1=hashlib.sha1(data).hexdigest(),
                pickcode="pc-cut",
            )
        ],
    )
    cut_at = 100_000
    srv = LoopbackRangeServer(data, rules=[ScriptRule(cut_after=cut_at)])
    client = httpx.Client()
    lc = _LinkCloud(srv.url, size=len(data))
    try:
        f = _make_direct_fetcher(env, lc, conns=1, http=client)
        res = await drive(env.clock, f.fetch(H))
        assert res.status is FetchStatus.DONE
        assert env.path("c.mkv").read_bytes() == data
        assert await fetch_retries(env.repo) == 0
        assert env.clock.slept == [5.0]
        assert srv.requests[0].range_header == f"bytes=0-{len(data) - 1}"
        assert srv.requests[1].range_header == f"bytes={cut_at}-{len(data) - 1}"
        await join_readers()
    finally:
        await asyncio.to_thread(client.close)
        srv.close()


async def test_direct_403_drops_to_single_conn_then_alerts(env: Any) -> None:
    data = make_content("direct-403", 256 * 1024)
    await env.setup([("d.mkv", 10)])
    await env.repo.put_task_files(
        H,
        [
            type(env.files[0])(
                rel_path="d.mkv",
                size=len(data),
                sha1=hashlib.sha1(data).hexdigest(),
                pickcode="pc-403",
            )
        ],
    )
    # First 403 triggers drop from 2 conns -> 1 conn (0 retries) and then succeeds.
    srv = LoopbackRangeServer(data, rules=[ScriptRule(status=403)])
    client = httpx.Client()
    lc = _LinkCloud(srv.url, size=len(data))
    alerts: list[tuple[str, str]] = []
    try:
        f = _make_direct_fetcher(
            env, lc, conns=2, http=client, on_cdn_403=lambda h, p: alerts.append((h, p))
        )
        res = await drive(env.clock, f.fetch(H))
        assert res.status is FetchStatus.DONE
        assert env.path("d.mkv").read_bytes() == data
        assert await fetch_retries(env.repo) == 0
        assert alerts == []
        await join_readers()
    finally:
        await asyncio.to_thread(client.close)
        srv.close()

    # Persistent 403 on 1 conn triggers on_cdn_403 and counts retries.
    await env.setup([("d2.mkv", 10)], h="cd" * 20)
    h2 = "cd" * 20
    await env.repo.put_task_files(
        h2,
        [
            type(env.files[0])(
                rel_path="d2.mkv",
                size=len(data),
                sha1=hashlib.sha1(data).hexdigest(),
                pickcode="pc-403-b",
            )
        ],
    )
    srv2 = LoopbackRangeServer(data, rule_fn=lambda _r: ScriptRule(status=403))
    client2 = httpx.Client()
    lc2 = _LinkCloud(srv2.url, size=len(data))
    alerts2: list[tuple[str, str]] = []
    try:
        f2 = _make_direct_fetcher(
            env,
            lc2,
            conns=1,
            max_retries=1,
            http=client2,
            on_cdn_403=lambda h, p: alerts2.append((h, p)),
        )
        with pytest.raises(Exception, match="cdn 403"):
            await drive(env.clock, f2.fetch(h2))
        assert alerts2 and alerts2[0] == (h2, "d2.mkv")
        t2 = await env.repo.get_task(h2)
        assert t2 is not None and t2.retries.get(Stage.FETCH, 0) == 2
        await join_readers()
    finally:
        await asyncio.to_thread(client2.close)
        srv2.close()


@pytest.mark.parametrize(
    "fault",
    [
        ScriptRule(status=200),
        ScriptRule(status=500),
        ScriptRule(bad_range="bytes 0-10/999999"),
        ScriptRule(bad_length_delta=5),
        ScriptRule(chunked=True),
    ],
)
async def test_direct_rejects_invalid_responses(env: Any, fault: ScriptRule) -> None:
    data = make_content("direct-bad", 64 * 1024)
    await env.setup([("bad.mkv", 10)])
    await env.repo.put_task_files(
        H,
        [
            type(env.files[0])(
                rel_path="bad.mkv",
                size=len(data),
                sha1=hashlib.sha1(data).hexdigest(),
                pickcode="pc-bad",
            )
        ],
    )
    srv = LoopbackRangeServer(data, rules=[fault])
    client = httpx.Client()
    lc = _LinkCloud(srv.url, size=len(data))
    try:
        f = _make_direct_fetcher(env, lc, conns=1, http=client)
        res = await drive(env.clock, f.fetch(H))
        assert res.status is FetchStatus.DONE
        assert env.path("bad.mkv").read_bytes() == data
        assert await fetch_retries(env.repo) == 1
        await join_readers()
    finally:
        await asyncio.to_thread(client.close)
        srv.close()


@pytest.mark.parametrize("pack", [False, True])
async def test_direct_extra_bytes_never_written_past_end(env: Any, pack: bool) -> None:
    data = make_content("direct-extra", 64 * 1024)
    await env.setup([("extra.mkv", 10)])
    await env.repo.put_task_files(
        H,
        [
            type(env.files[0])(
                rel_path="extra.mkv",
                size=len(data),
                sha1=hashlib.sha1(data).hexdigest(),
                pickcode="pc-extra",
            )
        ],
    )
    srv = LoopbackRangeServer(
        data, rules=[ScriptRule(extra_bytes=b"X" * 777, pack_body_with_headers=pack)]
    )
    client = httpx.Client()
    lc = _LinkCloud(srv.url, size=len(data))
    try:
        f = _make_direct_fetcher(env, lc, conns=1, http=client)
        res = await drive(env.clock, f.fetch(H))
        assert res.status is FetchStatus.DONE
        p = env.path("extra.mkv")
        assert p.stat().st_size == len(data)
        assert p.read_bytes() == data
        await join_readers()
    finally:
        await asyncio.to_thread(client.close)
        srv.close()


async def test_direct_connect_error_is_network_error(env: Any) -> None:
    data = make_content("direct-conn", 4096)
    await env.setup([("conn.mkv", 10)])
    await env.repo.put_task_files(
        H,
        [
            type(env.files[0])(
                rel_path="conn.mkv",
                size=len(data),
                sha1=hashlib.sha1(data).hexdigest(),
                pickcode="pc-conn",
            )
        ],
    )
    # Grab and immediately close a free port so connect fails deterministically.
    tmp_sock = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
    tmp_sock.bind(("127.0.0.1", 0))
    dead_port = tmp_sock.getsockname()[1]
    tmp_sock.close()
    client = httpx.Client()
    lc = _LinkCloud(f"http://127.0.0.1:{dead_port}/dl", size=len(data))
    try:
        f = _make_direct_fetcher(env, lc, conns=1, http=client)
        with pytest.raises(NetworkError, match="^cdn connection failed"):
            await f.fetch(H)
        assert await fetch_retries(env.repo) == 0
        await join_readers()
    finally:
        await asyncio.to_thread(client.close)


async def test_direct_cancel_wakes_immediately_and_resumes(env: Any) -> None:
    data = make_content("direct-cancel", 256 * 1024)
    await env.setup([("cancel.mkv", 10)])
    await env.repo.put_task_files(
        H,
        [
            type(env.files[0])(
                rel_path="cancel.mkv",
                size=len(data),
                sha1=hashlib.sha1(data).hexdigest(),
                pickcode="pc-cancel",
            )
        ],
    )
    reached = threading.Event()
    gate = threading.Event()
    srv = LoopbackRangeServer(
        data,
        rules=[ScriptRule(block_after=16384, reached=reached, gate=gate, chunk_size=16384)],
    )
    client = httpx.Client()
    lc = _LinkCloud(srv.url, size=len(data))
    try:
        f = _make_direct_fetcher(env, lc, conns=1, direct_block_bytes=16384, http=client)
        task = asyncio.ensure_future(f.fetch(H))
        assert await asyncio.to_thread(reached.wait, 5.0)
        await wait_until(lambda: f._remaining.get(H, len(data)) < len(data))
        t0 = time.monotonic()
        task.cancel()
        with pytest.raises(asyncio.CancelledError):
            await task
        await join_readers(limit=2.0)
        assert time.monotonic() - t0 < 2.0
        size_after_cancel = env.path("cancel.mkv").stat().st_size
        local_after_cancel = (await env.repo.list_task_files(H))[0].local_bytes
        gate.set()
        assert env.path("cancel.mkv").stat().st_size == size_after_cancel
        assert (await env.repo.list_task_files(H))[0].local_bytes == local_after_cancel

        # Resume and complete cleanly
        res = await drive(env.clock, f.fetch(H))
        assert res.status is FetchStatus.DONE
        assert env.path("cancel.mkv").read_bytes() == data
        await join_readers()
    finally:
        gate.set()
        await asyncio.to_thread(client.close)
        srv.close()


def test_direct_auto_selection_and_proxy_fallback(
    env: Any, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.delenv("HTTP_PROXY", raising=False)
    monkeypatch.delenv("HTTPS_PROXY", raising=False)
    monkeypatch.delenv("http_proxy", raising=False)
    monkeypatch.delenv("https_proxy", raising=False)
    monkeypatch.delenv("ALL_PROXY", raising=False)
    monkeypatch.delenv("all_proxy", raising=False)

    plain = httpx.Client()
    mocked = httpx.Client(transport=env.cloud.cdn.sync_transport)
    proxied = httpx.Client(proxy="http://127.0.0.1:9999")
    try:
        f_plain = _make_direct_fetcher(env, env.cloud, direct_io=None, http=plain)
        assert f_plain._should_use_direct("http://example.test/a") is True
        assert f_plain._should_use_direct("https://example.test/a") is True

        f_off = _make_direct_fetcher(env, env.cloud, direct_io=False, http=plain)
        assert f_off._should_use_direct("https://example.test/a") is False

        f_mock = _make_direct_fetcher(env, env.cloud, direct_io=None, http=mocked)
        assert f_mock._should_use_direct("https://example.test/a") is False

        f_proxy = _make_direct_fetcher(env, env.cloud, direct_io=None, http=proxied)
        assert f_proxy._should_use_direct("https://example.test/a") is False

        monkeypatch.setenv("HTTPS_PROXY", "http://127.0.0.1:9999")
        env_client = httpx.Client(trust_env=True)
        no_env_client = httpx.Client(trust_env=False)
        try:
            assert (
                _make_direct_fetcher(
                    env, env.cloud, direct_io=None, http=env_client
                )._should_use_direct("https://example.test/a")
                is False
            )
            assert (
                _make_direct_fetcher(
                    env, env.cloud, direct_io=None, http=no_env_client
                )._should_use_direct("https://example.test/a")
                is True
            )
        finally:
            env_client.close()
            no_env_client.close()
    finally:
        plain.close()
        mocked.close()
        proxied.close()


def test_verify_sha1_file_digest_matches_expected(tmp_path: Path) -> None:
    for name, size in [("empty.bin", 0), ("small.bin", 137), ("multi.bin", 3 * 1024 * 1024 + 17)]:
        data = make_content(name, size)
        p = tmp_path / name
        p.write_bytes(data)
        assert _sha1_file(p) == hashlib.sha1(data).hexdigest()
