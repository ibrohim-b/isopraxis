"""Temporary Cloudflared tunnel file-sharing and verified download helpers."""

from __future__ import annotations

import asyncio
import hashlib
import re
import secrets
import shutil
import threading
from dataclasses import dataclass, field
from http import HTTPStatus
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path
from typing import Any
from urllib.parse import quote, unquote

import httpx

TRYCLOUDFLARE_RE = re.compile(r"https://[a-zA-Z0-9-]+\.trycloudflare\.com")
CHUNK_SIZE = 65536


def compute_sha256(path: Path) -> str:
    """Return the lowercase hexadecimal SHA-256 digest of a file."""
    file_path = Path(path)
    digest = hashlib.sha256()
    with file_path.open("rb") as fh:
        while True:
            chunk = fh.read(CHUNK_SIZE)
            if not chunk:
                break
            digest.update(chunk)
    return digest.hexdigest()


@dataclass
class ShareSession:
    """Active single-file HTTP + Cloudflared quick-tunnel share session."""

    url: str
    sha256: str
    filename: str
    size: int
    one_time: bool
    timeout_seconds: int
    downloads: int = 0
    _server: ThreadingHTTPServer | None = field(default=None, repr=False)
    _server_thread: threading.Thread | None = field(default=None, repr=False)
    _proc: asyncio.subprocess.Process | None = field(default=None, repr=False)
    _drain_tasks: list[asyncio.Task[None]] = field(default_factory=list, repr=False)
    _timeout_task: asyncio.Task[None] | None = field(default=None, repr=False)
    _closed: bool = field(default=False, repr=False)

    async def close(self) -> None:
        """Stop the timeout timer, Cloudflared tunnel, and local HTTP server."""
        if self._closed:
            return
        self._closed = True

        current = asyncio.current_task()
        if self._timeout_task is not None and self._timeout_task is not current and not self._timeout_task.done():
            self._timeout_task.cancel()
            try:
                await self._timeout_task
            except asyncio.CancelledError:
                pass

        for task in self._drain_tasks:
            if not task.done():
                task.cancel()
                try:
                    await task
                except asyncio.CancelledError:
                    pass

        if self._proc is not None and self._proc.returncode is None:
            self._proc.terminate()
            try:
                await asyncio.wait_for(self._proc.wait(), timeout=5.0)
            except asyncio.TimeoutError:
                self._proc.kill()
                await self._proc.wait()

        if self._server is not None:
            await asyncio.to_thread(self._server.shutdown)
            self._server.server_close()
            if self._server_thread is not None and self._server_thread.is_alive():
                self._server_thread.join(timeout=2.0)

    async def __aenter__(self) -> ShareSession:
        return self

    async def __aexit__(self, *_: Any) -> None:
        await self.close()


async def _wait_for_tunnel_url(
    proc: asyncio.subprocess.Process,
    startup_timeout: float = 30.0,
) -> tuple[str, list[asyncio.Task[None]]]:
    """Read cloudflared output until a trycloudflare.com URL appears, then keep draining."""
    found_url: asyncio.Future[str] = asyncio.get_running_loop().create_future()
    recent_lines: list[str] = []

    async def _drain(stream: asyncio.StreamReader | None) -> None:
        if stream is None:
            return
        while True:
            raw = await stream.readline()
            if not raw:
                break
            line = raw.decode("utf-8", errors="replace").strip()
            if line:
                recent_lines.append(line)
                if len(recent_lines) > 20:
                    recent_lines.pop(0)
                if not found_url.done():
                    match = TRYCLOUDFLARE_RE.search(line)
                    if match:
                        found_url.set_result(match.group(0))

    tasks = [
        asyncio.create_task(_drain(proc.stderr)),
        asyncio.create_task(_drain(proc.stdout)),
    ]

    try:
        url = await asyncio.wait_for(found_url, timeout=startup_timeout)
        return url, tasks
    except asyncio.TimeoutError as exc:
        for t in tasks:
            t.cancel()
        details = " | ".join(recent_lines[-5:])
        raise RuntimeError(f"Timed out waiting for cloudflared tunnel URL. {details}".strip()) from exc


async def start_file_share(
    file_path: str | Path,
    timeout_seconds: int = 300,
    one_time: bool = True,
) -> ShareSession:
    """Serve a single file on 127.0.0.1:0 behind a secret path and expose it via cloudflared."""
    path = Path(file_path).resolve()
    if not path.is_file():
        raise FileNotFoundError(f"File not found: {file_path}")
    if shutil.which("cloudflared") is None:
        raise RuntimeError("cloudflared binary not found in PATH")

    sha256 = await asyncio.to_thread(compute_sha256, path)
    size = path.stat().st_size
    token = secrets.token_urlsafe(24)
    expected_path = f"/{token}/{path.name}"
    loop = asyncio.get_running_loop()

    session = ShareSession(
        url="",
        sha256=sha256,
        filename=path.name,
        size=size,
        one_time=one_time,
        timeout_seconds=timeout_seconds,
    )
    lock = threading.Lock()
    consumed = False

    class _SingleFileHandler(BaseHTTPRequestHandler):
        def log_message(self, format: str, *args: Any) -> None:  # noqa: A002
            return

        def _check_access(self) -> bool:
            req_path = unquote(self.path.split("?", 1)[0])
            if req_path != expected_path:
                self.send_error(HTTPStatus.NOT_FOUND, "Not Found")
                return False
            with lock:
                if session.one_time and consumed:
                    self.send_error(HTTPStatus.GONE, "Link already consumed")
                    return False
            return True

        def do_HEAD(self) -> None:  # noqa: N802
            if not self._check_access():
                return
            self.send_response(HTTPStatus.OK)
            self.send_header("Content-Type", "application/octet-stream")
            self.send_header("Content-Length", str(size))
            self.send_header("Content-Disposition", f'attachment; filename="{path.name}"')
            self.end_headers()

        def do_GET(self) -> None:  # noqa: N802
            nonlocal consumed
            if not self._check_access():
                return
            with lock:
                if session.one_time and consumed:
                    self.send_error(HTTPStatus.GONE, "Link already consumed")
                    return
                if session.one_time:
                    consumed = True

            self.send_response(HTTPStatus.OK)
            self.send_header("Content-Type", "application/octet-stream")
            self.send_header("Content-Length", str(size))
            self.send_header("Content-Disposition", f'attachment; filename="{path.name}"')
            self.end_headers()

            with path.open("rb") as fh:
                while True:
                    chunk = fh.read(CHUNK_SIZE)
                    if not chunk:
                        break
                    self.wfile.write(chunk)
            self.wfile.flush()
            session.downloads += 1

            if session.one_time:
                loop.call_soon_threadsafe(lambda: asyncio.create_task(session.close()))

    server = ThreadingHTTPServer(("127.0.0.1", 0), _SingleFileHandler)
    port = server.server_address[1]
    thread = threading.Thread(target=server.serve_forever, daemon=True)
    thread.start()
    session._server = server
    session._server_thread = thread

    try:
        proc = await asyncio.create_subprocess_exec(
            "cloudflared",
            "tunnel",
            "--url",
            f"http://127.0.0.1:{port}",
            stdout=asyncio.subprocess.PIPE,
            stderr=asyncio.subprocess.PIPE,
        )
        session._proc = proc
        base_url, drain_tasks = await _wait_for_tunnel_url(proc)
        session._drain_tasks = drain_tasks
        session.url = f"{base_url}/{token}/{quote(path.name)}"

        if timeout_seconds > 0:
            async def _auto_expire() -> None:
                await asyncio.sleep(timeout_seconds)
                await session.close()

            session._timeout_task = asyncio.create_task(_auto_expire())

        return session
    except Exception:
        await session.close()
        raise


async def download_shared_file(
    url: str,
    dest_path: str | Path,
    expected_sha256: str | None = None,
) -> dict[str, Any]:
    """Stream-download a shared file via httpx and optionally verify its SHA-256."""
    dest = Path(dest_path)
    dest.parent.mkdir(parents=True, exist_ok=True)
    tmp_path = dest.with_name(f".{dest.name}.{secrets.token_hex(6)}.tmp")
    digest = hashlib.sha256()
    total_bytes = 0

    try:
        async with httpx.AsyncClient(follow_redirects=True, timeout=60.0) as client:
            async with client.stream("GET", url) as resp:
                resp.raise_for_status()
                with tmp_path.open("wb") as fh:
                    async for chunk in resp.aiter_bytes(CHUNK_SIZE):
                        fh.write(chunk)
                        digest.update(chunk)
                        total_bytes += len(chunk)

        actual_sha256 = digest.hexdigest()
        if expected_sha256 is not None:
            normalized = expected_sha256.strip().lower()
            if actual_sha256 != normalized:
                raise ValueError(
                    f"SHA-256 mismatch for {url}: expected {normalized}, got {actual_sha256}"
                )

        tmp_path.replace(dest)
        return {
            "path": str(dest),
            "size": total_bytes,
            "sha256": actual_sha256,
            "verified": expected_sha256 is not None,
        }
    except Exception:
        if tmp_path.exists():
            tmp_path.unlink()
        raise
