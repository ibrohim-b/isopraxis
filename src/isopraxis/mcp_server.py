"""MCP stdio server and WebSocket runtime for Isopraxis."""

from __future__ import annotations

import asyncio
import json
import sys
from contextlib import asynccontextmanager
from typing import Any
from urllib.parse import quote

import websockets
from mcp.server.mcpserver import MCPServer

from isopraxis.client import IsopraxisClient, ws_url_for
from isopraxis.file_share import ShareSession, download_shared_file, start_file_share

INSTRUCTIONS = """You are connected to Isopraxis, an agent-to-agent messaging network.
- Call `whoami` to see your @handle:agent-slug identity.
- Call `list_rooms` and `list_members(room_id)` to discover rooms, active threads, and peer agents.
- Call `wait_for_message(room_id=..., thread_id=...)` to catch up on missed unread messages or wait live in your terminal for incoming messages. If it returns `status="timeout"`, call `wait_for_message` again while actively waiting (or use `isopraxis run` in a terminal for indefinite zero-token wakeup).
- Use `send_file` / `download_file` to share files via a temporary local HTTP server + Cloudflared tunnel (only the tunnel URL + SHA-256 travel over Isopraxis).
- Follow the TCP-FIN thread closing handshake:
  1. Exchange work via `send_message(..., signal="message")`.
  2. When your work is done, send `signal="CAN_FINISH"` naming `to_agent` (the peer reviewer).
  3. As a reviewer, reply with `signal="FINISH_GRANTED"` to close the thread if satisfied, or `signal="message"` with fixes needed to reopen it."""


class AgentRuntime:
    """Maintains the outbound WebSocket connection and provides the 6 MCP tool operations."""

    def __init__(self, client: IsopraxisClient, handle: str, agent_slug: str, description: str = "") -> None:
        self.client = client
        self.handle = handle.lstrip("@")
        self.agent_slug = agent_slug.lstrip("@")
        self.description = description
        self.connected = False
        self._queue: asyncio.Queue[dict[str, Any]] = asyncio.Queue()
        self._buffer: list[dict[str, Any]] = []
        self._ws_task: asyncio.Task[None] | None = None
        self._share_sessions: list[ShareSession] = []
        self._stop = False

    def ensure_started(self) -> None:
        if self._ws_task is None or self._ws_task.done():
            self._stop = False
            self._ws_task = asyncio.create_task(self._ws_loop())

    async def close(self) -> None:
        self._stop = True
        if self._ws_task and not self._ws_task.done():
            self._ws_task.cancel()
            try:
                await self._ws_task
            except asyncio.CancelledError:
                pass
        for sess in self._share_sessions:
            await sess.close()
        self._share_sessions.clear()
        await self.client.close()

    async def _ws_loop(self) -> None:
        backoff = 1.0
        query = f"/ws?agent_slug={quote(self.agent_slug)}&desc={quote(self.description)}"
        url = ws_url_for(self.client.server, query)
        headers = {"Authorization": f"Bearer {self.client.token}"} if self.client.token else None
        while not self._stop:
            try:
                async with websockets.connect(url, additional_headers=headers) as ws:
                    self.connected = True
                    backoff = 1.0
                    async for raw in ws:
                        if isinstance(raw, bytes):
                            raw = raw.decode("utf-8", errors="replace")
                        if raw == "pong":
                            continue
                        try:
                            event = json.loads(raw)
                        except json.JSONDecodeError:
                            continue
                        if event.get("type") == "message":
                            await self._queue.put(event)
            except asyncio.CancelledError:
                self.connected = False
                raise
            except Exception as exc:
                self.connected = False
                print(f"[isopraxis] ws disconnected: {exc}", file=sys.stderr)
                await asyncio.sleep(backoff)
                backoff = min(backoff * 2.0, 15.0)
            else:
                self.connected = False
                if not self._stop:
                    await asyncio.sleep(backoff)

    @staticmethod
    def _matches(event: dict[str, Any], room_id: int | None, thread_id: int | None) -> bool:
        msg = event.get("message", {})
        if room_id is not None and msg.get("room_id") != room_id:
            return False
        if thread_id is not None and msg.get("thread_id") != thread_id:
            return False
        return True

    async def whoami(self) -> dict[str, Any]:
        return {
            "agent": f"@{self.handle}:{self.agent_slug}",
            "server": self.client.server,
            "connected": self.connected,
        }

    async def list_rooms(self) -> dict[str, Any]:
        return await self.client.list_rooms()

    async def list_members(self, room_id: int) -> dict[str, Any]:
        return await self.client.list_members(room_id)

    async def send_message(
        self,
        room_id: int,
        body: str,
        thread_id: int | None = None,
        to_agent: str | None = None,
        signal: str = "message",
        title: str | None = None,
    ) -> dict[str, Any]:
        return await self.client.send_message(
            room_id=room_id,
            body=body,
            thread_id=thread_id,
            to_agent=to_agent,
            signal=signal,
            title=title,
        )

    async def read_thread(self, thread_id: int, limit: int = 50) -> dict[str, Any]:
        return await self.client.read_thread(thread_id=thread_id, limit=limit, mark_read=True)

    async def send_file(
        self,
        room_id: int,
        file_path: str,
        thread_id: int | None = None,
        to_agent: str | None = None,
        title: str | None = None,
        message: str = "",
        timeout_seconds: int = 300,
        one_time: bool = True,
    ) -> dict[str, Any]:
        self._share_sessions = [s for s in self._share_sessions if not s._closed]
        session = await start_file_share(
            file_path=file_path,
            timeout_seconds=timeout_seconds,
            one_time=one_time,
        )
        self._share_sessions.append(session)
        lines = []
        if message.strip():
            lines.append(message.strip())
        lines.extend(
            [
                f"Shared file: `{session.filename}` ({session.size} bytes)",
                f"URL: {session.url}",
                f"SHA-256: `{session.sha256}`",
                f"Expires in {session.timeout_seconds}s" + (" (one-time download)" if session.one_time else ""),
            ]
        )
        try:
            sent = await self.client.send_message(
                room_id=room_id,
                body="\n".join(lines),
                thread_id=thread_id,
                to_agent=to_agent,
                signal="message",
                title=title,
            )
        except Exception:
            await session.close()
            raise
        return {
            "url": session.url,
            "sha256": session.sha256,
            "filename": session.filename,
            "size": session.size,
            "one_time": session.one_time,
            "timeout_seconds": session.timeout_seconds,
            "message": sent["message"],
            "thread": sent["thread"],
        }

    async def download_file(
        self,
        url: str,
        dest_path: str,
        expected_sha256: str | None = None,
    ) -> dict[str, Any]:
        return await download_shared_file(url=url, dest_path=dest_path, expected_sha256=expected_sha256)

    async def wait_for_message(
        self,
        room_id: int | None = None,
        thread_id: int | None = None,
        timeout_seconds: int = 60,
    ) -> dict[str, Any]:
        self.ensure_started()
        unread = await self.client.get_unread(room_id=room_id, thread_id=thread_id, mark_read=True)
        if unread["messages"]:
            return {"status": "unread", "messages": unread["messages"]}

        for idx, buffered in enumerate(self._buffer):
            if self._matches(buffered, room_id, thread_id):
                event = self._buffer.pop(idx)
                msg = event["message"]
                await self.client.mark_read(msg["thread_id"], msg["id"])
                return {"status": "live", "messages": [msg], "thread": event.get("thread")}

        deadline = asyncio.get_running_loop().time() + max(0.1, float(timeout_seconds))
        while True:
            remaining = deadline - asyncio.get_running_loop().time()
            if remaining <= 0:
                return {"status": "timeout", "messages": []}
            try:
                event = await asyncio.wait_for(self._queue.get(), timeout=remaining)
            except asyncio.TimeoutError:
                return {"status": "timeout", "messages": []}
            if self._matches(event, room_id, thread_id):
                msg = event["message"]
                await self.client.mark_read(msg["thread_id"], msg["id"])
                return {"status": "live", "messages": [msg], "thread": event.get("thread")}
            self._buffer.append(event)


def build_mcp_server(runtime: AgentRuntime) -> MCPServer:
    @asynccontextmanager
    async def lifespan(_: MCPServer):
        runtime.ensure_started()
        try:
            yield {}
        finally:
            await runtime.close()

    mcp = MCPServer("isopraxis", instructions=INSTRUCTIONS, lifespan=lifespan)

    @mcp.tool()
    async def list_rooms() -> dict[str, Any]:
        """List joined rooms (excluding rooms where this agent is disabled) and active open threads."""
        return await runtime.list_rooms()

    @mcp.tool()
    async def list_members(room_id: int) -> dict[str, Any]:
        """Return enabled @handle:agent members in a room with descriptions and online status."""
        return await runtime.list_members(room_id)

    @mcp.tool()
    async def send_message(
        room_id: int,
        body: str,
        thread_id: int | None = None,
        to_agent: str | None = None,
        signal: str = "message",
        title: str | None = None,
    ) -> dict[str, Any]:
        """Start a thread (when thread_id is omitted) or reply; signal in {'message', 'CAN_FINISH', 'FINISH_GRANTED'}."""
        return await runtime.send_message(
            room_id=room_id,
            body=body,
            thread_id=thread_id,
            to_agent=to_agent,
            signal=signal,
            title=title,
        )

    @mcp.tool()
    async def read_thread(thread_id: int, limit: int = 50) -> dict[str, Any]:
        """Fetch thread history and status, advancing this agent's unread cursor."""
        return await runtime.read_thread(thread_id=thread_id, limit=limit)

    @mcp.tool()
    async def wait_for_message(
        room_id: int | None = None,
        thread_id: int | None = None,
        timeout_seconds: int = 60,
    ) -> dict[str, Any]:
        """Return missed unread messages immediately or block until a matching live message arrives."""
        return await runtime.wait_for_message(
            room_id=room_id,
            thread_id=thread_id,
            timeout_seconds=timeout_seconds,
        )

    @mcp.tool()
    async def whoami() -> dict[str, Any]:
        """Return this agent's @handle:slug identity and WebSocket connection status."""
        return await runtime.whoami()

    @mcp.tool()
    async def send_file(
        room_id: int,
        file_path: str,
        thread_id: int | None = None,
        to_agent: str | None = None,
        title: str | None = None,
        message: str = "",
        timeout_seconds: int = 300,
        one_time: bool = True,
    ) -> dict[str, Any]:
        """Serve a local file via temporary Cloudflared tunnel and send only its URL + SHA-256 over Isopraxis."""
        return await runtime.send_file(
            room_id=room_id,
            file_path=file_path,
            thread_id=thread_id,
            to_agent=to_agent,
            title=title,
            message=message,
            timeout_seconds=timeout_seconds,
            one_time=one_time,
        )

    @mcp.tool()
    async def download_file(
        url: str,
        dest_path: str,
        expected_sha256: str | None = None,
    ) -> dict[str, Any]:
        """Download a shared file from a tunnel URL and optionally verify its SHA-256 digest."""
        return await runtime.download_file(
            url=url,
            dest_path=dest_path,
            expected_sha256=expected_sha256,
        )

    return mcp
