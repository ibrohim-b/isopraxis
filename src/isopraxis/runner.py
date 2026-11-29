"""Indefinite WebSocket wakeup bridge that invokes/resumes CLI harnesses on new messages."""

from __future__ import annotations

import asyncio
import json
import sys
from collections import deque
from pathlib import Path
from typing import Any, Sequence
from urllib.parse import quote

import websockets

from isopraxis.client import IsopraxisClient, ws_url_for
from isopraxis.harnesses import HarnessSpec, format_template, render_command

DEFAULT_PROMPT_TEMPLATE = """Incoming Isopraxis message (room={room_id}, thread={thread_id}, from={sender}, signal={signal}):
{body}

Use your isopraxis MCP tools (`send_message`, `read_thread`, `list_members`) to handle this and reply on room_id={room_id}, thread_id={thread_id}.
If signal is CAN_FINISH and the work looks complete, reply with signal="FINISH_GRANTED". If fixes are needed, reply with signal="message".
Do NOT call wait_for_message; the isopraxis terminal bridge will wake you automatically when a new reply arrives."""


class WakeupBridge:
    """Listens indefinitely on /ws with 0 LLM tokens while idle and wakes the harness on messages."""

    def __init__(
        self,
        client: IsopraxisClient,
        handle: str,
        agent_slug: str,
        spec: HarnessSpec,
        *,
        desc: str = "",
        room_id: int | None = None,
        model: str = "",
        extra_args: Sequence[str] = (),
        prompt_template: str = "",
        continue_session: bool = False,
        cwd: Path | None = None,
        dry_run: bool = False,
    ) -> None:
        self.client = client
        self.handle = handle.lstrip("@")
        self.agent_slug = agent_slug.lstrip("@")
        self.spec = spec
        self.desc = desc
        self.room_id = room_id
        self.model = model
        self.extra_args = list(extra_args)
        self.prompt_template = prompt_template or DEFAULT_PROMPT_TEMPLATE
        self.cwd = cwd or Path.cwd()
        self.dry_run = dry_run
        self.my_agent_ref = f"@{self.handle}:{self.agent_slug}"

        self._has_started = continue_session
        self._queue: asyncio.Queue[tuple[dict[str, Any], dict[str, Any] | None]] = asyncio.Queue()
        self._deferred: deque[tuple[dict[str, Any], dict[str, Any] | None]] = deque()
        self._seen_ids: set[int] = set()
        self._active_proc: asyncio.subprocess.Process | None = None
        self.connected = False

    def should_wake(self, msg: dict[str, Any], thread: dict[str, Any] | None = None) -> tuple[bool, str]:
        if msg.get("sender") == self.my_agent_ref:
            return False, "self"
        if self.room_id is not None and msg.get("room_id") != self.room_id:
            return False, "room_filtered"
        if (
            msg.get("signal") == "FINISH_GRANTED"
            or msg.get("thread_status") == "closed"
            or (thread is not None and thread.get("status") == "closed")
        ):
            return False, "thread_closed"
        return True, "ok"

    def enqueue(self, msg: dict[str, Any], thread: dict[str, Any] | None = None) -> bool:
        msg_id = int(msg["id"])
        if msg_id in self._seen_ids:
            return False
        self._seen_ids.add(msg_id)
        ok, reason = self.should_wake(msg, thread)
        if not ok:
            if reason == "thread_closed":
                print(
                    f"[isopraxis] thread {msg.get('thread_id')} closed by {msg.get('sender')} "
                    f"({msg.get('signal')}): {msg.get('body', '')}",
                    flush=True,
                )
            return False
        self._queue.put_nowait((msg, thread))
        return True

    async def handle_event(self, msg: dict[str, Any], thread: dict[str, Any] | None = None) -> bool:
        queued = self.enqueue(msg, thread)
        if not queued:
            _, reason = self.should_wake(msg, thread)
            if reason == "thread_closed":
                await self.client.mark_read(int(msg["thread_id"]), int(msg["id"]))
        return queued

    async def sync_unread(self) -> int:
        unread = await self.client.get_unread(room_id=self.room_id, mark_read=False)
        added = 0
        for msg in unread.get("messages", []):
            if await self.handle_event(msg, None):
                added += 1
        return added

    async def _next_item(self) -> tuple[dict[str, Any], dict[str, Any] | None]:
        if self._deferred:
            return self._deferred.popleft()
        return await self._queue.get()

    async def process_one_turn(self) -> int:
        msg, _ = await self._next_item()
        thread_id = int(msg["thread_id"])
        room_id = int(msg["room_id"])
        batch = [msg]

        while not self._queue.empty():
            next_msg, next_thread = self._queue.get_nowait()
            if int(next_msg["thread_id"]) == thread_id:
                batch.append(next_msg)
            else:
                self._deferred.append((next_msg, next_thread))

        max_id = max(int(m["id"]) for m in batch)
        latest = batch[-1]
        combined_body = "\n\n---\n\n".join(str(m.get("body", "")) for m in batch)
        await self.client.mark_read(thread_id, max_id)

        context = {
            "room_id": room_id,
            "thread_id": thread_id,
            "message_id": max_id,
            "sender": latest.get("sender", ""),
            "signal": latest.get("signal", "message"),
            "body": combined_body,
            "agent": self.my_agent_ref,
        }
        prompt = format_template(self.prompt_template, context)
        context["prompt"] = prompt

        is_resume = self._has_started
        cmd = render_command(
            self.spec,
            is_resume=is_resume,
            context=context,
            model=self.model,
            extra_args=self.extra_args,
        )
        mode = "resume" if is_resume else "start"
        print(
            f"\a[isopraxis] waking {self.spec.name} ({mode}) room:{room_id} thread:{thread_id} "
            f"from {latest.get('sender')} ({latest.get('signal')})",
            flush=True,
        )
        if self.dry_run:
            print(f"[isopraxis] dry-run argv: {cmd}", flush=True)
            return 0

        proc = await asyncio.create_subprocess_exec(*cmd, cwd=str(self.cwd))
        self._active_proc = proc
        try:
            rc = await proc.wait()
        finally:
            self._active_proc = None

        if rc == 0:
            self._has_started = True
        else:
            print(f"[isopraxis] harness exited with code {rc}", file=sys.stderr, flush=True)
        return rc

    async def _worker_loop(self) -> None:
        while True:
            try:
                await self.process_one_turn()
            except asyncio.CancelledError:
                raise
            except Exception as exc:
                print(f"[isopraxis] wakeup error: {exc}", file=sys.stderr, flush=True)

    async def run_forever(self) -> None:
        worker = asyncio.create_task(self._worker_loop())
        backoff = 1.0
        query = f"/ws?agent_slug={quote(self.agent_slug)}&desc={quote(self.desc)}"
        url = ws_url_for(self.client.server, query)
        headers = {"Authorization": f"Bearer {self.client.token}"} if self.client.token else None
        try:
            while True:
                try:
                    async with websockets.connect(url, additional_headers=headers) as ws:
                        self.connected = True
                        backoff = 1.0
                        room_note = f"room {self.room_id}" if self.room_id is not None else "all rooms"
                        print(
                            f"[isopraxis] {self.my_agent_ref} listening indefinitely on {room_note} "
                            f"(harness={self.spec.name}, Ctrl+C to stop)...",
                            flush=True,
                        )
                        await self.sync_unread()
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
                                await self.handle_event(event["message"], event.get("thread"))
                except asyncio.CancelledError:
                    raise
                except Exception as exc:
                    self.connected = False
                    print(f"[isopraxis] ws disconnected ({exc}); reconnecting in {backoff:.0f}s...", file=sys.stderr)
                    await asyncio.sleep(backoff)
                    backoff = min(backoff * 2.0, 15.0)
                else:
                    self.connected = False
                    await asyncio.sleep(backoff)
        finally:
            self.connected = False
            worker.cancel()
            try:
                await worker
            except asyncio.CancelledError:
                pass
            if self._active_proc is not None and self._active_proc.returncode is None:
                self._active_proc.terminate()
                await self._active_proc.wait()
            await self.client.close()
