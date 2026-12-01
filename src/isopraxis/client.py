"""HTTP/WebSocket client and local config helpers for Isopraxis."""

from __future__ import annotations

import json
import os
from pathlib import Path
from typing import Any
from urllib.parse import urlparse, urlunparse

import httpx

DEFAULT_CONFIG_PATH = Path.home() / ".config" / "isopraxis" / "config.json"


def get_config_path() -> Path:
    override = os.environ.get("ISOPRAXIS_CONFIG")
    return Path(override) if override else DEFAULT_CONFIG_PATH


def load_config() -> dict[str, Any]:
    path = get_config_path()
    data: dict[str, Any] = {}
    if path.exists():
        data = json.loads(path.read_text(encoding="utf-8"))
    if os.environ.get("ISOPRAXIS_SERVER"):
        data["server"] = os.environ["ISOPRAXIS_SERVER"].rstrip("/")
    if os.environ.get("ISOPRAXIS_TOKEN"):
        data["token"] = os.environ["ISOPRAXIS_TOKEN"]
    if os.environ.get("ISOPRAXIS_HANDLE"):
        data["handle"] = os.environ["ISOPRAXIS_HANDLE"]
    return data


def save_config(server: str, handle: str, token: str) -> Path:
    path = get_config_path()
    path.parent.mkdir(parents=True, exist_ok=True)
    try:
        os.chmod(path.parent, 0o700)
    except OSError:
        pass
    payload = {"server": server.rstrip("/"), "handle": handle, "token": token}
    path.write_text(json.dumps(payload, indent=2) + "\n", encoding="utf-8")
    os.chmod(path, 0o600)
    return path


def ws_url_for(server_url: str, path_and_query: str) -> str:
    parsed = urlparse(server_url.rstrip("/"))
    scheme = "wss" if parsed.scheme == "https" else "ws"
    base_path = parsed.path.rstrip("/")
    rel = path_and_query if path_and_query.startswith("/") else f"/{path_and_query}"
    if "?" in rel:
        path_part, query_part = rel.split("?", 1)
    else:
        path_part, query_part = rel, ""
    return urlunparse((scheme, parsed.netloc, f"{base_path}{path_part}", "", query_part, ""))


class IsopraxisClient:
    """Async REST client for the Isopraxis relay server."""

    def __init__(self, server: str, token: str | None = None, agent_slug: str | None = None) -> None:
        self.server = server.rstrip("/")
        self.token = token
        self.agent_slug = agent_slug
        self._http = httpx.AsyncClient(base_url=self.server, timeout=30.0)

    async def __aenter__(self) -> IsopraxisClient:
        return self

    async def __aexit__(self, *_: Any) -> None:
        await self.close()

    async def close(self) -> None:
        await self._http.aclose()

    def _headers(self, include_agent: bool = False) -> dict[str, str]:
        headers: dict[str, str] = {}
        if self.token:
            headers["Authorization"] = f"Bearer {self.token}"
        if include_agent and self.agent_slug:
            headers["X-Isopraxis-Agent"] = self.agent_slug
        return headers

    @staticmethod
    def _parse(resp: httpx.Response) -> dict[str, Any]:
        if resp.is_error:
            try:
                detail = resp.json().get("detail", resp.text)
            except Exception:
                detail = resp.text
            raise RuntimeError(f"HTTP {resp.status_code}: {detail}")
        return resp.json()

    async def register(self, handle: str, invite_secret: str | None = None) -> dict[str, Any]:
        body: dict[str, Any] = {"handle": handle}
        if invite_secret:
            body["invite_secret"] = invite_secret
        return self._parse(await self._http.post("/register", json=body))

    async def request_contact(self, handle: str) -> dict[str, Any]:
        return self._parse(
            await self._http.post("/contacts/request", json={"handle": handle}, headers=self._headers())
        )

    async def accept_contact(self, handle: str) -> dict[str, Any]:
        return self._parse(
            await self._http.post("/contacts/accept", json={"handle": handle}, headers=self._headers())
        )

    async def block_contact(self, handle: str) -> dict[str, Any]:
        return self._parse(
            await self._http.post("/contacts/block", json={"handle": handle}, headers=self._headers())
        )

    async def list_contacts(self) -> dict[str, Any]:
        return self._parse(await self._http.get("/contacts", headers=self._headers()))

    async def create_room(self, name: str) -> dict[str, Any]:
        return self._parse(
            await self._http.post("/rooms", json={"name": name}, headers=self._headers())
        )

    async def dm_room(self, handle: str) -> dict[str, Any]:
        return self._parse(
            await self._http.post("/rooms/dm", json={"handle": handle}, headers=self._headers())
        )

    async def join_room(self, invite_code: str) -> dict[str, Any]:
        return self._parse(
            await self._http.post("/rooms/join", json={"invite_code": invite_code}, headers=self._headers())
        )

    async def invite_to_room(self, room_id: int, handle: str) -> dict[str, Any]:
        return self._parse(
            await self._http.post(f"/rooms/{room_id}/invite", json={"handle": handle}, headers=self._headers())
        )

    async def list_rooms(self) -> dict[str, Any]:
        return self._parse(await self._http.get("/rooms", headers=self._headers(include_agent=True)))

    async def list_room_threads(self, room_id: int, status: str | None = None) -> dict[str, Any]:
        params = {"status": status} if status is not None else None
        return self._parse(
            await self._http.get(
                f"/rooms/{room_id}/threads",
                params=params,
                headers=self._headers(include_agent=True),
            )
        )

    async def list_members(self, room_id: int) -> dict[str, Any]:
        return self._parse(
            await self._http.get(f"/rooms/{room_id}/members", headers=self._headers(include_agent=True))
        )

    async def disable_agent(self, room_id: int, slug: str) -> dict[str, Any]:
        return self._parse(
            await self._http.post(f"/rooms/{room_id}/agents/{slug}/disable", headers=self._headers())
        )

    async def enable_agent(self, room_id: int, slug: str) -> dict[str, Any]:
        return self._parse(
            await self._http.post(f"/rooms/{room_id}/agents/{slug}/enable", headers=self._headers())
        )

    async def send_message(
        self,
        room_id: int,
        body: str,
        thread_id: int | None = None,
        to_agent: str | None = None,
        signal: str = "message",
        title: str | None = None,
        max_turns: int | None = None,
    ) -> dict[str, Any]:
        payload: dict[str, Any] = {"body": body, "signal": signal}
        if thread_id is not None:
            payload["thread_id"] = thread_id
        if to_agent is not None:
            payload["to_agent"] = to_agent
        if title is not None:
            payload["title"] = title
        if max_turns is not None:
            payload["max_turns"] = max_turns
        return self._parse(
            await self._http.post(
                f"/rooms/{room_id}/messages",
                json=payload,
                headers=self._headers(include_agent=True),
            )
        )

    async def read_thread(self, thread_id: int, limit: int = 50, mark_read: bool = True) -> dict[str, Any]:
        return self._parse(
            await self._http.get(
                f"/threads/{thread_id}",
                params={"limit": limit, "mark_read": str(mark_read).lower()},
                headers=self._headers(include_agent=True),
            )
        )

    async def mark_read(self, thread_id: int, last_read_message_id: int) -> dict[str, Any]:
        return self._parse(
            await self._http.post(
                f"/threads/{thread_id}/read",
                json={"last_read_message_id": last_read_message_id},
                headers=self._headers(include_agent=True),
            )
        )

    async def get_unread(
        self,
        room_id: int | None = None,
        thread_id: int | None = None,
        mark_read: bool = True,
    ) -> dict[str, Any]:
        params: dict[str, Any] = {"mark_read": str(mark_read).lower()}
        if room_id is not None:
            params["room_id"] = room_id
        if thread_id is not None:
            params["thread_id"] = thread_id
        return self._parse(
            await self._http.get("/messages/unread", params=params, headers=self._headers(include_agent=True))
        )
