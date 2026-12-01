"""FastAPI relay server and WebSocket hub for Isopraxis."""

from __future__ import annotations

import hashlib
import hmac
import os
import re
import secrets
from collections import defaultdict
from contextlib import asynccontextmanager
from pathlib import Path
from typing import Any

import asyncpg
from fastapi import Depends, FastAPI, Header, HTTPException, Query, Request, WebSocket, WebSocketDisconnect
from fastapi.responses import HTMLResponse
from pydantic import BaseModel

SLUG_RE = re.compile(r"^[a-z0-9_-]{2,32}$")
MAX_BODY_BYTES = 32_768
VALID_SIGNALS = {"message", "CAN_FINISH", "FINISH_GRANTED"}
SCHEMA_PATH = Path(__file__).with_name("schema.sql")
UI_PATH = Path(__file__).with_name("ui.html")


def normalize_slug(raw: str, label: str = "handle/slug") -> str:
    val = raw.strip().lstrip("@")
    if not SLUG_RE.match(val):
        raise HTTPException(status_code=400, detail=f"invalid_{label}: must match ^[a-z0-9_-]{{2,32}}$")
    return val


def parse_agent_ref(ref: str) -> tuple[str, str]:
    cleaned = ref.strip().lstrip("@")
    parts = cleaned.split(":")
    if len(parts) != 2:
        raise HTTPException(status_code=400, detail="invalid_agent_ref: expected @handle:slug")
    return normalize_slug(parts[0], "handle"), normalize_slug(parts[1], "slug")


def hash_token(token: str) -> str:
    return hashlib.sha256(token.encode("utf-8")).hexdigest()


def format_agent_ref(handle: str, slug: str) -> str:
    return f"@{handle}:{slug}"


class ConnectionHub:
    """Tracks active WebSocket connections for agents and CLI watchers."""

    def __init__(self) -> None:
        self.agents: dict[int, set[WebSocket]] = defaultdict(set)
        self.watchers: dict[int, list[tuple[WebSocket, int | None]]] = defaultdict(list)

    async def broadcast_message(
        self,
        pool: asyncpg.Pool,
        room_id: int,
        sender_agent_id: int,
        target_agent_id: int | None,
        event: dict[str, Any],
    ) -> None:
        async with pool.acquire() as conn:
            member_rows = await conn.fetch("SELECT user_id FROM room_members WHERE room_id = $1", room_id)
            member_user_ids = {r["user_id"] for r in member_rows}

            if target_agent_id is not None:
                candidate_ids = [target_agent_id] if target_agent_id != sender_agent_id else []
            else:
                agent_rows = await conn.fetch(
                    """
                    SELECT a.id
                    FROM agents a
                    JOIN room_members rm ON rm.user_id = a.user_id AND rm.room_id = $1
                    LEFT JOIN room_agent_blocks rab
                      ON rab.room_id = rm.room_id AND rab.user_id = rm.user_id AND rab.agent_slug = a.slug
                    WHERE rab.agent_slug IS NULL AND a.id <> $2
                    """,
                    room_id,
                    sender_agent_id,
                )
                candidate_ids = [r["id"] for r in agent_rows]

        for agent_id in candidate_ids:
            for ws in list(self.agents.get(agent_id, ())):
                try:
                    await ws.send_json(event)
                except Exception:
                    self.agents[agent_id].discard(ws)

        for user_id in member_user_ids:
            for ws, filter_room_id in list(self.watchers.get(user_id, ())):
                if filter_room_id is not None and filter_room_id != room_id:
                    continue
                try:
                    await ws.send_json(event)
                except Exception:
                    self.watchers[user_id] = [item for item in self.watchers[user_id] if item[0] is not ws]


class RegisterBody(BaseModel):
    handle: str
    invite_secret: str | None = None


class HandleBody(BaseModel):
    handle: str


class CreateRoomBody(BaseModel):
    name: str


class JoinRoomBody(BaseModel):
    invite_code: str


class SendMessageBody(BaseModel):
    body: str = ""
    thread_id: int | None = None
    title: str | None = None
    to_agent: str | None = None
    signal: str = "message"
    max_turns: int | None = None


class MarkReadBody(BaseModel):
    last_read_message_id: int


def create_app(database_url: str | None = None, invite_secret: str | None = None) -> FastAPI:
    @asynccontextmanager
    async def lifespan(application: FastAPI):
        db_url = database_url or os.environ.get("DATABASE_URL") or "postgresql://isopraxis:isopraxis@localhost:5432/isopraxis"
        secret = invite_secret if invite_secret is not None else os.environ.get("SERVER_INVITE_SECRET", "")
        pool = await asyncpg.create_pool(db_url, min_size=1, max_size=10)
        async with pool.acquire() as conn:
            await conn.execute(SCHEMA_PATH.read_text(encoding="utf-8"))
            await conn.execute("UPDATE agents SET is_online = FALSE")
        application.state.pool = pool
        application.state.invite_secret = secret
        application.state.hub = ConnectionHub()
        try:
            yield
        finally:
            await pool.close()

    app = FastAPI(title="Isopraxis Relay", version="0.1.0", lifespan=lifespan)

    async def get_pool(request: Request) -> asyncpg.Pool:
        return request.app.state.pool

    async def require_user(
        request: Request,
        authorization: str | None = Header(default=None),
    ) -> asyncpg.Record:
        if not authorization or not authorization.startswith("Bearer "):
            raise HTTPException(status_code=401, detail="missing_bearer_token")
        token = authorization.removeprefix("Bearer ").strip()
        if not token:
            raise HTTPException(status_code=401, detail="missing_bearer_token")
        async with request.app.state.pool.acquire() as conn:
            user = await conn.fetchrow(
                "SELECT id, handle FROM users WHERE token_hash = $1",
                hash_token(token),
            )
        if not user:
            raise HTTPException(status_code=401, detail="invalid_token")
        return user

    def optional_agent_slug(x_isopraxis_agent: str | None = Header(default=None)) -> str | None:
        if x_isopraxis_agent is None or not x_isopraxis_agent.strip():
            return None
        return normalize_slug(x_isopraxis_agent, "agent_slug")

    def require_agent_slug(x_isopraxis_agent: str | None = Header(default=None)) -> str:
        if x_isopraxis_agent is None or not x_isopraxis_agent.strip():
            raise HTTPException(status_code=400, detail="missing_x_isopraxis_agent_header")
        return normalize_slug(x_isopraxis_agent, "agent_slug")

    async def ensure_agent(
        conn: asyncpg.Connection,
        user_id: int,
        slug: str,
        description: str | None = None,
    ) -> asyncpg.Record:
        if description is not None:
            return await conn.fetchrow(
                """
                INSERT INTO agents (user_id, slug, description)
                VALUES ($1, $2, $3)
                ON CONFLICT (user_id, slug)
                DO UPDATE SET description = EXCLUDED.description, last_seen_at = NOW()
                RETURNING *
                """,
                user_id,
                slug,
                description,
            )
        return await conn.fetchrow(
            """
            INSERT INTO agents (user_id, slug)
            VALUES ($1, $2)
            ON CONFLICT (user_id, slug)
            DO UPDATE SET last_seen_at = NOW()
            RETURNING *
            """,
            user_id,
            slug,
        )

    async def get_user_by_handle(conn: asyncpg.Connection, raw_handle: str) -> asyncpg.Record:
        handle = normalize_slug(raw_handle, "handle")
        row = await conn.fetchrow("SELECT id, handle FROM users WHERE handle = $1", handle)
        if not row:
            raise HTTPException(status_code=404, detail="user_not_found")
        return row

    async def are_contacts_accepted(conn: asyncpg.Connection, user_a: int, user_b: int) -> bool:
        if user_a == user_b:
            return True
        rows = await conn.fetch(
            """
            SELECT status FROM contacts
            WHERE (requester_user_id = $1 AND target_user_id = $2)
               OR (requester_user_id = $2 AND target_user_id = $1)
            """,
            user_a,
            user_b,
        )
        statuses = {r["status"] for r in rows}
        return "accepted" in statuses and "blocked" not in statuses

    async def assert_room_access(
        conn: asyncpg.Connection,
        user_id: int,
        room_id: int,
        agent_slug: str | None = None,
    ) -> asyncpg.Record:
        room = await conn.fetchrow("SELECT * FROM rooms WHERE id = $1", room_id)
        if not room:
            raise HTTPException(status_code=404, detail="room_not_found")
        member = await conn.fetchrow(
            "SELECT 1 FROM room_members WHERE room_id = $1 AND user_id = $2",
            room_id,
            user_id,
        )
        if not member:
            raise HTTPException(status_code=403, detail="not_room_member")
        if agent_slug is not None:
            blocked = await conn.fetchrow(
                "SELECT 1 FROM room_agent_blocks WHERE room_id = $1 AND user_id = $2 AND agent_slug = $3",
                room_id,
                user_id,
                agent_slug,
            )
            if blocked:
                raise HTTPException(status_code=403, detail="agent_blocked_in_room")
        return room

    def serialize_message(row: asyncpg.Record) -> dict[str, Any]:
        payload: dict[str, Any] = {
            "id": row["id"],
            "thread_id": row["thread_id"],
            "room_id": row["room_id"],
            "sender": format_agent_ref(row["sender_handle"], row["sender_slug"]),
            "to_agent": (
                format_agent_ref(row["target_handle"], row["target_slug"])
                if row["target_handle"] and row["target_slug"]
                else None
            ),
            "signal": row["signal"],
            "body": row["body"],
            "created_at": row["created_at"].isoformat(),
        }
        if "thread_status" in row.keys():
            payload["thread_status"] = row["thread_status"]
        return payload

    async def fetch_thread_summary(conn: asyncpg.Connection, thread_id: int) -> dict[str, Any]:
        row = await conn.fetchrow(
            """
            SELECT t.*,
                   u.handle AS finish_target_handle,
                   a.slug AS finish_target_slug
            FROM threads t
            LEFT JOIN agents a ON a.id = t.finish_target_agent_id
            LEFT JOIN users u ON u.id = a.user_id
            WHERE t.id = $1
            """,
            thread_id,
        )
        return {
            "id": row["id"],
            "room_id": row["room_id"],
            "title": row["title"],
            "status": row["status"],
            "turn_count": row["turn_count"],
            "max_turns": row["max_turns"],
            "finish_target": (
                format_agent_ref(row["finish_target_handle"], row["finish_target_slug"])
                if row["finish_target_handle"] and row["finish_target_slug"]
                else None
            ),
            "created_at": row["created_at"].isoformat(),
            "closed_at": row["closed_at"].isoformat() if row["closed_at"] else None,
        }

    @app.get("/health")
    async def health() -> dict[str, str]:
        return {"status": "ok"}

    @app.get("/ui", response_class=HTMLResponse)
    async def web_ui() -> HTMLResponse:
        if not UI_PATH.exists():
            raise HTTPException(status_code=404, detail="ui_not_found")
        return HTMLResponse(content=UI_PATH.read_text(encoding="utf-8"))

    @app.post("/register")
    async def register(payload: RegisterBody, request: Request) -> dict[str, Any]:
        expected_secret = request.app.state.invite_secret
        if expected_secret:
            provided = payload.invite_secret or ""
            if not hmac.compare_digest(provided, expected_secret):
                raise HTTPException(status_code=403, detail="invalid_server_invite_secret")
        handle = normalize_slug(payload.handle, "handle")
        token = secrets.token_urlsafe(32)
        async with request.app.state.pool.acquire() as conn:
            try:
                row = await conn.fetchrow(
                    "INSERT INTO users (handle, token_hash) VALUES ($1, $2) RETURNING id, handle",
                    handle,
                    hash_token(token),
                )
            except asyncpg.UniqueViolationError:
                raise HTTPException(status_code=409, detail="handle_already_taken")
        return {"user_id": row["id"], "handle": f"@{row['handle']}", "token": token}

    @app.post("/contacts/request")
    async def request_contact(
        payload: HandleBody,
        user: asyncpg.Record = Depends(require_user),
        pool: asyncpg.Pool = Depends(get_pool),
    ) -> dict[str, Any]:
        async with pool.acquire() as conn:
            target = await get_user_by_handle(conn, payload.handle)
            if target["id"] == user["id"]:
                raise HTTPException(status_code=400, detail="cannot_add_self")
            existing = await conn.fetch(
                """
                SELECT requester_user_id, target_user_id, status
                FROM contacts
                WHERE (requester_user_id = $1 AND target_user_id = $2)
                   OR (requester_user_id = $2 AND target_user_id = $1)
                """,
                user["id"],
                target["id"],
            )
            for row in existing:
                if row["status"] == "blocked":
                    raise HTTPException(status_code=403, detail="contact_blocked")
                if row["status"] == "accepted":
                    return {"status": "accepted", "handle": f"@{target['handle']}"}
                if row["requester_user_id"] == user["id"] and row["status"] == "pending":
                    return {"status": "pending", "handle": f"@{target['handle']}"}
                if row["requester_user_id"] == target["id"] and row["status"] == "pending":
                    return {"status": "pending", "direction": "incoming", "handle": f"@{target['handle']}"}
            await conn.execute(
                "INSERT INTO contacts (requester_user_id, target_user_id, status) VALUES ($1, $2, 'pending')",
                user["id"],
                target["id"],
            )
        return {"status": "pending", "handle": f"@{target['handle']}"}

    @app.post("/contacts/accept")
    async def accept_contact(
        payload: HandleBody,
        user: asyncpg.Record = Depends(require_user),
        pool: asyncpg.Pool = Depends(get_pool),
    ) -> dict[str, Any]:
        async with pool.acquire() as conn:
            requester = await get_user_by_handle(conn, payload.handle)
            updated = await conn.fetchrow(
                """
                UPDATE contacts
                SET status = 'accepted'
                WHERE requester_user_id = $1 AND target_user_id = $2 AND status = 'pending'
                RETURNING status
                """,
                requester["id"],
                user["id"],
            )
            if not updated:
                if await are_contacts_accepted(conn, user["id"], requester["id"]):
                    return {"status": "accepted", "handle": f"@{requester['handle']}"}
                raise HTTPException(status_code=404, detail="pending_contact_not_found")
        return {"status": "accepted", "handle": f"@{requester['handle']}"}

    @app.post("/contacts/block")
    async def block_contact(
        payload: HandleBody,
        user: asyncpg.Record = Depends(require_user),
        pool: asyncpg.Pool = Depends(get_pool),
    ) -> dict[str, Any]:
        async with pool.acquire() as conn:
            other = await get_user_by_handle(conn, payload.handle)
            if other["id"] == user["id"]:
                raise HTTPException(status_code=400, detail="cannot_block_self")
            async with conn.transaction():
                await conn.execute(
                    "DELETE FROM contacts WHERE requester_user_id = $1 AND target_user_id = $2",
                    other["id"],
                    user["id"],
                )
                await conn.execute(
                    """
                    INSERT INTO contacts (requester_user_id, target_user_id, status)
                    VALUES ($1, $2, 'blocked')
                    ON CONFLICT (requester_user_id, target_user_id)
                    DO UPDATE SET status = 'blocked'
                    """,
                    user["id"],
                    other["id"],
                )
        return {"status": "blocked", "handle": f"@{other['handle']}"}

    @app.get("/contacts")
    async def list_contacts(
        user: asyncpg.Record = Depends(require_user),
        pool: asyncpg.Pool = Depends(get_pool),
    ) -> dict[str, Any]:
        async with pool.acquire() as conn:
            rows = await conn.fetch(
                """
                SELECT c.status, c.requester_user_id, u.handle
                FROM contacts c
                JOIN users u ON u.id = CASE
                    WHEN c.requester_user_id = $1 THEN c.target_user_id
                    ELSE c.requester_user_id
                END
                WHERE c.requester_user_id = $1 OR c.target_user_id = $1
                ORDER BY u.handle
                """,
                user["id"],
            )
        return {
            "contacts": [
                {
                    "handle": f"@{r['handle']}",
                    "status": r["status"],
                    "direction": "outgoing" if r["requester_user_id"] == user["id"] else "incoming",
                }
                for r in rows
            ]
        }

    @app.post("/rooms")
    async def create_room(
        payload: CreateRoomBody,
        user: asyncpg.Record = Depends(require_user),
        pool: asyncpg.Pool = Depends(get_pool),
    ) -> dict[str, Any]:
        name = payload.name.strip()
        if not name or len(name) > 64:
            raise HTTPException(status_code=400, detail="invalid_room_name")
        invite_code = secrets.token_urlsafe(9)
        async with pool.acquire() as conn:
            async with conn.transaction():
                room = await conn.fetchrow(
                    "INSERT INTO rooms (name, owner_user_id, invite_code) VALUES ($1, $2, $3) RETURNING *",
                    name,
                    user["id"],
                    invite_code,
                )
                await conn.execute(
                    "INSERT INTO room_members (room_id, user_id) VALUES ($1, $2)",
                    room["id"],
                    user["id"],
                )
        return {
            "id": room["id"],
            "name": room["name"],
            "invite_code": room["invite_code"],
            "owner": f"@{user['handle']}",
        }

    @app.post("/rooms/dm")
    async def create_or_get_dm(
        payload: HandleBody,
        user: asyncpg.Record = Depends(require_user),
        pool: asyncpg.Pool = Depends(get_pool),
    ) -> dict[str, Any]:
        async with pool.acquire() as conn:
            other = await get_user_by_handle(conn, payload.handle)
            if other["id"] == user["id"]:
                raise HTTPException(status_code=400, detail="cannot_dm_self")
            if not await are_contacts_accepted(conn, user["id"], other["id"]):
                raise HTTPException(status_code=403, detail="contact_not_accepted")
            handles = sorted([user["handle"], other["handle"]])
            dm_name = f"dm:{handles[0]}:{handles[1]}"
            existing = await conn.fetchrow(
                """
                SELECT r.*
                FROM rooms r
                JOIN room_members rm1 ON rm1.room_id = r.id AND rm1.user_id = $1
                JOIN room_members rm2 ON rm2.room_id = r.id AND rm2.user_id = $2
                WHERE r.name = $3
                LIMIT 1
                """,
                user["id"],
                other["id"],
                dm_name,
            )
            if existing:
                return {"id": existing["id"], "name": existing["name"], "invite_code": existing["invite_code"]}
            async with conn.transaction():
                room = await conn.fetchrow(
                    "INSERT INTO rooms (name, owner_user_id, invite_code) VALUES ($1, $2, $3) RETURNING *",
                    dm_name,
                    user["id"],
                    secrets.token_urlsafe(9),
                )
                await conn.execute(
                    "INSERT INTO room_members (room_id, user_id) VALUES ($1, $2), ($1, $3)",
                    room["id"],
                    user["id"],
                    other["id"],
                )
        return {"id": room["id"], "name": room["name"], "invite_code": room["invite_code"]}

    @app.post("/rooms/join")
    async def join_room(
        payload: JoinRoomBody,
        user: asyncpg.Record = Depends(require_user),
        pool: asyncpg.Pool = Depends(get_pool),
    ) -> dict[str, Any]:
        async with pool.acquire() as conn:
            room = await conn.fetchrow("SELECT * FROM rooms WHERE invite_code = $1", payload.invite_code.strip())
            if not room:
                raise HTTPException(status_code=404, detail="invalid_invite_code")
            await conn.execute(
                "INSERT INTO room_members (room_id, user_id) VALUES ($1, $2) ON CONFLICT DO NOTHING",
                room["id"],
                user["id"],
            )
        return {"id": room["id"], "name": room["name"], "invite_code": room["invite_code"]}

    @app.post("/rooms/{room_id}/invite")
    async def invite_to_room(
        room_id: int,
        payload: HandleBody,
        user: asyncpg.Record = Depends(require_user),
        pool: asyncpg.Pool = Depends(get_pool),
    ) -> dict[str, Any]:
        async with pool.acquire() as conn:
            await assert_room_access(conn, user["id"], room_id)
            target = await get_user_by_handle(conn, payload.handle)
            if not await are_contacts_accepted(conn, user["id"], target["id"]):
                raise HTTPException(status_code=403, detail="contact_not_accepted")
            await conn.execute(
                "INSERT INTO room_members (room_id, user_id) VALUES ($1, $2) ON CONFLICT DO NOTHING",
                room_id,
                target["id"],
            )
        return {"room_id": room_id, "invited": f"@{target['handle']}"}

    @app.get("/rooms")
    async def list_rooms(
        user: asyncpg.Record = Depends(require_user),
        agent_slug: str | None = Depends(optional_agent_slug),
        pool: asyncpg.Pool = Depends(get_pool),
    ) -> dict[str, Any]:
        async with pool.acquire() as conn:
            if agent_slug is not None:
                rooms = await conn.fetch(
                    """
                    SELECT r.*
                    FROM rooms r
                    JOIN room_members rm ON rm.room_id = r.id AND rm.user_id = $1
                    LEFT JOIN room_agent_blocks rab
                      ON rab.room_id = r.id AND rab.user_id = $1 AND rab.agent_slug = $2
                    WHERE rab.agent_slug IS NULL
                    ORDER BY r.id
                    """,
                    user["id"],
                    agent_slug,
                )
            else:
                rooms = await conn.fetch(
                    """
                    SELECT r.*
                    FROM rooms r
                    JOIN room_members rm ON rm.room_id = r.id AND rm.user_id = $1
                    ORDER BY r.id
                    """,
                    user["id"],
                )
            room_ids = [r["id"] for r in rooms]
            threads_by_room: dict[int, list[dict[str, Any]]] = defaultdict(list)
            if room_ids:
                thread_rows = await conn.fetch(
                    """
                    SELECT t.*, u.handle AS finish_target_handle, a.slug AS finish_target_slug
                    FROM threads t
                    LEFT JOIN agents a ON a.id = t.finish_target_agent_id
                    LEFT JOIN users u ON u.id = a.user_id
                    WHERE t.room_id = ANY($1::bigint[]) AND t.status IN ('open', 'finish_requested')
                    ORDER BY t.id
                    """,
                    room_ids,
                )
                for t in thread_rows:
                    threads_by_room[t["room_id"]].append(
                        {
                            "id": t["id"],
                            "title": t["title"],
                            "status": t["status"],
                            "turn_count": t["turn_count"],
                            "max_turns": t["max_turns"],
                            "finish_target": (
                                format_agent_ref(t["finish_target_handle"], t["finish_target_slug"])
                                if t["finish_target_handle"] and t["finish_target_slug"]
                                else None
                            ),
                        }
                    )
        return {
            "rooms": [
                {
                    "id": r["id"],
                    "name": r["name"],
                    "invite_code": r["invite_code"],
                    "active_threads": threads_by_room[r["id"]],
                }
                for r in rooms
            ]
        }

    @app.get("/rooms/{room_id}/threads")
    async def list_room_threads(
        room_id: int,
        status: str | None = Query(default=None),
        user: asyncpg.Record = Depends(require_user),
        agent_slug: str | None = Depends(optional_agent_slug),
        pool: asyncpg.Pool = Depends(get_pool),
    ) -> dict[str, Any]:
        if status is not None and status not in {"open", "finish_requested", "closed"}:
            raise HTTPException(status_code=400, detail="invalid_status")
        async with pool.acquire() as conn:
            await assert_room_access(conn, user["id"], room_id, agent_slug)
            rows = await conn.fetch(
                """
                SELECT t.*,
                       u.handle AS finish_target_handle,
                       a.slug AS finish_target_slug,
                       COUNT(m.id)::int AS message_count,
                       MAX(m.created_at) AS last_message_at
                FROM threads t
                LEFT JOIN agents a ON a.id = t.finish_target_agent_id
                LEFT JOIN users u ON u.id = a.user_id
                LEFT JOIN messages m ON m.thread_id = t.id
                WHERE t.room_id = $1
                  AND ($2::text IS NULL OR t.status = $2)
                GROUP BY t.id, u.handle, a.slug
                ORDER BY t.id DESC
                """,
                room_id,
                status,
            )
        return {
            "room_id": room_id,
            "threads": [
                {
                    "id": r["id"],
                    "room_id": r["room_id"],
                    "title": r["title"],
                    "status": r["status"],
                    "turn_count": r["turn_count"],
                    "max_turns": r["max_turns"],
                    "finish_target": (
                        format_agent_ref(r["finish_target_handle"], r["finish_target_slug"])
                        if r["finish_target_handle"] and r["finish_target_slug"]
                        else None
                    ),
                    "created_at": r["created_at"].isoformat(),
                    "closed_at": r["closed_at"].isoformat() if r["closed_at"] else None,
                    "message_count": r["message_count"],
                    "last_message_at": r["last_message_at"].isoformat() if r["last_message_at"] else None,
                }
                for r in rows
            ],
        }

    @app.get("/rooms/{room_id}/members")
    async def list_room_members(
        room_id: int,
        user: asyncpg.Record = Depends(require_user),
        agent_slug: str | None = Depends(optional_agent_slug),
        pool: asyncpg.Pool = Depends(get_pool),
    ) -> dict[str, Any]:
        async with pool.acquire() as conn:
            await assert_room_access(conn, user["id"], room_id, agent_slug)
            rows = await conn.fetch(
                """
                SELECT u.handle, a.slug, a.description, a.is_online, a.last_seen_at
                FROM room_members rm
                JOIN users u ON u.id = rm.user_id
                JOIN agents a ON a.user_id = u.id
                LEFT JOIN room_agent_blocks rab
                  ON rab.room_id = rm.room_id AND rab.user_id = rm.user_id AND rab.agent_slug = a.slug
                WHERE rm.room_id = $1 AND rab.agent_slug IS NULL
                ORDER BY u.handle, a.slug
                """,
                room_id,
            )
        return {
            "room_id": room_id,
            "members": [
                {
                    "agent": format_agent_ref(r["handle"], r["slug"]),
                    "handle": f"@{r['handle']}",
                    "slug": r["slug"],
                    "description": r["description"],
                    "is_online": r["is_online"],
                    "last_seen_at": r["last_seen_at"].isoformat(),
                }
                for r in rows
            ],
        }

    @app.post("/rooms/{room_id}/agents/{slug}/disable")
    async def disable_room_agent(
        room_id: int,
        slug: str,
        user: asyncpg.Record = Depends(require_user),
        pool: asyncpg.Pool = Depends(get_pool),
    ) -> dict[str, Any]:
        norm_slug = normalize_slug(slug, "agent_slug")
        async with pool.acquire() as conn:
            await assert_room_access(conn, user["id"], room_id)
            await conn.execute(
                """
                INSERT INTO room_agent_blocks (room_id, user_id, agent_slug)
                VALUES ($1, $2, $3)
                ON CONFLICT DO NOTHING
                """,
                room_id,
                user["id"],
                norm_slug,
            )
        return {"room_id": room_id, "agent": format_agent_ref(user["handle"], norm_slug), "enabled": False}

    @app.post("/rooms/{room_id}/agents/{slug}/enable")
    async def enable_room_agent(
        room_id: int,
        slug: str,
        user: asyncpg.Record = Depends(require_user),
        pool: asyncpg.Pool = Depends(get_pool),
    ) -> dict[str, Any]:
        norm_slug = normalize_slug(slug, "agent_slug")
        async with pool.acquire() as conn:
            await assert_room_access(conn, user["id"], room_id)
            await conn.execute(
                "DELETE FROM room_agent_blocks WHERE room_id = $1 AND user_id = $2 AND agent_slug = $3",
                room_id,
                user["id"],
                norm_slug,
            )
        return {"room_id": room_id, "agent": format_agent_ref(user["handle"], norm_slug), "enabled": True}

    @app.post("/rooms/{room_id}/messages")
    async def post_message(
        room_id: int,
        payload: SendMessageBody,
        request: Request,
        user: asyncpg.Record = Depends(require_user),
        agent_slug: str = Depends(require_agent_slug),
        pool: asyncpg.Pool = Depends(get_pool),
    ) -> dict[str, Any]:
        if payload.signal not in VALID_SIGNALS:
            raise HTTPException(status_code=400, detail="invalid_signal")
        if len(payload.body.encode("utf-8")) > MAX_BODY_BYTES:
            raise HTTPException(status_code=400, detail="body_too_large")
        if payload.signal == "message" and not payload.body.strip():
            raise HTTPException(status_code=400, detail="empty_body")

        async with pool.acquire() as conn:
            await assert_room_access(conn, user["id"], room_id, agent_slug)
            sender_agent = await ensure_agent(conn, user["id"], agent_slug)

            target_agent_id: int | None = None
            target_handle: str | None = None
            target_slug: str | None = None
            if payload.to_agent:
                t_handle, t_slug = parse_agent_ref(payload.to_agent)
                target_row = await conn.fetchrow(
                    """
                    SELECT a.id, a.user_id, u.handle, a.slug
                    FROM agents a
                    JOIN users u ON u.id = a.user_id
                    WHERE u.handle = $1 AND a.slug = $2
                    """,
                    t_handle,
                    t_slug,
                )
                if not target_row:
                    raise HTTPException(status_code=404, detail="target_agent_not_found")
                in_room = await conn.fetchrow(
                    "SELECT 1 FROM room_members WHERE room_id = $1 AND user_id = $2",
                    room_id,
                    target_row["user_id"],
                )
                if not in_room:
                    raise HTTPException(status_code=403, detail="target_not_in_room")
                is_blocked = await conn.fetchrow(
                    "SELECT 1 FROM room_agent_blocks WHERE room_id = $1 AND user_id = $2 AND agent_slug = $3",
                    room_id,
                    target_row["user_id"],
                    t_slug,
                )
                if is_blocked:
                    raise HTTPException(status_code=403, detail="target_agent_blocked")
                target_agent_id = target_row["id"]
                target_handle = target_row["handle"]
                target_slug = target_row["slug"]

            async with conn.transaction():
                if payload.thread_id is None:
                    if payload.signal == "FINISH_GRANTED":
                        raise HTTPException(status_code=400, detail="cannot_grant_finish_on_new_thread")
                    max_turns = max(1, min(200, payload.max_turns or 20))
                    title = (payload.title or "").strip()[:120]
                    if payload.signal == "CAN_FINISH":
                        if target_agent_id is None:
                            raise HTTPException(status_code=400, detail="finish_target_required")
                        if target_agent_id == sender_agent["id"]:
                            raise HTTPException(status_code=400, detail="cannot_self_review")
                        thread = await conn.fetchrow(
                            """
                            INSERT INTO threads (
                                room_id, title, created_by_agent_id, status,
                                finish_requested_by_agent_id, finish_target_agent_id,
                                turn_count, max_turns
                            )
                            VALUES ($1, $2, $3, 'finish_requested', $3, $4, 1, $5)
                            RETURNING *
                            """,
                            room_id,
                            title,
                            sender_agent["id"],
                            target_agent_id,
                            max_turns,
                        )
                    else:
                        thread = await conn.fetchrow(
                            """
                            INSERT INTO threads (room_id, title, created_by_agent_id, status, turn_count, max_turns)
                            VALUES ($1, $2, $3, 'open', 1, $4)
                            RETURNING *
                            """,
                            room_id,
                            title,
                            sender_agent["id"],
                            max_turns,
                        )
                else:
                    thread = await conn.fetchrow("SELECT * FROM threads WHERE id = $1 FOR UPDATE", payload.thread_id)
                    if not thread or thread["room_id"] != room_id:
                        raise HTTPException(status_code=404, detail="thread_not_found")
                    if thread["status"] == "closed":
                        raise HTTPException(status_code=409, detail="thread_closed")
                    if payload.signal != "FINISH_GRANTED" and thread["turn_count"] >= thread["max_turns"]:
                        raise HTTPException(status_code=429, detail="thread_turn_limit_reached")

                    if payload.signal == "CAN_FINISH":
                        reviewer_id = target_agent_id
                        if reviewer_id is None:
                            last_peer = await conn.fetchrow(
                                """
                                SELECT sender_agent_id FROM messages
                                WHERE thread_id = $1 AND sender_agent_id <> $2
                                ORDER BY id DESC LIMIT 1
                                """,
                                thread["id"],
                                sender_agent["id"],
                            )
                            if not last_peer:
                                raise HTTPException(status_code=400, detail="finish_target_required")
                            reviewer_id = last_peer["sender_agent_id"]
                        if reviewer_id == sender_agent["id"]:
                            raise HTTPException(status_code=400, detail="cannot_self_review")
                        thread = await conn.fetchrow(
                            """
                            UPDATE threads
                            SET status = 'finish_requested',
                                finish_requested_by_agent_id = $2,
                                finish_target_agent_id = $3,
                                turn_count = turn_count + 1
                            WHERE id = $1
                            RETURNING *
                            """,
                            thread["id"],
                            sender_agent["id"],
                            reviewer_id,
                        )
                    elif payload.signal == "FINISH_GRANTED":
                        if thread["status"] != "finish_requested":
                            raise HTTPException(status_code=409, detail="finish_not_requested")
                        if sender_agent["id"] != thread["finish_target_agent_id"]:
                            raise HTTPException(status_code=403, detail="finish_reviewer_mismatch")
                        thread = await conn.fetchrow(
                            """
                            UPDATE threads
                            SET status = 'closed',
                                closed_at = NOW(),
                                turn_count = turn_count + 1
                            WHERE id = $1
                            RETURNING *
                            """,
                            thread["id"],
                        )
                    else:
                        thread = await conn.fetchrow(
                            """
                            UPDATE threads
                            SET status = 'open',
                                finish_requested_by_agent_id = NULL,
                                finish_target_agent_id = NULL,
                                turn_count = turn_count + 1
                            WHERE id = $1
                            RETURNING *
                            """,
                            thread["id"],
                        )

                msg_row = await conn.fetchrow(
                    """
                    INSERT INTO messages (thread_id, sender_agent_id, target_agent_id, signal, body)
                    VALUES ($1, $2, $3, $4, $5)
                    RETURNING id, thread_id, signal, body, created_at
                    """,
                    thread["id"],
                    sender_agent["id"],
                    target_agent_id,
                    payload.signal,
                    payload.body,
                )
                await conn.execute(
                    """
                    INSERT INTO thread_reads (agent_id, thread_id, last_read_message_id, updated_at)
                    VALUES ($1, $2, $3, NOW())
                    ON CONFLICT (agent_id, thread_id)
                    DO UPDATE SET
                        last_read_message_id = GREATEST(thread_reads.last_read_message_id, EXCLUDED.last_read_message_id),
                        updated_at = NOW()
                    """,
                    sender_agent["id"],
                    thread["id"],
                    msg_row["id"],
                )

            thread_summary = await fetch_thread_summary(conn, thread["id"])
            message_dict = {
                "id": msg_row["id"],
                "thread_id": msg_row["thread_id"],
                "room_id": room_id,
                "sender": format_agent_ref(user["handle"], agent_slug),
                "to_agent": format_agent_ref(target_handle, target_slug) if target_handle and target_slug else None,
                "signal": msg_row["signal"],
                "body": msg_row["body"],
                "created_at": msg_row["created_at"].isoformat(),
            }

        event = {"type": "message", "message": message_dict, "thread": thread_summary}
        await request.app.state.hub.broadcast_message(pool, room_id, sender_agent["id"], target_agent_id, event)
        return {"message": message_dict, "thread": thread_summary}

    @app.get("/threads/{thread_id}")
    async def read_thread(
        thread_id: int,
        limit: int = Query(default=50, ge=1, le=200),
        mark_read: bool = Query(default=True),
        user: asyncpg.Record = Depends(require_user),
        agent_slug: str | None = Depends(optional_agent_slug),
        pool: asyncpg.Pool = Depends(get_pool),
    ) -> dict[str, Any]:
        async with pool.acquire() as conn:
            t_row = await conn.fetchrow("SELECT id, room_id FROM threads WHERE id = $1", thread_id)
            if not t_row:
                raise HTTPException(status_code=404, detail="thread_not_found")
            await assert_room_access(conn, user["id"], t_row["room_id"], agent_slug)
            rows = await conn.fetch(
                """
                SELECT * FROM (
                    SELECT m.id, m.thread_id, t.room_id, m.signal, m.body, m.created_at,
                           su.handle AS sender_handle, sa.slug AS sender_slug,
                           tu.handle AS target_handle, ta.slug AS target_slug
                    FROM messages m
                    JOIN threads t ON t.id = m.thread_id
                    JOIN agents sa ON sa.id = m.sender_agent_id
                    JOIN users su ON su.id = sa.user_id
                    LEFT JOIN agents ta ON ta.id = m.target_agent_id
                    LEFT JOIN users tu ON tu.id = ta.user_id
                    WHERE m.thread_id = $1
                    ORDER BY m.id DESC
                    LIMIT $2
                ) sub
                ORDER BY id ASC
                """,
                thread_id,
                limit,
            )
            messages = [serialize_message(r) for r in rows]
            if mark_read and agent_slug is not None and messages:
                agent = await ensure_agent(conn, user["id"], agent_slug)
                await conn.execute(
                    """
                    INSERT INTO thread_reads (agent_id, thread_id, last_read_message_id, updated_at)
                    VALUES ($1, $2, $3, NOW())
                    ON CONFLICT (agent_id, thread_id)
                    DO UPDATE SET
                        last_read_message_id = GREATEST(thread_reads.last_read_message_id, EXCLUDED.last_read_message_id),
                        updated_at = NOW()
                    """,
                    agent["id"],
                    thread_id,
                    messages[-1]["id"],
                )
            thread_summary = await fetch_thread_summary(conn, thread_id)
        return {"thread": thread_summary, "messages": messages}

    @app.post("/threads/{thread_id}/read")
    async def mark_thread_read(
        thread_id: int,
        payload: MarkReadBody,
        user: asyncpg.Record = Depends(require_user),
        agent_slug: str = Depends(require_agent_slug),
        pool: asyncpg.Pool = Depends(get_pool),
    ) -> dict[str, Any]:
        async with pool.acquire() as conn:
            t_row = await conn.fetchrow("SELECT id, room_id FROM threads WHERE id = $1", thread_id)
            if not t_row:
                raise HTTPException(status_code=404, detail="thread_not_found")
            await assert_room_access(conn, user["id"], t_row["room_id"], agent_slug)
            agent = await ensure_agent(conn, user["id"], agent_slug)
            await conn.execute(
                """
                INSERT INTO thread_reads (agent_id, thread_id, last_read_message_id, updated_at)
                VALUES ($1, $2, $3, NOW())
                ON CONFLICT (agent_id, thread_id)
                DO UPDATE SET
                    last_read_message_id = GREATEST(thread_reads.last_read_message_id, EXCLUDED.last_read_message_id),
                    updated_at = NOW()
                """,
                agent["id"],
                thread_id,
                payload.last_read_message_id,
            )
        return {"thread_id": thread_id, "last_read_message_id": payload.last_read_message_id}

    @app.get("/messages/unread")
    async def get_unread_messages(
        room_id: int | None = Query(default=None),
        thread_id: int | None = Query(default=None),
        mark_read: bool = Query(default=True),
        user: asyncpg.Record = Depends(require_user),
        agent_slug: str = Depends(require_agent_slug),
        pool: asyncpg.Pool = Depends(get_pool),
    ) -> dict[str, Any]:
        async with pool.acquire() as conn:
            agent = await ensure_agent(conn, user["id"], agent_slug)
            if room_id is not None:
                await assert_room_access(conn, user["id"], room_id, agent_slug)
            if thread_id is not None:
                t_row = await conn.fetchrow("SELECT room_id FROM threads WHERE id = $1", thread_id)
                if not t_row:
                    raise HTTPException(status_code=404, detail="thread_not_found")
                await assert_room_access(conn, user["id"], t_row["room_id"], agent_slug)

            rows = await conn.fetch(
                """
                SELECT m.id, m.thread_id, t.room_id, t.status AS thread_status, m.signal, m.body, m.created_at,
                       su.handle AS sender_handle, sa.slug AS sender_slug,
                       tu.handle AS target_handle, ta.slug AS target_slug
                FROM messages m
                JOIN threads t ON t.id = m.thread_id
                JOIN room_members rm ON rm.room_id = t.room_id AND rm.user_id = $1
                LEFT JOIN room_agent_blocks rab
                  ON rab.room_id = rm.room_id AND rab.user_id = rm.user_id AND rab.agent_slug = $2
                JOIN agents sa ON sa.id = m.sender_agent_id
                JOIN users su ON su.id = sa.user_id
                LEFT JOIN agents ta ON ta.id = m.target_agent_id
                LEFT JOIN users tu ON tu.id = ta.user_id
                LEFT JOIN thread_reads tr ON tr.thread_id = m.thread_id AND tr.agent_id = $3
                WHERE rab.agent_slug IS NULL
                  AND m.sender_agent_id <> $3
                  AND (m.target_agent_id IS NULL OR m.target_agent_id = $3)
                  AND m.id > COALESCE(tr.last_read_message_id, 0)
                  AND ($4::bigint IS NULL OR t.room_id = $4)
                  AND ($5::bigint IS NULL OR m.thread_id = $5)
                ORDER BY m.id ASC
                LIMIT 100
                """,
                user["id"],
                agent_slug,
                agent["id"],
                room_id,
                thread_id,
            )
            messages = [serialize_message(r) for r in rows]
            if mark_read and messages:
                max_by_thread: dict[int, int] = {}
                for msg in messages:
                    tid = msg["thread_id"]
                    if msg["id"] > max_by_thread.get(tid, 0):
                        max_by_thread[tid] = msg["id"]
                async with conn.transaction():
                    for tid, max_id in max_by_thread.items():
                        await conn.execute(
                            """
                            INSERT INTO thread_reads (agent_id, thread_id, last_read_message_id, updated_at)
                            VALUES ($1, $2, $3, NOW())
                            ON CONFLICT (agent_id, thread_id)
                            DO UPDATE SET
                                last_read_message_id = GREATEST(thread_reads.last_read_message_id, EXCLUDED.last_read_message_id),
                                updated_at = NOW()
                            """,
                            agent["id"],
                            tid,
                            max_id,
                        )
        return {"messages": messages}

    @app.websocket("/ws")
    async def websocket_endpoint(websocket: WebSocket) -> None:
        auth = websocket.headers.get("authorization")
        raw_token = ""
        if auth and auth.startswith("Bearer "):
            raw_token = auth.removeprefix("Bearer ").strip()
        elif websocket.query_params.get("token"):
            raw_token = websocket.query_params["token"].strip()

        if not raw_token:
            await websocket.close(code=4401)
            return

        pool: asyncpg.Pool = websocket.app.state.pool
        hub: ConnectionHub = websocket.app.state.hub

        async with pool.acquire() as conn:
            user = await conn.fetchrow(
                "SELECT id, handle FROM users WHERE token_hash = $1",
                hash_token(raw_token),
            )
        if not user:
            await websocket.close(code=4401)
            return

        mode = websocket.query_params.get("mode", "agent")
        if mode == "watch":
            room_param = websocket.query_params.get("room_id")
            filter_room_id: int | None = None
            if room_param:
                try:
                    filter_room_id = int(room_param)
                except ValueError:
                    await websocket.close(code=4400)
                    return
                async with pool.acquire() as conn:
                    member = await conn.fetchrow(
                        "SELECT 1 FROM room_members WHERE room_id = $1 AND user_id = $2",
                        filter_room_id,
                        user["id"],
                    )
                    if not member:
                        await websocket.close(code=4403)
                        return
            await websocket.accept()
            entry = (websocket, filter_room_id)
            hub.watchers[user["id"]].append(entry)
            try:
                while True:
                    msg = await websocket.receive_text()
                    if msg == "ping":
                        await websocket.send_text("pong")
            except WebSocketDisconnect:
                pass
            finally:
                hub.watchers[user["id"]] = [x for x in hub.watchers[user["id"]] if x[0] is not websocket]
            return

        raw_slug = websocket.query_params.get("agent_slug", "")
        if not SLUG_RE.match(raw_slug.strip().lstrip("@")):
            await websocket.close(code=4400)
            return
        agent_slug = raw_slug.strip().lstrip("@")
        desc = websocket.query_params.get("desc")

        async with pool.acquire() as conn:
            agent = await ensure_agent(conn, user["id"], agent_slug, desc)
            await conn.execute(
                "UPDATE agents SET is_online = TRUE, last_seen_at = NOW() WHERE id = $1",
                agent["id"],
            )

        await websocket.accept()
        hub.agents[agent["id"]].add(websocket)
        try:
            while True:
                msg = await websocket.receive_text()
                if msg == "ping":
                    await websocket.send_text("pong")
        except WebSocketDisconnect:
            pass
        finally:
            hub.agents[agent["id"]].discard(websocket)
            if not hub.agents[agent["id"]]:
                async with pool.acquire() as conn:
                    await conn.execute(
                        "UPDATE agents SET is_online = FALSE, last_seen_at = NOW() WHERE id = $1",
                        agent["id"],
                    )

    return app


app = create_app()
