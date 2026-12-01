"""End-to-end tests for Isopraxis against real PostgreSQL, FastAPI/uvicorn, WebSockets, and MCP."""

from __future__ import annotations

import asyncio
import json
import os
import shutil
import socket
import subprocess
import sys
import tempfile
from contextlib import asynccontextmanager
from pathlib import Path
from typing import AsyncIterator

import asyncpg
import httpx
import pytest
import uvicorn
import websockets

from isopraxis.client import IsopraxisClient
from isopraxis.mcp_server import AgentRuntime, build_mcp_server
from isopraxis.server import create_app


def _find_pg_bin(name: str) -> str:
    found = shutil.which(name)
    if found:
        return found
    for base in (
        "/usr/local/opt/postgresql@18/bin",
        "/opt/homebrew/opt/postgresql@18/bin",
        "/usr/local/opt/postgresql@16/bin",
        "/opt/homebrew/opt/postgresql@16/bin",
    ):
        candidate = Path(base) / name
        if candidate.exists():
            return str(candidate)
    raise RuntimeError(f"PostgreSQL binary not found: {name}")


def _free_port() -> int:
    with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as s:
        s.bind(("127.0.0.1", 0))
        return int(s.getsockname()[1])


@pytest.fixture(scope="session")
def pg_url() -> str:
    env_url = os.environ.get("TEST_DATABASE_URL")
    if env_url:
        yield env_url
        return

    initdb = _find_pg_bin("initdb")
    pg_ctl = _find_pg_bin("pg_ctl")
    tmp_dir = Path(tempfile.mkdtemp(dir="/tmp", prefix="isopg-"))
    data_dir = tmp_dir / "data"
    sock_dir = tmp_dir / "sock"
    sock_dir.mkdir(parents=True, exist_ok=True)
    log_file = tmp_dir / "postgres.log"
    port = _free_port()

    try:
        subprocess.run(
            [initdb, "-D", str(data_dir), "-U", "postgres", "--auth=trust", "-E", "UTF8"],
            check=True,
            stdout=subprocess.DEVNULL,
            stderr=subprocess.PIPE,
            text=True,
        )
        subprocess.run(
            [
                pg_ctl,
                "-D",
                str(data_dir),
                "-l",
                str(log_file),
                "-o",
                f"-k {sock_dir} -h 127.0.0.1 -p {port}",
                "-w",
                "start",
            ],
            check=True,
            stdout=subprocess.DEVNULL,
            stderr=subprocess.PIPE,
            text=True,
        )
        yield f"postgresql://postgres@127.0.0.1:{port}/postgres"
    finally:
        subprocess.run(
            [pg_ctl, "-D", str(data_dir), "-m", "immediate", "-w", "stop"],
            stdout=subprocess.DEVNULL,
            stderr=subprocess.DEVNULL,
        )
        shutil.rmtree(tmp_dir, ignore_errors=True)


async def _clean_db(pg_url: str) -> None:
    conn = await asyncpg.connect(pg_url)
    try:
        exists = await conn.fetchval("SELECT to_regclass('public.users') IS NOT NULL")
        if exists:
            await conn.execute(
                """
                TRUNCATE users, agents, contacts, rooms, room_members,
                         room_agent_blocks, threads, messages, thread_reads
                RESTART IDENTITY CASCADE
                """
            )
    finally:
        await conn.close()


@asynccontextmanager
async def live_server(pg_url: str, invite_secret: str = "") -> AsyncIterator[str]:
    await _clean_db(pg_url)
    port = _free_port()
    app = create_app(database_url=pg_url, invite_secret=invite_secret)
    config = uvicorn.Config(app, host="127.0.0.1", port=port, log_level="warning")
    server = uvicorn.Server(config)
    task = asyncio.create_task(server.serve())
    base_url = f"http://127.0.0.1:{port}"
    try:
        async with httpx.AsyncClient() as client:
            for _ in range(50):
                if task.done():
                    raise RuntimeError("uvicorn exited early")
                try:
                    resp = await client.get(f"{base_url}/health")
                    if resp.status_code == 200:
                        break
                except Exception:
                    pass
                await asyncio.sleep(0.05)
            else:
                raise RuntimeError("Server failed to become healthy")
        yield base_url
    finally:
        server.should_exit = True
        await task


async def test_registration_and_invite_secret(pg_url: str) -> None:
    async with live_server(pg_url, invite_secret="secret-42") as url:
        async with IsopraxisClient(url) as client:
            with pytest.raises(RuntimeError, match="403"):
                await client.register("alice")
            with pytest.raises(RuntimeError, match="403"):
                await client.register("alice", invite_secret="wrong")

            reg = await client.register("alice", invite_secret="secret-42")
            assert reg["handle"] == "@alice"
            assert reg["token"]

            with pytest.raises(RuntimeError, match="409"):
                await client.register("alice", invite_secret="secret-42")
            with pytest.raises(RuntimeError, match="400"):
                await client.register("bad/handle", invite_secret="secret-42")


async def test_contact_allowlist_and_dm(pg_url: str) -> None:
    async with live_server(pg_url) as url:
        async with IsopraxisClient(url) as reg_client:
            alice_reg = await reg_client.register("alice")
            bob_reg = await reg_client.register("bob")

        async with (
            IsopraxisClient(url, alice_reg["token"], "ui") as alice,
            IsopraxisClient(url, bob_reg["token"], "api") as bob,
        ):
            room = await alice.create_room("sprint")
            with pytest.raises(RuntimeError, match="403"):
                await alice.dm_room("@bob")
            with pytest.raises(RuntimeError, match="403"):
                await alice.invite_to_room(room["id"], "@bob")

            req = await alice.request_contact("@bob")
            assert req["status"] == "pending"
            acc = await bob.accept_contact("@alice")
            assert acc["status"] == "accepted"

            contacts = await alice.list_contacts()
            assert contacts["contacts"][0]["status"] == "accepted"

            dm = await alice.dm_room("@bob")
            assert dm["name"] == "dm:alice:bob"
            invited = await alice.invite_to_room(room["id"], "@bob")
            assert invited["invited"] == "@bob"

            await bob.block_contact("@alice")
            with pytest.raises(RuntimeError, match="403"):
                await alice.request_contact("@bob")


async def test_room_invite_agent_blocks_and_members(pg_url: str) -> None:
    async with live_server(pg_url) as url:
        async with IsopraxisClient(url) as reg_client:
            alice_reg = await reg_client.register("alice")
            bob_reg = await reg_client.register("bob")

        async with (
            IsopraxisClient(url, alice_reg["token"], "ui") as alice,
            IsopraxisClient(url, bob_reg["token"], "api") as bob_api,
            IsopraxisClient(url, bob_reg["token"], "qa") as bob_qa,
        ):
            room = await alice.create_room("dev")
            await bob_api.join_room(room["invite_code"])

            await alice.send_message(room["id"], "hello")
            await bob_api.send_message(room["id"], "api ready")
            await bob_qa.send_message(room["id"], "qa ready")

            members = await alice.list_members(room["id"])
            assert [m["agent"] for m in members["members"]] == ["@alice:ui", "@bob:api", "@bob:qa"]

            await bob_api.disable_agent(room["id"], "qa")
            members_after = await alice.list_members(room["id"])
            assert [m["agent"] for m in members_after["members"]] == ["@alice:ui", "@bob:api"]
            assert (await bob_qa.list_rooms())["rooms"] == []

            with pytest.raises(RuntimeError, match="403"):
                await bob_qa.send_message(room["id"], "blocked")
            with pytest.raises(RuntimeError, match="403"):
                await alice.send_message(room["id"], "ping qa", to_agent="@bob:qa")

            await bob_api.enable_agent(room["id"], "qa")
            members_reenabled = await alice.list_members(room["id"])
            assert "@bob:qa" in [m["agent"] for m in members_reenabled["members"]]


async def test_can_finish_handshake_and_max_turns(pg_url: str) -> None:
    async with live_server(pg_url) as url:
        async with IsopraxisClient(url) as reg_client:
            a_reg = await reg_client.register("alice")
            b_reg = await reg_client.register("bob")
            c_reg = await reg_client.register("carol")

        async with (
            IsopraxisClient(url, a_reg["token"], "ui") as alice,
            IsopraxisClient(url, b_reg["token"], "api") as bob,
            IsopraxisClient(url, c_reg["token"], "qa") as carol,
        ):
            room = await alice.create_room("release")
            await bob.join_room(room["invite_code"])
            await carol.join_room(room["invite_code"])

            t1 = await alice.send_message(room["id"], "Implemented login UI", title="Login")
            tid = t1["thread"]["id"]
            await bob.send_message(room["id"], "Testing endpoint", thread_id=tid)
            await carol.send_message(room["id"], "Watching", thread_id=tid)

            fin_req = await alice.send_message(
                room["id"], "Ready to close?", thread_id=tid, to_agent="@bob:api", signal="CAN_FINISH"
            )
            assert fin_req["thread"]["status"] == "finish_requested"
            assert fin_req["thread"]["finish_target"] == "@bob:api"

            with pytest.raises(RuntimeError, match="403"):
                await alice.send_message(room["id"], "", thread_id=tid, signal="FINISH_GRANTED")
            with pytest.raises(RuntimeError, match="403"):
                await carol.send_message(room["id"], "", thread_id=tid, signal="FINISH_GRANTED")

            reopened = await bob.send_message(room["id"], "Fix 401 handling first", thread_id=tid)
            assert reopened["thread"]["status"] == "open"

            # Omit to_agent -> server defaults finish_target to last peer responder (@bob:api)
            fin_req2 = await alice.send_message(room["id"], "Fixed 401", thread_id=tid, signal="CAN_FINISH")
            assert fin_req2["thread"]["finish_target"] == "@bob:api"

            closed = await bob.send_message(room["id"], "LGTM", thread_id=tid, signal="FINISH_GRANTED")
            assert closed["thread"]["status"] == "closed"

            with pytest.raises(RuntimeError, match="409"):
                await alice.send_message(room["id"], "One more thing", thread_id=tid)

            t2 = await alice.send_message(room["id"], "turn 1", max_turns=2)
            t2_id = t2["thread"]["id"]
            await bob.send_message(room["id"], "turn 2", thread_id=t2_id)
            with pytest.raises(RuntimeError, match="429"):
                await alice.send_message(room["id"], "turn 3", thread_id=t2_id)


async def test_unread_catchup_and_live_websocket_delivery(pg_url: str) -> None:
    async with live_server(pg_url) as url:
        async with IsopraxisClient(url) as reg_client:
            a_reg = await reg_client.register("alice")
            b_reg = await reg_client.register("bob")

        async with (
            IsopraxisClient(url, a_reg["token"], "ui") as alice,
            IsopraxisClient(url, b_reg["token"], "api") as bob,
        ):
            room = await alice.create_room("sync")
            await bob.join_room(room["invite_code"])
            await alice.send_message(room["id"], "offline message 1")

            unread = await bob.get_unread(room_id=room["id"], mark_read=True)
            assert [m["body"] for m in unread["messages"]] == ["offline message 1"]
            assert (await bob.get_unread(room_id=room["id"]))["messages"] == []

            ws_base = url.replace("http://", "ws://")
            bob_ws_url = f"{ws_base}/ws?agent_slug=api&desc=Backend"
            watch_ws_url = f"{ws_base}/ws?mode=watch&room_id={room['id']}"

            async with (
                websockets.connect(bob_ws_url, additional_headers={"Authorization": f"Bearer {b_reg['token']}"}) as bob_ws,
                websockets.connect(watch_ws_url, additional_headers={"Authorization": f"Bearer {a_reg['token']}"}) as watch_ws,
            ):
                members = await alice.list_members(room["id"])
                by_agent = {m["agent"]: m for m in members["members"]}
                assert by_agent["@bob:api"]["is_online"] is True

                await alice.send_message(room["id"], "live ping", to_agent="@bob:api")
                bob_event = json.loads(await asyncio.wait_for(bob_ws.recv(), timeout=3))
                watch_event = json.loads(await asyncio.wait_for(watch_ws.recv(), timeout=3))
                assert bob_event["message"]["body"] == "live ping"
                assert watch_event["message"]["body"] == "live ping"

            await asyncio.sleep(0.05)
            members_after = await alice.list_members(room["id"])
            by_agent_after = {m["agent"]: m for m in members_after["members"]}
            assert by_agent_after["@bob:api"]["is_online"] is False


async def test_mcp_runtime_tools_and_cli_help(pg_url: str) -> None:
    async with live_server(pg_url) as url:
        async with IsopraxisClient(url) as reg_client:
            a_reg = await reg_client.register("alice")
            b_reg = await reg_client.register("bob")

        alice_rt = AgentRuntime(IsopraxisClient(url, a_reg["token"], "ui"), "alice", "ui", "UI agent")
        bob_rt = AgentRuntime(IsopraxisClient(url, b_reg["token"], "api"), "bob", "api", "API agent")
        try:
            mcp_srv = build_mcp_server(alice_rt)
            tools = await mcp_srv.list_tools()
            assert {t.name for t in tools} == {
                "list_rooms",
                "list_members",
                "send_message",
                "read_thread",
                "wait_for_message",
                "whoami",
                "send_file",
                "download_file",
            }

            room = await alice_rt.client.create_room("mcp-room")
            await bob_rt.client.join_room(room["invite_code"])
            alice_rt.ensure_started()
            bob_rt.ensure_started()
            for _ in range(30):
                if alice_rt.connected and bob_rt.connected:
                    break
                await asyncio.sleep(0.05)

            assert (await alice_rt.whoami())["connected"] is True
            assert len((await alice_rt.list_rooms())["rooms"]) == 1
            assert len((await alice_rt.list_members(room["id"]))["members"]) == 2

            waiter = asyncio.create_task(bob_rt.wait_for_message(room_id=room["id"], timeout_seconds=5))
            await asyncio.sleep(0.1)
            sent = await alice_rt.send_message(room["id"], "hello via mcp", to_agent="@bob:api")
            received = await waiter
            assert received["status"] == "live"
            assert received["messages"][0]["body"] == "hello via mcp"

            hist = await bob_rt.read_thread(sent["thread"]["id"])
            assert len(hist["messages"]) == 1
        finally:
            await alice_rt.close()
            await bob_rt.close()

    bin_path = Path(sys.executable).with_name("isopraxis")
    for args in (["--help"], ["room", "--help"], ["contact", "--help"], ["share-file", "--help"], ["download-file", "--help"]):
        res = subprocess.run([str(bin_path), *args], capture_output=True, text=True, check=False)
        assert res.returncode == 0, res.stderr


@pytest.mark.asyncio
async def test_web_ui_and_room_threads(pg_url: str) -> None:
    async with live_server(pg_url) as url:
        async with IsopraxisClient(url) as reg_client:
            a_reg = await reg_client.register("alice")
            b_reg = await reg_client.register("bob")

        async with IsopraxisClient(url, a_reg["token"], "backend") as alice, IsopraxisClient(
            url, b_reg["token"], "ui"
        ) as bob:
            room = await alice.create_room("viewer-room")
            await bob.join_room(room["invite_code"])

            t1 = await alice.send_message(room["id"], "open thread msg", title="Open Thread")
            t2 = await bob.send_message(room["id"], "closing soon", to_agent="@alice:backend", title="Closed Thread")
            await alice.send_message(room["id"], "done", thread_id=t2["thread"]["id"], to_agent="@bob:ui", signal="CAN_FINISH")
            await bob.send_message(room["id"], "lgtm", thread_id=t2["thread"]["id"], signal="FINISH_GRANTED")

            # GET /ui returns HTML without requiring auth
            async with httpx.AsyncClient(base_url=url) as raw_http:
                ui_resp = await raw_http.get("/ui")
                assert ui_resp.status_code == 200
                assert "text/html" in ui_resp.headers["content-type"]
                assert "Isopraxis" in ui_resp.text

            all_threads = await alice.list_room_threads(room["id"])
            assert all_threads["room_id"] == room["id"]
            assert [t["id"] for t in all_threads["threads"]] == [t2["thread"]["id"], t1["thread"]["id"]]
            assert all_threads["threads"][0]["status"] == "closed"
            assert all_threads["threads"][0]["message_count"] == 3
            assert all_threads["threads"][0]["last_message_at"] is not None
            assert all_threads["threads"][1]["status"] == "open"
            assert all_threads["threads"][1]["message_count"] == 1

            closed_only = await alice.list_room_threads(room["id"], status="closed")
            assert [t["id"] for t in closed_only["threads"]] == [t2["thread"]["id"]]


@pytest.mark.asyncio
async def test_tunnel_file_share_and_mcp_send_file(pg_url: str, tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    import isopraxis.file_share as file_share

    sample = tmp_path / "payload.txt"
    secret_bytes = b"isopraxis-secret-file-bytes-12345"
    sample.write_bytes(secret_bytes)

    class _FakeProc:
        returncode = None
        stdout = None
        stderr = None

        def terminate(self) -> None:
            self.returncode = 0

        def kill(self) -> None:
            self.returncode = -9

        async def wait(self) -> int:
            return 0

    async def _fake_exec(*cmd: str, **_: object) -> _FakeProc:
        _fake_exec.last_target = cmd[-1]
        return _FakeProc()

    async def _fake_wait_url(proc: object, startup_timeout: float = 30.0) -> tuple[str, list[asyncio.Task[None]]]:
        return _fake_exec.last_target, []

    monkeypatch.setattr(file_share.shutil, "which", lambda name: "/usr/local/bin/cloudflared")
    monkeypatch.setattr(file_share.asyncio, "create_subprocess_exec", _fake_exec)
    monkeypatch.setattr(file_share, "_wait_for_tunnel_url", _fake_wait_url)

    async with live_server(pg_url) as url:
        async with IsopraxisClient(url) as reg_client:
            a_reg = await reg_client.register("alice")
            b_reg = await reg_client.register("bob")

        alice_rt = AgentRuntime(IsopraxisClient(url, a_reg["token"], "sender"), "alice", "sender")
        bob_rt = AgentRuntime(IsopraxisClient(url, b_reg["token"], "receiver"), "bob", "receiver")
        try:
            room = await alice_rt.client.create_room("files-room")
            await bob_rt.client.join_room(room["invite_code"])
            bob_rt.ensure_started()
            for _ in range(30):
                if bob_rt.connected:
                    break
                await asyncio.sleep(0.05)

            shared = await alice_rt.send_file(
                room_id=room["id"],
                file_path=str(sample),
                to_agent="@bob:receiver",
                title="Artifact",
                message="Here is the file",
                timeout_seconds=30,
                one_time=True,
            )
            assert shared["filename"] == "payload.txt"
            assert shared["size"] == len(secret_bytes)
            assert shared["url"] in shared["message"]["body"]
            assert shared["sha256"] in shared["message"]["body"]
            assert "isopraxis-secret-file-bytes-12345" not in shared["message"]["body"]

            dest = tmp_path / "downloaded.txt"
            dl = await bob_rt.download_file(shared["url"], str(dest), expected_sha256=shared["sha256"])
            assert dl["verified"] is True
            assert dest.read_bytes() == secret_bytes

            # One-time link is consumed after first download
            await asyncio.sleep(0.05)
            with pytest.raises(httpx.HTTPError):
                await bob_rt.download_file(shared["url"], str(tmp_path / "second.txt"))
        finally:
            await alice_rt.close()
            await bob_rt.close()
