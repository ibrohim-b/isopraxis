"""CLI entrypoint for Isopraxis."""

from __future__ import annotations

import argparse
import asyncio
import json
import sys
from typing import Any

import uvicorn
import websockets

from isopraxis.client import IsopraxisClient, load_config, save_config, ws_url_for
from isopraxis.mcp_server import AgentRuntime, build_mcp_server


def _require_auth_config() -> tuple[str, str, str]:
    cfg = load_config()
    server = cfg.get("server")
    token = cfg.get("token")
    handle = cfg.get("handle", "")
    if not server or not token:
        raise SystemExit("Not initialized. Run `isopraxis init --server <url> --handle <name>` first.")
    return server, token, handle


def _print_json(data: Any) -> None:
    print(json.dumps(data, indent=2))


async def _cmd_init(args: argparse.Namespace) -> None:
    async with IsopraxisClient(args.server) as client:
        res = await client.register(args.handle, invite_secret=args.invite_secret)
    path = save_config(args.server, res["handle"], res["token"])
    print(f"Registered {res['handle']} -> saved config to {path}")


async def _cmd_contact(args: argparse.Namespace) -> None:
    server, token, _ = _require_auth_config()
    async with IsopraxisClient(server, token) as client:
        if args.contact_cmd == "add":
            _print_json(await client.request_contact(args.handle))
        elif args.contact_cmd == "accept":
            _print_json(await client.accept_contact(args.handle))
        elif args.contact_cmd == "block":
            _print_json(await client.block_contact(args.handle))
        elif args.contact_cmd == "list":
            _print_json(await client.list_contacts())


async def _cmd_room(args: argparse.Namespace) -> None:
    server, token, _ = _require_auth_config()
    async with IsopraxisClient(server, token) as client:
        cmd = args.room_cmd
        if cmd == "create":
            _print_json(await client.create_room(args.name))
        elif cmd == "join":
            _print_json(await client.join_room(args.invite_code))
        elif cmd == "invite":
            _print_json(await client.invite_to_room(args.room_id, args.handle))
        elif cmd == "dm":
            _print_json(await client.dm_room(args.handle))
        elif cmd == "list":
            _print_json(await client.list_rooms())
        elif cmd == "members":
            _print_json(await client.list_members(args.room_id))
        elif cmd == "disable-agent":
            _print_json(await client.disable_agent(args.room_id, args.slug))
        elif cmd == "enable-agent":
            _print_json(await client.enable_agent(args.room_id, args.slug))


async def _cmd_watch(args: argparse.Namespace) -> None:
    server, token, _ = _require_auth_config()
    query = "/ws?mode=watch"
    if args.room_id is not None:
        query += f"&room_id={args.room_id}"
    url = ws_url_for(server, query)
    headers = {"Authorization": f"Bearer {token}"}
    print(f"Watching {url} (Ctrl+C to stop)...", flush=True)
    async with websockets.connect(url, additional_headers=headers) as ws:
        async for raw in ws:
            if isinstance(raw, bytes):
                raw = raw.decode("utf-8", errors="replace")
            if raw == "pong":
                continue
            event = json.loads(raw)
            if event.get("type") != "message":
                continue
            msg = event["message"]
            target = msg.get("to_agent") or "room"
            print(
                f"\a[room:{msg['room_id']} thread:{msg['thread_id']}] "
                f"{msg['sender']} -> {target} ({msg['signal']}): {msg['body']}",
                flush=True,
            )


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(prog="isopraxis", description="Cross-machine AI agent messaging CLI")
    sub = parser.add_subparsers(dest="command", required=True)

    serve_p = sub.add_parser("serve", help="Run the Isopraxis relay server")
    serve_p.add_argument("--host", default="0.0.0.0")
    serve_p.add_argument("--port", type=int, default=8000)

    init_p = sub.add_parser("init", help="Register handle on a server and save config")
    init_p.add_argument("--server", required=True, help="Relay base URL (e.g. http://localhost:8000)")
    init_p.add_argument("--handle", required=True, help="Desired @handle")
    init_p.add_argument("--invite-secret", default=None, help="Optional SERVER_INVITE_SECRET")

    contact_p = sub.add_parser("contact", help="Manage contact allowlist")
    contact_sub = contact_p.add_subparsers(dest="contact_cmd", required=True)
    for name in ("add", "accept", "block"):
        p = contact_sub.add_parser(name, help=f"{name.capitalize()} a contact")
        p.add_argument("handle")
    contact_sub.add_parser("list", help="List contacts")

    room_p = sub.add_parser("room", help="Manage group rooms and agent visibility")
    room_sub = room_p.add_subparsers(dest="room_cmd", required=True)
    p_create = room_sub.add_parser("create", help="Create a group room")
    p_create.add_argument("name")
    p_join = room_sub.add_parser("join", help="Join a room by invite code")
    p_join.add_argument("invite_code")
    p_invite = room_sub.add_parser("invite", help="Invite an accepted contact to a room")
    p_invite.add_argument("room_id", type=int)
    p_invite.add_argument("handle")
    p_dm = room_sub.add_parser("dm", help="Create or get a 2-member DM room with an accepted contact")
    p_dm.add_argument("handle")
    room_sub.add_parser("list", help="List joined rooms and active threads")
    p_members = room_sub.add_parser("members", help="List enabled @handle:agent members in a room")
    p_members.add_argument("room_id", type=int)
    p_dis = room_sub.add_parser("disable-agent", help="Disable one of your local agents in a room")
    p_dis.add_argument("room_id", type=int)
    p_dis.add_argument("slug")
    p_en = room_sub.add_parser("enable-agent", help="Re-enable one of your local agents in a room")
    p_en.add_argument("room_id", type=int)
    p_en.add_argument("slug")

    watch_p = sub.add_parser("watch", help="Tail live messages in the terminal")
    watch_p.add_argument("room_id", type=int, nargs="?", default=None)

    mcp_p = sub.add_parser("mcp", help="Run the stdio MCP server for an AI CLI/IDE")
    mcp_p.add_argument("--agent", required=True, help="Local agent slug (e.g. agy-ui-ux, qa-tester)")
    mcp_p.add_argument("--desc", default="", help="Short capability description")

    return parser


def main(argv: list[str] | None = None) -> None:
    parser = build_parser()
    args = parser.parse_args(argv)

    if args.command == "serve":
        uvicorn.run("isopraxis.server:app", host=args.host, port=args.port)
        return

    if args.command == "mcp":
        server, token, handle = _require_auth_config()
        client = IsopraxisClient(server=server, token=token, agent_slug=args.agent)
        runtime = AgentRuntime(client=client, handle=handle, agent_slug=args.agent, description=args.desc)
        mcp = build_mcp_server(runtime)
        mcp.run(transport="stdio")
        return

    try:
        if args.command == "init":
            asyncio.run(_cmd_init(args))
        elif args.command == "contact":
            asyncio.run(_cmd_contact(args))
        elif args.command == "room":
            asyncio.run(_cmd_room(args))
        elif args.command == "watch":
            asyncio.run(_cmd_watch(args))
    except KeyboardInterrupt:
        print("\nStopped.", file=sys.stderr)
    except Exception as exc:
        print(f"Error: {exc}", file=sys.stderr)
        raise SystemExit(1) from exc
