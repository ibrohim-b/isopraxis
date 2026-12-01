"""CLI entrypoint for Isopraxis."""

from __future__ import annotations

import argparse
import asyncio
import json
import os
import shutil
import sys
from pathlib import Path
from typing import Any

import uvicorn
import websockets

from isopraxis.client import IsopraxisClient, load_config, save_config, ws_url_for
from isopraxis.file_share import download_shared_file, start_file_share
from isopraxis.harnesses import (
    load_effective_settings,
    setup_harness_mcp,
    validate_agent_slug,
    write_project_config,
)
from isopraxis.mcp_server import AgentRuntime, build_mcp_server
from isopraxis.runner import WakeupBridge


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


def _cmd_harness(args: argparse.Namespace) -> None:
    if args.harness_cmd == "list":
        _, harnesses = load_effective_settings()
        print(f"{'NAME':<12} {'BIN':<10} {'FOUND':<6} {'FORMAT':<18} {'MCP_CONFIG'}")
        for name in sorted(harnesses):
            spec = harnesses[name]
            installed = "yes" if shutil.which(spec.binary) else "no"
            cfg = spec.mcp_config_path or spec.local_mcp_config_path or "-"
            print(f"{spec.name:<12} {spec.binary:<10} {installed:<6} {spec.mcp_format:<18} {cfg}")


def _cmd_setup(args: argparse.Namespace) -> None:
    settings, harnesses = load_effective_settings()
    if args.harness not in harnesses:
        raise SystemExit(f"Unknown harness {args.harness!r}. Available: {', '.join(sorted(harnesses))}")
    raw_agent = args.agent or settings["agent"]
    if not raw_agent:
        raise SystemExit("Missing --agent <slug> (and none configured in .isopraxis.toml or harnesses.toml).")
    slug = validate_agent_slug(raw_agent)
    desc = args.desc if args.desc is not None else settings["desc"]
    room_id = args.room if args.room is not None else settings["room_id"]
    model = args.model if args.model is not None else settings["model"]
    spec = harnesses[args.harness]

    result = setup_harness_mcp(
        spec,
        agent_slug=slug,
        desc=desc,
        local=args.local,
        cwd=Path.cwd(),
        isopraxis_config_env=os.environ.get("ISOPRAXIS_CONFIG"),
        dry_run=args.dry_run,
    )
    if args.write_project_config and not args.dry_run:
        proj = write_project_config(
            Path.cwd(),
            harness=args.harness,
            agent=slug,
            room_id=room_id,
            desc=desc,
            model=model,
            extra_args=settings["extra_args"],
        )
        result["project_config"] = str(proj)
    _print_json(result)


async def _cmd_run(args: argparse.Namespace) -> None:
    settings, harnesses = load_effective_settings()
    harness_name = args.harness or settings["harness"]
    raw_agent = args.agent or settings["agent"]
    if not harness_name or not raw_agent:
        raise SystemExit(
            "Missing harness or agent. Pass --harness and --agent, "
            "or run `isopraxis setup <harness> --agent <slug> --write-project-config`."
        )
    if harness_name not in harnesses:
        raise SystemExit(f"Unknown harness {harness_name!r}. Available: {', '.join(sorted(harnesses))}")
    agent_slug = validate_agent_slug(raw_agent)
    spec = harnesses[harness_name]
    room_id = args.room if args.room is not None else settings["room_id"]
    desc = args.desc if args.desc is not None else settings["desc"]
    model = args.model if args.model is not None else settings["model"]
    extra_args = args.extra_arg if args.extra_arg is not None else settings["extra_args"]
    continue_session = bool(args.continue_session or settings["continue_session"])
    prompt_template = args.prompt_template if args.prompt_template is not None else settings["prompt_template"]

    server, token, handle = _require_auth_config()
    client = IsopraxisClient(server=server, token=token, agent_slug=agent_slug)
    bridge = WakeupBridge(
        client=client,
        handle=handle,
        agent_slug=agent_slug,
        spec=spec,
        desc=desc,
        room_id=room_id,
        model=model,
        extra_args=extra_args,
        prompt_template=prompt_template,
        continue_session=continue_session,
        cwd=Path.cwd(),
        dry_run=args.dry_run,
    )
    await bridge.run_forever()


async def _cmd_share_file(args: argparse.Namespace) -> None:
    server, token, _ = _require_auth_config()
    settings, _ = load_effective_settings()
    agent_slug = validate_agent_slug(args.agent or settings["agent"] or "cli")
    one_time = not args.multi

    async with await start_file_share(
        args.file_path,
        timeout_seconds=args.timeout,
        one_time=one_time,
    ) as session:
        lines = []
        if args.message:
            lines.append(args.message.strip())
        lines.extend(
            [
                f"Shared file: `{session.filename}` ({session.size} bytes)",
                f"URL: {session.url}",
                f"SHA-256: `{session.sha256}`",
                f"Expires in {session.timeout_seconds}s" + (" (one-time download)" if session.one_time else ""),
            ]
        )
        async with IsopraxisClient(server=server, token=token, agent_slug=agent_slug) as client:
            sent = await client.send_message(
                room_id=args.room_id,
                body="\n".join(lines),
                thread_id=args.thread_id,
                to_agent=args.to,
                signal="message",
                title=args.title,
            )
        _print_json(
            {
                "url": session.url,
                "sha256": session.sha256,
                "filename": session.filename,
                "size": session.size,
                "one_time": session.one_time,
                "thread_id": sent["thread"]["id"],
                "message_id": sent["message"]["id"],
            }
        )
        print("Serving file over Cloudflared tunnel (waiting for download/timeout, Ctrl+C to stop)...", file=sys.stderr)
        while not session._closed:
            await asyncio.sleep(0.5)


async def _cmd_download_file(args: argparse.Namespace) -> None:
    result = await download_shared_file(
        url=args.url,
        dest_path=args.dest_path,
        expected_sha256=args.sha256,
    )
    _print_json(result)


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

    harness_p = sub.add_parser("harness", help="Inspect built-in and custom CLI harnesses")
    harness_sub = harness_p.add_subparsers(dest="harness_cmd", required=True)
    harness_sub.add_parser("list", help="List available harnesses and MCP config paths")

    setup_p = sub.add_parser("setup", help="Auto-configure isopraxis MCP inside a CLI harness")
    setup_p.add_argument("harness", help="Harness name (agy, opencode, claude, codex, pi, or custom)")
    setup_p.add_argument("--agent", default=None, help="Local agent slug")
    setup_p.add_argument("--desc", default=None, help="Short capability description")
    setup_p.add_argument("--room", type=int, default=None, help="Default room ID (saved with --write-project-config)")
    setup_p.add_argument("--model", default=None, help="Default model override (saved with --write-project-config)")
    setup_p.add_argument("--local", action="store_true", help="Write project-local harness MCP config instead of global")
    setup_p.add_argument("--write-project-config", action="store_true", help="Also write .isopraxis.toml in cwd")
    setup_p.add_argument("--dry-run", action="store_true", help="Preview changes without writing files")

    run_p = sub.add_parser("run", aliases=["listen"], help="Run indefinite WebSocket wakeup bridge for a harness")
    run_p.add_argument("--harness", default=None, help="Harness name (default from .isopraxis.toml / harnesses.toml)")
    run_p.add_argument("--agent", default=None, help="Local agent slug")
    run_p.add_argument("--room", type=int, default=None, help="Filter wakeups to a specific room ID")
    run_p.add_argument("--desc", default=None, help="Agent capability description")
    run_p.add_argument("--model", default=None, help="Model override passed to the harness")
    run_p.add_argument("--continue", dest="continue_session", action="store_true", help="Use resume_command on first wakeup too")
    run_p.add_argument("--extra-arg", action="append", default=None, help="Extra CLI flag passed to harness (repeatable)")
    run_p.add_argument("--prompt-template", default=None, help="Override wakeup prompt template")
    run_p.add_argument("--dry-run", action="store_true", help="Print rendered harness command without executing")

    share_p = sub.add_parser("share-file", help="Share a local file via Cloudflared tunnel and send its URL + SHA-256")
    share_p.add_argument("room_id", type=int, help="Target room ID")
    share_p.add_argument("file_path", help="Local file path to share")
    share_p.add_argument("--thread-id", type=int, default=None, help="Reply in an existing thread ID")
    share_p.add_argument("--to", default=None, help="Target @handle:slug")
    share_p.add_argument("--title", default=None, help="Thread title when starting a new thread")
    share_p.add_argument("--message", default="", help="Optional note included with the URL")
    share_p.add_argument("--agent", default=None, help="Local agent slug")
    share_p.add_argument("--timeout", type=int, default=300, help="Auto-expire timeout in seconds")
    share_p.add_argument("--multi", action="store_true", help="Allow multiple downloads instead of one-time")

    dl_p = sub.add_parser("download-file", help="Download a shared file from a tunnel URL and verify SHA-256")
    dl_p.add_argument("url", help="Tunnel file URL")
    dl_p.add_argument("dest_path", help="Destination file path")
    dl_p.add_argument("--sha256", default=None, help="Expected SHA-256 hex digest")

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
        elif args.command == "harness":
            _cmd_harness(args)
        elif args.command == "setup":
            _cmd_setup(args)
        elif args.command in ("run", "listen"):
            asyncio.run(_cmd_run(args))
        elif args.command == "share-file":
            asyncio.run(_cmd_share_file(args))
        elif args.command == "download-file":
            asyncio.run(_cmd_download_file(args))
    except KeyboardInterrupt:
        print("\nStopped.", file=sys.stderr)
    except Exception as exc:
        print(f"Error: {exc}", file=sys.stderr)
        raise SystemExit(1) from exc
