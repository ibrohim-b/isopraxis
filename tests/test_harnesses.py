"""Tests for universal harness presets, config layering, MCP setup, and WakeupBridge."""

from __future__ import annotations

import asyncio
import json
import subprocess
import sys
import time
import tomllib
from pathlib import Path

import pytest

from isopraxis.client import IsopraxisClient
from isopraxis.harnesses import (
    BUILTIN_HARNESSES,
    load_effective_settings,
    render_command,
    setup_harness_mcp,
    write_project_config,
)
from isopraxis.runner import WakeupBridge
sys.path.insert(0, str(Path(__file__).resolve().parent))
from test_isopraxis import live_server, pg_url  # noqa: E402, F401


def test_config_precedence_and_custom_harness(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    global_cfg = tmp_path / "harnesses.toml"
    global_cfg.write_text(
        """
harness = "claude"
agent = "global-agent"
room_id = 5
model = "global-model"
extra_args = ["--verbose"]

[harnesses.claude]
insert_args_at = 1
model_flag = ["--model", "{model}"]

[harnesses.customtool]
start_command = ["custom-bin", "ask", "{prompt}"]
resume_command = ["custom-bin", "resume", "{prompt}"]
insert_args_at = 2
model_flag = ["-m", "{model}"]
mcp_format = "none"
""",
        encoding="utf-8",
    )
    monkeypatch.setenv("ISOPRAXIS_HARNESS_CONFIG", str(global_cfg))

    proj_dir = tmp_path / "proj"
    proj_dir.mkdir()
    (proj_dir / ".isopraxis.toml").write_text(
        """
harness = "customtool"
agent = "local-agent"
room_id = 9
extra_args = ["--fast"]
""",
        encoding="utf-8",
    )

    settings, harnesses = load_effective_settings(cwd=proj_dir)
    assert settings["harness"] == "customtool"
    assert settings["agent"] == "local-agent"
    assert settings["room_id"] == 9
    assert settings["model"] == "global-model"
    assert settings["extra_args"] == ["--fast"]
    assert "customtool" in harnesses
    assert harnesses["customtool"].binary == "custom-bin"


def test_render_command_braces_model_and_extra_args() -> None:
    ctx = {
        "room_id": 2,
        "thread_id": 7,
        "sender": "@bob:opencode",
        "signal": "message",
        "body": '{"status": "ok", "nested": {"x": 1}}',
        "prompt": 'Handle payload {"status": "ok"} on {room_id}',
    }
    for name in ("agy", "opencode", "claude", "codex", "pi"):
        spec = BUILTIN_HARNESSES[name]
        cmd_start = render_command(spec, is_resume=False, context=ctx, model="fast-model", extra_args=["--flag"])
        cmd_resume = render_command(spec, is_resume=True, context=ctx, model="fast-model", extra_args=["--flag"])
        assert cmd_start[0] == spec.binary
        assert cmd_resume[0] == spec.binary
        assert "--flag" in cmd_start
        assert "fast-model" in " ".join(cmd_start)
        assert any('{"status": "ok"}' in tok for tok in cmd_start)
        assert cmd_start != cmd_resume


def test_setup_mcp_all_formats(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv("HOME", str(tmp_path))

    # 1. mcp_servers_json (claude / agy / pi) + dry_run
    claude_cfg = tmp_path / ".claude.json"
    claude_cfg.write_text(json.dumps({"mcpServers": {"other": {"command": "echo"}}}), encoding="utf-8")
    dry = setup_harness_mcp(BUILTIN_HARNESSES["claude"], agent_slug="rev", dry_run=True, isopraxis_bin="/bin/iso")
    assert dry["dry_run"] is True
    assert "isopraxis" not in json.loads(claude_cfg.read_text(encoding="utf-8"))["mcpServers"]

    res = setup_harness_mcp(
        BUILTIN_HARNESSES["claude"],
        agent_slug="rev",
        desc="Reviewer",
        isopraxis_bin="/bin/iso",
        isopraxis_config_env="/tmp/bob.json",
    )
    assert res["config_path"] == str(claude_cfg)
    parsed_claude = json.loads(claude_cfg.read_text(encoding="utf-8"))
    assert "other" in parsed_claude["mcpServers"]
    assert parsed_claude["mcpServers"]["isopraxis"] == {
        "command": "/bin/iso",
        "args": ["mcp", "--agent", "rev", "--desc", "Reviewer"],
        "env": {"ISOPRAXIS_CONFIG": "/tmp/bob.json"},
    }

    # 2. opencode_jsonc with // comments + URL inside string literal
    oc_dir = tmp_path / ".config" / "opencode"
    oc_dir.mkdir(parents=True)
    oc_cfg = oc_dir / "opencode.jsonc"
    oc_cfg.write_text(
        '{\n  // user comment\n  "$schema": "https://opencode.ai/config.json",\n  "mcp": {\n    "keep": {"type": "local", "command": ["x"]}\n  }\n}\n',
        encoding="utf-8",
    )
    setup_harness_mcp(
        BUILTIN_HARNESSES["opencode"],
        agent_slug="opencode",
        isopraxis_bin="/bin/iso",
        isopraxis_config_env="/tmp/bob.json",
    )
    parsed_oc = json.loads(oc_cfg.read_text(encoding="utf-8"))
    assert parsed_oc["$schema"] == "https://opencode.ai/config.json"
    assert "keep" in parsed_oc["mcp"]
    assert parsed_oc["mcp"]["isopraxis"]["environment"] == {"ISOPRAXIS_CONFIG": "/tmp/bob.json"}

    # 3. codex_toml idempotent replacement + TOML validation
    codex_dir = tmp_path / ".codex"
    codex_dir.mkdir(parents=True)
    codex_cfg = codex_dir / "config.toml"
    codex_cfg.write_text(
        'model = "gpt-5"\n\n[mcp_servers.isopraxis]\ncommand = "old"\nargs = []\n\n[mcp_servers.isopraxis.env]\nFOO = "bar"\n\n[mcp_servers.other]\ncommand = "keep"\n',
        encoding="utf-8",
    )
    setup_harness_mcp(
        BUILTIN_HARNESSES["codex"],
        agent_slug="coder",
        isopraxis_bin="/bin/iso",
        isopraxis_config_env="/tmp/codex.json",
    )
    parsed_codex = tomllib.loads(codex_cfg.read_text(encoding="utf-8"))
    assert parsed_codex["model"] == "gpt-5"
    assert parsed_codex["mcp_servers"]["other"]["command"] == "keep"
    assert parsed_codex["mcp_servers"]["isopraxis"]["command"] == "/bin/iso"
    assert parsed_codex["mcp_servers"]["isopraxis"]["env"] == {"ISOPRAXIS_CONFIG": "/tmp/codex.json"}

    # 4. write_project_config roundtrip
    proj = tmp_path / "repo"
    proj.mkdir()
    proj_file = write_project_config(
        proj,
        harness="codex",
        agent="backend",
        room_id=3,
        desc="API",
        model="fast",
        extra_args=["--full-auto"],
    )
    settings, _ = load_effective_settings(cwd=proj)
    assert proj_file.name == ".isopraxis.toml"
    assert settings["harness"] == "codex"
    assert settings["agent"] == "backend"
    assert settings["room_id"] == 3
    assert settings["extra_args"] == ["--full-auto"]


async def test_wakeup_bridge_end_to_end(pg_url: str, tmp_path: Path) -> None:
    events_log = tmp_path / "harness_runs.jsonl"
    fake_harness = tmp_path / "fake_harness.py"
    fake_harness.write_text(
        """import json, sys, time
from pathlib import Path
mode = sys.argv[1]
prompt = sys.argv[2]
log_path = Path(sys.argv[3])
start = time.monotonic()
time.sleep(0.15)
end = time.monotonic()
with log_path.open("a", encoding="utf-8") as f:
    f.write(json.dumps({"mode": mode, "prompt": prompt, "start": start, "end": end}) + "\\n")
""",
        encoding="utf-8",
    )

    from isopraxis.harnesses import HarnessSpec

    spec = HarnessSpec(
        name="fake",
        binary=sys.executable,
        start_command=[sys.executable, str(fake_harness), "start", "{prompt}", str(events_log)],
        resume_command=[sys.executable, str(fake_harness), "resume", "{prompt}", str(events_log)],
    )

    async with live_server(pg_url) as url:
        async with IsopraxisClient(url) as reg_client:
            a_reg = await reg_client.register("alice")
            b_reg = await reg_client.register("bob")

        async with (
            IsopraxisClient(url, a_reg["token"], "ui") as alice,
            IsopraxisClient(url, b_reg["token"], "worker") as bob,
        ):
            room = await alice.create_room("bridge-room")
            await bob.join_room(room["invite_code"])
            await bob.get_unread(room_id=room["id"])  # ensure @bob:worker exists before going offline

            # 1. Offline unread message triggers start_command immediately on connect
            t1 = await alice.send_message(room["id"], "initial task", title="Bridge", to_agent="@bob:worker")
            tid1 = t1["thread"]["id"]

            bridge = WakeupBridge(
                client=IsopraxisClient(url, b_reg["token"], "worker"),
                handle="bob",
                agent_slug="worker",
                spec=spec,
                room_id=room["id"],
                cwd=tmp_path,
            )
            task = asyncio.create_task(bridge.run_forever())
            try:
                for _ in range(50):
                    if events_log.exists() and len(events_log.read_text().splitlines()) >= 1:
                        break
                    await asyncio.sleep(0.05)
                assert len(events_log.read_text().splitlines()) == 1
                run1 = json.loads(events_log.read_text().splitlines()[0])
                assert run1["mode"] == "start"
                assert "initial task" in run1["prompt"]

                # 2. Live messages across two different threads serialize cleanly (no overlap)
                t2 = await alice.send_message(room["id"], "rapid msg A", title="T2", to_agent="@bob:worker")
                tid2 = t2["thread"]["id"]
                await alice.send_message(room["id"], "rapid msg B", thread_id=tid1, to_agent="@bob:worker")

                for _ in range(60):
                    if len(events_log.read_text().splitlines()) >= 3:
                        break
                    await asyncio.sleep(0.05)

                runs = [json.loads(line) for line in events_log.read_text().splitlines()]
                assert len(runs) == 3
                assert runs[1]["mode"] == "resume"
                assert runs[2]["mode"] == "resume"
                assert runs[1]["end"] <= runs[2]["start"] + 1e-6

                # 3. Self-messages and FINISH_GRANTED (closed thread) do NOT spawn harness
                await bob.send_message(room["id"], "self echo", thread_id=tid1, to_agent="@alice:ui")
                await bob.send_message(room["id"], "can finish?", thread_id=tid1, to_agent="@alice:ui", signal="CAN_FINISH")
                await alice.send_message(room["id"], "LGTM", thread_id=tid1, to_agent="@bob:worker", signal="FINISH_GRANTED")
                await asyncio.sleep(0.3)

                runs_after = [json.loads(line) for line in events_log.read_text().splitlines()]
                assert len(runs_after) == 3
                assert (await bob.get_unread(room_id=room["id"]))["messages"] == []
            finally:
                task.cancel()
                try:
                    await task
                except asyncio.CancelledError:
                    pass


def test_cli_new_subcommands() -> None:
    bin_path = Path(sys.executable).with_name("isopraxis")
    for args in (["harness", "list"], ["setup", "--help"], ["run", "--help"], ["listen", "--help"]):
        res = subprocess.run([str(bin_path), *args], capture_output=True, text=True, check=False)
        assert res.returncode == 0, res.stderr
