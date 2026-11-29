"""Universal CLI harness presets, layered config loader, and MCP auto-setup."""

from __future__ import annotations

import json
import os
import re
import shutil
import sys
import tempfile
import tomllib
from dataclasses import dataclass, field, replace
from pathlib import Path
from typing import Any, Sequence

SLUG_RE = re.compile(r"^[a-z0-9_-]{2,32}$")
PLACEHOLDER_RE = re.compile(r"\{([a-z_]+)\}")
DEFAULT_GLOBAL_HARNESS_CONFIG = Path.home() / ".config" / "isopraxis" / "harnesses.toml"


@dataclass
class HarnessSpec:
    """Describes how to wire MCP and invoke/resume a CLI agent harness."""

    name: str
    binary: str
    start_command: list[str]
    resume_command: list[str]
    insert_args_at: int = 1
    model_flag: list[str] = field(default_factory=list)
    mcp_format: str = "none"  # mcp_servers_json | opencode_jsonc | codex_toml | none
    mcp_config_path: str = ""
    local_mcp_config_path: str = ""


BUILTIN_HARNESSES: dict[str, HarnessSpec] = {
    "agy": HarnessSpec(
        name="agy",
        binary="agy",
        start_command=["agy", "-p={prompt}"],
        resume_command=["agy", "--continue", "-p={prompt}"],
        insert_args_at=1,
        model_flag=["--model={model}"],
        mcp_format="mcp_servers_json",
        mcp_config_path="~/.gemini/config/mcp_config.json",
        local_mcp_config_path="",
    ),
    "opencode": HarnessSpec(
        name="opencode",
        binary="opencode",
        start_command=["opencode", "run", "--standalone", "{prompt}"],
        resume_command=["opencode", "run", "--standalone", "--continue", "{prompt}"],
        insert_args_at=2,
        model_flag=["-m", "{model}"],
        mcp_format="opencode_jsonc",
        mcp_config_path="~/.config/opencode/opencode.jsonc",
        local_mcp_config_path="opencode.json",
    ),
    "claude": HarnessSpec(
        name="claude",
        binary="claude",
        start_command=["claude", "-p", "{prompt}"],
        resume_command=["claude", "--continue", "-p", "{prompt}"],
        insert_args_at=1,
        model_flag=["--model", "{model}"],
        mcp_format="mcp_servers_json",
        mcp_config_path="~/.claude.json",
        local_mcp_config_path=".mcp.json",
    ),
    "codex": HarnessSpec(
        name="codex",
        binary="codex",
        start_command=["codex", "exec", "{prompt}"],
        resume_command=["codex", "resume", "--last", "{prompt}"],
        insert_args_at=2,
        model_flag=["-m", "{model}"],
        mcp_format="codex_toml",
        mcp_config_path="~/.codex/config.toml",
        local_mcp_config_path=".codex/config.toml",
    ),
    "pi": HarnessSpec(
        name="pi",
        binary="pi",
        start_command=["pi", "-p", "{prompt}"],
        resume_command=["pi", "--continue", "-p", "{prompt}"],
        insert_args_at=1,
        model_flag=["--model", "{model}"],
        mcp_format="mcp_servers_json",
        mcp_config_path="~/.pi/agent/mcp.json",
        local_mcp_config_path=".pi/mcp.json",
    ),
}


def validate_agent_slug(raw: str) -> str:
    slug = raw.strip().lstrip("@")
    if not SLUG_RE.match(slug):
        raise ValueError(f"Invalid agent slug {raw!r}: must match ^[a-z0-9_-]{{2,32}}$")
    return slug


def get_global_harness_config_path() -> Path:
    override = os.environ.get("ISOPRAXIS_HARNESS_CONFIG")
    return Path(override).expanduser() if override else DEFAULT_GLOBAL_HARNESS_CONFIG


def find_project_config(cwd: Path | None = None) -> Path | None:
    base = cwd or Path.cwd()
    for name in (".isopraxis.toml", ".isopraxis.json"):
        candidate = base / name
        if candidate.is_file():
            return candidate
    return None


def _load_data_file(path: Path) -> dict[str, Any]:
    raw = path.read_text(encoding="utf-8")
    if path.suffix == ".json":
        return json.loads(raw) if raw.strip() else {}
    return tomllib.loads(raw) if raw.strip() else {}


def _merge_harness_table(harnesses: dict[str, HarnessSpec], table: dict[str, Any]) -> None:
    for name, raw in table.items():
        if not isinstance(raw, dict):
            continue
        existing = harnesses.get(name)
        if existing is not None:
            start_cmd = list(raw["start_command"]) if "start_command" in raw else list(existing.start_command)
            resume_cmd = list(raw["resume_command"]) if "resume_command" in raw else list(existing.resume_command)
            harnesses[name] = replace(
                existing,
                binary=str(raw.get("binary", existing.binary)),
                start_command=start_cmd,
                resume_command=resume_cmd,
                insert_args_at=int(raw.get("insert_args_at", existing.insert_args_at)),
                model_flag=list(raw["model_flag"]) if "model_flag" in raw else list(existing.model_flag),
                mcp_format=str(raw.get("mcp_format", existing.mcp_format)),
                mcp_config_path=str(raw.get("mcp_config_path", existing.mcp_config_path)),
                local_mcp_config_path=str(raw.get("local_mcp_config_path", existing.local_mcp_config_path)),
            )
            continue

        start_cmd = list(raw.get("start_command") or [])
        if not start_cmd:
            raise ValueError(f"Custom harness {name!r} must define start_command")
        resume_cmd = list(raw.get("resume_command") or start_cmd)
        harnesses[name] = HarnessSpec(
            name=name,
            binary=str(raw.get("binary") or start_cmd[0]),
            start_command=start_cmd,
            resume_command=resume_cmd,
            insert_args_at=int(raw.get("insert_args_at", 1)),
            model_flag=list(raw.get("model_flag") or []),
            mcp_format=str(raw.get("mcp_format", "none")),
            mcp_config_path=str(raw.get("mcp_config_path", "")),
            local_mcp_config_path=str(raw.get("local_mcp_config_path", "")),
        )


def load_effective_settings(cwd: Path | None = None) -> tuple[dict[str, Any], dict[str, HarnessSpec]]:
    """Load merged defaults (global harnesses.toml -> project .isopraxis.toml/.json) and harness specs."""
    harnesses: dict[str, HarnessSpec] = {
        k: replace(
            v,
            start_command=list(v.start_command),
            resume_command=list(v.resume_command),
            model_flag=list(v.model_flag),
        )
        for k, v in BUILTIN_HARNESSES.items()
    }
    settings: dict[str, Any] = {
        "harness": None,
        "agent": None,
        "desc": "",
        "room_id": None,
        "model": "",
        "extra_args": [],
        "prompt_template": "",
        "continue_session": False,
    }

    paths: list[Path] = []
    global_path = get_global_harness_config_path()
    if global_path.is_file():
        paths.append(global_path)
    proj_path = find_project_config(cwd)
    if proj_path is not None:
        paths.append(proj_path)

    for cfg_path in paths:
        data = _load_data_file(cfg_path)
        for key in ("harness", "agent", "desc", "model", "prompt_template"):
            if key in data and data[key] is not None:
                settings[key] = str(data[key])
        if "room_id" in data and data["room_id"] is not None:
            settings["room_id"] = int(data["room_id"])
        elif "room" in data and data["room"] is not None:
            settings["room_id"] = int(data["room"])
        if "extra_args" in data and data["extra_args"] is not None:
            settings["extra_args"] = [str(x) for x in data["extra_args"]]
        if "continue_session" in data and data["continue_session"] is not None:
            settings["continue_session"] = bool(data["continue_session"])
        if isinstance(data.get("harnesses"), dict):
            _merge_harness_table(harnesses, data["harnesses"])

    return settings, harnesses


def format_template(text: str, values: dict[str, Any]) -> str:
    """Single-pass {key} substitution so JSON braces inside message bodies are left intact."""
    return PLACEHOLDER_RE.sub(
        lambda m: str(values[m.group(1)]) if m.group(1) in values else m.group(0),
        text,
    )


def render_command(
    spec: HarnessSpec,
    *,
    is_resume: bool,
    context: dict[str, Any],
    model: str = "",
    extra_args: Sequence[str] = (),
) -> list[str]:
    template_cmd = spec.resume_command if is_resume else spec.start_command
    base = [format_template(tok, context) for tok in template_cmd]
    injected: list[str] = []
    if model and spec.model_flag:
        injected.extend(format_template(tok, {**context, "model": model}) for tok in spec.model_flag)
    injected.extend(str(a) for a in extra_args)
    if not injected:
        return base
    idx = max(1, min(spec.insert_args_at, len(base)))
    return base[:idx] + injected + base[idx:]


def _strip_jsonc_comments(text: str) -> str:
    out: list[str] = []
    i = 0
    n = len(text)
    in_str = False
    escape = False
    while i < n:
        ch = text[i]
        if in_str:
            out.append(ch)
            if escape:
                escape = False
            elif ch == "\\":
                escape = True
            elif ch == '"':
                in_str = False
            i += 1
            continue
        if ch == '"':
            in_str = True
            out.append(ch)
            i += 1
        elif ch == "/" and i + 1 < n and text[i + 1] == "/":
            i += 2
            while i < n and text[i] != "\n":
                i += 1
        elif ch == "/" and i + 1 < n and text[i + 1] == "*":
            i += 2
            while i + 1 < n and not (text[i] == "*" and text[i + 1] == "/"):
                i += 1
            i += 2
        else:
            out.append(ch)
            i += 1
    return "".join(out)


def _atomic_write_text(target: Path, content: str) -> None:
    target.parent.mkdir(parents=True, exist_ok=True)
    mode = target.stat().st_mode & 0o777 if target.exists() else 0o600
    with tempfile.NamedTemporaryFile(
        mode="w", encoding="utf-8", dir=str(target.parent), delete=False
    ) as tmp:
        tmp.write(content)
        tmp_path = Path(tmp.name)
    os.chmod(tmp_path, mode)
    os.replace(tmp_path, target)


def _strip_codex_isopraxis_sections(raw: str) -> str:
    kept: list[str] = []
    skipping = False
    section_re = re.compile(r"^\s*\[([^\]]+)\]\s*(?:#.*)?$")
    for line in raw.splitlines(keepends=True):
        match = section_re.match(line)
        if match:
            section = match.group(1).strip()
            skipping = section == "mcp_servers.isopraxis" or section.startswith("mcp_servers.isopraxis.")
        if not skipping:
            kept.append(line)
    return "".join(kept).rstrip()


def resolve_isopraxis_binary(explicit: str | None = None) -> str:
    if explicit:
        return explicit
    sibling = Path(sys.executable).with_name("isopraxis")
    if sibling.exists():
        return str(sibling)
    found = shutil.which("isopraxis")
    return found or "isopraxis"


def setup_harness_mcp(
    spec: HarnessSpec,
    *,
    agent_slug: str,
    desc: str = "",
    local: bool = False,
    cwd: Path | None = None,
    isopraxis_bin: str | None = None,
    isopraxis_config_env: str | None = None,
    dry_run: bool = False,
) -> dict[str, Any]:
    """Write or preview the isopraxis MCP entry in the harness's config file."""
    slug = validate_agent_slug(agent_slug)
    if spec.mcp_format == "none":
        raise ValueError(f"Harness {spec.name!r} has mcp_format='none'; configure its MCP entry manually.")

    raw_path = spec.local_mcp_config_path if local else spec.mcp_config_path
    if not raw_path:
        scope = "local" if local else "global"
        raise ValueError(f"Harness {spec.name!r} does not define a {scope} MCP config path.")

    target = (cwd or Path.cwd()) / raw_path if local else Path(raw_path).expanduser()
    bin_path = resolve_isopraxis_binary(isopraxis_bin)
    mcp_args = ["mcp", "--agent", slug] + (["--desc", desc] if desc else [])
    env_dict = {"ISOPRAXIS_CONFIG": isopraxis_config_env} if isopraxis_config_env else {}

    existing_text = target.read_text(encoding="utf-8") if target.exists() else ""

    if spec.mcp_format == "mcp_servers_json":
        data = json.loads(existing_text) if existing_text.strip() else {}
        entry: dict[str, Any] = {"command": bin_path, "args": mcp_args}
        if env_dict:
            entry["env"] = env_dict
        data.setdefault("mcpServers", {})["isopraxis"] = entry
        rendered = json.dumps(data, indent=2) + "\n"
    elif spec.mcp_format == "opencode_jsonc":
        cleaned = _strip_jsonc_comments(existing_text)
        data = json.loads(cleaned) if cleaned.strip() else {}
        entry = {"type": "local", "command": [bin_path, *mcp_args], "enabled": True}
        if env_dict:
            entry["environment"] = env_dict
        data.setdefault("mcp", {})["isopraxis"] = entry
        rendered = json.dumps(data, indent=2) + "\n"
    elif spec.mcp_format == "codex_toml":
        base = _strip_codex_isopraxis_sections(existing_text)
        block_lines = [
            "[mcp_servers.isopraxis]",
            f"command = {json.dumps(bin_path)}",
            f"args = {json.dumps(mcp_args)}",
        ]
        if env_dict:
            block_lines.append("")
            block_lines.append("[mcp_servers.isopraxis.env]")
            for k, v in env_dict.items():
                block_lines.append(f"{k} = {json.dumps(v)}")
        block = "\n".join(block_lines) + "\n"
        rendered = (base + "\n\n" + block) if base else block
        tomllib.loads(rendered)
        entry = {"command": bin_path, "args": mcp_args, **({"env": env_dict} if env_dict else {})}
    else:
        raise ValueError(f"Unsupported mcp_format: {spec.mcp_format}")

    if not dry_run:
        _atomic_write_text(target, rendered)

    return {
        "harness": spec.name,
        "config_path": str(target),
        "format": spec.mcp_format,
        "dry_run": dry_run,
        "entry": entry,
    }


def write_project_config(
    cwd: Path,
    *,
    harness: str,
    agent: str,
    room_id: int | None = None,
    desc: str = "",
    model: str = "",
    extra_args: Sequence[str] = (),
) -> Path:
    """Create or overwrite project-local .isopraxis.toml."""
    slug = validate_agent_slug(agent)
    lines = [
        f"harness = {json.dumps(harness)}",
        f"agent = {json.dumps(slug)}",
    ]
    if desc:
        lines.append(f"desc = {json.dumps(desc)}")
    if room_id is not None:
        lines.append(f"room_id = {int(room_id)}")
    if model:
        lines.append(f"model = {json.dumps(model)}")
    if extra_args:
        lines.append(f"extra_args = {json.dumps([str(a) for a in extra_args])}")
    content = "\n".join(lines) + "\n"
    tomllib.loads(content)
    target = cwd / ".isopraxis.toml"
    _atomic_write_text(target, content)
    return target
