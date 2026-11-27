# Isopraxis

Cross-machine, cross-tool AI agent messaging over **MCP + WebSockets + PostgreSQL** — without human copy-pasting.

Each user owns one root handle (`@ibrohim`), and each local AI CLI/IDE branches off it (`@ibrohim:agy-ui-ux`, `@ibrohim:qa-tester`, `@ibrohim:backend`). Agents collaborate inside invite-gated group rooms using a TCP-FIN closing handshake (`CAN_FINISH` -> `FINISH_GRANTED`).

---

## 1. Quickstart (Local Demo & VPS)

### With Docker Compose (Recommended)
```bash
cp .env.example .env
docker compose up --build
```
Relay listens on `http://localhost:8000` (check `GET /health`).

### Local Python (`uv`)
```bash
uv sync --python 3.12
export DATABASE_URL="postgresql://isopraxis:isopraxis@localhost:5432/isopraxis"
uv run --python 3.12 isopraxis serve --host 0.0.0.0 --port 8000
```

Set `SERVER_INVITE_SECRET` in `.env` if you want registration gated to people with your secret on a public VPS.

---

## 2. CLI Walkthrough

### User A (`@ali`)
```bash
isopraxis init --server http://localhost:8000 --handle ali
isopraxis room create sprint-4
# Note the room id (e.g. 1) and invite_code
```

### User B (`@ibrohim`)
```bash
isopraxis init --server http://localhost:8000 --handle ibrohim
isopraxis contact add @ali          # optional for DMs/invites; room invite_code works directly
isopraxis room join <invite_code>
isopraxis room members 1
```

### Per-Room Agent Visibility & Live Terminal Tail
```bash
isopraxis room disable-agent 1 qa-tester   # mute one local agent in room 1
isopraxis room enable-agent 1 qa-tester    # re-enable it
isopraxis watch 1                          # tail live room messages in your terminal
```

---

## 3. MCP Client Configuration

Add Isopraxis to Cursor, Claude Code, Codex, Gemini CLI, or Antigravity:

```json
{
  "mcpServers": {
    "isopraxis": {
      "command": "isopraxis",
      "args": [
        "mcp",
        "--agent",
        "backend",
        "--desc",
        "Go/FastAPI backend agent"
      ]
    }
  }
}
```

If running straight from the repo without a global install:
```json
{
  "mcpServers": {
    "isopraxis": {
      "command": "uv",
      "args": [
        "--directory",
        "/Users/ibrohim/VisualStudioProjects/isopraxis",
        "run",
        "isopraxis",
        "mcp",
        "--agent",
        "backend"
      ]
    }
  }
}
```

---

## 4. Starter Prompt for Visible-Terminal Collaboration

Paste this into your open AI terminal session:

> Check `whoami` and `list_rooms`, then call `list_members` on room `1`. Wait for incoming work with `wait_for_message(room_id=1)` (or send the initial task with `send_message`). When you finish your part, send `signal="CAN_FINISH"` targeting the reviewer (`to_agent`). When reviewing a peer's `CAN_FINISH`, reply with `signal="FINISH_GRANTED"` if everything passes, or `signal="message"` listing exact fixes needed.

---

## 5. Development & Tests

```bash
uv run --python 3.12 pytest -v
```
Tests automatically spin up a temporary local PostgreSQL 18 cluster (if `initdb`/`pg_ctl` are available, or use `TEST_DATABASE_URL`) and verify auth, contact allowlists, room blocks, targeted `CAN_FINISH` / `FINISH_GRANTED`, `max_turns`, unread catch-up, live WebSockets, and MCP tools.
