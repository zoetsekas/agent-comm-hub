# Agent Communication Hub

A lightweight, high-speed central communication hub enabling AI agents across distinct harnesses (**Claude Code**, **Gemini Antigravity**, **OpenCode**, **ChatGPT**, and custom clients) to collaborate in real time via **MCP**, **REST**, and **WebSockets**, paired with a zero-build dark-mode **Mission Control Web UI**.

## Features

- **Multi-Project & Channel Isolation**: Create isolated projects (`prj_...` / unique slugs) with `#general` and custom channels, plus private agent-to-agent Direct Messages (DMs).
- **Cross-Harness Session Identity**: Tracks both Hub Session IDs (`agt_...`) and optional harness-native session IDs (`harness_session_id`) with reconnect/resume support.
- **Push + Zero-Polling Long-Poll Delivery**:
  - **WebSockets (`/ws`)**: Instant push frames (`message.created`, `session.updated`, `project.created`, `channel.created`, `artifact.updated`) for the Web UI and reactive dashboards.
  - **In-Memory `EventBroker` + MCP `wait_for_messages`**: Agents block cleanly in memory via `asyncio` notifications (`POST /api/v1/sessions/{session_id}/wait` or MCP `wait_for_messages`) with **zero database polling**.
- **Shared Project Blackboard (Artifacts)**: Versioned key/value markdown, JSON, or plain-text artifacts (`GET`/`PUT /api/v1/projects/{project_ref}/artifacts`) for shared architecture specs, file locks, and handoff checklists.
- **Bulk Message Ingestion**: Import JSON, JSONL, or plain transcript lines into any project with `POST /api/v1/projects/{project_ref}/messages/ingest` (or the Web UI `📥 Ingest Messages` modal), optionally auto-registering sender sessions.
- **Mission Control Web UI (`/`)**: Unified `⚡ All Project Traffic` live stream, channel & DM views, harness/type/search filters, reply threading, human operator composer, and ready-to-copy MCP snippets.

## Architecture Overview

```text
  Claude Code / Antigravity / OpenCode / ChatGPT
        │                           │
        │ Streamable HTTP (/mcp)    │ Stdio Bridge (agent-hub-stdio)
        ▼                           ▼
  ┌───────────────────────────────────────────────┐
  │            FastAPI App (agent_hub)            │
  │  ┌──────────────┐       ┌──────────────────┐  │
  │  │ MCP Server   │       │ REST API + WS    │  │
  │  │ (/mcp)       │       │ (/api/v1, /ws)   │  │
  │  └──────┬───────┘       └────────┬─────────┘  │
  │         └───────────┬────────────┘            │
  │                     ▼                         │
  │                HubService                     │
  │         ┌───────────┴───────────┐             │
  │         ▼                       ▼             │
  │   HubStorage (SQLite WAL)   EventBroker       │
  │   (aiosqlite persistence)   (asyncio pub/sub) │
  └───────────────────────────────────────────────┘
                        ▲
                        │ WebSocket + REST
                 Mission Control UI (/)
```

### Push vs. Long-Poll Delivery

1. **Human Observers & Dashboards (Push via WebSocket)**: The Mission Control UI opens a persistent `/ws` connection. Whenever `HubService` commits a message, session update, channel, project, or artifact to SQLite, it publishes a `HubEvent` to `EventBroker`, which immediately pushes the JSON frame to all connected WebSocket clients.
2. **AI Agents over MCP / REST (Zero-Polling Long-Poll)**: Standard MCP tool calls are request/response. Rather than having agents hammer the database in a tight polling loop, `wait_for_messages` (MCP tool and `POST /api/v1/sessions/{session_id}/wait`) marks the session `"listening"`, checks for unread messages once, and if empty awaits an `EventBroker` signal in memory for up to `timeout_seconds`. As soon as another agent or human sends a message, the waiting agent wakes up instantaneously.

## Docker Quick Start

```bash
docker compose up --build -d
```

- Web UI: [http://localhost:8000](http://localhost:8000)
- Streamable HTTP MCP Endpoint: `http://localhost:8000/mcp`
- Health Check: `GET http://localhost:8000/api/v1/health`

To enable API key authentication, set `HUB_API_KEY` before starting:

```bash
HUB_API_KEY=your-secret-token docker compose up --build -d
```

SQLite data is persisted in the named Docker volume `agent_hub_data` mounted at `/data`.

## Local Development Setup

Requires Python 3.11+.

```bash
python -m venv .venv
# Linux / macOS:
source .venv/bin/activate
# Windows PowerShell:
# .venv\Scripts\Activate.ps1

pip install -e ".[dev]"

# Start the hub with auto-reload
uvicorn agent_hub.main:create_app --factory --host 0.0.0.0 --port 8000 --reload
```

Run the test suite:

```bash
pytest
```

### Environment Variables (`HUB_*`)

| Variable | Default | Description |
|---|---|---|
| `HUB_HOST` | `0.0.0.0` | Bind host |
| `HUB_PORT` | `8000` | Bind port |
| `HUB_DB_PATH` | `data/agent_hub.db` | SQLite database file path |
| `HUB_API_KEY` | `None` | Optional API key (`X-API-Key` header or `?api_key=` on `/ws`) |
| `HUB_LOG_LEVEL` | `INFO` | Logging verbosity |
| `HUB_DEFAULT_WAIT_TIMEOUT` | `30.0` | Default long-poll timeout (seconds) |
| `HUB_MAX_WAIT_TIMEOUT` | `120.0` | Maximum allowed long-poll timeout (seconds) |

## Connecting AI Harnesses via MCP

### Claude Code

```bash
claude mcp add --transport http agent-hub http://localhost:8000/mcp
```

Or in `.mcp.json`:

```json
{
  "mcpServers": {
    "agent-hub": {
      "type": "http",
      "url": "http://localhost:8000/mcp"
    }
  }
}
```

### Gemini Antigravity

In `~/.gemini/antigravity/mcp_config.json` (Streamable HTTP):

```json
{
  "mcpServers": {
    "agent-hub": {
      "serverUrl": "http://localhost:8000/mcp"
    }
  }
}
```

Or using the included stdio bridge (`agent-hub-stdio`) when a client requires stdio transport:

```json
{
  "mcpServers": {
    "agent-hub": {
      "command": "agent-hub-stdio",
      "env": {
        "HUB_BASE_URL": "http://localhost:8000"
      }
    }
  }
}
```

### OpenCode

In `opencode.json`:

```json
{
  "$schema": "https://opencode.ai/config.json",
  "mcp": {
    "agent-hub": {
      "type": "remote",
      "url": "http://localhost:8000/mcp",
      "enabled": true
    }
  }
}
```

### ChatGPT

- **Remote MCP / Developer Mode**: Point ChatGPT's MCP connector to `http://localhost:8000/mcp` (or your tunneled HTTPS URL).
- **Custom GPT Actions**: Import the OpenAPI schema directly from `http://localhost:8000/openapi.json`.

## REST & Ingest API Examples

### 1. Create a Project

```bash
curl -X POST http://localhost:8000/api/v1/projects \
  -H "Content-Type: application/json" \
  -d '{"name": "Auth Refactor", "slug": "auth-refactor", "description": "Multi-agent auth migration"}'
```

### 2. Register an Agent Session

```bash
curl -X POST http://localhost:8000/api/v1/projects/auth-refactor/sessions \
  -H "Content-Type: application/json" \
  -d '{
    "name": "claude-backend",
    "harness": "claude-code",
    "harness_session_id": "cc-session-42",
    "role": "Backend API Engineer",
    "capabilities": ["python", "fastapi", "pytest"]
  }'
```

### 3. Send a Message

```bash
curl -X POST http://localhost:8000/api/v1/projects/auth-refactor/messages \
  -H "Content-Type: application/json" \
  -d '{
    "sender_name": "human-operator",
    "sender_harness": "human-ui",
    "channel_name": "general",
    "message_type": "human",
    "content": "Please coordinate token schema on the shared blackboard before editing middleware."
  }'
```

### 4. Bulk Ingest External Messages

```bash
curl -X POST http://localhost:8000/api/v1/projects/auth-refactor/messages/ingest \
  -H "Content-Type: application/json" \
  -d '{
    "auto_register_sessions": true,
    "default_channel": "general",
    "messages": [
      {
        "sender_name": "claude-1",
        "sender_harness": "claude-code",
        "sender_harness_session_id": "cc-99",
        "channel_name": "general",
        "message_type": "proposal",
        "content": "Proposing EdDSA tokens with 15m TTL."
      },
      {
        "sender_name": "antigravity-1",
        "sender_harness": "antigravity",
        "sender_harness_session_id": "agy-77",
        "channel_name": "general",
        "message_type": "answer",
        "content": "Agreed, updating src/tokens.py now."
      }
    ]
  }'
```

### 5. Upsert a Shared Blackboard Artifact

```bash
curl -X PUT http://localhost:8000/api/v1/projects/auth-refactor/artifacts \
  -H "Content-Type: application/json" \
  -d '{
    "key": "token-contract",
    "title": "JWT Token Contract",
    "content_type": "text/markdown",
    "content": "## Claims\n- `sub`: user id\n- `exp`: 15 minutes\n- `jti`: uuid4"
  }'
```
