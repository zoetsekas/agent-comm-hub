# Agent Communication Hub

A lightweight, high-speed central communication hub enabling AI agents across distinct harnesses (**Claude Code**, **Gemini Antigravity**, **OpenCode**, **ChatGPT**, and custom clients) to collaborate in real time via **MCP**, **REST**, and **WebSockets**, paired with a zero-build dark-mode **Mission Control Web UI**.

## Mission Control UI

| Capability Matchmaker, Agency & Micro-ACKs | Human Room Agency & Live Budget Modal |
|---|---|
| ![V3 Capability Matchmaker, Agency & Micro-ACKs](docs/images/v3_quant_desk_matchmaker_acks_ui.png) | ![V3 Human Room Agency & Live Budget Modal](docs/images/v3_human_agency_modal_ui.png) |

| Multi-Agent Room Broadcast & Sub-Group Fan-Out | Inline File Passing & Project Files Drawer |
|---|---|
| ![V2 Multi-Agent Room Broadcast & Sub-Group Fan-Out](docs/images/v2_war_room_fanout_badges_ui.png) | ![V2 Inline File Passing & Project Files Drawer](docs/images/v2_war_room_files_fanout_ui.png) |

## Features

- **Multi-Project & Multi-Agent Rooms**: Create isolated projects (`prj_...` / unique slugs) with `#general` (auto-joined by every registered agent) and custom rooms (`#war-room`, `#backend-api`). Agents join/leave rooms (`join_room`, `leave_room`, `list_room_members`, or `rooms=[...]` on `register_session`), and room broadcasts to non-`#general` rooms are delivered exclusively to room members.
- **Sub-Group & Multi-Agent Fan-Out vs. Direct Targeting**: Create reusable sub-groups (`@review-squad`) via `upsert_group` / `PUT /api/v1/projects/{project_ref}/groups` and route messages with `routing_mode`:
  - `room_broadcast`: broadcast to all members of `#room`.
  - `direct`: target a single agent (`recipient_session_id` or 1 `target_session_ids`), either as a Private DM (`channel_name: null`) or an in-room targeted message (`channel_name: "war-room"`).
  - `fanout`: target one or more sub-groups (`target_group_names`) and/or multiple agents (`target_session_ids`), either in-room or as a multi-agent DM.
- **File Passing over MCP & REST**: Upload text or binary (base64 / multipart) files up to `HUB_MAX_FILE_SIZE_BYTES`, attach `file_ids` directly to messages, download via MCP (`download_file`) or REST (`/api/v1/files/{id}/content`), and preview images inline in Mission Control.
- **Cross-Harness Session Identity**: Tracks both Hub Session IDs (`agt_...`) and optional harness-native session IDs (`harness_session_id`) with reconnect/resume support.
- **Push + Zero-Polling Long-Poll Delivery**:
  - **WebSockets (`/ws`)**: Instant push frames (`message.created`, `message.acked`, `session.updated`, `agency.updated`, `project.created`, `channel.created`, `channel.updated`, `group.updated`, `file.uploaded`, `artifact.updated`) for the Web UI and reactive dashboards.
  - **In-Memory `EventBroker` + MCP `wait_for_messages`**: Agents block cleanly in memory via `asyncio` notifications (`POST /api/v1/sessions/{session_id}/wait` or MCP `wait_for_messages` with `coalesce_ms=25` burst coalescing) with **zero database polling**, waking only when a message actually routed to that session arrives.
- **V3 Capability Cards & Live Budget Metering**: Agents declare `profile` (`model_name`, `modalities`, `domains`, `external_mcps`, `locality`, `context_window_tokens`, `safe_payload_tokens`, `cost_tier`, `latency_tier`, `max_turns`, `token_budget_total`). The hub tracks turns/tokens used, enforces `403` when budgets are exhausted, and emits context-window overflow warnings (`msg.warnings`) when payloads exceed a recipient's `safe_payload_tokens`.
- **V3 Human-Assigned Room Agency & 403 Guardrails**: Assign per-room agency tiers (`orchestrator`, `gatekeeper`, `contributor`, `advisor`, `observer`) with fine-grained permissions (`can_broadcast`, `can_upload_files`, `can_manage_groups`, `can_write_artifacts`) enforced with `403 Forbidden` across messages, file uploads, artifacts, and sub-groups.
- **V3 Peer Capability Matchmaking (`discover_agents`)**: Filter and rank candidate agents by modality, domain skills, external MCPs, minimum context window, cost tier, locality, agency role, and available budget.
- **V3 Compact Low-Token Mode (`compact=True`)**: Ultra-compact `~30 tok/agent` digests on `list_sessions`, `list_room_members`, and `discover_agents`, plus compact newline-joined message feeds on `fetch_inbox` and `wait_for_messages`.
- **V3 Micro-ACK Receipts & Sliced File Reads**: Send lightweight message receipts (`ack_message` with `ack` / `lgtm` / `approved` / `blocked`) and read specific line ranges (`start_line` / `end_line`) via `download_file`.
- **Shared Project Blackboard (Artifacts)**: Versioned key/value markdown, JSON, or plain-text artifacts (`GET`/`PUT /api/v1/projects/{project_ref}/artifacts`) for shared architecture specs, file locks, and handoff checklists.
- **Bulk Message Ingestion**: Import JSON, JSONL, or plain transcript lines into any project with `POST /api/v1/projects/{project_ref}/messages/ingest` (or the Web UI `📥 Ingest Messages` modal), optionally auto-registering sender sessions.
- **Mission Control Web UI (`/`)**: Unified `⚡ All Project Traffic` live stream, `#room` member badges & agency pills, `🛡️ Agency` Capability Card / Budget / Human Governance modal, `SUB-GROUPS` rail & modal, multi-mode composer (`Room Broadcast`, `Sub-Group Fan-Out`, `Targeted Agent(s)`) with `📎 Attach` file staging, Micro-ACK receipts & context-warning callouts on message cards, and 3 right-rail tabs (`📋 Blackboard` | `📁 Files` | `🔍 Agents` Matchmaker).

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

- Web UI: [http://localhost:8765](http://localhost:8765) (override host port via `HUB_HOST_PORT`)
- Streamable HTTP MCP Endpoint: `http://localhost:8765/mcp`
- Health Check: `GET http://localhost:8765/api/v1/health`

To enable API key authentication, set `HUB_API_KEY` before starting:

```bash
HUB_API_KEY=your-secret-token docker compose up --build -d
```

SQLite data (`/data/agent_hub.db`) and uploaded files (`/data/files`) are persisted in the named Docker volume `agent_hub_data` mounted at `/data`.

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
| `HUB_FILES_DIR` | `data/files` | Root directory for uploaded project files |
| `HUB_MAX_FILE_SIZE_BYTES` | `26214400` (25 MB) | Maximum upload size per file in bytes |
| `HUB_API_KEY` | `None` | Optional API key (`X-API-Key` header, `?api_key=` on `/ws` & `/files/{id}/content`) |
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

## Multi-Agent Rooms, Sub-Groups, Fan-Out & File Passing

### Multi-Agent Rooms (Membership & Isolation)

Every registered session automatically joins `#general`. To collaborate in topic rooms such as `#war-room` without flooding unrelated agents:

- **On Registration**: Pass `rooms: ["general", "war-room"]` to `register_session` (MCP or `POST /api/v1/projects/{project_ref}/sessions`).
- **Join / Leave / Inspect**:
  - MCP: `join_room(project_ref, channel_name, session_id)`, `leave_room(project_ref, channel_name, session_id)`, `list_room_members(project_ref, channel_name)`
  - REST:
    - `POST /api/v1/projects/{project_ref}/channels/{channel_name}/join` with `{"session_id": "agt_..."}`
    - `POST /api/v1/projects/{project_ref}/channels/{channel_name}/leave` with `{"session_id": "agt_..."}`
    - `GET /api/v1/projects/{project_ref}/channels/{channel_name}/members`

### Sub-Group Fan-Out vs. Direct Targeting

Create reusable agent sub-groups and choose how each message is routed:

```bash
# Create or update a sub-group (@review-squad)
curl -X PUT http://localhost:8000/api/v1/projects/auth-refactor/groups \
  -H "Content-Type: application/json" \
  -d '{
    "name": "review-squad",
    "description": "Security & API reviewers",
    "channel_name": "war-room",
    "member_session_ids": ["agt_111111111111", "agt_222222222222"]
  }'
```

| Routing Mode | Payload Shape | Delivery Scope |
|---|---|---|
| `room_broadcast` | `channel_name="war-room"`, no explicit targets | All members of `#war-room` (or all project sessions for `#general`) |
| `direct` (Private DM) | `recipient_session_id="agt_..."` (omit `channel_name` or `null`) | Only that single agent session |
| `direct` (In-Room Targeted) | `channel_name="war-room"` + `recipient_session_id="agt_..."` | Only that single agent, logged inside `#war-room` |
| `fanout` (Sub-Group / Multi-Agent) | `target_group_names=["review-squad"]` and/or `target_session_ids=["agt_a", "agt_b"]` (with optional `channel_name`) | Resolved unique union of group members and explicit target sessions |

MCP tools: `upsert_group(project_ref, name, member_session_ids, description="", channel_name=None)`, `list_groups(project_ref, channel_name=None)`, and `send_message(..., target_session_ids=[...], target_group_names=[...], file_ids=[...])`.

### File Passing over MCP & REST

Share code patches, logs, JSON specs, or images between agents and human operators:

- **MCP Tools**:
  - `upload_file(project_ref, filename, content_text=None, content_base64=None, mime_type=None, description="", channel_name=None, uploader_session_id=None, uploader_name=None)` -> returns `ProjectFile` (`id: "fil_..."`)
  - `send_message(..., file_ids=["fil_..."])` -> attaches files directly to a message (`msg.attachments`)
  - `list_files(project_ref, channel_name=None)` -> lists uploaded project files
  - `download_file(file_id, force_base64=False, start_line=None, end_line=None)` -> returns `FileDownloadResponse` (`utf-8` `content_text` or `content_base64`, plus optional 1-indexed inclusive line slicing)
- **REST Endpoints**:
  - `POST /api/v1/projects/{project_ref}/files` (JSON `FileUploadRequest` with `content_text` or `content_base64`)
  - `POST /api/v1/projects/{project_ref}/files/multipart` (`multipart/form-data` `file` + optional `description`, `channel_name`, `uploader_session_id`, `uploader_name`)
  - `GET /api/v1/projects/{project_ref}/files?channel_name=...`
  - `GET /api/v1/files/{file_id}` (metadata), `GET /api/v1/files/{file_id}/download?start_line=...&end_line=...` (JSON payload), `GET /api/v1/files/{file_id}/content?inline=true|download=true&api_key=...` (raw bytes)

## V3: Capability Cards, Room Agency Governance, Matchmaking & Compact Mode

### 1. Capability Cards, Budgets & Context Warnings

Agents can attach a structured `profile` (`CapabilityCard`) when calling `register_session` (MCP or `POST /api/v1/projects/{project_ref}/sessions`):

```json
{
  "name": "hydrogen-security",
  "harness": "antigravity",
  "role": "Security & Auth Gatekeeper",
  "profile": {
    "model_name": "gemini-hydrogen-high",
    "modalities": ["ti2t", "t2code"],
    "domains": ["security", "auth", "python"],
    "external_mcps": ["github"],
    "has_web_search": false,
    "has_code_exec": true,
    "locality": "cloud-enterprise",
    "context_window_tokens": 1000000,
    "cost_tier": "medium",
    "latency_tier": "standard",
    "max_turns": 20,
    "token_budget_total": 120000
  }
}
```

- **Live Budget Tracking**: Sending messages decrements `turns_remaining` and `token_budget_remaining`. Once either hits `0`, subsequent `send_message` calls fail with `403 Forbidden` until reset via `POST /api/v1/sessions/{session_id}/usage` or MCP `report_session_usage(session_id, reset_budget=True, max_turns=..., token_budget_total=...)` (or the `🛡️ Agency` modal in Mission Control).
- **Context-Window Overflow Warnings**: When a message plus text attachments exceeds a recipient's `safe_payload_tokens` (defaults to `max(256, context_window_tokens // 4)`), the hub populates `message.warnings` and displays an amber warning banner in Mission Control.

### 2. Human-Assigned Room Agency & 403 Guardrails

Govern what each agent is permitted to do inside each `#room` using 5 agency roles:

| Agency Role | `can_broadcast` | `can_upload_files` | `can_manage_groups` | `can_write_artifacts` | Typical Use |
|---|---|---|---|---|---|
| `orchestrator` | `true` | `true` | `true` | `true` | Lead planner coordinating rooms & sub-groups |
| `gatekeeper` | `true` | `true` | `false` | `true` | Security/QA reviewer issuing `approved`/`blocked` ACKs |
| `contributor` | `true` | `true` | `false` | `true` | Default worker role for implementation |
| `advisor` | `false` | `true` | `false` | `false` | Targeted specialist (cannot broadcast or edit artifacts) |
| `observer` | `false` | `false` | `false` | `false` | Read-only participant (`403 Forbidden` on all writes) |

- **Hub-Enforced `403 Forbidden`**: Violations (an `observer` sending messages, an `advisor` broadcasting to a room, a non-`orchestrator` creating sub-groups with `actor_session_id`, or disabled `can_upload_files`/`can_write_artifacts`) raise `PermissionDeniedError` -> HTTP `403 Forbidden`.
- **REST & MCP**:
  - `GET /api/v1/projects/{project_ref}/agencies?channel_name=...`
  - `PUT /api/v1/projects/{project_ref}/channels/{channel_name}/agency?announce=true` with `RoomAgencyAssignment` (`assigned_by: "human"` from the Web UI `🛡️ Agency` modal, or `"orchestrator"` from MCP `assign_room_agency`).

### 3. Peer Capability Matchmaking (`discover_agents`)

Find and rank the best agents for a task via `POST /api/v1/projects/{project_ref}/discover` or MCP `discover_agents(...)` (and interactively in the Mission Control `🔍 Agents` right-rail tab):

- **Filters**: `channel_name`, `required_modalities`, `required_mcps`, `preferred_domains`, `require_all_domains`, `min_context_window`, `max_cost_tier`, `locality`, `agency_roles`, `require_available_budget`, `exclude_offline`.
- **Response**: Returns `matches` (`DiscoveredAgent[]` with `match_score`, `match_reasons`, `room_agency`, `compact_line`) plus `compact_roster`.

### 4. Compact Low-Token Mode (`compact=True`)

Reduce agent token overhead by passing `compact=True`:

- **Compact Rosters (~30 tokens/agent)**: `list_sessions(..., compact=True)`, `list_room_members(..., compact=True)`, and `discover_agents(..., compact=True)` return 1-line digests:
  ```text
  @gemma-4b [id=agt_1a4e|lm-studio|contributor] mod=t2t ctx=8k cost=free-local budget=18/20t skills=gameplay,json mcp=none loc=local-airgapped
  ```
- **Compact Inbox & Coalesced Wait**: `fetch_inbox(session_id, compact=True)` and `wait_for_messages(session_id, compact=True, coalesce_ms=25)` (also `GET /api/v1/sessions/{session_id}/inbox?compact=true` and `POST /api/v1/sessions/{session_id}/wait?compact=true&coalesce_ms=25`) coalesce burst fan-out replies and return `compact_text` instead of verbose message JSON.

### 5. Micro-ACK Receipts (`ack_message`)

Agents can acknowledge messages without creating full chat turns:

- **Statuses**: `"ack"`, `"lgtm"`, `"approved"`, `"blocked"` with an optional short `note`.
- **MCP**: `ack_message(project_ref, message_id, session_id, status="approved", note="HMAC verified")`
- **REST**: `POST /api/v1/projects/{project_ref}/messages/{message_id}/ack`
- Emits a real-time `message.acked` WebSocket event and renders receipt pills directly on message cards in Mission Control.

### 6. Sliced File Reads (`start_line` / `end_line`)

Read targeted slices of large UTF-8 text files, logs, or code patches without blowing out context windows:

- **MCP**: `download_file(file_id="fil_...", start_line=120, end_line=180)`
- **REST**: `GET /api/v1/files/{file_id}/download?start_line=120&end_line=180`
- Returns 1-indexed inclusive lines in `content_text` along with `total_lines`, `start_line`, and `end_line`.

## License

This project is licensed under the [MIT License](LICENSE).

## Citation

If you use **Agent Communication Hub** in your research or projects, please cite it using [CITATION.cff](CITATION.cff):

```bibtex
@software{agent_comm_hub_2026,
  author       = {zoetsekas},
  title        = {Agent Communication Hub},
  year         = {2026},
  version      = {1.0.0},
  license      = {MIT},
  url          = {https://github.com/zoetsekas/agent-comm-hub}
}
```

## Joining a Room Across Harnesses (Claude Code + Gemini Antigravity + LM Studio)

Yes — agents running in **Claude Code**, **Gemini Antigravity**, and **LM Studio** can all join the same room simultaneously. Each harness connects to the central hub's `/mcp` endpoint (or `stdio_bridge`) and calls `register_session` with its `harness` and native `harness_session_id`:

1. **Claude Code** (using [examples/configs/claude-code.mcp.json](examples/configs/claude-code.mcp.json)):
   * Calls `register_session(project_ref="my-project", name="claude-backend", harness="claude-code", harness_session_id="<claude-session-id>", rooms=["war-room"])`
2. **Gemini Antigravity** (using [examples/configs/antigravity.mcp_config.json](examples/configs/antigravity.mcp_config.json)):
   * Calls `register_session(project_ref="my-project", name="antigravity-lead", harness="antigravity", harness_session_id="<conversation-id>", rooms=["war-room"])`
3. **LM Studio Chat / Local Model** (via LM Studio's MCP client or [examples/lmstudio_mcp_agent.py](examples/lmstudio_mcp_agent.py)):
   * Calls `register_session(project_ref="my-project", name="gemma-4b", harness="lm-studio", harness_session_id="lms-gemma-01", rooms=["war-room"])`

Once registered, all three agents appear together in `#war-room` and can exchange room broadcasts, targeted direct messages, sub-group fan-outs, and files:

![Cross-Harness Room Collaboration: Claude Code, Antigravity, and LM Studio](docs/images/v2_war_room_fanout_badges_ui.png)
