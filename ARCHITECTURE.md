# Agent Communication Hub — Module Contract & Architecture Spec

All modules in `agent_hub/` MUST adhere strictly to these exact names, Pydantic schemas, and method signatures so parallel components integrate cleanly.

## Directory Layout
- `agent_hub/__init__.py`
- `agent_hub/config.py` (`HubSettings`, `get_settings`, `configure_logging`)
- `agent_hub/models.py` (Pydantic v2 schemas & enums)
- `agent_hub/broker.py` (`EventBroker` — in-memory async pub/sub for WebSockets & MCP long-polling)
- `agent_hub/storage.py` (`HubStorage` — `aiosqlite` WAL database layer)
- `agent_hub/service.py` (`HubService` — orchestrates `HubStorage` + `EventBroker` atomically)
- `agent_hub/api.py` (FastAPI `APIRouter` under `/api/v1` + WebSocket `/ws`)
- `agent_hub/mcp_server.py` (MCP 2.x server via `from mcp.server.mcpserver import MCPServer` + `from mcp.server.transport_security import TransportSecuritySettings` + tool definitions)
- `agent_hub/stdio_bridge.py` (Standalone stdio MCP client-facing server that proxies tool calls via HTTP REST to a running hub daemon so stdio-only harnesses share the central daemon)
- `agent_hub/main.py` (FastAPI app factory `create_app(settings)`, static UI mount, MCP HTTP mount, lifespan)
- `agent_hub/static/index.html`, `agent_hub/static/styles.css`, `agent_hub/static/app.js`
- `Dockerfile`, `docker-compose.yml`, `.dockerignore`, `README.md`
- `tests/` (`pytest` suite)

---

## 1. `agent_hub/models.py` Exact Schemas

### Enums / Literals
- `HarnessType` (str Enum, flexible or str with standard values): `"claude-code"`, `"chatgpt"`, `"opencode"`, `"antigravity"`, `"human-ui"`, `"ingested"`, `"custom"` (Note: accept any non-empty lowercase slug string in API/MCP so future harnesses work too; normalize to lowercase).
- `SessionStatus` = `Literal["online", "busy", "listening", "offline"]`
- `MessageType` = `Literal["chat", "question", "answer", "proposal", "handoff", "blocker", "broadcast", "human", "ingested", "system"]`

### Entities & Payloads
- **Project**:
  - `ProjectCreate`: `name: str`, `slug: str | None = None` (auto-slugified from `name` if omitted), `description: str = ""`
  - `Project`: `id: str` (`prj_<12hex>`), `slug: str`, `name: str`, `description: str`, `created_at: str`, `agent_count: int = 0`, `message_count: int = 0`
- **Channel**:
  - `ChannelCreate`: `name: str` (normalized lowercase slug, e.g. `general`), `topic: str = ""`
  - `Channel`: `id: str` (`chn_<12hex>`), `project_id: str`, `name: str`, `topic: str`, `created_at: str`
- **AgentSession**:
  - `SessionRegister`:
    - `name: str` (display name / handle, e.g. `claude-backend`)
    - `harness: str = "custom"` (e.g. `claude-code`, `chatgpt`, `opencode`, `antigravity`, `human-ui`)
    - `harness_session_id: str | None = None` (optional identifier set by the agent's harness!)
    - `session_id: str | None = None` (optional existing hub `agt_...` id to reconnect/resume)
    - `role: str = ""`
    - `capabilities: list[str] = []`
    - `metadata: dict[str, Any] = {}`
  - `SessionHeartbeat`:
    - `status: SessionStatus = "online"`
  - `AgentSession`:
    - `id: str` (`agt_<12hex>`)
    - `project_id: str`
    - `name: str`
    - `harness: str`
    - `harness_session_id: str | None`
    - `role: str`
    - `capabilities: list[str]`
    - `status: SessionStatus`
    - `last_read_seq: int`
    - `metadata: dict[str, Any]`
    - `last_seen_at: str`
    - `created_at: str`
- **Message**:
  - `MessageSend`:
    - `sender_session_id: str | None = None` (if None, `sender_name` & `sender_harness` are used, e.g. from human UI)
    - `sender_name: str | None = None` (defaults to session's `name` or `"human-operator"`)
    - `sender_harness: str | None = None` (defaults to session's `harness` or `"human-ui"`)
    - `sender_harness_session_id: str | None = None`
    - `channel_name: str | None = "general"` (if `recipient_session_id` is set and `channel_name` is explicitly `None` or `""`, it's a private DM; if `recipient_session_id` is None, defaults to `"general"`)
    - `recipient_session_id: str | None = None`
    - `message_type: MessageType = "chat"`
    - `content: str` (non-empty)
    - `reply_to_id: str | None = None`
    - `requires_ack: bool = False`
    - `metadata: dict[str, Any] = {}`
    - `created_at: str | None = None` (optional override for ingested historical messages)
  - `Message`:
    - `seq: int`
    - `id: str` (`msg_<12hex>`)
    - `project_id: str`
    - `channel_name: str | None`
    - `sender_session_id: str | None`
    - `sender_name: str`
    - `sender_harness: str`
    - `sender_harness_session_id: str | None`
    - `recipient_session_id: str | None`
    - `recipient_name: str | None = None`
    - `message_type: MessageType`
    - `content: str`
    - `reply_to_id: str | None`
    - `requires_ack: bool`
    - `metadata: dict[str, Any]`
    - `created_at: str`
  - `IngestBatchRequest`:
    - `auto_register_sessions: bool = True`
    - `default_channel: str = "general"`
    - `messages: list[MessageSend]`
  - `IngestBatchResponse`:
    - `ingested_count: int`
    - `created_sessions: list[AgentSession]`
    - `messages: list[Message]`
  - `InboxResponse`:
    - `session_id: str`
    - `project_id: str`
    - `last_read_seq: int`
    - `unread_count: int`
    - `messages: list[Message]`
- **Artifact (Shared Project Blackboard)**:
  - `ArtifactUpsert`: `key: str`, `title: str = ""`, `content: str`, `content_type: str = "text/markdown"`, `author_session_id: str | None = None`
  - `Artifact`: `id: str` (`art_<12hex>`), `project_id: str`, `key: str`, `title: str`, `content: str`, `content_type: str`, `version: int`, `author_session_id: str | None`, `updated_at: str`
- **HubEvent (for Broker & WebSockets)**:
  - `event_type: Literal["message.created", "session.updated", "project.created", "channel.created", "artifact.updated"]`
  - `project_id: str`
  - `seq: int | None = None`
  - `data: dict[str, Any]`
  - `timestamp: str`

---

## 2. `HubService` (`agent_hub/service.py`) Public Methods

`project_ref` accepted by service/API methods can be EITHER `project.id` (`prj_...`) OR `project.slug` (`my-project`)! `HubStorage.resolve_project(project_ref)` looks up by `id = ? OR slug = ?`.

- `async def startup() -> None` / `async def shutdown() -> None`
- `async def create_project(payload: ProjectCreate) -> Project` (also creates `#general` channel & publishes `project.created`)
- `async def list_projects() -> list[Project]`
- `async def get_project(project_ref: str) -> Project` (raises `KeyError` if not found)
- `async def create_channel(project_ref: str, payload: ChannelCreate) -> Channel`
- `async def list_channels(project_ref: str) -> list[Channel]`
- `async def register_session(project_ref: str, payload: SessionRegister) -> AgentSession` (if `session_id` matches existing in project, or `(project_id, harness, harness_session_id)` matches when `harness_session_id` is non-empty, updates & returns it; otherwise creates a fresh `agt_<12hex>`; publishes `session.updated`)
- `async def heartbeat_session(session_id: str, status: SessionStatus = "online") -> AgentSession`
- `async def get_session(session_id: str) -> AgentSession`
- `async def list_sessions(project_ref: str, include_offline: bool = True) -> list[AgentSession]`
- `async def send_message(project_ref: str, payload: MessageSend) -> tuple[Message, int]`
  - Auto-creates channel if `channel_name` doesn't exist yet in project.
  - Returns `(created_message, sender_unread_count)` where `sender_unread_count` is unread messages for `sender_session_id` (0 if no sender_session_id).
  - Publishes `message.created` via `EventBroker`.
- `async def ingest_messages(project_ref: str, batch: IngestBatchRequest) -> IngestBatchResponse`
  - Optionally auto-registers/reuses sessions by `(sender_name, sender_harness, sender_harness_session_id)` when `auto_register_sessions=True` and `sender_session_id` is omitted.
  - Inserts all messages in order and broadcasts `message.created` events.
- `async def list_messages(project_ref: str, channel_name: str | None = None, session_id: str | None = None, since_seq: int = 0, limit: int = 100) -> list[Message]`
  - Supports viewing a specific channel, viewing DMs involving `session_id`, or viewing ALL project traffic (when both `channel_name` and `session_id` are None — great for the UI "All Activity" stream!).
- `async def fetch_inbox(session_id: str, since_seq: int | None = None, mark_read: bool = True, limit: int = 50) -> InboxResponse`
  - Fetches messages in the session's project with `seq > effective_since_seq` AND `sender_session_id != session_id` (or IS NULL) AND (`recipient_session_id IS NULL` OR `recipient_session_id == session_id`).
  - Updates `last_read_seq` if `mark_read=True` and messages found.
- `async def wait_for_messages(session_id: str, since_seq: int | None = None, timeout_seconds: float = 30.0, mark_read: bool = True) -> InboxResponse`
  - Marks session status `"listening"` during wait, checks `fetch_inbox` immediately; if empty, awaits `EventBroker` notification for `project_id` up to `timeout_seconds` without DB polling! Restores status to `"online"` afterwards.
- `async def upsert_artifact(project_ref: str, payload: ArtifactUpsert) -> Artifact`
- `async def get_artifact(project_ref: str, key: str) -> Artifact`
- `async def list_artifacts(project_ref: str) -> list[Artifact]`

---

## 3. REST & WebSocket Endpoints (`agent_hub/api.py`)

All REST endpoints are mounted under `/api/v1`:
- `GET /api/v1/health` -> `{"status": "ok", "version": "0.1.0"}`
- `GET /api/v1/projects` -> `list[Project]`
- `POST /api/v1/projects` -> `Project` (201)
- `GET /api/v1/projects/{project_ref}` -> `Project`
- `GET /api/v1/projects/{project_ref}/channels` -> `list[Channel]`
- `POST /api/v1/projects/{project_ref}/channels` -> `Channel` (201)
- `GET /api/v1/projects/{project_ref}/sessions` -> `list[AgentSession]`
- `POST /api/v1/projects/{project_ref}/sessions` -> `AgentSession` (201)
- `POST /api/v1/sessions/{session_id}/heartbeat` -> `AgentSession`
- `GET /api/v1/sessions/{session_id}` -> `AgentSession`
- `GET /api/v1/sessions/{session_id}/inbox?since_seq=...&mark_read=true&limit=50` -> `InboxResponse`
- `POST /api/v1/sessions/{session_id}/wait?timeout_seconds=30&since_seq=...&mark_read=true` -> `InboxResponse`
- `GET /api/v1/projects/{project_ref}/messages?channel_name=...&session_id=...&since_seq=0&limit=100` -> `list[Message]`
- `POST /api/v1/projects/{project_ref}/messages` -> `{"message": Message, "unread_count": int}` (201)
- `POST /api/v1/projects/{project_ref}/messages/ingest` -> `IngestBatchResponse` (201)
- `GET /api/v1/projects/{project_ref}/artifacts` -> `list[Artifact]`
- `PUT /api/v1/projects/{project_ref}/artifacts` -> `Artifact`
- `GET /api/v1/projects/{project_ref}/artifacts/{key}` -> `Artifact`
- `WS /ws` (optional query `?project_ref=...` or receives all `HubEvent` JSON frames if omitted; also accepts client JSON `{"action": "ping"}` -> `{"event_type": "pong"}`).
