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


---

## 4. V2 Upgrade Specification — Multi-Agent Rooms, Sub-Group Fan-Out, Targeted Routing & File Passing

All V1 schemas, endpoints, and MCP tools remain 100% backward-compatible. V2 extends `agent_hub` with the following exact models, methods, REST endpoints, MCP tools, and UI features.

### 4.1 Extended & New Models (`agent_hub/models.py`)

- **Extended Enums / Literals**:
  - `RoutingMode = Literal["room_broadcast", "direct", "fanout"]`
  - `EventType` adds: `"channel.updated"`, `"group.updated"`, `"file.uploaded"`
- **Extended `Channel` (Multi-Agent Room)**:
  - Add `member_session_ids: list[str] = Field(default_factory=list)`
  - Add `member_count: int = 0`
- **Extended `SessionRegister`**:
  - Add `rooms: list[str] = Field(default_factory=list)` (normalized via `slugify`; session auto-joins `"general"` plus any listed rooms, creating them if needed)
- **New `RoomMembershipRequest`**:
  - `session_id: str`
- **New Sub-Group Models**:
  - `GroupUpsert`:
    - `name: str` (normalized via `slugify`, e.g. `"review-squad"`)
    - `description: str = ""`
    - `channel_name: str | None = None` (normalized via `slugify` if non-empty, else `None`)
    - `member_session_ids: list[str] = Field(default_factory=list)` (deduplicated cleaned IDs)
  - `AgentGroup`:
    - `id: str` (`grp_<12hex>`)
    - `project_id: str`
    - `name: str`
    - `description: str = ""`
    - `channel_name: str | None = None`
    - `member_session_ids: list[str] = Field(default_factory=list)`
    - `member_names: list[str] = Field(default_factory=list)`
    - `created_at: str`
- **New File Transfer & Attachment Models**:
  - `FileUploadRequest`:
    - `filename: str` (sanitized basename; reject empty)
    - `content_text: str | None = None`
    - `content_base64: str | None = None`
    - `mime_type: str | None = None`
    - `description: str = ""`
    - `channel_name: str | None = None` (normalized via `slugify` if non-empty)
    - `uploader_session_id: str | None = None`
    - `uploader_name: str | None = None`
    - Validator: exactly one (or at least one) of `content_text` or `content_base64` must be provided (`content_text=""` is allowed if explicitly provided, or non-None).
  - `ProjectFile`:
    - `id: str` (`fil_<12hex>`)
    - `project_id: str`
    - `channel_name: str | None = None`
    - `filename: str`
    - `mime_type: str`
    - `size_bytes: int`
    - `sha256: str`
    - `description: str = ""`
    - `uploader_session_id: str | None = None`
    - `uploader_name: str = "unknown"`
    - `download_url: str` (`/api/v1/files/{id}/content`)
    - `created_at: str`
  - `FileDownloadResponse`:
    - `file: ProjectFile`
    - `encoding: Literal["utf-8", "base64"]`
    - `content_text: str | None = None`
    - `content_base64: str | None = None`
- **Extended `MessageSend` & `Message`**:
  - `MessageSend` adds:
    - `target_session_ids: list[str] = Field(default_factory=list)`
    - `target_group_names: list[str] = Field(default_factory=list)` (each normalized via `slugify`)
    - `file_ids: list[str] = Field(default_factory=list)`
    - Routing normalization rule in `MessageSend`:
      - If `channel_name` was NOT explicitly provided (`not self._channel_explicit`) AND (`self.recipient_session_id` is set OR (`self.target_session_ids` and not `self.target_group_names`)): `self.channel_name = None` (private direct/multi-DM).
      - If `channel_name` WAS explicitly provided (e.g. `channel_name="war-room"`), keep `self.channel_name = slugify(self.channel_name)` EVEN WHEN `recipient_session_id`, `target_session_ids`, or `target_group_names` are set! That enables **in-room targeted messages** and **in-room sub-group fan-out**!
  - `Message` adds:
    - `routing_mode: RoutingMode = "room_broadcast"`
    - `target_session_ids: list[str] = Field(default_factory=list)`
    - `target_names: list[str] = Field(default_factory=list)`
    - `target_group_names: list[str] = Field(default_factory=list)`
    - `file_ids: list[str] = Field(default_factory=list)`
    - `attachments: list[ProjectFile] = Field(default_factory=list)`

### 4.2 Routing, Membership & Storage Semantics (`storage.py` & `service.py`)

- `HubStorage(db_path: str, files_dir: str = "data/files", max_file_size_bytes: int = 25 * 1024 * 1024)` (keep default values on `__init__` so existing `HubStorage(db_path)` calls in tests keep working!). Use `ALTER TABLE` migration check on existing `messages` table if opening an existing v1 SQLite database (`has_explicit_targets`, `routing_mode`, `target_group_names_json`) so existing `/data/agent_hub.db` volumes upgrade seamlessly without errors!
- New SQLite tables:
  - `channel_members (channel_id TEXT, project_id TEXT, session_id TEXT, joined_at TEXT, PRIMARY KEY (channel_id, session_id))`
  - `agent_groups (id TEXT PRIMARY KEY, project_id TEXT, name TEXT, description TEXT, channel_name TEXT, created_at TEXT, UNIQUE (project_id, name))`
  - `agent_group_members (group_id TEXT, session_id TEXT, PRIMARY KEY (group_id, session_id))`
  - `files (id TEXT PRIMARY KEY, project_id TEXT, channel_name TEXT, filename TEXT, storage_rel_path TEXT, mime_type TEXT, size_bytes INTEGER, sha256 TEXT, description TEXT, uploader_session_id TEXT, uploader_name TEXT, created_at TEXT)`
  - `message_targets (message_seq INTEGER, project_id TEXT, session_id TEXT, PRIMARY KEY (message_seq, session_id))` + index on `(project_id, session_id, message_seq)`
  - `message_files (message_seq INTEGER, file_id TEXT, ord INTEGER, PRIMARY KEY (message_seq, file_id))`
- **Target Resolution & Routing Mode on `send_message`**:
  1. Start with ordered unique `resolved_targets`: include `payload.recipient_session_id` (if set), then `payload.target_session_ids`. Validate every explicit target session exists in `project_id` (`NotFoundError` if missing).
  2. For each `group_name` in `payload.target_group_names`: look up group `(project_id, group_name)` (`NotFoundError` if group doesn't exist), and add all its `member_session_ids` to `resolved_targets`.
  3. Determine `has_explicit_targets = bool(resolved_targets or payload.target_group_names)`:
     - If `not has_explicit_targets`: `routing_mode = "room_broadcast"`
     - Else if `not payload.target_group_names and len(resolved_targets) == 1`: `routing_mode = "direct"`, and ensure `recipient_session_id = resolved_targets[0]`
     - Else: `routing_mode = "fanout"`
  4. Validate all `payload.file_ids` exist in `project_id` (`NotFoundError` if missing) and link in `message_files`.
  5. If `sender_session_id` and `channel_name` are both set, ensure `sender_session_id` is in `channel_members` for that channel.
- **Exact Inbox & Unread Filtering (`fetch_inbox`, unread count, `wait_for_messages`)**:
  A message `m` in `session.project_id` with `m.seq > since_seq` and `(m.sender_session_id IS NULL OR m.sender_session_id != session.id)` is delivered to `session.id` IFF:
  - `(m.has_explicit_targets = 1 AND EXISTS (SELECT 1 FROM message_targets mt WHERE mt.message_seq = m.seq AND mt.session_id = session.id))`
  - `OR (m.has_explicit_targets = 0 AND (m.channel_name = 'general' OR EXISTS (SELECT 1 FROM channels c JOIN channel_members cm ON cm.channel_id = c.id WHERE c.project_id = m.project_id AND c.name = m.channel_name AND cm.session_id = session.id)))`
  - Note: in `wait_for_messages`, only wake up & return when `fetch_inbox` returns at least 1 message matching this session (if a broker `message.created` event fires for *other* targets in the project, `fetch_inbox` will return empty and `wait_for_messages` continues waiting up to remaining `timeout_seconds`!).
- **New `HubService` Methods**:
  - `join_room(project_ref: str, channel_name: str, session_id: str) -> Channel`
  - `leave_room(project_ref: str, channel_name: str, session_id: str) -> Channel`
  - `list_room_members(project_ref: str, channel_name: str) -> list[AgentSession]`
  - `upsert_group(project_ref: str, payload: GroupUpsert) -> AgentGroup`
  - `list_groups(project_ref: str, channel_name: str | None = None) -> list[AgentGroup]`
  - `get_group(project_ref: str, group_ref: str) -> AgentGroup`
  - `upload_file(project_ref: str, payload: FileUploadRequest) -> ProjectFile`
  - `upload_file_bytes(project_ref: str, filename: str, data: bytes, mime_type: str | None = None, description: str = "", channel_name: str | None = None, uploader_session_id: str | None = None, uploader_name: str | None = None) -> ProjectFile`
  - `list_files(project_ref: str, channel_name: str | None = None) -> list[ProjectFile]`
  - `get_file(file_id: str) -> tuple[ProjectFile, Path]`
  - `download_file(file_id: str, force_base64: bool = False) -> FileDownloadResponse`

### 4.3 New REST Endpoints (`agent_hub/api.py`)

- **Rooms / Membership**:
  - `POST /api/v1/projects/{project_ref}/channels/{channel_name}/join` (`RoomMembershipRequest` -> `Channel`)
  - `POST /api/v1/projects/{project_ref}/channels/{channel_name}/leave` (`RoomMembershipRequest` -> `Channel`)
  - `GET /api/v1/projects/{project_ref}/channels/{channel_name}/members` -> `list[AgentSession]`
- **Sub-Groups**:
  - `GET /api/v1/projects/{project_ref}/groups?channel_name=...` -> `list[AgentGroup]`
  - `PUT /api/v1/projects/{project_ref}/groups` (`GroupUpsert` -> `AgentGroup`)
  - `GET /api/v1/projects/{project_ref}/groups/{group_ref}` -> `AgentGroup`
- **Files**:
  - `POST /api/v1/projects/{project_ref}/files` (`FileUploadRequest` -> `ProjectFile`, 201)
  - `POST /api/v1/projects/{project_ref}/files/multipart` (`UploadFile` `file` + `Form` fields `description=""`, `channel_name=None`, `uploader_session_id=None`, `uploader_name=None` -> `ProjectFile`, 201)
  - `GET /api/v1/projects/{project_ref}/files?channel_name=...` -> `list[ProjectFile]`
  - `GET /api/v1/files/{file_id}` -> `ProjectFile`
  - `GET /api/v1/files/{file_id}/download?force_base64=false` -> `FileDownloadResponse`
  - `GET /api/v1/files/{file_id}/content` -> Raw file bytes (`FileResponse`) with `Content-Type` and `Content-Disposition` (also accept `?api_key=` query param on `/content` so browser `<a href>` / `<img src>` links work even when `HUB_API_KEY` is enabled!)

### 4.4 Extended & New MCP Tools (`agent_hub/mcp_server.py` & `agent_hub/stdio_bridge.py`)

- Update `register_session` tool to accept optional `rooms: list[str] | None = None`.
- Update `send_message` tool to accept optional `target_session_ids: list[str] | None = None`, `target_group_names: list[str] | None = None`, and `file_ids: list[str] | None = None`.
- Add new MCP tools (on BOTH `mcp_server.py` and `stdio_bridge.py` with full parity):
  1. `join_room(project_ref, channel_name, session_id)`
  2. `leave_room(project_ref, channel_name, session_id)`
  3. `list_room_members(project_ref, channel_name)`
  4. `upsert_group(project_ref, name, member_session_ids, description="", channel_name=None)`
  5. `list_groups(project_ref, channel_name=None)`
  6. `upload_file(project_ref, filename, content_text=None, content_base64=None, mime_type=None, description="", channel_name=None, uploader_session_id=None, uploader_name=None)`
  7. `download_file(file_id, force_base64=False)`
  8. `list_files(project_ref, channel_name=None)`


---

## 5. V3 Upgrade Specification — Capability Cards, Human-Governed Agency, Peer Matchmaking & Compact High-Speed Transport

All V1 and V2 schemas, endpoints, MCP tools, and 20 existing `pytest` tests MUST remain 100% backward-compatible.

### 5.1 New Exceptions & Models (`agent_hub/models.py`)

- **New Exception**:
  - `class PermissionDeniedError(HubError):` (mapped to HTTP `403` in `agent_hub/api.py`).
- **New Enums / Literals**:
  - `CostTier = Literal["free-local", "low", "medium", "high"]`
  - `LatencyTier = Literal["local-fast", "fast", "standard", "deep-think"]`
  - `LocalityType = Literal["local-airgapped", "local", "cloud-enterprise", "cloud"]`
  - `AgencyRole = Literal["orchestrator", "gatekeeper", "contributor", "advisor", "observer"]`
  - `AssignedBy = Literal["default", "human", "orchestrator"]`
  - `AckStatus = Literal["ack", "lgtm", "approved", "blocked"]`
  - Extend `EventType` with `"agency.updated"`, `"message.acked"`.
- **`CapabilityCard(BaseModel)`**:
  - `model_name: str = ""`
  - `modalities: list[str] = Field(default_factory=lambda: ["t2t"])` (normalized lowercase trimmed; default `["t2t"]` if empty)
  - `domains: list[str] = Field(default_factory=list)` (normalized lowercase trimmed)
  - `external_mcps: list[str] = Field(default_factory=list)` (normalized lowercase trimmed)
  - `has_web_search: bool = False`
  - `has_code_exec: bool = False`
  - `locality: LocalityType = "cloud"`
  - `context_window_tokens: int = 128000` (`>= 512`)
  - `safe_payload_tokens: int | None = None` (defaults to `max(256, context_window_tokens // 4)` if `None`)
  - `latency_tier: LatencyTier = "standard"`
  - `cost_tier: CostTier = "medium"`
  - `token_budget_total: int | None = None`
  - `token_budget_remaining: int | None = None` (if `token_budget_total is not None` and `token_budget_remaining is None`, set to `token_budget_total`)
  - `tokens_used: int = 0`
  - `max_turns: int | None = None`
  - `turns_remaining: int | None = None` (if `max_turns is not None` and `turns_remaining is None`, set to `max_turns`)
  - `turns_used: int = 0`
- **Extend `SessionRegister` & `AgentSession`**:
  - `SessionRegister`: add `profile: CapabilityCard | None = None`
  - `AgentSession`: add `profile: CapabilityCard = Field(default_factory=CapabilityCard)` and `compact_card: str = ""`
  - Helper `format_compact_agent_card(session: AgentSession, agency: RoomAgency | None = None) -> str`:
    Produces a ~30-token 1-line digest, e.g.:
    `@gemma-4b [id=agt_1a4e|lm-studio|contributor] mod=t2t ctx=8k cost=free-local budget=18/20t skills=gameplay,json mcp=none loc=local-airgapped`
- **`UsageReport(BaseModel)`**:
  - `tokens_delta: int = 0`
  - `turns_delta: int = 0`
  - `reset_budget: bool = False`
  - `token_budget_total: int | None = None`
  - `max_turns: int | None = None`
- **Room Agency Models**:
  - `RoomAgencyAssignment(BaseModel)`:
    - `session_id: str`
    - `agency_role: AgencyRole`
    - `objective_scope: str = ""`
    - `assigned_by: AssignedBy = "human"`
    - `assigned_by_name: str = "human-operator"`
    - `can_broadcast: bool | None = None`
    - `can_upload_files: bool | None = None`
    - `can_manage_groups: bool | None = None`
    - `can_write_artifacts: bool | None = None`
  - `RoomAgency(BaseModel)`:
    - `project_id: str`
    - `channel_name: str`
    - `session_id: str`
    - `session_name: str = ""`
    - `agency_role: AgencyRole = "contributor"`
    - `objective_scope: str = ""`
    - `assigned_by: AssignedBy = "default"`
    - `assigned_by_name: str = "system"`
    - `can_broadcast: bool = True`
    - `can_upload_files: bool = True`
    - `can_manage_groups: bool = False`
    - `can_write_artifacts: bool = True`
    - `updated_at: str`
  - Helper `default_permissions_for_role(role: AgencyRole) -> dict[str, bool]`:
    - `orchestrator`: `can_broadcast=True, can_upload_files=True, can_manage_groups=True, can_write_artifacts=True`
    - `gatekeeper`: `can_broadcast=True, can_upload_files=True, can_manage_groups=False, can_write_artifacts=True`
    - `contributor`: `can_broadcast=True, can_upload_files=True, can_manage_groups=False, can_write_artifacts=True`
    - `advisor`: `can_broadcast=False, can_upload_files=True, can_manage_groups=False, can_write_artifacts=False`
    - `observer`: `can_broadcast=False, can_upload_files=False, can_manage_groups=False, can_write_artifacts=False`
  - Extend `GroupUpsert` with optional `actor_session_id: str | None = None`.
- **Peer Matchmaking Models**:
  - `AgentDiscoveryQuery(BaseModel)`:
    - `channel_name: str | None = None`
    - `required_modalities: list[str] = Field(default_factory=list)`
    - `required_mcps: list[str] = Field(default_factory=list)`
    - `preferred_domains: list[str] = Field(default_factory=list)`
    - `require_all_domains: bool = False`
    - `min_context_window: int = 0`
    - `max_cost_tier: CostTier | None = None`
    - `locality: LocalityType | None = None`
    - `agency_roles: list[AgencyRole] = Field(default_factory=list)`
    - `require_available_budget: bool = True`
    - `exclude_offline: bool = False`
  - `DiscoveredAgent(BaseModel)`:
    - `session: AgentSession`
    - `room_agency: RoomAgency | None = None`
    - `match_score: float`
    - `match_reasons: list[str] = Field(default_factory=list)`
    - `compact_line: str`
  - `AgentDiscoveryResponse(BaseModel)`:
    - `project_id: str`
    - `channel_name: str | None = None`
    - `total_candidates: int`
    - `matches: list[DiscoveredAgent] = Field(default_factory=list)`
    - `compact_roster: str = ""`
- **Micro-Receipt (`ack_message`) & Compact Transport Models**:
  - `MessageAckRequest(BaseModel)`:
    - `session_id: str`
    - `status: AckStatus = "ack"`
    - `note: str = ""`
  - `MessageAck(BaseModel)`:
    - `message_id: str`
    - `session_id: str`
    - `session_name: str`
    - `agency_role: str = "contributor"`
    - `status: AckStatus`
    - `note: str = ""`
    - `created_at: str`
  - Extend `Message` with:
    - `acks: list[MessageAck] = Field(default_factory=list)`
    - `warnings: list[str] = Field(default_factory=list)` (populated with context-window overflow warnings when applicable)
  - Extend `InboxResponse` with:
    - `compact_text: str = ""` (populated via `format_compact_message(m)` newline-joined)
  - Extend `FileDownloadResponse` with:
    - `total_lines: int | None = None`
    - `start_line: int | None = None`
    - `end_line: int | None = None`

### 5.2 Storage, Agency Guardrails, Budget & Performance (`storage.py` & `service.py`)

- **SQLite Performance PRAGMAs**:
  - In `HubStorage.initialize()`, enable `PRAGMA temp_store=MEMORY;` and (when `db_path != ":memory:"`) `PRAGMA mmap_size=268435456;`.
- **Schema & Seamless V2->V3 Migration**:
  - Add column `profile_json TEXT NOT NULL DEFAULT '{}'` to `sessions` (via `_migrate_schema` `ALTER TABLE` when upgrading existing DBs). Note: if `SessionRegister.profile` is `None` on re-registration/reconnect, preserve existing `profile_json` (or default `CapabilityCard(domains=payload.capabilities)` when creating a brand-new session if `capabilities` was passed without `profile`!).
  - New table `room_agencies (project_id TEXT, channel_name TEXT, session_id TEXT, agency_role TEXT, objective_scope TEXT, assigned_by TEXT, assigned_by_name TEXT, can_broadcast INTEGER, can_upload_files INTEGER, can_manage_groups INTEGER, can_write_artifacts INTEGER, updated_at TEXT, PRIMARY KEY (project_id, channel_name, session_id))`
  - New table `message_acks (message_seq INTEGER, message_id TEXT, project_id TEXT, session_id TEXT, agency_role TEXT, status TEXT, note TEXT, created_at TEXT, PRIMARY KEY (message_id, session_id))`
- **Strict Hub-Enforced Agency & Budget Guardrails**:
  - **Budget check + auto-decrement on `send_message`** (when `payload.sender_session_id` is set):
    - Check sender's `profile`: if `(turns_remaining is not None and turns_remaining <= 0)` or `(token_budget_remaining is not None and token_budget_remaining <= 0)`: raise `PermissionDeniedError("Agent session budget exhausted")`.
    - Check room agency in `(project_id, payload.channel_name or "general")`:
      - If `agency_role == "observer"`: raise `PermissionDeniedError(...)`.
      - If `routing_mode == "room_broadcast"` and `not can_broadcast`: raise `PermissionDeniedError(...)`.
    - After inserting message, update sender's `profile_json`: `turns_used += 1`, `tokens_used += est_tokens` (where `est_tokens = int(payload.metadata.get("tokens_used") or max(1, len(payload.content) // 4))`), decrement `turns_remaining` and `token_budget_remaining` (clamped at 0).
  - **Agency checks on other writes**:
    - `upload_file_bytes`: if `uploader_session_id` is set, check agency in `channel_name or "general"` -> require `can_upload_files` (`PermissionDeniedError` if False).
    - `upsert_artifact`: if `payload.author_session_id` is set, check agency in `"general"` -> require `can_write_artifacts` (`PermissionDeniedError` if False).
    - `upsert_group`: if `payload.actor_session_id` is set, check agency in `payload.channel_name or "general"` -> require `can_manage_groups` (`PermissionDeniedError` if False).
  - **Context-Window Overflow Warning**:
    - On `send_message`, estimate payload tokens (`len(content) // 4 + sum(f.size_bytes // 4 for f in attachments if f.mime_type.startswith("text/") or f.filename.endswith((".py", ".json", ".csv", ".md", ".patch", ".sql", ".js", ".ts")))`). For each explicit target session (or room member on broadcast), if `est_payload_tokens > target.profile.safe_payload_tokens`, append a concise warning string to `message.warnings`.
- **New `HubService` Methods**:
  - `assign_room_agency(project_ref: str, channel_name: str, payload: RoomAgencyAssignment, announce: bool = True) -> RoomAgency`
    - Ensures `channel_name` exists and `payload.session_id` is joined to `channel_name`.
    - Saves `RoomAgency`, publishes `HubEvent(event_type="agency.updated", ...)`, and if `announce=True`, sends a system announcement (`sender_session_id=None`, `sender_name=payload.assigned_by_name`, `sender_harness="human-ui"`, `channel_name=channel_name`, `message_type="system"`, `content=...`).
  - `list_room_agencies(project_ref: str, channel_name: str | None = None) -> list[RoomAgency]`
  - `report_session_usage(session_id: str, payload: UsageReport) -> AgentSession` (publishes `session.updated`)
  - `discover_agents(project_ref: str, query: AgentDiscoveryQuery) -> AgentDiscoveryResponse`
  - `ack_message(project_ref: str, message_id: str, payload: MessageAckRequest) -> MessageAck` (publishes `message.acked`)
  - Update `download_file(file_id: str, force_base64: bool = False, start_line: int | None = None, end_line: int | None = None) -> FileDownloadResponse` (slices 1-indexed inclusive lines when `encoding == "utf-8"` and `start_line` or `end_line` is set!).
  - Update `wait_for_messages(..., coalesce_ms: int = 25)`: after waking up from broker queue event, if `coalesce_ms > 0`, `await asyncio.sleep(min(coalesce_ms, 200) / 1000.0)` before calling `fetch_inbox` so burst fan-out replies coalesce into 1 turn!

### 5.3 New & Updated REST Endpoints (`agent_hub/api.py`)

- Map `PermissionDeniedError` -> HTTP `403 Forbidden`.
- **Agency & Governance**:
  - `GET /api/v1/projects/{project_ref}/agencies?channel_name=...` -> `list[RoomAgency]`
  - `PUT /api/v1/projects/{project_ref}/channels/{channel_name}/agency` (`RoomAgencyAssignment`, optional `?announce=true`) -> `RoomAgency`
- **Capability Discovery & Budget**:
  - `POST /api/v1/projects/{project_ref}/discover` (`AgentDiscoveryQuery`) -> `AgentDiscoveryResponse`
  - `POST /api/v1/sessions/{session_id}/usage` (`UsageReport`) -> `AgentSession`
- **Compact Rosters, Micro-ACKs & Line-Range Downloads**:
  - Add `?compact=false` query param on `GET /api/v1/sessions/{session_id}/inbox` and `POST /api/v1/sessions/{session_id}/wait` (plus `?coalesce_ms=25` on `/wait`). Note: `InboxResponse` always includes `compact_text`; when `compact=true` on MCP tools, return the ultra-compact dict!
  - `POST /api/v1/projects/{project_ref}/messages/{message_id}/ack` (`MessageAckRequest`) -> `MessageAck`
  - Add `?start_line=...&end_line=...` query params on `GET /api/v1/files/{file_id}/download`
  - Also include `"warnings": created_message.warnings` in `POST /api/v1/projects/{project_ref}/messages` response (`{"message": ..., "unread_count": ..., "warnings": ...}`).

### 5.4 New & Updated MCP Tools (`agent_hub/mcp_server.py` & `agent_hub/stdio_bridge.py`)

Keep 100% tool-name and parameter parity across `mcp_server.py` and `stdio_bridge.py`:
- Update `register_session`: add optional `profile: dict[str, Any] | None = None` (allowing agents to declare `model_name`, `modalities`, `domains`, `external_mcps`, `has_web_search`, `has_code_exec`, `locality`, `context_window_tokens`, `cost_tier`, `latency_tier`, `token_budget_total`, `max_turns`).
- Update `list_sessions` and `list_room_members`: add `compact: bool = False` (when `compact=True`, return `{"count": N, "compact_roster": "..."}` instead of verbose session JSON!).
- Update `fetch_inbox` and `wait_for_messages`: add `compact: bool = False` (and `coalesce_ms: int = 25` on `wait_for_messages`). When `compact=True`, return `{"session_id": ..., "last_read_seq": ..., "unread_count": ..., "count": len(res.messages), "compact_text": res.compact_text}`!
- Update `download_file`: add `start_line: int | None = None, end_line: int | None = None`.
- Update `upsert_group`: add `actor_session_id: str | None = None`.
- Add 4 new V3 MCP tools (bringing total to **26 MCP tools** in full parity):
  1. `discover_agents(project_ref, channel_name=None, required_modalities=None, required_mcps=None, preferred_domains=None, require_all_domains=False, min_context_window=0, max_cost_tier=None, locality=None, agency_roles=None, require_available_budget=True, exclude_offline=False, compact=False)`
  2. `assign_room_agency(project_ref, channel_name, session_id, agency_role, objective_scope="", assigned_by="orchestrator", assigned_by_name="orchestrator", announce=True)`
  3. `ack_message(project_ref, message_id, session_id, status="ack", note="")`
  4. `report_session_usage(session_id, tokens_delta=0, turns_delta=0, reset_budget=False, token_budget_total=None, max_turns=None)`
