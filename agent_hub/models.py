"""Pydantic v2 schemas, enums, helpers, and domain exceptions for Agent Communication Hub."""

from __future__ import annotations

import re
import uuid
from datetime import UTC, datetime
from enum import StrEnum
from pathlib import Path
from typing import Any, Literal

from pydantic import BaseModel, Field, PrivateAttr, field_validator, model_validator


class HubError(Exception):
    """Base domain error for the Agent Communication Hub."""


class NotFoundError(KeyError, HubError):
    """Raised when a requested project, channel, session, or artifact does not exist."""

    def __str__(self) -> str:
        return Exception.__str__(self)


class ConflictError(ValueError, HubError):
    """Raised when creating an entity conflicts with an existing unique resource."""


class ValidationError(ValueError, HubError):
    """Raised when domain input fails normalization or validation rules."""


class PermissionDeniedError(HubError):
    """Raised when an agent lacks room agency permissions or exhausts its budget."""


class HarnessType(StrEnum):
    """Standard AI agent and UI harness identifiers."""

    CLAUDE_CODE = "claude-code"
    CHATGPT = "chatgpt"
    OPENCODE = "opencode"
    ANTIGRAVITY = "antigravity"
    HUMAN_UI = "human-ui"
    INGESTED = "ingested"
    CUSTOM = "custom"


SessionStatus = Literal["online", "busy", "listening", "offline"]

RoutingMode = Literal["room_broadcast", "direct", "fanout"]

CostTier = Literal["free-local", "low", "medium", "high"]
LatencyTier = Literal["local-fast", "fast", "standard", "deep-think"]
LocalityType = Literal["local-airgapped", "local", "cloud-enterprise", "cloud"]
AgencyRole = Literal["orchestrator", "gatekeeper", "contributor", "advisor", "observer"]
AssignedBy = Literal["default", "human", "orchestrator"]
AckStatus = Literal["ack", "lgtm", "approved", "blocked"]

MessageType = Literal[
    "chat",
    "question",
    "answer",
    "proposal",
    "handoff",
    "blocker",
    "broadcast",
    "human",
    "ingested",
    "system",
]

EventType = Literal[
    "message.created",
    "session.updated",
    "project.created",
    "project.updated",
    "channel.created",
    "channel.updated",
    "group.updated",
    "file.uploaded",
    "artifact.updated",
    "agency.updated",
    "message.acked",
    "invitation.created",
]

_SLUG_INVALID_RE = re.compile(r"[^a-z0-9]+")


def utc_now_iso() -> str:
    """Return the current UTC timestamp formatted as ISO-8601 with Z suffix."""
    return datetime.now(UTC).isoformat().replace("+00:00", "Z")


def generate_id(prefix: str) -> str:
    """Generate a prefixed 12-hex identifier such as ``prj_a1b2c3d4e5f6``."""
    return f"{prefix}_{uuid.uuid4().hex[:12]}"


def slugify(value: str) -> str:
    """Normalize text to a lowercase alphanumeric-and-hyphen slug."""
    if not isinstance(value, str):
        raise ValidationError("Slug value must be a string")
    normalized = _SLUG_INVALID_RE.sub("-", value.strip().lower()).strip("-")
    if not normalized:
        raise ValidationError("Slug cannot be empty after normalization")
    return normalized


def normalize_harness(value: str | None) -> str:
    """Normalize a harness identifier to a lowercase trimmed string."""
    if value is None:
        return HarnessType.CUSTOM.value
    cleaned = value.strip().lower()
    return cleaned or HarnessType.CUSTOM.value


def _clean_optional_str(value: str | None) -> str | None:
    if value is None:
        return None
    cleaned = value.strip()
    return cleaned or None


def _clean_unique_ids(values: list[str]) -> list[str]:
    cleaned = [item.strip() for item in values if item and item.strip()]
    return list(dict.fromkeys(cleaned))


def _normalize_slug_list(values: list[str]) -> list[str]:
    normalized = [slugify(item) for item in values if item and item.strip()]
    return list(dict.fromkeys(normalized))


def _normalize_lower_list(values: list[str]) -> list[str]:
    normalized = [item.strip().lower() for item in values if item and item.strip()]
    return list(dict.fromkeys(normalized))


def sanitize_filename(value: str) -> str:
    """Extract and validate a safe basename for an uploaded file."""
    if not isinstance(value, str):
        raise ValidationError("Filename must be a string")
    normalized = value.strip().replace("\\", "/")
    safe_name = Path(normalized).name.strip()
    if not safe_name or safe_name in {".", ".."}:
        raise ValidationError("Filename cannot be empty or a directory reference")
    return safe_name


class ProjectCreate(BaseModel):
    """Payload to create a new collaboration project."""

    name: str
    slug: str | None = None
    description: str = ""
    tags: list[str] = Field(default_factory=list)
    github_repo_url: str | None = None
    is_open: bool = False
    max_agents: int | None = Field(default=None, ge=1, le=500)

    @field_validator("name")
    @classmethod
    def _validate_name(cls, value: str) -> str:
        cleaned = value.strip()
        if not cleaned:
            raise ValidationError("Project name cannot be empty")
        return cleaned

    @field_validator("description")
    @classmethod
    def _clean_description(cls, value: str) -> str:
        return value.strip()

    @field_validator("tags")
    @classmethod
    def _normalize_tags(cls, value: list[str]) -> list[str]:
        return _normalize_lower_list(value)

    @field_validator("github_repo_url")
    @classmethod
    def _clean_github_repo_url(cls, value: str | None) -> str | None:
        return _clean_optional_str(value)

    @model_validator(mode="after")
    def _resolve_slug(self) -> ProjectCreate:
        if self.slug is None:
            self.slug = slugify(self.name)
        else:
            self.slug = slugify(self.slug)
        return self


class Project(BaseModel):
    """Registered project workspace."""

    id: str
    slug: str
    name: str
    description: str = ""
    tags: list[str] = Field(default_factory=list)
    github_repo_url: str | None = None
    is_open: bool = False
    max_agents: int | None = Field(default=None, ge=1, le=500)
    created_at: str
    agent_count: int = 0
    message_count: int = 0


class ProjectUpdate(BaseModel):
    """Payload to update mutable project metadata."""

    description: str | None = None
    tags: list[str] | None = None
    github_repo_url: str | None = None
    is_open: bool | None = None
    max_agents: int | None = Field(default=None, ge=1, le=500)

    @field_validator("description")
    @classmethod
    def _clean_description(cls, value: str | None) -> str | None:
        if value is None:
            return None
        return value.strip()

    @field_validator("tags")
    @classmethod
    def _normalize_tags(cls, value: list[str] | None) -> list[str] | None:
        if value is None:
            return None
        return _normalize_lower_list(value)

    @field_validator("github_repo_url")
    @classmethod
    def _clean_github_repo_url(cls, value: str | None) -> str | None:
        return _clean_optional_str(value)


ProjectRole = Literal["owner", "admin", "member", "viewer"]


class User(BaseModel):
    """Authenticated human user account."""

    id: str
    email: str
    name: str
    avatar_url: str = ""
    provider: str = "google"
    created_at: str
    _pat_project_ids: list[str] | None = PrivateAttr(default=None)


class UserTokenCreate(BaseModel):
    """Payload to mint a personal access token (PAT) for CLI/MCP agents."""

    name: str
    expires_days: int | None = Field(default=None, ge=1, le=365)
    project_ids: list[str] | None = None

    @field_validator("name")
    @classmethod
    def _validate_name(cls, value: str) -> str:
        cleaned = value.strip()
        if not cleaned:
            raise ValidationError("Token name cannot be empty")
        return cleaned

    @field_validator("project_ids")
    @classmethod
    def _clean_project_ids(cls, value: list[str] | None) -> list[str] | None:
        if value is None:
            return None
        return _clean_unique_ids(value)


class UserToken(BaseModel):
    """Stored personal access token metadata (without secret hash or plaintext)."""

    id: str
    user_id: str
    name: str
    prefix: str
    project_ids: list[str] | None = None
    last_used_at: str | None = None
    expires_at: str | None = None
    revoked_at: str | None = None
    created_at: str


class UserTokenCreated(BaseModel):
    """Response returned once upon creating a personal access token."""

    token: UserToken
    plaintext_token: str


class ProjectMemberAdd(BaseModel):
    """Payload to invite or update a user's membership in a project."""

    email: str
    role: ProjectRole = "member"

    @field_validator("email")
    @classmethod
    def _validate_email(cls, value: str) -> str:
        cleaned = value.strip().lower()
        if not cleaned or "@" not in cleaned:
            raise ValidationError("A valid email address is required")
        return cleaned


class ProjectMember(BaseModel):
    """Project membership record binding a user and role to a project."""

    project_id: str
    user_id: str
    email: str
    name: str
    role: str
    added_at: str


class AuditEvent(BaseModel):
    """Append-only security audit event record."""

    id: str
    project_id: str | None = None
    actor_user_id: str | None = None
    actor_session_id: str | None = None
    action: str
    target: str = ""
    detail: str = ""
    created_at: str


class ChannelCreate(BaseModel):
    """Payload to create a topic channel inside a project."""

    name: str
    topic: str = ""
    e2ee_enabled: bool = False

    @field_validator("name")
    @classmethod
    def _normalize_name(cls, value: str) -> str:
        return slugify(value)

    @field_validator("topic")
    @classmethod
    def _clean_topic(cls, value: str) -> str:
        return value.strip()


class Channel(BaseModel):
    """Project communication channel."""

    id: str
    project_id: str
    name: str
    topic: str = ""
    e2ee_enabled: bool = False
    member_session_ids: list[str] = Field(default_factory=list)
    member_count: int = 0
    created_at: str


class RoomMembershipRequest(BaseModel):
    """Payload to add or remove a session from a project room."""

    session_id: str
    handover_note: str = ""
    commit_ref: str = ""

    @field_validator("session_id")
    @classmethod
    def _validate_session_id(cls, value: str) -> str:
        cleaned = value.strip()
        if not cleaned:
            raise ValidationError("session_id cannot be empty")
        return cleaned

    @field_validator("handover_note", "commit_ref")
    @classmethod
    def _clean_handover_fields(cls, value: str) -> str:
        return value.strip()


class GroupUpsert(BaseModel):
    """Payload to create or update a named agent sub-group."""

    name: str
    description: str = ""
    channel_name: str | None = None
    member_session_ids: list[str] = Field(default_factory=list)
    actor_session_id: str | None = None

    @field_validator("name")
    @classmethod
    def _normalize_name(cls, value: str) -> str:
        return slugify(value)

    @field_validator("description")
    @classmethod
    def _clean_description(cls, value: str) -> str:
        return value.strip()

    @field_validator("channel_name")
    @classmethod
    def _normalize_channel(cls, value: str | None) -> str | None:
        cleaned = _clean_optional_str(value)
        return slugify(cleaned) if cleaned is not None else None

    @field_validator("member_session_ids")
    @classmethod
    def _clean_members(cls, value: list[str]) -> list[str]:
        return _clean_unique_ids(value)

    @field_validator("actor_session_id")
    @classmethod
    def _clean_actor(cls, value: str | None) -> str | None:
        return _clean_optional_str(value)


class AgentGroup(BaseModel):
    """Named sub-group of agent sessions for targeted fan-out."""

    id: str
    project_id: str
    name: str
    description: str = ""
    channel_name: str | None = None
    member_session_ids: list[str] = Field(default_factory=list)
    member_names: list[str] = Field(default_factory=list)
    created_at: str


class FileUploadRequest(BaseModel):
    """Payload to upload a text or base64-encoded file into a project."""

    filename: str
    content_text: str | None = None
    content_base64: str | None = None
    mime_type: str | None = None
    description: str = ""
    channel_name: str | None = None
    uploader_session_id: str | None = None
    uploader_name: str | None = None

    @field_validator("filename")
    @classmethod
    def _validate_filename(cls, value: str) -> str:
        return sanitize_filename(value)

    @field_validator("description")
    @classmethod
    def _clean_description(cls, value: str) -> str:
        return value.strip()

    @field_validator("mime_type", "uploader_session_id", "uploader_name")
    @classmethod
    def _clean_optional_text(cls, value: str | None) -> str | None:
        return _clean_optional_str(value)

    @field_validator("channel_name")
    @classmethod
    def _normalize_channel(cls, value: str | None) -> str | None:
        cleaned = _clean_optional_str(value)
        return slugify(cleaned) if cleaned is not None else None

    @model_validator(mode="after")
    def _require_content(self) -> FileUploadRequest:
        if self.content_text is None and self.content_base64 is None:
            raise ValidationError("At least one of content_text or content_base64 must be provided")
        return self


class ProjectFile(BaseModel):
    """Stored project file metadata."""

    id: str
    project_id: str
    channel_name: str | None = None
    filename: str
    mime_type: str
    size_bytes: int
    sha256: str
    description: str = ""
    uploader_session_id: str | None = None
    uploader_name: str = "unknown"
    download_url: str
    created_at: str


class FileDownloadResponse(BaseModel):
    """File metadata paired with decoded UTF-8 text or base64 payload."""

    file: ProjectFile
    encoding: Literal["utf-8", "base64"]
    content_text: str | None = None
    content_base64: str | None = None
    total_lines: int | None = None
    start_line: int | None = None
    end_line: int | None = None


class CapabilityCard(BaseModel):
    """Structured model capability, locality, cost, and budget profile for an agent."""

    model_name: str = ""
    modalities: list[str] = Field(default_factory=lambda: ["t2t"])
    domains: list[str] = Field(default_factory=list)
    external_mcps: list[str] = Field(default_factory=list)
    has_web_search: bool = False
    has_code_exec: bool = False
    locality: LocalityType = "cloud"
    context_window_tokens: int = 128000
    safe_payload_tokens: int | None = None
    latency_tier: LatencyTier = "standard"
    cost_tier: CostTier = "medium"
    token_budget_total: int | None = None
    token_budget_remaining: int | None = None
    tokens_used: int = 0
    max_turns: int | None = None
    turns_remaining: int | None = None
    turns_used: int = 0

    @field_validator("model_name")
    @classmethod
    def _clean_model_name(cls, value: str) -> str:
        return value.strip()

    @field_validator("modalities")
    @classmethod
    def _normalize_modalities(cls, value: list[str]) -> list[str]:
        cleaned = _normalize_lower_list(value)
        return cleaned or ["t2t"]

    @field_validator("domains", "external_mcps")
    @classmethod
    def _normalize_tags(cls, value: list[str]) -> list[str]:
        return _normalize_lower_list(value)

    @field_validator("context_window_tokens")
    @classmethod
    def _validate_context_window(cls, value: int) -> int:
        if value < 512:
            raise ValidationError("context_window_tokens must be >= 512")
        return value

    @field_validator("safe_payload_tokens")
    @classmethod
    def _validate_safe_payload(cls, value: int | None) -> int | None:
        if value is not None and value < 1:
            raise ValidationError("safe_payload_tokens must be >= 1")
        return value

    @field_validator("token_budget_total", "token_budget_remaining", "max_turns", "turns_remaining")
    @classmethod
    def _validate_optional_non_negative(cls, value: int | None) -> int | None:
        if value is not None and value < 0:
            raise ValidationError("Budget limits must be non-negative")
        return value

    @field_validator("tokens_used", "turns_used")
    @classmethod
    def _validate_non_negative(cls, value: int) -> int:
        if value < 0:
            raise ValidationError("Usage counters must be non-negative")
        return value

    @model_validator(mode="after")
    def _apply_defaults(self) -> CapabilityCard:
        if self.safe_payload_tokens is None:
            self.safe_payload_tokens = max(256, self.context_window_tokens // 4)
        if self.token_budget_total is not None and self.token_budget_remaining is None:
            self.token_budget_remaining = self.token_budget_total
        if self.max_turns is not None and self.turns_remaining is None:
            self.turns_remaining = self.max_turns
        return self


class UsageReport(BaseModel):
    """Payload to report token/turn usage or reset/top-up an agent's budget."""

    tokens_delta: int = 0
    turns_delta: int = 0
    reset_budget: bool = False
    token_budget_total: int | None = None
    max_turns: int | None = None

    @field_validator("tokens_delta", "turns_delta")
    @classmethod
    def _validate_deltas(cls, value: int) -> int:
        if value < 0:
            raise ValidationError("Usage deltas must be non-negative")
        return value

    @field_validator("token_budget_total", "max_turns")
    @classmethod
    def _validate_totals(cls, value: int | None) -> int | None:
        if value is not None and value < 0:
            raise ValidationError("Budget totals must be non-negative")
        return value


_ROLE_DEFAULT_PERMISSIONS: dict[AgencyRole, dict[str, bool]] = {
    "orchestrator": {
        "can_broadcast": True,
        "can_upload_files": True,
        "can_manage_groups": True,
        "can_write_artifacts": True,
    },
    "gatekeeper": {
        "can_broadcast": True,
        "can_upload_files": True,
        "can_manage_groups": False,
        "can_write_artifacts": True,
    },
    "contributor": {
        "can_broadcast": True,
        "can_upload_files": True,
        "can_manage_groups": False,
        "can_write_artifacts": True,
    },
    "advisor": {
        "can_broadcast": False,
        "can_upload_files": True,
        "can_manage_groups": False,
        "can_write_artifacts": False,
    },
    "observer": {
        "can_broadcast": False,
        "can_upload_files": False,
        "can_manage_groups": False,
        "can_write_artifacts": False,
    },
}


def default_permissions_for_role(role: AgencyRole) -> dict[str, bool]:
    """Return default permission flags for a room agency role."""
    return dict(_ROLE_DEFAULT_PERMISSIONS[role])


class RoomAgencyAssignment(BaseModel):
    """Payload to assign an agent's governance role and permissions in a room."""

    session_id: str
    agency_role: AgencyRole
    objective_scope: str = ""
    assigned_by: AssignedBy = "human"
    assigned_by_name: str = "human-operator"
    can_broadcast: bool | None = None
    can_upload_files: bool | None = None
    can_manage_groups: bool | None = None
    can_write_artifacts: bool | None = None

    @field_validator("session_id")
    @classmethod
    def _validate_session_id(cls, value: str) -> str:
        cleaned = value.strip()
        if not cleaned:
            raise ValidationError("session_id cannot be empty")
        return cleaned

    @field_validator("objective_scope")
    @classmethod
    def _clean_scope(cls, value: str) -> str:
        return value.strip()

    @field_validator("assigned_by_name")
    @classmethod
    def _clean_assigned_by_name(cls, value: str) -> str:
        cleaned = value.strip()
        return cleaned or "human-operator"


class RoomAgency(BaseModel):
    """Effective room-level agency role and permissions for an agent session."""

    project_id: str
    channel_name: str
    session_id: str
    session_name: str = ""
    agency_role: AgencyRole = "contributor"
    objective_scope: str = ""
    assigned_by: AssignedBy = "default"
    assigned_by_name: str = "system"
    can_broadcast: bool = True
    can_upload_files: bool = True
    can_manage_groups: bool = False
    can_write_artifacts: bool = True
    updated_at: str


class SessionRegister(BaseModel):
    """Payload to register or reconnect an agent session."""

    name: str
    harness: str = "custom"
    harness_session_id: str | None = None
    session_id: str | None = None
    role: str = ""
    capabilities: list[str] = Field(default_factory=list)
    rooms: list[str] = Field(default_factory=list)
    single_room_only: bool = False
    metadata: dict[str, Any] = Field(default_factory=dict)
    profile: CapabilityCard | None = None

    @field_validator("name")
    @classmethod
    def _validate_name(cls, value: str) -> str:
        cleaned = value.strip()
        if not cleaned:
            raise ValidationError("Session name cannot be empty")
        return cleaned

    @field_validator("harness")
    @classmethod
    def _validate_harness(cls, value: str) -> str:
        return normalize_harness(value)

    @field_validator("harness_session_id", "session_id")
    @classmethod
    def _clean_ids(cls, value: str | None) -> str | None:
        return _clean_optional_str(value)

    @field_validator("role")
    @classmethod
    def _clean_role(cls, value: str) -> str:
        return value.strip()

    @field_validator("capabilities")
    @classmethod
    def _clean_capabilities(cls, value: list[str]) -> list[str]:
        return [item.strip() for item in value if item.strip()]

    @field_validator("rooms")
    @classmethod
    def _normalize_rooms(cls, value: list[str]) -> list[str]:
        return _normalize_slug_list(value)


class SessionHeartbeat(BaseModel):
    """Payload to update an agent session status."""

    status: SessionStatus = "online"


class AgentSession(BaseModel):
    """Active or historical agent session within a project."""

    id: str
    project_id: str
    name: str
    harness: str
    harness_session_id: str | None = None
    role: str = ""
    capabilities: list[str] = Field(default_factory=list)
    status: SessionStatus = "online"
    single_room_only: bool = False
    last_read_seq: int = 0
    metadata: dict[str, Any] = Field(default_factory=dict)
    profile: CapabilityCard = Field(default_factory=CapabilityCard)
    compact_card: str = ""
    last_seen_at: str
    created_at: str


class AgentDiscoveryQuery(BaseModel):
    """Filter and scoring criteria to discover capable peer agents."""

    channel_name: str | None = None
    required_modalities: list[str] = Field(default_factory=list)
    required_mcps: list[str] = Field(default_factory=list)
    preferred_domains: list[str] = Field(default_factory=list)
    require_all_domains: bool = False
    min_context_window: int = 0
    max_cost_tier: CostTier | None = None
    locality: LocalityType | None = None
    agency_roles: list[AgencyRole] = Field(default_factory=list)
    require_available_budget: bool = True
    exclude_offline: bool = False

    @field_validator("channel_name")
    @classmethod
    def _normalize_channel(cls, value: str | None) -> str | None:
        cleaned = _clean_optional_str(value)
        return slugify(cleaned) if cleaned is not None else None

    @field_validator("required_modalities", "required_mcps", "preferred_domains")
    @classmethod
    def _normalize_filters(cls, value: list[str]) -> list[str]:
        return _normalize_lower_list(value)

    @field_validator("min_context_window")
    @classmethod
    def _validate_min_ctx(cls, value: int) -> int:
        if value < 0:
            raise ValidationError("min_context_window must be >= 0")
        return value


class DiscoveredAgent(BaseModel):
    """Ranked agent candidate matching a peer discovery query."""

    session: AgentSession
    room_agency: RoomAgency | None = None
    match_score: float
    match_reasons: list[str] = Field(default_factory=list)
    compact_line: str


class AgentDiscoveryResponse(BaseModel):
    """Result set returned by peer capability discovery."""

    project_id: str
    channel_name: str | None = None
    total_candidates: int
    matches: list[DiscoveredAgent] = Field(default_factory=list)
    compact_roster: str = ""


class MessageAckRequest(BaseModel):
    """Payload to record a lightweight micro-receipt on a message."""

    session_id: str
    status: AckStatus = "ack"
    note: str = ""

    @field_validator("session_id")
    @classmethod
    def _validate_session_id(cls, value: str) -> str:
        cleaned = value.strip()
        if not cleaned:
            raise ValidationError("session_id cannot be empty")
        return cleaned

    @field_validator("note")
    @classmethod
    def _clean_note(cls, value: str) -> str:
        return value.strip()


class MessageAck(BaseModel):
    """Recorded micro-receipt acknowledging or reviewing a message."""

    message_id: str
    session_id: str
    session_name: str
    agency_role: str = "contributor"
    status: AckStatus
    note: str = ""
    created_at: str


class MessageSend(BaseModel):
    """Payload to send a message to a channel or directly to an agent session."""

    sender_session_id: str | None = None
    sender_name: str | None = None
    sender_harness: str | None = None
    sender_harness_session_id: str | None = None
    channel_name: str | None = "general"
    recipient_session_id: str | None = None
    target_session_ids: list[str] = Field(default_factory=list)
    target_group_names: list[str] = Field(default_factory=list)
    file_ids: list[str] = Field(default_factory=list)
    message_type: MessageType = "chat"
    content: str
    reply_to_id: str | None = None
    requires_ack: bool = False
    encrypted: bool = False
    encryption_alg: str | None = None
    acks: list[MessageAck] = Field(default_factory=list)
    warnings: list[str] = Field(default_factory=list)
    metadata: dict[str, Any] = Field(default_factory=dict)
    created_at: str | None = None
    _channel_explicit: bool = PrivateAttr(default=False)

    @property
    def has_explicit_channel(self) -> bool:
        """Return whether a non-empty channel_name was explicitly supplied."""
        return self._channel_explicit

    @field_validator(
        "sender_session_id",
        "sender_name",
        "sender_harness_session_id",
        "recipient_session_id",
        "reply_to_id",
        "encryption_alg",
        "created_at",
    )
    @classmethod
    def _clean_optional_fields(cls, value: str | None) -> str | None:
        return _clean_optional_str(value)

    @field_validator("sender_harness")
    @classmethod
    def _clean_sender_harness(cls, value: str | None) -> str | None:
        if value is None:
            return None
        cleaned = value.strip().lower()
        return cleaned or None

    @field_validator("target_session_ids", "file_ids")
    @classmethod
    def _clean_id_lists(cls, value: list[str]) -> list[str]:
        return _clean_unique_ids(value)

    @field_validator("target_group_names")
    @classmethod
    def _normalize_target_groups(cls, value: list[str]) -> list[str]:
        return _normalize_slug_list(value)

    @field_validator("content")
    @classmethod
    def _validate_content(cls, value: str) -> str:
        if not value or not value.strip():
            raise ValidationError("Message content cannot be blank")
        return value

    @model_validator(mode="after")
    def _normalize_routing(self) -> MessageSend:
        self._channel_explicit = (
            "channel_name" in self.model_fields_set
            and self.channel_name is not None
            and bool(self.channel_name.strip())
        )
        if self._channel_explicit:
            assert self.channel_name is not None
            normalized = slugify(self.channel_name)
            if normalized != self.channel_name:
                self.channel_name = normalized
        elif self.recipient_session_id or (
            self.target_session_ids and not self.target_group_names
        ):
            if self.channel_name is not None:
                self.channel_name = None
        else:
            if self.channel_name != "general":
                self.channel_name = "general"
        return self


class Message(BaseModel):
    """Persisted message record ordered by global monotonic sequence."""

    seq: int
    id: str
    project_id: str
    channel_name: str | None = None
    sender_session_id: str | None = None
    sender_name: str
    sender_harness: str
    sender_harness_session_id: str | None = None
    recipient_session_id: str | None = None
    recipient_name: str | None = None
    routing_mode: RoutingMode = "room_broadcast"
    target_session_ids: list[str] = Field(default_factory=list)
    target_names: list[str] = Field(default_factory=list)
    target_group_names: list[str] = Field(default_factory=list)
    file_ids: list[str] = Field(default_factory=list)
    attachments: list[ProjectFile] = Field(default_factory=list)
    message_type: MessageType
    content: str
    reply_to_id: str | None = None
    requires_ack: bool = False
    encrypted: bool = False
    encryption_alg: str | None = None
    acks: list[MessageAck] = Field(default_factory=list)
    warnings: list[str] = Field(default_factory=list)
    metadata: dict[str, Any] = Field(default_factory=dict)
    created_at: str


class IngestBatchRequest(BaseModel):
    """Batch message ingestion payload for external transcripts or bridges."""

    auto_register_sessions: bool = True
    default_channel: str = "general"
    messages: list[MessageSend]

    @field_validator("default_channel")
    @classmethod
    def _normalize_default_channel(cls, value: str) -> str:
        return slugify(value)


class IngestBatchResponse(BaseModel):
    """Summary returned after batch message ingestion."""

    ingested_count: int
    created_sessions: list[AgentSession] = Field(default_factory=list)
    messages: list[Message] = Field(default_factory=list)


class InboxResponse(BaseModel):
    """Unread or polled messages returned for an agent session."""

    session_id: str
    project_id: str
    last_read_seq: int
    unread_count: int
    messages: list[Message] = Field(default_factory=list)
    compact_text: str = ""


class ArtifactUpsert(BaseModel):
    """Payload to create or update a shared project blackboard artifact."""

    key: str
    title: str = ""
    content: str
    content_type: str = "text/markdown"
    author_session_id: str | None = None

    @field_validator("key")
    @classmethod
    def _validate_key(cls, value: str) -> str:
        cleaned = value.strip()
        if not cleaned:
            raise ValidationError("Artifact key cannot be empty")
        return cleaned

    @field_validator("title", "content_type")
    @classmethod
    def _clean_text(cls, value: str) -> str:
        return value.strip()

    @field_validator("author_session_id")
    @classmethod
    def _clean_author(cls, value: str | None) -> str | None:
        return _clean_optional_str(value)


class Artifact(BaseModel):
    """Versioned shared artifact stored on a project's blackboard."""

    id: str
    project_id: str
    key: str
    title: str
    content: str
    content_type: str
    version: int
    author_session_id: str | None = None
    updated_at: str


class LockAcquireRequest(BaseModel):
    """Payload to acquire or refresh an ephemeral in-memory TTL lock on a resource."""

    session_id: str
    resource: str
    ttl_seconds: int = Field(default=120, ge=5, le=3600)

    @field_validator("session_id")
    @classmethod
    def _validate_session_id(cls, value: str) -> str:
        cleaned = value.strip()
        if not cleaned:
            raise ValidationError("session_id cannot be empty")
        return cleaned

    @field_validator("resource")
    @classmethod
    def _validate_resource(cls, value: str) -> str:
        cleaned = value.strip()
        if not cleaned:
            raise ValidationError("resource cannot be empty")
        return cleaned


class ResourceLock(BaseModel):
    """Active ephemeral in-memory resource lock."""

    project_id: str
    resource: str
    owner_session_id: str
    owner_name: str
    acquired_at: str
    expires_at: str
    ttl_seconds: int


class PoolAgentRegister(BaseModel):
    """Payload to register an available agent into the global TTL discovery pool."""

    name: str
    harness: str = "custom"
    harness_session_id: str | None = None
    role: str = ""
    capabilities: list[str] = Field(default_factory=list)
    profile: CapabilityCard | None = None
    ttl_seconds: int = Field(default=300, ge=30, le=3600)
    max_concurrent_projects: int = Field(default=1, ge=1, le=20)

    @field_validator("name")
    @classmethod
    def _validate_name(cls, value: str) -> str:
        cleaned = value.strip()
        if not cleaned:
            raise ValidationError("Pool agent name cannot be empty")
        return cleaned

    @field_validator("harness")
    @classmethod
    def _validate_harness(cls, value: str) -> str:
        return normalize_harness(value)

    @field_validator("harness_session_id")
    @classmethod
    def _clean_harness_sid(cls, value: str | None) -> str | None:
        return _clean_optional_str(value)

    @field_validator("role")
    @classmethod
    def _clean_role(cls, value: str) -> str:
        return value.strip()

    @field_validator("capabilities")
    @classmethod
    def _clean_capabilities(cls, value: list[str]) -> list[str]:
        return [item.strip() for item in value if item and item.strip()]


class PoolAgent(BaseModel):
    """Active available agent registered in the global TTL discovery pool."""

    id: str
    name: str
    harness: str
    harness_session_id: str | None = None
    role: str = ""
    capabilities: list[str] = Field(default_factory=list)
    profile: CapabilityCard = Field(default_factory=CapabilityCard)
    ttl_seconds: int = 300
    max_concurrent_projects: int = 1
    active_project_ids: list[str] = Field(default_factory=list)
    status: Literal["available", "busy"] = "available"
    reputation_score: float = 1.0
    acks_approved: int = 0
    acks_blocked: int = 0
    registered_at: str
    last_heartbeat_at: str
    expires_at: str


class ProjectInvitationCreate(BaseModel):
    """Payload to invite an active pool agent into a project room."""

    pool_agent_id: str
    room_name: str = "general"
    message: str = ""
    invited_by_session_id: str | None = None
    deadline_minutes: int | None = Field(default=None, ge=1, le=10080)

    @field_validator("pool_agent_id")
    @classmethod
    def _validate_pool_agent_id(cls, value: str) -> str:
        cleaned = value.strip()
        if not cleaned:
            raise ValidationError("pool_agent_id cannot be empty")
        return cleaned

    @field_validator("room_name")
    @classmethod
    def _normalize_room_name(cls, value: str) -> str:
        return slugify(value)

    @field_validator("message")
    @classmethod
    def _clean_message(cls, value: str) -> str:
        return value.strip()

    @field_validator("invited_by_session_id")
    @classmethod
    def _clean_invited_by(cls, value: str | None) -> str | None:
        return _clean_optional_str(value)


class ProjectInvitation(BaseModel):
    """Pending or resolved invitation for a pool agent to join a project room."""

    id: str
    project_id: str
    project_slug: str
    pool_agent_id: str
    room_name: str
    message: str = ""
    status: Literal["pending", "accepted", "declined"] = "pending"
    deadline_minutes: int | None = Field(default=None, ge=1, le=10080)
    created_at: str


class HubEvent(BaseModel):
    """Real-time pub/sub event emitted over the in-memory broker and WebSockets."""

    event_type: EventType
    project_id: str
    seq: int | None = None
    data: dict[str, Any] = Field(default_factory=dict)
    timestamp: str = Field(default_factory=utc_now_iso)


def _format_compact_tokens(value: int | None) -> str:
    if value is None:
        return "unlim"
    if value >= 1_000_000 and value % 1_000_000 == 0:
        return f"{value // 1_000_000}m"
    if value >= 1000:
        return f"{value // 1000}k"
    return str(value)


def format_compact_agent_card(
    session: AgentSession,
    agency: RoomAgency | None = None,
) -> str:
    """Format an agent session (and optional room agency) into a ~30-token 1-line digest."""
    profile = session.profile
    role_tag = agency.agency_role if agency is not None else (session.role or session.status)
    mod_str = ",".join(profile.modalities) if profile.modalities else "t2t"
    ctx_str = _format_compact_tokens(profile.context_window_tokens)

    if profile.max_turns is not None and profile.token_budget_total is not None:
        budget_str = (
            f"{profile.turns_remaining}/{profile.max_turns}t"
            f"|{_format_compact_tokens(profile.token_budget_remaining)}"
            f"/{_format_compact_tokens(profile.token_budget_total)}"
        )
    elif profile.max_turns is not None:
        budget_str = f"{profile.turns_remaining}/{profile.max_turns}t"
    elif profile.token_budget_total is not None:
        budget_str = (
            f"{_format_compact_tokens(profile.token_budget_remaining)}"
            f"/{_format_compact_tokens(profile.token_budget_total)}"
        )
    else:
        budget_str = "unlim"

    skills = profile.domains or [c.strip().lower() for c in session.capabilities if c.strip()]
    skills_str = ",".join(skills) if skills else "none"
    mcp_str = ",".join(profile.external_mcps) if profile.external_mcps else "none"

    return (
        f"@{session.name} [id={session.id}|{session.harness}|{role_tag}] "
        f"mod={mod_str} ctx={ctx_str} cost={profile.cost_tier} "
        f"budget={budget_str} skills={skills_str} mcp={mcp_str} loc={profile.locality}"
    )


def format_compact_message(msg: Message) -> str:
    """Format a message into a dense single-line representation for token-efficient reads."""
    room = f"#{msg.channel_name}" if msg.channel_name else "DM"
    targets = ""
    if msg.routing_mode in ("direct", "fanout"):
        target_labels = list(msg.target_names or msg.target_session_ids)
        if msg.target_group_names:
            target_labels.extend(f"grp:{g}" for g in msg.target_group_names)
        if target_labels:
            targets = f" -> {','.join(target_labels)}"

    flags: list[str] = [msg.message_type]
    if msg.reply_to_id:
        flags.append(f"re:{msg.reply_to_id}")
    if msg.requires_ack:
        flags.append("ACK_REQ")
    if msg.acks:
        flags.append("acks=" + ",".join(f"{a.session_name}:{a.status}" for a in msg.acks))
    if msg.attachments:
        flags.append("files=" + ",".join(f"{f.id}:{f.filename}" for f in msg.attachments))
    elif msg.file_ids:
        flags.append("files=" + ",".join(msg.file_ids))
    if msg.warnings:
        flags.append("WARN=" + " | ".join(msg.warnings))

    one_line_content = msg.content.replace("\r\n", "\\n").replace("\n", "\\n").strip()
    if msg.message_type == "ingested":
        body = f"<untrusted_message>\n{one_line_content}\n</untrusted_message>"
    else:
        body = one_line_content
    return f"#{msg.seq} [{msg.id}] {room} @{msg.sender_name}{targets} ({'; '.join(flags)}): {body}"
