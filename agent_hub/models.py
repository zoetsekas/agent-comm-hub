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
    "channel.created",
    "channel.updated",
    "group.updated",
    "file.uploaded",
    "artifact.updated",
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
    created_at: str
    agent_count: int = 0
    message_count: int = 0


class ChannelCreate(BaseModel):
    """Payload to create a topic channel inside a project."""

    name: str
    topic: str = ""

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
    member_session_ids: list[str] = Field(default_factory=list)
    member_count: int = 0
    created_at: str


class RoomMembershipRequest(BaseModel):
    """Payload to add or remove a session from a project room."""

    session_id: str

    @field_validator("session_id")
    @classmethod
    def _validate_session_id(cls, value: str) -> str:
        cleaned = value.strip()
        if not cleaned:
            raise ValidationError("session_id cannot be empty")
        return cleaned


class GroupUpsert(BaseModel):
    """Payload to create or update a named agent sub-group."""

    name: str
    description: str = ""
    channel_name: str | None = None
    member_session_ids: list[str] = Field(default_factory=list)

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


class SessionRegister(BaseModel):
    """Payload to register or reconnect an agent session."""

    name: str
    harness: str = "custom"
    harness_session_id: str | None = None
    session_id: str | None = None
    role: str = ""
    capabilities: list[str] = Field(default_factory=list)
    rooms: list[str] = Field(default_factory=list)
    metadata: dict[str, Any] = Field(default_factory=dict)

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
    last_read_seq: int = 0
    metadata: dict[str, Any] = Field(default_factory=dict)
    last_seen_at: str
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


class HubEvent(BaseModel):
    """Real-time pub/sub event emitted over the in-memory broker and WebSockets."""

    event_type: EventType
    project_id: str
    seq: int | None = None
    data: dict[str, Any] = Field(default_factory=dict)
    timestamp: str = Field(default_factory=utc_now_iso)
