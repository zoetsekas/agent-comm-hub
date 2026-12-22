"""Pydantic v2 schemas, enums, helpers, and domain exceptions for Agent Communication Hub."""

from __future__ import annotations

import re
import uuid
from datetime import UTC, datetime
from enum import StrEnum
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
    created_at: str


class SessionRegister(BaseModel):
    """Payload to register or reconnect an agent session."""

    name: str
    harness: str = "custom"
    harness_session_id: str | None = None
    session_id: str | None = None
    role: str = ""
    capabilities: list[str] = Field(default_factory=list)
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
        if self.channel_name is None or not self.channel_name.strip():
            self.channel_name = None if self.recipient_session_id else "general"
        else:
            normalized = slugify(self.channel_name)
            if normalized != self.channel_name:
                self.channel_name = normalized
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
