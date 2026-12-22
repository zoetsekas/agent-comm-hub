"""Async SQLite WAL persistence layer for Agent Communication Hub."""

from __future__ import annotations

import asyncio
import base64
import hashlib
import json
import logging
import mimetypes
import secrets
import sqlite3
from datetime import UTC, datetime, timedelta
from pathlib import Path

import aiosqlite

from agent_hub.models import (
    AgencyRole,
    AgentDiscoveryQuery,
    AgentDiscoveryResponse,
    AgentGroup,
    AgentSession,
    Artifact,
    ArtifactUpsert,
    AuditEvent,
    CapabilityCard,
    Channel,
    ChannelCreate,
    ConflictError,
    CostTier,
    DiscoveredAgent,
    FileDownloadResponse,
    GroupUpsert,
    HubError,
    InboxResponse,
    IngestBatchRequest,
    IngestBatchResponse,
    Message,
    MessageAck,
    MessageAckRequest,
    MessageSend,
    NotFoundError,
    PermissionDeniedError,
    Project,
    ProjectCreate,
    ProjectFile,
    ProjectMember,
    ProjectUpdate,
    RoomAgency,
    RoomAgencyAssignment,
    RoutingMode,
    SessionRegister,
    SessionStatus,
    UsageReport,
    User,
    UserToken,
    UserTokenCreated,
    ValidationError,
    default_permissions_for_role,
    format_compact_agent_card,
    format_compact_message,
    generate_id,
    normalize_harness,
    sanitize_filename,
    slugify,
    utc_now_iso,
)

logger = logging.getLogger(__name__)

_SCHEMA_SQL = """
CREATE TABLE IF NOT EXISTS projects (
    id TEXT PRIMARY KEY,
    slug TEXT NOT NULL UNIQUE,
    name TEXT NOT NULL,
    description TEXT NOT NULL DEFAULT '',
    tags_json TEXT NOT NULL DEFAULT '[]',
    github_repo_url TEXT,
    is_open INTEGER NOT NULL DEFAULT 0,
    max_agents INTEGER,
    created_at TEXT NOT NULL
);

CREATE TABLE IF NOT EXISTS channels (
    id TEXT PRIMARY KEY,
    project_id TEXT NOT NULL REFERENCES projects(id) ON DELETE CASCADE,
    name TEXT NOT NULL,
    topic TEXT NOT NULL DEFAULT '',
    e2ee_enabled INTEGER NOT NULL DEFAULT 0,
    created_at TEXT NOT NULL,
    UNIQUE(project_id, name)
);
CREATE INDEX IF NOT EXISTS idx_channels_project_name
    ON channels(project_id, name);

CREATE TABLE IF NOT EXISTS sessions (
    id TEXT PRIMARY KEY,
    project_id TEXT NOT NULL REFERENCES projects(id) ON DELETE CASCADE,
    name TEXT NOT NULL,
    harness TEXT NOT NULL,
    harness_session_id TEXT,
    role TEXT NOT NULL DEFAULT '',
    capabilities_json TEXT NOT NULL DEFAULT '[]',
    status TEXT NOT NULL DEFAULT 'online',
    last_read_seq INTEGER NOT NULL DEFAULT 0,
    single_room_only INTEGER NOT NULL DEFAULT 0,
    metadata_json TEXT NOT NULL DEFAULT '{}',
    profile_json TEXT NOT NULL DEFAULT '{}',
    last_seen_at TEXT NOT NULL,
    created_at TEXT NOT NULL
);
CREATE INDEX IF NOT EXISTS idx_sessions_project
    ON sessions(project_id);
CREATE UNIQUE INDEX IF NOT EXISTS idx_sessions_harness_lookup
    ON sessions(project_id, harness, harness_session_id)
    WHERE harness_session_id IS NOT NULL;

CREATE TABLE IF NOT EXISTS messages (
    seq INTEGER PRIMARY KEY AUTOINCREMENT,
    id TEXT NOT NULL UNIQUE,
    project_id TEXT NOT NULL REFERENCES projects(id) ON DELETE CASCADE,
    channel_name TEXT,
    sender_session_id TEXT REFERENCES sessions(id) ON DELETE SET NULL,
    sender_name TEXT NOT NULL,
    sender_harness TEXT NOT NULL,
    sender_harness_session_id TEXT,
    recipient_session_id TEXT REFERENCES sessions(id) ON DELETE SET NULL,
    recipient_name TEXT,
    message_type TEXT NOT NULL,
    content TEXT NOT NULL,
    reply_to_id TEXT,
    requires_ack INTEGER NOT NULL DEFAULT 0,
    encrypted INTEGER NOT NULL DEFAULT 0,
    encryption_alg TEXT,
    metadata_json TEXT NOT NULL DEFAULT '{}',
    has_explicit_targets INTEGER NOT NULL DEFAULT 0,
    routing_mode TEXT NOT NULL DEFAULT 'room_broadcast',
    target_group_names_json TEXT NOT NULL DEFAULT '[]',
    warnings_json TEXT NOT NULL DEFAULT '[]',
    created_at TEXT NOT NULL
);
CREATE INDEX IF NOT EXISTS idx_messages_project_seq
    ON messages(project_id, seq);
CREATE INDEX IF NOT EXISTS idx_messages_project_channel_seq
    ON messages(project_id, channel_name, seq);
CREATE INDEX IF NOT EXISTS idx_messages_recipient_seq
    ON messages(project_id, recipient_session_id, seq);

CREATE TABLE IF NOT EXISTS channel_members (
    channel_id TEXT NOT NULL REFERENCES channels(id) ON DELETE CASCADE,
    project_id TEXT NOT NULL REFERENCES projects(id) ON DELETE CASCADE,
    session_id TEXT NOT NULL REFERENCES sessions(id) ON DELETE CASCADE,
    joined_at TEXT NOT NULL,
    PRIMARY KEY (channel_id, session_id)
);
CREATE INDEX IF NOT EXISTS idx_channel_members_session
    ON channel_members(project_id, session_id, channel_id);

CREATE TABLE IF NOT EXISTS agent_groups (
    id TEXT PRIMARY KEY,
    project_id TEXT NOT NULL REFERENCES projects(id) ON DELETE CASCADE,
    name TEXT NOT NULL,
    description TEXT NOT NULL DEFAULT '',
    channel_name TEXT,
    created_at TEXT NOT NULL,
    UNIQUE (project_id, name)
);
CREATE INDEX IF NOT EXISTS idx_agent_groups_project_name
    ON agent_groups(project_id, name);

CREATE TABLE IF NOT EXISTS agent_group_members (
    group_id TEXT NOT NULL REFERENCES agent_groups(id) ON DELETE CASCADE,
    session_id TEXT NOT NULL REFERENCES sessions(id) ON DELETE CASCADE,
    PRIMARY KEY (group_id, session_id)
);

CREATE TABLE IF NOT EXISTS files (
    id TEXT PRIMARY KEY,
    project_id TEXT NOT NULL REFERENCES projects(id) ON DELETE CASCADE,
    channel_name TEXT,
    filename TEXT NOT NULL,
    storage_rel_path TEXT NOT NULL,
    mime_type TEXT NOT NULL,
    size_bytes INTEGER NOT NULL,
    sha256 TEXT NOT NULL,
    description TEXT NOT NULL DEFAULT '',
    uploader_session_id TEXT REFERENCES sessions(id) ON DELETE SET NULL,
    uploader_name TEXT NOT NULL DEFAULT 'unknown',
    created_at TEXT NOT NULL
);
CREATE INDEX IF NOT EXISTS idx_files_project_created
    ON files(project_id, created_at);

CREATE TABLE IF NOT EXISTS message_targets (
    message_seq INTEGER NOT NULL REFERENCES messages(seq) ON DELETE CASCADE,
    project_id TEXT NOT NULL REFERENCES projects(id) ON DELETE CASCADE,
    session_id TEXT NOT NULL REFERENCES sessions(id) ON DELETE CASCADE,
    PRIMARY KEY (message_seq, session_id)
);
CREATE INDEX IF NOT EXISTS idx_message_targets_lookup
    ON message_targets(project_id, session_id, message_seq);

CREATE TABLE IF NOT EXISTS message_files (
    message_seq INTEGER NOT NULL REFERENCES messages(seq) ON DELETE CASCADE,
    file_id TEXT NOT NULL REFERENCES files(id) ON DELETE CASCADE,
    ord INTEGER NOT NULL DEFAULT 0,
    PRIMARY KEY (message_seq, file_id)
);

CREATE TABLE IF NOT EXISTS artifacts (
    id TEXT PRIMARY KEY,
    project_id TEXT NOT NULL REFERENCES projects(id) ON DELETE CASCADE,
    key TEXT NOT NULL,
    title TEXT NOT NULL DEFAULT '',
    content TEXT NOT NULL,
    content_type TEXT NOT NULL DEFAULT 'text/markdown',
    version INTEGER NOT NULL DEFAULT 1,
    author_session_id TEXT REFERENCES sessions(id) ON DELETE SET NULL,
    updated_at TEXT NOT NULL,
    UNIQUE(project_id, key)
);
CREATE INDEX IF NOT EXISTS idx_artifacts_project_key
    ON artifacts(project_id, key);

CREATE TABLE IF NOT EXISTS room_agencies (
    project_id TEXT NOT NULL REFERENCES projects(id) ON DELETE CASCADE,
    channel_name TEXT NOT NULL,
    session_id TEXT NOT NULL REFERENCES sessions(id) ON DELETE CASCADE,
    agency_role TEXT NOT NULL DEFAULT 'contributor',
    objective_scope TEXT NOT NULL DEFAULT '',
    assigned_by TEXT NOT NULL DEFAULT 'default',
    assigned_by_name TEXT NOT NULL DEFAULT 'system',
    can_broadcast INTEGER NOT NULL DEFAULT 1,
    can_upload_files INTEGER NOT NULL DEFAULT 1,
    can_manage_groups INTEGER NOT NULL DEFAULT 0,
    can_write_artifacts INTEGER NOT NULL DEFAULT 1,
    updated_at TEXT NOT NULL,
    PRIMARY KEY (project_id, channel_name, session_id)
);
CREATE INDEX IF NOT EXISTS idx_room_agencies_lookup
    ON room_agencies(project_id, channel_name, session_id);

CREATE TABLE IF NOT EXISTS message_acks (
    message_seq INTEGER NOT NULL REFERENCES messages(seq) ON DELETE CASCADE,
    message_id TEXT NOT NULL,
    project_id TEXT NOT NULL REFERENCES projects(id) ON DELETE CASCADE,
    session_id TEXT NOT NULL REFERENCES sessions(id) ON DELETE CASCADE,
    agency_role TEXT NOT NULL DEFAULT 'contributor',
    status TEXT NOT NULL DEFAULT 'ack',
    note TEXT NOT NULL DEFAULT '',
    created_at TEXT NOT NULL,
    PRIMARY KEY (message_id, session_id)
);
CREATE INDEX IF NOT EXISTS idx_message_acks_seq
    ON message_acks(message_seq, created_at);

CREATE TABLE IF NOT EXISTS users (
    id TEXT PRIMARY KEY,
    email TEXT NOT NULL UNIQUE,
    name TEXT NOT NULL DEFAULT '',
    avatar_url TEXT NOT NULL DEFAULT '',
    provider TEXT NOT NULL DEFAULT 'google',
    provider_sub TEXT,
    created_at TEXT NOT NULL
);
CREATE INDEX IF NOT EXISTS idx_users_email
    ON users(email);
CREATE UNIQUE INDEX IF NOT EXISTS idx_users_provider_sub
    ON users(provider, provider_sub)
    WHERE provider_sub IS NOT NULL;

CREATE TABLE IF NOT EXISTS user_tokens (
    id TEXT PRIMARY KEY,
    user_id TEXT NOT NULL REFERENCES users(id) ON DELETE CASCADE,
    name TEXT NOT NULL,
    prefix TEXT NOT NULL,
    token_hash TEXT NOT NULL UNIQUE,
    project_ids_json TEXT,
    last_used_at TEXT,
    expires_at TEXT,
    revoked_at TEXT,
    created_at TEXT NOT NULL
);
CREATE INDEX IF NOT EXISTS idx_user_tokens_user
    ON user_tokens(user_id, created_at);
CREATE INDEX IF NOT EXISTS idx_user_tokens_hash
    ON user_tokens(token_hash);

CREATE TABLE IF NOT EXISTS project_members (
    project_id TEXT NOT NULL REFERENCES projects(id) ON DELETE CASCADE,
    user_id TEXT NOT NULL REFERENCES users(id) ON DELETE CASCADE,
    role TEXT NOT NULL DEFAULT 'member',
    added_at TEXT NOT NULL,
    PRIMARY KEY (project_id, user_id)
);
CREATE INDEX IF NOT EXISTS idx_project_members_user
    ON project_members(user_id, project_id);

CREATE TABLE IF NOT EXISTS audit_events (
    id TEXT PRIMARY KEY,
    project_id TEXT,
    actor_user_id TEXT,
    actor_session_id TEXT,
    action TEXT NOT NULL,
    target TEXT NOT NULL DEFAULT '',
    detail TEXT NOT NULL DEFAULT '',
    created_at TEXT NOT NULL
);
CREATE INDEX IF NOT EXISTS idx_audit_events_project_created
    ON audit_events(project_id, created_at);
"""


_DELIVERY_PREDICATE = """
(m.sender_session_id IS NULL OR m.sender_session_id != ?)
AND (
  (
    m.has_explicit_targets = 1
    AND EXISTS (
      SELECT 1 FROM message_targets mt
      WHERE mt.message_seq = m.seq AND mt.session_id = ?
    )
  )
  OR (
    m.has_explicit_targets = 0
    AND (
      m.channel_name = 'general'
      OR EXISTS (
        SELECT 1
        FROM channels c
        JOIN channel_members cm ON cm.channel_id = c.id
        WHERE c.project_id = m.project_id
          AND c.name = m.channel_name
          AND cm.session_id = ?
      )
    )
  )
)
"""


_COST_TIER_RANK: dict[CostTier, int] = {
    "free-local": 0,
    "low": 1,
    "medium": 2,
    "high": 3,
}

_COST_TIER_BONUS: dict[CostTier, float] = {
    "free-local": 8.0,
    "low": 6.0,
    "medium": 4.0,
    "high": 2.0,
}

_AGENCY_ROLE_BONUS: dict[AgencyRole, float] = {
    "orchestrator": 12.0,
    "gatekeeper": 10.0,
    "contributor": 8.0,
    "advisor": 4.0,
    "observer": 0.0,
}

_TEXT_LIKE_EXTENSIONS = (
    ".py",
    ".json",
    ".csv",
    ".md",
    ".patch",
    ".sql",
    ".js",
    ".ts",
    ".txt",
    ".yaml",
    ".yml",
    ".toml",
    ".xml",
    ".html",
    ".css",
    ".sh",
)


def _is_text_like_attachment(pf: ProjectFile) -> bool:
    mime = pf.mime_type.lower()
    return (
        mime.startswith("text/")
        or "json" in mime
        or "xml" in mime
        or "yaml" in mime
        or pf.filename.lower().endswith(_TEXT_LIKE_EXTENSIONS)
    )


def _is_text_mime(mime_type: str) -> bool:
    lowered = mime_type.split(";", 1)[0].strip().lower()
    if not lowered or lowered == "application/octet-stream":
        return True
    if lowered.startswith("text/"):
        return True
    return any(
        token in lowered
        for token in (
            "json",
            "xml",
            "yaml",
            "csv",
            "javascript",
            "ecmascript",
            "python",
            "sql",
            "toml",
            "markdown",
            "x-sh",
        )
    )


class HubStorage:
    """Async SQLite persistence layer protected by a write lock."""

    def __init__(
        self,
        db_path: str,
        files_dir: str = "data/files",
        max_file_size_bytes: int = 25 * 1024 * 1024,
    ) -> None:
        self.db_path = db_path
        self.files_dir = files_dir
        self.max_file_size_bytes = max_file_size_bytes
        self._conn: aiosqlite.Connection | None = None
        self._write_lock = asyncio.Lock()

    async def _migrate_schema(self, conn: aiosqlite.Connection) -> None:
        """Safely migrate existing V1/V2 SQLite databases to V3 columns and backfill targets."""
        cursor = await conn.execute("PRAGMA table_info(projects)")
        project_rows = await cursor.fetchall()
        await cursor.close()
        project_cols = {str(row["name"]) for row in project_rows}
        if "tags_json" not in project_cols:
            await conn.execute(
                "ALTER TABLE projects ADD COLUMN tags_json TEXT NOT NULL DEFAULT '[]'"
            )
        if "github_repo_url" not in project_cols:
            await conn.execute(
                "ALTER TABLE projects ADD COLUMN github_repo_url TEXT"
            )
        if "is_open" not in project_cols:
            await conn.execute(
                "ALTER TABLE projects ADD COLUMN is_open INTEGER NOT NULL DEFAULT 0"
            )
        if "max_agents" not in project_cols:
            await conn.execute(
                "ALTER TABLE projects ADD COLUMN max_agents INTEGER"
            )

        cursor = await conn.execute("PRAGMA table_info(channels)")
        channel_rows = await cursor.fetchall()
        await cursor.close()
        channel_cols = {str(row["name"]) for row in channel_rows}
        if "e2ee_enabled" not in channel_cols:
            await conn.execute(
                "ALTER TABLE channels ADD COLUMN e2ee_enabled INTEGER NOT NULL DEFAULT 0"
            )

        cursor = await conn.execute("PRAGMA table_info(sessions)")
        session_rows = await cursor.fetchall()
        await cursor.close()
        session_cols = {str(row["name"]) for row in session_rows}
        if "profile_json" not in session_cols:
            await conn.execute(
                "ALTER TABLE sessions ADD COLUMN profile_json TEXT NOT NULL DEFAULT '{}'"
            )
        if "single_room_only" not in session_cols:
            await conn.execute(
                "ALTER TABLE sessions ADD COLUMN single_room_only INTEGER NOT NULL DEFAULT 0"
            )

        cursor = await conn.execute("PRAGMA table_info(messages)")
        rows = await cursor.fetchall()
        await cursor.close()
        existing_cols = {str(row["name"]) for row in rows}

        if "has_explicit_targets" not in existing_cols:
            await conn.execute(
                "ALTER TABLE messages ADD COLUMN has_explicit_targets INTEGER NOT NULL DEFAULT 0"
            )
        if "routing_mode" not in existing_cols:
            await conn.execute(
                "ALTER TABLE messages ADD COLUMN routing_mode TEXT NOT NULL DEFAULT 'room_broadcast'"
            )
        if "target_group_names_json" not in existing_cols:
            await conn.execute(
                "ALTER TABLE messages ADD COLUMN target_group_names_json TEXT NOT NULL DEFAULT '[]'"
            )
        if "warnings_json" not in existing_cols:
            await conn.execute(
                "ALTER TABLE messages ADD COLUMN warnings_json TEXT NOT NULL DEFAULT '[]'"
            )
        if "encrypted" not in existing_cols:
            await conn.execute(
                "ALTER TABLE messages ADD COLUMN encrypted INTEGER NOT NULL DEFAULT 0"
            )
        if "encryption_alg" not in existing_cols:
            await conn.execute(
                "ALTER TABLE messages ADD COLUMN encryption_alg TEXT"
            )

        cursor = await conn.execute("PRAGMA table_info(user_tokens)")
        token_rows = await cursor.fetchall()
        await cursor.close()
        token_cols = {str(row["name"]) for row in token_rows}
        if "project_ids_json" not in token_cols:
            await conn.execute(
                "ALTER TABLE user_tokens ADD COLUMN project_ids_json TEXT"
            )

        await conn.execute(
            """
            UPDATE messages
            SET has_explicit_targets = 1,
                routing_mode = 'direct'
            WHERE recipient_session_id IS NOT NULL
              AND has_explicit_targets = 0
            """
        )
        await conn.execute(
            """
            INSERT OR IGNORE INTO message_targets (message_seq, project_id, session_id)
            SELECT m.seq, m.project_id, m.recipient_session_id
            FROM messages m
            WHERE m.recipient_session_id IS NOT NULL
              AND EXISTS (SELECT 1 FROM sessions s WHERE s.id = m.recipient_session_id)
            """
        )
        await conn.execute(
            """
            INSERT OR IGNORE INTO channel_members (channel_id, project_id, session_id, joined_at)
            SELECT c.id, s.project_id, s.id, s.created_at
            FROM sessions s
            JOIN channels c ON c.project_id = s.project_id AND c.name = 'general'
            """
        )

    async def initialize(self) -> None:
        """Open the SQLite connection, apply WAL pragmas, and ensure schema tables exist."""
        if self._conn is not None:
            return

        if self.db_path != ":memory:":
            Path(self.db_path).parent.mkdir(parents=True, exist_ok=True)

        conn = await aiosqlite.connect(self.db_path)
        conn.row_factory = aiosqlite.Row
        try:
            await conn.execute("PRAGMA journal_mode=WAL;")
            await conn.execute("PRAGMA synchronous=NORMAL;")
            await conn.execute("PRAGMA foreign_keys=ON;")
            await conn.execute("PRAGMA busy_timeout=5000;")
            await conn.execute("PRAGMA temp_store=MEMORY;")
            if self.db_path != ":memory:":
                await conn.execute("PRAGMA mmap_size=268435456;")
            async with self._write_lock:
                await conn.executescript(_SCHEMA_SQL)
                await self._migrate_schema(conn)
                await conn.commit()
        except Exception:
            await conn.close()
            raise

        self._conn = conn
        logger.info("Initialized HubStorage at %s", self.db_path)

    async def close(self) -> None:
        """Close the persistent SQLite connection."""
        if self._conn is not None:
            await self._conn.close()
            self._conn = None
            logger.info("Closed HubStorage at %s", self.db_path)

    def _require_conn(self) -> aiosqlite.Connection:
        if self._conn is None:
            raise HubError("HubStorage has not been initialized")
        return self._conn

    @staticmethod
    def _row_to_project(row: aiosqlite.Row) -> Project:
        keys = set(row.keys())
        tags = json.loads(row["tags_json"]) if "tags_json" in keys and row["tags_json"] else []
        github_repo_url = row["github_repo_url"] if "github_repo_url" in keys else None
        is_open = bool(row["is_open"]) if "is_open" in keys else False
        max_agents = int(row["max_agents"]) if "max_agents" in keys and row["max_agents"] is not None else None
        return Project(
            id=row["id"],
            slug=row["slug"],
            name=row["name"],
            description=row["description"],
            tags=tags,
            github_repo_url=github_repo_url,
            is_open=is_open,
            max_agents=max_agents,
            created_at=row["created_at"],
            agent_count=int(row["agent_count"]),
            message_count=int(row["message_count"]),
        )

    @staticmethod
    def _row_to_channel(
        row: aiosqlite.Row,
        member_session_ids: list[str] | None = None,
    ) -> Channel:
        keys = set(row.keys())
        members = list(member_session_ids) if member_session_ids is not None else []
        return Channel(
            id=row["id"],
            project_id=row["project_id"],
            name=row["name"],
            topic=row["topic"],
            e2ee_enabled=bool(row["e2ee_enabled"]) if "e2ee_enabled" in keys else False,
            member_session_ids=members,
            member_count=len(members),
            created_at=row["created_at"],
        )

    @staticmethod
    def _row_to_file(row: aiosqlite.Row) -> ProjectFile:
        file_id = str(row["id"])
        return ProjectFile(
            id=file_id,
            project_id=row["project_id"],
            channel_name=row["channel_name"],
            filename=row["filename"],
            mime_type=row["mime_type"],
            size_bytes=int(row["size_bytes"]),
            sha256=row["sha256"],
            description=row["description"],
            uploader_session_id=row["uploader_session_id"],
            uploader_name=row["uploader_name"],
            download_url=f"/api/v1/files/{file_id}/content",
            created_at=row["created_at"],
        )

    @staticmethod
    def _row_to_session(row: aiosqlite.Row) -> AgentSession:
        keys = set(row.keys())
        capabilities = json.loads(row["capabilities_json"])
        raw_profile = row["profile_json"] if "profile_json" in keys else "{}"
        if raw_profile and raw_profile != "{}":
            profile = CapabilityCard.model_validate_json(raw_profile)
        else:
            profile = CapabilityCard(domains=capabilities)
        session = AgentSession(
            id=row["id"],
            project_id=row["project_id"],
            name=row["name"],
            harness=row["harness"],
            harness_session_id=row["harness_session_id"],
            role=row["role"],
            capabilities=capabilities,
            status=row["status"],
            single_room_only=bool(row["single_room_only"]) if "single_room_only" in keys else False,
            last_read_seq=int(row["last_read_seq"]),
            metadata=json.loads(row["metadata_json"]),
            profile=profile,
            last_seen_at=row["last_seen_at"],
            created_at=row["created_at"],
        )
        session.compact_card = format_compact_agent_card(session)
        return session

    @staticmethod
    def _row_to_room_agency(row: aiosqlite.Row) -> RoomAgency:
        keys = set(row.keys())
        return RoomAgency(
            project_id=str(row["project_id"]),
            channel_name=str(row["channel_name"]),
            session_id=str(row["session_id"]),
            session_name=str(row["session_name"]) if "session_name" in keys and row["session_name"] else "",
            agency_role=row["agency_role"],
            objective_scope=str(row["objective_scope"]),
            assigned_by=row["assigned_by"],
            assigned_by_name=str(row["assigned_by_name"]),
            can_broadcast=bool(row["can_broadcast"]),
            can_upload_files=bool(row["can_upload_files"]),
            can_manage_groups=bool(row["can_manage_groups"]),
            can_write_artifacts=bool(row["can_write_artifacts"]),
            updated_at=str(row["updated_at"]),
        )

    @staticmethod
    def _row_to_message(
        row: aiosqlite.Row,
        target_session_ids: list[str] | None = None,
        target_names: list[str] | None = None,
        file_ids: list[str] | None = None,
        attachments: list[ProjectFile] | None = None,
        acks: list[MessageAck] | None = None,
    ) -> Message:
        keys = set(row.keys())
        routing_mode: RoutingMode = (
            row["routing_mode"] if "routing_mode" in keys else "room_broadcast"
        )
        target_groups: list[str] = (
            json.loads(row["target_group_names_json"])
            if "target_group_names_json" in keys
            else []
        )
        warnings: list[str] = (
            json.loads(row["warnings_json"])
            if "warnings_json" in keys and row["warnings_json"]
            else []
        )
        return Message(
            seq=int(row["seq"]),
            id=row["id"],
            project_id=row["project_id"],
            channel_name=row["channel_name"],
            sender_session_id=row["sender_session_id"],
            sender_name=row["sender_name"],
            sender_harness=row["sender_harness"],
            sender_harness_session_id=row["sender_harness_session_id"],
            recipient_session_id=row["recipient_session_id"],
            recipient_name=row["recipient_name"],
            routing_mode=routing_mode,
            target_session_ids=list(target_session_ids) if target_session_ids else [],
            target_names=list(target_names) if target_names else [],
            target_group_names=target_groups,
            file_ids=list(file_ids) if file_ids else [],
            attachments=list(attachments) if attachments else [],
            message_type=row["message_type"],
            content=row["content"],
            reply_to_id=row["reply_to_id"],
            requires_ack=bool(row["requires_ack"]),
            encrypted=bool(row["encrypted"]) if "encrypted" in keys else False,
            encryption_alg=row["encryption_alg"] if "encryption_alg" in keys else None,
            acks=list(acks) if acks else [],
            warnings=warnings,
            metadata=json.loads(row["metadata_json"]),
            created_at=row["created_at"],
        )

    @staticmethod
    def _row_to_artifact(row: aiosqlite.Row) -> Artifact:
        return Artifact(
            id=row["id"],
            project_id=row["project_id"],
            key=row["key"],
            title=row["title"],
            content=row["content"],
            content_type=row["content_type"],
            version=int(row["version"]),
            author_session_id=row["author_session_id"],
            updated_at=row["updated_at"],
        )

    async def _resolve_project_row(
        self,
        conn: aiosqlite.Connection,
        project_ref: str,
    ) -> aiosqlite.Row:
        cursor = await conn.execute(
            """
            SELECT p.id, p.slug, p.name, p.description,
                   p.tags_json, p.github_repo_url, p.is_open, p.max_agents, p.created_at,
                   (SELECT COUNT(*) FROM sessions s WHERE s.project_id = p.id) AS agent_count,
                   (SELECT COUNT(*) FROM messages m WHERE m.project_id = p.id) AS message_count
            FROM projects p
            WHERE p.id = ? OR p.slug = ?
            LIMIT 1
            """,
            (project_ref, project_ref),
        )
        row = await cursor.fetchone()
        await cursor.close()
        if row is None:
            raise NotFoundError(f"Project '{project_ref}' not found")
        return row

    async def resolve_project(self, project_ref: str) -> Project:
        """Resolve a project by ID or slug."""
        conn = self._require_conn()
        row = await self._resolve_project_row(conn, project_ref)
        return self._row_to_project(row)

    async def get_project(self, project_ref: str) -> Project:
        """Get a project by ID or slug."""
        return await self.resolve_project(project_ref)

    async def create_project(self, payload: ProjectCreate) -> tuple[Project, Channel]:
        """Persist a new project along with its default ``#general`` channel."""
        conn = self._require_conn()
        now = utc_now_iso()
        project_id = generate_id("prj")
        channel_id = generate_id("chn")
        assert payload.slug is not None
        tags_json = json.dumps(payload.tags)

        async with self._write_lock:
            try:
                await conn.execute(
                    """
                    INSERT INTO projects (
                        id, slug, name, description,
                        tags_json, github_repo_url, is_open, max_agents, created_at
                    )
                    VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)
                    """,
                    (
                        project_id,
                        payload.slug,
                        payload.name,
                        payload.description,
                        tags_json,
                        payload.github_repo_url,
                        1 if payload.is_open else 0,
                        payload.max_agents,
                        now,
                    ),
                )
                await conn.execute(
                    """
                    INSERT INTO channels (id, project_id, name, topic, created_at)
                    VALUES (?, ?, ?, ?, ?)
                    """,
                    (channel_id, project_id, "general", "General project discussion", now),
                )
                await conn.commit()
            except sqlite3.IntegrityError as exc:
                await conn.rollback()
                raise ConflictError(
                    f"Project with slug '{payload.slug}' already exists"
                ) from exc

        project = Project(
            id=project_id,
            slug=payload.slug,
            name=payload.name,
            description=payload.description,
            tags=list(payload.tags),
            github_repo_url=payload.github_repo_url,
            is_open=payload.is_open,
            max_agents=payload.max_agents,
            created_at=now,
            agent_count=0,
            message_count=0,
        )
        general_channel = Channel(
            id=channel_id,
            project_id=project_id,
            name="general",
            topic="General project discussion",
            created_at=now,
        )
        return project, general_channel

    async def update_project(self, project_ref: str, payload: ProjectUpdate) -> Project:
        """Update mutable project metadata (description, tags, github_repo_url, is_open)."""
        conn = self._require_conn()
        async with self._write_lock:
            row = await self._resolve_project_row(conn, project_ref)
            existing = self._row_to_project(row)
            fields_set = payload.model_fields_set

            new_description = (
                payload.description
                if "description" in fields_set and payload.description is not None
                else existing.description
            )
            new_tags = (
                payload.tags
                if "tags" in fields_set and payload.tags is not None
                else existing.tags
            )
            new_github_repo_url = (
                payload.github_repo_url
                if "github_repo_url" in fields_set
                else existing.github_repo_url
            )
            new_is_open = (
                payload.is_open
                if "is_open" in fields_set and payload.is_open is not None
                else existing.is_open
            )
            new_max_agents = (
                payload.max_agents
                if "max_agents" in fields_set
                else existing.max_agents
            )

            await conn.execute(
                """
                UPDATE projects
                SET description = ?,
                    tags_json = ?,
                    github_repo_url = ?,
                    is_open = ?,
                    max_agents = ?
                WHERE id = ?
                """,
                (
                    new_description,
                    json.dumps(new_tags),
                    new_github_repo_url,
                    1 if new_is_open else 0,
                    new_max_agents,
                    existing.id,
                ),
            )
            await conn.commit()
            updated_row = await self._resolve_project_row(conn, existing.id)
            return self._row_to_project(updated_row)

    async def list_projects(self) -> list[Project]:
        """Return all projects ordered by creation time."""
        conn = self._require_conn()
        cursor = await conn.execute(
            """
            SELECT p.id, p.slug, p.name, p.description,
                   p.tags_json, p.github_repo_url, p.is_open, p.max_agents, p.created_at,
                   (SELECT COUNT(*) FROM sessions s WHERE s.project_id = p.id) AS agent_count,
                   (SELECT COUNT(*) FROM messages m WHERE m.project_id = p.id) AS message_count
            FROM projects p
            ORDER BY p.created_at ASC
            """
        )
        rows = await cursor.fetchall()
        await cursor.close()
        return [self._row_to_project(row) for row in rows]

    async def create_channel(self, project_ref: str, payload: ChannelCreate) -> Channel:
        """Create a new channel within the target project."""
        conn = self._require_conn()
        now = utc_now_iso()
        channel_id = generate_id("chn")

        async with self._write_lock:
            project_row = await self._resolve_project_row(conn, project_ref)
            project_id = project_row["id"]
            try:
                await conn.execute(
                    """
                    INSERT INTO channels (id, project_id, name, topic, e2ee_enabled, created_at)
                    VALUES (?, ?, ?, ?, ?, ?)
                    """,
                    (
                        channel_id,
                        project_id,
                        payload.name,
                        payload.topic,
                        1 if payload.e2ee_enabled else 0,
                        now,
                    ),
                )
                await conn.commit()
            except sqlite3.IntegrityError as exc:
                await conn.rollback()
                raise ConflictError(
                    f"Channel '{payload.name}' already exists in project '{project_row['slug']}'"
                ) from exc

        return Channel(
            id=channel_id,
            project_id=project_id,
            name=payload.name,
            topic=payload.topic,
            e2ee_enabled=payload.e2ee_enabled,
            created_at=now,
        )

    async def _hydrate_channels(
        self,
        conn: aiosqlite.Connection,
        rows: list[aiosqlite.Row],
    ) -> list[Channel]:
        if not rows:
            return []
        channel_ids = [str(row["id"]) for row in rows]
        placeholders = ",".join("?" for _ in channel_ids)
        cursor = await conn.execute(
            f"""
            SELECT channel_id, session_id
            FROM channel_members
            WHERE channel_id IN ({placeholders})
            ORDER BY joined_at ASC, session_id ASC
            """,
            tuple(channel_ids),
        )
        member_rows = await cursor.fetchall()
        await cursor.close()

        members_by_channel: dict[str, list[str]] = {cid: [] for cid in channel_ids}
        for mrow in member_rows:
            members_by_channel[str(mrow["channel_id"])].append(str(mrow["session_id"]))

        return [
            self._row_to_channel(row, members_by_channel.get(str(row["id"]), []))
            for row in rows
        ]

    async def list_channels(self, project_ref: str) -> list[Channel]:
        """List channels in a project ordered by name with hydrated room membership."""
        conn = self._require_conn()
        project_row = await self._resolve_project_row(conn, project_ref)
        cursor = await conn.execute(
            """
            SELECT id, project_id, name, topic, e2ee_enabled, created_at
            FROM channels
            WHERE project_id = ?
            ORDER BY name ASC
            """,
            (project_row["id"],),
        )
        rows = await cursor.fetchall()
        await cursor.close()
        return await self._hydrate_channels(conn, list(rows))

    async def _ensure_channel(
        self,
        conn: aiosqlite.Connection,
        project_id: str,
        channel_name: str,
    ) -> Channel | None:
        cursor = await conn.execute(
            """
            SELECT id FROM channels
            WHERE project_id = ? AND name = ?
            LIMIT 1
            """,
            (project_id, channel_name),
        )
        existing = await cursor.fetchone()
        await cursor.close()
        if existing is not None:
            return None

        now = utc_now_iso()
        channel_id = generate_id("chn")
        await conn.execute(
            """
            INSERT INTO channels (id, project_id, name, topic, created_at)
            VALUES (?, ?, ?, ?, ?)
            """,
            (channel_id, project_id, channel_name, "", now),
        )
        return Channel(
            id=channel_id,
            project_id=project_id,
            name=channel_name,
            topic="",
            created_at=now,
        )

    async def _ensure_channel_id(
        self,
        conn: aiosqlite.Connection,
        project_id: str,
        channel_name: str,
    ) -> tuple[str, Channel | None]:
        created_channel = await self._ensure_channel(conn, project_id, channel_name)
        if created_channel is not None:
            return created_channel.id, created_channel
        cursor = await conn.execute(
            "SELECT id FROM channels WHERE project_id = ? AND name = ? LIMIT 1",
            (project_id, channel_name),
        )
        row = await cursor.fetchone()
        await cursor.close()
        assert row is not None
        return str(row["id"]), None

    async def _add_session_to_rooms(
        self,
        conn: aiosqlite.Connection,
        project_id: str,
        session_id: str,
        rooms: list[str],
        single_room_only: bool = False,
    ) -> None:
        if single_room_only:
            target_room = rooms[-1] if rooms else "general"
            ordered_rooms = [target_room]
            await conn.execute(
                "DELETE FROM channel_members WHERE project_id = ? AND session_id = ?",
                (project_id, session_id),
            )
        else:
            ordered_rooms = list(dict.fromkeys(["general", *rooms]))
        now = utc_now_iso()
        for room_name in ordered_rooms:
            channel_id, _ = await self._ensure_channel_id(conn, project_id, room_name)
            await conn.execute(
                """
                INSERT OR IGNORE INTO channel_members (channel_id, project_id, session_id, joined_at)
                VALUES (?, ?, ?, ?)
                """,
                (channel_id, project_id, session_id, now),
            )

    async def join_room(
        self,
        project_ref: str,
        channel_name: str,
        session_id: str,
    ) -> Channel:
        """Add a session to a project room (creating the channel if needed) and return it."""
        conn = self._require_conn()
        normalized_channel = slugify(channel_name)
        now = utc_now_iso()

        async with self._write_lock:
            project_row = await self._resolve_project_row(conn, project_ref)
            project_id = str(project_row["id"])
            project_slug = str(project_row["slug"])

            cursor = await conn.execute(
                "SELECT id, single_room_only FROM sessions WHERE id = ? AND project_id = ? LIMIT 1",
                (session_id, project_id),
            )
            sess_row = await cursor.fetchone()
            await cursor.close()
            if sess_row is None:
                raise NotFoundError(
                    f"Session '{session_id}' not found in project '{project_slug}'"
                )

            channel_id, _ = await self._ensure_channel_id(conn, project_id, normalized_channel)
            if bool(sess_row["single_room_only"]):
                await conn.execute(
                    "DELETE FROM channel_members WHERE project_id = ? AND session_id = ? AND channel_id != ?",
                    (project_id, session_id, channel_id),
                )
            await conn.execute(
                """
                INSERT OR IGNORE INTO channel_members (channel_id, project_id, session_id, joined_at)
                VALUES (?, ?, ?, ?)
                """,
                (channel_id, project_id, session_id, now),
            )
            await conn.commit()

            cursor = await conn.execute(
                "SELECT id, project_id, name, topic, e2ee_enabled, created_at FROM channels WHERE id = ? LIMIT 1",
                (channel_id,),
            )
            channel_row = await cursor.fetchone()
            await cursor.close()
            assert channel_row is not None
            hydrated = await self._hydrate_channels(conn, [channel_row])
            return hydrated[0]

    async def leave_room(
        self,
        project_ref: str,
        channel_name: str,
        session_id: str,
    ) -> Channel:
        """Remove a session from a project room and return the updated channel."""
        conn = self._require_conn()
        normalized_channel = slugify(channel_name)

        async with self._write_lock:
            project_row = await self._resolve_project_row(conn, project_ref)
            project_id = str(project_row["id"])
            project_slug = str(project_row["slug"])

            cursor = await conn.execute(
                """
                SELECT id, project_id, name, topic, e2ee_enabled, created_at
                FROM channels
                WHERE project_id = ? AND name = ?
                LIMIT 1
                """,
                (project_id, normalized_channel),
            )
            channel_row = await cursor.fetchone()
            await cursor.close()
            if channel_row is None:
                raise NotFoundError(
                    f"Channel '{normalized_channel}' not found in project '{project_slug}'"
                )

            cursor = await conn.execute(
                "SELECT id FROM sessions WHERE id = ? AND project_id = ? LIMIT 1",
                (session_id, project_id),
            )
            sess_row = await cursor.fetchone()
            await cursor.close()
            if sess_row is None:
                raise NotFoundError(
                    f"Session '{session_id}' not found in project '{project_slug}'"
                )

            await conn.execute(
                "DELETE FROM channel_members WHERE channel_id = ? AND session_id = ?",
                (channel_row["id"], session_id),
            )
            await conn.commit()
            hydrated = await self._hydrate_channels(conn, [channel_row])
            return hydrated[0]

    async def list_room_members(
        self,
        project_ref: str,
        channel_name: str,
    ) -> list[AgentSession]:
        """List all agent sessions currently joined to a project room."""
        conn = self._require_conn()
        normalized_channel = slugify(channel_name)
        project_row = await self._resolve_project_row(conn, project_ref)
        project_id = str(project_row["id"])
        project_slug = str(project_row["slug"])

        cursor = await conn.execute(
            "SELECT id FROM channels WHERE project_id = ? AND name = ? LIMIT 1",
            (project_id, normalized_channel),
        )
        channel_row = await cursor.fetchone()
        await cursor.close()
        if channel_row is None:
            raise NotFoundError(
                f"Channel '{normalized_channel}' not found in project '{project_slug}'"
            )

        cursor = await conn.execute(
            """
            SELECT s.*
            FROM sessions s
            JOIN channel_members cm ON cm.session_id = s.id
            WHERE cm.channel_id = ?
            ORDER BY cm.joined_at ASC, s.created_at ASC
            """,
            (channel_row["id"],),
        )
        rows = await cursor.fetchall()
        await cursor.close()
        return [self._row_to_session(row) for row in rows]

    async def _get_session_row(
        self,
        conn: aiosqlite.Connection,
        session_id: str,
    ) -> aiosqlite.Row:
        cursor = await conn.execute(
            "SELECT * FROM sessions WHERE id = ? LIMIT 1",
            (session_id,),
        )
        row = await cursor.fetchone()
        await cursor.close()
        if row is None:
            raise NotFoundError(f"Session '{session_id}' not found")
        return row

    async def _get_effective_agency(
        self,
        conn: aiosqlite.Connection,
        project_id: str,
        channel_name: str,
        session_id: str,
        session_name: str = "",
    ) -> RoomAgency:
        """Return stored RoomAgency for (project, channel, session) or default contributor."""
        cursor = await conn.execute(
            """
            SELECT ra.*, s.name AS session_name
            FROM room_agencies ra
            LEFT JOIN sessions s ON s.id = ra.session_id
            WHERE ra.project_id = ? AND ra.channel_name = ? AND ra.session_id = ?
            LIMIT 1
            """,
            (project_id, channel_name, session_id),
        )
        row = await cursor.fetchone()
        await cursor.close()
        if row is not None:
            return self._row_to_room_agency(row)

        defaults = default_permissions_for_role("contributor")
        return RoomAgency(
            project_id=project_id,
            channel_name=channel_name,
            session_id=session_id,
            session_name=session_name,
            agency_role="contributor",
            objective_scope="",
            assigned_by="default",
            assigned_by_name="system",
            updated_at=utc_now_iso(),
            **defaults,
        )

    async def register_session(
        self,
        project_ref: str,
        payload: SessionRegister,
    ) -> AgentSession:
        """Register a new session or reconnect an existing one by session ID or harness key."""
        conn = self._require_conn()
        now = utc_now_iso()
        capabilities_json = json.dumps(payload.capabilities)
        metadata_json = json.dumps(payload.metadata)

        async with self._write_lock:
            project_row = await self._resolve_project_row(conn, project_ref)
            project_id = project_row["id"]
            existing_row: aiosqlite.Row | None = None

            if payload.session_id is not None:
                cursor = await conn.execute(
                    "SELECT * FROM sessions WHERE id = ? AND project_id = ? LIMIT 1",
                    (payload.session_id, project_id),
                )
                existing_row = await cursor.fetchone()
                await cursor.close()

            if existing_row is None and payload.harness_session_id is not None:
                cursor = await conn.execute(
                    """
                    SELECT * FROM sessions
                    WHERE project_id = ? AND harness = ? AND harness_session_id = ?
                    LIMIT 1
                    """,
                    (project_id, payload.harness, payload.harness_session_id),
                )
                existing_row = await cursor.fetchone()
                await cursor.close()

            if existing_row is not None:
                effective_harness_sid = (
                    payload.harness_session_id
                    if payload.harness_session_id is not None
                    else existing_row["harness_session_id"]
                )
                existing_keys = set(existing_row.keys())
                if payload.profile is not None:
                    effective_profile_json = payload.profile.model_dump_json()
                elif "profile_json" in existing_keys and existing_row["profile_json"]:
                    effective_profile_json = str(existing_row["profile_json"])
                else:
                    effective_profile_json = "{}"
                try:
                    await conn.execute(
                        """
                        UPDATE sessions
                        SET name = ?,
                            harness = ?,
                            harness_session_id = ?,
                            role = ?,
                            capabilities_json = ?,
                            status = 'online',
                            metadata_json = ?,
                            profile_json = ?,
                            last_seen_at = ?
                        WHERE id = ?
                        """,
                        (
                            payload.name,
                            payload.harness,
                            effective_harness_sid,
                            payload.role,
                            capabilities_json,
                            metadata_json,
                            effective_profile_json,
                            now,
                            existing_row["id"],
                        ),
                    )
                    await conn.execute(
                        "UPDATE sessions SET single_room_only = ? WHERE id = ?",
                        (1 if payload.single_room_only else 0, existing_row["id"]),
                    )
                    await self._add_session_to_rooms(
                        conn,
                        project_id,
                        str(existing_row["id"]),
                        payload.rooms,
                        single_room_only=payload.single_room_only,
                    )
                    await conn.commit()
                except sqlite3.IntegrityError as exc:
                    await conn.rollback()
                    raise ConflictError(
                        "Session harness_session_id conflicts with an existing session"
                    ) from exc

                updated_row = await self._get_session_row(conn, existing_row["id"])
                return self._row_to_session(updated_row)

            max_agents_val = (
                int(project_row["max_agents"])
                if "max_agents" in set(project_row.keys()) and project_row["max_agents"] is not None
                else None
            )
            if max_agents_val is not None:
                cnt_cur = await conn.execute(
                    "SELECT COUNT(*) AS cnt FROM sessions WHERE project_id = ?",
                    (project_id,),
                )
                cnt_row = await cnt_cur.fetchone()
                await cnt_cur.close()
                if cnt_row is not None and int(cnt_row["cnt"]) >= max_agents_val:
                    raise ConflictError(
                        f"Project '{project_row['slug']}' has reached its max_agents limit ({max_agents_val})"
                    )

            session_id = generate_id("agt")
            initial_profile = (
                payload.profile
                if payload.profile is not None
                else CapabilityCard(domains=payload.capabilities)
            )
            profile_json = initial_profile.model_dump_json()
            try:
                await conn.execute(
                    """
                    INSERT INTO sessions (
                        id, project_id, name, harness, harness_session_id,
                        role, capabilities_json, status, single_room_only, last_read_seq,
                        metadata_json, profile_json, last_seen_at, created_at
                    )
                    VALUES (?, ?, ?, ?, ?, ?, ?, 'online', ?, 0, ?, ?, ?, ?)
                    """,
                    (
                        session_id,
                        project_id,
                        payload.name,
                        payload.harness,
                        payload.harness_session_id,
                        payload.role,
                        capabilities_json,
                        1 if payload.single_room_only else 0,
                        metadata_json,
                        profile_json,
                        now,
                        now,
                    ),
                )
                await self._add_session_to_rooms(
                    conn,
                    project_id,
                    session_id,
                    payload.rooms,
                    single_room_only=payload.single_room_only,
                )
                await conn.commit()
            except sqlite3.IntegrityError as exc:
                await conn.rollback()
                raise ConflictError("Failed to register session due to unique constraint") from exc

            created_row = await self._get_session_row(conn, session_id)
            return self._row_to_session(created_row)

    async def heartbeat_session(
        self,
        session_id: str,
        status: SessionStatus = "online",
    ) -> AgentSession:
        """Update session status and last_seen_at timestamp."""
        conn = self._require_conn()
        now = utc_now_iso()

        async with self._write_lock:
            cursor = await conn.execute(
                """
                UPDATE sessions
                SET status = ?, last_seen_at = ?
                WHERE id = ?
                """,
                (status, now, session_id),
            )
            rowcount = cursor.rowcount
            await cursor.close()
            if rowcount == 0:
                await conn.rollback()
                raise NotFoundError(f"Session '{session_id}' not found")
            await conn.commit()
            updated_row = await self._get_session_row(conn, session_id)
        return self._row_to_session(updated_row)

    async def get_session(self, session_id: str) -> AgentSession:
        """Retrieve a session by ID."""
        conn = self._require_conn()
        row = await self._get_session_row(conn, session_id)
        return self._row_to_session(row)

    async def list_sessions(
        self,
        project_ref: str,
        include_offline: bool = True,
    ) -> list[AgentSession]:
        """List agent sessions belonging to a project."""
        conn = self._require_conn()
        project_row = await self._resolve_project_row(conn, project_ref)
        sql = "SELECT * FROM sessions WHERE project_id = ?"
        params: list[object] = [project_row["id"]]
        if not include_offline:
            sql += " AND status != 'offline'"
        sql += " ORDER BY created_at ASC"

        cursor = await conn.execute(sql, tuple(params))
        rows = await cursor.fetchall()
        await cursor.close()
        return [self._row_to_session(row) for row in rows]

    async def _hydrate_groups(
        self,
        conn: aiosqlite.Connection,
        rows: list[aiosqlite.Row],
    ) -> list[AgentGroup]:
        if not rows:
            return []
        group_ids = [str(row["id"]) for row in rows]
        placeholders = ",".join("?" for _ in group_ids)
        cursor = await conn.execute(
            f"""
            SELECT gm.group_id, gm.session_id, s.name AS session_name
            FROM agent_group_members gm
            JOIN sessions s ON s.id = gm.session_id
            WHERE gm.group_id IN ({placeholders})
            ORDER BY gm.rowid ASC
            """,
            tuple(group_ids),
        )
        member_rows = await cursor.fetchall()
        await cursor.close()

        members_by_group: dict[str, tuple[list[str], list[str]]] = {
            gid: ([], []) for gid in group_ids
        }
        for mrow in member_rows:
            sids, names = members_by_group[str(mrow["group_id"])]
            sids.append(str(mrow["session_id"]))
            names.append(str(mrow["session_name"]))

        groups: list[AgentGroup] = []
        for row in rows:
            gid = str(row["id"])
            sids, names = members_by_group.get(gid, ([], []))
            groups.append(
                AgentGroup(
                    id=gid,
                    project_id=str(row["project_id"]),
                    name=str(row["name"]),
                    description=str(row["description"]),
                    channel_name=row["channel_name"],
                    member_session_ids=sids,
                    member_names=names,
                    created_at=str(row["created_at"]),
                )
            )
        return groups

    async def upsert_group(
        self,
        project_ref: str,
        payload: GroupUpsert,
    ) -> AgentGroup:
        """Create or update a named agent sub-group and its member sessions."""
        conn = self._require_conn()
        now = utc_now_iso()

        async with self._write_lock:
            project_row = await self._resolve_project_row(conn, project_ref)
            project_id = str(project_row["id"])
            project_slug = str(project_row["slug"])

            if payload.actor_session_id is not None:
                cursor = await conn.execute(
                    "SELECT id, name FROM sessions WHERE id = ? AND project_id = ? LIMIT 1",
                    (payload.actor_session_id, project_id),
                )
                actor_row = await cursor.fetchone()
                await cursor.close()
                if actor_row is None:
                    raise NotFoundError(
                        f"Actor session '{payload.actor_session_id}' not found in project '{project_slug}'"
                    )
                actor_agency = await self._get_effective_agency(
                    conn,
                    project_id,
                    payload.channel_name or "general",
                    payload.actor_session_id,
                    str(actor_row["name"]),
                )
                if not actor_agency.can_manage_groups:
                    raise PermissionDeniedError(
                        f"Session '{actor_row['name']}' ({actor_agency.agency_role}) cannot manage groups in #{payload.channel_name or 'general'}"
                    )

            if payload.member_session_ids:
                placeholders = ",".join("?" for _ in payload.member_session_ids)
                cursor = await conn.execute(
                    f"""
                    SELECT id FROM sessions
                    WHERE project_id = ? AND id IN ({placeholders})
                    """,
                    (project_id, *payload.member_session_ids),
                )
                found_rows = await cursor.fetchall()
                await cursor.close()
                found_ids = {str(r["id"]) for r in found_rows}
                for sid in payload.member_session_ids:
                    if sid not in found_ids:
                        raise NotFoundError(
                            f"Member session '{sid}' not found in project '{project_slug}'"
                        )

            cursor = await conn.execute(
                """
                SELECT id FROM agent_groups
                WHERE project_id = ? AND name = ?
                LIMIT 1
                """,
                (project_id, payload.name),
            )
            existing = await cursor.fetchone()
            await cursor.close()

            if existing is not None:
                group_id = str(existing["id"])
                await conn.execute(
                    """
                    UPDATE agent_groups
                    SET description = ?, channel_name = ?
                    WHERE id = ?
                    """,
                    (payload.description, payload.channel_name, group_id),
                )
                await conn.execute(
                    "DELETE FROM agent_group_members WHERE group_id = ?",
                    (group_id,),
                )
            else:
                group_id = generate_id("grp")
                await conn.execute(
                    """
                    INSERT INTO agent_groups (
                        id, project_id, name, description, channel_name, created_at
                    )
                    VALUES (?, ?, ?, ?, ?, ?)
                    """,
                    (
                        group_id,
                        project_id,
                        payload.name,
                        payload.description,
                        payload.channel_name,
                        now,
                    ),
                )

            for sid in payload.member_session_ids:
                await conn.execute(
                    """
                    INSERT INTO agent_group_members (group_id, session_id)
                    VALUES (?, ?)
                    """,
                    (group_id, sid),
                )

            await conn.commit()
            cursor = await conn.execute(
                "SELECT * FROM agent_groups WHERE id = ? LIMIT 1",
                (group_id,),
            )
            group_row = await cursor.fetchone()
            await cursor.close()
            assert group_row is not None
            hydrated = await self._hydrate_groups(conn, [group_row])
            return hydrated[0]

    async def list_groups(
        self,
        project_ref: str,
        channel_name: str | None = None,
    ) -> list[AgentGroup]:
        """List named agent sub-groups in a project, optionally filtered by channel."""
        conn = self._require_conn()
        project_row = await self._resolve_project_row(conn, project_ref)
        sql = "SELECT * FROM agent_groups WHERE project_id = ?"
        params: list[object] = [project_row["id"]]
        if channel_name is not None and channel_name.strip():
            sql += " AND channel_name = ?"
            params.append(slugify(channel_name))
        sql += " ORDER BY name ASC"

        cursor = await conn.execute(sql, tuple(params))
        rows = await cursor.fetchall()
        await cursor.close()
        return await self._hydrate_groups(conn, list(rows))

    async def get_group(self, project_ref: str, group_ref: str) -> AgentGroup:
        """Retrieve a single agent sub-group by ID or slug name."""
        conn = self._require_conn()
        project_row = await self._resolve_project_row(conn, project_ref)
        project_id = str(project_row["id"])
        project_slug = str(project_row["slug"])
        cleaned_ref = group_ref.strip()
        try:
            slug_ref = slugify(cleaned_ref)
        except ValidationError:
            slug_ref = cleaned_ref

        cursor = await conn.execute(
            """
            SELECT * FROM agent_groups
            WHERE project_id = ? AND (id = ? OR name = ? OR name = ?)
            LIMIT 1
            """,
            (project_id, cleaned_ref, cleaned_ref, slug_ref),
        )
        row = await cursor.fetchone()
        await cursor.close()
        if row is None:
            raise NotFoundError(
                f"Group '{group_ref}' not found in project '{project_slug}'"
            )
        hydrated = await self._hydrate_groups(conn, [row])
        return hydrated[0]

    async def upload_file_bytes(
        self,
        project_ref: str,
        filename: str,
        data: bytes,
        mime_type: str | None = None,
        description: str = "",
        channel_name: str | None = None,
        uploader_session_id: str | None = None,
        uploader_name: str | None = None,
    ) -> ProjectFile:
        """Persist uploaded file bytes on disk and record metadata in SQLite."""
        safe_name = sanitize_filename(filename)
        if len(data) > self.max_file_size_bytes:
            raise ValidationError(
                f"File size {len(data)} bytes exceeds limit of {self.max_file_size_bytes} bytes"
            )

        resolved_mime = (
            mime_type.strip()
            if mime_type is not None and mime_type.strip()
            else (mimetypes.guess_type(safe_name)[0] or "application/octet-stream")
        )
        resolved_channel = (
            slugify(channel_name)
            if channel_name is not None and channel_name.strip()
            else None
        )
        cleaned_description = description.strip()
        cleaned_uploader_sid = (
            uploader_session_id.strip() or None
            if uploader_session_id is not None
            else None
        )
        cleaned_uploader_name = (
            uploader_name.strip() or None
            if uploader_name is not None
            else None
        )

        sha256 = hashlib.sha256(data).hexdigest()
        size_bytes = len(data)
        file_id = generate_id("fil")
        now = utc_now_iso()

        conn = self._require_conn()
        async with self._write_lock:
            project_row = await self._resolve_project_row(conn, project_ref)
            project_id = str(project_row["id"])
            project_slug = str(project_row["slug"])

            resolved_uploader_name = cleaned_uploader_name
            if cleaned_uploader_sid is not None:
                cursor = await conn.execute(
                    "SELECT id, name FROM sessions WHERE id = ? AND project_id = ? LIMIT 1",
                    (cleaned_uploader_sid, project_id),
                )
                uploader_row = await cursor.fetchone()
                await cursor.close()
                if uploader_row is None:
                    raise NotFoundError(
                        f"Uploader session '{cleaned_uploader_sid}' not found in project '{project_slug}'"
                    )
                uploader_agency = await self._get_effective_agency(
                    conn,
                    project_id,
                    resolved_channel or "general",
                    cleaned_uploader_sid,
                    str(uploader_row["name"]),
                )
                if not uploader_agency.can_upload_files:
                    raise PermissionDeniedError(
                        f"Session '{uploader_row['name']}' ({uploader_agency.agency_role}) cannot upload files in #{resolved_channel or 'general'}"
                    )
                if resolved_uploader_name is None:
                    resolved_uploader_name = str(uploader_row["name"])

            final_uploader_name = resolved_uploader_name or "unknown"
            rel_path = f"{project_id}/{file_id}_{safe_name}"
            disk_path = Path(self.files_dir) / project_id / f"{file_id}_{safe_name}"
            disk_path.parent.mkdir(parents=True, exist_ok=True)
            disk_path.write_bytes(data)

            try:
                await conn.execute(
                    """
                    INSERT INTO files (
                        id, project_id, channel_name, filename, storage_rel_path,
                        mime_type, size_bytes, sha256, description,
                        uploader_session_id, uploader_name, created_at
                    )
                    VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
                    """,
                    (
                        file_id,
                        project_id,
                        resolved_channel,
                        safe_name,
                        rel_path,
                        resolved_mime,
                        size_bytes,
                        sha256,
                        cleaned_description,
                        cleaned_uploader_sid,
                        final_uploader_name,
                        now,
                    ),
                )
                await conn.commit()
            except Exception:
                await conn.rollback()
                disk_path.unlink(missing_ok=True)
                raise

        return ProjectFile(
            id=file_id,
            project_id=project_id,
            channel_name=resolved_channel,
            filename=safe_name,
            mime_type=resolved_mime,
            size_bytes=size_bytes,
            sha256=sha256,
            description=cleaned_description,
            uploader_session_id=cleaned_uploader_sid,
            uploader_name=final_uploader_name,
            download_url=f"/api/v1/files/{file_id}/content",
            created_at=now,
        )

    async def list_files(
        self,
        project_ref: str,
        channel_name: str | None = None,
    ) -> list[ProjectFile]:
        """List uploaded files in a project, optionally filtered by channel."""
        conn = self._require_conn()
        project_row = await self._resolve_project_row(conn, project_ref)
        sql = "SELECT * FROM files WHERE project_id = ?"
        params: list[object] = [project_row["id"]]
        if channel_name is not None and channel_name.strip():
            sql += " AND channel_name = ?"
            params.append(slugify(channel_name))
        sql += " ORDER BY created_at DESC"

        cursor = await conn.execute(sql, tuple(params))
        rows = await cursor.fetchall()
        await cursor.close()
        return [self._row_to_file(row) for row in rows]

    async def get_file(self, file_id: str) -> tuple[ProjectFile, Path]:
        """Fetch file metadata and its resolved path on disk."""
        conn = self._require_conn()
        cursor = await conn.execute(
            "SELECT * FROM files WHERE id = ? LIMIT 1",
            (file_id.strip(),),
        )
        row = await cursor.fetchone()
        await cursor.close()
        if row is None:
            raise NotFoundError(f"File '{file_id}' not found")
        disk_path = Path(self.files_dir) / str(row["storage_rel_path"])
        return self._row_to_file(row), disk_path

    async def download_file(
        self,
        file_id: str,
        force_base64: bool = False,
        start_line: int | None = None,
        end_line: int | None = None,
    ) -> FileDownloadResponse:
        """Read file bytes and return UTF-8 text (optionally line-sliced) or base64 payload."""
        if start_line is not None and start_line < 1:
            raise ValidationError("start_line must be >= 1")
        if end_line is not None and end_line < 1:
            raise ValidationError("end_line must be >= 1")
        if start_line is not None and end_line is not None and end_line < start_line:
            raise ValidationError("end_line must be >= start_line")

        project_file, disk_path = await self.get_file(file_id)
        if not disk_path.is_file():
            raise NotFoundError(f"File content for '{file_id}' not found on disk")
        data = disk_path.read_bytes()

        if not force_base64 and _is_text_mime(project_file.mime_type) and b"\x00" not in data:
            try:
                text = data.decode("utf-8")
                all_lines = text.splitlines()
                total_lines = len(all_lines)
                if start_line is not None or end_line is not None:
                    eff_start = 1 if start_line is None else start_line
                    eff_end = total_lines if end_line is None else min(end_line, total_lines)
                    sliced_text = "\n".join(all_lines[eff_start - 1 : eff_end])
                    return FileDownloadResponse(
                        file=project_file,
                        encoding="utf-8",
                        content_text=sliced_text,
                        total_lines=total_lines,
                        start_line=eff_start,
                        end_line=eff_end,
                    )
                return FileDownloadResponse(
                    file=project_file,
                    encoding="utf-8",
                    content_text=text,
                    total_lines=total_lines,
                )
            except UnicodeDecodeError:
                pass

        return FileDownloadResponse(
            file=project_file,
            encoding="base64",
            content_base64=base64.b64encode(data).decode("ascii"),
        )

    async def _count_unread(
        self,
        conn: aiosqlite.Connection,
        project_id: str,
        session_id: str,
        last_read_seq: int,
    ) -> int:
        cursor = await conn.execute(
            f"""
            SELECT COUNT(*) AS cnt
            FROM messages m
            WHERE m.project_id = ?
              AND m.seq > ?
              AND {_DELIVERY_PREDICATE}
            """,
            (project_id, last_read_seq, session_id, session_id, session_id),
        )
        row = await cursor.fetchone()
        await cursor.close()
        return int(row["cnt"]) if row is not None else 0

    async def _hydrate_messages(
        self,
        conn: aiosqlite.Connection,
        rows: list[aiosqlite.Row],
    ) -> list[Message]:
        if not rows:
            return []
        seqs = [int(row["seq"]) for row in rows]
        placeholders = ",".join("?" for _ in seqs)

        cursor = await conn.execute(
            f"""
            SELECT mt.message_seq, mt.session_id, s.name AS session_name
            FROM message_targets mt
            LEFT JOIN sessions s ON s.id = mt.session_id
            WHERE mt.message_seq IN ({placeholders})
            ORDER BY mt.rowid ASC
            """,
            tuple(seqs),
        )
        target_rows = await cursor.fetchall()
        await cursor.close()

        targets_by_seq: dict[int, tuple[list[str], list[str]]] = {
            seq: ([], []) for seq in seqs
        }
        for trow in target_rows:
            sids, names = targets_by_seq[int(trow["message_seq"])]
            sids.append(str(trow["session_id"]))
            if trow["session_name"] is not None:
                names.append(str(trow["session_name"]))

        cursor = await conn.execute(
            f"""
            SELECT mf.message_seq, f.*
            FROM message_files mf
            JOIN files f ON f.id = mf.file_id
            WHERE mf.message_seq IN ({placeholders})
            ORDER BY mf.ord ASC
            """,
            tuple(seqs),
        )
        file_rows = await cursor.fetchall()
        await cursor.close()

        files_by_seq: dict[int, tuple[list[str], list[ProjectFile]]] = {
            seq: ([], []) for seq in seqs
        }
        for frow in file_rows:
            fids, attachments = files_by_seq[int(frow["message_seq"])]
            pf = self._row_to_file(frow)
            fids.append(pf.id)
            attachments.append(pf)

        cursor = await conn.execute(
            f"""
            SELECT ma.*, s.name AS session_name
            FROM message_acks ma
            LEFT JOIN sessions s ON s.id = ma.session_id
            WHERE ma.message_seq IN ({placeholders})
            ORDER BY ma.created_at ASC, ma.rowid ASC
            """,
            tuple(seqs),
        )
        ack_rows = await cursor.fetchall()
        await cursor.close()

        acks_by_seq: dict[int, list[MessageAck]] = {seq: [] for seq in seqs}
        for arow in ack_rows:
            acks_by_seq[int(arow["message_seq"])].append(
                MessageAck(
                    message_id=str(arow["message_id"]),
                    session_id=str(arow["session_id"]),
                    session_name=str(arow["session_name"] or arow["session_id"]),
                    agency_role=str(arow["agency_role"]),
                    status=arow["status"],
                    note=str(arow["note"]),
                    created_at=str(arow["created_at"]),
                )
            )

        messages: list[Message] = []
        for row in rows:
            seq = int(row["seq"])
            t_sids, t_names = targets_by_seq.get(seq, ([], []))
            f_ids, f_objs = files_by_seq.get(seq, ([], []))
            messages.append(
                self._row_to_message(
                    row,
                    target_session_ids=t_sids,
                    target_names=t_names,
                    file_ids=f_ids,
                    attachments=f_objs,
                    acks=acks_by_seq.get(seq, []),
                )
            )
        return messages

    async def _insert_single_message(
        self,
        conn: aiosqlite.Connection,
        project_id: str,
        project_slug: str,
        payload: MessageSend,
        resolved_channel: str | None,
    ) -> tuple[Message, Channel | None]:
        sender_row: aiosqlite.Row | None = None
        sender_profile: CapabilityCard | None = None
        if payload.sender_session_id is not None:
            cursor = await conn.execute(
                "SELECT * FROM sessions WHERE id = ? AND project_id = ? LIMIT 1",
                (payload.sender_session_id, project_id),
            )
            sender_row = await cursor.fetchone()
            await cursor.close()
            if sender_row is None:
                raise NotFoundError(
                    f"Sender session '{payload.sender_session_id}' not found in project '{project_slug}'"
                )
            sender_profile = self._row_to_session(sender_row).profile
            if (
                sender_profile.turns_remaining is not None
                and sender_profile.turns_remaining <= 0
            ) or (
                sender_profile.token_budget_remaining is not None
                and sender_profile.token_budget_remaining <= 0
            ):
                raise PermissionDeniedError("Agent session budget exhausted")

        # Resolve ordered unique target sessions from recipient_session_id, target_session_ids, and target_group_names
        explicit_sids: list[str] = []
        if payload.recipient_session_id is not None:
            explicit_sids.append(payload.recipient_session_id)
        for sid in payload.target_session_ids:
            if sid not in explicit_sids:
                explicit_sids.append(sid)

        session_names_by_id: dict[str, str] = {}
        if explicit_sids:
            placeholders = ",".join("?" for _ in explicit_sids)
            cursor = await conn.execute(
                f"""
                SELECT id, name FROM sessions
                WHERE project_id = ? AND id IN ({placeholders})
                """,
                (project_id, *explicit_sids),
            )
            found_rows = await cursor.fetchall()
            await cursor.close()
            for frow in found_rows:
                session_names_by_id[str(frow["id"])] = str(frow["name"])
            for sid in explicit_sids:
                if sid not in session_names_by_id:
                    raise NotFoundError(
                        f"Recipient session '{sid}' not found in project '{project_slug}'"
                    )

        resolved_targets: list[str] = list(explicit_sids)
        seen_targets: set[str] = set(resolved_targets)

        for group_name in payload.target_group_names:
            cursor = await conn.execute(
                """
                SELECT id FROM agent_groups
                WHERE project_id = ? AND name = ?
                LIMIT 1
                """,
                (project_id, group_name),
            )
            group_row = await cursor.fetchone()
            await cursor.close()
            if group_row is None:
                raise NotFoundError(
                    f"Group '{group_name}' not found in project '{project_slug}'"
                )
            cursor = await conn.execute(
                """
                SELECT gm.session_id, s.name AS session_name
                FROM agent_group_members gm
                JOIN sessions s ON s.id = gm.session_id
                WHERE gm.group_id = ?
                ORDER BY gm.rowid ASC
                """,
                (group_row["id"],),
            )
            gm_rows = await cursor.fetchall()
            await cursor.close()
            for gmrow in gm_rows:
                sid = str(gmrow["session_id"])
                session_names_by_id[sid] = str(gmrow["session_name"])
                if sid not in seen_targets:
                    seen_targets.add(sid)
                    resolved_targets.append(sid)

        has_explicit_targets = bool(resolved_targets or payload.target_group_names)
        if not has_explicit_targets:
            routing_mode: RoutingMode = "room_broadcast"
            effective_recipient_id = None
        elif not payload.target_group_names and len(resolved_targets) == 1:
            routing_mode = "direct"
            effective_recipient_id = resolved_targets[0]
        else:
            routing_mode = "fanout"
            effective_recipient_id = payload.recipient_session_id

        recipient_name = (
            session_names_by_id.get(effective_recipient_id)
            if effective_recipient_id is not None
            else None
        )
        target_names = [
            session_names_by_id[sid]
            for sid in resolved_targets
            if sid in session_names_by_id
        ]

        # Validate file attachments belong to the same project
        attachments: list[ProjectFile] = []
        if payload.file_ids:
            placeholders = ",".join("?" for _ in payload.file_ids)
            cursor = await conn.execute(
                f"""
                SELECT * FROM files
                WHERE project_id = ? AND id IN ({placeholders})
                """,
                (project_id, *payload.file_ids),
            )
            file_rows = await cursor.fetchall()
            await cursor.close()
            files_by_id = {str(frow["id"]): self._row_to_file(frow) for frow in file_rows}
            for fid in payload.file_ids:
                if fid not in files_by_id:
                    raise NotFoundError(
                        f"File '{fid}' not found in project '{project_slug}'"
                    )
                attachments.append(files_by_id[fid])

        # Enforce room agency permissions before mutating state
        if sender_row is not None:
            agency_channel = resolved_channel if resolved_channel is not None else "general"
            sender_agency = await self._get_effective_agency(
                conn,
                project_id,
                agency_channel,
                str(sender_row["id"]),
                str(sender_row["name"]),
            )
            if sender_agency.agency_role == "observer":
                raise PermissionDeniedError(
                    f"Session '{sender_row['name']}' is an observer in #{agency_channel} and cannot send messages"
                )
            if routing_mode == "room_broadcast" and not sender_agency.can_broadcast:
                raise PermissionDeniedError(
                    f"Session '{sender_row['name']}' ({sender_agency.agency_role}) cannot broadcast in #{agency_channel}"
                )

        # Estimate payload tokens and check recipient safe_payload_tokens
        est_payload_tokens = (len(payload.content) // 4) + sum(
            att.size_bytes // 4 for att in attachments if _is_text_like_attachment(att)
        )
        warnings: list[str] = []
        recipient_rows: list[aiosqlite.Row] = []
        if has_explicit_targets and resolved_targets:
            placeholders = ",".join("?" for _ in resolved_targets)
            cursor = await conn.execute(
                f"SELECT * FROM sessions WHERE project_id = ? AND id IN ({placeholders})",
                (project_id, *resolved_targets),
            )
            recipient_rows = list(await cursor.fetchall())
            await cursor.close()
        elif not has_explicit_targets:
            target_room = resolved_channel or "general"
            cursor = await conn.execute(
                """
                SELECT s.*
                FROM sessions s
                JOIN channel_members cm ON cm.session_id = s.id
                JOIN channels c ON c.id = cm.channel_id
                WHERE c.project_id = ? AND c.name = ?
                """,
                (project_id, target_room),
            )
            recipient_rows = list(await cursor.fetchall())
            await cursor.close()

        for rrow in recipient_rows:
            if payload.sender_session_id is not None and str(rrow["id"]) == payload.sender_session_id:
                continue
            rsess = self._row_to_session(rrow)
            safe_limit = rsess.profile.safe_payload_tokens or max(
                256, rsess.profile.context_window_tokens // 4
            )
            if est_payload_tokens > safe_limit:
                warnings.append(
                    f"Payload (~{est_payload_tokens} tok) exceeds @{rsess.name} safe_payload_tokens ({safe_limit})"
                )

        created_channel: Channel | None = None
        if resolved_channel is not None:
            channel_id, created_channel = await self._ensure_channel_id(
                conn, project_id, resolved_channel
            )
            if payload.sender_session_id is not None:
                await conn.execute(
                    """
                    INSERT OR IGNORE INTO channel_members (
                        channel_id, project_id, session_id, joined_at
                    )
                    VALUES (?, ?, ?, ?)
                    """,
                    (channel_id, project_id, payload.sender_session_id, utc_now_iso()),
                )

        sender_name = (
            payload.sender_name
            or (str(sender_row["name"]) if sender_row is not None else None)
            or "human-operator"
        )
        sender_harness = (
            payload.sender_harness
            or (str(sender_row["harness"]) if sender_row is not None else None)
            or "human-ui"
        )
        sender_harness_sid = payload.sender_harness_session_id or (
            sender_row["harness_session_id"] if sender_row is not None else None
        )

        msg_id = generate_id("msg")
        created_at = payload.created_at or utc_now_iso()
        metadata_json = json.dumps(payload.metadata)
        target_groups_json = json.dumps(payload.target_group_names)
        warnings_json = json.dumps(warnings)

        cursor = await conn.execute(
            """
            INSERT INTO messages (
                id, project_id, channel_name, sender_session_id,
                sender_name, sender_harness, sender_harness_session_id,
                recipient_session_id, recipient_name, message_type,
                content, reply_to_id, requires_ack, encrypted, encryption_alg,
                metadata_json, has_explicit_targets, routing_mode,
                target_group_names_json, warnings_json, created_at
            )
            VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
            """,
            (
                msg_id,
                project_id,
                resolved_channel,
                payload.sender_session_id,
                sender_name,
                sender_harness,
                sender_harness_sid,
                effective_recipient_id,
                recipient_name,
                payload.message_type,
                payload.content,
                payload.reply_to_id,
                int(payload.requires_ack),
                int(payload.encrypted),
                payload.encryption_alg,
                metadata_json,
                int(has_explicit_targets),
                routing_mode,
                target_groups_json,
                warnings_json,
                created_at,
            ),
        )
        seq = cursor.lastrowid
        await cursor.close()
        assert seq is not None
        seq_int = int(seq)

        for target_sid in resolved_targets:
            await conn.execute(
                """
                INSERT INTO message_targets (message_seq, project_id, session_id)
                VALUES (?, ?, ?)
                """,
                (seq_int, project_id, target_sid),
            )

        for ord_idx, fid in enumerate(payload.file_ids):
            await conn.execute(
                """
                INSERT INTO message_files (message_seq, file_id, ord)
                VALUES (?, ?, ?)
                """,
                (seq_int, fid, ord_idx),
            )

        if sender_row is not None and sender_profile is not None:
            raw_meta_tokens = payload.metadata.get("tokens_used")
            try:
                est_msg_tokens = (
                    int(raw_meta_tokens)
                    if raw_meta_tokens is not None
                    else max(1, len(payload.content) // 4)
                )
            except (TypeError, ValueError):
                est_msg_tokens = max(1, len(payload.content) // 4)
            est_msg_tokens = max(1, est_msg_tokens)

            sender_profile.turns_used += 1
            sender_profile.tokens_used += est_msg_tokens
            if sender_profile.turns_remaining is not None:
                sender_profile.turns_remaining = max(0, sender_profile.turns_remaining - 1)
            if sender_profile.token_budget_remaining is not None:
                sender_profile.token_budget_remaining = max(
                    0, sender_profile.token_budget_remaining - est_msg_tokens
                )
            await conn.execute(
                "UPDATE sessions SET last_seen_at = ?, profile_json = ? WHERE id = ?",
                (utc_now_iso(), sender_profile.model_dump_json(), sender_row["id"]),
            )

        message = Message(
            seq=seq_int,
            id=msg_id,
            project_id=project_id,
            channel_name=resolved_channel,
            sender_session_id=payload.sender_session_id,
            sender_name=sender_name,
            sender_harness=sender_harness,
            sender_harness_session_id=sender_harness_sid,
            recipient_session_id=effective_recipient_id,
            recipient_name=recipient_name,
            routing_mode=routing_mode,
            target_session_ids=resolved_targets,
            target_names=target_names,
            target_group_names=list(payload.target_group_names),
            file_ids=list(payload.file_ids),
            attachments=attachments,
            message_type=payload.message_type,
            content=payload.content,
            reply_to_id=payload.reply_to_id,
            requires_ack=payload.requires_ack,
            encrypted=payload.encrypted,
            encryption_alg=payload.encryption_alg,
            acks=[],
            warnings=warnings,
            metadata=payload.metadata,
            created_at=created_at,
        )
        return message, created_channel

    async def send_message(
        self,
        project_ref: str,
        payload: MessageSend,
    ) -> tuple[Message, int, Channel | None]:
        """Insert a message (auto-creating its channel if needed) and compute sender unread count."""
        conn = self._require_conn()

        async with self._write_lock:
            project_row = await self._resolve_project_row(conn, project_ref)
            project_id = str(project_row["id"])
            project_slug = str(project_row["slug"])
            try:
                message, created_channel = await self._insert_single_message(
                    conn=conn,
                    project_id=project_id,
                    project_slug=project_slug,
                    payload=payload,
                    resolved_channel=payload.channel_name,
                )
                unread_count = 0
                if payload.sender_session_id is not None:
                    sender_row = await self._get_session_row(conn, payload.sender_session_id)
                    unread_count = await self._count_unread(
                        conn=conn,
                        project_id=project_id,
                        session_id=str(sender_row["id"]),
                        last_read_seq=int(sender_row["last_read_seq"]),
                    )
                await conn.commit()
            except Exception:
                await conn.rollback()
                raise

        return message, unread_count, created_channel

    async def _find_or_create_ingest_session(
        self,
        conn: aiosqlite.Connection,
        project_id: str,
        msg: MessageSend,
    ) -> tuple[str, AgentSession | None]:
        """Find or create a session for an ingested message without a sender_session_id."""
        harness = normalize_harness(msg.sender_harness or "ingested")
        name = (msg.sender_name or "").strip() or f"{harness}-agent"
        harness_sid = msg.sender_harness_session_id

        existing_row: aiosqlite.Row | None = None
        if harness_sid is not None:
            cursor = await conn.execute(
                """
                SELECT * FROM sessions
                WHERE project_id = ? AND harness = ? AND harness_session_id = ?
                LIMIT 1
                """,
                (project_id, harness, harness_sid),
            )
            existing_row = await cursor.fetchone()
            await cursor.close()
        else:
            cursor = await conn.execute(
                """
                SELECT * FROM sessions
                WHERE project_id = ? AND name = ? AND harness = ?
                ORDER BY created_at ASC
                LIMIT 1
                """,
                (project_id, name, harness),
            )
            existing_row = await cursor.fetchone()
            await cursor.close()

        if existing_row is not None:
            return str(existing_row["id"]), None

        now = utc_now_iso()
        session_id = generate_id("agt")
        default_profile_json = CapabilityCard().model_dump_json()
        await conn.execute(
            """
            INSERT INTO sessions (
                id, project_id, name, harness, harness_session_id,
                role, capabilities_json, status, last_read_seq,
                metadata_json, profile_json, last_seen_at, created_at
            )
            VALUES (?, ?, ?, ?, ?, '', '[]', 'online', 0, '{}', ?, ?, ?)
            """,
            (session_id, project_id, name, harness, harness_sid, default_profile_json, now, now),
        )
        await self._add_session_to_rooms(conn, project_id, session_id, [])
        created_row = await self._get_session_row(conn, session_id)
        return session_id, self._row_to_session(created_row)

    async def ingest_messages(
        self,
        project_ref: str,
        batch: IngestBatchRequest,
    ) -> tuple[IngestBatchResponse, list[Channel]]:
        """Batch-insert messages with optional automatic session registration."""
        conn = self._require_conn()
        created_sessions: list[AgentSession] = []
        created_channels: list[Channel] = []
        inserted_messages: list[Message] = []

        async with self._write_lock:
            project_row = await self._resolve_project_row(conn, project_ref)
            project_id = str(project_row["id"])
            project_slug = str(project_row["slug"])
            try:
                for raw_msg in batch.messages:
                    msg = raw_msg
                    if batch.auto_register_sessions and msg.sender_session_id is None:
                        session_id, new_session = await self._find_or_create_ingest_session(
                            conn=conn,
                            project_id=project_id,
                            msg=msg,
                        )
                        msg = msg.model_copy(update={"sender_session_id": session_id})
                        if new_session is not None:
                            created_sessions.append(new_session)

                    if raw_msg.has_explicit_channel and msg.channel_name:
                        resolved_channel = msg.channel_name
                    elif msg.recipient_session_id is not None or (
                        msg.target_session_ids and not msg.target_group_names
                    ):
                        resolved_channel = None
                    else:
                        resolved_channel = batch.default_channel

                    message, new_channel = await self._insert_single_message(
                        conn=conn,
                        project_id=project_id,
                        project_slug=project_slug,
                        payload=msg,
                        resolved_channel=resolved_channel,
                    )
                    inserted_messages.append(message)
                    if new_channel is not None:
                        created_channels.append(new_channel)

                await conn.commit()
            except Exception:
                await conn.rollback()
                raise

        response = IngestBatchResponse(
            ingested_count=len(inserted_messages),
            created_sessions=created_sessions,
            messages=inserted_messages,
        )
        return response, created_channels

    async def list_messages(
        self,
        project_ref: str,
        channel_name: str | None = None,
        session_id: str | None = None,
        since_seq: int = 0,
        limit: int = 100,
    ) -> list[Message]:
        """Query project messages by channel, participating session, or full project stream."""
        conn = self._require_conn()
        project_row = await self._resolve_project_row(conn, project_ref)
        clamped_limit = max(1, min(limit, 1000))

        conditions = ["m.project_id = ?", "m.seq > ?"]
        params: list[object] = [project_row["id"], since_seq]

        if channel_name is not None and channel_name.strip():
            conditions.append("m.channel_name = ?")
            params.append(slugify(channel_name))

        if session_id is not None and session_id.strip():
            cleaned_sid = session_id.strip()
            conditions.append(
                "(m.sender_session_id = ? OR m.recipient_session_id = ? "
                "OR EXISTS (SELECT 1 FROM message_targets mt "
                "WHERE mt.message_seq = m.seq AND mt.session_id = ?))"
            )
            params.extend([cleaned_sid, cleaned_sid, cleaned_sid])

        sql = (
            "SELECT m.* FROM messages m WHERE "
            + " AND ".join(conditions)
            + " ORDER BY m.seq ASC LIMIT ?"
        )
        params.append(clamped_limit)

        cursor = await conn.execute(sql, tuple(params))
        rows = await cursor.fetchall()
        await cursor.close()
        return await self._hydrate_messages(conn, list(rows))

    async def fetch_inbox(
        self,
        session_id: str,
        since_seq: int | None = None,
        mark_read: bool = True,
        limit: int = 50,
    ) -> InboxResponse:
        """Fetch unread/new messages visible to a session and optionally advance last_read_seq."""
        conn = self._require_conn()
        clamped_limit = max(1, min(limit, 500))

        async with self._write_lock:
            session_row = await self._get_session_row(conn, session_id)
            project_id = str(session_row["project_id"])
            current_last_read = int(session_row["last_read_seq"])
            effective_since = current_last_read if since_seq is None else since_seq

            cursor = await conn.execute(
                f"""
                SELECT m.* FROM messages m
                WHERE m.project_id = ?
                  AND m.seq > ?
                  AND {_DELIVERY_PREDICATE}
                ORDER BY m.seq ASC
                LIMIT ?
                """,
                (
                    project_id,
                    effective_since,
                    session_id,
                    session_id,
                    session_id,
                    clamped_limit,
                ),
            )
            rows = await cursor.fetchall()
            await cursor.close()
            messages = await self._hydrate_messages(conn, list(rows))

            if mark_read and messages:
                new_last_read = max(current_last_read, messages[-1].seq)
                await conn.execute(
                    """
                    UPDATE sessions
                    SET last_read_seq = ?, last_seen_at = ?
                    WHERE id = ?
                    """,
                    (new_last_read, utc_now_iso(), session_id),
                )
                await conn.commit()
                current_last_read = new_last_read

            unread_count = await self._count_unread(
                conn=conn,
                project_id=project_id,
                session_id=session_id,
                last_read_seq=current_last_read,
            )

        compact_text = "\n".join(format_compact_message(m) for m in messages)
        return InboxResponse(
            session_id=session_id,
            project_id=project_id,
            last_read_seq=current_last_read,
            unread_count=unread_count,
            messages=messages,
            compact_text=compact_text,
        )

    async def upsert_artifact(
        self,
        project_ref: str,
        payload: ArtifactUpsert,
    ) -> Artifact:
        """Create or update a shared project artifact, incrementing version on updates."""
        conn = self._require_conn()
        now = utc_now_iso()

        async with self._write_lock:
            project_row = await self._resolve_project_row(conn, project_ref)
            project_id = str(project_row["id"])
            project_slug = str(project_row["slug"])

            if payload.author_session_id is not None:
                cursor = await conn.execute(
                    "SELECT id, name FROM sessions WHERE id = ? AND project_id = ? LIMIT 1",
                    (payload.author_session_id, project_id),
                )
                author_row = await cursor.fetchone()
                await cursor.close()
                if author_row is None:
                    raise NotFoundError(
                        f"Author session '{payload.author_session_id}' not found in project '{project_slug}'"
                    )
                author_agency = await self._get_effective_agency(
                    conn,
                    project_id,
                    "general",
                    payload.author_session_id,
                    str(author_row["name"]),
                )
                if not author_agency.can_write_artifacts:
                    raise PermissionDeniedError(
                        f"Session '{author_row['name']}' ({author_agency.agency_role}) cannot write artifacts"
                    )

            cursor = await conn.execute(
                "SELECT * FROM artifacts WHERE project_id = ? AND key = ? LIMIT 1",
                (project_id, payload.key),
            )
            existing_row = await cursor.fetchone()
            await cursor.close()

            if existing_row is not None:
                next_version = int(existing_row["version"]) + 1
                title = payload.title or str(existing_row["title"])
                await conn.execute(
                    """
                    UPDATE artifacts
                    SET title = ?,
                        content = ?,
                        content_type = ?,
                        version = ?,
                        author_session_id = ?,
                        updated_at = ?
                    WHERE id = ?
                    """,
                    (
                        title,
                        payload.content,
                        payload.content_type,
                        next_version,
                        payload.author_session_id,
                        now,
                        existing_row["id"],
                    ),
                )
                artifact_id = str(existing_row["id"])
            else:
                artifact_id = generate_id("art")
                next_version = 1
                title = payload.title or payload.key
                await conn.execute(
                    """
                    INSERT INTO artifacts (
                        id, project_id, key, title, content, content_type,
                        version, author_session_id, updated_at
                    )
                    VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)
                    """,
                    (
                        artifact_id,
                        project_id,
                        payload.key,
                        title,
                        payload.content,
                        payload.content_type,
                        next_version,
                        payload.author_session_id,
                        now,
                    ),
                )

            await conn.commit()

        return Artifact(
            id=artifact_id,
            project_id=project_id,
            key=payload.key,
            title=title,
            content=payload.content,
            content_type=payload.content_type,
            version=next_version,
            author_session_id=payload.author_session_id,
            updated_at=now,
        )

    async def get_artifact(self, project_ref: str, key: str) -> Artifact:
        """Fetch a single shared artifact by key."""
        conn = self._require_conn()
        project_row = await self._resolve_project_row(conn, project_ref)
        cursor = await conn.execute(
            "SELECT * FROM artifacts WHERE project_id = ? AND key = ? LIMIT 1",
            (project_row["id"], key.strip()),
        )
        row = await cursor.fetchone()
        await cursor.close()
        if row is None:
            raise NotFoundError(
                f"Artifact '{key}' not found in project '{project_row['slug']}'"
            )
        return self._row_to_artifact(row)

    async def list_artifacts(self, project_ref: str) -> list[Artifact]:
        """List all shared artifacts in a project."""
        conn = self._require_conn()
        project_row = await self._resolve_project_row(conn, project_ref)
        cursor = await conn.execute(
            """
            SELECT * FROM artifacts
            WHERE project_id = ?
            ORDER BY updated_at DESC, key ASC
            """,
            (project_row["id"],),
        )
        rows = await cursor.fetchall()
        await cursor.close()
        return [self._row_to_artifact(row) for row in rows]

    async def assign_room_agency(
        self,
        project_ref: str,
        channel_name: str,
        payload: RoomAgencyAssignment,
    ) -> RoomAgency:
        """Assign an agent session's room agency role and governance permissions."""
        conn = self._require_conn()
        normalized_channel = slugify(channel_name)
        now = utc_now_iso()
        defaults = default_permissions_for_role(payload.agency_role)
        can_broadcast = (
            payload.can_broadcast
            if payload.can_broadcast is not None
            else defaults["can_broadcast"]
        )
        can_upload_files = (
            payload.can_upload_files
            if payload.can_upload_files is not None
            else defaults["can_upload_files"]
        )
        can_manage_groups = (
            payload.can_manage_groups
            if payload.can_manage_groups is not None
            else defaults["can_manage_groups"]
        )
        can_write_artifacts = (
            payload.can_write_artifacts
            if payload.can_write_artifacts is not None
            else defaults["can_write_artifacts"]
        )

        async with self._write_lock:
            project_row = await self._resolve_project_row(conn, project_ref)
            project_id = str(project_row["id"])
            project_slug = str(project_row["slug"])

            cursor = await conn.execute(
                "SELECT id, name FROM sessions WHERE id = ? AND project_id = ? LIMIT 1",
                (payload.session_id, project_id),
            )
            sess_row = await cursor.fetchone()
            await cursor.close()
            if sess_row is None:
                raise NotFoundError(
                    f"Session '{payload.session_id}' not found in project '{project_slug}'"
                )
            session_name = str(sess_row["name"])

            channel_id, _ = await self._ensure_channel_id(
                conn, project_id, normalized_channel
            )
            await conn.execute(
                """
                INSERT OR IGNORE INTO channel_members (
                    channel_id, project_id, session_id, joined_at
                )
                VALUES (?, ?, ?, ?)
                """,
                (channel_id, project_id, payload.session_id, now),
            )

            await conn.execute(
                """
                INSERT INTO room_agencies (
                    project_id, channel_name, session_id, agency_role,
                    objective_scope, assigned_by, assigned_by_name,
                    can_broadcast, can_upload_files, can_manage_groups,
                    can_write_artifacts, updated_at
                )
                VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
                ON CONFLICT(project_id, channel_name, session_id) DO UPDATE SET
                    agency_role = excluded.agency_role,
                    objective_scope = excluded.objective_scope,
                    assigned_by = excluded.assigned_by,
                    assigned_by_name = excluded.assigned_by_name,
                    can_broadcast = excluded.can_broadcast,
                    can_upload_files = excluded.can_upload_files,
                    can_manage_groups = excluded.can_manage_groups,
                    can_write_artifacts = excluded.can_write_artifacts,
                    updated_at = excluded.updated_at
                """,
                (
                    project_id,
                    normalized_channel,
                    payload.session_id,
                    payload.agency_role,
                    payload.objective_scope,
                    payload.assigned_by,
                    payload.assigned_by_name,
                    int(can_broadcast),
                    int(can_upload_files),
                    int(can_manage_groups),
                    int(can_write_artifacts),
                    now,
                ),
            )
            await conn.commit()

        return RoomAgency(
            project_id=project_id,
            channel_name=normalized_channel,
            session_id=payload.session_id,
            session_name=session_name,
            agency_role=payload.agency_role,
            objective_scope=payload.objective_scope,
            assigned_by=payload.assigned_by,
            assigned_by_name=payload.assigned_by_name,
            can_broadcast=can_broadcast,
            can_upload_files=can_upload_files,
            can_manage_groups=can_manage_groups,
            can_write_artifacts=can_write_artifacts,
            updated_at=now,
        )

    async def list_room_agencies(
        self,
        project_ref: str,
        channel_name: str | None = None,
    ) -> list[RoomAgency]:
        """List stored room agency assignments in a project, optionally filtered by channel."""
        conn = self._require_conn()
        project_row = await self._resolve_project_row(conn, project_ref)
        sql = """
            SELECT ra.*, s.name AS session_name
            FROM room_agencies ra
            JOIN sessions s ON s.id = ra.session_id
            WHERE ra.project_id = ?
        """
        params: list[object] = [project_row["id"]]
        if channel_name is not None and channel_name.strip():
            sql += " AND ra.channel_name = ?"
            params.append(slugify(channel_name))
        sql += " ORDER BY ra.channel_name ASC, s.name ASC"

        cursor = await conn.execute(sql, tuple(params))
        rows = await cursor.fetchall()
        await cursor.close()
        return [self._row_to_room_agency(row) for row in rows]

    async def report_session_usage(
        self,
        session_id: str,
        payload: UsageReport,
    ) -> AgentSession:
        """Apply token/turn usage deltas or reset/top-up an agent session's budget."""
        conn = self._require_conn()
        now = utc_now_iso()

        async with self._write_lock:
            row = await self._get_session_row(conn, session_id)
            session = self._row_to_session(row)
            profile = session.profile.model_copy(deep=True)

            old_token_total = profile.token_budget_total
            old_max_turns = profile.max_turns

            if payload.token_budget_total is not None:
                profile.token_budget_total = payload.token_budget_total
            if payload.max_turns is not None:
                profile.max_turns = payload.max_turns

            if payload.reset_budget:
                profile.token_budget_remaining = profile.token_budget_total
                profile.turns_remaining = profile.max_turns
            else:
                if payload.token_budget_total is not None:
                    if profile.token_budget_remaining is None:
                        profile.token_budget_remaining = max(
                            0, payload.token_budget_total - profile.tokens_used
                        )
                    elif old_token_total is not None:
                        diff = payload.token_budget_total - old_token_total
                        profile.token_budget_remaining = max(
                            0, profile.token_budget_remaining + diff
                        )
                if payload.max_turns is not None:
                    if profile.turns_remaining is None:
                        profile.turns_remaining = max(
                            0, payload.max_turns - profile.turns_used
                        )
                    elif old_max_turns is not None:
                        diff_turns = payload.max_turns - old_max_turns
                        profile.turns_remaining = max(
                            0, profile.turns_remaining + diff_turns
                        )

            profile.tokens_used += payload.tokens_delta
            profile.turns_used += payload.turns_delta
            if profile.token_budget_remaining is not None:
                profile.token_budget_remaining = max(
                    0, profile.token_budget_remaining - payload.tokens_delta
                )
            if profile.turns_remaining is not None:
                profile.turns_remaining = max(
                    0, profile.turns_remaining - payload.turns_delta
                )

            await conn.execute(
                "UPDATE sessions SET profile_json = ?, last_seen_at = ? WHERE id = ?",
                (profile.model_dump_json(), now, session_id),
            )
            await conn.commit()
            updated_row = await self._get_session_row(conn, session_id)
            return self._row_to_session(updated_row)

    async def discover_agents(
        self,
        project_ref: str,
        query: AgentDiscoveryQuery,
    ) -> AgentDiscoveryResponse:
        """Filter and rank peer agent sessions by capability card, budget, and room agency."""
        conn = self._require_conn()
        project_row = await self._resolve_project_row(conn, project_ref)
        project_id = str(project_row["id"])

        if query.channel_name is not None:
            cursor = await conn.execute(
                """
                SELECT s.*
                FROM sessions s
                JOIN channel_members cm ON cm.session_id = s.id
                JOIN channels c ON c.id = cm.channel_id
                WHERE c.project_id = ? AND c.name = ?
                ORDER BY s.created_at ASC
                """,
                (project_id, query.channel_name),
            )
        else:
            cursor = await conn.execute(
                "SELECT * FROM sessions WHERE project_id = ? ORDER BY created_at ASC",
                (project_id,),
            )
        session_rows = list(await cursor.fetchall())
        await cursor.close()

        effective_channel = query.channel_name or "general"
        cursor = await conn.execute(
            """
            SELECT ra.*, s.name AS session_name
            FROM room_agencies ra
            JOIN sessions s ON s.id = ra.session_id
            WHERE ra.project_id = ? AND ra.channel_name = ?
            """,
            (project_id, effective_channel),
        )
        agency_rows = await cursor.fetchall()
        await cursor.close()
        agencies_by_sid = {
            str(arow["session_id"]): self._row_to_room_agency(arow) for arow in agency_rows
        }

        total_candidates = len(session_rows)
        matches: list[DiscoveredAgent] = []

        for srow in session_rows:
            session = self._row_to_session(srow)
            profile = session.profile
            agency = agencies_by_sid.get(session.id)
            if agency is None:
                defaults = default_permissions_for_role("contributor")
                agency = RoomAgency(
                    project_id=project_id,
                    channel_name=effective_channel,
                    session_id=session.id,
                    session_name=session.name,
                    agency_role="contributor",
                    objective_scope="",
                    assigned_by="default",
                    assigned_by_name="system",
                    updated_at=session.last_seen_at,
                    **defaults,
                )

            # Hard filters
            if query.exclude_offline and session.status == "offline":
                continue

            has_turns_left = (
                profile.turns_remaining is None or profile.turns_remaining > 0
            )
            has_tokens_left = (
                profile.token_budget_remaining is None
                or profile.token_budget_remaining > 0
            )
            if query.require_available_budget and not (has_turns_left and has_tokens_left):
                continue

            if query.required_modalities and not set(query.required_modalities).issubset(
                set(profile.modalities)
            ):
                continue

            if query.required_mcps and not set(query.required_mcps).issubset(
                set(profile.external_mcps)
            ):
                continue

            if profile.context_window_tokens < query.min_context_window:
                continue

            if (
                query.max_cost_tier is not None
                and _COST_TIER_RANK[profile.cost_tier] > _COST_TIER_RANK[query.max_cost_tier]
            ):
                continue

            if query.locality is not None and profile.locality != query.locality:
                continue

            if query.agency_roles and agency.agency_role not in query.agency_roles:
                continue

            agent_domains = set(profile.domains) | {
                c.strip().lower() for c in session.capabilities if c.strip()
            }
            if (
                query.require_all_domains
                and query.preferred_domains
                and not set(query.preferred_domains).issubset(agent_domains)
            ):
                continue

            # Scoring
            score = 0.0
            reasons: list[str] = []

            matched_domains = [d for d in query.preferred_domains if d in agent_domains]
            if matched_domains:
                score += 25.0 * len(matched_domains)
                reasons.append(f"domains:{','.join(matched_domains)}")

            if query.required_modalities:
                score += 10.0
                reasons.append(f"modalities:{','.join(query.required_modalities)}")

            if query.required_mcps:
                score += 10.0
                reasons.append(f"mcps:{','.join(query.required_mcps)}")

            if session.status in ("online", "listening"):
                score += 10.0
                reasons.append(f"status:{session.status}")
            elif session.status == "busy":
                score += 3.0
                reasons.append("status:busy")

            if profile.max_turns is None and profile.token_budget_total is None:
                score += 8.0
                reasons.append("budget:unlimited")
            elif has_turns_left and has_tokens_left:
                ratios: list[float] = []
                if profile.max_turns is not None and profile.max_turns > 0 and profile.turns_remaining is not None:
                    ratios.append(profile.turns_remaining / profile.max_turns)
                if (
                    profile.token_budget_total is not None
                    and profile.token_budget_total > 0
                    and profile.token_budget_remaining is not None
                ):
                    ratios.append(profile.token_budget_remaining / profile.token_budget_total)
                budget_ratio = min(ratios) if ratios else 1.0
                score += round(10.0 * budget_ratio, 2)
                reasons.append("budget:available")

            score += _AGENCY_ROLE_BONUS[agency.agency_role]
            reasons.append(f"agency:{agency.agency_role}")

            score += _COST_TIER_BONUS[profile.cost_tier]
            reasons.append(f"cost:{profile.cost_tier}")

            session.compact_card = format_compact_agent_card(session, agency)
            compact_line = f"{session.compact_card} score={score:.1f}"
            matches.append(
                DiscoveredAgent(
                    session=session,
                    room_agency=agency,
                    match_score=round(score, 2),
                    match_reasons=reasons,
                    compact_line=compact_line,
                )
            )

        matches.sort(
            key=lambda item: (
                -item.match_score,
                _COST_TIER_RANK[item.session.profile.cost_tier],
                -item.session.profile.context_window_tokens,
                item.session.name,
            )
        )
        compact_roster = "\n".join(item.compact_line for item in matches)
        return AgentDiscoveryResponse(
            project_id=project_id,
            channel_name=query.channel_name,
            total_candidates=total_candidates,
            matches=matches,
            compact_roster=compact_roster,
        )

    async def ack_message(
        self,
        project_ref: str,
        message_id: str,
        payload: MessageAckRequest,
    ) -> MessageAck:
        """Record or update a micro-receipt acknowledgment on a message."""
        conn = self._require_conn()
        now = utc_now_iso()

        async with self._write_lock:
            project_row = await self._resolve_project_row(conn, project_ref)
            project_id = str(project_row["id"])
            project_slug = str(project_row["slug"])

            cursor = await conn.execute(
                """
                SELECT seq, channel_name
                FROM messages
                WHERE project_id = ? AND id = ?
                LIMIT 1
                """,
                (project_id, message_id.strip()),
            )
            msg_row = await cursor.fetchone()
            await cursor.close()
            if msg_row is None:
                raise NotFoundError(
                    f"Message '{message_id}' not found in project '{project_slug}'"
                )
            message_seq = int(msg_row["seq"])
            channel_name = str(msg_row["channel_name"] or "general")

            cursor = await conn.execute(
                "SELECT id, name FROM sessions WHERE id = ? AND project_id = ? LIMIT 1",
                (payload.session_id, project_id),
            )
            sess_row = await cursor.fetchone()
            await cursor.close()
            if sess_row is None:
                raise NotFoundError(
                    f"Session '{payload.session_id}' not found in project '{project_slug}'"
                )
            session_name = str(sess_row["name"])

            agency = await self._get_effective_agency(
                conn, project_id, channel_name, payload.session_id, session_name
            )

            await conn.execute(
                """
                INSERT INTO message_acks (
                    message_seq, message_id, project_id, session_id,
                    agency_role, status, note, created_at
                )
                VALUES (?, ?, ?, ?, ?, ?, ?, ?)
                ON CONFLICT(message_id, session_id) DO UPDATE SET
                    agency_role = excluded.agency_role,
                    status = excluded.status,
                    note = excluded.note,
                    created_at = excluded.created_at
                """,
                (
                    message_seq,
                    message_id.strip(),
                    project_id,
                    payload.session_id,
                    agency.agency_role,
                    payload.status,
                    payload.note,
                    now,
                ),
            )
            await conn.commit()

        return MessageAck(
            message_id=message_id.strip(),
            session_id=payload.session_id,
            session_name=session_name,
            agency_role=agency.agency_role,
            status=payload.status,
            note=payload.note,
            created_at=now,
        )

    @staticmethod
    def _row_to_user(row: aiosqlite.Row) -> User:
        return User(
            id=str(row["id"]),
            email=str(row["email"]),
            name=str(row["name"]),
            avatar_url=str(row["avatar_url"]),
            provider=str(row["provider"]),
            created_at=str(row["created_at"]),
        )

    @staticmethod
    def _row_to_user_token(row: aiosqlite.Row) -> UserToken:
        keys = set(row.keys())
        raw_project_ids = row["project_ids_json"] if "project_ids_json" in keys else None
        project_ids = json.loads(raw_project_ids) if raw_project_ids is not None else None
        return UserToken(
            id=str(row["id"]),
            user_id=str(row["user_id"]),
            name=str(row["name"]),
            prefix=str(row["prefix"]),
            project_ids=project_ids,
            last_used_at=row["last_used_at"],
            expires_at=row["expires_at"],
            revoked_at=row["revoked_at"],
            created_at=str(row["created_at"]),
        )

    @staticmethod
    def _row_to_project_member(row: aiosqlite.Row) -> ProjectMember:
        return ProjectMember(
            project_id=str(row["project_id"]),
            user_id=str(row["user_id"]),
            email=str(row["email"]),
            name=str(row["name"]),
            role=str(row["role"]),
            added_at=str(row["added_at"]),
        )

    async def upsert_google_user(
        self,
        email: str,
        name: str,
        avatar_url: str = "",
        provider_sub: str | None = None,
    ) -> User:
        """Create or update a Google-authenticated user account."""
        conn = self._require_conn()
        clean_email = email.strip().lower()
        if not clean_email or "@" not in clean_email:
            raise ValidationError("A valid email address is required")
        clean_name = name.strip() or clean_email.split("@", 1)[0]
        clean_avatar = (avatar_url or "").strip()
        clean_sub = provider_sub.strip() if provider_sub and provider_sub.strip() else None
        now = utc_now_iso()

        async with self._write_lock:
            if clean_sub is not None:
                cursor = await conn.execute(
                    """
                    SELECT id, email, name, avatar_url, provider, provider_sub, created_at
                    FROM users
                    WHERE (provider = 'google' AND provider_sub = ?) OR email = ?
                    LIMIT 1
                    """,
                    (clean_sub, clean_email),
                )
            else:
                cursor = await conn.execute(
                    """
                    SELECT id, email, name, avatar_url, provider, provider_sub, created_at
                    FROM users
                    WHERE email = ?
                    LIMIT 1
                    """,
                    (clean_email,),
                )
            existing = await cursor.fetchone()
            await cursor.close()

            if existing is not None:
                user_id = str(existing["id"])
                created_at = str(existing["created_at"])
                await conn.execute(
                    """
                    UPDATE users
                    SET email = ?,
                        name = ?,
                        avatar_url = ?,
                        provider_sub = COALESCE(?, provider_sub)
                    WHERE id = ?
                    """,
                    (clean_email, clean_name, clean_avatar, clean_sub, user_id),
                )
                await conn.commit()
                return User(
                    id=user_id,
                    email=clean_email,
                    name=clean_name,
                    avatar_url=clean_avatar,
                    provider=str(existing["provider"]),
                    created_at=created_at,
                )

            user_id = generate_id("usr")
            await conn.execute(
                """
                INSERT INTO users (id, email, name, avatar_url, provider, provider_sub, created_at)
                VALUES (?, ?, ?, ?, 'google', ?, ?)
                """,
                (user_id, clean_email, clean_name, clean_avatar, clean_sub, now),
            )
            await conn.commit()

        return User(
            id=user_id,
            email=clean_email,
            name=clean_name,
            avatar_url=clean_avatar,
            provider="google",
            created_at=now,
        )

    async def get_user(self, user_id: str) -> User | None:
        """Retrieve a user by ID, or None if not found."""
        conn = self._require_conn()
        cursor = await conn.execute(
            "SELECT id, email, name, avatar_url, provider, created_at FROM users WHERE id = ? LIMIT 1",
            (user_id.strip(),),
        )
        row = await cursor.fetchone()
        await cursor.close()
        return self._row_to_user(row) if row is not None else None

    async def create_user_token(
        self,
        user_id: str,
        name: str,
        expires_days: int | None = None,
        project_ids: list[str] | None = None,
    ) -> UserTokenCreated:
        """Mint a personal access token (``hub_pat_<32hex>``) and store its SHA-256 hash."""
        conn = self._require_conn()
        clean_name = name.strip()
        if not clean_name:
            raise ValidationError("Token name cannot be empty")
        if expires_days is not None and (expires_days < 1 or expires_days > 365):
            raise ValidationError("expires_days must be between 1 and 365")

        cleaned_project_ids: list[str] | None = None
        if project_ids is not None:
            cleaned_project_ids = list(
                dict.fromkeys(item.strip() for item in project_ids if item and item.strip())
            )
        project_ids_json = (
            json.dumps(cleaned_project_ids) if cleaned_project_ids is not None else None
        )

        plaintext_token = f"hub_pat_{secrets.token_hex(16)}"
        prefix = plaintext_token[:16]
        token_hash = hashlib.sha256(plaintext_token.encode("utf-8")).hexdigest()
        token_id = generate_id("pat")
        now_dt = datetime.now(UTC)
        now = now_dt.isoformat().replace("+00:00", "Z")
        expires_at = (
            (now_dt + timedelta(days=expires_days)).isoformat().replace("+00:00", "Z")
            if expires_days is not None
            else None
        )

        async with self._write_lock:
            cursor = await conn.execute("SELECT 1 FROM users WHERE id = ? LIMIT 1", (user_id,))
            user_exists = await cursor.fetchone()
            await cursor.close()
            if user_exists is None:
                raise NotFoundError(f"User '{user_id}' not found")

            await conn.execute(
                """
                INSERT INTO user_tokens (
                    id, user_id, name, prefix, token_hash, project_ids_json,
                    last_used_at, expires_at, revoked_at, created_at
                )
                VALUES (?, ?, ?, ?, ?, ?, NULL, ?, NULL, ?)
                """,
                (
                    token_id,
                    user_id,
                    clean_name,
                    prefix,
                    token_hash,
                    project_ids_json,
                    expires_at,
                    now,
                ),
            )
            await conn.commit()

        token = UserToken(
            id=token_id,
            user_id=user_id,
            name=clean_name,
            prefix=prefix,
            project_ids=cleaned_project_ids,
            last_used_at=None,
            expires_at=expires_at,
            revoked_at=None,
            created_at=now,
        )
        return UserTokenCreated(token=token, plaintext_token=plaintext_token)

    async def authenticate_pat(self, plaintext_token: str) -> User | None:
        """Validate a plaintext ``hub_pat_...`` token, update ``last_used_at``, and return the User."""
        token = plaintext_token.strip()
        if not token.startswith("hub_pat_"):
            return None
        conn = self._require_conn()
        token_hash = hashlib.sha256(token.encode("utf-8")).hexdigest()

        cursor = await conn.execute(
            """
            SELECT t.id AS token_id, t.expires_at, t.project_ids_json,
                   u.id, u.email, u.name, u.avatar_url, u.provider, u.created_at
            FROM user_tokens t
            JOIN users u ON u.id = t.user_id
            WHERE t.token_hash = ? AND t.revoked_at IS NULL
            LIMIT 1
            """,
            (token_hash,),
        )
        row = await cursor.fetchone()
        await cursor.close()
        if row is None:
            return None

        if row["expires_at"] is not None:
            exp_dt = datetime.fromisoformat(str(row["expires_at"]).replace("Z", "+00:00"))
            if exp_dt <= datetime.now(UTC):
                return None

        now = utc_now_iso()
        async with self._write_lock:
            await conn.execute(
                "UPDATE user_tokens SET last_used_at = ? WHERE id = ?",
                (now, str(row["token_id"])),
            )
            await conn.commit()

        user = self._row_to_user(row)
        raw_project_ids = row["project_ids_json"]
        user._pat_project_ids = (
            json.loads(raw_project_ids) if raw_project_ids is not None else None
        )
        return user

    async def list_user_tokens(self, user_id: str) -> list[UserToken]:
        """List all personal access tokens belonging to a user."""
        conn = self._require_conn()
        cursor = await conn.execute(
            """
            SELECT id, user_id, name, prefix, project_ids_json,
                   last_used_at, expires_at, revoked_at, created_at
            FROM user_tokens
            WHERE user_id = ?
            ORDER BY created_at DESC
            """,
            (user_id,),
        )
        rows = await cursor.fetchall()
        await cursor.close()
        return [self._row_to_user_token(row) for row in rows]

    async def revoke_user_token(self, user_id: str, token_id: str) -> bool:
        """Revoke an active personal access token owned by ``user_id``."""
        conn = self._require_conn()
        now = utc_now_iso()
        async with self._write_lock:
            cursor = await conn.execute(
                """
                UPDATE user_tokens
                SET revoked_at = ?
                WHERE id = ? AND user_id = ? AND revoked_at IS NULL
                """,
                (now, token_id.strip(), user_id),
            )
            changed = cursor.rowcount
            await cursor.close()
            await conn.commit()
        return changed > 0

    async def add_project_member(
        self,
        project_ref: str,
        email: str,
        role: str = "member",
    ) -> ProjectMember:
        """Add or update a user's membership and role in a project."""
        conn = self._require_conn()
        clean_email = email.strip().lower()
        if not clean_email or "@" not in clean_email:
            raise ValidationError("A valid email address is required")
        if role not in ("owner", "admin", "member", "viewer"):
            raise ValidationError(f"Invalid project role '{role}'")
        now = utc_now_iso()

        async with self._write_lock:
            project_row = await self._resolve_project_row(conn, project_ref)
            project_id = str(project_row["id"])

            cursor = await conn.execute(
                "SELECT id, email, name FROM users WHERE email = ? LIMIT 1",
                (clean_email,),
            )
            user_row = await cursor.fetchone()
            await cursor.close()
            if user_row is None:
                raise NotFoundError(f"User with email '{clean_email}' not found")

            user_id = str(user_row["id"])
            await conn.execute(
                """
                INSERT INTO project_members (project_id, user_id, role, added_at)
                VALUES (?, ?, ?, ?)
                ON CONFLICT(project_id, user_id) DO UPDATE SET
                    role = excluded.role
                """,
                (project_id, user_id, role, now),
            )
            await conn.commit()

        return ProjectMember(
            project_id=project_id,
            user_id=user_id,
            email=str(user_row["email"]),
            name=str(user_row["name"]),
            role=role,
            added_at=now,
        )

    async def list_project_members(self, project_ref: str) -> list[ProjectMember]:
        """List all user members of a project."""
        conn = self._require_conn()
        project_row = await self._resolve_project_row(conn, project_ref)
        cursor = await conn.execute(
            """
            SELECT pm.project_id, pm.user_id, u.email, u.name, pm.role, pm.added_at
            FROM project_members pm
            JOIN users u ON u.id = pm.user_id
            WHERE pm.project_id = ?
            ORDER BY pm.added_at ASC
            """,
            (project_row["id"],),
        )
        rows = await cursor.fetchall()
        await cursor.close()
        return [self._row_to_project_member(row) for row in rows]

    async def get_project_member_role(self, project_id: str, user_id: str) -> str | None:
        """Return the project role of ``user_id`` in ``project_id``, or ``None`` if not a member."""
        conn = self._require_conn()
        cursor = await conn.execute(
            """
            SELECT role
            FROM project_members
            WHERE project_id = ? AND user_id = ?
            LIMIT 1
            """,
            (project_id, user_id),
        )
        row = await cursor.fetchone()
        await cursor.close()
        return str(row["role"]) if row is not None else None

    async def is_project_member(self, project_id: str, user_id: str) -> bool:
        """Check whether ``user_id`` is a member of ``project_id``."""
        return await self.get_project_member_role(project_id, user_id) is not None

    async def list_projects_for_user(self, user_id: str) -> list[Project]:
        """List projects the given user belongs to, ordered by creation time."""
        conn = self._require_conn()
        cursor = await conn.execute(
            """
            SELECT p.id, p.slug, p.name, p.description,
                   p.tags_json, p.github_repo_url, p.is_open, p.max_agents, p.created_at,
                   (SELECT COUNT(*) FROM sessions s WHERE s.project_id = p.id) AS agent_count,
                   (SELECT COUNT(*) FROM messages m WHERE m.project_id = p.id) AS message_count
            FROM projects p
            INNER JOIN project_members pm ON pm.project_id = p.id
            WHERE pm.user_id = ?
            ORDER BY p.created_at ASC
            """,
            (user_id,),
        )
        rows = await cursor.fetchall()
        await cursor.close()
        return [self._row_to_project(row) for row in rows]

    @staticmethod
    def _row_to_audit_event(row: aiosqlite.Row) -> AuditEvent:
        return AuditEvent(
            id=str(row["id"]),
            project_id=row["project_id"],
            actor_user_id=row["actor_user_id"],
            actor_session_id=row["actor_session_id"],
            action=str(row["action"]),
            target=str(row["target"]),
            detail=str(row["detail"]),
            created_at=str(row["created_at"]),
        )

    async def record_audit_event(
        self,
        project_id: str | None,
        actor_user_id: str | None,
        actor_session_id: str | None,
        action: str,
        target: str = "",
        detail: str = "",
    ) -> AuditEvent:
        """Append an immutable security audit event record."""
        conn = self._require_conn()
        clean_action = action.strip()
        if not clean_action:
            raise ValidationError("Audit event action cannot be empty")
        clean_target = (target or "").strip()
        clean_detail = (detail or "").strip()
        event_id = generate_id("aud")
        now = utc_now_iso()

        async with self._write_lock:
            await conn.execute(
                """
                INSERT INTO audit_events (
                    id, project_id, actor_user_id, actor_session_id,
                    action, target, detail, created_at
                )
                VALUES (?, ?, ?, ?, ?, ?, ?, ?)
                """,
                (
                    event_id,
                    project_id,
                    actor_user_id,
                    actor_session_id,
                    clean_action,
                    clean_target,
                    clean_detail,
                    now,
                ),
            )
            await conn.commit()

        return AuditEvent(
            id=event_id,
            project_id=project_id,
            actor_user_id=actor_user_id,
            actor_session_id=actor_session_id,
            action=clean_action,
            target=clean_target,
            detail=clean_detail,
            created_at=now,
        )

    async def list_audit_events(
        self,
        project_ref: str,
        limit: int = 100,
    ) -> list[AuditEvent]:
        """List recent security audit events for a project (newest first)."""
        conn = self._require_conn()
        project_row = await self._resolve_project_row(conn, project_ref)
        clamped_limit = max(1, min(limit, 1000))
        cursor = await conn.execute(
            """
            SELECT id, project_id, actor_user_id, actor_session_id,
                   action, target, detail, created_at
            FROM audit_events
            WHERE project_id = ?
            ORDER BY created_at DESC, rowid DESC
            LIMIT ?
            """,
            (project_row["id"], clamped_limit),
        )
        rows = await cursor.fetchall()
        await cursor.close()
        return [self._row_to_audit_event(row) for row in rows]
