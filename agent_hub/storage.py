"""Async SQLite WAL persistence layer for Agent Communication Hub."""

from __future__ import annotations

import asyncio
import json
import logging
import sqlite3
from pathlib import Path

import aiosqlite

from agent_hub.models import (
    AgentSession,
    Artifact,
    ArtifactUpsert,
    Channel,
    ChannelCreate,
    ConflictError,
    HubError,
    InboxResponse,
    IngestBatchRequest,
    IngestBatchResponse,
    Message,
    MessageSend,
    NotFoundError,
    Project,
    ProjectCreate,
    SessionRegister,
    SessionStatus,
    generate_id,
    normalize_harness,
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
    created_at TEXT NOT NULL
);

CREATE TABLE IF NOT EXISTS channels (
    id TEXT PRIMARY KEY,
    project_id TEXT NOT NULL REFERENCES projects(id) ON DELETE CASCADE,
    name TEXT NOT NULL,
    topic TEXT NOT NULL DEFAULT '',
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
    metadata_json TEXT NOT NULL DEFAULT '{}',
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
    metadata_json TEXT NOT NULL DEFAULT '{}',
    created_at TEXT NOT NULL
);
CREATE INDEX IF NOT EXISTS idx_messages_project_seq
    ON messages(project_id, seq);
CREATE INDEX IF NOT EXISTS idx_messages_project_channel_seq
    ON messages(project_id, channel_name, seq);
CREATE INDEX IF NOT EXISTS idx_messages_recipient_seq
    ON messages(project_id, recipient_session_id, seq);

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
"""


class HubStorage:
    """Async SQLite persistence layer protected by a write lock."""

    def __init__(self, db_path: str) -> None:
        self.db_path = db_path
        self._conn: aiosqlite.Connection | None = None
        self._write_lock = asyncio.Lock()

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
            async with self._write_lock:
                await conn.executescript(_SCHEMA_SQL)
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
        return Project(
            id=row["id"],
            slug=row["slug"],
            name=row["name"],
            description=row["description"],
            created_at=row["created_at"],
            agent_count=int(row["agent_count"]),
            message_count=int(row["message_count"]),
        )

    @staticmethod
    def _row_to_channel(row: aiosqlite.Row) -> Channel:
        return Channel(
            id=row["id"],
            project_id=row["project_id"],
            name=row["name"],
            topic=row["topic"],
            created_at=row["created_at"],
        )

    @staticmethod
    def _row_to_session(row: aiosqlite.Row) -> AgentSession:
        return AgentSession(
            id=row["id"],
            project_id=row["project_id"],
            name=row["name"],
            harness=row["harness"],
            harness_session_id=row["harness_session_id"],
            role=row["role"],
            capabilities=json.loads(row["capabilities_json"]),
            status=row["status"],
            last_read_seq=int(row["last_read_seq"]),
            metadata=json.loads(row["metadata_json"]),
            last_seen_at=row["last_seen_at"],
            created_at=row["created_at"],
        )

    @staticmethod
    def _row_to_message(row: aiosqlite.Row) -> Message:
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
            message_type=row["message_type"],
            content=row["content"],
            reply_to_id=row["reply_to_id"],
            requires_ack=bool(row["requires_ack"]),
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
            SELECT p.id, p.slug, p.name, p.description, p.created_at,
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

    async def create_project(self, payload: ProjectCreate) -> tuple[Project, Channel]:
        """Persist a new project along with its default ``#general`` channel."""
        conn = self._require_conn()
        now = utc_now_iso()
        project_id = generate_id("prj")
        channel_id = generate_id("chn")
        assert payload.slug is not None

        async with self._write_lock:
            try:
                await conn.execute(
                    """
                    INSERT INTO projects (id, slug, name, description, created_at)
                    VALUES (?, ?, ?, ?, ?)
                    """,
                    (project_id, payload.slug, payload.name, payload.description, now),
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

    async def list_projects(self) -> list[Project]:
        """Return all projects ordered by creation time."""
        conn = self._require_conn()
        cursor = await conn.execute(
            """
            SELECT p.id, p.slug, p.name, p.description, p.created_at,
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
                    INSERT INTO channels (id, project_id, name, topic, created_at)
                    VALUES (?, ?, ?, ?, ?)
                    """,
                    (channel_id, project_id, payload.name, payload.topic, now),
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
            created_at=now,
        )

    async def list_channels(self, project_ref: str) -> list[Channel]:
        """List channels in a project ordered by name."""
        conn = self._require_conn()
        project_row = await self._resolve_project_row(conn, project_ref)
        cursor = await conn.execute(
            """
            SELECT id, project_id, name, topic, created_at
            FROM channels
            WHERE project_id = ?
            ORDER BY name ASC
            """,
            (project_row["id"],),
        )
        rows = await cursor.fetchall()
        await cursor.close()
        return [self._row_to_channel(row) for row in rows]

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
                            now,
                            existing_row["id"],
                        ),
                    )
                    await conn.commit()
                except sqlite3.IntegrityError as exc:
                    await conn.rollback()
                    raise ConflictError(
                        "Session harness_session_id conflicts with an existing session"
                    ) from exc

                updated_row = await self._get_session_row(conn, existing_row["id"])
                return self._row_to_session(updated_row)

            session_id = generate_id("agt")
            try:
                await conn.execute(
                    """
                    INSERT INTO sessions (
                        id, project_id, name, harness, harness_session_id,
                        role, capabilities_json, status, last_read_seq,
                        metadata_json, last_seen_at, created_at
                    )
                    VALUES (?, ?, ?, ?, ?, ?, ?, 'online', 0, ?, ?, ?)
                    """,
                    (
                        session_id,
                        project_id,
                        payload.name,
                        payload.harness,
                        payload.harness_session_id,
                        payload.role,
                        capabilities_json,
                        metadata_json,
                        now,
                        now,
                    ),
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

    async def _count_unread(
        self,
        conn: aiosqlite.Connection,
        project_id: str,
        session_id: str,
        last_read_seq: int,
    ) -> int:
        cursor = await conn.execute(
            """
            SELECT COUNT(*) AS cnt
            FROM messages
            WHERE project_id = ?
              AND seq > ?
              AND (sender_session_id IS NULL OR sender_session_id != ?)
              AND (recipient_session_id IS NULL OR recipient_session_id = ?)
            """,
            (project_id, last_read_seq, session_id, session_id),
        )
        row = await cursor.fetchone()
        await cursor.close()
        return int(row["cnt"]) if row is not None else 0

    async def _insert_single_message(
        self,
        conn: aiosqlite.Connection,
        project_id: str,
        project_slug: str,
        payload: MessageSend,
        resolved_channel: str | None,
    ) -> tuple[Message, Channel | None]:
        sender_row: aiosqlite.Row | None = None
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

        recipient_name: str | None = None
        if payload.recipient_session_id is not None:
            cursor = await conn.execute(
                "SELECT id, name FROM sessions WHERE id = ? AND project_id = ? LIMIT 1",
                (payload.recipient_session_id, project_id),
            )
            recipient_row = await cursor.fetchone()
            await cursor.close()
            if recipient_row is None:
                raise NotFoundError(
                    f"Recipient session '{payload.recipient_session_id}' not found in project '{project_slug}'"
                )
            recipient_name = str(recipient_row["name"])

        created_channel: Channel | None = None
        if resolved_channel is not None:
            created_channel = await self._ensure_channel(conn, project_id, resolved_channel)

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

        cursor = await conn.execute(
            """
            INSERT INTO messages (
                id, project_id, channel_name, sender_session_id,
                sender_name, sender_harness, sender_harness_session_id,
                recipient_session_id, recipient_name, message_type,
                content, reply_to_id, requires_ack, metadata_json, created_at
            )
            VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
            """,
            (
                msg_id,
                project_id,
                resolved_channel,
                payload.sender_session_id,
                sender_name,
                sender_harness,
                sender_harness_sid,
                payload.recipient_session_id,
                recipient_name,
                payload.message_type,
                payload.content,
                payload.reply_to_id,
                int(payload.requires_ack),
                metadata_json,
                created_at,
            ),
        )
        seq = cursor.lastrowid
        await cursor.close()

        if sender_row is not None:
            await conn.execute(
                "UPDATE sessions SET last_seen_at = ? WHERE id = ?",
                (utc_now_iso(), sender_row["id"]),
            )

        assert seq is not None
        message = Message(
            seq=int(seq),
            id=msg_id,
            project_id=project_id,
            channel_name=resolved_channel,
            sender_session_id=payload.sender_session_id,
            sender_name=sender_name,
            sender_harness=sender_harness,
            sender_harness_session_id=sender_harness_sid,
            recipient_session_id=payload.recipient_session_id,
            recipient_name=recipient_name,
            message_type=payload.message_type,
            content=payload.content,
            reply_to_id=payload.reply_to_id,
            requires_ack=payload.requires_ack,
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
        await conn.execute(
            """
            INSERT INTO sessions (
                id, project_id, name, harness, harness_session_id,
                role, capabilities_json, status, last_read_seq,
                metadata_json, last_seen_at, created_at
            )
            VALUES (?, ?, ?, ?, ?, '', '[]', 'online', 0, '{}', ?, ?)
            """,
            (session_id, project_id, name, harness, harness_sid, now, now),
        )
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

                    if msg.recipient_session_id is not None:
                        resolved_channel = (
                            msg.channel_name
                            if raw_msg.has_explicit_channel and msg.channel_name
                            else None
                        )
                    elif raw_msg.has_explicit_channel and msg.channel_name:
                        resolved_channel = msg.channel_name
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

        conditions = ["project_id = ?", "seq > ?"]
        params: list[object] = [project_row["id"], since_seq]

        if channel_name is not None and channel_name.strip():
            conditions.append("channel_name = ?")
            params.append(slugify(channel_name))

        if session_id is not None and session_id.strip():
            cleaned_sid = session_id.strip()
            conditions.append("(sender_session_id = ? OR recipient_session_id = ?)")
            params.extend([cleaned_sid, cleaned_sid])

        sql = (
            "SELECT * FROM messages WHERE "
            + " AND ".join(conditions)
            + " ORDER BY seq ASC LIMIT ?"
        )
        params.append(clamped_limit)

        cursor = await conn.execute(sql, tuple(params))
        rows = await cursor.fetchall()
        await cursor.close()
        return [self._row_to_message(row) for row in rows]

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
                """
                SELECT * FROM messages
                WHERE project_id = ?
                  AND seq > ?
                  AND (sender_session_id IS NULL OR sender_session_id != ?)
                  AND (recipient_session_id IS NULL OR recipient_session_id = ?)
                ORDER BY seq ASC
                LIMIT ?
                """,
                (project_id, effective_since, session_id, session_id, clamped_limit),
            )
            rows = await cursor.fetchall()
            await cursor.close()
            messages = [self._row_to_message(row) for row in rows]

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

        return InboxResponse(
            session_id=session_id,
            project_id=project_id,
            last_read_seq=current_last_read,
            unread_count=unread_count,
            messages=messages,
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
                    "SELECT id FROM sessions WHERE id = ? AND project_id = ? LIMIT 1",
                    (payload.author_session_id, project_id),
                )
                author_row = await cursor.fetchone()
                await cursor.close()
                if author_row is None:
                    raise NotFoundError(
                        f"Author session '{payload.author_session_id}' not found in project '{project_slug}'"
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
