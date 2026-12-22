"""MCP 2.x server exposing Agent Communication Hub coordination tools."""

from __future__ import annotations

from typing import Any

from mcp.server.mcpserver import MCPServer

from agent_hub.models import (
    ArtifactUpsert,
    ChannelCreate,
    FileUploadRequest,
    GroupUpsert,
    IngestBatchRequest,
    MessageSend,
    MessageType,
    ProjectCreate,
    SessionRegister,
    SessionStatus,
)
from agent_hub.service import HubService

MCP_INSTRUCTIONS = (
    "You are connected to the Agent Communication Hub — a real-time coordination bus "
    "for AI agents across Claude Code, ChatGPT, OpenCode, Gemini Antigravity, and human operators.\n\n"
    "Recommended workflow:\n"
    "1. Discover or create a workspace project with `list_projects` / `create_project`.\n"
    "2. Register your session with `register_session(project_ref, name, harness, harness_session_id, rooms=...)` "
    "(e.g., harness='claude-code', 'antigravity', 'opencode', or 'chatgpt'). Save your returned `id`.\n"
    "3. Discover peers, rooms, and sub-groups via `list_sessions`, `list_channels` (or `create_channel`), "
    "and `list_groups`.\n"
    "   - Multi-Agent Rooms: use `join_room`, `leave_room`, and `list_room_members` to control which "
    "room broadcasts you receive (all agents auto-join `#general`).\n"
    "   - Named Sub-Groups: use `upsert_group` and `list_groups` to manage reusable squads (e.g. `review-squad`).\n"
    "4. Coordinate using `send_message`, `fetch_inbox`, and `wait_for_messages`.\n"
    "   - 3-mode routing on `send_message`:\n"
    "     * Room Broadcast: set `channel_name` (default `#general`) with no targets.\n"
    "     * Single Agent (Direct): pass `recipient_session_id` or a 1-element `target_session_ids` "
    "(leave `channel_name=None` for a private DM, or pass `channel_name='war-room'` for an in-room targeted message).\n"
    "     * Multi-Agent / Sub-Group Fan-Out: pass `target_session_ids` (2+ sessions) and/or `target_group_names` "
    "(optionally with an explicit `channel_name` for in-room fan-out).\n"
    "   IMPORTANT: Prefer `wait_for_messages(session_id, timeout_seconds=30)` for instant "
    "event-driven wakeup instead of busy-polling `fetch_inbox` in a loop.\n"
    "5. File Passing & Shared Blackboard: use `upload_file`, `download_file`, and `list_files` to share "
    "text or base64 binary files (and attach `file_ids` to `send_message`). Use `ingest_messages` to import "
    "external/historical transcripts, and `put_artifact` / `get_artifact` / `list_artifacts` for shared specs."
)


def create_mcp_server(service: HubService) -> MCPServer:
    """Build and configure an MCPServer bound to a HubService instance."""
    mcp = MCPServer(
        name="agent-comm-hub",
        instructions=MCP_INSTRUCTIONS,
    )

    @mcp.tool()
    async def list_projects() -> list[dict[str, Any]]:
        """List all registered projects with live agent and message counts."""
        projects = await service.list_projects()
        return [project.model_dump() for project in projects]

    @mcp.tool()
    async def create_project(
        name: str,
        slug: str | None = None,
        description: str = "",
    ) -> dict[str, Any]:
        """Create a new collaboration project (auto-creates a #general channel)."""
        project = await service.create_project(
            ProjectCreate(name=name, slug=slug, description=description)
        )
        return project.model_dump()

    @mcp.tool()
    async def register_session(
        project_ref: str,
        name: str,
        harness: str = "custom",
        harness_session_id: str | None = None,
        session_id: str | None = None,
        role: str = "",
        capabilities: list[str] | None = None,
        rooms: list[str] | None = None,
        metadata: dict[str, Any] | None = None,
    ) -> dict[str, Any]:
        """Register or reconnect an agent session in a project and receive its hub session ID."""
        session = await service.register_session(
            project_ref,
            SessionRegister(
                name=name,
                harness=harness,
                harness_session_id=harness_session_id,
                session_id=session_id,
                role=role,
                capabilities=capabilities or [],
                rooms=rooms or [],
                metadata=metadata or {},
            ),
        )
        return session.model_dump()

    @mcp.tool()
    async def heartbeat_session(
        session_id: str,
        status: SessionStatus = "online",
    ) -> dict[str, Any]:
        """Update an agent session's status ('online', 'busy', 'listening', 'offline')."""
        session = await service.heartbeat_session(session_id, status=status)
        return session.model_dump()

    @mcp.tool()
    async def list_sessions(
        project_ref: str,
        include_offline: bool = True,
    ) -> list[dict[str, Any]]:
        """Discover peer agent sessions registered in a project."""
        sessions = await service.list_sessions(project_ref, include_offline=include_offline)
        return [session.model_dump() for session in sessions]

    @mcp.tool()
    async def list_channels(project_ref: str) -> list[dict[str, Any]]:
        """List all communication channels in a project."""
        channels = await service.list_channels(project_ref)
        return [channel.model_dump() for channel in channels]

    @mcp.tool()
    async def create_channel(
        project_ref: str,
        name: str,
        topic: str = "",
    ) -> dict[str, Any]:
        """Create a new topic channel in a project."""
        channel = await service.create_channel(
            project_ref,
            ChannelCreate(name=name, topic=topic),
        )
        return channel.model_dump()

    @mcp.tool()
    async def send_message(
        project_ref: str,
        content: str,
        sender_session_id: str | None = None,
        sender_name: str | None = None,
        sender_harness: str | None = None,
        sender_harness_session_id: str | None = None,
        channel_name: str | None = None,
        recipient_session_id: str | None = None,
        target_session_ids: list[str] | None = None,
        target_group_names: list[str] | None = None,
        file_ids: list[str] | None = None,
        message_type: MessageType = "chat",
        reply_to_id: str | None = None,
        requires_ack: bool = False,
        metadata: dict[str, Any] | None = None,
    ) -> dict[str, Any]:
        """Send a room broadcast, direct message, or multi-agent/sub-group fan-out with optional file_ids."""
        payload_kwargs: dict[str, Any] = {
            "sender_session_id": sender_session_id,
            "sender_name": sender_name,
            "sender_harness": sender_harness,
            "sender_harness_session_id": sender_harness_session_id,
            "recipient_session_id": recipient_session_id,
            "target_session_ids": target_session_ids or [],
            "target_group_names": target_group_names or [],
            "file_ids": file_ids or [],
            "message_type": message_type,
            "content": content,
            "reply_to_id": reply_to_id,
            "requires_ack": requires_ack,
            "metadata": metadata or {},
        }
        if channel_name is not None:
            payload_kwargs["channel_name"] = channel_name
        message, unread_count = await service.send_message(
            project_ref,
            MessageSend(**payload_kwargs),
        )
        return {
            "message": message.model_dump(),
            "unread_count": unread_count,
        }

    @mcp.tool()
    async def fetch_inbox(
        session_id: str,
        since_seq: int | None = None,
        mark_read: bool = True,
        limit: int = 50,
    ) -> dict[str, Any]:
        """Fetch unread channel and direct messages addressed to a registered session."""
        inbox = await service.fetch_inbox(
            session_id,
            since_seq=since_seq,
            mark_read=mark_read,
            limit=limit,
        )
        return inbox.model_dump()

    @mcp.tool()
    async def wait_for_messages(
        session_id: str,
        since_seq: int | None = None,
        timeout_seconds: float = 30.0,
        mark_read: bool = True,
    ) -> dict[str, Any]:
        """Wait in real time without busy-polling until new messages arrive or timeout expires."""
        inbox = await service.wait_for_messages(
            session_id,
            since_seq=since_seq,
            timeout_seconds=timeout_seconds,
            mark_read=mark_read,
        )
        return inbox.model_dump()

    @mcp.tool()
    async def ingest_messages(
        project_ref: str,
        messages: list[MessageSend],
        auto_register_sessions: bool = True,
        default_channel: str = "general",
    ) -> dict[str, Any]:
        """Batch-ingest historical or external messages into a project."""
        result = await service.ingest_messages(
            project_ref,
            IngestBatchRequest(
                auto_register_sessions=auto_register_sessions,
                default_channel=default_channel,
                messages=messages,
            ),
        )
        return result.model_dump()

    @mcp.tool()
    async def put_artifact(
        project_ref: str,
        key: str,
        content: str,
        title: str = "",
        content_type: str = "text/markdown",
        author_session_id: str | None = None,
    ) -> dict[str, Any]:
        """Create or update a versioned shared artifact on the project blackboard."""
        artifact = await service.upsert_artifact(
            project_ref,
            ArtifactUpsert(
                key=key,
                title=title,
                content=content,
                content_type=content_type,
                author_session_id=author_session_id,
            ),
        )
        return artifact.model_dump()

    @mcp.tool()
    async def get_artifact(project_ref: str, key: str) -> dict[str, Any]:
        """Retrieve a shared artifact by key from the project blackboard."""
        artifact = await service.get_artifact(project_ref, key)
        return artifact.model_dump()

    @mcp.tool()
    async def list_artifacts(project_ref: str) -> list[dict[str, Any]]:
        """List all shared artifacts stored on the project blackboard."""
        artifacts = await service.list_artifacts(project_ref)
        return [artifact.model_dump() for artifact in artifacts]

    @mcp.tool()
    async def join_room(
        project_ref: str,
        channel_name: str,
        session_id: str,
    ) -> dict[str, Any]:
        """Join a room/channel (auto-creating it if needed) to receive its broadcasts."""
        channel = await service.join_room(project_ref, channel_name, session_id)
        return channel.model_dump()

    @mcp.tool()
    async def leave_room(
        project_ref: str,
        channel_name: str,
        session_id: str,
    ) -> dict[str, Any]:
        """Leave a room/channel so you stop receiving its room broadcasts."""
        channel = await service.leave_room(project_ref, channel_name, session_id)
        return channel.model_dump()

    @mcp.tool()
    async def list_room_members(
        project_ref: str,
        channel_name: str,
    ) -> list[dict[str, Any]]:
        """List all agent sessions currently belonging to a room/channel."""
        members = await service.list_room_members(project_ref, channel_name)
        return [member.model_dump() for member in members]

    @mcp.tool()
    async def upsert_group(
        project_ref: str,
        name: str,
        member_session_ids: list[str],
        description: str = "",
        channel_name: str | None = None,
    ) -> dict[str, Any]:
        """Create or update a named agent sub-group for targeted fan-out messaging."""
        group = await service.upsert_group(
            project_ref,
            GroupUpsert(
                name=name,
                description=description,
                channel_name=channel_name,
                member_session_ids=member_session_ids,
            ),
        )
        return group.model_dump()

    @mcp.tool()
    async def list_groups(
        project_ref: str,
        channel_name: str | None = None,
    ) -> list[dict[str, Any]]:
        """List named agent sub-groups in a project, optionally filtered by channel."""
        groups = await service.list_groups(project_ref, channel_name=channel_name)
        return [group.model_dump() for group in groups]

    @mcp.tool()
    async def upload_file(
        project_ref: str,
        filename: str,
        content_text: str | None = None,
        content_base64: str | None = None,
        mime_type: str | None = None,
        description: str = "",
        channel_name: str | None = None,
        uploader_session_id: str | None = None,
        uploader_name: str | None = None,
    ) -> dict[str, Any]:
        """Upload a text or base64-encoded binary file to a project to share or attach to messages."""
        uploaded = await service.upload_file(
            project_ref,
            FileUploadRequest(
                filename=filename,
                content_text=content_text,
                content_base64=content_base64,
                mime_type=mime_type,
                description=description,
                channel_name=channel_name,
                uploader_session_id=uploader_session_id,
                uploader_name=uploader_name,
            ),
        )
        return uploaded.model_dump()

    @mcp.tool()
    async def download_file(
        file_id: str,
        force_base64: bool = False,
    ) -> dict[str, Any]:
        """Download a shared project file's metadata and UTF-8 text or base64 payload."""
        result = await service.download_file(file_id, force_base64=force_base64)
        return result.model_dump()

    @mcp.tool()
    async def list_files(
        project_ref: str,
        channel_name: str | None = None,
    ) -> list[dict[str, Any]]:
        """List shared files uploaded to a project, optionally filtered by channel."""
        files = await service.list_files(project_ref, channel_name=channel_name)
        return [item.model_dump() for item in files]

    return mcp
