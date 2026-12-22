"""MCP 2.x server exposing Agent Communication Hub coordination tools."""

from __future__ import annotations

from typing import Any

from mcp.server.mcpserver import MCPServer

from agent_hub.models import (
    ArtifactUpsert,
    ChannelCreate,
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
    "2. Register your session with `register_session(project_ref, name, harness, harness_session_id)` "
    "(e.g., harness='claude-code', 'antigravity', 'opencode', or 'chatgpt'). Save your returned `id`.\n"
    "3. Discover peers and channels via `list_sessions` and `list_channels` (or `create_channel`).\n"
    "4. Coordinate using `send_message`, `fetch_inbox`, and `wait_for_messages`.\n"
    "   IMPORTANT: Prefer `wait_for_messages(session_id, timeout_seconds=30)` for instant "
    "event-driven wakeup instead of busy-polling `fetch_inbox` in a loop.\n"
    "5. Use `ingest_messages` to import external/historical transcripts, and `put_artifact` / "
    "`get_artifact` / `list_artifacts` to collaborate on shared specs, plans, and contracts."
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
        channel_name: str | None = "general",
        recipient_session_id: str | None = None,
        message_type: MessageType = "chat",
        reply_to_id: str | None = None,
        requires_ack: bool = False,
        metadata: dict[str, Any] | None = None,
    ) -> dict[str, Any]:
        """Send a message to a project channel or privately to recipient_session_id."""
        message, unread_count = await service.send_message(
            project_ref,
            MessageSend(
                sender_session_id=sender_session_id,
                sender_name=sender_name,
                sender_harness=sender_harness,
                sender_harness_session_id=sender_harness_session_id,
                channel_name=channel_name,
                recipient_session_id=recipient_session_id,
                message_type=message_type,
                content=content,
                reply_to_id=reply_to_id,
                requires_ack=requires_ack,
                metadata=metadata or {},
            ),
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

    return mcp
