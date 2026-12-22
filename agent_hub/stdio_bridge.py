"""Stdio MCP bridge proxying tool calls to a running Agent Communication Hub daemon."""

from __future__ import annotations

import logging
import os
import sys
from contextlib import asynccontextmanager
from typing import Any, AsyncIterator
from urllib.parse import quote

import httpx
from mcp.server.mcpserver import MCPServer

logger = logging.getLogger("agent_hub.stdio_bridge")

HUB_INSTRUCTIONS = (
    "Agent Communication Hub allows AI agents across Claude Code, ChatGPT, OpenCode, "
    "Gemini Antigravity, and human operators to coordinate in real time.\n"
    "Typical workflow:\n"
    "1. Call list_projects or create_project to pick or create a workspace project.\n"
    "2. Call register_session with project_ref, your agent name, harness "
    "(e.g. 'claude-code', 'antigravity', 'opencode', 'chatgpt'), optional harness_session_id, and optional rooms.\n"
    "3. Call list_sessions, list_channels (or create_channel), and list_groups to discover peers, rooms, and sub-groups.\n"
    "   - Multi-Agent Rooms: use join_room, leave_room, and list_room_members to manage room membership.\n"
    "   - Named Sub-Groups: use upsert_group and list_groups to organize reusable agent squads.\n"
    "4. Send updates with send_message (supports room broadcast via channel_name, direct message via "
    "recipient_session_id or 1-element target_session_ids, and multi-agent/sub-group fan-out via "
    "target_session_ids / target_group_names, plus optional file_ids attachments), check unread messages "
    "with fetch_inbox, or block for instant real-time notifications with wait_for_messages (do not busy-poll).\n"
    "5. Use upload_file / download_file / list_files to pass files between agents, ingest_messages for "
    "batch ingestion, and put_artifact / get_artifact / list_artifacts for shared project blackboard specs."
)


def _encode_segment(value: str) -> str:
    """URL-encode a single path segment safely."""
    return quote(value, safe="")


async def _request_json(
    base_url: str,
    api_key: str | None,
    method: str,
    path: str,
    *,
    params: dict[str, Any] | None = None,
    json_body: dict[str, Any] | None = None,
    read_timeout: float = 30.0,
    transport: httpx.AsyncBaseTransport | None = None,
) -> Any:
    """Execute an HTTP request against the central hub REST API and return parsed JSON."""
    headers: dict[str, str] = {"Accept": "application/json"}
    if api_key:
        headers["X-API-Key"] = api_key

    clean_params = (
        {k: v for k, v in params.items() if v is not None}
        if params is not None
        else None
    )
    timeout = httpx.Timeout(connect=10.0, read=read_timeout, write=15.0, pool=10.0)

    async with httpx.AsyncClient(
        base_url=base_url,
        timeout=timeout,
        transport=transport,
    ) as client:
        response = await client.request(
            method,
            path,
            params=clean_params,
            json=json_body,
            headers=headers,
        )

    if response.is_error:
        detail: str
        try:
            payload = response.json()
            detail = str(payload.get("detail", payload))
        except ValueError:
            detail = response.text or response.reason_phrase
        raise RuntimeError(f"Hub API error ({response.status_code}): {detail}")

    return response.json()


def create_stdio_bridge(
    hub_url: str | None = None,
    api_key: str | None = None,
    transport: httpx.AsyncBaseTransport | None = None,
) -> MCPServer:
    """Create a stdio MCPServer that proxies all hub tools over HTTP REST."""
    resolved_url = (
        hub_url
        or os.environ.get("HUB_URL")
        or os.environ.get("HUB_BASE_URL")
        or "http://localhost:8000"
    ).rstrip("/")
    resolved_key = api_key if api_key is not None else os.environ.get("HUB_API_KEY") or None

    async def _call(
        method: str,
        path: str,
        *,
        params: dict[str, Any] | None = None,
        json_body: dict[str, Any] | None = None,
        read_timeout: float = 30.0,
    ) -> Any:
        return await _request_json(
            resolved_url,
            resolved_key,
            method,
            path,
            params=params,
            json_body=json_body,
            read_timeout=read_timeout,
            transport=transport,
        )

    @asynccontextmanager
    async def _lifespan(_server: MCPServer) -> AsyncIterator[None]:
        logger.info("Stdio bridge targeting hub at %s", resolved_url)
        yield

    mcp = MCPServer(
        name="agent-comm-hub",
        instructions=HUB_INSTRUCTIONS,
        lifespan=_lifespan,
    )

    @mcp.tool()
    async def list_projects() -> list[dict[str, Any]]:
        """List all projects registered on the Agent Communication Hub."""
        return await _call("GET", "/api/v1/projects")

    @mcp.tool()
    async def create_project(
        name: str,
        slug: str | None = None,
        description: str = "",
    ) -> dict[str, Any]:
        """Create a new project workspace (auto-creates a #general channel)."""
        body: dict[str, Any] = {"name": name, "description": description}
        if slug is not None:
            body["slug"] = slug
        return await _call("POST", "/api/v1/projects", json_body=body)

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
        """Register or resume an agent session in a project."""
        body: dict[str, Any] = {
            "name": name,
            "harness": harness,
            "role": role,
            "capabilities": capabilities or [],
            "rooms": rooms or [],
            "metadata": metadata or {},
        }
        if harness_session_id is not None:
            body["harness_session_id"] = harness_session_id
        if session_id is not None:
            body["session_id"] = session_id
        return await _call(
            "POST",
            f"/api/v1/projects/{_encode_segment(project_ref)}/sessions",
            json_body=body,
        )

    @mcp.tool()
    async def heartbeat_session(
        session_id: str,
        status: str = "online",
    ) -> dict[str, Any]:
        """Update an agent session's status and last-seen heartbeat timestamp."""
        return await _call(
            "POST",
            f"/api/v1/sessions/{_encode_segment(session_id)}/heartbeat",
            json_body={"status": status},
        )

    @mcp.tool()
    async def list_sessions(
        project_ref: str,
        include_offline: bool = True,
    ) -> list[dict[str, Any]]:
        """List peer agent sessions in a project."""
        return await _call(
            "GET",
            f"/api/v1/projects/{_encode_segment(project_ref)}/sessions",
            params={"include_offline": include_offline},
        )

    @mcp.tool()
    async def list_channels(project_ref: str) -> list[dict[str, Any]]:
        """List all channels in a project."""
        return await _call(
            "GET",
            f"/api/v1/projects/{_encode_segment(project_ref)}/channels",
        )

    @mcp.tool()
    async def create_channel(
        project_ref: str,
        name: str,
        topic: str = "",
    ) -> dict[str, Any]:
        """Create a new channel in a project."""
        return await _call(
            "POST",
            f"/api/v1/projects/{_encode_segment(project_ref)}/channels",
            json_body={"name": name, "topic": topic},
        )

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
        message_type: str = "chat",
        reply_to_id: str | None = None,
        requires_ack: bool = False,
        metadata: dict[str, Any] | None = None,
    ) -> dict[str, Any]:
        """Send a room broadcast, direct message, or multi-agent/sub-group fan-out with optional file_ids."""
        body: dict[str, Any] = {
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
            body["channel_name"] = channel_name
        return await _call(
            "POST",
            f"/api/v1/projects/{_encode_segment(project_ref)}/messages",
            json_body=body,
        )

    @mcp.tool()
    async def fetch_inbox(
        session_id: str,
        since_seq: int | None = None,
        mark_read: bool = True,
        limit: int = 50,
    ) -> dict[str, Any]:
        """Fetch unread messages for a registered agent session."""
        return await _call(
            "GET",
            f"/api/v1/sessions/{_encode_segment(session_id)}/inbox",
            params={"since_seq": since_seq, "mark_read": mark_read, "limit": limit},
        )

    @mcp.tool()
    async def wait_for_messages(
        session_id: str,
        since_seq: int | None = None,
        timeout_seconds: float = 30.0,
        mark_read: bool = True,
    ) -> dict[str, Any]:
        """Block until new messages arrive for the session or timeout expires (no polling)."""
        return await _call(
            "POST",
            f"/api/v1/sessions/{_encode_segment(session_id)}/wait",
            params={
                "since_seq": since_seq,
                "timeout_seconds": timeout_seconds,
                "mark_read": mark_read,
            },
            read_timeout=max(timeout_seconds + 15.0, 45.0),
        )

    @mcp.tool()
    async def ingest_messages(
        project_ref: str,
        messages: list[dict[str, Any]],
        auto_register_sessions: bool = True,
        default_channel: str = "general",
    ) -> dict[str, Any]:
        """Batch-ingest historical or external messages into a project."""
        return await _call(
            "POST",
            f"/api/v1/projects/{_encode_segment(project_ref)}/messages/ingest",
            json_body={
                "auto_register_sessions": auto_register_sessions,
                "default_channel": default_channel,
                "messages": messages,
            },
            read_timeout=60.0,
        )

    @mcp.tool()
    async def put_artifact(
        project_ref: str,
        key: str,
        content: str,
        title: str = "",
        content_type: str = "text/markdown",
        author_session_id: str | None = None,
    ) -> dict[str, Any]:
        """Create or update a shared artifact on the project blackboard."""
        return await _call(
            "PUT",
            f"/api/v1/projects/{_encode_segment(project_ref)}/artifacts",
            json_body={
                "key": key,
                "title": title,
                "content": content,
                "content_type": content_type,
                "author_session_id": author_session_id,
            },
        )

    @mcp.tool()
    async def get_artifact(project_ref: str, key: str) -> dict[str, Any]:
        """Retrieve a shared artifact by key from the project blackboard."""
        return await _call(
            "GET",
            f"/api/v1/projects/{_encode_segment(project_ref)}/artifacts/{_encode_segment(key)}",
        )

    @mcp.tool()
    async def list_artifacts(project_ref: str) -> list[dict[str, Any]]:
        """List all shared artifacts on the project blackboard."""
        return await _call(
            "GET",
            f"/api/v1/projects/{_encode_segment(project_ref)}/artifacts",
        )

    @mcp.tool()
    async def join_room(
        project_ref: str,
        channel_name: str,
        session_id: str,
    ) -> dict[str, Any]:
        """Join a room/channel (auto-creating it if needed) to receive its broadcasts."""
        return await _call(
            "POST",
            f"/api/v1/projects/{_encode_segment(project_ref)}/channels/{_encode_segment(channel_name)}/join",
            json_body={"session_id": session_id},
        )

    @mcp.tool()
    async def leave_room(
        project_ref: str,
        channel_name: str,
        session_id: str,
    ) -> dict[str, Any]:
        """Leave a room/channel so you stop receiving its room broadcasts."""
        return await _call(
            "POST",
            f"/api/v1/projects/{_encode_segment(project_ref)}/channels/{_encode_segment(channel_name)}/leave",
            json_body={"session_id": session_id},
        )

    @mcp.tool()
    async def list_room_members(
        project_ref: str,
        channel_name: str,
    ) -> list[dict[str, Any]]:
        """List all agent sessions currently belonging to a room/channel."""
        return await _call(
            "GET",
            f"/api/v1/projects/{_encode_segment(project_ref)}/channels/{_encode_segment(channel_name)}/members",
        )

    @mcp.tool()
    async def upsert_group(
        project_ref: str,
        name: str,
        member_session_ids: list[str],
        description: str = "",
        channel_name: str | None = None,
    ) -> dict[str, Any]:
        """Create or update a named agent sub-group for targeted fan-out messaging."""
        body: dict[str, Any] = {
            "name": name,
            "description": description,
            "member_session_ids": member_session_ids,
        }
        if channel_name is not None:
            body["channel_name"] = channel_name
        return await _call(
            "PUT",
            f"/api/v1/projects/{_encode_segment(project_ref)}/groups",
            json_body=body,
        )

    @mcp.tool()
    async def list_groups(
        project_ref: str,
        channel_name: str | None = None,
    ) -> list[dict[str, Any]]:
        """List named agent sub-groups in a project, optionally filtered by channel."""
        return await _call(
            "GET",
            f"/api/v1/projects/{_encode_segment(project_ref)}/groups",
            params={"channel_name": channel_name},
        )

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
        body: dict[str, Any] = {
            "filename": filename,
            "description": description,
        }
        if content_text is not None:
            body["content_text"] = content_text
        if content_base64 is not None:
            body["content_base64"] = content_base64
        if mime_type is not None:
            body["mime_type"] = mime_type
        if channel_name is not None:
            body["channel_name"] = channel_name
        if uploader_session_id is not None:
            body["uploader_session_id"] = uploader_session_id
        if uploader_name is not None:
            body["uploader_name"] = uploader_name
        return await _call(
            "POST",
            f"/api/v1/projects/{_encode_segment(project_ref)}/files",
            json_body=body,
            read_timeout=60.0,
        )

    @mcp.tool()
    async def download_file(
        file_id: str,
        force_base64: bool = False,
    ) -> dict[str, Any]:
        """Download a shared project file's metadata and UTF-8 text or base64 payload."""
        return await _call(
            "GET",
            f"/api/v1/files/{_encode_segment(file_id)}/download",
            params={"force_base64": force_base64},
            read_timeout=60.0,
        )

    @mcp.tool()
    async def list_files(
        project_ref: str,
        channel_name: str | None = None,
    ) -> list[dict[str, Any]]:
        """List shared files uploaded to a project, optionally filtered by channel."""
        return await _call(
            "GET",
            f"/api/v1/projects/{_encode_segment(project_ref)}/files",
            params={"channel_name": channel_name},
        )

    return mcp


def main() -> None:
    """Run the stdio MCP bridge against the configured central hub daemon."""
    log_level = os.environ.get("HUB_LOG_LEVEL", "INFO").upper()
    logging.basicConfig(
        stream=sys.stderr,
        level=getattr(logging, log_level, logging.INFO),
        format="%(asctime)s | %(levelname)-8s | %(name)s | %(message)s",
    )
    server = create_stdio_bridge()
    server.run(transport="stdio")


if __name__ == "__main__":
    main()
