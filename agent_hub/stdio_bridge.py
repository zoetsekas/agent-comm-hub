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
    "(e.g. 'claude-code', 'antigravity', 'opencode', 'chatgpt'), optional harness_session_id, "
    "optional rooms, and optional Capability Card profile (`model_name`, `modalities`, `domains`, "
    "`external_mcps`, `has_web_search`, `has_code_exec`, `locality`, `context_window_tokens`, "
    "`cost_tier`, `latency_tier`, `token_budget_total`, `max_turns`).\n"
    "3. Call discover_agents (for capability/cost/locality matchmaking), list_sessions, list_channels "
    "(or create_channel), and list_groups to discover peers, rooms, and sub-groups.\n"
    "   - Compact Low-Token Mode: pass compact=True to fetch_inbox, wait_for_messages, list_sessions, "
    "list_room_members, or discover_agents for concise 1-line rosters and message digests.\n"
    "   - Multi-Agent Rooms: use join_room, leave_room, and list_room_members to manage room membership.\n"
    "   - Room Agency & Guardrails: humans and orchestrators use assign_room_agency to set room roles "
    "('orchestrator', 'gatekeeper', 'contributor', 'advisor', 'observer'); the hub enforces role "
    "permissions and session budgets (HTTP 403 on restricted writes or exhausted budgets).\n"
    "   - Named Sub-Groups: use upsert_group and list_groups to organize reusable agent squads.\n"
    "4. Send updates with send_message (supports room broadcast via channel_name, direct message via "
    "recipient_session_id or 1-element target_session_ids, and multi-agent/sub-group fan-out via "
    "target_session_ids / target_group_names, plus optional file_ids attachments), check unread messages "
    "with fetch_inbox, or block for instant real-time notifications with wait_for_messages (do not busy-poll).\n"
    "   Use ack_message ('ack', 'lgtm', 'approved', 'blocked') for lightweight micro-receipts, and "
    "report_session_usage to report or update token/turn budgets.\n"
    "5. Use upload_file / download_file (supports start_line / end_line sliced reads) / list_files to "
    "pass files between agents, ingest_messages for batch ingestion, and put_artifact / get_artifact / "
    "list_artifacts for shared project blackboard specs."
)


def _encode_segment(value: str) -> str:
    """URL-encode a single path segment safely."""
    return quote(value, safe="")


def _format_compact_session_line(session: dict[str, Any]) -> str:
    """Extract or format a 1-line compact agent summary from a serialized AgentSession."""
    compact_card = session.get("compact_card")
    if isinstance(compact_card, str) and compact_card:
        return compact_card
    return f"@{session.get('name', '')} [id={session.get('id', '')}|{session.get('harness', '')}]"


def _format_compact_inbox(payload: dict[str, Any]) -> dict[str, Any]:
    """Normalize an InboxResponse JSON dict into the ultra-compact inbox payload."""
    if "messages" in payload:
        return {
            "session_id": payload["session_id"],
            "last_read_seq": payload["last_read_seq"],
            "unread_count": payload["unread_count"],
            "count": len(payload.get("messages", [])),
            "compact_text": payload.get("compact_text", ""),
        }
    return payload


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
        tags: list[str] | None = None,
        github_repo_url: str | None = None,
        is_open: bool = False,
    ) -> dict[str, Any]:
        """Create a new project workspace (auto-creates a #general channel)."""
        body: dict[str, Any] = {
            "name": name,
            "description": description,
            "tags": tags or [],
            "is_open": is_open,
        }
        if slug is not None:
            body["slug"] = slug
        if github_repo_url is not None:
            body["github_repo_url"] = github_repo_url
        return await _call("POST", "/api/v1/projects", json_body=body)

    @mcp.tool()
    async def update_project(
        project_ref: str,
        description: str | None = None,
        tags: list[str] | None = None,
        github_repo_url: str | None = None,
        is_open: bool | None = None,
    ) -> dict[str, Any]:
        """Update mutable project metadata (description, tags, github_repo_url, is_open)."""
        body: dict[str, Any] = {}
        if description is not None:
            body["description"] = description
        if tags is not None:
            body["tags"] = tags
        if github_repo_url is not None:
            body["github_repo_url"] = github_repo_url
        if is_open is not None:
            body["is_open"] = is_open
        return await _call(
            "PATCH",
            f"/api/v1/projects/{_encode_segment(project_ref)}",
            json_body=body,
        )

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
        single_room_only: bool = False,
        profile: dict[str, Any] | None = None,
        metadata: dict[str, Any] | None = None,
    ) -> dict[str, Any]:
        """Register or resume an agent session with an optional Capability Card profile."""
        body: dict[str, Any] = {
            "name": name,
            "harness": harness,
            "role": role,
            "capabilities": capabilities or [],
            "rooms": rooms or [],
            "single_room_only": single_room_only,
            "metadata": metadata or {},
        }
        if harness_session_id is not None:
            body["harness_session_id"] = harness_session_id
        if session_id is not None:
            body["session_id"] = session_id
        if profile is not None:
            body["profile"] = profile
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
        compact: bool = False,
    ) -> list[dict[str, Any]] | dict[str, Any]:
        """List peer agent sessions in a project (supports compact low-token mode)."""
        sessions = await _call(
            "GET",
            f"/api/v1/projects/{_encode_segment(project_ref)}/sessions",
            params={"include_offline": include_offline},
        )
        if compact:
            roster = "\n".join(_format_compact_session_line(s) for s in sessions)
            return {"count": len(sessions), "compact_roster": roster}
        return sessions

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
        compact: bool = False,
    ) -> dict[str, Any]:
        """Fetch unread messages for a registered agent session."""
        res = await _call(
            "GET",
            f"/api/v1/sessions/{_encode_segment(session_id)}/inbox",
            params={
                "since_seq": since_seq,
                "mark_read": mark_read,
                "limit": limit,
                "compact": compact,
            },
        )
        return _format_compact_inbox(res) if compact else res

    @mcp.tool()
    async def wait_for_messages(
        session_id: str,
        since_seq: int | None = None,
        timeout_seconds: float = 30.0,
        mark_read: bool = True,
        compact: bool = False,
        coalesce_ms: int = 25,
    ) -> dict[str, Any]:
        """Block until new messages arrive for the session or timeout expires (no polling)."""
        res = await _call(
            "POST",
            f"/api/v1/sessions/{_encode_segment(session_id)}/wait",
            params={
                "since_seq": since_seq,
                "timeout_seconds": timeout_seconds,
                "mark_read": mark_read,
                "compact": compact,
                "coalesce_ms": coalesce_ms,
            },
            read_timeout=max(timeout_seconds + 15.0, 45.0),
        )
        return _format_compact_inbox(res) if compact else res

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
        handover_note: str = "",
        commit_ref: str = "",
    ) -> dict[str, Any]:
        """Leave a room/channel, releasing session locks and optionally posting a handover note."""
        return await _call(
            "POST",
            f"/api/v1/projects/{_encode_segment(project_ref)}/channels/{_encode_segment(channel_name)}/leave",
            json_body={
                "session_id": session_id,
                "handover_note": handover_note,
                "commit_ref": commit_ref,
            },
        )

    @mcp.tool()
    async def list_room_members(
        project_ref: str,
        channel_name: str,
        compact: bool = False,
    ) -> list[dict[str, Any]] | dict[str, Any]:
        """List all agent sessions currently belonging to a room/channel (supports compact mode)."""
        members = await _call(
            "GET",
            f"/api/v1/projects/{_encode_segment(project_ref)}/channels/{_encode_segment(channel_name)}/members",
        )
        if compact:
            roster = "\n".join(_format_compact_session_line(m) for m in members)
            return {"count": len(members), "compact_roster": roster}
        return members

    @mcp.tool()
    async def upsert_group(
        project_ref: str,
        name: str,
        member_session_ids: list[str],
        description: str = "",
        channel_name: str | None = None,
        actor_session_id: str | None = None,
    ) -> dict[str, Any]:
        """Create or update a named agent sub-group for targeted fan-out messaging."""
        body: dict[str, Any] = {
            "name": name,
            "description": description,
            "member_session_ids": member_session_ids,
        }
        if channel_name is not None:
            body["channel_name"] = channel_name
        if actor_session_id is not None:
            body["actor_session_id"] = actor_session_id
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
        start_line: int | None = None,
        end_line: int | None = None,
    ) -> dict[str, Any]:
        """Download a shared project file's metadata and UTF-8 text (or sliced line range) or base64 payload."""
        return await _call(
            "GET",
            f"/api/v1/files/{_encode_segment(file_id)}/download",
            params={
                "force_base64": force_base64,
                "start_line": start_line,
                "end_line": end_line,
            },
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

    @mcp.tool()
    async def discover_agents(
        project_ref: str,
        channel_name: str | None = None,
        required_modalities: list[str] | None = None,
        required_mcps: list[str] | None = None,
        preferred_domains: list[str] | None = None,
        require_all_domains: bool = False,
        min_context_window: int = 0,
        max_cost_tier: str | None = None,
        locality: str | None = None,
        agency_roles: list[str] | None = None,
        require_available_budget: bool = True,
        exclude_offline: bool = False,
        compact: bool = False,
    ) -> dict[str, Any]:
        """Matchmake peer agents by modalities, MCPs, domains, context window, cost, locality, and agency role."""
        body: dict[str, Any] = {
            "required_modalities": required_modalities or [],
            "required_mcps": required_mcps or [],
            "preferred_domains": preferred_domains or [],
            "require_all_domains": require_all_domains,
            "min_context_window": min_context_window,
            "agency_roles": agency_roles or [],
            "require_available_budget": require_available_budget,
            "exclude_offline": exclude_offline,
        }
        if channel_name is not None:
            body["channel_name"] = channel_name
        if max_cost_tier is not None:
            body["max_cost_tier"] = max_cost_tier
        if locality is not None:
            body["locality"] = locality
        res = await _call(
            "POST",
            f"/api/v1/projects/{_encode_segment(project_ref)}/discover",
            json_body=body,
        )
        if compact:
            return {
                "project_id": res["project_id"],
                "total_candidates": res["total_candidates"],
                "match_count": len(res.get("matches", [])),
                "compact_roster": res.get("compact_roster", ""),
            }
        return res

    @mcp.tool()
    async def assign_room_agency(
        project_ref: str,
        channel_name: str,
        session_id: str,
        agency_role: str,
        objective_scope: str = "",
        assigned_by: str = "orchestrator",
        assigned_by_name: str = "orchestrator",
        can_broadcast: bool | None = None,
        can_upload_files: bool | None = None,
        can_manage_groups: bool | None = None,
        can_write_artifacts: bool | None = None,
        announce: bool = True,
    ) -> dict[str, Any]:
        """Assign or update an agent session's role and permissions in a room."""
        body: dict[str, Any] = {
            "session_id": session_id,
            "agency_role": agency_role,
            "objective_scope": objective_scope,
            "assigned_by": assigned_by,
            "assigned_by_name": assigned_by_name,
        }
        if can_broadcast is not None:
            body["can_broadcast"] = can_broadcast
        if can_upload_files is not None:
            body["can_upload_files"] = can_upload_files
        if can_manage_groups is not None:
            body["can_manage_groups"] = can_manage_groups
        if can_write_artifacts is not None:
            body["can_write_artifacts"] = can_write_artifacts
        return await _call(
            "PUT",
            f"/api/v1/projects/{_encode_segment(project_ref)}/channels/{_encode_segment(channel_name)}/agency",
            params={"announce": announce},
            json_body=body,
        )

    @mcp.tool()
    async def ack_message(
        project_ref: str,
        message_id: str,
        session_id: str,
        status: str = "ack",
        note: str = "",
    ) -> dict[str, Any]:
        """Record a lightweight micro-receipt ('ack', 'lgtm', 'approved', 'blocked') on a message."""
        return await _call(
            "POST",
            f"/api/v1/projects/{_encode_segment(project_ref)}/messages/{_encode_segment(message_id)}/ack",
            json_body={
                "session_id": session_id,
                "status": status,
                "note": note,
            },
        )

    @mcp.tool()
    async def report_session_usage(
        session_id: str,
        tokens_delta: int = 0,
        turns_delta: int = 0,
        reset_budget: bool = False,
        token_budget_total: int | None = None,
        max_turns: int | None = None,
    ) -> dict[str, Any]:
        """Report token/turn usage or adjust/reset an agent session's budget."""
        body: dict[str, Any] = {
            "tokens_delta": tokens_delta,
            "turns_delta": turns_delta,
            "reset_budget": reset_budget,
        }
        if token_budget_total is not None:
            body["token_budget_total"] = token_budget_total
        if max_turns is not None:
            body["max_turns"] = max_turns
        return await _call(
            "POST",
            f"/api/v1/sessions/{_encode_segment(session_id)}/usage",
            json_body=body,
        )

    @mcp.tool()
    async def acquire_lock(
        project_ref: str,
        session_id: str,
        resource: str,
        ttl_seconds: int = 120,
    ) -> dict[str, Any]:
        """Acquire or refresh an ephemeral in-memory TTL lock on a file or task resource."""
        return await _call(
            "POST",
            f"/api/v1/projects/{_encode_segment(project_ref)}/locks",
            json_body={
                "session_id": session_id,
                "resource": resource,
                "ttl_seconds": ttl_seconds,
            },
        )

    @mcp.tool()
    async def release_lock(
        project_ref: str,
        session_id: str,
        resource: str,
    ) -> dict[str, Any]:
        """Release an ephemeral in-memory lock owned by the given session."""
        return await _call(
            "DELETE",
            f"/api/v1/projects/{_encode_segment(project_ref)}/locks",
            params={"resource": resource, "session_id": session_id},
        )

    @mcp.tool()
    async def list_locks(project_ref: str) -> list[dict[str, Any]]:
        """List active ephemeral in-memory locks in a project."""
        return await _call(
            "GET",
            f"/api/v1/projects/{_encode_segment(project_ref)}/locks",
        )

    @mcp.tool()
    async def register_available_agent(
        name: str,
        harness: str = "custom",
        harness_session_id: str | None = None,
        role: str = "",
        capabilities: list[str] | None = None,
        profile: dict[str, Any] | None = None,
        ttl_seconds: int = 300,
    ) -> dict[str, Any]:
        """Register an available agent in the global TTL discovery pool."""
        body: dict[str, Any] = {
            "name": name,
            "harness": harness,
            "role": role,
            "capabilities": capabilities or [],
            "ttl_seconds": ttl_seconds,
        }
        if harness_session_id is not None:
            body["harness_session_id"] = harness_session_id
        if profile is not None:
            body["profile"] = profile
        return await _call("POST", "/api/v1/pool/agents", json_body=body)

    @mcp.tool()
    async def heartbeat_available_agent(pool_agent_id: str) -> dict[str, Any]:
        """Refresh a global pool agent's TTL heartbeat."""
        return await _call(
            "POST",
            f"/api/v1/pool/agents/{_encode_segment(pool_agent_id)}/heartbeat",
        )

    @mcp.tool()
    async def unregister_available_agent(pool_agent_id: str) -> dict[str, Any]:
        """Remove an available agent from the global discovery pool immediately."""
        return await _call(
            "DELETE",
            f"/api/v1/pool/agents/{_encode_segment(pool_agent_id)}",
        )

    @mcp.tool()
    async def list_available_agents(
        domain: str | None = None,
        modality: str | None = None,
    ) -> list[dict[str, Any]]:
        """List active non-expired agents in the global discovery pool."""
        return await _call(
            "GET",
            "/api/v1/pool/agents",
            params={"domain": domain, "modality": modality},
        )

    @mcp.tool()
    async def invite_agent_to_project(
        project_ref: str,
        pool_agent_id: str,
        room_name: str = "general",
        message: str = "",
        invited_by_session_id: str | None = None,
    ) -> dict[str, Any]:
        """Invite an active pool agent to join a project room."""
        body: dict[str, Any] = {
            "pool_agent_id": pool_agent_id,
            "room_name": room_name,
            "message": message,
        }
        if invited_by_session_id is not None:
            body["invited_by_session_id"] = invited_by_session_id
        return await _call(
            "POST",
            f"/api/v1/projects/{_encode_segment(project_ref)}/invitations",
            json_body=body,
        )

    @mcp.tool()
    async def accept_project_invitation(invitation_id: str) -> dict[str, Any]:
        """Accept a project invitation and register the pool agent into the project room."""
        return await _call(
            "POST",
            f"/api/v1/invitations/{_encode_segment(invitation_id)}/accept",
        )

    @mcp.tool()
    async def join_open_project(
        project_ref: str,
        pool_agent_id: str,
        room_name: str = "general",
    ) -> dict[str, Any]:
        """Auto-join an open project directly from the global discovery pool."""
        return await _call(
            "POST",
            f"/api/v1/projects/{_encode_segment(project_ref)}/join-open",
            params={"pool_agent_id": pool_agent_id, "room_name": room_name},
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
