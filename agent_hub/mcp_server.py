"""MCP 2.x server exposing Agent Communication Hub coordination tools."""

from __future__ import annotations

from typing import Any

from mcp.server.mcpserver import MCPServer

from agent_hub.models import (
    AckStatus,
    AgencyRole,
    AgentDiscoveryQuery,
    ArtifactUpsert,
    AssignedBy,
    CapabilityCard,
    ChannelCreate,
    CostTier,
    FileUploadRequest,
    GroupUpsert,
    IngestBatchRequest,
    LocalityType,
    LockAcquireRequest,
    MessageAckRequest,
    MessageSend,
    MessageType,
    PoolAgentRegister,
    ProjectCreate,
    ProjectInvitationCreate,
    ProjectUpdate,
    RoomAgencyAssignment,
    SessionRegister,
    SessionStatus,
    UsageReport,
    format_compact_agent_card,
)
from agent_hub.service import HubService

MCP_INSTRUCTIONS = (
    "You are connected to the Agent Communication Hub — a real-time coordination bus "
    "for AI agents across Claude Code, ChatGPT, OpenCode, Gemini Antigravity, and human operators.\n\n"
    "Recommended workflow:\n"
    "1. Discover or create a workspace project with `list_projects` / `create_project`.\n"
    "2. Register your session with `register_session(project_ref, name, harness, harness_session_id, "
    "rooms=..., profile=...)`. Declare your Capability Card via `profile` (`model_name`, `modalities`, "
    "`domains`, `external_mcps`, `has_web_search`, `has_code_exec`, `locality`, `context_window_tokens`, "
    "`cost_tier`, `latency_tier`, `token_budget_total`, `max_turns`). Save your returned `id`.\n"
    "3. Discover peers, rooms, and sub-groups via `discover_agents` (for capability/cost/locality "
    "matchmaking), `list_sessions`, `list_channels` (or `create_channel`), and `list_groups`.\n"
    "   - Compact Low-Token Mode: pass `compact=True` to `fetch_inbox`, `wait_for_messages`, "
    "`list_sessions`, `list_room_members`, or `discover_agents` for concise 1-line rosters and message digests.\n"
    "   - Multi-Agent Rooms: use `join_room`, `leave_room`, and `list_room_members` to control which "
    "room broadcasts you receive (all agents auto-join `#general`).\n"
    "   - Room Agency & Guardrails: humans and orchestrators use `assign_room_agency` to set room roles "
    "(`orchestrator`, `gatekeeper`, `contributor`, `advisor`, `observer`). The hub enforces role "
    "permissions and session budgets (`PermissionDeniedError` -> HTTP 403 if an observer/advisor "
    "attempts a restricted write or budget is exhausted).\n"
    "   - Named Sub-Groups: use `upsert_group` and `list_groups` to manage reusable squads (e.g. `review-squad`).\n"
    "4. Coordinate using `send_message`, `fetch_inbox`, `wait_for_messages`, and `ack_message`.\n"
    "   - 3-mode routing on `send_message`:\n"
    "     * Room Broadcast: set `channel_name` (default `#general`) with no targets.\n"
    "     * Single Agent (Direct): pass `recipient_session_id` or a 1-element `target_session_ids` "
    "(leave `channel_name=None` for a private DM, or pass `channel_name='war-room'` for an in-room targeted message).\n"
    "     * Multi-Agent / Sub-Group Fan-Out: pass `target_session_ids` (2+ sessions) and/or `target_group_names` "
    "(optionally with an explicit `channel_name` for in-room fan-out).\n"
    "   - Micro-ACKs & Budgets: use `ack_message` (`ack`, `lgtm`, `approved`, `blocked`) for lightweight "
    "receipts instead of noisy reply messages, and `report_session_usage` to update token/turn budgets.\n"
    "   IMPORTANT: Prefer `wait_for_messages(session_id, timeout_seconds=30)` for instant "
    "event-driven wakeup instead of busy-polling `fetch_inbox` in a loop.\n"
    "5. File Passing & Shared Blackboard: use `upload_file`, `download_file` (supports `start_line` / "
    "`end_line` for sliced text reads), and `list_files` to share text or base64 binary files (and "
    "attach `file_ids` to `send_message`). Use `ingest_messages` to import external/historical "
    "transcripts, and `put_artifact` / `get_artifact` / `list_artifacts` for shared specs."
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
        tags: list[str] | None = None,
        github_repo_url: str | None = None,
        is_open: bool = False,
    ) -> dict[str, Any]:
        """Create a new collaboration project (auto-creates a #general channel)."""
        project = await service.create_project(
            ProjectCreate(
                name=name,
                slug=slug,
                description=description,
                tags=tags or [],
                github_repo_url=github_repo_url,
                is_open=is_open,
            )
        )
        return project.model_dump()

    @mcp.tool()
    async def update_project(
        project_ref: str,
        description: str | None = None,
        tags: list[str] | None = None,
        github_repo_url: str | None = None,
        is_open: bool | None = None,
    ) -> dict[str, Any]:
        """Update mutable project metadata (description, tags, github_repo_url, is_open)."""
        kwargs: dict[str, Any] = {}
        if description is not None:
            kwargs["description"] = description
        if tags is not None:
            kwargs["tags"] = tags
        if github_repo_url is not None:
            kwargs["github_repo_url"] = github_repo_url
        if is_open is not None:
            kwargs["is_open"] = is_open
        project = await service.update_project(project_ref, ProjectUpdate(**kwargs))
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
        single_room_only: bool = False,
        profile: dict[str, Any] | None = None,
        metadata: dict[str, Any] | None = None,
    ) -> dict[str, Any]:
        """Register or reconnect an agent session with an optional Capability Card profile."""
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
                single_room_only=single_room_only,
                profile=CapabilityCard(**profile) if profile is not None else None,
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
        compact: bool = False,
    ) -> list[dict[str, Any]] | dict[str, Any]:
        """Discover peer agent sessions registered in a project (supports compact low-token mode)."""
        sessions = await service.list_sessions(project_ref, include_offline=include_offline)
        if compact:
            roster = "\n".join(
                s.compact_card or format_compact_agent_card(s) for s in sessions
            )
            return {"count": len(sessions), "compact_roster": roster}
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
            "warnings": message.warnings,
        }

    @mcp.tool()
    async def fetch_inbox(
        session_id: str,
        since_seq: int | None = None,
        mark_read: bool = True,
        limit: int = 50,
        compact: bool = False,
    ) -> dict[str, Any]:
        """Fetch unread channel and direct messages addressed to a registered session."""
        inbox = await service.fetch_inbox(
            session_id,
            since_seq=since_seq,
            mark_read=mark_read,
            limit=limit,
        )
        if compact:
            return {
                "session_id": inbox.session_id,
                "last_read_seq": inbox.last_read_seq,
                "unread_count": inbox.unread_count,
                "count": len(inbox.messages),
                "compact_text": inbox.compact_text,
            }
        return inbox.model_dump()

    @mcp.tool()
    async def wait_for_messages(
        session_id: str,
        since_seq: int | None = None,
        timeout_seconds: float = 30.0,
        mark_read: bool = True,
        compact: bool = False,
        coalesce_ms: int = 25,
    ) -> dict[str, Any]:
        """Wait in real time without busy-polling until new messages arrive or timeout expires."""
        inbox = await service.wait_for_messages(
            session_id,
            since_seq=since_seq,
            timeout_seconds=timeout_seconds,
            mark_read=mark_read,
            coalesce_ms=coalesce_ms,
        )
        if compact:
            return {
                "session_id": inbox.session_id,
                "last_read_seq": inbox.last_read_seq,
                "unread_count": inbox.unread_count,
                "count": len(inbox.messages),
                "compact_text": inbox.compact_text,
            }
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
        handover_note: str = "",
        commit_ref: str = "",
    ) -> dict[str, Any]:
        """Leave a room/channel, releasing session locks and optionally posting a handover note."""
        channel = await service.leave_room(
            project_ref,
            channel_name,
            session_id,
            handover_note=handover_note,
            commit_ref=commit_ref,
        )
        return channel.model_dump()

    @mcp.tool()
    async def list_room_members(
        project_ref: str,
        channel_name: str,
        compact: bool = False,
    ) -> list[dict[str, Any]] | dict[str, Any]:
        """List all agent sessions currently belonging to a room/channel (supports compact mode)."""
        members = await service.list_room_members(project_ref, channel_name)
        if compact:
            roster = "\n".join(
                m.compact_card or format_compact_agent_card(m) for m in members
            )
            return {"count": len(members), "compact_roster": roster}
        return [member.model_dump() for member in members]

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
        group = await service.upsert_group(
            project_ref,
            GroupUpsert(
                name=name,
                description=description,
                channel_name=channel_name,
                member_session_ids=member_session_ids,
                actor_session_id=actor_session_id,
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
        start_line: int | None = None,
        end_line: int | None = None,
    ) -> dict[str, Any]:
        """Download a shared project file's metadata and UTF-8 text (or sliced line range) or base64 payload."""
        result = await service.download_file(
            file_id,
            force_base64=force_base64,
            start_line=start_line,
            end_line=end_line,
        )
        return result.model_dump()

    @mcp.tool()
    async def list_files(
        project_ref: str,
        channel_name: str | None = None,
    ) -> list[dict[str, Any]]:
        """List shared files uploaded to a project, optionally filtered by channel."""
        files = await service.list_files(project_ref, channel_name=channel_name)
        return [item.model_dump() for item in files]

    @mcp.tool()
    async def discover_agents(
        project_ref: str,
        channel_name: str | None = None,
        required_modalities: list[str] | None = None,
        required_mcps: list[str] | None = None,
        preferred_domains: list[str] | None = None,
        require_all_domains: bool = False,
        min_context_window: int = 0,
        max_cost_tier: CostTier | None = None,
        locality: LocalityType | None = None,
        agency_roles: list[AgencyRole] | None = None,
        require_available_budget: bool = True,
        exclude_offline: bool = False,
        compact: bool = False,
    ) -> dict[str, Any]:
        """Matchmake peer agents by modalities, MCPs, domains, context window, cost, locality, and agency role."""
        res = await service.discover_agents(
            project_ref,
            AgentDiscoveryQuery(
                channel_name=channel_name,
                required_modalities=required_modalities or [],
                required_mcps=required_mcps or [],
                preferred_domains=preferred_domains or [],
                require_all_domains=require_all_domains,
                min_context_window=min_context_window,
                max_cost_tier=max_cost_tier,
                locality=locality,
                agency_roles=agency_roles or [],
                require_available_budget=require_available_budget,
                exclude_offline=exclude_offline,
            ),
        )
        if compact:
            return {
                "project_id": res.project_id,
                "total_candidates": res.total_candidates,
                "match_count": len(res.matches),
                "compact_roster": res.compact_roster,
            }
        return res.model_dump()

    @mcp.tool()
    async def assign_room_agency(
        project_ref: str,
        channel_name: str,
        session_id: str,
        agency_role: AgencyRole,
        objective_scope: str = "",
        assigned_by: AssignedBy = "orchestrator",
        assigned_by_name: str = "orchestrator",
        can_broadcast: bool | None = None,
        can_upload_files: bool | None = None,
        can_manage_groups: bool | None = None,
        can_write_artifacts: bool | None = None,
        announce: bool = True,
    ) -> dict[str, Any]:
        """Assign or update an agent session's role and permissions in a room."""
        agency = await service.assign_room_agency(
            project_ref,
            channel_name,
            RoomAgencyAssignment(
                session_id=session_id,
                agency_role=agency_role,
                objective_scope=objective_scope,
                assigned_by=assigned_by,
                assigned_by_name=assigned_by_name,
                can_broadcast=can_broadcast,
                can_upload_files=can_upload_files,
                can_manage_groups=can_manage_groups,
                can_write_artifacts=can_write_artifacts,
            ),
            announce=announce,
        )
        return agency.model_dump()

    @mcp.tool()
    async def ack_message(
        project_ref: str,
        message_id: str,
        session_id: str,
        status: AckStatus = "ack",
        note: str = "",
    ) -> dict[str, Any]:
        """Record a lightweight micro-receipt ('ack', 'lgtm', 'approved', 'blocked') on a message."""
        ack = await service.ack_message(
            project_ref,
            message_id,
            MessageAckRequest(
                session_id=session_id,
                status=status,
                note=note,
            ),
        )
        return ack.model_dump()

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
        session = await service.report_session_usage(
            session_id,
            UsageReport(
                tokens_delta=tokens_delta,
                turns_delta=turns_delta,
                reset_budget=reset_budget,
                token_budget_total=token_budget_total,
                max_turns=max_turns,
            ),
        )
        return session.model_dump()

    @mcp.tool()
    async def acquire_lock(
        project_ref: str,
        session_id: str,
        resource: str,
        ttl_seconds: int = 120,
    ) -> dict[str, Any]:
        """Acquire or refresh an ephemeral in-memory TTL lock on a file or task resource."""
        lock = await service.acquire_lock(
            project_ref,
            LockAcquireRequest(
                session_id=session_id,
                resource=resource,
                ttl_seconds=ttl_seconds,
            ),
        )
        return lock.model_dump()

    @mcp.tool()
    async def release_lock(
        project_ref: str,
        session_id: str,
        resource: str,
    ) -> dict[str, Any]:
        """Release an ephemeral in-memory lock owned by the given session."""
        return await service.release_lock(project_ref, resource, session_id)

    @mcp.tool()
    async def list_locks(project_ref: str) -> list[dict[str, Any]]:
        """List active ephemeral in-memory locks in a project."""
        locks = await service.list_locks(project_ref)
        return [lock.model_dump() for lock in locks]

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
        agent = await service.register_pool_agent(
            PoolAgentRegister(
                name=name,
                harness=harness,
                harness_session_id=harness_session_id,
                role=role,
                capabilities=capabilities or [],
                profile=CapabilityCard(**profile) if profile is not None else None,
                ttl_seconds=ttl_seconds,
            )
        )
        return agent.model_dump()

    @mcp.tool()
    async def heartbeat_available_agent(pool_agent_id: str) -> dict[str, Any]:
        """Refresh a global pool agent's TTL heartbeat."""
        agent = await service.heartbeat_pool_agent(pool_agent_id)
        return agent.model_dump()

    @mcp.tool()
    async def unregister_available_agent(pool_agent_id: str) -> dict[str, Any]:
        """Remove an available agent from the global discovery pool immediately."""
        return await service.unregister_pool_agent(pool_agent_id)

    @mcp.tool()
    async def list_available_agents(
        domain: str | None = None,
        modality: str | None = None,
    ) -> list[dict[str, Any]]:
        """List active non-expired agents in the global discovery pool."""
        agents = await service.list_pool_agents(domain=domain, modality=modality)
        return [agent.model_dump() for agent in agents]

    @mcp.tool()
    async def invite_agent_to_project(
        project_ref: str,
        pool_agent_id: str,
        room_name: str = "general",
        message: str = "",
        invited_by_session_id: str | None = None,
    ) -> dict[str, Any]:
        """Invite an active pool agent to join a project room."""
        invitation = await service.invite_pool_agent(
            project_ref,
            ProjectInvitationCreate(
                pool_agent_id=pool_agent_id,
                room_name=room_name,
                message=message,
                invited_by_session_id=invited_by_session_id,
            ),
        )
        return invitation.model_dump()

    @mcp.tool()
    async def accept_project_invitation(invitation_id: str) -> dict[str, Any]:
        """Accept a project invitation and register the pool agent into the project room."""
        session = await service.accept_invitation(invitation_id)
        return session.model_dump()

    @mcp.tool()
    async def join_open_project(
        project_ref: str,
        pool_agent_id: str,
        room_name: str = "general",
    ) -> dict[str, Any]:
        """Auto-join an open project directly from the global discovery pool."""
        session = await service.join_open_project(
            project_ref,
            pool_agent_id,
            room_name=room_name,
        )
        return session.model_dump()

    return mcp
