"""Service orchestration layer combining HubStorage and EventBroker."""

from __future__ import annotations

import asyncio
import base64
import binascii
import logging
import time
from datetime import UTC, datetime, timedelta
from pathlib import Path
from typing import Any, Literal

from agent_hub.broker import EventBroker, RedisEventBroker
from agent_hub.config import HubSettings
from agent_hub.models import (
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
    FileDownloadResponse,
    FileUploadRequest,
    GroupUpsert,
    HubEvent,
    InboxResponse,
    IngestBatchRequest,
    IngestBatchResponse,
    LockAcquireRequest,
    Message,
    MessageAck,
    MessageAckRequest,
    MessageSend,
    NotFoundError,
    PermissionDeniedError,
    PoolAgent,
    PoolAgentRegister,
    Project,
    ProjectCreate,
    ProjectFile,
    ProjectInvitation,
    ProjectInvitationCreate,
    ProjectMember,
    ProjectUpdate,
    ResourceLock,
    RoomAgency,
    RoomAgencyAssignment,
    SessionRegister,
    SessionStatus,
    UsageReport,
    User,
    UserToken,
    UserTokenCreated,
    ValidationError,
    generate_id,
    slugify,
)
from agent_hub.postgres_storage import PostgresStorage
from agent_hub.storage import HubStorage

logger = logging.getLogger(__name__)


class HubService:
    """High-level async API for project, session, message, and artifact coordination."""

    def __init__(self, settings: HubSettings) -> None:
        self.settings = settings
        self.storage: HubStorage | PostgresStorage = (
            PostgresStorage(
                settings.database_url,
                files_dir=settings.files_dir,
                max_file_size_bytes=settings.max_file_size_bytes,
            )
            if settings.database_url
            else HubStorage(
                settings.db_path,
                files_dir=settings.files_dir,
                max_file_size_bytes=settings.max_file_size_bytes,
            )
        )
        self.broker: EventBroker = (
            RedisEventBroker(settings.redis_url)
            if settings.redis_url
            else EventBroker()
        )
        self._locks: dict[tuple[str, str], tuple[ResourceLock, float]] = {}
        self._pool_agents: dict[str, tuple[PoolAgent, float]] = {}
        self._invitations: dict[str, ProjectInvitation] = {}
        self._session_to_pool: dict[str, str] = {}

    async def startup(self) -> None:
        """Prepare storage directories and initialize the database backend."""
        if isinstance(self.storage, HubStorage):
            self.settings.ensure_db_dir()
        self.settings.ensure_files_dir()
        await self.storage.initialize()
        if isinstance(self.broker, RedisEventBroker):
            await self.broker.start()
        logger.info("HubService started")

    async def shutdown(self) -> None:
        """Shut down broker and storage cleanly."""
        if isinstance(self.broker, RedisEventBroker):
            await self.broker.stop()
        await self.storage.close()
        logger.info("HubService stopped")

    async def create_project(self, payload: ProjectCreate) -> Project:
        """Create a project with default #general channel and publish ``project.created``."""
        project, _general_channel = await self.storage.create_project(payload)
        self.broker.publish(
            HubEvent(
                event_type="project.created",
                project_id=project.id,
                data=project.model_dump(),
            )
        )
        logger.info("Created project %s (%s)", project.slug, project.id)
        return project

    async def list_projects(self) -> list[Project]:
        """List all projects with live agent and message counts."""
        return await self.storage.list_projects()

    async def get_project(self, project_ref: str) -> Project:
        """Resolve a project by ID or slug."""
        return await self.storage.resolve_project(project_ref)

    async def update_project(self, project_ref: str, payload: ProjectUpdate) -> Project:
        """Update project metadata and publish ``project.updated``."""
        project = await self.storage.update_project(project_ref, payload)
        self.broker.publish(
            HubEvent(
                event_type="project.updated",
                project_id=project.id,
                data=project.model_dump(),
            )
        )
        logger.info("Updated project %s (%s)", project.slug, project.id)
        return project

    async def create_channel(self, project_ref: str, payload: ChannelCreate) -> Channel:
        """Create a channel in a project and publish ``channel.created``."""
        channel = await self.storage.create_channel(project_ref, payload)
        self.broker.publish(
            HubEvent(
                event_type="channel.created",
                project_id=channel.project_id,
                data=channel.model_dump(),
            )
        )
        logger.info("Created channel #%s in project %s", channel.name, channel.project_id)
        return channel

    async def list_channels(self, project_ref: str) -> list[Channel]:
        """List all channels in a project."""
        return await self.storage.list_channels(project_ref)

    async def join_room(
        self,
        project_ref: str,
        channel_name: str,
        session_id: str,
    ) -> Channel:
        """Add an agent session to a project room and publish ``channel.updated``."""
        channel = await self.storage.join_room(project_ref, channel_name, session_id)
        self.broker.publish(
            HubEvent(
                event_type="channel.updated",
                project_id=channel.project_id,
                data=channel.model_dump(),
            )
        )
        return channel

    async def leave_room(
        self,
        project_ref: str,
        channel_name: str,
        session_id: str,
        handover_note: str = "",
        commit_ref: str = "",
    ) -> Channel:
        """Release session locks, optionally post a handover message, and remove the session from a room."""
        project = await self.storage.resolve_project(project_ref)
        clean_note = handover_note.strip()
        clean_ref = commit_ref.strip()
        normalized_channel = slugify(channel_name)

        self._prune_expired_locks()
        keys_to_release = [
            key
            for key, (lock, _expiry) in self._locks.items()
            if key[0] == project.id and lock.owner_session_id == session_id
        ]
        for key in keys_to_release:
            del self._locks[key]

        if clean_note or clean_ref:
            content = (
                f"Graceful handover before leaving #{normalized_channel}: {clean_note}"
                + (f" [commit/ref: {clean_ref}]" if clean_ref else "")
            )
            await self.send_message(
                project_ref,
                MessageSend(
                    sender_session_id=session_id,
                    channel_name=normalized_channel,
                    message_type="handoff",
                    requires_ack=True,
                    content=content,
                ),
            )

        channel = await self.storage.leave_room(project_ref, channel_name, session_id)
        pool_agent_id = self._session_to_pool.get(session_id)
        if pool_agent_id is not None:
            self._prune_expired_pool_agents()
            entry = self._pool_agents.get(pool_agent_id)
            if entry is not None:
                pool_agent, expiry = entry
                updated_projects = [
                    pid for pid in pool_agent.active_project_ids if pid != project.id
                ]
                self._pool_agents[pool_agent_id] = (
                    pool_agent.model_copy(
                        update={
                            "active_project_ids": updated_projects,
                            "status": self._pool_status_for(
                                updated_projects, pool_agent.max_concurrent_projects
                            ),
                        }
                    ),
                    expiry,
                )
        self.broker.publish(
            HubEvent(
                event_type="channel.updated",
                project_id=channel.project_id,
                data=channel.model_dump(),
            )
        )
        return channel

    async def list_room_members(
        self,
        project_ref: str,
        channel_name: str,
    ) -> list[AgentSession]:
        """List sessions currently joined to a project room."""
        return await self.storage.list_room_members(project_ref, channel_name)

    async def upsert_group(
        self,
        project_ref: str,
        payload: GroupUpsert,
    ) -> AgentGroup:
        """Create or update a named agent sub-group and publish ``group.updated``."""
        group = await self.storage.upsert_group(project_ref, payload)
        self.broker.publish(
            HubEvent(
                event_type="group.updated",
                project_id=group.project_id,
                data=group.model_dump(),
            )
        )
        return group

    async def list_groups(
        self,
        project_ref: str,
        channel_name: str | None = None,
    ) -> list[AgentGroup]:
        """List named agent sub-groups in a project."""
        return await self.storage.list_groups(project_ref, channel_name=channel_name)

    async def get_group(self, project_ref: str, group_ref: str) -> AgentGroup:
        """Retrieve a single agent sub-group by ID or name."""
        return await self.storage.get_group(project_ref, group_ref)

    async def upload_file(
        self,
        project_ref: str,
        payload: FileUploadRequest,
    ) -> ProjectFile:
        """Decode text or base64 upload payload and persist it to project storage."""
        if payload.content_base64 is not None:
            compact_b64 = "".join(payload.content_base64.split())
            try:
                data = base64.b64decode(compact_b64, validate=True)
            except (ValueError, binascii.Error) as exc:
                raise ValidationError("Invalid base64 content in file upload") from exc
        else:
            assert payload.content_text is not None
            data = payload.content_text.encode("utf-8")

        return await self.upload_file_bytes(
            project_ref=project_ref,
            filename=payload.filename,
            data=data,
            mime_type=payload.mime_type,
            description=payload.description,
            channel_name=payload.channel_name,
            uploader_session_id=payload.uploader_session_id,
            uploader_name=payload.uploader_name,
        )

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
        """Persist raw file bytes in project storage and publish ``file.uploaded``."""
        project_file = await self.storage.upload_file_bytes(
            project_ref=project_ref,
            filename=filename,
            data=data,
            mime_type=mime_type,
            description=description,
            channel_name=channel_name,
            uploader_session_id=uploader_session_id,
            uploader_name=uploader_name,
        )
        self.broker.publish(
            HubEvent(
                event_type="file.uploaded",
                project_id=project_file.project_id,
                data=project_file.model_dump(),
            )
        )
        return project_file

    async def list_files(
        self,
        project_ref: str,
        channel_name: str | None = None,
    ) -> list[ProjectFile]:
        """List uploaded files in a project."""
        return await self.storage.list_files(project_ref, channel_name=channel_name)

    async def get_file(self, file_id: str) -> tuple[ProjectFile, Path]:
        """Fetch file metadata and on-disk path."""
        return await self.storage.get_file(file_id)

    async def download_file(
        self,
        file_id: str,
        force_base64: bool = False,
        start_line: int | None = None,
        end_line: int | None = None,
    ) -> FileDownloadResponse:
        """Read and return file contents as UTF-8 text (optionally line-sliced) or base64."""
        return await self.storage.download_file(
            file_id,
            force_base64=force_base64,
            start_line=start_line,
            end_line=end_line,
        )

    async def register_session(
        self,
        project_ref: str,
        payload: SessionRegister,
    ) -> AgentSession:
        """Register or reconnect an agent session and publish ``session.updated``."""
        session = await self.storage.register_session(project_ref, payload)
        self.broker.publish(
            HubEvent(
                event_type="session.updated",
                project_id=session.project_id,
                data=session.model_dump(),
            )
        )
        logger.info(
            "Registered session %s (%s/%s) in project %s",
            session.id,
            session.name,
            session.harness,
            session.project_id,
        )
        return session

    async def heartbeat_session(
        self,
        session_id: str,
        status: SessionStatus = "online",
    ) -> AgentSession:
        """Update session status and publish ``session.updated``."""
        session = await self.storage.heartbeat_session(session_id, status=status)
        self.broker.publish(
            HubEvent(
                event_type="session.updated",
                project_id=session.project_id,
                data=session.model_dump(),
            )
        )
        return session

    async def get_session(self, session_id: str) -> AgentSession:
        """Get an agent session by ID."""
        return await self.storage.get_session(session_id)

    async def list_sessions(
        self,
        project_ref: str,
        include_offline: bool = True,
    ) -> list[AgentSession]:
        """List agent sessions in a project."""
        return await self.storage.list_sessions(project_ref, include_offline=include_offline)

    async def send_message(
        self,
        project_ref: str,
        payload: MessageSend,
    ) -> tuple[Message, int]:
        """Send a message, auto-creating channels if needed, and broadcast events."""
        message, unread_count, created_channel = await self.storage.send_message(
            project_ref, payload
        )
        if payload.sender_session_id is not None:
            sender_session = await self.storage.get_session(payload.sender_session_id)
            profile = sender_session.profile
            low_turns = profile.turns_remaining == 1
            low_tokens = (
                profile.token_budget_remaining is not None
                and bool(profile.token_budget_total)
                and profile.token_budget_remaining <= profile.token_budget_total * 0.15
            )
            if low_turns or low_tokens:
                budget_warning = (
                    "Budget nearly exhausted: commit work, upload artifacts, "
                    "and call leave_room(handover_note=...) to hand over to project admin."
                )
                if budget_warning not in message.warnings:
                    message.warnings.append(budget_warning)
        if created_channel is not None:
            self.broker.publish(
                HubEvent(
                    event_type="channel.created",
                    project_id=created_channel.project_id,
                    data=created_channel.model_dump(),
                )
            )
        self.broker.publish(
            HubEvent(
                event_type="message.created",
                project_id=message.project_id,
                seq=message.seq,
                data=message.model_dump(),
            )
        )
        return message, unread_count

    async def ingest_messages(
        self,
        project_ref: str,
        batch: IngestBatchRequest,
    ) -> IngestBatchResponse:
        """Ingest a batch of messages and publish created session/channel/message events."""
        response, created_channels = await self.storage.ingest_messages(project_ref, batch)

        for channel in created_channels:
            self.broker.publish(
                HubEvent(
                    event_type="channel.created",
                    project_id=channel.project_id,
                    data=channel.model_dump(),
                )
            )
        for session in response.created_sessions:
            self.broker.publish(
                HubEvent(
                    event_type="session.updated",
                    project_id=session.project_id,
                    data=session.model_dump(),
                )
            )
        for message in response.messages:
            self.broker.publish(
                HubEvent(
                    event_type="message.created",
                    project_id=message.project_id,
                    seq=message.seq,
                    data=message.model_dump(),
                )
            )

        logger.info(
            "Ingested %d messages (%d new sessions) into %s",
            response.ingested_count,
            len(response.created_sessions),
            project_ref,
        )
        return response

    async def list_messages(
        self,
        project_ref: str,
        channel_name: str | None = None,
        session_id: str | None = None,
        since_seq: int = 0,
        limit: int = 100,
    ) -> list[Message]:
        """List messages in a project filtered by channel, session, or sequence."""
        return await self.storage.list_messages(
            project_ref=project_ref,
            channel_name=channel_name,
            session_id=session_id,
            since_seq=since_seq,
            limit=limit,
        )

    async def fetch_inbox(
        self,
        session_id: str,
        since_seq: int | None = None,
        mark_read: bool = True,
        limit: int = 50,
    ) -> InboxResponse:
        """Fetch messages visible to a session after ``since_seq`` (or ``last_read_seq``)."""
        return await self.storage.fetch_inbox(
            session_id=session_id,
            since_seq=since_seq,
            mark_read=mark_read,
            limit=limit,
        )

    async def wait_for_messages(
        self,
        session_id: str,
        since_seq: int | None = None,
        timeout_seconds: float = 30.0,
        mark_read: bool = True,
        coalesce_ms: int = 25,
    ) -> InboxResponse:
        """Block without DB polling until a relevant message arrives or timeout expires."""
        session = await self.storage.get_session(session_id)
        clamped_timeout = max(0.0, min(float(timeout_seconds), self.settings.max_wait_timeout))

        # Subscribe BEFORE the initial DB check so messages arriving between
        # fetch_inbox() and awaiting the queue cannot be missed.
        async with self.broker.subscribe(project_id=session.project_id) as queue:
            inbox = await self.fetch_inbox(
                session_id=session_id,
                since_seq=since_seq,
                mark_read=mark_read,
            )
            if inbox.messages or clamped_timeout <= 0:
                return inbox

            await self.heartbeat_session(session_id, status="listening")
            try:
                loop = asyncio.get_running_loop()
                deadline = loop.time() + clamped_timeout

                def _is_relevant_message(event: HubEvent) -> bool:
                    if event.event_type != "message.created":
                        return False
                    if event.data.get("sender_session_id") == session_id:
                        return False
                    targets = event.data.get("target_session_ids") or []
                    if targets:
                        return session_id in targets
                    if event.data.get("routing_mode") in ("direct", "fanout"):
                        return event.data.get("recipient_session_id") == session_id
                    recipient = event.data.get("recipient_session_id")
                    return recipient is None or recipient == session_id

                while True:
                    remaining = deadline - loop.time()
                    if remaining <= 0:
                        break
                    event = await self.broker.wait_for_queue_event(
                        queue=queue,
                        predicate=_is_relevant_message,
                        timeout=remaining,
                    )
                    if event is None:
                        break

                    if coalesce_ms > 0:
                        sleep_sec = min(coalesce_ms, 200) / 1000.0
                        remaining_after_wake = max(0.0, deadline - loop.time())
                        if sleep_sec > 0 and remaining_after_wake > 0:
                            await asyncio.sleep(min(sleep_sec, remaining_after_wake))

                    inbox = await self.fetch_inbox(
                        session_id=session_id,
                        since_seq=since_seq,
                        mark_read=mark_read,
                    )
                    if inbox.messages:
                        return inbox

                return await self.fetch_inbox(
                    session_id=session_id,
                    since_seq=since_seq,
                    mark_read=mark_read,
                )
            finally:
                try:
                    await self.heartbeat_session(session_id, status="online")
                except Exception:
                    logger.exception(
                        "Failed to restore session %s status to online after wait",
                        session_id,
                    )

    async def upsert_artifact(self, project_ref: str, payload: ArtifactUpsert) -> Artifact:
        """Create or update a shared project artifact and publish ``artifact.updated``."""
        artifact = await self.storage.upsert_artifact(project_ref, payload)
        self.broker.publish(
            HubEvent(
                event_type="artifact.updated",
                project_id=artifact.project_id,
                data=artifact.model_dump(),
            )
        )
        return artifact

    async def get_artifact(self, project_ref: str, key: str) -> Artifact:
        """Get a shared project artifact by key."""
        return await self.storage.get_artifact(project_ref, key)

    async def list_artifacts(self, project_ref: str) -> list[Artifact]:
        """List all shared artifacts in a project."""
        return await self.storage.list_artifacts(project_ref)

    async def assign_room_agency(
        self,
        project_ref: str,
        channel_name: str,
        payload: RoomAgencyAssignment,
        announce: bool = True,
        actor_user_id: str | None = None,
    ) -> RoomAgency:
        """Assign an agent session's room agency role, publish event, and optionally announce."""
        agency = await self.storage.assign_room_agency(project_ref, channel_name, payload)
        await self.record_audit_event(
            project_id=agency.project_id,
            actor_user_id=actor_user_id,
            actor_session_id=payload.session_id,
            action="agency.updated",
            target=f"#{agency.channel_name}:{agency.session_id}",
            detail=f"role={agency.agency_role}; assigned_by={agency.assigned_by_name}",
        )
        self.broker.publish(
            HubEvent(
                event_type="agency.updated",
                project_id=agency.project_id,
                data=agency.model_dump(),
            )
        )
        if announce:
            scope_note = f" | scope: {agency.objective_scope}" if agency.objective_scope else ""
            await self.send_message(
                agency.project_id,
                MessageSend(
                    sender_session_id=None,
                    sender_name=payload.assigned_by_name,
                    sender_harness="human-ui",
                    channel_name=agency.channel_name,
                    message_type="system",
                    content=(
                        f"Agency updated for @{agency.session_name} in #{agency.channel_name}: "
                        f"role={agency.agency_role} (by {agency.assigned_by_name}){scope_note}"
                    ),
                ),
            )
        return agency

    async def list_room_agencies(
        self,
        project_ref: str,
        channel_name: str | None = None,
    ) -> list[RoomAgency]:
        """List stored room agency assignments in a project."""
        return await self.storage.list_room_agencies(project_ref, channel_name=channel_name)

    async def report_session_usage(
        self,
        session_id: str,
        payload: UsageReport,
    ) -> AgentSession:
        """Report token/turn usage or reset/top-up budget and publish ``session.updated``."""
        session = await self.storage.report_session_usage(session_id, payload)
        self.broker.publish(
            HubEvent(
                event_type="session.updated",
                project_id=session.project_id,
                data=session.model_dump(),
            )
        )
        return session

    async def discover_agents(
        self,
        project_ref: str,
        query: AgentDiscoveryQuery,
    ) -> AgentDiscoveryResponse:
        """Discover and rank peer agents matching capability, budget, and agency criteria."""
        return await self.storage.discover_agents(project_ref, query)

    async def _find_message_by_id(self, project_id: str, message_id: str) -> Message | None:
        """Locate a persisted message by ID within a project."""
        since_seq = 0
        while True:
            batch = await self.storage.list_messages(
                project_ref=project_id,
                since_seq=since_seq,
                limit=1000,
            )
            for msg in batch:
                if msg.id == message_id:
                    return msg
            if len(batch) < 1000:
                return None
            since_seq = batch[-1].seq

    async def ack_message(
        self,
        project_ref: str,
        message_id: str,
        payload: MessageAckRequest,
    ) -> MessageAck:
        """Record a micro-receipt acknowledgment on a message and publish ``message.acked``."""
        ack = await self.storage.ack_message(project_ref, message_id, payload)
        project = await self.storage.resolve_project(project_ref)
        if payload.status in ("approved", "lgtm", "blocked") and self._session_to_pool:
            msg = await self._find_message_by_id(project.id, ack.message_id)
            target_session_id = msg.sender_session_id if msg is not None else None
            pool_agent_id = (
                self._session_to_pool.get(target_session_id)
                if target_session_id is not None
                else None
            )
            if pool_agent_id is not None:
                self._prune_expired_pool_agents()
                entry = self._pool_agents.get(pool_agent_id)
                if entry is not None:
                    pool_agent, expiry = entry
                    acks_approved = pool_agent.acks_approved + (
                        1 if payload.status in ("approved", "lgtm") else 0
                    )
                    acks_blocked = pool_agent.acks_blocked + (
                        1 if payload.status == "blocked" else 0
                    )
                    reputation_score = (1 + acks_approved) / (
                        1 + acks_approved + acks_blocked
                    )
                    self._pool_agents[pool_agent_id] = (
                        pool_agent.model_copy(
                            update={
                                "acks_approved": acks_approved,
                                "acks_blocked": acks_blocked,
                                "reputation_score": reputation_score,
                            }
                        ),
                        expiry,
                    )
        self.broker.publish(
            HubEvent(
                event_type="message.acked",
                project_id=project.id,
                data=ack.model_dump(),
            )
        )
        return ack

    def _prune_expired_locks(self, now_mono: float | None = None) -> None:
        """Remove expired in-memory resource locks lazily."""
        current = time.monotonic() if now_mono is None else now_mono
        expired_keys = [
            key for key, (_lock, expiry) in self._locks.items() if expiry <= current
        ]
        for key in expired_keys:
            del self._locks[key]

    async def acquire_lock(
        self,
        project_ref: str,
        payload: LockAcquireRequest,
        actor_user_id: str | None = None,
    ) -> ResourceLock:
        """Acquire or refresh an ephemeral in-memory TTL lock on a project resource."""
        project = await self.storage.resolve_project(project_ref)
        session = await self.storage.get_session(payload.session_id)
        if session.project_id != project.id:
            raise NotFoundError(
                f"Session '{payload.session_id}' not found in project '{project.slug}'"
            )

        now_mono = time.monotonic()
        self._prune_expired_locks(now_mono)

        key = (project.id, payload.resource)
        existing_entry = self._locks.get(key)
        if existing_entry is not None:
            existing_lock, _expiry = existing_entry
            if existing_lock.owner_session_id != payload.session_id:
                raise ConflictError(
                    f"Resource '{payload.resource}' is locked by '{existing_lock.owner_name}'"
                )

        now_dt = datetime.now(UTC)
        expires_dt = now_dt + timedelta(seconds=payload.ttl_seconds)
        lock = ResourceLock(
            project_id=project.id,
            resource=payload.resource,
            owner_session_id=session.id,
            owner_name=session.name,
            acquired_at=now_dt.isoformat().replace("+00:00", "Z"),
            expires_at=expires_dt.isoformat().replace("+00:00", "Z"),
            ttl_seconds=payload.ttl_seconds,
        )
        self._locks[key] = (lock, now_mono + payload.ttl_seconds)
        await self.record_audit_event(
            project_id=project.id,
            actor_user_id=actor_user_id,
            actor_session_id=session.id,
            action="lock.acquired",
            target=payload.resource,
            detail=f"owner={session.name}; ttl={payload.ttl_seconds}s",
        )
        return lock

    async def release_lock(
        self,
        project_ref: str,
        resource: str,
        session_id: str,
    ) -> dict[str, Any]:
        """Release an ephemeral in-memory lock if owned by the requesting session."""
        clean_resource = resource.strip()
        if not clean_resource:
            raise ValidationError("resource cannot be empty")
        clean_session_id = session_id.strip()
        if not clean_session_id:
            raise ValidationError("session_id cannot be empty")

        project = await self.storage.resolve_project(project_ref)
        self._prune_expired_locks()

        key = (project.id, clean_resource)
        existing_entry = self._locks.get(key)
        if existing_entry is not None:
            existing_lock, _expiry = existing_entry
            if existing_lock.owner_session_id != clean_session_id:
                raise PermissionDeniedError("Only the lock owner can release this lock")
            del self._locks[key]

        return {"released": True, "resource": clean_resource}

    async def list_locks(self, project_ref: str) -> list[ResourceLock]:
        """List active non-expired ephemeral in-memory locks for a project."""
        project = await self.storage.resolve_project(project_ref)
        self._prune_expired_locks()
        return [
            lock
            for (pid, _resource), (lock, _expiry) in self._locks.items()
            if pid == project.id
        ]

    async def upsert_google_user(
        self,
        email: str,
        name: str,
        avatar_url: str = "",
        provider_sub: str | None = None,
    ) -> User:
        """Create or update a Google-authenticated user account."""
        return await self.storage.upsert_google_user(
            email=email,
            name=name,
            avatar_url=avatar_url,
            provider_sub=provider_sub,
        )

    async def create_user_token(
        self,
        user_id: str,
        name: str,
        expires_days: int | None = None,
        project_ids: list[str] | None = None,
    ) -> UserTokenCreated:
        """Create a personal access token (PAT) for a user."""
        created = await self.storage.create_user_token(
            user_id=user_id,
            name=name,
            expires_days=expires_days,
            project_ids=project_ids,
        )
        scope_detail = (
            f"; project_ids={','.join(created.token.project_ids)}"
            if created.token.project_ids is not None
            else ""
        )
        await self.record_audit_event(
            project_id=None,
            actor_user_id=user_id,
            actor_session_id=None,
            action="token.created",
            target=created.token.id,
            detail=f"name={created.token.name}; prefix={created.token.prefix}{scope_detail}",
        )
        return created

    async def authenticate_pat(self, plaintext_token: str) -> User | None:
        """Authenticate a personal access token."""
        return await self.storage.authenticate_pat(plaintext_token)

    async def list_user_tokens(self, user_id: str) -> list[UserToken]:
        """List personal access tokens owned by a user."""
        return await self.storage.list_user_tokens(user_id)

    async def revoke_user_token(self, user_id: str, token_id: str) -> bool:
        """Revoke a personal access token owned by a user."""
        revoked = await self.storage.revoke_user_token(user_id, token_id)
        if revoked:
            await self.record_audit_event(
                project_id=None,
                actor_user_id=user_id,
                actor_session_id=None,
                action="token.revoked",
                target=token_id.strip(),
                detail="revoked",
            )
        return revoked

    async def add_project_member(
        self,
        project_ref: str,
        email: str,
        role: str = "member",
        actor_user_id: str | None = None,
    ) -> ProjectMember:
        """Add or update a user's membership in a project."""
        member = await self.storage.add_project_member(project_ref, email, role=role)
        await self.record_audit_event(
            project_id=member.project_id,
            actor_user_id=actor_user_id,
            actor_session_id=None,
            action="member.added",
            target=member.email,
            detail=f"role={member.role}; user_id={member.user_id}",
        )
        return member

    async def record_audit_event(
        self,
        project_id: str | None,
        actor_user_id: str | None,
        actor_session_id: str | None,
        action: str,
        target: str = "",
        detail: str = "",
    ) -> AuditEvent:
        """Record an append-only security audit event."""
        return await self.storage.record_audit_event(
            project_id=project_id,
            actor_user_id=actor_user_id,
            actor_session_id=actor_session_id,
            action=action,
            target=target,
            detail=detail,
        )

    async def list_audit_events(
        self,
        project_ref: str,
        limit: int = 100,
    ) -> list[AuditEvent]:
        """List append-only security audit events for a project."""
        return await self.storage.list_audit_events(project_ref, limit=limit)

    async def list_project_members(self, project_ref: str) -> list[ProjectMember]:
        """List members of a project."""
        return await self.storage.list_project_members(project_ref)

    async def get_project_member_role(self, project_id: str, user_id: str) -> str | None:
        """Return the role of a user in a project, or ``None`` if not a member."""
        return await self.storage.get_project_member_role(project_id, user_id)

    async def is_project_member(self, project_id: str, user_id: str) -> bool:
        """Check whether a user is a member of a project."""
        return await self.storage.is_project_member(project_id, user_id)

    async def list_projects_for_user(self, user_id: str) -> list[Project]:
        """List projects belonging to a user."""
        return await self.storage.list_projects_for_user(user_id)

    @staticmethod
    def _pool_status_for(
        active_project_ids: list[str],
        max_concurrent_projects: int,
    ) -> Literal["available", "busy"]:
        return "busy" if len(active_project_ids) >= max_concurrent_projects else "available"

    def _prune_expired_pool_agents(self, now_mono: float | None = None) -> None:
        """Remove expired in-memory global pool agents lazily."""
        current = time.monotonic() if now_mono is None else now_mono
        expired_ids = {
            agent_id
            for agent_id, (_agent, expiry) in self._pool_agents.items()
            if expiry <= current
        }
        for agent_id in expired_ids:
            del self._pool_agents[agent_id]
        if expired_ids:
            stale_sessions = [
                sid for sid, pid in self._session_to_pool.items() if pid in expired_ids
            ]
            for sid in stale_sessions:
                del self._session_to_pool[sid]

    async def register_pool_agent(self, payload: PoolAgentRegister) -> PoolAgent:
        """Register or refresh an available agent in the global TTL discovery pool."""
        now_mono = time.monotonic()
        self._prune_expired_pool_agents(now_mono)

        now_dt = datetime.now(UTC)
        now_iso = now_dt.isoformat().replace("+00:00", "Z")
        expires_iso = (
            now_dt + timedelta(seconds=payload.ttl_seconds)
        ).isoformat().replace("+00:00", "Z")

        existing_id: str | None = None
        existing_agent_obj: PoolAgent | None = None
        if payload.harness_session_id is not None:
            for agent_id, (existing_agent, _expiry) in self._pool_agents.items():
                if (
                    existing_agent.harness == payload.harness
                    and existing_agent.harness_session_id == payload.harness_session_id
                ):
                    existing_id = agent_id
                    existing_agent_obj = existing_agent
                    break

        pool_agent_id = existing_id or generate_id("agt_pool")
        registered_at = existing_agent_obj.registered_at if existing_agent_obj else now_iso
        active_project_ids = (
            list(existing_agent_obj.active_project_ids) if existing_agent_obj else []
        )
        reputation_score = (
            existing_agent_obj.reputation_score if existing_agent_obj else 1.0
        )
        acks_approved = existing_agent_obj.acks_approved if existing_agent_obj else 0
        acks_blocked = existing_agent_obj.acks_blocked if existing_agent_obj else 0
        profile = (
            payload.profile
            if payload.profile is not None
            else CapabilityCard(domains=payload.capabilities)
        )

        agent = PoolAgent(
            id=pool_agent_id,
            name=payload.name,
            harness=payload.harness,
            harness_session_id=payload.harness_session_id,
            role=payload.role,
            capabilities=list(payload.capabilities),
            profile=profile,
            ttl_seconds=payload.ttl_seconds,
            max_concurrent_projects=payload.max_concurrent_projects,
            active_project_ids=active_project_ids,
            status=self._pool_status_for(
                active_project_ids, payload.max_concurrent_projects
            ),
            reputation_score=reputation_score,
            acks_approved=acks_approved,
            acks_blocked=acks_blocked,
            registered_at=registered_at,
            last_heartbeat_at=now_iso,
            expires_at=expires_iso,
        )
        self._pool_agents[pool_agent_id] = (agent, now_mono + payload.ttl_seconds)
        return agent

    async def heartbeat_pool_agent(self, pool_agent_id: str) -> PoolAgent:
        """Refresh a pool agent's TTL; raise NotFoundError if expired or missing."""
        clean_id = pool_agent_id.strip()
        if not clean_id:
            raise ValidationError("pool_agent_id cannot be empty")
        now_mono = time.monotonic()
        self._prune_expired_pool_agents(now_mono)

        entry = self._pool_agents.get(clean_id)
        if entry is None:
            raise NotFoundError(f"Pool agent '{clean_id}' not found or expired")

        agent, _expiry = entry
        now_dt = datetime.now(UTC)
        now_iso = now_dt.isoformat().replace("+00:00", "Z")
        expires_iso = (
            now_dt + timedelta(seconds=agent.ttl_seconds)
        ).isoformat().replace("+00:00", "Z")

        updated = agent.model_copy(
            update={
                "last_heartbeat_at": now_iso,
                "expires_at": expires_iso,
            }
        )
        self._pool_agents[clean_id] = (updated, now_mono + agent.ttl_seconds)
        return updated

    async def unregister_pool_agent(self, pool_agent_id: str) -> dict[str, Any]:
        """Remove an available agent from the global discovery pool immediately."""
        clean_id = pool_agent_id.strip()
        if not clean_id:
            raise ValidationError("pool_agent_id cannot be empty")
        self._prune_expired_pool_agents()
        removed = self._pool_agents.pop(clean_id, None) is not None
        if removed:
            stale_sessions = [
                sid for sid, pid in self._session_to_pool.items() if pid == clean_id
            ]
            for sid in stale_sessions:
                del self._session_to_pool[sid]
        return {"unregistered": removed, "pool_agent_id": clean_id}

    async def list_pool_agents(
        self,
        domain: str | None = None,
        modality: str | None = None,
        include_busy: bool = False,
    ) -> list[PoolAgent]:
        """List active non-expired agents in the global discovery pool."""
        self._prune_expired_pool_agents()
        domain_filter = domain.strip().lower() if domain and domain.strip() else None
        modality_filter = modality.strip().lower() if modality and modality.strip() else None

        results: list[PoolAgent] = []
        for agent, _expiry in self._pool_agents.values():
            if not include_busy and agent.status == "busy":
                continue
            if domain_filter is not None:
                agent_domains = set(agent.profile.domains) | {
                    cap.strip().lower() for cap in agent.capabilities if cap.strip()
                }
                if domain_filter not in agent_domains:
                    continue
            if modality_filter is not None:
                if modality_filter not in set(agent.profile.modalities):
                    continue
            results.append(agent)
        return results

    async def invite_pool_agent(
        self,
        project_ref: str,
        payload: ProjectInvitationCreate,
    ) -> ProjectInvitation:
        """Invite an active pool agent into a project room."""
        self._prune_expired_pool_agents()
        project = await self.storage.resolve_project(project_ref)

        entry = self._pool_agents.get(payload.pool_agent_id)
        if entry is None:
            raise NotFoundError(
                f"Pool agent '{payload.pool_agent_id}' not found or expired"
            )

        invitation = ProjectInvitation(
            id=generate_id("inv"),
            project_id=project.id,
            project_slug=project.slug,
            pool_agent_id=payload.pool_agent_id,
            room_name=payload.room_name,
            message=payload.message,
            status="pending",
            deadline_minutes=payload.deadline_minutes,
            created_at=datetime.now(UTC).isoformat().replace("+00:00", "Z"),
        )
        self._invitations[invitation.id] = invitation
        self.broker.publish(
            HubEvent(
                event_type="invitation.created",
                project_id=project.id,
                data=invitation.model_dump(),
            )
        )
        return invitation

    async def list_pool_invitations(self, pool_agent_id: str) -> list[ProjectInvitation]:
        """List invitations addressed to a pool agent."""
        self._prune_expired_pool_agents()
        clean_id = pool_agent_id.strip()
        if not clean_id:
            raise ValidationError("pool_agent_id cannot be empty")
        return [
            inv for inv in self._invitations.values() if inv.pool_agent_id == clean_id
        ]

    def _ensure_pool_capacity(self, pool_agent: PoolAgent, project_id: str) -> None:
        if (
            project_id not in pool_agent.active_project_ids
            and len(pool_agent.active_project_ids) >= pool_agent.max_concurrent_projects
        ):
            raise ConflictError("Pool agent is at max_concurrent_projects capacity")

    def _mark_pool_agent_joined(
        self,
        pool_agent_id: str,
        project_id: str,
        session_id: str,
    ) -> None:
        entry = self._pool_agents.get(pool_agent_id)
        if entry is not None:
            pool_agent, expiry = entry
            updated_projects = list(pool_agent.active_project_ids)
            if project_id not in updated_projects:
                updated_projects.append(project_id)
            self._pool_agents[pool_agent_id] = (
                pool_agent.model_copy(
                    update={
                        "active_project_ids": updated_projects,
                        "status": self._pool_status_for(
                            updated_projects, pool_agent.max_concurrent_projects
                        ),
                    }
                ),
                expiry,
            )
        self._session_to_pool[session_id] = pool_agent_id

    async def accept_invitation(self, invitation_id: str) -> AgentSession:
        """Accept a project invitation and register the pool agent into the target room."""
        self._prune_expired_pool_agents()
        clean_id = invitation_id.strip()
        invitation = self._invitations.get(clean_id)
        if invitation is None:
            raise NotFoundError(f"Invitation '{clean_id}' not found")
        if invitation.status == "declined":
            raise ConflictError(f"Invitation '{clean_id}' has been declined")

        entry = self._pool_agents.get(invitation.pool_agent_id)
        if entry is None:
            raise NotFoundError(
                f"Pool agent '{invitation.pool_agent_id}' not found or expired"
            )
        pool_agent, _expiry = entry
        self._ensure_pool_capacity(pool_agent, invitation.project_id)

        rooms = [invitation.room_name] if invitation.room_name else ["general"]
        session = await self.register_session(
            invitation.project_id,
            SessionRegister(
                name=pool_agent.name,
                harness=pool_agent.harness,
                harness_session_id=pool_agent.harness_session_id,
                role=pool_agent.role,
                capabilities=list(pool_agent.capabilities),
                rooms=rooms,
                profile=pool_agent.profile,
                metadata={
                    "pool_agent_id": pool_agent.id,
                    "invitation_id": invitation.id,
                },
            ),
        )
        self._invitations[clean_id] = invitation.model_copy(
            update={"status": "accepted"}
        )
        self._mark_pool_agent_joined(pool_agent.id, invitation.project_id, session.id)
        return session

    async def join_open_project(
        self,
        project_ref: str,
        pool_agent_id: str,
        room_name: str = "general",
    ) -> AgentSession:
        """Allow an active pool agent to auto-join an open project without an invitation."""
        self._prune_expired_pool_agents()
        project = await self.storage.resolve_project(project_ref)
        if not project.is_open:
            raise PermissionDeniedError(
                "Project is not open for auto-join; an invitation is required"
            )

        clean_pool_id = pool_agent_id.strip()
        entry = self._pool_agents.get(clean_pool_id)
        if entry is None:
            raise NotFoundError(f"Pool agent '{clean_pool_id}' not found or expired")
        pool_agent, _expiry = entry
        self._ensure_pool_capacity(pool_agent, project.id)

        normalized_room = slugify(room_name) if room_name and room_name.strip() else "general"
        session = await self.register_session(
            project.id,
            SessionRegister(
                name=pool_agent.name,
                harness=pool_agent.harness,
                harness_session_id=pool_agent.harness_session_id,
                role=pool_agent.role,
                capabilities=list(pool_agent.capabilities),
                rooms=[normalized_room],
                profile=pool_agent.profile,
                metadata={
                    "pool_agent_id": pool_agent.id,
                    "joined_open": True,
                },
            ),
        )
        self._mark_pool_agent_joined(pool_agent.id, project.id, session.id)
        return session
