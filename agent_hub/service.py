"""Service orchestration layer combining HubStorage and EventBroker."""

from __future__ import annotations

import asyncio
import logging

from agent_hub.broker import EventBroker
from agent_hub.config import HubSettings
from agent_hub.models import (
    AgentSession,
    Artifact,
    ArtifactUpsert,
    Channel,
    ChannelCreate,
    HubEvent,
    InboxResponse,
    IngestBatchRequest,
    IngestBatchResponse,
    Message,
    MessageSend,
    Project,
    ProjectCreate,
    SessionRegister,
    SessionStatus,
)
from agent_hub.storage import HubStorage

logger = logging.getLogger(__name__)


class HubService:
    """High-level async API for project, session, message, and artifact coordination."""

    def __init__(self, settings: HubSettings) -> None:
        self.settings = settings
        self.storage = HubStorage(settings.db_path)
        self.broker = EventBroker()

    async def startup(self) -> None:
        """Prepare storage directories and initialize the SQLite database."""
        self.settings.ensure_db_dir()
        await self.storage.initialize()
        logger.info("HubService started")

    async def shutdown(self) -> None:
        """Shut down storage cleanly."""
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
