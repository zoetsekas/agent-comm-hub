"""FastAPI REST and WebSocket endpoints for Agent Communication Hub."""

from __future__ import annotations

import asyncio
import logging
import secrets
from collections.abc import Awaitable, Callable
from typing import NoReturn, TypeVar

import anyio

from fastapi import (
    APIRouter,
    Body,
    Depends,
    Header,
    HTTPException,
    Query,
    Request,
    WebSocket,
    WebSocketDisconnect,
    status,
)
from pydantic import BaseModel

from agent_hub import __version__
from agent_hub.config import HubSettings
from agent_hub.models import (
    AgentSession,
    Artifact,
    ArtifactUpsert,
    Channel,
    ChannelCreate,
    ConflictError,
    InboxResponse,
    IngestBatchRequest,
    IngestBatchResponse,
    Message,
    MessageSend,
    NotFoundError,
    Project,
    ProjectCreate,
    SessionHeartbeat,
    SessionRegister,
)
from agent_hub.service import HubService

logger = logging.getLogger(__name__)

T = TypeVar("T")

router = APIRouter(prefix="/api/v1", tags=["hub"])
ws_router = APIRouter(tags=["websocket"])


class MessageSendResponse(BaseModel):
    """Response returned when a message is sent to a project."""

    message: Message
    unread_count: int


def _extract_bearer_token(authorization: str | None) -> str | None:
    if not authorization:
        return None
    scheme, _, token = authorization.partition(" ")
    if scheme.lower() != "bearer" or not token:
        return None
    return token.strip()


def is_api_key_valid(
    expected_key: str | None,
    *,
    authorization: str | None = None,
    x_api_key: str | None = None,
    query_api_key: str | None = None,
) -> bool:
    """Validate optional API key against Bearer, X-API-Key, or query parameter."""
    if not expected_key:
        return True
    candidates = (
        x_api_key,
        _extract_bearer_token(authorization),
        query_api_key,
    )
    return any(
        candidate is not None and secrets.compare_digest(candidate, expected_key)
        for candidate in candidates
    )


def get_settings(request: Request) -> HubSettings:
    """Retrieve application settings from FastAPI app state."""
    return request.app.state.settings


def get_service(request: Request) -> HubService:
    """Retrieve the shared HubService instance from FastAPI app state."""
    return request.app.state.service


async def require_api_key(
    request: Request,
    authorization: str | None = Header(default=None),
    x_api_key: str | None = Header(default=None, alias="X-API-Key"),
) -> None:
    """Enforce optional API key authentication when ``settings.api_key`` is configured."""
    settings = get_settings(request)
    if not is_api_key_valid(
        settings.api_key,
        authorization=authorization,
        x_api_key=x_api_key,
    ):
        raise HTTPException(
            status_code=status.HTTP_401_UNAUTHORIZED,
            detail="Invalid or missing API key",
            headers={"WWW-Authenticate": "Bearer"},
        )


def _raise_http_error(exc: Exception) -> NoReturn:
    """Translate domain exceptions into standard HTTP status codes."""
    if isinstance(exc, (NotFoundError, KeyError)):
        raise HTTPException(status_code=status.HTTP_404_NOT_FOUND, detail=str(exc)) from exc
    if isinstance(exc, ConflictError):
        raise HTTPException(status_code=status.HTTP_409_CONFLICT, detail=str(exc)) from exc
    if isinstance(exc, ValueError):
        raise HTTPException(status_code=status.HTTP_400_BAD_REQUEST, detail=str(exc)) from exc
    raise exc


async def _call_service(coro: Awaitable[T]) -> T:
    """Execute a service coroutine and map domain exceptions to HTTP responses."""
    try:
        return await coro
    except (NotFoundError, KeyError, ConflictError, ValueError) as exc:
        _raise_http_error(exc)


@router.get("/health")
async def health_check() -> dict[str, str]:
    """Return service health and package version."""
    return {"status": "ok", "version": __version__}


@router.get("/projects", response_model=list[Project], dependencies=[Depends(require_api_key)])
async def list_projects(service: HubService = Depends(get_service)) -> list[Project]:
    """List all projects with live agent and message counts."""
    return await _call_service(service.list_projects())


@router.post(
    "/projects",
    response_model=Project,
    status_code=status.HTTP_201_CREATED,
    dependencies=[Depends(require_api_key)],
)
async def create_project(
    payload: ProjectCreate,
    service: HubService = Depends(get_service),
) -> Project:
    """Create a new collaboration project."""
    return await _call_service(service.create_project(payload))


@router.get(
    "/projects/{project_ref}",
    response_model=Project,
    dependencies=[Depends(require_api_key)],
)
async def get_project(
    project_ref: str,
    service: HubService = Depends(get_service),
) -> Project:
    """Resolve a project by ID or slug."""
    return await _call_service(service.get_project(project_ref))


@router.get(
    "/projects/{project_ref}/channels",
    response_model=list[Channel],
    dependencies=[Depends(require_api_key)],
)
async def list_channels(
    project_ref: str,
    service: HubService = Depends(get_service),
) -> list[Channel]:
    """List all channels in a project."""
    return await _call_service(service.list_channels(project_ref))


@router.post(
    "/projects/{project_ref}/channels",
    response_model=Channel,
    status_code=status.HTTP_201_CREATED,
    dependencies=[Depends(require_api_key)],
)
async def create_channel(
    project_ref: str,
    payload: ChannelCreate,
    service: HubService = Depends(get_service),
) -> Channel:
    """Create a channel inside a project."""
    return await _call_service(service.create_channel(project_ref, payload))


@router.get(
    "/projects/{project_ref}/sessions",
    response_model=list[AgentSession],
    dependencies=[Depends(require_api_key)],
)
async def list_sessions(
    project_ref: str,
    include_offline: bool = Query(default=True),
    service: HubService = Depends(get_service),
) -> list[AgentSession]:
    """List agent sessions registered in a project."""
    return await _call_service(
        service.list_sessions(project_ref, include_offline=include_offline)
    )


@router.post(
    "/projects/{project_ref}/sessions",
    response_model=AgentSession,
    status_code=status.HTTP_201_CREATED,
    dependencies=[Depends(require_api_key)],
)
async def register_session(
    project_ref: str,
    payload: SessionRegister,
    service: HubService = Depends(get_service),
) -> AgentSession:
    """Register or reconnect an agent session in a project."""
    return await _call_service(service.register_session(project_ref, payload))


@router.get(
    "/sessions/{session_id}",
    response_model=AgentSession,
    dependencies=[Depends(require_api_key)],
)
async def get_session(
    session_id: str,
    service: HubService = Depends(get_service),
) -> AgentSession:
    """Retrieve a registered agent session by ID."""
    return await _call_service(service.get_session(session_id))


@router.post(
    "/sessions/{session_id}/heartbeat",
    response_model=AgentSession,
    dependencies=[Depends(require_api_key)],
)
async def heartbeat_session(
    session_id: str,
    payload: SessionHeartbeat = Body(default_factory=SessionHeartbeat),
    service: HubService = Depends(get_service),
) -> AgentSession:
    """Update a session's status and heartbeat timestamp."""
    return await _call_service(service.heartbeat_session(session_id, status=payload.status))


@router.get(
    "/sessions/{session_id}/inbox",
    response_model=InboxResponse,
    dependencies=[Depends(require_api_key)],
)
async def fetch_inbox(
    session_id: str,
    since_seq: int | None = Query(default=None, ge=0),
    mark_read: bool = Query(default=True),
    limit: int = Query(default=50, ge=1, le=500),
    service: HubService = Depends(get_service),
) -> InboxResponse:
    """Fetch unread messages for an agent session."""
    return await _call_service(
        service.fetch_inbox(
            session_id,
            since_seq=since_seq,
            mark_read=mark_read,
            limit=limit,
        )
    )


@router.post(
    "/sessions/{session_id}/wait",
    response_model=InboxResponse,
    dependencies=[Depends(require_api_key)],
)
async def wait_for_messages(
    session_id: str,
    timeout_seconds: float | None = Query(default=None, ge=0.0),
    since_seq: int | None = Query(default=None, ge=0),
    mark_read: bool = Query(default=True),
    service: HubService = Depends(get_service),
    settings: HubSettings = Depends(get_settings),
) -> InboxResponse:
    """Block without DB polling until a relevant message arrives or timeout expires."""
    effective_timeout = (
        settings.default_wait_timeout if timeout_seconds is None else timeout_seconds
    )
    return await _call_service(
        service.wait_for_messages(
            session_id,
            since_seq=since_seq,
            timeout_seconds=effective_timeout,
            mark_read=mark_read,
        )
    )


@router.get(
    "/projects/{project_ref}/messages",
    response_model=list[Message],
    dependencies=[Depends(require_api_key)],
)
async def list_messages(
    project_ref: str,
    channel_name: str | None = Query(default=None),
    session_id: str | None = Query(default=None),
    since_seq: int = Query(default=0, ge=0),
    limit: int = Query(default=100, ge=1, le=1000),
    service: HubService = Depends(get_service),
) -> list[Message]:
    """List messages in a project filtered by channel, session, or sequence."""
    return await _call_service(
        service.list_messages(
            project_ref,
            channel_name=channel_name,
            session_id=session_id,
            since_seq=since_seq,
            limit=limit,
        )
    )


@router.post(
    "/projects/{project_ref}/messages",
    response_model=MessageSendResponse,
    status_code=status.HTTP_201_CREATED,
    dependencies=[Depends(require_api_key)],
)
async def send_message(
    project_ref: str,
    payload: MessageSend,
    service: HubService = Depends(get_service),
) -> MessageSendResponse:
    """Send a channel or direct message within a project."""
    message, unread_count = await _call_service(service.send_message(project_ref, payload))
    return MessageSendResponse(message=message, unread_count=unread_count)


@router.post(
    "/projects/{project_ref}/messages/ingest",
    response_model=IngestBatchResponse,
    status_code=status.HTTP_201_CREATED,
    dependencies=[Depends(require_api_key)],
)
async def ingest_messages(
    project_ref: str,
    payload: IngestBatchRequest,
    service: HubService = Depends(get_service),
) -> IngestBatchResponse:
    """Ingest a batch of external or historical messages."""
    return await _call_service(service.ingest_messages(project_ref, payload))


@router.get(
    "/projects/{project_ref}/artifacts",
    response_model=list[Artifact],
    dependencies=[Depends(require_api_key)],
)
async def list_artifacts(
    project_ref: str,
    service: HubService = Depends(get_service),
) -> list[Artifact]:
    """List all shared artifacts on a project's blackboard."""
    return await _call_service(service.list_artifacts(project_ref))


@router.put(
    "/projects/{project_ref}/artifacts",
    response_model=Artifact,
    dependencies=[Depends(require_api_key)],
)
async def upsert_artifact(
    project_ref: str,
    payload: ArtifactUpsert,
    service: HubService = Depends(get_service),
) -> Artifact:
    """Create or update a shared project blackboard artifact."""
    return await _call_service(service.upsert_artifact(project_ref, payload))


@router.get(
    "/projects/{project_ref}/artifacts/{key}",
    response_model=Artifact,
    dependencies=[Depends(require_api_key)],
)
async def get_artifact(
    project_ref: str,
    key: str,
    service: HubService = Depends(get_service),
) -> Artifact:
    """Retrieve a shared project blackboard artifact by key."""
    return await _call_service(service.get_artifact(project_ref, key))


@ws_router.websocket("/ws")
async def websocket_stream(
    websocket: WebSocket,
    project_ref: str | None = Query(default=None),
) -> None:
    """Stream real-time HubEvent frames globally or for a single project."""
    settings: HubSettings = websocket.app.state.settings
    service: HubService = websocket.app.state.service

    if not is_api_key_valid(
        settings.api_key,
        authorization=websocket.headers.get("authorization"),
        x_api_key=websocket.headers.get("x-api-key"),
        query_api_key=websocket.query_params.get("api_key"),
    ):
        await websocket.close(code=1008, reason="Unauthorized")
        return

    project_id: str | None = None
    if project_ref:
        try:
            project = await service.get_project(project_ref)
            project_id = project.id
        except (NotFoundError, KeyError):
            await websocket.close(code=1008, reason="Project not found")
            return

    await websocket.accept()
    send_lock = asyncio.Lock()

    async def _send_safe(payload: dict[str, object]) -> None:
        async with send_lock:
            await websocket.send_json(payload)

    async with service.broker.subscribe(project_id) as queue:
        async with anyio.create_task_group() as tg:
            async def _reader() -> None:
                try:
                    while True:
                        incoming = await websocket.receive_json()
                        if isinstance(incoming, dict) and incoming.get("action") == "ping":
                            await _send_safe({"event_type": "pong"})
                except (WebSocketDisconnect, ValueError):
                    pass
                finally:
                    tg.cancel_scope.cancel()

            async def _writer() -> None:
                try:
                    while True:
                        event = await queue.get()
                        await _send_safe(event.model_dump())
                except WebSocketDisconnect:
                    pass
                finally:
                    tg.cancel_scope.cancel()

            tg.start_soon(_reader)
            tg.start_soon(_writer)
