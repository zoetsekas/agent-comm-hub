"""FastAPI REST and WebSocket endpoints for Agent Communication Hub."""

from __future__ import annotations

import asyncio
import logging
import secrets
from collections.abc import Awaitable, Callable
from typing import Any, NoReturn, TypeVar

import anyio

from fastapi import (
    APIRouter,
    Body,
    Depends,
    File,
    Form,
    Header,
    HTTPException,
    Query,
    Request,
    UploadFile,
    WebSocket,
    WebSocketDisconnect,
    status,
)
from fastapi.responses import FileResponse
from pydantic import BaseModel, Field

from agent_hub import __version__
from agent_hub.auth import (
    SESSION_COOKIE_NAME,
    authenticate_oauth_request,
    get_current_user,
)
from agent_hub.config import HubSettings
from agent_hub.models import (
    AgentDiscoveryQuery,
    AgentDiscoveryResponse,
    AgentGroup,
    AgentSession,
    Artifact,
    ArtifactUpsert,
    AuditEvent,
    Channel,
    ChannelCreate,
    ConflictError,
    FileDownloadResponse,
    FileUploadRequest,
    GroupUpsert,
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
    ProjectMemberAdd,
    ProjectUpdate,
    ResourceLock,
    RoomAgency,
    RoomAgencyAssignment,
    RoomMembershipRequest,
    SessionHeartbeat,
    SessionRegister,
    UsageReport,
    User,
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
    warnings: list[str] = Field(default_factory=list)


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


def _verify_api_key(
    request: Request,
    *,
    authorization: str | None = None,
    x_api_key: str | None = None,
    query_api_key: str | None = None,
) -> None:
    """Validate optional API key and raise 401 on failure."""
    settings = get_settings(request)
    if settings.auth_mode == "api_key" and not settings.api_key:
        raise HTTPException(
            status_code=status.HTTP_401_UNAUTHORIZED,
            detail="Invalid or missing API key",
            headers={"WWW-Authenticate": "Bearer"},
        )
    if not is_api_key_valid(
        settings.api_key,
        authorization=authorization,
        x_api_key=x_api_key,
        query_api_key=query_api_key,
    ):
        raise HTTPException(
            status_code=status.HTTP_401_UNAUTHORIZED,
            detail="Invalid or missing API key",
            headers={"WWW-Authenticate": "Bearer"},
        )


async def require_api_key(
    request: Request,
    authorization: str | None = Header(default=None),
    x_api_key: str | None = Header(default=None, alias="X-API-Key"),
    service: HubService = Depends(get_service),
    settings: HubSettings = Depends(get_settings),
) -> User | None:
    """Enforce configured auth mode (``none``, ``api_key``, or ``google_oauth``)."""
    if settings.auth_mode == "google_oauth":
        return await get_current_user(request, service, settings)
    _verify_api_key(
        request,
        authorization=authorization,
        x_api_key=x_api_key,
    )
    return None


async def require_api_key_or_query(
    request: Request,
    authorization: str | None = Header(default=None),
    x_api_key: str | None = Header(default=None, alias="X-API-Key"),
    api_key: str | None = Query(default=None),
    service: HubService = Depends(get_service),
    settings: HubSettings = Depends(get_settings),
) -> User | None:
    """Enforce auth via headers, cookie, or ``?api_key=`` query param for browser file links."""
    if settings.auth_mode == "google_oauth":
        return await get_current_user(request, service, settings)
    _verify_api_key(
        request,
        authorization=authorization,
        x_api_key=x_api_key,
        query_api_key=api_key,
    )
    return None


ROLE_VIEWER: set[str] = {"owner", "admin", "member", "viewer"}
ROLE_MEMBER: set[str] = {"owner", "admin", "member"}
ROLE_ADMIN: set[str] = {"owner", "admin"}


async def _require_project_role(
    service: HubService,
    project_id: str,
    current_user: User | None,
    allowed_roles: set[str],
    request: Request | None = None,
) -> None:
    """Enforce project-level RBAC and PAT project scope when ``current_user`` is present."""
    if current_user is None:
        return
    pat_project_ids = (
        getattr(request.state, "pat_project_ids", None) if request is not None else None
    )
    if pat_project_ids is None:
        pat_project_ids = getattr(current_user, "_pat_project_ids", None)
    if pat_project_ids is not None and project_id not in pat_project_ids:
        raise HTTPException(
            status_code=status.HTTP_403_FORBIDDEN,
            detail="Token is not scoped for this project",
        )
    role = await service.get_project_member_role(project_id, current_user.id)
    if role is None:
        raise HTTPException(
            status_code=status.HTTP_403_FORBIDDEN,
            detail="You are not a member of this project",
        )
    if role not in allowed_roles:
        raise HTTPException(
            status_code=status.HTTP_403_FORBIDDEN,
            detail=(
                f"Project role '{role}' does not have permission for this action "
                f"(requires one of: {', '.join(sorted(allowed_roles))})"
            ),
        )


def require_project_role(allowed_roles: set[str]) -> Callable[..., Awaitable[None]]:
    """Return a FastAPI dependency enforcing ``allowed_roles`` on ``{project_ref}`` routes."""

    async def _dependency(
        request: Request,
        project_ref: str,
        current_user: User | None = Depends(require_api_key),
        service: HubService = Depends(get_service),
        settings: HubSettings = Depends(get_settings),
    ) -> None:
        if settings.auth_mode != "google_oauth" or current_user is None:
            return
        project = await _call_service(service.get_project(project_ref))
        await _require_project_role(service, project.id, current_user, allowed_roles, request=request)

    return _dependency


def require_session_project_role(allowed_roles: set[str]) -> Callable[..., Awaitable[None]]:
    """Return a FastAPI dependency enforcing ``allowed_roles`` on ``{session_id}`` routes."""

    async def _dependency(
        request: Request,
        session_id: str,
        current_user: User | None = Depends(require_api_key),
        service: HubService = Depends(get_service),
        settings: HubSettings = Depends(get_settings),
    ) -> None:
        if settings.auth_mode != "google_oauth" or current_user is None:
            return
        session = await _call_service(service.get_session(session_id))
        await _require_project_role(
            service, session.project_id, current_user, allowed_roles, request=request
        )

    return _dependency


async def require_project_member(
    request: Request,
    project_ref: str,
    current_user: User | None = Depends(require_api_key),
    service: HubService = Depends(get_service),
    settings: HubSettings = Depends(get_settings),
) -> None:
    """In ``google_oauth`` mode, verify the authenticated user belongs to the target project."""
    if settings.auth_mode != "google_oauth" or current_user is None:
        return
    project = await _call_service(service.get_project(project_ref))
    await _require_project_role(service, project.id, current_user, ROLE_VIEWER, request=request)


async def require_session_project_member(
    request: Request,
    session_id: str,
    current_user: User | None = Depends(require_api_key),
    service: HubService = Depends(get_service),
    settings: HubSettings = Depends(get_settings),
) -> None:
    """In ``google_oauth`` mode, verify the user belongs to the session's project."""
    if settings.auth_mode != "google_oauth" or current_user is None:
        return
    session = await _call_service(service.get_session(session_id))
    await _require_project_role(
        service, session.project_id, current_user, ROLE_VIEWER, request=request
    )


async def require_file_project_member(
    request: Request,
    file_id: str,
    current_user: User | None = Depends(require_api_key),
    service: HubService = Depends(get_service),
    settings: HubSettings = Depends(get_settings),
) -> None:
    """In ``google_oauth`` mode, verify the user belongs to the file's project."""
    if settings.auth_mode != "google_oauth" or current_user is None:
        return
    meta, _path = await _call_service(service.get_file(file_id))
    await _require_project_role(
        service, meta.project_id, current_user, ROLE_VIEWER, request=request
    )


async def require_file_content_project_member(
    request: Request,
    file_id: str,
    current_user: User | None = Depends(require_api_key_or_query),
    service: HubService = Depends(get_service),
    settings: HubSettings = Depends(get_settings),
) -> None:
    """In ``google_oauth`` mode, verify membership for ``GET /files/{file_id}/content``."""
    if settings.auth_mode != "google_oauth" or current_user is None:
        return
    meta, _path = await _call_service(service.get_file(file_id))
    await _require_project_role(
        service, meta.project_id, current_user, ROLE_VIEWER, request=request
    )


def _raise_http_error(exc: Exception) -> NoReturn:
    """Translate domain exceptions into standard HTTP status codes."""
    if isinstance(exc, (NotFoundError, KeyError)):
        raise HTTPException(status_code=status.HTTP_404_NOT_FOUND, detail=str(exc)) from exc
    if isinstance(exc, PermissionDeniedError):
        raise HTTPException(status_code=status.HTTP_403_FORBIDDEN, detail=str(exc)) from exc
    if isinstance(exc, ConflictError):
        raise HTTPException(status_code=status.HTTP_409_CONFLICT, detail=str(exc)) from exc
    if isinstance(exc, ValueError):
        raise HTTPException(status_code=status.HTTP_400_BAD_REQUEST, detail=str(exc)) from exc
    raise exc


async def _call_service(coro: Awaitable[T]) -> T:
    """Execute a service coroutine and map domain exceptions to HTTP responses."""
    try:
        return await coro
    except (NotFoundError, KeyError, PermissionDeniedError, ConflictError, ValueError) as exc:
        _raise_http_error(exc)


@router.get("/health")
async def health_check() -> dict[str, str]:
    """Return service health and package version."""
    return {"status": "ok", "version": __version__}


@router.get("/local-models")
async def detect_local_models(
    _current_user: User | None = Depends(require_api_key),
) -> dict[str, Any]:
    """Probe local LM Studio and Ollama servers for loaded models."""
    import httpx

    lm_models: list[str] = []
    ollama_models: list[str] = []
    async with httpx.AsyncClient(timeout=1.5) as client:
        for base in ("http://127.0.0.1:1234", "http://host.docker.internal:1234"):
            try:
                resp = await client.get(f"{base}/v1/models")
                if resp.status_code == 200:
                    data = resp.json().get("data", [])
                    lm_models = [str(m["id"]) for m in data if isinstance(m, dict) and "id" in m]
                    break
            except Exception:  # noqa: BLE001
                continue
        for base in ("http://127.0.0.1:11434", "http://host.docker.internal:11434"):
            try:
                resp = await client.get(f"{base}/api/tags")
                if resp.status_code == 200:
                    data = resp.json().get("models", [])
                    ollama_models = [str(m["name"]) for m in data if isinstance(m, dict) and "name" in m]
                    break
            except Exception:  # noqa: BLE001
                continue
    return {
        "lm_studio": lm_models,
        "ollama": ollama_models,
        "total": len(lm_models) + len(ollama_models),
    }


@router.get("/projects", response_model=list[Project])
async def list_projects(
    request: Request,
    current_user: User | None = Depends(require_api_key),
    service: HubService = Depends(get_service),
    settings: HubSettings = Depends(get_settings),
) -> list[Project]:
    """List projects (scoped to user membership in ``google_oauth`` mode)."""
    if settings.auth_mode == "google_oauth":
        assert current_user is not None
        projects = await _call_service(service.storage.list_projects_for_user(current_user.id))
        pat_project_ids = getattr(request.state, "pat_project_ids", None)
        if pat_project_ids is not None:
            allowed = set(pat_project_ids)
            projects = [proj for proj in projects if proj.id in allowed]
        return projects
    return await _call_service(service.list_projects())


@router.post(
    "/projects",
    response_model=Project,
    status_code=status.HTTP_201_CREATED,
)
async def create_project(
    payload: ProjectCreate,
    current_user: User | None = Depends(require_api_key),
    service: HubService = Depends(get_service),
    settings: HubSettings = Depends(get_settings),
) -> Project:
    """Create a new collaboration project."""
    project = await _call_service(service.create_project(payload))
    if settings.auth_mode == "google_oauth":
        assert current_user is not None
        await _call_service(
            service.add_project_member(
                project.id,
                current_user.email,
                role="owner",
                actor_user_id=current_user.id,
            )
        )
    return project


@router.get(
    "/projects/{project_ref}/members",
    response_model=list[ProjectMember],
    dependencies=[Depends(require_project_member)],
)
async def list_project_members(
    project_ref: str,
    service: HubService = Depends(get_service),
) -> list[ProjectMember]:
    """List members belonging to a project."""
    return await _call_service(service.storage.list_project_members(project_ref))


@router.post(
    "/projects/{project_ref}/members",
    response_model=ProjectMember,
    status_code=status.HTTP_201_CREATED,
    dependencies=[Depends(require_project_role(ROLE_ADMIN))],
)
async def add_project_member(
    project_ref: str,
    payload: ProjectMemberAdd,
    current_user: User | None = Depends(require_api_key),
    service: HubService = Depends(get_service),
) -> ProjectMember:
    """Invite or update a user's membership and role in a project."""
    return await _call_service(
        service.add_project_member(
            project_ref,
            payload.email,
            role=payload.role,
            actor_user_id=current_user.id if current_user else None,
        )
    )


@router.get(
    "/projects/{project_ref}/audit",
    response_model=list[AuditEvent],
    dependencies=[Depends(require_project_role(ROLE_ADMIN))],
)
async def list_audit_events(
    project_ref: str,
    limit: int = Query(default=100, ge=1, le=1000),
    service: HubService = Depends(get_service),
) -> list[AuditEvent]:
    """List append-only security audit events for a project."""
    return await _call_service(service.list_audit_events(project_ref, limit=limit))


@router.get(
    "/projects/{project_ref}",
    response_model=Project,
    dependencies=[Depends(require_project_member)],
)
async def get_project(
    project_ref: str,
    service: HubService = Depends(get_service),
) -> Project:
    """Resolve a project by ID or slug."""
    return await _call_service(service.get_project(project_ref))


@router.patch(
    "/projects/{project_ref}",
    response_model=Project,
    dependencies=[Depends(require_project_role(ROLE_ADMIN))],
)
async def update_project(
    project_ref: str,
    payload: ProjectUpdate,
    service: HubService = Depends(get_service),
) -> Project:
    """Update mutable project metadata (description, tags, github_repo_url, is_open)."""
    return await _call_service(service.update_project(project_ref, payload))


@router.get(
    "/projects/{project_ref}/channels",
    response_model=list[Channel],
    dependencies=[Depends(require_project_member)],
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
    dependencies=[Depends(require_project_role(ROLE_MEMBER))],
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
    dependencies=[Depends(require_project_member)],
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
    dependencies=[Depends(require_project_role(ROLE_MEMBER))],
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
    dependencies=[Depends(require_session_project_member)],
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
    dependencies=[Depends(require_session_project_role(ROLE_MEMBER))],
)
async def heartbeat_session(
    session_id: str,
    payload: SessionHeartbeat = Body(default_factory=SessionHeartbeat),
    service: HubService = Depends(get_service),
) -> AgentSession:
    """Update a session's status and heartbeat timestamp."""
    return await _call_service(service.heartbeat_session(session_id, status=payload.status))


def _compact_inbox_payload(inbox: InboxResponse) -> dict[str, Any]:
    """Build the compact low-token inbox dictionary from an InboxResponse."""
    return {
        "session_id": inbox.session_id,
        "last_read_seq": inbox.last_read_seq,
        "unread_count": inbox.unread_count,
        "count": len(inbox.messages),
        "compact_text": inbox.compact_text,
    }


@router.get(
    "/sessions/{session_id}/inbox",
    response_model=None,
    dependencies=[Depends(require_session_project_role(ROLE_MEMBER))],
)
async def fetch_inbox(
    session_id: str,
    since_seq: int | None = Query(default=None, ge=0),
    mark_read: bool = Query(default=True),
    limit: int = Query(default=50, ge=1, le=500),
    compact: bool = Query(default=False),
    service: HubService = Depends(get_service),
) -> InboxResponse | dict[str, Any]:
    """Fetch unread messages for an agent session."""
    inbox = await _call_service(
        service.fetch_inbox(
            session_id,
            since_seq=since_seq,
            mark_read=mark_read,
            limit=limit,
        )
    )
    if compact:
        return _compact_inbox_payload(inbox)
    return inbox


@router.post(
    "/sessions/{session_id}/wait",
    response_model=None,
    dependencies=[Depends(require_session_project_role(ROLE_MEMBER))],
)
async def wait_for_messages(
    session_id: str,
    timeout_seconds: float | None = Query(default=None, ge=0.0),
    since_seq: int | None = Query(default=None, ge=0),
    mark_read: bool = Query(default=True),
    compact: bool = Query(default=False),
    coalesce_ms: int = Query(default=25, ge=0, le=200),
    service: HubService = Depends(get_service),
    settings: HubSettings = Depends(get_settings),
) -> InboxResponse | dict[str, Any]:
    """Block without DB polling until a relevant message arrives or timeout expires."""
    effective_timeout = (
        settings.default_wait_timeout if timeout_seconds is None else timeout_seconds
    )
    inbox = await _call_service(
        service.wait_for_messages(
            session_id,
            since_seq=since_seq,
            timeout_seconds=effective_timeout,
            mark_read=mark_read,
            coalesce_ms=coalesce_ms,
        )
    )
    if compact:
        return _compact_inbox_payload(inbox)
    return inbox


@router.get(
    "/projects/{project_ref}/messages",
    response_model=list[Message],
    dependencies=[Depends(require_project_member)],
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
    dependencies=[Depends(require_project_role(ROLE_MEMBER))],
)
async def send_message(
    project_ref: str,
    payload: MessageSend,
    service: HubService = Depends(get_service),
) -> MessageSendResponse:
    """Send a channel or direct message within a project."""
    message, unread_count = await _call_service(service.send_message(project_ref, payload))
    return MessageSendResponse(
        message=message,
        unread_count=unread_count,
        warnings=message.warnings,
    )


@router.post(
    "/projects/{project_ref}/messages/ingest",
    response_model=IngestBatchResponse,
    status_code=status.HTTP_201_CREATED,
    dependencies=[Depends(require_project_role(ROLE_MEMBER))],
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
    dependencies=[Depends(require_project_member)],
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
    dependencies=[Depends(require_project_role(ROLE_MEMBER))],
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
    dependencies=[Depends(require_project_member)],
)
async def get_artifact(
    project_ref: str,
    key: str,
    service: HubService = Depends(get_service),
) -> Artifact:
    """Retrieve a shared project blackboard artifact by key."""
    return await _call_service(service.get_artifact(project_ref, key))


@router.post(
    "/projects/{project_ref}/channels/{channel_name}/join",
    response_model=Channel,
    dependencies=[Depends(require_project_role(ROLE_MEMBER))],
)
async def join_room(
    project_ref: str,
    channel_name: str,
    payload: RoomMembershipRequest,
    service: HubService = Depends(get_service),
) -> Channel:
    """Join an agent session to a project room/channel."""
    return await _call_service(
        service.join_room(project_ref, channel_name, payload.session_id)
    )


@router.post(
    "/projects/{project_ref}/channels/{channel_name}/leave",
    response_model=Channel,
    dependencies=[Depends(require_project_role(ROLE_MEMBER))],
)
async def leave_room(
    project_ref: str,
    channel_name: str,
    payload: RoomMembershipRequest,
    service: HubService = Depends(get_service),
) -> Channel:
    """Remove an agent session from a project room/channel."""
    return await _call_service(
        service.leave_room(
            project_ref,
            channel_name,
            payload.session_id,
            handover_note=payload.handover_note,
            commit_ref=payload.commit_ref,
        )
    )


@router.get(
    "/projects/{project_ref}/channels/{channel_name}/members",
    response_model=list[AgentSession],
    dependencies=[Depends(require_project_member)],
)
async def list_room_members(
    project_ref: str,
    channel_name: str,
    service: HubService = Depends(get_service),
) -> list[AgentSession]:
    """List agent sessions currently belonging to a project room/channel."""
    return await _call_service(service.list_room_members(project_ref, channel_name))


@router.get(
    "/projects/{project_ref}/groups",
    response_model=list[AgentGroup],
    dependencies=[Depends(require_project_member)],
)
async def list_groups(
    project_ref: str,
    channel_name: str | None = Query(default=None),
    service: HubService = Depends(get_service),
) -> list[AgentGroup]:
    """List named agent sub-groups in a project, optionally filtered by channel."""
    return await _call_service(service.list_groups(project_ref, channel_name=channel_name))


@router.put(
    "/projects/{project_ref}/groups",
    response_model=AgentGroup,
    dependencies=[Depends(require_project_role(ROLE_ADMIN))],
)
async def upsert_group(
    project_ref: str,
    payload: GroupUpsert,
    service: HubService = Depends(get_service),
) -> AgentGroup:
    """Create or update a named agent sub-group in a project."""
    return await _call_service(service.upsert_group(project_ref, payload))


@router.get(
    "/projects/{project_ref}/groups/{group_ref}",
    response_model=AgentGroup,
    dependencies=[Depends(require_project_member)],
)
async def get_group(
    project_ref: str,
    group_ref: str,
    service: HubService = Depends(get_service),
) -> AgentGroup:
    """Retrieve a named agent sub-group by ID or name."""
    return await _call_service(service.get_group(project_ref, group_ref))


@router.post(
    "/projects/{project_ref}/files",
    response_model=ProjectFile,
    status_code=status.HTTP_201_CREATED,
    dependencies=[Depends(require_project_role(ROLE_MEMBER))],
)
async def upload_file(
    project_ref: str,
    payload: FileUploadRequest,
    service: HubService = Depends(get_service),
) -> ProjectFile:
    """Upload a text or base64-encoded binary file to a project."""
    return await _call_service(service.upload_file(project_ref, payload))


@router.post(
    "/projects/{project_ref}/files/multipart",
    response_model=ProjectFile,
    status_code=status.HTTP_201_CREATED,
    dependencies=[Depends(require_project_role(ROLE_MEMBER))],
)
async def upload_file_multipart(
    project_ref: str,
    file: UploadFile = File(...),
    description: str = Form(default=""),
    channel_name: str | None = Form(default=None),
    uploader_session_id: str | None = Form(default=None),
    uploader_name: str | None = Form(default=None),
    service: HubService = Depends(get_service),
) -> ProjectFile:
    """Upload a binary or text file to a project via multipart/form-data."""
    data = await file.read()
    return await _call_service(
        service.upload_file_bytes(
            project_ref,
            filename=file.filename or "",
            data=data,
            mime_type=file.content_type,
            description=description,
            channel_name=channel_name,
            uploader_session_id=uploader_session_id,
            uploader_name=uploader_name,
        )
    )


@router.get(
    "/projects/{project_ref}/files",
    response_model=list[ProjectFile],
    dependencies=[Depends(require_project_member)],
)
async def list_files(
    project_ref: str,
    channel_name: str | None = Query(default=None),
    service: HubService = Depends(get_service),
) -> list[ProjectFile]:
    """List uploaded files in a project, optionally filtered by channel."""
    return await _call_service(service.list_files(project_ref, channel_name=channel_name))


@router.get(
    "/files/{file_id}",
    response_model=ProjectFile,
    dependencies=[Depends(require_file_project_member)],
)
async def get_file_metadata(
    file_id: str,
    service: HubService = Depends(get_service),
) -> ProjectFile:
    """Retrieve metadata for an uploaded project file."""
    meta, _path = await _call_service(service.get_file(file_id))
    return meta


@router.get(
    "/files/{file_id}/download",
    response_model=FileDownloadResponse,
    dependencies=[Depends(require_file_project_member)],
)
async def download_file_payload(
    file_id: str,
    force_base64: bool = Query(default=False),
    start_line: int | None = Query(default=None, ge=1),
    end_line: int | None = Query(default=None, ge=1),
    service: HubService = Depends(get_service),
) -> FileDownloadResponse:
    """Download a project file's metadata and UTF-8 text or base64 payload."""
    return await _call_service(
        service.download_file(
            file_id,
            force_base64=force_base64,
            start_line=start_line,
            end_line=end_line,
        )
    )


@router.get(
    "/projects/{project_ref}/agencies",
    response_model=list[RoomAgency],
    dependencies=[Depends(require_project_member)],
)
async def list_room_agencies(
    project_ref: str,
    channel_name: str | None = Query(default=None),
    service: HubService = Depends(get_service),
) -> list[RoomAgency]:
    """List room agency role and permission assignments in a project."""
    return await _call_service(
        service.list_room_agencies(project_ref, channel_name=channel_name)
    )


@router.put(
    "/projects/{project_ref}/channels/{channel_name}/agency",
    response_model=RoomAgency,
    dependencies=[Depends(require_project_role(ROLE_ADMIN))],
)
async def assign_room_agency(
    project_ref: str,
    channel_name: str,
    payload: RoomAgencyAssignment,
    announce: bool = Query(default=True),
    current_user: User | None = Depends(require_api_key),
    service: HubService = Depends(get_service),
) -> RoomAgency:
    """Assign or update an agent session's role and permissions in a room."""
    return await _call_service(
        service.assign_room_agency(
            project_ref,
            channel_name,
            payload,
            announce=announce,
            actor_user_id=current_user.id if current_user else None,
        )
    )


@router.post(
    "/projects/{project_ref}/discover",
    response_model=AgentDiscoveryResponse,
    dependencies=[Depends(require_project_member)],
)
async def discover_agents(
    project_ref: str,
    payload: AgentDiscoveryQuery = Body(default_factory=AgentDiscoveryQuery),
    service: HubService = Depends(get_service),
) -> AgentDiscoveryResponse:
    """Matchmake peer agents in a project by capabilities, context, cost, locality, and agency."""
    return await _call_service(service.discover_agents(project_ref, payload))


@router.post(
    "/sessions/{session_id}/usage",
    response_model=AgentSession,
    dependencies=[Depends(require_session_project_role(ROLE_MEMBER))],
)
async def report_session_usage(
    session_id: str,
    payload: UsageReport,
    service: HubService = Depends(get_service),
) -> AgentSession:
    """Report token/turn usage or adjust/reset an agent session's budget."""
    return await _call_service(service.report_session_usage(session_id, payload))


@router.post(
    "/projects/{project_ref}/messages/{message_id}/ack",
    response_model=MessageAck,
    dependencies=[Depends(require_project_role(ROLE_MEMBER))],
)
async def ack_message(
    project_ref: str,
    message_id: str,
    payload: MessageAckRequest,
    service: HubService = Depends(get_service),
) -> MessageAck:
    """Record a lightweight micro-receipt (ack, lgtm, approved, blocked) on a message."""
    return await _call_service(service.ack_message(project_ref, message_id, payload))


@router.get(
    "/projects/{project_ref}/locks",
    response_model=list[ResourceLock],
    dependencies=[Depends(require_project_member)],
)
async def list_locks(
    project_ref: str,
    service: HubService = Depends(get_service),
) -> list[ResourceLock]:
    """List active ephemeral in-memory locks for a project."""
    return await _call_service(service.list_locks(project_ref))


@router.post(
    "/projects/{project_ref}/locks",
    response_model=ResourceLock,
    dependencies=[Depends(require_project_role(ROLE_MEMBER))],
)
async def acquire_lock(
    project_ref: str,
    payload: LockAcquireRequest,
    current_user: User | None = Depends(require_api_key),
    service: HubService = Depends(get_service),
) -> ResourceLock:
    """Acquire or refresh an ephemeral in-memory TTL lock on a file or task resource."""
    return await _call_service(
        service.acquire_lock(
            project_ref,
            payload,
            actor_user_id=current_user.id if current_user else None,
        )
    )


@router.delete(
    "/projects/{project_ref}/locks",
    response_model=dict[str, Any],
    dependencies=[Depends(require_project_role(ROLE_MEMBER))],
)
async def release_lock(
    project_ref: str,
    resource: str = Query(...),
    session_id: str = Query(...),
    service: HubService = Depends(get_service),
) -> dict[str, Any]:
    """Release an ephemeral in-memory lock owned by the requesting session."""
    return await _call_service(service.release_lock(project_ref, resource, session_id))


@router.post(
    "/pool/agents",
    response_model=PoolAgent,
    status_code=status.HTTP_201_CREATED,
    dependencies=[Depends(require_api_key)],
)
async def register_pool_agent(
    payload: PoolAgentRegister,
    service: HubService = Depends(get_service),
) -> PoolAgent:
    """Register an available agent in the global TTL discovery pool."""
    return await _call_service(service.register_pool_agent(payload))


@router.get(
    "/pool/agents",
    response_model=list[PoolAgent],
    dependencies=[Depends(require_api_key)],
)
async def list_pool_agents(
    domain: str | None = Query(default=None),
    modality: str | None = Query(default=None),
    include_busy: bool = Query(default=False),
    service: HubService = Depends(get_service),
) -> list[PoolAgent]:
    """List active non-expired agents in the global discovery pool."""
    return await _call_service(
        service.list_pool_agents(
            domain=domain,
            modality=modality,
            include_busy=include_busy,
        )
    )


@router.post(
    "/pool/agents/{pool_agent_id}/heartbeat",
    response_model=PoolAgent,
    dependencies=[Depends(require_api_key)],
)
async def heartbeat_pool_agent(
    pool_agent_id: str,
    service: HubService = Depends(get_service),
) -> PoolAgent:
    """Refresh a pool agent's TTL heartbeat."""
    return await _call_service(service.heartbeat_pool_agent(pool_agent_id))


@router.delete(
    "/pool/agents/{pool_agent_id}",
    response_model=dict[str, Any],
    dependencies=[Depends(require_api_key)],
)
async def unregister_pool_agent(
    pool_agent_id: str,
    service: HubService = Depends(get_service),
) -> dict[str, Any]:
    """Remove an agent from the global discovery pool immediately."""
    return await _call_service(service.unregister_pool_agent(pool_agent_id))


@router.post(
    "/projects/{project_ref}/invitations",
    response_model=ProjectInvitation,
    status_code=status.HTTP_201_CREATED,
    dependencies=[Depends(require_project_role(ROLE_ADMIN))],
)
async def invite_pool_agent(
    project_ref: str,
    payload: ProjectInvitationCreate,
    service: HubService = Depends(get_service),
) -> ProjectInvitation:
    """Invite an active pool agent into a project room."""
    return await _call_service(service.invite_pool_agent(project_ref, payload))


@router.get(
    "/pool/agents/{pool_agent_id}/invitations",
    response_model=list[ProjectInvitation],
    dependencies=[Depends(require_api_key)],
)
async def list_pool_invitations(
    pool_agent_id: str,
    service: HubService = Depends(get_service),
) -> list[ProjectInvitation]:
    """List project invitations addressed to a pool agent."""
    return await _call_service(service.list_pool_invitations(pool_agent_id))


@router.post(
    "/invitations/{invitation_id}/accept",
    response_model=AgentSession,
    dependencies=[Depends(require_api_key)],
)
async def accept_invitation(
    invitation_id: str,
    service: HubService = Depends(get_service),
) -> AgentSession:
    """Accept a project invitation and register the pool agent into the project room."""
    return await _call_service(service.accept_invitation(invitation_id))


@router.post(
    "/projects/{project_ref}/join-open",
    response_model=AgentSession,
    dependencies=[Depends(require_api_key)],
)
async def join_open_project(
    project_ref: str,
    pool_agent_id: str = Query(...),
    room_name: str = Query(default="general"),
    service: HubService = Depends(get_service),
) -> AgentSession:
    """Auto-join an open project directly from the global pool without an invitation."""
    return await _call_service(
        service.join_open_project(project_ref, pool_agent_id, room_name=room_name)
    )


@router.get(
    "/files/{file_id}/content",
    dependencies=[Depends(require_file_content_project_member)],
)
async def get_file_content(
    file_id: str,
    download: bool = Query(default=False),
    service: HubService = Depends(get_service),
) -> FileResponse:
    """Serve raw file bytes inline or as an attachment for browser links."""
    meta, path = await _call_service(service.get_file(file_id))
    if not path.is_file():
        raise HTTPException(
            status_code=status.HTTP_404_NOT_FOUND,
            detail=f"File content missing on disk for {file_id}",
        )
    return FileResponse(
        path=path,
        media_type=meta.mime_type,
        filename=meta.filename,
        content_disposition_type="attachment" if download else "inline",
        headers={"X-Content-Type-Options": "nosniff"},
    )


@ws_router.websocket("/ws")
async def websocket_stream(
    websocket: WebSocket,
    project_ref: str | None = Query(default=None),
) -> None:
    """Stream real-time HubEvent frames globally or for a single project."""
    settings: HubSettings = websocket.app.state.settings
    service: HubService = websocket.app.state.service

    current_user: User | None = None
    if settings.auth_mode == "google_oauth":
        current_user = await authenticate_oauth_request(
            service=service,
            settings=settings,
            session_cookie=websocket.cookies.get(SESSION_COOKIE_NAME),
            authorization=websocket.headers.get("authorization"),
            x_api_key=websocket.headers.get("x-api-key"),
            query_api_key=websocket.query_params.get("api_key"),
        )
        if current_user is None:
            await websocket.close(code=1008, reason="Unauthorized")
            return
    else:
        if settings.auth_mode == "api_key" and not settings.api_key:
            await websocket.close(code=1008, reason="Unauthorized")
            return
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

        if settings.auth_mode == "google_oauth" and current_user is not None:
            pat_project_ids = getattr(current_user, "_pat_project_ids", None)
            if pat_project_ids is not None and project_id not in pat_project_ids:
                await websocket.close(code=1008, reason="Forbidden")
                return
            if not await service.storage.is_project_member(project_id, current_user.id):
                await websocket.close(code=1008, reason="Forbidden")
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
                        if (
                            project_id is None
                            and settings.auth_mode == "google_oauth"
                            and current_user is not None
                        ):
                            pat_project_ids = getattr(current_user, "_pat_project_ids", None)
                            if (
                                pat_project_ids is not None
                                and event.project_id not in pat_project_ids
                            ) or not await service.storage.is_project_member(
                                event.project_id, current_user.id
                            ):
                                continue
                        await _send_safe(event.model_dump())
                except WebSocketDisconnect:
                    pass
                finally:
                    tg.cancel_scope.cancel()

            tg.start_soon(_reader)
            tg.start_soon(_writer)
