"""Multi-user Google OAuth2, HMAC-SHA256 session cookies, and Personal Access Tokens."""

from __future__ import annotations

import base64
import hashlib
import hmac
import json
import logging
import secrets
import time
from typing import Any
from urllib.parse import urlencode

import httpx
from fastapi import APIRouter, Depends, HTTPException, Request, Response, status
from fastapi.responses import RedirectResponse

from agent_hub.config import HubSettings
from agent_hub.models import NotFoundError, User, UserToken, UserTokenCreate, UserTokenCreated, ValidationError
from agent_hub.service import HubService

logger = logging.getLogger(__name__)

SESSION_COOKIE_NAME = "hub_session"
OAUTH_STATE_COOKIE_NAME = "hub_oauth_state"
SESSION_TTL_SECONDS = 60 * 60 * 24 * 7  # 7 days

_GOOGLE_AUTH_URL = "https://accounts.google.com/o/oauth2/v2/auth"
_GOOGLE_TOKEN_URL = "https://oauth2.googleapis.com/token"
_GOOGLE_USERINFO_URL = "https://www.googleapis.com/oauth2/v3/userinfo"

auth_router = APIRouter(prefix="/auth", tags=["auth"])


def _b64url_encode(raw: bytes) -> str:
    return base64.urlsafe_b64encode(raw).rstrip(b"=").decode("ascii")


def _b64url_decode(data: str) -> bytes:
    padding = "=" * (-len(data) % 4)
    return base64.urlsafe_b64decode(data + padding)


def create_session_token(
    user: User,
    secret: str,
    ttl_seconds: int = SESSION_TTL_SECONDS,
) -> str:
    """Create an HMAC-SHA256 signed session token containing user claims."""
    now = int(time.time())
    payload = {
        "sub": user.id,
        "email": user.email,
        "name": user.name,
        "avatar_url": user.avatar_url,
        "provider": user.provider,
        "created_at": user.created_at,
        "iat": now,
        "exp": now + ttl_seconds,
    }
    payload_bytes = json.dumps(payload, separators=(",", ":"), sort_keys=True).encode("utf-8")
    payload_b64 = _b64url_encode(payload_bytes)
    sig = hmac.new(secret.encode("utf-8"), payload_b64.encode("ascii"), hashlib.sha256).digest()
    return f"{payload_b64}.{_b64url_encode(sig)}"


def verify_session_token(token: str, secret: str) -> User | None:
    """Verify an HMAC-SHA256 signed session token and return the User, or None if invalid/expired."""
    if not token or "." not in token:
        return None
    parts = token.split(".", 1)
    if len(parts) != 2:
        return None
    payload_b64, sig_b64 = parts
    if not payload_b64 or not sig_b64:
        return None

    expected_sig = hmac.new(
        secret.encode("utf-8"),
        payload_b64.encode("ascii"),
        hashlib.sha256,
    ).digest()
    try:
        provided_sig = _b64url_decode(sig_b64)
    except Exception:
        return None

    if not hmac.compare_digest(expected_sig, provided_sig):
        return None

    try:
        payload = json.loads(_b64url_decode(payload_b64).decode("utf-8"))
    except Exception:
        return None

    if not isinstance(payload, dict):
        return None

    exp = payload.get("exp")
    if isinstance(exp, (int, float)) and exp < int(time.time()):
        return None

    user_id = payload.get("sub")
    email = payload.get("email")
    if not isinstance(user_id, str) or not user_id or not isinstance(email, str) or not email:
        return None

    return User(
        id=user_id,
        email=email,
        name=str(payload.get("name") or ""),
        avatar_url=str(payload.get("avatar_url") or ""),
        provider=str(payload.get("provider") or "google"),
        created_at=str(payload.get("created_at") or ""),
    )


def _extract_bearer(authorization: str | None) -> str | None:
    if not authorization:
        return None
    scheme, _, token = authorization.partition(" ")
    if scheme.lower() != "bearer" or not token:
        return None
    return token.strip()


async def authenticate_oauth_request(
    *,
    service: HubService,
    settings: HubSettings,
    session_cookie: str | None = None,
    authorization: str | None = None,
    x_api_key: str | None = None,
    query_api_key: str | None = None,
) -> User | None:
    """Resolve an authenticated User from PAT credentials or an HMAC-signed session cookie."""
    bearer = _extract_bearer(authorization)
    for candidate in (bearer, x_api_key, query_api_key):
        if candidate and candidate.strip().startswith("hub_pat_"):
            user = await service.storage.authenticate_pat(candidate.strip())
            if user is not None:
                return user

    if session_cookie:
        user = verify_session_token(session_cookie, settings.jwt_secret)
        if user is not None:
            return user

    return None


def _get_settings(request: Request) -> HubSettings:
    return request.app.state.settings


def _get_service(request: Request) -> HubService:
    return request.app.state.service


async def get_current_user(
    request: Request,
    service: HubService = Depends(_get_service),
    settings: HubSettings = Depends(_get_settings),
) -> User | None:
    """Authenticate current user in ``google_oauth`` mode; return ``None`` in other modes."""
    if settings.auth_mode != "google_oauth":
        request.state.pat_project_ids = None
        return None

    user = await authenticate_oauth_request(
        service=service,
        settings=settings,
        session_cookie=request.cookies.get(SESSION_COOKIE_NAME),
        authorization=request.headers.get("authorization"),
        x_api_key=request.headers.get("x-api-key"),
        query_api_key=request.query_params.get("api_key"),
    )
    if user is None:
        raise HTTPException(
            status_code=status.HTTP_401_UNAUTHORIZED,
            detail="Authentication required",
            headers={"WWW-Authenticate": "Bearer"},
        )
    request.state.pat_project_ids = getattr(user, "_pat_project_ids", None)
    return user


async def _require_authenticated_user(
    request: Request,
    service: HubService = Depends(_get_service),
    settings: HubSettings = Depends(_get_settings),
) -> User:
    user = await get_current_user(request, service, settings)
    if user is None:
        raise HTTPException(
            status_code=status.HTTP_401_UNAUTHORIZED,
            detail="Multi-user authentication is not active",
            headers={"WWW-Authenticate": "Bearer"},
        )
    return user


def _build_google_redirect_uri(request: Request, settings: HubSettings) -> str:
    if settings.public_base_url:
        return f"{settings.public_base_url.rstrip('/')}/auth/google/callback"
    return str(request.url_for("google_oauth_callback"))


@auth_router.get("/me")
async def auth_me(
    request: Request,
    service: HubService = Depends(_get_service),
    settings: HubSettings = Depends(_get_settings),
) -> dict[str, Any]:
    """Return active auth mode and current authenticated user (or null if anonymous)."""
    user: User | None = None
    if settings.auth_mode == "google_oauth":
        user = await authenticate_oauth_request(
            service=service,
            settings=settings,
            session_cookie=request.cookies.get(SESSION_COOKIE_NAME),
            authorization=request.headers.get("authorization"),
            x_api_key=request.headers.get("x-api-key"),
            query_api_key=request.query_params.get("api_key"),
        )
    return {
        "auth_mode": settings.auth_mode,
        "user": user.model_dump() if user else None,
    }


@auth_router.get("/google/login")
async def google_login(
    request: Request,
    settings: HubSettings = Depends(_get_settings),
) -> RedirectResponse:
    """Redirect the browser to Google's OAuth2 authorization consent screen."""
    if settings.auth_mode != "google_oauth" or not settings.google_client_id:
        raise HTTPException(
            status_code=status.HTTP_400_BAD_REQUEST,
            detail="Google OAuth is not enabled or configured",
        )

    state = secrets.token_urlsafe(24)
    redirect_uri = _build_google_redirect_uri(request, settings)
    params = urlencode(
        {
            "client_id": settings.google_client_id,
            "redirect_uri": redirect_uri,
            "response_type": "code",
            "scope": "openid email profile",
            "access_type": "offline",
            "prompt": "select_account",
            "state": state,
        }
    )
    response = RedirectResponse(
        url=f"{_GOOGLE_AUTH_URL}?{params}",
        status_code=status.HTTP_302_FOUND,
    )
    response.set_cookie(
        key=OAUTH_STATE_COOKIE_NAME,
        value=state,
        httponly=True,
        samesite="lax",
        max_age=600,
        path="/",
    )
    return response


@auth_router.get("/google/callback", name="google_oauth_callback")
async def google_oauth_callback(
    request: Request,
    code: str | None = None,
    state: str | None = None,
    error: str | None = None,
    service: HubService = Depends(_get_service),
    settings: HubSettings = Depends(_get_settings),
) -> RedirectResponse:
    """Handle Google OAuth2 callback, upsert user, issue session cookie, and redirect to ``/``."""
    if settings.auth_mode != "google_oauth" or not settings.google_client_id or not settings.google_client_secret:
        raise HTTPException(
            status_code=status.HTTP_400_BAD_REQUEST,
            detail="Google OAuth is not enabled or configured",
        )
    if error:
        raise HTTPException(
            status_code=status.HTTP_400_BAD_REQUEST,
            detail=f"Google OAuth error: {error}",
        )
    if not code:
        raise HTTPException(
            status_code=status.HTTP_400_BAD_REQUEST,
            detail="Missing authorization code",
        )

    expected_state = request.cookies.get(OAUTH_STATE_COOKIE_NAME)
    if expected_state and (not state or not hmac.compare_digest(expected_state, state)):
        raise HTTPException(
            status_code=status.HTTP_400_BAD_REQUEST,
            detail="Invalid OAuth state",
        )

    redirect_uri = _build_google_redirect_uri(request, settings)
    async with httpx.AsyncClient(timeout=15.0) as client:
        token_resp = await client.post(
            _GOOGLE_TOKEN_URL,
            data={
                "code": code,
                "client_id": settings.google_client_id,
                "client_secret": settings.google_client_secret,
                "redirect_uri": redirect_uri,
                "grant_type": "authorization_code",
            },
        )
        if token_resp.status_code != 200:
            logger.warning("Google token exchange failed: %s", token_resp.text)
            raise HTTPException(
                status_code=status.HTTP_401_UNAUTHORIZED,
                detail="Failed to exchange Google authorization code",
            )
        token_data = token_resp.json()
        access_token = token_data.get("access_token")
        if not access_token:
            raise HTTPException(
                status_code=status.HTTP_401_UNAUTHORIZED,
                detail="Google token response missing access_token",
            )

        userinfo_resp = await client.get(
            _GOOGLE_USERINFO_URL,
            headers={"Authorization": f"Bearer {access_token}"},
        )
        if userinfo_resp.status_code != 200:
            logger.warning("Google userinfo fetch failed: %s", userinfo_resp.text)
            raise HTTPException(
                status_code=status.HTTP_401_UNAUTHORIZED,
                detail="Failed to fetch Google user profile",
            )
        userinfo = userinfo_resp.json()

    email = userinfo.get("email")
    if not email:
        raise HTTPException(
            status_code=status.HTTP_400_BAD_REQUEST,
            detail="Google user profile did not include an email address",
        )

    user = await service.storage.upsert_google_user(
        email=str(email),
        name=str(userinfo.get("name") or email),
        avatar_url=str(userinfo.get("picture") or ""),
        provider_sub=str(userinfo.get("sub")) if userinfo.get("sub") else None,
    )
    session_token = create_session_token(user, settings.jwt_secret)

    response = RedirectResponse(url="/", status_code=status.HTTP_302_FOUND)
    response.set_cookie(
        key=SESSION_COOKIE_NAME,
        value=session_token,
        httponly=True,
        samesite="lax",
        max_age=SESSION_TTL_SECONDS,
        path="/",
    )
    response.delete_cookie(key=OAUTH_STATE_COOKIE_NAME, path="/")
    return response


@auth_router.post("/logout")
async def logout(response: Response) -> dict[str, bool]:
    """Clear the session cookie."""
    response.delete_cookie(key=SESSION_COOKIE_NAME, path="/")
    return {"logged_out": True}


@auth_router.get("/tokens", response_model=list[UserToken])
async def list_tokens(
    current_user: User = Depends(_require_authenticated_user),
    service: HubService = Depends(_get_service),
) -> list[UserToken]:
    """List personal access tokens owned by the authenticated user."""
    return await service.storage.list_user_tokens(current_user.id)


@auth_router.post(
    "/tokens",
    response_model=UserTokenCreated,
    status_code=status.HTTP_201_CREATED,
)
async def create_token(
    payload: UserTokenCreate,
    current_user: User = Depends(_require_authenticated_user),
    service: HubService = Depends(_get_service),
) -> UserTokenCreated:
    """Create a personal access token (``hub_pat_...``) for the authenticated user."""
    try:
        return await service.create_user_token(
            current_user.id,
            payload.name,
            expires_days=payload.expires_days,
            project_ids=payload.project_ids,
        )
    except NotFoundError as exc:
        raise HTTPException(status_code=status.HTTP_404_NOT_FOUND, detail=str(exc)) from exc
    except ValidationError as exc:
        raise HTTPException(status_code=status.HTTP_400_BAD_REQUEST, detail=str(exc)) from exc


@auth_router.delete("/tokens/{token_id}")
async def revoke_token(
    token_id: str,
    current_user: User = Depends(_require_authenticated_user),
    service: HubService = Depends(_get_service),
) -> dict[str, Any]:
    """Revoke a personal access token owned by the authenticated user."""
    revoked = await service.revoke_user_token(current_user.id, token_id)
    if not revoked:
        raise HTTPException(
            status_code=status.HTTP_404_NOT_FOUND,
            detail=f"Token '{token_id}' not found or already revoked",
        )
    return {"revoked": True, "token_id": token_id}
