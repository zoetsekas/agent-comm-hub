"""Multi-user Google OAuth, Personal Access Token (PAT), and project membership tests."""

from __future__ import annotations

from collections.abc import AsyncIterator
from pathlib import Path
from unittest.mock import AsyncMock, MagicMock, patch

import httpx
import pytest
from fastapi import FastAPI
from fastapi.testclient import TestClient

from agent_hub.auth import (
    SESSION_COOKIE_NAME,
    create_session_token,
    verify_session_token,
)
from agent_hub.config import HubSettings
from agent_hub.main import create_app
from agent_hub.service import HubService
from tests.conftest import _run_app_lifespan


@pytest.fixture
def oauth_settings(tmp_path: Path) -> HubSettings:
    """Create HubSettings configured for multi-user google_oauth mode."""
    return HubSettings(
        db_path=str(tmp_path / "oauth_hub.db"),
        files_dir=str(tmp_path / "oauth_files"),
        auth_mode="google_oauth",
        google_client_id="test-google-client-id",
        google_client_secret="test-google-client-secret",
        jwt_secret="test-jwt-secret-key-for-hmac-signing",
        public_base_url="http://testserver",
        log_level="WARNING",
        default_wait_timeout=2.0,
        max_wait_timeout=5.0,
    )


@pytest.fixture
async def oauth_app(oauth_settings: HubSettings) -> AsyncIterator[FastAPI]:
    """Provide a FastAPI app with google_oauth auth_mode enabled."""
    app = create_app(oauth_settings)
    async with _run_app_lifespan(app):
        yield app


@pytest.fixture
async def oauth_client(oauth_app: FastAPI) -> AsyncIterator[httpx.AsyncClient]:
    """Provide an async httpx client bound to the google_oauth ASGI app."""
    transport = httpx.ASGITransport(app=oauth_app)
    async with httpx.AsyncClient(transport=transport, base_url="http://testserver") as client:
        yield client


async def test_session_token_hmac_roundtrip_tamper_and_expiry(
    oauth_app: FastAPI,
    oauth_settings: HubSettings,
) -> None:
    """HMAC-SHA256 session tokens verify cleanly and reject tampering or expiry."""
    service: HubService = oauth_app.state.service
    user = await service.storage.upsert_google_user(
        email="alice@example.com",
        name="Alice",
        avatar_url="https://example.com/a.png",
        provider_sub="sub-alice",
    )

    token = create_session_token(user, oauth_settings.jwt_secret)
    verified = verify_session_token(token, oauth_settings.jwt_secret)
    assert verified is not None
    assert verified.id == user.id
    assert verified.email == "alice@example.com"

    # Wrong secret fails verification
    assert verify_session_token(token, "wrong-secret") is None

    # Tampered payload fails verification
    payload_part, sig_part = token.split(".", 1)
    tampered = f"{payload_part[:-1]}X.{sig_part}"
    assert verify_session_token(tampered, oauth_settings.jwt_secret) is None

    # Expired token fails verification
    expired_token = create_session_token(user, oauth_settings.jwt_secret, ttl_seconds=-10)
    assert verify_session_token(expired_token, oauth_settings.jwt_secret) is None


async def test_multiuser_pat_and_project_membership_isolation(
    oauth_app: FastAPI,
    oauth_client: httpx.AsyncClient,
    oauth_settings: HubSettings,
) -> None:
    """Verify 401 unauthenticated, PAT creation/revocation, owner auto-join, and 403 isolation."""
    service: HubService = oauth_app.state.service

    # 1. Health and /auth/me work without auth; /api/v1/projects returns 401
    health = await oauth_client.get("/api/v1/health")
    assert health.status_code == 200

    me_anon = await oauth_client.get("/auth/me")
    assert me_anon.status_code == 200
    assert me_anon.json() == {"auth_mode": "google_oauth", "user": None}

    unauth_projects = await oauth_client.get("/api/v1/projects")
    assert unauth_projects.status_code == 401

    # 2. Create User A and User B via upsert_google_user
    user_a = await service.storage.upsert_google_user(
        email="alice@example.com",
        name="Alice",
        avatar_url="",
        provider_sub="google-sub-a",
    )
    user_b = await service.storage.upsert_google_user(
        email="bob@example.com",
        name="Bob",
        avatar_url="",
        provider_sub="google-sub-b",
    )

    # 3. User A mints a PAT via /auth/tokens (using session cookie) and uses it via Bearer
    cookie_a = create_session_token(user_a, oauth_settings.jwt_secret)
    pat_resp = await oauth_client.post(
        "/auth/tokens",
        json={"name": "alice-cli", "expires_days": 30},
        headers={"Cookie": f"{SESSION_COOKIE_NAME}={cookie_a}"},
    )
    assert pat_resp.status_code == 201
    pat_data = pat_resp.json()
    pat_a = pat_data["plaintext_token"]
    pat_a_id = pat_data["token"]["id"]
    assert pat_a.startswith("hub_pat_")
    assert len(pat_a) == len("hub_pat_") + 32

    # Verify /auth/tokens lists it and /auth/me resolves User A via PAT
    tokens_list = await oauth_client.get(
        "/auth/tokens",
        headers={"Authorization": f"Bearer {pat_a}"},
    )
    assert tokens_list.status_code == 200
    assert len(tokens_list.json()) == 1
    assert tokens_list.json()[0]["id"] == pat_a_id

    me_a = await oauth_client.get(
        "/auth/me",
        headers={"X-API-Key": pat_a},
    )
    assert me_a.status_code == 200
    assert me_a.json()["user"]["id"] == user_a.id

    # 4. User A creates project team-alpha (auto-added as owner)
    create_proj = await oauth_client.post(
        "/api/v1/projects",
        json={"name": "Team Alpha", "slug": "team-alpha", "description": "Alpha workspace"},
        headers={"Authorization": f"Bearer {pat_a}"},
    )
    assert create_proj.status_code == 201
    project_alpha = create_proj.json()
    assert project_alpha["slug"] == "team-alpha"

    # Members list shows User A as owner
    members_a = await oauth_client.get(
        "/api/v1/projects/team-alpha/members",
        headers={"Authorization": f"Bearer {pat_a}"},
    )
    assert members_a.status_code == 200
    assert len(members_a.json()) == 1
    assert members_a.json()[0]["user_id"] == user_a.id
    assert members_a.json()[0]["role"] == "owner"

    # User A creates a session and uploads a file in team-alpha
    sess_resp = await oauth_client.post(
        "/api/v1/projects/team-alpha/sessions",
        json={"name": "alpha-agent", "harness": "claude-code"},
        headers={"Authorization": f"Bearer {pat_a}"},
    )
    assert sess_resp.status_code == 201
    session_id = sess_resp.json()["id"]

    file_resp = await oauth_client.post(
        "/api/v1/projects/team-alpha/files",
        json={"filename": "secret.txt", "content_text": "alpha-only"},
        headers={"Authorization": f"Bearer {pat_a}"},
    )
    assert file_resp.status_code == 201
    file_id = file_resp.json()["id"]

    # 5. User B creates their own PAT and sees empty project list, gets 403 on team-alpha
    pat_b_created = await service.storage.create_user_token(user_b.id, "bob-cli")
    pat_b = pat_b_created.plaintext_token

    b_projects = await oauth_client.get(
        "/api/v1/projects",
        headers={"Authorization": f"Bearer {pat_b}"},
    )
    assert b_projects.status_code == 200
    assert b_projects.json() == []

    for method, url in [
        ("GET", "/api/v1/projects/team-alpha"),
        ("GET", "/api/v1/projects/team-alpha/channels"),
        ("GET", "/api/v1/projects/team-alpha/messages"),
        ("GET", "/api/v1/projects/team-alpha/members"),
        ("GET", f"/api/v1/sessions/{session_id}"),
        ("GET", f"/api/v1/files/{file_id}/content?api_key={pat_b}"),
    ]:
        denied = await oauth_client.request(
            method,
            url,
            headers={"Authorization": f"Bearer {pat_b}"},
        )
        assert denied.status_code == 403, f"Expected 403 for {method} {url}, got {denied.status_code}"

    # 6. User A invites User B to team-alpha -> User B can now access everything
    invite_resp = await oauth_client.post(
        "/api/v1/projects/team-alpha/members",
        json={"email": "bob@example.com", "role": "member"},
        headers={"Authorization": f"Bearer {pat_a}"},
    )
    assert invite_resp.status_code == 201
    assert invite_resp.json()["user_id"] == user_b.id
    assert invite_resp.json()["role"] == "member"

    b_projects_after = await oauth_client.get(
        "/api/v1/projects",
        headers={"Authorization": f"Bearer {pat_b}"},
    )
    assert b_projects_after.status_code == 200
    assert [p["slug"] for p in b_projects_after.json()] == ["team-alpha"]

    b_get_proj = await oauth_client.get(
        "/api/v1/projects/team-alpha",
        headers={"Authorization": f"Bearer {pat_b}"},
    )
    assert b_get_proj.status_code == 200

    b_send_msg = await oauth_client.post(
        "/api/v1/projects/team-alpha/messages",
        json={"sender_name": "Bob", "content": "Hello team alpha!"},
        headers={"Authorization": f"Bearer {pat_b}"},
    )
    assert b_send_msg.status_code == 201

    b_file = await oauth_client.get(f"/api/v1/files/{file_id}/content?api_key={pat_b}")
    assert b_file.status_code == 200
    assert b_file.text == "alpha-only"

    # 7. Revoke User A's PAT -> subsequent requests with pat_a return 401
    revoke_resp = await oauth_client.delete(
        f"/auth/tokens/{pat_a_id}",
        headers={"Authorization": f"Bearer {pat_a}"},
    )
    assert revoke_resp.status_code == 200
    assert revoke_resp.json()["revoked"] is True

    revoked_attempt = await oauth_client.get(
        "/api/v1/projects",
        headers={"Authorization": f"Bearer {pat_a}"},
    )
    assert revoked_attempt.status_code == 401


async def test_google_oauth_login_callback_and_logout(
    oauth_client: httpx.AsyncClient,
) -> None:
    """Test /auth/google/login redirect, /auth/google/callback cookie issue, and /auth/logout."""
    login_resp = await oauth_client.get("/auth/google/login", follow_redirects=False)
    assert login_resp.status_code == 302
    location = login_resp.headers["location"]
    assert location.startswith("https://accounts.google.com/o/oauth2/v2/auth?")
    assert "client_id=test-google-client-id" in location
    assert "redirect_uri=http%3A%2F%2Ftestserver%2Fauth%2Fgoogle%2Fcallback" in location
    state_cookie = login_resp.cookies.get("hub_oauth_state")
    assert state_cookie

    mock_token_resp = MagicMock()
    mock_token_resp.status_code = 200
    mock_token_resp.json.return_value = {"access_token": "google-access-token"}

    mock_userinfo_resp = MagicMock()
    mock_userinfo_resp.status_code = 200
    mock_userinfo_resp.json.return_value = {
        "sub": "google-sub-carol",
        "email": "carol@example.com",
        "name": "Carol",
        "picture": "https://example.com/carol.png",
    }

    mock_http_client = AsyncMock()
    mock_http_client.post.return_value = mock_token_resp
    mock_http_client.get.return_value = mock_userinfo_resp
    mock_http_client.__aenter__.return_value = mock_http_client
    mock_http_client.__aexit__.return_value = None

    with patch("agent_hub.auth.httpx.AsyncClient", return_value=mock_http_client):
        cb_resp = await oauth_client.get(
            f"/auth/google/callback?code=auth-code-123&state={state_cookie}",
            headers={"Cookie": f"hub_oauth_state={state_cookie}"},
            follow_redirects=False,
        )

    assert cb_resp.status_code == 302
    assert cb_resp.headers["location"] == "/"
    session_cookie = cb_resp.cookies.get(SESSION_COOKIE_NAME)
    assert session_cookie

    me_resp = await oauth_client.get(
        "/auth/me",
        headers={"Cookie": f"{SESSION_COOKIE_NAME}={session_cookie}"},
    )
    assert me_resp.status_code == 200
    assert me_resp.json()["user"]["email"] == "carol@example.com"

    # Logout clears cookie
    logout_resp = await oauth_client.post("/auth/logout")
    assert logout_resp.status_code == 200
    assert logout_resp.json() == {"logged_out": True}
    assert "hub_session=" in logout_resp.headers.get("set-cookie", "")


def test_websocket_multiuser_auth_and_membership(tmp_path: Path) -> None:
    """WebSocket /ws enforces PAT/session auth and project membership in google_oauth mode."""
    from starlette.websockets import WebSocketDisconnect

    settings = HubSettings(
        db_path=str(tmp_path / "ws_oauth.db"),
        files_dir=str(tmp_path / "ws_oauth_files"),
        auth_mode="google_oauth",
        jwt_secret="ws-oauth-secret",
        log_level="WARNING",
    )
    app = create_app(settings)
    with TestClient(app) as client:
        # Unauthenticated WS rejected
        with pytest.raises(WebSocketDisconnect):
            with client.websocket_connect("/ws"):
                pass

        # Create users via portal on TestClient
        service: HubService = app.state.service
        assert client.portal is not None
        user_a = client.portal.call(
            service.storage.upsert_google_user, "alice@example.com", "Alice", "", "sub-a"
        )
        user_b = client.portal.call(
            service.storage.upsert_google_user, "bob@example.com", "Bob", "", "sub-b"
        )
        pat_a = client.portal.call(service.storage.create_user_token, user_a.id, "ws-a").plaintext_token
        pat_b = client.portal.call(service.storage.create_user_token, user_b.id, "ws-b").plaintext_token

        proj = client.post(
            "/api/v1/projects",
            json={"name": "WS OAuth Project", "slug": "ws-oauth"},
            headers={"Authorization": f"Bearer {pat_a}"},
        ).json()

        # Non-member User B rejected on project-scoped WS
        with pytest.raises(WebSocketDisconnect):
            with client.websocket_connect(f"/ws?project_ref=ws-oauth&api_key={pat_b}"):
                pass

        # Member User A connects and receives pong
        with client.websocket_connect(f"/ws?project_ref=ws-oauth&api_key={pat_a}") as ws:
            ws.send_json({"action": "ping"})
            assert ws.receive_json() == {"event_type": "pong"}


async def test_project_rbac_role_enforcement(
    oauth_app: FastAPI,
    oauth_client: httpx.AsyncClient,
) -> None:
    """Enforce viewer/member/admin/owner RBAC across project endpoints."""
    service: HubService = oauth_app.state.service

    owner = await service.storage.upsert_google_user("owner@example.com", "Owner", "", "sub-owner")
    admin = await service.storage.upsert_google_user("admin@example.com", "Admin", "", "sub-admin")
    member = await service.storage.upsert_google_user("member@example.com", "Member", "", "sub-member")
    viewer = await service.storage.upsert_google_user("viewer@example.com", "Viewer", "", "sub-viewer")
    target_user = await service.storage.upsert_google_user("newbie@example.com", "Newbie", "", "sub-newbie")

    pat_owner = (await service.storage.create_user_token(owner.id, "owner-pat")).plaintext_token
    pat_admin = (await service.storage.create_user_token(admin.id, "admin-pat")).plaintext_token
    pat_member = (await service.storage.create_user_token(member.id, "member-pat")).plaintext_token
    pat_viewer = (await service.storage.create_user_token(viewer.id, "viewer-pat")).plaintext_token

    # Owner creates project -> auto-added as owner
    proj_resp = await oauth_client.post(
        "/api/v1/projects",
        json={"name": "RBAC Project", "slug": "rbac-proj"},
        headers={"Authorization": f"Bearer {pat_owner}"},
    )
    assert proj_resp.status_code == 201
    proj_id = proj_resp.json()["id"]
    assert await service.get_project_member_role(proj_id, owner.id) == "owner"

    # Owner adds admin, member, and viewer
    for email, role in [
        ("admin@example.com", "admin"),
        ("member@example.com", "member"),
        ("viewer@example.com", "viewer"),
    ]:
        r = await oauth_client.post(
            "/api/v1/projects/rbac-proj/members",
            json={"email": email, "role": role},
            headers={"Authorization": f"Bearer {pat_owner}"},
        )
        assert r.status_code == 201, r.text

    # Seed a session, message, and pool agent for RBAC checks
    sess = (
        await oauth_client.post(
            "/api/v1/projects/rbac-proj/sessions",
            json={"name": "rbac-agent", "harness": "claude-code"},
            headers={"Authorization": f"Bearer {pat_owner}"},
        )
    ).json()
    msg_id = (
        await oauth_client.post(
            "/api/v1/projects/rbac-proj/messages",
            json={"sender_name": "Owner", "content": "Seed msg", "requires_ack": True},
            headers={"Authorization": f"Bearer {pat_owner}"},
        )
    ).json()["message"]["id"]
    pool_agent = (
        await oauth_client.post(
            "/api/v1/pool/agents",
            json={"name": "pool-worker", "harness": "opencode", "capabilities": ["python"]},
            headers={"Authorization": f"Bearer {pat_owner}"},
        )
    ).json()

    # 1. Viewer: read endpoints succeed (200), write/member/admin endpoints return 403
    for get_url in [
        "/api/v1/projects/rbac-proj/messages",
        "/api/v1/projects/rbac-proj/files",
        "/api/v1/projects/rbac-proj/artifacts",
        "/api/v1/projects/rbac-proj/channels",
        "/api/v1/projects/rbac-proj/sessions",
        "/api/v1/projects/rbac-proj/groups",
        "/api/v1/projects/rbac-proj/agencies",
        "/api/v1/projects/rbac-proj/members",
    ]:
        resp = await oauth_client.get(get_url, headers={"Authorization": f"Bearer {pat_viewer}"})
        assert resp.status_code == 200, f"Viewer GET {get_url} returned {resp.status_code}"

    for method, url, body in [
        ("POST", "/api/v1/projects/rbac-proj/messages", {"sender_name": "Viewer", "content": "nope"}),
        ("POST", "/api/v1/projects/rbac-proj/files", {"filename": "v.txt", "content_text": "nope"}),
        ("PUT", "/api/v1/projects/rbac-proj/artifacts", {"key": "k1", "content": "nope"}),
        ("POST", "/api/v1/projects/rbac-proj/channels/general/join", {"session_id": sess["id"]}),
        ("POST", "/api/v1/projects/rbac-proj/channels/general/leave", {"session_id": sess["id"]}),
        (
            "POST",
            f"/api/v1/projects/rbac-proj/messages/{msg_id}/ack",
            {"session_id": sess["id"], "status": "ack"},
        ),
        ("POST", "/api/v1/projects/rbac-proj/members", {"email": target_user.email, "role": "viewer"}),
    ]:
        resp = await oauth_client.request(
            method, url, json=body, headers={"Authorization": f"Bearer {pat_viewer}"}
        )
        assert resp.status_code == 403, f"Expected 403 for viewer {method} {url}, got {resp.status_code}"

    # 2. Member: member write endpoints succeed, admin endpoints return 403
    m_msg = await oauth_client.post(
        "/api/v1/projects/rbac-proj/messages",
        json={"sender_name": "Member", "content": "member hello"},
        headers={"Authorization": f"Bearer {pat_member}"},
    )
    assert m_msg.status_code == 201

    m_file = await oauth_client.post(
        "/api/v1/projects/rbac-proj/files",
        json={"filename": "m.txt", "content_text": "ok"},
        headers={"Authorization": f"Bearer {pat_member}"},
    )
    assert m_file.status_code == 201

    m_art = await oauth_client.put(
        "/api/v1/projects/rbac-proj/artifacts",
        json={"key": "member-doc", "content": "draft"},
        headers={"Authorization": f"Bearer {pat_member}"},
    )
    assert m_art.status_code == 200

    m_ack = await oauth_client.post(
        f"/api/v1/projects/rbac-proj/messages/{msg_id}/ack",
        json={"session_id": sess["id"], "status": "ack"},
        headers={"Authorization": f"Bearer {pat_member}"},
    )
    assert m_ack.status_code == 200

    for method, url, body in [
        ("PATCH", "/api/v1/projects/rbac-proj", {"description": "hijack"}),
        ("POST", "/api/v1/projects/rbac-proj/members", {"email": target_user.email, "role": "viewer"}),
        ("POST", "/api/v1/projects/rbac-proj/invitations", {"pool_agent_id": pool_agent["id"], "room_name": "general"}),
        (
            "PUT",
            "/api/v1/projects/rbac-proj/channels/general/agency",
            {"session_id": sess["id"], "agency_role": "observer"},
        ),
        (
            "PUT",
            "/api/v1/projects/rbac-proj/groups",
            {"name": "core-team", "member_session_ids": [sess["id"]]},
        ),
    ]:
        resp = await oauth_client.request(
            method, url, json=body, headers={"Authorization": f"Bearer {pat_member}"}
        )
        assert resp.status_code == 403, f"Expected 403 for member {method} {url}, got {resp.status_code}"

    # 3. Admin and Owner succeed on all admin endpoints
    for token in (pat_admin, pat_owner):
        assert (
            await oauth_client.patch(
                "/api/v1/projects/rbac-proj",
                json={"description": "Updated by admin/owner"},
                headers={"Authorization": f"Bearer {token}"},
            )
        ).status_code == 200
        assert (
            await oauth_client.post(
                "/api/v1/projects/rbac-proj/members",
                json={"email": target_user.email, "role": "viewer"},
                headers={"Authorization": f"Bearer {token}"},
            )
        ).status_code == 201
        assert (
            await oauth_client.post(
                "/api/v1/projects/rbac-proj/invitations",
                json={"pool_agent_id": pool_agent["id"], "room_name": "general"},
                headers={"Authorization": f"Bearer {token}"},
            )
        ).status_code == 201
        assert (
            await oauth_client.put(
                "/api/v1/projects/rbac-proj/channels/general/agency",
                json={"session_id": sess["id"], "agency_role": "gatekeeper"},
                headers={"Authorization": f"Bearer {token}"},
            )
        ).status_code == 200
        assert (
            await oauth_client.put(
                "/api/v1/projects/rbac-proj/groups",
                json={"name": "core-team", "member_session_ids": [sess["id"]]},
                headers={"Authorization": f"Bearer {token}"},
            )
        ).status_code == 200
