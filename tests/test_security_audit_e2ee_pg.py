"""Tests for Security Audit Log, Client-Side E2EE Rooms, and PostgresStorage selection."""

from __future__ import annotations

from pathlib import Path
from types import SimpleNamespace
from unittest.mock import AsyncMock, MagicMock, patch

import httpx
import pytest

from agent_hub.config import HubSettings, get_settings
from agent_hub.main import create_app
from agent_hub.models import AuditEvent
from agent_hub.postgres_storage import PostgresStorage
from agent_hub.service import HubService
from agent_hub.storage import HubStorage
from tests.conftest import _run_app_lifespan


async def test_audit_events_recording_and_rbac_enforcement(tmp_path: Path) -> None:
    """Verify automatic audit event recording and owner-vs-member RBAC on GET /audit."""
    settings = HubSettings(
        db_path=str(tmp_path / "audit_hub.db"),
        files_dir=str(tmp_path / "audit_files"),
        auth_mode="google_oauth",
        google_client_id="cid",
        google_client_secret="csecret",
        jwt_secret="test-audit-jwt-secret",
        public_base_url="http://testserver",
        log_level="WARNING",
    )
    app = create_app(settings)

    async with _run_app_lifespan(app):
        service: HubService = app.state.service
        transport = httpx.ASGITransport(app=app)
        async with httpx.AsyncClient(transport=transport, base_url="http://testserver") as client:
            owner = await service.upsert_google_user(
                email="owner@example.com",
                name="Owner",
                provider_sub="sub-owner",
            )
            member = await service.upsert_google_user(
                email="member@example.com",
                name="Member",
                provider_sub="sub-member",
            )

            # token.created audit event recorded via HubService
            owner_pat = (await service.create_user_token(owner.id, "owner-cli")).plaintext_token
            member_tok = await service.create_user_token(member.id, "member-cli")
            member_pat = member_tok.plaintext_token

            # Create project as owner -> triggers member.added for owner
            proj_resp = await client.post(
                "/api/v1/projects",
                json={"name": "Audit Swarm", "slug": "audit-swarm"},
                headers={"Authorization": f"Bearer {owner_pat}"},
            )
            assert proj_resp.status_code == 201
            project_id = proj_resp.json()["id"]

            # Add member via REST -> triggers member.added
            add_resp = await client.post(
                "/api/v1/projects/audit-swarm/members",
                json={"email": "member@example.com", "role": "member"},
                headers={"Authorization": f"Bearer {owner_pat}"},
            )
            assert add_resp.status_code == 201

            # Register session, update room agency, acquire lock -> triggers agency.updated & lock.acquired
            sess_resp = await client.post(
                "/api/v1/projects/audit-swarm/sessions",
                json={"name": "sec-agent", "harness": "claude-code"},
                headers={"Authorization": f"Bearer {owner_pat}"},
            )
            assert sess_resp.status_code == 201
            session_id = sess_resp.json()["id"]

            agency_resp = await client.put(
                "/api/v1/projects/audit-swarm/channels/general/agency",
                json={
                    "session_id": session_id,
                    "agency_role": "gatekeeper",
                    "objective_scope": "security review",
                },
                headers={"Authorization": f"Bearer {owner_pat}"},
            )
            assert agency_resp.status_code == 200

            lock_resp = await client.post(
                "/api/v1/projects/audit-swarm/locks",
                json={
                    "session_id": session_id,
                    "resource": "agent_hub/api.py",
                    "ttl_seconds": 60,
                },
                headers={"Authorization": f"Bearer {member_pat}"},
            )
            assert lock_resp.status_code == 200

            # Member gets 403 Forbidden on audit endpoint
            member_audit = await client.get(
                "/api/v1/projects/audit-swarm/audit",
                headers={"Authorization": f"Bearer {member_pat}"},
            )
            assert member_audit.status_code == 403

            # Owner gets 200 OK with expected audit actions
            owner_audit = await client.get(
                "/api/v1/projects/audit-swarm/audit",
                headers={"Authorization": f"Bearer {owner_pat}"},
            )
            assert owner_audit.status_code == 200
            events = [AuditEvent.model_validate(item) for item in owner_audit.json()]
            actions = {ev.action for ev in events}
            assert {"member.added", "agency.updated", "lock.acquired"}.issubset(actions)
            assert all(ev.project_id == project_id for ev in events)

            lock_events = [ev for ev in events if ev.action == "lock.acquired"]
            assert lock_events[0].target == "agent_hub/api.py"
            assert lock_events[0].actor_user_id == member.id
            assert lock_events[0].actor_session_id == session_id

            # Revoke member token -> triggers token.revoked
            revoked = await service.revoke_user_token(member.id, member_tok.token.id)
            assert revoked is True

            # Verify token.created and token.revoked are persisted in audit_events
            all_conn = service.storage._require_conn()
            cur = await all_conn.execute(
                "SELECT action, target, actor_user_id FROM audit_events WHERE project_id IS NULL"
            )
            global_rows = await cur.fetchall()
            await cur.close()
            global_actions = {(str(r["action"]), str(r["target"]), str(r["actor_user_id"])) for r in global_rows}
            assert ("token.created", member_tok.token.id, member.id) in global_actions
            assert ("token.revoked", member_tok.token.id, member.id) in global_actions


async def test_e2ee_channel_and_encrypted_message_relay(api_client: httpx.AsyncClient) -> None:
    """Verify e2ee_enabled=True room creation and encrypted=True message relay."""
    proj = (
        await api_client.post(
            "/api/v1/projects",
            json={"name": "E2EE Project", "slug": "e2ee-project"},
        )
    ).json()

    ch_resp = await api_client.post(
        "/api/v1/projects/e2ee-project/channels",
        json={
            "name": "vault-room",
            "topic": "Encrypted agent handoffs",
            "e2ee_enabled": True,
        },
    )
    assert ch_resp.status_code == 201
    channel = ch_resp.json()
    assert channel["name"] == "vault-room"
    assert channel["e2ee_enabled"] is True

    channels_list = (await api_client.get("/api/v1/projects/e2ee-project/channels")).json()
    by_name = {c["name"]: c for c in channels_list}
    assert by_name["general"]["e2ee_enabled"] is False
    assert by_name["vault-room"]["e2ee_enabled"] is True

    sender = (
        await api_client.post(
            "/api/v1/projects/e2ee-project/sessions",
            json={"name": "crypto-sender", "harness": "claude-code", "rooms": ["vault-room"]},
        )
    ).json()
    receiver = (
        await api_client.post(
            "/api/v1/projects/e2ee-project/sessions",
            json={"name": "crypto-receiver", "harness": "antigravity", "rooms": ["vault-room"]},
        )
    ).json()

    send_resp = await api_client.post(
        "/api/v1/projects/e2ee-project/messages",
        json={
            "sender_session_id": sender["id"],
            "channel_name": "vault-room",
            "content": "ciphertext:v1:ZmFrZWNpcGhlcnRleHQ=",
            "encrypted": True,
            "encryption_alg": "AES-256-GCM",
        },
    )
    assert send_resp.status_code == 201
    sent_msg = send_resp.json()["message"]
    assert sent_msg["encrypted"] is True
    assert sent_msg["encryption_alg"] == "AES-256-GCM"

    listed = (
        await api_client.get(
            f"/api/v1/projects/{proj['id']}/messages",
            params={"channel_name": "vault-room"},
        )
    ).json()
    assert len(listed) == 1
    assert listed[0]["encrypted"] is True
    assert listed[0]["encryption_alg"] == "AES-256-GCM"

    inbox = (await api_client.get(f"/api/v1/sessions/{receiver['id']}/inbox")).json()
    assert len(inbox["messages"]) == 1
    assert inbox["messages"][0]["encrypted"] is True
    assert inbox["messages"][0]["encryption_alg"] == "AES-256-GCM"


async def test_ui_contains_audit_log_and_e2ee_badges(api_client: httpx.AsyncClient) -> None:
    """Verify static index.html and app.js expose Security Audit Log and E2EE UI hooks."""
    html = (await api_client.get("/")).text
    assert 'id="rbac-audit-list"' in html
    assert 'id="btn-refresh-audit"' in html

    js = (await api_client.get("/static/app.js")).text
    assert "🔒 E2EE" in js
    assert "ch.e2ee_enabled" in js
    assert "m.encrypted" in js
    assert "/audit" in js


async def test_postgres_storage_import_and_service_selection(
    monkeypatch: pytest.MonkeyPatch,
    tmp_path: Path,
) -> None:
    """Verify PostgresStorage import and HubService selection when HUB_DATABASE_URL is configured."""
    default_service = HubService(
        HubSettings(
            db_path=str(tmp_path / "sqlite.db"),
            files_dir=str(tmp_path / "files"),
        )
    )
    assert isinstance(default_service.storage, HubStorage)

    monkeypatch.setenv("HUB_DATABASE_URL", "postgresql://user:pass@localhost:5432/agent_hub")
    pg_settings = get_settings()
    assert pg_settings.database_url == "postgresql://user:pass@localhost:5432/agent_hub"

    pg_service = HubService(pg_settings)
    assert isinstance(pg_service.storage, PostgresStorage)
    assert pg_service.storage.database_url == "postgresql://user:pass@localhost:5432/agent_hub"

    # Verify PostgresStorage has parity with HubStorage public async methods
    required_methods = [
        "initialize",
        "close",
        "create_project",
        "list_projects",
        "create_channel",
        "list_channels",
        "register_session",
        "send_message",
        "list_messages",
        "fetch_inbox",
        "upsert_artifact",
        "assign_room_agency",
        "add_project_member",
        "create_user_token",
        "revoke_user_token",
        "record_audit_event",
        "list_audit_events",
    ]
    for method_name in required_methods:
        assert callable(getattr(PostgresStorage, method_name))

    # Verify initialize() and close() with mocked asyncpg pool
    mock_conn = AsyncMock()
    mock_conn.transaction = MagicMock(
        return_value=AsyncMock(__aenter__=AsyncMock(return_value=None), __aexit__=AsyncMock(return_value=None))
    )
    mock_pool = AsyncMock()
    mock_pool.acquire = MagicMock(
        return_value=AsyncMock(__aenter__=AsyncMock(return_value=mock_conn), __aexit__=AsyncMock(return_value=None))
    )
    mock_asyncpg = SimpleNamespace(create_pool=AsyncMock(return_value=mock_pool))

    with patch("agent_hub.postgres_storage.asyncpg", mock_asyncpg):
        await pg_service.storage.initialize()
        mock_asyncpg.create_pool.assert_awaited_once_with(pg_settings.database_url)
        mock_conn.execute.assert_awaited_once()
        await pg_service.storage.close()
        mock_pool.close.assert_awaited_once()
