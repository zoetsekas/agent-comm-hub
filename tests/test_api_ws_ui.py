"""Integration tests for REST endpoints, WebSocket stream, auth, and Web UI static files."""

from __future__ import annotations

import httpx
from fastapi import FastAPI
from starlette.testclient import TestClient
from starlette.websockets import WebSocketDisconnect


async def test_rest_end_to_end_workflow(api_client: httpx.AsyncClient) -> None:
    """Verify projects, channels, sessions, DMs, inbox, ingest, and artifacts over REST."""
    health = await api_client.get("/api/v1/health")
    assert health.status_code == 200
    assert health.json()["status"] == "ok"

    # Create project & confirm conflict on duplicate slug
    create_resp = await api_client.post(
        "/api/v1/projects",
        json={"name": "REST Swarm", "slug": "rest-swarm", "description": "API test"},
    )
    assert create_resp.status_code == 201
    project = create_resp.json()
    assert project["id"].startswith("prj_")
    assert project["slug"] == "rest-swarm"

    dup_resp = await api_client.post(
        "/api/v1/projects",
        json={"name": "Duplicate", "slug": "rest-swarm"},
    )
    assert dup_resp.status_code == 409

    # Register two sessions across different harnesses
    s1_resp = await api_client.post(
        "/api/v1/projects/rest-swarm/sessions",
        json={
            "name": "claude-dev",
            "harness": "claude-code",
            "harness_session_id": "cc-rest-1",
            "role": "Backend",
            "rooms": ["transcripts"],
        },
    )
    assert s1_resp.status_code == 201
    s1 = s1_resp.json()

    s2_resp = await api_client.post(
        f"/api/v1/projects/{project['id']}/sessions",
        json={"name": "agy-qa", "harness": "antigravity"},
    )
    assert s2_resp.status_code == 201
    s2 = s2_resp.json()

    # Heartbeat
    hb_resp = await api_client.post(
        f"/api/v1/sessions/{s2['id']}/heartbeat",
        json={"status": "busy"},
    )
    assert hb_resp.status_code == 200
    assert hb_resp.json()["status"] == "busy"

    # Send channel message & human UI message & private DM
    msg_resp = await api_client.post(
        "/api/v1/projects/rest-swarm/messages",
        json={
            "sender_session_id": s1["id"],
            "channel_name": "general",
            "message_type": "proposal",
            "content": "Ready for review",
            "requires_ack": True,
        },
    )
    assert msg_resp.status_code == 201
    assert msg_resp.json()["unread_count"] == 0

    human_resp = await api_client.post(
        "/api/v1/projects/rest-swarm/messages",
        json={
            "sender_name": "human-lead",
            "sender_harness": "human-ui",
            "channel_name": "general",
            "message_type": "human",
            "content": "Proceed to phase 2",
        },
    )
    assert human_resp.status_code == 201
    assert human_resp.json()["message"]["sender_session_id"] is None

    dm_resp = await api_client.post(
        "/api/v1/projects/rest-swarm/messages",
        json={
            "sender_session_id": s2["id"],
            "channel_name": None,
            "recipient_session_id": s1["id"],
            "message_type": "answer",
            "content": "ACK privately",
        },
    )
    assert dm_resp.status_code == 201
    assert dm_resp.json()["unread_count"] == 2  # s2 hasn't read s1's proposal or human message

    # Batch ingest
    ingest_resp = await api_client.post(
        "/api/v1/projects/rest-swarm/messages/ingest",
        json={
            "auto_register_sessions": True,
            "default_channel": "transcripts",
            "messages": [
                {
                    "sender_name": "opencode-1",
                    "sender_harness": "opencode",
                    "sender_harness_session_id": "oc-77",
                    "content": "Imported lint report",
                }
            ],
        },
    )
    assert ingest_resp.status_code == 201
    ingest_data = ingest_resp.json()
    assert ingest_data["ingested_count"] == 1
    assert len(ingest_data["created_sessions"]) == 1

    # Fetch inbox for s1 (should receive human message, DM from s2, and ingested message)
    inbox_resp = await api_client.get(f"/api/v1/sessions/{s1['id']}/inbox")
    assert inbox_resp.status_code == 200
    inbox_data = inbox_resp.json()
    assert len(inbox_data["messages"]) == 3
    assert inbox_data["unread_count"] == 0

    # Shared blackboard artifact versioning
    art1 = await api_client.put(
        "/api/v1/projects/rest-swarm/artifacts",
        json={"key": "plan", "title": "Plan", "content": "Step 1"},
    )
    assert art1.status_code == 200
    assert art1.json()["version"] == 1

    art2 = await api_client.put(
        "/api/v1/projects/rest-swarm/artifacts",
        json={"key": "plan", "content": "Step 1 & 2"},
    )
    assert art2.status_code == 200
    assert art2.json()["version"] == 2

    art_get = await api_client.get("/api/v1/projects/rest-swarm/artifacts/plan")
    assert art_get.status_code == 200
    assert art_get.json()["content"] == "Step 1 & 2"


async def test_optional_api_key_authentication(auth_api_client: httpx.AsyncClient) -> None:
    """When HUB_API_KEY is set, protected routes require X-API-Key or Bearer, while /health is open."""
    # /api/v1/health remains accessible without auth
    health = await auth_api_client.get("/api/v1/health")
    assert health.status_code == 200

    # Missing key -> 401
    no_auth = await auth_api_client.get("/api/v1/projects")
    assert no_auth.status_code == 401

    # Wrong key -> 401
    bad_auth = await auth_api_client.get(
        "/api/v1/projects",
        headers={"X-API-Key": "wrong-key"},
    )
    assert bad_auth.status_code == 401

    # Valid X-API-Key -> 200
    ok_x_key = await auth_api_client.get(
        "/api/v1/projects",
        headers={"X-API-Key": "test-secret-hub-key"},
    )
    assert ok_x_key.status_code == 200

    # Valid Authorization: Bearer -> 201
    ok_bearer = await auth_api_client.post(
        "/api/v1/projects",
        json={"name": "Authed Project"},
        headers={"Authorization": "Bearer test-secret-hub-key"},
    )
    assert ok_bearer.status_code == 201


async def test_web_ui_static_serving(api_client: httpx.AsyncClient) -> None:
    """Root HTML and static JS/CSS assets are served with HTTP 200."""
    index_resp = await api_client.get("/")
    assert index_resp.status_code == 200
    assert "text/html" in index_resp.headers["content-type"]
    assert "Agent Comm Hub" in index_resp.text

    js_resp = await api_client.get("/static/app.js")
    assert js_resp.status_code == 200
    assert "apiFetch" in js_resp.text

    css_resp = await api_client.get("/static/styles.css")
    assert css_resp.status_code == 200
    assert len(css_resp.text) > 100


def test_websocket_live_events_and_ping_pong(tmp_path) -> None:
    """WebSocket /ws streams session.updated, message.created, and replies pong to ping."""
    from agent_hub.config import HubSettings
    from agent_hub.main import create_app

    app = create_app(
        HubSettings(
            db_path=str(tmp_path / "ws_test.db"),
            files_dir=str(tmp_path / "ws_files"),
            log_level="WARNING",
        )
    )
    with TestClient(app) as client:
        p1 = client.post("/api/v1/projects", json={"name": "WS Project"}).json()
        p2 = client.post("/api/v1/projects", json={"name": "Other WS Project"}).json()

        with client.websocket_connect(f"/ws?project_ref={p1['slug']}") as ws:
            # Ping / pong heartbeat
            ws.send_json({"action": "ping"})
            pong = ws.receive_json()
            assert pong == {"event_type": "pong"}

            # Event in other project must NOT arrive on p1-filtered stream
            client.post(
                f"/api/v1/projects/{p2['id']}/messages",
                json={"sender_name": "other", "content": "Ignored event"},
            )

            # Registering a session emits session.updated
            sess_resp = client.post(
                f"/api/v1/projects/{p1['id']}/sessions",
                json={"name": "ws-agent", "harness": "antigravity"},
            )
            assert sess_resp.status_code == 201
            session_event = ws.receive_json()
            assert session_event["event_type"] == "session.updated"
            assert session_event["project_id"] == p1["id"]
            assert session_event["data"]["name"] == "ws-agent"

            # Sending a message emits message.created
            msg_resp = client.post(
                f"/api/v1/projects/{p1['id']}/messages",
                json={
                    "sender_session_id": sess_resp.json()["id"],
                    "channel_name": "general",
                    "content": "Live WS broadcast!",
                },
            )
            assert msg_resp.status_code == 201
            msg_event = ws.receive_json()
            assert msg_event["event_type"] == "message.created"
            assert msg_event["project_id"] == p1["id"]
            assert msg_event["data"]["content"] == "Live WS broadcast!"


def test_websocket_api_key_enforcement(tmp_path) -> None:
    """WebSocket /ws rejects unauthorized clients and accepts valid ?api_key=."""
    from agent_hub.config import HubSettings
    from agent_hub.main import create_app

    app: FastAPI = create_app(
        HubSettings(
            db_path=str(tmp_path / "ws_auth.db"),
            files_dir=str(tmp_path / "ws_auth_files"),
            api_key="ws-secret",
            log_level="WARNING",
        )
    )
    with TestClient(app) as client:
        try:
            with client.websocket_connect("/ws") as ws:
                ws.receive_json()
            raise AssertionError("Expected unauthorized WebSocket connection to fail")
        except WebSocketDisconnect as exc:
            assert exc.code == 1008

        with client.websocket_connect("/ws?api_key=ws-secret") as ws:
            ws.send_json({"action": "ping"})
            assert ws.receive_json() == {"event_type": "pong"}
