"""Tests for rich project metadata and global TTL agent discovery pool, invitations, and auto-join."""

from __future__ import annotations

import json
import sqlite3
from pathlib import Path
from typing import Any

import httpx
import httpx2
import pytest
from fastapi import FastAPI
from mcp import ClientSession
from mcp.client.streamable_http import streamable_http_client

from agent_hub.config import HubSettings
from agent_hub.stdio_bridge import create_stdio_bridge
from agent_hub.storage import HubStorage


def _extract_tool_json(result: Any) -> Any:
    """Parse structured or text JSON content returned by an MCP tool call."""
    if getattr(result, "structuredContent", None) is not None:
        return result.structuredContent
    assert result.content, "Expected non-empty tool result content"
    return json.loads(result.content[0].text)


def _extract_tool_list(result: Any) -> list[Any]:
    """Parse a list-returning MCP tool call result across structuredContent or TextContent items."""
    structured = getattr(result, "structuredContent", None)
    if structured is not None:
        if isinstance(structured, dict) and "result" in structured and isinstance(structured["result"], list):
            return structured["result"]
        if isinstance(structured, list):
            return structured
    content = getattr(result, "content", None)
    if not content:
        return []
    return [json.loads(item.text) for item in content]


async def test_rich_project_metadata_create_get_list_patch_and_migration(
    api_client: httpx.AsyncClient,
    tmp_path: Path,
) -> None:
    """Verify project tags normalization, github_repo_url, is_open, PATCH updates, and legacy DB migration."""
    # 1. Create project with rich metadata
    create_resp = await api_client.post(
        "/api/v1/projects",
        json={
            "name": "Rich Repo Project",
            "slug": "rich-repo",
            "description": "  Initial description  ",
            "tags": ["  Python ", "AI", "python", "", "FastAPI "],
            "github_repo_url": "  https://github.com/example/rich-repo  ",
            "is_open": True,
        },
    )
    assert create_resp.status_code == 201
    proj = create_resp.json()
    assert proj["slug"] == "rich-repo"
    assert proj["description"] == "Initial description"
    assert proj["tags"] == ["python", "ai", "fastapi"]
    assert proj["github_repo_url"] == "https://github.com/example/rich-repo"
    assert proj["is_open"] is True

    # 2. Verify GET single and list projects preserve metadata
    fetched = (await api_client.get(f"/api/v1/projects/{proj['id']}")).json()
    assert fetched["tags"] == ["python", "ai", "fastapi"]
    assert fetched["github_repo_url"] == "https://github.com/example/rich-repo"
    assert fetched["is_open"] is True

    listed = (await api_client.get("/api/v1/projects")).json()
    assert len(listed) == 1
    assert listed[0]["tags"] == ["python", "ai", "fastapi"]
    assert listed[0]["is_open"] is True

    # 3. Partial PATCH updates only specified fields
    patch1 = await api_client.patch(
        f"/api/v1/projects/{proj['slug']}",
        json={
            "tags": ["Rust", "MCP", "rust"],
            "is_open": False,
        },
    )
    assert patch1.status_code == 200
    p1 = patch1.json()
    assert p1["description"] == "Initial description"
    assert p1["tags"] == ["rust", "mcp"]
    assert p1["github_repo_url"] == "https://github.com/example/rich-repo"
    assert p1["is_open"] is False

    # 4. PATCH clearing github_repo_url and updating description
    patch2 = await api_client.patch(
        f"/api/v1/projects/{proj['id']}",
        json={
            "description": "Updated description",
            "github_repo_url": "   ",
        },
    )
    assert patch2.status_code == 200
    p2 = patch2.json()
    assert p2["description"] == "Updated description"
    assert p2["github_repo_url"] is None
    assert p2["tags"] == ["rust", "mcp"]
    assert p2["is_open"] is False

    # 5. Legacy SQLite schema without tags_json / github_repo_url / is_open migrates cleanly
    legacy_db = tmp_path / "legacy_projects.db"
    conn = sqlite3.connect(legacy_db)
    conn.executescript(
        """
        CREATE TABLE projects (
            id TEXT PRIMARY KEY,
            slug TEXT NOT NULL UNIQUE,
            name TEXT NOT NULL,
            description TEXT NOT NULL DEFAULT '',
            created_at TEXT NOT NULL
        );
        INSERT INTO projects (id, slug, name, description, created_at)
        VALUES ('prj_legacy01', 'legacy-proj', 'Legacy Project', 'Old DB', '2026-01-01T00:00:00Z');
        """
    )
    conn.commit()
    conn.close()

    storage = HubStorage(str(legacy_db), files_dir=str(tmp_path / "legacy_files"))
    await storage.initialize()
    try:
        migrated = await storage.resolve_project("legacy-proj")
        assert migrated.tags == []
        assert migrated.github_repo_url is None
        assert migrated.is_open is False
    finally:
        await storage.close()


async def test_global_pool_ttl_expiry_heartbeat_and_unregister(
    api_client: httpx.AsyncClient,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Verify pool registration, capability filtering, heartbeat TTL refresh, auto-drop on expiry, and unregister."""
    fake_now = [1000.0]
    monkeypatch.setattr("agent_hub.service.time.monotonic", lambda: fake_now[0])

    # 1. Register two agents into global pool
    reg1 = await api_client.post(
        "/api/v1/pool/agents",
        json={
            "name": "pool-python-coder",
            "harness": "claude-code",
            "harness_session_id": "cc-pool-1",
            "role": "Backend Engineer",
            "capabilities": ["Python", "SQLite"],
            "profile": {
                "model_name": "claude-sonnet-4",
                "modalities": ["t2t"],
                "domains": ["python", "backend"],
                "locality": "cloud",
            },
            "ttl_seconds": 60,
        },
    )
    assert reg1.status_code == 201
    a1 = reg1.json()
    assert a1["id"].startswith("agt_pool_")
    assert a1["ttl_seconds"] == 60
    assert a1["harness"] == "claude-code"

    reg2 = await api_client.post(
        "/api/v1/pool/agents",
        json={
            "name": "pool-vision-reviewer",
            "harness": "antigravity",
            "role": "UI Reviewer",
            "capabilities": ["frontend"],
            "profile": {
                "model_name": "gemini-2.5-pro",
                "modalities": ["t2t", "ti2t"],
                "domains": ["frontend", "ui"],
            },
            "ttl_seconds": 120,
        },
    )
    assert reg2.status_code == 201
    a2 = reg2.json()
    assert a2["id"].startswith("agt_pool_")

    # 2. List and filter pool agents
    all_agents = (await api_client.get("/api/v1/pool/agents")).json()
    assert {a["id"] for a in all_agents} == {a1["id"], a2["id"]}

    py_agents = (await api_client.get("/api/v1/pool/agents", params={"domain": "PYTHON"})).json()
    assert [a["id"] for a in py_agents] == [a1["id"]]

    vision_agents = (await api_client.get("/api/v1/pool/agents", params={"modality": "ti2t"})).json()
    assert [a["id"] for a in vision_agents] == [a2["id"]]

    # 3. Advance clock to 1045s and refresh a1 via heartbeat (new expiry = 1045 + 60 = 1105s)
    fake_now[0] = 1045.0
    hb_resp = await api_client.post(f"/api/v1/pool/agents/{a1['id']}/heartbeat")
    assert hb_resp.status_code == 200
    assert hb_resp.json()["id"] == a1["id"]

    # 4. Advance clock to 1070s: a1 was refreshed so still alive; a2 (1000+120=1120) also alive
    fake_now[0] = 1070.0
    assert len((await api_client.get("/api/v1/pool/agents")).json()) == 2

    # 5. Advance clock past a1's refreshed expiry (1105s) -> a1 auto-dropped!
    fake_now[0] = 1106.0
    remaining = (await api_client.get("/api/v1/pool/agents")).json()
    assert [a["id"] for a in remaining] == [a2["id"]]

    expired_hb = await api_client.post(f"/api/v1/pool/agents/{a1['id']}/heartbeat")
    assert expired_hb.status_code == 404

    # 6. Explicit unregister immediately drops a2
    del_resp = await api_client.delete(f"/api/v1/pool/agents/{a2['id']}")
    assert del_resp.status_code == 200
    assert del_resp.json()["unregistered"] is True
    assert (await api_client.get("/api/v1/pool/agents")).json() == []


async def test_pool_invitations_accept_and_open_project_auto_join(
    api_client: httpx.AsyncClient,
) -> None:
    """Verify project invitations, acceptance into target room, and open vs closed project auto-join."""
    closed_proj = (
        await api_client.post(
            "/api/v1/projects",
            json={"name": "Closed Project", "slug": "closed-proj", "is_open": False},
        )
    ).json()
    open_proj = (
        await api_client.post(
            "/api/v1/projects",
            json={"name": "Open Project", "slug": "open-proj", "is_open": True},
        )
    ).json()

    pool_agent = (
        await api_client.post(
            "/api/v1/pool/agents",
            json={
                "name": "helper-agent",
                "harness": "opencode",
                "harness_session_id": "oc-helper-99",
                "role": "Helper",
                "capabilities": ["testing"],
                "max_concurrent_projects": 2,
                "ttl_seconds": 300,
            },
        )
    ).json()
    pool_id = pool_agent["id"]

    # 1. Auto-join on closed project must return 403 PermissionDeniedError
    denied = await api_client.post(
        f"/api/v1/projects/{closed_proj['slug']}/join-open",
        params={"pool_agent_id": pool_id, "room_name": "war-room"},
    )
    assert denied.status_code == 403
    assert "invitation is required" in denied.json()["detail"].lower()

    # 2. Invite pool agent to closed project's custom room
    inv_resp = await api_client.post(
        f"/api/v1/projects/{closed_proj['slug']}/invitations",
        json={
            "pool_agent_id": pool_id,
            "room_name": "review-room",
            "message": "Please review PR #42",
        },
    )
    assert inv_resp.status_code == 201
    inv = inv_resp.json()
    assert inv["id"].startswith("inv_")
    assert inv["project_id"] == closed_proj["id"]
    assert inv["project_slug"] == "closed-proj"
    assert inv["room_name"] == "review-room"
    assert inv["status"] == "pending"

    # 3. Pool agent lists its invitations
    invs = (await api_client.get(f"/api/v1/pool/agents/{pool_id}/invitations")).json()
    assert len(invs) == 1
    assert invs[0]["id"] == inv["id"]

    # 4. Accept invitation -> registers session into closed project's #review-room
    acc_resp = await api_client.post(f"/api/v1/invitations/{inv['id']}/accept")
    assert acc_resp.status_code == 200
    sess = acc_resp.json()
    assert sess["project_id"] == closed_proj["id"]
    assert sess["name"] == "helper-agent"
    assert sess["harness"] == "opencode"

    invs_after = (await api_client.get(f"/api/v1/pool/agents/{pool_id}/invitations")).json()
    assert invs_after[0]["status"] == "accepted"

    room_members = (
        await api_client.get(f"/api/v1/projects/{closed_proj['slug']}/channels/review-room/members")
    ).json()
    assert [m["id"] for m in room_members] == [sess["id"]]

    # 5. Auto-join on open project succeeds (200) and registers into requested room
    open_join = await api_client.post(
        f"/api/v1/projects/{open_proj['slug']}/join-open",
        params={"pool_agent_id": pool_id, "room_name": "dev-lounge"},
    )
    assert open_join.status_code == 200
    open_sess = open_join.json()
    assert open_sess["project_id"] == open_proj["id"]
    assert open_sess["name"] == "helper-agent"

    open_room_members = (
        await api_client.get(f"/api/v1/projects/{open_proj['slug']}/channels/dev-lounge/members")
    ).json()
    assert [m["id"] for m in open_room_members] == [open_sess["id"]]


async def test_pool_and_invitations_mcp_and_stdio_parity(
    hub_app: FastAPI,
) -> None:
    """Verify pool, invitation, and open-join MCP tools work identically over /mcp and stdio_bridge."""
    expected_tools = {
        "register_available_agent",
        "heartbeat_available_agent",
        "unregister_available_agent",
        "list_available_agents",
        "invite_agent_to_project",
        "accept_project_invitation",
        "join_open_project",
        "update_project",
    }

    # --- Part A: Streamable HTTP /mcp ---
    transport = httpx2.ASGITransport(app=hub_app)
    async with httpx2.AsyncClient(transport=transport, base_url="http://testserver") as http_client:
        async with streamable_http_client(
            "http://testserver/mcp",
            http_client=http_client,
        ) as (read_stream, write_stream):
            async with ClientSession(read_stream, write_stream) as session:
                await session.initialize()
                tool_names = {t.name for t in (await session.list_tools()).tools}
                assert expected_tools.issubset(tool_names)

                proj = _extract_tool_json(
                    await session.call_tool(
                        "create_project",
                        {
                            "name": "MCP Pool Project",
                            "slug": "mcp-pool-proj",
                            "tags": ["mcp", "pool"],
                            "github_repo_url": "https://github.com/example/mcp-pool",
                            "is_open": False,
                        },
                    )
                )
                assert proj["tags"] == ["mcp", "pool"]
                assert proj["is_open"] is False

                pool_agent = _extract_tool_json(
                    await session.call_tool(
                        "register_available_agent",
                        {
                            "name": "mcp-pool-worker",
                            "harness": "claude-code",
                            "capabilities": ["python"],
                            "ttl_seconds": 180,
                        },
                    )
                )
                assert pool_agent["id"].startswith("agt_pool_")

                hb = _extract_tool_json(
                    await session.call_tool(
                        "heartbeat_available_agent",
                        {"pool_agent_id": pool_agent["id"]},
                    )
                )
                assert hb["id"] == pool_agent["id"]

                listed = _extract_tool_list(
                    await session.call_tool("list_available_agents", {"domain": "python"})
                )
                assert [a["id"] for a in listed] == [pool_agent["id"]]

                # Closed project auto-join fails
                denied_call = await session.call_tool(
                    "join_open_project",
                    {"project_ref": proj["slug"], "pool_agent_id": pool_agent["id"]},
                )
                assert denied_call.is_error

                # Invite & accept
                inv = _extract_tool_json(
                    await session.call_tool(
                        "invite_agent_to_project",
                        {
                            "project_ref": proj["slug"],
                            "pool_agent_id": pool_agent["id"],
                            "room_name": "mcp-room",
                        },
                    )
                )
                accepted_sess = _extract_tool_json(
                    await session.call_tool(
                        "accept_project_invitation",
                        {"invitation_id": inv["id"]},
                    )
                )
                assert accepted_sess["project_id"] == proj["id"]

                # Update project to open and auto-join
                updated_proj = _extract_tool_json(
                    await session.call_tool(
                        "update_project",
                        {"project_ref": proj["slug"], "is_open": True},
                    )
                )
                assert updated_proj["is_open"] is True

                joined_sess = _extract_tool_json(
                    await session.call_tool(
                        "join_open_project",
                        {
                            "project_ref": proj["slug"],
                            "pool_agent_id": pool_agent["id"],
                            "room_name": "open-room",
                        },
                    )
                )
                assert joined_sess["project_id"] == proj["id"]

                unreg = _extract_tool_json(
                    await session.call_tool(
                        "unregister_available_agent",
                        {"pool_agent_id": pool_agent["id"]},
                    )
                )
                assert unreg["unregistered"] is True

    # --- Part B: stdio_bridge ---
    bridge = create_stdio_bridge(
        hub_url="http://testserver",
        transport=httpx.ASGITransport(app=hub_app),
    )
    b_proj = _extract_tool_json(
        await bridge.call_tool(
            "create_project",
            {
                "name": "Stdio Pool Project",
                "slug": "stdio-pool-proj",
                "tags": ["stdio"],
                "is_open": True,
            },
        )
    )
    assert b_proj["is_open"] is True

    b_pool = _extract_tool_json(
        await bridge.call_tool(
            "register_available_agent",
            {
                "name": "stdio-pool-worker",
                "harness": "chatgpt",
                "capabilities": ["research"],
                "ttl_seconds": 90,
            },
        )
    )
    assert b_pool["id"].startswith("agt_pool_")

    b_hb = _extract_tool_json(
        await bridge.call_tool(
            "heartbeat_available_agent",
            {"pool_agent_id": b_pool["id"]},
        )
    )
    assert b_hb["id"] == b_pool["id"]

    b_listed = _extract_tool_list(
        await bridge.call_tool("list_available_agents", {"domain": "research"})
    )
    assert [a["id"] for a in b_listed] == [b_pool["id"]]

    b_joined = _extract_tool_json(
        await bridge.call_tool(
            "join_open_project",
            {
                "project_ref": b_proj["slug"],
                "pool_agent_id": b_pool["id"],
                "room_name": "stdio-room",
            },
        )
    )
    assert b_joined["project_id"] == b_proj["id"]

    b_inv = _extract_tool_json(
        await bridge.call_tool(
            "invite_agent_to_project",
            {
                "project_ref": b_proj["slug"],
                "pool_agent_id": b_pool["id"],
                "room_name": "invite-room",
            },
        )
    )
    b_acc = _extract_tool_json(
        await bridge.call_tool(
            "accept_project_invitation",
            {"invitation_id": b_inv["id"]},
        )
    )
    assert b_acc["project_id"] == b_proj["id"]

    b_unreg = _extract_tool_json(
        await bridge.call_tool(
            "unregister_available_agent",
            {"pool_agent_id": b_pool["id"]},
        )
    )
    assert b_unreg["unregistered"] is True


async def test_project_max_agents_limit(hub_service) -> None:
    """Projects enforce max_agents capacity limit on new session registrations."""
    import pytest
    from agent_hub.models import ConflictError, ProjectCreate, ProjectUpdate, SessionRegister

    proj = await hub_service.create_project(
        ProjectCreate(name="Capped Project", slug="capped-proj", max_agents=2)
    )
    assert proj.max_agents == 2

    s1 = await hub_service.register_session(
        "capped-proj", SessionRegister(name="a1", harness="claude-code")
    )
    await hub_service.register_session(
        "capped-proj", SessionRegister(name="a2", harness="antigravity")
    )

    # 3rd new agent is rejected with ConflictError
    with pytest.raises(ConflictError, match="max_agents"):
        await hub_service.register_session(
            "capped-proj", SessionRegister(name="a3", harness="opencode")
        )

    # Reconnecting existing session s1 is still allowed
    reconnected = await hub_service.register_session(
        "capped-proj", SessionRegister(name="a1", harness="claude-code", session_id=s1.id)
    )
    assert reconnected.id == s1.id

    # Increasing max_agents allows a3 to join
    updated = await hub_service.update_project("capped-proj", ProjectUpdate(max_agents=3))
    assert updated.max_agents == 3
    s3 = await hub_service.register_session(
        "capped-proj", SessionRegister(name="a3", harness="opencode")
    )
    assert s3.id.startswith("agt_")


async def test_graceful_leave_releases_locks_and_posts_handoff(
    api_client: httpx.AsyncClient,
    hub_app: FastAPI,
) -> None:
    """Verify leave_room with handover_note & commit_ref releases locks, posts handoff, and warns on low budget."""
    proj = (
        await api_client.post(
            "/api/v1/projects",
            json={"name": "Handover Project", "slug": "handover-proj"},
        )
    ).json()

    worker = (
        await api_client.post(
            f"/api/v1/projects/{proj['slug']}/sessions",
            json={
                "name": "worker-1",
                "harness": "claude-code",
                "rooms": ["war-room"],
                "profile": {
                    "model_name": "claude-sonnet-4",
                    "max_turns": 3,
                    "token_budget_total": 1000,
                },
            },
        )
    ).json()
    peer = (
        await api_client.post(
            f"/api/v1/projects/{proj['slug']}/sessions",
            json={
                "name": "peer-admin",
                "harness": "antigravity",
                "rooms": ["war-room"],
            },
        )
    ).json()

    # Acquire locks for both worker and peer
    lock_worker = await api_client.post(
        f"/api/v1/projects/{proj['slug']}/locks",
        json={"resource": "file:service.py", "session_id": worker["id"], "ttl_seconds": 120},
    )
    assert lock_worker.status_code == 200
    lock_peer = await api_client.post(
        f"/api/v1/projects/{proj['slug']}/locks",
        json={"resource": "file:models.py", "session_id": peer["id"], "ttl_seconds": 120},
    )
    assert lock_peer.status_code == 200

    # Turn 1 (turns_remaining becomes 2, tokens 800 -> no low-budget warning yet)
    msg1 = (
        await api_client.post(
            f"/api/v1/projects/{proj['slug']}/messages",
            json={
                "sender_session_id": worker["id"],
                "channel_name": "war-room",
                "content": "Working on service.py",
                "metadata": {"tokens_used": 200},
            },
        )
    ).json()
    assert msg1["warnings"] == []

    # Turn 2 (turns_remaining becomes 1 -> budget-low handover warning triggered)
    msg2 = (
        await api_client.post(
            f"/api/v1/projects/{proj['slug']}/messages",
            json={
                "sender_session_id": worker["id"],
                "channel_name": "war-room",
                "content": "Almost done with service.py",
                "metadata": {"tokens_used": 100},
            },
        )
    ).json()
    assert any("Budget nearly exhausted" in w and "leave_room" in w for w in msg2["warnings"])

    # Worker calls leave_room with handover_note and commit_ref
    leave_resp = await api_client.post(
        f"/api/v1/projects/{proj['slug']}/channels/war-room/leave",
        json={
            "session_id": worker["id"],
            "handover_note": "Implemented service layer, tests ready",
            "commit_ref": "feat/handover@abc1234",
        },
    )
    assert leave_resp.status_code == 200
    left_ch = leave_resp.json()
    assert worker["id"] not in left_ch["member_session_ids"]
    assert peer["id"] in left_ch["member_session_ids"]

    # Worker's lock is released, while peer's lock remains active
    locks = (await api_client.get(f"/api/v1/projects/{proj['slug']}/locks")).json()
    assert [lk["resource"] for lk in locks] == ["file:models.py"]
    assert len(hub_app.state.service._locks) == 1

    # Peer sees the handoff message in #war-room with requires_ack=True
    inbox = (await api_client.get(f"/api/v1/sessions/{peer['id']}/inbox")).json()
    handoff_msgs = [m for m in inbox["messages"] if m["message_type"] == "handoff"]
    assert len(handoff_msgs) == 1
    hm = handoff_msgs[0]
    assert hm["channel_name"] == "war-room"
    assert hm["sender_session_id"] == worker["id"]
    assert hm["requires_ack"] is True
    assert "Graceful handover before leaving #war-room: Implemented service layer, tests ready" in hm["content"]
    assert "[commit/ref: feat/handover@abc1234]" in hm["content"]

