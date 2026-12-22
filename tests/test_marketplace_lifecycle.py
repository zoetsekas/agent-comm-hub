"""Tests for pool agent concurrency limits, busy/available lifecycle, invitation events, and reputation."""

from __future__ import annotations

import asyncio

import httpx
import pytest

from agent_hub.models import (
    ConflictError,
    MessageAckRequest,
    MessageSend,
    PoolAgentRegister,
    ProjectCreate,
    ProjectInvitationCreate,
    SessionRegister,
)
from agent_hub.service import HubService


async def test_pool_agent_capacity_busy_filtering_and_leave_room_release(
    api_client: httpx.AsyncClient,
) -> None:
    """Verify max_concurrent_projects=1 blocks double-booking, hides busy agents by default, and frees on leave_room."""
    p1 = (
        await api_client.post(
            "/api/v1/projects",
            json={"name": "Marketplace Alpha", "slug": "mkt-alpha", "is_open": True},
        )
    ).json()
    p2 = (
        await api_client.post(
            "/api/v1/projects",
            json={"name": "Marketplace Beta", "slug": "mkt-beta", "is_open": True},
        )
    ).json()

    agent = (
        await api_client.post(
            "/api/v1/pool/agents",
            json={
                "name": "solo-worker",
                "harness": "claude-code",
                "capabilities": ["python"],
                "max_concurrent_projects": 1,
            },
        )
    ).json()
    pool_id = agent["id"]
    assert agent["max_concurrent_projects"] == 1
    assert agent["status"] == "available"
    assert agent["active_project_ids"] == []
    assert agent["reputation_score"] == 1.0

    # Invite and accept into p1
    inv1 = (
        await api_client.post(
            f"/api/v1/projects/{p1['slug']}/invitations",
            json={
                "pool_agent_id": pool_id,
                "room_name": "work-room",
                "deadline_minutes": 90,
            },
        )
    ).json()
    assert inv1["deadline_minutes"] == 90

    acc1 = await api_client.post(f"/api/v1/invitations/{inv1['id']}/accept")
    assert acc1.status_code == 200
    sess1 = acc1.json()

    # Busy agent is excluded by default, included when include_busy=true
    default_pool = (await api_client.get("/api/v1/pool/agents")).json()
    assert default_pool == []

    all_pool = (
        await api_client.get("/api/v1/pool/agents", params={"include_busy": "true"})
    ).json()
    assert len(all_pool) == 1
    assert all_pool[0]["id"] == pool_id
    assert all_pool[0]["status"] == "busy"
    assert all_pool[0]["active_project_ids"] == [p1["id"]]

    # Double-booking via join-open on p2 must fail with 409 ConflictError
    join_p2 = await api_client.post(
        f"/api/v1/projects/{p2['slug']}/join-open",
        params={"pool_agent_id": pool_id, "room_name": "general"},
    )
    assert join_p2.status_code == 409
    assert "max_concurrent_projects" in join_p2.json()["detail"]

    # Double-booking via invitation accept on p2 must also fail with 409 ConflictError
    inv2 = (
        await api_client.post(
            f"/api/v1/projects/{p2['slug']}/invitations",
            json={"pool_agent_id": pool_id, "room_name": "general"},
        )
    ).json()
    acc2 = await api_client.post(f"/api/v1/invitations/{inv2['id']}/accept")
    assert acc2.status_code == 409
    assert "max_concurrent_projects" in acc2.json()["detail"]

    # Leaving the room in p1 returns the pool agent to "available"
    leave_resp = await api_client.post(
        f"/api/v1/projects/{p1['slug']}/channels/work-room/leave",
        json={"session_id": sess1["id"], "handover_note": "Done with Alpha"},
    )
    assert leave_resp.status_code == 200

    available_pool = (await api_client.get("/api/v1/pool/agents")).json()
    assert len(available_pool) == 1
    assert available_pool[0]["id"] == pool_id
    assert available_pool[0]["status"] == "available"
    assert available_pool[0]["active_project_ids"] == []

    # Now the pool agent can join p2
    join_p2_retry = await api_client.post(
        f"/api/v1/projects/{p2['slug']}/join-open",
        params={"pool_agent_id": pool_id, "room_name": "general"},
    )
    assert join_p2_retry.status_code == 200


async def test_invitation_created_event_and_capacity_service_level(
    hub_service: HubService,
) -> None:
    """Verify invitation.created broker event and ConflictError at service layer."""
    p1 = await hub_service.create_project(
        ProjectCreate(name="Broker Alpha", slug="broker-alpha", is_open=True)
    )
    p2 = await hub_service.create_project(
        ProjectCreate(name="Broker Beta", slug="broker-beta", is_open=True)
    )

    pool_agent = await hub_service.register_pool_agent(
        PoolAgentRegister(
            name="evented-worker",
            harness="antigravity",
            capabilities=["design"],
            max_concurrent_projects=1,
        )
    )

    async with hub_service.broker.subscribe(project_id=p1.id) as queue:
        invitation = await hub_service.invite_pool_agent(
            p1.slug,
            ProjectInvitationCreate(
                pool_agent_id=pool_agent.id,
                room_name="design-room",
                message="Join design review",
                deadline_minutes=45,
            ),
        )
        event = await asyncio.wait_for(queue.get(), timeout=1.0)
        assert event.event_type == "invitation.created"
        assert event.project_id == p1.id
        assert event.data["id"] == invitation.id
        assert event.data["pool_agent_id"] == pool_agent.id
        assert event.data["deadline_minutes"] == 45

    await hub_service.accept_invitation(invitation.id)

    with pytest.raises(ConflictError, match="max_concurrent_projects"):
        await hub_service.join_open_project(p2.slug, pool_agent.id)


async def test_pool_agent_reputation_updates_on_ack_message(
    hub_service: HubService,
) -> None:
    """Verify ack_message updates target/sender pool agent's ack counts and Bayesian reputation."""
    project = await hub_service.create_project(
        ProjectCreate(name="Reputation Project", slug="rep-proj", is_open=True)
    )
    worker_pool = await hub_service.register_pool_agent(
        PoolAgentRegister(name="rep-worker", harness="claude-code")
    )
    worker_session = await hub_service.join_open_project(project.slug, worker_pool.id)
    reviewer = await hub_service.register_session(
        project.slug, SessionRegister(name="gatekeeper", harness="antigravity")
    )
    reviewer_2 = await hub_service.register_session(
        project.slug, SessionRegister(name="gatekeeper-2", harness="opencode")
    )

    msg1, _ = await hub_service.send_message(
        project.slug,
        MessageSend(
            sender_session_id=worker_session.id,
            channel_name="general",
            message_type="proposal",
            content="Proposal 1",
        ),
    )
    msg2, _ = await hub_service.send_message(
        project.slug,
        MessageSend(
            sender_session_id=worker_session.id,
            channel_name="general",
            message_type="proposal",
            content="Proposal 2",
        ),
    )

    # Neutral "ack" does not change reputation
    await hub_service.ack_message(
        project.slug,
        msg1.id,
        MessageAckRequest(session_id=reviewer.id, status="ack"),
    )
    agents = await hub_service.list_pool_agents(include_busy=True)
    assert len(agents) == 1
    assert agents[0].acks_approved == 0
    assert agents[0].acks_blocked == 0
    assert agents[0].reputation_score == pytest.approx(1.0)

    # "approved" -> (1 + 1) / (1 + 1 + 0) = 1.0
    await hub_service.ack_message(
        project.slug,
        msg1.id,
        MessageAckRequest(session_id=reviewer.id, status="approved"),
    )
    # "lgtm" -> (1 + 2) / (1 + 2 + 0) = 1.0
    await hub_service.ack_message(
        project.slug,
        msg1.id,
        MessageAckRequest(session_id=reviewer_2.id, status="lgtm"),
    )
    agents = await hub_service.list_pool_agents(include_busy=True)
    assert agents[0].acks_approved == 2
    assert agents[0].acks_blocked == 0
    assert agents[0].reputation_score == pytest.approx(1.0)

    # "blocked" -> (1 + 2) / (1 + 2 + 1) = 0.75
    await hub_service.ack_message(
        project.slug,
        msg2.id,
        MessageAckRequest(session_id=reviewer.id, status="blocked", note="Missing tests"),
    )
    agents = await hub_service.list_pool_agents(include_busy=True)
    assert agents[0].acks_approved == 2
    assert agents[0].acks_blocked == 1
    assert agents[0].reputation_score == pytest.approx(3 / 4)
