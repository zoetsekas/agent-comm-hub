"""Unit and integration tests for HubService, HubStorage, and EventBroker."""

from __future__ import annotations

import asyncio
import time

import pytest

from agent_hub.models import (
    ArtifactUpsert,
    ChannelCreate,
    ConflictError,
    IngestBatchRequest,
    MessageSend,
    NotFoundError,
    ProjectCreate,
    SessionRegister,
)
from agent_hub.service import HubService


async def test_multi_project_isolation_and_slug_conflict(hub_service: HubService) -> None:
    """Projects are isolated by ID/slug, auto-create #general, and reject duplicate slugs."""
    p1 = await hub_service.create_project(
        ProjectCreate(name="Alpha Workspace", description="First workspace")
    )
    p2 = await hub_service.create_project(
        ProjectCreate(name="Beta Workspace", slug="beta-ws")
    )

    assert p1.id.startswith("prj_")
    assert p1.slug == "alpha-workspace"
    assert p2.slug == "beta-ws"

    # Lookup works via both project ID and project slug
    assert (await hub_service.get_project(p1.id)).id == p1.id
    assert (await hub_service.get_project("alpha-workspace")).id == p1.id

    # Duplicate slug (direct or via auto-slugification) raises ConflictError
    with pytest.raises(ConflictError):
        await hub_service.create_project(ProjectCreate(name="Alpha  Workspace!"))
    with pytest.raises(ConflictError):
        await hub_service.create_project(ProjectCreate(name="Other", slug="beta-ws"))

    # Data in project 1 does not leak to project 2
    s1 = await hub_service.register_session(
        p1.slug,
        SessionRegister(name="claude-a", harness="claude-code"),
    )
    await hub_service.send_message(
        p1.id,
        MessageSend(sender_session_id=s1.id, content="Project 1 secret"),
    )
    await hub_service.upsert_artifact(
        p1.id,
        ArtifactUpsert(key="spec", content="Alpha only"),
    )

    assert len(await hub_service.list_sessions(p1.id)) == 1
    assert await hub_service.list_sessions(p2.id) == []
    assert len(await hub_service.list_messages(p1.id)) == 1
    assert await hub_service.list_messages(p2.id) == []
    assert len(await hub_service.list_artifacts(p1.id)) == 1
    assert await hub_service.list_artifacts(p2.id) == []


async def test_multi_harness_sessions_and_resumption(hub_service: HubService) -> None:
    """Multiple harnesses register with agt_ IDs and resume cleanly on reconnect."""
    project = await hub_service.create_project(ProjectCreate(name="Harness Swarm"))

    claude = await hub_service.register_session(
        project.slug,
        SessionRegister(
            name="claude-arch",
            harness="claude-code",
            harness_session_id="cc-thread-101",
            role="Architect",
            capabilities=["design", "python"],
        ),
    )
    chatgpt = await hub_service.register_session(
        project.slug,
        SessionRegister(
            name="chatgpt-sec",
            harness="chatgpt",
            harness_session_id="gpt-conv-202",
            role="Security Reviewer",
        ),
    )
    opencode = await hub_service.register_session(
        project.slug,
        SessionRegister(name="opencode-dev", harness="opencode"),
    )
    antigravity = await hub_service.register_session(
        project.slug,
        SessionRegister(
            name="agy-impl",
            harness="antigravity",
            harness_session_id="agy-conv-404",
        ),
    )

    for sess in (claude, chatgpt, opencode, antigravity):
        assert sess.id.startswith("agt_")
        assert sess.status == "online"

    # Reconnect by (project, harness, harness_session_id) preserves agt_ ID and cursor
    await hub_service.heartbeat_session(claude.id, status="offline")
    resumed_by_harness = await hub_service.register_session(
        project.id,
        SessionRegister(
            name="claude-arch-v2",
            harness="claude-code",
            harness_session_id="cc-thread-101",
            role="Lead Architect",
            capabilities=["design", "python", "review"],
        ),
    )
    assert resumed_by_harness.id == claude.id
    assert resumed_by_harness.name == "claude-arch-v2"
    assert resumed_by_harness.status == "online"
    assert resumed_by_harness.role == "Lead Architect"

    # Reconnect by explicit hub session_id when harness_session_id was omitted
    resumed_by_id = await hub_service.register_session(
        project.slug,
        SessionRegister(
            name="opencode-dev-reconnected",
            harness="opencode",
            session_id=opencode.id,
        ),
    )
    assert resumed_by_id.id == opencode.id
    assert resumed_by_id.name == "opencode-dev-reconnected"

    sessions = await hub_service.list_sessions(project.id)
    assert len(sessions) == 4


async def test_channel_dm_inbox_cursor_and_piggybacked_unread(hub_service: HubService) -> None:
    """Channel chat, private DMs, cursor-based inbox, and send_message unread_count work."""
    project = await hub_service.create_project(ProjectCreate(name="Messaging Hub"))
    await hub_service.create_channel(
        project.id, ChannelCreate(name="backend-api", topic="API schema")
    )

    alice = await hub_service.register_session(
        project.id, SessionRegister(name="alice", harness="claude-code")
    )
    bob = await hub_service.register_session(
        project.id,
        SessionRegister(name="bob", harness="antigravity", rooms=["backend-api"]),
    )
    carol = await hub_service.register_session(
        project.id, SessionRegister(name="carol", harness="opencode")
    )
    await hub_service.join_room(project.id, "backend-api", carol.id)

    # Alice posts to #backend-api
    m1, alice_unread_1 = await hub_service.send_message(
        project.id,
        MessageSend(
            sender_session_id=alice.id,
            channel_name="backend-api",
            message_type="proposal",
            content="Use JWT EdDSA",
            requires_ack=True,
        ),
    )
    assert m1.channel_name == "backend-api"
    assert alice_unread_1 == 0  # Own message is excluded from Alice's unread count

    # Bob sends a private DM to Alice (channel_name explicitly None)
    m2, bob_unread = await hub_service.send_message(
        project.id,
        MessageSend(
            sender_session_id=bob.id,
            channel_name=None,
            recipient_session_id=alice.id,
            message_type="answer",
            content="Private DM for Alice only",
        ),
    )
    assert m2.channel_name is None
    assert m2.recipient_session_id == alice.id
    assert m2.recipient_name == "alice"
    assert bob_unread == 1  # Bob still hasn't read Alice's message m1

    # Alice posts again; send_message piggybacks her unread_count (which includes Bob's DM m2)
    m3, alice_unread_2 = await hub_service.send_message(
        project.id,
        MessageSend(
            sender_session_id=alice.id,
            channel_name="general",
            content="Follow-up in general",
        ),
    )
    assert alice_unread_2 == 1

    # Carol sees m1 and m3 (channel messages), NOT m2 (Bob->Alice private DM)
    carol_peek = await hub_service.fetch_inbox(carol.id, mark_read=False)
    assert [m.id for m in carol_peek.messages] == [m1.id, m3.id]
    assert carol_peek.last_read_seq == 0
    assert carol_peek.unread_count == 2

    carol_read = await hub_service.fetch_inbox(carol.id, mark_read=True)
    assert [m.id for m in carol_read.messages] == [m1.id, m3.id]
    assert carol_read.last_read_seq == m3.seq
    assert carol_read.unread_count == 0

    # Alice sees Bob's DM m2 in her inbox (and not her own m1/m3)
    alice_inbox = await hub_service.fetch_inbox(alice.id, mark_read=True)
    assert [m.id for m in alice_inbox.messages] == [m2.id]
    assert alice_inbox.last_read_seq == m2.seq

    # Explicit since_seq override allows replaying from cursor 0
    alice_replay = await hub_service.fetch_inbox(alice.id, since_seq=0, mark_read=False)
    assert [m.id for m in alice_replay.messages] == [m2.id]


async def test_wait_for_messages_realtime_wakeup_without_polling(hub_service: HubService) -> None:
    """wait_for_messages wakes up immediately (<200ms) when a relevant message arrives."""
    project = await hub_service.create_project(ProjectCreate(name="Wakeup Test"))
    sender = await hub_service.register_session(
        project.id, SessionRegister(name="sender", harness="claude-code")
    )
    waiter = await hub_service.register_session(
        project.id, SessionRegister(name="waiter", harness="antigravity")
    )
    bystander = await hub_service.register_session(
        project.id, SessionRegister(name="bystander", harness="chatgpt")
    )

    wait_task = asyncio.create_task(
        hub_service.wait_for_messages(waiter.id, timeout_seconds=5.0, mark_read=True)
    )

    # Allow wait_for_messages to subscribe and enter listening state
    await asyncio.sleep(0.05)
    assert (await hub_service.get_session(waiter.id)).status == "listening"

    # A DM from sender to bystander should NOT wake up waiter
    await hub_service.send_message(
        project.id,
        MessageSend(
            sender_session_id=sender.id,
            channel_name=None,
            recipient_session_id=bystander.id,
            content="Not for waiter",
        ),
    )
    await asyncio.sleep(0.03)
    assert not wait_task.done()

    # Now send a channel message; waiter should wake up well within 200ms
    sent_at = time.perf_counter()
    msg, _ = await hub_service.send_message(
        project.id,
        MessageSend(
            sender_session_id=sender.id,
            channel_name="general",
            content="Wake up now!",
        ),
    )
    inbox = await asyncio.wait_for(wait_task, timeout=1.0)
    elapsed_ms = (time.perf_counter() - sent_at) * 1000.0

    assert elapsed_ms < 200.0, f"Wakeup took too long: {elapsed_ms:.1f}ms"
    assert [m.id for m in inbox.messages] == [msg.id]
    assert (await hub_service.get_session(waiter.id)).status == "online"


async def test_ingest_batch_and_human_ui_injection(hub_service: HubService) -> None:
    """Batch ingestion auto-registers sessions and human UI injection works without session ID."""
    project = await hub_service.create_project(ProjectCreate(name="Ingest Project"))

    batch = IngestBatchRequest(
        auto_register_sessions=True,
        default_channel="imported",
        messages=[
            MessageSend(
                sender_name="claude-1",
                sender_harness="claude-code",
                sender_harness_session_id="cc-99",
                message_type="proposal",
                content="First imported thought",
            ),
            MessageSend(
                sender_name="claude-1",
                sender_harness="claude-code",
                sender_harness_session_id="cc-99",
                channel_name="architecture",
                message_type="handoff",
                content="Second message from same session into new channel",
            ),
            MessageSend(
                sender_name="gpt-reviewer",
                sender_harness="chatgpt",
                message_type="answer",
                content="Reviewed imported plan",
            ),
        ],
    )
    result = await hub_service.ingest_messages(project.slug, batch)

    assert result.ingested_count == 3
    assert len(result.created_sessions) == 2
    assert result.messages[0].channel_name == "imported"
    assert result.messages[1].channel_name == "architecture"
    assert result.messages[0].sender_session_id == result.messages[1].sender_session_id

    channels = await hub_service.list_channels(project.id)
    assert {c.name for c in channels} == {"general", "imported", "architecture"}

    # Human UI injection without sender_session_id
    human_msg, unread = await hub_service.send_message(
        project.id,
        MessageSend(
            sender_name="operator-alice",
            sender_harness="human-ui",
            message_type="human",
            content="Please prioritize auth tests.",
        ),
    )
    assert unread == 0
    assert human_msg.sender_session_id is None
    assert human_msg.sender_harness == "human-ui"
    assert human_msg.message_type == "human"


async def test_shared_blackboard_artifacts_versioning(hub_service: HubService) -> None:
    """Artifacts increment version monotonically on upsert and raise NotFoundError when missing."""
    project = await hub_service.create_project(ProjectCreate(name="Blackboard"))
    author = await hub_service.register_session(
        project.id, SessionRegister(name="writer", harness="antigravity")
    )

    v1 = await hub_service.upsert_artifact(
        project.id,
        ArtifactUpsert(
            key="api-contract",
            title="REST Contract",
            content="v1 body",
            author_session_id=author.id,
        ),
    )
    assert v1.version == 1
    assert v1.title == "REST Contract"

    v2 = await hub_service.upsert_artifact(
        project.slug,
        ArtifactUpsert(
            key="api-contract",
            content="v2 body updated",
            author_session_id=author.id,
        ),
    )
    assert v2.id == v1.id
    assert v2.version == 2
    assert v2.title == "REST Contract"
    assert v2.content == "v2 body updated"

    fetched = await hub_service.get_artifact(project.id, "api-contract")
    assert fetched.version == 2

    with pytest.raises(NotFoundError):
        await hub_service.get_artifact(project.id, "does-not-exist")
