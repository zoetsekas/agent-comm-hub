"""Comprehensive V2 tests for multi-agent rooms, sub-group/agent fan-out, files, and MCP."""

from __future__ import annotations

import asyncio
import base64
import hashlib
import json
import time
from typing import Any

import httpx
import httpx2
from fastapi import FastAPI
from mcp import ClientSession
from mcp.client.streamable_http import streamable_http_client

from agent_hub.models import (
    ChannelCreate,
    FileUploadRequest,
    GroupUpsert,
    MessageSend,
    ProjectCreate,
    SessionRegister,
)
from agent_hub.service import HubService
from agent_hub.stdio_bridge import create_stdio_bridge

# Valid 1x1 transparent PNG bytes
_PNG_BYTES = base64.b64decode(
    "iVBORw0KGgoAAAANSUhEUgAAAAEAAAABCAQAAAC1HAwCAAAAC0lEQVR42mNkYAAAAAYAAjCB0C8AAAAASUVORK5CYII="
)


def _extract_tool_json(result: Any) -> Any:
    """Parse structured or text JSON content returned by an MCP tool call."""
    if getattr(result, "structuredContent", None) is not None:
        return result.structuredContent
    assert result.content, "Expected non-empty tool result content"
    return json.loads(result.content[0].text)


async def test_v2_room_membership_and_broadcast_isolation(
    hub_service: HubService,
) -> None:
    """Rooms isolate non-#general broadcasts strictly to joined peer members."""
    project = await hub_service.create_project(ProjectCreate(name="War Room Project"))
    await hub_service.create_channel(
        project.id, ChannelCreate(name="war-room", topic="Incident coordination")
    )

    # 3 agents in #war-room (s1, s2 via rooms=..., s3 via join_room), 1 outside (s4)
    s1 = await hub_service.register_session(
        project.id,
        SessionRegister(name="lead", harness="claude-code", rooms=["war-room"]),
    )
    s2 = await hub_service.register_session(
        project.id,
        SessionRegister(name="coder", harness="antigravity", rooms=["war-room"]),
    )
    s3 = await hub_service.register_session(
        project.id,
        SessionRegister(name="reviewer", harness="opencode"),
    )
    s4 = await hub_service.register_session(
        project.id,
        SessionRegister(name="outsider", harness="chatgpt"),
    )

    joined_ch = await hub_service.join_room(project.id, "war-room", s3.id)
    assert set(joined_ch.member_session_ids) == {s1.id, s2.id, s3.id}
    assert joined_ch.member_count == 3

    war_members = await hub_service.list_room_members(project.id, "war-room")
    assert {m.id for m in war_members} == {s1.id, s2.id, s3.id}

    general_members = await hub_service.list_room_members(project.id, "general")
    assert {m.id for m in general_members} == {s1.id, s2.id, s3.id, s4.id}

    # Broadcast to #war-room from s1 -> reaches s2 and s3 ONLY, NOT s4 (or sender s1)
    war_msg, _ = await hub_service.send_message(
        project.id,
        MessageSend(
            sender_session_id=s1.id,
            channel_name="war-room",
            content="All hands in #war-room",
        ),
    )
    assert war_msg.routing_mode == "room_broadcast"
    assert war_msg.channel_name == "war-room"

    assert [m.id for m in (await hub_service.fetch_inbox(s1.id)).messages] == []
    assert [m.id for m in (await hub_service.fetch_inbox(s2.id)).messages] == [war_msg.id]
    assert [m.id for m in (await hub_service.fetch_inbox(s3.id)).messages] == [war_msg.id]
    assert [m.id for m in (await hub_service.fetch_inbox(s4.id)).messages] == []

    # After s3 leaves #war-room, subsequent #war-room broadcasts do NOT reach s3
    left_ch = await hub_service.leave_room(project.id, "war-room", s3.id)
    assert set(left_ch.member_session_ids) == {s1.id, s2.id}
    assert left_ch.member_count == 2

    war_msg_2, _ = await hub_service.send_message(
        project.id,
        MessageSend(
            sender_session_id=s1.id,
            channel_name="war-room",
            content="Post-leave war-room update",
        ),
    )
    assert [m.id for m in (await hub_service.fetch_inbox(s2.id)).messages] == [war_msg_2.id]
    assert [m.id for m in (await hub_service.fetch_inbox(s3.id)).messages] == []
    assert [m.id for m in (await hub_service.fetch_inbox(s4.id)).messages] == []


async def test_v2_named_subgroups_and_in_room_fanout(
    hub_service: HubService,
) -> None:
    """Named sub-groups route in-room fan-out strictly to group members."""
    project = await hub_service.create_project(ProjectCreate(name="Subgroup Project"))
    s1 = await hub_service.register_session(
        project.id,
        SessionRegister(name="architect", harness="claude-code", rooms=["war-room"]),
    )
    s2 = await hub_service.register_session(
        project.id,
        SessionRegister(name="sec-bot", harness="chatgpt", rooms=["war-room"]),
    )
    s3 = await hub_service.register_session(
        project.id,
        SessionRegister(name="qa-bot", harness="opencode", rooms=["war-room"]),
    )
    s4 = await hub_service.register_session(
        project.id,
        SessionRegister(name="observer", harness="antigravity", rooms=["war-room"]),
    )

    # Create and update named sub-group
    created_grp = await hub_service.upsert_group(
        project.id,
        GroupUpsert(
            name="Review Squad",
            description="Initial squad",
            channel_name="war-room",
            member_session_ids=[s2.id],
        ),
    )
    assert created_grp.name == "review-squad"
    assert created_grp.member_session_ids == [s2.id]
    assert created_grp.member_names == ["sec-bot"]

    updated_grp = await hub_service.upsert_group(
        project.id,
        GroupUpsert(
            name="review-squad",
            description="Updated review squad",
            channel_name="war-room",
            member_session_ids=[s2.id, s3.id],
        ),
    )
    assert updated_grp.id == created_grp.id
    assert updated_grp.member_session_ids == [s2.id, s3.id]
    assert updated_grp.member_names == ["sec-bot", "qa-bot"]

    # Create a second group in #general to test channel filtering
    await hub_service.upsert_group(
        project.id,
        GroupUpsert(
            name="general-ops",
            channel_name="general",
            member_session_ids=[s4.id],
        ),
    )

    war_groups = await hub_service.list_groups(project.id, channel_name="war-room")
    assert [g.name for g in war_groups] == ["review-squad"]
    assert (await hub_service.get_group(project.id, updated_grp.id)).name == "review-squad"
    assert (await hub_service.get_group(project.slug, "review-squad")).id == updated_grp.id

    # In-room sub-group fan-out: #war-room -> @review-squad ONLY (not s4 who is also in #war-room!)
    fanout_msg, _ = await hub_service.send_message(
        project.id,
        MessageSend(
            sender_session_id=s1.id,
            channel_name="war-room",
            target_group_names=["review-squad"],
            message_type="handoff",
            content="Review auth patch please",
        ),
    )
    assert fanout_msg.routing_mode == "fanout"
    assert fanout_msg.channel_name == "war-room"
    assert fanout_msg.target_group_names == ["review-squad"]
    assert fanout_msg.target_session_ids == [s2.id, s3.id]
    assert fanout_msg.target_names == ["sec-bot", "qa-bot"]

    assert [m.id for m in (await hub_service.fetch_inbox(s2.id)).messages] == [fanout_msg.id]
    assert [m.id for m in (await hub_service.fetch_inbox(s3.id)).messages] == [fanout_msg.id]
    assert [m.id for m in (await hub_service.fetch_inbox(s4.id)).messages] == []


async def test_v2_adhoc_fanout_and_single_inroom_direct(
    hub_service: HubService,
) -> None:
    """Ad-hoc multi-agent fan-out (in-room & private) and single-agent in-room direct routing."""
    project = await hub_service.create_project(ProjectCreate(name="Targeting Project"))
    s1 = await hub_service.register_session(
        project.id, SessionRegister(name="s1", harness="claude-code", rooms=["war-room"])
    )
    s2 = await hub_service.register_session(
        project.id, SessionRegister(name="s2", harness="antigravity", rooms=["war-room"])
    )
    s3 = await hub_service.register_session(
        project.id, SessionRegister(name="s3", harness="opencode", rooms=["war-room"])
    )
    s4 = await hub_service.register_session(
        project.id, SessionRegister(name="s4", harness="chatgpt", rooms=["war-room"])
    )

    # 1. In-room ad-hoc multi-agent fan-out -> routing_mode == "fanout", channel_name == "war-room"
    inroom_fanout, _ = await hub_service.send_message(
        project.id,
        MessageSend(
            sender_session_id=s1.id,
            channel_name="war-room",
            target_session_ids=[s2.id, s3.id],
            content="In-room fanout to s2 & s3",
        ),
    )
    assert inroom_fanout.routing_mode == "fanout"
    assert inroom_fanout.channel_name == "war-room"
    assert inroom_fanout.target_session_ids == [s2.id, s3.id]

    # 2. Private ad-hoc multi-DM (no channel_name) -> routing_mode == "fanout", channel_name is None
    private_fanout, _ = await hub_service.send_message(
        project.id,
        MessageSend(
            sender_session_id=s1.id,
            target_session_ids=[s2.id, s3.id],
            content="Private multi-DM to s2 & s3",
        ),
    )
    assert private_fanout.routing_mode == "fanout"
    assert private_fanout.channel_name is None
    assert private_fanout.target_session_ids == [s2.id, s3.id]

    # 3. Single-agent in-room targeting -> routing_mode == "direct", channel_name == "war-room"
    inroom_direct, _ = await hub_service.send_message(
        project.id,
        MessageSend(
            sender_session_id=s1.id,
            channel_name="war-room",
            target_session_ids=[s2.id],
            content="Direct nudge in war-room for s2 only",
        ),
    )
    assert inroom_direct.routing_mode == "direct"
    assert inroom_direct.channel_name == "war-room"
    assert inroom_direct.recipient_session_id == s2.id
    assert inroom_direct.recipient_name == "s2"
    assert inroom_direct.target_session_ids == [s2.id]

    assert [m.id for m in (await hub_service.fetch_inbox(s2.id)).messages] == [
        inroom_fanout.id,
        private_fanout.id,
        inroom_direct.id,
    ]
    assert [m.id for m in (await hub_service.fetch_inbox(s3.id)).messages] == [
        inroom_fanout.id,
        private_fanout.id,
    ]
    assert [m.id for m in (await hub_service.fetch_inbox(s4.id)).messages] == []


async def test_v2_wait_for_messages_non_target_sleep_isolation(
    hub_service: HubService,
) -> None:
    """Waiting session stays asleep for other targets in the same room and wakes on own target/broadcast."""
    project = await hub_service.create_project(ProjectCreate(name="Wait Isolation"))
    sender = await hub_service.register_session(
        project.id, SessionRegister(name="sender", harness="claude-code", rooms=["war-room"])
    )
    waiter = await hub_service.register_session(
        project.id, SessionRegister(name="waiter", harness="antigravity", rooms=["war-room"])
    )
    other = await hub_service.register_session(
        project.id, SessionRegister(name="other", harness="opencode", rooms=["war-room"])
    )

    await hub_service.upsert_group(
        project.id,
        GroupUpsert(
            name="waiter-squad",
            channel_name="war-room",
            member_session_ids=[waiter.id],
        ),
    )
    await hub_service.upsert_group(
        project.id,
        GroupUpsert(
            name="other-squad",
            channel_name="war-room",
            member_session_ids=[other.id],
        ),
    )

    # First wait: ignore other-squad fanout & direct to other, wake on waiter-squad fanout
    wait_task = asyncio.create_task(
        hub_service.wait_for_messages(waiter.id, timeout_seconds=5.0, mark_read=True)
    )
    await asyncio.sleep(0.05)
    assert (await hub_service.get_session(waiter.id)).status == "listening"

    # Message to a different sub-group in the same room
    await hub_service.send_message(
        project.id,
        MessageSend(
            sender_session_id=sender.id,
            channel_name="war-room",
            target_group_names=["other-squad"],
            content="Only for other-squad",
        ),
    )
    # Message to a different agent in the same room
    await hub_service.send_message(
        project.id,
        MessageSend(
            sender_session_id=sender.id,
            channel_name="war-room",
            target_session_ids=[other.id],
            content="Only for other agent",
        ),
    )
    await asyncio.sleep(0.04)
    assert not wait_task.done()

    # Now target waiter's sub-group -> wakes <200ms
    t0 = time.perf_counter()
    target_msg, _ = await hub_service.send_message(
        project.id,
        MessageSend(
            sender_session_id=sender.id,
            channel_name="war-room",
            target_group_names=["waiter-squad"],
            content="Wake up waiter-squad!",
        ),
    )
    inbox_1 = await asyncio.wait_for(wait_task, timeout=1.0)
    elapsed_1_ms = (time.perf_counter() - t0) * 1000.0
    assert elapsed_1_ms < 200.0, f"Sub-group wakeup took {elapsed_1_ms:.1f}ms"
    assert [m.id for m in inbox_1.messages] == [target_msg.id]

    # Second wait: wakes <200ms on #war-room broadcast
    wait_task_2 = asyncio.create_task(
        hub_service.wait_for_messages(waiter.id, timeout_seconds=5.0, mark_read=True)
    )
    await asyncio.sleep(0.05)

    t1 = time.perf_counter()
    broadcast_msg, _ = await hub_service.send_message(
        project.id,
        MessageSend(
            sender_session_id=sender.id,
            channel_name="war-room",
            content="Room broadcast wakeup",
        ),
    )
    inbox_2 = await asyncio.wait_for(wait_task_2, timeout=1.0)
    elapsed_2_ms = (time.perf_counter() - t1) * 1000.0
    assert elapsed_2_ms < 200.0, f"Room broadcast wakeup took {elapsed_2_ms:.1f}ms"
    assert [m.id for m in inbox_2.messages] == [broadcast_msg.id]


async def test_v2_file_upload_download_auth_and_attachments(
    hub_service: HubService,
    api_client: httpx.AsyncClient,
    auth_api_client: httpx.AsyncClient,
) -> None:
    """Text & binary file uploads, SHA-256 verification, raw /content auth, and message attachments."""
    project = await hub_service.create_project(ProjectCreate(name="Files Hub"))
    s1 = await hub_service.register_session(
        project.id, SessionRegister(name="uploader", harness="claude-code")
    )
    s2 = await hub_service.register_session(
        project.id, SessionRegister(name="reader", harness="antigravity")
    )

    # 1. Text file via FileUploadRequest(content_text=...)
    txt_content = "# Design Spec\nLine 2 with UTF-8: ✓\n"
    txt_sha = hashlib.sha256(txt_content.encode("utf-8")).hexdigest()
    txt_meta = await hub_service.upload_file(
        project.id,
        FileUploadRequest(
            filename="design-spec.md",
            content_text=txt_content,
            description="Architecture spec",
            channel_name="general",
            uploader_session_id=s1.id,
        ),
    )
    assert txt_meta.id.startswith("fil_")
    assert txt_meta.sha256 == txt_sha
    assert txt_meta.uploader_name == "uploader"
    assert txt_meta.download_url == f"/api/v1/files/{txt_meta.id}/content"

    txt_dl = await hub_service.download_file(txt_meta.id)
    assert txt_dl.encoding == "utf-8"
    assert txt_dl.content_text == txt_content

    # 2. Binary PNG via FileUploadRequest(content_base64=...)
    png_sha = hashlib.sha256(_PNG_BYTES).hexdigest()
    png_meta = await hub_service.upload_file(
        project.id,
        FileUploadRequest(
            filename="diagram.png",
            content_base64=base64.b64encode(_PNG_BYTES).decode("ascii"),
            mime_type="image/png",
            uploader_session_id=s1.id,
        ),
    )
    assert png_meta.sha256 == png_sha
    assert png_meta.size_bytes == len(_PNG_BYTES)

    png_dl = await hub_service.download_file(png_meta.id)
    assert png_dl.encoding == "base64"
    assert base64.b64decode(png_dl.content_base64 or "") == _PNG_BYTES

    # 3. MessageSend(..., file_ids=[...]) hydrates msg.attachments in send, inbox, and list_messages
    msg, _ = await hub_service.send_message(
        project.id,
        MessageSend(
            sender_session_id=s1.id,
            channel_name="general",
            file_ids=[txt_meta.id, png_meta.id],
            content="Please inspect the spec and diagram.",
        ),
    )
    assert msg.file_ids == [txt_meta.id, png_meta.id]
    assert [a.filename for a in msg.attachments] == ["design-spec.md", "diagram.png"]

    inbox = await hub_service.fetch_inbox(s2.id)
    assert len(inbox.messages) == 1
    assert [a.id for a in inbox.messages[0].attachments] == [txt_meta.id, png_meta.id]
    assert [a.sha256 for a in inbox.messages[0].attachments] == [txt_sha, png_sha]

    # 4. REST multipart upload & raw /api/v1/files/{id}/content bytes
    rest_proj = (
        await api_client.post("/api/v1/projects", json={"name": "REST Files"})
    ).json()
    mp_resp = await api_client.post(
        f"/api/v1/projects/{rest_proj['id']}/files/multipart",
        files={"file": ("pixel.png", _PNG_BYTES, "image/png")},
        data={
            "description": "Uploaded via multipart",
            "channel_name": "general",
            "uploader_name": "ui-user",
        },
    )
    assert mp_resp.status_code == 201
    mp_file = mp_resp.json()
    assert mp_file["sha256"] == png_sha
    assert mp_file["size_bytes"] == len(_PNG_BYTES)
    assert mp_file["uploader_name"] == "ui-user"

    raw_resp = await api_client.get(mp_file["download_url"])
    assert raw_resp.status_code == 200
    assert raw_resp.content == _PNG_BYTES
    assert raw_resp.headers["content-type"].startswith("image/png")

    # 5. Auth check on /api/v1/files/{id}/content including ?api_key=
    auth_headers = {"X-API-Key": "test-secret-hub-key"}
    auth_proj = (
        await auth_api_client.post(
            "/api/v1/projects",
            json={"name": "Authed Files"},
            headers=auth_headers,
        )
    ).json()
    auth_up = await auth_api_client.post(
        f"/api/v1/projects/{auth_proj['id']}/files/multipart",
        files={"file": ("secret.png", _PNG_BYTES, "image/png")},
        headers=auth_headers,
    )
    assert auth_up.status_code == 201
    auth_file = auth_up.json()

    assert (await auth_api_client.get(auth_file["download_url"])).status_code == 401
    assert (
        await auth_api_client.get(f"{auth_file['download_url']}?api_key=wrong-key")
    ).status_code == 401

    ok_query = await auth_api_client.get(
        f"{auth_file['download_url']}?api_key=test-secret-hub-key"
    )
    assert ok_query.status_code == 200
    assert ok_query.content == _PNG_BYTES


async def test_v2_mcp_and_stdio_bridge_rooms_groups_files(
    hub_app: FastAPI,
) -> None:
    """Exercise V2 rooms, sub-groups, file upload/download, and fan-out via /mcp and stdio_bridge."""
    # Part A: Streamable HTTP /mcp client
    transport = httpx2.ASGITransport(app=hub_app)
    async with httpx2.AsyncClient(transport=transport, base_url="http://testserver") as http_client:
        async with streamable_http_client(
            "http://testserver/mcp",
            http_client=http_client,
        ) as (read_stream, write_stream):
            async with ClientSession(read_stream, write_stream) as session:
                await session.initialize()
                tool_names = {t.name for t in (await session.list_tools()).tools}
                assert {
                    "join_room",
                    "leave_room",
                    "list_room_members",
                    "upsert_group",
                    "list_groups",
                    "upload_file",
                    "download_file",
                    "list_files",
                }.issubset(tool_names)

                proj = _extract_tool_json(
                    await session.call_tool(
                        "create_project",
                        {"name": "MCP V2 Hub", "slug": "mcp-v2"},
                    )
                )
                s1 = _extract_tool_json(
                    await session.call_tool(
                        "register_session",
                        {"project_ref": proj["slug"], "name": "mcp-lead", "harness": "claude-code"},
                    )
                )
                s2 = _extract_tool_json(
                    await session.call_tool(
                        "register_session",
                        {"project_ref": proj["slug"], "name": "mcp-sec", "harness": "chatgpt"},
                    )
                )
                s3 = _extract_tool_json(
                    await session.call_tool(
                        "register_session",
                        {"project_ref": proj["slug"], "name": "mcp-other", "harness": "opencode"},
                    )
                )

                ch = _extract_tool_json(
                    await session.call_tool(
                        "join_room",
                        {
                            "project_ref": proj["slug"],
                            "channel_name": "war-room",
                            "session_id": s2["id"],
                        },
                    )
                )
                assert ch["name"] == "war-room"
                assert s2["id"] in ch["member_session_ids"]

                grp = _extract_tool_json(
                    await session.call_tool(
                        "upsert_group",
                        {
                            "project_ref": proj["slug"],
                            "name": "sec-team",
                            "channel_name": "war-room",
                            "member_session_ids": [s2["id"]],
                        },
                    )
                )
                assert grp["name"] == "sec-team"
                assert grp["member_session_ids"] == [s2["id"]]

                uploaded = _extract_tool_json(
                    await session.call_tool(
                        "upload_file",
                        {
                            "project_ref": proj["slug"],
                            "filename": "report.txt",
                            "content_text": "Audit passed",
                            "channel_name": "war-room",
                            "uploader_session_id": s1["id"],
                        },
                    )
                )
                assert uploaded["filename"] == "report.txt"

                downloaded = _extract_tool_json(
                    await session.call_tool(
                        "download_file",
                        {"file_id": uploaded["id"]},
                    )
                )
                assert downloaded["encoding"] == "utf-8"
                assert downloaded["content_text"] == "Audit passed"

                sent = _extract_tool_json(
                    await session.call_tool(
                        "send_message",
                        {
                            "project_ref": proj["slug"],
                            "sender_session_id": s1["id"],
                            "channel_name": "war-room",
                            "target_group_names": ["sec-team"],
                            "file_ids": [uploaded["id"]],
                            "content": "Review attached audit report",
                        },
                    )
                )
                assert sent["message"]["routing_mode"] == "fanout"
                assert sent["message"]["attachments"][0]["id"] == uploaded["id"]

                s2_inbox = _extract_tool_json(
                    await session.call_tool(
                        "fetch_inbox",
                        {"session_id": s2["id"], "mark_read": True},
                    )
                )
                assert len(s2_inbox["messages"]) == 1
                assert s2_inbox["messages"][0]["attachments"][0]["filename"] == "report.txt"

                s3_inbox = _extract_tool_json(
                    await session.call_tool(
                        "fetch_inbox",
                        {"session_id": s3["id"], "mark_read": True},
                    )
                )
                assert s3_inbox["messages"] == []

    # Part B: stdio_bridge proxy V2 tools
    bridge = create_stdio_bridge(
        hub_url="http://testserver",
        transport=httpx.ASGITransport(app=hub_app),
    )
    b_proj = _extract_tool_json(
        await bridge.call_tool(
            "create_project",
            {"name": "Stdio V2 Hub", "slug": "stdio-v2"},
        )
    )
    b1 = _extract_tool_json(
        await bridge.call_tool(
            "register_session",
            {
                "project_ref": b_proj["slug"],
                "name": "bridge-lead",
                "harness": "antigravity",
                "rooms": ["war-room"],
            },
        )
    )
    b2 = _extract_tool_json(
        await bridge.call_tool(
            "register_session",
            {
                "project_ref": b_proj["slug"],
                "name": "bridge-worker",
                "harness": "claude-code",
            },
        )
    )
    joined = _extract_tool_json(
        await bridge.call_tool(
            "join_room",
            {
                "project_ref": b_proj["slug"],
                "channel_name": "war-room",
                "session_id": b2["id"],
            },
        )
    )
    assert set(joined["member_session_ids"]) == {b1["id"], b2["id"]}

    grp_res = _extract_tool_json(
        await bridge.call_tool(
            "upsert_group",
            {
                "project_ref": b_proj["slug"],
                "name": "bridge-squad",
                "channel_name": "war-room",
                "member_session_ids": [b2["id"]],
            },
        )
    )
    assert grp_res["name"] == "bridge-squad"

    bin_up = _extract_tool_json(
        await bridge.call_tool(
            "upload_file",
            {
                "project_ref": b_proj["slug"],
                "filename": "bridge.png",
                "content_base64": base64.b64encode(_PNG_BYTES).decode("ascii"),
                "mime_type": "image/png",
                "channel_name": "war-room",
                "uploader_session_id": b1["id"],
            },
        )
    )
    assert bin_up["sha256"] == hashlib.sha256(_PNG_BYTES).hexdigest()

    bin_dl = _extract_tool_json(
        await bridge.call_tool(
            "download_file",
            {"file_id": bin_up["id"]},
        )
    )
    assert bin_dl["encoding"] == "base64"
    assert base64.b64decode(bin_dl["content_base64"]) == _PNG_BYTES

    b_sent = _extract_tool_json(
        await bridge.call_tool(
            "send_message",
            {
                "project_ref": b_proj["slug"],
                "sender_session_id": b1["id"],
                "channel_name": "war-room",
                "target_group_names": ["bridge-squad"],
                "file_ids": [bin_up["id"]],
                "content": "Bridge V2 fanout with PNG",
            },
        )
    )
    assert b_sent["message"]["routing_mode"] == "fanout"
    assert b_sent["message"]["target_group_names"] == ["bridge-squad"]
    assert b_sent["message"]["attachments"][0]["id"] == bin_up["id"]

    b2_inbox = _extract_tool_json(
        await bridge.call_tool(
            "fetch_inbox",
            {"session_id": b2["id"], "mark_read": True},
        )
    )
    assert len(b2_inbox["messages"]) == 1
    assert b2_inbox["messages"][0]["attachments"][0]["sha256"] == bin_up["sha256"]


async def test_v2_single_room_only_exclusivity(hub_service) -> None:
    """Sessions with single_room_only=True belong to at most one room at a time."""
    from agent_hub.models import MessageSend, ProjectCreate, SessionRegister

    await hub_service.create_project(ProjectCreate(name="Single Room Lab", slug="single-room-lab"))
    solo = await hub_service.register_session(
        "single-room-lab",
        SessionRegister(
            name="solo-agent",
            harness="antigravity",
            rooms=["room-a"],
            single_room_only=True,
        ),
    )
    assert solo.single_room_only is True

    # Should be in room-a, NOT in general
    general_members = await hub_service.list_room_members("single-room-lab", "general")
    room_a_members = await hub_service.list_room_members("single-room-lab", "room-a")
    assert all(m.id != solo.id for m in general_members)
    assert [m.id for m in room_a_members] == [solo.id]

    # Joining room-b atomically removes solo-agent from room-a
    await hub_service.join_room("single-room-lab", "room-b", solo.id)
    room_a_after = await hub_service.list_room_members("single-room-lab", "room-a")
    room_b_after = await hub_service.list_room_members("single-room-lab", "room-b")
    assert all(m.id != solo.id for m in room_a_after)
    assert [m.id for m in room_b_after] == [solo.id]

    # Broadcasts in room-a no longer reach solo-agent
    sender = await hub_service.register_session(
        "single-room-lab",
        SessionRegister(name="broadcaster", harness="claude-code", rooms=["room-a"]),
    )
    await hub_service.send_message(
        "single-room-lab",
        MessageSend(
            sender_session_id=sender.id,
            channel_name="room-a",
            message_type="broadcast",
            content="Only for room-a",
        ),
    )
    inbox = await hub_service.fetch_inbox(solo.id, mark_read=True)
    assert inbox.messages == []
