"""End-to-end tests for MCP 2.x Streamable HTTP endpoint (/mcp) and stdio_bridge."""

from __future__ import annotations

import json
from typing import Any

import httpx
import httpx2
from fastapi import FastAPI
from mcp import ClientSession
from mcp.client.streamable_http import streamable_http_client

from agent_hub.stdio_bridge import create_stdio_bridge


def _extract_tool_json(result: Any) -> Any:
    """Parse structured or text JSON content returned by an MCP tool call."""
    if getattr(result, "structuredContent", None) is not None:
        return result.structuredContent
    assert result.content, "Expected non-empty tool result content"
    text = result.content[0].text
    return json.loads(text)


async def test_mcp_streamable_http_client_workflow(hub_app: FastAPI) -> None:
    """Connect via MCP 2.x streamable_http_client + ClientSession and invoke hub tools."""
    transport = httpx2.ASGITransport(app=hub_app)
    async with httpx2.AsyncClient(transport=transport, base_url="http://testserver") as http_client:
        async with streamable_http_client(
            "http://testserver/mcp",
            http_client=http_client,
        ) as (read_stream, write_stream):
            async with ClientSession(read_stream, write_stream) as session:
                init_result = await session.initialize()
                assert init_result.server_info.name == "agent-comm-hub"

                tools_resp = await session.list_tools()
                tool_names = {tool.name for tool in tools_resp.tools}
                assert {
                    "create_project",
                    "register_session",
                    "send_message",
                    "fetch_inbox",
                    "wait_for_messages",
                    "put_artifact",
                    "get_artifact",
                }.issubset(tool_names)

                # 1. create_project
                proj_res = await session.call_tool(
                    "create_project",
                    {"name": "MCP Streamable Project", "slug": "mcp-stream"},
                )
                project = _extract_tool_json(proj_res)
                assert project["slug"] == "mcp-stream"

                # 2. register_session (Claude Code + Antigravity)
                s1 = _extract_tool_json(
                    await session.call_tool(
                        "register_session",
                        {
                            "project_ref": "mcp-stream",
                            "name": "claude-mcp",
                            "harness": "claude-code",
                            "harness_session_id": "cc-mcp-1",
                        },
                    )
                )
                s2 = _extract_tool_json(
                    await session.call_tool(
                        "register_session",
                        {
                            "project_ref": "mcp-stream",
                            "name": "agy-mcp",
                            "harness": "antigravity",
                            "harness_session_id": "agy-mcp-2",
                        },
                    )
                )
                assert s1["id"].startswith("agt_")
                assert s2["id"].startswith("agt_")

                # 3. send_message
                sent = _extract_tool_json(
                    await session.call_tool(
                        "send_message",
                        {
                            "project_ref": "mcp-stream",
                            "sender_session_id": s1["id"],
                            "channel_name": "general",
                            "message_type": "proposal",
                            "content": "Contract published over /mcp",
                            "requires_ack": True,
                        },
                    )
                )
                assert sent["message"]["content"] == "Contract published over /mcp"
                assert sent["unread_count"] == 0

                # 4. fetch_inbox
                inbox = _extract_tool_json(
                    await session.call_tool(
                        "fetch_inbox",
                        {"session_id": s2["id"], "mark_read": True},
                    )
                )
                assert len(inbox["messages"]) == 1
                assert inbox["messages"][0]["id"] == sent["message"]["id"]
                assert inbox["unread_count"] == 0

                # 5. put_artifact
                artifact = _extract_tool_json(
                    await session.call_tool(
                        "put_artifact",
                        {
                            "project_ref": "mcp-stream",
                            "key": "mcp-spec",
                            "title": "MCP Spec",
                            "content": "# Spec v1",
                            "author_session_id": s1["id"],
                        },
                    )
                )
                assert artifact["key"] == "mcp-spec"
                assert artifact["version"] == 1


async def test_mcp_endpoint_requires_api_key_when_configured(auth_hub_app: FastAPI) -> None:
    """Verify /mcp rejects unauthenticated calls (401) and accepts X-API-Key."""
    transport = httpx2.ASGITransport(app=auth_hub_app)

    async with httpx2.AsyncClient(transport=transport, base_url="http://testserver") as unauth:
        resp = await unauth.post(
            "/mcp",
            json={
                "jsonrpc": "2.0",
                "id": 1,
                "method": "initialize",
                "params": {
                    "protocolVersion": "2025-03-26",
                    "capabilities": {},
                    "clientInfo": {"name": "test", "version": "1.0"},
                },
            },
            headers={"Accept": "application/json, text/event-stream"},
        )
        assert resp.status_code == 401

    async with httpx2.AsyncClient(
        transport=transport,
        base_url="http://testserver",
        headers={"X-API-Key": "test-secret-hub-key"},
    ) as authed:
        async with streamable_http_client(
            "http://testserver/mcp",
            http_client=authed,
        ) as (read_stream, write_stream):
            async with ClientSession(read_stream, write_stream) as session:
                await session.initialize()
                projects = _extract_tool_json(await session.call_tool("list_projects", {}))
                assert projects == [] or isinstance(projects, dict)


async def test_stdio_bridge_tool_proxy_over_asgi_transport(
    hub_app: FastAPI,
    auth_hub_app: FastAPI,
    monkeypatch,
) -> None:
    """Execute stdio_bridge tools end-to-end over an ASGI httpx transport."""
    bridge = create_stdio_bridge(
        hub_url="http://testserver",
        transport=httpx.ASGITransport(app=hub_app),
    )

    project = _extract_tool_json(
        await bridge.call_tool(
            "create_project",
            {"name": "Stdio Bridge Project", "slug": "stdio-proj"},
        )
    )
    assert project["slug"] == "stdio-proj"

    channel = _extract_tool_json(
        await bridge.call_tool(
            "create_channel",
            {"project_ref": "stdio-proj", "name": "design", "topic": "Architecture"},
        )
    )
    assert channel["name"] == "design"

    s1 = _extract_tool_json(
        await bridge.call_tool(
            "register_session",
            {
                "project_ref": "stdio-proj",
                "name": "bridge-agent-1",
                "harness": "antigravity",
                "harness_session_id": "agy-bridge-1",
            },
        )
    )
    s2 = _extract_tool_json(
        await bridge.call_tool(
            "register_session",
            {
                "project_ref": "stdio-proj",
                "name": "bridge-agent-2",
                "harness": "opencode",
                "rooms": ["design"],
            },
        )
    )

    hb = _extract_tool_json(
        await bridge.call_tool(
            "heartbeat_session",
            {"session_id": s2["id"], "status": "busy"},
        )
    )
    assert hb["status"] == "busy"

    sent = _extract_tool_json(
        await bridge.call_tool(
            "send_message",
            {
                "project_ref": "stdio-proj",
                "sender_session_id": s1["id"],
                "channel_name": "design",
                "content": "Hello via stdio bridge",
            },
        )
    )
    assert sent["message"]["channel_name"] == "design"

    inbox = _extract_tool_json(
        await bridge.call_tool(
            "fetch_inbox",
            {"session_id": s2["id"], "mark_read": True},
        )
    )
    assert len(inbox["messages"]) == 1
    assert inbox["messages"][0]["content"] == "Hello via stdio bridge"

    ingest_res = _extract_tool_json(
        await bridge.call_tool(
            "ingest_messages",
            {
                "project_ref": "stdio-proj",
                "messages": [
                    {
                        "sender_name": "imported-gpt",
                        "sender_harness": "chatgpt",
                        "content": "Imported note",
                    }
                ],
            },
        )
    )
    assert ingest_res["ingested_count"] == 1

    art = _extract_tool_json(
        await bridge.call_tool(
            "put_artifact",
            {
                "project_ref": "stdio-proj",
                "key": "bridge-doc",
                "content": "Shared doc",
                "author_session_id": s1["id"],
            },
        )
    )
    assert art["version"] == 1

    fetched_art = _extract_tool_json(
        await bridge.call_tool(
            "get_artifact",
            {"project_ref": "stdio-proj", "key": "bridge-doc"},
        )
    )
    assert fetched_art["content"] == "Shared doc"

    # Also verify authenticated stdio_bridge using HUB_BASE_URL + HUB_API_KEY env vars
    monkeypatch.setenv("HUB_BASE_URL", "http://testserver")
    monkeypatch.setenv("HUB_API_KEY", "test-secret-hub-key")
    auth_bridge = create_stdio_bridge(transport=httpx.ASGITransport(app=auth_hub_app))
    authed_proj = _extract_tool_json(
        await auth_bridge.call_tool(
            "create_project",
            {"name": "Authed Bridge Project", "slug": "authed-bridge"},
        )
    )
    assert authed_proj["slug"] == "authed-bridge"
