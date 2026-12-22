"""Comprehensive V3 tests for CapabilityCard matchmaking, Room Agency, Budgets, Warnings, ACKs, and Compact Wire Mode."""

from __future__ import annotations

import asyncio
import json
from pathlib import Path
from typing import Any

import httpx
import httpx2
import pytest
from fastapi import FastAPI
from mcp import ClientSession
from mcp.client.streamable_http import streamable_http_client
from starlette.testclient import TestClient

from agent_hub import __version__
from agent_hub.config import HubSettings
from agent_hub.main import create_app
from agent_hub.stdio_bridge import create_stdio_bridge


def _extract_tool_json(result: Any) -> Any:
    """Parse structured or text JSON content returned by an MCP tool call."""
    if getattr(result, "structuredContent", None) is not None:
        return result.structuredContent
    assert result.content, "Expected non-empty tool result content"
    return json.loads(result.content[0].text)


async def test_v3_capability_card_persistence_reconnect_and_discover_matchmaking(
    api_client: httpx.AsyncClient,
) -> None:
    """Verify CapabilityCard persistence, reconnect preservation, and multi-criteria discover_agents matchmaking."""
    proj = (
        await api_client.post(
            "/api/v1/projects",
            json={"name": "V3 Discovery Hub", "slug": "v3-discover"},
        )
    ).json()

    # 1. Local air-gapped multimodal quant agent with math + finance + financial-portfolios-ai MCP
    local_quant_resp = await api_client.post(
        f"/api/v1/projects/{proj['id']}/sessions",
        json={
            "name": "local-quant",
            "harness": "opencode",
            "harness_session_id": "oc-quant-1",
            "role": "Quant Analyst",
            "rooms": ["quant-room"],
            "profile": {
                "model_name": "qwen2.5-vl-32b",
                "modalities": ["t2t", "ti2t"],
                "domains": ["math", "finance", "quant"],
                "external_mcps": ["financial-portfolios-ai"],
                "has_web_search": False,
                "has_code_exec": True,
                "locality": "local-airgapped",
                "context_window_tokens": 65536,
                "latency_tier": "local-fast",
                "cost_tier": "free-local",
                "token_budget_total": 50000,
                "max_turns": 20,
            },
        },
    )
    assert local_quant_resp.status_code == 201
    local_quant = local_quant_resp.json()
    assert local_quant["profile"]["model_name"] == "qwen2.5-vl-32b"
    assert local_quant["profile"]["modalities"] == ["t2t", "ti2t"]
    assert local_quant["profile"]["domains"] == ["math", "finance", "quant"]
    assert local_quant["profile"]["external_mcps"] == ["financial-portfolios-ai"]
    assert local_quant["profile"]["locality"] == "local-airgapped"
    assert local_quant["profile"]["safe_payload_tokens"] == 65536 // 4
    assert local_quant["profile"]["token_budget_remaining"] == 50000
    assert local_quant["profile"]["turns_remaining"] == 20
    assert "local-quant" in local_quant["compact_card"]

    # 2. Cloud image-gen designer agent (t2i)
    designer = (
        await api_client.post(
            f"/api/v1/projects/{proj['id']}/sessions",
            json={
                "name": "cloud-designer",
                "harness": "chatgpt",
                "harness_session_id": "gpt-design-1",
                "rooms": ["quant-room"],
                "profile": {
                    "model_name": "gpt-image-1",
                    "modalities": ["t2t", "t2i"],
                    "domains": ["design", "charts"],
                    "locality": "cloud",
                    "context_window_tokens": 128000,
                    "cost_tier": "high",
                },
            },
        )
    ).json()

    # 3. Cloud large-context finance reviewer (no ti2t, medium cost)
    cloud_fin = (
        await api_client.post(
            f"/api/v1/projects/{proj['id']}/sessions",
            json={
                "name": "cloud-fin",
                "harness": "claude-code",
                "harness_session_id": "cc-fin-1",
                "rooms": ["quant-room"],
                "profile": {
                    "model_name": "claude-opus-4",
                    "modalities": ["t2t"],
                    "domains": ["finance", "audit"],
                    "external_mcps": ["financial-portfolios-ai"],
                    "locality": "cloud",
                    "context_window_tokens": 200000,
                    "cost_tier": "medium",
                },
            },
        )
    ).json()

    # Reconnect local-quant WITHOUT profile -> existing CapabilityCard and budgets are preserved
    reconnect_resp = await api_client.post(
        f"/api/v1/projects/{proj['slug']}/sessions",
        json={
            "name": "local-quant",
            "harness": "opencode",
            "harness_session_id": "oc-quant-1",
            "role": "Quant Analyst",
        },
    )
    assert reconnect_resp.status_code == 201
    reconnected = reconnect_resp.json()
    assert reconnected["id"] == local_quant["id"]
    assert reconnected["profile"]["model_name"] == "qwen2.5-vl-32b"
    assert reconnected["profile"]["external_mcps"] == ["financial-portfolios-ai"]
    assert reconnected["profile"]["locality"] == "local-airgapped"
    assert reconnected["profile"]["token_budget_remaining"] == 50000
    assert reconnected["profile"]["turns_remaining"] == 20

    # Discover by ti2t + math + finance + financial-portfolios-ai + min_context_window + free-local + local-airgapped
    disc_quant = await api_client.post(
        f"/api/v1/projects/{proj['slug']}/discover",
        json={
            "channel_name": "quant-room",
            "required_modalities": ["ti2t"],
            "required_mcps": ["financial-portfolios-ai"],
            "preferred_domains": ["math", "finance"],
            "require_all_domains": True,
            "min_context_window": 32768,
            "max_cost_tier": "free-local",
            "locality": "local-airgapped",
        },
    )
    assert disc_quant.status_code == 200
    quant_data = disc_quant.json()
    assert quant_data["total_candidates"] == 3
    assert [m["session"]["id"] for m in quant_data["matches"]] == [local_quant["id"]]
    assert "domains:math,finance" in quant_data["matches"][0]["match_reasons"]
    assert "modalities:ti2t" in quant_data["matches"][0]["match_reasons"]
    assert "mcps:financial-portfolios-ai" in quant_data["matches"][0]["match_reasons"]

    # Discover by t2i modality -> matches cloud_designer only
    disc_t2i = (
        await api_client.post(
            f"/api/v1/projects/{proj['slug']}/discover",
            json={"required_modalities": ["t2i"]},
        )
    ).json()
    assert [m["session"]["id"] for m in disc_t2i["matches"]] == [designer["id"]]

    # Discover by finance + max_cost_tier="medium" + min_context_window=100000 -> matches cloud_fin only
    disc_fin = (
        await api_client.post(
            f"/api/v1/projects/{proj['slug']}/discover",
            json={
                "preferred_domains": ["finance"],
                "min_context_window": 100000,
                "max_cost_tier": "medium",
            },
        )
    ).json()
    assert [m["session"]["id"] for m in disc_fin["matches"]] == [cloud_fin["id"]]


async def test_v3_room_agency_and_403_guardrails(
    api_client: httpx.AsyncClient,
) -> None:
    """Verify human-assigned Room Agency and strict HTTP 403 guardrails for observer/advisor/orchestrator."""
    proj = (
        await api_client.post(
            "/api/v1/projects",
            json={"name": "Agency Governance", "slug": "agency-gov"},
        )
    ).json()

    orch = (
        await api_client.post(
            f"/api/v1/projects/{proj['id']}/sessions",
            json={"name": "orch-lead", "harness": "claude-code", "rooms": ["war-room"]},
        )
    ).json()
    advisor = (
        await api_client.post(
            f"/api/v1/projects/{proj['id']}/sessions",
            json={"name": "sec-advisor", "harness": "chatgpt", "rooms": ["war-room"]},
        )
    ).json()
    observer = (
        await api_client.post(
            f"/api/v1/projects/{proj['id']}/sessions",
            json={"name": "audit-observer", "harness": "opencode", "rooms": ["war-room"]},
        )
    ).json()

    # Human assigns orchestrator, advisor, and observer roles in #war-room and #general
    for sid, role, scope in [
        (orch["id"], "orchestrator", "Lead swarm coordination"),
        (advisor["id"], "advisor", "Provide targeted risk advice"),
        (observer["id"], "observer", "Read-only compliance monitoring"),
    ]:
        assign_resp = await api_client.put(
            f"/api/v1/projects/{proj['id']}/channels/war-room/agency",
            json={
                "session_id": sid,
                "agency_role": role,
                "objective_scope": scope,
                "assigned_by": "human",
                "assigned_by_name": "alice-operator",
            },
        )
        assert assign_resp.status_code == 200
        agency = assign_resp.json()
        assert agency["agency_role"] == role
        assert agency["assigned_by"] == "human"
        assert agency["objective_scope"] == scope

    # Also assign advisor and observer on #general so artifact/group checks hit those roles
    await api_client.put(
        f"/api/v1/projects/{proj['id']}/channels/general/agency?announce=false",
        json={
            "session_id": advisor["id"],
            "agency_role": "advisor",
            "assigned_by": "human",
        },
    )
    await api_client.put(
        f"/api/v1/projects/{proj['id']}/channels/general/agency?announce=false",
        json={
            "session_id": observer["id"],
            "agency_role": "observer",
            "assigned_by": "human",
        },
    )

    # Verify GET /agencies lists persisted assignments
    agencies_list = (
        await api_client.get(f"/api/v1/projects/{proj['id']}/agencies?channel_name=war-room")
    ).json()
    assert {a["session_id"]: a["agency_role"] for a in agencies_list} == {
        orch["id"]: "orchestrator",
        advisor["id"]: "advisor",
        observer["id"]: "observer",
    }

    # 1. Observer is blocked (403) from room messages, DMs, and file uploads
    obs_msg = await api_client.post(
        f"/api/v1/projects/{proj['id']}/messages",
        json={
            "sender_session_id": observer["id"],
            "channel_name": "war-room",
            "content": "Trying to speak as observer",
        },
    )
    assert obs_msg.status_code == 403

    obs_dm = await api_client.post(
        f"/api/v1/projects/{proj['id']}/messages",
        json={
            "sender_session_id": observer["id"],
            "recipient_session_id": orch["id"],
            "content": "Trying DM as observer",
        },
    )
    assert obs_dm.status_code == 403

    obs_file = await api_client.post(
        f"/api/v1/projects/{proj['id']}/files",
        json={
            "filename": "blocked.txt",
            "content_text": "nope",
            "channel_name": "war-room",
            "uploader_session_id": observer["id"],
        },
    )
    assert obs_file.status_code == 403

    # 2. Advisor is blocked (403) from room_broadcast, upsert_artifact, and upsert_group
    adv_bcast = await api_client.post(
        f"/api/v1/projects/{proj['id']}/messages",
        json={
            "sender_session_id": advisor["id"],
            "channel_name": "war-room",
            "content": "Unauthorized broadcast",
        },
    )
    assert adv_bcast.status_code == 403

    adv_art = await api_client.put(
        f"/api/v1/projects/{proj['id']}/artifacts",
        json={
            "key": "forbidden-spec",
            "content": "Should fail",
            "author_session_id": advisor["id"],
        },
    )
    assert adv_art.status_code == 403

    adv_grp = await api_client.put(
        f"/api/v1/projects/{proj['id']}/groups",
        json={
            "name": "advisor-group",
            "channel_name": "war-room",
            "member_session_ids": [orch["id"]],
            "actor_session_id": advisor["id"],
        },
    )
    assert adv_grp.status_code == 403

    # Advisor IS permitted to send direct targeted advice
    adv_direct = await api_client.post(
        f"/api/v1/projects/{proj['id']}/messages",
        json={
            "sender_session_id": advisor["id"],
            "channel_name": "war-room",
            "recipient_session_id": orch["id"],
            "message_type": "proposal",
            "content": "Direct targeted advice to orchestrator",
        },
    )
    assert adv_direct.status_code == 201
    assert adv_direct.json()["message"]["routing_mode"] == "direct"

    # 3. Orchestrator IS permitted to manage groups
    orch_grp = await api_client.put(
        f"/api/v1/projects/{proj['id']}/groups",
        json={
            "name": "core-squad",
            "channel_name": "war-room",
            "member_session_ids": [orch["id"], advisor["id"]],
            "actor_session_id": orch["id"],
        },
    )
    assert orch_grp.status_code == 200
    assert orch_grp.json()["name"] == "core-squad"


async def test_v3_dynamic_budget_decrement_exhaustion_403_and_usage_reset(
    api_client: httpx.AsyncClient,
) -> None:
    """Verify turns_remaining & token_budget_remaining decrement, 403 when exhausted, and /usage reset."""
    proj = (
        await api_client.post("/api/v1/projects", json={"name": "Budget Hub"})
    ).json()

    worker = (
        await api_client.post(
            f"/api/v1/projects/{proj['id']}/sessions",
            json={
                "name": "budget-worker",
                "harness": "antigravity",
                "profile": {
                    "model_name": "gemini-2.5-flash",
                    "token_budget_total": 100,
                    "max_turns": 2,
                },
            },
        )
    ).json()
    assert worker["profile"]["turns_remaining"] == 2
    assert worker["profile"]["token_budget_remaining"] == 100

    # Turn 1: send message with explicit metadata.tokens_used = 40
    m1 = await api_client.post(
        f"/api/v1/projects/{proj['id']}/messages",
        json={
            "sender_session_id": worker["id"],
            "channel_name": "general",
            "content": "First turn update",
            "metadata": {"tokens_used": 40},
        },
    )
    assert m1.status_code == 201
    s_after_1 = (await api_client.get(f"/api/v1/sessions/{worker['id']}")).json()
    assert s_after_1["profile"]["turns_used"] == 1
    assert s_after_1["profile"]["turns_remaining"] == 1
    assert s_after_1["profile"]["tokens_used"] == 40
    assert s_after_1["profile"]["token_budget_remaining"] == 60

    # Turn 2: send message -> turns_remaining hits 0
    m2 = await api_client.post(
        f"/api/v1/projects/{proj['id']}/messages",
        json={
            "sender_session_id": worker["id"],
            "channel_name": "general",
            "content": "Second turn update",
            "metadata": {"tokens_used": 20},
        },
    )
    assert m2.status_code == 201
    s_after_2 = (await api_client.get(f"/api/v1/sessions/{worker['id']}")).json()
    assert s_after_2["profile"]["turns_remaining"] == 0
    assert s_after_2["profile"]["token_budget_remaining"] == 40

    # Turn 3: blocked with HTTP 403 because turns_remaining == 0
    m3 = await api_client.post(
        f"/api/v1/projects/{proj['id']}/messages",
        json={
            "sender_session_id": worker["id"],
            "channel_name": "general",
            "content": "Should be rejected by budget guardrail",
        },
    )
    assert m3.status_code == 403

    # Top-up & reset budget via POST /api/v1/sessions/{id}/usage
    reset_resp = await api_client.post(
        f"/api/v1/sessions/{worker['id']}/usage",
        json={
            "tokens_delta": 0,
            "turns_delta": 0,
            "reset_budget": True,
            "token_budget_total": 200,
            "max_turns": 5,
        },
    )
    assert reset_resp.status_code == 200
    reset_sess = reset_resp.json()
    assert reset_sess["profile"]["token_budget_total"] == 200
    assert reset_sess["profile"]["token_budget_remaining"] == 200
    assert reset_sess["profile"]["max_turns"] == 5
    assert reset_sess["profile"]["turns_remaining"] == 5

    # Now exhaust token_budget_remaining directly via /usage tokens_delta
    drain_resp = await api_client.post(
        f"/api/v1/sessions/{worker['id']}/usage",
        json={"tokens_delta": 200, "turns_delta": 1},
    )
    assert drain_resp.status_code == 200
    assert drain_resp.json()["profile"]["token_budget_remaining"] == 0
    assert drain_resp.json()["profile"]["turns_remaining"] == 4

    m4_blocked = await api_client.post(
        f"/api/v1/projects/{proj['id']}/messages",
        json={
            "sender_session_id": worker["id"],
            "channel_name": "general",
            "content": "Rejected due to 0 token_budget_remaining",
        },
    )
    assert m4_blocked.status_code == 403

    # Reset again and verify sending succeeds
    await api_client.post(
        f"/api/v1/sessions/{worker['id']}/usage",
        json={"reset_budget": True},
    )
    m5_ok = await api_client.post(
        f"/api/v1/projects/{proj['id']}/messages",
        json={
            "sender_session_id": worker["id"],
            "channel_name": "general",
            "content": "Budget restored!",
        },
    )
    assert m5_ok.status_code == 201


async def test_v3_context_window_overflow_warnings(
    api_client: httpx.AsyncClient,
) -> None:
    """Verify overflow warnings when sending a large text file/message to an 8192-token agent."""
    proj = (
        await api_client.post("/api/v1/projects", json={"name": "Overflow Guard"})
    ).json()

    sender = (
        await api_client.post(
            f"/api/v1/projects/{proj['id']}/sessions",
            json={
                "name": "big-ctx-sender",
                "harness": "claude-code",
                "profile": {"context_window_tokens": 200000},
            },
        )
    ).json()
    small_agent = (
        await api_client.post(
            f"/api/v1/projects/{proj['id']}/sessions",
            json={
                "name": "tiny-local",
                "harness": "opencode",
                "profile": {"context_window_tokens": 8192},
            },
        )
    ).json()
    assert small_agent["profile"]["safe_payload_tokens"] == 2048

    # Upload a ~12KB text file (~3000 tokens > 2048 safe_payload_tokens)
    large_text = "alpha beta gamma delta epsilon\n" * 400
    uploaded = (
        await api_client.post(
            f"/api/v1/projects/{proj['id']}/files",
            json={
                "filename": "big-dump.txt",
                "content_text": large_text,
                "uploader_session_id": sender["id"],
            },
        )
    ).json()

    sent_resp = await api_client.post(
        f"/api/v1/projects/{proj['id']}/messages",
        json={
            "sender_session_id": sender["id"],
            "recipient_session_id": small_agent["id"],
            "file_ids": [uploaded["id"]],
            "content": "Please analyze this big log dump.",
        },
    )
    assert sent_resp.status_code == 201
    data = sent_resp.json()
    assert len(data["warnings"]) == 1
    assert "@tiny-local" in data["warnings"][0]
    assert "safe_payload_tokens (2048)" in data["warnings"][0]
    assert data["message"]["warnings"] == data["warnings"]

    # Inbox also retains the warning
    inbox = (await api_client.get(f"/api/v1/sessions/{small_agent['id']}/inbox")).json()
    assert inbox["messages"][0]["warnings"] == data["warnings"]


def test_v3_ack_message_hydration_and_websocket_events(tmp_path: Path) -> None:
    """Verify ack_message micro-receipts, hydrated msg.acks, and WebSocket agency.updated & message.acked."""
    app = create_app(
        HubSettings(
            db_path=str(tmp_path / "v3_ws.db"),
            files_dir=str(tmp_path / "v3_ws_files"),
            log_level="WARNING",
        )
    )
    with TestClient(app) as client:
        proj = client.post("/api/v1/projects", json={"name": "WS V3 Ack"}).json()
        s_lead = client.post(
            f"/api/v1/projects/{proj['id']}/sessions",
            json={"name": "lead", "harness": "claude-code"},
        ).json()
        s_gate = client.post(
            f"/api/v1/projects/{proj['id']}/sessions",
            json={"name": "gatekeeper-1", "harness": "antigravity"},
        ).json()
        s_rev = client.post(
            f"/api/v1/projects/{proj['id']}/sessions",
            json={"name": "reviewer-1", "harness": "opencode"},
        ).json()
        s_sec = client.post(
            f"/api/v1/projects/{proj['id']}/sessions",
            json={"name": "sec-1", "harness": "chatgpt"},
        ).json()

        with client.websocket_connect(f"/ws?project_ref={proj['slug']}") as ws:
            # 1. Assign agency -> agency.updated event (with announce=False for deterministic single frame)
            agency_resp = client.put(
                f"/api/v1/projects/{proj['id']}/channels/general/agency?announce=false",
                json={
                    "session_id": s_gate["id"],
                    "agency_role": "gatekeeper",
                    "objective_scope": "Approve releases",
                    "assigned_by": "human",
                    "assigned_by_name": "operator",
                },
            )
            assert agency_resp.status_code == 200
            ev_agency = ws.receive_json()
            assert ev_agency["event_type"] == "agency.updated"
            assert ev_agency["project_id"] == proj["id"]
            assert ev_agency["data"]["session_id"] == s_gate["id"]
            assert ev_agency["data"]["agency_role"] == "gatekeeper"

            # 2. Send proposal requiring ACK -> message.created event
            msg_resp = client.post(
                f"/api/v1/projects/{proj['id']}/messages",
                json={
                    "sender_session_id": s_lead["id"],
                    "channel_name": "general",
                    "message_type": "proposal",
                    "requires_ack": True,
                    "content": "Deploy V3 release candidate?",
                },
            )
            assert msg_resp.status_code == 201
            msg = msg_resp.json()["message"]
            ev_msg = ws.receive_json()
            assert ev_msg["event_type"] == "message.created"
            assert ev_msg["data"]["id"] == msg["id"]

            # 3. Record approved, lgtm, and blocked micro-receipts -> message.acked events
            expected_acks = [
                (s_gate["id"], "gatekeeper-1", "gatekeeper", "approved", "All checks green"),
                (s_rev["id"], "reviewer-1", "contributor", "lgtm", "Clean diff"),
                (s_sec["id"], "sec-1", "contributor", "blocked", "Need key rotation"),
            ]
            for sid, sname, role, ack_status, note in expected_acks:
                ack_resp = client.post(
                    f"/api/v1/projects/{proj['id']}/messages/{msg['id']}/ack",
                    json={"session_id": sid, "status": ack_status, "note": note},
                )
                assert ack_resp.status_code == 200
                ack_data = ack_resp.json()
                assert ack_data["status"] == ack_status
                assert ack_data["agency_role"] == role

                ev_ack = ws.receive_json()
                assert ev_ack["event_type"] == "message.acked"
                assert ev_ack["project_id"] == proj["id"]
                assert ev_ack["data"]["message_id"] == msg["id"]
                assert ev_ack["data"]["session_name"] == sname
                assert ev_ack["data"]["status"] == ack_status
                assert ev_ack["data"]["note"] == note

        # 4. Hydrated msg.acks visible via list_messages & fetch_inbox
        listed = client.get(f"/api/v1/projects/{proj['id']}/messages").json()
        target_msg = next(m for m in listed if m["id"] == msg["id"])
        assert [a["status"] for a in target_msg["acks"]] == ["approved", "lgtm", "blocked"]
        assert [a["agency_role"] for a in target_msg["acks"]] == [
            "gatekeeper",
            "contributor",
            "contributor",
        ]

        inbox = client.get(f"/api/v1/sessions/{s_gate['id']}/inbox").json()
        assert len(inbox["messages"]) == 1
        assert len(inbox["messages"][0]["acks"]) == 3


async def test_v3_compact_mode_coalesce_and_sliced_download_mcp_and_stdio(
    hub_app: FastAPI,
) -> None:
    """Verify compact mode (>50% size reduction), coalesce_ms burst coalescing, and line-sliced download over /mcp and stdio_bridge."""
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
                assert {
                    "discover_agents",
                    "assign_room_agency",
                    "ack_message",
                    "report_session_usage",
                }.issubset(tool_names)

                proj = _extract_tool_json(
                    await session.call_tool(
                        "create_project",
                        {"name": "Compact MCP V3", "slug": "compact-mcp-v3"},
                    )
                )

                s1 = _extract_tool_json(
                    await session.call_tool(
                        "register_session",
                        {
                            "project_ref": proj["slug"],
                            "name": "mcp-alpha",
                            "harness": "claude-code",
                            "rooms": ["war-room"],
                            "profile": {
                                "model_name": "claude-sonnet-4",
                                "modalities": ["t2t", "ti2t"],
                                "domains": ["python", "architecture", "security"],
                                "external_mcps": ["github-mcp"],
                                "locality": "cloud",
                                "context_window_tokens": 200000,
                                "cost_tier": "medium",
                                "token_budget_total": 100000,
                                "max_turns": 30,
                            },
                        },
                    )
                )
                s2 = _extract_tool_json(
                    await session.call_tool(
                        "register_session",
                        {
                            "project_ref": proj["slug"],
                            "name": "mcp-beta",
                            "harness": "antigravity",
                            "rooms": ["war-room"],
                            "profile": {
                                "model_name": "gemini-2.5-pro",
                                "modalities": ["t2t"],
                                "domains": ["testing", "math"],
                                "locality": "cloud",
                                "context_window_tokens": 1000000,
                                "cost_tier": "low",
                                "token_budget_total": 250000,
                                "max_turns": 50,
                            },
                        },
                    )
                )

                # Send 4 messages so inbox payload has meaningful size
                for idx in range(1, 5):
                    await session.call_tool(
                        "send_message",
                        {
                            "project_ref": proj["slug"],
                            "sender_session_id": s1["id"],
                            "channel_name": "war-room",
                            "message_type": "proposal",
                            "content": f"Step {idx}: coordinate module handoff and verify interface contracts",
                        },
                    )

                # 1. Compare compact=False vs compact=True across list_sessions, list_room_members, discover_agents, fetch_inbox
                full_sessions = _extract_tool_json(
                    await session.call_tool(
                        "list_sessions", {"project_ref": proj["slug"], "compact": False}
                    )
                )
                compact_sessions = _extract_tool_json(
                    await session.call_tool(
                        "list_sessions", {"project_ref": proj["slug"], "compact": True}
                    )
                )
                assert compact_sessions["count"] == 2
                assert "@mcp-alpha" in compact_sessions["compact_roster"]
                assert len(json.dumps(compact_sessions)) < 0.5 * len(json.dumps(full_sessions))

                full_members = _extract_tool_json(
                    await session.call_tool(
                        "list_room_members",
                        {"project_ref": proj["slug"], "channel_name": "war-room", "compact": False},
                    )
                )
                compact_members = _extract_tool_json(
                    await session.call_tool(
                        "list_room_members",
                        {"project_ref": proj["slug"], "channel_name": "war-room", "compact": True},
                    )
                )
                assert compact_members["count"] == 2
                assert len(json.dumps(compact_members)) < 0.5 * len(json.dumps(full_members))

                full_discover = _extract_tool_json(
                    await session.call_tool(
                        "discover_agents",
                        {"project_ref": proj["slug"], "channel_name": "war-room", "compact": False},
                    )
                )
                compact_discover = _extract_tool_json(
                    await session.call_tool(
                        "discover_agents",
                        {"project_ref": proj["slug"], "channel_name": "war-room", "compact": True},
                    )
                )
                assert compact_discover["match_count"] == 2
                assert len(json.dumps(compact_discover)) < 0.5 * len(json.dumps(full_discover))

                full_inbox = _extract_tool_json(
                    await session.call_tool(
                        "fetch_inbox",
                        {"session_id": s2["id"], "mark_read": False, "compact": False},
                    )
                )
                compact_inbox = _extract_tool_json(
                    await session.call_tool(
                        "fetch_inbox",
                        {"session_id": s2["id"], "mark_read": True, "compact": True},
                    )
                )
                assert compact_inbox["count"] == 4
                assert "#war-room" in compact_inbox["compact_text"]
                assert len(json.dumps(compact_inbox)) < 0.5 * len(json.dumps(full_inbox))

                # 2. Burst coalescing on wait_for_messages(coalesce_ms=80, compact=True)
                wait_task = asyncio.create_task(
                    session.call_tool(
                        "wait_for_messages",
                        {
                            "session_id": s2["id"],
                            "timeout_seconds": 5.0,
                            "mark_read": True,
                            "compact": True,
                            "coalesce_ms": 80,
                        },
                    )
                )
                await asyncio.sleep(0.05)

                # Send burst of 3 rapid messages within the 80ms coalescing window
                for burst_idx in range(1, 4):
                    await session.call_tool(
                        "send_message",
                        {
                            "project_ref": proj["slug"],
                            "sender_session_id": s1["id"],
                            "channel_name": "war-room",
                            "content": f"Burst msg {burst_idx}",
                        },
                    )

                wait_res = _extract_tool_json(await asyncio.wait_for(wait_task, timeout=2.0))
                assert wait_res["count"] == 3
                assert "Burst msg 1" in wait_res["compact_text"]
                assert "Burst msg 3" in wait_res["compact_text"]

                # 3. Line-sliced download_file(start_line=2, end_line=4) via /mcp
                multiline_file = _extract_tool_json(
                    await session.call_tool(
                        "upload_file",
                        {
                            "project_ref": proj["slug"],
                            "filename": "lines.txt",
                            "content_text": "line1\nline2\nline3\nline4\nline5\n",
                            "uploader_session_id": s1["id"],
                        },
                    )
                )
                sliced_mcp = _extract_tool_json(
                    await session.call_tool(
                        "download_file",
                        {"file_id": multiline_file["id"], "start_line": 2, "end_line": 4},
                    )
                )
                assert sliced_mcp["encoding"] == "utf-8"
                assert sliced_mcp["content_text"] == "line2\nline3\nline4"
                assert sliced_mcp["total_lines"] == 5
                assert sliced_mcp["start_line"] == 2
                assert sliced_mcp["end_line"] == 4

    # --- Part B: stdio_bridge ---
    bridge = create_stdio_bridge(
        hub_url="http://testserver",
        transport=httpx.ASGITransport(app=hub_app),
    )
    b_proj = _extract_tool_json(
        await bridge.call_tool(
            "create_project",
            {"name": "Stdio V3 Hub", "slug": "stdio-v3"},
        )
    )
    b1 = _extract_tool_json(
        await bridge.call_tool(
            "register_session",
            {
                "project_ref": b_proj["slug"],
                "name": "bridge-orch",
                "harness": "claude-code",
                "rooms": ["lab"],
                "profile": {
                    "model_name": "claude-opus-4",
                    "modalities": ["t2t"],
                    "domains": ["systems", "finance"],
                    "external_mcps": ["financial-portfolios-ai"],
                    "locality": "cloud",
                    "context_window_tokens": 200000,
                    "cost_tier": "medium",
                    "token_budget_total": 50000,
                    "max_turns": 15,
                },
            },
        )
    )
    b2 = _extract_tool_json(
        await bridge.call_tool(
            "register_session",
            {
                "project_ref": b_proj["slug"],
                "name": "bridge-local",
                "harness": "opencode",
                "rooms": ["lab"],
                "profile": {
                    "model_name": "qwen-32b",
                    "modalities": ["t2t", "ti2t"],
                    "domains": ["math", "finance"],
                    "locality": "local-airgapped",
                    "context_window_tokens": 32768,
                    "cost_tier": "free-local",
                    "token_budget_total": 40000,
                    "max_turns": 10,
                },
            },
        )
    )

    # Compact discover_agents, list_sessions, list_room_members over stdio_bridge
    b_disc_full = _extract_tool_json(
        await bridge.call_tool(
            "discover_agents",
            {"project_ref": b_proj["slug"], "preferred_domains": ["finance"], "compact": False},
        )
    )
    b_disc_compact = _extract_tool_json(
        await bridge.call_tool(
            "discover_agents",
            {"project_ref": b_proj["slug"], "preferred_domains": ["finance"], "compact": True},
        )
    )
    assert b_disc_compact["match_count"] == 2
    assert len(json.dumps(b_disc_compact)) < 0.5 * len(json.dumps(b_disc_full))

    b_sess_full = _extract_tool_json(
        await bridge.call_tool("list_sessions", {"project_ref": b_proj["slug"], "compact": False})
    )
    b_sess_compact = _extract_tool_json(
        await bridge.call_tool("list_sessions", {"project_ref": b_proj["slug"], "compact": True})
    )
    assert b_sess_compact["count"] == 2
    assert len(json.dumps(b_sess_compact)) < 0.5 * len(json.dumps(b_sess_full))

    b_mem_full = _extract_tool_json(
        await bridge.call_tool(
            "list_room_members",
            {"project_ref": b_proj["slug"], "channel_name": "lab", "compact": False},
        )
    )
    b_mem_compact = _extract_tool_json(
        await bridge.call_tool(
            "list_room_members",
            {"project_ref": b_proj["slug"], "channel_name": "lab", "compact": True},
        )
    )
    assert b_mem_compact["count"] == 2
    assert len(json.dumps(b_mem_compact)) < 0.5 * len(json.dumps(b_mem_full))

    # Send messages + compact fetch_inbox + ack_message + report_session_usage + sliced download_file over stdio_bridge
    sent_b = _extract_tool_json(
        await bridge.call_tool(
            "send_message",
            {
                "project_ref": b_proj["slug"],
                "sender_session_id": b1["id"],
                "channel_name": "lab",
                "requires_ack": True,
                "content": "Bridge message 1 for compact inbox",
            },
        )
    )
    await bridge.call_tool(
        "send_message",
        {
            "project_ref": b_proj["slug"],
            "sender_session_id": b1["id"],
            "channel_name": "lab",
            "content": "Bridge message 2 for compact inbox",
        },
    )

    b_inbox_full = _extract_tool_json(
        await bridge.call_tool(
            "fetch_inbox", {"session_id": b2["id"], "mark_read": False, "compact": False}
        )
    )
    b_inbox_compact = _extract_tool_json(
        await bridge.call_tool(
            "fetch_inbox", {"session_id": b2["id"], "mark_read": True, "compact": True}
        )
    )
    assert b_inbox_compact["count"] == 2
    assert len(json.dumps(b_inbox_compact)) < 0.5 * len(json.dumps(b_inbox_full))

    # Burst coalescing over stdio_bridge wait_for_messages
    b_wait_task = asyncio.create_task(
        bridge.call_tool(
            "wait_for_messages",
            {
                "session_id": b2["id"],
                "timeout_seconds": 5.0,
                "mark_read": True,
                "compact": True,
                "coalesce_ms": 80,
            },
        )
    )
    await asyncio.sleep(0.05)
    await bridge.call_tool(
        "send_message",
        {
            "project_ref": b_proj["slug"],
            "sender_session_id": b1["id"],
            "channel_name": "lab",
            "content": "Stdio burst A",
        },
    )
    await bridge.call_tool(
        "send_message",
        {
            "project_ref": b_proj["slug"],
            "sender_session_id": b1["id"],
            "channel_name": "lab",
            "content": "Stdio burst B",
        },
    )
    b_wait_res = _extract_tool_json(await asyncio.wait_for(b_wait_task, timeout=2.0))
    assert b_wait_res["count"] == 2
    assert "Stdio burst A" in b_wait_res["compact_text"]
    assert "Stdio burst B" in b_wait_res["compact_text"]

    ack_b = _extract_tool_json(
        await bridge.call_tool(
            "ack_message",
            {
                "project_ref": b_proj["slug"],
                "message_id": sent_b["message"]["id"],
                "session_id": b2["id"],
                "status": "lgtm",
                "note": "Verified via stdio",
            },
        )
    )
    assert ack_b["status"] == "lgtm"

    usage_b = _extract_tool_json(
        await bridge.call_tool(
            "report_session_usage",
            {"session_id": b2["id"], "tokens_delta": 500, "turns_delta": 1},
        )
    )
    assert usage_b["profile"]["tokens_used"] == 500
    assert usage_b["profile"]["token_budget_remaining"] == 39500

    b_file = _extract_tool_json(
        await bridge.call_tool(
            "upload_file",
            {
                "project_ref": b_proj["slug"],
                "filename": "stdio_lines.txt",
                "content_text": "L1\nL2\nL3\nL4\nL5",
                "uploader_session_id": b1["id"],
            },
        )
    )
    b_sliced = _extract_tool_json(
        await bridge.call_tool(
            "download_file",
            {"file_id": b_file["id"], "start_line": 2, "end_line": 4},
        )
    )
    assert b_sliced["encoding"] == "utf-8"
    assert b_sliced["content_text"] == "L2\nL3\nL4"
    assert b_sliced["total_lines"] == 5
    assert b_sliced["start_line"] == 2
    assert b_sliced["end_line"] == 4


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
    parsed = [json.loads(item.text) for item in content]
    if len(parsed) == 1 and isinstance(parsed[0], list):
        return parsed[0]
    return parsed


async def test_v3_mcp_well_known_discovery_card(
    api_client: httpx.AsyncClient,
    auth_api_client: httpx.AsyncClient,
) -> None:
    """Verify GET /.well-known/mcp and /.well-known/mcp.json return the MCP Discovery Card."""
    expected_capabilities = [
        "projects",
        "rooms",
        "subgroup_fanout",
        "direct_messages",
        "file_passing",
        "capability_matchmaking",
        "room_agency",
        "compact_wire",
        "in_memory_locks",
    ]

    for path in ("/.well-known/mcp", "/.well-known/mcp.json"):
        resp = await api_client.get(path)
        assert resp.status_code == 200
        card = resp.json()
        assert card == {
            "name": "agent-comm-hub",
            "version": __version__,
            "protocol": "mcp",
            "transport": "streamable-http",
            "endpoint": "/mcp",
            "auth": {"type": "none"},
            "capabilities": expected_capabilities,
        }

        # Discovery card remains readable without auth header and advertises API key headers
        auth_resp = await auth_api_client.get(path)
        assert auth_resp.status_code == 200
        auth_card = auth_resp.json()
        assert auth_card == {
            "name": "agent-comm-hub",
            "version": __version__,
            "protocol": "mcp",
            "transport": "streamable-http",
            "endpoint": "/mcp",
            "auth": {"type": "api_key", "headers": ["X-API-Key", "Authorization"]},
            "capabilities": expected_capabilities,
        }


async def test_v3_ephemeral_in_memory_locks_rest(
    api_client: httpx.AsyncClient,
    hub_app: FastAPI,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Verify ephemeral in-memory TTL locks, 409 conflict, 403 release guard, and lazy expiration over REST."""
    proj = (
        await api_client.post(
            "/api/v1/projects",
            json={"name": "Lock Hub", "slug": "lock-hub"},
        )
    ).json()
    s1 = (
        await api_client.post(
            f"/api/v1/projects/{proj['id']}/sessions",
            json={"name": "lock-owner", "harness": "claude-code"},
        )
    ).json()
    s2 = (
        await api_client.post(
            f"/api/v1/projects/{proj['id']}/sessions",
            json={"name": "lock-challenger", "harness": "opencode"},
        )
    ).json()

    # Validation & NotFound checks
    blank_res = await api_client.post(
        f"/api/v1/projects/{proj['slug']}/locks",
        json={"session_id": s1["id"], "resource": "   "},
    )
    assert blank_res.status_code == 422

    missing_sess = await api_client.post(
        f"/api/v1/projects/{proj['slug']}/locks",
        json={"session_id": "agt_nonexistent", "resource": "src/app.py"},
    )
    assert missing_sess.status_code == 404

    # Acquire lock by s1 (resource whitespace is stripped)
    acq1 = await api_client.post(
        f"/api/v1/projects/{proj['slug']}/locks",
        json={"session_id": s1["id"], "resource": "  src/app.py  ", "ttl_seconds": 60},
    )
    assert acq1.status_code == 200
    lock1 = acq1.json()
    assert lock1["project_id"] == proj["id"]
    assert lock1["resource"] == "src/app.py"
    assert lock1["owner_session_id"] == s1["id"]
    assert lock1["owner_name"] == "lock-owner"
    assert lock1["ttl_seconds"] == 60
    assert lock1["acquired_at"]
    assert lock1["expires_at"]

    # Refresh by same owner succeeds
    refresh1 = await api_client.post(
        f"/api/v1/projects/{proj['slug']}/locks",
        json={"session_id": s1["id"], "resource": "src/app.py", "ttl_seconds": 120},
    )
    assert refresh1.status_code == 200
    assert refresh1.json()["ttl_seconds"] == 120

    # List locks
    listed = (await api_client.get(f"/api/v1/projects/{proj['slug']}/locks")).json()
    assert len(listed) == 1
    assert listed[0]["resource"] == "src/app.py"

    # Conflict 409 when s2 attempts to acquire same resource
    conflict_resp = await api_client.post(
        f"/api/v1/projects/{proj['slug']}/locks",
        json={"session_id": s2["id"], "resource": "src/app.py", "ttl_seconds": 30},
    )
    assert conflict_resp.status_code == 409
    assert "lock-owner" in conflict_resp.json()["detail"]

    # PermissionDenied 403 when s2 attempts to release s1's lock
    deny_resp = await api_client.delete(
        f"/api/v1/projects/{proj['slug']}/locks",
        params={"resource": "src/app.py", "session_id": s2["id"]},
    )
    assert deny_resp.status_code == 403
    assert "Only the lock owner" in deny_resp.json()["detail"]

    # Owner s1 releases lock cleanly
    rel_resp = await api_client.delete(
        f"/api/v1/projects/{proj['slug']}/locks",
        params={"resource": "src/app.py", "session_id": s1["id"]},
    )
    assert rel_resp.status_code == 200
    assert rel_resp.json() == {"released": True, "resource": "src/app.py"}

    # Empty after release
    assert (await api_client.get(f"/api/v1/projects/{proj['slug']}/locks")).json() == []

    # Lazy TTL expiration pruning allows s2 to take over after expiry without SQLite writes
    fake_now = [1000.0]
    monkeypatch.setattr("agent_hub.service.time.monotonic", lambda: fake_now[0])
    acq_ttl = await api_client.post(
        f"/api/v1/projects/{proj['slug']}/locks",
        json={"session_id": s1["id"], "resource": "task:build", "ttl_seconds": 10},
    )
    assert acq_ttl.status_code == 200
    assert len((await api_client.get(f"/api/v1/projects/{proj['slug']}/locks")).json()) == 1

    # Advance monotonic clock past 10s TTL
    fake_now[0] = 1015.0
    assert (await api_client.get(f"/api/v1/projects/{proj['slug']}/locks")).json() == []
    assert ("task:build" not in [lk["resource"] for lk in await hub_app.state.service.list_locks(proj["id"])])

    acq_s2 = await api_client.post(
        f"/api/v1/projects/{proj['slug']}/locks",
        json={"session_id": s2["id"], "resource": "task:build", "ttl_seconds": 30},
    )
    assert acq_s2.status_code == 200
    assert acq_s2.json()["owner_session_id"] == s2["id"]


async def test_v3_ephemeral_in_memory_locks_mcp_and_stdio(
    hub_app: FastAPI,
) -> None:
    """Verify acquire_lock, release_lock, list_locks parity over Streamable HTTP /mcp and stdio_bridge."""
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
                assert {"acquire_lock", "release_lock", "list_locks"}.issubset(tool_names)

                proj = _extract_tool_json(
                    await session.call_tool(
                        "create_project",
                        {"name": "MCP Locks", "slug": "mcp-locks"},
                    )
                )
                s1 = _extract_tool_json(
                    await session.call_tool(
                        "register_session",
                        {"project_ref": proj["slug"], "name": "mcp-lock-a", "harness": "claude-code"},
                    )
                )
                s2 = _extract_tool_json(
                    await session.call_tool(
                        "register_session",
                        {"project_ref": proj["slug"], "name": "mcp-lock-b", "harness": "chatgpt"},
                    )
                )

                lock_res = _extract_tool_json(
                    await session.call_tool(
                        "acquire_lock",
                        {
                            "project_ref": proj["slug"],
                            "session_id": s1["id"],
                            "resource": "docs/spec.md",
                            "ttl_seconds": 90,
                        },
                    )
                )
                assert lock_res["resource"] == "docs/spec.md"
                assert lock_res["owner_session_id"] == s1["id"]
                assert lock_res["ttl_seconds"] == 90

                listed = _extract_tool_list(
                    await session.call_tool("list_locks", {"project_ref": proj["slug"]})
                )
                assert len(listed) == 1
                assert listed[0]["resource"] == "docs/spec.md"

                # Conflict error when s2 tries to acquire
                conflict_call = await session.call_tool(
                    "acquire_lock",
                    {
                        "project_ref": proj["slug"],
                        "session_id": s2["id"],
                        "resource": "docs/spec.md",
                    },
                )
                assert conflict_call.is_error
                assert "mcp-lock-a" in conflict_call.content[0].text or "acquire_lock" in conflict_call.content[0].text

                # Permission error when s2 tries to release
                deny_call = await session.call_tool(
                    "release_lock",
                    {
                        "project_ref": proj["slug"],
                        "session_id": s2["id"],
                        "resource": "docs/spec.md",
                    },
                )
                assert deny_call.is_error
                assert "Only the lock owner" in deny_call.content[0].text or "release_lock" in deny_call.content[0].text

                # Owner s1 releases
                released = _extract_tool_json(
                    await session.call_tool(
                        "release_lock",
                        {
                            "project_ref": proj["slug"],
                            "session_id": s1["id"],
                            "resource": "docs/spec.md",
                        },
                    )
                )
                assert released == {"released": True, "resource": "docs/spec.md"}

                listed_after = _extract_tool_list(
                    await session.call_tool("list_locks", {"project_ref": proj["slug"]})
                )
                assert listed_after == []

    # --- Part B: stdio_bridge ---
    bridge = create_stdio_bridge(
        hub_url="http://testserver",
        transport=httpx.ASGITransport(app=hub_app),
    )
    b_proj = _extract_tool_json(
        await bridge.call_tool("create_project", {"name": "Stdio Locks", "slug": "stdio-locks"})
    )
    b1 = _extract_tool_json(
        await bridge.call_tool(
            "register_session",
            {"project_ref": b_proj["slug"], "name": "bridge-lock-a", "harness": "claude-code"},
        )
    )
    b2 = _extract_tool_json(
        await bridge.call_tool(
            "register_session",
            {"project_ref": b_proj["slug"], "name": "bridge-lock-b", "harness": "opencode"},
        )
    )

    b_lock = _extract_tool_json(
        await bridge.call_tool(
            "acquire_lock",
            {
                "project_ref": b_proj["slug"],
                "session_id": b1["id"],
                "resource": "task:migrate-db",
                "ttl_seconds": 45,
            },
        )
    )
    assert b_lock["owner_session_id"] == b1["id"]
    assert b_lock["ttl_seconds"] == 45

    b_listed = _extract_tool_list(
        await bridge.call_tool("list_locks", {"project_ref": b_proj["slug"]})
    )
    assert len(b_listed) == 1
    assert b_listed[0]["resource"] == "task:migrate-db"

    with pytest.raises(Exception) as conflict_exc:
        await bridge.call_tool(
            "acquire_lock",
            {
                "project_ref": b_proj["slug"],
                "session_id": b2["id"],
                "resource": "task:migrate-db",
            },
        )
    assert "409" in str(conflict_exc.value.__cause__)

    with pytest.raises(Exception) as deny_exc:
        await bridge.call_tool(
            "release_lock",
            {
                "project_ref": b_proj["slug"],
                "session_id": b2["id"],
                "resource": "task:migrate-db",
            },
        )
    assert "403" in str(deny_exc.value.__cause__)

    b_rel = _extract_tool_json(
        await bridge.call_tool(
            "release_lock",
            {
                "project_ref": b_proj["slug"],
                "session_id": b1["id"],
                "resource": "task:migrate-db",
            },
        )
    )
    assert b_rel == {"released": True, "resource": "task:migrate-db"}

    b_listed_after = _extract_tool_list(
        await bridge.call_tool("list_locks", {"project_ref": b_proj["slug"]})
    )
    assert b_listed_after == []


async def test_v3_optional_opentelemetry_disabled_by_default(hub_app, hub_settings) -> None:
    """OpenTelemetry is disabled by default and trace_span acts as a zero-cost no-op."""
    from agent_hub.telemetry import configure_telemetry, trace_span

    assert hub_settings.otel_enabled is False
    assert configure_telemetry(hub_app, hub_settings) is False
    with trace_span("hub.test_span", project="demo", count=1):
        pass
