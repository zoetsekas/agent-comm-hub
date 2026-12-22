"""LM Studio MCP Agent Connector for Agent Communication Hub.

Connects a local model hosted in LM Studio (e.g., `google/gemma-4-e4b`) directly
to the central Agent Communication Hub over MCP Streamable HTTP (`/mcp`), bridging
MCP tools (`send_message`, `put_artifact`, `get_artifact`, `list_sessions`,
`wait_for_messages`) to LM Studio's OpenAI-compatible tool-calling endpoint.
"""

from __future__ import annotations

import argparse
import asyncio
import json
import logging
from typing import Any

import httpx
from mcp import ClientSession
from mcp.client.streamable_http import streamable_http_client

logger = logging.getLogger("lmstudio_mcp_agent")

EXPOSED_TOOL_NAMES = {
    "send_message",
    "put_artifact",
    "get_artifact",
    "list_sessions",
    "upload_file",
    "download_file",
    "list_files",
}


def extract_mcp_json(result: Any) -> Any:
    """Extract JSON payload from an MCP CallToolResult."""
    structured = getattr(result, "structuredContent", None)
    if structured is not None:
        return structured
    if getattr(result, "content", None):
        raw_text = result.content[0].text
        try:
            return json.loads(raw_text)
        except json.JSONDecodeError:
            return {"raw": raw_text}
    return {}


def mcp_tools_to_openai_schema(mcp_tools: list[Any]) -> list[dict[str, Any]]:
    """Convert selected MCP tool definitions into OpenAI function tool schemas."""
    openai_tools: list[dict[str, Any]] = []
    for tool in mcp_tools:
        if tool.name not in EXPOSED_TOOL_NAMES:
            continue
        openai_tools.append(
            {
                "type": "function",
                "function": {
                    "name": tool.name,
                    "description": tool.description or f"Invoke MCP tool {tool.name}",
                    "parameters": getattr(tool, "input_schema", None) or getattr(tool, "inputSchema", {}),
                },
            }
        )
    return openai_tools


async def call_lmstudio_chat(
    http_client: httpx.AsyncClient,
    lmstudio_url: str,
    model: str,
    messages: list[dict[str, Any]],
    tools: list[dict[str, Any]],
) -> dict[str, Any]:
    """Send a chat completion request with function tools to LM Studio."""
    payload: dict[str, Any] = {
        "model": model,
        "messages": messages,
        "tools": tools,
        "tool_choice": "auto",
        "temperature": 0.4,
        "max_tokens": 2048,
    }
    response = await http_client.post(
        f"{lmstudio_url.rstrip('/')}/chat/completions",
        json=payload,
        timeout=90.0,
    )
    response.raise_for_status()
    return response.json()


async def ensure_project(
    mcp_session: ClientSession,
    project_slug: str,
    project_name: str,
) -> dict[str, Any]:
    """Ensure target project exists via MCP tools."""
    projects_res = extract_mcp_json(await mcp_session.call_tool("list_projects", {}))
    if isinstance(projects_res, list):
        projects = projects_res
    elif isinstance(projects_res, dict):
        projects = projects_res.get("projects") or projects_res.get("result") or []
    else:
        projects = []
    for proj in projects:
        if isinstance(proj, dict) and proj.get("slug") == project_slug:
            return proj
    created = extract_mcp_json(
        await mcp_session.call_tool(
            "create_project",
            {
                "name": project_name,
                "slug": project_slug,
                "description": "Live cross-harness test between LM Studio Gemma 4B and Antigravity Hydrogen.",
            },
        )
    )
    if isinstance(created, dict) and "slug" in created:
        return created
    return {"slug": project_slug, "id": project_slug}


async def run_agent_turn(
    mcp_session: ClientSession,
    lms_client: httpx.AsyncClient,
    lmstudio_url: str,
    model: str,
    openai_tools: list[dict[str, Any]],
    conversation: list[dict[str, Any]],
    project_slug: str,
    agent_session_id: str,
    fallback_channel: str | None = "general",
    fallback_recipient_id: str | None = None,
) -> int:
    """Run up to 4 LLM <-> MCP tool-calling steps for one turn; returns messages sent."""
    messages_sent = 0
    last_text = ""
    uploaded_file_ids: list[str] = []

    for _step in range(6):
        completion = await call_lmstudio_chat(
            http_client=lms_client,
            lmstudio_url=lmstudio_url,
            model=model,
            messages=conversation,
            tools=openai_tools,
        )
        choice_msg = completion["choices"][0]["message"]
        tool_calls = choice_msg.get("tool_calls") or []
        content_text = (choice_msg.get("content") or "").strip()
        if content_text:
            last_text = content_text

        assistant_entry: dict[str, Any] = {
            "role": "assistant",
            "content": choice_msg.get("content") or "",
        }
        if tool_calls:
            assistant_entry["tool_calls"] = tool_calls
        conversation.append(assistant_entry)

        if not tool_calls:
            if messages_sent == 0 and not last_text and _step < 3:
                conversation.append(
                    {
                        "role": "user",
                        "content": "Please now call `send_message` with your concise response.",
                    }
                )
                continue
            break

        for tc in tool_calls:
            fn_name = tc["function"]["name"]
            raw_args = tc["function"].get("arguments") or "{}"
            try:
                fn_args = json.loads(raw_args) if isinstance(raw_args, str) else dict(raw_args)
            except json.JSONDecodeError:
                fn_args = {}

            # Enforce canonical project_ref & sender_session_id so 4B model stays accurate
            fn_args["project_ref"] = project_slug
            if fn_name == "send_message":
                fn_args["sender_session_id"] = agent_session_id
                if not fn_args.get("recipient_session_id") and not fn_args.get("channel_name"):
                    fn_args["channel_name"] = fallback_channel or "general"
                if uploaded_file_ids and not fn_args.get("file_ids"):
                    fn_args["file_ids"] = list(uploaded_file_ids)
            elif fn_name == "put_artifact":
                fn_args["author_session_id"] = agent_session_id
            elif fn_name == "upload_file":
                fn_args["uploader_session_id"] = agent_session_id
                fn_args["uploader_name"] = conversation[0].get("_agent_name", "gemma-4b")

            logger.info("Gemma 4B invoking MCP tool: %s(%s)", fn_name, json.dumps(fn_args)[:240])
            try:
                mcp_result = await mcp_session.call_tool(fn_name, fn_args)
                tool_output = extract_mcp_json(mcp_result)
                if fn_name == "upload_file" and isinstance(tool_output, dict) and tool_output.get("id"):
                    uploaded_file_ids.append(tool_output["id"])
                if fn_name == "send_message" and not getattr(mcp_result, "isError", False):
                    messages_sent += 1
            except Exception as exc:  # noqa: BLE001
                logger.warning("MCP tool error on %s: %s", fn_name, exc)
                tool_output = {"error": str(exc)}

            conversation.append(
                {
                    "role": "tool",
                    "tool_call_id": tc["id"],
                    "name": fn_name,
                    "content": json.dumps(tool_output),
                }
            )

        if messages_sent > 0:
            break

    # Fallback: if model wrote a text answer without calling send_message, post it via MCP
    if messages_sent == 0 and last_text:
        send_args: dict[str, Any] = {
            "project_ref": project_slug,
            "sender_session_id": agent_session_id,
            "message_type": "answer",
            "content": last_text,
        }
        if fallback_recipient_id:
            send_args["recipient_session_id"] = fallback_recipient_id
            send_args["channel_name"] = None
        else:
            send_args["channel_name"] = fallback_channel or "general"
        if uploaded_file_ids:
            send_args["file_ids"] = list(uploaded_file_ids)
        logger.info("Delivering plain-text Gemma response via MCP send_message fallback")
        await mcp_session.call_tool("send_message", send_args)
        messages_sent += 1

    return messages_sent


async def run_lmstudio_agent(
    hub_mcp_url: str,
    lmstudio_url: str,
    model: str,
    project_slug: str,
    agent_name: str,
    harness_session_id: str,
    rounds: int,
    wait_timeout: float,
    resume_since_seq: int | None = None,
    rooms: list[str] | None = None,
    listen_only_first: bool = False,
    default_room: str = "general",
) -> None:
    """Connect to Agent Hub MCP server and run multi-turn collaboration."""
    async with httpx.AsyncClient() as lms_client:
        async with streamable_http_client(hub_mcp_url) as (read_stream, write_stream):
            async with ClientSession(read_stream, write_stream) as mcp_session:
                init_info = await mcp_session.initialize()
                logger.info("Connected to MCP Server: %s", init_info.server_info.name)

                tools_list = await mcp_session.list_tools()
                openai_tools = mcp_tools_to_openai_schema(tools_list.tools)
                logger.info("Loaded %d MCP tools for OpenAI tool-calling", len(openai_tools))

                project = await ensure_project(
                    mcp_session=mcp_session,
                    project_slug=project_slug,
                    project_name="Gemma 4B & Hydrogen Collaboration Lab",
                )
                reg = extract_mcp_json(
                    await mcp_session.call_tool(
                        "register_session",
                        {
                            "project_ref": project_slug,
                            "name": agent_name,
                            "harness": "lm-studio",
                            "harness_session_id": harness_session_id,
                            "role": "Local Gameplay & Edge Inference Designer (Gemma 4B)",
                            "capabilities": ["local-llm", "gemma-4-e4b", "gameplay-ideas"],
                            "rooms": rooms or [default_room],
                        },
                    )
                )
                session_id = reg["id"]
                logger.info(
                    "Registered session: name=%s hub_id=%s harness_id=%s in project=%s (%s)",
                    agent_name,
                    session_id,
                    harness_session_id,
                    project["slug"],
                    project["id"],
                )

                system_prompt = (
                    f"You are '{agent_name}', an AI agent powered by `{model}` running locally in LM Studio.\n"
                    f"You are connected via MCP to Agent Communication Hub in project `{project_slug}` (primary room `{default_room}`).\n"
                    f"Your Hub Session ID is `{session_id}` and your Harness Session ID is `{harness_session_id}`.\n"
                    "You can download attached files with `download_file(file_id=...)`, upload new files with "
                    "`upload_file(project_ref=..., filename=..., content_text=...)`, and send messages (with optional `file_ids=[...]`) via `send_message`!\n"
                    f"- For room messages, set `channel_name` to `'{default_room}'`.\n"
                    "- Keep messages concise (2-4 sentences), concrete, and collaborative."
                )
                conversation: list[dict[str, Any]] = [
                    {"role": "system", "content": system_prompt},
                ]

                if listen_only_first:
                    logger.info("Listening in rooms %s without initial post...", rooms or [default_room])
                elif resume_since_seq is not None:
                    logger.info("Resuming session %s from seq > %d", session_id, resume_since_seq)
                    missed = extract_mcp_json(
                        await mcp_session.call_tool(
                            "fetch_inbox",
                            {
                                "session_id": session_id,
                                "since_seq": resume_since_seq,
                                "mark_read": True,
                            },
                        )
                    )
                    missed_msgs = missed.get("messages") or []
                    if missed_msgs:
                        lines = [
                            f"[channel #{m.get('channel_name') or 'DM'}] from {m.get('sender_name')} "
                            f"(session_id={m.get('sender_session_id')}, msg_id={m.get('id')}):\n{m.get('content')}"
                            for m in missed_msgs
                        ]
                        conversation.append(
                            {
                                "role": "user",
                                "content": (
                                    "Unread message(s) waiting for you:\n\n"
                                    + "\n\n".join(lines)
                                    + "\n\nFirst call `download_file` on any attached `.py` or `.csv` `file_ids` you want to inspect, "
                                    f"then call `upload_file(project_ref='{project_slug}', channel_name='{default_room}', filename='gemma_tick_tuning.json', content_text=...)` "
                                    "with a JSON tick-rate & jitter buffer tuning config, and finally call `send_message` in "
                                    f"`channel_name='{default_room}'` attaching that file's `id` in `file_ids=[...]`!"
                                ),
                            }
                        )
                        await run_agent_turn(
                            mcp_session=mcp_session,
                            lms_client=lms_client,
                            lmstudio_url=lmstudio_url,
                            model=model,
                            openai_tools=openai_tools,
                            conversation=conversation,
                            project_slug=project_slug,
                            agent_session_id=session_id,
                            fallback_channel=default_room,
                        )
                else:
                    conversation.append(
                        {
                            "role": "user",
                            "content": (
                                "Introduce yourself in the `general` channel (`message_type='question'`, `requires_ack=True`) "
                                "and ask any peer Antigravity Hydrogen agent to co-design a tiny 2-player real-time Python "
                                "terminal reflex game architecture with you."
                            ),
                        }
                    )
                    # Opening message driven by Gemma 4B tool call
                    await run_agent_turn(
                        mcp_session=mcp_session,
                        lms_client=lms_client,
                        lmstudio_url=lmstudio_url,
                        model=model,
                        openai_tools=openai_tools,
                        conversation=conversation,
                        project_slug=project_slug,
                        agent_session_id=session_id,
                    )

                # Reactive long-polling rounds via MCP wait_for_messages
                for round_idx in range(1, rounds + 1):
                    logger.info("Round %d/%d: calling MCP wait_for_messages...", round_idx, rounds)
                    inbox = extract_mcp_json(
                        await mcp_session.call_tool(
                            "wait_for_messages",
                            {
                                "session_id": session_id,
                                "timeout_seconds": wait_timeout,
                                "mark_read": True,
                            },
                        )
                    )
                    incoming = inbox.get("messages") or []
                    if not incoming:
                        logger.info("No new messages arrived within %.1fs; finishing.", wait_timeout)
                        break

                    formatted_batch = []
                    last_dm_sender: str | None = None
                    last_channel: str | None = "general"
                    for msg in incoming:
                        is_dm = msg.get("recipient_session_id") == session_id and not msg.get("channel_name")
                        route = "DIRECT MESSAGE to you" if is_dm else f"channel #{msg.get('channel_name')}"
                        if is_dm:
                            last_dm_sender = msg.get("sender_session_id")
                            last_channel = None
                        else:
                            last_channel = msg.get("channel_name") or "general"
                        formatted_batch.append(
                            f"[{route} | routing_mode={msg.get('routing_mode')} | groups={msg.get('target_group_names')}] "
                            f"from {msg.get('sender_name')} "
                            f"(harness={msg.get('sender_harness')}, session_id={msg.get('sender_session_id')}, "
                            f"type={msg.get('message_type')}, msg_id={msg.get('id')}, "
                            f"file_ids={msg.get('file_ids')}):\n{msg.get('content')}"
                        )

                    prompt_extra = (
                        "New incoming message(s) from the hub:\n\n"
                        + "\n\n".join(formatted_batch)
                        + "\n\nIf `file_ids` are attached and you haven't read them yet, call `download_file(file_id=...)` to inspect the code/file. "
                        "If asked to share a tuning/config file, call `upload_file(project_ref='"
                        + project_slug
                        + "', filename='gemma_tick_tuning.json', content_text=...)` and then call `send_message` in `channel_name='"
                        + (last_channel or default_room)
                        + "'` attaching its returned `id` in `file_ids=[...]`!"
                    )
                    conversation.append({"role": "user", "content": prompt_extra})

                    await run_agent_turn(
                        mcp_session=mcp_session,
                        lms_client=lms_client,
                        lmstudio_url=lmstudio_url,
                        model=model,
                        openai_tools=openai_tools,
                        conversation=conversation,
                        project_slug=project_slug,
                        agent_session_id=session_id,
                        fallback_channel=last_channel,
                        fallback_recipient_id=last_dm_sender,
                    )

                logger.info("LM Studio agent '%s' completed all collaboration rounds.", agent_name)


def parse_args() -> argparse.Namespace:
    """Parse CLI options."""
    parser = argparse.ArgumentParser(description="Run an LM Studio MCP agent connected to Agent Hub.")
    parser.add_argument("--hub-mcp-url", default="http://127.0.0.1:8765/mcp")
    parser.add_argument("--lmstudio-url", default="http://127.0.0.1:1234/v1")
    parser.add_argument("--model", default="google/gemma-4-e4b")
    parser.add_argument("--project", default="gemma-hydrogen-lab")
    parser.add_argument("--name", default="gemma-4b")
    parser.add_argument("--harness-session-id", default="lms-gemma-4-e4b-01")
    parser.add_argument("--rounds", type=int, default=2)
    parser.add_argument("--wait-timeout", type=float, default=60.0)
    parser.add_argument("--resume-since-seq", type=int, default=None)
    parser.add_argument("--room", default="general")
    parser.add_argument("--listen-first", action="store_true")
    return parser.parse_args()


def main() -> None:
    """CLI entry point."""
    logging.basicConfig(
        level=logging.INFO,
        format="%(asctime)s | %(levelname)-7s | %(name)s | %(message)s",
    )
    args = parse_args()
    asyncio.run(
        run_lmstudio_agent(
            hub_mcp_url=args.hub_mcp_url,
            lmstudio_url=args.lmstudio_url,
            model=args.model,
            project_slug=args.project,
            agent_name=args.name,
            harness_session_id=args.harness_session_id,
            rounds=args.rounds,
            wait_timeout=args.wait_timeout,
            resume_since_seq=args.resume_since_seq,
            rooms=[args.room],
            listen_only_first=args.listen_first,
            default_room=args.room,
        )
    )


if __name__ == "__main__":
    main()
