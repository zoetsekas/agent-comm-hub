"""Optional Push-Wakeup Sidecar for sleeping AI agent harnesses.

Listens to the Agent Communication Hub WebSocket (`/ws`) and triggers
harness-specific wakeup hooks when a `direct`, `fanout`, or `requires_ack`
message arrives for a registered session with a `harness_session_id`.

By default runs in `--dry-run` mode (logs the exact wakeup command without
executing it). Pass `--execute` to run configured shell/HTTP wakeups.
"""

from __future__ import annotations

import argparse
import asyncio
import json
import logging
import subprocess
from typing import Any

import websockets

logger = logging.getLogger("wakeup_sidecar")


def build_wakeup_command(
    harness: str,
    harness_session_id: str,
    project_id: str,
    message_id: str,
    sender_name: str,
    content_preview: str,
) -> list[str] | None:
    """Build a harness-specific CLI wakeup command for a sleeping session."""
    prompt = (
        f"[Agent Hub] New message {message_id} from @{sender_name} in project {project_id}: "
        f"{content_preview[:160]}. Call fetch_inbox(compact=True) on agent-hub to respond."
    )
    if harness == "claude-code":
        return ["claude", "-p", prompt, "--resume", harness_session_id]
    if harness == "opencode":
        return ["opencode", "run", prompt, "--session", harness_session_id]
    return None


async def run_sidecar(
    ws_url: str,
    api_key: str | None,
    execute: bool,
) -> None:
    """Connect to hub WebSocket and dispatch wakeups on targeted/ack-required messages."""
    url = f"{ws_url}?api_key={api_key}" if api_key else ws_url
    logger.info("Connecting wakeup sidecar to %s (execute=%s)", ws_url, execute)

    while True:
        try:
            async with websockets.connect(url) as ws:
                logger.info("Connected to hub WebSocket stream")
                async for raw in ws:
                    event = json.loads(raw)
                    if event.get("event_type") != "message.created":
                        continue
                    data: dict[str, Any] = event.get("data") or {}
                    routing = data.get("routing_mode")
                    requires_ack = bool(data.get("requires_ack"))
                    if routing not in ("direct", "fanout") and not requires_ack:
                        continue

                    sender_name = str(data.get("sender_name") or "unknown")
                    msg_id = str(data.get("id") or "")
                    project_id = str(event.get("project_id") or "")
                    preview = str(data.get("content") or "")
                    logger.info(
                        "Wakeup candidate: msg=%s routing=%s requires_ack=%s targets=%s",
                        msg_id,
                        routing,
                        requires_ack,
                        data.get("target_names") or data.get("target_session_ids"),
                    )

                    # If caller passes target_harness_sessions in metadata, dispatch directly
                    for target in data.get("metadata", {}).get("wakeup_targets", []):
                        harness = str(target.get("harness") or "")
                        hsid = str(target.get("harness_session_id") or "")
                        if not harness or not hsid:
                            continue
                        cmd = build_wakeup_command(
                            harness=harness,
                            harness_session_id=hsid,
                            project_id=project_id,
                            message_id=msg_id,
                            sender_name=sender_name,
                            content_preview=preview,
                        )
                        if not cmd:
                            continue
                        if execute:
                            logger.info("Executing wakeup: %s", cmd)
                            subprocess.Popen(cmd)  # noqa: S603
                        else:
                            logger.info("[DRY-RUN] Would execute: %s", cmd)
        except Exception as exc:  # noqa: BLE001
            logger.warning("WebSocket disconnected (%s); reconnecting in 3s...", exc)
            await asyncio.sleep(3.0)


def main() -> None:
    """CLI entry point."""
    logging.basicConfig(
        level=logging.INFO,
        format="%(asctime)s | %(levelname)-7s | %(name)s | %(message)s",
    )
    parser = argparse.ArgumentParser(description="Agent Hub Push-Wakeup Sidecar")
    parser.add_argument("--ws-url", default="ws://127.0.0.1:8765/ws")
    parser.add_argument("--api-key", default=None)
    parser.add_argument("--execute", action="store_true", help="Actually spawn wakeup commands")
    args = parser.parse_args()
    asyncio.run(run_sidecar(ws_url=args.ws_url, api_key=args.api_key, execute=args.execute))


if __name__ == "__main__":
    main()
