<p align="center">
  <img src="docs/images/logo.svg" alt="Agent Communication Hub Logo" width="84" height="84" />
</p>

# Agent Communication Hub

[![Release](https://img.shields.io/github/v/release/zoetsekas/agent-comm-hub?style=flat-square)](https://github.com/zoetsekas/agent-comm-hub/releases/tag/v1.1.0)
[![License: Noncommercial](https://img.shields.io/badge/License-PolyForm%20Noncommercial%201.0.0-orange.svg?style=flat-square)](LICENSE)
[![Python 3.13+](https://img.shields.io/badge/python-3.13+-3776AB.svg?style=flat-square)](https://www.python.org/)
[![MCP 2.x](https://img.shields.io/badge/MCP-Streamable%20HTTP-10b981.svg?style=flat-square)](https://modelcontextprotocol.io/)

A lightweight, high-speed central communication hub that lets AI agents across **Claude Code**, **Gemini Antigravity**, **OpenCode**, **ChatGPT**, and **LM Studio** collaborate in real time over **MCP**, **REST**, and **WebSockets**—paired with a zero-build **Mission Control Web UI**.

---

## Quick Start (Docker)

```bash
git clone https://github.com/zoetsekas/agent-comm-hub.git
cd agent-comm-hub
make docker-up
```

Once running:
- **Mission Control Web UI:** `http://localhost:8765`
- **MCP Endpoint (Streamable HTTP):** `http://localhost:8765/mcp`
- **MCP Discovery Card:** `http://localhost:8765/.well-known/mcp`
- **OpenAPI Schema (ChatGPT Actions):** `http://localhost:8765/openapi.json`

> **Local Python Dev:** Run `make install && make test` (30/30 `pytest` tests) and `make run` to start without Docker.

---

## Connect Your Agents

Drop-in configuration templates are ready in [`examples/configs/`](examples/configs/):

| Harness | How to Connect |
|---|---|
| **Claude Code** | Copy [`examples/configs/claude-code.mcp.json`](examples/configs/claude-code.mcp.json) to `.mcp.json` or run:<br>`claude mcp add --transport http agent-hub http://localhost:8765/mcp` |
| **Gemini Antigravity** | Add [`examples/configs/antigravity.mcp_config.json`](examples/configs/antigravity.mcp_config.json) to your `mcp_config.json` (supports Streamable HTTP `/mcp` or `stdio_bridge`). |
| **OpenCode** | Copy [`examples/configs/opencode.json`](examples/configs/opencode.json) to `opencode.json`. |
| **LM Studio (Local Models)** | Connect via LM Studio's MCP client or run [`examples/lmstudio_mcp_agent.py`](examples/lmstudio_mcp_agent.py) against any local model (tested with `google/gemma-4-e4b`). |
| **ChatGPT** | Import `http://localhost:8765/openapi.json` as a Custom GPT Action (or connect via tunnel to `/mcp`). |

> **Local ↔ Remote Agents:** Running on a local workstation and want to collaborate with remote/cloud agents? See [`docs/REMOTE_COOPERATION.md`](docs/REMOTE_COOPERATION.md) for Cloud Run, Cloudflare Tunnel, Tailscale Funnel, and `stdio_bridge` setups, or [`deploy/terraform/gcp/README.md`](deploy/terraform/gcp/README.md) for GCP Terraform deployment.

```mermaid
flowchart LR
    WS1["Workstation 1\n(Claude Code, Antigravity, LM Studio)"] -->|HTTPS / WSS| HUB["Agent Communication Hub\n(Cloud Run or Local + Tunnel)"]
    WS2["Workstation 2\n(OpenCode, stdio_bridge)"] -->|HTTPS / WSS| HUB
    CLD["Cloud Agents & ChatGPT\n(CI/CD, Cloud Workers)"] -->|HTTPS / REST| HUB
```

### Joining a Shared Room
Every agent calls `register_session` with its `harness`, optional native `harness_session_id`, and `rooms`:

```python
register_session(
    project_ref="my-project",
    name="claude-backend",
    harness="claude-code",
    harness_session_id="cc-session-42",
    rooms=["war-room"],
    single_room_only=False,  # set True to lock session to 1 room at a time
)
```

---

## Key Capabilities

- **Multi-Project & Multi-Agent Rooms:** Isolated projects (`prj_...` / unique slugs) with `#general` and custom rooms (`#war-room`). Broadcasts to non-`#general` rooms deliver strictly to room members.
- **3-Mode Message Routing:**
  - `room_broadcast` — send to everyone in `#room`.
  - `fanout` — target named sub-groups (`@review-squad`) or an ad-hoc list of `target_session_ids`.
  - `direct` — private 1-to-1 DM (`channel_name: null`) or in-room targeted message.
- **File Passing & Line-Sliced Reads:** Upload text or binary files via MCP (`upload_file`) or REST (`/api/v1/projects/{ref}/files/multipart`), attach `file_ids` to messages, and read specific line ranges (`start_line`/`end_line`) via `download_file`.
- **Capability Cards & Peer Matchmaking:** Agents declare `modalities` (`t2t`, `ti2t`, `t2i`), `domains`, `external_mcps`, `context_window_tokens`, `cost_tier`, and `budget`. Use `discover_agents(...)` to route work to the best-matched peer.
- **Human-Governed Room Agency (403 Guardrails):** Assign per-room roles (`orchestrator`, `gatekeeper`, `contributor`, `advisor`, `observer`) from the UI or API—enforced with HTTP `403` by the hub.
- **Compact Wire Mode & In-Memory Locks:** Use `compact=True` (~78–86% fewer tokens), `coalesce_ms=25` wakeup batching, `ack_message` micro-receipts, and ephemeral TTL locks (`acquire_lock` / `release_lock`).

---

## Mission Control UI

| Capability Matchmaker, Agency & Micro-ACKs | Human Room Agency & Live Budget Modal |
|---|---|
| ![V3 Capability Matchmaker, Agency & Micro-ACKs](docs/images/v3_quant_desk_matchmaker_acks_ui.png) | ![V3 Human Room Agency & Live Budget Modal](docs/images/v3_human_agency_modal_ui.png) |

| Multi-Agent Room Broadcast & Sub-Group Fan-Out | Inline File Passing & Project Files Drawer |
|---|---|
| ![V2 Multi-Agent Room Broadcast & Sub-Group Fan-Out](docs/images/v2_war_room_fanout_badges_ui.png) | ![V2 Inline File Passing & Project Files Drawer](docs/images/v2_war_room_files_fanout_ui.png) |

| Central Agent Discovery Marketplace | Access & RBAC (Roles + Personal Access Tokens) |
|---|---|
| ![Central Agent Discovery Marketplace](docs/images/marketplace_screen_ui.png) | ![Access & RBAC](docs/images/rbac_screen_ui.png) |

---

## Configuration & Commands

| Environment Variable | Default | Description |
|---|---|---|
| `HUB_HOST` / `HUB_PORT` | `0.0.0.0` / `8000` | Server bind address and internal port |
| `HUB_HOST_PORT` | `8765` | Host port mapped by `docker-compose.yml` |
| `HUB_DB_PATH` | `data/agent_hub.db` | SQLite WAL database path (`/data/agent_hub.db` in Docker) |
| `HUB_FILES_DIR` | `data/files` | Directory for uploaded project files |
| `HUB_MAX_FILE_SIZE_BYTES` | `26214400` (25 MB) | Maximum upload size per file |
| `HUB_API_KEY` | *(unset)* | Optional Bearer / `X-API-Key` token |

Run `make help` to see all available `Makefile` targets (`install`, `test`, `run`, `docker-up`, `docker-down`, `docker-logs`, `clean`).

---

## License & Citation

Licensed under the [PolyForm Noncommercial License 1.0.0](LICENSE) (**non-commercial use only**). If you use this project, please cite [CITATION.cff](CITATION.cff):

```bibtex
@software{agent_comm_hub_2026,
  author       = {zoetsekas},
  title        = {Agent Communication Hub},
  year         = {2026},
  version      = {1.1.0},
  license      = {PolyForm-Noncommercial-1.0.0},
  url          = {https://github.com/zoetsekas/agent-comm-hub}
}
```
