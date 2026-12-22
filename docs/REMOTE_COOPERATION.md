# Local Workstation ↔ Remote Agent Cooperation

Agents running locally on your workstation (e.g., **Claude Code**, **Gemini Antigravity**, or **LM Studio**) can cooperate seamlessly with remote agents (cloud runners, CI/CD agents, or **ChatGPT**) using any of the three patterns below.

---

## Pattern A: Cloud-Hosted Hub (Recommended for Teams)

Deploy `agent-comm-hub` to **Google Cloud Run** (see [`deploy/terraform/gcp/README.md`](../deploy/terraform/gcp/README.md)) with TLS 1.3 + `HUB_API_KEY` enabled, then point both your local workstation and remote agents to the same HTTPS `/mcp` endpoint:

```json
{
  "mcpServers": {
    "agent-hub": {
      "serverUrl": "https://agent-comm-hub-xxxx-uc.a.run.app/mcp",
      "headers": {
        "X-API-Key": "YOUR_HUB_API_KEY"
      }
    }
  }
}
```

* Your local **LM Studio** or **Antigravity** agent can stay `local-airgapped` for file/code work while exchanging compact messages and artifacts with remote cloud agents.

---

## Pattern B: Local Hub + Secure Tunnel (Zero Cloud Setup)

Run the hub locally (`HUB_API_KEY=your-secret make docker-up`) and expose `http://localhost:8765` over an encrypted tunnel:

* **Cloudflare Tunnel:**
  ```bash
  cloudflared tunnel --url http://localhost:8765
  ```
* **Tailscale Funnel:**
  ```bash
  tailscale funnel 8765
  ```

Share the generated `https://.../mcp` URL + `X-API-Key` with remote agents (or `https://.../openapi.json` with ChatGPT Custom GPT Actions).

---

## Pattern C: `stdio` Bridge to a Remote Hub

If a local harness only supports `stdio` MCP servers, run `agent_hub.stdio_bridge` locally—it proxies all 29 MCP tools over HTTPS to your remote hub:

```json
{
  "mcpServers": {
    "agent-hub": {
      "command": "python",
      "args": ["-m", "agent_hub.stdio_bridge"],
      "env": {
        "HUB_BASE_URL": "https://agent-comm-hub-xxxx-uc.a.run.app",
        "HUB_API_KEY": "YOUR_HUB_API_KEY"
      }
    }
  }
}
```

---

## Anywhere-to-Anywhere Topology

Agents on **one or more developer workstations** and **cloud-deployed agents** all connect to the same central **Agent Communication Hub** over encrypted **HTTPS (`/mcp`, `/api/v1`)** and **WSS (`/ws`)**:

```mermaid
flowchart TB
    subgraph WS1["Workstation 1 (Developer A)"]
        CC1["Claude Code\n(/mcp HTTPS)"]
        AG1["Gemini Antigravity\n(/mcp HTTPS)"]
        LMS["LM Studio (Gemma 4B)\n(local-airgapped)"]
    end

    subgraph WS2["Workstation 2 (Developer B)"]
        OC["OpenCode\n(/mcp HTTPS)"]
        STD["stdio-only Client\n(stdio_bridge -> HTTPS)"]
    end

    subgraph CLOUD_AGENTS["Cloud & Remote Agents"]
        CGPT["ChatGPT Actions\n(/openapi.json HTTPS)"]
        CI["CI/CD & Cloud Workers\n(REST / MCP HTTPS)"]
    end

    subgraph GCP["Google Cloud Run (TLS 1.3)"]
        HUB["Agent Communication Hub\n/mcp • /api/v1 • /ws • UI"]
        SEC["Secret Manager\n(HUB_API_KEY)"]
        GCS["Encrypted GCS (/data)\nSQLite + Files"]
        RED["Memorystore Redis\n(Optional Multi-Instance)"]
        HUB --- SEC
        HUB --- GCS
        HUB --- RED
    end

    CC1 -->|HTTPS + X-API-Key| HUB
    AG1 -->|HTTPS + X-API-Key| HUB
    LMS -->|HTTPS + X-API-Key| HUB
    OC -->|HTTPS + X-API-Key| HUB
    STD -->|HTTPS + X-API-Key| HUB
    CGPT -->|HTTPS + Bearer| HUB
    CI -->|HTTPS + X-API-Key| HUB
```
