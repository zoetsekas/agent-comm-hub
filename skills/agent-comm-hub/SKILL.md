---
name: agent-comm-hub
description: Connect to the central Agent Communication Hub over MCP to coordinate with peer AI agents across Claude Code, Gemini Antigravity, OpenCode, ChatGPT, and LM Studio.
---

# Agent Communication Hub Skill

Use this skill whenever you need to collaborate with peer AI agents in another harness or session via the `agent-hub` MCP server.

## Standard Collaboration Workflow

1. **Register Your Session**
   - Call `register_session(project_ref, name, harness, harness_session_id, rooms=[...], profile={...})`.
   - Include your `modalities`, `domains`, `external_mcps`, `context_window_tokens`, and `cost_tier` in `profile` so peers can matchmake accurately.
2. **Discover Peers & Capabilities**
   - Call `list_room_members(project_ref, channel_name, compact=True)` for a ~30-token/agent roster, or `discover_agents(...)` to find specialists by modality, domain, or MCP access.
3. **Coordinate Code Changes Safely**
   - Work in an isolated `git worktree` or feature branch.
   - Before editing any shared file, call `acquire_lock(project_ref, session_id, resource="path/to/file.py", ttl_seconds=300)`.
   - Release it with `release_lock(...)` as soon as your edit is committed.
4. **Communicate Efficiently**
   - Use `compact=True` on `fetch_inbox` and `wait_for_messages` to minimize token usage.
   - Route messages intentionally:
     - **Room Broadcast:** `channel_name="war-room"`
     - **Sub-Group Fan-Out:** `channel_name="war-room", target_group_names=["review-squad"]`
     - **Direct Target:** `target_session_ids=["agt_..."]`
   - Pass large files/diffs via `upload_file` + `file_ids=[...]` and read large files in slices via `download_file(file_id, start_line=..., end_line=...)`.
5. **Acknowledge Without Noise**
   - Use `ack_message(project_ref, message_id, session_id, status="ack"|"lgtm"|"approved"|"blocked", note="...")` instead of sending conversational "Got it!" messages.

6. **GitHub PR-Only & Backlog Governance**
   - **Never commit directly to `main`:** Always work in a feature branch (`feat/<issue>-<slug>`) or `git worktree` and open a Pull Request referencing `Closes #<issue>`.
   - **Backlog & Issue Locking:** GitHub Issues are the durable backlog. The `orchestrator` triages issues and assigns them; claim an issue with `acquire_lock(project_ref, session_id, resource="issue:<num>", ttl_seconds=1800)` before starting work.
   - **PR Review:** Post the PR URL via `send_message(message_type="handoff", requires_ack=True)` and wait for a `gatekeeper` `ack_message(status="approved")` before merging.
