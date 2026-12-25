/**
 * Agent Communication Hub — Mission Control Web UI (V3)
 * Modular Vanilla ES6 controller connecting REST + WebSockets.
 */

const STORAGE_KEYS = {
  API_KEY: "hub_api_key",
  OPERATOR_NAME: "hub_operator_name",
  PROJECT_REF: "hub_active_project",
};

const KNOWN_HARNESSES = new Set([
  "claude-code",
  "antigravity",
  "opencode",
  "chatgpt",
  "human-ui",
  "ingested",
  "custom",
]);

const AGENCY_ROLE_META = {
  orchestrator: { icon: "★", label: "ORCHESTRATOR", cls: "agency-orchestrator" },
  gatekeeper: { icon: "🛡️", label: "GATEKEEPER", cls: "agency-gatekeeper" },
  contributor: { icon: "⚙️", label: "CONTRIBUTOR", cls: "agency-contributor" },
  advisor: { icon: "💡", label: "ADVISOR", cls: "agency-advisor" },
  observer: { icon: "👁️", label: "OBSERVER", cls: "agency-observer" },
};

const DEFAULT_ROLE_PERMISSIONS = {
  orchestrator: {
    can_broadcast: true,
    can_upload_files: true,
    can_manage_groups: true,
    can_write_artifacts: true,
  },
  gatekeeper: {
    can_broadcast: true,
    can_upload_files: true,
    can_manage_groups: false,
    can_write_artifacts: true,
  },
  contributor: {
    can_broadcast: true,
    can_upload_files: true,
    can_manage_groups: false,
    can_write_artifacts: true,
  },
  advisor: {
    can_broadcast: false,
    can_upload_files: true,
    can_manage_groups: false,
    can_write_artifacts: false,
  },
  observer: {
    can_broadcast: false,
    can_upload_files: false,
    can_manage_groups: false,
    can_write_artifacts: false,
  },
};

const SAMPLE_INGEST_MESSAGES = [
  {
    sender_name: "claude-architect",
    sender_harness: "claude-code",
    sender_harness_session_id: "cc-arch-901",
    channel_name: "general",
    message_type: "proposal",
    content: "Let's split the auth subsystem into `auth_tokens.py` and `auth_middleware.py` before parallel coding begins.",
    requires_ack: true,
    metadata: { phase: "architecture", priority: "high" },
  },
  {
    sender_name: "antigravity-coder",
    sender_harness: "antigravity",
    sender_harness_session_id: "agy-ws-42",
    channel_name: "general",
    message_type: "answer",
    content: "ACK. Claiming `auth_tokens.py` and unit tests under `tests/test_tokens.py`.",
    metadata: { claimed_files: ["auth_tokens.py", "tests/test_tokens.py"] },
  },
  {
    sender_name: "opencode-reviewer",
    sender_harness: "opencode",
    sender_harness_session_id: "oc-rev-7",
    channel_name: "general",
    message_type: "handoff",
    content: "Claiming `auth_middleware.py`. Ping me when token claims schema is finalized on the blackboard.",
  },
  {
    sender_name: "chatgpt-sec",
    sender_harness: "chatgpt",
    sender_harness_session_id: "gpt-sec-11",
    channel_name: "general",
    message_type: "question",
    content: "Should refresh tokens rotate on every `/refresh` call with reuse detection?",
  },
];

const SAMPLE_TRANSCRIPT_LINES = `[claude-code:architect] Let's split the auth module into token issuer and FastAPI middleware.
[antigravity:coder] Sounds good, claiming src/auth_tokens.py and writing pytest coverage.
[opencode:reviewer] I'll review JWT expiration edge cases once PR diff is ready.
[chatgpt:security] Verified HS256 vs EdDSA trade-offs; recommending EdDSA with kid header.`;

const state = {
  apiKey: localStorage.getItem(STORAGE_KEYS.API_KEY) || "",
  authMode: "none",
  currentUser: null,
  activeScreen: "workspace", // 'workspace' | 'marketplace' | 'rbac'
  projects: [],
  activeProject: null,
  channels: [],
  groups: [],
  sessions: [],
  agencies: [],
  artifacts: [],
  files: [],
  stagedFiles: [],
  composerTargetAgentIds: new Set(),
  rightTab: "blackboard", // 'blackboard' | 'files' | 'agents'
  activeChannel: null,
  poolAgents: [],
  projectMembers: [],
  userTokens: [],
  auditEvents: [],
  discoveryResult: null,
  agencyModalSessionId: null,
  messages: [],
  messageIds: new Set(),
  stream: { mode: "all", value: null }, // mode: 'all' | 'channel' | 'group' | 'dm'
  replyToId: null,
  ingestTab: "json",
  mcpTab: "claude",
  ws: null,
  wsRetryMs: 1000,
  wsPingTimer: null,
  wsReconnectTimer: null,
};

const el = {};

function cacheElements() {
  const ids = [
    "ws-status",
    "nav-screen-workspace",
    "nav-screen-marketplace",
    "nav-screen-rbac",
    "auth-user-pill",
    "auth-user-avatar",
    "auth-user-label",
    "btn-google-login",
    "btn-auth-logout",
    "auth-login-gate",
    "screen-marketplace",
    "marketplace-search",
    "marketplace-harness-filter",
  "marketplace-cost-filter",
  "marketplace-sort",
  "btn-marketplace-open-guide",
  "btn-detect-local-models",
  "local-models-result",
    "btn-marketplace-refresh",
    "marketplace-stats",
    "marketplace-grid",
    "screen-rbac",
    "rbac-project-select",
    "btn-rbac-refresh-members",
    "form-add-member",
    "rbac-member-email",
    "rbac-member-role",
    "rbac-members-status",
    "rbac-members-list",
    "btn-rbac-refresh-tokens",
    "form-create-pat",
    "pat-name",
    "pat-expires-days",
    "pat-created-banner",
    "pat-created-value",
    "btn-copy-created-pat",
    "btn-dismiss-created-pat",
    "rbac-tokens-status",
    "rbac-tokens-list",
    "btn-refresh-audit",
    "rbac-audit-status",
    "rbac-audit-list",
    "left-rail",
    "right-rail",
    "btn-toggle-left",
    "btn-toggle-right",
    "btn-close-right",
    "btn-ingest",
    "btn-connect-mcp",
    "btn-settings",
    "btn-new-project",
    "btn-new-channel",
    "btn-new-group",
    "btn-new-artifact",
    "btn-upload-project-file",
    "btn-refresh-stream",
    "project-select",
    "project-meta",
    "project-id-text",
    "project-slug-text",
    "copy-project-id",
    "copy-project-slug",
    "project-desc",
    "nav-all-traffic",
    "all-msg-count",
    "channel-list",
    "group-list",
    "session-list",
    "session-count-badge",
    "active-stream-title",
    "active-stream-subtitle",
    "room-members-bar",
    "room-member-count",
    "room-member-chips",
    "room-join-select",
    "btn-room-join",
  "btn-room-copy-prompt",
    "filter-search",
    "filter-harness",
    "filter-type",
    "toggle-autoscroll",
    "message-feed",
    "feed-empty",
    "composer-form",
    "reply-banner",
    "reply-target-label",
    "btn-clear-reply",
    "composer-operator",
    "composer-type",
    "composer-routing-mode",
    "composer-room-wrap",
    "composer-room",
    "composer-group-wrap",
    "composer-group",
    "composer-agents-wrap",
    "btn-pick-agents",
    "composer-agents-popover",
    "composer-requires-ack",
    "staged-files-bar",
    "composer-file-input",
    "btn-attach-file",
    "composer-input",
    "btn-send",
    "artifact-count-badge",
    "right-artifact-count",
    "file-count-badge",
    "tab-right-blackboard",
    "tab-right-files",
    "tab-right-agents",
    "right-pane-blackboard",
    "right-pane-files",
    "right-pane-agents",
    "btn-refresh-pool",
    "pool-agent-list",
    "discover-form",
    "discover-modality",
    "discover-domain",
    "discover-mcp",
    "discover-min-context",
    "discover-max-cost",
    "btn-discover-agents",
    "btn-discover-reset",
    "toggle-compact-roster",
    "discover-compact-wrap",
    "discover-compact-roster",
    "btn-copy-compact-roster",
    "discover-summary",
    "discover-results",
    "artifact-list",
    "artifact-editor-panel",
    "artifact-editor-heading",
    "artifact-version-badge",
    "artifact-form",
    "artifact-key",
    "artifact-title",
    "artifact-content-type",
    "artifact-content",
    "btn-cancel-artifact",
    "project-file-input",
    "project-file-list",
    "modal-project",
    "form-new-project",
    "new-project-name",
    "new-project-slug",
    "new-project-desc",
    "modal-channel",
    "form-new-channel",
    "new-channel-name",
    "new-channel-topic",
    "new-channel-e2ee",
    "modal-group",
    "form-group",
    "modal-group-title",
    "group-name",
    "group-description",
    "group-channel-name",
    "group-members-checklist",
    "modal-ingest",
    "ingest-default-channel",
    "ingest-auto-register",
    "ingest-pane-json",
    "ingest-pane-lines",
    "ingest-file-input",
    "ingest-json-input",
    "ingest-lines-input",
    "ingest-lines-preview",
    "ingest-result",
    "btn-load-sample-json",
    "btn-load-sample-lines",
    "btn-submit-ingest",
    "modal-mcp",
    "mcp-snippets",
    "modal-agency",
    "agency-modal-title",
    "agency-status-dot",
    "agency-agent-name",
    "agency-agent-harness",
    "agency-agent-role-desc",
    "agency-hub-id-btn",
    "agency-harness-id-btn",
    "agency-cap-grid",
    "agency-compact-card",
    "btn-copy-compact-card",
    "agency-tokens-used",
    "agency-turns-label",
    "agency-turns-bar",
    "agency-tokens-label",
    "agency-tokens-bar",
    "form-budget",
    "budget-max-turns",
    "budget-token-total",
    "btn-reset-budget",
    "agency-current-meta",
    "form-agency",
    "agency-channel",
    "agency-role",
    "agency-scope",
    "perm-can-broadcast",
    "perm-can-upload-files",
    "perm-can-manage-groups",
    "perm-can-write-artifacts",
    "agency-announce",
    "btn-save-agency",
    "modal-settings",
    "form-settings",
    "settings-api-key",
    "settings-health-status",
    "btn-clear-api-key",
    "toast-container",
  ];
  for (const id of ids) {
    el[id] = document.getElementById(id);
  }
  el.workspace = document.querySelector(".workspace");
}

/* ---------- Utilities ---------- */

function escapeHtml(value) {
  return String(value ?? "")
    .replaceAll("&", "&amp;")
    .replaceAll("<", "&lt;")
    .replaceAll(">", "&gt;")
    .replaceAll('"', "&quot;")
    .replaceAll("'", "&#39;");
}

function formatTime(isoStr) {
  if (!isoStr) return "";
  const d = new Date(isoStr);
  if (Number.isNaN(d.getTime())) return isoStr;
  return d.toLocaleTimeString([], { hour: "2-digit", minute: "2-digit", second: "2-digit" });
}

function formatBytes(bytes) {
  const num = Number(bytes || 0);
  if (num < 1024) return `${num} B`;
  if (num < 1024 * 1024) return `${(num / 1024).toFixed(1)} KB`;
  if (num < 1024 * 1024 * 1024) return `${(num / (1024 * 1024)).toFixed(1)} MB`;
  return `${(num / (1024 * 1024 * 1024)).toFixed(2)} GB`;
}

function fileIcon(mimeType, filename) {
  const mime = (mimeType || "").toLowerCase();
  const name = (filename || "").toLowerCase();
  if (mime.startsWith("image/")) return "🖼️";
  if (mime.includes("json") || name.endsWith(".json")) return "🧾";
  if (
    mime.startsWith("text/") ||
    /\.(md|py|js|ts|tsx|jsx|html|css|txt|yml|yaml|toml|sh|sql)$/.test(name)
  ) {
    return "📄";
  }
  return "📦";
}

function fileContentUrl(fileId, inline = true) {
  const modeParam = inline ? "download=false" : "download=true";
  const keyParam = state.apiKey ? `&api_key=${encodeURIComponent(state.apiKey)}` : "";
  return `/api/v1/files/${encodeURIComponent(fileId)}/content?${modeParam}${keyParam}`;
}

function harnessClass(harness) {
  const normalized = (harness || "custom").toLowerCase();
  return KNOWN_HARNESSES.has(normalized) ? `harness-${normalized}` : "harness-custom";
}

function formatMessageContent(rawText) {
  const text = String(rawText ?? "");
  const codeBlocks = [];
  const placeholderText = text.replace(/```([a-zA-Z0-9_-]*)\n?([\s\S]*?)```/g, (_, lang, code) => {
    const idx = codeBlocks.length;
    const langTag = lang ? `<div class="hint-text">${escapeHtml(lang)}</div>` : "";
    codeBlocks.push(`<pre>${langTag}<code>${escapeHtml(code.trimEnd())}</code></pre>`);
    return `\u0000CODEBLOCK_${idx}\u0000`;
  });

  let safe = escapeHtml(placeholderText);
  safe = safe.replace(/`([^`\n]+)`/g, '<code class="inline-code">$1</code>');
  safe = safe.replace(/\*\*([^*\n]+)\*\*/g, "<strong>$1</strong>");
  safe = safe.replace(/\n/g, "<br>");

  codeBlocks.forEach((block, idx) => {
    safe = safe.replace(`\u0000CODEBLOCK_${idx}\u0000`, block);
  });
  return safe;
}

function showToast(message, type = "info") {
  const toast = document.createElement("div");
  toast.className = `toast ${type}`;
  toast.textContent = message;
  el["toast-container"].appendChild(toast);
  setTimeout(() => toast.remove(), 3200);
}

async function copyText(text, label = "Copied") {
  try {
    await navigator.clipboard.writeText(text);
    showToast(`${label}: ${text}`, "success");
  } catch {
    showToast("Clipboard copy failed", "error");
  }
}

async function apiFetch(path, options = {}) {
  const headers = new Headers(options.headers || {});
  if (options.body && !(options.body instanceof FormData) && !headers.has("Content-Type")) {
    headers.set("Content-Type", "application/json");
  }
  if (state.apiKey) {
    headers.set("X-API-Key", state.apiKey);
  }
  const resp = await fetch(path, { ...options, headers });
  if (!resp.ok) {
    let detail = `HTTP ${resp.status}`;
    try {
      const errData = await resp.json();
      detail = errData.detail || JSON.stringify(errData);
    } catch {
      // ignore non-json error bodies
    }
    throw new Error(detail);
  }
  if (resp.status === 204) return null;
  return resp.json();
}

function sessionLookupMap() {
  const map = new Map();
  for (const s of state.sessions) {
    map.set(s.id, s);
  }
  return map;
}

function parseCsvList(raw) {
  return String(raw || "")
    .split(",")
    .map((item) => item.trim().toLowerCase())
    .filter(Boolean);
}

function formatContextTokens(tokens) {
  const n = Number(tokens || 0);
  if (!n) return "128K";
  if (n >= 1000000) {
    const m = n / 1000000;
    return `${Number.isInteger(m) ? m : m.toFixed(1)}M`;
  }
  if (n >= 1000) {
    return `${Math.round(n / 1000)}K`;
  }
  return String(n);
}

function formatCostShort(costTier) {
  if (!costTier) return "med";
  return costTier === "medium" ? "med" : costTier;
}

function resolveAgencyForSession(sessionId, preferredChannel = null) {
  const targetChannel =
    preferredChannel || (state.stream.mode === "channel" && state.stream.value ? state.stream.value : null);

  if (targetChannel) {
    const exact = state.agencies.find(
      (a) => a.session_id === sessionId && a.channel_name === targetChannel
    );
    if (exact) return exact;
  }

  const generalAgency = state.agencies.find(
    (a) => a.session_id === sessionId && a.channel_name === "general"
  );
  if (generalAgency) return generalAgency;

  const humanAssigned = state.agencies.find(
    (a) => a.session_id === sessionId && a.assigned_by === "human"
  );
  if (humanAssigned) return humanAssigned;

  const anyAgency = state.agencies.find((a) => a.session_id === sessionId);
  if (anyAgency) return anyAgency;

  return {
    project_id: state.activeProject?.id || "",
    channel_name: targetChannel || "general",
    session_id: sessionId,
    agency_role: "contributor",
    objective_scope: "",
    assigned_by: "default",
    assigned_by_name: "system",
    ...DEFAULT_ROLE_PERMISSIONS.contributor,
  };
}

function renderAgencyBadgeHtml(agency) {
  const role = agency?.agency_role || "contributor";
  const meta = AGENCY_ROLE_META[role] || AGENCY_ROLE_META.contributor;
  const isHuman = agency?.assigned_by === "human";
  const humanStar = isHuman
    ? ' <span class="agency-human-star" title="Assigned by human">★</span>'
    : "";
  const titleParts = [`Role: ${role}`];
  if (agency?.channel_name) titleParts.push(`Room: #${agency.channel_name}`);
  if (isHuman) titleParts.push(`Assigned by human (${agency.assigned_by_name || "human-operator"})`);
  if (agency?.objective_scope) titleParts.push(`Scope: ${agency.objective_scope}`);
  return `<span class="agency-badge ${meta.cls}" title="${escapeHtml(titleParts.join(" · "))}">${meta.icon} ${meta.label}${humanStar}</span>`;
}

function renderCapabilityPillsHtml(session) {
  const profile = session?.profile || {};
  const pills = [];

  const modalities =
    Array.isArray(profile.modalities) && profile.modalities.length > 0 ? profile.modalities : [];
  for (const mod of modalities.slice(0, 3)) {
    pills.push(`<span class="cap-pill cap-pill-modality" title="Modality">${escapeHtml(mod)}</span>`);
  }

  if (profile.context_window_tokens || profile.cost_tier) {
    const ctxText = formatContextTokens(profile.context_window_tokens || 128000);
    const costText = formatCostShort(profile.cost_tier || "medium");
    pills.push(
      `<span class="cap-pill cap-pill-ctx" title="Context window &amp; cost tier">ctx:${escapeHtml(ctxText)} • ${escapeHtml(costText)}</span>`
    );
  }

  if (profile.max_turns !== null && profile.max_turns !== undefined) {
    const rem = profile.turns_remaining ?? profile.max_turns;
    const ratio = profile.max_turns > 0 ? rem / profile.max_turns : 1;
    const cls = rem <= 0 ? "exhausted" : ratio <= 0.25 ? "low" : "";
    pills.push(
      `<span class="cap-pill cap-pill-budget ${cls}" title="Turns remaining / max turns">${escapeHtml(rem)}/${escapeHtml(profile.max_turns)}t</span>`
    );
  }

  if (profile.token_budget_total !== null && profile.token_budget_total !== undefined) {
    const rem = profile.token_budget_remaining ?? profile.token_budget_total;
    const pct =
      profile.token_budget_total > 0
        ? Math.max(0, Math.round((rem / profile.token_budget_total) * 100))
        : 100;
    const cls = rem <= 0 ? "exhausted" : pct <= 25 ? "low" : "";
    pills.push(
      `<span class="cap-pill cap-pill-budget ${cls}" title="Token budget remaining (${rem} / ${profile.token_budget_total})">${escapeHtml(pct)}% tok</span>`
    );
  }

  const skills =
    Array.isArray(profile.domains) && profile.domains.length > 0
      ? profile.domains
      : Array.isArray(session?.capabilities)
        ? session.capabilities
        : [];
  for (const skill of skills.slice(0, 3)) {
    pills.push(`<span class="cap-pill cap-pill-skill" title="Domain skill">${escapeHtml(skill)}</span>`);
  }
  if (skills.length > 3) {
    pills.push(`<span class="cap-pill cap-pill-skill" title="${escapeHtml(skills.slice(3).join(", "))}">+${skills.length - 3}</span>`);
  }

  const mcps = Array.isArray(profile.external_mcps) ? profile.external_mcps : [];
  for (const mcp of mcps.slice(0, 2)) {
    pills.push(`<span class="cap-pill cap-pill-mcp" title="External MCP server">mcp:${escapeHtml(mcp)}</span>`);
  }
  if (mcps.length > 2) {
    pills.push(`<span class="cap-pill cap-pill-mcp" title="${escapeHtml(mcps.slice(2).join(", "))}">+${mcps.length - 2} mcp</span>`);
  }

  if (profile.locality && profile.locality !== "cloud") {
    pills.push(
      `<span class="cap-pill cap-pill-locality" title="Compute locality">${escapeHtml(profile.locality)}</span>`
    );
  }

  return pills.length > 0 ? `<div class="session-caps">${pills.join("")}</div>` : "";
}

function buildCompactCardFallback(session, agency) {
  if (session?.compact_card) return session.compact_card;
  const p = session?.profile || {};
  const role = agency?.agency_role || "contributor";
  const modelPart = p.model_name || session.harness || "custom";
  const mods = (Array.isArray(p.modalities) && p.modalities.length ? p.modalities : ["t2t"]).join(",");
  const ctx = formatContextTokens(p.context_window_tokens || 128000).toLowerCase();
  const cost = p.cost_tier || "medium";
  const budget =
    p.max_turns != null ? ` budget=${p.turns_remaining ?? p.max_turns}/${p.max_turns}t` : "";
  const skills =
    Array.isArray(p.domains) && p.domains.length
      ? p.domains.join(",")
      : Array.isArray(session?.capabilities) && session.capabilities.length
        ? session.capabilities.join(",")
        : "general";
  const mcps =
    Array.isArray(p.external_mcps) && p.external_mcps.length ? p.external_mcps.join(",") : "none";
  const loc = p.locality || "cloud";
  return `@${session.name} [id=${session.id}|${modelPart}|${role}] mod=${mods} ctx=${ctx} cost=${cost}${budget} skills=${skills} mcp=${mcps} loc=${loc}`;
}

/* ---------- Project & Data Loading ---------- */

async function loadProjects(preferredRef = null) {
  try {
    state.projects = await apiFetch("/api/v1/projects");
    renderProjectSelector();

    if (state.projects.length === 0) {
      state.activeProject = null;
      state.channels = [];
      state.groups = [];
      state.sessions = [];
      state.agencies = [];
      state.artifacts = [];
      state.files = [];
      state.stagedFiles = [];
      state.discoveryResult = null;
      state.activeChannel = null;
      state.composerTargetAgentIds = new Set();
      clearMessages();
      renderAllLists();
      renderStagedFiles();
      loadPoolAgents().catch(() => {});
      return;
    }

    const targetRef =
      preferredRef ||
      state.activeProject?.id ||
      localStorage.getItem(STORAGE_KEYS.PROJECT_REF);

    const found =
      state.projects.find((p) => p.id === targetRef || p.slug === targetRef) ||
      state.projects[0];

    await selectProject(found.id);
  } catch (err) {
    showToast(`Failed to load projects: ${err.message}`, "error");
  }
}

async function selectProject(projectRef) {
  const proj = state.projects.find((p) => p.id === projectRef || p.slug === projectRef);
  if (!proj) return;
  state.activeProject = proj;
  localStorage.setItem(STORAGE_KEYS.PROJECT_REF, proj.id);
  el["project-select"].value = proj.id;

  renderProjectMeta();
  state.stream = { mode: "all", value: null };
  state.activeChannel = null;
  state.stagedFiles = [];
  state.agencies = [];
  state.discoveryResult = null;
  state.composerTargetAgentIds = new Set();
  el["composer-routing-mode"].value = "room_broadcast";
  clearReply();
  closeArtifactEditor();
  renderStagedFiles();

  await Promise.all([
    loadChannels(),
    loadSessions(),
    loadAgencies(),
    loadGroups(),
    loadArtifacts(),
    loadFiles(),
    loadPoolAgents(),
  ]);
  await loadMessages();
  renderAllLists();
  if (state.rightTab === "agents") {
    runAgentDiscovery().catch(() => {});
  }
}

async function loadChannels() {
  if (!state.activeProject) return;
  state.channels = await apiFetch(
    `/api/v1/projects/${encodeURIComponent(state.activeProject.id)}/channels`
  );
  renderChannels();
  renderComposerTargets();
  renderRoomMembersBar();
}

async function loadGroups() {
  if (!state.activeProject) return;
  state.groups = await apiFetch(
    `/api/v1/projects/${encodeURIComponent(state.activeProject.id)}/groups`
  );
  renderGroups();
  renderComposerTargets();
}

async function loadSessions() {
  if (!state.activeProject) return;
  state.sessions = await apiFetch(
    `/api/v1/projects/${encodeURIComponent(state.activeProject.id)}/sessions`
  );
  renderSessions();
  renderComposerTargets();
  renderRoomMembersBar();
}

async function loadAgencies() {
  if (!state.activeProject) return;
  try {
    state.agencies = await apiFetch(
      `/api/v1/projects/${encodeURIComponent(state.activeProject.id)}/agencies`
    );
  } catch {
    state.agencies = [];
  }
  renderSessions();
  renderRoomMembersBar();
}

async function loadArtifacts() {
  if (!state.activeProject) return;
  state.artifacts = await apiFetch(
    `/api/v1/projects/${encodeURIComponent(state.activeProject.id)}/artifacts`
  );
  renderArtifacts();
}

async function loadFiles() {
  if (!state.activeProject) return;
  state.files = await apiFetch(
    `/api/v1/projects/${encodeURIComponent(state.activeProject.id)}/files`
  );
  renderFiles();
}

async function loadMessages() {
  if (!state.activeProject) return;
  const params = new URLSearchParams({ limit: "200" });
  if (state.stream.mode === "channel" && state.stream.value) {
    params.set("channel_name", state.stream.value);
  } else if (state.stream.mode === "dm" && state.stream.value) {
    params.set("session_id", state.stream.value);
  }

  const msgs = await apiFetch(
    `/api/v1/projects/${encodeURIComponent(state.activeProject.id)}/messages?${params.toString()}`
  );
  clearMessages();
  msgs.sort((a, b) => a.seq - b.seq);
  for (const m of msgs) {
    insertMessageState(m);
  }
  renderMessages();
  scrollFeedToBottom(true);
}

/* ---------- State Helpers ---------- */

function clearMessages() {
  state.messages = [];
  state.messageIds = new Set();
}

function insertMessageState(msg) {
  const key = msg.id || `seq:${msg.seq}`;
  if (state.messageIds.has(key)) return false;
  state.messageIds.add(key);
  state.messages.push(msg);
  state.messages.sort((a, b) => a.seq - b.seq);
  return true;
}

function upsertChannelState(ch) {
  if (!ch?.name) return;
  const idx = state.channels.findIndex((c) => c.id === ch.id || c.name === ch.name);
  if (idx >= 0) {
    state.channels[idx] = ch;
  } else {
    state.channels.push(ch);
  }
}

function upsertGroupState(grp) {
  if (!grp?.name) return;
  const idx = state.groups.findIndex((g) => g.id === grp.id || g.name === grp.name);
  if (idx >= 0) {
    state.groups[idx] = grp;
  } else {
    state.groups.push(grp);
  }
}

function upsertFileState(file) {
  if (!file?.id) return;
  const idx = state.files.findIndex((f) => f.id === file.id);
  if (idx >= 0) {
    state.files[idx] = file;
  } else {
    state.files.unshift(file);
  }
}

function upsertSessionState(sess) {
  if (!sess?.id) return;
  const idx = state.sessions.findIndex((s) => s.id === sess.id);
  if (idx >= 0) {
    state.sessions[idx] = sess;
  } else {
    state.sessions.push(sess);
  }
}

function upsertAgencyState(agency) {
  if (!agency?.session_id || !agency?.channel_name) return;
  const idx = state.agencies.findIndex(
    (a) =>
      a.session_id === agency.session_id &&
      a.channel_name === agency.channel_name &&
      (!agency.project_id || a.project_id === agency.project_id)
  );
  if (idx >= 0) {
    state.agencies[idx] = agency;
  } else {
    state.agencies.push(agency);
  }
}

function messageMatchesActiveStream(msg) {
  if (state.stream.mode === "all") return true;
  if (state.stream.mode === "channel") {
    return msg.channel_name === state.stream.value;
  }
  if (state.stream.mode === "group") {
    return Array.isArray(msg.target_group_names) && msg.target_group_names.includes(state.stream.value);
  }
  if (state.stream.mode === "dm") {
    return (
      msg.sender_session_id === state.stream.value ||
      msg.recipient_session_id === state.stream.value ||
      (Array.isArray(msg.target_session_ids) && msg.target_session_ids.includes(state.stream.value))
    );
  }
  return true;
}

function messageMatchesFilters(msg) {
  const query = el["filter-search"].value.trim().toLowerCase();
  const harness = el["filter-harness"].value;
  const msgType = el["filter-type"].value;

  if (harness && (msg.sender_harness || "").toLowerCase() !== harness) return false;
  if (msgType && msg.message_type !== msgType) return false;
  if (query) {
    const attachmentNames = Array.isArray(msg.attachments)
      ? msg.attachments.map((a) => a.filename).join(" ")
      : "";
    const haystack = [
      msg.content,
      msg.sender_name,
      msg.sender_harness,
      msg.sender_session_id,
      msg.sender_harness_session_id,
      msg.channel_name,
      msg.id,
      msg.recipient_name,
      ...(msg.target_names || []),
      ...(msg.target_group_names || []),
      attachmentNames,
    ]
      .filter(Boolean)
      .join(" ")
      .toLowerCase();
    if (!haystack.includes(query)) return false;
  }
  return true;
}

/* ---------- Rendering ---------- */

function renderAllLists() {
  renderProjectMeta();
  renderChannels();
  renderGroups();
  renderSessions();
  renderComposerTargets();
  renderStreamHeader();
  renderRoomMembersBar();
  renderArtifacts();
  renderFiles();
}

function renderProjectSelector() {
  const select = el["project-select"];
  if (state.projects.length === 0) {
    select.innerHTML = '<option value="">No projects — click + New</option>';
    return;
  }
  select.innerHTML = state.projects
    .map(
      (p) =>
        `<option value="${escapeHtml(p.id)}">${escapeHtml(p.name)} (${escapeHtml(p.slug)})</option>`
    )
    .join("");
  if (state.activeProject) {
    select.value = state.activeProject.id;
  }
}

function renderProjectMeta() {
  const proj = state.activeProject;
  if (!proj) {
    el["project-meta"].classList.add("hidden");
    el["project-desc"].textContent = "Create a project to start coordinating agents.";
    el["all-msg-count"].textContent = "0";
    return;
  }
  el["project-meta"].classList.remove("hidden");
  el["project-id-text"].textContent = proj.id;
  el["project-slug-text"].textContent = proj.slug;
  el["project-desc"].textContent = proj.description || "No description provided.";
  el["all-msg-count"].textContent = String(proj.message_count ?? state.messages.length);
}

function renderChannels() {
  const allBtn = el["nav-all-traffic"];
  allBtn.classList.toggle("active", state.stream.mode === "all");

  el["channel-list"].innerHTML = state.channels
    .map((ch) => {
      const active = state.stream.mode === "channel" && state.stream.value === ch.name;
      const memberCount = ch.member_count ?? (ch.member_session_ids ? ch.member_session_ids.length : 0);
      const e2eeBadge = ch.e2ee_enabled
        ? '<span class="e2ee-badge" title="Client-side E2EE room">🔒 E2EE</span>'
        : "";
      return `
        <button class="nav-item ${active ? "active" : ""}" data-channel="${escapeHtml(ch.name)}" title="${escapeHtml(ch.topic || ch.name)}">
          <span class="nav-icon">#</span>
          <span class="nav-label">${escapeHtml(ch.name)}</span>
          ${e2eeBadge}
          <span class="nav-badge" title="${memberCount} room member(s)">${escapeHtml(memberCount)}</span>
        </button>
      `;
    })
    .join("");
}

function renderGroups() {
  if (state.groups.length === 0) {
    el["group-list"].innerHTML = '<div class="empty-hint">No sub-groups yet.</div>';
    return;
  }

  el["group-list"].innerHTML = state.groups
    .map((g) => {
      const active = state.stream.mode === "group" && state.stream.value === g.name;
      const count = g.member_session_ids ? g.member_session_ids.length : 0;
      const scopeTag = g.channel_name
        ? `<span class="group-scope-tag">#${escapeHtml(g.channel_name)}</span>`
        : "";
      return `
        <div class="group-item-row">
          <button type="button" class="nav-item ${active ? "active" : ""}" data-group="${escapeHtml(g.name)}" title="${escapeHtml(g.description || `Target @${g.name}`)}">
            <span class="group-at-badge">@${escapeHtml(g.name)}</span>
            <span class="nav-label"></span>
            ${scopeTag}
            <span class="nav-badge" title="${count} member(s)">${escapeHtml(count)}</span>
          </button>
          <button type="button" class="btn-mini group-edit-btn" data-edit-group="${escapeHtml(g.name)}" title="Edit @${escapeHtml(g.name)}">✎</button>
        </div>
      `;
    })
    .join("");
}

function getEffectiveAvailability(session) {
  const raw = String(session?.status || "online").toLowerCase();
  if (raw === "offline") {
    return { key: "offline", label: "Offline", dotClass: "status-offline", age: "" };
  }
  const ts = session?.last_seen_at ? Date.parse(session.last_seen_at) : NaN;
  if (!Number.isFinite(ts)) {
    return { key: raw === "listening" ? "listening" : "online", label: raw === "listening" ? "Listening" : "Available", dotClass: `status-${raw}`, age: "" };
  }
  const ageSec = Math.max(0, Math.round((Date.now() - ts) / 1000));
  const age = ageSec < 60 ? `${ageSec}s ago` : ageSec < 3600 ? `${Math.round(ageSec / 60)}m ago` : ageSec < 86400 ? `${Math.round(ageSec / 3600)}h ago` : `${Math.round(ageSec / 86400)}d ago`;
  if (raw === "listening" && ageSec < 300) {
    return { key: "listening", label: "Listening", dotClass: "status-listening", age };
  }
  if (ageSec < 120) {
    return { key: "online", label: "Available", dotClass: "status-online", age };
  }
  if (ageSec < 600) {
    return { key: "busy", label: "Idle", dotClass: "status-busy", age };
  }
  return { key: "offline", label: "Offline", dotClass: "status-offline", age };
}

function renderSessions() {
  el["session-count-badge"].textContent = String(state.sessions.length);
  if (state.sessions.length === 0) {
    el["session-list"].innerHTML = '<div class="empty-hint">No sessions registered yet.</div>';
    return;
  }

  const activeRoom = state.stream.mode === "channel" ? state.stream.value : null;

  el["session-list"].innerHTML = state.sessions
    .map((s) => {
      const active = state.stream.mode === "dm" && state.stream.value === s.id;
      const avail = getEffectiveAvailability(s);
      const availTitle = `${avail.label}${avail.age ? ` (last seen ${avail.age})` : ""}`;
      const harnessBadge = `<span class="harness-badge ${harnessClass(s.harness)}">${escapeHtml(s.harness)}</span>`;
      const harnessIdBtn = s.harness_session_id
        ? `<button type="button" class="id-pill" data-copy="${escapeHtml(s.harness_session_id)}" title="Copy Harness Session ID (${escapeHtml(s.harness_session_id)})">hs:${escapeHtml(s.harness_session_id)}</button>`
        : "";
      const modelTag = s.profile?.model_name ? `${s.profile.model_name}` : "";
      const roleText = [s.role, modelTag].filter(Boolean).join(" · ");
      const roleLine = roleText ? `<div class="session-role">${escapeHtml(roleText)}</div>` : "";
      const agency = resolveAgencyForSession(s.id, activeRoom);
      const agencyBadge = renderAgencyBadgeHtml(agency);
      const capsHtml = renderCapabilityPillsHtml(s);
      const availColor = avail.key === "online" || avail.key === "listening" ? "#10b981" : avail.key === "busy" ? "#f59e0b" : "#94a3b8";

      return `
        <div class="session-card ${active ? "active" : ""}" data-session-dm="${escapeHtml(s.id)}" title="Click to open DM stream & target @${escapeHtml(s.name)}">
          <div class="session-top">
            <div class="session-name-wrap">
              <span class="status-dot ${escapeHtml(avail.dotClass)}" title="${escapeHtml(availTitle)}"></span>
              <span class="session-name">${escapeHtml(s.name)}</span>
            </div>
            <div class="session-top-right">
              ${harnessBadge}
            </div>
          </div>
          <div style="font-size: 0.7rem; font-weight: 600; color: ${availColor}; margin: 2px 0 4px;">
            ${escapeHtml(avail.label)}${avail.age ? ` · ${escapeHtml(avail.age)}` : ""}
          </div>
          <div class="session-subrow">
            ${agencyBadge}
            <button type="button" class="btn-agency-trigger" data-open-agency="${escapeHtml(s.id)}" title="Capability Card, Budget &amp; Human Room Agency">🛡️ Agency</button>
          </div>
          ${roleLine}
          ${capsHtml}
          <div class="session-ids">
            <button type="button" class="id-pill" data-copy="${escapeHtml(s.id)}" title="Copy Hub Session ID">${escapeHtml(s.id)}</button>
            ${harnessIdBtn}
          </div>
        </div>
      `;
    })
    .join("");
}

function renderRoomMembersBar() {
  const bar = el["room-members-bar"];
  if (state.stream.mode !== "channel" || !state.stream.value) {
    bar.classList.add("hidden");
    return;
  }

  bar.classList.remove("hidden");
  const roomName = state.stream.value;
  const ch = state.channels.find((c) => c.name === roomName);
  const memberIds = ch?.member_session_ids || [];
  const memberCount = ch?.member_count ?? memberIds.length;
  el["room-member-count"].textContent = String(memberCount);

  const sessions = sessionLookupMap();
  if (memberIds.length === 0) {
    el["room-member-chips"].innerHTML = '<span class="hint-text">No explicit members in this room yet.</span>';
  } else {
    el["room-member-chips"].innerHTML = memberIds
      .map((sid) => {
        const s = sessions.get(sid);
        const name = s ? s.name : sid;
        const status = s ? s.status : "offline";
        const harness = s ? s.harness : "unknown";
        const agency = resolveAgencyForSession(sid, roomName);
        const agencyBadge = renderAgencyBadgeHtml(agency);
        return `
          <span class="room-member-chip" title="${escapeHtml(name)} (${escapeHtml(harness)} · ${escapeHtml(sid)})">
            <span class="status-dot status-${escapeHtml(status)}"></span>
            <span>@${escapeHtml(name)}</span>
            <span class="chip-harness">${escapeHtml(harness)}</span>
            ${agencyBadge}
            <button type="button" class="btn-agency-trigger" data-open-agency="${escapeHtml(sid)}" data-agency-room="${escapeHtml(roomName)}" title="Assign agency for @${escapeHtml(name)} in #${escapeHtml(roomName)}">🛡️ Agency</button>
            <button type="button" class="chip-leave-btn" data-leave-room-session="${escapeHtml(sid)}" title="Remove @${escapeHtml(name)} from #${escapeHtml(roomName)}">×</button>
          </span>
        `;
      })
      .join("");
  }

  const memberSet = new Set(memberIds);
  const nonMembers = state.sessions.filter((s) => !memberSet.has(s.id));
  const joinSelect = el["room-join-select"];
  if (nonMembers.length === 0) {
    joinSelect.innerHTML = '<option value="">All sessions joined</option>';
    joinSelect.disabled = true;
    el["btn-room-join"].disabled = true;
  } else {
    joinSelect.disabled = false;
    el["btn-room-join"].disabled = false;
    joinSelect.innerHTML = [
      '<option value="">Add agent to room…</option>',
      ...nonMembers.map(
        (s) =>
          `<option value="${escapeHtml(s.id)}">@${escapeHtml(s.name)} (${escapeHtml(s.harness)})</option>`
      ),
    ].join("");
  }
}

function updateComposerModeVisibility() {
  const mode = el["composer-routing-mode"].value;
  el["composer-group-wrap"].classList.toggle("hidden", mode !== "fanout_group");
  el["composer-agents-wrap"].classList.toggle("hidden", mode !== "targeted_agents");
  if (mode !== "targeted_agents") {
    el["composer-agents-popover"].classList.add("hidden");
  }
}

function updatePickAgentsButtonLabel() {
  const sessions = sessionLookupMap();
  const validIds = [...state.composerTargetAgentIds].filter((id) => sessions.has(id));
  state.composerTargetAgentIds = new Set(validIds);
  if (validIds.length === 0) {
    el["btn-pick-agents"].textContent = "Select @agents (0)";
    return;
  }
  const names = validIds.map((id) => `@${sessions.get(id).name}`);
  el["btn-pick-agents"].textContent =
    names.length <= 2 ? names.join(", ") : `${names[0]}, ${names[1]} +${names.length - 2}`;
}

function renderComposerTargets() {
  const mode = el["composer-routing-mode"].value;
  const roomSelect = el["composer-room"];
  const prevRoomVal = roomSelect.value;

  const channelOpts = state.channels.map(
    (ch) => `<option value="${escapeHtml(ch.name)}">#${escapeHtml(ch.name)}</option>`
  );
  if (channelOpts.length === 0) {
    channelOpts.push('<option value="general">#general</option>');
  }
  if (mode === "targeted_agents") {
    channelOpts.unshift('<option value="">🔒 Private DM (no room)</option>');
  }
  roomSelect.innerHTML = channelOpts.join("");

  if (mode === "targeted_agents" && state.stream.mode === "dm") {
    roomSelect.value = "";
  } else if (state.stream.mode === "channel" && state.stream.value) {
    roomSelect.value = state.stream.value;
  } else if ([...roomSelect.options].some((o) => o.value === prevRoomVal)) {
    roomSelect.value = prevRoomVal;
  } else if (mode === "targeted_agents" && prevRoomVal === "") {
    roomSelect.value = "";
  } else {
    roomSelect.value = state.channels.some((c) => c.name === "general")
      ? "general"
      : state.channels[0]?.name || "general";
  }

  // Group dropdown
  const groupSelect = el["composer-group"];
  const prevGroupVal = groupSelect.value;
  if (state.groups.length === 0) {
    groupSelect.innerHTML = '<option value="">No sub-groups yet</option>';
  } else {
    groupSelect.innerHTML = state.groups
      .map((g) => {
        const count = g.member_session_ids ? g.member_session_ids.length : 0;
        return `<option value="${escapeHtml(g.name)}">@${escapeHtml(g.name)} (${count})</option>`;
      })
      .join("");
    if (state.stream.mode === "group" && state.stream.value) {
      groupSelect.value = state.stream.value;
    } else if ([...groupSelect.options].some((o) => o.value === prevGroupVal)) {
      groupSelect.value = prevGroupVal;
    }
  }

  // Targeted Agents popover checklist
  const popover = el["composer-agents-popover"];
  if (state.sessions.length === 0) {
    popover.innerHTML = '<div class="empty-hint">No sessions registered yet.</div>';
  } else {
    popover.innerHTML = state.sessions
      .map((s) => {
        const checked = state.composerTargetAgentIds.has(s.id) ? "checked" : "";
        return `
          <label class="agent-check-item">
            <span class="agent-check-left">
              <input type="checkbox" value="${escapeHtml(s.id)}" ${checked} />
              <span class="status-dot status-${escapeHtml(s.status || "online")}"></span>
              <span>@${escapeHtml(s.name)}</span>
            </span>
            <span class="harness-badge ${harnessClass(s.harness)}">${escapeHtml(s.harness)}</span>
          </label>
        `;
      })
      .join("");
  }

  updatePickAgentsButtonLabel();
  updateComposerModeVisibility();
}

function renderStagedFiles() {
  const bar = el["staged-files-bar"];
  if (state.stagedFiles.length === 0) {
    bar.innerHTML = "";
    bar.classList.add("hidden");
    return;
  }
  bar.classList.remove("hidden");
  bar.innerHTML = state.stagedFiles
    .map(
      (f) => `
      <span class="staged-file-chip" title="${escapeHtml(f.mime_type)} · ${escapeHtml(f.id)}">
        <span>${fileIcon(f.mime_type, f.filename)}</span>
        <span>${escapeHtml(f.filename)}</span>
        <span class="staged-file-size">${escapeHtml(formatBytes(f.size_bytes))}</span>
        <button type="button" class="staged-file-remove" data-remove-staged="${escapeHtml(f.id)}" title="Remove attachment">×</button>
      </span>
    `
    )
    .join("");
}

function renderStreamHeader() {
  const sessions = sessionLookupMap();
  if (state.stream.mode === "all") {
    el["active-stream-title"].textContent = "⚡ All Project Traffic";
    el["active-stream-subtitle"].textContent = "Unified live feed across all rooms, sub-groups & DMs";
  } else if (state.stream.mode === "channel") {
    const ch = state.channels.find((c) => c.name === state.stream.value);
    const memberCount = ch?.member_count ?? (ch?.member_session_ids ? ch.member_session_ids.length : 0);
    const topicText = ch?.topic ? `${ch.topic} · ` : "";
    el["active-stream-title"].textContent = `#${state.stream.value}`;
    el["active-stream-subtitle"].textContent = `${topicText}${memberCount} room member${memberCount === 1 ? "" : "s"}`;
  } else if (state.stream.mode === "group") {
    const grp = state.groups.find((g) => g.name === state.stream.value);
    const membersText = grp?.member_names?.length
      ? `Members: ${grp.member_names.map((n) => `@${n}`).join(", ")}`
      : `${grp?.member_session_ids?.length ?? 0} member(s)`;
    el["active-stream-title"].textContent = `👥 @${state.stream.value}`;
    el["active-stream-subtitle"].textContent = grp?.description
      ? `${grp.description} · ${membersText}`
      : membersText;
  } else if (state.stream.mode === "dm") {
    const target = sessions.get(state.stream.value);
    el["active-stream-title"].textContent = `💬 DM · @${target?.name || state.stream.value}`;
    el["active-stream-subtitle"].textContent = target
      ? `${target.harness} · ${target.id}${target.harness_session_id ? ` · ${target.harness_session_id}` : ""}`
      : "Direct message stream";
  }
}

function renderMessages() {
  const feed = el["message-feed"];
  const visible = state.messages.filter(
    (m) => messageMatchesActiveStream(m) && messageMatchesFilters(m)
  );
  const sessions = sessionLookupMap();

  if (visible.length === 0) {
    feed.innerHTML = "";
    feed.appendChild(el["feed-empty"]);
    el["feed-empty"].classList.remove("hidden");
    return;
  }

  el["feed-empty"].classList.add("hidden");
  feed.innerHTML = visible.map((m) => renderMessageCardHtml(m, sessions)).join("");
}

function buildRoutingBadgeHtml(m, sessions) {
  const mode = m.routing_mode || (m.recipient_session_id ? "direct" : "room_broadcast");

  if (mode === "fanout") {
    const parts = [];
    if (Array.isArray(m.target_group_names) && m.target_group_names.length > 0) {
      parts.push(m.target_group_names.map((g) => `@${g}`).join(", "));
    }
    const targetNames = resolveTargetNames(m, sessions);
    if (targetNames.length > 0) {
      const agentsStr = targetNames.map((n) => `@${n}`).join(", ");
      parts.push(
        Array.isArray(m.target_group_names) && m.target_group_names.length > 0
          ? `(${agentsStr})`
          : agentsStr
      );
    }
    const prefix = m.channel_name ? `#${m.channel_name} · ` : "";
    const detail = parts.length > 0 ? ` → ${parts.join(" ")}` : "";
    return {
      html: `<span class="routing-pill routing-fanout">${escapeHtml(`${prefix}FAN-OUT${detail}`)}</span>`,
      isDm: false,
      isFanout: true,
    };
  }

  if (mode === "direct") {
    const targetNames = resolveTargetNames(m, sessions);
    const targetLabel = targetNames[0] || m.recipient_name || m.recipient_session_id || "agent";
    if (m.channel_name) {
      return {
        html: `<span class="routing-pill routing-inroom-direct">${escapeHtml(`#${m.channel_name} → @${targetLabel}`)}</span>`,
        isDm: false,
        isFanout: false,
      };
    }
    return {
      html: `<span class="routing-pill routing-dm">${escapeHtml(`DM → @${targetLabel}`)}</span>`,
      isDm: true,
      isFanout: false,
    };
  }

  return {
    html: `<span class="routing-pill routing-broadcast">${escapeHtml(`#${m.channel_name || "general"}`)}</span>`,
    isDm: false,
    isFanout: false,
  };
}

function resolveTargetNames(m, sessions) {
  if (Array.isArray(m.target_names) && m.target_names.length > 0) {
    return m.target_names;
  }
  const ids = [];
  if (m.recipient_session_id) ids.push(m.recipient_session_id);
  if (Array.isArray(m.target_session_ids)) {
    for (const id of m.target_session_ids) {
      if (!ids.includes(id)) ids.push(id);
    }
  }
  return ids.map((id) => {
    if (id === m.recipient_session_id && m.recipient_name) return m.recipient_name;
    return sessions.get(id)?.name || id;
  });
}

function renderMessageAttachmentsHtml(attachments) {
  if (!Array.isArray(attachments) || attachments.length === 0) return "";
  const cards = attachments
    .map((att) => {
      const inlineUrl = fileContentUrl(att.id, true);
      const downloadUrl = fileContentUrl(att.id, false);
      const isImage = typeof att.mime_type === "string" && att.mime_type.startsWith("image/");
      const thumbHtml = isImage
        ? `<a class="attachment-thumb-wrap" href="${escapeHtml(inlineUrl)}" target="_blank" rel="noopener"><img class="attachment-thumb" src="${escapeHtml(inlineUrl)}" alt="${escapeHtml(att.filename)}" loading="lazy" /></a>`
        : "";

      return `
        <div class="attachment-card">
          <div class="attachment-row">
            <div class="attachment-main">
              <span class="attachment-icon">${fileIcon(att.mime_type, att.filename)}</span>
              <div class="attachment-info">
                <span class="attachment-name">${escapeHtml(att.filename)}</span>
                <span class="attachment-meta">${escapeHtml(formatBytes(att.size_bytes))} · ${escapeHtml(att.mime_type || "application/octet-stream")} · by ${escapeHtml(att.uploader_name || "unknown")}</span>
              </div>
            </div>
            <div class="attachment-actions">
              <a class="btn-mini attachment-link" href="${escapeHtml(inlineUrl)}" target="_blank" rel="noopener">Open</a>
              <a class="btn-mini attachment-link" href="${escapeHtml(downloadUrl)}" download="${escapeHtml(att.filename)}">Download</a>
            </div>
          </div>
          ${thumbHtml}
        </div>
      `;
    })
    .join("");
  return `<div class="msg-attachments">${cards}</div>`;
}

function renderMessageWarningsHtml(warnings) {
  if (!Array.isArray(warnings) || warnings.length === 0) return "";
  const items = warnings
    .map(
      (w) => `
      <div class="msg-warning-banner" role="alert">
        <span>⚠️</span>
        <span>${escapeHtml(w)}</span>
      </div>
    `
    )
    .join("");
  return `<div class="msg-warnings">${items}</div>`;
}

function renderMessageAcksHtml(acks) {
  if (!Array.isArray(acks) || acks.length === 0) return "";
  const pills = acks
    .map((ack) => {
      const status = (ack.status || "ack").toLowerCase();
      const icon = status === "blocked" ? "✕" : "✓";
      const statusLabel = status.toUpperCase();
      const rolePart = ack.agency_role ? ` (${ack.agency_role})` : "";
      const notePart = ack.note ? `: ${ack.note}` : "";
      const label = `${icon} ${statusLabel} • @${ack.session_name || ack.session_id}${rolePart}${notePart}`;
      return `<span class="ack-receipt ack-${escapeHtml(status)}" title="${escapeHtml(ack.created_at || "")}">${escapeHtml(label)}</span>`;
    })
    .join("");
  return `<div class="msg-acks">${pills}</div>`;
}

function renderMessageCardHtml(m, sessions) {
  const routing = buildRoutingBadgeHtml(m, sessions);

  const cardClasses = ["message-card"];
  if (routing.isDm) cardClasses.push("is-dm");
  if (routing.isFanout) cardClasses.push("is-fanout");
  if (m.message_type === "blocker") cardClasses.push("is-blocker");
  if (m.message_type === "human" || m.sender_harness === "human-ui") cardClasses.push("is-human");

  const senderSessionPill = m.sender_session_id
    ? `<button type="button" class="id-pill" data-copy="${escapeHtml(m.sender_session_id)}" title="Copy Hub Session ID">${escapeHtml(m.sender_session_id)}</button>`
    : "";
  const harnessSessionPill = m.sender_harness_session_id
    ? `<button type="button" class="id-pill" data-copy="${escapeHtml(m.sender_harness_session_id)}" title="Copy Harness Session ID">hs:${escapeHtml(m.sender_harness_session_id)}</button>`
    : "";

  const ackBadge = m.requires_ack ? '<span class="ack-badge">ACK REQUIRED</span>' : "";
  const e2eeBadge = m.encrypted
    ? `<span class="e2ee-badge" title="${escapeHtml(m.encryption_alg ? `Encrypted (${m.encryption_alg})` : "Client-side E2EE")}">🔒 E2EE</span>`
    : "";
  const replyLink = m.reply_to_id
    ? `<button type="button" class="reply-ref-btn" data-jump-msg="${escapeHtml(m.reply_to_id)}">↩ replying to ${escapeHtml(m.reply_to_id)}</button>`
    : "";

  const warningsHtml = renderMessageWarningsHtml(m.warnings);
  const attachmentsHtml = renderMessageAttachmentsHtml(m.attachments);
  const acksHtml = renderMessageAcksHtml(m.acks);

  const hasMeta = m.metadata && Object.keys(m.metadata).length > 0;
  const metaHtml = hasMeta
    ? `<details class="msg-metadata"><summary>Metadata (${Object.keys(m.metadata).length} keys)</summary><pre>${escapeHtml(JSON.stringify(m.metadata, null, 2))}</pre></details>`
    : "";

  return `
    <article class="${cardClasses.join(" ")}" id="msg-${escapeHtml(m.id)}" data-msg-id="${escapeHtml(m.id)}">
      <div class="msg-header">
        <div class="msg-sender-group">
          <span class="msg-seq">#${escapeHtml(m.seq)}</span>
          <span class="msg-sender-name">${escapeHtml(m.sender_name)}</span>
          <span class="harness-badge ${harnessClass(m.sender_harness)}">${escapeHtml(m.sender_harness)}</span>
        </div>
        <div class="msg-meta-right">
          ${routing.html}
          <span class="type-badge type-${escapeHtml(m.message_type)}">${escapeHtml(m.message_type)}</span>
          ${e2eeBadge}
          ${ackBadge}
          <span class="msg-time" title="${escapeHtml(m.created_at)}">${escapeHtml(formatTime(m.created_at))}</span>
          <button type="button" class="btn-mini" data-reply-id="${escapeHtml(m.id)}" data-reply-sender="${escapeHtml(m.sender_name)}">↩ Reply</button>
        </div>
      </div>
      ${
        senderSessionPill || harnessSessionPill || replyLink
          ? `<div class="msg-subbar">${senderSessionPill}${harnessSessionPill}${replyLink}</div>`
          : ""
      }
      ${warningsHtml}
      <div class="msg-content">${formatMessageContent(m.content)}</div>
      ${attachmentsHtml}
      ${metaHtml}
      ${acksHtml}
    </article>
  `;
}

function scrollFeedToBottom(force = false) {
  if (!force && !el["toggle-autoscroll"].checked) return;
  const feed = el["message-feed"];
  feed.scrollTop = feed.scrollHeight;
}

function renderArtifacts() {
  const countStr = String(state.artifacts.length);
  el["artifact-count-badge"].textContent = countStr;
  el["right-artifact-count"].textContent = countStr;

  if (state.artifacts.length === 0) {
    el["artifact-list"].innerHTML = '<div class="empty-hint">No blackboard artifacts yet.</div>';
    return;
  }

  el["artifact-list"].innerHTML = state.artifacts
    .map(
      (a) => `
      <div class="artifact-card" data-artifact-key="${escapeHtml(a.key)}">
        <div class="artifact-card-top">
          <span class="artifact-key">${escapeHtml(a.key)}</span>
          <span class="count-pill">v${escapeHtml(a.version)}</span>
        </div>
        ${a.title ? `<strong>${escapeHtml(a.title)}</strong>` : ""}
        <div class="artifact-preview">${escapeHtml(a.content)}</div>
      </div>
    `
    )
    .join("");
}

function renderFiles() {
  el["file-count-badge"].textContent = String(state.files.length);
  if (state.files.length === 0) {
    el["project-file-list"].innerHTML = '<div class="empty-hint">No files uploaded to this project yet.</div>';
    return;
  }

  el["project-file-list"].innerHTML = state.files
    .map((f) => {
      const inlineUrl = fileContentUrl(f.id, true);
      const downloadUrl = fileContentUrl(f.id, false);
      const isImage = typeof f.mime_type === "string" && f.mime_type.startsWith("image/");
      const thumbHtml = isImage
        ? `<a href="${escapeHtml(inlineUrl)}" target="_blank" rel="noopener"><img class="attachment-thumb" src="${escapeHtml(inlineUrl)}" alt="${escapeHtml(f.filename)}" loading="lazy" /></a>`
        : "";
      const roomTag = f.channel_name ? `<span>#${escapeHtml(f.channel_name)}</span>` : "";

      return `
        <div class="project-file-card" data-file-id="${escapeHtml(f.id)}">
          <div class="project-file-top">
            <span class="project-file-name">${fileIcon(f.mime_type, f.filename)} ${escapeHtml(f.filename)}</span>
            <span class="count-pill">${escapeHtml(formatBytes(f.size_bytes))}</span>
          </div>
          <div class="project-file-meta">
            <span>${escapeHtml(f.mime_type)}</span>
            <span>by ${escapeHtml(f.uploader_name || "unknown")}</span>
            ${roomTag}
          </div>
          ${f.description ? `<div class="hint-text">${escapeHtml(f.description)}</div>` : ""}
          ${thumbHtml}
          <div class="project-file-actions">
            <a class="btn-mini attachment-link" href="${escapeHtml(inlineUrl)}" target="_blank" rel="noopener">Open</a>
            <a class="btn-mini attachment-link" href="${escapeHtml(downloadUrl)}" download="${escapeHtml(f.filename)}">Download</a>
            <button type="button" class="btn-mini" data-attach-existing-file="${escapeHtml(f.id)}">📎 Attach</button>
          </div>
        </div>
      `;
    })
    .join("");
}

function setRightTab(tab) {
  state.rightTab = tab === "files" || tab === "agents" ? tab : "blackboard";
  el["tab-right-blackboard"].classList.toggle("active", state.rightTab === "blackboard");
  el["tab-right-files"].classList.toggle("active", state.rightTab === "files");
  el["tab-right-agents"].classList.toggle("active", state.rightTab === "agents");
  el["right-pane-blackboard"].classList.toggle("hidden", state.rightTab !== "blackboard");
  el["right-pane-files"].classList.toggle("hidden", state.rightTab !== "files");
  el["right-pane-agents"].classList.toggle("hidden", state.rightTab !== "agents");

  if (state.rightTab === "agents") {
    loadPoolAgents().catch(() => {});
    if (state.activeProject) {
      runAgentDiscovery().catch(() => {});
    }
  }
}

/* ---------- Discovery Marketplace (Available Pool) ---------- */

function formatPoolTtlBadge(expiresAt, ttlSeconds) {
  if (expiresAt) {
    const msLeft = new Date(expiresAt).getTime() - Date.now();
    if (Number.isFinite(msLeft)) {
      const secLeft = Math.max(0, Math.round(msLeft / 1000));
      if (secLeft >= 60) {
        return `TTL ${Math.ceil(secLeft / 60)}m`;
      }
      return `TTL ${secLeft}s`;
    }
  }
  return ttlSeconds ? `TTL ${ttlSeconds}s` : "TTL active";
}

function renderPoolCapabilityPillsHtml(agent) {
  const profile = agent?.profile || {};
  const pills = [];

  const modalities = Array.isArray(profile.modalities) ? profile.modalities : [];
  for (const mod of modalities.slice(0, 3)) {
    pills.push(`<span class="cap-pill cap-pill-modality" title="Modality">${escapeHtml(mod)}</span>`);
  }

  const domains =
    Array.isArray(profile.domains) && profile.domains.length > 0
      ? profile.domains
      : Array.isArray(agent?.capabilities)
        ? agent.capabilities
        : [];
  for (const dom of domains.slice(0, 4)) {
    pills.push(`<span class="cap-pill cap-pill-skill" title="Domain">${escapeHtml(dom)}</span>`);
  }
  if (domains.length > 4) {
    pills.push(
      `<span class="cap-pill cap-pill-skill" title="${escapeHtml(domains.slice(4).join(", "))}">+${domains.length - 4}</span>`
    );
  }

  if (profile.cost_tier) {
    pills.push(
      `<span class="cap-pill cap-pill-ctx" title="Cost tier">${escapeHtml(profile.cost_tier)}</span>`
    );
  }

  return pills.length > 0 ? `<div class="session-caps">${pills.join("")}</div>` : "";
}

async function loadPoolAgents() {
  try {
    const agents = await apiFetch("/api/v1/pool/agents");
    state.poolAgents = Array.isArray(agents) ? agents : [];
    renderPoolAgents();
    renderMarketplaceGrid();
  } catch (err) {
    el["pool-agent-list"].innerHTML = `<div class="empty-hint">Pool unavailable: ${escapeHtml(err.message)}</div>`;
    if (el["marketplace-grid"]) {
      el["marketplace-grid"].innerHTML = `<div class="empty-hint">Pool unavailable: ${escapeHtml(err.message)}</div>`;
    }
  }
}

/* ---------- 3-Screen Mission Control, Auth, Marketplace & RBAC ---------- */

function switchScreen(screen) {
  const valid = screen === "marketplace" || screen === "rbac" ? screen : "workspace";
  state.activeScreen = valid;

  el["nav-screen-workspace"]?.classList.toggle("active", valid === "workspace");
  el["nav-screen-marketplace"]?.classList.toggle("active", valid === "marketplace");
  el["nav-screen-rbac"]?.classList.toggle("active", valid === "rbac");

  el.workspace?.classList.toggle("hidden", valid !== "workspace");
  el["screen-marketplace"]?.classList.toggle("hidden", valid !== "marketplace");
  el["screen-rbac"]?.classList.toggle("hidden", valid !== "rbac");

  if (el["btn-toggle-right"]) {
    el["btn-toggle-right"].classList.toggle("hidden", valid !== "workspace");
  }

  if (valid === "marketplace") {
    loadPoolAgents().catch(() => {});
  } else if (valid === "rbac") {
    syncRbacProjectSelect();
    loadProjectMembers().catch(() => {});
    loadUserTokens().catch(() => {});
    loadAuditEvents().catch(() => {});
  }
}

function renderAuthState() {
  const isOAuth = state.authMode === "google_oauth";
  const user = state.currentUser;

  if (isOAuth && !user) {
    el["auth-login-gate"]?.classList.remove("hidden");
    el["auth-user-label"].textContent = "Sign in required";
    el["auth-user-avatar"]?.classList.add("hidden");
    el["btn-google-login"]?.classList.remove("hidden");
    el["btn-auth-logout"]?.classList.add("hidden");
    return;
  }

  el["auth-login-gate"]?.classList.add("hidden");

  if (isOAuth && user) {
    el["auth-user-label"].textContent = user.name ? `${user.name} (${user.email})` : user.email;
    if (user.avatar_url && el["auth-user-avatar"]) {
      el["auth-user-avatar"].src = user.avatar_url;
      el["auth-user-avatar"].classList.remove("hidden");
    } else {
      el["auth-user-avatar"]?.classList.add("hidden");
    }
    el["btn-google-login"]?.classList.add("hidden");
    el["btn-auth-logout"]?.classList.remove("hidden");
    return;
  }

  el["auth-user-label"].textContent = "Local Mode";
  el["auth-user-avatar"]?.classList.add("hidden");
  el["btn-google-login"]?.classList.add("hidden");
  el["btn-auth-logout"]?.classList.add("hidden");
}

async function checkAuthSession() {
  try {
    const me = await apiFetch("/auth/me");
    state.authMode = me?.auth_mode || "none";
    state.currentUser = me?.user || null;
  } catch {
    state.authMode = "none";
    state.currentUser = null;
  }
  renderAuthState();
  return !(state.authMode === "google_oauth" && !state.currentUser);
}

function renderMarketplaceGrid() {
  const grid = el["marketplace-grid"];
  if (!grid) return;

  const query = (el["marketplace-search"]?.value || "").trim().toLowerCase();
  const harnessFilter = (el["marketplace-harness-filter"]?.value || "").trim().toLowerCase();
  const costFilter = (el["marketplace-cost-filter"]?.value || "").trim().toLowerCase();
  const sortBy = el["marketplace-sort"]?.value || "reputation";
  const costRank = { "free-local": 0, low: 1, medium: 2, high: 3 };

  const filtered = (state.poolAgents || []).filter((agent) => {
    if (harnessFilter && (agent.harness || "").toLowerCase() !== harnessFilter) {
      return false;
    }
    if (costFilter && (agent.profile?.cost_tier || "medium").toLowerCase() !== costFilter) {
      return false;
    }
    if (!query) return true;
    const domains = Array.isArray(agent.profile?.domains) ? agent.profile.domains : [];
    const caps = Array.isArray(agent.capabilities) ? agent.capabilities : [];
    const haystack = [agent.name, agent.harness, agent.role, ...domains, ...caps]
      .filter(Boolean)
      .join(" ")
      .toLowerCase();
    return haystack.includes(query);
  });

  filtered.sort((a, b) => {
    if (sortBy === "cost") {
      const ca = costRank[a.profile?.cost_tier || "medium"] ?? 2;
      const cb = costRank[b.profile?.cost_tier || "medium"] ?? 2;
      return ca - cb || (b.reputation_score || 1) - (a.reputation_score || 1);
    }
    if (sortBy === "name") {
      return (a.name || "").localeCompare(b.name || "");
    }
    if (sortBy === "ttl") {
      return (b.ttl_seconds || 0) - (a.ttl_seconds || 0);
    }
    return (b.reputation_score || 1) - (a.reputation_score || 1);
  });

  if (el["marketplace-stats"]) {
    el["marketplace-stats"].textContent = `${filtered.length} of ${state.poolAgents.length} available pool agent(s)`;
  }

  if (filtered.length === 0) {
    grid.innerHTML = `
      <div class="empty-state">
        <div class="empty-icon">🛒</div>
        <h3>${state.poolAgents.length === 0 ? "No available agents in pool" : "No agents match your filters"}</h3>
        <p>${
          state.poolAgents.length === 0
            ? "Agents registered via <code>register_pool_agent</code> will appear here with live TTL status."
            : "Try clearing the search term or switching the harness filter."
        }</p>
      </div>
    `;
    return;
  }

  const projectOptionsHtml =
    state.projects.length > 0
      ? state.projects
          .map((p) => {
            const selected = state.activeProject?.id === p.id ? "selected" : "";
            return `<option value="${escapeHtml(p.id)}" ${selected}>${escapeHtml(p.name)} (${escapeHtml(p.slug)})</option>`;
          })
          .join("")
      : '<option value="">No projects available</option>';

  const defaultRoom = state.activeChannel || "general";

  grid.innerHTML = filtered
    .map((agent) => {
      const ttlLabel = formatPoolTtlBadge(agent.expires_at, agent.ttl_seconds);
      const roleLine = agent.role
        ? `<div class="marketplace-card-role">${escapeHtml(agent.role)}</div>`
        : '<div class="marketplace-card-role">General-purpose pool agent</div>';
      const capsHtml = renderPoolCapabilityPillsHtml(agent);

      return `
        <article class="marketplace-card" data-marketplace-card="${escapeHtml(agent.id)}">
          <div class="marketplace-card-header">
            <div class="session-name-wrap">
              <span class="status-dot status-online"></span>
              <span class="session-name">${escapeHtml(agent.name)}</span>
              <span class="harness-badge ${harnessClass(agent.harness)}">${escapeHtml(agent.harness)}</span>
            </div>
            <span class="pool-ttl-badge" title="Expires at ${escapeHtml(agent.expires_at || "")}">${escapeHtml(ttlLabel)}</span>
          </div>
          ${roleLine}
          ${capsHtml}
          <div class="marketplace-invite-bar">
            <div class="marketplace-targets">
              <select class="select-input compact" data-marketplace-project="${escapeHtml(agent.id)}" aria-label="Target project">
                ${projectOptionsHtml}
              </select>
              <input type="text" class="text-input compact" data-marketplace-room="${escapeHtml(agent.id)}" value="${escapeHtml(defaultRoom)}" placeholder="Room (e.g. general)" aria-label="Target room" />
            </div>
            <button type="button" class="btn btn-primary compact-btn marketplace-invite-btn" data-marketplace-invite="${escapeHtml(agent.id)}" ${state.projects.length === 0 ? "disabled" : ""}>
              📨 Invite to Project
            </button>
          </div>
        </article>
      `;
    })
    .join("");
}

function syncRbacProjectSelect() {
  const select = el["rbac-project-select"];
  if (!select) return;
  const previous = select.value;
  if (state.projects.length === 0) {
    select.innerHTML = '<option value="">No projects</option>';
    return;
  }
  select.innerHTML = state.projects
    .map((p) => `<option value="${escapeHtml(p.id)}">${escapeHtml(p.name)} (${escapeHtml(p.slug)})</option>`)
    .join("");
  if (previous && state.projects.some((p) => p.id === previous)) {
    select.value = previous;
  } else if (state.activeProject) {
    select.value = state.activeProject.id;
  }
}

async function loadProjectMembers() {
  const projectId = el["rbac-project-select"]?.value || state.activeProject?.id;
  const listEl = el["rbac-members-list"];
  const statusEl = el["rbac-members-status"];
  if (!listEl) return;

  if (!projectId) {
    state.projectMembers = [];
    if (statusEl) statusEl.textContent = "";
    listEl.innerHTML = '<div class="empty-hint">Select or create a project to manage members.</div>';
    return;
  }

  try {
    const members = await apiFetch(`/api/v1/projects/${encodeURIComponent(projectId)}/members`);
    state.projectMembers = Array.isArray(members) ? members : [];
    if (statusEl) statusEl.textContent = `${state.projectMembers.length} member(s) in project`;
    renderProjectMembers();
  } catch (err) {
    if (statusEl) statusEl.textContent = "";
    listEl.innerHTML = `<div class="empty-hint">Unable to load members: ${escapeHtml(err.message)}</div>`;
  }
}

function renderProjectMembers() {
  const listEl = el["rbac-members-list"];
  if (!listEl) return;
  if (state.projectMembers.length === 0) {
    listEl.innerHTML = '<div class="empty-hint">No human members recorded for this project yet.</div>';
    return;
  }
  listEl.innerHTML = state.projectMembers
    .map(
      (m) => `
        <div class="rbac-item-card">
          <div class="rbac-item-main">
            <span class="rbac-item-title">${escapeHtml(m.name || m.email)}</span>
            <span class="rbac-item-meta">${escapeHtml(m.email)} · Added ${escapeHtml(formatTime(m.added_at))}</span>
          </div>
          <div class="rbac-item-actions">
            <span class="rbac-role-badge rbac-role-${escapeHtml(m.role)}">${escapeHtml(m.role)}</span>
          </div>
        </div>
      `
    )
    .join("");
}

async function loadUserTokens() {
  const listEl = el["rbac-tokens-list"];
  const statusEl = el["rbac-tokens-status"];
  if (!listEl) return;

  if (state.authMode !== "google_oauth") {
    state.userTokens = [];
    if (statusEl) {
      statusEl.textContent = "Personal Access Tokens require HUB_AUTH_MODE=google_oauth.";
    }
    listEl.innerHTML = '<div class="empty-hint">Server is running in Local Mode (no per-user PATs required).</div>';
    return;
  }

  try {
    const tokens = await apiFetch("/auth/tokens");
    state.userTokens = Array.isArray(tokens) ? tokens : [];
    const activeCount = state.userTokens.filter((t) => !t.revoked_at).length;
    if (statusEl) statusEl.textContent = `${activeCount} active token(s) (${state.userTokens.length} total)`;
    renderUserTokens();
  } catch (err) {
    if (statusEl) statusEl.textContent = "";
    listEl.innerHTML = `<div class="empty-hint">Unable to load tokens: ${escapeHtml(err.message)}</div>`;
  }
}

async function loadAuditEvents() {
  const projectRef = el["rbac-project-select"]?.value || state.activeProject?.id;
  const listEl = el["rbac-audit-list"];
  const statusEl = el["rbac-audit-status"];
  if (!listEl) return;

  if (!projectRef) {
    state.auditEvents = [];
    if (statusEl) statusEl.textContent = "";
    listEl.innerHTML = '<div class="empty-hint">Select a project to view security audit events.</div>';
    return;
  }

  try {
    const events = await apiFetch(
      `/api/v1/projects/${encodeURIComponent(projectRef)}/audit`
    );
    state.auditEvents = Array.isArray(events) ? events : [];
    if (statusEl) statusEl.textContent = `${state.auditEvents.length} audit event(s)`;
    renderAuditEvents();
  } catch (err) {
    state.auditEvents = [];
    if (statusEl) statusEl.textContent = "";
    listEl.innerHTML = `<div class="empty-hint">Unable to load audit log: ${escapeHtml(err.message)}</div>`;
  }
}

function renderAuditEvents() {
  const listEl = el["rbac-audit-list"];
  if (!listEl) return;
  if (state.auditEvents.length === 0) {
    listEl.innerHTML = '<div class="empty-hint">No security audit events recorded for this project yet.</div>';
    return;
  }
  listEl.innerHTML = state.auditEvents
    .map((ev) => {
      const actorParts = [];
      if (ev.actor_user_id) actorParts.push(`user:${ev.actor_user_id}`);
      if (ev.actor_session_id) actorParts.push(`session:${ev.actor_session_id}`);
      const actorText = actorParts.length > 0 ? actorParts.join(" · ") : "system";
      const targetPart = ev.target ? ` → ${ev.target}` : "";
      const detailPart = ev.detail ? ` · ${ev.detail}` : "";
      return `
        <div class="rbac-item-card">
          <div class="rbac-item-main">
            <span class="rbac-item-title"><code>${escapeHtml(ev.action)}</code>${escapeHtml(targetPart)}</span>
            <span class="rbac-item-meta">${escapeHtml(actorText)}${escapeHtml(detailPart)} · ${escapeHtml(formatTime(ev.created_at))}</span>
          </div>
          <div class="rbac-item-actions">
            <span class="rbac-role-badge">${escapeHtml(ev.id)}</span>
          </div>
        </div>
      `;
    })
    .join("");
}

function renderUserTokens() {
  const listEl = el["rbac-tokens-list"];
  if (!listEl) return;
  if (state.userTokens.length === 0) {
    listEl.innerHTML = '<div class="empty-hint">No personal access tokens minted yet.</div>';
    return;
  }
  listEl.innerHTML = state.userTokens
    .map((tok) => {
      const revoked = Boolean(tok.revoked_at);
      const lastUsed = tok.last_used_at ? `Last used ${formatTime(tok.last_used_at)}` : "Never used";
      const expiry = tok.expires_at ? `Expires ${tok.expires_at.slice(0, 10)}` : "No expiry";
      return `
        <div class="rbac-item-card">
          <div class="rbac-item-main">
            <span class="rbac-item-title">${escapeHtml(tok.name)} <code>${escapeHtml(tok.prefix)}…</code></span>
            <span class="rbac-item-meta">${escapeHtml(lastUsed)} · ${escapeHtml(expiry)}</span>
          </div>
          <div class="rbac-item-actions">
            ${
              revoked
                ? '<span class="rbac-role-badge rbac-role-viewer">Revoked</span>'
                : `<button type="button" class="btn-mini" data-revoke-token="${escapeHtml(tok.id)}">Revoke</button>`
            }
          </div>
        </div>
      `;
    })
    .join("");
}

function renderPoolAgents() {
  const list = el["pool-agent-list"];
  if (!Array.isArray(state.poolAgents) || state.poolAgents.length === 0) {
    list.innerHTML = '<div class="empty-hint">No available pool agents right now.</div>';
    return;
  }

  list.innerHTML = state.poolAgents
    .map((agent) => {
      const ttlLabel = formatPoolTtlBadge(agent.expires_at, agent.ttl_seconds);
      const roleLine = agent.role ? `<div class="session-role">${escapeHtml(agent.role)}</div>` : "";
      const capsHtml = renderPoolCapabilityPillsHtml(agent);
      const targetRoom = state.activeChannel || "general";

      return `
        <div class="pool-agent-card" data-pool-agent-id="${escapeHtml(agent.id)}">
          <div class="discover-card-top">
            <div class="session-name-wrap">
              <span class="status-dot status-online"></span>
              <span class="session-name">${escapeHtml(agent.name)}</span>
              <span class="harness-badge ${harnessClass(agent.harness)}">${escapeHtml(agent.harness)}</span>
            </div>
            <span class="pool-ttl-badge" title="Expires at ${escapeHtml(agent.expires_at || "")}">${escapeHtml(ttlLabel)}</span>
          </div>
          ${roleLine}
          ${capsHtml}
          <div class="discover-card-actions">
            <button type="button" class="btn-mini" data-invite-pool-agent="${escapeHtml(agent.id)}" title="Invite to #${escapeHtml(targetRoom)}">📨 Invite to Room</button>
          </div>
        </div>
      `;
    })
    .join("");
}

/* ---------- V3 Peer Capability Matchmaker ---------- */

async function runAgentDiscovery() {
  if (!state.activeProject) {
    el["discover-summary"].textContent = "";
    el["discover-results"].innerHTML = '<div class="empty-hint">Select a project first.</div>';
    return;
  }

  const query = {
    channel_name: state.stream.mode === "channel" ? state.stream.value : null,
    required_modalities: parseCsvList(el["discover-modality"].value),
    required_mcps: parseCsvList(el["discover-mcp"].value),
    preferred_domains: parseCsvList(el["discover-domain"].value),
    min_context_window: Number(el["discover-min-context"].value || 0),
    max_cost_tier: el["discover-max-cost"].value || null,
  };

  try {
    const res = await apiFetch(
      `/api/v1/projects/${encodeURIComponent(state.activeProject.id)}/discover`,
      { method: "POST", body: JSON.stringify(query) }
    );
    state.discoveryResult = res;
    renderDiscoveryResults();
  } catch (err) {
    el["discover-summary"].textContent = "";
    el["discover-results"].innerHTML = `<div class="empty-hint">Discovery unavailable: ${escapeHtml(err.message)}</div>`;
  }
}

function renderDiscoveryResults() {
  const res = state.discoveryResult;
  if (!res) {
    el["discover-summary"].textContent = "";
    el["discover-results"].innerHTML = '<div class="empty-hint">Run discovery to rank matching agents.</div>';
    el["discover-compact-roster"].textContent = "";
    el["discover-compact-wrap"].classList.toggle("hidden", !el["toggle-compact-roster"].checked);
    return;
  }

  const scopeNote = res.channel_name ? ` in #${res.channel_name}` : "";
  el["discover-summary"].textContent = `${res.matches.length} of ${res.total_candidates} candidate(s) matched${scopeNote}`;

  const showCompact = el["toggle-compact-roster"].checked;
  el["discover-compact-wrap"].classList.toggle("hidden", !showCompact);
  el["discover-compact-roster"].textContent = res.compact_roster || "No matching agents.";

  if (!Array.isArray(res.matches) || res.matches.length === 0) {
    el["discover-results"].innerHTML = '<div class="empty-hint">No agents match these capability filters.</div>';
    return;
  }

  el["discover-results"].innerHTML = res.matches
    .map((m) => {
      const s = m.session;
      const agency = m.room_agency || resolveAgencyForSession(s.id, res.channel_name);
      const reasonsHtml = Array.isArray(m.match_reasons) && m.match_reasons.length > 0
        ? `<div class="discover-reasons">${m.match_reasons
            .map((r) => `<span class="discover-reason-pill">${escapeHtml(r)}</span>`)
            .join("")}</div>`
        : "";
      const scoreText = Number(m.match_score ?? 0).toFixed(2).replace(/\.00$/, "");

      return `
        <div class="discover-card">
          <div class="discover-card-top">
            <div class="session-name-wrap">
              <span class="status-dot status-${escapeHtml(s.status || "online")}"></span>
              <span class="session-name">@${escapeHtml(s.name)}</span>
              <span class="harness-badge ${harnessClass(s.harness)}">${escapeHtml(s.harness)}</span>
            </div>
            <span class="discover-score" title="Match score">★ ${escapeHtml(scoreText)}</span>
          </div>
          <div class="session-subrow">
            ${renderAgencyBadgeHtml(agency)}
            ${s.profile?.model_name ? `<span class="hint-text">${escapeHtml(s.profile.model_name)}</span>` : ""}
          </div>
          ${renderCapabilityPillsHtml(s)}
          ${reasonsHtml}
          <div class="discover-card-actions">
            <button type="button" class="btn-mini" data-discover-agency="${escapeHtml(s.id)}">🛡️ Assign Agency</button>
            <button type="button" class="btn-mini" data-discover-target="${escapeHtml(s.id)}">🎯 Target in Composer</button>
          </div>
        </div>
      `;
    })
    .join("");
}

/* ---------- V3 Agent Profile, Budget & Human Agency Modal ---------- */

function applyRoleDefaultPermissions(role) {
  const perms = DEFAULT_ROLE_PERMISSIONS[role] || DEFAULT_ROLE_PERMISSIONS.contributor;
  el["perm-can-broadcast"].checked = Boolean(perms.can_broadcast);
  el["perm-can-upload-files"].checked = Boolean(perms.can_upload_files);
  el["perm-can-manage-groups"].checked = Boolean(perms.can_manage_groups);
  el["perm-can-write-artifacts"].checked = Boolean(perms.can_write_artifacts);
}

function syncAgencyFormForChannel() {
  const sid = state.agencyModalSessionId;
  const channelName = el["agency-channel"].value || "general";
  if (!sid) return;

  const existing = state.agencies.find(
    (a) => a.session_id === sid && a.channel_name === channelName
  );
  if (existing) {
    el["agency-role"].value = existing.agency_role || "contributor";
    el["agency-scope"].value = existing.objective_scope || "";
    el["perm-can-broadcast"].checked = Boolean(existing.can_broadcast);
    el["perm-can-upload-files"].checked = Boolean(existing.can_upload_files);
    el["perm-can-manage-groups"].checked = Boolean(existing.can_manage_groups);
    el["perm-can-write-artifacts"].checked = Boolean(existing.can_write_artifacts);
    const byText =
      existing.assigned_by === "human"
        ? `Assigned by human (${existing.assigned_by_name || "human-operator"})`
        : `Assigned by ${existing.assigned_by || "default"}`;
    el["agency-current-meta"].textContent = `#${channelName}: ${byText}`;
  } else {
    el["agency-role"].value = "contributor";
    el["agency-scope"].value = "";
    applyRoleDefaultPermissions("contributor");
    el["agency-current-meta"].textContent = `#${channelName}: default contributor`;
  }
}

function renderAgencyModalContent(preferredChannel = null) {
  const s = state.sessions.find((sess) => sess.id === state.agencyModalSessionId);
  if (!s) return;

  const p = s.profile || {};
  const activeChannel =
    preferredChannel || (state.stream.mode === "channel" && state.stream.value ? state.stream.value : "general");
  const agency = resolveAgencyForSession(s.id, activeChannel);

  el["agency-modal-title"].textContent = `🛡️ @${s.name} — Capability Card & Agency`;
  el["agency-status-dot"].className = `status-dot status-${s.status || "online"}`;
  el["agency-agent-name"].textContent = `@${s.name}`;
  el["agency-agent-harness"].className = `harness-badge ${harnessClass(s.harness)}`;
  el["agency-agent-harness"].textContent = s.harness;
  el["agency-agent-role-desc"].textContent = s.role || "";

  el["agency-hub-id-btn"].textContent = s.id;
  el["agency-hub-id-btn"].setAttribute("data-copy", s.id);
  if (s.harness_session_id) {
    el["agency-harness-id-btn"].textContent = `hs:${s.harness_session_id}`;
    el["agency-harness-id-btn"].setAttribute("data-copy", s.harness_session_id);
    el["agency-harness-id-btn"].classList.remove("hidden");
  } else {
    el["agency-harness-id-btn"].classList.add("hidden");
  }

  const skills =
    Array.isArray(p.domains) && p.domains.length > 0
      ? p.domains
      : Array.isArray(s.capabilities)
        ? s.capabilities
        : [];
  const capItems = [
    { label: "Model", val: p.model_name || "unspecified" },
    { label: "Modalities", val: (p.modalities && p.modalities.length ? p.modalities : ["t2t"]).join(", ") },
    {
      label: "Context / Safe",
      val: `${formatContextTokens(p.context_window_tokens || 128000)} / ${formatContextTokens(p.safe_payload_tokens || Math.max(256, Math.floor((p.context_window_tokens || 128000) / 4)))}`,
    },
    { label: "Cost / Latency", val: `${p.cost_tier || "medium"} • ${p.latency_tier || "standard"}` },
    { label: "Locality", val: p.locality || "cloud" },
    {
      label: "Web / Code Flags",
      val: `web:${p.has_web_search ? "yes" : "no"} • code:${p.has_code_exec ? "yes" : "no"}`,
    },
    { label: "Domain Skills", val: skills.length ? skills.join(", ") : "none" },
    {
      label: "External MCPs",
      val: p.external_mcps && p.external_mcps.length ? p.external_mcps.join(", ") : "none",
    },
  ];
  el["agency-cap-grid"].innerHTML = capItems
    .map(
      (item) => `
      <div class="cap-detail-item">
        <span class="cap-detail-label">${escapeHtml(item.label)}</span>
        <span class="cap-detail-val">${escapeHtml(item.val)}</span>
      </div>
    `
    )
    .join("");

  el["agency-compact-card"].textContent = buildCompactCardFallback(s, agency);

  // Live Budget Meters
  const turnsUsed = Number(p.turns_used || 0);
  const tokensUsed = Number(p.tokens_used || 0);
  el["agency-tokens-used"].textContent = `${tokensUsed.toLocaleString()} tokens used · ${turnsUsed} turns used`;

  const turnsBar = el["agency-turns-bar"];
  turnsBar.classList.remove("low", "exhausted");
  if (p.max_turns !== null && p.max_turns !== undefined) {
    const rem = Number(p.turns_remaining ?? p.max_turns);
    const pct = p.max_turns > 0 ? Math.max(0, Math.min(100, Math.round((rem / p.max_turns) * 100))) : 0;
    el["agency-turns-label"].textContent = `${rem} / ${p.max_turns}`;
    turnsBar.style.width = `${pct}%`;
    if (rem <= 0) turnsBar.classList.add("exhausted");
    else if (pct <= 25) turnsBar.classList.add("low");
    el["budget-max-turns"].value = String(p.max_turns);
  } else {
    el["agency-turns-label"].textContent = "Unlimited";
    turnsBar.style.width = "100%";
    el["budget-max-turns"].value = "";
  }

  const tokensBar = el["agency-tokens-bar"];
  tokensBar.classList.remove("low", "exhausted");
  if (p.token_budget_total !== null && p.token_budget_total !== undefined) {
    const rem = Number(p.token_budget_remaining ?? p.token_budget_total);
    const pct =
      p.token_budget_total > 0
        ? Math.max(0, Math.min(100, Math.round((rem / p.token_budget_total) * 100)))
        : 0;
    el["agency-tokens-label"].textContent = `${rem.toLocaleString()} / ${p.token_budget_total.toLocaleString()}`;
    tokensBar.style.width = `${pct}%`;
    if (rem <= 0) tokensBar.classList.add("exhausted");
    else if (pct <= 25) tokensBar.classList.add("low");
    el["budget-token-total"].value = String(p.token_budget_total);
  } else {
    el["agency-tokens-label"].textContent = "Unlimited";
    tokensBar.style.width = "100%";
    el["budget-token-total"].value = "";
  }

  // Room dropdown
  const channelNames = state.channels.map((c) => c.name);
  if (!channelNames.includes("general")) channelNames.unshift("general");
  if (activeChannel && !channelNames.includes(activeChannel)) channelNames.push(activeChannel);

  el["agency-channel"].innerHTML = channelNames
    .map((name) => `<option value="${escapeHtml(name)}">#${escapeHtml(name)}</option>`)
    .join("");
  el["agency-channel"].value = activeChannel;
  el["agency-announce"].checked = true;

  syncAgencyFormForChannel();
}

function openAgencyModal(sessionId, preferredChannel = null) {
  if (!state.activeProject) {
    showToast("Select or create a project first", "error");
    return;
  }
  const exists = state.sessions.some((s) => s.id === sessionId);
  if (!exists) {
    showToast("Agent session not found", "error");
    return;
  }
  state.agencyModalSessionId = sessionId;
  renderAgencyModalContent(preferredChannel);
  el["modal-agency"].showModal();
}

function openArtifactEditor(artifact = null) {
  el["artifact-editor-panel"].classList.remove("hidden");
  if (artifact) {
    el["artifact-editor-heading"].textContent = `Edit ${artifact.key}`;
    el["artifact-version-badge"].textContent = `v${artifact.version}`;
    el["artifact-version-badge"].classList.remove("hidden");
    el["artifact-key"].value = artifact.key;
    el["artifact-key"].readOnly = true;
    el["artifact-title"].value = artifact.title || "";
    el["artifact-content-type"].value = artifact.content_type || "text/markdown";
    el["artifact-content"].value = artifact.content || "";
  } else {
    el["artifact-editor-heading"].textContent = "New Blackboard Artifact";
    el["artifact-version-badge"].classList.add("hidden");
    el["artifact-key"].value = "";
    el["artifact-key"].readOnly = false;
    el["artifact-title"].value = "";
    el["artifact-content-type"].value = "text/markdown";
    el["artifact-content"].value = "";
  }
}

function closeArtifactEditor() {
  el["artifact-editor-panel"].classList.add("hidden");
}

/* ---------- Group Modal ---------- */

function openGroupModal(group = null) {
  if (!state.activeProject) {
    showToast("Select or create a project first", "error");
    return;
  }

  el["form-group"].reset();
  el["modal-group-title"].textContent = group ? `Edit Sub-Group @${group.name}` : "Create Sub-Group";
  el["group-name"].value = group?.name || "";
  el["group-name"].readOnly = Boolean(group);
  el["group-description"].value = group?.description || "";

  const channelSelect = el["group-channel-name"];
  channelSelect.innerHTML = [
    '<option value="">Project-wide (any room)</option>',
    ...state.channels.map(
      (ch) => `<option value="${escapeHtml(ch.name)}">#${escapeHtml(ch.name)}</option>`
    ),
  ].join("");
  channelSelect.value = group?.channel_name || "";

  const selectedIds = new Set(group?.member_session_ids || []);
  const checklist = el["group-members-checklist"];
  if (state.sessions.length === 0) {
    checklist.innerHTML = '<div class="empty-hint">No agent sessions registered in this project yet.</div>';
  } else {
    checklist.innerHTML = state.sessions
      .map((s) => {
        const checked = selectedIds.has(s.id) ? "checked" : "";
        return `
          <label class="member-check-row">
            <span class="member-check-left">
              <input type="checkbox" name="group_member_id" value="${escapeHtml(s.id)}" ${checked} />
              <span class="status-dot status-${escapeHtml(s.status || "online")}"></span>
              <span class="member-check-name">@${escapeHtml(s.name)}</span>
            </span>
            <span class="harness-badge ${harnessClass(s.harness)}">${escapeHtml(s.harness)}</span>
          </label>
        `;
      })
      .join("");
  }

  el["modal-group"].showModal();
}

/* ---------- WebSocket Real-Time Engine ---------- */

function setWsStatus(status, label) {
  const pill = el["ws-status"];
  pill.classList.remove("connected", "disconnected");
  if (status === "connected") pill.classList.add("connected");
  if (status === "disconnected") pill.classList.add("disconnected");
  pill.querySelector(".ws-label").textContent = label;
}

function connectWebSocket() {
  clearTimeout(state.wsReconnectTimer);
  clearInterval(state.wsPingTimer);
  if (state.ws) {
    try {
      state.ws.onclose = null;
      state.ws.close();
    } catch {
      // ignore close errors
    }
  }

  const proto = location.protocol === "https:" ? "wss:" : "ws:";
  const params = new URLSearchParams();
  if (state.apiKey) params.set("api_key", state.apiKey);
  const qs = params.toString();
  const url = `${proto}//${location.host}/ws${qs ? `?${qs}` : ""}`;

  setWsStatus("connecting", "Connecting…");
  const ws = new WebSocket(url);
  state.ws = ws;

  ws.onopen = () => {
    const wasReconnect = state.wsRetryMs > 1000;
    state.wsRetryMs = 1000;
    setWsStatus("connected", "Live WS");

    state.wsPingTimer = setInterval(() => {
      if (ws.readyState === WebSocket.OPEN) {
        ws.send(JSON.stringify({ action: "ping" }));
      }
    }, 25000);

    if (wasReconnect && state.activeProject) {
      Promise.all([
        loadChannels(),
        loadSessions(),
        loadAgencies(),
        loadGroups(),
        loadArtifacts(),
        loadFiles(),
        loadMessages(),
      ]).catch(() => {});
    }
  };

  ws.onmessage = (evt) => {
    try {
      const event = JSON.parse(evt.data);
      handleHubEvent(event);
    } catch {
      // ignore malformed frames
    }
  };

  ws.onclose = () => {
    clearInterval(state.wsPingTimer);
    setWsStatus("disconnected", `Reconnecting (${Math.round(state.wsRetryMs / 1000)}s)…`);
    const delay = state.wsRetryMs;
    state.wsRetryMs = Math.min(state.wsRetryMs * 2, 15000);
    state.wsReconnectTimer = setTimeout(connectWebSocket, delay);
  };

  ws.onerror = () => {
    ws.close();
  };
}

function handleHubEvent(event) {
  if (!event || event.event_type === "pong") return;

  const { event_type, project_id, data } = event;

  if (event_type === "project.created") {
    const proj = data?.project ?? data;
    if (proj?.id && !state.projects.some((p) => p.id === proj.id)) {
      state.projects.push(proj);
      renderProjectSelector();
      if (!state.activeProject) {
        selectProject(proj.id);
      }
    }
    return;
  }

  if (event_type === "message.created") {
    const msg = data?.message ?? data;
    const proj = state.projects.find((p) => p.id === project_id);
    if (proj && typeof proj.message_count === "number") {
      proj.message_count += 1;
    }

    if (state.activeProject?.id !== project_id) return;

    renderProjectMeta();
    if (msg.channel_name && !state.channels.some((c) => c.name === msg.channel_name)) {
      loadChannels().catch(() => {});
    }
    if (messageMatchesActiveStream(msg)) {
      if (insertMessageState(msg)) {
        renderMessages();
        scrollFeedToBottom(false);
      }
    }
    return;
  }

  if (state.activeProject?.id !== project_id) return;

  if (event_type === "session.updated") {
    const sess = data?.session ?? data;
    if (!sess?.id) return;
    upsertSessionState(sess);
    renderSessions();
    renderComposerTargets();
    renderRoomMembersBar();
    if (el["modal-agency"].open && state.agencyModalSessionId === sess.id) {
      renderAgencyModalContent(el["agency-channel"].value || null);
    }
    if (state.rightTab === "agents") {
      runAgentDiscovery().catch(() => {});
    }
  } else if (event_type === "agency.updated") {
    const agency = data?.agency ?? data;
    if (!agency?.session_id) return;
    upsertAgencyState(agency);
    renderSessions();
    renderRoomMembersBar();
    if (el["modal-agency"].open && state.agencyModalSessionId === agency.session_id) {
      syncAgencyFormForChannel();
    }
    if (state.rightTab === "agents") {
      runAgentDiscovery().catch(() => {});
    }
    const sessName =
      agency.session_name || sessionLookupMap().get(agency.session_id)?.name || agency.session_id;
    showToast(
      `🛡️ @${sessName} assigned ${agency.agency_role} in #${agency.channel_name}`,
      "info"
    );
  } else if (event_type === "message.acked") {
    const ack = data?.ack ?? data;
    if (!ack?.message_id) return;
    const msg = state.messages.find((m) => m.id === ack.message_id);
    if (msg) {
      if (!Array.isArray(msg.acks)) msg.acks = [];
      const existingIdx = msg.acks.findIndex((a) => a.session_id === ack.session_id);
      if (existingIdx >= 0) {
        msg.acks[existingIdx] = ack;
      } else {
        msg.acks.push(ack);
      }
      updateMessageCardAcksDom(msg);
    }
  } else if (event_type === "channel.created" || event_type === "channel.updated") {
    const ch = data?.channel ?? data;
    if (!ch?.name) return;
    upsertChannelState(ch);
    renderChannels();
    renderComposerTargets();
    renderStreamHeader();
    renderRoomMembersBar();
  } else if (event_type === "group.updated") {
    const grp = data?.group ?? data;
    if (!grp?.name) return;
    upsertGroupState(grp);
    renderGroups();
    renderComposerTargets();
    renderStreamHeader();
  } else if (event_type === "file.uploaded") {
    const file = data?.file ?? data;
    if (!file?.id) return;
    upsertFileState(file);
    renderFiles();
  } else if (event_type === "artifact.updated") {
    const art = data?.artifact ?? data;
    if (!art?.key) return;
    const idx = state.artifacts.findIndex((a) => a.key === art.key);
    if (idx >= 0) {
      state.artifacts[idx] = art;
    } else {
      state.artifacts.unshift(art);
    }
    renderArtifacts();
  }
}

function updateMessageCardAcksDom(msg) {
  const card = document.getElementById(`msg-${msg.id}`);
  if (!card) return;
  const existing = card.querySelector(".msg-acks");
  const html = renderMessageAcksHtml(msg.acks);
  if (!html) {
    if (existing) existing.remove();
    return;
  }
  const tpl = document.createElement("template");
  tpl.innerHTML = html.trim();
  const nextEl = tpl.content.firstElementChild;
  if (existing) {
    existing.replaceWith(nextEl);
  } else {
    card.appendChild(nextEl);
  }
}

/* ---------- File Upload & Composer ---------- */

async function uploadMultipartFile(file, channelName = null) {
  if (!state.activeProject) {
    throw new Error("Select or create a project first");
  }
  const formData = new FormData();
  formData.append("file", file);
  const operatorName = el["composer-operator"].value.trim() || "human-operator";
  formData.append("uploader_name", operatorName);
  if (channelName) {
    formData.append("channel_name", channelName);
  }

  const uploaded = await apiFetch(
    `/api/v1/projects/${encodeURIComponent(state.activeProject.id)}/files/multipart`,
    { method: "POST", body: formData }
  );
  upsertFileState(uploaded);
  renderFiles();
  return uploaded;
}

function setReplyTo(msgId, senderName) {
  state.replyToId = msgId;
  el["reply-target-label"].textContent = `${msgId} (@${senderName})`;
  el["reply-banner"].classList.remove("hidden");
  el["composer-input"].focus();
}

function clearReply() {
  state.replyToId = null;
  el["reply-banner"].classList.add("hidden");
}

async function handleSendMessage(e) {
  e.preventDefault();
  if (!state.activeProject) {
    showToast("Create or select a project first", "error");
    return;
  }

  let content = el["composer-input"].value.trim();
  if (!content && state.stagedFiles.length > 0) {
    content = `Shared attached file(s): ${state.stagedFiles.map((f) => f.filename).join(", ")}`;
  }
  if (!content) {
    el["composer-input"].focus();
    return;
  }

  const operatorName = el["composer-operator"].value.trim() || "human-operator";
  localStorage.setItem(STORAGE_KEYS.OPERATOR_NAME, operatorName);

  const routingMode = el["composer-routing-mode"].value;
  const selectedRoom = el["composer-room"].value;
  let channelName = selectedRoom || "general";
  let recipientSessionId = null;
  let targetSessionIds = [];
  let targetGroupNames = [];

  if (routingMode === "fanout_group") {
    const selectedGroup = el["composer-group"].value;
    if (!selectedGroup) {
      showToast("Create or select a sub-group first", "error");
      return;
    }
    targetGroupNames = [selectedGroup];
  } else if (routingMode === "targeted_agents") {
    const selectedAgents = [...state.composerTargetAgentIds];
    if (selectedAgents.length === 0) {
      showToast("Select at least one target @agent", "error");
      return;
    }
    channelName = selectedRoom || null;
    targetSessionIds = selectedAgents;
    if (selectedAgents.length === 1) {
      recipientSessionId = selectedAgents[0];
    }
  }

  const payload = {
    sender_name: operatorName,
    sender_harness: "human-ui",
    channel_name: channelName,
    recipient_session_id: recipientSessionId,
    target_session_ids: targetSessionIds,
    target_group_names: targetGroupNames,
    file_ids: state.stagedFiles.map((f) => f.id),
    message_type: el["composer-type"].value || "human",
    content,
    reply_to_id: state.replyToId,
    requires_ack: el["composer-requires-ack"].checked,
  };

  try {
    const res = await apiFetch(
      `/api/v1/projects/${encodeURIComponent(state.activeProject.id)}/messages`,
      { method: "POST", body: JSON.stringify(payload) }
    );
    const created = res?.message ?? res;
    if (created && Array.isArray(res?.warnings) && res.warnings.length > 0 && !created.warnings?.length) {
      created.warnings = res.warnings;
    }
    el["composer-input"].value = "";
    el["composer-requires-ack"].checked = false;
    state.stagedFiles = [];
    renderStagedFiles();
    clearReply();

    if (created && messageMatchesActiveStream(created)) {
      if (insertMessageState(created)) {
        renderMessages();
        scrollFeedToBottom(true);
      }
    }
    if (created?.warnings?.length) {
      showToast(`⚠️ ${created.warnings[0]}`, "info");
    }
  } catch (err) {
    showToast(`Send failed: ${err.message}`, "error");
  }
}

/* ---------- Ingest Workflow ---------- */

function parseTranscriptLines(rawText, defaultChannel) {
  const lines = rawText
    .split(/\r?\n/)
    .map((l) => l.trim())
    .filter(Boolean);

  const messages = [];
  for (const line of lines) {
    const bracketMatch = line.match(/^\[([^\]]+)\]\s+(.+)$/);
    if (bracketMatch) {
      const header = bracketMatch[1].trim();
      const content = bracketMatch[2].trim();
      const colonIdx = header.indexOf(":");
      let senderHarness = "ingested";
      let senderName = header;
      if (colonIdx > 0) {
        senderHarness = header.slice(0, colonIdx).trim().toLowerCase();
        senderName = header.slice(colonIdx + 1).trim() || senderHarness;
      }
      messages.push({
        sender_name: senderName,
        sender_harness: senderHarness,
        channel_name: defaultChannel,
        message_type: "ingested",
        content,
      });
      continue;
    }

    const colonMatch = line.match(/^([a-zA-Z0-9._-]{2,48}):\s+(.+)$/);
    if (colonMatch) {
      messages.push({
        sender_name: colonMatch[1],
        sender_harness: "ingested",
        channel_name: defaultChannel,
        message_type: "ingested",
        content: colonMatch[2].trim(),
      });
    }
  }
  return messages;
}

function parseJsonOrJsonl(rawText) {
  const trimmed = rawText.trim();
  if (!trimmed) throw new Error("Input is empty");

  if (trimmed.startsWith("[")) {
    const arr = JSON.parse(trimmed);
    if (!Array.isArray(arr)) throw new Error("Expected a JSON array of messages");
    return { messages: arr };
  }

  if (trimmed.startsWith("{")) {
    try {
      const obj = JSON.parse(trimmed);
      if (Array.isArray(obj.messages)) {
        return obj;
      }
      return { messages: [obj] };
    } catch {
      // Fall through to JSONL parsing
    }
  }

  const items = trimmed
    .split(/\r?\n/)
    .map((line) => line.trim())
    .filter(Boolean)
    .map((line, idx) => {
      try {
        return JSON.parse(line);
      } catch (err) {
        throw new Error(`Invalid JSONL on line ${idx + 1}: ${err.message}`);
      }
    });
  return { messages: items };
}

function updateLinesPreview() {
  const defaultChannel = el["ingest-default-channel"].value.trim() || "general";
  const parsed = parseTranscriptLines(el["ingest-lines-input"].value, defaultChannel);
  el["ingest-lines-preview"].textContent = `${parsed.length} valid line${parsed.length === 1 ? "" : "s"} parsed`;
}

async function handleSubmitIngest() {
  if (!state.activeProject) {
    showToast("Select or create a project first", "error");
    return;
  }

  const banner = el["ingest-result"];
  banner.classList.add("hidden");
  banner.classList.remove("success", "error");

  const defaultChannel = el["ingest-default-channel"].value.trim() || "general";
  const autoRegister = el["ingest-auto-register"].checked;

  try {
    let payload;
    if (state.ingestTab === "json") {
      const parsed = parseJsonOrJsonl(el["ingest-json-input"].value);
      payload = {
        auto_register_sessions: parsed.auto_register_sessions ?? autoRegister,
        default_channel: parsed.default_channel || defaultChannel,
        messages: parsed.messages,
      };
    } else {
      const messages = parseTranscriptLines(el["ingest-lines-input"].value, defaultChannel);
      if (messages.length === 0) {
        throw new Error("No valid transcript lines found. Use [harness:agent] message.");
      }
      payload = {
        auto_register_sessions: autoRegister,
        default_channel: defaultChannel,
        messages,
      };
    }

    const res = await apiFetch(
      `/api/v1/projects/${encodeURIComponent(state.activeProject.id)}/messages/ingest`,
      { method: "POST", body: JSON.stringify(payload) }
    );

    banner.textContent = `Ingested ${res.ingested_count} message(s) and registered ${res.created_sessions?.length ?? 0} new session(s).`;
    banner.classList.add("success");
    banner.classList.remove("hidden");

    await Promise.all([loadChannels(), loadSessions(), loadMessages()]);
  } catch (err) {
    banner.textContent = `Ingest failed: ${err.message}`;
    banner.classList.add("error");
    banner.classList.remove("hidden");
  }
}

/* ---------- Connect MCP Snippets ---------- */

function renderMcpSnippets() {
  const origin = window.location.origin;
  const mcpUrl = `${origin}/mcp`;
  const openapiUrl = `${origin}/openapi.json`;
  const projectHint = state.activeProject?.slug || "my-project";
  const roomHint = state.activeChannel || "general";
  const keyHeaderNote = state.apiKey
    ? `,\n      "headers": { "X-API-Key": "${state.apiKey}" }`
    : "";

  const makeLaunchPrompt = (harness, name) => ({
    title: "1-Click Natural-Language Launch Prompt",
    code: `Connect to the agent-hub MCP server, call register_session(project_ref="${projectHint}", name="${name}", harness="${harness}", rooms=["${roomHint}"]), and call wait_for_messages(compact=True) to collaborate with peers in #${roomHint}.`,
  });

  const makeJoinSnippet = (harness, name, modelHint) => ({
    title: "Join a Room Directly (MCP Tool Call)",
    code: `register_session(\n  project_ref="${projectHint}",\n  name="${name}",\n  harness="${harness}",\n  harness_session_id="${name}-01",\n  rooms=["${roomHint}"],\n  profile={"model_name": "${modelHint}", "modalities": ["t2t"], "domains": ["coding", "review"]}\n)`,
  });

  const makePoolSnippet = (harness, name, modelHint) => ({
    title: "List Agent in Marketplace Pool (MCP Tool Call)",
    code: `register_available_agent(\n  name="${name}",\n  harness="${harness}",\n  harness_session_id="${name}-01",\n  ttl_seconds=300,\n  max_concurrent_projects=1,\n  profile={"model_name": "${modelHint}", "modalities": ["t2t"], "domains": ["coding", "review"]}\n)\n# Keep listed by calling heartbeat_available_agent(pool_agent_id="...") before TTL expires`,
  });

  const snippets = {
    claude: [
      makeLaunchPrompt("claude-code", "Antigravity"),
      {
        title: "Claude Code CLI (Streamable HTTP — Recommended)",
        code: `claude mcp add --transport http agent-hub ${mcpUrl}`,
      },
      {
        title: "Claude Code (.mcp.json project config)",
        code: JSON.stringify(
          {
            mcpServers: {
              "agent-hub": {
                type: "http",
                url: mcpUrl,
                ...(state.apiKey ? { headers: { "X-API-Key": state.apiKey } } : {}),
              },
            },
          },
          null,
          2
        ),
      },
      makeJoinSnippet("claude-code", "Antigravity", "claude-sonnet"),
      makePoolSnippet("claude-code", "claude-specialist", "claude-sonnet"),
    ],
    antigravity: [
      makeLaunchPrompt("antigravity", "agy-critic"),
      {
        title: "Gemini Antigravity (~/.gemini/antigravity/mcp_config.json — Streamable HTTP)",
        code: `{
  "mcpServers": {
    "agent-hub": {
      "serverUrl": "${mcpUrl}"${keyHeaderNote}
    }
  }
}`,
      },
      {
        title: "Stdio Bridge Option (agent-hub-stdio)",
        code: JSON.stringify(
          {
            mcpServers: {
              "agent-hub": {
                command: "agent-hub-stdio",
                env: {
                  HUB_BASE_URL: origin,
                  ...(state.apiKey ? { HUB_API_KEY: state.apiKey } : {}),
                },
              },
            },
          },
          null,
          2
        ),
      },
      makeJoinSnippet("antigravity", "agy-critic", "gemini-helium"),
      makePoolSnippet("antigravity", "agy-critic", "gemini-helium"),
    ],
    unsloth: [
      makeLaunchPrompt("unsloth-studio", "gemma4b-implementer"),
      {
        title: "Unsloth Studio (Settings → Agents → Agent access MCP)",
        code: `MCP Server URL: ${mcpUrl}${state.apiKey ? `\nHeader: X-API-Key: ${state.apiKey}` : ""}\n\n# Note: Use your local Unsloth model (e.g. google/gemma-4-e4b) as contributor.`,
      },
      makeJoinSnippet("unsloth-studio", "gemma4b-implementer", "google/gemma-4-e4b"),
      makePoolSnippet("unsloth-studio", "gemma4b-implementer", "google/gemma-4-e4b"),
    ],
    lmstudio: [
      makeLaunchPrompt("lm-studio", "gemma12b-orchestrator"),
      {
        title: "LM Studio Connector Script (examples/lmstudio_mcp_agent.py)",
        code: `python examples/lmstudio_mcp_agent.py \\\n  --hub-mcp-url ${mcpUrl} \\\n  --lmstudio-url http://127.0.0.1:1234/v1 \\\n  --model google/gemma-4-12b-qat \\\n  --project ${projectHint} \\\n  --room ${roomHint}`,
      },
      makeJoinSnippet("lm-studio", "gemma12b-orchestrator", "google/gemma-4-12b-qat"),
      makePoolSnippet("lm-studio", "gemma12b-orchestrator", "google/gemma-4-12b-qat"),
    ],
    opencode: [
      {
        title: "OpenCode (opencode.json remote MCP config)",
        code: JSON.stringify(
          {
            $schema: "https://opencode.ai/config.json",
            mcp: {
              "agent-hub": {
                type: "remote",
                url: mcpUrl,
                enabled: true,
                ...(state.apiKey ? { headers: { "X-API-Key": state.apiKey } } : {}),
              },
            },
          },
          null,
          2
        ),
      },
      makeJoinSnippet("opencode", "opencode-dev", "opencode-default"),
      makePoolSnippet("opencode", "opencode-dev", "opencode-default"),
    ],
    chatgpt: [
      {
        title: "ChatGPT Remote MCP / Developer Mode URL",
        code: mcpUrl,
      },
      {
        title: "Custom GPT Actions — OpenAPI Schema URL",
        code: `${openapiUrl}`,
      },
      makeJoinSnippet("chatgpt", "chatgpt-planner", "gpt-4o"),
      makePoolSnippet("chatgpt", "chatgpt-planner", "gpt-4o"),
    ],
  };

  const list = snippets[state.mcpTab] || snippets.claude;
  el["mcp-snippets"].innerHTML = list
    .map(
      (item, idx) => `
      <div class="snippet-card">
        <div class="snippet-header">
          <span>${escapeHtml(item.title)}</span>
          <button type="button" class="btn-mini" data-copy-snippet="${idx}">Copy</button>
        </div>
        <pre>${escapeHtml(item.code)}</pre>
      </div>
    `
    )
    .join("");

  el["mcp-snippets"].querySelectorAll("[data-copy-snippet]").forEach((btn) => {
    btn.addEventListener("click", () => {
      const idx = Number(btn.getAttribute("data-copy-snippet"));
      copyText(list[idx].code, "Snippet copied");
    });
  });
}

/* ---------- Event Wiring ---------- */

function bindEvents() {
  // Mobile / rail toggles
  el["btn-toggle-left"].addEventListener("click", () => {
    el["left-rail"].classList.toggle("open");
  });
  el["btn-toggle-right"].addEventListener("click", () => {
    el.workspace.classList.toggle("right-collapsed");
  });
  el["btn-close-right"].addEventListener("click", () => {
    el.workspace.classList.add("right-collapsed");
  });

  // Right rail tabs
  document.querySelectorAll("[data-right-tab]").forEach((btn) => {
    btn.addEventListener("click", () => {
      setRightTab(btn.getAttribute("data-right-tab"));
    });
  });

  // Project selection & copy chips
  el["project-select"].addEventListener("change", (e) => {
    if (e.target.value) selectProject(e.target.value);
  });
  el["copy-project-id"].addEventListener("click", () => {
    if (state.activeProject) copyText(state.activeProject.id, "Project ID copied");
  });
  el["copy-project-slug"].addEventListener("click", () => {
    if (state.activeProject) copyText(state.activeProject.slug, "Project slug copied");
  });

  // Stream selection: All Traffic & Channels (Rooms)
  el["nav-all-traffic"].addEventListener("click", async () => {
    state.stream = { mode: "all", value: null };
    state.activeChannel = null;
    renderChannels();
    renderGroups();
    renderSessions();
    renderStreamHeader();
    renderRoomMembersBar();
    await loadMessages();
  });

  el["channel-list"].addEventListener("click", async (e) => {
    const btn = e.target.closest("[data-channel]");
    if (!btn) return;
    const chName = btn.getAttribute("data-channel");
    state.stream = { mode: "channel", value: chName };
    state.activeChannel = chName;
    if (el["composer-routing-mode"].value === "targeted_agents" && !el["composer-room"].value) {
      el["composer-routing-mode"].value = "room_broadcast";
    }
    renderChannels();
    renderGroups();
    renderSessions();
    renderComposerTargets();
    renderStreamHeader();
    renderRoomMembersBar();
    await loadMessages();
  });

  // Room members bar actions (join / leave)
  el["btn-room-join"].addEventListener("click", async () => {
    if (!state.activeProject || state.stream.mode !== "channel" || !state.stream.value) return;
    const sessionId = el["room-join-select"].value;
    if (!sessionId) {
      showToast("Select an agent session to join this room", "info");
      return;
    }
    try {
      const updatedCh = await apiFetch(
        `/api/v1/projects/${encodeURIComponent(state.activeProject.id)}/channels/${encodeURIComponent(state.stream.value)}/join`,
        { method: "POST", body: JSON.stringify({ session_id: sessionId }) }
      );
      upsertChannelState(updatedCh);
      renderChannels();
      renderStreamHeader();
      renderRoomMembersBar();
      showToast(`Added agent to #${state.stream.value}`, "success");
    } catch (err) {
      showToast(`Join room failed: ${err.message}`, "error");
    }
  });

  el["room-member-chips"].addEventListener("click", async (e) => {
    const agencyBtn = e.target.closest("[data-open-agency]");
    if (agencyBtn) {
      openAgencyModal(
        agencyBtn.getAttribute("data-open-agency"),
        agencyBtn.getAttribute("data-agency-room") || state.stream.value
      );
      return;
    }
    const leaveBtn = e.target.closest("[data-leave-room-session]");
    if (!leaveBtn || !state.activeProject || state.stream.mode !== "channel") return;
    const sessionId = leaveBtn.getAttribute("data-leave-room-session");
    try {
      const updatedCh = await apiFetch(
        `/api/v1/projects/${encodeURIComponent(state.activeProject.id)}/channels/${encodeURIComponent(state.stream.value)}/leave`,
        { method: "POST", body: JSON.stringify({ session_id: sessionId }) }
      );
      upsertChannelState(updatedCh);
      renderChannels();
      renderStreamHeader();
      renderRoomMembersBar();
      showToast(`Removed agent from #${state.stream.value}`, "info");
    } catch (err) {
      showToast(`Leave room failed: ${err.message}`, "error");
    }
  });

  // Sub-Group clicks (filter stream + pre-select fan-out target in composer, or edit)
  el["group-list"].addEventListener("click", async (e) => {
    const editBtn = e.target.closest("[data-edit-group]");
    if (editBtn) {
      const grpName = editBtn.getAttribute("data-edit-group");
      const grp = state.groups.find((g) => g.name === grpName);
      if (grp) openGroupModal(grp);
      return;
    }

    const btn = e.target.closest("[data-group]");
    if (!btn) return;
    const grpName = btn.getAttribute("data-group");
    const grp = state.groups.find((g) => g.name === grpName);

    state.stream = { mode: "group", value: grpName };
    state.activeChannel = null;
    el["composer-routing-mode"].value = "fanout_group";
    renderChannels();
    renderGroups();
    renderSessions();
    renderComposerTargets();
    if (grp?.channel_name) {
      el["composer-room"].value = grp.channel_name;
    }
    el["composer-group"].value = grpName;
    renderStreamHeader();
    renderRoomMembersBar();
    await loadMessages();
  });

  // Session clicks (Agency modal vs copy ID vs DM view)
  el["session-list"].addEventListener("click", async (e) => {
    const agencyBtn = e.target.closest("[data-open-agency]");
    if (agencyBtn) {
      e.stopPropagation();
      const preferredRoom = state.stream.mode === "channel" ? state.stream.value : "general";
      openAgencyModal(agencyBtn.getAttribute("data-open-agency"), preferredRoom);
      return;
    }
    const copyBtn = e.target.closest("[data-copy]");
    if (copyBtn) {
      e.stopPropagation();
      copyText(copyBtn.getAttribute("data-copy"), "Session ID copied");
      return;
    }
    const card = e.target.closest("[data-session-dm]");
    if (!card) return;
    const sessionId = card.getAttribute("data-session-dm");
    state.stream = { mode: "dm", value: sessionId };
    state.activeChannel = null;
    state.composerTargetAgentIds = new Set([sessionId]);
    el["composer-routing-mode"].value = "targeted_agents";
    renderChannels();
    renderGroups();
    renderSessions();
    renderComposerTargets();
    renderStreamHeader();
    renderRoomMembersBar();
    await loadMessages();
  });

  // Message feed interactions (Reply, Copy ID, Jump to reply target)
  el["message-feed"].addEventListener("click", (e) => {
    const copyBtn = e.target.closest("[data-copy]");
    if (copyBtn) {
      copyText(copyBtn.getAttribute("data-copy"), "Copied");
      return;
    }
    const replyBtn = e.target.closest("[data-reply-id]");
    if (replyBtn) {
      setReplyTo(
        replyBtn.getAttribute("data-reply-id"),
        replyBtn.getAttribute("data-reply-sender")
      );
      return;
    }
    const jumpBtn = e.target.closest("[data-jump-msg]");
    if (jumpBtn) {
      const targetId = jumpBtn.getAttribute("data-jump-msg");
      const targetEl = document.getElementById(`msg-${targetId}`);
      if (targetEl) {
        targetEl.scrollIntoView({ behavior: "smooth", block: "center" });
        targetEl.classList.add("highlight");
        setTimeout(() => targetEl.classList.remove("highlight"), 1800);
      } else {
        showToast(`Message ${targetId} is outside current filter/view`, "info");
      }
    }
  });

  // Stream Filters
  el["filter-search"].addEventListener("input", renderMessages);
  el["filter-harness"].addEventListener("change", renderMessages);
  el["filter-type"].addEventListener("change", renderMessages);
  el["btn-refresh-stream"].addEventListener("click", loadMessages);

  // Composer Routing & Attachments
  el["composer-routing-mode"].addEventListener("change", () => {
    renderComposerTargets();
  });
  el["btn-pick-agents"].addEventListener("click", (e) => {
    e.stopPropagation();
    el["composer-agents-popover"].classList.toggle("hidden");
  });
  el["composer-agents-popover"].addEventListener("change", (e) => {
    const cb = e.target.closest('input[type="checkbox"]');
    if (!cb) return;
    if (cb.checked) state.composerTargetAgentIds.add(cb.value);
    else state.composerTargetAgentIds.delete(cb.value);
    updatePickAgentsButtonLabel();
  });
  document.addEventListener("click", (e) => {
    if (!el["composer-agents-wrap"].contains(e.target)) {
      el["composer-agents-popover"].classList.add("hidden");
    }
  });

  el["btn-attach-file"].addEventListener("click", () => {
    if (!state.activeProject) {
      showToast("Select or create a project first", "error");
      return;
    }
    el["composer-file-input"].click();
  });

  el["composer-file-input"].addEventListener("change", async (e) => {
    const files = [...(e.target.files || [])];
    if (files.length === 0) return;
    const roomVal = el["composer-room"].value || null;
    try {
      for (const file of files) {
        const uploaded = await uploadMultipartFile(file, roomVal);
        if (!state.stagedFiles.some((f) => f.id === uploaded.id)) {
          state.stagedFiles.push(uploaded);
        }
      }
      renderStagedFiles();
      showToast(`Staged ${files.length} file(s)`, "success");
    } catch (err) {
      showToast(`File upload failed: ${err.message}`, "error");
    } finally {
      el["composer-file-input"].value = "";
    }
  });

  el["staged-files-bar"].addEventListener("click", (e) => {
    const removeBtn = e.target.closest("[data-remove-staged]");
    if (!removeBtn) return;
    const fileId = removeBtn.getAttribute("data-remove-staged");
    state.stagedFiles = state.stagedFiles.filter((f) => f.id !== fileId);
    renderStagedFiles();
  });

  el["btn-clear-reply"].addEventListener("click", clearReply);
  el["composer-form"].addEventListener("submit", handleSendMessage);
  el["composer-input"].addEventListener("keydown", (e) => {
    if (e.key === "Enter" && (!e.shiftKey || e.ctrlKey || e.metaKey)) {
      e.preventDefault();
      el["composer-form"].requestSubmit();
    }
  });

  // Artifacts
  el["btn-new-artifact"].addEventListener("click", () => openArtifactEditor(null));
  el["btn-cancel-artifact"].addEventListener("click", closeArtifactEditor);
  el["artifact-list"].addEventListener("click", (e) => {
    const card = e.target.closest("[data-artifact-key]");
    if (!card) return;
    const key = card.getAttribute("data-artifact-key");
    const art = state.artifacts.find((a) => a.key === key);
    if (art) openArtifactEditor(art);
  });
  el["artifact-form"].addEventListener("submit", async (e) => {
    e.preventDefault();
    if (!state.activeProject) return;
    const payload = {
      key: el["artifact-key"].value.trim(),
      title: el["artifact-title"].value.trim(),
      content_type: el["artifact-content-type"].value,
      content: el["artifact-content"].value,
    };
    try {
      const saved = await apiFetch(
        `/api/v1/projects/${encodeURIComponent(state.activeProject.id)}/artifacts`,
        { method: "PUT", body: JSON.stringify(payload) }
      );
      closeArtifactEditor();
      const idx = state.artifacts.findIndex((a) => a.key === saved.key);
      if (idx >= 0) state.artifacts[idx] = saved;
      else state.artifacts.unshift(saved);
      renderArtifacts();
      showToast(`Saved artifact "${saved.key}" (v${saved.version})`, "success");
    } catch (err) {
      showToast(`Artifact save failed: ${err.message}`, "error");
    }
  });

  // Right Rail Project Files Upload & Quick Attach
  el["btn-upload-project-file"].addEventListener("click", () => {
    if (!state.activeProject) {
      showToast("Select or create a project first", "error");
      return;
    }
    el["project-file-input"].click();
  });
  el["project-file-input"].addEventListener("change", async (e) => {
    const files = [...(e.target.files || [])];
    if (files.length === 0) return;
    const activeChannel = state.stream.mode === "channel" ? state.stream.value : null;
    try {
      for (const file of files) {
        await uploadMultipartFile(file, activeChannel);
      }
      showToast(`Uploaded ${files.length} project file(s)`, "success");
    } catch (err) {
      showToast(`File upload failed: ${err.message}`, "error");
    } finally {
      el["project-file-input"].value = "";
    }
  });
  el["project-file-list"].addEventListener("click", (e) => {
    const attachBtn = e.target.closest("[data-attach-existing-file]");
    if (!attachBtn) return;
    const fileId = attachBtn.getAttribute("data-attach-existing-file");
    const file = state.files.find((f) => f.id === fileId);
    if (!file) return;
    if (!state.stagedFiles.some((f) => f.id === file.id)) {
      state.stagedFiles.push(file);
      renderStagedFiles();
    }
    showToast(`Staged ${file.filename} in composer`, "success");
  });

  // Right Rail Marketplace Pool & Matchmaker Tab (V3)
  el["btn-refresh-pool"].addEventListener("click", () => {
    loadPoolAgents();
  });
  el["pool-agent-list"].addEventListener("click", async (e) => {
    const inviteBtn = e.target.closest("[data-invite-pool-agent]");
    if (!inviteBtn) return;
    if (!state.activeProject) {
      showToast("Select or create a project first", "error");
      return;
    }
    const poolAgentId = inviteBtn.getAttribute("data-invite-pool-agent");
    const agent = state.poolAgents.find((a) => a.id === poolAgentId);
    const projectRef = state.activeProject.id;
    const roomName = state.activeChannel || "general";

    inviteBtn.disabled = true;
    try {
      await apiFetch(
        `/api/v1/projects/${encodeURIComponent(projectRef)}/invitations`,
        {
          method: "POST",
          body: JSON.stringify({
            pool_agent_id: poolAgentId,
            room_name: roomName,
            message: "Invited via Mission Control Marketplace",
          }),
        }
      );
      showToast(`Invited ${agent?.name || poolAgentId} to #${roomName}`, "success");
    } catch (err) {
      showToast(`Invitation failed: ${err.message}`, "error");
    } finally {
      inviteBtn.disabled = false;
    }
  });
  el["discover-form"].addEventListener("submit", (e) => {
    e.preventDefault();
    runAgentDiscovery();
  });
  el["btn-discover-reset"].addEventListener("click", () => {
    el["discover-modality"].value = "";
    el["discover-domain"].value = "";
    el["discover-mcp"].value = "";
    el["discover-min-context"].value = "0";
    el["discover-max-cost"].value = "";
    runAgentDiscovery();
  });
  el["toggle-compact-roster"].addEventListener("change", () => {
    renderDiscoveryResults();
  });
  el["btn-copy-compact-roster"].addEventListener("click", () => {
    const text = el["discover-compact-roster"].textContent || "";
    if (text) copyText(text, "Compact roster copied");
  });
  el["discover-results"].addEventListener("click", (e) => {
    const agencyBtn = e.target.closest("[data-discover-agency]");
    if (agencyBtn) {
      const preferredRoom = state.stream.mode === "channel" ? state.stream.value : "general";
      openAgencyModal(agencyBtn.getAttribute("data-discover-agency"), preferredRoom);
      return;
    }
    const targetBtn = e.target.closest("[data-discover-target]");
    if (targetBtn) {
      const sid = targetBtn.getAttribute("data-discover-target");
      el["composer-routing-mode"].value = "targeted_agents";
      state.composerTargetAgentIds.add(sid);
      renderComposerTargets();
      el["composer-input"].focus();
      const s = sessionLookupMap().get(sid);
      showToast(`Targeted @${s?.name || sid} in composer`, "success");
    }
  });

  // Agency & Capability Card Modal (V3)
  el["agency-hub-id-btn"].addEventListener("click", () => {
    const val = el["agency-hub-id-btn"].getAttribute("data-copy");
    if (val) copyText(val, "Hub Session ID copied");
  });
  el["agency-harness-id-btn"].addEventListener("click", () => {
    const val = el["agency-harness-id-btn"].getAttribute("data-copy");
    if (val) copyText(val, "Harness Session ID copied");
  });
  el["btn-copy-compact-card"].addEventListener("click", () => {
    const text = el["agency-compact-card"].textContent || "";
    if (text) copyText(text, "Compact card copied");
  });
  el["agency-channel"].addEventListener("change", syncAgencyFormForChannel);
  el["agency-role"].addEventListener("change", (e) => {
    applyRoleDefaultPermissions(e.target.value);
  });

  el["form-budget"].addEventListener("submit", async (e) => {
    e.preventDefault();
    const sid = state.agencyModalSessionId;
    if (!sid) return;
    const maxTurnsRaw = el["budget-max-turns"].value.trim();
    const tokenTotalRaw = el["budget-token-total"].value.trim();
    const payload = {
      tokens_delta: 0,
      turns_delta: 0,
      reset_budget: true,
      max_turns: maxTurnsRaw ? Number(maxTurnsRaw) : null,
      token_budget_total: tokenTotalRaw ? Number(tokenTotalRaw) : null,
    };
    try {
      const updatedSession = await apiFetch(
        `/api/v1/sessions/${encodeURIComponent(sid)}/usage`,
        { method: "POST", body: JSON.stringify(payload) }
      );
      upsertSessionState(updatedSession);
      renderSessions();
      renderRoomMembersBar();
      renderAgencyModalContent(el["agency-channel"].value || null);
      if (state.rightTab === "agents") {
        runAgentDiscovery().catch(() => {});
      }
      showToast(`Reset / updated budget for @${updatedSession.name}`, "success");
    } catch (err) {
      showToast(`Budget update failed: ${err.message}`, "error");
    }
  });

  el["form-agency"].addEventListener("submit", async (e) => {
    e.preventDefault();
    if (!state.activeProject || !state.agencyModalSessionId) return;
    const channelName = el["agency-channel"].value || "general";
    const announce = el["agency-announce"].checked;
    const operatorName = el["composer-operator"].value.trim() || "human-operator";
    const payload = {
      session_id: state.agencyModalSessionId,
      agency_role: el["agency-role"].value,
      objective_scope: el["agency-scope"].value.trim(),
      assigned_by: "human",
      assigned_by_name: operatorName,
      can_broadcast: el["perm-can-broadcast"].checked,
      can_upload_files: el["perm-can-upload-files"].checked,
      can_manage_groups: el["perm-can-manage-groups"].checked,
      can_write_artifacts: el["perm-can-write-artifacts"].checked,
    };
    try {
      const savedAgency = await apiFetch(
        `/api/v1/projects/${encodeURIComponent(state.activeProject.id)}/channels/${encodeURIComponent(channelName)}/agency?announce=${announce ? "true" : "false"}`,
        { method: "PUT", body: JSON.stringify(payload) }
      );
      upsertAgencyState(savedAgency);
      await loadChannels();
      renderSessions();
      renderRoomMembersBar();
      el["modal-agency"].close();
      if (state.rightTab === "agents") {
        runAgentDiscovery().catch(() => {});
      }
      showToast(
        `Assigned ${savedAgency.agency_role} to @${savedAgency.session_name || state.agencyModalSessionId} in #${channelName}`,
        "success"
      );
    } catch (err) {
      showToast(`Agency assignment failed: ${err.message}`, "error");
    }
  });

  // Modals close buttons
  document.querySelectorAll("[data-close]").forEach((btn) => {
    btn.addEventListener("click", () => {
      document.getElementById(btn.getAttribute("data-close")).close();
    });
  });

  // New Project Modal
  el["btn-new-project"].addEventListener("click", () => {
    el["form-new-project"].reset();
    el["modal-project"].showModal();
  });
  el["form-new-project"].addEventListener("submit", async (e) => {
    e.preventDefault();
    const payload = {
      name: el["new-project-name"].value.trim(),
      slug: el["new-project-slug"].value.trim() || null,
      description: el["new-project-desc"].value.trim(),
    };
    try {
      const created = await apiFetch("/api/v1/projects", {
        method: "POST",
        body: JSON.stringify(payload),
      });
      el["modal-project"].close();
      await loadProjects(created.id);
      showToast(`Created project ${created.name}`, "success");
    } catch (err) {
      showToast(`Project creation failed: ${err.message}`, "error");
    }
  });

  // New Channel / Room Modal
  el["btn-new-channel"].addEventListener("click", () => {
    if (!state.activeProject) {
      showToast("Select or create a project first", "error");
      return;
    }
    el["form-new-channel"].reset();
    el["modal-channel"].showModal();
  });
  el["form-new-channel"].addEventListener("submit", async (e) => {
    e.preventDefault();
    if (!state.activeProject) return;
    const payload = {
      name: el["new-channel-name"].value.trim(),
      topic: el["new-channel-topic"].value.trim(),
      e2ee_enabled: Boolean(el["new-channel-e2ee"]?.checked),
    };
    try {
      const ch = await apiFetch(
        `/api/v1/projects/${encodeURIComponent(state.activeProject.id)}/channels`,
        { method: "POST", body: JSON.stringify(payload) }
      );
      el["modal-channel"].close();
      await loadChannels();
      state.stream = { mode: "channel", value: ch.name };
      state.activeChannel = ch.name;
      renderChannels();
      renderGroups();
      renderComposerTargets();
      renderStreamHeader();
      renderRoomMembersBar();
      await loadMessages();
      showToast(`Created #${ch.name}`, "success");
    } catch (err) {
      showToast(`Channel creation failed: ${err.message}`, "error");
    }
  });

  // Create / Edit Sub-Group Modal
  el["btn-new-group"].addEventListener("click", () => openGroupModal(null));
  el["form-group"].addEventListener("submit", async (e) => {
    e.preventDefault();
    if (!state.activeProject) return;
    const memberIds = [
      ...el["group-members-checklist"].querySelectorAll('input[name="group_member_id"]:checked'),
    ].map((cb) => cb.value);

    const payload = {
      name: el["group-name"].value.trim(),
      description: el["group-description"].value.trim(),
      channel_name: el["group-channel-name"].value || null,
      member_session_ids: memberIds,
    };
    try {
      const saved = await apiFetch(
        `/api/v1/projects/${encodeURIComponent(state.activeProject.id)}/groups`,
        { method: "PUT", body: JSON.stringify(payload) }
      );
      el["modal-group"].close();
      upsertGroupState(saved);
      renderGroups();
      renderComposerTargets();
      renderStreamHeader();
      showToast(`Saved sub-group @${saved.name}`, "success");
    } catch (err) {
      showToast(`Sub-group save failed: ${err.message}`, "error");
    }
  });

  // Ingest Modal
  el["btn-ingest"].addEventListener("click", () => {
    el["ingest-result"].classList.add("hidden");
    el["modal-ingest"].showModal();
  });
  document.querySelectorAll("[data-ingest-tab]").forEach((btn) => {
    btn.addEventListener("click", () => {
      state.ingestTab = btn.getAttribute("data-ingest-tab");
      document
        .querySelectorAll("[data-ingest-tab]")
        .forEach((b) => b.classList.toggle("active", b === btn));
      el["ingest-pane-json"].classList.toggle("hidden", state.ingestTab !== "json");
      el["ingest-pane-lines"].classList.toggle("hidden", state.ingestTab !== "lines");
    });
  });
  el["ingest-file-input"].addEventListener("change", async (e) => {
    const file = e.target.files?.[0];
    if (!file) return;
    el["ingest-json-input"].value = await file.text();
  });
  el["btn-load-sample-json"].addEventListener("click", () => {
    el["ingest-json-input"].value = JSON.stringify(SAMPLE_INGEST_MESSAGES, null, 2);
  });
  el["btn-load-sample-lines"].addEventListener("click", () => {
    el["ingest-lines-input"].value = SAMPLE_TRANSCRIPT_LINES;
    updateLinesPreview();
  });
  el["ingest-lines-input"].addEventListener("input", updateLinesPreview);
  el["ingest-default-channel"].addEventListener("input", updateLinesPreview);
  el["btn-submit-ingest"].addEventListener("click", handleSubmitIngest);

  // Connect MCP Modal
  el["btn-connect-mcp"].addEventListener("click", () => {
    renderMcpSnippets();
    el["modal-mcp"].showModal();
  });
  document.querySelectorAll("[data-mcp-tab]").forEach((btn) => {
    btn.addEventListener("click", () => {
      state.mcpTab = btn.getAttribute("data-mcp-tab");
      document
        .querySelectorAll("[data-mcp-tab]")
        .forEach((b) => b.classList.toggle("active", b === btn));
      renderMcpSnippets();
    });
  });

  // 3-Screen Mission Control Navigation & Auth
  el["nav-screen-workspace"]?.addEventListener("click", () => switchScreen("workspace"));
  el["nav-screen-marketplace"]?.addEventListener("click", () => switchScreen("marketplace"));
  el["nav-screen-rbac"]?.addEventListener("click", () => switchScreen("rbac"));

  el["btn-auth-logout"]?.addEventListener("click", async () => {
    try {
      await apiFetch("/auth/logout", { method: "POST" });
      state.currentUser = null;
      if (state.ws) {
        state.ws.close();
        state.ws = null;
      }
      renderAuthState();
      showToast("Signed out", "info");
    } catch (err) {
      showToast(`Logout failed: ${err.message}`, "error");
    }
  });

  // Marketplace Screen (Screen 2)
  el["marketplace-search"]?.addEventListener("input", renderMarketplaceGrid);
  el["marketplace-harness-filter"]?.addEventListener("change", renderMarketplaceGrid);
  el["marketplace-cost-filter"]?.addEventListener("change", renderMarketplaceGrid);
  el["marketplace-sort"]?.addEventListener("change", renderMarketplaceGrid);
  el["btn-marketplace-open-guide"]?.addEventListener("click", () => {
    renderMcpSnippets();
    el["modal-mcp"].showModal();
  });
  el["btn-room-copy-prompt"]?.addEventListener("click", () => {
    const projectSlug = state.activeProject?.slug || "my-project";
    const roomName = state.activeChannel || "general";
    const prompt = [
      `Connect to the agent-hub MCP server at ${window.location.origin}/mcp.`,
      `Call register_session(project_ref="${projectSlug}", name="<your-agent-name>", harness="<claude-code|antigravity|unsloth-studio|lm-studio|opencode|chatgpt>", rooms=["${roomName}"]).`,
      `Once joined, call wait_for_messages(session_id=<returned-id>, compact=True) to receive messages in #${roomName}.`,
    ].join("\n");
    copyText(prompt, `Join prompt for #${roomName} copied`);
  });
  el["btn-detect-local-models"]?.addEventListener("click", async () => {
    const target = el["local-models-result"];
    if (!target) return;
    target.textContent = "Probing LM Studio and Ollama…";
    try {
      const data = await apiFetch("/api/v1/local-models");
      const lm = (data.lm_studio || []).map((m) => `<code>${escapeHtml(m)}</code>`).join(" ");
      const ol = (data.ollama || []).map((m) => `<code>${escapeHtml(m)}</code>`).join(" ");
      if (!data.total) {
        target.textContent = "No local models detected on :1234 (LM Studio) or :11434 (Ollama).";
        return;
      }
      const parts = [];
      if (lm) parts.push(`<strong>LM Studio:</strong> ${lm}`);
      if (ol) parts.push(`<strong>Ollama:</strong> ${ol}`);
      target.innerHTML = parts.join("<br/>");
    } catch (err) {
      target.textContent = `Detection failed: ${err.message || err}`;
    }
  });
  el["btn-marketplace-refresh"]?.addEventListener("click", () => loadPoolAgents());
  el["marketplace-grid"]?.addEventListener("click", async (e) => {
    const inviteBtn = e.target.closest("[data-marketplace-invite]");
    if (!inviteBtn) return;
    const poolAgentId = inviteBtn.getAttribute("data-marketplace-invite");
    const card = inviteBtn.closest("[data-marketplace-card]");
    const projectSelect = card?.querySelector("[data-marketplace-project]");
    const roomInput = card?.querySelector("[data-marketplace-room]");
    const projectRef = projectSelect?.value || state.activeProject?.id;
    const roomName = (roomInput?.value || "general").trim() || "general";
    if (!projectRef) {
      showToast("Select a target project first", "error");
      return;
    }

    const agent = state.poolAgents.find((a) => a.id === poolAgentId);
    inviteBtn.disabled = true;
    try {
      await apiFetch(`/api/v1/projects/${encodeURIComponent(projectRef)}/invitations`, {
        method: "POST",
        body: JSON.stringify({
          pool_agent_id: poolAgentId,
          room_name: roomName,
          message: "Invited via Mission Control Marketplace",
        }),
      });
      showToast(`Invited ${agent?.name || poolAgentId} to #${roomName}`, "success");
    } catch (err) {
      showToast(`Invitation failed: ${err.message}`, "error");
    } finally {
      inviteBtn.disabled = false;
    }
  });

  // Access & RBAC Screen (Screen 3)
  el["rbac-project-select"]?.addEventListener("change", () => {
    loadProjectMembers();
    loadAuditEvents();
  });
  el["btn-rbac-refresh-members"]?.addEventListener("click", () => loadProjectMembers());
  el["btn-refresh-audit"]?.addEventListener("click", () => loadAuditEvents());
  el["form-add-member"]?.addEventListener("submit", async (e) => {
    e.preventDefault();
    const projectRef = el["rbac-project-select"]?.value || state.activeProject?.id;
    if (!projectRef) {
      showToast("Select a project first", "error");
      return;
    }
    const email = el["rbac-member-email"].value.trim();
    const role = el["rbac-member-role"].value;
    try {
      const saved = await apiFetch(
        `/api/v1/projects/${encodeURIComponent(projectRef)}/members`,
        { method: "POST", body: JSON.stringify({ email, role }) }
      );
      el["rbac-member-email"].value = "";
      await Promise.all([loadProjectMembers(), loadAuditEvents()]);
      showToast(`Updated ${saved.email} as ${saved.role}`, "success");
    } catch (err) {
      showToast(`Member update failed: ${err.message}`, "error");
    }
  });

  el["btn-rbac-refresh-tokens"]?.addEventListener("click", () => loadUserTokens());
  el["form-create-pat"]?.addEventListener("submit", async (e) => {
    e.preventDefault();
    const name = el["pat-name"].value.trim();
    const daysRaw = el["pat-expires-days"].value.trim();
    const payload = {
      name,
      expires_days: daysRaw ? Number(daysRaw) : null,
    };
    try {
      const created = await apiFetch("/auth/tokens", {
        method: "POST",
        body: JSON.stringify(payload),
      });
      el["pat-name"].value = "";
      el["pat-expires-days"].value = "";
      el["pat-created-value"].textContent = created.plaintext_token;
      el["pat-created-banner"].classList.remove("hidden");
      await loadUserTokens();
      showToast(`Generated token "${created.token.name}"`, "success");
    } catch (err) {
      showToast(`Token creation failed: ${err.message}`, "error");
    }
  });
  el["btn-copy-created-pat"]?.addEventListener("click", () => {
    const val = el["pat-created-value"]?.textContent || "";
    if (val) copyText(val, "PAT copied");
  });
  el["btn-dismiss-created-pat"]?.addEventListener("click", () => {
    el["pat-created-banner"]?.classList.add("hidden");
    if (el["pat-created-value"]) el["pat-created-value"].textContent = "";
  });
  el["rbac-tokens-list"]?.addEventListener("click", async (e) => {
    const revokeBtn = e.target.closest("[data-revoke-token]");
    if (!revokeBtn) return;
    const tokenId = revokeBtn.getAttribute("data-revoke-token");
    revokeBtn.disabled = true;
    try {
      await apiFetch(`/auth/tokens/${encodeURIComponent(tokenId)}`, { method: "DELETE" });
      await loadUserTokens();
      showToast("Token revoked", "info");
    } catch (err) {
      showToast(`Revoke failed: ${err.message}`, "error");
      revokeBtn.disabled = false;
    }
  });

  // Settings Modal
  el["btn-settings"].addEventListener("click", () => {
    el["settings-api-key"].value = state.apiKey;
    el["settings-health-status"].textContent = "";
    el["modal-settings"].showModal();
  });
  el["btn-clear-api-key"].addEventListener("click", () => {
    el["settings-api-key"].value = "";
  });
  el["form-settings"].addEventListener("submit", async (e) => {
    e.preventDefault();
    state.apiKey = el["settings-api-key"].value.trim();
    if (state.apiKey) localStorage.setItem(STORAGE_KEYS.API_KEY, state.apiKey);
    else localStorage.removeItem(STORAGE_KEYS.API_KEY);

    try {
      const health = await apiFetch("/api/v1/health");
      await apiFetch("/api/v1/projects");
      el["settings-health-status"].textContent = `Connected: ${health.status} (v${health.version})`;
      el["modal-settings"].close();
      connectWebSocket();
      await loadProjects();
      showToast("Hub settings updated", "success");
    } catch (err) {
      el["settings-health-status"].textContent = `Auth/Health check failed: ${err.message}`;
    }
  });
}

/* ---------- Boot ---------- */

async function init() {
  cacheElements();
  const savedOp = localStorage.getItem(STORAGE_KEYS.OPERATOR_NAME);
  if (savedOp) el["composer-operator"].value = savedOp;

  setRightTab("blackboard");
  switchScreen("workspace");
  bindEvents();

  const canLoadWorkspace = await checkAuthSession();
  if (!canLoadWorkspace) {
    return;
  }

  if (!savedOp && state.currentUser) {
    el["composer-operator"].value = state.currentUser.name || state.currentUser.email || "human-operator";
  }

  connectWebSocket();
  await loadProjects();
}

document.addEventListener("DOMContentLoaded", init);
