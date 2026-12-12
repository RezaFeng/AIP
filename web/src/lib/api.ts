import type { Message } from "@ag-ui/core";
import type { components } from "./api-schema.generated";

const API_ROOT = "/api/v2";
const sessionChannel = new BroadcastChannel("yp:auth");
sessionStorage.removeItem("yp.access_token");
sessionStorage.removeItem("yp.refresh_token");

export type ValidationIssue = {
  field: string;
  code: string;
  message: string;
};

type ProblemDetail = {
  code?: string;
  title?: string;
  status?: number;
  detail?: string;
  request_id?: string;
  errors?: ValidationIssue[];
  data?: unknown;
};

export type User = {
  id: number;
  username: string | null;
  nickname: string | null;
  role: string;
  version?: number;
};

export type ModelThinkingMode = "auto" | "enabled" | "disabled";

export type BuiltinCapability = "code_execution" | "subagent_delegation";
export type AgentDelegationMode = "auto_routable" | "explicit_only" | "disabled";
export type AgentWorkspaceMode = "shared" | "readonly" | "isolated";

export type DelegationCard = {
  delegation_mode: AgentDelegationMode;
  when_to_use?: string | null;
  non_goals?: string | null;
  input_hint?: string | null;
  output_contract?: string | null;
  max_model_calls_override?: number | null;
  max_tool_calls_override?: number | null;
  workspace_mode: AgentWorkspaceMode;
};

export type Agent = {
  id: number;
  owner_id?: number;
  name: string;
  description: string | null;
  icon: string | null;
  category?: string | null;
  tags?: string[];
  system_prompt: string;
  prompt_version?: number;
  published_revision?: number;
  welcome_message: string | null;
  default_model_id: number | null;
  summary_model_id?: number | null;
  fallback_model_ids?: number[];
  temperature: string;
  max_output_tokens: number | null;
  thinking_mode: ModelThinkingMode;
  model_timeout_seconds: number | null;
  tool_timeout_seconds: number;
  max_model_calls: number | null;
  max_tool_calls: number | null;
  max_total_tokens: number | null;
  enabled: boolean;
  is_system_default?: boolean;
  version: number;
  builtin_capabilities?: BuiltinCapability[];
  delegation_card?: DelegationCard;
  prompt_variables?: string[];
  skill_ids: number[];
  tool_ids: number[];
  mcp_connections?: AgentMcpConnection[];
  created_at?: string;
  updated_at?: string;
  create_time?: string;
  update_time: string;
};

export type DefaultAgentSummary = {
  id: number;
  name: string;
  description: string | null;
  welcome_message: string | null;
  default_model_id: number | null;
  is_system_default: boolean;
  enabled: boolean;
  can_edit: boolean;
  version?: number;
  config?: Agent | null;
};

export type MentionedAgent = {
  id: number;
  name: string;
};

export type AgentPage = { items: Agent[]; total: number; page: number; page_size: number };
export type ProviderAuthType = "none" | "bearer" | "api_key_header" | "static_headers" | "oauth2_client_credentials" | "hmac_ak_sk";
export type ModelKind = "chat" | "embedding" | "rerank";
export type ModelDefaultSlot = "chat_default" | "summary_default" | "embedding_default" | "rerank_default";
export type ModelProbeStatus = "idle" | "queued" | "probing" | "verified" | "failed";

export type Model = {
  id: number;
  provider_id: number;
  provider_name?: string | null;
  display_name: string;
  external_id: string;
  model_kind: ModelKind;
  verified_capabilities: string[];
  capability_overrides: Record<string, boolean>;
  effective_capabilities: string[];
  capabilities_verified: boolean;
  probe_status: ModelProbeStatus;
  availability_failure?: string | null;
  availability_checked_at?: string | null;
  context_window: number | null;
  max_output_tokens: number | null;
  embedding_dimensions: number | null;
  dialect_config: Record<string, unknown>;
  is_default?: boolean;
  default_slot?: ModelDefaultSlot | null;
  default_slots?: ModelDefaultSlot[];
  status: number | null;
  version: number;
};

export type AgentModelOption = Pick<Model, "id" | "display_name" | "context_window"> & {
  model_kind?: ModelKind;
  selectable?: boolean;
  notice?: string | null;
};
export type ProviderKind = {
  kind: string;
  display_name: string;
  description: string;
  supported_model_kinds: ModelKind[];
  suggested_base_url: string | null;
};
export type Provider = {
  id: number;
  name: string;
  kind: string;
  base_url: string;
  auth_type: ProviderAuthType;
  auth_config: Record<string, unknown>;
  has_api_key: boolean;
  has_custom_headers: boolean;
  connect_timeout_seconds: number;
  first_token_timeout_seconds: number;
  stream_idle_timeout_seconds: number;
  max_concurrency: number | null;
  remark: string | null;
  status: number | null;
  version: number;
  creator_id?: number;
};
export type ProviderDraft = {
  name: string;
  kind?: string;
  base_url?: string | null;
  auth_type?: ProviderAuthType | null;
  auth_config?: Record<string, unknown>;
  api_key?: string | null;
  custom_headers?: Record<string, string> | null;
  access_key?: string | null;
  secret_key?: string | null;
  client_id?: string | null;
  client_secret?: string | null;
  connect_timeout_seconds?: number;
  first_token_timeout_seconds?: number;
  stream_idle_timeout_seconds?: number;
  max_concurrency?: number | null;
  remark?: string | null;
  status?: number;
};
export type ModelDraft = {
  provider_id: number;
  external_id: string;
  display_name: string;
  model_kind?: ModelKind;
  capability_overrides?: Record<string, boolean>;
  context_window?: number | null;
  max_output_tokens?: number | null;
  embedding_dimensions?: number | null;
  dialect_config?: Record<string, unknown>;
  status: number;
  auto_probe?: boolean;
};
export type ProbeResult = {
  available: boolean;
  latency_ms: number;
  ttft_ms?: number | null;
  upstream_status_code: number | null;
  input_tokens?: number | null;
  output_tokens?: number | null;
  cached_input_tokens?: number | null;
  reasoning_tokens?: number | null;
  embedding_dimensions?: number | null;
  failure: string | null;
};
export type DiscoveryResult = ProbeResult & {
  models: {
    external_id: string;
    display_name: string;
    inferred_kind: ModelKind;
    already_added: boolean;
  }[];
};
export type CapabilityTestResult = {
  capability: string;
  result: ProbeResult;
  verified_capabilities: string[];
  effective_capabilities?: string[];
  probe_status?: ModelProbeStatus;
};
export type CapabilityBatchTestResult = {
  results: CapabilityTestResult[];
  verified_capabilities: string[];
  effective_capabilities?: string[];
  probe_status?: ModelProbeStatus;
};

type BrowserSessionTokens = { access_token: string; session_id: string; expires_in: number; token_type: string };

export class ApiError extends Error {
  constructor(
    message: string,
    public status: number,
    public code?: string,
    public data?: unknown,
    public requestId?: string,
    public errors?: ValidationIssue[],
  ) {
    super(message);
    this.name = "ApiError";
  }
}

export function ifMatchHeader(version: number): Record<string, string> {
  return { "If-Match": `"v${version}"` };
}

export function idempotencyKeyHeader(key?: string): Record<string, string> {
  const value = key || (typeof crypto !== "undefined" && typeof crypto.randomUUID === "function"
    ? crypto.randomUUID()
    : `${Date.now()}-${Math.random().toString(16).slice(2)}`);
  return { "Idempotency-Key": value };
}

let accessToken: string | null = null;
let browserSessionId: string | null = null;
let sessionGeneration = 0;

export function clearSession(): void {
  accessToken = null;
  browserSessionId = null;
  sessionGeneration += 1;
  refreshing = null;
}

function expireSession(): void {
  clearSession();
  window.dispatchEvent(new Event("yp:session-expired"));
}

sessionChannel.onmessage = () => expireSession();

async function readResponse<T>(response: Response): Promise<T> {
  if (response.status === 204) {
    return undefined as T;
  }
  const text = await response.text();
  let payload: unknown;
  if (text) {
    try {
      payload = JSON.parse(text);
    } catch {
      if (!response.ok) {
        throw new ApiError(text || "请求失败", response.status);
      }
      throw new ApiError("服务端返回了无法读取的响应", response.status);
    }
  }
  if (!response.ok) {
    const problem = (payload && typeof payload === "object" ? payload : {}) as ProblemDetail;
    const message = problem.detail || problem.title || "请求失败";
    throw new ApiError(message, response.status, problem.code, problem.data, problem.request_id, problem.errors);
  }
  return payload as T;
}

let refreshing: Promise<boolean> | null = null;

async function refreshSession(): Promise<boolean> {
  if (!refreshing) {
    const generation = sessionGeneration;
    const requestPromise = fetch(`${API_ROOT}/auth/sessions/current/refresh`, {
      method: "POST",
      credentials: "include",
    })
      .then(readResponse<BrowserSessionTokens>)
      .then((tokens) => {
        if (generation !== sessionGeneration) return false;
        if (browserSessionId !== null && browserSessionId !== tokens.session_id) {
          expireSession();
          return false;
        }
        browserSessionId = tokens.session_id;
        accessToken = tokens.access_token;
        return true;
      })
      .catch((error: unknown) => {
        if (generation === sessionGeneration && error instanceof ApiError && error.status === 401) {
          expireSession();
        }
        return false;
      })
      .finally(() => {
        if (refreshing === requestPromise) refreshing = null;
      });
    refreshing = requestPromise;
  }
  return refreshing;
}

export async function authorizedFetch(path: string, init: RequestInit = {}, retry = true): Promise<Response> {
  const sentToken = accessToken;
  const generation = sessionGeneration;
  const headers = new Headers(init.headers);
  if (sentToken) headers.set("Authorization", `Bearer ${sentToken}`);
  if (init.body && !(init.body instanceof FormData) && !headers.has("Content-Type")) {
    headers.set("Content-Type", "application/json");
  }
  let response: Response;
  try {
    response = await fetch(`${API_ROOT}${path}`, { credentials: "include", ...init, headers });
  } catch {
    throw new ApiError("无法连接服务端", 0);
  }
  if (
    response.status === 401
    && retry
    && generation === sessionGeneration
    && ((accessToken !== null && accessToken !== sentToken) || await refreshSession())
  ) {
    return authorizedFetch(path, init, false);
  }
  if (
    response.status === 401
    && generation === sessionGeneration
    && sentToken
    && sentToken === accessToken
    && !path.startsWith("/auth/sessions")
  ) {
    expireSession();
  }
  return response;
}

export async function request<T>(path: string, init: RequestInit = {}, retry = true): Promise<T> {
  return readResponse<T>(await authorizedFetch(path, init, retry));
}

export async function login(identifier: string, password: string): Promise<User> {
  clearSession();
  const tokens = await request<BrowserSessionTokens>("/auth/sessions", {
    method: "POST",
    body: JSON.stringify({ identifier, password }),
  }, false);
  accessToken = tokens.access_token;
  browserSessionId = tokens.session_id;
  sessionChannel.postMessage("changed");
  try {
    return await getMe();
  } catch (error) {
    clearSession();
    throw error;
  }
}

export function getMe(): Promise<User> {
  return request<User>("/users/me");
}

export async function logout(): Promise<void> {
  await request<void>("/auth/sessions/current/logout", { method: "POST" }, false);
  clearSession();
  sessionChannel.postMessage("changed");
}

export type ManagedUser = User & { mail: string | null; status: number | null; last_login_at: string | null; version: number };
export type AuditEvent = { id: number; actor_id: number | null; target_id: number | null; action: string; subject?: string | null; created_at: string; create_time: string };

export const listUsers = (page: number): Promise<{ items: ManagedUser[]; total: number; page: number; page_size: number }> =>
  request(`/users?page=${page}&page_size=20`);

export async function listAuditEvents(): Promise<AuditEvent[]> {
  const page = await request<{ items: Array<Omit<AuditEvent, "create_time">> }>("/platform/audit-events?limit=100");
  return page.items.map((item) => ({ ...item, create_time: item.created_at }));
}

export const createUser = (draft: { username: string; password: string; role: string; nickname?: string; mail?: string }): Promise<ManagedUser> =>
  request("/users", { method: "POST", body: JSON.stringify(draft) });

export const setUserStatus = (id: number, status: 0 | 1, version = 1): Promise<ManagedUser> =>
  request(`/users/${id}/update`, { method: "POST", headers: ifMatchHeader(version), body: JSON.stringify({ status }) });

export const resetUserPassword = (id: number, password: string): Promise<void> =>
  request(`/users/${id}/password-reset`, { method: "POST", body: JSON.stringify({ new_password: password }) });

export async function changePassword(current: string, password: string): Promise<void> {
  await request("/users/me/password", { method: "POST", body: JSON.stringify({ current_password: current, new_password: password }) });
  expireSession();
  sessionChannel.postMessage("changed");
}

function normalizeAgent(raw: Agent): Agent {
  return {
    ...raw,
    create_time: raw.created_at ?? raw.create_time,
    update_time: raw.updated_at ?? raw.update_time ?? "",
  };
}

export async function listAgents(page: number): Promise<AgentPage> {
  const data = await request<AgentPage>(`/agents?page=${page}&page_size=20`);
  return { ...data, items: data.items.map(normalizeAgent) };
}

export function getDefaultAgent(signal?: AbortSignal): Promise<DefaultAgentSummary> {
  return request<DefaultAgentSummary>("/platform/default-agent", { signal });
}

export async function getAgent(id: number): Promise<Agent> {
  return normalizeAgent(await request<Agent>(`/agents/${id}`));
}

function normalizeModel(raw: Model): Model {
  const slots = raw.default_slots ?? (raw.default_slot ? [raw.default_slot] : []);
  return {
    ...raw,
    provider_id: raw.provider_id ?? 0,
    external_id: raw.external_id ?? "",
    verified_capabilities: raw.verified_capabilities ?? [],
    capability_overrides: raw.capability_overrides ?? {},
    effective_capabilities: raw.effective_capabilities ?? raw.verified_capabilities ?? [],
    probe_status: raw.probe_status ?? "idle",
    default_slots: slots,
    default_slot: raw.default_slot ?? slots[0] ?? null,
    is_default: raw.is_default ?? slots.length > 0,
  };
}

export async function listModels(params?: { provider_id?: number; model_kind?: ModelKind }): Promise<Model[]> {
  const query = new URLSearchParams({ page: "1", page_size: "100" });
  if (params?.provider_id !== undefined) query.set("provider_id", String(params.provider_id));
  if (params?.model_kind !== undefined) query.set("model_kind", params.model_kind);
  const data = await request<{ items: Model[] }>(`/models?${query}`);
  return data.items.map(normalizeModel);
}

export async function listAgentModels(): Promise<AgentModelOption[]> {
  const data = await request<{ items: Model[] }>("/models?available_only=true&capability=text&page=1&page_size=100");
  return data.items.map((item) => ({
    id: item.id,
    display_name: item.display_name,
    context_window: item.context_window,
    model_kind: item.model_kind,
    selectable: true,
    notice: null,
  }));
}

export const listProviderKinds = (): Promise<ProviderKind[]> => request("/providers/kinds");

export async function listProviders(): Promise<Provider[]> {
  const data = await request<{ items: Provider[] }>("/providers?page=1&page_size=100");
  return data.items;
}

export const createProvider = (draft: ProviderDraft): Promise<Provider> =>
  request("/providers", { method: "POST", body: JSON.stringify(draft) });

export const updateProvider = (id: number, draft: Partial<ProviderDraft>, version = 1): Promise<Provider> =>
  request(`/providers/${id}/update`, { method: "POST", headers: ifMatchHeader(version), body: JSON.stringify(draft) });

export const deleteProvider = (id: number, version = 1): Promise<void> =>
  request(`/providers/${id}/delete`, { method: "POST", headers: ifMatchHeader(version) });

export const testProvider = (id: number): Promise<ProbeResult> =>
  request(`/providers/${id}/test`, { method: "POST" });

export const discoverModels = (id: number, signal?: AbortSignal): Promise<DiscoveryResult> =>
  request(`/providers/${id}/discover-models`, { method: "POST", signal });

export async function createModel(draft: ModelDraft): Promise<Model> {
  return normalizeModel(
    await request<Model>("/models", {
      method: "POST",
      body: JSON.stringify(draft),
    }),
  );
}

export async function updateModel(id: number, draft: Partial<ModelDraft>, version = 1): Promise<Model> {
  return normalizeModel(
    await request<Model>(`/models/${id}/update`, { method: "POST", headers: ifMatchHeader(version), body: JSON.stringify(draft) }),
  );
}

export const deleteModel = (id: number, version = 1): Promise<void> =>
  request(`/models/${id}/delete`, { method: "POST", headers: ifMatchHeader(version) });

export async function setDefaultModel(id: number, slot: ModelDefaultSlot = "chat_default"): Promise<Model> {
  await request("/models/defaults/update", { method: "POST", body: JSON.stringify({ [slot]: id }) });
  return normalizeModel(await request<Model>(`/models/${id}`));
}

export async function testModel(id: number): Promise<ProbeResult> {
  const res = await request<CapabilityBatchTestResult>(`/models/${id}/probes`, {
    method: "POST",
    body: JSON.stringify({ capabilities: null }),
  });
  return res.results[0]?.result ?? { available: true, latency_ms: 0, upstream_status_code: 200, failure: null };
}

export async function testModelCapability(id: number, capability: string): Promise<CapabilityTestResult> {
  const res = await request<CapabilityBatchTestResult>(`/models/${id}/probes`, {
    method: "POST",
    body: JSON.stringify({ capabilities: [capability] }),
  });
  return res.results[0] ?? {
    capability,
    result: { available: false, latency_ms: 0, upstream_status_code: null, failure: "探活未返回结果" },
    verified_capabilities: res.verified_capabilities,
    effective_capabilities: res.effective_capabilities,
    probe_status: res.probe_status,
  };
}

export const testModelCapabilitiesBatch = (id: number, capabilities?: string[]): Promise<CapabilityBatchTestResult> =>
  request(`/models/${id}/probes`, {
    method: "POST",
    body: JSON.stringify({ capabilities: capabilities && capabilities.length ? capabilities : null }),
  });

export const importModels = (
  provider_id: number,
  models: {
    external_id: string;
    display_name?: string;
    model_kind?: ModelKind;
    capability_overrides?: Record<string, boolean>;
    context_window?: number | null;
    max_output_tokens?: number | null;
    embedding_dimensions?: number | null;
  }[],
  auto_probe = true,
): Promise<{ created: Model[]; skipped_existing: string[] }> =>
  request("/models/batch-import", { method: "POST", body: JSON.stringify({ provider_id, models, auto_probe }) });

export type AgentDraft = {
  name: string;
  description?: string | null;
  category?: string | null;
  tags?: string[];
  system_prompt: string;
  welcome_message?: string | null;
  default_model_id?: number | null;
  summary_model_id?: number | null;
  fallback_model_ids?: number[];
  temperature?: string;
  max_output_tokens?: number | null;
  thinking_mode?: ModelThinkingMode;
  model_timeout_seconds?: number | null;
  tool_timeout_seconds?: number;
  max_model_calls?: number | null;
  max_tool_calls?: number | null;
  max_total_tokens?: number | null;
  enabled: boolean;
  builtin_capabilities?: BuiltinCapability[];
  delegation_card?: DelegationCard;
  prompt_variables?: string[];
  skill_ids?: number[];
  tool_ids?: number[];
  mcp_connections?: AgentMcpConnection[];
};

export type AgentCreatePayload = AgentDraft & {
  default_model_id: number;
  change_note?: string | null;
};

export type AgentUpdatePayload = Partial<AgentDraft> & {
  publish_immediately?: boolean;
  change_note?: string | null;
};

export type ToolEnvironment = {
  image?: string | null;
  state: "not_required" | "pending" | "building" | "ready" | "failed";
  failure_code: string | null;
  message: string | null;
  locked_requirements: { name: string; version: string; sha256: string }[];
};
export type ToolApprovalMode = "inherit" | "writes" | "always" | "never";
export type McpSelectionMode = "all" | "selected";
export type ToolCallability = {
  status: "direct" | "approval_required" | "blocked";
  reason: string | null;
  message: string;
  action: string | null;
  policy: {
    tool_policy_version?: number;
    connection_policy_version?: number | null;
    mode: string;
    source: string;
    requires_approval: boolean;
    constraints: string[];
  } | null;
};
export type UserTool = {
  id: number;
  owner_id: number;
  name: string;
  display_name?: string;
  model_name: string;
  description: string;
  kind?: "script";
  visibility: "private" | "public";
  enabled: boolean;
  current_version: number;
  input_schema?: Record<string, unknown>;
  script_language?: "python" | "bash" | null;
  source_code?: string | null;
  requires_approval?: boolean;
  verified?: boolean;
  requirements?: string[];
  environment?: ToolEnvironment;
  callability?: ToolCallability;
  callability_checked_at?: string;
};
export const toolDisplayName = (tool: UserTool): string => tool.display_name || tool.name;
export type ToolDraft = {
  name?: string;
  display_name?: string;
  description: string;
  kind?: "script";
  visibility?: "private" | "public";
  input_schema?: Record<string, unknown> | null;
  script_language?: "python" | "bash" | null;
  source_code?: string | null;
  requires_approval?: boolean;
  requirements?: string[];
};
export type BuiltinTool = {
  model_name: string;
  display_name?: string;
  description: string;
  kind?: "builtin";
  visibility?: "builtin";
  tier?: "system" | "capability";
  capability_key?: string | null;
};
export type ToolCatalog = {
  builtin: BuiltinTool[];
  user_tools: UserTool[];
};
export type DiscoveredTool = {
  name: string;
  description: string;
  input_schema: Record<string, unknown>;
  read_only?: boolean | null;
  annotations?: Record<string, unknown>;
};

export async function listToolCatalog(): Promise<ToolCatalog> {
  const [builtin, toolsPage] = await Promise.all([
    request<BuiltinTool[]>("/builtin-capabilities"),
    request<{ items: UserTool[] }>("/script-tools?page=1&page_size=100"),
  ]);
  return {
    builtin: builtin.map((item) => ({ ...item, kind: "builtin", visibility: "builtin" })),
    user_tools: toolsPage.items.map((item) => ({ ...item, kind: "script" })),
  };
}

export const getUserTool = (id: number): Promise<UserTool> => request(`/script-tools/${id}`);

export const createUserTool = (draft: ToolDraft): Promise<UserTool> => {
  const { kind: _k, visibility: _v, ...payload } = draft;
  return request("/script-tools", { method: "POST", body: JSON.stringify(payload) });
};

export const updateUserTool = (
  id: number,
  draft: { expected_version: number; enabled?: boolean } & Omit<Partial<ToolDraft>, "name" | "kind" | "script_language">,
): Promise<UserTool> => {
  const { expected_version, ...changes } = draft;
  return request(`/script-tools/${id}/update`, {
    method: "POST",
    headers: ifMatchHeader(expected_version),
    body: JSON.stringify(changes),
  });
};

export const retryToolEnvironment = (id: number, expectedVersion: number): Promise<UserTool> =>
  request(`/script-tools/${id}/environment/rebuild`, {
    method: "POST",
    headers: ifMatchHeader(expectedVersion),
  });

export const deleteUserTool = (id: number, version = 1): Promise<void> =>
  request(`/script-tools/${id}/delete`, { method: "POST", headers: ifMatchHeader(version) });

export const testUserTool = (id: number, args: Record<string, unknown>): Promise<{ result: string }> =>
  request(`/script-tools/${id}/test`, { method: "POST", body: JSON.stringify({ arguments: args }) });

export type McpConnectionTool = {
  id: number;
  connection_id: number;
  remote_name: string;
  description: string;
  input_schema: Record<string, unknown>;
  output_schema?: Record<string, unknown> | null;
  annotations?: Record<string, unknown>;
  effect: "read" | "write";
  enabled: boolean;
  synced_at?: string | null;
  callability?: ToolCallability;
};
export type McpConnection = {
  auth_type?: "none" | "bearer" | "api_key";
  api_key_header?: string | null;
  header_names?: string[];
  sensitive_header_names?: string[];
  has_auth_key?: boolean;
  id: number;
  name: string;
  version: number;
  transport: "streamable_http";
  url: string | null;
  enabled: boolean;
  stateful?: boolean;
  has_credentials: boolean;
  share_credentials: boolean;
  approval_mode?: Exclude<ToolApprovalMode, "inherit">;
  tools?: McpConnectionTool[];
};
export type McpConnectionDraft = {
  auth_type?: "none" | "bearer" | "api_key";
  api_key?: string;
  api_key_header?: string;
  headers?: Record<string, string>;
  sensitive_headers?: Record<string, string | null>;
  name: string;
  transport: "streamable_http";
  url: string;
  bearer_token?: string;
  secret?: string | null;
  share_credentials: boolean;
  enabled: boolean;
  stateful?: boolean;
  approval_mode?: Exclude<ToolApprovalMode, "inherit">;
};
export type McpSyncResult = {
  connection_id: number;
  dry_run?: boolean;
  total: number;
  added: number;
  updated: number;
  disabled: number;
  tools: McpConnectionTool[];
};

export async function listMcpConnections(): Promise<McpConnection[]> {
  const data = await request<{ items: McpConnection[] }>("/mcp-connections?scope=owned&page=1&page_size=100");
  return data.items;
}

export const createMcpConnection = (draft: McpConnectionDraft): Promise<McpConnection> => {
  const { bearer_token, api_key, secret, ...rest } = draft;
  const resolvedSecret = secret !== undefined ? secret : (bearer_token || api_key || undefined);
  return request("/mcp-connections", {
    method: "POST",
    body: JSON.stringify({ ...rest, ...(resolvedSecret !== undefined ? { secret: resolvedSecret } : {}) }),
  });
};

export const updateMcpConnection = (
  id: number,
  draft: McpConnectionDraft & { expected_version: number; clear_credentials?: boolean },
): Promise<McpConnection> => {
  const { expected_version, clear_credentials, bearer_token, api_key, secret, transport: _t, ...rest } = draft;
  const body: Record<string, unknown> = { ...rest };
  if (clear_credentials) {
    body.secret = null;
    body.sensitive_headers = null;
  } else {
    const resolvedSecret = secret !== undefined ? secret : (bearer_token || api_key);
    if (resolvedSecret !== undefined) body.secret = resolvedSecret;
  }
  return request(`/mcp-connections/${id}/update`, {
    method: "POST",
    headers: ifMatchHeader(expected_version),
    body: JSON.stringify(body),
  });
};

export const deleteMcpConnection = (id: number, version = 1): Promise<void> =>
  request(`/mcp-connections/${id}/delete`, { method: "POST", headers: ifMatchHeader(version) });

export async function discoverMcpConnection(id: number): Promise<DiscoveredTool[]> {
  const res = await request<McpSyncResult>(`/mcp-connections/${id}/sync`, {
    method: "POST",
    body: JSON.stringify({ dry_run: true }),
  });
  return res.tools.map((tool) => ({
    name: tool.remote_name,
    description: tool.description,
    input_schema: tool.input_schema,
    read_only: tool.effect === "read",
    annotations: tool.annotations,
  }));
}

export const syncMcpConnection = (id: number): Promise<McpSyncResult> =>
  request(`/mcp-connections/${id}/sync`, { method: "POST", body: JSON.stringify({ dry_run: false }) });

export type SkillFile = {
  path: string;
  bytes: number;
  sha256: string;
  media_type?: string;
  is_text?: boolean;
  kind?: string;
  lines?: number;
};
export type Skill = {
  id: number;
  owner_id: number;
  name: string;
  description: string;
  category: string | null;
  visibility: "private" | "public";
  enabled: boolean;
  current_version: number;
  version: number;
  readonly?: boolean;
  current_version_summary?: SkillVersionSummary | null;
  content_hash?: string;
  file_count?: number;
  total_bytes?: number;
  has_scripts?: boolean;
  allowed_tools?: string[];
  frontmatter_meta?: Record<string, unknown>;
  manifest?: SkillFile[];
  warnings?: string[];
};
export type SkillVersionSummary = {
  version: number;
  description?: string;
  content_hash: string;
  file_count: number;
  total_bytes: number;
  has_scripts: boolean;
  allowed_tools: string[];
  frontmatter_meta: Record<string, unknown>;
  manifest?: SkillFile[];
  created_at?: string | null;
  create_time: string | null;
};
export type SkillDetailData = {
  skill: Skill;
  readonly: boolean;
  versions: SkillVersionSummary[];
};

export async function listSkills(params?: { q?: string; limit?: number }): Promise<Skill[]> {
  const search = new URLSearchParams({ page: "1", page_size: String(params?.limit ?? 100) });
  if (params?.q?.trim()) search.set("q", params.q.trim());
  const data = await request<{ items: Skill[] }>(`/skills?${search}`);
  return data.items;
}

export async function getSkillDetail(id: number): Promise<SkillDetailData> {
  const [skill, versionsPage, currentDetail] = await Promise.all([
    request<Skill>(`/skills/${id}`),
    request<{ items: SkillVersionSummary[] }>(`/skills/${id}/versions?page=1&page_size=100`),
    request<SkillVersionSummary & { manifest: SkillFile[] }>(`/skills/${id}/versions/current`),
  ]);
  const versions = versionsPage.items.map((v) => ({
    ...v,
    create_time: v.created_at ?? v.create_time ?? null,
    manifest: v.version === currentDetail.version ? currentDetail.manifest : (v.manifest ?? []),
  }));
  return {
    skill: {
      ...skill,
      content_hash: currentDetail.content_hash,
      file_count: currentDetail.file_count,
      total_bytes: currentDetail.total_bytes,
      has_scripts: currentDetail.has_scripts,
      allowed_tools: currentDetail.allowed_tools,
      frontmatter_meta: currentDetail.frontmatter_meta,
      manifest: currentDetail.manifest,
    },
    readonly: Boolean(skill.readonly),
    versions,
  };
}

export const updateSkill = (
  id: number,
  body: { category?: string | null; visibility?: "private" | "public"; enabled?: boolean; current_version?: number },
  version = 1,
): Promise<Skill> =>
  request(`/skills/${id}/update`, { method: "POST", headers: ifMatchHeader(version), body: JSON.stringify(body) });

export const deleteSkill = (id: number, version = 1): Promise<void> =>
  request(`/skills/${id}/delete`, { method: "POST", headers: ifMatchHeader(version) });

async function fileRequest(path: string, init: RequestInit = {}, retry = true): Promise<Response> {
  const response = await authorizedFetch(path, init, retry);
  if (!response.ok) {
    await readResponse(response);
    throw new ApiError("文件操作失败", response.status);
  }
  return response;
}

export async function downloadSkill(id?: number, version?: number): Promise<void> {
  const verSegment = version !== undefined ? String(version) : "current";
  const response = await fileRequest(id ? `/skills/${id}/versions/${verSegment}/archive` : "/skills/template");
  const fallback = id ? (version !== undefined ? `skill-${id}-v${version}.zip` : `skill-${id}.zip`) : "skill-template.zip";
  await saveFileResponse(response, fallback);
}

function downloadFilename(response: Response, fallback: string): string {
  const disposition = response.headers.get("Content-Disposition") || "";
  const encoded = /filename\*=utf-8''([^;]+)/i.exec(disposition);
  const plain = /filename=(?:"([^"]*)"|([^;]+))/i.exec(disposition);
  let filename = plain?.[1] || plain?.[2]?.trim() || fallback;
  if (encoded) {
    try { filename = decodeURIComponent(encoded[1].trim()); } catch { /* ignore */ }
  }
  return filename.split(/[\\/]/).pop()?.replace(/[\u0000-\u001f\u007f]/g, "").trim() || "download";
}

async function saveFileResponse(response: Response, fallback: string): Promise<void> {
  const url = URL.createObjectURL(await response.blob());
  const anchor = document.createElement("a");
  anchor.href = url;
  anchor.download = downloadFilename(response, fallback);
  document.body.appendChild(anchor);
  try { anchor.click(); } finally {
    anchor.remove();
    window.setTimeout(() => URL.revokeObjectURL(url), 1000);
  }
}

export async function downloadApiFile(path: string, fallbackFilename: string): Promise<void> {
  const response = await fileRequest(path);
  await saveFileResponse(response, fallbackFilename);
}

export async function downloadArtifact(artifactId: string, filename: string): Promise<void> {
  await downloadApiFile(`/artifacts/${encodeURIComponent(artifactId)}/content`, filename);
}

export type AgentShare = { user_id: number; username: string; nickname?: string | null };
export const searchShareTargets = (query: string): Promise<AgentShare[]> =>
  request(`/users/directory?q=${encodeURIComponent(query)}`);

export const deleteAgent = (agentId: number, version = 1): Promise<void> =>
  request(`/agents/${agentId}/delete`, { method: "POST", headers: ifMatchHeader(version) });

export type AgentRevisionSummary = {
  agent_id: number;
  revision: number;
  spec_hash: string;
  prompt_digest: string;
  change_note: string | null;
  editor_id: number | null;
  published_at: string;
  is_published: boolean;
};
export type AgentRevisionPage = {
  items: AgentRevisionSummary[];
  total: number;
  page: number;
  page_size: number;
  published_revision: number;
  latest_revision: number;
};
export type AgentRevisionFieldChange = {
  field: string;
  before: unknown;
  after: unknown;
};
export type AgentRevisionDetail = AgentRevisionSummary & {
  prompt_content: string;
  spec: Record<string, unknown>;
  prompt_diff: string;
  field_changes: AgentRevisionFieldChange[];
};
export type AgentOutdatedBinding = {
  resource_type: "skill" | "tool" | string;
  resource_id: number;
  name: string;
  pinned_version: number;
  latest_version: number;
};
export type AgentBindingsHealth = {
  outdated_count: number;
  items: AgentOutdatedBinding[];
};
export type AgentBindingsUpgradeResult = {
  upgraded_skills: number;
  upgraded_tools: number;
  agent: Agent;
};

export function listAgentRevisions(
  agentId: number,
  params?: { page?: number; page_size?: number },
  signal?: AbortSignal,
): Promise<AgentRevisionPage> {
  const search = new URLSearchParams();
  if (params?.page) search.set("page", String(params.page));
  if (params?.page_size) search.set("page_size", String(params.page_size));
  const suffix = search.toString();
  return request<AgentRevisionPage>(
    suffix ? `/agents/${agentId}/revisions?${suffix}` : `/agents/${agentId}/revisions`,
    { signal, cache: "no-store" },
  );
}

export function getAgentRevisionDetail(
  agentId: number,
  revision: number,
  base?: number,
  signal?: AbortSignal,
): Promise<AgentRevisionDetail> {
  const suffix = base !== undefined ? `?base=${base}` : "";
  return request<AgentRevisionDetail>(`/agents/${agentId}/revisions/${revision}${suffix}`, {
    signal,
    cache: "no-store",
  });
}

export async function publishAgentRevision(
  agentId: number,
  expectedVersion: number,
  changeNote?: string | null,
): Promise<Agent> {
  await request<AgentRevisionDetail>(`/agents/${agentId}/revisions`, {
    method: "POST",
    headers: ifMatchHeader(expectedVersion),
    body: JSON.stringify({ change_note: changeNote || null }),
  });
  return getAgent(agentId);
}

export async function rollbackAgentRevision(
  agentId: number,
  revision: number,
  expectedVersion: number,
  changeNote?: string | null,
): Promise<Agent> {
  return normalizeAgent(
    await request<Agent>(`/agents/${agentId}/published-revision/set`, {
      method: "POST",
      headers: ifMatchHeader(expectedVersion),
      body: JSON.stringify({ revision, change_note: changeNote || null }),
    }),
  );
}

export function getAgentBindingsHealth(agentId: number, signal?: AbortSignal): Promise<AgentBindingsHealth> {
  return request<AgentBindingsHealth>(`/agents/${agentId}/bindings/health`, { signal, cache: "no-store" });
}

export async function upgradeAgentBindings(
  agentId: number,
  body: { expected_version: number; upgrade_skills?: boolean; upgrade_tools?: boolean; publish?: boolean },
): Promise<AgentBindingsUpgradeResult> {
  const res = await request<AgentBindingsUpgradeResult>(`/agents/${agentId}/bindings/upgrade`, {
    method: "POST",
    headers: ifMatchHeader(body.expected_version),
    body: JSON.stringify({
      upgrade_skills: body.upgrade_skills ?? true,
      upgrade_tools: body.upgrade_tools ?? true,
      publish: body.publish ?? true,
    }),
  });
  return { ...res, agent: normalizeAgent(res.agent) };
}

export type SessionApprovalScope = "once" | "tool" | "all";
export type SessionApprovalPolicy = {
  mode: "ask" | "allow_tools" | "allow_all";
  version: number;
  tools: { tool_id: number; connection_id?: number; remote_name?: string; name: string }[];
  allow_all_available: boolean;
  force_approval: boolean;
};
export type AgentSession = {
  source_session_id?: string | null;
  source_run_id?: string | null;
  source_checkpoint_id?: string | null;
  id: string;
  agent_id: number | null;
  agent_name?: string | null;
  thread_id: string;
  model_id: number | null;
  title: string;
  archived: boolean;
  approval_policy?: SessionApprovalPolicy;
  version: number;
  created_at?: string;
  updated_at?: string;
  create_time: string;
  update_time: string;
};
export type ChatAgentOption = {
  id: number;
  name: string;
  description: string | null;
  enabled: boolean;
  selectable: boolean;
  reason: string | null;
  notice: string | null;
};
export type RunTriggerSource = "user" | "delegation" | "user_direct";
export type RunExecutionMode = "sync" | "background";
export type SubagentRunSummary = {
  id: string;
  thread_id?: string;
  agent_id: number | null;
  agent_name?: string | null;
  display_name: string | null;
  workspace_mode?: AgentWorkspaceMode;
  trigger_source?: RunTriggerSource;
  execution_mode?: RunExecutionMode;
  state: string;
  failure_code: string | null;
  interrupt_kind?: InterruptKind | null;
  answer: string;
  partial_content?: string;
  reasoning_content?: string;
  artifacts: MessageArtifact[];
  created_at?: string;
  create_time?: string;
  finished_at?: string | null;
};
export type SubagentThreadSummary = {
  thread_id: string;
  session_id: string;
  agent_id: number | null;
  agent_name?: string | null;
  display_name?: string | null;
  workspace_mode: AgentWorkspaceMode;
  latest_run_id: string;
  latest_state: string;
  latest_failure_code: string | null;
  interrupt_kind?: InterruptKind | null;
  pending_interrupt_id?: string | null;
  turn_count: number;
  user_turn_count: number;
  latest_trigger_source: RunTriggerSource;
  execution_mode?: RunExecutionMode;
  pending_main_sync_count?: number;
  latest_deliverables?: MessageArtifact[];
  latest_answer: string;
  created_at: string;
  updated_at: string;
  finished_at?: string | null;
};
export type SubagentThreadTurn = {
  run_id: string;
  parent_run_id?: string | null;
  trigger_source: RunTriggerSource;
  state: string;
  failure_code: string | null;
  interrupt_kind?: InterruptKind | null;
  pending_interrupt_id?: string | null;
  input_text: string;
  answer: string;
  partial_content?: string;
  reasoning_content?: string;
  task_list?: TaskListSnapshot | null;
  attachments: MessageArtifact[];
  artifacts: MessageArtifact[];
  frames: Array<{ sequence: number; event: Record<string, unknown> }>;
  event_seq: number;
  created_at: string;
  finished_at?: string | null;
};
export type SubagentThreadDetail = {
  thread_id: string;
  session_id: string;
  agent_id: number | null;
  agent_name?: string | null;
  display_name?: string | null;
  workspace_mode: AgentWorkspaceMode;
  latest_state: string;
  latest_run_id: string;
  execution_mode?: RunExecutionMode;
  pending_main_sync_count?: number;
  interrupt_kind?: InterruptKind | null;
  pending_interrupt_id?: string | null;
  main_run_active: boolean;
  can_steer: boolean;
  can_send_message: boolean;
  turns: SubagentThreadTurn[];
};
export type RunSteerResult = {
  id: string;
  run_id: string;
  content: string;
  created_at: string;
  pending_count: number;
  state: string;
};
export type AgentSessionPage = { items: AgentSession[]; total: number; page: number; page_size: number };
export type ArtifactPreview = {
  artifact_id: string;
  filename: string;
  media_type: string;
  kind: "text" | "markdown" | "html" | "sheets";
  content: string;
  sheets: { name: string; rows: string[][] }[];
  truncated: boolean;
  notice: string | null;
};
export const getArtifactPreview = (artifactId: string, signal?: AbortSignal): Promise<ArtifactPreview> =>
  request(`/artifacts/${encodeURIComponent(artifactId)}/preview`, { signal, cache: "no-store" });

export type ArtifactVisibility = "deliverable" | "internal";
export type MessageArtifact = {
  tool_result?: ToolResultSource | null;
  sha256?: string;
  byte_size?: number;
  media_type?: string;
  artifact_id: string;
  filename: string;
  available: boolean;
  included_in_context?: boolean;
  visibility?: ArtifactVisibility;
  producer_run_id?: string | null;
  producer_name?: string | null;
  producer_thread_id?: string | null;
};
export type SessionFile = {
  artifact_id: string;
  filename: string;
  media_type: string;
  byte_size: number;
  source: "generated" | "upload" | "skill_resource";
  visibility: ArtifactVisibility;
  available: boolean;
  run_id: string | null;
  producer_name: string | null;
  producer_thread_id: string | null;
  version_count: number;
  created_at: string;
};
export type TaskItemStatus = "pending" | "in_progress" | "completed" | "failed" | "skipped";
export type TaskListItem = { id: string; title: string; status: TaskItemStatus };
export type TaskListSnapshot = { version: number; revision: number; items: TaskListItem[] };
export type RunCall = {
  call_id: string;
  kind: "skill" | "tool" | "mcp" | "plan";
  name: string;
  action_summary?: string | null;
  input_preview?: string | null;
  input_truncated?: boolean;
  output_preview?: string | null;
  output_truncated?: boolean;
  result_artifact_id?: string | null;
  status: "running" | "succeeded" | "failed" | "interrupted";
  sequence: number;
  task_id?: string | null;
  started_at?: string | null;
  finished_at?: string | null;
  elapsed_ms?: number | null;
  failure_code?: string | null;
  failure_reason?: string | null;
};
export type SessionModelOption = {
  id: number;
  display_name: string;
  provider_name: string;
  verified_capabilities: string[];
  context_window: number | null;
  selectable: boolean;
  reason: string | null;
  notice: string | null;
};
export type SessionMessage = {
  inherited?: boolean;
  model_id?: number | null;
  model_name?: string | null;
  provider_name?: string | null;
  id: number | string;
  run_id: string | null;
  role: "user" | "assistant";
  content: string;
  created_at?: string;
  create_time: string;
  attachments: MessageArtifact[];
  artifacts: MessageArtifact[];
  reasoning_content?: string;
  partial_content?: string;
  run_state?: string | null;
  failure_code?: string | null;
  task_list?: TaskListSnapshot | null;
  subagents?: SubagentRunSummary[];
  mentioned_agents?: MentionedAgent[];
};
export type SessionMessagesPage = {
  items: SessionMessage[];
  next_cursor: string | null;
  has_more: boolean;
  inherited_message_count: number;
  session_version: number;
  approval_policy?: SessionApprovalPolicy | null;
};
export type SessionRun = {
  task_list?: TaskListSnapshot | null;
  agent_builtin_capabilities?: BuiltinCapability[];
  reported_total_tokens?: number;
  model_id?: number | null;
  id: string;
  thread_id?: string;
  session_id: string | null;
  agent_id: number | null;
  parent_run_id?: string | null;
  display_name?: string | null;
  run_kind?: "main" | "subagent";
  trigger_source?: RunTriggerSource;
  execution_mode?: RunExecutionMode;
  workspace_mode?: AgentWorkspaceMode;
  interrupt_kind?: InterruptKind | null;
  pending_interrupt_id?: string | null;
  state: string;
  failure_code: string | null;
  created_at?: string;
  updated_at?: string;
  create_time: string;
  update_time: string;
  event_seq?: number;
  version?: number;
  prompt_version?: number | null;
  model_call_count?: number;
  max_model_calls?: number | null;
  tool_call_count?: number;
  max_tool_calls?: number | null;
  max_total_tokens?: number | null;
};
export type InterruptKind = "tool_approval" | "user_question" | "delegation";
export type InterruptState = "pending" | "resolved" | "cancelled" | "expired";
export type InterruptDecision = "approve" | "reject" | "reject_continue" | "stop" | "resolve" | "answer";
export type InterruptActionDecision = { action_id: string; decision: "approve" | "reject" | "stop" };
export type InterruptAction = {
  name: string;
  arguments_hash: string;
  action_id?: string | null;
  preview?: Record<string, string | number> | null;
  resource_id?: string | null;
  resource_name?: string | null;
};
export type AskUserOption = { label: string; description?: string | null };
export type AskUserQuestion = {
  question: string;
  options: AskUserOption[];
  allow_multiple?: boolean;
  allow_custom?: boolean;
  custom_placeholder?: string | null;
};
export type AskUserAnswer = { selected: string[]; custom_text?: string | null };
export type RunInterrupt = {
  id: string;
  run_id: string;
  kind: InterruptKind;
  state: InterruptState;
  payload: { actions?: InterruptAction[]; question?: AskUserQuestion };
  resolution?: {
    decision?: InterruptDecision | null;
    decisions?: string[] | null;
    answer?: AskUserAnswer | null;
    scope?: SessionApprovalScope | null;
  } | null;
  allowed_scopes: SessionApprovalScope[];
  expires_at: string | null;
  resolved_at: string | null;
};
export type SessionRunPage = { items: SessionRun[]; total: number; page: number; page_size: number };

function normalizeSession(raw: AgentSession): AgentSession {
  return {
    ...raw,
    create_time: raw.created_at ?? raw.create_time ?? "",
    update_time: raw.updated_at ?? raw.update_time ?? "",
  };
}

function normalizeRun(raw: SessionRun): SessionRun {
  return {
    ...raw,
    create_time: raw.created_at ?? raw.create_time ?? "",
    update_time: raw.updated_at ?? raw.update_time ?? "",
  };
}

function sessionPath(sessionId?: string): string {
  return `/sessions${sessionId ? `/${encodeURIComponent(sessionId)}` : ""}`;
}

export async function listChatAgents(signal?: AbortSignal): Promise<ChatAgentOption[]> {
  const page = await request<AgentPage>("/agents?enabled=true&page=1&page_size=100", { signal });
  return page.items.map((item) => ({
    id: item.id,
    name: item.name,
    description: item.description,
    enabled: item.enabled,
    selectable: item.enabled,
    reason: null,
    notice: null,
  }));
}

export async function listGeneralModels(signal?: AbortSignal): Promise<SessionModelOption[]> {
  const page = await request<{ items: Model[] }>("/models?available_only=true&capability=text&page=1&page_size=100", { signal });
  return page.items.map((item) => ({
    id: item.id,
    display_name: item.display_name,
    provider_name: "",
    verified_capabilities: item.verified_capabilities,
    context_window: item.context_window,
    selectable: true,
    reason: null,
    notice: null,
  }));
}

export async function listSessions(params?: {
  page?: number;
  pageSize?: number;
  archived?: boolean;
  search?: string;
}, signal?: AbortSignal): Promise<AgentSessionPage> {
  const query = new URLSearchParams({
    page: String(params?.page ?? 1),
    page_size: String(params?.pageSize ?? 20),
  });
  if (params?.archived !== undefined) query.set("archived", String(params.archived));
  if (params?.search?.trim()) query.set("q", params.search.trim());
  const data = await request<AgentSessionPage>(`${sessionPath()}?${query}`, { signal });
  return { ...data, items: data.items.map(normalizeSession) };
}

export async function createSession(draft: { title?: string; model_id?: number | null }): Promise<AgentSession> {
  return normalizeSession(await request<AgentSession>(sessionPath(), { method: "POST", body: JSON.stringify(draft) }));
}

export async function createSessionBranch(_sessionId: string, runId: string, branchId: string): Promise<AgentSession> {
  return normalizeSession(
    await request<AgentSession>(`/runs/${encodeURIComponent(runId)}/fork`, {
      method: "POST",
      headers: idempotencyKeyHeader(branchId),
    }),
  );
}

export async function getSession(sessionId: string, signal?: AbortSignal): Promise<AgentSession> {
  return normalizeSession(await request<AgentSession>(sessionPath(sessionId), { signal }));
}

export const listSessionModels = (_sessionId: string, signal?: AbortSignal): Promise<SessionModelOption[]> =>
  listGeneralModels(signal);

export async function updateSession(
  session: AgentSession,
  changes: { title?: string; archived?: boolean; model_id?: number },
): Promise<AgentSession> {
  return normalizeSession(
    await request<AgentSession>(`${sessionPath(session.id)}/update`, {
      method: "POST",
      headers: ifMatchHeader(session.version),
      body: JSON.stringify(changes),
    }),
  );
}

export const getSessionApprovalPolicy = (sessionId: string, signal?: AbortSignal): Promise<SessionApprovalPolicy> =>
  request(`${sessionPath(sessionId)}/approval-grants`, { signal });

export async function revokeSessionApprovalPolicy(
  sessionId: string,
  version: number,
  toolId?: number,
): Promise<SessionApprovalPolicy> {
  const suffix = toolId !== undefined ? `/${toolId}/revoke` : "/revoke";
  await request<void>(`${sessionPath(sessionId)}/approval-grants${suffix}`, {
    method: "POST",
    headers: ifMatchHeader(version),
  });
  return getSessionApprovalPolicy(sessionId);
}

export const deleteSession = (sessionId: string, version = 1): Promise<void> =>
  request(`${sessionPath(sessionId)}/delete`, { method: "POST", headers: ifMatchHeader(version) });

export async function listSessionRuns(
  sessionId: string,
  page = 1,
  signal?: AbortSignal,
  includeSubagents = false,
): Promise<SessionRunPage> {
  const data = await request<SessionRunPage>(
    `/runs?session_id=${encodeURIComponent(sessionId)}&page=${page}&page_size=20${includeSubagents ? "&include_subagents=true" : ""}`,
    { signal },
  );
  return { ...data, items: data.items.map(normalizeRun) };
}

export type AgUiThread = {
  inheritedMessageCount?: number;
  threadId: string;
  version: number;
  messages: Message[];
  approvalPolicy?: SessionApprovalPolicy;
  messageDetails: Record<string, Omit<SessionMessage, "content" | "role">>;
};
export type AgUiStream = { runId: string; after: number; response: Response };

export async function listSessionMessages(
  sessionId: string,
  params?: { before?: string; limit?: number },
  signal?: AbortSignal,
): Promise<SessionMessagesPage> {
  const query = new URLSearchParams();
  if (params?.before) query.set("before", params.before);
  if (params?.limit) query.set("limit", String(params.limit));
  const suffix = query.toString();
  const data = await request<SessionMessagesPage>(
    `${sessionPath(sessionId)}/messages${suffix ? `?${suffix}` : ""}`,
    { signal },
  );
  return {
    ...data,
    items: data.items.map((item) => ({ ...item, create_time: item.created_at ?? item.create_time ?? "" })),
  };
}

/** Reads native v2 cursor-paginated session messages and projects them into the thread view model. */
export async function getAgUiThread(sessionId: string, signal?: AbortSignal): Promise<AgUiThread> {
  const page = await listSessionMessages(sessionId, { limit: 200 }, signal);
  const messages: Message[] = [];
  const messageDetails: Record<string, Omit<SessionMessage, "content" | "role">> = {};
  for (const item of page.items) {
    const id = String(item.id);
    messages.push({ id, role: item.role, content: item.content } as Message);
    const { content: _c, role: _r, ...detail } = item;
    messageDetails[id] = detail;
  }
  return {
    inheritedMessageCount: page.inherited_message_count,
    threadId: sessionId,
    version: page.session_version,
    messages,
    approvalPolicy: page.approval_policy ?? undefined,
    messageDetails,
  };
}

export type SessionRunSubmitBody = {
  content: string;
  model_id?: number | null;
  artifact_ids?: string[];
  context_artifact_ids?: string[];
  skill_ids?: number[];
  mentioned_agent_ids?: number[];
  require_mcp_approval?: boolean;
};

/** Native v2 domain submission endpoint (POST /sessions/{id}/runs with Accept: text/event-stream). */
export async function submitSessionRunStream(
  sessionId: string,
  body: SessionRunSubmitBody,
  idempotencyKey?: string,
  expectedSessionVersion?: number,
): Promise<AgUiStream> {
  const { content, ...rest } = body;
  const headers: Record<string, string> = {
    Accept: "text/event-stream",
    ...idempotencyKeyHeader(idempotencyKey),
    ...(expectedSessionVersion !== undefined ? ifMatchHeader(expectedSessionVersion) : {}),
  };
  const response = await authorizedFetch(`${sessionPath(sessionId)}/runs`, {
    method: "POST",
    headers,
    body: JSON.stringify({ input_text: content, ...rest }),
  });
  if (!response.ok) await readResponse<never>(response);
  const runId = response.headers.get("X-Y-Point-Run-ID");
  const afterHeader = response.headers.get("X-Y-Point-After");
  const after = Number(afterHeader ?? "0");
  if (!response.headers.get("Content-Type")?.includes("text/event-stream") || !response.body || !runId || !Number.isSafeInteger(after) || after < 0) {
    await response.body?.cancel();
    throw new ApiError("运行流响应缺少有效的运行身份或事件流", response.status);
  }
  return { runId, after, response };
}

/** Standard Bearer-authenticated fetch SSE stream for GET /api/v2/runs/{run_id}/stream. */
export async function openRunEventStream(
  runId: string,
  after: number,
  signal?: AbortSignal,
  includeChildren = true,
): Promise<Response> {
  const query = new URLSearchParams({ after: String(after) });
  if (includeChildren) query.set("include_children", "true");
  const response = await authorizedFetch(`/runs/${encodeURIComponent(runId)}/stream?${query}`, {
    method: "GET",
    headers: { Accept: "text/event-stream" },
    signal,
  });
  if (!response.ok) await readResponse<never>(response);
  return response;
}

export const resolveRunInterrupt = (
  runId: string,
  body: {
    interrupt_id: string;
    kind?: InterruptKind;
    decision: InterruptDecision;
    decisions?: InterruptActionDecision[];
    answer?: AskUserAnswer;
    scope?: SessionApprovalScope;
  },
): Promise<RunInterrupt> => {
  const kind = body.kind ?? (body.answer !== undefined ? "user_question" : "tool_approval");
  const payload = kind === "user_question"
    ? { kind: "user_question", decision: body.decision, answer: body.answer }
    : { kind: "tool_approval", decision: body.decision, decisions: body.decisions, scope: body.scope ?? "once" };
  return request(`/runs/${encodeURIComponent(runId)}/interrupts/${encodeURIComponent(body.interrupt_id)}/resolve`, {
    method: "POST",
    body: JSON.stringify(payload),
  });
};

export async function getRunChildren(runId: string, signal?: AbortSignal): Promise<SessionRun[]> {
  const rows = await request<SessionRun[]>(`/runs/${encodeURIComponent(runId)}/children`, { signal });
  return rows.map(normalizeRun);
}

export async function getRun(runId: string, signal?: AbortSignal): Promise<SessionRun> {
  return normalizeRun(await request<SessionRun>(`/runs/${encodeURIComponent(runId)}`, { signal }));
}

export async function getRunInterrupt(runId: string, signal?: AbortSignal): Promise<RunInterrupt> {
  const items = await request<RunInterrupt[]>(`/runs/${encodeURIComponent(runId)}/interrupts`, { signal });
  const chosen = items.find((item) => item.state === "pending") ?? items[0];
  if (!chosen) {
    throw new ApiError("当前没有中断记录", 404, "NOT_FOUND");
  }
  return chosen;
}

export async function cancelRun(runId: string): Promise<SessionRun> {
  return normalizeRun(await request<SessionRun>(`/runs/${encodeURIComponent(runId)}/cancel`, { method: "POST" }));
}

export async function steerRun(runId: string, content: string): Promise<RunSteerResult> {
  return request<RunSteerResult>(`/runs/${encodeURIComponent(runId)}/steer`, {
    method: "POST",
    body: JSON.stringify({ content }),
  });
}

export async function listSessionFiles(
  sessionId: string,
  signal?: AbortSignal,
): Promise<SessionFile[]> {
  return request<SessionFile[]>(`${sessionPath(sessionId)}/files`, { signal });
}

export async function listSessionSubagents(
  sessionId: string,
  signal?: AbortSignal,
): Promise<SubagentThreadSummary[]> {
  return request<SubagentThreadSummary[]>(`${sessionPath(sessionId)}/subagents`, { signal });
}

export async function getSessionSubagentDetail(
  sessionId: string,
  threadId: string,
  signal?: AbortSignal,
): Promise<SubagentThreadDetail> {
  return request<SubagentThreadDetail>(
    `${sessionPath(sessionId)}/subagents/${encodeURIComponent(threadId)}`,
    { signal },
  );
}

export type SubagentRunSubmitBody = {
  content: string;
  artifact_ids?: string[];
  context_artifact_ids?: string[];
  require_mcp_approval?: boolean;
};

/** Direct multi-turn subagent run submission (POST /sessions/{id}/subagents/{thread_id}/runs). */
export async function submitSubagentRunStream(
  sessionId: string,
  threadId: string,
  body: SubagentRunSubmitBody,
  idempotencyKey?: string,
): Promise<AgUiStream> {
  const { content, ...rest } = body;
  const headers: Record<string, string> = {
    Accept: "text/event-stream",
    ...idempotencyKeyHeader(idempotencyKey),
  };
  const response = await authorizedFetch(
    `${sessionPath(sessionId)}/subagents/${encodeURIComponent(threadId)}/runs`,
    {
      method: "POST",
      headers,
      body: JSON.stringify({ input_text: content, ...rest }),
    },
  );
  if (!response.ok) await readResponse<never>(response);
  const runId = response.headers.get("X-Y-Point-Run-ID");
  const afterHeader = response.headers.get("X-Y-Point-After");
  const after = Number(afterHeader ?? "0");
  if (
    !response.headers.get("Content-Type")?.includes("text/event-stream")
    || !response.body
    || !runId
    || !Number.isSafeInteger(after)
    || after < 0
  ) {
    await response.body?.cancel();
    throw new ApiError("子代理运行流响应缺少有效的运行身份或事件流", response.status);
  }
  return { runId, after, response };
}

export async function createAgent(draft: AgentCreatePayload): Promise<Agent> {
  return normalizeAgent(await request<Agent>("/agents", { method: "POST", body: JSON.stringify(draft) }));
}

export async function updateAgent(id: number, version: number, draft: AgentUpdatePayload): Promise<Agent> {
  const { publish_immediately, change_note, ...fields } = draft;
  let updated = normalizeAgent(
    await request<Agent>(`/agents/${id}/update`, {
      method: "POST",
      headers: ifMatchHeader(version),
      body: JSON.stringify(fields),
    }),
  );
  if (publish_immediately) {
    updated = await publishAgentRevision(id, updated.version, change_note ?? null);
  }
  return updated;
}

export type UploadedArtifact = { id: string; filename: string; media_type: string; byte_size: number };
export async function uploadChatFile(file: File): Promise<UploadedArtifact> {
  const form = new FormData();
  form.append("files", file);
  const items = await request<UploadedArtifact[]>("/artifacts", { method: "POST", body: form });
  return items[0];
}

export const checkSessionAttachments = (
  sessionId: string,
  draft: { artifact_ids: string[]; context_artifact_ids: string[] },
): Promise<{ valid: boolean; context_bytes: number }> =>
  request(`${sessionPath(sessionId)}/attachments/validate`, {
    method: "POST",
    body: JSON.stringify({ artifact_ids: draft.artifact_ids, context_artifact_ids: draft.context_artifact_ids }),
  });

export async function importSkillPackage(
  file: File,
  options?: { category?: string | null; visibility?: "private" | "public"; enabled?: boolean },
): Promise<Skill> {
  const form = new FormData();
  form.append("file", file);
  if (options?.category?.trim()) form.append("category", options.category.trim());
  if (options?.visibility) form.append("visibility", options.visibility);
  if (options?.enabled !== undefined) form.append("enabled", String(options.enabled));
  return readResponse(await fileRequest("/skills", { method: "POST", body: form }));
}

export async function uploadSkillVersion(id: number, file: File): Promise<Skill> {
  const form = new FormData();
  form.append("file", file);
  return readResponse(await fileRequest(`/skills/${id}/versions`, { method: "POST", body: form }));
}

export async function readSkillFile(id: number, path: string, version?: number): Promise<Blob> {
  const ver = version !== undefined ? String(version) : "current";
  const params = new URLSearchParams({ path });
  return (await fileRequest(`/skills/${id}/versions/${ver}/files?${params}`)).blob();
}

export async function downloadSkillFile(id: number, path: string, version?: number): Promise<void> {
  const ver = version !== undefined ? String(version) : "current";
  const params = new URLSearchParams({ path, download: "true" });
  await saveFileResponse(await fileRequest(`/skills/${id}/versions/${ver}/files?${params}`), path.split("/").pop() || "resource");
}

export const previewSkillFile = (id: number, path: string, version?: number): Promise<ArtifactPreview> => {
  const ver = version !== undefined ? String(version) : "current";
  return request(`/skills/${id}/versions/${ver}/files/preview?${new URLSearchParams({ path })}`);
};

export type AgentMcpConnection = {
  connection_id: number;
  selection_mode: McpSelectionMode;
  allowed_tool_names: string[];
  approval_mode?: ToolApprovalMode;
};
export type McpConnectionSummary = {
  id: number;
  name: string;
  version: number;
  owner_id: number;
  enabled: boolean;
  approval_mode: Exclude<ToolApprovalMode, "inherit">;
  can_edit: boolean;
  share_version?: number | null;
  share_selection_mode?: McpSelectionMode;
  allow_credentials: boolean;
  tools: (McpConnectionTool & { callability: ToolCallability })[];
};
export type McpConnectionShare = {
  user_id: number;
  username: string;
  version: number;
  selection_mode: McpSelectionMode;
  allowed_tool_names: string[];
  allow_credentials: boolean;
};

export async function listMcpConnectionCatalog(): Promise<McpConnectionSummary[]> {
  const data = await request<{ items: McpConnectionSummary[] }>("/mcp-connections?scope=all&include_tools=true&page=1&page_size=100");
  return data.items;
}

export const listMcpConnectionShares = (id: number): Promise<McpConnectionShare[]> =>
  request(`/mcp-connections/${id}/shares`);

export const saveMcpConnectionShare = (
  id: number,
  userId: number,
  body: { expected_version: number; selection_mode: McpSelectionMode; allowed_tool_names: string[]; allow_credentials: boolean },
): Promise<McpConnectionShare> => {
  const { expected_version, ...payload } = body;
  return request(`/mcp-connections/${id}/shares/${userId}/set`, {
    method: "POST",
    headers: ifMatchHeader(expected_version),
    body: JSON.stringify(payload),
  });
};

export const revokeMcpConnectionShare = (id: number, share: McpConnectionShare): Promise<void> =>
  request(`/mcp-connections/${id}/shares/${share.user_id}/delete`, {
    method: "POST",
    headers: ifMatchHeader(share.version),
  });

export type ToolResultSource = {
  tool_kind?: "mcp" | "script";
  tool_id?: number;
  tool_name: string;
  call_id: string;
  scope: string;
  received_complete: boolean;
  remote_dataset_complete: boolean | null;
  redacted: boolean;
};
export type ToolResultPage = {
  artifact_id: string;
  sha256: string;
  offset: number;
  end_offset: number;
  next_offset: number | null;
  total_characters: number;
  saved_bytes: number;
  text_fragment: string;
  fragment_format: string;
  complete: boolean;
  notice: string;
  source: ToolResultSource;
};
export const getToolResultPage = (id: string, sha256: string, offset = 0, signal?: AbortSignal): Promise<ToolResultPage> =>
  request(
    `/artifacts/${encodeURIComponent(id)}/slices?${new URLSearchParams({ expected_sha256: sha256, offset: String(offset) })}`,
    { signal },
  );

export const listRunArtifacts = (
  id: string,
  options?: { includeChildren?: boolean },
): Promise<(MessageArtifact & { id: string; sha256: string })[]> => {
  const query = options?.includeChildren ? "?include_children=true" : "";
  return request(`/runs/${encodeURIComponent(id)}/artifacts${query}`);
};

// --- Automations (derived from OpenAPI SSOT) ---

type AutomationSchemas = components["schemas"];

export type AutomationTriggerType = AutomationSchemas["AutomationTriggerType"];
export type AutomationState = AutomationSchemas["AutomationState"];
export type AutomationSessionMode = AutomationSchemas["AutomationSessionMode"];
export type AutomationApprovalPolicy = AutomationSchemas["AutomationApprovalPolicy"];
export type AutomationPauseReason = AutomationSchemas["AutomationPauseReason"];
export type AutomationDispatchSource = AutomationSchemas["AutomationDispatchSource"];
export type AutomationDispatchState = AutomationSchemas["AutomationDispatchState"];
export type WebhookAuthMode = AutomationSchemas["WebhookAuthMode"];
export type AutomationStandingGrantTool = AutomationSchemas["AutomationStandingGrantToolOut"];
export type AutomationStandingGrants = AutomationSchemas["AutomationStandingGrantsOut"];
export type AutomationWebhookConfig = AutomationSchemas["AutomationWebhookConfigOut"];
export type AutomationItem = AutomationSchemas["AutomationOut"];
export type AutomationCreateResult = AutomationSchemas["AutomationCreateOut"];
export type AutomationPage = AutomationSchemas["AutomationPageOut"];
export type AutomationCreatePayload = AutomationSchemas["AutomationCreateIn"];
export type AutomationUpdatePayload = AutomationSchemas["AutomationUpdateIn"];
export type AutomationSchedulePreview = AutomationSchemas["AutomationSchedulePreviewOut"];
export type AutomationDispatchItem = AutomationSchemas["AutomationDispatchOut"];
export type AutomationDispatchPage = AutomationSchemas["AutomationDispatchPageOut"];
export type AutomationInboxPage = AutomationSchemas["AutomationInboxPageOut"];
export type AutomationInboxSummary = AutomationSchemas["AutomationInboxSummaryOut"];
export type WebhookSecretRotateResult = AutomationSchemas["WebhookSecretRotateOut"];

const AUTOMATION_INBOX_CHANGED_EVENT = "y-point:automation-inbox-changed";

export function notifyAutomationInboxChanged(): void {
  if (typeof window !== "undefined") {
    window.dispatchEvent(new Event(AUTOMATION_INBOX_CHANGED_EVENT));
  }
}

export function subscribeAutomationInboxChanged(listener: () => void): () => void {
  if (typeof window === "undefined") return () => {};
  window.addEventListener(AUTOMATION_INBOX_CHANGED_EVENT, listener);
  return () => window.removeEventListener(AUTOMATION_INBOX_CHANGED_EVENT, listener);
}

export const listAutomations = (
  params?: { state?: AutomationState; trigger_type?: AutomationTriggerType; q?: string; page?: number; page_size?: number },
  signal?: AbortSignal,
): Promise<AutomationPage> => {
  const query = new URLSearchParams();
  if (params?.state) query.set("state", params.state);
  if (params?.trigger_type) query.set("trigger_type", params.trigger_type);
  if (params?.q?.trim()) query.set("q", params.q.trim());
  if (params?.page) query.set("page", String(params.page));
  if (params?.page_size) query.set("page_size", String(params.page_size));
  const qs = query.toString();
  return request(`/automations${qs ? `?${qs}` : ""}`, { signal });
};

export const getAutomation = (id: string, signal?: AbortSignal): Promise<AutomationItem> =>
  request(`/automations/${encodeURIComponent(id)}`, { signal });

export const createAutomation = (payload: AutomationCreatePayload): Promise<AutomationCreateResult> =>
  request("/automations", { method: "POST", body: JSON.stringify(payload) });

export const updateAutomation = (
  id: string,
  version: number,
  payload: AutomationUpdatePayload,
): Promise<AutomationItem> =>
  request(`/automations/${encodeURIComponent(id)}/update`, {
    method: "POST",
    headers: ifMatchHeader(version),
    body: JSON.stringify(payload),
  });

export const pauseAutomation = (id: string, version: number): Promise<AutomationItem> =>
  request(`/automations/${encodeURIComponent(id)}/pause`, {
    method: "POST",
    headers: ifMatchHeader(version),
  });

export const resumeAutomation = (id: string, version: number): Promise<AutomationItem> =>
  request(`/automations/${encodeURIComponent(id)}/resume`, {
    method: "POST",
    headers: ifMatchHeader(version),
  });

export const deleteAutomation = async (id: string, version: number): Promise<void> => {
  await request(`/automations/${encodeURIComponent(id)}/delete`, {
    method: "POST",
    headers: ifMatchHeader(version),
  });
  notifyAutomationInboxChanged();
};

export const triggerAutomationNow = async (id: string, idempotencyKey: string): Promise<AutomationDispatchItem> => {
  const res = await request<AutomationDispatchItem>(`/automations/${encodeURIComponent(id)}/trigger`, {
    method: "POST",
    headers: { "Idempotency-Key": idempotencyKey },
  });
  notifyAutomationInboxChanged();
  return res;
};

export const previewAutomationSchedule = (
  payload: {
    trigger_type: AutomationTriggerType;
    trigger_config: Record<string, unknown>;
    timezone: string;
    count?: number;
  },
  signal?: AbortSignal,
): Promise<AutomationSchedulePreview> =>
  request("/automations/schedule-preview", {
    method: "POST",
    body: JSON.stringify(payload),
    signal,
  });

export const rotateAutomationWebhookSecret = (id: string, version: number): Promise<WebhookSecretRotateResult> =>
  request(`/automations/${encodeURIComponent(id)}/webhook/rotate-secret`, {
    method: "POST",
    headers: ifMatchHeader(version),
  });

export const revokeAutomationStandingGrants = (
  id: string,
  grantsVersion: number,
  toolId?: number | null,
): Promise<AutomationItem> =>
  request(`/automations/${encodeURIComponent(id)}/standing-grants/revoke`, {
    method: "POST",
    headers: ifMatchHeader(grantsVersion),
    body: JSON.stringify({ tool_id: toolId ?? null }),
  });

export const listAutomationDispatches = (
  id: string,
  params?: { page?: number; page_size?: number },
  signal?: AbortSignal,
): Promise<AutomationDispatchPage> => {
  const query = new URLSearchParams();
  if (params?.page) query.set("page", String(params.page));
  if (params?.page_size) query.set("page_size", String(params.page_size));
  const qs = query.toString();
  return request(`/automations/${encodeURIComponent(id)}/dispatches${qs ? `?${qs}` : ""}`, { signal });
};

export const listAutomationInbox = (
  params?: { filter?: "all" | "unread" | "waiting_approval" | "failed"; page?: number; page_size?: number },
  signal?: AbortSignal,
): Promise<AutomationInboxPage> => {
  const query = new URLSearchParams();
  if (params?.filter) query.set("filter", params.filter);
  if (params?.page) query.set("page", String(params.page));
  if (params?.page_size) query.set("page_size", String(params.page_size));
  const qs = query.toString();
  return request(`/automations/inbox${qs ? `?${qs}` : ""}`, { signal });
};

export const getAutomationInboxSummary = (signal?: AbortSignal): Promise<AutomationInboxSummary> =>
  request("/automations/inbox/summary", { signal });

export const markAutomationDispatchRead = async (dispatchId: string): Promise<void> => {
  await request(`/automations/dispatches/${encodeURIComponent(dispatchId)}/read`, { method: "POST" });
  notifyAutomationInboxChanged();
};

export const markAllAutomationInboxRead = async (): Promise<void> => {
  await request("/automations/inbox/read-all", { method: "POST" });
  notifyAutomationInboxChanged();
};
