import type { Message, RunAgentInput } from "@ag-ui/core";
import type { AgUiFrame } from "./ag-ui";
const API_ROOT = "/api/v1";
const browserAuthHeaders = { "X-YP-Browser": "1" };
const sessionChannel = new BroadcastChannel("yp:auth");
sessionStorage.removeItem("yp.access_token");
sessionStorage.removeItem("yp.refresh_token");

type Envelope<T> = { code: number; message: string; data: T };

export type User = {
  id: number;
  username: string | null;
  nickname: string | null;
  role: string;
};

export type ModelThinkingMode = "auto" | "enabled" | "disabled";

export type BuiltinCapability = "code_execution" | "subagent_delegation";
export type AgentVisibility = "private" | "public";
export type AgentDelegationMode = "auto_routable" | "explicit_only" | "disabled";
export type AgentWorkspaceMode = "shared" | "readonly";
export type AgentGrantSubjectType = "user" | "role";
export type AgentGrantPermission = "use" | "fork" | "edit";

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
  visibility?: AgentVisibility;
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
  forked_from_agent_id?: number | null;
  skill_ids: number[];
  tool_ids: number[];
  mcp_connections?: AgentMcpConnection[];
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
};

export type MentionedAgent = {
  id: number;
  name: string;
};

export type SharedAgent = Pick<Agent, "id" | "name" | "description" | "icon" | "welcome_message" | "enabled"> & {
  owner_id: number;
  category?: string | null;
  tags?: string[];
  visibility?: AgentVisibility;
  published_revision?: number;
  delegation_mode?: AgentDelegationMode;
  can_fork?: boolean;
  can_edit?: boolean;
};

export type AgentPage = { items: Agent[]; total: number; page: number; page_size: number };
export type SharedAgentPage = { items: SharedAgent[]; total: number; page: number; page_size: number };
export type ProviderAuthType = "none" | "bearer" | "api_key_header" | "static_headers" | "oauth2_client_credentials" | "hmac_ak_sk";
export type ModelKind = "chat" | "embedding" | "rerank" | "ocr";
export type ModelFamily = "general" | "qwen" | "deepseek" | "minimax" | "paddleocr";
export type ModelDefaultSlot = "chat_default" | "summary_default" | "embedding_default" | "rerank_default" | "ocr_default";

export type Model = {
  id: number;
  provider_id: number;
  display_name: string;
  external_id: string;
  model_kind: ModelKind;
  model_family: ModelFamily;
  capabilities: string[];
  verified_capabilities: string[];
  capabilities_verified: boolean;
  availability_failure?: string | null;
  availability_checked_at?: string | null;
  context_window: number | null;
  max_output_tokens: number | null;
  embedding_dimensions: number | null;
  dialect_config: Record<string, unknown>;
  is_default: boolean;
  default_slot: ModelDefaultSlot | null;
  endpoint_count: number;
  status: number | null;
};

export type AgentModelOption = Pick<Model, "id" | "display_name" | "context_window"> & {
  model_kind?: ModelKind;
  model_family?: ModelFamily;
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
  verify_ssl: boolean;
  ca_bundle_path: string | null;
  max_concurrency: number | null;
  remark: string | null;
  status: number | null;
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
  verify_ssl?: boolean;
  ca_bundle_path?: string | null;
  max_concurrency?: number | null;
  remark?: string | null;
  status?: number;
};
export type ModelDraft = {
  provider_id: number;
  external_id: string;
  display_name: string;
  model_kind?: ModelKind;
  model_family?: ModelFamily;
  capabilities: string[];
  context_window?: number | null;
  max_output_tokens?: number | null;
  embedding_dimensions?: number | null;
  dialect_config?: Record<string, unknown>;
  status: number;
};
export type ModelEndpoint = {
  id: number;
  model_id: number;
  provider_id: number;
  external_id: string;
  weight: number;
  priority: number;
  max_concurrency: number | null;
  enabled: boolean;
  remark: string | null;
};
export type ModelEndpointDraft = {
  provider_id: number;
  external_id: string;
  weight?: number;
  priority?: number;
  max_concurrency?: number | null;
  enabled?: boolean;
  remark?: string | null;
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
  endpoint_id?: number | null;
  failure: string | null;
};
export type DiscoveryResult = ProbeResult & {
  models: {
    external_id: string;
    display_name: string;
    inferred_kind: ModelKind;
    inferred_family: ModelFamily;
    already_added: boolean;
  }[];
};
export type CapabilityTestResult = { capability: string; result: ProbeResult; verified_capabilities: string[] };
export type CapabilityBatchTestResult = { results: CapabilityTestResult[]; verified_capabilities: string[] };
export type ModelCall = {
  id: number;
  actor_id: number;
  provider_id: number;
  model_id: number;
  endpoint_id: number | null;
  run_id: string | null;
  external_id: string;
  call_type: string;
  available: boolean;
  latency_ms: number;
  ttft_ms: number | null;
  upstream_status_code: number | null;
  failure: string | null;
  input_tokens: number | null;
  output_tokens: number | null;
  cached_input_tokens: number | null;
  reasoning_tokens: number | null;
  create_time: string;
};
export type ModelCallPage = { records: ModelCall[]; page: number; size: number; total: number };

type Tokens = { access_token: string; session_id: string; expires_in: number };

export class ApiError extends Error {
  constructor(message: string, public status: number, public code?: number, public data?: unknown) {
    super(message);
    this.name = "ApiError";
  }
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
  let payload: Envelope<T> | undefined;
  try {
    payload = (await response.json()) as Envelope<T>;
  } catch {
    throw new ApiError("服务端返回了无法读取的响应", response.status);
  }
  if (!response.ok || payload.code >= 400) {
    throw new ApiError(payload.message || "请求失败", response.status, payload.code, payload.data);
  }
  return payload.data;
}

let refreshing: Promise<boolean> | null = null;

async function refreshSession(): Promise<boolean> {
  if (!refreshing) {
    const generation = sessionGeneration;
    const request = fetch(`${API_ROOT}/auth/browser/refresh`, {
      method: "POST",
      headers: browserAuthHeaders,
    })
      .then(readResponse<Tokens>)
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
        if (refreshing === request) refreshing = null;
      });
    refreshing = request;
  }
  return refreshing;
}

async function authorizedFetch(path: string, init: RequestInit = {}, retry = true): Promise<Response> {
  const sentToken = accessToken;
  const generation = sessionGeneration;
  const headers = new Headers(init.headers);
  if (sentToken) headers.set("Authorization", `Bearer ${sentToken}`);
  if (init.body && !(init.body instanceof FormData)) headers.set("Content-Type", "application/json");
  let response: Response;
  try {
    response = await fetch(`${API_ROOT}${path}`, { ...init, headers });
  } catch {
    throw new ApiError("无法连接服务端", 0);
  }
  if (response.status === 401 && retry && generation === sessionGeneration
    && ((accessToken !== null && accessToken !== sentToken) || await refreshSession())) {
    return authorizedFetch(path, init, false);
  }
  if (response.status === 401 && generation === sessionGeneration && sentToken && sentToken === accessToken && path !== "/auth/login") {
    expireSession();
  }
  return response;
}

export async function request<T>(path: string, init: RequestInit = {}, retry = true): Promise<T> {
  return readResponse<T>(await authorizedFetch(path, init, retry));
}

export async function login(identifier: string, password: string): Promise<User> {
  clearSession();
  const tokens = await request<Tokens>("/auth/login", {
    method: "POST",
    headers: browserAuthHeaders,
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
  return request<User>("/auth/me");
}

export async function logout(): Promise<void> {
  await request<void>("/auth/browser/logout", { method: "POST", headers: browserAuthHeaders }, false);
  clearSession();
  sessionChannel.postMessage("changed");
}

export type ManagedUser = User & { mail: string | null; status: number | null; last_login_at: string | null };
export type AuditEvent = { id: number; actor_id: number | null; target_id: number | null; action: string; create_time: string };

export const listUsers = (page: number): Promise<{ items: ManagedUser[]; total: number }> => request(`/users?page=${page}&page_size=20`);
export const listAuditEvents = (): Promise<AuditEvent[]> => request("/users/audit/events");
export const createUser = (draft: { username: string; password: string; role: string; nickname?: string; mail?: string }): Promise<ManagedUser> =>
  request("/users", { method: "POST", body: JSON.stringify(draft) });
export const setUserStatus = (id: number, status: 0 | 1): Promise<ManagedUser> =>
  request(`/users/${id}`, { method: "PUT", body: JSON.stringify({ status }) });
export const resetUserPassword = (id: number, password: string): Promise<void> =>
  request(`/users/${id}/reset-password`, { method: "POST", body: JSON.stringify({ new_password: password }) });
export async function changePassword(current: string, password: string): Promise<void> {
  await request("/auth/password", { method: "POST", body: JSON.stringify({ current_password: current, new_password: password }) });
  expireSession();
  sessionChannel.postMessage("changed");
}

export function listAgents(page: number): Promise<AgentPage> {
  return request<AgentPage>(`/agents?page=${page}&page_size=20`);
}

export function listSharedAgents(): Promise<SharedAgent[]> {
  return request<SharedAgent[]>("/agents/shared");
}

export function listCatalogAgents(params?: {
  category?: string;
  query?: string;
  page?: number;
  page_size?: number;
}): Promise<SharedAgentPage> {
  const search = new URLSearchParams();
  if (params?.category?.trim()) search.set("category", params.category.trim());
  if (params?.query?.trim()) search.set("query", params.query.trim());
  if (params?.page) search.set("page", String(params.page));
  if (params?.page_size) search.set("page_size", String(params.page_size));
  const suffix = search.toString();
  return request<SharedAgentPage>(suffix ? `/agents/catalog?${suffix}` : "/agents/catalog");
}

export function getCatalogAgent(id: number): Promise<SharedAgent> {
  return request<SharedAgent>(`/agents/catalog/${id}`);
}

export function forkAgent(id: number, name?: string | null): Promise<Agent> {
  return request<Agent>(`/agents/${id}/fork`, {
    method: "POST",
    body: JSON.stringify(name ? { name } : {}),
  });
}

export function getDefaultAgent(signal?: AbortSignal): Promise<DefaultAgentSummary> {
  return request<DefaultAgentSummary>("/agents/default", { signal });
}

export function getAgent(id: number): Promise<Agent> {
  return request<Agent>(`/agents/${id}`);
}

export function getSharedAgent(id: number): Promise<SharedAgent> {
  return request<SharedAgent>(`/agents/shared/${id}`);
}

export function listModels(params?: { provider_id?: number; model_kind?: ModelKind }): Promise<Model[]> {
  const query = new URLSearchParams();
  if (params?.provider_id !== undefined) query.set("provider_id", String(params.provider_id));
  if (params?.model_kind) query.set("model_kind", params.model_kind);
  const suffix = query.toString();
  return request<Model[]>(suffix ? `/models?${suffix}` : "/models");
}

export function listAgentModels(): Promise<AgentModelOption[]> {
  return request<AgentModelOption[]>("/models/available");
}

export const listProviderKinds = (): Promise<ProviderKind[]> => request("/providers/kinds");
export const listProviders = (): Promise<Provider[]> => request("/providers");
export const createProvider = (draft: ProviderDraft): Promise<Provider> => request("/providers", { method: "POST", body: JSON.stringify(draft) });
export const updateProvider = (id: number, draft: Partial<ProviderDraft>): Promise<Provider> => request(`/providers/${id}`, { method: "PUT", body: JSON.stringify(draft) });
export const deleteProvider = (id: number): Promise<void> => request(`/providers/${id}`, { method: "DELETE" });
export const testProvider = (id: number): Promise<ProbeResult> => request(`/providers/${id}/test`, { method: "POST" });
export const discoverModels = (id: number, signal?: AbortSignal): Promise<DiscoveryResult> => request(`/providers/${id}/available-models`, { signal });
export const createModel = (draft: ModelDraft): Promise<Model> => request("/models", { method: "POST", body: JSON.stringify(draft) });
export const updateModel = (id: number, draft: Partial<ModelDraft>): Promise<Model> => request(`/models/${id}`, { method: "PUT", body: JSON.stringify(draft) });
export const deleteModel = (id: number): Promise<void> => request(`/models/${id}`, { method: "DELETE" });
export const setDefaultModel = (id: number, slot?: ModelDefaultSlot): Promise<Model> =>
  request(`/models/${id}/default`, { method: "POST", ...(slot ? { body: JSON.stringify({ slot }) } : {}) });
export const listModelEndpoints = (modelId: number): Promise<ModelEndpoint[]> => request(`/models/${modelId}/endpoints`);
export const addModelEndpoint = (modelId: number, draft: ModelEndpointDraft): Promise<ModelEndpoint> =>
  request(`/models/${modelId}/endpoints`, { method: "POST", body: JSON.stringify(draft) });
export const updateModelEndpoint = (modelId: number, endpointId: number, draft: Partial<Omit<ModelEndpointDraft, "provider_id">>): Promise<ModelEndpoint> =>
  request(`/models/${modelId}/endpoints/${endpointId}`, { method: "PUT", body: JSON.stringify(draft) });
export const deleteModelEndpoint = (modelId: number, endpointId: number): Promise<void> =>
  request(`/models/${modelId}/endpoints/${endpointId}`, { method: "DELETE" });
export const testModel = (id: number): Promise<ProbeResult> => request(`/models/${id}/test`, { method: "POST" });
export const testModelCapability = (id: number, capability: string): Promise<CapabilityTestResult> => request(`/models/${id}/capabilities/test`, { method: "POST", body: JSON.stringify({ capability }) });
export const testModelCapabilitiesBatch = (id: number, capabilities?: string[]): Promise<CapabilityBatchTestResult> =>
  request(`/models/${id}/capabilities/test-batch`, { method: "POST", body: JSON.stringify(capabilities ? { capabilities } : {}) });
export const listModelCalls = (modelId: number, page = 1, size = 20): Promise<ModelCallPage> =>
  request(`/models/${modelId}/calls?page=${page}&size=${size}`);
export const importModels = (
  provider_id: number,
  models: {
    external_id: string;
    display_name?: string;
    model_kind?: ModelKind;
    model_family?: ModelFamily;
    capabilities?: string[];
    context_window?: number | null;
    max_output_tokens?: number | null;
    embedding_dimensions?: number | null;
  }[],
): Promise<{ created: Model[]; skipped_existing: string[] }> => request("/models/import", { method: "POST", body: JSON.stringify({ provider_id, models }) });

export type AgentDraft = {
  name: string;
  description?: string | null;
  category?: string | null;
  tags?: string[];
  visibility?: AgentVisibility;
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
  status: "direct" | "approval_required" | "blocked"; reason: string | null; message: string; action: string | null;
  policy: { tool_policy_version?: number; connection_policy_version?: number | null; mode: string; source: string; requires_approval: boolean; constraints: string[] } | null;
};
export type UserTool = {
  id: number; owner_id: number; name: string; display_name?: string; model_name: string; description: string;
  kind: "script"; visibility: "private" | "public"; enabled: boolean; current_version: number;
  input_schema?: Record<string, unknown>; script_language?: "python" | "bash" | null;
  source_code?: string | null; requires_approval?: boolean;
  verified?: boolean; requirements?: string[]; environment?: ToolEnvironment;
  callability?: ToolCallability; callability_checked_at?: string;
};
export const toolDisplayName = (tool: UserTool): string => tool.display_name || tool.name;
export type ToolDraft = {
  name?: string; display_name?: string; description: string; kind: "script"; visibility: "private" | "public";
  input_schema?: Record<string, unknown> | null; script_language?: "python" | "bash" | null;
  source_code?: string | null; requires_approval?: boolean; requirements?: string[];
};
export type BuiltinTool = {
  model_name: string;
  display_name?: string;
  description: string;
  kind: "builtin";
  visibility: "builtin";
  tier?: "system" | "capability";
  capability_key?: string | null;
};
export type ToolCatalog = {
  builtin: BuiltinTool[];
  user_tools: UserTool[];
};
export type DiscoveredTool = { name: string; description: string; input_schema: Record<string, unknown>; read_only?: boolean | null; annotations?: Record<string, unknown> };
export const listToolCatalog = (): Promise<ToolCatalog> => request("/tools/catalog");
export const getUserTool = (id: number): Promise<UserTool> => request(`/tools/${id}`);
export const createUserTool = (draft: ToolDraft): Promise<UserTool> => request("/tools", { method: "POST", body: JSON.stringify(draft) });
export const updateUserTool = (
  id: number,
  draft: { expected_version: number; enabled?: boolean } & Omit<Partial<ToolDraft>, "name" | "kind" | "script_language">,
): Promise<UserTool> =>
  request(`/tools/${id}`, { method: "PUT", body: JSON.stringify(draft) });
export const retryToolEnvironment = (id: number, expectedVersion: number): Promise<UserTool> =>
  request(`/tools/${id}/environment/retry`, { method: "POST", body: JSON.stringify({ expected_version: expectedVersion }) });
export const deleteUserTool = (id: number): Promise<void> => request(`/tools/${id}`, { method: "DELETE" });
export const testUserTool = (id: number, args: Record<string, unknown>): Promise<{ result: string }> =>
  request(`/tools/${id}/test`, { method: "POST", body: JSON.stringify({ arguments: args }) });

export type McpConnectionTool = {
  id: number; connection_id: number; remote_name: string; description: string;
  input_schema: Record<string, unknown>; output_schema?: Record<string, unknown> | null;
  annotations?: Record<string, unknown>; effect: "read" | "write"; enabled: boolean; synced_at?: string | null;
  callability?: ToolCallability;
};
export type McpConnection = {
  auth_type?: "none" | "bearer" | "api_key"; api_key_header?: string | null; header_names?: string[]; sensitive_header_names?: string[]; has_auth_key?: boolean;
  id: number; name: string; version: number; transport: "streamable_http";
  url: string | null; enabled: boolean; stateful?: boolean;
  has_credentials: boolean; share_credentials: boolean; approval_mode?: Exclude<ToolApprovalMode, "inherit">;
  tools?: McpConnectionTool[];
};
export type McpConnectionDraft = {
  auth_type?: "none" | "bearer" | "api_key"; api_key?: string; api_key_header?: string; headers?: Record<string, string>; sensitive_headers?: Record<string, string | null>;
  name: string; transport: "streamable_http"; url: string;
  bearer_token?: string; share_credentials: boolean; enabled: boolean; stateful?: boolean; approval_mode?: Exclude<ToolApprovalMode, "inherit">;
};
export type McpSyncResult = {
  connection_id: number; total: number; added: number; updated: number; disabled: number; tools: McpConnectionTool[];
};
export const listMcpConnections = (): Promise<McpConnection[]> => request("/mcp-connections");
export const createMcpConnection = (draft: McpConnectionDraft): Promise<McpConnection> =>
  request("/mcp-connections", { method: "POST", body: JSON.stringify(draft) });
export const updateMcpConnection = (id: number, draft: McpConnectionDraft & { expected_version: number; clear_credentials: boolean }): Promise<McpConnection> =>
  request(`/mcp-connections/${id}`, { method: "PUT", body: JSON.stringify(draft) });
export const deleteMcpConnection = (id: number): Promise<void> => request(`/mcp-connections/${id}`, { method: "DELETE" });
export const discoverMcpConnection = (id: number): Promise<DiscoveredTool[]> => request(`/mcp-connections/${id}/discover`, { method: "POST" });
export const syncMcpConnection = (id: number): Promise<McpSyncResult> => request(`/mcp-connections/${id}/sync`, { method: "POST" });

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
  manifest: SkillFile[];
  create_time: string | null;
};
export type SkillDetailData = {
  skill: Skill;
  readonly: boolean;
  versions: SkillVersionSummary[];
};
export const listSkills = (params?: { q?: string; limit?: number }): Promise<Skill[]> => {
  const search = new URLSearchParams();
  if (params?.q?.trim()) search.set("q", params.q.trim());
  if (params?.limit !== undefined) search.set("limit", String(params.limit));
  const suffix = search.toString();
  return request(suffix ? `/skills?${suffix}` : "/skills");
};
export const getSkillDetail = (id: number): Promise<SkillDetailData> => request(`/skills/${id}`);
export const updateSkill = (
  id: number,
  body: { category?: string | null; visibility?: "private" | "public"; enabled?: boolean; current_version?: number },
): Promise<Skill> => request(`/skills/${id}`, { method: "PATCH", body: JSON.stringify(body) });
export const deleteSkill = (id: number): Promise<void> => request(`/skills/${id}`, { method: "DELETE" });

async function fileRequest(path: string, init: RequestInit = {}, retry = true): Promise<Response> {
  const response = await authorizedFetch(path, init, retry);
  if (!response.ok) {
    await readResponse(response);
    throw new ApiError("文件操作失败", response.status);
  }
  return response;
}
export async function downloadSkill(id?: number, version?: number): Promise<void> {
  const suffix = version !== undefined ? `?version=${version}` : "";
  const response = await fileRequest(id ? `/skills/${id}/export${suffix}` : "/skills/template");
  const fallback = id ? (version !== undefined ? `skill-${id}-v${version}.zip` : `skill-${id}.zip`) : "skill-template.zip";
  await saveFileResponse(response, fallback);
}

function downloadFilename(response: Response, fallback: string): string {
  const disposition = response.headers.get("Content-Disposition") || "";
  const encoded = /filename\*=utf-8''([^;]+)/i.exec(disposition);
  const plain = /filename=(?:"([^"]*)"|([^;]+))/i.exec(disposition);
  let filename = plain?.[1] || plain?.[2]?.trim() || fallback;
  if (encoded) {
    try { filename = decodeURIComponent(encoded[1].trim()); } catch { /* Use the plain name or message filename. */ }
  }
  return filename.split(/[\\/]/).pop()?.replace(/[\u0000-\u001f\u007f]/g, "").trim() || "download";
}

async function saveFileResponse(response: Response, fallback: string): Promise<void> {
  // Blob preserves binary data and MIME; even HTML is saved rather than opened in the app.
  const url = URL.createObjectURL(await response.blob());
  const anchor = document.createElement("a");
  anchor.href = url;
  anchor.download = downloadFilename(response, fallback);
  document.body.append(anchor);
  try { anchor.click(); } finally {
    anchor.remove();
    window.setTimeout(() => URL.revokeObjectURL(url), 1000);
  }
}

export async function downloadArtifact(artifactId: string, filename: string): Promise<void> {
  const response = await fileRequest(`/artifacts/${encodeURIComponent(artifactId)}/download`);
  await saveFileResponse(response, filename);
}

export type AgentShare = { user_id: number; username: string };
export type AgentGrant = {
  id: number;
  agent_id: number;
  subject_type: AgentGrantSubjectType;
  subject_id: string;
  subject_label: string;
  permission: AgentGrantPermission;
};
export const searchShareTargets = (query: string): Promise<AgentShare[]> => request(`/agents/share-targets?query=${encodeURIComponent(query)}`);
export const listAgentGrants = (agentId: number): Promise<AgentGrant[]> => request(`/agents/${agentId}/grants`);
export const upsertAgentGrant = (
  agentId: number,
  body: { subject_type: AgentGrantSubjectType; subject_id: string; permission: AgentGrantPermission },
): Promise<AgentGrant> => request(`/agents/${agentId}/grants`, { method: "POST", body: JSON.stringify(body) });
export const revokeAgentGrant = (agentId: number, grantId: number): Promise<void> => request(`/agents/${agentId}/grants/${grantId}`, { method: "DELETE" });
export const deleteAgent = (agentId: number): Promise<void> => request(`/agents/${agentId}`, { method: "DELETE" });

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

export function publishAgentRevision(
  agentId: number,
  expectedVersion: number,
  changeNote?: string | null,
): Promise<Agent> {
  return request<Agent>(`/agents/${agentId}/revisions/publish`, {
    method: "POST",
    body: JSON.stringify({ expected_version: expectedVersion, change_note: changeNote || null }),
  });
}

export function rollbackAgentRevision(
  agentId: number,
  revision: number,
  expectedVersion: number,
  changeNote?: string | null,
): Promise<Agent> {
  return request<Agent>(`/agents/${agentId}/revisions/${revision}/rollback`, {
    method: "POST",
    body: JSON.stringify({ expected_version: expectedVersion, change_note: changeNote || null }),
  });
}

export function getAgentBindingsHealth(agentId: number, signal?: AbortSignal): Promise<AgentBindingsHealth> {
  return request<AgentBindingsHealth>(`/agents/${agentId}/bindings/health`, { signal, cache: "no-store" });
}

export function upgradeAgentBindings(
  agentId: number,
  body: { expected_version: number; upgrade_skills?: boolean; upgrade_tools?: boolean; publish?: boolean },
): Promise<AgentBindingsUpgradeResult> {
  return request<AgentBindingsUpgradeResult>(`/agents/${agentId}/bindings/upgrade`, {
    method: "POST",
    body: JSON.stringify({
      expected_version: body.expected_version,
      upgrade_skills: body.upgrade_skills ?? true,
      upgrade_tools: body.upgrade_tools ?? true,
      publish: body.publish ?? true,
    }),
  });
}

export type SessionApprovalScope = "once" | "tool" | "all";
export type SessionApprovalPolicy = {
  mode: "ask" | "allow_tools" | "allow_all"; version: number;
  tools: { tool_id: number; connection_id?: number; remote_name?: string; name: string }[];
  allow_all_available: boolean; force_approval: boolean;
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
export type SubagentRunSummary = {
  id: string;
  agent_id: number | null;
  agent_name?: string | null;
  display_name: string | null;
  state: string;
  failure_code: string | null;
  interrupt_kind?: InterruptKind | null;
  answer: string;
  partial_content?: string;
  reasoning_content?: string;
  metrics?: RunMetrics | null;
  calls?: RunCall[];
  artifacts: MessageArtifact[];
  create_time?: string;
  finished_at?: string | null;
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

export type MessageArtifact = { tool_result?: ToolResultSource | null; sha256?: string; byte_size?: number; artifact_id: string; filename: string; available: boolean; included_in_context?: boolean };
export type TaskItemStatus = "pending" | "in_progress" | "completed" | "failed" | "skipped";
export type TaskListItem = { id: string; title: string; status: TaskItemStatus };
export type TaskListSnapshot = { version: number; revision: number; items: TaskListItem[] };
export type RunCall = {
  call_id: string;
  kind: "skill" | "tool" | "mcp" | "plan";
  name: string;
  status: "running" | "succeeded" | "failed" | "interrupted";
  sequence: number;
  task_id?: string | null;
  started_at?: string | null;
  finished_at?: string | null;
  elapsed_ms?: number | null;
  failure_code?: string | null;
  failure_reason?: string | null;
};
export type SessionMetrics = {
  run_count: number; active_run_count: number; elapsed_ms: number; total_tokens: number | null;
  missing_duration_runs: number; calculated_at: string;
};
export type RunMetrics = { prompt_version?: number | null; context_budget?: ContextBudget | null; elapsed_ms: number | null; total_tokens: number | null };
export type SessionModelOption = {
  id: number; display_name: string; provider_name: string; verified_capabilities: string[];
  context_window: number | null; selectable: boolean; reason: string | null; notice: string | null;
};
export type SessionMessage = {
  inherited?: boolean;
  model_id?: number | null;
  model_name?: string | null;
  provider_name?: string | null;
  id: number;
  run_id: string;
  role: "user" | "assistant";
  content: string;
  create_time: string;
  attachments: MessageArtifact[];
  artifacts: MessageArtifact[];
  calls?: RunCall[];
  reasoning_content?: string;
  partial_content?: string;
  run_state?: string | null;
  failure_code?: string | null;
  metrics?: RunMetrics | null;
  task_list?: TaskListSnapshot | null;
  subagents?: SubagentRunSummary[];
  mentioned_agents?: MentionedAgent[];
};
export type RunDiagnosticPhase = "queued" | "interrupted" | "waiting_for_model" | "model_responding" | "executing_tool" | "cancelling" | "executor_lease_expired" | "terminal" | "unknown";
export type RunDiagnostics = {
  phase: RunDiagnosticPhase;
  reason_code: "queue_deadline_reached" | "lease_expired" | "insufficient_evidence" | null;
  observed_at: string;
  phase_started_at: string | null;
  queue_wait_ms: number | null;
};
export type SessionRun = {
  context_budget?: ContextBudget | null;
  task_list?: TaskListSnapshot | null;
  agent_builtin_capabilities?: BuiltinCapability[];
  reported_total_tokens?: number;
  model_id?: number | null;
  id: string;
  session_id: string | null;
  agent_id: number | null;
  parent_run_id?: string | null;
  display_name?: string | null;
  run_kind?: "main" | "subagent";
  interrupt_kind?: InterruptKind | null;
  state: string;
  failure_code: string | null;
  create_time: string;
  update_time: string;
  event_seq?: number;
  diagnostics?: RunDiagnostics;
  prompt_version?: number | null;
  model_call_count?: number;
  max_model_calls?: number | null;
  tool_call_count?: number;
  max_tool_calls?: number | null;
  max_total_tokens?: number | null;
};
export type RunMessage = Pick<SessionMessage, "role" | "content" | "create_time" | "attachments" | "artifacts">;
export type WorkerStatus = {
  worker_available: boolean;
  active_workers: number;
  latest_heartbeat_at: string | null;
  queued_runs: number;
  oldest_queued_seconds: number | null;
  expired_running_runs: number;
  window_started_at?: string;
  window_ended_at?: string;
  run_failure_rate?: number | null;
  run_sample_count?: number;
  avg_tool_duration_ms?: number | null;
  tool_sample_count?: number;
};
export type InterruptKind = "tool_approval" | "user_question" | "delegation";
export type InterruptState = "pending" | "resolved" | "cancelled" | "expired";
export type InterruptDecision = "approve" | "reject" | "reject_continue" | "stop" | "resolve" | "answer";
export type InterruptActionDecision = { action_id: string; decision: "approve" | "reject" | "stop" };
export type InterruptAction = {
  name: string; arguments_hash: string; action_id?: string | null;
  preview?: Record<string, string | number> | null; resource_id?: string | null; resource_name?: string | null;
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
  id: string; run_id: string; kind: InterruptKind; state: InterruptState;
  payload: { actions?: InterruptAction[]; question?: AskUserQuestion };
  resolution?: { decision?: InterruptDecision | null; decisions?: string[] | null; answer?: AskUserAnswer | null; scope?: SessionApprovalScope | null } | null;
  allowed_scopes: SessionApprovalScope[];
  expires_at: string | null; resolved_at: string | null;
};
export type SessionRunPage = { items: SessionRun[]; total: number; page: number; page_size: number };

function sessionPath(sessionId?: string): string {
  return `/sessions${sessionId ? `/${encodeURIComponent(sessionId)}` : ""}`;
}

export const listChatAgents = (signal?: AbortSignal): Promise<ChatAgentOption[]> =>
  request("/sessions/agents", { signal });

export const listGeneralModels = (signal?: AbortSignal): Promise<SessionModelOption[]> =>
  request("/sessions/models", { signal });

export function listSessions(params?: {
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
  if (params?.search?.trim()) query.set("search", params.search.trim());
  return request(`${sessionPath()}?${query}`, { signal });
}

export const createSession = (draft: { title?: string; model_id?: number | null }): Promise<AgentSession> =>
  request(sessionPath(), { method: "POST", body: JSON.stringify(draft) });

export const createSessionBranch = (sessionId: string, runId: string, branchId: string): Promise<AgentSession> =>
  request(`${sessionPath(sessionId)}/runs/${encodeURIComponent(runId)}/branches`, {
    method: "POST",
    body: JSON.stringify({ branch_id: branchId }),
  });

export const getSession = (sessionId: string, signal?: AbortSignal): Promise<AgentSession> =>
  request(sessionPath(sessionId), { signal });

export const listSessionModels = (sessionId: string, signal?: AbortSignal): Promise<SessionModelOption[]> =>
  request(`${sessionPath(sessionId)}/models`, { signal });

export const updateSession = (
  session: AgentSession,
  changes: { title?: string; archived?: boolean; model_id?: number },
): Promise<AgentSession> =>
  request(sessionPath(session.id), {
    method: "PUT",
    body: JSON.stringify({ ...changes, expected_version: session.version }),
  });

export const getSessionApprovalPolicy = (sessionId: string, signal?: AbortSignal): Promise<SessionApprovalPolicy> =>
  request(`${sessionPath(sessionId)}/approval-policy`, { signal });

export const revokeSessionApprovalPolicy = (
  sessionId: string,
  version: number,
  toolId?: number,
): Promise<SessionApprovalPolicy> =>
  request(`${sessionPath(sessionId)}/approval-policy?expected_version=${version}${toolId ? `&tool_id=${toolId}` : ""}`, {
    method: "DELETE",
  });

export const deleteSession = (sessionId: string): Promise<void> =>
  request(sessionPath(sessionId), { method: "DELETE" });

export const getSessionMetrics = (sessionId: string, signal?: AbortSignal): Promise<SessionMetrics> =>
  request(`${sessionPath(sessionId)}/metrics`, { signal });

export const listSessionRuns = (
  sessionId: string,
  page = 1,
  signal?: AbortSignal,
  includeSubagents = false,
): Promise<SessionRunPage> =>
  request(`${sessionPath(sessionId)}/runs?page=${page}&page_size=20${includeSubagents ? "&include_subagents=true" : ""}`, { signal });

export type AgUiThread = {
  inheritedMessageCount?: number;
  threadId: string;
  version: number;
  messages: Message[];
  approvalPolicy?: SessionApprovalPolicy;
  messageDetails: Record<string, Omit<SessionMessage, "content" | "role">>;
};
export type AgUiStream = { runId: string; after: number; response: Response };
export const getAgUiThread = (sessionId: string, signal?: AbortSignal): Promise<AgUiThread> =>
  request(`/ag-ui/threads/${encodeURIComponent(sessionId)}`, { signal });

/** Submit exactly one protocol attempt. Network retries reuse the original input and IDs. */
export const openAgUiRun = (input: RunAgentInput) => openAgUiStream("/ag-ui", input);

export const resolveRunInterrupt = (
  runId: string,
  body: {
    interrupt_id: string;
    decision: InterruptDecision;
    decisions?: InterruptActionDecision[];
    answer?: AskUserAnswer;
    scope?: SessionApprovalScope;
  },
): Promise<RunInterrupt> =>
  request(`/runs/${encodeURIComponent(runId)}/interrupt`, {
    method: "POST",
    body: JSON.stringify(body),
  });

export const getRunChildren = (runId: string, signal?: AbortSignal): Promise<SessionRun[]> =>
  request(`/runs/${encodeURIComponent(runId)}/children`, { signal });

async function openAgUiStream(path: string, input: RunAgentInput): Promise<AgUiStream> {
  const response = await authorizedFetch(path, {
    method: "POST", headers: { Accept: "text/event-stream" }, body: JSON.stringify(input),
  });
  if (!response.ok) await readResponse<never>(response);
  const runId = response.headers.get("X-Y-Point-Run-ID");
  const afterHeader = response.headers.get("X-Y-Point-After");
  const after = Number(afterHeader);
  if (!response.headers.get("Content-Type")?.includes("text/event-stream") || !response.body
    || !runId || afterHeader === null || !Number.isSafeInteger(after) || after < 0) {
    await response.body?.cancel();
    throw new ApiError("AG-UI 响应缺少有效的运行身份或事件流", response.status);
  }
  return { runId, after, response };
}

export const getRunCalls = (runId: string, signal?: AbortSignal): Promise<RunCall[]> => request(`/runs/${encodeURIComponent(runId)}/calls`, { signal });
export const getRunMessages = (runId: string, signal?: AbortSignal): Promise<RunMessage[]> => request(`/runs/${encodeURIComponent(runId)}/messages`, { signal });
export const getRun = (runId: string, signal?: AbortSignal): Promise<SessionRun> => request(`/runs/${encodeURIComponent(runId)}`, { signal });
export const getWorkerStatus = (signal?: AbortSignal): Promise<WorkerStatus> => request("/runs/workers/status", { signal });
export const getRunInterrupt = (runId: string, signal?: AbortSignal): Promise<RunInterrupt> => request(`/runs/${encodeURIComponent(runId)}/interrupt`, { signal });
export const cancelRun = (runId: string): Promise<SessionRun> => request(`/runs/${encodeURIComponent(runId)}/cancel`, { method: "POST" });
export const issueRunStreamTicket = (runId: string): Promise<{ expires_in: number }> => request(`/runs/${encodeURIComponent(runId)}/stream-ticket`, { method: "POST" });
export type AgUiSnapshot = { resources_complete?: boolean; run: SessionRun; events: AgUiFrame[]; next_after: number; latest_sequence: number; through: number; has_more: boolean };
export const getAgUiSnapshot = (runId: string, after: number, through?: number, signal?: AbortSignal): Promise<AgUiSnapshot> =>
  request(`/runs/${encodeURIComponent(runId)}/ag-ui/snapshot?after=${after}${through === undefined ? "" : `&through=${through}`}`, { signal });
export const runStreamUrl = (runId: string, after: number): string => `${API_ROOT}/runs/${encodeURIComponent(runId)}/stream?after=${after}`;

export function createAgent(draft: AgentCreatePayload): Promise<Agent> {
  return request<Agent>("/agents", { method: "POST", body: JSON.stringify(draft) });
}

export function updateAgent(id: number, version: number, draft: AgentUpdatePayload): Promise<Agent> {
  return request<Agent>(`/agents/${id}`, {
    method: "PUT",
    body: JSON.stringify({ ...draft, expected_version: version }),
  });
}


export type UploadedArtifact = { id: string; filename: string; media_type: string; byte_size: number };
export async function uploadChatFile(file: File): Promise<UploadedArtifact> {
  const form = new FormData(); form.append("files", file);
  const items = await request<UploadedArtifact[]>("/artifacts/uploads", { method: "POST", body: form });
  return items[0];
}
export const checkSessionAttachments = (
  sessionId: string,
  draft: { artifact_ids: string[]; context_artifact_ids: string[] },
): Promise<{ valid: boolean; context_bytes: number }> =>
  request(`${sessionPath(sessionId)}/attachments/check`, {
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
  return readResponse(await fileRequest("/skills/import", { method: "POST", body: form }));
}
export async function uploadSkillVersion(id: number, file: File): Promise<Skill> {
  const form = new FormData();
  form.append("file", file);
  return readResponse(await fileRequest(`/skills/${id}/versions`, { method: "POST", body: form }));
}
export async function readSkillFile(id: number, path: string, version?: number): Promise<Blob> {
  const params = new URLSearchParams({ path });
  if (version !== undefined) params.set("version", String(version));
  return (await fileRequest(`/skills/${id}/files?${params}`)).blob();
}
export async function downloadSkillFile(id: number, path: string, version?: number): Promise<void> {
  const params = new URLSearchParams({ path, download: "true" });
  if (version !== undefined) params.set("version", String(version));
  await saveFileResponse(await fileRequest(`/skills/${id}/files?${params}`), path.split("/").pop() || "resource");
}
export const previewSkillFile = (id: number, path: string, version?: number): Promise<ArtifactPreview> =>
  request(`/skills/${id}/files/preview?${new URLSearchParams({ path, ...(version === undefined ? {} : { version: String(version) }) })}`);


export type AgentMcpConnection = {
  connection_id: number;
  selection_mode: McpSelectionMode;
  allowed_tool_names: string[];
  approval_mode?: ToolApprovalMode;
};
export type McpConnectionSummary = {
  id: number; name: string; version: number; owner_id: number; enabled: boolean;
  approval_mode: Exclude<ToolApprovalMode, "inherit">; can_edit: boolean;
  share_version?: number | null; share_selection_mode?: McpSelectionMode; allow_credentials: boolean;
  tools: (McpConnectionTool & { callability: ToolCallability })[];
};
export type McpConnectionShare = {
  user_id: number; username: string; version: number;
  selection_mode: McpSelectionMode; allowed_tool_names: string[]; allow_credentials: boolean;
};
export const listMcpConnectionCatalog = (): Promise<McpConnectionSummary[]> => request("/mcp-connections/catalog");
export const listMcpConnectionShares = (id: number): Promise<McpConnectionShare[]> => request(`/mcp-connections/${id}/shares`);
export const saveMcpConnectionShare = (
  id: number,
  userId: number,
  body: { expected_version: number; selection_mode: McpSelectionMode; allowed_tool_names: string[]; allow_credentials: boolean },
): Promise<McpConnectionShare> =>
  request(`/mcp-connections/${id}/shares/${userId}`, { method: "PUT", body: JSON.stringify(body) });
export const revokeMcpConnectionShare = (id: number, share: McpConnectionShare): Promise<void> =>
  request(`/mcp-connections/${id}/shares/${share.user_id}?expected_version=${share.version}`, { method: "DELETE" });

export type ContextBudget = {
  tool_loading?: { mode: "dynamic"; available_deferred_tools: number; loaded_deferred_tools: number };
  estimator: string; scope?: "complete_request" | "current_input_lower_bound"; estimated_input_tokens: number; serialized_input_bytes: number;
  context_window: number | null; output_reserve_tokens: number | null; input_limit_tokens: number | null;
  fits: boolean | null; components: Record<string, { bytes: number; tokens: number }>; notice: string; suggestions: string[];
};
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
export type ToolResultPage = { artifact_id: string; sha256: string; offset: number; end_offset: number; next_offset: number | null;
  total_characters: number; saved_bytes: number; text_fragment: string; fragment_format: string; complete: boolean; notice: string; source: ToolResultSource };
export const getToolResultPage = (id: string, sha256: string, offset = 0, signal?: AbortSignal): Promise<ToolResultPage> =>
  request(`/artifacts/${encodeURIComponent(id)}/result-page?${new URLSearchParams({ expected_sha256: sha256, offset: String(offset) })}`, { signal });
export const listRunArtifacts = (id: string): Promise<(MessageArtifact & { id: string; sha256: string })[]> => request(`/artifacts?run_id=${encodeURIComponent(id)}`);
