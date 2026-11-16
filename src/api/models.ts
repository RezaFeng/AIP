import { request } from './client';

export type ProviderKind =
  'openai_compatible' | 'openai' | 'anthropic' | 'ollama' | 'azure_openai' | 'gemini' | 'bedrock';

export type Capability =
  | 'text'
  | 'embedding'
  | 'vision'
  | 'tools'
  | 'streaming'
  | 'structured_output'
  | 'reasoning_summary';

export type ProbeCapability = Exclude<Capability, 'embedding'>;

export type Status = 0 | 1;

export type ConnectionFailure =
  | 'authentication'
  | 'rate_limit'
  | 'model_list_unavailable'
  | 'timeout'
  | 'network'
  | 'upstream'
  | 'invalid_response';

export interface ProviderKindInfo {
  kind: ProviderKind;
  display_name: string;
  required_fields: string[];
  optional_fields: string[];
  suggested_base_url: string | null;
}

export interface Provider {
  id: number;
  name: string;
  kind: ProviderKind;
  base_url: string;
  has_api_key: boolean;
  has_custom_headers: boolean;
  api_version: string | null;
  region: string | null;
  timeout_seconds: number;
  remark: string | null;
  status: Status;
}

export interface ProviderInput {
  name: string;
  kind: ProviderKind;
  base_url?: string | null;
  /** 编辑时省略表示保留原密钥。 */
  api_key?: string;
  api_version?: string | null;
  region?: string | null;
  timeout_seconds?: number;
  remark?: string | null;
}

export interface ConnectionTest {
  available: boolean;
  latency_ms: number;
  failure: ConnectionFailure | null;
}

export interface DiscoveredModel {
  external_id: string;
  display_name: string;
  already_added: boolean;
}

export interface ModelDiscovery extends ConnectionTest {
  models: DiscoveredModel[];
}

/** 价格单位：每百万 Token。 */
export interface ModelParams {
  display_name: string;
  capabilities: Capability[];
  context_window: number | null;
  input_price: string | null;
  output_price: string | null;
  price_currency: string;
}

export interface Model extends ModelParams {
  id: number;
  provider_id: number;
  external_id: string;
  verified_capabilities: Capability[];
  embedding_dimensions: number | null;
  is_default: boolean;
  status: Status;
}

export interface ModelTest {
  available: boolean;
  latency_ms: number;
  /** 失败原因代码，取值见 failureLabels；嵌入测试可能返回其他代码。 */
  failure: string | null;
}

interface EmbeddingTest {
  success: boolean;
  failure_code: string | null;
  latency_ms: number;
}

export const providerApi = {
  kinds: () => request<ProviderKindInfo[]>('/providers/kinds'),
  list: () => request<Provider[]>('/providers'),
  create: (input: ProviderInput) =>
    request<Provider>('/providers', { method: 'POST', json: input }),
  update: (id: number, input: Partial<ProviderInput> & { status?: Status }) =>
    request<Provider>(`/providers/${id}`, { method: 'PUT', json: input }),
  remove: (id: number) => request<void>(`/providers/${id}`, { method: 'DELETE' }),
  test: (id: number) => request<ConnectionTest>(`/providers/${id}/test`, { method: 'POST' }),
  discover: (id: number) => request<ModelDiscovery>(`/providers/${id}/available-models`),
};

export const modelApi = {
  list: () => request<Model[]>('/models'),
  import: (providerId: number, models: (ModelParams & { external_id: string })[]) =>
    request<{ created: Model[]; skipped_existing: string[] }>('/models/import', {
      method: 'POST',
      json: { provider_id: providerId, models },
    }),
  update: (id: number, input: Partial<ModelParams> & { status?: Status }) =>
    request<Model>(`/models/${id}`, { method: 'PUT', json: input }),
  remove: (id: number) => request<void>(`/models/${id}`, { method: 'DELETE' }),
  setDefault: (id: number) => request<Model>(`/models/${id}/default`, { method: 'POST' }),
  test: (id: number) => request<ModelTest>(`/models/${id}/test`, { method: 'POST' }),
  testCapability: (id: number, capability: ProbeCapability) =>
    request<{ result: ModelTest }>(`/models/${id}/capabilities/test`, {
      method: 'POST',
      json: { capability },
    }),
  testEmbedding: (id: number) =>
    request<EmbeddingTest>(`/models/${id}/embedding-test`, { method: 'POST' }).then(
      (r): ModelTest => ({
        available: r.success,
        latency_ms: r.latency_ms,
        failure: r.failure_code,
      }),
    ),
};
