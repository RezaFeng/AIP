import { ifMatch, request, type Page } from './client';
import type { components } from './schema.generated';

export type ProviderKind = components['schemas']['ProviderKind'];
export type ProviderAuthType = components['schemas']['ProviderAuthType'];
export type ProviderKindInfo = components['schemas']['ProviderKindOut'];
export type Provider = components['schemas']['ProviderOut'];
export type ProviderCreateInput = components['schemas']['ProviderCreateIn'];
export type ProviderUpdateInput = components['schemas']['ProviderUpdateIn'];
export type ProviderReferences = components['schemas']['ProviderReferencesOut'];
export type ProviderDeactivateInput = components['schemas']['ProviderDeactivateIn'];
export type ProviderDeactivateResult = components['schemas']['ProviderDeactivateOut'];
export type ConnectionTest = components['schemas']['ConnectionTestOut'];
export type DiscoveredModel = components['schemas']['DiscoveredModelOut'];
export type ModelDiscovery = components['schemas']['ModelDiscoveryOut'];
export type StandardModel = components['schemas']['StandardModelOut'];

export type ModelKind = components['schemas']['ModelKind'];
export type Capability = components['schemas']['ModelCapability'];
export type ModelDefaultSlot = components['schemas']['ModelDefaultSlot'];
export type ModelProbeStatus = components['schemas']['ModelProbeStatus'];
export type ThinkingMode = components['schemas']['ModelThinkingMode'];
export type Model = components['schemas']['ModelOut'];
export type ModelCreateInput = components['schemas']['ModelCreateIn'];
export type ModelUpdateInput = components['schemas']['ModelUpdateIn'];
export type ModelImportItem = components['schemas']['ModelImportItem'];
export type ModelImportResult = components['schemas']['ModelImportOut'];
export type ModelTestResult = components['schemas']['ModelTestOut'];
export type ModelDefaults = components['schemas']['ModelDefaultsOut'];
export type ModelDefaultsUpdate = components['schemas']['ModelDefaultsUpdateIn'];
export type ModelReferences = components['schemas']['ModelReferencesOut'];
export type ModelAgentReference = components['schemas']['ModelAgentReferenceOut'];
export type ModelMigrationInput = components['schemas']['ModelMigrationIn'];
export type ModelDeactivateResult = components['schemas']['ModelDeactivateOut'];
export type Status = 0 | 1;

/** 表单编辑与导入共用的模型参数结构（仅保存差量人工覆写）。 */
export interface ModelParams {
  display_name: string;
  model_kind: ModelKind;
  capability_overrides: Record<string, boolean>;
  context_window: number | null;
  standard_model: string | null;
  max_output_tokens: number | null;
}

export const providerApi = {
  kinds: () => request<ProviderKindInfo[]>('/providers/kinds'),
  list: () => request<Page<Provider>>('/providers?page=1&page_size=100').then((p) => p.items),
  create: (input: ProviderCreateInput) =>
    request<Provider>('/providers', { method: 'POST', json: input }),
  update: (provider: Pick<Provider, 'id' | 'version'>, input: ProviderUpdateInput) =>
    request<Provider>(`/providers/${provider.id}/update`, {
      method: 'POST',
      headers: ifMatch(provider.version ?? 1),
      json: input,
    }),
  references: (id: number) => request<ProviderReferences>(`/providers/${id}/references`),
  deactivate: (
    provider: Pick<Provider, 'id' | 'version'>,
    input?: ProviderDeactivateInput | null,
  ) =>
    request<ProviderDeactivateResult>(`/providers/${provider.id}/deactivate`, {
      method: 'POST',
      headers: ifMatch(provider.version ?? 1),
      ...(input ? { json: input } : {}),
    }),
  remove: (provider: Pick<Provider, 'id' | 'version'>) =>
    request<void>(`/providers/${provider.id}/delete`, {
      method: 'POST',
      headers: ifMatch(provider.version ?? 1),
    }),
  test: (id: number) => request<ConnectionTest>(`/providers/${id}/test`, { method: 'POST' }),
  discover: (id: number) =>
    request<ModelDiscovery>(`/providers/${id}/discover-models`, { method: 'POST' }),
  standardModels: (
    params: { q?: string; providerId?: string; limit?: number } = {},
    signal?: AbortSignal,
  ) => {
    const query = new URLSearchParams();
    if (params.q?.trim()) query.set('q', params.q.trim());
    if (params.providerId?.trim()) query.set('provider_id', params.providerId.trim());
    if (params.limit !== undefined) query.set('limit', String(params.limit));
    const qs = query.toString();
    return request<StandardModel[]>(`/providers/standard-models${qs ? `?${qs}` : ''}`, { signal });
  },
};

export const modelApi = {
  list: () => request<Page<Model>>('/models?page=1&page_size=100').then((p) => p.items),
  create: (input: ModelCreateInput) => request<Model>('/models', { method: 'POST', json: input }),
  import: (providerId: number, models: ModelImportItem[]) =>
    request<ModelImportResult>('/models/batch-import', {
      method: 'POST',
      json: { provider_id: providerId, models },
    }),
  update: (model: Pick<Model, 'id' | 'version'>, input: ModelUpdateInput) =>
    request<Model>(`/models/${model.id}/update`, {
      method: 'POST',
      headers: ifMatch(model.version ?? 1),
      json: input,
    }),
  references: (id: number) => request<ModelReferences>(`/models/${id}/references`),
  deactivate: (model: Pick<Model, 'id' | 'version'>, migration?: ModelMigrationInput | null) =>
    request<ModelDeactivateResult>(`/models/${model.id}/deactivate`, {
      method: 'POST',
      headers: ifMatch(model.version ?? 1),
      ...(migration ? { json: migration } : {}),
    }),
  remove: (model: Pick<Model, 'id' | 'version'>, migration?: ModelMigrationInput | null) =>
    request<void>(`/models/${model.id}/delete`, {
      method: 'POST',
      headers: ifMatch(model.version ?? 1),
      ...(migration ? { json: migration } : {}),
    }),
  defaults: () => request<ModelDefaults>('/models/defaults'),
  updateDefaults: (input: ModelDefaultsUpdate) =>
    request<ModelDefaults>('/models/defaults/update', { method: 'POST', json: input }),
  probe: (id: number) => request<ModelTestResult>(`/models/${id}/probes`, { method: 'POST' }),
};
