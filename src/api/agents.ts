import { ifMatch, request, type Page } from './client';
import type { Model } from './models';
import type { components } from './schema.generated';

export type ThinkingMode = components['schemas']['ModelThinkingMode'];
export type AgentConnection = components['schemas']['AgentMcpConnectionIn'];
export type Agent = components['schemas']['AgentOut'];
export type AgentCreateInput = components['schemas']['AgentCreateIn'];
export type AgentUpdateInput = components['schemas']['AgentUpdateIn'];
export type BindingsHealth = components['schemas']['AgentBindingsHealthOut'];
export type OutdatedBinding = components['schemas']['AgentOutdatedBindingOut'];
export type BindingsUpgradeInput = components['schemas']['AgentBindingsUpgradeIn'];
export type BindingsUpgradeResult = components['schemas']['AgentBindingsUpgradeOut'];
export type DefaultAgentSummary = components['schemas']['DefaultAgentSummaryOut'];

/** 每个智能体最多关联的技能数（y-point 限制）。 */
export const MAX_AGENT_SKILLS = 16;

export type AvailableModel = Model;

export const agentApi = {
  listMine: () =>
    request<Page<Agent>>('/agents?scope=mine&page=1&page_size=100').then((p) => p.items),
  listPublic: () =>
    request<Page<Agent>>('/agents?scope=public&page=1&page_size=100').then((p) => p.items),
  listUsable: () =>
    request<Page<Agent>>('/agents?scope=usable&enabled=true&page=1&page_size=100').then(
      (p) => p.items,
    ),
  get: (id: number) => request<Agent>(`/agents/${id}`),
  create: (draft: AgentCreateInput) => request<Agent>('/agents', { method: 'POST', json: draft }),
  update: (agent: Pick<Agent, 'id' | 'version'>, changes: AgentUpdateInput) =>
    request<Agent>(`/agents/${agent.id}/update`, {
      method: 'POST',
      headers: ifMatch(agent.version),
      json: changes,
    }),
  remove: (agent: Pick<Agent, 'id' | 'version'>) =>
    request<void>(`/agents/${agent.id}/delete`, {
      method: 'POST',
      headers: ifMatch(agent.version),
    }),
  bindingsHealth: (id: number) => request<BindingsHealth>(`/agents/${id}/bindings/health`),
  upgradeBindings: (
    agent: Pick<Agent, 'id' | 'version'>,
    options: BindingsUpgradeInput = { upgrade_skills: true },
  ) =>
    request<BindingsUpgradeResult>(`/agents/${agent.id}/bindings/upgrade`, {
      method: 'POST',
      headers: ifMatch(agent.version),
      json: options,
    }),
  availableModels: () =>
    request<Page<AvailableModel>>(
      '/models?available_only=true&model_kind=chat&page=1&page_size=100',
    ).then((p) => p.items),
  defaultAgent: () => request<DefaultAgentSummary>('/platform/default-agent'),
  updateDefaultAgent: (version: number, changes: AgentUpdateInput) =>
    request<Agent>('/platform/default-agent/update', {
      method: 'POST',
      headers: ifMatch(version),
      json: changes,
    }),
};
