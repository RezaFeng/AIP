import { idempotencyKey, ifMatch, request, type Page } from './client';
import type { components } from './schema.generated';

export type Automation = components['schemas']['AutomationOut'];
export type AutomationCreateInput = components['schemas']['AutomationCreateIn'];
export type AutomationCreateResult = components['schemas']['AutomationCreateOut'];
export type AutomationUpdateInput = components['schemas']['AutomationUpdateIn'];
export type AutomationState = components['schemas']['AutomationState'];
export type AutomationTriggerType = components['schemas']['AutomationTriggerType'];
export type AutomationSessionMode = components['schemas']['AutomationSessionMode'];
export type AutomationApprovalPolicy = components['schemas']['AutomationApprovalPolicy'];
export type AutomationPauseReason = components['schemas']['AutomationPauseReason'];
export type AutomationDispatch = components['schemas']['AutomationDispatchOut'];
export type AutomationDispatchSource = components['schemas']['AutomationDispatchSource'];
export type AutomationDispatchState = components['schemas']['AutomationDispatchState'];
export type AutomationInboxPage = components['schemas']['AutomationInboxPageOut'];
export type AutomationInboxSummary = components['schemas']['AutomationInboxSummaryOut'];
export type AutomationSchedulePreviewInput = components['schemas']['AutomationSchedulePreviewIn'];
export type AutomationSchedulePreview = components['schemas']['AutomationSchedulePreviewOut'];
export type AutomationStandingGrants = components['schemas']['AutomationStandingGrantsOut'];
export type AutomationStandingGrantTool = components['schemas']['AutomationStandingGrantToolOut'];
export type AutomationWebhookConfig = components['schemas']['AutomationWebhookConfigOut'];
export type WebhookAuthMode = components['schemas']['WebhookAuthMode'];
export type WebhookSecretRotateResult = components['schemas']['WebhookSecretRotateOut'];

export type InboxFilter = 'all' | 'unread' | 'waiting_approval' | 'failed';
export type AutomationScope = 'personal' | 'space' | 'all';

export interface AutomationListParams {
  scope?: AutomationScope;
  space_id?: string;
  state?: AutomationState;
  trigger_type?: AutomationTriggerType;
  q?: string;
  page?: number;
  page_size?: number;
}

export interface AutomationInboxParams {
  filter?: InboxFilter;
  page?: number;
  page_size?: number;
}

function buildQuery(entries: Record<string, string | number | undefined>) {
  const params = new URLSearchParams();
  for (const [key, value] of Object.entries(entries)) {
    if (value !== undefined && value !== '') params.set(key, String(value));
  }
  const qs = params.toString();
  return qs ? `?${qs}` : '';
}

export const automationApi = {
  list: (params: AutomationListParams = {}) =>
    request<Page<Automation>>(
      `/automations${buildQuery({
        scope: params.scope,
        space_id: params.space_id,
        state: params.state,
        trigger_type: params.trigger_type,
        q: params.q?.trim() || undefined,
        page: params.page ?? 1,
        page_size: params.page_size ?? 20,
      })}`,
    ),

  get: (id: string) => request<Automation>(`/automations/${id}`),

  create: (body: AutomationCreateInput) =>
    request<AutomationCreateResult>('/automations', { method: 'POST', json: body }),

  update: (target: Pick<Automation, 'id' | 'version'>, body: AutomationUpdateInput) =>
    request<Automation>(`/automations/${target.id}/update`, {
      method: 'POST',
      headers: ifMatch(target.version),
      json: body,
    }),

  pause: (target: Pick<Automation, 'id' | 'version'>) =>
    request<Automation>(`/automations/${target.id}/pause`, {
      method: 'POST',
      headers: ifMatch(target.version),
    }),

  resume: (target: Pick<Automation, 'id' | 'version'>) =>
    request<Automation>(`/automations/${target.id}/resume`, {
      method: 'POST',
      headers: ifMatch(target.version),
    }),

  remove: (target: Pick<Automation, 'id' | 'version'>) =>
    request<void>(`/automations/${target.id}/delete`, {
      method: 'POST',
      headers: ifMatch(target.version),
    }),

  trigger: (id: string) =>
    request<AutomationDispatch>(`/automations/${id}/trigger`, {
      method: 'POST',
      headers: idempotencyKey(),
    }),

  dispatches: (id: string, params: { page?: number; page_size?: number } = {}) =>
    request<Page<AutomationDispatch>>(
      `/automations/${id}/dispatches${buildQuery({
        page: params.page ?? 1,
        page_size: params.page_size ?? 20,
      })}`,
    ),

  schedulePreview: (body: AutomationSchedulePreviewInput) =>
    request<AutomationSchedulePreview>('/automations/schedule-preview', {
      method: 'POST',
      json: body,
    }),

  rotateWebhookSecret: (target: Pick<Automation, 'id' | 'version'>) =>
    request<WebhookSecretRotateResult>(`/automations/${target.id}/webhook/rotate-secret`, {
      method: 'POST',
      headers: ifMatch(target.version),
    }),

  /** 撤销常驻工具免审批授权（乐观锁版本号使用 standing_grants.version）。 */
  revokeStandingGrants: (id: string, grantsVersion: number, toolId?: number | null) =>
    request<Automation>(`/automations/${id}/standing-grants/revoke`, {
      method: 'POST',
      headers: ifMatch(grantsVersion),
      json: { tool_id: toolId ?? null },
    }),

  inboxSummary: () => request<AutomationInboxSummary>('/automations/inbox/summary'),

  inbox: (params: AutomationInboxParams = {}) =>
    request<AutomationInboxPage>(
      `/automations/inbox${buildQuery({
        filter: params.filter ?? 'all',
        page: params.page ?? 1,
        page_size: params.page_size ?? 20,
      })}`,
    ),

  markDispatchRead: (dispatchId: string) =>
    request<void>(`/automations/dispatches/${dispatchId}/read`, { method: 'POST' }),

  markAllInboxRead: () => request<void>('/automations/inbox/read-all', { method: 'POST' }),
};
