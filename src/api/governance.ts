import { ifMatch, request } from './client';
import type { components } from './schema.generated';

type Schemas = components['schemas'];

export type AssetOwnerScope = Schemas['AssetOwnerScope'];
export type AssetPublishStatus = Schemas['AssetPublishStatus'];
export type ResourceType = Schemas['ResourceType'];
export type GranteeType = Schemas['GranteeType'];
export type GrantAccessLevel = Schemas['GrantAccessLevel'];
export type ApprovalTicketKind = Schemas['ApprovalTicketKind'];
export type ApprovalTicketState = Schemas['ApprovalTicketState'];
export type ApprovalChainStep = Schemas['ApprovalChainStepOut'];
export type ApprovalTicket = Schemas['ApprovalTicketOut'];
export type ApprovalTicketPage = Schemas['ApprovalTicketPageOut'];
export type ApprovalTicketDecisionInput = Schemas['ApprovalTicketDecisionIn'];
export type ResourceGrant = Schemas['ResourceGrantOut'];
export type ResourceGrantUpsertInput = Schemas['ResourceGrantUpsertIn'];
export type PublicationGrantItemInput = Schemas['PublicationGrantItemIn'];
export type PublicationPreviewInput = Schemas['PublicationPreviewIn'];
export type PublicationPreviewResult = Schemas['PublicationPreviewOut'];
export type PublicationDependencyWarning = Schemas['PublicationDependencyWarningOut'];
export type PublicationSubmitInput = Schemas['PublicationSubmitIn'];
export type PublicationSubmitResult = Schemas['PublicationSubmitOut'];
export type UnpublishInput = Schemas['UnpublishIn'];
export type UnpublishResult = Schemas['UnpublishOut'];

export type ApprovalTicketScope = 'mine' | 'pending_my_review' | 'all';

export interface ApprovalTicketListParams {
  scope?: ApprovalTicketScope;
  state?: ApprovalTicketState;
  ticket_kind?: ApprovalTicketKind;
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

export const governanceApi = {
  listGrants: (params: {
    resource_type: ResourceType;
    resource_id: number;
    grantee_type?: GranteeType;
  }) =>
    request<ResourceGrant[]>(
      `/governance/grants${buildQuery({
        resource_type: params.resource_type,
        resource_id: params.resource_id,
        grantee_type: params.grantee_type,
      })}`,
    ),

  upsertGrant: (body: ResourceGrantUpsertInput) =>
    request<ResourceGrant>('/governance/grants/upsert', {
      method: 'POST',
      json: body,
    }),

  revokeGrant: (grant: Pick<ResourceGrant, 'id' | 'version'>) =>
    request<void>(`/governance/grants/${grant.id}/revoke`, {
      method: 'POST',
      headers: ifMatch(grant.version),
    }),

  previewPublication: (body: PublicationPreviewInput) =>
    request<PublicationPreviewResult>('/governance/publications/preview', {
      method: 'POST',
      json: body,
    }),

  submitPublication: (body: PublicationSubmitInput) =>
    request<PublicationSubmitResult>('/governance/publications/submit', {
      method: 'POST',
      json: body,
    }),

  unpublish: (body: UnpublishInput) =>
    request<UnpublishResult>('/governance/publications/unpublish', {
      method: 'POST',
      json: body,
    }),

  listApprovalTickets: (params: ApprovalTicketListParams = {}) =>
    request<ApprovalTicketPage>(
      `/governance/approval-tickets${buildQuery({
        scope: params.scope ?? 'mine',
        state: params.state,
        ticket_kind: params.ticket_kind,
        page: params.page ?? 1,
        page_size: params.page_size ?? 20,
      })}`,
    ),

  getApprovalTicket: (ticketId: string) =>
    request<ApprovalTicket>(`/governance/approval-tickets/${encodeURIComponent(ticketId)}`),

  approveTicket: (ticket: Pick<ApprovalTicket, 'id' | 'version'>, comment = '') =>
    request<ApprovalTicket>(
      `/governance/approval-tickets/${encodeURIComponent(ticket.id)}/approve`,
      {
        method: 'POST',
        headers: ifMatch(ticket.version),
        json: { comment } satisfies ApprovalTicketDecisionInput,
      },
    ),

  rejectTicket: (ticket: Pick<ApprovalTicket, 'id' | 'version'>, comment: string) =>
    request<ApprovalTicket>(
      `/governance/approval-tickets/${encodeURIComponent(ticket.id)}/reject`,
      {
        method: 'POST',
        headers: ifMatch(ticket.version),
        json: { comment } satisfies ApprovalTicketDecisionInput,
      },
    ),

  cancelTicket: (ticket: Pick<ApprovalTicket, 'id' | 'version'>) =>
    request<ApprovalTicket>(
      `/governance/approval-tickets/${encodeURIComponent(ticket.id)}/cancel`,
      {
        method: 'POST',
        headers: ifMatch(ticket.version),
      },
    ),
};
