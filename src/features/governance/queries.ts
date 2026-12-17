import { keepPreviousData, useQuery, useQueryClient } from '@tanstack/react-query';
import { useCallback } from 'react';
import { governanceApi, type ApprovalTicketListParams, type ResourceType } from '@/api/governance';

export const governanceKeys = {
  all: ['governance'] as const,
  grants: (resourceType: ResourceType, resourceId: number) =>
    ['governance', 'grants', resourceType, resourceId] as const,
  ticketsAll: ['governance', 'approval-tickets'] as const,
  tickets: (params: ApprovalTicketListParams) =>
    ['governance', 'approval-tickets', params] as const,
  ticket: (ticketId: string) => ['governance', 'approval-ticket', ticketId] as const,
  pendingReviewCount: ['governance', 'approval-tickets', 'pending-count'] as const,
};

export function useResourceGrants(
  resourceType: ResourceType | undefined,
  resourceId: number | undefined,
  enabled = true,
) {
  return useQuery({
    queryKey: governanceKeys.grants(resourceType ?? 'agent', resourceId ?? 0),
    queryFn: () =>
      governanceApi.listGrants({
        resource_type: resourceType!,
        resource_id: resourceId!,
      }),
    enabled: enabled && Boolean(resourceType) && Boolean(resourceId),
  });
}

export function useApprovalTickets(params: ApprovalTicketListParams, enabled = true) {
  return useQuery({
    queryKey: governanceKeys.tickets(params),
    queryFn: () => governanceApi.listApprovalTickets(params),
    enabled,
    placeholderData: keepPreviousData,
  });
}

export function useApprovalTicket(ticketId: string | undefined, enabled = true) {
  return useQuery({
    queryKey: governanceKeys.ticket(ticketId ?? ''),
    queryFn: () => governanceApi.getApprovalTicket(ticketId!),
    enabled: enabled && Boolean(ticketId),
  });
}

export function usePendingReviewCount(enabled: boolean) {
  return useQuery({
    queryKey: governanceKeys.pendingReviewCount,
    queryFn: () =>
      governanceApi
        .listApprovalTickets({
          scope: 'pending_my_review',
          state: 'pending',
          page: 1,
          page_size: 1,
        })
        .then((page) => page.total),
    enabled,
    staleTime: 30_000,
  });
}

export function useRefreshGovernance() {
  const client = useQueryClient();
  return useCallback(() => client.invalidateQueries({ queryKey: governanceKeys.all }), [client]);
}
