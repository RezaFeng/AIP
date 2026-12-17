import { useMutation } from '@tanstack/react-query';
import { Check, CheckCircle2, Clock3, X, XCircle } from 'lucide-react';
import { useState } from 'react';
import { useSearchParams } from 'react-router';
import { toast } from 'sonner';
import {
  governanceApi,
  type ApprovalTicket,
  type ApprovalTicketKind,
  type ApprovalTicketScope,
  type ApprovalTicketState,
  type GranteeType,
} from '@/api/governance';
import { confirmDialog } from '@/components/ConfirmDialog';
import { InfoPanel, type InfoItem } from '@/components/InfoPanel';
import { PageFilters, PageHeader, PageShell } from '@/components/PageShell';
import { ResponsiveTable, type ResponsiveColumn } from '@/components/ResponsiveTable';
import { Badge } from '@/components/ui/badge';
import { Button } from '@/components/ui/button';
import {
  Dialog,
  DialogContent,
  DialogDescription,
  DialogFooter,
  DialogHeader,
  DialogTitle,
} from '@/components/ui/dialog';
import { Label } from '@/components/ui/label';
import {
  Select,
  SelectContent,
  SelectItem,
  SelectTrigger,
  SelectValue,
} from '@/components/ui/select';
import {
  Sheet,
  SheetContent,
  SheetDescription,
  SheetFooter,
  SheetHeader,
  SheetTitle,
} from '@/components/ui/sheet';
import { Tabs, TabsList, TabsTrigger } from '@/components/ui/tabs';
import { Textarea } from '@/components/ui/textarea';
import { usePermissions } from '@/features/auth/permissions';
import { formatTime } from '@/utils/format';
import {
  CHAIN_STEP_STATUS_LABELS,
  GRANTEE_TYPE_LABELS,
  RESOURCE_TYPE_LABELS,
  TICKET_KIND_LABELS,
  TICKET_STATE_LABELS,
  TicketStateBadge,
} from './labels';
import { useApprovalTicket, useApprovalTickets, useRefreshGovernance } from './queries';

const ALL = '__all__';
const PAGE_SIZE = 100;

const TICKET_STATES: readonly ApprovalTicketState[] = [
  'pending',
  'approved',
  'rejected',
  'cancelled',
];

const TICKET_KINDS: readonly ApprovalTicketKind[] = [
  'agent_publish',
  'skill_publish',
  'mcp_publish',
  'model_publish',
  'mcp_access_request',
];

type DecisionDialogState = {
  action: 'approve' | 'reject';
  ticket: ApprovalTicket;
};

/** 治理审批中心：支持待我审批 / 我发起的 / 全部工单，多级组织冒泡审批链查看与一键审批/驳回/撤回。 */
export function ApprovalsPage() {
  const [params, setParams] = useSearchParams();
  const { user, isPlatformAdmin, canReviewApproval } = usePermissions();
  const refreshGovernance = useRefreshGovernance();

  const defaultScope: ApprovalTicketScope = canReviewApproval ? 'pending_my_review' : 'mine';
  const requestedScope = params.get('scope') as ApprovalTicketScope | null;
  const scope: ApprovalTicketScope =
    requestedScope === 'pending_my_review' && canReviewApproval
      ? 'pending_my_review'
      : requestedScope === 'all' && (canReviewApproval || isPlatformAdmin)
        ? 'all'
        : requestedScope === 'mine'
          ? 'mine'
          : defaultScope;

  const [stateFilter, setStateFilter] = useState<ApprovalTicketState | undefined>();
  const [kindFilter, setKindFilter] = useState<ApprovalTicketKind | undefined>();
  const [decision, setDecision] = useState<DecisionDialogState>();
  const [comment, setComment] = useState('');

  const selectedTicketId = params.get('ticket') ?? undefined;
  const detailQuery = useApprovalTicket(selectedTicketId, Boolean(selectedTicketId));

  const listQuery = useApprovalTickets({
    scope,
    state: stateFilter,
    ticket_kind: kindFilter,
    page: 1,
    page_size: PAGE_SIZE,
  });

  const items = listQuery.data?.items ?? [];
  const total = listQuery.data?.total ?? 0;

  const setScope = (next: ApprovalTicketScope) => {
    setParams(
      (prev) => {
        const copy = new URLSearchParams(prev);
        copy.set('scope', next);
        return copy;
      },
      { replace: true },
    );
  };

  const openTicket = (ticketId: string) => {
    setParams((prev) => {
      const copy = new URLSearchParams(prev);
      copy.set('ticket', ticketId);
      return copy;
    });
  };

  const closeTicket = () => {
    setParams(
      (prev) => {
        const copy = new URLSearchParams(prev);
        copy.delete('ticket');
        return copy;
      },
      { replace: true },
    );
  };

  const decideMutation = useMutation({
    mutationFn: ({
      action,
      ticket,
      text,
    }: {
      action: 'approve' | 'reject';
      ticket: ApprovalTicket;
      text: string;
    }) =>
      action === 'approve'
        ? governanceApi.approveTicket(ticket, text)
        : governanceApi.rejectTicket(ticket, text),
    onSuccess: async (_, vars) => {
      await refreshGovernance();
      toast.success(vars.action === 'approve' ? '已通过审批' : '已驳回申请');
      setDecision(undefined);
      setComment('');
    },
    onError: (error) => {
      toast.error(error.message);
    },
  });

  const cancelMutation = useMutation({
    mutationFn: (ticket: ApprovalTicket) => governanceApi.cancelTicket(ticket),
    onSuccess: async () => {
      await refreshGovernance();
      toast.success('已撤回审批申请');
    },
    onError: (error) => {
      toast.error(error.message);
    },
  });

  const handleOpenDecision = (action: 'approve' | 'reject', ticket: ApprovalTicket) => {
    setDecision({ action, ticket });
    setComment('');
  };

  const handleCancel = (ticket: ApprovalTicket) => {
    void confirmDialog({
      title: `撤回「${ticket.resource_name || `#${ticket.resource_id}`}」的审批申请？`,
      description: '撤回后该工单将立即关闭，如需发布可重新提交。',
      confirmText: '确认撤回',
      destructive: true,
      onConfirm: async () => {
        await cancelMutation.mutateAsync(ticket);
      },
    });
  };

  const canReviewTicket = (ticket: ApprovalTicket) => {
    if (ticket.state !== 'pending') return false;
    if (scope === 'pending_my_review') return true;
    return isPlatformAdmin || canReviewApproval;
  };

  const canCancelTicket = (ticket: ApprovalTicket) =>
    ticket.state === 'pending' && Boolean(user && ticket.requester_user_id === user.id);

  const columns: ResponsiveColumn<ApprovalTicket>[] = [
    {
      key: 'resource',
      title: '申请资产',
      render: (_, ticket) => (
        <div className="flex flex-col gap-0.5">
          <div className="flex flex-wrap items-center gap-1.5 font-medium text-foreground">
            <span>
              {ticket.resource_name ||
                `${RESOURCE_TYPE_LABELS[ticket.resource_type]} #${ticket.resource_id}`}
            </span>
            {ticket.resource_version != null && (
              <span className="font-mono text-xs text-muted-foreground">
                v{ticket.resource_version}
              </span>
            )}
          </div>
          <div className="flex items-center gap-1.5 text-xs text-muted-foreground">
            <span>{RESOURCE_TYPE_LABELS[ticket.resource_type]}</span>
            <span>·</span>
            <span>{TICKET_KIND_LABELS[ticket.ticket_kind]}</span>
          </div>
        </div>
      ),
    },
    {
      key: 'requester',
      title: '申请人',
      render: (_, ticket) => ticket.requester_name || `用户 #${ticket.requester_user_id}`,
    },
    {
      key: 'progress',
      title: '审批进度',
      render: (_, ticket) => {
        const chain = ticket.approval_chain ?? [];
        if (chain.length === 0) return <span className="text-muted-foreground">—</span>;
        const current = chain[ticket.current_step_index];
        return (
          <div className="flex flex-col gap-0.5 text-xs">
            <span className="text-foreground">
              第 {Math.min(ticket.current_step_index + 1, chain.length)} / {chain.length} 级
            </span>
            {current && <span className="text-muted-foreground">{current.org_name}</span>}
          </div>
        );
      },
    },
    {
      key: 'state',
      title: '状态',
      render: (_, ticket) => <TicketStateBadge state={ticket.state} />,
    },
    {
      key: 'created_at',
      title: '提交时间',
      render: (_, ticket) => formatTime(ticket.created_at),
    },
    {
      key: 'actions',
      title: '操作',
      render: (_, ticket) => (
        <div className="flex flex-wrap items-center gap-1">
          <Button
            type="button"
            variant="link"
            size="sm"
            className="h-auto px-1.5 py-0.5 font-normal"
            onClick={() => openTicket(ticket.id)}
          >
            详情
          </Button>
          {canReviewTicket(ticket) && (
            <>
              <Button
                type="button"
                variant="link"
                size="sm"
                className="h-auto px-1.5 py-0.5 font-normal text-[var(--nw-success)]"
                onClick={() => handleOpenDecision('approve', ticket)}
              >
                通过
              </Button>
              <Button
                type="button"
                variant="link"
                size="sm"
                className="h-auto px-1.5 py-0.5 font-normal text-destructive"
                onClick={() => handleOpenDecision('reject', ticket)}
              >
                驳回
              </Button>
            </>
          )}
          {canCancelTicket(ticket) && (
            <Button
              type="button"
              variant="link"
              size="sm"
              className="h-auto px-1.5 py-0.5 font-normal text-muted-foreground"
              onClick={() => handleCancel(ticket)}
            >
              撤回
            </Button>
          )}
        </div>
      ),
    },
  ];

  const activeTicket = detailQuery.data ?? items.find((item) => item.id === selectedTicketId);

  return (
    <PageShell>
      <PageHeader
        title="审批中心"
        description="处理 AI员工、技能、连接器与模型的发布共享审批申请，追踪组织多级审批进度。"
      />

      <Tabs
        value={scope}
        onValueChange={(value) => setScope(value as ApprovalTicketScope)}
        className="gap-4"
      >
        <TabsList variant="line">
          {canReviewApproval && <TabsTrigger value="pending_my_review">待我审批</TabsTrigger>}
          <TabsTrigger value="mine">我发起的</TabsTrigger>
          {(canReviewApproval || isPlatformAdmin) && (
            <TabsTrigger value="all">全部工单</TabsTrigger>
          )}
        </TabsList>

        <PageFilters>
          <Select
            value={stateFilter ?? ALL}
            items={[
              { value: ALL, label: '全部状态' },
              ...TICKET_STATES.map((s) => ({ value: s, label: TICKET_STATE_LABELS[s] })),
            ]}
            onValueChange={(v) => {
              setStateFilter(v === ALL || !v ? undefined : (v as ApprovalTicketState));
            }}
          >
            <SelectTrigger className="w-full sm:w-[150px]" aria-label="按工单状态筛选">
              <SelectValue placeholder="全部状态" />
            </SelectTrigger>
            <SelectContent>
              <SelectItem value={ALL}>全部状态</SelectItem>
              {TICKET_STATES.map((s) => (
                <SelectItem key={s} value={s}>
                  {TICKET_STATE_LABELS[s]}
                </SelectItem>
              ))}
            </SelectContent>
          </Select>

          <Select
            value={kindFilter ?? ALL}
            items={[
              { value: ALL, label: '全部申请类型' },
              ...TICKET_KINDS.map((k) => ({ value: k, label: TICKET_KIND_LABELS[k] })),
            ]}
            onValueChange={(v) => {
              setKindFilter(v === ALL || !v ? undefined : (v as ApprovalTicketKind));
            }}
          >
            <SelectTrigger className="w-full sm:w-[170px]" aria-label="按申请类型筛选">
              <SelectValue placeholder="全部申请类型" />
            </SelectTrigger>
            <SelectContent>
              <SelectItem value={ALL}>全部申请类型</SelectItem>
              {TICKET_KINDS.map((k) => (
                <SelectItem key={k} value={k}>
                  {TICKET_KIND_LABELS[k]}
                </SelectItem>
              ))}
            </SelectContent>
          </Select>

          <Button
            type="button"
            variant="outline"
            onClick={() => {
              setStateFilter(undefined);
              setKindFilter(undefined);
            }}
          >
            重置
          </Button>
        </PageFilters>

        <ResponsiveTable
          columns={columns}
          dataSource={items}
          rowKey="id"
          loading={listQuery.isPending}
          emptyText={
            scope === 'pending_my_review'
              ? '当前没有待您审批的申请'
              : scope === 'mine'
                ? '您还没有提交过发布审批申请'
                : '暂无审批工单'
          }
          summary={`共 ${total} 条工单`}
        />
      </Tabs>

      {/* 工单详情抽屉 */}
      <Sheet open={Boolean(selectedTicketId)} onOpenChange={(open) => !open && closeTicket()}>
        <SheetContent side="right" className="w-full gap-0 p-0 sm:max-w-[600px]">
          {activeTicket && (
            <TicketDetailBody
              ticket={activeTicket}
              canReview={canReviewTicket(activeTicket)}
              canCancel={canCancelTicket(activeTicket)}
              onApprove={() => handleOpenDecision('approve', activeTicket)}
              onReject={() => handleOpenDecision('reject', activeTicket)}
              onCancel={() => handleCancel(activeTicket)}
              onClose={closeTicket}
            />
          )}
        </SheetContent>
      </Sheet>

      {/* 审批 / 驳回意见弹窗 */}
      <Dialog
        open={Boolean(decision)}
        onOpenChange={(open) => {
          if (!open) {
            setDecision(undefined);
            setComment('');
          }
        }}
      >
        <DialogContent className="sm:max-w-md">
          <DialogHeader>
            <DialogTitle>
              {decision?.action === 'approve' ? '通过审批申请' : '驳回审批申请'}
            </DialogTitle>
            <DialogDescription>
              {decision?.ticket.resource_name ||
                (decision
                  ? `${RESOURCE_TYPE_LABELS[decision.ticket.resource_type]} #${decision.ticket.resource_id}`
                  : '')}
            </DialogDescription>
          </DialogHeader>
          <div className="flex flex-col gap-2 py-2">
            <Label htmlFor="ticket-decision-comment">
              {decision?.action === 'reject' ? '驳回原因（必填）' : '审批意见（可选）'}
            </Label>
            <Textarea
              id="ticket-decision-comment"
              rows={3}
              maxLength={512}
              value={comment}
              onChange={(e) => setComment(e.target.value)}
              placeholder={
                decision?.action === 'reject'
                  ? '请说明需要修改的原因，便于申请人调整后重提'
                  : '可填写审批备注'
              }
            />
          </div>
          <DialogFooter>
            <Button
              type="button"
              variant="outline"
              disabled={decideMutation.isPending}
              onClick={() => setDecision(undefined)}
            >
              取消
            </Button>
            <Button
              type="button"
              variant={decision?.action === 'reject' ? 'destructive' : 'default'}
              loading={decideMutation.isPending}
              disabled={decision?.action === 'reject' && !comment.trim()}
              onClick={() => {
                if (!decision) return;
                decideMutation.mutate({
                  action: decision.action,
                  ticket: decision.ticket,
                  text: comment.trim(),
                });
              }}
            >
              {decision?.action === 'approve' ? '确认通过' : '确认驳回'}
            </Button>
          </DialogFooter>
        </DialogContent>
      </Dialog>
    </PageShell>
  );
}

function TicketDetailBody({
  ticket,
  canReview,
  canCancel,
  onApprove,
  onReject,
  onCancel,
  onClose,
}: {
  ticket: ApprovalTicket;
  canReview: boolean;
  canCancel: boolean;
  onApprove: () => void;
  onReject: () => void;
  onCancel: () => void;
  onClose: () => void;
}) {
  const infoItems: InfoItem[] = [
    { key: 'id', label: '工单号', value: <span className="font-mono text-xs">{ticket.id}</span> },
    {
      key: 'asset',
      label: '目标资产',
      value: `${ticket.resource_name || `#${ticket.resource_id}`}（${RESOURCE_TYPE_LABELS[ticket.resource_type]}）`,
    },
    {
      key: 'kind',
      label: '申请类型',
      value: TICKET_KIND_LABELS[ticket.ticket_kind],
    },
    ...(ticket.resource_version != null
      ? [{ key: 'ver', label: '申请版本', value: `v${ticket.resource_version}` }]
      : []),
    {
      key: 'requester',
      label: '申请人',
      value: ticket.requester_name || `用户 #${ticket.requester_user_id}`,
    },
    { key: 'state', label: '工单状态', value: <TicketStateBadge state={ticket.state} /> },
    { key: 'created', label: '提交时间', value: formatTime(ticket.created_at) },
    ...(ticket.decided_at
      ? [{ key: 'decided', label: '终审时间', value: formatTime(ticket.decided_at) }]
      : []),
    ...(ticket.external_oa_ref
      ? [{ key: 'oa', label: '外部 OA 单号', value: ticket.external_oa_ref }]
      : []),
    ...(ticket.reason ? [{ key: 'reason', label: '申请说明', value: ticket.reason }] : []),
  ];

  const chain = ticket.approval_chain ?? [];
  const requestedGrants = extractRequestedGrants(ticket.requested_grant_payload);

  return (
    <>
      <SheetHeader className="border-b border-border px-6 py-4 pr-12">
        <div className="flex flex-wrap items-center gap-2">
          <SheetTitle className="truncate">
            审批详情 · {ticket.resource_name || `#${ticket.resource_id}`}
          </SheetTitle>
          <TicketStateBadge state={ticket.state} />
        </div>
        <SheetDescription className="sr-only">
          查看审批申请详情、目标授权范围与多级审批链进度
        </SheetDescription>
      </SheetHeader>

      <div className="flex flex-1 flex-col gap-6 overflow-y-auto px-6 py-6">
        <InfoPanel items={infoItems} />

        {requestedGrants.length > 0 && (
          <section className="flex flex-col gap-2">
            <h3 className="text-sm font-semibold text-foreground">申请授权范围</h3>
            <ul className="divide-y divide-border rounded-lg border border-border bg-card">
              {requestedGrants.map((g, idx) => (
                <li
                  key={`${g.grantee_type}-${g.grantee_id}-${idx}`}
                  className="flex items-center justify-between gap-2 px-3 py-2 text-xs"
                >
                  <div className="flex items-center gap-2">
                    <Badge
                      variant="outline"
                      className="border-border bg-secondary font-normal text-muted-foreground"
                    >
                      {GRANTEE_TYPE_LABELS[g.grantee_type as GranteeType] ?? g.grantee_type}
                    </Badge>
                    <span className="font-mono text-foreground">{g.grantee_id}</span>
                  </div>
                  <span className="text-muted-foreground">{g.access_level || 'use'}</span>
                </li>
              ))}
            </ul>
          </section>
        )}

        <section className="flex flex-col gap-3">
          <h3 className="text-sm font-semibold text-foreground">多级审批链进度</h3>
          {chain.length === 0 ? (
            <p className="text-xs text-muted-foreground">暂无审批链记录</p>
          ) : (
            <ol className="flex flex-col gap-2.5">
              {chain.map((step, index) => {
                const isCurrent = ticket.state === 'pending' && index === ticket.current_step_index;
                const icon =
                  step.status === 'approved' ? (
                    <CheckCircle2 className="size-4 shrink-0 text-[var(--nw-success)]" />
                  ) : step.status === 'rejected' ? (
                    <XCircle className="size-4 shrink-0 text-[var(--nw-error)]" />
                  ) : (
                    <Clock3 className="size-4 shrink-0 text-[var(--nw-warning)]" />
                  );
                return (
                  <li
                    key={`${step.org_unit_id}-${index}`}
                    className={
                      isCurrent
                        ? 'flex flex-col gap-1.5 rounded-lg border border-[var(--nw-primary-border)] bg-[var(--nw-primary-subtle)]/50 p-3'
                        : 'flex flex-col gap-1.5 rounded-lg border border-border bg-card p-3'
                    }
                  >
                    <div className="flex flex-wrap items-center justify-between gap-2">
                      <div className="flex items-center gap-2">
                        {icon}
                        <span className="text-sm font-medium text-foreground">
                          第 {index + 1} 级 · {step.org_name}
                        </span>
                        <span className="font-mono text-xs text-muted-foreground">
                          {step.org_code}
                        </span>
                      </div>
                      <Badge
                        variant="outline"
                        className="border-border bg-background font-normal text-muted-foreground"
                      >
                        {CHAIN_STEP_STATUS_LABELS[step.status] ?? step.status}
                      </Badge>
                    </div>
                    {step.comment && (
                      <p className="pl-6 text-xs text-foreground">意见：{step.comment}</p>
                    )}
                    {step.decided_at && (
                      <p className="pl-6 text-xs text-muted-foreground">
                        处理时间：{formatTime(step.decided_at)}
                      </p>
                    )}
                  </li>
                );
              })}
            </ol>
          )}
        </section>
      </div>

      <SheetFooter className="flex-row items-center justify-between gap-3 border-t border-border px-6 py-4">
        <div>
          {canCancel && (
            <Button type="button" variant="outline" onClick={onCancel}>
              撤回申请
            </Button>
          )}
        </div>
        <div className="flex items-center gap-2">
          <Button type="button" variant="outline" onClick={onClose}>
            关闭
          </Button>
          {canReview && (
            <>
              <Button type="button" variant="destructive" onClick={onReject}>
                <X className="size-3.5" />
                驳回
              </Button>
              <Button type="button" onClick={onApprove}>
                <Check className="size-3.5" />
                通过
              </Button>
            </>
          )}
        </div>
      </SheetFooter>
    </>
  );
}

function extractRequestedGrants(
  payload?: Record<string, unknown>,
): { grantee_type: string; grantee_id: string; access_level?: string }[] {
  if (!payload) return [];
  if (Array.isArray(payload.grants)) {
    return payload.grants
      .filter((item): item is Record<string, unknown> => Boolean(item && typeof item === 'object'))
      .map((item) => ({
        grantee_type: String(item.grantee_type ?? ''),
        grantee_id: String(item.grantee_id ?? ''),
        access_level: typeof item.access_level === 'string' ? item.access_level : undefined,
      }));
  }
  if (typeof payload.grantee_type === 'string' && typeof payload.grantee_id === 'string') {
    return [
      {
        grantee_type: payload.grantee_type,
        grantee_id: payload.grantee_id,
        access_level: typeof payload.access_level === 'string' ? payload.access_level : undefined,
      },
    ];
  }
  return [];
}
