import { useMutation } from '@tanstack/react-query';
import { ArrowLeft, Check, CheckCircle2, ClipboardCheck, Clock3, X, XCircle } from 'lucide-react';
import { useState } from 'react';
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
import { EmptyState } from '@/components/EmptyState';
import { InfoPanel, type InfoItem } from '@/components/InfoPanel';
import { SegmentedControl, type SegmentedOption } from '@/components/SegmentedControl';
import { Badge } from '@/components/ui/badge';
import { Button } from '@/components/ui/button';
import { Label } from '@/components/ui/label';
import {
  Select,
  SelectContent,
  SelectItem,
  SelectTrigger,
  SelectValue,
} from '@/components/ui/select';
import { Skeleton } from '@/components/ui/skeleton';
import { Textarea } from '@/components/ui/textarea';
import { usePermissions } from '@/features/auth/permissions';
import { cn } from '@/lib/utils';
import { formatTime } from '@/utils/format';
import {
  CHAIN_STEP_STATUS_LABELS,
  GRANTEE_TYPE_LABELS,
  RESOURCE_TYPE_LABELS,
  TICKET_KIND_LABELS,
  TICKET_STATE_LABELS,
  TicketStateBadge,
} from './labels';
import { useMessageCenterStore } from './messageCenterStore';
import { useApprovalTicket, useApprovalTickets, useRefreshGovernance } from './queries';

const ALL = '__all__';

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

/** 消息中心内嵌「审批」左右双栏主从面板：左栏列表筛选，右栏详情、多级审批链与原地通过/驳回/撤回。 */
export function ApprovalCenterPanel({ enabled }: { enabled: boolean }) {
  const { user, isPlatformAdmin, canReviewApproval } = usePermissions();
  const refreshGovernance = useRefreshGovernance();
  const selectedTicketId = useMessageCenterStore((s) => s.selectedTicketId);
  const selectTicket = useMessageCenterStore((s) => s.selectTicket);

  const defaultScope: ApprovalTicketScope = canReviewApproval ? 'pending_my_review' : 'mine';
  const [scope, setScope] = useState<ApprovalTicketScope>(defaultScope);
  const [stateFilter, setStateFilter] = useState<ApprovalTicketState | undefined>();
  const [kindFilter, setKindFilter] = useState<ApprovalTicketKind | undefined>();
  const [decisionAction, setDecisionAction] = useState<'approve' | 'reject' | null>(null);
  const [comment, setComment] = useState('');

  const effectiveScope: ApprovalTicketScope =
    scope === 'pending_my_review' && !canReviewApproval
      ? 'mine'
      : scope === 'all' && !canReviewApproval && !isPlatformAdmin
        ? 'mine'
        : scope;

  const listQuery = useApprovalTickets(
    {
      scope: effectiveScope,
      state: stateFilter,
      ticket_kind: kindFilter,
      page: 1,
      page_size: 100,
    },
    enabled,
  );

  const items = listQuery.data?.items ?? [];
  const activeTicketId = selectedTicketId ?? items[0]?.id ?? null;
  const detailQuery = useApprovalTicket(
    selectedTicketId ?? undefined,
    enabled && Boolean(selectedTicketId),
  );

  const activeTicket =
    items.find((item) => item.id === activeTicketId) ??
    (selectedTicketId && detailQuery.data?.id === selectedTicketId ? detailQuery.data : undefined);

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
      setDecisionAction(null);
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

  const handleSelectTicket = (ticketId: string | null) => {
    selectTicket(ticketId);
    setDecisionAction(null);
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
    if (effectiveScope === 'pending_my_review') return true;
    return isPlatformAdmin || canReviewApproval;
  };

  const canCancelTicket = (ticket: ApprovalTicket) =>
    ticket.state === 'pending' && Boolean(user && ticket.requester_user_id === user.id);

  const scopeOptions: SegmentedOption<ApprovalTicketScope>[] = [
    ...(canReviewApproval ? [{ value: 'pending_my_review' as const, label: '待我审批' }] : []),
    { value: 'mine', label: '我发起的' },
    ...(canReviewApproval || isPlatformAdmin ? [{ value: 'all' as const, label: '全部工单' }] : []),
  ];

  const showMobileDetail = Boolean(selectedTicketId && activeTicket);

  return (
    <div className="flex min-h-0 flex-1 flex-col md:flex-row">
      {/* 左栏：范围切换、筛选与工单列表 */}
      <aside
        className={cn(
          'flex min-h-0 w-full flex-col border-border bg-[var(--nw-surface-muted)] md:w-[360px] md:shrink-0 md:border-r',
          showMobileDetail && 'hidden md:flex',
        )}
      >
        <div className="flex shrink-0 flex-col gap-2.5 border-b border-border p-3.5">
          {scopeOptions.length > 1 && (
            <SegmentedControl<ApprovalTicketScope>
              value={effectiveScope}
              onChange={(next) => {
                setScope(next);
                handleSelectTicket(null);
              }}
              aria-label="审批视图"
              options={scopeOptions}
            />
          )}

          <div className="grid grid-cols-2 gap-2">
            <Select
              value={stateFilter ?? ALL}
              items={[
                { value: ALL, label: '全部状态' },
                ...TICKET_STATES.map((s) => ({ value: s, label: TICKET_STATE_LABELS[s] })),
              ]}
              onValueChange={(v) =>
                setStateFilter(v === ALL || !v ? undefined : (v as ApprovalTicketState))
              }
            >
              <SelectTrigger
                size="sm"
                className="h-8 w-full bg-background text-xs"
                aria-label="按状态筛选"
              >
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
                { value: ALL, label: '全部类型' },
                ...TICKET_KINDS.map((k) => ({ value: k, label: TICKET_KIND_LABELS[k] })),
              ]}
              onValueChange={(v) =>
                setKindFilter(v === ALL || !v ? undefined : (v as ApprovalTicketKind))
              }
            >
              <SelectTrigger
                size="sm"
                className="h-8 w-full bg-background text-xs"
                aria-label="按申请类型筛选"
              >
                <SelectValue placeholder="全部类型" />
              </SelectTrigger>
              <SelectContent>
                <SelectItem value={ALL}>全部类型</SelectItem>
                {TICKET_KINDS.map((k) => (
                  <SelectItem key={k} value={k}>
                    {TICKET_KIND_LABELS[k]}
                  </SelectItem>
                ))}
              </SelectContent>
            </Select>
          </div>
        </div>

        <div className="min-h-0 flex-1 overflow-y-auto p-2.5">
          {listQuery.isPending ? (
            <div className="flex flex-col gap-2">
              <Skeleton className="h-20 w-full rounded-lg" />
              <Skeleton className="h-20 w-full rounded-lg" />
              <Skeleton className="h-20 w-full rounded-lg" />
            </div>
          ) : items.length === 0 ? (
            <div className="py-10">
              <EmptyState
                compact
                description={
                  effectiveScope === 'pending_my_review'
                    ? '当前没有待您审批的申请'
                    : effectiveScope === 'mine'
                      ? '您还没有提交过发布审批申请'
                      : '暂无审批工单'
                }
              />
            </div>
          ) : (
            <ul className="flex flex-col gap-2">
              {items.map((ticket) => {
                const selected = activeTicket?.id === ticket.id;
                const chain = ticket.approval_chain ?? [];
                const currentStep = chain[ticket.current_step_index];
                const title =
                  ticket.resource_name ||
                  `${RESOURCE_TYPE_LABELS[ticket.resource_type]} #${ticket.resource_id}`;

                return (
                  <li key={ticket.id}>
                    <button
                      type="button"
                      data-approval-ticket={ticket.id}
                      aria-current={selected ? 'true' : undefined}
                      onClick={() => handleSelectTicket(ticket.id)}
                      className={cn(
                        'flex w-full cursor-pointer flex-col gap-1.5 rounded-lg border p-3 text-left transition-colors outline-none focus-visible:ring-2 focus-visible:ring-ring',
                        selected
                          ? 'border-[var(--nw-primary-border)] bg-card shadow-xs'
                          : 'border-border bg-card/80 hover:border-[var(--nw-primary-border)] hover:bg-card',
                      )}
                    >
                      <div className="flex items-start justify-between gap-2">
                        <div className="min-w-0 flex-1">
                          <div className="flex items-center gap-1.5">
                            <span className="truncate text-ui font-medium text-foreground">
                              {title}
                            </span>
                            {ticket.resource_version != null && (
                              <span className="shrink-0 font-mono text-xs text-muted-foreground">
                                v{ticket.resource_version}
                              </span>
                            )}
                          </div>
                          <div className="mt-0.5 text-xs text-muted-foreground">
                            {TICKET_KIND_LABELS[ticket.ticket_kind]} ·{' '}
                            {ticket.requester_name || `用户 #${ticket.requester_user_id}`}
                          </div>
                        </div>
                        <TicketStateBadge state={ticket.state} className="shrink-0" />
                      </div>

                      <div className="flex items-center justify-between gap-2 text-xs text-[var(--nw-text-tertiary)]">
                        <span className="truncate">
                          {chain.length > 0
                            ? `第 ${Math.min(ticket.current_step_index + 1, chain.length)}/${chain.length} 级${currentStep ? ` · ${currentStep.org_name}` : ''}`
                            : '直审流程'}
                        </span>
                        <span className="shrink-0 tabular-nums">
                          {formatTime(ticket.created_at)}
                        </span>
                      </div>
                    </button>
                  </li>
                );
              })}
            </ul>
          )}
        </div>
      </aside>

      {/* 右栏：审批单详情与操作区 */}
      <section
        className={cn(
          'flex min-h-0 min-w-0 flex-1 flex-col bg-background',
          !showMobileDetail && 'hidden md:flex',
        )}
      >
        {activeTicket ? (
          <TicketDetailPane
            ticket={activeTicket}
            canReview={canReviewTicket(activeTicket)}
            canCancel={canCancelTicket(activeTicket)}
            decisionAction={decisionAction}
            comment={comment}
            submitting={decideMutation.isPending || cancelMutation.isPending}
            onBack={() => handleSelectTicket(null)}
            onStartDecision={(action) => {
              setDecisionAction(action);
              setComment('');
            }}
            onCommentChange={setComment}
            onCancelDecision={() => {
              setDecisionAction(null);
              setComment('');
            }}
            onSubmitDecision={() => {
              if (!decisionAction) return;
              decideMutation.mutate({
                action: decisionAction,
                ticket: activeTicket,
                text: comment.trim(),
              });
            }}
            onCancelTicket={() => handleCancel(activeTicket)}
          />
        ) : (
          <div className="flex flex-1 items-center justify-center p-6">
            <EmptyState
              compact
              icon={<ClipboardCheck className="size-6" />}
              title="选择审批单"
              description="点击左侧工单查看详情、授权范围与多级审批链"
            />
          </div>
        )}
      </section>
    </div>
  );
}

interface DetailPaneProps {
  ticket: ApprovalTicket;
  canReview: boolean;
  canCancel: boolean;
  decisionAction: 'approve' | 'reject' | null;
  comment: string;
  submitting: boolean;
  onBack: () => void;
  onStartDecision: (action: 'approve' | 'reject') => void;
  onCommentChange: (value: string) => void;
  onCancelDecision: () => void;
  onSubmitDecision: () => void;
  onCancelTicket: () => void;
}

function TicketDetailPane({
  ticket,
  canReview,
  canCancel,
  decisionAction,
  comment,
  submitting,
  onBack,
  onStartDecision,
  onCommentChange,
  onCancelDecision,
  onSubmitDecision,
  onCancelTicket,
}: DetailPaneProps) {
  const title =
    ticket.resource_name || `${RESOURCE_TYPE_LABELS[ticket.resource_type]} #${ticket.resource_id}`;

  const infoItems: InfoItem[] = [
    { key: 'id', label: '工单号', value: <span className="font-mono text-xs">{ticket.id}</span> },
    {
      key: 'asset',
      label: '目标资产',
      value: `${title}（${RESOURCE_TYPE_LABELS[ticket.resource_type]}）`,
    },
    { key: 'kind', label: '申请类型', value: TICKET_KIND_LABELS[ticket.ticket_kind] },
    ...(ticket.resource_version != null
      ? [{ key: 'ver', label: '申请版本', value: `v${ticket.resource_version}` }]
      : []),
    {
      key: 'requester',
      label: '申请人',
      value: ticket.requester_name || `用户 #${ticket.requester_user_id}`,
    },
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
      <div className="flex shrink-0 items-center justify-between gap-3 border-b border-border px-5 py-3.5">
        <div className="flex min-w-0 items-center gap-2">
          <Button
            type="button"
            variant="ghost"
            size="icon-xs"
            onClick={onBack}
            aria-label="返回审批列表"
            className="md:hidden"
          >
            <ArrowLeft className="size-4" />
          </Button>
          <h3 className="truncate text-sm font-semibold text-foreground">{title}</h3>
          <TicketStateBadge state={ticket.state} />
        </div>
      </div>

      <div className="flex min-h-0 flex-1 flex-col gap-5 overflow-y-auto px-5 py-4">
        <InfoPanel items={infoItems} />

        {requestedGrants.length > 0 && (
          <section className="flex flex-col gap-2">
            <h4 className="text-xs font-semibold text-foreground">申请授权范围</h4>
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

        <section className="flex flex-col gap-2.5">
          <h4 className="text-xs font-semibold text-foreground">多级审批链进度</h4>
          {chain.length === 0 ? (
            <p className="text-xs text-muted-foreground">暂无审批链记录</p>
          ) : (
            <ol className="flex flex-col gap-2">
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
                    className={cn(
                      'flex flex-col gap-1 rounded-lg border p-3',
                      isCurrent
                        ? 'border-[var(--nw-primary-border)] bg-[var(--nw-primary-subtle)]/50'
                        : 'border-border bg-card',
                    )}
                  >
                    <div className="flex flex-wrap items-center justify-between gap-2">
                      <div className="flex items-center gap-2">
                        {icon}
                        <span className="text-ui font-medium text-foreground">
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

      {(canReview || canCancel) && (
        <div className="shrink-0 border-t border-border bg-[var(--nw-surface-muted)] px-5 py-3.5">
          {decisionAction ? (
            <div className="flex flex-col gap-2.5">
              <Label htmlFor="mc-decision-comment" className="text-xs">
                {decisionAction === 'reject' ? '驳回原因（必填）' : '审批意见（可选）'}
              </Label>
              <Textarea
                id="mc-decision-comment"
                rows={2}
                maxLength={512}
                value={comment}
                onChange={(e) => onCommentChange(e.target.value)}
                placeholder={
                  decisionAction === 'reject'
                    ? '请说明需要修改的原因，便于申请人调整后重提'
                    : '可填写审批备注'
                }
                className="bg-background"
              />
              <div className="flex items-center justify-end gap-2">
                <Button
                  type="button"
                  variant="outline"
                  size="sm"
                  disabled={submitting}
                  onClick={onCancelDecision}
                >
                  取消
                </Button>
                <Button
                  type="button"
                  size="sm"
                  variant={decisionAction === 'reject' ? 'destructive' : 'default'}
                  loading={submitting}
                  disabled={decisionAction === 'reject' && !comment.trim()}
                  onClick={onSubmitDecision}
                >
                  {decisionAction === 'approve' ? '确认通过' : '确认驳回'}
                </Button>
              </div>
            </div>
          ) : (
            <div className="flex items-center justify-between gap-3">
              <div>
                {canCancel && (
                  <Button
                    type="button"
                    variant="outline"
                    size="sm"
                    disabled={submitting}
                    onClick={onCancelTicket}
                  >
                    撤回申请
                  </Button>
                )}
              </div>
              {canReview && (
                <div className="flex items-center gap-2">
                  <Button
                    type="button"
                    variant="destructive"
                    size="sm"
                    disabled={submitting}
                    onClick={() => onStartDecision('reject')}
                  >
                    <X className="size-3.5" />
                    驳回
                  </Button>
                  <Button
                    type="button"
                    size="sm"
                    disabled={submitting}
                    onClick={() => onStartDecision('approve')}
                  >
                    <Check className="size-3.5" />
                    通过
                  </Button>
                </div>
              )}
            </div>
          )}
        </div>
      )}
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
