import { useMutation } from '@tanstack/react-query';
import { Check, CheckCircle2, ClipboardCheck, Clock3, X, XCircle } from 'lucide-react';
import { useMemo, useState } from 'react';
import { toast } from 'sonner';
import {
  governanceApi,
  type ApprovalTicket,
  type ApprovalTicketKind,
  type ApprovalTicketScope,
  type ApprovalTicketState,
  type GrantAccessLevel,
  type GranteeType,
} from '@/api/governance';
import { confirmDialog } from '@/components/ConfirmDialog';
import { EmptyState } from '@/components/EmptyState';
import { InfoPanel, type InfoItem } from '@/components/InfoPanel';
import { PageFilters } from '@/components/PageShell';
import { PaginationBar } from '@/components/PaginationBar';
import { SearchInput } from '@/components/SearchInput';
import { SegmentedControl, type SegmentedOption } from '@/components/SegmentedControl';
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
import { Skeleton } from '@/components/ui/skeleton';
import { Textarea } from '@/components/ui/textarea';
import { usePermissions } from '@/features/auth/permissions';
import { cn } from '@/lib/utils';
import { formatListTime, formatTime } from '@/utils/format';
import { matchesKeyword } from '@/utils/search';
import {
  ACCESS_LEVEL_LABELS,
  CHAIN_STEP_STATUS_LABELS,
  GRANTEE_TYPE_LABELS,
  RESOURCE_TYPE_LABELS,
  TICKET_KIND_LABELS,
  TICKET_STATE_LABELS,
  TicketStateBadge,
} from './labels';
import { useApprovalTicket, useApprovalTickets, useRefreshGovernance } from './queries';

const ALL = '__all__';
const PAGE_SIZE = 20;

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

interface ApprovalCenterPanelProps {
  selectedTicketId: string | null;
  onSelectTicket: (ticketId: string | null) => void;
}

interface DecisionDialogState {
  action: 'approve' | 'reject';
  ticket: ApprovalTicket;
}

/** 审批中心面板：筛选行 + 左右双栏主从列表与详情 + 确认/驳回理由弹窗。 */
export function ApprovalCenterPanel({
  selectedTicketId,
  onSelectTicket,
}: ApprovalCenterPanelProps) {
  const { user, isPlatformAdmin, canReviewApproval } = usePermissions();
  const refreshGovernance = useRefreshGovernance();

  const defaultScope: ApprovalTicketScope = canReviewApproval ? 'pending_my_review' : 'mine';
  const [scope, setScope] = useState<ApprovalTicketScope>(defaultScope);
  const [stateFilter, setStateFilter] = useState<ApprovalTicketState | undefined>();
  const [kindFilter, setKindFilter] = useState<ApprovalTicketKind | undefined>();
  const [keyword, setKeyword] = useState('');
  const [page, setPage] = useState(1);
  const [decisionDialog, setDecisionDialog] = useState<DecisionDialogState | null>(null);
  const [comment, setComment] = useState('');

  const effectiveScope: ApprovalTicketScope =
    scope === 'pending_my_review' && !canReviewApproval
      ? 'mine'
      : scope === 'all' && !canReviewApproval && !isPlatformAdmin
        ? 'mine'
        : scope;

  const listQuery = useApprovalTickets({
    scope: effectiveScope,
    state: stateFilter,
    ticket_kind: kindFilter,
    page,
    page_size: PAGE_SIZE,
  });

  const rawItems = listQuery.data?.items;
  const total = listQuery.data?.total ?? 0;

  const items = useMemo(() => {
    const list = rawItems ?? [];
    if (!keyword.trim()) return list;
    return list.filter((ticket) =>
      matchesKeyword(
        keyword,
        ticket.resource_name,
        ticket.requester_name,
        ticket.id,
        ticket.reason,
        TICKET_KIND_LABELS[ticket.ticket_kind],
      ),
    );
  }, [rawItems, keyword]);

  const activeTicketId = selectedTicketId ?? items[0]?.id ?? null;
  const detailQuery = useApprovalTicket(selectedTicketId ?? undefined, Boolean(selectedTicketId));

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
      setDecisionDialog(null);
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
    setComment('');
    setDecisionDialog({ action, ticket });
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
    ...(canReviewApproval || isPlatformAdmin ? [{ value: 'all' as const, label: '全部' }] : []),
  ];

  const showMobileDetail = Boolean(selectedTicketId && activeTicket);

  return (
    <div className="flex flex-col gap-4">
      <PageFilters>
        {scopeOptions.length > 1 && (
          <SegmentedControl<ApprovalTicketScope>
            value={effectiveScope}
            onChange={(next) => {
              setScope(next);
              setPage(1);
              onSelectTicket(null);
            }}
            aria-label="审批视图"
            options={scopeOptions}
          />
        )}

        <SearchInput
          value={keyword}
          onChange={setKeyword}
          placeholder="搜索资产名称、申请人或工单号"
          className="w-full sm:w-64"
        />

        <Select
          value={stateFilter ?? ALL}
          items={[
            { value: ALL, label: '全部状态' },
            ...TICKET_STATES.map((s) => ({ value: s, label: TICKET_STATE_LABELS[s] })),
          ]}
          onValueChange={(v) => {
            setStateFilter(v === ALL || !v ? undefined : (v as ApprovalTicketState));
            setPage(1);
          }}
        >
          <SelectTrigger size="sm" className="w-32 bg-background" aria-label="按状态筛选">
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
          onValueChange={(v) => {
            setKindFilter(v === ALL || !v ? undefined : (v as ApprovalTicketKind));
            setPage(1);
          }}
        >
          <SelectTrigger size="sm" className="w-40 bg-background" aria-label="按申请类型筛选">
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
      </PageFilters>

      <div className="flex min-h-[540px] flex-col overflow-hidden rounded-xl border border-border bg-card lg:flex-row">
        {/* 左侧工单列表 */}
        <aside
          className={cn(
            'flex w-full flex-col border-border bg-[var(--nw-surface-muted)] lg:w-96 lg:shrink-0 lg:border-r',
            showMobileDetail && 'hidden lg:flex',
          )}
        >
          <div className="flex-1 overflow-y-auto p-3">
            {listQuery.isPending ? (
              <div className="flex flex-col gap-2">
                <Skeleton className="h-20 w-full rounded-lg" />
                <Skeleton className="h-20 w-full rounded-lg" />
                <Skeleton className="h-20 w-full rounded-lg" />
              </div>
            ) : items.length === 0 ? (
              <div className="py-12">
                <EmptyState
                  compact
                  description={
                    keyword.trim()
                      ? '没有匹配的审批单'
                      : effectiveScope === 'pending_my_review'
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
                        onClick={() => onSelectTicket(ticket.id)}
                        className={cn(
                          'flex w-full cursor-pointer flex-col gap-2 rounded-lg border p-3 text-left transition-colors outline-none focus-visible:ring-2 focus-visible:ring-ring',
                          selected
                            ? 'border-[var(--nw-primary-border)] bg-card shadow-xs'
                            : 'border-border bg-card/80 hover:border-[var(--nw-primary-border)] hover:bg-card',
                        )}
                      >
                        <div className="flex items-start justify-between gap-2">
                          <div className="min-w-0 flex-1">
                            <div className="flex items-center gap-2">
                              <span className="truncate text-ui font-medium text-foreground">
                                {title}
                              </span>
                              {ticket.resource_version != null && (
                                <span className="shrink-0 font-mono text-xs text-muted-foreground">
                                  v{ticket.resource_version}
                                </span>
                              )}
                            </div>
                            <div className="mt-1 flex flex-wrap items-center gap-2 text-xs text-muted-foreground">
                              <span>{TICKET_KIND_LABELS[ticket.ticket_kind]}</span>
                              <span>
                                {ticket.requester_name || `用户 #${ticket.requester_user_id}`}
                              </span>
                            </div>
                          </div>
                          <TicketStateBadge state={ticket.state} className="shrink-0" />
                        </div>

                        <div className="flex items-center justify-between gap-2 text-xs text-[var(--nw-text-tertiary)]">
                          <div className="flex min-w-0 items-center gap-2">
                            <span className="shrink-0">
                              {chain.length > 0
                                ? `第 ${Math.min(ticket.current_step_index + 1, chain.length)}/${chain.length} 级`
                                : '直接审批'}
                            </span>
                            {currentStep && (
                              <span className="truncate">{currentStep.org_name}</span>
                            )}
                          </div>
                          <span className="shrink-0 tabular-nums">
                            {formatListTime(ticket.created_at)}
                          </span>
                        </div>
                      </button>
                    </li>
                  );
                })}
              </ul>
            )}
          </div>

          {total > PAGE_SIZE && (
            <div className="shrink-0 border-t border-border p-3">
              <PaginationBar
                align="end"
                current={page}
                pageSize={PAGE_SIZE}
                total={total}
                onChange={setPage}
                hideOnSinglePage
              />
            </div>
          )}
        </aside>

        {/* 右侧审批详情 */}
        <section
          className={cn(
            'flex min-w-0 flex-1 flex-col bg-background',
            !showMobileDetail && 'hidden lg:flex',
          )}
        >
          {activeTicket ? (
            <TicketDetailPane
              ticket={activeTicket}
              canReview={canReviewTicket(activeTicket)}
              canCancel={canCancelTicket(activeTicket)}
              submitting={decideMutation.isPending || cancelMutation.isPending}
              onBack={() => onSelectTicket(null)}
              onApprove={() => handleOpenDecision('approve', activeTicket)}
              onReject={() => handleOpenDecision('reject', activeTicket)}
              onCancelTicket={() => handleCancel(activeTicket)}
            />
          ) : (
            <div className="flex flex-1 items-center justify-center p-6">
              <EmptyState
                compact
                icon={<ClipboardCheck className="size-6" />}
                title="选择审批单"
                description="点击左侧工单查看详情、授权范围与审批进度"
              />
            </div>
          )}
        </section>
      </div>

      <Dialog
        open={Boolean(decisionDialog)}
        onOpenChange={(open) => {
          if (!open && !decideMutation.isPending) {
            setDecisionDialog(null);
            setComment('');
          }
        }}
      >
        <DialogContent>
          <DialogHeader>
            <DialogTitle>
              {decisionDialog?.action === 'reject' ? '驳回审批申请' : '确认通过审批'}
            </DialogTitle>
            <DialogDescription>
              {decisionDialog
                ? `目标资产：${decisionDialog.ticket.resource_name || `${RESOURCE_TYPE_LABELS[decisionDialog.ticket.resource_type]} #${decisionDialog.ticket.resource_id}`}`
                : ''}
            </DialogDescription>
          </DialogHeader>

          <form
            className="flex flex-col gap-4"
            onSubmit={(e) => {
              e.preventDefault();
              if (!decisionDialog) return;
              if (decisionDialog.action === 'reject' && !comment.trim()) return;
              decideMutation.mutate({
                action: decisionDialog.action,
                ticket: decisionDialog.ticket,
                text: comment.trim(),
              });
            }}
          >
            <div className="flex flex-col gap-2">
              <Label htmlFor="approval-decision-comment">
                {decisionDialog?.action === 'reject' ? '驳回原因（必填）' : '审批意见（选填）'}
              </Label>
              <Textarea
                id="approval-decision-comment"
                rows={3}
                maxLength={512}
                value={comment}
                disabled={decideMutation.isPending}
                onChange={(e) => setComment(e.target.value)}
                placeholder={
                  decisionDialog?.action === 'reject'
                    ? '请说明驳回原因，便于申请人修改后重新提交'
                    : '可填写审批备注'
                }
              />
            </div>

            <DialogFooter>
              <Button
                type="button"
                variant="outline"
                disabled={decideMutation.isPending}
                onClick={() => {
                  setDecisionDialog(null);
                  setComment('');
                }}
              >
                取消
              </Button>
              <Button
                type="submit"
                variant={decisionDialog?.action === 'reject' ? 'destructive' : 'default'}
                loading={decideMutation.isPending}
                disabled={decisionDialog?.action === 'reject' && !comment.trim()}
              >
                {decisionDialog?.action === 'reject' ? '确认驳回' : '确认通过'}
              </Button>
            </DialogFooter>
          </form>
        </DialogContent>
      </Dialog>
    </div>
  );
}

interface DetailPaneProps {
  ticket: ApprovalTicket;
  canReview: boolean;
  canCancel: boolean;
  submitting: boolean;
  onBack: () => void;
  onApprove: () => void;
  onReject: () => void;
  onCancelTicket: () => void;
}

function TicketDetailPane({
  ticket,
  canReview,
  canCancel,
  submitting,
  onBack,
  onApprove,
  onReject,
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
  const versionDiffs = extractVersionDiffs(ticket.requested_grant_payload);

  return (
    <>
      <div className="flex shrink-0 flex-wrap items-center justify-between gap-3 border-b border-border px-6 py-4">
        <div className="flex min-w-0 items-center gap-2">
          <Button
            type="button"
            variant="outline"
            size="xs"
            onClick={onBack}
            className="shrink-0 lg:hidden"
          >
            返回列表
          </Button>
          <h2 className="truncate text-base font-semibold text-foreground">{title}</h2>
          {ticket.resource_version != null && (
            <Badge variant="secondary" className="shrink-0 font-mono text-xs font-normal">
              v{ticket.resource_version}
            </Badge>
          )}
          <TicketStateBadge state={ticket.state} className="shrink-0" />
        </div>

        {(canReview || canCancel) && (
          <div className="flex items-center gap-2">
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
            {canReview && (
              <>
                <Button
                  type="button"
                  variant="destructive"
                  size="sm"
                  disabled={submitting}
                  onClick={onReject}
                >
                  <X className="size-3.5" />
                  驳回
                </Button>
                <Button type="button" size="sm" disabled={submitting} onClick={onApprove}>
                  <Check className="size-3.5" />
                  通过
                </Button>
              </>
            )}
          </div>
        )}
      </div>

      <div className="flex flex-1 flex-col gap-6 overflow-y-auto p-6">
        <InfoPanel items={infoItems} />

        {versionDiffs.length > 0 && (
          <section className="flex flex-col gap-2">
            <h3 className="text-sm font-semibold text-foreground">版本变更对比</h3>
            <div className="divide-y divide-border overflow-hidden rounded-lg border border-border bg-card">
              {versionDiffs.map((item, index) => (
                <div key={`${item.field}-${index}`} className="flex flex-col gap-2 p-3 text-xs">
                  <span className="font-medium text-foreground">{item.field}</span>
                  <div className="grid grid-cols-1 gap-2 sm:grid-cols-2">
                    <div className="rounded-md bg-muted p-2">
                      <div className="mb-1 text-[var(--nw-text-tertiary)]">变更前</div>
                      <div className="break-words text-muted-foreground">{item.before}</div>
                    </div>
                    <div className="rounded-md border border-[var(--nw-primary-border)] bg-[var(--nw-primary-subtle)] p-2">
                      <div className="mb-1 text-[var(--nw-type-accent)]">变更后</div>
                      <div className="break-words text-foreground">{item.after}</div>
                    </div>
                  </div>
                </div>
              ))}
            </div>
          </section>
        )}

        {requestedGrants.length > 0 && (
          <section className="flex flex-col gap-2">
            <h3 className="text-sm font-semibold text-foreground">申请授权范围</h3>
            <ul className="divide-y divide-border rounded-lg border border-border bg-card">
              {requestedGrants.map((g, idx) => (
                <li
                  key={`${g.grantee_type}-${g.grantee_id}-${idx}`}
                  className="flex items-center justify-between gap-2 px-4 py-3 text-xs"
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
                  <span className="text-muted-foreground">
                    {ACCESS_LEVEL_LABELS[(g.access_level ?? 'use') as GrantAccessLevel] ??
                      g.access_level ??
                      '使用'}
                  </span>
                </li>
              ))}
            </ul>
          </section>
        )}

        <section className="flex flex-col gap-3">
          <h3 className="text-sm font-semibold text-foreground">审批进度</h3>
          {chain.length === 0 ? (
            <p className="text-xs text-muted-foreground">暂无审批节点记录</p>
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
                        ? 'border-[var(--nw-primary-border)] bg-[var(--nw-primary-subtle)]'
                        : 'border-border bg-card',
                    )}
                  >
                    <div className="flex flex-wrap items-center justify-between gap-2">
                      <div className="flex flex-wrap items-center gap-2">
                        {icon}
                        <span className="text-ui font-medium text-foreground">
                          第 {index + 1} 级
                        </span>
                        <span className="text-ui font-medium text-foreground">{step.org_name}</span>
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

interface VersionDiffEntry {
  field: string;
  before: string;
  after: string;
}

function formatDiffValue(val: unknown): string {
  if (val === null || val === undefined || val === '') return '无';
  if (typeof val === 'string' || typeof val === 'number' || typeof val === 'boolean') {
    return String(val);
  }
  try {
    return JSON.stringify(val);
  } catch {
    return String(val);
  }
}

function extractVersionDiffs(payload?: Record<string, unknown>): VersionDiffEntry[] {
  if (!payload) return [];
  const rawList =
    payload.changes ?? payload.field_changes ?? payload.diff ?? payload.version_changes;
  if (Array.isArray(rawList)) {
    return rawList
      .filter((item): item is Record<string, unknown> => Boolean(item && typeof item === 'object'))
      .map((item) => ({
        field: String(item.label ?? item.field ?? item.name ?? '变更项'),
        before: formatDiffValue(item.before ?? item.old ?? item.from),
        after: formatDiffValue(item.after ?? item.new ?? item.to),
      }));
  }
  if (rawList && typeof rawList === 'object') {
    return Object.entries(rawList as Record<string, unknown>).map(([field, value]) => {
      if (value && typeof value === 'object' && !Array.isArray(value)) {
        const record = value as Record<string, unknown>;
        return {
          field,
          before: formatDiffValue(record.before ?? record.old ?? record.from),
          after: formatDiffValue(record.after ?? record.new ?? record.to),
        };
      }
      return {
        field,
        before: '无',
        after: formatDiffValue(value),
      };
    });
  }
  return [];
}
