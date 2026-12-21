import { useMutation } from '@tanstack/react-query';
import { Check, CheckCircle2, ClipboardCheck, Clock3, X, XCircle } from 'lucide-react';
import { useMemo, useRef, useState } from 'react';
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
import { PageFilters } from '@/components/PageShell';
import { PaginationBar } from '@/components/PaginationBar';
import { SearchInput } from '@/components/SearchInput';
import { SegmentedControl, type SegmentedOption } from '@/components/SegmentedControl';
import { Badge } from '@/components/ui/badge';
import { Button } from '@/components/ui/button';
import { Input } from '@/components/ui/input';
import {
  Select,
  SelectContent,
  SelectItem,
  SelectTrigger,
  SelectValue,
} from '@/components/ui/select';
import { Skeleton } from '@/components/ui/skeleton';
import { usePermissions } from '@/features/auth/permissions';
import {
  ACCESS_LEVEL_LABELS,
  CHAIN_STEP_STATUS_LABELS,
  GRANTEE_TYPE_LABELS,
  RESOURCE_TYPE_LABELS,
  TICKET_KIND_LABELS,
  TICKET_STATE_LABELS,
  TicketStateBadge,
} from '@/features/governance/labels';
import {
  useApprovalTicket,
  useApprovalTickets,
  usePendingReviewCount,
  useRefreshGovernance,
} from '@/features/governance/queries';
import { cn } from '@/lib/utils';
import { formatListTime, formatTime } from '@/utils/format';
import { matchesKeyword } from '@/utils/search';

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

/** 审批中心面板：筛选行 + 左右双栏主从列表与详情 + 底部内联审批操作栏。 */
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

  const effectiveScope: ApprovalTicketScope =
    scope === 'pending_my_review' && !canReviewApproval
      ? 'mine'
      : scope === 'all' && !canReviewApproval && !isPlatformAdmin
        ? 'mine'
        : scope;

  const pendingCountQuery = usePendingReviewCount(Boolean(user) && canReviewApproval);
  const mineCountQuery = useApprovalTickets(
    { scope: 'mine', page: 1, page_size: 1 },
    Boolean(user),
  );
  const allCountQuery = useApprovalTickets(
    { scope: 'all', page: 1, page_size: 1 },
    Boolean(user) && (canReviewApproval || isPlatformAdmin),
  );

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
    ...(canReviewApproval
      ? [
          {
            value: 'pending_my_review' as const,
            label: renderSegmentLabel('待我审批', pendingCountQuery.data),
          },
        ]
      : []),
    {
      value: 'mine',
      label: renderSegmentLabel('我发起的', mineCountQuery.data?.total),
    },
    ...(canReviewApproval || isPlatformAdmin
      ? [
          {
            value: 'all' as const,
            label: renderSegmentLabel('全部', allCountQuery.data?.total),
          },
        ]
      : []),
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

      <div className="flex min-h-[540px] flex-col overflow-hidden rounded-xl border border-border bg-card lg:h-[calc(100dvh-14.5rem)] lg:min-h-[540px] lg:flex-row">
        {/* 左侧工单列表 */}
        <aside
          className={cn(
            'flex min-h-0 w-full flex-col border-border bg-[var(--nw-surface-muted)] lg:w-96 lg:shrink-0 lg:border-r',
            showMobileDetail && 'hidden lg:flex',
          )}
        >
          <div className="min-h-0 flex-1 overflow-y-auto p-3">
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
            'flex min-h-0 min-w-0 flex-1 flex-col bg-background',
            !showMobileDetail && 'hidden lg:flex',
          )}
        >
          {activeTicket ? (
            <TicketDetailPane
              key={activeTicket.id}
              ticket={activeTicket}
              canReview={canReviewTicket(activeTicket)}
              canCancel={canCancelTicket(activeTicket)}
              submitting={decideMutation.isPending || cancelMutation.isPending}
              submittingAction={decideMutation.isPending ? decideMutation.variables?.action : null}
              onBack={() => onSelectTicket(null)}
              onDecide={(action, text) =>
                decideMutation.mutateAsync({ action, ticket: activeTicket, text })
              }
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
    </div>
  );
}

function renderSegmentLabel(label: string, count?: number) {
  return (
    <span className="inline-flex items-center gap-1.5">
      <span>{label}</span>
      {count !== undefined && (
        <span className="text-xs text-muted-foreground tabular-nums">{count}</span>
      )}
    </span>
  );
}

interface DetailPaneProps {
  ticket: ApprovalTicket;
  canReview: boolean;
  canCancel: boolean;
  submitting: boolean;
  submittingAction: 'approve' | 'reject' | null;
  onBack: () => void;
  onDecide: (action: 'approve' | 'reject', text: string) => Promise<ApprovalTicket>;
  onCancelTicket: () => void;
}

function TicketDetailPane({
  ticket,
  canReview,
  canCancel,
  submitting,
  submittingAction,
  onBack,
  onDecide,
  onCancelTicket,
}: DetailPaneProps) {
  const [comment, setComment] = useState('');
  const [commentInvalid, setCommentInvalid] = useState(false);
  const commentInputRef = useRef<HTMLInputElement>(null);

  const title =
    ticket.resource_name || `${RESOURCE_TYPE_LABELS[ticket.resource_type]} #${ticket.resource_id}`;
  const requesterName = ticket.requester_name || `用户 #${ticket.requester_user_id}`;

  const chain = ticket.approval_chain ?? [];
  const requestedGrants = extractRequestedGrants(ticket.requested_grant_payload);
  const versionDiffs = extractVersionDiffs(ticket.requested_grant_payload);

  const handleSubmitDecision = async (action: 'approve' | 'reject') => {
    const text = comment.trim();
    if (action === 'reject' && !text) {
      setCommentInvalid(true);
      toast.warning('驳回时请先填写审批意见');
      commentInputRef.current?.focus();
      return;
    }
    setCommentInvalid(false);
    try {
      await onDecide(action, text);
      setComment('');
    } catch {
      // 错误提示由 mutation 的 onError 统一处理
    }
  };

  return (
    <>
      <div className="flex shrink-0 flex-col gap-2 border-b border-border px-6 py-4">
        <div className="flex flex-wrap items-center justify-between gap-3">
          <div className="flex min-w-0 flex-wrap items-center gap-2">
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
            <Badge variant="secondary" className="shrink-0 font-normal text-muted-foreground">
              {TICKET_KIND_LABELS[ticket.ticket_kind]}
            </Badge>
            {ticket.resource_version != null && (
              <Badge variant="secondary" className="shrink-0 font-mono text-xs font-normal">
                v{ticket.resource_version}
              </Badge>
            )}
            <TicketStateBadge state={ticket.state} className="shrink-0" />
          </div>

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

        <div className="flex flex-wrap items-center gap-x-4 gap-y-1 text-xs text-muted-foreground">
          <span>
            单号 <span className="font-mono text-foreground">{ticket.id}</span>
          </span>
          <span>
            申请人：<span className="text-foreground">{requesterName}</span>
          </span>
          <span className="tabular-nums">{formatTime(ticket.created_at)}</span>
          {ticket.decided_at && (
            <span className="tabular-nums">终审于 {formatTime(ticket.decided_at)}</span>
          )}
        </div>
      </div>

      <div className="flex min-h-0 flex-1 flex-col gap-4 overflow-y-auto px-6 py-4">
        {(ticket.reason || ticket.external_oa_ref) && (
          <div className="flex flex-col gap-2 rounded-lg border border-border bg-[var(--nw-surface-muted)] px-4 py-3 text-xs">
            {ticket.reason && (
              <div className="flex items-start gap-2">
                <span className="shrink-0 text-muted-foreground">申请说明</span>
                <span className="break-words text-foreground">{ticket.reason}</span>
              </div>
            )}
            {ticket.external_oa_ref && (
              <div className="flex items-center gap-2">
                <span className="shrink-0 text-muted-foreground">外部 OA 单号</span>
                <span className="font-mono text-foreground">{ticket.external_oa_ref}</span>
              </div>
            )}
          </div>
        )}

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
            <h3 className="text-sm font-semibold text-foreground">共享范围</h3>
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

      {canReview && (
        <div className="flex shrink-0 flex-wrap items-center gap-3 border-t border-border px-6 py-4">
          <Input
            ref={commentInputRef}
            value={comment}
            maxLength={512}
            disabled={submitting}
            aria-label="审批意见"
            aria-invalid={commentInvalid || undefined}
            placeholder="审批意见（驳回时必填）"
            className="min-w-48 flex-1"
            onChange={(e) => {
              setComment(e.target.value);
              if (commentInvalid && e.target.value.trim()) {
                setCommentInvalid(false);
              }
            }}
          />
          <div className="flex shrink-0 items-center gap-2">
            <Button
              type="button"
              variant="destructive"
              size="sm"
              disabled={submitting}
              loading={submittingAction === 'reject'}
              onClick={() => void handleSubmitDecision('reject')}
            >
              <X className="size-3.5" />
              驳回
            </Button>
            <Button
              type="button"
              variant="default"
              size="sm"
              disabled={submitting}
              loading={submittingAction === 'approve'}
              onClick={() => void handleSubmitDecision('approve')}
            >
              <Check className="size-3.5" />
              同意
            </Button>
          </div>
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
