import { useQueryClient } from '@tanstack/react-query';
import {
  AlertTriangle,
  ArrowUpRight,
  Clock,
  MoreHorizontal,
  PauseCircle,
  Play,
  PlayCircle,
  Trash2,
} from 'lucide-react';
import { useState } from 'react';
import { useNavigate } from 'react-router';
import { toast } from 'sonner';
import { automationApi, type Automation } from '@/api/automations';
import { breakpoints } from '@/app/breakpoints';
import { confirmDialog } from '@/components/ConfirmDialog';
import { EmptyState } from '@/components/EmptyState';
import { PaginationBar } from '@/components/PaginationBar';
import { Alert, AlertTitle } from '@/components/ui/alert';
import { Badge } from '@/components/ui/badge';
import { Button } from '@/components/ui/button';
import {
  DropdownMenu,
  DropdownMenuContent,
  DropdownMenuItem,
  DropdownMenuSeparator,
  DropdownMenuTrigger,
} from '@/components/ui/dropdown-menu';
import { SheetDescription, SheetFooter, SheetHeader, SheetTitle } from '@/components/ui/sheet';
import { Skeleton } from '@/components/ui/skeleton';
import { Tabs, TabsList, TabsTrigger } from '@/components/ui/tabs';
import { Tooltip, TooltipContent, TooltipTrigger } from '@/components/ui/tooltip';
import { useAction } from '@/hooks/useAction';
import { useMinWidth } from '@/hooks/useMediaQuery';
import { cn } from '@/lib/utils';
import { formatTime } from '@/utils/format';
import { AutomationRuleForm } from './AutomationRuleForm';
import { DispatchCard } from './DispatchCard';
import {
  automationKeys,
  useAutomationAgents,
  useAutomationDefaultAgent,
  useAutomationDetail,
  useAutomationDispatches,
  useAutomationModels,
  useAutomationProjects,
  useRefreshAutomations,
} from './queries';
import { AUTOMATION_STATE_META, formValuesToInput, PAUSE_REASON_LABELS } from './schedule';
import type { WebhookSecretPayload } from './WebhookSecretDialog';

const EDIT_FORM_ID = 'automation-edit-form';
const DISPATCH_PAGE_SIZE = 20;

interface Props {
  automationId: string;
  onClose: () => void;
  onDeleted: () => void;
  onWebhookSecret: (payload: WebhookSecretPayload) => void;
  onDirtyChange: (dirty: boolean) => void;
}

export function AutomationDetailPanel({
  automationId,
  onClose,
  onDeleted,
  onWebhookSecret,
  onDirtyChange,
}: Props) {
  const navigate = useNavigate();
  const queryClient = useQueryClient();
  const isTabletUp = useMinWidth(breakpoints.tablet);
  const [tab, setTab] = useState<'rules' | 'dispatches'>('rules');
  const [dispatchPage, setDispatchPage] = useState(1);
  const [isDirty, setIsDirty] = useState(false);

  const detailQuery = useAutomationDetail(automationId);
  const agentsQuery = useAutomationAgents();
  const defaultAgentQuery = useAutomationDefaultAgent();
  const modelsQuery = useAutomationModels();
  const projectsQuery = useAutomationProjects();
  const dispatchesQuery = useAutomationDispatches(
    tab === 'dispatches' ? automationId : undefined,
    dispatchPage,
    DISPATCH_PAGE_SIZE,
  );

  const refresh = useRefreshAutomations();
  const { run, pending } = useAction(refresh);
  const automation = detailQuery.data;

  const handleDirtyChange = (dirty: boolean) => {
    setIsDirty(dirty);
    onDirtyChange(dirty);
  };

  const handlePauseOrResume = async (item: Automation) => {
    if (item.state === 'active') {
      await run(() => automationApi.pause(item), '自动任务已暂停');
    } else if (item.state === 'paused') {
      await run(() => automationApi.resume(item), '自动任务已恢复启用');
    }
  };

  const handleTrigger = async (item: Automation) => {
    const ok = await run(() => automationApi.trigger(item.id), '已触发一次试跑');
    if (ok) {
      setDispatchPage(1);
      setTab('dispatches');
    }
  };

  const handleDelete = async (item: Automation) => {
    const ok = await confirmDialog({
      title: `删除自动任务「${item.name}」？`,
      description: '删除后将停止后续触发，并取消当前仍在运行的关联任务。',
      confirmText: '删除',
      destructive: true,
      onConfirm: () => automationApi.remove(item),
    });
    if (ok) {
      toast.success('自动任务已删除');
      onDirtyChange(false);
      void queryClient.cancelQueries({ queryKey: automationKeys.detail(item.id) });
      onDeleted();
      void Promise.all([
        queryClient.invalidateQueries({ queryKey: automationKeys.lists() }),
        queryClient.invalidateQueries({ queryKey: automationKeys.inboxes() }),
        queryClient.invalidateQueries({ queryKey: automationKeys.inboxSummary() }),
      ]);
    }
  };

  const handleRotateWebhookSecret = async (item: Automation) => {
    try {
      const result = await automationApi.rotateWebhookSecret(item);
      await refresh();
      onWebhookSecret({
        automationName: item.name,
        webhook: result.webhook,
        secret: result.webhook_secret,
        rotated: Boolean(item.webhook?.has_secret),
      });
    } catch (err) {
      toast.error(err instanceof Error ? err.message : '密钥轮换失败');
    }
  };

  const handleRevokeStandingGrant = async (item: Automation, toolId: number | null) => {
    await run(
      () => automationApi.revokeStandingGrants(item.id, item.standing_grants.version, toolId),
      toolId == null ? '已撤销全部常驻授权' : '已撤销工具常驻授权',
    );
  };

  const handleMarkRead = async (dispatchId: string) => {
    try {
      await automationApi.markDispatchRead(dispatchId);
      await refresh();
    } catch (err) {
      toast.error(err instanceof Error ? err.message : '标记已读失败');
    }
  };

  const linkedSessionId = automation?.dedicated_session_id || automation?.source_session_id || null;
  const attentionBadge =
    automation && (automation.waiting_approval_count > 0 || automation.unread_count > 0)
      ? automation.waiting_approval_count > 0
        ? automation.waiting_approval_count
        : automation.unread_count
      : 0;

  const subtitle = automation
    ? automation.state === 'active' && automation.next_run_at
      ? `下次运行：${formatTime(automation.next_run_at)}`
      : automation.state === 'paused' && automation.pause_reason
        ? PAUSE_REASON_LABELS[automation.pause_reason]
        : automation.schedule_summary
    : undefined;

  return (
    <>
      <SheetHeader className="border-b border-border px-6 py-4 pr-12">
        <div className="flex flex-wrap items-center gap-2">
          <SheetTitle className="min-w-0 truncate">{automation?.name ?? '自动任务详情'}</SheetTitle>
          {automation && (
            <Badge
              variant="outline"
              className={cn('shrink-0', AUTOMATION_STATE_META[automation.state].badgeClass)}
            >
              {AUTOMATION_STATE_META[automation.state].label}
            </Badge>
          )}
        </div>
        {subtitle ? (
          <SheetDescription className="truncate text-xs">{subtitle}</SheetDescription>
        ) : (
          <SheetDescription className="sr-only">编辑自动任务规则与查看运行记录</SheetDescription>
        )}
      </SheetHeader>

      {detailQuery.isLoading ? (
        <div className="flex flex-1 flex-col gap-4 overflow-y-auto px-6 py-6">
          <Skeleton className="h-9 w-48" />
          <Skeleton className="h-10 w-full" />
          <Skeleton className="h-24 w-full" />
          <Skeleton className="h-44 w-full" />
        </div>
      ) : !automation ? (
        <div className="flex flex-1 items-center justify-center px-6 py-6">
          <EmptyState
            title="未找到该自动任务"
            description="可能已被删除或暂无访问权限。"
            action={
              <Button type="button" variant="outline" onClick={onClose}>
                返回列表
              </Button>
            }
          />
        </div>
      ) : (
        <>
          <div className="flex-1 overflow-y-auto px-6 py-6">
            <div className="mb-6 flex items-center justify-between gap-3">
              <Tabs value={tab} onValueChange={(v) => setTab(v as 'rules' | 'dispatches')}>
                <TabsList variant="line">
                  <TabsTrigger value="rules">规则</TabsTrigger>
                  <TabsTrigger value="dispatches">
                    任务运行记录
                    {attentionBadge > 0 && (
                      <Badge
                        variant="outline"
                        className={cn(
                          'ml-0.5 h-5 min-w-5 px-1.5 text-xs',
                          automation.waiting_approval_count
                            ? 'border-[var(--nw-warning-border)] bg-[var(--nw-warning-bg)] text-[var(--nw-warning-strong)]'
                            : 'border-[var(--nw-primary-border)] bg-[var(--nw-primary-subtle)] text-[var(--nw-type-accent)]',
                        )}
                      >
                        {attentionBadge}
                      </Badge>
                    )}
                  </TabsTrigger>
                </TabsList>
              </Tabs>

              <div className="flex shrink-0 items-center gap-1">
                {isTabletUp ? (
                  <>
                    <Tooltip>
                      <TooltipTrigger
                        render={
                          <Button
                            type="button"
                            variant="ghost"
                            size="icon-sm"
                            disabled={pending}
                            aria-label="立即试跑"
                            onClick={() => void handleTrigger(automation)}
                          />
                        }
                      >
                        <Play className="size-4" />
                      </TooltipTrigger>
                      <TooltipContent>立即试跑</TooltipContent>
                    </Tooltip>

                    {automation.state !== 'completed' && (
                      <Tooltip>
                        <TooltipTrigger
                          render={
                            <Button
                              type="button"
                              variant="ghost"
                              size="icon-sm"
                              disabled={pending}
                              aria-label={automation.state === 'active' ? '暂停任务' : '恢复启用'}
                              onClick={() => void handlePauseOrResume(automation)}
                            />
                          }
                        >
                          {automation.state === 'active' ? (
                            <PauseCircle className="size-4" />
                          ) : (
                            <PlayCircle className="size-4" />
                          )}
                        </TooltipTrigger>
                        <TooltipContent>
                          {automation.state === 'active' ? '暂停任务' : '恢复启用'}
                        </TooltipContent>
                      </Tooltip>
                    )}

                    <Tooltip>
                      <TooltipTrigger
                        render={
                          <Button
                            type="button"
                            variant="ghost"
                            size="icon-sm"
                            disabled={pending}
                            aria-label="删除任务"
                            className="text-muted-foreground hover:text-destructive"
                            onClick={() => void handleDelete(automation)}
                          />
                        }
                      >
                        <Trash2 className="size-4" />
                      </TooltipTrigger>
                      <TooltipContent>删除</TooltipContent>
                    </Tooltip>
                  </>
                ) : (
                  <DropdownMenu>
                    <DropdownMenuTrigger
                      render={
                        <Button
                          type="button"
                          variant="ghost"
                          size="icon-sm"
                          disabled={pending}
                          aria-label="更多操作"
                        />
                      }
                    >
                      <MoreHorizontal className="size-4" />
                    </DropdownMenuTrigger>
                    <DropdownMenuContent align="end">
                      <DropdownMenuItem onClick={() => void handleTrigger(automation)}>
                        <Play className="size-4" />
                        立即试跑
                      </DropdownMenuItem>
                      {automation.state !== 'completed' && (
                        <DropdownMenuItem onClick={() => void handlePauseOrResume(automation)}>
                          {automation.state === 'active' ? (
                            <>
                              <PauseCircle className="size-4" />
                              暂停任务
                            </>
                          ) : (
                            <>
                              <PlayCircle className="size-4" />
                              恢复启用
                            </>
                          )}
                        </DropdownMenuItem>
                      )}
                      {linkedSessionId && (
                        <DropdownMenuItem onClick={() => void navigate(`/chat/${linkedSessionId}`)}>
                          <ArrowUpRight className="size-4" />
                          查看关联对话
                        </DropdownMenuItem>
                      )}
                      <DropdownMenuSeparator />
                      <DropdownMenuItem
                        variant="destructive"
                        onClick={() => void handleDelete(automation)}
                      >
                        <Trash2 className="size-4" />
                        删除
                      </DropdownMenuItem>
                    </DropdownMenuContent>
                  </DropdownMenu>
                )}
              </div>
            </div>

            {automation.state === 'paused' &&
              automation.pause_reason === 'consecutive_failures' && (
                <Alert className="mb-5 border-[var(--nw-error-border)] bg-[var(--nw-error-bg)] text-[var(--nw-error)]">
                  <AlertTriangle className="size-4" />
                  <AlertTitle className="flex items-center justify-between gap-2">
                    <span>连续失败 {automation.consecutive_failures} 次，任务已自动暂停</span>
                    <Button
                      type="button"
                      size="sm"
                      variant="outline"
                      className="h-7 px-2.5 text-xs"
                      disabled={pending}
                      onClick={() => void handlePauseOrResume(automation)}
                    >
                      恢复启用
                    </Button>
                  </AlertTitle>
                </Alert>
              )}

            {automation.state === 'paused' && automation.pause_reason === 'agent_deleted' && (
              <Alert className="mb-5 border-[var(--nw-warning-border)] bg-[var(--nw-warning-bg)] text-[var(--nw-warning-strong)]">
                <AlertTriangle className="size-4" />
                <AlertTitle>原关联 AI员工已删除，请重新选择 AI员工后保存并启用</AlertTitle>
              </Alert>
            )}

            {automation.state === 'paused' &&
              (automation.pause_reason === 'project_archived' ||
                automation.pause_reason === 'project_deleted') && (
                <Alert className="mb-5 border-[var(--nw-warning-border)] bg-[var(--nw-warning-bg)] text-[var(--nw-warning-strong)]">
                  <AlertTriangle className="size-4" />
                  <AlertTitle>
                    {automation.pause_reason === 'project_archived'
                      ? '所属项目已归档，请取消归档或调整工作区后恢复启用'
                      : '原所属项目已删除，请重新选择工作区后保存并启用'}
                  </AlertTitle>
                </Alert>
              )}

            {tab === 'rules' && automation.waiting_approval_count > 0 && (
              <Alert className="mb-5 border-[var(--nw-warning-border)] bg-[var(--nw-warning-bg)] text-[var(--nw-warning-strong)]">
                <AlertTriangle className="size-4" />
                <AlertTitle className="flex items-center justify-between gap-2">
                  <span>有 {automation.waiting_approval_count} 条运行记录等待人工审批</span>
                  <Button
                    type="button"
                    size="sm"
                    variant="outline"
                    className="h-7 px-2.5 text-xs"
                    onClick={() => setTab('dispatches')}
                  >
                    去处理
                  </Button>
                </AlertTitle>
              </Alert>
            )}

            {tab === 'rules' ? (
              agentsQuery.data && modelsQuery.data ? (
                <AutomationRuleForm
                  key={`${automation.id}-${automation.version}`}
                  formId={EDIT_FORM_ID}
                  current={automation}
                  agents={agentsQuery.data}
                  defaultAgentName={defaultAgentQuery.data?.name}
                  models={modelsQuery.data}
                  projects={projectsQuery.data ?? []}
                  disabled={pending}
                  onDirtyChange={handleDirtyChange}
                  onRotateWebhookSecret={() => handleRotateWebhookSecret(automation)}
                  onRevokeStandingGrant={(toolId) => handleRevokeStandingGrant(automation, toolId)}
                  onSubmit={async (values) => {
                    const ok = await run(
                      () => automationApi.update(automation, formValuesToInput(values)),
                      '自动任务已保存',
                    );
                    if (ok) handleDirtyChange(false);
                  }}
                />
              ) : (
                <div className="flex flex-col gap-4">
                  <Skeleton className="h-10 w-full" />
                  <Skeleton className="h-24 w-full" />
                  <Skeleton className="h-44 w-full" />
                </div>
              )
            ) : dispatchesQuery.isLoading ? (
              <div className="flex flex-col gap-3">
                <Skeleton className="h-28 w-full" />
                <Skeleton className="h-28 w-full" />
                <Skeleton className="h-28 w-full" />
              </div>
            ) : (dispatchesQuery.data?.items.length ?? 0) === 0 ? (
              <EmptyState
                compact
                icon={<Clock className="size-6" />}
                title="暂无运行记录"
                action={
                  <Button
                    type="button"
                    size="sm"
                    variant="outline"
                    disabled={pending}
                    onClick={() => void handleTrigger(automation)}
                  >
                    <Play className="size-3.5" />
                    立即试跑
                  </Button>
                }
              />
            ) : (
              <div className="flex flex-col gap-3">
                {dispatchesQuery.data!.items.map((dispatch) => (
                  <DispatchCard
                    key={dispatch.id}
                    dispatch={dispatch}
                    onMarkRead={(id) => void handleMarkRead(id)}
                  />
                ))}
                <PaginationBar
                  className="pt-2"
                  size="sm"
                  hideOnSinglePage
                  current={dispatchPage}
                  pageSize={DISPATCH_PAGE_SIZE}
                  total={dispatchesQuery.data!.total}
                  onChange={(nextPage) => setDispatchPage(nextPage)}
                />
              </div>
            )}
          </div>

          <SheetFooter className="flex-row items-center justify-between gap-3 border-t border-border px-6 py-4">
            <div>
              {linkedSessionId && (
                <Button
                  type="button"
                  variant="outline"
                  onClick={() => void navigate(`/chat/${linkedSessionId}`)}
                >
                  <ArrowUpRight className="size-3.5" />
                  查看关联对话
                </Button>
              )}
            </div>
            <div className="flex items-center gap-3">
              {tab === 'rules' ? (
                <>
                  <Button type="button" variant="outline" onClick={onClose}>
                    取消
                  </Button>
                  <Button type="submit" form={EDIT_FORM_ID} disabled={!isDirty} loading={pending}>
                    保存
                  </Button>
                </>
              ) : (
                <Button type="button" variant="outline" onClick={onClose}>
                  关闭
                </Button>
              )}
            </div>
          </SheetFooter>
        </>
      )}
    </>
  );
}
