import {
  ArrowLeft,
  ChevronRight,
  ExternalLink,
  KeyRound,
  Pause,
  PencilLine,
  Play,
  Square,
  Trash2,
} from 'lucide-react';
import { useState } from 'react';
import { toast } from 'sonner';
import {
  spaceApi,
  type Space,
  type SpaceAgent,
  type SpaceAutomation,
  type SpaceAutomationDispatchState,
} from '@/api/spaces';
import { confirmDialog } from '@/components/ConfirmDialog';
import { CopyActionButton } from '@/components/CopyActionButton';
import { EmptyState } from '@/components/EmptyState';
import { InfoPanel } from '@/components/InfoPanel';
import { Badge } from '@/components/ui/badge';
import { Button } from '@/components/ui/button';
import { Skeleton } from '@/components/ui/skeleton';
import {
  buildWebhookUrl,
  DISPATCH_REASON_LABELS,
  formatDuration as formatDispatchDuration,
} from '@/features/automations/schedule';
import {
  WebhookSecretDialog,
  type WebhookSecretPayload,
} from '@/features/automations/WebhookSecretDialog';
import { cn } from '@/lib/utils';
import { formatTime } from '@/utils/format';
import { TONE_BADGE_CLASS, TONE_DOT_CLASS, type SubagentTone } from '../subagentStatus';
import {
  useSpace,
  useSpaceAgents,
  useSpaceAutomation,
  useSpaceAutomationDispatches,
  useSpaceCache,
} from './queries';
import { automationStatusView, SpaceAutomationFormDialog } from './SpaceAutomationsPanel';

const DISPATCH_VIEW: Record<SpaceAutomationDispatchState, { label: string; tone: SubagentTone }> = {
  dispatched: { label: '已派发', tone: 'running' },
  running: { label: '运行中', tone: 'running' },
  waiting_approval: { label: '待审批', tone: 'warning' },
  completed: { label: '已完成', tone: 'success' },
  failed: { label: '运行失败', tone: 'error' },
  skipped: { label: '已跳过', tone: 'muted' },
  missed: { label: '已错过', tone: 'muted' },
  cancelled: { label: '已停止', tone: 'muted' },
};

const APPROVAL_POLICY_TEXT: Record<SpaceAutomation['approval_policy'], string> = {
  wait_approval: '写操作需确认 · 跳过重叠执行',
  deny_unapproved: '未授权写操作直接拒绝 · 跳过重叠执行',
  auto_approve: '全自动执行 · 跳过重叠执行',
};

interface Props {
  spaceId: string;
  space?: Space;
  automationId?: string;
  automation?: SpaceAutomation;
  agents?: SpaceAgent[];
  fallbackTitle: string;
  canManage?: boolean;
  onBack?: () => void;
  onDeleted?: () => void;
  onEnterSpace?: (spaceId: string) => void;
  onLocateMessage?: (seq: number) => void;
  onOpenRun?: (runId: string, title: string, tone: SubagentTone) => void;
}

/** 协作群自动任务详情页：可复用于协作群工作区标签页与全局自动任务页，完整覆盖生命周期与 Webhook 管理。 */
export function SpaceAutomationDetailTab({
  spaceId,
  space: passedSpace,
  automationId,
  automation: initialAutomation,
  agents: passedAgents,
  fallbackTitle,
  canManage,
  onBack,
  onDeleted,
  onEnterSpace,
  onLocateMessage,
  onOpenRun,
}: Props) {
  const cache = useSpaceCache();
  const targetId = automationId ?? initialAutomation?.id;
  const detailQuery = useSpaceAutomation(spaceId, targetId);
  const { data: fetchedSpace } = useSpace(passedSpace ? undefined : spaceId);
  const space = passedSpace ?? fetchedSpace;
  const { data: fetchedAgents = [] } = useSpaceAgents(passedAgents ? undefined : spaceId);
  const agents = passedAgents ?? fetchedAgents;
  const { data: dispatches = [] } = useSpaceAutomationDispatches(spaceId, targetId);

  const [busyAction, setBusyAction] = useState<string | null>(null);
  const [editOpen, setEditOpen] = useState(false);
  const [webhookSecret, setWebhookSecret] = useState<WebhookSecretPayload | null>(null);

  const automation = detailQuery.data ?? initialAutomation;

  if (!automation) {
    if (detailQuery.isLoading) {
      return (
        <div className="flex h-full flex-col gap-3 p-4">
          <Skeleton className="h-7 w-48" />
          <Skeleton className="h-28 w-full rounded-xl" />
          <Skeleton className="h-32 w-full rounded-xl" />
        </div>
      );
    }
    return (
      <div className="flex h-full items-center justify-center p-4">
        <EmptyState compact title={fallbackTitle} description="未找到该自动任务配置" />
      </div>
    );
  }

  const effectiveCanManage =
    automation.can_manage !== undefined ? automation.can_manage : Boolean(canManage);
  const status = automationStatusView(automation);
  const isPaused = automation.state === 'paused';
  const grantedTools = automation.standing_grants?.tools ?? [];
  const hasActiveRun = Boolean(
    automation.active_run_id ||
    dispatches.some(
      (d) =>
        d.dispatch_state === 'running' ||
        d.dispatch_state === 'waiting_approval' ||
        d.dispatch_state === 'dispatched',
    ),
  );

  const refreshAll = () =>
    Promise.all([
      cache.refreshAutomationDetail(spaceId, automation.id),
      cache.refreshAutomationDispatches(spaceId, automation.id),
    ]);

  const runAction = async (action: 'trigger' | 'pause' | 'resume' | 'cancel') => {
    setBusyAction(action);
    try {
      if (action === 'trigger') {
        await spaceApi.triggerAutomation(spaceId, automation.id);
      } else if (action === 'pause') {
        await spaceApi.pauseAutomation(spaceId, automation);
      } else if (action === 'resume') {
        await spaceApi.resumeAutomation(spaceId, automation);
      } else {
        await spaceApi.cancelAutomationRun(spaceId, automation.id);
      }
      await refreshAll();
      toast.success(
        action === 'trigger'
          ? '已触发立即运行'
          : action === 'pause'
            ? '已暂停自动任务'
            : action === 'resume'
              ? '已恢复启用自动任务'
              : '已请求停止当前运行',
      );
    } catch (error) {
      toast.error(error instanceof Error ? error.message : '操作失败');
    } finally {
      setBusyAction(null);
    }
  };

  const handleDelete = async () => {
    const ok = await confirmDialog({
      title: `删除群自动任务“${automation.name}”？`,
      description: '删除后将不再按规则触发，历史运行播报仍保留在协作群中。',
      confirmText: '删除',
      destructive: true,
    });
    if (!ok) return;
    setBusyAction('delete');
    try {
      await spaceApi.deleteAutomation(spaceId, automation);
      await cache.refreshAutomations(spaceId);
      toast.success('已删除群自动任务');
      onDeleted?.();
    } catch (error) {
      toast.error(error instanceof Error ? error.message : '删除失败');
    } finally {
      setBusyAction(null);
    }
  };

  const handleRotateSecret = async () => {
    const ok = await confirmDialog({
      title: '轮换 Webhook 回调密钥？',
      description: '轮换后旧密钥立即失效，外部调用方需更新为新密钥。',
      confirmText: '确认轮换',
    });
    if (!ok) return;
    setBusyAction('rotate-secret');
    try {
      const result = await spaceApi.rotateAutomationWebhookSecret(spaceId, automation);
      await cache.refreshAutomationDetail(spaceId, automation.id);
      setWebhookSecret({
        automationName: automation.name,
        webhook: result.webhook,
        secret: result.webhook_secret,
        rotated: true,
      });
    } catch (error) {
      toast.error(error instanceof Error ? error.message : '轮换密钥失败');
    } finally {
      setBusyAction(null);
    }
  };

  const revokeGrant = async (toolId: number | null) => {
    setBusyAction(`revoke:${toolId ?? 'all'}`);
    try {
      await spaceApi.revokeStandingGrant(
        spaceId,
        automation.id,
        automation.standing_grants.version,
        toolId,
      );
      await cache.refreshAutomationDetail(spaceId, automation.id);
      toast.success('已撤销常驻放行授权');
    } catch (error) {
      toast.error(error instanceof Error ? error.message : '撤销授权失败');
    } finally {
      setBusyAction(null);
    }
  };

  const webhookUrl = automation.webhook ? buildWebhookUrl(automation.webhook.callback_path) : '';

  return (
    <div className="relative flex h-full min-h-0 flex-col overflow-hidden bg-background">
      <div className="flex shrink-0 flex-wrap items-center justify-between gap-2 border-b border-border px-3 py-2.5">
        <div className="flex min-w-0 items-center gap-2">
          {onBack && (
            <Button
              type="button"
              variant="ghost"
              size="icon-xs"
              onClick={onBack}
              aria-label="返回自动任务列表"
            >
              <ArrowLeft className="size-4" />
            </Button>
          )}
          <span className="truncate text-sm font-semibold text-foreground">{automation.name}</span>
          <Badge
            variant="outline"
            className={cn('shrink-0 gap-1.5 font-medium', TONE_BADGE_CLASS[status.tone])}
          >
            <span className={cn('size-1.5 rounded-full', TONE_DOT_CLASS[status.tone])} />
            {status.label}
          </Badge>
        </div>

        <div className="flex shrink-0 flex-wrap items-center gap-1.5">
          {onEnterSpace && (
            <Button
              type="button"
              variant="outline"
              size="xs"
              onClick={() => onEnterSpace(spaceId)}
              className="gap-1"
            >
              进入协作群
              <ExternalLink className="size-3" />
            </Button>
          )}

          {effectiveCanManage && (
            <>
              <Button
                type="button"
                size="xs"
                loading={busyAction === 'trigger'}
                onClick={() => void runAction('trigger')}
              >
                <Play className="size-3" />
                立即运行
              </Button>
              {hasActiveRun && (
                <Button
                  type="button"
                  variant="outline"
                  size="xs"
                  loading={busyAction === 'cancel'}
                  onClick={() => void runAction('cancel')}
                  className="border-[var(--nw-error-border)] text-[var(--nw-error)] hover:bg-[var(--nw-error-bg)] hover:text-[var(--nw-error)]"
                >
                  <Square className="size-3" />
                  停止运行
                </Button>
              )}
              <Button
                type="button"
                variant="outline"
                size="xs"
                loading={busyAction === 'pause' || busyAction === 'resume'}
                onClick={() => void runAction(isPaused ? 'resume' : 'pause')}
              >
                {isPaused ? (
                  <>
                    <Play className="size-3" />
                    启用
                  </>
                ) : (
                  <>
                    <Pause className="size-3" />
                    暂停
                  </>
                )}
              </Button>
              <Button
                type="button"
                variant="outline"
                size="xs"
                onClick={() => setEditOpen(true)}
                aria-label="编辑群自动任务"
              >
                <PencilLine className="size-3" />
                编辑
              </Button>
              <Button
                type="button"
                variant="ghost"
                size="icon-xs"
                loading={busyAction === 'delete'}
                onClick={() => void handleDelete()}
                aria-label="删除群自动任务"
                className="text-muted-foreground hover:text-[var(--nw-error)]"
              >
                <Trash2 className="size-3.5" />
              </Button>
            </>
          )}
        </div>
      </div>

      <div className="min-h-0 flex-1 overflow-y-auto p-3">
        <div className="flex flex-col gap-4">
          <section className="flex flex-col gap-2">
            <h3 className="text-xs font-semibold text-foreground">调度与群播报配置</h3>
            <InfoPanel
              className="text-xs"
              items={[
                ...(automation.space_title
                  ? [{ label: '所属协作群', value: automation.space_title }]
                  : []),
                ...(automation.owner_name
                  ? [{ label: '任务发起人', value: automation.owner_name }]
                  : []),
                {
                  label: '触发规则',
                  value: `${automation.schedule_summary}${
                    automation.next_run_at ? ` · 下次：${formatTime(automation.next_run_at)}` : ''
                  }`,
                },
                {
                  label: '执行 AI员工',
                  value:
                    automation.agent_id == null
                      ? `${automation.agent_name || '群助手'} · 内置群助手（无需个人凭据）`
                      : `${automation.agent_name || 'AI员工'} · 独立隔离工作区`,
                },
                { label: '群内播报', value: '全状态播报至本群 · 交付物归入群文件' },
                { label: '审批与防重叠', value: APPROVAL_POLICY_TEXT[automation.approval_policy] },
              ]}
            />
          </section>

          {automation.trigger_type === 'webhook' && automation.webhook && (
            <section className="flex flex-col gap-2 rounded-xl border border-border bg-card p-3">
              <div className="flex items-center justify-between gap-2">
                <h3 className="text-xs font-semibold text-foreground">Webhook 回调配置</h3>
                {effectiveCanManage && (
                  <Button
                    type="button"
                    variant="outline"
                    size="xs"
                    loading={busyAction === 'rotate-secret'}
                    onClick={() => void handleRotateSecret()}
                    className="h-6 gap-1"
                  >
                    <KeyRound className="size-3" />
                    轮换密钥
                  </Button>
                )}
              </div>
              <InfoPanel
                className="text-xs"
                items={[
                  {
                    label: '回调地址',
                    value: (
                      <span className="inline-flex items-center justify-end gap-1.5 font-mono text-xs">
                        <span className="break-all">{webhookUrl}</span>
                        <CopyActionButton text={webhookUrl} label="复制回调地址" />
                      </span>
                    ),
                  },
                  {
                    label: '鉴权方式',
                    value:
                      automation.webhook.auth_mode === 'hmac_sha256'
                        ? 'HMAC-SHA256 签名'
                        : 'Bearer Token',
                  },
                  {
                    label: '鉴权请求头',
                    value: <span className="font-mono">{automation.webhook.header_name}</span>,
                  },
                  ...(automation.webhook.secret_hint
                    ? [
                        {
                          label: '当前密钥尾号',
                          value: (
                            <span className="font-mono">{automation.webhook.secret_hint}</span>
                          ),
                        },
                      ]
                    : []),
                ]}
              />
            </section>
          )}

          <section className="flex flex-col gap-2 rounded-xl border border-border bg-card p-3">
            <div className="flex items-center justify-between gap-2">
              <h3 className="text-xs font-semibold text-foreground">
                常驻放行授权 · {grantedTools.length} 项
              </h3>
              {effectiveCanManage && grantedTools.length > 0 && (
                <Button
                  type="button"
                  variant="ghost"
                  size="xs"
                  loading={busyAction === 'revoke:all'}
                  onClick={() => void revokeGrant(null)}
                  className="h-6 text-[var(--nw-error)] hover:text-[var(--nw-error)]"
                >
                  全部撤销
                </Button>
              )}
            </div>
            {grantedTools.length === 0 ? (
              <p className="text-xs text-muted-foreground">暂无常驻放行工具</p>
            ) : (
              <div className="flex flex-col gap-2">
                {grantedTools.map((tool, index) => (
                  <div
                    key={`${tool.tool_id ?? 'tool'}-${tool.remote_name ?? index}`}
                    className="flex items-center justify-between gap-2 rounded-lg bg-muted px-3 py-2"
                  >
                    <div className="flex min-w-0 flex-col gap-0.5">
                      <span className="truncate text-xs font-medium text-foreground">
                        {tool.name}
                      </span>
                      {tool.remote_name && (
                        <span className="truncate text-[11px] text-muted-foreground">
                          {tool.remote_name}
                        </span>
                      )}
                    </div>
                    {effectiveCanManage && tool.tool_id !== null && tool.tool_id !== undefined && (
                      <Button
                        type="button"
                        variant="ghost"
                        size="xs"
                        loading={busyAction === `revoke:${tool.tool_id}`}
                        onClick={() => void revokeGrant(tool.tool_id ?? null)}
                        className="shrink-0 text-[var(--nw-error)] hover:text-[var(--nw-error)]"
                      >
                        撤销授权
                      </Button>
                    )}
                  </div>
                ))}
              </div>
            )}
          </section>

          <section className="flex flex-col gap-2">
            <h3 className="text-xs font-semibold text-foreground">近期运行记录</h3>
            {dispatches.length === 0 ? (
              <EmptyState compact description="暂无运行记录" />
            ) : (
              <div className="flex flex-col gap-2">
                {dispatches.map((d) => {
                  const view = DISPATCH_VIEW[d.dispatch_state];
                  const durationText = formatDispatchDuration(d.triggered_at, d.finished_at);
                  const reasonText = d.reason_code
                    ? DISPATCH_REASON_LABELS[d.reason_code] || d.reason_code
                    : null;
                  const detailLine =
                    d.dispatch_state === 'completed'
                      ? `${durationText ? `${durationText} · ` : ''}${d.result_summary || '已完成'}`
                      : d.error_message || reasonText || d.result_summary || '—';
                  const targetRunId = d.pending_interrupt_run_id || d.run_id;

                  return (
                    <div
                      key={d.id}
                      className="flex items-center justify-between gap-2 rounded-lg border border-border bg-card px-3 py-2.5"
                    >
                      <div className="flex min-w-0 flex-1 flex-col gap-1">
                        <div className="flex items-center gap-2">
                          <span className="text-xs font-semibold text-foreground tabular-nums">
                            {formatTime(d.triggered_at)}
                          </span>
                          <Badge
                            variant="outline"
                            className={cn('px-1.5 text-[10px]', TONE_BADGE_CLASS[view.tone])}
                          >
                            {view.label}
                          </Badge>
                        </div>
                        <span className="truncate text-xs text-muted-foreground">{detailLine}</span>
                      </div>

                      <div className="flex shrink-0 items-center gap-1">
                        {onLocateMessage && d.broadcast_message_seq ? (
                          <Button
                            type="button"
                            variant="ghost"
                            size="xs"
                            onClick={() => onLocateMessage(d.broadcast_message_seq!)}
                            className="gap-0.5 text-[var(--nw-type-accent)]"
                          >
                            定位播报
                            <ChevronRight className="size-3" />
                          </Button>
                        ) : onOpenRun && targetRunId ? (
                          <Button
                            type="button"
                            variant="ghost"
                            size="xs"
                            onClick={() => onOpenRun(targetRunId, automation.name, view.tone)}
                            className="gap-0.5 text-[var(--nw-type-accent)]"
                          >
                            查看详情
                            <ChevronRight className="size-3" />
                          </Button>
                        ) : null}
                      </div>
                    </div>
                  );
                })}
              </div>
            )}
          </section>
        </div>
      </div>

      {editOpen && (
        <SpaceAutomationFormDialog
          spaceId={spaceId}
          space={space}
          agents={agents}
          current={automation}
          open={editOpen}
          onOpenChange={setEditOpen}
        />
      )}

      <WebhookSecretDialog payload={webhookSecret} onClose={() => setWebhookSecret(null)} />
    </div>
  );
}
