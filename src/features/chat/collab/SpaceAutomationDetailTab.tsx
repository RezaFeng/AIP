import { ArrowLeft, ChevronRight, Pause, Play } from 'lucide-react';
import { useState } from 'react';
import { toast } from 'sonner';
import { spaceApi, type SpaceAutomation, type SpaceAutomationDispatchState } from '@/api/spaces';
import { EmptyState } from '@/components/EmptyState';
import { InfoPanel } from '@/components/InfoPanel';
import { Badge } from '@/components/ui/badge';
import { Button } from '@/components/ui/button';
import {
  DISPATCH_REASON_LABELS,
  formatDuration as formatDispatchDuration,
} from '@/features/automations/schedule';
import { cn } from '@/lib/utils';
import { formatTime } from '@/utils/format';
import { TONE_BADGE_CLASS, TONE_DOT_CLASS, type SubagentTone } from '../subagentStatus';
import { useSpaceAutomationDispatches, useSpaceCache } from './queries';
import { automationStatusView } from './SpaceAutomationsPanel';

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
  automation?: SpaceAutomation;
  fallbackTitle: string;
  canManage: boolean;
  onBack: () => void;
  onLocateMessage: (seq: number) => void;
  onOpenRun: (runId: string, title: string, tone: SubagentTone) => void;
}

/** 协作群自动任务独立详情标签页：调度与全状态播报配置、常驻放行授权撤销与近期运行记录。 */
export function SpaceAutomationDetailTab({
  spaceId,
  automation,
  fallbackTitle,
  canManage,
  onBack,
  onLocateMessage,
  onOpenRun,
}: Props) {
  const cache = useSpaceCache();
  const { data: dispatches = [] } = useSpaceAutomationDispatches(spaceId, automation?.id);
  const [busyAction, setBusyAction] = useState<string | null>(null);

  if (!automation) {
    return (
      <div className="flex h-full items-center justify-center p-4">
        <EmptyState compact title={fallbackTitle} description="未找到该自动任务配置" />
      </div>
    );
  }

  const status = automationStatusView(automation);
  const isPaused = automation.state === 'paused';
  const grantedTools = automation.standing_grants?.tools ?? [];

  const runAction = async (action: 'trigger' | 'pause' | 'resume') => {
    setBusyAction(action);
    try {
      if (action === 'trigger') {
        await spaceApi.triggerAutomation(spaceId, automation.id);
      } else if (action === 'pause') {
        await spaceApi.pauseAutomation(spaceId, automation);
      } else {
        await spaceApi.resumeAutomation(spaceId, automation);
      }
      await Promise.all([
        cache.refreshAutomations(spaceId),
        cache.refreshAutomationDispatches(spaceId, automation.id),
      ]);
      toast.success(
        action === 'trigger'
          ? '已触发立即运行'
          : action === 'pause'
            ? '已暂停自动任务'
            : '已恢复启用自动任务',
      );
    } catch (error) {
      toast.error(error instanceof Error ? error.message : '操作失败');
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
      await cache.refreshAutomations(spaceId);
      toast.success('已撤销常驻放行授权');
    } catch (error) {
      toast.error(error instanceof Error ? error.message : '撤销授权失败');
    } finally {
      setBusyAction(null);
    }
  };

  return (
    <div className="relative flex h-full min-h-0 flex-col overflow-hidden bg-background">
      <div className="flex shrink-0 items-center justify-between gap-2 border-b border-border px-3 py-2.5">
        <div className="flex min-w-0 items-center gap-2">
          <Button
            type="button"
            variant="ghost"
            size="icon-xs"
            onClick={onBack}
            aria-label="返回自动任务列表"
          >
            <ArrowLeft className="size-4" />
          </Button>
          <span className="truncate text-sm font-semibold text-foreground">{automation.name}</span>
          <Badge
            variant="outline"
            className={cn('shrink-0 gap-1.5 font-medium', TONE_BADGE_CLASS[status.tone])}
          >
            <span className={cn('size-1.5 rounded-full', TONE_DOT_CLASS[status.tone])} />
            {status.label}
          </Badge>
        </div>

        {canManage && (
          <div className="flex shrink-0 items-center gap-1.5">
            <Button
              type="button"
              size="xs"
              loading={busyAction === 'trigger'}
              onClick={() => void runAction('trigger')}
            >
              <Play className="size-3" />
              立即运行
            </Button>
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
          </div>
        )}
      </div>

      <div className="min-h-0 flex-1 overflow-y-auto p-3">
        <div className="flex flex-col gap-4">
          <section className="flex flex-col gap-2">
            <h3 className="text-xs font-semibold text-foreground">调度与群播报配置</h3>
            <InfoPanel
              className="text-xs"
              items={[
                {
                  label: '触发规则',
                  value: `${automation.schedule_summary}${
                    automation.next_run_at ? ` · 下次：${formatTime(automation.next_run_at)}` : ''
                  }`,
                },
                {
                  label: '执行 AI员工',
                  value: `${automation.agent_name || 'AI员工'} · 独立隔离工作区`,
                },
                { label: '群内播报', value: '全状态播报至本群 · 交付物归入群文件' },
                { label: '审批与防重叠', value: APPROVAL_POLICY_TEXT[automation.approval_policy] },
              ]}
            />
          </section>

          <section className="flex flex-col gap-2 rounded-xl border border-border bg-card p-3">
            <div className="flex items-center justify-between gap-2">
              <h3 className="text-xs font-semibold text-foreground">
                常驻放行授权 · {grantedTools.length} 项
              </h3>
              {canManage && grantedTools.length > 0 && (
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
                    {canManage && tool.tool_id !== null && tool.tool_id !== undefined && (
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
                        {d.broadcast_message_seq ? (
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
                        ) : targetRunId ? (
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
    </div>
  );
}
