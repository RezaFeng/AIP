import { ArrowLeft, Bot, Clock, RotateCcw } from 'lucide-react';
import { useMemo, useState } from 'react';
import { toast } from 'sonner';
import { terminalStates } from '@/api/chat';
import { spaceApi, type SpaceAgent, type SpaceMessage, type SpaceRunSummary } from '@/api/spaces';
import { confirmDialog } from '@/components/ConfirmDialog';
import { EmptyState } from '@/components/EmptyState';
import { Badge } from '@/components/ui/badge';
import { Button } from '@/components/ui/button';
import { Tooltip, TooltipContent, TooltipTrigger } from '@/components/ui/tooltip';
import { cn } from '@/lib/utils';
import { formatTime } from '@/utils/format';
import {
  isHumanInterrupt,
  subagentStateLabel,
  subagentStateTone,
  TONE_BADGE_CLASS,
  TONE_DOT_CLASS,
  type SubagentTone,
} from '../subagentStatus';
import { useSpaceAgentRuns, useSpaceCache } from './queries';
import { deriveRunTitle, sortSpaceRunsByTimeDesc } from './SpaceTasksPanel';
import { SpaceTaskTab } from './SpaceTaskTab';

interface Props {
  spaceId: string;
  agentId: number;
  fallbackName: string;
  focusRunId?: string;
  spaceArchived?: boolean;
  spaceAgent?: SpaceAgent;
  fallbackRuns: SpaceRunSummary[];
  messagesBySeq: Map<number, SpaceMessage>;
  agentMessagesByRunId: Map<string, SpaceMessage>;
  onBack: () => void;
  onOpenFiles: () => void;
}

/** 协作群单 AI员工多轮连续任务标签页：聚合展示该员工在群内的排队/活跃/历史轮次，并支持开启新话题重置主线程。 */
export function SpaceAgentTaskTab({
  spaceId,
  agentId,
  fallbackName,
  focusRunId,
  spaceArchived = false,
  spaceAgent,
  fallbackRuns,
  messagesBySeq,
  agentMessagesByRunId,
  onBack,
  onOpenFiles,
}: Props) {
  const cache = useSpaceCache();
  const agentRunsQuery = useSpaceAgentRuns(spaceId, agentId);
  const [resetting, setResetting] = useState(false);
  // 记录用户手动点选的轮次及其关联的外部 focusRunId，避免在 useEffect 中同步 setState
  const [manualSelection, setManualSelection] = useState<{
    runId: string;
    baseFocus?: string;
  } | null>(null);

  const runs = useMemo(() => {
    const source = agentRunsQuery.data ?? fallbackRuns;
    return sortSpaceRunsByTimeDesc(source);
  }, [agentRunsQuery.data, fallbackRuns]);

  const approvalRun = useMemo(
    () => runs.find((r) => isHumanInterrupt(r.state, r.interrupt_kind)),
    [runs],
  );
  const runningRun = useMemo(
    () =>
      runs.find(
        (r) =>
          r.state === 'running' ||
          r.state === 'cancel_requested' ||
          (r.state === 'interrupted' && r.interrupt_kind === 'delegation'),
      ),
    [runs],
  );
  const queuedRuns = useMemo(() => runs.filter((r) => r.state === 'queued'), [runs]);
  const hasActiveOrQueued = useMemo(() => runs.some((r) => !terminalStates.has(r.state)), [runs]);

  const defaultRunId =
    (focusRunId && runs.some((r) => r.run_id === focusRunId) ? focusRunId : undefined) ??
    approvalRun?.run_id ??
    runningRun?.run_id ??
    queuedRuns[0]?.run_id ??
    runs[0]?.run_id;

  const manualRunId =
    manualSelection &&
    manualSelection.baseFocus === focusRunId &&
    runs.some((r) => r.run_id === manualSelection.runId)
      ? manualSelection.runId
      : undefined;

  const selectedRunId = manualRunId ?? defaultRunId;
  const selectedRun = runs.find((r) => r.run_id === selectedRunId);
  const agentName = spaceAgent?.name ?? runs[0]?.agent_name ?? fallbackName;

  let headerTone: SubagentTone = 'muted';
  let headerLabel = '空闲';
  if (approvalRun) {
    headerTone = 'warning';
    headerLabel = approvalRun.can_current_user_approve ? '待你审批' : '待审批';
  } else if (runningRun) {
    headerTone = 'running';
    headerLabel = '运行中';
  } else if (queuedRuns.length > 0) {
    headerTone = 'running';
    headerLabel = '排队中';
  } else if (runs[0]) {
    headerTone = subagentStateTone(runs[0].state, runs[0].interrupt_kind);
    headerLabel = subagentStateLabel(runs[0].state, runs[0].interrupt_kind);
  }

  const handleResetThread = async () => {
    if (resetting || hasActiveOrQueued || !spaceAgent || spaceArchived) return;
    const confirmed = await confirmDialog({
      title: `为「${agentName}」开启新话题？`,
      description: '将重置该 AI员工在本群的常驻上下文与工作台环境，后续 @ 将在新话题中执行。',
      confirmText: '开启新话题',
    });
    if (!confirmed) return;
    setResetting(true);
    try {
      await spaceApi.resetAgentThread(spaceId, agentId);
      await Promise.all([
        cache.refreshMembers(spaceId),
        cache.refreshMessages(spaceId),
        cache.refreshRuns(spaceId),
        cache.refreshList(),
      ]);
      toast.success(`已为「${agentName}」开启新话题`);
    } catch (error) {
      toast.error(error instanceof Error ? error.message : '开启新话题失败');
    } finally {
      setResetting(false);
    }
  };

  const triggerMsg =
    selectedRun?.trigger_message_seq !== null && selectedRun?.trigger_message_seq !== undefined
      ? messagesBySeq.get(selectedRun.trigger_message_seq)
      : undefined;
  const primaryThreadId = spaceAgent?.primary_thread_id ?? null;

  return (
    <div className="relative flex h-full min-h-0 flex-col overflow-hidden bg-background">
      <div className="flex shrink-0 items-center justify-between gap-2 border-b border-border px-3 py-2.5">
        <div className="flex min-w-0 items-center gap-1.5">
          <Button
            type="button"
            variant="ghost"
            size="icon-xs"
            onClick={onBack}
            aria-label="返回任务列表"
          >
            <ArrowLeft className="size-4" />
          </Button>
          <span
            className={cn(
              'inline-flex size-6 shrink-0 items-center justify-center rounded-md border',
              TONE_BADGE_CLASS[headerTone],
            )}
          >
            <Bot className="size-3.5" />
          </span>
          <span className="truncate text-sm font-semibold text-foreground">{agentName}</span>
          {queuedRuns.length > 0 && (
            <Badge
              variant="outline"
              className="shrink-0 border-[var(--nw-primary-border)] bg-[var(--nw-primary-subtle)] font-medium text-[var(--nw-type-accent)] tabular-nums"
            >
              排队 {queuedRuns.length}
            </Badge>
          )}
          <Badge
            variant="outline"
            className={cn('shrink-0 gap-1.5 font-medium', TONE_BADGE_CLASS[headerTone])}
          >
            <span className={cn('size-1.5 rounded-full', TONE_DOT_CLASS[headerTone])} />
            {headerLabel}
          </Badge>
        </div>

        {spaceAgent && !spaceArchived && (
          <Tooltip>
            <TooltipTrigger
              render={
                <span className="inline-flex shrink-0">
                  <Button
                    type="button"
                    variant="outline"
                    size="xs"
                    disabled={hasActiveOrQueued || resetting}
                    loading={resetting}
                    onClick={() => void handleResetThread()}
                    className="gap-1"
                  >
                    {!resetting && <RotateCcw className="size-3" />}
                    开启新话题
                  </Button>
                </span>
              }
            />
            <TooltipContent>
              {hasActiveOrQueued
                ? '当前有运行中或排队任务，请等待完成或停止后再开启新话题'
                : '重置该 AI员工在本群的常驻上下文与工作台环境'}
            </TooltipContent>
          </Tooltip>
        )}
      </div>

      {queuedRuns.length > 0 && (
        <div className="flex shrink-0 items-center gap-2 border-b border-[var(--nw-primary-border)] bg-[var(--nw-primary-subtle)]/60 px-3 py-1.5 text-xs text-[var(--nw-type-accent)]">
          <Clock className="size-3.5 shrink-0" />
          <span className="truncate">
            当前有 {queuedRuns.length} 项任务在主线程排队中，将按顺序自动执行
          </span>
        </div>
      )}

      {runs.length > 0 && (
        <div
          role="tablist"
          aria-label="执行轮次"
          className="flex shrink-0 items-center gap-1.5 overflow-x-auto border-b border-border bg-[var(--nw-surface-muted)]/60 px-3 py-2"
        >
          {runs.map((item, idx) => {
            const active = item.run_id === selectedRunId;
            const tone = subagentStateTone(item.state, item.interrupt_kind);
            const title = deriveRunTitle(item, messagesBySeq);
            const isCurrentTopic = Boolean(primaryThreadId && item.thread_id === primaryThreadId);
            const roundNo = runs.length - idx;
            return (
              <button
                key={item.run_id}
                type="button"
                role="tab"
                aria-selected={active}
                data-agent-run-pill={item.run_id}
                onClick={() => setManualSelection({ runId: item.run_id, baseFocus: focusRunId })}
                className={cn(
                  'flex max-w-56 shrink-0 cursor-pointer items-center gap-1.5 rounded-lg border px-2.5 py-1 text-left text-xs transition-colors',
                  active
                    ? 'border-[var(--nw-primary-border)] bg-[var(--nw-primary-subtle)] font-medium text-[var(--nw-type-accent)]'
                    : 'border-border bg-background text-muted-foreground hover:text-foreground',
                )}
              >
                <span className={cn('size-1.5 shrink-0 rounded-full', TONE_DOT_CLASS[tone])} />
                <span className="shrink-0 tabular-nums">#{roundNo}</span>
                <span className="min-w-0 truncate">{title}</span>
                {!isCurrentTopic && primaryThreadId && (
                  <span className="shrink-0 text-[10px] text-[var(--nw-text-tertiary)]">
                    旧话题
                  </span>
                )}
                <span className="shrink-0 text-[11px] opacity-75 tabular-nums">
                  {formatTime(item.updated_at)}
                </span>
              </button>
            );
          })}
        </div>
      )}

      {selectedRun ? (
        <div className="min-h-0 flex-1 overflow-hidden">
          <SpaceTaskTab
            key={selectedRun.run_id}
            embedded
            spaceId={spaceId}
            runId={selectedRun.run_id}
            fallbackTitle={deriveRunTitle(selectedRun, messagesBySeq)}
            runSummary={selectedRun}
            triggerMessage={triggerMsg}
            replyMessage={agentMessagesByRunId.get(selectedRun.run_id)}
            onBack={onBack}
            onOpenFiles={onOpenFiles}
          />
        </div>
      ) : (
        <div className="flex flex-1 items-center justify-center p-6">
          <EmptyState
            compact
            title="暂无执行记录"
            description={`在群聊中 @${agentName} 后将在此展示连续轮次与执行过程`}
          />
        </div>
      )}
    </div>
  );
}
