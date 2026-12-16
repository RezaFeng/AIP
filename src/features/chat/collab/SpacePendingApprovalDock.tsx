import { spring, useShouldReduceMotion, useTempoTransition } from '@animate-ui/react/utils/motion';
import { useQuery, useQueryClient } from '@tanstack/react-query';
import { ArrowUpRight, Bot, ChevronLeft, ChevronRight, Sparkles } from 'lucide-react';
import { AnimatePresence, motion } from 'motion/react';
import { useMemo, useState } from 'react';
import { runApi } from '@/api/chat';
import type { SpaceRunSummary } from '@/api/spaces';
import { Badge } from '@/components/ui/badge';
import { Button } from '@/components/ui/button';
import { ApprovalCard } from '../ApprovalCard';
import { approvalFromInterrupt } from '../reply';
import { isHumanInterrupt, type SubagentTone } from '../subagentStatus';
import { resolveInterrupt, type ApprovalDecision } from '../submit';
import { useSpaceCache } from './queries';
import { ensureSpaceRunObserved, useSpaceLiveRuns } from './spaceLiveRuns';

interface Props {
  spaceId: string;
  runs: SpaceRunSummary[];
  onOpenTask: (runId: string, title: string, tone: SubagentTone) => void;
}

/**
 * 协作群主窗口底部停靠审批坞：将当前群所有待人工审批/提问的运行直接下沉停靠至输入框上方，
 * 支持无需打开右侧任务栏即可一键处置，并支持多条并发待审批快速切换。
 */
export function SpacePendingApprovalDock({ spaceId, runs, onOpenTask }: Props) {
  const queryClient = useQueryClient();
  const cache = useSpaceCache();
  const reduce = useShouldReduceMotion();
  const popTransition = useTempoTransition(spring.pop);
  const [selectedRunId, setSelectedRunId] = useState<string | null>(null);

  const pendingRuns = useMemo(() => {
    const map = new Map<string, SpaceRunSummary>();
    const visit = (item: SpaceRunSummary) => {
      if (isHumanInterrupt(item.state, item.interrupt_kind) && !map.has(item.run_id)) {
        map.set(item.run_id, item);
      }
      for (const child of item.children ?? []) {
        visit(child);
      }
    };
    for (const run of runs) visit(run);

    return [...map.values()].sort((a, b) => {
      const aMine = a.can_current_user_approve ? 1 : 0;
      const bMine = b.can_current_user_approve ? 1 : 0;
      if (aMine !== bMine) return bMine - aMine;
      const diff = Date.parse(a.created_at) - Date.parse(b.created_at);
      return Number.isFinite(diff) && diff !== 0 ? diff : a.run_id.localeCompare(b.run_id);
    });
  }, [runs]);

  const activeIndex = useMemo(() => {
    if (pendingRuns.length === 0) return -1;
    if (selectedRunId) {
      const idx = pendingRuns.findIndex((r) => r.run_id === selectedRunId);
      if (idx !== -1) return idx;
    }
    return 0;
  }, [pendingRuns, selectedRunId]);

  const activeRun = activeIndex >= 0 ? pendingRuns[activeIndex] : undefined;
  const activeRunId = activeRun?.run_id;

  const liveApproval = useSpaceLiveRuns((s) =>
    activeRunId ? s.entries[activeRunId]?.reply.approval : undefined,
  );

  const interruptsQuery = useQuery({
    queryKey: ['space-run-interrupts', activeRunId ?? ''],
    queryFn: ({ signal }) => runApi.interrupts(activeRunId!, 'pending', signal),
    enabled: Boolean(activeRunId),
  });

  const pendingInterrupt = useMemo(
    () =>
      (interruptsQuery.data ?? []).find(
        (i) => i.state === 'pending' && isHumanInterrupt('interrupted', i.kind),
      ),
    [interruptsQuery.data],
  );

  const approval = useMemo(
    () => (pendingInterrupt ? approvalFromInterrupt(pendingInterrupt) : liveApproval),
    [liveApproval, pendingInterrupt],
  );

  const canApprove =
    pendingInterrupt?.can_current_user_approve ?? activeRun?.can_current_user_approve ?? false;
  const approverLabel = canApprove ? '待你审批' : '仅指定审批人可确认';

  const handleDecide = async (decision: ApprovalDecision) => {
    if (!activeRun || !approval) return;
    await resolveInterrupt(activeRun.run_id, approval.id, decision);
    const createdMs = Date.parse(activeRun.created_at);
    ensureSpaceRunObserved(spaceId, activeRun.run_id, {
      allowTerminalReplay: true,
      priority: true,
      initialStartedAt: Number.isFinite(createdMs) ? createdMs : undefined,
    });
    await Promise.all([
      queryClient.invalidateQueries({ queryKey: ['space-run-v2', activeRun.run_id] }),
      queryClient.invalidateQueries({ queryKey: ['space-run-interrupts', activeRun.run_id] }),
      cache.refreshRuns(spaceId),
      cache.refreshMessages(spaceId),
      cache.refreshAutomations(spaceId),
      cache.refreshList(),
    ]);
  };

  const stepIndex = (delta: number) => {
    if (pendingRuns.length <= 1 || activeIndex < 0) return;
    const nextIdx = (activeIndex + delta + pendingRuns.length) % pendingRuns.length;
    setSelectedRunId(pendingRuns[nextIdx]?.run_id ?? null);
  };

  return (
    <AnimatePresence initial={false}>
      {activeRun && approval && (
        <motion.div
          key={`${activeRun.run_id}-${approval.id}`}
          data-space-approval-dock={activeRun.run_id}
          initial={reduce ? { opacity: 0 } : { opacity: 0, y: 10, scale: 0.985 }}
          animate={reduce ? { opacity: 1 } : { opacity: 1, y: 0, scale: 1 }}
          exit={reduce ? { opacity: 0 } : { opacity: 0, y: 8, scale: 0.985 }}
          transition={popTransition}
          className="relative z-10 mb-2 flex origin-bottom flex-col gap-1.5"
        >
          <div className="flex items-center justify-between gap-2 px-1 text-xs">
            <div className="flex min-w-0 items-center gap-1.5 text-muted-foreground">
              <span className="inline-flex size-5 shrink-0 items-center justify-center rounded-md bg-[var(--nw-primary-subtle)] text-primary">
                {activeRun.is_space_assistant ? (
                  <Sparkles className="size-3" />
                ) : (
                  <Bot className="size-3" />
                )}
              </span>
              <span className="truncate font-medium text-foreground">{activeRun.agent_name}</span>
              <button
                type="button"
                onClick={() => onOpenTask(activeRun.run_id, activeRun.agent_name, 'warning')}
                className="inline-flex shrink-0 cursor-pointer items-center gap-0.5 text-xs font-medium text-primary hover:underline"
              >
                查看任务
                <ArrowUpRight className="size-3" />
              </button>
            </div>

            {pendingRuns.length > 1 && (
              <div className="flex shrink-0 items-center gap-1 text-muted-foreground tabular-nums">
                <Button
                  type="button"
                  variant="ghost"
                  size="icon-xs"
                  aria-label="上一条待审批"
                  onClick={() => stepIndex(-1)}
                  className="size-5"
                >
                  <ChevronLeft className="size-3.5" />
                </Button>
                <span>
                  {activeIndex + 1} / {pendingRuns.length}
                </span>
                <Button
                  type="button"
                  variant="ghost"
                  size="icon-xs"
                  aria-label="下一条待审批"
                  onClick={() => stepIndex(1)}
                  className="size-5"
                >
                  <ChevronRight className="size-3.5" />
                </Button>
              </div>
            )}
          </div>

          <ApprovalCard
            approval={approval}
            onDecide={handleDecide}
            headerBadge={
              <Badge
                variant="outline"
                className="border-[var(--nw-warning-border)] bg-[var(--nw-warning-bg)] text-[var(--nw-warning-strong)]"
              >
                {approverLabel}
              </Badge>
            }
            identityNote={activeRun.execution_identity}
            readOnlyMessage={canApprove ? undefined : approverLabel}
          />
        </motion.div>
      )}
    </AnimatePresence>
  );
}
