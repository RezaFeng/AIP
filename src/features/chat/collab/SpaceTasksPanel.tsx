import {
  ArrowRightLeft,
  ArrowUpRight,
  Bot,
  ChevronDown,
  ChevronRight,
  CircleAlert,
  MapPin,
  Pencil,
  RotateCcw,
  Sparkles,
} from 'lucide-react';
import { useMemo, useState, type FormEvent, type UIEvent } from 'react';
import { toast } from 'sonner';
import { runApi, terminalStates } from '@/api/chat';
import {
  spaceApi,
  type SpaceAgent,
  type SpaceMessage,
  type SpaceRunSummary,
  type SpaceSession,
} from '@/api/spaces';
import { confirmDialog } from '@/components/ConfirmDialog';
import { EmptyState } from '@/components/EmptyState';
import { Badge } from '@/components/ui/badge';
import { Button } from '@/components/ui/button';
import { Collapsible, CollapsibleContent, CollapsibleTrigger } from '@/components/ui/collapsible';
import {
  Dialog,
  DialogContent,
  DialogDescription,
  DialogFooter,
  DialogHeader,
  DialogTitle,
} from '@/components/ui/dialog';
import { Tabs, TabsList, TabsTrigger } from '@/components/ui/tabs';
import { Textarea } from '@/components/ui/textarea';
import { Tooltip, TooltipContent, TooltipTrigger } from '@/components/ui/tooltip';
import { cn } from '@/lib/utils';
import { formatTime } from '@/utils/format';
import { failureLabel } from '../labels';
import {
  isHumanInterrupt,
  subagentStateLabel,
  subagentStateTone,
  TONE_BADGE_CLASS,
  TONE_DOT_CLASS,
  type SubagentTone,
} from '../subagentStatus';
import { useSpaceAgentRuns, useSpaceCache } from './queries';

type TaskFilter = 'all' | 'approval' | 'running' | 'failed' | 'completed';

const RUNS_BATCH_SIZE = 30;

export interface SpaceAgentTaskGroup {
  key: string;
  agentId: number | null;
  agentName: string;
  agent?: SpaceAgent;
  isSpaceAssistant: boolean;
  runs: SpaceRunSummary[];
  focusRun?: SpaceRunSummary;
  latestRun?: SpaceRunSummary;
  approvalCount: number;
  runningCount: number;
  queuedCount: number;
  totalArtifacts: number;
  tone: SubagentTone;
  statusLabel: string;
  hasActive: boolean;
}

interface Props {
  spaceId: string;
  spaceArchived?: boolean;
  currentUserId?: number;
  isAdmin?: boolean;
  agents: SpaceAgent[];
  sessions: SpaceSession[];
  runs: SpaceRunSummary[];
  messagesBySeq: Map<number, SpaceMessage>;
  expandedKeys: Record<string, boolean>;
  onToggleExpand: (key: string, nextOpen: boolean) => void;
  onOpenTask: (runId: string, title: string, tone: SubagentTone) => void;
  onContinueSession: (session: SpaceSession) => void;
  onLocateMessage: (seq: number) => void;
}

/** 剥离后端自动截取触发消息作为话题标题时遗留的前导 `@名称 ` 提及前缀。 */
export function cleanTopicTitle(raw?: string | null, fallback = ''): string {
  const normalized = (raw ?? '').trim().replace(/\s+/g, ' ');
  if (!normalized) return fallback;
  const stripped = normalized.replace(/^(?:@[^\s@]+[\s,，:：]+)+/, '').trim();
  return stripped || fallback;
}

export function deriveRunTitle(
  run: SpaceRunSummary,
  messagesBySeq: Map<number, SpaceMessage>,
): string {
  const triggerMsg =
    run.trigger_message_seq !== null && run.trigger_message_seq !== undefined
      ? messagesBySeq.get(run.trigger_message_seq)
      : undefined;
  const snippet = cleanTopicTitle(triggerMsg?.content);
  if (snippet) {
    return snippet.length > 32 ? `${snippet.slice(0, 32)}…` : snippet;
  }
  return `${run.agent_name} 任务`;
}

function parseTimeMs(iso?: string | null): number {
  if (!iso) return 0;
  const ms = Date.parse(iso);
  return Number.isFinite(ms) ? ms : 0;
}

export function sortSpaceRunsByTimeDesc(runs: SpaceRunSummary[]): SpaceRunSummary[] {
  return [...runs].sort((a, b) => {
    const updatedDiff =
      parseTimeMs(b.updated_at || b.created_at) - parseTimeMs(a.updated_at || a.created_at);
    if (updatedDiff !== 0) return updatedDiff;
    const createdDiff = parseTimeMs(b.created_at) - parseTimeMs(a.created_at);
    if (createdDiff !== 0) return createdDiff;
    return b.run_id.localeCompare(a.run_id);
  });
}

function pendingApprovalTarget(run: SpaceRunSummary): SpaceRunSummary | undefined {
  if (isHumanInterrupt(run.state, run.interrupt_kind)) return run;
  return (run.children ?? []).find((c) => isHumanInterrupt(c.state, c.interrupt_kind));
}

function hasPendingApproval(run: SpaceRunSummary): boolean {
  return Boolean(pendingApprovalTarget(run));
}

function matchesRunFilter(run: SpaceRunSummary, filter: TaskFilter): boolean {
  if (filter === 'all') return true;
  if (filter === 'approval') return hasPendingApproval(run);
  if (filter === 'running') {
    return !terminalStates.has(run.state) && !hasPendingApproval(run);
  }
  if (filter === 'failed') return run.state === 'failed' || run.state === 'timed_out';
  return run.state === 'completed';
}

function buildAgentGroup(
  key: string,
  agentId: number | null,
  agentName: string,
  agent: SpaceAgent | undefined,
  rawRuns: SpaceRunSummary[],
  isSpaceAssistant = false,
): SpaceAgentTaskGroup {
  const sorted = sortSpaceRunsByTimeDesc(rawRuns);
  const approvalRuns = sorted.filter((r) => hasPendingApproval(r));
  const runningRuns = sorted.filter(
    (r) =>
      !hasPendingApproval(r) &&
      (r.state === 'running' ||
        r.state === 'cancel_requested' ||
        (r.state === 'interrupted' && r.interrupt_kind === 'delegation')),
  );
  const queuedRuns = sorted.filter((r) => r.state === 'queued');
  const latestRun = sorted[0];
  const focusRun = approvalRuns[0] ?? runningRuns[0] ?? queuedRuns[0] ?? latestRun;
  const totalArtifacts = sorted.reduce((acc, r) => acc + (r.artifact_count ?? 0), 0);

  let tone: SubagentTone = 'muted';
  let statusLabel = '空闲';
  if (approvalRuns.length > 0) {
    tone = 'warning';
    statusLabel = pendingApprovalTarget(approvalRuns[0])?.can_current_user_approve
      ? '待你审批'
      : '待审批';
  } else if (runningRuns.length > 0) {
    tone = 'running';
    statusLabel = '运行中';
  } else if (queuedRuns.length > 0) {
    tone = 'running';
    statusLabel = '排队中';
  } else if (latestRun) {
    tone = subagentStateTone(latestRun.state, latestRun.interrupt_kind);
    statusLabel = subagentStateLabel(latestRun.state, latestRun.interrupt_kind);
  }

  return {
    key,
    agentId,
    agentName,
    agent,
    isSpaceAssistant,
    runs: sorted,
    focusRun,
    latestRun,
    approvalCount: approvalRuns.length,
    runningCount: runningRuns.length,
    queuedCount: queuedRuns.length,
    totalArtifacts,
    tone,
    statusLabel,
    hasActive: approvalRuns.length > 0 || runningRuns.length > 0 || queuedRuns.length > 0,
  };
}

/** 按内置「群助手」与专职 AI员工聚合任务，展开后按多话题并行对话与轮次展示。 */
export function aggregateSpaceAgentTasks(
  agents: SpaceAgent[],
  runs: SpaceRunSummary[],
): SpaceAgentTaskGroup[] {
  const assistantAgent = agents.find((a) => a.is_space_assistant);
  const assistantRuns: SpaceRunSummary[] = [];
  const runsByAgentId = new Map<number, SpaceRunSummary[]>();

  for (const run of runs) {
    if (run.is_space_assistant || run.agent_id === null || run.agent_id === undefined) {
      assistantRuns.push(run);
    } else {
      const list = runsByAgentId.get(run.agent_id);
      if (list) list.push(run);
      else runsByAgentId.set(run.agent_id, [run]);
    }
  }

  const groups: SpaceAgentTaskGroup[] = [];
  const seenAgentIds = new Set<number>();

  if (assistantAgent || assistantRuns.length > 0) {
    const latestAssistant = sortSpaceRunsByTimeDesc(assistantRuns)[0];
    groups.push(
      buildAgentGroup(
        'space-assistant',
        null,
        assistantAgent?.name ?? latestAssistant?.agent_name ?? '群助手',
        assistantAgent,
        assistantRuns,
        true,
      ),
    );
  }

  for (const agent of agents) {
    if (agent.is_space_assistant || agent.agent_id === null || agent.agent_id === undefined) {
      continue;
    }
    seenAgentIds.add(agent.agent_id);
    groups.push(
      buildAgentGroup(
        `agent:${agent.agent_id}`,
        agent.agent_id,
        agent.name,
        agent,
        runsByAgentId.get(agent.agent_id) ?? [],
        false,
      ),
    );
  }

  for (const [agentId, list] of runsByAgentId) {
    if (seenAgentIds.has(agentId)) continue;
    const latest = sortSpaceRunsByTimeDesc(list)[0];
    groups.push(
      buildAgentGroup(
        `agent:${agentId}`,
        agentId,
        latest?.agent_name ?? `AI员工 #${agentId}`,
        undefined,
        list,
        false,
      ),
    );
  }

  return groups.sort((a, b) => {
    const rankOf = (g: SpaceAgentTaskGroup) => (g.hasActive ? 0 : g.latestRun ? 1 : 2);
    const rankDiff = rankOf(a) - rankOf(b);
    if (rankDiff !== 0) return rankDiff;
    if (a.isSpaceAssistant !== b.isSpaceAssistant) return a.isSpaceAssistant ? -1 : 1;
    const timeA = parseTimeMs(a.latestRun?.updated_at || a.latestRun?.created_at);
    const timeB = parseTimeMs(b.latestRun?.updated_at || b.latestRun?.created_at);
    if (timeA !== timeB) return timeB - timeA;
    return a.agentName.localeCompare(b.agentName, 'zh-CN');
  });
}

/** 协作群右侧「群任务清单」抽屉：标准线型 Tabs 筛选 + 干净白色卡片分组。 */
export function SpaceTasksPanel({
  spaceId,
  spaceArchived = false,
  currentUserId,
  isAdmin = false,
  agents,
  sessions,
  runs,
  messagesBySeq,
  expandedKeys,
  onToggleExpand,
  onOpenTask,
  onContinueSession,
  onLocateMessage,
}: Props) {
  const cache = useSpaceCache();
  const [filter, setFilter] = useState<TaskFilter>('all');
  const [filterCollapsed, setFilterCollapsed] = useState<Record<string, boolean>>({});
  const [editingRun, setEditingRun] = useState<SpaceRunSummary | null>(null);
  const [draftInput, setDraftInput] = useState('');
  const [savingQueued, setSavingQueued] = useState(false);
  const [editedInputs, setEditedInputs] = useState<Record<string, string>>({});

  const groups = useMemo(() => aggregateSpaceAgentTasks(agents, runs), [agents, runs]);

  const counts = useMemo(() => {
    let approval = 0;
    let running = 0;
    let failed = 0;
    let completed = 0;
    for (const run of runs) {
      if (hasPendingApproval(run)) approval += 1;
      else if (!terminalStates.has(run.state)) running += 1;
      else if (run.state === 'failed' || run.state === 'timed_out') failed += 1;
      else if (run.state === 'completed') completed += 1;
    }
    return { all: runs.length, approval, running, failed, completed };
  }, [runs]);

  const visibleGroups = useMemo(() => {
    if (filter === 'all') return groups;
    return groups.filter((group) => group.runs.some((run) => matchesRunFilter(run, filter)));
  }, [filter, groups]);

  const filterItems: Array<{ key: TaskFilter; label: string; dot?: boolean }> = [
    { key: 'all', label: `全部 ${counts.all}` },
    { key: 'approval', label: `待审批 ${counts.approval}`, dot: counts.approval > 0 },
    { key: 'running', label: `运行中 ${counts.running}` },
    { key: 'failed', label: `异常 ${counts.failed}` },
    { key: 'completed', label: `已完成 ${counts.completed}` },
  ];

  const handleSelectFilter = (next: TaskFilter) => {
    setFilter(next);
    setFilterCollapsed({});
  };

  const openEditQueuedDialog = (run: SpaceRunSummary) => {
    const triggerText =
      run.trigger_message_seq !== null && run.trigger_message_seq !== undefined
        ? messagesBySeq.get(run.trigger_message_seq)?.content
        : undefined;
    setEditingRun(run);
    setDraftInput(editedInputs[run.run_id] ?? triggerText ?? '');
  };

  const handleSaveQueuedEdit = async (e: FormEvent) => {
    e.preventDefault();
    if (!editingRun || savingQueued) return;
    const trimmed = draftInput.trim();
    if (!trimmed) {
      toast.error('任务指令正文不能为空');
      return;
    }
    setSavingQueued(true);
    try {
      await runApi.updateQueued(editingRun.run_id, trimmed, editingRun.version);
      setEditedInputs((prev) => ({ ...prev, [editingRun.run_id]: trimmed }));
      await Promise.all([cache.refreshRuns(spaceId), cache.refreshSessions(spaceId)]);
      toast.success('已更新排队任务指令');
      setEditingRun(null);
    } catch (error) {
      toast.error(error instanceof Error ? error.message : '更新排队任务指令失败');
      await cache.refreshRuns(spaceId);
    } finally {
      setSavingQueued(false);
    }
  };

  return (
    <div className="relative flex h-full min-h-0 flex-col overflow-hidden bg-[var(--nw-surface-muted)]">
      <Tabs
        value={filter}
        onValueChange={(value) => handleSelectFilter(value as TaskFilter)}
        className="shrink-0 gap-0 bg-background"
      >
        <TabsList variant="line" className="no-scrollbar gap-4 overflow-x-auto px-4 pt-1">
          {filterItems.map((item) => (
            <TabsTrigger key={item.key} value={item.key} className="text-xs tabular-nums">
              {item.dot && (
                <span
                  aria-hidden="true"
                  className="size-1.5 shrink-0 rounded-full bg-[var(--nw-warning)]"
                />
              )}
              <span>{item.label}</span>
            </TabsTrigger>
          ))}
        </TabsList>
      </Tabs>

      <div className="min-h-0 flex-1 overflow-y-auto p-3">
        {visibleGroups.length === 0 ? (
          <EmptyState
            compact
            title="暂无任务"
            description="在群聊中 @群助手 或专职 AI员工后，将在此展示多话题并行对话与轮次记录"
          />
        ) : (
          <div className="flex flex-col gap-3">
            {visibleGroups.map((group) => {
              const isOpen =
                filter !== 'all' ? !filterCollapsed[group.key] : Boolean(expandedKeys[group.key]);
              const handleOpenChange = (nextOpen: boolean) => {
                if (filter !== 'all') {
                  setFilterCollapsed((prev) => ({ ...prev, [group.key]: !nextOpen }));
                } else {
                  onToggleExpand(group.key, nextOpen);
                }
              };
              const groupSessions = sessions.filter((s) =>
                group.isSpaceAssistant ? s.is_space_assistant : s.agent_id === group.agentId,
              );
              return (
                <AgentTaskGroupCard
                  key={group.key}
                  spaceId={spaceId}
                  spaceArchived={spaceArchived}
                  currentUserId={currentUserId}
                  isAdmin={isAdmin}
                  group={group}
                  sessions={groupSessions}
                  filter={filter}
                  open={isOpen}
                  onOpenChange={handleOpenChange}
                  messagesBySeq={messagesBySeq}
                  onOpenTask={onOpenTask}
                  onContinueSession={onContinueSession}
                  onLocateMessage={onLocateMessage}
                  onEditQueuedRun={openEditQueuedDialog}
                />
              );
            })}
          </div>
        )}
      </div>

      <Dialog
        open={editingRun !== null}
        onOpenChange={(nextOpen) => {
          if (!nextOpen && !savingQueued) setEditingRun(null);
        }}
      >
        <DialogContent className="sm:max-w-md">
          <DialogHeader>
            <DialogTitle>编辑排队任务指令</DialogTitle>
            <DialogDescription>
              该任务当前处于排队待执行状态，保存后将按最新内容发起运行（版本号 v
              {editingRun?.version ?? 0}）。
            </DialogDescription>
          </DialogHeader>
          <form onSubmit={(e) => void handleSaveQueuedEdit(e)} className="flex flex-col gap-4">
            <Textarea
              value={draftInput}
              onChange={(e) => setDraftInput(e.target.value)}
              rows={5}
              placeholder="输入更新后的任务指令正文…"
              disabled={savingQueued}
              className="min-h-28 resize-y"
              autoFocus
            />
            <DialogFooter>
              <Button
                type="button"
                variant="outline"
                onClick={() => setEditingRun(null)}
                disabled={savingQueued}
              >
                取消
              </Button>
              <Button type="submit" loading={savingQueued} disabled={!draftInput.trim()}>
                保存修改
              </Button>
            </DialogFooter>
          </form>
        </DialogContent>
      </Dialog>
    </div>
  );
}

interface TopicBucket {
  key: string;
  sessionId: string | null;
  session?: SpaceSession;
  title: string;
  archived: boolean;
  runs: SpaceRunSummary[];
}

function AgentTaskGroupCard({
  spaceId,
  spaceArchived,
  currentUserId,
  isAdmin,
  group,
  sessions,
  filter,
  open,
  onOpenChange,
  messagesBySeq,
  onOpenTask,
  onContinueSession,
  onLocateMessage,
  onEditQueuedRun,
}: {
  spaceId: string;
  spaceArchived: boolean;
  currentUserId?: number;
  isAdmin: boolean;
  group: SpaceAgentTaskGroup;
  sessions: SpaceSession[];
  filter: TaskFilter;
  open: boolean;
  onOpenChange: (nextOpen: boolean) => void;
  messagesBySeq: Map<number, SpaceMessage>;
  onOpenTask: (runId: string, title: string, tone: SubagentTone) => void;
  onContinueSession: (session: SpaceSession) => void;
  onLocateMessage: (seq: number) => void;
  onEditQueuedRun: (run: SpaceRunSummary) => void;
}) {
  const cache = useSpaceCache();
  const [resetting, setResetting] = useState(false);
  const [pagination, setPagination] = useState<{ filter: TaskFilter; limit: number }>({
    filter,
    limit: RUNS_BATCH_SIZE,
  });
  const visibleLimit = pagination.filter === filter ? pagination.limit : RUNS_BATCH_SIZE;

  const agentRunsQuery = useSpaceAgentRuns(
    spaceId,
    open ? (group.isSpaceAssistant ? 'assistant' : (group.agentId ?? undefined)) : undefined,
  );

  const fullRuns = useMemo(() => {
    const merged = agentRunsQuery.data ?? group.runs;
    return sortSpaceRunsByTimeDesc(merged);
  }, [agentRunsQuery.data, group.runs]);

  const displayedRuns = useMemo(
    () => (filter === 'all' ? fullRuns : fullRuns.filter((run) => matchesRunFilter(run, filter))),
    [filter, fullRuns],
  );
  const visibleRuns = useMemo(
    () => (open ? displayedRuns.slice(0, visibleLimit) : []),
    [displayedRuns, open, visibleLimit],
  );
  const hasMoreRuns = visibleRuns.length < displayedRuns.length;

  const agentName = group.agentName;
  const sortedSessions = useMemo(
    () =>
      [...sessions].sort((a, b) => {
        if (a.archived !== b.archived) return a.archived ? 1 : -1;
        const activeA = a.active_run_count > 0;
        const activeB = b.active_run_count > 0;
        if (activeA !== activeB) return activeA ? -1 : 1;
        return (
          parseTimeMs(b.updated_at || b.created_at) - parseTimeMs(a.updated_at || a.created_at)
        );
      }),
    [sessions],
  );

  const topicBuckets = useMemo<TopicBucket[]>(() => {
    const runsBySessionId = new Map<string, SpaceRunSummary[]>();
    const unlinkedRuns: SpaceRunSummary[] = [];

    for (const run of visibleRuns) {
      if (run.session_id) {
        const list = runsBySessionId.get(run.session_id);
        if (list) list.push(run);
        else runsBySessionId.set(run.session_id, [run]);
      } else {
        unlinkedRuns.push(run);
      }
    }

    const buckets: TopicBucket[] = [];
    const seenSessionIds = new Set<string>();

    for (const session of sortedSessions) {
      seenSessionIds.add(session.id);
      const sessionRuns = runsBySessionId.get(session.id) ?? [];
      if (filter !== 'all' && sessionRuns.length === 0) continue;
      buckets.push({
        key: `session:${session.id}`,
        sessionId: session.id,
        session,
        title: cleanTopicTitle(session.title, `${agentName} 话题`),
        archived: session.archived,
        runs: sessionRuns,
      });
    }

    for (const [sessionId, sessionRuns] of runsBySessionId) {
      if (seenSessionIds.has(sessionId)) continue;
      buckets.push({
        key: `session:${sessionId}`,
        sessionId,
        title: '关联话题',
        archived: false,
        runs: sessionRuns,
      });
    }

    if (unlinkedRuns.length > 0) {
      buckets.push({
        key: 'session:unlinked',
        sessionId: null,
        title: '自动任务与历史记录',
        archived: false,
        runs: unlinkedRuns,
      });
    }

    return buckets;
  }, [agentName, filter, sortedSessions, visibleRuns]);

  const loadMoreRuns = () => {
    setPagination({
      filter,
      limit: Math.min(displayedRuns.length, visibleLimit + RUNS_BATCH_SIZE),
    });
  };

  const handleRunsScroll = (e: UIEvent<HTMLDivElement>) => {
    if (!hasMoreRuns) return;
    const el = e.currentTarget;
    if (el.scrollHeight - el.scrollTop - el.clientHeight < 120) {
      loadMoreRuns();
    }
  };

  const handleOpenChange = (nextOpen: boolean) => {
    if (!nextOpen) {
      setPagination({ filter, limit: RUNS_BATCH_SIZE });
    }
    onOpenChange(nextOpen);
  };

  const focus = group.focusRun;
  const tone = group.tone;
  const isFocusFailed =
    focus !== undefined && (focus.state === 'failed' || focus.state === 'timed_out');
  const focusFailureText = isFocusFailed
    ? focus.failure_message?.trim() || failureLabel(focus.failure_code ?? null)
    : undefined;
  const summaryTitle = focus ? deriveRunTitle(focus, messagesBySeq) : undefined;
  const latestSessionId = group.agent?.latest_session_id ?? null;
  const activeTopicCount = sortedSessions.filter((s) => !s.archived).length;
  const canShowReset = Boolean(
    !spaceArchived && (group.isSpaceAssistant || (group.agent && group.agentId !== null)),
  );

  const handleResetThread = async () => {
    if (resetting || spaceArchived) return;
    const targetAgentId = group.isSpaceAssistant ? 0 : group.agentId;
    if (targetAgentId === null || targetAgentId === undefined) return;
    const confirmed = await confirmDialog({
      title: `为「${group.agentName}」开启新话题？`,
      description: group.isSpaceAssistant
        ? '将归档「群助手」当前所有空闲话题，并开启一条全新群内并行话题（正在运行的话题不受影响）。'
        : '将归档该 AI员工 当前所有空闲话题，并开启一条全新群内并行话题（正在运行的话题不受影响）。',
      confirmText: '开启新话题',
    });
    if (!confirmed) return;
    setResetting(true);
    try {
      await spaceApi.resetAgentThread(spaceId, targetAgentId);
      await Promise.all([
        cache.refreshMembers(spaceId),
        cache.refreshSessions(spaceId),
        cache.refreshMessages(spaceId),
        cache.refreshRuns(spaceId),
        cache.refreshList(),
      ]);
      toast.success(`已为「${group.agentName}」开启新话题`);
    } catch (error) {
      toast.error(error instanceof Error ? error.message : '开启新话题失败');
    } finally {
      setResetting(false);
    }
  };

  return (
    <Collapsible
      open={open}
      onOpenChange={handleOpenChange}
      className={cn(
        'overflow-hidden rounded-xl border bg-card transition-colors',
        tone === 'warning'
          ? 'border-[var(--nw-warning-border)]'
          : tone === 'error'
            ? 'border-[var(--nw-error-border)]'
            : tone === 'running'
              ? 'border-[var(--nw-primary-border)]'
              : 'border-border',
      )}
    >
      <div className="flex flex-col bg-card">
        <div className="flex items-center gap-2 p-3">
          <CollapsibleTrigger
            render={
              <button
                type="button"
                data-space-agent-card={
                  group.isSpaceAssistant ? 'space-assistant' : (group.agentId ?? group.key)
                }
                className="flex min-w-0 flex-1 cursor-pointer items-center justify-between gap-2 text-left outline-none focus-visible:ring-2 focus-visible:ring-ring"
              />
            }
          >
            <div className="flex min-w-0 items-center gap-2">
              <ChevronDown
                className={cn(
                  'size-4 shrink-0 text-muted-foreground transition-transform duration-200',
                  !open && '-rotate-90',
                )}
              />
              <span
                className={cn(
                  'inline-flex size-7 shrink-0 items-center justify-center rounded-lg border',
                  TONE_BADGE_CLASS[tone],
                )}
              >
                {group.isSpaceAssistant ? (
                  <Sparkles className="size-3.5" />
                ) : (
                  <Bot className="size-3.5" />
                )}
              </span>
              <span className="truncate text-sm font-semibold text-foreground">
                {group.agentName}
              </span>
              {group.isSpaceAssistant && (
                <Badge
                  variant="outline"
                  className="shrink-0 rounded-md border-[var(--nw-primary-border)] bg-[var(--nw-primary-subtle)] px-1.5 py-0 text-xs font-medium text-[var(--nw-type-accent)]"
                >
                  内置
                </Badge>
              )}
            </div>

            <div className="flex shrink-0 items-center gap-1">
              <Badge
                variant="outline"
                className={cn('px-2 py-0 text-xs font-medium', TONE_BADGE_CLASS[tone])}
              >
                {group.statusLabel}
              </Badge>
              {activeTopicCount > 0 && (
                <Badge
                  variant="outline"
                  className="rounded-md border-transparent bg-muted px-1.5 py-0 text-xs font-normal text-muted-foreground tabular-nums"
                >
                  {activeTopicCount}话题
                </Badge>
              )}
              {fullRuns.length > 0 && (
                <Badge
                  variant="outline"
                  className="rounded-md border-transparent bg-muted px-1.5 py-0 text-xs font-normal text-muted-foreground tabular-nums"
                >
                  {fullRuns.length}轮
                </Badge>
              )}
            </div>
          </CollapsibleTrigger>

          {open && canShowReset && (
            <Tooltip>
              <TooltipTrigger
                render={
                  <Button
                    type="button"
                    variant="ghost"
                    size="icon-xs"
                    data-space-reset-topic={
                      group.isSpaceAssistant ? 'space-assistant' : group.agentId
                    }
                    disabled={resetting}
                    loading={resetting}
                    aria-label={`为 ${group.agentName} 开启新话题`}
                    onClick={() => void handleResetThread()}
                    className="size-6 shrink-0 text-muted-foreground hover:text-foreground"
                  />
                }
              >
                {!resetting && <RotateCcw className="size-3.5" />}
              </TooltipTrigger>
              <TooltipContent>开启新话题</TooltipContent>
            </Tooltip>
          )}
        </div>

        {!open && (summaryTitle || focusFailureText) && (
          <div className="flex items-center justify-between gap-2 px-3 pb-3 pl-9">
            <div className="flex min-w-0 items-center gap-2">
              <Badge
                variant="outline"
                className="shrink-0 rounded-md bg-[var(--nw-surface-muted)] px-1.5 py-0 text-xs font-normal text-muted-foreground"
              >
                最新
              </Badge>
              <span
                className={cn(
                  'truncate text-xs',
                  focusFailureText ? 'text-[var(--nw-error)]' : 'text-foreground',
                )}
              >
                {focusFailureText || summaryTitle}
              </span>
            </div>
            {focus && (
              <span className="shrink-0 text-xs text-[var(--nw-text-tertiary)] tabular-nums">
                {formatTime(focus.updated_at)}
              </span>
            )}
          </div>
        )}
      </div>

      <CollapsibleContent>
        <div className="border-t border-border bg-card">
          {topicBuckets.length === 0 ? (
            <div className="px-3 py-4 text-center text-xs text-muted-foreground">
              在群聊中 @{group.agentName} 即可发起协作
            </div>
          ) : (
            <div
              data-space-agent-runs-scroll={
                group.isSpaceAssistant ? 'space-assistant' : (group.agentId ?? group.key)
              }
              onScroll={handleRunsScroll}
              className="max-h-96 divide-y divide-border/70 overflow-y-auto overscroll-contain"
            >
              {topicBuckets.map((bucket) => {
                const isLatestSession = Boolean(
                  bucket.session && !bucket.archived && latestSessionId === bucket.session.id,
                );
                const canContinue = Boolean(
                  bucket.session &&
                  !bucket.archived &&
                  !spaceArchived &&
                  (group.isSpaceAssistant || group.agent?.enabled !== false),
                );
                return (
                  <div
                    key={bucket.key}
                    data-space-session={bucket.sessionId ?? 'unlinked'}
                    className="flex flex-col gap-2 p-3"
                  >
                    <div className="flex items-center justify-between gap-2">
                      <div className="flex min-w-0 items-center gap-2">
                        <span className="truncate text-xs font-medium text-foreground">
                          # {bucket.title}
                        </span>
                        {bucket.archived ? (
                          <Badge
                            variant="outline"
                            className="shrink-0 rounded-md bg-muted px-1.5 py-0 text-xs font-normal text-[var(--nw-text-tertiary)]"
                          >
                            已归档
                          </Badge>
                        ) : bucket.session && bucket.session.active_run_count > 0 ? (
                          <Badge
                            variant="outline"
                            className="shrink-0 rounded-md border-[var(--nw-primary-border)] bg-[var(--nw-primary-subtle)] px-1.5 py-0 text-xs font-normal text-[var(--nw-type-accent)] tabular-nums"
                          >
                            进行中 {bucket.session.active_run_count}
                          </Badge>
                        ) : isLatestSession ? (
                          <Badge
                            variant="outline"
                            className="shrink-0 rounded-md bg-[var(--nw-surface-muted)] px-1.5 py-0 text-xs font-normal text-muted-foreground"
                          >
                            当前
                          </Badge>
                        ) : null}
                      </div>

                      {canContinue && bucket.session && (
                        <Button
                          type="button"
                          variant="ghost"
                          size="xs"
                          data-continue-session={bucket.session.id}
                          onClick={() => onContinueSession(bucket.session!)}
                          className="h-6 shrink-0 gap-1 px-2 text-xs font-medium text-[var(--nw-type-accent)] hover:bg-[var(--nw-primary-subtle)]"
                        >
                          <span>续接</span>
                          <ArrowUpRight className="size-3" />
                        </Button>
                      )}
                    </div>

                    {bucket.runs.length === 0 ? (
                      <div className="border-l-2 border-border py-1 pl-3 text-xs text-muted-foreground">
                        暂无执行轮次
                      </div>
                    ) : (
                      <div className="flex flex-col gap-1 border-l-2 border-border pl-3">
                        {bucket.runs.map((run) => {
                          const canEditQueued = Boolean(
                            run.state === 'queued' &&
                            !spaceArchived &&
                            (currentUserId === undefined ||
                              isAdmin ||
                              run.triggered_by_user_id === currentUserId ||
                              group.agent?.delegated_by_user_id === currentUserId),
                          );
                          return (
                            <SpaceRunRow
                              key={run.run_id}
                              run={run}
                              messagesBySeq={messagesBySeq}
                              canEditQueued={canEditQueued}
                              onOpenTask={onOpenTask}
                              onLocateMessage={onLocateMessage}
                              onEditQueuedRun={onEditQueuedRun}
                            />
                          );
                        })}
                      </div>
                    )}
                  </div>
                );
              })}

              {hasMoreRuns && (
                <div className="flex items-center justify-center py-2">
                  <Button
                    type="button"
                    variant="ghost"
                    size="xs"
                    onClick={loadMoreRuns}
                    className="h-7 text-xs text-muted-foreground tabular-nums hover:text-foreground"
                  >
                    加载更多（已显示 {visibleRuns.length} / {displayedRuns.length}）
                  </Button>
                </div>
              )}
            </div>
          )}
        </div>
      </CollapsibleContent>
    </Collapsible>
  );
}

function SpaceRunRow({
  run,
  messagesBySeq,
  canEditQueued,
  onOpenTask,
  onLocateMessage,
  onEditQueuedRun,
}: {
  run: SpaceRunSummary;
  messagesBySeq: Map<number, SpaceMessage>;
  canEditQueued: boolean;
  onOpenTask: (runId: string, title: string, tone: SubagentTone) => void;
  onLocateMessage: (seq: number) => void;
  onEditQueuedRun: (run: SpaceRunSummary) => void;
}) {
  const runTone = subagentStateTone(run.state, run.interrupt_kind);
  const needsApproval = isHumanInterrupt(run.state, run.interrupt_kind);
  const isFailed = run.state === 'failed' || run.state === 'timed_out';
  const failureText = isFailed
    ? run.failure_message?.trim() || failureLabel(run.failure_code ?? null)
    : undefined;
  const title = deriveRunTitle(run, messagesBySeq);
  const statusText = needsApproval
    ? run.can_current_user_approve
      ? '待你审批'
      : '待审批'
    : subagentStateLabel(run.state, run.interrupt_kind);
  const initiator = run.triggered_by_name || '自动任务';
  const artifactCount = run.artifact_count ?? 0;
  const handoffFromName =
    run.handoff_from_agent_name?.trim() || (run.handoff_from_run_id ? '前置 AI员工' : '');
  const handoffReason = run.handoff_reason?.trim() || undefined;
  const children = run.children ?? [];

  const handoffBadge = handoffFromName ? (
    <Badge
      variant="outline"
      data-handoff-badge="true"
      className="shrink-0 gap-1 rounded-md border-[var(--nw-primary-border)] bg-[var(--nw-primary-subtle)] px-1.5 py-0 text-xs font-medium text-[var(--nw-type-accent)]"
    >
      <ArrowRightLeft aria-hidden="true" className="size-3 shrink-0" />
      <span>由 {handoffFromName} 转交</span>
    </Badge>
  ) : null;

  return (
    <div
      data-space-run-row={run.run_id}
      className={cn(
        'flex flex-col gap-2 rounded-lg p-2 transition-colors',
        needsApproval
          ? 'border border-[var(--nw-warning-border)] bg-[var(--nw-warning-bg)]/50'
          : 'hover:bg-muted/50',
      )}
    >
      <button
        type="button"
        onClick={() => onOpenTask(run.run_id, title, runTone)}
        className="flex w-full cursor-pointer items-center justify-between gap-2 text-left outline-none focus-visible:ring-2 focus-visible:ring-ring"
      >
        <div className="flex min-w-0 items-center gap-2">
          <span
            aria-hidden="true"
            className={cn('size-1.5 shrink-0 rounded-full', TONE_DOT_CLASS[runTone])}
          />
          <span className="min-w-0 truncate text-xs font-medium text-foreground">{title}</span>
        </div>
        <Badge
          variant="outline"
          className={cn('shrink-0 px-2 py-0 text-xs font-medium', TONE_BADGE_CLASS[runTone])}
        >
          {statusText}
        </Badge>
      </button>

      <div className="flex items-center justify-between gap-2 pl-3">
        <div className="flex min-w-0 flex-wrap items-center gap-2 text-xs">
          <span className="truncate font-medium text-muted-foreground">{initiator}</span>
          <span className="shrink-0 text-[var(--nw-text-tertiary)] tabular-nums">
            {formatTime(run.updated_at)}
          </span>
          {handoffBadge &&
            (handoffReason ? (
              <Tooltip>
                <TooltipTrigger render={<span className="inline-flex shrink-0" />}>
                  {handoffBadge}
                </TooltipTrigger>
                <TooltipContent>{handoffReason}</TooltipContent>
              </Tooltip>
            ) : (
              handoffBadge
            ))}
          {artifactCount > 0 && (
            <Badge
              variant="outline"
              className="shrink-0 rounded-md border-transparent bg-[var(--nw-primary-subtle)] px-1.5 py-0 text-xs font-medium text-[var(--nw-type-accent)] tabular-nums"
            >
              {artifactCount}份交付物
            </Badge>
          )}
        </div>

        <div className="flex shrink-0 items-center gap-1">
          {canEditQueued && (
            <Button
              type="button"
              variant="outline"
              size="xs"
              data-edit-queued-run={run.run_id}
              onClick={() => onEditQueuedRun(run)}
              className="h-6 gap-1 rounded-md px-2 text-xs shadow-none"
            >
              <Pencil aria-hidden="true" className="size-3" />
              编辑指令
            </Button>
          )}
          {run.trigger_message_seq !== null && run.trigger_message_seq !== undefined && (
            <Button
              type="button"
              variant="ghost"
              size="xs"
              data-locate-seq={run.trigger_message_seq}
              onClick={() => onLocateMessage(run.trigger_message_seq!)}
              className="h-6 gap-1 px-1.5 text-xs text-muted-foreground hover:text-foreground"
            >
              <MapPin aria-hidden="true" className="size-3" />
              定位
            </Button>
          )}
          <Button
            type="button"
            variant="ghost"
            size="icon-xs"
            aria-label={`查看 ${title} 详情`}
            onClick={() => onOpenTask(run.run_id, title, runTone)}
            className="size-6 text-muted-foreground hover:text-foreground"
          >
            <ChevronRight aria-hidden="true" className="size-3.5" />
          </Button>
        </div>
      </div>

      {needsApproval && (
        <button
          type="button"
          onClick={() => onOpenTask(run.run_id, title, runTone)}
          className="flex w-full cursor-pointer items-center justify-between gap-2 rounded-md bg-[var(--nw-warning-bg)] px-2 py-1 text-left text-xs text-[var(--nw-warning-strong)] transition-colors hover:opacity-90"
        >
          <span className="truncate">需确认工具调用</span>
          <span className="shrink-0 font-semibold">去审批 →</span>
        </button>
      )}

      {children.length > 0 && (
        <div className="flex flex-col gap-1.5 border-l-2 border-[var(--nw-primary-border)]/50 pl-2.5">
          {children.map((child) => {
            const childNeedsApproval = isHumanInterrupt(child.state, child.interrupt_kind);
            const childTone = subagentStateTone(child.state, child.interrupt_kind);
            const childStatusLabel = subagentStateLabel(child.state, child.interrupt_kind);
            const childTasks = child.task_list?.items ?? [];
            const childCompletedCount = childTasks.filter(
              (item) => item.status === 'completed',
            ).length;
            return (
              <button
                key={child.run_id}
                type="button"
                data-space-child-run={child.run_id}
                aria-label={
                  childNeedsApproval
                    ? `去审批 ${child.agent_name}`
                    : `查看 ${child.agent_name} 执行详情`
                }
                onClick={() => onOpenTask(child.run_id, child.agent_name, childTone)}
                className={cn(
                  'flex w-full cursor-pointer items-center justify-between gap-2 rounded-md border px-2 py-1.5 text-left text-xs transition-colors outline-none focus-visible:ring-2 focus-visible:ring-ring',
                  childNeedsApproval
                    ? 'border-[var(--nw-warning-border)] bg-[var(--nw-warning-bg)]/60 hover:bg-[var(--nw-warning-bg)]'
                    : 'border-border/70 bg-background/80 hover:bg-muted/60',
                )}
              >
                <div className="flex min-w-0 flex-wrap items-center gap-1.5">
                  <span
                    aria-hidden="true"
                    className={cn('size-1.5 shrink-0 rounded-full', TONE_DOT_CLASS[childTone])}
                  />
                  <span className="truncate font-medium text-foreground">{child.agent_name}</span>
                  <Badge
                    variant="outline"
                    className={cn(
                      'shrink-0 px-1.5 py-0 text-xs font-medium',
                      TONE_BADGE_CLASS[childTone],
                    )}
                  >
                    {childStatusLabel}
                  </Badge>
                  {childTasks.length > 0 && (
                    <span className="shrink-0 text-xs text-muted-foreground tabular-nums">
                      已完成 {childCompletedCount}/{childTasks.length}
                    </span>
                  )}
                </div>
                {childNeedsApproval ? (
                  <span className="shrink-0 font-semibold text-[var(--nw-warning-strong)]">
                    去审批 →
                  </span>
                ) : (
                  <ChevronRight
                    aria-hidden="true"
                    className="size-3.5 shrink-0 text-muted-foreground"
                  />
                )}
              </button>
            );
          })}
        </div>
      )}

      {failureText && (
        <div className="flex items-start gap-2 rounded-md bg-[var(--nw-error-bg)] px-2 py-1 text-xs leading-relaxed text-[var(--nw-error)]">
          <CircleAlert aria-hidden="true" className="mt-0.5 size-3.5 shrink-0" />
          <span className="line-clamp-2">{failureText}</span>
        </div>
      )}
    </div>
  );
}
