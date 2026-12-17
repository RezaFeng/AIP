import {
  ArrowRightLeft,
  ChevronDown,
  ChevronRight,
  CircleAlert,
  MapPin,
  MessageSquare,
  Pencil,
  RotateCcw,
} from 'lucide-react';
import { useMemo, useState, type FormEvent, type UIEvent } from 'react';
import { toast } from 'sonner';
import { runApi, terminalStates, type BlackboardSnapshot, type FileRef } from '@/api/chat';
import {
  spaceApi,
  type SpaceAgent,
  type SpaceMessage,
  type SpaceRunSummary,
  type SpaceSession,
} from '@/api/spaces';
import { confirmDialog } from '@/components/ConfirmDialog';
import { EmptyState } from '@/components/EmptyState';
import { MemberAvatar } from '@/components/EntityAvatar';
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
import { formatDuration, formatListTime } from '@/utils/format';
import { failureLabel } from '../labels';
import { blackboardIndicatorDotClass, BlackboardPanelView } from '../BlackboardPanel';
import {
  isHumanInterrupt,
  isSystemWaitInterrupt,
  subagentStateLabel,
  subagentStateTone,
  TONE_BADGE_CLASS,
  TONE_DOT_CLASS,
  type SubagentTone,
} from '../subagentStatus';
import { useSpaceAgentRuns, useSpaceCache } from './queries';

type TaskFilter = 'all' | 'approval' | 'running' | 'failed' | 'completed';
type TaskPanelTab = TaskFilter | 'blackboard';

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
  blackboard?: BlackboardSnapshot | null;
  messagesBySeq: Map<number, SpaceMessage>;
  expandedKeys: Record<string, boolean>;
  onToggleExpand: (key: string, nextOpen: boolean) => void;
  onOpenTask: (runId: string, title: string, tone: SubagentTone) => void;
  onOpenFile?: (file: FileRef) => void;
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
        isSystemWaitInterrupt(r.state, r.interrupt_kind)),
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
  blackboard,
  messagesBySeq,
  expandedKeys,
  onToggleExpand,
  onOpenTask,
  onOpenFile,
  onContinueSession,
  onLocateMessage,
}: Props) {
  const cache = useSpaceCache();
  const [activeTab, setActiveTab] = useState<TaskPanelTab>('all');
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

  const blackboardDotClass = useMemo(() => blackboardIndicatorDotClass(blackboard), [blackboard]);

  const tabItems: Array<{ key: TaskPanelTab; label: string; dotClass?: string }> = [
    { key: 'all', label: `全部 ${counts.all}` },
    {
      key: 'approval',
      label: `待审批 ${counts.approval}`,
      dotClass: counts.approval > 0 ? 'bg-[var(--nw-warning)]' : undefined,
    },
    { key: 'running', label: `运行中 ${counts.running}` },
    { key: 'completed', label: `已完成 ${counts.completed}` },
    ...(counts.failed > 0 || activeTab === 'failed'
      ? [
          {
            key: 'failed' as const,
            label: `异常 ${counts.failed}`,
            dotClass: counts.failed > 0 ? 'bg-[var(--nw-error)]' : undefined,
          },
        ]
      : []),
    {
      key: 'blackboard',
      label: '协作黑板',
      dotClass: blackboardDotClass,
    },
  ];

  const handleSelectTab = (next: TaskPanelTab) => {
    setActiveTab(next);
    if (next !== 'blackboard') {
      setFilter(next);
      setFilterCollapsed({});
    }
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
        value={activeTab}
        onValueChange={(value) => handleSelectTab(value as TaskPanelTab)}
        className="shrink-0 gap-0 border-b border-border bg-background"
      >
        <TabsList variant="line" className="no-scrollbar h-9 gap-4 overflow-x-auto px-4">
          {tabItems.map((item) => (
            <TabsTrigger key={item.key} value={item.key} className="text-xs tabular-nums">
              {item.dotClass && (
                <span
                  aria-hidden="true"
                  className={cn('size-1.5 shrink-0 rounded-full', item.dotClass)}
                />
              )}
              <span>{item.label}</span>
            </TabsTrigger>
          ))}
        </TabsList>
      </Tabs>

      <div className="min-h-0 flex-1 overflow-y-auto p-3">
        {activeTab === 'blackboard' ? (
          <BlackboardPanelView
            blackboard={blackboard}
            fallbackScopeKind="space"
            onOpenTask={onOpenTask}
            onOpenFile={onOpenFile}
            onOpenSession={(sid) => {
              const matched = sessions.find((s) => s.id === sid);
              if (matched) onContinueSession(matched);
            }}
          />
        ) : visibleGroups.length === 0 ? (
          <EmptyState
            compact
            title="暂无任务"
            description="在群聊中 @群助手 或专职 AI员工后，将在此展示多话题并行对话与轮次记录"
          />
        ) : (
          <div className="flex flex-col gap-2.5">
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
  const [expandedTopics, setExpandedTopics] = useState<Record<string, boolean>>({});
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

  const showStatusDot = tone !== 'muted';

  return (
    <Collapsible
      open={open}
      onOpenChange={handleOpenChange}
      className={cn(
        'overflow-hidden rounded-xl border bg-card transition-colors',
        open ? 'border-[var(--nw-border-strong)]' : 'border-border',
      )}
    >
      <div className="flex flex-col bg-card">
        <div className="flex items-center gap-1.5 px-3 py-2.5">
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
              <MemberAvatar
                name={group.agentName}
                kind={group.isSpaceAssistant ? 'assistant' : 'agent'}
                size="sm"
                showAgentCornerBadge
                warningDot={group.approvalCount > 0}
              />
              <span className="truncate text-ui font-semibold text-foreground">
                {group.agentName}
              </span>
              {group.isSpaceAssistant && (
                <span className="shrink-0 rounded-md bg-muted px-1.5 py-0.5 text-[10px] leading-none font-medium text-muted-foreground">
                  内置
                </span>
              )}
              <span
                className={cn(
                  'inline-flex h-5 shrink-0 items-center gap-1 rounded-full border px-2 text-[10px] font-semibold',
                  TONE_BADGE_CLASS[tone],
                )}
              >
                {showStatusDot && (
                  <span
                    aria-hidden="true"
                    className={cn('size-1.5 shrink-0 rounded-full', TONE_DOT_CLASS[tone])}
                  />
                )}
                {group.statusLabel}
              </span>
            </div>

            <div className="flex shrink-0 items-center gap-1.5">
              <span className="text-[11px] text-[var(--nw-text-tertiary)] tabular-nums">
                {fullRuns.length} 轮
              </span>
              <ChevronDown
                className={cn(
                  'size-3.5 shrink-0 text-[var(--nw-text-tertiary)] transition-transform duration-200',
                  !open && '-rotate-90',
                )}
              />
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
          <p
            className={cn(
              'truncate px-3 pb-2.5 text-[11px] leading-4',
              focusFailureText ? 'text-[var(--nw-error)]' : 'text-muted-foreground',
            )}
          >
            {focusFailureText || summaryTitle}
          </p>
        )}
      </div>

      <CollapsibleContent>
        <div className="bg-card px-3 pb-3">
          {topicBuckets.length === 0 ? (
            <div className="border-t border-[var(--nw-border-subtle)] py-4 text-center text-xs text-muted-foreground">
              在群聊中 @{group.agentName} 即可发起协作
            </div>
          ) : (
            <div
              data-space-agent-runs-scroll={
                group.isSpaceAssistant ? 'space-assistant' : (group.agentId ?? group.key)
              }
              onScroll={handleRunsScroll}
              className="flex max-h-[420px] flex-col gap-2.5 overflow-y-auto overscroll-contain"
            >
              {topicBuckets.map((bucket, bucketIndex) => {
                const isLatestSession = Boolean(
                  bucket.session && !bucket.archived && latestSessionId === bucket.session.id,
                );
                const isActiveTopic =
                  bucketIndex === 0 ||
                  isLatestSession ||
                  Boolean(bucket.session && bucket.session.active_run_count > 0);
                const canContinue = Boolean(
                  bucket.session &&
                  !bucket.archived &&
                  !spaceArchived &&
                  (group.isSpaceAssistant || group.agent?.enabled !== false),
                );
                const isTopicOpen = Boolean(expandedTopics[bucket.key]);
                const topicDotTone: SubagentTone | undefined = bucket.runs.some((r) =>
                  hasPendingApproval(r),
                )
                  ? 'warning'
                  : bucket.runs.some((r) => !terminalStates.has(r.state))
                    ? 'running'
                    : bucket.runs.some((r) => r.state === 'failed' || r.state === 'timed_out')
                      ? 'error'
                      : undefined;
                return (
                  <Collapsible
                    key={bucket.key}
                    open={isTopicOpen}
                    onOpenChange={(next) =>
                      setExpandedTopics((prev) => ({ ...prev, [bucket.key]: next }))
                    }
                    data-space-session={bucket.sessionId ?? 'unlinked'}
                    className={cn(
                      'flex flex-col',
                      bucketIndex > 0 && 'border-t border-[var(--nw-border-subtle)] pt-2',
                    )}
                  >
                    <div className="flex items-center justify-between gap-2">
                      <CollapsibleTrigger
                        render={
                          <button
                            type="button"
                            data-space-topic-trigger={bucket.sessionId ?? 'unlinked'}
                            className="flex min-w-0 flex-1 cursor-pointer items-center justify-between gap-2 rounded-md py-1 text-left transition-colors outline-none hover:text-foreground focus-visible:ring-2 focus-visible:ring-ring"
                          />
                        }
                      >
                        <div className="flex min-w-0 items-center gap-1.5">
                          <ChevronRight
                            aria-hidden="true"
                            className={cn(
                              'size-3 shrink-0 text-[var(--nw-text-tertiary)] transition-transform duration-200',
                              isTopicOpen && 'rotate-90',
                            )}
                          />
                          <MessageSquare
                            aria-hidden="true"
                            className={cn(
                              'size-3 shrink-0',
                              isActiveTopic ? 'text-primary' : 'text-[var(--nw-text-tertiary)]',
                            )}
                          />
                          <span
                            className={cn(
                              'truncate text-xs font-medium',
                              isActiveTopic ? 'text-foreground' : 'text-muted-foreground',
                            )}
                            title={bucket.title}
                          >
                            {bucket.title}
                          </span>
                          {bucket.archived && (
                            <span className="shrink-0 rounded-md bg-muted px-1.5 py-0.5 text-[10px] leading-none text-[var(--nw-text-tertiary)]">
                              已归档
                            </span>
                          )}
                        </div>
                        <span className="inline-flex shrink-0 items-center gap-1 text-[10px] text-[var(--nw-text-tertiary)] tabular-nums">
                          {topicDotTone && (
                            <span
                              aria-hidden="true"
                              className={cn('size-1.5 rounded-full', TONE_DOT_CLASS[topicDotTone])}
                            />
                          )}
                          <span>{bucket.runs.length} 轮</span>
                        </span>
                      </CollapsibleTrigger>

                      {canContinue && bucket.session && (
                        <button
                          type="button"
                          data-continue-session={bucket.session.id}
                          onClick={() => onContinueSession(bucket.session!)}
                          className="shrink-0 cursor-pointer text-[11px] font-medium text-primary hover:underline"
                        >
                          续接话题
                        </button>
                      )}
                    </div>

                    <CollapsibleContent className="pt-1.5">
                      {bucket.runs.length === 0 ? (
                        <div className="rounded-lg border border-[var(--nw-border-subtle)] bg-[var(--nw-surface-muted)] px-2.5 py-2 text-[11px] text-muted-foreground">
                          暂无执行轮次
                        </div>
                      ) : (
                        <div className="flex flex-col gap-1.5">
                          {bucket.runs.map((run, runIndex) => {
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
                                roundNumber={bucket.runs.length - runIndex}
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
                    </CollapsibleContent>
                  </Collapsible>
                );
              })}

              {hasMoreRuns && (
                <div className="flex items-center justify-center pt-1">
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

const RUN_STATUS_TEXT_CLASS: Record<SubagentTone, string> = {
  warning: 'text-[var(--nw-warning-strong)]',
  running: 'text-[var(--nw-type-accent)]',
  success: 'text-[var(--nw-success)]',
  error: 'text-[var(--nw-error)]',
  muted: 'text-muted-foreground',
};

function SpaceRunRow({
  run,
  roundNumber,
  messagesBySeq,
  canEditQueued,
  onOpenTask,
  onLocateMessage,
  onEditQueuedRun,
}: {
  run: SpaceRunSummary;
  roundNumber: number;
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
  const artifactCount = run.artifact_count ?? 0;
  const handoffFromName =
    run.handoff_from_agent_name?.trim() || (run.handoff_from_run_id ? '前置 AI员工' : '');
  const handoffReason = run.handoff_reason?.trim() || undefined;
  const children = run.children ?? [];

  const handoffBadge = handoffFromName ? (
    <Badge
      variant="outline"
      data-handoff-badge="true"
      className="h-4 shrink-0 gap-1 rounded-md border-[var(--nw-primary-border)] bg-[var(--nw-primary-subtle)] px-1.5 text-[10px] font-medium text-[var(--nw-type-accent)]"
    >
      <ArrowRightLeft aria-hidden="true" className="size-2.5 shrink-0" />
      <span>由 {handoffFromName} 转交</span>
    </Badge>
  ) : null;

  return (
    <div
      data-space-run-row={run.run_id}
      className={cn(
        'flex flex-col gap-1.5 rounded-lg border px-2.5 py-2 transition-colors',
        needsApproval
          ? 'border-[var(--nw-warning-border)] bg-[var(--nw-warning-bg)] hover:bg-[var(--nw-warning-bg)]/85'
          : isFailed
            ? 'border-[var(--nw-error-border)] bg-[var(--nw-error-bg)]/50'
            : 'border-[var(--nw-border-subtle)] bg-[var(--nw-surface-muted)] hover:border-[var(--nw-primary-border)] hover:bg-[var(--nw-primary-subtle)]/35',
      )}
    >
      <div
        role="button"
        tabIndex={0}
        onClick={() => onOpenTask(run.run_id, title, runTone)}
        onKeyDown={(e) => {
          if (e.target !== e.currentTarget) return;
          if (e.key === 'Enter' || e.key === ' ') {
            e.preventDefault();
            onOpenTask(run.run_id, title, runTone);
          }
        }}
        className="flex w-full cursor-pointer flex-col gap-1 text-left outline-none focus-visible:ring-2 focus-visible:ring-ring"
      >
        <div className="flex items-center justify-between gap-2">
          <div className="flex min-w-0 flex-wrap items-center gap-1.5">
            <span className="shrink-0 text-[11px] font-semibold text-foreground tabular-nums">
              第 {roundNumber} 轮
            </span>
            <span
              aria-hidden="true"
              className={cn('size-1.5 shrink-0 rounded-full', TONE_DOT_CLASS[runTone])}
            />
            <span
              className={cn('shrink-0 text-[11px] font-medium', RUN_STATUS_TEXT_CLASS[runTone])}
            >
              {statusText}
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
          </div>
          <span className="shrink-0 text-[10px] text-[var(--nw-text-tertiary)] tabular-nums">
            {run.elapsed_ms != null ? `用时 ${formatDuration(run.elapsed_ms)} · ` : ''}
            {formatListTime(run.updated_at)}
          </span>
        </div>

        <div className="flex items-center justify-between gap-2">
          <span className="min-w-0 flex-1 truncate text-[11px] text-muted-foreground" title={title}>
            {title}
            {artifactCount > 0 ? ` · ${artifactCount} 交付物` : ''}
          </span>

          <div
            className="flex shrink-0 items-center gap-1.5"
            onClick={(e) => e.stopPropagation()}
            onKeyDown={(e) => e.stopPropagation()}
          >
            {canEditQueued && (
              <Button
                type="button"
                variant="outline"
                size="xs"
                data-edit-queued-run={run.run_id}
                onClick={() => onEditQueuedRun(run)}
                className="h-5 gap-1 rounded-md px-1.5 text-[10px] shadow-none"
              >
                <Pencil aria-hidden="true" className="size-2.5" />
                编辑
              </Button>
            )}
            {run.trigger_message_seq !== null && run.trigger_message_seq !== undefined && (
              <Tooltip>
                <TooltipTrigger
                  render={
                    <button
                      type="button"
                      data-locate-seq={run.trigger_message_seq}
                      aria-label="定位到群聊消息"
                      onClick={() => onLocateMessage(run.trigger_message_seq!)}
                      className="inline-flex size-5 cursor-pointer items-center justify-center rounded-sm text-[var(--nw-text-tertiary)] transition-colors hover:bg-background/80 hover:text-foreground"
                    />
                  }
                >
                  <MapPin aria-hidden="true" className="size-3" />
                </TooltipTrigger>
                <TooltipContent>定位到群聊消息</TooltipContent>
              </Tooltip>
            )}
            <button
              type="button"
              onClick={() => onOpenTask(run.run_id, title, runTone)}
              className={cn(
                'inline-flex shrink-0 cursor-pointer items-center gap-0.5 text-[11px] font-semibold hover:underline',
                needsApproval ? 'text-[var(--nw-warning-strong)]' : 'text-primary',
              )}
            >
              <span>{needsApproval && run.can_current_user_approve ? '进入审批' : '查看'}</span>
              <ChevronRight aria-hidden="true" className="size-3" />
            </button>
          </div>
        </div>
      </div>

      {children.length > 0 && (
        <div className="flex flex-col gap-1 border-t border-[var(--nw-border-subtle)] pt-1.5">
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
                  childNeedsApproval && child.can_current_user_approve
                    ? `去审批 ${child.agent_name}`
                    : `查看 ${child.agent_name} 执行详情`
                }
                onClick={() => onOpenTask(child.run_id, child.agent_name, childTone)}
                className={cn(
                  'flex w-full cursor-pointer items-center justify-between gap-2 rounded-md border px-2 py-1 text-left text-[11px] transition-colors outline-none focus-visible:ring-2 focus-visible:ring-ring',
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
                  <span className={cn('shrink-0 font-medium', RUN_STATUS_TEXT_CLASS[childTone])}>
                    {childStatusLabel}
                  </span>
                  {childTasks.length > 0 && (
                    <span className="shrink-0 text-muted-foreground tabular-nums">
                      {childCompletedCount}/{childTasks.length}
                    </span>
                  )}
                </div>
                <span
                  className={cn(
                    'inline-flex shrink-0 items-center gap-0.5 font-semibold',
                    childNeedsApproval ? 'text-[var(--nw-warning-strong)]' : 'text-primary',
                  )}
                >
                  {childNeedsApproval && child.can_current_user_approve ? '进入审批' : '查看'}
                  <ChevronRight aria-hidden="true" className="size-3" />
                </span>
              </button>
            );
          })}
        </div>
      )}

      {failureText && (
        <div className="flex items-start gap-1.5 rounded-md bg-[var(--nw-error-bg)] px-2 py-1 text-[11px] leading-relaxed text-[var(--nw-error)]">
          <CircleAlert aria-hidden="true" className="mt-0.5 size-3 shrink-0" />
          <span className="line-clamp-2">{failureText}</span>
        </div>
      )}
    </div>
  );
}
