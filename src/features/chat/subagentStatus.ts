import {
  terminalStates,
  type InterruptKind,
  type RunState,
  type SubagentThreadSummary,
  type TriggerSource,
  type WorkspaceMode,
} from '@/api/chat';
import type { SubagentReply } from './reply';

export type SubagentTone = 'warning' | 'running' | 'error' | 'success' | 'muted';

const TONE_PRIORITY: Record<SubagentTone, number> = {
  warning: 0,
  running: 1,
  error: 2,
  success: 3,
  muted: 4,
};

const STATE_LABELS: Record<RunState, string> = {
  queued: '排队中',
  running: '运行中',
  interrupted: '待确认',
  cancel_requested: '正在停止',
  completed: '已完成',
  failed: '运行失败',
  cancelled: '已停止',
  timed_out: '已超时',
};

export function isHumanInterrupt(
  state?: RunState | null,
  interruptKind?: InterruptKind | null,
): boolean {
  return (
    state === 'interrupted' &&
    (interruptKind === 'tool_approval' ||
      interruptKind === 'tool_reconciliation' ||
      interruptKind === 'user_question' ||
      interruptKind === 'stagnation_alert')
  );
}

export function isSystemWaitInterrupt(
  state?: RunState | null,
  interruptKind?: InterruptKind | null,
): boolean {
  return (
    state === 'interrupted' &&
    (interruptKind === 'delegation' ||
      interruptKind === 'timer' ||
      interruptKind === 'external_event')
  );
}

export function subagentStateLabel(
  state?: RunState | null,
  interruptKind?: InterruptKind | null,
): string {
  if (!state) return '未知';
  if (state === 'interrupted') {
    if (interruptKind === 'delegation') return '运行中';
    if (interruptKind === 'timer') return '定时休眠中';
    if (interruptKind === 'external_event') return '等待外部事件';
    if (interruptKind === 'tool_reconciliation') return '待核对副作用';
    if (interruptKind === 'stagnation_alert') return '执行停滞待确认';
  }
  return STATE_LABELS[state] ?? state;
}

export function subagentStateTone(
  state?: RunState | null,
  interruptKind?: InterruptKind | null,
): SubagentTone {
  if (!state) return 'muted';
  if (isHumanInterrupt(state, interruptKind)) return 'warning';
  if (
    state === 'running' ||
    state === 'queued' ||
    state === 'cancel_requested' ||
    isSystemWaitInterrupt(state, interruptKind)
  ) {
    return 'running';
  }
  if (state === 'failed' || state === 'timed_out') return 'error';
  if (state === 'completed') return 'success';
  return 'muted';
}

export function workspaceModeLabel(mode?: WorkspaceMode | null): string {
  if (mode === 'readonly') return '只读';
  if (mode === 'isolated') return '独立工作区';
  return '共享工作区';
}

export function triggerSourceLabel(source?: TriggerSource | null): string {
  if (source === 'delegation') return '主控委派';
  if (source === 'user_direct') return '我 · 补充上下文';
  if (source === 'reactive_wakeup') return '进展自动唤醒';
  if (source === 'handoff') return 'AI员工转交';
  if (source === 'ambient') return '群聊自动响应';
  return '我';
}

export interface SubagentThreadView extends SubagentThreadSummary {
  /** 实时执行中的调用次数（由主控多路复用流补充）。 */
  liveCallCount?: number;
}

/** 融合持久化的协作成员列表与主控运行中的实时多路复用状态，并按关注优先级排序。 */
export function mergeLiveSubagents(
  serverThreads: SubagentThreadSummary[],
  liveSubagents: SubagentReply[],
): SubagentThreadView[] {
  const byThreadId = new Map<string, SubagentThreadView>();
  for (const item of serverThreads) {
    byThreadId.set(item.thread_id, { ...item });
  }

  for (const live of liveSubagents) {
    const matched =
      (live.threadId ? byThreadId.get(live.threadId) : undefined) ??
      [...byThreadId.values()].find((item) => item.latest_run_id === live.id);

    if (matched) {
      byThreadId.set(matched.thread_id, {
        ...matched,
        display_name: live.name || matched.display_name,
        workspace_mode: live.workspaceMode || matched.workspace_mode,
        execution_mode: live.executionMode ?? matched.execution_mode,
        latest_run_id: live.id,
        latest_state: live.state,
        latest_failure_code: live.failureCode ?? matched.latest_failure_code,
        interrupt_kind: live.interruptKind ?? null,
        latest_answer: live.answer || matched.latest_answer,
        liveCallCount: live.calls.length || matched.liveCallCount,
      });
    } else if (live.threadId) {
      const nowIso = new Date().toISOString();
      byThreadId.set(live.threadId, {
        thread_id: live.threadId,
        session_id: '',
        agent_id: live.agentId,
        agent_name: live.agentName || live.name,
        display_name: live.name,
        workspace_mode: live.workspaceMode,
        execution_mode: live.executionMode ?? 'sync',
        latest_run_id: live.id,
        latest_state: live.state,
        latest_failure_code: live.failureCode,
        interrupt_kind: live.interruptKind ?? null,
        pending_interrupt_id: null,
        turn_count: 1,
        user_turn_count: 0,
        latest_trigger_source: 'delegation',
        pending_main_sync_count: 0,
        latest_deliverables: [],
        latest_answer: live.answer,
        created_at: nowIso,
        updated_at: nowIso,
        finished_at: null,
        liveCallCount: live.calls.length,
      });
    }
  }

  return [...byThreadId.values()].sort((a, b) => {
    const pa = TONE_PRIORITY[subagentStateTone(a.latest_state, a.interrupt_kind)];
    const pb = TONE_PRIORITY[subagentStateTone(b.latest_state, b.interrupt_kind)];
    if (pa !== pb) return pa - pb;
    return b.updated_at.localeCompare(a.updated_at);
  });
}

export interface SubagentAggregate {
  count: number;
  tone: SubagentTone;
  label: string;
  waitingCount: number;
  runningCount: number;
  failedCount: number;
  completedCount: number;
  pendingSyncCount: number;
  backgroundRunningCount: number;
}

export function aggregateSubagentStatus(threads: SubagentThreadView[]): SubagentAggregate {
  let waitingCount = 0;
  let runningCount = 0;
  let failedCount = 0;
  let completedCount = 0;
  let pendingSyncCount = 0;
  let backgroundRunningCount = 0;
  let topTone: SubagentTone = 'muted';

  for (const item of threads) {
    const tone = subagentStateTone(item.latest_state, item.interrupt_kind);
    if (TONE_PRIORITY[tone] < TONE_PRIORITY[topTone]) topTone = tone;
    if (tone === 'warning') waitingCount += 1;
    else if (tone === 'running') runningCount += 1;
    else if (tone === 'error') failedCount += 1;
    else if (tone === 'success') completedCount += 1;

    if (!terminalStates.has(item.latest_state) && item.execution_mode === 'background') {
      backgroundRunningCount += 1;
    }
    if (terminalStates.has(item.latest_state) && (item.pending_main_sync_count ?? 0) > 0) {
      pendingSyncCount += 1;
    }
  }

  const label =
    waitingCount > 0
      ? `${waitingCount} 项待确认`
      : runningCount > 0
        ? `${runningCount} 位运行中`
        : failedCount > 0
          ? `${failedCount} 项异常`
          : pendingSyncCount > 0
            ? `${pendingSyncCount} 项新进展`
            : completedCount > 0
              ? '全部已完成'
              : '已停止';

  return {
    count: threads.length,
    tone: topTone,
    label,
    waitingCount,
    runningCount,
    failedCount,
    completedCount,
    pendingSyncCount,
    backgroundRunningCount,
  };
}

/** 统一的状态点与胶囊语义样式映射（完全基于 global.css 语义变量）。 */
export const TONE_DOT_CLASS: Record<SubagentTone, string> = {
  warning: 'bg-[var(--nw-warning)]',
  running: 'bg-primary',
  error: 'bg-[var(--nw-error)]',
  success: 'bg-[var(--nw-success)]',
  muted: 'bg-muted-foreground/60',
};

export const TONE_HALO_CLASS: Record<SubagentTone, string> = {
  warning: 'bg-[var(--nw-warning)]/20',
  running: 'bg-primary/15',
  error: 'bg-[var(--nw-error)]/15',
  success: 'bg-[var(--nw-success)]/15',
  muted: 'bg-muted-foreground/15',
};

export const TONE_BADGE_CLASS: Record<SubagentTone, string> = {
  warning: 'border-[var(--nw-warning-border)] bg-[var(--nw-warning-bg)] text-[var(--nw-warning)]',
  running:
    'border-[var(--nw-primary-border)] bg-[var(--nw-primary-subtle)] text-[var(--nw-type-accent)]',
  error: 'border-[var(--nw-error-border)] bg-[var(--nw-error-bg)] text-[var(--nw-error)]',
  success: 'border-[var(--nw-success-border)] bg-[var(--nw-success-bg)] text-[var(--nw-success)]',
  muted: 'border-border bg-muted text-muted-foreground',
};
