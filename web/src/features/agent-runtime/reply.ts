import { EventType, type AGUIEvent } from '@ag-ui/core';
import type {
  ApprovalScope,
  ArtifactAnnotationOut,
  ArtifactVisibility,
  CallKind,
  CallStatus,
  ExecutionMode,
  FileRef,
  InterruptKind,
  MentionedAgent,
  RunFrame,
  RunInterrupt,
  RunState,
  RunSummary,
  SessionMessage,
  SubagentRunSummary,
  SubagentThreadTurn,
  TaskListSnapshot,
  TriggerSource,
  WorkspaceMode,
} from '@/api/chat';
import { HUMAN_INTERRUPT_KINDS, SYSTEM_WAIT_INTERRUPT_KINDS } from './subagentStatus';
import { parseToolActivity, TOOL_ACTIVITY_TYPE, type ToolActivity } from './toolActivity';

/** 标准 AG-UI 1.0 TOOL_CALL_* 投影出的能力调用状态。 */
export interface CallActivity {
  toolCallId: string;
  name: string;
  kind: CallKind;
  status: CallStatus;
  startedAt: number;
  finishedAt?: number;
  failureReason?: string;
  activity?: ToolActivity;
}

/** 处理过程的一步，按实际发生顺序排列：公开思考、中间说明与能力调用。 */
export type Step =
  | { kind: 'reasoning'; id: string; text: string; startedAt?: number; finishedAt?: number }
  | { kind: 'text'; id: string; text: string }
  | { kind: 'call'; id: string; call: CallActivity };

/** 待审批的一次调用：call_id 用于逐项决定；预览为脱敏后的目标与数量。 */
export interface ApprovalAction {
  name: string;
  call_id?: string | null;
  preview?: Record<string, unknown> | null;
  resource_name?: string | null;
}

export interface AskUserOption {
  label: string;
  description?: string | null;
}

export interface AskUserQuestion {
  question: string;
  options: AskUserOption[];
  allow_multiple?: boolean;
  allow_custom?: boolean;
  custom_placeholder?: string | null;
}

/** 等待人工处置的中断（工具审批或用户提问）。 */
export interface Approval {
  id: string;
  kind: 'tool_approval' | 'user_question';
  actions: ApprovalAction[];
  allowedScopes: ApprovalScope[];
  question?: AskUserQuestion;
}

/** 委派子代理执行摘要（来自历史消息或实时多路复用流）。 */
export interface SubagentReply {
  id: string;
  threadId: string;
  agentId: number | null;
  agentName: string;
  name: string;
  workspaceMode: WorkspaceMode;
  executionMode?: ExecutionMode;
  state: RunState;
  failureCode: string | null;
  failureMessage?: string | null;
  interruptKind?: InterruptKind | null;
  answer: string;
  reasoning: string;
  calls: CallActivity[];
  /** 实时多路复用流按 AG-UI 协议帧还原的完整步骤时间线（思考、过程说明、工具调用与最终正文）。 */
  steps?: Step[];
  /** 当前作为回答正文展示的文本步骤 ID；工具调用开始后清空，避免中间说明混入正文。 */
  answerId?: string | null;
  artifacts: FileRef[];
  taskList?: TaskListSnapshot;
  startedAt?: number;
  elapsedAnchor?: ElapsedAnchor;
  elapsedMs?: number;
  cursor?: number;
}

/** 基于浏览器单调时钟（performance.now）的相对耗时锚点，避免客户端墙钟偏差与频繁对时。 */
export interface ElapsedAnchor {
  baseElapsedMs: number;
  anchorMonoMs: number;
}

export function createElapsedAnchor(
  baseElapsedMs: number,
  anchorMonoMs = performance.now(),
): ElapsedAnchor {
  return { baseElapsedMs: Math.max(0, baseElapsedMs), anchorMonoMs };
}

export function readElapsedMs(
  anchor: ElapsedAnchor | undefined,
  nowMonoMs = performance.now(),
): number | undefined {
  if (!anchor) return undefined;
  return Math.max(
    0,
    Math.round(anchor.baseElapsedMs + Math.max(0, nowMonoMs - anchor.anchorMonoMs)),
  );
}

export function anchorFromRunSummary(run: RunSummary): ElapsedAnchor | undefined {
  if (run.elapsed_ms != null) return createElapsedAnchor(run.elapsed_ms);
  const originMs = parseIsoMs(run.started_at) ?? parseIsoMs(run.created_at);
  const serverNowMs = parseIsoMs(run.server_now);
  if (originMs !== undefined && serverNowMs !== undefined) {
    return createElapsedAnchor(Math.max(0, serverNowMs - originMs));
  }
  return undefined;
}

export function deriveStepAnchor(
  runAnchor: ElapsedAnchor | undefined,
  runStartedAt: number | undefined,
  stepStartedAt: number | undefined,
): ElapsedAnchor | undefined {
  if (!runAnchor || runStartedAt === undefined || stepStartedAt === undefined) return undefined;
  const delta = Math.max(0, stepStartedAt - runStartedAt);
  if (runAnchor.baseElapsedMs >= delta) {
    return {
      baseElapsedMs: runAnchor.baseElapsedMs - delta,
      anchorMonoMs: runAnchor.anchorMonoMs,
    };
  }
  return {
    baseElapsedMs: 0,
    anchorMonoMs: runAnchor.anchorMonoMs + (delta - runAnchor.baseElapsedMs),
  };
}

/** 一轮对话中 AI 回复的展示数据，来自 V2 会话消息历史或实时事件。 */
export interface Reply {
  runId: string;
  state: RunState;
  executionPhase?: string | null;
  failureCode: string | null;
  failureMessage?: string | null;
  interruptKind?: InterruptKind | null;
  steps: Step[];
  /** 作为回答展示的文本消息；其余文本消息属于过程中的说明。 */
  answerId: string | null;
  artifacts: FileRef[];
  approval?: Approval;
  subagents: SubagentReply[];
  taskList?: TaskListSnapshot;
  /** 整轮耗时（毫秒），来自历史；运行中由界面基于 elapsedAnchor + 单调时钟计时。 */
  elapsedMs?: number;
  /** 基于服务端相对耗时与 performance.now() 的单调时钟锚点。 */
  elapsedAnchor?: ElapsedAnchor;
  /** 运行开始时间（RUN_STARTED 的时间戳），审批恢复后保持不变。 */
  startedAt?: number;
  /** 累计消耗 token，运行中随 agent.run-state 更新。 */
  totalTokens?: number;
  /** 回答完成时间（助手消息的创建时间）。 */
  finishedAt?: string;
  /** 服务端运行版本号（用于排队指令更新的乐观锁）。 */
  version?: number;
  /** 实际执行该轮次的 AI员工 ID。 */
  agentId?: number | null;
  /** 实际执行该轮次的 AI员工展示名称。 */
  agentName?: string | null;
  /** 触发本轮受控转交的来源运行 ID。 */
  handoffFromRunId?: string | null;
  /** 发起本轮受控转交的来源 AI员工名称。 */
  handoffFromAgentName?: string | null;
  /** 专职 AI员工发起受控转交的原因说明。 */
  handoffReason?: string | null;
  /** 已处理的协议线游标，用于去重与续传。 */
  cursor: number;
  /** 历史轮次可按需回放运行过程帧（来自真实 run_id）。 */
  replayable?: boolean;
}

export interface Question {
  id: string;
  content: string;
  attachments: FileRef[];
  annotations?: ArtifactAnnotationOut[];
  mentionedAgents: MentionedAgent[];
  createTime: string;
  /** 子智能体线程内由主控委派发起的首轮指令。 */
  delegation?: boolean;
  /** 消息所属运行的触发来源。 */
  triggerSource?: TriggerSource | null;
  /** 触发本轮受控转交的来源运行 ID。 */
  handoffFromRunId?: string | null;
  /** 发起本轮受控转交的来源 AI员工名称。 */
  handoffFromAgentName?: string | null;
  /** 专职 AI员工发起受控转交的原因说明。 */
  handoffReason?: string | null;
}

export interface Turn {
  runId: string;
  /** 是否属于当前对话自身真实主运行（分叉继承的只读历史轮次为 false，不可原地回退）。 */
  rewindable?: boolean;
  question: Question;
  reply: Reply;
}

export const canRewindTurn = (turn: Turn) => turn.rewindable === true;

export const emptyReply = (runId: string): Reply => ({
  runId,
  state: 'queued',
  failureCode: null,
  steps: [],
  answerId: null,
  artifacts: [],
  subagents: [],
  cursor: 0,
});

export const answerOf = (reply: Reply) => {
  const step = reply.steps.find((s) => s.id === reply.answerId);
  return step?.kind === 'text' ? step.text : '';
};

/** 过程中展示的步骤：不含作为回答的文本，也不含空文本（仅承载工具调用的助手消息）。 */
export const processSteps = (reply: Reply) =>
  reply.steps.filter((s) => s.id !== reply.answerId && !(s.kind === 'text' && !s.text));

export function parseIsoMs(iso?: string | null): number | undefined {
  if (!iso) return undefined;
  const ms = Date.parse(iso);
  return Number.isFinite(ms) ? ms : undefined;
}

/** 按 revision 单调递增规则合并多来源任务清单快照；同版本或缺失 revision 时保留优先级靠前的非空快照。 */
export function mergeTaskList(
  ...candidates: Array<TaskListSnapshot | null | undefined>
): TaskListSnapshot | undefined {
  let best: TaskListSnapshot | undefined;
  for (const candidate of candidates) {
    if (!candidate?.items?.length) continue;
    if (!best || (candidate.revision ?? 0) > (best.revision ?? 0)) {
      best = candidate;
    }
  }
  return best;
}

export const uniqueFiles = (files: FileRef[]) => [
  ...new Map(files.map((f) => [f.artifact_id, f])).values(),
];

function elapsedBetween(createdAt?: string | null, finishedAt?: string | null) {
  if (!createdAt || !finishedAt) return undefined;
  const start = Date.parse(createdAt);
  const end = Date.parse(finishedAt);
  if (!Number.isFinite(start) || !Number.isFinite(end) || end < start) return undefined;
  return end - start;
}

function subagentFromHistory(item: SubagentRunSummary): SubagentReply {
  return {
    id: item.id,
    threadId: item.thread_id,
    agentId: item.agent_id ?? null,
    agentName: item.agent_name || item.display_name || 'AI员工',
    name: item.display_name || item.agent_name || 'AI员工',
    workspaceMode: item.workspace_mode ?? 'isolated',
    executionMode: item.execution_mode ?? 'sync',
    state: item.state,
    failureCode: item.failure_code ?? null,
    interruptKind: item.interrupt_kind ?? null,
    answer: item.answer || item.partial_content || '',
    reasoning: item.reasoning_content || '',
    calls: [],
    artifacts: (item.artifacts ?? []).map(fileRefOf),
    elapsedMs:
      item.elapsed_ms ?? elapsedBetween(item.started_at ?? item.created_at, item.finished_at),
  };
}

export function fileRefOf(item: {
  artifact_id: string;
  filename: string;
  media_type?: string;
  byte_size?: number;
  available?: boolean;
  included_in_context?: boolean;
  visibility?: ArtifactVisibility;
  producer_name?: string | null;
  producer_thread_id?: string | null;
  version_count?: number;
}): FileRef {
  return {
    artifact_id: item.artifact_id,
    filename: item.filename,
    media_type: item.media_type ?? 'application/octet-stream',
    byte_size: item.byte_size ?? 0,
    available: item.available !== false,
    included_in_context: item.included_in_context,
    visibility: item.visibility,
    producer_name: item.producer_name,
    producer_thread_id: item.producer_thread_id,
    version_count: item.version_count,
  };
}

function populateReplyFromMessage(
  reply: Reply,
  msg: SessionMessage,
  isAssistantMsg: boolean,
): Reply {
  const steps: Step[] = [...reply.steps];
  if (msg.reasoning_content && !steps.some((s) => s.kind === 'reasoning')) {
    steps.push({ kind: 'reasoning', id: `r-${msg.id}`, text: msg.reasoning_content });
  }
  let answerId = reply.answerId;
  const bodyText = isAssistantMsg
    ? msg.content || msg.partial_content || ''
    : msg.partial_content || '';
  if (bodyText) {
    const id = `t-${msg.id}`;
    if (!steps.some((s) => s.id === id)) {
      steps.push({ kind: 'text', id, text: bodyText });
    }
    answerId = id;
  }
  const artifacts = [...reply.artifacts, ...(msg.artifacts ?? []).map(fileRefOf)];
  const uniqueArtifacts = [...new Map(artifacts.map((a) => [a.artifact_id, a])).values()];
  return {
    ...reply,
    state: msg.run_state ?? reply.state,
    failureCode: msg.failure_code ?? reply.failureCode,
    steps,
    answerId,
    artifacts: uniqueArtifacts,
    subagents:
      msg.subagents && msg.subagents.length > 0
        ? msg.subagents.map(subagentFromHistory)
        : reply.subagents,
    taskList: msg.task_list ?? reply.taskList,
    startedAt: parseIsoMs(msg.run_started_at) ?? reply.startedAt,
    finishedAt:
      msg.run_finished_at ??
      (isAssistantMsg ? (msg.created_at ?? reply.finishedAt) : reply.finishedAt),
    elapsedMs:
      msg.elapsed_ms ?? elapsedBetween(msg.run_started_at, msg.run_finished_at) ?? reply.elapsedMs,
    agentId: msg.agent_id ?? reply.agentId,
    agentName: msg.agent_name ?? reply.agentName,
    handoffFromRunId: msg.handoff_from_run_id ?? reply.handoffFromRunId,
    handoffFromAgentName: msg.handoff_from_agent_name ?? reply.handoffFromAgentName,
    handoffReason: msg.handoff_reason ?? reply.handoffReason,
  };
}

/** 将 V2 原生 /sessions/{id}/messages 的消息列表按用户提问切分为轮次。 */
export function buildTurnsFromMessages(items: SessionMessage[]): Turn[] {
  const turns: Turn[] = [];
  for (const msg of items) {
    if (msg.role === 'user') {
      const runId = msg.run_id ?? msg.id;
      const baseReply = populateReplyFromMessage(
        {
          ...emptyReply(runId),
          state: msg.run_state ?? 'completed',
          failureCode: msg.failure_code ?? null,
          replayable: Boolean(msg.run_id),
        },
        msg,
        false,
      );
      turns.push({
        runId,
        rewindable:
          Boolean(msg.run_id) && !msg.inherited && msg.trigger_source !== 'reactive_wakeup',
        question: {
          id: msg.id,
          content: msg.content,
          attachments: (msg.attachments ?? []).map(fileRefOf),
          annotations: msg.annotations ?? [],
          mentionedAgents: msg.mentioned_agents ?? [],
          createTime: msg.created_at ?? '',
          triggerSource: msg.trigger_source ?? null,
          handoffFromRunId: msg.handoff_from_run_id ?? null,
          handoffFromAgentName: msg.handoff_from_agent_name ?? null,
          handoffReason: msg.handoff_reason ?? null,
        },
        reply: baseReply,
      });
    } else {
      const target =
        (msg.run_id ? turns.findLast((t) => t.runId === msg.run_id) : undefined) ?? turns.at(-1);
      if (target) {
        target.reply = populateReplyFromMessage(target.reply, msg, true);
      }
    }
  }
  return turns;
}

function normalizeInterruptKind(value?: string | null): InterruptKind | null {
  if (!value) return null;
  if (SYSTEM_WAIT_INTERRUPT_KINDS.has(value) || HUMAN_INTERRUPT_KINDS.has(value)) {
    return value as InterruptKind;
  }
  return null;
}

function resolveRunInterruptKind(run: RunSummary): InterruptKind | null {
  return run.interrupt_kind ?? normalizeInterruptKind(run.active_interrupt_kind);
}

/** 判断 RUN_FINISHED 中断是否为系统自动等待中断（delegation / timer / external_event）。 */
export function isSystemWaitInterruptEvent(event: AGUIEvent): boolean {
  if (event.type !== EventType.RUN_FINISHED) return false;
  const outcome = event.outcome as
    { type?: string; interrupts?: Array<{ reason?: string }> } | undefined;
  if (
    !outcome ||
    outcome.type !== 'interrupt' ||
    !Array.isArray(outcome.interrupts) ||
    !outcome.interrupts.length
  ) {
    return false;
  }
  return outcome.interrupts.every(
    (item) => typeof item?.reason === 'string' && SYSTEM_WAIT_INTERRUPT_KINDS.has(item.reason),
  );
}

function buildApproval(
  id: string,
  kind: string | undefined | null,
  payload: Record<string, unknown>,
  fallbackScopes?: ApprovalScope[],
): Approval | undefined {
  if (kind && SYSTEM_WAIT_INTERRUPT_KINDS.has(kind)) return undefined;
  const typedPayload = payload as Record<string, unknown> & {
    actions?: ApprovalAction[];
    allowed_scopes?: ApprovalScope[];
    question?: AskUserQuestion;
  };
  const isQuestion = kind === 'user_question' || Boolean(typedPayload.question);
  if (isQuestion && typedPayload.question) {
    return {
      id,
      kind: 'user_question',
      actions: [],
      allowedScopes: ['once'],
      question: typedPayload.question,
    };
  }
  const scopes = fallbackScopes?.length ? fallbackScopes : typedPayload.allowed_scopes;
  return {
    id,
    kind: 'tool_approval',
    actions: typedPayload.actions ?? [],
    allowedScopes: scopes?.length ? scopes : ['once'],
  };
}

/** 将后端 GET /runs/{id}/interrupts 的待处理中断转换为前端 Approval 结构。 */
export function approvalFromInterrupt(interrupt: RunInterrupt): Approval | undefined {
  return buildApproval(
    interrupt.id,
    interrupt.kind,
    (interrupt.payload ?? {}) as Record<string, unknown>,
    interrupt.allowed_scopes,
  );
}

function inferCallKind(name: string): CallKind {
  const lower = name.toLowerCase();
  if (/^mcp_\d+_/i.test(name) || lower.startsWith('mcp__') || lower.startsWith('user_tool_')) {
    return 'mcp';
  }
  if (lower.includes('skill') || lower === 'load_capability') return 'skill';
  if (
    lower.includes('todo') ||
    lower.includes('task_list') ||
    lower === 'write_plan' ||
    lower === 'read_plan' ||
    lower === 'add_task' ||
    lower === 'update_task_status' ||
    lower === 'update_task_statuses' ||
    lower === 'update_task_context' ||
    lower === 'remove_task'
  ) {
    return 'plan';
  }
  return 'tool';
}

function stringifyToolContent(content: unknown): string {
  if (typeof content === 'string') return content;
  if (Array.isArray(content)) {
    return content
      .map((part) => {
        if (typeof part === 'string') return part;
        if (part && typeof part === 'object' && 'text' in part && typeof part.text === 'string') {
          return part.text;
        }
        return '';
      })
      .filter(Boolean)
      .join('\n');
  }
  return '';
}

function parseToolResult(content: unknown): {
  status: CallStatus;
  failureReason?: string;
} {
  const raw = stringifyToolContent(content).trim();
  if (raw.startsWith('{')) {
    try {
      const parsed = JSON.parse(raw) as Record<string, unknown>;
      const explicitStatus = parsed.status;
      if (
        explicitStatus === 'succeeded' ||
        explicitStatus === 'failed' ||
        explicitStatus === 'interrupted'
      ) {
        const reason =
          typeof parsed.failureReason === 'string'
            ? parsed.failureReason
            : typeof parsed.error === 'string'
              ? parsed.error
              : undefined;
        return { status: explicitStatus, failureReason: reason };
      }
      if (parsed.blocked === true) {
        const reason =
          typeof parsed.message === 'string' && parsed.message.trim()
            ? parsed.message.trim()
            : typeof parsed.reason === 'string' && parsed.reason.trim()
              ? parsed.reason.trim()
              : undefined;
        return { status: 'failed', failureReason: reason };
      }
      if (parsed.is_error === true || (typeof parsed.error === 'string' && parsed.error.trim())) {
        const reason =
          typeof parsed.error === 'string' && parsed.error.trim()
            ? parsed.error.trim()
            : typeof parsed.message === 'string' && parsed.message.trim()
              ? parsed.message.trim()
              : undefined;
        return { status: 'failed', failureReason: reason };
      }
    } catch {
      // 非 JSON 文本结果按成功处理
    }
  }
  return { status: 'succeeded' };
}

function applyToolCallListEvent(calls: CallActivity[], event: AGUIEvent): CallActivity[] | null {
  switch (event.type) {
    case EventType.TOOL_CALL_START: {
      const nextCall: CallActivity = {
        toolCallId: event.toolCallId,
        name: event.toolCallName,
        kind: inferCallKind(event.toolCallName),
        status: 'running',
        startedAt: event.timestamp ?? Date.now(),
      };
      const exists = calls.some((c) => c.toolCallId === event.toolCallId);
      return exists
        ? calls.map((c) => (c.toolCallId === event.toolCallId ? { ...c, ...nextCall } : c))
        : [...calls, nextCall];
    }
    case EventType.TOOL_CALL_RESULT: {
      const parsed = parseToolResult(event.content);
      const finishedAt = event.timestamp ?? Date.now();
      const exists = calls.some((c) => c.toolCallId === event.toolCallId);
      if (!exists) {
        return [
          ...calls,
          {
            toolCallId: event.toolCallId,
            name: event.toolCallId,
            kind: 'tool',
            status: parsed.status,
            startedAt: finishedAt,
            finishedAt,
            failureReason: parsed.failureReason,
          },
        ];
      }
      return calls.map((c) =>
        c.toolCallId === event.toolCallId
          ? {
              ...c,
              status: parsed.status,
              finishedAt,
              failureReason: parsed.failureReason ?? c.failureReason,
            }
          : c,
      );
    }
    default:
      return null;
  }
}

function applyToolCallStepEvent(reply: Reply, event: AGUIEvent): Reply {
  const existing = reply.steps
    .filter((s): s is Extract<Step, { kind: 'call' }> => s.kind === 'call')
    .map((s) => s.call);
  const updatedCalls = applyToolCallListEvent(existing, event);
  if (!updatedCalls) return reply;
  const byId = new Map(updatedCalls.map((c) => [c.toolCallId, c]));
  const seen = new Set<string>();
  const steps = reply.steps.map((s) => {
    if (s.kind !== 'call') return s;
    seen.add(s.id);
    const updated = byId.get(s.id);
    return updated ? { kind: 'call' as const, id: s.id, call: updated } : s;
  });
  for (const call of updatedCalls) {
    if (!seen.has(call.toolCallId)) {
      steps.push({ kind: 'call', id: call.toolCallId, call });
    }
  }
  return event.type === EventType.TOOL_CALL_START
    ? { ...reply, steps, answerId: null }
    : { ...reply, steps };
}

function settleRunningCalls(steps: Step[], status: CallStatus, finishedAt?: number): Step[] {
  return steps.map((s) =>
    s.kind === 'call' && s.call.status === 'running'
      ? { ...s, call: { ...s.call, status, finishedAt: s.call.finishedAt ?? finishedAt } }
      : s,
  );
}

const appendText = (reply: Reply, id: string, delta: string): Reply => ({
  ...reply,
  steps: reply.steps.map((s) =>
    s.id === id && (s.kind === 'text' || s.kind === 'reasoning')
      ? { ...s, text: s.text + delta }
      : s,
  ),
});

const TIMEOUT_CODES = new Set([
  'timed_out',
  'queue_timeout',
  'execution_timeout',
  'approval_expired',
]);

/** 用服务端权威运行状态同步内存状态；脱离人工中断态后清空旧审批卡片。 */
export function applyRunState(reply: Reply, run: RunSummary): Reply {
  const nextInterruptKind = resolveRunInterruptKind(run);
  const keepApproval =
    run.state === 'interrupted' &&
    Boolean(nextInterruptKind && HUMAN_INTERRUPT_KINDS.has(nextInterruptKind));
  return {
    ...reply,
    state: run.state,
    executionPhase: run.execution_phase ?? reply.executionPhase,
    version: run.version,
    agentId: run.agent_id ?? reply.agentId,
    handoffFromRunId: run.handoff_from_run_id ?? reply.handoffFromRunId,
    handoffFromAgentName: run.handoff_from_agent_name ?? reply.handoffFromAgentName,
    handoffReason: run.handoff_reason ?? reply.handoffReason,
    interruptKind: nextInterruptKind,
    failureCode: run.failure_code ?? reply.failureCode,
    taskList: run.task_list ?? reply.taskList,
    approval: keepApproval ? reply.approval : undefined,
    startedAt: parseIsoMs(run.started_at) ?? reply.startedAt ?? parseIsoMs(run.created_at),
    finishedAt: run.finished_at ?? reply.finishedAt,
    elapsedAnchor: anchorFromRunSummary(run) ?? reply.elapsedAnchor,
    elapsedMs:
      run.elapsed_ms ??
      elapsedBetween(run.started_at ?? run.created_at, run.finished_at) ??
      reply.elapsedMs,
    totalTokens:
      run.reported_total_tokens && run.reported_total_tokens > 0
        ? run.reported_total_tokens
        : reply.totalTokens,
  };
}

/** 同步委派子代理状态更新。 */
export function applySubagentState(reply: Reply, run: RunSummary): Reply {
  const existing = reply.subagents.find((s) => s.id === run.id);
  const nextInterruptKind = resolveRunInterruptKind(run);
  const resolvedStartedAt = parseIsoMs(run.started_at ?? run.created_at) ?? existing?.startedAt;
  const resolvedElapsedAnchor = anchorFromRunSummary(run) ?? existing?.elapsedAnchor;
  const resolvedElapsedMs =
    run.elapsed_ms ??
    elapsedBetween(run.started_at ?? run.created_at, run.finished_at) ??
    existing?.elapsedMs;
  const nextItem: SubagentReply = existing
    ? {
        ...existing,
        threadId: run.thread_id || existing.threadId,
        workspaceMode: run.workspace_mode ?? existing.workspaceMode,
        executionMode: run.execution_mode ?? existing.executionMode ?? 'sync',
        state: run.state,
        failureCode: run.failure_code ?? existing.failureCode,
        interruptKind: nextInterruptKind,
        name: run.display_name || existing.name,
        taskList: run.task_list ?? existing.taskList,
        startedAt: resolvedStartedAt,
        elapsedAnchor: resolvedElapsedAnchor,
        elapsedMs: resolvedElapsedMs,
      }
    : {
        id: run.id,
        threadId: run.thread_id,
        agentId: run.agent_id ?? null,
        agentName: run.display_name || 'AI员工',
        name: run.display_name || 'AI员工',
        workspaceMode: run.workspace_mode ?? 'isolated',
        executionMode: run.execution_mode ?? 'sync',
        state: run.state,
        failureCode: run.failure_code ?? null,
        interruptKind: nextInterruptKind,
        answer: '',
        reasoning: '',
        calls: [],
        steps: [],
        answerId: null,
        artifacts: [],
        taskList: run.task_list ?? undefined,
        startedAt: resolvedStartedAt,
        elapsedAnchor: resolvedElapsedAnchor,
        elapsedMs: resolvedElapsedMs,
      };
  return {
    ...reply,
    subagents: existing
      ? reply.subagents.map((s) => (s.id === run.id ? nextItem : s))
      : [...reply.subagents, nextItem],
  };
}

/** 合并子代理的实时协议帧：复用 applyFrame 维护完整步骤时间线与 answerId，避免中间过程说明混入最终正文。 */
export function applySubagentFrame(reply: Reply, childRunId: string, frame: RunFrame): Reply {
  const existing = reply.subagents.find((s) => s.id === childRunId);
  if (!existing) return reply;
  if (frame.sequence <= (existing.cursor ?? 0)) return reply;

  const baseSteps: Step[] = existing.steps
    ? existing.steps
    : [
        ...(existing.reasoning
          ? [{ kind: 'reasoning' as const, id: `r-${existing.id}`, text: existing.reasoning }]
          : []),
        ...existing.calls.map((call) => ({ kind: 'call' as const, id: call.toolCallId, call })),
        ...(existing.answer
          ? [{ kind: 'text' as const, id: `a-${existing.id}`, text: existing.answer }]
          : []),
      ];
  const baseAnswerId =
    existing.answerId !== undefined
      ? existing.answerId
      : existing.answer
        ? `a-${existing.id}`
        : null;

  const subReply: Reply = {
    runId: existing.id,
    state: existing.state,
    failureCode: existing.failureCode,
    failureMessage: existing.failureMessage,
    interruptKind: existing.interruptKind,
    steps: baseSteps,
    answerId: baseAnswerId,
    artifacts: existing.artifacts,
    subagents: [],
    taskList: existing.taskList,
    startedAt: existing.startedAt,
    elapsedAnchor: existing.elapsedAnchor,
    elapsedMs: existing.elapsedMs,
    cursor: existing.cursor ?? 0,
  };

  const nextSub = applyFrame(subReply, frame);
  const calls = nextSub.steps
    .filter((s): s is Extract<Step, { kind: 'call' }> => s.kind === 'call')
    .map((s) => s.call);
  const reasoning = nextSub.steps
    .filter((s): s is Extract<Step, { kind: 'reasoning' }> => s.kind === 'reasoning')
    .map((s) => s.text)
    .filter(Boolean)
    .join('\n\n');

  const updated: SubagentReply = {
    ...existing,
    state: nextSub.state,
    failureCode: nextSub.failureCode,
    failureMessage: nextSub.failureMessage,
    interruptKind: nextSub.interruptKind,
    steps: nextSub.steps,
    answerId: nextSub.answerId,
    answer: answerOf(nextSub),
    reasoning,
    calls,
    startedAt: nextSub.startedAt ?? existing.startedAt,
    elapsedAnchor: nextSub.elapsedAnchor ?? existing.elapsedAnchor,
    elapsedMs: nextSub.elapsedMs ?? existing.elapsedMs,
    cursor: nextSub.cursor,
  };
  return {
    ...reply,
    subagents: reply.subagents.map((s) => (s.id === childRunId ? updated : s)),
  };
}

/** 将子代理历史轮次的 AG-UI 投影帧还原为 Reply，供 RunProcess 复用展示。 */
export function replyFromTurnFrames(turn: SubagentThreadTurn): Reply {
  let reply: Reply = {
    ...emptyReply(turn.run_id),
    state: turn.state,
    failureCode: turn.failure_code ?? null,
    interruptKind: turn.interrupt_kind ?? null,
    taskList: turn.task_list ?? undefined,
    artifacts: (turn.artifacts ?? []).map(fileRefOf),
    startedAt: parseIsoMs(turn.started_at) ?? parseIsoMs(turn.created_at),
    elapsedMs:
      turn.elapsed_ms ?? elapsedBetween(turn.started_at ?? turn.created_at, turn.finished_at),
  };

  for (const raw of turn.frames ?? []) {
    if (
      !raw ||
      typeof raw !== 'object' ||
      typeof (raw as { sequence?: unknown }).sequence !== 'number' ||
      !(raw as { event?: unknown }).event
    ) {
      continue;
    }
    reply = applyFrame(reply, {
      sequence: (raw as { sequence: number }).sequence,
      event: (raw as { event: AGUIEvent }).event,
    });
  }

  if (turn.reasoning_content && !reply.steps.some((s) => s.kind === 'reasoning')) {
    reply = {
      ...reply,
      steps: [
        { kind: 'reasoning', id: `r-${turn.run_id}`, text: turn.reasoning_content },
        ...reply.steps,
      ],
    };
  }

  return {
    ...reply,
    state: turn.state,
    failureCode: turn.failure_code ?? reply.failureCode,
    interruptKind: turn.interrupt_kind ?? reply.interruptKind,
    taskList: turn.task_list ?? reply.taskList,
    artifacts: (turn.artifacts ?? []).map(fileRefOf),
    elapsedMs:
      turn.elapsed_ms ??
      elapsedBetween(turn.started_at ?? turn.created_at, turn.finished_at) ??
      reply.elapsedMs,
  };
}

/** 合并一条实时事件。事件只是预览，运行结束后以公开历史为准。 */
export function applyFrame(reply: Reply, { sequence, event }: RunFrame): Reply {
  if (sequence <= reply.cursor) return reply;
  const next = { ...reply, cursor: sequence };
  switch (event.type) {
    case EventType.RUN_STARTED:
      return {
        ...next,
        state: 'running',
        interruptKind: null,
        approval: undefined,
        startedAt: next.startedAt ?? event.timestamp,
        elapsedAnchor: next.elapsedAnchor ?? createElapsedAnchor(0),
      };
    case EventType.REASONING_MESSAGE_START:
      if (next.steps.some((s) => s.id === event.messageId)) return next;
      return {
        ...next,
        steps: [
          ...next.steps,
          { kind: 'reasoning', id: event.messageId, text: '', startedAt: event.timestamp },
        ],
      };
    case EventType.REASONING_MESSAGE_END:
      return {
        ...next,
        steps: next.steps.map((s) =>
          s.id === event.messageId ? { ...s, finishedAt: event.timestamp } : s,
        ),
      };
    case EventType.TEXT_MESSAGE_START:
      if (next.steps.some((s) => s.id === event.messageId)) {
        return { ...next, answerId: event.messageId };
      }
      return {
        ...next,
        steps: [...next.steps, { kind: 'text', id: event.messageId, text: '' }],
        answerId: event.messageId,
      };
    case EventType.REASONING_MESSAGE_CONTENT:
    case EventType.TEXT_MESSAGE_CONTENT:
      return appendText(next, event.messageId, event.delta);
    case EventType.TOOL_CALL_START:
    case EventType.TOOL_CALL_RESULT:
      return applyToolCallStepEvent(next, event);
    case EventType.ACTIVITY_SNAPSHOT: {
      if (event.activityType !== TOOL_ACTIVITY_TYPE) return next;
      const parsed = parseToolActivity(event.content);
      if (!parsed || !next.steps.some((s) => s.kind === 'call' && s.id === parsed.toolCallId)) {
        return next;
      }
      return {
        ...next,
        steps: next.steps.map((s) =>
          s.kind === 'call' && s.id === parsed.toolCallId
            ? { ...s, call: { ...s.call, activity: parsed.activity } }
            : s,
        ),
      };
    }
    case EventType.TOOL_CALL_ARGS:
    case EventType.TOOL_CALL_END:
      return next;
    case EventType.RUN_FINISHED: {
      const outcome = event.outcome;
      if (outcome?.type === 'interrupt') {
        const settledSteps = settleRunningCalls(next.steps, 'interrupted', event.timestamp);
        const [interrupt] = outcome.interrupts;
        const reason = interrupt?.reason;
        const meta = (interrupt?.metadata ?? {}) as Record<string, unknown>;
        const approval = interrupt ? buildApproval(interrupt.id, reason, meta) : undefined;
        const nextKind: InterruptKind =
          reason && SYSTEM_WAIT_INTERRUPT_KINDS.has(reason)
            ? (reason as InterruptKind)
            : (approval?.kind ?? 'tool_approval');
        return {
          ...next,
          steps: settledSteps,
          state: 'interrupted',
          interruptKind: nextKind,
          approval,
        };
      }
      const cancelled = outcome?.type === 'cancelled';
      return {
        ...next,
        steps: settleRunningCalls(
          next.steps,
          cancelled ? 'interrupted' : 'succeeded',
          event.timestamp,
        ),
        state: cancelled ? 'cancelled' : 'completed',
        interruptKind: null,
        approval: undefined,
        elapsedMs:
          next.elapsedMs ??
          readElapsedMs(next.elapsedAnchor) ??
          (next.startedAt !== undefined && event.timestamp !== undefined
            ? Math.max(0, event.timestamp - next.startedAt)
            : undefined),
      };
    }
    case EventType.RUN_ERROR: {
      return {
        ...next,
        steps: settleRunningCalls(next.steps, 'failed', event.timestamp),
        state: event.code && TIMEOUT_CODES.has(event.code) ? 'timed_out' : 'failed',
        failureCode: event.code ?? null,
        failureMessage:
          typeof event.message === 'string' && event.message.trim() ? event.message.trim() : null,
        interruptKind: null,
        approval: undefined,
        elapsedMs:
          next.elapsedMs ??
          readElapsedMs(next.elapsedAnchor) ??
          (next.startedAt !== undefined && event.timestamp !== undefined
            ? Math.max(0, event.timestamp - next.startedAt)
            : undefined),
      };
    }
    default:
      return next;
  }
}

/** 高频的内容增量（逐字的回答与思考），可以合并后再发布到界面。 */
export const isDelta = ({ event }: RunFrame) =>
  event.type === EventType.TEXT_MESSAGE_CONTENT ||
  event.type === EventType.REASONING_MESSAGE_CONTENT;

/** 整轮运行是否已到达终态帧（中断仅暂停当前协议流，不属于运行终态）。 */
export const isTerminalFrame = ({ event }: RunFrame) =>
  event.type === EventType.RUN_ERROR ||
  (event.type === EventType.RUN_FINISHED && event.outcome?.type !== 'interrupt');
