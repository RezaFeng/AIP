import { EventType, type AGUIEvent } from '@ag-ui/core';
import type {
  ApprovalScope,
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

/** 标准 AG-UI 1.0 TOOL_CALL_* 投影出的能力调用状态。 */
export interface CallActivity {
  toolCallId: string;
  name: string;
  kind: CallKind;
  status: CallStatus;
  startedAt: number;
  finishedAt?: number;
  failureReason?: string;
  summary?: string;
  actionSummary?: string;
  inputPreview?: string;
  outputPreview?: string;
  resultArtifactId?: string;
}

/** 处理过程的一步，按实际发生顺序排列：公开思考、中间说明、能力调用与中途引导。 */
export type Step =
  | { kind: 'reasoning'; id: string; text: string; startedAt?: number; finishedAt?: number }
  | { kind: 'text'; id: string; text: string }
  | { kind: 'call'; id: string; call: CallActivity }
  | { kind: 'steering'; id: string; content: string; createdAt?: string };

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

export interface StagnationAlertInfo {
  code?: string;
  reason: string;
  diagnostics?: Record<string, unknown>;
  suggestedPrompts?: string[];
}

export type ReconciliationOutcome =
  'confirm_succeeded' | 'confirm_not_executed' | 'close_unresolved';

export interface ReconciliationAction {
  action_id: string;
  call_id?: string;
  name: string;
  args_summary?: string;
  args_digest?: string;
  dispatched_at?: string | null;
  allowed_outcomes?: ReconciliationOutcome[];
  recovery?: Record<string, unknown> | null;
}

/** 等待人工处置的中断（工具审批、操作核对、用户提问或停滞告警）。 */
export interface Approval {
  id: string;
  kind: 'tool_approval' | 'tool_reconciliation' | 'user_question' | 'stagnation_alert';
  actions: ApprovalAction[];
  allowedScopes: ApprovalScope[];
  question?: AskUserQuestion;
  stagnation?: StagnationAlertInfo;
  reconciliationActions?: ReconciliationAction[];
  reconciliationOptions?: ReconciliationOutcome[];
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
  artifacts: FileRef[];
  taskList?: TaskListSnapshot;
  elapsedMs?: number;
  cursor?: number;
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
  /** 整轮耗时（毫秒），来自历史；运行中由界面从 startedAt 起计时。 */
  elapsedMs?: number;
  /** 运行开始时间（RUN_STARTED 的时间戳），审批恢复后保持不变。 */
  startedAt?: number;
  /** 累计消耗 token，运行中随 y-point.run.metrics 更新。 */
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
}

export interface Question {
  id: string;
  content: string;
  attachments: FileRef[];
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

function parseIsoMs(iso?: string | null): number | undefined {
  if (!iso) return undefined;
  const ms = Date.parse(iso);
  return Number.isFinite(ms) ? ms : undefined;
}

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

const SYSTEM_WAIT_INTERRUPT_KINDS = new Set<string>(['delegation', 'timer', 'external_event']);
const HUMAN_INTERRUPT_KINDS = new Set<string>([
  'tool_approval',
  'tool_reconciliation',
  'user_question',
  'stagnation_alert',
]);

const VALID_RECONCILIATION_OUTCOMES = new Set<ReconciliationOutcome>([
  'confirm_succeeded',
  'confirm_not_executed',
  'close_unresolved',
]);

function normalizeReconciliationOutcomes(raw: unknown): ReconciliationOutcome[] | undefined {
  if (!Array.isArray(raw)) return undefined;
  const list = raw.filter(
    (item): item is ReconciliationOutcome =>
      typeof item === 'string' && VALID_RECONCILIATION_OUTCOMES.has(item as ReconciliationOutcome),
  );
  return list.length > 0 ? list : undefined;
}

function parseReconciliationActions(raw: Record<string, unknown>): {
  actions: ReconciliationAction[];
  options: ReconciliationOutcome[];
} {
  const defaultOptions: ReconciliationOutcome[] = [
    'confirm_succeeded',
    'confirm_not_executed',
    'close_unresolved',
  ];
  const options =
    normalizeReconciliationOutcomes(raw.reconciliation_options) ??
    normalizeReconciliationOutcomes(raw.allowed_outcomes) ??
    defaultOptions;
  const rawActions = Array.isArray(raw.actions) ? raw.actions : [];
  const actions: ReconciliationAction[] = [];
  for (const entry of rawActions) {
    if (!entry || typeof entry !== 'object' || Array.isArray(entry)) continue;
    const item = entry as Record<string, unknown>;
    const actionId = typeof item.action_id === 'string' ? item.action_id.trim() : '';
    if (!actionId) continue;
    const name =
      typeof item.name === 'string' && item.name.trim()
        ? item.name.trim()
        : typeof item.tool_name === 'string' && item.tool_name.trim()
          ? item.tool_name.trim()
          : actionId;
    const callId =
      typeof item.call_id === 'string' && item.call_id.trim() ? item.call_id.trim() : undefined;
    const argsDigest =
      typeof item.args_digest === 'string' && item.args_digest.trim()
        ? item.args_digest.trim()
        : undefined;
    const argsSummary =
      typeof item.args_summary === 'string' && item.args_summary.trim()
        ? item.args_summary.trim()
        : undefined;
    const dispatchedAt =
      typeof item.dispatched_at === 'string' && item.dispatched_at.trim()
        ? item.dispatched_at.trim()
        : null;
    const allowedOutcomes = normalizeReconciliationOutcomes(item.allowed_outcomes) ?? options;
    const recovery =
      item.recovery && typeof item.recovery === 'object' && !Array.isArray(item.recovery)
        ? (item.recovery as Record<string, unknown>)
        : null;
    actions.push({
      action_id: actionId,
      call_id: callId,
      name,
      args_summary: argsSummary,
      args_digest: argsDigest,
      dispatched_at: dispatchedAt,
      allowed_outcomes: allowedOutcomes,
      recovery,
    });
  }
  return { actions, options };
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

const STAGNATION_REASON_FALLBACKS: Record<string, string> = {
  zero_progress_window: '连续多步未产生新增有效进展，已暂停等待你的确认',
  repeated_error_collision: '连续多次遇到相同工具执行错误，无法自行突破，已暂停等待指导',
  oscillating_edits: '检测到反复来回修改同一目标，已暂停等待你的纠偏指令',
};

const STAGNATION_ACTION_CODES = new Set(['continue', 'redirect', 'stop']);

function normalizeStagnationPrompts(rawList: unknown): string[] | undefined {
  if (!Array.isArray(rawList)) return undefined;
  const prompts = rawList
    .filter((item): item is string => typeof item === 'string')
    .map((item) => item.trim())
    .filter((item) => item.length > 0 && !STAGNATION_ACTION_CODES.has(item.toLowerCase()));
  return prompts.length > 0 ? prompts : undefined;
}

function parseStagnationAlert(raw: Record<string, unknown>): StagnationAlertInfo {
  const rawCode = typeof raw.code === 'string' && raw.code.trim() ? raw.code.trim() : undefined;
  const rawReason = typeof raw.reason === 'string' ? raw.reason.trim() : '';
  const rawSummary = typeof raw.summary === 'string' ? raw.summary.trim() : '';

  let code = rawCode;
  let reason: string;
  if (rawReason && rawReason in STAGNATION_REASON_FALLBACKS) {
    code = code ?? rawReason;
    reason = rawSummary || STAGNATION_REASON_FALLBACKS[rawReason];
  } else if (rawReason) {
    reason = rawReason;
  } else if (rawSummary) {
    reason = rawSummary;
  } else if (rawCode && rawCode in STAGNATION_REASON_FALLBACKS) {
    reason = STAGNATION_REASON_FALLBACKS[rawCode];
  } else {
    reason = '检测到连续多步未产生有效进展，已安全暂停等待人工确认';
  }

  const diagnostics =
    raw.diagnostics && typeof raw.diagnostics === 'object' && !Array.isArray(raw.diagnostics)
      ? (raw.diagnostics as Record<string, unknown>)
      : undefined;
  const suggestedPrompts =
    normalizeStagnationPrompts(raw.suggested_prompts) ??
    normalizeStagnationPrompts(raw.suggested_actions);

  return {
    code,
    reason,
    diagnostics,
    suggestedPrompts,
  };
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

/** 将后端 GET /runs/{id}/interrupts 的待处理中断转换为前端 Approval 结构。 */
export function approvalFromInterrupt(interrupt: RunInterrupt): Approval | undefined {
  if (SYSTEM_WAIT_INTERRUPT_KINDS.has(interrupt.kind)) return undefined;
  const payload = (interrupt.payload ?? {}) as Record<string, unknown> & {
    actions?: ApprovalAction[];
    question?: AskUserQuestion;
  };
  if (interrupt.kind === 'tool_reconciliation') {
    const { actions, options } = parseReconciliationActions(payload);
    return {
      id: interrupt.id,
      kind: 'tool_reconciliation',
      actions: [],
      allowedScopes: ['once'],
      reconciliationActions: actions,
      reconciliationOptions: options,
    };
  }
  if (interrupt.kind === 'stagnation_alert') {
    return {
      id: interrupt.id,
      kind: 'stagnation_alert',
      actions: [],
      allowedScopes: ['once'],
      stagnation: parseStagnationAlert(payload),
    };
  }
  if (interrupt.kind === 'user_question' && payload.question) {
    return {
      id: interrupt.id,
      kind: 'user_question',
      actions: [],
      allowedScopes: ['once'],
      question: payload.question,
    };
  }
  return {
    id: interrupt.id,
    kind: 'tool_approval',
    actions: payload.actions ?? [],
    allowedScopes: interrupt.allowed_scopes?.length ? interrupt.allowed_scopes : ['once'],
  };
}

const MAX_INPUT_PREVIEW = 2000;
const MAX_OUTPUT_PREVIEW = 240;

export function inferCallKind(name: string): CallKind {
  const lower = name.toLowerCase();
  if (/^mcp_\d+_/i.test(name) || lower.startsWith('mcp__') || lower.startsWith('user_tool_')) {
    return 'mcp';
  }
  if (lower.includes('skill')) return 'skill';
  if (
    lower.includes('todo') ||
    lower.includes('task_list') ||
    lower === 'write_plan' ||
    lower === 'read_plan' ||
    lower === 'add_task' ||
    lower === 'update_task_status' ||
    lower === 'update_task_statuses' ||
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
  outputPreview?: string;
} {
  const raw = stringifyToolContent(content).trim();
  const outputPreview = raw ? raw.slice(0, MAX_OUTPUT_PREVIEW) : undefined;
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
        return { status: explicitStatus, failureReason: reason, outputPreview };
      }
      if (parsed.blocked === true) {
        const reason =
          typeof parsed.message === 'string' && parsed.message.trim()
            ? parsed.message.trim()
            : typeof parsed.reason === 'string' && parsed.reason.trim()
              ? parsed.reason.trim()
              : undefined;
        return { status: 'failed', failureReason: reason, outputPreview };
      }
      if (parsed.is_error === true || (typeof parsed.error === 'string' && parsed.error.trim())) {
        const reason =
          typeof parsed.error === 'string' && parsed.error.trim()
            ? parsed.error.trim()
            : typeof parsed.message === 'string' && parsed.message.trim()
              ? parsed.message.trim()
              : undefined;
        return { status: 'failed', failureReason: reason, outputPreview };
      }
    } catch {
      // 非 JSON 文本结果按成功处理
    }
  }
  return { status: 'succeeded', outputPreview };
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
        inputPreview: '',
      };
      const exists = calls.some((c) => c.toolCallId === event.toolCallId);
      return exists
        ? calls.map((c) => (c.toolCallId === event.toolCallId ? { ...c, ...nextCall } : c))
        : [...calls, nextCall];
    }
    case EventType.TOOL_CALL_ARGS:
      return calls.map((c) => {
        if (c.toolCallId !== event.toolCallId) return c;
        const combined = (c.inputPreview ?? '') + event.delta;
        return {
          ...c,
          inputPreview:
            combined.length > MAX_INPUT_PREVIEW ? combined.slice(0, MAX_INPUT_PREVIEW) : combined,
        };
      });
    case EventType.TOOL_CALL_END:
      return calls;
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
            outputPreview: parsed.outputPreview,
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
              outputPreview: parsed.outputPreview ?? c.outputPreview,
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

function upsertSteering(reply: Reply, id: string, content: Record<string, unknown>): Reply {
  const text = typeof content.content === 'string' ? content.content.trim() : '';
  if (!text) return reply;
  const step: Step = {
    kind: 'steering',
    id,
    content: text,
    createdAt: typeof content.createdAt === 'string' ? content.createdAt : undefined,
  };
  const exists = reply.steps.some((s) => s.id === id);
  return {
    ...reply,
    steps: exists ? reply.steps.map((s) => (s.id === id ? step : s)) : [...reply.steps, step],
  };
}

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
    startedAt: parseIsoMs(run.started_at) ?? reply.startedAt,
    finishedAt: run.finished_at ?? reply.finishedAt,
    elapsedMs:
      run.elapsed_ms ??
      elapsedBetween(run.started_at ?? run.created_at, run.finished_at) ??
      reply.elapsedMs,
  };
}

/** 同步委派子代理状态更新。 */
export function applySubagentState(reply: Reply, run: RunSummary): Reply {
  const existing = reply.subagents.find((s) => s.id === run.id);
  const nextInterruptKind = resolveRunInterruptKind(run);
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
        artifacts: [],
        taskList: run.task_list ?? undefined,
        elapsedMs: resolvedElapsedMs,
      };
  return {
    ...reply,
    subagents: existing
      ? reply.subagents.map((s) => (s.id === run.id ? nextItem : s))
      : [...reply.subagents, nextItem],
  };
}

/** 合并子代理的实时协议帧（思考、正文、工具调用与中断状态）。 */
export function applySubagentFrame(
  reply: Reply,
  childRunId: string,
  { sequence, event }: RunFrame,
): Reply {
  const existing = reply.subagents.find((s) => s.id === childRunId);
  if (!existing) return reply;
  if (sequence <= (existing.cursor ?? 0)) return reply;
  let updated: SubagentReply = { ...existing, cursor: sequence };
  if (event.type === EventType.TEXT_MESSAGE_CONTENT) {
    updated = { ...updated, answer: updated.answer + event.delta };
  } else if (event.type === EventType.REASONING_MESSAGE_CONTENT) {
    updated = { ...updated, reasoning: updated.reasoning + event.delta };
  } else if (
    event.type === EventType.ACTIVITY_SNAPSHOT &&
    event.activityType === 'y-point.tasks' &&
    event.content
  ) {
    updated = { ...updated, taskList: event.content as unknown as TaskListSnapshot };
  } else if (
    event.type === EventType.TOOL_CALL_START ||
    event.type === EventType.TOOL_CALL_ARGS ||
    event.type === EventType.TOOL_CALL_END ||
    event.type === EventType.TOOL_CALL_RESULT
  ) {
    const nextCalls = applyToolCallListEvent(updated.calls, event);
    if (nextCalls) updated = { ...updated, calls: nextCalls };
  } else if (event.type === EventType.RUN_FINISHED && event.outcome?.type === 'interrupt') {
    const [interrupt] = event.outcome.interrupts;
    const reason = interrupt?.reason;
    const normalized = normalizeInterruptKind(reason);
    if (normalized) {
      updated = {
        ...updated,
        state: 'interrupted',
        interruptKind: normalized,
      };
    } else if (reason) {
      updated = {
        ...updated,
        state: 'interrupted',
        interruptKind: 'tool_approval',
      };
    }
  }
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
      };
    case EventType.ACTIVITY_SNAPSHOT:
      if (event.activityType === 'y-point.run') {
        const { state } = event.content as { state: RunState };
        return {
          ...next,
          state,
          interruptKind: state === 'interrupted' ? next.interruptKind : null,
          approval: state === 'interrupted' ? next.approval : undefined,
        };
      }
      if (event.activityType === 'y-point.tasks') {
        return { ...next, taskList: event.content as unknown as TaskListSnapshot };
      }
      if (event.activityType === 'y-point.steering') {
        return upsertSteering(next, event.messageId, event.content);
      }
      return next;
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
    case EventType.TOOL_CALL_ARGS:
    case EventType.TOOL_CALL_END:
    case EventType.TOOL_CALL_RESULT:
      return applyToolCallStepEvent(next, event);
    case EventType.CUSTOM:
      if (event.name === 'y-point.answer') {
        return { ...next, answerId: (event.value as { messageId: string }).messageId };
      }
      if (event.name === 'y-point.run.metrics') {
        return {
          ...next,
          totalTokens: (event.value as { reportedTotalTokens: number }).reportedTotalTokens,
        };
      }
      return next;
    case EventType.RUN_FINISHED: {
      const outcome = event.outcome;
      if (outcome?.type === 'interrupt') {
        const settledSteps = settleRunningCalls(next.steps, 'interrupted', event.timestamp);
        const [interrupt] = outcome.interrupts;
        const reason = interrupt?.reason;
        if (reason && SYSTEM_WAIT_INTERRUPT_KINDS.has(reason)) {
          // 系统等待中断（delegation/timer/external_event）由后端自动唤醒，绝不弹审批卡片
          return {
            ...next,
            steps: settledSteps,
            state: 'interrupted',
            interruptKind: reason as InterruptKind,
            approval: undefined,
          };
        }
        const meta = (interrupt?.metadata ?? {}) as Record<string, unknown> & {
          actions?: ApprovalAction[];
          allowed_scopes?: ApprovalScope[];
          question?: AskUserQuestion;
        };
        if (reason === 'tool_reconciliation') {
          const { actions, options } = parseReconciliationActions(meta);
          return {
            ...next,
            steps: settledSteps,
            state: 'interrupted',
            interruptKind: 'tool_reconciliation',
            approval: {
              id: interrupt.id,
              kind: 'tool_reconciliation',
              actions: [],
              allowedScopes: ['once'],
              reconciliationActions: actions,
              reconciliationOptions: options,
            },
          };
        }
        if (reason === 'stagnation_alert') {
          return {
            ...next,
            steps: settledSteps,
            state: 'interrupted',
            interruptKind: 'stagnation_alert',
            approval: {
              id: interrupt.id,
              kind: 'stagnation_alert',
              actions: [],
              allowedScopes: ['once'],
              stagnation: parseStagnationAlert(meta),
            },
          };
        }
        const isQuestion = reason === 'user_question' || Boolean(meta.question);
        return {
          ...next,
          steps: settledSteps,
          state: 'interrupted',
          interruptKind: isQuestion ? 'user_question' : 'tool_approval',
          approval: {
            id: interrupt.id,
            kind: isQuestion ? 'user_question' : 'tool_approval',
            actions: meta.actions ?? [],
            allowedScopes: meta.allowed_scopes?.length ? meta.allowed_scopes : ['once'],
            question: meta.question,
          },
        };
      }
      const cancelled = outcome?.type === 'cancelled';
      const endTs = event.timestamp ?? Date.now();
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
          (next.startedAt !== undefined ? Math.max(0, endTs - next.startedAt) : undefined),
      };
    }
    case EventType.RUN_ERROR: {
      const endTs = event.timestamp ?? Date.now();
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
          (next.startedAt !== undefined ? Math.max(0, endTs - next.startedAt) : undefined),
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
