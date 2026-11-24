import { EventType, type ActivityMessage, type Message as AguiMessage } from '@ag-ui/core';
import {
  terminalStates,
  type CallKind,
  type CallStatus,
  type FileRef,
  type MessageDetail,
  type RunFrame,
  type RunState,
  type Thread,
} from '@/api/chat';

/** y-point 以 ACTIVITY_SNAPSHOT(y-point.call) 下发的能力调用状态。 */
export interface CallActivity {
  toolCallId: string;
  name: string;
  kind: CallKind;
  status: CallStatus;
  startedAt: number;
  finishedAt?: number;
  failureReason?: string;
  summary?: string;
}

/** 处理过程的一步，按实际发生顺序排列：公开思考、中间说明、能力调用。 */
export type Step =
  | { kind: 'reasoning'; id: string; text: string; startedAt?: number; finishedAt?: number }
  | { kind: 'text'; id: string; text: string }
  | { kind: 'call'; id: string; call: CallActivity };

/** 待审批的一次调用：动作 ID 用于逐项决定；预览为脱敏后的目标与数量（不含敏感及自由文本参数）。 */
export interface ApprovalAction {
  name: string;
  action_id?: string | null;
  preview?: Record<string, unknown> | null;
  resource_name?: string | null;
}

/** 等待审批时的中断：回答审批需带上中断 ID。 */
export interface Approval {
  id: string;
  actions: ApprovalAction[];
}

/** 一轮对话中 AI 回复的展示数据，来自公开历史或实时事件。 */
export interface Reply {
  runId: string;
  state: RunState;
  failureCode: string | null;
  steps: Step[];
  /** 作为回答展示的文本消息；其余文本消息属于过程中的说明。 */
  answerId: string | null;
  artifacts: FileRef[];
  approval?: Approval;
  /** 整轮耗时（毫秒），来自历史；运行中由界面从 startedAt 起计时。 */
  elapsedMs?: number;
  /** 运行开始时间（RUN_STARTED 的时间戳），审批恢复后保持不变。 */
  startedAt?: number;
  /** 累计消耗 token，运行中随 y-point.run.metrics 更新。 */
  totalTokens?: number;
  /** 回答完成时间（助手消息的创建时间）。 */
  finishedAt?: string;
  /** 已处理的协议线游标，用于去重与续传。 */
  cursor: number;
}

export interface Question {
  id: string;
  content: string;
  attachments: FileRef[];
  createTime: string;
}

export interface Turn {
  runId: string;
  question: Question;
  reply: Reply;
}

export const emptyReply = (runId: string): Reply => ({
  runId,
  state: 'queued',
  failureCode: null,
  steps: [],
  answerId: null,
  artifacts: [],
  cursor: 0,
});

export const answerOf = (reply: Reply) => {
  const step = reply.steps.find((s) => s.id === reply.answerId);
  return step?.kind === 'text' ? step.text : '';
};

/** 尚无任何可展示内容时显示等待动画。 */
export const isWaiting = (reply: Reply) =>
  !terminalStates.has(reply.state) && reply.steps.length === 0 && !reply.approval;

/** 过程中展示的步骤：不含作为回答的文本，也不含空文本（仅承载工具调用的助手消息）。 */
export const processSteps = (reply: Reply) =>
  reply.steps.filter((s) => s.id !== reply.answerId && !(s.kind === 'text' && !s.text));

/**
 * 公开历史按用户消息切分为轮次：用户消息之后、下一条用户消息之前的消息都属于这一轮。
 * 补充信息按 run_id 合并（旧数据的助手消息补充信息无法按消息 ID 对应）。
 */
export function buildTurns({ messages, messageDetails }: Thread): Turn[] {
  const details = Object.values(messageDetails);
  const turns: Turn[] = [];
  for (const message of messages) {
    if (message.role === 'user') {
      const detail = messageDetails[message.id] as MessageDetail | undefined;
      const runId = detail?.run_id ?? message.id;
      const answer = details.find((d) => d.run_id === runId && d !== detail);
      turns.push({
        runId,
        question: {
          id: message.id,
          content: typeof message.content === 'string' ? message.content : '',
          attachments: detail?.attachments ?? [],
          createTime: detail?.create_time ?? '',
        },
        reply: {
          ...emptyReply(runId),
          state: detail?.run_state ?? 'completed',
          failureCode: detail?.failure_code ?? null,
          artifacts: details.filter((d) => d.run_id === runId).flatMap((d) => d.artifacts),
          elapsedMs: detail?.metrics?.elapsed_ms ?? undefined,
          totalTokens: detail?.metrics?.total_tokens ?? undefined,
          finishedAt: answer?.create_time,
        },
      });
    } else {
      const turn = turns.at(-1);
      if (turn) turn.reply = applyMessage(turn.reply, message);
    }
  }
  return turns;
}

function applyMessage(reply: Reply, message: AguiMessage): Reply {
  switch (message.role) {
    case 'reasoning':
      return {
        ...reply,
        steps: [...reply.steps, { kind: 'reasoning', id: message.id, text: message.content }],
      };
    case 'assistant': {
      if (!message.content) return reply;
      // 历史中最后一段助手文本即回答（失败时为未完成的回答）
      const step: Step = { kind: 'text', id: message.id, text: message.content };
      return { ...reply, steps: [...reply.steps, step], answerId: message.id };
    }
    case 'activity':
      return isCallActivity(message) ? upsertCall(reply, message.id, message.content) : reply;
    default:
      return reply;
  }
}

const isCallActivity = (message: Pick<ActivityMessage, 'activityType' | 'content'>) =>
  message.activityType === 'y-point.call';

function upsertCall(reply: Reply, id: string, content: Record<string, unknown>): Reply {
  const step: Step = { kind: 'call', id, call: content as unknown as CallActivity };
  const exists = reply.steps.some((s) => s.id === id);
  return {
    ...reply,
    steps: exists ? reply.steps.map((s) => (s.id === id ? step : s)) : [...reply.steps, step],
  };
}

const appendText = (reply: Reply, id: string, delta: string): Reply => ({
  ...reply,
  steps: reply.steps.map((s) =>
    s.id === id && s.kind !== 'call' ? { ...s, text: s.text + delta } : s,
  ),
});

/** 合并一条实时事件。事件只是预览，运行结束后以公开历史为准。 */
export function applyFrame(reply: Reply, { sequence, event }: RunFrame): Reply {
  if (sequence <= reply.cursor) return reply;
  const next = { ...reply, cursor: sequence };
  switch (event.type) {
    case EventType.RUN_STARTED:
      // 审批恢复会开启新的协议运行，之前的中断随之失效
      return {
        ...next,
        state: 'running',
        approval: undefined,
        startedAt: next.startedAt ?? event.timestamp,
      };
    case EventType.ACTIVITY_SNAPSHOT:
      if (event.activityType === 'y-point.run') {
        const { state } = event.content as { state: RunState };
        return { ...next, state };
      }
      return isCallActivity(event) ? upsertCall(next, event.messageId, event.content) : next;
    case EventType.REASONING_MESSAGE_START:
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
      // 新的文本先当作回答预览；若随后发起工具调用，则它只是过程中的说明
      return {
        ...next,
        steps: [...next.steps, { kind: 'text', id: event.messageId, text: '' }],
        answerId: event.messageId,
      };
    case EventType.REASONING_MESSAGE_CONTENT:
    case EventType.TEXT_MESSAGE_CONTENT:
      return appendText(next, event.messageId, event.delta);
    case EventType.TOOL_CALL_START:
      return { ...next, answerId: null };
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
        const [interrupt] = outcome.interrupts;
        const { actions } = interrupt.metadata as { actions: Approval['actions'] };
        return { ...next, state: 'waiting_for_approval', approval: { id: interrupt.id, actions } };
      }
      return { ...next, state: outcome?.type === 'cancelled' ? 'cancelled' : 'completed' };
    }
    case EventType.RUN_ERROR:
      return { ...next, state: 'failed', failureCode: event.code ?? null };
    default:
      return next;
  }
}

/** 高频的内容增量（逐字的回答与思考），可以合并后再发布到界面。 */
export const isDelta = ({ event }: RunFrame) =>
  event.type === EventType.TEXT_MESSAGE_CONTENT ||
  event.type === EventType.REASONING_MESSAGE_CONTENT;

/** 本次协议流的最后一个事件：成功、取消、失败，或因审批中断。 */
export const endsStream = ({ event }: RunFrame) =>
  event.type === EventType.RUN_FINISHED || event.type === EventType.RUN_ERROR;
