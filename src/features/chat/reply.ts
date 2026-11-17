import { EventType, type AGUIEvent } from '@ag-ui/core';
import { YPointEvent, type YPointMetadata } from '@/api/agui';
import type { Approval, FileRef, Message, RunCall, RunState } from '@/api/chat';

/** 一轮对话中 AI 回复的展示数据，来自历史消息或实时事件流。 */
export interface Reply {
  runId: string;
  state: RunState;
  failureCode: string | null;
  content: string;
  reasoning: string;
  calls: RunCall[];
  artifacts: FileRef[];
  approval?: Approval;
}

export interface Turn {
  runId: string;
  question: Message;
  reply: Reply;
}

/**
 * 按 run_id 把消息组成轮次。失败的轮次没有助手消息，
 * 其思考与调用记录挂在用户消息上，未完成的正文在 partial_content。
 */
export function buildTurns(messages: Message[]): Turn[] {
  const turns = new Map<string, { question?: Message; answer?: Message }>();
  for (const message of messages) {
    const turn = turns.get(message.run_id) ?? {};
    turn[message.role === 'user' ? 'question' : 'answer'] = message;
    turns.set(message.run_id, turn);
  }
  return [...turns].flatMap(([runId, { question, answer }]) => {
    if (!question) return [];
    const source = answer ?? question;
    return [
      {
        runId,
        question,
        reply: {
          runId,
          state: source.run_state ?? 'completed',
          failureCode: source.failure_code,
          content: answer?.content || source.partial_content,
          reasoning: source.reasoning_content,
          calls: source.calls,
          artifacts: answer?.artifacts ?? [],
        },
      },
    ];
  });
}

export const emptyReply = (runId: string, state: RunState): Reply => ({
  runId,
  state,
  failureCode: null,
  content: '',
  reasoning: '',
  calls: [],
  artifacts: [],
});

const ypoint = (event: { metadata?: Record<string, unknown> }) =>
  (event.metadata?.ypoint ?? {}) as YPointMetadata;

/** 将一条 AG-UI 事件合并进实时回复。事件只是预览，终态后以历史消息为准。 */
export function applyEvent(reply: Reply, event: AGUIEvent): Reply {
  switch (event.type) {
    case EventType.RUN_STARTED:
      return reply.state === 'queued' ? { ...reply, state: 'running' } : reply;
    case EventType.REASONING_MESSAGE_CONTENT:
      return { ...reply, reasoning: reply.reasoning + event.delta };
    case EventType.TEXT_MESSAGE_CONTENT:
      return { ...reply, content: reply.content + event.delta };
    case EventType.TOOL_CALL_START:
      return {
        ...reply,
        calls: [
          ...reply.calls,
          {
            call_id: event.toolCallId,
            kind: 'tool',
            name: event.toolCallName,
            status: 'running',
            elapsed_ms: null,
            failure_reason: null,
          },
        ],
      };
    case EventType.TOOL_CALL_END: {
      const failed = Boolean(ypoint(event).failureCode);
      return {
        ...reply,
        calls: reply.calls.map((call) =>
          call.call_id === event.toolCallId
            ? { ...call, status: failed ? 'failed' : 'succeeded' }
            : call,
        ),
      };
    }
    case EventType.CUSTOM:
      if (event.name === YPointEvent.approvalRequired)
        return { ...reply, state: 'waiting_for_approval' };
      if (event.name === YPointEvent.approvalResolved) return { ...reply, state: 'running' };
      if (event.name === YPointEvent.cancelRequested)
        return { ...reply, state: 'cancel_requested' };
      return reply;
    case EventType.RUN_FINISHED:
      return { ...reply, state: event.outcome?.type === 'cancelled' ? 'cancelled' : 'completed' };
    case EventType.RUN_ERROR:
      return { ...reply, state: ypoint(event).state ?? 'failed', failureCode: event.code ?? null };
    default:
      return reply;
  }
}
