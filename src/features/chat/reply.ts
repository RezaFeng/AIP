import type { Approval, FileRef, Message, RunCall, RunEvent, RunState } from '@/api/chat';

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

/** 将一条运行事件合并进实时回复。事件只是预览，终态后以历史消息为准。 */
export function applyEvent(reply: Reply, event: RunEvent): Reply {
  switch (event.event_type) {
    case 'state':
      return { ...reply, state: event.state ?? reply.state, failureCode: event.failure_code };
    case 'text_delta':
      return { ...reply, content: reply.content + (event.content ?? '') };
    case 'reasoning_delta':
      return { ...reply, reasoning: reply.reasoning + (event.content ?? '') };
    case 'tool_started':
      return {
        ...reply,
        calls: [
          ...reply.calls,
          {
            call_id: event.tool_call_id ?? String(event.sequence),
            kind: 'tool',
            name: event.tool_name ?? '',
            status: 'running',
            elapsed_ms: null,
            failure_reason: null,
          },
        ],
      };
    case 'tool_completed':
    case 'tool_failed':
      return {
        ...reply,
        calls: reply.calls.map((call) =>
          call.call_id === event.tool_call_id
            ? { ...call, status: event.event_type === 'tool_completed' ? 'succeeded' : 'failed' }
            : call,
        ),
      };
    default:
      return reply;
  }
}
