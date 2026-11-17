import { EventType, type AGUIEvent } from '@ag-ui/core';
import type { RunEvent, RunState } from './chat';

/** 自定义事件名：y-point 有而 AG-UI 标准事件未覆盖的语义。 */
export const YPointEvent = {
  approvalRequired: 'ypoint.approval_required',
  approvalResolved: 'ypoint.approval_resolved',
  cancelRequested: 'ypoint.cancel_requested',
  artifactPublished: 'ypoint.artifact_published',
} as const;

/** 附加在标准事件 metadata 上的 y-point 字段。 */
export interface YPointMetadata {
  state?: RunState;
  failureCode?: string | null;
}

const meta = (value: YPointMetadata) => ({ ypoint: value });

/**
 * 把一次运行的 y-point 事件流翻译为 AG-UI 标准事件。
 * AG-UI 要求消息成对开闭，因此适配器按运行维护打开中的推理 / 正文消息。
 * 去重与断线续传仍由传输层按 sequence 处理，这里只做语义转换。
 */
export class YPointAguiAdapter {
  private started = false;
  private reasoningOpen = false;
  private textOpen = false;

  constructor(
    private readonly threadId: string,
    private readonly runId: string,
  ) {}

  translate(event: RunEvent): AGUIEvent[] {
    const out: AGUIEvent[] = [];
    if (!this.started) {
      this.started = true;
      out.push({ type: EventType.RUN_STARTED, threadId: this.threadId, runId: this.runId });
    }

    switch (event.event_type) {
      case 'reasoning_delta':
        if (!this.reasoningOpen) {
          this.reasoningOpen = true;
          out.push(
            { type: EventType.REASONING_START, messageId: this.reasoningId },
            {
              type: EventType.REASONING_MESSAGE_START,
              messageId: this.reasoningId,
              role: 'reasoning',
            },
          );
        }
        out.push({
          type: EventType.REASONING_MESSAGE_CONTENT,
          messageId: this.reasoningId,
          delta: event.content ?? '',
        });
        break;

      case 'text_delta':
        out.push(...this.closeReasoning());
        if (!this.textOpen) {
          this.textOpen = true;
          out.push({
            type: EventType.TEXT_MESSAGE_START,
            messageId: this.answerId,
            role: 'assistant',
          });
        }
        out.push({
          type: EventType.TEXT_MESSAGE_CONTENT,
          messageId: this.answerId,
          delta: event.content ?? '',
        });
        break;

      case 'tool_started':
        out.push(...this.closeReasoning(), {
          type: EventType.TOOL_CALL_START,
          toolCallId: event.tool_call_id ?? String(event.sequence),
          toolCallName: event.tool_name ?? '',
        });
        break;

      case 'tool_completed':
      case 'tool_failed':
        out.push({
          type: EventType.TOOL_CALL_END,
          toolCallId: event.tool_call_id ?? '',
          metadata: meta({
            failureCode: event.event_type === 'tool_failed' ? event.failure_code : null,
          }),
        });
        break;

      case 'artifact_published':
        out.push({
          type: EventType.CUSTOM,
          name: YPointEvent.artifactPublished,
          value: { artifactId: event.artifact_id },
        });
        break;

      case 'state':
        out.push(...this.translateState(event));
        break;
    }
    return out;
  }

  private translateState({ state, failure_code }: RunEvent): AGUIEvent[] {
    switch (state) {
      case 'waiting_for_approval':
        return [{ type: EventType.CUSTOM, name: YPointEvent.approvalRequired, value: null }];
      case 'running':
        return [{ type: EventType.CUSTOM, name: YPointEvent.approvalResolved, value: null }];
      case 'cancel_requested':
        return [{ type: EventType.CUSTOM, name: YPointEvent.cancelRequested, value: null }];
      case 'completed':
        return [...this.closeAll(), this.finished({ type: 'success' })];
      case 'cancelled':
        return [...this.closeAll(), this.finished({ type: 'cancelled' })];
      case 'failed':
      case 'timed_out':
        return [
          ...this.closeAll(),
          {
            type: EventType.RUN_ERROR,
            message: failure_code ?? state,
            code: failure_code ?? undefined,
            metadata: meta({ state, failureCode: failure_code }),
          },
        ];
      default:
        return [];
    }
  }

  private finished(outcome: { type: 'success' } | { type: 'cancelled' }): AGUIEvent {
    return { type: EventType.RUN_FINISHED, threadId: this.threadId, runId: this.runId, outcome };
  }

  private closeReasoning(): AGUIEvent[] {
    if (!this.reasoningOpen) return [];
    this.reasoningOpen = false;
    return [
      { type: EventType.REASONING_MESSAGE_END, messageId: this.reasoningId },
      { type: EventType.REASONING_END, messageId: this.reasoningId },
    ];
  }

  private closeAll(): AGUIEvent[] {
    const out = this.closeReasoning();
    if (this.textOpen) {
      this.textOpen = false;
      out.push({ type: EventType.TEXT_MESSAGE_END, messageId: this.answerId });
    }
    return out;
  }

  private get reasoningId() {
    return `${this.runId}:reasoning`;
  }

  private get answerId() {
    return `${this.runId}:answer`;
  }
}
