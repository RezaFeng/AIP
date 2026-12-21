import type { ThinkingMode } from '@/api/agents';
import {
  runApi,
  sessionApi,
  type ApprovalScope,
  type InterruptResolveInput,
  type ToolReconciliationItemInput,
} from '@/api/chat';
import { useUiStore } from '@/layouts/uiStore';

/** 输入框提交的内容：附件已上传，mentionedAgentIds / skillIds 为本轮临时指定的 AI员工与技能。 */
export interface ChatInput {
  text: string;
  modelId?: number;
  files: { id: string; inContext: boolean }[];
  mentionedAgentIds?: number[];
  skillIds?: number[];
  thinkingMode?: ThinkingMode | null;
}

function buildRunPayload({
  text,
  modelId,
  files,
  mentionedAgentIds = [],
  skillIds = [],
  thinkingMode,
}: ChatInput) {
  return {
    input_text: text,
    model_id: modelId ?? null,
    require_mcp_approval: useUiStore.getState().confirmTools,
    artifact_ids: files.map((f) => f.id),
    context_artifact_ids: files.filter((f) => f.inContext).map((f) => f.id),
    thinking_mode: thinkingMode ?? null,
    skill_ids: skillIds,
    mentioned_agent_ids: mentionedAgentIds,
    start_new_task: false,
  };
}

/** V2 原生接口提交新轮次：仅传本轮文本、附件、技能与 @AI员工，无需传完整历史。 */
export function submitMessage(
  sessionId: string,
  input: ChatInput,
  options: { expectedVersion?: number; signal?: AbortSignal } = {},
) {
  return sessionApi.submitRun(sessionId, buildRunPayload(input), options);
}

/** V2 原生接口排队提交新轮次：当前对话存在运行中轮次时加入 FIFO 队列等待执行。 */
export function submitMessageQueued(
  sessionId: string,
  input: ChatInput,
  options: { expectedVersion?: number; signal?: AbortSignal } = {},
) {
  return sessionApi.enqueueRun(sessionId, buildRunPayload(input), options);
}

/** 中断处置决定：工具审批（含放行范围）、操作核对、回答提问或停滞告警确认。 */
export type ApprovalDecision =
  | {
      kind?: 'tool_approval';
      decision: 'approve' | 'reject_continue' | 'stop';
      scope?: ApprovalScope;
    }
  | {
      kind?: 'tool_approval';
      decision: 'resolve';
      decisions: { call_id: string; decision: 'approve' | 'reject' | 'stop' }[];
      scope?: ApprovalScope;
    }
  | {
      kind: 'tool_reconciliation';
      decision: 'resolve' | 'stop';
      reconciliations?: ToolReconciliationItemInput[];
    }
  | {
      kind: 'user_question';
      decision: 'answer' | 'stop' | 'reject';
      answer?: { selected: string[]; custom_text?: string | null };
    }
  | {
      kind: 'stagnation_alert';
      decision: 'approve' | 'stop';
      answer?: { guidance?: string };
    };

/** V2 原生接口处置人工中断（工具审批、操作核对、提问或停滞告警），完成后由前端续跟事件流。 */
export function resolveInterrupt(runId: string, interruptId: string, decision: ApprovalDecision) {
  const payload: InterruptResolveInput =
    decision.kind === 'tool_reconciliation'
      ? {
          kind: 'tool_reconciliation',
          decision: decision.decision,
          reconciliations: decision.reconciliations ?? null,
        }
      : decision.kind === 'user_question'
        ? {
            kind: 'user_question',
            decision: decision.decision,
            answer: decision.answer ?? null,
          }
        : decision.kind === 'stagnation_alert'
          ? {
              kind: 'stagnation_alert',
              decision: decision.decision,
              answer: decision.answer ?? null,
            }
          : {
              kind: 'tool_approval',
              decision: decision.decision,
              decisions: 'decisions' in decision ? decision.decisions : null,
              scope: decision.scope ?? 'once',
            };
  return runApi.resolveInterrupt(runId, interruptId, payload);
}
