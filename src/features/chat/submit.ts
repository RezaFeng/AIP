import { runApi, sessionApi, type ApprovalScope, type InterruptResolveInput } from '@/api/chat';
import { useUiStore } from '@/layouts/uiStore';

/** 输入框提交的内容：附件已上传，mentionedAgentIds / skillIds 为本轮临时指定的 AI员工与技能。 */
export interface ChatInput {
  text: string;
  modelId?: number;
  files: { id: string; inContext: boolean }[];
  mentionedAgentIds?: number[];
  skillIds?: number[];
}

/** V2 原生接口提交新轮次：仅传本轮文本、附件、技能与 @AI员工，无需传完整历史。 */
export function submitMessage(
  sessionId: string,
  { text, modelId, files, mentionedAgentIds = [], skillIds = [] }: ChatInput,
  options: { expectedVersion?: number; signal?: AbortSignal } = {},
) {
  return sessionApi.submitRun(
    sessionId,
    {
      input_text: text,
      model_id: modelId ?? null,
      require_mcp_approval: useUiStore.getState().confirmTools,
      artifact_ids: files.map((f) => f.id),
      context_artifact_ids: files.filter((f) => f.inContext).map((f) => f.id),
      skill_ids: skillIds,
      mentioned_agent_ids: mentionedAgentIds,
    },
    options,
  );
}

/** 中断处置决定：工具审批（含放行范围）或回答提问。 */
export type ApprovalDecision =
  | {
      kind?: 'tool_approval';
      decision: 'approve' | 'reject_continue' | 'stop';
      scope?: ApprovalScope;
    }
  | {
      kind?: 'tool_approval';
      decision: 'resolve';
      decisions: { action_id: string; decision: 'approve' | 'reject' | 'stop' }[];
      scope?: ApprovalScope;
    }
  | {
      kind: 'user_question';
      decision: 'answer' | 'stop' | 'reject';
      answer?: { selected: string[]; custom_text?: string | null };
    };

/** V2 原生接口处置人工中断（工具审批或提问），完成后由前端续跟事件流。 */
export function resolveInterrupt(runId: string, interruptId: string, decision: ApprovalDecision) {
  const payload: InterruptResolveInput =
    decision.kind === 'user_question'
      ? {
          kind: 'user_question',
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
