import { ApiError } from '@/api/client';
import { agUiApi, type RunOptions, type SessionRef, type Thread } from '@/api/chat';
import { useUiStore } from '@/layouts/uiStore';
import { randomUuid } from '@/utils/id';

/** 输入框提交的内容：附件已上传，inContext 表示需要提取内容送入模型上下文。 */
export interface ChatInput {
  text: string;
  modelId?: number;
  files: { id: string; inContext: boolean }[];
}

type History = Pick<Thread, 'messages' | 'version'>;

const STALE_CONFLICT_REASONS = new Set(['session_version_changed', 'history_mismatch']);

function isStaleConflict(error: unknown): boolean {
  if (!(error instanceof ApiError && error.status === 409)) return false;
  const data = error.data as { reason?: unknown } | undefined;
  return (
    !data?.reason || (typeof data.reason === 'string' && STALE_CONFLICT_REASONS.has(data.reason))
  );
}

function run(
  session: SessionRef,
  { text, modelId, files }: ChatInput,
  history: History,
  signal?: AbortSignal,
  messageId?: string,
) {
  const versionCheck = Number.isInteger(history.version) && history.version >= 1;
  const options: RunOptions = {
    ...(versionCheck ? { expected_session_version: history.version } : {}),
    model_id: modelId,
    artifact_ids: files.map((f) => f.id),
    context_artifact_ids: files.filter((f) => f.inContext).map((f) => f.id),
    publish_answer_artifact: false,
    // 用户偏好：本轮每次调用连接器工具前都要求确认（新提问与重新发送统一在这里读取）
    require_mcp_approval: useUiStore.getState().confirmTools,
  };
  const nextMessage = { id: messageId ?? randomUuid(), role: 'user' as const, content: text };
  return agUiApi.run(
    session.agent_id,
    {
      threadId: session.id,
      runId: randomUuid(),
      state: {},
      tools: [],
      context: [],
      messages: versionCheck ? [nextMessage] : [...history.messages, nextMessage],
      forwardedProps: options,
    },
    signal,
  );
}

/**
 * 以 AG-UI 提交一条新消息：优先带上会话版本并只发送本轮用户消息（avoiding full history rebuild）；
 * 会话历史/版本已过时导致冲突时，重新读取一次再提交。
 * 返回的事件流可直接消费；关闭连接不会取消后台运行。
 */
export async function submitMessage(
  session: SessionRef,
  input: ChatInput,
  { known, signal, messageId }: { known?: History; signal?: AbortSignal; messageId?: string } = {},
) {
  const latest = () => agUiApi.thread(session.agent_id, session.id);
  if (!known) return run(session, input, await latest(), signal, messageId);
  try {
    return await run(session, input, known, signal, messageId);
  } catch (error) {
    if (!isStaleConflict(error)) throw error;
    return run(session, input, await latest(), signal, messageId);
  }
}

/**
 * 审批决定：全部允许；拒绝（不执行，AI 继续处理）；停止本轮。
 * 一次审批含多个调用时可逐项决定（须覆盖全部调用，按动作 ID 对应）。
 */
export type ApprovalDecision =
  | { decision: 'approve' | 'reject_continue' | 'stop' }
  | { decision: 'resolve'; decisions: { action_id: string; decision: 'approve' | 'reject' }[] };

/** 回答审批中断：同样需要完整公开历史，且不能带 forwardedProps。 */
export async function resumeRun(
  session: SessionRef,
  interruptId: string,
  payload: ApprovalDecision,
) {
  const thread = await agUiApi.thread(session.agent_id, session.id);
  return agUiApi.run(session.agent_id, {
    threadId: session.id,
    runId: randomUuid(),
    state: {},
    tools: [],
    context: [],
    messages: thread.messages,
    resume: [{ interruptId, status: 'resolved', payload }],
  });
}
