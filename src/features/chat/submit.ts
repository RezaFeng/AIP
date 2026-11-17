import { agUiApi, type RunOptions, type SessionRef } from '@/api/chat';

/** 输入框提交的内容：附件已上传，inContext 表示需要提取内容送入模型上下文。 */
export interface ChatInput {
  text: string;
  modelId?: number;
  files: { id: string; inContext: boolean }[];
}

/**
 * 以 AG-UI 提交一条新消息：必须带上服务器的完整公开历史与会话版本，否则会被判为冲突。
 * 返回的事件流可直接消费；关闭连接不会取消后台运行。
 */
export async function submitMessage(
  session: SessionRef,
  { text, modelId, files }: ChatInput,
  signal?: AbortSignal,
) {
  const thread = await agUiApi.thread(session.agent_id, session.id);
  const options: RunOptions = {
    expected_session_version: thread.version,
    model_id: modelId,
    artifact_ids: files.map((f) => f.id),
    context_artifact_ids: files.filter((f) => f.inContext).map((f) => f.id),
    publish_answer_artifact: false,
  };
  return agUiApi.run(
    session.agent_id,
    {
      threadId: session.id,
      runId: crypto.randomUUID(),
      state: {},
      tools: [],
      context: [],
      messages: [...thread.messages, { id: crypto.randomUUID(), role: 'user', content: text }],
      forwardedProps: options,
    },
    signal,
  );
}

/** 回答审批中断：同样需要完整公开历史，且不能带 forwardedProps。 */
export async function resumeRun(
  session: SessionRef,
  interruptId: string,
  decision: 'approve' | 'reject',
) {
  const thread = await agUiApi.thread(session.agent_id, session.id);
  return agUiApi.run(session.agent_id, {
    threadId: session.id,
    runId: crypto.randomUUID(),
    state: {},
    tools: [],
    context: [],
    messages: thread.messages,
    resume: [{ interruptId, status: 'resolved', payload: { decision } }],
  });
}
