import { modelAccessFailures } from "./model-failures";

export const RUN_STATE_LABELS: Record<string, string> = {
  queued: "排队中",
  running: "运行中",
  interrupted: "待确认",
  cancel_requested: "取消中",
  completed: "已完成",
  failed: "失败",
  cancelled: "已取消",
  timed_out: "已超时",
};

export const RUN_STATE_TONES: Record<string, string> = {
  queued: "default",
  running: "processing",
  interrupted: "warning",
  cancel_requested: "warning",
  completed: "success",
  failed: "error",
  cancelled: "default",
  timed_out: "error",
};

export const RUN_FAILURE_MESSAGES: Record<string, string> = {
  ...modelAccessFailures,
  agent_access_revoked: "此智能体已停用、删除或授权已撤销，运行已停止",
  attachment_unavailable: "本轮关联的上传文件不可读取，或当前模型不支持所选图片上下文",
  delegation_unavailable: "当前会话或委派目标不可用，子代理运行已终止",
  doom_loop_detected: "检测到工具重复循环调用或连续失败，运行已自动中止，请调整指令或思路后重试",
  tool_budget_exceeded: "工具调用次数达到当前限制，已停止本次回答",
  model_call_budget_exceeded: "模型调用次数达到当前限制，已停止本次回答",
  token_budget_exceeded: "上下文或 Token 用量达到上限，已停止本次回答",
  model_timeout: "模型响应超时，请稍后重试",
  tool_timeout: "工具执行超时，请缩小任务范围或重试",
  queue_timeout: "排队等待超时，当前执行器可能较忙，请稍后重试",
  lease_expired: "执行器心跳中断，运行已自动回收",
  interrupt_expired: "待确认中断已过期，运行已关闭",
  interrupt_cancelled: "你已取消本次待确认操作",
  checkpoint_mismatch: "运行检查点状态不一致，请发起新一轮对话",
  empty_response: "模型返回了空内容，请重试",
  upstream_error: "上游模型服务暂时异常，请稍后重试",
  runtime_error: "运行过程中发生异常，请稍后重试",
};

export function runStateLabel(state?: string | null, interruptKind?: string | null): string {
  if (!state) return "未知";
  if (state === "interrupted" && interruptKind === "delegation") return "等待子代理";
  return RUN_STATE_LABELS[state] ?? state;
}

export function runStateTone(state?: string | null): string {
  if (!state) return "default";
  return RUN_STATE_TONES[state] ?? "default";
}

export function runFailureMessage(code?: string | null): string | null {
  if (!code) return null;
  return RUN_FAILURE_MESSAGES[code] ?? `运行未完成（${code}）`;
}

export const TERMINAL_RUN_STATES = new Set(["completed", "failed", "cancelled", "timed_out"]);

export function isTerminalRunState(state?: string | null): boolean {
  return Boolean(state && TERMINAL_RUN_STATES.has(state));
}

export function isHumanInterruptWaiting(state?: string | null, interruptKind?: string | null): boolean {
  return state === "interrupted" && (interruptKind === "tool_approval" || interruptKind === "user_question");
}

export function workspaceModeLabel(mode?: string | null): string {
  if (mode === "readonly") return "只读调研";
  if (mode === "isolated") return "独立工作区";
  return "共享工作区";
}

export function triggerSourceLabel(source?: string | null): string {
  if (source === "delegation") return "主控委派";
  return "我";
}
