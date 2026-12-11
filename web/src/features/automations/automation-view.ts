import type { AutomationApprovalPolicy, AutomationPauseReason, AutomationState } from "@/lib/api";
import { serverTime } from "@/lib/chat-format";

export const AUTOMATION_STATE_META: Record<AutomationState, { label: string; color: string }> = {
  active: { label: "已开启", color: "success" },
  paused: { label: "已暂停", color: "warning" },
  completed: { label: "已结束", color: "default" },
};

export const PAUSE_REASON_LABELS: Record<AutomationPauseReason, string> = {
  manual: "已手动暂停",
  consecutive_failures: "连续失败自动熔断暂停",
  agent_deleted: "绑定智能体已删除",
  owner_inactive: "用户状态异常",
};

export const APPROVAL_POLICY_LABELS: Record<AutomationApprovalPolicy, string> = {
  wait_approval: "等待我审批（支持常驻放行）",
  deny_unapproved: "严格无人工模式（自动拦截未放行写操作）",
  auto_approve: "自动放行已绑定工具（全自动）",
};

export function formatAutomationTime(value?: string | null): string {
  if (!value) return "—";
  const ts = serverTime(value);
  return Number.isFinite(ts) ? new Date(ts).toLocaleString("zh-CN") : value;
}

export function makeIdempotencyKey(): string {
  if (typeof crypto !== "undefined" && typeof crypto.randomUUID === "function") {
    return crypto.randomUUID();
  }
  return `${Date.now().toString(36)}-${Math.random().toString(36).slice(2, 10)}`;
}
