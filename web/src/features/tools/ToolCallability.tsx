import { Alert, Tag, Tooltip } from "antd";
import type { ToolCallability } from "@/lib/api";

export const callabilityNotice = "配置预检，实际调用前会重新核对权限。";
const sources: Record<string, string> = { agent: "Agent 覆盖", tool: "工具", connection: "连接", default: "默认", invalid_policy: "保守回退" };
const modes: Record<string, string> = { always: "每次审批", writes: "写入审批", never: "无需审批" };
const constraints: Record<string, string> = {
  untrusted_shared_tool: "共享写工具需审批",
  caller_requires_approval: "使用者要求审批",
  deployment_requires_approval: "部署强制审批",
};

export function callabilityText(value?: ToolCallability, includeMessage = true): string {
  if (!value) return "状态待核对";
  const policy = value.policy;
  return [
    includeMessage && value.message,
    value.action,
    policy && `${sources[policy.source] || policy.source} · ${modes[policy.mode] || policy.mode}`,
    ...(policy?.constraints || []).map(item => constraints[item] || item),
  ].filter(Boolean).join("；");
}

export function checkedTime(value?: string | null): string {
  return value ? new Date(value).toLocaleString("zh-CN", { hour12: false }) : "尚未核对";
}

export function ToolCallabilityTag({ value, checkedAt }: { value?: ToolCallability; checkedAt?: string }) {
  return <Tooltip trigger="click" title={`${callabilityText(value)}${checkedAt ? ` · ${checkedTime(checkedAt)}` : ""}`}>
    <Tag
      tabIndex={0}
      role="button"
      aria-label={`查看${value?.message || "工具状态"}详情`}
      onKeyDown={event => { if (event.key === "Enter" || event.key === " ") { event.preventDefault(); event.currentTarget.click(); } }}
      color={!value ? "default" : value.status === "blocked" ? "error" : value.status === "approval_required" ? "warning" : "success"}
    >
      {value?.message || "状态待核对"}
    </Tag>
  </Tooltip>;
}

export function ToolCallabilityNotice({ value, version, checkedAt }: {
  value?: ToolCallability; version: number; checkedAt?: string;
}) {
  return <Alert
    type={value?.status === "blocked" ? "warning" : "info"}
    showIcon
    message={`v${version} · ${value?.message || "状态待核对"}`}
    description={<div>{callabilityText(value, false)}{checkedAt ? ` · ${checkedTime(checkedAt)}` : ""}</div>}
  />;
}
