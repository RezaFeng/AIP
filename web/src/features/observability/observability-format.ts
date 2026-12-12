import type { MessageArtifact } from "@/lib/api";
import { elapsedLabel, serverTime } from "@/lib/chat-format";
import type { RunTriggerSource, SpanStatus, TrajectoryArtifact } from "@/lib/observability-api";

export const SPAN_KIND_LABELS: Record<string, string> = {
  run: "运行",
  model: "模型调用",
  tool: "工具调用",
  compaction: "上下文压缩",
  guard: "安全与循环防护",
  interrupt: "人工中断",
  subagent: "子代理委派",
};

export const SPAN_STATUS_META: Record<SpanStatus, { label: string; color: string }> = {
  running: { label: "运行中", color: "processing" },
  ok: { label: "正常", color: "success" },
  error: { label: "异常", color: "error" },
  cancelled: { label: "已取消", color: "default" },
  interrupted: { label: "已中断", color: "warning" },
};

export const INTERRUPT_KIND_LABELS: Record<string, string> = {
  tool_approval: "工具审批中断",
  user_question: "用户提问中断",
  delegation: "子代理委派中断",
};

export const INTERRUPT_STATE_META: Record<string, { label: string; color: string }> = {
  pending: { label: "待处理", color: "warning" },
  resolved: { label: "已处理", color: "success" },
  cancelled: { label: "已取消", color: "default" },
  expired: { label: "已过期", color: "error" },
};

export const TRIGGER_SOURCE_LABELS: Record<RunTriggerSource, string> = {
  user: "对话发起",
  delegation: "子代理委派",
  user_direct: "直聊子代理",
};

export function isRootSpanKind(kind: string): boolean {
  return kind === "run" || kind === "subagent";
}

export function spanStatusMeta(status: string): { label: string; color: string } {
  return SPAN_STATUS_META[status as SpanStatus] ?? { label: status, color: "default" };
}

export function interruptKindLabel(kind: string): string {
  return INTERRUPT_KIND_LABELS[kind] ?? kind;
}

export function interruptStateMeta(state: string): { label: string; color: string } {
  return INTERRUPT_STATE_META[state] ?? { label: state, color: "default" };
}

export function formatDuration(ms: number | null | undefined): string {
  if (ms === null || ms === undefined || !Number.isFinite(ms)) return "—";
  if (ms < 1000) return `${Math.max(0, Math.round(ms))}ms`;
  return elapsedLabel(ms);
}

export function formatCompactNumber(value: number | null | undefined): string {
  if (value === null || value === undefined || !Number.isFinite(value)) return "—";
  if (value >= 1_000_000) return `${(value / 1_000_000).toFixed(2)}M`;
  if (value >= 1_000) return `${(value / 1_000).toFixed(1)}K`;
  return String(Math.round(value));
}

export function formatCount(value: number | null | undefined): string {
  if (value === null || value === undefined || !Number.isFinite(value)) return "—";
  return value.toLocaleString("zh-CN");
}

export function formatPct(rate: number | null | undefined): string {
  if (rate === null || rate === undefined || !Number.isFinite(rate)) return "—";
  const pct = rate <= 1 ? rate * 100 : rate;
  return `${pct.toFixed(1)}%`;
}

export function formatDateTime(value: string | null | undefined): string {
  if (!value) return "—";
  const ts = serverTime(value);
  if (!Number.isFinite(ts)) return value;
  return new Date(ts).toLocaleString("zh-CN", {
    month: "2-digit",
    day: "2-digit",
    hour: "2-digit",
    minute: "2-digit",
    second: "2-digit",
    hour12: false,
  });
}

export function toMessageArtifact(item: TrajectoryArtifact): MessageArtifact {
  return {
    artifact_id: item.artifact_id,
    filename: item.filename,
    media_type: item.media_type ?? undefined,
    byte_size: item.byte_size ?? undefined,
    available: true,
    visibility: item.visibility,
    tool_result: (item.tool_result ?? null) as MessageArtifact["tool_result"],
    producer_name: item.producer_name ?? null,
    producer_run_id: item.run_id,
  };
}
