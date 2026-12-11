import type { Event } from "@ag-ui/core";
import { ApiError, authorizedFetch, idempotencyKeyHeader, request, type AgentSession } from "./api";

export type TraceSummaryOut = {
  run_id: string;
  trace_id: string | null;
  session_id: string | null;
  session_title: string | null;
  agent_id: number | null;
  agent_name: string | null;
  display_name: string | null;
  parent_run_id: string | null;
  automation_id: string | null;
  trigger_source: string;
  state: string;
  failure_code: string | null;
  model_id: number | null;
  model_name: string | null;
  started_at: string | null;
  finished_at: string | null;
  duration_ms: number | null;
  ttft_ms: number | null;
  model_call_count: number;
  tool_call_count: number;
  subagent_count: number;
  input_tokens: number | null;
  output_tokens: number | null;
  cached_input_tokens: number | null;
  reasoning_tokens: number | null;
  total_tokens: number | null;
  has_interrupts: boolean;
  event_seq: number;
  create_time: string;
};

export type TraceListPageOut = {
  items: TraceSummaryOut[];
  total: number;
  page: number;
  page_size: number;
};

export type TraceListParams = {
  session_id?: string;
  agent_id?: number;
  model_id?: number;
  automation_id?: string;
  state?: string;
  trigger_source?: string;
  failure_code?: string;
  since?: string;
  until?: string;
  min_duration_ms?: number;
  include_subagents?: boolean;
  search?: string;
  page?: number;
  page_size?: number;
};

export type SpanKind = "run" | "model" | "tool" | "compaction" | "guard" | "interrupt" | "subagent" | (string & {});

export type SpanOut = {
  id: string;
  trace_id: string;
  span_id: string;
  parent_span_id: string | null;
  run_id: string;
  parent_run_id: string | null;
  span_kind: SpanKind;
  name: string;
  step_index: number | null;
  status: string;
  failure_code: string | null;
  started_at_ms: number;
  ended_at_ms: number | null;
  duration_ms: number | null;
  ttft_ms: number | null;
  model_id: number | null;
  provider_id: number | null;
  model_name: string | null;
  input_tokens: number | null;
  output_tokens: number | null;
  cached_input_tokens: number | null;
  reasoning_tokens: number | null;
  total_tokens: number | null;
  tool_call_id: string | null;
  call_kind: string | null;
  checkpoint_id: string | null;
  forkable: boolean;
  start_event_seq: number | null;
  end_event_seq: number | null;
  attributes: Record<string, unknown> | null;
};

export type TrajectoryFrameOut = {
  sequence: number;
  ts_ms: number;
  event: Event;
};

export type TrajectoryArtifactOut = {
  artifact_id: string;
  filename: string;
  media_type: string | null;
  byte_size: number | null;
  available: boolean;
  run_id: string;
};

export type SubagentTrajectoryOut = {
  run: TraceSummaryOut;
  frames: TrajectoryFrameOut[];
  artifacts: TrajectoryArtifactOut[];
};

export type TrajectoryInterruptOut = {
  id: string;
  run_id: string;
  kind: string;
  state: string;
  created_at: string;
  resolved_at: string | null;
  payload: Record<string, unknown>;
  resolution: Record<string, unknown> | null;
};

export type RunTrajectoryOut = {
  run: TraceSummaryOut;
  input_text: string | null;
  system_prompt_preview: string | null;
  agent_config_version: number | null;
  prompt_version: number | null;
  context_window: number | null;
  max_output_tokens: number | null;
  workspace_mode: string;
  timeline_start_ms: number;
  timeline_end_ms: number;
  spans: SpanOut[];
  frames: TrajectoryFrameOut[];
  subagents: SubagentTrajectoryOut[];
  interrupts: TrajectoryInterruptOut[];
  artifacts: TrajectoryArtifactOut[];
  can_export: boolean;
  can_fork_run: boolean;
};

export type TrajectoryEvalSampleOut = {
  agent_id: number | null;
  source_run_id: string;
  question: string;
  reference_answer: string | null;
  expected_contains: string | null;
};

export type ObservabilityDailyPoint = {
  date: string;
  total_runs: number;
  failed_runs: number;
  total_tokens: number;
  avg_duration_ms: number | null;
};

export type ObservabilityModelStat = {
  model_id: number | null;
  model_name: string;
  call_count: number;
  total_tokens: number;
  cached_input_tokens: number;
  avg_ttft_ms: number | null;
  avg_duration_ms: number | null;
  error_count: number;
};

export type ObservabilityToolStat = {
  tool_name: string;
  call_kind: string | null;
  total_calls: number;
  failed_calls: number;
  error_rate: number;
  avg_duration_ms: number | null;
};

export type ObservabilityFailureStat = {
  failure_code: string;
  count: number;
};

export type ObservabilityOverviewOut = {
  scope: "personal" | "global";
  window_days: number;
  total_runs: number;
  completed_runs: number;
  failed_runs: number;
  cancelled_runs: number;
  timed_out_runs: number;
  success_rate: number;
  avg_duration_ms: number | null;
  p50_duration_ms: number | null;
  p95_duration_ms: number | null;
  avg_ttft_ms: number | null;
  p95_ttft_ms: number | null;
  total_input_tokens: number;
  total_output_tokens: number;
  total_cached_input_tokens: number;
  total_reasoning_tokens: number;
  total_tokens: number;
  cache_hit_rate: number;
  total_tool_calls: number;
  failed_tool_calls: number;
  tool_error_rate: number;
  compaction_count: number;
  doom_loop_count: number;
  interrupt_count: number;
  daily_series: ObservabilityDailyPoint[];
  by_model: ObservabilityModelStat[];
  top_failing_tools: ObservabilityToolStat[];
  failure_breakdown: ObservabilityFailureStat[];
  otlp_enabled: boolean;
};

export function listObservabilityTraces(
  params?: TraceListParams,
  signal?: AbortSignal,
): Promise<TraceListPageOut> {
  const query = new URLSearchParams();
  if (params?.session_id) query.set("session_id", params.session_id);
  if (params?.agent_id !== undefined) query.set("agent_id", String(params.agent_id));
  if (params?.model_id !== undefined) query.set("model_id", String(params.model_id));
  if (params?.automation_id) query.set("automation_id", params.automation_id);
  if (params?.state) query.set("state", params.state);
  if (params?.trigger_source) query.set("trigger_source", params.trigger_source);
  if (params?.failure_code) query.set("failure_code", params.failure_code);
  if (params?.since) query.set("since", params.since);
  if (params?.until) query.set("until", params.until);
  if (params?.min_duration_ms !== undefined) query.set("min_duration_ms", String(params.min_duration_ms));
  if (params?.include_subagents !== undefined) query.set("include_subagents", String(params.include_subagents));
  if (params?.search?.trim()) query.set("search", params.search.trim());
  if (params?.page !== undefined) query.set("page", String(params.page));
  if (params?.page_size !== undefined) query.set("page_size", String(params.page_size));
  const qs = query.toString();
  return request<TraceListPageOut>(`/observability/traces${qs ? `?${qs}` : ""}`, { signal });
}

export function getRunTrajectory(
  runId: string,
  includeSubagents = true,
  signal?: AbortSignal,
): Promise<RunTrajectoryOut> {
  const qs = new URLSearchParams({ include_subagents: String(includeSubagents) }).toString();
  return request<RunTrajectoryOut>(
    `/observability/runs/${encodeURIComponent(runId)}/trajectory?${qs}`,
    { signal },
  );
}

function parseDownloadFilename(headerValue: string | null, fallback: string): string {
  if (!headerValue) return fallback;
  const utf8Match = headerValue.match(/filename\*=UTF-8''([^;]+)/i);
  if (utf8Match?.[1]) {
    try {
      return decodeURIComponent(utf8Match[1]);
    } catch {
      return utf8Match[1];
    }
  }
  const asciiMatch = headerValue.match(/filename="?([^";]+)"?/i);
  return asciiMatch?.[1] || fallback;
}

export async function exportRunTrajectory(runId: string, includeSubagents = true): Promise<void> {
  const qs = new URLSearchParams({ include_subagents: String(includeSubagents) }).toString();
  const response = await authorizedFetch(
    `/observability/runs/${encodeURIComponent(runId)}/trajectory/export?${qs}`,
  );
  if (!response.ok) {
    let detail = "导出轨迹失败";
    try {
      const data = (await response.json()) as { detail?: string; title?: string };
      detail = data.detail || data.title || detail;
    } catch {
      // keep default message
    }
    throw new ApiError(detail, response.status);
  }
  const blob = await response.blob();
  const filename = parseDownloadFilename(
    response.headers.get("Content-Disposition"),
    `trajectory-${runId}.jsonl`,
  );
  const url = URL.createObjectURL(blob);
  try {
    const anchor = document.createElement("a");
    anchor.href = url;
    anchor.download = filename;
    document.body.append(anchor);
    anchor.click();
    anchor.remove();
  } finally {
    window.setTimeout(() => URL.revokeObjectURL(url), 1000);
  }
}

export function forkRunStep(
  runId: string,
  spanId: string,
  idempotencyKey?: string,
): Promise<AgentSession> {
  return request<AgentSession>(
    `/observability/runs/${encodeURIComponent(runId)}/steps/${encodeURIComponent(spanId)}/fork`,
    {
      method: "POST",
      headers: idempotencyKeyHeader(idempotencyKey),
    },
  );
}

export function extractEvaluationSample(runId: string): Promise<TrajectoryEvalSampleOut> {
  return request<TrajectoryEvalSampleOut>(
    `/observability/runs/${encodeURIComponent(runId)}/to-evaluation-sample`,
    { method: "POST" },
  );
}

export function getObservabilityOverview(
  params: {
    scope: "personal" | "global";
    window_days?: number;
    agent_id?: number;
    model_id?: number;
  },
  signal?: AbortSignal,
): Promise<ObservabilityOverviewOut> {
  const query = new URLSearchParams({ scope: params.scope });
  if (params.window_days !== undefined) query.set("window_days", String(params.window_days));
  if (params.agent_id !== undefined) query.set("agent_id", String(params.agent_id));
  if (params.model_id !== undefined) query.set("model_id", String(params.model_id));
  return request<ObservabilityOverviewOut>(`/observability/overview?${query.toString()}`, { signal });
}
