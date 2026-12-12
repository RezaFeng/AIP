import type { Event } from "@ag-ui/core";
import { downloadApiFile, idempotencyKeyHeader, request, type AgentSession } from "./api";
import type { components } from "./api-schema.generated";

type Schemas = components["schemas"];

export type RunTriggerSource = Schemas["RunTriggerSource"];
export type SpanStatus = Schemas["SpanStatus"];
export type SpanKind = "run" | "model" | "tool" | "compaction" | "guard" | "interrupt" | "subagent" | (string & {});

export type TraceSummary = Schemas["TraceSummaryOut"];
export type TraceListPage = Schemas["TraceListPageOut"];
export type SpanItem = Omit<Schemas["SpanOut"], "span_kind"> & { span_kind: SpanKind };
export type TrajectoryFrame = Omit<Schemas["TrajectoryFrameOut"], "event"> & { event: Event };
export type TrajectoryArtifact = Schemas["TrajectoryArtifactOut"];
export type TrajectoryInterrupt = Schemas["TrajectoryInterruptOut"];

export type SubagentTrajectory = Omit<Schemas["SubagentTrajectoryOut"], "frames" | "artifacts"> & {
  frames: TrajectoryFrame[];
  artifacts: TrajectoryArtifact[];
};

export type RunTrajectory = Omit<
  Schemas["RunTrajectoryOut"],
  "spans" | "frames" | "subagents" | "interrupts" | "artifacts"
> & {
  spans: SpanItem[];
  frames: TrajectoryFrame[];
  subagents: SubagentTrajectory[];
  interrupts: TrajectoryInterrupt[];
  artifacts: TrajectoryArtifact[];
};

export type TrajectoryEvalSample = Schemas["TrajectoryEvalSampleOut"];
export type DailyMetricPoint = Schemas["DailyMetricPointOut"];
export type ModelMetricRow = Schemas["ModelMetricRowOut"];
export type ToolMetricRow = Schemas["ToolMetricRowOut"];
export type FailureCount = Schemas["FailureCountOut"];

export type ObservabilityOverview = Omit<
  Schemas["ObservabilityOverviewOut"],
  "daily_series" | "by_model" | "top_failing_tools" | "failure_breakdown"
> & {
  daily_series: DailyMetricPoint[];
  by_model: ModelMetricRow[];
  top_failing_tools: ToolMetricRow[];
  failure_breakdown: FailureCount[];
};

export type TraceListFilters = {
  session_id?: string;
  agent_id?: number;
  model_id?: number;
  automation_id?: string;
  is_automation?: boolean;
  state?: string;
  trigger_source?: RunTriggerSource | "";
  failure_code?: string;
  since?: string;
  until?: string;
  min_duration_ms?: number;
  include_subagents?: boolean;
  search?: string;
  page?: number;
  page_size?: number;
};

export function listTraces(
  params?: TraceListFilters,
  signal?: AbortSignal,
): Promise<TraceListPage> {
  const query = new URLSearchParams();
  if (params?.session_id) query.set("session_id", params.session_id);
  if (params?.agent_id !== undefined) query.set("agent_id", String(params.agent_id));
  if (params?.model_id !== undefined) query.set("model_id", String(params.model_id));
  if (params?.automation_id) query.set("automation_id", params.automation_id);
  if (params?.is_automation !== undefined) query.set("is_automation", String(params.is_automation));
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
  return request<TraceListPage>(`/observability/traces${qs ? `?${qs}` : ""}`, { signal });
}

export function getRunTrajectory(
  runId: string,
  includeSubagents = true,
  signal?: AbortSignal,
): Promise<RunTrajectory> {
  const qs = new URLSearchParams({ include_subagents: String(includeSubagents) }).toString();
  return request<RunTrajectory>(
    `/observability/runs/${encodeURIComponent(runId)}/trajectory?${qs}`,
    { signal },
  );
}

export function exportTrajectoryJsonl(runId: string, includeSubagents = true): Promise<void> {
  const qs = new URLSearchParams({ include_subagents: String(includeSubagents) }).toString();
  return downloadApiFile(
    `/observability/runs/${encodeURIComponent(runId)}/trajectory/export?${qs}`,
    `trajectory-${runId}.jsonl`,
  );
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

export function extractEvaluationSample(runId: string): Promise<TrajectoryEvalSample> {
  return request<TrajectoryEvalSample>(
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
): Promise<ObservabilityOverview> {
  const query = new URLSearchParams({ scope: params.scope });
  if (params.window_days !== undefined) query.set("window_days", String(params.window_days));
  if (params.agent_id !== undefined) query.set("agent_id", String(params.agent_id));
  if (params.model_id !== undefined) query.set("model_id", String(params.model_id));
  return request<ObservabilityOverview>(`/observability/overview?${query.toString()}`, { signal });
}
