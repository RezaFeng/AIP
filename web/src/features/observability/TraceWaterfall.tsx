import { useMemo, useState } from "react";
import { Tooltip } from "antd";
import {
  Activity,
  Bot,
  ChevronDown,
  ChevronRight,
  GitBranch,
  Layers,
  PauseCircle,
  ShieldAlert,
  Sparkles,
  Wrench,
} from "lucide-react";
import { elapsedLabel } from "@/lib/chat-format";
import type { SpanOut } from "@/lib/observability-api";

type SpanTreeNode = {
  span: SpanOut;
  children: SpanTreeNode[];
  depth: number;
};

const SPAN_KIND_LABELS: Record<string, string> = {
  run: "运行",
  model: "模型",
  tool: "工具",
  compaction: "压缩",
  guard: "防护",
  interrupt: "中断",
  subagent: "子代理",
};

function renderSpanIcon(kind: string) {
  switch (kind) {
    case "model":
      return <Sparkles size={13} aria-hidden="true" />;
    case "tool":
      return <Wrench size={13} aria-hidden="true" />;
    case "subagent":
      return <Bot size={13} aria-hidden="true" />;
    case "compaction":
      return <Layers size={13} aria-hidden="true" />;
    case "guard":
      return <ShieldAlert size={13} aria-hidden="true" />;
    case "interrupt":
      return <PauseCircle size={13} aria-hidden="true" />;
    default:
      return <Activity size={13} aria-hidden="true" />;
  }
}

function buildSpanTree(spans: SpanOut[]): SpanTreeNode[] {
  const byId = new Map<string, SpanTreeNode>();
  const runRootByRunId = new Map<string, SpanTreeNode>();

  const sorted = [...spans].sort((a, b) => a.started_at_ms - b.started_at_ms || (a.step_index ?? 0) - (b.step_index ?? 0));
  for (const span of sorted) {
    const node: SpanTreeNode = { span, children: [], depth: 0 };
    byId.set(span.span_id, node);
    if (span.span_kind === "run" && !runRootByRunId.has(span.run_id)) {
      runRootByRunId.set(span.run_id, node);
    }
  }

  const roots: SpanTreeNode[] = [];
  for (const span of sorted) {
    const node = byId.get(span.span_id)!;
    let parent: SpanTreeNode | undefined;
    if (span.parent_span_id && span.parent_span_id !== span.span_id) {
      parent = byId.get(span.parent_span_id);
    }
    if (!parent && span.span_kind !== "run") {
      const sameRunRoot = runRootByRunId.get(span.run_id);
      if (sameRunRoot && sameRunRoot !== node) parent = sameRunRoot;
    }
    if (!parent && span.parent_run_id) {
      const parentRunRoot = runRootByRunId.get(span.parent_run_id);
      if (parentRunRoot && parentRunRoot !== node) parent = parentRunRoot;
    }
    if (parent) {
      parent.children.push(node);
    } else {
      roots.push(node);
    }
  }

  function assignDepth(list: SpanTreeNode[], depth: number) {
    for (const item of list) {
      item.depth = depth;
      assignDepth(item.children, depth + 1);
    }
  }
  assignDepth(roots, 0);
  return roots;
}

function flattenTree(nodes: SpanTreeNode[], collapsed: Set<string>): SpanTreeNode[] {
  const result: SpanTreeNode[] = [];
  const visit = (list: SpanTreeNode[]) => {
    for (const node of list) {
      result.push(node);
      if (node.children.length > 0 && !collapsed.has(node.span.span_id)) {
        visit(node.children);
      }
    }
  };
  visit(nodes);
  return result;
}

function formatDurationShort(ms: number | null): string {
  if (ms === null || !Number.isFinite(ms)) return "—";
  if (ms < 1000) return `${Math.max(0, Math.round(ms))}ms`;
  return elapsedLabel(ms);
}

export default function TraceWaterfall({
  spans,
  timelineStartMs,
  timelineEndMs,
  currentRelMs,
  selectedSpanId,
  activeSpanIds,
  onSelectSpan,
}: {
  spans: SpanOut[];
  timelineStartMs: number;
  timelineEndMs: number;
  currentRelMs: number;
  selectedSpanId: string | null;
  activeSpanIds: string[];
  onSelectSpan: (span: SpanOut) => void;
}) {
  const [collapsed, setCollapsed] = useState<Set<string>>(() => new Set());
  const durationMs = Math.max(1, timelineEndMs - timelineStartMs);
  const playheadPct = Math.min(100, Math.max(0, (currentRelMs / durationMs) * 100));

  const activeSet = useMemo(() => new Set(activeSpanIds), [activeSpanIds]);
  const tree = useMemo(() => buildSpanTree(spans), [spans]);
  const rows = useMemo(() => flattenTree(tree, collapsed), [tree, collapsed]);

  function toggleCollapse(spanId: string) {
    setCollapsed((prev) => {
      const next = new Set(prev);
      if (next.has(spanId)) next.delete(spanId);
      else next.add(spanId);
      return next;
    });
  }

  return (
    <section className="yp-obs-pane yp-obs-waterfall" aria-label="执行链路瀑布图">
      <header className="yp-obs-pane-header">
        <div className="yp-obs-pane-title-row">
          <h2 className="yp-obs-pane-title">链路瀑布图</h2>
          <span className="yp-obs-pane-count">{spans.length} 个 Span</span>
        </div>
        <div className="yp-obs-waterfall-legend" aria-hidden="true">
          <span className="yp-obs-legend-item"><i className="yp-obs-legend-dot is-model" />模型</span>
          <span className="yp-obs-legend-item"><i className="yp-obs-legend-dot is-tool" />工具</span>
          <span className="yp-obs-legend-item"><i className="yp-obs-legend-dot is-subagent" />子代理</span>
          <span className="yp-obs-legend-item"><i className="yp-obs-legend-dot is-error" />异常</span>
        </div>
      </header>

      <div className="yp-obs-waterfall-axis" aria-hidden="true">
        <div className="yp-obs-waterfall-axis-label">步骤 / Span</div>
        <div className="yp-obs-waterfall-axis-ticks">
          <span>0s</span>
          <span>{formatDurationShort(durationMs * 0.5)}</span>
          <span>{formatDurationShort(durationMs)}</span>
        </div>
      </div>

      <div className="yp-obs-waterfall-body" role="tree" aria-label="Span 树">
        {rows.length === 0 ? (
          <div className="yp-obs-empty-inline">暂无 Span 记录</div>
        ) : (
          rows.map((node) => {
            const { span, children, depth } = node;
            const isSelected = selectedSpanId === span.span_id;
            const isActive = activeSet.has(span.span_id);
            const isFailed = span.status === "failed" || span.status === "error" || Boolean(span.failure_code);
            const startOffset = Math.max(0, span.started_at_ms - timelineStartMs);
            const endOffset = span.ended_at_ms !== null && Number.isFinite(span.ended_at_ms)
              ? Math.max(startOffset, span.ended_at_ms - timelineStartMs)
              : Math.min(durationMs, startOffset + (span.duration_ms ?? 0));
            const leftPct = Math.min(99, (startOffset / durationMs) * 100);
            const widthPct = Math.max(1.2, Math.min(100 - leftPct, ((endOffset - startOffset) / durationMs) * 100));
            const kindClass = isFailed ? "is-error" : `is-${span.span_kind}`;
            const kindLabel = SPAN_KIND_LABELS[span.span_kind] ?? span.span_kind;
            const isCollapsed = collapsed.has(span.span_id);

            return (
              <div
                key={span.span_id}
                role="treeitem"
                aria-selected={isSelected}
                aria-expanded={children.length > 0 ? !isCollapsed : undefined}
                tabIndex={0}
                className={`yp-obs-wf-row${isSelected ? " is-selected" : ""}${isActive ? " is-active" : ""}${isFailed ? " is-failed" : ""}`}
                onClick={() => onSelectSpan(span)}
                onKeyDown={(event) => {
                  if (event.key === "Enter" || event.key === " ") {
                    event.preventDefault();
                    onSelectSpan(span);
                  }
                }}
              >
                <div className="yp-obs-wf-label" style={{ paddingLeft: `${8 + depth * 14}px` }}>
                  {children.length > 0 ? (
                    <button
                      type="button"
                      className="yp-obs-wf-toggle"
                      aria-label={isCollapsed ? "展开子 Span" : "折叠子 Span"}
                      onClick={(event) => {
                        event.stopPropagation();
                        toggleCollapse(span.span_id);
                      }}
                    >
                      {isCollapsed ? <ChevronRight size={13} /> : <ChevronDown size={13} />}
                    </button>
                  ) : (
                    <span className="yp-obs-wf-toggle-spacer" />
                  )}
                  <span className={`yp-obs-wf-kind-icon ${kindClass}`} title={kindLabel}>
                    {renderSpanIcon(span.span_kind)}
                  </span>
                  <span className="yp-obs-wf-name" title={`${span.name} (${kindLabel})`}>
                    {span.name}
                  </span>
                  {span.forkable && (
                    <Tooltip title="存在检查点，支持从此处分叉">
                      <span className="yp-obs-wf-fork-badge" aria-label="可分叉检查点">
                        <GitBranch size={11} />
                      </span>
                    </Tooltip>
                  )}
                </div>

                <div className="yp-obs-wf-track">
                  <div
                    className="yp-obs-wf-playhead"
                    style={{ left: `${playheadPct}%` }}
                    aria-hidden="true"
                  />
                  <div
                    className={`yp-obs-wf-bar ${kindClass}`}
                    style={{ left: `${leftPct}%`, width: `${widthPct}%` }}
                    title={`${span.name} · ${formatDurationShort(span.duration_ms)}`}
                  />
                  <span className="yp-obs-wf-dur">{formatDurationShort(span.duration_ms)}</span>
                </div>
              </div>
            );
          })
        )}
      </div>
    </section>
  );
}
