import { lazy, Suspense, useEffect, useState } from "react";
import { App as AntApp, Button, Tooltip } from "antd";
import { CheckCircle2, CircleDashed, CircleHelp, Eye, ListChecks, PlugZap, Puzzle, Wrench, XCircle } from "lucide-react";
import { downloadArtifact, type MessageArtifact, type RunCall } from "@/lib/api";
import { elapsedLabel, serverTime } from "@/lib/chat-format";

const ArtifactPreview = lazy(() => import("./ArtifactPreview"));

const kinds = {
  mcp: { label: "MCP", Icon: PlugZap },
  skill: { label: "Skill", Icon: Puzzle },
  tool: { label: "Tool", Icon: Wrench },
  plan: { label: "规划", Icon: ListChecks },
};

const states = {
  running: { label: "执行中", Icon: CircleDashed },
  succeeded: { label: "成功", Icon: CheckCircle2 },
  failed: { label: "失败", Icon: XCircle },
  interrupted: { label: "结果未确认", Icon: CircleHelp },
};

let sharedNow = Date.now();
let sharedTimer: number | undefined;
const clockListeners = new Set<() => void>();

function subscribeClock(listener: () => void): () => void {
  clockListeners.add(listener);
  if (sharedTimer === undefined) {
    sharedNow = Date.now();
    sharedTimer = window.setInterval(() => {
      sharedNow = Date.now();
      clockListeners.forEach(fn => fn());
    }, 1000);
  }
  return () => {
    clockListeners.delete(listener);
    if (clockListeners.size === 0 && sharedTimer !== undefined) {
      window.clearInterval(sharedTimer);
      sharedTimer = undefined;
    }
  };
}

function useSharedSecondClock(enabled: boolean): number {
  const [now, setNow] = useState(sharedNow);
  useEffect(() => {
    if (!enabled) return;
    setNow(Date.now());
    return subscribeClock(() => setNow(sharedNow));
  }, [enabled]);
  return now;
}

export function RunCallRow({ call, startedAtMs, nowMs }: { call: RunCall; startedAtMs?: number; nowMs?: number }) {
  const { message } = AntApp.useApp();
  const [previewOpen, setPreviewOpen] = useState(false);
  const [downloading, setDownloading] = useState(false);
  const startMs = startedAtMs ?? (call.started_at ? serverTime(call.started_at) : Number.NaN);
  const running = call.status === "running" && Number.isFinite(startMs);
  const liveNow = useSharedSecondClock(running && nowMs === undefined);
  const now = nowMs ?? liveNow;
  const elapsed = call.elapsed_ms ?? (running ? Math.max(0, now - startMs) : null);
  const { label, Icon } = kinds[call.kind] || kinds.tool;
  const state = states[call.status] || states.interrupted;
  const primaryLabel = call.action_summary?.trim() || call.name;
  const showToolNameHint = Boolean(call.action_summary?.trim() && call.action_summary.trim() !== call.name);
  const hasPayloadDetails = Boolean(call.input_preview || call.output_preview || call.result_artifact_id);
  const hasFailureDetails = call.status === "failed" || call.status === "interrupted";

  const artifactFile: MessageArtifact | null = call.result_artifact_id
    ? {
        artifact_id: call.result_artifact_id,
        filename: `${call.name}-result.json`,
        available: true,
      }
    : null;

  async function handleDownloadArtifact() {
    if (!artifactFile || downloading) return;
    setDownloading(true);
    try {
      await downloadArtifact(artifactFile.artifact_id, artifactFile.filename);
    } catch (error) {
      message.error(error instanceof Error ? error.message : "下载结果文件失败，请重试");
    } finally {
      setDownloading(false);
    }
  }

  return (
    <div className={`run-call${call.status === "failed" ? " run-call-has-failure" : ""}`} data-call-id={call.call_id}>
      <Icon className="run-call-kind-icon" size={14} aria-hidden="true" />
      <span className="run-call-kind">{label}</span>
      <Tooltip title={showToolNameHint ? `工具：${call.name}` : undefined}>
        <span className="run-call-name">{primaryLabel}</span>
      </Tooltip>
      <span className="run-call-duration">{elapsed !== null && Number.isFinite(elapsed) ? elapsedLabel(elapsed) : "耗时未知"}</span>
      <Tooltip title={call.status === "interrupted" ? "未收到调用完成事件，无法确认执行结果" : undefined}>
        <span className={`run-call-result run-call-${call.status}`}>
          <state.Icon size={13} aria-hidden="true" />
          {state.label}
        </span>
      </Tooltip>
      {(hasFailureDetails || hasPayloadDetails) && (
        <details className="run-call-details">
          <summary>
            {call.status === "failed"
              ? "查看失败原因与详情"
              : call.status === "interrupted"
                ? "查看中断说明与详情"
                : "查看调用详情"}
          </summary>
          <div className="run-call-explanation">
            {hasFailureDetails && (
              <>
                <p>
                  {call.status === "failed"
                    ? call.failure_reason || "本次调用失败，历史记录未保存具体原因。"
                    : "未收到调用结束事件，无法确认执行结果。如涉及外部写入，请先核实结果再重新提交。"}
                </p>
                {call.status === "failed" && call.failure_code && (
                  <span className="run-call-error-code">错误码：{call.failure_code}</span>
                )}
              </>
            )}
            {call.input_preview && (
              <div className="run-call-io-block">
                <div className="run-call-io-label">
                  <span>调用参数（已脱敏）</span>
                  {call.input_truncated && <span className="run-call-io-truncated">已截断预览</span>}
                </div>
                <pre className="run-call-io-pre">{call.input_preview}</pre>
              </div>
            )}
            {call.output_preview && (
              <div className="run-call-io-block">
                <div className="run-call-io-label">
                  <span>执行返回（已脱敏）</span>
                  {call.output_truncated && <span className="run-call-io-truncated">已截断预览</span>}
                </div>
                <pre className="run-call-io-pre">{call.output_preview}</pre>
              </div>
            )}
            {artifactFile && (
              <div className="run-call-io-actions">
                <Button size="small" icon={<Eye size={13} />} onClick={() => setPreviewOpen(true)}>
                  预览完整结果文件
                </Button>
              </div>
            )}
          </div>
        </details>
      )}
      {previewOpen && artifactFile && (
        <Suspense fallback={null}>
          <ArtifactPreview
            file={artifactFile}
            downloading={downloading}
            onDownload={() => void handleDownloadArtifact()}
            onClose={() => setPreviewOpen(false)}
          />
        </Suspense>
      )}
    </div>
  );
}
