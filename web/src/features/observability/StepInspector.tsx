import { useMemo, useState } from "react";
import { Alert, App as AntApp, Button, Modal, Space, Tabs, Tag, Tooltip } from "antd";
import {
  CheckCircle2,
  Copy,
  Download,
  ExternalLink,
  FlaskConical,
  GitBranch,
  KeyRound,
} from "lucide-react";
import { useNavigate } from "react-router-dom";
import type { MessageArtifact } from "@/lib/api";
import { copyText } from "@/lib/browser-compat";
import { elapsedLabel } from "@/lib/chat-format";
import {
  exportRunTrajectory,
  extractEvaluationSample,
  forkRunStep,
  type RunTrajectoryOut,
  type SpanOut,
  type TrajectoryEvalSampleOut,
} from "@/lib/observability-api";
import { runFailureMessage, runStateLabel, runStateTone, workspaceModeLabel } from "@/lib/run-labels";
import MessageFiles from "@/components/MessageFiles";
import { formatReplayClock } from "./replay-engine";

const SPAN_KIND_LABELS: Record<string, string> = {
  run: "运行根节点",
  model: "模型调用",
  tool: "工具调用",
  compaction: "上下文压缩",
  guard: "安全与循环防护",
  interrupt: "人工中断",
  subagent: "子代理委派",
};

function formatNumber(value: number | null | undefined): string {
  if (value === null || value === undefined || !Number.isFinite(value)) return "—";
  return value.toLocaleString("zh-CN");
}

function formatDuration(ms: number | null | undefined): string {
  if (ms === null || ms === undefined || !Number.isFinite(ms)) return "—";
  return elapsedLabel(ms);
}

function safeJson(value: unknown): string {
  try {
    return JSON.stringify(value, null, 2);
  } catch {
    return String(value);
  }
}

export default function StepInspector({
  trajectory,
  selectedSpan,
}: {
  trajectory: RunTrajectoryOut;
  selectedSpan: SpanOut | null;
}) {
  const { message } = AntApp.useApp();
  const navigate = useNavigate();

  const [forking, setForking] = useState(false);
  const [exporting, setExporting] = useState(false);
  const [extracting, setExtracting] = useState(false);
  const [evalSample, setEvalSample] = useState<TrajectoryEvalSampleOut | null>(null);
  const [evalModalOpen, setEvalModalOpen] = useState(false);

  const effectiveSpan = useMemo<SpanOut | null>(() => {
    if (selectedSpan) return selectedSpan;
    return trajectory.spans.find((s) => s.span_kind === "run" && s.run_id === trajectory.run.run_id)
      ?? trajectory.spans[0]
      ?? null;
  }, [selectedSpan, trajectory]);

  const inputTokens = effectiveSpan?.input_tokens ?? trajectory.run.input_tokens ?? 0;
  const cachedTokens = effectiveSpan?.cached_input_tokens ?? trajectory.run.cached_input_tokens ?? 0;
  const outputTokens = effectiveSpan?.output_tokens ?? trajectory.run.output_tokens ?? 0;
  const reasoningTokens = effectiveSpan?.reasoning_tokens ?? trajectory.run.reasoning_tokens ?? 0;
  const totalTokens = effectiveSpan?.total_tokens ?? trajectory.run.total_tokens ?? (inputTokens + outputTokens);
  const cacheHitRate = inputTokens > 0 ? Math.min(100, (cachedTokens / inputTokens) * 100) : 0;

  const contextWindow = trajectory.context_window;
  const contextUsagePct = contextWindow && contextWindow > 0
    ? Math.min(100, (Math.max(inputTokens, totalTokens) / contextWindow) * 100)
    : null;

  const linkedArtifacts = useMemo<MessageArtifact[]>(() => {
    const targetRunId = effectiveSpan?.run_id ?? trajectory.run.run_id;
    const all = [
      ...trajectory.artifacts,
      ...trajectory.subagents.flatMap((sub) => sub.artifacts),
    ];
    const filtered = all.filter((item) => item.run_id === targetRunId);
    const list = filtered.length > 0 ? filtered : trajectory.artifacts;
    return list.map((item) => ({
      artifact_id: item.artifact_id,
      filename: item.filename,
      media_type: item.media_type ?? undefined,
      byte_size: item.byte_size ?? undefined,
      available: item.available,
    }));
  }, [effectiveSpan, trajectory]);

  const matchingInterrupt = useMemo(() => {
    if (!effectiveSpan || effectiveSpan.span_kind !== "interrupt") return null;
    return trajectory.interrupts.find((item) => item.run_id === effectiveSpan.run_id) ?? trajectory.interrupts[0] ?? null;
  }, [effectiveSpan, trajectory.interrupts]);

  const canForkThisSpan = Boolean(trajectory.can_fork_run && effectiveSpan?.forkable);

  async function handleStepFork() {
    if (!effectiveSpan || !canForkThisSpan) return;
    setForking(true);
    try {
      const session = await forkRunStep(effectiveSpan.run_id, effectiveSpan.span_id);
      message.success("已从该步骤检查点创建新分支对话");
      navigate(`/chat/${session.id}`);
    } catch (err) {
      message.error(err instanceof Error ? err.message : "步骤分叉失败");
    } finally {
      setForking(false);
    }
  }

  async function handleExportJsonl() {
    if (!trajectory.can_export) return;
    setExporting(true);
    try {
      await exportRunTrajectory(trajectory.run.run_id, true);
      message.success("已开始下载脱敏 JSONL 轨迹");
    } catch (err) {
      message.error(err instanceof Error ? err.message : "导出轨迹失败");
    } finally {
      setExporting(false);
    }
  }

  async function handleExtractEval() {
    setExtracting(true);
    try {
      const sample = await extractEvaluationSample(trajectory.run.run_id);
      setEvalSample(sample);
      setEvalModalOpen(true);
    } catch (err) {
      message.error(err instanceof Error ? err.message : "提取评测样本失败");
    } finally {
      setExtracting(false);
    }
  }

  async function handleCopyJson(text: string, label = "已复制到剪贴板") {
    try {
      await copyText(text);
      message.success(label);
    } catch {
      message.error("复制失败，请手动选择复制");
    }
  }

  const isRootSpan = effectiveSpan?.span_kind === "run" && effectiveSpan.run_id === trajectory.run.run_id;
  const startRel = effectiveSpan ? Math.max(0, effectiveSpan.started_at_ms - trajectory.timeline_start_ms) : 0;
  const endRel = effectiveSpan?.ended_at_ms !== null && effectiveSpan?.ended_at_ms !== undefined
    ? Math.max(startRel, effectiveSpan.ended_at_ms - trajectory.timeline_start_ms)
    : null;

  const overviewTab = effectiveSpan ? (
    <div className="yp-obs-inspector-section">
      {effectiveSpan.failure_code && (
        <Alert
          type="error"
          showIcon
          message={effectiveSpan.failure_code}
          description={runFailureMessage(effectiveSpan.failure_code)}
        />
      )}

      <dl className="yp-obs-kv-grid">
        <div className="yp-obs-kv-item">
          <dt>状态</dt>
          <dd>
            <Tag color={runStateTone(effectiveSpan.status)} style={{ marginInlineEnd: 0 }}>
              {runStateLabel(effectiveSpan.status)}
            </Tag>
          </dd>
        </div>
        <div className="yp-obs-kv-item">
          <dt>类型</dt>
          <dd>{SPAN_KIND_LABELS[effectiveSpan.span_kind] ?? effectiveSpan.span_kind}</dd>
        </div>
        <div className="yp-obs-kv-item">
          <dt>耗时</dt>
          <dd className="yp-obs-mono">{formatDuration(effectiveSpan.duration_ms)}</dd>
        </div>
        <div className="yp-obs-kv-item">
          <dt>首字延迟 (TTFT)</dt>
          <dd className="yp-obs-mono">{formatDuration(effectiveSpan.ttft_ms)}</dd>
        </div>
        <div className="yp-obs-kv-item">
          <dt>时间区间</dt>
          <dd className="yp-obs-mono">
            {formatReplayClock(startRel)} → {endRel !== null ? formatReplayClock(endRel) : "运行中"}
          </dd>
        </div>
        {effectiveSpan.step_index !== null && (
          <div className="yp-obs-kv-item">
            <dt>步骤序号</dt>
            <dd className="yp-obs-mono">#{effectiveSpan.step_index}</dd>
          </div>
        )}
        {effectiveSpan.model_name && (
          <div className="yp-obs-kv-item is-wide">
            <dt>模型 / 供应商</dt>
            <dd>
              <span>{effectiveSpan.model_name}</span>
              {effectiveSpan.provider_id !== null && (
                <span className="yp-obs-muted"> (Provider #{effectiveSpan.provider_id})</span>
              )}
            </dd>
          </div>
        )}
        {effectiveSpan.call_kind && (
          <div className="yp-obs-kv-item">
            <dt>调用类别</dt>
            <dd><Tag style={{ marginInlineEnd: 0 }}>{effectiveSpan.call_kind}</Tag></dd>
          </div>
        )}
        <div className="yp-obs-kv-item is-wide">
          <dt>检查点 (Checkpoint)</dt>
          <dd>
            {effectiveSpan.checkpoint_id ? (
              <Space size={6} wrap>
                <Tag color={effectiveSpan.forkable ? "success" : "default"} icon={<KeyRound size={11} />}>
                  {effectiveSpan.forkable ? "可分叉检查点" : "已记录检查点"}
                </Tag>
                <span className="yp-obs-mono yp-obs-muted">{effectiveSpan.checkpoint_id.slice(0, 12)}</span>
              </Space>
            ) : (
              <span className="yp-obs-muted">无检查点</span>
            )}
          </dd>
        </div>
      </dl>

      {isRootSpan && (
        <div className="yp-obs-meta-card">
          <div className="yp-obs-meta-card-title">运行配置快照</div>
          <dl className="yp-obs-kv-grid">
            <div className="yp-obs-kv-item">
              <dt>工作区模式</dt>
              <dd>{workspaceModeLabel(trajectory.workspace_mode)}</dd>
            </div>
            <div className="yp-obs-kv-item">
              <dt>触发来源</dt>
              <dd>{trajectory.run.trigger_source}</dd>
            </div>
            {trajectory.agent_config_version !== null && (
              <div className="yp-obs-kv-item">
                <dt>配置版本</dt>
                <dd className="yp-obs-mono">v{trajectory.agent_config_version}</dd>
              </div>
            )}
            {trajectory.prompt_version !== null && (
              <div className="yp-obs-kv-item">
                <dt>提示词版本</dt>
                <dd className="yp-obs-mono">v{trajectory.prompt_version}</dd>
              </div>
            )}
          </dl>
        </div>
      )}
    </div>
  ) : (
    <div className="yp-obs-empty-inline">请选择左侧瀑布图中的任意 Span 查看详情</div>
  );

  const tokensTab = (
    <div className="yp-obs-inspector-section">
      <div className="yp-obs-token-grid">
        <div className="yp-obs-token-box">
          <span className="yp-obs-token-label">输入 Token</span>
          <strong className="yp-obs-token-val">{formatNumber(inputTokens)}</strong>
        </div>
        <div className="yp-obs-token-box">
          <span className="yp-obs-token-label">KV 缓存命中</span>
          <strong className="yp-obs-token-val">{formatNumber(cachedTokens)}</strong>
          <span className="yp-obs-token-sub">命中率 {cacheHitRate.toFixed(1)}%</span>
        </div>
        <div className="yp-obs-token-box">
          <span className="yp-obs-token-label">输出 Token</span>
          <strong className="yp-obs-token-val">{formatNumber(outputTokens)}</strong>
        </div>
        <div className="yp-obs-token-box">
          <span className="yp-obs-token-label">思考 Token</span>
          <strong className="yp-obs-token-val">{formatNumber(reasoningTokens)}</strong>
        </div>
      </div>

      <div className="yp-obs-meta-card">
        <div className="yp-obs-context-head">
          <span>上下文窗口占用</span>
          <span className="yp-obs-mono">
            {formatNumber(totalTokens)}
            {contextWindow ? ` / ${formatNumber(contextWindow)}` : " tokens"}
          </span>
        </div>
        <div className="yp-obs-meter-track" role="progressbar" aria-valuenow={Math.round(contextUsagePct ?? 0)} aria-valuemin={0} aria-valuemax={100}>
          <div
            className={`yp-obs-meter-fill${contextUsagePct !== null && contextUsagePct > 85 ? " is-danger" : contextUsagePct !== null && contextUsagePct > 65 ? " is-warning" : ""}`}
            style={{ width: `${contextUsagePct !== null ? Math.max(2, contextUsagePct) : 0}%` }}
          />
        </div>
        <div className="yp-obs-context-foot">
          <span>{contextUsagePct !== null ? `已使用 ${contextUsagePct.toFixed(1)}%` : "未配置上下文窗口上限"}</span>
          {trajectory.max_output_tokens !== null && (
            <span>最大输出 {formatNumber(trajectory.max_output_tokens)}</span>
          )}
        </div>
      </div>
    </div>
  );

  const payloadJson = useMemo(() => {
    if (matchingInterrupt) {
      return safeJson({
        interrupt_id: matchingInterrupt.id,
        kind: matchingInterrupt.kind,
        state: matchingInterrupt.state,
        payload: matchingInterrupt.payload,
        resolution: matchingInterrupt.resolution,
      });
    }
    if (effectiveSpan?.attributes && Object.keys(effectiveSpan.attributes).length > 0) {
      return safeJson(effectiveSpan.attributes);
    }
    return null;
  }, [effectiveSpan, matchingInterrupt]);

  const payloadTab = (
    <div className="yp-obs-inspector-section">
      {isRootSpan && trajectory.system_prompt_preview && (
        <div className="yp-obs-payload-block">
          <div className="yp-obs-payload-head">
            <span>系统提示词预览（脱敏）</span>
            <Button
              type="text"
              size="small"
              icon={<Copy size={13} />}
              onClick={() => void handleCopyJson(trajectory.system_prompt_preview || "")}
            >
              复制
            </Button>
          </div>
          <pre className="yp-obs-code-preview">{trajectory.system_prompt_preview}</pre>
        </div>
      )}

      {payloadJson ? (
        <div className="yp-obs-payload-block">
          <div className="yp-obs-payload-head">
            <span>脱敏属性 / 载荷</span>
            <Button
              type="text"
              size="small"
              icon={<Copy size={13} />}
              onClick={() => void handleCopyJson(payloadJson)}
            >
              复制 JSON
            </Button>
          </div>
          <pre className="yp-obs-code-preview">{payloadJson}</pre>
        </div>
      ) : (
        <div className="yp-obs-empty-inline">该 Span 无额外载荷属性</div>
      )}

      {linkedArtifacts.length > 0 && (
        <div className="yp-obs-payload-block">
          <div className="yp-obs-payload-head">
            <span>关联产物 ({linkedArtifacts.length})</span>
          </div>
          <MessageFiles files={linkedArtifacts} generated />
        </div>
      )}
    </div>
  );

  return (
    <aside className="yp-obs-pane yp-obs-inspector" aria-label="步骤检查器">
      <header className="yp-obs-pane-header">
        <div className="yp-obs-pane-title-row">
          <h2 className="yp-obs-pane-title" title={effectiveSpan?.name || "检查器"}>
            {effectiveSpan?.name || "步骤检查器"}
          </h2>
        </div>
        {effectiveSpan && (
          <div className="yp-obs-inspector-subtitle yp-obs-mono">
            span:{effectiveSpan.span_id.slice(0, 12)}
          </div>
        )}
      </header>

      <div className="yp-obs-inspector-actions">
        <Tooltip
          title={
            canForkThisSpan
              ? "从此步骤检查点分叉出一条新的独立对话分支"
              : !trajectory.can_fork_run
                ? "当前运行不支持分叉"
                : "仅带可分叉检查点的步骤支持从此处分叉"
          }
        >
          <Button
            size="small"
            type="primary"
            icon={<GitBranch size={13} />}
            disabled={!canForkThisSpan}
            loading={forking}
            onClick={() => void handleStepFork()}
          >
            从此处分叉
          </Button>
        </Tooltip>

        <Button
          size="small"
          icon={<Download size={13} />}
          disabled={!trajectory.can_export}
          loading={exporting}
          onClick={() => void handleExportJsonl()}
        >
          导出脱敏轨迹
        </Button>

        <Button
          size="small"
          icon={<FlaskConical size={13} />}
          loading={extracting}
          onClick={() => void handleExtractEval()}
        >
          转为评测样本
        </Button>
      </div>

      <div className="yp-obs-inspector-body">
        <Tabs
          size="small"
          items={[
            { key: "overview", label: "概览", children: overviewTab },
            { key: "tokens", label: "Token 与上下文", children: tokensTab },
            { key: "payload", label: "载荷与产物", children: payloadTab },
          ]}
        />
      </div>

      <Modal
        open={evalModalOpen}
        title="评测样本预览"
        onCancel={() => setEvalModalOpen(false)}
        footer={[
          <Button
            key="copy"
            icon={<Copy size={14} />}
            onClick={() => {
              if (evalSample) void handleCopyJson(safeJson(evalSample), "已复制评测样本 JSON");
            }}
          >
            复制 JSON
          </Button>,
          <Button
            key="studio"
            type="primary"
            icon={<ExternalLink size={14} />}
            onClick={() => {
              setEvalModalOpen(false);
              if (evalSample?.agent_id) {
                navigate(`/agents/${evalSample.agent_id}/studio`);
              } else {
                navigate("/agents");
              }
            }}
          >
            前往 Agent Studio
          </Button>,
        ]}
        width={640}
      >
        {evalSample && (
          <div className="yp-obs-eval-preview">
            <Alert
              type="success"
              showIcon
              icon={<CheckCircle2 size={16} />}
              message="已从该轨迹提取脱敏评测样本，可直接复制到 Agent Studio 评测集使用。"
            />
            <div className="yp-obs-eval-field">
              <div className="yp-obs-eval-label">问题 (question)</div>
              <pre className="yp-obs-code-preview">{evalSample.question}</pre>
            </div>
            {evalSample.reference_answer && (
              <div className="yp-obs-eval-field">
                <div className="yp-obs-eval-label">参考回答 (reference_answer)</div>
                <pre className="yp-obs-code-preview">{evalSample.reference_answer}</pre>
              </div>
            )}
            {evalSample.expected_contains && (
              <div className="yp-obs-eval-field">
                <div className="yp-obs-eval-label">期望包含关键词 (expected_contains)</div>
                <pre className="yp-obs-code-preview">{evalSample.expected_contains}</pre>
              </div>
            )}
          </div>
        )}
      </Modal>
    </aside>
  );
}
