import { useCallback, useEffect, useMemo, useRef, useState } from "react";
import { Alert, Button, Empty, Skeleton, Switch, Tag, Tooltip } from "antd";
import {
  ArrowLeft,
  Bot,
  ExternalLink,
  MessageSquareText,
  Pause,
  PauseCircle,
  Play,
  SkipBack,
  SkipForward,
  Sparkles,
  UserRound,
} from "lucide-react";
import { useNavigate, useParams } from "react-router-dom";
import type { MessageArtifact } from "@/lib/api";
import { getRunTrajectory, type RunTrajectory, type SpanItem } from "@/lib/observability-api";
import { runFailureMessage, runStateLabel, runStateTone } from "@/lib/run-labels";
import { MessageContent } from "@/components/MessageContent";
import MessageFiles from "@/components/MessageFiles";
import RunActivity from "@/components/RunActivity";
import { usePageLocation } from "@/layout/page-location";
import {
  interruptKindLabel,
  interruptStateMeta,
  isRootSpanKind,
  toMessageArtifact,
} from "./observability-format";
import {
  buildReplayIndex,
  formatReplayClock,
  nextStep,
  prevStep,
  projectReplayAt,
  seekToSpan,
  skipIdleGap,
  type ReplayIndex,
} from "./replay-engine";
import StepInspector from "./StepInspector";
import TraceWaterfall from "./TraceWaterfall";
import "@/styles/observability.css";

const SPEEDS = [0.5, 1, 2, 4] as const;

function isEditableTarget(target: EventTarget | null): boolean {
  if (!(target instanceof HTMLElement)) return false;
  const tag = target.tagName.toLowerCase();
  if (tag === "input" || tag === "textarea" || tag === "select") return true;
  return target.isContentEditable;
}

export default function RunReplayView() {
  const { runId } = useParams<{ runId: string }>();
  const navigate = useNavigate();

  const [trajectory, setTrajectory] = useState<RunTrajectory | null>(null);
  const [loading, setLoading] = useState(true);
  const [error, setError] = useState<string | null>(null);

  const [relMs, setRelMs] = useState(0);
  const [playing, setPlaying] = useState(false);
  const [speed, setSpeed] = useState<number>(1);
  const [skipIdleGaps, setSkipIdleGaps] = useState(true);
  const [selectedSpanId, setSelectedSpanId] = useState<string | null>(null);

  const relMsRef = useRef(0);
  const playingRef = useRef(false);
  const speedRef = useRef(speed);
  const skipIdleGapsRef = useRef(skipIdleGaps);
  const indexRef = useRef<ReplayIndex | null>(null);

  speedRef.current = speed;
  skipIdleGapsRef.current = skipIdleGaps;

  usePageLocation({
    title: trajectory?.run.display_name || trajectory?.run.session_title || (runId ? `回放 ${runId.slice(0, 8)}` : "运行回放"),
  });

  useEffect(() => {
    if (!runId) {
      setError("缺少运行 ID");
      setLoading(false);
      return;
    }
    const controller = new AbortController();
    setLoading(true);
    setError(null);
    playingRef.current = false;
    setPlaying(false);

    getRunTrajectory(runId, true, controller.signal)
      .then((data) => {
        if (controller.signal.aborted) return;
        setTrajectory(data);
      })
      .catch((err) => {
        if (!controller.signal.aborted) {
          setError(err instanceof Error ? err.message : "加载运行轨迹失败");
        }
      })
      .finally(() => {
        if (!controller.signal.aborted) setLoading(false);
      });

    return () => controller.abort();
  }, [runId]);

  const index = useMemo(() => (trajectory ? buildReplayIndex(trajectory) : null), [trajectory]);
  indexRef.current = index;

  useEffect(() => {
    if (!index) return;
    playingRef.current = false;
    setPlaying(false);
    relMsRef.current = index.durationMs;
    setRelMs(index.durationMs);
    const rootSpan = index.trajectory.spans.find(
      (s) => isRootSpanKind(s.span_kind) && s.run_id === index.trajectory.run.run_id,
    ) ?? index.trajectory.spans[0];
    setSelectedSpanId(rootSpan?.span_id ?? null);
  }, [index]);

  const projection = useMemo(() => {
    if (!index) return null;
    return projectReplayAt(index, relMs);
  }, [index, relMs]);

  const selectedSpan = useMemo<SpanItem | null>(() => {
    if (!index || !selectedSpanId) return null;
    return index.spansById.get(selectedSpanId) ?? null;
  }, [index, selectedSpanId]);

  const seekTo = useCallback((nextRel: number) => {
    playingRef.current = false;
    setPlaying(false);
    relMsRef.current = nextRel;
    setRelMs(nextRel);
  }, []);

  const handleTogglePlay = useCallback(() => {
    const idx = indexRef.current;
    if (!idx) return;
    if (playingRef.current) {
      playingRef.current = false;
      setPlaying(false);
      return;
    }
    if (relMsRef.current >= idx.durationMs) {
      relMsRef.current = 0;
      setRelMs(0);
    }
    playingRef.current = true;
    setPlaying(true);
  }, []);

  const handleStepForward = useCallback(() => {
    const idx = indexRef.current;
    if (!idx) return;
    seekTo(nextStep(idx, relMsRef.current));
  }, [seekTo]);

  const handleStepBack = useCallback(() => {
    const idx = indexRef.current;
    if (!idx) return;
    seekTo(prevStep(idx, relMsRef.current));
  }, [seekTo]);

  const handleSelectSpan = useCallback(
    (span: SpanItem) => {
      setSelectedSpanId(span.span_id);
      const idx = indexRef.current;
      if (!idx) return;
      seekTo(seekToSpan(idx, span.span_id));
    },
    [seekTo],
  );

  // Playback loop driven by requestAnimationFrame + relMsRef
  useEffect(() => {
    if (!playing || !index) return;
    if (relMsRef.current >= index.durationMs) {
      playingRef.current = false;
      setPlaying(false);
      return;
    }

    let rafId = 0;
    let lastTime = performance.now();

    const tick = (now: number) => {
      if (!playingRef.current) return;
      const dt = Math.min(100, Math.max(0, now - lastTime));
      lastTime = now;
      const virtualDelta = dt * speedRef.current;
      const nextRel = skipIdleGapsRef.current
        ? skipIdleGap(index, relMsRef.current, virtualDelta)
        : Math.min(index.durationMs, relMsRef.current + virtualDelta);

      relMsRef.current = nextRel;
      setRelMs(nextRel);

      if (nextRel >= index.durationMs) {
        playingRef.current = false;
        setPlaying(false);
        return;
      }
      rafId = window.requestAnimationFrame(tick);
    };

    rafId = window.requestAnimationFrame(tick);
    return () => {
      window.cancelAnimationFrame(rafId);
    };
  }, [playing, index]);

  // Stable keyboard shortcuts: Space, ArrowLeft, ArrowRight, 1 / 2 / 4
  useEffect(() => {
    function onKeyDown(event: KeyboardEvent) {
      if (isEditableTarget(event.target) || event.metaKey || event.ctrlKey || event.altKey) return;
      if (event.code === "Space") {
        event.preventDefault();
        handleTogglePlay();
      } else if (event.key === "ArrowLeft") {
        event.preventDefault();
        handleStepBack();
      } else if (event.key === "ArrowRight") {
        event.preventDefault();
        handleStepForward();
      } else if (event.key === "1") {
        setSpeed(1);
      } else if (event.key === "2") {
        setSpeed(2);
      } else if (event.key === "4") {
        setSpeed(4);
      }
    }
    window.addEventListener("keydown", onKeyDown);
    return () => window.removeEventListener("keydown", onKeyDown);
  }, [handleTogglePlay, handleStepBack, handleStepForward]);

  const mainArtifacts = useMemo<MessageArtifact[]>(() => {
    if (!projection) return [];
    return projection.visibleArtifacts.map(toMessageArtifact);
  }, [projection]);

  if (loading) {
    return (
      <div className="yp-obs-replay-shell">
        <div className="yp-obs-loading-box">
          <Skeleton active paragraph={{ rows: 8 }} />
        </div>
      </div>
    );
  }

  if (error || !trajectory || !index || !projection) {
    return (
      <div className="yp-obs-replay-shell">
        <div className="yp-obs-loading-box">
          <Alert
            type="error"
            showIcon
            message="无法加载运行轨迹"
            description={error || "未找到该运行的轨迹记录"}
            action={
              <Button size="small" onClick={() => navigate("/observability")}>
                返回运行观测
              </Button>
            }
          />
        </div>
      </div>
    );
  }

  const run = trajectory.run;
  const runTitle = run.display_name || run.session_title || run.agent_name || `Run ${run.run_id.slice(0, 8)}`;
  const isStageActive = playing && relMs < index.durationMs;

  return (
    <div className="yp-obs-replay-shell">
      {/* Top Transport Bar */}
      <header className="yp-obs-transport" aria-label="回放控制栏">
        <div className="yp-obs-transport-top">
          <div className="yp-obs-transport-identity">
            <Button
              size="small"
              type="text"
              icon={<ArrowLeft size={15} />}
              onClick={() => navigate("/observability")}
            >
              返回列表
            </Button>
            <h1 className="yp-obs-replay-title" title={runTitle}>{runTitle}</h1>
            <Tag color={runStateTone(run.state)} style={{ marginInlineEnd: 0 }}>
              {runStateLabel(run.state)}
            </Tag>
            {run.model_name && <Tag style={{ marginInlineEnd: 0 }}>{run.model_name}</Tag>}
          </div>

          <div className="yp-obs-transport-meta">
            {run.session_id && (
              <Button
                size="small"
                icon={<MessageSquareText size={13} />}
                onClick={() => navigate(`/chat/${encodeURIComponent(run.session_id!)}`)}
              >
                打开原对话
              </Button>
            )}
          </div>
        </div>

        <div className="yp-obs-transport-controls">
          <div className="yp-obs-transport-buttons">
            <Tooltip title="上一步 (←)">
              <Button
                size="small"
                icon={<SkipBack size={14} />}
                aria-label="上一步"
                disabled={relMs <= 0}
                onClick={handleStepBack}
              />
            </Tooltip>
            <Tooltip title={playing ? "暂停 (Space)" : "播放 (Space)"}>
              <Button
                size="small"
                type="primary"
                icon={playing ? <Pause size={14} /> : <Play size={14} />}
                aria-label={playing ? "暂停" : "播放"}
                onClick={handleTogglePlay}
              >
                {playing ? "暂停" : "播放"}
              </Button>
            </Tooltip>
            <Tooltip title="下一步 (→)">
              <Button
                size="small"
                icon={<SkipForward size={14} />}
                aria-label="下一步"
                disabled={relMs >= index.durationMs}
                onClick={handleStepForward}
              />
            </Tooltip>

            <div className="yp-obs-speed-group" role="group" aria-label="播放倍速">
              {SPEEDS.map((item) => (
                <button
                  key={item}
                  type="button"
                  className={`yp-obs-speed-btn${speed === item ? " is-active" : ""}`}
                  onClick={() => setSpeed(item)}
                >
                  {item}x
                </button>
              ))}
            </div>

            <label className="yp-obs-skip-toggle">
              <Switch size="small" checked={skipIdleGaps} onChange={setSkipIdleGaps} />
              <span>跳过空闲</span>
            </label>
          </div>

          <div className="yp-obs-scrubber-wrap">
            <div className="yp-obs-scrubber-track">
              <div className="yp-obs-scrubber-markers" aria-hidden="true">
                {index.markers.map((marker) => (
                  <span
                    key={marker.id}
                    className={`yp-obs-scrubber-marker is-${marker.kind}`}
                    style={{ left: `${marker.pct}%` }}
                    title={`${marker.label} (${formatReplayClock(marker.relMs)})`}
                  />
                ))}
              </div>
              <input
                type="range"
                className="yp-obs-scrubber-input"
                aria-label="回放时间轴进度"
                min={0}
                max={Math.max(1, index.durationMs)}
                step={1}
                value={Math.min(Math.max(0, Math.round(relMs)), Math.max(1, index.durationMs))}
                onChange={(event) => {
                  seekTo(Number(event.target.value));
                }}
              />
            </div>
            <div className="yp-obs-clock yp-obs-mono" aria-live="off">
              {formatReplayClock(relMs)} / {formatReplayClock(index.durationMs)}
            </div>
          </div>
        </div>
      </header>

      {/* 3-Pane Responsive Body */}
      <div className="yp-obs-workbench">
        <TraceWaterfall
          spans={trajectory.spans}
          timelineStartMs={index.timelineStartMs}
          timelineEndMs={index.timelineEndMs}
          currentRelMs={relMs}
          selectedSpanId={selectedSpanId}
          activeSpanIds={projection.activeSpanIds}
          onSelectSpan={handleSelectSpan}
        />

        <main className="yp-obs-pane yp-obs-stage" aria-label="同步回放舞台">
          <header className="yp-obs-pane-header">
            <div className="yp-obs-pane-title-row">
              <h2 className="yp-obs-pane-title">同步回放舞台</h2>
              <span className="yp-obs-pane-count yp-obs-mono">
                帧 {projection.appliedMainFrames} / {projection.totalMainFrames}
              </span>
            </div>
          </header>

          <div className="yp-obs-stage-body">
            {trajectory.input_text && (
              <div className="yp-obs-stage-user">
                <div className="yp-obs-stage-role">
                  <UserRound size={14} aria-hidden="true" />
                  <span>用户输入</span>
                </div>
                <div className="yp-obs-stage-user-text">{trajectory.input_text}</div>
              </div>
            )}

            <div className="yp-obs-stage-assistant">
              <div className="yp-obs-stage-role">
                <Sparkles size={14} aria-hidden="true" />
                <span>{run.agent_name || "主控智能体"}</span>
                <Tag color={runStateTone(projection.mainProcess.status === "succeeded" ? "completed" : projection.mainProcess.status)} style={{ marginInlineEnd: 0 }}>
                  {runStateLabel(projection.mainProcess.status === "succeeded" ? "completed" : projection.mainProcess.status)}
                </Tag>
              </div>

              {projection.appliedMainFrames === 0 && !projection.mainAnswer ? (
                <Empty image={Empty.PRESENTED_IMAGE_SIMPLE} description="拖动时间轴或点击播放开始回放执行过程" />
              ) : (
                <>
                  <RunActivity state={projection.mainProcess} active={isStageActive} nowMs={projection.cursorMs} defaultExpanded />
                  {projection.mainAnswer && (
                    <div className="yp-obs-stage-answer">
                      <MessageContent text={projection.mainAnswer} streaming={isStageActive} runId={run.run_id} />
                    </div>
                  )}
                </>
              )}

              {run.failure_code && relMs >= index.durationMs && (
                <Alert
                  type="error"
                  showIcon
                  message={run.failure_code}
                  description={runFailureMessage(run.failure_code)}
                />
              )}

              {mainArtifacts.length > 0 && <MessageFiles files={mainArtifacts} generated />}
            </div>

            {projection.activeInterrupts.length > 0 && (
              <div className="yp-obs-stage-interrupts">
                {projection.activeInterrupts.map((intr) => {
                  const stateMeta = interruptStateMeta(intr.state);
                  return (
                    <div key={intr.id} className="yp-obs-interrupt-card">
                      <div className="yp-obs-interrupt-head">
                        <PauseCircle size={14} aria-hidden="true" />
                        <strong>{interruptKindLabel(intr.kind)}</strong>
                        <Tag color={stateMeta.color} style={{ marginInlineEnd: 0 }}>
                          {stateMeta.label}
                        </Tag>
                      </div>
                      {intr.resolution && (
                        <div className="yp-obs-muted yp-obs-mono">
                          处理结果：{JSON.stringify(intr.resolution)}
                        </div>
                      )}
                    </div>
                  );
                })}
              </div>
            )}

            {projection.subagents.length > 0 && (
              <div className="yp-obs-stage-subagents" aria-label="子代理协作状态">
                <div className="yp-obs-subagents-heading">委派子代理 ({projection.subagents.length})</div>
                {projection.subagents.map((sub) => {
                  const subArtifacts = sub.artifacts.map(toMessageArtifact);
                  return (
                    <section key={sub.run.run_id} className={`yp-obs-subagent-card${sub.started ? "" : " is-pending"}`}>
                      <header className="yp-obs-subagent-head">
                        <div className="yp-obs-subagent-title">
                          <Bot size={14} aria-hidden="true" />
                          <strong>{sub.run.display_name || sub.run.agent_name || "子代理"}</strong>
                          <Tag
                            color={sub.started ? runStateTone(sub.process.status === "succeeded" ? "completed" : sub.process.status) : "default"}
                            style={{ marginInlineEnd: 0 }}
                          >
                            {sub.started
                              ? runStateLabel(sub.process.status === "succeeded" ? "completed" : sub.process.status)
                              : "尚未启动"}
                          </Tag>
                        </div>
                        <Button
                          size="small"
                          type="text"
                          icon={<ExternalLink size={13} />}
                          onClick={() => navigate(`/observability/runs/${encodeURIComponent(sub.run.run_id)}`)}
                        >
                          独立回放
                        </Button>
                      </header>
                      {sub.started && (
                        <div className="yp-obs-subagent-body">
                          <RunActivity state={sub.process} active={sub.active && playing} nowMs={projection.cursorMs} />
                          {sub.answer && (
                            <div className="yp-obs-subagent-answer">
                              <MessageContent text={sub.answer} streaming={sub.active && playing} runId={sub.run.run_id} />
                            </div>
                          )}
                          {subArtifacts.length > 0 && <MessageFiles files={subArtifacts} generated />}
                        </div>
                      )}
                    </section>
                  );
                })}
              </div>
            )}
          </div>
        </main>

        <StepInspector trajectory={trajectory} selectedSpan={selectedSpan} />
      </div>
    </div>
  );
}
