import { AlertCircle } from 'lucide-react';
import type { ReactNode } from 'react';
import { terminalStates, type FileRef, type RunSummary } from '@/api/chat';
import type { SpaceRunSummary } from '@/api/spaces';
import { Alert, AlertDescription, AlertTitle } from '@/components/ui/alert';
import { FileChips } from '@/features/agent-runtime/FileChip';
import { failureDisplay } from '@/features/agent-runtime/labels';
import { Markdown } from '@/features/agent-runtime/Markdown';
import { PinnedTaskList } from '@/features/agent-runtime/PinnedTaskList';
import {
  applyRunState,
  emptyReply,
  mergeTaskList,
  type Reply as ChatReply,
} from '@/features/agent-runtime/reply';
import { RunProcess } from '@/features/agent-runtime/RunProcess';
import { ThinkingIndicator } from '@/features/agent-runtime/ThinkingIndicator';

export interface SpaceLiveRunSnapshot {
  reply: ChatReply;
  settled: boolean;
}

export interface SpaceReplyFallback {
  runId?: string;
  run?: RunSummary | null;
  initialStartedAt?: number;
}

function resolveInitialStartedAt(
  runSummary?: SpaceRunSummary,
  run?: RunSummary | null,
  explicit?: number,
): number | undefined {
  if (explicit !== undefined) return explicit;
  const raw =
    runSummary?.started_at ?? run?.started_at ?? runSummary?.created_at ?? run?.created_at;
  if (!raw) return undefined;
  const ms = Date.parse(raw);
  return Number.isFinite(ms) ? ms : undefined;
}

/** 合并服务端运行摘要、实时 AG-UI 流与可选运行详情，产出统一渲染所需的 Reply。 */
export function resolveEffectiveSpaceReply(
  runSummary: SpaceRunSummary | undefined,
  liveEntry: SpaceLiveRunSnapshot | undefined,
  fallbackReply?: SpaceReplyFallback,
): ChatReply {
  const runId = fallbackReply?.runId ?? runSummary?.run_id ?? fallbackReply?.run?.id ?? '';
  const run = fallbackReply?.run ?? null;
  const base = liveEntry?.reply ?? emptyReply(runId);
  const liveHasProgress =
    Boolean(liveEntry) && (base.cursor > 0 || base.state !== 'queued' || liveEntry!.settled);
  const initialStartedAt = resolveInitialStartedAt(
    runSummary,
    run,
    fallbackReply?.initialStartedAt,
  );
  const summaryElapsedMs = runSummary?.elapsed_ms ?? undefined;

  if (!run) {
    if (liveHasProgress) {
      const syncTerminalFromSummary = Boolean(
        runSummary && terminalStates.has(runSummary.state) && !terminalStates.has(base.state),
      );
      return {
        ...base,
        state: syncTerminalFromSummary ? runSummary!.state : base.state,
        failureCode: syncTerminalFromSummary
          ? (runSummary!.failure_code ?? base.failureCode)
          : (base.failureCode ?? runSummary?.failure_code ?? null),
        interruptKind: base.interruptKind ?? runSummary?.interrupt_kind ?? null,
        taskList: mergeTaskList(base.taskList, runSummary?.task_list),
        startedAt: base.startedAt ?? initialStartedAt,
        elapsedMs: syncTerminalFromSummary
          ? (summaryElapsedMs ?? base.elapsedMs)
          : (base.elapsedMs ?? summaryElapsedMs),
      };
    }
    return {
      ...base,
      state: runSummary?.state ?? base.state,
      failureCode: base.failureCode ?? runSummary?.failure_code ?? null,
      interruptKind: base.interruptKind ?? runSummary?.interrupt_kind ?? null,
      taskList: mergeTaskList(base.taskList, runSummary?.task_list),
      startedAt: base.startedAt ?? initialStartedAt,
      elapsedMs: base.elapsedMs ?? summaryElapsedMs,
    };
  }

  if (liveHasProgress && !terminalStates.has(run.state)) {
    return {
      ...base,
      failureCode: base.failureCode ?? run.failure_code ?? null,
      taskList: mergeTaskList(base.taskList, run.task_list, runSummary?.task_list),
      startedAt: base.startedAt ?? initialStartedAt,
      elapsedMs: base.elapsedMs ?? summaryElapsedMs,
    };
  }

  const merged = applyRunState(base, run);
  return {
    ...merged,
    taskList: mergeTaskList(run.task_list, base.taskList, runSummary?.task_list),
    startedAt: merged.startedAt ?? initialStartedAt,
    elapsedMs: merged.elapsedMs ?? summaryElapsedMs,
  };
}

export function resolveSpaceRunFailure(
  runSummary: SpaceRunSummary | undefined,
  effectiveReply: ChatReply,
  failureCodeOverride?: string | null,
): { title: string; detail?: string } {
  const failureCode = failureCodeOverride ?? effectiveReply.failureCode;
  const backendFailureMessage = runSummary?.failure_message?.trim() || undefined;
  if (backendFailureMessage) {
    return {
      title: backendFailureMessage,
      detail:
        effectiveReply.failureMessage &&
        effectiveReply.failureMessage !== backendFailureMessage &&
        effectiveReply.failureMessage !== failureCode
          ? effectiveReply.failureMessage
          : undefined,
    };
  }
  return failureDisplay(failureCode, effectiveReply.failureMessage);
}

export interface SpaceRunReplyBodyProps {
  reply: ChatReply;
  runProcessKey?: string;
  answerText: string;
  isRunning: boolean;
  isQueued: boolean;
  showQueued: boolean;
  showThinking: boolean;
  isFailed: boolean;
  failure: { title: string; detail?: string };
  queuedBanner?: ReactNode;
  wrapMarkdown?: boolean;
  artifacts?: FileRef[];
}

/** 协作群运行回复体（群聊实时条目与右侧任务详情页共用）。 */
export function SpaceRunReplyBody({
  reply,
  runProcessKey,
  answerText,
  isRunning,
  isQueued,
  showQueued,
  showThinking,
  isFailed,
  failure,
  queuedBanner,
  wrapMarkdown = false,
  artifacts,
}: SpaceRunReplyBodyProps) {
  const hasTaskList = Boolean(reply.taskList?.items?.length);
  const streaming = isRunning && !isQueued;

  return (
    <>
      {hasTaskList && reply.taskList && (
        <PinnedTaskList taskList={reply.taskList} defaultOpen className="mx-0 mb-0" />
      )}

      <RunProcess key={runProcessKey} reply={reply} />

      {showQueued && queuedBanner}

      {showThinking && <ThinkingIndicator startedAt={reply.startedAt} />}

      {answerText &&
        (wrapMarkdown ? (
          <div className="min-w-0 rounded-xl border border-border bg-[var(--nw-surface-muted)]/75 px-4 py-3">
            <Markdown content={answerText} streaming={streaming} />
          </div>
        ) : (
          <Markdown content={answerText} streaming={streaming} />
        ))}

      {isFailed && (
        <Alert
          variant="destructive"
          className="border-[var(--nw-error-border)] bg-[var(--nw-error-bg)]"
        >
          <AlertCircle />
          <AlertTitle>{failure.title}</AlertTitle>
          {failure.detail && <AlertDescription>{failure.detail}</AlertDescription>}
        </Alert>
      )}

      {reply.state === 'cancelled' && <p className="text-xs text-muted-foreground">已停止生成</p>}

      {artifacts && artifacts.length > 0 && <FileChips files={artifacts} />}
    </>
  );
}
