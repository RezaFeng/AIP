import { EventType } from '@ag-ui/core';
import { spring, useShouldReduceMotion, useTempoTransition } from '@animate-ui/react/utils/motion';
import {
  AssistantRuntimeProvider,
  useAui,
  useAuiState,
  useExternalStoreRuntime,
} from '@assistant-ui/react';
import { useQuery } from '@tanstack/react-query';
import { AlertCircle, ArrowLeft, Paperclip } from 'lucide-react';
import { AnimatePresence, motion } from 'motion/react';
import {
  createContext,
  useCallback,
  useContext,
  useEffect,
  useMemo,
  useRef,
  useState,
  type ChangeEvent,
} from 'react';
import { toast } from 'sonner';
import {
  runApi,
  sessionApi,
  terminalStates,
  type FileRef,
  type InterruptKind,
  type RunState,
  type RunStream,
  type RunStreamEvent,
  type SubagentThreadTurn,
} from '@/api/chat';
import { ApiError } from '@/api/client';
import { Thread, type ThreadComponents } from '@/components/assistant-ui/elements/thread.aui';
import { TooltipIconButton } from '@/components/assistant-ui/elements/tooltip-icon-button';
import { Alert, AlertTitle } from '@/components/ui/alert';
import { Badge } from '@/components/ui/badge';
import { Button } from '@/components/ui/button';
import { Tooltip, TooltipContent, TooltipTrigger } from '@/components/ui/tooltip';
import { useUiStore } from '@/layouts/uiStore';
import { cn } from '@/lib/utils';
import { ApprovalCard } from './ApprovalCard';
import { ChatActionsContext, useChatActions, type ChatActions } from './chatContext';
import { ACCEPT, MAX_FILES } from './Composer';
import { YPointAssistantMessage, YPointUserMessage } from './MessageList';
import { useChatCache, useSubagentDetail } from './queries';
import {
  answerOf,
  applyFrame,
  applyRunState,
  approvalFromInterrupt,
  emptyReply,
  fileRefOf,
  isTerminalFrame,
  replyFromTurnFrames,
  type Approval,
  type Reply,
  type SubagentReply,
  type Turn,
} from './reply';
import { ScrollToBottom } from './ScrollToBottom';
import {
  isHumanInterrupt,
  subagentStateLabel,
  subagentStateTone,
  TONE_BADGE_CLASS,
  TONE_DOT_CLASS,
  workspaceModeLabel,
  type SubagentThreadView,
} from './subagentStatus';
import { resolveInterrupt, type ApprovalDecision } from './submit';
import {
  buildChatEntries,
  convertChatEntry,
  createYPointAttachmentAdapter,
  extractAppendPayload,
  type ChatEntry,
} from './yPointRuntime';

const DENIED_STATUSES = new Set([401, 403, 404]);
const RECONNECT_DELAY_MS = 1_500;
const MAX_STREAM_ERRORS = 6;

function sleepWithAbort(ms: number, signal: AbortSignal): Promise<void> {
  return new Promise((resolve) => {
    if (signal.aborted) {
      resolve();
      return;
    }
    const timer = setTimeout(() => {
      signal.removeEventListener('abort', onAbort);
      resolve();
    }, ms);
    function onAbort() {
      clearTimeout(timer);
      resolve();
    }
    signal.addEventListener('abort', onAbort, { once: true });
  });
}

interface Props {
  sessionId: string;
  threadId: string;
  fallbackTitle: string;
  sessionArchived: boolean;
  mainRunActive: boolean;
  summary?: SubagentThreadView;
  liveSubagent?: SubagentReply;
  onBack: () => void;
}

interface QueuedMessage {
  text: string;
  files: { id: string; inContext: boolean }[];
  attachments: FileRef[];
}

interface OptimisticTurn {
  runId: string;
  text: string;
  attachments: FileRef[];
  createdAt: string;
}

interface SubagentSlotState {
  running: boolean;
  canSteer: boolean;
  disabled: boolean;
  pendingApproval?: Approval;
  queued: QueuedMessage | null;
  onClearQueue: () => void;
  onDecideInterrupt: (decision: ApprovalDecision) => Promise<void>;
}

const SubagentSlotContext = createContext<SubagentSlotState>({
  running: false,
  canSteer: false,
  disabled: false,
  queued: null,
  onClearQueue: () => undefined,
  onDecideInterrupt: async () => undefined,
});

function liveSubagentToReply(sub: SubagentReply): Reply {
  const answerStepId = sub.answer ? `live-a-${sub.id}` : null;
  return {
    runId: sub.id,
    state: sub.state,
    failureCode: sub.failureCode,
    interruptKind: sub.interruptKind,
    steps: [
      ...(sub.reasoning
        ? [{ kind: 'reasoning' as const, id: `r-${sub.id}`, text: sub.reasoning }]
        : []),
      ...sub.calls.map((call) => ({ kind: 'call' as const, id: call.toolCallId, call })),
      ...(answerStepId ? [{ kind: 'text' as const, id: answerStepId, text: sub.answer }] : []),
    ],
    answerId: answerStepId,
    artifacts: sub.artifacts,
    subagents: [],
    elapsedMs: sub.elapsedMs,
    cursor: 0,
  };
}

function turnFromSubagentTurn(turn: SubagentThreadTurn): Turn {
  let reply = replyFromTurnFrames(turn);
  const bodyText = turn.answer || turn.partial_content || '';
  if (bodyText && !answerOf(reply)) {
    const id = `sub-a-${turn.run_id}`;
    reply = {
      ...reply,
      steps: [...reply.steps, { kind: 'text', id, text: bodyText }],
      answerId: id,
    };
  }
  reply = {
    ...reply,
    finishedAt: turn.finished_at ?? turn.created_at ?? undefined,
  };
  return {
    runId: turn.run_id,
    question: {
      id: `sub-q-${turn.run_id}`,
      content: turn.input_text || '',
      attachments: (turn.attachments ?? []).map(fileRefOf),
      mentionedAgents: [],
      createTime: turn.created_at ?? '',
      delegation: turn.trigger_source === 'delegation',
    },
    reply,
  };
}

function SubagentScrollToBottom() {
  const { running } = useContext(SubagentSlotContext);
  return <ScrollToBottom hasNew={running} />;
}

function SubagentComposerTop() {
  const { pendingApproval, queued, onClearQueue, onDecideInterrupt } =
    useContext(SubagentSlotContext);
  const reduce = useShouldReduceMotion();
  const popTransition = useTempoTransition(spring.pop);

  return (
    <>
      <AnimatePresence initial={false}>
        {pendingApproval && (
          <motion.div
            key={pendingApproval.id}
            initial={reduce ? { opacity: 0 } : { opacity: 0, y: 10, scale: 0.985 }}
            animate={reduce ? { opacity: 1 } : { opacity: 1, y: 0, scale: 1 }}
            exit={reduce ? { opacity: 0 } : { opacity: 0, y: 8, scale: 0.985 }}
            transition={popTransition}
            className="relative z-10 mb-2 origin-bottom"
          >
            <ApprovalCard approval={pendingApproval} onDecide={onDecideInterrupt} />
          </motion.div>
        )}
      </AnimatePresence>

      {queued && (
        <div
          role="status"
          className="mb-2 flex items-center justify-between gap-2 rounded-xl border border-[var(--nw-primary-border)] bg-[var(--nw-primary-subtle)] px-3 py-2 text-xs text-[var(--nw-type-accent)]"
        >
          <span className="min-w-0 flex-1 truncate" title={queued.text}>
            已排队，待主控本轮汇总完成后自动发送：{queued.text}
          </span>
          <Button
            type="button"
            variant="ghost"
            size="xs"
            onClick={onClearQueue}
            className="shrink-0"
          >
            取消
          </Button>
        </div>
      )}
    </>
  );
}

/** 子智能体对话框左侧操作区：仅保留上传附件按钮，样式与主对话保持一致。 */
function SubagentComposerStart() {
  const aui = useAui();
  const attachmentCount = useAuiState((s) => s.composer.attachments.length);
  const { canSteer, disabled } = useContext(SubagentSlotContext);
  const pickerRef = useRef<HTMLInputElement>(null);

  const pick = (event: ChangeEvent<HTMLInputElement>) => {
    const list = Array.from(event.target.files ?? []);
    event.target.value = '';
    if (!list.length) return;
    const room = MAX_FILES - attachmentCount;
    if (list.length > room) toast.warning(`最多添加 ${MAX_FILES} 个附件`);
    list.slice(0, Math.max(room, 0)).forEach((file) => {
      void aui.composer().addAttachment(file);
    });
  };

  return (
    <>
      <input ref={pickerRef} type="file" accept={ACCEPT} multiple hidden onChange={pick} />
      <TooltipIconButton
        tooltip={canSteer ? '运行中补充引导暂不支持附件' : '上传附件'}
        side="top"
        type="button"
        variant="secondary"
        size="icon-sm"
        disabled={disabled || canSteer}
        aria-label="上传附件"
        onClick={() => pickerRef.current?.click()}
        className="shrink-0 rounded-full"
      >
        <Paperclip className="size-4" />
      </TooltipIconButton>
    </>
  );
}

/** 模块级稳定引用，防止 Thread 消息子树随父组件重渲染卸载重挂。 */
const SUBAGENT_THREAD_COMPONENTS: ThreadComponents = {
  UserMessage: YPointUserMessage,
  AssistantMessage: YPointAssistantMessage,
  ScrollToBottom: SubagentScrollToBottom,
  ComposerTop: SubagentComposerTop,
  ComposerActionStart: SubagentComposerStart,
};

/** 工作区中的单个协作成员独立标签页：复用主对话 Thread 与消息/输入框体系，支持直聊与中途引导。 */
export function SubagentTab({
  sessionId,
  threadId,
  fallbackTitle,
  sessionArchived,
  mainRunActive,
  summary,
  liveSubagent,
  onBack,
}: Props) {
  const parentActions = useChatActions();
  const cache = useChatCache();
  const detailQuery = useSubagentDetail(sessionId, threadId, true);
  const detail = detailQuery.data;

  const [submitting, setSubmitting] = useState(false);
  const [cancelling, setCancelling] = useState(false);
  const [queued, setQueued] = useState<QueuedMessage | null>(null);
  const [directReply, setDirectReply] = useState<Reply | null>(null);
  const [optimisticTurn, setOptimisticTurn] = useState<OptimisticTurn | null>(null);
  const [entryCache] = useState(() => new WeakMap<Turn, readonly [ChatEntry, ChatEntry]>());
  const [attachmentAdapter] = useState(() => createYPointAttachmentAdapter());

  const streamAbortRef = useRef<AbortController | null>(null);
  const attachedRunIdRef = useRef<string | null>(null);
  const unmountedRef = useRef(false);

  useEffect(() => {
    unmountedRef.current = false;
    return () => {
      unmountedRef.current = true;
    };
  }, []);

  const stopDirectStream = useCallback(() => {
    streamAbortRef.current?.abort();
    streamAbortRef.current = null;
    attachedRunIdRef.current = null;
  }, []);

  useEffect(() => stopDirectStream, [stopDirectStream]);

  const refreshAll = useCallback(() => {
    void Promise.all([
      cache.refreshSubagentDetail(sessionId, threadId),
      cache.refreshSubagents(sessionId),
      cache.refreshSession(sessionId),
    ]);
  }, [cache, sessionId, threadId]);

  const liveStateKey = liveSubagent ? `${liveSubagent.id}:${liveSubagent.state}` : '';
  useEffect(() => {
    if (!liveStateKey) return;
    void cache.refreshSubagentDetail(sessionId, threadId);
  }, [cache, liveStateKey, sessionId, threadId]);

  const followDirectStream = useCallback(
    async (runId: string, initialStream?: RunStream) => {
      stopDirectStream();
      const abort = new AbortController();
      streamAbortRef.current = abort;
      attachedRunIdRef.current = runId;

      let current = emptyReply(runId);
      setDirectReply(current);

      const finish = async () => {
        if (abort.signal.aborted || streamAbortRef.current !== abort) return;
        streamAbortRef.current = null;
        attachedRunIdRef.current = null;
        abort.abort();
        await Promise.all([
          cache.refreshSubagentDetail(sessionId, threadId),
          cache.refreshSubagents(sessionId),
          cache.refreshSession(sessionId),
        ]);
        if (!unmountedRef.current) {
          setDirectReply(null);
          setOptimisticTurn(null);
        }
      };

      const consume = async (
        events: AsyncGenerator<RunStreamEvent>,
      ): Promise<'terminal' | 'gap' | 'ended'> => {
        for await (const event of events) {
          if (abort.signal.aborted) return 'terminal';
          if (event.kind === 'frame') {
            if (event.frame.sequence <= current.cursor) continue;
            if (event.frame.sequence > current.cursor + 1) return 'gap';
            current = applyFrame(current, event.frame);
            setDirectReply(current);
            if (
              event.frame.event.type === EventType.CUSTOM &&
              event.frame.event.name === 'y-point.artifact.available'
            ) {
              void cache.refreshFiles(sessionId);
              void cache.refreshSession(sessionId);
            }
            if (isTerminalFrame(event.frame)) {
              await finish();
              return 'terminal';
            }
          } else if (event.kind === 'run-state') {
            current = applyRunState(current, event.run);
            setDirectReply(current);
            if (terminalStates.has(event.run.state)) {
              await finish();
              return 'terminal';
            }
            if (event.run.state === 'interrupted' || event.run.state === 'cancel_requested') {
              void cache.refreshSubagents(sessionId);
            }
          } else if (event.kind === 'resource') {
            void cache.refreshSubagentDetail(sessionId, threadId);
            void cache.refreshFiles(sessionId);
            void cache.refreshSession(sessionId);
          }
        }
        return 'ended';
      };

      const hydrate = async (stopAtAfter?: number): Promise<boolean> => {
        const snap = await runApi.snapshot(runId, abort.signal);
        if (abort.signal.aborted) return true;
        for (const frame of snap.events) {
          if (stopAtAfter !== undefined && frame.sequence > stopAtAfter) break;
          if (frame.sequence <= current.cursor) continue;
          if (frame.sequence > current.cursor + 1) break;
          current = applyFrame(current, frame);
        }
        if (stopAtAfter === undefined) {
          current = applyRunState(current, snap.run);
          setDirectReply(current);
          if (terminalStates.has(snap.run.state)) {
            await finish();
            return true;
          }
        } else {
          setDirectReply(current);
        }
        return false;
      };

      let needsHydrate = !initialStream;
      let consecutiveErrors = 0;

      if (initialStream) {
        try {
          if (initialStream.after > 0) {
            const done = await hydrate(initialStream.after);
            if (done || abort.signal.aborted) return;
          }
          const result = await consume(initialStream.events);
          if (result === 'terminal' || abort.signal.aborted) return;
          if (result === 'gap') needsHydrate = true;
        } catch (error) {
          if (abort.signal.aborted) return;
          if (error instanceof ApiError && DENIED_STATUSES.has(error.status)) return;
          console.error('协作成员初始事件流中断，准备通过快照续传', error);
          needsHydrate = true;
          consecutiveErrors += 1;
          await sleepWithAbort(RECONNECT_DELAY_MS, abort.signal);
        }
      }

      while (!abort.signal.aborted && streamAbortRef.current === abort) {
        let hadError = false;
        const startedAt = Date.now();
        try {
          if (needsHydrate) {
            const done = await hydrate();
            if (done || abort.signal.aborted) return;
            needsHydrate = false;
          }
          const result = await consume(runApi.observe(runId, current.cursor, abort.signal, false));
          if (result === 'terminal' || abort.signal.aborted) return;
          if (result === 'gap') {
            needsHydrate = true;
            continue;
          }
        } catch (error) {
          if (abort.signal.aborted) return;
          if (error instanceof ApiError && DENIED_STATUSES.has(error.status)) return;
          hadError = true;
          console.error('协作成员事件流中断，稍后重连', error);
        }

        if (abort.signal.aborted || streamAbortRef.current !== abort) return;
        const latest = await runApi.get(runId, abort.signal).catch(() => null);
        if (abort.signal.aborted || streamAbortRef.current !== abort) return;
        if (latest?.state && terminalStates.has(latest.state)) {
          await finish();
          return;
        }

        const lastedMs = Date.now() - startedAt;
        if (!hadError && lastedMs >= 5_000) {
          consecutiveErrors = 0;
        } else {
          consecutiveErrors += 1;
          if (consecutiveErrors > MAX_STREAM_ERRORS) {
            void cache.refreshSubagentDetail(sessionId, threadId);
            return;
          }
        }
        needsHydrate = true;
        await sleepWithAbort(RECONNECT_DELAY_MS, abort.signal);
      }
    },
    [cache, sessionId, stopDirectStream, threadId],
  );

  useEffect(() => {
    if (
      !detail ||
      liveSubagent ||
      terminalStates.has(detail.latest_state) ||
      directReply?.runId === detail.latest_run_id ||
      attachedRunIdRef.current === detail.latest_run_id
    ) {
      return;
    }
    void followDirectStream(detail.latest_run_id);
  }, [detail, directReply?.runId, followDirectStream, liveSubagent]);

  const directActive = directReply && !terminalStates.has(directReply.state) ? directReply : null;
  const activeRunId =
    directActive?.runId ??
    (liveSubagent && !terminalStates.has(liveSubagent.state)
      ? liveSubagent.id
      : detail && !terminalStates.has(detail.latest_state)
        ? detail.latest_run_id
        : null);

  const activeState: RunState =
    directActive?.state ?? liveSubagent?.state ?? detail?.latest_state ?? 'completed';
  const activeInterrupt: InterruptKind | null =
    directActive?.interruptKind ?? liveSubagent?.interruptKind ?? detail?.interrupt_kind ?? null;

  const isRunning = !terminalStates.has(activeState);
  const canSteer = Boolean(activeRunId && activeState !== 'cancel_requested');
  const workspaceMode =
    detail?.workspace_mode ?? liveSubagent?.workspaceMode ?? summary?.workspace_mode ?? 'shared';
  const executionMode =
    detail?.execution_mode ?? liveSubagent?.executionMode ?? summary?.execution_mode ?? 'sync';
  const isSharedWorkspace = workspaceMode === 'shared';
  const effectiveMainActive = mainRunActive || Boolean(detail?.main_run_active);
  const blockedByMain = effectiveMainActive && isSharedWorkspace;
  const needsHuman = Boolean(activeRunId && isHumanInterrupt(activeState, activeInterrupt));

  const interruptQuery = useQuery({
    queryKey: ['subagent-pending-interrupt', activeRunId ?? ''],
    enabled: needsHuman && Boolean(activeRunId),
    queryFn: ({ signal }) =>
      runApi
        .interrupts(activeRunId!, 'pending', signal)
        .then((items) => (items[0] ? (approvalFromInterrupt(items[0]) ?? null) : null)),
  });

  const pendingApproval = needsHuman
    ? (directActive?.approval ?? interruptQuery.data ?? undefined)
    : undefined;

  const handleDecideInterrupt = useCallback(
    async (decision: ApprovalDecision) => {
      if (!activeRunId || !pendingApproval) return;
      await resolveInterrupt(activeRunId, pendingApproval.id, decision);
      refreshAll();
      if (!liveSubagent) void followDirectStream(activeRunId);
    },
    [activeRunId, followDirectStream, liveSubagent, pendingApproval, refreshAll],
  );

  const dispatchDirectTurn = useCallback(
    async (
      text: string,
      files: { id: string; inContext: boolean }[],
      optimisticFiles: FileRef[],
    ) => {
      setSubmitting(true);
      try {
        const stream = await sessionApi.submitSubagentRun(sessionId, threadId, {
          input_text: text,
          require_mcp_approval: useUiStore.getState().confirmTools,
          artifact_ids: files.map((f) => f.id),
          context_artifact_ids: files.filter((f) => f.inContext).map((f) => f.id),
        });
        setOptimisticTurn({
          runId: stream.runId,
          text,
          attachments: optimisticFiles,
          createdAt: new Date().toISOString(),
        });
        void cache.refreshSubagents(sessionId);
        void followDirectStream(stream.runId, stream);
      } catch (error) {
        toast.error(error instanceof Error ? error.message : '发送补充信息失败');
        throw error;
      } finally {
        setSubmitting(false);
      }
    },
    [cache, followDirectStream, sessionId, threadId],
  );

  useEffect(() => {
    if (!queued || sessionArchived || blockedByMain || canSteer || submitting) return;
    const pending = queued;
    const timer = setTimeout(() => {
      setQueued(null);
      void dispatchDirectTurn(pending.text, pending.files, pending.attachments);
    }, 0);
    return () => clearTimeout(timer);
  }, [blockedByMain, canSteer, dispatchDirectTurn, queued, sessionArchived, submitting]);

  const handleCancel = useCallback(async () => {
    if (!activeRunId || cancelling) return;
    setCancelling(true);
    try {
      await runApi.cancel(activeRunId);
      refreshAll();
    } catch (error) {
      toast.error(error instanceof Error ? error.message : '停止运行失败');
    } finally {
      setCancelling(false);
    }
  }, [activeRunId, cancelling, refreshAll]);

  const turns = useMemo<Turn[]>(() => {
    const base = (detail?.turns ?? []).map(turnFromSubagentTurn);
    if (optimisticTurn && !base.some((t) => t.runId === optimisticTurn.runId)) {
      base.push({
        runId: optimisticTurn.runId,
        question: {
          id: `sub-q-${optimisticTurn.runId}`,
          content: optimisticTurn.text,
          attachments: optimisticTurn.attachments,
          mentionedAgents: [],
          createTime: optimisticTurn.createdAt,
        },
        reply: directReply ?? emptyReply(optimisticTurn.runId),
      });
    }
    return base;
  }, [detail?.turns, directReply, optimisticTurn]);

  const liveOverlay = useMemo<Reply | undefined>(() => {
    if (directReply) return directReply;
    if (liveSubagent) return liveSubagentToReply(liveSubagent);
    return undefined;
  }, [directReply, liveSubagent]);

  const messages = useMemo(
    () => buildChatEntries(turns, liveOverlay, entryCache),
    [turns, liveOverlay, entryCache],
  );

  const canSteerRef = useRef(canSteer);
  const activeRunIdRef = useRef(activeRunId);
  const blockedByMainRef = useRef(blockedByMain);
  useEffect(() => {
    canSteerRef.current = canSteer;
    activeRunIdRef.current = activeRunId;
    blockedByMainRef.current = blockedByMain;
  }, [activeRunId, blockedByMain, canSteer]);

  const runtime = useExternalStoreRuntime<ChatEntry>({
    isLoading: detailQuery.isPending && !detail,
    isRunning: false,
    isDisabled: sessionArchived,
    isSendDisabled: sessionArchived || submitting,
    messages,
    convertMessage: convertChatEntry,
    adapters: { attachments: attachmentAdapter },
    onNew: async (msg) => {
      const { input, attachments: optimisticFiles } = extractAppendPayload(msg, undefined, [], []);
      attachmentAdapter.reset();

      if (canSteerRef.current && activeRunIdRef.current) {
        setSubmitting(true);
        try {
          await runApi.steer(activeRunIdRef.current, input.text);
          toast.success('已补充引导给运行中的 AI员工');
          void cache.refreshSubagentDetail(sessionId, threadId);
        } catch (error) {
          toast.error(error instanceof Error ? error.message : '发送补充引导失败');
          throw error;
        } finally {
          setSubmitting(false);
        }
        return;
      }

      if (blockedByMainRef.current) {
        setQueued((prev) =>
          prev
            ? {
                text: `${prev.text}\n${input.text}`,
                files: [...prev.files, ...input.files],
                attachments: [...prev.attachments, ...optimisticFiles],
              }
            : { text: input.text, files: input.files, attachments: optimisticFiles },
        );
        toast.info('已加入排队，主控本轮汇总完成后将自动发送');
        return;
      }

      await dispatchDirectTurn(input.text, input.files, optimisticFiles);
    },
  });

  const title = detail?.display_name || detail?.agent_name || fallbackTitle;
  const roleName =
    detail?.agent_name && detail.agent_name !== title ? detail.agent_name : undefined;
  const tone = subagentStateTone(activeState, activeInterrupt);

  const subActions = useMemo<ChatActions>(
    () => ({
      ...parentActions,
      agentName: detail?.agent_name || title,
      decide: handleDecideInterrupt,
    }),
    [detail?.agent_name, handleDecideInterrupt, parentActions, title],
  );

  const slotState = useMemo<SubagentSlotState>(
    () => ({
      running: isRunning,
      canSteer,
      disabled: sessionArchived,
      pendingApproval,
      queued,
      onClearQueue: () => setQueued(null),
      onDecideInterrupt: handleDecideInterrupt,
    }),
    [canSteer, handleDecideInterrupt, isRunning, pendingApproval, queued, sessionArchived],
  );

  const cancelAction = useMemo(
    () => (canSteer ? { onCancel: () => void handleCancel(), cancelling } : undefined),
    [canSteer, cancelling, handleCancel],
  );

  const placeholder = sessionArchived
    ? '当前对话已归档，取消归档后可继续沟通'
    : canSteer
      ? '运行中可随时补充上下文或调整要求，Enter 发送…'
      : blockedByMain
        ? '共享工作区需等待主控本轮完成，发送后将自动排队…'
        : `继续向「${title}」补充上下文或提问，Enter 发送…`;

  return (
    <div className="relative flex h-full min-h-0 flex-col overflow-hidden bg-background">
      <div className="flex shrink-0 items-center gap-2 border-b border-border px-3 py-2">
        <Tooltip>
          <TooltipTrigger
            render={
              <Button
                type="button"
                variant="ghost"
                size="icon-xs"
                onClick={onBack}
                aria-label="返回协作成员列表"
              />
            }
          >
            <ArrowLeft className="size-3.5" />
          </TooltipTrigger>
          <TooltipContent>返回协作成员列表</TooltipContent>
        </Tooltip>
        <span className="min-w-0 truncate text-sm font-semibold text-foreground" title={title}>
          {title}
        </span>
        {roleName && (
          <span className="hidden truncate text-xs text-muted-foreground sm:inline">
            · {roleName}
          </span>
        )}
        {detail?.workspace_mode && (
          <Badge variant="secondary" className="shrink-0 font-normal">
            {workspaceModeLabel(detail.workspace_mode)}
          </Badge>
        )}
        {executionMode === 'background' && isRunning && (
          <Badge
            variant="outline"
            className="shrink-0 border-[var(--nw-primary-border)] bg-[var(--nw-primary-subtle)] font-normal text-[var(--nw-type-accent)]"
          >
            后台运行
          </Badge>
        )}
        <Badge
          variant="outline"
          className={cn('shrink-0 gap-1.5 font-normal', TONE_BADGE_CLASS[tone])}
        >
          <span
            aria-hidden="true"
            className={cn(
              'size-1.5 rounded-full',
              TONE_DOT_CLASS[tone],
              (tone === 'running' || tone === 'warning') &&
                'animate-pulse motion-reduce:animate-none',
            )}
          />
          {subagentStateLabel(activeState, activeInterrupt)}
        </Badge>
      </div>

      {detailQuery.error && (
        <div className="shrink-0 px-4 pt-3">
          <Alert
            variant="destructive"
            className="border-[var(--nw-error-border)] bg-[var(--nw-error-bg)]"
          >
            <AlertCircle />
            <AlertTitle>
              {detailQuery.error instanceof Error ? detailQuery.error.message : '加载协作记录失败'}
            </AlertTitle>
          </Alert>
        </div>
      )}

      <div className="relative min-h-0 flex-1 overflow-hidden">
        <AssistantRuntimeProvider runtime={runtime}>
          <ChatActionsContext.Provider value={subActions}>
            <SubagentSlotContext.Provider value={slotState}>
              <Thread
                turnAnchor="bottom"
                autoFocus={false}
                placeholder={placeholder}
                cancelAction={cancelAction}
                components={SUBAGENT_THREAD_COMPONENTS}
              />
            </SubagentSlotContext.Provider>
          </ChatActionsContext.Provider>
        </AssistantRuntimeProvider>
      </div>
    </div>
  );
}
