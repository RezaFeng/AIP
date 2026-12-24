import { AssistantRuntimeProvider, useExternalStoreRuntime } from '@assistant-ui/react';
import { useQuery } from '@tanstack/react-query';
import { AlertCircle, ArrowLeft, Paperclip } from 'lucide-react';
import {
  createContext,
  useCallback,
  useContext,
  useEffect,
  useMemo,
  useRef,
  useState,
} from 'react';
import { toast } from 'sonner';
import {
  runApi,
  sessionApi,
  terminalStates,
  type ArtifactAnnotationOut,
  type FileRef,
  type InterruptKind,
  type RunState,
  type SubagentThreadTurn,
  type TaskListSnapshot,
} from '@/api/chat';
import { Thread, type ThreadComponents } from '@/components/assistant-ui/elements/thread.aui';
import { TooltipIconButton } from '@/components/assistant-ui/elements/tooltip-icon-button';
import { Alert, AlertTitle } from '@/components/ui/alert';
import { Badge } from '@/components/ui/badge';
import { Button } from '@/components/ui/button';
import { Tooltip, TooltipContent, TooltipTrigger } from '@/components/ui/tooltip';
import {
  dispatchAnnotationsForScope,
  getScopeDraftAnnotations,
  subagentAnnotationScope,
  toAnnotationPayload,
  useAnnotationDraftStore,
  useRegisterAnnotationSender,
  useScopeDraftAnnotations,
} from '@/features/agent-runtime/annotationDraftStore';
import { ApprovalCard } from '@/features/agent-runtime/ApprovalCard';
import { ApprovalDock } from '@/features/agent-runtime/ApprovalDock';
import { AnnotationDraftChips } from '@/features/agent-runtime/ArtifactAnnotationsCard';
import {
  createSessionAttachmentAdapter,
  extractAppendPayload,
} from '@/features/agent-runtime/attachmentAdapter';
import {
  ChatActionsContext,
  useChatActions,
  type ChatActions,
} from '@/features/agent-runtime/chatContext';
import {
  buildChatEntries,
  convertChatEntry,
  type ChatEntry,
} from '@/features/agent-runtime/chatEntryAdapter';
import { useComposerFilePicker } from '@/features/agent-runtime/Composer';
import { PinnedTaskList } from '@/features/agent-runtime/PinnedTaskList';
import {
  QueuedMessagesDock,
  type QueuedDockItem,
} from '@/features/agent-runtime/QueuedMessagesDock';
import {
  answerOf,
  approvalFromInterrupt,
  createElapsedAnchor,
  emptyReply,
  fileRefOf,
  replyFromTurnFrames,
  type Approval,
  type Reply,
  type SubagentReply,
  type Turn,
} from '@/features/agent-runtime/reply';
import { useRunObservations } from '@/features/agent-runtime/runObserver';
import { ScrollToBottom } from '@/features/agent-runtime/ScrollToBottom';
import {
  isHumanInterrupt,
  subagentStateLabel,
  subagentStateTone,
  TONE_BADGE_CLASS,
  TONE_DOT_CLASS,
  type SubagentThreadView,
} from '@/features/agent-runtime/subagentStatus';
import { resolveInterrupt, type ApprovalDecision } from '@/features/agent-runtime/submit';
import { useUploadLimits } from '@/features/agent-runtime/uploadLimits';
import { useUiStore } from '@/layouts/uiStore';
import { cn } from '@/lib/utils';
import { readSessionReply } from './liveRuns';
import { AssistantTurnMessage, UserTurnMessage } from './MessageList';
import { useChatCache, useSubagentDetail } from './queries';
import {
  isTrackingSubagentRun,
  observeSubagentRun,
  trackSubagentRun,
  useSubagentOptimisticTurn,
  useThreadReply,
  type SubagentLiveCallbacks,
} from './subagentLiveRuns';

interface Props {
  sessionId: string;
  threadId: string;
  fallbackTitle: string;
  sessionArchived: boolean;
  mainRunActive: boolean;
  summary?: SubagentThreadView;
  onBack: () => void;
}

interface QueuedMessage {
  text: string;
  files: { id: string; inContext: boolean }[];
  attachments: FileRef[];
  annotations?: ArtifactAnnotationOut[];
}

interface SubagentSlotState {
  annotationScope?: string;
  running: boolean;
  canSteer: boolean;
  disabled: boolean;
  pendingApproval?: Approval;
  taskList?: TaskListSnapshot;
  queued: QueuedMessage | null;
  onUpdateQueue: (text: string) => void;
  onClearQueue: () => void;
  onDecideInterrupt: (decision: ApprovalDecision) => Promise<void>;
}

const SubagentSlotContext = createContext<SubagentSlotState>({
  running: false,
  canSteer: false,
  disabled: false,
  queued: null,
  onUpdateQueue: () => undefined,
  onClearQueue: () => undefined,
  onDecideInterrupt: async () => undefined,
});

function liveSubagentToReply(sub: SubagentReply): Reply {
  if (sub.steps) {
    return {
      runId: sub.id,
      state: sub.state,
      failureCode: sub.failureCode,
      failureMessage: sub.failureMessage,
      interruptKind: sub.interruptKind,
      steps: sub.steps,
      answerId: sub.answerId ?? null,
      artifacts: sub.artifacts,
      subagents: [],
      taskList: sub.taskList,
      startedAt: sub.startedAt,
      elapsedAnchor: sub.elapsedAnchor,
      elapsedMs: sub.elapsedMs,
      cursor: sub.cursor ?? 0,
    };
  }
  const answerStepId = sub.answer ? `live-a-${sub.id}` : null;
  return {
    runId: sub.id,
    state: sub.state,
    failureCode: sub.failureCode,
    failureMessage: sub.failureMessage,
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
    taskList: sub.taskList,
    startedAt: sub.startedAt,
    elapsedAnchor: sub.elapsedAnchor,
    elapsedMs: sub.elapsedMs,
    cursor: sub.cursor ?? 0,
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
      annotations: turn.annotations ?? [],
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
  const {
    annotationScope,
    pendingApproval,
    taskList,
    queued,
    onUpdateQueue,
    onClearQueue,
    onDecideInterrupt,
  } = useContext(SubagentSlotContext);

  const queuedItems = useMemo<QueuedDockItem[]>(
    () =>
      queued
        ? [
            {
              id: 'subagent-local-queue',
              text: queued.text,
              attachmentCount: queued.attachments.length,
              canEdit: true,
              canSendNow: false,
              sendNowDisabledReason: '共享工作区需等待主控本轮完成后自动发送',
              localOnly: true,
            },
          ]
        : [],
    [queued],
  );

  return (
    <>
      <AnnotationDraftChips scope={annotationScope} />

      <ApprovalDock dockKey={pendingApproval?.id}>
        {pendingApproval && (
          <ApprovalCard approval={pendingApproval} onDecide={onDecideInterrupt} />
        )}
      </ApprovalDock>

      {taskList?.items?.length ? <PinnedTaskList taskList={taskList} className="mx-0" /> : null}

      {queuedItems.length > 0 && (
        <QueuedMessagesDock
          items={queuedItems}
          onCancel={onClearQueue}
          onEditSave={(_, text) => onUpdateQueue(text)}
        />
      )}
    </>
  );
}

/** 子智能体对话框左侧操作区：仅保留上传附件按钮，样式与主对话保持一致。 */
function SubagentComposerStart() {
  const { canSteer, disabled } = useContext(SubagentSlotContext);
  const filePicker = useComposerFilePicker();

  return (
    <>
      <input {...filePicker.inputProps} />
      <TooltipIconButton
        tooltip={canSteer ? '运行中补充引导暂不支持附件' : '上传附件'}
        side="top"
        type="button"
        variant="secondary"
        size="icon-sm"
        disabled={disabled || canSteer}
        aria-label="上传附件"
        onClick={filePicker.openPicker}
        className="shrink-0 rounded-full"
      >
        <Paperclip className="size-4" />
      </TooltipIconButton>
    </>
  );
}

/** 模块级稳定引用，防止 Thread 消息子树随父组件重渲染卸载重挂。 */
const SUBAGENT_THREAD_COMPONENTS: ThreadComponents = {
  UserMessage: UserTurnMessage,
  AssistantMessage: AssistantTurnMessage,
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
  onBack,
}: Props) {
  const parentActions = useChatActions();
  const cache = useChatCache();
  const annotationScope = subagentAnnotationScope(sessionId, threadId);
  const draftAnnotations = useScopeDraftAnnotations(annotationScope);
  const detailQuery = useSubagentDetail(sessionId, threadId, true);
  const detail = detailQuery.data;
  const liveSubagent = useRunObservations((s) =>
    readSessionReply(s, sessionId)?.subagents.find((item) => item.threadId === threadId),
  );

  const [submitting, setSubmitting] = useState(false);
  const [cancelling, setCancelling] = useState(false);
  const [queued, setQueued] = useState<QueuedMessage | null>(null);
  const uploadLimits = useUploadLimits();
  const [entryCache] = useState(() => new WeakMap<Turn, readonly [ChatEntry, ChatEntry]>());
  const [attachmentAdapter] = useState(() => createSessionAttachmentAdapter());
  useEffect(() => {
    attachmentAdapter.setLimits(uploadLimits);
  }, [attachmentAdapter, uploadLimits]);

  const liveReply = useThreadReply(threadId);
  const optimisticTurn = useSubagentOptimisticTurn(threadId) ?? null;
  const directReply =
    liveReply && (liveReply.cursor > 0 || Boolean(optimisticTurn)) ? liveReply : null;

  const refreshAll = useCallback(() => {
    void Promise.all([
      cache.refreshSubagentDetail(sessionId, threadId),
      cache.refreshSubagents(sessionId),
      cache.refreshSession(sessionId),
    ]);
  }, [cache, sessionId, threadId]);

  const liveCallbacks = useMemo<SubagentLiveCallbacks>(
    () => ({
      onFinish: () =>
        Promise.all([
          cache.refreshSubagentDetail(sessionId, threadId),
          cache.refreshSubagents(sessionId),
          cache.refreshSession(sessionId),
          cache.refreshConversations(),
        ]),
      onStateChange: () => {
        void cache.refreshSubagents(sessionId);
      },
      onResource: () => {
        void cache.refreshSubagentDetail(sessionId, threadId);
        void cache.refreshFiles(sessionId);
        void cache.refreshSession(sessionId);
      },
    }),
    [cache, sessionId, threadId],
  );

  const liveStateKey = liveSubagent ? `${liveSubagent.id}:${liveSubagent.state}` : '';
  useEffect(() => {
    if (!liveStateKey) return;
    void cache.refreshSubagentDetail(sessionId, threadId);
  }, [cache, liveStateKey, sessionId, threadId]);

  useEffect(() => {
    if (
      !detail ||
      liveSubagent ||
      terminalStates.has(detail.latest_state) ||
      isTrackingSubagentRun(threadId, detail.latest_run_id)
    ) {
      return;
    }
    void observeSubagentRun(sessionId, threadId, detail.latest_run_id, liveCallbacks);
  }, [detail, liveCallbacks, liveSubagent, sessionId, threadId]);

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
    detail?.workspace_mode ?? liveSubagent?.workspaceMode ?? summary?.workspace_mode ?? 'isolated';
  const summaryExecMode = summary?.execution_mode;
  const executionMode =
    summaryExecMode === 'background'
      ? 'background'
      : (detail?.execution_mode ?? liveSubagent?.executionMode ?? summaryExecMode ?? 'sync');
  const isSharedWorkspace = workspaceMode === 'shared';
  const effectiveMainActive = mainRunActive || Boolean(detail?.main_run_active);
  const blockedByMain = effectiveMainActive && isSharedWorkspace;
  const needsHuman = Boolean(activeRunId && isHumanInterrupt(activeState, activeInterrupt));

  const interruptQuery = useQuery({
    queryKey: ['subagent-pending-interrupt', activeRunId ?? ''],
    enabled: needsHuman && !directActive?.approval && Boolean(activeRunId),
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
      if (!liveSubagent) {
        void observeSubagentRun(sessionId, threadId, activeRunId, liveCallbacks);
      }
    },
    [activeRunId, liveCallbacks, liveSubagent, pendingApproval, refreshAll, sessionId, threadId],
  );

  const dispatchDirectTurn = useCallback(
    async (
      text: string,
      files: { id: string; inContext: boolean }[],
      optimisticFiles: FileRef[],
      annotationOuts: ArtifactAnnotationOut[] = [],
    ) => {
      setSubmitting(true);
      try {
        const stream = await sessionApi.submitSubagentRun(sessionId, threadId, {
          input_text: text,
          require_mcp_approval: useUiStore.getState().confirmTools,
          artifact_ids: files.map((f) => f.id),
          context_artifact_ids: files.filter((f) => f.inContext).map((f) => f.id),
          ...(annotationOuts.length > 0
            ? { annotations: toAnnotationPayload(annotationOuts) }
            : {}),
        });
        void cache.refreshSubagents(sessionId);
        void trackSubagentRun(
          sessionId,
          threadId,
          stream,
          {
            runId: stream.runId,
            text,
            attachments: optimisticFiles,
            annotations: annotationOuts,
            createdAt: new Date().toISOString(),
          },
          liveCallbacks,
        );
      } catch (error) {
        toast.error(error instanceof Error ? error.message : '发送补充信息失败');
        throw error;
      } finally {
        setSubmitting(false);
      }
    },
    [cache, liveCallbacks, sessionId, threadId],
  );

  const sendAnnotationsDirect = useCallback(
    async (items: ArtifactAnnotationOut[], { clearDrafts }: { clearDrafts: boolean }) => {
      if (sessionArchived) {
        toast.info('当前对话已归档，取消归档后可继续沟通');
        throw new Error('当前对话已归档');
      }
      if (blockedByMain) {
        setQueued((prev) =>
          prev
            ? {
                ...prev,
                annotations: [...(prev.annotations ?? []), ...items],
              }
            : { text: '', files: [], attachments: [], annotations: items },
        );
        if (clearDrafts) useAnnotationDraftStore.getState().clearScope(annotationScope);
        toast.info('已加入排队，主控本轮汇总完成后将自动发送');
        return;
      }
      await dispatchDirectTurn('', [], [], items);
      if (clearDrafts) useAnnotationDraftStore.getState().clearScope(annotationScope);
    },
    [annotationScope, blockedByMain, dispatchDirectTurn, sessionArchived],
  );
  useRegisterAnnotationSender(annotationScope, sendAnnotationsDirect);

  useEffect(() => {
    if (!queued || sessionArchived || blockedByMain || canSteer || submitting) return;
    const pending = queued;
    const timer = setTimeout(() => {
      setQueued(null);
      void dispatchDirectTurn(pending.text, pending.files, pending.attachments, pending.annotations);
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

  const historicalTurns = useMemo<Turn[]>(
    () => (detail?.turns ?? []).map(turnFromSubagentTurn),
    [detail?.turns],
  );

  const turns = useMemo<Turn[]>(() => {
    if (optimisticTurn && !historicalTurns.some((t) => t.runId === optimisticTurn.runId)) {
      return [
        ...historicalTurns,
        {
          runId: optimisticTurn.runId,
          question: {
            id: `sub-q-${optimisticTurn.runId}`,
            content: optimisticTurn.text,
            attachments: optimisticTurn.attachments,
            annotations: optimisticTurn.annotations ?? [],
            mentionedAgents: [],
            createTime: optimisticTurn.createdAt,
          },
          reply: {
            ...emptyReply(optimisticTurn.runId),
            elapsedAnchor: createElapsedAnchor(0),
          },
        },
      ];
    }
    if (liveSubagent && !historicalTurns.some((t) => t.runId === liveSubagent.id)) {
      return [
        ...historicalTurns,
        {
          runId: liveSubagent.id,
          question: {
            id: `sub-q-${liveSubagent.id}`,
            content: liveSubagent.name || fallbackTitle,
            attachments: [],
            mentionedAgents: [],
            createTime: '',
            delegation: true,
          },
          reply: emptyReply(liveSubagent.id),
        },
      ];
    }
    return historicalTurns;
  }, [fallbackTitle, historicalTurns, liveSubagent, optimisticTurn]);

  const liveOverlay = useMemo<Reply | undefined>(() => {
    if (directReply) return directReply;
    if (!liveSubagent) return undefined;
    // 子代理已进入终态且后端详情已含对应终态记录时，直接采用权威历史（含完整 frames / answer / artifacts）
    if (
      terminalStates.has(liveSubagent.state) &&
      historicalTurns.some((t) => t.runId === liveSubagent.id && terminalStates.has(t.reply.state))
    ) {
      return undefined;
    }
    return liveSubagentToReply(liveSubagent);
  }, [directReply, historicalTurns, liveSubagent]);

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
      const drafts = getScopeDraftAnnotations(annotationScope);
      const { input, attachments: optimisticFiles } = extractAppendPayload(
        msg,
        undefined,
        [],
        [],
        undefined,
        { allowEmptyText: drafts.length > 0 },
      );
      const annotationOuts: ArtifactAnnotationOut[] = drafts.map((item) => ({
        artifact_id: item.artifact_id,
        filename: item.filename,
        media_type: item.media_type,
        kind: item.kind,
        locator: item.locator,
        quote: item.quote,
        prefix: item.prefix,
        suffix: item.suffix,
        comment: item.comment,
      }));
      attachmentAdapter.reset();

      if (canSteerRef.current && activeRunIdRef.current && annotationOuts.length === 0) {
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
                text: [prev.text, input.text].filter(Boolean).join('\n'),
                files: [...prev.files, ...input.files],
                attachments: [...prev.attachments, ...optimisticFiles],
                annotations: [...(prev.annotations ?? []), ...annotationOuts],
              }
            : {
                text: input.text,
                files: input.files,
                attachments: optimisticFiles,
                annotations: annotationOuts,
              },
        );
        if (drafts.length > 0) useAnnotationDraftStore.getState().clearScope(annotationScope);
        toast.info('已加入排队，主控本轮汇总完成后将自动发送');
        return;
      }

      await dispatchDirectTurn(input.text, input.files, optimisticFiles, annotationOuts);
      if (drafts.length > 0) useAnnotationDraftStore.getState().clearScope(annotationScope);
    },
  });

  const title = detail?.display_name || detail?.agent_name || fallbackTitle;
  const roleName =
    detail?.agent_name && detail.agent_name !== title ? detail.agent_name : undefined;
  const tone = subagentStateTone(activeState, activeInterrupt);

  const subActions = useMemo<ChatActions>(
    () => ({
      ...parentActions,
      annotationScope,
      agentName: detail?.agent_name || title,
      decide: handleDecideInterrupt,
      previewFile: (file, options) =>
        parentActions.previewFile(file, { scope: options?.scope ?? annotationScope }),
    }),
    [annotationScope, detail?.agent_name, handleDecideInterrupt, parentActions, title],
  );

  const activeTaskList = useMemo<TaskListSnapshot | undefined>(() => {
    if (liveOverlay?.taskList?.items?.length) return liveOverlay.taskList;
    const latestWithTasks = turns.findLast((t) => Boolean(t.reply.taskList?.items?.length));
    return latestWithTasks?.reply.taskList ?? turns.at(-1)?.reply.taskList;
  }, [liveOverlay, turns]);

  const slotState = useMemo<SubagentSlotState>(
    () => ({
      annotationScope,
      running: isRunning,
      canSteer,
      disabled: sessionArchived,
      pendingApproval,
      taskList: activeTaskList,
      queued,
      onUpdateQueue: (text: string) => setQueued((prev) => (prev ? { ...prev, text } : null)),
      onClearQueue: () => setQueued(null),
      onDecideInterrupt: handleDecideInterrupt,
    }),
    [
      annotationScope,
      activeTaskList,
      canSteer,
      handleDecideInterrupt,
      isRunning,
      pendingApproval,
      queued,
      sessionArchived,
    ],
  );

  const cancelAction = useMemo(
    () => (canSteer ? { onCancel: () => void handleCancel(), cancelling } : undefined),
    [canSteer, cancelling, handleCancel],
  );

  const placeholder = sessionArchived
    ? '当前对话已归档，取消归档后可继续沟通'
    : canSteer
      ? '运行中可随时补充上下文或调整要求，Enter 发送…'
      : draftAnnotations.length > 0
        ? `已暂存 ${draftAnnotations.length} 处批注，按 Enter 可直接发送给「${title}」，也可补充说明…`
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
                aria-label="返回 AI员工列表"
              />
            }
          >
            <ArrowLeft className="size-3.5" />
          </TooltipTrigger>
          <TooltipContent>返回 AI员工列表</TooltipContent>
        </Tooltip>
        <span className="min-w-0 truncate text-sm font-semibold text-foreground" title={title}>
          {title}
        </span>
        {roleName && (
          <Badge
            variant="outline"
            className="hidden shrink-0 rounded-md bg-[var(--nw-surface-muted)] px-1.5 py-0 text-xs font-normal text-muted-foreground sm:inline-flex"
          >
            {roleName}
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
                allowEmptySend={draftAnnotations.length > 0}
                onEmptySend={
                  draftAnnotations.length > 0 && !sessionArchived && !submitting && !canSteer
                    ? () =>
                        dispatchAnnotationsForScope(annotationScope, draftAnnotations, {
                          clearDrafts: true,
                        }).then(() => undefined)
                    : undefined
                }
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
