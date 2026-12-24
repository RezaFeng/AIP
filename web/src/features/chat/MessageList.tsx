import { ActionBarPrimitive, MessagePrimitive, useAuiState } from '@assistant-ui/react';
import {
  AlertCircle,
  ArrowRightLeft,
  Clock,
  Database,
  PencilLine,
  RotateCw,
  ThumbsDown,
  ThumbsUp,
  X,
} from 'lucide-react';
import { memo, useState } from 'react';
import { toast } from 'sonner';
import { runApi, terminalStates } from '@/api/chat';
import { CopyActionButton } from '@/components/CopyActionButton';
import { Alert, AlertTitle } from '@/components/ui/alert';
import { Badge } from '@/components/ui/badge';
import { Button } from '@/components/ui/button';
import { Tooltip, TooltipContent, TooltipTrigger } from '@/components/ui/tooltip';
import { ArtifactAnnotationsCard } from '@/features/agent-runtime/ArtifactAnnotationsCard';
import { useChatActions } from '@/features/agent-runtime/chatContext';
import type {
  ArtifactsPartData,
  NoticePartData,
  ProcessPartData,
  QueuedPartData,
} from '@/features/agent-runtime/chatEntryAdapter';
import { EditQueuedRunDialog } from '@/features/agent-runtime/EditQueuedRunDialog';
import { FileChips } from '@/features/agent-runtime/FileChip';
import { failureLabel } from '@/features/agent-runtime/labels';
import { ChatMarkdownText } from '@/features/agent-runtime/Markdown';
import {
  AgentMessageHeader,
  MESSAGE_ACTION_BUTTON_CLASS,
  MESSAGE_HOVER_BAR_CLASS,
  UserMessageBubble,
} from '@/features/agent-runtime/MessagePrimitives';
import { answerOf, canRewindTurn, type Reply, type Turn } from '@/features/agent-runtime/reply';
import { RunProcess } from '@/features/agent-runtime/RunProcess';
import { ThinkingIndicator } from '@/features/agent-runtime/ThinkingIndicator';
import { cn } from '@/lib/utils';
import { formatTime, formatTokens } from '@/utils/format';
import { useChatCache } from './queries';

/** 元贝用户提问气泡：携带轮次定位标记、附件芯片与复制/编辑重发操作栏。 */
export const UserTurnMessage = memo(function UserTurnMessage() {
  const turn = useAuiState((s) => s.message.metadata.custom?.turn as Turn | undefined);
  const index = useAuiState((s) => s.message.index);
  const totalMessages = useAuiState((s) => s.thread.messages.length);
  const [expanded, setExpanded] = useState(false);

  const { sessionId, annotationScope } = useChatActions();
  const isDelegation = Boolean(turn?.question.delegation);
  const isHandoff = Boolean(turn?.question.handoffFromRunId);
  const content = turn?.question.content ?? '';
  const annotations = turn?.question.annotations ?? [];
  const hasAnnotations = annotations.length > 0;
  const isLongDelegation = isDelegation && (content.length > 180 || content.split('\n').length > 4);
  const skipOffscreen =
    Boolean(turn && terminalStates.has(turn.reply.state)) && index < totalMessages - 6;

  if (turn?.question.triggerSource === 'reactive_wakeup') {
    return null;
  }

  if (isHandoff) {
    const fromName = turn?.question.handoffFromAgentName || '前置 AI员工';
    const toSuffix = turn?.reply.agentName ? `至 ${turn.reply.agentName}` : '';
    return (
      <MessagePrimitive.Root
        data-turn-id={turn?.runId}
        data-turn-index={Math.floor(index / 2)}
        className={cn(
          'flex scroll-mt-6 flex-col items-start gap-1.5',
          skipOffscreen && 'nw-cv-turn',
        )}
      >
        <div className="w-full rounded-xl border border-[var(--nw-primary-border)] bg-[var(--nw-primary-subtle)]/50 px-3.5 py-2 text-xs text-foreground">
          <div className="flex flex-wrap items-center justify-between gap-2">
            <div className="flex min-w-0 flex-wrap items-center gap-1.5 font-medium text-primary">
              <ArrowRightLeft className="size-3.5 shrink-0" aria-hidden="true" />
              <span>
                受控转交 · 由 {fromName} 转交{toSuffix}
              </span>
            </div>
            {content.trim() && (
              <button
                type="button"
                aria-expanded={expanded}
                aria-label={expanded ? '收起交接上下文' : '查看交接上下文'}
                onClick={() => setExpanded((prev) => !prev)}
                className="cursor-pointer font-medium text-primary hover:underline"
              >
                {expanded ? '收起交接上下文' : '查看交接上下文'}
              </button>
            )}
          </div>
          {turn?.question.handoffReason && (
            <p className="mt-1 text-muted-foreground">{turn.question.handoffReason}</p>
          )}
          {expanded && content.trim() && (
            <div className="mt-2 border-t border-[var(--nw-primary-border)] pt-2 break-words whitespace-pre-wrap text-foreground">
              {content}
            </div>
          )}
        </div>
      </MessagePrimitive.Root>
    );
  }

  return (
    <MessagePrimitive.Root
      data-turn-id={turn?.runId}
      data-turn-index={Math.floor(index / 2)}
      className={cn(
        'group flex scroll-mt-6 flex-col items-end gap-2',
        skipOffscreen && 'nw-cv-turn',
      )}
    >
      {turn && (isDelegation || turn.question.mentionedAgents.length > 0) && (
        <div className="flex max-w-[88%] flex-wrap justify-end gap-1.5 md:max-w-[80%]">
          {isDelegation && (
            <Badge
              variant="outline"
              className="border-border bg-muted font-normal text-muted-foreground"
            >
              主控委派
            </Badge>
          )}
          {turn.question.mentionedAgents.map((agent) => (
            <Badge
              key={agent.id}
              variant="outline"
              className="border-[var(--nw-primary-border)] bg-[var(--nw-primary-subtle)] font-normal text-primary"
            >
              @{agent.name}
            </Badge>
          ))}
        </div>
      )}
      {turn && turn.question.attachments.length > 0 && (
        <div className="flex w-full max-w-[88%] justify-end md:max-w-[80%]">
          <FileChips files={turn.question.attachments} align="end" />
        </div>
      )}
      {hasAnnotations && (
        <ArtifactAnnotationsCard
          annotations={annotations}
          annotationScope={annotationScope ?? (sessionId ? `chat:${sessionId}` : undefined)}
          align="end"
        />
      )}
      {(content.trim().length > 0 || !hasAnnotations) && (
        <UserMessageBubble variant="self" className="max-w-[88%] md:max-w-[80%]">
          <div className={cn(isLongDelegation && !expanded && 'line-clamp-3')}>
            <MessagePrimitive.Parts />
          </div>
          {isLongDelegation && (
            <button
              type="button"
              aria-expanded={expanded}
              onClick={() => setExpanded((prev) => !prev)}
              className="mt-1.5 block cursor-pointer text-xs font-medium text-primary hover:underline"
            >
              {expanded ? '收起委派指令' : '展开完整委派指令'}
            </button>
          )}
        </UserMessageBubble>
      )}
      {turn && <QuestionActions turn={turn} />}
    </MessagePrimitive.Root>
  );
});

/** 元贝助手回答消息：呈现 AI员工身份、运行过程折叠卡、流式 Markdown、产物及操作栏。 */
export const AssistantTurnMessage = memo(function AssistantTurnMessage() {
  const reply = useAuiState((s) => s.message.metadata.custom?.reply as Reply | undefined);
  const turn = useAuiState((s) => s.message.metadata.custom?.turn as Turn | undefined);
  const index = useAuiState((s) => s.message.index);
  const totalMessages = useAuiState((s) => s.thread.messages.length);
  const finished = reply ? terminalStates.has(reply.state) : false;
  const skipOffscreen = finished && index < totalMessages - 6;

  return (
    <MessagePrimitive.Root
      className={cn('group flex min-w-0 flex-col gap-3', skipOffscreen && 'nw-cv-turn')}
    >
      <AnswerHeader reply={reply} turn={turn} />

      <div className="flex min-w-0 flex-col gap-3">
        <MessagePrimitive.Parts>
          {({ part }) => {
            if (part.type === 'text') {
              if (part.status?.type === 'running' && part.text === '') {
                return <ThinkingIndicator anchor={reply?.elapsedAnchor} />;
              }
              return <ChatMarkdownText />;
            }
            if (part.type === 'data') {
              switch (part.name) {
                case 'turn-process': {
                  const data = part.data as ProcessPartData;
                  return (
                    <RunProcess
                      key={data.reply.runId}
                      reply={data.reply}
                      showWhilePending={data.showWhilePending}
                    />
                  );
                }
                case 'turn-queued': {
                  const data = part.data as QueuedPartData;
                  return <QueuedStatusBar key={data.runId} data={data} />;
                }
                case 'turn-notice': {
                  const data = part.data as NoticePartData;
                  if (data.state === 'cancelled') {
                    return <p className="text-xs text-muted-foreground">已停止生成</p>;
                  }
                  return (
                    <Alert
                      variant="destructive"
                      className="border-[var(--nw-error-border)] bg-[var(--nw-error-bg)]"
                    >
                      <AlertCircle aria-hidden="true" />
                      <AlertTitle>{failureLabel(data.failureCode)}</AlertTitle>
                    </Alert>
                  );
                }
                case 'turn-artifacts': {
                  const data = part.data as ArtifactsPartData;
                  return <FileChips files={data.files} />;
                }
              }
            }
            return null;
          }}
        </MessagePrimitive.Parts>
      </div>

      {finished && reply && turn && <AnswerActions reply={reply} turn={turn} />}
    </MessagePrimitive.Root>
  );
});

const QueuedStatusBar = memo(function QueuedStatusBar({ data }: { data: QueuedPartData }) {
  const { sessionId } = useChatActions();
  const cache = useChatCache();
  const [editOpen, setEditOpen] = useState(false);
  const [cancelling, setCancelling] = useState(false);

  const handleCancelQueued = async () => {
    setCancelling(true);
    try {
      await runApi.cancel(data.runId);
      if (sessionId) await cache.refreshSession(sessionId);
      toast.success('已取消排队');
    } catch (error) {
      toast.error(error instanceof Error ? error.message : '取消排队失败');
    } finally {
      setCancelling(false);
    }
  };

  return (
    <>
      <div
        role="status"
        className="flex flex-wrap items-center justify-between gap-2 rounded-xl border border-dashed border-border bg-muted/40 px-3.5 py-2.5 text-xs text-muted-foreground"
      >
        <div className="flex min-w-0 items-center gap-2">
          <Clock className="size-3.5 shrink-0 text-primary" aria-hidden="true" />
          <span>排队等待中，前方回答完成后将自动开始</span>
        </div>
        <div className="flex shrink-0 items-center gap-1">
          {!data.isHandoff && (
            <Button
              type="button"
              variant="ghost"
              size="xs"
              disabled={cancelling}
              aria-label="编辑排队指令"
              onClick={() => setEditOpen(true)}
            >
              <PencilLine className="size-3" aria-hidden="true" />
              编辑指令
            </Button>
          )}
          <Button
            type="button"
            variant="ghost"
            size="xs"
            loading={cancelling}
            aria-label="取消排队"
            className="text-muted-foreground hover:text-destructive"
            onClick={() => void handleCancelQueued()}
          >
            <X className="size-3" aria-hidden="true" />
            取消排队
          </Button>
        </div>
      </div>

      {editOpen && (
        <EditQueuedRunDialog
          open={editOpen}
          onOpenChange={setEditOpen}
          runId={data.runId}
          version={data.version}
          initialText={data.initialText}
          onSaved={() => (sessionId ? cache.refreshSession(sessionId) : undefined)}
        />
      )}
    </>
  );
});

const AnswerHeader = memo(function AnswerHeader({ reply, turn }: { reply?: Reply; turn?: Turn }) {
  const { agentName } = useChatActions();
  const responderName =
    reply?.agentName ||
    (turn?.question.mentionedAgents.length === 1
      ? turn.question.mentionedAgents[0].name
      : undefined) ||
    agentName;
  const isHandoff = Boolean(reply?.handoffFromRunId || reply?.handoffFromAgentName);

  return (
    <AgentMessageHeader
      name={responderName}
      handoff={
        isHandoff
          ? {
              fromName: reply?.handoffFromAgentName || '专职 AI员工',
              reason: reply?.handoffReason || undefined,
            }
          : null
      }
    />
  );
});

/** 提问的操作：发送时间、复制、编辑后重新发送。 */
const QuestionActions = memo(function QuestionActions({ turn }: { turn: Turn }) {
  const canEdit = useAuiState((s) => s.thread.capabilities.edit);
  const rewindable = canRewindTurn(turn);

  return (
    <ActionBarPrimitive.Root hideWhenRunning className={MESSAGE_HOVER_BAR_CLASS}>
      {turn.question.createTime && (
        <time className="text-xs text-[var(--nw-text-tertiary)]">
          {formatTime(turn.question.createTime)}
        </time>
      )}
      <div className="flex items-center gap-1">
        {turn.question.content.trim().length > 0 && (
          <CopyActionButton text={turn.question.content} />
        )}
        {canEdit && turn.question.content.trim().length > 0 &&
          (rewindable ? (
            <Tooltip>
              <ActionBarPrimitive.Edit asChild>
                <TooltipTrigger
                  render={
                    <Button
                      type="button"
                      variant="ghost"
                      size="icon-xs"
                      aria-label="编辑后重新发送"
                      className={MESSAGE_ACTION_BUTTON_CLASS}
                    />
                  }
                >
                  <PencilLine className="size-3.5" />
                </TooltipTrigger>
              </ActionBarPrimitive.Edit>
              <TooltipContent>
                编辑后重新发送（将回退本轮及后续对话，工作区文件与已执行的外部工具操作不会撤销）
              </TooltipContent>
            </Tooltip>
          ) : (
            <Tooltip>
              <TooltipTrigger render={<span className="inline-flex" />}>
                <Button
                  type="button"
                  variant="ghost"
                  size="icon-xs"
                  disabled
                  aria-label="分叉继承的历史消息不支持编辑重发"
                  className={MESSAGE_ACTION_BUTTON_CLASS}
                >
                  <PencilLine className="size-3.5" />
                </Button>
              </TooltipTrigger>
              <TooltipContent>分叉继承的历史消息不支持编辑重发</TooltipContent>
            </Tooltip>
          ))}
      </div>
    </ActionBarPrimitive.Root>
  );
});

const AnswerActions = memo(function AnswerActions({ reply, turn }: { reply: Reply; turn: Turn }) {
  const canReload = useAuiState((s) => s.thread.capabilities.reload);
  const rewindable = canRewindTurn(turn);
  const feedback = () => toast.info('回答反馈暂未开放');

  return (
    <ActionBarPrimitive.Root hideWhenRunning className={cn(MESSAGE_HOVER_BAR_CLASS, 'gap-3')}>
      <div className="flex items-center gap-1">
        <CopyActionButton text={answerOf(reply)} />
        {canReload &&
          (rewindable ? (
            <Tooltip>
              <ActionBarPrimitive.Reload asChild>
                <TooltipTrigger
                  render={
                    <Button
                      type="button"
                      variant="ghost"
                      size="icon-xs"
                      aria-label="重新生成"
                      className={MESSAGE_ACTION_BUTTON_CLASS}
                    />
                  }
                >
                  <RotateCw className="size-3.5" />
                </TooltipTrigger>
              </ActionBarPrimitive.Reload>
              <TooltipContent>
                重新生成（将回退本轮及后续对话，工作区文件与已执行的外部工具操作不会撤销）
              </TooltipContent>
            </Tooltip>
          ) : (
            <Tooltip>
              <TooltipTrigger render={<span className="inline-flex" />}>
                <Button
                  type="button"
                  variant="ghost"
                  size="icon-xs"
                  disabled
                  aria-label="分叉继承的历史消息不支持重新生成"
                  className={MESSAGE_ACTION_BUTTON_CLASS}
                >
                  <RotateCw className="size-3.5" />
                </Button>
              </TooltipTrigger>
              <TooltipContent>分叉继承的历史消息不支持重新生成</TooltipContent>
            </Tooltip>
          ))}
        <Tooltip>
          <TooltipTrigger
            render={
              <Button
                type="button"
                variant="ghost"
                size="icon-xs"
                aria-label="有帮助"
                onClick={feedback}
                className={MESSAGE_ACTION_BUTTON_CLASS}
              />
            }
          >
            <ThumbsUp className="size-3.5" />
          </TooltipTrigger>
          <TooltipContent>有帮助</TooltipContent>
        </Tooltip>
        <Tooltip>
          <TooltipTrigger
            render={
              <Button
                type="button"
                variant="ghost"
                size="icon-xs"
                aria-label="待改进"
                onClick={feedback}
                className={MESSAGE_ACTION_BUTTON_CLASS}
              />
            }
          >
            <ThumbsDown className="size-3.5" />
          </TooltipTrigger>
          <TooltipContent>待改进</TooltipContent>
        </Tooltip>
      </div>
      {reply.totalTokens !== undefined && (
        <span className="inline-flex items-center gap-1 text-xs text-[var(--nw-text-tertiary)]">
          <Database className="size-3" />
          用量 {formatTokens(reply.totalTokens)}
        </span>
      )}
      {reply.finishedAt && (
        <time className="text-xs text-[var(--nw-text-tertiary)]">
          {formatTime(reply.finishedAt)}
        </time>
      )}
    </ActionBarPrimitive.Root>
  );
});
