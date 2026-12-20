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
import { MemberAvatar } from '@/components/EntityAvatar';
import { Alert, AlertTitle } from '@/components/ui/alert';
import { Badge } from '@/components/ui/badge';
import { Button } from '@/components/ui/button';
import {
  Dialog,
  DialogContent,
  DialogDescription,
  DialogFooter,
  DialogHeader,
  DialogTitle,
} from '@/components/ui/dialog';
import { Textarea } from '@/components/ui/textarea';
import { Tooltip, TooltipContent, TooltipTrigger } from '@/components/ui/tooltip';
import { cn } from '@/lib/utils';
import { formatTime } from '@/utils/format';
import { useChatActions } from './chatContext';
import { FileChips } from './FileChip';
import { formatTokens } from './format';
import { failureLabel } from './labels';
import { ChatMarkdownText } from './Markdown';
import { useChatCache } from './queries';
import { answerOf, canRewindTurn, type Reply, type Turn } from './reply';
import { RunProcess } from './RunProcess';
import { ThinkingIndicator } from './ThinkingIndicator';
import type {
  ArtifactsPartData,
  NoticePartData,
  ProcessPartData,
  QueuedPartData,
} from './yPointRuntime';

/** 元贝用户提问气泡：携带轮次定位标记、附件芯片与复制/编辑重发操作栏。 */
export const YPointUserMessage = memo(function YPointUserMessage() {
  const turn = useAuiState((s) => s.message.metadata.custom?.turn as Turn | undefined);
  const index = useAuiState((s) => s.message.index);
  const [expanded, setExpanded] = useState(false);

  const isDelegation = Boolean(turn?.question.delegation);
  const isHandoff = Boolean(turn?.question.handoffFromRunId);
  const content = turn?.question.content ?? '';
  const isLongDelegation = isDelegation && (content.length > 180 || content.split('\n').length > 4);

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
        className="flex scroll-mt-6 flex-col items-start gap-1.5"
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
      className="group flex scroll-mt-6 flex-col items-end gap-2"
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
        <div className="flex max-w-[88%] justify-end md:max-w-[80%]">
          <FileChips files={turn.question.attachments} />
        </div>
      )}
      <div className="max-w-[88%] rounded-2xl rounded-br-xs bg-[var(--nw-primary-subtle)] px-4 py-2 text-ui leading-relaxed break-words whitespace-pre-wrap text-foreground md:max-w-[80%]">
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
      </div>
      {turn && <QuestionActions turn={turn} />}
    </MessagePrimitive.Root>
  );
});

/** 元贝助手回答消息：呈现 AI员工身份、运行过程折叠卡、流式 Markdown、产物及操作栏。 */
export const YPointAssistantMessage = memo(function YPointAssistantMessage() {
  const reply = useAuiState((s) => s.message.metadata.custom?.reply as Reply | undefined);
  const turn = useAuiState((s) => s.message.metadata.custom?.turn as Turn | undefined);
  const finished = reply ? terminalStates.has(reply.state) : false;

  return (
    <MessagePrimitive.Root className="group flex min-w-0 flex-col gap-3">
      <AnswerHeader reply={reply} turn={turn} />

      <div className="flex min-w-0 flex-col gap-3">
        <MessagePrimitive.Parts>
          {({ part }) => {
            if (part.type === 'text') {
              if (part.status?.type === 'running' && part.text === '') {
                return <ThinkingIndicator />;
              }
              return <ChatMarkdownText />;
            }
            if (part.type === 'data') {
              switch (part.name) {
                case 'y-point-process': {
                  const data = part.data as ProcessPartData;
                  return <RunProcess key={data.reply.runId} reply={data.reply} />;
                }
                case 'y-point-queued': {
                  const data = part.data as QueuedPartData;
                  return <QueuedStatusBar key={data.runId} data={data} />;
                }
                case 'y-point-notice': {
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
                case 'y-point-artifacts': {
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
  const [draftText, setDraftText] = useState(data.initialText);
  const [saving, setSaving] = useState(false);
  const [cancelling, setCancelling] = useState(false);

  const handleOpenEdit = () => {
    setDraftText(data.initialText);
    setEditOpen(true);
  };

  const handleSave = async () => {
    const trimmed = draftText.trim();
    if (!trimmed) {
      toast.warning('请输入指令内容');
      return;
    }
    setSaving(true);
    try {
      await runApi.updateQueued(data.runId, trimmed, data.version);
      if (sessionId) await cache.refreshSession(sessionId);
      setEditOpen(false);
      toast.success('已更新排队指令');
    } catch (error) {
      toast.error(error instanceof Error ? error.message : '更新排队指令失败');
    } finally {
      setSaving(false);
    }
  };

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
              onClick={handleOpenEdit}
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
            disabled={saving}
            aria-label="取消排队"
            className="text-muted-foreground hover:text-destructive"
            onClick={() => void handleCancelQueued()}
          >
            <X className="size-3" aria-hidden="true" />
            取消排队
          </Button>
        </div>
      </div>

      <Dialog open={editOpen} onOpenChange={setEditOpen}>
        <DialogContent className="sm:max-w-lg">
          <DialogHeader>
            <DialogTitle>编辑排队指令</DialogTitle>
            <DialogDescription>
              修改尚未开始执行的指令内容，保存后将按新指令自动排队执行。
            </DialogDescription>
          </DialogHeader>
          <Textarea
            rows={5}
            value={draftText}
            disabled={saving}
            onChange={(e) => setDraftText(e.target.value)}
            placeholder="请输入修改后的问题或指令"
          />
          <DialogFooter>
            <Button
              type="button"
              variant="outline"
              disabled={saving}
              onClick={() => setEditOpen(false)}
            >
              取消
            </Button>
            <Button type="button" loading={saving} onClick={() => void handleSave()}>
              保存
            </Button>
          </DialogFooter>
        </DialogContent>
      </Dialog>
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
  const handoffLabel = `由 ${reply?.handoffFromAgentName || '专职 AI员工'} 转交`;

  const handoffBadge = (
    <Badge
      variant="outline"
      className="border-[var(--nw-primary-border)] bg-[var(--nw-primary-subtle)] font-normal text-primary"
    >
      <ArrowRightLeft className="mr-1 size-3" aria-hidden="true" />
      {handoffLabel}
    </Badge>
  );

  return (
    <div className="flex flex-wrap items-center gap-2">
      <MemberAvatar
        name={responderName}
        kind="agent"
        size="sm"
        showAgentCornerBadge={false}
        className="size-7 rounded-lg"
      />
      <span className="text-ui font-semibold text-foreground">{responderName}</span>
      {isHandoff &&
        (reply?.handoffReason ? (
          <Tooltip>
            <TooltipTrigger render={<span className="inline-flex" />}>
              {handoffBadge}
            </TooltipTrigger>
            <TooltipContent>{reply.handoffReason}</TooltipContent>
          </Tooltip>
        ) : (
          handoffBadge
        ))}
    </div>
  );
});

const ACTION_BUTTON_CLASS = 'size-7 text-muted-foreground hover:text-foreground';

/** 提问的操作：发送时间、复制、编辑后重新发送。 */
const QuestionActions = memo(function QuestionActions({ turn }: { turn: Turn }) {
  const canEdit = useAuiState((s) => s.thread.capabilities.edit);
  const rewindable = canRewindTurn(turn);

  return (
    <ActionBarPrimitive.Root
      hideWhenRunning
      className="flex min-h-7 items-center gap-2 opacity-0 transition-opacity group-last:opacity-100 group-focus-within:opacity-100 group-hover:opacity-100"
    >
      {turn.question.createTime && (
        <time className="text-xs text-[var(--nw-text-tertiary)]">
          {formatTime(turn.question.createTime)}
        </time>
      )}
      <div className="flex items-center gap-1">
        <CopyActionButton text={turn.question.content} />
        {canEdit &&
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
                      className={ACTION_BUTTON_CLASS}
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
                  className={ACTION_BUTTON_CLASS}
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
    <ActionBarPrimitive.Root
      hideWhenRunning
      className="flex min-h-7 flex-wrap items-center gap-3 opacity-0 transition-opacity group-last:opacity-100 group-focus-within:opacity-100 group-hover:opacity-100"
    >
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
                      className={ACTION_BUTTON_CLASS}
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
                  className={ACTION_BUTTON_CLASS}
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
                className={ACTION_BUTTON_CLASS}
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
                className={ACTION_BUTTON_CLASS}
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
