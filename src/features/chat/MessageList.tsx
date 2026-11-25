import {
  ActionBarPrimitive,
  AuiIf,
  ComposerPrimitive,
  MessagePrimitive,
  ThreadPrimitive,
  useAuiState,
} from '@assistant-ui/react';
import {
  AlertCircle,
  Bot,
  Database,
  PencilLine,
  RotateCw,
  ThumbsDown,
  ThumbsUp,
} from 'lucide-react';
import { memo, useCallback, useEffect, useRef, useState, type ReactNode } from 'react';
import { toast } from 'sonner';
import { terminalStates } from '@/api/chat';
import { CopyActionButton } from '@/components/CopyActionButton';
import { Alert, AlertTitle } from '@/components/ui/alert';
import { Button } from '@/components/ui/button';
import { Tooltip, TooltipContent, TooltipTrigger } from '@/components/ui/tooltip';
import { formatTime } from '@/utils/format';
import { useChatActions } from './chatContext';
import { FileChips } from './FileChip';
import { formatTokens } from './format';
import { failureLabel } from './labels';
import { useLiveRuns } from './liveRuns';
import { ChatMarkdownText } from './Markdown';
import { answerOf, type Reply, type Turn } from './reply';
import { RunProcess } from './RunProcess';
import { ScrollToBottom } from './ScrollToBottom';
import { ThinkingIndicator } from './ThinkingIndicator';
import { TurnNav } from './TurnNav';
import type { ArtifactsPartData, NoticePartData, ProcessPartData } from './yPointRuntime';

/** 离底部小于该距离时，提问导航高亮最新一轮。 */
const BOTTOM_THRESHOLD = 80;

/** 提问顶部越过视口顶部下方这段距离，即视为进入该轮（跳转后提问停在顶部，正好落在线内）。 */
const CURRENT_OFFSET = 96;

interface Props {
  turns: Turn[];
  loading?: boolean;
  /** 是否显示右侧的提问锚点（文件栏打开时不显示）。 */
  showNav: boolean;
  skeleton?: ReactNode;
  footer: ReactNode;
}

export function MessageList({ turns, loading = false, showNav, skeleton, footer }: Props) {
  const viewportRef = useRef<HTMLDivElement>(null);
  const { sessionId } = useChatActions();
  const [atBottom, setAtBottom] = useState(true);
  const [current, setCurrent] = useState(0);
  const liveRunId = useLiveRuns((s) => s.runs[sessionId]?.runId);
  const lastTurnId = turns.at(-1)?.runId;
  const prevLastTurnRef = useRef<string | undefined>(lastTurnId);

  /** 提问锚点高亮视口顶部所在的那一轮；停在底部时为最新一轮。 */
  const trackCurrent = useCallback(() => {
    const el = viewportRef.current;
    if (!el) return;
    setAtBottom(el.scrollHeight - el.scrollTop - el.clientHeight < BOTTOM_THRESHOLD);
    const line = el.getBoundingClientRect().top + CURRENT_OFFSET;
    const markers = el.querySelectorAll<HTMLElement>('[data-turn-index]');
    const index = [...markers].findLastIndex((node) => node.getBoundingClientRect().top <= line);
    setCurrent(Math.max(0, index));
  }, []);

  useEffect(() => {
    const prev = prevLastTurnRef.current;
    prevLastTurnRef.current = lastTurnId;
    if (lastTurnId && lastTurnId !== prev && liveRunId === lastTurnId) {
      viewportRef.current?.scrollTo({
        top: viewportRef.current.scrollHeight,
        behavior: 'smooth',
      });
    }
  }, [lastTurnId, liveRunId]);

  const jumpTo = useCallback((turn: Turn) => {
    const el = viewportRef.current;
    if (!el) return;
    const target = [...el.querySelectorAll<HTMLElement>('[data-turn-id]')].find(
      (node) => node.dataset.turnId === turn.runId,
    );
    if (!target) return;
    // 仅滚动消息视口自身，防止 scrollIntoView 连带滚动外层分栏容器导致页头移出视口
    const top =
      target.getBoundingClientRect().top - el.getBoundingClientRect().top + el.scrollTop - 24;
    el.scrollTo({ top: Math.max(0, top), behavior: 'smooth' });
  }, []);

  return (
    <div className="relative flex min-h-0 flex-1 flex-col overflow-hidden">
      <ThreadPrimitive.Viewport
        ref={viewportRef}
        onScroll={trackCurrent}
        className="relative flex min-h-0 flex-1 flex-col overflow-x-hidden overflow-y-auto"
      >
        <div className="mx-auto flex w-full max-w-[calc(var(--nw-content-width)+48px)] flex-1 flex-col px-3 pt-6 md:px-6">
          {loading ? (
            skeleton
          ) : (
            <div className="flex flex-col gap-6 pb-6 empty:hidden">
              <ThreadPrimitive.Messages>{() => <ThreadMessage />}</ThreadPrimitive.Messages>
            </div>
          )}

          <ThreadPrimitive.ViewportFooter className="sticky bottom-0 z-10 mt-auto flex flex-col bg-background pt-1 pb-[max(0.75rem,env(safe-area-inset-bottom))] before:pointer-events-none before:absolute before:inset-x-0 before:-top-7 before:h-7 before:bg-gradient-to-b before:from-transparent before:to-background md:pb-4">
            <ScrollToBottom hasNew={liveRunId !== undefined} />
            {footer}
          </ThreadPrimitive.ViewportFooter>
        </div>
      </ThreadPrimitive.Viewport>

      {showNav && !loading && (
        <TurnNav turns={turns} current={atBottom ? turns.length - 1 : current} onJump={jumpTo} />
      )}
    </div>
  );
}

const ThreadMessage = memo(function ThreadMessage() {
  const role = useAuiState((s) => s.message.role);
  const isEditing = useAuiState((s) => s.message.composer.isEditing);

  if (isEditing) return <EditComposer />;
  if (role === 'user') return <UserMessage />;
  return <AssistantMessage />;
});

const UserMessage = memo(function UserMessage() {
  const turn = useAuiState((s) => s.message.metadata.custom?.turn as Turn | undefined);
  const index = useAuiState((s) => s.message.index);

  return (
    <MessagePrimitive.Root
      data-turn-id={turn?.runId}
      data-turn-index={Math.floor(index / 2)}
      className="group flex scroll-mt-6 flex-col items-end gap-2"
    >
      {turn && turn.question.attachments.length > 0 && (
        <div className="flex max-w-[88%] justify-end md:max-w-[80%]">
          <FileChips files={turn.question.attachments} />
        </div>
      )}
      <div className="max-w-[88%] rounded-2xl rounded-br-xs bg-[var(--nw-primary-subtle)] px-4 py-2.5 text-sm leading-[1.7] break-words whitespace-pre-wrap text-foreground md:max-w-[80%]">
        <MessagePrimitive.Parts />
      </div>
      {turn && <QuestionActions turn={turn} />}
    </MessagePrimitive.Root>
  );
});

const EditComposer = memo(function EditComposer() {
  return (
    <MessagePrimitive.Root className="flex flex-col">
      <ComposerPrimitive.Root className="ml-auto flex w-full max-w-[92%] flex-col gap-2 rounded-lg border border-[var(--nw-primary-border)] bg-card p-3 shadow-xs md:max-w-[80%]">
        <ComposerPrimitive.Input
          aria-label="编辑提问"
          autoFocus
          minRows={2}
          maxRows={8}
          className="w-full resize-none bg-transparent text-sm leading-relaxed text-foreground outline-none placeholder:text-muted-foreground"
        />
        <div className="flex justify-end gap-2">
          <ComposerPrimitive.Cancel asChild>
            <Button type="button" variant="outline" size="sm">
              取消
            </Button>
          </ComposerPrimitive.Cancel>
          <ComposerPrimitive.Send asChild>
            <Button type="button" size="sm">
              发送
            </Button>
          </ComposerPrimitive.Send>
        </div>
      </ComposerPrimitive.Root>
    </MessagePrimitive.Root>
  );
});

const AssistantMessage = memo(function AssistantMessage() {
  const reply = useAuiState((s) => s.message.metadata.custom?.reply as Reply | undefined);
  const turn = useAuiState((s) => s.message.metadata.custom?.turn as Turn | undefined);
  const finished = reply ? terminalStates.has(reply.state) : false;

  return (
    <MessagePrimitive.Root className="group flex min-w-0 flex-col gap-3">
      <AnswerHeader />

      <div className="flex min-w-0 flex-col gap-3">
        <AuiIf
          condition={(s) => s.message.status?.type === 'running' && s.message.parts.length === 0}
        >
          <ThinkingIndicator />
        </AuiIf>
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
                      <AlertCircle />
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

      {finished && reply && turn && <AnswerActions reply={reply} />}
    </MessagePrimitive.Root>
  );
});

const AnswerHeader = memo(function AnswerHeader() {
  const { agentName } = useChatActions();
  return (
    <div className="flex items-center gap-2">
      <span className="inline-flex size-7 items-center justify-center rounded-lg bg-[var(--nw-primary-subtle)] text-primary">
        <Bot className="size-4" />
      </span>
      <span className="text-sm font-semibold text-foreground">{agentName}</span>
    </div>
  );
});

/** 提问的操作：发送时间、复制、编辑后重新发送。 */
const QuestionActions = memo(function QuestionActions({ turn }: { turn: Turn }) {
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
      <div className="flex items-center gap-0.5">
        <CopyActionButton text={turn.question.content} />
        <Tooltip>
          <ActionBarPrimitive.Edit asChild>
            <TooltipTrigger
              render={
                <button
                  type="button"
                  aria-label="编辑后重新发送"
                  className="inline-flex size-7 cursor-pointer items-center justify-center rounded-md text-muted-foreground transition-colors hover:bg-accent hover:text-foreground focus-visible:ring-2 focus-visible:ring-ring focus-visible:outline-none disabled:pointer-events-none disabled:opacity-40"
                />
              }
            >
              <PencilLine className="size-3.5" />
            </TooltipTrigger>
          </ActionBarPrimitive.Edit>
          <TooltipContent>编辑后重新发送</TooltipContent>
        </Tooltip>
      </div>
    </ActionBarPrimitive.Root>
  );
});

const AnswerActions = memo(function AnswerActions({ reply }: { reply: Reply }) {
  const feedback = () => toast.info('回答反馈暂未开放');

  return (
    <ActionBarPrimitive.Root
      hideWhenRunning
      className="flex min-h-7 flex-wrap items-center gap-3 opacity-0 transition-opacity group-last:opacity-100 group-focus-within:opacity-100 group-hover:opacity-100"
    >
      <div className="flex items-center gap-0.5">
        <CopyActionButton text={answerOf(reply)} />
        <Tooltip>
          <ActionBarPrimitive.Reload asChild>
            <TooltipTrigger
              render={
                <button
                  type="button"
                  aria-label="重新生成"
                  className="inline-flex size-7 cursor-pointer items-center justify-center rounded-md text-muted-foreground transition-colors hover:bg-accent hover:text-foreground focus-visible:ring-2 focus-visible:ring-ring focus-visible:outline-none disabled:pointer-events-none disabled:opacity-40"
                />
              }
            >
              <RotateCw className="size-3.5" />
            </TooltipTrigger>
          </ActionBarPrimitive.Reload>
          <TooltipContent>重新生成</TooltipContent>
        </Tooltip>
        <Tooltip>
          <TooltipTrigger
            render={
              <button
                type="button"
                aria-label="有帮助"
                onClick={feedback}
                className="inline-flex size-7 cursor-pointer items-center justify-center rounded-md text-muted-foreground transition-colors hover:bg-accent hover:text-foreground focus-visible:ring-2 focus-visible:ring-ring focus-visible:outline-none"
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
              <button
                type="button"
                aria-label="待改进"
                onClick={feedback}
                className="inline-flex size-7 cursor-pointer items-center justify-center rounded-md text-muted-foreground transition-colors hover:bg-accent hover:text-foreground focus-visible:ring-2 focus-visible:ring-ring focus-visible:outline-none"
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
