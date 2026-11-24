import {
  ActionBarPrimitive,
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
import { memo, useCallback, useRef, useState, type UIEvent } from 'react';
import { toast } from 'sonner';
import { terminalStates } from '@/api/chat';
import { CopyActionButton } from '@/components/CopyActionButton';
import { Alert, AlertTitle } from '@/components/ui/alert';
import { Button } from '@/components/ui/button';
import { Tooltip, TooltipContent, TooltipTrigger } from '@/components/ui/tooltip';
import { formatTime } from '@/utils/format';
import { ApprovalCard } from './ApprovalCard';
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
import type {
  ApprovalPartData,
  ArtifactsPartData,
  NoticePartData,
  ProcessPartData,
} from './yPointRuntime';

/** 离底部小于该距离视为“在底部”。 */
const BOTTOM_THRESHOLD = 80;

/** 提问顶部越过视口顶部下方这段距离，即视为进入该轮（跳转后提问停在顶部，正好落在线内）。 */
const CURRENT_OFFSET = 96;

interface Props {
  turns: Turn[];
  /** 是否显示右侧的提问锚点（文件栏打开时不显示）。 */
  showNav: boolean;
}

export function MessageList({ turns, showNav }: Props) {
  const viewportRef = useRef<HTMLDivElement>(null);
  const { sessionId } = useChatActions();
  const [atBottom, setAtBottom] = useState(true);
  const [current, setCurrent] = useState(0);
  const liveRunId = useLiveRuns((s) => s.runs[sessionId]?.runId);

  const scrollToBottom = useCallback(() => {
    const el = viewportRef.current;
    if (!el) return;
    el.scrollTo({ top: el.scrollHeight, behavior: 'smooth' });
  }, []);

  /** 提问锚点高亮视口顶部所在的那一轮；停在底部时为最新一轮。 */
  const trackCurrent = useCallback(() => {
    const el = viewportRef.current;
    if (!el) return;
    const line = el.getBoundingClientRect().top + CURRENT_OFFSET;
    const markers = el.querySelectorAll<HTMLElement>('[data-turn-index]');
    const index = [...markers].findLastIndex((node) => node.getBoundingClientRect().top <= line);
    setCurrent(Math.max(0, index));
  }, []);

  const handleScroll = (event: UIEvent<HTMLDivElement>) => {
    const el = event.currentTarget;
    setAtBottom(el.scrollHeight - el.scrollTop - el.clientHeight < BOTTOM_THRESHOLD);
    trackCurrent();
  };

  const jumpTo = useCallback((turn: Turn) => {
    const el = viewportRef.current;
    if (!el) return;
    const target = [...el.querySelectorAll<HTMLElement>('[data-turn-id]')].find(
      (node) => node.dataset.turnId === turn.runId,
    );
    target?.scrollIntoView({ behavior: 'smooth', block: 'start' });
  }, []);

  return (
    <ThreadPrimitive.Root className="relative h-full">
      <ThreadPrimitive.Viewport
        ref={viewportRef}
        onScroll={handleScroll}
        className="flex h-full flex-col gap-6 overflow-y-auto px-4 pt-6 pb-8 md:px-[max(16px,calc((100%-var(--nw-content-width))/2))]"
      >
        <ThreadPrimitive.Messages
          components={{
            UserMessage,
            EditComposer,
            AssistantMessage,
          }}
        />
      </ThreadPrimitive.Viewport>

      {showNav && (
        <TurnNav turns={turns} current={atBottom ? turns.length - 1 : current} onJump={jumpTo} />
      )}
      <ScrollToBottom
        visible={!atBottom}
        hasNew={liveRunId !== undefined}
        onClick={scrollToBottom}
      />
    </ThreadPrimitive.Root>
  );
}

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
        <div className="flex max-w-[80%] justify-end">
          <FileChips files={turn.question.attachments} />
        </div>
      )}
      <div className="max-w-[80%] rounded-2xl rounded-br-xs bg-[var(--nw-primary-subtle)] px-4 py-2.5 text-sm leading-[1.7] break-words whitespace-pre-wrap text-foreground">
        <MessagePrimitive.Parts />
      </div>
      {turn && <QuestionActions turn={turn} />}
    </MessagePrimitive.Root>
  );
});

const EditComposer = memo(function EditComposer() {
  return (
    <ComposerPrimitive.Root className="ml-auto flex w-full max-w-[80%] flex-col gap-2 rounded-lg border border-[var(--nw-primary-border)] bg-card p-3 shadow-xs">
      <ComposerPrimitive.Input
        aria-label="编辑提问"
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
                case 'y-point-approval': {
                  const data = part.data as ApprovalPartData;
                  return <ApprovalCard approval={data.approval} />;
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
    <div className="flex items-center gap-2 opacity-0 transition-opacity group-last:opacity-100 group-focus-within:opacity-100 group-hover:opacity-100">
      {turn.question.createTime && (
        <time className="text-xs text-[var(--nw-text-tertiary)]">
          {formatTime(turn.question.createTime)}
        </time>
      )}
      <div className="flex items-center gap-0.5">
        <CopyActionButton text={turn.question.content} />
        <Tooltip>
          <TooltipTrigger asChild>
            <ActionBarPrimitive.Edit asChild>
              <button
                type="button"
                aria-label="编辑后重新发送"
                className="inline-flex size-7 cursor-pointer items-center justify-center rounded-md text-muted-foreground transition-colors hover:bg-accent hover:text-foreground focus-visible:ring-2 focus-visible:ring-ring focus-visible:outline-none disabled:pointer-events-none disabled:opacity-40"
              >
                <PencilLine className="size-3.5" />
              </button>
            </ActionBarPrimitive.Edit>
          </TooltipTrigger>
          <TooltipContent>编辑后重新发送</TooltipContent>
        </Tooltip>
      </div>
    </div>
  );
});

const AnswerActions = memo(function AnswerActions({ reply }: { reply: Reply }) {
  const feedback = () => toast.info('回答反馈暂未开放');

  return (
    <div className="flex flex-wrap items-center gap-3 opacity-0 transition-opacity group-last:opacity-100 group-focus-within:opacity-100 group-hover:opacity-100">
      <div className="flex items-center gap-0.5">
        <CopyActionButton text={answerOf(reply)} />
        <Tooltip>
          <TooltipTrigger asChild>
            <ActionBarPrimitive.Reload asChild>
              <button
                type="button"
                aria-label="重新生成"
                className="inline-flex size-7 cursor-pointer items-center justify-center rounded-md text-muted-foreground transition-colors hover:bg-accent hover:text-foreground focus-visible:ring-2 focus-visible:ring-ring focus-visible:outline-none disabled:pointer-events-none disabled:opacity-40"
              >
                <RotateCw className="size-3.5" />
              </button>
            </ActionBarPrimitive.Reload>
          </TooltipTrigger>
          <TooltipContent>重新生成</TooltipContent>
        </Tooltip>
        <Tooltip>
          <TooltipTrigger asChild>
            <button
              type="button"
              aria-label="有帮助"
              onClick={feedback}
              className="inline-flex size-7 cursor-pointer items-center justify-center rounded-md text-muted-foreground transition-colors hover:bg-accent hover:text-foreground focus-visible:ring-2 focus-visible:ring-ring focus-visible:outline-none"
            >
              <ThumbsUp className="size-3.5" />
            </button>
          </TooltipTrigger>
          <TooltipContent>有帮助</TooltipContent>
        </Tooltip>
        <Tooltip>
          <TooltipTrigger asChild>
            <button
              type="button"
              aria-label="待改进"
              onClick={feedback}
              className="inline-flex size-7 cursor-pointer items-center justify-center rounded-md text-muted-foreground transition-colors hover:bg-accent hover:text-foreground focus-visible:ring-2 focus-visible:ring-ring focus-visible:outline-none"
            >
              <ThumbsDown className="size-3.5" />
            </button>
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
    </div>
  );
});
