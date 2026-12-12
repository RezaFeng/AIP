import { ActionBarPrimitive, MessagePrimitive, useAuiState } from '@assistant-ui/react';
import {
  AlertCircle,
  Bot,
  Database,
  PencilLine,
  RotateCw,
  ThumbsDown,
  ThumbsUp,
} from 'lucide-react';
import { memo, useState } from 'react';
import { toast } from 'sonner';
import { terminalStates } from '@/api/chat';
import { CopyActionButton } from '@/components/CopyActionButton';
import { Alert, AlertTitle } from '@/components/ui/alert';
import { Badge } from '@/components/ui/badge';
import { Button } from '@/components/ui/button';
import { Tooltip, TooltipContent, TooltipTrigger } from '@/components/ui/tooltip';
import { cn } from '@/lib/utils';
import { formatTime } from '@/utils/format';
import { useChatActions } from './chatContext';
import { FileChips } from './FileChip';
import { formatTokens } from './format';
import { failureLabel } from './labels';
import { ChatMarkdownText } from './Markdown';
import { answerOf, type Reply, type Turn } from './reply';
import { RunProcess } from './RunProcess';
import { ThinkingIndicator } from './ThinkingIndicator';
import type { ArtifactsPartData, NoticePartData, ProcessPartData } from './yPointRuntime';

/** 南枢用户提问气泡：携带轮次定位标记、附件芯片与复制/编辑重发操作栏。 */
export const YPointUserMessage = memo(function YPointUserMessage() {
  const turn = useAuiState((s) => s.message.metadata.custom?.turn as Turn | undefined);
  const index = useAuiState((s) => s.message.index);
  const [expanded, setExpanded] = useState(false);

  const isDelegation = Boolean(turn?.question.delegation);
  const content = turn?.question.content ?? '';
  const isLongDelegation = isDelegation && (content.length > 180 || content.split('\n').length > 4);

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
      <div className="max-w-[88%] rounded-2xl rounded-br-xs bg-[var(--nw-primary-subtle)] px-4 py-2 text-sm leading-relaxed break-words whitespace-pre-wrap text-foreground md:max-w-[80%]">
        <div className={cn(isLongDelegation && !expanded && 'line-clamp-3')}>
          <MessagePrimitive.Parts />
        </div>
        {isLongDelegation && (
          <button
            type="button"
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

/** 南枢助手回答消息：呈现 AI员工身份、运行过程折叠卡、流式 Markdown、产物及操作栏。 */
export const YPointAssistantMessage = memo(function YPointAssistantMessage() {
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

const ACTION_BUTTON_CLASS = 'size-7 text-muted-foreground hover:text-foreground';

/** 提问的操作：发送时间、复制、编辑后重新发送。 */
const QuestionActions = memo(function QuestionActions({ turn }: { turn: Turn }) {
  const canEdit = useAuiState((s) => s.thread.capabilities.edit);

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
        {canEdit && (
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
            <TooltipContent>编辑后重新发送</TooltipContent>
          </Tooltip>
        )}
      </div>
    </ActionBarPrimitive.Root>
  );
});

const AnswerActions = memo(function AnswerActions({ reply }: { reply: Reply }) {
  const canReload = useAuiState((s) => s.thread.capabilities.reload);
  const feedback = () => toast.info('回答反馈暂未开放');

  return (
    <ActionBarPrimitive.Root
      hideWhenRunning
      className="flex min-h-7 flex-wrap items-center gap-3 opacity-0 transition-opacity group-last:opacity-100 group-focus-within:opacity-100 group-hover:opacity-100"
    >
      <div className="flex items-center gap-1">
        <CopyActionButton text={answerOf(reply)} />
        {canReload && (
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
            <TooltipContent>重新生成</TooltipContent>
          </Tooltip>
        )}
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
