import { ShimmeringText } from '@animate-ui/react/primitives/texts/shimmering';
import { SlidingNumber } from '@animate-ui/react/primitives/texts/sliding-number';
import {
  ArrowUpRight,
  Bot,
  Brain,
  ChevronDown,
  CircleAlert,
  ListChecks,
  LoaderCircle,
  MessageSquarePlus,
  MessageSquareText,
  Plug,
  Sparkles,
  Wrench,
  type LucideIcon,
} from 'lucide-react';
import { useEffect, useRef, useState } from 'react';
import { terminalStates, type CallKind } from '@/api/chat';
import { LoadingDots } from '@/components/LoadingDots';
import { Badge } from '@/components/ui/badge';
import { Collapsible, CollapsibleContent, CollapsibleTrigger } from '@/components/ui/collapsible';
import { cn } from '@/lib/utils';
import { useChatActions } from './chatContext';
import { formatDuration } from './format';
import { callKindLabels, runStateLabels } from './labels';
import { useCallLabel } from './queries';
import { answerOf, processSteps, type Reply, type Step, type SubagentReply } from './reply';
import {
  subagentStateLabel,
  subagentStateTone,
  TONE_BADGE_CLASS,
  TONE_DOT_CLASS,
} from './subagentStatus';

const kindIcons: Record<CallKind, LucideIcon> = {
  skill: Sparkles,
  tool: Wrench,
  mcp: Plug,
  plan: ListChecks,
};

function phaseLabel(reply: Reply, steps: Step[], callLabel: (name: string) => string) {
  const isDelegationWait =
    reply.interruptKind === 'delegation' &&
    (reply.state === 'running' || reply.state === 'interrupted');
  if (reply.state !== 'running' && !isDelegationWait) {
    if (reply.state === 'interrupted' && reply.interruptKind === 'user_question') {
      return '等待你的回复';
    }
    return runStateLabels[reply.state];
  }
  const activeSubagent = reply.subagents.find((s) => !terminalStates.has(s.state));
  if (activeSubagent) return `正在协作：${activeSubagent.name}`;
  if (isDelegationWait) return '等待协作成员执行';
  const call = steps.findLast((s) => s.kind === 'call' && s.call.status === 'running');
  if (call?.kind === 'call') return `正在调用${callLabel(call.call.name)}`;
  return answerOf(reply) ? '正在回答' : runStateLabels.running;
}

const seconds = (from: number, to: number) => `${((to - from) / 1000).toFixed(1)} 秒`;

/**
 * 运行过程：按实际顺序列出公开思考、任务清单、中间说明、能力调用以及委派 AI员工协作卡片。
 */
export function RunProcess({ reply }: { reply: Reply }) {
  const callLabel = useCallLabel();
  const finished = terminalStates.has(reply.state);
  const [expanded, setExpanded] = useState<boolean>();
  const [userKeys, setUserKeys] = useState<string[]>();
  const elapsed = useElapsedSeconds(reply.startedAt, !finished);
  const steps = processSteps(reply);
  const hasSubagents = reply.subagents.length > 0;
  const last = steps.at(-1);
  const thinking =
    !finished && last?.kind === 'reasoning' && last.finishedAt === undefined && !answerOf(reply);
  const open = expanded ?? !finished;

  const expandable = steps.length > 0 || hasSubagents;
  if (!expandable && (!finished || reply.elapsedMs === undefined)) return null;

  const calls = steps.flatMap((s) => (s.kind === 'call' ? [s.call] : []));
  const failed = calls.filter((c) => c.status === 'failed').length;
  const expandedSet = new Set(userKeys ?? (thinking && last ? [last.id] : []));

  const toggleStep = (id: string, nextOpen: boolean) => {
    const next = new Set(expandedSet);
    if (nextOpen) next.add(id);
    else next.delete(id);
    setUserKeys([...next]);
  };

  return (
    <Collapsible
      open={open}
      onOpenChange={(next) => expandable && setExpanded(next)}
      className="rounded-lg border border-border bg-[var(--nw-surface-muted)]"
    >
      <CollapsibleTrigger
        render={
          <button
            type="button"
            disabled={!expandable}
            className={cn(
              'flex w-full items-center gap-2 px-3 py-2 text-left text-xs text-muted-foreground transition-colors outline-none focus-visible:ring-2 focus-visible:ring-ring',
              expandable ? 'cursor-pointer hover:text-foreground' : 'cursor-default',
            )}
          />
        }
      >
        <StepIcon icon={Brain} hint="运行过程" failed={finished && failed > 0} />
        <span className="flex min-w-0 flex-1 flex-wrap items-center gap-1">
          {finished ? (
            <span className="font-medium text-foreground">
              {phaseLabel(reply, steps, callLabel)}
              {reply.elapsedMs !== undefined && ` · 用时 ${formatDuration(reply.elapsedMs)}`}
            </span>
          ) : (
            <span className="inline-flex items-center gap-1.5 font-medium text-foreground">
              <ShimmeringText
                text={phaseLabel(reply, steps, callLabel)}
                color="var(--foreground)"
                shimmeringColor="var(--primary)"
                duration={1.4}
              />
              <span className="text-muted-foreground tabular-nums">
                · <SlidingNumber number={elapsed} /> 秒
              </span>
              <LoadingDots />
            </span>
          )}
          {calls.length > 0 && (
            <span className="text-[var(--nw-text-tertiary)]">
              · 调用 {calls.length} 项能力{failed > 0 && `，${failed} 项失败`}
            </span>
          )}
          {hasSubagents && (
            <span className="text-[var(--nw-text-tertiary)]">
              · 委派 {reply.subagents.length} 位 AI员工
            </span>
          )}
        </span>
        {expandable && (
          <ChevronDown
            className={cn(
              'size-4 shrink-0 text-muted-foreground transition-transform duration-200',
              open && 'rotate-180',
            )}
          />
        )}
      </CollapsibleTrigger>

      {expandable && (
        <CollapsibleContent>
          <div className="flex flex-col gap-2 border-t border-border/70 px-3 py-2.5">
            {steps.length > 0 && (
              <ul className="flex flex-col gap-2">
                {steps.map((step) => {
                  if (step.kind === 'reasoning') {
                    const active = thinking && step === last;
                    const stepOpen = expandedSet.has(step.id);
                    return (
                      <li key={step.id}>
                        <Collapsible
                          open={stepOpen}
                          onOpenChange={(next) => toggleStep(step.id, next)}
                        >
                          <CollapsibleTrigger
                            render={
                              <button
                                type="button"
                                className="flex w-full cursor-pointer items-center gap-2 py-0.5 text-left text-xs text-muted-foreground hover:text-foreground"
                              />
                            }
                          >
                            {active ? (
                              <LoaderCircle className="size-3.5 shrink-0 animate-spin text-primary motion-reduce:animate-pulse" />
                            ) : (
                              <StepIcon icon={Brain} hint="思考" />
                            )}
                            <span className="flex-1">
                              {step.startedAt && step.finishedAt
                                ? `已思考 ${Math.max(1, Math.round((step.finishedAt - step.startedAt) / 1000))} 秒`
                                : '思考过程'}
                            </span>
                            <ChevronDown
                              className={cn(
                                'size-3.5 transition-transform duration-200',
                                stepOpen && 'rotate-180',
                              )}
                            />
                          </CollapsibleTrigger>
                          <CollapsibleContent className="pt-1.5 pl-5">
                            <ReasoningText text={step.text} follow={active} />
                          </CollapsibleContent>
                        </Collapsible>
                      </li>
                    );
                  }

                  if (step.kind === 'text') {
                    const stepOpen = expandedSet.has(step.id);
                    return (
                      <li key={step.id}>
                        <Collapsible
                          open={stepOpen}
                          onOpenChange={(next) => toggleStep(step.id, next)}
                        >
                          <CollapsibleTrigger
                            render={
                              <button
                                type="button"
                                className="flex w-full cursor-pointer items-center gap-2 py-0.5 text-left text-xs text-muted-foreground hover:text-foreground"
                              />
                            }
                          >
                            <StepIcon icon={MessageSquareText} hint="说明" />
                            <span className="flex-1">说明</span>
                            <ChevronDown
                              className={cn(
                                'size-3.5 transition-transform duration-200',
                                stepOpen && 'rotate-180',
                              )}
                            />
                          </CollapsibleTrigger>
                          <CollapsibleContent className="pt-1.5 pl-5">
                            <p className="max-h-48 overflow-y-auto text-xs leading-relaxed whitespace-pre-wrap text-muted-foreground">
                              {step.text}
                            </p>
                          </CollapsibleContent>
                        </Collapsible>
                      </li>
                    );
                  }

                  if (step.kind === 'steering') {
                    return (
                      <li
                        key={step.id}
                        className="flex items-start gap-2 rounded-md bg-[var(--nw-primary-subtle)]/70 px-2 py-1.5 text-xs text-[var(--nw-type-accent)]"
                      >
                        <MessageSquarePlus className="mt-0.5 size-3.5 shrink-0" />
                        <span className="min-w-0 flex-1 break-words">
                          <span className="font-medium">已补充引导：</span>
                          {step.content}
                        </span>
                      </li>
                    );
                  }

                  const { call } = step;
                  const isFailed = call.status === 'failed';
                  const isWaiting = call.status === 'interrupted' && !finished;
                  const isRunning = call.status === 'running' || isWaiting;
                  const isMutedInterrupted =
                    call.status === 'interrupted' &&
                    finished &&
                    !call.name.toLowerCase().includes('delegate');
                  return (
                    <li key={step.id} className="flex flex-col gap-0.5 py-0.5 text-xs">
                      <div className="flex items-center gap-2">
                        {isRunning ? (
                          <LoaderCircle className="size-3.5 shrink-0 animate-spin text-primary motion-reduce:animate-pulse" />
                        ) : isFailed ? (
                          <CircleAlert className="size-3.5 shrink-0 text-[var(--nw-error)]" />
                        ) : (
                          <StepIcon icon={kindIcons[call.kind]} hint={callKindLabels[call.kind]} />
                        )}
                        <span
                          className={cn(
                            'min-w-0 flex-1 truncate',
                            isFailed
                              ? 'text-[var(--nw-error)]'
                              : isMutedInterrupted
                                ? 'text-muted-foreground'
                                : 'text-foreground',
                          )}
                        >
                          {callLabel(call.name)}
                          {call.summary && (
                            <span className="ml-1.5 text-[var(--nw-text-tertiary)]">
                              {call.summary}
                            </span>
                          )}
                          {call.finishedAt && (
                            <span className="ml-1.5 text-[var(--nw-text-tertiary)] tabular-nums">
                              {seconds(call.startedAt, call.finishedAt)}
                            </span>
                          )}
                        </span>
                      </div>
                      {call.failureReason && (
                        <p className="pl-5 text-xs text-[var(--nw-error)]">{call.failureReason}</p>
                      )}
                    </li>
                  );
                })}
              </ul>
            )}

            {hasSubagents && (
              <div className="flex flex-col gap-2">
                {reply.subagents.map((sub) => (
                  <SubagentCard key={sub.id} subagent={sub} callLabel={callLabel} />
                ))}
              </div>
            )}
          </div>
        </CollapsibleContent>
      )}
    </Collapsible>
  );
}

function SubagentCard({
  subagent,
  callLabel,
}: {
  subagent: SubagentReply;
  callLabel: (name: string) => string;
}) {
  const { openSubagent } = useChatActions();
  const [open, setOpen] = useState(false);
  const tone = subagentStateTone(subagent.state, subagent.interruptKind);
  const running = tone === 'running';
  const failed = tone === 'error';
  const hasDetail = Boolean(subagent.answer || subagent.calls.length);

  return (
    <Collapsible
      open={open}
      onOpenChange={(next) => hasDetail && setOpen(next)}
      className="rounded-md border border-border bg-card"
    >
      <div className="flex items-center gap-1 pr-2">
        <CollapsibleTrigger
          render={
            <button
              type="button"
              disabled={!hasDetail}
              className={cn(
                'flex min-w-0 flex-1 items-center gap-2 px-2.5 py-2 text-left text-xs outline-none focus-visible:ring-2 focus-visible:ring-ring',
                hasDetail ? 'cursor-pointer hover:bg-accent/40' : 'cursor-default',
              )}
            />
          }
        >
          {running ? (
            <LoaderCircle className="size-3.5 shrink-0 animate-spin text-primary motion-reduce:animate-pulse" />
          ) : failed ? (
            <CircleAlert className="size-3.5 shrink-0 text-[var(--nw-error)]" />
          ) : (
            <Bot className="size-3.5 shrink-0 text-primary" />
          )}
          <span className="min-w-0 flex-1 truncate font-medium text-foreground">
            {subagent.name}
          </span>
          {subagent.calls.length > 0 && (
            <span className="shrink-0 text-[var(--nw-text-tertiary)]">
              {subagent.calls.length} 次调用
            </span>
          )}
          {subagent.elapsedMs !== undefined && (
            <span className="shrink-0 text-[var(--nw-text-tertiary)] tabular-nums">
              {formatDuration(subagent.elapsedMs)}
            </span>
          )}
          {subagent.executionMode === 'background' && !terminalStates.has(subagent.state) && (
            <Badge variant="secondary" className="shrink-0 font-normal">
              后台
            </Badge>
          )}
          <Badge
            variant="outline"
            className={cn('shrink-0 gap-1 font-normal', TONE_BADGE_CLASS[tone])}
          >
            <span
              aria-hidden="true"
              className={cn('size-1.5 rounded-full', TONE_DOT_CLASS[tone])}
            />
            {subagentStateLabel(subagent.state, subagent.interruptKind)}
          </Badge>
          {hasDetail && (
            <ChevronDown
              className={cn(
                'size-3.5 shrink-0 text-muted-foreground transition-transform duration-200',
                open && 'rotate-180',
              )}
            />
          )}
        </CollapsibleTrigger>
        {subagent.threadId && (
          <button
            type="button"
            onClick={(event) => {
              event.stopPropagation();
              openSubagent({ threadId: subagent.threadId, title: subagent.name });
            }}
            className="inline-flex shrink-0 cursor-pointer items-center gap-0.5 rounded-md px-1.5 py-1 text-xs font-medium text-primary transition-colors hover:bg-[var(--nw-primary-subtle)]"
          >
            查看对话
            <ArrowUpRight className="size-3" />
          </button>
        )}
      </div>
      {hasDetail && (
        <CollapsibleContent className="flex flex-col gap-1.5 border-t border-border/70 px-3 py-2 text-xs">
          {subagent.calls.length > 0 && (
            <ul className="flex flex-col gap-1 text-muted-foreground">
              {subagent.calls.map((c) => (
                <li key={c.toolCallId} className="truncate">
                  · {callLabel(c.name)}
                </li>
              ))}
            </ul>
          )}
          {subagent.answer && (
            <p className="max-h-40 overflow-y-auto leading-relaxed whitespace-pre-wrap text-muted-foreground">
              {subagent.answer}
            </p>
          )}
        </CollapsibleContent>
      )}
    </Collapsible>
  );
}

interface StepIconProps {
  icon: LucideIcon;
  hint: string;
  failed?: boolean;
}

function StepIcon({ icon: Icon, hint, failed = false }: StepIconProps) {
  return (
    <span
      className={cn(
        'inline-flex shrink-0 items-center',
        failed ? 'text-[var(--nw-error)]' : 'text-primary',
      )}
      title={hint}
    >
      <Icon className="size-3.5" />
    </span>
  );
}

function useElapsedSeconds(startedAt: number | undefined, running: boolean) {
  const [mountedAt] = useState(() => Date.now());
  const [now, setNow] = useState(mountedAt);
  const start = startedAt ?? mountedAt;
  useEffect(() => {
    if (!running) return;
    const timer = setInterval(() => setNow(Date.now()), 1000);
    return () => clearInterval(timer);
  }, [running]);
  return Math.max(0, Math.round((now - start) / 1000));
}

function ReasoningText({ text, follow }: { text: string; follow: boolean }) {
  const box = useRef<HTMLParagraphElement>(null);
  const pinned = useRef(true);
  useEffect(() => {
    if (follow && pinned.current && box.current) box.current.scrollTop = box.current.scrollHeight;
  }, [text, follow]);
  const track = () => {
    const el = box.current;
    if (el) pinned.current = el.scrollHeight - el.scrollTop - el.clientHeight < 24;
  };
  return (
    <p
      ref={box}
      onScroll={track}
      className="max-h-48 overflow-y-auto text-xs leading-relaxed whitespace-pre-wrap text-muted-foreground"
    >
      {text}
    </p>
  );
}
