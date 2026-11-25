import { ShimmeringText } from '@animate-ui/react/primitives/texts/shimmering';
import { SlidingNumber } from '@animate-ui/react/primitives/texts/sliding-number';
import {
  BookOpen,
  Brain,
  ChevronDown,
  CircleAlert,
  LoaderCircle,
  MessageSquareText,
  Plug,
  Sparkles,
  Wrench,
  type LucideIcon,
} from 'lucide-react';
import { useEffect, useRef, useState } from 'react';
import { terminalStates, type CallKind } from '@/api/chat';
import { LoadingDots } from '@/components/LoadingDots';
import { Collapsible, CollapsibleContent, CollapsibleTrigger } from '@/components/ui/collapsible';
import { cn } from '@/lib/utils';
import { formatDuration } from './format';
import { callKindLabels, runStateLabels } from './labels';
import { useCallLabel } from './queries';
import { answerOf, processSteps, type Reply, type Step } from './reply';

const kindIcons: Record<CallKind, LucideIcon> = {
  skill: Sparkles,
  tool: Wrench,
  mcp: Plug,
  knowledge: BookOpen,
};

/** 摘要文案随阶段变化：思考中 → 正在回答 / 正在调用 X → 已完成（或已停止、运行失败）。 */
function phaseLabel(reply: Reply, steps: Step[], callLabel: (name: string) => string) {
  if (reply.state !== 'running') return runStateLabels[reply.state];
  const call = steps.findLast((s) => s.kind === 'call' && s.call.status === 'running');
  if (call?.kind === 'call') return `正在调用${callLabel(call.call.name)}`;
  return answerOf(reply) ? '正在回答' : runStateLabels.running;
}

const seconds = (from: number, to: number) => `${((to - from) / 1000).toFixed(1)} 秒`;

/**
 * 运行过程：按实际顺序列出公开思考、中间说明与每次技能 / 工具 / 连接器 / 知识库调用。
 * 运行中展开并计时，结束后折叠为摘要；正在进行的思考自动展开并跟随滚动，用户手动开合后以用户为准。
 */
export function RunProcess({ reply }: { reply: Reply }) {
  const callLabel = useCallLabel();
  const finished = terminalStates.has(reply.state);
  const [expanded, setExpanded] = useState<boolean>();
  const [userKeys, setUserKeys] = useState<string[]>();
  const elapsed = useElapsedSeconds(reply.startedAt, !finished);
  const steps = processSteps(reply);
  const last = steps.at(-1);
  // 思考中：最后一步是尚未结束的思考，且回答还没开始
  const thinking =
    !finished && last?.kind === 'reasoning' && last.finishedAt === undefined && !answerOf(reply);
  const open = expanded ?? !finished;

  // 没有过程步骤时仍显示一行“已完成 · 用时”；旧数据没有耗时则不显示
  if (steps.length === 0 && (!finished || reply.elapsedMs === undefined)) return null;
  const expandable = steps.length > 0;

  const calls = steps.flatMap((s) => (s.kind === 'call' ? [s.call] : []));
  const failed = calls.filter((c) => c.status === 'failed' || c.status === 'interrupted').length;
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
          <ul className="flex flex-col gap-2 border-t border-border/70 px-3 py-2.5">
            {steps.map((step) => {
              if (step.kind === 'reasoning') {
                const active = thinking && step === last;
                const stepOpen = expandedSet.has(step.id);
                return (
                  <li key={step.id}>
                    <Collapsible open={stepOpen} onOpenChange={(next) => toggleStep(step.id, next)}>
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
                      <CollapsibleContent className="pl-5 pt-1.5">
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
                    <Collapsible open={stepOpen} onOpenChange={(next) => toggleStep(step.id, next)}>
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
                      <CollapsibleContent className="pl-5 pt-1.5">
                        <p className="max-h-48 overflow-y-auto text-xs leading-relaxed whitespace-pre-wrap text-muted-foreground">
                          {step.text}
                        </p>
                      </CollapsibleContent>
                    </Collapsible>
                  </li>
                );
              }

              const { call } = step;
              const isRunning = call.status === 'running';
              const isFailed = call.status === 'failed' || call.status === 'interrupted';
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
                        isFailed ? 'text-[var(--nw-error)]' : 'text-foreground',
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

/** 运行已进行的秒数：从运行开始时间算起，切换对话后重新挂载也不会归零。 */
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

/** 思考内容在固定高度内滚动：增长时跟随到底部；用户向上滚动后暂停跟随，回到底部后恢复。 */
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
