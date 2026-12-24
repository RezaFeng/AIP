import {
  Bot,
  Brain,
  ChevronDown,
  CircleAlert,
  LoaderCircle,
  MessageSquareText,
} from 'lucide-react';
import { memo, useEffect, useRef, useState, type ReactNode } from 'react';
import { terminalStates } from '@/api/chat';
import { LoadingDots } from '@/components/LoadingDots';
import { Badge } from '@/components/ui/badge';
import { Collapsible, CollapsibleContent, CollapsibleTrigger } from '@/components/ui/collapsible';
import { useCallLabel } from '@/hooks/useCatalogQueries';
import { cn } from '@/lib/utils';
import { formatDuration } from '@/utils/format';
import { CallStep, StepIcon } from './CallStep';
import { useChatActions } from './chatContext';
import { callKindLabels, runStateLabels } from './labels';
import {
  answerOf,
  deriveStepAnchor,
  processSteps,
  type Reply,
  type Step,
  type SubagentReply,
} from './reply';
import { useRunReplay } from './runObserver';
import {
  isHumanInterrupt,
  isSystemWaitInterrupt,
  subagentStateLabel,
  subagentStateTone,
  TONE_BADGE_CLASS,
  TONE_DOT_CLASS,
} from './subagentStatus';
import { LiveElapsed } from './ThinkingIndicator';
import { activityTitle } from './toolActivity';

interface PhaseInfo {
  status: string;
  separator?: string;
  subject?: string;
  full: string;
}

function extractLiveSnippet(text: string): string {
  let end = text.length;
  let fallback = '';
  while (end > 0) {
    const nl = text.lastIndexOf('\n', end - 1);
    const cleaned = text
      .slice(nl + 1, end)
      .trim()
      .replace(/^([#>*\-•]+|\d+[.)、])\s*/, '')
      .replace(/\s+/g, ' ')
      .trim();
    if (cleaned.length >= 2) return cleaned;
    if (cleaned && !fallback) fallback = cleaned;
    end = nl;
  }
  return fallback;
}

function phaseInfo(
  reply: Reply,
  steps: Step[],
  callLabel: (name: string) => string,
  thinking: boolean,
  pendingThinking = false,
): PhaseInfo {
  if (pendingThinking) {
    return { status: '正在思考', full: '正在思考' };
  }
  const isSystemWait = isSystemWaitInterrupt(reply.state, reply.interruptKind);
  if (reply.state !== 'running' && !isSystemWait) {
    if (reply.state === 'interrupted' && reply.interruptKind === 'user_question') {
      return { status: '等待你的回复', full: '等待你的回复' };
    }
    if (reply.state === 'interrupted') {
      return { status: '等待审批确认', full: '等待审批确认' };
    }
    const label = runStateLabels[reply.state];
    return { status: label, full: label };
  }
  if (reply.interruptKind === 'external_event') {
    return { status: '等待外部事件', full: '等待外部事件' };
  }
  if (reply.executionPhase === 'sleeping' || reply.interruptKind === 'timer') {
    return { status: '定时等待唤醒', full: '定时等待唤醒' };
  }
  if (reply.executionPhase === 'compacting') {
    return { status: '整理上下文中', full: '整理上下文中' };
  }
  const activeSubagent = reply.subagents.find((s) => !terminalStates.has(s.state));
  if (activeSubagent) {
    return {
      status: '正在协作',
      separator: '：',
      subject: activeSubagent.name,
      full: `正在协作：${activeSubagent.name}`,
    };
  }
  if (reply.executionPhase === 'waiting_subagents' || reply.interruptKind === 'delegation') {
    return { status: '等待 AI员工', full: '等待 AI员工' };
  }
  const call = steps.findLast((s) => s.kind === 'call' && s.call.status === 'running');
  if (call?.kind === 'call') {
    const label = callLabel(call.call.name);
    return { status: '正在调用', separator: '', subject: label, full: `正在调用${label}` };
  }
  if (thinking || (!steps.length && !reply.subagents.length && !answerOf(reply))) {
    return { status: '正在思考', full: '正在思考' };
  }
  const activeTask = reply.taskList?.items?.find((item) => item.status === 'in_progress');
  if (activeTask?.title) {
    return {
      status: '正在执行',
      separator: '：',
      subject: activeTask.title,
      full: `正在执行：${activeTask.title}`,
    };
  }
  const label = answerOf(reply) ? '正在生成回答' : runStateLabels.running;
  return { status: label, full: label };
}

function liveStatusLine(
  reply: Reply,
  steps: Step[],
  callLabel: (name: string) => string,
  thinking: boolean,
): string | null {
  const finished = terminalStates.has(reply.state);
  if (finished) return null;

  if (reply.state === 'interrupted' && reply.interruptKind === 'user_question') {
    return '等待你补充信息后继续执行';
  }
  if (isHumanInterrupt(reply.state, reply.interruptKind)) {
    return '等待人工审批确认后继续执行';
  }
  if (reply.interruptKind === 'external_event') {
    return '等待外部事件回调后自动继续执行';
  }
  if (reply.executionPhase === 'sleeping' || reply.interruptKind === 'timer') {
    return '已进入定时休眠，到点将自动唤醒继续执行';
  }
  if (reply.executionPhase === 'compacting') {
    return '正在压缩整理上下文记忆…';
  }

  const activeSubagent = reply.subagents.find((s) => !terminalStates.has(s.state));
  if (activeSubagent) {
    const runningSubCall = activeSubagent.calls.findLast((c) => c.status === 'running');
    if (runningSubCall) {
      return `AI员工「${activeSubagent.name}」正在调用 ${callLabel(runningSubCall.name)}`;
    }
    const subSnippet = extractLiveSnippet(activeSubagent.reasoning);
    if (subSnippet) {
      return `AI员工「${activeSubagent.name}」：${subSnippet}`;
    }
    return `AI员工「${activeSubagent.name}」正在执行中…`;
  }

  if (reply.executionPhase === 'waiting_subagents' || reply.interruptKind === 'delegation') {
    return '等待 AI员工返回执行结果…';
  }

  const runningCall = steps.findLast((s) => s.kind === 'call' && s.call.status === 'running');
  if (runningCall?.kind === 'call') {
    return `正在调用${callKindLabels[runningCall.call.kind]}「${callLabel(runningCall.call.name)}」…`;
  }

  const last = steps.at(-1);
  if (thinking && last?.kind === 'reasoning') {
    const snippet = extractLiveSnippet(last.text);
    return snippet || '正在分析问题与规划步骤…';
  }

  const activeTask = reply.taskList?.items?.find((item) => item.status === 'in_progress');
  if (activeTask?.title) {
    return `当前步骤：${activeTask.title}`;
  }

  if (answerOf(reply)) {
    return '思考与调用已完成，正在整理回复…';
  }

  return '正在分析并执行中…';
}

/**
 * 运行过程：默认折叠并在执行中展示动态单行状态小字，展开后按实际顺序列出思考、说明、能力调用及协作成员卡片。
 */
export const RunProcess = memo(function RunProcess({
  reply,
  defaultOpen = false,
  showWhilePending = false,
}: {
  reply: Reply;
  defaultOpen?: boolean;
  showWhilePending?: boolean;
}) {
  const callLabel = useCallLabel();
  const finished = terminalStates.has(reply.state);
  const [expanded, setExpanded] = useState<boolean>();
  const [userKeys, setUserKeys] = useState<string[]>();
  const open = expanded ?? defaultOpen;
  const needsReplay =
    finished && Boolean(reply.replayable) && !reply.steps.some((s) => s.kind === 'call');
  const replay = useRunReplay(reply.runId, needsReplay && open);
  const shown: Reply = replay.data
    ? {
        ...reply,
        steps: replay.data.steps,
        answerId: replay.data.answerId,
        subagents: reply.subagents.length > 0 ? reply.subagents : replay.data.subagents,
      }
    : reply;
  const steps = processSteps(shown);
  const hasSubagents = shown.subagents.length > 0;
  const last = steps.at(-1);
  const thinking =
    !finished && last?.kind === 'reasoning' && last.finishedAt === undefined && !answerOf(shown);

  const expandable = steps.length > 0 || hasSubagents || needsReplay;
  const pendingThinking = Boolean(showWhilePending) && !finished && !expandable && !answerOf(shown);
  if (!expandable && !pendingThinking && (!finished || shown.elapsedMs === undefined)) {
    return null;
  }

  const calls = steps.flatMap((s) => (s.kind === 'call' ? [s.call] : []));
  const failed = calls.filter((c) => c.status === 'failed').length;
  const expandedSet = new Set(userKeys ?? []);

  const toggleStep = (id: string, nextOpen: boolean) => {
    const next = new Set(expandedSet);
    if (nextOpen) next.add(id);
    else next.delete(id);
    setUserKeys([...next]);
  };

  const phase = phaseInfo(shown, steps, callLabel, thinking, pendingThinking);
  const liveHint = !open && expandable ? liveStatusLine(shown, steps, callLabel, thinking) : null;
  const isWaitingInterrupt = isHumanInterrupt(shown.state, shown.interruptKind);
  const metaItems: Array<{ key: string; node: ReactNode }> = [];
  if (calls.length > 0) {
    metaItems.push({
      key: 'calls',
      node: (
        <>
          调用 {calls.length} 项能力{failed > 0 && `，${failed} 项失败`}
        </>
      ),
    });
  }
  if (hasSubagents) {
    metaItems.push({
      key: 'subagents',
      node: <>委派 {shown.subagents.length} 位 AI员工</>,
    });
  }
  if (!finished) {
    metaItems.push({
      key: 'elapsed',
      node: (
        <span className="inline-flex items-center gap-1.5 text-muted-foreground tabular-nums">
          <LiveElapsed anchor={reply.elapsedAnchor} />
          <LoadingDots />
        </span>
      ),
    });
  } else if (reply.elapsedMs !== undefined) {
    metaItems.push({
      key: 'elapsed',
      node: (
        <span className="text-muted-foreground tabular-nums">
          用时 {formatDuration(reply.elapsedMs)}
        </span>
      ),
    });
  }
  const rowAtLg = metaItems.length >= 3;

  return (
    <Collapsible
      open={open}
      onOpenChange={(next) => expandable && setExpanded(next)}
      className="@container rounded-lg border border-border bg-[var(--nw-surface-muted)]"
    >
      <CollapsibleTrigger
        render={
          <button
            type="button"
            disabled={!expandable}
            className={cn(
              'flex w-full flex-col gap-1 px-3 py-2 text-left text-xs text-muted-foreground transition-colors outline-none focus-visible:ring-2 focus-visible:ring-ring',
              expandable ? 'cursor-pointer hover:text-foreground' : 'cursor-default',
            )}
          />
        }
      >
        <div
          className={cn(
            'flex w-full items-start gap-2',
            rowAtLg ? '@lg:items-center' : '@md:items-center',
          )}
        >
          {!finished && !isWaitingInterrupt ? (
            <LoaderCircle
              aria-hidden="true"
              className={cn(
                'size-3.5 shrink-0 animate-spin text-primary motion-reduce:animate-pulse',
                rowAtLg ? 'mt-0.5 @lg:mt-0' : 'mt-0.5 @md:mt-0',
              )}
            />
          ) : (
            <StepIcon
              icon={Brain}
              hint="运行过程"
              failed={finished && failed > 0}
              warning={isWaitingInterrupt}
              className={rowAtLg ? 'mt-0.5 @lg:mt-0' : 'mt-0.5 @md:mt-0'}
            />
          )}
          <span
            className={cn(
              'flex min-w-0 flex-1 flex-col gap-1',
              rowAtLg
                ? '@lg:flex-row @lg:items-center @lg:gap-2'
                : '@md:flex-row @md:items-center @md:gap-2',
            )}
          >
            <span
              className="flex min-w-0 items-center font-medium text-foreground"
              title={phase.full}
            >
              {finished ? (
                <span className="min-w-0 truncate">{phase.full}</span>
              ) : (
                <>
                  <span className="shrink-0 whitespace-nowrap text-foreground">{phase.status}</span>
                  {phase.subject && (
                    <span className="min-w-0 truncate">
                      {phase.separator}
                      {phase.subject}
                    </span>
                  )}
                </>
              )}
            </span>
            {metaItems.length > 0 && (
              <span
                className={cn(
                  'flex shrink-0 flex-wrap items-center gap-x-1.5 gap-y-0.5 text-[var(--nw-text-tertiary)]',
                  rowAtLg ? '@lg:flex-nowrap' : '@md:flex-nowrap',
                )}
              >
                <span
                  aria-hidden="true"
                  className={cn('hidden', rowAtLg ? '@lg:inline' : '@md:inline')}
                >
                  ·
                </span>
                {metaItems.map((item, idx) => (
                  <span
                    key={item.key}
                    className="inline-flex shrink-0 items-center gap-1.5 whitespace-nowrap"
                  >
                    {idx > 0 && <span aria-hidden="true">·</span>}
                    {item.node}
                  </span>
                ))}
              </span>
            )}
          </span>
          {expandable && (
            <ChevronDown
              className={cn(
                'size-4 shrink-0 text-muted-foreground transition-transform duration-200',
                rowAtLg ? 'mt-0.5 @lg:mt-0' : 'mt-0.5 @md:mt-0',
                open && 'rotate-180',
              )}
            />
          )}
        </div>
        {liveHint && (
          <span
            data-run-live-status="true"
            aria-live="polite"
            title={liveHint}
            className="block w-full truncate pl-5.5 text-xs leading-4 text-[var(--nw-text-tertiary)]"
          >
            {liveHint}
          </span>
        )}
      </CollapsibleTrigger>

      {expandable && (
        <CollapsibleContent>
          <div className="flex flex-col gap-2 border-t border-border/70 px-3 py-2.5">
            {needsReplay && replay.isPending && open && (
              <p className="flex items-center gap-2 py-0.5 text-xs text-muted-foreground">
                <LoaderCircle className="size-3.5 shrink-0 animate-spin text-primary motion-reduce:animate-pulse" />
                正在加载运行过程…
              </p>
            )}
            {needsReplay && replay.isError && (
              <p className="flex items-center gap-2 py-0.5 text-xs text-[var(--nw-error)]">
                <span>运行过程加载失败</span>
                <button
                  type="button"
                  onClick={() => void replay.refetch()}
                  className="cursor-pointer font-medium text-primary hover:underline"
                >
                  重试
                </button>
              </p>
            )}
            {needsReplay &&
              !replay.isPending &&
              !replay.isError &&
              steps.length === 0 &&
              !hasSubagents && (
                <p className="py-0.5 text-xs text-muted-foreground">未记录过程步骤</p>
              )}
            {steps.length > 0 && (
              <ul className="flex flex-col gap-2">
                {steps.map((step) => {
                  const stepOpen = expandedSet.has(step.id);
                  const skipOffscreenStep = steps.length > 16 && !stepOpen;
                  if (step.kind === 'reasoning') {
                    const active = thinking && step === last;
                    return (
                      <li key={step.id} className={skipOffscreenStep ? 'nw-cv-step' : undefined}>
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
                              {step.startedAt && step.finishedAt ? (
                                `已思考 ${formatDuration(step.finishedAt - step.startedAt)}`
                              ) : active ? (
                                <span className="inline-flex items-center gap-1.5">
                                  <span>思考中</span>
                                  <LiveElapsed
                                    anchor={deriveStepAnchor(
                                      reply.elapsedAnchor,
                                      reply.startedAt,
                                      step.startedAt,
                                    )}
                                  />
                                </span>
                              ) : (
                                '思考过程'
                              )}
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
                    return (
                      <li key={step.id} className={skipOffscreenStep ? 'nw-cv-step' : undefined}>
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

                  return (
                    <li key={step.id} className={skipOffscreenStep ? 'nw-cv-step' : undefined}>
                      <CallStep
                        call={step.call}
                        finished={finished}
                        callLabel={callLabel}
                        open={stepOpen}
                        onOpenChange={(next) => toggleStep(step.id, next)}
                      />
                    </li>
                  );
                })}
              </ul>
            )}

            {hasSubagents && (
              <div className="flex flex-col gap-2">
                {shown.subagents.map((sub) => (
                  <SubagentCard
                    key={sub.id}
                    subagent={sub}
                    callLabel={callLabel}
                    skipOffscreen={shown.subagents.length > 8}
                  />
                ))}
              </div>
            )}
          </div>
        </CollapsibleContent>
      )}
    </Collapsible>
  );
}, areRunProcessPropsEqual);

function areRunProcessPropsEqual(
  prev: { reply: Reply; defaultOpen?: boolean; showWhilePending?: boolean },
  next: { reply: Reply; defaultOpen?: boolean; showWhilePending?: boolean },
): boolean {
  if (prev.defaultOpen !== next.defaultOpen) return false;
  if (prev.showWhilePending !== next.showWhilePending) return false;
  const a = prev.reply;
  const b = next.reply;
  if (a === b) return true;
  if (
    a.runId !== b.runId ||
    a.state !== b.state ||
    a.executionPhase !== b.executionPhase ||
    a.interruptKind !== b.interruptKind ||
    a.startedAt !== b.startedAt ||
    a.elapsedAnchor !== b.elapsedAnchor ||
    a.elapsedMs !== b.elapsedMs ||
    a.subagents !== b.subagents ||
    a.taskList !== b.taskList ||
    a.replayable !== b.replayable
  ) {
    return false;
  }
  // 回答正文流式阶段仅 answer 文本增长，过程步骤未变时跳过重渲染
  const aSteps = processSteps(a);
  const bSteps = processSteps(b);
  if (aSteps.length !== bSteps.length) return false;
  for (let i = 0; i < aSteps.length; i += 1) {
    if (aSteps[i] !== bSteps[i]) return false;
  }
  return Boolean(answerOf(a)) === Boolean(answerOf(b));
}

const SubagentCard = memo(function SubagentCard({
  subagent,
  callLabel,
  skipOffscreen,
}: {
  subagent: SubagentReply;
  callLabel: (name: string) => string;
  skipOffscreen?: boolean;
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
      className={cn(
        'rounded-md border border-border bg-card',
        skipOffscreen && !open && 'nw-cv-step',
      )}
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
            <span className="shrink-0 whitespace-nowrap text-[var(--nw-text-tertiary)]">
              {subagent.calls.length} 次调用
            </span>
          )}
          {subagent.elapsedMs !== undefined ? (
            <span className="shrink-0 whitespace-nowrap text-[var(--nw-text-tertiary)] tabular-nums">
              {formatDuration(subagent.elapsedMs)}
            </span>
          ) : (
            running &&
            !terminalStates.has(subagent.state) && (
              <span className="shrink-0 whitespace-nowrap text-[var(--nw-text-tertiary)] tabular-nums">
                <LiveElapsed anchor={subagent.elapsedAnchor} />
              </span>
            )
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
        {(subagent.threadId || subagent.id) && (
          <button
            type="button"
            onClick={(event) => {
              event.stopPropagation();
              openSubagent({
                threadId: subagent.threadId,
                runId: subagent.id,
                title: subagent.name,
              });
            }}
            className="inline-flex shrink-0 cursor-pointer items-center rounded-md px-1.5 py-1 text-xs font-medium text-primary transition-colors hover:bg-[var(--nw-primary-subtle)]"
          >
            查看
          </button>
        )}
      </div>
      {hasDetail && (
        <CollapsibleContent className="flex flex-col gap-1.5 border-t border-border/70 px-3 py-2 text-xs">
          {subagent.calls.length > 0 && (
            <ul className="flex flex-col gap-1 text-muted-foreground">
              {subagent.calls.map((c) => (
                <li key={c.toolCallId} className="truncate">
                  · {activityTitle(c.activity) ?? callLabel(c.name)}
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
});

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
