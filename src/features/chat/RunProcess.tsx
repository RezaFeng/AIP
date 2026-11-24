import { ThoughtChain, type ThoughtChainItemType } from '@ant-design/x';
import {
  BookOpen,
  Brain,
  ChevronDown,
  MessageSquareText,
  Plug,
  Sparkles,
  Wrench,
  type LucideIcon,
} from 'lucide-react';
import { useEffect, useRef, useState } from 'react';
import { terminalStates, type CallKind, type CallStatus } from '@/api/chat';
import { LoadingDots } from '@/components/LoadingDots';
import { callKindLabels, runStateLabels } from './labels';
import { useCallLabel } from './queries';
import { formatDuration } from './format';
import { answerOf, processSteps, type Reply, type Step } from './reply';
import styles from './RunProcess.module.css';

/**
 * 调用状态映射到 ThoughtChain 的节点状态：进行中、失败、中断由组件显示状态图标；
 * 成功时不设状态，保留表示类型的图标（形状区分技能 / 工具 / 连接器 / 知识库）。
 */
const callStatus: Record<CallStatus, ThoughtChainItemType['status']> = {
  running: 'loading',
  succeeded: undefined,
  failed: 'error',
  interrupted: 'abort',
};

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
 * 每行只有一个图标：形状表示类型，颜色表示状态。运行中展开并计时，结束后折叠为摘要。
 * 正在进行的思考自动展开并跟随滚动；用户手动开合后以用户为准。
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
  const items: ThoughtChainItemType[] = steps.map((step) => {
    switch (step.kind) {
      case 'reasoning': {
        const active = thinking && step === last;
        return {
          key: step.id,
          icon: <StepIcon icon={Brain} hint="思考" />,
          status: active ? 'loading' : undefined,
          title: (
            <span className={styles.label}>
              {step.startedAt && step.finishedAt
                ? `已思考 ${Math.max(1, Math.round((step.finishedAt - step.startedAt) / 1000))} 秒`
                : '思考过程'}
            </span>
          ),
          content: <ReasoningText text={step.text} follow={active} />,
          collapsible: true,
        };
      }
      case 'text':
        return {
          key: step.id,
          icon: <StepIcon icon={MessageSquareText} hint="说明" />,
          title: <span className={styles.label}>说明</span>,
          content: <p className={styles.reasoning}>{step.text}</p>,
          collapsible: true,
        };
      case 'call':
        return {
          key: step.id,
          icon: <StepIcon icon={kindIcons[step.call.kind]} hint={callKindLabels[step.call.kind]} />,
          status: callStatus[step.call.status],
          title: (
            <span className={styles.label}>
              {callLabel(step.call.name)}
              {step.call.summary && <span className={styles.elapsed}>{step.call.summary}</span>}
              {step.call.finishedAt && (
                <span className={styles.elapsed}>
                  {seconds(step.call.startedAt, step.call.finishedAt)}
                </span>
              )}
            </span>
          ),
          description: step.call.failureReason,
        };
    }
  });

  return (
    <div className={styles.process} data-open={open} data-expandable={expandable}>
      <button
        type="button"
        className={styles.summary}
        aria-expanded={expandable ? open : undefined}
        disabled={!expandable}
        onClick={() => setExpanded(!open)}
      >
        <StepIcon icon={Brain} hint="运行过程" failed={finished && failed > 0} />
        <span className={styles.text}>
          {finished ? (
            <>
              {phaseLabel(reply, steps, callLabel)}
              {reply.elapsedMs !== undefined && ` · 用时 ${formatDuration(reply.elapsedMs)}`}
            </>
          ) : (
            <span className={styles.live}>
              {`${phaseLabel(reply, steps, callLabel)} · ${elapsed} 秒`}
              <LoadingDots />
            </span>
          )}
          {calls.length > 0 && (
            <span className={styles.count}>
              {' · '}调用 {calls.length} 项能力{failed > 0 && `，${failed} 项失败`}
            </span>
          )}
        </span>
        {expandable && <ChevronDown size={16} className={styles.chevron} />}
      </button>
      <div className={styles.body}>
        <div className={styles.inner}>
          <ThoughtChain
            items={items}
            line={false}
            expandedKeys={userKeys ?? (thinking && last ? [last.id] : [])}
            onExpand={setUserKeys}
            className={styles.chain}
            classNames={{
              item: styles.item,
              itemIcon: styles.itemIcon,
              itemHeader: styles.itemHeader,
              itemContent: styles.itemContent,
            }}
          />
        </div>
      </div>
    </div>
  );
}

interface StepIconProps {
  icon: LucideIcon;
  /** 类型名作为悬停提示，不占用行内空间。 */
  hint: string;
  failed?: boolean;
}

/** 表示步骤类型的图标；进行中、失败等状态由 ThoughtChain 的 status 显示。 */
function StepIcon({ icon: Icon, hint, failed = false }: StepIconProps) {
  return (
    <span className={styles.stepIcon} data-failed={failed} title={hint}>
      <Icon size={15} />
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
    <p ref={box} onScroll={track} className={styles.reasoning}>
      {text}
    </p>
  );
}
