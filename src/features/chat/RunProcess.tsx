import { ThoughtChain, type ThoughtChainItemType } from '@ant-design/x';
import {
  BookOpen,
  Brain,
  ChevronDown,
  LoaderCircle,
  Plug,
  Sparkles,
  Wrench,
  type LucideIcon,
} from 'lucide-react';
import { useEffect, useRef, useState } from 'react';
import { terminalStates, type CallKind, type CallStatus } from '@/api/chat';
import { LoadingDots } from '@/components/LoadingDots';
import { callKindLabels, callLabel, runStateLabels } from './labels';
import type { Reply } from './reply';
import shared from '@/styles/shared.module.css';
import styles from './RunProcess.module.css';

type StepStatus = 'running' | 'done' | 'failed';

const callStatus: Record<CallStatus, StepStatus> = {
  running: 'running',
  succeeded: 'done',
  failed: 'failed',
  interrupted: 'failed',
};

const kindIcons: Record<CallKind, LucideIcon> = {
  skill: Sparkles,
  tool: Wrench,
  mcp: Plug,
  knowledge: BookOpen,
};

/** 摘要文案随阶段变化：思考中 → 正在回答 / 正在调用 X → 已完成。 */
function phaseLabel(reply: Reply) {
  if (terminalStates.has(reply.state)) return runStateLabels.completed;
  if (reply.state !== 'running') return runStateLabels[reply.state];
  const call = reply.calls.findLast((c) => c.status === 'running');
  if (call) return `正在调用${callLabel(call.name)}`;
  return reply.content ? '正在回答' : runStateLabels.running;
}

/**
 * 运行过程：思考与每次技能 / 工具 / 连接器 / 知识库调用各为一行。
 * 每行只有一个图标：形状表示类型，颜色表示状态。运行中展开并计时，结束后折叠为摘要。
 * 思考阶段自动展开思考内容并跟随滚动，思考结束后折叠为“已思考 N 秒”；用户手动开合后以用户为准。
 */
export function RunProcess({ reply }: { reply: Reply }) {
  const finished = terminalStates.has(reply.state);
  const [expanded, setExpanded] = useState<boolean>();
  const [reasoningExpanded, setReasoningExpanded] = useState<boolean>();
  const seconds = useElapsedSeconds(!finished);
  const thinking =
    !finished && Boolean(reply.reasoning) && !reply.content && reply.calls.length === 0;
  const thoughtFor = useThinkingSeconds(thinking, seconds);
  const open = expanded ?? !finished;

  if (!reply.reasoning && reply.calls.length === 0) return null;

  const failed = reply.calls.filter((c) => callStatus[c.status] === 'failed').length;
  const items: ThoughtChainItemType[] = [
    ...(reply.reasoning
      ? [
          {
            key: 'reasoning',
            icon: <StepIcon icon={Brain} status={thinking ? 'running' : 'done'} hint="思考" />,
            title: (
              <span className={styles.label}>
                {thoughtFor === undefined ? '思考过程' : `已思考 ${thoughtFor} 秒`}
              </span>
            ),
            content: <ReasoningText text={reply.reasoning} follow={thinking} />,
            collapsible: true,
          },
        ]
      : []),
    ...reply.calls.map((call) => ({
      key: call.call_id,
      icon: (
        <StepIcon
          icon={kindIcons[call.kind]}
          status={callStatus[call.status]}
          hint={callKindLabels[call.kind]}
        />
      ),
      title: (
        <span className={styles.label}>
          {callLabel(call.name)}
          {call.elapsed_ms !== null && (
            <span className={styles.elapsed}>{(call.elapsed_ms / 1000).toFixed(1)} 秒</span>
          )}
        </span>
      ),
      description: call.failure_reason ?? undefined,
    })),
  ];

  return (
    <div className={styles.process} data-open={open}>
      <button
        type="button"
        className={styles.summary}
        aria-expanded={open}
        onClick={() => setExpanded(!open)}
      >
        <StepIcon icon={Brain} status={finished && failed ? 'failed' : 'done'} hint="运行过程" />
        <span className={styles.text}>
          {finished ? (
            phaseLabel(reply)
          ) : (
            <span className={styles.live}>
              {`${phaseLabel(reply)} · ${seconds} 秒`}
              <LoadingDots />
            </span>
          )}
          {reply.calls.length > 0 && (
            <span className={styles.count}>
              {' · '}调用 {reply.calls.length} 项能力{failed > 0 && `，${failed} 项失败`}
            </span>
          )}
        </span>
        <ChevronDown size={16} className={styles.chevron} />
      </button>
      <div className={styles.body}>
        <div className={styles.inner}>
          <ThoughtChain
            items={items}
            line={false}
            expandedKeys={(reasoningExpanded ?? thinking) ? ['reasoning'] : []}
            onExpand={(keys) => setReasoningExpanded(keys.includes('reasoning'))}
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
  status: StepStatus;
  /** 类型名作为悬停提示，不占用行内空间。 */
  hint: string;
}

/** 运行中用旋转弧线表示进行，方向一致地循环，而不是整体闪烁。 */
function StepIcon({ icon: Icon, status, hint }: StepIconProps) {
  return (
    <span className={styles.stepIcon} data-status={status} title={hint}>
      {status === 'running' ? (
        <LoaderCircle size={15} className={shared.spin} />
      ) : (
        <Icon size={15} />
      )}
    </span>
  );
}

function useElapsedSeconds(running: boolean) {
  const [start] = useState(() => Date.now());
  const [now, setNow] = useState(start);
  useEffect(() => {
    if (!running) return;
    const timer = setInterval(() => setNow(Date.now()), 1000);
    return () => clearInterval(timer);
  }, [running]);
  return Math.round((now - start) / 1000);
}

/**
 * 实时观察到的思考时长（秒）：思考开始时记下起点，结束时定格。
 * 历史消息没有思考时长，返回 undefined。
 */
function useThinkingSeconds(thinking: boolean, seconds: number) {
  const [from, setFrom] = useState<number>();
  const [duration, setDuration] = useState<number>();
  if (thinking && from === undefined) setFrom(seconds);
  if (!thinking && from !== undefined && duration === undefined)
    setDuration(Math.max(1, seconds - from));
  return duration;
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
