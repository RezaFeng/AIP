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
import { useEffect, useState } from 'react';
import { terminalStates, type CallKind, type CallStatus } from '@/api/chat';
import { LoadingDots } from '@/components/LoadingDots';
import { callKindLabels, callLabel, runStateLabels } from './labels';
import type { Reply } from './reply';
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

/**
 * 运行过程：思考与每次技能 / 工具 / 连接器 / 知识库调用各为一行。
 * 每行只有一个图标：形状表示类型，颜色表示状态。运行中展开并计时，结束后折叠为摘要。
 */
export function RunProcess({ reply }: { reply: Reply }) {
  const finished = terminalStates.has(reply.state);
  const [expanded, setExpanded] = useState<boolean>();
  const seconds = useElapsedSeconds(!finished);
  const open = expanded ?? !finished;

  if (!reply.reasoning && reply.calls.length === 0) return null;

  const thinking = !finished && !reply.content && reply.calls.length === 0;
  const failed = reply.calls.filter((c) => callStatus[c.status] === 'failed').length;
  const items: ThoughtChainItemType[] = [
    ...(reply.reasoning
      ? [
          {
            key: 'reasoning',
            icon: <StepIcon icon={Brain} status={thinking ? 'running' : 'done'} hint="思考" />,
            title: <span className={styles.label}>思考过程</span>,
            content: <p className={styles.reasoning}>{reply.reasoning}</p>,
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
            '已完成思考'
          ) : (
            <span className={styles.live}>
              {`${runStateLabels[reply.state]} · ${seconds} 秒`}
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
          <ThoughtChain items={items} line={false} className={styles.chain} />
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
        <LoaderCircle size={15} className={styles.spin} />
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
