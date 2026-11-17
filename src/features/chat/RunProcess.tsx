import { ThoughtChain, type ThoughtChainItemType } from '@ant-design/x';
import {
  BookOpen,
  Brain,
  ChevronDown,
  Plug,
  Sparkles,
  Wrench,
  type LucideIcon,
} from 'lucide-react';
import { useEffect, useState } from 'react';
import { terminalStates, type CallKind, type CallStatus } from '@/api/chat';
import { callKindLabels, callLabel, runStateLabels } from './labels';
import type { Reply } from './reply';
import styles from './RunProcess.module.css';

const statusMap: Record<CallStatus, ThoughtChainItemType['status']> = {
  running: 'loading',
  succeeded: 'success',
  failed: 'error',
  interrupted: 'abort',
};

const kindIcons: Record<CallKind, LucideIcon> = {
  skill: Sparkles,
  tool: Wrench,
  mcp: Plug,
  knowledge: BookOpen,
};

/**
 * 运行过程：思考与每次技能 / 工具 / 连接器 / 知识库调用各为一步。
 * 运行中默认展开并实时计时，结束后折叠为一行摘要。
 */
export function RunProcess({ reply }: { reply: Reply }) {
  const finished = terminalStates.has(reply.state);
  const [expanded, setExpanded] = useState<boolean>();
  const seconds = useElapsedSeconds(!finished);
  const open = expanded ?? !finished;

  if (!reply.reasoning && reply.calls.length === 0) return null;

  const failed = reply.calls.filter((c) => c.status === 'failed').length;
  const items: ThoughtChainItemType[] = [
    ...(reply.reasoning
      ? [
          {
            key: 'reasoning',
            title: <StepTitle icon={Brain} label="思考过程" />,
            status: finished || reply.content || reply.calls.length ? 'success' : 'loading',
            content: <p className={styles.reasoning}>{reply.reasoning}</p>,
            collapsible: true,
          } satisfies ThoughtChainItemType,
        ]
      : []),
    ...reply.calls.map((call) => ({
      key: call.call_id,
      title: (
        <StepTitle
          icon={kindIcons[call.kind]}
          label={callLabel(call.name)}
          hint={callKindLabels[call.kind]}
          elapsed={call.elapsed_ms}
        />
      ),
      description: call.failure_reason ?? undefined,
      status: statusMap[call.status],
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
        <span
          className={styles.badge}
          data-state={finished ? (failed ? 'failed' : 'done') : 'running'}
        >
          {finished ? <Brain size={14} /> : <span className={styles.pulse} />}
        </span>
        <span className={styles.text}>
          {finished ? '已完成思考' : `${runStateLabels[reply.state]} · ${seconds} 秒`}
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
          <ThoughtChain items={items} className={styles.chain} line="dashed" />
        </div>
      </div>
    </div>
  );
}

interface StepTitleProps {
  icon: LucideIcon;
  label: string;
  /** 类型名只作为图标的悬停提示，不占用行内空间。 */
  hint?: string;
  elapsed?: number | null;
}

function StepTitle({ icon: Icon, label, hint, elapsed }: StepTitleProps) {
  return (
    <span className={styles.stepTitle}>
      <Icon size={14} aria-label={hint}>
        {hint && <title>{hint}</title>}
      </Icon>
      {label}
      {elapsed != null && <span className={styles.elapsed}>{(elapsed / 1000).toFixed(1)} 秒</span>}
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
