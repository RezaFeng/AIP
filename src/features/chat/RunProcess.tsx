import { ThoughtChain, type ThoughtChainItemType } from '@ant-design/x';
import { CircleCheck, ChevronDown, LoaderCircle, CircleX } from 'lucide-react';
import { useState } from 'react';
import { terminalStates, type CallStatus } from '@/api/chat';
import { callKindLabels, callLabel, runStateLabels } from './labels';
import type { Reply } from './reply';
import styles from './RunProcess.module.css';

const statusMap: Record<CallStatus, ThoughtChainItemType['status']> = {
  running: 'loading',
  succeeded: 'success',
  failed: 'error',
  interrupted: 'abort',
};

/** 思考过程与工具调用：运行中展开，结束后折叠为一行摘要。 */
export function RunProcess({ reply }: { reply: Reply }) {
  const finished = terminalStates.has(reply.state);
  const [expanded, setExpanded] = useState<boolean>();
  const open = expanded ?? !finished;

  if (!reply.reasoning && reply.calls.length === 0) return null;

  const items: ThoughtChainItemType[] = [
    ...(reply.reasoning
      ? [
          {
            key: 'reasoning',
            title: '思考过程',
            status: finished || reply.content || reply.calls.length ? 'success' : 'loading',
            content: <p className={styles.reasoning}>{reply.reasoning}</p>,
            collapsible: true,
          } satisfies ThoughtChainItemType,
        ]
      : []),
    ...reply.calls.map((call) => ({
      key: call.call_id,
      title: callLabel(call.name),
      description: [
        callKindLabels[call.kind],
        call.elapsed_ms !== null && `${(call.elapsed_ms / 1000).toFixed(1)} 秒`,
        call.failure_reason,
      ]
        .filter(Boolean)
        .join(' · '),
      status: statusMap[call.status],
    })),
  ];

  const failed = reply.calls.some((c) => c.status === 'failed');
  const summary = !finished
    ? runStateLabels[reply.state]
    : reply.calls.length
      ? `已调用 ${[...new Set(reply.calls.map((c) => callLabel(c.name)))].join('、')}`
      : '已深度思考';
  const Icon = !finished ? LoaderCircle : failed ? CircleX : CircleCheck;

  return (
    <div className={styles.process}>
      <button
        type="button"
        className={styles.summary}
        data-failed={failed}
        aria-expanded={open}
        onClick={() => setExpanded(!open)}
      >
        <Icon size={15} className={finished ? undefined : styles.spin} />
        <span className={styles.text}>{summary}</span>
        <ChevronDown size={16} className={styles.chevron} data-open={open} />
      </button>
      {open && <ThoughtChain items={items} className={styles.chain} />}
    </div>
  );
}
