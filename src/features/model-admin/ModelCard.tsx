import { Button, Checkbox } from 'antd';
import { Pencil } from 'lucide-react';
import type { ModelParams } from '@/api/models';
import { capabilityLabels, formatContextLength } from './labels';
import type { TestOutcome } from './testing';
import { TestStatus } from './TestStatus';
import styles from './ModelCard.module.css';

interface Props {
  name: string;
  externalId: string;
  params: Pick<ModelParams, 'capabilities' | 'context_window'>;
  /** 以下为选择阶段使用。 */
  added?: boolean;
  active?: boolean;
  checked?: boolean;
  onCheck?: (checked: boolean) => void;
  onEdit?: () => void;
  /** 测试阶段使用。 */
  outcome?: TestOutcome;
}

export function ModelCard({
  name,
  externalId,
  params,
  added,
  active,
  checked,
  onCheck,
  onEdit,
  outcome,
}: Props) {
  const summary = [
    ...params.capabilities.map((c) => capabilityLabels[c]),
    ...(params.context_window ? [`上下文 ${formatContextLength(params.context_window)}`] : []),
  ].join(' · ');

  return (
    <div className={styles.card} data-active={active} data-checked={checked}>
      {onCheck && (
        <Checkbox disabled={added} checked={checked} onChange={(e) => onCheck(e.target.checked)} />
      )}
      <div className={styles.info}>
        <div className={styles.name}>{name}</div>
        <div className={styles.id}>{externalId}</div>
        <div className={styles.summary}>{summary}</div>
      </div>
      {added ? (
        <TestStatus status="neutral">已接入</TestStatus>
      ) : (
        <OutcomeText outcome={outcome} pending={Boolean(onCheck)} />
      )}
      {onEdit && !added && (
        <Button size="small" icon={<Pencil size={14} />} onClick={onEdit} aria-label="编辑参数" />
      )}
    </div>
  );
}

function OutcomeText({ outcome, pending }: { outcome?: TestOutcome; pending: boolean }) {
  if (!outcome) return pending ? <span className={styles.muted}>保存后测试</span> : null;
  switch (outcome.status) {
    case 'testing':
      return <TestStatus status="testing">测试中</TestStatus>;
    case 'passed':
      return <TestStatus status="passed">{`测试通过 · ${outcome.latency} ms`}</TestStatus>;
    case 'failed':
      return <TestStatus status="failed">{outcome.reason}</TestStatus>;
  }
}
