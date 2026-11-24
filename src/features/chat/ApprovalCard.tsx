import { Button, Checkbox, Tooltip } from 'antd';
import { ShieldAlert } from 'lucide-react';
import { useState } from 'react';
import type { ApprovalAction, Approval } from './reply';
import type { ApprovalDecision } from './submit';
import { useChatActions } from './chatContext';
import { useCallLabel } from './queries';
import styles from './ApprovalCard.module.css';

type Pending = 'stop' | 'reject' | 'confirm';

/** 预览中的值：只展示简短的标量，数组与对象显示数量。 */
const previewValue = (value: unknown) =>
  Array.isArray(value)
    ? `${value.length} 项`
    : value !== null && typeof value === 'object'
      ? `${Object.keys(value).length} 项`
      : String(value);

/**
 * 工具调用审批。每个调用默认允许，可逐个取消勾选（不执行，AI 继续处理）；
 * “停止”不执行任何调用并结束本轮。后端不下发完整参数，只展示工具、目标文件与脱敏预览。
 */
export function ApprovalCard({ approval }: { approval: Approval }) {
  const { decide } = useChatActions();
  const [pending, setPending] = useState<Pending>();
  // 旧数据没有动作 ID，只能整体决定
  const itemized = approval.actions.length > 1 && approval.actions.every((a) => a.action_id);
  const [allowed, setAllowed] = useState(() => new Set(approval.actions.map((_, i) => i)));

  const submit = async (kind: Pending, decision: ApprovalDecision) => {
    setPending(kind);
    try {
      await decide(decision);
    } finally {
      setPending(undefined);
    }
  };

  const confirm = () => {
    if (allowed.size === approval.actions.length) return submit('confirm', { decision: 'approve' });
    if (allowed.size === 0) return submit('confirm', { decision: 'reject_continue' });
    return submit('confirm', {
      decision: 'resolve',
      decisions: approval.actions.map((action, i) => ({
        action_id: action.action_id!,
        decision: allowed.has(i) ? 'approve' : 'reject',
      })),
    });
  };

  const toggle = (index: number, on: boolean) =>
    setAllowed((prev) => {
      const next = new Set(prev);
      if (on) next.add(index);
      else next.delete(index);
      return next;
    });

  const confirmLabel = !itemized
    ? '允许'
    : allowed.size === approval.actions.length
      ? '全部允许'
      : `允许 ${allowed.size} 项`;

  return (
    <section className={styles.card}>
      <header className={styles.header}>
        <ShieldAlert size={16} />
        需要你的确认
      </header>
      <ul className={styles.actions} data-itemized={itemized}>
        {approval.actions.map((action, index) => (
          <li key={action.action_id ?? index}>
            {itemized ? (
              <Checkbox
                checked={allowed.has(index)}
                disabled={Boolean(pending)}
                onChange={(e) => toggle(index, e.target.checked)}
              >
                <ActionText action={action} />
              </Checkbox>
            ) : (
              <ActionText action={action} />
            )}
          </li>
        ))}
      </ul>
      <footer className={styles.footer}>
        <Tooltip title="不执行任何调用，并结束本轮">
          <Button
            size="small"
            type="text"
            disabled={Boolean(pending)}
            loading={pending === 'stop'}
            onClick={() => submit('stop', { decision: 'stop' })}
          >
            停止
          </Button>
        </Tooltip>
        {!itemized && (
          <Tooltip title="不执行这次调用，AI 会继续处理">
            <Button
              size="small"
              disabled={Boolean(pending)}
              loading={pending === 'reject'}
              onClick={() => submit('reject', { decision: 'reject_continue' })}
            >
              拒绝
            </Button>
          </Tooltip>
        )}
        <Button
          size="small"
          type="primary"
          disabled={Boolean(pending)}
          loading={pending === 'confirm'}
          onClick={confirm}
        >
          {itemized && allowed.size === 0 ? '全部拒绝' : confirmLabel}
        </Button>
      </footer>
    </section>
  );
}

/** 一个待审批的调用：工具名、目标文件与脱敏预览。 */
function ActionText({ action }: { action: ApprovalAction }) {
  const callLabel = useCallLabel();
  const preview = Object.entries(action.preview ?? {});
  return (
    <>
      {callLabel(action.name)}
      {action.resource_name && <span className={styles.resource}>{action.resource_name}</span>}
      {preview.length > 0 && (
        <span className={styles.preview}>
          {preview.map(([key, value]) => `${key}: ${previewValue(value)}`).join(' · ')}
        </span>
      )}
    </>
  );
}
