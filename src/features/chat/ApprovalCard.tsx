import { Button } from 'antd';
import { ShieldAlert } from 'lucide-react';
import { useState } from 'react';
import type { Approval } from '@/api/chat';
import { useChatActions } from './chatContext';
import { callLabel } from './labels';
import styles from './ApprovalCard.module.css';

/** 工具调用审批。后端不下发调用参数，只展示工具与目标文件。 */
export function ApprovalCard({ approval }: { approval: Approval }) {
  const { decide } = useChatActions();
  const [pending, setPending] = useState<'approve' | 'reject'>();

  const submit = async (decision: 'approve' | 'reject') => {
    setPending(decision);
    try {
      await decide(decision);
    } finally {
      setPending(undefined);
    }
  };

  return (
    <section className={styles.card}>
      <header className={styles.header}>
        <ShieldAlert size={16} />
        需要你的确认
      </header>
      <ul className={styles.actions}>
        {approval.actions.map((action, index) => (
          <li key={index}>
            {callLabel(action.name)}
            {action.resource_name && (
              <span className={styles.resource}>{action.resource_name}</span>
            )}
          </li>
        ))}
      </ul>
      <footer className={styles.footer}>
        <Button
          size="small"
          disabled={Boolean(pending)}
          loading={pending === 'reject'}
          onClick={() => submit('reject')}
        >
          拒绝
        </Button>
        <Button
          size="small"
          type="primary"
          disabled={Boolean(pending)}
          loading={pending === 'approve'}
          onClick={() => submit('approve')}
        >
          允许
        </Button>
      </footer>
    </section>
  );
}
