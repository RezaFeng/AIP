import { Alert } from 'antd';
import { terminalStates } from '@/api/chat';
import { ApprovalCard } from './ApprovalCard';
import { FileChips } from './FileChip';
import { failureLabel } from './labels';
import { Markdown } from './Markdown';
import { answerOf, type Reply } from './reply';
import { RunProcess } from './RunProcess';
import styles from './ReplyContent.module.css';

export function ReplyContent({ reply }: { reply: Reply }) {
  const streaming = !terminalStates.has(reply.state);
  const answer = answerOf(reply);

  return (
    <div className={styles.reply}>
      <RunProcess key={reply.runId} reply={reply} />
      {reply.approval && <ApprovalCard approval={reply.approval} />}
      {answer && <Markdown content={answer} streaming={streaming} />}
      {reply.state === 'cancelled' && <p className={styles.note}>已停止生成</p>}
      {(reply.state === 'failed' || reply.state === 'timed_out') && (
        <Alert
          type="error"
          showIcon
          title={failureLabel(reply.failureCode)}
          className={styles.alert}
        />
      )}
      {reply.artifacts.length > 0 && (
        <div className={styles.files}>
          <FileChips files={reply.artifacts} />
        </div>
      )}
    </div>
  );
}
