import { Alert } from 'antd';
import { memo, useState } from 'react';
import { terminalStates } from '@/api/chat';
import { ApprovalCard } from './ApprovalCard';
import { FileChips } from './FileChip';
import { failureLabel } from './labels';
import { Markdown } from './Markdown';
import { answerOf, type Reply } from './reply';
import { RunProcess } from './RunProcess';
import styles from './ReplyContent.module.css';

/**
 * 一轮回复的内容。以 memo 包裹：流式输出时列表每个字都会整体重渲染，
 * 历史回复的数据引用不变，可跳过 Markdown 的重复渲染。
 */
export const ReplyContent = memo(function ReplyContent({ reply }: { reply: Reply }) {
  const streaming = !terminalStates.has(reply.state);
  const answer = answerOf(reply);
  // 回答开始前就已显示（先出现思考或空的文本消息），说明是从头观看，才逐字打出
  const [watchedFromStart] = useState(streaming && answer === '');

  return (
    <div className={styles.reply}>
      <RunProcess key={reply.runId} reply={reply} />
      {reply.approval && <ApprovalCard approval={reply.approval} />}
      {answer && <Markdown content={answer} streaming={streaming} typewriter={watchedFromStart} />}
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
});
