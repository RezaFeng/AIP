import { FileCard } from '@ant-design/x';
import XMarkdown from '@ant-design/x-markdown';
import '@ant-design/x-markdown/themes/light.css';
import { Alert } from 'antd';
import { terminalStates, type FileRef } from '@/api/chat';
import { ApprovalCard } from './ApprovalCard';
import { useChatActions } from './chatContext';
import { failureLabel } from './labels';
import type { Reply } from './reply';
import { RunProcess } from './RunProcess';
import styles from './MessageList.module.css';

export function ReplyContent({ reply }: { reply: Reply }) {
  const streaming = !terminalStates.has(reply.state);

  return (
    <div className={styles.reply}>
      <RunProcess key={reply.runId} reply={reply} />
      {reply.approval && <ApprovalCard approval={reply.approval} />}
      {reply.content && (
        <XMarkdown
          className={`x-markdown-light ${styles.markdown}`}
          content={reply.content}
          streaming={{ hasNextChunk: streaming, tail: streaming }}
          openLinksInNewTab
        />
      )}
      {reply.state === 'cancelled' && <p className={styles.note}>已停止生成</p>}
      {(reply.state === 'failed' || reply.state === 'timed_out') && (
        <Alert
          type="error"
          showIcon
          title={failureLabel(reply.failureCode)}
          className={styles.alert}
        />
      )}
      <FileCards files={reply.artifacts} />
    </div>
  );
}

export function FileCards({ files }: { files: FileRef[] }) {
  const { openFile } = useChatActions();
  if (!files.length) return null;
  return (
    <div className={styles.files}>
      {files.map((file) => (
        <FileCard
          key={file.artifact_id}
          name={file.filename}
          byte={file.byte_size}
          size="small"
          onClick={() => file.available && openFile(file)}
          className={file.available ? styles.file : styles.unavailable}
        />
      ))}
    </div>
  );
}
