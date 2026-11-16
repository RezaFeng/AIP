import { Button, Tooltip } from 'antd';
import { Download, Eye } from 'lucide-react';
import type { FileRef } from '@/api/chat';
import { fileType, FileTypeIcon, formatBytes } from '@/components/fileType';
import { useChatActions } from './chatContext';
import styles from './FileChip.module.css';

/** 消息中的文件：点击预览，悬停显示预览与下载。 */
export function FileChip({ file }: { file: FileRef }) {
  const { previewFile, downloadFile } = useChatActions();
  const { label, color } = fileType(file.filename);
  const meta = file.available ? `${label} · ${formatBytes(file.byte_size)}` : '文件已失效';

  return (
    <div
      className={styles.chip}
      data-disabled={!file.available}
      role="button"
      tabIndex={file.available ? 0 : -1}
      onClick={() => file.available && previewFile(file)}
      onKeyDown={(e) => e.key === 'Enter' && file.available && previewFile(file)}
    >
      <span className={styles.icon} style={{ color, background: `${color}14` }}>
        <FileTypeIcon name={file.filename} size={18} />
      </span>
      <span className={styles.meta}>
        <span className={styles.name} title={file.filename}>
          {file.filename}
        </span>
        <span className={styles.sub}>{meta}</span>
      </span>
      {file.available && (
        <span className={styles.actions} onClick={(e) => e.stopPropagation()}>
          <Tooltip title="预览">
            <Button
              type="text"
              size="small"
              icon={<Eye size={15} />}
              onClick={() => previewFile(file)}
            />
          </Tooltip>
          <Tooltip title="下载">
            <Button
              type="text"
              size="small"
              icon={<Download size={15} />}
              onClick={() => downloadFile(file)}
            />
          </Tooltip>
        </span>
      )}
    </div>
  );
}

export function FileChips({ files }: { files: FileRef[] }) {
  if (!files.length) return null;
  return (
    <div className={styles.list}>
      {files.map((file) => (
        <FileChip key={file.artifact_id} file={file} />
      ))}
    </div>
  );
}
