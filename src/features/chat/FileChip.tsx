import { FileCard } from '@ant-design/x';
import { Button, Tooltip } from 'antd';
import { Download, Eye } from 'lucide-react';
import type { MouseEvent } from 'react';
import type { FileRef } from '@/api/chat';
import { fileType, FileTypeIcon } from '@/components/fileType';
import { useChatActions } from './chatContext';
import styles from './FileChip.module.css';

/** 消息中的文件：点击预览，悬停在遮罩上提供预览与下载；已失效的文件不可操作。 */
export function FileChip({ file }: { file: FileRef }) {
  const { previewFile, downloadFile } = useChatActions();
  const { label } = fileType(file.filename);
  // 遮罩上的按钮不触发卡片本身的点击
  const act = (action: () => void) => (event: MouseEvent) => {
    event.stopPropagation();
    action();
  };

  return (
    <FileCard
      // 文件需要鉴权才能读取，图片也按文件卡片展示，点击后在文件栏预览
      type="file"
      name={file.filename}
      byte={file.byte_size}
      icon={<FileTypeIcon name={file.filename} size={22} />}
      description={({ size }) => (file.available ? `${label} · ${size}` : '文件已失效')}
      className={styles.card}
      data-disabled={!file.available}
      onClick={file.available ? () => previewFile(file) : undefined}
      mask={
        file.available && (
          <span className={styles.actions}>
            <Tooltip title="预览">
              <Button
                size="small"
                icon={<Eye size={15} />}
                aria-label="预览"
                onClick={act(() => previewFile(file))}
              />
            </Tooltip>
            <Tooltip title="下载">
              <Button
                size="small"
                icon={<Download size={15} />}
                aria-label="下载"
                onClick={act(() => downloadFile(file))}
              />
            </Tooltip>
          </span>
        )
      }
    />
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
