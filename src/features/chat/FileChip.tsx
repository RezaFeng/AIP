import { FileCard, type FileCardProps } from '@ant-design/x';
import { Button, Tooltip } from 'antd';
import { Download, Eye } from 'lucide-react';
import type { FileRef } from '@/api/chat';
import { fileType, FileTypeIcon } from '@/components/fileType';
import { formatBytes } from '@/utils/format';
import { useChatActions } from './chatContext';
import styles from './FileChip.module.css';

/**
 * FileCard 只负责图标、文件名（截断时保留扩展名）与说明；卡片外观、点击与右侧操作由外层负责。
 * 经语义化 styles 去掉 FileCard 自带的灰底、内边距与固定宽度。
 */
const cardStyles: FileCardProps['styles'] = {
  root: { flex: 1, minWidth: 0 },
  file: { width: '100%', padding: 0, background: 'transparent', overflow: 'visible' },
  icon: { marginInlineEnd: 'var(--ant-margin-sm)' },
  name: { fontWeight: 500 },
  description: { marginBottom: 0, lineHeight: 'var(--ant-line-height-sm)' },
};

/** 消息中的文件：点击预览，悬停显示预览与下载。 */
function FileChip({ file }: { file: FileRef }) {
  const { previewFile, downloadFile } = useChatActions();
  const { label, color } = fileType(file.filename);

  return (
    <div
      className={styles.chip}
      data-disabled={!file.available}
      role="button"
      tabIndex={file.available ? 0 : -1}
      onClick={() => file.available && previewFile(file)}
      onKeyDown={(e) => e.key === 'Enter' && file.available && previewFile(file)}
    >
      <FileCard
        // 文件需要鉴权才能读取，图片也按文件展示，点击后在文件栏预览
        type="file"
        name={file.filename}
        icon={
          <span className={styles.icon} style={{ color, background: `${color}14` }}>
            <FileTypeIcon name={file.filename} size={18} />
          </span>
        }
        description={file.available ? `${label} · ${formatBytes(file.byte_size)}` : '文件已失效'}
        styles={cardStyles}
      />
      {file.available && (
        <span className={styles.actions} onClick={(e) => e.stopPropagation()}>
          <Tooltip title="预览">
            <Button
              type="text"
              size="small"
              icon={<Eye size={15} />}
              aria-label="预览"
              onClick={() => previewFile(file)}
            />
          </Tooltip>
          <Tooltip title="下载">
            <Button
              type="text"
              size="small"
              icon={<Download size={15} />}
              aria-label="下载"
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
