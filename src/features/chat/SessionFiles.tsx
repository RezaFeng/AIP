import { Button, Empty, Tree } from 'antd';
import { FolderClosed, PanelRightClose, RefreshCw } from 'lucide-react';
import type { FileRef } from '@/api/chat';
import { FileIcon } from './fileIcon';
import styles from './SessionFiles.module.css';

interface Props {
  title: string;
  uploads: FileRef[];
  generated: FileRef[];
  refreshing: boolean;
  onRefresh: () => void;
  onOpen: (file: FileRef) => void;
  onClose: () => void;
}

/** 当前会话的文件：用户上传的附件与 AI 生成的交付物。 */
export function SessionFiles({
  title,
  uploads,
  generated,
  refreshing,
  onRefresh,
  onOpen,
  onClose,
}: Props) {
  const groups = [
    { key: 'uploads', title: '我上传的', files: uploads },
    { key: 'generated', title: 'AI生成的', files: generated },
  ].filter((g) => g.files.length);
  const byKey = new Map([...uploads, ...generated].map((f) => [f.artifact_id, f]));
  const count = byKey.size;

  return (
    <aside className={styles.panel}>
      <header className={styles.toolbar}>
        <span className={styles.heading}>会话文件</span>
        <Button
          type="text"
          size="small"
          icon={<PanelRightClose size={16} />}
          onClick={onClose}
          aria-label="收起文件栏"
        />
      </header>
      <div className={styles.path}>
        <span className={styles.pathText}>工作区 / {title}</span>
        <Button
          type="text"
          size="small"
          icon={<RefreshCw size={14} />}
          loading={refreshing}
          onClick={onRefresh}
          aria-label="刷新文件"
        />
      </div>
      <div className={styles.tree}>
        {count ? (
          <Tree.DirectoryTree
            defaultExpandAll
            selectable
            expandAction={false}
            treeData={groups.map((group) => ({
              key: group.key,
              title: group.title,
              icon: <FolderClosed size={16} />,
              selectable: false,
              children: group.files.map((file) => ({
                key: file.artifact_id,
                title: file.filename,
                icon: <FileIcon name={file.filename} />,
                isLeaf: true,
                disabled: !file.available,
              })),
            }))}
            onSelect={([key]) => byKey.has(String(key)) && onOpen(byKey.get(String(key))!)}
          />
        ) : (
          <Empty
            image={Empty.PRESENTED_IMAGE_SIMPLE}
            description="上传的附件和 AI 生成的文件会显示在这里"
          />
        )}
      </div>
      <footer className={styles.footer}>
        <span>{count} 个文件</span>
        <span>当前会话文件</span>
      </footer>
    </aside>
  );
}
