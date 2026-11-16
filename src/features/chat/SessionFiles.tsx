import { Button, Dropdown, Empty, Tooltip, Tree } from 'antd';
import { Download, Eye, FolderClosed, FolderOpen, PanelRightClose, RefreshCw } from 'lucide-react';
import { useState } from 'react';
import type { FileRef } from '@/api/chat';
import { FileTypeIcon, formatBytes } from '@/components/fileType';
import styles from './SessionFiles.module.css';

interface Props {
  title: string;
  uploads: FileRef[];
  generated: FileRef[];
  selectedId?: string;
  refreshing: boolean;
  onRefresh: () => void;
  onPreview: (file: FileRef) => void;
  onDownload: (file: FileRef) => void;
  onClose: () => void;
}

interface Node {
  key: string;
  title: string;
  file?: FileRef;
  count?: number;
  disabled?: boolean;
  children?: Node[];
}

/** 当前会话的文件：用户上传的附件与 AI 生成的交付物。单击预览，右键可下载。 */
export function SessionFiles(props: Props) {
  const {
    title,
    uploads,
    generated,
    selectedId,
    refreshing,
    onRefresh,
    onPreview,
    onDownload,
    onClose,
  } = props;
  const treeData: Node[] = [
    { key: 'generated', title: 'AI生成的', files: generated },
    { key: 'uploads', title: '我上传的', files: uploads },
  ]
    .filter((group) => group.files.length)
    .map(({ key, title, files }) => ({
      key,
      title,
      count: files.length,
      children: files.map((file) => ({
        key: file.artifact_id,
        title: file.filename,
        file,
        disabled: !file.available,
      })),
    }));
  const [expanded, setExpanded] = useState<string[]>(['generated', 'uploads']);
  const count = new Set([...uploads, ...generated].map((f) => f.artifact_id)).size;

  const renderNode = (node: Node) => {
    if (!node.file) {
      const Icon = expanded.includes(node.key) ? FolderOpen : FolderClosed;
      return (
        <span className={styles.row}>
          <Icon size={16} className={styles.folder} />
          <span className={styles.name}>{node.title}</span>
          <span className={styles.count}>{node.count}</span>
        </span>
      );
    }
    const file = node.file;
    return (
      <Dropdown
        trigger={['contextMenu']}
        disabled={!file.available}
        menu={{
          items: [
            {
              key: 'preview',
              icon: <Eye size={14} />,
              label: '预览',
              onClick: () => onPreview(file),
            },
            {
              key: 'download',
              icon: <Download size={14} />,
              label: '下载',
              onClick: () => onDownload(file),
            },
          ],
        }}
      >
        <span className={styles.row} title={file.filename}>
          <FileTypeIcon name={file.filename} />
          <span className={styles.name}>{file.filename}</span>
          <span className={styles.size}>
            {file.available ? formatBytes(file.byte_size) : '已失效'}
          </span>
        </span>
      </Dropdown>
    );
  };

  return (
    <aside className={styles.panel}>
      <header className={styles.toolbar}>
        <span className={styles.heading}>会话文件</span>
        <Tooltip title="刷新">
          <Button
            type="text"
            size="small"
            icon={<RefreshCw size={15} />}
            loading={refreshing}
            onClick={onRefresh}
          />
        </Tooltip>
        <Tooltip title="收起">
          <Button type="text" size="small" icon={<PanelRightClose size={16} />} onClick={onClose} />
        </Tooltip>
      </header>
      <div className={styles.path} title={`工作区 / ${title}`}>
        工作区 / {title}
      </div>
      <div className={styles.tree}>
        {count ? (
          <Tree<Node>
            blockNode
            expandedKeys={expanded}
            onExpand={(keys) => setExpanded(keys.map(String))}
            showIcon={false}
            selectedKeys={selectedId ? [selectedId] : []}
            treeData={treeData.map((group) => ({ ...group, selectable: false }))}
            titleRender={renderNode}
            onSelect={(_, { node }) => node.file && onPreview(node.file)}
          />
        ) : (
          <Empty
            className={styles.empty}
            image={Empty.PRESENTED_IMAGE_SIMPLE}
            description="上传的附件和 AI 生成的文件会显示在这里"
          />
        )}
      </div>
      <footer className={styles.footer}>
        <span>{count} 个文件</span>
        <span>右键文件可下载</span>
      </footer>
    </aside>
  );
}
