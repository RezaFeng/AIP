import { Button, ConfigProvider, Tabs, Tooltip } from 'antd';
import { FolderOpen, PanelRightClose } from 'lucide-react';
import { lazy, Suspense, useEffect, useState, type ReactNode } from 'react';
import type { FileRef } from '@/api/chat';
import { FileTypeIcon } from '@/components/fileType';
import styles from './Workspace.module.css';

/** 预览引擎体积大，不进入首屏包；文件栏打开后空闲时预取，点击文件时无需再等待代码加载。 */
const loadPreview = () => import('./FilePreview');
const FilePreview = lazy(() => loadPreview().then((module) => ({ default: module.FilePreview })));

const FILES_TAB = 'files';

/**
 * 文件栏的标签页状态：“文件”标签显示文件树，每个预览的文件各占一个标签。
 * 关闭全部标签即收起文件栏；收起按钮只隐藏文件栏，保留已打开的标签。
 */
export function useWorkspaceTabs() {
  const [open, setOpen] = useState(false);
  const [previews, setPreviews] = useState<FileRef[]>([]);
  const [showFiles, setShowFiles] = useState(true);
  const [active, setActive] = useState(FILES_TAB);

  const openFiles = () => {
    setShowFiles(true);
    setActive(FILES_TAB);
    setOpen(true);
  };

  const openPreview = (file: FileRef) => {
    // 从收起状态打开时带上文件树，便于继续浏览其他文件
    if (!open && previews.length === 0) setShowFiles(true);
    setPreviews((tabs) =>
      tabs.some((t) => t.artifact_id === file.artifact_id) ? tabs : [...tabs, file],
    );
    setActive(file.artifact_id);
    setOpen(true);
  };

  const close = (key: string) => {
    const keys = [...(showFiles ? [FILES_TAB] : []), ...previews.map((f) => f.artifact_id)];
    const rest = keys.filter((k) => k !== key);
    if (key === FILES_TAB) setShowFiles(false);
    else setPreviews((tabs) => tabs.filter((t) => t.artifact_id !== key));
    if (rest.length === 0) {
      setOpen(false);
      setShowFiles(true);
      setActive(FILES_TAB);
    } else if (key === active) {
      // 关闭当前标签时激活相邻的标签
      setActive(rest[Math.min(keys.indexOf(key), rest.length - 1)]);
    }
  };

  return {
    open,
    previews,
    showFiles,
    active,
    activeFileId: active === FILES_TAB ? undefined : active,
    setActive,
    openFiles,
    openPreview,
    close,
    collapse: () => setOpen(false),
  };
}

export type WorkspaceTabs = ReturnType<typeof useWorkspaceTabs>;

/** 胶囊式标签：透明底、紧凑内边距（高度见样式）。 */
const tabsTheme = {
  components: {
    Tabs: {
      cardBg: 'transparent',
      cardPaddingSM: '0 4px 0 10px',
    },
  },
};

/** 卡片标签默认带边框、仅上方圆角，且选择器层级较深；语义样式以内联方式覆盖。 */
const tabItemStyle = { border: 0, borderRadius: 'var(--ant-border-radius-lg)' };

interface Props {
  tabs: WorkspaceTabs;
  files: ReactNode;
  onDownload: (file: FileRef) => void;
}

export function Workspace({ tabs, files, onDownload }: Props) {
  useEffect(() => {
    const idle = requestIdleCallback(() => void loadPreview());
    return () => cancelIdleCallback(idle);
  }, []);

  const items = [
    ...(tabs.showFiles
      ? [
          {
            key: FILES_TAB,
            label: (
              <TabLabel icon={<FolderOpen size={16} className={styles.folder} />} text="文件" />
            ),
            children: files,
          },
        ]
      : []),
    ...tabs.previews.map((file) => ({
      key: file.artifact_id,
      label: <TabLabel icon={<FileTypeIcon name={file.filename} />} text={file.filename} />,
      children: (
        <Suspense>
          <FilePreview file={file} onDownload={onDownload} />
        </Suspense>
      ),
    })),
  ];

  return (
    <aside className={styles.workspace}>
      <ConfigProvider theme={tabsTheme}>
        <Tabs
          type="editable-card"
          hideAdd
          size="small"
          tabBarGutter={2}
          className={styles.tabs}
          classNames={{
            header: styles.header,
            item: styles.tab,
            remove: styles.remove,
            body: styles.body,
            content: styles.pane,
          }}
          styles={{ item: tabItemStyle }}
          activeKey={tabs.active}
          onChange={tabs.setActive}
          onEdit={(key, action) => action === 'remove' && tabs.close(String(key))}
          items={items}
          tabBarExtraContent={{
            right: (
              <div className={styles.extra}>
                <Tooltip title="收起文件栏">
                  <Button
                    type="text"
                    size="small"
                    icon={<PanelRightClose size={16} />}
                    onClick={tabs.collapse}
                    aria-label="收起文件栏"
                  />
                </Tooltip>
              </div>
            ),
          }}
        />
      </ConfigProvider>
    </aside>
  );
}

function TabLabel({ icon, text }: { icon: ReactNode; text: string }) {
  return (
    <span className={styles.tabLabel} title={text}>
      {icon}
      <span className={styles.tabText}>{text}</span>
    </span>
  );
}
