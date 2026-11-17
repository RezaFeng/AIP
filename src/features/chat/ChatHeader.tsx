import { App, Badge, Button, Dropdown, Tooltip, type MenuProps } from 'antd';
import { Ellipsis, Menu, PanelRightOpen, Search } from 'lucide-react';
import type { ReactNode } from 'react';
import { useChatLayout } from './ChatPage';
import styles from './ChatHeader.module.css';

interface Props {
  title?: ReactNode;
  menu?: MenuProps['items'];
  /** 文件栏收起时显示展开按钮。 */
  onOpenFiles?: () => void;
  fileCount?: number;
  /** 底部分隔线，新对话页不需要。 */
  bordered?: boolean;
}

export function ChatHeader({ title, menu, onOpenFiles, fileCount = 0, bordered = true }: Props) {
  const { message } = App.useApp();
  const { openConversations } = useChatLayout();

  return (
    <header className={styles.header} data-bordered={bordered}>
      {openConversations && (
        <Button
          type="text"
          icon={<Menu size={18} />}
          onClick={openConversations}
          aria-label="对话列表"
        />
      )}
      <h1 className={styles.title}>{title}</h1>
      {menu && (
        <>
          <Button
            type="text"
            icon={<Search size={18} />}
            onClick={() => message.info('对话内搜索暂未开放')}
            aria-label="搜索对话内容"
          />
          <Dropdown menu={{ items: menu }} trigger={['click']} placement="bottomRight">
            <Button type="text" icon={<Ellipsis size={18} />} aria-label="对话操作" />
          </Dropdown>
        </>
      )}
      {onOpenFiles && (
        <Tooltip title="会话文件">
          <Badge count={fileCount} size="small" offset={[-4, 4]} color="#2264e5">
            <Button
              type="text"
              icon={<PanelRightOpen size={18} />}
              onClick={onOpenFiles}
              aria-label="展开文件栏"
            />
          </Badge>
        </Tooltip>
      )}
    </header>
  );
}
