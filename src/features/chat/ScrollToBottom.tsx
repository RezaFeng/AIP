import { Button } from 'antd';
import { ArrowDown } from 'lucide-react';
import styles from './ScrollToBottom.module.css';

interface Props {
  visible: boolean;
  /** 下方有正在生成的内容时强调提示。 */
  hasNew: boolean;
  onClick: () => void;
}

export function ScrollToBottom({ visible, hasNew, onClick }: Props) {
  return (
    <Button
      shape="round"
      size="small"
      color={hasNew ? 'primary' : 'default'}
      variant="outlined"
      icon={<ArrowDown size={14} />}
      className={styles.button}
      data-visible={visible}
      onClick={onClick}
      tabIndex={visible ? 0 : -1}
      aria-hidden={!visible}
    >
      {hasNew ? '有新回复' : '回到底部'}
    </Button>
  );
}
