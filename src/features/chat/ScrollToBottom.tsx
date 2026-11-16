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
    <button
      type="button"
      className={styles.button}
      data-visible={visible}
      data-new={hasNew}
      onClick={onClick}
      tabIndex={visible ? 0 : -1}
      aria-hidden={!visible}
    >
      <ArrowDown size={14} />
      {hasNew ? '有新回复' : '回到底部'}
    </button>
  );
}
