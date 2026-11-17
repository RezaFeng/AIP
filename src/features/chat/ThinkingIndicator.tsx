import { LoadingDots } from '@/components/LoadingDots';
import styles from './ThinkingIndicator.module.css';

/** 等待首个事件时的占位。 */
export function ThinkingIndicator() {
  return (
    <span className={styles.indicator} role="status">
      正在思考
      <LoadingDots />
    </span>
  );
}
