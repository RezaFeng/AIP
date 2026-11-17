import { LoaderCircle } from 'lucide-react';
import { ShimmerText } from '@/components/ShimmerText';
import styles from './ThinkingIndicator.module.css';

/** 等待首个事件时的占位。 */
export function ThinkingIndicator() {
  return (
    <span className={styles.indicator} role="status">
      <LoaderCircle size={14} className={styles.spin} />
      <ShimmerText>正在思考</ShimmerText>
    </span>
  );
}
