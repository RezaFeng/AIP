import type { ReactNode } from 'react';
import styles from './ShimmerText.module.css';

/** 进行中的文字：高光从左向右循环扫过，表达“正在流动”而非闪烁。 */
export function ShimmerText({ children }: { children: ReactNode }) {
  return <span className={styles.shimmer}>{children}</span>;
}
