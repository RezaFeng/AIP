import { Spin, Tag } from 'antd';
import styles from './TestStatus.module.css';

export type TestStatusKind = 'testing' | 'passed' | 'failed' | 'neutral';

const tagColors = { passed: 'success', failed: 'error', neutral: undefined } as const;

/** 连接检测与模型测试的统一状态：进行中为加载圈加文字，结果为标签（失败原因可换行）。 */
export function TestStatus({ status, children }: { status: TestStatusKind; children: string }) {
  if (status === 'testing') {
    return (
      <span className={styles.testing}>
        <Spin size="small" />
        {children}
      </span>
    );
  }
  return (
    <Tag color={tagColors[status]} variant="filled" className={styles.tag}>
      {children}
    </Tag>
  );
}
