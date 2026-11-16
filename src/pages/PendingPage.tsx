import { Empty } from 'antd';
import styles from './PendingPage.module.css';

interface Props {
  title: string;
}

/** 功能尚在开发中的占位页，按交付顺序逐步替换。 */
export function PendingPage({ title }: Props) {
  return (
    <section className={styles.page}>
      <Empty description={`${title} · 开发中`} />
    </section>
  );
}
