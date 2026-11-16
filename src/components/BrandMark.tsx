import { Sparkles } from 'lucide-react';
import styles from './BrandMark.module.css';

interface Props {
  size: number;
}

/** 品牌标记：蓝底圆角方块 + sparkles 图标。 */
export function BrandMark({ size }: Props) {
  return (
    <span className={styles.mark} style={{ width: size, height: size, borderRadius: size / 4 }}>
      <Sparkles size={Math.round(size * 0.55)} />
    </span>
  );
}
