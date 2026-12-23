import { AnimateIcon } from '@animate-ui/react/icons';
import { Sparkles } from '@/components/animate-ui/icons/sparkles';

interface Props {
  size: number;
}

/** 品牌标记：蓝底圆角方块 + 动效 sparkles 图标。 */
export function BrandMark({ size }: Props) {
  return (
    <AnimateIcon animateOnHover>
      <span
        className="inline-flex shrink-0 items-center justify-center bg-primary text-primary-foreground shadow-xs"
        style={{ width: size, height: size, borderRadius: size / 4 }}
      >
        <Sparkles size={Math.round(size * 0.55)} />
      </span>
    </AnimateIcon>
  );
}
