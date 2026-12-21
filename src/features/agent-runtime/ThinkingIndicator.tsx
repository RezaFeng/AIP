import { ShimmeringText } from '@animate-ui/react/primitives/texts/shimmering';
import { LoadingDots } from '@/components/LoadingDots';

/** 等待首个事件时的占位。 */
export function ThinkingIndicator() {
  return (
    <span className="inline-flex items-center gap-2 text-sm" role="status">
      <ShimmeringText
        text="正在思考"
        className="text-sm font-medium"
        color="var(--muted-foreground)"
        shimmeringColor="var(--primary)"
        duration={1.4}
      />
      <LoadingDots />
    </span>
  );
}
