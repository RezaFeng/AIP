import { ShimmeringText } from '@animate-ui/react/primitives/texts/shimmering';
import { SlidingNumber } from '@animate-ui/react/primitives/texts/sliding-number';
import { useEffect, useState } from 'react';
import { serverTimeToLocalMs } from '@/api/client';
import { LoadingDots } from '@/components/LoadingDots';
import { splitDuration } from '@/utils/format';

/** 实时递增耗时展示：自动按服务端时钟校准起点，避免前后端时钟偏差导致卡在 0 秒或跳变。 */
export function LiveElapsed({ startedAt }: { startedAt: number | undefined }) {
  const totalSeconds = useElapsedSeconds(startedAt, true);
  const { days, hours, minutes, seconds } = splitDuration(totalSeconds);
  if (days > 0) {
    return (
      <span className="inline-flex items-center gap-0.5 tabular-nums">
        <SlidingNumber number={days} />
        <span>天</span>
        {hours > 0 && (
          <>
            <SlidingNumber number={hours} className="ml-0.5" />
            <span>小时</span>
          </>
        )}
      </span>
    );
  }
  if (hours > 0) {
    return (
      <span className="inline-flex items-center gap-0.5 tabular-nums">
        <SlidingNumber number={hours} />
        <span>小时</span>
        {minutes > 0 && (
          <>
            <SlidingNumber number={minutes} className="ml-0.5" />
            <span>分</span>
          </>
        )}
      </span>
    );
  }
  if (minutes > 0) {
    return (
      <span className="inline-flex items-center gap-0.5 tabular-nums">
        <SlidingNumber number={minutes} />
        <span>分</span>
        <SlidingNumber number={seconds} className="ml-0.5" />
        <span>秒</span>
      </span>
    );
  }
  return (
    <span className="inline-flex items-center gap-0.5 tabular-nums">
      <SlidingNumber number={seconds} />
      <span>秒</span>
    </span>
  );
}

function useElapsedSeconds(startedAt: number | undefined, running: boolean) {
  const [mountedAt] = useState(() => Date.now());
  const [now, setNow] = useState(mountedAt);
  const start = startedAt !== undefined ? serverTimeToLocalMs(startedAt) : mountedAt;
  useEffect(() => {
    if (!running) return;
    const tick = () => setNow(Date.now());
    const timer = setInterval(tick, 1000);
    return () => clearInterval(timer);
  }, [running]);
  return Math.max(0, Math.floor((now - start) / 1000));
}

/** 等待首个事件时的占位（携带 startedAt 时同步实时计时）。 */
export function ThinkingIndicator({ startedAt }: { startedAt?: number }) {
  return (
    <span className="inline-flex items-center gap-2 text-sm" role="status">
      <ShimmeringText
        text="正在思考"
        className="text-sm font-medium"
        color="var(--muted-foreground)"
        shimmeringColor="var(--primary)"
        duration={1.4}
      />
      <span className="inline-flex items-center gap-1.5 text-xs text-muted-foreground tabular-nums">
        <LiveElapsed startedAt={startedAt} />
        <LoadingDots />
      </span>
    </span>
  );
}
