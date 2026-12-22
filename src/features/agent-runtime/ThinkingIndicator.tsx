import { useEffect, useState } from 'react';
import { serverTimeToLocalMs } from '@/api/client';
import { LoadingDots } from '@/components/LoadingDots';
import { splitDuration } from '@/utils/format';

/** 实时递增耗时展示：纯文本 tabular-nums 按秒刷新，避免数字弹簧动画在低配与云桌面环境空转 CPU。 */
export function LiveElapsed({ startedAt }: { startedAt: number | undefined }) {
  const totalSeconds = useElapsedSeconds(startedAt, true);
  const { days, hours, minutes, seconds } = splitDuration(totalSeconds);
  let label: string;
  if (days > 0) {
    label = hours > 0 ? `${days} 天 ${hours} 小时` : `${days} 天`;
  } else if (hours > 0) {
    label = minutes > 0 ? `${hours} 小时 ${minutes} 分` : `${hours} 小时`;
  } else if (minutes > 0) {
    label = `${minutes} 分 ${seconds} 秒`;
  } else {
    label = `${seconds} 秒`;
  }
  return <span className="tabular-nums">{label}</span>;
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
      <span className="text-sm font-medium text-muted-foreground">正在思考</span>
      <span className="inline-flex items-center gap-1.5 text-xs text-muted-foreground tabular-nums">
        <LiveElapsed startedAt={startedAt} />
        <LoadingDots />
      </span>
    </span>
  );
}
