import { useEffect, useState } from 'react';
import { LoadingDots } from '@/components/LoadingDots';
import { splitDuration } from '@/utils/format';
import type { ElapsedAnchor } from './reply';

/** 实时递增耗时展示：纯文本 tabular-nums 按秒基于单调时钟锚点刷新，免疫客户端时钟偏差。 */
export function LiveElapsed({ anchor }: { anchor?: ElapsedAnchor }) {
  const totalSeconds = useElapsedSeconds(anchor, true);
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

function useElapsedSeconds(anchor: ElapsedAnchor | undefined, running: boolean) {
  const [mountedMono] = useState(() => performance.now());
  const [nowMono, setNowMono] = useState(mountedMono);
  useEffect(() => {
    if (!running) return;
    const timer = setInterval(() => setNowMono(performance.now()), 1000);
    return () => clearInterval(timer);
  }, [running]);
  const elapsedMs = anchor
    ? Math.max(0, anchor.baseElapsedMs + Math.max(0, nowMono - anchor.anchorMonoMs))
    : Math.max(0, nowMono - mountedMono);
  return Math.floor(elapsedMs / 1000);
}

/** 等待首个事件时的占位（携带 anchor 时同步单调时钟计时）。 */
export function ThinkingIndicator({ anchor }: { anchor?: ElapsedAnchor }) {
  return (
    <span className="inline-flex items-center gap-2 text-sm" role="status">
      <span className="text-sm font-medium text-muted-foreground">正在思考</span>
      <span className="inline-flex items-center gap-1.5 text-xs text-muted-foreground tabular-nums">
        <LiveElapsed anchor={anchor} />
        <LoadingDots />
      </span>
    </span>
  );
}
