import { useCallback, useEffect, useRef, useState } from 'react';
import { toast } from 'sonner';

/** 管理复制按钮的短暂成功反馈状态，失败时给出统一提示。 */
export function useCopyState(resetMs = 3000) {
  const [copied, setCopied] = useState(false);
  const timerRef = useRef<number | undefined>(undefined);

  useEffect(() => () => window.clearTimeout(timerRef.current), []);

  const runCopy = useCallback(
    async (task: () => Promise<boolean>, onCopied?: () => void) => {
      const ok = await task();
      if (!ok) {
        toast.error('复制失败，请手动选中复制');
        return false;
      }
      setCopied(true);
      onCopied?.();
      window.clearTimeout(timerRef.current);
      timerRef.current = window.setTimeout(() => setCopied(false), resetMs);
      return true;
    },
    [resetMs],
  );

  return { copied, runCopy };
}
