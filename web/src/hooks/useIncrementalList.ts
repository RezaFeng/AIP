import { useEffect, useMemo, useRef, useState } from 'react';

/** 增量滚动列表 hook：配合 IntersectionObserver 哨兵，每批加载 step 条。 */
export function useIncrementalList<T>(items: readonly T[], resetKey: string, step = 20) {
  const [batch, setBatch] = useState({ key: resetKey, limit: step });
  const scrollRef = useRef<HTMLDivElement>(null);
  const sentinelRef = useRef<HTMLDivElement>(null);

  const visibleLimit = batch.key === resetKey ? batch.limit : step;
  const visible = useMemo(() => items.slice(0, visibleLimit), [items, visibleLimit]);
  const hasMore = visible.length < items.length;

  const loadMore = () =>
    setBatch((prev) => {
      const current = prev.key === resetKey ? prev.limit : step;
      return { key: resetKey, limit: Math.min(items.length, current + step) };
    });

  useEffect(() => {
    const root = scrollRef.current;
    const target = sentinelRef.current;
    if (!root || !target || !hasMore) return;
    const observer = new IntersectionObserver(
      (entries) => {
        if (entries.some((entry) => entry.isIntersecting)) loadMore();
      },
      { root, rootMargin: '120px' },
    );
    observer.observe(target);
    return () => observer.disconnect();
  });

  return { visible, hasMore, scrollRef, sentinelRef, loadMore };
}
