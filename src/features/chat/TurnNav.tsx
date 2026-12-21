import { memo, useEffect, useState, type RefObject } from 'react';
import { cn } from '@/lib/utils';
import { answerOf, type Turn } from './reply';

const BOTTOM_THRESHOLD = 80;
const CURRENT_OFFSET = 96;

interface Props {
  turns: Turn[];
  viewportRef: RefObject<HTMLDivElement | null>;
  onJump: (turn: Turn) => void;
}

/** 提问与回答摘要（去掉 Markdown 标记后的前一段文字）。 */
function Preview({ turn }: { turn: Turn }) {
  const summary = answerOf(turn.reply)
    .slice(0, 400)
    .replace(/[#>*`|_~-]+/g, ' ')
    .replace(/\s+/g, ' ')
    .trim()
    .slice(0, 80);
  return (
    <div className="pointer-events-none w-60 rounded-lg border border-border bg-popover p-3 text-left shadow-md">
      <p className="line-clamp-2 text-xs font-medium text-foreground">{turn.question.content}</p>
      {summary && <p className="mt-1.5 line-clamp-2 text-xs text-muted-foreground">{summary}</p>}
    </div>
  );
}

/** 对话右侧的提问锚点：内部自管理 rAF 节流滚动追踪，避免滚动触发主对话树重渲染。 */
export const TurnNav = memo(function TurnNav({ turns, viewportRef, onJump }: Props) {
  const [hovered, setHovered] = useState<number>();
  const [scrollState, setScrollState] = useState({ atBottom: true, current: 0 });
  const hasNav = turns.length >= 2;

  useEffect(() => {
    const el = viewportRef.current;
    if (!el || !hasNav) return;
    let rafId = 0;

    const measure = () => {
      rafId = 0;
      const atBottom = el.scrollHeight - el.scrollTop - el.clientHeight < BOTTOM_THRESHOLD;
      const line = el.getBoundingClientRect().top + CURRENT_OFFSET;
      const markers = el.querySelectorAll<HTMLElement>('[data-turn-index]');
      const current = Math.max(
        0,
        [...markers].findLastIndex((node) => node.getBoundingClientRect().top <= line),
      );
      setScrollState((prev) =>
        prev.atBottom === atBottom && prev.current === current ? prev : { atBottom, current },
      );
    };

    const onScroll = () => {
      if (!rafId) rafId = requestAnimationFrame(measure);
    };

    measure();
    el.addEventListener('scroll', onScroll, { passive: true });
    return () => {
      if (rafId) cancelAnimationFrame(rafId);
      el.removeEventListener('scroll', onScroll);
    };
  }, [hasNav, turns.length, viewportRef]);

  if (!hasNav) return null;
  const activeIndex = scrollState.atBottom ? turns.length - 1 : scrollState.current;

  return (
    <nav
      aria-label="提问导航"
      className="absolute top-1/2 right-3 z-10 flex -translate-y-1/2 flex-col items-end gap-1.5"
    >
      {turns.map((turn, index) => (
        <div
          key={turn.runId}
          className="relative flex items-center"
          onMouseEnter={() => setHovered(index)}
          onMouseLeave={() => setHovered((curr) => (curr === index ? undefined : curr))}
        >
          {hovered === index && (
            <div className="absolute top-1/2 right-5 z-20 -translate-y-1/2">
              <Preview turn={turn} />
            </div>
          )}
          <button
            type="button"
            onClick={() => onJump(turn)}
            onFocus={() => setHovered(index)}
            onBlur={() => setHovered((curr) => (curr === index ? undefined : curr))}
            aria-label={`跳转到第 ${index + 1} 轮提问`}
            className={cn(
              'h-1 cursor-pointer rounded-full transition-[width,background-color] duration-150 outline-none focus-visible:ring-2 focus-visible:ring-ring motion-reduce:transition-colors',
              index === activeIndex
                ? 'w-5 bg-primary'
                : 'w-3 bg-border hover:w-4 hover:bg-muted-foreground/60',
            )}
          />
        </div>
      ))}
    </nav>
  );
});
