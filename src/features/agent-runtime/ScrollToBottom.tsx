import { ThreadPrimitive } from '@assistant-ui/react';
import { ArrowDown } from 'lucide-react';
import { Button } from '@/components/ui/button';
import { cn } from '@/lib/utils';

interface Props {
  /** 下方有正在生成的内容时强调提示。 */
  hasNew: boolean;
}

/** 对话回到底部悬浮按钮，复用 ThreadPrimitive.ScrollToBottom 的视口贴底检测与滚动行为。 */
export function ScrollToBottom({ hasNew }: Props) {
  return (
    <ThreadPrimitive.ScrollToBottom
      behavior="smooth"
      render={
        <Button
          type="button"
          size="sm"
          variant={hasNew ? 'default' : 'outline'}
          className={cn(
            'absolute -top-11 left-1/2 z-20 -translate-x-1/2 rounded-full shadow-md transition-[opacity,transform,background-color,border-color,color] duration-150 motion-reduce:translate-y-0 motion-reduce:transition-opacity',
            'disabled:pointer-events-none disabled:translate-y-2 disabled:opacity-0',
          )}
        >
          <ArrowDown className="size-3.5" />
          <span>{hasNew ? '有新回复' : '回到底部'}</span>
        </Button>
      }
    />
  );
}
