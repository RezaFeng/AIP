import { ArrowDown } from 'lucide-react';
import { Button } from '@/components/ui/button';
import { cn } from '@/lib/utils';

interface Props {
  visible: boolean;
  /** 下方有正在生成的内容时强调提示。 */
  hasNew: boolean;
  onClick: () => void;
}

export function ScrollToBottom({ visible, hasNew, onClick }: Props) {
  return (
    <Button
      type="button"
      size="sm"
      variant={hasNew ? 'default' : 'outline'}
      onClick={onClick}
      tabIndex={visible ? 0 : -1}
      aria-hidden={!visible}
      className={cn(
        'absolute bottom-4 left-1/2 z-10 -translate-x-1/2 rounded-full shadow-md transition-[opacity,transform,background-color,border-color,color] duration-150 motion-reduce:translate-y-0 motion-reduce:transition-opacity',
        visible
          ? 'pointer-events-auto translate-y-0 opacity-100'
          : 'pointer-events-none translate-y-2 opacity-0',
      )}
    >
      <ArrowDown className="size-3.5" />
      <span>{hasNew ? '有新回复' : '回到底部'}</span>
    </Button>
  );
}
