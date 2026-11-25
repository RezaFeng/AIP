import { CopyButton, CopyButtonIcon } from '@animate-ui/react/primitives/buttons/copy';
import { Check, Copy } from 'lucide-react';
import type { MouseEvent } from 'react';
import { Tooltip, TooltipContent, TooltipTrigger } from '@/components/ui/tooltip';
import { useCopyState } from '@/hooks/useCopyState';
import { cn } from '@/lib/utils';
import { copyText } from '@/utils/clipboard';

interface Props {
  text: string;
  label?: string;
  className?: string;
}

/** 带图标平滑切换的复制按钮，支持局域网明文 HTTP 选区复制回退。 */
export function CopyActionButton({ text, label = '复制', className }: Props) {
  const { copied, runCopy } = useCopyState(3000);

  const handleClick = (event: MouseEvent<HTMLButtonElement>) => {
    // 统一走 copyText（Clipboard API 失败时自动回退选区复制），避免内置写入在非安全上下文抛错
    event.preventDefault();
    if (!text) return;
    void runCopy(() => copyText(text));
  };

  return (
    <Tooltip>
      <TooltipTrigger
        render={
          <CopyButton
            type="button"
            content={text}
            copied={copied}
            onClick={handleClick}
            hoverScale={1}
            tapScale={0.97}
            aria-label={copied ? '已复制' : label}
            className={cn(
              'inline-flex size-7 cursor-pointer items-center justify-center rounded-md text-muted-foreground transition-colors hover:bg-accent hover:text-foreground focus-visible:ring-2 focus-visible:ring-ring focus-visible:outline-none',
              className,
            )}
          />
        }
      >
        <CopyButtonIcon
          icon={<Copy className="size-3.5" />}
          copiedIcon={<Check className="size-3.5 text-[var(--nw-success)]" />}
        />
      </TooltipTrigger>
      <TooltipContent>{copied ? '已复制' : label}</TooltipContent>
    </Tooltip>
  );
}
