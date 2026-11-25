import { CopyButton, CopyButtonIcon } from '@animate-ui/react/primitives/buttons/copy';
import { Check, Copy } from 'lucide-react';
import { useEffect, useRef, useState, type MouseEvent } from 'react';
import { Tooltip, TooltipContent, TooltipTrigger } from '@/components/ui/tooltip';
import { cn } from '@/lib/utils';

interface Props {
  text: string;
  label?: string;
  className?: string;
}

const COPY_RESET_MS = 3000;

/** 在非安全上下文（如局域网明文 HTTP）下 navigator.clipboard 不可用时，回退到选区复制。 */
function copyViaSelection(text: string): boolean {
  const area = document.createElement('textarea');
  area.value = text;
  area.setAttribute('readonly', '');
  area.style.position = 'fixed';
  area.style.top = '-9999px';
  area.style.left = '-9999px';
  document.body.appendChild(area);
  area.select();
  try {
    return document.execCommand('copy');
  } finally {
    document.body.removeChild(area);
  }
}

/** 带图标平滑切换的复制按钮。 */
export function CopyActionButton({ text, label = '复制', className }: Props) {
  const [fallbackCopied, setFallbackCopied] = useState(false);
  const timerRef = useRef<number | undefined>(undefined);
  const hasClipboard = typeof navigator !== 'undefined' && Boolean(navigator.clipboard?.writeText);

  useEffect(() => () => window.clearTimeout(timerRef.current), []);

  const handleClick = (event: MouseEvent<HTMLButtonElement>) => {
    if (hasClipboard || !text) return;
    // 阻止 Animate UI CopyButton 在缺少 navigator.clipboard 时抛出控制台错误
    event.preventDefault();
    if (!copyViaSelection(text)) return;
    setFallbackCopied(true);
    window.clearTimeout(timerRef.current);
    timerRef.current = window.setTimeout(() => setFallbackCopied(false), COPY_RESET_MS);
  };

  return (
    <Tooltip>
      <TooltipTrigger
        render={
          <CopyButton
            type="button"
            content={text}
            copied={hasClipboard ? undefined : fallbackCopied}
            onClick={handleClick}
            hoverScale={1}
            tapScale={0.97}
            aria-label={label}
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
      <TooltipContent>{label}</TooltipContent>
    </Tooltip>
  );
}
