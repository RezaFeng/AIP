import { CopyButton, CopyButtonIcon } from '@animate-ui/react/primitives/buttons/copy';
import {
  transition as motionTransition,
  useShouldReduceMotion,
  useTempoTransition,
} from '@animate-ui/react/utils/motion';
import type { VariantProps } from 'class-variance-authority';
import { Check, Copy } from 'lucide-react';
import { AnimatePresence, motion } from 'motion/react';
import type { MouseEvent } from 'react';
import { buttonVariants } from '@/components/ui/button';
import { Tooltip, TooltipContent, TooltipTrigger } from '@/components/ui/tooltip';
import { useCopyState } from '@/hooks/useCopyState';
import { cn } from '@/lib/utils';
import { copyText } from '@/utils/clipboard';

interface CopyStateIconProps {
  copied: boolean;
  className?: string;
}

/** 轻量复制状态图标，在 Copy / Check 间平滑缩放切换。 */
export function CopyStateIcon({ copied, className = 'size-3.5' }: CopyStateIconProps) {
  const reduce = useShouldReduceMotion();
  const swapTransition = useTempoTransition(motionTransition.swap);

  return (
    <span className="relative inline-flex items-center justify-center">
      <AnimatePresence mode="popLayout" initial={false}>
        <motion.span
          key={copied ? 'copied' : 'copy'}
          aria-hidden="true"
          initial={reduce ? { opacity: 0 } : { opacity: 0, scale: 0.5 }}
          animate={reduce ? { opacity: 1 } : { opacity: 1, scale: 1 }}
          exit={reduce ? { opacity: 0 } : { opacity: 0, scale: 0.5 }}
          transition={swapTransition}
          className="inline-flex"
        >
          {copied ? (
            <Check className={cn(className, 'text-[var(--nw-success)]')} />
          ) : (
            <Copy className={className} />
          )}
        </motion.span>
      </AnimatePresence>
    </span>
  );
}

interface Props {
  text: string;
  label?: string;
  /** 传入时渲染带文案按钮模式（使用 CopyButton + CopyButtonIcon 平滑切换）。 */
  buttonText?: string;
  copiedText?: string;
  onCopied?: () => void;
  variant?: VariantProps<typeof buttonVariants>['variant'];
  size?: VariantProps<typeof buttonVariants>['size'];
  className?: string;
}

/** 带图标平滑切换的复制按钮，支持局域网明文 HTTP 选区复制回退。 */
export function CopyActionButton({
  text,
  label = '复制',
  buttonText,
  copiedText = '已复制',
  onCopied,
  variant = 'outline',
  size = 'xs',
  className,
}: Props) {
  const { copied, runCopy } = useCopyState(3000);

  const handleClick = (event: MouseEvent<HTMLButtonElement>) => {
    // 统一走 copyText（Clipboard API 失败时自动回退选区复制），避免内置写入在非安全上下文抛错
    event.preventDefault();
    if (!text) return;
    void runCopy(() => copyText(text), onCopied);
  };

  if (buttonText !== undefined) {
    const iconClass = size === 'xs' || size === 'icon-xs' ? 'size-3' : 'size-3.5';
    return (
      <CopyButton
        type="button"
        content={text}
        copied={copied}
        onClick={handleClick}
        hoverScale={1}
        tapScale={0.97}
        className={cn(buttonVariants({ variant, size }), className)}
      >
        <CopyButtonIcon
          icon={<Copy className={iconClass} />}
          copiedIcon={<Check className={cn(iconClass, 'text-[var(--nw-success)]')} />}
        />
        <span>{copied ? copiedText : buttonText}</span>
      </CopyButton>
    );
  }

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
