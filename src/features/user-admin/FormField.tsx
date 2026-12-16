import { HelpCircle } from 'lucide-react';
import type { ReactNode } from 'react';
import { Label } from '@/components/ui/label';
import { Tooltip, TooltipContent, TooltipTrigger } from '@/components/ui/tooltip';
import { cn } from '@/lib/utils';

/** 用户名、邮箱、编码等标识类输入：关闭自动纠错与首字母大写。 */
export const IDENTIFIER_INPUT_PROPS = {
  autoComplete: 'off',
  autoCorrect: 'off',
  autoCapitalize: 'none',
  spellCheck: false,
} as const;

interface Props {
  id: string;
  label: ReactNode;
  hint?: string;
  error?: string;
  /** 标签行右侧的辅助操作。 */
  action?: ReactNode;
  className?: string;
  children: ReactNode;
}

/** 表单项：标签 + 控件 + 按需出现的校验提示。 */
export function FormField({ id, label, hint, error, action, className, children }: Props) {
  return (
    <div className={cn('flex flex-col gap-2', className)}>
      <div className="flex items-center justify-between gap-2">
        <div className="inline-flex items-center gap-1">
          <Label htmlFor={id}>{label}</Label>
          {hint && (
            <Tooltip>
              <TooltipTrigger
                render={
                  <button
                    type="button"
                    aria-label={`${typeof label === 'string' ? label : '字段'}说明`}
                    className="inline-flex size-4 cursor-pointer items-center justify-center rounded-full text-muted-foreground transition-colors hover:text-foreground focus-visible:ring-2 focus-visible:ring-ring focus-visible:outline-none"
                  />
                }
              >
                <HelpCircle className="size-3.5" />
              </TooltipTrigger>
              <TooltipContent className="max-w-xs">{hint}</TooltipContent>
            </Tooltip>
          )}
        </div>
        {action}
      </div>
      {children}
      {error && (
        <p id={`${id}-error`} role="alert" className="text-xs text-destructive">
          {error}
        </p>
      )}
    </div>
  );
}
