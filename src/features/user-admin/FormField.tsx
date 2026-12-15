import type { ReactNode } from 'react';
import { Label } from '@/components/ui/label';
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
  error?: string;
  /** 标签行右侧的辅助操作。 */
  action?: ReactNode;
  className?: string;
  children: ReactNode;
}

/** 表单项：标签 + 控件 + 按需出现的校验提示。 */
export function FormField({ id, label, error, action, className, children }: Props) {
  return (
    <div className={cn('flex flex-col gap-2', className)}>
      <div className="flex items-center justify-between gap-2">
        <Label htmlFor={id}>{label}</Label>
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
