import { CircleHelp } from 'lucide-react';
import type { ReactNode } from 'react';
import { Field, FieldError } from '@/components/ui/field';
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

/** 表单项标签：后端尚不支持的项在名称后标注“暂未开放”。 */
export const PendingLabel = ({ label }: { label: ReactNode }) => (
  <span className="inline-flex items-center gap-1.5">
    <span>{label}</span>
    <span className="text-xs font-normal text-[var(--nw-text-tertiary)]">暂未开放</span>
  </span>
);

interface FieldLabelProps {
  htmlFor?: string;
  label: ReactNode;
  hint?: string;
  pending?: boolean;
  className?: string;
}

/** 通用表单字段标签，可选问号悬停说明或“暂未开放”标记。 */
export function FieldLabel({ htmlFor, label, hint, pending, className }: FieldLabelProps) {
  return (
    <div className={cn('inline-flex shrink-0 items-center gap-1.5', className)}>
      <Label htmlFor={htmlFor} className="text-sm font-medium whitespace-nowrap text-foreground">
        {pending ? <PendingLabel label={label} /> : label}
      </Label>
      {hint && (
        <Tooltip>
          <TooltipTrigger
            render={
              <button
                type="button"
                aria-label={typeof label === 'string' ? `${label}说明` : '字段说明'}
                className="inline-flex size-4 cursor-help items-center justify-center rounded-full text-[var(--nw-text-tertiary)] transition-colors hover:text-foreground focus-visible:ring-2 focus-visible:ring-ring focus-visible:outline-none"
              />
            }
          >
            <CircleHelp className="size-3.5" />
          </TooltipTrigger>
          <TooltipContent className="max-w-xs">{hint}</TooltipContent>
        </Tooltip>
      )}
    </div>
  );
}

interface FormFieldProps {
  id: string;
  label: ReactNode;
  hint?: string;
  error?: string;
  /** 标签行右侧的辅助操作。 */
  action?: ReactNode;
  className?: string;
  children: ReactNode;
}

/** 表单项：基于 Base UI Field 的标签 + 控件 + 按需出现的校验提示。 */
export function FormField({ id, label, hint, error, action, className, children }: FormFieldProps) {
  return (
    <Field invalid={Boolean(error)} className={cn('flex flex-col gap-2', className)}>
      <div className="flex items-center justify-between gap-2">
        <FieldLabel htmlFor={id} label={label} hint={hint} />
        {action}
      </div>
      {children}
      {error && (
        <FieldError id={`${id}-error`} match={true}>
          {error}
        </FieldError>
      )}
    </Field>
  );
}
