import { CircleHelp } from 'lucide-react';
import { Label } from '@/components/ui/label';
import { Tooltip, TooltipContent, TooltipTrigger } from '@/components/ui/tooltip';
import { cn } from '@/lib/utils';

/** 表单项标签：后端尚不支持的项在名称后标注“暂未开放”。 */
export const PendingLabel = ({ label }: { label: string }) => (
  <span className="inline-flex items-center gap-1.5">
    <span>{label}</span>
    <span className="text-xs font-normal text-[var(--nw-text-tertiary)]">暂未开放</span>
  </span>
);

interface FieldLabelProps {
  htmlFor?: string;
  label: string;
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
                aria-label={`${label}说明`}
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

/** 兼容旧名 FieldHint，等价于 FieldLabel。 */
export const FieldHint = FieldLabel;
