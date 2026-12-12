import { HelpCircle } from 'lucide-react';
import { Label } from '@/components/ui/label';
import { Tooltip, TooltipContent, TooltipTrigger } from '@/components/ui/tooltip';
import { cn } from '@/lib/utils';

interface Props {
  htmlFor?: string;
  label: string;
  hint?: string;
  className?: string;
}

export function FieldLabel({ htmlFor, label, hint, className }: Props) {
  return (
    <div className={cn('inline-flex shrink-0 items-center gap-1', className)}>
      <Label htmlFor={htmlFor} className="text-sm font-medium whitespace-nowrap text-foreground">
        {label}
      </Label>
      {hint && (
        <Tooltip>
          <TooltipTrigger
            render={
              <button
                type="button"
                aria-label={`${label}说明`}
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
  );
}
