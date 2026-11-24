import { LoaderCircle } from 'lucide-react';
import { Switch } from '@/components/ui/switch';

interface Props {
  label: string;
  checked: boolean;
  loading?: boolean;
  disabled?: boolean;
  onChange: (checked: boolean) => void;
}

/** 工具行内的开关：文字标签在左（启用）。 */
export function LabeledSwitch({ label, checked, loading, disabled, onChange }: Props) {
  return (
    <label className="inline-flex shrink-0 cursor-pointer items-center gap-2 text-xs text-muted-foreground">
      <span>{label}</span>
      {loading && (
        <LoaderCircle
          className="size-3 animate-spin text-primary motion-reduce:animate-pulse"
          aria-hidden="true"
        />
      )}
      <Switch
        size="sm"
        checked={checked}
        disabled={disabled || loading}
        onCheckedChange={onChange}
      />
    </label>
  );
}
