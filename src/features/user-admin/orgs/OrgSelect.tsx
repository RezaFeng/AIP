import { useMemo } from 'react';
import type { OrgUnit } from '@/api/tenants';
import {
  Select,
  SelectContent,
  SelectItem,
  SelectTrigger,
  SelectValue,
} from '@/components/ui/select';
import { flattenOrgTree, formatOrgPath, type OrgTree } from '../constants';

const NO_EXTRA_OPTIONS: { value: string; label: string }[] = [];

interface Props {
  id: string;
  tree: OrgTree;
  value: string;
  onChange: (value: string) => void;
  /** 限定可选组织；不传则为全部。 */
  options?: OrgUnit[];
  /** 额外的固定选项（如“全单位”）。 */
  extraOptions?: { value: string; label: string }[];
  placeholder?: string;
  disabled?: boolean;
  invalid?: boolean;
  className?: string;
}

/** 以组织全路径为名称的单选下拉。 */
export function OrgSelect({
  id,
  tree,
  value,
  onChange,
  options,
  extraOptions = NO_EXTRA_OPTIONS,
  placeholder = '请选择组织',
  disabled,
  invalid,
  className,
}: Props) {
  const items = useMemo(() => {
    const orgs = options ?? flattenOrgTree(tree.roots);
    return [
      ...extraOptions,
      ...orgs.map((org) => ({ value: String(org.id), label: formatOrgPath(org, tree.byId) })),
    ];
  }, [options, tree, extraOptions]);

  return (
    <Select
      disabled={disabled}
      value={value || null}
      items={items}
      onValueChange={(next) => next && onChange(next)}
    >
      <SelectTrigger id={id} className={className ?? 'w-full'} aria-invalid={invalid}>
        <SelectValue placeholder={placeholder} />
      </SelectTrigger>
      <SelectContent>
        {items.map((item) => (
          <SelectItem key={item.value} value={item.value}>
            {item.label}
          </SelectItem>
        ))}
      </SelectContent>
    </Select>
  );
}
