import { useMemo } from 'react';
import type { TenantRole } from '@/api/tenants';
import {
  Select,
  SelectContent,
  SelectItem,
  SelectTrigger,
  SelectValue,
} from '@/components/ui/select';

interface Props {
  id: string;
  roles: TenantRole[];
  value: string;
  onChange: (roleId: string) => void;
  placeholder?: string;
  disabled?: boolean;
  invalid?: boolean;
}

/** 单位角色单选下拉。 */
export function RoleSelect({
  id,
  roles,
  value,
  onChange,
  placeholder = '请选择角色',
  disabled,
  invalid,
}: Props) {
  const items = useMemo(
    () => roles.map((role) => ({ value: String(role.id), label: role.name })),
    [roles],
  );

  return (
    <Select
      disabled={disabled}
      value={value || null}
      items={items}
      onValueChange={(next) => next && onChange(next)}
    >
      <SelectTrigger id={id} className="w-full" aria-invalid={invalid}>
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
