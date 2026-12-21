import { useMemo, useState } from 'react';
import { useDebouncedValue } from '@/hooks/useDebouncedValue';
import { memberDisplayLabel } from '../constants';
import { PersonPicker } from './PersonPicker';
import { useTenantMembers } from '../queries';

interface Props {
  value: string;
  onChange: (userId: string) => void;
  invalid?: boolean;
  disabled?: boolean;
}

/** 在当前单位成员中检索并选择授权对象。 */
export function MemberPicker({ value, onChange, invalid, disabled }: Props) {
  const [keyword, setKeyword] = useState('');
  const q = useDebouncedValue(keyword.trim()) || undefined;
  const members = useTenantMembers({ q, member_status: 'active', page_size: 30 });

  const items = useMemo(
    () =>
      (members.data?.items ?? []).map((member) => ({
        id: member.user_id,
        label: memberDisplayLabel(member),
        detail: member.employee_no
          ? `@${member.username} (${member.employee_no})`
          : `@${member.username}`,
      })),
    [members.data],
  );

  return (
    <PersonPicker
      items={items}
      loading={members.isPending}
      keyword={keyword}
      onKeywordChange={setKeyword}
      value={value}
      onChange={onChange}
      ariaLabel="单位成员"
      invalid={invalid}
      disabled={disabled}
    />
  );
}
