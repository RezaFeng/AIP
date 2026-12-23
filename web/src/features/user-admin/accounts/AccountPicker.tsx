import { useMemo, useState } from 'react';
import { useDebouncedValue } from '@/hooks/useDebouncedValue';
import { PersonPicker } from '../members/PersonPicker';
import { useManagedUsers, useTenantMembers } from '../queries';
import { userDisplayLabel } from '../validation';

interface Props {
  value: string;
  onChange: (userId: string) => void;
  invalid?: boolean;
  disabled?: boolean;
}

/** 平台管理员从全局账号目录中检索并选择要加入当前单位的账号。 */
export function AccountPicker({ value, onChange, invalid, disabled }: Props) {
  const [keyword, setKeyword] = useState('');
  const q = useDebouncedValue(keyword.trim()) || undefined;
  const accounts = useManagedUsers({ q, page_size: 30, status: 1 });
  const members = useTenantMembers({ q, page_size: 100 });

  const items = useMemo(() => {
    const memberIds = new Set((members.data?.items ?? []).map((member) => member.user_id));
    return (accounts.data?.items ?? []).map((account) => ({
      id: account.id,
      label: userDisplayLabel(account),
      detail: account.mail ? `@${account.username} (${account.mail})` : `@${account.username}`,
      disabledReason: memberIds.has(account.id) ? '已在本单位' : undefined,
    }));
  }, [accounts.data, members.data]);

  return (
    <PersonPicker
      items={items}
      loading={accounts.isPending}
      keyword={keyword}
      onKeywordChange={setKeyword}
      value={value}
      onChange={onChange}
      ariaLabel="全局账号"
      invalid={invalid}
      disabled={disabled}
    />
  );
}
