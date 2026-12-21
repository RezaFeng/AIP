import { useMemo } from 'react';
import type { UseFormRegisterReturn } from 'react-hook-form';
import type { TenantRole } from '@/api/tenants';
import { MultiSelect } from '@/components/MultiSelect';
import { Input } from '@/components/ui/input';
import type { OrgTree } from '../constants';
import { FormField, IDENTIFIER_INPUT_PROPS } from '@/components/FieldLabel';
import { OrgSelect } from '../orgs/OrgSelect';

interface Props {
  idPrefix: string;
  tree: OrgTree;
  roles: TenantRole[];
  employeeNoField: UseFormRegisterReturn;
  positionTitleField: UseFormRegisterReturn;
  primaryOrgId: string;
  onPrimaryOrgChange: (orgId: string) => void;
  roleIds: number[];
  onRoleIdsChange: (roleIds: number[]) => void;
  errors: { employeeNo?: string; primaryOrgId?: string; positionTitle?: string };
  disabled?: boolean;
}

/** 成员在当前单位的落位信息：工号、主归属组织、岗位与初始角色。 */
export function PlacementFields({
  idPrefix,
  tree,
  roles,
  employeeNoField,
  positionTitleField,
  primaryOrgId,
  onPrimaryOrgChange,
  roleIds,
  onRoleIdsChange,
  errors,
  disabled,
}: Props) {
  const roleOptions = useMemo(
    () =>
      roles.map((role) => ({
        value: role.id,
        label: role.name,
        description: role.description ?? undefined,
      })),
    [roles],
  );

  return (
    <>
      <FormField id={`${idPrefix}-employee-no`} label="工号" error={errors.employeeNo}>
        <Input
          id={`${idPrefix}-employee-no`}
          maxLength={64}
          disabled={disabled}
          placeholder="选填，单位内唯一"
          className="font-mono"
          aria-invalid={Boolean(errors.employeeNo)}
          {...IDENTIFIER_INPUT_PROPS}
          {...employeeNoField}
        />
      </FormField>

      <FormField id={`${idPrefix}-org`} label="主归属组织" error={errors.primaryOrgId}>
        <OrgSelect
          id={`${idPrefix}-org`}
          tree={tree}
          value={primaryOrgId}
          disabled={disabled}
          invalid={Boolean(errors.primaryOrgId)}
          onChange={onPrimaryOrgChange}
        />
      </FormField>

      <FormField id={`${idPrefix}-position`} label="岗位" error={errors.positionTitle}>
        <Input
          id={`${idPrefix}-position`}
          maxLength={64}
          disabled={disabled}
          placeholder="选填，如：高级工程师"
          aria-invalid={Boolean(errors.positionTitle)}
          {...positionTitleField}
        />
      </FormField>

      <FormField id={`${idPrefix}-roles`} label="单位角色">
        <MultiSelect
          value={roleIds}
          onChange={onRoleIdsChange}
          options={roleOptions}
          disabled={disabled}
          placeholder="选择初始角色"
          searchPlaceholder="搜索角色…"
        />
      </FormField>
    </>
  );
}
