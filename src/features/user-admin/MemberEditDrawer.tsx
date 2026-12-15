import { zodResolver } from '@hookform/resolvers/zod';
import { Plus, X } from 'lucide-react';
import { Controller, useFieldArray, useForm, useWatch } from 'react-hook-form';
import { tenantApi, type TenantMember } from '@/api/tenants';
import { InfoPanel } from '@/components/InfoPanel';
import { Button } from '@/components/ui/button';
import { Input } from '@/components/ui/input';
import { RadioGroup, RadioGroupItem } from '@/components/ui/radio-group';
import {
  Sheet,
  SheetContent,
  SheetDescription,
  SheetFooter,
  SheetHeader,
  SheetTitle,
} from '@/components/ui/sheet';
import { Switch } from '@/components/ui/switch';
import { useAction } from '@/hooks/useAction';
import { memberDisplayLabel } from './constants';
import { FormField, IDENTIFIER_INPUT_PROPS } from './FormField';
import { MemberRoleSection } from './MemberRoleSection';
import { OrgSelect } from './OrgSelect';
import { useOrgTree, useRefreshUserAdmin, useTenantRoleBindings, useTenantRoles } from './queries';
import { memberEditSchema, type MemberEditFormValues } from './validation';

const EDIT_FORM_ID = 'member-edit-form';

interface Props {
  open: boolean;
  sessionKey: number;
  member?: TenantMember;
  currentUserId?: number;
  /** 是否拥有角色授权权限（role:manage）。 */
  canManageRole: boolean;
  onOpenChange: (open: boolean) => void;
}

export function MemberEditDrawer({
  open,
  sessionKey,
  member,
  currentUserId,
  canManageRole,
  onOpenChange,
}: Props) {
  return (
    <Sheet open={open} onOpenChange={onOpenChange}>
      <SheetContent side="right" className="w-full gap-0 p-0 sm:max-w-[520px]">
        {member && (
          <MemberEditBody
            key={`${sessionKey}-${member.user_id}-${member.version}`}
            member={member}
            isSelf={member.user_id === currentUserId}
            canManageRole={canManageRole}
            onClose={() => onOpenChange(false)}
          />
        )}
      </SheetContent>
    </Sheet>
  );
}

function toDefaultAffiliations(member: TenantMember): MemberEditFormValues['affiliations'] {
  const affiliations = [...(member.affiliations ?? [])].sort(
    (a, b) => Number(b.is_primary) - Number(a.is_primary),
  );
  if (affiliations.length === 0) {
    return [{ orgUnitId: '', isPrimary: true, positionTitle: '' }];
  }
  return affiliations.map((aff) => ({
    orgUnitId: String(aff.org_unit_id),
    isPrimary: aff.is_primary,
    positionTitle: aff.position_title ?? '',
  }));
}

function MemberEditBody({
  member,
  isSelf,
  canManageRole,
  onClose,
}: {
  member: TenantMember;
  isSelf: boolean;
  canManageRole: boolean;
  onClose: () => void;
}) {
  const refresh = useRefreshUserAdmin();
  const { run, pending } = useAction(() => refresh(false));
  const { orgs, tree } = useOrgTree();
  const roles = useTenantRoles();
  const bindings = useTenantRoleBindings();

  const defaults: MemberEditFormValues = {
    employeeNo: member.employee_no ?? '',
    enabled: member.member_status === 'active',
    affiliations: toDefaultAffiliations(member),
  };
  const {
    control,
    register,
    setValue,
    handleSubmit,
    formState: { errors, isDirty },
  } = useForm<MemberEditFormValues>({
    resolver: zodResolver(memberEditSchema),
    defaultValues: defaults,
  });
  const { fields, append, remove } = useFieldArray({ control, name: 'affiliations' });
  const affiliations = useWatch({ control, name: 'affiliations' });
  const primaryIndex = affiliations.findIndex((item) => item.isPrimary);
  const affiliationsError = errors.affiliations?.root?.message ?? errors.affiliations?.message;

  const selectPrimary = (index: number) => {
    affiliations.forEach((_, i) =>
      setValue(`affiliations.${i}.isPrimary`, i === index, {
        shouldDirty: true,
        shouldValidate: true,
      }),
    );
  };

  const save = handleSubmit(async (values) => {
    const ok = await run(async () => {
      const employeeNo = values.employeeNo.trim();
      const employeeNoChanged = employeeNo !== (member.employee_no ?? '');
      const statusChanged = values.enabled !== (member.member_status === 'active');
      if (employeeNoChanged || statusChanged) {
        await tenantApi.updateMember(member, {
          ...(employeeNoChanged && { employee_no: employeeNo || null }),
          ...(statusChanged && { member_status: values.enabled ? 'active' : 'suspended' }),
        });
      }
      const next = values.affiliations.map((item) => ({
        org_unit_id: Number(item.orgUnitId),
        is_primary: item.isPrimary,
        position_title: item.positionTitle.trim() || null,
      }));
      const before = JSON.stringify(
        toDefaultAffiliations(member).map((item) => ({
          org_unit_id: Number(item.orgUnitId),
          is_primary: item.isPrimary,
          position_title: item.positionTitle.trim() || null,
        })),
      );
      if (JSON.stringify(next) !== before) {
        await tenantApi.setMemberOrgs(member.user_id, next);
      }
    }, '成员信息已保存');
    if (ok) onClose();
  });

  return (
    <>
      <SheetHeader className="border-b border-border px-6 py-4 pr-12">
        <SheetTitle>{memberDisplayLabel(member)}</SheetTitle>
        <SheetDescription className="sr-only">编辑成员工号、归属组织与角色授权</SheetDescription>
      </SheetHeader>

      <div className="flex-1 overflow-y-auto px-6 py-6">
        <div className="flex flex-col gap-6">
          <InfoPanel
            items={[
              {
                label: '用户名',
                value: <span className="font-mono text-xs">{member.username ?? '—'}</span>,
              },
              { label: '邮箱', value: member.mail || '—' },
            ]}
          />

          <form id={EDIT_FORM_ID} noValidate className="flex flex-col gap-4" onSubmit={save}>
            <FormField id="member-edit-employee-no" label="工号" error={errors.employeeNo?.message}>
              <Input
                id="member-edit-employee-no"
                maxLength={64}
                disabled={pending}
                placeholder="选填，单位内唯一"
                className="font-mono"
                aria-invalid={Boolean(errors.employeeNo)}
                {...IDENTIFIER_INPUT_PROPS}
                {...register('employeeNo')}
              />
            </FormField>

            <div className="flex items-center justify-between gap-4 rounded-lg border border-border bg-card px-4 py-3">
              <label htmlFor="member-edit-enabled" className="cursor-pointer text-sm font-medium">
                在本单位启用
              </label>
              <Controller
                control={control}
                name="enabled"
                render={({ field }) => (
                  <Switch
                    id="member-edit-enabled"
                    checked={field.value}
                    disabled={pending || isSelf}
                    onCheckedChange={field.onChange}
                  />
                )}
              />
            </div>

            <fieldset className="flex flex-col gap-3">
              <legend className="mb-1 text-sm font-medium text-foreground">归属组织与岗位</legend>
              <RadioGroup
                value={String(primaryIndex)}
                aria-label="主归属组织"
                onValueChange={(value) => selectPrimary(Number(value))}
              >
                {fields.map((field, index) => (
                  <div
                    key={field.id}
                    className="flex flex-col gap-3 rounded-lg border border-border bg-card p-3"
                  >
                    <div className="flex items-center justify-between gap-2">
                      <label className="flex cursor-pointer items-center gap-2 text-xs text-muted-foreground">
                        <RadioGroupItem
                          value={String(index)}
                          disabled={pending}
                          aria-label={`设为主归属组织（第 ${index + 1} 项）`}
                        />
                        {index === primaryIndex ? '主归属组织' : '兼职组织'}
                      </label>
                      {fields.length > 1 && (
                        <Button
                          type="button"
                          variant="ghost"
                          size="icon-xs"
                          disabled={pending}
                          aria-label={`移除第 ${index + 1} 项归属组织`}
                          onClick={() => {
                            const wasPrimary = index === primaryIndex;
                            remove(index);
                            if (wasPrimary) {
                              setValue('affiliations.0.isPrimary', true, { shouldDirty: true });
                            }
                          }}
                        >
                          <X />
                        </Button>
                      )}
                    </div>
                    <Controller
                      control={control}
                      name={`affiliations.${index}.orgUnitId`}
                      render={({ field: orgField }) => (
                        <OrgSelect
                          id={`member-edit-org-${index}`}
                          tree={tree}
                          value={orgField.value}
                          disabled={pending}
                          invalid={Boolean(errors.affiliations?.[index]?.orgUnitId)}
                          onChange={orgField.onChange}
                        />
                      )}
                    />
                    <Input
                      aria-label={`第 ${index + 1} 项岗位`}
                      maxLength={64}
                      disabled={pending}
                      placeholder="岗位，选填"
                      {...register(`affiliations.${index}.positionTitle`)}
                    />
                  </div>
                ))}
              </RadioGroup>
              {affiliationsError && (
                <p role="alert" className="text-xs text-destructive">
                  {affiliationsError}
                </p>
              )}
              <Button
                type="button"
                variant="outline"
                size="sm"
                className="self-start"
                disabled={pending}
                onClick={() => append({ orgUnitId: '', isPrimary: false, positionTitle: '' })}
              >
                <Plus />
                添加兼职组织
              </Button>
            </fieldset>
          </form>

          <MemberRoleSection
            member={member}
            roles={roles.data ?? []}
            bindings={bindings.data ?? []}
            orgs={orgs}
            tree={tree}
            canManageRole={canManageRole}
          />
        </div>
      </div>

      <SheetFooter className="flex-row justify-end gap-3 border-t border-border px-6 py-4">
        <Button type="button" variant="outline" disabled={pending} onClick={onClose}>
          取消
        </Button>
        <Button type="submit" form={EDIT_FORM_ID} disabled={!isDirty} loading={pending}>
          保存
        </Button>
      </SheetFooter>
    </>
  );
}
