import { zodResolver } from '@hookform/resolvers/zod';
import { ChevronDown, KeyRound, Plus, Power, UserMinus } from 'lucide-react';
import { Controller, useFieldArray, useForm, useWatch } from 'react-hook-form';
import { tenantApi, type TenantMember } from '@/api/tenants';
import { confirmDialog } from '@/components/ConfirmDialog';
import { MemberAvatar } from '@/components/EntityAvatar';
import { InfoPanel } from '@/components/InfoPanel';
import { Badge } from '@/components/ui/badge';
import { Button } from '@/components/ui/button';
import {
  DropdownMenu,
  DropdownMenuContent,
  DropdownMenuItem,
  DropdownMenuSeparator,
  DropdownMenuTrigger,
} from '@/components/ui/dropdown-menu';
import { Input } from '@/components/ui/input';
import { Separator } from '@/components/ui/separator';
import {
  Sheet,
  SheetContent,
  SheetDescription,
  SheetFooter,
  SheetHeader,
  SheetTitle,
} from '@/components/ui/sheet';
import { useAction } from '@/hooks/useAction';
import { formatTime } from '@/utils/format';
import { MEMBER_STATUS_LABELS, memberDisplayLabel } from '../constants';
import { FormField, IDENTIFIER_INPUT_PROPS } from '@/components/FieldLabel';
import { MemberRoleSection } from './MemberRoleSection';
import { OrgSelect } from '../orgs/OrgSelect';
import { useOrgTree, useRefreshUserAdmin, useTenantRoleBindings, useTenantRoles } from '../queries';
import { memberEditSchema, STATUS_BADGE_CLASSES, type MemberEditFormValues } from '../validation';

const EDIT_FORM_ID = 'member-edit-form';

interface Props {
  open: boolean;
  sessionKey: number;
  member?: TenantMember;
  currentUserId?: number;
  /** 是否拥有角色授权权限（role:manage）。 */
  canManageRole: boolean;
  isPlatformAdmin: boolean;
  onResetPassword: (member: TenantMember) => void;
  onOpenChange: (open: boolean) => void;
}

export function MemberEditDrawer({
  open,
  sessionKey,
  member,
  currentUserId,
  canManageRole,
  isPlatformAdmin,
  onResetPassword,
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
            isPlatformAdmin={isPlatformAdmin}
            onResetPassword={onResetPassword}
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
  isPlatformAdmin,
  onResetPassword,
  onClose,
}: {
  member: TenantMember;
  isSelf: boolean;
  canManageRole: boolean;
  isPlatformAdmin: boolean;
  onResetPassword: (member: TenantMember) => void;
  onClose: () => void;
}) {
  const refresh = useRefreshUserAdmin();
  const { run, pending } = useAction(() => refresh(false));
  const { orgs, tree } = useOrgTree();
  const roles = useTenantRoles();
  const bindings = useTenantRoleBindings();

  const defaults: MemberEditFormValues = {
    employeeNo: member.employee_no ?? '',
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
      if (employeeNoChanged) {
        await tenantApi.updateMember(member, {
          employee_no: employeeNo || null,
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

  const label = memberDisplayLabel(member);
  const suspended = member.member_status === 'suspended';

  const handleToggleStatus = () => {
    if (suspended) {
      void run(
        () => tenantApi.updateMember(member, { member_status: 'active' }),
        '成员已恢复',
      ).then((ok) => {
        if (ok) onClose();
      });
      return;
    }
    void confirmDialog({
      title: `停用 ${label}？`,
      description: '停用后，该成员在当前单位的登录状态将被撤销，无法继续使用本单位的资源。',
      confirmText: '停用',
      destructive: true,
      onConfirm: async () => {
        const ok = await run(
          () => tenantApi.updateMember(member, { member_status: 'suspended' }),
          '成员已停用',
        );
        if (ok) onClose();
      },
    });
  };

  const handleRemoveMember = () => {
    void confirmDialog({
      title: `将 ${label} 移出当前单位？`,
      description: (
        <div className="flex flex-col gap-3">
          <p>移出后，该成员在本单位的组织归属与角色授权将被清除，账号本身不受影响。</p>
          <InfoPanel
            items={[
              { label: '用户名', value: member.username ?? '—' },
              { label: '工号', value: member.employee_no || '—' },
            ]}
          />
        </div>
      ),
      confirmText: '移出',
      destructive: true,
      onConfirm: async () => {
        const ok = await run(() => tenantApi.removeMember(member), '成员已移出当前单位');
        if (ok) onClose();
      },
    });
  };

  return (
    <>
      <SheetHeader className="shrink-0 flex-row items-center justify-between gap-3 border-b border-border px-6 py-4 pr-12">
        <div className="flex min-w-0 items-center gap-3">
          <MemberAvatar name={label} kind="human" size="sm" />
          <div className="min-w-0">
            <div className="flex flex-wrap items-center gap-2">
              <SheetTitle className="truncate">{label}</SheetTitle>
              <Badge
                variant="outline"
                className={suspended ? STATUS_BADGE_CLASSES.disabled : STATUS_BADGE_CLASSES.active}
              >
                {MEMBER_STATUS_LABELS[member.member_status]}
              </Badge>
            </div>
            {(member.username || member.employee_no) && (
              <div className="mt-0.5 flex flex-wrap items-center gap-3 text-xs text-muted-foreground">
                {member.username && <span className="truncate font-mono">@{member.username}</span>}
                {member.employee_no && (
                  <span className="truncate font-mono">工号 {member.employee_no}</span>
                )}
              </div>
            )}
          </div>
          <SheetDescription className="sr-only">编辑成员工号、归属组织与角色授权</SheetDescription>
        </div>

        <DropdownMenu>
          <DropdownMenuTrigger
            render={<Button type="button" variant="outline" size="sm" disabled={pending} />}
          >
            账号操作
            <ChevronDown className="size-3.5" />
          </DropdownMenuTrigger>
          <DropdownMenuContent align="end">
            {isPlatformAdmin && (
              <DropdownMenuItem onClick={() => onResetPassword(member)}>
                <KeyRound className="size-4" />
                重置密码
              </DropdownMenuItem>
            )}
            <DropdownMenuItem disabled={isSelf && !suspended} onClick={handleToggleStatus}>
              <Power className="size-4" />
              {suspended ? '恢复成员' : '停用成员'}
            </DropdownMenuItem>
            <DropdownMenuSeparator />
            <DropdownMenuItem variant="destructive" disabled={isSelf} onClick={handleRemoveMember}>
              <UserMinus className="size-4" />
              移出当前单位
            </DropdownMenuItem>
          </DropdownMenuContent>
        </DropdownMenu>
      </SheetHeader>

      <div className="min-h-0 flex-1 overflow-y-auto px-6 py-6">
        <div className="flex flex-col gap-6">
          <section aria-label="基础信息" className="flex flex-col gap-3">
            <h3 className="text-sm font-medium text-foreground">基础信息</h3>
            <InfoPanel
              items={[
                {
                  label: '用户名',
                  value: <span className="font-mono text-xs">{member.username ?? '—'}</span>,
                },
                { label: '邮箱', value: member.mail || '—' },
                { label: '加入时间', value: formatTime(member.joined_at) },
              ]}
            />
          </section>

          <Separator />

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

            <fieldset className="flex flex-col gap-3">
              <legend className="mb-1 text-sm font-medium text-foreground">归属部门与岗位</legend>
              <div className="flex flex-col gap-3">
                {fields.map((field, index) => {
                  const isPrimary = index === primaryIndex;
                  return (
                    <div
                      key={field.id}
                      className="flex flex-col gap-3 rounded-lg border border-border bg-card p-3"
                    >
                      <div className="flex items-center justify-between gap-2">
                        <div className="flex items-center gap-2">
                          {isPrimary ? (
                            <Badge variant="secondary" className="font-normal">
                              主属
                            </Badge>
                          ) : (
                            <span className="text-xs text-muted-foreground">兼职部门</span>
                          )}
                        </div>
                        <div className="flex items-center gap-1">
                          {!isPrimary && (
                            <Button
                              type="button"
                              variant="ghost"
                              size="xs"
                              disabled={pending}
                              onClick={() => selectPrimary(index)}
                            >
                              设为主属
                            </Button>
                          )}
                          {fields.length > 1 && (
                            <Button
                              type="button"
                              variant="ghost"
                              size="xs"
                              disabled={pending}
                              className="text-muted-foreground hover:text-destructive"
                              onClick={() => {
                                const wasPrimary = isPrimary;
                                remove(index);
                                if (wasPrimary) {
                                  setValue('affiliations.0.isPrimary', true, { shouldDirty: true });
                                }
                              }}
                            >
                              移除
                            </Button>
                          )}
                        </div>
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
                  );
                })}
              </div>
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
                添加兼职部门
              </Button>
            </fieldset>
          </form>

          <Separator />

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

      <SheetFooter className="shrink-0 flex-row justify-end gap-3 border-t border-border px-6 py-4">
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
