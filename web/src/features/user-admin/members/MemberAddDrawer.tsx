import { zodResolver } from '@hookform/resolvers/zod';
import { useState, type ReactNode } from 'react';
import { useForm, useWatch } from 'react-hook-form';
import { tenantApi, type TenantMember, type TenantRole } from '@/api/tenants';
import { userApi, type ManagedUser } from '@/api/users';
import { FormField, IDENTIFIER_INPUT_PROPS } from '@/components/FieldLabel';
import { InfoPanel } from '@/components/InfoPanel';
import { SegmentedControl } from '@/components/SegmentedControl';
import { Button } from '@/components/ui/button';
import { Input } from '@/components/ui/input';
import {
  Sheet,
  SheetContent,
  SheetDescription,
  SheetFooter,
  SheetHeader,
  SheetTitle,
} from '@/components/ui/sheet';
import { Skeleton } from '@/components/ui/skeleton';
import { isPlatformAdminUser } from '@/features/auth/permissions';
import { useCurrentUser } from '@/features/auth/useCurrentUser';
import { useAction } from '@/hooks/useAction';
import { AccountPicker } from '../accounts/AccountPicker';
import { PasswordFields } from '../accounts/PasswordFields';
import { DEFAULT_TENANT_ID, primaryAffiliation, type OrgTree } from '../constants';
import { useActiveTenantId, useOrgTree, useRefreshUserAdmin, useTenantRoles } from '../queries';
import {
  memberAddExistingSchema,
  memberCreateNewSchema,
  userDisplayLabel,
  type MemberAddExistingFormValues,
  type MemberCreateNewFormValues,
} from '../validation';
import { PlacementFields } from './PlacementFields';

type AddMode = 'new' | 'existing';

const MODE_OPTIONS: { value: AddMode; label: string }[] = [
  { value: 'new', label: '新建账号并加入' },
  { value: 'existing', label: '添加已有账号' },
];

interface Props {
  open: boolean;
  sessionKey: number;
  /** 从全局账号入口预选的账号。 */
  presetUser?: ManagedUser;
  /** 默认的主归属组织（如左侧树当前选中的组织）。 */
  defaultOrgId?: number | null;
  onOpenChange: (open: boolean) => void;
}

export function MemberAddDrawer({
  open,
  sessionKey,
  presetUser,
  defaultOrgId,
  onOpenChange,
}: Props) {
  return (
    <Sheet open={open} onOpenChange={onOpenChange}>
      <SheetContent side="right" className="w-full gap-0 p-0 sm:max-w-[520px]">
        <MemberAddBody
          key={`${sessionKey}-${presetUser?.id ?? 'free'}`}
          presetUser={presetUser}
          defaultOrgId={defaultOrgId}
          onClose={() => onOpenChange(false)}
        />
      </SheetContent>
    </Sheet>
  );
}

interface FormContext {
  tree: OrgTree;
  roles: TenantRole[];
  tenantId: number;
  defaultOrgId: string;
  onClose: () => void;
}

function MemberAddBody({
  presetUser,
  defaultOrgId,
  onClose,
}: {
  presetUser?: ManagedUser;
  defaultOrgId?: number | null;
  onClose: () => void;
}) {
  const { data: currentUser } = useCurrentUser();
  const isPlatformAdmin = isPlatformAdminUser(currentUser);
  const tenantId = useActiveTenantId();
  const { orgs, tree, isPending: orgsPending } = useOrgTree();
  const roles = useTenantRoles();
  const [mode, setMode] = useState<AddMode>(presetUser ? 'existing' : 'new');

  const ready = tenantId !== undefined && !orgsPending && !roles.isPending && orgs.length > 0;
  const context: FormContext | null = ready
    ? {
        tree,
        roles: roles.data ?? [],
        tenantId,
        defaultOrgId: String(defaultOrgId ?? tree.roots[0]?.org.id ?? ''),
        onClose,
      }
    : null;
  const canCreateAccount = isPlatformAdmin && !presetUser;
  const switcher = canCreateAccount ? (
    <SegmentedControl<AddMode>
      aria-label="添加方式"
      block
      value={mode}
      options={MODE_OPTIONS}
      onChange={setMode}
    />
  ) : null;

  return (
    <>
      <SheetHeader className="border-b border-border px-6 py-4 pr-12">
        <SheetTitle>添加成员</SheetTitle>
        <SheetDescription className="sr-only">将账号加入当前单位并配置组织与角色</SheetDescription>
      </SheetHeader>

      {context === null ? (
        <div className="flex flex-1 flex-col gap-4 px-6 py-6">
          {Array.from({ length: 4 }, (_, i) => (
            <Skeleton key={i} className="h-9 w-full" />
          ))}
        </div>
      ) : mode === 'new' && canCreateAccount ? (
        <NewAccountForm context={context} switcher={switcher} />
      ) : (
        <ExistingAccountForm
          context={context}
          switcher={switcher}
          presetUser={presetUser}
          isPlatformAdmin={isPlatformAdmin}
        />
      )}
    </>
  );
}

function memberRoleDefaults(roles: TenantRole[], codes: string[]): number[] {
  return roles.filter((role) => codes.includes(role.code)).map((role) => role.id);
}

function FormBody({
  formId,
  switcher,
  children,
  pending,
  confirmText,
  onClose,
}: {
  formId: string;
  switcher: ReactNode;
  children: ReactNode;
  pending: boolean;
  confirmText: string;
  onClose: () => void;
}) {
  return (
    <>
      <div className="flex-1 overflow-y-auto px-6 py-6">
        <div className="flex flex-col gap-4">
          {switcher}
          {children}
        </div>
      </div>
      <SheetFooter className="flex-row justify-end gap-3 border-t border-border px-6 py-4">
        <Button type="button" variant="outline" disabled={pending} onClick={onClose}>
          取消
        </Button>
        <Button type="submit" form={formId} loading={pending}>
          {confirmText}
        </Button>
      </SheetFooter>
    </>
  );
}

/** 默认单位下新建账号已被后端自动入驻根组织并绑定默认角色，这里把落位信息校正为所填内容。 */
async function alignDefaultTenantMember(
  created: ManagedUser,
  values: MemberCreateNewFormValues,
): Promise<void> {
  const page = await tenantApi.listMembers({ q: created.username ?? undefined, page_size: 20 });
  let member: TenantMember | undefined = page.items.find((item) => item.user_id === created.id);
  if (!member) throw new Error('未能在当前单位找到新建的成员');

  const employeeNo = values.employeeNo.trim();
  if (employeeNo && employeeNo !== member.employee_no) {
    member = await tenantApi.updateMember(member, { employee_no: employeeNo });
  }

  const primaryOrgId = Number(values.primaryOrgId);
  const positionTitle = values.positionTitle.trim() || null;
  const primary = primaryAffiliation(member);
  if (
    primary?.org_unit_id !== primaryOrgId ||
    (primary?.position_title ?? null) !== positionTitle
  ) {
    await tenantApi.setMemberOrgs(created.id, [
      { org_unit_id: primaryOrgId, is_primary: true, position_title: positionTitle },
    ]);
  }

  const bindings = await tenantApi.listRoleBindings({
    subject_type: 'user',
    subject_id: created.id,
  });
  const direct = bindings.filter((binding) => binding.scope_org_unit_id === 0);
  const wanted = new Set(values.roleIds);
  const owned = new Set(direct.map((binding) => binding.role_id));
  for (const binding of direct) {
    if (!wanted.has(binding.role_id)) await tenantApi.deleteRoleBinding(binding.id);
  }
  for (const roleId of wanted) {
    if (owned.has(roleId)) continue;
    await tenantApi.createRoleBinding({
      role_id: roleId,
      subject_type: 'user',
      subject_id: created.id,
      scope_org_unit_id: 0,
    });
  }
}

function NewAccountForm({ context, switcher }: { context: FormContext; switcher: ReactNode }) {
  const { tree, roles, tenantId, defaultOrgId, onClose } = context;
  const refresh = useRefreshUserAdmin();
  const { run, pending } = useAction(() => refresh(false));

  const form = useForm<MemberCreateNewFormValues>({
    resolver: zodResolver(memberCreateNewSchema),
    defaultValues: {
      username: '',
      nickname: '',
      mail: '',
      password: '',
      confirmPassword: '',
      employeeNo: '',
      primaryOrgId: defaultOrgId,
      positionTitle: '',
      roleIds: memberRoleDefaults(roles, ['builder', 'member']),
    },
  });
  const {
    control,
    register,
    setValue,
    handleSubmit,
    formState: { errors },
  } = form;
  const [password, primaryOrgId, roleIds] = useWatch({
    control,
    name: ['password', 'primaryOrgId', 'roleIds'],
  });

  return (
    <form
      id="member-add-new-form"
      noValidate
      className="flex min-h-0 flex-1 flex-col"
      onSubmit={handleSubmit(async (values) => {
        const ok = await run(async () => {
          const created = await userApi.create({
            username: values.username.trim(),
            nickname: values.nickname.trim() || null,
            mail: values.mail.trim() || null,
            role: 'user',
            password: values.password,
          });
          try {
            if (tenantId === DEFAULT_TENANT_ID) {
              await alignDefaultTenantMember(created, values);
            } else {
              await tenantApi.addMember({
                user_id: created.id,
                employee_no: values.employeeNo.trim() || null,
                primary_org_unit_id: Number(values.primaryOrgId),
                position_title: values.positionTitle.trim() || null,
                role_ids: values.roleIds,
              });
            }
          } catch (error) {
            throw new Error(`账号已创建，但加入当前单位失败：${(error as Error).message}`, {
              cause: error,
            });
          }
        }, '成员已添加');
        if (ok) onClose();
      })}
    >
      <FormBody
        formId="member-add-new-form"
        switcher={switcher}
        pending={pending}
        confirmText="创建并加入"
        onClose={onClose}
      >
        <FormField id="member-new-username" label="用户名" error={errors.username?.message}>
          <Input
            id="member-new-username"
            maxLength={64}
            disabled={pending}
            placeholder="字母开头，3–64 位字母、数字或下划线"
            aria-invalid={Boolean(errors.username)}
            {...IDENTIFIER_INPUT_PROPS}
            {...register('username')}
          />
        </FormField>
        <FormField id="member-new-nickname" label="昵称" error={errors.nickname?.message}>
          <Input
            id="member-new-nickname"
            maxLength={128}
            disabled={pending}
            placeholder="选填，用于界面展示"
            aria-invalid={Boolean(errors.nickname)}
            {...register('nickname')}
          />
        </FormField>
        <FormField id="member-new-mail" label="邮箱" error={errors.mail?.message}>
          <Input
            id="member-new-mail"
            type="email"
            disabled={pending}
            placeholder="选填，可用于登录"
            aria-invalid={Boolean(errors.mail)}
            {...IDENTIFIER_INPUT_PROPS}
            {...register('mail')}
          />
        </FormField>
        <PasswordFields
          idPrefix="member-new"
          passwordLabel="初始密码"
          passwordField={register('password')}
          confirmField={register('confirmPassword')}
          value={password}
          errors={{ password: errors.password?.message, confirm: errors.confirmPassword?.message }}
          disabled={pending}
          onGenerate={(generated) => {
            setValue('password', generated, { shouldValidate: true, shouldDirty: true });
            setValue('confirmPassword', generated, { shouldValidate: true, shouldDirty: true });
          }}
        />
        <PlacementFields
          idPrefix="member-new"
          tree={tree}
          roles={roles}
          employeeNoField={register('employeeNo')}
          positionTitleField={register('positionTitle')}
          primaryOrgId={primaryOrgId}
          onPrimaryOrgChange={(next) => setValue('primaryOrgId', next, { shouldValidate: true })}
          roleIds={roleIds}
          onRoleIdsChange={(next) => setValue('roleIds', next, { shouldDirty: true })}
          errors={{
            employeeNo: errors.employeeNo?.message,
            primaryOrgId: errors.primaryOrgId?.message,
            positionTitle: errors.positionTitle?.message,
          }}
          disabled={pending}
        />
      </FormBody>
    </form>
  );
}

function ExistingAccountForm({
  context,
  switcher,
  presetUser,
  isPlatformAdmin,
}: {
  context: FormContext;
  switcher: ReactNode;
  presetUser?: ManagedUser;
  isPlatformAdmin: boolean;
}) {
  const { tree, roles, defaultOrgId, onClose } = context;
  const refresh = useRefreshUserAdmin();
  const { run, pending } = useAction(() => refresh(false));

  const form = useForm<MemberAddExistingFormValues>({
    resolver: zodResolver(memberAddExistingSchema),
    defaultValues: {
      userId: presetUser ? String(presetUser.id) : '',
      employeeNo: '',
      primaryOrgId: defaultOrgId,
      positionTitle: '',
      roleIds: memberRoleDefaults(roles, ['member']),
    },
  });
  const {
    control,
    register,
    setValue,
    handleSubmit,
    formState: { errors },
  } = form;
  const [userId, primaryOrgId, roleIds] = useWatch({
    control,
    name: ['userId', 'primaryOrgId', 'roleIds'],
  });

  const account = presetUser ? (
    <InfoPanel
      items={[
        { label: '账号', value: userDisplayLabel(presetUser) },
        {
          label: '用户名',
          value: <span className="font-mono text-xs">{presetUser.username ?? '—'}</span>,
        },
      ]}
    />
  ) : null;

  return (
    <form
      id="member-add-existing-form"
      noValidate
      className="flex min-h-0 flex-1 flex-col"
      onSubmit={handleSubmit(async (values) => {
        const ok = await run(
          () =>
            tenantApi.addMember({
              user_id: Number(values.userId),
              employee_no: values.employeeNo.trim() || null,
              primary_org_unit_id: Number(values.primaryOrgId),
              position_title: values.positionTitle.trim() || null,
              role_ids: values.roleIds,
            }),
          '成员已添加',
        );
        if (ok) onClose();
      })}
    >
      <FormBody
        formId="member-add-existing-form"
        switcher={switcher}
        pending={pending}
        confirmText="加入当前单位"
        onClose={onClose}
      >
        {account ??
          (isPlatformAdmin ? (
            <FormField id="member-existing-account" label="全局账号" error={errors.userId?.message}>
              <AccountPicker
                value={userId}
                invalid={Boolean(errors.userId)}
                disabled={pending}
                onChange={(next) => setValue('userId', next, { shouldValidate: true })}
              />
            </FormField>
          ) : (
            <FormField id="member-existing-user-id" label="账号 ID" error={errors.userId?.message}>
              <Input
                id="member-existing-user-id"
                inputMode="numeric"
                disabled={pending}
                placeholder="输入要加入的全局账号 ID"
                className="font-mono"
                aria-invalid={Boolean(errors.userId)}
                {...IDENTIFIER_INPUT_PROPS}
                {...register('userId')}
              />
            </FormField>
          ))}
        <PlacementFields
          idPrefix="member-existing"
          tree={tree}
          roles={roles}
          employeeNoField={register('employeeNo')}
          positionTitleField={register('positionTitle')}
          primaryOrgId={primaryOrgId}
          onPrimaryOrgChange={(next) => setValue('primaryOrgId', next, { shouldValidate: true })}
          roleIds={roleIds}
          onRoleIdsChange={(next) => setValue('roleIds', next, { shouldDirty: true })}
          errors={{
            employeeNo: errors.employeeNo?.message,
            primaryOrgId: errors.primaryOrgId?.message,
            positionTitle: errors.positionTitle?.message,
          }}
          disabled={pending}
        />
      </FormBody>
    </form>
  );
}
