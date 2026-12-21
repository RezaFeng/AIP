import { zodResolver } from '@hookform/resolvers/zod';
import { useMemo } from 'react';
import { Controller, useForm } from 'react-hook-form';
import { tenantApi, type PermissionCode, type TenantRole } from '@/api/tenants';
import { FormField, IDENTIFIER_INPUT_PROPS } from '@/components/FieldLabel';
import { Button } from '@/components/ui/button';
import { Checkbox } from '@/components/ui/checkbox';
import { Input } from '@/components/ui/input';
import {
  Sheet,
  SheetContent,
  SheetDescription,
  SheetFooter,
  SheetHeader,
  SheetTitle,
} from '@/components/ui/sheet';
import { Switch } from '@/components/ui/switch';
import { Textarea } from '@/components/ui/textarea';
import { useAction } from '@/hooks/useAction';
import { PERMISSION_GROUPS, PERMISSION_LABELS } from '../constants';
import { useRefreshUserAdmin } from '../queries';
import { roleCreateSchema, type RoleCreateFormValues } from '../validation';

const FORM_ID = 'role-form';

const ALL_PERMISSION_CODES = PERMISSION_GROUPS.flatMap((group) => group.permissions);

interface Props {
  open: boolean;
  sessionKey: number;
  /** 不传则为新建角色。 */
  role?: TenantRole;
  onOpenChange: (open: boolean) => void;
}

export function RoleFormDrawer({ open, sessionKey, role, onOpenChange }: Props) {
  return (
    <Sheet open={open} onOpenChange={onOpenChange}>
      <SheetContent side="right" className="w-full gap-0 p-0 sm:max-w-[520px]">
        <RoleFormBody
          key={`${sessionKey}-${role?.id ?? 'create'}-${role?.version ?? 0}`}
          role={role}
          onClose={() => onOpenChange(false)}
        />
      </SheetContent>
    </Sheet>
  );
}

function toPermissionCodes(selected: string[]): PermissionCode[] {
  return ALL_PERMISSION_CODES.filter((code) => selected.includes(code));
}

function RoleFormBody({ role, onClose }: { role?: TenantRole; onClose: () => void }) {
  const editing = role !== undefined;
  const refresh = useRefreshUserAdmin();
  const { run, pending } = useAction(() => refresh());

  const form = useForm<RoleCreateFormValues>({
    resolver: zodResolver(roleCreateSchema),
    defaultValues: {
      code: role?.code ?? '',
      name: role?.name ?? '',
      description: role?.description ?? '',
      permissions: role?.permissions ?? [],
    },
  });
  const {
    control,
    register,
    handleSubmit,
    formState: { errors, isDirty },
  } = form;

  const submit = handleSubmit(async (values) => {
    const permissions = toPermissionCodes(values.permissions);
    const description = values.description.trim() || null;
    const ok = await run(
      () =>
        role
          ? tenantApi.updateRole(role, { name: values.name.trim(), description, permissions })
          : tenantApi.createRole({
              code: values.code.trim(),
              name: values.name.trim(),
              description,
              permissions,
            }),
      role ? '角色已保存' : '角色已创建',
    );
    if (ok) onClose();
  });

  return (
    <>
      <SheetHeader className="border-b border-border px-6 py-4 pr-12">
        <SheetTitle>{role ? `编辑角色：${role.name}` : '新建角色'}</SheetTitle>
        <SheetDescription className="sr-only">配置角色名称与权限范围</SheetDescription>
      </SheetHeader>

      <div className="flex-1 overflow-y-auto px-6 py-6">
        <form id={FORM_ID} noValidate className="flex flex-col gap-4" onSubmit={submit}>
          <FormField id="role-code" label="角色编码" error={errors.code?.message}>
            <Input
              id="role-code"
              maxLength={64}
              disabled={pending || editing}
              placeholder="小写字母开头，如 dept_manager"
              className="font-mono"
              aria-invalid={Boolean(errors.code)}
              {...IDENTIFIER_INPUT_PROPS}
              {...register('code')}
            />
          </FormField>
          <FormField id="role-name" label="角色名称" error={errors.name?.message}>
            <Input
              id="role-name"
              maxLength={64}
              disabled={pending}
              placeholder="如：部门管理员"
              aria-invalid={Boolean(errors.name)}
              {...register('name')}
            />
          </FormField>
          <FormField id="role-description" label="角色描述" error={errors.description?.message}>
            <Textarea
              id="role-description"
              maxLength={255}
              disabled={pending}
              placeholder="选填"
              aria-invalid={Boolean(errors.description)}
              {...register('description')}
            />
          </FormField>

          <Controller
            control={control}
            name="permissions"
            render={({ field }) => (
              <PermissionPicker value={field.value} disabled={pending} onChange={field.onChange} />
            )}
          />
        </form>
      </div>

      <SheetFooter className="flex-row justify-end gap-3 border-t border-border px-6 py-4">
        <Button type="button" variant="outline" disabled={pending} onClick={onClose}>
          取消
        </Button>
        <Button type="submit" form={FORM_ID} disabled={editing && !isDirty} loading={pending}>
          {editing ? '保存' : '创建'}
        </Button>
      </SheetFooter>
    </>
  );
}

function PermissionPicker({
  value,
  disabled,
  onChange,
}: {
  value: string[];
  disabled: boolean;
  onChange: (next: string[]) => void;
}) {
  const selected = useMemo(() => new Set(value), [value]);
  const totalSelected = useMemo(
    () => ALL_PERMISSION_CODES.filter((code) => selected.has(code)).length,
    [selected],
  );

  const toggle = (codes: PermissionCode[], checked: boolean) => {
    const next = new Set(selected);
    for (const code of codes) {
      if (checked) next.add(code);
      else next.delete(code);
    }
    onChange([...next]);
  };

  return (
    <div className="flex flex-col gap-3">
      <div className="flex items-center justify-between gap-2">
        <span className="text-sm font-medium text-foreground">
          功能权限 ({totalSelected}/{ALL_PERMISSION_CODES.length})
        </span>
      </div>
      {PERMISSION_GROUPS.map((group) => {
        const count = group.permissions.filter((code) => selected.has(code)).length;
        const allSelected = count === group.permissions.length;
        const groupId = `role-perm-group-${group.key}`;
        return (
          <fieldset
            key={group.key}
            className="flex flex-col gap-3 rounded-lg border border-border bg-card p-3"
          >
            <legend className="sr-only">{group.label}</legend>
            <div className="flex items-center justify-between gap-2 border-b border-border pb-2">
              <label
                htmlFor={groupId}
                className="cursor-pointer text-sm font-medium text-foreground"
              >
                {group.label}
                <span className="ml-1.5 text-xs font-normal text-muted-foreground">
                  ({count}/{group.permissions.length})
                </span>
              </label>
              <Switch
                id={groupId}
                size="sm"
                disabled={disabled}
                checked={allSelected}
                aria-label={`全选${group.label}`}
                onCheckedChange={(checked) => toggle(group.permissions, checked)}
              />
            </div>
            <div className="grid grid-cols-1 gap-2 sm:grid-cols-2">
              {group.permissions.map((code) => {
                const id = `role-perm-${code}`;
                return (
                  <div key={code} className="flex items-center gap-2">
                    <Checkbox
                      id={id}
                      disabled={disabled}
                      checked={selected.has(code)}
                      onCheckedChange={(checked) => toggle([code], Boolean(checked))}
                    />
                    <label htmlFor={id} className="cursor-pointer text-sm text-muted-foreground">
                      {PERMISSION_LABELS[code]}
                    </label>
                  </div>
                );
              })}
            </div>
          </fieldset>
        );
      })}
    </div>
  );
}
