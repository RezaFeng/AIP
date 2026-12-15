import { zodResolver } from '@hookform/resolvers/zod';
import { Controller, useForm } from 'react-hook-form';
import { tenantApi, type OrgSyncMode, type Tenant, type TenantKind } from '@/api/tenants';
import { Button } from '@/components/ui/button';
import { Input } from '@/components/ui/input';
import {
  Select,
  SelectContent,
  SelectItem,
  SelectTrigger,
  SelectValue,
} from '@/components/ui/select';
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
import {
  DEFAULT_TENANT_ID,
  ORG_SYNC_MODE_OPTIONS,
  TENANT_KIND_OPTIONS,
  tenantMaxConcurrency,
  tenantTrustedHosts,
  withPolicyValue,
} from './constants';
import { FormField, IDENTIFIER_INPUT_PROPS } from './FormField';
import { useRefreshUserAdmin } from './queries';
import {
  tenantCreateSchema,
  tenantEditSchema,
  type TenantCreateFormValues,
  type TenantEditFormValues,
} from './validation';

const FORM_ID = 'tenant-form';

interface Props {
  open: boolean;
  sessionKey: number;
  /** 不传则为新建单位。 */
  tenant?: Tenant;
  onOpenChange: (open: boolean) => void;
}

export function TenantFormDrawer({ open, sessionKey, tenant, onOpenChange }: Props) {
  return (
    <Sheet open={open} onOpenChange={onOpenChange}>
      <SheetContent side="right" className="w-full gap-0 p-0 sm:max-w-[480px]">
        {tenant ? (
          <EditTenantBody
            key={`${sessionKey}-${tenant.id}-${tenant.version}`}
            tenant={tenant}
            onClose={() => onOpenChange(false)}
          />
        ) : (
          <CreateTenantBody key={`${sessionKey}-create`} onClose={() => onOpenChange(false)} />
        )}
      </SheetContent>
    </Sheet>
  );
}

function SyncModeSelect({
  id,
  value,
  disabled,
  onChange,
}: {
  id: string;
  value: OrgSyncMode;
  disabled: boolean;
  onChange: (mode: OrgSyncMode) => void;
}) {
  return (
    <Select
      disabled={disabled}
      value={value}
      items={ORG_SYNC_MODE_OPTIONS}
      onValueChange={(next) => next && onChange(next as OrgSyncMode)}
    >
      <SelectTrigger id={id} className="w-full">
        <SelectValue />
      </SelectTrigger>
      <SelectContent>
        {ORG_SYNC_MODE_OPTIONS.map((option) => (
          <SelectItem key={option.value} value={option.value}>
            {option.label}
          </SelectItem>
        ))}
      </SelectContent>
    </Select>
  );
}

function DrawerFooter({
  pending,
  confirmText,
  disabled,
  onClose,
}: {
  pending: boolean;
  confirmText: string;
  disabled?: boolean;
  onClose: () => void;
}) {
  return (
    <SheetFooter className="flex-row justify-end gap-3 border-t border-border px-6 py-4">
      <Button type="button" variant="outline" disabled={pending} onClick={onClose}>
        取消
      </Button>
      <Button type="submit" form={FORM_ID} disabled={disabled} loading={pending}>
        {confirmText}
      </Button>
    </SheetFooter>
  );
}

function CreateTenantBody({ onClose }: { onClose: () => void }) {
  const refresh = useRefreshUserAdmin();
  const { run, pending } = useAction(() => refresh());
  const {
    control,
    register,
    handleSubmit,
    formState: { errors },
  } = useForm<TenantCreateFormValues>({
    resolver: zodResolver(tenantCreateSchema),
    defaultValues: {
      slug: '',
      name: '',
      kind: 'enterprise',
      orgSyncMode: 'local',
      rootOrgCode: 'root',
      rootOrgName: '总部',
    },
  });

  return (
    <>
      <SheetHeader className="border-b border-border px-6 py-4 pr-12">
        <SheetTitle>新建单位</SheetTitle>
        <SheetDescription className="sr-only">创建新的单位并初始化根组织</SheetDescription>
      </SheetHeader>

      <div className="flex-1 overflow-y-auto px-6 py-6">
        <form
          id={FORM_ID}
          noValidate
          className="flex flex-col gap-4"
          onSubmit={handleSubmit(async (values) => {
            const ok = await run(
              () =>
                tenantApi.createTenant({
                  slug: values.slug.trim(),
                  name: values.name.trim(),
                  kind: values.kind,
                  org_sync_mode: values.orgSyncMode,
                  idp_config: {},
                  quota_policy: {},
                  governance_policy: {},
                  root_org_code: values.rootOrgCode.trim(),
                  root_org_name: values.rootOrgName.trim(),
                }),
              '单位已创建',
            );
            if (ok) onClose();
          })}
        >
          <FormField id="tenant-name" label="单位名称" error={errors.name?.message}>
            <Input
              id="tenant-name"
              maxLength={128}
              disabled={pending}
              placeholder="如：广东电网"
              aria-invalid={Boolean(errors.name)}
              {...register('name')}
            />
          </FormField>
          <FormField id="tenant-slug" label="单位标识" error={errors.slug?.message}>
            <Input
              id="tenant-slug"
              maxLength={64}
              disabled={pending}
              placeholder="小写字母或数字开头，如 gd-grid"
              className="font-mono"
              aria-invalid={Boolean(errors.slug)}
              {...IDENTIFIER_INPUT_PROPS}
              {...register('slug')}
            />
          </FormField>
          <FormField id="tenant-kind" label="单位类型">
            <Controller
              control={control}
              name="kind"
              render={({ field }) => (
                <Select
                  disabled={pending}
                  value={field.value}
                  items={TENANT_KIND_OPTIONS}
                  onValueChange={(next) => next && field.onChange(next as TenantKind)}
                >
                  <SelectTrigger id="tenant-kind" className="w-full">
                    <SelectValue />
                  </SelectTrigger>
                  <SelectContent>
                    {TENANT_KIND_OPTIONS.map((option) => (
                      <SelectItem key={option.value} value={option.value}>
                        {option.label}
                      </SelectItem>
                    ))}
                  </SelectContent>
                </Select>
              )}
            />
          </FormField>
          <FormField id="tenant-sync" label="组织架构维护方式">
            <Controller
              control={control}
              name="orgSyncMode"
              render={({ field }) => (
                <SyncModeSelect
                  id="tenant-sync"
                  value={field.value}
                  disabled={pending}
                  onChange={field.onChange}
                />
              )}
            />
          </FormField>
          <FormField id="tenant-root-name" label="根组织名称" error={errors.rootOrgName?.message}>
            <Input
              id="tenant-root-name"
              maxLength={128}
              disabled={pending}
              aria-invalid={Boolean(errors.rootOrgName)}
              {...register('rootOrgName')}
            />
          </FormField>
          <FormField id="tenant-root-code" label="根组织编码" error={errors.rootOrgCode?.message}>
            <Input
              id="tenant-root-code"
              maxLength={64}
              disabled={pending}
              className="font-mono"
              aria-invalid={Boolean(errors.rootOrgCode)}
              {...IDENTIFIER_INPUT_PROPS}
              {...register('rootOrgCode')}
            />
          </FormField>
        </form>
      </div>

      <DrawerFooter pending={pending} confirmText="创建" onClose={onClose} />
    </>
  );
}

function EditTenantBody({ tenant, onClose }: { tenant: Tenant; onClose: () => void }) {
  const refresh = useRefreshUserAdmin();
  const { run, pending } = useAction(() => refresh());
  const isDefault = tenant.id === DEFAULT_TENANT_ID;
  const {
    control,
    register,
    handleSubmit,
    formState: { errors, isDirty },
  } = useForm<TenantEditFormValues>({
    resolver: zodResolver(tenantEditSchema),
    defaultValues: {
      name: tenant.name,
      orgSyncMode: tenant.org_sync_mode,
      maxModelConcurrency: String(tenantMaxConcurrency(tenant) ?? ''),
      trusted4aHosts: tenantTrustedHosts(tenant).join('\n'),
      enabled: tenant.status === 1,
    },
  });

  return (
    <>
      <SheetHeader className="border-b border-border px-6 py-4 pr-12">
        <SheetTitle>编辑单位：{tenant.name}</SheetTitle>
        <SheetDescription className="sr-only">
          修改单位名称、组织维护方式与配额策略
        </SheetDescription>
      </SheetHeader>

      <div className="flex-1 overflow-y-auto px-6 py-6">
        <form
          id={FORM_ID}
          noValidate
          className="flex flex-col gap-4"
          onSubmit={handleSubmit(async (values) => {
            const concurrency = values.maxModelConcurrency.trim();
            const hosts = values.trusted4aHosts
              .split(/[\s,]+/)
              .map((host) => host.trim().toLowerCase())
              .filter(Boolean);
            const ok = await run(
              () =>
                tenantApi.updateTenant(tenant, {
                  name: values.name.trim(),
                  org_sync_mode: values.orgSyncMode,
                  quota_policy: withPolicyValue(
                    tenant.quota_policy,
                    'max_model_concurrency',
                    concurrency ? Number(concurrency) : undefined,
                  ),
                  governance_policy: withPolicyValue(
                    tenant.governance_policy,
                    'trusted_4a_passthrough_hosts',
                    hosts.length > 0 ? [...new Set(hosts)] : undefined,
                  ),
                  status: values.enabled ? 1 : 0,
                }),
              '单位信息已保存',
            );
            if (ok) onClose();
          })}
        >
          <FormField id="tenant-edit-slug" label="单位标识">
            <Input id="tenant-edit-slug" value={tenant.slug} disabled className="font-mono" />
          </FormField>
          <FormField id="tenant-edit-name" label="单位名称" error={errors.name?.message}>
            <Input
              id="tenant-edit-name"
              maxLength={128}
              disabled={pending}
              aria-invalid={Boolean(errors.name)}
              {...register('name')}
            />
          </FormField>
          <FormField id="tenant-edit-sync" label="组织架构维护方式">
            <Controller
              control={control}
              name="orgSyncMode"
              render={({ field }) => (
                <SyncModeSelect
                  id="tenant-edit-sync"
                  value={field.value}
                  disabled={pending}
                  onChange={field.onChange}
                />
              )}
            />
          </FormField>
          <FormField
            id="tenant-edit-concurrency"
            label="模型最大并发数"
            error={errors.maxModelConcurrency?.message}
          >
            <Input
              id="tenant-edit-concurrency"
              inputMode="numeric"
              disabled={pending}
              placeholder="留空表示不限制"
              className="font-mono"
              aria-invalid={Boolean(errors.maxModelConcurrency)}
              {...register('maxModelConcurrency')}
            />
          </FormField>
          <FormField id="tenant-edit-hosts" label="4A 令牌透传可信主机">
            <Textarea
              id="tenant-edit-hosts"
              disabled={pending}
              placeholder="每行一个主机名，留空表示全部拒绝"
              className="font-mono"
              {...IDENTIFIER_INPUT_PROPS}
              {...register('trusted4aHosts')}
            />
          </FormField>
          <div className="flex items-center justify-between gap-4 rounded-lg border border-border bg-card px-4 py-3">
            <label htmlFor="tenant-edit-enabled" className="cursor-pointer text-sm font-medium">
              单位启用
            </label>
            <Controller
              control={control}
              name="enabled"
              render={({ field }) => (
                <Switch
                  id="tenant-edit-enabled"
                  checked={field.value}
                  disabled={pending || isDefault}
                  onCheckedChange={field.onChange}
                />
              )}
            />
          </div>
        </form>
      </div>

      <DrawerFooter pending={pending} confirmText="保存" disabled={!isDirty} onClose={onClose} />
    </>
  );
}
