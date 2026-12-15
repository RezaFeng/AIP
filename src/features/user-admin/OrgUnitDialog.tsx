import { zodResolver } from '@hookform/resolvers/zod';
import { useMemo } from 'react';
import { Controller, useForm } from 'react-hook-form';
import { tenantApi, type OrgUnit, type OrgUnitKind } from '@/api/tenants';
import { InfoPanel } from '@/components/InfoPanel';
import { Button } from '@/components/ui/button';
import {
  Dialog,
  DialogContent,
  DialogDescription,
  DialogFooter,
  DialogHeader,
  DialogTitle,
} from '@/components/ui/dialog';
import { Input } from '@/components/ui/input';
import {
  Select,
  SelectContent,
  SelectItem,
  SelectTrigger,
  SelectValue,
} from '@/components/ui/select';
import { useAction } from '@/hooks/useAction';
import {
  formatOrgPath,
  MAX_ORG_DEPTH,
  movableParentOptions,
  ORG_UNIT_KIND_OPTIONS,
  type OrgTree,
} from './constants';
import { FormField, IDENTIFIER_INPUT_PROPS } from './FormField';
import { OrgSelect } from './OrgSelect';
import { useRefreshUserAdmin } from './queries';
import {
  orgUnitCreateSchema,
  orgUnitEditSchema,
  orgUnitMoveSchema,
  type OrgUnitCreateFormValues,
  type OrgUnitEditFormValues,
  type OrgUnitMoveFormValues,
} from './validation';

export type OrgDialogState =
  | { mode: 'create'; parent: OrgUnit }
  | { mode: 'edit'; org: OrgUnit }
  | { mode: 'move'; org: OrgUnit };

interface Props {
  state: OrgDialogState | null;
  tree: OrgTree;
  orgs: OrgUnit[];
  onClose: () => void;
}

const TITLES = { create: '新建下级组织', edit: '编辑组织', move: '移动组织' } as const;
const DESCRIPTIONS = {
  create: '在所选上级组织下创建新的组织单元',
  edit: '修改组织名称与类型，组织编码创建后不可修改',
  move: '将组织及其全部下级移动到新的上级组织下',
} as const;

export function OrgUnitDialog({ state, tree, orgs, onClose }: Props) {
  return (
    <Dialog open={state !== null} onOpenChange={(open) => !open && onClose()}>
      <DialogContent className="sm:max-w-[440px]">
        {state && (
          <>
            <DialogHeader>
              <DialogTitle>{TITLES[state.mode]}</DialogTitle>
              <DialogDescription className="sr-only">{DESCRIPTIONS[state.mode]}</DialogDescription>
            </DialogHeader>
            {state.mode === 'create' && (
              <CreateOrgForm parent={state.parent} tree={tree} onClose={onClose} />
            )}
            {state.mode === 'edit' && <EditOrgForm org={state.org} onClose={onClose} />}
            {state.mode === 'move' && (
              <MoveOrgForm org={state.org} tree={tree} orgs={orgs} onClose={onClose} />
            )}
          </>
        )}
      </DialogContent>
    </Dialog>
  );
}

function KindSelect({
  id,
  value,
  disabled,
  onChange,
}: {
  id: string;
  value: OrgUnitKind;
  disabled: boolean;
  onChange: (kind: OrgUnitKind) => void;
}) {
  return (
    <Select
      disabled={disabled}
      value={value}
      items={ORG_UNIT_KIND_OPTIONS}
      onValueChange={(next) => next && onChange(next as OrgUnitKind)}
    >
      <SelectTrigger id={id} className="w-full">
        <SelectValue />
      </SelectTrigger>
      <SelectContent>
        {ORG_UNIT_KIND_OPTIONS.map((option) => (
          <SelectItem key={option.value} value={option.value}>
            {option.label}
          </SelectItem>
        ))}
      </SelectContent>
    </Select>
  );
}

function FormActions({
  pending,
  confirmText,
  onClose,
}: {
  pending: boolean;
  confirmText: string;
  onClose: () => void;
}) {
  return (
    <DialogFooter>
      <Button type="button" variant="outline" disabled={pending} onClick={onClose}>
        取消
      </Button>
      <Button type="submit" loading={pending}>
        {confirmText}
      </Button>
    </DialogFooter>
  );
}

function CreateOrgForm({
  parent,
  tree,
  onClose,
}: {
  parent: OrgUnit;
  tree: OrgTree;
  onClose: () => void;
}) {
  const refresh = useRefreshUserAdmin();
  const { run, pending } = useAction(() => refresh());
  const parentOptions = useMemo(
    () => [...tree.byId.values()].filter((org) => org.depth < MAX_ORG_DEPTH),
    [tree.byId],
  );

  const {
    control,
    register,
    handleSubmit,
    formState: { errors },
  } = useForm<OrgUnitCreateFormValues>({
    resolver: zodResolver(orgUnitCreateSchema),
    defaultValues: { parentId: String(parent.id), code: '', name: '', unitKind: 'department' },
  });

  return (
    <form
      className="flex flex-col gap-4"
      noValidate
      onSubmit={handleSubmit(async (values) => {
        const ok = await run(
          () =>
            tenantApi.createOrg({
              parent_id: Number(values.parentId),
              code: values.code.trim(),
              name: values.name.trim(),
              unit_kind: values.unitKind,
              sort_order: 0,
            }),
          '组织已创建',
        );
        if (ok) onClose();
      })}
    >
      <FormField id="org-create-parent" label="上级组织" error={errors.parentId?.message}>
        <Controller
          control={control}
          name="parentId"
          render={({ field }) => (
            <OrgSelect
              id="org-create-parent"
              tree={tree}
              options={parentOptions}
              value={field.value}
              disabled={pending}
              onChange={field.onChange}
            />
          )}
        />
      </FormField>
      <FormField id="org-create-name" label="组织名称" error={errors.name?.message}>
        <Input
          id="org-create-name"
          maxLength={128}
          disabled={pending}
          placeholder="如：研发平台部"
          aria-invalid={Boolean(errors.name)}
          {...register('name')}
        />
      </FormField>
      <FormField id="org-create-code" label="组织编码" error={errors.code?.message}>
        <Input
          id="org-create-code"
          maxLength={64}
          disabled={pending}
          placeholder="单位内唯一，如 rd-platform"
          className="font-mono"
          aria-invalid={Boolean(errors.code)}
          {...IDENTIFIER_INPUT_PROPS}
          {...register('code')}
        />
      </FormField>
      <FormField id="org-create-kind" label="组织类型">
        <Controller
          control={control}
          name="unitKind"
          render={({ field }) => (
            <KindSelect
              id="org-create-kind"
              value={field.value}
              disabled={pending}
              onChange={field.onChange}
            />
          )}
        />
      </FormField>
      <FormActions pending={pending} confirmText="创建" onClose={onClose} />
    </form>
  );
}

function EditOrgForm({ org, onClose }: { org: OrgUnit; onClose: () => void }) {
  const refresh = useRefreshUserAdmin();
  const { run, pending } = useAction(() => refresh());

  const {
    control,
    register,
    handleSubmit,
    formState: { errors, isDirty },
  } = useForm<OrgUnitEditFormValues>({
    resolver: zodResolver(orgUnitEditSchema),
    defaultValues: { name: org.name, unitKind: org.unit_kind },
  });

  return (
    <form
      className="flex flex-col gap-4"
      noValidate
      onSubmit={handleSubmit(async (values) => {
        const ok = await run(
          () => tenantApi.updateOrg(org, { name: values.name.trim(), unit_kind: values.unitKind }),
          '组织信息已保存',
        );
        if (ok) onClose();
      })}
    >
      <FormField id="org-edit-code" label="组织编码">
        <Input id="org-edit-code" value={org.code} disabled className="font-mono" />
      </FormField>
      <FormField id="org-edit-name" label="组织名称" error={errors.name?.message}>
        <Input
          id="org-edit-name"
          maxLength={128}
          disabled={pending}
          aria-invalid={Boolean(errors.name)}
          {...register('name')}
        />
      </FormField>
      <FormField id="org-edit-kind" label="组织类型">
        <Controller
          control={control}
          name="unitKind"
          render={({ field }) => (
            <KindSelect
              id="org-edit-kind"
              value={field.value}
              disabled={pending}
              onChange={field.onChange}
            />
          )}
        />
      </FormField>
      <DialogFooter>
        <Button type="button" variant="outline" disabled={pending} onClick={onClose}>
          取消
        </Button>
        <Button type="submit" disabled={!isDirty} loading={pending}>
          保存
        </Button>
      </DialogFooter>
    </form>
  );
}

function MoveOrgForm({
  org,
  tree,
  orgs,
  onClose,
}: {
  org: OrgUnit;
  tree: OrgTree;
  orgs: OrgUnit[];
  onClose: () => void;
}) {
  const refresh = useRefreshUserAdmin();
  const { run, pending } = useAction(() => refresh());
  const options = useMemo(() => movableParentOptions(org, orgs), [org, orgs]);

  const {
    control,
    handleSubmit,
    formState: { errors },
  } = useForm<OrgUnitMoveFormValues>({
    resolver: zodResolver(orgUnitMoveSchema),
    defaultValues: { newParentId: '' },
  });

  return (
    <form
      className="flex flex-col gap-4"
      noValidate
      onSubmit={handleSubmit(async (values) => {
        const ok = await run(
          () => tenantApi.moveOrg(org, Number(values.newParentId)),
          '组织已移动',
        );
        if (ok) onClose();
      })}
    >
      <InfoPanel
        items={[
          { label: '组织', value: org.name },
          { label: '当前位置', value: formatOrgPath(org, tree.byId) },
        ]}
      />
      <FormField id="org-move-parent" label="新的上级组织" error={errors.newParentId?.message}>
        <Controller
          control={control}
          name="newParentId"
          render={({ field }) => (
            <OrgSelect
              id="org-move-parent"
              tree={tree}
              options={options}
              value={field.value}
              disabled={pending}
              invalid={Boolean(errors.newParentId)}
              placeholder={options.length === 0 ? '没有可移动到的组织' : '请选择新的上级组织'}
              onChange={field.onChange}
            />
          )}
        />
      </FormField>
      <FormActions pending={pending} confirmText="移动" onClose={onClose} />
    </form>
  );
}
