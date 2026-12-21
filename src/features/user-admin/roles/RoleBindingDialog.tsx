import { zodResolver } from '@hookform/resolvers/zod';
import { Controller, useForm, useWatch } from 'react-hook-form';
import { tenantApi, type RoleSubjectType, type TenantRole } from '@/api/tenants';
import { FormField } from '@/components/FieldLabel';
import { Button } from '@/components/ui/button';
import {
  Dialog,
  DialogContent,
  DialogDescription,
  DialogFooter,
  DialogHeader,
  DialogTitle,
} from '@/components/ui/dialog';
import {
  Select,
  SelectContent,
  SelectItem,
  SelectTrigger,
  SelectValue,
} from '@/components/ui/select';
import { useAction } from '@/hooks/useAction';
import { ROLE_SUBJECT_TYPE_OPTIONS } from '../constants';
import { MemberPicker } from '../members/MemberPicker';
import { OrgSelect } from '../orgs/OrgSelect';
import { useOrgTree, useRefreshUserAdmin } from '../queries';
import { roleBindingCreateSchema, type RoleBindingCreateFormValues } from '../validation';
import { RoleSelect } from './RoleSelect';

const SCOPE_ALL = '0';
const SCOPE_ALL_OPTIONS = [{ value: SCOPE_ALL, label: '全单位' }];

interface Props {
  open: boolean;
  sessionKey: number;
  roles: TenantRole[];
  /** 预选角色。 */
  roleId?: number;
  onOpenChange: (open: boolean) => void;
}

export function RoleBindingDialog({ open, sessionKey, roles, roleId, onOpenChange }: Props) {
  return (
    <Dialog open={open} onOpenChange={onOpenChange}>
      <DialogContent className="sm:max-w-[480px]">
        <RoleBindingBody
          key={`${sessionKey}-${roleId ?? 'none'}`}
          roles={roles}
          roleId={roleId}
          onClose={() => onOpenChange(false)}
        />
      </DialogContent>
    </Dialog>
  );
}

function RoleBindingBody({
  roles,
  roleId,
  onClose,
}: {
  roles: TenantRole[];
  roleId?: number;
  onClose: () => void;
}) {
  const refresh = useRefreshUserAdmin();
  const { run, pending } = useAction(() => refresh());
  const { tree } = useOrgTree();

  const {
    control,
    handleSubmit,
    setValue,
    formState: { errors },
  } = useForm<RoleBindingCreateFormValues>({
    resolver: zodResolver(roleBindingCreateSchema),
    defaultValues: {
      roleId: roleId ? String(roleId) : '',
      subjectType: 'org_subtree',
      subjectId: '',
      scopeOrgUnitId: SCOPE_ALL,
    },
  });
  const subjectType = useWatch({ control, name: 'subjectType' });

  return (
    <>
      <DialogHeader>
        <DialogTitle>添加角色授权</DialogTitle>
        <DialogDescription className="sr-only">
          将角色授予成员或组织，并限定生效范围
        </DialogDescription>
      </DialogHeader>

      <form
        noValidate
        className="flex flex-col gap-4"
        onSubmit={handleSubmit(async (values) => {
          const ok = await run(
            () =>
              tenantApi.createRoleBinding({
                role_id: Number(values.roleId),
                subject_type: values.subjectType,
                subject_id: Number(values.subjectId),
                scope_org_unit_id: Number(values.scopeOrgUnitId),
              }),
            '角色授权已添加',
          );
          if (ok) onClose();
        })}
      >
        <FormField id="binding-role" label="角色" error={errors.roleId?.message}>
          <Controller
            control={control}
            name="roleId"
            render={({ field }) => (
              <RoleSelect
                id="binding-role"
                roles={roles}
                value={field.value}
                disabled={pending}
                invalid={Boolean(errors.roleId)}
                onChange={field.onChange}
              />
            )}
          />
        </FormField>

        <FormField id="binding-subject-type" label="授权对象类型">
          <Controller
            control={control}
            name="subjectType"
            render={({ field }) => (
              <Select
                disabled={pending}
                value={field.value}
                items={ROLE_SUBJECT_TYPE_OPTIONS}
                onValueChange={(next) => {
                  if (!next) return;
                  field.onChange(next as RoleSubjectType);
                  setValue('subjectId', '');
                }}
              >
                <SelectTrigger id="binding-subject-type" className="w-full">
                  <SelectValue />
                </SelectTrigger>
                <SelectContent>
                  {ROLE_SUBJECT_TYPE_OPTIONS.map((option) => (
                    <SelectItem key={option.value} value={option.value}>
                      {option.label}
                    </SelectItem>
                  ))}
                </SelectContent>
              </Select>
            )}
          />
        </FormField>

        <FormField
          id="binding-subject"
          label={subjectType === 'user' ? '授权成员' : '授权组织'}
          error={errors.subjectId?.message}
        >
          <Controller
            control={control}
            name="subjectId"
            render={({ field }) =>
              subjectType === 'user' ? (
                <MemberPicker
                  value={field.value}
                  disabled={pending}
                  invalid={Boolean(errors.subjectId)}
                  onChange={field.onChange}
                />
              ) : (
                <OrgSelect
                  id="binding-subject"
                  tree={tree}
                  value={field.value}
                  disabled={pending}
                  invalid={Boolean(errors.subjectId)}
                  onChange={field.onChange}
                />
              )
            }
          />
        </FormField>

        <FormField id="binding-scope" label="生效范围">
          <Controller
            control={control}
            name="scopeOrgUnitId"
            render={({ field }) => (
              <OrgSelect
                id="binding-scope"
                tree={tree}
                value={field.value}
                extraOptions={SCOPE_ALL_OPTIONS}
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
          <Button type="submit" loading={pending}>
            添加
          </Button>
        </DialogFooter>
      </form>
    </>
  );
}
