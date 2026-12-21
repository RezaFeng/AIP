import { zodResolver } from '@hookform/resolvers/zod';
import { Controller, useForm, useWatch } from 'react-hook-form';
import { userApi, type ManagedUser } from '@/api/users';
import { FormField, IDENTIFIER_INPUT_PROPS } from '@/components/FieldLabel';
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
import { useAction } from '@/hooks/useAction';
import { useRefreshUserAdmin } from '../queries';
import {
  createUserSchema,
  editUserSchema,
  ROLE_OPTIONS,
  userDisplayLabel,
  type CreateUserFormValues,
  type EditUserFormValues,
} from '../validation';
import { PasswordFields } from './PasswordFields';

const CREATE_FORM_ID = 'user-create-form';
const EDIT_FORM_ID = 'user-edit-form';

interface Props {
  open: boolean;
  /** 不传则为添加用户。 */
  user?: ManagedUser;
  currentUserId?: number;
  sessionKey: number;
  onOpenChange: (open: boolean) => void;
}

export function UserFormDrawer({ open, user, currentUserId, sessionKey, onOpenChange }: Props) {
  return (
    <Sheet open={open} onOpenChange={onOpenChange}>
      <SheetContent side="right" className="w-full gap-0 p-0 sm:max-w-[520px]">
        {user ? (
          <EditUserBody
            key={`${sessionKey}-edit-${user.id}-${user.version}`}
            user={user}
            isSelf={user.id === currentUserId}
            onClose={() => onOpenChange(false)}
          />
        ) : (
          <CreateUserBody key={`${sessionKey}-create`} onClose={() => onOpenChange(false)} />
        )}
      </SheetContent>
    </Sheet>
  );
}

function RoleSelect({
  id,
  value,
  disabled,
  onChange,
}: {
  id: string;
  value: CreateUserFormValues['role'];
  disabled: boolean;
  onChange: (role: CreateUserFormValues['role']) => void;
}) {
  return (
    <Select
      disabled={disabled}
      value={value}
      items={ROLE_OPTIONS}
      onValueChange={(val) => val && onChange(val as CreateUserFormValues['role'])}
    >
      <SelectTrigger id={id} className="w-full">
        <SelectValue />
      </SelectTrigger>
      <SelectContent>
        {ROLE_OPTIONS.map((opt) => (
          <SelectItem key={opt.value} value={opt.value}>
            {opt.label}
          </SelectItem>
        ))}
      </SelectContent>
    </Select>
  );
}

function CreateUserBody({ onClose }: { onClose: () => void }) {
  const refresh = useRefreshUserAdmin();
  const { run, pending } = useAction(() => refresh(false));

  const form = useForm<CreateUserFormValues>({
    resolver: zodResolver(createUserSchema),
    defaultValues: {
      username: '',
      nickname: '',
      mail: '',
      role: 'user',
      password: '',
      confirmPassword: '',
    },
  });

  const {
    control,
    register,
    setValue,
    handleSubmit,
    formState: { errors },
  } = form;

  const passwordValue = useWatch({ control, name: 'password' });

  return (
    <>
      <SheetHeader className="border-b border-border px-6 py-4 pr-12">
        <SheetTitle>新建账号</SheetTitle>
        <SheetDescription className="sr-only">
          创建新的全局账号并设置角色与初始密码
        </SheetDescription>
      </SheetHeader>

      <div className="flex-1 overflow-y-auto px-6 py-6">
        <form
          id={CREATE_FORM_ID}
          className="flex flex-col gap-4"
          noValidate
          onSubmit={handleSubmit(async (values) => {
            const ok = await run(
              () =>
                userApi.create({
                  username: values.username.trim(),
                  nickname: values.nickname.trim() || null,
                  mail: values.mail.trim() || null,
                  role: values.role,
                  password: values.password,
                }),
              '用户已创建',
            );
            if (ok) onClose();
          })}
        >
          <FormField id="user-create-username" label="用户名" error={errors.username?.message}>
            <Input
              id="user-create-username"
              maxLength={64}
              disabled={pending}
              placeholder="字母开头，3–64 位字母、数字或下划线"
              aria-invalid={Boolean(errors.username)}
              {...IDENTIFIER_INPUT_PROPS}
              {...register('username')}
            />
          </FormField>

          <FormField id="user-create-nickname" label="昵称" error={errors.nickname?.message}>
            <Input
              id="user-create-nickname"
              maxLength={128}
              disabled={pending}
              placeholder="选填，用于界面展示"
              aria-invalid={Boolean(errors.nickname)}
              {...register('nickname')}
            />
          </FormField>

          <FormField id="user-create-mail" label="邮箱" error={errors.mail?.message}>
            <Input
              id="user-create-mail"
              type="email"
              disabled={pending}
              placeholder="选填，可用于登录"
              aria-invalid={Boolean(errors.mail)}
              {...IDENTIFIER_INPUT_PROPS}
              {...register('mail')}
            />
          </FormField>

          <FormField id="user-create-role" label="平台角色">
            <Controller
              control={control}
              name="role"
              render={({ field }) => (
                <RoleSelect
                  id="user-create-role"
                  value={field.value}
                  disabled={pending}
                  onChange={field.onChange}
                />
              )}
            />
          </FormField>

          <PasswordFields
            idPrefix="user-create"
            passwordLabel="初始密码"
            passwordField={register('password')}
            confirmField={register('confirmPassword')}
            value={passwordValue}
            errors={{
              password: errors.password?.message,
              confirm: errors.confirmPassword?.message,
            }}
            disabled={pending}
            onGenerate={(generated) => {
              setValue('password', generated, { shouldValidate: true, shouldDirty: true });
              setValue('confirmPassword', generated, { shouldValidate: true, shouldDirty: true });
            }}
          />
        </form>
      </div>

      <SheetFooter className="flex-row justify-end gap-3 border-t border-border px-6 py-4">
        <Button type="button" variant="outline" disabled={pending} onClick={onClose}>
          取消
        </Button>
        <Button type="submit" form={CREATE_FORM_ID} loading={pending}>
          创建
        </Button>
      </SheetFooter>
    </>
  );
}

function EditUserBody({
  user,
  isSelf,
  onClose,
}: {
  user: ManagedUser;
  isSelf: boolean;
  onClose: () => void;
}) {
  const refresh = useRefreshUserAdmin();
  const { run, pending } = useAction(() => refresh(isSelf));

  const form = useForm<EditUserFormValues>({
    resolver: zodResolver(editUserSchema),
    defaultValues: {
      nickname: user.nickname ?? '',
      mail: user.mail ?? '',
      role: user.role,
      enabled: user.status === 1,
    },
  });

  const {
    control,
    register,
    handleSubmit,
    formState: { errors, isDirty },
  } = form;

  return (
    <>
      <SheetHeader className="border-b border-border px-6 py-4 pr-12">
        <SheetTitle>{userDisplayLabel(user)}</SheetTitle>
        <SheetDescription className="sr-only">编辑用户资料、角色与启用状态</SheetDescription>
      </SheetHeader>

      <div className="flex-1 overflow-y-auto px-6 py-6">
        <form
          id={EDIT_FORM_ID}
          className="flex flex-col gap-4"
          noValidate
          onSubmit={handleSubmit(async (values) => {
            const ok = await run(
              () =>
                userApi.update(user, {
                  nickname: values.nickname.trim() || null,
                  mail: values.mail.trim() || null,
                  role: values.role,
                  status: values.enabled ? 1 : 0,
                }),
              '用户信息已保存',
            );
            if (ok) onClose();
          })}
        >
          <FormField id="user-edit-username" label="用户名">
            <Input
              id="user-edit-username"
              value={user.username ?? ''}
              disabled
              className="font-mono"
            />
          </FormField>

          <FormField id="user-edit-nickname" label="昵称" error={errors.nickname?.message}>
            <Input
              id="user-edit-nickname"
              maxLength={128}
              disabled={pending}
              placeholder="选填，用于界面展示"
              aria-invalid={Boolean(errors.nickname)}
              {...register('nickname')}
            />
          </FormField>

          <FormField id="user-edit-mail" label="邮箱" error={errors.mail?.message}>
            <Input
              id="user-edit-mail"
              type="email"
              disabled={pending}
              placeholder="选填，可用于登录"
              aria-invalid={Boolean(errors.mail)}
              {...IDENTIFIER_INPUT_PROPS}
              {...register('mail')}
            />
          </FormField>

          <FormField id="user-edit-role" label="平台角色">
            <Controller
              control={control}
              name="role"
              render={({ field }) => (
                <RoleSelect
                  id="user-edit-role"
                  value={field.value}
                  disabled={pending}
                  onChange={field.onChange}
                />
              )}
            />
          </FormField>

          <div className="flex items-center justify-between gap-4 rounded-lg border border-border bg-card px-4 py-3">
            <label htmlFor="user-edit-enabled" className="cursor-pointer text-sm font-medium">
              账号启用
            </label>
            <Controller
              control={control}
              name="enabled"
              render={({ field }) => (
                <Switch
                  id="user-edit-enabled"
                  checked={field.value}
                  disabled={pending}
                  onCheckedChange={field.onChange}
                />
              )}
            />
          </div>
        </form>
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
