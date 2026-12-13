import { zodResolver } from '@hookform/resolvers/zod';
import { Eye, EyeOff, Wand2 } from 'lucide-react';
import { useState } from 'react';
import { Controller, useForm, useWatch } from 'react-hook-form';
import { userApi, type ManagedUser } from '@/api/users';
import { CopyActionButton } from '@/components/CopyActionButton';
import { Button } from '@/components/ui/button';
import { Input } from '@/components/ui/input';
import { Label } from '@/components/ui/label';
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
import { useRefreshUsers } from './queries';
import {
  createUserSchema,
  editUserSchema,
  generateStrongPassword,
  ROLE_OPTIONS,
  userDisplayLabel,
  type CreateUserFormValues,
  type EditUserFormValues,
} from './validation';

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
      <SheetContent side="right" className="w-full gap-0 p-0 sm:max-w-[480px]">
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

function CreateUserBody({ onClose }: { onClose: () => void }) {
  const refresh = useRefreshUsers();
  const { run, pending } = useAction(() => refresh(false));
  const [showPassword, setShowPassword] = useState(false);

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

  const handleGenerate = () => {
    const generated = generateStrongPassword();
    setValue('password', generated, { shouldValidate: true, shouldDirty: true });
    setValue('confirmPassword', generated, { shouldValidate: true, shouldDirty: true });
    setShowPassword(true);
  };

  return (
    <>
      <SheetHeader className="border-b border-border px-6 py-4 pr-12">
        <SheetTitle>添加用户</SheetTitle>
        <SheetDescription className="sr-only">
          创建新的平台账号并设置角色与初始密码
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
          <div className="flex flex-col gap-2">
            <Label htmlFor="user-create-username">用户名</Label>
            <Input
              id="user-create-username"
              maxLength={64}
              autoComplete="off"
              disabled={pending}
              placeholder="字母开头，3–64 位字母、数字或下划线"
              aria-invalid={Boolean(errors.username)}
              {...register('username')}
            />
            {errors.username && (
              <p className="text-xs text-destructive">{errors.username.message}</p>
            )}
          </div>

          <div className="flex flex-col gap-2">
            <Label htmlFor="user-create-nickname">昵称</Label>
            <Input
              id="user-create-nickname"
              maxLength={128}
              disabled={pending}
              placeholder="选填，用于界面展示"
              aria-invalid={Boolean(errors.nickname)}
              {...register('nickname')}
            />
            {errors.nickname && (
              <p className="text-xs text-destructive">{errors.nickname.message}</p>
            )}
          </div>

          <div className="flex flex-col gap-2">
            <Label htmlFor="user-create-mail">邮箱</Label>
            <Input
              id="user-create-mail"
              type="email"
              autoComplete="off"
              disabled={pending}
              placeholder="选填，可用于登录"
              aria-invalid={Boolean(errors.mail)}
              {...register('mail')}
            />
            {errors.mail && <p className="text-xs text-destructive">{errors.mail.message}</p>}
          </div>

          <div className="flex flex-col gap-2">
            <Label htmlFor="user-create-role">角色</Label>
            <Controller
              control={control}
              name="role"
              render={({ field }) => (
                <Select
                  disabled={pending}
                  value={field.value}
                  items={ROLE_OPTIONS}
                  onValueChange={(val) => val && field.onChange(val)}
                >
                  <SelectTrigger id="user-create-role" className="w-full">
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
              )}
            />
          </div>

          <div className="flex flex-col gap-2">
            <div className="flex items-center justify-between gap-2">
              <Label htmlFor="user-create-password">初始密码</Label>
              <Button
                type="button"
                variant="ghost"
                size="sm"
                className="h-7 px-2 text-xs text-primary"
                disabled={pending}
                onClick={handleGenerate}
              >
                <Wand2 className="size-3.5" />
                随机生成
              </Button>
            </div>
            <div className="flex items-center gap-1.5">
              <div className="relative flex-1">
                <Input
                  id="user-create-password"
                  type={showPassword ? 'text' : 'password'}
                  autoComplete="new-password"
                  disabled={pending}
                  placeholder="12–72 位，含大小写字母和数字"
                  className="pr-9 font-mono"
                  aria-invalid={Boolean(errors.password)}
                  {...register('password')}
                />
                <button
                  type="button"
                  aria-label={showPassword ? '隐藏密码' : '显示密码'}
                  onClick={() => setShowPassword((v) => !v)}
                  className="absolute top-1/2 right-2 -translate-y-1/2 cursor-pointer rounded p-1 text-muted-foreground transition-colors hover:text-foreground focus-visible:ring-2 focus-visible:ring-ring focus-visible:outline-none"
                >
                  {showPassword ? <EyeOff className="size-4" /> : <Eye className="size-4" />}
                </button>
              </div>
              {passwordValue && <CopyActionButton text={passwordValue} label="复制初始密码" />}
            </div>
            {errors.password && (
              <p className="text-xs text-destructive">{errors.password.message}</p>
            )}
          </div>

          <div className="flex flex-col gap-2">
            <Label htmlFor="user-create-confirm">确认密码</Label>
            <Input
              id="user-create-confirm"
              type={showPassword ? 'text' : 'password'}
              autoComplete="new-password"
              disabled={pending}
              placeholder="再次输入初始密码"
              className="font-mono"
              aria-invalid={Boolean(errors.confirmPassword)}
              {...register('confirmPassword')}
            />
            {errors.confirmPassword && (
              <p className="text-xs text-destructive">{errors.confirmPassword.message}</p>
            )}
          </div>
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
  const refresh = useRefreshUsers();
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
          <div className="flex flex-col gap-2">
            <Label htmlFor="user-edit-username">用户名</Label>
            <Input
              id="user-edit-username"
              value={user.username ?? ''}
              disabled
              className="font-mono"
            />
          </div>

          <div className="flex flex-col gap-2">
            <Label htmlFor="user-edit-nickname">昵称</Label>
            <Input
              id="user-edit-nickname"
              maxLength={128}
              disabled={pending}
              placeholder="选填，用于界面展示"
              aria-invalid={Boolean(errors.nickname)}
              {...register('nickname')}
            />
            {errors.nickname && (
              <p className="text-xs text-destructive">{errors.nickname.message}</p>
            )}
          </div>

          <div className="flex flex-col gap-2">
            <Label htmlFor="user-edit-mail">邮箱</Label>
            <Input
              id="user-edit-mail"
              type="email"
              autoComplete="off"
              disabled={pending}
              placeholder="选填，可用于登录"
              aria-invalid={Boolean(errors.mail)}
              {...register('mail')}
            />
            {errors.mail && <p className="text-xs text-destructive">{errors.mail.message}</p>}
          </div>

          <div className="flex flex-col gap-2">
            <Label htmlFor="user-edit-role">角色</Label>
            <Controller
              control={control}
              name="role"
              render={({ field }) => (
                <Select
                  disabled={pending}
                  value={field.value}
                  items={ROLE_OPTIONS}
                  onValueChange={(val) => val && field.onChange(val)}
                >
                  <SelectTrigger id="user-edit-role" className="w-full">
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
              )}
            />
          </div>

          <div className="flex items-center justify-between gap-4 rounded-lg border border-border bg-card px-4 py-3">
            <Label htmlFor="user-edit-enabled" className="cursor-pointer">
              账号启用
            </Label>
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
        <Button type="submit" form={EDIT_FORM_ID} disabled={!isDirty} loading={pending}>
          保存
        </Button>
      </SheetFooter>
    </>
  );
}
