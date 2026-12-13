import { zodResolver } from '@hookform/resolvers/zod';
import { Eye, EyeOff, Wand2 } from 'lucide-react';
import { useState } from 'react';
import { useForm, useWatch } from 'react-hook-form';
import { userApi, type ManagedUser } from '@/api/users';
import { CopyActionButton } from '@/components/CopyActionButton';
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
import { Label } from '@/components/ui/label';
import { useAction } from '@/hooks/useAction';
import { useRefreshUsers } from './queries';
import {
  generateStrongPassword,
  resetPasswordSchema,
  ROLE_LABELS,
  userDisplayLabel,
  type ResetPasswordFormValues,
} from './validation';

interface Props {
  user: ManagedUser | null;
  onClose: () => void;
}

export function ResetPasswordDialog({ user, onClose }: Props) {
  return (
    <Dialog open={Boolean(user)} onOpenChange={(open) => !open && onClose()}>
      <DialogContent className="sm:max-w-[460px]">
        {user && <ResetPasswordBody key={user.id} user={user} onClose={onClose} />}
      </DialogContent>
    </Dialog>
  );
}

function ResetPasswordBody({ user, onClose }: { user: ManagedUser; onClose: () => void }) {
  const refresh = useRefreshUsers();
  const { run, pending } = useAction(() => refresh(false));
  const [showPassword, setShowPassword] = useState(false);

  const form = useForm<ResetPasswordFormValues>({
    resolver: zodResolver(resetPasswordSchema),
    defaultValues: { newPassword: '', confirmPassword: '' },
  });

  const {
    control,
    register,
    setValue,
    handleSubmit,
    formState: { errors },
  } = form;

  const newPasswordValue = useWatch({ control, name: 'newPassword' });

  const handleGenerate = () => {
    const generated = generateStrongPassword();
    setValue('newPassword', generated, { shouldValidate: true, shouldDirty: true });
    setValue('confirmPassword', generated, { shouldValidate: true, shouldDirty: true });
    setShowPassword(true);
  };

  return (
    <>
      <DialogHeader>
        <DialogTitle>重置密码</DialogTitle>
        <DialogDescription className="sr-only">
          为用户设置新密码并使旧登录状态立即失效
        </DialogDescription>
      </DialogHeader>

      <form
        className="flex flex-col gap-4"
        noValidate
        onSubmit={handleSubmit(async (values) => {
          const ok = await run(
            () => userApi.resetPassword(user.id, values.newPassword),
            '密码已重置，该用户需重新登录',
          );
          if (ok) onClose();
        })}
      >
        <InfoPanel
          items={[
            { label: '用户', value: userDisplayLabel(user) },
            {
              label: '用户名',
              value: <span className="font-mono text-xs">{user.username ?? '—'}</span>,
            },
            { label: '角色', value: ROLE_LABELS[user.role] },
          ]}
        />

        <div className="flex flex-col gap-2">
          <div className="flex items-center justify-between gap-2">
            <Label htmlFor="reset-new-password">新密码</Label>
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
                id="reset-new-password"
                type={showPassword ? 'text' : 'password'}
                autoComplete="new-password"
                disabled={pending}
                placeholder="12–72 位，含大小写字母和数字"
                className="pr-9 font-mono"
                aria-invalid={Boolean(errors.newPassword)}
                {...register('newPassword')}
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
            {newPasswordValue && <CopyActionButton text={newPasswordValue} label="复制新密码" />}
          </div>
          {errors.newPassword && (
            <p className="text-xs text-destructive">{errors.newPassword.message}</p>
          )}
        </div>

        <div className="flex flex-col gap-2">
          <Label htmlFor="reset-confirm-password">确认新密码</Label>
          <Input
            id="reset-confirm-password"
            type={showPassword ? 'text' : 'password'}
            autoComplete="new-password"
            disabled={pending}
            placeholder="再次输入新密码"
            className="font-mono"
            aria-invalid={Boolean(errors.confirmPassword)}
            {...register('confirmPassword')}
          />
          {errors.confirmPassword && (
            <p className="text-xs text-destructive">{errors.confirmPassword.message}</p>
          )}
        </div>

        <DialogFooter>
          <Button type="button" variant="outline" disabled={pending} onClick={onClose}>
            取消
          </Button>
          <Button type="submit" loading={pending}>
            确认重置
          </Button>
        </DialogFooter>
      </form>
    </>
  );
}
