import { zodResolver } from '@hookform/resolvers/zod';
import { useForm, useWatch } from 'react-hook-form';
import { userApi, type ManagedUser } from '@/api/users';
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
import { useAction } from '@/hooks/useAction';
import { PasswordFields } from './PasswordFields';
import { useRefreshUserAdmin } from '../queries';
import {
  resetPasswordSchema,
  ROLE_LABELS,
  userDisplayLabel,
  type ResetPasswordFormValues,
} from '../validation';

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
  const refresh = useRefreshUserAdmin();
  const { run, pending } = useAction(() => refresh(false));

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
            { label: '平台角色', value: ROLE_LABELS[user.role] },
          ]}
        />

        <PasswordFields
          idPrefix="reset"
          passwordLabel="新密码"
          passwordField={register('newPassword')}
          confirmField={register('confirmPassword')}
          value={newPasswordValue}
          errors={{
            password: errors.newPassword?.message,
            confirm: errors.confirmPassword?.message,
          }}
          disabled={pending}
          onGenerate={(generated) => {
            setValue('newPassword', generated, { shouldValidate: true, shouldDirty: true });
            setValue('confirmPassword', generated, { shouldValidate: true, shouldDirty: true });
          }}
        />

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
