import { zodResolver } from '@hookform/resolvers/zod';
import { Eye, EyeOff, LockKeyhole, Mail, ShieldCheck, UserRound } from 'lucide-react';
import { useState } from 'react';
import { useForm } from 'react-hook-form';
import { toast } from 'sonner';
import { z } from 'zod';
import { login, setupFirstAdmin } from '@/api/auth';
import { ApiError } from '@/api/client';
import { Button } from '@/components/ui/button';
import { Input } from '@/components/ui/input';
import { Label } from '@/components/ui/label';
import { useShake } from '@/hooks/useShake';

const USERNAME_PATTERN = /^[a-zA-Z][a-zA-Z0-9_]{2,63}$/;
const PASSWORD_MSG = '密码需为 12–72 位，且包含大小写字母和数字';

const setupSchema = z
  .object({
    username: z.string().trim().regex(USERNAME_PATTERN, '以字母开头，3–64 位字母、数字或下划线'),
    password: z
      .string()
      .min(12, PASSWORD_MSG)
      .refine((v) => new TextEncoder().encode(v).length <= 72, PASSWORD_MSG)
      .refine((v) => /[A-Z]/.test(v) && /[a-z]/.test(v) && /\d/.test(v), PASSWORD_MSG),
    confirmPassword: z.string().min(1, '请再次输入密码'),
    nickname: z.string().trim().max(128, '最多 128 个字').optional(),
    mail: z
      .string()
      .trim()
      .refine((v) => !v || z.email().safeParse(v).success, '请输入正确的邮箱地址')
      .optional(),
  })
  .refine((data) => data.password === data.confirmPassword, {
    path: ['confirmPassword'],
    message: '两次输入的密码不一致',
  });

type SetupValues = z.infer<typeof setupSchema>;

interface Props {
  onCompleted: () => void;
  onAlreadyInitialized: (prefillUsername?: string) => void;
}

/** 首次部署无有效管理员时的引导初始化表单。 */
export function SetupAdminForm({ onCompleted, onAlreadyInitialized }: Props) {
  const [submitting, setSubmitting] = useState(false);
  const [showPassword, setShowPassword] = useState(false);
  const [usernameScope, shakeUsername] = useShake<HTMLDivElement>();
  const [passwordScope, shakePassword] = useShake<HTMLDivElement>();
  const [confirmScope, shakeConfirm] = useShake<HTMLDivElement>();

  const form = useForm<SetupValues>({
    resolver: zodResolver(setupSchema),
    defaultValues: {
      username: 'admin',
      password: '',
      confirmPassword: '',
      nickname: '',
      mail: '',
    },
  });

  const submit = async (values: SetupValues) => {
    setSubmitting(true);
    const username = values.username.trim();
    const nickname = values.nickname?.trim() || null;
    const mail = values.mail?.trim() || null;
    try {
      await setupFirstAdmin({
        username,
        password: values.password,
        ...(nickname ? { nickname } : {}),
        ...(mail ? { mail } : {}),
      });
    } catch (error) {
      if (error instanceof ApiError && error.status === 409) {
        toast.info('系统管理员已初始化，请直接登录');
        onAlreadyInitialized();
      } else {
        toast.error((error as Error).message);
      }
      setSubmitting(false);
      return;
    }

    try {
      await login(username, values.password);
      onCompleted();
    } catch {
      toast.success('管理员账号已创建，请使用新账号登录');
      onAlreadyInitialized(username);
    } finally {
      setSubmitting(false);
    }
  };

  const onInvalid = (errors: typeof form.formState.errors) => {
    if (errors.username) shakeUsername();
    if (errors.password) shakePassword();
    if (errors.confirmPassword) shakeConfirm();
  };

  const {
    username: usernameError,
    password: passwordError,
    confirmPassword: confirmError,
    nickname: nicknameError,
    mail: mailError,
  } = form.formState.errors;

  return (
    <form
      className="flex flex-col gap-4"
      onSubmit={form.handleSubmit(submit, onInvalid)}
      noValidate
    >
      <div className="flex flex-col gap-2">
        <Label htmlFor="setup-username">管理员账号</Label>
        <div ref={usernameScope} className="relative">
          <UserRound
            className="pointer-events-none absolute top-1/2 left-3 size-4 -translate-y-1/2 text-[var(--nw-text-tertiary)]"
            aria-hidden="true"
          />
          <Input
            id="setup-username"
            className="h-10 pl-9"
            placeholder="字母开头，3–64 位字母、数字或下划线"
            autoComplete="username"
            aria-invalid={Boolean(usernameError)}
            aria-describedby={usernameError ? 'setup-username-error' : undefined}
            {...form.register('username')}
          />
        </div>
        {usernameError && (
          <p id="setup-username-error" role="alert" className="text-xs text-destructive">
            {usernameError.message}
          </p>
        )}
      </div>

      <div className="flex flex-col gap-2">
        <Label htmlFor="setup-password">设置密码</Label>
        <div ref={passwordScope} className="relative">
          <LockKeyhole
            className="pointer-events-none absolute top-1/2 left-3 size-4 -translate-y-1/2 text-[var(--nw-text-tertiary)]"
            aria-hidden="true"
          />
          <Input
            id="setup-password"
            type={showPassword ? 'text' : 'password'}
            className="h-10 pr-9 pl-9"
            placeholder="12–72 位，含大小写字母与数字"
            autoComplete="new-password"
            aria-invalid={Boolean(passwordError)}
            aria-describedby={passwordError ? 'setup-password-error' : undefined}
            {...form.register('password')}
          />
          <button
            type="button"
            onClick={() => setShowPassword((prev) => !prev)}
            aria-label={showPassword ? '隐藏密码' : '显示密码'}
            className="absolute top-1/2 right-2.5 -translate-y-1/2 cursor-pointer rounded p-1 text-[var(--nw-text-tertiary)] transition-colors hover:text-foreground focus-visible:ring-2 focus-visible:ring-ring focus-visible:outline-none"
          >
            {showPassword ? <EyeOff className="size-4" /> : <Eye className="size-4" />}
          </button>
        </div>
        {passwordError && (
          <p id="setup-password-error" role="alert" className="text-xs text-destructive">
            {passwordError.message}
          </p>
        )}
      </div>

      <div className="flex flex-col gap-2">
        <Label htmlFor="setup-confirm-password">确认密码</Label>
        <div ref={confirmScope} className="relative">
          <ShieldCheck
            className="pointer-events-none absolute top-1/2 left-3 size-4 -translate-y-1/2 text-[var(--nw-text-tertiary)]"
            aria-hidden="true"
          />
          <Input
            id="setup-confirm-password"
            type={showPassword ? 'text' : 'password'}
            className="h-10 pl-9"
            placeholder="再次输入密码"
            autoComplete="new-password"
            aria-invalid={Boolean(confirmError)}
            aria-describedby={confirmError ? 'setup-confirm-error' : undefined}
            {...form.register('confirmPassword')}
          />
        </div>
        {confirmError && (
          <p id="setup-confirm-error" role="alert" className="text-xs text-destructive">
            {confirmError.message}
          </p>
        )}
      </div>

      <div className="grid grid-cols-1 gap-4 sm:grid-cols-2">
        <div className="flex flex-col gap-2">
          <Label htmlFor="setup-nickname">昵称（可选）</Label>
          <Input
            id="setup-nickname"
            className="h-10"
            maxLength={128}
            placeholder="如：系统管理员"
            aria-invalid={Boolean(nicknameError)}
            {...form.register('nickname')}
          />
          {nicknameError && (
            <p role="alert" className="text-xs text-destructive">
              {nicknameError.message}
            </p>
          )}
        </div>

        <div className="flex flex-col gap-2">
          <Label htmlFor="setup-mail">邮箱（可选）</Label>
          <div className="relative">
            <Mail
              className="pointer-events-none absolute top-1/2 left-3 size-4 -translate-y-1/2 text-[var(--nw-text-tertiary)]"
              aria-hidden="true"
            />
            <Input
              id="setup-mail"
              type="email"
              className="h-10 pl-9"
              placeholder="admin@example.com"
              autoComplete="email"
              aria-invalid={Boolean(mailError)}
              {...form.register('mail')}
            />
          </div>
          {mailError && (
            <p role="alert" className="text-xs text-destructive">
              {mailError.message}
            </p>
          )}
        </div>
      </div>

      <Button type="submit" size="lg" className="mt-1 w-full" loading={submitting}>
        创建管理员并登录
      </Button>
    </form>
  );
}
