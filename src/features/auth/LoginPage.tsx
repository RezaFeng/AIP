import { Effect } from '@animate-ui/react/primitives/effects/effect';
import { ReducedMotionConfig } from '@animate-ui/react/utils/motion';
import { zodResolver } from '@hookform/resolvers/zod';
import { useQuery, useQueryClient } from '@tanstack/react-query';
import { Eye, EyeOff, LockKeyhole, UserRound } from 'lucide-react';
import { useState } from 'react';
import { Controller, useForm } from 'react-hook-form';
import { Navigate, useLocation, useNavigate } from 'react-router';
import { toast } from 'sonner';
import { z } from 'zod';
import { fetchSetupStatus, login } from '@/api/auth';
import { BrandMark } from '@/components/BrandMark';
import { Button } from '@/components/ui/button';
import { Checkbox } from '@/components/ui/checkbox';
import { Input } from '@/components/ui/input';
import { Label } from '@/components/ui/label';
import { useShake } from '@/hooks/useShake';
import { SetupAdminForm } from './SetupAdminForm';
import { useAuthBootstrap } from './useCurrentUser';

const REMEMBERED_KEY = 'nashu.rememberedAccount';
const SETUP_QUERY_KEY = ['auth-setup'] as const;

const loginSchema = z.object({
  identifier: z.string().trim().min(1, '请输入企业账号'),
  password: z.string().min(1, '请输入密码'),
  remember: z.boolean(),
});

type Credentials = z.infer<typeof loginSchema>;

export function LoginPage() {
  const navigate = useNavigate();
  const location = useLocation();
  const queryClient = useQueryClient();
  const authStatus = useAuthBootstrap();
  const setupQuery = useQuery({
    queryKey: SETUP_QUERY_KEY,
    queryFn: fetchSetupStatus,
    enabled: authStatus === 'anonymous',
    staleTime: 0,
    retry: false,
  });
  const [submitting, setSubmitting] = useState(false);
  const [showPassword, setShowPassword] = useState(false);
  const [identifierScope, shakeIdentifier] = useShake<HTMLDivElement>();
  const [passwordScope, shakePassword] = useShake<HTMLDivElement>();

  const rememberedAccount = localStorage.getItem(REMEMBERED_KEY) ?? '';
  const form = useForm<Credentials>({
    resolver: zodResolver(loginSchema),
    defaultValues: {
      identifier: rememberedAccount,
      password: '',
      remember: Boolean(rememberedAccount),
    },
  });

  const from = (location.state as { from?: Location } | null)?.from?.pathname ?? '/';
  if (authStatus === 'checking') return null;
  if (authStatus === 'authenticated') return <Navigate to={from} replace />;
  if (setupQuery.isPending) return null;

  const needsSetup = setupQuery.data?.needs_setup === true;

  const handleSetupCompleted = () => {
    queryClient.clear();
    queryClient.setQueryData(SETUP_QUERY_KEY, { needs_setup: false });
    toast.dismiss();
    toast.success('管理员账号已初始化');
    navigate(from, { replace: true });
  };

  const handleAlreadyInitialized = (prefillUsername?: string) => {
    queryClient.setQueryData(SETUP_QUERY_KEY, { needs_setup: false });
    if (prefillUsername) form.setValue('identifier', prefillUsername);
  };

  const submit = async ({ identifier, password, remember }: Credentials) => {
    setSubmitting(true);
    try {
      await login(identifier, password);
      if (remember) localStorage.setItem(REMEMBERED_KEY, identifier);
      else localStorage.removeItem(REMEMBERED_KEY);
      queryClient.clear();
      toast.dismiss();
      navigate(from, { replace: true });
    } catch (error) {
      toast.error((error as Error).message);
    } finally {
      setSubmitting(false);
    }
  };

  const onInvalid = (errors: typeof form.formState.errors) => {
    if (errors.identifier) shakeIdentifier();
    if (errors.password) shakePassword();
  };

  const { identifier: identifierError, password: passwordError } = form.formState.errors;

  return (
    <main className="flex min-h-dvh items-center justify-center bg-[var(--nw-surface-muted)] px-4 pt-4 pb-16">
      <ReducedMotionConfig>
        <Effect fade slide={{ direction: 'up', offset: 12 }} className="w-full max-w-[420px]">
          <section className="flex w-full flex-col gap-6 rounded-lg border border-border bg-card p-6 shadow-xs sm:p-8">
            <header className="flex flex-col items-center gap-3">
              <BrandMark size={46} />
              <h1 className="text-2xl leading-tight font-semibold text-foreground">南枢</h1>
              <p className="text-sm text-muted-foreground">
                {needsSetup ? '首次使用，请初始化系统管理员账号' : '让智能融入你的工作'}
              </p>
            </header>

            {needsSetup ? (
              <SetupAdminForm
                onCompleted={handleSetupCompleted}
                onAlreadyInitialized={handleAlreadyInitialized}
              />
            ) : (
              <>
                <form
                  className="flex flex-col gap-4"
                  onSubmit={form.handleSubmit(submit, onInvalid)}
                  noValidate
                >
                  <div className="flex flex-col gap-2">
                    <Label htmlFor="login-identifier">账号</Label>
                    <div ref={identifierScope} className="relative">
                      <UserRound
                        className="pointer-events-none absolute top-1/2 left-3 size-4 -translate-y-1/2 text-[var(--nw-text-tertiary)]"
                        aria-hidden="true"
                      />
                      <Input
                        id="login-identifier"
                        className="h-10 pl-9"
                        placeholder="请输入企业账号"
                        autoComplete="username"
                        aria-invalid={Boolean(identifierError)}
                        aria-describedby={identifierError ? 'login-identifier-error' : undefined}
                        {...form.register('identifier')}
                      />
                    </div>
                    {identifierError && (
                      <p
                        id="login-identifier-error"
                        role="alert"
                        className="text-xs text-destructive"
                      >
                        {identifierError.message}
                      </p>
                    )}
                  </div>

                  <div className="flex flex-col gap-2">
                    <Label htmlFor="login-password">密码</Label>
                    <div ref={passwordScope} className="relative">
                      <LockKeyhole
                        className="pointer-events-none absolute top-1/2 left-3 size-4 -translate-y-1/2 text-[var(--nw-text-tertiary)]"
                        aria-hidden="true"
                      />
                      <Input
                        id="login-password"
                        type={showPassword ? 'text' : 'password'}
                        className="h-10 pr-9 pl-9"
                        placeholder="请输入密码"
                        autoComplete="current-password"
                        aria-invalid={Boolean(passwordError)}
                        aria-describedby={passwordError ? 'login-password-error' : undefined}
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
                      <p
                        id="login-password-error"
                        role="alert"
                        className="text-xs text-destructive"
                      >
                        {passwordError.message}
                      </p>
                    )}
                  </div>

                  <div className="flex items-center justify-between pt-0.5">
                    <Controller
                      control={form.control}
                      name="remember"
                      render={({ field }) => (
                        <div className="flex items-center gap-2">
                          <Checkbox
                            id="login-remember"
                            checked={field.value}
                            onCheckedChange={(checked) => field.onChange(Boolean(checked))}
                          />
                          <Label
                            htmlFor="login-remember"
                            className="cursor-pointer font-normal text-muted-foreground"
                          >
                            记住账号
                          </Label>
                        </div>
                      )}
                    />
                    <Button
                      type="button"
                      variant="link"
                      className="h-auto p-0 font-normal"
                      onClick={() => toast.info('请联系企业管理员重置密码')}
                    >
                      忘记密码？
                    </Button>
                  </div>

                  <Button type="submit" size="lg" className="mt-1 w-full" loading={submitting}>
                    登录
                  </Button>
                </form>

                <p className="text-center text-sm text-muted-foreground">
                  无法登录？请联系企业管理员
                </p>
              </>
            )}
          </section>
        </Effect>
      </ReducedMotionConfig>
    </main>
  );
}
