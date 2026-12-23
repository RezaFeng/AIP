import { Effect } from '@animate-ui/react/primitives/effects/effect';
import { ReducedMotionConfig, useShouldReduceMotion } from '@animate-ui/react/utils/motion';
import { zodResolver } from '@hookform/resolvers/zod';
import { useQuery, useQueryClient } from '@tanstack/react-query';
import { Eye, EyeOff, LockKeyhole, UserRound } from 'lucide-react';
import { AnimatePresence, motion } from 'motion/react';
import { useEffect, useState } from 'react';
import { Controller, useForm } from 'react-hook-form';
import { Navigate, useLocation, useNavigate } from 'react-router';
import { toast } from 'sonner';
import { z } from 'zod';
import { fetchSetupStatus, login } from '@/api/auth';
import collaborateImg from '@/assets/login/collaborate.webp';
import compatibleImg from '@/assets/login/compatible.webp';
import connectImg from '@/assets/login/connect.webp';
import evolveImg from '@/assets/login/evolve.webp';
import { BrandMark } from '@/components/BrandMark';
import { Button } from '@/components/ui/button';
import { Checkbox } from '@/components/ui/checkbox';
import { Input } from '@/components/ui/input';
import { Label } from '@/components/ui/label';
import { useShake } from '@/hooks/useShake';
import { cn } from '@/lib/utils';
import { SetupAdminForm } from './SetupAdminForm';
import { useAuthBootstrap } from './useCurrentUser';

const REMEMBERED_KEY = 'nashu.rememberedAccount';
const SETUP_QUERY_KEY = ['auth-setup'] as const;
const CAROUSEL_INTERVAL_MS = 6_000;

interface ShowcaseSlide {
  key: string;
  indexLabel: string;
  en: string;
  zh: string;
  description: string;
  image: string;
}

const SHOWCASE_SLIDES: readonly ShowcaseSlide[] = [
  {
    key: 'connect',
    indexLabel: '01 连接',
    en: 'CONNECT',
    zh: '连接',
    description:
      '无缝打通调度、运维与台账等既有业务系统，以标准化连接器让存量数据与能力即刻为智能服务。',
    image: connectImg,
  },
  {
    key: 'compatible',
    indexLabel: '02 兼容',
    en: 'COMPATIBLE',
    zh: '兼容',
    description:
      '开放兼容多模型与各类专职 AI员工，统一编排、权限治理与安全审计，随需接入即装即用。',
    image: compatibleImg,
  },
  {
    key: 'collaborate',
    indexLabel: '03 协作',
    en: 'COLLABORATE',
    zh: '协作',
    description:
      '同事与多位 AI员工同群实时协同，并行分工、共享交付物版本溯源，让复杂研判高效闭环。',
    image: collaborateImg,
  },
  {
    key: 'evolve',
    indexLabel: '04 进化',
    en: 'EVOLVE',
    zh: '进化',
    description:
      '沉淀团队技能包、知识经验与交互偏好，在每一次业务交付中持续成长，越用越懂你的工作。',
    image: evolveImg,
  },
];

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
  const reduce = useShouldReduceMotion();
  const setupQuery = useQuery({
    queryKey: SETUP_QUERY_KEY,
    queryFn: fetchSetupStatus,
    enabled: authStatus === 'anonymous',
    staleTime: 0,
    retry: false,
  });
  const [activeSlide, setActiveSlide] = useState(0);
  const [submitting, setSubmitting] = useState(false);
  const [showPassword, setShowPassword] = useState(false);
  const [identifierScope, shakeIdentifier] = useShake<HTMLDivElement>();
  const [passwordScope, shakePassword] = useShake<HTMLDivElement>();

  useEffect(() => {
    const urls = SHOWCASE_SLIDES.slice(1).map((item) => item.image);
    const preload = () => {
      for (const url of urls) {
        const img = new Image();
        img.src = url;
      }
    };
    if (typeof window.requestIdleCallback === 'function') {
      const id = window.requestIdleCallback(preload);
      return () => window.cancelIdleCallback(id);
    }
    const timer = window.setTimeout(preload, 400);
    return () => window.clearTimeout(timer);
  }, []);

  useEffect(() => {
    if (reduce) return;
    const timer = window.setInterval(() => {
      setActiveSlide((prev) => (prev + 1) % SHOWCASE_SLIDES.length);
    }, CAROUSEL_INTERVAL_MS);
    return () => window.clearInterval(timer);
  }, [activeSlide, reduce]);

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
  const slide = SHOWCASE_SLIDES[activeSlide];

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
    <main className="grid min-h-dvh bg-background lg:grid-cols-[minmax(0,1fr)_540px]">
      <section
        aria-label="平台核心能力展示"
        className="relative hidden flex-col justify-between overflow-hidden bg-[var(--nw-login-bg)] px-14 pt-64 pb-10 lg:flex"
      >
        <AnimatePresence mode="sync" initial={false}>
          <motion.img
            key={slide.key}
            src={slide.image}
            alt=""
            aria-hidden="true"
            initial={reduce ? { opacity: 1 } : { opacity: 0 }}
            animate={{ opacity: 1 }}
            exit={reduce ? { opacity: 0 } : { opacity: 0 }}
            transition={{ duration: reduce ? 0 : 0.45, ease: 'easeOut' }}
            className="pointer-events-none absolute inset-0 size-full object-cover object-right select-none"
          />
        </AnimatePresence>

        <div
          aria-hidden="true"
          className="pointer-events-none absolute inset-y-0 left-0 w-[62%] bg-gradient-to-r from-[var(--nw-login-bg)] via-[var(--nw-login-bg)]/80 to-transparent"
        />

        <div className="relative z-10 flex max-w-[440px] flex-col gap-3.5">
          <span
            aria-hidden="true"
            className="block size-2.5 border-b-2 border-l-2 border-primary"
          />
          <AnimatePresence mode="wait" initial={false}>
            <motion.div
              key={slide.key}
              initial={reduce ? { opacity: 1 } : { opacity: 0, y: 8 }}
              animate={{ opacity: 1, y: 0 }}
              exit={reduce ? { opacity: 0 } : { opacity: 0, y: -6 }}
              transition={{ duration: reduce ? 0 : 0.25, ease: 'easeOut' }}
              className="flex flex-col gap-3.5"
            >
              <h2 className="flex items-baseline gap-3 text-4xl leading-tight font-bold tracking-tight">
                <span className="text-primary">{slide.en}</span>
                <span className="text-foreground">{slide.zh}</span>
              </h2>
              <p className="max-w-[400px] text-sm leading-7 text-muted-foreground">
                {slide.description}
              </p>
            </motion.div>
          </AnimatePresence>
        </div>

        <nav aria-label="特色能力轮播切换" className="relative z-10 flex items-center gap-6">
          {SHOWCASE_SLIDES.map((item, idx) => {
            const active = idx === activeSlide;
            return (
              <button
                key={item.key}
                type="button"
                onClick={() => setActiveSlide(idx)}
                aria-current={active ? 'true' : undefined}
                className="group flex cursor-pointer flex-col items-start gap-1.5 outline-none focus-visible:ring-2 focus-visible:ring-ring"
              >
                <span
                  className={cn(
                    'text-xs transition-colors',
                    active
                      ? 'font-semibold text-primary'
                      : 'font-normal text-muted-foreground group-hover:text-foreground',
                  )}
                >
                  {item.indexLabel}
                </span>
                <span
                  className={cn(
                    'h-0.5 rounded-full transition-[width,background-color] duration-200',
                    active
                      ? 'w-11 bg-primary'
                      : 'w-4.5 bg-border group-hover:bg-muted-foreground/50',
                  )}
                />
              </button>
            );
          })}
        </nav>
      </section>

      <section className="flex flex-col items-center justify-center border-border bg-background px-6 py-10 sm:px-12 lg:border-l">
        <ReducedMotionConfig>
          <Effect fade slide={{ direction: 'up', offset: 12 }} className="w-full max-w-[360px]">
            <div className="flex w-full flex-col gap-7">
              <header className="flex flex-col items-start gap-2.5">
                <BrandMark size={44} />
                <h1 className="text-2xl leading-tight font-semibold tracking-tight text-foreground">
                  {needsSetup ? '初始化元贝管理员' : '欢迎登录元贝'}
                </h1>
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
                <div className="flex flex-col gap-5">
                  <form
                    className="flex flex-col gap-4"
                    onSubmit={form.handleSubmit(submit, onInvalid)}
                    noValidate
                  >
                    <div className="flex flex-col gap-1.5">
                      <Label htmlFor="login-identifier">账号</Label>
                      <div ref={identifierScope} className="relative">
                        <UserRound
                          className="pointer-events-none absolute top-1/2 left-3 size-4 -translate-y-1/2 text-[var(--nw-text-tertiary)]"
                          aria-hidden="true"
                        />
                        <Input
                          id="login-identifier"
                          className="h-11 pl-9"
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

                    <div className="flex flex-col gap-1.5">
                      <Label htmlFor="login-password">密码</Label>
                      <div ref={passwordScope} className="relative">
                        <LockKeyhole
                          className="pointer-events-none absolute top-1/2 left-3 size-4 -translate-y-1/2 text-[var(--nw-text-tertiary)]"
                          aria-hidden="true"
                        />
                        <Input
                          id="login-password"
                          type={showPassword ? 'text' : 'password'}
                          className="h-11 pr-9 pl-9"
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
                          className="absolute top-1/2 right-2.5 -translate-y-1/2 cursor-pointer rounded-md p-1 text-[var(--nw-text-tertiary)] transition-colors hover:text-foreground focus-visible:ring-2 focus-visible:ring-ring focus-visible:outline-none"
                        >
                          {showPassword ? (
                            <EyeOff className="size-4" />
                          ) : (
                            <Eye className="size-4" />
                          )}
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
                </div>
              )}
            </div>
          </Effect>
        </ReducedMotionConfig>
      </section>
    </main>
  );
}
