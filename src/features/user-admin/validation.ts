import { z } from 'zod';
import type { UserRole } from '@/api/users';

export const USERNAME_RE = /^[a-zA-Z][a-zA-Z0-9_]{2,63}$/;

export const ROLE_LABELS: Record<UserRole, string> = {
  admin: '平台管理员',
  user: '普通用户',
};

export const ROLE_OPTIONS: { value: UserRole; label: string }[] = [
  { value: 'user', label: ROLE_LABELS.user },
  { value: 'admin', label: ROLE_LABELS.admin },
];

export const ROLE_BADGE_CLASSES: Record<UserRole, string> = {
  admin:
    'border-[var(--nw-primary-border)] bg-[var(--nw-primary-subtle)] text-[var(--nw-type-accent)]',
  user: 'border-border bg-secondary text-secondary-foreground',
};

export const STATUS_BADGE_CLASSES = {
  active: 'border-[var(--nw-success-border)] bg-[var(--nw-success-bg)] text-[var(--nw-success)]',
  disabled: 'border-border bg-muted text-muted-foreground',
} as const;

export const PASSWORD_RULE_MESSAGE = '密码需为 12–72 位，且包含大小写字母和数字';

export function isValidPassword(password: string): boolean {
  const byteLength = new TextEncoder().encode(password).length;
  return (
    password.length >= 12 &&
    byteLength <= 72 &&
    /[A-Z]/.test(password) &&
    /[a-z]/.test(password) &&
    /\d/.test(password)
  );
}

export const passwordSchema = z.string().refine(isValidPassword, PASSWORD_RULE_MESSAGE);

export const optionalEmailSchema = z
  .string()
  .trim()
  .refine((val) => val === '' || z.string().email().safeParse(val).success, '请输入有效的邮箱地址');

export const createUserSchema = z
  .object({
    username: z.string().trim().regex(USERNAME_RE, '3–64 位，字母开头，仅支持字母、数字和下划线'),
    nickname: z.string().trim().max(128, '最多 128 个字'),
    mail: optionalEmailSchema,
    role: z.enum(['user', 'admin']),
    password: passwordSchema,
    confirmPassword: z.string(),
  })
  .refine((val) => val.password === val.confirmPassword, {
    path: ['confirmPassword'],
    message: '两次输入的密码不一致',
  });

export type CreateUserFormValues = z.infer<typeof createUserSchema>;

export const editUserSchema = z.object({
  nickname: z.string().trim().max(128, '最多 128 个字'),
  mail: optionalEmailSchema,
  role: z.enum(['user', 'admin']),
  enabled: z.boolean(),
});

export type EditUserFormValues = z.infer<typeof editUserSchema>;

export const resetPasswordSchema = z
  .object({
    newPassword: passwordSchema,
    confirmPassword: z.string(),
  })
  .refine((val) => val.newPassword === val.confirmPassword, {
    path: ['confirmPassword'],
    message: '两次输入的密码不一致',
  });

export type ResetPasswordFormValues = z.infer<typeof resetPasswordSchema>;

function randomInt(max: number): number {
  if (typeof crypto !== 'undefined' && typeof crypto.getRandomValues === 'function') {
    const buf = new Uint32Array(1);
    crypto.getRandomValues(buf);
    return buf[0]! % max;
  }
  return Math.floor(Math.random() * max);
}

/** 生成 16 位满足策略的强随机密码（局域网 HTTP 环境安全）。 */
export function generateStrongPassword(length = 16): string {
  const upper = 'ABCDEFGHJKLMNPQRSTUVWXYZ';
  const lower = 'abcdefghijkmnopqrstuvwxyz';
  const digits = '23456789';
  const symbols = '!@#$%&*';
  const all = upper + lower + digits + symbols;

  const chars = [
    upper[randomInt(upper.length)]!,
    lower[randomInt(lower.length)]!,
    digits[randomInt(digits.length)]!,
    symbols[randomInt(symbols.length)]!,
  ];
  while (chars.length < length) {
    chars.push(all[randomInt(all.length)]!);
  }
  for (let i = chars.length - 1; i > 0; i--) {
    const j = randomInt(i + 1);
    [chars[i], chars[j]] = [chars[j]!, chars[i]!];
  }
  return chars.join('');
}

export function userDisplayLabel(user: {
  id: number;
  username?: string | null;
  nickname?: string | null;
}): string {
  return user.nickname?.trim() || user.username?.trim() || `用户 #${user.id}`;
}
