import { z } from 'zod';
import type { UserRole } from '@/api/users';
import { MAX_ORG_DEPTH } from './constants';

export const USERNAME_RE = /^[a-zA-Z][a-zA-Z0-9_]{2,63}$/;
export const ORG_CODE_RE = /^[a-zA-Z0-9][a-zA-Z0-9_-]{0,63}$/;
export const TENANT_SLUG_RE = /^[a-z0-9][a-z0-9_-]{1,63}$/;
export const ROLE_CODE_RE = /^[a-z][a-z0-9_-]{1,63}$/;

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

const orgKindSchema = z.enum(['company', 'bureau', 'department', 'team', 'virtual']);
const orgCodeSchema = z
  .string()
  .trim()
  .regex(ORG_CODE_RE, '1–64 位，字母或数字开头，仅支持字母、数字、下划线和连字符');
const orgNameSchema = z.string().trim().min(1, '请输入组织名称').max(128, '最多 128 个字');

export const orgUnitCreateSchema = z.object({
  parentId: z.string().min(1, '请选择上级组织'),
  code: orgCodeSchema,
  name: orgNameSchema,
  unitKind: orgKindSchema,
});
export type OrgUnitCreateFormValues = z.infer<typeof orgUnitCreateSchema>;

export const orgUnitEditSchema = z.object({
  name: orgNameSchema,
  unitKind: orgKindSchema,
});
export type OrgUnitEditFormValues = z.infer<typeof orgUnitEditSchema>;

export const orgUnitMoveSchema = z.object({
  newParentId: z.string().min(1, '请选择新的上级组织'),
});
export type OrgUnitMoveFormValues = z.infer<typeof orgUnitMoveSchema>;

export const MAX_ORG_DEPTH_MESSAGE = `组织架构层级不能超过 ${MAX_ORG_DEPTH} 层`;

const employeeNoSchema = z.string().trim().max(64, '最多 64 个字');
const positionTitleSchema = z.string().trim().max(64, '最多 64 个字');

const memberPlacementShape = {
  employeeNo: employeeNoSchema,
  primaryOrgId: z.string().min(1, '请选择主归属组织'),
  positionTitle: positionTitleSchema,
  roleIds: z.array(z.number()),
};

export const memberCreateNewSchema = z
  .object({
    username: z.string().trim().regex(USERNAME_RE, '3–64 位，字母开头，仅支持字母、数字和下划线'),
    nickname: z.string().trim().max(128, '最多 128 个字'),
    mail: optionalEmailSchema,
    password: passwordSchema,
    confirmPassword: z.string(),
    ...memberPlacementShape,
  })
  .refine((val) => val.password === val.confirmPassword, {
    path: ['confirmPassword'],
    message: '两次输入的密码不一致',
  });
export type MemberCreateNewFormValues = z.infer<typeof memberCreateNewSchema>;

export const memberAddExistingSchema = z.object({
  userId: z
    .string()
    .trim()
    .regex(/^[1-9]\d*$/, '请输入有效的账号 ID 或在列表中选择账号'),
  ...memberPlacementShape,
});
export type MemberAddExistingFormValues = z.infer<typeof memberAddExistingSchema>;

export const memberAffiliationsSchema = z.object({
  affiliations: z
    .array(
      z.object({
        orgUnitId: z.string().min(1, '请选择组织'),
        isPrimary: z.boolean(),
        positionTitle: positionTitleSchema,
      }),
    )
    .min(1, '至少保留一个归属组织')
    .superRefine((items, ctx) => {
      if (new Set(items.map((item) => item.orgUnitId)).size !== items.length) {
        ctx.addIssue({ code: 'custom', message: '归属组织不能重复' });
      }
      if (items.filter((item) => item.isPrimary).length !== 1) {
        ctx.addIssue({ code: 'custom', message: '必须有且仅有一个主归属组织' });
      }
    }),
});

export const memberEditSchema = z
  .object({ employeeNo: employeeNoSchema, enabled: z.boolean() })
  .extend(memberAffiliationsSchema.shape);
export type MemberEditFormValues = z.infer<typeof memberEditSchema>;

const roleNameSchema = z.string().trim().min(1, '请输入角色名称').max(64, '最多 64 个字');
const roleDescriptionSchema = z.string().trim().max(255, '最多 255 个字');

export const roleCreateSchema = z.object({
  code: z
    .string()
    .trim()
    .regex(ROLE_CODE_RE, '2–64 位，小写字母开头，仅支持小写字母、数字、下划线和连字符'),
  name: roleNameSchema,
  description: roleDescriptionSchema,
  permissions: z.array(z.string()),
});
export type RoleCreateFormValues = z.infer<typeof roleCreateSchema>;

export const roleBindingCreateSchema = z.object({
  roleId: z.string().min(1, '请选择角色'),
  subjectType: z.enum(['user', 'org_unit', 'org_subtree']),
  subjectId: z.string().min(1, '请选择授权对象'),
  scopeOrgUnitId: z.string().min(1),
});
export type RoleBindingCreateFormValues = z.infer<typeof roleBindingCreateSchema>;

const tenantNameSchema = z.string().trim().min(1, '请输入单位名称').max(128, '最多 128 个字');
const syncModeSchema = z.enum(['local', 'external_readonly']);

export const tenantCreateSchema = z.object({
  slug: z
    .string()
    .trim()
    .regex(TENANT_SLUG_RE, '2–64 位，小写字母或数字开头，仅支持小写字母、数字、下划线和连字符'),
  name: tenantNameSchema,
  kind: z.enum(['enterprise', 'personal']),
  orgSyncMode: syncModeSchema,
  rootOrgCode: orgCodeSchema,
  rootOrgName: orgNameSchema,
});
export type TenantCreateFormValues = z.infer<typeof tenantCreateSchema>;

export const tenantEditSchema = z.object({
  name: tenantNameSchema,
  orgSyncMode: syncModeSchema,
  maxModelConcurrency: z
    .string()
    .trim()
    .refine((val) => val === '' || /^[1-9]\d*$/.test(val), '请输入大于 0 的整数，留空表示不限制'),
  trusted4aHosts: z.string(),
  enabled: z.boolean(),
});
export type TenantEditFormValues = z.infer<typeof tenantEditSchema>;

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
