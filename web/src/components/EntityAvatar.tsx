import { Bot, Minus, Sparkles } from 'lucide-react';
import { cn } from '@/lib/utils';

export type EntityAvatarKind = 'human' | 'agent' | 'assistant';
export type MemberAvatarSize = 'xs' | 'sm' | 'md' | 'lg';
export type GroupAvatarSize = 'sm' | 'md' | 'lg';

interface ToneStyle {
  bg: string;
  fg: string;
}

const HUMAN_TONES: readonly ToneStyle[] = [
  { bg: 'bg-[var(--nw-avatar-blue-bg)]', fg: 'text-[var(--nw-avatar-blue-fg)]' },
  { bg: 'bg-[var(--nw-avatar-teal-bg)]', fg: 'text-[var(--nw-avatar-teal-fg)]' },
  { bg: 'bg-[var(--nw-avatar-emerald-bg)]', fg: 'text-[var(--nw-avatar-emerald-fg)]' },
  { bg: 'bg-[var(--nw-avatar-amber-bg)]', fg: 'text-[var(--nw-avatar-amber-fg)]' },
];

const AGENT_TONES: readonly ToneStyle[] = [
  { bg: 'bg-[var(--nw-avatar-indigo-bg)]', fg: 'text-[var(--nw-avatar-indigo-fg)]' },
  { bg: 'bg-[var(--nw-avatar-violet-bg)]', fg: 'text-[var(--nw-avatar-violet-fg)]' },
  { bg: 'bg-[var(--nw-primary-subtle)]', fg: 'text-[var(--nw-type-accent)]' },
  { bg: 'bg-[var(--nw-avatar-teal-bg)]', fg: 'text-[var(--nw-avatar-teal-fg)]' },
];

function hashName(input: string): number {
  let h = 0;
  for (let i = 0; i < input.length; i++) {
    h = (h * 31 + input.charCodeAt(i)) | 0;
  }
  return Math.abs(h);
}

function pickTone(name: string, kind: EntityAvatarKind): ToneStyle {
  if (kind === 'assistant') {
    return { bg: 'bg-[var(--nw-primary-subtle)]', fg: 'text-primary' };
  }
  const palette = kind === 'human' ? HUMAN_TONES : AGENT_TONES;
  return palette[hashName(name) % palette.length];
}

const MEMBER_SIZE_CLASSES: Record<
  MemberAvatarSize,
  { box: string; text: string; icon: string; badge: string; badgeIcon: string }
> = {
  xs: {
    box: 'size-6 rounded-md',
    text: 'text-xs',
    icon: 'size-3.5',
    badge: 'size-3.5 -top-1 -right-1',
    badgeIcon: 'size-2',
  },
  sm: {
    box: 'size-8 rounded-lg',
    text: 'text-xs',
    icon: 'size-4',
    badge: 'size-4 -top-1 -right-1',
    badgeIcon: 'size-2.5',
  },
  md: {
    box: 'size-9 rounded-lg',
    text: 'text-sm',
    icon: 'size-4',
    badge: 'size-4 -top-1 -right-1',
    badgeIcon: 'size-2.5',
  },
  lg: {
    box: 'size-11 rounded-xl',
    text: 'text-sm',
    icon: 'size-5',
    badge: 'size-4.5 -top-1 -right-1',
    badgeIcon: 'size-2.5',
  },
};

export interface MemberAvatarProps {
  name: string;
  kind?: EntityAvatarKind;
  size?: MemberAvatarSize;
  /** 仅在人机混排的 AI 群聊场景启用；个人对话与拓展·技能 AI 员工卡片默认不显示。 */
  showAgentCornerBadge?: boolean;
  /** 凭据异常等告警圆点（仅用于 AI 群聊矩阵）。 */
  warningDot?: boolean;
  /** 矩阵移除模式下显示右上角红色移除按钮。 */
  removable?: boolean;
  onRemoveClick?: () => void;
  className?: string;
}

/** 全站统一的成员 / AI员工 / 群助手头像原语。 */
export function MemberAvatar({
  name,
  kind = 'human',
  size = 'md',
  showAgentCornerBadge = false,
  warningDot = false,
  removable = false,
  onRemoveClick,
  className,
}: MemberAvatarProps) {
  const tone = pickTone(name || '元', kind);
  const spec = MEMBER_SIZE_CLASSES[size];
  const initial = (name.trim() || '元').slice(0, 1);

  return (
    // 声明 data-slot="avatar" 供 Animate UI Sidebar 收起动画识别为前置图标，避免被当作文本标签淡出隐藏
    <span data-slot="avatar" className={cn('relative inline-flex shrink-0 select-none', className)}>
      <span
        aria-hidden="true"
        className={cn(
          'inline-flex items-center justify-center font-semibold',
          spec.box,
          tone.bg,
          tone.fg,
        )}
      >
        {kind === 'assistant' ? (
          <Sparkles className={spec.icon} />
        ) : kind === 'agent' ? (
          <Bot className={spec.icon} />
        ) : (
          <span className={spec.text}>{initial}</span>
        )}
      </span>

      {removable ? (
        <button
          type="button"
          onClick={(e) => {
            e.stopPropagation();
            onRemoveClick?.();
          }}
          aria-label={`移出 ${name}`}
          className={cn(
            'absolute -top-1.5 -right-1.5 inline-flex size-4.5 cursor-pointer items-center justify-center rounded-full border-2 border-card bg-destructive text-destructive-foreground shadow-xs transition-transform hover:scale-105',
          )}
        >
          <Minus className="size-2.5 stroke-[3]" />
        </button>
      ) : warningDot ? (
        <span
          aria-hidden="true"
          className="absolute -top-1 -right-1 inline-flex size-3.5 items-center justify-center rounded-full border-2 border-card bg-[var(--nw-warning)]"
        />
      ) : showAgentCornerBadge && kind !== 'human' ? (
        <span
          aria-hidden="true"
          className={cn(
            'absolute inline-flex items-center justify-center rounded-full border border-border bg-card text-primary shadow-xs',
            spec.badge,
          )}
        >
          <Bot className={spec.badgeIcon} />
        </span>
      ) : null}
    </span>
  );
}

export interface GroupAvatarSeed {
  name: string;
  kind: EntityAvatarKind;
}

const GROUP_SIZE_CLASSES: Record<
  GroupAvatarSize,
  { wrap: string; tile: string; text: string; icon: string }
> = {
  sm: {
    wrap: 'size-8 rounded-lg p-0.5 gap-0.5',
    tile: 'rounded-sm',
    text: 'text-[9px] leading-none',
    icon: 'size-2.5',
  },
  md: {
    wrap: 'size-10 rounded-xl p-1 gap-0.5',
    tile: 'rounded-sm',
    text: 'text-[10px] leading-none',
    icon: 'size-2.5',
  },
  lg: {
    wrap: 'size-14 rounded-2xl p-1.5 gap-1',
    tile: 'rounded-md',
    text: 'text-[11px] leading-none',
    icon: 'size-3',
  },
};

function buildFallbackSeeds(
  title: string,
  memberCount: number,
  agentCount: number,
): GroupAvatarSeed[] {
  const clean = title.trim() || '协作群';
  const chars = Array.from(clean);
  const seeds: GroupAvatarSeed[] = [];
  const humans = Math.min(Math.max(memberCount, 1), 2);
  for (let i = 0; i < humans; i++) {
    seeds.push({ name: chars[i] ?? '同', kind: 'human' });
  }
  seeds.push({ name: '群助手', kind: 'assistant' });
  const remaining = 4 - seeds.length;
  for (let i = 0; i < remaining; i++) {
    seeds.push({
      name: agentCount > 0 ? `${clean}-AI-${i + 1}` : `${clean}-${i + 2}`,
      kind: agentCount > 0 ? 'agent' : 'human',
    });
  }
  return seeds.slice(0, 4);
}

export interface GroupAvatarProps {
  title: string;
  members?: GroupAvatarSeed[];
  memberCount?: number;
  agentCount?: number;
  size?: GroupAvatarSize;
  className?: string;
}

/** 协作群 2×2 四宫格合成头像：列表、顶栏与新群欢迎区唯一复用入口。 */
export function GroupAvatar({
  title,
  members,
  memberCount = 1,
  agentCount = 1,
  size = 'sm',
  className,
}: GroupAvatarProps) {
  const spec = GROUP_SIZE_CLASSES[size];
  const seeds =
    members && members.length > 0
      ? members.slice(0, 4)
      : buildFallbackSeeds(title, memberCount, agentCount);
  const padded: GroupAvatarSeed[] = [...seeds];
  while (padded.length < 4) {
    padded.push({ name: '群助手', kind: 'assistant' });
  }

  return (
    <span
      data-slot="avatar"
      aria-hidden="true"
      className={cn(
        'grid shrink-0 grid-cols-2 grid-rows-2 border border-[var(--nw-border-strong)] bg-[var(--nw-surface-muted)] select-none',
        spec.wrap,
        className,
      )}
    >
      {padded.map((item, idx) => {
        const tone = pickTone(item.name, item.kind);
        return (
          <span
            key={`${item.name}-${idx}`}
            className={cn(
              'inline-flex items-center justify-center font-semibold',
              spec.tile,
              tone.bg,
              tone.fg,
            )}
          >
            {item.kind === 'assistant' ? (
              <Sparkles className={spec.icon} />
            ) : item.kind === 'agent' ? (
              <Bot className={spec.icon} />
            ) : (
              <span className={spec.text}>{item.name.slice(0, 1)}</span>
            )}
          </span>
        );
      })}
    </span>
  );
}
