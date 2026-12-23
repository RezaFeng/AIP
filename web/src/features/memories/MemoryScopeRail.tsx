import { Bot, FolderKanban, User, Users } from 'lucide-react';
import { useMemo, type ReactNode } from 'react';
import { GroupAvatar, MemberAvatar } from '@/components/EntityAvatar';
import { Separator } from '@/components/ui/separator';
import { Skeleton } from '@/components/ui/skeleton';
import { cn } from '@/lib/utils';
import type { DimensionKey, MemoryScopeNavigation } from './useMemoryScopeNavigation';

export interface MemoryScopeRailProps {
  navigation: MemoryScopeNavigation;
}

/** 记忆中心桌面/移动端四维归属导航栏（个人 / AI员工 / 项目 / 协作群）。 */
export function MemoryScopeRail({ navigation }: MemoryScopeRailProps) {
  const {
    overview,
    overviewLoading: loading,
    dimension,
    selectDimension: onSelectDimension,
    agentEntries,
    activeAgentEntry,
    showAllAgents,
    hasMoreAgents,
    setShowAllAgents,
    selectAgent,
    projectGroups,
    activeProjectGroup,
    selectProject,
    spaceEntries,
    activeSpaceEntry,
    selectSpace,
  } = navigation;

  const activeAgentId = activeAgentEntry?.agentId ?? null;
  const activeProjectId = activeProjectGroup?.projectId ?? null;
  const activeSpaceId = activeSpaceEntry?.space_id ?? null;

  const agentTotals = useMemo(() => {
    const items = overview?.agents ?? [];
    return {
      active: items.reduce((sum, cur) => sum + cur.active_count, 0),
      pending: items.reduce((sum, cur) => sum + cur.pending_review_count, 0),
    };
  }, [overview?.agents]);

  const projectTotals = useMemo(
    () => ({
      active: projectGroups.reduce((sum, cur) => sum + cur.totalActive, 0),
      pending: projectGroups.reduce((sum, cur) => sum + cur.totalPending, 0),
    }),
    [projectGroups],
  );

  const spaceTotals = useMemo(
    () => ({
      active: spaceEntries.reduce((sum, cur) => sum + cur.active_count, 0),
      pending: spaceEntries.reduce((sum, cur) => sum + cur.pending_review_count, 0),
    }),
    [spaceEntries],
  );

  const dimensions: {
    key: DimensionKey;
    label: string;
    icon: typeof User;
    active: number;
    pending: number;
  }[] = [
    {
      key: 'personal',
      label: '个人记忆',
      icon: User,
      active: overview?.personal.active_count ?? 0,
      pending: overview?.personal.pending_review_count ?? 0,
    },
    {
      key: 'agent',
      label: 'AI员工记忆',
      icon: Bot,
      active: agentTotals.active,
      pending: agentTotals.pending,
    },
    {
      key: 'project',
      label: '项目记忆',
      icon: FolderKanban,
      active: projectTotals.active,
      pending: projectTotals.pending,
    },
    {
      key: 'space',
      label: '协作群记忆',
      icon: Users,
      active: spaceTotals.active,
      pending: spaceTotals.pending,
    },
  ];

  return (
    <aside className="flex w-full shrink-0 flex-col border-b border-border bg-[var(--nw-surface-muted)] md:w-64 md:border-r md:border-b-0">
      <div className="grid grid-cols-2 gap-1 p-3 md:grid-cols-1">
        {dimensions.map((item) => {
          const Icon = item.icon;
          const active = dimension === item.key;
          return (
            <button
              key={item.key}
              type="button"
              onClick={() => onSelectDimension(item.key)}
              className={cn(
                'flex w-full cursor-pointer items-center gap-2 rounded-lg px-2.5 py-2 text-left text-ui transition-colors',
                active
                  ? 'bg-[var(--nw-nav-active-bg)] font-medium text-[var(--nw-type-accent)]'
                  : 'text-foreground/85 hover:bg-accent/70 hover:text-foreground',
              )}
            >
              <Icon className="size-4 shrink-0" />
              <span className="min-w-0 flex-1 truncate">{item.label}</span>
              <span className="text-xs text-[var(--nw-text-tertiary)] tabular-nums">
                {item.active}
              </span>
              {item.pending > 0 && (
                <span className="inline-flex h-4 min-w-4 items-center justify-center rounded-full border border-[var(--nw-warning-border)] bg-[var(--nw-warning-bg)] px-1 text-[11px] font-medium text-[var(--nw-warning-strong)] tabular-nums">
                  {item.pending}
                </span>
              )}
            </button>
          );
        })}
      </div>

      {dimension !== 'personal' && (
        <>
          <Separator />
          <div className="flex min-h-0 flex-1 flex-col">
            {dimension === 'agent' && hasMoreAgents && (
              <div className="flex items-center justify-between px-3 pt-2.5 pb-1">
                <span className="text-xs text-muted-foreground">
                  {showAllAgents ? '全部可用 AI员工' : '已有记忆的 AI员工'}
                </span>
                <button
                  type="button"
                  onClick={() => setShowAllAgents(!showAllAgents)}
                  className="cursor-pointer text-xs font-medium text-primary hover:underline"
                >
                  {showAllAgents ? '仅看已有' : '查看全部'}
                </button>
              </div>
            )}

            <div className="max-h-36 flex-1 space-y-1 overflow-y-auto p-2 md:max-h-none">
              {loading ? (
                <div className="space-y-2 p-1">
                  {[1, 2, 3].map((i) => (
                    <Skeleton key={i} className="h-8 w-full rounded-lg" />
                  ))}
                </div>
              ) : dimension === 'agent' ? (
                agentEntries.length === 0 ? (
                  <p className="px-2 py-4 text-center text-xs text-muted-foreground">
                    暂无可用 AI员工
                  </p>
                ) : (
                  agentEntries.map((entry) => (
                    <ScopeListButton
                      key={entry.agentId}
                      active={entry.agentId === activeAgentId}
                      leading={<MemberAvatar name={entry.label} kind="agent" size="xs" />}
                      label={entry.label}
                      activeCount={entry.activeCount}
                      pendingCount={entry.pendingCount}
                      onClick={() => selectAgent(entry.agentId)}
                    />
                  ))
                )
              ) : dimension === 'project' ? (
                projectGroups.length === 0 ? (
                  <p className="px-2 py-4 text-center text-xs text-muted-foreground">
                    暂无项目工作区
                  </p>
                ) : (
                  projectGroups.map((group) => (
                    <ScopeListButton
                      key={group.projectId}
                      active={group.projectId === activeProjectId}
                      leading={<FolderKanban className="size-4 shrink-0 text-[var(--nw-folder)]" />}
                      label={group.label}
                      activeCount={group.totalActive}
                      pendingCount={group.totalPending}
                      onClick={() => selectProject(group.projectId)}
                    />
                  ))
                )
              ) : spaceEntries.length === 0 ? (
                <p className="px-2 py-4 text-center text-xs text-muted-foreground">
                  暂未加入协作群
                </p>
              ) : (
                spaceEntries.map((space) => (
                  <ScopeListButton
                    key={space.space_id ?? space.label}
                    active={space.space_id === activeSpaceId}
                    leading={
                      <GroupAvatar title={space.label} size="sm" className="size-6 rounded-md" />
                    }
                    label={space.label}
                    activeCount={space.active_count}
                    pendingCount={space.can_manage ? space.pending_review_count : 0}
                    readOnly={!space.can_manage}
                    onClick={() => space.space_id && selectSpace(space.space_id)}
                  />
                ))
              )}
            </div>
          </div>
        </>
      )}
    </aside>
  );
}

function ScopeListButton({
  active,
  leading,
  label,
  activeCount,
  pendingCount,
  readOnly = false,
  onClick,
}: {
  active: boolean;
  leading: ReactNode;
  label: string;
  activeCount: number;
  pendingCount: number;
  readOnly?: boolean;
  onClick: () => void;
}) {
  return (
    <button
      type="button"
      onClick={onClick}
      className={cn(
        'flex w-full cursor-pointer items-center gap-2 rounded-lg px-2 py-1.5 text-left text-ui transition-colors',
        active
          ? 'bg-card font-medium text-foreground shadow-xs ring-1 ring-border'
          : 'text-muted-foreground hover:bg-accent/70 hover:text-foreground',
      )}
    >
      {leading}
      <span className="min-w-0 flex-1 truncate">{label}</span>
      {readOnly && (
        <span className="shrink-0 text-[11px] text-[var(--nw-text-tertiary)]">只读</span>
      )}
      {activeCount > 0 && (
        <span className="shrink-0 text-xs text-[var(--nw-text-tertiary)] tabular-nums">
          {activeCount}
        </span>
      )}
      {pendingCount > 0 && (
        <span className="inline-flex h-4 min-w-4 shrink-0 items-center justify-center rounded-full border border-[var(--nw-warning-border)] bg-[var(--nw-warning-bg)] px-1 text-[11px] font-medium text-[var(--nw-warning-strong)] tabular-nums">
          {pendingCount}
        </span>
      )}
    </button>
  );
}
