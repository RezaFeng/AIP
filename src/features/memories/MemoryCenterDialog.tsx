import {
  AlertTriangle,
  Bot,
  Brain,
  Check,
  FolderKanban,
  LoaderCircle,
  Pencil,
  Pin,
  PinOff,
  Plus,
  Search,
  SlidersHorizontal,
  Sparkles,
  Trash2,
  User,
  Users,
  X,
} from 'lucide-react';
import { useEffect, useMemo, useState } from 'react';
import {
  memoryApi,
  type MemoryItem,
  type MemoryItemOrigin,
  type MemoryKind,
  type MemoryLearningMode,
  type MemoryOverview,
  type MemoryRecallItem,
  type MemoryScopeOverviewItem,
  type MemoryScopeTarget,
  type MemorySettingsUpdateInput,
} from '@/api/memories';
import { confirmDialog } from '@/components/ConfirmDialog';
import { EmptyState } from '@/components/EmptyState';
import { GroupAvatar, MemberAvatar } from '@/components/EntityAvatar';
import { PaginationBar } from '@/components/PaginationBar';
import { SearchInput } from '@/components/SearchInput';
import { SegmentedControl, type SegmentedOption } from '@/components/SegmentedControl';
import { Badge } from '@/components/ui/badge';
import { Button } from '@/components/ui/button';
import {
  Dialog,
  DialogContent,
  DialogDescription,
  DialogHeader,
  DialogTitle,
} from '@/components/ui/dialog';
import { Label } from '@/components/ui/label';
import { Popover, PopoverContent, PopoverTrigger } from '@/components/ui/popover';
import {
  Select,
  SelectContent,
  SelectItem,
  SelectTrigger,
  SelectValue,
} from '@/components/ui/select';
import { Separator } from '@/components/ui/separator';
import { Skeleton } from '@/components/ui/skeleton';
import { Switch } from '@/components/ui/switch';
import { useAction } from '@/hooks/useAction';
import { cn } from '@/lib/utils';
import { formatListTime, formatTime } from '@/utils/format';
import { matchesKeyword } from '@/utils/search';
import { MemoryFormDialog, type MemoryFormState } from './MemoryFormDialog';
import {
  useMemoryAgents,
  useMemoryList,
  useMemoryOverview,
  useMemorySearch,
  useMemorySettings,
  useRefreshMemories,
} from './queries';

interface Props {
  open: boolean;
  onOpenChange: (open: boolean) => void;
}

type DimensionKey = 'personal' | 'agent' | 'project' | 'space';
type KindFilter = 'all' | MemoryKind;
type StateFilter = 'active' | 'pending_review';

interface AgentScopeEntry {
  agentId: number;
  label: string;
  activeCount: number;
  pendingCount: number;
  pinnedCount: number;
  overviewItem?: MemoryScopeOverviewItem;
}

interface ProjectGroupEntry {
  projectId: string;
  label: string;
  baseOverview: MemoryScopeOverviewItem;
  agentScopes: MemoryScopeOverviewItem[];
  totalActive: number;
  totalPending: number;
}

interface ResolvedScope {
  target: MemoryScopeTarget;
  label: string;
  canManage: boolean;
  overviewItem?: MemoryScopeOverviewItem;
}

const PAGE_SIZE = 100;

const KIND_LABELS: Record<MemoryKind, string> = {
  preference: '偏好习惯',
  fact: '背景事实',
  decision: '重要决策',
  experience: '实战经验',
};

const KIND_BADGE_CLASSES: Record<MemoryKind, string> = {
  preference:
    'border-[var(--nw-primary-border)] bg-[var(--nw-primary-subtle)] text-[var(--nw-type-accent)]',
  fact: 'border-[var(--nw-success-border)] bg-[var(--nw-success-bg)] text-[var(--nw-success)]',
  decision: 'border-[var(--nw-private-border)] bg-[var(--nw-private-bg)] text-[var(--nw-private)]',
  experience:
    'border-[var(--nw-warning-border)] bg-[var(--nw-warning-bg)] text-[var(--nw-warning-strong)]',
};

const ORIGIN_LABELS: Record<MemoryItemOrigin, string> = {
  manual: '手动添加',
  tool: '对话保存',
  extractor: '自动提炼',
};

const LEARNING_MODE_OPTIONS: { value: MemoryLearningMode; label: string }[] = [
  { value: 'semi_auto', label: '半自动' },
  { value: 'auto', label: '全自动' },
  { value: 'review', label: '需确认' },
  { value: 'off', label: '关闭' },
];

export function MemoryCenterDialog({ open, onOpenChange }: Props) {
  const [dimension, setDimension] = useState<DimensionKey>('personal');
  const [selectedAgentId, setSelectedAgentId] = useState<number | null>(null);
  const [showAllAgents, setShowAllAgents] = useState(false);
  const [selectedProjectId, setSelectedProjectId] = useState<string | null>(null);
  const [selectedProjectAgentId, setSelectedProjectAgentId] = useState<number | null>(null);
  const [selectedSpaceId, setSelectedSpaceId] = useState<string | null>(null);

  const [stateFilter, setStateFilter] = useState<StateFilter>('active');
  const [kindFilter, setKindFilter] = useState<KindFilter>('all');
  const [searchText, setSearchText] = useState('');
  const [recallMode, setRecallMode] = useState(false);
  const [debouncedQuery, setDebouncedQuery] = useState('');
  const [page, setPage] = useState(1);

  const [formState, setFormState] = useState<MemoryFormState | null>(null);

  useEffect(() => {
    if (!recallMode) return;
    const timer = window.setTimeout(() => {
      setDebouncedQuery(searchText.trim());
    }, 280);
    return () => window.clearTimeout(timer);
  }, [recallMode, searchText]);

  const overviewQuery = useMemoryOverview(open);
  const agentsQuery = useMemoryAgents(open && (dimension === 'agent' || dimension === 'project'));
  const refresh = useRefreshMemories();
  const { run, pending: actionPending } = useAction(refresh);

  const overview = overviewQuery.data;
  const allAgents = useMemo(() => agentsQuery.data ?? [], [agentsQuery.data]);

  const agentEntries = useMemo<AgentScopeEntry[]>(() => {
    const overviewAgents = overview?.agents ?? [];
    const byId = new Map<number, AgentScopeEntry>();

    for (const item of overviewAgents) {
      if (item.agent_id == null) continue;
      byId.set(item.agent_id, {
        agentId: item.agent_id,
        label: item.label,
        activeCount: item.active_count,
        pendingCount: item.pending_review_count,
        pinnedCount: item.pinned_count,
        overviewItem: item,
      });
    }

    const shouldMergeAll = showAllAgents || overviewAgents.length === 0;
    if (shouldMergeAll) {
      for (const agent of allAgents) {
        if (!byId.has(agent.id)) {
          byId.set(agent.id, {
            agentId: agent.id,
            label: agent.name,
            activeCount: 0,
            pendingCount: 0,
            pinnedCount: 0,
          });
        }
      }
    }

    return [...byId.values()];
  }, [allAgents, overview?.agents, showAllAgents]);

  const projectGroups = useMemo<ProjectGroupEntry[]>(() => {
    const rawProjects = overview?.projects ?? [];
    const baseById = new Map<string, MemoryScopeOverviewItem>();
    const agentScopesByProject = new Map<string, MemoryScopeOverviewItem[]>();

    for (const item of rawProjects) {
      if (!item.project_id) continue;
      if (item.scope_kind === 'project') {
        baseById.set(item.project_id, item);
      } else if (item.scope_kind === 'project_agent') {
        const list = agentScopesByProject.get(item.project_id) ?? [];
        list.push(item);
        agentScopesByProject.set(item.project_id, list);
      }
    }

    const groups: ProjectGroupEntry[] = [];
    for (const [projectId, baseOverview] of baseById) {
      const agentScopes = agentScopesByProject.get(projectId) ?? [];
      const totalActive =
        baseOverview.active_count + agentScopes.reduce((sum, cur) => sum + cur.active_count, 0);
      const totalPending =
        baseOverview.pending_review_count +
        agentScopes.reduce((sum, cur) => sum + cur.pending_review_count, 0);
      groups.push({
        projectId,
        label: baseOverview.label,
        baseOverview,
        agentScopes,
        totalActive,
        totalPending,
      });
    }

    groups.sort((a, b) => {
      const aHas = a.totalActive + a.totalPending > 0 ? 0 : 1;
      const bHas = b.totalActive + b.totalPending > 0 ? 0 : 1;
      if (aHas !== bHas) return aHas - bHas;
      if (b.totalPending !== a.totalPending) return b.totalPending - a.totalPending;
      if (b.totalActive !== a.totalActive) return b.totalActive - a.totalActive;
      return a.label.localeCompare(b.label, 'zh-CN');
    });
    return groups;
  }, [overview?.projects]);

  const spaceEntries = useMemo(() => overview?.spaces ?? [], [overview?.spaces]);

  const activeAgentEntry = useMemo(() => {
    if (agentEntries.length === 0) return null;
    if (selectedAgentId != null) {
      const matched = agentEntries.find((a) => a.agentId === selectedAgentId);
      if (matched) return matched;
    }
    return agentEntries[0];
  }, [agentEntries, selectedAgentId]);

  const activeProjectGroup = useMemo(() => {
    if (projectGroups.length === 0) return null;
    if (selectedProjectId != null) {
      const matched = projectGroups.find((p) => p.projectId === selectedProjectId);
      if (matched) return matched;
    }
    return projectGroups[0];
  }, [projectGroups, selectedProjectId]);

  const activeSpaceEntry = useMemo(() => {
    if (spaceEntries.length === 0) return null;
    if (selectedSpaceId != null) {
      const matched = spaceEntries.find((s) => s.space_id === selectedSpaceId);
      if (matched) return matched;
    }
    return spaceEntries[0];
  }, [selectedSpaceId, spaceEntries]);

  const projectAgentOptions = useMemo(() => {
    if (!activeProjectGroup) return [] as { value: string; label: string; agentId?: number }[];
    const options: { value: string; label: string; agentId?: number }[] = [
      {
        value: 'all',
        label:
          activeProjectGroup.baseOverview.active_count > 0
            ? `项目通用（${activeProjectGroup.baseOverview.active_count}）`
            : '项目通用',
      },
    ];
    const seen = new Set<number>();
    const agentNameById = new Map(allAgents.map((a) => [a.id, a.name]));

    for (const sub of activeProjectGroup.agentScopes) {
      if (sub.agent_id == null) continue;
      seen.add(sub.agent_id);
      const rawName =
        agentNameById.get(sub.agent_id) ?? sub.label.replace(`${activeProjectGroup.label} · `, '');
      const countParts: string[] = [];
      if (sub.active_count > 0) countParts.push(`${sub.active_count}`);
      if (sub.pending_review_count > 0) countParts.push(`${sub.pending_review_count} 待审`);
      options.push({
        value: String(sub.agent_id),
        label: countParts.length > 0 ? `${rawName}（${countParts.join(' / ')}）` : rawName,
        agentId: sub.agent_id,
      });
    }

    for (const agent of allAgents) {
      if (seen.has(agent.id)) continue;
      options.push({
        value: String(agent.id),
        label: agent.name,
        agentId: agent.id,
      });
    }
    return options;
  }, [activeProjectGroup, allAgents]);

  const resolvedScope = useMemo<ResolvedScope | null>(() => {
    if (dimension === 'personal') {
      return {
        target: { kind: 'personal' },
        label: '个人记忆',
        canManage: true,
        overviewItem: overview?.personal,
      };
    }

    if (dimension === 'agent') {
      if (!activeAgentEntry) return null;
      return {
        target: { kind: 'agent', agent_id: activeAgentEntry.agentId },
        label: activeAgentEntry.label,
        canManage: true,
        overviewItem: activeAgentEntry.overviewItem,
      };
    }

    if (dimension === 'project') {
      if (!activeProjectGroup) return null;
      if (selectedProjectAgentId != null) {
        const subOverview = activeProjectGroup.agentScopes.find(
          (item) => item.agent_id === selectedProjectAgentId,
        );
        const agentName =
          allAgents.find((a) => a.id === selectedProjectAgentId)?.name ??
          subOverview?.label.replace(`${activeProjectGroup.label} · `, '') ??
          `AI员工 #${selectedProjectAgentId}`;
        return {
          target: {
            kind: 'project_agent',
            project_id: activeProjectGroup.projectId,
            agent_id: selectedProjectAgentId,
          },
          label: `${activeProjectGroup.label} · ${agentName}`,
          canManage: true,
          overviewItem: subOverview,
        };
      }
      return {
        target: { kind: 'project', project_id: activeProjectGroup.projectId },
        label: activeProjectGroup.label,
        canManage: true,
        overviewItem: activeProjectGroup.baseOverview,
      };
    }

    if (!activeSpaceEntry || !activeSpaceEntry.space_id) return null;
    return {
      target: { kind: 'space', space_id: activeSpaceEntry.space_id },
      label: activeSpaceEntry.label,
      canManage: activeSpaceEntry.can_manage,
      overviewItem: activeSpaceEntry,
    };
  }, [
    activeAgentEntry,
    activeProjectGroup,
    activeSpaceEntry,
    allAgents,
    dimension,
    overview?.personal,
    selectedProjectAgentId,
  ]);

  const canManage = resolvedScope?.canManage ?? false;
  const effectiveState: StateFilter = canManage ? stateFilter : 'active';

  const listParams = useMemo(() => {
    if (!resolvedScope) return null;
    return {
      scope_kind: resolvedScope.target.kind,
      agent_id: resolvedScope.target.agent_id ?? undefined,
      project_id: resolvedScope.target.project_id ?? undefined,
      space_id: resolvedScope.target.space_id ?? undefined,
      state: effectiveState,
      page,
      page_size: PAGE_SIZE,
    };
  }, [effectiveState, page, resolvedScope]);

  const effectiveRecallQuery = recallMode ? debouncedQuery : '';

  const searchParams = useMemo(() => {
    if (!resolvedScope || !recallMode || !effectiveRecallQuery) return null;
    return {
      scope_kind: resolvedScope.target.kind,
      agent_id: resolvedScope.target.agent_id ?? undefined,
      project_id: resolvedScope.target.project_id ?? undefined,
      space_id: resolvedScope.target.space_id ?? undefined,
      q: effectiveRecallQuery,
    };
  }, [effectiveRecallQuery, recallMode, resolvedScope]);

  const listQuery = useMemoryList(listParams, open && !recallMode);
  const searchQuery = useMemorySearch(searchParams, open && recallMode);
  const settingsQuery = useMemorySettings(resolvedScope?.target ?? null, open);

  const rawItems = useMemo(() => listQuery.data?.items ?? [], [listQuery.data?.items]);
  const overviewByKind = resolvedScope?.overviewItem?.by_kind;

  const kindCounts = useMemo(() => {
    if (effectiveState === 'active' && overviewByKind) {
      const total =
        overviewByKind.preference +
        overviewByKind.fact +
        overviewByKind.decision +
        overviewByKind.experience;
      return {
        all: total,
        preference: overviewByKind.preference,
        fact: overviewByKind.fact,
        decision: overviewByKind.decision,
        experience: overviewByKind.experience,
      };
    }
    const counts = { all: rawItems.length, preference: 0, fact: 0, decision: 0, experience: 0 };
    for (const item of rawItems) {
      counts[item.kind] += 1;
    }
    return counts;
  }, [effectiveState, overviewByKind, rawItems]);

  const filteredItems = useMemo(() => {
    return rawItems.filter((item) => {
      if (kindFilter !== 'all' && item.kind !== kindFilter) return false;
      return matchesKeyword(
        searchText,
        item.subject,
        item.content,
        item.applies_when,
        item.review_note,
      );
    });
  }, [kindFilter, rawItems, searchText]);

  const kindOptions = useMemo<SegmentedOption<KindFilter>[]>(
    () => [
      { value: 'all', label: `全部 ${kindCounts.all}` },
      { value: 'preference', label: `偏好习惯 ${kindCounts.preference}` },
      { value: 'fact', label: `背景事实 ${kindCounts.fact}` },
      { value: 'decision', label: `重要决策 ${kindCounts.decision}` },
      { value: 'experience', label: `实战经验 ${kindCounts.experience}` },
    ],
    [kindCounts],
  );

  const resetScopeFilters = () => {
    setPage(1);
    setKindFilter('all');
  };

  const handleSelectDimension = (next: DimensionKey) => {
    setDimension(next);
    setPage(1);
    setKindFilter('all');
    if (next !== 'project') {
      setSelectedProjectAgentId(null);
    }
  };

  const handleTogglePin = (item: MemoryItem) => {
    void run(
      () => memoryApi.revise(item.id, item.revision, { pinned: !item.pinned }),
      item.pinned ? '已取消置顶' : '已置顶为常驻记忆',
    );
  };

  const handleForget = (item: MemoryItem) => {
    void confirmDialog({
      title: '确认遗忘这条记忆？',
      description: `遗忘后「${item.subject}」将不再参与后续对话召回，且正文会被清空。`,
      confirmText: '确认遗忘',
      destructive: true,
      onConfirm: () => run(() => memoryApi.forget(item.id, item.revision), '记忆已遗忘'),
    });
  };

  const handleApprove = (item: MemoryItem) => {
    void run(
      () => memoryApi.review(item.id, item.revision, { decision: 'approve' }),
      '记忆已确认生效',
    );
  };

  const handleReject = (item: MemoryItem) => {
    void run(
      () => memoryApi.review(item.id, item.revision, { decision: 'reject' }),
      '已驳回该记忆建议',
    );
  };

  const activeCount = resolvedScope?.overviewItem?.active_count ?? 0;
  const pendingCount = canManage ? (resolvedScope?.overviewItem?.pending_review_count ?? 0) : 0;

  return (
    <>
      <Dialog open={open} onOpenChange={onOpenChange}>
        <DialogContent className="flex h-[min(86vh,740px)] flex-col gap-0 overflow-hidden p-0 sm:max-w-4xl">
          <DialogHeader className="shrink-0 border-b border-border px-6 py-4 pr-12">
            <div className="flex flex-wrap items-center justify-between gap-3">
              <div className="flex items-center gap-3">
                <span className="inline-flex size-9 shrink-0 items-center justify-center rounded-xl bg-[var(--nw-primary-subtle)] text-primary">
                  <Brain className="size-5" />
                </span>
                <div>
                  <DialogTitle className="text-base font-semibold">记忆管理</DialogTitle>
                  <DialogDescription className="sr-only">
                    按个人、AI员工、项目工作区与协作群管理长期记忆与召回策略
                  </DialogDescription>
                </div>
              </div>
              {overview && (
                <div className="flex flex-wrap items-center gap-2 text-xs">
                  <Badge variant="secondary" className="tabular-nums">
                    生效 {overview.total_active}
                  </Badge>
                  <Badge variant="outline" className="tabular-nums">
                    常驻 {overview.total_pinned}
                  </Badge>
                  {overview.total_pending_review > 0 && (
                    <Badge
                      variant="outline"
                      className="border-[var(--nw-warning-border)] bg-[var(--nw-warning-bg)] text-[var(--nw-warning-strong)] tabular-nums"
                    >
                      待确认 {overview.total_pending_review}
                    </Badge>
                  )}
                </div>
              )}
            </div>
          </DialogHeader>

          <div className="flex min-h-0 flex-1 flex-col md:flex-row">
            <ScopeNavRail
              overview={overview}
              loading={overviewQuery.isLoading}
              dimension={dimension}
              onSelectDimension={handleSelectDimension}
              agentEntries={agentEntries}
              activeAgentId={activeAgentEntry?.agentId ?? null}
              showAllAgents={showAllAgents}
              hasMoreAgents={allAgents.length > (overview?.agents?.length ?? 0)}
              onToggleAllAgents={setShowAllAgents}
              onSelectAgent={(agentId) => {
                setSelectedAgentId(agentId);
                resetScopeFilters();
              }}
              projectGroups={projectGroups}
              activeProjectId={activeProjectGroup?.projectId ?? null}
              onSelectProject={(projectId) => {
                setSelectedProjectId(projectId);
                setSelectedProjectAgentId(null);
                resetScopeFilters();
              }}
              spaceEntries={spaceEntries}
              activeSpaceId={activeSpaceEntry?.space_id ?? null}
              onSelectSpace={(spaceId) => {
                setSelectedSpaceId(spaceId);
                resetScopeFilters();
              }}
            />

            <div className="flex min-h-0 flex-1 flex-col overflow-hidden bg-background">
              {!resolvedScope ? (
                <div className="flex flex-1 items-center justify-center p-6">
                  <EmptyState
                    compact
                    icon={<Brain className="size-6" />}
                    title={
                      dimension === 'agent'
                        ? '暂无可用 AI员工'
                        : dimension === 'project'
                          ? '暂无未归档项目工作区'
                          : '暂未加入协作群'
                    }
                    description="切换到其他归属维度查看或新增长期记忆"
                  />
                </div>
              ) : (
                <>
                  <div className="shrink-0 space-y-3 border-b border-border px-5 py-3.5">
                    <div className="flex flex-wrap items-center justify-between gap-2">
                      <div className="flex min-w-0 flex-wrap items-center gap-2">
                        <h3 className="truncate text-sm font-semibold text-foreground">
                          {resolvedScope.label}
                        </h3>
                        {!canManage && (
                          <Badge variant="outline" className="text-muted-foreground">
                            只读
                          </Badge>
                        )}
                        {settingsQuery.data && !settingsQuery.data.enabled && (
                          <Badge
                            variant="outline"
                            className="border-[var(--nw-warning-border)] bg-[var(--nw-warning-bg)] text-[var(--nw-warning-strong)]"
                          >
                            已停用读取
                          </Badge>
                        )}
                        {dimension === 'project' && activeProjectGroup && (
                          <Select
                            value={
                              selectedProjectAgentId == null
                                ? 'all'
                                : String(selectedProjectAgentId)
                            }
                            items={projectAgentOptions}
                            onValueChange={(next) => {
                              setSelectedProjectAgentId(
                                !next || next === 'all' ? null : Number(next),
                              );
                              resetScopeFilters();
                            }}
                          >
                            <SelectTrigger
                              size="sm"
                              aria-label="按 AI员工筛选项目记忆"
                              className="h-7 min-w-36 text-xs"
                            >
                              <SelectValue />
                            </SelectTrigger>
                            <SelectContent align="start">
                              {projectAgentOptions.map((opt) => (
                                <SelectItem key={opt.value} value={opt.value}>
                                  {opt.label}
                                </SelectItem>
                              ))}
                            </SelectContent>
                          </Select>
                        )}
                      </div>

                      <div className="flex shrink-0 items-center gap-2">
                        <ScopeSettingsPopover
                          scope={resolvedScope.target}
                          canManage={canManage}
                          settings={settingsQuery.data}
                          loading={settingsQuery.isLoading}
                        />
                        {canManage && (
                          <Button
                            size="sm"
                            onClick={() =>
                              setFormState({
                                mode: 'create',
                                scope: resolvedScope.target,
                                scopeLabel: resolvedScope.label,
                                defaultKind: kindFilter === 'all' ? 'preference' : kindFilter,
                              })
                            }
                          >
                            <Plus className="size-4" />
                            新增记忆
                          </Button>
                        )}
                      </div>
                    </div>

                    <div className="flex flex-wrap items-center gap-2">
                      {!recallMode && (
                        <div className="inline-flex items-center gap-1 rounded-lg bg-muted p-0.5">
                          <button
                            type="button"
                            onClick={() => {
                              setStateFilter('active');
                              setPage(1);
                            }}
                            className={cn(
                              'inline-flex h-7 cursor-pointer items-center gap-1.5 rounded-md px-2.5 text-xs transition-colors',
                              effectiveState === 'active'
                                ? 'bg-card font-medium text-foreground shadow-xs'
                                : 'text-muted-foreground hover:text-foreground',
                            )}
                          >
                            <span>生效中</span>
                            <span className="text-[var(--nw-text-tertiary)] tabular-nums">
                              {activeCount}
                            </span>
                          </button>
                          {canManage && (
                            <button
                              type="button"
                              onClick={() => {
                                setStateFilter('pending_review');
                                setPage(1);
                              }}
                              className={cn(
                                'inline-flex h-7 cursor-pointer items-center gap-1.5 rounded-md px-2.5 text-xs transition-colors',
                                effectiveState === 'pending_review'
                                  ? 'bg-card font-medium text-foreground shadow-xs'
                                  : 'text-muted-foreground hover:text-foreground',
                              )}
                            >
                              <span>待确认</span>
                              {pendingCount > 0 ? (
                                <span className="inline-flex h-4 min-w-4 items-center justify-center rounded-full border border-[var(--nw-warning-border)] bg-[var(--nw-warning-bg)] px-1 text-[11px] font-medium text-[var(--nw-warning-strong)] tabular-nums">
                                  {pendingCount}
                                </span>
                              ) : (
                                <span className="text-[var(--nw-text-tertiary)] tabular-nums">
                                  0
                                </span>
                              )}
                            </button>
                          )}
                        </div>
                      )}

                      <SearchInput
                        value={searchText}
                        onChange={setSearchText}
                        placeholder={
                          recallMode ? '输入对话问题，预览召回命中与得分...' : '检索主题或内容...'
                        }
                        className="min-w-44 flex-1"
                      />

                      <Button
                        type="button"
                        size="sm"
                        variant={recallMode ? 'default' : 'outline'}
                        onClick={() => setRecallMode((prev) => !prev)}
                      >
                        <Sparkles className="size-3.5" />
                        召回预览
                      </Button>
                    </div>

                    {!recallMode && (
                      <div className="no-scrollbar overflow-x-auto">
                        <SegmentedControl
                          size="sm"
                          value={kindFilter}
                          onChange={setKindFilter}
                          options={kindOptions}
                          aria-label="按记忆类别筛选"
                        />
                      </div>
                    )}
                  </div>

                  <div className="min-h-0 flex-1 overflow-y-auto px-5 py-4">
                    {recallMode ? (
                      <RecallPreviewPanel
                        query={searchText}
                        debouncedQuery={effectiveRecallQuery}
                        loading={searchQuery.isFetching}
                        result={searchQuery.data}
                        error={searchQuery.error}
                      />
                    ) : listQuery.isLoading ? (
                      <div className="space-y-3">
                        {[1, 2, 3].map((i) => (
                          <Skeleton key={i} className="h-28 w-full rounded-xl" />
                        ))}
                      </div>
                    ) : filteredItems.length === 0 ? (
                      <EmptyState
                        compact
                        icon={
                          searchText.trim() ? (
                            <Search className="size-6" />
                          ) : (
                            <Brain className="size-6" />
                          )
                        }
                        title={
                          searchText.trim()
                            ? '未找到匹配的记忆'
                            : effectiveState === 'pending_review'
                              ? '暂无待确认的记忆建议'
                              : '当前范围暂无记忆'
                        }
                        description={
                          searchText.trim()
                            ? '可调整关键词或切换「召回预览」测试语义召回'
                            : effectiveState === 'pending_review'
                              ? 'AI员工自动提炼或提议的新记忆会在此等待确认'
                              : canManage
                                ? '点击右上角新增记忆，或在对话中让 AI员工记住重要规则'
                                : '群主或管理员确认生效的协作群记忆会展示在这里'
                        }
                        action={
                          canManage &&
                          effectiveState === 'active' &&
                          !searchText.trim() && (
                            <Button
                              size="sm"
                              onClick={() =>
                                setFormState({
                                  mode: 'create',
                                  scope: resolvedScope.target,
                                  scopeLabel: resolvedScope.label,
                                  defaultKind: kindFilter === 'all' ? 'preference' : kindFilter,
                                })
                              }
                            >
                              <Plus className="size-4" />
                              新增记忆
                            </Button>
                          )
                        }
                      />
                    ) : (
                      <div className="space-y-3">
                        {filteredItems.map((item) => (
                          <MemoryItemCard
                            key={item.id}
                            item={item}
                            canManage={canManage}
                            actionPending={actionPending}
                            onTogglePin={() => handleTogglePin(item)}
                            onRevise={() =>
                              setFormState({
                                mode: 'revise',
                                item,
                                scopeLabel: resolvedScope.label,
                              })
                            }
                            onForget={() => handleForget(item)}
                            onApprove={() => handleApprove(item)}
                            onEditApprove={() =>
                              setFormState({
                                mode: 'review',
                                item,
                                scopeLabel: resolvedScope.label,
                              })
                            }
                            onReject={() => handleReject(item)}
                          />
                        ))}
                        <PaginationBar
                          current={page}
                          pageSize={PAGE_SIZE}
                          total={listQuery.data?.total ?? 0}
                          hideOnSinglePage
                          size="sm"
                          onChange={(nextPage) => setPage(nextPage)}
                          className="pt-2"
                        />
                      </div>
                    )}
                  </div>
                </>
              )}
            </div>
          </div>
        </DialogContent>
      </Dialog>

      <MemoryFormDialog state={formState} onClose={() => setFormState(null)} />
    </>
  );
}

interface ScopeNavRailProps {
  overview: MemoryOverview | undefined;
  loading: boolean;
  dimension: DimensionKey;
  onSelectDimension: (dimension: DimensionKey) => void;
  agentEntries: AgentScopeEntry[];
  activeAgentId: number | null;
  showAllAgents: boolean;
  hasMoreAgents: boolean;
  onToggleAllAgents: (next: boolean) => void;
  onSelectAgent: (agentId: number) => void;
  projectGroups: ProjectGroupEntry[];
  activeProjectId: string | null;
  onSelectProject: (projectId: string) => void;
  spaceEntries: MemoryScopeOverviewItem[];
  activeSpaceId: string | null;
  onSelectSpace: (spaceId: string) => void;
}

function ScopeNavRail({
  overview,
  loading,
  dimension,
  onSelectDimension,
  agentEntries,
  activeAgentId,
  showAllAgents,
  hasMoreAgents,
  onToggleAllAgents,
  onSelectAgent,
  projectGroups,
  activeProjectId,
  onSelectProject,
  spaceEntries,
  activeSpaceId,
  onSelectSpace,
}: ScopeNavRailProps) {
  const agentTotals = useMemo(() => {
    const items = overview?.agents ?? [];
    return {
      active: items.reduce((sum, cur) => sum + cur.active_count, 0),
      pending: items.reduce((sum, cur) => sum + cur.pending_review_count, 0),
    };
  }, [overview?.agents]);

  const projectTotals = useMemo(() => {
    return {
      active: projectGroups.reduce((sum, cur) => sum + cur.totalActive, 0),
      pending: projectGroups.reduce((sum, cur) => sum + cur.totalPending, 0),
    };
  }, [projectGroups]);

  const spaceTotals = useMemo(() => {
    return {
      active: spaceEntries.reduce((sum, cur) => sum + cur.active_count, 0),
      pending: spaceEntries.reduce((sum, cur) => sum + cur.pending_review_count, 0),
    };
  }, [spaceEntries]);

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
                  onClick={() => onToggleAllAgents(!showAllAgents)}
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
                      onClick={() => onSelectAgent(entry.agentId)}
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
                      onClick={() => onSelectProject(group.projectId)}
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
                    onClick={() => space.space_id && onSelectSpace(space.space_id)}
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
  leading: React.ReactNode;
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

function ScopeSettingsPopover({
  scope,
  canManage,
  settings,
  loading,
}: {
  scope: MemoryScopeTarget;
  canManage: boolean;
  settings: ReturnType<typeof useMemorySettings>['data'];
  loading: boolean;
}) {
  const refresh = useRefreshMemories();
  const { run, pending } = useAction(refresh);

  const patchSettings = (patch: Omit<MemorySettingsUpdateInput, 'scope'>, message: string) => {
    if (!canManage) return;
    void run(() => memoryApi.updateSettings({ scope, ...patch }), message);
  };

  const disabled = !canManage || pending || loading || !settings;

  return (
    <Popover>
      <PopoverTrigger render={<Button type="button" variant="outline" size="sm" />}>
        <SlidersHorizontal className="size-3.5" />
        策略设置
      </PopoverTrigger>
      <PopoverContent align="end" className="w-72 p-4">
        <div className="space-y-3.5">
          <div className="flex items-center justify-between gap-2">
            <span className="text-sm font-medium text-foreground">范围记忆策略</span>
            {!canManage && (
              <Badge variant="outline" className="text-muted-foreground">
                只读
              </Badge>
            )}
          </div>

          {loading || !settings ? (
            <div className="space-y-2.5">
              <Skeleton className="h-6 w-full" />
              <Skeleton className="h-6 w-full" />
              <Skeleton className="h-8 w-full" />
            </div>
          ) : (
            <div className="space-y-3">
              <div className="flex items-center justify-between gap-3">
                <Label htmlFor="memory-setting-enabled" className="cursor-pointer font-normal">
                  启用读取
                </Label>
                <Switch
                  id="memory-setting-enabled"
                  checked={settings.enabled}
                  disabled={disabled}
                  onCheckedChange={(checked) =>
                    patchSettings(
                      { enabled: checked },
                      checked ? '已启用记忆读取' : '已停用记忆读取',
                    )
                  }
                />
              </div>

              <div className="flex items-center justify-between gap-3">
                <Label htmlFor="memory-setting-extract" className="cursor-pointer font-normal">
                  {scope.kind === 'space' ? '后台自动提议' : '后台自动提炼'}
                </Label>
                <Switch
                  id="memory-setting-extract"
                  checked={settings.extraction_enabled}
                  disabled={disabled}
                  onCheckedChange={(checked) =>
                    patchSettings(
                      { extraction_enabled: checked },
                      checked ? '已开启后台自动提炼' : '已关闭后台自动提炼',
                    )
                  }
                />
              </div>

              <div className="flex items-center justify-between gap-3">
                <Label htmlFor="memory-setting-mode" className="font-normal">
                  学习策略
                </Label>
                <Select
                  value={settings.learning_mode}
                  items={LEARNING_MODE_OPTIONS}
                  disabled={disabled}
                  onValueChange={(next) => {
                    if (!next || next === settings.learning_mode) return;
                    patchSettings({ learning_mode: next as MemoryLearningMode }, '学习策略已更新');
                  }}
                >
                  <SelectTrigger id="memory-setting-mode" size="sm" className="w-28">
                    <SelectValue />
                  </SelectTrigger>
                  <SelectContent align="end">
                    {LEARNING_MODE_OPTIONS.map((option) => (
                      <SelectItem key={option.value} value={option.value}>
                        {option.label}
                      </SelectItem>
                    ))}
                  </SelectContent>
                </Select>
              </div>

              {scope.kind === 'project' && (
                <>
                  <Separator />
                  <div className="flex items-center justify-between gap-3">
                    <Label htmlFor="memory-setting-isolated" className="cursor-pointer font-normal">
                      仅限本项目（隔离个人记忆）
                    </Label>
                    <Switch
                      id="memory-setting-isolated"
                      checked={settings.project_mode === 'project_isolated'}
                      disabled={disabled}
                      onCheckedChange={(checked) =>
                        patchSettings(
                          { project_mode: checked ? 'project_isolated' : 'default' },
                          checked ? '已切换为仅限本项目记忆' : '已恢复继承个人记忆',
                        )
                      }
                    />
                  </div>
                </>
              )}
            </div>
          )}
        </div>
      </PopoverContent>
    </Popover>
  );
}

function RecallPreviewPanel({
  query,
  debouncedQuery,
  loading,
  result,
  error,
}: {
  query: string;
  debouncedQuery: string;
  loading: boolean;
  result: ReturnType<typeof useMemorySearch>['data'];
  error: Error | null;
}) {
  if (!query.trim()) {
    return (
      <EmptyState
        compact
        icon={<Sparkles className="size-6" />}
        title="召回预览模式"
        description="在上方输入一个问题，查看当前范围会命中的记忆条目、相关性得分与 Token 预算占用"
      />
    );
  }

  if (loading || query.trim() !== debouncedQuery) {
    return (
      <div className="flex items-center justify-center gap-2 py-12 text-sm text-muted-foreground">
        <LoaderCircle className="size-4 animate-spin motion-reduce:animate-pulse" />
        <span>正在计算召回结果...</span>
      </div>
    );
  }

  if (error) {
    return (
      <EmptyState
        compact
        icon={<AlertTriangle className="size-6" />}
        title="召回预览失败"
        description={error.message}
      />
    );
  }

  if (!result) return null;

  return (
    <div className="space-y-3">
      <div className="flex flex-wrap items-center justify-between gap-2 rounded-lg border border-border bg-[var(--nw-surface-muted)] px-3 py-2 text-xs">
        <div className="flex flex-wrap items-center gap-2">
          <Badge variant="secondary" className="tabular-nums">
            命中 {result.items.length} 条
          </Badge>
          <Badge variant="outline">
            {result.semantic_enabled ? '语义 + 词法融合' : '纯词法检索'}
          </Badge>
        </div>
        <span className="font-mono text-muted-foreground tabular-nums">
          预算占用 {result.used_tokens} / {result.budget_tokens} tokens
        </span>
      </div>

      {result.items.length === 0 ? (
        <EmptyState
          compact
          icon={<Search className="size-6" />}
          title="未命中可召回记忆"
          description="请尝试更具体的关键词，或确认当前范围已开启记忆读取"
        />
      ) : (
        <div className="space-y-3">
          {result.items.map((recall) => (
            <RecallResultCard key={recall.item.id} recall={recall} />
          ))}
        </div>
      )}
    </div>
  );
}

function RecallResultCard({ recall }: { recall: MemoryRecallItem }) {
  const { item } = recall;
  return (
    <article className="space-y-2 rounded-xl border border-border bg-card p-4">
      <div className="flex flex-wrap items-center justify-between gap-2">
        <div className="flex flex-wrap items-center gap-1.5">
          <Badge variant="outline" className={KIND_BADGE_CLASSES[item.kind]}>
            {KIND_LABELS[item.kind]}
          </Badge>
          {recall.pinned_resident && (
            <Badge
              variant="outline"
              className="border-[var(--nw-primary-border)] bg-[var(--nw-primary-subtle)] text-primary"
            >
              <Pin className="size-3" />
              常驻
            </Badge>
          )}
          <Badge variant="secondary">{ORIGIN_LABELS[item.origin]}</Badge>
        </div>
        <div className="flex flex-wrap items-center gap-1.5 font-mono text-xs text-muted-foreground tabular-nums">
          <span>融合 {recall.fused_score.toFixed(3)}</span>
          <span>·</span>
          <span>词法 {recall.lexical_score.toFixed(2)}</span>
          <span>·</span>
          <span>语义 {recall.semantic_score.toFixed(2)}</span>
        </div>
      </div>
      <div className="text-sm font-semibold text-foreground">{item.subject}</div>
      <p className="text-ui whitespace-pre-wrap text-foreground/90">{item.content}</p>
      {item.applies_when && (
        <div className="inline-flex items-center rounded-md bg-muted px-2 py-0.5 text-xs text-muted-foreground">
          适用条件：{item.applies_when}
        </div>
      )}
    </article>
  );
}

function MemoryItemCard({
  item,
  canManage,
  actionPending,
  onTogglePin,
  onRevise,
  onForget,
  onApprove,
  onEditApprove,
  onReject,
}: {
  item: MemoryItem;
  canManage: boolean;
  actionPending: boolean;
  onTogglePin: () => void;
  onRevise: () => void;
  onForget: () => void;
  onApprove: () => void;
  onEditApprove: () => void;
  onReject: () => void;
}) {
  const isPending = item.state === 'pending_review';
  const showNotRecallableWarning = item.state === 'active' && !item.recallable;

  return (
    <article className="space-y-2.5 rounded-xl border border-border bg-card p-4 transition-colors hover:border-[var(--nw-border-strong)]">
      <div className="flex flex-wrap items-center justify-between gap-2">
        <div className="flex flex-wrap items-center gap-1.5">
          <Badge variant="outline" className={KIND_BADGE_CLASSES[item.kind]}>
            {KIND_LABELS[item.kind]}
          </Badge>
          {item.pinned && (
            <Badge
              variant="outline"
              className="border-[var(--nw-primary-border)] bg-[var(--nw-primary-subtle)] text-primary"
            >
              <Pin className="size-3" />
              常驻
            </Badge>
          )}
          <Badge variant="secondary">{ORIGIN_LABELS[item.origin]}</Badge>
          {showNotRecallableWarning && (
            <Badge
              variant="outline"
              className="border-[var(--nw-warning-border)] bg-[var(--nw-warning-bg)] text-[var(--nw-warning-strong)]"
            >
              <AlertTriangle className="size-3" />
              来源已撤回，暂不召回
            </Badge>
          )}
        </div>
        <time
          dateTime={item.update_time}
          title={formatTime(item.update_time)}
          className="text-xs text-[var(--nw-text-tertiary)] tabular-nums"
        >
          {formatListTime(item.update_time)}
        </time>
      </div>

      <div className="space-y-1">
        <h4 className="text-sm font-semibold text-foreground">{item.subject}</h4>
        <p className="text-ui whitespace-pre-wrap text-foreground/90">{item.content}</p>
      </div>

      {(item.applies_when || (isPending && item.review_note)) && (
        <div className="flex flex-wrap items-center gap-2 text-xs text-muted-foreground">
          {item.applies_when && (
            <span className="inline-flex items-center rounded-md bg-muted px-2 py-0.5">
              适用条件：{item.applies_when}
            </span>
          )}
          {isPending && item.review_note && (
            <span className="inline-flex items-center rounded-md bg-[var(--nw-surface-muted)] px-2 py-0.5">
              说明：{item.review_note}
            </span>
          )}
        </div>
      )}

      {canManage && (
        <div className="flex flex-wrap items-center justify-end gap-1.5 border-t border-[var(--nw-border-subtle)] pt-2.5">
          {isPending ? (
            <>
              <Button
                type="button"
                size="xs"
                variant="ghost"
                disabled={actionPending}
                onClick={onReject}
              >
                <X className="size-3" />
                驳回
              </Button>
              <Button
                type="button"
                size="xs"
                variant="outline"
                disabled={actionPending}
                onClick={onEditApprove}
              >
                <Pencil className="size-3" />
                编辑后确认
              </Button>
              <Button
                type="button"
                size="xs"
                variant="default"
                disabled={actionPending}
                onClick={onApprove}
              >
                <Check className="size-3" />
                确认生效
              </Button>
            </>
          ) : (
            <>
              <Button
                type="button"
                size="xs"
                variant="ghost"
                disabled={actionPending}
                onClick={onTogglePin}
              >
                {item.pinned ? <PinOff className="size-3" /> : <Pin className="size-3" />}
                {item.pinned ? '取消置顶' : '置顶'}
              </Button>
              <Button
                type="button"
                size="xs"
                variant="ghost"
                disabled={actionPending}
                onClick={onRevise}
              >
                <Pencil className="size-3" />
                更正
              </Button>
              <Button
                type="button"
                size="xs"
                variant="ghost"
                disabled={actionPending}
                className="text-destructive hover:bg-[var(--nw-error-bg)] hover:text-destructive"
                onClick={onForget}
              >
                <Trash2 className="size-3" />
                遗忘
              </Button>
            </>
          )}
        </div>
      )}
    </article>
  );
}
