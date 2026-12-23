import {
  transition as motionTransition,
  toCssTiming,
  useShouldReduceMotion,
  useTempoTransition,
} from '@animate-ui/react/utils/motion';
import { useQueryClient } from '@tanstack/react-query';
import {
  Archive,
  ArrowLeft,
  Ellipsis,
  Folder,
  LoaderCircle,
  MessageSquare,
  Plus,
  ShieldAlert,
  SquarePen,
} from 'lucide-react';
import { startTransition, Suspense, useState } from 'react';
import { useLocation, useNavigate, useParams } from 'react-router';
import { useShallow } from 'zustand/react/shallow';
import type { Session } from '@/api/chat';
import type { Project } from '@/api/projects';
import type { Space } from '@/api/spaces';
import { EmptyState } from '@/components/EmptyState';
import { SearchInput } from '@/components/SearchInput';
import { SegmentedControl } from '@/components/SegmentedControl';
import { Button } from '@/components/ui/button';
import { ContextMenu, ContextMenuContent, ContextMenuTrigger } from '@/components/ui/context-menu';
import {
  DropdownMenu,
  DropdownMenuContent,
  DropdownMenuTrigger,
} from '@/components/ui/dropdown-menu';
import { Skeleton } from '@/components/ui/skeleton';
import { Tooltip, TooltipContent, TooltipTrigger } from '@/components/ui/tooltip';
import { useRunObservations } from '@/features/agent-runtime/runObserver';
import { isSystemWaitInterrupt } from '@/features/agent-runtime/subagentStatus';
import { ProjectSidebarSection } from '@/features/projects/ProjectSidebarSection';
import { spaceKeys } from '@/features/spaces/queries';
import { useChatLayout } from '@/layouts/chatLayoutContext';
import { cn } from '@/lib/utils';
import { matchesKeyword } from '@/utils/search';
import {
  ConversationContextItems,
  ConversationDropdownItems,
  useConversationMenu,
} from './conversationActions';
import { readSessionReply } from './liveRuns';
import { useConversations, useSession } from './queries';
import { preloadSpaces, SpaceList } from './spaceLazy';

const DAY = 24 * 60 * 60 * 1000;

function timeGroup(updateTime: string) {
  const startOfToday = new Date().setHours(0, 0, 0, 0);
  const time = new Date(updateTime).getTime();
  if (time >= startOfToday) return '今天';
  if (time >= startOfToday - 6 * DAY) return '近 7 天';
  return '更早';
}

export function ConversationList() {
  const navigate = useNavigate();
  const queryClient = useQueryClient();
  const { pathname } = useLocation();
  const isCollab = pathname === '/chat/spaces' || pathname.startsWith('/chat/spaces/');

  const [teamMounted, setTeamMounted] = useState(isCollab);
  const [personalKeyword, setPersonalKeyword] = useState('');
  const [spaceKeyword, setSpaceKeyword] = useState('');
  const [personalArchived, setPersonalArchived] = useState(false);
  const [spaceArchived, setSpaceArchived] = useState(false);
  const [createSpaceOpen, setCreateSpaceOpen] = useState(false);
  const [lastPersonalPath, setLastPersonalPath] = useState<string>(isCollab ? '/chat' : pathname);
  const [lastSpacePath, setLastSpacePath] = useState<string | undefined>(
    isCollab && pathname !== '/chat/spaces' ? pathname : undefined,
  );

  if (isCollab && !teamMounted) {
    setTeamMounted(true);
  }
  if (!isCollab && pathname !== lastPersonalPath) {
    setLastPersonalPath(pathname);
  }
  if (isCollab && pathname !== '/chat/spaces' && pathname !== lastSpacePath) {
    setLastSpacePath(pathname);
  }

  const reduce = useShouldReduceMotion();
  const trackTiming = toCssTiming(useTempoTransition(motionTransition.collapse));

  const scope = isCollab ? 'team' : 'personal';
  const activeArchived = isCollab ? spaceArchived : personalArchived;

  const handleScopeChange = (next: 'personal' | 'team') => {
    if (next === scope) return;
    if (next === 'team') {
      preloadSpaces();
      setTeamMounted(true);
      const firstSpaceId = queryClient.getQueryData<Space[]>(spaceKeys.list(false))?.[0]?.id;
      const target =
        lastSpacePath ?? (firstSpaceId ? `/chat/spaces/${firstSpaceId}` : '/chat/spaces');
      startTransition(() => {
        void navigate(target);
      });
      return;
    }
    startTransition(() => {
      void navigate(lastPersonalPath || '/chat');
    });
  };

  return (
    <aside className="flex h-full flex-col gap-3 border-r border-border bg-[var(--nw-surface-muted)] p-3">
      <div className="flex items-center gap-2">
        <SearchInput
          value={isCollab ? spaceKeyword : personalKeyword}
          onChange={isCollab ? setSpaceKeyword : setPersonalKeyword}
          placeholder={isCollab ? '搜索协作群' : '搜索对话'}
          className="flex-1"
        />
        <Tooltip>
          <TooltipTrigger
            render={
              <Button
                type="button"
                variant="outline"
                size="icon"
                onClick={() => {
                  if (isCollab) {
                    setTeamMounted(true);
                    setCreateSpaceOpen(true);
                  } else {
                    void navigate('/chat');
                  }
                }}
                aria-label={isCollab ? '新建协作群' : '新建对话'}
                className="shrink-0 border-[var(--nw-primary-border)] bg-[var(--nw-primary-subtle)] text-[var(--nw-type-accent)] hover:bg-[var(--nw-primary-subtle)]/80 hover:text-[var(--nw-type-accent)]"
              />
            }
          >
            {isCollab ? <Plus className="size-4" /> : <SquarePen className="size-4" />}
          </TooltipTrigger>
          <TooltipContent side="bottom">{isCollab ? '新建协作群' : '新建对话'}</TooltipContent>
        </Tooltip>
      </div>

      {activeArchived ? (
        <Button
          type="button"
          variant="ghost"
          size="sm"
          onClick={() => (isCollab ? setSpaceArchived(false) : setPersonalArchived(false))}
          className="justify-start gap-2 px-2 text-muted-foreground hover:text-foreground"
        >
          <ArrowLeft className="size-4" />
          {isCollab ? '已归档协作群' : '已归档对话'}
        </Button>
      ) : (
        <div onPointerEnter={preloadSpaces} onFocus={preloadSpaces}>
          <SegmentedControl
            block
            size="sm"
            value={scope}
            aria-label="对话范围"
            onChange={handleScopeChange}
            options={[
              { value: 'personal', label: '个人' },
              { value: 'team', label: '协作' },
            ]}
          />
        </div>
      )}

      {/* 双列表保活 + 原生 CSS 横向轨道滑切：来回切换保留滚动位置与展开态，回到个人时彻底退出合成层 */}
      <div className="relative min-h-0 flex-1 overflow-hidden">
        <div
          style={{
            transform: isCollab ? 'translateX(-50%)' : 'none',
            transitionProperty: reduce ? 'none' : 'transform',
            transitionDuration: reduce ? '0ms' : `${trackTiming.duration}ms`,
            transitionTimingFunction: trackTiming.easing,
          }}
          className="flex h-full w-[200%]"
        >
          <div
            aria-hidden={isCollab || undefined}
            inert={isCollab || undefined}
            className="flex h-full min-h-0 w-1/2 shrink-0 flex-col gap-3"
          >
            <PersonalConversationPane
              keyword={personalKeyword}
              archived={personalArchived}
              onOpenArchived={() => setPersonalArchived(true)}
            />
          </div>

          <div
            aria-hidden={!isCollab || undefined}
            inert={!isCollab || undefined}
            className="flex h-full min-h-0 w-1/2 shrink-0 flex-col gap-3"
          >
            {teamMounted && (
              <Suspense
                fallback={
                  <div className="flex flex-col gap-2 px-1 py-2">
                    {Array.from({ length: 5 }, (_, i) => (
                      <Skeleton key={i} className="h-14 w-full rounded-md" />
                    ))}
                  </div>
                }
              >
                <SpaceList
                  keyword={spaceKeyword}
                  archived={spaceArchived}
                  onOpenArchived={() => setSpaceArchived(true)}
                  createOpen={createSpaceOpen}
                  onCreateOpenChange={setCreateSpaceOpen}
                />
              </Suspense>
            )}
          </div>
        </div>
      </div>
    </aside>
  );
}

function PersonalConversationPane({
  keyword,
  archived,
  onOpenArchived,
}: {
  keyword: string;
  archived: boolean;
  onOpenArchived: () => void;
}) {
  const navigate = useNavigate();
  const { sessionId } = useParams();
  const { openProjectDrawer, requestDeleteProject } = useChatLayout();

  const isSearching = Boolean(keyword.trim());
  const listScope = !archived && !isSearching ? 'unassigned' : 'all';
  const { data = [], isPending } = useConversations(archived, listScope);
  const currentSession = useSession(sessionId).data;
  const menuFor = useConversationMenu();

  const visible = data.filter((session) =>
    matchesKeyword(keyword, session.title, session.project_name ?? ''),
  );
  const open = (session: Session) => navigate(`/chat/${session.id}`);

  const groups: { label: string; items: Session[] }[] = [];
  for (const session of visible) {
    const label = archived ? '已归档' : timeGroup(session.updated_at);
    const existing = groups.find((g) => g.label === label);
    if (existing) existing.items.push(session);
    else groups.push({ label, items: [session] });
  }

  const openCreateProject = () => openProjectDrawer();

  const openEditProject = (project: Project, tab: 'config' | 'files' = 'config') =>
    openProjectDrawer({ projectId: project.id, initialTab: tab });

  const handleDeleteProject = (project: Project) =>
    requestDeleteProject(project, (deletedSessions) => {
      if (deletedSessions && currentSession?.project_id === project.id) {
        void navigate('/chat');
      }
    });

  const renderSessionRow = (session: Session, showProjectTag = false) => {
    const active = session.id === sessionId;
    const menuItems = menuFor(session);

    return (
      <ContextMenu key={session.id}>
        <ContextMenuTrigger
          render={
            <div
              className={cn(
                'group relative flex items-center gap-1 rounded-md transition-colors',
                active
                  ? 'bg-[var(--nw-nav-active-bg)] text-[var(--nw-type-accent)]'
                  : 'text-foreground hover:bg-accent/80',
              )}
            />
          }
        >
          <button
            type="button"
            title={session.title}
            onClick={() => open(session)}
            className={cn(
              'flex min-w-0 flex-1 cursor-pointer items-center gap-2 rounded-md py-2 pr-8 pl-2 text-left text-sm outline-none focus-visible:ring-2 focus-visible:ring-ring',
              active ? 'font-medium text-[var(--nw-type-accent)]' : 'font-normal',
            )}
          >
            <ConversationIcon sessionId={session.id} />
            <span className="min-w-0 flex-1">
              <span className="block truncate">{session.title}</span>
              {showProjectTag && session.project_name && (
                <span className="mt-0.5 flex items-center gap-1 truncate text-xs font-normal text-[var(--nw-text-tertiary)]">
                  <Folder className="size-3 shrink-0" />
                  <span className="truncate">{session.project_name}</span>
                </span>
              )}
            </span>
          </button>

          <DropdownMenu>
            <DropdownMenuTrigger
              render={
                <Button
                  type="button"
                  variant="ghost"
                  size="icon-xs"
                  aria-label={`${session.title} 更多操作`}
                  className="absolute right-1.5 opacity-0 transition-opacity group-focus-within:opacity-100 group-hover:opacity-100 data-popup-open:opacity-100"
                />
              }
            >
              <Ellipsis className="size-3.5" />
            </DropdownMenuTrigger>
            <DropdownMenuContent align="end">
              <ConversationDropdownItems items={menuItems} />
            </DropdownMenuContent>
          </DropdownMenu>
        </ContextMenuTrigger>
        <ContextMenuContent>
          <ConversationContextItems items={menuItems} />
        </ContextMenuContent>
      </ContextMenu>
    );
  };

  return (
    <>
      <div className="min-h-0 flex-1 overflow-y-auto">
        <div className="flex flex-col gap-3">
          {!archived && !isSearching && (
            <ProjectSidebarSection
              activeProjectId={currentSession?.project_id}
              onCreateProject={openCreateProject}
              onEditProject={openEditProject}
              onDeleteProject={handleDeleteProject}
              onNewChatInProject={(project) =>
                void navigate(`/chat?project=${encodeURIComponent(project.id)}`)
              }
              renderSessionRow={(session) => renderSessionRow(session, false)}
            />
          )}

          {isPending ? (
            <div className="flex flex-col gap-2 px-1 py-2">
              {Array.from({ length: 6 }, (_, i) => (
                <Skeleton key={i} className="h-9 w-full rounded-md" />
              ))}
            </div>
          ) : groups.length > 0 ? (
            <div className="flex flex-col gap-3">
              {groups.map((group) => (
                <section key={group.label} className="flex flex-col gap-1">
                  <div className="px-2 py-1 text-xs font-medium text-[var(--nw-text-tertiary)]">
                    {group.label}
                  </div>
                  {group.items.map((session) => renderSessionRow(session, archived || isSearching))}
                </section>
              ))}
            </div>
          ) : (
            <EmptyState
              compact
              description={
                isSearching
                  ? '没有匹配的对话'
                  : archived
                    ? '没有已归档的对话'
                    : '默认工作区暂无对话'
              }
            />
          )}
        </div>
      </div>

      {!archived && (
        <Button
          type="button"
          variant="ghost"
          size="sm"
          onClick={onOpenArchived}
          className="justify-start gap-2 px-2 text-muted-foreground hover:text-foreground"
        >
          <Archive className="size-3.5" />
          已归档对话
        </Button>
      )}
    </>
  );
}

/** 对话图标：回答进行中显示加载圈，等待审批显示提醒，其余显示对话图标。 */
function ConversationIcon({ sessionId }: { sessionId: string }) {
  const { state, interruptKind } = useRunObservations(
    useShallow((s) => {
      const reply = readSessionReply(s, sessionId);
      return { state: reply?.state, interruptKind: reply?.interruptKind };
    }),
  );
  if (state === 'interrupted' && !isSystemWaitInterrupt(state, interruptKind)) {
    return (
      <ShieldAlert className="size-4 shrink-0 text-[var(--nw-warning)]" aria-label="等待你的确认" />
    );
  }
  if (state) {
    return (
      <LoaderCircle
        className="size-4 shrink-0 animate-spin text-primary motion-reduce:animate-pulse"
        aria-label="正在回答"
      />
    );
  }
  return <MessageSquare className="size-4 shrink-0 text-muted-foreground" />;
}
