import { Highlight, HighlightItem } from '@animate-ui/react/primitives/effects/highlight';
import {
  Archive,
  ArrowLeft,
  Ellipsis,
  Folder,
  LoaderCircle,
  MessageSquare,
  ShieldAlert,
  SquarePen,
} from 'lucide-react';
import { Fragment, useState } from 'react';
import { useLocation, useNavigate, useParams } from 'react-router';
import type { Session } from '@/api/chat';
import type { Project } from '@/api/projects';
import { EmptyState } from '@/components/EmptyState';
import { SearchInput } from '@/components/SearchInput';
import { SegmentedControl } from '@/components/SegmentedControl';
import { Button } from '@/components/ui/button';
import {
  ContextMenu,
  ContextMenuContent,
  ContextMenuItem,
  ContextMenuSeparator,
  ContextMenuSub,
  ContextMenuSubContent,
  ContextMenuSubTrigger,
  ContextMenuTrigger,
} from '@/components/ui/context-menu';
import {
  DropdownMenu,
  DropdownMenuContent,
  DropdownMenuItem,
  DropdownMenuSeparator,
  DropdownMenuSub,
  DropdownMenuSubContent,
  DropdownMenuSubTrigger,
  DropdownMenuTrigger,
} from '@/components/ui/dropdown-menu';
import { Tooltip, TooltipContent, TooltipTrigger } from '@/components/ui/tooltip';
import { Skeleton } from '@/components/ui/skeleton';
import { cn } from '@/lib/utils';
import { matchesKeyword } from '@/utils/search';
import { SpaceList } from './collab/SpaceList';
import { useConversationMenu, type ConversationMenuItem } from './conversationActions';
import { useLiveRuns } from './liveRuns';
import { isSystemWaitInterrupt } from './subagentStatus';
import { DeleteProjectDialog } from './projects/DeleteProjectDialog';
import { ProjectDrawer } from './projects/ProjectDrawer';
import { ProjectSidebarSection } from './projects/ProjectSidebarSection';
import { useConversations, useSession } from './queries';

const DAY = 24 * 60 * 60 * 1000;

function timeGroup(updateTime: string) {
  const startOfToday = new Date().setHours(0, 0, 0, 0);
  const time = new Date(updateTime).getTime();
  if (time >= startOfToday) return '今天';
  if (time >= startOfToday - 6 * DAY) return '近 7 天';
  return '更早';
}

export function ConversationList() {
  const { pathname } = useLocation();
  if (pathname === '/chat/spaces' || pathname.startsWith('/chat/spaces/')) {
    return <SpaceList />;
  }
  return <PersonalConversationList />;
}

function PersonalConversationList() {
  const navigate = useNavigate();
  const { sessionId } = useParams();
  const [archived, setArchived] = useState(false);
  const [keyword, setKeyword] = useState('');

  const [projectDrawerOpen, setProjectDrawerOpen] = useState(false);
  const [projectDrawerId, setProjectDrawerId] = useState<string | undefined>();
  const [projectDrawerTab, setProjectDrawerTab] = useState<'config' | 'files'>('config');
  const [projectDrawerKey, setProjectDrawerKey] = useState(0);
  const [deletingProject, setDeletingProject] = useState<Project | null>(null);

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

  const openCreateProject = () => {
    setProjectDrawerId(undefined);
    setProjectDrawerTab('config');
    setProjectDrawerKey((k) => k + 1);
    setProjectDrawerOpen(true);
  };

  const openEditProject = (project: Project, tab: 'config' | 'files' = 'config') => {
    setProjectDrawerId(project.id);
    setProjectDrawerTab(tab);
    setProjectDrawerKey((k) => k + 1);
    setProjectDrawerOpen(true);
  };

  const renderSessionRow = (session: Session, showProjectTag = false) => {
    const active = session.id === sessionId;
    const menuItems = menuFor(session);

    return (
      <ContextMenu key={session.id}>
        <HighlightItem value={session.id}>
          <ContextMenuTrigger
            render={
              <div
                className={cn(
                  'group relative flex items-center gap-1 rounded-md transition-colors',
                  active
                    ? 'bg-[var(--nw-nav-active-bg)] text-[var(--nw-type-accent)]'
                    : 'text-foreground',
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
                <DropdownMenuItems items={menuItems} />
              </DropdownMenuContent>
            </DropdownMenu>
          </ContextMenuTrigger>
        </HighlightItem>
        <ContextMenuContent>
          <ContextMenuItems items={menuItems} />
        </ContextMenuContent>
      </ContextMenu>
    );
  };

  return (
    <aside className="flex h-full flex-col gap-3 border-r border-border bg-[var(--nw-surface-muted)] p-3">
      <div className="flex items-center gap-2">
        <SearchInput
          value={keyword}
          onChange={setKeyword}
          placeholder="搜索对话"
          className="flex-1"
        />
        <Tooltip>
          <TooltipTrigger
            render={
              <Button
                type="button"
                variant="outline"
                size="icon"
                onClick={() => navigate('/chat')}
                aria-label="新建对话"
                className="shrink-0 border-[var(--nw-primary-border)] bg-[var(--nw-primary-subtle)] text-[var(--nw-type-accent)] hover:bg-[var(--nw-primary-subtle)]/80 hover:text-[var(--nw-type-accent)]"
              />
            }
          >
            <SquarePen className="size-4" />
          </TooltipTrigger>
          <TooltipContent side="bottom">新建对话</TooltipContent>
        </Tooltip>
      </div>

      {archived ? (
        <Button
          type="button"
          variant="ghost"
          size="sm"
          onClick={() => setArchived(false)}
          className="justify-start gap-2 px-2 text-muted-foreground hover:text-foreground"
        >
          <ArrowLeft className="size-4" />
          已归档对话
        </Button>
      ) : (
        <SegmentedControl
          block
          size="sm"
          value="personal"
          aria-label="对话范围"
          onChange={(next) => next === 'team' && void navigate('/chat/spaces')}
          options={[
            { value: 'personal', label: '个人' },
            { value: 'team', label: '协作' },
          ]}
        />
      )}

      <div className="min-h-0 flex-1 overflow-y-auto">
        <div className="flex flex-col gap-3">
          {!archived && !isSearching && (
            <ProjectSidebarSection
              activeProjectId={currentSession?.project_id}
              onCreateProject={openCreateProject}
              onEditProject={openEditProject}
              onDeleteProject={setDeletingProject}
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
            <Highlight
              mode="parent"
              hover
              click={false}
              controlledItems
              exitDelay={0}
              className="rounded-lg bg-accent"
            >
              <div className="flex flex-col gap-3">
                {groups.map((group) => (
                  <section key={group.label} className="flex flex-col gap-1">
                    <div className="px-2 py-1 text-xs font-medium text-[var(--nw-text-tertiary)]">
                      {group.label}
                    </div>
                    {group.items.map((session) =>
                      renderSessionRow(session, archived || isSearching),
                    )}
                  </section>
                ))}
              </div>
            </Highlight>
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
          onClick={() => setArchived(true)}
          className="justify-start gap-2 px-2 text-muted-foreground hover:text-foreground"
        >
          <Archive className="size-3.5" />
          已归档对话
        </Button>
      )}

      <ProjectDrawer
        open={projectDrawerOpen}
        projectId={projectDrawerId}
        initialTab={projectDrawerTab}
        sessionKey={projectDrawerKey}
        onOpenChange={setProjectDrawerOpen}
        onRequestDelete={setDeletingProject}
      />

      <DeleteProjectDialog
        project={deletingProject}
        onClose={() => setDeletingProject(null)}
        onDeleted={(project, deletedSessions) => {
          if (deletedSessions && currentSession?.project_id === project.id) {
            void navigate('/chat');
          }
        }}
      />
    </aside>
  );
}

function DropdownMenuItems({ items }: { items: ConversationMenuItem[] }) {
  return (
    <>
      {items.map((m, idx) => (
        <Fragment key={m.key}>
          {m.destructive && idx > 0 && <DropdownMenuSeparator />}
          {m.children ? (
            <DropdownMenuSub>
              <DropdownMenuSubTrigger>{m.label}</DropdownMenuSubTrigger>
              <DropdownMenuSubContent className="max-h-64 w-52">
                {m.children.map((child) => (
                  <DropdownMenuItem
                    key={child.key}
                    disabled={child.disabled}
                    variant={child.destructive ? 'destructive' : 'default'}
                    onClick={child.onSelect}
                  >
                    <span className="truncate">{child.label}</span>
                  </DropdownMenuItem>
                ))}
              </DropdownMenuSubContent>
            </DropdownMenuSub>
          ) : (
            <DropdownMenuItem
              disabled={m.disabled}
              variant={m.destructive ? 'destructive' : 'default'}
              onClick={m.onSelect}
            >
              {m.label}
            </DropdownMenuItem>
          )}
        </Fragment>
      ))}
    </>
  );
}

function ContextMenuItems({ items }: { items: ConversationMenuItem[] }) {
  return (
    <>
      {items.map((m, idx) => (
        <Fragment key={m.key}>
          {m.destructive && idx > 0 && <ContextMenuSeparator />}
          {m.children ? (
            <ContextMenuSub>
              <ContextMenuSubTrigger>{m.label}</ContextMenuSubTrigger>
              <ContextMenuSubContent className="max-h-64 w-52">
                {m.children.map((child) => (
                  <ContextMenuItem
                    key={child.key}
                    disabled={child.disabled}
                    variant={child.destructive ? 'destructive' : 'default'}
                    onClick={child.onSelect}
                  >
                    <span className="truncate">{child.label}</span>
                  </ContextMenuItem>
                ))}
              </ContextMenuSubContent>
            </ContextMenuSub>
          ) : (
            <ContextMenuItem
              disabled={m.disabled}
              variant={m.destructive ? 'destructive' : 'default'}
              onClick={m.onSelect}
            >
              {m.label}
            </ContextMenuItem>
          )}
        </Fragment>
      ))}
    </>
  );
}

/** 对话图标：回答进行中显示加载圈，等待审批显示提醒，其余显示对话图标。 */
function ConversationIcon({ sessionId }: { sessionId: string }) {
  const state = useLiveRuns((s) => s.runs[sessionId]?.state);
  const interruptKind = useLiveRuns((s) => s.runs[sessionId]?.interruptKind);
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
