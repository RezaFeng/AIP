import { Highlight } from '@animate-ui/react/primitives/effects/highlight';
import {
  Archive,
  ChevronDown,
  ChevronRight,
  Ellipsis,
  Folder,
  FolderOpen,
  Pin,
  Plus,
  Settings2,
  SquarePen,
} from 'lucide-react';
import { useState, type ReactNode } from 'react';
import type { Session } from '@/api/chat';
import { projectApi, type Project } from '@/api/projects';
import { Button } from '@/components/ui/button';
import {
  ContextMenu,
  ContextMenuContent,
  ContextMenuItem,
  ContextMenuSeparator,
  ContextMenuTrigger,
} from '@/components/ui/context-menu';
import {
  DropdownMenu,
  DropdownMenuContent,
  DropdownMenuItem,
  DropdownMenuSeparator,
  DropdownMenuTrigger,
} from '@/components/ui/dropdown-menu';
import { Skeleton } from '@/components/ui/skeleton';
import { Tooltip, TooltipContent, TooltipTrigger } from '@/components/ui/tooltip';
import { useAction } from '@/hooks/useAction';
import { cn } from '@/lib/utils';
import { useProjectCache, useProjects, useProjectSessions } from './queries';

interface Props {
  activeProjectId?: string | null;
  onCreateProject: () => void;
  onEditProject: (project: Project, tab?: 'config' | 'files') => void;
  onDeleteProject: (project: Project) => void;
  onNewChatInProject: (project: Project) => void;
  renderSessionRow: (session: Session) => ReactNode;
}

export function ProjectSidebarSection({
  activeProjectId,
  onCreateProject,
  onEditProject,
  onDeleteProject,
  onNewChatInProject,
  renderSessionRow,
}: Props) {
  const [sectionOpen, setSectionOpen] = useState(true);
  const [showArchived, setShowArchived] = useState(false);
  const [expandedIds, setExpandedIds] = useState<string[]>(() =>
    activeProjectId ? [activeProjectId] : [],
  );
  const [lastActiveProjectId, setLastActiveProjectId] = useState<string | null | undefined>(
    activeProjectId,
  );

  const activeProjectsQuery = useProjects(false);
  const archivedProjectsQuery = useProjects(true, showArchived);
  const cache = useProjectCache();
  const { run } = useAction(cache.refreshAll);

  const projects = activeProjectsQuery.data ?? [];
  const archivedProjects = archivedProjectsQuery.data ?? [];

  if (activeProjectId !== lastActiveProjectId) {
    setLastActiveProjectId(activeProjectId);
    if (activeProjectId && !expandedIds.includes(activeProjectId)) {
      setExpandedIds([...expandedIds, activeProjectId]);
    }
  }

  const toggleExpand = (id: string) => {
    setExpandedIds((prev) => (prev.includes(id) ? prev.filter((x) => x !== id) : [...prev, id]));
  };

  const togglePin = (project: Project) =>
    void run(
      () => projectApi.update(project, { pinned: !project.pinned }),
      project.pinned ? '已取消置顶' : '已置顶项目',
    );

  const toggleArchive = (project: Project) =>
    void run(
      () => projectApi.update(project, { archived: !project.archived }),
      project.archived ? '已取消归档' : '项目已归档',
    );

  return (
    <section className="flex flex-col gap-1">
      <div className="flex items-center justify-between px-2 py-0.5">
        <button
          type="button"
          onClick={() => setSectionOpen((v) => !v)}
          className="inline-flex cursor-pointer items-center gap-1 text-xs font-medium text-[var(--nw-text-tertiary)] transition-colors hover:text-foreground"
        >
          {sectionOpen ? (
            <ChevronDown className="size-3.5" />
          ) : (
            <ChevronRight className="size-3.5" />
          )}
          <span>项目</span>
        </button>

        <div className="flex items-center gap-0.5">
          <Tooltip>
            <TooltipTrigger
              render={
                <Button
                  type="button"
                  variant="ghost"
                  size="icon-xs"
                  aria-label={showArchived ? '隐藏已归档项目' : '查看已归档项目'}
                  className={cn(
                    'text-muted-foreground hover:text-foreground',
                    showArchived && 'text-primary',
                  )}
                  onClick={() => setShowArchived((v) => !v)}
                />
              }
            >
              <Archive className="size-3.5" />
            </TooltipTrigger>
            <TooltipContent>{showArchived ? '隐藏已归档项目' : '查看已归档项目'}</TooltipContent>
          </Tooltip>

          <Tooltip>
            <TooltipTrigger
              render={
                <Button
                  type="button"
                  variant="ghost"
                  size="icon-xs"
                  aria-label="新建项目"
                  className="text-muted-foreground hover:text-foreground"
                  onClick={onCreateProject}
                />
              }
            >
              <Plus className="size-3.5" />
            </TooltipTrigger>
            <TooltipContent>新建项目</TooltipContent>
          </Tooltip>
        </div>
      </div>

      {sectionOpen && (
        <div className="flex flex-col gap-0.5">
          {activeProjectsQuery.isPending ? (
            <div className="flex flex-col gap-1.5 px-1 py-1">
              <Skeleton className="h-8 w-full rounded-md" />
              <Skeleton className="h-8 w-full rounded-md" />
            </div>
          ) : projects.length === 0 ? (
            <button
              type="button"
              onClick={onCreateProject}
              className="flex cursor-pointer items-center gap-2 rounded-md px-2 py-1.5 text-xs text-muted-foreground transition-colors hover:bg-accent hover:text-foreground"
            >
              <Plus className="size-3.5" />
              <span>新建个人项目</span>
            </button>
          ) : (
            projects.map((project) => (
              <ProjectFolderItem
                key={project.id}
                project={project}
                expanded={expandedIds.includes(project.id)}
                onToggle={() => toggleExpand(project.id)}
                onNewChat={() => onNewChatInProject(project)}
                onEdit={(tab) => onEditProject(project, tab)}
                onTogglePin={() => togglePin(project)}
                onToggleArchive={() => toggleArchive(project)}
                onDelete={() => onDeleteProject(project)}
                renderSessionRow={renderSessionRow}
              />
            ))
          )}

          {showArchived && archivedProjects.length > 0 && (
            <div className="mt-1 flex flex-col gap-0.5 border-t border-border/60 pt-1.5">
              <div className="px-2 py-0.5 text-xs text-[var(--nw-text-tertiary)]">已归档项目</div>
              {archivedProjects.map((project) => (
                <ProjectFolderItem
                  key={project.id}
                  project={project}
                  expanded={expandedIds.includes(project.id)}
                  onToggle={() => toggleExpand(project.id)}
                  onNewChat={() => onNewChatInProject(project)}
                  onEdit={(tab) => onEditProject(project, tab)}
                  onTogglePin={() => togglePin(project)}
                  onToggleArchive={() => toggleArchive(project)}
                  onDelete={() => onDeleteProject(project)}
                  renderSessionRow={renderSessionRow}
                />
              ))}
            </div>
          )}
        </div>
      )}
    </section>
  );
}

function ProjectFolderItem({
  project,
  expanded,
  onToggle,
  onNewChat,
  onEdit,
  onTogglePin,
  onToggleArchive,
  onDelete,
  renderSessionRow,
}: {
  project: Project;
  expanded: boolean;
  onToggle: () => void;
  onNewChat: () => void;
  onEdit: (tab?: 'config' | 'files') => void;
  onTogglePin: () => void;
  onToggleArchive: () => void;
  onDelete: () => void;
  renderSessionRow: (session: Session) => ReactNode;
}) {
  const sessionsQuery = useProjectSessions(project.id, false, expanded);
  const sessions = sessionsQuery.data ?? [];

  const renderMenuItems = (Item: typeof DropdownMenuItem, Sep: typeof DropdownMenuSeparator) => (
    <>
      {!project.archived && (
        <Item onClick={onNewChat}>
          <SquarePen className="size-4" />
          新建项目内对话
        </Item>
      )}
      <Item onClick={() => onEdit('config')}>
        <Settings2 className="size-4" />
        项目设置
      </Item>
      <Item onClick={() => onEdit('files')}>
        <FolderOpen className="size-4" />
        共享文件（{project.file_count ?? 0}）
      </Item>
      <Sep />
      <Item onClick={onTogglePin}>
        <Pin className="size-4" />
        {project.pinned ? '取消置顶' : '置顶'}
      </Item>
      <Item onClick={onToggleArchive}>
        <Archive className="size-4" />
        {project.archived ? '取消归档' : '归档'}
      </Item>
      <Sep />
      <Item variant="destructive" onClick={onDelete}>
        删除项目
      </Item>
    </>
  );

  return (
    <div className="flex flex-col">
      <ContextMenu>
        <ContextMenuTrigger
          render={
            <div
              className={cn(
                'group relative flex items-center gap-1 rounded-md transition-colors hover:bg-accent',
                project.archived && 'opacity-70',
              )}
            />
          }
        >
          <button
            type="button"
            title={project.name}
            onClick={onToggle}
            className="flex min-w-0 flex-1 cursor-pointer items-center gap-1.5 rounded-md py-1.5 pr-8 pl-2 text-left text-sm font-medium text-foreground outline-none focus-visible:ring-2 focus-visible:ring-ring"
          >
            {expanded ? (
              <FolderOpen className="size-4 shrink-0 text-primary" />
            ) : (
              <Folder className="size-4 shrink-0 text-[var(--nw-folder)]" />
            )}
            <span className="min-w-0 flex-1 truncate">{project.name}</span>
            {project.pinned && <Pin className="size-3 shrink-0 text-muted-foreground" />}
            {(project.session_count ?? 0) > 0 && (
              <span className="shrink-0 text-xs font-normal text-[var(--nw-text-tertiary)] tabular-nums">
                {project.session_count}
              </span>
            )}
          </button>

          <DropdownMenu>
            <DropdownMenuTrigger
              render={
                <Button
                  type="button"
                  variant="ghost"
                  size="icon-xs"
                  aria-label={`${project.name} 更多操作`}
                  className="absolute right-1 opacity-0 transition-opacity group-focus-within:opacity-100 group-hover:opacity-100 data-popup-open:opacity-100"
                />
              }
            >
              <Ellipsis className="size-3.5" />
            </DropdownMenuTrigger>
            <DropdownMenuContent align="end">
              {renderMenuItems(DropdownMenuItem, DropdownMenuSeparator)}
            </DropdownMenuContent>
          </DropdownMenu>
        </ContextMenuTrigger>
        <ContextMenuContent>
          {renderMenuItems(ContextMenuItem, ContextMenuSeparator)}
        </ContextMenuContent>
      </ContextMenu>

      {expanded && (
        <div className="mt-0.5 ml-3 flex flex-col gap-0.5 border-l border-border/80 pl-2">
          <div className="flex items-center gap-1 px-1 py-0.5">
            <button
              type="button"
              onClick={() => onEdit('config')}
              className="inline-flex cursor-pointer items-center gap-1 rounded px-1.5 py-0.5 text-xs text-muted-foreground transition-colors hover:bg-accent hover:text-foreground"
            >
              <Settings2 className="size-3" />
              <span>
                设置{(project.file_count ?? 0) > 0 ? ` · ${project.file_count} 文件` : ''}
              </span>
            </button>
            {!project.archived && (
              <button
                type="button"
                onClick={onNewChat}
                className="inline-flex cursor-pointer items-center gap-1 rounded px-1.5 py-0.5 text-xs text-primary transition-colors hover:bg-[var(--nw-primary-subtle)]"
              >
                <Plus className="size-3" />
                <span>新对话</span>
              </button>
            )}
          </div>

          {sessionsQuery.isPending ? (
            <div className="flex flex-col gap-1 px-1 py-1">
              <Skeleton className="h-7 w-full rounded-md" />
              <Skeleton className="h-7 w-4/5 rounded-md" />
            </div>
          ) : sessions.length === 0 ? (
            <div className="px-2 py-1 text-xs text-[var(--nw-text-tertiary)]">暂无对话</div>
          ) : (
            <Highlight
              mode="parent"
              hover
              click={false}
              controlledItems
              exitDelay={0}
              className="rounded-md bg-accent"
            >
              <div className="flex flex-col gap-0.5">
                {sessions.map((session) => renderSessionRow(session))}
              </div>
            </Highlight>
          )}
        </div>
      )}
    </div>
  );
}
