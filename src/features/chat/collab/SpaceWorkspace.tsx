import { Bot, FolderOpen, LoaderCircle, PanelRightClose, Timer, Users, X } from 'lucide-react';
import { lazy, Suspense, useCallback, useEffect, useState, type ReactNode } from 'react';
import type { FileRef } from '@/api/chat';
import { FileTypeIcon } from '@/components/fileType';
import { Button } from '@/components/ui/button';
import { Tooltip, TooltipContent, TooltipTrigger } from '@/components/ui/tooltip';
import { cn } from '@/lib/utils';
import { TONE_DOT_CLASS, type SubagentTone } from '../subagentStatus';

const loadPreview = () => import('../FilePreview');
const FilePreview = lazy(() => loadPreview().then((m) => ({ default: m.FilePreview })));

export type SpaceRootTab = 'tasks' | 'files' | 'automations' | 'members';

const FILE_PREFIX = 'file:';
const TASK_PREFIX = 'task:';
const AGENT_PREFIX = 'agent:';
const AUTO_PREFIX = 'automation:';

export type SpaceDynamicTab =
  | { kind: 'file'; key: string; file: FileRef }
  | { kind: 'task'; key: string; runId: string; title: string; tone: SubagentTone }
  | {
      kind: 'agent_tasks';
      key: string;
      agentId: number;
      title: string;
      tone: SubagentTone;
      focusRunId?: string;
    }
  | { kind: 'automation'; key: string; automationId: string; title: string; tone: SubagentTone };

export function useSpaceWorkspaceTabs() {
  const [open, setOpen] = useState(true);
  const [active, setActive] = useState<string>('tasks');
  const [dynamicTabs, setDynamicTabs] = useState<SpaceDynamicTab[]>([]);

  const openRoot = useCallback((tab: SpaceRootTab) => {
    setActive(tab);
    setOpen(true);
  }, []);

  const openFilePreview = useCallback((file: FileRef) => {
    const key = `${FILE_PREFIX}${file.artifact_id}`;
    setDynamicTabs((prev) =>
      prev.some((t) => t.key === key) ? prev : [...prev, { kind: 'file', key, file }],
    );
    setActive(key);
    setOpen(true);
  }, []);

  const openTaskTab = useCallback((runId: string, title: string, tone: SubagentTone) => {
    const key = `${TASK_PREFIX}${runId}`;
    setDynamicTabs((prev) =>
      prev.some((t) => t.key === key)
        ? prev.map((t) => (t.key === key && t.kind === 'task' ? { ...t, title, tone } : t))
        : [...prev, { kind: 'task', key, runId, title, tone }],
    );
    setActive(key);
    setOpen(true);
  }, []);

  const openAgentTab = useCallback(
    (agentId: number, title: string, tone: SubagentTone, focusRunId?: string) => {
      const key = `${AGENT_PREFIX}${agentId}`;
      setDynamicTabs((prev) =>
        prev.some((t) => t.key === key)
          ? prev.map((t) =>
              t.key === key && t.kind === 'agent_tasks'
                ? { ...t, title, tone, focusRunId: focusRunId ?? t.focusRunId }
                : t,
            )
          : [...prev, { kind: 'agent_tasks', key, agentId, title, tone, focusRunId }],
      );
      setActive(key);
      setOpen(true);
    },
    [],
  );

  const openAutomationTab = useCallback(
    (automationId: string, title: string, tone: SubagentTone) => {
      const key = `${AUTO_PREFIX}${automationId}`;
      setDynamicTabs((prev) =>
        prev.some((t) => t.key === key)
          ? prev.map((t) => (t.key === key && t.kind === 'automation' ? { ...t, title, tone } : t))
          : [...prev, { kind: 'automation', key, automationId, title, tone }],
      );
      setActive(key);
      setOpen(true);
    },
    [],
  );

  const closeTab = useCallback(
    (key: string) => {
      const idx = dynamicTabs.findIndex((t) => t.key === key);
      if (idx === -1) return;
      const rest = dynamicTabs.filter((t) => t.key !== key);
      setDynamicTabs(rest);
      if (active === key) {
        if (rest.length > 0) {
          setActive(rest[Math.min(idx, rest.length - 1)].key);
        } else if (key.startsWith(TASK_PREFIX) || key.startsWith(AGENT_PREFIX)) {
          setActive('tasks');
        } else if (key.startsWith(AUTO_PREFIX)) {
          setActive('automations');
        } else {
          setActive('files');
        }
      }
    },
    [active, dynamicTabs],
  );

  const collapse = useCallback(() => setOpen(false), []);

  const activeRootTab: SpaceRootTab | undefined =
    active === 'tasks' || active === 'files' || active === 'automations' || active === 'members'
      ? active
      : undefined;

  return {
    open,
    active,
    activeRootTab,
    dynamicTabs,
    setActive,
    openRoot,
    openFilePreview,
    openTaskTab,
    openAgentTab,
    openAutomationTab,
    closeTab,
    collapse,
  };
}

export type SpaceWorkspaceTabs = ReturnType<typeof useSpaceWorkspaceTabs>;

interface Props {
  tabs: SpaceWorkspaceTabs;
  taskCount: number;
  taskTone: SubagentTone;
  fileCount: number;
  automationCount: number;
  automationTone: SubagentTone;
  memberCount: number;
  resolveTaskTone?: (runId: string, fallback: SubagentTone) => SubagentTone;
  resolveAgentTone?: (agentId: number, fallback: SubagentTone) => SubagentTone;
  tasksPanel: ReactNode;
  filesPanel: ReactNode;
  automationsPanel: ReactNode;
  membersPanel: ReactNode;
  renderTaskTab: (runId: string, title: string) => ReactNode;
  renderAgentTab?: (agentId: number, title: string, focusRunId?: string) => ReactNode;
  renderAutomationTab: (automationId: string, title: string) => ReactNode;
  onDownloadFile: (file: FileRef) => void;
}

/** 协作群右侧统一工作区：固定 4 根标签（任务 / 文件 / 自动任务 / 成员）+ 同栏动态独立标签页。 */
export function SpaceWorkspace({
  tabs,
  taskCount,
  taskTone,
  fileCount,
  automationCount,
  automationTone,
  memberCount,
  resolveTaskTone,
  resolveAgentTone,
  tasksPanel,
  filesPanel,
  automationsPanel,
  membersPanel,
  renderTaskTab,
  renderAgentTab,
  renderAutomationTab,
  onDownloadFile,
}: Props) {
  useEffect(() => {
    const idle = requestIdleCallback(() => void loadPreview());
    return () => cancelIdleCallback(idle);
  }, []);

  const rootItems: Array<{
    key: SpaceRootTab;
    label: string;
    count: number;
    icon: ReactNode;
    dotClass?: string;
    content: ReactNode;
  }> = [
    {
      key: 'tasks',
      label: '任务',
      count: taskCount,
      icon: <Bot className="size-3.5 shrink-0" />,
      dotClass:
        taskCount > 0 && (taskTone === 'warning' || taskTone === 'running' || taskTone === 'error')
          ? TONE_DOT_CLASS[taskTone]
          : undefined,
      content: tasksPanel,
    },
    {
      key: 'files',
      label: '文件',
      count: fileCount,
      icon: <FolderOpen className="size-3.5 shrink-0" />,
      content: filesPanel,
    },
    {
      key: 'automations',
      label: '自动任务',
      count: automationCount,
      icon: <Timer className="size-3.5 shrink-0" />,
      dotClass:
        automationCount > 0 &&
        (automationTone === 'warning' || automationTone === 'running' || automationTone === 'error')
          ? TONE_DOT_CLASS[automationTone]
          : undefined,
      content: automationsPanel,
    },
    {
      key: 'members',
      label: '成员',
      count: memberCount,
      icon: <Users className="size-3.5 shrink-0" />,
      content: membersPanel,
    },
  ];

  const allItems = [
    ...rootItems.map((r) => ({ ...r, closable: false })),
    ...tabs.dynamicTabs.map((tab) => {
      if (tab.kind === 'file') {
        return {
          key: tab.key,
          label: tab.file.filename,
          count: undefined as number | undefined,
          icon: <FileTypeIcon name={tab.file.filename} size={14} />,
          dotClass: undefined as string | undefined,
          closable: true,
          content: (
            <Suspense fallback={<PreviewLoading />}>
              <FilePreview
                key={tab.file.artifact_id}
                file={tab.file}
                onDownload={() => onDownloadFile(tab.file)}
              />
            </Suspense>
          ),
        };
      }
      if (tab.kind === 'task') {
        const liveTone = resolveTaskTone ? resolveTaskTone(tab.runId, tab.tone) : tab.tone;
        return {
          key: tab.key,
          label: tab.title,
          count: undefined as number | undefined,
          icon: <Bot className="size-3.5 shrink-0 text-primary" />,
          dotClass: TONE_DOT_CLASS[liveTone],
          closable: true,
          content: renderTaskTab(tab.runId, tab.title),
        };
      }
      if (tab.kind === 'agent_tasks') {
        const liveTone = resolveAgentTone ? resolveAgentTone(tab.agentId, tab.tone) : tab.tone;
        return {
          key: tab.key,
          label: tab.title,
          count: undefined as number | undefined,
          icon: <Bot className="size-3.5 shrink-0 text-primary" />,
          dotClass: TONE_DOT_CLASS[liveTone],
          closable: true,
          content: renderAgentTab?.(tab.agentId, tab.title, tab.focusRunId),
        };
      }
      return {
        key: tab.key,
        label: tab.title,
        count: undefined as number | undefined,
        icon: <Timer className="size-3.5 shrink-0 text-primary" />,
        dotClass: TONE_DOT_CLASS[tab.tone],
        closable: true,
        content: renderAutomationTab(tab.automationId, tab.title),
      };
    }),
  ];

  const activeItem = allItems.find((item) => item.key === tabs.active) ?? allItems[0];

  return (
    <div className="relative flex h-full min-h-0 min-w-0 flex-col overflow-hidden bg-background">
      <div className="flex h-12 shrink-0 items-center gap-1 border-b border-border bg-background px-2">
        <div
          role="tablist"
          aria-label="协作工作区"
          className="flex min-w-0 flex-1 items-center gap-1 overflow-x-auto"
        >
          {allItems.map((item) => {
            const selected = item.key === activeItem?.key;
            return (
              <div
                key={item.key}
                className={cn(
                  'group flex h-8 max-w-44 shrink-0 items-center rounded-md border text-xs transition-colors',
                  selected
                    ? 'border-[var(--nw-primary-border)] bg-[var(--nw-primary-subtle)] text-[var(--nw-type-accent)]'
                    : 'border-transparent text-muted-foreground hover:bg-muted/70 hover:text-foreground',
                )}
              >
                <button
                  type="button"
                  role="tab"
                  aria-selected={selected}
                  onClick={() => tabs.setActive(item.key)}
                  className="flex min-w-0 flex-1 cursor-pointer items-center gap-1.5 px-2 py-1 text-left outline-none focus-visible:ring-2 focus-visible:ring-ring"
                >
                  {item.dotClass && (
                    <span className={cn('size-1.5 shrink-0 rounded-full', item.dotClass)} />
                  )}
                  {item.icon}
                  <span className="truncate font-medium">{item.label}</span>
                  {item.count !== undefined && item.count > 0 && (
                    <span className="shrink-0 text-[11px] opacity-80 tabular-nums">
                      {item.count}
                    </span>
                  )}
                </button>
                {item.closable && (
                  <button
                    type="button"
                    aria-label={`关闭 ${item.label}`}
                    onClick={() => tabs.closeTab(item.key)}
                    className="mr-1 inline-flex size-5 shrink-0 cursor-pointer items-center justify-center rounded-sm text-muted-foreground transition-colors hover:bg-background/80 hover:text-foreground"
                  >
                    <X className="size-3" />
                  </button>
                )}
              </div>
            );
          })}
        </div>

        <Tooltip>
          <TooltipTrigger
            render={
              <Button
                type="button"
                variant="ghost"
                size="icon-xs"
                onClick={tabs.collapse}
                aria-label="收起工作区"
                className="shrink-0 text-muted-foreground hover:text-foreground"
              />
            }
          >
            <PanelRightClose className="size-4" />
          </TooltipTrigger>
          <TooltipContent>收起工作区</TooltipContent>
        </Tooltip>
      </div>

      <div className="relative min-h-0 flex-1 overflow-hidden">{activeItem?.content}</div>
    </div>
  );
}

function PreviewLoading() {
  return (
    <div className="flex h-full items-center justify-center gap-2 text-xs text-muted-foreground">
      <LoaderCircle className="size-4 animate-spin text-primary motion-reduce:animate-none" />
      <span>正在加载文件预览…</span>
    </div>
  );
}
