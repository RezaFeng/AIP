import { Bot, Clock3, FolderOpen, LoaderCircle, RefreshCw, Upload } from 'lucide-react';
import { useCallback, useMemo, type ReactNode } from 'react';
import type { FileRef } from '@/api/chat';
import { FileTypeIcon } from '@/components/FileTypeIcon';
import { Button } from '@/components/ui/button';
import { Tooltip, TooltipContent, TooltipTrigger } from '@/components/ui/tooltip';
import { TONE_DOT_CLASS, type SubagentTone } from '@/features/agent-runtime/subagentStatus';
import {
  useSectionDynamicTabs,
  WorkspaceDrawerHeader,
  WorkspacePreviewPane,
  type DrawerTabItem,
} from '@/features/agent-runtime/WorkspaceDrawerShell';
import { cn } from '@/lib/utils';

export type SpaceRootTab = 'tasks' | 'files' | 'automations' | 'members';

const SECTIONS = ['tasks', 'files', 'automations', 'members'] as const;
const FILE_PREFIX = 'file:';
const TASK_PREFIX = 'task:';
const AUTO_PREFIX = 'automation:';

type SpaceDynamicTab =
  | { kind: 'file'; key: string; file: FileRef }
  | { kind: 'task'; key: string; runId: string; title: string; tone: SubagentTone }
  | { kind: 'automation'; key: string; automationId: string; title: string; tone: SubagentTone };

const sectionOfTab = (tab: SpaceDynamicTab): SpaceRootTab =>
  tab.kind === 'task' ? 'tasks' : tab.kind === 'automation' ? 'automations' : 'files';

const sectionOfKey = (key: string): SpaceRootTab => {
  if (key.startsWith(TASK_PREFIX)) return 'tasks';
  if (key.startsWith(AUTO_PREFIX)) return 'automations';
  if (key.startsWith(FILE_PREFIX)) return 'files';
  if (key === 'tasks' || key === 'files' || key === 'automations' || key === 'members') return key;
  return 'tasks';
};

/** 协作群右侧独立抽屉状态：任务 / 文件 / 自动任务 / 成员各自独立。 */
export function useSpaceWorkspaceTabs() {
  const base = useSectionDynamicTabs<SpaceRootTab, SpaceDynamicTab>(
    SECTIONS,
    'tasks',
    sectionOfTab,
    sectionOfKey,
  );
  const { openTab } = base;

  const openFilePreview = useCallback(
    (file: FileRef) => openTab({ kind: 'file', key: `${FILE_PREFIX}${file.artifact_id}`, file }),
    [openTab],
  );

  const openTaskTab = useCallback(
    (runId: string, title: string, tone: SubagentTone) => {
      const key = `${TASK_PREFIX}${runId}`;
      openTab({ kind: 'task', key, runId, title, tone }, (prev) =>
        prev.some((t) => t.key === key)
          ? prev.map((t) => (t.key === key && t.kind === 'task' ? { ...t, title, tone } : t))
          : [...prev, { kind: 'task', key, runId, title, tone }],
      );
    },
    [openTab],
  );

  const openAutomationTab = useCallback(
    (automationId: string, title: string, tone: SubagentTone) => {
      const key = `${AUTO_PREFIX}${automationId}`;
      openTab({ kind: 'automation', key, automationId, title, tone }, (prev) =>
        prev.some((t) => t.key === key)
          ? prev.map((t) => (t.key === key && t.kind === 'automation' ? { ...t, title, tone } : t))
          : [...prev, { kind: 'automation', key, automationId, title, tone }],
      );
    },
    [openTab],
  );

  return useMemo(
    () => ({ ...base, openFilePreview, openTaskTab, openAutomationTab }),
    [base, openFilePreview, openTaskTab, openAutomationTab],
  );
}

type SpaceWorkspaceTabs = ReturnType<typeof useSpaceWorkspaceTabs>;

interface Props {
  tabs: SpaceWorkspaceTabs;
  annotationScope?: string;
  taskCount: number;
  taskTone: SubagentTone;
  fileCount: number;
  automationCount: number;
  automationTone: SubagentTone;
  humanCount: number;
  agentCount: number;
  tasksRefreshing?: boolean;
  onRefreshTasks?: () => void;
  filesUploading?: boolean;
  filesUploadProgress?: number | null;
  onUploadFiles?: () => void;
  resolveTaskTone?: (runId: string, fallback: SubagentTone) => SubagentTone;
  tasksPanel: ReactNode;
  filesPanel: ReactNode;
  automationsPanel: ReactNode;
  membersPanel: ReactNode;
  renderTaskTab: (runId: string, title: string) => ReactNode;
  renderAutomationTab: (automationId: string, title: string) => ReactNode;
  onDownloadFile: (file: FileRef) => void;
}

const PREVIEW_LOADING = (
  <div className="flex h-full items-center justify-center gap-2 text-xs text-muted-foreground">
    <LoaderCircle className="size-4 animate-spin text-primary motion-reduce:animate-none" />
    <span>正在加载文件预览…</span>
  </div>
);

/** 协作群右侧独立抽屉：复用统一标签头部与 LRU 保活文件预览容器。 */
export function SpaceWorkspace({
  tabs,
  annotationScope,
  taskCount,
  taskTone,
  fileCount,
  automationCount,
  automationTone,
  humanCount,
  agentCount,
  tasksRefreshing,
  onRefreshTasks,
  filesUploading,
  filesUploadProgress,
  onUploadFiles,
  resolveTaskTone,
  tasksPanel,
  filesPanel,
  automationsPanel,
  membersPanel,
  renderTaskTab,
  renderAutomationTab,
  onDownloadFile,
}: Props) {
  if (tabs.section === 'members') {
    return (
      <div
        data-space-sidebar-section="members"
        className="relative flex h-full min-h-0 min-w-0 flex-col overflow-hidden bg-background"
      >
        <WorkspaceDrawerHeader
          rootLabel={`群详情 · ${humanCount} 人 · ${agentCount} AI`}
          items={[]}
          activeKey="members"
          onSelect={tabs.setActive}
          onCloseTab={tabs.closeTab}
          onCollapse={tabs.collapse}
          dataAttr="space"
        />
        <div className="relative min-h-0 flex-1 overflow-hidden">{membersPanel}</div>
      </div>
    );
  }

  const rootItem: DrawerTabItem =
    tabs.section === 'tasks'
      ? {
          key: 'tasks',
          label: '群任务清单',
          count: taskCount,
          icon: <Bot className="size-3.5 shrink-0" />,
          dotClass:
            taskCount > 0 &&
            (taskTone === 'warning' || taskTone === 'running' || taskTone === 'error')
              ? TONE_DOT_CLASS[taskTone]
              : undefined,
          closable: false,
        }
      : tabs.section === 'files'
        ? {
            key: 'files',
            label: '群文件',
            count: fileCount,
            icon: <FolderOpen className="size-3.5 shrink-0" />,
            closable: false,
          }
        : {
            key: 'automations',
            label: '自动任务',
            count: automationCount,
            icon: <Clock3 className="size-3.5 shrink-0" />,
            dotClass:
              automationCount > 0 &&
              (automationTone === 'warning' ||
                automationTone === 'running' ||
                automationTone === 'error')
                ? TONE_DOT_CLASS[automationTone]
                : undefined,
            closable: false,
          };

  const contentByKey = new Map<string, ReactNode>([
    ['tasks', tasksPanel],
    ['files', filesPanel],
    ['automations', automationsPanel],
  ]);

  const sectionDynamicItems: DrawerTabItem[] = tabs.dynamicTabs
    .filter((tab) => sectionOfTab(tab) === tabs.section)
    .map((tab) => {
      if (tab.kind === 'file') {
        return {
          key: tab.key,
          label: tab.file.filename,
          icon: <FileTypeIcon name={tab.file.filename} size={14} />,
          closable: true,
        };
      }
      if (tab.kind === 'task') {
        const liveTone = resolveTaskTone ? resolveTaskTone(tab.runId, tab.tone) : tab.tone;
        contentByKey.set(tab.key, renderTaskTab(tab.runId, tab.title));
        return {
          key: tab.key,
          label: tab.title,
          icon: <Bot className="size-3.5 shrink-0 text-primary" />,
          dotClass: TONE_DOT_CLASS[liveTone],
          closable: true,
        };
      }
      contentByKey.set(tab.key, renderAutomationTab(tab.automationId, tab.title));
      return {
        key: tab.key,
        label: tab.title,
        icon: <Clock3 className="size-3.5 shrink-0 text-primary" />,
        dotClass: TONE_DOT_CLASS[tab.tone],
        closable: true,
      };
    });

  const openFileTabs = tabs.dynamicTabs
    .filter((tab): tab is Extract<SpaceDynamicTab, { kind: 'file' }> => tab.kind === 'file')
    .map((tab) => ({ key: tab.key, file: tab.file }));
  const items = [rootItem, ...sectionDynamicItems];
  const activeKey = items.some((i) => i.key === tabs.active) ? tabs.active : rootItem.key;
  const activeIsOpenFileTab =
    tabs.section === 'files' && openFileTabs.some((tab) => tab.key === activeKey);
  const hasSubTabs = sectionDynamicItems.length > 0;

  const extra =
    !hasSubTabs && tabs.section === 'tasks' && onRefreshTasks ? (
      <Tooltip>
        <TooltipTrigger
          render={
            <Button
              type="button"
              variant="ghost"
              size="icon-xs"
              onClick={onRefreshTasks}
              aria-label="刷新任务"
              className="text-muted-foreground hover:text-foreground"
            />
          }
        >
          <RefreshCw
            className={cn('size-3.5', tasksRefreshing && 'animate-spin motion-reduce:animate-none')}
          />
        </TooltipTrigger>
        <TooltipContent>刷新任务</TooltipContent>
      </Tooltip>
    ) : !hasSubTabs && tabs.section === 'files' && onUploadFiles ? (
      <Button
        type="button"
        variant="outline"
        size="xs"
        loading={filesUploading}
        onClick={onUploadFiles}
        className="h-7 gap-1.5 rounded-lg border-[var(--nw-primary-border)] bg-[var(--nw-primary-subtle)]/70 px-2.5 text-xs font-medium text-[var(--nw-type-accent)] shadow-none hover:bg-[var(--nw-primary-subtle)] hover:text-[var(--nw-type-accent)]"
      >
        <Upload className="size-3.5" />
        {filesUploading && filesUploadProgress != null && filesUploadProgress > 0
          ? `${filesUploadProgress}%`
          : '上传'}
      </Button>
    ) : undefined;

  return (
    <div
      data-space-sidebar-section={tabs.section}
      className="relative flex h-full min-h-0 min-w-0 flex-col overflow-hidden bg-background"
    >
      <WorkspaceDrawerHeader
        rootLabel={rootItem.label}
        rootCount={rootItem.count}
        items={items}
        activeKey={activeKey}
        onSelect={tabs.setActive}
        onCloseTab={tabs.closeTab}
        onCollapse={tabs.collapse}
        extra={extra}
        dataAttr="space"
      />
      <div className="relative min-h-0 flex-1 overflow-hidden">
        <WorkspacePreviewPane
          tabs={openFileTabs}
          activeKey={activeKey}
          showFiles={tabs.section === 'files'}
          fallback={PREVIEW_LOADING}
          annotationScope={annotationScope}
          onDownload={onDownloadFile}
        />
        {!activeIsOpenFileTab && contentByKey.get(activeKey)}
      </div>
    </div>
  );
}
