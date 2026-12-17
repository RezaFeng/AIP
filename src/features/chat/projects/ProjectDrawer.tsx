import { zodResolver } from '@hookform/resolvers/zod';
import {
  Archive,
  ArchiveRestore,
  ChevronDown,
  ChevronRight,
  Download,
  FileText,
  Pin,
  Trash2,
  Upload,
} from 'lucide-react';
import { useEffect, useMemo, useRef, useState, type ChangeEvent } from 'react';
import { Controller, useForm } from 'react-hook-form';
import { toast } from 'sonner';
import { z } from 'zod';
import { artifactApi } from '@/api/chat';
import { projectApi, type Project, type ProjectFile } from '@/api/projects';
import { confirmDialog } from '@/components/ConfirmDialog';
import { EmptyState } from '@/components/EmptyState';
import { FileTypeIcon } from '@/components/fileType';
import { Badge } from '@/components/ui/badge';
import { Button } from '@/components/ui/button';
import { Input } from '@/components/ui/input';
import { Label } from '@/components/ui/label';
import {
  Select,
  SelectContent,
  SelectItem,
  SelectTrigger,
  SelectValue,
} from '@/components/ui/select';
import {
  Sheet,
  SheetContent,
  SheetDescription,
  SheetFooter,
  SheetHeader,
  SheetTitle,
} from '@/components/ui/sheet';
import { Skeleton } from '@/components/ui/skeleton';
import { Switch } from '@/components/ui/switch';
import { Tabs, TabsList, TabsTrigger } from '@/components/ui/tabs';
import { Textarea } from '@/components/ui/textarea';
import { Tooltip, TooltipContent, TooltipTrigger } from '@/components/ui/tooltip';
import { useAction } from '@/hooks/useAction';
import { formatBytes, formatTime } from '@/utils/format';
import { saveBlob } from '../download';
import { useChatAgents, useDefaultAgent, useSessionModels } from '../queries';
import { useProject, useProjectCache, useProjectFiles, useProjectFileVersions } from './queries';

const FORM_ID = 'project-workspace-form';
const DEFAULT_OPTION = '__default__';
import { filterUploadFiles, useUploadLimits } from '../uploadLimits';

const projectFormSchema = z.object({
  name: z.string().trim().min(1, '请输入项目名称').max(128, '最多 128 个字'),
  description: z.string().max(512, '最多 512 个字'),
  instructions: z.string().max(16384, '最多 16384 个字'),
  default_agent_id: z.number().int().positive().nullable(),
  default_model_id: z.number().int().positive().nullable(),
  pinned: z.boolean(),
});

type ProjectFormValues = z.infer<typeof projectFormSchema>;

interface Props {
  open: boolean;
  /** 传入 projectId 为编辑模式，不传为新建模式。 */
  projectId?: string;
  initialTab?: 'config' | 'files';
  sessionKey: number;
  onOpenChange: (open: boolean) => void;
  onCreated?: (project: Project) => void;
  onRequestDelete?: (project: Project) => void;
}

export function ProjectDrawer({
  open,
  projectId,
  initialTab = 'config',
  sessionKey,
  onOpenChange,
  onCreated,
  onRequestDelete,
}: Props) {
  return (
    <Sheet open={open} onOpenChange={onOpenChange}>
      <SheetContent side="right" className="w-full gap-0 p-0 sm:max-w-[560px]">
        <ProjectDrawerBody
          key={`${sessionKey}-${projectId ?? 'create'}-${initialTab}`}
          projectId={projectId}
          initialTab={initialTab}
          onClose={() => onOpenChange(false)}
          onCreated={onCreated}
          onRequestDelete={onRequestDelete}
        />
      </SheetContent>
    </Sheet>
  );
}

function ProjectDrawerBody({
  projectId,
  initialTab,
  onClose,
  onCreated,
  onRequestDelete,
}: {
  projectId?: string;
  initialTab: 'config' | 'files';
  onClose: () => void;
  onCreated?: (project: Project) => void;
  onRequestDelete?: (project: Project) => void;
}) {
  const isEdit = Boolean(projectId);
  const [tab, setTab] = useState<'config' | 'files'>(isEdit ? initialTab : 'config');
  const [isDirty, setIsDirty] = useState(false);

  const projectQuery = useProject(projectId, isEdit);
  const filesQuery = useProjectFiles(projectId, isEdit);
  const agentsQuery = useChatAgents();
  const defaultAgentQuery = useDefaultAgent();
  const modelsQuery = useSessionModels();
  const cache = useProjectCache();
  const { run, pending } = useAction(cache.refreshAll);

  const project = projectQuery.data;
  const files = filesQuery.data ?? [];
  const formReady = (!isEdit || Boolean(project)) && Boolean(agentsQuery.data && modelsQuery.data);

  const handleToggleArchive = async () => {
    if (!project) return;
    await run(
      () => projectApi.update(project, { archived: !project.archived }),
      project.archived ? '项目已取消归档' : '项目已归档',
    );
  };

  return (
    <>
      <SheetHeader className="border-b border-border px-6 py-4 pr-12">
        <div className="flex items-center justify-between gap-3">
          <div className="flex min-w-0 items-center gap-2">
            <SheetTitle className="truncate">
              {isEdit ? (project?.name ?? '项目设置') : '新建项目'}
            </SheetTitle>
            {project?.archived && (
              <Badge variant="secondary" className="shrink-0 font-normal">
                已归档
              </Badge>
            )}
          </div>
          {project && (
            <div className="flex items-center gap-1">
              <Tooltip>
                <TooltipTrigger
                  render={
                    <Button
                      type="button"
                      variant="ghost"
                      size="icon-sm"
                      disabled={pending}
                      aria-label={project.archived ? '取消归档' : '归档项目'}
                      onClick={() => void handleToggleArchive()}
                    />
                  }
                >
                  {project.archived ? (
                    <ArchiveRestore className="size-4" />
                  ) : (
                    <Archive className="size-4" />
                  )}
                </TooltipTrigger>
                <TooltipContent>{project.archived ? '取消归档' : '归档项目'}</TooltipContent>
              </Tooltip>
              {onRequestDelete && (
                <Tooltip>
                  <TooltipTrigger
                    render={
                      <Button
                        type="button"
                        variant="ghost"
                        size="icon-sm"
                        disabled={pending}
                        aria-label="删除项目"
                        className="text-muted-foreground hover:text-destructive"
                        onClick={() => {
                          onClose();
                          onRequestDelete(project);
                        }}
                      />
                    }
                  >
                    <Trash2 className="size-4" />
                  </TooltipTrigger>
                  <TooltipContent>删除项目</TooltipContent>
                </Tooltip>
              )}
            </div>
          )}
        </div>
        <SheetDescription className="sr-only">
          管理单人项目工作区的名称、规范指令、默认配置与共享参考文件
        </SheetDescription>

        {isEdit && project && (
          <div className="mt-2 flex flex-wrap items-center gap-3 text-xs text-muted-foreground">
            <span>{project.session_count ?? 0} 个对话</span>
            <span>·</span>
            <span>{files.length} 个共享文件</span>
            <span>·</span>
            <span>{project.active_automation_count ?? 0} 个活跃自动任务</span>
          </div>
        )}
      </SheetHeader>

      {isEdit && (
        <div className="shrink-0 border-b border-border px-6 pt-2">
          <Tabs value={tab} onValueChange={(v) => setTab(v as 'config' | 'files')}>
            <TabsList variant="line" className="border-b-0">
              <TabsTrigger value="config">工作区配置</TabsTrigger>
              <TabsTrigger value="files">
                共享文件
                <Badge variant="secondary" className="ml-1 h-5 px-1.5 text-xs font-normal">
                  {files.length}
                </Badge>
              </TabsTrigger>
            </TabsList>
          </Tabs>
        </div>
      )}

      <div className="flex-1 overflow-y-auto px-6 py-6">
        {tab === 'config' ? (
          formReady ? (
            <ProjectConfigForm
              key={project ? `${project.id}-${project.version}` : 'create'}
              project={project}
              agents={agentsQuery.data ?? []}
              defaultAgentName={defaultAgentQuery.data?.name}
              models={modelsQuery.data ?? []}
              disabled={pending}
              onDirtyChange={setIsDirty}
              onSubmit={async (values) => {
                if (project) {
                  const ok = await run(
                    () =>
                      projectApi.update(project, {
                        name: values.name.trim(),
                        description: values.description.trim() || null,
                        instructions: values.instructions,
                        default_agent_id: values.default_agent_id,
                        default_model_id: values.default_model_id,
                        pinned: values.pinned,
                      }),
                    '项目已保存',
                  );
                  if (ok) setIsDirty(false);
                } else {
                  let created: Project | undefined;
                  const ok = await run(async () => {
                    created = await projectApi.create({
                      name: values.name.trim(),
                      description: values.description.trim() || null,
                      instructions: values.instructions,
                      default_agent_id: values.default_agent_id,
                      default_model_id: values.default_model_id,
                      pinned: values.pinned,
                    });
                  }, '项目已创建');
                  if (ok && created) {
                    onCreated?.(created);
                    onClose();
                  }
                }
              }}
            />
          ) : (
            <div className="flex flex-col gap-4">
              <Skeleton className="h-9 w-full" />
              <Skeleton className="h-24 w-full" />
              <Skeleton className="h-32 w-full" />
            </div>
          )
        ) : project ? (
          <ProjectFilesPane project={project} files={files} loading={filesQuery.isPending} />
        ) : (
          <Skeleton className="h-32 w-full" />
        )}
      </div>

      {tab === 'config' && (
        <SheetFooter className="flex-row justify-end gap-3 border-t border-border px-6 py-4">
          {!isEdit && (
            <Button type="button" variant="outline" disabled={pending} onClick={onClose}>
              取消
            </Button>
          )}
          <Button
            type="submit"
            form={FORM_ID}
            loading={pending}
            disabled={!formReady || (isEdit && !isDirty)}
          >
            {isEdit ? '保存' : '创建'}
          </Button>
        </SheetFooter>
      )}
    </>
  );
}

function ProjectConfigForm({
  project,
  agents,
  defaultAgentName,
  models,
  disabled,
  onDirtyChange,
  onSubmit,
}: {
  project?: Project;
  agents: { id: number; name: string; enabled: boolean }[];
  defaultAgentName?: string | null;
  models: { id: number; display_name: string; selectable: boolean; notice: string | null }[];
  disabled: boolean;
  onDirtyChange: (dirty: boolean) => void;
  onSubmit: (values: ProjectFormValues) => Promise<void>;
}) {
  const form = useForm<ProjectFormValues>({
    resolver: zodResolver(projectFormSchema),
    defaultValues: {
      name: project?.name ?? '',
      description: project?.description ?? '',
      instructions: project?.instructions ?? '',
      default_agent_id: project?.default_agent_id ?? null,
      default_model_id: project?.default_model_id ?? null,
      pinned: project?.pinned ?? false,
    },
  });

  const {
    control,
    register,
    handleSubmit,
    formState: { errors, isDirty },
  } = form;

  useEffect(() => {
    onDirtyChange(isDirty);
  }, [isDirty, onDirtyChange]);

  const defaultAgentLabel = defaultAgentName ? `${defaultAgentName}（默认）` : '平台默认 AI员工';
  const agentItems = useMemo(() => {
    const list = [
      { value: DEFAULT_OPTION, label: defaultAgentLabel },
      ...agents.map((a) => ({ value: String(a.id), label: a.name })),
    ];
    if (
      project?.default_agent_id != null &&
      !agents.some((a) => a.id === project.default_agent_id)
    ) {
      list.push({
        value: String(project.default_agent_id),
        label: project.default_agent_name ?? `AI员工 #${project.default_agent_id}`,
      });
    }
    return list;
  }, [agents, defaultAgentLabel, project]);

  const modelItems = useMemo(() => {
    const list = [
      { value: DEFAULT_OPTION, label: '跟随 AI员工默认模型' },
      ...models.map((m) => ({
        value: String(m.id),
        label: m.notice ? `${m.display_name}（${m.notice}）` : m.display_name,
      })),
    ];
    if (
      project?.default_model_id != null &&
      !models.some((m) => m.id === project.default_model_id)
    ) {
      list.push({
        value: String(project.default_model_id),
        label: project.default_model_name ?? `模型 #${project.default_model_id}`,
      });
    }
    return list;
  }, [models, project]);

  return (
    <form
      id={FORM_ID}
      className="flex flex-col gap-4"
      noValidate
      onSubmit={handleSubmit((values) => onSubmit(values))}
    >
      <div className="flex flex-col gap-2">
        <Label htmlFor="project-name">项目名称</Label>
        <Input
          id="project-name"
          maxLength={128}
          disabled={disabled}
          placeholder="例如：年度电力负荷预测专项"
          aria-invalid={Boolean(errors.name)}
          {...register('name')}
        />
        {errors.name && <p className="text-xs text-destructive">{errors.name.message}</p>}
      </div>

      <div className="flex flex-col gap-2">
        <Label htmlFor="project-description">简要描述</Label>
        <Input
          id="project-description"
          maxLength={512}
          disabled={disabled}
          placeholder="选填，一句话概括工作区主题"
          aria-invalid={Boolean(errors.description)}
          {...register('description')}
        />
        {errors.description && (
          <p className="text-xs text-destructive">{errors.description.message}</p>
        )}
      </div>

      <div className="flex flex-col gap-2">
        <Label htmlFor="project-instructions">项目指令</Label>
        <Textarea
          id="project-instructions"
          rows={6}
          maxLength={16384}
          disabled={disabled}
          placeholder="支持 Markdown；该项目内的每次对话都会自动遵循此规范与背景约束"
          aria-invalid={Boolean(errors.instructions)}
          {...register('instructions')}
        />
        {errors.instructions && (
          <p className="text-xs text-destructive">{errors.instructions.message}</p>
        )}
      </div>

      <div className="divide-y divide-border rounded-lg border border-border bg-card">
        <div className="flex items-center justify-between gap-4 px-4 py-2.5">
          <Label htmlFor="project-default-agent" className="shrink-0">
            默认 AI员工
          </Label>
          <Controller
            control={control}
            name="default_agent_id"
            render={({ field }) => (
              <Select
                disabled={disabled}
                value={field.value == null ? DEFAULT_OPTION : String(field.value)}
                items={agentItems}
                onValueChange={(val) => {
                  if (!val || val === DEFAULT_OPTION) field.onChange(null);
                  else field.onChange(Number(val));
                }}
              >
                <SelectTrigger id="project-default-agent" size="sm" className="w-[220px]">
                  <SelectValue />
                </SelectTrigger>
                <SelectContent align="end">
                  <SelectItem value={DEFAULT_OPTION}>{defaultAgentLabel}</SelectItem>
                  {agents.map((a) => (
                    <SelectItem key={a.id} value={String(a.id)}>
                      {a.name}
                    </SelectItem>
                  ))}
                </SelectContent>
              </Select>
            )}
          />
        </div>

        <div className="flex items-center justify-between gap-4 px-4 py-2.5">
          <Label htmlFor="project-default-model" className="shrink-0">
            默认模型
          </Label>
          <Controller
            control={control}
            name="default_model_id"
            render={({ field }) => (
              <Select
                disabled={disabled}
                value={field.value == null ? DEFAULT_OPTION : String(field.value)}
                items={modelItems}
                onValueChange={(val) => {
                  if (!val || val === DEFAULT_OPTION) field.onChange(null);
                  else field.onChange(Number(val));
                }}
              >
                <SelectTrigger id="project-default-model" size="sm" className="w-[220px]">
                  <SelectValue />
                </SelectTrigger>
                <SelectContent align="end">
                  <SelectItem value={DEFAULT_OPTION}>跟随 AI员工默认模型</SelectItem>
                  {models.map((m) => (
                    <SelectItem key={m.id} value={String(m.id)} disabled={!m.selectable}>
                      {m.display_name}
                      {m.notice ? `（${m.notice}）` : ''}
                    </SelectItem>
                  ))}
                </SelectContent>
              </Select>
            )}
          />
        </div>

        <div className="flex items-center justify-between gap-4 px-4 py-2.5">
          <Label
            htmlFor="project-pinned"
            className="inline-flex cursor-pointer items-center gap-1.5"
          >
            <Pin className="size-3.5 text-muted-foreground" />
            侧栏置顶
          </Label>
          <Controller
            control={control}
            name="pinned"
            render={({ field }) => (
              <Switch
                id="project-pinned"
                checked={field.value}
                disabled={disabled}
                onCheckedChange={field.onChange}
              />
            )}
          />
        </div>
      </div>
    </form>
  );
}

function projectFileSourceLabel(file: ProjectFile): string {
  if (file.source_type === 'agent_generated') {
    return file.producer_name ? `AI交付物 · ${file.producer_name}` : 'AI交付物';
  }
  if (file.source_type === 'automation_generated') {
    return '自动任务';
  }
  return file.producer_name || '上传参考';
}

function ProjectFileVersionList({
  projectId,
  file,
  onDownload,
}: {
  projectId: string;
  file: ProjectFile;
  onDownload: (ver: ProjectFile) => Promise<void>;
}) {
  const versionsQuery = useProjectFileVersions(projectId, file.id, true);
  const versions = useMemo(
    () => [...(versionsQuery.data ?? [])].sort((a, b) => b.version_no - a.version_no),
    [versionsQuery.data],
  );

  if (versionsQuery.isPending) {
    return (
      <div className="mt-2.5 flex flex-col gap-1.5 border-t border-border pt-2.5">
        <Skeleton className="h-7 w-full rounded-md" />
        <Skeleton className="h-7 w-full rounded-md" />
      </div>
    );
  }

  if (versionsQuery.isError) {
    return (
      <p className="mt-2.5 border-t border-border pt-2.5 text-xs text-destructive">
        历史版本加载失败，请稍后重试
      </p>
    );
  }

  if (versions.length === 0) return null;

  return (
    <ul className="mt-2.5 flex flex-col gap-1.5 border-t border-border pt-2.5">
      {versions.map((ver) => {
        const isCurrent = ver.id === file.id || ver.version_no === file.version_no;
        return (
          <li
            key={ver.id}
            className="flex items-center justify-between gap-2 rounded-md bg-muted/50 px-2.5 py-1.5 text-xs"
          >
            <div className="flex min-w-0 flex-1 flex-wrap items-center gap-2">
              <Badge variant="outline" className="h-5 px-1.5 font-mono text-xs font-normal">
                v{ver.version_no}
              </Badge>
              <span className="min-w-0 truncate text-foreground">
                {ver.change_summary || ver.producer_name}
              </span>
              <time className="shrink-0 text-muted-foreground">{formatTime(ver.created_at)}</time>
            </div>
            {isCurrent ? (
              <span className="shrink-0 text-muted-foreground">当前</span>
            ) : (
              <Tooltip>
                <TooltipTrigger
                  render={
                    <Button
                      type="button"
                      variant="ghost"
                      size="icon-xs"
                      aria-label={`下载 ${ver.filename} v${ver.version_no}`}
                      onClick={() => void onDownload(ver)}
                    />
                  }
                >
                  <Download className="size-3.5" aria-hidden="true" />
                </TooltipTrigger>
                <TooltipContent>下载 v{ver.version_no}</TooltipContent>
              </Tooltip>
            )}
          </li>
        );
      })}
    </ul>
  );
}

function ProjectFilesPane({
  project,
  files,
  loading,
}: {
  project: Project;
  files: ProjectFile[];
  loading: boolean;
}) {
  const inputRef = useRef<HTMLInputElement>(null);
  const { uploadMaxBytes, imageUploadMaxBytes, maxFiles } = useUploadLimits();
  const [uploading, setUploading] = useState(false);
  const [uploadProgress, setUploadProgress] = useState<number | null>(null);
  const [expandedFileIds, setExpandedFileIds] = useState<ReadonlySet<string>>(() => new Set());
  const cache = useProjectCache();
  const { run, pending } = useAction(() => cache.refreshProjectFiles(project.id));

  const toggleVersions = (fileId: string) => {
    setExpandedFileIds((prev) => {
      const next = new Set(prev);
      if (next.has(fileId)) next.delete(fileId);
      else next.add(fileId);
      return next;
    });
  };

  const handleUploadChange = async (event: ChangeEvent<HTMLInputElement>) => {
    const selected = Array.from(event.target.files ?? []);
    event.target.value = '';
    if (!selected.length) return;
    const batch = filterUploadFiles(selected, {
      maxBytes: uploadMaxBytes,
      imageMaxBytes: imageUploadMaxBytes,
      maxFiles,
    });
    if (!batch.length) return;
    setUploading(true);
    setUploadProgress(0);
    try {
      await projectApi.uploadFiles(project.id, batch, undefined, {
        onProgress: ({ percent }) => setUploadProgress(percent),
      });
      await cache.refreshProjectFiles(project.id);
      toast.success(`已上传 ${batch.length} 个共享文件`);
    } catch (error) {
      toast.error(error instanceof Error ? error.message : '上传失败');
    } finally {
      setUploading(false);
      setUploadProgress(null);
    }
  };

  const handleDownload = async (file: ProjectFile) => {
    try {
      saveBlob(await artifactApi.download(file.artifact_id), file.filename);
    } catch (error) {
      toast.error(error instanceof Error ? error.message : '文件下载失败');
    }
  };

  const handleRemove = (file: ProjectFile) => {
    void confirmDialog({
      title: `移除共享文件「${file.filename}」？`,
      description: '移除后，该项目后续对话将不再自动挂载此共享文件。',
      confirmText: '移除',
      destructive: true,
      onConfirm: () => run(() => projectApi.deleteFile(project.id, file.id), '已移除共享文件'),
    });
  };

  return (
    <div className="flex flex-col gap-4">
      <input
        ref={inputRef}
        type="file"
        multiple
        hidden
        onChange={(e) => void handleUploadChange(e)}
      />

      <div className="flex items-center justify-between gap-3">
        <span className="text-xs text-muted-foreground">
          共 {files.length} 个共享文件（新对话按字节预算自动择新挂载）
        </span>
        <Button
          type="button"
          size="sm"
          variant="outline"
          disabled={project.archived || pending}
          loading={uploading}
          onClick={() => inputRef.current?.click()}
        >
          <Upload className="size-3.5" aria-hidden="true" />
          {uploading && uploadProgress !== null && uploadProgress > 0
            ? `上传中 ${uploadProgress}%`
            : '上传参考文件'}
        </Button>
      </div>

      {loading && files.length === 0 ? (
        <div className="flex flex-col gap-2">
          <Skeleton className="h-14 w-full rounded-lg" />
          <Skeleton className="h-14 w-full rounded-lg" />
        </div>
      ) : files.length === 0 ? (
        <EmptyState
          compact
          icon={<FileText className="size-6" />}
          title="暂无共享文件"
          description="上传的文件会自动供该项目内的所有对话参考。"
          action={
            !project.archived ? (
              <Button
                type="button"
                size="sm"
                variant="outline"
                disabled={uploading}
                onClick={() => inputRef.current?.click()}
              >
                <Upload className="size-3.5" aria-hidden="true" />
                上传参考文件
              </Button>
            ) : undefined
          }
        />
      ) : (
        <ul className="divide-y divide-border rounded-lg border border-border bg-card">
          {files.map((file) => {
            const hasHistory = (file.version_count ?? 1) > 1;
            const isExpanded = expandedFileIds.has(file.id);
            return (
              <li key={file.id} className="px-4 py-3">
                <div className="flex items-center justify-between gap-3">
                  <div className="flex min-w-0 flex-1 items-start gap-3">
                    <div className="mt-0.5 shrink-0">
                      <FileTypeIcon name={file.filename} size={18} />
                    </div>
                    <div className="min-w-0 flex-1">
                      <div className="flex flex-wrap items-center gap-1.5">
                        <span className="truncate text-sm font-medium text-foreground">
                          {file.filename}
                        </span>
                        <Badge
                          variant={file.source_type === 'agent_generated' ? 'secondary' : 'outline'}
                          className="h-5 px-1.5 text-xs font-normal"
                        >
                          {projectFileSourceLabel(file)}
                        </Badge>
                        {hasHistory ? (
                          <button
                            type="button"
                            aria-expanded={isExpanded}
                            aria-label={`展开 ${file.filename} 历史版本`}
                            onClick={() => toggleVersions(file.id)}
                            className="inline-flex h-5 cursor-pointer items-center gap-0.5 rounded-md border border-[var(--nw-primary-border)] bg-[var(--nw-primary-subtle)] px-1.5 font-mono text-xs text-primary transition-colors hover:bg-accent"
                          >
                            {isExpanded ? (
                              <ChevronDown className="size-3" aria-hidden="true" />
                            ) : (
                              <ChevronRight className="size-3" aria-hidden="true" />
                            )}
                            v{file.version_no}
                          </button>
                        ) : (
                          <Badge
                            variant="outline"
                            className="h-5 px-1.5 font-mono text-xs font-normal text-muted-foreground"
                          >
                            v{file.version_no}
                          </Badge>
                        )}
                      </div>
                      <div className="mt-0.5 flex flex-wrap items-center gap-2 text-xs text-muted-foreground">
                        <span>{formatBytes(file.byte_size)}</span>
                        <code className="rounded-sm bg-muted px-1.5 py-0.5 font-mono text-xs text-foreground">
                          {file.sandbox_path}
                        </code>
                        {file.note && <span className="truncate">{file.note}</span>}
                      </div>
                    </div>
                  </div>

                  <div className="flex shrink-0 items-center gap-1">
                    <Tooltip>
                      <TooltipTrigger
                        render={
                          <Button
                            type="button"
                            variant="ghost"
                            size="icon-sm"
                            aria-label={`下载 ${file.filename}`}
                            onClick={() => void handleDownload(file)}
                          />
                        }
                      >
                        <Download className="size-4" aria-hidden="true" />
                      </TooltipTrigger>
                      <TooltipContent>下载</TooltipContent>
                    </Tooltip>

                    {!project.archived && (
                      <Tooltip>
                        <TooltipTrigger
                          render={
                            <Button
                              type="button"
                              variant="ghost"
                              size="icon-sm"
                              disabled={pending}
                              aria-label={`移除 ${file.filename}`}
                              className="text-muted-foreground hover:text-destructive"
                              onClick={() => handleRemove(file)}
                            />
                          }
                        >
                          <Trash2 className="size-4" aria-hidden="true" />
                        </TooltipTrigger>
                        <TooltipContent>移除</TooltipContent>
                      </Tooltip>
                    )}
                  </div>
                </div>

                {hasHistory && isExpanded && (
                  <ProjectFileVersionList
                    projectId={project.id}
                    file={file}
                    onDownload={handleDownload}
                  />
                )}
              </li>
            );
          })}
        </ul>
      )}
    </div>
  );
}
