import {
  ArrowUp,
  Blocks,
  Bot,
  ChevronDown,
  Folder,
  LoaderCircle,
  PanelsTopLeft,
  Paperclip,
  Plug,
  Plus,
  SlidersHorizontal,
  Square,
  X,
} from 'lucide-react';
import { useShouldReduceMotion } from '@animate-ui/react/utils/motion';
import { AnimatePresence, motion } from 'motion/react';
import {
  memo,
  useCallback,
  useLayoutEffect,
  useRef,
  useState,
  type ChangeEvent,
  type ClipboardEvent,
  type KeyboardEvent,
  type RefObject,
} from 'react';
import { useNavigate } from 'react-router';
import { toast } from 'sonner';
import { artifactApi, type Artifact } from '@/api/chat';
import { breakpoints } from '@/app/breakpoints';
import { FileTypeIcon } from '@/components/fileType';
import { Button } from '@/components/ui/button';
import {
  DropdownMenu,
  DropdownMenuCheckboxItem,
  DropdownMenuContent,
  DropdownMenuItem,
  DropdownMenuSeparator,
  DropdownMenuSub,
  DropdownMenuSubContent,
  DropdownMenuSubTrigger,
  DropdownMenuTrigger,
} from '@/components/ui/dropdown-menu';
import { Tooltip, TooltipContent, TooltipTrigger } from '@/components/ui/tooltip';
import { useMinWidth } from '@/hooks/useMediaQuery';
import { useUiStore } from '@/layouts/uiStore';
import { cn } from '@/lib/utils';
import { randomUuid } from '@/utils/id';
import { isAssistant } from './assistant';
import { ModelPicker, type ModelOption } from './ModelPicker';
import { useAgentCapabilities, useChatAgents, type AgentSummary } from './queries';
import type { ChatInput } from './submit';

interface Props {
  agent: AgentSummary;
  models: ModelOption[];
  modelId?: number;
  onModelChange: (id: number) => void;
  onSend: (input: ChatInput) => Promise<void>;
  running?: boolean;
  onCancel?: () => void;
  placeholder: string;
  /** 新建对话时显示“默认工作区”（占位）。 */
  showWorkspace?: boolean;
}

interface Attachment {
  id: string;
  name: string;
  status: 'uploading' | 'done' | 'error';
  artifact?: Artifact;
}

export const ACCEPT = '.txt,.md,.pdf,.docx,.xlsx,.png,.jpg,.jpeg';
export const MAX_FILES = 5;
const COMPACT_WORKSPACE_WIDTH = 480;
const isImage = (artifact: Artifact) => artifact.media_type.startsWith('image/');

/** 监听输入区自身宽度，窄容器内自动折叠工作区按钮到 "+" 菜单。 */
function useCompactContainer(
  ref: RefObject<HTMLElement | null>,
  maxWidth: number,
  fallback: boolean,
) {
  const [compact, setCompact] = useState(fallback);

  useLayoutEffect(() => {
    const el = ref.current;
    if (!el) {
      setCompact(fallback);
      return;
    }
    const sync = (width: number) => {
      const next = width < maxWidth;
      setCompact((prev) => (prev === next ? prev : next));
    };
    sync(el.clientWidth);
    const observer = new ResizeObserver((entries) => {
      const width = entries[0]?.contentRect.width ?? el.clientWidth;
      sync(width);
    });
    observer.observe(el);
    return () => observer.disconnect();
  }, [ref, maxWidth, fallback]);

  return compact;
}

export function Composer(props: Props) {
  const {
    agent,
    models,
    modelId,
    onModelChange,
    onSend,
    running,
    onCancel,
    placeholder,
    showWorkspace,
  } = props;
  const composerRef = useRef<HTMLDivElement>(null);
  const pickerRef = useRef<HTMLInputElement>(null);
  const textareaRef = useRef<HTMLTextAreaElement>(null);
  const isTabletUp = useMinWidth(breakpoints.tablet);
  const compactWorkspace = useCompactContainer(composerRef, COMPACT_WORKSPACE_WIDTH, !isTabletUp);
  const [text, setText] = useState('');
  const [files, setFiles] = useState<Attachment[]>([]);
  // 本次提交完成前不再提交（会话页另由 liveRuns 登记“提交中”，新对话尚无会话只能靠这里）
  const [submitting, setSubmitting] = useState(false);
  const busy = Boolean(running || submitting);

  const resizeTextarea = (el: HTMLTextAreaElement | null) => {
    if (!el) return;
    el.style.height = 'auto';
    el.style.height = `${Math.min(el.scrollHeight, 220)}px`;
  };

  const updateFile = (id: string, patch: Partial<Attachment>) =>
    setFiles((prev) => prev.map((item) => (item.id === id ? { ...item, ...patch } : item)));

  const removeFile = (id: string) => setFiles((prev) => prev.filter((item) => item.id !== id));

  const addFiles = (list: File[]) => {
    const room = MAX_FILES - files.length;
    if (list.length > room) toast.warning(`最多添加 ${MAX_FILES} 个附件`);
    const accepted = list.slice(0, Math.max(room, 0));
    if (!accepted.length) return;
    const entries: Attachment[] = accepted.map((file) => ({
      id: randomUuid(),
      name: file.name,
      status: 'uploading',
    }));
    setFiles((prev) => [...prev, ...entries]);
    accepted.forEach((file, i) => {
      const targetId = entries[i].id;
      artifactApi
        .upload([file])
        .then(([artifact]) => updateFile(targetId, { status: 'done', artifact }))
        .catch((error: Error) => {
          toast.error(`${file.name}：${error.message}`);
          updateFile(targetId, { status: 'error' });
        });
    });
  };

  const pick = (event: ChangeEvent<HTMLInputElement>) => {
    addFiles(Array.from(event.target.files ?? []));
    event.target.value = '';
  };

  const onPaste = (event: ClipboardEvent<HTMLTextAreaElement>) => {
    const pasted = Array.from(event.clipboardData.files);
    if (!pasted.length) return;
    event.preventDefault();
    addFiles(pasted);
  };

  const submit = async () => {
    const trimmed = text.trim();
    if (busy || !trimmed) return;
    if (files.some((f) => f.status === 'uploading')) {
      toast.warning('请等待附件上传完成');
      return;
    }
    const uploaded = files.flatMap((f) => (f.artifact ? [f.artifact] : []));
    setSubmitting(true);
    try {
      await onSend({
        text: trimmed,
        modelId,
        files: uploaded.map((a) => ({ id: a.id, inContext: !isImage(a) })),
      });
      setText('');
      setFiles([]);
      if (textareaRef.current) textareaRef.current.style.height = 'auto';
    } catch (error) {
      toast.error((error as Error).message);
    } finally {
      setSubmitting(false);
    }
  };

  const onKeyDown = (event: KeyboardEvent<HTMLTextAreaElement>) => {
    if (event.key === 'Enter' && !event.shiftKey && !event.nativeEvent.isComposing) {
      event.preventDefault();
      void submit();
    }
  };

  const openFilePicker = useCallback(() => {
    pickerRef.current?.click();
  }, []);

  return (
    <div
      ref={composerRef}
      data-slot="chat-composer"
      className="@container/composer w-full min-w-0 rounded-2xl border border-border bg-card px-3 pt-3 pb-2.5 shadow-[0_4px_18px_rgb(25_42_66/0.05)] transition-[border-color,box-shadow] focus-within:border-[var(--nw-primary-border)] focus-within:shadow-[0_0_0_3px_rgb(34_100_229/0.08),0_6px_22px_rgb(25_42_66/0.07)] @sm/composer:px-4 @sm/composer:pt-3.5 @sm/composer:pb-3"
    >
      <input ref={pickerRef} type="file" accept={ACCEPT} multiple hidden onChange={pick} />

      {files.length > 0 && (
        <div className="mb-2 flex flex-wrap gap-1.5">
          <AnimatePresence initial={false}>
            {files.map((file) => (
              <AttachmentChip key={file.id} file={file} onRemove={() => removeFile(file.id)} />
            ))}
          </AnimatePresence>
        </div>
      )}

      <textarea
        ref={textareaRef}
        rows={3}
        value={text}
        placeholder={placeholder}
        aria-label="输入消息"
        onChange={(e) => {
          setText(e.target.value);
          resizeTextarea(e.currentTarget);
        }}
        onKeyDown={onKeyDown}
        onPaste={onPaste}
        className="min-h-[60px] w-full resize-none bg-transparent text-sm leading-6 text-foreground outline-none placeholder:text-muted-foreground @sm/composer:min-h-[72px]"
      />

      <div className="mt-2.5 flex min-w-0 items-center justify-between gap-2 @sm/composer:mt-3">
        <div className="flex shrink-0 items-center gap-2">
          <ComposerPlusMenu
            agent={agent}
            onPickFiles={openFilePicker}
            showWorkspace={Boolean(showWorkspace && compactWorkspace)}
          />
          {showWorkspace && !compactWorkspace && (
            <Button
              type="button"
              variant="secondary"
              size="sm"
              aria-label="默认工作区"
              onClick={() => toast.info('工作区暂未开放')}
              className="h-8 gap-1.5 font-normal text-muted-foreground"
            >
              <Folder className="size-3.5" />
              <span>默认工作区</span>
              <ChevronDown className="size-3.5" />
            </Button>
          )}
        </div>
        <div className="flex min-w-0 flex-1 items-center justify-end gap-1.5 @sm/composer:gap-2">
          <ModelPicker
            agent={agent}
            models={models}
            modelId={modelId}
            onModelChange={onModelChange}
            disabled={busy}
          />
          {running && onCancel ? (
            <Button
              type="button"
              size="icon-sm"
              onClick={onCancel}
              aria-label="停止生成"
              className="shrink-0 rounded-full"
            >
              <Square className="size-3.5 fill-current" />
            </Button>
          ) : (
            <Button
              type="button"
              size="icon-sm"
              disabled={!text.trim()}
              loading={submitting}
              onClick={() => void submit()}
              aria-label="发送"
              className="shrink-0 rounded-full"
            >
              {!submitting && <ArrowUp className="size-4" />}
            </Button>
          )}
        </div>
      </div>
    </div>
  );
}

function AttachmentChip({ file, onRemove }: { file: Attachment; onRemove: () => void }) {
  const reduce = useShouldReduceMotion();
  const chip = (
    <motion.span
      layout={!reduce}
      initial={reduce ? { opacity: 0 } : { opacity: 0, scale: 0.94 }}
      animate={reduce ? { opacity: 1 } : { opacity: 1, scale: 1 }}
      exit={reduce ? { opacity: 0 } : { opacity: 0, scale: 0.94 }}
      className={cn(
        'inline-flex max-w-full items-center gap-1.5 rounded-md border px-2 py-1 text-xs @sm/composer:max-w-[220px]',
        file.status === 'error'
          ? 'border-[var(--nw-error-border)] bg-[var(--nw-error-bg)] text-[var(--nw-error)]'
          : 'border-border bg-muted text-foreground',
      )}
    >
      {file.status === 'uploading' ? (
        <LoaderCircle className="size-3.5 shrink-0 animate-spin text-primary motion-reduce:animate-pulse" />
      ) : (
        <FileTypeIcon name={file.name} size={14} />
      )}
      <span className={cn('truncate', file.status === 'error' && 'line-through')}>{file.name}</span>
      <button
        type="button"
        onClick={onRemove}
        aria-label={`移除 ${file.name}`}
        className="cursor-pointer rounded-xs p-0.5 text-muted-foreground hover:bg-accent hover:text-foreground"
      >
        <X className="size-3" />
      </button>
    </motion.span>
  );

  if (file.status !== 'error') return chip;

  return (
    <Tooltip>
      <TooltipTrigger render={chip} />
      <TooltipContent>上传失败，点击移除后重试</TooltipContent>
    </Tooltip>
  );
}

/** “+”菜单：附件与 AI员工可用；技能/连接器只读展示当前 AI员工的配置；其余为占位。 */
export const ComposerPlusMenu = memo(function ComposerPlusMenu({
  agent,
  onPickFiles,
  showWorkspace,
}: {
  agent: AgentSummary;
  onPickFiles: () => void;
  showWorkspace?: boolean;
}) {
  const navigate = useNavigate();
  const { data: agents } = useChatAgents();
  const capabilities = useAgentCapabilities(agent.id, !agent.shared && !isAssistant(agent));
  const confirmTools = useUiStore((s) => s.confirmTools);
  const toggleConfirmTools = useUiStore((s) => s.toggleConfirmTools);
  const pending = () => toast.info('暂未开放');

  return (
    <DropdownMenu>
      <DropdownMenuTrigger
        render={<Button type="button" variant="secondary" size="icon-sm" aria-label="更多能力" />}
      >
        <Plus className="size-4" />
      </DropdownMenuTrigger>
      <DropdownMenuContent side="top" align="start" className="w-48 max-w-[calc(100vw-1rem)]">
        <DropdownMenuItem onClick={onPickFiles}>
          <Paperclip className="size-4" />
          附件
        </DropdownMenuItem>
        {showWorkspace && (
          <DropdownMenuItem onClick={() => toast.info('工作区暂未开放')}>
            <Folder className="size-4" />
            默认工作区
          </DropdownMenuItem>
        )}
        <DropdownMenuSeparator />
        <DropdownMenuItem onClick={pending}>
          <PanelsTopLeft className="size-4" />
          工作台
        </DropdownMenuItem>
        <DropdownMenuItem onClick={pending}>
          <SlidersHorizontal className="size-4" />
          模式
        </DropdownMenuItem>
        <DropdownMenuSub>
          <DropdownMenuSubTrigger>
            <Bot className="size-4" />
            AI员工
          </DropdownMenuSubTrigger>
          <DropdownMenuSubContent className="max-h-64 w-48 max-w-[calc(100vw-1rem)]">
            {[
              ...(agents?.assistant
                ? [{ id: agents.assistant.id, label: '南枢助手（通用）' }]
                : []),
              ...(agents?.employees ?? []).map((e) => ({ id: e.id, label: e.name })),
            ].map((item) => (
              <DropdownMenuItem
                key={item.id}
                disabled={item.id === agent.id}
                onClick={() => navigate(`/chat?agent=${item.id}`)}
              >
                <span className="truncate">{item.label}</span>
              </DropdownMenuItem>
            ))}
          </DropdownMenuSubContent>
        </DropdownMenuSub>
        <DropdownMenuSub>
          <DropdownMenuSubTrigger>
            <Blocks className="size-4" />
            技能
          </DropdownMenuSubTrigger>
          <DropdownMenuSubContent className="max-h-64 w-52 max-w-[calc(100vw-1rem)]">
            {capabilities?.skills.length ? (
              capabilities.skills.map((name) => (
                <DropdownMenuItem key={name} disabled>
                  <span className="truncate">{name}</span>
                </DropdownMenuItem>
              ))
            ) : (
              <DropdownMenuItem disabled>当前 AI员工未配置技能</DropdownMenuItem>
            )}
          </DropdownMenuSubContent>
        </DropdownMenuSub>
        <DropdownMenuSub>
          <DropdownMenuSubTrigger>
            <Plug className="size-4" />
            连接器
          </DropdownMenuSubTrigger>
          <DropdownMenuSubContent className="max-h-64 w-52 max-w-[calc(100vw-1rem)]">
            {capabilities?.connectors.length ? (
              capabilities.connectors.map((name) => (
                <DropdownMenuItem key={name} disabled>
                  <span className="truncate">{name}</span>
                </DropdownMenuItem>
              ))
            ) : (
              <DropdownMenuItem disabled>当前 AI员工未配置连接器</DropdownMenuItem>
            )}
            <DropdownMenuSeparator />
            <DropdownMenuCheckboxItem checked={confirmTools} onCheckedChange={toggleConfirmTools}>
              调用工具前都确认
            </DropdownMenuCheckboxItem>
          </DropdownMenuSubContent>
        </DropdownMenuSub>
      </DropdownMenuContent>
    </DropdownMenu>
  );
});
