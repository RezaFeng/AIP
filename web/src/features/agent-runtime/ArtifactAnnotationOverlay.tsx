import type { FileViewerHandle } from '@file-viewer/react';
import {
  Check,
  ChevronDown,
  ChevronUp,
  Highlighter,
  MessageSquarePlus,
  Pencil,
  Send,
  Trash2,
  X,
} from 'lucide-react';
import {
  useCallback,
  useEffect,
  useImperativeHandle,
  useRef,
  useState,
  type Ref,
  type RefObject,
} from 'react';
import { toast } from 'sonner';
import type {
  ArtifactAnnotationKind,
  ArtifactAnnotationLocator,
  ArtifactAnnotationOut,
  FileRef,
} from '@/api/chat';
import { FileTypeIcon } from '@/components/FileTypeIcon';
import { Badge } from '@/components/ui/badge';
import { Button } from '@/components/ui/button';
import { Input } from '@/components/ui/input';
import { Textarea } from '@/components/ui/textarea';
import { Tooltip, TooltipContent, TooltipTrigger } from '@/components/ui/tooltip';
import {
  captureAnnotationFromSelection,
  collectOpenShadowRoots,
  getCurrentPdfPage,
  getCurrentPptxSlide,
  getCurrentSpreadsheetSheet,
  jumpViewerToAnnotation,
  type PreviewFormat,
} from './annotationCapture';
import {
  annotationFileRef,
  buildSpreadsheetLocator,
  dispatchAnnotationsForScope,
  formatAnnotationLocator,
  parseA1Range,
  useAnnotationDraftStore,
  useScopeDraftAnnotations,
  type DraftArtifactAnnotation,
} from './annotationDraftStore';
import { useChatActions } from './chatContext';

export interface AnnotationOverlayHandle {
  openCurrentPage: () => void;
  openCurrentSlide: () => void;
  openSpreadsheetRange: () => void;
}

interface PendingDraftEditor {
  kind: ArtifactAnnotationKind;
  locator: ArtifactAnnotationLocator;
  quote: string;
  prefix: string;
  suffix: string;
  rangeInput?: string;
  sheetId?: number;
  sheetName?: string | null;
  top: number;
  left: number;
}

interface FloatingPill {
  kind: ArtifactAnnotationKind;
  locator: ArtifactAnnotationLocator;
  quote: string;
  prefix: string;
  suffix: string;
  top: number;
  left: number;
}

interface ArtifactAnnotationOverlayProps {
  file: FileRef;
  format: PreviewFormat;
  scope?: string;
  stageRef: RefObject<HTMLDivElement | null>;
  viewerRef?: RefObject<FileViewerHandle | null>;
  viewerReady?: boolean;
  sourceText?: string;
  controlRef?: Ref<AnnotationOverlayHandle>;
}

const POPOVER_WIDTH = 304;
const POPOVER_MAX_EST_HEIGHT = 290;

function clampPopoverPosition(stage: HTMLElement, rect: DOMRect) {
  const stageRect = stage.getBoundingClientRect();
  const relLeft = rect.left - stageRect.left;
  const relBottom = rect.bottom - stageRect.top;
  const relTop = rect.top - stageRect.top;
  const maxLeft = Math.max(12, stageRect.width - POPOVER_WIDTH - 12);
  const left = Math.min(maxLeft, Math.max(12, relLeft));
  const prefersBelow = relBottom + 10 + POPOVER_MAX_EST_HEIGHT <= stageRect.height;
  const top = prefersBelow
    ? Math.max(52, relBottom + 8)
    : Math.max(52, Math.min(stageRect.height - POPOVER_MAX_EST_HEIGHT - 12, relTop - POPOVER_MAX_EST_HEIGHT - 8));
  return { left, top };
}

function clampPillPosition(stage: HTMLElement, rect: DOMRect) {
  const stageRect = stage.getBoundingClientRect();
  const relCenterX = rect.left - stageRect.left + rect.width / 2 - 48;
  const relTop = rect.top - stageRect.top;
  const relBottom = rect.bottom - stageRect.top;
  const left = Math.min(Math.max(12, stageRect.width - 128), Math.max(12, relCenterX));
  const top = relTop > 56 ? relTop - 40 : Math.min(stageRect.height - 52, Math.max(12, relBottom + 8));
  return { left, top };
}

/** 预览区全格式批注浮层：支持选区「添加批注」、页/幻灯片/表格区域批注与「待发送批注（N）」清单。 */
export function ArtifactAnnotationOverlay({
  file,
  format,
  scope,
  stageRef,
  viewerRef,
  viewerReady = true,
  sourceText,
  controlRef,
}: ArtifactAnnotationOverlayProps) {
  const { previewFile } = useChatActions();
  const drafts = useScopeDraftAnnotations(scope);
  const addDraft = useAnnotationDraftStore((s) => s.addDraft);
  const updateDraft = useAnnotationDraftStore((s) => s.updateDraft);
  const removeDraft = useAnnotationDraftStore((s) => s.removeDraft);
  const pendingJump = useAnnotationDraftStore((s) => s.pendingJump);
  const clearJump = useAnnotationDraftStore((s) => s.clearJump);
  const requestJump = useAnnotationDraftStore((s) => s.requestJump);

  const [pill, setPill] = useState<FloatingPill | null>(null);
  const [editor, setEditor] = useState<PendingDraftEditor | null>(null);
  const [comment, setComment] = useState('');
  const [sending, setSending] = useState(false);
  const [listExpanded, setListExpanded] = useState(false);
  const [editingId, setEditingId] = useState<string | null>(null);
  const [editingText, setEditingText] = useState('');
  const lastCopiedSnippetRef = useRef('');
  const lastPointerRef = useRef<{ x: number; y: number } | null>(null);
  const textareaRef = useRef<HTMLTextAreaElement>(null);

  const openEditorCentered = useCallback(
    (partial: Omit<PendingDraftEditor, 'top' | 'left'>) => {
      const stage = stageRef.current;
      const left = stage ? Math.max(12, Math.round((stage.clientWidth - POPOVER_WIDTH) / 2)) : 16;
      setPill(null);
      setComment('');
      setEditor({ ...partial, top: 64, left });
    },
    [stageRef],
  );

  useImperativeHandle(
    controlRef,
    () => ({
      openCurrentPage: () => {
        const stage = stageRef.current;
        if (!stage) return;
        const page = getCurrentPdfPage(viewerRef?.current ?? null, stage);
        openEditorCentered({
          kind: 'page',
          locator: { page },
          quote: '',
          prefix: '',
          suffix: '',
        });
      },
      openCurrentSlide: () => {
        const stage = stageRef.current;
        if (!stage) return;
        const slide = getCurrentPptxSlide(viewerRef?.current ?? null, stage);
        openEditorCentered({
          kind: 'slide',
          locator: { slide },
          quote: '',
          prefix: '',
          suffix: '',
        });
      },
      openSpreadsheetRange: () => {
        const stage = stageRef.current;
        if (!stage) return;
        const { sheetId, sheetName } = getCurrentSpreadsheetSheet(
          viewerRef?.current ?? null,
          stage,
        );
        openEditorCentered({
          kind: 'spreadsheet_range',
          locator: { sheet_id: sheetId, sheet_name: sheetName, cell_range: 'A1:D10' },
          quote: lastCopiedSnippetRef.current.slice(0, 600),
          prefix: '',
          suffix: '',
          rangeInput: 'A1:D10',
          sheetId,
          sheetName,
        });
      },
    }),
    [openEditorCentered, stageRef, viewerRef],
  );

  useEffect(() => {
    if (editor) {
      window.requestAnimationFrame(() => textareaRef.current?.focus());
    }
  }, [editor]);

  // 监听预览区内的文本选区与表格复制快照（兼容 light DOM 与 open ShadowRoot）
  useEffect(() => {
    if (!scope) return;
    const stage = stageRef.current;
    if (!stage) return;

    const handleSelectionMeasure = () => {
      if (format === 'spreadsheet') return;
      const captured = captureAnnotationFromSelection(stage, format, {
        sourceText,
        fallbackPoint: lastPointerRef.current,
      });
      if (!captured) {
        setPill(null);
        return;
      }
      const pos = clampPillPosition(stage, captured.rect);
      setPill({
        kind: captured.kind,
        locator: captured.locator,
        quote: captured.quote,
        prefix: captured.prefix,
        suffix: captured.suffix,
        ...pos,
      });
    };

    let timer: number | null = null;
    const scheduleMeasure = () => {
      if (timer !== null) window.clearTimeout(timer);
      timer = window.setTimeout(handleSelectionMeasure, 40);
    };

    const onPointerUp = (event: PointerEvent) => {
      const target = event.composedPath()[0];
      if (target instanceof Element && target.closest('[data-annotation-ui="true"]')) return;
      lastPointerRef.current = { x: event.clientX, y: event.clientY };
      scheduleMeasure();
    };

    const onCopy = () => {
      if (format !== 'spreadsheet') return;
      const text = document.getSelection()?.toString().trim() ?? '';
      if (text) lastCopiedSnippetRef.current = text.slice(0, 600);
    };

    const shadowRoots = collectOpenShadowRoots(stage);
    stage.addEventListener('pointerup', onPointerUp, true);
    stage.addEventListener('copy', onCopy, true);
    for (const sr of shadowRoots) {
      sr.addEventListener('pointerup', onPointerUp as EventListener, true);
      sr.addEventListener('copy', onCopy, true);
    }

    const onScroll = () => setPill(null);
    stage.addEventListener('scroll', onScroll, true);

    return () => {
      if (timer !== null) window.clearTimeout(timer);
      stage.removeEventListener('pointerup', onPointerUp, true);
      stage.removeEventListener('copy', onCopy, true);
      stage.removeEventListener('scroll', onScroll, true);
      for (const sr of shadowRoots) {
        sr.removeEventListener('pointerup', onPointerUp as EventListener, true);
        sr.removeEventListener('copy', onCopy, true);
      }
    };
  }, [format, scope, sourceText, stageRef, viewerReady]);

  // 消费来自消息卡片/草稿芯片/待发清单的回跳请求
  useEffect(() => {
    if (!pendingJump || !viewerReady) return;
    const sameFile =
      pendingJump.artifactId === file.artifact_id ||
      (Boolean(scope && pendingJump.scope === scope) && pendingJump.filename === file.filename);
    if (!sameFile) return;
    const stage = stageRef.current;
    if (!stage) return;

    const seq = pendingJump.seq;
    const target = pendingJump.target;
    clearJump(seq);
    const timer = window.setTimeout(() => {
      void jumpViewerToAnnotation(format, stage, viewerRef?.current ?? null, target);
    }, 60);
    return () => window.clearTimeout(timer);
  }, [clearJump, file.artifact_id, file.filename, format, pendingJump, scope, stageRef, viewerReady, viewerRef]);

  if (!scope) return null;

  const openEditorFromPill = () => {
    const stage = stageRef.current;
    if (!pill || !stage) return;
    const anchorRect = new DOMRect(
      stage.getBoundingClientRect().left + pill.left,
      stage.getBoundingClientRect().top + pill.top,
      96,
      32,
    );
    const pos = clampPopoverPosition(stage, anchorRect);
    setEditor({
      kind: pill.kind,
      locator: pill.locator,
      quote: pill.quote,
      prefix: pill.prefix,
      suffix: pill.suffix,
      ...pos,
    });
    setPill(null);
    setComment('');
  };

  const buildAnnotationFromEditor = (): Omit<DraftArtifactAnnotation, 'id' | 'createdAt'> | null => {
    if (!editor) return null;
    const trimmedComment = comment.trim();
    if (!trimmedComment) {
      toast.warning('请填写修订意见');
      return null;
    }

    if (editor.kind === 'spreadsheet_range') {
      const parsed = parseA1Range(
        editor.rangeInput ?? '',
        editor.sheetId ?? 0,
        editor.sheetName ?? null,
      );
      if (!parsed) {
        toast.warning('请输入有效的单元格区域（例如 B3:E8 或 C5）');
        return null;
      }
      return {
        artifact_id: file.artifact_id,
        filename: file.filename,
        media_type: file.media_type,
        kind: 'spreadsheet_range',
        locator: buildSpreadsheetLocator(parsed),
        quote: editor.quote.trim().slice(0, 4000),
        prefix: '',
        suffix: '',
        comment: trimmedComment,
      };
    }

    return {
      artifact_id: file.artifact_id,
      filename: file.filename,
      media_type: file.media_type,
      kind: editor.kind,
      locator: editor.locator,
      quote: editor.quote,
      prefix: editor.prefix,
      suffix: editor.suffix,
      comment: trimmedComment,
    };
  };

  const handleAddToQueue = () => {
    const built = buildAnnotationFromEditor();
    if (!built) return;
    addDraft(scope, built);
    setEditor(null);
    setComment('');
    toast.success('已加入待发送批注清单');
  };

  const handleSendImmediately = async () => {
    const built = buildAnnotationFromEditor();
    if (!built || sending) return;
    setSending(true);
    try {
      const payload: ArtifactAnnotationOut = built;
      const dispatched = await dispatchAnnotationsForScope(scope, [payload], {
        clearDrafts: false,
      });
      if (!dispatched) {
        addDraft(scope, built);
        toast.info('当前对话暂不支持直接发送，已加入待发清单');
      } else {
        toast.success('已发送批注修订');
      }
      setEditor(null);
      setComment('');
    } catch (error) {
      toast.error(error instanceof Error ? error.message : '发送批注失败');
    } finally {
      setSending(false);
    }
  };

  const handleSendAllDrafts = async () => {
    if (!drafts.length || sending) return;
    setSending(true);
    try {
      const dispatched = await dispatchAnnotationsForScope(scope, drafts, {
        clearDrafts: true,
      });
      if (!dispatched) {
        toast.warning('当前对话上下文未就绪，请从输入框发送');
        return;
      }
      setListExpanded(false);
      toast.success(`已发送 ${drafts.length} 处批注修订`);
    } catch (error) {
      toast.error(error instanceof Error ? error.message : '发送批注修订失败');
    } finally {
      setSending(false);
    }
  };

  const handleJumpDraft = (draft: DraftArtifactAnnotation) => {
    requestJump({
      artifactId: draft.artifact_id,
      filename: draft.filename,
      scope,
      target: {
        kind: draft.kind,
        locator: draft.locator,
        quote: draft.quote,
        prefix: draft.prefix,
        suffix: draft.suffix,
      },
    });
    if (draft.artifact_id !== file.artifact_id) {
      previewFile(annotationFileRef(draft), { scope });
    }
  };

  const editorLocatorLabel = editor
    ? editor.kind === 'spreadsheet_range'
      ? formatAnnotationLocator({
          kind: 'spreadsheet_range',
          locator: {
            sheet_name: editor.sheetName,
            cell_range: editor.rangeInput?.trim() || 'A1:D10',
          },
        })
      : formatAnnotationLocator(editor)
    : '';

  return (
    <>
      {drafts.length > 0 && (
        <div
          data-annotation-ui="true"
          className="absolute inset-x-3 top-3 z-[3] overflow-hidden rounded-xl border border-[var(--nw-primary-border)] bg-card/95 shadow-[var(--nw-floating-shadow)]"
        >
          <div className="flex items-center justify-between gap-2 px-3 py-2">
            <button
              type="button"
              onClick={() => setListExpanded((prev) => !prev)}
              className="flex min-w-0 cursor-pointer items-center gap-1.5 text-xs font-medium text-foreground"
            >
              <Highlighter className="size-3.5 shrink-0 text-primary" aria-hidden="true" />
              <span className="truncate tabular-nums">待发送批注（{drafts.length}）</span>
              {listExpanded ? (
                <ChevronUp className="size-3.5 shrink-0 text-muted-foreground" />
              ) : (
                <ChevronDown className="size-3.5 shrink-0 text-muted-foreground" />
              )}
            </button>
            <Button
              type="button"
              size="xs"
              loading={sending}
              onClick={() => void handleSendAllDrafts()}
              className="h-7 shrink-0 gap-1 rounded-full px-3 text-xs"
            >
              {!sending && <Send className="size-3" />}
              一键发送修订
            </Button>
          </div>

          {listExpanded && (
            <div className="max-h-56 divide-y divide-border overflow-y-auto border-t border-border bg-background">
              {drafts.map((item) => {
                const isEditing = editingId === item.id;
                const locatorLabel = formatAnnotationLocator(item);
                return (
                  <div key={item.id} className="flex flex-col gap-1.5 px-3 py-2">
                    <div className="flex items-center gap-1.5">
                      <button
                        type="button"
                        onClick={() => handleJumpDraft(item)}
                        className="flex min-w-0 flex-1 cursor-pointer items-center gap-1.5 text-left"
                        title="点击跳转至对应位置"
                      >
                        <FileTypeIcon name={item.filename} size={13} />
                        <span className="truncate text-xs font-medium text-foreground">
                          {item.filename}
                        </span>
                        {locatorLabel && (
                          <Badge
                            variant="outline"
                            className="shrink-0 rounded-sm border-border bg-muted px-1.5 py-0 text-xs font-normal text-muted-foreground tabular-nums"
                          >
                            {locatorLabel}
                          </Badge>
                        )}
                      </button>
                      <Button
                        type="button"
                        variant="ghost"
                        size="icon-xs"
                        aria-label="编辑批注"
                        onClick={() => {
                          setEditingId(item.id);
                          setEditingText(item.comment);
                        }}
                      >
                        <Pencil className="size-3" />
                      </Button>
                      <Button
                        type="button"
                        variant="ghost"
                        size="icon-xs"
                        aria-label="删除批注"
                        className="text-muted-foreground hover:text-destructive"
                        onClick={() => removeDraft(scope, item.id)}
                      >
                        <Trash2 className="size-3" />
                      </Button>
                    </div>
                    {item.quote && (
                      <Tooltip>
                        <TooltipTrigger
                          render={
                            <p
                              onClick={() => handleJumpDraft(item)}
                              className="line-clamp-1 cursor-pointer border-l-2 border-[var(--nw-primary-border)] pl-2 text-xs text-muted-foreground"
                            />
                          }
                        >
                          {item.quote}
                        </TooltipTrigger>
                        <TooltipContent
                          data-annotation-ui="true"
                          side="bottom"
                          align="start"
                          className="max-w-md px-3 py-2 text-left text-pretty"
                        >
                          <div className="max-h-60 overflow-y-auto break-words whitespace-pre-wrap leading-relaxed">
                            {item.quote}
                          </div>
                        </TooltipContent>
                      </Tooltip>
                    )}
                    {isEditing ? (
                      <div className="flex items-center gap-1.5">
                        <Input
                          value={editingText}
                          onChange={(e) => setEditingText(e.target.value)}
                          onKeyDown={(e) => {
                            if (e.key === 'Enter' && editingText.trim()) {
                              updateDraft(scope, item.id, editingText);
                              setEditingId(null);
                            } else if (e.key === 'Escape') {
                              setEditingId(null);
                            }
                          }}
                          className="h-7 text-xs"
                        />
                        <Button
                          type="button"
                          size="icon-xs"
                          aria-label="保存批注"
                          onClick={() => {
                            if (editingText.trim()) {
                              updateDraft(scope, item.id, editingText);
                              setEditingId(null);
                            }
                          }}
                        >
                          <Check className="size-3.5" />
                        </Button>
                        <Button
                          type="button"
                          variant="ghost"
                          size="icon-xs"
                          aria-label="取消编辑"
                          onClick={() => setEditingId(null)}
                        >
                          <X className="size-3.5" />
                        </Button>
                      </div>
                    ) : (
                      <p className="text-xs break-words whitespace-pre-wrap text-foreground">
                        {item.comment}
                      </p>
                    )}
                  </div>
                );
              })}
            </div>
          )}
        </div>
      )}

      {pill && !editor && (
        <button
          type="button"
          data-annotation-ui="true"
          onPointerDown={(e) => e.preventDefault()}
          onClick={openEditorFromPill}
          style={{ top: pill.top, left: pill.left }}
          className="absolute z-[4] inline-flex h-8 cursor-pointer items-center gap-1.5 rounded-full border border-[var(--nw-primary-border)] bg-popover px-3 text-xs font-medium text-[var(--nw-type-accent)] shadow-[var(--nw-floating-shadow)] transition-colors hover:bg-[var(--nw-primary-subtle)]"
        >
          <MessageSquarePlus className="size-3.5" />
          添加批注
        </button>
      )}

      {editor && (
        <div
          data-annotation-ui="true"
          style={{ top: editor.top, left: editor.left, width: POPOVER_WIDTH }}
          className="absolute z-[5] flex max-w-[calc(100%-24px)] flex-col gap-2.5 rounded-xl border border-border bg-popover p-3 shadow-[var(--nw-floating-shadow)]"
        >
          <div className="flex items-center justify-between gap-2">
            <div className="flex min-w-0 items-center gap-1.5">
              <span className="shrink-0 text-xs font-medium text-foreground">添加批注</span>
              {editorLocatorLabel && (
                <Badge
                  variant="outline"
                  className="truncate rounded-sm border-[var(--nw-primary-border)] bg-[var(--nw-primary-subtle)] px-2 py-0 text-xs font-medium text-[var(--nw-type-accent)] tabular-nums"
                >
                  {editorLocatorLabel}
                </Badge>
              )}
            </div>
            <Button
              type="button"
              variant="ghost"
              size="icon-xs"
              aria-label="关闭批注编辑"
              onClick={() => setEditor(null)}
            >
              <X className="size-3.5" />
            </Button>
          </div>

          {editor.kind === 'spreadsheet_range' && (
            <div className="flex flex-col gap-1.5">
              <div className="grid grid-cols-[1fr_1fr] gap-2">
                <Input
                  value={editor.sheetName ?? ''}
                  onChange={(e) =>
                    setEditor((prev) =>
                      prev ? { ...prev, sheetName: e.target.value } : prev,
                    )
                  }
                  placeholder="工作表名"
                  aria-label="工作表名"
                  className="h-8 text-xs"
                />
                <Input
                  value={editor.rangeInput ?? ''}
                  onChange={(e) =>
                    setEditor((prev) =>
                      prev ? { ...prev, rangeInput: e.target.value } : prev,
                    )
                  }
                  placeholder="如 B3:E8"
                  aria-label="单元格区域"
                  className="h-8 font-mono text-xs"
                />
              </div>
              <Input
                value={editor.quote}
                onChange={(e) =>
                  setEditor((prev) => (prev ? { ...prev, quote: e.target.value } : prev))
                }
                placeholder="可选：粘贴选区内容片段"
                aria-label="单元格内容片段"
                className="h-8 text-xs"
              />
            </div>
          )}

          {editor.kind !== 'spreadsheet_range' && editor.quote && (
            <Tooltip>
              <TooltipTrigger
                render={
                  <p className="line-clamp-3 rounded-md border border-border bg-muted/60 px-2.5 py-1.5 text-xs text-muted-foreground" />
                }
              >
                {editor.quote}
              </TooltipTrigger>
              <TooltipContent
                data-annotation-ui="true"
                side="top"
                align="start"
                className="max-w-md px-3 py-2 text-left text-pretty"
              >
                <div className="max-h-60 overflow-y-auto break-words whitespace-pre-wrap leading-relaxed">
                  {editor.quote}
                </div>
              </TooltipContent>
            </Tooltip>
          )}

          <Textarea
            ref={textareaRef}
            value={comment}
            onChange={(e) => setComment(e.target.value)}
            onKeyDown={(e) => {
              if ((e.metaKey || e.ctrlKey) && e.key === 'Enter') {
                e.preventDefault();
                handleAddToQueue();
              } else if (e.key === 'Escape') {
                setEditor(null);
              }
            }}
            rows={3}
            placeholder={
              editor.kind === 'page'
                ? '说明本页需要修改的内容…'
                : editor.kind === 'slide'
                  ? '说明当前幻灯片的修订意见…'
                  : '输入具体的修改意见…'
            }
            className="min-h-18 resize-none text-xs leading-relaxed"
          />

          <div className="flex items-center justify-end gap-2">
            <Button
              type="button"
              variant="outline"
              size="xs"
              disabled={sending || !comment.trim()}
              onClick={handleAddToQueue}
              className="rounded-full px-3 text-xs"
            >
              加入待发清单
            </Button>
            <Button
              type="button"
              size="xs"
              loading={sending}
              disabled={!comment.trim()}
              onClick={() => void handleSendImmediately()}
              className="rounded-full px-3 text-xs"
            >
              立即发送
            </Button>
          </div>
        </div>
      )}
    </>
  );
}
