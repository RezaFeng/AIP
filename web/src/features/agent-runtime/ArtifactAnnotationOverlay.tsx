import type { FileViewerHandle } from '@file-viewer/react';
import {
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
  useMemo,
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
import { Badge } from '@/components/ui/badge';
import { Button } from '@/components/ui/button';
import { Input } from '@/components/ui/input';
import { Textarea } from '@/components/ui/textarea';
import { Tooltip, TooltipContent, TooltipTrigger } from '@/components/ui/tooltip';
import { cn } from '@/lib/utils';
import {
  cacheLiveAnnotationRange,
  captureAnnotationFromSelection,
  clearAnnotationHighlights,
  collectOpenShadowRoots,
  getCurrentPdfPage,
  getCurrentPptxSlide,
  getCurrentSpreadsheetSheet,
  jumpViewerToAnnotation,
  removeCachedAnnotationRange,
  resolveAnnotationAnchor,
  syncAnnotationHighlights,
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
  range?: Range | null;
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
  range?: Range | null;
  top: number;
  left: number;
}

interface VisiblePin {
  id: string;
  orderNo: number;
  left: number;
  top: number;
  popoverLeft: number;
  popoverTop: number;
}

interface FallbackHighlightBox {
  key: string;
  left: number;
  top: number;
  width: number;
  height: number;
  active: boolean;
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
    : Math.max(
        52,
        Math.min(stageRect.height - POPOVER_MAX_EST_HEIGHT - 12, relTop - POPOVER_MAX_EST_HEIGHT - 8),
      );
  return { left, top };
}

function clampPillPosition(stage: HTMLElement, rect: DOMRect) {
  const stageRect = stage.getBoundingClientRect();
  const relCenterX = rect.left - stageRect.left + rect.width / 2 - 48;
  const relTop = rect.top - stageRect.top;
  const relBottom = rect.bottom - stageRect.top;
  const left = Math.min(Math.max(12, stageRect.width - 128), Math.max(12, relCenterX));
  const top =
    relTop > 56 ? relTop - 40 : Math.min(stageRect.height - 52, Math.max(12, relBottom + 8));
  return { left, top };
}

function samePins(a: VisiblePin[], b: VisiblePin[]): boolean {
  if (a.length !== b.length) return false;
  for (let i = 0; i < a.length; i += 1) {
    if (
      a[i].id !== b[i].id ||
      a[i].orderNo !== b[i].orderNo ||
      a[i].left !== b[i].left ||
      a[i].top !== b[i].top ||
      a[i].popoverLeft !== b[i].popoverLeft ||
      a[i].popoverTop !== b[i].popoverTop
    ) {
      return false;
    }
  }
  return true;
}

/** 预览区 Word 式批注浮层：选区持续高亮、填写框（暂存 / 发送对话）、顺序编号圆点与顶部快捷定位条。 */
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
  const [activePinId, setActivePinId] = useState<string | null>(null);
  const [editingId, setEditingId] = useState<string | null>(null);
  const [editingText, setEditingText] = useState('');
  const [visiblePins, setVisiblePins] = useState<VisiblePin[]>([]);
  const [fallbackBoxes, setFallbackBoxes] = useState<FallbackHighlightBox[]>([]);

  const lastCopiedSnippetRef = useRef('');
  const lastPointerRef = useRef<{ x: number; y: number } | null>(null);
  const textareaRef = useRef<HTMLTextAreaElement>(null);
  const editTextareaRef = useRef<HTMLTextAreaElement>(null);

  const orderedDrafts = useMemo(
    () => drafts.map((draft, idx) => ({ draft, orderNo: idx + 1 })),
    [drafts],
  );

  const currentFileDrafts = useMemo(
    () =>
      orderedDrafts.filter(
        ({ draft }) => draft.artifact_id === file.artifact_id || draft.filename === file.filename,
      ),
    [file.artifact_id, file.filename, orderedDrafts],
  );

  const activeEntry = useMemo(
    () => (activePinId ? currentFileDrafts.find((e) => e.draft.id === activePinId) ?? null : null),
    [activePinId, currentFileDrafts],
  );

  const openEditorCentered = useCallback(
    (partial: Omit<PendingDraftEditor, 'top' | 'left'>) => {
      const stage = stageRef.current;
      const left = stage ? Math.max(12, Math.round((stage.clientWidth - POPOVER_WIDTH) / 2)) : 16;
      setPill(null);
      setActivePinId(null);
      setEditingId(null);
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

  useEffect(() => {
    if (editingId) {
      window.requestAnimationFrame(() => editTextareaRef.current?.focus());
    }
  }, [editingId]);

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
        range: captured.range,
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

  // 同步正文高亮背景与顺序编号悬浮圆点位置（仅由事件驱动 rAF 合批，无常驻循环）
  useEffect(() => {
    const stage = stageRef.current;
    if (!stage || !scope) return;

    if (currentFileDrafts.length === 0 && !editor?.range) {
      clearAnnotationHighlights();
      return;
    }

    let rafId: number | null = null;
    const syncLayout = () => {
      rafId = null;
      const stageRect = stage.getBoundingClientRect();
      if (stageRect.width <= 0 || stageRect.height <= 0) return;

      const stagedRanges: Range[] = [];
      const activeRanges: Range[] = [];
      const nextPins: VisiblePin[] = [];
      const nextFallback: FallbackHighlightBox[] = [];
      let sheetPinIdx = 0;

      if (
        editor?.range &&
        editor.range.startContainer.isConnected &&
        editor.range.endContainer.isConnected
      ) {
        activeRanges.push(editor.range);
        try {
          for (const [idx, r] of Array.from(editor.range.getClientRects()).entries()) {
            if (r.width <= 0 || r.height <= 0) continue;
            nextFallback.push({
              key: `editor-${idx}`,
              left: Math.round(r.left - stageRect.left),
              top: Math.round(r.top - stageRect.top),
              width: Math.round(r.width),
              height: Math.round(r.height),
              active: true,
            });
          }
        } catch {
          // 忽略跨节点测量异常
        }
      }

      const maxPinLeft = Math.max(10, Math.round(stageRect.width - 62));

      for (const { draft, orderNo } of currentFileDrafts) {
        const anchor = resolveAnnotationAnchor(stage, format, viewerRef?.current ?? null, draft);
        if (!anchor) continue;

        const isActive = activePinId === draft.id;
        if (anchor.range) {
          if (isActive) activeRanges.push(anchor.range);
          else stagedRanges.push(anchor.range);

          for (const [idx, r] of anchor.clientRects.entries()) {
            nextFallback.push({
              key: `${draft.id}-${idx}`,
              left: Math.round(r.left - stageRect.left),
              top: Math.round(r.top - stageRect.top),
              width: Math.round(r.width),
              height: Math.round(r.height),
              active: isActive,
            });
          }
        }

        let rawLeft: number;
        let rawTop: number;
        if (draft.kind === 'spreadsheet_range') {
          rawLeft = Math.max(10, Math.round(stageRect.width - 84));
          rawTop = 16 + sheetPinIdx * 26;
          sheetPinIdx += 1;
        } else if (anchor.pinRect) {
          rawLeft =
            draft.kind === 'text_selection'
              ? Math.round(anchor.pinRect.right - stageRect.left - 2)
              : Math.round(anchor.pinRect.left - stageRect.left);
          rawTop =
            draft.kind === 'text_selection'
              ? Math.round(anchor.pinRect.top - stageRect.top - 10)
              : Math.round(anchor.pinRect.top - stageRect.top);
        } else {
          continue;
        }

        if (rawTop < -6 || rawTop > stageRect.height - 18) continue;

        let left = Math.min(maxPinLeft, Math.max(10, rawLeft));
        let top = Math.max(8, rawTop);

        for (const prev of nextPins) {
          if (Math.abs(prev.top - top) < 22 && Math.abs(prev.left - left) < 22) {
            if (prev.left + 22 <= maxPinLeft) {
              left = prev.left + 22;
            } else {
              top = prev.top + 22;
            }
          }
        }

        const popPos = clampPopoverPosition(
          stage,
          new DOMRect(stageRect.left + left, stageRect.top + top, 20, 20),
        );
        nextPins.push({
          id: draft.id,
          orderNo,
          left,
          top,
          popoverLeft: popPos.left,
          popoverTop: popPos.top,
        });
      }

      const cssHighlightApplied = syncAnnotationHighlights(stage, stagedRanges, activeRanges);
      setFallbackBoxes((prev) =>
        cssHighlightApplied ? (prev.length === 0 ? prev : []) : nextFallback,
      );
      setVisiblePins((prev) => (samePins(prev, nextPins) ? prev : nextPins));
    };

    const scheduleSync = () => {
      if (rafId !== null) return;
      rafId = window.requestAnimationFrame(syncLayout);
    };

    scheduleSync();

    const shadowRoots = collectOpenShadowRoots(stage);
    stage.addEventListener('scroll', scheduleSync, true);
    for (const sr of shadowRoots) {
      sr.addEventListener('scroll', scheduleSync, true);
    }

    const resizeObserver =
      typeof ResizeObserver !== 'undefined' ? new ResizeObserver(scheduleSync) : null;
    resizeObserver?.observe(stage);

    const mutationObserver =
      typeof MutationObserver !== 'undefined' ? new MutationObserver(scheduleSync) : null;
    mutationObserver?.observe(stage, { childList: true, subtree: true });
    for (const sr of shadowRoots) {
      mutationObserver?.observe(sr, { childList: true, subtree: true });
    }

    return () => {
      if (rafId !== null) window.cancelAnimationFrame(rafId);
      stage.removeEventListener('scroll', scheduleSync, true);
      for (const sr of shadowRoots) {
        sr.removeEventListener('scroll', scheduleSync, true);
      }
      resizeObserver?.disconnect();
      mutationObserver?.disconnect();
    };
  }, [activePinId, currentFileDrafts, editor?.range, format, scope, stageRef, viewerReady, viewerRef]);

  useEffect(() => () => clearAnnotationHighlights(), []);

  // 消费来自消息卡片/草稿芯片/顶部快捷条的回跳请求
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
    const openDraftId = pendingJump.openDraftId;
    clearJump(seq);
    let openTimer: number | null = null;
    const timer = window.setTimeout(() => {
      void jumpViewerToAnnotation(format, stage, viewerRef?.current ?? null, target).then(() => {
        if (openDraftId) {
          openTimer = window.setTimeout(() => {
            setEditor(null);
            setEditingId(null);
            setActivePinId(openDraftId);
          }, 140);
        }
      });
    }, 60);
    return () => {
      window.clearTimeout(timer);
      if (openTimer !== null) window.clearTimeout(openTimer);
    };
  }, [
    clearJump,
    file.artifact_id,
    file.filename,
    format,
    pendingJump,
    scope,
    stageRef,
    viewerReady,
    viewerRef,
  ]);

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
    setActivePinId(null);
    setEditingId(null);
    setEditor({
      kind: pill.kind,
      locator: pill.locator,
      quote: pill.quote,
      prefix: pill.prefix,
      suffix: pill.suffix,
      range: pill.range,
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

  const handleStageDraft = () => {
    const built = buildAnnotationFromEditor();
    if (!built) return;
    const created = addDraft(scope, built);
    cacheLiveAnnotationRange(created.id, editor?.range);
    setEditor(null);
    setComment('');
  };

  const handleSendToConversation = async () => {
    const built = buildAnnotationFromEditor();
    if (!built || sending) return;
    setSending(true);
    try {
      const batch: ArtifactAnnotationOut[] = [...drafts, built];
      const dispatched = await dispatchAnnotationsForScope(scope, batch, {
        clearDrafts: true,
      });
      if (!dispatched) {
        const created = addDraft(scope, built);
        cacheLiveAnnotationRange(created.id, editor?.range);
        toast.info('当前对话暂不支持直接发送，已暂存批注');
      } else {
        for (const item of drafts) removeCachedAnnotationRange(item.id);
        toast.success(`已发送 ${batch.length} 处批注到对话`);
      }
      setEditor(null);
      setActivePinId(null);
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
        toast.warning('当前对话上下文未就绪，请直接从输入框回车发送');
        return;
      }
      for (const item of drafts) removeCachedAnnotationRange(item.id);
      setActivePinId(null);
      toast.success(`已发送 ${drafts.length} 处批注到对话`);
    } catch (error) {
      toast.error(error instanceof Error ? error.message : '发送批注失败');
    } finally {
      setSending(false);
    }
  };

  const handleJumpDraft = (draft: DraftArtifactAnnotation) => {
    const sameFile = draft.artifact_id === file.artifact_id || draft.filename === file.filename;
    if (sameFile) {
      const stage = stageRef.current;
      setEditor(null);
      setEditingId(null);
      if (stage) {
        void jumpViewerToAnnotation(format, stage, viewerRef?.current ?? null, {
          kind: draft.kind,
          locator: draft.locator,
          quote: draft.quote,
          prefix: draft.prefix,
          suffix: draft.suffix,
        }).then(() => {
          setActivePinId(draft.id);
        });
      } else {
        setActivePinId(draft.id);
      }
      return;
    }

    requestJump({
      artifactId: draft.artifact_id,
      filename: draft.filename,
      scope,
      openDraftId: draft.id,
      target: {
        kind: draft.kind,
        locator: draft.locator,
        quote: draft.quote,
        prefix: draft.prefix,
        suffix: draft.suffix,
      },
    });
    previewFile(annotationFileRef(draft), { scope });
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

  const renderedPins = currentFileDrafts.length > 0 ? visiblePins : [];
  const renderedFallbackBoxes =
    currentFileDrafts.length > 0 || editor?.range ? fallbackBoxes : [];

  const activePinCoords = activeEntry
    ? renderedPins.find((pin) => pin.id === activeEntry.draft.id) ?? null
    : null;
  const activePopoverPos = activeEntry
    ? activePinCoords
      ? { top: activePinCoords.popoverTop, left: activePinCoords.popoverLeft }
      : { top: 56, left: 16 }
    : null;
  const activeLocatorLabel = activeEntry ? formatAnnotationLocator(activeEntry.draft) : '';

  return (
    <>
      {renderedFallbackBoxes.length > 0 && (
        <div
          aria-hidden="true"
          className="pointer-events-none absolute inset-0 z-[1] overflow-hidden"
        >
          {renderedFallbackBoxes.map((box) => (
            <div
              key={box.key}
              style={{
                left: box.left,
                top: box.top,
                width: box.width,
                height: box.height,
              }}
              className={cn(
                'absolute rounded-sm',
                box.active
                  ? 'bg-[var(--nw-annotation-highlight-active)]'
                  : 'bg-[var(--nw-annotation-highlight)]',
              )}
            />
          ))}
        </div>
      )}

      {orderedDrafts.length > 0 && (
        <div
          data-annotation-ui="true"
          className="absolute top-3 left-3 z-[3] flex max-w-[calc(100%-24px)] items-center gap-1.5 rounded-full border border-[var(--nw-primary-border)] bg-card/95 py-1 pr-1.5 pl-2.5 shadow-[var(--nw-floating-shadow)]"
        >
          <Highlighter className="size-3.5 shrink-0 text-primary" aria-hidden="true" />
          <span className="shrink-0 text-xs font-medium text-foreground">已暂存</span>
          <div className="flex max-w-52 items-center gap-1 overflow-x-auto py-0.5">
            {orderedDrafts.map(({ draft, orderNo }) => {
              const isSelected = activePinId === draft.id;
              return (
                <Tooltip key={draft.id}>
                  <TooltipTrigger
                    render={
                      <button
                        type="button"
                        aria-label={`定位第 ${orderNo} 处批注`}
                        onClick={() => handleJumpDraft(draft)}
                        className={cn(
                          'inline-flex size-5 shrink-0 cursor-pointer items-center justify-center rounded-full text-[11px] font-semibold tabular-nums transition-colors',
                          isSelected
                            ? 'bg-primary text-primary-foreground'
                            : 'border border-[var(--nw-primary-border)] bg-[var(--nw-primary-subtle)] text-[var(--nw-type-accent)] hover:bg-primary hover:text-primary-foreground',
                        )}
                      />
                    }
                  >
                    {orderNo}
                  </TooltipTrigger>
                  <TooltipContent
                    data-annotation-ui="true"
                    side="bottom"
                    align="start"
                    className="max-w-xs px-2.5 py-1.5 text-left text-pretty"
                  >
                    <div className="break-words text-xs leading-relaxed">
                      <span className="font-medium">
                        #{orderNo} {draft.filename}：
                      </span>
                      {draft.comment}
                    </div>
                  </TooltipContent>
                </Tooltip>
              );
            })}
          </div>
          <Button
            type="button"
            size="xs"
            loading={sending}
            onClick={() => void handleSendAllDrafts()}
            className="h-6 shrink-0 gap-1 rounded-full px-2.5 text-xs"
          >
            {!sending && <Send className="size-3" />}
            发送对话
          </Button>
        </div>
      )}

      {renderedPins.map((pin) => {
        const isActive = activePinId === pin.id;
        return (
          <button
            key={pin.id}
            type="button"
            data-annotation-ui="true"
            aria-label={`查看第 ${pin.orderNo} 处批注`}
            style={{ top: pin.top, left: pin.left }}
            onClick={() => {
              setEditor(null);
              setPill(null);
              setEditingId(null);
              setActivePinId((prev) => (prev === pin.id ? null : pin.id));
            }}
            className={cn(
              'absolute z-[4] inline-flex size-5 cursor-pointer items-center justify-center rounded-full text-[11px] font-semibold tabular-nums ring-2 shadow-[var(--nw-floating-shadow)] transition-transform hover:scale-110',
              isActive
                ? 'scale-110 bg-[var(--nw-type-accent)] text-primary-foreground ring-[var(--nw-primary-border)]'
                : 'bg-primary text-primary-foreground ring-background',
            )}
          >
            {pin.orderNo}
          </button>
        );
      })}

      {activeEntry && activePopoverPos && !editor && (
        <div
          data-annotation-ui="true"
          style={{ top: activePopoverPos.top, left: activePopoverPos.left, width: POPOVER_WIDTH }}
          className="absolute z-[5] flex max-w-[calc(100%-24px)] flex-col gap-2.5 rounded-xl border border-[var(--nw-primary-border)] bg-popover p-3 shadow-[var(--nw-floating-shadow)]"
        >
          <div className="flex items-center justify-between gap-2">
            <div className="flex min-w-0 items-center gap-1.5">
              <span className="inline-flex size-5 shrink-0 items-center justify-center rounded-full bg-primary text-[11px] font-semibold text-primary-foreground tabular-nums">
                {activeEntry.orderNo}
              </span>
              <span className="shrink-0 text-xs font-medium text-foreground">
                批注 #{activeEntry.orderNo}
              </span>
              {activeLocatorLabel && (
                <Badge
                  variant="outline"
                  className="truncate rounded-sm border-border bg-muted px-1.5 py-0 text-xs font-normal text-muted-foreground tabular-nums"
                >
                  {activeLocatorLabel}
                </Badge>
              )}
            </div>
            <div className="flex shrink-0 items-center gap-0.5">
              <Button
                type="button"
                variant="ghost"
                size="icon-xs"
                aria-label="编辑批注"
                onClick={() => {
                  setEditingId(activeEntry.draft.id);
                  setEditingText(activeEntry.draft.comment);
                }}
              >
                <Pencil className="size-3.5" />
              </Button>
              <Button
                type="button"
                variant="ghost"
                size="icon-xs"
                aria-label="删除批注"
                className="text-muted-foreground hover:text-destructive"
                onClick={() => {
                  removeCachedAnnotationRange(activeEntry.draft.id);
                  removeDraft(scope, activeEntry.draft.id);
                  setEditingId(null);
                  setActivePinId(null);
                }}
              >
                <Trash2 className="size-3.5" />
              </Button>
              <Button
                type="button"
                variant="ghost"
                size="icon-xs"
                aria-label="关闭批注详情"
                onClick={() => {
                  setEditingId(null);
                  setActivePinId(null);
                }}
              >
                <X className="size-3.5" />
              </Button>
            </div>
          </div>

          {activeEntry.draft.quote && (
            <Tooltip>
              <TooltipTrigger
                render={
                  <p className="line-clamp-3 rounded-md border border-border bg-muted/60 px-2.5 py-1.5 text-xs text-muted-foreground" />
                }
              >
                {activeEntry.draft.quote}
              </TooltipTrigger>
              <TooltipContent
                data-annotation-ui="true"
                side="top"
                align="start"
                className="max-w-md px-3 py-2 text-left text-pretty"
              >
                <div className="max-h-60 overflow-y-auto break-words whitespace-pre-wrap leading-relaxed">
                  {activeEntry.draft.quote}
                </div>
              </TooltipContent>
            </Tooltip>
          )}

          {editingId === activeEntry.draft.id ? (
            <div className="flex flex-col gap-2">
              <Textarea
                ref={editTextareaRef}
                value={editingText}
                onChange={(e) => setEditingText(e.target.value)}
                onKeyDown={(e) => {
                  if ((e.metaKey || e.ctrlKey) && e.key === 'Enter' && editingText.trim()) {
                    e.preventDefault();
                    updateDraft(scope, activeEntry.draft.id, editingText);
                    setEditingId(null);
                  } else if (e.key === 'Escape') {
                    setEditingId(null);
                  }
                }}
                rows={3}
                className="min-h-16 resize-none text-xs leading-relaxed"
              />
              <div className="flex items-center justify-end gap-2">
                <Button
                  type="button"
                  variant="ghost"
                  size="xs"
                  onClick={() => setEditingId(null)}
                  className="rounded-full px-3 text-xs"
                >
                  取消
                </Button>
                <Button
                  type="button"
                  size="xs"
                  disabled={!editingText.trim()}
                  onClick={() => {
                    if (editingText.trim()) {
                      updateDraft(scope, activeEntry.draft.id, editingText);
                      setEditingId(null);
                    }
                  }}
                  className="rounded-full px-3 text-xs"
                >
                  保存
                </Button>
              </div>
            </div>
          ) : (
            <p className="text-xs leading-relaxed break-words whitespace-pre-wrap text-foreground">
              {activeEntry.draft.comment}
            </p>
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
              <span className="inline-flex size-5 shrink-0 items-center justify-center rounded-full border border-[var(--nw-primary-border)] bg-[var(--nw-primary-subtle)] text-[11px] font-semibold text-[var(--nw-type-accent)] tabular-nums">
                {drafts.length + 1}
              </span>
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
                handleStageDraft();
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
              onClick={handleStageDraft}
              className="rounded-full px-3 text-xs"
            >
              暂存
            </Button>
            <Button
              type="button"
              size="xs"
              loading={sending}
              disabled={!comment.trim()}
              onClick={() => void handleSendToConversation()}
              className="rounded-full px-3 text-xs"
            >
              发送对话
            </Button>
          </div>
        </div>
      )}
    </>
  );
}
