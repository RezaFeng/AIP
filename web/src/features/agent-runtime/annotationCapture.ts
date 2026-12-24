import type { FileViewerHandle } from '@file-viewer/react';
import type {
  ArtifactAnnotationIn,
  ArtifactAnnotationKind,
  ArtifactAnnotationLocator,
} from '@/api/chat';
import type { AnnotationJumpTarget } from './annotationDraftStore';

export type PreviewFormat = 'markdown' | 'pdf' | 'docx' | 'pptx' | 'spreadsheet' | 'text';

const MAX_QUOTE_LEN = 4000;
const MAX_CONTEXT_LEN = 48;

export function detectPreviewFormat(filename: string, mediaType?: string): PreviewFormat {
  if (/\.(md|markdown)$/i.test(filename)) return 'markdown';
  if (/\.pdf$/i.test(filename) || mediaType === 'application/pdf') return 'pdf';
  if (/\.(docx|docm|dotx|dotm|doc|odt|rtf|wps)$/i.test(filename)) return 'docx';
  if (/\.(pptx|pptm|ppt|odp)$/i.test(filename)) return 'pptx';
  if (/\.(xlsx?|xlsm|csv|tsv|ods)$/i.test(filename)) return 'spreadsheet';
  return 'text';
}

export interface CapturedSelection {
  kind: ArtifactAnnotationKind;
  locator: ArtifactAnnotationLocator;
  quote: string;
  prefix: string;
  suffix: string;
  rect: DOMRect;
  range: Range | null;
}

/** 收集容器内全部 open ShadowRoot（@file-viewer 默认开启 shadow 样式隔离）。 */
export function collectOpenShadowRoots(root: Element): ShadowRoot[] {
  const found: ShadowRoot[] = [];
  const queue: ParentNode[] = [root];
  const seen = new Set<ShadowRoot>();

  while (queue.length > 0) {
    const current = queue.shift()!;
    if (current instanceof Element && current.shadowRoot && !seen.has(current.shadowRoot)) {
      seen.add(current.shadowRoot);
      found.push(current.shadowRoot);
      queue.push(current.shadowRoot);
    }
    const elements = current.querySelectorAll('*');
    for (const el of elements) {
      if (el.shadowRoot && !seen.has(el.shadowRoot)) {
        seen.add(el.shadowRoot);
        found.push(el.shadowRoot);
        queue.push(el.shadowRoot);
      }
    }
  }
  return found;
}

/** 跨 ShadowRoot 向上查找最近的匹配祖先元素。 */
export function closestAcrossShadow(node: Node | null, selector: string): HTMLElement | null {
  let current: Node | null = node;
  while (current) {
    if (current instanceof Element) {
      const hit = current.closest(selector);
      if (hit instanceof HTMLElement) return hit;
    }
    if (current instanceof ShadowRoot) {
      current = current.host;
      continue;
    }
    const root = current.getRootNode();
    if (root instanceof ShadowRoot) {
      current = current.parentNode ?? root.host;
    } else {
      current = current.parentNode;
    }
  }
  return null;
}

/** 在容器自身与全部 open ShadowRoot 中查询匹配元素。 */
export function queryAllAcrossShadow<T extends Element>(root: ParentNode, selector: string): T[] {
  const results: T[] = [];
  const visited = new Set<ParentNode>();
  const queue: ParentNode[] = [root];

  while (queue.length > 0) {
    const current = queue.shift()!;
    if (visited.has(current)) continue;
    visited.add(current);
    results.push(...current.querySelectorAll<T>(selector));
    if (current instanceof Element && current.shadowRoot) {
      queue.push(current.shadowRoot);
    }
    for (const el of current.querySelectorAll('*')) {
      if (el.shadowRoot) queue.push(el.shadowRoot);
    }
  }
  return results;
}

function isNodeInsideStage(node: Node | null, stage: HTMLElement): boolean {
  if (!node) return false;
  let current: Node | null = node;
  while (current) {
    if (current === stage) return true;
    const root = current.getRootNode();
    if (root instanceof ShadowRoot) {
      current = root.host;
    } else {
      current = current.parentNode;
    }
  }
  return false;
}

type ShadowAwareSelection = Selection & {
  getComposedRanges?: (options?: { shadowRoots?: ShadowRoot[] }) => StaticRange[];
};

type ShadowRootWithSelection = ShadowRoot & {
  getSelection?: () => Selection | null;
};

interface ResolvedSelectionRange {
  text: string;
  startContainer: Node;
  startOffset: number;
  endContainer: Node;
  endOffset: number;
  rect: DOMRect | null;
}

function rectFromRange(range: AbstractRange): DOMRect | null {
  try {
    if (range instanceof Range) {
      const r = range.getBoundingClientRect();
      if (r.width > 0 || r.height > 0) return r;
    } else if (range.startContainer.getRootNode() === range.endContainer.getRootNode()) {
      const docRange = document.createRange();
      docRange.setStart(range.startContainer, range.startOffset);
      docRange.setEnd(range.endContainer, range.endOffset);
      const r = docRange.getBoundingClientRect();
      if (r.width > 0 || r.height > 0) return r;
    }
  } catch {
    // 忽略跨根节点 Range 测量异常，回退至父元素矩形
  }
  const el =
    range.endContainer instanceof Element
      ? range.endContainer
      : range.endContainer.parentElement;
  if (!el) return null;
  const r = el.getBoundingClientRect();
  return r.width > 0 || r.height > 0 ? r : null;
}

function textFromStaticRange(range: StaticRange): string {
  try {
    if (range.startContainer.getRootNode() === range.endContainer.getRootNode()) {
      const docRange = document.createRange();
      docRange.setStart(range.startContainer, range.startOffset);
      docRange.setEnd(range.endContainer, range.endOffset);
      return docRange.toString();
    }
  } catch {
    // 跨 ShadowRoot 时退回使用 selection.toString()
  }
  return '';
}

function readSelectionRange(
  stage: HTMLElement,
  shadowRoots: ShadowRoot[],
  fallbackPoint?: { x: number; y: number } | null,
): ResolvedSelectionRange | null {
  const fromSelection = (sel: Selection | null): ResolvedSelectionRange | null => {
    if (!sel || sel.isCollapsed || sel.rangeCount === 0) return null;
    const text = sel.toString().trim();
    if (!text) return null;
    const range = sel.getRangeAt(0);
    if (!isNodeInsideStage(range.startContainer, stage)) return null;
    return {
      text,
      startContainer: range.startContainer,
      startOffset: range.startOffset,
      endContainer: range.endContainer,
      endOffset: range.endOffset,
      rect:
        rectFromRange(range) ??
        (fallbackPoint ? new DOMRect(fallbackPoint.x, fallbackPoint.y, 1, 1) : null),
    };
  };

  for (const sr of shadowRoots) {
    const srSel = (sr as ShadowRootWithSelection).getSelection?.() ?? null;
    const resolved = fromSelection(srSel);
    if (resolved) return resolved;
  }

  const docSel = document.getSelection() as ShadowAwareSelection | null;
  if (docSel && !docSel.isCollapsed) {
    if (typeof docSel.getComposedRanges === 'function' && shadowRoots.length > 0) {
      try {
        const composed = docSel.getComposedRanges({ shadowRoots });
        const sr = composed[0];
        if (sr && !sr.collapsed && isNodeInsideStage(sr.startContainer, stage)) {
          const text = (docSel.toString() || textFromStaticRange(sr)).trim();
          if (text) {
            return {
              text,
              startContainer: sr.startContainer,
              startOffset: sr.startOffset,
              endContainer: sr.endContainer,
              endOffset: sr.endOffset,
              rect:
                rectFromRange(sr) ??
                (fallbackPoint ? new DOMRect(fallbackPoint.x, fallbackPoint.y, 1, 1) : null),
            };
          }
        }
      } catch {
        // 浏览器不支持带 shadowRoots 参数时回退至普通 Selection
      }
    }
    return fromSelection(docSel);
  }
  return null;
}

function normalizeInline(value: string): string {
  return value.replace(/\s+/g, ' ');
}

function extractNeighborText(
  container: Node,
  boundaryNode: Node,
  boundaryOffset: number,
  direction: 'before' | 'after',
  maxChars = MAX_CONTEXT_LEN,
): string {
  if (container.getRootNode() !== boundaryNode.getRootNode()) return '';
  let collected = '';
  const targetChars = maxChars + 24;

  const root = container;
  if (boundaryNode.nodeType === Node.TEXT_NODE) {
    const txt = boundaryNode.textContent ?? '';
    collected =
      direction === 'before'
        ? txt.slice(0, boundaryOffset)
        : txt.slice(boundaryOffset);
  }

  if (collected.length < targetChars) {
    const walker = document.createTreeWalker(root, NodeFilter.SHOW_TEXT);
    walker.currentNode = boundaryNode;
    while (collected.length < targetChars) {
      const next = direction === 'before' ? walker.previousNode() : walker.nextNode();
      if (!next) break;
      const chunk = next.textContent ?? '';
      if (!chunk) continue;
      collected = direction === 'before' ? chunk + collected : collected + chunk;
    }
  }

  const normalized = normalizeInline(collected);
  return direction === 'before'
    ? normalized.slice(-maxChars).trimStart()
    : normalized.slice(0, maxChars).trimEnd();
}

function computeLineRangeFromSource(
  sourceText: string,
  quote: string,
  prefix: string,
  suffix: string,
): { start_line: number; end_line: number } | null {
  const probe = quote.slice(0, 120);
  if (!probe) return null;
  let matchIdx = -1;

  if (prefix || suffix) {
    const anchor = `${prefix.slice(-16)}${probe}`;
    const idx = sourceText.indexOf(anchor);
    if (idx >= 0) matchIdx = idx + prefix.slice(-16).length;
  }
  if (matchIdx < 0) {
    const idx = sourceText.indexOf(probe);
    if (idx >= 0) matchIdx = idx;
  }
  if (matchIdx < 0) return null;

  let startLine = 1;
  for (let i = 0; i < matchIdx; i += 1) {
    if (sourceText.charCodeAt(i) === 10) startLine += 1;
  }
  let endLine = startLine;
  const matchEnd = Math.min(sourceText.length, matchIdx + quote.length);
  for (let i = matchIdx; i < matchEnd; i += 1) {
    if (sourceText.charCodeAt(i) === 10) endLine += 1;
  }
  return { start_line: startLine, end_line: endLine };
}

function detectCodeLineRange(sel: ResolvedSelectionRange): { start_line: number; end_line: number } | null {
  const startRow = closestAcrossShadow(sel.startContainer, '.code-source-line');
  const endRow = closestAcrossShadow(sel.endContainer, '.code-source-line');
  if (startRow) {
    const parseLine = (row: HTMLElement | null) => {
      const text = row?.querySelector('.code-source-line-number')?.textContent?.trim();
      const num = text ? Number(text) : NaN;
      return Number.isInteger(num) && num >= 1 ? num : null;
    };
    const startLine = parseLine(startRow);
    const endLine = parseLine(endRow) ?? startLine;
    if (startLine !== null) {
      return {
        start_line: Math.min(startLine, endLine ?? startLine),
        end_line: Math.max(startLine, endLine ?? startLine),
      };
    }
  }

  const pre = closestAcrossShadow(sel.startContainer, 'pre');
  if (!pre) return null;
  const code = pre.querySelector('code') ?? pre;
  if (code.getRootNode() !== sel.startContainer.getRootNode()) return null;
  try {
    const beforeRange = document.createRange();
    beforeRange.selectNodeContents(code);
    beforeRange.setEnd(sel.startContainer, sel.startOffset);
    const startLine = beforeRange.toString().split('\n').length;
    const endLine = startLine + sel.text.split('\n').length - 1;
    return { start_line: startLine, end_line: Math.max(startLine, endLine) };
  } catch {
    return null;
  }
}

function elementIndexInList(el: HTMLElement, list: Element[]): number | null {
  const idx = list.indexOf(el);
  return idx >= 0 ? idx + 1 : null;
}

function buildSameRootRange(sel: ResolvedSelectionRange): Range | null {
  try {
    if (sel.startContainer.getRootNode() !== sel.endContainer.getRootNode()) return null;
    const ownerDoc = sel.startContainer.ownerDocument ?? document;
    const range = ownerDoc.createRange();
    range.setStart(sel.startContainer, sel.startOffset);
    range.setEnd(sel.endContainer, sel.endOffset);
    return range;
  } catch {
    return null;
  }
}

/** 从当前预览区选区提取 5 格式精确定位批注（兼容 light DOM 与 open ShadowRoot）。 */
export function captureAnnotationFromSelection(
  stage: HTMLElement,
  format: PreviewFormat,
  options?: { sourceText?: string; fallbackPoint?: { x: number; y: number } | null },
): CapturedSelection | null {
  const shadowRoots = collectOpenShadowRoots(stage);
  const sel = readSelectionRange(stage, shadowRoots, options?.fallbackPoint);
  if (!sel) return null;
  // 忽略用户在批注浮层或待发清单内部做的文本选中
  if (closestAcrossShadow(sel.startContainer, '[data-annotation-ui="true"]')) return null;

  const quote = sel.text.slice(0, MAX_QUOTE_LEN);
  if (!quote) return null;
  const capturedRange = buildSameRootRange(sel);

  let locator: ArtifactAnnotationLocator = {};
  let contextContainer: Node =
    (sel.startContainer instanceof Element ? sel.startContainer : sel.startContainer.parentElement) ??
    stage;

  if (format === 'pdf') {
    const pageEl = closestAcrossShadow(sel.startContainer, '.pdfViewer .page[data-page-number]');
    if (pageEl) {
      const pageNum = Number(pageEl.getAttribute('data-page-number'));
      if (Number.isInteger(pageNum) && pageNum >= 1) locator = { page: pageNum };
      contextContainer = pageEl;
    }
  } else if (format === 'docx') {
    const sectionEl = closestAcrossShadow(
      sel.startContainer,
      '.docx-wrapper section, section.docx, .docx > section',
    );
    if (sectionEl) {
      const rawAttr =
        sectionEl.getAttribute('data-page-number') ?? sectionEl.getAttribute('data-page');
      const attrNum = rawAttr ? Number(rawAttr) : NaN;
      if (Number.isInteger(attrNum) && attrNum >= 1) {
        locator = { page: attrNum };
      } else {
        const wrapper = closestAcrossShadow(sectionEl, '.docx-wrapper, .docx') ?? stage;
        const sections = queryAllAcrossShadow(
          wrapper,
          '.docx-wrapper section, section.docx, .docx > section',
        );
        const pageNum = elementIndexInList(sectionEl, sections);
        if (pageNum) locator = { page: pageNum };
      }
      contextContainer = sectionEl;
    }
  } else if (format === 'pptx') {
    const slideSlot = closestAcrossShadow(
      sel.startContainer,
      '.flyfish-pptx-slide-slot, [data-slide-number], [data-slide-index], .slide',
    );
    if (slideSlot) {
      const numAttr = slideSlot.getAttribute('data-slide-number');
      const idxAttr = slideSlot.getAttribute('data-slide-index');
      const parsedNum = numAttr ? Number(numAttr) : NaN;
      const parsedIdx = idxAttr ? Number(idxAttr) : NaN;
      if (Number.isInteger(parsedNum) && parsedNum >= 1) {
        locator = { slide: parsedNum };
      } else if (Number.isInteger(parsedIdx) && parsedIdx >= 0) {
        locator = { slide: parsedIdx + 1 };
      } else {
        const surface = closestAcrossShadow(slideSlot, '.pptx-render-surface') ?? stage;
        const slots = queryAllAcrossShadow(
          surface,
          '.flyfish-pptx-slide-slot, [data-slide-index], .slide',
        );
        const slideNum = elementIndexInList(slideSlot, slots);
        if (slideNum) locator = { slide: slideNum };
      }
      contextContainer = slideSlot;
    }
  } else if (format === 'markdown') {
    const mdRoot = closestAcrossShadow(sel.startContainer, '.nw-markdown') ?? stage;
    contextContainer = mdRoot;
    const prefixProbe = extractNeighborText(
      contextContainer,
      sel.startContainer,
      sel.startOffset,
      'before',
    );
    const suffixProbe = extractNeighborText(
      contextContainer,
      sel.endContainer,
      sel.endOffset,
      'after',
    );
    if (options?.sourceText) {
      const lines = computeLineRangeFromSource(
        options.sourceText,
        quote,
        prefixProbe,
        suffixProbe,
      );
      if (lines) locator = lines;
    }
    return {
      kind: 'text_selection',
      locator,
      quote,
      prefix: prefixProbe,
      suffix: suffixProbe,
      rect: sel.rect ?? stage.getBoundingClientRect(),
      range: capturedRange,
    };
  } else if (format === 'text') {
    const lines = detectCodeLineRange(sel);
    if (lines) locator = lines;
    contextContainer = closestAcrossShadow(sel.startContainer, 'pre, code') ?? stage;
  }

  const prefix = extractNeighborText(
    contextContainer,
    sel.startContainer,
    sel.startOffset,
    'before',
  );
  const suffix = extractNeighborText(
    contextContainer,
    sel.endContainer,
    sel.endOffset,
    'after',
  );

  return {
    kind: 'text_selection',
    locator,
    quote,
    prefix,
    suffix,
    rect: sel.rect ?? stage.getBoundingClientRect(),
    range: capturedRange,
  };
}

function mostVisibleElement(stage: HTMLElement, selector: string): { el: HTMLElement; index: number } | null {
  const stageRect = stage.getBoundingClientRect();
  const candidates = queryAllAcrossShadow<HTMLElement>(stage, selector);
  let best: { el: HTMLElement; index: number; visible: number } | null = null;
  for (let i = 0; i < candidates.length; i += 1) {
    const el = candidates[i];
    const r = el.getBoundingClientRect();
    const top = Math.max(r.top, stageRect.top);
    const bottom = Math.min(r.bottom, stageRect.bottom);
    const visible = Math.max(0, bottom - top);
    if (visible > 0 && (!best || visible > best.visible)) {
      best = { el, index: i, visible };
    }
  }
  return best ? { el: best.el, index: best.index } : candidates[0] ? { el: candidates[0], index: 0 } : null;
}

export function getCurrentPdfPage(viewer: FileViewerHandle | null, stage: HTMLElement): number {
  const statePage = viewer?.getViewState()?.page;
  if (typeof statePage === 'number' && Number.isInteger(statePage) && statePage >= 1) {
    return statePage;
  }
  const hit = mostVisibleElement(stage, '.pdfViewer .page[data-page-number]');
  const attr = hit ? Number(hit.el.getAttribute('data-page-number')) : NaN;
  return Number.isInteger(attr) && attr >= 1 ? attr : 1;
}

export function getCurrentPptxSlide(viewer: FileViewerHandle | null, stage: HTMLElement): number {
  const statePage = viewer?.getViewState()?.page;
  if (typeof statePage === 'number' && Number.isInteger(statePage) && statePage >= 1) {
    return statePage;
  }
  const hit = mostVisibleElement(
    stage,
    '.flyfish-pptx-slide-slot, [data-slide-number], [data-slide-index], .slide',
  );
  if (hit) {
    const numAttr = hit.el.getAttribute('data-slide-number');
    const num = numAttr ? Number(numAttr) : NaN;
    if (Number.isInteger(num) && num >= 1) return num;
    const idxAttr = hit.el.getAttribute('data-slide-index');
    const idx = idxAttr ? Number(idxAttr) : NaN;
    if (Number.isInteger(idx) && idx >= 0) return idx + 1;
    return hit.index + 1;
  }
  return 1;
}

export function getCurrentSpreadsheetSheet(
  viewer: FileViewerHandle | null,
  stage: HTMLElement,
): { sheetId: number; sheetName: string | null } {
  const stateSheetId = viewer?.getViewState()?.spreadsheet?.sheetId;
  const tabs = queryAllAcrossShadow<HTMLElement>(stage, '.sheet-tab');
  const activeIdx = tabs.findIndex((tab) => tab.classList.contains('active'));
  const activeTab = activeIdx >= 0 ? tabs[activeIdx] : undefined;
  const sheetName = activeTab?.textContent?.trim() || activeTab?.getAttribute('title')?.trim() || null;
  const sheetId =
    typeof stateSheetId === 'number' && Number.isInteger(stateSheetId) && stateSheetId >= 0
      ? stateSheetId
      : activeIdx >= 0
        ? activeIdx
        : 0;
  return { sheetId, sheetName };
}

function highlightTransientElement(el: HTMLElement) {
  el.scrollIntoView({ behavior: 'smooth', block: 'center' });
  const prevOutline = el.style.outline;
  const prevOffset = el.style.outlineOffset;
  el.style.outline = '2px solid var(--primary)';
  el.style.outlineOffset = '4px';
  window.setTimeout(() => {
    el.style.outline = prevOutline;
    el.style.outlineOffset = prevOffset;
  }, 1600);
}

function jumpMarkdownToTarget(container: HTMLElement, target: AnnotationJumpTarget) {
  const probe = (target.quote ?? '').trim().slice(0, 60);
  if (!probe) return;
  const walker = document.createTreeWalker(container, NodeFilter.SHOW_TEXT);
  let node: Node | null = walker.nextNode();
  let bestEl: HTMLElement | null = null;
  let fallbackEl: HTMLElement | null = null;

  while (node) {
    const content = node.textContent ?? '';
    if (content.includes(probe.slice(0, Math.min(24, probe.length)))) {
      const parent =
        node.parentElement?.closest('p, li, h1, h2, h3, h4, h5, h6, blockquote, tr, pre') ??
        node.parentElement;
      if (parent instanceof HTMLElement) {
        if (!fallbackEl) fallbackEl = parent;
        if (!target.prefix || (parent.textContent ?? '').includes(target.prefix.slice(-12))) {
          bestEl = parent;
          break;
        }
      }
    }
    node = walker.nextNode();
  }

  const hit = bestEl ?? fallbackEl;
  if (hit) highlightTransientElement(hit);
}

/** 根据批注定位信息驱动预览器跳转（Markdown / PDF / PPTX / DOCX / Spreadsheet / Code）。 */
export async function jumpViewerToAnnotation(
  format: PreviewFormat,
  stage: HTMLElement,
  viewer: FileViewerHandle | null,
  target: AnnotationJumpTarget,
): Promise<void> {
  const { locator, quote } = target;
  const searchSnippet = (quote ?? '').replace(/\s+/g, ' ').trim().slice(0, 80);

  if (format === 'markdown') {
    const mdRoot = stage.querySelector<HTMLElement>('.nw-markdown') ?? stage;
    jumpMarkdownToTarget(mdRoot, target);
    return;
  }

  if (format === 'spreadsheet') {
    const sheetId =
      typeof locator.sheet_id === 'number' && locator.sheet_id >= 0 ? locator.sheet_id : 0;
    const hasBounds =
      typeof locator.start_row === 'number' &&
      typeof locator.start_col === 'number' &&
      typeof locator.end_row === 'number' &&
      typeof locator.end_col === 'number';
    if (viewer) {
      await viewer.applyViewState({
        spreadsheet: {
          sheetId,
          ...(hasBounds
            ? {
                range: {
                  sheetId,
                  startRow: locator.start_row!,
                  startCol: locator.start_col!,
                  endRow: locator.end_row!,
                  endCol: locator.end_col!,
                },
              }
            : {}),
        },
      });
    }
    return;
  }

  if (format === 'pdf') {
    if (locator.page && viewer) {
      await viewer.applyViewState({ page: locator.page });
    } else if (locator.page) {
      const pageEl = queryAllAcrossShadow<HTMLElement>(
        stage,
        `.pdfViewer .page[data-page-number="${locator.page}"]`,
      )[0];
      if (pageEl) highlightTransientElement(pageEl);
    }
    if (searchSnippet && viewer) {
      window.setTimeout(() => {
        void viewer.searchDocument(searchSnippet).catch(() => undefined);
      }, 120);
    }
    return;
  }

  if (format === 'pptx') {
    if (locator.slide) {
      const byAttr = queryAllAcrossShadow<HTMLElement>(
        stage,
        `[data-slide-number="${locator.slide}"], [data-slide-index="${locator.slide - 1}"]`,
      )[0];
      if (byAttr) {
        highlightTransientElement(byAttr);
      } else {
        const slots = queryAllAcrossShadow<HTMLElement>(
          stage,
          '.flyfish-pptx-slide-slot, [data-slide-index], .slide',
        );
        const targetSlot = slots[locator.slide - 1];
        if (targetSlot) highlightTransientElement(targetSlot);
      }
      if (viewer) {
        void viewer.applyViewState({ page: locator.slide }).catch(() => undefined);
      }
    }
    if (searchSnippet && viewer) {
      window.setTimeout(() => {
        void viewer.searchDocument(searchSnippet).catch(() => undefined);
      }, 120);
    }
    return;
  }

  if (searchSnippet && viewer) {
    await viewer.searchDocument(searchSnippet).catch(() => undefined);
    return;
  }

  if (format === 'docx' && locator.page) {
    const sections = queryAllAcrossShadow<HTMLElement>(
      stage,
      '.docx-wrapper section, section.docx, .docx > section',
    );
    const targetSection = sections[locator.page - 1];
    if (targetSection) highlightTransientElement(targetSection);
  }
}

export interface ResolvedAnnotationAnchor {
  range: Range | null;
  pinRect: DOMRect | null;
  clientRects: DOMRect[];
}

const liveRangeCache = new Map<string, Range>();

export function cacheLiveAnnotationRange(id: string, range: Range | null | undefined): void {
  if (!id) return;
  if (range) {
    liveRangeCache.set(id, range.cloneRange());
  } else {
    liveRangeCache.delete(id);
  }
}

export function removeCachedAnnotationRange(id: string): void {
  liveRangeCache.delete(id);
}

function validClientRects(range: Range): DOMRect[] {
  try {
    return Array.from(range.getClientRects()).filter((r) => r.width > 0 && r.height > 0);
  } catch {
    return [];
  }
}

function collectTextNodesByRoot(container: Node): Map<Node, Text[]> {
  const byRoot = new Map<Node, Text[]>();
  const visited = new Set<Node>();
  const queue: Node[] = [container];

  while (queue.length > 0) {
    const current = queue.shift()!;
    if (visited.has(current)) continue;
    visited.add(current);

    if (current instanceof Element) {
      if (current.getAttribute('data-annotation-ui') === 'true') continue;
      if (current.shadowRoot) {
        queue.push(current.shadowRoot);
      }
    }

    const ownerDoc = current.ownerDocument ?? document;
    const walker = ownerDoc.createTreeWalker(current, NodeFilter.SHOW_TEXT);
    let node = walker.nextNode();
    while (node) {
      const parentEl = node.parentElement;
      if (
        node.nodeType === Node.TEXT_NODE &&
        (node.textContent?.length ?? 0) > 0 &&
        (!parentEl || !closestAcrossShadow(parentEl, '[data-annotation-ui="true"]'))
      ) {
        const root = node.getRootNode();
        let list = byRoot.get(root);
        if (!list) {
          list = [];
          byRoot.set(root, list);
        }
        list.push(node as Text);
      }
      node = walker.nextNode();
    }

    if (current instanceof Element || current instanceof ShadowRoot) {
      for (const el of current.querySelectorAll('*')) {
        if (el.shadowRoot && !visited.has(el.shadowRoot)) {
          queue.push(el.shadowRoot);
        }
      }
    }
  }
  return byRoot;
}

function findRangeInTextNodes(
  nodes: Text[],
  quote: string,
  prefix?: string,
  suffix?: string,
): Range | null {
  const normQuote = normalizeInline(quote).trim();
  if (!normQuote || nodes.length === 0) return null;

  const rawOffsets: { node: Text; offset: number }[] = [];
  let normChars = '';
  let prevWasSpace = true;

  for (const node of nodes) {
    const data = node.data;
    for (let i = 0; i < data.length; i += 1) {
      const ch = data[i];
      if (/\s/.test(ch)) {
        if (!prevWasSpace) {
          normChars += ' ';
          rawOffsets.push({ node, offset: i });
          prevWasSpace = true;
        }
      } else {
        normChars += ch;
        rawOffsets.push({ node, offset: i });
        prevWasSpace = false;
      }
    }
  }

  const hits: number[] = [];
  let cursor = 0;
  while (cursor <= normChars.length - normQuote.length) {
    const idx = normChars.indexOf(normQuote, cursor);
    if (idx < 0) break;
    hits.push(idx);
    cursor = idx + 1;
    if (hits.length >= 24) break;
  }
  if (hits.length === 0) return null;

  const normPrefix = normalizeInline(prefix ?? '').trim().slice(-24);
  const normSuffix = normalizeInline(suffix ?? '').trim().slice(0, 24);
  let bestIdx = hits[0];
  if (hits.length > 1 && (normPrefix || normSuffix)) {
    let bestScore = -1;
    for (const idx of hits) {
      let score = 0;
      if (normPrefix) {
        const before = normChars.slice(Math.max(0, idx - normPrefix.length - 4), idx);
        if (before.endsWith(normPrefix)) score += 3;
        else if (before.includes(normPrefix.slice(-10))) score += 1;
      }
      if (normSuffix) {
        const after = normChars.slice(
          idx + normQuote.length,
          idx + normQuote.length + normSuffix.length + 4,
        );
        if (after.startsWith(normSuffix)) score += 3;
        else if (after.includes(normSuffix.slice(0, 10))) score += 1;
      }
      if (score > bestScore) {
        bestScore = score;
        bestIdx = idx;
      }
    }
  }

  const startPos = rawOffsets[bestIdx];
  const endPos = rawOffsets[bestIdx + normQuote.length - 1];
  if (!startPos || !endPos) return null;

  try {
    const ownerDoc = startPos.node.ownerDocument ?? document;
    const range = ownerDoc.createRange();
    range.setStart(startPos.node, startPos.offset);
    range.setEnd(endPos.node, Math.min(endPos.node.data.length, endPos.offset + 1));
    return range;
  } catch {
    return null;
  }
}

function candidateContainersForItem(
  stage: HTMLElement,
  format: PreviewFormat,
  locator: ArtifactAnnotationLocator,
): HTMLElement[] {
  if (format === 'pdf' && locator.page) {
    const pageEl = queryAllAcrossShadow<HTMLElement>(
      stage,
      `.pdfViewer .page[data-page-number="${locator.page}"]`,
    )[0];
    return pageEl ? [pageEl] : [];
  }
  if (format === 'docx') {
    const list: HTMLElement[] = [];
    if (locator.page) {
      const sections = queryAllAcrossShadow<HTMLElement>(
        stage,
        '.docx-wrapper section, section.docx, .docx > section',
      );
      const target = sections[locator.page - 1];
      if (target) list.push(target);
    }
    const wrapper = queryAllAcrossShadow<HTMLElement>(stage, '.docx-wrapper, .docx')[0];
    if (wrapper && !list.includes(wrapper)) list.push(wrapper);
    if (!list.includes(stage)) list.push(stage);
    return list;
  }
  if (format === 'pptx') {
    const list: HTMLElement[] = [];
    if (locator.slide) {
      const byAttr = queryAllAcrossShadow<HTMLElement>(
        stage,
        `[data-slide-number="${locator.slide}"], [data-slide-index="${locator.slide - 1}"]`,
      )[0];
      if (byAttr) list.push(byAttr);
      else {
        const slots = queryAllAcrossShadow<HTMLElement>(
          stage,
          '.flyfish-pptx-slide-slot, [data-slide-index], .slide',
        );
        const slot = slots[locator.slide - 1];
        if (slot) list.push(slot);
      }
    }
    if (!list.includes(stage)) list.push(stage);
    return list;
  }
  if (format === 'markdown') {
    const mdRoot = stage.querySelector<HTMLElement>('.nw-markdown');
    return mdRoot ? [mdRoot] : [stage];
  }
  const codeRoot = queryAllAcrossShadow<HTMLElement>(stage, 'pre, code')[0];
  return codeRoot ? [codeRoot, stage] : [stage];
}

/** 将已暂存批注重新锚定到当前预览 DOM/ShadowRoot，返回高亮 Range 与悬浮圆点锚点矩形。 */
export function resolveAnnotationAnchor(
  stage: HTMLElement,
  format: PreviewFormat,
  viewer: FileViewerHandle | null,
  item: Pick<ArtifactAnnotationIn, 'kind' | 'locator' | 'quote' | 'prefix' | 'suffix'> & {
    id?: string;
  },
): ResolvedAnnotationAnchor | null {
  if (item.kind === 'spreadsheet_range') {
    const { sheetId, sheetName } = getCurrentSpreadsheetSheet(viewer, stage);
    const matchById =
      typeof item.locator.sheet_id === 'number' ? item.locator.sheet_id === sheetId : true;
    const matchByName =
      item.locator.sheet_name && sheetName ? item.locator.sheet_name === sheetName : matchById;
    if (!matchByName) return null;
    return { range: null, pinRect: null, clientRects: [] };
  }

  if (item.kind === 'page') {
    const pageNum = item.locator.page ?? 1;
    const pageEl = queryAllAcrossShadow<HTMLElement>(
      stage,
      `.pdfViewer .page[data-page-number="${pageNum}"]`,
    )[0];
    if (!pageEl) return null;
    const r = pageEl.getBoundingClientRect();
    if (r.width <= 0 || r.height <= 0) return null;
    return { range: null, pinRect: new DOMRect(r.right - 28, r.top + 22, 1, 1), clientRects: [] };
  }

  if (item.kind === 'slide') {
    const slideNum = item.locator.slide ?? 1;
    const byAttr = queryAllAcrossShadow<HTMLElement>(
      stage,
      `[data-slide-number="${slideNum}"], [data-slide-index="${slideNum - 1}"]`,
    )[0];
    const target =
      byAttr ??
      queryAllAcrossShadow<HTMLElement>(
        stage,
        '.flyfish-pptx-slide-slot, [data-slide-index], .slide',
      )[slideNum - 1];
    if (!target) return null;
    const r = target.getBoundingClientRect();
    if (r.width <= 0 || r.height <= 0) return null;
    return { range: null, pinRect: new DOMRect(r.right - 28, r.top + 22, 1, 1), clientRects: [] };
  }

  if (item.id) {
    const cached = liveRangeCache.get(item.id);
    if (cached && cached.startContainer.isConnected && cached.endContainer.isConnected) {
      const rects = validClientRects(cached);
      if (rects.length > 0) {
        return { range: cached, pinRect: rects[rects.length - 1], clientRects: rects };
      }
    }
  }

  const quote = item.quote?.trim() ?? '';
  if (!quote) return null;

  const containers = candidateContainersForItem(stage, format, item.locator);
  for (const container of containers) {
    const byRoot = collectTextNodesByRoot(container);
    for (const nodes of byRoot.values()) {
      const range = findRangeInTextNodes(nodes, quote, item.prefix, item.suffix);
      if (!range) continue;
      const rects = validClientRects(range);
      if (rects.length === 0) continue;
      if (item.id) liveRangeCache.set(item.id, range);
      return { range, pinRect: rects[rects.length - 1], clientRects: rects };
    }
  }
  return null;
}

interface CssHighlightLike {
  add?: (range: AbstractRange) => void;
}

interface CssHighlightRegistryLike {
  set: (name: string, highlight: CssHighlightLike) => void;
  delete: (name: string) => boolean;
}

const styledShadowRoots = new WeakSet<ShadowRoot>();
let sharedShadowHighlightSheet: CSSStyleSheet | null = null;

function ensureShadowHighlightStyles(stage: HTMLElement): void {
  const shadowRoots = collectOpenShadowRoots(stage);
  if (shadowRoots.length === 0) return;

  if (!sharedShadowHighlightSheet && typeof CSSStyleSheet !== 'undefined') {
    try {
      const sheet = new CSSStyleSheet();
      sheet.replaceSync(
        '::highlight(nw-annotation-staged) { background-color: var(--nw-annotation-highlight, rgba(245, 158, 11, 0.24)); }\n' +
          '::highlight(nw-annotation-active) { background-color: var(--nw-annotation-highlight-active, rgba(34, 100, 229, 0.24)); }',
      );
      sharedShadowHighlightSheet = sheet;
    } catch {
      sharedShadowHighlightSheet = null;
    }
  }

  for (const sr of shadowRoots) {
    if (styledShadowRoots.has(sr)) continue;
    styledShadowRoots.add(sr);
    if (sharedShadowHighlightSheet && 'adoptedStyleSheets' in sr) {
      try {
        sr.adoptedStyleSheets = [...sr.adoptedStyleSheets, sharedShadowHighlightSheet];
        continue;
      } catch {
        // 回退至行内 <style> 节点
      }
    }
    const style = document.createElement('style');
    style.setAttribute('data-nw-annotation-highlight', 'true');
    style.textContent =
      '::highlight(nw-annotation-staged) { background-color: var(--nw-annotation-highlight, rgba(245, 158, 11, 0.24)); }\n' +
      '::highlight(nw-annotation-active) { background-color: var(--nw-annotation-highlight-active, rgba(34, 100, 229, 0.24)); }';
    sr.appendChild(style);
  }
}

function getCssHighlightRuntime(): {
  registry: CssHighlightRegistryLike;
  HighlightCtor: new (...ranges: AbstractRange[]) => CssHighlightLike;
} | null {
  if (typeof CSS === 'undefined') return null;
  const registry = (CSS as unknown as { highlights?: CssHighlightRegistryLike }).highlights;
  const HighlightCtor = (
    globalThis as unknown as {
      Highlight?: new (...ranges: AbstractRange[]) => CssHighlightLike;
    }
  ).Highlight;
  if (!registry || !HighlightCtor) return null;
  return { registry, HighlightCtor };
}

/** 同步正文中的已暂存与当前激活批注背景高亮（基于 CSS Custom Highlight API，零 DOM 侵入）。 */
export function syncAnnotationHighlights(
  stage: HTMLElement,
  stagedRanges: Range[],
  activeRanges: Range[],
): boolean {
  const runtime = getCssHighlightRuntime();
  if (!runtime) return false;

  ensureShadowHighlightStyles(stage);
  const { registry, HighlightCtor } = runtime;

  const validStaged = stagedRanges.filter(
    (r) => r.startContainer.isConnected && r.endContainer.isConnected,
  );
  const validActive = activeRanges.filter(
    (r) => r.startContainer.isConnected && r.endContainer.isConnected,
  );

  if (validStaged.length > 0) {
    registry.set('nw-annotation-staged', new HighlightCtor(...validStaged));
  } else {
    registry.delete('nw-annotation-staged');
  }

  if (validActive.length > 0) {
    registry.set('nw-annotation-active', new HighlightCtor(...validActive));
  } else {
    registry.delete('nw-annotation-active');
  }

  return true;
}

export function clearAnnotationHighlights(): void {
  const runtime = getCssHighlightRuntime();
  if (!runtime) return;
  runtime.registry.delete('nw-annotation-staged');
  runtime.registry.delete('nw-annotation-active');
}
