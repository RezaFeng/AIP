import { useEffect } from 'react';
import { create } from 'zustand';
import type {
  ArtifactAnnotationIn,
  ArtifactAnnotationLocator,
  ArtifactAnnotationOut,
  FileRef,
} from '@/api/chat';
import { randomUuid } from '@/utils/id';

export interface DraftArtifactAnnotation extends ArtifactAnnotationOut {
  id: string;
  createdAt: number;
}

export type AnnotationJumpTarget = Pick<
  ArtifactAnnotationIn,
  'kind' | 'locator' | 'quote' | 'prefix' | 'suffix'
>;

export interface AnnotationJumpRequest {
  seq: number;
  artifactId: string;
  filename: string;
  scope?: string;
  target: AnnotationJumpTarget;
}

export interface AnnotationFileGroup<T extends ArtifactAnnotationOut> {
  artifactId: string;
  filename: string;
  mediaType: string;
  items: T[];
}

export const EMPTY_DRAFT_ANNOTATIONS: DraftArtifactAnnotation[] = [];

export const chatAnnotationScope = (sessionId?: string | null) => `chat:${sessionId ?? 'draft'}`;
export const subagentAnnotationScope = (sessionId: string, threadId: string) =>
  `subagent:${sessionId}:${threadId}`;
export const spaceAnnotationScope = (spaceId: string) => `space:${spaceId}`;

let jumpSeq = 0;

interface AnnotationDraftState {
  byScope: Record<string, DraftArtifactAnnotation[]>;
  pendingJump: AnnotationJumpRequest | null;
  addDraft: (
    scope: string,
    draft: Omit<DraftArtifactAnnotation, 'id' | 'createdAt'>,
  ) => DraftArtifactAnnotation;
  updateDraft: (scope: string, id: string, comment: string) => void;
  removeDraft: (scope: string, id: string) => void;
  removeFileDrafts: (scope: string, artifactId: string) => void;
  clearScope: (scope: string) => void;
  migrateScope: (from: string, to: string) => void;
  requestJump: (req: Omit<AnnotationJumpRequest, 'seq'>) => void;
  clearJump: (seq: number) => void;
}

export const useAnnotationDraftStore = create<AnnotationDraftState>((set) => ({
  byScope: {},
  pendingJump: null,
  addDraft: (scope, draft) => {
    const item: DraftArtifactAnnotation = {
      ...draft,
      id: randomUuid(),
      createdAt: Date.now(),
    };
    set((state) => {
      const current = state.byScope[scope] ?? [];
      return {
        byScope: {
          ...state.byScope,
          [scope]: [...current, item],
        },
      };
    });
    return item;
  },
  updateDraft: (scope, id, comment) => {
    const trimmed = comment.trim();
    if (!trimmed) return;
    set((state) => {
      const current = state.byScope[scope];
      if (!current) return state;
      return {
        byScope: {
          ...state.byScope,
          [scope]: current.map((item) => (item.id === id ? { ...item, comment: trimmed } : item)),
        },
      };
    });
  },
  removeDraft: (scope, id) => {
    set((state) => {
      const current = state.byScope[scope];
      if (!current) return state;
      const next = current.filter((item) => item.id !== id);
      const nextByScope = { ...state.byScope };
      if (next.length > 0) nextByScope[scope] = next;
      else delete nextByScope[scope];
      return { byScope: nextByScope };
    });
  },
  removeFileDrafts: (scope, artifactId) => {
    set((state) => {
      const current = state.byScope[scope];
      if (!current) return state;
      const next = current.filter((item) => item.artifact_id !== artifactId);
      const nextByScope = { ...state.byScope };
      if (next.length > 0) nextByScope[scope] = next;
      else delete nextByScope[scope];
      return { byScope: nextByScope };
    });
  },
  clearScope: (scope) => {
    set((state) => {
      if (!state.byScope[scope]) return state;
      const nextByScope = { ...state.byScope };
      delete nextByScope[scope];
      return { byScope: nextByScope };
    });
  },
  migrateScope: (from, to) => {
    if (!from || !to || from === to) return;
    set((state) => {
      const source = state.byScope[from];
      if (!source?.length) return state;
      const existing = state.byScope[to] ?? [];
      const nextByScope = { ...state.byScope };
      delete nextByScope[from];
      nextByScope[to] = [...existing, ...source];
      return { byScope: nextByScope };
    });
  },
  requestJump: (req) => {
    jumpSeq += 1;
    set({ pendingJump: { ...req, seq: jumpSeq } });
  },
  clearJump: (seq) => {
    set((state) =>
      state.pendingJump?.seq === seq ? { pendingJump: null } : state,
    );
  },
}));

export function useScopeDraftAnnotations(scope?: string): DraftArtifactAnnotation[] {
  return useAnnotationDraftStore((s) =>
    scope ? (s.byScope[scope] ?? EMPTY_DRAFT_ANNOTATIONS) : EMPTY_DRAFT_ANNOTATIONS,
  );
}

export function getScopeDraftAnnotations(scope?: string): DraftArtifactAnnotation[] {
  if (!scope) return EMPTY_DRAFT_ANNOTATIONS;
  return useAnnotationDraftStore.getState().byScope[scope] ?? EMPTY_DRAFT_ANNOTATIONS;
}

export function toAnnotationPayload(items: ArtifactAnnotationOut[]): ArtifactAnnotationIn[] {
  return items.map((item) => ({
    artifact_id: item.artifact_id,
    kind: item.kind,
    locator: item.locator,
    quote: item.quote ?? '',
    prefix: item.prefix ?? '',
    suffix: item.suffix ?? '',
    comment: item.comment.trim(),
  }));
}

export function groupAnnotationsByFile<T extends ArtifactAnnotationOut>(
  items: T[],
): AnnotationFileGroup<T>[] {
  const map = new Map<string, AnnotationFileGroup<T>>();
  for (const item of items) {
    let group = map.get(item.artifact_id);
    if (!group) {
      group = {
        artifactId: item.artifact_id,
        filename: item.filename || '未命名文件',
        mediaType: item.media_type || 'application/octet-stream',
        items: [],
      };
      map.set(item.artifact_id, group);
    }
    group.items.push(item);
  }
  return [...map.values()];
}

export function annotationFileRef(item: Pick<ArtifactAnnotationOut, 'artifact_id' | 'filename' | 'media_type'>): FileRef {
  return {
    artifact_id: item.artifact_id,
    filename: item.filename || '未命名文件',
    media_type: item.media_type || 'application/octet-stream',
    byte_size: 0,
    available: true,
  };
}

export function formatAnnotationLocator(
  annotation: Pick<ArtifactAnnotationIn, 'kind' | 'locator'>,
): string {
  const { kind, locator } = annotation;
  if (kind === 'spreadsheet_range') {
    const sheet = locator.sheet_name?.trim();
    const range = locator.cell_range?.trim();
    if (sheet && range) return `${sheet}!${range}`;
    if (range) return range;
    if (sheet) return sheet;
    return '表格区域';
  }
  if (kind === 'slide') {
    return locator.slide ? `幻灯片 ${locator.slide}` : '幻灯片';
  }
  if (kind === 'page') {
    return locator.page ? `第 ${locator.page} 页` : '当前页';
  }

  const parts: string[] = [];
  if (locator.page) parts.push(`第 ${locator.page} 页`);
  if (locator.slide) parts.push(`幻灯片 ${locator.slide}`);
  if (locator.start_line) {
    const end = locator.end_line && locator.end_line > locator.start_line ? locator.end_line : null;
    parts.push(end ? `L${locator.start_line}-L${end}` : `L${locator.start_line}`);
  }
  return parts.length > 0 ? parts.join(' · ') : '选中文本';
}

export function buildAnnotationFallbackSummary(annotations: ArtifactAnnotationOut[]): string {
  if (!annotations.length) return '';
  const first = annotations[0];
  const comment = first.comment.trim().slice(0, 40);
  if (annotations.length === 1) {
    return `批注《${first.filename}》：${comment}`;
  }
  return `批注《${first.filename}》等 ${annotations.length} 处修订：${comment}`;
}

function colLettersToIndex(letters: string): number {
  let result = 0;
  for (const ch of letters.toUpperCase()) {
    result = result * 26 + (ch.charCodeAt(0) - 64);
  }
  return result - 1;
}

function colIndexToLetters(index: number): string {
  let n = Math.max(0, Math.floor(index)) + 1;
  let out = '';
  while (n > 0) {
    const rem = (n - 1) % 26;
    out = String.fromCharCode(65 + rem) + out;
    n = Math.floor((n - 1) / 26);
  }
  return out;
}

export interface ParsedSpreadsheetRange {
  sheet_id: number;
  sheet_name: string | null;
  cell_range: string;
  start_row: number;
  start_col: number;
  end_row: number;
  end_col: number;
}

/** 将 A1 区域表达式（如 `B3:E8`、`C5`、`Sheet1!A1:D4`）规范化为 0 基行列边界。 */
export function parseA1Range(
  raw: string,
  defaultSheetId = 0,
  defaultSheetName?: string | null,
): ParsedSpreadsheetRange | null {
  const trimmed = raw.trim();
  if (!trimmed) return null;

  let sheetName = defaultSheetName?.trim() || null;
  let rangePart = trimmed;
  const bangIdx = trimmed.lastIndexOf('!');
  if (bangIdx > 0) {
    const prefix = trimmed
      .slice(0, bangIdx)
      .trim()
      .replace(/^'(.*)'$/, '$1')
      .replace(/''/g, "'");
    if (prefix) sheetName = prefix;
    rangePart = trimmed.slice(bangIdx + 1).trim();
  }

  const match = /^\$?([A-Za-z]{1,3})\$?(\d+)(?::\$?([A-Za-z]{1,3})\$?(\d+))?$/.exec(rangePart);
  if (!match) return null;

  const r1 = Number(match[2]) - 1;
  const c1 = colLettersToIndex(match[1]);
  const r2 = match[4] ? Number(match[4]) - 1 : r1;
  const c2 = match[3] ? colLettersToIndex(match[3]) : c1;
  if (!Number.isSafeInteger(r1) || !Number.isSafeInteger(r2) || r1 < 0 || r2 < 0 || c1 < 0 || c2 < 0) {
    return null;
  }

  const startRow = Math.min(r1, r2);
  const endRow = Math.max(r1, r2);
  const startCol = Math.min(c1, c2);
  const endCol = Math.max(c1, c2);
  const cellRange =
    startRow === endRow && startCol === endCol
      ? `${colIndexToLetters(startCol)}${startRow + 1}`
      : `${colIndexToLetters(startCol)}${startRow + 1}:${colIndexToLetters(endCol)}${endRow + 1}`;

  return {
    sheet_id: Math.max(0, defaultSheetId),
    sheet_name: sheetName,
    cell_range: cellRange,
    start_row: startRow,
    start_col: startCol,
    end_row: endRow,
    end_col: endCol,
  };
}

export function buildSpreadsheetLocator(
  parsed: ParsedSpreadsheetRange,
): ArtifactAnnotationLocator {
  return {
    sheet_id: parsed.sheet_id,
    sheet_name: parsed.sheet_name,
    cell_range: parsed.cell_range,
    start_row: parsed.start_row,
    start_col: parsed.start_col,
    end_row: parsed.end_row,
    end_col: parsed.end_col,
  };
}

export type AnnotationSender = (
  items: ArtifactAnnotationOut[],
  options: { clearDrafts: boolean },
) => Promise<void>;

const annotationSenders = new Map<string, AnnotationSender>();

/** 为指定会话/子智能体/协作群作用域注册「立即发送 / 一键发送修订」回调。 */
export function useRegisterAnnotationSender(scope: string | undefined, sender: AnnotationSender | null) {
  useEffect(() => {
    if (!scope || !sender) return;
    annotationSenders.set(scope, sender);
    return () => {
      if (annotationSenders.get(scope) === sender) {
        annotationSenders.delete(scope);
      }
    };
  }, [scope, sender]);
}

export async function dispatchAnnotationsForScope(
  scope: string,
  items: ArtifactAnnotationOut[],
  options: { clearDrafts: boolean },
): Promise<boolean> {
  const sender = annotationSenders.get(scope);
  if (!sender || !items.length) return false;
  await sender(items, options);
  return true;
}
