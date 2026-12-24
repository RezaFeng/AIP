import { AssistantRuntimeProvider, useExternalStoreRuntime } from '@assistant-ui/react';
import { createElement, useEffect, useMemo, useRef, useState, type ReactNode } from 'react';
import { toast } from 'sonner';
import type { Agent } from '@/api/agents';
import type { ArtifactAnnotationOut, FileRef, ThinkingMode } from '@/api/chat';
import type { SkillSummary } from '@/api/extensions';
import {
  chatAnnotationScope,
  getScopeDraftAnnotations,
  toAnnotationPayload,
  useAnnotationDraftStore,
} from '@/features/agent-runtime/annotationDraftStore';
import {
  createSessionAttachmentAdapter,
  extractAppendPayload,
} from '@/features/agent-runtime/attachmentAdapter';
import {
  buildChatEntries,
  convertChatEntry,
  type ChatEntry,
} from '@/features/agent-runtime/chatEntryAdapter';
import { parseMentionReferences } from '@/features/agent-runtime/MentionInput';
import type { Turn } from '@/features/agent-runtime/reply';
import type { ChatInput } from '@/features/agent-runtime/submit';
import { useUploadLimits } from '@/features/agent-runtime/uploadLimits';
import { useSessionReply } from './liveRuns';

export {
  createSessionAttachmentAdapter,
  extractAppendPayload,
} from '@/features/agent-runtime/attachmentAdapter';
export {
  buildChatEntries,
  convertChatEntry,
  type ArtifactsPartData,
  type ChatEntry,
  type NoticePartData,
  type ProcessPartData,
  type QueuedPartData,
} from '@/features/agent-runtime/chatEntryAdapter';

interface Options {
  sessionId: string | undefined;
  turns: Turn[];
  hiddenRunIds?: ReadonlySet<string>;
  isLoading: boolean;
  running: boolean;
  sendDisabled?: boolean;
  modelId: number | null;
  employees?: Agent[];
  skills?: SkillSummary[];
  mentionedAgentIds: number[];
  skillIds: number[];
  thinkingMode?: ThinkingMode | null;
  onNew: (
    input: ChatInput,
    attachments: FileRef[],
    annotationOuts?: ArtifactAnnotationOut[],
  ) => Promise<void>;
  onEdit: (turn: Turn, text: string) => Promise<void> | void;
  onReload: (turn: Turn) => Promise<void> | void;
  onCancel: () => Promise<void> | void;
}

/**
 * 独立包裹 AssistantRuntimeProvider：
 * 把高频变化的 useSessionReply 订阅隔离在 Provider 边界内，流式增量只驱动 assistant-ui
 * 内部单条在跑消息刷新，避免整个 ChatSession（顶栏、任务清单、工作区、输入框）逐帧重渲染。
 */
export function SessionRuntimeProvider({
  children,
  ...options
}: Options & { children: ReactNode }) {
  const runtime = useSessionRuntime(options);
  return createElement(AssistantRuntimeProvider, { runtime }, children);
}
export function useSessionRuntime({
  sessionId,
  turns,
  hiddenRunIds,
  isLoading,
  running,
  sendDisabled = false,
  modelId,
  employees = [],
  skills = [],
  mentionedAgentIds,
  skillIds,
  thinkingMode = null,
  onNew,
  onEdit,
  onReload,
  onCancel,
}: Options) {
  const uploadLimits = useUploadLimits();
  const [entryCache] = useState(() => new WeakMap<Turn, readonly [ChatEntry, ChatEntry]>());
  const [attachments] = useState(() => createSessionAttachmentAdapter());
  useEffect(() => {
    attachments.setLimits(uploadLimits);
  }, [attachments, uploadLimits]);
  const liveReply = useSessionReply(sessionId);

  const modelIdRef = useRef(modelId);
  const sessionIdRef = useRef(sessionId);
  const employeesRef = useRef(employees);
  const skillsRef = useRef(skills);
  const mentionedRef = useRef(mentionedAgentIds);
  const skillIdsRef = useRef(skillIds);
  const thinkingModeRef = useRef(thinkingMode);
  const onNewRef = useRef(onNew);
  useEffect(() => {
    modelIdRef.current = modelId;
    sessionIdRef.current = sessionId;
    employeesRef.current = employees;
    skillsRef.current = skills;
    mentionedRef.current = mentionedAgentIds;
    skillIdsRef.current = skillIds;
    thinkingModeRef.current = thinkingMode;
    onNewRef.current = onNew;
  }, [sessionId, modelId, employees, skills, mentionedAgentIds, skillIds, thinkingMode, onNew]);

  const messages = useMemo(
    () => buildChatEntries(turns, liveReply, entryCache, hiddenRunIds),
    [turns, liveReply, entryCache, hiddenRunIds],
  );

  return useExternalStoreRuntime<ChatEntry>({
    isLoading,
    isRunning: running,
    isSendDisabled: running || sendDisabled,
    messages,
    convertMessage: convertChatEntry,
    adapters: { attachments },
    onNew: async (msg) => {
      const scope = chatAnnotationScope(sessionIdRef.current);
      const draftAnnotations = getScopeDraftAnnotations(scope);
      const { input, attachments: optimisticFiles } = extractAppendPayload(
        msg,
        modelIdRef.current ?? undefined,
        mentionedRef.current,
        skillIdsRef.current,
        thinkingModeRef.current,
        { allowEmptyText: draftAnnotations.length > 0 },
      );
      const parsed = parseMentionReferences(input.text, {
        employees: employeesRef.current,
        skills: skillsRef.current,
      });
      const mergedAgentIds = [
        ...new Set([...(input.mentionedAgentIds ?? []), ...parsed.mentionedIds]),
      ].slice(0, 8);
      const mergedSkillIds = [...new Set([...(input.skillIds ?? []), ...parsed.skillIds])];
      const annotationOuts: ArtifactAnnotationOut[] = draftAnnotations.map((item) => ({
        artifact_id: item.artifact_id,
        filename: item.filename,
        media_type: item.media_type,
        kind: item.kind,
        locator: item.locator,
        quote: item.quote,
        prefix: item.prefix,
        suffix: item.suffix,
        comment: item.comment,
      }));
      const normalizedInput: ChatInput = {
        ...input,
        mentionedAgentIds: mergedAgentIds,
        skillIds: mergedSkillIds,
        ...(annotationOuts.length > 0 ? { annotations: toAnnotationPayload(annotationOuts) } : {}),
      };
      attachments.reset();
      try {
        await onNewRef.current(normalizedInput, optimisticFiles, annotationOuts);
        if (draftAnnotations.length > 0) {
          useAnnotationDraftStore.getState().clearScope(scope);
        }
      } catch (error) {
        toast.error((error as Error).message);
        throw error;
      }
    },
    onEdit: async (msg) => {
      const text = msg.content
        .filter((part): part is { type: 'text'; text: string } => part.type === 'text')
        .map((part) => part.text)
        .join('\n')
        .trim();
      const turn = turns.find((t) => t.question.id === msg.sourceId);
      if (turn && text) await onEdit(turn, text);
    },
    onReload: async (parentId) => {
      const turn = turns.find((t) => t.question.id === parentId);
      if (turn) await onReload(turn);
    },
    onCancel: async () => {
      await onCancel();
    },
  });
}
