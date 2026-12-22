import { useExternalStoreRuntime } from '@assistant-ui/react';
import { useEffect, useMemo, useRef, useState } from 'react';
import { toast } from 'sonner';
import type { FileRef, ThinkingMode } from '@/api/chat';
import {
  createSessionAttachmentAdapter,
  extractAppendPayload,
} from '@/features/agent-runtime/attachmentAdapter';
import {
  buildChatEntries,
  convertChatEntry,
  type ChatEntry,
} from '@/features/agent-runtime/chatEntryAdapter';
import type { Turn } from '@/features/agent-runtime/reply';
import type { ChatInput } from '@/features/agent-runtime/submit';
import { useUploadLimits } from '@/features/agent-runtime/uploadLimits';
import { useLiveRuns } from './liveRuns';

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
  mentionedAgentIds: number[];
  skillIds: number[];
  thinkingMode?: ThinkingMode | null;
  onNew: (input: ChatInput, attachments: FileRef[]) => Promise<void>;
  onEdit: (turn: Turn, text: string) => Promise<void> | void;
  onReload: (turn: Turn) => Promise<void> | void;
  onCancel: () => Promise<void> | void;
}

/** 将 y-point 历史与 liveRuns 实时状态桥接为 assistant-ui ExternalStoreRuntime。 */
export function useSessionRuntime({
  sessionId,
  turns,
  hiddenRunIds,
  isLoading,
  running,
  sendDisabled = false,
  modelId,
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
  const liveReply = useLiveRuns((s) => (sessionId ? s.runs[sessionId] : undefined));

  const modelIdRef = useRef(modelId);
  const mentionedRef = useRef(mentionedAgentIds);
  const skillIdsRef = useRef(skillIds);
  const thinkingModeRef = useRef(thinkingMode);
  const onNewRef = useRef(onNew);
  useEffect(() => {
    modelIdRef.current = modelId;
    mentionedRef.current = mentionedAgentIds;
    skillIdsRef.current = skillIds;
    thinkingModeRef.current = thinkingMode;
    onNewRef.current = onNew;
  }, [modelId, mentionedAgentIds, skillIds, thinkingMode, onNew]);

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
      const { input, attachments: optimisticFiles } = extractAppendPayload(
        msg,
        modelIdRef.current ?? undefined,
        mentionedRef.current,
        skillIdsRef.current,
        thinkingModeRef.current,
      );
      attachments.reset();
      try {
        await onNewRef.current(input, optimisticFiles);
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
