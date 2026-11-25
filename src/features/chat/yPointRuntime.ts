import {
  useExternalStoreRuntime,
  type Attachment,
  type AttachmentAdapter,
  type CompleteAttachment,
  type PendingAttachment,
  type ThreadMessageLike,
} from '@assistant-ui/react';
import { useEffect, useMemo, useRef, useState } from 'react';
import { toast } from 'sonner';
import {
  artifactApi,
  terminalStates,
  type Artifact,
  type FileRef,
  type RunState,
} from '@/api/chat';
import { randomUuid } from '@/utils/id';
import { ACCEPT } from './Composer';
import { useLiveRuns } from './liveRuns';
import { answerOf, processSteps, type Reply, type Turn } from './reply';
import type { ChatInput } from './submit';

export type ChatEntry =
  { kind: 'user'; turn: Turn } | { kind: 'assistant'; turn: Turn; reply: Reply };

export interface ProcessPartData {
  reply: Reply;
}

export interface NoticePartData {
  state: RunState;
  failureCode: string | null;
}

export interface ArtifactsPartData {
  files: FileRef[];
}

function attachmentTypeOf(file: File): PendingAttachment['type'] {
  if (file.type.startsWith('image/')) return 'image';
  if (file.type === 'application/pdf' || file.name.toLowerCase().endsWith('.pdf'))
    return 'document';
  return 'file';
}

function createYPointAttachmentAdapter(): AttachmentAdapter {
  const uploaded = new Map<string, Artifact>();

  return {
    accept: ACCEPT,
    async *add({ file }) {
      const id = randomUuid();
      const base = {
        id,
        type: attachmentTypeOf(file),
        name: file.name,
        contentType: file.type || undefined,
        file,
      };
      yield {
        ...base,
        status: { type: 'running', reason: 'uploading', progress: 0 },
      };
      try {
        const [artifact] = await artifactApi.upload([file]);
        uploaded.set(id, artifact);
        yield {
          ...base,
          status: { type: 'requires-action', reason: 'composer-send' },
        };
      } catch (error) {
        const message = (error as Error).message || '上传失败';
        toast.error(`${file.name}：${message}`);
        yield {
          ...base,
          status: { type: 'incomplete', reason: 'error', message },
        };
      }
    },
    async remove(attachment: Attachment) {
      uploaded.delete(attachment.id);
    },
    async send(attachment: PendingAttachment): Promise<CompleteAttachment> {
      let artifact = uploaded.get(attachment.id);
      if (!artifact) {
        [artifact] = await artifactApi.upload([attachment.file]);
      }
      uploaded.delete(attachment.id);
      return {
        ...attachment,
        status: { type: 'complete' },
        content: [
          {
            type: 'file',
            data: artifact.id,
            mimeType: artifact.media_type,
            filename: artifact.filename,
          },
        ],
      };
    },
  };
}

/**
 * 构建供 assistant-ui 消费的扁平消息序列：
 * 已完成的历史轮次通过 WeakMap 按 Turn 引用缓存，流式 50ms 刷新时只重算正在生成的那一轮。
 */
export function buildChatEntries(
  turns: Turn[],
  liveReply: Reply | undefined,
  cache?: WeakMap<Turn, readonly [ChatEntry, ChatEntry]>,
): ChatEntry[] {
  const entries: ChatEntry[] = [];
  for (const turn of turns) {
    if (liveReply && turn.runId === liveReply.runId) {
      entries.push(
        { kind: 'user', turn },
        {
          kind: 'assistant',
          turn,
          reply: { ...liveReply, artifacts: turn.reply.artifacts },
        },
      );
      continue;
    }
    const cached = cache?.get(turn);
    if (cached) {
      entries.push(cached[0], cached[1]);
      continue;
    }
    const pair: readonly [ChatEntry, ChatEntry] = [
      { kind: 'user', turn },
      { kind: 'assistant', turn, reply: turn.reply },
    ];
    cache?.set(turn, pair);
    entries.push(pair[0], pair[1]);
  }
  return entries;
}

/** 将 y-point 的提问/回答条目映射为 assistant-ui ThreadMessageLike。 */
export function convertChatEntry(entry: ChatEntry): ThreadMessageLike {
  if (entry.kind === 'user') {
    const { turn } = entry;
    const createdAt = turn.question.createTime ? new Date(turn.question.createTime) : undefined;
    return {
      id: turn.question.id,
      role: 'user',
      content: [{ type: 'text', text: turn.question.content }],
      createdAt: createdAt && !Number.isNaN(createdAt.getTime()) ? createdAt : undefined,
      metadata: { custom: { turn } },
    };
  }

  const { turn, reply } = entry;
  const finished = terminalStates.has(reply.state);
  const parts: NonNullable<Exclude<ThreadMessageLike['content'], string>[number]>[] = [];

  if (processSteps(reply).length > 0 || (finished && reply.elapsedMs !== undefined)) {
    parts.push({
      type: 'data-y-point-process',
      id: `process-${reply.runId}`,
      data: { reply } satisfies ProcessPartData,
    });
  }
  const answer = answerOf(reply);
  if (answer.trim()) {
    parts.push({ type: 'text', text: answer });
  }
  if (reply.state === 'cancelled' || reply.state === 'failed' || reply.state === 'timed_out') {
    parts.push({
      type: 'data-y-point-notice',
      id: `notice-${reply.runId}`,
      data: { state: reply.state, failureCode: reply.failureCode } satisfies NoticePartData,
    });
  }
  if (reply.artifacts.length > 0) {
    parts.push({
      type: 'data-y-point-artifacts',
      id: `artifacts-${reply.runId}`,
      data: { files: reply.artifacts } satisfies ArtifactsPartData,
    });
  }

  const status = !finished
    ? ({ type: 'running' } as const)
    : reply.state === 'cancelled'
      ? ({ type: 'incomplete', reason: 'cancelled' } as const)
      : reply.state === 'failed' || reply.state === 'timed_out'
        ? ({ type: 'incomplete', reason: 'error' } as const)
        : ({ type: 'complete', reason: 'stop' } as const);

  return {
    id: `a-${turn.runId}`,
    role: 'assistant',
    content: parts,
    status,
    metadata: { custom: { turn, reply } },
  };
}

interface Options {
  sessionId: string;
  turns: Turn[];
  isLoading: boolean;
  running: boolean;
  sendDisabled?: boolean;
  modelId: number | null;
  onNew: (input: ChatInput) => Promise<void>;
  onEdit: (turn: Turn, text: string) => void;
  onReload: (turn: Turn) => void;
  onCancel: () => Promise<void> | void;
}

/** 将 y-point 历史与 liveRuns 实时状态桥接为 assistant-ui ExternalStoreRuntime。 */
export function useYPointRuntime({
  sessionId,
  turns,
  isLoading,
  running,
  sendDisabled = false,
  modelId,
  onNew,
  onEdit,
  onReload,
  onCancel,
}: Options) {
  const [entryCache] = useState(() => new WeakMap<Turn, readonly [ChatEntry, ChatEntry]>());
  const [attachments] = useState(createYPointAttachmentAdapter);
  const liveReply = useLiveRuns((s) => s.runs[sessionId]);

  const modelIdRef = useRef(modelId);
  const onNewRef = useRef(onNew);
  useEffect(() => {
    modelIdRef.current = modelId;
    onNewRef.current = onNew;
  }, [modelId, onNew]);

  const messages = useMemo(
    () => buildChatEntries(turns, liveReply, entryCache),
    [turns, liveReply, entryCache],
  );

  return useExternalStoreRuntime<ChatEntry>({
    isLoading,
    isRunning: running,
    isSendDisabled: running || sendDisabled,
    messages,
    convertMessage: convertChatEntry,
    adapters: { attachments },
    onNew: async (msg) => {
      const text = msg.content
        .filter((part): part is { type: 'text'; text: string } => part.type === 'text')
        .map((part) => part.text)
        .join('\n')
        .trim();
      if (!text) {
        toast.warning('请输入消息内容');
        throw new Error('请输入消息内容');
      }
      const files = (msg.attachments ?? []).flatMap((attachment) => {
        const part = attachment.content.find((c) => c.type === 'file');
        if (!part || typeof part.data !== 'string') return [];
        const mimeType = typeof part.mimeType === 'string' ? part.mimeType : '';
        return [{ id: part.data, inContext: !mimeType.startsWith('image/') }];
      });
      try {
        await onNewRef.current({
          text,
          modelId: modelIdRef.current ?? undefined,
          files,
        });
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
      if (turn && text) onEdit(turn, text);
    },
    onReload: async (parentId) => {
      const turn = turns.find((t) => t.question.id === parentId);
      if (turn) onReload(turn);
    },
    onCancel: async () => {
      await onCancel();
    },
  });
}
