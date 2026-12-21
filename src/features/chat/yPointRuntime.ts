import {
  useExternalStoreRuntime,
  type AppendMessage,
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
  isAbortError,
  terminalStates,
  type Artifact,
  type FileRef,
  type RunState,
  type ThinkingMode,
} from '@/api/chat';
import { formatBytes } from '@/utils/format';
import { randomUuid } from '@/utils/id';
import { useLiveRuns } from './liveRuns';
import { answerOf, processSteps, type Reply, type Turn } from './reply';
import type { ChatInput } from './submit';
import {
  DEFAULT_IMAGE_UPLOAD_MAX_BYTES,
  DEFAULT_MAX_FILES,
  DEFAULT_UPLOAD_MAX_BYTES,
  isImageUploadFile,
  uploadMaxBytesForFile,
  useUploadLimits,
  type UploadLimits,
} from './uploadLimits';

export type ChatEntry =
  | { kind: 'user'; turn: Turn }
  | { kind: 'assistant'; turn: Turn; reply: Reply; queuedBehindActive?: boolean };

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

export interface QueuedPartData {
  runId: string;
  version?: number;
  initialText: string;
  isHandoff: boolean;
}

interface YPointAttachmentAdapter extends AttachmentAdapter {
  reset: () => void;
  setLimits: (limits: UploadLimits) => void;
}

function attachmentTypeOf(file: File): PendingAttachment['type'] {
  if (file.type.startsWith('image/')) return 'image';
  if (file.type === 'application/pdf' || file.name.toLowerCase().endsWith('.pdf'))
    return 'document';
  return 'file';
}

const MAX_CONCURRENT_ATTACHMENT_UPLOADS = 4;

/** 轻量并发闸门：避免一次性添加最多 20 个附件时占满浏览器同源连接池。 */
function createConcurrencyLimiter(limit: number) {
  let active = 0;
  const queue: Array<() => void> = [];

  const release = () => {
    active = Math.max(0, active - 1);
    const next = queue.shift();
    if (next) {
      active += 1;
      next();
    }
  };

  return async function run<T>(task: () => Promise<T>, signal?: AbortSignal): Promise<T> {
    if (signal?.aborted) {
      throw new DOMException('上传已取消', 'AbortError');
    }
    if (active < limit) {
      active += 1;
    } else {
      await new Promise<void>((resolve, reject) => {
        const onAbort = () => {
          const idx = queue.indexOf(grant);
          if (idx >= 0) queue.splice(idx, 1);
          reject(new DOMException('上传已取消', 'AbortError'));
        };
        const grant = () => {
          signal?.removeEventListener('abort', onAbort);
          resolve();
        };
        queue.push(grant);
        signal?.addEventListener('abort', onAbort, { once: true });
      });
    }
    try {
      return await task();
    } finally {
      release();
    }
  };
}

export function createYPointAttachmentAdapter(): YPointAttachmentAdapter {
  const uploaded = new Map<string, Artifact>();
  const activeIds = new Set<string>();
  const controllers = new Map<string, AbortController>();
  const runWithLimit = createConcurrencyLimiter(MAX_CONCURRENT_ATTACHMENT_UPLOADS);
  let limits: UploadLimits = {
    uploadMaxBytes: DEFAULT_UPLOAD_MAX_BYTES,
    imageUploadMaxBytes: DEFAULT_IMAGE_UPLOAD_MAX_BYTES,
    maxFiles: DEFAULT_MAX_FILES,
  };

  return {
    accept: '*',
    reset() {
      for (const controller of controllers.values()) {
        controller.abort();
      }
      controllers.clear();
      activeIds.clear();
      uploaded.clear();
    },
    setLimits(next) {
      limits = next;
    },
    async *add({ file }) {
      const { maxFiles } = limits;
      if (file.size <= 0) {
        toast.warning(`「${file.name}」为空文件，无法上传`);
        return;
      }
      const isImage = isImageUploadFile(file);
      const maxBytes = uploadMaxBytesForFile(file, limits);
      if (file.size > maxBytes) {
        toast.warning(
          isImage
            ? `「${file.name}」超过单张图片大小上限（${formatBytes(maxBytes)}）`
            : `「${file.name}」超过单文件大小上限（${formatBytes(maxBytes)}）`,
        );
        return;
      }
      if (activeIds.size >= maxFiles) {
        toast.warning(`最多添加 ${maxFiles} 个附件`);
        return;
      }
      const id = randomUuid();
      const controller = new AbortController();
      activeIds.add(id);
      controllers.set(id, controller);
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

      let latestProgress = 0;
      let hasProgressUpdate = false;
      let done = false;
      let artifact: Artifact | undefined;
      let uploadError: unknown;
      let notify: (() => void) | null = null;

      const wake = () => {
        const fn = notify;
        notify = null;
        fn?.();
      };

      const uploadPromise = runWithLimit(
        () =>
          artifactApi.uploadFile(file, {
            signal: controller.signal,
            onProgress: ({ percent }) => {
              if (percent > latestProgress) {
                latestProgress = percent;
                hasProgressUpdate = true;
                wake();
              }
            },
          }),
        controller.signal,
      ).then(
        (result) => {
          artifact = result;
          done = true;
          wake();
        },
        (error) => {
          uploadError = error;
          done = true;
          wake();
        },
      );

      try {
        while (!done) {
          if (hasProgressUpdate) {
            hasProgressUpdate = false;
            yield {
              ...base,
              status: { type: 'running', reason: 'uploading', progress: latestProgress },
            };
            continue;
          }
          await new Promise<void>((resolve) => {
            notify = resolve;
          });
        }
        await uploadPromise;
        if (uploadError !== undefined) throw uploadError;
        if (!activeIds.has(id) || controller.signal.aborted) return;
        if (!artifact) throw new Error('上传失败');
        uploaded.set(id, artifact);
        yield {
          ...base,
          status: { type: 'requires-action', reason: 'composer-send' },
        };
      } catch (error) {
        if (isAbortError(error) || controller.signal.aborted || !activeIds.has(id)) {
          return;
        }
        const message = (error as Error).message || '上传失败';
        toast.error(`${file.name}：${message}`);
        yield {
          ...base,
          status: { type: 'incomplete', reason: 'error', message },
        };
      } finally {
        if (!done && !controller.signal.aborted) controller.abort();
        controllers.delete(id);
      }
    },
    async remove(attachment: Attachment) {
      controllers.get(attachment.id)?.abort();
      controllers.delete(attachment.id);
      activeIds.delete(attachment.id);
      uploaded.delete(attachment.id);
    },
    async send(attachment: PendingAttachment): Promise<CompleteAttachment> {
      let artifact = uploaded.get(attachment.id);
      if (!artifact) {
        artifact = await artifactApi.uploadFile(attachment.file);
      }
      controllers.delete(attachment.id);
      activeIds.delete(attachment.id);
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
  const hasActiveLive = Boolean(liveReply && !terminalStates.has(liveReply.state));
  let hasPriorActive = false;

  for (const turn of turns) {
    if (liveReply && turn.runId === liveReply.runId) {
      const reply: Reply = {
        ...liveReply,
        agentId: liveReply.agentId ?? turn.reply.agentId,
        agentName: liveReply.agentName ?? turn.reply.agentName,
        handoffFromRunId: liveReply.handoffFromRunId ?? turn.reply.handoffFromRunId,
        handoffFromAgentName: liveReply.handoffFromAgentName ?? turn.reply.handoffFromAgentName,
        handoffReason: liveReply.handoffReason ?? turn.reply.handoffReason,
        artifacts: liveReply.artifacts.length > 0 ? liveReply.artifacts : turn.reply.artifacts,
        startedAt: liveReply.startedAt ?? turn.reply.startedAt,
        elapsedMs: liveReply.elapsedMs ?? turn.reply.elapsedMs,
      };
      entries.push(
        { kind: 'user', turn },
        { kind: 'assistant', turn, reply, queuedBehindActive: false },
      );
      if (!terminalStates.has(reply.state)) {
        hasPriorActive = true;
      }
      continue;
    }

    if (terminalStates.has(turn.reply.state)) {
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
      continue;
    }

    const queuedBehindActive = turn.reply.state === 'queued' && (hasPriorActive || hasActiveLive);
    entries.push(
      { kind: 'user', turn },
      { kind: 'assistant', turn, reply: turn.reply, queuedBehindActive },
    );
    hasPriorActive = true;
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

  const { turn, reply, queuedBehindActive } = entry;
  const finished = terminalStates.has(reply.state);
  const parts: NonNullable<Exclude<ThreadMessageLike['content'], string>[number]>[] = [];

  if (
    processSteps(reply).length > 0 ||
    reply.subagents.length > 0 ||
    (finished && reply.elapsedMs !== undefined)
  ) {
    parts.push({
      type: 'data-y-point-process',
      id: `process-${reply.runId}`,
      data: { reply } satisfies ProcessPartData,
    });
  }
  const answer = answerOf(reply);
  if (
    queuedBehindActive &&
    reply.state === 'queued' &&
    processSteps(reply).length === 0 &&
    !answer.trim()
  ) {
    parts.push({
      type: 'data-y-point-queued',
      id: `queued-${reply.runId}`,
      data: {
        runId: reply.runId,
        version: reply.version,
        initialText: turn.question.content,
        isHandoff: Boolean(turn.question.handoffFromRunId || reply.handoffFromRunId),
      } satisfies QueuedPartData,
    });
  }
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

/** 一次遍历提取提交参数与乐观展示所需的附件列表。 */
export function extractAppendPayload(
  msg: Pick<AppendMessage, 'content' | 'attachments'>,
  modelId: number | undefined,
  mentionedAgentIds: number[],
  skillIds: number[],
  thinkingMode?: ThinkingMode | null,
): { input: ChatInput; attachments: FileRef[] } {
  const text = msg.content
    .filter((part): part is { type: 'text'; text: string } => part.type === 'text')
    .map((part) => part.text)
    .join('\n')
    .trim();
  if (!text) {
    toast.warning('请输入提问内容');
    throw new Error('请输入提问内容');
  }

  const files: ChatInput['files'] = [];
  const attachments: FileRef[] = [];
  for (const attachment of msg.attachments ?? []) {
    const part = attachment.content.find((c) => c.type === 'file');
    if (!part || typeof part.data !== 'string') continue;
    const mediaType =
      (typeof part.mimeType === 'string' ? part.mimeType : attachment.contentType) ?? '';
    const inContext = !mediaType.startsWith('image/');
    files.push({ id: part.data, inContext });
    attachments.push({
      artifact_id: part.data,
      filename: part.filename ?? attachment.name ?? '附件',
      media_type: mediaType,
      byte_size: attachment.file?.size ?? 0,
      available: true,
      included_in_context: inContext,
    });
  }

  return {
    input: {
      text,
      modelId,
      files,
      ...(mentionedAgentIds.length > 0 ? { mentionedAgentIds } : {}),
      ...(skillIds.length > 0 ? { skillIds } : {}),
      ...(thinkingMode !== undefined ? { thinkingMode } : {}),
    },
    attachments,
  };
}

interface Options {
  sessionId: string | undefined;
  turns: Turn[];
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
export function useYPointRuntime({
  sessionId,
  turns,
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
  const [attachments] = useState(() => createYPointAttachmentAdapter());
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
