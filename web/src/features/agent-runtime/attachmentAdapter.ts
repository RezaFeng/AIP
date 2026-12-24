import type {
  AppendMessage,
  Attachment,
  AttachmentAdapter,
  CompleteAttachment,
  PendingAttachment,
} from '@assistant-ui/react';
import { toast } from 'sonner';
import {
  artifactApi,
  isAbortError,
  type Artifact,
  type FileRef,
  type ThinkingMode,
} from '@/api/chat';
import { formatBytes } from '@/utils/format';
import { randomUuid } from '@/utils/id';
import type { ChatInput } from './submit';
import {
  DEFAULT_IMAGE_UPLOAD_MAX_BYTES,
  DEFAULT_MAX_FILES,
  DEFAULT_UPLOAD_MAX_BYTES,
  isImageUploadFile,
  uploadMaxBytesForFile,
  type UploadLimits,
} from './uploadLimits';

interface SessionAttachmentAdapter extends AttachmentAdapter {
  reset: () => void;
  setLimits: (limits: UploadLimits) => void;
}

function attachmentTypeOf(file: File): PendingAttachment['type'] {
  if (file.type.startsWith('image/')) return 'image';
  if (file.type === 'application/pdf' || file.name.toLowerCase().endsWith('.pdf'))
    return 'document';
  return 'file';
}

export function createSessionAttachmentAdapter(): SessionAttachmentAdapter {
  const uploaded = new Map<string, Artifact>();
  const activeIds = new Set<string>();
  const controllers = new Map<string, AbortController>();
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

      const uploadPromise = artifactApi
        .uploadFile(file, {
          signal: controller.signal,
          onProgress: ({ percent }) => {
            if (percent > latestProgress) {
              latestProgress = percent;
              hasProgressUpdate = true;
              wake();
            }
          },
        })
        .then(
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

/** 一次遍历提取提交参数与乐观展示所需的附件列表。 */
export function extractAppendPayload(
  msg: Pick<AppendMessage, 'content' | 'attachments'>,
  modelId: number | undefined,
  mentionedAgentIds: number[],
  skillIds: number[],
  thinkingMode?: ThinkingMode | null,
  options?: { allowEmptyText?: boolean },
): { input: ChatInput; attachments: FileRef[] } {
  const text = msg.content
    .filter((part): part is { type: 'text'; text: string } => part.type === 'text')
    .map((part) => part.text)
    .join('\n')
    .trim();
  if (!text && !options?.allowEmptyText) {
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
