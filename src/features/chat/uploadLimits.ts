import { useQuery } from '@tanstack/react-query';
import { useMemo } from 'react';
import { toast } from 'sonner';
import { platformApi } from '@/api/chat';
import { formatBytes } from '@/utils/format';
import { chatKeys } from './queries';

export const DEFAULT_UPLOAD_MAX_BYTES = 20 * 1024 * 1024;
export const DEFAULT_MAX_FILES = 5;

export interface UploadLimits {
  uploadMaxBytes: number;
  maxFiles: number;
}

/** 实时对齐后端 `/api/v2/platform/runtime-limits` 的上传单文件大小与数量上限。 */
export function useUploadLimits(): UploadLimits {
  const { data } = useQuery({
    queryKey: chatKeys.runtimeLimits,
    queryFn: platformApi.runtimeLimits,
    staleTime: 5 * 60 * 1000,
    retry: false,
  });

  return useMemo<UploadLimits>(
    () => ({
      uploadMaxBytes:
        data && data.upload_max_bytes > 0 ? data.upload_max_bytes : DEFAULT_UPLOAD_MAX_BYTES,
      maxFiles: data && data.max_files > 0 ? data.max_files : DEFAULT_MAX_FILES,
    }),
    [data],
  );
}

export interface FilterUploadOptions {
  maxBytes: number;
  maxFiles: number;
  /** 已挂载附件数；传入时按「追加附件」语境提示，未传入时按「单批上传」语境提示。 */
  existingCount?: number;
}

/** 上传前按后端动态限额前置过滤文件并给出中文提示。 */
export function filterUploadFiles(
  files: File[],
  { maxBytes, maxFiles, existingCount }: FilterUploadOptions,
): File[] {
  if (!files.length) return [];

  const oversized: File[] = [];
  const valid: File[] = [];
  for (const file of files) {
    if (file.size > maxBytes) oversized.push(file);
    else valid.push(file);
  }

  if (oversized.length === 1) {
    toast.warning(`「${oversized[0].name}」超过单文件大小上限（${formatBytes(maxBytes)}）`);
  } else if (oversized.length > 1) {
    toast.warning(
      `${oversized.length} 个文件超过单文件大小上限（${formatBytes(maxBytes)}），已跳过`,
    );
  }

  const isAppend = existingCount !== undefined;
  const room = Math.max(maxFiles - (existingCount ?? 0), 0);
  if (valid.length > room) {
    toast.warning(
      isAppend
        ? `最多添加 ${maxFiles} 个附件`
        : `单次最多上传 ${maxFiles} 个文件，已截取前 ${room} 个`,
    );
  }
  return valid.slice(0, room);
}
