import { useQuery } from '@tanstack/react-query';
import { useMemo } from 'react';
import { toast } from 'sonner';
import { platformApi } from '@/api/chat';
import { catalogKeys } from '@/hooks/useCatalogQueries';
import { formatBytes } from '@/utils/format';

export const DEFAULT_UPLOAD_MAX_BYTES = 100 * 1024 * 1024;
export const DEFAULT_IMAGE_UPLOAD_MAX_BYTES = 20 * 1024 * 1024;
export const DEFAULT_MAX_FILES = 20;

const IMAGE_FILE_EXT_RE = /\.(png|jpe?g|webp|gif|bmp|avif|heic|heif)$/i;

export interface UploadLimits {
  uploadMaxBytes: number;
  imageUploadMaxBytes: number;
  maxFiles: number;
}

/** 按 MIME 类型或后缀判断是否为图片类文件（与后端图片单文件上限策略对齐）。 */
export function isImageUploadFile(file: Pick<File, 'name' | 'type'>): boolean {
  if (file.type.toLowerCase().startsWith('image/')) return true;
  return IMAGE_FILE_EXT_RE.test(file.name);
}

/** 计算单个文件对应的有效字节上限：图片走 imageUploadMaxBytes，普通文件走 uploadMaxBytes。 */
export function uploadMaxBytesForFile(
  file: Pick<File, 'name' | 'type'>,
  limits: Pick<UploadLimits, 'uploadMaxBytes' | 'imageUploadMaxBytes'>,
): number {
  return isImageUploadFile(file)
    ? Math.min(limits.imageUploadMaxBytes, limits.uploadMaxBytes)
    : limits.uploadMaxBytes;
}

/** 实时对齐后端 `/api/v2/platform/runtime-limits` 的上传单文件大小与数量上限。 */
export function useUploadLimits(): UploadLimits {
  const { data } = useQuery({
    queryKey: catalogKeys.runtimeLimits,
    queryFn: platformApi.runtimeLimits,
    staleTime: 5 * 60 * 1000,
    retry: false,
  });

  return useMemo<UploadLimits>(() => {
    const uploadMaxBytes =
      data && data.upload_max_bytes > 0 ? data.upload_max_bytes : DEFAULT_UPLOAD_MAX_BYTES;
    const rawImageMaxBytes =
      data && data.image_upload_max_bytes > 0
        ? data.image_upload_max_bytes
        : DEFAULT_IMAGE_UPLOAD_MAX_BYTES;
    return {
      uploadMaxBytes,
      imageUploadMaxBytes: Math.min(rawImageMaxBytes, uploadMaxBytes),
      maxFiles: data && data.max_files > 0 ? data.max_files : DEFAULT_MAX_FILES,
    };
  }, [data]);
}

export interface FilterUploadOptions {
  maxBytes: number;
  imageMaxBytes?: number;
  maxFiles: number;
  /** 已挂载附件数；传入时按「追加附件」语境提示，未传入时按「单批上传」语境提示。 */
  existingCount?: number;
}

/** 上传前按后端动态限额前置过滤文件并给出中文提示。 */
export function filterUploadFiles(
  files: File[],
  { maxBytes, imageMaxBytes, maxFiles, existingCount }: FilterUploadOptions,
): File[] {
  if (!files.length) return [];

  const effectiveImageMaxBytes = Math.min(
    imageMaxBytes ?? DEFAULT_IMAGE_UPLOAD_MAX_BYTES,
    maxBytes,
  );
  const emptyFiles: File[] = [];
  const oversizedImages: File[] = [];
  const oversizedFiles: File[] = [];
  const valid: File[] = [];

  for (const file of files) {
    if (file.size <= 0) {
      emptyFiles.push(file);
      continue;
    }
    const isImage = isImageUploadFile(file);
    const limit = isImage ? effectiveImageMaxBytes : maxBytes;
    if (file.size > limit) {
      if (isImage) oversizedImages.push(file);
      else oversizedFiles.push(file);
    } else {
      valid.push(file);
    }
  }

  if (emptyFiles.length === 1) {
    toast.warning(`「${emptyFiles[0].name}」为空文件，已跳过`);
  } else if (emptyFiles.length > 1) {
    toast.warning(`${emptyFiles.length} 个空文件已跳过`);
  }

  if (oversizedImages.length > 0 && oversizedFiles.length > 0) {
    toast.warning(
      `${oversizedImages.length + oversizedFiles.length} 个文件超过大小上限（图片 ${formatBytes(effectiveImageMaxBytes)}，文件 ${formatBytes(maxBytes)}），已跳过`,
    );
  } else if (oversizedImages.length === 1) {
    toast.warning(
      `「${oversizedImages[0].name}」超过单张图片大小上限（${formatBytes(effectiveImageMaxBytes)}）`,
    );
  } else if (oversizedImages.length > 1) {
    toast.warning(
      `${oversizedImages.length} 张图片超过单张图片大小上限（${formatBytes(effectiveImageMaxBytes)}），已跳过`,
    );
  } else if (oversizedFiles.length === 1) {
    toast.warning(`「${oversizedFiles[0].name}」超过单文件大小上限（${formatBytes(maxBytes)}）`);
  } else if (oversizedFiles.length > 1) {
    toast.warning(
      `${oversizedFiles.length} 个文件超过单文件大小上限（${formatBytes(maxBytes)}），已跳过`,
    );
  }

  const isAppend = existingCount !== undefined;
  const room = Math.max(maxFiles - (existingCount ?? 0), 0);
  if (valid.length > room) {
    toast.warning(
      isAppend
        ? `最多添加 ${maxFiles} 个附件`
        : room > 0
          ? `单次最多上传 ${maxFiles} 个文件，已截取前 ${room} 个`
          : `单次最多上传 ${maxFiles} 个文件`,
    );
  }
  return valid.slice(0, room);
}
