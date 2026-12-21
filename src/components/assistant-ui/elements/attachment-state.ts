import { useAuiState } from '@assistant-ui/react';
import { useShallow } from 'zustand/react/shallow';
import { useAttachmentSrc } from '@/hooks/use-attachment-src';

export function useAttachmentState() {
  const src = useAttachmentSrc();
  const state = useAuiState(
    useShallow((s) => {
      const { type, name, file, status } = s.attachment;
      const typeLabel =
        type === 'image' ? '图片' : type === 'document' ? '文档' : type === 'file' ? '文件' : type;
      const isError = status.type === 'incomplete' && status.reason === 'error';
      const isUploading =
        status.type === 'running' ||
        (s.optional.message?.submission !== undefined && status.type !== 'complete');
      return {
        isImage: type === 'image',
        name,
        size: file?.size,
        typeLabel,
        isUploading,
        isError,
        uploadProgress:
          status.type === 'running' && status.reason === 'uploading' ? status.progress : undefined,
        errorMessage: isError ? (status.message ?? '上传失败') : undefined,
      };
    }),
  );
  return { src, ...state };
}
