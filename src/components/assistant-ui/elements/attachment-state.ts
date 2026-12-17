import { useAuiState } from '@assistant-ui/react';
import { useAttachmentSrc } from '@/hooks/use-attachment-src';

export function useAttachmentState() {
  const src = useAttachmentSrc();

  const isImage = useAuiState((s) => s.attachment.type === 'image');
  const name = useAuiState((s) => s.attachment.name);
  const size = useAuiState((s) => s.attachment.file?.size);
  const typeLabel = useAuiState((s) => {
    const type = s.attachment.type;
    switch (type) {
      case 'image':
        return '图片';
      case 'document':
        return '文档';
      case 'file':
        return '文件';
      default:
        return type;
    }
  });

  const uploadState = useAuiState((s) =>
    s.attachment.status.type === 'incomplete' && s.attachment.status.reason === 'error'
      ? 'error'
      : s.attachment.status.type === 'running' ||
          (s.optional.message?.submission !== undefined && s.attachment.status.type !== 'complete')
        ? 'uploading'
        : undefined,
  );
  const isUploading = uploadState === 'uploading';
  const isError = uploadState === 'error';

  const uploadProgress = useAuiState((s) =>
    s.attachment.status.type === 'running' && s.attachment.status.reason === 'uploading'
      ? s.attachment.status.progress
      : undefined,
  );

  const errorMessage = useAuiState((s) =>
    s.attachment.status.type === 'incomplete' && s.attachment.status.reason === 'error'
      ? (s.attachment.status.message ?? '上传失败')
      : undefined,
  );

  return {
    src,
    isImage,
    name,
    size,
    typeLabel,
    isUploading,
    uploadProgress,
    isError,
    errorMessage,
  };
}
