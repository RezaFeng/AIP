import { AttachmentPrimitive, ComposerPrimitive } from '@assistant-ui/react';
import { FileText, Loader2Icon, XIcon } from 'lucide-react';
import { isValidElement, useState, type FC, type PropsWithChildren } from 'react';
import { TooltipIconButton } from '@/components/assistant-ui/elements/tooltip-icon-button';
import { FileTypeIcon } from '@/components/FileTypeIcon';
import { Avatar, AvatarFallback, AvatarImage } from '@/components/ui/avatar';
import { Dialog, DialogContent, DialogTitle, DialogTrigger } from '@/components/ui/dialog';
import { cn } from '@/lib/utils';
import { formatBytes } from '@/utils/format';
import { useAttachmentState } from './attachment-state';

const AttachmentPreview: FC<{ src: string; name: string }> = ({ src, name }) => {
  const [isLoaded, setIsLoaded] = useState(false);
  return (
    <picture className="contents">
      <img
        src={src}
        alt={`预览 ${name}`}
        className={cn(
          'block h-auto max-h-[80vh] w-auto max-w-full rounded-sm object-contain transition-opacity duration-300 motion-reduce:transition-none',
          isLoaded
            ? 'aui-attachment-preview-image-loaded opacity-100'
            : 'aui-attachment-preview-image-loading opacity-0',
        )}
        onLoad={() => setIsLoaded(true)}
      />
    </picture>
  );
};

const AttachmentPreviewDialog: FC<PropsWithChildren<{ src: string | undefined; name: string }>> = ({
  children,
  src,
  name,
}) => {
  if (!src) return children;

  return (
    <Dialog>
      <DialogTrigger
        nativeButton={false}
        className="aui-attachment-preview-trigger cursor-zoom-in"
        render={isValidElement(children) ? children : <button type="button">{children}</button>}
      />
      <DialogContent className="aui-attachment-preview-dialog-content p-2 sm:max-w-3xl [&>button]:rounded-full [&>button]:bg-foreground/60 [&>button]:p-1 [&>button]:opacity-100 [&>button]:ring-0 [&>button]:hover:bg-foreground/80 [&_svg]:text-background">
        <DialogTitle className="aui-sr-only sr-only">预览 {name}</DialogTitle>
        <div className="aui-attachment-preview relative mx-auto flex max-h-[80dvh] w-full items-center justify-center overflow-hidden rounded-sm bg-background">
          <AttachmentPreview src={src} name={name} />
        </div>
      </DialogContent>
    </Dialog>
  );
};

const AttachmentThumb: FC<{ src: string | undefined }> = ({ src }) => (
  <Avatar className="aui-attachment-tile-avatar h-full w-full rounded-none after:hidden">
    <AvatarImage src={src} alt="" className="aui-attachment-tile-image rounded-none object-cover" />
    <AvatarFallback>
      <FileText className="aui-attachment-tile-fallback-icon size-6 stroke-[1.5] text-muted-foreground/80" />
    </AvatarFallback>
  </Avatar>
);

/** 输入区横向文件卡片。 */
const ComposerAttachmentCard: FC = () => {
  const {
    src,
    isImage,
    name,
    size,
    typeLabel,
    isUploading,
    uploadProgress,
    isError,
    errorMessage,
  } = useAttachmentState();

  const normalizedProgress =
    uploadProgress !== undefined
      ? Math.min(100, Math.max(0, Math.round(uploadProgress)))
      : undefined;
  const hasDeterminateProgress = normalizedProgress !== undefined && normalizedProgress > 0;

  const meta = isError
    ? (errorMessage ?? '上传失败')
    : isUploading
      ? hasDeterminateProgress
        ? `上传中 ${normalizedProgress}%`
        : '上传中…'
      : size !== undefined
        ? formatBytes(size)
        : typeLabel;

  const iconBox = (
    <span
      className={cn(
        'relative flex size-8 shrink-0 items-center justify-center overflow-hidden rounded-lg bg-background',
        src && 'cursor-zoom-in',
      )}
    >
      {isImage && src ? <AttachmentThumb src={src} /> : <FileTypeIcon name={name} size={16} />}
    </span>
  );

  return (
    <AttachmentPrimitive.Root
      data-slot="composer-attachment"
      data-state={isError ? 'error' : isUploading ? 'uploading' : 'done'}
      className={cn(
        'aui-attachment-root relative flex max-w-full items-center gap-2 overflow-hidden rounded-xl border p-2 transition-colors',
        isError
          ? 'border-[var(--nw-error-border)] bg-[var(--nw-error-bg)]'
          : 'border-border bg-muted/60',
      )}
    >
      {isImage && src ? (
        <AttachmentPreviewDialog src={src} name={name}>
          {iconBox}
        </AttachmentPreviewDialog>
      ) : (
        iconBox
      )}

      <div className="flex min-w-0 max-w-36 flex-col">
        <span
          className={cn('truncate text-xs font-medium text-foreground', isError && 'line-through')}
          title={name}
        >
          {name}
        </span>
        <span
          className={cn(
            'truncate text-xs',
            isError ? 'text-[var(--nw-error)]' : 'text-muted-foreground',
          )}
        >
          {meta}
        </span>
      </div>

      <span className="flex w-5 shrink-0 items-center justify-end">
        {isUploading ? (
          <Loader2Icon
            aria-label="上传中"
            className="size-3.5 animate-spin text-primary motion-reduce:animate-pulse"
          />
        ) : (
          <AttachmentPrimitive.Remove
            render={
              <TooltipIconButton
                tooltip={`移除 ${name}`}
                side="top"
                className="size-5 rounded-full text-muted-foreground hover:bg-accent hover:text-foreground"
              />
            }
          >
            <XIcon className="size-3" />
          </AttachmentPrimitive.Remove>
        )}
      </span>

      {isUploading && (
        <span aria-hidden className="absolute inset-x-0 bottom-0 h-0.5 bg-primary/15">
          <span
            className={cn(
              'block h-full bg-primary transition-[width] duration-150 motion-reduce:transition-none',
              !hasDeterminateProgress &&
                'w-full animate-pulse bg-primary/70 motion-reduce:animate-none',
            )}
            style={hasDeterminateProgress ? { width: `${normalizedProgress}%` } : undefined}
          />
        </span>
      )}
    </AttachmentPrimitive.Root>
  );
};

export const ComposerAttachments: FC = () => (
  <div
    data-slot="composer-attachments"
    className="aui-composer-attachments flex max-h-40 w-full flex-wrap items-center gap-2 overflow-y-auto empty:hidden"
  >
    <ComposerPrimitive.Attachments>
      {() => <ComposerAttachmentCard />}
    </ComposerPrimitive.Attachments>
  </div>
);
