'use client';

import { type PropsWithChildren, useState, type FC, isValidElement } from 'react';
import { XIcon, PlusIcon, FileText, Loader2Icon, AlertCircleIcon } from 'lucide-react';
import { AttachmentPrimitive, ComposerPrimitive, MessagePrimitive } from '@assistant-ui/react';
import { Tooltip, TooltipContent, TooltipProvider, TooltipTrigger } from '@/components/ui/tooltip';
import { Dialog, DialogTitle, DialogContent, DialogTrigger } from '@/components/ui/dialog';
import { Avatar, AvatarImage, AvatarFallback } from '@/components/ui/avatar';
import { FileTypeIcon } from '@/components/fileType';
import { TooltipIconButton } from '@/components/assistant-ui/elements/tooltip-icon-button';
import { formatBytes } from '@/utils/format';
import { useAttachmentState } from './attachment-state';
import { cn } from '@/lib/utils';

type AttachmentPreviewProps = {
  src: string;
  name: string;
};

const AttachmentPreview: FC<AttachmentPreviewProps> = ({ src, name }) => {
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

type AttachmentPreviewDialogProps = PropsWithChildren<{
  src: string | undefined;
  name: string;
}>;

const AttachmentPreviewDialog: FC<AttachmentPreviewDialogProps> = ({ children, src, name }) => {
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
        <div className="aui-attachment-preview bg-background relative mx-auto flex max-h-[80dvh] w-full items-center justify-center overflow-hidden rounded-sm">
          <AttachmentPreview src={src} name={name} />
        </div>
      </DialogContent>
    </Dialog>
  );
};

const AttachmentThumb: FC<{ src: string | undefined }> = ({ src }) => {
  return (
    <Avatar className="aui-attachment-tile-avatar h-full w-full rounded-none after:hidden">
      <AvatarImage
        src={src}
        alt=""
        className="aui-attachment-tile-image rounded-none object-cover"
      />
      <AvatarFallback>
        <FileText className="aui-attachment-tile-fallback-icon text-muted-foreground/80 size-6 stroke-[1.5]" />
      </AvatarFallback>
    </Avatar>
  );
};

/** 输入区横向文件卡片（融合 /elements/composer-attachments 视觉规范与运行时原语）。 */
const ComposerAttachmentCard: FC = () => {
  const { src, isImage, name, size, typeLabel, isUploading, isError, errorMessage } =
    useAttachmentState();

  const meta = isError
    ? (errorMessage ?? '上传失败')
    : isUploading
      ? '上传中…'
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
        'aui-attachment-root relative flex max-w-full items-center gap-2.5 overflow-hidden rounded-[14px] border py-1.5 ps-1.5 pe-2.5 transition-colors',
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
            'truncate text-[11px]',
            isError ? 'text-[var(--nw-error)]' : 'text-muted-foreground',
          )}
        >
          {meta}
        </span>
      </div>

      <span className="ms-0.5 flex w-5 shrink-0 items-center justify-end">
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
        <span
          aria-hidden
          className="bg-primary/70 absolute inset-x-0 bottom-0 h-0.5 animate-pulse motion-reduce:animate-none"
        />
      )}
    </AttachmentPrimitive.Root>
  );
};

const AttachmentUI: FC = () => {
  const { isComposer, src, isImage, name, typeLabel, isUploading, isError, errorMessage } =
    useAttachmentState();

  if (isComposer) {
    return <ComposerAttachmentCard />;
  }

  return (
    <TooltipProvider>
      <Tooltip>
        <AttachmentPrimitive.Root
          className={cn(
            'aui-attachment-root relative',
            isImage && 'aui-attachment-root-message only:*:first:size-24',
          )}
        >
          <AttachmentPreviewDialog src={src} name={name}>
            <TooltipTrigger
              render={
                <div
                  className={cn(
                    'aui-attachment-tile bg-muted hover:after:bg-foreground/10 focus-visible:ring-ring/50 relative size-14 overflow-hidden rounded-[calc(var(--composer-radius,1rem)-var(--composer-padding,8px))] transition-transform outline-none after:pointer-events-none after:absolute after:inset-0 after:rounded-[inherit] after:ring-1 after:ring-black/10 after:transition-colors after:ring-inset focus-visible:ring-1 motion-reduce:transition-none dark:after:ring-white/10',
                    src ? 'cursor-zoom-in active:scale-[0.96]' : 'cursor-default',
                    isError && 'after:ring-destructive/60 dark:after:ring-destructive/60',
                  )}
                  role={src ? 'button' : 'group'}
                  tabIndex={0}
                  aria-label={`${src ? `预览 ${name}` : `${typeLabel}附件 ${name}`}${
                    isError ? '，上传失败' : isUploading ? '，上传中' : ''
                  }`}
                />
              }
            >
              <AttachmentThumb src={src} />
              {isUploading && (
                <div
                  aria-hidden="true"
                  className="aui-attachment-tile-uploading bg-background/60 absolute inset-0 flex items-center justify-center backdrop-blur-[2px]"
                >
                  <Loader2Icon className="text-muted-foreground size-4 animate-spin motion-reduce:animate-pulse" />
                </div>
              )}
              {isError && (
                <div
                  aria-hidden="true"
                  className="aui-attachment-tile-error bg-background/70 absolute inset-0 flex items-center justify-center backdrop-blur-[2px]"
                >
                  <AlertCircleIcon className="text-destructive size-4" />
                </div>
              )}
            </TooltipTrigger>
          </AttachmentPreviewDialog>
        </AttachmentPrimitive.Root>
        <TooltipContent side="top">
          <AttachmentPrimitive.Name />
          {errorMessage && <p className="aui-attachment-error-message">{errorMessage}</p>}
        </TooltipContent>
      </Tooltip>
    </TooltipProvider>
  );
};

export const UserMessageAttachments: FC = () => {
  return (
    <div className="aui-user-message-attachments-end col-span-full col-start-1 row-start-1 flex w-full flex-row flex-wrap justify-end gap-2 empty:hidden">
      <MessagePrimitive.Attachments>{() => <AttachmentUI />}</MessagePrimitive.Attachments>
    </div>
  );
};

export const ComposerAttachments: FC = () => {
  return (
    <div
      data-slot="composer-attachments"
      className="aui-composer-attachments flex max-h-40 w-full flex-wrap items-center gap-2 overflow-y-auto empty:hidden"
    >
      <ComposerPrimitive.Attachments>{() => <AttachmentUI />}</ComposerPrimitive.Attachments>
    </div>
  );
};

export const ComposerAddAttachment: FC = () => {
  return (
    <ComposerPrimitive.AddAttachment
      render={
        <TooltipIconButton
          tooltip="添加附件"
          side="bottom"
          variant="ghost"
          size="icon"
          className="aui-composer-add-attachment text-muted-foreground hover:text-foreground hover:bg-muted-foreground/15 dark:border-muted-foreground/15 dark:hover:bg-muted-foreground/30 size-7 rounded-full active:scale-[0.96] motion-reduce:transition-none"
          aria-label="添加附件"
        />
      }
    >
      <PlusIcon className="aui-attachment-add-icon size-4" />
    </ComposerPrimitive.AddAttachment>
  );
};
