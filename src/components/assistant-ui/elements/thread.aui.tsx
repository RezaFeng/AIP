import {
  spring,
  toCssTiming,
  transition as motionTransition,
  useShouldReduceMotion,
  useTempoTransition,
} from '@animate-ui/react/utils/motion';
import {
  AuiIf,
  type AssistantState,
  ComposerPrimitive,
  MessagePrimitive,
  ThreadPrimitive,
  useAuiState,
} from '@assistant-ui/react';
import { ArrowUpIcon, MicIcon, PlayIcon, SquareIcon } from 'lucide-react';
import {
  createContext,
  useContext,
  useEffect,
  useLayoutEffect,
  useRef,
  type ComponentType,
  type FC,
  type ReactNode,
  type Ref,
  type UIEventHandler,
} from 'react';
import { ComposerAttachments } from '@/components/assistant-ui/elements/attachment.aui';
import { TooltipIconButton } from '@/components/assistant-ui/elements/tooltip-icon-button';
import { Button } from '@/components/ui/button';
import { Skeleton } from '@/components/ui/skeleton';
import { cn } from '@/lib/utils';

const shouldShowComposerResume = (s: AssistantState) =>
  !!s.thread.canResume && s.composer.type === 'thread' && s.composer.isEmpty;

/**
 * Thread 可覆盖插槽，供接入自定义消息气泡、滚底按钮与输入框扩展；
 * 调用方请保持 `components` 对象引用稳定，避免消息子树频繁重挂载。
 */
export type ThreadComponents = {
  UserMessage?: ComponentType | undefined;
  AssistantMessage?: ComponentType | undefined;
  Welcome?: ComponentType | undefined;
  ScrollToBottom?: ComponentType | undefined;
  ComposerTop?: ComponentType | undefined;
  ComposerInput?:
    ComponentType<{ autoFocus: boolean; placeholder?: string | undefined }> | undefined;
  ComposerActionStart?: ComponentType | undefined;
  ComposerActionEnd?: ComponentType | undefined;
};

/**
 * 允许运行中继续输入（如子智能体中途补充引导）时的原生停止动作：
 * 输入为空时原地显示原生蓝色圆形停止按钮，输入文字后原地切换为原生发送按钮。
 */
export interface ComposerCancelAction {
  onCancel: () => void;
  cancelling?: boolean | undefined;
}

export type ThreadProps = {
  components?: ThreadComponents | undefined;
  autoFocus?: boolean | undefined;
  turnAnchor?: 'top' | 'bottom' | undefined;
  placeholder?: string | undefined;
  cancelAction?: ComposerCancelAction | undefined;
  viewportRef?: Ref<HTMLDivElement> | undefined;
  onViewportScroll?: UIEventHandler<HTMLDivElement> | undefined;
  beforeMessages?: ReactNode | undefined;
  overlay?: ReactNode | undefined;
  messageGroupClassName?: string | undefined;
};

const EMPTY_COMPONENTS: ThreadComponents = {};
const ThreadComponentsContext = createContext<ThreadComponents>(EMPTY_COMPONENTS);

const isNewChatView = (s: AssistantState) =>
  s.thread.messages.length === 0 && (!s.thread.isLoading || s.threads.isLoading);

const isHistoryLoadingView = (s: AssistantState) =>
  s.thread.messages.length === 0 &&
  s.thread.isLoading &&
  !s.thread.isDisabled &&
  !s.threads.isLoading;

const ThreadHistorySkeleton: FC = () => (
  <div data-slot="aui_thread-history-skeleton" role="status" className="flex flex-col gap-y-6 pb-6">
    <span className="sr-only">正在加载对话</span>
    <Skeleton className="ml-auto h-11 w-[min(340px,80%)] rounded-2xl motion-reduce:animate-none" />
    <div className="flex flex-col gap-y-2">
      <Skeleton className="h-4 w-11/12 motion-reduce:animate-none" />
      <Skeleton className="h-4 w-4/5 motion-reduce:animate-none" />
      <Skeleton className="h-4 w-3/5 motion-reduce:animate-none" />
    </div>
    <Skeleton className="ml-auto h-9 w-1/3 rounded-xl motion-reduce:animate-none" />
    <div className="flex flex-col gap-y-2">
      <Skeleton className="h-4 w-10/12 motion-reduce:animate-none" />
      <Skeleton className="h-4 w-2/3 motion-reduce:animate-none" />
    </div>
  </div>
);

export const Thread: FC<ThreadProps> = ({
  components = EMPTY_COMPONENTS,
  autoFocus = true,
  turnAnchor = 'top',
  placeholder,
  cancelAction,
  viewportRef,
  onViewportScroll,
  beforeMessages,
  overlay,
  messageGroupClassName,
}) => {
  const isEmpty = useAuiState(isNewChatView);

  return (
    <ThreadComponentsContext.Provider value={components}>
      <ThreadRoot
        isEmpty={isEmpty}
        autoFocus={autoFocus}
        turnAnchor={turnAnchor}
        placeholder={placeholder}
        cancelAction={cancelAction}
        viewportRef={viewportRef}
        onViewportScroll={onViewportScroll}
        beforeMessages={beforeMessages}
        overlay={overlay}
        messageGroupClassName={messageGroupClassName}
      />
    </ThreadComponentsContext.Provider>
  );
};

const ThreadRoot: FC<{
  isEmpty: boolean;
  autoFocus: boolean;
  turnAnchor: 'top' | 'bottom';
  placeholder?: string | undefined;
  cancelAction?: ComposerCancelAction | undefined;
  viewportRef?: Ref<HTMLDivElement> | undefined;
  onViewportScroll?: UIEventHandler<HTMLDivElement> | undefined;
  beforeMessages?: ReactNode | undefined;
  overlay?: ReactNode | undefined;
  messageGroupClassName?: string | undefined;
}> = ({
  isEmpty,
  autoFocus,
  turnAnchor,
  placeholder,
  cancelAction,
  viewportRef,
  onViewportScroll,
  beforeMessages,
  overlay,
  messageGroupClassName,
}) => {
  const { Welcome, ScrollToBottom, ComposerTop } = useContext(ThreadComponentsContext);
  const footerRef = useRef<HTMLDivElement>(null);
  const messagesRef = useRef<HTMLDivElement>(null);
  const wasEmptyRef = useRef(isEmpty);
  const lastEmptyBottomRef = useRef<number | null>(null);
  const sinkAnimRef = useRef<Animation | null>(null);
  const revealAnimRef = useRef<Animation | null>(null);
  const reduce = useShouldReduceMotion();
  const sinkTransition = useTempoTransition(spring.slide);
  const revealTransition = useTempoTransition(motionTransition.reveal);

  useLayoutEffect(() => {
    if (!isEmpty) return;
    const footerEl = footerRef.current;
    if (!footerEl) return;
    const measure = () => {
      const target =
        footerEl.querySelector<HTMLElement>('[data-slot="aui_composer-shell"]') ?? footerEl;
      lastEmptyBottomRef.current = target.getBoundingClientRect().bottom;
    };
    measure();
    const observer = new ResizeObserver(measure);
    observer.observe(footerEl);
    if (footerEl.parentElement) observer.observe(footerEl.parentElement);
    window.addEventListener('resize', measure);
    return () => {
      observer.disconnect();
      window.removeEventListener('resize', measure);
    };
  }, [isEmpty]);

  useLayoutEffect(() => {
    const wasEmpty = wasEmptyRef.current;
    wasEmptyRef.current = isEmpty;
    if (!wasEmpty || isEmpty) return;

    sinkAnimRef.current?.cancel();
    revealAnimRef.current?.cancel();
    const fromBottom = lastEmptyBottomRef.current;
    lastEmptyBottomRef.current = null;

    const footerEl = footerRef.current;
    if (!reduce && footerEl && fromBottom !== null) {
      const target =
        footerEl.querySelector<HTMLElement>('[data-slot="aui_composer-shell"]') ?? footerEl;
      const toBottom = target.getBoundingClientRect().bottom;
      const deltaY = fromBottom - toBottom;
      if (deltaY < -8) {
        sinkAnimRef.current = footerEl.animate(
          [{ transform: `translateY(${deltaY}px)` }, { transform: 'translateY(0px)' }],
          toCssTiming(sinkTransition),
        );
      }
    }

    const messagesEl = messagesRef.current;
    if (messagesEl && messagesEl.childElementCount > 0) {
      revealAnimRef.current = messagesEl.animate(
        reduce
          ? [{ opacity: 0 }, { opacity: 1 }]
          : [
              { opacity: 0, transform: 'translateY(12px)' },
              { opacity: 1, transform: 'translateY(0px)' },
            ],
        toCssTiming(revealTransition),
      );
    }
  }, [isEmpty, reduce, sinkTransition, revealTransition]);

  useEffect(
    () => () => {
      sinkAnimRef.current?.cancel();
      revealAnimRef.current?.cancel();
    },
    [],
  );

  return (
    <ThreadPrimitive.Root
      className="aui-root aui-thread-root @container relative flex h-full min-h-0 flex-col overflow-hidden bg-transparent"
      style={{
        ['--thread-max-width' as string]: 'var(--nw-content-width)',
        ['--composer-bg' as string]: 'var(--card)',
        ['--composer-radius' as string]: '1rem',
        ['--composer-padding' as string]: '0.75rem',
      }}
    >
      <ThreadPrimitive.Viewport
        ref={viewportRef}
        onScroll={onViewportScroll}
        turnAnchor={turnAnchor}
        data-slot="aui_thread-viewport"
        className="relative flex min-h-0 flex-1 flex-col overflow-x-hidden overflow-y-auto"
      >
        <div
          className={cn(
            'mx-auto flex w-full max-w-[calc(var(--thread-max-width)+48px)] flex-1 flex-col px-3 md:px-6',
            isEmpty ? 'justify-center pt-4 pb-20 sm:pb-28 md:pb-36' : 'pt-6',
          )}
        >
          {Welcome && (
            <AuiIf condition={isNewChatView}>
              <Welcome />
            </AuiIf>
          )}
          <AuiIf condition={isHistoryLoadingView}>
            <ThreadHistorySkeleton />
          </AuiIf>
          {beforeMessages}

          <div
            ref={messagesRef}
            data-slot="aui_message-group"
            className={cn('flex flex-col gap-6 pb-8 empty:hidden', messageGroupClassName)}
          >
            <ThreadPrimitive.Messages>{() => <ThreadMessage />}</ThreadPrimitive.Messages>
          </div>

          <ThreadPrimitive.ViewportFooter
            ref={footerRef}
            className={cn(
              'aui-thread-viewport-footer relative flex flex-col overflow-visible',
              isEmpty
                ? 'gap-4 bg-transparent pb-4 md:pb-6'
                : 'sticky bottom-0 z-10 mt-auto bg-background/75 pt-1 pb-[max(0.75rem,env(safe-area-inset-bottom))] backdrop-blur-md before:pointer-events-none before:absolute before:inset-x-0 before:-top-5 before:h-5 before:bg-gradient-to-b before:from-transparent before:to-background/75 md:pb-4',
            )}
          >
            {ScrollToBottom && <ScrollToBottom />}
            {ComposerTop && <ComposerTop />}
            <Composer autoFocus={autoFocus} placeholder={placeholder} cancelAction={cancelAction} />
          </ThreadPrimitive.ViewportFooter>
        </div>
      </ThreadPrimitive.Viewport>
      {overlay}
    </ThreadPrimitive.Root>
  );
};

const ThreadMessage: FC = () => {
  const { UserMessage, AssistantMessage } = useContext(ThreadComponentsContext);
  const role = useAuiState((s) => s.message.role);
  const isEditing = useAuiState((s) => s.message.composer.isEditing);

  if (isEditing) return <EditComposer />;
  if (role === 'user') return UserMessage ? <UserMessage /> : null;
  return AssistantMessage ? <AssistantMessage /> : null;
};

const Composer: FC<{
  autoFocus: boolean;
  placeholder?: string | undefined;
  cancelAction?: ComposerCancelAction | undefined;
}> = ({ autoFocus, placeholder, cancelAction }) => {
  const { ComposerInput } = useContext(ThreadComponentsContext);
  return (
    <ComposerPrimitive.Root className="aui-composer-root relative flex w-full flex-col">
      <ComposerPrimitive.AttachmentDropzone asChild>
        <div
          data-slot="aui_composer-shell"
          className="@container/composer relative flex w-full min-w-0 cursor-text flex-col gap-2 rounded-(--composer-radius) border border-border bg-card/92 px-3 pt-3 pb-3 shadow-[var(--nw-composer-shadow)] backdrop-blur-md transition-[border-color,box-shadow] focus-within:border-[var(--nw-primary-border)] focus-within:shadow-[var(--nw-composer-focus-shadow)] data-[dragging=true]:border-dashed data-[dragging=true]:border-ring data-[dragging=true]:bg-[color-mix(in_oklab,var(--color-accent)_50%,var(--color-background))] @sm/composer:px-4 @sm/composer:pt-4 @sm/composer:pb-3"
        >
          <ComposerAttachments />
          {ComposerInput ? (
            <ComposerInput autoFocus={autoFocus} placeholder={placeholder} />
          ) : (
            <ComposerPrimitive.Input
              placeholder={placeholder ?? '输入消息...'}
              className="aui-composer-input max-h-[220px] min-h-[68px] w-full resize-none bg-transparent text-sm leading-6 caret-primary outline-none placeholder:text-muted-foreground @sm/composer:min-h-[84px]"
              rows={3}
              maxRows={9}
              autoFocus={autoFocus}
              enterKeyHint="send"
              aria-label="输入消息"
            />
          )}
          <ComposerAction cancelAction={cancelAction} />
        </div>
      </ComposerPrimitive.AttachmentDropzone>
    </ComposerPrimitive.Root>
  );
};

const ComposerAction: FC<{ cancelAction?: ComposerCancelAction | undefined }> = ({
  cancelAction,
}) => {
  const { ComposerActionStart, ComposerActionEnd } = useContext(ThreadComponentsContext);
  const isSending = useAuiState(
    (s) =>
      s.composer.submission !== undefined && !(s.thread.isRunning && s.thread.capabilities.cancel),
  );
  const hasText = useAuiState((s) => s.composer.text.trim().length > 0);
  const hasUploadingAttachment = useAuiState((s) =>
    s.composer.attachments.some((a) => a.status.type === 'running'),
  );
  const showSteerCancel = Boolean(cancelAction && !hasText);

  return (
    <div className="aui-composer-action-wrapper relative mt-1 flex min-w-0 items-center justify-between gap-2">
      {ComposerActionStart && (
        <div className="aui-composer-action-start flex shrink-0 items-center gap-2">
          <ComposerActionStart />
        </div>
      )}
      <div className="flex min-w-0 flex-1 items-center justify-end gap-2">
        {ComposerActionEnd && <ComposerActionEnd />}
        <AuiIf condition={(s) => s.thread.capabilities.dictation}>
          <AuiIf condition={(s) => s.composer.dictation == null}>
            <ComposerPrimitive.Dictate asChild>
              <TooltipIconButton
                tooltip="语音输入"
                side="bottom"
                type="button"
                variant="ghost"
                size="icon-sm"
                className="aui-composer-dictate shrink-0 rounded-full text-muted-foreground hover:text-foreground"
                aria-label="开始语音输入"
              >
                <MicIcon className="aui-composer-dictate-icon size-4" />
              </TooltipIconButton>
            </ComposerPrimitive.Dictate>
          </AuiIf>
          <AuiIf condition={(s) => s.composer.dictation != null}>
            <ComposerPrimitive.StopDictation asChild>
              <TooltipIconButton
                tooltip="停止录音"
                side="bottom"
                type="button"
                variant="ghost"
                size="icon-sm"
                className="aui-composer-stop-dictation shrink-0 rounded-full text-destructive"
                aria-label="停止语音输入"
              >
                <SquareIcon className="aui-composer-stop-dictation-icon size-3.5 animate-pulse fill-current motion-reduce:animate-none" />
              </TooltipIconButton>
            </ComposerPrimitive.StopDictation>
          </AuiIf>
        </AuiIf>
        {showSteerCancel && cancelAction ? (
          <Button
            type="button"
            variant="default"
            size="icon-sm"
            loading={cancelAction.cancelling}
            onClick={cancelAction.onCancel}
            className="aui-composer-cancel shrink-0 rounded-full"
            aria-label="停止生成"
          >
            {!cancelAction.cancelling && (
              <SquareIcon className="aui-composer-cancel-icon size-3.5 fill-current" />
            )}
          </Button>
        ) : (
          <>
            <AuiIf
              condition={(s) =>
                (!s.composer.canCancel ||
                  (s.thread.voice !== undefined && s.composer.submission === undefined)) &&
                !shouldShowComposerResume(s)
              }
            >
              <ComposerPrimitive.Send asChild disabled={!hasText || hasUploadingAttachment}>
                <Button
                  type="button"
                  variant="default"
                  size="icon-sm"
                  className="aui-composer-send shrink-0 rounded-full"
                  aria-label="发送"
                >
                  <ArrowUpIcon className="aui-composer-send-icon size-4" />
                </Button>
              </ComposerPrimitive.Send>
            </AuiIf>
            <AuiIf condition={shouldShowComposerResume}>
              <ComposerPrimitive.Resume asChild>
                <TooltipIconButton
                  tooltip="继续生成"
                  side="bottom"
                  type="button"
                  variant="default"
                  size="icon-sm"
                  className="aui-composer-resume shrink-0 rounded-full"
                  aria-label="继续生成"
                >
                  <PlayIcon className="aui-composer-resume-icon size-4" />
                </TooltipIconButton>
              </ComposerPrimitive.Resume>
            </AuiIf>
            <AuiIf
              condition={(s) =>
                s.composer.canCancel &&
                (s.thread.voice === undefined || s.composer.submission !== undefined)
              }
            >
              <ComposerPrimitive.Cancel asChild>
                <Button
                  type="button"
                  variant="default"
                  size="icon-sm"
                  className="aui-composer-cancel shrink-0 rounded-full"
                  aria-label={isSending ? '取消发送' : '停止生成'}
                >
                  <SquareIcon className="aui-composer-cancel-icon size-3.5 fill-current" />
                </Button>
              </ComposerPrimitive.Cancel>
            </AuiIf>
          </>
        )}
      </div>
    </div>
  );
};

const EditComposer: FC = () => (
  <MessagePrimitive.Root data-slot="aui_edit-composer-wrapper" className="flex flex-col">
    <ComposerPrimitive.Root className="aui-edit-composer-root ms-auto flex w-full max-w-[92%] cursor-text flex-col gap-2 rounded-lg border border-[var(--nw-primary-border)] bg-card p-3 shadow-xs md:max-w-[80%]">
      <ComposerPrimitive.Input
        aria-label="编辑提问"
        className="aui-edit-composer-input w-full resize-none bg-transparent text-sm leading-relaxed text-foreground outline-none placeholder:text-muted-foreground"
        minRows={2}
        maxRows={8}
        autoFocus
      />
      <div className="aui-edit-composer-footer flex items-center justify-end gap-2">
        <ComposerPrimitive.Cancel asChild>
          <Button type="button" variant="outline" size="sm">
            取消
          </Button>
        </ComposerPrimitive.Cancel>
        <ComposerPrimitive.Send asChild>
          <Button type="button" size="sm">
            发送
          </Button>
        </ComposerPrimitive.Send>
      </div>
    </ComposerPrimitive.Root>
  </MessagePrimitive.Root>
);
