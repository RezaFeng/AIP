import {
  transition as motionTransition,
  spring,
  toCssTiming,
  useShouldReduceMotion,
  useTempoTransition,
} from '@animate-ui/react/utils/motion';
import {
  AuiIf,
  ComposerPrimitive,
  MessagePrimitive,
  ThreadPrimitive,
  useAui,
  useAuiState,
  type AssistantState,
} from '@assistant-ui/react';
import { ArrowUpIcon, SquareIcon } from 'lucide-react';
import {
  createContext,
  useCallback,
  useContext,
  useEffect,
  useLayoutEffect,
  useRef,
  useState,
  type ComponentType,
  type FC,
  type FormEvent,
  type ReactNode,
  type Ref,
  type UIEventHandler,
} from 'react';
import { ComposerAttachments } from '@/components/assistant-ui/elements/attachment.aui';
import { Button } from '@/components/ui/button';
import { Skeleton } from '@/components/ui/skeleton';
import { cn } from '@/lib/utils';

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
    | ComponentType<{
        autoFocus: boolean;
        placeholder?: string | undefined;
        compact?: boolean | undefined;
      }>
    | undefined;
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
  allowEmptySend?: boolean | undefined;
  onEmptySend?: (() => void | Promise<void>) | undefined;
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
  allowEmptySend = false,
  onEmptySend,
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
        allowEmptySend={allowEmptySend}
        onEmptySend={onEmptySend}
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
  allowEmptySend?: boolean | undefined;
  onEmptySend?: (() => void | Promise<void>) | undefined;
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
  allowEmptySend = false,
  onEmptySend,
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
      className="aui-root aui-thread-root @container relative flex h-full min-h-0 flex-col overflow-hidden bg-background"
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
              'aui-thread-viewport-footer relative flex flex-col overflow-visible bg-background',
              isEmpty
                ? 'gap-4 pb-4 md:pb-6'
                : 'sticky bottom-0 z-10 mt-auto pt-1 pb-[max(0.75rem,env(safe-area-inset-bottom))] before:pointer-events-none before:absolute before:inset-x-0 before:-top-5 before:h-5 before:bg-gradient-to-b before:from-transparent before:to-background md:pb-4',
            )}
          >
            {ScrollToBottom && <ScrollToBottom />}
            {ComposerTop && <ComposerTop />}
            <Composer
              compact={!isEmpty}
              autoFocus={autoFocus}
              placeholder={placeholder}
              cancelAction={cancelAction}
              allowEmptySend={allowEmptySend}
              onEmptySend={onEmptySend}
            />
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
  compact: boolean;
  autoFocus: boolean;
  placeholder?: string | undefined;
  cancelAction?: ComposerCancelAction | undefined;
  allowEmptySend?: boolean | undefined;
  onEmptySend?: (() => void | Promise<void>) | undefined;
}> = ({ compact, autoFocus, placeholder, cancelAction, allowEmptySend = false, onEmptySend }) => {
  const { ComposerInput } = useContext(ThreadComponentsContext);
  const aui = useAui();
  const [emptySending, setEmptySending] = useState(false);
  const emptySendingRef = useRef(false);

  const triggerEmptySend = useCallback(async () => {
    if (!allowEmptySend || !onEmptySend || emptySendingRef.current) return;
    const composerState = aui.composer().getState();
    const threadState = aui.thread().getState();
    const hasUploading = composerState.attachments.some((a) => a.status.type === 'running');
    if (
      threadState.isDisabled ||
      hasUploading ||
      composerState.text.trim().length > 0 ||
      composerState.attachments.length > 0
    ) {
      return;
    }
    emptySendingRef.current = true;
    setEmptySending(true);
    try {
      await onEmptySend();
    } finally {
      emptySendingRef.current = false;
      setEmptySending(false);
    }
  }, [allowEmptySend, aui, onEmptySend]);

  const handleFormSubmit = useCallback(
    (event: FormEvent<HTMLFormElement>) => {
      if (!allowEmptySend || !onEmptySend) return;
      const composerState = aui.composer().getState();
      if (!composerState.text.trim() && composerState.attachments.length === 0) {
        event.preventDefault();
        void triggerEmptySend();
      }
    },
    [allowEmptySend, aui, onEmptySend, triggerEmptySend],
  );

  return (
    <ComposerPrimitive.Root
      onSubmit={handleFormSubmit}
      className="aui-composer-root relative flex w-full flex-col"
    >
      <ComposerPrimitive.AttachmentDropzone asChild>
        <div
          data-slot="aui_composer-shell"
          data-compact={compact ? 'true' : undefined}
          className={cn(
            '@container/composer relative flex w-full min-w-0 cursor-text flex-col rounded-(--composer-radius) border border-border bg-card shadow-[var(--nw-composer-shadow)] transition-[border-color,box-shadow] focus-within:border-[var(--nw-primary-border)] focus-within:shadow-[var(--nw-composer-focus-shadow)] data-[dragging=true]:border-dashed data-[dragging=true]:border-ring data-[dragging=true]:bg-[color-mix(in_oklab,var(--color-accent)_50%,var(--color-background))]',
            compact
              ? 'gap-1.5 px-3 py-2.5 @sm/composer:px-3.5 @sm/composer:py-2.5'
              : 'gap-2 px-3 pt-3 pb-3 @sm/composer:px-4 @sm/composer:pt-4 @sm/composer:pb-3',
          )}
        >
          <ComposerAttachments />
          {ComposerInput ? (
            <ComposerInput autoFocus={autoFocus} placeholder={placeholder} compact={compact} />
          ) : (
            <ComposerPrimitive.Input
              placeholder={placeholder ?? '输入消息...'}
              className={cn(
                'aui-composer-input block max-h-[220px] w-full resize-none bg-transparent text-sm leading-6 caret-primary outline-none placeholder:text-muted-foreground',
                compact ? 'min-h-6' : 'min-h-[68px] @sm/composer:min-h-[84px]',
              )}
              minRows={compact ? 1 : 3}
              rows={compact ? 1 : 3}
              maxRows={9}
              autoFocus={autoFocus}
              enterKeyHint="send"
              aria-label="输入消息"
            />
          )}
          <ComposerAction
            compact={compact}
            cancelAction={cancelAction}
            allowEmptySend={allowEmptySend}
            hasEmptySendHandler={Boolean(onEmptySend)}
            emptySending={emptySending}
            onTriggerEmptySend={triggerEmptySend}
          />
        </div>
      </ComposerPrimitive.AttachmentDropzone>
    </ComposerPrimitive.Root>
  );
};

const ComposerAction: FC<{
  compact: boolean;
  cancelAction?: ComposerCancelAction | undefined;
  allowEmptySend?: boolean | undefined;
  hasEmptySendHandler?: boolean | undefined;
  emptySending?: boolean | undefined;
  onTriggerEmptySend?: (() => Promise<void>) | undefined;
}> = ({
  compact,
  cancelAction,
  allowEmptySend = false,
  hasEmptySendHandler = false,
  emptySending = false,
  onTriggerEmptySend,
}) => {
  const { ComposerActionStart, ComposerActionEnd } = useContext(ThreadComponentsContext);
  const isSending = useAuiState(
    (s) =>
      s.composer.submission !== undefined && !(s.thread.isRunning && s.thread.capabilities.cancel),
  );
  const hasText = useAuiState((s) => s.composer.text.trim().length > 0);
  const hasAttachments = useAuiState((s) => s.composer.attachments.length > 0);
  const isThreadDisabled = useAuiState((s) => s.thread.isDisabled);
  const hasUploadingAttachment = useAuiState((s) =>
    s.composer.attachments.some((a) => a.status.type === 'running'),
  );
  const useDirectEmptySend = Boolean(
    allowEmptySend && hasEmptySendHandler && onTriggerEmptySend && !hasText && !hasAttachments,
  );
  const canSubmitContent = hasText || hasAttachments || useDirectEmptySend;
  const showSteerCancel = Boolean(cancelAction && !canSubmitContent);

  return (
    <div
      className={cn(
        'aui-composer-action-wrapper relative flex min-w-0 items-center justify-between gap-2',
        compact ? 'mt-0.5' : 'mt-1',
      )}
    >
      {ComposerActionStart && (
        <div className="aui-composer-action-start flex shrink-0 items-center gap-2">
          <ComposerActionStart />
        </div>
      )}
      <div className="flex min-w-0 flex-1 items-center justify-end gap-2">
        {ComposerActionEnd && <ComposerActionEnd />}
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
            <AuiIf condition={(s) => !s.composer.canCancel}>
              {useDirectEmptySend ? (
                <Button
                  type="button"
                  variant="default"
                  size="icon-sm"
                  loading={emptySending}
                  disabled={isThreadDisabled || hasUploadingAttachment || emptySending}
                  onClick={() => void onTriggerEmptySend?.()}
                  className="aui-composer-send shrink-0 rounded-full"
                  aria-label="发送"
                >
                  {!emptySending && <ArrowUpIcon className="aui-composer-send-icon size-4" />}
                </Button>
              ) : (
                <ComposerPrimitive.Send
                  asChild
                  disabled={!canSubmitContent || hasUploadingAttachment}
                >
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
              )}
            </AuiIf>
            <AuiIf condition={(s) => s.composer.canCancel}>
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
