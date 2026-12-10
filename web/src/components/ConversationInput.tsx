import { forwardRef, type KeyboardEvent } from "react";
import { Input } from "antd";
import type { TextAreaProps, TextAreaRef } from "antd/es/input/TextArea";

export default forwardRef<
  TextAreaRef,
  Omit<TextAreaProps, "onKeyDown" | "onPressEnter"> & {
    onSubmit: () => void;
    canSubmit: boolean;
    onBeforeKeyDown?: (event: KeyboardEvent<HTMLTextAreaElement>) => boolean | void;
  }
>(function ConversationInput({ onSubmit, canSubmit, onBeforeKeyDown, ...props }, ref) {
  return (
    <Input.TextArea
      ref={ref}
      {...props}
      maxLength={32768}
      onKeyDown={(event) => {
        if (onBeforeKeyDown?.(event) || event.defaultPrevented) return;
        if (
          event.key !== "Enter"
          || event.shiftKey
          || event.ctrlKey
          || event.altKey
          || event.metaKey
          || event.nativeEvent.isComposing
          || event.nativeEvent.keyCode === 229
        ) {
          return;
        }
        event.preventDefault();
        if (!event.repeat && canSubmit) onSubmit();
      }}
    />
  );
});
