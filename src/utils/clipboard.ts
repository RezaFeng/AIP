/** 检测浏览器是否处于支持异步剪贴板写入的安全上下文。 */
export function hasClipboardApi(): boolean {
  return typeof navigator !== 'undefined' && Boolean(navigator.clipboard?.writeText);
}

/** 在非安全上下文（如局域网明文 HTTP）下 navigator.clipboard 不可用时，回退到选区复制。 */
export function copyViaSelection(text: string): boolean {
  if (typeof document === 'undefined' || !text) return false;
  // 若当前焦点位于弹窗内部，需把临时节点挂到弹窗内，避免 inert / 焦点陷阱阻断选中
  const active = document.activeElement instanceof HTMLElement ? document.activeElement : null;
  const host = (active?.closest('[role="dialog"]') as HTMLElement | null) ?? document.body;

  const area = document.createElement('textarea');
  area.value = text;
  area.setAttribute('readonly', '');
  area.style.position = 'fixed';
  area.style.top = '-9999px';
  area.style.left = '-9999px';
  area.style.opacity = '0';
  host.appendChild(area);
  area.focus({ preventScroll: true });
  area.select();
  area.setSelectionRange(0, text.length);

  try {
    return document.execCommand('copy');
  } catch {
    return false;
  } finally {
    host.removeChild(area);
    if (active?.isConnected) {
      active.focus({ preventScroll: true });
    }
  }
}

/** 复制纯文本：优先异步 Clipboard API，不可用或失败时回退到选区复制。 */
export async function copyText(text: string): Promise<boolean> {
  if (!text) return false;
  if (hasClipboardApi()) {
    try {
      await navigator.clipboard.writeText(text);
      return true;
    } catch {
      // 安全限制或权限被拒时继续走选区复制回退
    }
  }
  return copyViaSelection(text);
}

/** 复制表格内容：安全上下文下同时写入纯文本与 HTML，否则回退为纯文本选区复制。 */
export async function copyTableContent(plainText: string, html: string): Promise<boolean> {
  if (!plainText) return false;
  if (
    typeof navigator !== 'undefined' &&
    Boolean(navigator.clipboard?.write) &&
    typeof ClipboardItem !== 'undefined'
  ) {
    try {
      const item = new ClipboardItem({
        'text/plain': new Blob([plainText], { type: 'text/plain' }),
        'text/html': new Blob([html], { type: 'text/html' }),
      });
      await navigator.clipboard.write([item]);
      return true;
    } catch {
      // 回退为纯文本复制
    }
  }
  return copyText(plainText);
}
