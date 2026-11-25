/** 检测浏览器是否处于支持异步剪贴板写入的安全上下文。 */
export function hasClipboardApi(): boolean {
  return typeof navigator !== 'undefined' && Boolean(navigator.clipboard?.writeText);
}

/** 在非安全上下文（如局域网明文 HTTP）下 navigator.clipboard 不可用时，回退到选区复制。 */
export function copyViaSelection(text: string): boolean {
  const area = document.createElement('textarea');
  area.value = text;
  area.setAttribute('readonly', '');
  area.style.position = 'fixed';
  area.style.top = '-9999px';
  area.style.left = '-9999px';
  document.body.appendChild(area);
  area.select();
  try {
    return document.execCommand('copy');
  } finally {
    document.body.removeChild(area);
  }
}
