import type { Mermaid } from 'mermaid';

let loaded: Promise<Mermaid> | undefined;

/** mermaid 体积较大，首次出现图表时才加载。 */
function loadMermaid() {
  loaded ??= import('mermaid').then(({ default: mermaid }) => {
    mermaid.initialize({
      startOnLoad: false,
      securityLevel: 'strict',
      // 渲染失败时不向页面插入 mermaid 自带的错误图
      suppressErrorRendering: true,
      // 必须是真实字体名：mermaid 按它测量文字，否则节点尺寸与连线长度失真
      fontFamily: '"Noto Sans SC Variable", "PingFang SC", "Microsoft YaHei", sans-serif',
      themeVariables: { fontSize: '14px' },
    });
    return mermaid;
  });
  return loaded;
}

let queue: Promise<unknown> = Promise.resolve();
let sequence = 0;
const cache = new Map<string, Promise<string | null>>();

/**
 * 渲染为 SVG 字符串，语法错误时返回 null。
 * mermaid 的全局状态不支持并发渲染（并发时文字测量错乱，图会极小或大片空白），
 * 因此所有渲染串行执行；同一源码只渲染一次，组件重新挂载时直接复用。
 */
export function renderMermaid(source: string): Promise<string | null> {
  let result = cache.get(source);
  if (!result) {
    result = queue.then(async () => {
      const mermaid = await loadMermaid();
      if (!(await mermaid.parse(source, { suppressErrors: true }))) return null;
      sequence += 1;
      const { svg } = await mermaid.render(`nashu-mermaid-${sequence}`, source);
      return svg;
    });
    queue = result.catch(() => undefined);
    result = result.catch(() => null);
    cache.set(source, result);
  }
  return result;
}
