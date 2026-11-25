import {
  StreamdownTextPrimitive,
  type StreamdownTextComponents,
} from '@assistant-ui/react-streamdown';
import { cjk } from '@streamdown/cjk';
import { code } from '@streamdown/code';
import { lazy, Suspense, type ComponentPropsWithoutRef } from 'react';
import { Streamdown, useIsCodeFenceIncomplete } from 'streamdown';
import { Skeleton } from '@/components/ui/skeleton';

const MermaidBlock = lazy(() =>
  import('./MermaidBlock').then((m) => ({ default: m.MermaidBlock })),
);

const plugins = { code, cjk };
const shikiTheme: [string, string] = ['github-light', 'github-light'];
const controls = { code: true, table: true } as const;
const linkSafety = { enabled: false } as const;

type CodeProps = ComponentPropsWithoutRef<'code'> & { node?: unknown };
type LinkProps = ComponentPropsWithoutRef<'a'> & { node?: unknown };

function withoutNode<T extends Record<string, unknown>>(props: T): Omit<T, 'node'> {
  const copy = { ...props };
  delete copy.node;
  return copy;
}

function CodeOverride({ className, children, ...props }: CodeProps) {
  const isIncomplete = useIsCodeFenceIncomplete();
  const isMermaid = className?.includes('language-mermaid');
  if (isMermaid && !isIncomplete) {
    return (
      <Suspense fallback={<Skeleton className="my-3 h-40 w-full rounded-lg" />}>
        <MermaidBlock source={String(children ?? '').replace(/\n$/, '')} />
      </Suspense>
    );
  }
  return (
    <code className={className} {...withoutNode(props)}>
      {children}
    </code>
  );
}

function ExternalLink({ children, ...props }: LinkProps) {
  return (
    <a {...withoutNode(props)} target="_blank" rel="noopener noreferrer">
      {children}
    </a>
  );
}

const components: StreamdownTextComponents = {
  code: CodeOverride as StreamdownTextComponents['code'],
  a: ExternalLink as StreamdownTextComponents['a'],
};

interface Props {
  content: string;
  streaming: boolean;
}

/** 独立 Markdown 渲染器，供工作区等脱离 MessagePrimitive 上下文的区域复用。 */
export function Markdown({ content, streaming }: Props) {
  return (
    <div className="nw-markdown">
      <Streamdown
        plugins={plugins}
        shikiTheme={shikiTheme}
        controls={controls}
        linkSafety={linkSafety}
        isAnimating={streaming}
        components={components}
      >
        {content}
      </Streamdown>
    </div>
  );
}

/** 对话气泡内绑定 assistant-ui 消息文本分片的流式 Markdown 渲染器。 */
export function ChatMarkdownText() {
  return (
    <StreamdownTextPrimitive
      containerClassName="nw-markdown"
      plugins={plugins}
      shikiTheme={shikiTheme}
      controls={controls}
      linkSafety={linkSafety}
      components={components}
      smooth
    />
  );
}
