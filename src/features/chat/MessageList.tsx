import { Actions, Bubble, type BubbleItemType, type BubbleListProps } from '@ant-design/x';
import { App, Avatar } from 'antd';
import { Bot, RotateCw } from 'lucide-react';
import { useCallback, useEffect, useRef, useState, type ComponentRef, type UIEvent } from 'react';
import { terminalStates } from '@/api/chat';
import { useChatActions } from './chatContext';
import { FileChips } from './FileChip';
import { answerOf, type Question, type Reply, type Turn } from './reply';
import { ReplyContent } from './ReplyContent';
import { ScrollToBottom } from './ScrollToBottom';
import { ThinkingIndicator } from './ThinkingIndicator';
import styles from './MessageList.module.css';

/** 离底部小于该距离视为“在底部”。 */
const BOTTOM_THRESHOLD = 80;

/**
 * 角色配置放在模块级，保证引用稳定（Bubble.List 依赖它避免重置动画）。
 * 角色的 classNames 会整体覆盖 Bubble.List 上的 classNames，气泡类名因此写在角色里。
 */
const roles: BubbleListProps['role'] = {
  user: {
    placement: 'end',
    variant: 'filled',
    styles: { root: { paddingInlineStart: 0 } },
    classNames: {
      root: styles.bubble,
      body: styles.questionBody,
      header: styles.questionHeader,
      content: styles.question,
      footer: styles.hoverFooter,
    },
    header: (_, { extraInfo }) => (
      <FileChips files={(extraInfo!.question as Question).attachments} />
    ),
    footer: (content: string) => (
      <Actions items={[{ key: 'copy', actionRender: <Actions.Copy text={content} /> }]} />
    ),
    footerPlacement: 'outer-end',
  },
  ai: {
    placement: 'start',
    variant: 'borderless',
    // AI 回复占满内容宽度（Bubble.List 默认为另一侧预留 15%）
    styles: { root: { paddingInlineEnd: 0 } },
    classNames: {
      root: styles.bubble,
      body: styles.answerBody,
      content: styles.answer,
      footer: styles.hoverFooter,
    },
    loadingRender: () => <ThinkingIndicator />,
    header: (_, { extraInfo }) => <AnswerHeader question={extraInfo!.question as Question} />,
    contentRender: (reply: Reply) => <ReplyContent reply={reply} />,
    footer: (reply: Reply, { extraInfo }) =>
      terminalStates.has(reply.state) && (
        <AnswerActions reply={reply} turn={extraInfo!.turn as Turn} />
      ),
  },
};

export function MessageList({ turns }: { turns: Turn[] }) {
  const list = useRef<ComponentRef<typeof Bubble.List>>(null);
  const [atBottom, setAtBottom] = useState(true);
  const running = turns.some((t) => !terminalStates.has(t.reply.state));
  const scrollToBottom = useCallback(() => {
    // 滚动容器挂载前（含 StrictMode 重放副作用时）调用会抛错
    if (list.current?.scrollBoxNativeElement)
      list.current.scrollTo({ top: 'bottom', behavior: 'smooth' });
  }, []);

  /** 滚动事件不冒泡，在外层捕获阶段监听，无需等待内部滚动容器挂载。 */
  const trackScroll = (event: UIEvent<HTMLDivElement>) => {
    const box = event.target as HTMLElement;
    // 自动滚动时容器为 column-reverse：scrollTop 在底部为 0，向上滚动为负数
    const reversed = getComputedStyle(box).flexDirection === 'column-reverse';
    const distance = reversed
      ? -box.scrollTop
      : box.scrollHeight - box.scrollTop - box.clientHeight;
    setAtBottom(distance < BOTTOM_THRESHOLD);
  };

  // 新一轮提问出现时（含自己发送）滚动到底部
  const lastRunId = turns.at(-1)?.runId;
  useEffect(() => {
    if (lastRunId) scrollToBottom();
  }, [lastRunId, scrollToBottom]);

  const items: BubbleItemType[] = turns.flatMap((turn) => [
    {
      key: `q-${turn.runId}`,
      role: 'user',
      content: turn.question.content,
      extraInfo: { question: turn.question },
    },
    {
      key: `a-${turn.runId}`,
      role: 'ai',
      content: turn.reply,
      loading: isWaiting(turn.reply),
      extraInfo: { question: turn.question, turn },
    },
  ]);

  return (
    <div className={styles.wrapper} onScrollCapture={trackScroll}>
      <Bubble.List
        ref={list}
        items={items}
        role={roles}
        className={styles.list}
        classNames={{ scroll: styles.scroll }}
      />
      <ScrollToBottom visible={!atBottom} hasNew={running} onClick={scrollToBottom} />
    </div>
  );
}

/** 尚无任何可展示内容时显示等待动画。 */
const isWaiting = (reply: Reply) =>
  !terminalStates.has(reply.state) && reply.steps.length === 0 && !reply.approval;

function AnswerHeader({ question }: { question: Question }) {
  const { agentName } = useChatActions();
  return (
    <div className={styles.answerHeader}>
      <Avatar size={28} shape="square" className={styles.avatar} icon={<Bot size={16} />} />
      <span className={styles.agentName}>{agentName}</span>
      {question.createTime && (
        <time className={styles.time}>
          {new Date(question.createTime).toLocaleTimeString('zh-CN', {
            hour: '2-digit',
            minute: '2-digit',
          })}
        </time>
      )}
    </div>
  );
}

function AnswerActions({ reply, turn }: { reply: Reply; turn: Turn }) {
  const { message } = App.useApp();
  const { regenerate, running } = useChatActions();
  return (
    <Actions
      items={[
        { key: 'copy', actionRender: <Actions.Copy text={answerOf(reply)} /> },
        {
          key: 'retry',
          label: '重新生成',
          icon: <RotateCw size={14} />,
          onItemClick: () => (running ? message.info('请等待当前回答完成') : regenerate(turn)),
        },
        {
          key: 'feedback',
          actionRender: <Actions.Feedback onChange={() => message.info('回答反馈暂未开放')} />,
        },
      ]}
    />
  );
}
