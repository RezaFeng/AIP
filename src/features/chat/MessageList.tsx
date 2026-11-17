import { Actions, Bubble, type BubbleItemType, type BubbleListProps } from '@ant-design/x';
import { App, Avatar } from 'antd';
import { Bot, Database, PencilLine, RotateCw } from 'lucide-react';
import {
  memo,
  useCallback,
  useEffect,
  useMemo,
  useRef,
  useState,
  type ComponentRef,
  type UIEvent,
} from 'react';
import { terminalStates } from '@/api/chat';
import { useChatActions } from './chatContext';
import { FileChips } from './FileChip';
import { formatMessageTime, formatTokens } from './format';
import { useLiveReply, useLiveRuns } from './liveRuns';
import { answerOf, isWaiting, type Reply, type Turn } from './reply';
import { ReplyContent } from './ReplyContent';
import { ScrollToBottom } from './ScrollToBottom';
import { ThinkingIndicator } from './ThinkingIndicator';
import { TurnNav } from './TurnNav';
import styles from './MessageList.module.css';

/** 编辑提问时的确认、取消按钮。 */
const EDIT_OPTIONS = { editing: true, okText: '发送', cancelText: '取消' };

/** 离底部小于该距离视为“在底部”。 */
const BOTTOM_THRESHOLD = 80;

/** 提问顶部越过视口顶部下方这段距离，即视为进入该轮（跳转后提问停在顶部，正好落在线内）。 */
const CURRENT_OFFSET = 96;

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
      root: `${styles.bubble} ${styles.questionBubble}`,
      body: styles.questionBody,
      header: styles.questionHeader,
      content: styles.question,
      footer: styles.hoverFooter,
    },
    header: (_, { extraInfo }) => (
      <FileChips files={(extraInfo!.turn as Turn).question.attachments} />
    ),
    footer: (_, { extraInfo }) => <QuestionActions turn={extraInfo!.turn as Turn} />,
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
    header: () => <AnswerHeader />,
    // 内容是稳定的历史轮次；实时回复由 TurnReply 自行订阅，列表不随每个字重渲染
    contentRender: (turn: Turn) => <TurnReply turn={turn} />,
    // 操作栏只在运行结束、历史刷新后出现，直接取历史数据
    footer: (turn: Turn) =>
      terminalStates.has(turn.reply.state) && <AnswerActions reply={turn.reply} turn={turn} />,
  },
};

/** 一轮回复：正在进行时订阅实时状态（只有这一条随输出重渲染），否则显示历史。 */
const TurnReply = memo(function TurnReply({ turn }: { turn: Turn }) {
  const { sessionId } = useChatActions();
  const live = useLiveReply(sessionId, turn.runId);
  const reply = useMemo(
    () => (live ? { ...live, artifacts: turn.reply.artifacts } : turn.reply),
    [live, turn.reply],
  );
  return <ReplyContent reply={reply} />;
});

interface Props {
  turns: Turn[];
  /** 是否显示右侧的提问锚点（文件栏打开时不显示）。 */
  showNav: boolean;
}

export function MessageList({ turns, showNav }: Props) {
  const list = useRef<ComponentRef<typeof Bubble.List>>(null);
  const { sessionId, editingId, editQuestion, resend } = useChatActions();
  const [atBottom, setAtBottom] = useState(true);
  const [current, setCurrent] = useState(0);
  // 只订阅进行中的轮次及其是否仍在等待首个内容：两者都很少变化
  const liveRunId = useLiveRuns((s) => s.runs[sessionId]?.runId);
  const liveWaiting = useLiveRuns((s) => {
    const live = s.runs[sessionId];
    return live ? isWaiting(live) : false;
  });
  const scrollToBottom = useCallback(() => {
    // 滚动容器挂载前（含 StrictMode 重放副作用时）调用会抛错
    if (list.current?.scrollBoxNativeElement)
      list.current.scrollTo({ top: 'bottom', behavior: 'smooth' });
  }, []);

  /** 提问锚点高亮视口顶部所在的那一轮；停在底部时为最新一轮。 */
  const trackCurrent = useCallback(() => {
    const box = list.current?.scrollBoxNativeElement;
    if (!box) return;
    const line = box.getBoundingClientRect().top + CURRENT_OFFSET;
    const questions = box.querySelectorAll(`.${styles.questionBubble}`);
    const index = [...questions].findLastIndex((q) => q.getBoundingClientRect().top <= line);
    setCurrent(Math.max(0, index));
  }, []);

  const jumpTo = useCallback(
    (turn: Turn) =>
      list.current?.scrollTo({ key: questionKey(turn), block: 'start', behavior: 'smooth' }),
    [],
  );

  // 列表开启自动滚动时容器为 column-reverse：scrollTop 在底部为 0，向上滚动为负数
  const handleScroll = (event: UIEvent<HTMLDivElement>) => {
    setAtBottom(-event.currentTarget.scrollTop < BOTTOM_THRESHOLD);
    trackCurrent();
  };

  // 新一轮提问出现时（含自己发送）滚动到底部
  const lastRunId = turns.at(-1)?.runId;
  useEffect(() => {
    if (lastRunId) scrollToBottom();
  }, [lastRunId, scrollToBottom]);

  const items: BubbleItemType[] = turns.flatMap((turn) => [
    {
      key: questionKey(turn),
      role: 'user',
      content: turn.question.content,
      extraInfo: { turn },
      // 只给正在编辑的提问绑定回调，其余气泡的属性保持不变
      ...(editingId === turn.question.id && {
        editable: EDIT_OPTIONS,
        onEditConfirm: (text: string) => resend(turn, text),
        onEditCancel: () => editQuestion(undefined),
      }),
    },
    {
      key: `a-${turn.runId}`,
      role: 'ai',
      content: turn,
      loading: turn.runId === liveRunId ? liveWaiting : isWaiting(turn.reply),
    },
  ]);

  return (
    <div className={styles.wrapper}>
      <Bubble.List
        ref={list}
        items={items}
        role={roles}
        className={styles.list}
        classNames={{ scroll: styles.scroll }}
        onScroll={handleScroll}
      />
      {showNav && (
        <TurnNav turns={turns} current={atBottom ? turns.length - 1 : current} onJump={jumpTo} />
      )}
      <ScrollToBottom
        visible={!atBottom}
        hasNew={liveRunId !== undefined}
        onClick={scrollToBottom}
      />
    </div>
  );
}

const questionKey = (turn: Turn) => `q-${turn.runId}`;

// 以下气泡部件都用 memo：轮次引用稳定，列表重渲染（滚动、运行开始结束）时直接跳过

const AnswerHeader = memo(function AnswerHeader() {
  const { agentName } = useChatActions();
  return (
    <div className={styles.answerHeader}>
      <Avatar size={28} shape="square" className={styles.avatar} icon={<Bot size={16} />} />
      <span className={styles.agentName}>{agentName}</span>
    </div>
  );
});

/** 提问的操作：发送时间、复制、编辑后重新发送。 */
const QuestionActions = memo(function QuestionActions({ turn }: { turn: Turn }) {
  const { editQuestion } = useChatActions();
  return (
    <div className={styles.footer}>
      {turn.question.createTime && (
        <time className={styles.time}>{formatMessageTime(turn.question.createTime)}</time>
      )}
      <Actions
        items={[
          { key: 'copy', actionRender: <Actions.Copy text={turn.question.content} /> },
          {
            key: 'edit',
            label: '编辑后重新发送',
            icon: <PencilLine size={14} />,
            onItemClick: () => editQuestion(turn.question.id),
          },
        ]}
      />
    </div>
  );
});

const AnswerActions = memo(function AnswerActions({ reply, turn }: { reply: Reply; turn: Turn }) {
  const { message } = App.useApp();
  const { resend } = useChatActions();
  return (
    <div className={styles.footer}>
      <Actions
        items={[
          { key: 'copy', actionRender: <Actions.Copy text={answerOf(reply)} /> },
          {
            key: 'retry',
            label: '重新生成',
            icon: <RotateCw size={14} />,
            onItemClick: () => resend(turn),
          },
          {
            key: 'feedback',
            actionRender: <Actions.Feedback onChange={() => message.info('回答反馈暂未开放')} />,
          },
        ]}
      />
      {reply.totalTokens !== undefined && (
        <span className={styles.usage}>
          <Database size={13} />
          用量 {formatTokens(reply.totalTokens)}
        </span>
      )}
      {reply.finishedAt && (
        <time className={styles.time}>{formatMessageTime(reply.finishedAt)}</time>
      )}
    </div>
  );
});
