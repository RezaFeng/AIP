import { Actions, Bubble, type BubbleItemType, type BubbleListProps } from '@ant-design/x';
import { App, Avatar } from 'antd';
import { Bot, RotateCw } from 'lucide-react';
import { terminalStates, type Message } from '@/api/chat';
import { useChatActions } from './chatContext';
import type { Reply, Turn } from './reply';
import { FileCards, ReplyContent } from './ReplyContent';
import styles from './MessageList.module.css';

interface Props {
  turns: Turn[];
}

/** 角色配置放在模块级，保证引用稳定（Bubble.List 依赖它避免重置动画）。 */
const roles: BubbleListProps['role'] = {
  user: {
    placement: 'end',
    variant: 'filled',
    classNames: { content: styles.question },
    header: (_, { extraInfo }) => (
      <FileCards files={(extraInfo!.question as Message).attachments} />
    ),
  },
  ai: {
    placement: 'start',
    variant: 'borderless',
    // AI 回复占满内容宽度（Bubble.List 默认为另一侧预留 15%）
    styles: { root: { paddingInlineEnd: 0 } },
    classNames: { content: styles.answer },
    header: (_, { extraInfo }) => <AnswerHeader message={extraInfo!.question as Message} />,
    contentRender: (reply: Reply) => <ReplyContent reply={reply} />,
    footer: (reply: Reply, { extraInfo }) =>
      terminalStates.has(reply.state) && (
        <AnswerActions reply={reply} turn={extraInfo!.turn as Turn} />
      ),
  },
};

export function MessageList({ turns }: Props) {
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

  return <Bubble.List items={items} role={roles} className={styles.list} />;
}

const isWaiting = (reply: Reply) =>
  !terminalStates.has(reply.state) &&
  !reply.content &&
  !reply.reasoning &&
  reply.calls.length === 0 &&
  !reply.approval;

function AnswerHeader({ message }: { message: Message }) {
  const { agentName } = useChatActions();
  const time = new Date(message.create_time).toLocaleTimeString('zh-CN', {
    hour: '2-digit',
    minute: '2-digit',
  });
  return (
    <div className={styles.answerHeader}>
      <Avatar size={28} shape="square" className={styles.avatar} icon={<Bot size={16} />} />
      <span className={styles.agentName}>{agentName}</span>
      <time className={styles.time}>{time}</time>
    </div>
  );
}

function AnswerActions({ reply, turn }: { reply: Reply; turn: Turn }) {
  const { message } = App.useApp();
  const { regenerate, running } = useChatActions();
  return (
    <Actions
      items={[
        { key: 'copy', actionRender: <Actions.Copy text={reply.content} /> },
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
