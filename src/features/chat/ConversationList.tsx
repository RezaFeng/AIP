import { Conversations } from '@ant-design/x';
import { App, Button, Empty, Input, Segmented, Skeleton } from 'antd';
import {
  Archive,
  ArrowLeft,
  Bot,
  LoaderCircle,
  MessageSquare,
  Search,
  ShieldAlert,
  SquarePen,
} from 'lucide-react';
import { useState } from 'react';
import { useNavigate, useParams } from 'react-router';
import { matchesKeyword } from '@/utils/search';
import { isAssistant } from './assistant';
import { useConversationMenu } from './conversationActions';
import { useLiveRuns } from './liveRuns';
import { useConversations, type Conversation } from './queries';
import shared from '@/styles/shared.module.css';
import styles from './ConversationList.module.css';

const DAY = 24 * 60 * 60 * 1000;

function timeGroup(updateTime: string) {
  const startOfToday = new Date().setHours(0, 0, 0, 0);
  const time = new Date(updateTime).getTime();
  if (time >= startOfToday) return '今天';
  if (time >= startOfToday - 6 * DAY) return '近 7 天';
  return '更早';
}

export function ConversationList() {
  const { message } = App.useApp();
  const navigate = useNavigate();
  const { sessionId } = useParams();
  const [archived, setArchived] = useState(false);
  const [keyword, setKeyword] = useState('');
  const { data = [], isPending } = useConversations(archived);
  const menuFor = useConversationMenu();

  const visible = data.filter((c) => matchesKeyword(keyword, c.session.title));
  const byId = new Map(visible.map((c) => [c.session.id, c]));
  const open = ({ session }: Conversation) => navigate(`/chat/${session.agent_id}/${session.id}`);

  return (
    <aside className={styles.list}>
      <Button
        block
        icon={<SquarePen size={16} />}
        className={styles.create}
        onClick={() => navigate('/chat')}
      >
        新建对话
      </Button>
      <Input
        prefix={<Search size={16} />}
        placeholder="搜索对话"
        allowClear
        value={keyword}
        onChange={(e) => setKeyword(e.target.value)}
      />

      {archived ? (
        <Button
          type="text"
          icon={<ArrowLeft size={16} />}
          className={styles.back}
          onClick={() => setArchived(false)}
        >
          已归档对话
        </Button>
      ) : (
        <>
          <Segmented
            block
            value="personal"
            options={[
              { value: 'personal', label: '个人' },
              { value: 'team', label: '协作' },
            ]}
            onChange={() => message.info('协作对话暂未开放')}
          />
          <Placeholder label="置顶" />
          <Placeholder label="项目" />
        </>
      )}

      <div className={styles.scroll}>
        {isPending ? (
          <Skeleton
            active
            title={false}
            paragraph={{ rows: 6, width: '100%' }}
            className={styles.skeleton}
          />
        ) : visible.length > 0 ? (
          <Conversations
            activeKey={sessionId}
            classNames={{ root: styles.conversations, item: styles.item }}
            onActiveChange={(key) => open(byId.get(key)!)}
            groupable={{ label: (group) => <span className={styles.group}>{group}</span> }}
            menu={(item) => ({ items: menuFor(byId.get(item.key)!.session) })}
            items={visible.map(({ session, agent }) => ({
              key: session.id,
              label: session.title,
              group: archived ? '已归档' : timeGroup(session.update_time),
              icon: <ConversationIcon sessionId={session.id} assistant={isAssistant(agent)} />,
              title: isAssistant(agent) ? session.title : `${agent.name} · ${session.title}`,
            }))}
          />
        ) : (
          <Empty
            image={Empty.PRESENTED_IMAGE_SIMPLE}
            description={keyword ? '没有匹配的对话' : archived ? '没有已归档的对话' : '还没有对话'}
          />
        )}
      </div>

      {!archived && (
        <Button
          type="text"
          size="small"
          icon={<Archive size={14} />}
          className={styles.archived}
          onClick={() => setArchived(true)}
        >
          已归档对话
        </Button>
      )}
    </aside>
  );
}

/** 会话图标：回答进行中显示加载圈，等待审批显示提醒，其余按智能体类型区分。 */
function ConversationIcon({ sessionId, assistant }: { sessionId: string; assistant: boolean }) {
  const state = useLiveRuns((s) => s.runs[sessionId]?.state);
  if (state === 'waiting_for_approval')
    return <ShieldAlert size={15} className={styles.waiting} aria-label="等待你的确认" />;
  if (state) return <LoaderCircle size={15} className={shared.spin} aria-label="正在回答" />;
  return assistant ? <MessageSquare size={15} /> : <Bot size={15} />;
}

function Placeholder({ label }: { label: string }) {
  return (
    <div className={styles.section}>
      {label}
      <span className={styles.hint}>暂未开放</span>
    </div>
  );
}
