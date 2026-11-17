import { Conversations } from '@ant-design/x';
import { App, Button, Empty, Input, Segmented, Skeleton } from 'antd';
import { Archive, ArrowLeft, Bot, MessageSquare, Search, SquarePen } from 'lucide-react';
import { useState } from 'react';
import { useNavigate, useParams } from 'react-router';
import { isAssistant } from './assistant';
import { useConversationMenu } from './conversationActions';
import { useConversations, type Conversation } from './queries';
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

  const visible = data.filter((c) =>
    c.session.title.toLowerCase().includes(keyword.trim().toLowerCase()),
  );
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
              icon: isAssistant(agent) ? <MessageSquare size={15} /> : <Bot size={15} />,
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

function Placeholder({ label }: { label: string }) {
  return (
    <div className={styles.section}>
      {label}
      <span className={styles.hint}>暂未开放</span>
    </div>
  );
}
