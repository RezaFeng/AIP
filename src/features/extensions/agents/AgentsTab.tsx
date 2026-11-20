import { Button, Empty, Skeleton } from 'antd';
import { Plus } from 'lucide-react';
import { useState } from 'react';
import { matchesKeyword } from '@/utils/search';
import { ExtensionsHeader, ResourceFilters, ResourceGrid, type Scope } from '../ExtensionsLayout';
import { MyAgentCard, SharedAgentCard } from './AgentCard';
import { AgentDrawer } from './AgentDrawer';
import { useMyAgents, useSharedAgents } from './queries';
import page from '@/styles/page.module.css';

/** 创建 AI员工，或编辑某个 AI员工（以 ID 定位，始终读取列表中的最新数据）。 */
type Overlay = { type: 'create' } | { type: 'edit'; id: number };

/** AI员工：个人页为我创建的，共享资源为他人共享给我的。 */
export function AgentsTab() {
  const [scope, setScope] = useState<Scope>('mine');
  const [keyword, setKeyword] = useState('');
  const [overlay, setOverlay] = useState<Overlay>();
  const mine = useMyAgents();
  const shared = useSharedAgents();
  const close = () => setOverlay(undefined);
  const create = () => setOverlay({ type: 'create' });
  const target = overlay?.type === 'edit' && mine.data?.find((a) => a.agent.id === overlay.id);
  const matches = (a: { name: string; description: string | null }) =>
    matchesKeyword(keyword, a.name, a.description);
  const filtered = keyword.trim() !== '';

  const content = () => {
    if (scope === 'mine') {
      if (!mine.data) return <Skeleton active />;
      const items = mine.data.filter((a) => matches(a.agent));
      if (!items.length) return <AgentsEmpty filtered={filtered} onCreate={create} />;
      return (
        <ResourceGrid
          items={items}
          render={(item) => (
            <MyAgentCard
              key={item.agent.id}
              item={item}
              onEdit={() => setOverlay({ type: 'edit', id: item.agent.id })}
            />
          )}
        />
      );
    }
    if (!shared.data) return <Skeleton active />;
    const items = shared.data.filter(matches);
    if (!items.length)
      return (
        <Empty
          className={page.empty}
          description={filtered ? '没有匹配的AI员工' : '暂时还没有其他人共享给你的AI员工'}
        />
      );
    return (
      <ResourceGrid
        items={items}
        render={(agent) => <SharedAgentCard key={agent.id} agent={agent} />}
      />
    );
  };

  return (
    <div className={page.page}>
      <ExtensionsHeader
        tab="agents"
        actions={
          <Button type="primary" icon={<Plus size={16} />} onClick={create}>
            创建AI员工
          </Button>
        }
      />
      <ResourceFilters
        scope={scope}
        onScopeChange={setScope}
        keyword={keyword}
        onKeywordChange={setKeyword}
        placeholder="搜索AI员工名称或介绍"
      />
      {content()}
      {overlay?.type === 'create' && <AgentDrawer onClosed={close} />}
      {overlay?.type === 'edit' && target && <AgentDrawer current={target} onClosed={close} />}
    </div>
  );
}

function AgentsEmpty({ filtered, onCreate }: { filtered: boolean; onCreate: () => void }) {
  if (filtered) return <Empty className={page.empty} description="没有匹配的AI员工" />;
  return (
    <Empty className={page.empty} description="还没有AI员工，为业务岗位配置一位专属助手">
      <Button type="primary" onClick={onCreate}>
        创建AI员工
      </Button>
    </Empty>
  );
}
