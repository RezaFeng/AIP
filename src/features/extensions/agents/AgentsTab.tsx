import { Plus } from 'lucide-react';
import { useState } from 'react';
import { EmptyState } from '@/components/EmptyState';
import { PageShell } from '@/components/PageShell';
import { Button } from '@/components/ui/button';
import { matchesKeyword } from '@/utils/search';
import {
  CardGridSkeleton,
  ExtensionsHeader,
  ResourceFilters,
  ResourceGrid,
  type Scope,
} from '../ExtensionsLayout';
import { MyAgentCard, SharedAgentCard } from './AgentCard';
import { AgentDrawer } from './AgentDrawer';
import { useMyAgents, useSharedAgents } from './queries';

/** 创建 AI员工，或编辑某个 AI员工（以 ID 定位，始终读取列表中的最新数据）。 */
type Overlay = { type: 'create' } | { type: 'edit'; id: number };

/** AI员工：个人页为我创建的，共享资源为他人共享的。 */
export function AgentsTab() {
  const [scope, setScope] = useState<Scope>('mine');
  const [keyword, setKeyword] = useState('');
  const [overlay, setOverlay] = useState<Overlay>();
  const [overlayOpen, setOverlayOpen] = useState(false);
  const [sessionKey, setSessionKey] = useState(0);
  const mine = useMyAgents();
  const shared = useSharedAgents();

  const openOverlay = (next: Overlay) => {
    setOverlay(next);
    setOverlayOpen(true);
    setSessionKey((k) => k + 1);
  };
  const create = () => openOverlay({ type: 'create' });
  const target = overlay?.type === 'edit' ? mine.data?.find((a) => a.id === overlay.id) : undefined;
  const matches = (a: { name: string; description: string | null }) =>
    matchesKeyword(keyword, a.name, a.description);
  const filtered = keyword.trim() !== '';

  const content = () => {
    if (scope === 'mine') {
      if (!mine.data) return <CardGridSkeleton />;
      const items = mine.data.filter(matches);
      if (!items.length) return <AgentsEmpty filtered={filtered} onCreate={create} />;
      return (
        <ResourceGrid
          items={items}
          render={(agent) => (
            <MyAgentCard
              key={agent.id}
              agent={agent}
              onEdit={() => openOverlay({ type: 'edit', id: agent.id })}
            />
          )}
        />
      );
    }
    if (!shared.data) return <CardGridSkeleton />;
    const items = shared.data.filter(matches);
    if (!items.length) {
      return (
        <EmptyState description={filtered ? '没有匹配的AI员工' : '暂时还没有其他人公开的AI员工'} />
      );
    }
    return (
      <ResourceGrid
        items={items}
        render={(agent) => <SharedAgentCard key={agent.id} agent={agent} />}
      />
    );
  };

  return (
    <PageShell>
      <ExtensionsHeader
        tab="agents"
        actions={
          <Button type="button" onClick={create}>
            <Plus className="size-4" />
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
      <AgentDrawer
        open={
          overlayOpen &&
          (overlay?.type === 'create' || (overlay?.type === 'edit' && Boolean(target)))
        }
        current={overlay?.type === 'edit' ? target : undefined}
        sessionKey={sessionKey}
        onOpenChange={setOverlayOpen}
      />
    </PageShell>
  );
}

function AgentsEmpty({ filtered, onCreate }: { filtered: boolean; onCreate: () => void }) {
  if (filtered) return <EmptyState description="没有匹配的AI员工" />;
  return (
    <EmptyState
      description="还没有AI员工，为业务岗位配置一位专属助手"
      action={
        <Button type="button" onClick={onCreate}>
          创建AI员工
        </Button>
      }
    />
  );
}
