import { Plus } from 'lucide-react';
import { useState } from 'react';
import { createPortal } from 'react-dom';
import type { Agent, DefaultAgentSummary } from '@/api/agents';
import { EmptyState } from '@/components/EmptyState';
import { Button } from '@/components/ui/button';
import { useDefaultAgent } from '@/features/chat/queries';
import { matchesKeyword } from '@/utils/search';
import { CardGridSkeleton, ResourceFilters, ResourceGrid, type Scope } from '../ExtensionsLayout';
import { DefaultAgentCard, MyAgentCard } from './AgentCard';
import { AgentDrawer } from './AgentDrawer';
import { useMyAgents } from './queries';

type Overlay = { type: 'create' } | { type: 'edit'; id: number } | { type: 'edit-default' };
type AgentGridItem =
  { kind: 'default'; agent: DefaultAgentSummary } | { kind: 'custom'; agent: Agent };

/** AI员工：个人页展示平台默认主控助手与我创建的专职 AI员工；共享资源暂未开放。 */
export function AgentsTab({ actionsHost }: { actionsHost: HTMLElement | null }) {
  const [scope, setScope] = useState<Scope>('mine');
  const [keyword, setKeyword] = useState('');
  const [overlay, setOverlay] = useState<Overlay>();
  const [overlayOpen, setOverlayOpen] = useState(false);
  const [sessionKey, setSessionKey] = useState(0);
  const lead = useDefaultAgent();
  const mine = useMyAgents();

  const openOverlay = (next: Overlay) => {
    setOverlay(next);
    setOverlayOpen(true);
    setSessionKey((k) => k + 1);
  };
  const create = () => openOverlay({ type: 'create' });
  const target =
    overlay?.type === 'edit-default'
      ? lead.data?.can_edit
        ? (lead.data.config ?? undefined)
        : undefined
      : overlay?.type === 'edit'
        ? mine.data?.find((a) => a.id === overlay.id)
        : undefined;
  const filtered = keyword.trim() !== '';

  const content = () => {
    if (scope === 'shared') {
      return <EmptyState description="共享AI员工暂未开放" />;
    }
    if (!mine.data && !lead.data) return <CardGridSkeleton />;
    const cards: AgentGridItem[] = [];
    if (lead.data && matchesKeyword(keyword, lead.data.name, lead.data.description)) {
      cards.push({ kind: 'default', agent: lead.data });
    }
    for (const agent of mine.data ?? []) {
      if (matchesKeyword(keyword, agent.name, agent.description)) {
        cards.push({ kind: 'custom', agent });
      }
    }
    if (!cards.length) return <AgentsEmpty filtered={filtered} onCreate={create} />;
    return (
      <ResourceGrid
        items={cards}
        render={(item) =>
          item.kind === 'default' ? (
            <DefaultAgentCard
              key={`default-${item.agent.id}`}
              agent={item.agent}
              onEdit={
                item.agent.can_edit && item.agent.config
                  ? () => openOverlay({ type: 'edit-default' })
                  : undefined
              }
            />
          ) : (
            <MyAgentCard
              key={item.agent.id}
              agent={item.agent}
              onEdit={() => openOverlay({ type: 'edit', id: item.agent.id })}
            />
          )
        }
      />
    );
  };

  return (
    <>
      {actionsHost &&
        createPortal(
          <Button type="button" onClick={create}>
            <Plus className="size-4" />
            创建AI员工
          </Button>,
          actionsHost,
        )}
      <ResourceFilters
        scope={scope}
        onScopeChange={setScope}
        keyword={keyword}
        onKeywordChange={setKeyword}
        placeholder="搜索AI员工名称或介绍"
      />
      {content()}
      <AgentDrawer
        open={overlayOpen && (overlay?.type === 'create' || Boolean(target))}
        current={overlay?.type === 'create' ? undefined : target}
        sessionKey={sessionKey}
        onOpenChange={setOverlayOpen}
      />
    </>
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
