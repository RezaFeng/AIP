import { Plus } from 'lucide-react';
import { useState } from 'react';
import { createPortal } from 'react-dom';
import type { Agent, DefaultAgentSummary } from '@/api/agents';
import { EmptyState } from '@/components/EmptyState';
import { Button } from '@/components/ui/button';
import { usePermissions } from '@/features/auth/permissions';
import { useAvailableModels, useDefaultAgent } from '@/hooks/useCatalogQueries';
import {
  PublishGrantDrawer,
  type PublishableAsset,
} from '@/features/governance/PublishGrantDrawer';
import { matchesKeyword } from '@/utils/search';
import { CardGridSkeleton, ResourceFilters, ResourceGrid, type Scope } from '../ExtensionsLayout';
import { DefaultAgentCard, MyAgentCard, SharedAgentCard } from './AgentCard';
import { AgentDrawer } from './AgentDrawer';
import { useMyAgents, usePublicAgents, useRefreshAgents } from './queries';

type Overlay =
  | { type: 'create' }
  | { type: 'edit'; id: number }
  | { type: 'edit-default' }
  | { type: 'publish'; id: number };

type AgentGridItem =
  { kind: 'default'; agent: DefaultAgentSummary } | { kind: 'custom'; agent: Agent };

function toPublishableAgent(agent: Agent): PublishableAsset {
  return {
    resourceType: 'agent',
    id: agent.id,
    name: agent.name,
    version: agent.version,
    ownerScope: agent.owner_scope,
    publishStatus: agent.publish_status,
    publishedVersion: agent.published_version,
    hasUnpublishedChanges: agent.has_unpublished_changes,
    pendingTicketId: agent.pending_ticket_id,
    shareScope: agent.share_scope,
    canPublish: agent.can_publish,
    canGrant: agent.can_grant,
  };
}

/** AI员工：个人页展示专属主控助手与我创建的专职 AI员工；共享资源页展示发布共享给当前用户的 AI员工。 */
export function AgentsTab({ actionsHost }: { actionsHost: HTMLElement | null }) {
  const { user, canCreateAgent } = usePermissions();
  const [scope, setScope] = useState<Scope>('mine');
  const [keyword, setKeyword] = useState('');
  const [overlay, setOverlay] = useState<Overlay>();
  const [overlayOpen, setOverlayOpen] = useState(false);
  const [sessionKey, setSessionKey] = useState(0);
  const lead = useDefaultAgent();
  const mine = useMyAgents();
  const shared = usePublicAgents();
  const { data: models = [] } = useAvailableModels();
  const refresh = useRefreshAgents();

  const openOverlay = (next: Overlay) => {
    setOverlay(next);
    setOverlayOpen(true);
    setSessionKey((k) => k + 1);
  };
  const create = () => openOverlay({ type: 'create' });

  const allAgents = [...(mine.data ?? []), ...(shared.data ?? [])];
  const target =
    overlay?.type === 'edit-default'
      ? lead.data?.can_edit
        ? (lead.data.config ?? undefined)
        : undefined
      : overlay?.type === 'edit'
        ? mine.data?.find((a) => a.id === overlay.id)
        : undefined;
  const publishTarget =
    overlay?.type === 'publish' ? allAgents.find((a) => a.id === overlay.id) : undefined;
  const filtered = keyword.trim() !== '';

  const content = () => {
    if (scope === 'shared') {
      if (shared.isPending) return <CardGridSkeleton />;
      const sharedList = (shared.data ?? []).filter(
        (a) => (!user || a.owner_id !== user.id) && matchesKeyword(keyword, a.name, a.description),
      );
      if (sharedList.length === 0) {
        return (
          <EmptyState
            description={filtered ? '没有匹配的共享AI员工' : '暂时还没有共享给你的AI员工'}
          />
        );
      }
      return (
        <ResourceGrid
          items={sharedList}
          render={(agent) => (
            <SharedAgentCard
              key={agent.id}
              agent={agent}
              models={models}
              onPublish={
                agent.can_publish || agent.can_grant
                  ? () => openOverlay({ type: 'publish', id: agent.id })
                  : undefined
              }
            />
          )}
        />
      );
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
    if (!cards.length) {
      return <AgentsEmpty filtered={filtered} canCreate={canCreateAgent} onCreate={create} />;
    }
    return (
      <ResourceGrid
        items={cards}
        render={(item) =>
          item.kind === 'default' ? (
            <DefaultAgentCard
              key={`default-${item.agent.id}`}
              agent={item.agent}
              models={models}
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
              models={models}
              onEdit={() => openOverlay({ type: 'edit', id: item.agent.id })}
              onPublish={
                item.agent.can_publish || item.agent.can_grant
                  ? () => openOverlay({ type: 'publish', id: item.agent.id })
                  : undefined
              }
            />
          )
        }
      />
    );
  };

  return (
    <>
      {actionsHost &&
        canCreateAgent &&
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
        onPublish={(agent) => openOverlay({ type: 'publish', id: agent.id })}
      />
      <PublishGrantDrawer
        open={overlayOpen && overlay?.type === 'publish' && Boolean(publishTarget)}
        asset={publishTarget ? toPublishableAgent(publishTarget) : undefined}
        sessionKey={sessionKey}
        onOpenChange={setOverlayOpen}
        onChanged={async () => {
          await refresh();
        }}
      />
    </>
  );
}

function AgentsEmpty({
  filtered,
  canCreate,
  onCreate,
}: {
  filtered: boolean;
  canCreate: boolean;
  onCreate: () => void;
}) {
  if (filtered) return <EmptyState description="没有匹配的AI员工" />;
  return (
    <EmptyState
      description="还没有AI员工，为业务岗位配置一位专属助手"
      action={
        canCreate ? (
          <Button type="button" onClick={onCreate}>
            创建AI员工
          </Button>
        ) : undefined
      }
    />
  );
}
