import { useState } from 'react';
import { Navigate, useNavigate, useParams } from 'react-router';
import { EmptyState } from '@/components/EmptyState';
import { PageHeader, PageShell } from '@/components/PageShell';
import { AgentsTab } from './agents/AgentsTab';
import { ConnectorsTab } from './connectors/ConnectorsTab';
import { ExtensionsTabBar, extensionTabs } from './ExtensionsLayout';
import { SkillsTab } from './skills/SkillsTab';

/** 拓展·技能：工作台模板 / AI员工 / 技能 / 连接器；页头与标签栏常驻挂载以保留下划线滑移动效。 */
export function ExtensionsPage() {
  const { tab } = useParams();
  const navigate = useNavigate();
  const [actionsHost, setActionsHost] = useState<HTMLDivElement | null>(null);
  const active = extensionTabs.find((t) => t.key === tab);
  if (!active) return <Navigate to="/extensions/connectors" replace />;

  return (
    <PageShell>
      <PageHeader
        title="拓展·技能"
        description={active.description}
        actions={<div ref={setActionsHost} className="flex items-center gap-2" />}
      />
      <ExtensionsTabBar tab={active.key} onChange={(next) => navigate(`/extensions/${next}`)} />
      {active.key === 'connectors' ? (
        <ConnectorsTab actionsHost={actionsHost} />
      ) : active.key === 'skills' ? (
        <SkillsTab actionsHost={actionsHost} />
      ) : active.key === 'agents' ? (
        <AgentsTab actionsHost={actionsHost} />
      ) : (
        <EmptyState description={`${active.label} · 开发中`} />
      )}
    </PageShell>
  );
}
