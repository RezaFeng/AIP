import { Navigate, useParams } from 'react-router';
import { EmptyState } from '@/components/EmptyState';
import { PageShell } from '@/components/PageShell';
import { AgentsTab } from './agents/AgentsTab';
import { ConnectorsTab } from './connectors/ConnectorsTab';
import { ExtensionsHeader, extensionTabs } from './ExtensionsLayout';
import { SkillsTab } from './skills/SkillsTab';

/** 拓展·技能：工作台模板 / AI员工 / 技能 / 连接器，按交付顺序逐个实现。 */
export function ExtensionsPage() {
  const { tab } = useParams();
  const active = extensionTabs.find((t) => t.key === tab);
  if (!active) return <Navigate to="/extensions/connectors" replace />;
  if (active.key === 'connectors') return <ConnectorsTab />;
  if (active.key === 'skills') return <SkillsTab />;
  if (active.key === 'agents') return <AgentsTab />;

  return (
    <PageShell>
      <ExtensionsHeader tab={active.key} />
      <EmptyState description={`${active.label} · 开发中`} />
    </PageShell>
  );
}
