import { useState } from 'react';
import { Navigate, useNavigate, useParams } from 'react-router';
import { breakpoints } from '@/app/breakpoints';
import { EmptyState } from '@/components/EmptyState';
import { PageHeader, PageShell } from '@/components/PageShell';
import { Tabs, TabsContent } from '@/components/ui/tabs';
import { useMinWidth } from '@/hooks/useMediaQuery';
import { useTouchHorizontalSwipe } from '@/hooks/useTouchHorizontalSwipe';
import { AgentsTab } from './agents/AgentsTab';
import { ConnectorsTab } from './connectors/ConnectorsTab';
import { ExtensionsTabBar, extensionTabs, type ExtensionTab } from './ExtensionsLayout';
import { SkillsTab } from './skills/SkillsTab';

const extensionTabKeys: ExtensionTab[] = extensionTabs.map((t) => t.key);

/** 拓展·技能：工作台模板 / AI员工 / 技能 / 连接器；页头与标签栏常驻挂载以保留下划线滑移动效与面板切换过渡。 */
export function ExtensionsPage() {
  const { tab } = useParams();
  const navigate = useNavigate();
  const isLaptopUp = useMinWidth(breakpoints.laptop);
  const [actionsHost, setActionsHost] = useState<HTMLDivElement | null>(null);
  const active = extensionTabs.find((t) => t.key === tab);
  const activeIndex = active ? extensionTabKeys.indexOf(active.key) : -1;
  const swipeHandlers = useTouchHorizontalSwipe({
    enabled: !isLaptopUp && Boolean(active),
    onSwipeLeft:
      activeIndex >= 0 && activeIndex < extensionTabKeys.length - 1
        ? () => navigate(`/extensions/${extensionTabKeys[activeIndex + 1]}`)
        : undefined,
    onSwipeRight:
      activeIndex > 0
        ? () => navigate(`/extensions/${extensionTabKeys[activeIndex - 1]}`)
        : undefined,
  });

  if (!active) return <Navigate to="/extensions/connectors" replace />;

  return (
    <PageShell className="min-h-full touch-pan-y" {...swipeHandlers}>
      <PageHeader
        title="拓展·技能"
        description={active.description}
        actions={<div ref={setActionsHost} className="flex items-center gap-2" />}
      />
      <Tabs
        value={active.key}
        onValueChange={(next) => navigate(`/extensions/${next as ExtensionTab}`)}
        className="gap-5"
      >
        <ExtensionsTabBar />
        <TabsContent value="templates">
          <div className="flex flex-col gap-5">
            <EmptyState description="工作台模板 · 开发中" />
          </div>
        </TabsContent>
        <TabsContent value="agents">
          <div className="flex flex-col gap-5">
            <AgentsTab actionsHost={active.key === 'agents' ? actionsHost : null} />
          </div>
        </TabsContent>
        <TabsContent value="skills">
          <div className="flex flex-col gap-5">
            <SkillsTab actionsHost={active.key === 'skills' ? actionsHost : null} />
          </div>
        </TabsContent>
        <TabsContent value="connectors">
          <div className="flex flex-col gap-5">
            <ConnectorsTab actionsHost={active.key === 'connectors' ? actionsHost : null} />
          </div>
        </TabsContent>
      </Tabs>
    </PageShell>
  );
}
