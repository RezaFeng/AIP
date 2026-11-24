import { Boxes } from 'lucide-react';
import { useState } from 'react';
import { useSearchParams } from 'react-router';
import { toast } from 'sonner';
import type { Model, Provider } from '@/api/models';
import { EmptyState } from '@/components/EmptyState';
import { PageHeader, PageShell } from '@/components/PageShell';
import { Button } from '@/components/ui/button';
import { Tabs, TabsContent, TabsContents, TabsList, TabsTrigger } from '@/components/ui/tabs';
import { ImportModelsDrawer } from './ImportModelsDrawer';
import { ModelEditDrawer } from './ModelEditDrawer';
import { ModelTable } from './ModelTable';
import { ProviderDrawer } from './ProviderDrawer';
import { ProviderTable } from './ProviderTable';
import { useModels, useProviders } from './queries';

type Tab = 'models' | 'providers';

type Overlay =
  | { type: 'provider'; provider?: Provider }
  | { type: 'import'; providerId?: number }
  | { type: 'model'; model: Model };

const descriptions: Record<Tab, string> = {
  models: '统一管理模型接入、能力配置及用户端可用范围。',
  providers: '集中维护供应商地址、接入凭据及连接状态。',
};

const guideSteps = ['添加供应商', '多选接入模型', '单位多模型授权'];

export function ModelManagementPage() {
  const [params, setParams] = useSearchParams();
  const tab: Tab = params.get('tab') === 'providers' ? 'providers' : 'models';
  const [overlay, setOverlay] = useState<Overlay>();
  const [overlayOpen, setOverlayOpen] = useState(false);
  const [sessionKey, setSessionKey] = useState(0);
  const providers = useProviders();
  const models = useModels();

  const openOverlay = (next: Overlay) => {
    setOverlay(next);
    setOverlayOpen(true);
    setSessionKey((k) => k + 1);
  };

  const isEmpty = providers.data?.length === 0 && models.data?.length === 0;

  const actions =
    tab === 'models' ? (
      <>
        <Button
          type="button"
          variant="outline"
          onClick={() => toast.info('单位模型授权暂未开放，启用的模型对全部组织可见')}
        >
          单位模型授权
        </Button>
        <Button type="button" onClick={() => openOverlay({ type: 'import' })}>
          接入模型
        </Button>
      </>
    ) : (
      <Button type="button" onClick={() => openOverlay({ type: 'provider' })}>
        添加供应商
      </Button>
    );

  return (
    <PageShell>
      <PageHeader title="模型管理" description={descriptions[tab]} actions={!isEmpty && actions} />

      <Tabs
        value={tab}
        onValueChange={(key) => setParams(key === 'models' ? {} : { tab: key }, { replace: true })}
        className="gap-4"
      >
        <TabsList
          variant="line"
          className="h-auto w-full justify-start gap-6 border-b border-border p-0"
        >
          <TabsTrigger
            value="models"
            className="h-auto flex-none rounded-none px-0 pt-1 pb-2.5 text-sm data-[state=active]:text-primary"
          >
            模型列表
          </TabsTrigger>
          <TabsTrigger
            value="providers"
            className="h-auto flex-none rounded-none px-0 pt-1 pb-2.5 text-sm data-[state=active]:text-primary"
          >
            供应商
          </TabsTrigger>
        </TabsList>

        {isEmpty ? (
          <OnboardingEmptyState onStart={() => openOverlay({ type: 'provider' })} />
        ) : (
          <TabsContents>
            <TabsContent value="models">
              <ModelTable
                models={models.data ?? []}
                providers={providers.data ?? []}
                loading={models.isPending}
                onEdit={(model) => openOverlay({ type: 'model', model })}
              />
            </TabsContent>
            <TabsContent value="providers">
              <ProviderTable
                providers={providers.data ?? []}
                models={models.data ?? []}
                loading={providers.isPending}
                onEdit={(provider) => openOverlay({ type: 'provider', provider })}
                onImport={(provider) => openOverlay({ type: 'import', providerId: provider.id })}
              />
            </TabsContent>
          </TabsContents>
        )}
      </Tabs>

      <ProviderDrawer
        open={overlayOpen && overlay?.type === 'provider'}
        provider={overlay?.type === 'provider' ? overlay.provider : undefined}
        sessionKey={sessionKey}
        onOpenChange={setOverlayOpen}
      />
      <ImportModelsDrawer
        open={overlayOpen && overlay?.type === 'import'}
        providerId={overlay?.type === 'import' ? overlay.providerId : undefined}
        sessionKey={sessionKey}
        onOpenChange={setOverlayOpen}
      />
      <ModelEditDrawer
        open={overlayOpen && overlay?.type === 'model'}
        model={overlay?.type === 'model' ? overlay.model : undefined}
        sessionKey={sessionKey}
        onOpenChange={setOverlayOpen}
      />
    </PageShell>
  );
}

function OnboardingEmptyState({ onStart }: { onStart: () => void }) {
  return (
    <EmptyState
      className="py-24"
      icon={
        <span className="inline-flex size-16 items-center justify-center rounded-xl bg-[var(--nw-primary-subtle)] text-primary">
          <Boxes className="size-8" />
        </span>
      }
      title="还没有接入模型"
      description="添加供应商后自动获取模型列表，多选接入并分别配置参数，再为单位开放所需模型。"
      action={
        <div className="mt-2 flex flex-col items-center gap-4">
          <ol className="flex flex-wrap justify-center gap-5 text-sm text-foreground">
            {guideSteps.map((step, index) => (
              <li key={step} className="flex items-center gap-2">
                <span className="font-mono text-xs font-medium text-primary">
                  {String(index + 1).padStart(2, '0')}
                </span>
                <span>{step}</span>
              </li>
            ))}
          </ol>
          <Button type="button" onClick={onStart}>
            添加供应商
          </Button>
        </div>
      }
    />
  );
}
