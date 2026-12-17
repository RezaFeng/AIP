import { Boxes } from 'lucide-react';
import { useState } from 'react';
import { useSearchParams } from 'react-router';
import type { Model, Provider } from '@/api/models';
import { EmptyState } from '@/components/EmptyState';
import { PageHeader, PageShell } from '@/components/PageShell';
import { Button } from '@/components/ui/button';
import { Tabs, TabsContent, TabsList, TabsTrigger } from '@/components/ui/tabs';
import { usePermissions } from '@/features/auth/permissions';
import {
  PublishGrantDrawer,
  type PublishableAsset,
} from '@/features/governance/PublishGrantDrawer';
import { ImportModelsDrawer } from './ImportModelsDrawer';
import { ModelEditDrawer } from './ModelEditDrawer';
import { ModelTable } from './ModelTable';
import { ProviderDrawer } from './ProviderDrawer';
import { ProviderTable } from './ProviderTable';
import { useModelAdminCache, useModels, useProviders } from './queries';

type Tab = 'models' | 'providers';

type Overlay =
  | { type: 'provider'; provider?: Provider }
  | { type: 'import'; providerId?: number }
  | { type: 'model'; model: Model }
  | { type: 'publish'; modelId: number };

const descriptions: Record<Tab, string> = {
  models: '统一管理模型接入、能力覆写、归属层级与发布授权。',
  providers: '集中维护供应商地址、接入凭据及连接状态。',
};

const guideSteps = ['添加供应商', '多选接入模型', '发布与单位授权'];

function toPublishableModel(model: Model): PublishableAsset {
  return {
    resourceType: 'model',
    id: model.id,
    name: model.display_name,
    version: model.version,
    ownerScope: model.owner_scope,
    publishStatus: model.publish_status,
    publishedVersion: model.published_version,
    hasUnpublishedChanges: model.has_unpublished_changes,
    pendingTicketId: model.pending_ticket_id,
    shareScope: model.share_scope,
    canPublish: model.can_publish,
    canGrant: model.can_grant,
  };
}

export function ModelManagementPage() {
  const [params, setParams] = useSearchParams();
  const { canManageProvider } = usePermissions();
  const cache = useModelAdminCache();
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
  const publishTarget =
    overlay?.type === 'publish'
      ? (models.data ?? []).find((m) => m.id === overlay.modelId)
      : undefined;

  const actions = canManageProvider ? (
    tab === 'models' ? (
      <Button type="button" onClick={() => openOverlay({ type: 'import' })}>
        接入模型
      </Button>
    ) : (
      <Button type="button" onClick={() => openOverlay({ type: 'provider' })}>
        添加供应商
      </Button>
    )
  ) : undefined;

  return (
    <PageShell>
      <PageHeader title="模型管理" description={descriptions[tab]} actions={!isEmpty && actions} />

      <Tabs
        value={tab}
        onValueChange={(key) => setParams(key === 'models' ? {} : { tab: key }, { replace: true })}
        className="gap-4"
      >
        <TabsList variant="line">
          <TabsTrigger value="models">模型列表</TabsTrigger>
          <TabsTrigger value="providers">供应商</TabsTrigger>
        </TabsList>

        {isEmpty ? (
          <OnboardingEmptyState
            canCreate={canManageProvider}
            onStart={() => openOverlay({ type: 'provider' })}
          />
        ) : (
          <>
            <TabsContent value="models">
              <ModelTable
                models={models.data ?? []}
                providers={providers.data ?? []}
                loading={models.isPending}
                onEdit={(model) => openOverlay({ type: 'model', model })}
                onPublish={(model) => openOverlay({ type: 'publish', modelId: model.id })}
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
          </>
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
      <PublishGrantDrawer
        open={overlayOpen && overlay?.type === 'publish' && Boolean(publishTarget)}
        asset={publishTarget ? toPublishableModel(publishTarget) : undefined}
        sessionKey={sessionKey}
        onOpenChange={setOverlayOpen}
        onChanged={async () => {
          await cache.refreshModels();
        }}
      />
    </PageShell>
  );
}

function OnboardingEmptyState({ canCreate, onStart }: { canCreate: boolean; onStart: () => void }) {
  return (
    <EmptyState
      className="py-24"
      icon={
        <span className="inline-flex size-16 items-center justify-center rounded-xl bg-[var(--nw-primary-subtle)] text-primary">
          <Boxes className="size-8" />
        </span>
      }
      title="还没有接入模型"
      description="添加供应商后自动获取模型列表，多选接入并分别配置参数，再按单位或组织发布授权。"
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
          {canCreate && (
            <Button type="button" onClick={onStart}>
              添加供应商
            </Button>
          )}
        </div>
      }
    />
  );
}
