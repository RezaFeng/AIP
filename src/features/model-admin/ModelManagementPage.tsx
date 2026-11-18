import { App, Button, Empty, Tabs } from 'antd';
import { Boxes } from 'lucide-react';
import { useState } from 'react';
import { useSearchParams } from 'react-router';
import type { Model, Provider } from '@/api/models';
import { ImportModelsDrawer } from './ImportModelsDrawer';
import { ModelEditDrawer } from './ModelEditDrawer';
import { ModelTable } from './ModelTable';
import { ProviderDrawer } from './ProviderDrawer';
import { ProviderTable } from './ProviderTable';
import { useModels, useProviders } from './queries';
import page from '@/styles/page.module.css';
import styles from './ModelManagementPage.module.css';

type Tab = 'models' | 'providers';

type Overlay =
  | { type: 'provider'; provider?: Provider }
  | { type: 'import'; providerId?: number }
  | { type: 'model'; model: Model };

const descriptions: Record<Tab, string> = {
  models: '统一管理模型接入、能力配置及用户端可用范围。',
  providers: '集中维护供应商地址、接入凭据及连接状态。',
};

export function ModelManagementPage() {
  const { message } = App.useApp();
  const [params, setParams] = useSearchParams();
  const tab: Tab = params.get('tab') === 'providers' ? 'providers' : 'models';
  const [overlay, setOverlay] = useState<Overlay>();
  const providers = useProviders();
  const models = useModels();
  const closeOverlay = () => setOverlay(undefined);

  const isEmpty = providers.data?.length === 0 && models.data?.length === 0;

  const actions =
    tab === 'models' ? (
      <>
        <Button onClick={() => message.info('单位模型授权暂未开放，启用的模型对全部组织可见')}>
          单位模型授权
        </Button>
        <Button type="primary" onClick={() => setOverlay({ type: 'import' })}>
          接入模型
        </Button>
      </>
    ) : (
      <Button type="primary" onClick={() => setOverlay({ type: 'provider' })}>
        添加供应商
      </Button>
    );

  return (
    <div className={page.page}>
      <header className={page.header}>
        <div>
          <h1 className={page.title}>模型管理</h1>
          <p className={page.description}>{descriptions[tab]}</p>
        </div>
        {!isEmpty && <div className={page.actions}>{actions}</div>}
      </header>

      <Tabs
        activeKey={tab}
        onChange={(key) => setParams(key === 'models' ? {} : { tab: key }, { replace: true })}
        items={[
          { key: 'models', label: '模型列表' },
          { key: 'providers', label: '供应商' },
        ]}
      />

      {isEmpty ? (
        <EmptyState onStart={() => setOverlay({ type: 'provider' })} />
      ) : tab === 'models' ? (
        <ModelTable
          models={models.data ?? []}
          providers={providers.data ?? []}
          loading={models.isPending}
          onEdit={(model) => setOverlay({ type: 'model', model })}
        />
      ) : (
        <ProviderTable
          providers={providers.data ?? []}
          models={models.data ?? []}
          loading={providers.isPending}
          onEdit={(provider) => setOverlay({ type: 'provider', provider })}
          onImport={(provider) => setOverlay({ type: 'import', providerId: provider.id })}
        />
      )}

      {overlay?.type === 'provider' && (
        <ProviderDrawer provider={overlay.provider} onClosed={closeOverlay} />
      )}
      {overlay?.type === 'import' && (
        <ImportModelsDrawer providerId={overlay.providerId} onClosed={closeOverlay} />
      )}
      {overlay?.type === 'model' && (
        <ModelEditDrawer model={overlay.model} onClosed={closeOverlay} />
      )}
    </div>
  );
}

function EmptyState({ onStart }: { onStart: () => void }) {
  return (
    <Empty
      className={styles.empty}
      image={
        <span className={styles.emptyIcon}>
          <Boxes size={30} />
        </span>
      }
      styles={{ image: { height: 'auto' } }}
      description={
        <>
          <h2 className={styles.emptyTitle}>还没有接入模型</h2>
          <p className={page.description}>
            添加供应商后自动获取模型列表，多选接入并分别配置参数，再为单位开放所需模型。
          </p>
        </>
      }
    >
      <div className={styles.emptyActions}>
        <ol className={styles.steps}>
          <li>添加供应商</li>
          <li>多选接入模型</li>
          <li>单位多模型授权</li>
        </ol>
        <Button type="primary" onClick={onStart}>
          添加供应商
        </Button>
      </div>
    </Empty>
  );
}
