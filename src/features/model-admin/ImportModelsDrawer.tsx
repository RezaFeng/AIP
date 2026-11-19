import { useMutation, useQuery, type UseQueryResult } from '@tanstack/react-query';
import { App, Button, Checkbox, Drawer, Empty, Input, Select, Spin } from 'antd';
import { Search, X } from 'lucide-react';
import { useState } from 'react';
import {
  modelApi,
  providerApi,
  type DiscoveredModel,
  type Model,
  type ModelDiscovery,
  type ModelParams,
} from '@/api/models';
import { breakpoints } from '@/app/breakpoints';
import { useMinWidth } from '@/hooks/useMediaQuery';
import { matchesKeyword } from '@/utils/search';
import { failureLabel } from './labels';
import { ModelCard } from './ModelCard';
import { ModelParamsForm } from './ModelParamsForm';
import { useModelAdminCache, useProviders } from './queries';
import { describeError, testModel, type TestOutcome } from './testing';
import shared from '@/styles/shared.module.css';
import styles from './ImportModelsDrawer.module.css';

interface Props {
  providerId?: number;
  onClosed: () => void;
}

const PARAMS_FORM_ID = 'import-model-params';

export function ImportModelsDrawer({ providerId: initialProviderId, onClosed }: Props) {
  const { message } = App.useApp();
  const cache = useModelAdminCache();
  const isLaptopUp = useMinWidth(breakpoints.laptop);
  const { data: providers = [] } = useProviders();
  const [open, setOpen] = useState(true);
  const [providerId, setProviderId] = useState(initialProviderId);
  const [keyword, setKeyword] = useState('');
  const [selected, setSelected] = useState<string[]>([]);
  const [drafts, setDrafts] = useState<Record<string, ModelParams>>({});
  const [editing, setEditing] = useState<DiscoveredModel>();
  const [imported, setImported] = useState<Model[]>();
  const [outcomes, setOutcomes] = useState<Record<number, TestOutcome>>({});

  const discovery = useQuery({
    queryKey: ['provider-models', providerId],
    queryFn: () => providerApi.discover(providerId!),
    enabled: providerId !== undefined,
    staleTime: 0,
  });
  const candidates = discovery.data?.models ?? [];
  const selectable = candidates.filter((m) => !m.already_added);
  const visible = candidates.filter((m) => matchesKeyword(keyword, m.external_id, m.display_name));
  const paramsOf = (m: DiscoveredModel) => drafts[m.external_id] ?? defaultParams(m);

  const switchProvider = (id: number) => {
    setProviderId(id);
    setSelected([]);
    setDrafts({});
    setEditing(undefined);
  };

  const toggle = (id: string, checked: boolean) =>
    setSelected((prev) => (checked ? [...prev, id] : prev.filter((x) => x !== id)));

  /** 导入勾选的模型，随后逐个测试（测试结果决定模型能否在用户端使用）。 */
  const save = useMutation({
    mutationFn: () =>
      modelApi.import(
        providerId!,
        candidates
          .filter((m) => selected.includes(m.external_id))
          .map((m) => ({ external_id: m.external_id, ...paramsOf(m) })),
      ),
    onSuccess: async (result) => {
      if (result.skipped_existing.length) {
        message.warning(`已跳过已接入的模型：${result.skipped_existing.join('、')}`);
      }
      setEditing(undefined);
      setImported(result.created);
      await cache.refreshModels();
      await testAll(result.created);
    },
    onError: (error) => {
      message.error(error.message);
    },
  });

  const testAll = async (models: Model[]) => {
    setOutcomes(Object.fromEntries(models.map((m) => [m.id, { status: 'testing' }])));
    await Promise.all(
      models.map(async (model) => {
        const outcome = await testModel(model).catch(describeError);
        setOutcomes((prev) => ({ ...prev, [model.id]: outcome }));
      }),
    );
    await cache.refreshModels();
  };

  const showList = !editing || isLaptopUp;
  const size = !isLaptopUp ? '100%' : editing ? 1200 : 700;

  return (
    <Drawer
      open={open}
      title="从供应商接入模型"
      size={size}
      onClose={() => setOpen(false)}
      afterOpenChange={(visible) => !visible && onClosed()}
      footer={
        <div className={shared.drawerFooter}>
          {imported ? (
            <Button type="primary" onClick={() => setOpen(false)}>
              完成
            </Button>
          ) : (
            <>
              <Button onClick={() => setOpen(false)}>取消</Button>
              <Button
                type="primary"
                disabled={!selected.length}
                loading={save.isPending}
                onClick={() => save.mutate()}
              >
                保存{selected.length > 0 && `（${selected.length}）`}
              </Button>
            </>
          )}
        </div>
      }
    >
      <div className={styles.body} data-editing={Boolean(editing) && isLaptopUp}>
        {showList && (
          <section className={styles.main}>
            {imported ? (
              <>
                <h3 className={styles.heading}>测试已接入的模型</h3>
                {imported.map((model) => (
                  <ModelCard
                    key={model.id}
                    name={model.display_name}
                    externalId={model.external_id}
                    params={model}
                    outcome={outcomes[model.id]}
                  />
                ))}
              </>
            ) : (
              <>
                <div className={styles.providerBar}>
                  <span>供应商</span>
                  <Select
                    className={styles.providerSelect}
                    placeholder="选择供应商"
                    value={providerId}
                    onChange={switchProvider}
                    options={providers
                      .filter((p) => p.status === 1)
                      .map((p) => ({ value: p.id, label: p.name }))}
                  />
                  <Button
                    disabled={providerId === undefined}
                    loading={discovery.isFetching}
                    onClick={() => discovery.refetch()}
                  >
                    获取模型
                  </Button>
                  <DiscoveryStatus discovery={discovery} />
                </div>

                <h3 className={styles.heading}>选择模型</h3>
                <Input
                  prefix={<Search size={16} />}
                  placeholder="搜索模型 ID 或名称"
                  allowClear
                  value={keyword}
                  onChange={(e) => setKeyword(e.target.value)}
                />
                <Checkbox
                  className={styles.selectAll}
                  disabled={!selectable.length}
                  checked={selectable.length > 0 && selected.length === selectable.length}
                  indeterminate={selected.length > 0 && selected.length < selectable.length}
                  onChange={(e) =>
                    setSelected(e.target.checked ? selectable.map((m) => m.external_id) : [])
                  }
                >
                  全选 · 已选择 {selected.length} / {selectable.length} 个模型
                </Checkbox>

                <Spin spinning={discovery.isFetching}>
                  <div className={styles.list}>
                    {visible.map((m) => (
                      <ModelCard
                        key={m.external_id}
                        name={paramsOf(m).display_name}
                        externalId={m.external_id}
                        params={paramsOf(m)}
                        added={m.already_added}
                        active={editing?.external_id === m.external_id}
                        checked={selected.includes(m.external_id)}
                        onCheck={(checked) => toggle(m.external_id, checked)}
                        onEdit={() => setEditing(m)}
                      />
                    ))}
                    {!visible.length && !discovery.isFetching && (
                      <Empty
                        image={Empty.PRESENTED_IMAGE_SIMPLE}
                        description={providerId ? '没有可接入的模型' : '请先选择供应商'}
                      />
                    )}
                  </div>
                </Spin>

                <div className={styles.authorization}>
                  <h3 className={styles.heading}>
                    单位授权 <span className={styles.hint}>暂未开放</span>
                  </h3>
                  <Select
                    disabled
                    mode="multiple"
                    className={styles.fullWidth}
                    placeholder="单位授权暂未开放，启用的模型对全部组织可见"
                  />
                </div>
              </>
            )}
          </section>
        )}

        {editing && (
          <section className={styles.panel}>
            <header className={styles.panelHeader}>
              <h3 className={styles.heading}>编辑参数 · {paramsOf(editing).display_name}</h3>
              <Button
                type="text"
                size="small"
                icon={<X size={16} />}
                onClick={() => setEditing(undefined)}
                aria-label="关闭参数编辑"
              />
            </header>
            <ModelParamsForm
              id={PARAMS_FORM_ID}
              externalId={editing.external_id}
              value={paramsOf(editing)}
              onSubmit={(params) => {
                setDrafts((prev) => ({ ...prev, [editing.external_id]: params }));
                setEditing(undefined);
              }}
            />
            <Button htmlType="submit" form={PARAMS_FORM_ID} className={styles.done}>
              完成
            </Button>
          </section>
        )}
      </div>
    </Drawer>
  );
}

function DiscoveryStatus({ discovery }: { discovery: UseQueryResult<ModelDiscovery> }) {
  const { data, error, isFetching } = discovery;
  if (isFetching) return null;
  if (error) return <span className={styles.failed}>{(error as Error).message}</span>;
  if (!data) return null;
  if (!data.available) return <span className={styles.failed}>{failureLabel(data.failure)}</span>;
  return (
    <span className={styles.succeeded}>已获取全部 {data.models.length} 个模型 · 刚刚更新</span>
  );
}

/** 发现的模型只有 ID 和名称，能力按模型 ID 粗略预填，由管理员确认后经一键测试验证。 */
function defaultParams({ external_id, display_name }: DiscoveredModel): ModelParams {
  const id = external_id.toLowerCase();
  const capabilities: ModelParams['capabilities'] = /embed/.test(id)
    ? ['embedding']
    : [
        'text',
        'streaming',
        ...(/vl|vision/.test(id) ? (['vision'] as const) : []),
        ...(/reason|r1|think/.test(id) ? (['reasoning_summary'] as const) : []),
      ];
  return { display_name, capabilities, context_window: null };
}
