import { App, Button, Descriptions, Dropdown, Input, Select, Space, Tag, Tooltip } from 'antd';
import { CircleAlert, Ellipsis, Search } from 'lucide-react';
import { useState } from 'react';
import { modelApi, type Model, type Provider } from '@/api/models';
import { useAction } from '@/hooks/useAction';
import { matchesKeyword } from '@/utils/search';
import { ResponsiveTable, type ResponsiveColumn } from '@/components/ResponsiveTable';
import {
  availabilityFailureLabel,
  availabilityLabel,
  capabilityLabels,
  formatContextLength,
  modelType,
  modelTypeLabels,
  unverifiedCapabilities,
  type ModelType,
} from './labels';
import { useModelAdminCache } from './queries';
import { describeError, testModel } from './testing';
import page from '@/styles/page.module.css';
import styles from './ModelManagementPage.module.css';

interface Props {
  models: Model[];
  providers: Provider[];
  loading: boolean;
  onEdit: (model: Model) => void;
}

interface Filters {
  keyword: string;
  providerId?: number;
  status?: 0 | 1;
  type?: ModelType;
}

export function ModelTable({ models, providers, loading, onEdit }: Props) {
  const { message, modal } = App.useApp();
  const cache = useModelAdminCache();
  const [filters, setFilters] = useState<Filters>({ keyword: '' });
  const providerName = (id: number) => providers.find((p) => p.id === id)?.name ?? '—';

  const rows = models.filter(
    (m) =>
      matchesKeyword(filters.keyword, m.display_name, m.external_id) &&
      (filters.providerId === undefined || m.provider_id === filters.providerId) &&
      (filters.status === undefined || m.status === filters.status) &&
      (filters.type === undefined || modelType(m) === filters.type),
  );

  const { run } = useAction(cache.refreshModels);

  const confirmDisable = (model: Model) =>
    modal.confirm({
      title: `停用 ${model.display_name}？`,
      content: (
        <>
          <p>停用后，该模型将从用户端的模型选择器中隐藏，并停止接受新的调用。</p>
          <Descriptions
            size="small"
            column={1}
            colon={false}
            className={styles.facts}
            items={[
              { key: 'id', label: '模型 ID', children: model.external_id },
              { key: 'provider', label: '供应商', children: providerName(model.provider_id) },
              { key: 'scope', label: '当前可用范围', children: availabilityLabel(model) },
            ]}
          />
        </>
      ),
      okText: '确认',
      okButtonProps: { danger: true },
      onOk: () => run(() => modelApi.update(model.id, { status: 0 }), '模型已停用'),
    });

  const confirmDelete = (model: Model) =>
    modal.confirm({
      title: `删除 ${model.display_name}？`,
      content: '删除后不可恢复；仍被 AI员工使用的模型无法删除。',
      okText: '删除',
      okButtonProps: { danger: true },
      onOk: () => run(() => modelApi.remove(model.id), '模型已删除'),
    });

  const runTest = async (model: Model) => {
    const key = `test-${model.id}`;
    message.loading({ key, content: `正在测试 ${model.display_name}…`, duration: 0 });
    const outcome = await testModel(model).catch(describeError);
    await cache.refreshModels();
    if (outcome.status === 'passed') {
      message.success({ key, content: `${model.display_name} 测试通过 · ${outcome.latency} ms` });
    } else if (outcome.status === 'failed') {
      message.error({ key, content: `${model.display_name}：${outcome.reason}` });
    }
  };

  const columns: ResponsiveColumn<Model>[] = [
    {
      key: 'name',
      title: '模型名称',
      render: (_, m) => (
        <div>
          <div className={styles.primary}>
            {m.display_name}
            {m.is_default && (
              <Tag color="blue" variant="filled" className={styles.inlineTag}>
                默认
              </Tag>
            )}
          </div>
          <div className={styles.secondary}>{m.external_id}</div>
        </div>
      ),
    },
    { key: 'provider', title: '供应商', render: (_, m) => providerName(m.provider_id) },
    {
      key: 'type',
      title: '模型类型',
      render: (_, m) => {
        const pending = unverifiedCapabilities(m);
        return (
          <span className={styles.withIcon}>
            {modelTypeLabels[modelType(m)]}
            {pending.length > 0 && (
              <Tooltip title={`待验证：${pending.map((c) => capabilityLabels[c]).join('、')}`}>
                <CircleAlert size={14} className={styles.warning} />
              </Tooltip>
            )}
          </span>
        );
      },
    },
    { key: 'context', title: '上下文', render: (_, m) => formatContextLength(m.context_window) },
    {
      key: 'status',
      title: '状态',
      render: (_, m) =>
        m.status !== 1 ? (
          <Tag variant="filled">已停用</Tag>
        ) : m.availability_failure ? (
          <Tooltip title={availabilityFailureLabel(m.availability_failure)}>
            <Tag color="error" variant="filled">
              暂不可用
            </Tag>
          </Tooltip>
        ) : (
          <Tag color="success" variant="filled">
            已启用
          </Tag>
        ),
    },
    { key: 'availability', title: '可用范围', render: (_, m) => availabilityLabel(m) },
    {
      key: 'actions',
      title: '操作',
      render: (_, m) => (
        <Space size={4}>
          <Button type="link" size="small" onClick={() => onEdit(m)}>
            编辑
          </Button>
          {m.status === 1 ? (
            <Button type="link" size="small" onClick={() => confirmDisable(m)}>
              停用
            </Button>
          ) : (
            <Button
              type="link"
              size="small"
              onClick={() => run(() => modelApi.update(m.id, { status: 1 }), '模型已启用')}
            >
              启用
            </Button>
          )}
          <Dropdown
            trigger={['click']}
            menu={{
              items: [
                {
                  key: 'test',
                  label: '一键测试',
                  disabled: m.status !== 1,
                  onClick: () => runTest(m),
                },
                {
                  key: 'default',
                  label: '设为默认',
                  disabled: m.status !== 1 || m.is_default,
                  onClick: () => run(() => modelApi.setDefault(m.id), '已设为默认模型'),
                },
                { type: 'divider' },
                { key: 'delete', label: '删除', danger: true, onClick: () => confirmDelete(m) },
              ],
            }}
          >
            <Button type="text" size="small" icon={<Ellipsis size={16} />} aria-label="更多操作" />
          </Dropdown>
        </Space>
      ),
    },
  ];

  const enabled = models.filter((m) => m.status === 1).length;

  return (
    <>
      <div className={page.filters}>
        <Input
          className={page.search}
          prefix={<Search size={16} />}
          placeholder="搜索模型名称或模型 ID"
          allowClear
          value={filters.keyword}
          onChange={(e) => setFilters({ ...filters, keyword: e.target.value })}
        />
        <Select
          className={page.filter}
          placeholder="全部供应商"
          allowClear
          value={filters.providerId}
          onChange={(providerId) => setFilters({ ...filters, providerId })}
          options={providers.map((p) => ({ value: p.id, label: p.name }))}
        />
        <Select
          className={page.filter}
          placeholder="全部状态"
          allowClear
          value={filters.status}
          onChange={(status) => setFilters({ ...filters, status })}
          options={[
            { value: 1, label: '已启用' },
            { value: 0, label: '已停用' },
          ]}
        />
        <Select
          className={page.filter}
          placeholder="全部模型类型"
          allowClear
          value={filters.type}
          onChange={(type) => setFilters({ ...filters, type })}
          options={Object.entries(modelTypeLabels).map(([value, label]) => ({ value, label }))}
        />
        <Button onClick={() => setFilters({ keyword: '' })}>重置</Button>
      </div>
      <ResponsiveTable
        columns={columns}
        dataSource={rows}
        rowKey="id"
        loading={loading}
        emptyText="没有符合条件的模型"
        summary={`共 ${models.length} 个模型 · ${enabled} 个已启用`}
      />
    </>
  );
}
