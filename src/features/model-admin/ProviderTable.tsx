import { App, Button, Dropdown, Input, Select, Space, Spin, Tag } from 'antd';
import { Ellipsis, Search } from 'lucide-react';
import { useState } from 'react';
import { providerApi, type Model, type Provider } from '@/api/models';
import { ResponsiveTable, type ResponsiveColumn } from '@/components/ResponsiveTable';
import { failureLabel, formatCheckedAt } from './labels';
import { useModelAdminCache, useProviderKinds, useProviderTests } from './queries';
import styles from './ModelManagementPage.module.css';

interface Props {
  providers: Provider[];
  models: Model[];
  loading: boolean;
  onEdit: (provider: Provider) => void;
  onImport: (provider: Provider) => void;
}

type Health = 'checking' | 'healthy' | 'failed' | 'disabled';

interface Row extends Provider {
  health: Health;
  failure: string;
  checkedAt?: number;
}

const healthOptions = [
  { value: 'healthy', label: '连接正常' },
  { value: 'failed', label: '连接异常' },
  { value: 'disabled', label: '已停用' },
];

export function ProviderTable({ providers, models, loading, onEdit, onImport }: Props) {
  const { message, modal } = App.useApp();
  const cache = useModelAdminCache();
  const { data: kinds = [] } = useProviderKinds();
  const tests = useProviderTests(providers);
  const [keyword, setKeyword] = useState('');
  const [health, setHealth] = useState<Health>();

  const rows: Row[] = providers.map((provider, i) => {
    const { data, error, isFetching, dataUpdatedAt, errorUpdatedAt } = tests[i];
    const base = {
      ...provider,
      failure: '',
      checkedAt: dataUpdatedAt || errorUpdatedAt || undefined,
    };
    if (provider.status !== 1) return { ...base, health: 'disabled' };
    if (isFetching) return { ...base, health: 'checking' };
    if (error) return { ...base, health: 'failed', failure: error.message };
    if (data && !data.available)
      return { ...base, health: 'failed', failure: failureLabel(data.failure) };
    return { ...base, health: data ? 'healthy' : 'checking' };
  });
  const visible = rows.filter(
    (r) =>
      r.name.toLowerCase().includes(keyword.trim().toLowerCase()) &&
      (health === undefined || r.health === health),
  );

  const act = async (action: () => Promise<unknown>, success: string) => {
    try {
      await action();
      await cache.refreshProviders();
      message.success(success);
    } catch (error) {
      message.error((error as Error).message);
    }
  };

  const confirmDelete = (provider: Provider) =>
    modal.confirm({
      title: `删除供应商 ${provider.name}？`,
      content: '只有未接入任何模型的供应商可以删除。',
      okText: '删除',
      okButtonProps: { danger: true },
      onOk: () => act(() => providerApi.remove(provider.id), '供应商已删除'),
    });

  const columns: ResponsiveColumn<Row>[] = [
    {
      key: 'name',
      title: '供应商',
      render: (_, p) => (
        <div>
          <div className={styles.primary}>{p.name}</div>
          <div className={styles.secondary}>{p.base_url}</div>
        </div>
      ),
    },
    {
      key: 'kind',
      title: '接口协议',
      render: (_, p) => kinds.find((k) => k.kind === p.kind)?.display_name ?? p.kind,
    },
    {
      key: 'models',
      title: '已接入模型',
      render: (_, p) => `${models.filter((m) => m.provider_id === p.id).length} 个`,
    },
    { key: 'health', title: '连接状态', render: (_, p) => <HealthTag row={p} /> },
    {
      key: 'checkedAt',
      title: '最近检测',
      render: (_, p) => (p.checkedAt ? formatCheckedAt(p.checkedAt) : '—'),
    },
    {
      key: 'actions',
      title: '操作',
      render: (_, p) => (
        <Space size={4}>
          <Button type="link" size="small" onClick={() => onEdit(p)}>
            编辑
          </Button>
          {p.health === 'failed' ? (
            <Button type="link" size="small" onClick={() => cache.retestProvider(p.id)}>
              重试
            </Button>
          ) : (
            <Button type="link" size="small" disabled={p.status !== 1} onClick={() => onImport(p)}>
              获取模型
            </Button>
          )}
          <Dropdown
            trigger={['click']}
            menu={{
              items: [
                {
                  key: 'check',
                  label: '检测',
                  disabled: p.status !== 1,
                  onClick: () => cache.retestProvider(p.id),
                },
                p.status === 1
                  ? {
                      key: 'disable',
                      label: '停用',
                      onClick: () =>
                        act(() => providerApi.update(p.id, { status: 0 }), '供应商已停用'),
                    }
                  : {
                      key: 'enable',
                      label: '启用',
                      onClick: () =>
                        act(() => providerApi.update(p.id, { status: 1 }), '供应商已启用'),
                    },
                { type: 'divider' },
                { key: 'delete', label: '删除', danger: true, onClick: () => confirmDelete(p) },
              ],
            }}
          >
            <Button type="text" size="small" icon={<Ellipsis size={16} />} aria-label="更多操作" />
          </Dropdown>
        </Space>
      ),
    },
  ];

  return (
    <>
      <div className={styles.filters}>
        <Input
          className={styles.search}
          prefix={<Search size={16} />}
          placeholder="搜索供应商名称"
          allowClear
          value={keyword}
          onChange={(e) => setKeyword(e.target.value)}
        />
        <Select
          className={styles.filter}
          placeholder="全部连接状态"
          allowClear
          value={health}
          onChange={setHealth}
          options={healthOptions}
        />
        <Button
          onClick={() => {
            setKeyword('');
            setHealth(undefined);
          }}
        >
          重置
        </Button>
      </div>
      <ResponsiveTable
        columns={columns}
        dataSource={visible}
        rowKey="id"
        loading={loading}
        emptyText="没有符合条件的供应商"
        summary={`共 ${providers.length} 家供应商`}
      />
    </>
  );
}

function HealthTag({ row }: { row: Row }) {
  switch (row.health) {
    case 'checking':
      return (
        <span className={styles.withIcon}>
          <Spin size="small" /> 检测中
        </span>
      );
    case 'healthy':
      return (
        <Tag color="success" variant="filled">
          连接正常
        </Tag>
      );
    case 'failed':
      return (
        <Tag color="error" variant="filled">
          {row.failure}
        </Tag>
      );
    case 'disabled':
      return <Tag variant="filled">已停用</Tag>;
  }
}
