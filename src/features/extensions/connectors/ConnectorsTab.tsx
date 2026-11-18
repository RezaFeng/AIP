import { Alert, App, Button, Dropdown, Empty, Skeleton, Tag } from 'antd';
import { Check, CloudSun, Ellipsis, Globe, Monitor, Plug, Plus } from 'lucide-react';
import { useState } from 'react';
import { toolApi } from '@/api/extensions';
import { displayName, useCurrentUser } from '@/features/auth/useCurrentUser';
import { useAction } from '@/hooks/useAction';
import {
  ExtensionsHeader,
  ResourceCard,
  ResourceFilters,
  ResourceGrid,
  type Scope,
} from '../ExtensionsLayout';
import { AddConnectorDrawer } from './AddConnectorDrawer';
import type { Connector } from './connector';
import { ConnectorDrawer } from './ConnectorDrawer';
import { useConnectors, useRefreshConnectors } from './queries';
import page from '@/styles/page.module.css';

/** 编辑中的连接器以其工具 ID 定位：修改地址后连接器的 URL 会变。 */
type Overlay = { type: 'add' } | { type: 'edit'; toolIds: number[] };

/** 连接器：个人页为我接入的 MCP 服务（按地址聚合的工具），共享资源暂为静态示例。 */
export function ConnectorsTab() {
  const [scope, setScope] = useState<Scope>('mine');
  const [keyword, setKeyword] = useState('');
  const [overlay, setOverlay] = useState<Overlay>();
  const { data, isPending } = useConnectors();
  const connectors = data?.connectors ?? [];
  // 抽屉总是读取最新数据；连接器被删空后自然关闭
  const editing =
    overlay?.type === 'edit'
      ? connectors.find((c) => c.tools.some((t) => overlay.toolIds.includes(t.id)))
      : undefined;
  const close = () => setOverlay(undefined);
  const edit = (connector: Connector) =>
    setOverlay({ type: 'edit', toolIds: connector.tools.map((t) => t.id) });

  return (
    <div className={page.page}>
      <ExtensionsHeader
        tab="connectors"
        actions={
          <Button type="primary" onClick={() => setOverlay({ type: 'add' })}>
            添加连接器
          </Button>
        }
      />
      <ResourceFilters
        scope={scope}
        onScopeChange={setScope}
        keyword={keyword}
        onKeywordChange={setKeyword}
        placeholder="搜索连接器名称或地址"
      />

      {scope === 'shared' ? (
        <SharedSamples keyword={keyword} />
      ) : isPending ? (
        <Skeleton active />
      ) : connectors.length === 0 ? (
        <Empty
          className={page.empty}
          description="还没有连接器，接入业务系统的 MCP 服务后，AI员工即可调用其中的工具"
        >
          <Button type="primary" onClick={() => setOverlay({ type: 'add' })}>
            添加连接器
          </Button>
        </Empty>
      ) : (
        <ResourceGrid
          items={connectors.filter((c) =>
            `${c.name} ${c.url}`.toLowerCase().includes(keyword.trim().toLowerCase()),
          )}
          render={(connector) => (
            <ConnectorCard
              key={connector.url}
              connector={connector}
              onEdit={() => edit(connector)}
            />
          )}
        />
      )}

      {overlay?.type === 'add' && (
        <AddConnectorDrawer toolNames={data?.toolNames ?? []} onClosed={close} />
      )}
      {editing && (
        <ConnectorDrawer connector={editing} toolNames={data?.toolNames ?? []} onClosed={close} />
      )}
    </div>
  );
}

interface CardProps {
  connector: Connector;
  onEdit: () => void;
}

/** 连接器卡片：点击编辑；“…”菜单为编辑与删除。 */
function ConnectorCard({ connector, onEdit }: CardProps) {
  const { modal } = App.useApp();
  const { data: me } = useCurrentUser();
  const refresh = useRefreshConnectors();
  const { run } = useAction(refresh);
  const disabled = connector.tools.filter((t) => !t.enabled).length;

  const remove = () =>
    modal.confirm({
      title: `删除连接器“${connector.name}”？`,
      content: `将删除其下 ${connector.tools.length} 个工具，使用这些工具的 AI员工将无法再调用。`,
      okText: '删除',
      okButtonProps: { danger: true },
      onOk: () =>
        run(async () => {
          for (const tool of connector.tools) await toolApi.remove(tool.id);
        }, '连接器已删除'),
    });

  return (
    <ResourceCard
      icon={<Plug size={18} />}
      title={connector.name}
      onOpen={onEdit}
      extra={
        <Dropdown
          trigger={['click']}
          menu={{
            items: [
              { key: 'edit', label: '编辑', onClick: onEdit },
              { key: 'remove', label: '删除', danger: true, onClick: remove },
            ],
          }}
        >
          <Button type="text" size="small" icon={<Ellipsis size={16} />} aria-label="更多操作" />
        </Dropdown>
      }
      description={`${connector.tools.length} 个工具：${connector.tools.map((t) => t.mcp_tool_name).join('、')}`}
      meta={[
        me ? displayName(me) : '',
        disabled ? `${disabled} 个工具已停用` : connector.hasCredentials ? '已配置凭据' : '',
      ]
        .filter(Boolean)
        .join(' · ')}
      tag={
        connector.visibility === 'public' ? (
          <Tag color="blue" variant="filled">
            公开
          </Tag>
        ) : (
          <Tag variant="filled">仅自己</Tag>
        )
      }
    />
  );
}

/** 共享资源：后端暂无可聚合的共享连接器，按原型展示示例，添加操作提示暂未开放。 */
const samples = [
  {
    name: 'PMS 生产管理系统',
    icon: Globe,
    description: '打开系统网页并登录，复用登录态查询台账与缺陷记录。',
    owner: '张工 · 生产技术部',
    domain: '资产域',
    added: true,
  },
  {
    name: '生产指挥系统',
    icon: Monitor,
    description: '复用当前登录态读取告警、运行信息与处置记录。',
    owner: '王工 · 生产指挥中心',
    domain: '输配电域',
  },
  {
    name: '气象预警服务',
    icon: CloudSun,
    description: '通过服务凭证获取天气与预警信息，支持自动任务。',
    owner: '李工 · 应急管理部',
    domain: '输配电域',
  },
  {
    name: '统一工作票服务',
    icon: Plug,
    description: '连接工作票查询与状态跟踪能力，供 AI员工调用。',
    owner: '陈工 · 安全监管部',
    domain: '资产域',
  },
];

function SharedSamples({ keyword }: { keyword: string }) {
  const { message } = App.useApp();
  return (
    <>
      <Alert type="info" showIcon title="共享连接器暂未开放，以下为示例。" />
      <ResourceGrid
        items={samples.filter((s) => s.name.toLowerCase().includes(keyword.trim().toLowerCase()))}
        render={(sample) => (
          <ResourceCard
            key={sample.name}
            icon={<sample.icon size={18} />}
            title={sample.name}
            extra={
              sample.added ? (
                <Tag color="blue" variant="filled" icon={<Check size={12} />}>
                  已添加
                </Tag>
              ) : (
                <Button
                  type="text"
                  size="small"
                  icon={<Plus size={16} />}
                  aria-label="添加"
                  onClick={() => message.info('共享连接器暂未开放')}
                />
              )
            }
            description={sample.description}
            meta={sample.owner}
            tag={
              <Tag color="blue" variant="filled">
                {sample.domain}
              </Tag>
            }
          />
        )}
      />
    </>
  );
}
