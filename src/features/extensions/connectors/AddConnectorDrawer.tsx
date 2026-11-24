import { useMutation } from '@tanstack/react-query';
import { App, Button, Checkbox, Drawer, Empty, Form, Pagination } from 'antd';
import { useRef, useState } from 'react';
import { connectionApi, type McpConnection, type SyncItem } from '@/api/extensions';
import { usePagination } from '@/hooks/usePagination';
import { toggled } from '@/utils/set';
import { ConnectionFields } from './ConnectionFields';
import {
  connectionValuesOf,
  declaredEffect,
  TOOL_PAGE_SIZE,
  type ConnectionValues,
} from './connector';
import { EffectTag } from './EffectTag';
import {
  previewRemote,
  publishTools,
  saveConnection,
  useRefreshConnectors,
  type RemotePreview,
} from './queries';
import shared from '@/styles/shared.module.css';
import styles from './Connectors.module.css';

interface Props {
  onClosed: () => void;
}

/**
 * 添加连接器：保存 MCP 连接后对比远端工具，勾选后批量发布。
 * 后端只能对已保存的连接发现工具；没有添加任何工具就关闭时，删除这里自动保存的连接。
 */
export function AddConnectorDrawer({ onClosed }: Props) {
  const { message } = App.useApp();
  const refresh = useRefreshConnectors();
  const [form] = Form.useForm<ConnectionValues>();
  const [open, setOpen] = useState(true);
  const [preview, setPreview] = useState<RemotePreview>();
  const [selected, setSelected] = useState<Set<string>>(new Set());
  // 异步流程中读取最新的连接，不经过渲染
  const connection = useRef<McpConnection>(undefined);
  // 已保存到连接的表单值：未再修改时添加工具不必重新保存（密钥、Header 值只写，无法与连接比对）
  const savedValues = useRef('');
  const added = useRef(false);

  const found = preview?.items.filter((i) => i.state === 'added') ?? [];
  const chosen = found.filter((t) => selected.has(t.remote_name));
  const { pageItems, pagination } = usePagination(found, TOOL_PAGE_SIZE);

  /** 按表单保存连接：首次新建，之后表单有修改时更新。 */
  const save = async (values: ConnectionValues) => {
    const snapshot = JSON.stringify(values);
    if (connection.current && snapshot === savedValues.current) return connection.current;
    connection.current = await saveConnection(values, connection.current);
    savedValues.current = snapshot;
    return connection.current;
  };

  const discover = useMutation({
    mutationFn: async (values: ConnectionValues) => previewRemote((await save(values)).id),
    onSuccess: (next) => {
      setPreview(next);
      // 默认选中全部远端新增的工具
      setSelected(new Set(next.items.filter((i) => i.state === 'added').map((i) => i.remote_name)));
    },
    onError: (error) => {
      message.error(error.message);
    },
  });

  const create = useMutation({
    mutationFn: async (values: ConnectionValues) => {
      // 发现后可能又改了配置：连接版本变化时须重新对比再发布
      const target = await save(values);
      const current =
        preview?.connection_version === target.version
          ? preview
          : await connectionApi.syncPreview(target.id);
      const items = current.items.filter((i) =>
        chosen.some((c) => c.remote_name === i.remote_name),
      );
      const failures = await publishTools(target, current, items, values.visibility);
      return { failures, done: items.length - failures.length };
    },
    onSettled: refresh,
    onSuccess: ({ failures, done }) => {
      if (failures.length) {
        message.warning(
          `已添加 ${done} 个工具，${failures.length} 个失败：${failures.join('；')}`,
          8,
        );
      } else {
        message.success('连接器已添加');
      }
      // 至少添加了一个工具才保留连接并关闭
      if (done > 0) {
        added.current = true;
        setOpen(false);
      }
    },
    onError: (error) => {
      message.error(error.message);
    },
  });

  // 校验失败时错误已显示在字段下方
  const submit = () => form.validateFields().then(create.mutate, () => undefined);

  const closed = async () => {
    const orphan = connection.current;
    if (orphan && !added.current) await connectionApi.remove(orphan.id).catch(() => undefined);
    onClosed();
  };

  return (
    <Drawer
      open={open}
      title="添加连接器"
      size={640}
      onClose={() => setOpen(false)}
      afterOpenChange={(visible) => !visible && void closed()}
      footer={
        <div className={shared.drawerFooter}>
          <Button onClick={() => setOpen(false)}>取消</Button>
          <Button
            type="primary"
            disabled={!chosen.length}
            loading={create.isPending}
            onClick={submit}
          >
            {chosen.length ? `添加 ${chosen.length} 个工具` : '添加工具'}
          </Button>
        </div>
      }
    >
      <Form<ConnectionValues>
        form={form}
        layout="vertical"
        initialValues={connectionValuesOf()}
        onFinish={discover.mutate}
      >
        <ConnectionFields />
        <Button htmlType="submit" loading={discover.isPending}>
          {preview ? '重新发现工具' : '连接并发现工具'}
        </Button>
      </Form>

      {preview && (
        <section className={styles.section}>
          <div className={styles.sectionHead}>
            <h3 className={styles.sectionTitle}>选择工具</h3>
            {found.length > 0 && (
              <Checkbox
                checked={chosen.length === found.length}
                indeterminate={chosen.length > 0 && chosen.length < found.length}
                onChange={(e) =>
                  setSelected(new Set(e.target.checked ? found.map((t) => t.remote_name) : []))
                }
              >
                全选 · 已选择 {chosen.length} / {found.length}
              </Checkbox>
            )}
          </div>
          {found.length === 0 ? (
            <Empty image={Empty.PRESENTED_IMAGE_SIMPLE} description="该服务没有可用的工具" />
          ) : (
            <ul className={styles.toolList}>
              {pageItems.map((tool) => (
                <DiscoveredToolRow
                  key={tool.remote_name}
                  tool={tool}
                  description={preview.descriptions.get(tool.remote_name)}
                  checked={selected.has(tool.remote_name)}
                  onChange={(on) => setSelected((prev) => toggled(prev, tool.remote_name, on))}
                />
              ))}
            </ul>
          )}
          <Pagination size="small" align="end" hideOnSinglePage {...pagination} />
        </section>
      )}
    </Drawer>
  );
}

interface RowProps {
  tool: SyncItem;
  description?: string;
  checked: boolean;
  onChange: (checked: boolean) => void;
}

/** 发现到的一个远端工具：勾选与读写属性（审批按连接器设置）。 */
function DiscoveredToolRow({ tool, description, checked, onChange }: RowProps) {
  return (
    <li className={styles.toolRow}>
      <Checkbox checked={checked} onChange={(e) => onChange(e.target.checked)} />
      <div className={styles.toolInfo}>
        <div className={styles.toolName}>
          {tool.remote_name}
          <EffectTag effect={declaredEffect(tool)} />
        </div>
        {description && <p className={styles.toolDescription}>{description}</p>}
      </div>
    </li>
  );
}
