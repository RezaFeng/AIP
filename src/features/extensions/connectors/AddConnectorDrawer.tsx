import { useMutation } from '@tanstack/react-query';
import { App, Button, Checkbox, Drawer, Empty, Form, Pagination, Select } from 'antd';
import { useState } from 'react';
import { toolApi, type DiscoveredTool, type ToolEffect } from '@/api/extensions';
import { useCurrentUser } from '@/features/auth/useCurrentUser';
import { usePagination } from '@/hooks/usePagination';
import { ConnectionFields } from './ConnectionFields';
import {
  declaredEffect,
  descriptionFor,
  normalizeServerName,
  TOOL_PAGE_SIZE,
  toolNameFor,
  type ConnectionValues,
} from './connector';
import { EffectTag, UncallableTag } from './EffectTag';
import { LabeledSwitch } from './LabeledSwitch';
import { useRefreshConnectors } from './queries';
import shared from '@/styles/shared.module.css';
import styles from './Connectors.module.css';

interface Props {
  /** 我已用过的工具名，新建时避免重名。 */
  toolNames: string[];
  onClosed: () => void;
}

/** 一次发现的结果：连接参数与远端工具。 */
interface Discovery {
  url: string;
  serverName?: string;
  token?: string;
  tools: DiscoveredTool[];
}

/** 对每个发现到的工具的选择。 */
interface ToolPick {
  selected: boolean;
  effect: ToolEffect;
  approval: boolean;
}

/** 写操作默认调用前需审批，只读不需要。 */
const pickFor = (effect: ToolEffect, selected: boolean): ToolPick => ({
  selected,
  effect,
  approval: effect === 'write',
});

/** 添加连接器：连接 MCP 地址发现工具，勾选后逐个创建（每个远端工具对应一条 y-point 工具）。 */
export function AddConnectorDrawer({ toolNames, onClosed }: Props) {
  const { message } = App.useApp();
  const refresh = useRefreshConnectors();
  const [form] = Form.useForm<ConnectionValues>();
  // 远端未声明读写属性的工具，只有管理员可在核对后确认为只读
  const isAdmin = useCurrentUser().data?.role === 'admin';
  const [open, setOpen] = useState(true);
  const [found, setFound] = useState<Discovery>();
  const [picks, setPicks] = useState<Record<string, ToolPick>>({});
  const [progress, setProgress] = useState(0);

  const tools = found?.tools ?? [];
  const chosen = tools.filter((t) => picks[t.name]?.selected);
  const { pageItems, pagination } = usePagination(tools, TOOL_PAGE_SIZE);

  const updatePick = (name: string, change: Partial<ToolPick>) =>
    setPicks((prev) => ({ ...prev, [name]: { ...prev[name], ...change } }));

  const selectAll = (selected: boolean) =>
    setPicks((prev) =>
      Object.fromEntries(tools.map((t) => [t.name, { ...prev[t.name], selected }])),
    );

  const discover = useMutation({
    mutationFn: ({ url, auth, token }: ConnectionValues) =>
      toolApi.discover(url.trim(), auth === 'bearer' ? token : undefined),
    onSuccess: (discovered, { url, serverName, auth, token }) => {
      setFound({
        url: url.trim(),
        serverName: serverName ? normalizeServerName(serverName) : undefined,
        token: auth === 'bearer' ? token : undefined,
        tools: discovered,
      });
      setPicks(
        Object.fromEntries(discovered.map((t) => [t.name, pickFor(declaredEffect(t), true)])),
      );
    },
    onError: (error) => {
      message.error(error.message);
    },
  });

  /** 逐个创建：每次创建后端都会重新连接远端核对工具结构，并发容易触发限流。 */
  const create = useMutation({
    mutationFn: async ({ visibility, shareCredentials }: ConnectionValues) => {
      const taken = new Set(toolNames);
      const failures: string[] = [];
      setProgress(0);
      for (const tool of chosen) {
        const name = toolNameFor(tool.name, found!.serverName, taken);
        const { effect, approval } = picks[tool.name];
        try {
          await toolApi.createMcp({
            name,
            description: descriptionFor(tool),
            mcp_url: found!.url,
            mcp_tool_name: tool.name,
            mcp_bearer_token: found!.token,
            visibility,
            share_credentials: Boolean(shareCredentials),
            requires_approval: approval,
            effect,
          });
          taken.add(name);
        } catch (error) {
          failures.push(`${tool.name}：${(error as Error).message}`);
        }
        setProgress((n) => n + 1);
      }
      return failures;
    },
    onSettled: refresh,
    onSuccess: (failures) => {
      const done = chosen.length - failures.length;
      if (failures.length) {
        message.warning(
          `已添加 ${done} 个工具，${failures.length} 个失败：${failures.join('；')}`,
          8,
        );
      } else {
        message.success('连接器已添加');
      }
      if (done > 0) setOpen(false);
    },
  });

  // 以发现时的连接参数创建；可见范围与凭据共享授权取表单当前值（校验失败时错误已显示在字段下方）
  const submit = () => form.validateFields().then(create.mutate, () => undefined);

  const submitLabel = create.isPending
    ? `正在添加 ${progress}/${chosen.length}`
    : chosen.length
      ? `添加 ${chosen.length} 个工具`
      : '添加工具';

  return (
    <Drawer
      open={open}
      title="添加连接器"
      size={640}
      onClose={() => setOpen(false)}
      afterOpenChange={(visible) => !visible && onClosed()}
      footer={
        <div className={shared.drawerFooter}>
          <Button onClick={() => setOpen(false)}>取消</Button>
          <Button
            type="primary"
            disabled={!chosen.length}
            loading={create.isPending}
            onClick={submit}
          >
            {submitLabel}
          </Button>
        </div>
      }
    >
      <Form<ConnectionValues>
        form={form}
        layout="vertical"
        initialValues={{ auth: 'none', visibility: 'private' }}
        onFinish={discover.mutate}
      >
        <ConnectionFields />
        <Button htmlType="submit" loading={discover.isPending}>
          {found ? '重新发现工具' : '连接并发现工具'}
        </Button>
      </Form>

      {found && (
        <section className={styles.section}>
          <div className={styles.sectionHead}>
            <h3 className={styles.sectionTitle}>选择工具</h3>
            {tools.length > 0 && (
              <Checkbox
                checked={chosen.length === tools.length}
                indeterminate={chosen.length > 0 && chosen.length < tools.length}
                onChange={(e) => selectAll(e.target.checked)}
              >
                全选 · 已选择 {chosen.length} / {tools.length}
              </Checkbox>
            )}
          </div>
          {tools.length === 0 ? (
            <Empty image={Empty.PRESENTED_IMAGE_SIMPLE} description="该服务没有可用的工具" />
          ) : (
            <ul className={styles.toolList}>
              {pageItems.map((tool) => (
                <DiscoveredToolRow
                  key={tool.name}
                  tool={tool}
                  pick={picks[tool.name]}
                  canConfirmReadOnly={isAdmin}
                  onChange={(change) => updatePick(tool.name, change)}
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
  tool: DiscoveredTool;
  pick: ToolPick;
  /** 管理员可把未声明读写属性的工具确认为只读。 */
  canConfirmReadOnly: boolean;
  onChange: (change: Partial<ToolPick>) => void;
}

/** 发现到的一个远端工具：勾选、读写属性与审批设置。 */
function DiscoveredToolRow({ tool, pick, canConfirmReadOnly, onChange }: RowProps) {
  const undeclared = tool.read_only === null;
  const effect =
    canConfirmReadOnly && undeclared ? (
      <Select<ToolEffect>
        size="small"
        value={pick.effect}
        // 读写属性随之调整审批默认值
        onChange={(next) => onChange(pickFor(next, pick.selected))}
        options={[
          { value: 'write', label: '写操作 · 未声明' },
          { value: 'read', label: '只读（管理员确认）' },
        ]}
        popupMatchSelectWidth={false}
      />
    ) : (
      <EffectTag effect={pick.effect} undeclared={undeclared} />
    );

  return (
    <li className={styles.toolRow}>
      <Checkbox
        checked={pick.selected}
        onChange={(e) => onChange({ selected: e.target.checked })}
      />
      <div className={styles.toolInfo}>
        <div className={styles.toolName}>
          {tool.name}
          {effect}
          {pick.effect === 'write' && <UncallableTag />}
        </div>
        {tool.description && <p className={styles.toolDescription}>{tool.description}</p>}
      </div>
      <LabeledSwitch
        label="需审批"
        checked={pick.approval}
        onChange={(approval) => onChange({ approval })}
      />
    </li>
  );
}
