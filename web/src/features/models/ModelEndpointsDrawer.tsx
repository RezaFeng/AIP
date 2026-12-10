import { useCallback, useEffect, useState } from "react";
import { App as AntApp, Alert, Button, Divider, Drawer, Empty, Form, Input, InputNumber, Select, Skeleton, Space, Switch, Tag, Typography } from "antd";
import { Plus, Trash2 } from "lucide-react";
import {
  addModelEndpoint, deleteModelEndpoint, listModelEndpoints, updateModelEndpoint,
  type Model, type ModelEndpoint, type ModelEndpointDraft, type Provider,
} from "@/lib/api";

type EndpointFormValues = {
  provider_id: number;
  external_id: string;
  priority: number;
  weight: number;
  max_concurrency?: number | null;
  remark?: string | null;
};

function errorText(error: unknown): string {
  return error instanceof Error ? error.message : "操作失败";
}

export function ModelEndpointsDrawer({ model, providers, onChanged, onClose }: {
  model: Model | null;
  providers: Provider[];
  onChanged: () => Promise<void>;
  onClose: () => void;
}) {
  const { message, modal } = AntApp.useApp();
  const [form] = Form.useForm<EndpointFormValues>();
  const [endpoints, setEndpoints] = useState<ModelEndpoint[]>([]);
  const [loading, setLoading] = useState(false);
  const [submitting, setSubmitting] = useState(false);
  const [busyId, setBusyId] = useState<number | null>(null);
  const [error, setError] = useState("");
  const [draftEdits, setDraftEdits] = useState<Record<number, { priority: number; weight: number }>>({});

  const load = useCallback(async () => {
    if (!model) return;
    setLoading(true);
    setError("");
    try {
      const items = await listModelEndpoints(model.id);
      setEndpoints(items);
      const nextDrafts: Record<number, { priority: number; weight: number }> = {};
      for (const item of items) {
        nextDrafts[item.id] = { priority: item.priority, weight: item.weight };
      }
      setDraftEdits(nextDrafts);
    } catch (failure) {
      setError(errorText(failure));
    } finally {
      setLoading(false);
    }
  }, [model]);

  useEffect(() => {
    if (!model) return;
    form.resetFields();
    form.setFieldsValue({
      provider_id: model.provider_id,
      external_id: model.external_id,
      priority: 0,
      weight: 100,
    });
    void load();
  }, [form, load, model]);

  const providerName = (id: number) => providers.find((item) => item.id === id)?.name || `通道 #${id}`;

  async function handleAdd(values: EndpointFormValues) {
    if (!model) return;
    setSubmitting(true);
    setError("");
    try {
      const draft: ModelEndpointDraft = {
        provider_id: values.provider_id,
        external_id: values.external_id.trim(),
        priority: values.priority,
        weight: values.weight,
        max_concurrency: values.max_concurrency || null,
        enabled: true,
        remark: values.remark?.trim() || null,
      };
      await addModelEndpoint(model.id, draft);
      message.success("副本节点已添加");
      form.setFieldsValue({ priority: 0, weight: 100, max_concurrency: undefined, remark: undefined });
      await load();
      await onChanged();
    } catch (failure) {
      setError(errorText(failure));
    } finally {
      setSubmitting(false);
    }
  }

  async function handleToggle(endpoint: ModelEndpoint, enabled: boolean) {
    if (!model) return;
    setBusyId(endpoint.id);
    setError("");
    try {
      await updateModelEndpoint(model.id, endpoint.id, { enabled }, endpoint.version);
      message.success(enabled ? "节点已启用" : "节点已停用");
      await load();
      await onChanged();
    } catch (failure) {
      setError(errorText(failure));
    } finally {
      setBusyId(null);
    }
  }

  async function handleSaveRouting(endpoint: ModelEndpoint) {
    if (!model) return;
    const edited = draftEdits[endpoint.id];
    if (!edited) return;
    setBusyId(endpoint.id);
    setError("");
    try {
      await updateModelEndpoint(model.id, endpoint.id, {
        priority: edited.priority,
        weight: edited.weight,
      }, endpoint.version);
      message.success("节点权重与优先级已更新");
      await load();
    } catch (failure) {
      setError(errorText(failure));
    } finally {
      setBusyId(null);
    }
  }

  function handleDelete(endpoint: ModelEndpoint) {
    if (!model) return;
    modal.confirm({
      title: `删除副本节点 #${endpoint.id}？`,
      content: `${providerName(endpoint.provider_id)} · ${endpoint.external_id}`,
      okText: "删除",
      okButtonProps: { danger: true },
      cancelText: "取消",
      onOk: async () => {
        setBusyId(endpoint.id);
        setError("");
        try {
          await deleteModelEndpoint(model.id, endpoint.id, endpoint.version);
          message.success("副本节点已删除");
          await load();
          await onChanged();
        } catch (failure) {
          setError(errorText(failure));
        } finally {
          setBusyId(null);
        }
      },
    });
  }

  return (
    <Drawer
      title={model ? `物理副本节点 · ${model.display_name}` : "物理副本节点"}
      open={Boolean(model)}
      onClose={onClose}
      width="min(100vw, 560px)"
    >
      <Alert
        className="catalog-alert"
        type="info"
        showIcon
        message="多节点调度与容灾"
        description="优先级 0 为主层，大于 0 为备层；同优先级内按权重执行会话亲和一致性哈希，支持故障自动切换。"
      />
      {error && <Alert className="catalog-alert" type="error" showIcon message={error} />}

      <Typography.Title level={5} className="catalog-section-title">
        已绑定副本节点（{endpoints.length}）
      </Typography.Title>
      {loading ? (
        <Skeleton active paragraph={{ rows: 3 }} />
      ) : endpoints.length ? (
        <div className="catalog-endpoint-list">
          {endpoints.map((ep) => {
            const edited = draftEdits[ep.id] ?? { priority: ep.priority, weight: ep.weight };
            const dirty = edited.priority !== ep.priority || edited.weight !== ep.weight;
            return (
              <div className="catalog-endpoint-card" key={ep.id}>
                <div className="catalog-endpoint-head">
                  <strong>
                    #{ep.id} · {providerName(ep.provider_id)}
                  </strong>
                  <Space size="small">
                    <Tag color={ep.priority === 0 ? "blue" : "default"}>
                      {ep.priority === 0 ? "主层 P0" : `备层 P${ep.priority}`}
                    </Tag>
                    <Switch
                      size="small"
                      checked={ep.enabled}
                      loading={busyId === ep.id}
                      aria-label={`启停节点 ${ep.id}`}
                      onChange={(checked) => void handleToggle(ep, checked)}
                    />
                  </Space>
                </div>
                <div className="catalog-endpoint-meta">
                  <span>上游模型 ID：{ep.external_id}</span>
                  {ep.max_concurrency != null && <span>最大并发：{ep.max_concurrency}</span>}
                  {ep.remark && <span>备注：{ep.remark}</span>}
                </div>
                <div className="catalog-endpoint-controls">
                  <Space size="small">
                    <Typography.Text type="secondary">优先级</Typography.Text>
                    <InputNumber
                      size="small"
                      min={0}
                      max={100}
                      value={edited.priority}
                      onChange={(val) =>
                        setDraftEdits((curr) => ({
                          ...curr,
                          [ep.id]: { ...edited, priority: Number(val ?? 0) },
                        }))
                      }
                    />
                    <Typography.Text type="secondary">权重</Typography.Text>
                    <InputNumber
                      size="small"
                      min={1}
                      max={10000}
                      value={edited.weight}
                      onChange={(val) =>
                        setDraftEdits((curr) => ({
                          ...curr,
                          [ep.id]: { ...edited, weight: Number(val ?? 100) },
                        }))
                      }
                    />
                    {dirty && (
                      <Button
                        size="small"
                        type="primary"
                        loading={busyId === ep.id}
                        onClick={() => void handleSaveRouting(ep)}
                      >
                        保存
                      </Button>
                    )}
                    <Button
                      size="small"
                      danger
                      icon={<Trash2 size={14} />}
                      aria-label={`删除节点 ${ep.id}`}
                      disabled={endpoints.length <= 1 || busyId === ep.id}
                      onClick={() => handleDelete(ep)}
                    />
                  </Space>
                </div>
              </div>
            );
          })}
        </div>
      ) : (
        <Empty description="暂无副本节点" />
      )}

      <Divider />
      <Typography.Title level={5} className="catalog-section-title">
        新增物理副本节点
      </Typography.Title>
      <Form form={form} layout="vertical" requiredMark={false} onFinish={(values) => void handleAdd(values)}>
        <Form.Item name="provider_id" label="所属推理通道" rules={[{ required: true, message: "请选择推理通道" }]}>
          <Select
            placeholder="选择推理通道"
            options={providers.map((item) => ({
              value: item.id,
              label: `${item.name} (${item.kind})`,
              disabled: item.status !== 1,
            }))}
          />
        </Form.Item>
        <Form.Item name="external_id" label="上游模型 ID" rules={[{ required: true, whitespace: true, message: "请输入上游模型 ID" }]}>
          <Input maxLength={255} placeholder="例如：Qwen3-235B-A22B" />
        </Form.Item>
        <div className="catalog-form-row-3">
          <Form.Item name="priority" label="优先级（0 为主层）" rules={[{ required: true }]}>
            <InputNumber min={0} max={100} precision={0} className="catalog-full-input" />
          </Form.Item>
          <Form.Item name="weight" label="哈希权重" rules={[{ required: true }]}>
            <InputNumber min={1} max={10000} precision={0} className="catalog-full-input" />
          </Form.Item>
          <Form.Item name="max_concurrency" label="最大并发">
            <InputNumber min={1} max={4096} precision={0} placeholder="不限" className="catalog-full-input" />
          </Form.Item>
        </div>
        <Form.Item name="remark" label="节点备注">
          <Input maxLength={255} placeholder="例如：昇腾 910B 机架 02" />
        </Form.Item>
        <Button type="primary" htmlType="submit" icon={<Plus size={16} />} loading={submitting}>
          添加副本节点
        </Button>
      </Form>
    </Drawer>
  );
}
