import { modelAccessFailures } from "@/lib/model-failures";
import { useCallback, useEffect, useMemo, useRef, useState } from "react";
import {
  App as AntApp, Alert, AutoComplete, Button, Checkbox, Collapse, Drawer, Dropdown, Empty, Form,
  Input, InputNumber, Modal, Select, Skeleton, Space, Switch, Table, Tabs, Tag, Tooltip, Typography,
} from "antd";
import { useSearchParams } from "react-router-dom";
import type { ColumnsType } from "antd/es/table";
import { Activity, Check, CheckCircle2, MoreHorizontal, Pencil, Plus, RefreshCw, Search, Star, Trash2, Unplug } from "lucide-react";
import {
  createModel, createProvider, deleteModel, deleteProvider, discoverModels, importModels, listModels, listProviderKinds,
  listProviders, setDefaultModel, testModel, testModelCapability, testProvider, updateModel, updateProvider,
  type DiscoveryResult, type Model, type ModelDefaultSlot, type ModelDraft, type ModelKind,
  type Provider, type ProviderAuthType, type ProviderDraft, type ProviderKind,
} from "@/lib/api";
import { PageHeader } from "@/components/ResourcePage";
import { ModelCapabilityVerification } from "./ModelCapabilityVerification";
import { ModelCallsDrawer } from "./ModelCallsDrawer";
import "@/styles/model-catalog.css";

const allCapabilities = [
  { value: "text", label: "文本" },
  { value: "streaming", label: "流式" },
  { value: "tools", label: "工具" },
  { value: "structured_output", label: "结构化输出" },
  { value: "vision", label: "视觉" },
  { value: "reasoning", label: "深度思考" },
  { value: "embedding", label: "向量化" },
  { value: "rerank", label: "重排" },
];

const capabilitiesByKind: Record<ModelKind, string[]> = {
  chat: ["text", "streaming", "tools", "structured_output", "vision", "reasoning"],
  embedding: ["embedding"],
  rerank: ["rerank"],
};

function capabilityOptionsForKind(kind: ModelKind) {
  const allowed = new Set(capabilitiesByKind[kind] || capabilitiesByKind.chat);
  return allCapabilities.filter((item) => allowed.has(item.value));
}

const modelKindOptions: { value: ModelKind; label: string }[] = [
  { value: "chat", label: "对话 / 推理 (Chat)" },
  { value: "embedding", label: "向量化 (Embedding)" },
  { value: "rerank", label: "重排 (Rerank)" },
];

const modelKindLabels: Record<ModelKind, string> = {
  chat: "Chat",
  embedding: "Embedding",
  rerank: "Rerank",
};

const defaultSlotLabels: Record<ModelDefaultSlot, string> = {
  chat_default: "默认对话",
  summary_default: "默认摘要压缩",
  embedding_default: "默认 Embedding",
  rerank_default: "默认 Rerank",
};

const slotsByKind: Record<ModelKind, ModelDefaultSlot[]> = {
  chat: ["chat_default", "summary_default"],
  embedding: ["embedding_default"],
  rerank: ["rerank_default"],
};

const authTypeOptions: { value: ProviderAuthType; label: string; description: string }[] = [
  { value: "none", label: "无认证 (None)", description: "免鉴权推理服务，不附带额外认证头。" },
  { value: "bearer", label: "Bearer Token", description: "通过 Authorization: Bearer <token> 传递密钥。" },
  { value: "api_key_header", label: "自定义 API Key 请求头", description: "将密钥写入自定义请求头（如 X-Api-Key），支持可选值前缀。" },
  { value: "static_headers", label: "静态自定义请求头", description: "以加密 JSON 对象配置一个或多个固定敏感请求头。" },
  { value: "oauth2_client_credentials", label: "OAuth2 Client Credentials", description: "使用客户端 ID 与密钥向认证中心换取并缓存访问令牌。" },
  { value: "hmac_ak_sk", label: "HMAC / AK-SK 签名", description: "按时间戳与随机串对请求执行 HMAC-SHA256 签名。" },
];

const authTypeLabels: Record<ProviderAuthType, string> = {
  none: "无认证",
  bearer: "Bearer",
  api_key_header: "API Key 头",
  static_headers: "静态请求头",
  oauth2_client_credentials: "OAuth2",
  hmac_ak_sk: "HMAC AK/SK",
};

const failureLabels: Record<string, string> = {
  authentication: "凭据无效",
  rate_limit: "上游限流",
  model_list_unavailable: "模型列表不可用",
  ...modelAccessFailures,
  model_not_found: modelAccessFailures.model_not_found,
  invalid_request: "请求无效",
  timeout: "连接超时",
  network: "网络故障",
  output_limit: "输出预算耗尽，暂无法判定能力；可检查模型推理设置后重试",
  upstream: "上游故障",
  invalid_response: "响应无效",
  unsupported_capability: "能力不受支持",
};

function primaryCapabilityForKind(kind: ModelKind): string {
  return kind === "chat" ? "text" : kind;
}

function modelStatusView(row: Model, isProviderActive: boolean): { text: string; color: string; tooltip?: string } {
  if (row.status !== 1 || !isProviderActive) {
    return { text: "停用", color: "default" };
  }
  if (row.availability_failure) {
    return {
      text: "暂不可用",
      color: "error",
      tooltip: modelAccessFailures[row.availability_failure] || row.availability_failure,
    };
  }
  if (row.probe_status === "queued") {
    return { text: "排队探测中", color: "processing" };
  }
  if (row.probe_status === "probing") {
    return { text: "探测中", color: "processing" };
  }
  if (row.probe_status === "failed") {
    return { text: "探测失败", color: "error" };
  }
  const effective = row.effective_capabilities?.length ? row.effective_capabilities : row.verified_capabilities;
  const primary = primaryCapabilityForKind(row.model_kind);
  if (effective.includes(primary)) {
    return { text: row.model_kind === "chat" ? "可用于 Agent" : "可用", color: "success" };
  }
  return { text: "待验证", color: "warning" };
}

function CapabilityTags({ model }: { model: Model }) {
  const effective = model.effective_capabilities?.length ? model.effective_capabilities : model.verified_capabilities;
  if (!effective.length) {
    const emptyText = model.probe_status === "queued" || model.probe_status === "probing" ? "自动探测中…" : "待探测";
    return <Typography.Text type="secondary">{emptyText}</Typography.Text>;
  }
  return (
    <div className="catalog-capabilities">
      {effective.map((capability) => {
        const verified = model.verified_capabilities.includes(capability);
        const forced = model.capability_overrides?.[capability] === true;
        const label = allCapabilities.find((item) => item.value === capability)?.label || capability;
        const tip = forced && !verified ? `${label}：人工强制启用` : `${label}：${verified ? "探测通过" : "人工覆写"}`;
        return (
          <Tooltip key={capability} title={tip}>
            <Tag className={`capability-tag capability-${capability}`} data-verified={verified}>
              {verified && <Check size={12} aria-hidden="true" />}
              {label}
            </Tag>
          </Tooltip>
        );
      })}
    </div>
  );
}

function errorText(error: unknown): string {
  return error instanceof Error ? error.message : "操作失败";
}

type ProviderFormValues = {
  name: string;
  kind: string;
  base_url: string;
  auth_type: ProviderAuthType;
  api_key?: string;
  custom_headers_text?: string;
  access_key?: string;
  secret_key?: string;
  client_id?: string;
  client_secret?: string;
  auth_header_name?: string;
  auth_value_prefix?: string;
  oauth_token_url?: string;
  oauth_scope?: string;
  hmac_ak_header?: string;
  hmac_timestamp_header?: string;
  hmac_nonce_header?: string;
  hmac_signature_header?: string;
  connect_timeout_seconds: number;
  first_token_timeout_seconds: number;
  stream_idle_timeout_seconds: number;
  verify_ssl: boolean;
  max_concurrency?: number | null;
  remark?: string | null;
  enabled: boolean;
};

function readConfigStr(config: Record<string, unknown> | undefined, key: string): string | undefined {
  const val = config?.[key];
  return typeof val === "string" ? val : undefined;
}

function buildAuthConfig(values: ProviderFormValues, existing?: Record<string, unknown>): Record<string, unknown> {
  const next: Record<string, unknown> = {};
  if (existing?.passthrough_headers) next.passthrough_headers = existing.passthrough_headers;
  if (existing?.static_headers) next.static_headers = existing.static_headers;

  if (values.auth_type === "api_key_header") {
    if (values.auth_header_name?.trim()) next.header_name = values.auth_header_name.trim();
    if (values.auth_value_prefix?.trim()) next.value_prefix = values.auth_value_prefix.trim();
  } else if (values.auth_type === "oauth2_client_credentials") {
    if (values.oauth_token_url?.trim()) next.token_url = values.oauth_token_url.trim();
    if (values.oauth_scope?.trim()) next.scope = values.oauth_scope.trim();
  } else if (values.auth_type === "hmac_ak_sk") {
    if (values.hmac_ak_header?.trim()) next.ak_header = values.hmac_ak_header.trim();
    if (values.hmac_timestamp_header?.trim()) next.timestamp_header = values.hmac_timestamp_header.trim();
    if (values.hmac_nonce_header?.trim()) next.nonce_header = values.hmac_nonce_header.trim();
    if (values.hmac_signature_header?.trim()) next.signature_header = values.hmac_signature_header.trim();
  }
  return next;
}

function ProviderEditor({ open, provider, kinds, onClose, onSaved }: {
  open: boolean;
  provider: Provider | null;
  kinds: ProviderKind[];
  onClose: () => void;
  onSaved: () => void;
}) {
  const { message } = AntApp.useApp();
  const [form] = Form.useForm<ProviderFormValues>();
  const [saving, setSaving] = useState(false);
  const [error, setError] = useState("");
  const kind = Form.useWatch("kind", form);
  const authType = Form.useWatch("auth_type", form) || "none";
  const spec = kinds.find((item) => item.kind === kind);
  const authSpec = authTypeOptions.find((item) => item.value === authType);

  useEffect(() => {
    if (!open) return;
    setError("");
    form.resetFields();
    if (provider) {
      const cfg = provider.auth_config || {};
      form.setFieldsValue({
        name: provider.name,
        kind: provider.kind,
        base_url: provider.base_url,
        auth_type: provider.auth_type || "none",
        auth_header_name: readConfigStr(cfg, "header_name"),
        auth_value_prefix: readConfigStr(cfg, "value_prefix"),
        oauth_token_url: readConfigStr(cfg, "token_url"),
        oauth_scope: readConfigStr(cfg, "scope"),
        hmac_ak_header: readConfigStr(cfg, "ak_header"),
        hmac_timestamp_header: readConfigStr(cfg, "timestamp_header"),
        hmac_nonce_header: readConfigStr(cfg, "nonce_header"),
        hmac_signature_header: readConfigStr(cfg, "signature_header"),
        connect_timeout_seconds: provider.connect_timeout_seconds ?? 5,
        first_token_timeout_seconds: provider.first_token_timeout_seconds ?? 120,
        stream_idle_timeout_seconds: provider.stream_idle_timeout_seconds ?? 30,
        verify_ssl: provider.verify_ssl ?? true,
        max_concurrency: provider.max_concurrency,
        remark: provider.remark,
        enabled: provider.status === 1,
      });
    } else {
      const firstKind = kinds[0];
      form.setFieldsValue({
        kind: firstKind?.kind || "openai_chat",
        auth_type: "none",
        connect_timeout_seconds: 5,
        first_token_timeout_seconds: 120,
        stream_idle_timeout_seconds: 30,
        verify_ssl: true,
        enabled: true,
      });
    }
  }, [form, kinds, open, provider]);

  async function save(values: ProviderFormValues) {
    setSaving(true);
    setError("");
    try {
      let headers: Record<string, string> | undefined;
      if (values.custom_headers_text?.trim()) {
        const parsed: unknown = JSON.parse(values.custom_headers_text);
        if (!parsed || Array.isArray(parsed) || typeof parsed !== "object" || Object.values(parsed).some((item) => typeof item !== "string")) {
          throw new Error("自定义请求头须为 JSON 对象，值须为字符串");
        }
        headers = parsed as Record<string, string>;
      }

      const authConfig = buildAuthConfig(values, provider?.auth_config);
      const draft: ProviderDraft = {
        name: values.name.trim(),
        base_url: values.base_url.trim(),
        auth_type: values.auth_type,
        auth_config: authConfig,
        connect_timeout_seconds: values.connect_timeout_seconds,
        first_token_timeout_seconds: values.first_token_timeout_seconds,
        stream_idle_timeout_seconds: values.stream_idle_timeout_seconds,
        verify_ssl: values.verify_ssl,
        max_concurrency: values.max_concurrency ?? null,
        remark: values.remark?.trim() || null,
        status: values.enabled ? 1 : 0,
        ...(values.api_key?.trim() ? { api_key: values.api_key.trim() } : {}),
        ...(headers ? { custom_headers: headers } : {}),
        ...(values.access_key?.trim() ? { access_key: values.access_key.trim() } : {}),
        ...(values.secret_key?.trim() ? { secret_key: values.secret_key.trim() } : {}),
        ...(values.client_id?.trim() ? { client_id: values.client_id.trim() } : {}),
        ...(values.client_secret?.trim() ? { client_secret: values.client_secret.trim() } : {}),
      };

      if (provider) {
        const changes: Partial<ProviderDraft> = {};
        if (draft.name !== provider.name) changes.name = draft.name;
        if (values.kind && values.kind !== provider.kind) changes.kind = values.kind;
        if (draft.base_url !== provider.base_url) changes.base_url = draft.base_url;
        if (draft.auth_type !== provider.auth_type) changes.auth_type = draft.auth_type;
        if (JSON.stringify(draft.auth_config) !== JSON.stringify(provider.auth_config || {})) changes.auth_config = draft.auth_config;
        if (draft.connect_timeout_seconds !== provider.connect_timeout_seconds) changes.connect_timeout_seconds = draft.connect_timeout_seconds;
        if (draft.first_token_timeout_seconds !== provider.first_token_timeout_seconds) changes.first_token_timeout_seconds = draft.first_token_timeout_seconds;
        if (draft.stream_idle_timeout_seconds !== provider.stream_idle_timeout_seconds) changes.stream_idle_timeout_seconds = draft.stream_idle_timeout_seconds;
        if (draft.verify_ssl !== provider.verify_ssl) changes.verify_ssl = draft.verify_ssl;
        if ((draft.max_concurrency ?? null) !== (provider.max_concurrency ?? null)) changes.max_concurrency = draft.max_concurrency;
        if ((draft.remark ?? null) !== (provider.remark ?? null)) changes.remark = draft.remark;
        if (draft.status !== provider.status) changes.status = draft.status;
        if (draft.api_key) changes.api_key = draft.api_key;
        if (draft.custom_headers) changes.custom_headers = draft.custom_headers;
        if (draft.access_key) changes.access_key = draft.access_key;
        if (draft.secret_key) changes.secret_key = draft.secret_key;
        if (draft.client_id) changes.client_id = draft.client_id;
        if (draft.client_secret) changes.client_secret = draft.client_secret;
        if (Object.keys(changes).length === 0) {
          onSaved();
          return;
        }
        await updateProvider(provider.id, changes, provider.version);
      } else {
        await createProvider({ ...draft, kind: values.kind });
      }
      message.success(provider ? "协议通道已更新" : "协议通道已创建");
      onSaved();
    } catch (failure) {
      setError(errorText(failure));
    } finally {
      setSaving(false);
    }
  }

  return (
    <Drawer
      title={provider ? "编辑协议通道" : "新建协议通道"}
      open={open}
      onClose={onClose}
      width="min(100vw, 560px)"
      extra={<Button type="primary" loading={saving} onClick={() => form.submit()}>保存</Button>}
    >
      {provider && (
        <Alert
          className="catalog-alert"
          type="info"
          showIcon
          message="凭据、超时与并发上限支持在线热更新，无需停用 Agent"
        />
      )}
      {error && <Alert className="catalog-alert" type="error" showIcon message={error} />}
      <Form form={form} layout="vertical" requiredMark={false} onFinish={(values) => void save(values)}>
        <Form.Item
          name="kind"
          label="上游协议类型"
          rules={[{ required: true, message: "请选择协议类型" }]}
          extra={spec ? `${spec.description}（支持模态：${spec.supported_model_kinds.map((k) => modelKindLabels[k] || k).join(" / ")}）` : undefined}
        >
          <Select
            placeholder="请选择协议类型"
            options={kinds.map((item) => ({ value: item.kind, label: item.display_name }))}
          />
        </Form.Item>

        <Form.Item name="name" label="通道名称" rules={[{ required: true, whitespace: true, message: "请输入通道名称" }]}>
          <Input maxLength={128} placeholder="例如：vLLM 集群 A" />
        </Form.Item>

        <Form.Item name="base_url" label="服务根地址" rules={[{ required: true, whitespace: true, message: "请输入服务根地址" }]}>
          <Input maxLength={512} placeholder={spec?.suggested_base_url || "例如：http://127.0.0.1:8000/v1"} />
        </Form.Item>

        <Form.Item name="auth_type" label="认证策略" extra={authSpec?.description} rules={[{ required: true }]}>
          <Select options={authTypeOptions.map(({ value, label }) => ({ value, label }))} />
        </Form.Item>

        {authType === "bearer" && (
          <Form.Item
            name="api_key"
            label="Bearer Token"
            extra={provider?.has_api_key ? "已配置凭据；留空保留原值" : "填写推理网关或云服务的访问令牌"}
            rules={provider?.has_api_key ? undefined : [{ required: true, whitespace: true, message: "请输入 Bearer Token" }]}
          >
            <Input.Password autoComplete="new-password" placeholder="sk-..." />
          </Form.Item>
        )}

        {authType === "api_key_header" && (
          <>
            <div className="catalog-form-row">
              <Form.Item name="auth_header_name" label="请求头名称" extra="默认 X-Api-Key">
                <Input maxLength={128} placeholder="X-Api-Key" />
              </Form.Item>
              <Form.Item name="auth_value_prefix" label="值前缀（可选）" extra="例如：ApiKey ">
                <Input maxLength={64} placeholder="留空表示无前缀" />
              </Form.Item>
            </div>
            <Form.Item
              name="api_key"
              label="API Key 密钥"
              extra={provider?.has_api_key ? "已配置凭据；留空保留原值" : undefined}
              rules={provider?.has_api_key ? undefined : [{ required: true, whitespace: true, message: "请输入 API Key" }]}
            >
              <Input.Password autoComplete="new-password" placeholder="填写 API Key" />
            </Form.Item>
          </>
        )}

        {authType === "static_headers" && (
          <Form.Item
            name="custom_headers_text"
            label="加密自定义请求头（JSON 对象）"
            extra={provider?.has_custom_headers ? "已配置敏感请求头；留空保留原值" : 'JSON 对象，值须为字符串，例如 {"X-Auth-Token": "secret"}'}
            rules={provider?.has_custom_headers ? undefined : [{ required: true, whitespace: true, message: "请输入自定义请求头 JSON" }]}
          >
            <Input.TextArea rows={3} placeholder={'{"X-Auth-Token": "your-secret"}'} />
          </Form.Item>
        )}

        {authType === "oauth2_client_credentials" && (
          <>
            <div className="catalog-form-row">
              <Form.Item name="oauth_token_url" label="Token 换取地址" rules={[{ required: true, whitespace: true, message: "请输入 OAuth2 Token URL" }]}>
                <Input maxLength={512} placeholder="https://auth.intranet/oauth2/token" />
              </Form.Item>
              <Form.Item name="oauth_scope" label="Scope（可选）">
                <Input maxLength={256} placeholder="model:invoke" />
              </Form.Item>
            </div>
            <div className="catalog-form-row">
              <Form.Item
                name="client_id"
                label="Client ID"
                extra={provider?.has_api_key ? "留空保留原值" : undefined}
                rules={provider?.has_api_key ? undefined : [{ required: true, whitespace: true, message: "请输入 Client ID" }]}
              >
                <Input autoComplete="off" placeholder="client-id" />
              </Form.Item>
              <Form.Item
                name="client_secret"
                label="Client Secret"
                extra={provider?.has_api_key ? "留空保留原值" : undefined}
                rules={provider?.has_api_key ? undefined : [{ required: true, whitespace: true, message: "请输入 Client Secret" }]}
              >
                <Input.Password autoComplete="new-password" placeholder="client-secret" />
              </Form.Item>
            </div>
          </>
        )}

        {authType === "hmac_ak_sk" && (
          <>
            <div className="catalog-form-row">
              <Form.Item
                name="access_key"
                label="Access Key (AK)"
                extra={provider?.has_api_key ? "留空保留原值" : undefined}
                rules={provider?.has_api_key ? undefined : [{ required: true, whitespace: true, message: "请输入 Access Key" }]}
              >
                <Input autoComplete="off" placeholder="ak-intranet" />
              </Form.Item>
              <Form.Item
                name="secret_key"
                label="Secret Key (SK)"
                extra={provider?.has_api_key ? "留空保留原值" : undefined}
                rules={provider?.has_api_key ? undefined : [{ required: true, whitespace: true, message: "请输入 Secret Key" }]}
              >
                <Input.Password autoComplete="new-password" placeholder="sk-intranet" />
              </Form.Item>
            </div>
            <div className="catalog-form-row">
              <Form.Item name="hmac_ak_header" label="AK 请求头名（可选）">
                <Input maxLength={128} placeholder="X-Access-Key" />
              </Form.Item>
              <Form.Item name="hmac_signature_header" label="签名请求头名（可选）">
                <Input maxLength={128} placeholder="X-Signature" />
              </Form.Item>
            </div>
            <div className="catalog-form-row">
              <Form.Item name="hmac_timestamp_header" label="时间戳请求头名（可选）">
                <Input maxLength={128} placeholder="X-Timestamp" />
              </Form.Item>
              <Form.Item name="hmac_nonce_header" label="随机串请求头名（可选）">
                <Input maxLength={128} placeholder="X-Nonce" />
              </Form.Item>
            </div>
          </>
        )}

        <div className="catalog-section-title">三段超时控制（秒）</div>
        <div className="catalog-form-row-3">
          <Form.Item name="connect_timeout_seconds" label="建连超时" rules={[{ required: true }]} extra="1–120 秒">
            <InputNumber min={1} max={120} precision={0} className="catalog-full-input" />
          </Form.Item>
          <Form.Item name="first_token_timeout_seconds" label="首字节 / Prefill" rules={[{ required: true }]} extra="5–3600 秒">
            <InputNumber min={5} max={3600} precision={0} className="catalog-full-input" />
          </Form.Item>
          <Form.Item name="stream_idle_timeout_seconds" label="流式空闲" rules={[{ required: true }]} extra="5–600 秒">
            <InputNumber min={5} max={600} precision={0} className="catalog-full-input" />
          </Form.Item>
        </div>

        <div className="catalog-section-title">TLS 与并发限流</div>
        <div className="catalog-form-row">
          <Form.Item name="verify_ssl" label="校验 TLS 证书链" valuePropName="checked" extra="内网自签名 HTTPS 可关闭校验证书">
            <Switch />
          </Form.Item>
          <Form.Item name="max_concurrency" label="单通道最大并发" extra="超出后排队等候槽位；留空表示不限">
            <InputNumber min={1} max={4096} precision={0} placeholder="例如：32" className="catalog-full-input" />
          </Form.Item>
        </div>

        <Form.Item name="remark" label="备注">
          <Input.TextArea rows={2} maxLength={512} placeholder="例如：推理集群或云端网关备注" />
        </Form.Item>

        <Form.Item name="enabled" label="启用" valuePropName="checked">
          <Switch />
        </Form.Item>
      </Form>
    </Drawer>
  );
}

type OverrideMode = "auto" | "enable" | "disable";
type ModelValues = {
  provider_id: number;
  external_id: string;
  display_name: string;
  model_kind: ModelKind;
  context_window?: number | null;
  max_output_tokens?: number | null;
  embedding_dimensions?: number | null;
  override_modes?: Record<string, OverrideMode>;
  auto_probe?: boolean;
  enabled: boolean;
};

function overridesToModes(overrides: Record<string, boolean> | undefined): Record<string, OverrideMode> {
  const result: Record<string, OverrideMode> = {};
  if (!overrides) return result;
  for (const [cap, enabled] of Object.entries(overrides)) {
    result[cap] = enabled ? "enable" : "disable";
  }
  return result;
}

function modesToOverrides(modes: Record<string, OverrideMode> | undefined, allowedCaps: string[]): Record<string, boolean> {
  const allowed = new Set(allowedCaps);
  const result: Record<string, boolean> = {};
  if (!modes) return result;
  for (const [cap, mode] of Object.entries(modes)) {
    if (!allowed.has(cap)) continue;
    if (mode === "enable") result[cap] = true;
    else if (mode === "disable") result[cap] = false;
  }
  return result;
}

function ModelEditor({ open, model, providers, initialProvider, onClose, onSaved }: {
  open: boolean;
  model: Model | null;
  providers: Provider[];
  initialProvider: number | undefined;
  onClose: () => void;
  onSaved: () => void;
}) {
  const { message } = AntApp.useApp();
  const [form] = Form.useForm<ModelValues>();
  const [saving, setSaving] = useState(false);
  const [error, setError] = useState("");
  const providerId = Form.useWatch("provider_id", form);
  const modelKind: ModelKind = Form.useWatch("model_kind", form) || "chat";
  const [discovered, setDiscovered] = useState<DiscoveryResult["models"]>([]);
  const [discovering, setDiscovering] = useState(false);
  const [discoveryError, setDiscoveryError] = useState("");
  const [discoveryRevision, setDiscoveryRevision] = useState(0);
  const automaticName = useRef<string | null>(null);

  useEffect(() => {
    if (!open) return;
    setError("");
    automaticName.current = null;
    form.resetFields();
    if (model) {
      form.setFieldsValue({
        provider_id: model.provider_id,
        external_id: model.external_id,
        display_name: model.display_name,
        model_kind: model.model_kind || "chat",
        context_window: model.context_window,
        max_output_tokens: model.max_output_tokens,
        embedding_dimensions: model.embedding_dimensions,
        override_modes: overridesToModes(model.capability_overrides),
        enabled: model.status === 1,
      });
    } else {
      form.setFieldsValue({
        provider_id: initialProvider,
        model_kind: "chat",
        override_modes: {},
        auto_probe: true,
        enabled: true,
      });
    }
  }, [form, initialProvider, model, open]);

  useEffect(() => {
    setDiscovered([]);
    setDiscoveryError("");
    setDiscovering(false);
    if (!open || model || !providerId) return;
    const controller = new AbortController();
    let active = true;
    setDiscovering(true);
    void discoverModels(providerId, controller.signal)
      .then((result) => {
        if (!active) return;
        if (!result.available) {
          setDiscoveryError(`模型发现暂不可用：${failureLabels[result.failure || ""] || "通道未提供可用列表"}。可重试，或手动填写模型标识。`);
          return;
        }
        setDiscovered(result.models);
      })
      .catch((failure) => {
        if (active) setDiscoveryError(`发现模型失败：${errorText(failure)}。可重试，或手动填写模型标识。`);
      })
      .finally(() => {
        if (active) setDiscovering(false);
      });
    return () => {
      active = false;
      controller.abort();
    };
  }, [open, model, providerId, discoveryRevision]);

  function changeProvider() {
    form.setFieldValue("external_id", undefined);
    if (form.getFieldValue("display_name") === automaticName.current) form.setFieldValue("display_name", undefined);
    automaticName.current = null;
    setDiscovered([]);
    setDiscoveryError("");
  }

  function chooseModel(externalId: string) {
    const selected = discovered.find((item) => item.external_id === externalId);
    if (!selected) return;
    const name = form.getFieldValue("display_name");
    if (!name || name === automaticName.current) form.setFieldValue("display_name", selected.display_name);
    automaticName.current = selected.display_name;
    if (selected.inferred_kind) {
      form.setFieldValue("model_kind", selected.inferred_kind);
    }
  }

  async function save(values: ModelValues) {
    setSaving(true);
    setError("");
    try {
      const kind: ModelKind = values.model_kind || "chat";
      const overrides = modesToOverrides(values.override_modes, capabilitiesByKind[kind] || []);
      const draft: ModelDraft = {
        provider_id: values.provider_id,
        external_id: values.external_id.trim(),
        display_name: values.display_name.trim(),
        model_kind: kind,
        capability_overrides: overrides,
        context_window: values.context_window || null,
        max_output_tokens: kind === "chat" ? values.max_output_tokens || null : null,
        embedding_dimensions: kind === "embedding" ? values.embedding_dimensions || null : null,
        auto_probe: values.auto_probe ?? true,
        status: values.enabled ? 1 : 0,
      };
      if (model) {
        const changes: Partial<ModelDraft> = {};
        if (draft.external_id !== model.external_id) changes.external_id = draft.external_id;
        if (draft.display_name !== model.display_name) changes.display_name = draft.display_name;
        if (draft.model_kind !== model.model_kind) changes.model_kind = draft.model_kind;
        if (JSON.stringify(overrides) !== JSON.stringify(model.capability_overrides || {})) changes.capability_overrides = overrides;
        if ((draft.context_window ?? null) !== (model.context_window ?? null)) changes.context_window = draft.context_window;
        if ((draft.max_output_tokens ?? null) !== (model.max_output_tokens ?? null)) changes.max_output_tokens = draft.max_output_tokens;
        if ((draft.embedding_dimensions ?? null) !== (model.embedding_dimensions ?? null)) changes.embedding_dimensions = draft.embedding_dimensions;
        if (draft.status !== model.status) changes.status = draft.status;
        if (Object.keys(changes).length === 0) {
          onSaved();
          return;
        }
        await updateModel(model.id, changes, model.version);
      } else {
        await createModel(draft);
      }
      message.success(model ? "模型已更新" : draft.auto_probe ? "模型已录入，后台串行能力探测已入队" : "模型已录入");
      onSaved();
    } catch (failure) {
      setError(errorText(failure));
    } finally {
      setSaving(false);
    }
  }

  const overrideOptions = capabilityOptionsForKind(modelKind);

  return (
    <Drawer
      title={model ? "编辑模型" : "录入模型"}
      open={open}
      onClose={onClose}
      width="min(100vw, var(--yp-detail-width))"
      extra={<Button type="primary" disabled={discovering} loading={saving} onClick={() => form.submit()}>保存</Button>}
    >
      {error && <Alert className="catalog-alert" type="error" showIcon message={error} />}
      <Form form={form} layout="vertical" requiredMark={false} onFinish={(values) => void save(values)}>
        <Form.Item name="provider_id" label="所属协议通道" rules={[{ required: true, message: "请选择协议通道" }]}>
          <Select
            placeholder="选择通道后自动发现模型"
            disabled={Boolean(model)}
            onChange={changeProvider}
            options={providers.map((item) => ({ value: item.id, label: item.name, disabled: item.status !== 1 }))}
          />
        </Form.Item>

        <Form.Item
          name="external_id"
          label="上游模型 ID"
          extra={
            model ? (
              "上游接口实际暴露的模型标识；显示名称可自行命名。"
            ) : (
              <>
                <span role="status">
                  {!providerId
                    ? "先选择协议通道，随后可搜索并选择模型，自动推断模态。"
                    : discovering
                      ? "正在从该通道发现模型…"
                      : discoveryError ||
                        (discovered.length
                          ? `已发现 ${discovered.length} 个模型，选择后自动带入 ID 与模态；已录入的模型不可重复选择。`
                          : "未发现可用模型，可重试或手动填写模型标识。")}
                </span>
                {providerId && !discovering && (
                  <Button type="link" size="small" onClick={() => setDiscoveryRevision((value) => value + 1)}>
                    重新发现
                  </Button>
                )}
              </>
            )
          }
          rules={[{ required: true, whitespace: true, message: "请选择或填写上游模型 ID" }]}
        >
          {model ? (
            <Input maxLength={255} />
          ) : (
            <AutoComplete
              disabled={!providerId || discovering}
              status={discoveryError ? "warning" : undefined}
              options={discovered.map((item) => ({
                value: item.external_id,
                label: `${item.display_name} · ${item.external_id} [${modelKindLabels[item.inferred_kind] || item.inferred_kind}]${item.already_added ? "（已录入）" : ""}`,
                disabled: item.already_added,
              }))}
              filterOption={(input, option) => String(option?.label || "").toLocaleLowerCase().includes(input.toLocaleLowerCase())}
              onSelect={chooseModel}
              placeholder={!providerId ? "请先选择协议通道" : discovering ? "正在发现模型…" : "搜索并选择模型，或填写模型 ID"}
            >
              <Input maxLength={255} aria-label="上游模型 ID" />
            </AutoComplete>
          )}
        </Form.Item>

        <Form.Item name="display_name" label="显示名称" rules={[{ required: true, whitespace: true, message: "请输入显示名称" }]}>
          <Input maxLength={128} />
        </Form.Item>

        <Form.Item name="model_kind" label="模型模态" rules={[{ required: true }]}>
          <Select options={modelKindOptions} />
        </Form.Item>

        <div className="catalog-form-row">
          <Form.Item name="context_window" label="上下文窗口（Token）" extra="包含输入与输出；留空表示未知。">
            <InputNumber min={1} precision={0} className="catalog-full-input" placeholder="例如：131072" />
          </Form.Item>
          {modelKind === "chat" && (
            <Form.Item name="max_output_tokens" label="物理最大输出（Token）" extra="单次生成硬上限，留空由引擎决定。">
              <InputNumber min={1} precision={0} className="catalog-full-input" placeholder="例如：16384" />
            </Form.Item>
          )}
          {modelKind === "embedding" && (
            <Form.Item name="embedding_dimensions" label="向量维度" extra="例如 1024 / 1536，留空将在探测时自动识别。">
              <InputNumber min={1} precision={0} className="catalog-full-input" placeholder="例如：1024" />
            </Form.Item>
          )}
        </div>

        <Collapse
          ghost
          items={[
            {
              key: "overrides",
              label: "高级能力覆写（默认跟随自动探测结果）",
              children: (
                <div className="catalog-form-row">
                  {overrideOptions.map((cap) => (
                    <Form.Item key={cap.value} name={["override_modes", cap.value]} label={cap.label} initialValue="auto">
                      <Select
                        options={[
                          { value: "auto", label: "跟随自动探测" },
                          { value: "enable", label: "强制启用" },
                          { value: "disable", label: "强制禁用" },
                        ]}
                      />
                    </Form.Item>
                  ))}
                </div>
              ),
            },
          ]}
        />

        {!model && (
          <Form.Item name="auto_probe" label="录入后后台自动探测全部能力" valuePropName="checked">
            <Switch />
          </Form.Item>
        )}

        <Form.Item name="enabled" label="启用" valuePropName="checked">
          <Switch />
        </Form.Item>
      </Form>
    </Drawer>
  );
}

export default function ModelCatalog() {
  const { message, modal } = AntApp.useApp();
  const [params, setParams] = useSearchParams();
  const tab = params.get("tab") === "models" ? "models" : "providers";
  const providerId = Number(params.get("provider"));
  const providerFilter = Number.isSafeInteger(providerId) && providerId > 0 ? providerId : undefined;
  const rawKind = params.get("kind");
  const kindFilter: ModelKind | undefined =
    rawKind === "chat" || rawKind === "embedding" || rawKind === "rerank" ? rawKind : undefined;
  const query = params.get("q") ?? "";

  const [providers, setProviders] = useState<Provider[]>([]);
  const [kinds, setKinds] = useState<ProviderKind[]>([]);
  const [models, setModels] = useState<Model[]>([]);
  const [loading, setLoading] = useState(true);
  const [error, setError] = useState("");
  const [busy, setBusy] = useState("");
  const [providerEditor, setProviderEditor] = useState<Provider | "new" | null>(null);
  const [modelEditor, setModelEditor] = useState<Model | "new" | null>(null);
  const [discovery, setDiscovery] = useState<{ provider: Provider; result: DiscoveryResult } | null>(null);
  const [selected, setSelected] = useState<string[]>([]);
  const [importAutoProbe, setImportAutoProbe] = useState(true);
  const [testResult, setTestResult] = useState("");
  const [verificationModel, setVerificationModel] = useState<Model | null>(null);
  const [callsModel, setCallsModel] = useState<Model | null>(null);

  const fetchAll = useCallback(async () => {
    const [nextProviders, nextKinds, nextModels] = await Promise.all([listProviders(), listProviderKinds(), listModels()]);
    setProviders(nextProviders);
    setKinds(nextKinds);
    setModels(nextModels);
  }, []);

  const reload = useCallback(async () => {
    setLoading(true);
    setError("");
    try {
      await fetchAll();
    } catch (failure) {
      setError(errorText(failure));
    } finally {
      setLoading(false);
    }
  }, [fetchAll]);

  useEffect(() => {
    void reload();
  }, [reload]);

  const hasActiveProbes = useMemo(
    () => models.some((item) => item.probe_status === "queued" || item.probe_status === "probing"),
    [models],
  );

  useEffect(() => {
    if (!hasActiveProbes) return;
    const timer = window.setInterval(() => {
      void fetchAll().catch(() => {});
    }, 2000);
    return () => window.clearInterval(timer);
  }, [fetchAll, hasActiveProbes]);

  async function perform(key: string, action: () => Promise<unknown>, success: string) {
    setBusy(key);
    setError("");
    setTestResult("");
    try {
      await action();
      message.success(success);
      await reload();
    } catch (failure) {
      setError(errorText(failure));
    } finally {
      setBusy("");
    }
  }

  async function probe(
    key: string,
    action: () => Promise<{ available: boolean; latency_ms: number; ttft_ms?: number | null; failure: string | null }>,
    name: string,
  ) {
    setBusy(key);
    setError("");
    try {
      const result = await action();
      const timing = result.ttft_ms != null ? `TTFT ${result.ttft_ms} ms · 总计 ${result.latency_ms} ms` : `${result.latency_ms} ms`;
      setTestResult(`${name}：${result.available ? "可用" : failureLabels[result.failure || ""] || "不可用"} · ${timing}`);
      await reload();
    } catch (failure) {
      setError(errorText(failure));
    } finally {
      setBusy("");
    }
  }

  async function discover(provider: Provider) {
    setBusy(`discover-${provider.id}`);
    setError("");
    try {
      const result = await discoverModels(provider.id);
      setDiscovery({ provider, result });
      setSelected([]);
      setImportAutoProbe(true);
    } catch (failure) {
      setError(errorText(failure));
    } finally {
      setBusy("");
    }
  }

  const filteredModels = useMemo(
    () =>
      models.filter(
        (model) =>
          (providerFilter === undefined || model.provider_id === providerFilter) &&
          (kindFilter === undefined || model.model_kind === kindFilter) &&
          `${model.display_name} ${model.external_id}`.toLocaleLowerCase().includes(query.trim().toLocaleLowerCase()),
      ),
    [kindFilter, models, providerFilter, query],
  );

  const providerName = (id: number) => providers.find((item) => item.id === id)?.name || `通道 #${id}`;
  const providerEnabled = (id: number) => providers.find((item) => item.id === id)?.status === 1;

  function showModels(provider?: number) {
    setParams(provider ? { tab: "models", provider: String(provider) } : { tab: "models" });
  }

  function updateFilter(key: "provider" | "kind" | "q", value: string | number | undefined) {
    const next = new URLSearchParams(params);
    next.set("tab", "models");
    if (value) next.set(key, String(value));
    else next.delete(key);
    setParams(next, { replace: true });
  }

  function providerModels(provider: Provider) {
    const count = models.filter((model) => model.provider_id === provider.id).length;
    return (
      <Button type="link" size="small" aria-label={`查看 ${provider.name} 的模型`} onClick={() => showModels(provider.id)}>
        {count} 个模型
      </Button>
    );
  }

  function providerActions(row: Provider) {
    return (
      <Space size="small">
        <Tooltip title="发现并批量导入模型">
          <Button aria-label={`发现模型 ${row.name}`} icon={<Search size={16} />} loading={busy === `discover-${row.id}`} onClick={() => void discover(row)} />
        </Tooltip>
        <Tooltip title="测试连通性">
          <Button
            aria-label={`测试连接 ${row.name}`}
            icon={<Unplug size={16} />}
            loading={busy === `provider-${row.id}`}
            onClick={() => void probe(`provider-${row.id}`, () => testProvider(row.id), row.name)}
          />
        </Tooltip>
        <Tooltip title="编辑通道">
          <Button aria-label={`编辑连接 ${row.name}`} icon={<Pencil size={16} />} onClick={() => setProviderEditor(row)} />
        </Tooltip>
        <Tooltip title="删除通道">
          <Button
            aria-label={`删除连接 ${row.name}`}
            danger
            icon={<Trash2 size={16} />}
            onClick={() =>
              modal.confirm({
                title: `删除 ${row.name}？`,
                content: "关联模型须先删除。",
                okText: "删除",
                okButtonProps: { danger: true },
                cancelText: "取消",
                onOk: () => perform(`delete-provider-${row.id}`, () => deleteProvider(row.id, row.version), "通道已删除"),
              })
            }
          />
        </Tooltip>
      </Space>
    );
  }

  function modelActions(row: Model) {
    const kind: ModelKind = row.model_kind || "chat";
    const kindCaps = capabilityOptionsForKind(kind);
    const verificationDisabled = Boolean(busy) || row.status !== 1 || !providerEnabled(row.provider_id);
    const allowedSlots = slotsByKind[kind] || ["chat_default"];
    const slotDisabled = Boolean(row.availability_failure) || row.status !== 1 || !providerEnabled(row.provider_id);

    return (
      <Space size="small">
        <Dropdown
          menu={{
            items: [
              {
                key: "all",
                label: "一键全量自动探测",
                onClick: () => setVerificationModel(row),
              },
              { type: "divider" },
              ...kindCaps.map((item) => ({
                key: item.value,
                label: `验证${item.label}`,
                onClick: () => void probe(`model-${row.id}`, async () => (await testModelCapability(row.id, item.value)).result, row.display_name),
              })),
            ],
          }}
          trigger={["click"]}
          disabled={verificationDisabled}
        >
          <Tooltip title="能力验证与自动探测">
            <Button aria-label={`验证能力 ${row.display_name}`} disabled={verificationDisabled} icon={<CheckCircle2 size={16} />} loading={busy === `model-${row.id}`} />
          </Tooltip>
        </Dropdown>

        {allowedSlots.length > 1 ? (
          <Dropdown
            menu={{
              items: allowedSlots.map((slot) => {
                const isBound = (row.default_slots ?? []).includes(slot) || row.default_slot === slot;
                return {
                  key: slot,
                  label: `设为${defaultSlotLabels[slot]}${isBound ? "（当前）" : ""}`,
                  disabled: isBound,
                  onClick: () => void perform(`default-${row.id}-${slot}`, () => setDefaultModel(row.id, slot), `已设为${defaultSlotLabels[slot]}`),
                };
              }),
            }}
            trigger={["click"]}
            disabled={slotDisabled}
          >
            <Tooltip title="分配平台默认角色槽位">
              <Button aria-label={`设为默认 ${row.display_name}`} icon={<Star size={16} />} disabled={slotDisabled} />
            </Tooltip>
          </Dropdown>
        ) : (
          <Tooltip title={`设为${defaultSlotLabels[allowedSlots[0]]}`}>
            <Button
              aria-label={`设为默认 ${row.display_name}`}
              icon={<Star size={16} />}
              disabled={slotDisabled || (row.default_slots ?? []).includes(allowedSlots[0]) || row.default_slot === allowedSlots[0]}
              onClick={() =>
                void perform(
                  `default-${row.id}-${allowedSlots[0]}`,
                  () => setDefaultModel(row.id, allowedSlots[0]),
                  `已设为${defaultSlotLabels[allowedSlots[0]]}`,
                )
              }
            />
          </Tooltip>
        )}

        <Dropdown
          menu={{
            items: [
              {
                key: "test",
                label: "测试基础推理连通性",
                disabled: row.status !== 1 || !providerEnabled(row.provider_id),
                onClick: () => void probe(`test-${row.id}`, () => testModel(row.id), row.display_name),
              },
              {
                key: "calls",
                label: "调用诊断记录",
                icon: <Activity size={14} />,
                onClick: () => setCallsModel(row),
              },
              { type: "divider" },
              { key: "edit", label: "编辑模型", onClick: () => setModelEditor(row) },
              {
                key: "delete",
                label: "删除模型",
                danger: true,
                onClick: () =>
                  modal.confirm({
                    title: `删除 ${row.display_name}？`,
                    content: "被 Agent 使用的模型不能删除。",
                    okText: "删除",
                    okButtonProps: { danger: true },
                    cancelText: "取消",
                    onOk: () => perform(`delete-model-${row.id}`, () => deleteModel(row.id, row.version), "模型已删除"),
                  }),
              },
            ],
          }}
          trigger={["click"]}
        >
          <Tooltip title="更多操作">
            <Button aria-label={`更多操作 ${row.display_name}`} icon={<MoreHorizontal size={16} />} />
          </Tooltip>
        </Dropdown>
      </Space>
    );
  }

  const providerColumns: ColumnsType<Provider> = [
    {
      title: "协议通道",
      dataIndex: "name",
      key: "name",
      render: (value: string, row) => (
        <div className="catalog-primary">
          <strong>{value}</strong>
          <span>{row.base_url}</span>
        </div>
      ),
    },
    {
      title: "协议类型",
      key: "kind",
      width: 220,
      render: (_, row) => kinds.find((kind) => kind.kind === row.kind)?.display_name || row.kind,
    },
    {
      title: "认证策略",
      key: "auth",
      width: 130,
      render: (_, row) => (
        <div className="catalog-primary">
          <strong>{authTypeLabels[row.auth_type] || row.auth_type}</strong>
          <span>{row.auth_type === "none" ? "免鉴权" : row.has_api_key || row.has_custom_headers ? "凭据已配置" : "待配置"}</span>
        </div>
      ),
    },
    {
      title: "超时 / 并发",
      key: "timeouts",
      width: 160,
      render: (_, row) => (
        <div className="catalog-primary">
          <span>
            {row.connect_timeout_seconds}s / {row.first_token_timeout_seconds}s / {row.stream_idle_timeout_seconds}s
          </span>
          <span>
            {row.max_concurrency != null ? `并发 ≤ ${row.max_concurrency}` : "并发不限"}
            {!row.verify_ssl ? " · 跳过 TLS" : ""}
          </span>
        </div>
      ),
    },
    {
      title: "状态",
      key: "status",
      width: 90,
      render: (_, row) => <Tag color={row.status === 1 ? "success" : "default"}>{row.status === 1 ? "已启用" : "已停用"}</Tag>,
    },
    { title: "模型", key: "models", width: 100, render: (_, row) => providerModels(row) },
    { title: "操作", key: "actions", width: 200, render: (_, row) => providerActions(row) },
  ];

  const modelColumns: ColumnsType<Model> = [
    {
      title: "模型",
      key: "name",
      render: (_, row) => (
        <div className="catalog-primary">
          <strong>
            {row.display_name}
            {row.default_slot && <Tag color="blue">{defaultSlotLabels[row.default_slot] || row.default_slot}</Tag>}
            {!row.default_slot && row.is_default && <Tag color="blue">默认对话</Tag>}
          </strong>
          <span>
            {row.external_id} · {modelKindLabels[row.model_kind] || row.model_kind}
          </span>
        </div>
      ),
    },
    {
      title: "所属通道",
      key: "provider",
      width: 160,
      render: (_, row) => (
        <div className="catalog-primary">
          <strong>{providerName(row.provider_id)}</strong>
        </div>
      ),
    },
    { title: "生效能力", key: "capabilities", width: 220, render: (_, row) => <CapabilityTags model={row} /> },
    {
      title: "规格",
      key: "specs",
      width: 150,
      render: (_, row) => (
        <div className="catalog-primary">
          <span>{row.context_window ? `上下文 ${row.context_window.toLocaleString()}` : "上下文未设"}</span>
          {row.model_kind === "chat" && row.max_output_tokens && <span>最大输出 {row.max_output_tokens.toLocaleString()}</span>}
          {row.model_kind === "embedding" && row.embedding_dimensions && <span>维度 {row.embedding_dimensions}</span>}
        </div>
      ),
    },
    {
      title: "状态",
      key: "status",
      width: 120,
      render: (_, row) => {
        const badge = modelStatusView(row, providerEnabled(row.provider_id));
        const tag = <Tag color={badge.color}>{badge.text}</Tag>;
        return badge.tooltip ? <Tooltip title={badge.tooltip}>{tag}</Tooltip> : tag;
      },
    },
    { title: "操作", key: "actions", width: 150, render: (_, row) => modelActions(row) },
  ];

  return (
    <div className="workspace catalog-page">
      <PageHeader
        title="模型与协议通道"
        description="统一管理 OpenAI 兼容与 Responses API 推理通道、并发排队、熔断切换与自动能力探测。"
        actions={
          <Tooltip title="刷新">
            <Button aria-label="刷新目录" loading={loading} icon={<RefreshCw size={17} />} onClick={() => void reload()} />
          </Tooltip>
        }
      />
      <div className="catalog-surface">
        <Tabs
          activeKey={tab}
          onChange={(key) => (key === "models" ? showModels(providerFilter) : setParams({}))}
          items={[
            { key: "providers", label: `协议通道 (${providers.length})` },
            { key: "models", label: `模型目录 (${models.length})` },
          ]}
        />
        {error && (
          <Alert
            className="catalog-alert"
            type="error"
            showIcon
            message={error}
            action={
              <Button size="small" onClick={() => void reload()}>
                重试
              </Button>
            }
          />
        )}
        {testResult && (
          <Alert className="catalog-alert" type="info" showIcon message={testResult} closable onClose={() => setTestResult("")} />
        )}

        {tab === "providers" ? (
          <>
            <div className="catalog-toolbar">
              <Typography.Text type="secondary">共 {providers.length} 个协议通道</Typography.Text>
              <Button type="primary" icon={<Plus size={17} />} onClick={() => setProviderEditor("new")}>
                新建通道
              </Button>
            </div>
            {loading ? (
              <Skeleton active />
            ) : providers.length ? (
              <>
                <div className="catalog-desktop-table">
                  <Table rowKey="id" columns={providerColumns} dataSource={providers} pagination={false} scroll={{ x: "max-content" }} />
                </div>
                <div className="catalog-mobile-items">
                  {providers.map((row) => (
                    <div className="catalog-mobile-item" key={row.id}>
                      <div className="catalog-mobile-head">
                        <strong>{row.name}</strong>
                        <Tag color={row.status === 1 ? "success" : "default"}>{row.status === 1 ? "已启用" : "已停用"}</Tag>
                      </div>
                      <div className="catalog-mobile-meta">
                        {kinds.find((item) => item.kind === row.kind)?.display_name || row.kind} · {authTypeLabels[row.auth_type] || row.auth_type} ·{" "}
                        {providerModels(row)}
                      </div>
                      <div className="catalog-mobile-url">{row.base_url}</div>
                      <div className="catalog-mobile-actions">{providerActions(row)}</div>
                    </div>
                  ))}
                </div>
              </>
            ) : (
              <Empty description="还没有配置协议通道" />
            )}
          </>
        ) : (
          <>
            <div className="catalog-toolbar">
              <div className="catalog-filters">
                <Select
                  aria-label="筛选协议通道"
                  allowClear
                  placeholder="全部通道"
                  value={providerFilter}
                  onChange={(value) => updateFilter("provider", value)}
                  options={providers.map((item) => ({ value: item.id, label: item.name }))}
                />
                <Select
                  aria-label="筛选模型模态"
                  allowClear
                  placeholder="全部模态"
                  value={kindFilter}
                  onChange={(value) => updateFilter("kind", value)}
                  options={modelKindOptions}
                />
                <Input
                  aria-label="搜索模型"
                  prefix={<Search size={16} />}
                  placeholder="搜索模型名称 / 上游 ID"
                  value={query}
                  onChange={(event) => updateFilter("q", event.target.value)}
                  allowClear
                />
              </div>
              <Button
                type="primary"
                icon={<Plus size={17} />}
                disabled={!providers.some((item) => item.status === 1)}
                onClick={() => setModelEditor("new")}
              >
                录入模型
              </Button>
            </div>
            <p className="catalog-capability-note">能力标签由后台自动合并探测维护；带 ✓ 表示实测通过，虚线边框为人工强制启用。</p>
            {loading ? (
              <Skeleton active />
            ) : filteredModels.length ? (
              <>
                <div className="catalog-desktop-table">
                  <Table
                    rowKey="id"
                    columns={modelColumns}
                    dataSource={filteredModels}
                    pagination={{ pageSize: 20, showSizeChanger: false }}
                    scroll={{ x: "max-content" }}
                  />
                </div>
                <div className="catalog-mobile-items">
                  {filteredModels.map((row) => {
                    const badge = modelStatusView(row, providerEnabled(row.provider_id));
                    return (
                      <div className="catalog-mobile-item" key={row.id}>
                        <div className="catalog-mobile-head">
                          <strong>
                            {row.display_name}
                            {row.default_slot && <Tag color="blue">{defaultSlotLabels[row.default_slot]}</Tag>}
                          </strong>
                          <Tag color={badge.color}>{badge.text}</Tag>
                        </div>
                        <div className="catalog-mobile-meta">
                          {row.external_id} · {modelKindLabels[row.model_kind]} · {providerName(row.provider_id)}
                        </div>
                        {row.availability_failure && <Alert type="error" showIcon message={modelAccessFailures[row.availability_failure]} />}
                        <div className="catalog-mobile-meta">
                          {row.context_window?.toLocaleString() || "未设置"} Token · <CapabilityTags model={row} />
                        </div>
                        <div className="catalog-mobile-actions">{modelActions(row)}</div>
                      </div>
                    );
                  })}
                </div>
              </>
            ) : (
              <Empty description={query || providerFilter || kindFilter ? "没有符合条件的模型" : "还没有模型"}>
                {(query || providerFilter || kindFilter) && <Button onClick={() => showModels()}>清除筛选</Button>}
              </Empty>
            )}
          </>
        )}
      </div>

      {verificationModel && (
        <ModelCapabilityVerification
          key={verificationModel.id}
          model={verificationModel}
          capabilities={capabilityOptionsForKind(verificationModel.model_kind || "chat")}
          failureLabels={failureLabels}
          onUpdated={reload}
          onClose={() => setVerificationModel(null)}
        />
      )}

      <ModelCallsDrawer
        model={callsModel}
        failureLabels={failureLabels}
        onClose={() => setCallsModel(null)}
      />

      <ProviderEditor
        open={providerEditor !== null}
        provider={providerEditor === "new" ? null : providerEditor}
        kinds={kinds}
        onClose={() => setProviderEditor(null)}
        onSaved={() => {
          setProviderEditor(null);
          void reload();
        }}
      />

      <ModelEditor
        open={modelEditor !== null}
        model={modelEditor === "new" ? null : modelEditor}
        providers={providers}
        initialProvider={providerFilter}
        onClose={() => setModelEditor(null)}
        onSaved={() => {
          setModelEditor(null);
          void reload();
        }}
      />

      <Modal
        title={`从 ${discovery?.provider.name || "协议通道"} 批量导入模型`}
        open={Boolean(discovery)}
        onCancel={() => setDiscovery(null)}
        okText={`导入 (${selected.length})`}
        okButtonProps={{ disabled: selected.length === 0, loading: busy === "import" }}
        onOk={() => {
          if (!discovery) return;
          const chosen = discovery.result.models
            .filter((item) => selected.includes(item.external_id))
            .map((item) => ({
              external_id: item.external_id,
              display_name: item.display_name,
              model_kind: item.inferred_kind || "chat",
            }));
          setBusy("import");
          void importModels(discovery.provider.id, chosen, importAutoProbe)
            .then((result) => {
              message.success(
                importAutoProbe && result.created.length > 0
                  ? `已导入 ${result.created.length} 个模型，已在后台串行排队探测能力`
                  : `已导入 ${result.created.length} 个模型`,
              );
              setDiscovery(null);
              void reload();
            })
            .catch((failure) => setError(errorText(failure)))
            .finally(() => setBusy(""));
        }}
      >
        {discovery &&
          (discovery.result.available ? (
            discovery.result.models.length ? (
              <>
                <div className="catalog-import-toolbar">
                  <Typography.Text type="secondary">共发现 {discovery.result.models.length} 个模型</Typography.Text>
                  <Space size="small">
                    <Typography.Text>导入后后台串行自动探测</Typography.Text>
                    <Switch checked={importAutoProbe} onChange={setImportAutoProbe} />
                  </Space>
                </div>
                <div className="catalog-discovery">
                  {discovery.result.models.map((item) => (
                    <Checkbox
                      key={item.external_id}
                      checked={selected.includes(item.external_id)}
                      onChange={(event) =>
                        setSelected((current) => {
                          if (!event.target.checked) return current.filter((id) => id !== item.external_id);
                          if (current.length >= 100) {
                            message.warning("每次最多导入 100 个模型");
                            return current;
                          }
                          return [...current, item.external_id];
                        })
                      }
                      disabled={item.already_added}
                    >
                      {item.display_name}
                      <span>
                        {item.external_id} · {modelKindLabels[item.inferred_kind] || item.inferred_kind}
                        {item.already_added ? " · 已录入" : ""}
                      </span>
                    </Checkbox>
                  ))}
                </div>
              </>
            ) : (
              <Empty description="该通道未返回候选模型，可手动录入" />
            )
          ) : (
            <Alert type="warning" showIcon message={failureLabels[discovery.result.failure || ""] || "模型发现失败，可手动录入"} />
          ))}
      </Modal>
    </div>
  );
}
