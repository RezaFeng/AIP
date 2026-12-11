import { useCallback, useEffect, useState } from "react";
import { Alert, App as AntApp, Button, Card, Empty, Modal, Space, Spin, Tag, Typography } from "antd";
import { Copy, Edit3, KeyRound, MessageSquareText, Pause, Play, ShieldOff, Trash2 } from "lucide-react";
import { useNavigate, useParams } from "react-router-dom";
import {
  deleteAutomation,
  getAutomation,
  listAutomationDispatches,
  pauseAutomation,
  resumeAutomation,
  revokeAutomationStandingGrants,
  rotateAutomationWebhookSecret,
  triggerAutomationNow,
  type AutomationDispatchItem,
  type AutomationItem,
} from "@/lib/api";
import { serverTime } from "@/lib/chat-format";
import { usePageLocation } from "@/layout/page-location";
import AutomationFormDrawer from "./AutomationFormDrawer";
import AutomationInboxList from "./AutomationInboxList";
import "@/styles/automations.css";

const { Text } = Typography;

function formatDateTime(value?: string | null): string {
  if (!value) return "—";
  const ts = serverTime(value);
  return Number.isFinite(ts) ? new Date(ts).toLocaleString("zh-CN") : value;
}

export default function AutomationDetail() {
  const { automationId } = useParams();
  const { message, modal } = AntApp.useApp();
  const navigate = useNavigate();

  const [item, setItem] = useState<AutomationItem | null>(null);
  const [loading, setLoading] = useState(true);
  const [dispatches, setDispatches] = useState<AutomationDispatchItem[]>([]);
  const [dispatchTotal, setDispatchTotal] = useState(0);
  const [dispatchPage, setDispatchPage] = useState(1);
  const [loadingDispatches, setLoadingDispatches] = useState(false);

  const [editOpen, setEditOpen] = useState(false);
  const [busy, setBusy] = useState(false);
  const [rotatedSecret, setRotatedSecret] = useState<string | null>(null);

  usePageLocation({ title: item?.name || "自动化详情" });

  const loadDetail = useCallback(async () => {
    if (!automationId) return;
    setLoading(true);
    try {
      const data = await getAutomation(automationId);
      setItem(data);
    } catch (err) {
      message.error(err instanceof Error ? err.message : "加载自动化详情失败");
    } finally {
      setLoading(false);
    }
  }, [automationId, message]);

  const loadDispatches = useCallback(async () => {
    if (!automationId) return;
    setLoadingDispatches(true);
    try {
      const res = await listAutomationDispatches(automationId, { page: dispatchPage, page_size: 20 });
      setDispatches(res.items);
      setDispatchTotal(res.total);
    } catch (err) {
      message.error(err instanceof Error ? err.message : "加载触发历史失败");
    } finally {
      setLoadingDispatches(false);
    }
  }, [automationId, dispatchPage, message]);

  useEffect(() => {
    void loadDetail();
  }, [loadDetail]);

  useEffect(() => {
    void loadDispatches();
  }, [loadDispatches]);

  if (loading && !item) {
    return (
      <div className="yp-auto-page" style={{ alignItems: "center", paddingTop: 64 }}>
        <Spin />
      </div>
    );
  }

  if (!item) {
    return (
      <div className="yp-auto-page">
        <Empty description="自动化规则不存在或无权访问">
          <Button type="primary" onClick={() => navigate("/automations")}>
            返回自动化列表
          </Button>
        </Empty>
      </div>
    );
  }

  const webhookUrl = item.webhook ? `${window.location.origin}${item.webhook.callback_path}` : "";
  const curlSample = item.webhook
    ? item.webhook.auth_mode === "hmac_sha256"
      ? `curl -X POST "${webhookUrl}" \\\n  -H "Content-Type: application/json" \\\n  -H "X-Webhook-Timestamp: $(date +%s)" \\\n  -H "X-Webhook-Signature: sha256=<HMAC_HEX>" \\\n  -d '{"event":"alert","message":"hello"}'`
      : `curl -X POST "${webhookUrl}" \\\n  -H "Content-Type: application/json" \\\n  -H "${item.webhook.header_name}: Bearer <YOUR_WEBHOOK_SECRET>" \\\n  -d '{"event":"alert","message":"hello"}'`
    : "";

  async function handleToggle() {
    if (!item) return;
    setBusy(true);
    try {
      const next = item.state === "active"
        ? await pauseAutomation(item.id, item.version)
        : await resumeAutomation(item.id, item.version);
      setItem(next);
      message.success(next.state === "active" ? "已恢复启用" : "已暂停");
    } catch (err) {
      message.error(err instanceof Error ? err.message : "操作失败");
    } finally {
      setBusy(false);
    }
  }

  async function handleRunNow() {
    if (!item) return;
    setBusy(true);
    try {
      const idemKey = typeof crypto !== "undefined" && crypto.randomUUID ? crypto.randomUUID() : `${Date.now()}`;
      await triggerAutomationNow(item.id, idemKey);
      message.success("已触发立即运行");
      await Promise.all([loadDetail(), loadDispatches()]);
    } catch (err) {
      message.error(err instanceof Error ? err.message : "触发失败");
    } finally {
      setBusy(false);
    }
  }

  async function handleRotateSecret() {
    if (!item) return;
    setBusy(true);
    try {
      const res = await rotateAutomationWebhookSecret(item.id, item.version);
      setRotatedSecret(res.webhook_secret);
      await loadDetail();
    } catch (err) {
      message.error(err instanceof Error ? err.message : "轮换密钥失败");
    } finally {
      setBusy(false);
    }
  }

  async function handleRevokeGrant(toolId?: number | null) {
    if (!item) return;
    setBusy(true);
    try {
      const updated = await revokeAutomationStandingGrants(item.id, item.standing_grants.version, toolId);
      setItem(updated);
      message.success(toolId ? "已撤销该工具常驻授权" : "已撤销全部常驻授权");
    } catch (err) {
      message.error(err instanceof Error ? err.message : "撤销授权失败");
    } finally {
      setBusy(false);
    }
  }

  function handleDelete() {
    if (!item) return;
    modal.confirm({
      title: `删除自动化「${item.name}」？`,
      content: "删除后将停止后续调度并取消进行中的运行。",
      okText: "确认删除",
      okButtonProps: { danger: true },
      cancelText: "取消",
      onOk: async () => {
        await deleteAutomation(item.id, item.version);
        message.success("已删除自动化");
        navigate("/automations");
      },
    });
  }

  return (
    <div className="yp-auto-page">
      <div className="yp-auto-header">
        <div className="yp-auto-title-group">
          <Space wrap>
            <h1 className="yp-auto-title">{item.name}</h1>
            <Tag color={item.state === "active" ? "success" : item.state === "paused" ? "warning" : "default"}>
              {item.state === "active" ? "已开启" : item.state === "paused" ? "已暂停" : "已结束"}
            </Tag>
            <Tag color="blue">{item.schedule_summary}</Tag>
          </Space>
          {item.description && <p className="yp-auto-subtitle">{item.description}</p>}
        </div>

        <Space wrap>
          {item.dedicated_session_id && (
            <Button
              icon={<MessageSquareText size={14} />}
              onClick={() => navigate(`/chat/${item.dedicated_session_id}`)}
            >
              进入专属会话
            </Button>
          )}
          <Button icon={<Play size={14} />} loading={busy} onClick={() => void handleRunNow()}>
            立即运行
          </Button>
          {item.state !== "completed" && (
            <Button
              icon={item.state === "active" ? <Pause size={14} /> : <Play size={14} />}
              loading={busy}
              onClick={() => void handleToggle()}
            >
              {item.state === "active" ? "暂停" : "恢复启用"}
            </Button>
          )}
          <Button icon={<Edit3 size={14} />} onClick={() => setEditOpen(true)}>
            编辑
          </Button>
          <Button danger icon={<Trash2 size={14} />} onClick={handleDelete}>
            删除
          </Button>
        </Space>
      </div>

      {item.pause_reason && item.state === "paused" && (
        <Alert
          type="warning"
          showIcon
          message={`自动化当前已暂停（原因：${item.pause_reason}），修复后点击「恢复启用」即可重新调度。`}
        />
      )}

      <div className="yp-auto-detail-grid">
        <Card size="small" title="执行配置与指令">
          <Space direction="vertical" style={{ width: "100%" }} size="small">
            <div className="yp-auto-meta">
              <span>目标 Agent：{item.agent_name || "Y-Point 主控助手"}</span>
              <span>会话模式：{item.session_mode === "fresh" ? "每次新建独立会话" : "复用专属会话"}</span>
              <span>审批策略：{item.approval_policy}</span>
              <span>时区：{item.timezone}</span>
              <span>下次运行：{formatDateTime(item.next_run_at)}</span>
            </div>
            <pre className="yp-auto-code-block">{item.prompt}</pre>
          </Space>
        </Card>

        {item.webhook && (
          <Card
            size="small"
            title="Inbound Webhook 接入"
            extra={
              <Button size="small" icon={<KeyRound size={14} />} loading={busy} onClick={() => void handleRotateSecret()}>
                {item.webhook.has_secret ? "轮换密钥" : "生成一次性密钥"}
              </Button>
            }
          >
            <Space direction="vertical" style={{ width: "100%" }} size="small">
              {!item.webhook.has_secret && (
                <Alert type="info" showIcon message="尚未签发回调密钥（例如由对话工具创建），请点击右上角生成一次性密钥。" />
              )}
              <div>
                <Text type="secondary">回调地址（异步返回 202）：</Text>
                <pre className="yp-auto-code-block">{webhookUrl}</pre>
              </div>
              <div className="yp-auto-meta">
                <span>鉴权模式：{item.webhook.auth_mode === "hmac_sha256" ? "HMAC-SHA256 签名" : "Header Token"}</span>
                {item.webhook.secret_hint && <span>当前密钥：{item.webhook.secret_hint}</span>}
              </div>
              <div>
                <Space style={{ justifyContent: "space-between", width: "100%", marginBottom: 4 }}>
                  <Text type="secondary">调用示例</Text>
                  <Button
                    size="small"
                    type="text"
                    icon={<Copy size={13} />}
                    onClick={() => {
                      void navigator.clipboard.writeText(curlSample);
                      message.success("已复制 curl 示例");
                    }}
                  >
                    复制
                  </Button>
                </Space>
                <pre className="yp-auto-code-block">{curlSample}</pre>
              </div>
            </Space>
          </Card>
        )}

        <Card
          size="small"
          title="常驻工具授权（Standing Grants）"
          extra={
            item.standing_grants.tools.length > 0 && (
              <Button size="small" danger icon={<ShieldOff size={14} />} loading={busy} onClick={() => void handleRevokeGrant(null)}>
                全部撤销
              </Button>
            )
          }
        >
          {item.standing_grants.tools.length === 0 ? (
            <Text type="secondary">尚未授予任何工具常驻免审批权限。首次审批时可勾选永久授予此自动化放行。</Text>
          ) : (
            <Space direction="vertical" style={{ width: "100%" }} size="small">
              {item.standing_grants.tools.map((tool, index) => (
                <div key={`${tool.connection_id ?? "script"}-${tool.tool_id ?? index}`} className="yp-auto-form-row">
                  <span>
                    <strong>{tool.name}</strong>
                    {tool.remote_name && <Text type="secondary"> ({tool.remote_name})</Text>}
                  </span>
                  {tool.tool_id && (
                    <Button size="small" type="link" danger onClick={() => void handleRevokeGrant(tool.tool_id)}>
                      撤销
                    </Button>
                  )}
                </div>
              ))}
            </Space>
          )}
        </Card>
      </div>

      <Card size="small" title="触发历史时间线">
        <AutomationInboxList
          items={dispatches}
          total={dispatchTotal}
          page={dispatchPage}
          pageSize={20}
          loading={loadingDispatches}
          showAutomationLink={false}
          onPageChange={setDispatchPage}
          onRefresh={() => {
            void loadDetail();
            void loadDispatches();
          }}
        />
      </Card>

      <AutomationFormDrawer
        open={editOpen}
        editing={item}
        onClose={() => setEditOpen(false)}
        onSaved={(updated) => setItem(updated)}
      />

      <Modal
        title="一次性 Webhook 密钥"
        open={Boolean(rotatedSecret)}
        onCancel={() => setRotatedSecret(null)}
        footer={
          <Button type="primary" onClick={() => setRotatedSecret(null)}>
            我已妥善保存
          </Button>
        }
      >
        {rotatedSecret && (
          <Space direction="vertical" style={{ width: "100%" }}>
            <Alert type="warning" showIcon message="该明文密钥仅显示一次，旧密钥已立即失效。" />
            <pre className="yp-auto-code-block">{rotatedSecret}</pre>
            <Button
              size="small"
              icon={<Copy size={14} />}
              onClick={() => {
                void navigator.clipboard.writeText(rotatedSecret);
                message.success("已复制密钥");
              }}
            >
              复制密钥
            </Button>
          </Space>
        )}
      </Modal>
    </div>
  );
}
