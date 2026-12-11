import { useEffect, useMemo, useState } from "react";
import {
  Alert,
  App as AntApp,
  Button,
  Collapse,
  Drawer,
  Input,
  InputNumber,
  Modal,
  Select,
  Space,
  Typography,
} from "antd";
import { Copy } from "lucide-react";
import {
  createAutomation,
  listChatAgents,
  listGeneralModels,
  previewAutomationSchedule,
  updateAutomation,
  type AutomationApprovalPolicy,
  type AutomationItem,
  type AutomationSchedulePreview,
  type AutomationSessionMode,
  type ChatAgentOption,
  type SessionModelOption,
} from "@/lib/api";
import {
  compileScheduleDraft,
  decompileScheduleDraft,
  defaultScheduleDraft,
  FRIENDLY_TIMEZONES,
  WEEKDAY_OPTIONS,
  type ScheduleDraft,
  type SchedulePresetKind,
} from "./schedule-presets";

const { Text } = Typography;

const PRESET_OPTIONS: { value: SchedulePresetKind; label: string }[] = [
  { value: "once", label: "仅一次" },
  { value: "daily", label: "每天" },
  { value: "weekdays", label: "每个工作日（周一至周五）" },
  { value: "weekly", label: "每周" },
  { value: "monthly", label: "每月" },
  { value: "interval", label: "每隔一段时间" },
  { value: "webhook", label: "Webhook 触发" },
  { value: "custom_cron", label: "自定义 Cron（高级）" },
];

export default function AutomationFormDrawer({
  open,
  editing,
  onClose,
  onSaved,
}: {
  open: boolean;
  editing: AutomationItem | null;
  onClose: () => void;
  onSaved: (item: AutomationItem) => void;
}) {
  const { message } = AntApp.useApp();
  const [agents, setAgents] = useState<ChatAgentOption[]>([]);
  const [models, setModels] = useState<SessionModelOption[]>([]);
  const [saving, setSaving] = useState(false);

  const [name, setName] = useState("");
  const [description, setDescription] = useState("");
  const [prompt, setPrompt] = useState("");
  const [agentId, setAgentId] = useState<number | null>(null);
  const [modelId, setModelId] = useState<number | null>(null);
  const [sessionMode, setSessionMode] = useState<AutomationSessionMode>("fresh");
  const [approvalPolicy, setApprovalPolicy] = useState<AutomationApprovalPolicy>("wait_approval");
  const [maxModelCalls, setMaxModelCalls] = useState<number | null>(null);
  const [maxToolCalls, setMaxToolCalls] = useState<number | null>(null);
  const [maxTotalTokens, setMaxTotalTokens] = useState<number | null>(null);
  const [schedule, setSchedule] = useState<ScheduleDraft>(() => defaultScheduleDraft());

  const [preview, setPreview] = useState<AutomationSchedulePreview | null>(null);
  const [createdSecretModal, setCreatedSecretModal] = useState<{
    name: string;
    callbackUrl: string;
    secret: string;
    authMode: string;
    headerName: string;
  } | null>(null);

  useEffect(() => {
    if (!open) return;
    const controller = new AbortController();
    listChatAgents(controller.signal)
      .then((rows) => {
        if (!controller.signal.aborted) setAgents(rows);
      })
      .catch(() => undefined);
    listGeneralModels(controller.signal)
      .then((rows) => {
        if (!controller.signal.aborted) setModels(rows.filter((item) => item.selectable));
      })
      .catch(() => undefined);
    return () => controller.abort();
  }, [open]);

  useEffect(() => {
    if (!open) return;
    if (editing) {
      setName(editing.name);
      setDescription(editing.description ?? "");
      setPrompt(editing.prompt);
      setAgentId(editing.agent_id ?? null);
      setModelId(editing.model_id ?? null);
      setSessionMode(editing.session_mode);
      setApprovalPolicy(editing.approval_policy);
      setMaxModelCalls(editing.max_model_calls ?? null);
      setMaxToolCalls(editing.max_tool_calls ?? null);
      setMaxTotalTokens(editing.max_total_tokens ?? null);
      setSchedule(decompileScheduleDraft(editing.trigger_type, editing.trigger_config, editing.timezone));
    } else {
      setName("");
      setDescription("");
      setPrompt("");
      setAgentId(null);
      setModelId(null);
      setSessionMode("fresh");
      setApprovalPolicy("wait_approval");
      setMaxModelCalls(null);
      setMaxToolCalls(null);
      setMaxTotalTokens(null);
      setSchedule(defaultScheduleDraft());
    }
  }, [open, editing]);

  const compiled = useMemo(() => compileScheduleDraft(schedule), [schedule]);

  useEffect(() => {
    if (!open) return;
    let active = true;
    const timer = window.setTimeout(() => {
      previewAutomationSchedule({
        trigger_type: compiled.trigger_type,
        trigger_config: compiled.trigger_config,
        timezone: compiled.timezone,
        count: 3,
      })
        .then((res) => {
          if (active) setPreview(res);
        })
        .catch(() => {
          if (active) setPreview(null);
        });
    }, 220);
    return () => {
      active = false;
      window.clearTimeout(timer);
    };
  }, [open, compiled]);

  async function handleSubmit() {
    if (!name.trim()) {
      message.warning("请填写自动化名称");
      return;
    }
    if (!prompt.trim()) {
      message.warning("请填写自动化执行内容");
      return;
    }
    if (preview && !preview.valid) {
      message.warning(preview.error || "请修正运行时间配置");
      return;
    }

    setSaving(true);
    try {
      if (editing) {
        const updated = await updateAutomation(editing.id, editing.version, {
          name: name.trim(),
          description: description.trim() || null,
          prompt: prompt.trim(),
          agent_id: agentId,
          model_id: modelId,
          trigger_type: compiled.trigger_type,
          trigger_config: compiled.trigger_config,
          timezone: compiled.timezone,
          session_mode: sessionMode,
          approval_policy: approvalPolicy,
          max_model_calls: maxModelCalls,
          max_tool_calls: maxToolCalls,
          max_total_tokens: maxTotalTokens,
        });
        message.success("已保存自动化配置");
        onSaved(updated);
        onClose();
      } else {
        const created = await createAutomation({
          name: name.trim(),
          description: description.trim() || null,
          prompt: prompt.trim(),
          agent_id: agentId,
          model_id: modelId,
          trigger_type: compiled.trigger_type,
          trigger_config: compiled.trigger_config,
          timezone: compiled.timezone,
          session_mode: sessionMode,
          approval_policy: approvalPolicy,
          max_model_calls: maxModelCalls,
          max_tool_calls: maxToolCalls,
          max_total_tokens: maxTotalTokens,
        });
        message.success("自动化创建成功");
        onSaved(created);
        onClose();
        if (created.webhook && created.webhook_secret) {
          setCreatedSecretModal({
            name: created.name,
            callbackUrl: `${window.location.origin}${created.webhook.callback_path}`,
            secret: created.webhook_secret,
            authMode: created.webhook.auth_mode,
            headerName: created.webhook.header_name,
          });
        }
      }
    } catch (err) {
      message.error(err instanceof Error ? err.message : "保存自动化失败");
    } finally {
      setSaving(false);
    }
  }

  function toggleWeekday(day: number) {
    setSchedule((prev) => {
      const exists = prev.weekdays.includes(day);
      const next = exists ? prev.weekdays.filter((item) => item !== day) : [...prev.weekdays, day];
      return { ...prev, weekdays: next.length ? next : [day] };
    });
  }

  const showTimePicker = ["once", "daily", "weekdays", "weekly", "monthly"].includes(schedule.preset);

  return (
    <>
      <Drawer
        title={editing ? "编辑自动化" : "手动创建"}
        open={open}
        width={520}
        onClose={onClose}
        destroyOnClose={false}
        footer={
          <div style={{ display: "flex", justifyContent: "flex-end", gap: 8 }}>
            <Button onClick={onClose}>放弃</Button>
            <Button type="primary" loading={saving} onClick={() => void handleSubmit()}>
              {editing ? "保存修改" : "创建"}
            </Button>
          </div>
        }
      >
        <div style={{ display: "flex", flexDirection: "column", gap: 14 }}>
          <div>
            <div style={{ marginBottom: 6, fontWeight: 500 }}>自动化名称</div>
            <Input
              placeholder="例如：每日阅读摘要"
              maxLength={128}
              value={name}
              onChange={(event) => setName(event.target.value)}
            />
          </div>

          <div>
            <div style={{ marginBottom: 6, fontWeight: 500 }}>自动化内容</div>
            <Input.TextArea
              rows={4}
              placeholder="说明任务内容和预期结果&#10;例如：汇总阅读清单中的新文章，并附原文链接"
              maxLength={16384}
              value={prompt}
              onChange={(event) => setPrompt(event.target.value)}
            />
          </div>

          <div className="yp-auto-form-card">
            <h4 className="yp-auto-form-card-title">执行配置</h4>
            <div className="yp-auto-form-row">
              <span className="yp-auto-form-label">目标 Agent</span>
              <Select
                style={{ flex: 1, minWidth: 220 }}
                value={agentId ?? 0}
                onChange={(val) => setAgentId(val === 0 ? null : val)}
                options={[
                  { value: 0, label: "Y-Point 主控助手（默认）" },
                  ...agents.map((item) => ({ value: item.id, label: item.name })),
                ]}
              />
            </div>
            <div className="yp-auto-form-row">
              <span className="yp-auto-form-label">执行会话</span>
              <Select
                style={{ flex: 1, minWidth: 220 }}
                value={sessionMode}
                onChange={(val) => setSessionMode(val)}
                options={[
                  { value: "fresh", label: "每次新建独立会话（推荐，无上下文干扰）" },
                  { value: "reuse", label: "新建专属会话并复用（保留历史记忆）" },
                ]}
              />
            </div>
          </div>

          <div className="yp-auto-form-card">
            <h4 className="yp-auto-form-card-title">运行时间</h4>
            <div className="yp-auto-form-row">
              <span className="yp-auto-form-label">重复 / 触发</span>
              <Select
                style={{ flex: 1, minWidth: 220 }}
                value={schedule.preset}
                onChange={(preset) => setSchedule((prev) => ({ ...prev, preset }))}
                options={PRESET_OPTIONS}
              />
            </div>

            {schedule.preset === "once" && (
              <div className="yp-auto-form-row">
                <span className="yp-auto-form-label">日期</span>
                <Input
                  type="date"
                  style={{ flex: 1, minWidth: 220 }}
                  value={schedule.onceDate}
                  onChange={(event) => setSchedule((prev) => ({ ...prev, onceDate: event.target.value }))}
                />
              </div>
            )}

            {schedule.preset === "weekly" && (
              <div className="yp-auto-form-row">
                <span className="yp-auto-form-label">星期</span>
                <div className="yp-auto-weekdays" style={{ flex: 1 }}>
                  {WEEKDAY_OPTIONS.map((opt) => {
                    const selected = schedule.weekdays.includes(opt.value);
                    return (
                      <Button
                        key={opt.value}
                        size="small"
                        type={selected ? "primary" : "default"}
                        onClick={() => toggleWeekday(opt.value)}
                      >
                        {opt.label}
                      </Button>
                    );
                  })}
                </div>
              </div>
            )}

            {schedule.preset === "monthly" && (
              <div className="yp-auto-form-row">
                <span className="yp-auto-form-label">每月几号</span>
                <InputNumber
                  min={1}
                  max={31}
                  style={{ flex: 1, minWidth: 220 }}
                  addonAfter="日"
                  value={schedule.monthDay}
                  onChange={(val) => setSchedule((prev) => ({ ...prev, monthDay: Number(val) || 1 }))}
                />
              </div>
            )}

            {showTimePicker && (
              <div className="yp-auto-form-row">
                <span className="yp-auto-form-label">时间</span>
                <Input
                  type="time"
                  style={{ flex: 1, minWidth: 220 }}
                  value={schedule.timeOfDay}
                  onChange={(event) => setSchedule((prev) => ({ ...prev, timeOfDay: event.target.value }))}
                />
              </div>
            )}

            {schedule.preset === "interval" && (
              <div className="yp-auto-form-row">
                <span className="yp-auto-form-label">间隔周期</span>
                <Space style={{ flex: 1 }}>
                  <InputNumber
                    min={schedule.intervalUnit === "hours" ? 1 : 5}
                    max={schedule.intervalUnit === "hours" ? 720 : 43200}
                    value={schedule.intervalValue}
                    onChange={(val) => setSchedule((prev) => ({ ...prev, intervalValue: Number(val) || 5 }))}
                  />
                  <Select
                    style={{ width: 96 }}
                    value={schedule.intervalUnit}
                    onChange={(unit) =>
                      setSchedule((prev) => ({
                        ...prev,
                        intervalUnit: unit,
                        intervalValue: unit === "hours" ? Math.max(1, prev.intervalValue) : Math.max(5, prev.intervalValue),
                      }))
                    }
                    options={[
                      { value: "minutes", label: "分钟" },
                      { value: "hours", label: "小时" },
                    ]}
                  />
                </Space>
              </div>
            )}

            {schedule.preset === "custom_cron" && (
              <div className="yp-auto-form-row">
                <span className="yp-auto-form-label">Cron 表达式</span>
                <Input
                  style={{ flex: 1, minWidth: 220 }}
                  placeholder="标准 5 段，如 0 9 * * 1-5"
                  value={schedule.cronExpression}
                  onChange={(event) => setSchedule((prev) => ({ ...prev, cronExpression: event.target.value }))}
                />
              </div>
            )}

            {schedule.preset === "webhook" && (
              <>
                <div className="yp-auto-form-row">
                  <span className="yp-auto-form-label">鉴权方式</span>
                  <Select
                    style={{ flex: 1, minWidth: 220 }}
                    value={schedule.webhookAuthMode}
                    onChange={(mode) => setSchedule((prev) => ({ ...prev, webhookAuthMode: mode }))}
                    options={[
                      { value: "bearer_token", label: "Header Token（默认，适配脚本/CI）" },
                      { value: "hmac_sha256", label: "HMAC-SHA256 签名（高安全回调）" },
                    ]}
                  />
                </div>
                {schedule.webhookAuthMode === "bearer_token" && (
                  <div className="yp-auto-form-row">
                    <span className="yp-auto-form-label">鉴权请求头</span>
                    <Input
                      style={{ flex: 1, minWidth: 220 }}
                      value={schedule.webhookHeaderName}
                      onChange={(event) => setSchedule((prev) => ({ ...prev, webhookHeaderName: event.target.value }))}
                    />
                  </div>
                )}
              </>
            )}

            {schedule.preset !== "webhook" && (
              <div className="yp-auto-form-row">
                <span className="yp-auto-form-label">时区</span>
                <Select
                  style={{ flex: 1, minWidth: 220 }}
                  value={schedule.timezone}
                  onChange={(tz) => setSchedule((prev) => ({ ...prev, timezone: tz }))}
                  options={FRIENDLY_TIMEZONES}
                />
              </div>
            )}

            {preview && (
              <div className="yp-auto-preview-box">
                {preview.valid ? (
                  <>
                    <div>
                      <strong>调度摘要：</strong>
                      {preview.schedule_summary}
                    </div>
                    {preview.next_runs.length > 0 && (
                      <div>
                        <strong>预计未来运行：</strong>
                        {preview.next_runs.join(" · ")}
                      </div>
                    )}
                  </>
                ) : (
                  <Text type="danger">{preview.error}</Text>
                )}
              </div>
            )}
          </div>

          <Collapse
            ghost
            items={[
              {
                key: "advanced",
                label: "高级运行选项（审批策略、模型与预算覆写）",
                children: (
                  <div style={{ display: "flex", flexDirection: "column", gap: 12 }}>
                    <div className="yp-auto-form-row">
                      <span className="yp-auto-form-label">补充说明</span>
                      <Input
                        style={{ flex: 1 }}
                        placeholder="可选备注"
                        maxLength={512}
                        value={description}
                        onChange={(event) => setDescription(event.target.value)}
                      />
                    </div>
                    <div className="yp-auto-form-row">
                      <span className="yp-auto-form-label">模型覆写</span>
                      <Select
                        allowClear
                        placeholder="继承目标 Agent 默认模型"
                        style={{ flex: 1 }}
                        value={modelId ?? undefined}
                        onChange={(val) => setModelId(val ?? null)}
                        options={models.map((item) => ({
                          value: item.id,
                          label: `${item.display_name} (${item.provider_name})`,
                        }))}
                      />
                    </div>
                    <div className="yp-auto-form-row">
                      <span className="yp-auto-form-label">写操作审批</span>
                      <Select
                        style={{ flex: 1 }}
                        value={approvalPolicy}
                        onChange={(val) => setApprovalPolicy(val)}
                        options={[
                          { value: "wait_approval", label: "等待我审批（推荐，支持常驻放行）" },
                          { value: "deny_unapproved", label: "严格无人工模式（自动拦截未放行写操作）" },
                          { value: "auto_approve", label: "自动放行已绑定工具（全自动）" },
                        ]}
                      />
                    </div>
                    {schedule.preset === "webhook" && approvalPolicy === "auto_approve" && (
                      <Alert
                        type="warning"
                        showIcon
                        message="Webhook 触发器包含外部输入载荷，开启「自动放行」存在提示词注入触发写操作风险，请确认调用来源可信。"
                      />
                    )}
                    <div className="yp-auto-form-row">
                      <span className="yp-auto-form-label">单次预算上限</span>
                      <Space wrap style={{ flex: 1 }}>
                        <InputNumber
                          min={1}
                          max={2000}
                          placeholder="模型调用次数"
                          value={maxModelCalls ?? undefined}
                          onChange={(val) => setMaxModelCalls(val === null ? null : Number(val))}
                        />
                        <InputNumber
                          min={1}
                          max={2000}
                          placeholder="工具调用次数"
                          value={maxToolCalls ?? undefined}
                          onChange={(val) => setMaxToolCalls(val === null ? null : Number(val))}
                        />
                        <InputNumber
                          min={1}
                          max={10000000}
                          placeholder="总 Token 上限"
                          value={maxTotalTokens ?? undefined}
                          onChange={(val) => setMaxTotalTokens(val === null ? null : Number(val))}
                        />
                      </Space>
                    </div>
                  </div>
                ),
              },
            ]}
          />
        </div>
      </Drawer>

      <Modal
        title={`Webhook 密钥已生成 · ${createdSecretModal?.name ?? ""}`}
        open={Boolean(createdSecretModal)}
        onCancel={() => setCreatedSecretModal(null)}
        footer={
          <Button type="primary" onClick={() => setCreatedSecretModal(null)}>
            我已保存密钥
          </Button>
        }
      >
        {createdSecretModal && (
          <Space direction="vertical" style={{ width: "100%" }} size="middle">
            <Alert type="warning" showIcon message="该明文密钥仅展示一次，关闭后无法再次查看（如需更换可在详情页轮换）。" />
            <div>
              <Text type="secondary">回调地址</Text>
              <pre className="yp-auto-code-block">{createdSecretModal.callbackUrl}</pre>
            </div>
            <div>
              <Text type="secondary">一次性密钥</Text>
              <pre className="yp-auto-code-block">{createdSecretModal.secret}</pre>
              <Button
                size="small"
                style={{ marginTop: 6 }}
                icon={<Copy size={14} />}
                onClick={() => {
                  void navigator.clipboard.writeText(createdSecretModal.secret);
                  message.success("已复制密钥");
                }}
              >
                复制密钥
              </Button>
            </div>
          </Space>
        )}
      </Modal>
    </>
  );
}
