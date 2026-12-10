import { useState, type ReactNode } from "react";
import { Alert, Button, Form, Input, InputNumber, Select, Space, Switch, Tag, Typography, type FormInstance } from "antd";
import { toolDisplayName, type Agent, type AgentDraft, type AgentModelOption } from "@/lib/api";
import { HistoryPanel } from "./PromptHistory";
import ModelSelector from "@/components/ModelSelector";
import { callabilityText, checkedTime } from "@/features/tools/ToolCallability";
import { McpConnectionPicker } from "@/features/tools/McpConnectionAccess";
import type { RuntimeLimits } from "@/lib/runtime-limits";
import type { useStudioDirectories } from "./useStudioDirectories";
import { PROMPT_VARIABLE_OPTIONS, studioSections, type StudioSection } from "./studio-draft";

export function modelLabel(id: number | null | undefined, models: AgentModelOption[]) {
  if (id == null) return "跟随平台默认模型";
  return models.find(model => model.id === id)?.display_name || `模型 #${id}`;
}

function PromptVariablesPicker({
  value = [],
  onChange,
  disabled,
}: {
  value?: string[];
  onChange?: (next: string[]) => void;
  disabled?: boolean;
}) {
  function toggle(key: string, checked: boolean) {
    if (disabled) return;
    const next = checked ? [...new Set([...value, key])] : value.filter(item => item !== key);
    onChange?.(next);
  }
  return (
    <Space wrap size="small">
      {PROMPT_VARIABLE_OPTIONS.map(option => (
        <Tag.CheckableTag
          key={option.key}
          checked={value.includes(option.key)}
          onChange={checked => toggle(option.key, checked)}
        >
          {option.label} ({option.token})
        </Tag.CheckableTag>
      ))}
    </Space>
  );
}

function DirectoryAlert({ query, label }: {
  query: { error: string; refresh: () => Promise<void> };
  label: string;
}) {
  return query.error ? <Alert type="warning" showIcon message={`${label}加载失败：${query.error}`}
    action={<Button size="small" onClick={() => void query.refresh()}>重试</Button>} /> : null;
}

function StudioSectionPanel({ name, current, children }: {
  name: StudioSection;
  current: StudioSection;
  children: ReactNode;
}) {
  const { label, description } = studioSections[name];
  return <section id={`studio-section-${name}`} aria-labelledby={`studio-heading-${name}`} hidden={name !== current}>
    <header className="studio-section-heading">
      <h2 id={`studio-heading-${name}`} tabIndex={-1}>{label}</h2>
      <p>{description}</p>
    </header>
    {children}
  </section>;
}

export default function StudioFields({ agent, draft, limits, section, form, directories, onRolledBack }: {
  agent: Agent | null;
  draft: AgentDraft;
  limits: RuntimeLimits;
  section: StudioSection;
  form: FormInstance<AgentDraft>;
  directories: ReturnType<typeof useStudioDirectories>;
  onRolledBack?: (updated: Agent) => void;
}) {
  const [historyOpened, setHistoryOpened] = useState(false);
  const { models, toolDirectory, skills } = directories;
  const tools = toolDirectory.data.user_tools;
  const selectedToolIds = draft.tool_ids ?? [];
  const selectedModel = models.data.find(model => model.id === draft.default_model_id);
  const modelOptions = models.data.map(model => ({
    value: model.id,
    disabled: model.selectable === false || models.loading || Boolean(models.error),
    label: model.selectable === false
      ? `${model.display_name} · ${model.notice || "暂不可用"}` : model.display_name,
  }));

  const selectedSkills = draft.skill_ids ?? [];
  const skillOptions = skills.data.filter(item => item.enabled && item.current_version > 0).map(item => ({
    value: item.id, label: `${item.name} · 当前发布 v${item.current_version}`,
    disabled: (skills.loading || Boolean(skills.error)) && !selectedSkills.includes(item.id),
  }));
  for (const id of selectedSkills) {
    if (!skillOptions.some(item => item.value === id)) skillOptions.push({
      value: id, label: `Skill #${id} · ${skills.loading || skills.error ? "状态待核对" : "当前不可用"}`, disabled: false,
    });
  }

  return <>
    <StudioSectionPanel name="basic" current={section}>
        <Form.Item name="name" label="名称" rules={[{ required: true, whitespace: true, message: "请输入名称" }]}>
          <Input maxLength={128} showCount />
        </Form.Item>
        <Form.Item name="description" label="描述"><Input.TextArea rows={3} maxLength={1024} showCount /></Form.Item>
        <div className="agent-form-pair">
          <Form.Item name="category" label="分类" extra="用于企业广场分类筛选，例如：研发、财务、法务、客服。">
            <Input maxLength={64} placeholder="可选，如：研发" allowClear />
          </Form.Item>
          <Form.Item name="visibility" label="可见范围" extra="公开后所有企业成员可在「企业广场」浏览并复刻。">
            <Select
              disabled={Boolean(agent?.is_system_default)}
              options={[
                { value: "private", label: "私有（仅本人与授权对象可见）" },
                { value: "public", label: "企业公开（发布至企业广场）" },
              ]}
            />
          </Form.Item>
        </div>
        <Form.Item name="tags" label="检索标签" extra="最多 16 个标签，回车或逗号分隔。">
          <Select mode="tags" tokenSeparators={[",", "，"]} maxCount={16} placeholder="输入标签后回车" />
        </Form.Item>
        <Form.Item name="welcome_message" label="欢迎语"><Input.TextArea rows={3} maxLength={2048} /></Form.Item>
        <Form.Item name="enabled" label="启用" valuePropName="checked"
          extra={agent?.is_system_default ? "系统默认主控智能体始终保持启用状态。" : undefined}>
          <Switch disabled={Boolean(agent?.is_system_default)} />
        </Form.Item>
    </StudioSectionPanel>

    <StudioSectionPanel name="model" current={section}>
      <DirectoryAlert query={models} label="模型目录" />
      {!models.loading && !models.error && !models.data.some(model => model.selectable !== false) &&
        <Alert type="info" showIcon message="暂无已验证文本能力的可选模型" />}
      <Form.Item name="default_model_id" label="默认模型"
        extra={agent?.is_system_default ? "留空时自动跟随平台默认可用文本模型；用户也可在对话页随时切换模型。" : "默认模型用于该专职智能体作为子代理执行时使用的模型。"}
        rules={agent?.is_system_default ? [] : [{ required: true, message: "请选择模型" }]}>
        <ModelSelector allowClear={Boolean(agent?.is_system_default)} loading={models.loading} options={modelOptions} missingLabel={models.loading || models.error ? "状态待核对" : "当前不可用"}
          placeholder={agent?.is_system_default ? "留空自动跟随平台默认模型" : "选择已验证文本能力的模型"} />
      </Form.Item>
      {selectedModel?.context_window != null && <p className="studio-field-note">
        上下文窗口 {selectedModel.context_window.toLocaleString()} Token
      </p>}
      {selectedModel?.notice && <Alert type="warning" showIcon message={selectedModel.notice} />}
      <Form.Item name="summary_model_id" label="上下文摘要模型"
        extra="长对话触发上下文压缩时使用的轻量快模型；留空自动回退平台默认摘要模型。">
        <ModelSelector allowClear loading={models.loading} options={modelOptions}
          missingLabel={models.loading || models.error ? "状态待核对" : "当前不可用"}
          placeholder="留空回退平台默认摘要模型" />
      </Form.Item>
      <Form.Item name="fallback_model_ids" label="备选回退模型链"
        extra="主模型请求超时或供应商故障时按选择顺序自动切换（最多 5 个）。">
        <Select mode="multiple" maxCount={5} loading={models.loading} optionFilterProp="label"
          options={modelOptions} placeholder="可选，按顺序选择备选模型" />
      </Form.Item>
      <Form.Item name="temperature" label="生成温度" extra="必填，范围 0–2；影响生成随机性，不控制输出长度或超时，供应商可能有额外限制。" rules={[{ required: true }]}><InputNumber min={0} max={2} step={0.1} precision={2} stringMode className="agent-number-input" /></Form.Item>
      <Form.Item name="max_output_tokens" label="最大输出 Token" dependencies={["default_model_id"]} extra="清空后使用供应商默认额度，不保证用满模型最大输出能力；思考和工具参数也可能消耗额度。Anthropic 要求填写，模型上限和单次超时仍生效。" rules={[{ type: "number", min: 1, max: limits?.max_output_tokens }, { validator: async (_, value) => {
        const model = models.data.find(item => item.id === form.getFieldValue("default_model_id"));
        if (value != null && model?.context_window && Number(value) + 1024 > model.context_window &&
          (value !== agent?.max_output_tokens || model.id !== agent?.default_model_id)) throw new Error("输出上限需为上下文保留至少 1024 Token");
      } }]}><InputNumber placeholder="留空由供应商决定" min={1} max={limits?.max_output_tokens} precision={0} className="agent-number-input" /></Form.Item>
      <Form.Item name="thinking_mode" label="模型思考模式" rules={[{ required: true }]} extra="默认跟随供应商，不等于关闭思考。长时间思考会消耗输出额度与单次调用时间；显式启闭需兼容服务支持 enable_thinking，关闭思考不影响工具权限。">
        <Select options={[{ value: "auto", label: "跟随模型" }, { value: "enabled", label: "启用思考" }, { value: "disabled", label: "关闭思考" }]} />
      </Form.Item>
    </StudioSectionPanel>

    <StudioSectionPanel name="prompt" current={section}>
      <Form.Item
        name="prompt_variables"
        label="安全运行时模板变量"
        extra="勾选后，系统指令中对应的 {{变量名}} 会在对话启动时安全替换为实时上下文值。"
      >
        <PromptVariablesPicker />
      </Form.Item>
      <Form.Item name="system_prompt" label="系统指令"
        extra={agent ? `最新修订 v${agent.prompt_version ?? 1} · 线上发布 v${agent.published_revision ?? 1}${draft.system_prompt !== agent.system_prompt ? " · 草稿有修改" : ""}` : undefined}>
        <Input.TextArea className="studio-prompt" autoSize={{ minRows: 12, maxRows: 22 }} maxLength={32768} showCount />
      </Form.Item>
      {agent && <details className="studio-disclosure" onToggle={event => {
        if (event.currentTarget.open) setHistoryOpened(true);
      }}>
        <summary>不可变修订历史、配置差异与评测</summary>
        {historyOpened && (
          <HistoryPanel
            key={`${agent.id}:${agent.prompt_version ?? 1}:${agent.published_revision ?? 1}`}
            agentId={agent.id}
            latest={agent.prompt_version ?? 1}
            version={agent.version}
            onRolledBack={onRolledBack}
          />
        )}
      </details>}
    </StudioSectionPanel>

    <StudioSectionPanel name="tools" current={section}>
        <Form.Item
          name="builtin_capabilities"
          label="平台内置能力"
          extra={agent?.is_system_default
            ? "系统默认主控必须保留子代理委派能力，用于调度专职智能体与临时子代理。"
            : "代码执行开放共享沙箱运行能力；子代理委派允许在对话中并行调度其他已建专职 Agent 或临时子代理。"}
          rules={agent?.is_system_default ? [{
            validator: async (_, value?: string[]) => {
              if (!Array.isArray(value) || !value.includes("subagent_delegation")) {
                throw new Error("系统默认主控必须保留子代理委派能力");
              }
            },
          }] : undefined}
        >
          <Select
            mode="multiple"
            placeholder="选择启用的内置能力"
            options={[
              { value: "code_execution", label: "代码执行（共享沙箱）" },
              { value: "subagent_delegation", label: "子代理委派（多 Agent 协作）" },
            ]}
          />
        </Form.Item>
        <Space wrap>
          <Button size="small" loading={toolDirectory.loading} onClick={() => void toolDirectory.refresh()}>刷新工具状态</Button>
          <Typography.Text type="secondary">{toolDirectory.loading ? "正在核对工具状态…" : `目录查询时间：${checkedTime(toolDirectory.loadedAt)}`}</Typography.Text>
        </Space>
        {toolDirectory.error && <Alert type="warning" showIcon message={`工具目录加载失败：${toolDirectory.error}`} description="已有选择及上次成功结果已保留，状态可能过期；请刷新工具状态后重试，也可移除关联。" />}
        <Form.Item name="tool_ids" label="脚本工具">
          <Select mode="multiple" loading={toolDirectory.loading} optionFilterProp="label" placeholder="选择脚本工具"
            options={[...tools.map(item => ({ value: item.id,
              disabled: (!item.callability || item.callability.status === "blocked" || toolDirectory.loading || Boolean(toolDirectory.error)) && !selectedToolIds.includes(item.id),
              label: `${toolDisplayName(item)} · v${item.current_version} · ${callabilityText(item.callability)} · ${item.description}` })),
              ...selectedToolIds.filter(id => !tools.some(item => item.id === id)).map(id => ({ value: id,
                label: `工具 #${id} · ${toolDirectory.loading || toolDirectory.error ? "待核对" : "不可访问"}` }))]} />
        </Form.Item>
        {selectedToolIds.length > 0 && <details className="studio-disclosure"><summary>查看已选工具状态</summary>{selectedToolIds.map(id => {
          const tool = tools.find(item => item.id === id);
          return <Typography.Paragraph key={id}>
            <Typography.Text strong>{tool ? `${toolDisplayName(tool)} · v${tool.current_version}` : `工具 #${id}`}</Typography.Text><br />
            {tool ? <>{callabilityText(tool.callability)}<br />{checkedTime(tool.callability_checked_at)}</>
              : toolDirectory.loading || toolDirectory.error ? "待核对" : "当前不可访问"}
          </Typography.Paragraph>;
        })}</details>}
    </StudioSectionPanel>

    <StudioSectionPanel name="mcp" current={section}>
        <Form.Item name="mcp_connections" label="MCP 连接"
          rules={[{ validator: async (_, value?: AgentDraft["mcp_connections"]) => {
            if ((value || []).some(group => group.selection_mode === "selected" && !group.allowed_tool_names.length)) {
              throw new Error("指定白名单模式至少需要选择一个工具");
            }
          } }]}>
          <McpConnectionPicker active />
        </Form.Item>
    </StudioSectionPanel>

    <StudioSectionPanel name="skills" current={section}>
      <DirectoryAlert query={skills} label="Skill 目录" />
      <Form.Item name="skill_ids" label="Skill" extra="保存绑定时由服务端固定 Skill 的已发布版本。">
        <Select mode="multiple" loading={skills.loading} optionFilterProp="label"
          placeholder="选择已发布的 Skill" options={skillOptions} />
      </Form.Item>
    </StudioSectionPanel>

    <StudioSectionPanel name="delegation" current={section}>
      <div className="agent-form-pair">
        <Form.Item
          name={["delegation_card", "delegation_mode"]}
          label="委派模式"
          extra="决定主控智能体何时可以将任务委派给该专职智能体。"
        >
          <Select
            options={[
              { value: "auto_routable", label: "允许自动路由（auto_routable）" },
              { value: "explicit_only", label: "仅允许显式 @ 指定（explicit_only）" },
              { value: "disabled", label: "禁止作为子代理委派（disabled）" },
            ]}
          />
        </Form.Item>
        <Form.Item
          name={["delegation_card", "workspace_mode"]}
          label="子代理工作区模式"
          extra="控制作为子代理运行时的文件读写权限。"
        >
          <Select
            options={[
              { value: "shared", label: "共享读写（shared）" },
              { value: "readonly", label: "只读隔离（readonly）" },
            ]}
          />
        </Form.Item>
      </div>
      <Form.Item
        name={["delegation_card", "when_to_use"]}
        label="适用场景（When to use）"
        extra="说明触发主控路由的典型业务场景与关键词。"
      >
        <Input.TextArea rows={2} maxLength={512} showCount placeholder="例如：涉及财务报销政策核对、发票合规审核或预算汇总时优先委派" />
      </Form.Item>
      <Form.Item
        name={["delegation_card", "non_goals"]}
        label="负面边界（Non-goals）"
        extra="明确不适合交给该智能体处理的职责边界。"
      >
        <Input.TextArea rows={2} maxLength={512} showCount placeholder="例如：不处理通用文案润色或非财务类系统代码开发" />
      </Form.Item>
      <Form.Item
        name={["delegation_card", "input_hint"]}
        label="输入要求提示（Input hint）"
        extra="指导主控编写委派简报时应提供的关键上下文信息。"
      >
        <Input.TextArea rows={2} maxLength={512} showCount placeholder="例如：需写明涉及的费用类型、金额区间与对应制度文件名称" />
      </Form.Item>
      <Form.Item
        name={["delegation_card", "output_contract"]}
        label="输出契约（Output contract）"
        extra="约定子代理向主控返回结果的格式与必备字段。"
      >
        <Input.TextArea rows={2} maxLength={512} showCount placeholder="例如：输出结论摘要、命中条款引用与待确认项清单" />
      </Form.Item>
      <div className="agent-form-pair">
        <Form.Item
          name={["delegation_card", "max_model_calls_override"]}
          label="子代理模型调用上限覆盖"
          extra="留空沿用智能体默认上限（1–100）。"
        >
          <InputNumber min={1} max={100} precision={0} className="agent-number-input" placeholder="留空不覆盖" />
        </Form.Item>
        <Form.Item
          name={["delegation_card", "max_tool_calls_override"]}
          label="子代理工具调用上限覆盖"
          extra="留空沿用智能体默认上限（1–100）。"
        >
          <InputNumber min={1} max={100} precision={0} className="agent-number-input" placeholder="留空不覆盖" />
        </Form.Item>
      </div>
    </StudioSectionPanel>

    <StudioSectionPanel name="runtime" current={section}>
          <p>保存后仅影响新提交的任务，当前运行使用提交时的参数。每次模型与工具调用独立计时，整轮不设总时限。单次工具取当前填写值与对应部署时限的较小值：MCP {limits.mcp_call_timeout_seconds} 秒、脚本 {limits.script_execution_timeout_seconds} 秒。供应商请求超时独立生效；每次执行最多 {limits.recursion_limit} 个图步骤。</p>
          <div className="agent-form-pair">
            <Form.Item name="model_timeout_seconds" label="单次模型超时（秒）" extra="留空不设置平台单次调用倒计时，使用供应商连接的请求超时及上游限制；填写时包含思考、正文和工具参数生成，历史摘要也使用此值。"><InputNumber placeholder="留空跟随供应商" min={1} max={limits?.max_model_timeout_seconds} precision={0} className="agent-number-input" /></Form.Item>
            <Form.Item name="tool_timeout_seconds" label="单次工具超时（秒）" extra="必填；MCP 和脚本还受各自部署时限约束，仅调大此值可能仍会提前超时。" rules={[{ required: true }]}><InputNumber min={1} max={limits?.max_tool_timeout_seconds} precision={0} className="agent-number-input" /></Form.Item>
          </div>
          <div className="agent-form-pair">
            <Form.Item name="max_model_calls" label="模型调用上限" extra="留空不设本轮次数上限；历史摘要、连接重试和内部纠正回合也计数。"><InputNumber min={1} max={100} precision={0} className="agent-number-input" /></Form.Item>
            <Form.Item name="max_tool_calls" label="工具调用上限" extra="留空不设本轮次数上限；Skill 文件读取与失败调用也计数。"><InputNumber min={1} max={100} precision={0} className="agent-number-input" /></Form.Item>
          </div>
          <Form.Item name="max_total_tokens" label="每轮总 Token 上限" extra="留空不设本轮累计上限；填写后累计每次请求的输入和输出，反复发送的历史也计入。依赖供应商用量报告，单次请求可能越过剩余额度。"><InputNumber min={1} max={10000000} precision={0} className="agent-number-input" /></Form.Item>
    </StudioSectionPanel>
  </>;
}
