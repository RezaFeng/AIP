# 提案：支持在对话运行中按需显式选择技能与连接器

> 状态：方案说明，待讨论。已提交为 issue：https://github.com/ExileLine/y-point/issues/7
> 提出方：南枢前端（nashu-aip）对话输入框能力菜单改造过程中发现的接口限制。

## 1. 业务场景

南枢的对话输入框提供 `+` 能力菜单，其中包含 **技能** 与 **连接器** 入口。用户期望的实际交互为：

1. 在新建对话或追问前，通过 `+ → 技能 / 连接器` 按需勾选本轮（或本对话）希望启用的技能与连接器；未勾选前处于默认可选状态，而非“被动激活”。
2. 用户勾选后，在对话框底部或工具条中以显式标签展示当前选中的技能与连接器（支持取消移除）。
3. 典型场景包括：
   - 在私有“南枢助手（通用）”对话中按需挂载个人或共享技能、连接器完成临时任务，而不必为此专门新建一个 AI员工。
   - 在专岗 AI员工对话中，仅启用本次提问所需的技能/连接器子集，减少无关上下文与工具干扰。

## 2. 现状与限制

目前技能与连接器仅能静态绑定在 Agent 配置中，运行提交链路不支持按对话/按轮次显式传参：

1. **`forwardedProps` 白名单限制**：`app/api/v1/ag_ui.py:142-151` 仅允许 `model_id`、`expected_session_version`、`artifact_ids`、`context_artifact_ids`、`publish_answer_artifact`、`require_mcp_approval`，传入其他字段会直接返回 409（「forwardedProps 仅接受预期模型、会话版本、附件、回答导出和 MCP 审批收紧选项」）。
2. **Schema 缺少选择字段**：`app/schemas/agent_session.py:29-35` 的 `SessionUpdateIn` 仅支持 `title`、`archived`、`model_id`；`SessionRunCreateIn`（`:85-105`）不支持技能或连接器选择参数。
3. **Run 创建固定读取 Agent 绑定**：`app/api/v1/agent_sessions.py:495-497` 在创建 Run 时固定调用 `snapshot_run_skills(db, run.id, agent_id, owner_id)` 与 `snapshot_run_tools(db, run.id, agent_id, owner_id)`，无法按本轮或本会话覆盖或筛选所选能力。

## 3. 建议接口与数据结构

### 3.1 提交参数扩展（`SessionRunCreateIn` 与 AG-UI `forwardedProps`）

在 `SessionRunCreateIn` 及 `forwardedProps` 中增加两个可选字段：

```json
{
  "skill_ids": [6, 9],
  "mcp_connection_ids": [1, 6]
}
```

- **缺省（`None` / 不传）**：保持现有行为不变，按 Agent 静态配置创建 `RunSkill` 与 `RunTool` 快照。
- **显式传入数组（含空数组 `[]`）**：仅在本轮 Run 中启用所选技能与连接器下的已发布工具（固定到本次 `RunSkill` / `RunTool` 快照，版本锁定与审批策略沿用既有规则）。

> 若希望同时支持会话级默认偏好，也可评估是否在 `SessionUpdateIn` 中补充可选覆盖配置；对前端当前交互而言，按轮次在 `forwardedProps` 提交并与消息关联回显即可覆盖绝大多数场景。

### 3.2 权限与依赖边界

- **用户自有 Agent（含南枢助手）**：允许从当前用户有权使用的已启用技能与连接目录（`/mcp-connections/catalog`）中选择。
- **共享给当前用户的他人 Agent**：为防止借用他人 Prompt 或私有上下文调用未授权能力，建议仅允许在**该 Agent 已绑定能力的子集**内筛选（或不允许超出 Agent 原有绑定），并在 `capabilities` 接口中明确返回可用范围与限制。
- **依赖与审批一致性**：沿用 `check_agent_dependencies` / `snapshot_skill_scripts` 对技能所需工具与可调用状态的校验；连接器工具继续遵循所有者审批策略及 `require_mcp_approval`。

### 3.3 能力声明与历史回显

1. 在 `GET /agents/{agent_id}/ag-ui/capabilities` 的 `custom.yPoint` 中增加字段声明（如 `"capabilitySelection": true`），便于前端按能力声明渐进启用勾选 UI。
2. 在 `SessionMessageOut` / `RunOut` 中可附带本轮显式选用的 `skill_ids` 与 `mcp_connection_ids`（或摘要名称），方便重新生成、编辑重发及刷新页面后恢复显示。

## 4. 兼容与安全

- 新增字段均为可选且默认 `None`，不影响既有不传参客户端或普通 AG-UI 客户端。
- 严格校验 `skill_ids`、`mcp_connection_ids` 的访问权限与启用状态（禁止越权或引用已停用/未发布资源）。
- 对话内取消/调整能力选择仅作用于新发起的 Run，不篡改已完成轮次的历史快照与审计记录。

## 5. 南枢前端当前处理

在 y-point 支持前，南枢前端在 `+ → 技能 / 连接器` 子菜单中保持只读展示当前 AI员工已配置的能力，并明确标注“按对话勾选暂未开放”，待后端支持后接入显式勾选与对话框选中标签展示。
