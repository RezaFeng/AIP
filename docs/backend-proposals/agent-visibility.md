# 提案：智能体（Agent）可见范围与技能、Tool 对齐（仅自己 / 公开），并支持按单位授权

> 状态：已提交为 issue：https://github.com/ExileLine/y-point/issues/5
> 提出方：南枢前端（nashu-aip）第 7 步“AI员工”开发中发现。y-point 版本 `cf5b501`（2026-11-20 确认上游无更新）。

## 1. 业务场景

南枢平台中，技能、连接器（MCP Tool）、AI员工都是用户可沉淀、可共享的资源，用户希望三者的共享方式一致：

- 创建者设置**可见范围**：仅自己 / 公开；
- 公开时可进一步**按单位授权**（如只对“广州供电局”“生产技术部”开放），留空表示对全部单位公开；
- 其他用户在“共享资源”中看到所有对自己可见的资源，并能看到发布者姓名与部门。

## 2. 现状限制

| 资源      | 可见范围                                                                 | 单位授权 |
| --------- | ------------------------------------------------------------------------ | -------- |
| Skill     | `visibility` = private / public（`app/models/skill.py:27`）              | 无       |
| User Tool | `visibility` = private / public                                          | 无       |
| Agent     | **无 `visibility`**，只能逐个授权指定用户（`app/models/agent_share.py`） | 无       |

- Agent 的使用权限只来自所有者或 `AgentShare` 中的指定用户（`app/services/agent_access.py:15-24`）；共享需要按用户名逐个搜索（`GET /agents/share-targets`，至少 2 个字符）再逐个授权（`POST /agents/{id}/shares`）。在几千人的单位内无法用于“全员可用”或“本部门可用”。
- `GET /agents/shared` 只返回显式授权给当前用户的智能体；`SharedAgentOut` 只有 `owner_id`，没有发布者姓名、部门（`app/api/v1/agents.py:83-97`）。
- 三类资源都没有单位（组织）维度的授权，平台目前也没有可供普通用户读取的单位目录。

前端现状：AI员工抽屉中“可见范围（仅自己 / 公开）”“单位授权”为“暂未开放”的只读占位，未使用指定用户共享接口。

## 3. 建议

### 3.1 Agent 增加可见范围

- `AgentConfig` 增加 `visibility: "private" | "public"`，默认 `private`；`AgentCreateIn` / `AgentUpdateIn` / `AgentOut` 同步增加。
- `can_use_agent`：所有者、`visibility=public` 且启用、或命中单位授权的用户可使用。
- `GET /agents/shared`（或新增 `GET /agents/public`）返回对当前用户可见的他人智能体，`SharedAgentOut` 增加 `visibility`、发布者 `owner_name`、`owner_department`。
- 现有 `AgentShare` 指定用户授权可保留为兼容能力，或在提供单位授权后迁移。

### 3.2 三类资源统一的单位授权

- 新增资源授权表，例如 `resource_grant(resource_type, resource_id, org_unit_id)`，`resource_type ∈ {skill, tool, agent}`；公开且无授权记录 = 对全部单位公开。
- 创建 / 更新接口增加 `org_unit_ids: list[int] | null`（仅 `visibility=public` 时有效）。
- 提供登录用户可读的单位目录接口（树形，仅返回名称与层级），供选择器使用。

## 4. 兼容与安全

- 新字段默认 `private`、无授权，旧数据行为不变。
- 公开 Agent 时，其关联的技能、Tool 对使用者也必须可用：建议沿用现有 `selected_skills` / `selected_tools` 的权限校验，在运行创建时按使用者身份校验，不可用时返回明确错误；或在公开时要求关联资源同为公开。
- 公开的 Agent 只暴露展示信息（与 `SharedAgentOut` 一致），不暴露系统指令与关联配置。
- 撤销公开或收窄单位授权时，参照 `revoke_agent_share` 取消受影响用户的未结束运行。
