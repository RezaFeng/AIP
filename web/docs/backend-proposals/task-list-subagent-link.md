# 提案：任务清单项支持关联子代理线程 ID，支持从任务清单直达子代理对话

> 状态：已提交 [ExileLine/y-point#69](https://github.com/ExileLine/y-point/issues/69)
> 提出方：南枢前端（nashu-aip）。基线：y-point `72d9625`。

## 1. 业务场景

在多智能体编排对话中，主控助手会同时维护两类面向用户的运行期视图：

1. **主控任务清单（`task_list`）**：固定展示在对话输入框上方，列出本轮复杂任务的拆解步骤与进度（已完成 / 进行中 / 失败 / 待处理）。
2. **委派子代理线程（`/api/v2/sessions/{id}/subagents`）**：用户在侧边抽屉中查看所有协作成员，点击任意成员可打开独立标签页查看执行过程、处理工具审批或直接补充上下文。

业务人员在主对话页查看任务清单时，经常希望**直接点击任务清单中由某位子代理负责的步骤，一键跳转到该子代理的独立对话标签页**（查看其详细进展、处理挂起的审批或补充上下文），而无需再切去侧边列表里人肉对照查找。

## 2. 现状限制与代码位置

当前 `task_list` 与 `subagents` 在数据结构上完全独立，缺少显式关联字段：

1. `app/schemas/task_list.py`：
   - `TaskListItemIn`（第 39–55 行）与 `TaskListItemOut`（第 68–71 行）仅包含 `id`、`title`、`status` 三个字段；
   - `normalize_task_list`（第 84–127 行）、`prepare_inherited_task_list`（第 163–202 行）与 `reconcile_task_list_for_terminal_state`（第 205–236 行）均只保留这三个字段。
2. `app/services/tools/builtin/task_list.py`：
   - `update_task_list`（第 75–96 行）未提供将任务步骤与子代理线程绑定的参数与提示约束。
3. `app/services/sessions/delegation.py`：
   - `delegate_to_agent` 派发子代理后会生成 `thread_id` 与 `run_id`，但当前不支持携带 `task_item_id` 将派发结果自动关联到主控 `task_list` 的对应步骤。
4. `app/schemas/agent_session.py` / `app/services/sessions/protocol.py`：
   - `SessionMessageOut` 与 `RunOut` 分别下发 `task_list` 和 `subagents`，但任务项缺少 `subagent_thread_id`，前端只能做脆弱的文本名称匹配，在临时子代理、任务标题改写或同角色多任务并发场景下无法保证一一对应。

## 3. 建议的接口与数据结构

### 3.1 `TaskListItemIn` / `TaskListItemOut` 增加可选关联字段

```python
class TaskListItemIn(BaseModel):
    model_config = ConfigDict(str_strip_whitespace=True)

    id: str | None = Field(default=None, max_length=MAX_TASK_ID_LENGTH)
    title: str = Field(..., min_length=1, max_length=MAX_TASK_TITLE_LENGTH)
    status: TaskItemStatus
    subagent_thread_id: str | None = Field(
        default=None,
        max_length=64,
        description="可选：执行该步骤的子代理线程 ID（须归属当前会话）",
    )
    subagent_name: str | None = Field(
        default=None,
        max_length=128,
        description="可选：执行该步骤的子代理展示名",
    )


class TaskListItemOut(BaseModel):
    id: str
    title: str
    status: TaskItemStatus
    subagent_thread_id: str | None = Field(default=None, description="关联的子代理线程 ID")
    subagent_name: str | None = Field(default=None, description="关联的子代理展示名")
```

- `normalize_task_list`、`prepare_inherited_task_list`、`reconcile_task_list_for_terminal_state` 均原样透传 `subagent_thread_id` 与 `subagent_name`（缺省时不强制填充）。

### 3.2 `delegate_to_agent` 支持可选 `task_item_id` 自动回写（推荐）

- 在 `delegate_to_agent` 的单个委派任务结构中增加可选字段 `task_item_id: str | None = None`。
- 当主控派发子代理时传入 `task_item_id` 且主运行当前 `task_list` 中存在对应 `id` 的任务项时，由服务端自动将该子代理的 `thread_id` 与展示名回写到该任务项并推送一次 `y-point.tasks` 快照。
- 这样既避免完全依赖大模型手动搬运 UUID（降低幻觉/拼写错误），又能保证派发即关联、前端实时可点击。

## 4. 兼容与安全考虑

- **向后兼容**：新增字段均可选且默认 `None`，历史数据库快照、老版本前端与不使用子代理的普通对话不受任何影响。
- **跨会话与越权防护**：当模型通过 `update_task_list` 显式传入 `subagent_thread_id` 时，服务端须校验该 `thread_id` 属于当前 `session_id`、当前 `owner_id` 且满足 `can_access_run_agent` 权限要求；校验不通过或线程不存在时，自动忽略该关联字段（置 `None`）并记录告警，不中断主控运行，避免泄露其他会话或无权访问的智能体信息。
- **展示名权威化**：当 `subagent_thread_id` 校验通过且 `subagent_name` 为空时，可由服务端按子代理线程的 `display_name` / `agent_name` 补齐，减少前端二次查表成本。
