# Workflow

[文档总览](README.md) · [工作区对话](ag-ui.md#工作区指定-agent-对话) · [运行与追踪](runs-and-sessions.md#执行历史与-execution-trace)

Workflow HTTP 接口与请求 Schema 以 [app/api/v1/workflows.py](../app/api/v1/workflows.py) 和 [app/models/workflow.py](../app/models/workflow.py) 为唯一真相源，串行派发编排位于 [app/services/workspace/orchestrator.py](../app/services/workspace/orchestrator.py)。

## 创建、发布与运行边界

- **草稿与发布快照隔离**：草稿编辑按 `expected_version` 做乐观并发校验（冲突返回 HTTP 409）。发布时复核所有步骤 Agent 的当前权限、启用状态与默认模型可用性，并将名称、步骤顺序、Agent ID 与指令固化为发布快照；后续编辑草稿或重新发布不会改写已经启动的运行轮次。
- **幂等串行派发**：执行指定发布版本时在单事务内创建独立工作区线程、记录顺序依赖（`workspace_step` / `workspace_predecessor_id`）并批量生成各步 `AgentRun`。重复提交同一 `request_id` 与相同载荷返回原线程；复用 `request_id` 但变更内容或请求过期发布版本返回 HTTP 409。
- **权限与开关**：每位用户仅能读写本人 Workflow（非所有者按 404 处理）；执行时仍实时复核步骤 Agent 授权与模型状态。当 `WORKSPACE_CHAT_DISPATCH_ENABLED=False` 时，新派发返回 HTTP 503。
- **验证入口**：回归测试见 [tests/test_workflow_observability.py](../tests/test_workflow_observability.py)，通用验证见 [数据库与测试](testing.md)。
