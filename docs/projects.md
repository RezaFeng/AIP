# 单人项目工作区（Projects）

[文档总览](README.md) · [项目首页](../README.md)

单人项目工作区（**Project**）为个人长期主题提供统一上下文容器，将项目规范指令（Markdown）、跨会话派生共享黑板（`project_blackboard`）、版本化共享参考文件与交付物、默认首选 Agent / Model、归属会话与项目内自动化任务聚合在同一工作区内；未归属任何项目的会话与自动化保持在**默认工作区（Default Workspace，`project_id=None`）**中，与各项目相互隔离。

```mermaid
flowchart TD
    PROJ["单人项目 (loom_project)"] --> INST["冻结 <project_instructions>"]
    PROJ --> FILES["版本化共享文件 (loom_project_file v1..vN)"]
    PROJ --> DEF["默认 Agent / Model 继承"]
    PROJ --> AUTO["项目作用域自动化 (与 space_id 互斥)"]
    PROJ --> MEM["项目记忆范围 (project + project_agent)"]
    INST --> SESS["项目内多会话 (AgentSession)"]
    FILES --> BB["派生共享黑板 (project_blackboard)"]
    FILES --> INPUT["沙箱只读 /input/ 挂载 (max_input_bytes 保护)"]
    SESS --> TASK["台前工作区任务看板 (WorkspaceTaskToolSource)"]
    SESS --> TOOL["ProjectToolSource (写操作人工审批)"]
    BB --> SESS
```

## 1. 模块边界

- `app/models/project.py`：持久化 `loom_project` 与版本化 `loom_project_file`（含 `version_no`、`is_latest`、`source_type`、`producer_agent_id`、`run_id`、`change_summary`、`removed_at`）表（仅 `app/services/projects/` 与 `app/models/` 可访问）。
- `app/services/projects/service.py`：项目 CRUD、If-Match 乐观锁（`ETag`）、置顶与最近活跃排序、零 N+1 聚合统计、归档/删除事件监听注册表（`register_project_archive_listener`、`register_project_delete_listener`、`register_project_counts_provider`）以及被删 Agent 清理（`clear_deleted_agent_from_projects`）。
- `app/services/projects/files.py`：与群文件对齐的同名 `v1..vN` 版本化项目文件管理，覆盖绑定已有就绪 `artifact_ids`、版本链查询（`/files/{file_id}/versions`）、删除（`/files/{file_id}/delete`）、运行交付物自动归档、按 `max_input_bytes` 沙箱挂载预算保护以及跨项目引用感知的保留期锁定与释放。
- `app/services/projects/tool_source.py`：`ProjectToolSource` 内置插件，仅向项目内交互式主运行开放 `update_project_instructions`（`append` / `replace`）与 `pin_project_file` 两个写工具（默认工作区、子代理、自动化运行与协作空间运行均不挂载），写操作一律走人工审批确认（`requires_approval=True`）并生成受控审批预览卡片。
- `app/services/projects/hooks.py`：`register_project_plugins()` 幂等注册全部跨域扩展钩子（Agent 删除监听、项目作用域文件提供方、`RunContextProvider` 渐进式文件索引、运行完成交付物自动归档、`ProjectToolSource` 与审批预览提供方），由 API 与 Worker 启动生命周期对称挂载。
- `app/api/v2/projects.py` 与 `app/schemas/project.py`：纯 `GET` / `POST` 薄路由与强类型契约，包含 `GET /api/v2/projects/{project_id}/files/{file_id}/versions` 与 `POST /api/v2/projects/{project_id}/files/{file_id}/delete`。

## 2. 共享上下文、派生黑板与运行期注入

- **项目规范指令**：创建运行（`create_run`）时将项目当前的 `instructions` 冻结到 `AgentRun.project_instructions`，由 `build_system_prompt` 以 `<project_instructions>` 区块注入系统提示词；子代理运行自动继承父运行的 `project_id` 与冻结的 `project_instructions`。
- **跨会话派生共享黑板与话题任务看板**：[app/services/sessions/blackboard.py](../app/services/sessions/blackboard.py) 为项目内运行动态派生并注入跨会话共享黑板（`project_blackboard`），汇聚同项目各会话的在途/近期进展与带 `change_summary` 的最新文件清单；[app/services/sessions/delegation.py](../app/services/sessions/delegation.py) 与 [app/services/sessions/subagent_tools.py](../app/services/sessions/subagent_tools.py) 向个人主控（Leader Agent）开放与协作空间同构的台前工作区任务看板工具 `WorkspaceTaskToolSource`（`list_workspace_tasks`、`dispatch_workspace_task` 支持 `notify_on_complete` 完成后收件箱反应式唤醒、`update_queued_workspace_task`、`cancel_workspace_task`）。恢复态（`resume=True`）也会增量追加挂起期间新增的项目文件与任务变化，运行完成时自动刷新会话结构化 `topic_digest_json`。
- **版本化共享文件与交付物自动归档**：`loom_project_file` 采用与群文件对齐的同名 `v1..vN`（`is_latest`）版本链模型，支持经预签名直传就绪后调用 `POST /api/v2/projects/{project_id}/files` 批量绑定 `artifact_ids`，以及在项目内运行完成时自动归档正式交付物（未显式传入 `change_summary` 时自动从运行答复首句或文件名/版本生成简洁语义摘要）；通过 `GET /api/v2/projects/{project_id}/files/{file_id}/versions` 查看版本历史，经 `POST /api/v2/projects/{project_id}/files/{file_id}/delete` 移除文件。文件数量不设静态 25 个上限，运行期由 `max_input_bytes` 沙箱挂载预算保护总容量；绑定/归档时调用 `pin_artifacts_retention` 清除 `expires_at` 防止被定期清理回收，移除或删除项目且无其他活跃项目引用时通过 `release_artifacts_retention` 恢复默认 TTL。
- **项目记忆隔离与级联归档**：单人项目会话默认融合读取 `project(P) + project_agent(P, A) + personal(U) + agent(U, A)` 且写入严格留在项目内，可按项目切换 `project_isolated` 阻断个人记忆；项目归档或删除时自动取消项目记忆范围可见性（详见[多租户五维记忆](memory.md)）。
- **沙箱挂载与渐进式披露**：运行期 `resolve_sandbox_input_artifacts` 按 `max_input_bytes` 预算将项目最新有效共享文件与会话自有文件合并挂载至只读 `/input/` 目录；`RunContextProvider` 仅在项目存在有效共享文件时注入轻量目录索引，引导模型按需读取，不一次性全量展开。

## 3. 会话与自动化联动

- **默认首选配置继承**：在项目内新建会话（`POST /api/v2/sessions`）或自动化（`POST /api/v2/automations`）时，若未显式指定 `agent_id` / `model_id`，自动继承项目的 `default_agent_id` 与 `default_model_id`。当专职 Agent 被软删除时，`AgentDeletedListener` 自动清空各项目对其的默认绑定。
- **会话归属与迁移**：`GET /api/v2/sessions` 支持按 `project_id` 筛选或传 `unassigned=true` 仅看默认工作区；支持将会话移入项目或迁回默认工作区（`project_id=null`）；会话原地回退（`POST /api/v2/sessions/{session_id}/rewind`）保留原会话 `project_id` 归属。
- **自动化作用域隔离与级联**：自动化支持绑定 `project_id`（与 `space_id` 互斥，同时传入返回 `422`）；交互式对话中的 `AutomationToolSource` 创建自动化时默认继承当前 `run.project_id`（可通过 `use_default_workspace=true` 显式建在默认工作区）；自动化派发创建的隐藏会话归属该项目，用户追问后自动在项目内取消隐藏。
- **归档与软删除级联**：归档项目自动暂停其下活跃自动化（原因 `project_archived`）；删除项目默认将会话移回默认工作区（`delete_sessions=false`），传入 `delete_sessions=true` 时同步软删除工作区下会话，同时自动暂停并解绑关联自动化（原因 `project_deleted`）。
