# 单人项目工作区（Projects）

[文档总览](README.md) · [项目首页](../README.md)

单人项目工作区（**Project**）为个人长期主题提供统一上下文容器，将项目规范指令（Markdown）、共享参考文件、默认首选 Agent / Model、归属会话与项目内自动化任务聚合在同一工作区内；未归属任何项目的会话与自动化保持在**默认工作区（Default Workspace，`project_id=None`）**中，与各项目相互隔离。

## 1. 模块边界

- `app/models/project.py`：持久化 `yp_project` 与 `yp_project_file` 表（仅 `app/services/projects/` 与 `app/models/` 可访问）。
- `app/services/projects/service.py`：项目 CRUD、If-Match 乐观锁（`ETag`）、置顶与最近活跃排序、零 N+1 聚合统计、归档/删除事件监听注册表（`register_project_archive_listener`、`register_project_delete_listener`、`register_project_counts_provider`）以及被删 Agent 清理（`clear_deleted_agent_from_projects`）。
- `app/services/projects/files.py`：项目共享参考文件绑定、直传（`/files/upload`）、移除、25 文件上限与沙箱总字节上限校验，以及跨项目引用感知的保留期锁定与释放。
- `app/services/projects/tool_source.py`：`ProjectToolSource` 内置插件，仅向项目内交互式主运行开放 `update_project_instructions`（`append` / `replace`）与 `pin_project_file` 两个写工具（默认工作区、子代理、自动化运行与协作空间运行均不挂载），写操作一律走人工审批确认（`requires_approval=True`）并生成受控审批预览卡片。
- `app/services/projects/hooks.py`：`register_project_plugins()` 幂等注册全部跨域扩展钩子（Agent 删除监听、项目作用域文件提供方、`RunContextProvider` 渐进式文件索引、`ProjectToolSource` 与审批预览提供方），由 API 与 Worker 启动生命周期对称挂载。
- `app/api/v2/projects.py` 与 `app/schemas/project.py`：纯 `GET` / `POST` 薄路由与强类型契约。

## 2. 共享上下文与运行期注入

- **项目规范指令**：创建运行（`create_run`）时将项目当前的 `instructions` 冻结到 `AgentRun.project_instructions`，由 `build_system_prompt` 以 `<project_instructions>` 区块注入系统提示词；子代理运行自动继承父运行的 `project_id` 与冻结的 `project_instructions`。
- **共享参考文件**：支持绑定用户已上传文件或运行生成的正式交付物，或经 `POST /api/v2/projects/{project_id}/files/upload` 直传并绑定；每个项目最多 25 个共享文件。绑定时调用 `pin_artifacts_retention` 清除 `expires_at` 防止被定期清理回收，移除或删除项目且无其他活跃项目引用时通过 `release_artifacts_retention` 恢复默认 TTL。
- **沙箱挂载与渐进式披露**：运行期 `resolve_sandbox_input_artifacts` 将项目共享文件与会话自有文件合并挂载至只读 `/input/` 目录；`RunContextProvider` 仅在项目存在有效共享文件时注入轻量目录索引，引导模型按需读取，不一次性全量展开。

## 3. 会话与自动化联动

- **默认首选配置继承**：在项目内新建会话（`POST /api/v2/sessions`）或自动化（`POST /api/v2/automations`）时，若未显式指定 `agent_id` / `model_id`，自动继承项目的 `default_agent_id` 与 `default_model_id`。当专职 Agent 被软删除时，`AgentDeletedListener` 自动清空各项目对其的默认绑定。
- **会话归属与迁移**：`GET /api/v2/sessions` 支持按 `project_id` 筛选或传 `unassigned=true` 仅看默认工作区；支持将会话移入项目或迁回默认工作区（`project_id=null`）；步骤级分叉自动继承源会话的 `project_id`。
- **自动化作用域隔离与级联**：自动化支持绑定 `project_id`（与 `space_id` 互斥，同时传入返回 `422`）；交互式对话中的 `AutomationToolSource` 创建自动化时默认继承当前 `run.project_id`（可通过 `use_default_workspace=true` 显式建在默认工作区）；自动化派发创建的隐藏会话归属该项目，用户追问后自动在项目内取消隐藏。
- **归档与软删除级联**：归档项目自动暂停其下活跃自动化（原因 `project_archived`）；删除项目默认将会话移回默认工作区（`delete_sessions=false`），传入 `delete_sessions=true` 时同步软删除工作区下会话，同时自动暂停并解绑关联自动化（原因 `project_deleted`）。
