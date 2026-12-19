# 架构与核心业务

[文档总览](README.md) · [部署拓扑](../README.md#系统架构) · [架构测试](../tests/test_architecture_imports.py)

Y-Point 的 API 和 Worker 独立运行。外部前端 `nashu-aip` 和其他客户端通过 `/api/v2` 提交请求、订阅事件。数据库保存运行状态和恢复所需的检查点，S3 保存文件内容。

## 核心业务闭环

1. **接收请求**　[FastAPI 入口](../app/main.py) 与 [Worker 入口](../app/worker.py) 均通过 [统一插件装配](../app/composition.py) 按固定顺序幂等注册共享域插件（彻底消除模块导入期隐式 `register_*` 副作用），隔离角色专属生命周期钩子，并在 `api` / `worker` 启动装配完成后经 [单一真相源注册表](../app/core/registry.py) 自动冻结全仓插件注册表（`freeze_plugin_registries` 拦截启动后动态修改，`test` 角色与受控夹具支持解冻打桩）。`app/api/v2/` 负责 HTTP 契约、鉴权和响应，业务决策交给领域服务。
2. **创建运行**　[运行生命周期](../app/services/runtime/lifecycle.py) 在域事务内持久化业务事实并通过事务作用域 `PostCommitSignals` 暂存唤醒/流/黑板通知（回滚即清空，丢失可由数据库恢复）。API 可以直接返回运行信息，也可以保持 SSE 连接。
3. **认领与执行**　[Worker 入口](../app/worker.py) 启动独立隔离命名空间的执行器（按实例写入健康与就绪标记，排空时立即撤销就绪并保持存活）。Worker 通过数据库租约认领任务，装配模型、上下文与工具，再由 [Runtime 执行器](../app/services/runtime/execution.py) 驱动纯推理 [Harness](../app/services/harness/driver.py) 推进 `Agent.iter()`。
4. **保存与恢复**　每步新增的不可变消息按 `(tenant_id, thread_id, chunk_seq)` 增量写入 `yp_thread_message_chunk`，`RunStepSnapshot` 通过 `message_refs_json` 引用分块，消除长程运行 $O(N^2)$ 写放大；终态运行超期中间快照由 Worker 按 `(sort_ts, id)` 持久游标推进冷热分层 GC（锁外归档、短事务与分叉统一锁序复核后删除）。需要人工确认、定时休眠（`timer`）、外部信号（`external_event`）或语义停滞确认（`stagnation_alert`）时保存 `RunInterrupt` 并释放执行槽位。
5. **交付结果**　高频流式增量推入流缓冲（Redis Stream / 本地环形缓冲），结构边界一次性折叠落盘并按纯状态机回放严格连续帧号（先订阅后读高水位去重、父子游标独立、慢消费有界断连），客户端通过 [事件流](../app/services/runtime/streaming/) 接收模型输出和细粒度执行阶段变化。正式文件由产物服务发布，项目或空间按作用域归档并自动生成语义变更摘要。

提交、重连、取消与分叉的客户端操作见 [Run、会话与实时恢复](runs-and-sessions.md)。

## 后端模块与数据边界

`app/core/` 管理配置、枚举与基础设施。`app/models/` 定义持久化对象，`app/schemas/` 定义传输结构。服务位于 `app/services/`，下表按问题列出入口。

| 服务域 | 先查这里 | 职责 |
| --- | --- | --- |
| [auth](../app/services/auth/) | 登录失败、授权与审批 | 身份、资源授权、能力委托、统一策略决策与审批（零跨服务依赖） |
| [agents](../app/services/agents/) | 助手配置、能力绑定 | 个人主控和专职 Agent 的配置与可见性 |
| [providers](../app/services/providers/) | 模型请求失败、限流 | 供应商连接、模型目录、三车道 QoS 自适应背压与分项 Token 用量 |
| [sessions](../app/services/sessions/) | 历史、委派、黑板、收件箱、转交 | 会话、反应式收件箱、协作黑板（`blackboard.py`）、有界多级监督树委派/批处理（`delegation.py`/`subagent_tools.py`，默认安全隔离工作区、`INTERRUPTED` 释放槽位防死锁）与跨会话工作区任务编排（`workspace_tasks.py`） |
| [runtime](../app/services/runtime/) | 排队、审批、休眠、恢复、重连 | 唯一运行内核：契约、Attempt CAS、生命周期、监督、步骤提交、恢复决策、终态提交、中断与流式回放 |
| [worker](../app/services/worker/) | 任务未执行、进程退出 | 调度器（`scheduler.py`）、准入队列与租约（`admission.py`）、执行器、心跳监控与维护 GC |
| [harness](../app/services/harness/) | 模型上下文、停滞、推理决策 | 纯推理内核（5 文件，零 DB/ORM）：提示词、状态编解码、L0-L5 上下文构建、决策策略与 SDK 适配驱动 |
| [tools](../app/services/tools/) | 工具暴露、副作用台账、调用结果 | 工具定义、绑定解析、外部副作用台账与受控调用（`invocation.py`）、内置执行源与 `builtin/` |
| [mcp](../app/services/mcp/) | 远端工具、授权 | 连接、用户绑定和读写策略 |
| [sandbox](../app/services/sandbox/) | 代码执行、工作区恢复 | 计算契约、挂载计划、持久化存储、工作区、生命周期与受保护 `backends/` |
| [skills](../app/services/skills/) | 技能发布和加载 | 不可变包、版本与挂载 |
| [artifacts](../app/services/artifacts/) | 附件、下载与交付物 | 访问控制、内容提取与私有对象存储 |
| [projects](../app/services/projects/) | 个人项目 | 跨会话动态黑板、文件版本摘要与任务联动 |
| [spaces](../app/services/spaces/) | 群消息、话题、成员权限 | 持久化异步路由执行（`router.py`/`routing_executor.py`）、$O(1)$ 动态黑板（`blackboard.py`）、群助手和群文件 |
| [automations](../app/services/automations/) | 定时或 Webhook 未触发 | 调度、派发、无人值守审批与收件箱 |
| [memory](../app/services/memory/) | 记忆召回、提炼、审核、遗忘 | 多租户五维长期记忆（`store_pg.py`/`policy.py`/`recall.py`/`jobs.py`）、可拔插原生 PG `vector` HNSW+GIN 双路 RRF 检索与出站副本注入 |

领域服务不得反向导入 API。运行核心通过 [contracts](../app/services/runtime/contracts.py) 接收领域扩展，例如 [空间钩子](../app/services/spaces/hooks.py) 提供访问策略、上下文和完成后的归档；所有域注册表统一托管在 [app/core/registry.py](../app/core/registry.py)，在 [统一插件装配](../app/composition.py) 完成 `api` / `worker` 装配后自动冻结，启动后任何未授权动态增删均立即抛 `RuntimeError`。模块白名单、禁止导入方向及依赖环检查由 [架构测试](../tests/test_architecture_imports.py) 维护。

> **架构演进与守卫更新记录（第十三章物理目录对齐）**：按 [codex 重构建议](codex重构建议.md) 第十三章完成全仓服务物理目录重整（统一入口收敛至 `app/composition.py`、`app/services/runtime/` 收口唯一运行内核、`app/services/harness/` 纯推理 5 文件零 DB/ORM、`app/services/auth/` 零跨服务依赖、`app/core/registry.py` 单源注册表自动冻结，且所有 `__init__.py` 保持空白零旧壳重导出），并经人类明确授权同步更新 [tests/test_architecture_imports.py](../tests/test_architecture_imports.py) 的域清单、无环 DAG 及启动后全量注册表冻结守卫。

## 核心对象与数据关系

- **会话和运行**　`AgentSession` 承载多轮历史。`thread_id` 界定执行顺序。主运行和子运行按父子关系追踪，转交使用 `handoff_from_run_id` 记录来源。
- **个人与共享范围**　[项目](projects.md) 在同一用户的会话间共享资料。[空间](spaces.md) 按成员授权共享时间线，每个话题拥有独立会话。自动化专属会话与人工话题隔离。
- **事务与存储**　生产使用 PostgreSQL，本地开发与测试可用 SQLite。迁移入口见 [数据库迁移与测试](testing.md)。运行步骤、决议与会话检查点同库提交。[附件和交付物](artifacts.md)、技能包与沙箱休眠快照使用 S3 对象存储。
- **通知与遥测**　多实例 SSE 通过 Redis 共享唤醒通知，单进程可用内存总线。可选 OTLP 追踪用于排查执行过程，运行恢复依赖数据库检查点。选型见 [ADR-0003](adr/0003-observability-and-replay.md)。
- **模型客户端与记忆投影**　[供应商网关](../app/services/providers/gateway.py) 与客户端池按传输配置和供应商版本引用计数借用底层连接，普通变更排空在途流后关闭，密钥撤销立即中止受影响调用；[记忆服务](../app/services/memory/jobs.py) 以源记录驱动分块对账修复向量投影并做条件回写，在线召回仅记录有界修复提示。
- **鉴权后 SQL 分页**　Agent 与 Skill 目录列表在 SQL 层统一完成多租户/多授权去重、草稿与发布版本选择、计数与稳定排序，仅对当前页批量装配详情。

## 升级链、故障处置与回滚兼容矩阵

### 迁移升级链与可执行校验

真实升级链由 `migrations/versions/001_initial.py` 顺序推进至 `migrations/versions/019_webhook_payload_digest_and_root_budget.py`，结构、RLS 与往返升降级由可执行门禁持续验证，不依赖手工计数：

- `uv run alembic heads` / `uv run alembic check`
- `uv run pytest -q tests/db/test_migration_upgrades_and_pg_rls.py`
- `uv run pytest -q tests/test_architecture_imports.py`
- `docker/preflight.py`（通过 `YPOINT_SERVICE_ROLE=migrate|api|worker` 校验数据库最小权限与非 `SUPERUSER`/`BYPASSRLS` 约束）

### 故障处置顺序

1. **止损隔离**：若出现重复执行、越权可见、凭证泄漏或恢复点异常，先暂停对应自动化派发或清理任务，撤销受损 Worker 就绪态（发送 `SIGTERM` 进入排空，或撤销密钥触发客户端池主动中止），避免强杀破坏在途租约与现场证据。
2. **保留证据**：采集数据库运行状态、心跳/租约表、事件序列与 S3 归档对象元数据，确认受影响租户与 Run 范围。
3. **验证并回退**：优先按阶段边界回退至最后兼容版本，回退顺序遵循“先缩容排空 Worker，再切回 API/Worker 镜像，保留业务库与工作区卷”，不重新启用已撤销凭证。

### 回滚兼容矩阵与单向历史读取退出判据

| 能力域 | 升级/回滚策略 | 保留的单向历史读取及退出存量查询 |
| --- | --- | --- |
| 自动化派发槽位 | 新写一律使用规范 `v1:` 摘要槽位与带顶层类型信封的完整载荷摘要（`json:<type>:` / `raw:`）；升级窗口内保留有界单向旧槽位兼容读取（`LEGACY_SLOT_COMPAT_ENABLED = True`），覆盖 `manual:`、`webhook:` 与真实历史定时前缀 `sched:`，并持久化兼容窗口起点时间戳（全局系统 `AuditEvent` `resource_id = 'automation_legacy_slot_v1'`） | 由 `ensure_legacy_slot_compat_window_start`、`check_legacy_slot_compat_exit_gate` / `assert_legacy_slot_compat_exit_ready` 与 `prune_automation_dispatches` 持续巡检；退出判据：`SELECT count(*) FROM yp_automation_dispatch WHERE is_deleted = 0 AND slot_key NOT LIKE 'v1:%'` 为 0 且距真实兼容窗口起点已满 `dispatch_retention_days` 保留窗口后方可关闭兼容层 |
| 跨会话工作区任务投递 | 新派发一律写入 `AgentRun.delivery_target_session_id` 并在初始状态事件持久化 `origin_cancel_epoch`（不再写入 `ws_task_notify:` 前缀）；升级窗口内 `on_workspace_task_run_state_changed` 保留有界单向旧格式兼容读取（`LEGACY_WORKSPACE_TASK_DELIVERY_COMPAT_ENABLED = True`），校验 UUID、租户与空间/项目归属并以 `run.cancel_epoch` 幂等投递 | 由 `count_legacy_workspace_task_deliveries(db)` 持续巡检；退出判据：`SELECT count(*) FROM yp_agent_run WHERE is_deleted = 0 AND parent_run_id IS NULL AND delivery_target_session_id IS NULL AND request_key LIKE 'ws_task_notify:%' AND state NOT IN ('completed','failed','cancelled','timed_out')` 归零后方可关闭旧格式兼容读取 |
| 运行步骤游标与快照 | 新写一律写入 `message_refs_json` 与 `state_json.cursor`，回收按 `(sort_ts, id)` 游标推进 | `decode_step_cursor` 与快照读取保留单向历史读取；退出判据：`SELECT count(*) FROM yp_run_step_snapshot WHERE state_json->>'cursor' IS NULL OR (messages_json IS NOT NULL AND messages_json <> '')` 为 0 |
| AG-UI 事件回放 | 新写一律落盘连续 `ag_ui_seq` | `replay_ag_ui_frames` 保留 `ag_ui_seq IS NULL` 单向历史读取；退出判据：`SELECT count(*) FROM yp_agent_run_event WHERE ag_ui_seq IS NULL` 为 0 |
| 沙箱工作区迁移 | 持久化工作区卷按代次与节点亲和激活，孤儿对账按控制面账本回收 | `SandboxSessionManager` 保留旧 S3 休眠快照一次性迁入持久卷；退出判据：`SELECT count(*) FROM yp_sandbox_lease WHERE snapshot_storage_key IS NOT NULL AND workspace_node_id IS NOT NULL` 为 0 |
| Worker 隔离目录与探针 | 先单副本验证，再扩容；回退先缩至单副本排空，保留共享 `skill-cache` 与 `workspace-volumes` | `read_worker_health_marker` 兼容单行旧 UUID 健康文本，待全量副本重启为 JSON 标记后可移除 |
