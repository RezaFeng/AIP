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

## 权威数值治理矩阵（Numerical Governance Matrix）

所有运行期上下文窗口、压缩比例、根任务累计预算、子代理配额、沙箱算力档位、公平调度与交付物配额均遵循“单一真相源 + 逐层单调收窄 + 缺失 fail-closed”原则；长程状态写入所有权与 v1/v2/v3 退出判据见 [Run、会话与实时恢复 — 长程状态所有权与迁移退出表](runs-and-sessions.md#长程状态所有权与迁移退出表)。

| 参数 / 规则项 | 单位 | 真相源 / 配置项 | 作用域 / 周期 | 默认值 | 覆盖 / 收窄顺序 | 缺失值行为 | 超限处置动作 | 审计 / 观测字段 |
| --- | --- | --- | --- | --- | --- | --- | --- | --- |
| 未知模型上下文窗口基线 | tokens | `app/core/context_budget.py` (`DEFAULT_CONTEXT_WINDOW`)、`RunRuntimeSettings.unknown_model_context_window` (`UNKNOWN_MODEL_CONTEXT_WINDOW`)、`MEMORY_DEFAULT_CONTEXT_WINDOW` | 单模型能力解析 / 单次请求 | `32,768` | `DECLARED`（模型目录声明）> `PROBED`（上游探测）> `STANDARD_CATALOG` > `UNKNOWN_FALLBACK` (`32,768`) | `<=0` 抛 `ValueError`；未声明且未探测时统一回退 `32,768` 且保持 `strict_window=True` | 触发 `CompactionPolicy` 压缩与 `ProportionalContextBudgeter` 动态缩放 | `ResolvedModelCapabilities.source` / `effective_context_window` |
| 协议与命令文本硬上限 | chars | `app/core/context_budget.py` (`MAX_PROTOCOL_INPUT_CHARS` / `MAX_RUN_INPUT_CHARS`)、`Shell(max_output_chars)` | 单条用户输入 / 单次命令输出 | `256,000` | 平台协议常量不可放宽；下游工具输出进一步受 `TOOL_OUTPUT_SPILL_OVER_TOKENS=10,000` 溢出转存约束 | 不可缺失（常量兜底） | 输入创建直接返 `ValueError`/`422`；Shell 输出在协议边界截断并提示分页读取 | `AgentRun.input_text` 长度校验 / `ToolResultDelivery` |
| `CompactionPolicy` 比例与注入区配额 | ratio / tokens | `app/core/context_budget.py` (`CompactionPolicy` / `ProportionalContextBudgeter`) | 单次模型请求输入预算 (`input_budget`) | `trigger=0.80`、`target=0.55`、`keep=0.20`（底 `min(8000, max(256, base//4))`、顶 `32,000`）；`clamp_part=0.45`（顶 `50,000`）；注入区 `memory=0.05`、`blackboard=0.08`、`timeline=0.12`；底限 `MIN_COMPACTION_INPUT_FLOOR=512`、`MIN_SECTION_TOKENS=64` | 始终按 `effective_context_window - output_reserve` 比例计算并受 cap 封顶 | `input_budget<=0` 时回退 `default_window=32,768` | 先 `ClampOversizedMessages` 夹断超大片段，再按 `L5 -> L4 -> L3` 裁剪与 `TieredCompaction` 摘要压缩 | `RunStepSnapshot.state_json`（压缩摘要与 `reported_*_tokens`） |
| `ClearToolResults` 工具结果清理 | turns / tokens | `CompactionPolicy` (`clear_tool_keep_turns`、`clear_tool_ratio`、`clear_tool_max_cap`) 与 `app/services/runtime/steps.py` | 单次运行消息历史（步间压缩） | 保留最近 `4` 轮；最小清理阈值 `min(2000, max(256, int(input_budget * 0.15)))` | 随 `input_budget` 比例自适应并受 `2,000` 封顶 | 使用 `DEFAULT_COMPACTION_POLICY` 默认值 | 超出保留轮次且达阈值的历史工具返回折叠为占位符，释放上下文预算 | `RunStepSnapshot.state_json` / `reported_input_tokens` |
| `CompactOnRequest` 主动压缩门限 | tokens | `CompactionPolicy` (`compact_on_request_ratio`、`compact_on_request_max_cap`) 与 `steps.py` | 单次运行模型主动请求压缩 | `min(16000, max(256, int(input_budget * 0.30)))`；`max_per_run=None` | 随 `input_budget` 比例自适应并受 `16,000` 封顶（4K 小窗口自动下探至 `1,228`） | 使用 `DEFAULT_COMPACTION_POLICY` 默认值 | 历史未达门槛时拒绝无效压缩；达门槛时生成结构化检查点摘要 | `RunStepSnapshot` 摘要节点 / `AgentRunEvent` |
| 根任务累计总动作与五维预算 | actions / calls / tokens | `app/core/concurrency.py` (`ROOT_BUDGET_LEDGER_VERSION=4` / `RootUsageBudgetTracker`)、`BaseConfig.RUN_ROOT_MAX_TOTAL_ACTIONS` / `RUN_DEFAULT_ROOT_MAX_TOTAL_ACTIONS` / `RUN_MAX_PENDING_UNKNOWN_MODEL_OPS` (`app/core/config.py`) -> `RunRuntimeSettings`、`app/services/runtime/lifecycle.py` / `attempts.py` / `finalization.py` | 整个根任务树（跨 Attempt、主运行与全部子代理） | `default_root_max_total_actions=None`；`root_max_total_actions=None`（均默认不设累计动作硬上限，仅显式正整数 `1..100000` 生效）；`root_max_model_calls=None`；`root_max_total_tokens=None`；`max_pending_unknown_model_ops=256`（范围 `[1, 100000]`）；去重环缓冲 `MAX_RECENT_SETTLED_OPS=512`、`MAX_SETTLED_STREAM_WATERMARKS=64`、热 `UNKNOWN` 上限 `MAX_HOT_UNKNOWN_MODEL_OPS=64` + `O(1)` `spilled_unknown_*` 聚合 + `yp_audit_event` 冷明细表 | 优先级：`create_run(root_max_total_actions)` > `RUN_ROOT_MAX_TOTAL_ACTIONS` > `RUN_DEFAULT_ROOT_MAX_TOTAL_ACTIONS` > `None`；`create_run` 对根运行始终持久化 `root_budget_state` v4（含 `max_total_actions_source: "explicit" \| "unlimited"`），无上限时仍持续预留、结算、释放与去重；非法配置与缺失/矛盾字段 fail-closed 拒止，绝不静默放宽 | 历史账本无 `max_total_actions_source` 时保留既有 `max_total_actions` 并标为 `legacy_unknown`（严禁仅凭数值等于 `200` 自动解除），须经 `reconcile_legacy_action_budget_limit` 审计核对；`max_pending_unknown_model_ops` 缺失时回退 `RunRuntimeSettings().max_pending_unknown_model_ops` (`256`) | 显式动作上限耗尽时通过 `action_budget_status` 区分 `temporarily_reserved` 与 `exhausted`：`exhausted` 首次拒绝注入停机提示，再次尝试受限工具直接抛 `RootBudgetExceededError` 终止空转；`finalize_run` 在全部工具被拒且无 `READY` 交付物时收口为 `FAILED(failure_code="root_budget_exceeded")`（纯文本零工具任务正常 `COMPLETED`，部分完成任务保留产物并标记 `partial_delivery=True`）；`UNKNOWN` 达背压上限直接拒止并经冷明细无损结清 | `AgentRun.root_budget_state` (`v=4`, `max_total_actions`, `max_total_actions_source`, `settled_actions`, `settled_tool_actions`, `settled_subagent_spawns`, `settled_model_calls`, `settled_total_tokens`, `settled_stream_watermarks`, `settled_stream_gap_ranges`, `unknown_model_ops`, `spilled_unknown_model_*`) / `yp_audit_event` (`root_budget_op_unknown`, `root_budget_op_settled`, `root_budget_action_limit_reconciled`) |
| 子代理委派配额（24 / 48 双口径） | subagents / depth | `RunRuntimeSettings` (`max_subagents_per_turn`、`max_subagents_per_session_window`、`max_parallel_subagents`、`max_subagents_per_wave`、`max_map_items_per_call`、`max_delegation_depth`)、`app/services/auth/delegation.py` (`DelegationLimits`) | 单主 Run (`24`) / 单人类轮次会话窗口 (`48`) / 并发槽 (`4`) / 树深 (`2`) | `24`（单主 Run）/ `48`（会话窗口）/ `4`（并发与单波）/ `24`（单次 map）/ `2`（最大深度） | 平台配置 ∩ 租户 `governance_policy`/`quota_policy` ∩ 主体 `ResourceGrant` ∩ 委托链 ∩ 调用 `Capability`（严格 `min` 单调收窄，且 `per_run <= per_window`） | 缺失收窄项继承上层；显式配置 `0` 记 `explicit_zero_budget=True` 直接耗尽 | 拒绝派生新子代理，返回 `DELEGATION_DEPTH_EXCEEDED` 或预算耗尽拒绝载荷 | `ToolAuthorizationDecision.effective_capabilities` / `AgentRun.root_budget_state.settled_subagent_spawns` |
| 沙箱算力档位（`standard` / `heavy`） | vCPU / MiB / s / bytes | `CodeSandboxSettings` (`cpus`、`memory_mib`、`heavy_cpus`、`heavy_memory_mib`、`heavy_input_threshold_bytes`、`timeout_seconds`、`workspace_max_bytes`、`workspace_max_files`)、`app/services/sandbox/mounts.py` | 单沙箱容器实例 / 单工作区卷 | `standard`: `2.0C / 2048 MiB`；`heavy`: `4.0C / 4096 MiB`（`heavy_input_threshold_bytes=5 MiB`）；`platform_max_cpus=4.0`、`platform_max_memory_mib=4096`；`timeout_seconds=300`；工作区 `1 GiB / 5000 files` | 平台 `platform_max_*` ∩ 租户 `sandbox_max_cpu_cores`/`sandbox_max_memory_mb`/`sandbox_max_timeout_seconds`/`sandbox_network_enabled` ∩ 主体/委托 `SANDBOX:EXECUTE` 能力 ∩ `narrow_code_sandbox_settings` | 未配置租户上限时采用 `platform_max_*`（保留 `4C/4096MiB` 高配档）；超限复用契约缺失时 fail-closed 重建 | 容器复用不满足收窄上限时强制销毁重建；执行超时中止进程；工作区超限拒写 | `SandboxLease` / `ProvisionedSandboxContract` / `ToolAuthorizationDecision.effective_constraints` |
| `FairSchedulingPolicy` 公平调度与防饥饿 | s / slots / entries | `app/services/worker/admission.py` (`FairSchedulingPolicy`) | Worker 认领队列（跨租户 / 跨用户 / `handoff > P0 > P1 > P2`） | `aging_step_seconds=180.0`（P2 至多 `540s` 升至 Tier 0）；`background_min_share_interval=8`（12.5% 低优保底）；`max_service_credit=16`；`max_tracked_tenants=256`、`max_tracked_owners=512`、`max_tenant_backlog_probes=4`、`per_tenant_interleave_burst=2`、`scan_multiplier=4`、`min_scan_window=32`、`max_scan_window=256` | Worker 队列构造注入，参数校验强制 `aging_step_seconds>0`、`background_min_share_interval>=2`、`min_scan_window<=max_scan_window` | 缺失策略时采用 `FairSchedulingPolicy()` 默认值 | 每 8 槽强制保底 1 个低优待办（Phase 2 动态按实际成功认领推进，低优全冲突时阻断同批高优抢占）；等待老化自动晋升有效层；虚拟服务计数封顶 `16` 防止空载回归垄断 | `AgentRun.trigger_source` / `AgentRun.create_time` / `AgentRun.worker_id` |
| 交付物发布配额（`ArtifactPublishLimits`） | bytes / files / chars | `ArtifactStorageSettings` (`generated_max_bytes`、`owner_max_bytes`、`owner_max_files`)、`app/services/auth/delegation.py` (`ArtifactPublishLimits`)、`app/services/artifacts/store.py`、`app/services/tools/builtin/workspace.py` | 单文件 / 单轮累计 / 单用户累计 | 单文件 `100 MiB`；用户总配额 `10 GiB / 5000 files`；自动扫描单次上限 `MAX_AUTO_PUBLISH_DELIVERABLES=20`；子代理内联阈值 `DELIVERY_INLINE_MAX_CHARS=16,000` | 平台配置 ∩ 租户 `artifact_max_file_bytes`/`artifact_max_total_bytes`/`artifact_max_file_count` ∩ 主体 `ResourceGrant` ∩ 委托链 ∩ 调用能力 ∩ 显式收窄（在 `_lock_owner_quota` 事务内终审） | 策略加载失败时 fail-closed 停止新增发布，绝不退回宽平台上限 | `present_files` 与 `save_deliverable_text` 抛 `ArtifactQuotaExceededError`；自动暂存单文件隔离跳过并提示；`promote_pending_run_artifacts` 在配额锁下按实时上限复审，超限与并发重复 `auto:` 副本标记 `DELETED` 不晋升 `READY` | `Artifact.state` / `Artifact.byte_size` / `Artifact.publication_key` / `AgentRunEvent(ARTIFACT_PUBLISHED)` |

## 升级链、故障处置与回滚兼容矩阵

### 迁移升级链与可执行校验

真实升级链由 `migrations/versions/001_initial.py` 顺序推进至 `migrations/versions/020_enterprise_long_task_governance.py`，结构、RLS 与往返升降级由可执行门禁持续验证，不依赖手工计数：

- `uv run alembic heads` / `uv run alembic check`
- `uv run pytest -q tests/db/test_migration_upgrades_and_pg_rls.py`
- `uv run pytest -q tests/test_architecture_imports.py`
- `docker/preflight.py`（通过 `YPOINT_SERVICE_ROLE=migrate|api|worker` 校验数据库最小权限与非 `SUPERUSER`/`BYPASSRLS` 约束）

### 故障处置顺序

1. **止损隔离**：若出现重复执行、越权可见、凭证泄漏或恢复点异常，先暂停对应自动化派发或清理任务，撤销受损 Worker 就绪态（发送 `SIGTERM` 进入排空，或撤销密钥触发客户端池主动中止），避免强杀破坏在途租约与现场证据。
2. **保留证据**：采集数据库运行状态、心跳/租约表、事件序列与 S3 归档对象元数据，确认受影响租户与 Run 范围。
3. **验证并回退**：优先按阶段边界回退至最后兼容版本，回退顺序遵循“先缩容排空 Worker，再切回 API/Worker 镜像，保留业务库与工作区卷”，不重新启用已撤销凭证。

### 回滚兼容矩阵与单向历史读取退出判据

| 能力域 | 来源模块与版本格式 | Fail-Closed 规则 | 退出存量 SQL 判据 |
| --- | --- | --- | --- |
| 运行步骤游标与快照 | `app/services/runtime/contracts.py`（`decode_step_cursor_payload`）与 `app/services/runtime/steps.py`：新写一律落盘 `message_refs_json` 与 `state_json.cursor`（`version = 1`）；历史缺失 `cursor` 时单向兼容推导初始阶段 | 存在 `cursor` 但 `version != 1`、非映射结构或非法 `phase` 一律抛 `UnsupportedCursorVersionError` 停止推进（绝不静默降级或覆盖快照） | `SELECT count(*) FROM yp_run_step_snapshot WHERE state_json->>'cursor' IS NULL OR (messages_json IS NOT NULL AND messages_json <> '')` 为 `0` |
| 自动化派发槽位（`slot_key`） | `app/services/automations/dispatcher.py`（`LEGACY_SLOT_COMPAT_ENABLED = True`）：新写一律使用定长摘要 `v1:<source>:<sha256>`；升级窗口单向兼容历史未截断 `manual:`（`<=79` 字符）、`webhook:`（`<100` 字符）与定时 `sched:<iso_seconds>`，并在全局 `AuditEvent`（`resource_id = 'automation_legacy_slot_v1'`）持久化真实兼容窗口起点 | 超长历史截断槽位（`manual:` `>79` / `webhook:` `>=100`）命中歧义前缀时直接返 `409 IDEMPOTENCY_CONFLICT`；未排空或未满 `dispatch_retention_days` 时 `assert_legacy_slot_compat_exit_ready` 阻断关闭兼容层 | `SELECT count(*) FROM yp_automation_dispatch WHERE is_deleted = 0 AND slot_key NOT LIKE 'v1:%'` 为 `0`，且距持久化兼容窗口起点已满 `dispatch_retention_days` 保留窗口 |
| Webhook 载荷摘要（`webhook_payload_sha256`） | `app/services/automations/spec.py` 与 `dispatcher.py`：共识别四类版本形态——新写统一 `v2:<61-hex>`（带显式顶层类型标签 `json:<type>:` / `raw:`）、显式历史 `v1:<61-hex>`（`["json"\|"text", payload]`）、019 历史无版本 64 位小写 hex（`payload` 原文或紧凑 JSON SHA-256）、以及 pre-019 `NULL` | 1) `v2:` 仅精确匹配 `v2:`（零回退）；2) `v1:` 仅精确匹配 `v1:`；3) 任意未知 `v<N>:` 或损坏格式一律 `409 IDEMPOTENCY_CONFLICT`；4) 历史无版本 64 位 hex 绝不混用两套公式，仅非空 JSON `dict`/`list` 同时满足摘录以 `{\n`/`[\n` 开头匹配且紧凑 JSON 摘要一致时放行 `202`，字符串/原始文本/标量/空容器一律 `409`；5) `NULL` 行遇截断或达 32KB 上限直接 `409`，仅非空 JSON `dict`/`list` 摘录完全一致或双空体放行，其余一律 `409` | `SELECT count(*) FROM yp_automation_dispatch WHERE is_deleted = 0 AND trigger_source = 'webhook' AND (webhook_payload_sha256 IS NULL OR webhook_payload_sha256 NOT LIKE 'v2:%')` 为 `0` |
| 跨会话工作区任务投递（`ws_task_notify:`） | `app/services/sessions/workspace_tasks.py`（`LEGACY_WORKSPACE_TASK_DELIVERY_COMPAT_ENABLED = True`）：新派发一律写入 `AgentRun.delivery_target_session_id` 与初始事件 `origin_cancel_epoch`；升级窗口单向兼容历史 `request_key LIKE 'ws_task_notify:<session_uuid>:%'` | 仅在目标会话 UUID 合法、同租户且归属同空间/项目、且 `cancel_epoch` 未推进时投递；格式非法、跨租户/越域或已取消代次一律 fail-closed 跳过投递 | `SELECT count(*) FROM yp_agent_run WHERE is_deleted = 0 AND parent_run_id IS NULL AND delivery_target_session_id IS NULL AND request_key LIKE 'ws_task_notify:%' AND state NOT IN ('completed','failed','cancelled','timed_out')` 为 `0` |
| AG-UI 事件回放 | `app/services/runtime/streaming/ag_ui.py`：新写一律落盘连续 `ag_ui_seq`；保留 `ag_ui_seq IS NULL` 单向历史读取 | 重连游标越界或帧序列缺失时回退数据库权威重放，绝不跳过已提交事件 | `SELECT count(*) FROM yp_agent_run_event WHERE ag_ui_seq IS NULL` 为 `0` |
| 沙箱工作区迁移 | `app/services/sandbox/lifecycle.py`（`SandboxSessionManager`）：持久化工作区卷按代次与节点亲和激活，保留旧 S3 休眠快照一次性迁入持久卷 | 节点亲和或卷代次校验不通过时拒绝跨节点复用旧目录 | `SELECT count(*) FROM yp_sandbox_lease WHERE snapshot_storage_key IS NOT NULL AND workspace_node_id IS NOT NULL` 为 `0` |
| 根任务预算账本（`root_budget_state` v3 → v4 冷热分层） | `app/core/concurrency.py`（`ROOT_BUDGET_LEDGER_VERSION = 4`、`UNKNOWN_OPS_STORAGE_TIERED_V1 = "tiered_v1"`、`RootUsageBudgetTracker`）与 `app/services/runtime/attempts.py`：v4 序列化始终将连续前缀 `[1, W]` 以严格 `int` 写入 `settled_stream_watermarks`（防旧 Worker 反序列化抛 `TypeError`），严格高于 `W` 的空洞已结算区间写入 `settled_stream_gap_ranges`；新账本带 `unknown_ops_storage: "tiered_v1"`，热 `unknown_model_ops` 封顶 64 条 + `O(1)` `spilled_unknown_*` 标量 + 不可变 `yp_audit_event(action="root_budget_op_unknown")` 冷明细；无 `unknown_ops_storage: "tiered_v1"` 的历史扁平账本（含 `46b10d2f` 早期 v4）加载时保持完整热集合不溢出，在权威写事务或 `migrate_legacy_root_budget_unknown_ops` 中幂等回填冷明细后才切换 `tiered_v1` 并溢出 | **严禁 v3（`4c0f5b42`）与 v4 写入者并发混写**：升级前必须先排空旧 v3 Worker（因 v3 不识别 `settled_stream_gap_ranges`，回写会丢失空洞去重状态导致重复计费）；存在活跃 `settled_stream_gap_ranges` 时严禁回退至 v3。`UNKNOWN` 永不静默转为 `settled_*`；`max_pending_unknown_model_ops` 达上限时请求前背压拒止；通过 `inspect_root_budget_ledger_migration_status` 核验升级与回退前提 | 全量旧 Worker 已排空且 `SELECT count(*) FROM yp_agent_run WHERE is_deleted = 0 AND root_budget_state IS NOT NULL AND state NOT IN ('completed','failed','cancelled','timed_out') AND (COALESCE((root_budget_state->>'v')::int, 1) < 4 OR (jsonb_typeof(root_budget_state->'unknown_model_ops') = 'object' AND root_budget_state->'unknown_model_ops' <> '{}'::jsonb AND COALESCE(root_budget_state->>'unknown_ops_storage', '') <> 'tiered_v1'))` 为 `0`；回退 v3 前另需 `COALESCE(root_budget_state->'settled_stream_gap_ranges', '{}'::jsonb) = '{}'::jsonb` 活跃运行为 `0` |
| Worker 隔离目录与探针 | `app/core/settings.py`（`read_worker_health_marker`）：新写统一 JSON 健康标记，保留单行旧 UUID 健康文本单向读取 | 解析失败或心跳超时按不健康处理并阻断就绪探针 | 待全量 Worker 副本完成滚动重启为 JSON 标记后即可移除旧文本读取分支 |

### 外部前端联动追踪项（`nashu-aip`）

- **`tool_reconciliation` 专用人工核对卡片**（追踪位置：`nashu-aip` `src/features/chat/reply.ts:965`）：当前后端已完整下发 `RUN_FINISHED(outcome=interrupt, reason='tool_reconciliation')` 与结构化 `actions`（含 `allowed_outcomes: ["confirm_succeeded", "confirm_not_executed", "close_unresolved"]`），且后端 `ToolReconciliationInterruptHandler` 已激活严格 `422` 守卫（拒绝普通 `tool_approval` / `approve` / `decisions` 回退载荷并保持 `UNKNOWN` 台账不变）；外部前端仓库待在 `src/features/chat/reply.ts:965` 补齐专用 `tool_reconciliation` 核对交互卡片以替换当前通用审批卡片回退路径。
