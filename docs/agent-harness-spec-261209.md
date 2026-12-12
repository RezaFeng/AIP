# Y-Point Agent Harness 与多 Agent 运行时规范

本文档定义 Y-Point 统一 Agent Harness 与多 Agent 工作区运行时的核心架构契约、状态机、数据流边界与源码模块索引。各模块的具体实现以源码为准，本文档仅维护唯一性设计契约与指针。

## 1. 技术底座与执行拓扑

运行时基于 `pydantic-ai-slim` 原生内核（`Agent.iter()`、`AbstractCapability`、`ToolSearch`、`CallDeferred` / `ApprovalRequired`、`DeferredToolRequests` / `DeferredToolResults`、`ModelRetry`、`OpenAIChatModel` / `OpenAIResponsesModel`、`ModelMessage` / `ModelMessagesTypeAdapter`）与单库 SQLAlchemy ACID 步骤快照表 `yp_run_step_snapshot`（`RunStepSnapshot`）构建。

每个 `AgentRun` 由 `app/services/harness/loop.py` 中的 `Agent.iter()` + `ContextAndSteeringCapability` + `ToolGovernanceCapability` 驱动：

```mermaid
flowchart LR
    START((START)) --> M[model]
    M -->|含控制面调用| C[control]
    M -->|仅数据面调用| A[action]
    M -->|无工具调用且存在护栏| G[guard]
    M -->|无工具调用| END((END))
    G -->|需纠偏重试| M
    G -->|校验通过| END
    C -->|含数据面调用| A
    C -->|仅控制面调用| M
    A --> M
```

| 节点 / 模块 | 职责 | 源码指针 |
| --- | --- | --- |
| `model` | `ContextAndSteeringCapability`（DB `/steer` 轮询与选择性 ack、CJK 增量预算、跨供应商消息清洗、两级上下文裁剪、KV-Cache 尾部 `<system-reminder>`）与 `ModelRequestNode.stream()` 原生流式推理及首包前重试 | `app/services/harness/prompts.py`, `app/services/harness/context.py`, `app/services/harness/loop.py`, `app/services/providers/gateway.py` |
| `control` | `ToolSpec.control_plane` 声明 `sequential=True` 控制面工具，免并发槽、不扣减业务工具配额、先于任何审批挂起立即执行，并通过 `ControlStateExtractor` 协议读取 `ToolReturn.metadata` / `ToolReturnPart.metadata` 回写状态 | `app/services/harness/loop.py`, `app/services/tools/registry.py`, `app/services/tools/call_runner.py` |
| `action` | `ToolGovernanceCapability.wrap_tool_execute` 负责非重放中断挂起（原生 `ApprovalRequired` 批量审批挂起与原生 `CallDeferred` 提问/委派挂起，同事务落盘 `RunStepSnapshot` + `RunInterrupt`；恢复时构造 `DeferredToolResults` 零重放续跑）、受控并发槽执行（通过 `bind_tool_context` 透传 `ToolInvocationRuntime`）与脱敏诊断错误回传 | `app/services/harness/loop.py`, `app/services/tools/call_runner.py`, `app/services/tools/execution.py`, `app/services/tools/approval.py`, `app/services/runs/interrupts.py` |
| `guard` | `ToolGovernanceCapability.wrap_output_process` 执行终态完成护栏（如被 `@` 指定的专职智能体委派核查，触发原生 `ModelRetry` 纠偏）与防死循环（`doom_loop`）二段式纠偏/熔断 | `app/services/harness/loop.py`, `app/services/sessions/delegation.py` |
| 运行生命周期、租约监护与工具源装配 | 运行准备与检查点自愈、执行循环与终态结算、单连接 JOIN 租约监护、内置与各业务域插件 `ToolSource` 单遍装配（`ResolvedToolset`、`resolve_run_toolset`、`register_tool_source`） | `app/services/harness/engine.py`, `app/services/worker/monitor.py`, `app/services/tools/assembly.py`, `app/services/tools/builtin/`, `app/services/tools/user_tools.py`, `app/services/sessions/delegation.py`, `app/services/skills/tool_source.py`, `app/services/mcp/tool_source.py` |

## 2. 上下文引擎、开源提示词结构与自适应 MCP 工具暴露

- **KV-Cache 前缀稳定性与工具 Schema / 目录单一真相源（SSOT）**：`app/services/harness/prompts.py` 采用模块化静态系统提示（参考 Claude Code 开源结构：`# 系统与安全边界`、`# 执行任务`、`# 审慎执行操作`、`# 完整交付与收尾`、`# 工具使用策略`、`# 结果汇报与沟通风格`、`# 当前运行时模型`、`# 可用技能目录`、`# 智能体指令`），静态前缀与工具声明顺序在同轮内完全稳定；`# 工具使用策略` 依据激活工具的 `ToolSpec.prompt_group` / `prompt_fragment` 动态裁剪而非硬编码工具名集合，内置工具目录与保留名由各 `ToolSource.catalog_entries` 动态派生（`app/services/tools/registry.py`）；各内置工具的完整触发边界、运行时环境契约与参数语义统一由工具自身 `description` 与参数 `Field` Schema 声明；参考附件、工作区交接、压缩历史摘要与尾部任务/延迟工具提醒分别通过 `<environment_context>`、`<compacted_history_summary>` 与 `<system-reminder>` 在消息层注入，不改写 `SystemMessage`。
- **自适应 MCP 工具加载**：远端 MCP 统一采用 Streamable HTTP 传输（`app/services/mcp/`）；当本轮授权动态工具（MCP 与脚本工具）总数不超过 `20` 时，首拍直接静态绑定全部工具参数结构；超过 `20` 时将动态工具标记为 `defer_loading=True` 并启用原生 `pydantic_ai.capabilities.ToolSearch`（`search_tools` 工具 + `app/services/tools/assembly.py` 中的 `make_cjk_tool_search` 中文二元组/通配检索策略），结合 `prepare_tools` 实时剔除 `denied_tool_names` 与技能外工具，已发现工具通过原生消息历史跨快照自动保持（`app/services/harness/` 与 `app/services/tools/` 均零反向依赖 `app/services/mcp/`）。
- **增量预算与跨供应商清洗**：`app/services/harness/context.py` 缓存编译后的工具 `ToolDefinition` Schema（UTF-8 `ensure_ascii=False` 避免 CJK 字符双计）与弱引用单消息指标，并对多模态 `ToolReturnPart` / `UserPromptPart` 内的 `BinaryContent` / `ImageUrl` 块按每张 `2048` tokens 计入预算；`sanitize_messages_for_model` 在每次模型请求前剥离跨轮 `ThinkingPart` 与供应商私有元数据，支撑同一 `thread_id` 检查点磁带无缝跨供应商模型切换。
- **两级上下文裁剪**：每拍 `model` 仅执行一次上下文预算计量；即使 `ModelCatalog.context_window` 为空，仍以默认工作预算 `DEFAULT_COMPACTION_INPUT_BUDGET`（`64000` tokens）触发裁剪而不误报 `ProviderContextOverflowError`：
  - 第一级（零模型调用观测遮蔽）：估算输入超过工作预算的 `55%` 时，保留最近 `6` 条工具返回与对应调用参数原文，将更早超过 `1200` 字符的 `ToolReturnPart`、早期含 `BinaryContent` 的多模态 `ToolReturnPart` 与 `ModelResponse.tool_calls` 中超过 `2000` 字符的长参数折叠为紧凑占位指针（图片折叠后提示可通过 `read_workspace_file` 重读）。
  - 第二级（两段式结构化摘要）：遮蔽后仍超过工作预算的 `85%` 时，按 `<analysis>` + 9 段 `<summary>` 压缩早期对话前缀，剥离 `<analysis>` 草稿后存入 `HarnessState.summary` 并经 `<compacted_history_summary>` 注入消息层。
- **Skill 三层渐进披露与激活态只读沙箱水合**：`app/services/skills/tool_source.py` 经 `ToolSpec.prompt_fragment` 零文件 I/O 注入 L1 `<available_skills>` 目录索引；统一通过 `load_skill` + `search_skills` 按需加载 L2 `SKILL.md` 及包内参考文件（支持抗观测遮蔽高优先级保留、`yp_run_skill.activated` 持久化激活与通用 `allowed_tools` 交集约束持久化于 `HarnessState["active_skill_state"]`）；仅对已激活技能通过注册钩子按内容哈希差量水合 L3 资产至独立顶层只读目录 `/skills/<skill_name>/`。
- **源码索引**：`app/services/harness/prompts.py`、`app/services/harness/context.py`、`app/services/tools/assembly.py`、`app/services/skills/tool_source.py`、`app/services/sessions/delegation.py`、`app/services/mcp/tool_source.py`。

## 3. 控制面与数据面分层调度

- **控制面工具集合**（由 `ToolSpec.control_plane=True` 声明或原生能力提供）：`update_task_list`、`search_tools`、`search_skills`、`load_skill`。
  - 始终在 `control` 节点执行，不获取 `tool_call_semaphore`，不扣减 `tool_call_count` 业务工具配额。
  - 当模型在同一条 `AIMessage` 中并行发起 `update_task_list` 与需要人工审批的 MCP 工具时，`control` 先完成任务清单持久化与 SSE `y-point.tasks` 推送，随后进入 `action` 触发审批挂起。
- **数据面工具集合**：`ask_user`、`delegate_to_agent`、`write_workspace_file`、`edit_workspace_file`、`read_workspace_file`、`glob_workspace_files`、`grep_workspace_files`、`delete_workspace_file`、`move_workspace_file`、`publish_workspace_file`、`delete_session_file`、`list_session_files`、`read_session_file`、`read_tool_result`、`read_delivery`、`execute_python`、`execute_bash`、`run_skill_script`、用户脚本工具与 `RunMcpTool`。
  - 独占性中断工具（`ask_user`、`delegate_to_agent`）由 `ToolSpec.exclusive_scope` 声明，不再在调度器中硬编码工具名；执行并发槽锁（`ToolExecutionGate`）仅作用于 `uses_execution_slot=True` 的重计算与外部网络工具（`execute_python`、`execute_bash`、`run_skill_script`、用户脚本、`RunMcpTool`），轻量文件/元数据/结果/交付工具均声明 `uses_execution_slot=False` 免锁直通。
  - 同拍内通过预检与审批门控的独立工具调用通过 `asyncio.gather` 在 `tool_call_semaphore` 限流下并发执行，并按原始 `ModelResponse.tool_calls` 确定性顺序归并 `ToolReturnPart`。
  - 会话已放行工具集合以不可变 `frozenset[str]` 在 `action` 单点加载，不再跨层共享可变 `set`。
  - 审批拒绝匹配统一使用 `call_id` 与紧凑 JSON（`separators=(",", ":")`）的 `arguments_hash`（见 `app/services/tools/approval.py`）。
  - 未知或未装配工具名返回附带当前合法工具清单的 `ToolReturnPart(outcome="failed")` 供模型自愈重试；工具抛出原生 `ModelRetry`（含 `ToolArgumentsError` / `ScriptInputToolError` / `RemoteToolError`）或参数/沙箱校验错误时，经 `redact_sensitive_value`（`app/services/tools/execution.py`）脱敏后返回有界真实诊断文本（上限 `2000` 字符）。

## 4. 两层文件系统（只读 `/input`、持久化 `/workspace` 与显式交付）及有状态热内核沙箱

- **只读输入、只读技能与持久化工作区（`/input`、`/skills` 与 `/workspace`）**：`app/services/artifacts/access.py` 与 `app/services/artifacts/derived.py` 作为会话文件作用域解析、只读 `/input` 清单组装与两级派生缓存的单一真相源；`SandboxSessionManager`（`app/services/sandbox/sessions.py`）在每次获取沙箱句柄时执行声明式挂载与差量清理——独立顶层只读 `/input` 仅挂载外部不可变输入（用户上传附件、本轮超大工具输出快照与通过 `input_artifact_ids` 显式引入的已发布历史产物），绝不将当前会话生成的交付物回投影到 `/input`；独立顶层只读 `/skills/<skill_name>/` 按 `load_skill` 激活状态惰性差量水合已激活技能静态资产（不占 `/workspace` 配额且不进入休眠快照）。`app/services/tools/builtin/workspace.py`（`WorkspaceToolSource`）、`app/services/sandbox/grep_kernel.py` 与 `code_execution.py` 统一覆盖持久化读写目录 `/workspace` 与只读 `/input`、`/skills`：`read_workspace_file`、`glob_workspace_files` 与 `grep_workspace_files` 支持统一只读浏览 `/input` 与 `/skills`（`read_workspace_file` 对视觉模型支持多模态图片直视自检，非视觉模型显式引导使用 `execute_python`）；`write_workspace_file`、`edit_workspace_file`（支持单次替换与最多 50 项原子批量 `edits`）、`delete_workspace_file` 与 `move_workspace_file` 仅作用于 `/workspace` 并显式拒绝 `/input` 与 `/skills` 写入，中间草稿与运行产物在跨调用与跨轮次间持续可见且不混入用户交付卡片。
- **单一显式交付出口（Artifact）**：单轮生成交付不设人工文件数量上限，仅受单文件体积上限（`MAX_GENERATED_FILE_BYTES`）与用户存储总配额（`enforce_owner_quota`）约束。`publish_workspace_file`（`app/services/tools/builtin/session_files.py`）是沙箱文件发布为可下载 `PENDING` 交付物的唯一入口（支持文本与二进制文件、同名原位更新及 `delete_session_file` 撤回）；`execute_python` 与 `execute_bash` 专注在 `/workspace` 中执行代码与命令并返回 `/workspace` 变更清单；`list_session_files` 与 `read_session_file` 读取作用域内历史及当前运行文件。
- **会话级有状态沙箱与双模驱动**：详细控制面/数据面分离、业务容器移除 `docker.sock` 与 `docker-cli`、原生 `execd` 文件接口与 Redis 预热池以及 `SandboxLease` 休眠状态机见 [独立沙箱服务与会话级有状态沙箱架构规范](sandbox-architecture-spec-261209.md)。`read_tool_result`（`app/services/tools/builtin/tool_results.py`）默认分页窗口 `8000` 字符（上限 `16000`）。

## 5. 单库 ACID 步骤快照、非重放恢复与未完成轮次续聊

- `RunStepSnapshot`（`yp_run_step_snapshot`，`app/models/run.py`，迁移 `migrations/versions/129_run_step_snapshots.py`）在同一业务数据库事务内保存 `ModelMessagesTypeAdapter` 序列化的完整消息历史、`state_json` 与 `pending_interrupt_json`，并与 `AgentRun.checkpoint_id`、`RunInterrupt`、`AgentSession.committed_checkpoint_id` 原子提交，彻底消除跨库检查点双写分裂。
- 同一 `thread_id` 上未正常结束的轮次（`FAILED` / `CANCELLED` / `TIMED_OUT`）由 `reconcile_checkpoint`（`app/services/harness/engine.py`）结合 `load_incomplete_runs_since`、`hydrate_incomplete_run_attachments`、`close_partial_snapshot_messages` 与 `build_incomplete_run_messages`（`app/services/harness/context.py`）统一收尾：对快照尾部未闭合的 `ModelResponse.tool_calls` 补齐失败 `ToolReturnPart` 并注入按 `RunEventType.MODEL_FINISHED` 对齐的已公开尾拍正文，写入新步骤快照（`app/services/harness/loop.py`）并推进 `committed_checkpoint_id`，绝不重放已执行外部写调用；流式段退出时以 `asyncio.shield` 保护 `RunEventBuffer.commit_segment`，确保超时或取消中断时已公开流式分片可靠落库且不泄漏 `max_total_tokens` 保护下未公开草稿。
- 租约过期补偿与完整状态分支克隆直接基于单库 `RunStepSnapshot` SQLAlchemy 查询完成（`app/services/worker/maintenance.py`、`app/services/harness/loop.py`、`app/services/sessions/service.py`）。

## 6. TaskList 单一真相源、尾部注意力锚点与一体化执行视图

- **双态同步与约束**：`AgentRun.task_list`（公开于 `RunOut.task_list`）经 `persist_run_task_list`（`app/services/runs/events.py`）唯一租约安全入口持久化，通过 `ToolSpec.extract_control_state` 钩子同步写入 `HarnessState.task_list` 与 `HarnessState.steps_since_task_update`（`app/schemas/task_list.py`、`app/services/tools/builtin/task_list.py`、`app/services/tools/registry.py`、`app/services/harness/loop.py`）。`update_task_list` 返回原生 `ToolReturn(return_value=..., metadata=snapshot)`（写入 `ToolReturnPart.metadata`），强校验单 `in_progress` 约束与待办激活约束（`enforce_active_step=True`）。
- **KV-Cache 无损尾部注意力锚点**：`prepare_step_context`（`app/services/harness/context.py`）调用 `append_ephemeral_reminders`（`app/services/harness/prompts.py`），在以下两种情形下仅克隆尾部消息追加临时 `<system-reminder>` 块并计入摘要触发预算前估算，不改写系统提示与历史检查点消息，保持 100% KV-Cache 前缀命中：（1）存在未完成步骤且距上次更新满 `TASK_LIST_REMINDER_INTERVAL`（`3`）拍或当前轮次窗口缺少 `update_task_list` 回执时，提醒对照当前进度推进清单；（2）当 `update_task_list` 可用、`task_list` 尚未建立且本轮已连续执行满 `TASK_LIST_REMINDER_INTERVAL`（`3`）拍数据面工具调用仍未建表时，注入轻量建表提醒（对应 Claude Code `system-reminder-todowrite-reminder` 机制）。
- **诚实终态收敛与跨轮次续跑**：`reconcile_task_list_for_terminal_state`（`app/schemas/task_list.py`）在 `COMPLETED` 仅闭合滞留 `in_progress -> completed`（不伪造未执行的 `pending`），在 `CANCELLED` 转为 `skipped`、在 `FAILED`/`TIMED_OUT` 转为 `failed`，并在有变更时单调递增 `revision`。同 `thread_id` 下一次运行启动时由 `reconcile_checkpoint`（`app/services/harness/engine.py`）调用 `prepare_inherited_task_list` 与 `persist_run_task_list` 自动继承未完成清单并重激活下一步（或在前序全部终结时清空重置）。
- **步骤级工具归属与前端合二为一**：`action_step` 在 `append_tool_event` 中写入当前激活步骤 `task_id`，经 `RunProjection.activity`（`app/services/runs/streaming/ag_ui.py`）投影为 `y-point.call` 的 `taskId`。前端在 `web/src/components/RunActivity.tsx` 与轻量单行 `RunCallRow`（`web/src/components/RunCalls.tsx`）合并任务步骤与执行活动，按单一 `entry.taskId` 归组并对齐同拍思考归属，由 `syncProcessWithRun`（`web/src/lib/ag-ui.ts`）统一封装状态与 `revision` 单调合并（接入 `web/src/features/sessions/Sessions.tsx`、`web/src/features/sessions/SubagentCard.tsx`）。

## 7. 多 Agent 工作区编排架构

统一对话与多 Agent 委派（`app/services/sessions/delegation.py`、`app/services/sessions/service.py`、`app/services/sessions/execution.py`、`app/services/sessions/protocol.py`）与单 Agent 共享同一套运行时引擎：

- **`manual` 模式**：直接创建指定成员的 `AgentRun` 执行。
- **双模子代理委派**：通用对话（`agent_id=None`）与开启 `subagent_delegation` 能力的智能体对话均可调用 `delegate_to_agent` 批量创建 `QUEUED` 子运行（支持已建专职 Agent 与最小权限临时动态子代理）并挂起于 `InterruptKind.DELEGATION` 检查点，全部子运行终态后由 `on_delegation_run_state_changed` / `on_delegation_interrupt_persisted` 自动唤醒主运行继续综合答复。

## 8. Redis Streams 实时流式事件底座与终态历史缓存

- **流式热路径零数据库轮询**（`app/services/runs/events.py` 与 `app/services/runs/streaming/bus.py`）：
  - `RunEventBuffer` 在模型段生成期间每 `50ms` / `1024` 字符将 `REASONING_DELTA` / `TEXT_DELTA` 直接 `XADD` 到 Redis Stream（`ypoint:run_stream:{run_id}`；`REDIS_ENABLED=False` 时无缝回退至进程内异步流队列），段内 **0 次 PostgreSQL 写入**。
  - 段结束（`updates.model`）、切换段或运行取消（`allow_cancel_requested=True`）时，在单次 PostgreSQL 事务中按 `<= 2048` 字符分批提交合并后的 `REASONING_DELTA` / `TEXT_DELTA`（携带 `anchor_seq`、`message_key`、`chunk_start`、`chunk_lengths`）与 `MODEL_FINISHED`，并向流写入 `pg` 通知条目。
- **严格 AG-UI 游标一致性**（`app/services/runs/streaming/ag_ui.py`、`app/services/runs/streaming/sse.py`、`app/api/v2/runs.py`、`app/services/sessions/protocol.py`）：
  - `LiveStreamSubscription`（`XREAD BLOCK`）在 `build_run_stream` 中实时消费主运行与委派子代理未提交 `delta` 帧（热路径 **0 次 PG 查询**，鉴权每 `2.0s` 复核一次），收到 `pg` 提交后通过 `(anchor_seq, message_key)` 与 `chunk_start` 计算 `skip_chunks` 零重复衔接；实时重连初始化由 `init_run_tracker` 调用 `replay_live_deltas_into_projection` 补齐未落库实时分片，与 `load_projection` 保持逐帧 `sequence`、`messageId` 与 `delta` 完全一致。
- **同事务终态公开历史缓存**（`app/services/runs/streaming/ag_ui.py`、`app/services/sessions/protocol.py`）：
  - `cache_terminal_run_public_history` 注册于核心运行状态钩子，在 `complete_run` / 终态转换同事务内通过单次 `load_projection` 同时回填最终助手消息 `ag_ui_message_id` 并写入 `AgentRunPublicHistory`（`PUBLIC_HISTORY_PROJECTION_VERSION = 3`），热读取直接命中缓存。
