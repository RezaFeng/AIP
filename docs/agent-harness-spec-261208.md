# Y-Point Agent Harness 与多 Agent 运行时规范

本文档定义 Y-Point 统一 Agent Harness 与多 Agent 工作区运行时的核心架构契约、状态机、数据流边界与源码模块索引。各模块的具体实现以源码为准，本文档仅维护唯一性设计契约与指针。

## 1. 技术底座与执行拓扑

运行时基于底层 `langgraph.graph.StateGraph`（持久化状态机内核、`interrupt()` / `Command`、`AsyncSqliteSaver` / `AsyncPostgresSaver`）与 `langchain-core`（多供应商 `BaseChatModel` 流式协议层及消息结构）构建，不使用第三方封装或高层黑盒中间件。

每个 `AgentRun` 编译为显式三节点状态图，状态结构定义在 `app/services/runtime/context_engine.py`（`HarnessState`），图装配入口位于 `app/services/runtime/adapter.py`：

```mermaid
flowchart LR
    START((START)) --> M[model_step]
    M -->|含控制面调用| C[control_step]
    M -->|仅数据面调用| A[action_step]
    M -->|无工具调用| END((END))
    C -->|含数据面调用| A
    C -->|仅控制面调用| M
    A --> M
```

| 节点 / 模块 | 职责 | 源码指针 |
| --- | --- | --- |
| `model_step` | 单次增量上下文预算计量（工具 Schema 与消息指标缓存）、两级上下文裁剪、KV-Cache 稳定工具绑定、原生流式推理与文本增量推送 | `app/services/runtime/context_engine.py`, `app/services/runtime/context_budget.py`, `app/services/runtime/model_execution.py` |
| `control_step` | 免并发槽、不扣减业务工具配额、先于任何审批挂起立即执行控制面工具并持久化推送 | `app/services/runtime/tool_pipeline.py` |
| `action_step` | 单调用粒度 `langgraph.types.interrupt()` 审批/提问/委派挂起、`asyncio.gather` 受控并发槽执行与确定性结果归并、脱敏诊断错误回传 | `app/services/runtime/tool_pipeline.py`, `app/services/runtime/interrupts.py` |
| 运行生命周期与工具源装配 | 运行准备与检查点自愈、执行循环与单连接 JOIN 租约监视、内置与受管工具源分层注册 | `app/services/runtime/run_preparation.py`, `app/services/runtime/executor.py`, `app/services/runtime/tool_sources_builtin.py`, `app/services/runtime/tool_sources_managed.py`, `app/services/runtime/worker_tools.py` |

## 2. 上下文引擎与自适应 MCP 工具暴露

- **KV-Cache 前缀稳定性**：系统提示词前缀与静态工具声明在单轮运行内保持确定性顺序；当需要动态追加工具时仅采用追加模式，不改写已有前缀顺序。
- **自适应 MCP 工具加载**：当本轮授权动态工具（MCP 与脚本工具）总数不超过 `20` 时，首拍直接静态绑定全部工具参数结构；超过 `20` 时启用单次 SQL 检索的 `tool_search` 按需加载（通过 `response_format="content_and_artifact"` 直接返回结构化 `loaded_names` 元数据），并将已加载名称持久化至 `HarnessState["mcp_tool_selection"]`。
- **增量预算与缓存**：`app/services/runtime/context_budget.py` 缓存编译后的 OpenAI 工具 Schema 与字符/字节统计，并按弱引用缓存单条消息的近似 Token 与序列化字节，避免多拍循环重复全量序列化。
- **两级上下文裁剪**：每拍 `model_step` 仅执行一次上下文预算计量与观测写入；即使 `ModelCatalog.context_window` 为空，仍以默认工作预算 `DEFAULT_COMPACTION_INPUT_BUDGET`（`64000` tokens）触发裁剪而不误报 `ContextOverflowError`：
  - 第一级（零模型调用观测遮蔽）：估算输入超过工作预算的 `55%` 时，保留最近 `6` 条工具返回与对应调用参数原文，将更早超过 `1200` 字符的 `ToolMessage` 与 `AIMessage.tool_calls` 中超过 `2000` 字符的长参数折叠为指向 `/workspace` 或 `read_tool_result` 的紧凑占位指针。
  - 第二级（结构化前缀摘要）：遮蔽后仍超过工作预算的 `85%` 时，将早期对话前缀压缩为结构化摘要存入 `HarnessState["summary"]`。
- **Skill 与防护状态持久化**：`load_skill` 激活的工具约束持久化于 `HarnessState["active_skill_state"]`，连续无产出 `execute_python` 计数持久化于 `HarnessState["consecutive_noop_code_calls"]`；Skill 文件包资产直接从不可变 `RunSkill` 快照读取。
- **源码索引**：`app/services/runtime/context_engine.py`、`app/services/runtime/context_budget.py`、`app/services/mcp/tool_search.py`。

## 3. 控制面与数据面分层调度

- **控制面工具集合**：`update_task_list`、`tool_search`、`search_skills`、`load_skill`。
  - 始终在 `control_step` 执行，不获取 `tool_call_semaphore`，不扣减 `tool_call_count` 业务工具配额。
  - 当模型在同一条 `AIMessage` 中并行发起 `update_task_list` 与需要人工审批的 MCP 工具时，`control_step` 先完成任务清单持久化与 SSE `y-point.tasks` 推送，随后进入 `action_step` 触发审批挂起。
- **数据面工具集合**：`ask_user`、`delegate_to_agent`、`write_workspace_file`、`edit_workspace_file`、`read_workspace_file`、`list_workspace_files`、`publish_workspace_file`、`delete_session_file`、`list_session_files`、`read_session_file`、`read_tool_result`、`execute_python`、`execute_bash`、`run_skill_script`、`render_skill_document`、用户脚本工具与 `RunMcpTool`。
  - 同拍内通过预检与审批门控的独立工具调用通过 `asyncio.gather` 在 `tool_call_semaphore` 限流下并发执行，并按原始 `ai_msg.tool_calls` 确定性顺序归并 `ToolMessage`。
  - 会话已放行工具集合以不可变 `frozenset[str]` 在 `action_step` 单点加载，不再跨层共享可变 `set`。
  - 审批拒绝匹配统一使用 `call_id` 与紧凑 JSON（`separators=(",", ":")`）的 `arguments_hash`（见 `app/services/runtime/approval_policy.py` 与 `app/services/runtime/interrupts.py`）。
  - 未知或未装配工具名返回附带当前合法工具清单的 `ToolMessage(status="error")` 供模型自愈重试；工具抛出 `ToolException` 或参数/沙箱校验错误时，经 `redact_result` 脱敏后返回有界真实诊断文本（上限 `2000` 字符）；对连续 2 次以上无文件变动且无交付产物的 `execute_python` 调用注入 `harness_notice` 提示改用 `/workspace` 模块化写入。

## 4. 两层文件系统（持久化 `/workspace` 与交付产物）及有状态热内核沙箱

- **持久化工作区（`/workspace`）**：`app/services/sessions/workspace_fs.py` 统一经 `SandboxSessionManager` 为每个会话/工作区主对话维护持久化隔离目录（`write_workspace_file`、`edit_workspace_file`、`read_workspace_file`、`list_workspace_files`），在跨调用与跨轮次间持续可见且不混入用户交付卡片。
- **用户最终交付文件（Artifact）**：单轮生成交付不设人工文件数量上限，仅受单文件体积上限（`MAX_GENERATED_FILE_BYTES`）与用户存储总配额（`enforce_owner_quota`）约束。工作区文件通过 `publish_workspace_file`（`app/services/sessions/files.py`）发布为可下载的 `PENDING` 交付物（支持文本与二进制文件，支持 `delete_session_file` 撤回）；`execute_python` 与 `execute_bash` 共享 `/output/` 持久化增量差量采集与 `publish_files` 发布链路；`list_session_files` 与 `read_session_file` 读取作用域内历史及当前运行文件。
- **会话级有状态沙箱与双模驱动**：详细控制面/数据面分离、业务容器移除 `docker.sock` 与 `docker-cli`、原生 `execd` 文件接口与 Redis 预热池以及 `SandboxLease` 休眠状态机见 [独立沙箱服务与会话级有状态沙箱架构规范](sandbox-architecture-spec-261208.md)。`read_tool_result`（`app/services/tools/results.py`）默认分页窗口 `8000` 字符（上限 `16000`）。

## 5. 追加式检查点磁带与悬空调用自愈状态机

- `AgentSession.committed_checkpoint_id`（`app/models/session.py`，迁移 `migrations/versions/100_session_committed_checkpoint_and_delegation.py`）记录当前会话线程最新已提交或已自愈闭合的检查点指针；`fail_run` 本身不推进该指针，避免写入未闭合的悬空工具调用。
- 当同一 `thread_id` 上存在前序未完成轮次（`FAILED` / `CANCELLED` / `TIMED_OUT`）且已向检查点写入中间工具步骤时，`reconcile_checkpoint`（`app/services/runtime/run_preparation.py`）调用 `build_tape_healing_updates`（`app/services/runtime/conversation_history.py`）与 `HarnessRuntimeAdapter.update_messages`（`app/services/runtime/adapter.py`）对尾部未闭合的 `AIMessage.tool_calls` 补齐错误 `ToolMessage` 与状态收尾 `AIMessage`，推进 `committed_checkpoint_id`。
- 租约过期补偿与历史纯文本分支读取通过原生检查点存储完成（`app/services/runtime/reconciler.py`、`app/services/sessions/branches.py`）。

## 6. TaskList 单一真相源、尾部注意力锚点与一体化执行视图

- **双态同步与约束**：`AgentRun.task_list`（公开于 `RunOut.task_list`）经 `persist_run_task_list`（`app/services/runtime/manager.py`）唯一租约安全入口持久化，通过 `ToolSpec.extract_control_state` 钩子同步写入 `HarnessState["task_list"]` 与 `HarnessState["steps_since_task_update"]`（`app/schemas/task_list.py`、`app/services/runtime/task_list.py`、`app/services/tools/registry.py`、`app/services/runtime/tool_pipeline.py`）。`update_task_list` 采用 `response_format="content_and_artifact"` 返回结构化快照与可读清单，强校验单 `in_progress` 约束与待办激活约束（`enforce_active_step=True`）。
- **KV-Cache 无损尾部注意力锚点**：`prepare_step_context`（`app/services/runtime/context_engine.py`）在存在未完成步骤且距上次更新满 `TASK_LIST_REMINDER_INTERVAL`（`3`）拍或当前轮次窗口缺少 `update_task_list` 回执时，仅克隆尾部消息追加临时 `[Harness 任务进度锚点]` 并计入摘要触发预算前估算，不改写系统提示与历史检查点消息，保持 100% KV-Cache 前缀命中。
- **诚实终态收敛与跨轮次续跑**：`reconcile_task_list_for_terminal_state`（`app/schemas/task_list.py`）在 `COMPLETED` 仅闭合滞留 `in_progress -> completed`（不伪造未执行的 `pending`），在 `CANCELLED` 转为 `skipped`、在 `FAILED`/`TIMED_OUT` 转为 `failed`，并在有变更时单调递增 `revision`。同 `thread_id` 下一次运行启动时由 `reconcile_checkpoint`（`app/services/runtime/run_preparation.py`）调用 `prepare_inherited_task_list` 与 `persist_run_task_list` 自动继承未完成清单并重激活下一步（或在前序全部终结时清空重置）。
- **步骤级工具归属与前端合二为一**：`action_step` 在 `append_tool_event` 中写入当前激活步骤 `task_id`，经 `RunProjection.activity`（`app/services/runtime/ag_ui_projection.py`）投影为 `y-point.call` 的 `taskId` 并暴露于 `RunCallOut.task_id`（`app/schemas/run.py`、`app/services/runtime/calls.py`）。前端在 `web/src/components/RunActivity.tsx` 与轻量单行 `RunCallRow`（`web/src/components/RunCalls.tsx`）合并任务步骤与执行活动，按单一 `entry.taskId` 归组并对齐同拍思考归属，由 `syncProcessWithRun`（`web/src/lib/ag-ui.ts`）统一封装状态与 `revision` 单调合并（接入 `web/src/features/sessions/Sessions.tsx`、`web/src/features/workspace/WorkspaceRunCard.tsx`、`web/src/features/runs/RunTraceDetails.tsx`）。

## 7. 多 Agent 工作区编排架构

工作区（`app/services/workspace/orchestrator.py`、`app/services/workspace/threads.py`、`app/services/workspace/hooks.py`、`app/services/workspace/projection.py`）与单 Agent 共享同一套运行时引擎：

- **`manual` 模式**：直接创建指定成员的 `AgentRun` 执行。
- **确定性 Workflow**（`app/api/v1/workflows.py`）：通过 `create_workspace_run` 按 `workspace_step` 与 `workspace_predecessor_id` 顺序执行并级联处理前序失败。
- **`auto` / `collaborate` 模式**：创建主控编排运行（`WorkspaceDispatch.fallback_run_id`），需要专职分工时调用 `delegate_to_agent` 批量创建 `QUEUED` 成员运行并挂起于 `InterruptKind.DELEGATION` 检查点，全部子运行终态后由 `on_workspace_run_state_changed` 自动唤醒主控继续决策或综合答复。

## 8. Redis Streams 实时流式事件底座与终态历史缓存

- **流式热路径零数据库轮询**（`app/services/runtime/event_stream.py`）：
  - `RunEventBuffer` 在模型段生成期间每 `50ms` / `1024` 字符将 `REASONING_DELTA` / `TEXT_DELTA` 直接 `XADD` 到 Redis Stream（`ypoint:run_stream:{run_id}`；`REDIS_ENABLED=False` 时无缝回退至进程内异步流队列），段内 **0 次 PostgreSQL 写入**。
  - 段结束（`updates.model`）、切换段或运行取消（`allow_cancel_requested=True`）时，在单次 PostgreSQL 事务中按 `<= 2048` 字符分批提交合并后的 `REASONING_DELTA` / `TEXT_DELTA`（携带 `anchor_seq`、`message_key`、`chunk_start`、`chunk_lengths`）与 `MODEL_FINISHED`，并向流写入 `pg` 通知条目。
- **严格 AG-UI 游标一致性**（`app/services/runtime/ag_ui_projection.py`、`app/api/v1/runs.py`、`app/services/sessions/runs.py`、`app/services/workspace/stream.py`）：
  - `LiveStreamSubscription`（`XREAD BLOCK`）在 `build_run_stream` 与 `build_workspace_stream` 中实时消费未提交 `delta` 帧（热路径 **0 次 PG 查询**，鉴权每 `2.0s` 复核一次），收到 `pg` 提交后通过 `(anchor_seq, message_key)` 与 `chunk_start` 计算 `skip_chunks` 零重复衔接；段中刷新的 `GET /ag-ui/snapshot` 通过 `replay_live_deltas_into_projection` 补齐未落库实时分片，与冷回放 `load_projection` 保持逐帧 `sequence`、`messageId` 与 `delta` 完全一致。
- **同事务终态公开历史缓存**（`app/services/runtime/ag_ui_projection.py`、`app/services/sessions/ag_ui_history.py`）：
  - `cache_terminal_run_public_history` 注册于核心运行状态钩子，在 `complete_run` / 终态转换同事务内写入 `AgentRunPublicHistory`（`PUBLIC_HISTORY_PROJECTION_VERSION = 3`），热读取直接命中缓存。
