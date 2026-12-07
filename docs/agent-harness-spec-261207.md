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

| 节点 | 职责 | 源码指针 |
| --- | --- | --- |
| `model_step` | 单次上下文预算计量、两级上下文裁剪、KV-Cache 稳定工具绑定、原生流式推理与文本增量推送 | `app/services/runtime/context_engine.py`, `app/services/runtime/executor.py` |
| `control_step` | 免并发槽、不扣减业务工具配额、先于任何审批挂起立即执行控制面工具并持久化推送 | `app/services/runtime/tool_pipeline.py` |
| `action_step` | 单调用粒度 `langgraph.types.interrupt()` 审批/提问/委派挂起、受控并发槽执行与脱敏诊断错误回传 | `app/services/runtime/tool_pipeline.py`, `app/services/runtime/interrupts.py` |

## 2. 上下文引擎与自适应 MCP 工具暴露

- **KV-Cache 前缀稳定性**：系统提示词前缀与静态工具声明在单轮运行内保持确定性顺序；当需要动态追加工具时仅采用追加模式，不改写已有前缀顺序。
- **自适应 MCP 工具加载**：当本轮授权动态工具（MCP 与脚本工具）总数不超过 `20` 时，首拍直接静态绑定全部工具参数结构；超过 `20` 时启用单次 SQL 检索的 `tool_search` 按需加载，并将已加载名称持久化至 `HarnessState["loaded_tool_names"]`。
- **两级上下文裁剪**：每拍 `model_step` 仅执行一次上下文预算计量与观测写入；即使 `ModelCatalog.context_window` 为空，仍以默认工作预算 `DEFAULT_COMPACTION_INPUT_BUDGET`（`64000` tokens）触发裁剪而不误报 `ContextOverflowError`：
  - 第一级（零模型调用观测遮蔽）：估算输入超过工作预算的 `55%` 时，保留最近 `6` 条工具返回与对应调用参数原文，将更早超过 `1200` 字符的 `ToolMessage` 与 `AIMessage.tool_calls` 中超过 `2000` 字符的长参数（如脚本代码或正文）折叠为指向 `/workspace` 或 `read_tool_result` 的紧凑占位指针。
  - 第二级（结构化前缀摘要）：遮蔽后仍超过工作预算的 `85%` 时，将早期对话前缀压缩为结构化摘要存入 `HarnessState["summary"]`。
- **Skill 状态持久化**：`load_skill` 激活的工具约束持久化于 `HarnessState["active_skill_allowed_tools"]`，跨越中断恢复后继续生效；Skill 文件包资产直接从不可变 `RunSkill` 快照读取。
- **源码索引**：`app/services/runtime/context_engine.py`、`app/services/mcp/tool_search.py`、`app/services/memory/retrieval.py`。

## 3. 控制面与数据面分层调度

- **控制面工具集合**：`update_task_list`、`tool_search`、`search_skills`、`load_skill`。
  - 始终在 `control_step` 执行，不获取 `tool_call_semaphore`，不扣减 `tool_call_count` 业务工具配额。
  - 当模型在同一条 `AIMessage` 中并行发起 `update_task_list` 与需要人工审批的 MCP 工具时，`control_step` 先完成任务清单持久化与 SSE `y-point.tasks` 推送，随后进入 `action_step` 触发审批挂起。
- **数据面工具集合**：`ask_user`、`delegate_to_agent`、`write_workspace_file`、`edit_workspace_file`、`read_workspace_file`、`list_workspace_files`、`write_session_file`、`delete_session_file`、`list_session_files`、`read_session_file`、`read_tool_result`、`execute_python`、`execute_bash`、`run_skill_script`、`render_skill_document`、知识库与记忆检索工具、用户脚本工具与 `RunMcpTool`。
  - 单次 MCP 调用通过调用期 `ContextVar` 复用已校验的 `RunMcpTool` 快照；内联工具结果预览预算默认 `32768` 字节（`MCP_RESULT_PREVIEW_BYTES` / `SCRIPT_RESULT_PREVIEW_BYTES`，`app/core/settings.py`），超限时 `bounded_preview`（`app/services/tools/results.py`）保留单字符串 2000 字符与列表前 10 项摘要。
  - 审批拒绝匹配统一使用 `call_id` 与紧凑 JSON（`separators=(",", ":")`）的 `arguments_hash`（见 `app/services/runtime/approval_policy.py` 与 `app/services/runtime/interrupts.py`）。
  - 未知或未装配工具名不中断整轮运行，而是直接返回附带当前合法工具清单的 `ToolMessage(status="error")` 供模型自愈重试；工具抛出 `ToolException` 或参数/沙箱校验错误时，经 `redact_result` 脱敏后返回有界真实诊断文本（上限 `2000` 字符）；`HarnessToolPipeline` 对连续 2 次以上无文件变动且无交付产物的 `execute_python` 调用注入 `harness_notice` 提示改用 `/workspace` 模块化写入。

## 4. 两层文件系统（持久化 `/workspace` 与交付产物）及有状态热内核沙箱

- **实时流式交付**：常规对话与文件生成均实时推送 `TEXT_DELTA`，不基于用户原文正则做事前流压制或事后拦截；仅当运行显式绑定带模板输出契约的 `RunSkill` 时执行结构化模板校验。
- **持久化工作区（`/workspace`）**：`app/services/sessions/workspace_fs.py` 为每个会话/工作区主对话维护持久化隔离目录（`write_workspace_file` 支持子目录与 `append=True` 分段写入、`edit_workspace_file` 支持唯一性校验的局部精确替换、`read_workspace_file`、`list_workspace_files`），用于保存大纲、草稿、结构化数据、图表素材与辅助脚本，在跨调用与跨轮次间持续可见且不混入用户交付卡片。
- **用户最终交付文件（Artifact）**：单轮生成交付不设人工文件数量上限，仅受单文件体积上限（`MAX_GENERATED_FILE_BYTES`）与用户存储总配额（`enforce_owner_quota`）约束；`MAX_FILES = 5`（`app/services/artifacts/store.py`）仅用于 HTTP 单批附件上传限额。纯文本交付使用 `write_session_file`（同步镜像一份到 `/workspace/<filename>`），支持 `delete_session_file` 撤回本轮 `PENDING` 待发布产物；`list_session_files` 与 `read_session_file` 可读取作用域内历史及当前运行文件。
- **会话级有状态沙箱与双模驱动**：详细控制面/数据面分离、业务容器移除 `docker.sock`、`SandboxLease` 跨轮复用与空闲休眠快照以及 `execute_python` / `execute_bash` / `/workspace` 统一接口见 [独立沙箱服务与会话级有状态沙箱架构规范](sandbox-architecture-spec-261207.md)。`read_tool_result`（`app/services/tools/results.py`）默认分页窗口 `8000` 字符（上限 `16000`）。

## 5. 追加式检查点磁带与悬空调用自愈状态机

- `AgentSession.committed_checkpoint_id`（`app/models/session.py`，迁移 `migrations/versions/100_session_committed_checkpoint_and_delegation.py`）记录当前会话线程最新已提交或已自愈闭合的检查点指针；`fail_run` 本身不推进该指针，避免写入未闭合的悬空工具调用。
- 当同一 `thread_id` 上存在前序未完成轮次（`FAILED` / `CANCELLED` / `TIMED_OUT`）且已向检查点写入中间工具步骤时，`reconcile_checkpoint`（`app/services/runtime/executor.py`）不再回滚抹除已完成的工具轨迹，而是调用 `build_tape_healing_updates`（`app/services/runtime/conversation_history.py`）与 `HarnessRuntimeAdapter.update_messages`（`app/services/runtime/adapter.py`）对尾部未闭合的 `AIMessage.tool_calls` 补齐错误 `ToolMessage` 与状态收尾 `AIMessage`（附带未发布 `PENDING` 产物提示），清空残留挂起节点并推进 `committed_checkpoint_id`；未写入检查点的排队取消轮次则按时间序以种子消息补入。
- 租约过期补偿与历史纯文本分支读取直接通过原生检查点存储完成（`app/services/runtime/reconciler.py`、`app/services/sessions/branches.py`）。

## 6. TaskList 单一真相源与终端同步

- **持久化真相源**：`AgentRun.task_list`（公开于 `RunOut.task_list`）为唯一持久化状态。
- **终态收敛**（`app/schemas/task_list.py` `reconcile_task_list_for_terminal_state`）：
  - `COMPLETED`：将剩余 `in_progress` 与未显式勾选的 `pending` 项统一收敛为 `completed`，保留显式 `skipped` / `failed`。
  - `FAILED` / `TIMED_OUT`：将 `in_progress` 项标记为 `failed`；若无 `in_progress` 项且存在 `pending` 项，将首个 `pending` 项标记为 `failed`。
  - `CANCELLED`：将 `in_progress` 项标记为 `skipped`，保留 `pending`。
- **前端连续性与常驻展示**（`web/src/features/sessions/Sessions.tsx`、`web/src/components/RunActivity.tsx`、`web/src/features/workspace/WorkspaceRunCard.tsx`）：中断恢复期间保留当前运行的 `ProcessState` 不闪空；历史与已终态轮次以 `run.task_list` 兜底，在折叠明细外常驻展示任务进度。

## 7. 多 Agent 工作区编排架构

工作区（`app/services/workspace/orchestrator.py`、`app/services/workspace/threads.py`、`app/services/workspace/hooks.py`、`app/services/workspace/projection.py`）与单 Agent 共享同一套运行时引擎：

- **`manual` 模式**：直接创建指定成员的 `AgentRun` 执行。
- **确定性 Workflow**（`app/api/v1/workflows.py`）：通过 `create_workspace_run` 按 `workspace_step` 与 `workspace_predecessor_id` 顺序执行并级联处理前序失败。
- **`auto` / `collaborate` 模式**：创建主控编排运行（`WorkspaceDispatch.fallback_run_id`），在提示词中注入当前用户授权成员目录（含描述、Skill、MCP、知识库与内置能力）；支持工具调用的协作模型绑定 `delegate_to_agent` 工具。
  - 简单问题主控直接单轮流式作答。
  - 需要专家分工或同题征询时，主控调用 `delegate_to_agent` 批量创建处于 `QUEUED` 状态的成员子运行，并触发 `InterruptKind.DELEGATION` 持久化检查点挂起，释放 Worker 槽位。
  - 成员运行并行受控执行（`WORKSPACE_PARALLEL_LIMIT` 仅约束成员运行，不阻塞主控运行）并可独立进入人工审批；当该批次全部子运行进入终态时，`on_workspace_run_state_changed` 自动汇总交付正文与产物引用并置该 `RunInterrupt` 为 `RESOLVED`，由调度队列无缝唤醒主控继续决策或流式综合答复。
  - `stop_workspace_turn` 同步取消活跃/排队成员运行与挂起中的主控 `DELEGATION` 中断。

## 8. SSE 流式热路径优化

- `app/services/sessions/runs.py` 与 `app/services/workspace/stream.py` 将 `authorized_run` / `authorized_thread` 鉴权外提到批次唤醒层并按 `2.0s` 时间窗口复用校验，消除逐帧数据库回滚与重复鉴权 SQL；去除已校验帧的二次 Pydantic 校验。
- `app/services/runtime/ag_ui_projection.py` 的 `resolve_ag_ui_delivery_message_id` 复用 `load_projection` 单一真相源，确保 `AgentRunMessage.ag_ui_message_id` 与 `public_history` 确定性一致。
