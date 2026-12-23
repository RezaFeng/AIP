# 纯推理 Harness 与上下文预算

[文档总览](README.md) · [总体架构](architecture.md) · [运行内核与分布式 Worker](runtime-and-worker.md)

Harness 域（[app/services/harness/](../app/services/harness/)）是零数据库、零 ORM 依赖的纯推理内核，由 5 个紧凑模块组成：`driver.py`、`context.py`、`decisions.py`、`prompts.py` 与 `state.py`。所有持久化、租约、审批与事件写入均由外层 [app/services/runtime/steps.py](../app/services/runtime/steps.py) 通过能力回调完成。比例上下文预算算法位于纯叶子模块 [app/core/context_budget.py](../app/core/context_budget.py)。

## AgentDriver 执行循环

`AgentDriver`（[app/services/harness/driver.py](../app/services/harness/driver.py)）封装 Pydantic AI 原生 `Agent.iter()` 状态机，启动时通过 `verify_pydantic_ai_driver_contract` 校验 SDK 节点契约，确保单步边界与可中断检查点完全对齐：

```mermaid
flowchart TD
    IN["DriverStepInput (messages, HarnessState, StepBudget)"] --> NODE["resolve_sdk_next_node (Agent.iter)"]
    NODE -->|"ModelRequestNode"| CTX["assemble_model_request_context (context.py)"]
    CTX --> CAPS["Capabilities: ToolGovernance / EnqueuedEvents / InboxTail / Enricher"]
    CAPS --> LLM["模型请求 (GatewayModel)"]
    LLM --> CHK["check_model_output & extract_response_total_tokens"]
    CHK --> DEC["StepDecision (decisions.py)"]
    NODE -->|"CallToolsNode"| ORD["order_tool_return_parts"]
    ORD --> TOOLS["受控工具批执行"]
    TOOLS --> DEC
    DEC -->|"CONTINUE"| NODE
    DEC -->|"COMPLETE"| OUT["LoopOutcome: 完成交付"]
    DEC -->|"INTERRUPT"| SUSP["LoopOutcome: 保存检查点并挂起"]
    DEC -->|"FAIL"| ERR["LoopOutcome: 失败收口"]
```

- **纯函数决策输出**：[app/services/harness/decisions.py](../app/services/harness/decisions.py) 将单步状态收敛为 `StepDecisionKind`（继续、完成、中断、失败），不持有数据库连接；`check_model_output` 统一处理输出长度超限（`ModelOutputLimitExceeded`）与空响应异常。
- **确定性中断闭合**：当运行在工具调用中途挂起或取消时，[app/services/harness/state.py](../app/services/harness/state.py) 的 `strip_unclosed_trailing_tool_calls` 与 `close_interrupted_messages` 保证持久化消息历史中的 `ToolCallPart` 与 `ToolReturnPart` 严格成对闭合，确保后续模型请求不因协议畸形而失败。
- **分块消息编解码**：`state.py` 提供 `serialize_single_message`、`chunk_sha256` 与 `resolve_snapshot_messages`，供运行时将不可变消息按内容哈希引用存入检查点快照。

## L0–L5 比例上下文构建

[app/core/context_budget.py](../app/core/context_budget.py) 的 `ProportionalContextBudgeter` 与 `CompactionPolicy` 以 `effective_context_window - output_reserve` 为输入预算基准，按比例自适应缩放各层配额（未知窗口默认 `32,768` tokens，保持 `strict_window=True`）：

```mermaid
flowchart LR
    L0["L0: 系统规则与执行模式 (prompts.py)"] --> ASM["AssembledModelRequest"]
    L1["L1: 冻结的项目/空间指令与能力定义"] --> ASM
    L2["L2: 活跃 RunPlanStore 计划与延迟工具目录"] --> ASM
    L3["L3: 对话历史 + TieredCompaction 摘要"] --> ASM
    L4["L4: 动态黑板 (8%) + 协作时间线 (12%)"] --> ASM
    L5["L5: MemoryWireRequestEnricher 出站注入 (5%)"] --> ASM
    ASM --> CLAMP["ClampOversizedMessages (单段 45%, 顶 50,000)"]
    CLAMP --> CLEAR["ClearToolResults (留 4 轮, 门限 15% 顶 2,000)"]
    CLEAR --> OUT["送往 GatewayModel 的最终出站副本"]
```

- **不可信内容隔离**：[app/services/harness/prompts.py](../app/services/harness/prompts.py) 的 `wrap_untrusted_content` 与 `build_untrusted_context_message` 使用 `<untrusted_document>` 边界包裹附件、外部检索、群时间线与记忆参考片段，防止提示词注入篡改系统指令。
- **出站增强不污染历史**：L5 记忆注入仅在请求发往模型前的出站副本上执行，绝不写入持久化的 `AgentRunMessage` 或 `RunStepSnapshot`。
- **三级压缩与主动压缩**：
  - `trigger_ratio=0.80` 触发 `TieredCompaction` 将历史压缩至 `target_ratio=0.55`，保留最近 `keep_ratio=0.20`（上限 `32,000` tokens）；
  - `ClearToolResults` 保留最近 `4` 轮工具结果，折叠超出保留窗的历史返回；
  - `CompactOnRequest` 允许模型在历史达到 `30%`（上限 `16,000` tokens）时主动请求压缩生成结构化摘要，低于门槛时拒绝无效压缩。

## 循环检测、停滞治理与内置能力

- **重复调用 nudging**：集成 `pydantic_ai_harness` 原生 `DetectLoops` 能力，在连续重复调用无进展时向模型注入换路提示。
- **语义停滞双阶防护**：`decisions.py` 维护 `ensure_liveness_state`；窗口参数由 `RunRuntimeSettings`（`stagnation_window_steps=4`、`stagnation_strike2_window_steps=3`、`stagnation_error_collision_threshold=3`、`stagnation_min_window_tokens=200`）控制。首次检测到语义停滞注入自省换路提示，二次仍无进展时挂起为 `stagnation_alert` 中断交由用户裁决。
- **任务计划与延迟工具发现**：结合原生 `Planning`（`RunPlanStore`）维护多步结构化任务清单，并通过 `format_deferred_tools_section` 与 CJK 工具检索（`ToolSearch`）按需展开工具 Schema，降低无关工具对上下文窗口的占用。
- **引导与收件箱实时注入**：运行内核在 [app/services/runtime/steps.py](../app/services/runtime/steps.py) 通过 `_EnqueuedEventsCapability` 与 `_InboxTailCapability` 将中途引导消息与子任务事件安全并入下一推理步。
