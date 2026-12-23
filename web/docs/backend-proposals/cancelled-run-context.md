# 提案：用户主动停止生成后继续对话不应丢失上下文（保留取消轮次的提问与已输出正文）

> 状态：方案说明，待讨论。已提交为 issue：https://github.com/ExileLine/y-point/issues/8
> 提出方：南枢前端（nashu-aip）对话实测（停止生成后发送“继续”，模型反馈“当前会话中没有可继续的上文”）。

## 1. 业务场景

用户与 AI员工对话时的常见高频操作如下：

1. 用户发起任务，例如：“写 3000 字的关于电力发展的文章”。
2. 模型思考或流式输出一半（或用户发现输出方向偏了、只想先看前半部分、或想补充新要求），主动点击**停止生成**（`POST /runs/{run_id}/cancel`）。
3. 随后用户在同一个对话中输入“继续”或“从第二部分开始改写成表格形式”。

用户自然预期模型能够记住**上一轮的用户提问**以及**停止前已经输出给用户看的那部分正文**并接着往下写，而不是完全忘记刚才问过什么、答过什么。

当前实测现象：首轮生成到第 8 秒时点击停止，紧接着发送“继续”，模型回复：

> “当前会话中没有可继续的上文，也没有已生成的文件可供接续。请补充说明要继续的内容……”

## 2. 现状与限制

1. **服务端唯一掌控模型上下文**：`app/api/v1/ag_ui.py:155, 171` 始终只提取 `body.messages[-1].content` 作为 `input_text`，完全依赖服务端检查点重建会话历史，前端传递的 `messages` 不参与模型执行（也不宜由前端绕行改写用户最新提问来硬塞历史）。
2. **`CANCELLED` 与失败轮次被一并回滚抹除**：
   - 在 `app/services/run_executor.py:1213-1251` 中，新一轮开始前只查找最近一条 `RunState.COMPLETED`（或 `failure_code == "artifact_required"`）的运行作为 `expected_checkpoint_id`。
   - 当上一轮状态为 `RunState.CANCELLED` 且无写副作用（`safe_rewind = True`）时，被视作“可安全丢弃的失败轮次”直接回滚：
     - 若发生在上轮之前已有已完成轮次的对话中，检查点会被回退到上一条 `COMPLETED` 轮次；
     - 若发生在**首轮对话**（`expected_run is None`），则调用 `runtime.rewind_to_empty_start(checkpoint_run.id)`（`app/services/runtime_adapter.py:338-348`），将线程直接重置为空起点，上一轮的用户提问与已输出正文彻底从检查点消失。
3. **跨线程/摘要上下文同样忽略取消轮次**：`app/services/session_models.py:143-160` 的 `handoff_messages` 只查询 `AgentRun.state == RunState.COMPLETED` 的轮次；`app/schemas/agent_session.py:137-140` 也明确将 `partial_content` 定位为“仅展示，不作为完成回答或后续模型上下文”。

## 3. 行业常规做法

对比主流对话产品（ChatGPT、Claude、DeepSeek、Gemini）以及开源智能体客户端/框架（LibreChat、Open WebUI、Claude Code、dsh-desktop、Octop），在**用户主动停止（Stop / Cancel）**这一场景下的通行处理原则是：

1. **严格区分“用户主动停止（`CANCELLED`）”与“系统异常失败（`FAILED` / `TIMED_OUT`）”**：
   - 系统报错或超时失败往往发生在半路异常态，回滚以保障干净重来是合理的；
   - **停止生成是用户对输出长度或方向的主动截断**——用户已经发送了提问并阅读了部分回答，对话事实上已经向前推进，不应把整轮从模型的记忆里“抹掉”。
2. **保留「原用户提问 + 停止前已向用户公开的正文」进入后续上下文**：
   - 行业常规做法是将取消轮次规范化为一条完整闭环的文本消息对写入后续模型上下文：
     - `HumanMessage`：保留用户原始提问；
     - `AIMessage`：保留停止前已展示给用户的正文片段（即 `partial_content`），并在末尾附简洁状态标记（例如 `\n\n[用户已中止本次生成]`，或在未输出任何正文时记为 `[用户已中止本次生成，尚未输出回答]`），让模型明确知道前文尚未写完、紧接着用户发送“继续”时可以直接续写或响应修正。
3. **剥离内部未闭合中间态（尤其是工具调用）**：
   - 无论底层框架如何中断，进入模型下一轮上下文的消息历史**绝不保留悬空未闭合的 `tool_calls`**（OpenAI/Anthropic/DeepSeek 等均不允许存在没有对应 `ToolMessage` 的 `tool_call`）。
   - 对已完整落库并产生结果、且安全可展示的文本或中断说明，才进入下轮上下文；审批拒绝/中止等也可统一清洗为干净的助手说明文本。

## 4. 建议实现方案

结合 y-point 现有的 LangGraph 检查点与 `safe_rewind` 安全边界，提供两条可兼容落地的思路供参考：

### 方案 A（推荐）：保留内部状态回滚安全性，下轮启动时补写取消轮次的公开上下文

1. 保持现有的 `safe_rewind` 校验逻辑与 `rewind_to_empty_start`（或在首轮之后退回 `expected_checkpoint_id`）不变——从而继续确保不会残留半截未完成的 LangGraph 节点状态、悬空 `tool_call` 或系统内部纠正提示。
2. 在 `execute_text_run` 准备开启新运行且发生上述回滚（或检查 `expected_run` 之后、`run.create_time` 之前存在 `CANCELLED` 轮次）时，查询这些未被检查点覆盖的**已取消且可安全续聊**的轮次：
   - 提取每个取消轮次的 `AgentRunMessage(role=USER)` 正文与该轮公开的 `partial_content`（不含未公开推理与工具原始参数）；
   - 按规范化文本消息对注入本次 `invocation["messages"]`（位于 `history_seed` 之后、当前 `HumanMessage(input_content)` 之前），随本次运行一起提交进最新检查点。
3. `handoff_messages`（切换模型或重建线程时）同步纳入非写未知的 `CANCELLED` 轮次（使用原提问 + 公开正文 + 停止标记）。

### 方案 B：在取消确认 / 结束落库阶段写入干净的终止检查点

- 当用户主动取消（`request_cancel` / `acknowledge_cancel`）且无未决悬空写工具副作用时，将线程回滚到本轮 `input` 前的状态，再以“原提问 + 已公开正文（附停止标记）”写入一组纯文本检查点，令 `AgentRun.checkpoint_id` 指向该干净快照；后续轮次将其视为合法基线即可。

### 延伸考虑（审批中止 / 含工具调用后的取消）

- 目前 `can_rewind_failed_run` 对只读工具/无副作用场景已放行回滚；而若用户是在执行过**只读检索工具**或**等待写操作审批前点击停止**（此时写工具尚未实际执行），同样应允许在剔除未执行 `tool_call` 后保留“提问 + 已输出分析”继续对话，避免用户输入 `继续` 时陷入失忆或 `checkpoint_mismatch`。

## 5. 兼容与安全

- **不改变既有失败回滚保护**：`FAILED`、`TIMED_OUT` 与存在副作用未知（`RESULT_UNKNOWN`）的轮次仍按原严格契约隔离，防止自动重放非幂等外部写操作。
- **不暴露未公开内部状态**：只消费对当前所有者已公开的 `partial_content` 与用户原始输入，不将内部纠偏提示、工具 Schema 或原始返回值注入用户可见消息流。
- **协议兼容与零前端破坏**：公开历史继续保留 `run_state: "cancelled"` 与 `partial_content` 字段，现有前端展示“已停止生成”的交互无需变更即可直接获得上下文续写能力。
