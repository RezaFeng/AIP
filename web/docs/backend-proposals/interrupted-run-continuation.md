# 提案：上一轮执行过写操作后中断，同一会话无法再继续（checkpoint_mismatch 永久失败）

> 状态：待提交 issue
> 提出方：南枢前端（nashu-aip）使用中发现的严重问题。基线：y-point `82d2efe`。

## 1. 现象

会话 `bc91a123-…`（Agent 1）中的一轮任务：

1. 先调用 browser-mcp 的 `browser_tabs`、`browser_status`（经审批后执行成功），再调用 `browser_observe`（经审批后执行成功），之后 `read_tool_result`。
2. 第三次审批 `browser_evaluate` 等待中，用户没有批准，运行以 `timed_out / approval_expired` 结束（`665f8554-…`）。
3. 用户在同一会话发送“继续”，以及之后的每一条消息，运行都立即以 `failed / checkpoint_mismatch` 结束（`c57b7bcc-…`、`e4c0b8a0-…`、`182ae90c-…`）。
4. 刷新页面、重新读取 `threads` 快照后再提交，结果相同：这个会话永久不可用，只能新建会话。

browser-mcp 的工具远端未声明 `readOnlyHint`，按写操作处理。

## 2. 原因

`app/services/run_executor.py`（约 1160–1236 行）：新提交（非审批恢复）要求线程当前检查点等于“最近一次 `completed`（或 `artifact_required` 失败）运行”的检查点：

```python
checkpoint_valid = actual_checkpoint_id == expected_checkpoint_id
if not checkpoint_valid:
    return await _finish_interrupted(sessions, run_id, lease_token, "checkpoint_mismatch")
```

线程检查点停在中断的那一轮时，只有 `can_rewind_failed_run`（`app/services/run_recovery.py`）返回 True 才会回退到上一个干净检查点。该函数只允许：

- 该轮没有任何工具调用；或
- 只有已完成的、已验证的只读工具调用。

只要该轮执行过写操作（包括所有未声明只读的 MCP 工具），就不允许回退，也没有其他恢复路径，于是会话中此后的每一轮都失败。用户看到的是“状态不一致”，但无论刷新还是重试都无法恢复。

拒绝“回退到上一轮之前”本身是对的：写操作已经产生了外部副作用，回退会让模型以为它们没有发生，可能导致重复执行。问题在于此时没有提供“从中断处继续”的路径。

## 3. 参考做法

- **deepagents 自带的机制**：y-point 通过 `create_deep_agent`（`app/services/runtime_adapter.py:323`）构建运行时。deepagents 的标准中间件栈包含 `PatchToolCallsMiddleware`（`deepagents/middleware/patch_tool_calls.py`，`graph.py` 引入）：在新一轮开始前（`before_agent`），为“有 tool_call 但没有对应 ToolMessage”的悬空调用补一条“已取消”的工具结果，使消息历史保持合法，从而可以在中断处继续对话。
- 也就是说，运行时本身已经能处理“上一轮停在未执行的工具调用上”的线程；目前失败来自 y-point 在进入运行时之前的检查点校验。

## 4. 建议

1. **中断后允许从中断处继续，而不是只能回退**：
   - 新提交时，如果当前检查点属于本会话、本线程最近一轮以 `failed / cancelled / timed_out` 结束的运行，且不可安全回退（执行过写操作），则以该检查点为基础继续。
   - 由 `PatchToolCallsMiddleware`（或等价逻辑）把未执行的工具调用收尾为“已取消 / 审批已过期”，已执行的工具结果原样保留。
   - 结果不明（`unknown`）的写操作照常在历史中标注，提示模型和用户核实，不自动重放。
2. **保持现有安全约束**：
   - 能安全回退的情况（无工具调用或仅只读调用）继续回退，行为不变；
   - 不属于本会话 / 本线程，或晚于新提交创建的检查点，仍判为不一致；
   - 审批恢复（`resume`）的检查点校验保持不变。
3. **公开历史与检查点一致**：中断那一轮的公开历史已经包含已执行的调用和补齐的“已取消”结果，前端按快照提交即可，不需要额外字段。
4. **故障码区分**：真正无法恢复的情况（例如检查点丢失、跨会话串用）才返回 `checkpoint_mismatch`，并给出“需新建会话”的明确说明，避免用户反复重试。

## 5. 兼容与安全

- 已完成的会话行为不变；只有“上一轮中断且执行过写操作”的会话从“永久失败”变为“可以继续”。
- 不回退、不重放已执行的写操作，副作用只发生一次；模型能看到已执行的结果和未执行调用的取消原因，避免重复执行。
- 可在运行事件中记录“从中断检查点继续”（来源运行 ID、补齐的调用数），便于审计。
- 前端（南枢）：目前把 `checkpoint_mismatch` 提示为“上一轮中断后，这段对话暂时无法继续，请新建对话”。后端修复后恢复正常提交，无需改动。
