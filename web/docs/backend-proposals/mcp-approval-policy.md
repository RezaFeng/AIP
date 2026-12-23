# 提案：MCP 工具审批以所有者配置为准，并支持对话内“始终允许”

> 状态：已提交为 issue：https://github.com/ExileLine/y-point/issues/6（2026-11-24 参照 Octop 修订）
> 提出方：南枢前端（nashu-aip）接入 y-point `82d2efe` 后的使用反馈。关联 #3、#4。

## 1. 问题

用户接入本机的浏览器自动化 MCP 服务（browser-mcp，17 个工具），连接审批方式选“无需审批”（`approval_mode=never`），工具保持“跟随连接器”（`inherit`）。可调用性接口返回 `mode=never, source=connection`，但 17 个工具全部仍是 `approval_required`，对话中每次调用都弹出审批。

原因在 `app/services/mcp_policy.py` 的 `approval_policy`（第 30 行起）：

```python
readonly = version.effect == ToolEffect.READ
required = mode == ToolApprovalMode.ALWAYS or mode == ToolApprovalMode.WRITES and not readonly
if not readonly and not (version.recovery_policy == RecoveryPolicy.IDEMPOTENT and version.idempotency_key_field and version.write_contract_verified):
    required = True
    constraints.append("non_idempotent_write")
```

是否需要审批，实际由两件事决定，而不是所有者配置的审批方式：

1. **读写推断**：远端未提供 `annotations.readOnlyHint` 的工具一律视为写操作（`effect_source=unknown`）。MCP 规范里 annotations 是可选提示，多数服务（包括这个 browser-mcp 和 `mcp.deepwiki.com`）都不提供。
2. **幂等契约**：写操作只有在验收幂等契约（`recovery_policy=idempotent` + `idempotency_key_field` + 管理员 `write-contract/verify`）后才能免审批。这要求远端入参中有可承载幂等键的字段，浏览器、文件类工具都没有，事实上无法满足。

结果：`never` 和 `inherit → never` 可以设置，接口也如实返回，但对绝大多数工具不生效，用户无法理解“为什么选了无需审批还要审批”。幂等契约本属于恢复语义（结果不明时能否安全重试）。#4 已把它从“能否执行”中拆出，但它仍在决定“是否审批”。

## 2. 参考：Octop 的做法

Octop 的 MCP 接入与审批（agent harness `octop_harness`，以及 Octop 仓库 `src/octop`、`dashboard`）：

- **审批是显式策略，默认不拦截 MCP 工具**：HITL 默认关闭（`security/models.py` 中 `enabled: bool = False`）。开启后按工具名配置 `interrupt_on`，默认只拦截 `bash / execute / write_file / edit_file / delete` 这些已知危险的内置工具。没有配置的 MCP 工具直接执行。
- **不读取 MCP annotations，也没有幂等契约**：`readOnlyHint / destructiveHint / idempotentHint` 在代码中均未使用，不按读写推断风险。
- **风险收在挂载面**：
  - MCP 按服务挂载，工具名带服务前缀，可用 `allowed_tools` 白名单收窄。
  - 每轮只暴露用户在对话里选中的服务（连接器选择器）。`default_open` 的服务启用后自动注入。
- **对话内“始终允许”**：审批卡片提供 Approve / “本对话允许此工具” / “本对话全部允许” / Reject。
  - 选择按对话持久化（threads 表 `hitl_policy`，模式 `ask / allow_all / allow_tools`），之后同类调用自动放行（`gateway/hitl/coordinator.py`）。
  - 不改变全局策略，`ask_user_question` 永不跳过。
- **管理员策略可审计**：全局 / Agent 安全策略与 Tool Guard 规则的修改写审计日志。Tool Guard 默认只告警，只有管理员可改。

## 3. 建议

1. **审批方式以所有者配置为准**：
   - `always` 每次审批，`never` 不审批，`writes` 按读写属性审批（未声明的仍按写处理，作为安全的默认值）。
   - 从审批判定中去掉 `non_idempotent_write` 强制条件。幂等契约只保留恢复语义：结果不明不自动重放、记为 `unknown` 并提示核实。现有结构性防护已经覆盖（同一 `call_id` 不重放，见 `app/services/run_executor.py:530-560`）。
2. **保留收紧层，并由它们覆盖所有者配置**：
   - 部署级 `MCP_FORCE_APPROVAL`；
   - Run 级 `require_mcp_approval`（使用者主动收紧）；
   - 他人使用共享 / 公开工具时，可沿用现有 `untrusted_*` 思路默认审批，或由所有者在共享设置中明确选择。
3. **对话内“始终允许”**（参照 Octop 的 `hitl_policy`）：
   - 审批恢复时，除 approve / reject 外，再支持“本对话允许此工具”“本对话全部允许”，按会话持久化（例如 `agent_session.approval_policy = {mode: ask|allow_all|allow_tools, tools: [...]}`），之后同一会话的同类调用自动放行。
   - 线程快照或会话详情返回当前策略，并提供撤销接口。
   - 自动放行要记入运行事件，便于回溯。
   - 部署可配置是否允许使用者选择“全部允许”。
4. **默认值不变**：新连接仍默认 `writes`。用户主动选 `never` 或在对话中选择“始终允许”后才减少审批。

## 4. 兼容与安全

- 现有数据中审批方式为 `writes / always / inherit` 的工具行为不变。只有所有者明确选择 `never` 的工具，写操作不再被强制审批，这也是该选项的本意。
- 恢复语义不变：写操作结果不明时不自动重放，仍记为 `unknown` 并提示用户核实；已验收的幂等契约继续用于安全重试。
- 收紧层（部署强制、Run 级要求、他人使用）始终优先，避免所有者的放宽扩散到其他使用者。
- 审批方式本身已纳入工具 / 连接版本，变更可追溯；对话内“始终允许”记录在运行事件中。
- 前端（南枢）：
  - 连接器“无需审批”提示改为如实说明收紧层；
  - 审批卡片增加“本对话允许此工具 / 本对话全部允许”；
  - 对话设置中展示当前对话的放行策略，并支持撤销。
