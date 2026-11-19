# 提案：未声明读写属性的 MCP 工具无法调用，以及 AI员工工具数量上限（16）装不下一个连接

> 状态：已提交为 issue：https://github.com/ExileLine/y-point/issues/3
> 提出方：南枢前端（nashu-aip）接入 MCP 连接后联调发现。y-point 版本 `cf5b501`。

## 1. 问题

### 1.1 多数第三方 MCP 工具接入后永远无法调用

场景：接入一个 browser MCP 服务（Streamable HTTP，17 个工具，如 `browser_status`、`browser_tabs`、`browser_actions`、`file_read`），远端未提供读写注解。全部创建为 Tool 后，均为 `effect=write`、`write_contract_verified=false`；按执行路径，模型调用任一工具都会在执行前被拒绝（即使开启了“需审批”）：

> 外部写工具缺少经声明的幂等恢复契约，当前禁止执行

原因：

1. 远端未提供 `annotations.readOnlyHint` 的工具一律按 `effect=write` 处理（`app/api/v1/tools.py:132-135`）。MCP 规范中 annotations 是可选提示，多数服务（包括上面的 browser MCP、`mcp.deepwiki.com`）都不提供。
2. MCP 写工具执行前要求 `recovery_policy=idempotent`、配置 `idempotency_key_field`，并经管理员 `write-contract/verify` 验收，否则直接拒绝（`app/services/worker_tools.py:483-489`）。`requires_approval=true` 不影响这一判断。
3. 幂等契约要求远端工具的入参中有一个可承载幂等键的顶层字符串字段，执行时由平台注入调用 ID（`worker_tools.py:493-496`）。第三方 MCP 工具几乎没有这样的字段，因此即使管理员愿意验收，也无法满足。
4. 只读确认只对管理员开放，且只能用于真正只读的工具（`tools.py:131-133`）。

结果：普通用户接入的大多数 MCP 工具“创建成功、显示启用、AI员工可选”，但一调用就失败；即使是管理员，也只能把只读工具确认为只读，真正的写操作工具（打开标签页、提交表单、创建工单等）没有任何途径可以使用。对南枢这类需要调用业务系统写接口的场景，这是阻断性问题。

### 1.2 Agent 最多直接关联 16 个 Tool，一个 MCP 连接就可能超出

`AgentCreateIn.tool_ids` / `AgentUpdateIn.tool_ids` 的 `max_length=16`（`app/schemas/agent.py:71`、`:117`）。上例一个 browser MCP 连接就有 17 个工具，无法整体关联到一个 Agent；接入两三个业务系统后更不可能。

## 2. 参考：Octop 的做法

- **按服务关联，不按单个工具**：对话 / 智能体选择要用的 MCP 服务（`metadata["mcp_servers"]`，或服务级 `default_open`），加载时取回该服务全部工具并加 `{服务名}_` 前缀；需要收窄时在服务配置中写 `allowed_tools` 白名单。没有工具数量上限。
- **写操作靠人工审批（HITL）把关**：对指定工具执行前中断等待人工决定（approve / reject / edit / respond），另有参数级 tool guard（block / warn / require_approval）。没有“幂等契约验收”前置条件，开启审批的写工具即可使用。

## 3. 建议

### 3.1 允许“需审批”的写工具在未验收幂等契约时执行（解决 1.1）

- `effect=write` 且 `recovery_policy=manual`（默认）且 `requires_approval=true` 的 MCP 工具：每次调用经人工批准后执行，不再要求幂等契约。
- 运行中断或租约恢复时，对这类调用不自动重放：将调用标记为“结果未知”，在运行中提示用户核实，或让该运行以可识别的原因结束（沿用现有 `manual` 恢复策略的语义）。
- 已验收幂等契约的写工具保持现状（可不经审批、可自动重试）。
- 未开启审批且未验收契约的写工具仍禁止执行，并在创建 / 更新时明确提示“写操作需开启审批或验收幂等契约后才能调用”，避免“创建成功但不可用”。

### 3.2 Agent 按 MCP 连接关联工具（解决 1.2）

- Agent 新增 `mcp_connection_ids`（或在关联结构中区分连接与单个 Tool）：关联连接即可使用该连接下全部启用的 Tool，可选工具白名单；运行快照中展开为具体 Tool 版本，与现有审计、快照机制一致。
- 上限按连接计数（例如最多 16 个连接），而不是按展开后的 Tool 数计数；或至少将 `tool_ids` 上限提高到与单个连接最多 128 个工具（发现上限）相匹配的量级。

## 4. 兼容与安全

- 3.1 不放宽未审批写操作：没有人工批准，也没有幂等契约的写工具仍不能执行；放开的只是“每次都由人确认”的路径，与 HITL 主流做法一致。
- 中断后不自动重放，避免重复写入；审计中记录审批人与审批时间。
- 3.2 中按连接关联时，连接停用、凭据撤销、工具停用等现有校验（`require_connection`、`load_run_tools`）照常生效。
- 现有按 `tool_ids` 关联的 Agent 不受影响。
