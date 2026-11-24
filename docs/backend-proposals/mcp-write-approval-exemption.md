# 提案：允许工具所有者明确放行指定 MCP 写操作免审批

> 状态：已提交为 issue：https://github.com/ExileLine/y-point/issues/6
> 提出方：南枢前端（nashu-aip）接入 y-point `82d2efe` 后的使用反馈。关联 #3、#4。

## 1. 业务场景

用户接入自己的浏览器自动化 MCP 服务（browser-mcp，17 个工具：打开 / 关闭标签页、页面操作、读写文件、任务管理等）。服务部署在用户本机，只操作用户自己的浏览器和文件，用户希望 AI员工像本地助手一样连续操作，不必每一步都点“允许”。

用户在连接上选择审批方式“无需审批”（`approval_mode=never`），工具保持“跟随连接器”（`inherit`）。但实际 17 个工具全部仍是“需审批”，对话中每次调用都弹出审批。

## 2. 现状限制

`app/services/mcp_policy.py` 的 `approval_policy`（第 30 行起）：

```python
required = mode == ToolApprovalMode.ALWAYS or mode == ToolApprovalMode.WRITES and not readonly
constraints = []
if not readonly and not (version.recovery_policy == RecoveryPolicy.IDEMPOTENT and version.idempotency_key_field and version.write_contract_verified):
    required = True
    constraints.append("non_idempotent_write")
```

1. 只要是写操作、且未验收幂等契约，就强制审批；连接 / 工具的 `never` 对写操作不生效。
2. 远端未声明 `readOnlyHint` 的工具一律按写操作处理（`effect_source=unknown`）。多数第三方 MCP 服务不提供注解，所以“无需审批”实际上只对少数远端声明只读、或经所有者确认只读的工具生效。
3. 让写操作免审批的唯一途径是幂等契约：`recovery_policy=idempotent` + `idempotency_key_field` + 管理员 `POST /tools/{id}/write-contract/verify`（`app/api/v1/tools.py:526`）。这要求远端工具入参里有可承载幂等键的顶层字符串字段，浏览器操作、文件操作等工具基本都没有，所以这条路走不通。

结果：`ToolApprovalMode.NEVER` 在 API、连接和工具上都可以设置，返回的策略里也是 `mode=never`，但对绝大多数工具没有效果，界面只能解释“写操作仍需审批”。

需要说明：幂等契约解决的是“结果不明时能否安全重试”（恢复语义），是否需要人工审批属于授权语义。#4 的根因分析已经指出两者被耦合；`82d2efe` 解除了“缺少幂等契约即不可调用”，但“缺少幂等契约即必须审批”仍然保留了这种耦合。y-point 对写操作已有不依赖幂等契约的结构性防护：同一 `call_id` 不重放，结果不明一律记为 `unknown` 并提示用户核实（`app/services/run_executor.py:530-560`），免审批不会削弱这一层。

## 3. 建议

参照所有者确认只读（`read_only_reason`）的做法，增加所有者对写操作的明确放行：

- 工具版本新增“审批豁免”确认，例如 `ToolUpdateIn.approval_exempt_reason: str | None`（1–512 字），只允许工具所有者对自己的私有工具设置；连同确认人、时间、工具定义摘要一起保存，写入审计（如 `tool.approval_exempted`）。
- `approval_policy`：有效审批方式为 `never` 且当前执行版本带有效豁免确认时，不再追加 `non_idempotent_write`；其余情况保持现状。
- 豁免随定义失效：远端 Schema、注解、连接配置或凭据变化（与只读确认相同的失效条件）后需要重新确认；`sync-preview` 中给出 `requires_exemption_confirmation`，与 `requires_read_confirmation` 对称。
- 以下约束仍然优先于豁免：
  - 部署级 `MCP_FORCE_APPROVAL`；
  - Run 级 `require_mcp_approval`（使用者主动收紧）；
  - 非所有者使用（共享 / 公开给他人时），豁免不生效，沿用 `untrusted_read_declaration` 的思路，增加如 `untrusted_write_exemption` 约束。
- 可调用性输出：`policy` 中增加 `exemption`（确认人、时间）或在 `effect_source` 旁增加 `approval_exempted: true`，便于前端展示“已放行”。

也可以采用更简单的形式：连接级 `approval_mode=never` 时，由所有者一次性确认“放行该连接下的写操作”（连接级豁免 + 理由 + 审计），工具级 `never` 同理。关键是“所有者明确确认、可审计、定义变化后失效、对他人不生效”。

## 4. 兼容与安全

- 新字段默认为空，旧数据和现有工具行为不变；未确认豁免的写操作仍然强制审批。
- 豁免只影响“是否需要人工审批”，不影响恢复语义：结果不明的写操作仍不自动重放、仍记为 `unknown`。
- 审计记录豁免的设置与撤销；`cancel_tightened_tool_runs` 等收紧逻辑在撤销豁免时照常生效。
- 前端（南枢）：工具页“…”菜单增加“免审批”（填写理由），状态显示为“可直接调用（已放行）”；连接器“无需审批”提示改为“未放行的写操作仍需审批”。
