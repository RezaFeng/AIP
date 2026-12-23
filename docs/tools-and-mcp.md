# 工具装配与 MCP 治理

[文档总览](README.md) · [总体架构](architecture.md) · [认证、权限与治理](auth-and-governance.md) · [共享 MCP 鉴权协议](mcp-authentication.md)

工具域（[app/services/tools/](../app/services/tools/)）与 MCP 域（[app/services/mcp/](../app/services/mcp/)）负责多源工具动态装配、CJK 延迟工具搜索、副作用操作台账、三级并发控制以及 Streamable HTTP 远端 MCP 权限治理。MCP 管理接口见 [app/api/v2/mcp_connections.py](../app/api/v2/mcp_connections.py)。

## 受控工具调用与副作用操作台账

```mermaid
sequenceDiagram
    participant M as "Harness 模型步"
    participant G as "ToolGovernanceCapability"
    participant A as "authorize_tool_dispatch"
    participant L as "Redis ZSET 三级并发锁"
    participant B as "根任务预算与 操作台账"
    participant H as "Tool Handler / 远端 MCP"
    participant S as "S3 溢出转存"

    M->>G: "发起 ToolCallPart"
    G->>A: "校验最新政策事实与能力交集"
    alt "需人工审批"
        A-->>G: "REQUIRE_APPROVAL"
        G-->>M: "持久化 action + RunInterrupt 挂起"
    else "拒绝 / 只读拦截"
        A-->>G: "DENY"
        G-->>M: "返回结构化拒答 JSON"
    else "允许执行"
        G->>L: "获取 GLOBAL=32 / USER=8 / RUN=4 租约"
        G->>B: "预留根预算并写入 loom_run_tool_action (dispatching)"
        G->>H: "执行工具 (含 effective_tool_timeout)"
        H-->>G: "原始返回 / 异常"
        G->>B: "结算操作台账 (succeeded / failed / unknown)"
        G->>L: "释放并发租约"
        opt "结果超过 10,000 tokens"
            G->>S: "溢出转存为文件并回传摘要与路径"
        end
        G-->>M: "脱敏后 ToolReturnPart"
    end
```

- **操作台账状态机**：[app/services/tools/invocation.py](../app/services/tools/invocation.py) 在 `loom_run_tool_action` 中记录每次工具调用的状态（`prepared`、`waiting_approval`、`authorized`、`rejected`、`dispatching`、`succeeded`、`failed`、`unknown`）与失败处置语义（`not_sent`、`remote_persistent_failure`、`uncertain`），支撑崩溃恢复判定、批处理幂等去重与审计追溯。
- **敏感脱敏与大结果溢出**：[app/services/tools/definitions.py](../app/services/tools/definitions.py) 在落盘事件预览与返回上下文前对敏感键名执行脱敏（`redact_sensitive_value`）；超长工具输出按阈值自动溢出转存为受控文件，避免单次大返回撑爆上下文窗口。

## 内置与领域 ToolSource 目录

运行装配阶段通过 [app/services/tools/bindings.py](../app/services/tools/bindings.py) 聚合所有已注册的 `ToolSource` 插件：

| ToolSource | 所在模块 | 挂载条件与能力 |
| --- | --- | --- |
| `CodeExecutionToolSource` | [app/services/tools/builtin/code_execution.py](../app/services/tools/builtin/code_execution.py) | 启用沙箱时挂载无状态 `execute_python` / `run_command` |
| `WorkspaceToolSource` | [app/services/tools/builtin/workspace.py](../app/services/tools/builtin/workspace.py) | 挂载 `/workspace` 读写、`present_files` 显式交付与删除工具 |
| `_NativePlanningToolSource` | [app/services/tools/execution.py](../app/services/tools/execution.py) | 提供多步计划清单读写（`RunPlanStore`） |
| `_NativeAskUserToolSource` | [app/services/tools/execution.py](../app/services/tools/execution.py) | 交互式运行开放 `ask_user_question`；自动化无头运行自动剥离 |
| `SkillToolSource` | [app/services/skills/tool_source.py](../app/services/skills/tool_source.py) | 仅本轮挂载 Skill 时按需激活原生 `pydantic_ai_harness.Skills` |
| `McpToolSource` | [app/services/mcp/tool_source.py](../app/services/mcp/tool_source.py) | 挂载获授权且健康的远端 MCP 工具（支持 CJK 延迟检索） |
| `DelegationToolSource` | [app/services/sessions/delegation.py](../app/services/sessions/delegation.py) | 授权且未耗尽委派深度时挂载子代理委派、等待、追问与取消工具 |
| `WorkspaceTaskToolSource` | [app/services/sessions/delegation.py](../app/services/sessions/delegation.py) | 向个人项目/默认工作区主控或群助手开放台前任务看板工具 |
| `HandoffToolSource` | [app/services/sessions/delegation.py](../app/services/sessions/delegation.py) | 支持专职 Agent 同伴转交并迁移在途监督树 |
| `ProjectToolSource` | [app/services/projects/tool_source.py](../app/services/projects/tool_source.py) | 仅项目内交互式主运行开放指令更新与文件置顶（人工审批） |
| `AutomationToolSource` | [app/services/automations/tool_source.py](../app/services/automations/tool_source.py) | 仅交互式主运行开放自动化管理（防递归；环境感知仅只读） |
| `MemoryToolSource` | [app/services/memory/tool_source.py](../app/services/memory/tool_source.py) | 提供 `search_memory`（只读）与受策略门禁约束的 `save_memory` |

## MCP Streamable HTTP 运行时治理

```mermaid
flowchart TD
    CONN["MCP 连接 (Streamable HTTP)"] --> MODE["tool_schema_mode: static / dynamic (hash 复核)"]
    MODE --> HINT["readOnlyHint 分类 (未声明或 false 一律视为 write)"]
    HINT --> TIER["四层档位单调收窄"]
    TIER --> L1["Connection 档位上限"]
    L1 --> L2["ResourceGrant 授权"]
    L2 --> L3["AgentBinding 覆盖"]
    L3 --> L4["CollabSpace / ambient 档位"]
    L4 --> EFF["生效档位: read_only < controlled_write < auto_approve"]
    EFF -->|"read_only"| RO["工具保持可见；写操作执行层直接拒绝"]
    EFF -->|"controlled_write"| CW["只读放行；写操作挂起人工审批"]
    EFF -->|"auto_approve"| AA["读写放行 (仍受 force_approval 约束)"]
```

- **Schema 漂移保护**：`static` 模式下运行期校验远端工具快照 `compute_mcp_schema_hash`；`dynamic` 模式按需实时同步并仍受工具数量与字节限额约束（默认 128 个 / 256 KiB）。
- **个人隔离与静态共享守卫**：[app/services/mcp/policy.py](../app/services/mcp/policy.py) 区分 `per-user` 隔离连接与纯静态共享连接；非所有者调用纯静态共享连接的写工具时自动附加 `untrusted_shared_tool` 强制人工审批约束，而 `per-user` 连接始终透传真实触发人身份并遵循四层档位收窄。
- **外部接入协议**：`v2` HMAC 签名canonical 格式、测试向量、发现/运行隔离与 `/bindings/*` 个人绑定接口规范详见 [共享 MCP 鉴权与身份协议](mcp-authentication.md)。
