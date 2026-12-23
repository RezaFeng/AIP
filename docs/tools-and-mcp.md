# 工具装配与 MCP

[文档总览](README.md) · [认证、权限与治理](auth-and-governance.md) · [共享 MCP 鉴权](mcp-authentication.md)

让大模型直接调用外部写接口风险很高：可能重复扣款、被敏感返回值污染日志、或者一个几百 KB 的查询结果把上下文直接塞满。Loom 让每一次工具调用都走同一条受控管道，先检查权限和并发，再记账本、执行、脱敏并按需把超大结果转存成文件。

## 一次工具调用经过哪些关卡

```mermaid
sequenceDiagram
    participant M as "模型发起工具调用"
    participant G as "权限与策略检查"
    participant L as "三级并发锁 (Redis)"
    participant T as "工具操作账本"
    participant E as "本地工具或远端 MCP"
    participant S as "S3 溢出转存"

    M->>G: "请求调用工具与参数"
    alt "需要人工审批"
        G-->>M: "记账并挂起，展示审批卡片"
    else "被拒绝或处于只读档位"
        G-->>M: "直接返回拒绝说明"
    else "允许执行"
        G->>L: "获取全局 32 / 用户 8 / 运行 4 租约"
        G->>T: "写入 dispatching 并预留预算"
        G->>E: "带超时执行工具"
        E-->>G: "返回结果或错误"
        G->>T: "结算状态: succeeded / failed / unknown"
        G->>L: "释放并发租约"
        opt "结果超过 10,000 tokens"
            G->>S: "转存为文件，只回传摘要与路径"
        end
        G-->>M: "脱敏后交还模型"
    end
```

- **先记账再执行**：每次调用都会在 `loom_run_tool_action` 记录状态（`prepared`、`waiting_approval`、`authorized`、`rejected`、`dispatching`、`succeeded`、`failed`、`unknown`）和失败原因。崩溃恢复时能分清“根本没发出去”“对方明确拒绝”还是“结果不明”，不会盲目重复执行有副作用的操作。
- **敏感脱敏与大结果转存**：写入事件预览和回传模型前会自动脱敏密钥字段；超过 `10,000` tokens 的返回会存成文件，避免撑爆对话窗口。

## 内置与业务工具来源

运行时会按当前场景动态装配下列工具，没开启的能力不暴露给模型：

| 工具来源 | 什么时候挂载 | 提供什么能力 |
| --- | --- | --- |
| 代码执行 | 启用沙箱 | 无状态 Python 与 Shell 命令执行 |
| 工作区文件 | 启用工作区 | `/workspace` 读写、`present_files` 发布与删除 |
| 计划清单 | 常规运行 | 多步任务计划维护 |
| 向用户提问 | 仅交互运行 | 主动向人提问（无人值守自动化自动去掉） |
| 技能包 | 本轮挂载了 Skill | 按需读取 `SKILL.md` 和参考文件 |
| 远端 MCP | 有授权且健康的连接 | 远端工具，支持中文关键词延迟检索 |
| 子代理委派 | 允许委派且未达深度上限 | 派发、等待、追问、取消子任务 |
| 任务看板 | 项目、默认工作区或群助手 | 创建和管理公开可见的任务会话 |
| 同伴转交 | 支持转交的专职场景 | 把任务和在途子任务移交给其他 Agent |
| 项目工具 | 项目内交互主运行 | 更新项目指令、置顶文件（需审批） |
| 自动化工具 | 交互主运行 | 管理定时/Webhook 任务（环境感知模式仅只读） |
| 长期记忆 | 开启记忆 | `search_memory` 检索与受策略约束的 `save_memory` |

## 远端 MCP 怎么管控读写权限

```mermaid
flowchart TD
    C["Streamable HTTP 远端 MCP"] --> M["校验工具 Schema 哈希 (static / dynamic)"]
    M --> H["按 readOnlyHint 划分读写 (未声明一律按写处理)"]
    H --> T["四层权限取最低: 连接 ∩ 授权 ∩ Agent 绑定 ∩ 空间"]
    T -->|"read_only"| RO["工具可见；写调用在执行前直接拒绝"]
    T -->|"controlled_write"| CW["只读放行；写调用必须人工审批"]
    T -->|"auto_approve"| AA["读写放行 (仍受部署级强制审批约束)"]
```

Loom 只支持 Streamable HTTP 传输。如果是大家共用静态密钥的纯共享连接，非所有者调用写工具时会自动要求人工审批；而启用了 `per-user` 身份透传或个人绑定的连接，始终带着真实触发人的签名身份请求远端，直接按四层档位管控。接入规范见 [共享 MCP 鉴权](mcp-authentication.md)。

## 源码与配置速查

- 路由：[app/api/v2/mcp_connections.py](../app/api/v2/mcp_connections.py)
- 工具模块：[app/services/tools/](../app/services/tools/)（`definitions.py`、`bindings.py`、`invocation.py`、`execution.py`、`builtin/`）
- MCP 模块：[app/services/mcp/](../app/services/mcp/)（`connections.py`、`client.py`、`bindings.py`、`policy.py`、`tool_source.py`）
- 主要表：`loom_run_tool_action`、`loom_mcp_connection`、`loom_mcp_connection_tool`、`loom_mcp_user_credential`、`loom_run_mcp_tool`
- 常用配置：`TOOL_CALL_GLOBAL_LIMIT`（`32`）、`TOOL_CALL_USER_LIMIT`（`8`）、`TOOL_CALL_RUN_LIMIT`（`4`）、`MCP_TOOL_SCHEMA_MODE`（`static`）、`MCP_FORCE_APPROVAL`、`MCP_RESULT_MAX_BYTES`
