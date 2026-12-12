# Tool、脚本沙箱与 MCP

[文档总览](README.md) · [项目首页](../README.md) · [治理契约](m5-governance-contract.md) · [独立沙箱规范](sandbox-architecture-spec-261209.md)

Tool 与 MCP 连接的 HTTP 接口及校验 Schema 以 [app/api/v2/tools.py](../app/api/v2/tools.py)、[app/api/v2/mcp_connections.py](../app/api/v2/mcp_connections.py)、[app/schemas/tool.py](../app/schemas/tool.py) 与 [app/schemas/mcp_connection.py](../app/schemas/mcp_connection.py) 为唯一真相源；领域实现位于 [app/services/tools/](../app/services/tools/)、[app/services/mcp/](../app/services/mcp/) 与 [app/services/sandbox/](../app/services/sandbox/)。

## Tool 管理与沙箱

- **不可变版本与发布前置**：脚本 Tool 每次编辑生成草稿，须先完成试运行验证再发布不可变版本，Agent 与 Run 均绑定固定版本摘要，后续编辑不会静默改写已绑定定义。
- **独立沙箱执行架构**：业务容器 `api` 与 `worker` 已全面移除 `docker.sock` 与 `docker-cli`，脚本试运行、正式执行与会话级代码执行统一经 [app/services/sandbox/](../app/services/sandbox/) 通过独立 OpenSandbox 控制面服务或 `LocalBwrapBackend` 隔离执行（详见 [独立沙箱架构规范](sandbox-architecture-spec-261209.md)）。固定镜像引用清理见 [沙箱镜像清理](cli.md#沙箱镜像引用预览与清理)。
- **资源核对**：应用层临时目录与缓存受 `.yp-resource.json` 标记与 worker 定时核对管理（`app/services/sandbox/resources.py`），也可运行 `uv run python -m app.worker --once` 触发单轮对账。

## MCP 连接与工具同步

远端 MCP 统一采用 Streamable HTTP 传输（[app/services/mcp/client.py](../app/services/mcp/client.py) 零数据库依赖）。多个 MCP Tool 可复用同一共享连接，发现与同步受最大工具数、响应字节数与总时限保护（配置默认值见 [app/core/config.py](../app/core/config.py)）。

### HTTP 鉴权与 Headers

支持 `none`、`bearer`、`api_key` 鉴权方式与敏感请求头加密存储（仅写入不回显明文）；凭据轮换、清除、停用或关闭共享时，会立即撤销历史凭据版本并取消相关活动运行。

### 按连接关联 Agent 与指定用户共享

连接所有者可按连接粒度共享给指定用户并决定是否共享凭据；共享使用者仅获得已授权工具子集的调用权，不继承连接修改权。Agent 可按连接声明允许工具集合，执行时逐次复核当前连接启停与共享授权。

### 同步发布与 Agent 版本升级

远端工具 Schema 变更后需重新同步发布新版本，并在 Agent Studio 显式确认升级绑定版本；已提交的 Run 固定提交时快照，运行期间不会漂移。

## MCP 审批、声明与可调用状态

有效审批策略由连接默认、工具覆盖、使用者收紧与部署强制开关共同决定（`always` / `writes` / `never`，默认 `writes` 审批写入与未知副作用操作）。缺少远端只读声明按潜在写入治理；声明幂等写恢复需逐版本通过 `/write-contract/verify` 验收（详见 [M5.1 治理契约](m5-governance-contract.md)）。

### 逐项审批与拒绝后继续

审批以单次工具调用粒度在工具执行前非重放挂起并同事务落盘 `RunStepSnapshot` 与 `RunInterrupt`，动作绑定 `call_id` 与紧凑 JSON 参数哈希（[app/services/tools/approval.py](../app/services/tools/approval.py)）。拒绝本次调用后可将拒绝原因回传模型继续决策，或由用户终止整轮。

### 对话内放行与撤销

用户可在同一会话内为已确认的固定工具版本集合授予临时放行（按 `expected_version` 乐观撤销），放行不跨会话继承，且无法绕过部署级强制审批或共享收紧限制。

## Run 内 MCP 会话与跨审批恢复

有状态 MCP 连接在 Run 内由 [app/services/mcp/tool_source.py](../app/services/mcp/tool_source.py) 与 [app/services/mcp/client.py](../app/services/mcp/client.py) 维护独立协议会话租约与心跳；审批暂停期间不占用业务工具并发名额，但仍计入协议会话上限。业务租约释放不等同于远端外部副作用回滚。

## MCP 大结果预览、保存与分段读取

超出预览预算的完整成功响应（远端 `isError=false`）在业务调用审计落盘后，可作为私有结果快照落入存储，供模型在当前 Run 内通过 `read_tool_result` 分页回读（默认 8000 字符、上限 16000 字符，见 [app/services/tools/builtin/tool_results.py](../app/services/tools/builtin/tool_results.py)）。

## 静态工具上下文预算

动态授权工具（MCP 与脚本工具）总数不超过 `20` 时，首拍直接静态绑定全部工具 Schema；编译后的 Schema 指标缓存与预算统计见 [app/services/harness/context.py](../app/services/harness/context.py)。

## MCP 工具搜索与按需 Schema

当授权动态工具超过 `20` 时，自动切换为延迟按需加载（`defer_loading=True`）：通过原生 `pydantic_ai.capabilities.ToolSearch`（`search_tools`）与自定义 CJK 检索策略（[app/services/tools/assembly.py](../app/services/tools/assembly.py) 中的 `make_cjk_tool_search`）按需检索并在消息历史中持久化发现记录。搜索仅在当前 Run 已固定且获授权的工具集合内检索，不扩权也不触发实际调用。

## Tool 治理与兼容边界

外部写入未知结果禁止重放（`unknown` 防重）、跨进程并发配额与资源配额边界完整规范见 [M5.1 治理与验收契约](m5-governance-contract.md)。
