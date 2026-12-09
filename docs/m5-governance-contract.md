# M5.1 治理与验收契约

本文约定 Tool/MCP/Skill/脚本依赖的基础治理及当前兼容边界。

## 版本、凭据与授权

Tool 定义仍以不可变版本关联 Agent/Run，代码、Schema、依赖、连接和凭据不会被后续编辑静默替换。启停、私有化、删除、凭据撤销和共享授权是调用时持续复核的规则；快照不能绕过撤权。

MCP 连接与工具目录由 `McpConnection` / `McpConnectionTool`（[mcp.py](../app/models/mcp.py)）统一管理，凭据通过 `PUT /api/v1/mcp-connections/{id}`（[connections.py](../app/services/mcp/connections.py)）更新并提交 `expected_version`。运行期实时读取最新连接配置与 `McpConnectionTool` 启用/副作用状态，策略与撤权逻辑见 [policy.py](../app/services/mcp/policy.py) 与 [bindings.py](../app/services/mcp/bindings.py)。

| 连接操作 | API 规则 | 活动运行行为 |
| --- | --- | --- |
| 保留凭据 | 同鉴权方式下省略或留空 `bearer_token` / `api_key`；省略 `sensitive_headers` | 保留对应凭据。 |
| 替换/轮换 | 按鉴权方式提供非空 `bearer_token` / `api_key`；`sensitive_headers` 按键合并、值为 `null` 删除 | 凭据实际变化时取消相关活动运行。 |
| 变更鉴权或租户范围 | 修改 `auth_type`、`api_key_header` 或普通 `headers`；`headers` 省略保留、空对象清空 | 配置实际变化时取消相关活动运行。 |
| 清除凭据 | `clear_credentials=true`，与新凭据互斥 | 清除凭据并取消相关活动运行。 |
| 停用、删除或目录收紧 | PUT `enabled=false`、DELETE 连接或 `/sync` 停用/将工具收紧为写操作 | 阻断实时调用并取消受影响的活动运行，保留历史审计。 |
| 关闭凭据共享或收紧共享范围 | PUT `share_credentials=false` 或更新/撤销 `McpConnectionShare` | 被共享用户受影响的活动运行立即取消。 |

HTTP 支持 `none/bearer/api_key`，主密钥与敏感 Headers 仅写入，响应只返回配置状态及 Header 名称。完整字段与请求头限制见 [HTTP 鉴权与 Headers](tools.md#http-鉴权与-headers)。

排队与待审批运行直接结束；运行中任务进入 `cancel_requested`，正式 worker 监视取消并停止模型/工具。已经发出的上游操作无法撤回，外部结果不明时须核对，不能以本地取消成功证明远端无副作用。响应、事件和日志不回传明文密钥。

## MCP 发现与结果预算

以下预算适用于远端 Streamable HTTP 连接（实现见 [client.py](../app/services/mcp/client.py) 与 [tool_source.py](../app/services/mcp/tool_source.py)）：

- 传输采用标准 `httpx.AsyncClient` 与官方 `streamable_http_client`，支持公网与企业内网 HTTP/HTTPS 服务，不在传输层硬截断字节流，由业务层按解码结果预算统一落盘交付。
- 发现覆盖分页，默认最多 `MCP_DISCOVERY_MAX_TOOLS=128` 个工具、总结果 `MCP_DISCOVERY_MAX_BYTES=262144`（256 KiB）；重复名称、循环游标和过多空页均拒绝。
- 发现总时限 `MCP_DISCOVERY_TIMEOUT_SECONDS=15` 秒；正式调用由 `min(Agent.tool_timeout_seconds, MCP_CALL_TIMEOUT_SECONDS)` 约束；对话不设置整轮总倒计时。超过 `MCP_RESULT_PREVIEW_BYTES`（默认 32 KiB）的完整成功响应自动保存为私有 `.json` 快照并交付预览与 `read_tool_result` 引用（上限 `MCP_RESULT_MAX_BYTES=8 MiB`），详见[大结果交付](tools.md#mcp-大结果预览保存与分段读取)。

## 外部写入恢复

MCP 审批由连接默认（`writes`/`always`/`never`）、Agent 绑定覆盖、调用方 `require_mcp_approval`、共享写工具约束与部署 `MCP_FORCE_APPROVAL` 共同确定（实现见 [policy.py](../app/services/mcp/policy.py)）。远端未声明 `readOnlyHint: true` 的工具一律按 `write` 治理；共享连接中的写工具始终要求审批，读取工具按基础策略放行。

- 成功调用保存 `ToolInvocation.state=completed`；可证明业务调用尚未发送的失败（`ToolNotSentError`）保存 `failed`；发送后超时、断线、取消或结果不能确认的写操作保存 `unknown`。结束 Run 遗留的 `running` 调用继续保守转为 `unknown`。
- 相同调用 ID 禁止再次发送；同一 Run、同一目标工具与相同紧凑 JSON `arguments_hash` 已有 `unknown` 记录时，禁止更换调用 ID 自动补做（见 [call_runner.py](../app/services/tools/call_runner.py)）。参数错误与远端 `isError=True` 确认失败均返回结构化脱敏诊断供模型自愈，不记为 `unknown`。

## 跨进程并发

`yp_tool_execution_gate` 的固定行写锁串行化名额判定，`yp_tool_execution_lease` 持久化占用。SQLite 使用写事务，PostgreSQL/MySQL 使用行锁；计数读取使用当前锁定读，避免 MySQL 可重复读快照造成超卖。表间不设置数据库外键。

| 类别 | 默认上限 | 满额行为 |
| --- | --- | --- |
| 工具调用、MCP 发现、脚本试运行 | 全局 16，用户 4，Run 2 | API 返回 429；运行返回脱敏 `tool_capacity_exceeded`，不发送工具请求 |
| 依赖准备 | 全局 2，用户 1 | 保留 `pending`，后续轮询继续领取 |

审批暂停不占执行名额。调用成功、失败和取消均释放；宿主强杀时保留至“操作时限 + 30 秒”到期后再领取。限制是单个共享业务数据库内的全局值，所有进程须使用一致配置与时钟。依赖任务自己的版本租约继续负责互斥领取和准备结果提交。

## 清理、容量及部署范围

新建容器、代理与临时网络带 `y-point.managed`、共享目录作用域摘要和到期时间；临时目录和新缓存带 `.yp-resource.json`；缓存发布前写入并纳入完整性摘要，发布后数据库引用尚未提交时强杀产生的孤立缓存也可按标记回收。正常退出沿用即时清理，常驻 worker 另每 60 秒核对，过期资源等待 300 秒宽限后回收。手动执行：

```bash
uv run python -m app.cli.reconcile_tool_resources
```

核对只触及本部署标签及标记，先删除过期容器/代理，再删除网络。仍有有效资源租约时保守保留临时目录；有任何历史 Tool 版本引用的环境目录不删除，包括逻辑删除的版本。未标记的历史 Docker 资源、目录及缓存自动回收不在本命令的删除范围内。

构建前在共享文件锁下预留 512 MiB，并检查现有缓存、在建预留和文件系统余量。默认应用预算 8 GiB、最低余量 1 GiB；占用/预留到预算 80% 或余量不足时输出告警，容量不足的新准备任务返回脱敏失败。运行中继续执行单文件及构建目录限制。

这些措施是应用预算、准入和故障回收，**不是文件系统硬磁盘配额**。需要硬隔离时须在目标主机提供专用卷/文件系统配额并实际验证；磁盘块、inode、Docker 数据目录和日志也须纳入部署预算。API 与 Worker 需要使用一致的基础镜像和共享环境目录；跨主机分发、远端卷锁语义和目标平台 wheel 需要对应环境验证。

## 迁移与兼容

历史读取版本沿用 `safe` 策略；未完成恢复契约核对的历史写版本保持 `manual`，不自动启用恢复，既有内容摘要不重写。

目标实例升级前备份业务库和检查点；执行 `alembic upgrade head`、`alembic check`，再重启 API/worker。回退会移除治理字段及短期租约，生产回退前必须停止领取新任务并核对进行中的外部调用，不能把回退当作撤销远端副作用。

## 验证方法

通用环境准备、隔离测试与结构检查见[数据库迁移与测试](testing.md)。治理验证需分别覆盖权限、外部写恢复、并发容量、资源清理及目标存储，不能以声明字段代替真实外部写入契约核对。

MCP Run 会话不占审批期间的业务调用名额，但继续占用独立的协议会话资源配额。拥有者路由、心跳、HTTP 会话复用与退出清理见 [会话生命周期](tools.md#run-内-mcp-会话与跨审批恢复)；业务租约释放不能解释为远端资源已回收。

### 业务成功与结果交付分开记录

只有完整成功响应才能产生“成功但交付受限”的结果引用；远端 `isError` 或传输中断不满足该条件，发送后的写结果仍按未知治理。正式 Worker 先持久化调用成功证据，再尝试大结果留存；文件交付超时不会覆盖已完成的调用审计，整轮仍可以按工具时限终止。已发送写操作不因结果过大、文件配额或读取失败自动重做。

结果只归运行所有者，Agent/连接共享不转授产物；模型读取仅当前 Run，用户私有下载仍逐次授权。保存完整脱敏的单次响应，固定哈希、来源、范围与期限；没有远端全量证据时不将预览当作全量。Run 的上下文估算是脱敏诊断，不是计费数据；预算与实际授权过滤共用；静态模式计入全量 Schema，动态模式区分固定工具数量与实际加载数量。详见 [结果契约](tools.md#mcp-大结果预览保存与分段读取)。

MCP 的可选按需 Schema 模式只在 Run 已固定的工具集合内搜索；加载选择写入检查点并按 Run 隔离，工具执行仍经过原授权、审批、调用 ID 与 UNKNOWN 防重链路。搜索不授予连接或工具权限，不执行业务操作；同名工具继续使用原稳定标识。配置、换组和预算契约见 [工具搜索与按需 Schema](tools.md#mcp-工具搜索与按需-schema)。
