# 提案：MCP 服务连接配置（服务实体、传输方式、鉴权与自定义 Headers）

> 状态：y-point `e03c587` 已实现 MCP 连接实体、内网地址与显示名称，前端已改造（ADR 0003）；额外 Headers、批量重新绑定等剩余缺口见 issue 评论。issue：https://github.com/ExileLine/y-point/issues/1
> 提出方：南枢前端（nashu-aip）“拓展·技能 / 连接器”页面对接过程中发现的接口缺口。

## 1. 业务场景

南枢面向电网企业，AI员工需要调用各业务系统（PMS 生产管理、生产指挥、工作票、气象预警等）提供的 MCP 服务。用户在“连接器”页面接入一个业务系统时，需要配置：

| 配置项                 | 用途                                                                          |
| ---------------------- | ----------------------------------------------------------------------------- |
| 名称（显示名）         | 连接器在列表、AI员工能力选择中的展示名，如“PMS 生产管理系统”                  |
| serverName（工具前缀） | 区分不同系统的同名工具（如两个系统都有 `search`），并作为模型可见工具名的前缀 |
| 传输方式               | Streamable HTTP；运维侧还需要 stdio（本地命令启动的 MCP 服务）                |
| MCP URL                | HTTP 传输的服务地址；企业业务系统大多部署在内网私有网段                       |
| 鉴权方式               | 无鉴权 / Bearer Token / API Key（API Key 需可指定 Header 名）                 |
| 额外 Headers           | 租户、网关等业务系统要求的固定请求头，如 `{"X-Tenant": "team-a"}`             |

此外，连接器需要作为一个整体管理：统一更换凭据、检测连通性、同步远端新增的工具、整体共享给其他用户。

## 2. 现状与限制

y-point 当前没有“MCP 服务”实体，每个远端工具是一条独立的 `UserTool`，连接配置随每个工具版本保存（`UserToolVersion.mcp_url`、`encrypted_credentials` 等）。由此产生以下限制：

1. **没有服务级属性**：显示名称、serverName 无处存储。前端只能按 `mcp_url` 聚合工具来模拟“连接器”，名称只能取域名或拼进工具名前缀。
2. **列表需要 N+1 请求**：`GET /tools/catalog` 的条目不含 `mcp_url`（`app/api/v1/tools.py` 中 `_output` 仅在传入 version 时输出连接字段），前端要对每个 MCP 工具再调用 `GET /tools/{id}` 才能分组。
3. **共享连接器无法展示**：他人公开的工具不返回 `mcp_url`（`get_tool` 对非所有者不返回版本字段），无法按服务聚合，也就无法展示“共享资源”中的连接器。
4. **传输方式只有 Streamable HTTP**：`app/services/mcp_tools.py` 的 `_mcp_connection` 固定使用 `streamable_http_client`，不支持 stdio。
5. **鉴权只有 Bearer**：`_mcp_connection` 只设置 `Authorization: Bearer ...`；不支持 API Key（自定义 Header 名）和额外 Headers。
6. **只允许公网 HTTPS 443**：`app/services/user_tools.py` 的 `validate_mcp_url` 要求 `https`、端口 443，且解析结果必须全部为公网地址；`_PinnedPublicTransport` 也只连接 443。内网业务系统（如 `https://10.1.2.3:8443/mcp`）无法接入。另外，在使用 fake-ip 的代理环境下，域名被解析为 `198.18.0.0/15` 也会被拒绝。
7. **凭据与配置分散在每个工具上**：更换凭据、修改可见范围需要对每个工具分别 `PUT /tools/{id}`，每次更新都会重新连接远端发现一次（`_prepare`），工具多时操作慢、易部分失败。
8. **无法检测连通性 / 同步工具**：`POST /tools/{id}/test` 对 MCP 工具返回 409（“请在 Agent 对话中审批调用”）；`POST /tools/mcp/discover` 需要重新提交明文凭据，而已保存的凭据不可读，导致“检测连接”“同步新增工具”都要用户重新输入密钥。
9. **未声明读写属性的工具实际不可调用**：多数 MCP 服务（如 `https://mcp.deepwiki.com/mcp`）不提供 `readOnlyHint`，此类工具一律按外部写处理；而外部写工具必须声明 `recovery_policy=idempotent`、幂等键并经管理员 `write-contract/verify` 验收才能执行（`app/services/worker_tools.py` 中外部写校验，否则报“外部写工具缺少经声明的幂等恢复契约，当前禁止执行”）。普通用户无法把未声明的工具确认为只读（`_prepare` 仅允许管理员），也没有配置幂等契约的途径，因此普通用户接入的大多数 MCP 工具创建成功却无法调用，且创建时没有任何提示。另外，把已有工具改为只读时须同时提交 `recovery_policy=safe`，否则沿用上一版本的 `manual` 并报“只读 MCP 使用 safe 恢复策略”。

## 3. 方案建议

### 3.1 数据模型：新增 MCP 服务实体

新增 `yp_mcp_server` 与 `yp_mcp_server_version`（沿用工具“不可变版本 + 期望版本号”的并发与运行快照模式）：

| 字段                                             | 说明                                                       |
| ------------------------------------------------ | ---------------------------------------------------------- |
| `id`、`owner_id`                                 |                                                            |
| `display_name`                                   | 1–64 字符，展示名                                          |
| `server_name`                                    | `^[a-z][a-z0-9_]{0,31}$`，同一所有者内唯一；作为工具名前缀 |
| `transport`                                      | `streamable_http` \| `stdio`                               |
| `url`                                            | HTTP 传输时必填                                            |
| `command`、`args`、`env`                         | stdio 传输时使用；`env` 加密保存                           |
| `auth_type`                                      | `none` \| `bearer` \| `api_key`                            |
| `api_key_header`                                 | `auth_type=api_key` 时的 Header 名，默认 `X-API-Key`       |
| `encrypted_credentials`                          | Token / API Key，加密保存，不回显                          |
| `encrypted_headers`                              | 额外 Headers（JSON 对象），加密保存，只回显 Header 名      |
| `allow_private_network`                          | 是否允许私网 IP（需显式确认，见 3.3）                      |
| `visibility`、`share_credentials`、`enabled`     | 语义同现有工具                                             |
| `current_version`、`credentials_revoked_through` | 语义同现有工具                                             |

`UserTool` 增加 `mcp_server_id`；工具只保留 `mcp_tool_name`、`effect`、`requires_approval`、`enabled` 等工具级属性，连接配置统一从服务版本读取。运行快照记录服务版本号，旧运行不受后续修改影响。

### 3.2 接口

| 接口                           | 说明                                                                                                          |
| ------------------------------ | ------------------------------------------------------------------------------------------------------------- |
| `POST /mcp-servers/discover`   | 用草稿配置发现工具，不保存（替代 `/tools/mcp/discover`，支持全部传输与鉴权方式）                              |
| `POST /mcp-servers`            | 创建服务及勾选的工具（`tools: [{mcp_tool_name, requires_approval}]`），单个事务                               |
| `GET /mcp-servers`             | 我的服务 + 他人公开的服务；他人的只返回展示字段（名称、serverName、传输方式、所有者、工具数），不含地址与密钥 |
| `GET /mcp-servers/{id}`        | 详情，含工具列表；密钥只返回“是否已配置”和 Header 名                                                          |
| `PUT /mcp-servers/{id}`        | 带 `expected_version` 更新配置（含更换 / 清除凭据、可见范围），一次发布一个新版本                             |
| `POST /mcp-servers/{id}/check` | 用已保存的凭据检测连通性，返回耗时、远端工具数、失败原因代码                                                  |
| `POST /mcp-servers/{id}/sync`  | 用已保存的凭据重新发现，返回可新增 / 已失效的工具，供用户确认后增删                                           |
| `DELETE /mcp-servers/{id}`     | 删除服务及其工具，取消相关运行                                                                                |

现有 `/tools/{id}` 继续用于单个工具的启停与审批设置；`/tools/catalog` 的 MCP 条目增加 `mcp_server_id` 与服务展示名。

### 3.3 安全约束

- **私网地址**：仅当 `allow_private_network=true` 且 URL 主机为私网 **IP 字面量**（10/8、172.16/12、192.168/16、IPv6 ULA）时放行，并可允许非 443 端口与 HTTP。域名一律按现有规则解析校验，避免 DNS 重绑定；回环、链路本地、云元数据地址（如 169.254.169.254）始终拒绝。建议增加部署开关 `MCP_ALLOW_PRIVATE_NETWORK`（默认关闭）。HTTP 明文传输须由用户勾选“我确认这是可信的局域网私有 IP，并接受被监听或篡改的风险”。
- **额外 Headers**：Header 名须符合 RFC 7230 token；禁止覆盖 `Host`、`Content-Length`、`Transfer-Encoding`、`Connection`，以及与 `auth_type` 冲突的鉴权头；限制条数与总字节数；加密保存，只回显名称。
- **API Key**：Header 名同上校验，值加密保存。
- **stdio**：仅管理员可创建与修改（`require_admin`）；在现有脚本沙箱（`app/services/script_sandbox`）中运行，限制 CPU、内存、时长与网络；命令建议走白名单（如固定版本的 `npx` / `uvx` 包），`env` 加密保存；按调用启动并在结束后回收进程。
- **共享凭据**：沿用 `share_credentials` 的显式授权语义；公开服务时，他人只能通过服务调用工具，看不到地址与任何密钥。

### 3.4 写工具的调用策略

- 允许“开启人工审批（`requires_approval=true`）+ `recovery_policy=manual`”的外部写工具执行：每次调用前由运行所有者确认，结果不明时按现有语义记为 `unknown` 且不自动重放。幂等契约仍作为免审批执行外部写的前提。
- 远端未声明读写属性时，允许工具所有者（不仅管理员）在核对后声明为只读，并写入审计；远端明确声明写操作的仍不可降级。
- 创建 / 详情接口返回 `callable` 与不可调用原因，前端据此在接入时提示，而不是到对话中才失败。
- 更新为只读时自动将恢复策略切换为 `safe`。

### 3.5 兼容与迁移

- 迁移脚本按 `(owner_id, mcp_url, 凭据摘要)` 将现有 MCP 工具归并为服务：`display_name` 取域名，`server_name` 由域名生成并去重，`transport=streamable_http`，`auth_type` 按是否有凭据设为 `bearer` / `none`。
- 现有 `/tools` 的 MCP 相关字段保留一个版本周期并标记弃用；新建 MCP 工具统一走 `/mcp-servers`。
- 前端改为直接使用服务实体，删除按 `mcp_url` 聚合的逻辑（对应南枢 ADR 0002 的后续处理）。

## 4. 待讨论

1. stdio 是否进入第一期，还是先完成 HTTP 的鉴权与私网支持。
2. `server_name` 前缀是否直接拼入 `UserTool.name`（模型可见名），还是只在注册给模型时拼接。
3. 共享服务被他人选用后，所有者修改配置或撤销公开时的通知与取消策略。

## 5. 补充：OpenAPI 核对（已作为 issue 评论提交）

对照运行中实例的 `/api/v1/openapi.json`（`6a66226`）核对，MCP 相关接口只有 `/api/v1/tools` 下的 11 个；`McpDiscoverIn` 只有 `url`、`bearer_token`，`ToolCreateIn` / `ToolUpdateIn` 只有 `mcp_url`、`mcp_tool_name`、`mcp_bearer_token` 等工具级字段，显示名称、serverName、传输方式、API Key、额外 Headers、私网确认均不存在。

- 额外 Headers 建议复用供应商 `ProviderCreateIn.custom_headers` 的设计（`object<string, string>`，值 `writeOnly`、不回显）。
- 工具相关接口的 200 响应 schema 均为空，建议声明 `response_model`。
