# 共享 MCP 鉴权与身份协议

[文档总览](README.md) · [项目首页](../README.md)

本规范定义接入 Y-Point 平台的外部共享 MCP 服务端（如 `elink-mcp`、`cecw-browser-mcp` 及后续所有多用户共享 MCP 服务）必须遵循的通道鉴权、调用者身份签名透传、远端个人绑定与错误契约标准。接口定义与核心实现以 [app/api/v2/mcp_connections.py](../app/api/v2/mcp_connections.py)、[app/schemas/mcp_connection.py](../app/schemas/mcp_connection.py)、[app/core/enums/mcp.py](../app/core/enums/mcp.py)、[app/services/mcp/client.py](../app/services/mcp/client.py)、[app/services/mcp/connections.py](../app/services/mcp/connections.py)、[app/services/mcp/policy.py](../app/services/mcp/policy.py) 与 [app/services/mcp/tool_source.py](../app/services/mcp/tool_source.py) 为唯一真相源。

```mermaid
sequenceDiagram
    participant U as "用户 / 浏览器"
    participant Y as "Y-Point (API / Worker)"
    participant M as "外部共享 MCP 服务"

    rect rgb(240, 244, 248)
        Note over Y,M: "阶段 A：工具发现与目录同步（无用户上下文）"
        Y->>M: "tools/list (连接主密钥 + x-y-point-purpose: discovery)"
        M-->>Y: "校验主密钥后仅放行元数据发现"
    end

    rect rgb(245, 248, 242)
        Note over U,M: "阶段 B：个人绑定与运行态调用（完整 v2 签名）"
        U->>Y: "GET/POST /api/v2/mcp-connections/{id}/binding*"
        Y->>M: "GET /bindings/status 或 POST /bindings/pair|authorize (主密钥 + v2 签名)"
        M-->>Y: "验签后按 user_id 返回绑定状态或配对码/授权链接"
        Y->>M: "tools/call (主密钥或 4A 令牌 + x-y-point-signature: v2=...)"
        M-->>Y: "验签并通过防重放校验后执行并返回结果"
    end
```

## 1. 传输边界与身份绑定模式选型

Y-Point 仅支持 **Streamable HTTP** 传输协议（`transport = "streamable_http"`），不支持本地 stdio 或已下线的旧版 SSE 传输。连接地址经 `normalize_mcp_endpoint_url` 规范化：`pairing_code` 与 `oauth_redirect` 模式会自动补齐或收敛至 `/mcp` 后缀，其他模式在路径为空或 `/` 时默认补齐为 `/mcp`。

新建共享 MCP 连接时，按业务隔离模型在 `McpUserBindingMode` 与 `propagate_user_identity` 之间选型：

| 模式组合 | `user_binding_mode` | `propagate_user_identity` | 是否属于 `per-user` 隔离连接 | 适用场景与鉴权方式 |
| --- | --- | --- | --- | --- |
| 平台签名身份透传 | `none` | `true` | 是 | 企业内部自研共享 MCP：信任平台签发的租户/用户/工号/组织身份头，无需用户二次绑定 |
| 配对码个人终端绑定 | `pairing_code` | 自动强制 `true` | 是 | 每位用户需把个人客户端或浏览器扩展绑定到平台账号（如 `elink-mcp`、`cecw-browser-mcp`），通过 `/bindings/*` 完成配对 |
| 远端 OAuth 网页授权 | `oauth_redirect` | 自动强制 `true` | 是 | MCP 服务端托管第三方系统 OAuth Token，通过 `/bindings/authorize` 跳转授权完成个人绑定 |
| 平台托管个人密钥 | `user_secret` | 禁止开启（强制 `false`） | 是 | 零改造接入标准第三方 MCP：每位用户在 Y-Point 加密保存个人 PAT / API Key，运行时直接注入认证头 |
| 上游 4A 令牌直透 | `upstream_4a_token` | 可选（`true` / `false`） | 是 | 运行时自动将当前用户有效的上游 4A 访问令牌注入 `Authorization`（或指定 `api_key_header`）；叠加 `propagate_user_identity=true` 时仍以**连接主密钥**签发 `x-y-point-signature` |
| 纯静态共享连接 | `none` | `false` | 否 | 所有获授权调用方共用连接级静态凭据；**非所有者调用写工具会自动附加 `untrusted_shared_tool` 强制人工审批约束**，前五种 `per-user` 隔离连接不触发该额外约束，直接遵循四层权限档位收窄 |

## 2. 通道基础鉴权与请求阶段隔离

### 2.1 连接主密钥与请求头约束

- **基础鉴权方式**：支持 `auth_type = "bearer"`（`Authorization: Bearer <conn_key>`）与 `auth_type = "api_key"`（`<api_key_header>: <conn_key>`，默认 `X-API-Key`）。
- **启用身份透传的前置要求**：当 `propagate_user_identity = true` 时，`auth_type` **必须**为 `bearer` 或 `api_key`，且必须配置非空的连接主密钥 `conn_key`；该 `conn_key` 同时作为 `x-y-point-signature` 的 HMAC 签名密钥 `signing_key`（即使在 `upstream_4a_token` 模式下 `Authorization` 承载的是用户 4A 令牌，签名仍固定使用 `conn_key`）。
- **保留请求头与配额红线**：平台禁止连接配置自定义 `authorization`、`proxy-authorization`、`host`、`cookie`、`set-cookie`、`origin`、`referer`、`user-agent` 以及 `mcp-*`、`sec-*`、`proxy-*`、`x-forwarded-*`、`forwarded*`、`x-y-point-*` 等保留头；单连接发出请求头总数上限 24 项、总大小上限 16 KiB。

### 2.2 工具发现阶段与运行态严格隔离（安全红线）

共享 MCP 服务端必须严格区分以下两类请求，禁止混用放行条件：

1. **工具发现与同步阶段（Discovery，无用户上下文）**：
   - 触发时机：管理员创建连接、连通性探活或同步工具目录（`discover_mcp_tools`）。
   - 请求特征：携带连接主密钥头 + `x-y-point-purpose: discovery`，**不携带** `x-y-point-user-id` 与 `x-y-point-signature`。
   - 服务端要求：校验连接主密钥通过后，仅允许对此类请求放行 `initialize`、`notifications/initialized`、`tools/list` 等元数据发现方法；**严禁在 `tools/call` 或 `/bindings/*` 中仅凭 `x-y-point-purpose: discovery` 放行业务请求**。
2. **运行态工具调用与个人绑定阶段（Runtime）**：
   - 触发时机：Agent 运行期调用 `tools/call`，或用户通过平台接口查询/发起/解除个人绑定（`/bindings/*`）。
   - 请求特征：携带连接主密钥头（或 `upstream_4a_token` 模式下的上游 4A 令牌）+ 完整 `x-y-point-*` 身份透传签名头。
   - 服务端要求：必须同时校验通道主密钥与 `x-y-point-signature`，任一校验失败即返回 HTTP `401`。

## 3. 调用者身份透传签名协议（`v2` 标准规范）

### 3.1 透传请求头清单

当 `propagate_user_identity = true` 且存在调用者上下文时，平台通过 `build_caller_identity_headers` 注入以下 HTTP 请求头（Header 名大小写不敏感）：

| 请求头 | 类型 | 必填性 | 说明与编码规则 |
| --- | --- | --- | --- |
| `x-y-point-timestamp` | Unix 秒级时间戳字符串 | 必填 | 如 `"1700000000"`，服务端须做时间窗口防重放校验（建议 `±300` 秒） |
| `x-y-point-connection-id` | 整数字符串 | 可选 | Y-Point 侧连接 ID；未携带时验签拼接取空串 `""` |
| `x-y-point-user-id` | 整数字符串 | 必填 | 平台用户全局唯一主键 `yp_admin.id`，个人配对关系可直接按此索引 |
| `x-y-point-username` | URL 编码字符串 | 必填 | 经 RFC 3986 `urllib.parse.quote(val, safe="-_.~")` 编码 |
| `x-y-point-tenant-id` | 整数字符串 | `v2` 存在时发送 | 当前租户 ID（如 `"1"`）；为空时不发送该 Header |
| `x-y-point-tenant-slug` | URL 编码字符串 | `v2` 非空时发送 | 当前租户标识（如 `"default"`）；为空时不发送该 Header |
| `x-y-point-employee-no` | URL 编码字符串 | `v2` 非空时发送 | 员工工号；用户未配置工号时**不发送该 Header** |
| `x-y-point-org-code` | URL 编码字符串 | `v2` 非空时发送 | 主归属组织/部门编码；用户未归属组织时**不发送该 Header** |
| `x-y-point-signature` | `v2=<hex>` 或 `v1=<hex>` | 必填 | 使用连接主密钥 `signing_key` 计算的 `HMAC-SHA256` 小写十六进制摘要 |

### 3.2 签名公式与两条实现红线

所有接入 Y-Point 的共享 MCP 服务必须支持 **`v2=`** 签名（建议按版本前缀同时保留 `v1=` 兼容分支）：

- **`v2=` Canonical 待签串（共 9 段，英文冒号 `:` 分隔）**：
  ```text
  v2:{timestamp}:{connection_id}:{user_id}:{username_raw}:{tenant_id}:{tenant_slug_raw}:{employee_no_raw}:{org_code_raw}
  ```
  期望签名：`"v2=" + hmac_sha256_hex(signing_key.encode("utf-8"), canonical.encode("utf-8"))`

- **`v1=` Canonical 待签串（共 5 段，英文冒号 `:` 分隔）**：
  ```text
  v1:{timestamp}:{connection_id}:{user_id}:{username_raw}
  ```
  期望签名：`"v1=" + hmac_sha256_hex(signing_key.encode("utf-8"), canonical.encode("utf-8"))`

实现验签时必须遵守两条红线：
1. **缺省字段空串占位但保留冒号**：当 `employee_no`、`org_code`、`tenant_slug`、`connection_id` 为空时，平台不会发送对应 Header；服务端读取不到时必须以空串 `""` 占位拼接，**绝不可省略冒号分隔符**（例如无工号与组织编码时待签串末尾为 `::`）。
2. **先按原始编码值验签，通过后再 URL 解码**：`username`、`tenant_slug`、`employee_no`、`org_code` 参与签名的是请求头中的**原始编码值**，验签拼接前严禁先执行 `unquote`；必须使用常量时间比对 `hmac.compare_digest` 校验通过后再解码提取明文。

### 3.3 多主体场景下的调用身份归属

在多人协作空间（群聊）、群助手委派、子代理派发与定时自动化任务中，平台经 `effective_mcp_actor_for_connection` 严格区分连接身份模式：
- **所有 `per-user` 身份连接**（启用 `propagate_user_identity` 或任意个人绑定模式）：始终透传**真实触发人**（`triggered_by_user_id`，无人值守定时触发时回退自动任务 `owner_id`），绝不混用 Agent 所有者、群主或群助手凭据授权人身份。
- **纯静态共享连接**：沿用委托凭据主体（`credential_actor_id or owner_id`）。

### 3.4 参考验签实现（Python）与对拍测试向量

```python
import hashlib
import hmac
import time
import urllib.parse
from collections.abc import Mapping


def verify_y_point_caller_identity(
    headers: Mapping[str, str],
    signing_key: str,
    *,
    max_skew_seconds: int = 300,
    now: int | None = None,
) -> dict[str, str | int | None]:
    h = {k.lower(): v for k, v in headers.items()}
    sig = h.get("x-y-point-signature", "")
    ts_raw = h.get("x-y-point-timestamp", "")
    user_id_raw = h.get("x-y-point-user-id", "")
    if not sig or not ts_raw or not user_id_raw:
        raise ValueError("Missing Y-Point caller identity headers")

    ts = int(ts_raw)
    current_ts = int(time.time()) if now is None else now
    if abs(current_ts - ts) > max_skew_seconds:
        raise ValueError("Y-Point signature timestamp expired")

    conn_id = h.get("x-y-point-connection-id", "")
    username_raw = h.get("x-y-point-username", "")
    tenant_id_raw = h.get("x-y-point-tenant-id", "")
    tenant_slug_raw = h.get("x-y-point-tenant-slug", "")
    employee_no_raw = h.get("x-y-point-employee-no", "")
    org_code_raw = h.get("x-y-point-org-code", "")

    if sig.startswith("v2="):
        canonical = (
            f"v2:{ts}:{conn_id}:{user_id_raw}:{username_raw}:"
            f"{tenant_id_raw}:{tenant_slug_raw}:{employee_no_raw}:{org_code_raw}"
        )
        expected = "v2=" + hmac.new(signing_key.encode("utf-8"), canonical.encode("utf-8"), hashlib.sha256).hexdigest()
    elif sig.startswith("v1="):
        canonical = f"v1:{ts}:{conn_id}:{user_id_raw}:{username_raw}"
        expected = "v1=" + hmac.new(signing_key.encode("utf-8"), canonical.encode("utf-8"), hashlib.sha256).hexdigest()
    else:
        raise ValueError("Unsupported Y-Point signature version")

    if not hmac.compare_digest(sig, expected):
        raise ValueError("Invalid X-Y-Point-Signature")

    return {
        "user_id": int(user_id_raw),
        "username": urllib.parse.unquote(username_raw),
        "connection_id": int(conn_id) if conn_id else None,
        "tenant_id": int(tenant_id_raw) if tenant_id_raw else None,
        "tenant_slug": urllib.parse.unquote(tenant_slug_raw) if tenant_slug_raw else None,
        "employee_no": urllib.parse.unquote(employee_no_raw) if employee_no_raw else None,
        "org_code": urllib.parse.unquote(org_code_raw) if org_code_raw else None,
    }
```

以下两组确定性测试向量可直接写入各 MCP 服务的单元测试进行协议对拍（固定 `signing_key = "mcp-hmac-secret-key"`，`timestamp = 1700000000`）：

1. **全字段场景**（`user_id=2`、`username="alice"`、`connection_id=10`、`tenant_id=1`、`tenant_slug="default"`、`employee_no="E10086"`、`org_code="eng-core"`）：
   - 待签串：`v2:1700000000:10:2:alice:1:default:E10086:eng-core`
   - 期望 `x-y-point-signature`：`v2=23c1f86ddc7bbaf9571dd28c1aa719a071d71d9cf276287a70abeb3317a1e47d`
2. **缺省工号与组织编码场景**（`user_id=1`、`username="admin"`、`connection_id=2`、`tenant_id=1`、`tenant_slug="default"`，不发送 `x-y-point-employee-no` 与 `x-y-point-org-code`）：
   - 待签串：`v2:1700000000:2:1:admin:1:default::`
   - 期望 `x-y-point-signature`：`v2=3db4b8485da939854837820a5a6a9fa1cb1ff6355913e596b43a83cf2d9367b5`

## 4. 远端个人绑定 REST 派生协议（`/bindings/*`）

当连接采用 `pairing_code` 或 `oauth_redirect` 模式时，Y-Point 通过 `derive_remote_binding_base_url` 自动将规范化后的 MCP 地址末尾 `/mcp` 替换为 `/bindings` 作为绑定基地址（例如 `http://host:9543/mcp` 派生为 `http://host:9543/bindings`，`https://gw.example.com/elink/mcp` 派生为 `https://gw.example.com/elink/bindings`）。

**鉴权要求**：Y-Point 后端代理当前登录用户调用 `/bindings/*` 时，携带与运行态完全相同的**连接主密钥头 + `v2` 调用者身份签名头**；远端 MCP 服务必须复用同一套验签中间件校验合法性，并以验签后的 `user_id`（及可选 `tenant_id`）定位操作主体，禁止相信未签名的查询参数或请求体用户 ID。

三个标准接口契约如下（对应 `fetch_remote_user_binding_status`、`initiate_remote_user_binding`、`revoke_remote_user_binding`）：

1. **查询绑定状态**：`GET {binding_url}/status`
   - 返回 JSON 对象：
     ```json
     {
       "bound": true,
       "online": true,
       "account_label": "alice@example.com",
       "expires_at": null
     }
     ```
   - `bound` 必填布尔值；`online`、`account_label`、`expires_at` 均为可选字段（未知时可省略或返回 `null`）。
2. **发起个人绑定**：
   - `pairing_code` 模式：`POST {binding_url}/pair`，请求体 `{}`。
   - `oauth_redirect` 模式：`POST {binding_url}/authorize`，请求体 `{"redirect_uri": "https://..."}`（前端未传回跳地址时为 `{}`）。
   - 返回 JSON 对象（按模式填充相关字段）：
     ```json
     {
       "pairing_code": "PAIR-123456",
       "authorize_url": null,
       "ws_url": "wss://bridge.example.com/ws",
       "state": "state-abc",
       "expires_in": 300,
       "expires_at": "2026-12-16T09:40:00+08:00",
       "instruction": "请在本地客户端输入配对码完成绑定"
     }
     ```
3. **解除个人绑定**：`POST {binding_url}/unbind`
   - 返回 HTTP `204 No Content`，或返回 JSON `{"unbound": true}`（亦兼容 `{"revoked": true}` 或 `{"ok": true}`）。解绑成功后平台会自动取消该用户在该连接上的受影响在途 Run。

## 5. 工具读写注解、权限档位联动与错误码规范

### 5.1 工具目录同步限额与读写注解

- **目录同步限额**：单工具名 ≤ 128 字节、描述 ≤ 4 KiB、入参 `inputSchema` 与可选出参 `outputSchema` 均须 ≤ 16 KiB（出参必须为合法 Draft 2020-12 `object` Schema），且同一连接内工具名不可重复。
- **强制标注 `annotations.readOnlyHint`**：Y-Point 依据 `ToolAnnotations.readOnlyHint` 将工具分类为 `read` 或 `write`——仅显式声明 `readOnlyHint: true` 的工具判定为只读，**未声明或为 `false` 均按写工具处理**。
- **四层权限档位单调收窄**：平台沿 `Connection -> ResourceGrant -> AgentBinding -> CollabSpace` 四层执行 `read_only < controlled_write < auto_approve` 单调收窄：
  - `read_only`：所有工具对模型仍保持可见，只读工具放行，写工具在执行前直接返回结构化拒答而不下发远端；
  - `controlled_write`：只读工具自动放行，写工具必须经人工审批中断确认后方可执行；
  - `auto_approve`：读写工具均可直接执行（仍受调用方显式 `require_mcp_approval` 或部署级 `force_approval` 约束）。

### 5.2 错误状态码与可重试语义分离

为保证平台准确归类故障并避免误导模型放弃自愈，共享 MCP 服务必须清晰区分以下四类错误：

1. **通道鉴权或签名失败**：返回 **HTTP `401`**（平台归类为 `authentication_failed`，提示工具服务认证失败或拒绝访问）。
2. **用户未完成个人绑定或终端离线**：明确区分“未绑定个人账号”与“个人客户端/扩展离线”，提示用户前往平台个人连接绑定页完成配对或上线终端。
3. **目标业务实体未获授权**：返回明确权限错误码（如 `PERMISSION_DENIED`，`retryable: false`），仅用于真正的权限策略拒绝场景。
4. **参数格式或 ID 类型误传**：当模型传入错误参数格式（例如把联系人 `user_id` 当成会话 `chat_id`）时，**严禁笼统返回 `PERMISSION_DENIED`（`retryable: false`）**，应优先在服务端安全归一化，或明确返回 `INVALID_ARGUMENT` / `USAGE_ERROR` 且设置 `retryable: true`，并在错误信息中说明正确格式与前置查询工具，让模型能够自主纠偏重试。
