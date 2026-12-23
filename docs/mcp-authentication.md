# 共享 MCP 鉴权

[文档总览](README.md) · [工具装配与 MCP](tools-and-mcp.md)

当一个 MCP 服务需要同时服务多位用户（例如个人终端桥接或企业内部业务系统）时，服务端必须知道当前是谁在调用，而且不能让“同步工具列表”的请求混进来执行业务操作。本规范定义了 Loom 对外发出的通用 `x-agent-*` 身份透传头、HMAC 签名算法和个人绑定接口契约。采用通用前缀后，平台更换品牌名不会影响外部 MCP 服务。

```mermaid
sequenceDiagram
    participant U as "用户 / 浏览器"
    participant L as "Agent 平台 (API / Worker)"
    participant M as "外部共享 MCP 服务"

    Note over L,M: "阶段一：同步工具目录（不带用户信息）"
    L->>M: "tools/list (连接主密钥 + x-agent-purpose: discovery)"
    M-->>L: "校验主密钥后仅放行元数据发现"

    Note over U,M: "阶段二：个人绑定与运行期调用（带完整 v2 签名）"
    U->>L: "查询或发起个人绑定"
    L->>M: "GET /bindings/status 或 POST /bindings/pair|authorize"
    M-->>L: "验签后按 user_id 返回状态或配对码"
    L->>M: "tools/call (主密钥或 4A 令牌 + x-agent-signature: v2=...)"
    M-->>L: "验签并通过时间戳防重放后返回结果"
```

## 1. 传输协议与五种绑定方式

只支持 **Streamable HTTP**（`transport = "streamable_http"`），不支持本地 stdio 或旧版 SSE。地址规范化会在 `pairing_code` / `oauth_redirect` 模式补齐 `/mcp` 后缀，其他模式在路径为空或 `/` 时默认补齐为 `/mcp`。

| 模式 | `user_binding_mode` | `propagate_user_identity` | 是否个人隔离 | 适用场景 |
| --- | --- | --- | --- | --- |
| 平台签名透传 | `none` | `true` | 是 | 企业自研共享 MCP，直接信任平台签名的租户、用户、工号与部门头 |
| 配对码绑定 | `pairing_code` | 强制 `true` | 是 | 需把个人客户端或浏览器扩展绑定到平台账号，经 `/bindings/*` 配对 |
| 远端 OAuth 授权 | `oauth_redirect` | 强制 `true` | 是 | MCP 服务端托管第三方 OAuth 令牌，经 `/bindings/authorize` 跳转授权 |
| 平台托管个人密钥 | `user_secret` | 禁止（`false`） | 是 | 零改造接第三方 MCP，每位用户加密保存自己的 PAT / API Key |
| 上游 4A 令牌直透 | `upstream_4a_token` | 可选 | 是 | 运行时把用户的 4A 令牌放进认证头；同时开启签名透传时仍用连接主密钥签名 |
| 纯静态共享连接 | `none` | `false` | 否 | 所有人共用静态凭据；非所有者调用写工具会自动要求人工审批 |

## 2. 通道鉴权与请求阶段隔离

- **基础认证**：支持 `bearer`（`Authorization: Bearer <conn_key>`）和 `api_key`（默认 `X-API-Key: <conn_key>`）。开启 `propagate_user_identity=true` 时必须配置非空 `conn_key`，它同时作为 HMAC 签名密钥。
- **保留头限制**：自定义请求头禁止使用 `authorization`、`proxy-authorization`、`host`、`cookie`、`set-cookie`、`origin`、`referer`、`user-agent` 以及 `mcp-*`、`sec-*`、`proxy-*`、`x-forwarded-*`、`forwarded*`、`x-agent-*` 前缀。单连接请求头总数最多 24 项，总大小最多 16 KiB。
- **严格区分发现与运行**：
  - **目录发现**携带连接主密钥和 `x-agent-purpose: discovery`，不带用户身份和签名。服务端只允许放行 `initialize`、`notifications/initialized`、`tools/list`，禁止凭这个头放行 `tools/call` 或 `/bindings/*`。
  - **运行调用与个人绑定**必须同时校验通道主密钥和 `x-agent-signature`，任一失败返回 HTTP `401`。

## 3. 通用 `x-agent-*` 签名协议（`v2`）

### 请求头清单

| 请求头 | 是否必填 | 说明 |
| --- | --- | --- |
| `x-agent-timestamp` | 是 | Unix 秒级时间戳，服务端建议校验误差不超过 `±300` 秒 |
| `x-agent-connection-id` | 否 | 平台侧连接 ID；未发送时拼接空串 `""` |
| `x-agent-user-id` | 是 | 平台用户主键 |
| `x-agent-username` | 是 | 经 `urllib.parse.quote(val, safe="-_.~")` 编码的用户名 |
| `x-agent-tenant-id` | `v2` 存在时发送 | 当前租户 ID |
| `x-agent-tenant-slug` | `v2` 非空时发送 | URL 编码的租户标识 |
| `x-agent-employee-no` | `v2` 非空时发送 | URL 编码的员工工号；为空时不发送 |
| `x-agent-org-code` | `v2` 非空时发送 | URL 编码的主部门编码；为空时不发送 |
| `x-agent-signature` | 是 | `v2=<hex>` 或 `v1=<hex>` 小写 HMAC-SHA256 摘要 |

### 签名公式与两条注意

- **`v2` 待签串（共 9 段，冒号分隔）**：
  ```text
  v2:{timestamp}:{connection_id}:{user_id}:{username_raw}:{tenant_id}:{tenant_slug_raw}:{employee_no_raw}:{org_code_raw}
  ```
- **`v1` 待签串（共 5 段，冒号分隔）**：
  ```text
  v1:{timestamp}:{connection_id}:{user_id}:{username_raw}
  ```

实现验签时务必注意两点：一是缺省字段虽然不发 Header，但拼接时仍要用空串 `""` 占位并保留冒号；二是一定先按请求头里的原始 URL 编码值做 `hmac.compare_digest` 校验，通过后再做 `unquote` 解码。

在多人协作空间、子代理委派和自动化场景中，所有个人隔离连接始终透传真实触发人（无人值守定时任务回退自动化所有者）；纯静态共享连接才沿用委托凭据主体。

### Python 参考验签实现

```python
import hashlib
import hmac
import time
import urllib.parse
from collections.abc import Mapping


def verify_caller_identity(
    headers: Mapping[str, str],
    signing_key: str,
    *,
    max_skew_seconds: int = 300,
    now: int | None = None,
) -> dict[str, str | int | None]:
    h = {k.lower(): v for k, v in headers.items()}
    sig = h.get("x-agent-signature", "")
    ts_raw = h.get("x-agent-timestamp", "")
    user_id_raw = h.get("x-agent-user-id", "")
    if not sig or not ts_raw or not user_id_raw:
        raise ValueError("Missing caller identity headers")

    ts = int(ts_raw)
    current_ts = int(time.time()) if now is None else now
    if abs(current_ts - ts) > max_skew_seconds:
        raise ValueError("Signature timestamp expired")

    conn_id = h.get("x-agent-connection-id", "")
    username_raw = h.get("x-agent-username", "")
    tenant_id_raw = h.get("x-agent-tenant-id", "")
    tenant_slug_raw = h.get("x-agent-tenant-slug", "")
    employee_no_raw = h.get("x-agent-employee-no", "")
    org_code_raw = h.get("x-agent-org-code", "")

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
        raise ValueError("Unsupported signature version")

    if not hmac.compare_digest(sig, expected):
        raise ValueError("Invalid signature")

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

### 对拍测试向量

固定 `signing_key = "mcp-hmac-secret-key"`、`timestamp = 1700000000`：

1. **全字段**（`user_id=2`、`username="alice"`、`connection_id=10`、`tenant_id=1`、`tenant_slug="default"`、`employee_no="E10086"`、`org_code="eng-core"`）：
   - 待签串：`v2:1700000000:10:2:alice:1:default:E10086:eng-core`
   - 签名：`v2=23c1f86ddc7bbaf9571dd28c1aa719a071d71d9cf276287a70abeb3317a1e47d`
2. **缺省工号与部门**（`user_id=1`、`username="admin"`、`connection_id=2`、`tenant_id=1`、`tenant_slug="default"`）：
   - 待签串：`v2:1700000000:2:1:admin:1:default::`
   - 签名：`v2=3db4b8485da939854837820a5a6a9fa1cb1ff6355913e596b43a83cf2d9367b5`

## 4. 远端个人绑定接口（`/bindings/*`）

`pairing_code` 和 `oauth_redirect` 模式下，平台会把规范化 MCP 地址末尾的 `/mcp` 替换为 `/bindings` 作为基地址，并携带同样的通道主密钥和 `v2` 签名头调用以下三个接口：

- **查状态**：`GET {binding_url}/status`，返回 `{"bound": true, "online": true, "account_label": "alice@example.com", "expires_at": null}`（仅 `bound` 必填）。
- **发起绑定**：`pairing_code` 调用 `POST {binding_url}/pair`（请求体 `{}`）；`oauth_redirect` 调用 `POST {binding_url}/authorize`（请求体 `{"redirect_uri": "..."}`）。返回 `pairing_code` / `authorize_url` / `ws_url` / `state` / `expires_in` / `expires_at` / `instruction` 中的适用字段。
- **解绑**：`POST {binding_url}/unbind`，返回 `204` 或 `{"unbound": true}`（兼容 `revoked`、`ok`）。解绑后平台会取消该用户在该连接上受影响的在途任务。

## 5. 目录限额与错误语义

- 同步单个工具时，名称最多 128 字节，描述最多 4 KiB，入参与可选出参 Schema 各最多 16 KiB（出参须为 Draft 2020-12 `object`）。只有显式声明 `annotations.readOnlyHint: true` 的工具算只读，其他一律按写工具管控。
- 返回错误时请明确区分四类：鉴权或签名失败返回 HTTP `401`；未绑定或终端离线单独提示去绑定/上线；真正的越权返回 `PERMISSION_DENIED`（`retryable: false`）；模型把参数格式或 ID 类型传错时不要返回 `PERMISSION_DENIED`，应返回 `INVALID_ARGUMENT`（`retryable: true`）并说明正确格式，好让模型自己改参数重试。

## 源码与配置速查

- 协议与签名实现：[app/services/mcp/client.py](../app/services/mcp/client.py)、[app/services/mcp/policy.py](../app/services/mcp/policy.py)、[app/services/mcp/connections.py](../app/services/mcp/connections.py)、[app/services/mcp/tool_source.py](../app/services/mcp/tool_source.py)
- 路由与契约：[app/api/v2/mcp_connections.py](../app/api/v2/mcp_connections.py)、[app/schemas/mcp_connection.py](../app/schemas/mcp_connection.py)、[app/core/enums/mcp.py](../app/core/enums/mcp.py)
