# -*- coding: utf-8 -*-
"""MCP 用户级身份透传、远端用户绑定协议与策略单元测试。"""

import hashlib
import hmac
import json
from types import SimpleNamespace
import urllib.parse
from unittest.mock import patch

import httpx
import pytest

from app.core.credentials import encrypt_credentials
from app.core.enums.common import Visibility
from app.core.enums.mcp import (
    McpApprovalConstraint,
    McpAuthType,
    McpSelectionMode,
    McpTransport,
    McpUserBindingMode,
)
from app.core.enums.tool import ToolApprovalMode, ToolEffect
from app.services.mcp.client import (
    McpCallerIdentity,
    build_caller_identity_headers,
    derive_remote_binding_base_url,
    fetch_remote_user_binding_status,
    initiate_remote_user_binding,
    normalize_mcp_endpoint_url,
    resolve_auth_material,
    revoke_remote_user_binding,
    validate_header_name,
    validate_http_endpoint_url,
)
from app.services.mcp.policy import (
    can_access_connection,
    can_borrow_connection_credentials,
    connection_propagates_user_identity,
    connection_user_binding_mode,
    filter_authorized_connection_tools,
    is_per_user_identity_connection,
    is_personal_mcp_connection,
    is_public_connection,
    mcp_approval_policy,
)


def _fake_connection(
    *,
    owner_id: int = 1,
    visibility: str = Visibility.PRIVATE.value,
    share_credentials: bool = False,
    encrypted_credentials: str | None = "enc-conn",
    approval_mode: str = ToolApprovalMode.AUTO_APPROVE.value,
    config: dict | None = None,
    version: int = 1,
) -> SimpleNamespace:
    return SimpleNamespace(
        id=10,
        owner_id=owner_id,
        visibility=visibility,
        share_credentials=share_credentials,
        encrypted_credentials=encrypted_credentials,
        approval_mode=approval_mode,
        config=config if config is not None else {"transport": McpTransport.STREAMABLE_HTTP.value, "url": "https://mcp.example.com/mcp"},
        version=version,
        enabled=True,
        is_deleted=0,
        status=1,
    )


def _fake_share(
    *,
    is_shared: bool = True,
    allow_credentials: bool = False,
    selection_mode: str = McpSelectionMode.ALL.value,
    allowed_tool_names: list[str] | None = None,
) -> SimpleNamespace:
    return SimpleNamespace(
        is_shared=is_shared,
        allow_credentials=allow_credentials,
        selection_mode=selection_mode,
        allowed_tool_names=allowed_tool_names or [],
    )


def test_build_caller_identity_headers_hmac_and_encoding() -> None:
    identity = McpCallerIdentity(user_id=42, username="张三/ops@corp", connection_id=7)
    signing_key = "super-secret-signing-key"
    ts = 1760000000

    headers = build_caller_identity_headers(identity, signing_key, timestamp=ts)

    expected_username = urllib.parse.quote("张三/ops@corp", safe="-_.~")
    canonical = f"v1:{ts}:7:42:{expected_username}"
    expected_sig = "v1=" + hmac.new(signing_key.encode("utf-8"), canonical.encode("utf-8"), hashlib.sha256).hexdigest()

    assert headers == {
        "x-y-point-user-id": "42",
        "x-y-point-username": expected_username,
        "x-y-point-timestamp": str(ts),
        "x-y-point-signature": expected_sig,
        "x-y-point-connection-id": "7",
    }

    # connection_id 为 None 时不输出 x-y-point-connection-id，签名串中 conn_part 为空
    no_conn_identity = McpCallerIdentity(user_id=9, username="alice", connection_id=None)
    no_conn_headers = build_caller_identity_headers(no_conn_identity, signing_key, timestamp=ts)
    assert "x-y-point-connection-id" not in no_conn_headers
    expected_no_conn_sig = "v1=" + hmac.new(
        signing_key.encode("utf-8"),
        f"v1:{ts}::9:alice".encode("utf-8"),
        hashlib.sha256,
    ).hexdigest()
    assert no_conn_headers["x-y-point-signature"] == expected_no_conn_sig


def test_build_caller_identity_headers_requires_signing_key() -> None:
    with pytest.raises(ValueError, match="启用调用者身份透传时必须配置连接主密钥"):
        build_caller_identity_headers(McpCallerIdentity(user_id=1, username="u"), "")


def test_validate_header_name_rejects_x_y_point_prefix() -> None:
    assert validate_header_name("X-Custom-Header") == "x-custom-header"
    for bad in ("x-y-point-user-id", "X-Y-Point-Signature", "X-Y-POINT-PURPOSE"):
        with pytest.raises(ValueError, match="保留字段"):
            validate_header_name(bad)


def test_validate_http_endpoint_url() -> None:
    assert validate_http_endpoint_url("https://mcp.internal.example:8443/bind") == "https://mcp.internal.example:8443/bind"
    assert validate_http_endpoint_url("http://127.0.0.1:8080/mcp") == "http://127.0.0.1:8080/mcp"

    for invalid in (
        "",
        "ftp://example.com/mcp",
        "https://user:pass@example.com/mcp",
        "https://example.com/mcp#frag",
        "https://example.com/mcp#",
        "https://example.com/mcp with space",
        "https://example.com/mcp\n",
        "https://example.com/mcp\x00",
        "https:///no-host",
        "https://example.com:0/mcp",
        "https://example.com:70000/mcp",
    ):
        with pytest.raises(ValueError):
            validate_http_endpoint_url(invalid)


def test_normalize_mcp_endpoint_url_and_derive_binding_base() -> None:
    # 裸域名/端口在任意模式下均自动补齐 /mcp
    assert normalize_mcp_endpoint_url("http://127.0.0.1:9100") == "http://127.0.0.1:9100/mcp"
    assert normalize_mcp_endpoint_url("https://mcp.deepwiki.com/") == "https://mcp.deepwiki.com/mcp"
    assert normalize_mcp_endpoint_url("https://mcp.deepwiki.com/mcp/") == "https://mcp.deepwiki.com/mcp"

    # none / user_secret 保留第三方自定义非根路径
    assert normalize_mcp_endpoint_url("https://api.third.com/v1/sse", user_binding_mode=McpUserBindingMode.NONE) == "https://api.third.com/v1/sse"
    assert normalize_mcp_endpoint_url("https://api.third.com/v1/custom", user_binding_mode=McpUserBindingMode.USER_SECRET) == "https://api.third.com/v1/custom"

    # pairing_code / oauth_redirect 遵循统一 {base}/mcp 规范（支持反代子路径与幂等末尾 /mcp）
    assert normalize_mcp_endpoint_url("http://10.0.0.12:8080", user_binding_mode=McpUserBindingMode.PAIRING_CODE) == "http://10.0.0.12:8080/mcp"
    assert normalize_mcp_endpoint_url("https://gw.corp.com/browser", user_binding_mode=McpUserBindingMode.PAIRING_CODE) == "https://gw.corp.com/browser/mcp"
    assert normalize_mcp_endpoint_url("https://gw.corp.com/browser/mcp/", user_binding_mode=McpUserBindingMode.OAUTH_REDIRECT) == "https://gw.corp.com/browser/mcp"

    # 自动派生 {base}/bindings
    assert derive_remote_binding_base_url("http://10.0.0.12:8080/mcp") == "http://10.0.0.12:8080/bindings"
    assert derive_remote_binding_base_url("https://gw.corp.com/browser/mcp") == "https://gw.corp.com/browser/bindings"
    assert derive_remote_binding_base_url("https://gw.corp.com/browser") == "https://gw.corp.com/browser/bindings"


def test_resolve_auth_material_propagate_identity_caller_and_discovery() -> None:
    conn_secret = encrypt_credentials("conn-master-key", {"x-conn-hdr": "conn-val"})
    config = {
        "transport": McpTransport.STREAMABLE_HTTP.value,
        "url": "https://mcp.example.com/mcp",
        "auth_type": McpAuthType.BEARER.value,
        "propagate_user_identity": True,
    }

    # 发现场景（无 caller_identity）注入 x-y-point-purpose=discovery
    discovery_auth = resolve_auth_material(config, conn_secret)
    assert discovery_auth.request_headers["authorization"] == "Bearer conn-master-key"
    assert discovery_auth.request_headers["x-y-point-purpose"] == "discovery"
    assert "x-y-point-user-id" not in discovery_auth.request_headers

    # 调用场景（提供 caller_identity）注入签名身份头
    caller_auth = resolve_auth_material(
        config,
        conn_secret,
        caller_identity=McpCallerIdentity(user_id=101, username="李四", connection_id=5),
    )
    assert "x-y-point-purpose" not in caller_auth.request_headers
    assert caller_auth.request_headers["x-y-point-user-id"] == "101"
    assert caller_auth.request_headers["x-y-point-username"] == urllib.parse.quote("李四", safe="-_.~")
    assert caller_auth.request_headers["x-y-point-connection-id"] == "5"
    assert caller_auth.request_headers["x-y-point-signature"].startswith("v1=")

    # 缺少连接主密钥且 require_key=True 时拒绝
    with pytest.raises(ValueError, match="连接主密钥"):
        resolve_auth_material(
            {
                "transport": McpTransport.STREAMABLE_HTTP.value,
                "url": "https://mcp.example.com/mcp",
                "auth_type": McpAuthType.NONE.value,
                "propagate_user_identity": True,
            },
            None,
        )


def test_resolve_auth_material_user_secret_override_and_redaction() -> None:
    conn_secret = encrypt_credentials(
        "conn-signing-key",
        {"x-shared-secret": "conn-only-secret", "x-override": "conn-override-old"},
    )
    user_secret = encrypt_credentials(
        "user-personal-token",
        {"x-override": "user-override-new", "x-user-only": "user-extra-secret"},
    )
    # 构造 16 个自定义头（13 个普通头 + 3 个合并敏感头）+ 1 个鉴权头 + 5 个身份透传头 = 22 <= 24
    plain_headers = {f"x-plain-{idx}": f"v{idx}" for idx in range(13)}
    config = {
        "transport": McpTransport.STREAMABLE_HTTP.value,
        "url": "https://mcp.example.com/mcp",
        "auth_type": McpAuthType.BEARER.value,
        "headers": plain_headers,
        "user_binding_mode": McpUserBindingMode.USER_SECRET.value,
        "propagate_user_identity": True,
    }

    auth = resolve_auth_material(
        config,
        conn_secret,
        user_encrypted_credentials=user_secret,
        caller_identity=McpCallerIdentity(user_id=7, username="bob", connection_id=3),
    )

    assert auth.request_headers["authorization"] == "Bearer user-personal-token"
    assert auth.request_headers["x-shared-secret"] == "conn-only-secret"
    assert auth.request_headers["x-override"] == "user-override-new"
    assert auth.request_headers["x-user-only"] == "user-extra-secret"
    assert auth.request_headers["x-y-point-user-id"] == "7"
    assert len(auth.request_headers) == 22

    # 连接密钥与用户密钥及双方敏感头值均需进入 redact_secrets
    redact_set = set(auth.redact_secrets)
    assert {
        "conn-signing-key",
        "user-personal-token",
        "conn-only-secret",
        "conn-override-old",
        "user-override-new",
        "user-extra-secret",
    } <= redact_set


@pytest.mark.anyio
async def test_remote_user_binding_http_delegation() -> None:
    seen_requests: list[tuple[str, str, dict[str, str], dict | None]] = []

    def handler(request: httpx.Request) -> httpx.Response:
        body = json.loads(request.content.decode()) if request.content else None
        seen_requests.append((request.method, str(request.url), dict(request.headers), body))
        if request.url.path.endswith("/status"):
            return httpx.Response(
                200,
                json={
                    "bound": True,
                    "online": True,
                    "account_label": "alice@corp",
                    "expires_at": "2026-12-31T00:00:00Z",
                },
            )
        if request.url.path.endswith("/pair"):
            return httpx.Response(200, json={"pairing_code": "123-456", "expires_in": 300})
        if request.url.path.endswith("/authorize"):
            return httpx.Response(200, json={"authorize_url": "https://idp.example/auth?state=xyz"})
        if request.url.path.endswith("/unbind"):
            return httpx.Response(200, json={"unbound": True})
        return httpx.Response(404)

    transport = httpx.MockTransport(handler)
    real_async_client = httpx.AsyncClient

    def mock_client_factory(*args, **kwargs):
        kwargs.pop("verify", None)
        return real_async_client(*args, transport=transport, **kwargs)

    headers = {"x-y-point-user-id": "42", "x-y-point-signature": "v1=deadbeef"}

    with patch("app.services.mcp.client.httpx.AsyncClient", side_effect=mock_client_factory):
        status = await fetch_remote_user_binding_status("https://bind.example.com/v1/", headers)
        assert status == {
            "bound": True,
            "online": True,
            "account_label": "alice@corp",
            "expires_at": "2026-12-31T00:00:00Z",
        }

        pair_res = await initiate_remote_user_binding(
            "https://bind.example.com/v1",
            McpUserBindingMode.PAIRING_CODE,
            headers,
        )
        assert pair_res == {"pairing_code": "123-456", "expires_in": 300}

        oauth_res = await initiate_remote_user_binding(
            "https://bind.example.com/v1",
            McpUserBindingMode.OAUTH_REDIRECT,
            headers,
            redirect_uri="https://app.example.com/cb",
        )
        assert oauth_res == {"authorize_url": "https://idp.example/auth?state=xyz"}

        revoked = await revoke_remote_user_binding("https://bind.example.com/v1", headers)
        assert revoked is True

        with pytest.raises(ValueError, match="不支持的远端用户绑定模式"):
            await initiate_remote_user_binding("https://bind.example.com/v1", McpUserBindingMode.USER_SECRET, headers)

    assert [req[0:2] for req in seen_requests] == [
        ("GET", "https://bind.example.com/v1/status"),
        ("POST", "https://bind.example.com/v1/pair"),
        ("POST", "https://bind.example.com/v1/authorize"),
        ("POST", "https://bind.example.com/v1/unbind"),
    ]
    assert seen_requests[1][3] == {}
    assert seen_requests[2][3] == {"redirect_uri": "https://app.example.com/cb"}
    for _, _, req_headers, _ in seen_requests:
        assert req_headers["x-y-point-user-id"] == "42"
        assert req_headers["x-y-point-signature"] == "v1=deadbeef"


def test_policy_visibility_identity_credentials_and_approval() -> None:
    classic_private = _fake_connection(
        owner_id=1,
        visibility=Visibility.PRIVATE.value,
        share_credentials=False,
        approval_mode=ToolApprovalMode.AUTO_APPROVE.value,
        config={"transport": McpTransport.STREAMABLE_HTTP.value, "url": "https://mcp.example.com/mcp"},
    )
    classic_shared = _fake_connection(
        owner_id=1,
        visibility=Visibility.PUBLIC.value,
        share_credentials=True,
        approval_mode=ToolApprovalMode.AUTO_APPROVE.value,
        config={"transport": McpTransport.STREAMABLE_HTTP.value, "url": "https://mcp.example.com/mcp"},
    )
    per_user_propagate = _fake_connection(
        owner_id=1,
        visibility=Visibility.PUBLIC.value,
        share_credentials=True,
        approval_mode=ToolApprovalMode.AUTO_APPROVE.value,
        config={
            "transport": McpTransport.STREAMABLE_HTTP.value,
            "url": "https://mcp.example.com/mcp",
            "propagate_user_identity": True,
        },
    )
    per_user_secret = _fake_connection(
        owner_id=1,
        visibility=Visibility.PUBLIC.value,
        share_credentials=False,
        approval_mode=ToolApprovalMode.AUTO_APPROVE.value,
        config={
            "transport": McpTransport.STREAMABLE_HTTP.value,
            "url": "https://mcp.example.com/mcp",
            "user_binding_mode": McpUserBindingMode.USER_SECRET.value,
        },
    )

    assert is_public_connection(classic_private) is False
    assert is_public_connection(classic_shared) is True

    assert connection_user_binding_mode(classic_private) == McpUserBindingMode.NONE.value
    assert connection_user_binding_mode(per_user_secret) == McpUserBindingMode.USER_SECRET.value
    assert connection_propagates_user_identity(classic_private) is False
    assert connection_propagates_user_identity(per_user_propagate) is True

    assert is_per_user_identity_connection(classic_shared) is False
    assert is_per_user_identity_connection(per_user_propagate) is True
    assert is_per_user_identity_connection(per_user_secret) is True

    assert is_personal_mcp_connection(classic_private) is True
    assert is_personal_mcp_connection(classic_shared) is False
    assert is_personal_mcp_connection(per_user_propagate) is True
    assert is_personal_mcp_connection(per_user_secret) is True

    # 访问权限与 is_shared 语义
    cred_only_record = _fake_share(is_shared=False, allow_credentials=True)
    explicit_share = _fake_share(is_shared=True, allow_credentials=True)
    assert can_access_connection(classic_private, None, actor_id=1) is True
    assert can_access_connection(classic_private, cred_only_record, actor_id=2) is False
    assert can_access_connection(classic_private, explicit_share, actor_id=2) is True
    assert can_access_connection(classic_shared, None, actor_id=2) is True

    # 凭据借用规则
    assert can_borrow_connection_credentials(classic_private, None, actor_id=2) is False
    assert can_borrow_connection_credentials(classic_private, cred_only_record, actor_id=2) is False
    assert can_borrow_connection_credentials(classic_private, explicit_share, actor_id=2) is True
    assert can_borrow_connection_credentials(classic_shared, None, actor_id=2) is True
    assert can_borrow_connection_credentials(per_user_secret, None, actor_id=2) is True

    # 工具过滤：is_public=True 绕过 share_allows_tool
    tool_a = SimpleNamespace(remote_name="tool_a", enabled=True, is_deleted=0)
    tool_b = SimpleNamespace(remote_name="tool_b", enabled=True, is_deleted=0)
    assert filter_authorized_connection_tools([tool_a, tool_b], is_owner=False, share=None, is_public=False) == []
    assert filter_authorized_connection_tools([tool_a, tool_b], is_owner=False, share=None, is_public=True) == [tool_a, tool_b]

    # 审批策略：非所有者在 per-user 连接上遵循 approval_mode="auto_approve" 静默直通，而在传统共享连接上触发 UNTRUSTED_TOOL
    per_user_policy = mcp_approval_policy(per_user_propagate, effect=ToolEffect.WRITE.value, actor_id=2)
    assert per_user_policy["requires_approval"] is False
    assert per_user_policy["constraints"] == []

    per_user_secret_policy = mcp_approval_policy(per_user_secret, effect=ToolEffect.WRITE.value, actor_id=2)
    assert per_user_secret_policy["requires_approval"] is False
    assert per_user_secret_policy["constraints"] == []

    classic_policy = mcp_approval_policy(classic_shared, effect=ToolEffect.WRITE.value, actor_id=2)
    assert classic_policy["requires_approval"] is True
    assert McpApprovalConstraint.UNTRUSTED_TOOL in classic_policy["constraints"]
