# -*- coding: utf-8 -*-
"""公开 MCP 管理、scope 过滤与个人绑定（pairing_code / oauth_redirect / user_secret）API 集成测试。"""

from pathlib import Path
from unittest.mock import AsyncMock, patch

import httpx
import pytest

from app.core.enums.common import UserRole
from app.core.enums.governance import GranteeType, ResourceType
from app.models.governance import ResourceGrant
from app.services.auth.hooks import get_asset_publication_adapter
from tests.support.v2 import TestUserSpec, v2_test_env


async def _publish_and_grant(
    sessions,
    conn_id: int,
    *,
    actor_id: int,
    grantee_type: GranteeType = GranteeType.TENANT,
    grantee_id: str = "1",
) -> int:
    async with sessions.begin() as db:
        adapter = get_asset_publication_adapter(ResourceType.MCP_CONNECTION)
        assert adapter is not None
        ver, snap, sha = await adapter.capture_publish_snapshot(db, conn_id)
        await adapter.commit_publication(db, conn_id, target_version=ver, snapshot=snap, snapshot_sha256=sha)
        grant = ResourceGrant(
            tenant_id=1,
            resource_type=ResourceType.MCP_CONNECTION.value,
            resource_id=conn_id,
            grantee_type=grantee_type.value,
            grantee_id=grantee_id,
            granted_by_user_id=actor_id,
            policy_payload={"selection_mode": "all"},
        )
        db.add(grant)
        await db.flush()
        return grant.id


@pytest.mark.anyio
async def test_public_mcp_admin_guardrails_validation_and_uniqueness(tmp_path: Path):
    async with v2_test_env(
        tmp_path,
        db_name="mcp-public-guardrails.db",
        users=(
            TestUserSpec(id=1, username="admin1", role=UserRole.ADMIN),
            TestUserSpec(id=2, username="admin2", role=UserRole.ADMIN),
            TestUserSpec(id=3, username="member1", role=UserRole.USER),
        ),
    ) as env:
        client = env.client
        h_admin1 = env.auth("admin1")
        h_admin2 = env.auth("admin2")
        h_member = env.auth("member1")

        # 1. visibility 写字段已废弃（422）；普通用户禁止创建 propagate_user_identity / pairing_code / oauth_redirect（403）
        r_pub = await client.post(
            "/api/v2/mcp-connections",
            headers=h_member,
            json={
                "name": "member-pub",
                "url": "https://mcp.example.com/mcp",
                "visibility": "public",
            },
        )
        assert r_pub.status_code == 422, r_pub.text

        r_prop = await client.post(
            "/api/v2/mcp-connections",
            headers=h_member,
            json={
                "name": "member-prop",
                "url": "https://mcp.example.com/mcp",
                "auth_type": "bearer",
                "secret": "key-1",
                "propagate_user_identity": True,
            },
        )
        assert r_prop.status_code == 403, r_prop.text

        r_pair = await client.post(
            "/api/v2/mcp-connections",
            headers=h_member,
            json={
                "name": "member-pair",
                "url": "https://mcp.example.com",
                "auth_type": "bearer",
                "secret": "key-1",
                "user_binding_mode": "pairing_code",
            },
        )
        assert r_pair.status_code == 403, r_pair.text

        # 普通用户可创建私有连接，但更新传入 visibility 会被 422 拦截，开启 propagate_user_identity 被 403 拦截
        priv = await client.post(
            "/api/v2/mcp-connections",
            headers=h_member,
            json={
                "name": "member-priv",
                "url": "https://mcp.example.com/mcp",
            },
        )
        assert priv.status_code == 201, priv.text
        priv_id = priv.json()["id"]
        priv_etag = priv.headers["etag"]

        r_upd_pub = await client.post(
            f"/api/v2/mcp-connections/{priv_id}/update",
            headers={**h_member, "If-Match": priv_etag},
            json={"visibility": "public"},
        )
        assert r_upd_pub.status_code == 422, r_upd_pub.text

        r_upd_prop = await client.post(
            f"/api/v2/mcp-connections/{priv_id}/update",
            headers={**h_member, "If-Match": priv_etag},
            json={"auth_type": "bearer", "secret": "k", "propagate_user_identity": True},
        )
        assert r_upd_prop.status_code == 403, r_upd_prop.text

        # 2. 参数组合校验错误
        # 传入已移除的 binding_url 应被 extra="forbid" 拦截（422）
        r_extra_binding_url = await client.post(
            "/api/v2/mcp-connections",
            headers=h_admin1,
            json={
                "name": "pub-pair-extra",
                "url": "https://mcp.example.com",
                "auth_type": "bearer",
                "secret": "sign-key",
                "user_binding_mode": "pairing_code",
                "binding_url": "https://bind.example.com",
            },
        )
        assert r_extra_binding_url.status_code == 422, r_extra_binding_url.text

        # pairing_code 缺少主密钥（隐含开启 propagate_user_identity）应 400
        r_pair_no_key = await client.post(
            "/api/v2/mcp-connections",
            headers=h_admin1,
            json={
                "name": "pub-pair-no-key",
                "url": "https://mcp.example.com",
                "auth_type": "none",
                "user_binding_mode": "pairing_code",
            },
        )
        assert r_pair_no_key.status_code == 400, r_pair_no_key.text

        # user_secret 与 propagate_user_identity 互斥
        r_secret_prop = await client.post(
            "/api/v2/mcp-connections",
            headers=h_admin1,
            json={
                "name": "pub-secret-prop",
                "url": "https://mcp.example.com/mcp",
                "auth_type": "bearer",
                "secret": "sign-key",
                "propagate_user_identity": True,
                "user_binding_mode": "user_secret",
            },
        )
        assert r_secret_prop.status_code == 400, r_secret_prop.text

        # propagate_user_identity=True 但无主密钥或 auth_type=none
        r_prop_no_key = await client.post(
            "/api/v2/mcp-connections",
            headers=h_admin1,
            json={
                "name": "pub-prop-nokey",
                "url": "https://mcp.example.com/mcp",
                "auth_type": "none",
                "propagate_user_identity": True,
            },
        )
        assert r_prop_no_key.status_code == 400, r_prop_no_key.text

        # 3. 管理员成功创建四种模式的连接并经发布+租户授权公开（pairing_code/oauth 自动隐含开启身份透传与 /mcp 归一化）
        c_none = await client.post(
            "/api/v2/mcp-connections",
            headers=h_admin1,
            json={
                "name": "pub-static",
                "url": "https://mcp.example.com",
                "auth_type": "bearer",
                "secret": "shared-key",
                "share_credentials": True,
            },
        )
        assert c_none.status_code == 201, c_none.text
        assert c_none.json()["visibility"] == "private"
        assert c_none.json()["share_credentials"] is True
        assert c_none.json()["url"] == "https://mcp.example.com/mcp"
        await _publish_and_grant(env.sessions, c_none.json()["id"], actor_id=1)

        c_pair = await client.post(
            "/api/v2/mcp-connections",
            headers=h_admin1,
            json={
                "name": "pub-pair",
                "url": "https://mcp.example.com/pair",
                "auth_type": "bearer",
                "secret": "signing-key-pair",
                "user_binding_mode": "pairing_code",
                "share_credentials": True,
            },
        )
        assert c_pair.status_code == 201, c_pair.text
        pair_data = c_pair.json()
        assert pair_data["share_credentials"] is False
        assert pair_data["propagate_user_identity"] is True
        assert pair_data["url"] == "https://mcp.example.com/pair/mcp"
        assert "binding_url" not in pair_data
        await _publish_and_grant(env.sessions, pair_data["id"], actor_id=1)

        c_oauth = await client.post(
            "/api/v2/mcp-connections",
            headers=h_admin1,
            json={
                "name": "pub-oauth",
                "url": "https://mcp.example.com/oauth",
                "auth_type": "api_key",
                "api_key_header": "X-Gateway-Key",
                "secret": "signing-key-oauth",
                "user_binding_mode": "oauth_redirect",
            },
        )
        assert c_oauth.status_code == 201, c_oauth.text
        assert c_oauth.json()["propagate_user_identity"] is True
        assert c_oauth.json()["url"] == "https://mcp.example.com/oauth/mcp"
        await _publish_and_grant(env.sessions, c_oauth.json()["id"], actor_id=1)

        c_secret = await client.post(
            "/api/v2/mcp-connections",
            headers=h_admin1,
            json={
                "name": "pub-secret",
                "url": "https://mcp.example.com/secret",
                "auth_type": "bearer",
                "user_binding_mode": "user_secret",
                "share_credentials": True,
            },
        )
        assert c_secret.status_code == 201, c_secret.text
        assert c_secret.json()["share_credentials"] is False
        assert c_secret.json()["url"] == "https://mcp.example.com/secret"
        await _publish_and_grant(env.sessions, c_secret.json()["id"], actor_id=1)

        # 4. 同一所有者同名连接冲突（409），另一管理员可独立创建同名私有连接
        dup_same = await client.post(
            "/api/v2/mcp-connections",
            headers=h_admin1,
            json={"name": "pub-static", "url": "https://mcp2.example.com/static"},
        )
        assert dup_same.status_code == 409, dup_same.text
        other_admin_conn = await client.post(
            "/api/v2/mcp-connections",
            headers=h_admin2,
            json={"name": "pub-static", "url": "https://mcp2.example.com/static"},
        )
        assert other_admin_conn.status_code == 201, other_admin_conn.text

        # 5. 非所有者查看已发布并授权的公开连接详情：隐藏 url，can_edit=False
        member_view = await client.get(f"/api/v2/mcp-connections/{pair_data['id']}", headers=h_member)
        assert member_view.status_code == 200, member_view.text
        mv = member_view.json()
        assert mv["can_edit"] is False
        assert mv["url"] is None
        assert "binding_url" not in mv
        assert mv["visibility"] == "public"
        assert mv["user_binding_mode"] == "pairing_code"
        assert mv["propagate_user_identity"] is True

        # 6. 撤销发布后非所有者立即不可见（404）
        async with env.sessions.begin() as db:
            adapter = get_asset_publication_adapter(ResourceType.MCP_CONNECTION)
            assert adapter is not None
            await adapter.clear_publication(db, pair_data["id"])
        assert (await client.get(f"/api/v2/mcp-connections/{pair_data['id']}", headers=h_member)).status_code == 404


@pytest.mark.anyio
async def test_scopes_and_user_secret_does_not_leak_into_shares(tmp_path: Path):
    async with v2_test_env(
        tmp_path,
        db_name="mcp-scopes-isolation.db",
        users=(
            TestUserSpec(id=1, username="admin", role=UserRole.ADMIN),
            TestUserSpec(id=2, username="alice", role=UserRole.USER),
            TestUserSpec(id=3, username="bob", role=UserRole.USER),
        ),
    ) as env:
        client = env.client
        h_admin = env.auth("admin")
        h_alice = env.auth("alice")
        h_bob = env.auth("bob")

        # 管理员创建一个公开 user_secret 连接、一个公开免绑定连接、一个私有连接（共享给 alice）
        pub_secret = (
            await client.post(
                "/api/v2/mcp-connections",
                headers=h_admin,
                json={
                    "name": "pub-github",
                    "url": "https://mcp.example.com/github",
                    "auth_type": "bearer",
                    "user_binding_mode": "user_secret",
                },
            )
        ).json()
        await _publish_and_grant(env.sessions, pub_secret["id"], actor_id=1)

        pub_static_resp = await client.post(
            "/api/v2/mcp-connections",
            headers=h_admin,
            json={
                "name": "pub-docs",
                "url": "https://mcp.example.com/docs",
            },
        )
        assert pub_static_resp.status_code == 201, pub_static_resp.text
        await _publish_and_grant(env.sessions, pub_static_resp.json()["id"], actor_id=1)

        priv_shared = (
            await client.post(
                "/api/v2/mcp-connections",
                headers=h_admin,
                json={
                    "name": "priv-shared",
                    "url": "https://mcp.example.com/priv",
                },
            )
        ).json()
        # 给 alice 显式共享 priv_shared（发布 + 用户级 ResourceGrant）
        await _publish_and_grant(
            env.sessions,
            priv_shared["id"],
            actor_id=1,
            grantee_type=GranteeType.USER,
            grantee_id="2",
        )

        # alice 在 pub-github 上保存个人凭据（写入独立 McpUserCredential 表）
        sec_save = await client.post(
            f"/api/v2/mcp-connections/{pub_secret['id']}/binding/secret",
            headers=h_alice,
            json={"secret": "ghp_alice_123", "sensitive_headers": {"X-Org": "acme"}},
        )
        assert sec_save.status_code == 200, sec_save.text
        sec_body = sec_save.json()
        assert sec_body["bound"] is True
        assert sec_body["has_user_credentials"] is True
        assert sec_body["sensitive_header_names"] == ["x-org"]

        # 旧 /shares 列表路由已下线（404）
        shares_list = await client.get(f"/api/v2/mcp-connections/{pub_secret['id']}/shares", headers=h_admin)
        assert shares_list.status_code == 404

        # 关键隔离验证 2：alice 的 scope=shared 只包含 priv-shared，不包含 pub-github
        alice_shared = await client.get("/api/v2/mcp-connections?scope=shared", headers=h_alice)
        assert alice_shared.status_code == 200
        assert [x["name"] for x in alice_shared.json()["items"]] == ["priv-shared"]

        # scope=public 返回两个公开连接，且 pub-github 上 alice 的 has_user_credentials=True、bob 为 False
        alice_public = await client.get("/api/v2/mcp-connections?scope=public", headers=h_alice)
        assert alice_public.status_code == 200
        pub_by_name = {x["name"]: x for x in alice_public.json()["items"]}
        assert set(pub_by_name) == {"pub-github", "pub-docs"}
        assert pub_by_name["pub-github"]["has_user_credentials"] is True
        assert pub_by_name["pub-docs"]["has_user_credentials"] is False

        bob_public = await client.get("/api/v2/mcp-connections?scope=public", headers=h_bob)
        assert bob_public.status_code == 200
        bob_by_name = {x["name"]: x for x in bob_public.json()["items"]}
        assert bob_by_name["pub-github"]["has_user_credentials"] is False

        # scope=bindable 仅返回 user_binding_mode != "none" 的连接（pub-github）
        alice_bindable = await client.get("/api/v2/mcp-connections?scope=bindable", headers=h_alice)
        assert alice_bindable.status_code == 200
        assert [x["name"] for x in alice_bindable.json()["items"]] == ["pub-github"]

        # scope=all 包含 priv-shared + 两个 public
        alice_all = await client.get("/api/v2/mcp-connections?scope=all", headers=h_alice)
        assert alice_all.status_code == 200
        assert {x["name"] for x in alice_all.json()["items"]} == {"pub-github", "pub-docs", "priv-shared"}

        # 关键隔离验证 3：在已有 user_secret 行的公开连接上授予并撤销用户级显式共享，个人凭据仍完整保留
        user_grant_id = await _publish_and_grant(
            env.sessions,
            pub_secret["id"],
            actor_id=1,
            grantee_type=GranteeType.USER,
            grantee_id="2",
        )
        async with env.sessions.begin() as db:
            grant_row = await db.get(ResourceGrant, user_grant_id)
            assert grant_row is not None
            grant_row.is_deleted = 1
            await db.flush()
        alice_status = await client.get(f"/api/v2/mcp-connections/{pub_secret['id']}/binding", headers=h_alice)
        assert alice_status.status_code == 200
        assert alice_status.json()["bound"] is True
        assert alice_status.json()["has_user_credentials"] is True

        # alice 清空个人凭据，bob 不受影响
        bob_save = await client.post(
            f"/api/v2/mcp-connections/{pub_secret['id']}/binding/secret",
            headers=h_bob,
            json={"secret": "ghp_bob_456"},
        )
        assert bob_save.status_code == 200 and bob_save.json()["bound"] is True

        alice_clear = await client.post(
            f"/api/v2/mcp-connections/{pub_secret['id']}/binding/secret",
            headers=h_alice,
            json={"clear_credentials": True},
        )
        assert alice_clear.status_code == 200
        assert alice_clear.json()["bound"] is False
        assert alice_clear.json()["has_user_credentials"] is False
        assert alice_clear.json()["sensitive_header_names"] == []

        bob_status = await client.get(f"/api/v2/mcp-connections/{pub_secret['id']}/binding", headers=h_bob)
        assert bob_status.status_code == 200 and bob_status.json()["bound"] is True

        # bob 通过 /binding/unbind 解绑 user_secret
        bob_unbind = await client.post(f"/api/v2/mcp-connections/{pub_secret['id']}/binding/unbind", headers=h_bob)
        assert bob_unbind.status_code == 200
        assert bob_unbind.json() == {"connection_id": pub_secret["id"], "mode": "user_secret", "unbound": True}
        bob_status_after = await client.get(f"/api/v2/mcp-connections/{pub_secret['id']}/binding", headers=h_bob)
        assert bob_status_after.json()["bound"] is False
        assert bob_status_after.json()["has_user_credentials"] is False


@pytest.mark.anyio
async def test_remote_binding_flows_pairing_code_and_oauth_redirect(tmp_path: Path):
    async with v2_test_env(
        tmp_path,
        db_name="mcp-remote-bindings.db",
        users=(
            TestUserSpec(id=1, username="admin", role=UserRole.ADMIN),
            TestUserSpec(id=2, username="alice", role=UserRole.USER),
        ),
    ) as env:
        client = env.client
        h_admin = env.auth("admin")
        h_alice = env.auth("alice")

        pair_conn = (
            await client.post(
                "/api/v2/mcp-connections",
                headers=h_admin,
                json={
                    "name": "local-bridge",
                    "url": "https://bridge.example.com",
                    "auth_type": "bearer",
                    "secret": "bridge-signing-secret",
                    "user_binding_mode": "pairing_code",
                },
            )
        ).json()
        assert pair_conn["url"] == "https://bridge.example.com/mcp"
        assert pair_conn["propagate_user_identity"] is True
        await _publish_and_grant(env.sessions, pair_conn["id"], actor_id=1)

        oauth_conn = (
            await client.post(
                "/api/v2/mcp-connections",
                headers=h_admin,
                json={
                    "name": "feishu-mcp",
                    "url": "https://feishu-mcp.example.com/gateway",
                    "auth_type": "bearer",
                    "secret": "feishu-signing-secret",
                    "user_binding_mode": "oauth_redirect",
                },
            )
        ).json()
        assert oauth_conn["url"] == "https://feishu-mcp.example.com/gateway/mcp"
        assert oauth_conn["propagate_user_identity"] is True
        await _publish_and_grant(env.sessions, oauth_conn["id"], actor_id=1)

        # 1. pairing_code: /binding, /binding/start, /binding/unbind（验证自动派生 {base}/bindings）
        captured_headers: list[dict[str, str]] = []
        captured_binding_urls: list[str] = []

        async def fake_fetch_status(binding_url, request_headers, *, timeout_seconds=10.0):
            captured_binding_urls.append(binding_url)
            captured_headers.append(dict(request_headers))
            return {"bound": True, "online": True, "account_label": "alice-macbook", "expires_at": None}

        async def fake_initiate(binding_url, mode, request_headers, *, redirect_uri=None, timeout_seconds=10.0):
            captured_binding_urls.append(binding_url)
            captured_headers.append(dict(request_headers))
            if str(mode) == "pairing_code":
                return {
                    "pairing_code": "PAIR-998877",
                    "ws_url": "wss://bridge.example.com/ws",
                    "expires_in": 300,
                    "instruction": "在本地客户端输入配对码",
                }
            return {
                "authorize_url": f"https://open.feishu.cn/auth?redirect_uri={redirect_uri}",
                "state": "st-123",
                "expires_in": 600,
            }

        async def fake_revoke(binding_url, request_headers, *, timeout_seconds=10.0):
            captured_binding_urls.append(binding_url)
            captured_headers.append(dict(request_headers))
            return True

        with (
            patch("app.services.mcp.connections.fetch_remote_user_binding_status", new=AsyncMock(side_effect=fake_fetch_status)),
            patch("app.services.mcp.connections.initiate_remote_user_binding", new=AsyncMock(side_effect=fake_initiate)),
            patch("app.services.mcp.connections.revoke_remote_user_binding", new=AsyncMock(side_effect=fake_revoke)),
        ):
            st = await client.get(f"/api/v2/mcp-connections/{pair_conn['id']}/binding", headers=h_alice)
            assert st.status_code == 200, st.text
            assert st.json()["mode"] == "pairing_code"
            assert st.json()["bound"] is True
            assert st.json()["online"] is True
            assert st.json()["account_label"] == "alice-macbook"

            started = await client.post(f"/api/v2/mcp-connections/{pair_conn['id']}/binding/start", headers=h_alice)
            assert started.status_code == 200, started.text
            assert started.json()["pairing_code"] == "PAIR-998877"
            assert started.json()["ws_url"] == "wss://bridge.example.com/ws"
            assert started.json()["expires_in"] == 300

            oauth_started = await client.post(
                f"/api/v2/mcp-connections/{oauth_conn['id']}/binding/start",
                headers=h_alice,
                json={"redirect_uri": "https://app.example.com/cb"},
            )
            assert oauth_started.status_code == 200, oauth_started.text
            assert oauth_started.json()["mode"] == "oauth_redirect"
            assert oauth_started.json()["authorize_url"] == "https://open.feishu.cn/auth?redirect_uri=https://app.example.com/cb"
            assert oauth_started.json()["state"] == "st-123"

            unbound = await client.post(f"/api/v2/mcp-connections/{pair_conn['id']}/binding/unbind", headers=h_alice)
            assert unbound.status_code == 200, unbound.text
            assert unbound.json() == {"connection_id": pair_conn["id"], "mode": "pairing_code", "unbound": True}

        # 校验派生绑定地址与 HMAC 签名头确实注入
        assert captured_binding_urls == [
            "https://bridge.example.com/bindings",
            "https://bridge.example.com/bindings",
            "https://feishu-mcp.example.com/gateway/bindings",
            "https://bridge.example.com/bindings",
        ]
        assert len(captured_headers) == 4
        for hdrs in captured_headers:
            assert hdrs["x-y-point-user-id"] == "2"
            assert hdrs["x-y-point-username"] == "alice"
            assert hdrs["x-y-point-tenant-id"] == "1"
            assert hdrs["x-y-point-signature"].startswith("v2=")
            assert "x-y-point-timestamp" in hdrs
            assert "x-y-point-connection-id" in hdrs

        # 2. 远端 HTTP 异常映射为 502
        with patch(
            "app.services.mcp.connections.fetch_remote_user_binding_status",
            new=AsyncMock(side_effect=httpx.ConnectError("boom")),
        ):
            err = await client.get(f"/api/v2/mcp-connections/{pair_conn['id']}/binding", headers=h_alice)
            assert err.status_code == 502, err.text

        # 3. 对 pairing_code 连接调用 /binding/secret 应返回 400
        wrong_secret = await client.post(
            f"/api/v2/mcp-connections/{pair_conn['id']}/binding/secret",
            headers=h_alice,
            json={"secret": "nope"},
        )
        assert wrong_secret.status_code == 400, wrong_secret.text
