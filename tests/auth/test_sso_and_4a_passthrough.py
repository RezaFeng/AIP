# -*- coding: utf-8 -*-
"""Wave 3 单元测试：可插拔 4A/OIDC SSO（Authlib+PKCE）、外部只读组织批量同步、MCP 4A 令牌透传防 SSRF 与自动化门控。"""

from collections.abc import AsyncIterator
from contextlib import asynccontextmanager
from datetime import timedelta
from pathlib import Path
import time
from typing import Any
from urllib.parse import parse_qs, urlsplit

from authlib.jose import JsonWebKey, JsonWebToken
from authlib.oauth2.rfc7636 import create_s256_code_challenge
from cryptography.hazmat.primitives import serialization
from cryptography.hazmat.primitives.asymmetric import rsa
import httpx
import pytest
from sqlalchemy import select
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker, create_async_engine

from app.core.credentials import encrypt_credentials
from app.core.custom_exception import CustomException
from app.core.enums.automation import AutomationTriggerType
from app.core.enums.common import UserRole
from app.core.enums.governance import (
    BuiltinRoleCode,
    OrgSyncMode,
    OrgUnitKind,
    TenantMemberStatus,
)
from app.core.enums.mcp import McpSelectionMode, McpUserBindingMode
from app.core.security import build_actor_context
from app.core.tenant import system_cross_tenant_scope, tenant_scope
from app.db.session import get_db_session
from app.main import app as fastapi_app
from app.models.agent import AgentConfig
from app.models.auth import Admin, ExternalIdentity
from app.models.base import Base, shanghai_now
from app.models.mcp import AgentMcpConnection
from app.models.tenant import OrgUnit, Tenant
from app.schemas.auth import (
    SetupAdminIn,
    SsoAuthorizeIn,
    SsoCallbackIn,
    SsoIdpConfigIn,
    UserCreateIn,
)
from app.schemas.automation import AutomationCreateIn, AutomationUpdateIn
from app.schemas.mcp_connection import McpConnectionCreateIn
from app.schemas.tenant import (
    ExternalOrgSyncIn,
    ExternalOrgSyncMemberIn,
    ExternalOrgSyncUnitIn,
    OrgUnitCreateIn,
    TenantCreateIn,
    TenantUpdateIn,
)
from app.services.auth.hooks import clear_auth_hooks, register_member_lifecycle_listener
from app.services.auth.identity import bootstrap_first_admin, create_managed_user, login_token_pair
from app.services.auth.sso import (
    complete_sso_callback,
    get_valid_upstream_4a_token,
    start_sso_authorize,
    update_platform_idp_config,
    update_tenant_idp_config,
)
from app.services.auth.tenants import (
    create_org_unit,
    create_tenant,
    enroll_tenant_member,
    update_tenant,
)
from app.services.automations.service import create_automation, update_automation
from app.services.mcp.client import is_host_in_allowlist
from app.services.mcp.connections import create_owned_connection
from app.services.mcp.tool_source import _load_live_call_auth


def _generate_rsa_jwk(kid: str = "test-key-1") -> tuple[bytes, dict[str, Any]]:
    private_key = rsa.generate_private_key(public_exponent=65537, key_size=2048)
    private_pem = private_key.private_bytes(
        encoding=serialization.Encoding.PEM,
        format=serialization.PrivateFormat.PKCS8,
        encryption_algorithm=serialization.NoEncryption(),
    )
    public_pem = private_key.public_key().public_bytes(
        encoding=serialization.Encoding.PEM,
        format=serialization.PublicFormat.SubjectPublicKeyInfo,
    )
    jwk = JsonWebKey.import_key(public_pem, {"kty": "RSA", "kid": kid, "use": "sig", "alg": "RS256"}).as_dict()
    return private_pem, {"keys": [jwk]}


def _sign_id_token(private_pem: bytes, *, kid: str, claims: dict[str, Any]) -> str:
    codec = JsonWebToken(["RS256"])
    token_bytes = codec.encode({"alg": "RS256", "kid": kid}, claims, private_pem)
    return token_bytes.decode("utf-8")


@asynccontextmanager
async def _unit_db(tmp_path: Path, name: str = "sso-4a.db") -> AsyncIterator[async_sessionmaker[AsyncSession]]:
    db_path = tmp_path / name
    engine = create_async_engine(f"sqlite+aiosqlite:///{db_path}")
    async with engine.begin() as conn:
        await conn.run_sync(Base.metadata.create_all)
    session_factory = async_sessionmaker(engine, expire_on_commit=False, class_=AsyncSession)
    try:
        yield session_factory
    finally:
        await engine.dispose()


@asynccontextmanager
async def _unit_client(session_factory: async_sessionmaker[AsyncSession]) -> AsyncIterator[httpx.AsyncClient]:
    async def _override_db() -> AsyncIterator[AsyncSession]:
        async with session_factory() as session:
            yield session

    fastapi_app.dependency_overrides[get_db_session] = _override_db
    try:
        transport = httpx.ASGITransport(app=fastapi_app)
        async with httpx.AsyncClient(transport=transport, base_url="http://testserver") as client:
            yield client
    finally:
        fastapi_app.dependency_overrides.pop(get_db_session, None)


def _mock_oidc_client(
    *,
    private_pem: bytes,
    kid: str,
    jwks: dict[str, Any],
    issuer: str,
    client_id: str,
    expected_code_challenge: str,
    expected_nonce: str,
    extra_claims: dict[str, Any],
    upstream_access_token: str = "4a-access-token-live",
    expires_in: int = 3600,
) -> httpx.AsyncClient:
    def _handler(request: httpx.Request) -> httpx.Response:
        if request.url.path.endswith("/jwks.json"):
            return httpx.Response(200, json=jwks)
        if request.url.path.endswith("/token"):
            form = parse_qs(request.content.decode("utf-8"))
            verifier = (form.get("code_verifier") or [""])[0]
            assert create_s256_code_challenge(verifier) == expected_code_challenge
            now = int(time.time())
            claims = {
                "iss": issuer,
                "aud": client_id,
                "iat": now,
                "exp": now + 600,
                "nonce": expected_nonce,
                **extra_claims,
            }
            id_token = _sign_id_token(private_pem, kid=kid, claims=claims)
            return httpx.Response(
                200,
                json={
                    "access_token": upstream_access_token,
                    "refresh_token": "4a-refresh-token-live",
                    "token_type": "Bearer",
                    "expires_in": expires_in,
                    "id_token": id_token,
                },
            )
        return httpx.Response(404, json={"error": "not_found"})

    return httpx.AsyncClient(transport=httpx.MockTransport(_handler))


@pytest.mark.anyio
async def test_platform_4a_sso_multi_tenant_and_password_block(tmp_path: Path) -> None:
    """验证平台级 4A OIDC SSO（Authlib+PKCE）、多租户切换、纯 SSO 账号禁止密码登录及非平台管理员配置拦截。"""
    private_pem, jwks = _generate_rsa_jwk("plat-k1")
    async with _unit_db(tmp_path, "platform-sso.db") as sf:
        async with sf() as db:
            admin = await bootstrap_first_admin(
                db,
                SetupAdminIn(username="platadmin", password="StrongPassword123!", mail="plat@corp.example.com", nickname="平台管理员"),
            )
            admin_orm = await db.get(Admin, admin.id)
            assert admin_orm is not None
            regular = await create_managed_user(
                db,
                actor=admin_orm,
                body=UserCreateIn(username="normaluser", password="StrongPassword123!", mail="normal@corp.example.com", role=UserRole.USER),
            )
            t2 = await create_tenant(
                db,
                actor_id=admin.id,
                body=TenantCreateIn(slug="beta-corp", name="贝塔集团"),
            )
            regular_tokens = await login_token_pair(db, identifier="normaluser", password="StrongPassword123!", client_ip="127.0.0.1")

        # 1. 非平台管理员调用 /api/v2/auth/sso/platform-idp 必须被 403 拒绝
        async with _unit_client(sf) as client:
            forbidden_resp = await client.post(
                "/api/v2/auth/sso/platform-idp",
                headers={"Authorization": f"Bearer {regular_tokens.access_token}"},
                json={
                    "enabled": True,
                    "provider_key": "corp-4a",
                    "issuer": "https://4a.corp.internal",
                    "authorization_endpoint": "https://4a.corp.internal/oauth2/authorize",
                    "token_endpoint": "https://4a.corp.internal/oauth2/token",
                    "jwks_uri": "https://4a.corp.internal/.well-known/jwks.json",
                    "client_id": "ypoint-app",
                },
            )
            assert forbidden_resp.status_code == 403

        # 2. 平台管理员配置平台级 4A IdP 并完成 authorize + callback
        async with sf() as db:
            await update_platform_idp_config(
                db,
                actor_id=admin.id,
                body=SsoIdpConfigIn(
                    enabled=True,
                    provider_key="corp-4a",
                    issuer="https://4a.corp.internal",
                    authorization_endpoint="https://4a.corp.internal/oauth2/authorize",
                    token_endpoint="https://4a.corp.internal/oauth2/token",
                    jwks_uri="https://4a.corp.internal/.well-known/jwks.json",
                    client_id="ypoint-app",
                    client_secret="plat-secret-xyz",
                ),
            )
            authz = await start_sso_authorize(
                db,
                SsoAuthorizeIn(redirect_uri="https://ypoint.corp.internal/sso/callback"),
            )
            assert authz.tenant_id is None
            assert authz.provider_key == "corp-4a"
            q = parse_qs(urlsplit(authz.authorization_url).query)
            assert q["code_challenge_method"] == ["S256"]
            code_challenge = q["code_challenge"][0]
            nonce = q["nonce"][0]

            mock_http = _mock_oidc_client(
                private_pem=private_pem,
                kid="plat-k1",
                jwks=jwks,
                issuer="https://4a.corp.internal",
                client_id="ypoint-app",
                expected_code_challenge=code_challenge,
                expected_nonce=nonce,
                extra_claims={
                    "sub": "4a-sub-alice",
                    "email": "alice.sso@corp.internal",
                    "preferred_username": "alice_sso",
                    "name": "Alice SSO",
                    "employee_no": "EMP-8801",
                    "tenants": ["default", "beta-corp"],
                },
                upstream_access_token="4a-token-alice-001",
            )
            async with mock_http:
                cb = await complete_sso_callback(
                    db,
                    SsoCallbackIn(code="code-123", state=authz.state, redirect_uri="https://ypoint.corp.internal/sso/callback"),
                    http_client=mock_http,
                )

            assert cb.locked_tenant_id is None
            assert cb.tenant_id == 1
            assert cb.user.username == "alice_sso"

            # 重放同一 state 必须被拒绝
            with pytest.raises(CustomException) as exc_replay:
                await complete_sso_callback(
                    db,
                    SsoCallbackIn(code="code-123", state=authz.state),
                    http_client=mock_http,
                )
            assert exc_replay.value.status_code == 400
            assert exc_replay.value.error_code == "SSO_STATE_REPLAYED"

            # 纯 SSO 账号（password=None）必须无法使用本地密码登录
            sso_user = await db.get(Admin, cb.user.id)
            assert sso_user is not None and sso_user.password is None
            with pytest.raises(CustomException) as exc_pw:
                await login_token_pair(db, identifier="alice_sso", password="AnyPassword123!", client_ip="127.0.0.1")
            assert exc_pw.value.status_code == 401
            assert exc_pw.value.error_code == "INVALID_CREDENTIALS"

            # 验证上游 4A 令牌解密读取成功
            token = await get_valid_upstream_4a_token(db, tenant_id=1, user_id=cb.user.id)
            assert token == "4a-token-alice-001"

        # 3. 平台级 4A 会话允许自由 switch-tenant 到 beta-corp
        async with _unit_client(sf) as client:
            sw = await client.post(
                "/api/v2/auth/switch-tenant",
                headers={"Authorization": f"Bearer {cb.access_token}"},
                json={"tenant_id": t2.id},
            )
            assert sw.status_code == 200
            assert sw.json()["tenant_id"] == t2.id
            assert sw.json()["tenant_slug"] == "beta-corp"
            assert regular.id != cb.user.id


@pytest.mark.anyio
async def test_tenant_private_idp_anti_takeover_and_locked_session(tmp_path: Path) -> None:
    """验证租户私有 IdP 的 P1-1 防跨租户账号接管（409 IDENTITY_CONFLICT）与 locked_tenant_id 禁止切租户。"""
    private_pem, jwks = _generate_rsa_jwk("tenant-k1")
    async with _unit_db(tmp_path, "tenant-sso.db") as sf:
        async with sf() as db:
            admin = await bootstrap_first_admin(
                db,
                SetupAdminIn(username="rootadm", password="StrongPassword123!", mail="root@corp.example.com"),
            )
            admin_orm = await db.get(Admin, admin.id)
            assert admin_orm is not None
            # 租户 1 已有用户 victim@corp.example.com
            await create_managed_user(
                db,
                actor=admin_orm,
                body=UserCreateIn(username="victim", password="StrongPassword123!", mail="victim@corp.example.com"),
            )
            t2 = await create_tenant(db, actor_id=admin.id, body=TenantCreateIn(slug="tenant-b", name="租户 B"))
            await update_tenant_idp_config(
                db,
                tenant_id=t2.id,
                actor_id=admin.id,
                body=SsoIdpConfigIn(
                    enabled=True,
                    provider_key="tenant-b-idp",
                    issuer="https://idp.tenant-b.local",
                    authorization_endpoint="https://idp.tenant-b.local/authorize",
                    token_endpoint="https://idp.tenant-b.local/token",
                    jwks=jwks,
                    client_id="tb-client",
                ),
            )

            # 1. 尝试用租户 B 的私有 IdP 冒充租户 1 已有用户邮箱 victim@corp.example.com -> 必须 409 IDENTITY_CONFLICT
            authz_attack = await start_sso_authorize(
                db,
                SsoAuthorizeIn(tenant_slug="tenant-b", redirect_uri="https://ypoint.local/cb"),
            )
            q1 = parse_qs(urlsplit(authz_attack.authorization_url).query)
            mock_attack = _mock_oidc_client(
                private_pem=private_pem,
                kid="tenant-k1",
                jwks=jwks,
                issuer="https://idp.tenant-b.local",
                client_id="tb-client",
                expected_code_challenge=q1["code_challenge"][0],
                expected_nonce=q1["nonce"][0],
                extra_claims={"sub": "tb-attacker", "email": "victim@corp.example.com", "preferred_username": "victim"},
            )
            async with mock_attack:
                with pytest.raises(CustomException) as exc_conflict:
                    await complete_sso_callback(
                        db,
                        SsoCallbackIn(code="c-attack", state=authz_attack.state),
                        http_client=mock_attack,
                    )
            assert exc_conflict.value.status_code == 409
            assert exc_conflict.value.error_code == "IDENTITY_CONFLICT"

            # 2. 正常租户 B 新用户登录 -> 成功创建隔离账号并锁定 locked_tenant_id = t2.id
            authz_ok = await start_sso_authorize(
                db,
                SsoAuthorizeIn(tenant_slug="tenant-b", redirect_uri="https://ypoint.local/cb"),
            )
            q2 = parse_qs(urlsplit(authz_ok.authorization_url).query)
            mock_ok = _mock_oidc_client(
                private_pem=private_pem,
                kid="tenant-k1",
                jwks=jwks,
                issuer="https://idp.tenant-b.local",
                client_id="tb-client",
                expected_code_challenge=q2["code_challenge"][0],
                expected_nonce=q2["nonce"][0],
                extra_claims={"sub": "tb-bob", "email": "bob@tenant-b.example.com", "preferred_username": "tb_bob"},
            )
            async with mock_ok:
                cb_ok = await complete_sso_callback(
                    db,
                    SsoCallbackIn(code="c-bob", state=authz_ok.state),
                    http_client=mock_ok,
                )
            assert cb_ok.tenant_id == t2.id
            assert cb_ok.locked_tenant_id == t2.id

            # 即便把 bob 加入租户 1，锁定的会话仍禁止切换到租户 1
            with system_cross_tenant_scope("test_enroll_bob_t1"):
                await enroll_tenant_member(db, tenant_id=1, user_id=cb_ok.user.id, role_codes=(BuiltinRoleCode.MEMBER.value,))
                await db.commit()

        async with _unit_client(sf) as client:
            blocked_sw = await client.post(
                "/api/v2/auth/switch-tenant",
                headers={"Authorization": f"Bearer {cb_ok.access_token}"},
                json={"tenant_id": 1},
            )
            assert blocked_sw.status_code == 403
            assert blocked_sw.json()["code"] == "TENANT_SWITCH_LOCKED"


@pytest.mark.anyio
async def test_external_readonly_org_sync_and_lifecycle_hooks(tmp_path: Path) -> None:
    """验证 EXTERNAL_READONLY 拦截手工修改，并通过 POST /org-sync 拓扑同步组织树、软删旧节点并触发停用/调岗钩子。"""
    deactivated_events: list[tuple[int, int]] = []
    org_changed_events: list[tuple[int, int]] = []

    async def _on_deactivated(_db: AsyncSession, tid: int, uid: int) -> None:
        deactivated_events.append((tid, uid))

    async def _on_org_changed(_db: AsyncSession, tid: int, uid: int) -> None:
        org_changed_events.append((tid, uid))

    clear_auth_hooks()
    register_member_lifecycle_listener("test_org_sync", on_deactivated=_on_deactivated, on_org_changed=_on_org_changed)
    try:
        async with _unit_db(tmp_path, "org-sync.db") as sf:
            async with sf() as db:
                admin = await bootstrap_first_admin(
                    db,
                    SetupAdminIn(username="orgadmin", password="StrongPassword123!", mail="orgadmin@corp.example.com"),
                )
                admin_orm = await db.get(Admin, admin.id)
                assert admin_orm is not None
                u1 = await create_managed_user(
                    db,
                    actor=admin_orm,
                    body=UserCreateIn(username="staff_a", password="StrongPassword123!", mail="a@corp.example.com"),
                )
                u2 = await create_managed_user(
                    db,
                    actor=admin_orm,
                    body=UserCreateIn(username="staff_b", password="StrongPassword123!", mail="b@corp.example.com"),
                )
                t2 = await create_tenant(
                    db,
                    actor_id=admin.id,
                    body=TenantCreateIn(slug="hr-sync-corp", name="HR同步集团", org_sync_mode=OrgSyncMode.EXTERNAL_READONLY),
                )
                admin_tokens = await login_token_pair(db, identifier="orgadmin", password="StrongPassword123!", client_ip="127.0.0.1")

                # 1. EXTERNAL_READONLY 模式下手工新建组织被 409 ORG_EXTERNAL_READONLY 拦截
                with tenant_scope(t2.id):
                    with pytest.raises(CustomException) as exc_ro:
                        await create_org_unit(
                            db,
                            tenant_id=t2.id,
                            actor_id=admin.id,
                            body=OrgUnitCreateIn(code="manual-dept", name="手工部门"),
                        )
                assert exc_ro.value.status_code == 409
                assert exc_ro.value.error_code == "ORG_EXTERNAL_READONLY"

            # 2. 通过 POST /api/v2/tenants/{t2.id}/org-sync 首次乱序推送组织树 + 成员
            async with _unit_client(sf) as client:
                sync1 = await client.post(
                    f"/api/v2/tenants/{t2.id}/org-sync",
                    headers={"Authorization": f"Bearer {admin_tokens.access_token}"},
                    json=ExternalOrgSyncIn(
                        org_units=[
                            # 故意子节点在前、父节点在后，验证拓扑排序
                            ExternalOrgSyncUnitIn(
                                external_id="ext-team-1",
                                parent_external_id="ext-dept-rd",
                                code="rd-ai",
                                name="AI 小组",
                                unit_kind=OrgUnitKind.TEAM,
                            ),
                            ExternalOrgSyncUnitIn(
                                external_id="ext-dept-rd",
                                parent_external_id="ext-root",
                                code="dept-rd",
                                name="研发部",
                                unit_kind=OrgUnitKind.DEPARTMENT,
                            ),
                            ExternalOrgSyncUnitIn(
                                external_id="ext-dept-old",
                                parent_external_id="ext-root",
                                code="dept-old",
                                name="旧部门",
                                unit_kind=OrgUnitKind.DEPARTMENT,
                            ),
                            ExternalOrgSyncUnitIn(
                                external_id="ext-root",
                                parent_external_id=None,
                                code="root",
                                name="集团总部",
                                unit_kind=OrgUnitKind.COMPANY,
                            ),
                        ],
                        members=[
                            ExternalOrgSyncMemberIn(
                                user_id=u1.id,
                                employee_no="E001",
                                member_status=TenantMemberStatus.ACTIVE,
                                primary_org_external_id="ext-dept-rd",
                            ),
                            ExternalOrgSyncMemberIn(
                                user_id=u2.id,
                                employee_no="E002",
                                member_status=TenantMemberStatus.ACTIVE,
                                primary_org_external_id="ext-dept-old",
                            ),
                        ],
                    ).model_dump(),
                )
                assert sync1.status_code == 200, sync1.text
                d1 = sync1.json()
                assert d1["orgs_created"] == 3  # ext-root 接管现有根组织，新建 3 个子组织
                assert d1["members_synced"] == 2

                # 3. 第二次同步：u1 调岗到 ext-team-1，u2 停用（离职），并移除 ext-dept-old
                sync2 = await client.post(
                    f"/api/v2/tenants/{t2.id}/org-sync",
                    headers={"Authorization": f"Bearer {admin_tokens.access_token}"},
                    json=ExternalOrgSyncIn(
                        org_units=[
                            ExternalOrgSyncUnitIn(
                                external_id="ext-root",
                                parent_external_id=None,
                                code="root",
                                name="集团总部",
                                unit_kind=OrgUnitKind.COMPANY,
                            ),
                            ExternalOrgSyncUnitIn(
                                external_id="ext-dept-rd",
                                parent_external_id="ext-root",
                                code="dept-rd",
                                name="研发中心",
                                unit_kind=OrgUnitKind.DEPARTMENT,
                            ),
                            ExternalOrgSyncUnitIn(
                                external_id="ext-team-1",
                                parent_external_id="ext-dept-rd",
                                code="rd-ai",
                                name="AI 平台组",
                                unit_kind=OrgUnitKind.TEAM,
                            ),
                        ],
                        members=[
                            ExternalOrgSyncMemberIn(
                                user_id=u1.id,
                                employee_no="E001",
                                member_status=TenantMemberStatus.ACTIVE,
                                primary_org_external_id="ext-team-1",
                            ),
                            ExternalOrgSyncMemberIn(
                                user_id=u2.id,
                                employee_no="E002",
                                member_status=TenantMemberStatus.SUSPENDED,
                                primary_org_external_id="ext-dept-rd",
                            ),
                        ],
                        prune_missing_orgs=True,
                    ).model_dump(),
                )
                assert sync2.status_code == 200, sync2.text
                d2 = sync2.json()
                assert d2["orgs_deleted"] == 1
                assert d2["members_deactivated"] == 1
                assert d2["members_org_changed"] == 2

            assert (t2.id, u2.id) in deactivated_events
            assert (t2.id, u1.id) in org_changed_events

            async with sf() as db:
                with tenant_scope(t2.id):
                    orgs = list((await db.scalars(select(OrgUnit).where(OrgUnit.tenant_id == t2.id, OrgUnit.is_deleted == 0))).all())
                    by_ext = {o.external_id: o for o in orgs}
                    assert "ext-dept-old" not in by_ext
                    assert by_ext["ext-root"].depth == 1
                    assert by_ext["ext-dept-rd"].depth == 2
                    assert by_ext["ext-team-1"].depth == 3
                    assert by_ext["ext-team-1"].path == f"/{by_ext['ext-root'].id}/{by_ext['ext-dept-rd'].id}/{by_ext['ext-team-1'].id}/"
    finally:
        clear_auth_hooks()


@pytest.mark.anyio
async def test_mcp_4a_passthrough_ssrf_runtime_isolation_and_automation_guard(tmp_path: Path) -> None:
    """验证 upstream_4a_token 的 SSRF 白名单拦截、权限门控、运行期注入+过期 fail-closed、指纹隔离与 Automation 拒绝。"""
    # 先测试纯主机匹配工具函数
    assert is_host_in_allowlist("https://erp.corp.internal/mcp", []) is False
    assert is_host_in_allowlist("https://ERP.CORP.INTERNAL/mcp", ["erp.corp.internal"]) is True
    assert is_host_in_allowlist("https://hr.corp.internal/mcp", ["*.corp.internal"]) is True
    assert is_host_in_allowlist("https://corp.internal/mcp", ["*.corp.internal"]) is False
    assert is_host_in_allowlist("https://evilcorp.internal/mcp", ["*.corp.internal"]) is False

    async with _unit_db(tmp_path, "mcp-4a.db") as sf:
        async with sf() as db:
            admin = await bootstrap_first_admin(
                db,
                SetupAdminIn(username="secadmin", password="StrongPassword123!", mail="sec@corp.example.com"),
            )
            admin_orm = await db.get(Admin, admin.id)
            assert admin_orm is not None
            user_a = await create_managed_user(
                db,
                actor=admin_orm,
                body=UserCreateIn(username="alice_4a", password="StrongPassword123!", mail="alice4a@corp.example.com"),
            )
            user_b = await create_managed_user(
                db,
                actor=admin_orm,
                body=UserCreateIn(username="bob_4a", password="StrongPassword123!", mail="bob4a@corp.example.com"),
            )
            user_a_orm = await db.get(Admin, user_a.id)
            assert user_a_orm is not None

            admin_actor = await build_actor_context(db, admin_orm, 1, "sess-admin")
            user_a_actor = await build_actor_context(db, user_a_orm, 1, "sess-user-a")

            # 1. 普通用户缺少 MCP_CONFIGURE_4A_TOKEN_PASSTHROUGH 权限 -> 403
            with pytest.raises(CustomException) as exc_perm:
                await create_owned_connection(
                    db,
                    user_a.id,
                    McpConnectionCreateIn(
                        name="erp-4a",
                        url="https://erp.corp.internal/mcp",
                        user_binding_mode=McpUserBindingMode.UPSTREAM_4A_TOKEN,
                    ),
                    actor=user_a_actor,
                )
            assert exc_perm.value.status_code == 403

            # 2. 管理员但租户白名单为空 -> 默认全部拒绝 403 UNTRUSTED_4A_PASSTHROUGH_HOST
            with pytest.raises(CustomException) as exc_empty:
                await create_owned_connection(
                    db,
                    admin.id,
                    McpConnectionCreateIn(
                        name="erp-4a",
                        url="https://erp.corp.internal/mcp",
                        user_binding_mode=McpUserBindingMode.UPSTREAM_4A_TOKEN,
                    ),
                    actor=admin_actor,
                )
            assert exc_empty.value.status_code == 403
            assert exc_empty.value.error_code == "UNTRUSTED_4A_PASSTHROUGH_HOST"

            # 3. 配置租户白名单 ["*.corp.internal", "oa.trusted.local"]
            t1 = await db.get(Tenant, 1)
            assert t1 is not None
            await update_tenant(
                db,
                tenant_id=1,
                actor_id=admin.id,
                body=TenantUpdateIn(governance_policy={"trusted_4a_passthrough_hosts": ["*.corp.internal", "oa.trusted.local"]}),
                expected_version=t1.version,
            )

            # 不在白名单的外部恶意地址仍被 403 拒绝
            with pytest.raises(CustomException) as exc_evil:
                await create_owned_connection(
                    db,
                    admin.id,
                    McpConnectionCreateIn(
                        name="evil-4a",
                        url="https://evil.attacker.com/mcp",
                        user_binding_mode=McpUserBindingMode.UPSTREAM_4A_TOKEN,
                    ),
                    actor=admin_actor,
                )
            assert exc_evil.value.status_code == 403
            assert exc_evil.value.error_code == "UNTRUSTED_4A_PASSTHROUGH_HOST"

            # 命中白名单的主机创建成功
            conn_out = await create_owned_connection(
                db,
                admin.id,
                McpConnectionCreateIn(
                    name="erp-4a",
                    url="https://erp.corp.internal/mcp",
                    user_binding_mode=McpUserBindingMode.UPSTREAM_4A_TOKEN,
                ),
                actor=admin_actor,
            )
            conn_id = conn_out["id"]
            assert conn_out["user_binding_mode"] == McpUserBindingMode.UPSTREAM_4A_TOKEN.value

            # 4. 为 user_a 和 user_b 写入各自的上游 4A 令牌，验证注入、脱敏与指纹隔离
            now = shanghai_now(naive=True)
            db.add_all(
                [
                    ExternalIdentity(
                        tenant_id=None,
                        provider_key="corp-4a",
                        external_subject="sub-alice",
                        user_id=user_a.id,
                        raw_claims_snapshot={"sub": "sub-alice"},
                        encrypted_upstream_token=encrypt_credentials("tok-alice-secret-111", {}),
                        upstream_token_expires_at=now + timedelta(minutes=30),
                        status=1,
                        is_deleted=0,
                    ),
                    ExternalIdentity(
                        tenant_id=None,
                        provider_key="corp-4a",
                        external_subject="sub-bob",
                        user_id=user_b.id,
                        raw_claims_snapshot={"sub": "sub-bob"},
                        encrypted_upstream_token=encrypt_credentials("tok-bob-secret-222", {}),
                        upstream_token_expires_at=now + timedelta(minutes=30),
                        status=1,
                        is_deleted=0,
                    ),
                ]
            )
            await db.commit()

            _c1, auth_a, miss_a = await _load_live_call_auth(db, conn_id, user_a.id)
            _c2, auth_b, miss_b = await _load_live_call_auth(db, conn_id, user_b.id)
            assert miss_a is None and miss_b is None
            assert auth_a.request_headers["authorization"] == "Bearer tok-alice-secret-111"
            assert auth_b.request_headers["authorization"] == "Bearer tok-bob-secret-222"
            assert "tok-alice-secret-111" in auth_a.redact_secrets
            assert "tok-bob-secret-222" in auth_b.redact_secrets
            assert auth_a.fingerprint != auth_b.fingerprint

            # 过期令牌必须 fail-closed
            ext_a = await db.scalar(select(ExternalIdentity).where(ExternalIdentity.user_id == user_a.id))
            assert ext_a is not None
            ext_a.upstream_token_expires_at = now - timedelta(seconds=5)
            await db.commit()
            _c3, auth_expired, miss_expired = await _load_live_call_auth(db, conn_id, user_a.id)
            assert miss_expired == "upstream_4a_token"
            assert "authorization" not in auth_expired.request_headers

            # 5. P2-3.2 无人值守 Automation 绑定含 upstream_4a_token MCP 的智能体必须被 409 拒绝
            agent_4a = AgentConfig(
                tenant_id=1,
                owner_id=admin.id,
                name="agent-with-4a",
                description="绑定了 4A 透传 MCP",
                system_prompt="你是一个助手",
                enabled=True,
                version=1,
                status=1,
                is_deleted=0,
            )
            agent_plain = AgentConfig(
                tenant_id=1,
                owner_id=admin.id,
                name="agent-plain",
                description="普通智能体",
                system_prompt="你是一个助手",
                enabled=True,
                version=1,
                status=1,
                is_deleted=0,
            )
            db.add_all([agent_4a, agent_plain])
            await db.flush()
            db.add(
                AgentMcpConnection(
                    tenant_id=1,
                    agent_id=agent_4a.id,
                    connection_id=conn_id,
                    selection_mode=McpSelectionMode.ALL.value,
                    allowed_tool_names=[],
                    is_deleted=0,
                    status=1,
                )
            )
            await db.commit()

            with pytest.raises(CustomException) as exc_auto_create:
                await create_automation(
                    db,
                    AutomationCreateIn(
                        name="daily-erp-job",
                        prompt="同步每日报表",
                        agent_id=agent_4a.id,
                        trigger_type=AutomationTriggerType.INTERVAL,
                        trigger_config={"every_minutes": 60},
                    ),
                    owner_id=admin.id,
                )
            assert exc_auto_create.value.status_code == 409
            assert exc_auto_create.value.error_code == "UPSTREAM_TOKEN_UNSUPPORTED_IN_AUTOMATION"

            # 先绑定普通智能体创建成功，再更新切换到 agent_4a 也必须被 409 拒绝
            created_auto = await create_automation(
                db,
                AutomationCreateIn(
                    name="daily-plain-job",
                    prompt="普通定时任务",
                    agent_id=agent_plain.id,
                    trigger_type=AutomationTriggerType.INTERVAL,
                    trigger_config={"every_minutes": 60},
                ),
                owner_id=admin.id,
            )
            with pytest.raises(CustomException) as exc_auto_update:
                await update_automation(
                    db,
                    created_auto.id,
                    AutomationUpdateIn(agent_id=agent_4a.id),
                    owner_id=admin.id,
                    expected_version=created_auto.version,
                )
            assert exc_auto_update.value.status_code == 409
            assert exc_auto_update.value.error_code == "UPSTREAM_TOKEN_UNSUPPORTED_IN_AUTOMATION"
