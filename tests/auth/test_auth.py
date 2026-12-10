# -*- coding: utf-8 -*-
"""认证与用户域 v2 测试：Token 轮换、浏览器 Cookie 同源校验、用户资料/密码、用户目录、管理员治理与游标审计日志。"""

from contextlib import asynccontextmanager
from pathlib import Path

import httpx
import pytest
from sqlalchemy.ext.asyncio import async_sessionmaker, create_async_engine

from app.core.enums.common import UserRole
from app.core.password import hash_password
from app.db.session import get_db_session
from app.main import app
from app.models.auth import Admin
from app.models.base import Base


@asynccontextmanager
async def _auth_env(tmp_path: Path):
    engine = create_async_engine(f"sqlite+aiosqlite:///{tmp_path / 'auth-v2.db'}")
    sessions = async_sessionmaker(engine, expire_on_commit=False)
    async with engine.begin() as conn:
        await conn.run_sync(Base.metadata.create_all)
    async with sessions.begin() as db:
        db.add(Admin(id=1, username="admin", nickname="管理员", mail="admin@example.com", password=hash_password("AdminPass123!"), role=UserRole.ADMIN, status=1, is_deleted=0))
        db.add(Admin(id=2, username="alice", nickname="爱丽丝", mail="alice@example.com", password=hash_password("AlicePass123!"), role=UserRole.USER, status=1, is_deleted=0))

    async def override_db():
        async with sessions() as db:
            yield db

    app.dependency_overrides[get_db_session] = override_db
    try:
        async with httpx.AsyncClient(transport=httpx.ASGITransport(app=app), base_url="http://testserver") as client:
            yield client
    finally:
        app.dependency_overrides.pop(get_db_session, None)
        await engine.dispose()


@pytest.mark.anyio
async def test_token_lifecycle_rotation_and_revoke(tmp_path: Path):
    async with _auth_env(tmp_path) as client:
        # 密码错误 -> 401 RFC 9457
        bad = await client.post("/api/v2/auth/tokens", json={"identifier": "alice", "password": "WrongPassword!"})
        assert bad.status_code == 401
        assert bad.headers["content-type"].startswith("application/problem+json")

        # 正常登录 -> 201 裸 JSON TokenOut
        login = await client.post("/api/v2/auth/tokens", json={"identifier": "alice", "password": "AlicePass123!"})
        assert login.status_code == 201
        tokens = login.json()
        access_token = tokens["access_token"]
        refresh_token = tokens["refresh_token"]
        headers = {"Authorization": f"Bearer {access_token}"}

        # 原子轮换刷新令牌：旧 refresh_token 只能消费一次
        refreshed = await client.post("/api/v2/auth/tokens/refresh", json={"refresh_token": refresh_token})
        assert refreshed.status_code == 200
        new_tokens = refreshed.json()
        assert new_tokens["refresh_token"] != refresh_token

        replay_old = await client.post("/api/v2/auth/tokens/refresh", json={"refresh_token": refresh_token})
        assert replay_old.status_code == 401

        # 撤销当前令牌后旧 Bearer 立即失效
        revoked = await client.post("/api/v2/auth/tokens/current/revoke", headers={"Authorization": f"Bearer {new_tokens['access_token']}"})
        assert revoked.status_code == 204
        after_revoke = await client.get("/api/v2/users/me", headers=headers)
        assert after_revoke.status_code == 401


@pytest.mark.anyio
async def test_browser_cookie_session_csrf_and_profile_password(tmp_path: Path):
    async with _auth_env(tmp_path) as client:
        # 缺 Origin 或跨源 Origin 拒绝 403
        no_origin = await client.post("/api/v2/auth/sessions", json={"identifier": "alice", "password": "AlicePass123!"})
        assert no_origin.status_code == 403
        bad_origin = await client.post(
            "/api/v2/auth/sessions",
            headers={"Origin": "https://evil.example"},
            json={"identifier": "alice", "password": "AlicePass123!"},
        )
        assert bad_origin.status_code == 403

        # 同源登录下发 HttpOnly Cookie
        login = await client.post(
            "/api/v2/auth/sessions",
            headers={"Origin": "http://testserver"},
            json={"identifier": "alice", "password": "AlicePass123!"},
        )
        assert login.status_code == 201
        headers = {"Authorization": f"Bearer {login.json()['access_token']}"}

        # 读取 /users/me 携带 ETag，更新资料需要 If-Match
        me = await client.get("/api/v2/users/me", headers=headers)
        assert me.status_code == 200
        etag = me.headers["etag"]

        no_etag = await client.post("/api/v2/users/me/update", headers=headers, json={"nickname": "新昵称"})
        assert no_etag.status_code == 428

        updated = await client.post("/api/v2/users/me/update", headers={**headers, "If-Match": etag}, json={"nickname": "新昵称"})
        assert updated.status_code == 200
        assert updated.json()["nickname"] == "新昵称"
        assert updated.headers["etag"] != etag

        # 修改密码后所有旧会话失效，需用新密码重新登录
        pwd = await client.post(
            "/api/v2/users/me/password",
            headers=headers,
            json={"current_password": "AlicePass123!", "new_password": "AliceNewPass456!"},
        )
        assert pwd.status_code == 204
        assert (await client.get("/api/v2/users/me", headers=headers)).status_code == 401

        relogin = await client.post("/api/v2/auth/tokens", json={"identifier": "alice", "password": "AliceNewPass456!"})
        assert relogin.status_code == 201


@pytest.mark.anyio
async def test_user_directory_admin_crud_and_audit_cursor(tmp_path: Path):
    async with _auth_env(tmp_path) as client:
        admin_tok = (await client.post("/api/v2/auth/tokens", json={"identifier": "admin", "password": "AdminPass123!"})).json()["access_token"]
        user_tok = (await client.post("/api/v2/auth/tokens", json={"identifier": "alice", "password": "AlicePass123!"})).json()["access_token"]
        admin_h = {"Authorization": f"Bearer {admin_tok}"}
        user_h = {"Authorization": f"Bearer {user_tok}"}

        # 普通用户禁止访问管理端点，但可使用最小化用户目录
        assert (await client.get("/api/v2/users", headers=user_h)).status_code == 403
        directory = await client.get("/api/v2/users/directory?q=admin", headers=user_h)
        assert directory.status_code == 200
        assert any(item["username"] == "admin" for item in directory.json())

        # 管理员创建、分页查询、更新、重置密码、踢出会话与软删除
        created = await client.post(
            "/api/v2/users",
            headers=admin_h,
            json={"username": "bob", "password": "BobPassword123!", "role": "user", "nickname": "鲍勃"},
        )
        assert created.status_code == 201
        bob = created.json()
        bob_etag = created.headers["etag"]

        listing = await client.get("/api/v2/users?q=bob&page=1&page_size=10", headers=admin_h)
        assert listing.status_code == 200
        assert listing.json()["total"] == 1

        disabled = await client.post(
            f"/api/v2/users/{bob['id']}/update",
            headers={**admin_h, "If-Match": bob_etag},
            json={"status": 0},
        )
        assert disabled.status_code == 200
        assert disabled.json()["status"] == 0

        reset = await client.post(
            f"/api/v2/users/{bob['id']}/password-reset",
            headers=admin_h,
            json={"new_password": "BobResetPass999!"},
        )
        assert reset.status_code == 204

        force_out = await client.post(f"/api/v2/users/{bob['id']}/sessions/revoke", headers=admin_h)
        assert force_out.status_code == 204

        refreshed_bob = await client.get(f"/api/v2/users/{bob['id']}", headers=admin_h)
        assert refreshed_bob.status_code == 200
        deleted = await client.post(
            f"/api/v2/users/{bob['id']}/delete",
            headers={**admin_h, "If-Match": refreshed_bob.headers["etag"]},
        )
        assert deleted.status_code == 204
        assert (await client.get(f"/api/v2/users/{bob['id']}", headers=admin_h)).status_code == 404

        # 游标分页读取平台审计日志
        audit_p1 = await client.get("/api/v2/platform/audit-events?limit=2", headers=admin_h)
        assert audit_p1.status_code == 200
        page1 = audit_p1.json()
        assert len(page1["items"]) == 2
        if page1["has_more"] and page1["next_cursor"]:
            audit_p2 = await client.get(f"/api/v2/platform/audit-events?limit=2&cursor={page1['next_cursor']}", headers=admin_h)
            assert audit_p2.status_code == 200
            assert {i["id"] for i in page1["items"]}.isdisjoint({i["id"] for i in audit_p2.json()["items"]})
