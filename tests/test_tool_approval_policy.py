import asyncio
from pathlib import Path

import httpx
from sqlalchemy import select
from sqlalchemy.ext.asyncio import async_sessionmaker, create_async_engine

from app.core.security import get_current_admin
from app.db.session import get_db_session
from app.main import app
from app.models.auth import Admin
from app.models.base import Base
from app.models.tool import UserToolVersion


def test_script_tool_approval_defaults_and_version_updates(tmp_path: Path) -> None:
    async def exercise() -> None:
        engine = create_async_engine(f"sqlite+aiosqlite:///{tmp_path / 'approval-policy.db'}")
        sessions = async_sessionmaker(engine, expire_on_commit=False)
        actor = Admin(id=1, username="approval-owner", password="unused", role="user", status=1, is_deleted=0)

        async def session_override():
            async with sessions() as db:
                yield db

        app.dependency_overrides[get_db_session] = session_override
        app.dependency_overrides[get_current_admin] = lambda: actor
        try:
            async with engine.begin() as connection:
                await connection.run_sync(Base.metadata.create_all)
            async with sessions.begin() as db:
                db.add(actor)
            async with httpx.AsyncClient(transport=httpx.ASGITransport(app=app), base_url="http://test") as client:
                draft = {
                    "name": "approval_tool",
                    "description": "测试审批配置",
                    "kind": "script",
                    "script_language": "python",
                    "source_code": "print('{}')",
                    "input_schema": {"type": "object"},
                }
                response = await client.post("/api/v1/tools", json=draft)
                assert response.status_code == 201, response.text
                original = response.json()["data"]
                assert original["requires_approval"] is False
                tool_id = original["id"]
                for version, changes, expected in [
                    (1, {"requires_approval": True}, True),
                    (2, {"description": "仅修改用途"}, True),
                    (3, {"requires_approval": False}, False),
                    (4, {"description": "保持免审批"}, False),
                ]:
                    response = await client.put(
                        f"/api/v1/tools/{tool_id}",
                        json={"expected_version": version, **changes},
                    )
                    assert response.status_code == 200, response.text
                    assert response.json()["data"]["requires_approval"] is expected

                explicit = await client.post(
                    "/api/v1/tools",
                    json={**draft, "name": "explicit_approval", "requires_approval": True},
                )
                assert explicit.status_code == 201, explicit.text
                assert explicit.json()["data"]["requires_approval"] is True

                for invalid in [None, "false", 0]:
                    response = await client.put(
                        f"/api/v1/tools/{tool_id}",
                        json={"expected_version": 5, "requires_approval": invalid},
                    )
                    assert response.status_code in (400, 422), response.text

                stale = await client.put(
                    f"/api/v1/tools/{tool_id}",
                    json={"expected_version": 1, "requires_approval": True},
                )
                assert stale.status_code == 409

                async with sessions() as db:
                    versions = (await db.scalars(select(UserToolVersion).where(UserToolVersion.tool_id == tool_id).order_by(UserToolVersion.version))).all()
                    assert [item.requires_approval for item in versions] == [False, True, True, False, False]
                    assert versions[0].content_hash != versions[1].content_hash
                    assert versions[1].content_hash == versions[2].content_hash
                    assert versions[1].content_hash != versions[3].content_hash
                    assert versions[3].content_hash == versions[4].content_hash
        finally:
            app.dependency_overrides.pop(get_db_session, None)
            app.dependency_overrides.pop(get_current_admin, None)
            await engine.dispose()

    asyncio.run(exercise())
