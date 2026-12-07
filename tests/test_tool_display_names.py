import asyncio
import re

import httpx
from pydantic import ValidationError
import pytest
from sqlalchemy import select
from sqlalchemy.ext.asyncio import async_sessionmaker, create_async_engine

from app.core.custom_exception import CustomException
from app.core.security import get_current_admin
from app.db.session import get_db_session
from app.main import app
from app.models.auth import Admin
from app.models.base import Base
from app.models.skill import SkillVersion
from app.models.tool import UserTool, UserToolVersion
from app.schemas.tool import ToolCreateIn, ToolUpdateIn
from app.services.skills.package_runtime import require_dependencies
from app.services.tools.definitions import model_tool_name


def test_tool_display_name_accepts_human_readable_names() -> None:
    body = ToolCreateIn.model_validate(
        {
            "display_name": "  天气查询 Weather Tool  ",
            "description": "获取天气",
            "kind": "script",
            "input_schema": {"type": "object"},
            "script_language": "python",
            "source_code": "print('{}')",
        }
    )
    assert body.display_name == "天气查询 Weather Tool"
    assert body.name is None
    update = ToolUpdateIn.model_validate(
        {
            "display_name": "新的显示名称",
            "expected_version": 1,
        }
    )
    assert update.display_name == "新的显示名称"


@pytest.mark.parametrize("name", ["   ", "a\nb", "a\tb", "a" * 129])
def test_tool_display_name_rejects_empty_control_and_oversized_names(name: str) -> None:
    with pytest.raises(ValidationError):
        ToolCreateIn(display_name=name, kind="script", description="测试")
    with pytest.raises(ValidationError):
        ToolUpdateIn(display_name=name, expected_version=1)


def test_tool_display_name_api_and_stable_model_identity(tmp_path) -> None:
    async def exercise() -> None:
        engine = create_async_engine(f"sqlite+aiosqlite:///{tmp_path / 'names.db'}")
        sessions = async_sessionmaker(engine, expire_on_commit=False)
        actor = Admin(id=1, username="name-owner", password="unused", role="user")

        async def session_override():
            async with sessions() as db:
                yield db

        app.dependency_overrides[get_current_admin] = lambda: actor
        app.dependency_overrides[get_db_session] = session_override
        try:
            async with engine.begin() as connection:
                await connection.run_sync(Base.metadata.create_all)
            async with sessions.begin() as db:
                db.add(actor)
            async with httpx.AsyncClient(transport=httpx.ASGITransport(app=app), base_url="http://test") as client:
                draft = {
                    "display_name": "  天气查询 Weather Tool  ",
                    "description": "获取天气",
                    "kind": "script",
                    "input_schema": {"type": "object"},
                    "script_language": "python",
                    "source_code": "print('{}')",
                }
                response = await client.post("/api/v1/tools", json=draft)
                assert response.status_code == 201, response.text
                created = response.json()["data"]
                assert created["display_name"] == "天气查询 Weather Tool"
                assert re.fullmatch(r"[a-z][a-z0-9_]*", created["name"])
                assert re.fullmatch(r"[a-zA-Z0-9_-]{1,64}", created["model_name"])
                assert created["name"] != created["display_name"]
                assert (await client.post("/api/v1/tools", json=draft)).status_code == 409

                duplicate = await client.post(
                    "/api/v1/tools",
                    json={**draft, "display_name": "另一个显示名称"},
                )
                assert duplicate.status_code == 201
                assert duplicate.json()["data"]["model_name"] != created["model_name"]

                updated = await client.put(
                    f"/api/v1/tools/{created['id']}",
                    json={"expected_version": 1, "display_name": "天气查询 新版 V2"},
                )
                assert updated.status_code == 200, updated.text
                data = updated.json()["data"]
                assert data["display_name"] == "天气查询 新版 V2"
                for key in ("name", "model_name", "content_hash"):
                    assert data[key] == created[key]
                assert data["current_version"] == 2

                conflict_id = duplicate.json()["data"]["id"]
                conflict = await client.put(
                    f"/api/v1/tools/{conflict_id}",
                    json={"expected_version": 1, "display_name": data["display_name"]},
                )
                assert conflict.status_code == 409, conflict.text
                preserved = (await client.get(f"/api/v1/tools/{conflict_id}")).json()["data"]
                assert preserved["current_version"] == 1
                assert preserved["display_name"] == "另一个显示名称"

                legacy = await client.post(
                    "/api/v1/tools",
                    json={
                        "name": "legacy_script",
                        "kind": "script",
                        "description": "旧客户端脚本",
                        "input_schema": {"type": "object"},
                        "script_language": "python",
                        "source_code": "print('{}')",
                    },
                )
                assert legacy.status_code == 201, legacy.text
                assert legacy.json()["data"]["display_name"] == "legacy_script"
                assert legacy.json()["data"]["model_name"].endswith("_legacy_script")

                assert (await client.delete(f"/api/v1/tools/{conflict_id}")).status_code == 200
                recreated = await client.post(
                    "/api/v1/tools",
                    json={**draft, "display_name": "另一个显示名称"},
                )
                assert recreated.status_code == 201, recreated.text
                assert recreated.json()["data"]["id"] != conflict_id

            async with sessions() as db:
                tool = await db.get(UserTool, created["id"])
                versions = (await db.scalars(select(UserToolVersion).where(UserToolVersion.tool_id == tool.id))).all()
                assert len(versions) == 2
                assert {version.content_hash for version in versions} == {created["content_hash"]}
        finally:
            app.dependency_overrides.clear()
            await engine.dispose()

    asyncio.run(exercise())


def test_skill_dependencies_use_stable_calling_identity(monkeypatch) -> None:
    definition = UserTool(id=1, owner_id=1, name="tool_abc", display_name="天气查询")
    required = model_tool_name(definition)
    monkeypatch.setattr(
        "app.services.skills.package_runtime.execution_config",
        lambda files: {"required_tools": [required]},
    )
    version = SkillVersion(files={}, manifest=[{"package_file": True}])

    async def exercise() -> None:
        await require_dependencies(None, [version], [definition])
        definition.display_name = "天气查询 新版"
        await require_dependencies(None, [version], [definition])
        with pytest.raises(CustomException):
            await require_dependencies(None, [version], [])
        colliding = UserTool(id=2, owner_id=2, name=required)
        with pytest.raises(CustomException):
            await require_dependencies(None, [version], [definition, colliding])

    asyncio.run(exercise())
