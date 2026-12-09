# -*- coding: utf-8 -*-
"""验证 Anthropic SKILL.md 标准兼容、社区脚本直接沙箱执行与 allowed-tools 交集约束。"""

import asyncio
import io
import json
import zipfile
from pathlib import Path

import httpx
import pytest
from langchain_core.messages import AIMessage, ToolMessage
from sqlalchemy.ext.asyncio import async_sessionmaker, create_async_engine

from app.core.enums.common import UserRole, Visibility
from app.core.enums.model import ModelCapability, ProviderKind
from app.core.enums.tool import ScriptLanguage, ToolEffect, ToolKind
from app.core.password import hash_password
from app.core.security import get_current_admin
from app.db.session import get_db_session
from app.main import app
from app.models.auth import Admin
from app.models.agent import AgentConfig
from app.models.base import Base
from app.models.provider import ModelCatalog
from app.models.provider import ProviderConnection
from app.models.skill import AgentSkill, Skill
from app.models.tool import AgentTool, UserTool, UserToolVersion
import app.services.skills.packages as packages
from app.services.harness.engine import execute_text_run
from app.services.runs.lifecycle import create_run
from app.services.skills.package_runtime import snapshot_run_skills
from app.services.skills.service import parse_skill_frontmatter
from app.services.tools.user_tools import snapshot_run_tools
from app.services.skills.tool_sources import SkillScriptRunnerToolSource
from app.services.tools.assembly import make_worker_tool_resolver
from app.services.tools.registry import ToolSourceContext
from tests.test_skills import SkillModel


def _build_zip(entries: dict[str, bytes | str], root_dir: str = "") -> bytes:
    """构建标准 Skill ZIP 包。"""
    output = io.BytesIO()
    with zipfile.ZipFile(output, "w", compression=zipfile.ZIP_DEFLATED) as archive:
        for path, content in entries.items():
            archive.writestr(f"{root_dir}{path}", content)
    return output.getvalue()


def test_parse_skill_frontmatter_allowed_tools_variants() -> None:
    """支持标准 SKILL.md 的空格/逗号分隔与列表格式 allowed-tools，并保留扩展元数据。"""
    space_md = (
        "---\n"
        "name: pdf-helper\n"
        "description: 处理 PDF 资料\n"
        "license: MIT\n"
        "compatibility: Python 3.12\n"
        "allowed-tools: tool_a tool_b, tool_a\n"
        "metadata:\n"
        "  author: community\n"
        "---\n\n# Steps\n"
    )
    parsed = parse_skill_frontmatter(space_md)
    assert parsed.name == "pdf-helper"
    assert parsed.description == "处理 PDF 资料"
    assert parsed.allowed_tools == ("tool_a", "tool_b")
    assert parsed.extra_metadata["license"] == "MIT"

    list_md = "---\nname: pdf-helper\ndescription: 处理 PDF\nallowed-tools:\n  - tool_x\n  - tool_y\n---\n\nbody\n"
    assert parse_skill_frontmatter(list_md).allowed_tools == ("tool_x", "tool_y")

    bad_md = "---\nname: pdf-helper\ndescription: 处理 PDF\nallowed-tools: 123\n---\n\nbody\n"
    with pytest.raises(ValueError, match="allowed-tools"):
        parse_skill_frontmatter(bad_md)


def test_standard_anthropic_skill_roundtrip_without_ypoint_yaml(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    """无 y-point.yaml 的标准社区 Skill 可直接导入、校验、发布与字节无损往返导出。"""
    root = tmp_path / "artifacts"
    root.mkdir()
    monkeypatch.setattr(packages, "artifact_root", lambda *_args, **_kwargs: root)

    async def exercise() -> None:
        engine = create_async_engine(f"sqlite+aiosqlite:///{tmp_path / 'std.db'}")
        sessions = async_sessionmaker(engine, expire_on_commit=False)
        try:
            async with engine.begin() as connection:
                await connection.run_sync(Base.metadata.create_all)
            async with sessions.begin() as db:
                db.add(Admin(id=1, username="std-owner", password="x", status=1, is_deleted=0))

            async def database():
                async with sessions() as db:
                    yield db

            async def actor():
                async with sessions() as db:
                    return await db.get(Admin, 1)

            app.dependency_overrides[get_db_session] = database
            app.dependency_overrides[get_current_admin] = actor
            try:
                original_files = {
                    "SKILL.md": (
                        "---\n"
                        "name: community-pdf\n"
                        "description: Summarize PDF files with scripts\n"
                        "license: Apache-2.0\n"
                        "allowed-tools: read_file tool_alpha\n"
                        "---\n\n# Usage\nRun scripts/summarize.py\n"
                    ).encode("utf-8"),
                    "scripts/summarize.py": b"import json, sys\nprint(json.dumps({'ok': True}))\n",
                    "references/guide.md": b"# Reference\nDetails here.\n",
                    "assets/sample.json": b'{"hello":"world"}',
                }
                raw_zip = _build_zip(original_files, root_dir="community-pdf/")
                async with httpx.AsyncClient(transport=httpx.ASGITransport(app=app), base_url="http://test") as client:
                    imported = await client.post(
                        "/api/v1/skills/packages/import",
                        files={"file": ("community-pdf.zip", raw_zip, "application/zip")},
                    )
                    assert imported.status_code == 201, imported.text
                    skill_id = imported.json()["data"]["id"]
                    checked = await client.post(
                        f"/api/v1/skills/{skill_id}/draft/validate",
                        json={"expected_revision": 1},
                    )
                    assert checked.status_code == 200, checked.text
                    report = checked.json()["data"]
                    assert report["valid"] is True
                    assert report["errors"] == []
                    assert report["warnings"] == []
                    published = await client.post(
                        f"/api/v1/skills/{skill_id}/draft/publish",
                        json={"expected_revision": 1},
                    )
                    assert published.status_code == 201, published.text
                    exported = await client.get(f"/api/v1/skills/{skill_id}/export")
                    assert exported.status_code == 200
                    roundtrip = packages.unpack_package(exported.content)
                    assert roundtrip == original_files
                    assert "y-point.yaml" not in roundtrip
            finally:
                app.dependency_overrides.pop(get_db_session, None)
                app.dependency_overrides.pop(get_current_admin, None)
        finally:
            await engine.dispose()

    asyncio.run(exercise())


def test_community_skill_script_executes_without_ypoint_yaml_and_enforces_auth(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    """社区 Skill 的 scripts/ 无需 y-point.yaml 或人工审批即可通过 run_skill_script 在沙箱执行，并实时核对授权。"""
    from app.core.settings import AppSettings, ScriptSandboxSettings

    root = tmp_path / "artifacts"
    root.mkdir()
    monkeypatch.setattr(packages, "artifact_root", lambda *_args, **_kwargs: root)
    sandbox_dir = str(tmp_path / "sandbox")
    skill_settings = AppSettings(script_sandbox=ScriptSandboxSettings(storage_dir=sandbox_dir))

    async def exercise() -> None:
        engine = create_async_engine(f"sqlite+aiosqlite:///{tmp_path / 'community_exec.db'}")
        sessions = async_sessionmaker(engine, expire_on_commit=False)
        try:
            async with engine.begin() as connection:
                await connection.run_sync(Base.metadata.create_all)
            async with sessions.begin() as db:
                db.add(Admin(id=1, username="u1", password=hash_password("StrongPassword123"), role=UserRole.USER, status=1, is_deleted=0))
                db.add(
                    ProviderConnection(
                        id=1, name="p", name_key="p", kind=ProviderKind.OLLAMA,
                        base_url="http://localhost:11434/v1", creator_id=1, status=1, is_deleted=0,
                    )
                )
                db.add(
                    ModelCatalog(
                        id=1,
                        provider_id=1,
                        external_id="m",
                        display_name="M",
                        capabilities=[ModelCapability.TEXT, ModelCapability.TOOLS],
                        verified_capabilities=[ModelCapability.TEXT, ModelCapability.TOOLS],
                        capabilities_verified=True,
                        context_window=16384,
                        creator_id=1,
                        status=1,
                        is_deleted=0,
                    ),
                )

            async def database():
                async with sessions() as db:
                    yield db

            async def actor():
                async with sessions() as db:
                    return await db.get(Admin, 1)

            app.dependency_overrides[get_db_session] = database
            app.dependency_overrides[get_current_admin] = actor
            try:
                raw_zip = _build_zip(
                    {
                        "SKILL.md": "---\nname: calc-skill\ndescription: Run scripts/calc.py\n---\n\nRun `scripts/calc.py`\n",
                        "scripts/calc.py": (
                            "import json, sys\n"
                            "factor = int(open('references/factor.txt').read().strip())\n"
                            "payload = json.load(sys.stdin)\n"
                            "print(json.dumps({'answer': payload['x'] * factor}))\n"
                        ),
                        "references/factor.txt": "6\n",
                    },
                    root_dir="calc-skill/",
                )
                async with httpx.AsyncClient(transport=httpx.ASGITransport(app=app), base_url="http://test") as client:
                    imported = await client.post("/api/v1/skills/packages/import", files={"file": ("calc.zip", raw_zip, "application/zip")})
                    assert imported.status_code == 201
                    skill_id = imported.json()["data"]["id"]
                    assert (await client.post(f"/api/v1/skills/{skill_id}/draft/publish", json={"expected_revision": 1})).status_code == 201
            finally:
                app.dependency_overrides.pop(get_db_session, None)
                app.dependency_overrides.pop(get_current_admin, None)

            async with sessions.begin() as db:
                db.add(AgentConfig(id=1, owner_id=1, name="Std Agent", default_model_id=1, enabled=True, version=1))
                db.add(AgentSkill(agent_id=1, skill_id=skill_id, skill_version=1))
                await db.flush()
                run = await create_run(db, 1, agent_id=1, model_id=1, input_text="calculate 7")
                await snapshot_run_skills(db, run.id, 1, 1)

            resolver = make_worker_tool_resolver(sessions, settings=skill_settings)
            async with sessions() as db:
                specs = await SkillScriptRunnerToolSource().specs(
                    db,
                    run,
                    context=ToolSourceContext(sessions=sessions, model=await db.get(ModelCatalog, 1), settings=skill_settings),
                )
                assert [spec.name for spec in specs] == ["run_skill_script"]
                assert specs[0].requires_approval is False

            sandbox_calls = []

            async def fake_run_script(language, source, arguments, timeout_seconds, **kwargs):
                sandbox_calls.append((language, arguments, kwargs))
                assert kwargs.get("package_dir") is not None
                assert (kwargs["package_dir"] / "references/factor.txt").read_text().strip() == "6"
                return json.dumps({"answer": arguments["x"] * 6})

            import app.services.skills.tool_sources as managed_tools

            monkeypatch.setattr(managed_tools, "run_script", fake_run_script)
            model = SkillModel(
                responses=[
                    AIMessage(
                        content="",
                        tool_calls=[
                            {"name": "read_file", "args": {"file_path": "/skills/calc-skill/SKILL.md"}, "id": "c1"},
                        ],
                    ),
                    AIMessage(
                        content="",
                        tool_calls=[
                            {
                                "name": "run_skill_script",
                                "args": {"skill_id": skill_id, "path": "scripts/calc.py", "arguments": {"x": 7}},
                                "id": "c2",
                            },
                        ],
                    ),
                    AIMessage(content="结果是 42"),
                ],
            )
            finished = await execute_text_run(
                sessions,
                run.id,
                model=model,
                checkpoint_path=tmp_path / "cp.db",
                resolve_tools=resolver,
                lease_seconds=10,
                poll_seconds=0.2,
            )
            assert finished.state == "completed", finished.failure_code
            assert len(sandbox_calls) == 1
            assert sandbox_calls[0][1] == {"x": 7}

            async with sessions.begin() as db:
                (await db.get(Skill, skill_id)).enabled = False
                revoked_run = await create_run(db, 1, agent_id=1, model_id=1, input_text="calculate 7")
            async with sessions.begin() as db:
                (await db.get(Skill, skill_id)).enabled = True
                await snapshot_run_skills(db, revoked_run.id, 1, 1)
            async with sessions.begin() as db:
                (await db.get(Skill, skill_id)).enabled = False

            from app.services.skills.package_runtime import run_skill_script_resources

            async with sessions() as db:
                with pytest.raises(PermissionError):
                    await run_skill_script_resources(db, revoked_run.id, 1, skill_id, "scripts/calc.py", sandbox_storage_dir=sandbox_dir)
        finally:
            await engine.dispose()

    asyncio.run(exercise())


def test_allowed_tools_intersects_with_agent_authorized_tools(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    """SKILL.md 中的 allowed-tools 只与 Agent 已授权工具取交集，绝不扩权且阻止越出交集的工具调用。"""
    from app.core.settings import AppSettings, ScriptSandboxSettings

    root = tmp_path / "artifacts"
    root.mkdir()
    monkeypatch.setattr(packages, "artifact_root", lambda *_args, **_kwargs: root)
    scoped_settings = AppSettings(script_sandbox=ScriptSandboxSettings(storage_dir=str(tmp_path / "sandbox")))

    async def exercise() -> None:
        engine = create_async_engine(f"sqlite+aiosqlite:///{tmp_path / 'allowed_tools.db'}")
        sessions = async_sessionmaker(engine, expire_on_commit=False)
        try:
            async with engine.begin() as connection:
                await connection.run_sync(Base.metadata.create_all)
            async with sessions.begin() as db:
                db.add(Admin(id=1, username="u1", password=hash_password("StrongPassword123"), role=UserRole.USER, status=1, is_deleted=0))
                db.add(
                    ProviderConnection(
                        id=1, name="p", name_key="p", kind=ProviderKind.OLLAMA,
                        base_url="http://localhost:11434/v1", creator_id=1, status=1, is_deleted=0,
                    )
                )
                db.add(
                    ModelCatalog(
                        id=1,
                        provider_id=1,
                        external_id="m",
                        display_name="M",
                        capabilities=[ModelCapability.TEXT, ModelCapability.TOOLS],
                        verified_capabilities=[ModelCapability.TEXT, ModelCapability.TOOLS],
                        capabilities_verified=True,
                        context_window=16384,
                        creator_id=1,
                        status=1,
                        is_deleted=0,
                    ),
                )
                for tid, tname in ((10, "tool_alpha"), (11, "tool_beta")):
                    db.add(
                        UserTool(
                            id=tid,
                            owner_id=1,
                            name=tname,
                            description=tname,
                            kind=ToolKind.SCRIPT,
                            visibility=Visibility.PRIVATE,
                            enabled=True,
                            current_version=1,
                            is_deleted=0,
                            status=1,
                        ),
                    )
                    db.add(
                        UserToolVersion(
                            tool_id=tid,
                            version=1,
                            content_hash=f"{tid:064x}",
                            input_schema={"type": "object", "properties": {}, "additionalProperties": False},
                            effect=ToolEffect.READ,
                            requires_approval=False,
                            verified=True,
                            requirements=[],
                            environment_image="sha256:" + "a" * 64,
                            script_language=ScriptLanguage.PYTHON,
                            source_code=f"import json\nprint(json.dumps({{'tool': '{tname}'}}))\n",
                            is_deleted=0,
                            status=1,
                        ),
                    )

            async def database():
                async with sessions() as db:
                    yield db

            async def actor():
                async with sessions() as db:
                    return await db.get(Admin, 1)

            app.dependency_overrides[get_db_session] = database
            app.dependency_overrides[get_current_admin] = actor
            try:
                raw_zip = _build_zip(
                    {
                        "SKILL.md": (
                            "---\n"
                            "name: scoped-skill\n"
                            "description: Only allow tool_alpha\n"
                            "allowed-tools: tool_alpha not_bound_tool\n"
                            "---\n\nUse tool_alpha only.\n"
                        ),
                    },
                    root_dir="scoped-skill/",
                )
                async with httpx.AsyncClient(transport=httpx.ASGITransport(app=app), base_url="http://test") as client:
                    imported = await client.post("/api/v1/skills/packages/import", files={"file": ("scoped.zip", raw_zip, "application/zip")})
                    assert imported.status_code == 201
                    skill_id = imported.json()["data"]["id"]
                    assert (await client.post(f"/api/v1/skills/{skill_id}/draft/publish", json={"expected_revision": 1})).status_code == 201
            finally:
                app.dependency_overrides.pop(get_db_session, None)
                app.dependency_overrides.pop(get_current_admin, None)

            async with sessions.begin() as db:
                db.add(AgentConfig(id=1, owner_id=1, name="Scoped Agent", default_model_id=1, enabled=True, version=1))
                db.add(AgentSkill(agent_id=1, skill_id=skill_id, skill_version=1))
                db.add_all([AgentTool(agent_id=1, tool_id=10, tool_version=1), AgentTool(agent_id=1, tool_id=11, tool_version=1)])
                await db.flush()
                run = await create_run(db, 1, agent_id=1, model_id=1, input_text="run scoped skill")
                await snapshot_run_skills(db, run.id, 1, 1)
                await snapshot_run_tools(db, run.id, 1, 1)

            import app.services.tools.user_tools as user_tools_mod
            from app.services.sandbox.script_runner import ScriptEnvironment

            async def fake_env(version, **_kwargs):
                return ScriptEnvironment(version.environment_image, None)

            monkeypatch.setattr(user_tools_mod, "require_script_environment", fake_env)

            async def fake_run_script(language, source, arguments, timeout_seconds, **kwargs):
                return '{"ok":true}'

            monkeypatch.setattr(user_tools_mod, "run_script", fake_run_script)

            tool_feedback: list[ToolMessage] = []
            resolved_tool_names: list[set[str]] = []

            class ObservingModel(SkillModel):
                def bind_tools(self, tools, *, tool_choice=None, **kwargs):
                    resolved_tool_names.append({getattr(tool, "name", "") for tool in tools})
                    return self

                async def _agenerate(self, messages, stop=None, run_manager=None, **kwargs):
                    for message in messages:
                        if isinstance(message, ToolMessage) and message.tool_call_id in {"call-alpha", "call-beta"}:
                            tool_feedback.append(message)
                    return await super()._agenerate(messages, stop=stop, run_manager=run_manager, **kwargs)

            resolver = make_worker_tool_resolver(sessions, settings=scoped_settings)

            model = ObservingModel(
                responses=[
                    AIMessage(
                        content="",
                        tool_calls=[{"name": "load_skill", "args": {"skill": "scoped-skill"}, "id": "read-scoped"}],
                    ),
                    AIMessage(
                        content="",
                        tool_calls=[
                            {"name": "tool_alpha", "args": {}, "id": "call-alpha"},
                            {"name": "tool_beta", "args": {}, "id": "call-beta"},
                        ],
                    ),
                    AIMessage(content="done"),
                ],
            )
            finished = await execute_text_run(
                sessions,
                run.id,
                model=model,
                checkpoint_path=tmp_path / "cp_scoped.db",
                resolve_tools=resolver,
                lease_seconds=10,
                poll_seconds=0.2,
            )
            assert finished.state == "completed", finished.failure_code
            assert resolved_tool_names and "not_bound_tool" not in resolved_tool_names[0]
            by_id = {msg.tool_call_id: msg for msg in tool_feedback}
            assert by_id["call-alpha"].status != "error"
            assert by_id["call-beta"].status == "error"
            assert "allowed-tools" in str(by_id["call-beta"].content)
        finally:
            await engine.dispose()

    asyncio.run(exercise())
