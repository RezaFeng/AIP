# -*- coding: utf-8 -*-
"""验证开放 Agent Skills SKILL.md 标准兼容、单规范 ZIP 往返、包内脚本执行与全场景 allowed-tools 交集约束。"""

import asyncio
import io
import json
import zipfile
from pathlib import Path
from uuid import NAMESPACE_URL, uuid5

import httpx
import pytest
from langchain_core.messages import AIMessage, ToolMessage
from sqlalchemy import select
from sqlalchemy.ext.asyncio import async_sessionmaker, create_async_engine

from app.core.config import get_config
from app.core.enums.artifact import ArtifactOrigin
from app.core.enums.common import UserRole, Visibility
from app.core.enums.model import ModelCapability, ProviderKind
from app.core.enums.run import RunEventType
from app.core.enums.tool import ScriptLanguage, ToolEffect, ToolKind
from app.core.password import hash_password
from app.core.security import get_current_admin
from app.core.settings import AppSettings, ArtifactStorageSettings, ScriptSandboxSettings
from app.db.session import get_db_session
from app.main import app
from app.models.agent import AgentConfig
from app.models.artifact import Artifact
from app.models.auth import Admin
from app.models.base import Base
from app.models.provider import ModelCatalog, ProviderConnection
from app.models.run import AgentRunEvent
from app.models.skill import AgentSkill, Skill
from app.models.tool import AgentTool, UserTool, UserToolVersion
from app.services.harness.engine import execute_text_run
from app.services.runs.lifecycle import create_run
from app.services.skills.bindings import resolve_run_skill, snapshot_run_skills
from app.services.skills.package import parse_skill_frontmatter, unpack_package_zip
import app.services.skills.tool_source as skill_tool_source
from app.services.skills.tool_source import SkillScriptRunnerToolSource
from app.services.tools.assembly import make_worker_tool_resolver
from app.services.tools.registry import ToolSourceContext
from app.services.tools.user_tools import snapshot_run_tools
from tests.test_skills import SkillModel


def _build_zip(entries: dict[str, bytes | str], root_dir: str = "") -> bytes:
    """构建标准 Skill ZIP 包。"""
    output = io.BytesIO()
    with zipfile.ZipFile(output, "w", compression=zipfile.ZIP_DEFLATED) as archive:
        for path, content in entries.items():
            archive.writestr(f"{root_dir}{path}", content)
    return output.getvalue()


def test_parse_skill_frontmatter_allowed_tools_variants() -> None:
    """支持标准 SKILL.md 的空格/逗号分隔与列表格式 allowed-tools，剥离正文并拒绝 YAML 锚点。"""
    space_md = (
        "---\n"
        "name: pdf-helper\n"
        "description: 处理 PDF 资料\n"
        "license: MIT\n"
        "compatibility: Python 3.12\n"
        "allowed-tools: tool_a tool_b, tool_a\n"
        "metadata:\n"
        "  author: community\n"
        "---\n\n# Steps\nUse carefully.\n"
    )
    parsed = parse_skill_frontmatter(space_md)
    assert parsed.name == "pdf-helper"
    assert parsed.description == "处理 PDF 资料"
    assert parsed.allowed_tools == ("tool_a", "tool_b")
    assert parsed.extra_metadata["license"] == "MIT"
    assert parsed.body == "# Steps\nUse carefully.\n"

    list_md = "---\nname: pdf-helper\ndescription: 处理 PDF\nallowed-tools:\n  - tool_x\n  - tool_y\n---\n\nbody\n"
    assert parse_skill_frontmatter(list_md).allowed_tools == ("tool_x", "tool_y")

    bad_md = "---\nname: pdf-helper\ndescription: 处理 PDF\nallowed-tools: 123\n---\n\nbody\n"
    with pytest.raises(ValueError, match="allowed-tools"):
        parse_skill_frontmatter(bad_md)

    anchor_md = "---\nname: &n pdf-helper\ndescription: *n\n---\nbody\n"
    with pytest.raises(ValueError, match="锚点"):
        parse_skill_frontmatter(anchor_md)


def test_standard_anthropic_skill_roundtrip_single_zip_artifact(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    """无 y-point.yaml 的标准社区 Skill 可直接导入发布、单 ZIP 落库与字节无损往返导出。"""
    root = tmp_path / "artifacts"
    root.mkdir(mode=0o700)
    cfg = get_config()
    monkeypatch.setattr(cfg, "ARTIFACT_STORAGE_DIR", str(root))
    monkeypatch.setattr(cfg, "ARTIFACT_STORAGE_BACKEND", "local")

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
                        "allowed-tools: execute_python tool_alpha\n"
                        "---\n\n# Usage\nRun scripts/summarize.py\n"
                    ).encode("utf-8"),
                    "scripts/summarize.py": b"import json, sys\nprint(json.dumps({'ok': True}))\n",
                    "references/guide.md": b"# Reference\nDetails here.\n",
                    "assets/sample.json": b'{"hello":"world"}',
                }
                raw_zip = _build_zip(original_files, root_dir="community-pdf/")
                async with httpx.AsyncClient(transport=httpx.ASGITransport(app=app), base_url="http://test") as client:
                    imported = await client.post(
                        "/api/v1/skills/import",
                        files={"file": ("community-pdf.zip", raw_zip, "application/zip")},
                    )
                    assert imported.status_code == 201, imported.text
                    payload = imported.json()["data"]
                    skill_id = payload["id"]
                    assert payload["current_version"] == 1
                    assert payload["warnings"] == []

                    exported = await client.get(f"/api/v1/skills/{skill_id}/export")
                    assert exported.status_code == 200
                    roundtrip = unpack_package_zip(exported.content)
                    assert roundtrip == original_files
                    assert "y-point.yaml" not in roundtrip

                async with sessions() as db:
                    artifacts = (
                        await db.scalars(select(Artifact).where(Artifact.source == ArtifactOrigin.SKILL_RESOURCE))
                    ).all()
                    # 单规范 ZIP 存储：整个 4 文件包仅生成 1 条 Artifact 记录
                    assert len(artifacts) == 1
            finally:
                app.dependency_overrides.pop(get_db_session, None)
                app.dependency_overrides.pop(get_current_admin, None)
        finally:
            await engine.dispose()

    asyncio.run(exercise())


def test_community_skill_script_executes_without_ypoint_yaml_and_enforces_auth(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    """社区 Skill 的 scripts/ 可经 run_skill_script 在只读无网沙箱执行（含动态激活），精确上报阶段并实时撤权。"""
    root = tmp_path / "artifacts"
    root.mkdir(mode=0o700)
    sandbox_dir = tmp_path / "sandbox"
    sandbox_dir.mkdir(mode=0o700)
    cfg = get_config()
    monkeypatch.setattr(cfg, "ARTIFACT_STORAGE_DIR", str(root))
    monkeypatch.setattr(cfg, "ARTIFACT_STORAGE_BACKEND", "local")
    monkeypatch.setattr(cfg, "SCRIPT_SANDBOX_STORAGE_DIR", str(sandbox_dir))
    skill_settings = AppSettings(
        artifact=ArtifactStorageSettings(storage_dir=str(root), storage_backend="local"),
        script_sandbox=ScriptSandboxSettings(storage_dir=str(sandbox_dir)),
    )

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
                        id=1,
                        name="p",
                        name_key="p",
                        kind=ProviderKind.OLLAMA,
                        base_url="http://localhost:11434/v1",
                        creator_id=1,
                        status=1,
                        is_deleted=0,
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
                    imported = await client.post("/api/v1/skills/import", files={"file": ("calc.zip", raw_zip, "application/zip")})
                    assert imported.status_code == 201, imported.text
                    skill_id = imported.json()["data"]["id"]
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

            monkeypatch.setattr(skill_tool_source, "run_script", fake_run_script)
            model = SkillModel(
                responses=[
                    AIMessage(
                        content="",
                        tool_calls=[
                            {"name": "load_skill", "args": {"skill": "calc-skill"}, "id": "c1"},
                        ],
                    ),
                    AIMessage(
                        content="",
                        tool_calls=[
                            {
                                "name": "run_skill_script",
                                "args": {"skill": "calc-skill", "path": "scripts/calc.py", "arguments": {"x": 7}},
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
                settings=skill_settings,
            )
            assert finished.state == "completed", finished.failure_code
            assert len(sandbox_calls) == 1
            assert sandbox_calls[0][1] == {"x": 7}

            async with sessions() as db:
                completed_events = (
                    await db.scalars(
                        select(AgentRunEvent).where(
                            AgentRunEvent.run_id == run.id,
                            AgentRunEvent.event_type == RunEventType.TOOL_COMPLETED,
                        )
                    )
                ).all()
                by_id = {ev.tool_call_id: ev for ev in completed_events}
                c2_id = str(uuid5(NAMESPACE_URL, f"{run.id}:c2"))
                assert by_id[c2_id].details.get("skill_phase") == "script"
                assert by_id[c2_id].details.get("display_name") == "calc-skill@v1 / scripts/calc.py"

            # 停用后实时拒绝解析与脚本执行
            async with sessions.begin() as db:
                revoked_run = await create_run(db, 1, agent_id=1, model_id=1, input_text="calculate 7")
                await snapshot_run_skills(db, revoked_run.id, 1, 1)
            async with sessions.begin() as db:
                (await db.get(Skill, skill_id)).enabled = False
            async with sessions() as db:
                with pytest.raises(PermissionError):
                    await resolve_run_skill(db, revoked_run.id, 1, skill_id)
        finally:
            await engine.dispose()

    asyncio.run(exercise())


@pytest.mark.parametrize("mounted_on_agent", [True, False], ids=["mounted-skill", "dynamically-discovered-skill"])
def test_allowed_tools_intersects_with_agent_authorized_tools(tmp_path: Path, monkeypatch: pytest.MonkeyPatch, mounted_on_agent: bool) -> None:
    """无论预挂载还是动态加载的 Skill，allowed-tools 均只与 Agent 已授权工具取交集，绝不扩权且阻止越界调用。"""
    root = tmp_path / "artifacts"
    root.mkdir(mode=0o700)
    sandbox_dir = tmp_path / "sandbox"
    sandbox_dir.mkdir(mode=0o700)
    cfg = get_config()
    monkeypatch.setattr(cfg, "ARTIFACT_STORAGE_DIR", str(root))
    monkeypatch.setattr(cfg, "ARTIFACT_STORAGE_BACKEND", "local")
    monkeypatch.setattr(cfg, "SCRIPT_SANDBOX_STORAGE_DIR", str(sandbox_dir))
    scoped_settings = AppSettings(
        artifact=ArtifactStorageSettings(storage_dir=str(root), storage_backend="local"),
        script_sandbox=ScriptSandboxSettings(storage_dir=str(sandbox_dir)),
    )

    async def exercise() -> None:
        engine = create_async_engine(f"sqlite+aiosqlite:///{tmp_path / f'allowed_{mounted_on_agent}.db'}")
        sessions = async_sessionmaker(engine, expire_on_commit=False)
        try:
            async with engine.begin() as connection:
                await connection.run_sync(Base.metadata.create_all)
            async with sessions.begin() as db:
                db.add(Admin(id=1, username="u1", password=hash_password("StrongPassword123"), role=UserRole.USER, status=1, is_deleted=0))
                db.add(
                    ProviderConnection(
                        id=1,
                        name="p",
                        name_key="p",
                        kind=ProviderKind.OLLAMA,
                        base_url="http://localhost:11434/v1",
                        creator_id=1,
                        status=1,
                        is_deleted=0,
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
                    imported = await client.post("/api/v1/skills/import", files={"file": ("scoped.zip", raw_zip, "application/zip")})
                    assert imported.status_code == 201, imported.text
                    skill_id = imported.json()["data"]["id"]
            finally:
                app.dependency_overrides.pop(get_db_session, None)
                app.dependency_overrides.pop(get_current_admin, None)

            async with sessions.begin() as db:
                db.add(AgentConfig(id=1, owner_id=1, name="Scoped Agent", default_model_id=1, enabled=True, version=1))
                if mounted_on_agent:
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
                checkpoint_path=tmp_path / f"cp_scoped_{mounted_on_agent}.db",
                resolve_tools=resolver,
                lease_seconds=10,
                poll_seconds=0.2,
                settings=scoped_settings,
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


def test_run_skill_script_large_plain_text_output_delivers_txt_artifact(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    """run_skill_script 返回超过预览阈值的非 JSON 纯文本时应平滑落盘为 .txt 产物并可分页回读，不抛 JSONDecodeError。"""
    from app.core.settings import RunRuntimeSettings
    from app.services.runs.lifecycle import claim_run
    from app.services.skills.registry import import_skill_zip
    from app.services.tools.builtin.tool_results import read_result_page

    root = tmp_path / "artifacts"
    root.mkdir(mode=0o700)
    sandbox_dir = tmp_path / "sandbox"
    sandbox_dir.mkdir(mode=0o700)
    settings = AppSettings(
        artifact=ArtifactStorageSettings(storage_dir=str(root), storage_backend="local"),
        script_sandbox=ScriptSandboxSettings(storage_dir=str(sandbox_dir)),
        run=RunRuntimeSettings(script_result_preview_bytes=256),
    )

    async def exercise() -> None:
        engine = create_async_engine(f"sqlite+aiosqlite:///{tmp_path / 'plain_output.db'}")
        sessions = async_sessionmaker(engine, expire_on_commit=False)
        try:
            async with engine.begin() as conn:
                await conn.run_sync(Base.metadata.create_all)
            async with sessions.begin() as db:
                db.add(Admin(id=1, username="u1", password=hash_password("StrongPassword123"), role=UserRole.USER, status=1, is_deleted=0))
                db.add(
                    ProviderConnection(
                        id=1,
                        name="p",
                        name_key="p",
                        kind=ProviderKind.OLLAMA,
                        base_url="http://localhost:11434/v1",
                        creator_id=1,
                        status=1,
                        is_deleted=0,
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
                    )
                )
            raw_zip = _build_zip(
                {
                    "SKILL.md": "---\nname: plain-reporter\ndescription: 输出纯文本报告\n---\n\nRun scripts/report.py\n",
                    "scripts/report.py": "print('plain')\n",
                },
                root_dir="plain-reporter/",
            )
            async with sessions() as db:
                skill, _, _ = await import_skill_zip(db, 1, raw_zip, artifact_settings=settings.artifact)
            async with sessions.begin() as db:
                db.add(AgentConfig(id=1, owner_id=1, name="Plain Agent", default_model_id=1, enabled=True, version=1))
                db.add(AgentSkill(agent_id=1, skill_id=skill.id, skill_version=1))
                await db.flush()
                run = await create_run(db, 1, agent_id=1, model_id=1, input_text="generate plain report")
                await snapshot_run_skills(db, run.id, 1, 1)
                claimed = await claim_run(db, run.id)

            plain_body = "\n".join(f"LINE-{idx:03d}: 非 JSON 业务纯文本输出明细" for idx in range(40))

            async def fake_run_script(language, source, arguments, timeout_seconds, **kwargs):
                assert kwargs.get("allow_plain_output") is True
                return plain_body

            monkeypatch.setattr(skill_tool_source, "run_script", fake_run_script)
            resolver = make_worker_tool_resolver(sessions, settings=settings)
            async with sessions() as db:
                tools = (await resolver(db, claimed)).tools
            from app.services.tools.execution import TOOL_RUNTIME_CONFIG_KEY, ToolInvocationRuntime

            runner = next(t for t in tools if t.name == "run_skill_script")
            delivered = json.loads(
                await runner.ainvoke(
                    {"skill": "plain-reporter", "path": "scripts/report.py"},
                    config={"configurable": {TOOL_RUNTIME_CONFIG_KEY: ToolInvocationRuntime(tool_call_id="call-plain-1")}},
                )
            )
            assert delivered["delivery"] == "stored"
            assert delivered["media_type"] == "text/plain"
            assert delivered["filename"].endswith(".txt")
            assert delivered["source"]["skill_id"] == skill.id

            async with sessions() as db:
                page = await read_result_page(
                    db,
                    delivered["artifact_id"],
                    1,
                    offset=0,
                    max_chars=5000,
                    run_id=claimed.id,
                    settings=settings,
                )
                assert page["fragment_format"] == "plain_text_fragment"
                assert page["complete"] is True
                assert page["text_fragment"] == plain_body
        finally:
            await engine.dispose()

    asyncio.run(exercise())
