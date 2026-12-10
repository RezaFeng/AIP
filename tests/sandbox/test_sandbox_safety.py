# -*- coding: utf-8 -*-
"""验证沙箱容器资源边界、环境固定、镜像引用保护与安全清理。"""

import app.services.sandbox.script_runner as tool_environments
import asyncio
import importlib.util
import json
import pytest
import shutil
import subprocess
from datetime import timedelta
from pathlib import Path
from sqlalchemy import select
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker, create_async_engine
from unittest.mock import AsyncMock
from uuid import uuid4
from ypoint_cli import deploy
from app.cli.sandbox_images import image_references
from app.core.config import get_config
from app.core.enums.common import Visibility
from app.core.enums.run import RunCallFailure
from app.core.enums.tool import ScriptLanguage, ToolEffect, ToolEnvironmentState, ToolKind, ToolLeaseKind
from app.core.settings import ScriptSandboxSettings
from app.models.base import Base, shanghai_now
from app.models.tool import RunTool, ToolExecutionLease, UserTool, UserToolVersion
from app.services.sandbox.script_runner import SandboxConfigurationError, SandboxExecutionError, run_script
from app.services.tools.execution import tool_exception_failure
from tests.support.paths import REPO_ROOT


# ── test_sandbox_safety ──

CURRENT = "sha256:" + "a" * 64
OLD = "sha256:" + "b" * 64
UNUSED = "sha256:" + "c" * 64


def reference_snapshot(**changes) -> str:
    """生成具备部署当前镜像引用的受控快照。"""
    values = {
        "version": 2,
        "unbound_details": [],
        "images": {
            CURRENT: ["deployment-config"],
            OLD: ["tool:1:v1"],
        },
        "unresolved": 0,
        "busy": False,
    }
    values.update(changes)
    return json.dumps(values)


@pytest.mark.parametrize("dry_run", [False, True])
def test_cleanup_preserves_referenced_versions_and_previews_without_mutation(monkeypatch: pytest.MonkeyPatch, dry_run: bool) -> None:
    """历史版本和当前镜像始终保留，只有显式执行才移除无引用标签。"""
    calls = []
    identities = {
        "sandbox:1": CURRENT,
        **{f"y-point-script-sandbox-pinned:{identifier[7:]}": identifier for identifier in (CURRENT, OLD, UNUSED)},
    }

    def execute(command, *, capture=False, root=None, env=None):
        """在真实预检逻辑外模拟 Docker 命令，不访问现有镜像。"""
        calls.append(command)
        if command[:3] == ["docker", "image", "inspect"]:
            return identities[command[3]]
        if command[:3] == ["docker", "image", "ls"]:
            return "\n".join(tag for tag in identities if tag != "sandbox:1")
        if "app.cli.sandbox_images" in command:
            return reference_snapshot()
        return ""

    monkeypatch.setattr(deploy, "run", execute)
    deploy.prune_sandbox_images("sandbox:1", compose=["docker", "compose"], dry_run=dry_run)
    removals = [command for command in calls if command[:3] == ["docker", "image", "rm"]]
    assert removals == ([] if dry_run else [["docker", "image", "rm", f"y-point-script-sandbox-pinned:{UNUSED[7:]}"]])


@pytest.mark.parametrize(
    "snapshot",
    [
        "not-json",
        "[]",
        reference_snapshot(busy=True),
        reference_snapshot(unresolved=1),
        reference_snapshot(images={}),
        reference_snapshot(
            images={
                "invalid": ["deployment-config"],
            }
        ),
        reference_snapshot(
            images={
                CURRENT: ["injected\nreason"],
            }
        ),
        reference_snapshot(version=True),
        reference_snapshot(version=1),
        reference_snapshot(unbound_details=None),
        reference_snapshot(unbound_details=["invalid"]),
    ],
)
def test_cleanup_refuses_unknown_or_busy_references(monkeypatch: pytest.MonkeyPatch, snapshot: str) -> None:
    """快照缺失、损坏或仍有任务时，在枚举和删除镜像前停止。"""
    calls = []

    def execute(command, **kwargs):
        calls.append(command)
        if command[:3] == ["docker", "image", "inspect"]:
            return CURRENT
        return snapshot if "app.cli.sandbox_images" in command else ""

    monkeypatch.setattr(deploy, "run", execute)
    with pytest.raises(ValueError):
        deploy.prune_sandbox_images("sandbox:1", compose=["docker", "compose"])
    assert not any(command[:3] == ["docker", "image", "rm"] for command in calls)


def test_cleanup_stops_for_unreadable_other_deployment(monkeypatch: pytest.MonkeyPatch) -> None:
    calls = []

    def execute(command, **kwargs):
        calls.append(command)
        if command[:3] == ["docker", "image", "inspect"]:
            return CURRENT
        if command[:2] == ["docker", "ps"]:
            return "d" * 12
        if command[:2] == ["docker", "exec"]:
            raise subprocess.CalledProcessError(1, command)
        return reference_snapshot()

    monkeypatch.setattr(deploy, "run", execute)
    with pytest.raises(subprocess.CalledProcessError):
        deploy.prune_sandbox_images("sandbox:1", compose=["docker", "compose"])
    assert not any(command[:3] == ["docker", "image", "rm"] for command in calls)


def test_cleanup_rechecks_new_references_before_deletion(monkeypatch: pytest.MonkeyPatch) -> None:
    """预检后新增版本引用时，删除前再次核对并停止。"""
    calls = []
    snapshots = iter(
        [
            {},
            {
                UNUSED: ["tool:2:v1"],
            },
        ]
    )
    monkeypatch.setattr(deploy, "sandbox_image_references", lambda *args, **kwargs: next(snapshots))

    def execute(command, **kwargs):
        """提供一个原本未引用的历史镜像。"""
        calls.append(command)
        if command[:3] == ["docker", "image", "ls"]:
            return f"y-point-script-sandbox-pinned:{UNUSED[7:]}"
        return CURRENT if command[3] == "sandbox:1" else UNUSED

    monkeypatch.setattr(deploy, "run", execute)
    with pytest.raises(ValueError, match="新的镜像引用"):
        deploy.prune_sandbox_images("sandbox:1", compose=["docker", "compose"])
    assert not any(command[:3] == ["docker", "image", "rm"] for command in calls)


def test_dependency_free_versions_pin_once_and_never_follow_mutable_tag(tmp_path: Path) -> None:
    async def exercise() -> None:
        engine = create_async_engine(f"sqlite+aiosqlite:///{tmp_path / 'pin.db'}")
        async with engine.begin() as connection:
            await connection.run_sync(Base.metadata.create_all)
        sessions = async_sessionmaker(engine, expire_on_commit=False)
        try:
            async with sessions() as db:
                for index, language in enumerate((ScriptLanguage.PYTHON, ScriptLanguage.BASH), start=1):
                    version = UserToolVersion(
                        tool_id=index,
                        version=1,
                        content_hash="a" * 64,
                        input_schema={},
                        effect=ToolEffect.READ,
                        requires_approval=False,
                        requirements=[],
                        environment_state=ToolEnvironmentState.NOT_REQUIRED,
                        script_language=language,
                        source_code="",
                        verified=False,
                        status=1,
                        is_deleted=0,
                    )
                    db.add(version)
                    await db.commit()
                    with pytest.raises(SandboxConfigurationError, match="尚未固定"):
                        await tool_environments.require_script_environment(version)
                    await tool_environments.pin_script_image(db, version, settings=ScriptSandboxSettings(image=CURRENT))
                    await tool_environments.pin_script_image(db, version, settings=ScriptSandboxSettings(image=OLD))
                    await db.commit()
                    environment = await tool_environments.require_script_environment(version)
                    assert environment.image == CURRENT and environment.site is None
                    assert version.verified is False
                    assert tool_environments.initial_environment_fields([], version)["environment_image"] == CURRENT
                    stored = await db.scalar(select(UserToolVersion).where(UserToolVersion.id == version.id))
                    assert stored.environment_image == CURRENT
        finally:
            await engine.dispose()

    asyncio.run(exercise())


def test_reference_inventory_keeps_deleted_historical_versions_and_detects_legacy(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    async def exercise() -> None:
        """在独立数据库中核对历史引用，不接触业务数据库。"""
        engine = create_async_engine(f"sqlite+aiosqlite:///{tmp_path / 'references.db'}")
        async with engine.begin() as connection:
            await connection.run_sync(Base.metadata.create_all)
        sessions = async_sessionmaker(engine, expire_on_commit=False)
        try:
            async with sessions.begin() as db:
                db.add(
                    UserTool(id=1, owner_id=1, name="history", description="test", kind=ToolKind.SCRIPT, visibility=Visibility.PRIVATE, is_deleted=1, status=1)
                )
                for index, image in enumerate((OLD, None), start=1):
                    db.add(
                        UserToolVersion(
                            tool_id=1,
                            version=index,
                            content_hash="a" * 64,
                            input_schema={},
                            effect=ToolEffect.READ,
                            requires_approval=False,
                            verified=True,
                            requirements=[],
                            environment_image=image,
                            script_language=ScriptLanguage.PYTHON,
                            status=1,
                            is_deleted=0,
                        ),
                    )
            snapshot = await image_references(sessions)
            assert snapshot["images"][OLD] == ["tool:1:v1"]
            assert snapshot["unresolved"] == 0
            assert snapshot["unbound_details"] == ["tool:1:v2"]
            assert snapshot["busy"] is False
            async with sessions.begin() as db:
                db.add(RunTool(run_id="archived-run", tool_id=999, tool_version=1, content_hash="a" * 64))
                db.add(
                    ToolExecutionLease(
                        token="active-test-lease",
                        kind=ToolLeaseKind.CALL,
                        owner_id=1,
                        expires_at=shanghai_now(naive=True) + timedelta(seconds=60),
                    ),
                )
            snapshot = await image_references(sessions)
            assert snapshot["unresolved"] == 1
            assert snapshot["unresolved_details"] == ["run-tool:1"]
            assert snapshot["busy"] is True
        finally:
            await engine.dispose()

    asyncio.run(exercise())


@pytest.fixture
def actual_sandbox_image() -> str:
    """只使用已有本机沙箱镜像，缺少 Docker 或镜像时跳过实际容器测试。"""
    if shutil.which("docker") is None:
        pytest.skip("需要本机 Docker")
    result = subprocess.run(
        ["docker", "image", "inspect", get_config().SCRIPT_SANDBOX_IMAGE, "--format", "{{.Id}}"],
        text=True,
        capture_output=True,
        timeout=10,
    )
    if result.returncode:
        pytest.skip("需要已构建的沙箱镜像")
    return result.stdout.strip()


@pytest.mark.parametrize(
    ("source", "expected"),
    [
        ("print('x' * 70000)", RunCallFailure.RESPONSE_LIMIT),
        ("print('not-json')", RunCallFailure.INVALID_OUTPUT),
    ],
)
def test_actual_output_failures_have_safe_codes(tmp_path: Path, source: str, expected: RunCallFailure) -> None:
    sb_settings = ScriptSandboxSettings(storage_dir=str(tmp_path / "sbx"), dependency_storage_dir=str(tmp_path / "deps"))
    with pytest.raises(SandboxExecutionError) as error:
        asyncio.run(run_script(ScriptLanguage.PYTHON, source, {}, 10, settings=sb_settings))
    assert error.value.failure_code == expected
    assert tool_exception_failure(error.value) == expected


def test_actual_cancellation_cleans_up_ephemeral_provider(tmp_path: Path) -> None:
    sb_settings = ScriptSandboxSettings(storage_dir=str(tmp_path / "sbx"), dependency_storage_dir=str(tmp_path / "deps"))

    async def exercise() -> None:
        baseline = asyncio.all_tasks()
        task = asyncio.create_task(
            run_script(ScriptLanguage.PYTHON, "import time; time.sleep(60)", {}, 30, settings=sb_settings)
        )
        await asyncio.sleep(0.2)
        task.cancel()
        with pytest.raises(asyncio.CancelledError):
            await task
        assert not (asyncio.all_tasks() - baseline)

    asyncio.run(exercise())


def test_legacy_verified_version_requires_new_version_instead_of_rewriting_history() -> None:
    db = AsyncMock(spec=AsyncSession)
    legacy = UserToolVersion(requirements=[], environment_image=None, verified=True)
    with pytest.raises(SandboxConfigurationError, match="创建并试运行新版本"):
        asyncio.run(tool_environments.pin_script_image(db, legacy))
    db.execute.assert_not_awaited()
    db.commit.assert_not_awaited()


@pytest.mark.parametrize("language", [ScriptLanguage.PYTHON, ScriptLanguage.BASH])
def test_legacy_tool_prepares_new_version_without_rewriting_old_image(tmp_path: Path, language: ScriptLanguage) -> None:
    from app.api.v1.tools import retry_tool_environment
    from app.models.auth import Admin
    from app.schemas.tool import ToolEnvironmentRetryIn

    async def exercise() -> None:
        engine = create_async_engine(f"sqlite+aiosqlite:///{tmp_path / 'legacy-rebase.db'}")
        async with engine.begin() as connection:
            await connection.run_sync(Base.metadata.create_all)
        sessions = async_sessionmaker(engine, expire_on_commit=False)
        try:
            async with sessions() as db:
                tool = UserTool(
                    owner_id=1,
                    name="legacy_tool",
                    description="历史脚本",
                    kind=ToolKind.SCRIPT,
                    visibility=Visibility.PRIVATE,
                    enabled=True,
                    current_version=1,
                )
                db.add(tool)
                await db.flush()
                version = UserToolVersion(
                    tool_id=tool.id,
                    version=1,
                    content_hash="a" * 64,
                    input_schema={
                        "type": "object",
                    },
                    effect=ToolEffect.READ,
                    requires_approval=False,
                    verified=True,
                    requirements=[],
                    environment_state=ToolEnvironmentState.NOT_REQUIRED,
                    script_language=language,
                    source_code="print('{}')" if language == ScriptLanguage.PYTHON else "echo '{}'",
                )
                db.add(version)
                await db.commit()
                await retry_tool_environment(tool.id, ToolEnvironmentRetryIn(expected_version=1), Admin(id=1), db)
                await db.refresh(tool)
                await db.refresh(version)
                current = await db.scalar(select(UserToolVersion).where(UserToolVersion.tool_id == tool.id, UserToolVersion.version == 2))
                assert tool.current_version == 2 and tool.enabled is False
                assert current.verified is False and current.environment_image is None
                assert version.verified is True and version.environment_image is None
        finally:
            await engine.dispose()

    asyncio.run(exercise())


@pytest.mark.parametrize(
    "changes",
    [
        {
            "busy": True,
        },
        {
            "unresolved": 1,
            "unresolved_details": ["run-tool:1"],
        },
    ],
)
def test_preview_lists_images_even_when_cleanup_is_blocked(monkeypatch: pytest.MonkeyPatch, capsys, changes: dict) -> None:
    """预览在任务繁忙或版本引用缺失时仍列出镜像，并明确禁止删除。"""
    calls = []

    def execute(command, **kwargs):
        """提供一个未知是否可删除的旧镜像和完整快照。"""
        calls.append(command)
        if "app.cli.sandbox_images" in command:
            return reference_snapshot(**changes)
        if command[:2] == ["docker", "ps"]:
            return ""
        if command[:3] == ["docker", "image", "ls"]:
            return f"y-point-script-sandbox-pinned:{UNUSED[7:]}"
        return CURRENT if command[3] == "sandbox:1" else UNUSED

    monkeypatch.setattr(deploy, "run", execute)
    deploy.prune_sandbox_images("sandbox:1", compose=["docker", "compose"], dry_run=True)
    output = capsys.readouterr().out
    assert f"y-point-script-sandbox-pinned:{UNUSED[7:]}" in output
    assert "清理受阻" in output
    assert "候选" not in output
    assert not any(command[:3] == ["docker", "image", "rm"] for command in calls)


def test_legacy_unbound_version_does_not_block_unreferenced_image_cleanup(monkeypatch: pytest.MonkeyPatch, capsys) -> None:
    """不把已禁止执行的未绑定旧版本当作任意镜像引用，且不改写版本记录。"""
    calls = []

    def execute(command, **kwargs):
        """模拟用户报告的 tool:1:v1 与一枚真正无引用的旧标签。"""
        calls.append(command)
        if "app.cli.sandbox_images" in command:
            return reference_snapshot(unbound_details=["tool:1:v1"])
        if command[:2] == ["docker", "ps"]:
            return ""
        if command[:3] == ["docker", "image", "ls"]:
            return f"y-point-script-sandbox-pinned:{UNUSED[7:]}"
        return CURRENT if command[3] == "sandbox:1" else UNUSED

    monkeypatch.setattr(deploy, "run", execute)
    deploy.prune_sandbox_images("sandbox:1", compose=["docker", "compose"])
    assert [command for command in calls if command[:3] == ["docker", "image", "rm"]] == [
        ["docker", "image", "rm", f"y-point-script-sandbox-pinned:{UNUSED[7:]}"],
    ]
    assert "tool:1:v1" in capsys.readouterr().out


def test_cleanup_rejects_older_execution_protocol_in_other_deployment(monkeypatch: pytest.MonkeyPatch) -> None:
    """当前部署升级后，另一旧执行器无法证明阻断旧版本时仍禁止清理。"""
    calls = []

    def execute(command, **kwargs):
        calls.append(command)
        if command[:3] == ["docker", "image", "inspect"]:
            return CURRENT
        if command[:2] == ["docker", "ps"]:
            return "d" * 12
        return reference_snapshot(version=1) if command[:2] == ["docker", "exec"] else reference_snapshot()

    monkeypatch.setattr(deploy, "run", execute)
    with pytest.raises(ValueError, match="版本不兼容"):
        deploy.prune_sandbox_images("sandbox:1", compose=["docker", "compose"])
    assert not any(command[:3] == ["docker", "image", "rm"] for command in calls)


def test_require_script_environment_validates_pinned_image_and_failed_state() -> None:
    version = UserToolVersion(
        tool_id=1,
        version=1,
        content_hash="a" * 64,
        input_schema={},
        effect=ToolEffect.READ,
        requires_approval=False,
        requirements=[],
        environment_state=ToolEnvironmentState.NOT_REQUIRED,
        environment_image=CURRENT,
        script_language=ScriptLanguage.PYTHON,
        source_code="print('{}')",
        verified=True,
    )

    async def exercise() -> None:
        env = await tool_environments.require_script_environment(version)
        assert env.image == CURRENT and env.site is None
        version.environment_state = ToolEnvironmentState.FAILED
        with pytest.raises(SandboxConfigurationError):
            await tool_environments.require_script_environment(version)

    asyncio.run(exercise())


def test_async_managed_workspace_runs_blocking_io_in_thread(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    """工作区目录加锁、容量检查与清理均通过 asyncio.to_thread 执行，不阻塞事件循环。"""
    import app.services.sandbox.resources as tool_resources

    monkeypatch.setattr(get_config(), "SCRIPT_DEPENDENCY_STORAGE_DIR", str(tmp_path / "deps"))
    thread_calls = []
    original_to_thread = asyncio.to_thread

    async def spy_to_thread(func, /, *args, **kwargs):
        thread_calls.append(getattr(func, "__name__", str(func)))
        return await original_to_thread(func, *args, **kwargs)

    monkeypatch.setattr(tool_resources.asyncio, "to_thread", spy_to_thread)

    async def exercise() -> None:
        created_path: Path | None = None
        sb_settings = get_config().to_script_sandbox_settings()
        async with tool_resources.async_managed_workspace(tmp_path / "sandbox", "run-", 10, settings=sb_settings) as directory:
            created_path = Path(directory)
            assert created_path.is_dir()
        assert created_path is not None and not created_path.exists()
        assert len(thread_calls) >= 2

    asyncio.run(exercise())


# ── test_sandbox_image_retention ──

"""验证沙箱镜像保留、部署成功后显式清理，以及失败时不提前删除的边界。"""



ROOT = REPO_ROOT


@pytest.fixture
def deploy_all(monkeypatch: pytest.MonkeyPatch):
    """加载仅依赖标准库的真实部署入口，隔离 Docker 命令执行。"""
    spec = importlib.util.spec_from_file_location("yp_test_deploy_all_images", ROOT / "ypoint_cli/deploy.py")
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    monkeypatch.setattr(module.shutil, "which", lambda name: "/usr/bin/docker")
    monkeypatch.setattr(module.deployment, "main", lambda *args, **kwargs: None)
    monkeypatch.setattr(module.deployment, "compose_command", lambda *args, **kwargs: ["docker", "compose"])
    monkeypatch.setattr(module, "sandbox_image_references", lambda compose, **kwargs: {})
    return module


@pytest.mark.parametrize(("existing", "skip_build"), [(True, False), (False, False), (True, True)])
@pytest.mark.parametrize("prune", [None, False, True])
def test_deployment_retains_image_before_replacing_tag(
    deploy_all,
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    existing: bool,
    skip_build: bool,
    prune: bool | None,
) -> None:
    """构建前保留旧镜像，默认在健康后回收无引用标签，显式关闭时保留。"""
    image = "example/sandbox:1"
    previous, current = "sha256:" + "a" * 64, "sha256:" + "b" * 64
    references = {}
    commands = []
    if existing:
        references[image] = previous
    config = {
        "services": {
            "api": {
                "environment": {
                    "SCRIPT_SANDBOX_IMAGE": image,
                },
            },
            "web": {
                "environment": {
                    "YPOINT_HTTPS_ENABLED": "false",
                },
                "ports": [
                    {
                        "target": 8080,
                        "published": "18080",
                        "host_ip": "127.0.0.1",
                    },
                ],
            },
        },
    }

    def docker_command(command, *, capture=False, root=None, env=None):
        """模拟 Docker 标签移动，检查删除旧标签前已有独立引用。"""
        commands.append(command)
        if command[:3] == ["docker", "image", "inspect"]:
            if command[3] not in references:
                raise subprocess.CalledProcessError(1, command, stderr="Error response from daemon: No such image")
            return references[command[3]] + "\n"
        if command[:3] == ["docker", "image", "tag"]:
            references[command[4]] = command[3]
        elif command[:3] == ["docker", "image", "ls"]:
            return "\n".join(reference for reference in references if reference.startswith("y-point-script-sandbox-pinned:"))
        elif command[:3] == ["docker", "image", "rm"]:
            assert any("up" in previous_command and "--wait" in previous_command for previous_command in commands)
            assert any(previous_command[-1] == "ps" for previous_command in commands)
            del references[command[3]]
        elif command[:2] == ["docker", "build"]:
            assert not skip_build
            if existing:
                assert references.get("y-point-script-sandbox-pinned:" + "a" * 64) == previous
            references[image] = current
        elif "config" in command:
            return json.dumps(config)
        return ""

    monkeypatch.setattr(deploy_all, "run", docker_command)
    prune_arguments = [] if prune is None else ["--prune-sandbox-images" if prune else "--no-prune-sandbox-images"]
    deploy_all.main(["--sandbox", "--directory", str(tmp_path), *(["--skip-build"] if skip_build else []), *prune_arguments])
    expected = previous if skip_build else current
    assert references["y-point-script-sandbox-pinned:" + expected.removeprefix("sha256:")] == expected
    if existing:
        old_tag = "y-point-script-sandbox-pinned:" + "a" * 64
        if prune is not False and not skip_build:
            assert old_tag not in references
        else:
            assert references[old_tag] == previous
    if prune is False:
        assert not any(command[:3] == ["docker", "image", "ls"] or command[:3] == ["docker", "image", "rm"] for command in commands)


def test_prune_preserves_actual_current_image_and_unmanaged_tags(deploy_all, tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    """按真实 ID 保留当前镜像，重复标签去重，忽略非受管标签且只按标签删除。"""
    current, previous = "sha256:" + "a" * 64, "sha256:" + "b" * 64
    current_tag = "y-point-script-sandbox-pinned:" + "a" * 64
    old_tag = "y-point-script-sandbox-pinned:" + "b" * 64
    alias = "y-point-script-sandbox-pinned:" + "c" * 64
    calls = []
    identities = {
        "custom/sandbox:9": current,
        current_tag: current,
        old_tag: previous,
        alias: current,
    }

    def docker_command(command, *, capture=False, root=None, env=None):
        """模拟含当前镜像别名及非受管标签的列表，并记录删除边界。"""
        calls.append(command)
        assert root == tmp_path
        if command[:3] == ["docker", "image", "inspect"]:
            return identities[command[3]]
        if command[:3] == ["docker", "image", "ls"]:
            return "\n".join([old_tag, current_tag, old_tag, alias, "y-point-script-sandbox-pinned:manual", "unrelated:1"])
        return ""

    monkeypatch.setattr(deploy_all, "run", docker_command)
    deploy_all.prune_sandbox_images("custom/sandbox:9", compose=["docker", "compose"], root=tmp_path)
    assert [command for command in calls if command[:3] == ["docker", "image", "rm"]] == [["docker", "image", "rm", old_tag]]


@pytest.mark.parametrize("failure", ["current_id", "current_inspect", "listing", "old_id", "old_inspect"])
def test_prune_checks_all_candidates_before_removal(deploy_all, monkeypatch: pytest.MonkeyPatch, failure: str) -> None:
    """镜像 ID 无效或任何预检失败时，不删除已发现的历史标签。"""
    first = "y-point-script-sandbox-pinned:" + "b" * 64
    second = "y-point-script-sandbox-pinned:" + "c" * 64
    calls = []

    def docker_command(command, *, capture=False, root=None, env=None):
        """在当前镜像、枚举或第二个历史镜像的检查阶段注入故障。"""
        calls.append(command)
        if command[:3] == ["docker", "image", "ls"]:
            if failure == "listing":
                raise subprocess.CalledProcessError(7, command)
            return first + "\n" + second
        if command[:3] == ["docker", "image", "inspect"]:
            if command[3] == "custom/sandbox:9":
                if failure == "current_inspect":
                    raise subprocess.CalledProcessError(7, command)
                return "invalid" if failure == "current_id" else "sha256:" + "a" * 64
            if command[3] == second:
                if failure == "old_inspect":
                    raise subprocess.CalledProcessError(7, command)
                if failure == "old_id":
                    return "invalid"
            return "sha256:" + command[3].split(":")[1]
        return ""

    monkeypatch.setattr(deploy_all, "run", docker_command)
    with pytest.raises((ValueError, subprocess.CalledProcessError)):
        deploy_all.prune_sandbox_images("custom/sandbox:9", compose=["docker", "compose"])
    assert not any(command[:3] == ["docker", "image", "rm"] for command in calls)


def test_prune_stops_on_docker_removal_failure(deploy_all, monkeypatch: pytest.MonkeyPatch) -> None:
    """Docker 拒绝删除时原样抛出错误，不强删或继续删除后续镜像。"""
    tags = ["y-point-script-sandbox-pinned:" + character * 64 for character in "bc"]
    calls = []

    def docker_command(command, *, capture=False, root=None, env=None):
        """模拟无当前保留标签的历史列表与首个删除冲突。"""
        calls.append(command)
        if command[:3] == ["docker", "image", "ls"]:
            return "\n".join(tags)
        if command[:3] == ["docker", "image", "rm"]:
            raise subprocess.CalledProcessError(9, command)
        return "sha256:" + ("a" * 64 if command[3] == "custom/sandbox:9" else command[3].split(":")[1])

    monkeypatch.setattr(deploy_all, "run", docker_command)
    with pytest.raises(subprocess.CalledProcessError) as error:
        deploy_all.prune_sandbox_images("custom/sandbox:9", compose=["docker", "compose"])
    assert error.value.returncode == 9
    assert [command for command in calls if command[:3] == ["docker", "image", "rm"]] == [["docker", "image", "rm", tags[0]]]


def test_retention_does_not_ignore_docker_access_failure(deploy_all, monkeypatch: pytest.MonkeyPatch) -> None:
    """允许首次缺少镜像时，也不能把 Docker 权限错误当成镜像不存在。"""

    def denied_command(command, *, capture=False, root=None, env=None):
        """模拟 Docker daemon 权限错误。"""
        raise subprocess.CalledProcessError(1, command, stderr="permission denied")

    monkeypatch.setattr(deploy_all, "run", denied_command)
    with pytest.raises(subprocess.CalledProcessError):
        deploy_all.retain_sandbox_image("example/sandbox:1", allow_missing=True)


@pytest.mark.skipif(shutil.which("docker") is None, reason="需要本机 Docker")
def test_retained_image_survives_real_docker_tag_replacement(deploy_all) -> None:
    """用两个独立空镜像验证更新可变标签后旧镜像仍有可解析引用，不执行全局清理。"""
    available = subprocess.run(["docker", "info"], capture_output=True, timeout=10)
    if available.returncode:
        pytest.skip("Docker daemon is unavailable")
    source = f"y-point-retention-test:{uuid4().hex}"
    retained = None
    try:
        for index in range(2):
            subprocess.run(
                ["docker", "build", "--quiet", "--tag", source, "-"],
                input=f"FROM scratch\nLABEL y-point.retention-test={uuid4().hex}\n",
                text=True,
                capture_output=True,
                check=True,
                timeout=30,
            )
            identifier = subprocess.check_output(["docker", "image", "inspect", source, "--format", "{{.Id}}"], text=True).strip()
            if index == 0:
                previous = identifier
                deploy_all.retain_sandbox_image(source)
                retained = "y-point-script-sandbox-pinned:" + previous.removeprefix("sha256:")
            else:
                assert identifier != previous
        original = subprocess.check_output(["docker", "image", "inspect", retained, "--format", "{{.Id}} {{json .RepoTags}}"], text=True)
        assert original.startswith(previous + " ")
        assert retained in original and source not in original
    finally:
        subprocess.run(["docker", "image", "rm", source, *([retained] if retained else [])], capture_output=True, timeout=15)


def test_repeated_default_deployments_do_not_accumulate_unused_pinned_images(deploy_all, tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    """连续更新多个实际镜像 ID 后，只留下当前镜像与真实版本所引用的镜像。"""
    image = "example/sandbox:1"
    history = "sha256:" + "a" * 64
    references = {
        image: history,
        "y-point-script-sandbox-pinned:" + "a" * 64: history,
    }
    builds = iter("bcde")
    removed = []
    config = {
        "services": {
            "api": {
                "environment": {
                    "SCRIPT_SANDBOX_IMAGE": image,
                },
            },
            "web": {
                "environment": {
                    "YPOINT_HTTPS_ENABLED": "false",
                },
                "ports": [
                    {
                        "target": 8080,
                        "published": "18080",
                    },
                ],
            },
        },
    }

    def execute(command, *, capture=False, root=None, env=None):
        """模拟四次部署标签移动与真正的逐标签回收。"""
        if command[:3] == ["docker", "image", "inspect"]:
            return references[command[3]]
        if command[:3] == ["docker", "image", "tag"]:
            references[command[4]] = command[3]
        elif command[:3] == ["docker", "image", "ls"]:
            return "\n".join(tag for tag in references if tag.startswith("y-point-script-sandbox-pinned:"))
        elif command[:3] == ["docker", "image", "rm"]:
            removed.append(command[3])
            del references[command[3]]
        elif command[:2] == ["docker", "build"]:
            references[image] = "sha256:" + next(builds) * 64
        elif "config" in command:
            return json.dumps(config)
        return ""

    monkeypatch.setattr(deploy_all, "run", execute)

    def referenced_versions(*args, **kwargs):
        """保留一项真实历史版本引用，部署产生的其他镜像均不被工具使用。"""
        return {
            history: ["tool:1:v1"],
        }

    monkeypatch.setattr(deploy_all, "sandbox_image_references", referenced_versions)
    for _ in range(4):
        deploy_all.main(["--sandbox", "--http", "--directory", str(tmp_path)])
        pinned = [tag for tag in references if tag.startswith("y-point-script-sandbox-pinned:")]
        assert len(pinned) == 2
        assert references["y-point-script-sandbox-pinned:" + "a" * 64] == history
        assert references["y-point-script-sandbox-pinned:" + references[image][7:]] == references[image]
    assert removed == ["y-point-script-sandbox-pinned:" + character * 64 for character in "bcd"]
