# -*- coding: utf-8 -*-
# @Time    : 2026-11-30 10:39:53
# @Author  : yangyuexiong
# @File    : test_sandbox_safety.py

"""验证沙箱镜像引用保护、运行环境固定和实际容器资源边界。"""

import asyncio
import json
import shutil
import subprocess
from pathlib import Path
from unittest.mock import AsyncMock
from datetime import timedelta

import pytest
from sqlalchemy import select
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker, create_async_engine

from app.cli.sandbox_images import image_references
from app.core.config import get_config
from app.core.settings import ScriptSandboxSettings
from app.core.enums.common import Visibility
from app.core.enums.run import RunCallFailure
from app.core.enums.tool import ScriptLanguage, ToolEffect, ToolEnvironmentState, ToolKind, ToolLeaseKind
from app.models.base import Base, shanghai_now
from app.models.tool import RunTool, UserTool, UserToolVersion
from app.models.tool import ToolExecutionLease
import app.services.tools.sandbox.script_runner as script_sandbox
import app.services.tools.sandbox.script_runner as tool_environments
from app.services.tools.failures import tool_exception_failure
from app.services.tools.sandbox.script_runner import (
    SandboxConfigurationError,
    SandboxExecutionError,
    ScriptEnvironment,
    run_script,
)
from ypoint_cli import deploy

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

    def execute(command, *, capture=False, root=None):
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
                    tool_environments.clear_environment_verify_cache()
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
    monkeypatch.setattr(
        get_config(),
        "MCP_STDIO_PROFILES",
        {
            "audit": {
                "image": "test-mcp@sha256:" + "c" * 64,
            },
        },
    )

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
            assert snapshot["images"]["test-mcp@sha256:" + "c" * 64] == ["mcp-profile"]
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
    import app.services.tools.sandbox.resources as tool_resources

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
