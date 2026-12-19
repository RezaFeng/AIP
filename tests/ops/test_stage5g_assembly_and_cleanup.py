"""Stage 5G：统一插件装配（确定顺序、角色差异、重复启停/重置幂等）与过渡兼容清理验证。"""

from __future__ import annotations

import ast
from pathlib import Path
from typing import Any

import pytest
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker, create_async_engine

from app.composition import (
    CORE_PLUGIN_ORDER,
    WORKSPACE_DOMAIN_PLUGIN_ORDER,
    assemble_plugins,
    freeze_plugin_registries,
    is_plugin_registries_frozen,
    unfreeze_plugin_registries,
)
from app.core.lifespan import (
    register_shutdown_hook,
    register_startup_hook,
    snapshot_lifespan_hooks,
    unregister_shutdown_hook,
    unregister_startup_hook,
)
from app.core.settings import AppSettings
from app.services.agents.service import register_agent_deleted_listener, unregister_agent_deleted_listener
from app.services.auth.hooks import register_grant_revoked_listener
import app.services.automations.dispatcher as automations_dispatcher
from app.services.automations.dispatcher import register_post_commit_drainer
from app.services.automations.tool_source import register_space_automation_tool_bridge
from app.services.memory.jobs import register_memory_source_loader
from app.services.memory.protocols import register_write_policy_plugin
from app.services.projects.service import register_project_archive_listener
from app.services.providers.gateway import register_provider_authority_sessions
from app.services.runtime.contracts import (
    capture_run_hook_registries,
    clear_run_hook_registrations,
    register_run_state_listener,
    restore_run_hook_registries,
    snapshot_run_hook_registrations,
    unregister_run_state_listener,
)
from app.services.runtime.interrupts import (
    clear_interrupt_handlers,
    register_builtin_interrupt_handlers,
    snapshot_interrupt_handlers,
)
from app.services.runtime.streaming.bus import unregister_blackboard_revision_hooks
from app.services.sessions.delegation import register_space_delegation_provider
from app.services.sessions.workspace_tasks import register_space_workspace_adapter
from app.services.spaces.router import register_space_routing_executor
from app.services.spaces.service import register_space_lifecycle_listener
from app.services.spaces.timeline import register_space_message_created_listener

ROOT = Path(__file__).resolve().parents[2]


def test_unified_plugin_assembly_roles_order_and_idempotent_reset(tmp_path: Path) -> None:
    """校验 API / Worker / Test 三角色的共享确定顺序、角色差异、clear+重装完整性与启动后冻结。"""
    engine = create_async_engine(f"sqlite+aiosqlite:///{tmp_path / 'assembly.db'}")
    sessions = async_sessionmaker(engine, expire_on_commit=False, class_=AsyncSession)
    prev_lifespan = snapshot_lifespan_hooks()
    prev_run_hooks = capture_run_hook_registries()
    try:
        unfreeze_plugin_registries()
        unregister_shutdown_hook("provider_gateway")
        unregister_shutdown_hook("close_stream_hub")
        clear_run_hook_registrations()
        clear_interrupt_handlers()

        # 1) Test 角色：仅注册共享核心插件，默认保持未冻结便于单测打桩，不注入 API lifespan 关闭钩子
        test_res_1 = assemble_plugins(role="test")
        snap_test_1 = snapshot_run_hook_registrations()
        test_res_2 = assemble_plugins(role="test")
        snap_test_2 = snapshot_run_hook_registrations()

        assert test_res_1.registered_plugins == CORE_PLUGIN_ORDER
        assert test_res_1.memory_deps is None
        assert test_res_1.frozen is False
        assert is_plugin_registries_frozen() is False
        assert test_res_2.registered_plugins == test_res_1.registered_plugins
        assert snap_test_2 == snap_test_1
        assert "provider_gateway" not in snapshot_lifespan_hooks()["shutdown"]
        assert "close_stream_hub" not in snapshot_lifespan_hooks()["shutdown"]
        # 验证 clear + assemble_plugins 完整恢复全部 7 类中断处理器（零依赖模块导入期隐式注册）
        assert set(snapshot_interrupt_handlers()) == {
            "user_question",
            "delegation",
            "timer",
            "external_event",
            "stagnation_alert",
            "tool_reconciliation",
            "tool_approval",
        }

        # 2) Worker 角色：共享核心 + 工作区/协作/自动化域 + 记忆插件，完成后自动冻结，不污染 FastAPI lifespan
        clear_run_hook_registrations()
        clear_interrupt_handlers()
        worker_res_1 = assemble_plugins(
            role="worker",
            settings=AppSettings(),
            sessions=sessions,
            dialect_name="sqlite",
            freeze=False,
        )
        snap_worker_1 = snapshot_run_hook_registrations()
        worker_res_2 = assemble_plugins(
            role="worker",
            settings=AppSettings(),
            sessions=sessions,
            dialect_name="sqlite",
        )
        snap_worker_2 = snapshot_run_hook_registrations()

        expected_worker = (*CORE_PLUGIN_ORDER, *WORKSPACE_DOMAIN_PLUGIN_ORDER, "memory")
        assert worker_res_1.registered_plugins == expected_worker
        assert worker_res_1.memory_deps is not None
        assert worker_res_2.registered_plugins == expected_worker
        assert worker_res_2.frozen is True
        assert is_plugin_registries_frozen() is True
        assert snap_worker_2 == snap_worker_1
        assert "provider_gateway" not in snapshot_lifespan_hooks()["shutdown"]
        assert "close_stream_hub" not in snapshot_lifespan_hooks()["shutdown"]

        # 3) API 角色：先受控解冻再装配，共享集与 Worker 完全同序，且额外注册 API 专属 provider_lifecycle + stream_bus_lifecycle 并自动冻结
        unfreeze_plugin_registries()
        clear_run_hook_registrations()
        clear_interrupt_handlers()
        api_res_1 = assemble_plugins(
            role="api",
            settings=AppSettings(),
            sessions=sessions,
            dialect_name="sqlite",
            freeze=False,
        )
        snap_api_1 = snapshot_run_hook_registrations()
        api_res_2 = assemble_plugins(
            role="api",
            settings=AppSettings(),
            sessions=sessions,
            dialect_name="sqlite",
        )
        snap_api_2 = snapshot_run_hook_registrations()

        assert api_res_1.registered_plugins == (*expected_worker, "provider_lifecycle", "stream_bus_lifecycle")
        assert api_res_2.registered_plugins == api_res_1.registered_plugins
        assert api_res_2.frozen is True
        assert is_plugin_registries_frozen() is True
        assert snap_api_1 == snap_worker_1
        assert snap_api_2 == snap_api_1
        assert snapshot_lifespan_hooks()["shutdown"].count("provider_gateway") == 1
        assert snapshot_lifespan_hooks()["shutdown"].count("close_stream_hub") == 1

        # 4) 所有钩子注册表内均无重复项
        for reg_name, names in snap_api_1.items():
            assert len(names) == len(set(names)), f"钩子表 {reg_name} 出现重复注册: {names}"

        # 5) 启用记忆插件但未显式传入依赖时必须失败关闭
        unfreeze_plugin_registries()
        with pytest.raises(ValueError, match="sessions"):
            assemble_plugins(role="worker", settings=AppSettings())
    finally:
        unfreeze_plugin_registries()
        if "provider_gateway" not in prev_lifespan["shutdown"]:
            unregister_shutdown_hook("provider_gateway")
        if "close_stream_hub" not in prev_lifespan["shutdown"]:
            unregister_shutdown_hook("close_stream_hub")
        restore_run_hook_registries(prev_run_hooks)
        register_provider_authority_sessions(None)
        register_builtin_interrupt_handlers()
        assemble_plugins(role="test")
        engine.sync_engine.dispose()


def test_plugin_registries_freeze_blocks_all_post_startup_mutations() -> None:
    """冻结后任意域注册表的 register_* / unregister_* / clear_* 修改均直接抛 RuntimeError，受控解冻后恢复。"""
    async def _noop(*_args: Any, **_kwargs: Any) -> Any:
        return None

    unfreeze_plugin_registries()
    assert is_plugin_registries_frozen() is False
    freeze_plugin_registries()
    try:
        assert is_plugin_registries_frozen() is True
        with pytest.raises(RuntimeError, match="已冻结"):
            register_run_state_listener("probe", _noop)
        with pytest.raises(RuntimeError, match="已冻结"):
            unregister_run_state_listener("probe")
        with pytest.raises(RuntimeError, match="已冻结"):
            clear_run_hook_registrations()
        with pytest.raises(RuntimeError, match="已冻结"):
            clear_interrupt_handlers()
        with pytest.raises(RuntimeError, match="已冻结"):
            register_startup_hook("probe", _noop)
        with pytest.raises(RuntimeError, match="已冻结"):
            unregister_shutdown_hook("probe")
        with pytest.raises(RuntimeError, match="已冻结"):
            unregister_blackboard_revision_hooks()
        with pytest.raises(RuntimeError, match="已冻结"):
            register_grant_revoked_listener("probe", _noop)
        with pytest.raises(RuntimeError, match="已冻结"):
            register_memory_source_loader("probe", _noop)
        with pytest.raises(RuntimeError, match="已冻结"):
            register_write_policy_plugin(object())  # type: ignore[arg-type]
        with pytest.raises(RuntimeError, match="已冻结"):
            register_space_lifecycle_listener("probe", _noop)
        with pytest.raises(RuntimeError, match="已冻结"):
            register_space_message_created_listener("probe", _noop)
        with pytest.raises(RuntimeError, match="已冻结"):
            register_space_routing_executor(_noop)
        with pytest.raises(RuntimeError, match="已冻结"):
            register_project_archive_listener("probe", _noop)
        with pytest.raises(RuntimeError, match="已冻结"):
            register_post_commit_drainer("probe", _noop)
        with pytest.raises(RuntimeError, match="已冻结"):
            register_space_delegation_provider(roster_provider=_noop, target_resolver=_noop)
        with pytest.raises(RuntimeError, match="已冻结"):
            register_space_workspace_adapter(None)
        # P1-07 显式回归：agents/service.py 与 automations/tool_source.py 槽位及恢复/清空入口均受统一冻结保护
        with pytest.raises(RuntimeError, match="已冻结"):
            register_agent_deleted_listener("probe", _noop)
        with pytest.raises(RuntimeError, match="已冻结"):
            unregister_agent_deleted_listener("probe")
        with pytest.raises(RuntimeError, match="已冻结"):
            register_space_automation_tool_bridge(None)
        with pytest.raises(RuntimeError, match="已冻结"):
            restore_run_hook_registries(capture_run_hook_registries())
    finally:
        unfreeze_plugin_registries()
    assert is_plugin_registries_frozen() is False


def test_p1_07_default_api_and_worker_assembly_freeze_all_registries_and_slots(tmp_path: Path) -> None:
    """P1-07 回归：默认 assemble_plugins(role='api'/'worker') 自动冻结后，agent_deleted 与 space_automation_tool_bridge 均抛 RuntimeError；
    冻结态重复启动失败关闭，受控解冻后重复装配幂等成功。
    """
    async def _noop(*_args: Any, **_kwargs: Any) -> Any:
        return None

    engine = create_async_engine(f"sqlite+aiosqlite:///{tmp_path / 'p107-assembly.db'}")
    sessions = async_sessionmaker(engine, expire_on_commit=False, class_=AsyncSession)
    prev_lifespan = snapshot_lifespan_hooks()
    prev_run_hooks = capture_run_hook_registries()
    try:
        for role in ("worker", "api"):
            unfreeze_plugin_registries()
            res = assemble_plugins(
                role=role,  # type: ignore[arg-type]
                settings=AppSettings(),
                sessions=sessions,
                dialect_name="sqlite",
            )
            assert res.frozen is True
            assert is_plugin_registries_frozen() is True

            with pytest.raises(RuntimeError, match="已冻结"):
                register_agent_deleted_listener("p107-probe", _noop)
            with pytest.raises(RuntimeError, match="已冻结"):
                unregister_agent_deleted_listener("p107-probe")
            with pytest.raises(RuntimeError, match="已冻结"):
                register_space_automation_tool_bridge(None)
            with pytest.raises(RuntimeError, match="已冻结"):
                clear_run_hook_registrations()
            with pytest.raises(RuntimeError, match="已冻结"):
                clear_interrupt_handlers()
            with pytest.raises(RuntimeError, match="已冻结"):
                restore_run_hook_registries(prev_run_hooks)
            # 冻结态下未经解冻直接重复装配必须拒绝修改
            with pytest.raises(RuntimeError, match="已冻结"):
                assemble_plugins(
                    role=role,  # type: ignore[arg-type]
                    settings=AppSettings(),
                    sessions=sessions,
                    dialect_name="sqlite",
                )
            # 受控解冻后可幂等重新启动装配
            unfreeze_plugin_registries()
            res_retry = assemble_plugins(
                role=role,  # type: ignore[arg-type]
                settings=AppSettings(),
                sessions=sessions,
                dialect_name="sqlite",
            )
            assert res_retry.frozen is True
            assert res_retry.registered_plugins == res.registered_plugins
    finally:
        unfreeze_plugin_registries()
        if "provider_gateway" not in prev_lifespan["shutdown"]:
            unregister_shutdown_hook("provider_gateway")
        if "close_stream_hub" not in prev_lifespan["shutdown"]:
            unregister_shutdown_hook("close_stream_hub")
        restore_run_hook_registries(prev_run_hooks)
        register_provider_authority_sessions(None)
        register_builtin_interrupt_handlers()
        assemble_plugins(role="test")
        engine.sync_engine.dispose()


def test_migrated_service_modules_have_zero_import_time_register_calls() -> None:
    """校验已迁移模块在导入期顶层零隐式 register_* 调用，全部由 app/composition.py 显式装配。"""
    checked_paths = (
        ROOT / "app/services/harness/context.py",
        ROOT / "app/services/memory/policy.py",
        ROOT / "app/services/runtime/interrupts.py",
        ROOT / "app/services/runtime/streaming/ag_ui.py",
        ROOT / "app/services/runtime/streaming/bus.py",
        ROOT / "app/services/sessions/delegation.py",
        ROOT / "app/services/spaces/routing_executor.py",
        ROOT / "app/services/auth/approvals.py",
        ROOT / "app/services/tools/execution.py",
    )
    violations: list[str] = []
    for path in checked_paths:
        tree = ast.parse(path.read_text(encoding="utf-8"), filename=str(path))
        for node in tree.body:
            if isinstance(node, ast.Expr) and isinstance(node.value, ast.Call):
                fn = node.value.func
                name = fn.id if isinstance(fn, ast.Name) else (fn.attr if isinstance(fn, ast.Attribute) else "")
                if "register" in name:
                    violations.append(f"{path.relative_to(ROOT)}:{node.lineno}: {name}(...)")
    assert not violations, f"发现模块导入期隐式插件注册: {violations}"


@pytest.mark.anyio
async def test_lifespan_hooks_repeated_registration_is_idempotent() -> None:
    """重复注册同名 startup/shutdown 钩子按名称幂等覆盖，绝不重复触发。"""
    calls: list[str] = []

    async def _start() -> None:
        calls.append("start")

    async def _stop() -> None:
        calls.append("stop")

    try:
        register_startup_hook("stage5g_probe_start", _start)
        register_startup_hook("stage5g_probe_start", _start)
        register_shutdown_hook("stage5g_probe_stop", _stop)
        register_shutdown_hook("stage5g_probe_stop", _stop)
        snap = snapshot_lifespan_hooks()
        assert snap["startup"].count("stage5g_probe_start") == 1
        assert snap["shutdown"].count("stage5g_probe_stop") == 1
    finally:
        unregister_startup_hook("stage5g_probe_start")
        unregister_shutdown_hook("stage5g_probe_stop")


def test_services_never_import_app_entrypoints_or_assembly() -> None:
    """禁止任何 app/services/** 模块反向导入 app.main、app.worker 或 app.composition。"""
    forbidden = {"app.main", "app.worker", "app.composition"}
    violations: list[str] = []
    for path in sorted((ROOT / "app" / "services").rglob("*.py")):
        tree = ast.parse(path.read_text(encoding="utf-8"), filename=str(path))
        for node in ast.walk(tree):
            names: list[str] = []
            if isinstance(node, ast.Import):
                names = [alias.name for alias in node.names]
            elif isinstance(node, ast.ImportFrom) and node.module:
                names = [node.module]
            for mod in names:
                if mod in forbidden:
                    violations.append(f"{path.relative_to(ROOT)}:{node.lineno} -> {mod}")
    assert not violations, f"发现领域服务反向导入应用入口: {violations}"


def test_stage5g_legacy_slot_compat_guarded_by_drain_gate() -> None:
    """验证升级期旧槽位键兼容路径由可验证排空门禁（count_legacy_automation_dispatches）显式守卫，未排空前不得静默失效。"""
    assert getattr(automations_dispatcher, "LEGACY_SLOT_COMPAT_ENABLED", False) is True
    assert callable(getattr(automations_dispatcher, "count_legacy_automation_dispatches", None))
    _: Any = automations_dispatcher.resolve_existing_automation_dispatch
