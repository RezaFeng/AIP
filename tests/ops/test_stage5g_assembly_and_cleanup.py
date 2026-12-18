"""Stage 5G：统一插件装配（确定顺序、角色差异、重复启停/重置幂等）与过渡兼容清理验证。"""

from __future__ import annotations

import ast
from pathlib import Path
from typing import Any

import pytest
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker, create_async_engine

from app.assembly import (
    CORE_PLUGIN_ORDER,
    WORKSPACE_DOMAIN_PLUGIN_ORDER,
    assemble_plugins,
)
from app.core.lifespan import (
    register_shutdown_hook,
    register_startup_hook,
    snapshot_lifespan_hooks,
    unregister_shutdown_hook,
    unregister_startup_hook,
)
from app.core.settings import AppSettings
import app.services.automations.dispatcher as automations_dispatcher
from app.services.runs.hooks import (
    capture_run_hook_registries,
    clear_run_hook_registrations,
    restore_run_hook_registries,
    snapshot_run_hook_registrations,
)

ROOT = Path(__file__).resolve().parents[2]


def test_unified_plugin_assembly_roles_order_and_idempotent_reset(tmp_path: Path) -> None:
    """校验 API / Worker / Test 三角色的共享确定顺序、角色差异与重复装配/重置零重复。"""
    engine = create_async_engine(f"sqlite+aiosqlite:///{tmp_path / 'assembly.db'}")
    sessions = async_sessionmaker(engine, expire_on_commit=False, class_=AsyncSession)
    prev_lifespan = snapshot_lifespan_hooks()
    prev_run_hooks = capture_run_hook_registries()
    try:
        unregister_shutdown_hook("provider_gateway")
        clear_run_hook_registrations()

        # 1) Test 角色：仅注册共享核心插件，不注入 API provider_lifecycle 关闭钩子
        test_res_1 = assemble_plugins(role="test")
        snap_test_1 = snapshot_run_hook_registrations()
        test_res_2 = assemble_plugins(role="test")
        snap_test_2 = snapshot_run_hook_registrations()

        assert test_res_1.registered_plugins == CORE_PLUGIN_ORDER
        assert test_res_1.memory_deps is None
        assert test_res_2.registered_plugins == test_res_1.registered_plugins
        assert snap_test_2 == snap_test_1
        assert "provider_gateway" not in snapshot_lifespan_hooks()["shutdown"]

        # 2) Worker 角色：共享核心 + 工作区/协作/自动化域 + 记忆插件，不污染 FastAPI lifespan
        clear_run_hook_registrations()
        worker_res_1 = assemble_plugins(
            role="worker",
            settings=AppSettings(),
            sessions=sessions,
            dialect_name="sqlite",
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
        assert snap_worker_2 == snap_worker_1
        assert "provider_gateway" not in snapshot_lifespan_hooks()["shutdown"]

        # 3) API 角色：共享集与 Worker 完全同序，且额外注册 API 专属 provider_lifecycle
        clear_run_hook_registrations()
        api_res_1 = assemble_plugins(
            role="api",
            settings=AppSettings(),
            sessions=sessions,
            dialect_name="sqlite",
        )
        snap_api_1 = snapshot_run_hook_registrations()
        api_res_2 = assemble_plugins(
            role="api",
            settings=AppSettings(),
            sessions=sessions,
            dialect_name="sqlite",
        )
        snap_api_2 = snapshot_run_hook_registrations()

        assert api_res_1.registered_plugins == (*expected_worker, "provider_lifecycle")
        assert api_res_2.registered_plugins == api_res_1.registered_plugins
        assert snap_api_1 == snap_worker_1
        assert snap_api_2 == snap_api_1
        assert snapshot_lifespan_hooks()["shutdown"].count("provider_gateway") == 1

        # 4) 所有钩子注册表内均无重复项
        for reg_name, names in snap_api_1.items():
            assert len(names) == len(set(names)), f"钩子表 {reg_name} 出现重复注册: {names}"

        # 5) 启用记忆插件但未显式传入依赖时必须失败关闭
        with pytest.raises(ValueError, match="sessions"):
            assemble_plugins(role="worker", settings=AppSettings())
    finally:
        if "provider_gateway" not in prev_lifespan["shutdown"]:
            unregister_shutdown_hook("provider_gateway")
        restore_run_hook_registries(prev_run_hooks)
        engine.sync_engine.dispose()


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
    """禁止任何 app/services/** 模块反向导入 app.main、app.worker 或 app.assembly。"""
    forbidden = {"app.main", "app.worker", "app.assembly"}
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


def test_stage5g_transitional_legacy_slot_compat_is_removed() -> None:
    """验证阶段 1-4 过渡开关 LEGACY_SLOT_COMPAT_ENABLED 已彻底删除。"""
    assert not hasattr(automations_dispatcher, "LEGACY_SLOT_COMPAT_ENABLED")
    assert not hasattr(automations_dispatcher, "_LEGACY_MANUAL_UNTRUNCATED_MAX_LEN")
    assert not hasattr(automations_dispatcher, "_LEGACY_WEBHOOK_UNTRUNCATED_MAX_LEN")
    _: Any = automations_dispatcher.resolve_existing_automation_dispatch
