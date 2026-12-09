# -*- coding: utf-8 -*-
"""验证领域配置快照与不可变 RunContext 契约。"""

from dataclasses import FrozenInstanceError
from decimal import Decimal
from unittest.mock import MagicMock

import pytest

from app.core.config import BaseConfig
from app.core.enums.tool import ToolKind
from app.core.settings import (
    AppSettings,
    CodeSandboxSettings,
    McpSettings,
    RunRuntimeSettings,
    ScriptSandboxSettings,
)
from app.models.run import AgentRun
from app.services.tools.execution import effective_tool_timeout
from app.services.runs.events import RunEventBuffer
from app.services.harness.graph import (
    HarnessToolScheduler,
    RunAuthorizationSnapshot,
    RunBudgets,
    RunContext,
    RuntimeRunConfig,
)


def test_base_config_exports_frozen_domain_settings() -> None:
    """BaseConfig 导出的全领域快照应为不可变对象且与源配置一致。"""
    base = BaseConfig(
        _env_file=None,
        RUNTIME_RECURSION_LIMIT=42,
        RUN_STREAM_FLUSH_INTERVAL_MS=250,
        CODE_SANDBOX_TIMEOUT_SECONDS=95,
        MCP_CALL_TIMEOUT_SECONDS=180,
        TOOL_CALL_RUN_LIMIT=3,
        TOOL_CALL_USER_LIMIT=4,
        TOOL_CALL_GLOBAL_LIMIT=10,
    )
    app_settings = base.to_app_settings()
    assert isinstance(app_settings, AppSettings)
    assert app_settings.run.recursion_limit == 42
    assert app_settings.run.stream_flush_interval_ms == 250
    assert app_settings.run.tool_call_concurrency == 3
    assert app_settings.code_sandbox.timeout_seconds == 95
    assert app_settings.mcp.call_timeout_seconds == 180
    with pytest.raises(FrozenInstanceError):
        app_settings.run.recursion_limit = 99
    with pytest.raises(FrozenInstanceError):
        app_settings.code_sandbox.timeout_seconds = 10


def test_run_context_is_immutable_and_initializes_middleware() -> None:
    """RunContext 及其子值对象不可变，并可直接驱动 AuthorizedToolsMiddleware。"""
    settings = AppSettings(
        run=RunRuntimeSettings(
            recursion_limit=12,
            tool_call_run_limit=3,
            tool_call_user_limit=4,
            tool_call_global_limit=8,
            secret_key="injected-secret-key",
        ),
    )
    context = RunContext(
        run_id="run-1",
        owner_id=7,
        lease_token="lease-1",
        thread_id="thread-1",
        session_id="session-1",
        agent_id=2,
        workspace_thread_id=None,
        provider_id=5,
        budgets=RunBudgets(
            tool_timeout_seconds=15,
            model_timeout_seconds=60,
            max_total_tokens=2000,
            recursion_limit=12,
            tool_call_concurrency=3,
            lease_seconds=30,
            poll_seconds=5.0,
            execution_timeout_seconds=120.0,
        ),
        authorization=RunAuthorizationSnapshot(
            allowed_names=frozenset({"t1"}),
            tool_aliases={"alias_t1": "t1", "ignored": "missing"},
            skill_paths=frozenset({"/skills/demo/SKILL.md"}),
        ),
        settings=settings,
    )
    with pytest.raises(FrozenInstanceError):
        context.lease_token = "mutated"
    with pytest.raises(FrozenInstanceError):
        context.budgets.tool_timeout_seconds = 999

    scheduler = HarnessToolScheduler(
        context,
        sessions=MagicMock(),
        tools=[],
        interrupt_on={},
        session_allowed_names=(),
        resuming_call_ids=set(),
    )
    assert scheduler.allowed_names == frozenset({"t1"})
    assert context.authorization.tool_aliases == {"alias_t1": "t1", "ignored": "missing"}
    assert scheduler.tool_timeout_seconds == 15
    assert scheduler.tool_call_semaphore._value == 3
    assert context.authorization.skill_paths == frozenset({"/skills/demo/SKILL.md"})
    assert scheduler.deferred_tools == {}
    assert scheduler.session_allowed_names == frozenset()


def test_runtime_run_config_and_event_buffer_use_injected_settings() -> None:
    """RuntimeRunConfig 与 RunEventBuffer 应仅使用显式注入的运行参数。"""
    run = AgentRun(id="run-ctx-2", owner_id=3, thread_id="thread-ctx-2")
    runtime_cfg = RuntimeRunConfig.from_run(run, [], recursion_limit=17)
    assert runtime_cfg.graph_config()["recursion_limit"] == 17

    buffer = RunEventBuffer(MagicMock(), "run-ctx-2", "lease-2", flush_interval_ms=320, flush_max_chars=512)
    assert buffer._flush_interval_seconds == pytest.approx(0.32)
    assert buffer._flush_max_chars == 512


def test_effective_tool_timeout_uses_injected_settings() -> None:
    """工具超时裁决应直接读取注入的 AppSettings 而非全局配置。"""
    settings = AppSettings(
        mcp=McpSettings(call_timeout_seconds=77),
        script_sandbox=ScriptSandboxSettings(execution_timeout_seconds=33),
        code_sandbox=CodeSandboxSettings(timeout_seconds=44),
    )
    assert effective_tool_timeout(120, kind=ToolKind.MCP, settings=settings) == 77
    assert effective_tool_timeout(120, kind=ToolKind.SCRIPT, settings=settings) == 33
    assert effective_tool_timeout(120, timeout_cap=lambda active: active.code_sandbox.timeout_seconds, settings=settings) == 44
