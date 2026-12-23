# -*- coding: utf-8 -*-
"""工具执行治理、分布式并发限流、纯 DB 审批校验、写不确定撤权与 ToolOutputLimits 溢出/截断测试。"""

import asyncio
import json
from pathlib import Path
from typing import Any, cast

import httpx
from pydantic import BaseModel, ValidationError as PydanticValidationError
from pydantic_ai import ModelRetry
from pydantic_ai.exceptions import ToolFailed
from pydantic_ai.messages import ToolCallPart
from pydantic_ai.workspaces import ReadOnlyWorkspace, Workspace, WorkspaceBackend
from pydantic_ai_harness.tool_output_limits import Spill, ToolOutputLimits, Truncate, WorkspaceOverflowStore
import pytest
from redis.exceptions import RedisError
from sqlalchemy.ext.asyncio import AsyncSession

from app.core.concurrency import ConcurrencyLimitExceeded, DistributedConcurrencyLimiter
from app.core.enums.common import UserRole
from app.core.enums.run import InterruptDecision, InterruptKind, InterruptState, RunCallFailure, RunState
from app.core.enums.tool import (
    RecoveryPolicy,
    SessionApprovalMode,
    SessionApprovalScope,
    ToolEffect,
    ToolLeaseKind,
)
from app.core.settings import AppSettings, RunRuntimeSettings
from app.models.run import AgentRun, RunInterrupt
from app.services.runtime.execution import execute_text_run
from app.services.runtime.attempts import claim_run
from app.services.runtime.lifecycle import RunConflictError, create_run
from app.services.sandbox.workspace import SandboxWorkspaceCapability
from app.services.auth.approvals import (
    register_approval_policy_store,
    register_session_grant_provider,
    unregister_approval_policy_store,
)
from app.services.runtime.interrupts import ToolApprovalInterruptHandler
from app.services.tools.bindings import (
    TOOL_OUTPUT_FALLBACK_TRUNCATE_CHARS,
    TOOL_OUTPUT_SPILL_OVER_TOKENS,
    _build_tool_output_limits,
    _TruncateOnlyToolOutputLimits,
)
from app.services.tools.invocation import run_governed_tool_call
from app.services.tools.definitions import (
    ToolArgumentsError,
    ToolCapacityError,
    ToolNotSentError,
    format_pydantic_validation_error,
    is_tool_argument_error,
    reset_tool_concurrency_limiter,
    tool_execution_slot,
    validate_tool_arguments,
)
from app.services.worker.admission import make_single_run_cancel_watcher
from tests.support.models import (
    ScriptedChatModel,
    ai_text,
    ai_tool_calls,
    extract_tool_returns,
    make_test_tool,
    resolved_toolset,
)
from tests.support.v2 import TestUserSpec, seed_model, v2_test_env


def test_argument_feedback_is_bounded_and_contains_no_values() -> None:
    """大量嵌套类型错误只返回有限字段路径与规则，不回显私有业务值。"""
    schema = {
        "type": "object",
        "properties": {
            "findings": {
                "type": "array",
                "items": {"type": "integer"},
            },
        },
    }
    with pytest.raises(ToolArgumentsError) as error:
        validate_tool_arguments(schema, {"findings": ["PRIVATE-REVIEW-TEXT" * 100] * 1000})
    payload = json.loads(str(error.value))
    assert payload["truncated"] is True and len(payload["issues"]) == 8
    assert all(issue["rule"] == "type" and issue["path"].startswith("/findings/") for issue in payload["issues"])
    assert "PRIVATE-REVIEW-TEXT" not in str(error.value) and len(str(error.value)) < 2048


def test_only_argument_errors_are_recoverable() -> None:
    """Pydantic 校验异常转受控 ToolArgumentsError(ModelRetry) 且不回显原始值。"""

    class _StrictPayload(BaseModel):
        count: int
        label: str

    with pytest.raises(PydanticValidationError) as exc_info:
        _StrictPayload.model_validate({"count": "PRIVATE-BAD-VALUE"})
    formatted = format_pydantic_validation_error(exc_info.value)
    assert isinstance(formatted, ToolArgumentsError)
    assert isinstance(formatted, ModelRetry)
    assert is_tool_argument_error(str(formatted)) is True
    assert "PRIVATE-BAD-VALUE" not in str(formatted)
    assert not is_tool_argument_error("not-json")
    assert not is_tool_argument_error('{"error":"upstream"}')


class _FlakyReadArgs(BaseModel):
    mode: str


@pytest.mark.anyio
async def test_read_tool_exceptions_and_model_retry_recover_cleanly(tmp_path: Path) -> None:
    """只读工具抛出普通异常、HTTP 错误、超时与可恢复 ModelRetry 时均交回脱敏消息并支持模型继续完成。"""
    async with v2_test_env(
        tmp_path,
        db_name="read-recovery.db",
        users=(TestUserSpec(id=1, username="u", role=UserRole.USER),),
        login_users=False,
    ) as env:
        async with env.sessions.begin() as db:
            run = await create_run(db, 1, input_text="尝试恢复工具异常", tool_timeout_seconds=1)

        async def flaky_read(mode: str) -> str:
            if mode == "secret_boom":
                raise ValueError("secret-dsn://internal:pw")
            if mode == "http_400":
                req = httpx.Request("GET", "https://internal.local/api?key=secret")
                resp = httpx.Response(400, request=req)
                resp.raise_for_status()
            if mode == "model_retry":
                raise ModelRetry("请改用分页参数 page=2 重试")
            if mode == "slow":
                await asyncio.sleep(5)
            return "final-ok"

        flaky_tool = make_test_tool("flaky_read", flaky_read, args_model=_FlakyReadArgs)
        observed: list[tuple[str, dict[str, Any]]] = []

        def on_model(messages, _settings, _params):
            tool_parts = extract_tool_returns(messages)
            step = len(tool_parts)
            if step == 0:
                return ai_tool_calls([{"id": "c1", "name": "flaky_read", "args": {"mode": "secret_boom"}}])
            if step >= 5:
                return ai_text("全部恢复完成")
            last = tool_parts[-1]
            payload = json.loads(str(last.content))
            observed.append((last.outcome, payload))
            modes = {1: "http_400", 2: "model_retry", 3: "slow", 4: "ok"}
            return ai_tool_calls([{"id": f"c{step + 1}", "name": "flaky_read", "args": {"mode": modes[step]}}])

        async def resolve_tools(_db, _run):
            return resolved_toolset([flaky_tool])

        result = await execute_text_run(
            env.sessions,
            run.id,
            ScriptedChatModel(handler=on_model),
            resolve_tools=resolve_tools,
            timeout_seconds=15,
            cancel_poll_seconds=0.1,
            cancel_watcher=make_single_run_cancel_watcher,
        )
        assert result.state == RunState.COMPLETED
        assert observed[0][0] == "failed" and observed[0][1]["error"] == RunCallFailure.EXECUTION_ERROR
        assert observed[0][1]["retryable"] is False and "secret-dsn" not in json.dumps(observed[0][1])
        assert observed[1][1]["error"] == RunCallFailure.REMOTE_ERROR and observed[1][1]["retryable"] is True
        assert "internal.local" not in json.dumps(observed[1][1])
        assert "分页参数 page=2" in observed[2][1]["message"] and observed[2][1]["retryable"] is True
        assert observed[3][1]["error"] == RunCallFailure.TIMEOUT and observed[3][1]["retryable"] is True


class _InMemoryPolicyStore:
    def __init__(self, policy: dict[str, Any]) -> None:
        self.policy = dict(policy)
        self.version = 1

    async def read(self, db: AsyncSession, run: AgentRun) -> tuple[str, dict | None, int] | None:
        del db, run
        return ("sess-test", dict(self.policy), self.version)

    async def write(self, db: AsyncSession, run: AgentRun, scope_id: str, expected_version: int, policy: dict) -> bool:
        del db, run, scope_id
        if expected_version != self.version:
            return False
        self.policy = dict(policy)
        self.version += 1
        return True


@pytest.mark.anyio
async def test_uncertain_write_timeout_revokes_session_grant_and_raises_tool_failed(tmp_path: Path) -> None:
    """写工具超时/远端不确定异常撤销会话自动放行并抛 ToolFailed(delivery_uncertain=True)；未发送错误不撤权；RunConflictError 透传。"""
    token = {
        "grant_schema_version": 2,
        "tool_name": "mcp_9_create_order",
        "resource_type": "mcp_connection",
        "resource_id": 9,
        "tenant_id": 1,
        "binding_version": "v1",
        "principal_fingerprint": "user:1",
        "credential_ref": "conn:9",
        "boundary": {"scope_kind": "session"},
        "connection_id": 9,
        "remote_name": "create_order",
        "connection_tool_id": 99,
        "name": "下单",
    }
    store = _InMemoryPolicyStore({"mode": SessionApprovalMode.ALLOW_TOOLS, "tools": [token]})

    async def _grant_provider(_db: AsyncSession, _run: AgentRun, _settings: RunRuntimeSettings) -> dict[str, dict]:
        return {"mcp_9_create_order": token}

    store_name = "_test_uncertain_write_store"
    provider_name = "_test_uncertain_write_provider"
    register_approval_policy_store(store_name, store)
    register_session_grant_provider(provider_name, _grant_provider)
    try:
        async with v2_test_env(
            tmp_path,
            db_name="write-uncertain.db",
            users=(TestUserSpec(id=1, username="u", role=UserRole.USER),),
            login_users=False,
        ) as env:
            async with env.sessions.begin() as db:
                run = await create_run(db, 1, input_text="写工具不确定异常测试", tool_timeout_seconds=1)
            async with env.sessions.begin() as db:
                claimed = await claim_run(db, run.id, lease_seconds=30)

            write_tool = make_test_tool(
                "mcp_9_create_order",
                lambda: asyncio.sleep(0),
                requires_approval=True,
                effect=ToolEffect.WRITE,
                recovery=RecoveryPolicy.MANUAL,
            )
            write_spec = resolved_toolset([write_tool]).tool_specs["mcp_9_create_order"]

            # 1) 确认未发送错误不撤权，也不标记 delivery_uncertain
            async def _not_sent(_args: dict) -> str:
                raise ToolNotSentError("前置校验未通过", failure_code=RunCallFailure.PERMISSION_DENIED)

            with pytest.raises(ToolFailed) as not_sent_exc:
                await run_governed_tool_call(
                    sessions=env.sessions,
                    run_id=run.id,
                    owner_id=run.owner_id,
                    lease_token=claimed.lease_token or "",
                    settings=AppSettings(),
                    call=ToolCallPart(tool_name="mcp_9_create_order", args={}, tool_call_id="c-not-sent"),
                    args={},
                    handler=_not_sent,
                    spec=write_spec,
                    active_skill_allowed=None,
                    managed_tool_names=frozenset(),
                    session_allowed_names=frozenset({"mcp_9_create_order"}),
                    approved_call_ids=set(),
                    tool_call_semaphore=asyncio.Semaphore(2),
                    tool_timeout_seconds=5,
                    batch_size=1,
                    action_batch_size=1,
                    control_plane=False,
                )
            not_sent_payload = json.loads(not_sent_exc.value.message)
            assert not_sent_payload["error"] == RunCallFailure.PERMISSION_DENIED
            assert "delivery_uncertain" not in not_sent_payload
            assert store.policy["mode"] == SessionApprovalMode.ALLOW_TOOLS
            assert len(store.policy["tools"]) == 1

            # 2) 写操作超时：撤销会话自动放行并抛 ToolFailed(delivery_uncertain=True, approval_revoked=True)
            async def _slow_write(_args: dict) -> str:
                await asyncio.sleep(5)
                return "ok"

            with pytest.raises(ToolFailed) as timeout_exc:
                await run_governed_tool_call(
                    sessions=env.sessions,
                    run_id=run.id,
                    owner_id=run.owner_id,
                    lease_token=claimed.lease_token or "",
                    settings=AppSettings(),
                    call=ToolCallPart(tool_name="mcp_9_create_order", args={}, tool_call_id="c-timeout"),
                    args={},
                    handler=_slow_write,
                    spec=write_spec,
                    active_skill_allowed=None,
                    managed_tool_names=frozenset(),
                    session_allowed_names=frozenset({"mcp_9_create_order"}),
                    approved_call_ids=set(),
                    tool_call_semaphore=asyncio.Semaphore(2),
                    tool_timeout_seconds=1,
                    batch_size=1,
                    action_batch_size=1,
                    control_plane=False,
                )
            uncertain_payload = json.loads(timeout_exc.value.message)
            assert uncertain_payload["error"] == RunCallFailure.TIMEOUT
            assert uncertain_payload["delivery_uncertain"] is True
            assert uncertain_payload["approval_revoked"] is True
            assert uncertain_payload["retryable"] is False
            assert store.policy["mode"] == SessionApprovalMode.ASK
            assert store.policy["tools"] == []

            # 3) RunConflictError 租约丢失继续向上传播，不被包装为 ToolFailed（使用无需审批的只读工具以绕过 UNKNOWN 写动作守卫与审批拦截）
            read_tool = make_test_tool(
                "probe_read",
                lambda: asyncio.sleep(0),
                requires_approval=False,
                effect=ToolEffect.READ,
                recovery=RecoveryPolicy.SAFE,
            )
            read_spec = resolved_toolset([read_tool]).tool_specs["probe_read"]

            async def _lease_lost(_args: dict) -> str:
                raise RunConflictError("lease lost")

            with pytest.raises(RunConflictError):
                await run_governed_tool_call(
                    sessions=env.sessions,
                    run_id=run.id,
                    owner_id=run.owner_id,
                    lease_token=claimed.lease_token or "",
                    settings=AppSettings(),
                    call=ToolCallPart(tool_name="probe_read", args={}, tool_call_id="c-conflict"),
                    args={},
                    handler=_lease_lost,
                    spec=read_spec,
                    active_skill_allowed=None,
                    managed_tool_names=frozenset(),
                    session_allowed_names=frozenset(),
                    approved_call_ids=set(),
                    tool_call_semaphore=asyncio.Semaphore(2),
                    tool_timeout_seconds=5,
                    batch_size=1,
                    action_batch_size=1,
                    control_plane=False,
                )
    finally:
        unregister_approval_policy_store(store_name)
        from app.services.auth.approvals import unregister_session_grant_provider

        unregister_session_grant_provider(provider_name)


class _FakeRedis:
    def __init__(self, *, allow_count: int = 1, fail: bool = False) -> None:
        self.allow_count = allow_count
        self.fail = fail
        self.zrem_calls: list[tuple[str, str]] = []
        self._active: dict[str, set[str]] = {}

    async def eval(self, _script: str, num_keys: int, *rest: str) -> int:
        if self.fail:
            raise RedisError("redis down")
        keys = rest[:num_keys]
        args = rest[num_keys:]
        token = args[3] if num_keys == 1 else args[2]
        limits = [int(args[1])] if num_keys == 1 else [int(x) for x in args[3:]]
        for key, lim in zip(keys, limits, strict=True):
            if len(self._active.get(key, set())) >= lim:
                return 0
        for key in keys:
            self._active.setdefault(key, set()).add(token)
        return 1

    async def zrem(self, key: str, token: str) -> int:
        self.zrem_calls.append((key, token))
        bucket = self._active.get(key)
        if bucket and token in bucket:
            bucket.remove(token)
            return 1
        return 0


@pytest.mark.anyio
async def test_distributed_concurrency_limiter_and_tool_execution_slot() -> None:
    """验证 DistributedConcurrencyLimiter 纯 Redis Lua 原子准入与异常 fail-closed，以及 tool_execution_slot 容量拒绝。"""
    limiter = DistributedConcurrencyLimiter()
    lease1 = await limiter.acquire("bucket:a", 1)
    assert lease1 is not None and lease1.backend == "redis"
    with pytest.raises(ConcurrencyLimitExceeded):
        await limiter.acquire("bucket:a", 1, wait_timeout_seconds=0.0)
    await limiter.release(lease1)
    # 归还后幂等可重复释放，且可重新申请
    await limiter.release(lease1)
    lease2 = await limiter.acquire("bucket:a", 1)
    assert lease2 is not None
    await limiter.release(lease2)

    # Redis 模式正常获取、满额拒绝与 zrem 归还
    fake_redis = _FakeRedis()

    async def _get_ok_redis() -> _FakeRedis:
        return fake_redis

    async with limiter.slots([("r:g", 2), ("r:u", 1)], redis_factory=_get_ok_redis) as rlease:
        assert rlease is not None and rlease.backend == "redis"
        with pytest.raises(ConcurrencyLimitExceeded):
            await limiter.acquire_many([("r:g", 2), ("r:u", 1)], redis_factory=_get_ok_redis)
    assert len(fake_redis.zrem_calls) == 2

    # Redis 不可用时 fail-closed 抛错（纯 Redis 单轨，无本地降级）
    failing_redis = _FakeRedis(fail=True)

    async def _get_bad_redis() -> _FakeRedis:
        return failing_redis

    with pytest.raises(RedisError):
        await limiter.acquire("fallback:k", 1, redis_factory=_get_bad_redis)

    # tool_execution_slot 并发超限时抛 ToolCapacityError（显式设置 wait=0.0 立即拒绝）
    reset_tool_concurrency_limiter()
    tight = RunRuntimeSettings(
        tool_call_global_limit=1,
        tool_call_user_limit=1,
        tool_call_run_limit=1,
        tool_call_wait_timeout_seconds=0.0,
    )
    try:
        async with tool_execution_slot(1, "run-cap", ToolLeaseKind.CALL, 10, settings=tight):
            with pytest.raises(ToolCapacityError):
                async with tool_execution_slot(1, "run-cap", ToolLeaseKind.CALL, 10, settings=tight):
                    pass
    finally:
        reset_tool_concurrency_limiter()


@pytest.mark.anyio
async def test_tool_execution_slot_queues_background_run_and_fails_fast_for_api() -> None:
    """后台 Run 在槽位满时排队等待并在首位释放后成功获取；同步 API (run_id=None) 仍保持 0.0s 快速拒绝。"""
    reset_tool_concurrency_limiter()
    queued_settings = RunRuntimeSettings(
        tool_call_global_limit=4,
        tool_call_user_limit=1,
        tool_call_run_limit=1,
        tool_call_wait_timeout_seconds=2.0,
    )
    try:
        # 1) 后台 Run (run_id="run-queue") 排队等待并在首位约 50ms 后释放时成功获取
        first_entered = asyncio.Event()
        second_acquired = False

        async def _holder() -> None:
            async with tool_execution_slot(7, "run-queue", ToolLeaseKind.CALL, 10, settings=queued_settings):
                first_entered.set()
                await asyncio.sleep(0.05)

        async def _waiter() -> None:
            nonlocal second_acquired
            await first_entered.wait()
            async with tool_execution_slot(7, "run-queue", ToolLeaseKind.CALL, 10, settings=queued_settings):
                second_acquired = True

        await asyncio.gather(_holder(), _waiter())
        assert second_acquired is True

        # 2) 同步 API (run_id=None) 即使配置了 tool_call_wait_timeout_seconds=2.0 仍快速失败
        loop = asyncio.get_running_loop()
        async with tool_execution_slot(7, None, ToolLeaseKind.CALL, 10, settings=queued_settings):
            t0 = loop.time()
            with pytest.raises(ToolCapacityError):
                async with tool_execution_slot(7, None, ToolLeaseKind.CALL, 10, settings=queued_settings):
                    pass
            elapsed = loop.time() - t0
            assert elapsed < 0.5
    finally:
        reset_tool_concurrency_limiter()


@pytest.mark.anyio
async def test_redis_release_uses_pipeline_and_non_aborting_fallback() -> None:
    """DistributedConcurrencyLimiter.release 优先使用 pipeline 批量 zrem；无 pipeline 时单 key 超时不影响其余 key 释放。"""
    limiter = DistributedConcurrencyLimiter()

    # 1) 有 pipeline 时通过单次 pipeline(transaction=False) 释放所有 key
    class _PipelineStub:
        def __init__(self, parent: "_PipelineRedis") -> None:
            self._parent = parent
            self._ops: list[tuple[str, str]] = []

        def zrem(self, key: str, token: str) -> "_PipelineStub":
            self._ops.append((key, token))
            return self

        async def execute(self) -> list[int]:
            self._parent.executed_batches.append(list(self._ops))
            for key, token in self._ops:
                await self._parent.zrem(key, token)
            return [1] * len(self._ops)

    class _PipelineRedis(_FakeRedis):
        def __init__(self) -> None:
            super().__init__()
            self.pipeline_kwargs: list[dict[str, Any]] = []
            self.executed_batches: list[list[tuple[str, str]]] = []

        def pipeline(self, *, transaction: bool = True) -> _PipelineStub:
            self.pipeline_kwargs.append({"transaction": transaction})
            return _PipelineStub(self)

    pipe_redis = _PipelineRedis()

    async def _get_pipe_redis() -> _PipelineRedis:
        return pipe_redis

    async with limiter.slots(
        [("p:global", 2), ("p:user", 2), ("p:run", 2)],
        redis_factory=_get_pipe_redis,
    ) as lease:
        assert lease is not None and lease.backend == "redis"

    assert pipe_redis.pipeline_kwargs == [{"transaction": False}]
    assert len(pipe_redis.executed_batches) == 1
    assert {k for k, _ in pipe_redis.executed_batches[0]} == {"p:global", "p:user", "p:run"}
    assert all(not tokens for tokens in pipe_redis._active.values())

    # 2) 无 pipeline 且第一个 key 超时时，其余 key 仍全部被尝试 zrem 并释放
    class _PartialTimeoutRedis(_FakeRedis):
        def __init__(self, timeout_key: str) -> None:
            super().__init__()
            self._timeout_key = timeout_key

        async def zrem(self, key: str, token: str) -> int:
            self.zrem_calls.append((key, token))
            if key == self._timeout_key:
                raise TimeoutError("simulated timeout")
            return await super().zrem(key, token)

    partial_redis = _PartialTimeoutRedis(timeout_key="t:global")

    async def _get_partial_redis() -> _PartialTimeoutRedis:
        return partial_redis

    async with limiter.slots(
        [("t:global", 2), ("t:user", 2), ("t:run", 2)],
        redis_factory=_get_partial_redis,
    ) as lease2:
        assert lease2 is not None and lease2.backend == "redis"

    attempted_keys = {k for k, _ in partial_redis.zrem_calls}
    assert attempted_keys == {"t:global", "t:user", "t:run"}
    assert partial_redis._active["t:user"] == set()
    assert partial_redis._active["t:run"] == set()


@pytest.mark.anyio
async def test_run_governed_tool_call_converts_capacity_timeout_to_model_retry(tmp_path: Path) -> None:
    """run_governed_tool_call 排队等待槽位超时后将 ToolCapacityError 转为结构化 ModelRetry(rate_limited, retryable=True)。"""
    reset_tool_concurrency_limiter()
    tight_run = RunRuntimeSettings(
        tool_call_global_limit=1,
        tool_call_user_limit=1,
        tool_call_run_limit=1,
        tool_call_wait_timeout_seconds=0.05,
    )
    app_settings = AppSettings(run=tight_run)
    try:
        async with v2_test_env(
            tmp_path,
            db_name="capacity-retry.db",
            users=(TestUserSpec(id=1, username="u", role=UserRole.USER),),
            login_users=False,
        ) as env:
            async with env.sessions.begin() as db:
                run = await create_run(db, 1, input_text="并发排队超时测试", tool_timeout_seconds=5)
            async with env.sessions.begin() as db:
                claimed = await claim_run(db, run.id, lease_seconds=30)

            called = False

            async def _noop(_args: dict[str, Any]) -> str:
                nonlocal called
                called = True
                return "ok"

            async with tool_execution_slot(run.owner_id, run.id, ToolLeaseKind.CALL, 10, settings=tight_run):
                with pytest.raises(ModelRetry) as retry_exc:
                    await run_governed_tool_call(
                        sessions=env.sessions,
                        run_id=run.id,
                        owner_id=run.owner_id,
                        lease_token=claimed.lease_token or "",
                        settings=app_settings,
                        call=ToolCallPart(tool_name="demo_tool", args={}, tool_call_id="c-cap"),
                        args={},
                        handler=_noop,
                        spec=None,
                        active_skill_allowed=None,
                        managed_tool_names=frozenset(),
                        session_allowed_names=frozenset(),
                        approved_call_ids=set(),
                        tool_call_semaphore=asyncio.Semaphore(4),
                        tool_timeout_seconds=5,
                        batch_size=1,
                        action_batch_size=1,
                        control_plane=False,
                    )

            assert called is False
            payload = json.loads(retry_exc.value.message)
            assert payload["error"] == RunCallFailure.RATE_LIMITED.value
            assert payload["retryable"] is True
            assert "排队等待超时" in payload["message"]
    finally:
        reset_tool_concurrency_limiter()


@pytest.mark.anyio
async def test_pure_db_tool_approval_interrupt_matching(tmp_path: Path) -> None:
    """验证 ToolApprovalInterruptHandler 基于纯 DB 字段与动作绑定精确匹配，且缺少关键绑定的旧证据会被拒绝。"""
    from app.core.security import build_execution_principal_from_run
    from app.services.auth.approvals import build_action_binding_payload

    handler = ToolApprovalInterruptHandler()
    run = AgentRun(id="run-1", tenant_id=1, owner_id=7, thread_id="t-1", checkpoint_id="cp-1")
    principal = build_execution_principal_from_run(run)
    binding = build_action_binding_payload(None, principal=principal, args={"id": "42"}, tool_name="mcp_1_write")
    payload = await handler.prepare_payload(
        cast(AsyncSession, None),
        "run-1",
        "cp-1",
        {"actions": [{"name": "mcp_1_write", "call_id": "call-1", "preview": {"id": "42"}, "binding": binding}]},
    )
    assert payload == {"actions": [{"name": "mcp_1_write", "call_id": "call-1", "preview": {"id": "42"}, "binding": binding}]}

    interrupt = RunInterrupt(
        id="int-1",
        run_id="run-1",
        owner_id=7,
        checkpoint_id="cp-1",
        kind=InterruptKind.TOOL_APPROVAL,
        state=InterruptState.RESOLVED,
        payload=payload,
        resolution={"decision": "approve", "decisions": ["approve"], "scope": "once"},
    )
    raw = {"actions": [{"name": "mcp_1_write", "call_id": "call-1", "binding": binding}]}
    assert await handler.verify_checkpoint(
        cast(AsyncSession, None),
        run,
        interrupt,
        "cp-1",
        InterruptKind.TOOL_APPROVAL,
        raw,
        interrupt_allowed_names={"mcp_1_write"},
    )
    # 缺少动作绑定的旧证据必须被拒绝
    assert not await handler.verify_checkpoint(
        cast(AsyncSession, None),
        run,
        interrupt,
        "cp-1",
        InterruptKind.TOOL_APPROVAL,
        {"actions": [{"name": "mcp_1_write", "call_id": "call-1"}]},
        interrupt_allowed_names={"mcp_1_write"},
    )
    # 任意关键标识不匹配均拒绝恢复
    assert not await handler.verify_checkpoint(
        cast(AsyncSession, None),
        run,
        interrupt,
        "cp-other",
        InterruptKind.TOOL_APPROVAL,
        raw,
        interrupt_allowed_names={"mcp_1_write"},
    )
    assert not await handler.verify_checkpoint(
        cast(AsyncSession, None),
        run,
        interrupt,
        "cp-1",
        InterruptKind.TOOL_APPROVAL,
        {"actions": [{"name": "mcp_1_write", "call_id": "call-tampered"}]},
        interrupt_allowed_names={"mcp_1_write"},
    )
    assert not await handler.verify_checkpoint(
        cast(AsyncSession, None),
        run,
        interrupt,
        "cp-1",
        InterruptKind.TOOL_APPROVAL,
        raw,
        interrupt_allowed_names=set(),
    )

    # validate_and_resolve 覆盖逐项决策与停止语义
    state_res, res_dict, _, stop_flag = await handler.validate_and_resolve(
        cast(AsyncSession, None),
        run,
        interrupt,
        InterruptDecision.RESOLVE,
        decisions=[{"call_id": "call-1", "decision": "reject"}],
        answer=None,
        scope=SessionApprovalScope.ONCE,
        run_settings=RunRuntimeSettings(),
    )
    assert state_res == InterruptState.RESOLVED and stop_flag is False and res_dict["decisions"] == ["reject"]


@pytest.mark.anyio
async def test_tool_output_limits_spill_and_truncate(tmp_path: Path) -> None:
    """验证 ToolOutputLimits 在可写工作区启用 Spill+WorkspaceOverflowStore，无工作区启用纯截断且对超 16k 输出生效。"""
    # 1) 能力装配分支断言
    trunc_cap = _build_tool_output_limits(())
    assert isinstance(trunc_cap, _TruncateOnlyToolOutputLimits)
    assert trunc_cap.over_tokens is True
    assert trunc_cap.per_tool.get("read_file") == ()
    assert trunc_cap.get_toolset() is None

    ro_cap = SandboxWorkspaceCapability(ReadOnlyWorkspace(Workspace(cast(WorkspaceBackend, object()))))
    assert isinstance(_build_tool_output_limits((ro_cap,)), _TruncateOnlyToolOutputLimits)

    rw_cap = SandboxWorkspaceCapability(Workspace(cast(WorkspaceBackend, object())))
    spill_cap = _build_tool_output_limits((rw_cap,))
    assert isinstance(spill_cap, ToolOutputLimits) and not isinstance(spill_cap, _TruncateOnlyToolOutputLimits)
    assert spill_cap.over_tokens is True
    assert spill_cap.per_tool.get("read_file") == ()
    assert isinstance(spill_cap.store, WorkspaceOverflowStore)
    assert spill_cap.bands[0].over == TOOL_OUTPUT_SPILL_OVER_TOKENS
    assert isinstance(spill_cap.bands[0].action, Spill)
    assert isinstance(spill_cap.bands[0].action.then, Truncate)

    # 2) 真实运行中超过 token 阈值的工具输出被原生 ToolOutputLimits 自动截断
    async with v2_test_env(
        tmp_path,
        db_name="output-limits.db",
        users=(TestUserSpec(id=1, username="u", role=UserRole.USER),),
        login_users=False,
    ) as env:
        async with env.sessions.begin() as db:
            run = await create_run(db, 1, input_text="读取超大工具返回")

        huge_text = "A" * (TOOL_OUTPUT_FALLBACK_TRUNCATE_CHARS * 2)

        async def dump_big() -> str:
            return huge_text

        big_tool = make_test_tool("dump_big", dump_big)
        seen_contents: list[str] = []

        def on_model(messages, _settings, _params):
            returns = extract_tool_returns(messages)
            if not returns:
                return ai_tool_calls([{"id": "big-1", "name": "dump_big", "args": {}}])
            seen_contents.append(str(returns[-1].content))
            return ai_text("已处理截断输出")

        async def resolve_tools(_db, _run):
            from app.services.tools.bindings import finalize_resolved_toolset

            fin = finalize_resolved_toolset(
                tools=[big_tool],
                interrupt_on={},
                settings=AppSettings(),
            )
            assert not isinstance(fin, str)
            return fin

        done = await execute_text_run(
            env.sessions,
            run.id,
            ScriptedChatModel(handler=on_model),
            resolve_tools=resolve_tools,
        )
        assert done.state == RunState.COMPLETED
        assert len(seen_contents) == 1
        assert len(seen_contents[0]) < len(huge_text)
        assert len(seen_contents[0]) <= TOOL_OUTPUT_FALLBACK_TRUNCATE_CHARS + 512


@pytest.mark.anyio
async def test_read_file_exempt_while_cjk_tool_output_spills_or_truncates(tmp_path: Path) -> None:
    """验证 read_file 走 per_tool=() 免被二次截断，而普通工具中文超限输出按 over_tokens 触发截断。"""
    from app.services.tools.bindings import TOOL_OUTPUT_FALLBACK_TRUNCATE_CHARS, finalize_resolved_toolset

    async with v2_test_env(
        tmp_path,
        db_name="read-file-exempt.db",
        users=(TestUserSpec(id=1, username="u", role=UserRole.USER),),
        login_users=False,
    ) as env:
        async with env.sessions.begin() as db:
            seed_model(db, model_id=1, context_window=128_000)
            run = await create_run(db, 1, model_id=1, input_text="验证免截断与中文截断")

        read_payload = "施工方案正文行\n" * 3500
        other_payload = "核查日志明细行\n" * 5000

        async def fake_read_file() -> str:
            return read_payload

        async def fake_dump() -> str:
            return other_payload

        tools = [make_test_tool("read_file", fake_read_file), make_test_tool("dump_cjk", fake_dump)]
        seen: dict[str, str] = {}

        def on_model(messages, _settings, _params):
            returns = extract_tool_returns(messages)
            if not returns:
                return ai_tool_calls(
                    [
                        {"id": "c-1", "name": "read_file", "args": {}},
                        {"id": "c-2", "name": "dump_cjk", "args": {}},
                    ]
                )
            for part in returns:
                seen[part.tool_name] = str(part.content)
            return ai_text("完成")

        async def resolve_tools(_db, _run):
            fin = finalize_resolved_toolset(
                tools=tools,
                interrupt_on={},
                settings=AppSettings(),
            )
            assert not isinstance(fin, str)
            return fin

        done = await execute_text_run(
            env.sessions,
            run.id,
            ScriptedChatModel(handler=on_model),
            resolve_tools=resolve_tools,
        )
        assert done.state == RunState.COMPLETED
        assert seen["read_file"] == read_payload
        assert len(seen["dump_cjk"]) < len(other_payload)
        assert len(seen["dump_cjk"]) <= TOOL_OUTPUT_FALLBACK_TRUNCATE_CHARS + 512


def test_load_capability_unknown_id_classifies_as_invalid_arguments() -> None:
    """load_capability ID 不存在等参数纠偏类 ModelRetry 应归类为 invalid_arguments 而非 execution_error。"""
    from pydantic_ai.exceptions import ModelRetry

    from app.services.tools.definitions import tool_exception_failure

    exc = ModelRetry("No capability found with id 'equipment-supervision'. Available capability ids: 'equipment-fault-work-supervision'.")
    assert tool_exception_failure(exc) == RunCallFailure.INVALID_ARGUMENTS
    assert tool_exception_failure(ModelRetry("Load the skill 'foo' with `load_capability` before reading its files.")) == RunCallFailure.INVALID_ARGUMENTS
    assert tool_exception_failure(ModelRetry("some generic execution error")) == RunCallFailure.EXECUTION_ERROR


@pytest.mark.anyio
async def test_builtin_capabilities_catalog(tmp_path: Path) -> None:
    """平台内置能力目录查询与已下线用户脚本工具路由确认。"""
    async with v2_test_env(
        tmp_path,
        db_name="tools-v2.db",
        users=(TestUserSpec(id=1, username="tl-owner", role=UserRole.USER),),
    ) as env:
        client = env.client
        h1 = env.auth("tl-owner")

        caps = await client.get("/api/v2/builtin-capabilities", headers=h1)
        assert caps.status_code == 200
        items = caps.json()
        names = {item["model_name"] for item in items}
        assert {"search_tools", "write_plan", "ask_user_question", "execute_python", "read_file", "run_command"} <= names
        assert all(isinstance(item["description"], str) and item["description"] for item in items)

        removed = await client.get("/api/v2/script-tools", headers=h1)
        assert removed.status_code == 404


@pytest.mark.anyio
async def test_denied_tools_wrapper_toolset_enforces_metadata_and_refusal() -> None:
    """finalize_resolved_toolset 通过原生 WrapperToolset 对只读/拒绝工具统一附加提示与拦截调用。"""
    from pydantic_ai.tools import RunContext
    from pydantic_ai.toolsets import WrapperToolset
    from pydantic_ai.usage import RunUsage

    from app.core.enums.tool import ToolAuthOutcome, ToolAuthReason
    from app.services.auth.authorization import ToolAuthorizationDecision, ToolDefinition
    from app.services.tools.bindings import build_tool_spec, finalize_resolved_toolset
    from app.services.tools.definitions import READ_ONLY_DESCRIPTION_SUFFIX

    called = False

    async def write_something() -> str:
        nonlocal called
        called = True
        return "mutated"

    write_tool = make_test_tool("write_something", write_something)
    denied_spec = build_tool_spec(
        ToolDefinition(name="write_something", effect=ToolEffect.WRITE, recovery=RecoveryPolicy.IDEMPOTENT),
        factory=lambda _ctx: write_tool,
        enabled=lambda _r: True,
        decision=ToolAuthorizationDecision(
            outcome=ToolAuthOutcome.DENY,
            reason=ToolAuthReason.READ_ONLY_PERMISSION,
        ),
    )
    resolved = finalize_resolved_toolset(
        tools=[write_tool],
        interrupt_on={},
        settings=AppSettings(),
        tool_specs={"write_something": denied_spec},
    )
    assert not isinstance(resolved, str)
    assert isinstance(resolved.toolset, WrapperToolset)

    rctx = RunContext(deps=None, model=ScriptedChatModel(handler=lambda *_: ai_text("ok")), usage=RunUsage())
    async with resolved.toolset:
        tools = await resolved.toolset.get_tools(rctx)
        tool = tools["write_something"]
        assert READ_ONLY_DESCRIPTION_SUFFIX in (tool.tool_def.description or "")
        assert (tool.tool_def.metadata or {})["auth_outcome"] == ToolAuthOutcome.DENY.value
        assert (tool.tool_def.metadata or {})["auth_reason"] == ToolAuthReason.READ_ONLY_PERMISSION.value
        raw = await resolved.toolset.call_tool("write_something", {}, rctx, tool)
    assert called is False
    payload = json.loads(str(raw))
    assert payload["blocked"] is True
    assert payload["reason"] == ToolAuthReason.READ_ONLY_PERMISSION.value
