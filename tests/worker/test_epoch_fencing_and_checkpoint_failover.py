"""支柱二 + 配置 SSOT + 拼图 A + DetectLoops 盲区修复全链路测试。"""

import asyncio
from datetime import timedelta
import json
from pathlib import Path
import time
from uuid import uuid4

import pytest
from pydantic import ValidationError
from pydantic_ai.messages import ModelRequest, ModelResponse, TextPart, ToolCallPart, ToolReturnPart, UserPromptPart
from sqlalchemy import func, select, update
from sqlalchemy.ext.asyncio import async_sessionmaker

from app.core.config import BaseConfig
from app.core.enums.common import UserRole
from app.core.enums.run import RunEventType, RunExecutionPhase, RunState
from app.core.enums.tool import RecoveryPolicy, ToolEffect
from app.core.settings import AppSettings
from app.core.tenant import unset_tenant_scope
from app.db.session import create_control_plane_sessionmaker
from app.models.auth import Admin
from app.models.base import shanghai_now
from app.models.run import AgentRun, AgentRunEvent, RunStepSnapshot, RunWorkerHeartbeat, ThreadMessageChunk
from app.models.session import AgentSession
from app.services.runtime.steps import HarnessState, save_step_snapshot
from app.services.runtime.execution import execute_text_run
from app.services.harness.decisions import (
    is_error_tool_return,
    normalize_error_signature,
    stable_digest,
)
from app.services.runtime.attempts import (
    RunningEventDraft,
    append_running_events,
    persist_run_task_list,
)
from app.services.runtime.contracts import (
    register_session_supervision_cancel_hook,
    unregister_session_supervision_cancel_hook,
)
from app.services.runtime.attempts import (
    STEP_CURSOR_VERSION,
    CursorPhase,
    StepCursor,
    claim_run,
)
from app.services.runtime.finalization import complete_run
from app.services.runtime.lifecycle import (
    attempt_from_run,
    PostCommitSignals,
    RunConflictError,
    create_run,
    flush_post_commit_signals,
    peek_run_steering,
    request_cancel,
)
from app.services.runtime.steps import record_run_usage, set_run_execution_phase
from app.services.runtime.streaming import bus
from app.services.tools.bindings import ToolContext
from app.services.worker.admission import BatchLeaseManager
from app.services.worker.maintenance import reconcile_and_recover_expired_runs
from app.services.worker.monitor import WorkerHeartbeatThread, register_worker, stop_worker
from tests.support.v2 import create_test_sqlite_engine
from tests.support.models import ScriptedChatModel, ai_text, extract_tool_returns, make_test_tool, resolved_toolset


def test_config_ssot_and_cross_layer_timing_invariants() -> None:
    """验证 BaseConfig 与 AppSettings 新增配置零漂移，以及跨层时序与配额不变量硬校验。"""
    cfg = BaseConfig(_env_file=())
    from_cfg = cfg.to_app_settings()
    from_dc = AppSettings()
    assert from_cfg == from_dc
    assert from_cfg.worker.stale_seconds == 45
    assert from_cfg.worker.drain_seconds == 75
    assert from_cfg.worker.maintenance_lease_seconds == 45
    assert from_cfg.worker.fallback_lease_seconds == 300
    assert from_cfg.worker.job_lease_seconds == 120
    assert from_cfg.run.max_subagents_per_wave == 4
    assert from_cfg.code_sandbox.max_concurrent_creates == 2

    with pytest.raises(ValidationError):
        BaseConfig(_env_file=(), WORKER_CONTROL_POOL_TIMEOUT_SECONDS=15.0, WORKER_HEARTBEAT_SECONDS=5.0)
    with pytest.raises(ValidationError):
        BaseConfig(_env_file=(), WORKER_HEARTBEAT_SECONDS=20.0, WORKER_STALE_SECONDS=45)
    with pytest.raises(ValidationError):
        BaseConfig(_env_file=(), WORKER_MAINTENANCE_LEASE_SECONDS=30)
    with pytest.raises(ValidationError):
        BaseConfig(_env_file=(), MAX_SUBAGENTS_PER_WAVE=8, MAX_SUBAGENTS_PER_TURN=4)


@pytest.mark.anyio
async def test_control_plane_heartbeat_thread_and_loop_lag_probe(tmp_path: Path) -> None:
    """验证独立控制面线程使用物理隔离微型连接池刷新心跳，并在主循环死锁超限时主动停止刷新。"""
    assert create_control_plane_sessionmaker(database_url="sqlite+aiosqlite:///:memory:") is None

    db_path = tmp_path / "hb-thread.db"
    engine = create_test_sqlite_engine(db_path)
    sessions = async_sessionmaker(engine, expire_on_commit=False)
    worker_id = f"w-ctrl-{uuid4().hex[:8]}"
    db_url = engine.url.render_as_string(hide_password=False)

    try:
        async with sessions.begin() as db:
            await register_worker(db, worker_id, max_concurrency=4)
            initial_hb = await db.get(RunWorkerHeartbeat, worker_id)
            assert initial_hb is not None
            initial_seen = initial_hb.last_seen_at

        hb_thread = WorkerHeartbeatThread(
            worker_id=worker_id,
            main_loop=asyncio.get_running_loop(),
            control_sessionmaker_factory=lambda: create_control_plane_sessionmaker(pool_timeout=2.0, database_url=db_url),
            fallback_sessions=sessions,
            heartbeat_seconds=0.05,
            max_loop_lag_seconds=0.25,
            get_workload_state=lambda: (2, False),
        )
        hb_thread.start()
        try:
            await asyncio.sleep(0.18)
            assert hb_thread.is_alive
            assert hb_thread.ticks_succeeded >= 1
            assert hb_thread.lag_exceeded is False
            async with sessions() as db:
                refreshed = await db.get(RunWorkerHeartbeat, worker_id)
                assert refreshed is not None
                assert refreshed.active_runs == 2
                assert refreshed.last_seen_at >= initial_seen

            # 模拟主事件循环死锁（阻塞超过 max_loop_lag_seconds=0.25s），进入 lag_exceeded 后心跳线程必须彻底停止续刷
            time.sleep(0.32)
            assert hb_thread.lag_exceeded is True
            ticks_after_lag = hb_thread.ticks_succeeded
            time.sleep(0.22)
            assert hb_thread.ticks_succeeded == ticks_after_lag
        finally:
            await asyncio.to_thread(hb_thread.stop, timeout=5.0)
            assert not hb_thread.is_alive
    finally:
        await engine.dispose()


@pytest.mark.anyio
async def test_epoch_fencing_abolishes_wall_clock_and_blocks_stale_snapshots(tmp_path: Path) -> None:
    """验证废除墙钟自裁后业务写路径均按单调 lease_token 放行，且旧世代快照被原子围栏回滚。"""
    engine = create_test_sqlite_engine(tmp_path / "epoch-fencing.db")
    sessions = async_sessionmaker(engine, expire_on_commit=False)
    try:
        async with sessions.begin() as db:
            db.add(Admin(id=1, username="u1", password="x", role=UserRole.USER, status=1, is_deleted=0))
            run = await create_run(db, 1, input_text="write book")
            claimed = await claim_run(db, run.id, worker_id="w-alive")
            assert claimed.worker_id == "w-alive"
            assert claimed.lease_epoch == 1
            assert claimed.lease_token is not None and claimed.lease_token.startswith("1:")
            assert claimed.lease_expires_at is None
            old_token = claimed.lease_token
            old_attempt = attempt_from_run(claimed)
            run_id = claimed.id
            thread_id = claimed.thread_id

        # 即使人为写入过期墙钟时间戳，所有业务写路径与 BatchLeaseManager 仍绝不墙钟自裁
        past = shanghai_now(naive=True) - timedelta(minutes=10)
        async with sessions.begin() as db:
            await db.execute(update(AgentRun).where(AgentRun.id == run_id).values(lease_expires_at=past))

        async with sessions.begin() as db:
            await record_run_usage(db, run_id, old_attempt, model_calls_delta=1, total_tokens_delta=100)
            assert await set_run_execution_phase(db, run_id, old_attempt, RunExecutionPhase.THINKING) is True
            await append_running_events(db, run_id, old_attempt, [RunningEventDraft(event_type=RunEventType.TEXT_DELTA, content="ok")])
            await persist_run_task_list(db, run_id, old_attempt, {"version": 1, "items": [{"id": "1", "title": "ch1", "status": "in_progress"}]})
            assert await peek_run_steering(db, run_id, old_attempt) == []
            tool_ctx = ToolContext(sessions=sessions, run_id=run_id, owner_id=1, lease_token=old_token)
            assert await tool_ctx.check_active(db, enabled=lambda _r: True) is not None
            snap = await save_step_snapshot(
                db,
                thread_id=thread_id,
                run_id=run_id,
                owner_id=1,
                node_name="model",
                step_index=1,
                state=HarnessState(messages=[ModelRequest(parts=[UserPromptPart(content="hello")])]),
                lease_token=old_token,
            )
            assert snap.id

        # BatchLeaseManager 绝不因 lease_expires_at 过期对本地存活任务自杀
        task = asyncio.create_task(asyncio.sleep(30))
        mgr = BatchLeaseManager(sessions, cancel_poll_seconds=5.0)
        mgr.register(run_id=run_id, lease_token=old_token, owner_id=1, model_id=None, agent_id=None, task=task, lease_epoch=1)
        try:
            alive, cancelled = await mgr.tick()
            assert alive == {run_id}
            assert cancelled == set()
            assert not task.cancelled()

            # 单次 cancel_signaled 防二次 task.cancel()
            assert mgr.cancel_run(run_id) is True
            assert mgr.cancel_run(run_id) is False
        finally:
            task.cancel()
            await asyncio.gather(task, return_exceptions=True)

        # 模拟故障转移递增世代并签发新 lease_token 后，旧世代迟到快照写入必须被原子拒绝并回滚分块
        async with sessions.begin() as db:
            await db.execute(
                update(AgentRun)
                .where(AgentRun.id == run_id)
                .values(lease_epoch=2, lease_token="2:new-epoch-token", worker_id="w-new")
            )

        async with sessions() as db:
            before_snaps = await db.scalar(select(func.count()).select_from(RunStepSnapshot).where(RunStepSnapshot.run_id == run_id))
            before_chunks = await db.scalar(select(func.count()).select_from(ThreadMessageChunk).where(ThreadMessageChunk.thread_id == thread_id))

        with pytest.raises(RunConflictError):
            async with sessions.begin() as db:
                await save_step_snapshot(
                    db,
                    thread_id=thread_id,
                    run_id=run_id,
                    owner_id=1,
                    node_name="action",
                    step_index=2,
                    state=HarnessState(
                        messages=[
                            ModelRequest(parts=[UserPromptPart(content="hello")]),
                            ModelResponse(parts=[TextPart(content="stale split-brain write")]),
                        ]
                    ),
                    lease_token=old_token,
                )

        async with sessions() as db:
            after_snaps = await db.scalar(select(func.count()).select_from(RunStepSnapshot).where(RunStepSnapshot.run_id == run_id))
            after_chunks = await db.scalar(select(func.count()).select_from(ThreadMessageChunk).where(ThreadMessageChunk.thread_id == thread_id))
            assert after_snaps == before_snaps
            assert after_chunks == before_chunks

        # 新世代令牌可正常收尾完成
        async with sessions.begin() as db:
            fresh = await db.get(AgentRun, run_id)
            assert fresh is not None
            done = await complete_run(db, run_id, attempt_from_run(fresh), final_text="新一代顺利完成")
            assert done.state == RunState.COMPLETED
    finally:
        await engine.dispose()


@pytest.mark.anyio
async def test_alive_worker_protected_and_dead_worker_checkpoint_failover_with_tool_healing(tmp_path: Path) -> None:
    """验证存活 Worker 长任务绝不被回收；失联 Worker 触发递增 epoch 回退 QUEUED 并按工具副作用安全续跑，超限才判 lease_expired。"""
    engine = create_test_sqlite_engine(tmp_path / "failover.db")
    sessions = async_sessionmaker(engine, expire_on_commit=False)
    try:
        async with sessions.begin() as db:
            db.add(Admin(id=1, username="u1", password="x", role=UserRole.USER, status=1, is_deleted=0))
            await register_worker(db, "w-alive", max_concurrency=4)
            await register_worker(db, "w-dead-write", max_concurrency=4)
            await register_worker(db, "w-dead-read", max_concurrency=4)

            r_alive = await create_run(db, 1, input_text="long running task")
            c_alive = await claim_run(db, r_alive.id, worker_id="w-alive")
            # 人为把 heartbeat_at 设为很久以前，只要 Worker 仍存活就绝不能误杀
            await db.execute(
                update(AgentRun).where(AgentRun.id == c_alive.id).values(heartbeat_at=shanghai_now(naive=True) - timedelta(minutes=15))
            )

            # 1) 模拟 w-dead-write 在写工具半步崩溃
            r_write = await create_run(db, 1, input_text="请写入文件并汇报")
            c_write = await claim_run(db, r_write.id, worker_id="w-dead-write")
            snap_w = await save_step_snapshot(
                db,
                thread_id=c_write.thread_id,
                run_id=c_write.id,
                owner_id=1,
                node_name="model",
                step_index=1,
                state=HarnessState(
                    messages=[
                        ModelRequest(parts=[UserPromptPart(content="请写入文件并汇报")]),
                        ModelResponse(parts=[ToolCallPart("write_note", {"path": "a.md"}, "tc-write-1")]),
                    ],
                    cursor=StepCursor(
                        version=STEP_CURSOR_VERSION,
                        phase=CursorPhase.TOOL_PLANNED,
                        pending_tool_calls=[{"call_id": "tc-write-1", "name": "write_note", "args": {"path": "a.md"}, "unsafe_write": True}],
                    ).to_dict(),
                ),
                lease_token=c_write.lease_token,
            )
            await db.execute(update(AgentRun).where(AgentRun.id == c_write.id).values(checkpoint_id=snap_w.id))

            # 2) 模拟 w-dead-read 在只读工具半步崩溃
            r_read = await create_run(db, 1, input_text="请查询目录并汇报")
            c_read = await claim_run(db, r_read.id, worker_id="w-dead-read")
            snap_r = await save_step_snapshot(
                db,
                thread_id=c_read.thread_id,
                run_id=c_read.id,
                owner_id=1,
                node_name="model",
                step_index=1,
                state=HarnessState(
                    messages=[
                        ModelRequest(parts=[UserPromptPart(content="请查询目录并汇报")]),
                        ModelResponse(parts=[ToolCallPart("read_note", {"path": "a.md"}, "tc-read-1")]),
                    ],
                    cursor=StepCursor(
                        version=STEP_CURSOR_VERSION,
                        phase=CursorPhase.TOOL_PLANNED,
                        pending_tool_calls=[{"call_id": "tc-read-1", "name": "read_note", "args": {"path": "a.md"}, "unsafe_write": False}],
                    ).to_dict(),
                ),
                lease_token=c_read.lease_token,
            )
            await db.execute(update(AgentRun).where(AgentRun.id == c_read.id).values(checkpoint_id=snap_r.id))

            # 3) 模拟 CANCEL_REQUESTED 宽限超期 -> 必须落 CANCELLED (cancel_timeout)，绝非 lease_expired
            r_cancel = await create_run(db, 1, input_text="cancel grace")
            c_cancel = await claim_run(db, r_cancel.id, worker_id="w-alive")
            await request_cancel(db, c_cancel.id, 1)
            await db.execute(
                update(AgentRun)
                .where(AgentRun.id == c_cancel.id)
                .values(cancel_deadline_at=shanghai_now(naive=True) - timedelta(seconds=5))
            )

            # 4) 模拟已耗尽恢复次数的崩溃运行 -> 落 FAILED (lease_expired)
            r_exhausted = await create_run(db, 1, input_text="exhausted failover")
            c_exhausted = await claim_run(db, r_exhausted.id, worker_id="w-dead-write")
            await db.execute(update(AgentRun).where(AgentRun.id == c_exhausted.id).values(recovery_attempt=3))

            # 让 w-dead-write 退出、w-dead-read 心跳超期
            await stop_worker(db, "w-dead-write")
            await db.execute(
                update(RunWorkerHeartbeat)
                .where(RunWorkerHeartbeat.id == "w-dead-read")
                .values(last_seen_at=shanghai_now(naive=True) - timedelta(seconds=120))
            )

        completed, recovered = await reconcile_and_recover_expired_runs(sessions, stale_seconds=45, max_recovery_attempts=3)
        assert completed == 0
        assert recovered == 4

        async with sessions() as db:
            alive_row = await db.get(AgentRun, c_alive.id)
            assert alive_row is not None and alive_row.state == RunState.RUNNING and alive_row.lease_epoch == 1

            cancel_row = await db.get(AgentRun, c_cancel.id)
            assert cancel_row is not None
            assert cancel_row.state == RunState.CANCELLED
            assert cancel_row.failure_code == "cancel_timeout"
            assert cancel_row.lease_epoch == 2

            exhausted_row = await db.get(AgentRun, c_exhausted.id)
            assert exhausted_row is not None
            assert exhausted_row.state == RunState.FAILED
            assert exhausted_row.failure_code == "lease_expired"
            assert exhausted_row.lease_epoch == 2

            write_row = await db.get(AgentRun, c_write.id)
            assert write_row is not None
            assert write_row.state == RunState.QUEUED
            assert write_row.recovery_attempt == 1
            assert write_row.lease_epoch == 2
            assert write_row.active_thread_id == c_write.thread_id
            assert write_row.checkpoint_id == snap_w.id
            evs = list((await db.scalars(select(AgentRunEvent).where(AgentRunEvent.run_id == c_write.id).order_by(AgentRunEvent.sequence))).all())
            assert evs[-1].state == RunState.QUEUED
            assert isinstance(evs[-1].details, dict) and evs[-1].details.get("requeue_reason") == "worker_failover"

            read_row = await db.get(AgentRun, c_read.id)
            assert read_row is not None and read_row.state == RunState.QUEUED and read_row.recovery_attempt == 1

        # 健康 Worker 续跑写工具半步：应注入标准化故障转移恢复回执 ToolReturnPart
        async def _write_note(path: str = "") -> str:
            return f"wrote {path}"

        async def _read_note(path: str = "") -> str:
            return f"read {path}"

        write_tool = make_test_tool("write_note", _write_note, effect=ToolEffect.WRITE, recovery=RecoveryPolicy.MANUAL)
        read_tool = make_test_tool("read_note", _read_note, effect=ToolEffect.READ, recovery=RecoveryPolicy.SAFE)

        async def resolve_mixed_tools(_db, _run):
            return resolved_toolset([write_tool, read_tool])

        write_model = ScriptedChatModel(responses=[ai_text("已核实状态并完成写入任务")])
        resumed_write = await execute_text_run(sessions, c_write.id, write_model, resolve_tools=resolve_mixed_tools)
        assert resumed_write.state == RunState.COMPLETED
        write_seen = write_model.seen_messages[0]
        returns = extract_tool_returns(write_seen)
        assert len(returns) == 1
        assert returns[0].tool_call_id == "tc-write-1"
        assert "系统故障转移恢复回执" in str(returns[0].content)

        # 健康 Worker 续跑只读工具半步：按 Stage 2D 安全读策略经授权复核后自动重试并回填 ToolReturnPart
        read_model = ScriptedChatModel(responses=[ai_text("已重新查询并完成汇报")])
        resumed_read = await execute_text_run(sessions, c_read.id, read_model, resolve_tools=resolve_mixed_tools)
        assert resumed_read.state == RunState.COMPLETED
        read_seen = read_model.seen_messages[0]
        read_returns = extract_tool_returns(read_seen)
        assert len(read_returns) == 1
        assert read_returns[0].tool_call_id == "tc-read-1"
        assert str(read_returns[0].content) == "read a.md"
    finally:
        await engine.dispose()


@pytest.mark.anyio
async def test_session_supervision_cancel_hook_and_flush_signals_tenant_safety(tmp_path: Path) -> None:
    """验证顶层会话运行（含已终态）取消回调 SessionSupervisionCancelHook，子代理取消不误杀整树，且无租户上下文下刷信号不抛错。"""
    engine = create_test_sqlite_engine(tmp_path / "cancel-hook.db")
    sessions = async_sessionmaker(engine, expire_on_commit=False)
    hook_calls: list[tuple[str, int, str | None]] = []

    async def _fake_hook(_db, session_id: str, *, actor_id: int, trigger_run_id: str | None = None) -> None:
        hook_calls.append((session_id, actor_id, trigger_run_id))

    register_session_supervision_cancel_hook("test_ws2_hook", _fake_hook)
    try:
        async with sessions.begin() as db:
            db.add(Admin(id=1, username="u1", password="x", role=UserRole.USER, status=1, is_deleted=0))
            db.add(AgentSession(id="sess-1", owner_id=1, thread_id="thread-1", title="cancel test"))
            await db.flush()
            main_run = await create_run(
                db,
                1,
                session_id="sess-1",
                thread_id="thread-1",
                agent_system_prompt="sys",
                agent_max_output_tokens=1024,
                input_text="hi",
            )
            claimed_main = await claim_run(db, main_run.id, worker_id="w-1")
            await complete_run(db, claimed_main.id, attempt_from_run(claimed_main), final_text="done")

            child_run = await create_run(
                db,
                1,
                session_id="sess-1",
                parent_run_id=main_run.id,
                input_text="child task",
            )

        # 对已终态的顶层主运行调用 request_cancel 仍必须触发会话监督树取消钩子
        async with sessions.begin() as db:
            await request_cancel(db, main_run.id, 1)
        assert hook_calls == [("sess-1", 1, main_run.id)]

        # 对单个子代理调用 request_cancel 不触发整树钩子，仅取消该子代理
        async with sessions.begin() as db:
            cancelled_child = await request_cancel(db, child_run.id, 1)
            assert cancelled_child.state == RunState.CANCELLED
        assert len(hook_calls) == 1

        # 无租户作用域上下文调用 flush_post_commit_signals 应自动兜底不抛 TenantScopeRequiredError
        with unset_tenant_scope():
            await flush_post_commit_signals(
                sessions,
                PostCommitSignals(notifications={main_run.id: True}),
                redis_enabled=False,
            )
    finally:
        unregister_session_supervision_cancel_hook("test_ws2_hook")
        await engine.dispose()


@pytest.mark.anyio
async def test_worker_wakeup_subscription_reconnects_after_startup_failure_and_backfills_cancels(monkeypatch) -> None:
    """验证拼图 A：Redis 启动超时后后台读协程不放弃、自动重连并幂等回扫最近 60s 的 cancel 指令。"""
    now_ms = int(time.time() * 1000)
    stale_ms = now_ms - 120_000

    class FlakyRedis:
        def __init__(self) -> None:
            self.xread_calls = 0

        async def xrevrange(self, key: str, max: str, min: str, count: int = 1):
            if key == bus.WORKER_CONTROL_STREAM_KEY:
                return [
                    (f"{now_ms}-0".encode(), {b"action": b"cancel", b"run_id": b"run-recent", b"ts": str(now_ms).encode()}),
                    (f"{stale_ms}-0".encode(), {b"action": b"cancel", b"run_id": b"run-stale", b"ts": str(stale_ms).encode()}),
                ]
            return [(b"10-0", {b"reason": b"init"})]

        async def xread(self, streams: dict, count: int = 32, block: int = 1000):
            self.xread_calls += 1
            if self.xread_calls == 1:
                raise OSError("redis blip")
            if self.xread_calls == 2:
                return [(bus.WORKER_WAKEUP_STREAM_KEY.encode(), [(b"11-0", {b"reason": b"after_reconnect"})])]
            await asyncio.sleep(0.05)
            return []

    flaky = FlakyRedis()
    pool_attempts = 0

    async def fake_pool():
        nonlocal pool_attempts
        pool_attempts += 1
        if pool_attempts == 1:
            raise TimeoutError("startup timeout")
        return flaky

    monkeypatch.setattr(bus, "get_redis_pool", fake_pool)

    cancelled_runs: list[str] = []
    async with bus.WorkerWakeupSubscription(
        redis_enabled=True,
        on_cancel=cancelled_runs.append,
        reconnect_base_seconds=0.02,
        reconnect_max_seconds=0.05,
    ) as sub:
        assert sub._reader_task is not None
        assert await sub.wait(timeout=1.0) is True
        assert "run-recent" in cancelled_runs
        assert "run-stale" not in cancelled_runs
        # 重连二次同步时同一控制流 ID 必须幂等去重，只投递 1 次
        assert cancelled_runs.count("run-recent") == 1


def test_detect_loops_recognizes_json_failed_delegations_and_normalizes_volatile_uuids() -> None:
    """验证 DetectLoops 盲区修复：识别 JSON 失败/熔断/全失败委派返回，并归一化动态 UUID 避免漏检循环。"""
    p_circuit = ToolReturnPart(
        tool_name="delegate_to_agent",
        content=json.dumps({"ok": False, "circuit_open": True, "error": "circuit tripped"}),
        tool_call_id="c1",
    )
    assert is_error_tool_return(p_circuit) is True

    p_all_failed = ToolReturnPart(
        tool_name="delegate_to_agent",
        content=json.dumps(
            {
                "results": [
                    {"run_id": str(uuid4()), "state": "failed", "failure_code": "lease_expired"},
                    {"run_id": str(uuid4()), "state": "cancelled"},
                ]
            }
        ),
        tool_call_id="c2",
    )
    assert is_error_tool_return(p_all_failed) is True

    p_partial_ok = ToolReturnPart(
        tool_name="delegate_to_agent",
        content=json.dumps({"results": [{"run_id": str(uuid4()), "state": "completed"}]}),
        tool_call_id="c3",
    )
    assert is_error_tool_return(p_partial_ok) is False

    payload_1 = json.dumps(
        {
            "run_id": "550e8400-e29b-41d4-a716-446655440001",
            "key": "sub:abcdef0123456789",
            "error": "lease_expired",
        }
    )
    payload_2 = json.dumps(
        {
            "run_id": "999e8400-e29b-41d4-a716-446655449999",
            "key": "sub:9999999999999999",
            "error": "lease_expired",
        }
    )
    assert stable_digest(payload_1) == stable_digest(payload_2)
    assert normalize_error_signature("delegate_to_agent", payload_1) == normalize_error_signature(
        "delegate_to_agent", payload_2
    )


@pytest.mark.anyio
async def test_worker_heartbeat_thread_measures_real_ping_rtt_without_idle_false_warning(tmp_path: Path) -> None:
    """验证独立心跳线程按真实 ping->pong RTT 度量滞后：空闲健康时 < 1s 且无虚警，主循环阻塞时准确上报 lag_exceeded。"""
    from loguru import logger

    engine = create_test_sqlite_engine(tmp_path / "hb-rtt.db")
    sessions = async_sessionmaker(engine, expire_on_commit=False)
    warnings: list[str] = []
    sink_id = logger.add(lambda msg: warnings.append(msg.record["message"]), level="WARNING")
    try:
        async with sessions.begin() as db:
            await register_worker(db, "worker-rtt-1", max_concurrency=4)

        main_loop = asyncio.get_running_loop()
        hb = WorkerHeartbeatThread(
            worker_id="worker-rtt-1",
            main_loop=main_loop,
            control_sessionmaker_factory=lambda: None,
            fallback_sessions=sessions,
            heartbeat_seconds=0.05,
            max_loop_lag_seconds=0.2,
            get_workload_state=lambda: (0, False),
        )
        hb.start()
        try:
            await asyncio.sleep(0.22)
            assert hb.ticks_succeeded >= 2
            assert hb.last_lag_seconds < 0.05
            assert hb.lag_exceeded is False
            assert not any("主事件循环出现高延迟" in text for text in warnings)
        finally:
            hb.stop(timeout=2.0)

        # 模拟主事件循环卡死（call_soon_threadsafe 不执行 pong 回调）-> 超过 max_loop_lag_seconds 后准确置 lag_exceeded=True
        class _FrozenLoop:
            def call_soon_threadsafe(self, *_args, **_kwargs) -> None:
                return None

        db_url = engine.url.render_as_string(hide_password=False)
        frozen_hb = WorkerHeartbeatThread(
            worker_id="worker-rtt-frozen",
            main_loop=_FrozenLoop(),  # type: ignore[arg-type]
            control_sessionmaker_factory=lambda: create_control_plane_sessionmaker(pool_timeout=2.0, database_url=db_url),
            fallback_sessions=sessions,
            heartbeat_seconds=0.04,
            max_loop_lag_seconds=0.08,
            get_workload_state=lambda: (0, False),
        )
        frozen_hb.start()
        try:
            await asyncio.sleep(0.22)
            assert frozen_hb.lag_exceeded is True
            assert frozen_hb.last_lag_seconds >= 0.08
        finally:
            frozen_hb.stop(timeout=2.0)
    finally:
        logger.remove(sink_id)
        await engine.dispose()
