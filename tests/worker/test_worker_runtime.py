# -*- coding: utf-8 -*-
"""验证独立 Worker 日志轮转与标准流输出。"""

import os
import pytest
import signal
import subprocess
import sys
from pathlib import Path


# ── test_worker_logging ──

@pytest.mark.parametrize("preexisting", [False, True])
@pytest.mark.slow
def test_worker_output_keeps_latest_logs_within_limit(tmp_path: Path, preexisting: bool) -> None:
    """持续输出或已有超限日志时都清理头部，并保留标准流及子进程的最新输出。"""
    log_path = tmp_path / "logs" / "worker.log"
    limit = 16 * 1024
    if preexisting:
        log_path.parent.mkdir()
        log_path.write_bytes(b"old-start\n" + b"old-entry\n" * limit)
    environment = os.environ.copy()
    environment.update(
        {
            "WORKER_LOG_FILE": str(log_path),
            "WORKER_LOG_MAX_BYTES": str(limit),
        },
    )
    script = """
import os
import subprocess
import sys
from app.worker import configure_worker_logging

configure_worker_logging()
print('old-start', flush=True)
for index in range(500):
    print(f'{index:04d} ' + '测试日志' * 16, flush=True)
os.write(1, b'latest-stdout\\n')
os.write(2, b'latest-stderr\\n')
subprocess.run([sys.executable, '-c', "print('latest-child', flush=True)"], check=True)
print('latest-end', flush=True)
"""
    completed = subprocess.run([sys.executable, "-c", script], env=environment, capture_output=True, timeout=30)
    assert completed.returncode == 0, completed.stderr.decode(errors="replace")
    content = log_path.read_bytes()
    assert 0 < len(content) <= limit
    assert b"old-start" not in content
    assert "测试日志" in content.decode("utf-8")
    for marker in (b"latest-stdout\n", b"latest-stderr\n", b"latest-child\n", b"latest-end\n"):
        assert marker in content
    assert list(log_path.parent.iterdir()) == [log_path]


@pytest.mark.parametrize("stop_signal", [signal.SIGINT, signal.SIGTERM])
@pytest.mark.slow
def test_worker_logging_drains_on_shutdown_signal(tmp_path: Path, stop_signal: int) -> None:
    """开发启动器发送退出信号时，异常展开与退出前的日志也应完整落盘。"""
    log_path = tmp_path / "worker.log"
    environment = os.environ.copy()
    environment["WORKER_LOG_FILE"] = str(log_path)
    script = """
import os
import sys
from app.worker import configure_worker_logging

configure_worker_logging()
try:
    os.kill(os.getpid(), int(sys.argv[1]))
finally:
    print('latest-shutdown', flush=True)
"""
    completed = subprocess.run([sys.executable, "-c", script, str(stop_signal)], env=environment, capture_output=True, timeout=30)
    assert completed.returncode != 0
    assert b"latest-shutdown\n" in log_path.read_bytes()


@pytest.mark.slow
def test_existing_oversized_worker_log_is_trimmed_at_startup(tmp_path: Path) -> None:
    """即使启动后没有新日志，也要立即收缩已有超限文件并保留原文件标识。"""
    log_path = tmp_path / "worker.log"
    log_path.write_bytes(b"old-start\n" + b"old-entry\n" * 4096 + b"latest-existing\n")
    inode = log_path.stat().st_ino
    environment = os.environ.copy()
    environment.update(
        {
            "WORKER_LOG_FILE": str(log_path),
            "WORKER_LOG_MAX_BYTES": "4096",
        },
    )
    subprocess.run(
        [sys.executable, "-c", "from app.worker import configure_worker_logging; configure_worker_logging()"],
        env=environment,
        capture_output=True,
        check=True,
        timeout=30,
    )
    assert log_path.stat().st_ino == inode
    assert log_path.stat().st_size <= 4096
    content = log_path.read_bytes()
    assert b"old-start" not in content
    assert content.endswith(b"latest-existing\n")


@pytest.mark.slow
def test_default_worker_log_limit_handles_a_long_unicode_line(tmp_path: Path) -> None:
    """实际输出超过 50 MiB 的无换行中文内容，验证默认容量及末尾日志保留。"""
    log_path = tmp_path / "worker.log"
    environment = os.environ.copy()
    environment["WORKER_LOG_FILE"] = str(log_path)
    environment.pop("WORKER_LOG_MAX_BYTES", None)
    script = """
import os
from app.worker import configure_worker_logging

configure_worker_logging()
content = ('长日志' * 4096).encode()
for _ in range(1600):
    remaining = memoryview(content)
    while remaining:
        remaining = remaining[os.write(1, remaining):]
os.write(2, b'\\nlatest-long-line\\n')
"""
    subprocess.run([sys.executable, "-c", script], env=environment, capture_output=True, check=True, timeout=30)
    assert 45 * 1024 * 1024 <= log_path.stat().st_size <= 50 * 1024 * 1024
    with log_path.open("rb") as stream:
        assert stream.read(30).decode("utf-8")
        stream.seek(-64, os.SEEK_END)
        assert b"latest-long-line" in stream.read()


@pytest.mark.slow
def test_container_worker_keeps_standard_streams_and_child_output(tmp_path: Path) -> None:
    """容器模式向 Docker 保留标准流和子进程输出，退出时不创建本机日志文件。"""
    log_path = tmp_path / "worker.log"
    environment = os.environ.copy()
    environment.update(
        {
            "WORKER_LOG_FILE": str(log_path),
            "WORKER_LOG_STDOUT": "true",
        },
    )
    script = """
import os
import signal
import subprocess
import sys
from app.worker import configure_worker_logging

configure_worker_logging()
print('container-stdout', flush=True)
print('container-stderr', file=sys.stderr, flush=True)
subprocess.run([sys.executable, '-c', "print('container-child', flush=True)"], check=True)
try:
    os.kill(os.getpid(), signal.SIGTERM)
finally:
    print('container-shutdown', flush=True)
"""
    completed = subprocess.run([sys.executable, "-c", script], env=environment, capture_output=True, timeout=30)
    assert completed.returncode == 128 + signal.SIGTERM
    assert b"container-stdout" in completed.stdout
    assert b"container-child" in completed.stdout
    assert b"container-shutdown" in completed.stdout
    assert b"container-stderr" in completed.stderr
    assert not log_path.exists()


def test_worker_wakeup_subscription_wakes_without_idle_sleep() -> None:
    """验证 WorkerWakeupSubscription 在收到 notify_worker_wakeup 后立即唤醒，无需等待完整 idle_seconds。"""
    import asyncio
    import time
    from app.services.runs.streaming.bus import WorkerWakeupSubscription, notify_worker_wakeup

    async def scenario() -> None:
        async with WorkerWakeupSubscription(redis_enabled=False) as sub:
            async def pulse() -> None:
                await asyncio.sleep(0.02)
                await notify_worker_wakeup(redis_enabled=False)

            sender = asyncio.create_task(pulse())
            started = time.monotonic()
            await sub.wait(timeout=5.0)
            elapsed = time.monotonic() - started
            await sender
            assert elapsed < 0.5

    asyncio.run(scenario())


def test_drain_run_notifications_only_wakes_worker_on_claimable_events(tmp_path: Path) -> None:
    """验证普通流事件通知不会触发唤醒风暴，仅新排队/中断可恢复等信号按需唤醒 Worker。"""
    import asyncio
    from sqlalchemy.ext.asyncio import async_sessionmaker, create_async_engine
    from app.models.base import CustomBaseModel
    from app.services.runs.lifecycle import drain_run_notifications, queue_run_notification, queue_worker_wakeup
    from app.services.runs.streaming.bus import WorkerWakeupSubscription

    async def scenario() -> None:
        engine = create_async_engine(f"sqlite+aiosqlite:///{tmp_path / 'wakeup-filter.db'}")
        sessions = async_sessionmaker(engine, expire_on_commit=False)
        async with engine.begin() as conn:
            await conn.run_sync(CustomBaseModel.metadata.create_all)
        try:
            async with WorkerWakeupSubscription(redis_enabled=False) as sub:
                # 1. 仅有普通 run 通知（如流事件/取消/状态变更）-> 不得发出 Worker 唤醒信号
                async with sessions() as db:
                    queue_run_notification(db, "run-stream-only")
                    await drain_run_notifications(db, redis_enabled=False)
                assert await sub.wait(timeout=0.05) is False

                # 2. 显式标记中断可恢复 / 新排队 -> 立即唤醒一次
                async with sessions() as db:
                    queue_run_notification(db, "run-resumable")
                    queue_worker_wakeup(db, "delegation_resolved")
                    await drain_run_notifications(db, redis_enabled=False)
                assert await sub.wait(timeout=0.5) is True
        finally:
            await engine.dispose()

    asyncio.run(scenario())


def test_worker_wakeup_subscription_single_redis_reader_loop(monkeypatch) -> None:
    """验证 Redis 模式下仅启动一条长驻后台 XREAD 协程，每次 wait 不反复新建/取消 XREAD 任务。"""
    import asyncio
    from app.services.runs.streaming import bus

    class FakeAsyncRedis:
        def __init__(self) -> None:
            self.xread_calls = 0
            self.trigger = asyncio.Event()
            self.delivered = False

        async def xrevrange(self, key: str, max: str, min: str, count: int = 1):
            return [(b"1-0", {b"reason": b"init"})]

        async def xread(self, streams: dict[str, str], count: int = 16, block: int = 1000):
            self.xread_calls += 1
            if not self.delivered:
                try:
                    await asyncio.wait_for(self.trigger.wait(), timeout=block / 1000.0)
                except TimeoutError:
                    return []
                self.delivered = True
                return [(bus.WORKER_WAKEUP_STREAM_KEY.encode(), [(b"2-0", {b"reason": b"subagent_queued"})])]
            await asyncio.sleep(0.05)
            return []

    fake_redis = FakeAsyncRedis()

    async def fake_pool():
        return fake_redis

    monkeypatch.setattr(bus, "get_redis_pool", fake_pool)

    async def scenario() -> None:
        async with bus.WorkerWakeupSubscription(redis_enabled=True) as sub:
            await asyncio.sleep(0.02)
            assert sub._reader_task is not None
            initial_task = sub._reader_task
            # 连续空等 3 次都不触发新的 xread 或新建 reader task
            for _ in range(3):
                assert await sub.wait(timeout=0.01) is False
            assert sub._reader_task is initial_task
            assert fake_redis.xread_calls == 1

            # 远端 Redis 流收到唤醒条目后，wait 立即返回 True
            fake_redis.trigger.set()
            assert await sub.wait(timeout=1.0) is True
        assert sub._reader_task is None

    asyncio.run(scenario())


# ── Worker 运行时内核单测（公平队列、批量续租/实时取消、分布式选主、补偿钩子、优雅排空） ──


@pytest.mark.anyio
async def test_database_run_queue_fair_scheduling_and_atomic_claim(tmp_path: Path) -> None:
    """验证主运行优先于子代理、同层按租户/父运行轮转公平选槽，且原子认领零重复。"""
    from datetime import timedelta
    from sqlalchemy.ext.asyncio import async_sessionmaker, create_async_engine
    from app.core.enums.run import RunState
    from app.models.base import CustomBaseModel, shanghai_now
    from app.services.runs.lifecycle import create_run
    from app.services.worker.queue import DatabaseRunQueue

    engine = create_async_engine(f"sqlite+aiosqlite:///{tmp_path / 'fair-queue.db'}")
    sessions = async_sessionmaker(engine, expire_on_commit=False)
    async with engine.begin() as conn:
        await conn.run_sync(CustomBaseModel.metadata.create_all)
    try:
        base = shanghai_now(naive=True)
        async with sessions.begin() as db:
            # 先排 3 个同父子代理，再排 2 个不同用户的主运行
            p_run = await create_run(db, 1, input_text="parent")
            p_run.state = RunState.INTERRUPTED
            s1 = await create_run(db, 1, parent_run_id=p_run.id, input_text="s1")
            s2 = await create_run(db, 1, parent_run_id=p_run.id, input_text="s2")
            s3 = await create_run(db, 1, parent_run_id=p_run.id, input_text="s3")
            u1_a = await create_run(db, 1, input_text="u1-a")
            u1_b = await create_run(db, 1, input_text="u1-b")
            u2_a = await create_run(db, 2, input_text="u2-a")
            s1.create_time = base + timedelta(seconds=1)
            s2.create_time = base + timedelta(seconds=2)
            s3.create_time = base + timedelta(seconds=3)
            u1_a.create_time = base + timedelta(seconds=4)
            u1_b.create_time = base + timedelta(seconds=5)
            u2_a.create_time = base + timedelta(seconds=6)

        queue = DatabaseRunQueue(sessions, max_parallel_subagents=2)
        # 主运行优先，且按 owner 轮转：u1_a, u2_a -> u1_b, s1，互不重复且分配独立租约令牌
        b1 = await queue.claim_batch(2, include_approved=False)
        b2 = await queue.claim_batch(2, include_approved=False)
        assert [item.run.id for item in b1] == [u1_a.id, u2_a.id]
        assert [item.run.id for item in b2] == [u1_b.id, s1.id]
        all_claimed = [*b1, *b2]
        assert all(item.run.state == RunState.RUNNING and item.run.lease_token for item in all_claimed)
        assert len({item.run.lease_token for item in all_claimed}) == 4
    finally:
        await engine.dispose()


@pytest.mark.anyio
async def test_batch_lease_manager_renews_without_version_bump_and_cancels_realtime(tmp_path: Path) -> None:
    """验证 BatchLeaseManager 单 SQL 批量续租不推进 version，且控制流取消信号亚秒级中断任务。"""
    import asyncio
    import time
    from sqlalchemy.ext.asyncio import async_sessionmaker, create_async_engine
    from app.core.enums.common import UserRole
    from app.models.auth import Admin
    from app.models.base import CustomBaseModel
    from app.models.run import AgentRun
    from app.services.runs.lifecycle import claim_run, create_run, drain_run_notifications, request_cancel
    from app.services.runs.streaming.bus import WorkerWakeupSubscription
    from app.services.auth.tenants import enroll_tenant_member, ensure_default_tenant
    from app.services.worker.lease import BatchLeaseManager

    engine = create_async_engine(f"sqlite+aiosqlite:///{tmp_path / 'batch-lease.db'}")
    sessions = async_sessionmaker(engine, expire_on_commit=False)
    async with engine.begin() as conn:
        await conn.run_sync(CustomBaseModel.metadata.create_all)
    try:
        async with sessions.begin() as db:
            tenant, root_org = await ensure_default_tenant(db)
            db.add(Admin(id=1, username="u1", password="x", role=UserRole.USER, status=1, is_deleted=0))
            await db.flush()
            await enroll_tenant_member(db, tenant_id=tenant.id, user_id=1, primary_org_unit_id=root_org.id)
            r1 = await create_run(db, 1, input_text="run-1")
            r2 = await create_run(db, 1, input_text="run-2")
            c1 = await claim_run(db, r1.id, lease_seconds=30)
            c2 = await claim_run(db, r2.id, lease_seconds=30)
            v1_before, v2_before = c1.version, c2.version

        cancelled_1 = asyncio.Event()

        async def sleeper(ev: asyncio.Event | None = None) -> None:
            try:
                await asyncio.sleep(30)
            except asyncio.CancelledError:
                if ev is not None:
                    ev.set()
                raise

        t1 = asyncio.create_task(sleeper(cancelled_1))
        t2 = asyncio.create_task(sleeper())
        mgr = BatchLeaseManager(sessions, lease_seconds=30, renew_seconds=10.0, access_check_seconds=10.0)
        mgr.register(run_id=c1.id, lease_token=c1.lease_token, owner_id=1, model_id=None, agent_id=None, task=t1)
        mgr.register(run_id=c2.id, lease_token=c2.lease_token, owner_id=1, model_id=None, agent_id=None, task=t2)
        try:
            renewed, cancelled = await mgr.tick(force_access_check=True)
            assert renewed == {c1.id, c2.id}
            assert cancelled == set()
            # 确认续租未递增业务 version
            async with sessions() as db:
                assert (await db.get(AgentRun, c1.id)).version == v1_before
                assert (await db.get(AgentRun, c2.id)).version == v2_before

            # 订阅控制流并触发 request_cancel 提交后排空信号 -> 亚秒级取消 t1
            async with WorkerWakeupSubscription(redis_enabled=False, on_cancel=mgr.cancel_run):
                started = time.monotonic()
                async with sessions() as db:
                    await request_cancel(db, c1.id, 1)
                    await db.commit()
                    await drain_run_notifications(db, redis_enabled=False)
                await asyncio.wait_for(cancelled_1.wait(), timeout=0.5)
                assert time.monotonic() - started < 0.5
        finally:
            t1.cancel()
            t2.cancel()
            await asyncio.gather(t1, t2, return_exceptions=True)
    finally:
        await engine.dispose()


@pytest.mark.anyio
async def test_distributed_lease_and_maintenance_singleton(tmp_path: Path) -> None:
    """验证 DistributedLease 互斥抢占、停机主动交棒，以及 MaintenanceScheduler 集群 Leader 单例与故障接管。"""
    import asyncio
    from sqlalchemy.ext.asyncio import async_sessionmaker, create_async_engine
    from app.models.base import CustomBaseModel
    from app.services.worker.maintenance import (
        MaintenanceScheduler,
        MaintenanceTask,
        release_all_leases,
        try_acquire_or_renew_lease,
    )

    engine = create_async_engine(f"sqlite+aiosqlite:///{tmp_path / 'dist-lease.db'}")
    sessions = async_sessionmaker(engine, expire_on_commit=False)
    async with engine.begin() as conn:
        await conn.run_sync(CustomBaseModel.metadata.create_all)
    try:
        assert await try_acquire_or_renew_lease(sessions, "maint:leader", "w1", ttl_seconds=30) is True
        assert await try_acquire_or_renew_lease(sessions, "maint:leader", "w2", ttl_seconds=30) is False
        assert await try_acquire_or_renew_lease(sessions, "maint:leader", "w1", ttl_seconds=30) is True
        assert await release_all_leases(sessions, "w1") == 1
        assert await try_acquire_or_renew_lease(sessions, "maint:leader", "w2", ttl_seconds=30) is True
        assert await release_all_leases(sessions, "w2") == 1

        calls: list[str] = []

        async def _hit(tag: str) -> None:
            calls.append(tag)

        s1 = MaintenanceScheduler(
            sessions,
            worker_id="w1",
            tasks=[
                MaintenanceTask(
                    name="singleton",
                    scope="cluster",
                    interval_seconds=10.0,
                    timeout_seconds=5.0,
                    handler=lambda: _hit("w1"),
                    run_on_start=True,
                )
            ],
            lease_ttl_seconds=30,
            leader_renew_seconds=0.05,
        )
        s2 = MaintenanceScheduler(
            sessions,
            worker_id="w2",
            tasks=[
                MaintenanceTask(
                    name="singleton",
                    scope="cluster",
                    interval_seconds=0.05,
                    timeout_seconds=5.0,
                    handler=lambda: _hit("w2"),
                    run_on_start=True,
                )
            ],
            lease_ttl_seconds=30,
            leader_renew_seconds=0.05,
        )
        s1.start()
        await asyncio.sleep(0.1)
        s2.start()
        await asyncio.sleep(0.15)
        assert s1.is_leader is True
        assert s2.is_leader is False
        assert calls == ["w1"]

        # s1 优雅停机释放 Leader 租约后，s2 应快速接管成为新 Leader 并执行集群任务
        await s1.stop()
        await asyncio.sleep(0.2)
        assert s2.is_leader is True
        assert "w2" in calls
        await s2.stop()
    finally:
        await engine.dispose()


@pytest.mark.anyio
async def test_reconcile_expired_tool_bound_run_and_promote_artifacts(tmp_path: Path) -> None:
    """验证绑定工具但无未完成调用的过期已完成 Run 能被单库步骤快照补偿并触发产物晋升钩子。"""
    from datetime import timedelta
    from uuid import uuid4
    from pydantic_ai.messages import ModelMessagesTypeAdapter, ModelResponse, TextPart
    from sqlalchemy.ext.asyncio import async_sessionmaker, create_async_engine
    from app.core.enums.artifact import ArtifactOrigin, ArtifactState
    from app.core.enums.common import UserRole
    from app.core.enums.run import RunState
    from app.models.artifact import Artifact
    from app.models.auth import Admin
    from app.models.base import CustomBaseModel, shanghai_now
    from app.models.run import AgentRun, RunStepSnapshot
    from app.services.artifacts.store import register_artifact_plugins
    from app.services.runs.lifecycle import claim_run, create_run
    from app.services.worker.maintenance import reconcile_and_recover_expired_runs

    register_artifact_plugins()
    engine = create_async_engine(f"sqlite+aiosqlite:///{tmp_path / 'reconcile.db'}")
    sessions = async_sessionmaker(engine, expire_on_commit=False)
    async with engine.begin() as conn:
        await conn.run_sync(CustomBaseModel.metadata.create_all)
    try:
        async with sessions.begin() as db:
            db.add(Admin(id=1, username="u1", password="x", role=UserRole.USER, status=1, is_deleted=0))
            run = await create_run(db, 1, input_text="hi")
            claimed = await claim_run(db, run.id, lease_seconds=10)
            claimed.lease_expires_at = shanghai_now(naive=True) - timedelta(seconds=5)
            art_id = str(uuid4())
            db.add(
                Artifact(
                    id=art_id,
                    owner_id=1,
                    run_id=run.id,
                    source=ArtifactOrigin.GENERATED,
                    state=ArtifactState.PENDING,
                    filename="report.txt",
                    media_type="text/plain",
                    byte_size=5,
                    sha256="a" * 64,
                    storage_key="k1",
                )
            )
            db.add(
                RunStepSnapshot(
                    id=str(uuid4()),
                    thread_id=run.thread_id,
                    run_id=run.id,
                    owner_id=1,
                    node_name="completed",
                    step_index=1,
                    messages_json=ModelMessagesTypeAdapter.dump_json(
                        [ModelResponse(parts=[TextPart(content="最终补偿正文")])]
                    ).decode("utf-8"),
                    state_json={},
                    metadata_json={"run_id": run.id, "tool_count": 5},
                )
            )
            run_id = run.id

        completed, recovered = await reconcile_and_recover_expired_runs(sessions)
        assert completed == 1
        assert recovered == 0

        async with sessions() as db:
            row = await db.get(AgentRun, run_id)
            art = await db.get(Artifact, art_id)
            assert row is not None and row.state == RunState.COMPLETED
            assert art is not None and art.state == ArtifactState.READY
    finally:
        await engine.dispose()


@pytest.mark.anyio
async def test_worker_runtime_two_phase_graceful_drain(tmp_path: Path) -> None:
    """验证 WorkerRuntime 收到排空信号后标记 draining=True、停止接新并等待存量异步作业自然完成。"""
    import asyncio
    from sqlalchemy.ext.asyncio import async_sessionmaker, create_async_engine
    from app.core.settings import AppSettings, WorkerSettings
    from app.models.base import CustomBaseModel
    from app.models.run import RunWorkerHeartbeat
    from app.services.worker.runtime import JobSpec, WorkerRuntime

    engine = create_async_engine(f"sqlite+aiosqlite:///{tmp_path / 'drain.db'}")
    sessions = async_sessionmaker(engine, expire_on_commit=False)
    async with engine.begin() as conn:
        await conn.run_sync(CustomBaseModel.metadata.create_all)
    try:
        started = asyncio.Event()
        release = asyncio.Event()
        finished = asyncio.Event()
        claimed_once = False

        async def _claim_slow(_wid: str):
            nonlocal claimed_once
            if claimed_once:
                return None
            claimed_once = True
            return "job-1"

        async def _exec_slow(_job: str, _wid: str) -> str:
            started.set()
            await release.wait()
            finished.set()
            return "ok"

        async def _dummy_tools(_db, _run, _lease, _ctx):
            return []

        settings = AppSettings(
            worker=WorkerSettings(run_concurrency=2, drain_seconds=5, lease_seconds=30, lease_renew_seconds=10.0)
        )
        runtime = WorkerRuntime(
            sessions,
            settings=settings,
            resolve_tools=_dummy_tools,
            idle_seconds=0.2,
            heartbeat_seconds=1.0,
            job_specs=[JobSpec(name="slow_eval", claim=_claim_slow, execute=_exec_slow, concurrency=1, poll_seconds=0.2)],
        )
        runner = asyncio.create_task(runtime.run())
        await asyncio.wait_for(started.wait(), timeout=3.0)
        runtime.request_drain()
        await asyncio.sleep(0.15)
        # 存量作业尚未释放前，runtime 不应强制退出，且心跳已进入 draining=True
        assert not runner.done()
        async with sessions() as db:
            hb = await db.get(RunWorkerHeartbeat, runtime.worker_id)
            assert hb is not None and hb.draining is True and hb.stopped_at is None
        release.set()
        await asyncio.wait_for(finished.wait(), timeout=2.0)
        await asyncio.wait_for(runner, timeout=3.0)
        async with sessions() as db:
            hb = await db.get(RunWorkerHeartbeat, runtime.worker_id)
            assert hb is not None and hb.stopped_at is not None
    finally:
        await engine.dispose()


@pytest.mark.anyio
async def test_wakeup_channels_are_isolated_across_workloads() -> None:
    """验证独立 WakeupChannel 互不抢占信号：eval_queued 仅唤醒评测通道，session_run_created 仅唤醒运行通道。"""
    from app.services.runs.streaming.bus import WorkerWakeupSubscription, notify_worker_wakeup

    async with WorkerWakeupSubscription(redis_enabled=False) as sub:
        run_ch = sub.channel(exclude_reasons={"eval_queued"})
        eval_ch = sub.channel(reasons={"eval_queued"})

        # 1. 发送 eval_queued：仅 eval_ch 立即唤醒，run_ch 不受干扰且不会吞掉信号
        await notify_worker_wakeup("eval_queued", redis_enabled=False)
        assert await run_ch.wait(timeout=0.04) is False
        assert await eval_ch.wait(timeout=0.5) is True

        # 2. 发送 session_run_created：仅 run_ch 立即唤醒，eval_ch 保持休眠
        await notify_worker_wakeup("session_run_created", redis_enabled=False)
        assert await eval_ch.wait(timeout=0.04) is False
        assert await run_ch.wait(timeout=0.5) is True
