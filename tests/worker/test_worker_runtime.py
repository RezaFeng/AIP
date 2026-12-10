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
from app.cli.run_worker import _redirect_output_to_log

_redirect_output_to_log()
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
from app.cli.run_worker import _redirect_output_to_log

_redirect_output_to_log()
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
        [sys.executable, "-c", "from app.cli.run_worker import _redirect_output_to_log; _redirect_output_to_log()"],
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
from app.cli.run_worker import _redirect_output_to_log

_redirect_output_to_log()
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
from app.cli.run_worker import _redirect_output_to_log

_redirect_output_to_log()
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
