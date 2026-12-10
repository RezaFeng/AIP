# -*- coding: utf-8 -*-
"""验证独立 Worker 日志轮转与重启后回答产物补发去重。"""

import asyncio
import os
import pytest
import signal
import subprocess
import sys
from pathlib import Path
from sqlalchemy import select
from sqlalchemy.ext.asyncio import async_sessionmaker, create_async_engine
from app.models.artifact import Artifact
from app.models.auth import Admin
from app.models.base import Base
from app.services.artifacts.message_attachments import load_message_artifacts
from app.services.runs.events import replay_events
from app.services.runs.lifecycle import claim_run, complete_run, create_run, get_owned_messages
from tests.support.paths import REPO_ROOT


# ── test_worker_logging ──

@pytest.mark.parametrize("preexisting", [False, True])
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


# ── test_worker_artifact_restart ──

"""验证独立 worker 重启后的回答产物补发与去重。"""





def test_worker_restart_publishes_pending_answer_once(tmp_path: Path) -> None:
    """验证两次独立 worker 启动仅补发一次待发布回答产物。"""
    database = tmp_path / "worker-restart.db"
    checkpoint = tmp_path / "checkpoint.db"
    artifact_root = tmp_path / "artifacts"
    artifact_root.mkdir(mode=0o700)

    async def seed() -> str:
        """准备隔离测试数据：验证两次独立 worker 启动仅补发一次待发布回答产物。"""
        engine = create_async_engine(f"sqlite+aiosqlite:///{database}")
        sessions = async_sessionmaker(engine, expire_on_commit=False)
        try:
            async with engine.begin() as connection:
                await connection.run_sync(Base.metadata.create_all)
            async with sessions.begin() as db:
                db.add(Admin(id=1, username="worker-restart", password="unused", role="user", status=1, is_deleted=0))
                run = await create_run(db, 1, input_text="导出回答", publish_answer_artifact=True)
                claimed = await claim_run(db, run.id)
                await complete_run(db, run.id, claimed.lease_token, final_text="延迟发布的回答")
                return run.id
        finally:
            await engine.dispose()

    run_id = asyncio.run(seed())
    env = os.environ.copy()
    env.update(
        {
            "DB_BACKEND": "sqlite",
            "SQLITE_DATABASE": str(database),
            "ARTIFACT_STORAGE_DIR": str(artifact_root),
            "CHECKPOINT_BACKEND": "sqlite",
        },
    )
    root = REPO_ROOT
    for _ in range(2):
        result = subprocess.run(
            [sys.executable, "-m", "app.cli.run_worker", "--once", "--checkpoint-db", str(checkpoint)],
            cwd=root,
            env=env,
            capture_output=True,
            text=True,
            timeout=30,
        )
        assert result.returncode == 0, result.stderr

    async def verify() -> None:
        """核对持久化结果：验证两次独立 worker 启动仅补发一次待发布回答产物。"""
        engine = create_async_engine(f"sqlite+aiosqlite:///{database}")
        sessions = async_sessionmaker(engine, expire_on_commit=False)
        try:
            async with sessions() as db:
                artifacts = (await db.scalars(select(Artifact).where(Artifact.run_id == run_id))).all()
                assert len(artifacts) == 1 and artifacts[0].state == "ready"
                assert (artifact_root / artifacts[0].storage_key).read_text() == "延迟发布的回答"
                events = await replay_events(db, run_id, 1)
                assert [item.artifact_id for item in events if item.event_type == "artifact_published"] == [artifacts[0].id]
                messages = await get_owned_messages(db, run_id, 1)
                rendered = await load_message_artifacts(db, 1, [messages[-1]])
                assert rendered[messages[-1].id][0]["artifact_id"] == artifacts[0].id
        finally:
            await engine.dispose()

    asyncio.run(verify())
