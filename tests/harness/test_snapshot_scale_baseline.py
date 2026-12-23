# -*- coding: utf-8 -*-
"""阶段 0B 快照规模基线：用固定脚本模型测量 10 / 100 / 500 步快照 SQL 次数、引用字节、真实提交耗时与峰值内存。"""

from __future__ import annotations

import json
from pathlib import Path
import time
import tracemalloc
from typing import Any

from pydantic import BaseModel
import pytest
from sqlalchemy import event, select, text
from sqlalchemy.ext.asyncio import AsyncEngine, async_sessionmaker

from app.core.enums.common import UserRole
from app.core.enums.run import RunState
from app.models.auth import Admin
from app.models.run import RunStepSnapshot, ThreadMessageChunk
from app.services.runtime.execution import execute_text_run
from app.services.runtime.lifecycle import create_run
from tests.support.models import (
    ScriptedChatModel,
    ai_text,
    ai_tool_calls,
    make_test_tool,
    resolved_toolset,
)
from tests.support.v2 import create_test_sqlite_engine

_TOOL_RET_BYTES = 132


class _ScaleArgs(BaseModel):
    step: int


class _TransactionProbe:
    """按物理连接隔离的事务与真实提交（dialect.do_commit）计时探针，支持显式起止冻结。"""

    def __init__(self, engine: AsyncEngine) -> None:
        self._sync_engine = engine.sync_engine
        self._orig_do_commit = self._sync_engine.dialect.do_commit
        self._active = False
        self._tx_starts: dict[int, float] = {}
        self.sql_total = 0
        self.snapshot_writes = 0
        self.chunk_writes = 0
        self.commits = 0
        self.tx_commit_s = 0.0
        self.do_commit_s = 0.0

    def _on_sql(self, _conn: Any, _cursor: Any, statement: str, _params: Any, _context: Any, _executemany: bool) -> None:
        if not self._active:
            return
        self.sql_total += 1
        low = statement.lstrip().lower()
        if low.startswith(("insert", "update")):
            if "loom_run_step_snapshot" in low:
                self.snapshot_writes += 1
            if "loom_thread_message_chunk" in low:
                self.chunk_writes += 1

    def _on_begin(self, conn: Any) -> None:
        if not self._active:
            return
        self._tx_starts[id(conn.connection)] = time.perf_counter()

    def _on_rollback(self, conn: Any) -> None:
        self._tx_starts.pop(id(conn.connection), None)

    def _wrapped_do_commit(self, dbapi_connection: Any) -> Any:
        if not self._active:
            self._tx_starts.pop(id(dbapi_connection), None)
            return self._orig_do_commit(dbapi_connection)
        commit_t0 = time.perf_counter()
        tx_start = self._tx_starts.pop(id(dbapi_connection), None)
        try:
            return self._orig_do_commit(dbapi_connection)
        finally:
            now = time.perf_counter()
            self.commits += 1
            self.do_commit_s += now - commit_t0
            if tx_start is not None:
                self.tx_commit_s += now - tx_start

    def install(self) -> None:
        event.listen(self._sync_engine, "before_cursor_execute", self._on_sql)
        event.listen(self._sync_engine, "begin", self._on_begin)
        event.listen(self._sync_engine, "rollback", self._on_rollback)
        self._sync_engine.dialect.do_commit = self._wrapped_do_commit  # type: ignore[method-assign]

    def uninstall(self) -> None:
        self._active = False
        self._tx_starts.clear()
        self._sync_engine.dialect.do_commit = self._orig_do_commit  # type: ignore[method-assign]
        event.remove(self._sync_engine, "before_cursor_execute", self._on_sql)
        event.remove(self._sync_engine, "begin", self._on_begin)
        event.remove(self._sync_engine, "rollback", self._on_rollback)

    def start(self) -> None:
        self._tx_starts.clear()
        self.sql_total = 0
        self.snapshot_writes = 0
        self.chunk_writes = 0
        self.commits = 0
        self.tx_commit_s = 0.0
        self.do_commit_s = 0.0
        self._active = True

    def freeze(self) -> None:
        self._active = False
        self._tx_starts.clear()


async def _measure_steps(tmp_path: Path, step_count: int) -> dict[str, float | int]:
    engine = create_test_sqlite_engine(tmp_path / f"snapshot-scale-{step_count}.db")
    sessions = async_sessionmaker(engine, expire_on_commit=False)
    probe = _TransactionProbe(engine)
    probe.install()
    try:
        async with sessions.begin() as db:
            db.add(Admin(id=1, username=f"scale-{step_count}", password="unused", role=UserRole.ADMIN))
            run = await create_run(db, 1, input_text=f"执行 {step_count} 步快照规模基线")

        async def work(step: int) -> str:
            payload = f"S{step:04d}:" + ("a" * 126)
            assert len(payload.encode("utf-8")) == _TOOL_RET_BYTES
            return payload

        tool = make_test_tool("work", work, args_model=_ScaleArgs)

        async def resolve_tools(_db, _run):
            return resolved_toolset([tool])

        responses = [ai_tool_calls([{"id": f"c-{i}", "name": "work", "args": {"step": i}}]) for i in range(1, step_count + 1)]
        responses.append(ai_text(f"done-{step_count}"))

        probe.start()
        tracemalloc.start()
        t0 = time.perf_counter()
        try:
            done = await execute_text_run(sessions, run.id, ScriptedChatModel(responses=responses), resolve_tools=resolve_tools)
            elapsed_ms = (time.perf_counter() - t0) * 1000.0
            _, peak_bytes = tracemalloc.get_traced_memory()
        finally:
            probe.freeze()
            tracemalloc.stop()

        assert done.state == RunState.COMPLETED, done.failure_code

        # 统计查询在探针冻结后执行，绝不污染运行期 sql_total / commits
        async with sessions() as db:
            snaps = list((await db.scalars(select(RunStepSnapshot).where(RunStepSnapshot.thread_id == run.thread_id))).all())
            chunks = list((await db.scalars(select(ThreadMessageChunk).where(ThreadMessageChunk.thread_id == run.thread_id))).all())

        ref_bytes = sum(len(json.dumps(s.message_refs_json or [], separators=(",", ":")).encode("utf-8")) for s in snaps)
        chunk_bytes = sum(int(c.byte_size or len((c.message_json or "").encode("utf-8"))) for c in chunks)
        return {
            "steps": step_count,
            "snapshots": len(snaps),
            "chunks": len(chunks),
            "sql_total": probe.sql_total,
            "snapshot_writes": probe.snapshot_writes,
            "chunk_writes": probe.chunk_writes,
            "commits": probe.commits,
            "commit_ms": round(probe.tx_commit_s * 1000.0, 1),
            "do_commit_ms": round(probe.do_commit_s * 1000.0, 1),
            "ref_bytes": ref_bytes,
            "chunk_bytes": chunk_bytes,
            "elapsed_ms": round(elapsed_ms, 1),
            "peak_mem_kib": round(peak_bytes / 1024.0, 1),
        }
    finally:
        probe.uninstall()
        await engine.dispose()


@pytest.mark.anyio
async def test_transaction_probe_captures_do_commit_latency_and_freezes_counts(tmp_path: Path) -> None:
    """验证探针覆盖真实 do_commit 延迟、按物理连接隔离计时起点，并在 freeze 后停止累计 SQL/提交计数。"""
    engine = create_test_sqlite_engine(tmp_path / "probe-check.db")
    base_do_commit = engine.sync_engine.dialect.do_commit

    def _delayed_do_commit(dbapi_connection: Any) -> Any:
        time.sleep(0.03)
        return base_do_commit(dbapi_connection)

    engine.sync_engine.dialect.do_commit = _delayed_do_commit  # type: ignore[method-assign]
    probe = _TransactionProbe(engine)
    probe.install()
    try:
        probe.start()
        # 并发重叠两个事务连接，验证各自计时起点互不覆盖且均包含真实 do_commit 耗时
        async with engine.connect() as conn1, engine.connect() as conn2:
            tx1 = await conn1.begin()
            await conn1.execute(text("SELECT 1"))
            tx2 = await conn2.begin()
            await conn2.execute(text("SELECT 2"))
            await tx2.commit()
            await tx1.commit()
        async with engine.begin() as conn3:
            await conn3.execute(text("SELECT 3"))
        probe.freeze()

        frozen_sql = probe.sql_total
        frozen_commits = probe.commits
        assert frozen_commits == 3
        assert probe.do_commit_s >= 0.085
        assert probe.tx_commit_s >= probe.do_commit_s

        # 冻结后再执行查询与提交，不得改变统计计数
        async with engine.begin() as conn_after:
            await conn_after.execute(text("SELECT 4"))
        assert probe.sql_total == frozen_sql
        assert probe.commits == frozen_commits
    finally:
        probe.uninstall()
        engine.sync_engine.dialect.do_commit = base_do_commit  # type: ignore[method-assign]
        await engine.dispose()


@pytest.mark.slow
@pytest.mark.anyio
async def test_snapshot_scale_baseline_10_100_500_steps(tmp_path: Path) -> None:
    """记录 10 / 100 / 500 步快照 SQL 次数、引用字节、真实提交耗时与峰值内存基线，供阶段 5B 对照。"""
    results = [await _measure_steps(tmp_path, n) for n in (10, 100, 500)]
    for item in results:
        print(
            f"[0B-SNAPSHOT-BASELINE] cond=sqlite_sync_off,tool_ret_bytes={_TOOL_RET_BYTES} steps={item['steps']} "
            f"snaps={item['snapshots']} chunks={item['chunks']} sql_total={item['sql_total']} "
            f"snap_sql={item['snapshot_writes']} chunk_sql={item['chunk_writes']} "
            f"commits={item['commits']} commit_ms={item['commit_ms']} do_commit_ms={item['do_commit_ms']} "
            f"ref_bytes={item['ref_bytes']} chunk_bytes={item['chunk_bytes']} "
            f"elapsed_ms={item['elapsed_ms']} peak_mem_kib={item['peak_mem_kib']}"
        )
    # 验证 500 步分块字节近似线性增长而非 O(N^2) 写放大（50x 步数下 chunk_bytes < 80x）
    assert results[2]["chunk_bytes"] < results[0]["chunk_bytes"] * 80
    assert results[2]["chunks"] < results[2]["snapshots"] * 2
