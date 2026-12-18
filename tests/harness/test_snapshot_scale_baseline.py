# -*- coding: utf-8 -*-
"""阶段 0B 快照规模基线：用固定脚本模型测量 10 / 100 / 500 步快照 SQL 次数、引用字节、提交耗时与峰值内存。"""

from __future__ import annotations

import json
from pathlib import Path
import time
import tracemalloc

from pydantic import BaseModel
import pytest
from sqlalchemy import event, select
from sqlalchemy.ext.asyncio import async_sessionmaker

from app.core.enums.common import UserRole
from app.core.enums.run import RunState
from app.models.auth import Admin
from app.models.run import RunStepSnapshot, ThreadMessageChunk
from app.services.harness.engine import execute_text_run
from app.services.runs.lifecycle import create_run
from tests.support.models import (
    ScriptedChatModel,
    ai_text,
    ai_tool_calls,
    make_test_tool,
    resolved_toolset,
)
from tests.support.v2 import create_test_sqlite_engine

pytestmark = pytest.mark.slow


class _ScaleArgs(BaseModel):
    step: int


async def _measure_steps(tmp_path: Path, step_count: int) -> dict[str, float | int]:
    engine = create_test_sqlite_engine(tmp_path / f"snapshot-scale-{step_count}.db")
    sessions = async_sessionmaker(engine, expire_on_commit=False)
    sql_counts = {"total": 0, "snapshot_writes": 0, "chunk_writes": 0, "commits": 0}
    commit_timing = {"total_s": 0.0, "tx_start": 0.0}

    def _on_sql(_conn, _cursor, statement, _params, _context, _executemany):
        sql_counts["total"] += 1
        low = statement.lstrip().lower()
        if low.startswith(("insert", "update")):
            if "yp_run_step_snapshot" in low:
                sql_counts["snapshot_writes"] += 1
            if "yp_thread_message_chunk" in low:
                sql_counts["chunk_writes"] += 1

    def _on_begin(_conn):
        commit_timing["tx_start"] = time.perf_counter()

    def _on_commit(_conn):
        sql_counts["commits"] += 1
        if commit_timing["tx_start"] > 0:
            commit_timing["total_s"] += time.perf_counter() - commit_timing["tx_start"]
            commit_timing["tx_start"] = 0.0

    event.listen(engine.sync_engine, "before_cursor_execute", _on_sql)
    event.listen(engine.sync_engine, "begin", _on_begin)
    event.listen(engine.sync_engine, "commit", _on_commit)
    try:
        async with sessions.begin() as db:
            db.add(Admin(id=1, username=f"scale-{step_count}", password="unused", role=UserRole.ADMIN))
            run = await create_run(db, 1, input_text=f"执行 {step_count} 步快照规模基线")

        async def work(step: int) -> str:
            return f"S{step}:" + ("a" * 128)

        tool = make_test_tool("work", work, args_model=_ScaleArgs)

        async def resolve_tools(_db, _run):
            return resolved_toolset([tool])

        responses = [ai_tool_calls([{"id": f"c-{i}", "name": "work", "args": {"step": i}}]) for i in range(1, step_count + 1)]
        responses.append(ai_text(f"done-{step_count}"))

        sql_counts["total"] = 0
        sql_counts["snapshot_writes"] = 0
        sql_counts["chunk_writes"] = 0
        sql_counts["commits"] = 0
        commit_timing["total_s"] = 0.0
        commit_timing["tx_start"] = 0.0
        tracemalloc.start()
        t0 = time.perf_counter()
        try:
            done = await execute_text_run(sessions, run.id, ScriptedChatModel(responses=responses), resolve_tools=resolve_tools)
            elapsed_ms = (time.perf_counter() - t0) * 1000.0
            _, peak_bytes = tracemalloc.get_traced_memory()
        finally:
            tracemalloc.stop()

        assert done.state == RunState.COMPLETED, done.failure_code

        async with sessions() as db:
            snaps = list((await db.scalars(select(RunStepSnapshot).where(RunStepSnapshot.thread_id == run.thread_id))).all())
            chunks = list((await db.scalars(select(ThreadMessageChunk).where(ThreadMessageChunk.thread_id == run.thread_id))).all())

        ref_bytes = sum(len(json.dumps(s.message_refs_json or [], separators=(",", ":")).encode("utf-8")) for s in snaps)
        chunk_bytes = sum(int(c.byte_size or len((c.message_json or "").encode("utf-8"))) for c in chunks)
        return {
            "steps": step_count,
            "snapshots": len(snaps),
            "chunks": len(chunks),
            "sql_total": sql_counts["total"],
            "snapshot_writes": sql_counts["snapshot_writes"],
            "chunk_writes": sql_counts["chunk_writes"],
            "commits": sql_counts["commits"],
            "commit_ms": round(commit_timing["total_s"] * 1000.0, 1),
            "ref_bytes": ref_bytes,
            "chunk_bytes": chunk_bytes,
            "elapsed_ms": round(elapsed_ms, 1),
            "peak_mem_kib": round(peak_bytes / 1024.0, 1),
        }
    finally:
        event.remove(engine.sync_engine, "before_cursor_execute", _on_sql)
        event.remove(engine.sync_engine, "begin", _on_begin)
        event.remove(engine.sync_engine, "commit", _on_commit)
        await engine.dispose()


@pytest.mark.anyio
async def test_snapshot_scale_baseline_10_100_500_steps(tmp_path: Path) -> None:
    """记录 10 / 100 / 500 步快照 SQL 次数、引用字节、提交耗时与峰值内存基线，供阶段 5B 对照。"""
    results = [await _measure_steps(tmp_path, n) for n in (10, 100, 500)]
    for item in results:
        print(
            f"[0B-SNAPSHOT-BASELINE] cond=sqlite_sync_off,tool_ret_bytes=132 steps={item['steps']} "
            f"snaps={item['snapshots']} chunks={item['chunks']} sql_total={item['sql_total']} "
            f"snap_sql={item['snapshot_writes']} chunk_sql={item['chunk_writes']} "
            f"commits={item['commits']} commit_ms={item['commit_ms']} "
            f"ref_bytes={item['ref_bytes']} chunk_bytes={item['chunk_bytes']} "
            f"elapsed_ms={item['elapsed_ms']} peak_mem_kib={item['peak_mem_kib']}"
        )
    # 验证 500 步分块字节近似线性增长而非 O(N^2) 写放大（50x 步数下 chunk_bytes < 80x）
    assert results[2]["chunk_bytes"] < results[0]["chunk_bytes"] * 80
    assert results[2]["chunks"] < results[2]["snapshots"] * 2
