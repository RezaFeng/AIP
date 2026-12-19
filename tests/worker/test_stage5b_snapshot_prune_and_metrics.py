"""Stage 5B：快照游标推进回收、分叉/归档保护边界、以及 10/100/1000 步快照累计成本实测。"""

import asyncio
from datetime import timedelta
import json
from pathlib import Path
import time
from typing import Any

import pytest
from pydantic_ai.messages import (
    ModelMessage,
    ModelRequest,
    ModelResponse,
    TextPart,
    ToolCallPart,
    ToolReturnPart,
    UserPromptPart,
)
from sqlalchemy import delete, func, select

from app.core.enums.run import RunState
from app.core.settings import ArtifactStorageSettings
from app.core.tenant import tenant_scope
from app.models.base import shanghai_now
from app.models.run import RunStepSnapshot, ThreadMessageChunk
from app.services.runtime.steps import (
    HarnessState,
    fork_checkpoint_state,
    load_snapshot_messages,
    save_step_snapshot,
)
from app.services.runtime.lifecycle import create_run
from app.services.worker import maintenance as maint_module
from app.services.worker.maintenance import (
    load_snapshot_prune_cursor,
    prune_terminal_step_snapshots,
    release_all_leases,
    try_acquire_or_renew_lease,
)
from tests.support.v2 import v2_test_env


async def _seed_terminal_run_with_steps(
    sessions: Any,
    *,
    request_key: str,
    finished_at: Any,
    step_count: int = 2,
    include_tool_call: bool = False,
) -> tuple[str, str, list[str]]:
    """创建一个已达终态并包含多步快照的运行，返回 (run_id, thread_id, snapshot_ids)。"""
    async with sessions.begin() as db:
        with tenant_scope(1):
            run = await create_run(
                db,
                1,
                agent_id=1,
                agent_config_version=1,
                agent_system_prompt="",
                agent_temperature=0.3,
                agent_max_output_tokens=512,
                model_id=1,
                input_text=f"input-{request_key}",
                request_key=request_key,
            )
            run.state = RunState.COMPLETED
            run.finished_at = finished_at
            run.update_time = finished_at

            snap_ids: list[str] = []
            prev_id: str | None = None
            msgs: list[ModelMessage] = []
            for step in range(1, step_count + 1):
                if step == 1:
                    msgs.append(ModelRequest(parts=[UserPromptPart(content=f"{request_key}-u1")]))
                    if include_tool_call:
                        msgs.append(
                            ModelResponse(
                                parts=[ToolCallPart(tool_name="calc", args={"x": step}, tool_call_id=f"tc-{request_key}-{step}")]
                            )
                        )
                        msgs.append(
                            ModelRequest(
                                parts=[
                                    ToolReturnPart(
                                        tool_name="calc",
                                        content={"result": 42},
                                        tool_call_id=f"tc-{request_key}-{step}",
                                    )
                                ]
                            )
                        )
                    else:
                        msgs.append(ModelResponse(parts=[TextPart(content=f"{request_key}-intermediate-{step}")]))
                else:
                    msgs.append(ModelResponse(parts=[TextPart(content=f"{request_key}-step-{step}")]))
                snap = await save_step_snapshot(
                    db,
                    thread_id=run.thread_id,
                    run_id=run.id,
                    owner_id=1,
                    node_name="completed" if step == step_count else "model",
                    step_index=step,
                    state=HarnessState(messages=list(msgs)),
                    parent_checkpoint_id=prev_id,
                    tenant_id=1,
                )
                prev_id = snap.id
                snap_ids.append(snap.id)
            run.checkpoint_id = snap_ids[-1]
            return run.id, run.thread_id, snap_ids


@pytest.mark.anyio
async def test_prune_batch_size_one_advances_past_protected_and_wraps_around(tmp_path: Path) -> None:
    """batch_size=1 且最旧候选受分叉保护时，游标推进跳过保护项并在单轮内回收后续可删运行，末尾回绕后保护解除可再次命中。"""
    async with v2_test_env(tmp_path, db_name="stage5b_cursor.db", seed_default_model=True, seed_default_agent=True) as env:
        base_ts = shanghai_now(naive=True) - timedelta(days=15)
        r1_id, r1_tid, r1_snaps = await _seed_terminal_run_with_steps(env.sessions, request_key="r1-old", finished_at=base_ts)
        r2_id, _r2_tid, r2_snaps = await _seed_terminal_run_with_steps(
            env.sessions, request_key="r2-mid", finished_at=base_ts + timedelta(minutes=1)
        )
        r3_id, _r3_tid, r3_snaps = await _seed_terminal_run_with_steps(
            env.sessions, request_key="r3-new", finished_at=base_ts + timedelta(minutes=2)
        )

        # 用跨线程分叉保护 r1 的全部中间快照（r1_snaps[0]）
        async with env.sessions.begin() as db:
            with tenant_scope(1):
                fork_id, _ = await fork_checkpoint_state(
                    db,
                    r1_tid,
                    r1_snaps[0],
                    "fork-thread-r1",
                    owner_id=1,
                    expected_run_id=r1_id,
                    allow_intermediate=True,
                )

        # 第 1 轮：batch_size=1, delete_limit=1, scan_limit=10 -> 跳过 r1 并推进游标，同轮删掉 r2，持久化游标停在 r2
        stats1 = await prune_terminal_step_snapshots(
            env.sessions,
            retention_days=7,
            limit=1,
            batch_size=1,
            scan_limit=10,
            delete_limit=1,
        )
        assert stats1["runs_scanned"] == 2
        assert stats1["runs_skipped_protected"] == 1
        assert stats1["runs_processed"] == 1
        assert stats1["snapshots_deleted"] == 1
        assert stats1["wrapped"] == 0

        cursor_after_1 = await load_snapshot_prune_cursor(env.sessions)
        assert cursor_after_1 is not None and cursor_after_1[1] == r2_id

        # 验证维护租约易主（release_all_leases）不会破坏已持久化的扫描游标
        assert await try_acquire_or_renew_lease(env.sessions, "maint:leader", "worker-A", ttl_seconds=60) is True
        await release_all_leases(env.sessions, "worker-A")
        cursor_after_handover = await load_snapshot_prune_cursor(env.sessions)
        assert cursor_after_handover == cursor_after_1

        async with env.sessions() as db:
            assert await db.get(RunStepSnapshot, r1_snaps[0]) is not None  # r1 受保护未删
            assert await db.get(RunStepSnapshot, r2_snaps[0]) is None      # r2 已回收
            assert await db.get(RunStepSnapshot, r3_snaps[0]) is not None  # r3 待下一轮

        # 第 2 轮：从 r2 之后续扫 -> 回收 r3；继续扫到末尾触发回绕（cursor 清空）
        stats2 = await prune_terminal_step_snapshots(
            env.sessions,
            retention_days=7,
            limit=1,
            batch_size=1,
            scan_limit=10,
            delete_limit=5,
        )
        assert stats2["runs_processed"] == 1
        assert stats2["wrapped"] == 1
        assert await load_snapshot_prune_cursor(env.sessions) is None

        async with env.sessions() as db:
            assert await db.get(RunStepSnapshot, r3_snaps[0]) is None

        # 解除 r1 分叉保护，第 3 轮回绕后应重新访问并回收 r1
        async with env.sessions.begin() as db:
            await db.execute(delete(RunStepSnapshot).where(RunStepSnapshot.id == fork_id))

        stats3 = await prune_terminal_step_snapshots(
            env.sessions,
            retention_days=7,
            limit=1,
            batch_size=1,
            scan_limit=10,
            delete_limit=5,
        )
        assert stats3["runs_processed"] == 1
        assert stats3["snapshots_deleted"] == 1
        async with env.sessions() as db:
            assert await db.get(RunStepSnapshot, r1_snaps[0]) is None
            assert await db.get(RunStepSnapshot, r1_snaps[1]) is not None


@pytest.mark.anyio
async def test_prune_mid_scan_fork_protection_archive_timeout_and_recovery_parity(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """覆盖扫描/归档途中并发创建分叉、归档超时重试使用同一对象身份，以及回收后消息与工具调用逐条一致。"""
    async with v2_test_env(tmp_path, db_name="stage5b_safety.db", seed_default_model=True, seed_default_agent=True) as env:
        old_ts = shanghai_now(naive=True) - timedelta(days=12)
        r_fork_id, r_fork_tid, r_fork_snaps = await _seed_terminal_run_with_steps(
            env.sessions, request_key="r-midfork", finished_at=old_ts, step_count=3, include_tool_call=True
        )
        r_retry_id, _r_retry_tid, r_retry_snaps = await _seed_terminal_run_with_steps(
            env.sessions, request_key="r-timeout", finished_at=old_ts + timedelta(minutes=1), step_count=3, include_tool_call=True
        )

        # 记录终态快照的原始完整消息和工具调用供恢复比对
        async with env.sessions() as db:
            orig_retry_final = await db.get(RunStepSnapshot, r_retry_snaps[-1])
            assert orig_retry_final is not None
            expected_msgs = await load_snapshot_messages(db, orig_retry_final)

        upload_attempts: list[tuple[str, str]] = []
        fail_first_retry_run = {"should_timeout": True}

        async def _fake_archive(
            artifact_settings: Any,
            *,
            tenant_id: int,
            run_id: str,
            thread_id: str,
            entries: Any,
            candidate_version: str = "",
            object_key: str | None = None,
        ) -> str:
            del artifact_settings, tenant_id, thread_id, entries
            resolved = object_key or f"run-archives/1/{run_id}.json.gz"
            upload_attempts.append((resolved, candidate_version))
            if run_id == r_fork_id:
                # 模拟归档上传期间（无 DB 行锁）并发分叉了 r_fork_snaps[0]
                async with env.sessions.begin() as db:
                    with tenant_scope(1):
                        await fork_checkpoint_state(
                            db,
                            r_fork_tid,
                            r_fork_snaps[0],
                            "mid-scan-fork-thread",
                            owner_id=1,
                            expected_run_id=r_fork_id,
                            allow_intermediate=True,
                        )
                return resolved
            if run_id == r_retry_id and fail_first_retry_run["should_timeout"]:
                fail_first_retry_run["should_timeout"] = False
                await asyncio.sleep(0.5)  # 触发 archive_timeout_seconds 超时
            return resolved

        monkeypatch.setattr(maint_module, "_archive_prunable_snapshots_to_s3", _fake_archive)

        # 第 1 轮：r_fork 在归档期间被分叉，r_retry 归档超时
        stats1 = await prune_terminal_step_snapshots(
            env.sessions,
            retention_days=7,
            limit=10,
            archive_to_s3=True,
            archive_timeout_seconds=0.08,
            artifact_settings=ArtifactStorageSettings(),
        )
        # r_fork_snaps[0] 被短事务复核保活，r_fork_snaps[1] 未被分叉可安全删除
        assert stats1["runs_processed"] == 1
        assert stats1["runs_archive_failed"] == 1
        assert stats1["snapshots_deleted"] == 1

        async with env.sessions() as db:
            assert await db.get(RunStepSnapshot, r_fork_snaps[0]) is not None  # 并发分叉点受保护！
            assert await db.get(RunStepSnapshot, r_fork_snaps[1]) is None
            assert await db.get(RunStepSnapshot, r_fork_snaps[2]) is not None
            # r_retry 因超时保留全部源快照
            for sid in r_retry_snaps:
                assert await db.get(RunStepSnapshot, sid) is not None

        # 第 2 轮：r_retry 重试使用完全相同的 object_key 与 candidate_version，成功回收中间快照
        stats2 = await prune_terminal_step_snapshots(
            env.sessions,
            retention_days=7,
            limit=10,
            archive_to_s3=True,
            archive_timeout_seconds=1.0,
            artifact_settings=ArtifactStorageSettings(),
        )
        assert stats2["runs_processed"] == 1
        assert stats2["snapshots_deleted"] == 2
        retry_uploads = [item for item in upload_attempts if r_retry_id in item[0]]
        assert len(retry_uploads) == 2
        assert retry_uploads[0] == retry_uploads[1]  # 重试对象身份与候选版本完全一致

        # 逐条比对回收后终态快照恢复出的消息与工具调用
        async with env.sessions() as db:
            kept_final = await db.get(RunStepSnapshot, r_retry_snaps[-1])
            assert kept_final is not None
            recovered_msgs = await load_snapshot_messages(db, kept_final)
            assert recovered_msgs == expected_msgs
            tool_calls = [p for m in recovered_msgs if isinstance(m, ModelResponse) for p in m.parts if isinstance(p, ToolCallPart)]
            tool_returns = [p for m in recovered_msgs if isinstance(m, ModelRequest) for p in m.parts if isinstance(p, ToolReturnPart)]
            assert len(tool_calls) == 1 and tool_calls[0].tool_name == "calc"
            assert len(tool_returns) == 1 and tool_returns[0].content == {"result": 42}


@pytest.mark.slow
@pytest.mark.anyio
async def test_snapshot_step_scaling_benchmark_10_100_1000(tmp_path: Path) -> None:
    """固定每步新增 2 条消息，实测 10 / 100 / 1000 步累计写入字节、分块引用条数、恢复读放大与延迟。"""
    metrics: dict[int, dict[str, Any]] = {}
    async with v2_test_env(tmp_path, db_name="stage5b_bench.db", seed_default_model=True, seed_default_agent=True) as env:
        for total_steps in (10, 100, 1000):
            async with env.sessions.begin() as db:
                with tenant_scope(1):
                    run = await create_run(
                        db,
                        1,
                        agent_id=1,
                        agent_config_version=1,
                        agent_system_prompt="",
                        agent_temperature=0.3,
                        agent_max_output_tokens=512,
                        model_id=1,
                        input_text=f"bench-{total_steps}",
                        request_key=f"stage5b-bench-{total_steps}",
                    )
                    run_id = run.id
                    thread_id = run.thread_id

            state = HarnessState()
            prev_id: str | None = None
            t_write0 = time.perf_counter()
            async with env.sessions.begin() as db:
                with tenant_scope(1):
                    for step in range(1, total_steps + 1):
                        state.messages.append(
                            ModelRequest(parts=[UserPromptPart(content=f"step-{step}-prompt-" + ("x" * 120))])
                        )
                        state.messages.append(
                            ModelResponse(parts=[TextPart(content=f"step-{step}-reply-" + ("y" * 180))])
                        )
                        snap = await save_step_snapshot(
                            db,
                            thread_id=thread_id,
                            run_id=run_id,
                            owner_id=1,
                            node_name="completed" if step == total_steps else "model",
                            step_index=step,
                            state=state,
                            parent_checkpoint_id=prev_id,
                            tenant_id=1,
                        )
                        prev_id = snap.id
            write_ms = (time.perf_counter() - t_write0) * 1000.0

            async with env.sessions() as db:
                chunk_bytes = int(
                    await db.scalar(
                        select(func.coalesce(func.sum(ThreadMessageChunk.byte_size), 0)).where(
                            ThreadMessageChunk.thread_id == thread_id
                        )
                    )
                    or 0
                )
                chunk_count = int(
                    await db.scalar(
                        select(func.count(ThreadMessageChunk.id)).where(ThreadMessageChunk.thread_id == thread_id)
                    )
                    or 0
                )
                ref_rows = list(
                    (
                        await db.scalars(
                            select(RunStepSnapshot.message_refs_json).where(RunStepSnapshot.run_id == run_id)
                        )
                    ).all()
                )
                total_ref_entries = sum(len(r) for r in ref_rows if isinstance(r, list))
                ref_json_bytes = sum(len(json.dumps(r).encode("utf-8")) for r in ref_rows if isinstance(r, list))
                assert prev_id is not None
                final_snap = await db.get(RunStepSnapshot, prev_id)
                assert final_snap is not None

                t_read0 = time.perf_counter()
                recovered = await load_snapshot_messages(db, final_snap)
                read_ms = (time.perf_counter() - t_read0) * 1000.0

            assert len(recovered) == total_steps * 2
            assert chunk_count == total_steps * 2  # 每条消息仅落库 1 个分块，零内容重复写入
            metrics[total_steps] = {
                "chunk_count": chunk_count,
                "chunk_bytes": chunk_bytes,
                "ref_json_bytes": ref_json_bytes,
                "total_write_bytes": chunk_bytes + ref_json_bytes,
                "total_ref_entries": total_ref_entries,
                "final_snap_refs": len(final_snap.message_refs_json or ()),
                "read_amplification": round(chunk_count / max(1, len(recovered)), 3),
                "write_ms": round(write_ms, 2),
                "recovery_ms": round(read_ms, 2),
            }

        print("STAGE5B_METRICS=" + json.dumps(metrics, sort_keys=True))
        assert metrics[10]["read_amplification"] == 1.0
        assert metrics[100]["read_amplification"] == 1.0
        assert metrics[1000]["read_amplification"] == 1.0
