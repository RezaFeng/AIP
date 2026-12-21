# -*- coding: utf-8 -*-
"""方案 1.2（细粒度执行阶段与活跃中断投影）与方案 1.3（流式零 PG 写卸载及严格连续帧展开）集成测试。"""

import asyncio
import json
from pathlib import Path
import time
from types import SimpleNamespace

from ag_ui.core import EventType
import pytest
from pydantic_ai.messages import (
    PartDeltaEvent,
    PartEndEvent,
    PartStartEvent,
    TextPart,
    TextPartDelta,
    ThinkingPart,
    ThinkingPartDelta,
)
from sqlalchemy import func, select

from app.core.enums.common import MessageRole
from app.core.enums.run import InterruptKind, InterruptState, RunExecutionPhase, RunState
from app.models.auth import Admin
from app.models.run import AgentRunEvent, AgentRunMessage
from app.schemas.run import RunOut
from app.services.runtime.attempts import (
    STANDARD_AG_UI_EVENT_TYPES,
    load_ag_ui_frames_by_runs,
    max_ag_ui_seq,
    max_ag_ui_seqs_batch,
    replay_ag_ui_frames,
)
from app.services.runtime.attempts import claim_run
from app.services.runtime.finalization import complete_run
from app.services.runtime.lifecycle import (
    attempt_from_run,
    acknowledge_cancel,
    allocate_event_sequences,
    create_interrupt_request,
    create_run,
    pause_for_interrupt,
    request_cancel,
    resume_interrupted_run,
)
from app.services.runtime.steps import set_run_execution_phase
from app.services.runtime.streaming import bus as bus_module
from app.services.runtime.streaming import sse as sse_module
from app.services.runtime.streaming.ag_ui import (
    AGUIEventBridge,
    load_ag_ui_frames,
    register_ag_ui_delivery_hook,
)
from tests.support.ag_ui import validate_frames
from tests.support.v2 import v2_test_env


def _parse_sse_protocol_frames(chunks: list[str]) -> list[tuple[int, dict]]:
    """从 SSE 文本分片解析 (sequence, event) 列表。"""
    raw = "".join(chunks)
    parsed: list[tuple[int, dict]] = []
    for block in raw.split("\n\n"):
        lines = [line for line in block.splitlines() if line.strip()]
        if not lines:
            continue
        event_name: str | None = None
        event_id: str | None = None
        data_lines: list[str] = []
        for line in lines:
            if line.startswith("event:"):
                event_name = line.split(":", 1)[1].strip()
            elif line.startswith("id:"):
                event_id = line.split(":", 1)[1].strip()
            elif line.startswith("data:"):
                data_lines.append(line.split(":", 1)[1].strip())
        if event_name is None and event_id and data_lines:
            seq = int(event_id.rsplit(":", 1)[1])
            parsed.append((seq, json.loads("\n".join(data_lines))))
    return parsed


def _parse_sse_named_events(chunks: list[str], target_event: str) -> list[dict]:
    """从 SSE 文本分片解析指定命名事件载荷列表。"""
    raw = "".join(chunks)
    parsed: list[dict] = []
    for block in raw.split("\n\n"):
        lines = [line for line in block.splitlines() if line.strip()]
        if not lines:
            continue
        event_name: str | None = None
        data_lines: list[str] = []
        for line in lines:
            if line.startswith("event:"):
                event_name = line.split(":", 1)[1].strip()
            elif line.startswith("data:"):
                data_lines.append(line.split(":", 1)[1].strip())
        if event_name == target_event and data_lines:
            parsed.append(json.loads("\n".join(data_lines)))
    return parsed


def _make_fake_request(auth_session_id: str, expires_at: float) -> SimpleNamespace:
    state = SimpleNamespace(
        auth_session_id=auth_session_id,
        auth_token_version=0,
        auth_token_expires_at=expires_at,
        tenant_id=1,
    )

    async def _is_disconnected() -> bool:
        return False

    return SimpleNamespace(state=state, is_disconnected=_is_disconnected)


@pytest.mark.anyio
async def test_stream_offload_zero_pg_writes_during_deltas_and_folded_single_row(tmp_path: Path) -> None:
    """20+ 流式增量块期间 0 次 PG 写事务，遇结构边界仅落 1 条折叠行且终态文本比对零重复。"""
    register_ag_ui_delivery_hook()
    bus_module._LOCAL_STREAMS.clear()
    async with v2_test_env(tmp_path, db_name="offload.db", login_users=False) as env:
        async with env.sessions.begin() as db:
            run = await create_run(db, 2, input_text="请写一段长回复")
            run.session_id = "sess-offload"
            await db.flush()
            claimed = await claim_run(db, run.id)
            assert claimed.lease_token is not None
            run_id, attempt = run.id, attempt_from_run(claimed)

        bridge = AGUIEventBridge(
            sessions=env.sessions,
            run_id=run_id,
            thread_id="sess-offload",
            protocol_run_id=run_id,
            attempt=attempt,
            flush_interval_ms=0,
            flush_max_chars=64,
            redis_enabled=False,
        )
        await bridge.start()

        # 先推 1 段思考 + 25 段文本增量，每段均立即刷入流缓冲
        await bridge.push(PartStartEvent(index=0, part=ThinkingPart(content="思")))
        for idx in range(5):
            await bridge.push(PartDeltaEvent(index=0, delta=ThinkingPartDelta(content_delta=f"考{idx}")))
        await bridge.push(PartEndEvent(index=0, part=ThinkingPart(content="思考0考1考2考3考4")))

        chunks = [f"[段{i:02d}:内容]" for i in range(25)]
        await bridge.push(PartStartEvent(index=1, part=TextPart(content=chunks[0])))
        for part in chunks[1:]:
            await bridge.push(PartDeltaEvent(index=1, delta=TextPartDelta(content_delta=part)))

        # 等待 25 帧全部刷入本地流缓冲，但尚未发送 PartEndEvent（结构边界）
        for _ in range(50):
            tail = await bus_module.buffered_tail_seq(run_id, redis_enabled=False)
            if tail >= 30:
                break
            await asyncio.sleep(0.01)

        # 验证流式期间：流缓冲已领先 PG（TEXT_MESSAGE_CONTENT 尚未写入 PG，0 次 PG 写事务！）
        async with env.sessions() as db:
            pg_seq_mid = await max_ag_ui_seq(db, run_id)
            buf_seq_mid = await bus_module.buffered_tail_seq(run_id, redis_enabled=False)
            assert buf_seq_mid > pg_seq_mid
            text_content_rows_mid = await db.scalar(
                select(func.count())
                .select_from(AgentRunEvent)
                .where(
                    AgentRunEvent.run_id == run_id,
                    AgentRunEvent.event_type == EventType.TEXT_MESSAGE_CONTENT.value,
                )
            )
            assert int(text_content_rows_mid or 0) == 0

        # 发送结构边界 PartEndEvent 并关闭桥接器
        expected_text = "".join(chunks)
        await bridge.push(PartEndEvent(index=1, part=TextPart(content=expected_text)))
        await bridge.close()

        async with env.sessions.begin() as db:
            await complete_run(db, run_id, attempt, final_text=expected_text)

        async with env.sessions() as db:
            # 25 个文本增量块仅落库 1 条折叠行，且携带 start + lens 元数据
            text_rows = list(
                (
                    await db.scalars(
                        select(AgentRunEvent)
                        .where(
                            AgentRunEvent.run_id == run_id,
                            AgentRunEvent.event_type == EventType.TEXT_MESSAGE_CONTENT.value,
                        )
                        .order_by(AgentRunEvent.sequence)
                    )
                ).all()
            )
            assert len(text_rows) == 1
            folded = text_rows[0]
            assert folded.content == expected_text
            assert folded.ag_ui_seq is not None
            assert isinstance(folded.ag_ui_chunks, dict)
            lens = folded.ag_ui_chunks["lens"]
            assert len(lens) >= 20
            assert sum(lens) == len(expected_text)
            assert folded.ag_ui_seq == folded.ag_ui_chunks["start"] + len(lens) - 1

            # 思考块同样仅落库 1 条折叠行
            reason_rows = list(
                (
                    await db.scalars(
                        select(AgentRunEvent).where(
                            AgentRunEvent.run_id == run_id,
                            AgentRunEvent.event_type == EventType.REASONING_MESSAGE_CONTENT.value,
                        )
                    )
                ).all()
            )
            assert len(reason_rows) == 1

            # 完整展开后严格 1..N 连续、通过官方 AG-UI Schema 校验、文本拼接完全一致且终态零重复
            frames = await load_ag_ui_frames(db, run_id)
            seqs = [f["sequence"] for f in frames]
            assert seqs == list(range(1, len(frames) + 1))
            assert await max_ag_ui_seq(db, run_id) == len(frames)

            validated = validate_frames(frames)
            text_starts = [ev for ev in validated if ev["type"] == "TEXT_MESSAGE_START"]
            assert len(text_starts) == 1
            reconstructed = "".join(ev["delta"] for ev in validated if ev["type"] == "TEXT_MESSAGE_CONTENT")
            assert reconstructed == expected_text
            assert validated[-1]["type"] == "RUN_FINISHED"

            msg = await db.scalar(
                select(AgentRunMessage).where(
                    AgentRunMessage.run_id == run_id,
                    AgentRunMessage.role == MessageRole.ASSISTANT,
                )
            )
            assert msg is not None
            assert msg.ag_ui_message_id == text_starts[0]["messageId"]

            # 批量加载 load_ag_ui_frames_by_runs 与单跑 load_ag_ui_frames 完全一致
            batch_map = await load_ag_ui_frames_by_runs(db, [run_id])
            assert batch_map[run_id] == frames


@pytest.mark.anyio
async def test_midpoint_replay_pagination_buffer_hit_and_pg_fallback(tmp_path: Path) -> None:
    """任意中点 Last-Event-ID（缓冲命中与缓冲清空回退 PG）及多种 page_size 均严格 prev+1 且文本一致。"""
    register_ag_ui_delivery_hook()
    bus_module._LOCAL_STREAMS.clear()
    async with v2_test_env(tmp_path, db_name="replay.db") as env:
        async with env.sessions.begin() as db:
            run = await create_run(db, 2, input_text="分页与断点续传测试")
            run.session_id = "sess-replay"
            await db.flush()
            claimed = await claim_run(db, run.id)
            assert claimed.lease_token is not None
            run_id, attempt = run.id, attempt_from_run(claimed)

        bridge = AGUIEventBridge(
            sessions=env.sessions,
            run_id=run_id,
            thread_id="sess-replay",
            protocol_run_id=run_id,
            attempt=attempt,
            flush_interval_ms=0,
            flush_max_chars=64,
            redis_enabled=False,
        )
        await bridge.start()

        chunks = [f"片{i:02d}-" for i in range(24)]
        expected_text = "".join(chunks)
        await bridge.push(PartStartEvent(index=0, part=TextPart(content=chunks[0])))
        for part in chunks[1:]:
            await bridge.push(PartDeltaEvent(index=0, delta=TextPartDelta(content_delta=part)))
        await bridge.push(PartEndEvent(index=0, part=TextPart(content=expected_text)))
        await bridge.close()

        async with env.sessions.begin() as db:
            await complete_run(db, run_id, attempt, final_text=expected_text)

        async with env.sessions() as db:
            full_frames = await load_ag_ui_frames(db, run_id)
            total_frames = len(full_frames)
            assert total_frames >= 25

            # 1. 多种 page_size 分页展开均严格 1..N 且与完整展开完全等价
            for page_size in (1, 2, 3, 7, 13, 50):
                collected: list[dict] = []
                cursor = 0
                while True:
                    page = await replay_ag_ui_frames(db, run_id, after=cursor, limit=page_size)
                    if not page:
                        break
                    for item in page:
                        assert item["sequence"] == cursor + 1
                        cursor = item["sequence"]
                        collected.append(item)
                    if len(page) < page_size:
                        break
                assert collected == full_frames

            # 2. 任意中点 after + through 切片精确匹配
            for mid in (1, 5, 12, total_frames - 2):
                tail_slice = await replay_ag_ui_frames(db, run_id, after=mid, limit=200)
                assert [f["sequence"] for f in tail_slice] == list(range(mid + 1, total_frames + 1))
                assert full_frames[:mid] + tail_slice == full_frames

                bounded = await replay_ag_ui_frames(db, run_id, after=mid, through=min(mid + 5, total_frames), limit=200)
                assert bounded == full_frames[mid : min(mid + 5, total_frames)]

        # 3. 通过真实 HTTP SSE 接口验证：任意中点 Last-Event-ID 在【缓冲命中】与【缓冲清空回退 PG】两种情况下完全一致
        mid_cursor = 10
        resp_hit = await env.client.get(
            f"/api/v2/runs/{run_id}/stream",
            headers={**env.auth("user"), "Last-Event-ID": f"{run_id}:{mid_cursor}"},
        )
        assert resp_hit.status_code == 200
        hit_frames = _parse_sse_protocol_frames([resp_hit.text])
        assert [seq for seq, _ in hit_frames] == list(range(mid_cursor + 1, total_frames + 1))

        # 清空本地流缓冲，强制走 PG 折叠行展开回退路径
        bus_module._LOCAL_STREAMS.clear()
        resp_fallback = await env.client.get(
            f"/api/v2/runs/{run_id}/stream",
            headers={**env.auth("user"), "Last-Event-ID": f"{run_id}:{mid_cursor}"},
        )
        assert resp_fallback.status_code == 200
        fallback_frames = _parse_sse_protocol_frames([resp_fallback.text])
        assert [seq for seq, _ in fallback_frames] == list(range(mid_cursor + 1, total_frames + 1))

        # 拼接前 mid_cursor 帧 + 续传帧，文本与完整原文完全一致
        prefix_text = "".join(
            f["event"]["delta"] for f in full_frames[:mid_cursor] if f["event"].get("type") == "TEXT_MESSAGE_CONTENT"
        )
        hit_suffix = "".join(ev["delta"] for _, ev in hit_frames if ev.get("type") == "TEXT_MESSAGE_CONTENT")
        fb_suffix = "".join(ev["delta"] for _, ev in fallback_frames if ev.get("type") == "TEXT_MESSAGE_CONTENT")
        assert prefix_text + hit_suffix == expected_text
        assert prefix_text + fb_suffix == expected_text


@pytest.mark.anyio
async def test_live_cursor_upper_bound_includes_buffered_tail_before_pg_commit(tmp_path: Path) -> None:
    """增量帧仍在流缓冲尚未落库 PG 时，build_run_stream 游标上界取 max(PG, buffer)，中点重连不报 400。"""
    register_ag_ui_delivery_hook()
    bus_module._LOCAL_STREAMS.clear()
    async with v2_test_env(tmp_path, db_name="live_cursor.db") as env:
        async with env.sessions.begin() as db:
            run = await create_run(db, 2, input_text="在途缓冲重连测试")
            run.session_id = "sess-live-cursor"
            await db.flush()
            claimed = await claim_run(db, run.id)
            assert claimed.lease_token is not None
            run_id, attempt = run.id, attempt_from_run(claimed)

        bridge = AGUIEventBridge(
            sessions=env.sessions,
            run_id=run_id,
            thread_id="sess-live-cursor",
            protocol_run_id=run_id,
            attempt=attempt,
            flush_interval_ms=0,
            flush_max_chars=64,
            redis_enabled=False,
        )
        await bridge.start()
        await bridge.push(PartStartEvent(index=0, part=TextPart(content="A0")))
        for idx in range(1, 8):
            await bridge.push(PartDeltaEvent(index=0, delta=TextPartDelta(content_delta=f"A{idx}")))

        # 等待在途帧进入流缓冲（尚未落 PG）
        for _ in range(50):
            if await bus_module.buffered_tail_seq(run_id, redis_enabled=False) >= 10:
                break
            await asyncio.sleep(0.01)

        async with env.sessions() as db:
            pg_seq = await max_ag_ui_seq(db, run_id)
            buf_seq = await bus_module.buffered_tail_seq(run_id, redis_enabled=False)
            assert buf_seq > pg_seq

        # 用大于 PG 序号但 <= 缓冲尾序号的 Last-Event-ID 重连，应成功并续传后续帧
        mid_after = pg_seq + 3
        assert mid_after < buf_seq

        async def _finish_soon() -> None:
            await asyncio.sleep(0.05)
            full_text = "".join(f"A{i}" for i in range(8))
            await bridge.push(PartEndEvent(index=0, part=TextPart(content=full_text)))
            await bridge.close()
            async with env.sessions.begin() as fin_db:
                await complete_run(fin_db, run_id, attempt, final_text=full_text)

        finisher = asyncio.create_task(_finish_soon())
        resp = await env.client.get(
            f"/api/v2/runs/{run_id}/stream",
            headers={**env.auth("user"), "Last-Event-ID": f"{run_id}:{mid_after}"},
        )
        await finisher
        assert resp.status_code == 200
        frames = _parse_sse_protocol_frames([resp.text])
        seqs = [seq for seq, _ in frames]
        assert seqs[0] == mid_after + 1
        assert seqs == list(range(mid_after + 1, seqs[-1] + 1))
        assert frames[-1][1]["type"] == "RUN_FINISHED"


@pytest.mark.anyio
async def test_indexed_ag_ui_seq_single_track_and_batch_parity(tmp_path: Path) -> None:
    """ag_ui_seq 单轨索引查询验证：普通行与折叠块均严格按 ag_ui_seq 连续展开，未回填 NULL 行不再被双读兜底。"""
    async with v2_test_env(tmp_path, db_name="ag_ui_single.db", login_users=False) as env:
        async with env.sessions.begin() as db:
            plain_run = await create_run(db, 2, input_text="普通行运行")
            modern_run = await create_run(db, 2, input_text="折叠运行")
            ts = int(time.time() * 1000)

            plain_events = [
                {"type": "RUN_STARTED", "threadId": plain_run.thread_id, "runId": plain_run.id, "timestamp": ts, "protocolVersion": "1.0"},
                {"type": "TEXT_MESSAGE_START", "messageId": "m-plain", "role": "assistant", "timestamp": ts},
                {"type": "TEXT_MESSAGE_CONTENT", "messageId": "m-plain", "delta": "单轨", "timestamp": ts},
                {"type": "TEXT_MESSAGE_CONTENT", "messageId": "m-plain", "delta": "流式", "timestamp": ts},
                {"type": "TEXT_MESSAGE_END", "messageId": "m-plain", "timestamp": ts},
                {"type": "RUN_FINISHED", "threadId": plain_run.thread_id, "runId": plain_run.id, "timestamp": ts, "outcome": {"type": "success"}},
            ]
            start_seq = await allocate_event_sequences(db, plain_run.id, len(plain_events) + 1)
            for idx, ev in enumerate(plain_events):
                db.add(
                    AgentRunEvent(
                        run_id=plain_run.id,
                        sequence=start_seq + idx,
                        protocol_version=1,
                        event_type=ev["type"],
                        state=RunState.RUNNING,
                        content=ev.get("delta"),
                        details=ev,
                        ag_ui_seq=idx + 1,
                        ag_ui_chunks=None,
                    )
                )
            # 额外插入一条 ag_ui_seq=None 的历史遗留噪声行，验证单轨查询不再做 NULL 探测兜底
            db.add(
                AgentRunEvent(
                    run_id=plain_run.id,
                    sequence=start_seq + len(plain_events),
                    protocol_version=1,
                    event_type="TEXT_MESSAGE_CONTENT",
                    state=RunState.RUNNING,
                    content="未回填噪声",
                    details={"type": "TEXT_MESSAGE_CONTENT", "messageId": "m-plain", "delta": "未回填噪声", "timestamp": ts},
                    ag_ui_seq=None,
                    ag_ui_chunks=None,
                )
            )

            modern_start_seq = await allocate_event_sequences(db, modern_run.id, 4)
            db.add_all(
                [
                    AgentRunEvent(
                        run_id=modern_run.id,
                        sequence=modern_start_seq,
                        protocol_version=1,
                        event_type="RUN_STARTED",
                        state=RunState.RUNNING,
                        details={"type": "RUN_STARTED", "threadId": modern_run.thread_id, "runId": modern_run.id, "timestamp": ts, "protocolVersion": "1.0"},
                        ag_ui_seq=1,
                        ag_ui_chunks=None,
                    ),
                    AgentRunEvent(
                        run_id=modern_run.id,
                        sequence=modern_start_seq + 1,
                        protocol_version=1,
                        event_type="TEXT_MESSAGE_START",
                        state=RunState.RUNNING,
                        details={"type": "TEXT_MESSAGE_START", "messageId": "m-mod", "role": "assistant", "timestamp": ts},
                        ag_ui_seq=2,
                        ag_ui_chunks=None,
                    ),
                    AgentRunEvent(
                        run_id=modern_run.id,
                        sequence=modern_start_seq + 2,
                        protocol_version=1,
                        event_type="TEXT_MESSAGE_CONTENT",
                        state=RunState.RUNNING,
                        content="新版折叠文本",
                        details={"type": "TEXT_MESSAGE_CONTENT", "messageId": "m-mod", "delta": "新版折叠文本", "timestamp": ts},
                        ag_ui_seq=5,
                        ag_ui_chunks={"start": 3, "lens": [2, 2, 2]},
                    ),
                    AgentRunEvent(
                        run_id=modern_run.id,
                        sequence=modern_start_seq + 3,
                        protocol_version=1,
                        event_type="TEXT_MESSAGE_END",
                        state=RunState.RUNNING,
                        details={"type": "TEXT_MESSAGE_END", "messageId": "m-mod", "timestamp": ts},
                        ag_ui_seq=6,
                        ag_ui_chunks=None,
                    ),
                ]
            )
            plain_id, modern_id = plain_run.id, modern_run.id

        async with env.sessions() as db:
            assert await max_ag_ui_seq(db, plain_id) == 6
            assert await max_ag_ui_seq(db, modern_id) == 6
            assert await max_ag_ui_seqs_batch(db, [plain_id, modern_id]) == {plain_id: 6, modern_id: 6}

            plain_frames = await replay_ag_ui_frames(db, plain_id, after=0, limit=200)
            assert [f["sequence"] for f in plain_frames] == [1, 2, 3, 4, 5, 6]
            assert [f["event"]["delta"] for f in plain_frames if f["event"]["type"] == "TEXT_MESSAGE_CONTENT"] == ["单轨", "流式"]

            plain_mid = await replay_ag_ui_frames(db, plain_id, after=3, limit=2)
            assert [f["sequence"] for f in plain_mid] == [4, 5]

            modern_frames = await load_ag_ui_frames(db, modern_id)
            assert [f["sequence"] for f in modern_frames] == [1, 2, 3, 4, 5, 6]
            assert [f["event"]["delta"] for f in modern_frames if f["event"]["type"] == "TEXT_MESSAGE_CONTENT"] == ["新版", "折叠", "文本"]

            by_runs = await load_ag_ui_frames_by_runs(db, [plain_id, modern_id])
            assert by_runs[plain_id] == plain_frames
            assert by_runs[modern_id] == modern_frames
            assert set(by_runs.keys()) == {plain_id, modern_id}
            # 确认返回的是纯值且不污染数据库行
            refreshed_row = await db.scalar(
                select(AgentRunEvent).where(
                    AgentRunEvent.run_id == modern_id,
                    AgentRunEvent.event_type == "TEXT_MESSAGE_CONTENT",
                    AgentRunEvent.event_type.in_(STANDARD_AG_UI_EVENT_TYPES),
                )
            )
            assert refreshed_row is not None
            assert refreshed_row.details["delta"] == "新版折叠文本"


@pytest.mark.anyio
async def test_execution_phase_projections_and_waiting_human_vs_subagents(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    """方案 1.2 全生命周期阶段投影：精准区分 waiting_human / waiting_subagents / sleeping 及 SSE 推送。"""
    register_ag_ui_delivery_hook()
    bus_module._LOCAL_STREAMS.clear()
    async with v2_test_env(tmp_path, db_name="phases.db") as env:
        # 1. queued -> preparing -> thinking -> tool_executing -> compacting -> waiting_human -> preparing -> finishing -> terminal
        async with env.sessions.begin() as db:
            run = await create_run(db, 2, input_text="测试执行阶段")
            assert run.execution_phase == RunExecutionPhase.QUEUED.value
            assert run.active_interrupt_kind is None

            claimed = await claim_run(db, run.id)
            assert claimed.execution_phase == RunExecutionPhase.PREPARING.value
            assert claimed.active_interrupt_kind is None
            assert claimed.lease_token is not None
            attempt = attempt_from_run(claimed)

            assert await set_run_execution_phase(db, run.id, attempt, RunExecutionPhase.THINKING) is True
            await db.refresh(claimed)
            assert claimed.execution_phase == RunExecutionPhase.THINKING.value

            assert await set_run_execution_phase(db, run.id, attempt, RunExecutionPhase.TOOL_EXECUTING) is True
            assert await set_run_execution_phase(db, run.id, attempt, RunExecutionPhase.COMPACTING) is True
            await db.refresh(claimed)
            assert claimed.execution_phase == RunExecutionPhase.COMPACTING.value

            # 工具审批中断 -> waiting_human + active_interrupt_kind="tool_approval"
            interrupt = await create_interrupt_request(
                db,
                run.id,
                attempt,
                "cp-human",
                kind=InterruptKind.TOOL_APPROVAL,
                payload={"actions": [{"call_id": "c1", "name": "write_file"}]},
            )
            await db.refresh(claimed)
            assert claimed.state == RunState.INTERRUPTED
            assert claimed.execution_phase == RunExecutionPhase.WAITING_HUMAN.value
            assert claimed.active_interrupt_kind == InterruptKind.TOOL_APPROVAL.value

            out_interrupted = RunOut.from_run(claimed, 1, interrupt_kind=InterruptKind.TOOL_APPROVAL, pending_interrupt_id=interrupt.id)
            assert out_interrupted.execution_phase == RunExecutionPhase.WAITING_HUMAN.value
            assert out_interrupted.active_interrupt_kind == InterruptKind.TOOL_APPROVAL.value

            # 处置中断并恢复 -> preparing + 清空 active_interrupt_kind
            interrupt.state = InterruptState.RESOLVED
            interrupt.resolution = {"decision": "approve"}
            await db.flush()
            resumed = await resume_interrupted_run(db, run.id)
            assert resumed.state == RunState.RUNNING
            assert resumed.execution_phase == RunExecutionPhase.PREPARING.value
            assert resumed.active_interrupt_kind is None
            assert resumed.lease_token is not None
            attempt2 = attempt_from_run(resumed)

            # 委派中断 -> waiting_subagents + active_interrupt_kind="delegation"
            del_interrupt = await create_interrupt_request(
                db,
                run.id,
                attempt2,
                "cp-delegation",
                kind=InterruptKind.DELEGATION,
                payload={"child_run_ids": ["child-1"]},
            )
            await db.refresh(resumed)
            assert resumed.state == RunState.INTERRUPTED
            assert resumed.execution_phase == RunExecutionPhase.WAITING_SUBAGENTS.value
            assert resumed.active_interrupt_kind == InterruptKind.DELEGATION.value

            # 恢复后验证 cancel_requested -> finishing -> terminal 并清空 active_interrupt_kind
            del_interrupt.state = InterruptState.RESOLVED
            del_interrupt.resolution = {"decision": "resolve"}
            await db.flush()
            resumed2 = await resume_interrupted_run(db, run.id)
            assert resumed2.execution_phase == RunExecutionPhase.PREPARING.value
            assert resumed2.active_interrupt_kind is None
            assert resumed2.lease_token is not None
            attempt3 = attempt_from_run(resumed2)

            cancelling = await request_cancel(db, run.id, 2)
            assert cancelling.state == RunState.CANCEL_REQUESTED
            assert cancelling.execution_phase == RunExecutionPhase.FINISHING.value
            assert cancelling.active_interrupt_kind is None
            # cancel_requested 期间不允许倒退回 thinking
            assert await set_run_execution_phase(db, run.id, attempt3, RunExecutionPhase.THINKING) is False

            cancelled = await acknowledge_cancel(db, run.id, attempt3)
            assert cancelled.state == RunState.CANCELLED
            assert cancelled.execution_phase == RunExecutionPhase.TERMINAL.value
            assert cancelled.active_interrupt_kind is None

        # 2. 验证 pause_for_interrupt 对 timer / external_event -> sleeping 与 user_question -> waiting_human
        async with env.sessions.begin() as db:
            r_sleep = await create_run(db, 2, input_text="定时休眠测试")
            c_sleep = await claim_run(db, r_sleep.id)
            assert c_sleep.lease_token is not None
            paused_timer = await pause_for_interrupt(db, r_sleep.id, attempt_from_run(c_sleep), "cp-timer", interrupt_kind="timer")
            assert paused_timer.execution_phase == RunExecutionPhase.SLEEPING.value
            assert paused_timer.active_interrupt_kind == "timer"

            r_ext = await create_run(db, 2, input_text="外部事件休眠测试")
            c_ext = await claim_run(db, r_ext.id)
            assert c_ext.lease_token is not None
            paused_ext = await pause_for_interrupt(db, r_ext.id, attempt_from_run(c_ext), "cp-ext", interrupt_kind="external_event")
            assert paused_ext.execution_phase == RunExecutionPhase.SLEEPING.value
            assert paused_ext.active_interrupt_kind == "external_event"

            r_q = await create_run(db, 2, input_text="用户提问中断测试")
            c_q = await claim_run(db, r_q.id)
            assert c_q.lease_token is not None
            paused_q = await pause_for_interrupt(db, r_q.id, attempt_from_run(c_q), "cp-q", interrupt_kind=InterruptKind.USER_QUESTION)
            assert paused_q.execution_phase == RunExecutionPhase.WAITING_HUMAN.value
            assert paused_q.active_interrupt_kind == InterruptKind.USER_QUESTION.value

        # 3. 验证 SSE 在 execution_phase 变更时主动推送 y-point.run-state 与 y-point.subagent-state（即使 run.state 保持 running 不变）
        async def _always_valid_auth(*args, **kwargs) -> bool:
            return True

        monkeypatch.setattr(sse_module, "verify_auth_session", _always_valid_auth)
        async with env.sessions.begin() as db:
            r_sse = await create_run(db, 2, input_text="SSE 阶段推送测试")
            c_sse = await claim_run(db, r_sse.id)
            assert c_sse.lease_token is not None
            sse_run_id, sse_attempt = r_sse.id, attempt_from_run(c_sse)

            r_child = await create_run(db, 2, parent_run_id=sse_run_id, input_text="子代理阶段推送测试")
            c_child = await claim_run(db, r_child.id)
            assert c_child.lease_token is not None
            child_id, child_attempt = r_child.id, attempt_from_run(c_child)

        # 同时校验 HTTP RunOut 详情接口携带 execution_phase 与 active_interrupt_kind
        detail_resp = await env.client.get(f"/api/v2/runs/{sse_run_id}", headers=env.auth("user"))
        assert detail_resp.status_code == 200
        detail_body = detail_resp.json()
        assert detail_body["execution_phase"] == "preparing"
        assert detail_body["active_interrupt_kind"] is None

        async with env.sessions() as db:
            actor = await db.get(Admin, 2)
            assert actor is not None
            resp = await sse_module.build_run_stream(
                sse_run_id,
                _make_fake_request("fake-sess", time.time() + 300.0),  # type: ignore[arg-type]
                actor,
                db,
                include_children=True,
                redis_enabled=False,
            )
            iterator = resp.body_iterator.__aiter__()
            init_chunks = [
                await asyncio.wait_for(iterator.__anext__(), timeout=2.0),
                await asyncio.wait_for(iterator.__anext__(), timeout=2.0),
            ]
            first_states = _parse_sse_named_events(init_chunks, "y-point.run-state")
            first_sub_states = _parse_sse_named_events(init_chunks, "y-point.subagent-state")
            assert len(first_states) == 1
            assert first_states[0]["state"] == "running"
            assert first_states[0]["execution_phase"] == "preparing"
            assert len(first_sub_states) == 1
            assert first_sub_states[0]["id"] == child_id
            assert first_sub_states[0]["execution_phase"] == "preparing"

            # 仅变更主运行与子运行的 execution_phase 并触发 PG 同步通知
            async with env.sessions.begin() as upd_db:
                assert await set_run_execution_phase(upd_db, sse_run_id, sse_attempt, RunExecutionPhase.THINKING) is True
                assert await set_run_execution_phase(upd_db, child_id, child_attempt, RunExecutionPhase.TOOL_EXECUTING) is True
            await bus_module.notify_run_event(sse_run_id, sequence=2, redis_enabled=False)

            upd_chunks = [
                await asyncio.wait_for(iterator.__anext__(), timeout=2.0),
                await asyncio.wait_for(iterator.__anext__(), timeout=2.0),
            ]
            second_states = _parse_sse_named_events(upd_chunks, "y-point.run-state")
            second_sub_states = _parse_sse_named_events(upd_chunks, "y-point.subagent-state")
            assert len(second_states) == 1
            assert second_states[0]["state"] == "running"
            assert second_states[0]["execution_phase"] == "thinking"
            assert len(second_sub_states) == 1
            assert second_sub_states[0]["id"] == child_id
            assert second_sub_states[0]["execution_phase"] == "tool_executing"
            await iterator.aclose()


@pytest.mark.anyio
async def test_bus_o1_tail_seq_incremental_read_and_blackboard_revisions(monkeypatch: pytest.MonkeyPatch) -> None:
    """验证 bus.py Redis O(1) tail_seq 游标、尾部增量读取避免全流 XRANGE 与黑板修订号总线（Redis + 本地回退）。"""

    class _FakePipe:
        def __init__(self, client: "_FakeRedis") -> None:
            self._client = client
            self._ops: list[tuple] = []

        async def __aenter__(self) -> "_FakePipe":
            return self

        async def __aexit__(self, *_exc) -> None:
            return None

        def xadd(self, key: str, fields: dict, **_kw) -> None:
            self._ops.append(("xadd", key, dict(fields)))

        def expire(self, key: str, ttl: int) -> None:
            self._ops.append(("expire", key, ttl))

        def set(self, key: str, val: str, ex: int | None = None) -> None:
            self._ops.append(("set", key, val, ex))

        def publish(self, channel: str, msg: str) -> None:
            self._ops.append(("publish", channel, msg))

        def incr(self, key: str) -> None:
            self._ops.append(("incr", key))

        async def execute(self) -> list:
            out: list = []
            for op in self._ops:
                kind = op[0]
                if kind == "xadd":
                    _, key, fields = op
                    stream = self._client.streams.setdefault(key, [])
                    eid = f"{len(stream) + 1}-0"
                    stream.append((eid, fields))
                    out.append(eid)
                elif kind == "expire":
                    _, key, ttl = op
                    self._client.ttls[key] = ttl
                    out.append(True)
                elif kind == "set":
                    _, key, val, ex = op
                    self._client.kv[key] = val
                    if ex is not None:
                        self._client.ttls[key] = ex
                    out.append(True)
                elif kind == "publish":
                    out.append(1)
                elif kind == "incr":
                    _, key = op
                    nxt = int(self._client.kv.get(key, 0)) + 1
                    self._client.kv[key] = str(nxt)
                    out.append(nxt)
            return out

    class _FakeRedis:
        def __init__(self) -> None:
            self.streams: dict[str, list[tuple[str, dict]]] = {}
            self.kv: dict[str, str] = {}
            self.ttls: dict[str, int] = {}
            self.xrange_calls = 0
            self.xrevrange_counts: list[int | None] = []
            self.get_calls = 0

        def pipeline(self, transaction: bool = False) -> _FakePipe:
            del transaction
            return _FakePipe(self)

        async def get(self, key: str) -> str | None:
            self.get_calls += 1
            return self.kv.get(key)

        async def xrevrange(self, key: str, _max: str = "+", _min: str = "-", count: int | None = None):
            self.xrevrange_counts.append(count)
            entries = list(reversed(self.streams.get(key, [])))
            return entries[:count] if count is not None else entries

        async def xrange(self, key: str, _min: str = "-", _max: str = "+", count: int | None = None):
            self.xrange_calls += 1
            entries = list(self.streams.get(key, []))
            return entries[:count] if count is not None else entries

    fake_redis = _FakeRedis()

    async def _get_fake_pool():
        return fake_redis

    monkeypatch.setattr(bus_module, "get_redis_pool", _get_fake_pool)

    run_id = "run-o1-cursor"
    for seq in range(1, 51):
        await bus_module.publish_ag_ui_frame(
            run_id,
            seq,
            seq - 1,
            {"type": "TEXT_MESSAGE_CONTENT", "delta": f"d{seq}"},
            redis_enabled=True,
        )

    # 1) buffered_tail_seq 命中单键 GET（O(1)，零 XRANGE / XREVRANGE）
    tail = await bus_module.buffered_tail_seq(run_id, redis_enabled=True)
    assert tail == 50
    assert fake_redis.get_calls == 1
    assert fake_redis.xrange_calls == 0
    assert fake_redis.xrevrange_counts == []

    # 2) 单键丢失时仅逆向扫最近 8 条（O(1)），绝不扫全流
    fake_redis.kv.pop(bus_module.run_tail_seq_key(run_id), None)
    tail_fallback = await bus_module.buffered_tail_seq(run_id, redis_enabled=True)
    assert tail_fallback == 50
    assert fake_redis.xrevrange_counts == [8]

    # 3) read_buffered_frames_after 尾部已追平时 O(1) 短路返回空列表，增量拉取仅用小窗口 XREVRANGE 不走全流 XRANGE
    fake_redis.kv[bus_module.run_tail_seq_key(run_id)] = "50"
    fake_redis.xrevrange_counts.clear()
    assert await bus_module.read_buffered_frames_after(run_id, after=50, redis_enabled=True) == []
    assert fake_redis.xrange_calls == 0 and fake_redis.xrevrange_counts == []

    delta_frames = await bus_module.read_buffered_frames_after(run_id, after=46, redis_enabled=True)
    assert [f["sequence"] for f in delta_frames] == [47, 48, 49, 50]
    assert fake_redis.xrange_calls == 0
    assert fake_redis.xrevrange_counts == [32]

    # 4) 黑板修订号总线：Redis 模式走 INCR + EXPIRE 3600 / GET；无 Redis 时走有界本地字典
    assert await bus_module.get_blackboard_revision("session:s1", redis_enabled=True) == 0
    assert await bus_module.bump_blackboard_revision("session:s1", redis_enabled=True) == 1
    assert await bus_module.bump_blackboard_revision("session:s1", redis_enabled=True) == 2
    assert await bus_module.get_blackboard_revision("session:s1", redis_enabled=True) == 2
    assert fake_redis.ttls["ypoint:blackboard:rev:session:s1"] == 3600

    bus_module._LOCAL_BLACKBOARD_REVISIONS.clear()
    assert await bus_module.get_blackboard_revision("session:local-1", redis_enabled=False) == 0
    assert await bus_module.bump_blackboard_revision("session:local-1", redis_enabled=False) == 1
    assert await bus_module.get_blackboard_revision("session:local-1", redis_enabled=False) == 1
