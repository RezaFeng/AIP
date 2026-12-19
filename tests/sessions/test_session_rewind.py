# -*- coding: utf-8 -*-
"""个人会话原地回退（POST /api/v2/sessions/{session_id}/rewind）集成测试。"""

from datetime import timedelta
from pathlib import Path
from uuid import uuid4

import pytest
from sqlalchemy import select

from app.core.enums.artifact import ArtifactState
from app.core.enums.common import UserRole
from app.core.enums.run import RunState
from app.models.artifact import Artifact
from app.models.base import shanghai_now
from app.models.run import AgentRun, AgentRunMessage, RunStepSnapshot
from app.models.session import AgentSession
from app.services.artifacts.store import stage_generated_artifact
from app.services.runtime.steps import load_latest_thread_snapshot
from app.services.runtime.execution import execute_text_run
from app.services.runtime.attempts import claim_run
from tests.support.artifacts import presigned_upload_file
from tests.support.models import ScriptedChatModel, ai_text
from tests.support.v2 import TestUserSpec, v2_test_env


async def _submit_and_run(
    client,
    sessions,
    headers: dict[str, str],
    session_id: str,
    input_text: str,
    reply_text: str,
    *,
    artifact_ids: list[str] | None = None,
) -> str:
    payload: dict[str, object] = {"input_text": input_text}
    if artifact_ids:
        payload["artifact_ids"] = artifact_ids
        payload["context_artifact_ids"] = artifact_ids
    resp = await client.post(
        f"/api/v2/sessions/{session_id}/runs",
        headers={**headers, "Idempotency-Key": str(uuid4())},
        json=payload,
    )
    assert resp.status_code == 201, resp.text
    run_id = resp.json()["id"]
    run = await execute_text_run(sessions, run_id, ScriptedChatModel([ai_text(reply_text)]))
    assert run.state == RunState.COMPLETED
    return run_id


@pytest.mark.anyio
async def test_rewind_middle_turn_restores_checkpoint_hides_artifacts_and_preserves_uploads(tmp_path: Path) -> None:
    """回退中间轮次：软删除目标及后续轮次/子运行/消息/快照，回拨检查点与摘要，保留 S3 产物与上传附件。"""
    async with v2_test_env(
        tmp_path,
        db_name="rewind-middle.db",
        users=(
            TestUserSpec(id=1, username="rw-owner", role=UserRole.USER),
            TestUserSpec(id=2, username="rw-other", role=UserRole.USER),
        ),
        seed_default_model=True,
        seed_default_agent=True,
    ) as env:
        client = env.client
        h1 = env.auth("rw-owner")
        h2 = env.auth("rw-other")

        created = await client.post("/api/v2/sessions", headers=h1, json={"title": "三轮对话"})
        assert created.status_code == 201, created.text
        sid = created.json()["id"]
        version = created.json()["version"]

        # 上传一份私有附件，用于 Turn 2 并在回退后于新轮次继续复用
        upload = await presigned_upload_file(client, h1, "input.txt", b"hello-attachment")
        upload_id = upload["id"]

        run1_id = await _submit_and_run(client, env.sessions, h1, sid, "第一轮问题", "第一轮回答")
        run2_id = await _submit_and_run(
            client,
            env.sessions,
            h1,
            sid,
            "第二轮问题",
            "第二轮回答",
            artifact_ids=[upload_id],
        )
        run3_id = await _submit_and_run(client, env.sessions, h1, sid, "第三轮问题", "第三轮回答")

        # 为 Turn 1 与 Turn 2 各落盘一份正式交付物，并为 Turn 2 造一条已完成子代理运行
        async with env.sessions.begin() as db:
            run1 = await db.get(AgentRun, run1_id)
            run2 = await db.get(AgentRun, run2_id)
            assert run1 is not None and run2 is not None
            run1_cp = run1.checkpoint_id
            assert run1_cp is not None
            run1.state = RunState.RUNNING
            run1.lease_token = "lease-1"
            run1.lease_expires_at = shanghai_now(naive=True) + timedelta(minutes=5)
            run2.state = RunState.RUNNING
            run2.lease_token = "lease-2"
            run2.lease_expires_at = shanghai_now(naive=True) + timedelta(minutes=5)
            child_run_id = str(uuid4())
            db.add(
                AgentRun(
                    id=child_run_id,
                    owner_id=1,
                    session_id=sid,
                    parent_run_id=run2_id,
                    thread_id=str(uuid4()),
                    state=RunState.COMPLETED,
                    version=1,
                    is_deleted=0,
                    status=1,
                )
            )
        art1 = await stage_generated_artifact(env.sessions, run1_id, 1, "lease-1", "r1.md", b"# r1", publish_ready=True, source_path="output/r1.md")
        art2 = await stage_generated_artifact(env.sessions, run2_id, 1, "lease-2", "r2.md", b"# r2", publish_ready=True, source_path="output/r2.md")
        async with env.sessions.begin() as db:
            for rid in (run1_id, run2_id):
                r = await db.get(AgentRun, rid)
                assert r is not None
                r.state = RunState.COMPLETED
                r.lease_token = None

        # 跨用户回退拒绝 404；传入子代理 run_id 拒绝 404
        assert (await client.post(f"/api/v2/sessions/{sid}/rewind", headers=h2, json={"before_run_id": run2_id})).status_code == 404
        assert (await client.post(f"/api/v2/sessions/{sid}/rewind", headers=h1, json={"before_run_id": child_run_id})).status_code == 404

        latest_sess = await client.get(f"/api/v2/sessions/{sid}", headers=h1)
        assert latest_sess.status_code == 200
        version = latest_sess.json()["version"]

        # 过期 If-Match 拒绝 412
        stale = await client.post(
            f"/api/v2/sessions/{sid}/rewind",
            headers={**h1, "If-Match": f'"v{version + 99}"'},
            json={"before_run_id": run2_id},
        )
        assert stale.status_code == 412, stale.text

        # 执行回退至 Turn 2 之前
        rewound = await client.post(
            f"/api/v2/sessions/{sid}/rewind",
            headers={**h1, "If-Match": f'"v{version}"'},
            json={"before_run_id": run2_id},
        )
        assert rewound.status_code == 200, rewound.text
        data = rewound.json()
        assert data["rewound_run_ids"] == [run2_id, run3_id]
        assert data["rewound_child_run_ids"] == [child_run_id]
        assert data["restored_checkpoint_id"] == run1_cp
        assert data["workspace_preserved"] is True
        assert data["session"]["version"] == version + 1
        assert rewound.headers["etag"] == f'"v{version + 1}"'
        assert "第一轮回答" in (data["session"]["last_reply_preview"] or "")

        # 消息历史仅剩 Turn 1
        msgs = await client.get(f"/api/v2/sessions/{sid}/messages", headers=h1)
        assert msgs.status_code == 200
        assert [m["content"] for m in msgs.json()["items"]] == ["第一轮问题", "第一轮回答"]

        # 会话文件面板仅保留 Turn 1 的交付物，Turn 2 交付物不再显示，但 S3/Artifact 行未被物理删除
        files = await client.get(f"/api/v2/sessions/{sid}/files", headers=h1)
        assert files.status_code == 200
        assert [f["filename"] for f in files.json()] == ["r1.md"]

        async with env.sessions() as db:
            sess_row = await db.get(AgentSession, sid)
            assert sess_row is not None and sess_row.committed_checkpoint_id == run1_cp
            art1_row = await db.get(Artifact, art1.id)
            art2_row = await db.get(Artifact, art2.id)
            upload_row = await db.get(Artifact, upload_id)
            assert art1_row is not None and art1_row.is_deleted == 0
            assert art2_row is not None and art2_row.is_deleted == 0 and art2_row.state == ArtifactState.READY
            assert upload_row is not None and upload_row.is_deleted == 0 and upload_row.state == ArtifactState.READY
            # Turn 2 / Turn 3 的步骤快照与消息均已软删除
            remaining_snaps = list(
                (await db.scalars(select(RunStepSnapshot).where(RunStepSnapshot.run_id.in_([run2_id, run3_id]), RunStepSnapshot.is_deleted == 0))).all()
            )
            assert remaining_snaps == []
            remaining_msgs = list(
                (await db.scalars(select(AgentRunMessage).where(AgentRunMessage.run_id.in_([run2_id, run3_id]), AgentRunMessage.is_deleted == 0))).all()
            )
            assert remaining_msgs == []

        # 重新提交编辑后的问题，继续复用之前的上传附件
        run4_id = await _submit_and_run(
            client,
            env.sessions,
            h1,
            sid,
            "第二轮（改写后）",
            "改写后的新回答",
            artifact_ids=[upload_id],
        )
        assert run4_id not in (run2_id, run3_id)
        msgs_after = await client.get(f"/api/v2/sessions/{sid}/messages", headers=h1)
        assert [m["content"] for m in msgs_after.json()["items"]] == [
            "第一轮问题",
            "第一轮回答",
            "第二轮（改写后）",
            "改写后的新回答",
        ]


@pytest.mark.anyio
async def test_rewind_first_turn_clears_checkpoint_and_does_not_leak_task_list(tmp_path: Path) -> None:
    """回退第 1 轮：committed_checkpoint_id 归零、无残留线程快照，且不向新运行泄漏旧 task_list。"""
    async with v2_test_env(
        tmp_path,
        db_name="rewind-first.db",
        users=(TestUserSpec(id=1, username="rw-first", role=UserRole.USER),),
        seed_default_model=True,
        seed_default_agent=True,
    ) as env:
        client = env.client
        h1 = env.auth("rw-first")
        created = await client.post("/api/v2/sessions", headers=h1, json={"title": "首轮回退"})
        sid = created.json()["id"]
        thread_id = created.json()["thread_id"]

        run1_id = await _submit_and_run(client, env.sessions, h1, sid, "原始首问", "原始首答")
        async with env.sessions.begin() as db:
            run1 = await db.get(AgentRun, run1_id)
            assert run1 is not None
            run1.task_list = {"version": 1, "items": [{"id": "t1", "title": "旧任务", "status": "in_progress"}]}

        resp = await client.post(f"/api/v2/sessions/{sid}/rewind", headers=h1, json={"before_run_id": run1_id})
        assert resp.status_code == 200, resp.text
        body = resp.json()
        assert body["restored_checkpoint_id"] is None
        assert body["rewound_run_ids"] == [run1_id]
        assert body["session"]["last_reply_preview"] is None

        async with env.sessions() as db:
            assert await load_latest_thread_snapshot(db, thread_id) is None

        # 新提交首轮运行不应继承已回退运行的 task_list
        run2_id = await _submit_and_run(client, env.sessions, h1, sid, "全新首问", "全新首答")
        async with env.sessions() as db:
            run2 = await db.get(AgentRun, run2_id)
            assert run2 is not None
            assert run2.task_list is None


@pytest.mark.anyio
async def test_rewind_guards_busy_and_archived_and_restores_fork_seed_checkpoint(tmp_path: Path) -> None:
    """校验忙碌/归档拦截，以及分叉子会话回退首轮时恢复至分叉种子检查点而非 None。"""
    async with v2_test_env(
        tmp_path,
        db_name="rewind-guards-fork.db",
        users=(TestUserSpec(id=1, username="rw-fork", role=UserRole.USER),),
        seed_default_model=True,
        seed_default_agent=True,
    ) as env:
        client = env.client
        h1 = env.auth("rw-fork")
        created = await client.post("/api/v2/sessions", headers=h1, json={"title": "源会话"})
        sid = created.json()["id"]
        run1_id = await _submit_and_run(client, env.sessions, h1, sid, "源提问", "源回答")

        # 存在未完成（queued/running）运行时禁止回退 -> 409
        queued = await client.post(
            f"/api/v2/sessions/{sid}/runs",
            headers={**h1, "Idempotency-Key": str(uuid4())},
            json={"input_text": "排队中的问题"},
        )
        assert queued.status_code == 201
        queued_run_id = queued.json()["id"]
        async with env.sessions.begin() as db:
            claimed_queued = await claim_run(db, queued_run_id)
        busy = await client.post(f"/api/v2/sessions/{sid}/rewind", headers=h1, json={"before_run_id": run1_id})
        assert busy.status_code == 409, busy.text
        # 结束运行以便测试归档与分叉
        await execute_text_run(
            env.sessions,
            queued_run_id,
            ScriptedChatModel([ai_text("第二轮回答")]),
            claimed_run=claimed_queued,
        )

        # 从 run1 步骤分叉出新会话
        steps = await client.get(f"/api/v2/runs/{run1_id}/steps", headers=h1)
        assert steps.status_code == 200
        forkable = [s for s in steps.json()["steps"] if s["forkable"]]
        assert forkable
        fork_resp = await client.post(
            f"/api/v2/runs/{run1_id}/steps/{forkable[-1]['id']}/fork",
            headers={**h1, "Idempotency-Key": str(uuid4())},
        )
        assert fork_resp.status_code == 201, fork_resp.text
        fork_sid = fork_resp.json()["id"]

        async with env.sessions() as db:
            fork_sess = await db.get(AgentSession, fork_sid)
            assert fork_sess is not None and fork_sess.committed_checkpoint_id is not None
            seed_cp = fork_sess.committed_checkpoint_id

        # 分叉子会话内不能回退来源会话的 run_id -> 404
        assert (await client.post(f"/api/v2/sessions/{fork_sid}/rewind", headers=h1, json={"before_run_id": run1_id})).status_code == 404

        # 在分叉子会话跑完一轮再回退，应恢复至 seed_cp
        fork_run_id = await _submit_and_run(client, env.sessions, h1, fork_sid, "分支新提问", "分支新回答")
        fork_rw = await client.post(f"/api/v2/sessions/{fork_sid}/rewind", headers=h1, json={"before_run_id": fork_run_id})
        assert fork_rw.status_code == 200, fork_rw.text
        assert fork_rw.json()["restored_checkpoint_id"] == seed_cp

        # 归档会话禁止回退 -> 409
        sess_detail = await client.get(f"/api/v2/sessions/{sid}", headers=h1)
        arch = await client.post(
            f"/api/v2/sessions/{sid}/update",
            headers={**h1, "If-Match": sess_detail.headers["etag"]},
            json={"archived": True},
        )
        assert arch.status_code == 200
        arch_rw = await client.post(f"/api/v2/sessions/{sid}/rewind", headers=h1, json={"before_run_id": run1_id})
        assert arch_rw.status_code == 409, arch_rw.text


@pytest.mark.anyio
async def test_rewind_withdrawn_idempotency_key_returns_409_for_json_and_sse_and_new_key_succeeds(tmp_path: Path):
    """阶段 1A：首次提交(201) → 完成 → 回退(200) → 原键 JSON/SSE 重交返回 409(request_withdrawn) → 新键提交(201 且可读)。"""
    async with v2_test_env(
        tmp_path,
        db_name="rewind-withdrawn.db",
        users=(TestUserSpec(id=1, username="rw-1a", role=UserRole.USER),),
        seed_default_model=True,
        seed_default_agent=True,
    ) as env:
        client = env.client
        h1 = env.auth("rw-1a")
        created = await client.post("/api/v2/sessions", headers=h1, json={"title": "1A 回退重交"})
        assert created.status_code == 201
        sid = created.json()["id"]

        orig_key = f"idem-rewind-{uuid4()}"
        sub1 = await client.post(
            f"/api/v2/sessions/{sid}/runs",
            headers={**h1, "Idempotency-Key": orig_key},
            json={"input_text": "首轮提问"},
        )
        assert sub1.status_code == 201, sub1.text
        run1_id = sub1.json()["id"]

        done1 = await execute_text_run(env.sessions, run1_id, ScriptedChatModel([ai_text("首轮回答")]))
        assert done1.state == RunState.COMPLETED

        rw = await client.post(f"/api/v2/sessions/{sid}/rewind", headers=h1, json={"before_run_id": run1_id})
        assert rw.status_code == 200, rw.text

        # 原键 JSON 重交 -> 409 + request_withdrawn（绝不返回已软删的不可读 Run）
        retry_json = await client.post(
            f"/api/v2/sessions/{sid}/runs",
            headers={**h1, "Idempotency-Key": orig_key},
            json={"input_text": "首轮提问"},
        )
        assert retry_json.status_code == 409, retry_json.text
        assert retry_json.json()["data"]["reason"] == "request_withdrawn"

        # 原键 SSE 开流前返回相同 409 + request_withdrawn
        retry_sse = await client.post(
            f"/api/v2/sessions/{sid}/runs",
            headers={**h1, "Idempotency-Key": orig_key, "Accept": "text/event-stream"},
            json={"input_text": "首轮提问"},
        )
        assert retry_sse.status_code == 409, retry_sse.text
        assert retry_sse.json()["data"]["reason"] == "request_withdrawn"

        # 换新键提交 -> 201 且新 Run 正常可读
        new_key = f"idem-fresh-{uuid4()}"
        sub2 = await client.post(
            f"/api/v2/sessions/{sid}/runs",
            headers={**h1, "Idempotency-Key": new_key},
            json={"input_text": "首轮提问"},
        )
        assert sub2.status_code == 201, sub2.text
        run2_id = sub2.json()["id"]
        assert run2_id != run1_id
        got = await client.get(f"/api/v2/runs/{run2_id}", headers=h1)
        assert got.status_code == 200, got.text
        assert got.json()["id"] == run2_id
