# -*- coding: utf-8 -*-
"""协作空间交付物结构化批注、跨成员重挂载、幂等性、撤回隐藏与延迟路由携带测试。"""

from __future__ import annotations

from pathlib import Path
from uuid import uuid4

import pytest
from sqlalchemy import select

from app.core.enums.common import MessageRole, UserRole
from app.core.enums.space import SpaceSenderType
from app.models.run import AgentMessageAttachment, AgentRun, AgentRunMessage
from app.models.space import CollabMessage, CollabSpace
from app.services.artifacts.access import resolve_sandbox_input_artifacts
from app.services.spaces.router import claim_due_space_routing_job
from app.services.spaces.routing_executor import execute_space_routing_job
from tests.support.artifacts import presigned_upload_file
from tests.support.v2 import TestUserSpec, v2_test_env

_USERS = (
    TestUserSpec(id=1, username="sp-alice", role=UserRole.ADMIN, nickname="Alice"),
    TestUserSpec(id=2, username="sp-bob", role=UserRole.USER, nickname="Bob"),
    TestUserSpec(id=3, username="sp-outsider", role=UserRole.USER, nickname="Outsider"),
)


@pytest.mark.anyio
async def test_space_pure_annotation_cross_member_remount_idempotency_and_withdraw(tmp_path: Path) -> None:
    """验证协作空间纯批注消息、跨成员批注群文件并自动挂载到 Run、幂等冲突、越权 404 及撤回清空批注。"""
    async with v2_test_env(
        tmp_path,
        db_name="space-annotations.db",
        users=_USERS,
        seed_default_model=True,
        seed_default_agent=True,
    ) as env:
        client = env.client
        alice_h = env.auth("sp-alice")
        bob_h = env.auth("sp-bob")
        outsider_h = env.auth("sp-outsider")

        space = (
            await client.post(
                "/api/v2/spaces",
                headers=alice_h,
                json={"title": "批注协同空间", "auto_respond_mode": "mention_only", "default_model_id": 1, "member_user_ids": [2]},
            )
        ).json()
        space_id = space["id"]

        # Alice 上传共享报告到群消息（自动归档至 CollabFile）
        shared_doc = await presigned_upload_file(client, alice_h, filename="保电预案.md", content="# 保电预案\n负荷预警阈值 90%。\n".encode("utf-8"))
        shared_art_id = shared_doc["id"]
        init_msg = await client.post(
            f"/api/v2/spaces/{space_id}/messages",
            headers={**alice_h, "Idempotency-Key": f"init-{uuid4().hex[:8]}"},
            json={"content": "请大家评审保电预案", "artifact_ids": [shared_art_id]},
        )
        assert init_msg.status_code == 201, init_msg.text

        # Outsider 私有文件用于越权 404 检查
        outsider_doc = await presigned_upload_file(client, outsider_h, filename="private.txt", content=b"private")

        # 1. 空正文且空批注 -> 422
        empty_resp = await client.post(
            f"/api/v2/spaces/{space_id}/messages",
            headers={**bob_h, "Idempotency-Key": f"empty-{uuid4().hex[:8]}"},
            json={"content": "   ", "annotations": []},
        )
        assert empty_resp.status_code == 422, empty_resp.text

        # 2. Bob 批注 Outsider 私有文件 -> 404
        unauth_resp = await client.post(
            f"/api/v2/spaces/{space_id}/messages",
            headers={**bob_h, "Idempotency-Key": f"unauth-{uuid4().hex[:8]}"},
            json={"content": "", "annotations": [{"artifact_id": outsider_doc["id"], "kind": "page", "locator": {"page": 1}, "comment": "越权"}]},
        )
        assert unauth_resp.status_code == 404, unauth_resp.text

        # 3. Bob 发送纯批注消息（content=""）并 @ 群助手，引用 Alice 上传的群文件
        ann_payload = {
            "content": "",
            "mention_space_assistant": True,
            "annotations": [
                {
                    "artifact_id": shared_art_id,
                    "kind": "text_selection",
                    "locator": {"start_line": 2, "end_line": 2},
                    "quote": "负荷预警阈值 90%",
                    "prefix": "# 保电预案\n",
                    "suffix": "。",
                    "comment": "建议下调至 85% 并补充响应等级",
                }
            ],
        }
        idem_key = f"bob-ann-{uuid4().hex[:8]}"
        post_resp = await client.post(
            f"/api/v2/spaces/{space_id}/messages",
            headers={**bob_h, "Idempotency-Key": idem_key},
            json=ann_payload,
        )
        assert post_resp.status_code == 201, post_resp.text
        created = post_resp.json()
        msg_out = created["message"]
        assert msg_out["content"] == ""
        assert len(msg_out["annotations"]) == 1
        assert msg_out["annotations"][0]["filename"] == "保电预案.md"
        assert msg_out["annotations"][0]["media_type"] == "text/markdown"
        assert msg_out["artifact_ids"] == []
        assert len(created["runs"]) == 1
        spawned_run_id = created["runs"][0]["run_id"]

        # 空间最新消息预览回退为简洁批注摘要
        async with env.sessions() as db:
            sp_row = await db.get(CollabSpace, space_id)
            assert sp_row is not None and sp_row.last_message_preview is not None
            assert sp_row.last_message_preview.startswith("批注《保电预案.md》")
            assert "建议下调至 85%" in sp_row.last_message_preview

            # 派生 Run 的用户消息保存 annotations，并自动绑定群文件附件
            run_msg = await db.scalar(select(AgentRunMessage).where(AgentRunMessage.run_id == spawned_run_id, AgentRunMessage.role == MessageRole.USER))
            assert run_msg is not None
            assert run_msg.content == ""
            assert len(run_msg.annotations) == 1
            assert run_msg.annotations[0]["comment"] == "建议下调至 85% 并补充响应等级"
            atts = list((await db.scalars(select(AgentMessageAttachment).where(AgentMessageAttachment.message_id == run_msg.id))).all())
            assert len(atts) == 1 and atts[0].artifact_id == shared_art_id and atts[0].included_in_context is True
            run_obj = await db.get(AgentRun, spawned_run_id)
            assert run_obj is not None

        # 沙箱 /input/ 自动挂载跨成员群文件
        mounted = await resolve_sandbox_input_artifacts(env.sessions, run_obj, max_input_bytes=10 * 1024 * 1024)
        assert any(name == "保电预案.md" and art.id == shared_art_id for name, art in mounted)

        # 4. 幂等重试：相同批注回放；变更批注 409
        replay_resp = await client.post(
            f"/api/v2/spaces/{space_id}/messages",
            headers={**bob_h, "Idempotency-Key": idem_key},
            json=ann_payload,
        )
        assert replay_resp.status_code == 201 and replay_resp.json()["message"]["id"] == msg_out["id"]

        conflict_resp = await client.post(
            f"/api/v2/spaces/{space_id}/messages",
            headers={**bob_h, "Idempotency-Key": idem_key},
            json={**ann_payload, "annotations": [{**ann_payload["annotations"][0], "comment": "改为 80%"}]},
        )
        assert conflict_resp.status_code == 409, conflict_resp.text

        # 5. 延迟显式路由：当存在已有空闲话题时，异步路由执行器须携带 annotations 与附件
        second_ann = await client.post(
            f"/api/v2/spaces/{space_id}/messages",
            headers={**bob_h, "Idempotency-Key": f"bob-ann2-{uuid4().hex[:8]}"},
            json={
                "content": "",
                "mention_space_assistant": True,
                "annotations": [
                    {"artifact_id": shared_art_id, "kind": "slide", "locator": {"slide": 4}, "comment": "第四页补充流程图"},
                ],
            },
        )
        assert second_ann.status_code == 201, second_ann.text
        msg2_id = second_ann.json()["message"]["id"]
        if not second_ann.json()["runs"]:
            claim = await claim_due_space_routing_job(worker_id="test-worker", sessions=env.sessions)
            assert claim is not None
            routed_runs = await execute_space_routing_job(claim, "test-worker", sessions=env.sessions)
            assert len(routed_runs) == 1
            async with env.sessions() as db:
                rm = await db.scalar(select(AgentRunMessage).where(AgentRunMessage.run_id == routed_runs[0].id, AgentRunMessage.role == MessageRole.USER))
                assert rm is not None and rm.content == "" and len(rm.annotations) == 1
                assert rm.annotations[0]["comment"] == "第四页补充流程图"
                atts2 = list((await db.scalars(select(AgentMessageAttachment).where(AgentMessageAttachment.message_id == rm.id))).all())
                assert any(a.artifact_id == shared_art_id and a.included_in_context is True for a in atts2)

        # 6. 撤回消息后对外清空 annotations
        wd_resp = await client.post(f"/api/v2/spaces/{space_id}/messages/{msg2_id}/withdraw", headers=bob_h)
        assert wd_resp.status_code == 200, wd_resp.text
        assert wd_resp.json()["withdrawn"] is True
        assert wd_resp.json()["annotations"] == []

        async with env.sessions() as db:
            raw_msg = await db.get(CollabMessage, msg_out["id"])
            assert raw_msg is not None and raw_msg.sender_type == SpaceSenderType.USER.value and len(raw_msg.annotations) == 1
