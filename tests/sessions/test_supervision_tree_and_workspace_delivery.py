# -*- coding: utf-8 -*-
"""监督树多级委派上限、防死锁槽位释放、跨会话工作区任务投递与同步委派副作用回执测试。"""

from __future__ import annotations

from dataclasses import replace
import json
from pathlib import Path
from typing import Any
from uuid import uuid4

from pydantic_ai.exceptions import CallDeferred, ModelRetry
import pytest
from sqlalchemy import select, update

from app.core.concurrency import SUBAGENT_SLOT_ACTIVE_STATES
from app.core.enums.agent import AgentWorkspaceMode
from app.core.enums.common import UserRole
from app.core.enums.model import ModelCapability
from app.core.enums.run import InterruptKind, InterruptState, RunState
from app.core.enums.tool import BuiltinCapability, ToolAuthOutcome, ToolAuthReason, ToolEffect
from app.core.security import ExecutionPrincipal, PrincipalResourceScope
from app.core.settings import AppSettings, RunRuntimeSettings
from app.models.provider import ModelCatalog
from app.models.run import AgentRun, AgentRunEvent, RunInterrupt
from app.models.session import AgentSession, SessionInboxEvent
from app.services.auth.authorization import (
    ToolAuthorizationDecision,
    ToolBinding,
    resolve_run_policy_facts,
)
from app.services.auth.delegation import Capability, CapabilityOperation, CapabilityResource
from app.services.runtime.interrupts import persist_interrupt
from app.services.runtime.attempts import claim_run
from app.services.runtime.finalization import complete_run
from app.services.runtime.lifecycle import acknowledge_cancel, attempt_from_run
from app.services.sessions.delegation import (
    DelegationToolSource,
    MapSubagentsToolSource,
    compute_run_delegation_depth,
    get_max_parallel_subagents,
    make_delegation_tool,
    make_map_subagents_tool,
    make_send_message_to_subagent_tool,
    register_delegation_plugins,
    set_max_parallel_subagents,
)
from app.services.sessions.inbox import INBOX_SOURCE_WORKSPACE_TASK_TERMINAL
from app.services.sessions.service import cancel_agent_session_runs, cancel_session_supervision_tree
from app.services.sessions.workspace_tasks import (
    WorkspaceTaskToolSource,
    _make_dispatch_workspace_task_tool,
    count_legacy_workspace_task_deliveries,
    get_space_workspace_adapter,
    on_workspace_task_run_state_changed,
    register_space_workspace_adapter,
    register_workspace_task_plugins,
)
from app.services.tools.definitions import AuthorizedInvocation, ExecutionBudget
from app.services.tools.execution import ToolExecutionRuntime
from app.services.tools.bindings import ToolContext, ToolSourceContext
from app.services.worker.admission import DatabaseRunQueue
from tests.sessions._helpers import session_test_env
from tests.support.models import invoke_tool
from tests.support.v2 import TestUserSpec, seed_model

_USERS = (
    TestUserSpec(id=1, username="sup-admin", role=UserRole.ADMIN),
    TestUserSpec(id=2, username="sup-owner", role=UserRole.USER),
)


def _seed_models(db) -> None:
    seed_model(
        db,
        model_id=1,
        provider_id=1,
        provider_name="openai-local",
        external_id="qwen3:8b",
        display_name="Chat Model",
        creator_id=1,
        verified_capabilities=(ModelCapability.TEXT.value, ModelCapability.TOOLS.value),
    )


@pytest.mark.slow
@pytest.mark.anyio
async def test_dispatch_workspace_task_cross_session_cancel_epoch_and_idempotency(tmp_path: Path) -> None:
    """跨会话 dispatch_workspace_task：
    1) 使用 ctx.runtime.action_id 派生确定性 request_key，重试幂等收敛且不复制会话；
    2) origin_session_id 持久化到 AgentRun.delivery_target_session_id（废弃 ws_task_notify: 拼接）；
    3) 发起会话派发前历史 cancel_epoch >= 1 时，完成通知正常投递，绝不被 inbox.py 误杀；
    4) 发起会话派发后触发停止（cancel_epoch 递增），迟到完成通知被严格拦截（即使目标会话 epoch 更高）。
    """
    register_delegation_plugins()
    register_workspace_task_plugins()

    async with session_test_env(tmp_path, _USERS, seed=_seed_models) as env:
        client = env.client
        headers = env.auth("sup-owner")

        proj_id = (await client.post("/api/v2/projects", headers=headers, json={"name": "跨会话投递项目"})).json()["id"]
        origin_sid = (
            await client.post(
                "/api/v2/sessions",
                headers=headers,
                json={"title": "主控源会话", "project_id": proj_id, "model_id": 1},
            )
        ).json()["id"]
        target_high_epoch_sid = (
            await client.post(
                "/api/v2/sessions",
                headers=headers,
                json={"title": "已有高世代目标会话", "project_id": proj_id, "model_id": 1},
            )
        ).json()["id"]

        # 模拟发起会话派发前历史上已有 2 次取消（cancel_epoch = 2），而已有目标会话 cancel_epoch = 5
        async with env.sessions.begin() as db:
            await db.execute(update(AgentSession).where(AgentSession.id == origin_sid).values(cancel_epoch=2))
            await db.execute(update(AgentSession).where(AgentSession.id == target_high_epoch_sid).values(cancel_epoch=5))

        main_run_id = (
            await client.post(
                f"/api/v2/sessions/{origin_sid}/runs",
                headers={**headers, "Idempotency-Key": str(uuid4())},
                json={"input_text": "派发跨会话后台任务"},
            )
        ).json()["id"]

        async with env.sessions.begin() as db:
            main_claimed = await claim_run(db, main_run_id)
            assert main_claimed.lease_token is not None
            lease = main_claimed.lease_token
            model = await db.get(ModelCatalog, 1)
            assert model is not None
            specs = await WorkspaceTaskToolSource().specs(
                db,
                main_claimed,
                context=ToolSourceContext(sessions=env.sessions, model=model),
            )
            dispatch_spec = next(s for s in specs if s.name == "dispatch_workspace_task")

        # 1) 使用确定性 action_id 派发任务 #1（新目标会话 cancel_epoch=0，而发起会话 cancel_epoch=2）
        ctx_1 = ToolContext(
            sessions=env.sessions,
            run_id=main_run_id,
            owner_id=2,
            lease_token=lease,
            runtime=ToolExecutionRuntime(action_id="act-ws-dispatch-001", tool_call_id="tc-1"),
        )
        dispatch_tool = dispatch_spec.factory(ctx_1)
        res_1 = json.loads(
            await invoke_tool(
                dispatch_tool,
                ctx_1,
                {"prompt": "调研竞品文档", "topic_title": "竞品调研", "notify_on_complete": True},
            )
        )
        # 相同 action_id 重试 -> 幂等返回同一个 run_id 与 session_id，不重复建会话
        res_1_retry = json.loads(
            await invoke_tool(
                dispatch_tool,
                ctx_1,
                {"prompt": "调研竞品文档", "topic_title": "竞品调研", "notify_on_complete": True},
            )
        )
        assert res_1_retry["run_id"] == res_1["run_id"]
        assert res_1_retry["session_id"] == res_1["session_id"]

        run1_id = res_1["run_id"]
        async with env.sessions() as db:
            r1 = await db.get(AgentRun, run1_id)
            assert r1 is not None
            assert r1.delivery_target_session_id == origin_sid
            assert r1.request_key is not None and r1.request_key.startswith("ws_task:")
            assert origin_sid not in r1.request_key

        # 任务 #1 完成 -> 发起会话仍为 cancel_epoch=2（未在派发后取消），通知必须成功送达且不被重复投递为 subagent_terminal
        async with env.sessions.begin() as db:
            r1_c = await claim_run(db, run1_id)
            assert r1_c.lease_token is not None
            await complete_run(db, run1_id, attempt_from_run(r1_c), final_text="竞品调研已完成")

        async with env.sessions() as db:
            inbox_events_1 = list(
                (
                    await db.scalars(
                        select(SessionInboxEvent).where(
                            SessionInboxEvent.session_id == origin_sid,
                            SessionInboxEvent.source_run_id == run1_id,
                            SessionInboxEvent.is_deleted == 0,
                        )
                    )
                ).all()
            )
            assert len(inbox_events_1) == 1
            assert inbox_events_1[0].source_kind == INBOX_SOURCE_WORKSPACE_TASK_TERMINAL
            assert inbox_events_1[0].cancel_epoch == 2

        # 2) 派发任务 #2 到已有高世代会话（target.cancel_epoch=5 > origin.cancel_epoch=2）
        ctx_2 = ToolContext(
            sessions=env.sessions,
            run_id=main_run_id,
            owner_id=2,
            lease_token=lease,
            runtime=ToolExecutionRuntime(action_id="act-ws-dispatch-002", tool_call_id="tc-2"),
        )
        res_2 = json.loads(
            await invoke_tool(
                dispatch_spec.factory(ctx_2),
                ctx_2,
                {
                    "prompt": "整理高世代会话分析",
                    "session_id": target_high_epoch_sid,
                    "notify_on_complete": True,
                },
            )
        )
        run2_id = res_2["run_id"]

        # 发起会话在派发后点击停止（origin.cancel_epoch: 2 -> 3），独立目标会话的任务 #2 不被误杀
        async with env.sessions.begin() as db:
            origin_sess = await db.get(AgentSession, origin_sid)
            assert origin_sess is not None
            cancel_out = await cancel_session_supervision_tree(db, origin_sess, actor_id=2)
            assert cancel_out.cancel_epoch == 3
            r2_check = await db.get(AgentRun, run2_id)
            assert r2_check is not None
            assert r2_check.state == RunState.QUEUED

        # 任务 #2 迟到完成：尽管 target.cancel_epoch=5 > 3，但绑定的是派发时刻 origin_cancel_epoch=2 < 3，必须严格拦截！
        async with env.sessions.begin() as db:
            r2_c = await claim_run(db, run2_id)
            assert r2_c.lease_token is not None
            await complete_run(db, run2_id, attempt_from_run(r2_c), final_text="迟到结果")

        async with env.sessions() as db:
            late_events = list(
                (
                    await db.scalars(
                        select(SessionInboxEvent).where(
                            SessionInboxEvent.session_id == origin_sid,
                            SessionInboxEvent.source_run_id == run2_id,
                            SessionInboxEvent.is_deleted == 0,
                        )
                    )
                ).all()
            )
            assert late_events == []


@pytest.mark.slow
@pytest.mark.anyio
async def test_delegation_specs_principal_and_cancel_effect_and_deferred_receipts(tmp_path: Path) -> None:
    """校验 make_delegation_spec 补传 run/facts、cancel_subagent 为 ToolEffect.WRITE，以及同步委派抛 CallDeferred 前登记副作用回执。"""
    register_delegation_plugins()

    class _SpyRuntime:
        def __init__(self, *, tool_call_id: str) -> None:
            self.tool_call_id = tool_call_id
            self.action_id: str | None = None
            self.recorded_receipts: list[dict[str, Any]] = []

        def record_deferred_side_effect_receipt(self, receipt: dict[str, Any]) -> None:
            self.recorded_receipts.append(dict(receipt))

    async with session_test_env(tmp_path, _USERS, seed=_seed_models) as env:
        client = env.client
        headers = env.auth("sup-owner")
        sess_id = (await client.post("/api/v2/sessions", headers=headers, json={"title": "委派规范与回执测试"})).json()["id"]
        run_id = (
            await client.post(
                f"/api/v2/sessions/{sess_id}/runs",
                headers={**headers, "Idempotency-Key": str(uuid4())},
                json={"input_text": "测试委派"},
            )
        ).json()["id"]

        async with env.sessions.begin() as db:
            parent = await claim_run(db, run_id)
            assert parent.lease_token is not None
            lease = parent.lease_token
            model = await db.get(ModelCatalog, 1)
            assert model is not None
            facts = await resolve_run_policy_facts(db, parent)
            src_ctx = ToolSourceContext(sessions=env.sessions, model=model, policy_facts=facts)
            del_specs = list(await DelegationToolSource().specs(db, parent, context=src_ctx))
            map_specs = list(await MapSubagentsToolSource().specs(db, parent, context=src_ctx))

        by_name = {s.name: s for s in (*del_specs, *map_specs)}
        assert by_name["cancel_subagent"].effect == ToolEffect.WRITE
        assert by_name["delegate_to_agent"].effect == ToolEffect.READ
        for tool_name in ("delegate_to_agent", "await_subagents", "send_message_to_subagent", "cancel_subagent", "map_subagents"):
            assert by_name[tool_name].decision.is_allowed

        # 验证 run 与 policy_facts 确实透传至 build_tool_spec：当 policy_facts 拒绝执行时，全部委派工具决策均收敛为 DENY
        async with env.sessions() as db:
            parent_ro = await db.get(AgentRun, run_id)
            model_ro = await db.get(ModelCatalog, 1)
            assert parent_ro is not None and model_ro is not None
            denied_facts = replace(
                facts,
                principal_active=False,
                principal_denial_reason=ToolAuthReason.PRINCIPAL_INACTIVE,
                principal_denial_message="delegation_revoked",
            )
            denied_ctx = ToolSourceContext(sessions=env.sessions, model=model_ro, policy_facts=denied_facts)
            denied_specs = list(await DelegationToolSource().specs(db, parent_ro, context=denied_ctx))
            assert denied_specs and all(s.decision.is_denied for s in denied_specs)

        # 1) delegate_to_agent(background=False) 抛 CallDeferred 前必须登记 child_run_ids 回执
        spy_rt_1 = _SpyRuntime(tool_call_id="tc-del-sync")
        ctx_1 = ToolContext(sessions=env.sessions, run_id=run_id, owner_id=2, lease_token=lease, runtime=spy_rt_1)
        del_tool = make_delegation_tool(ctx_1, allowed_agent_ids=frozenset(), allow_ad_hoc=True)
        with pytest.raises(CallDeferred) as exc_del:
            await invoke_tool(
                del_tool,
                ctx_1,
                {
                    "background": False,
                    "tasks": [{"role": "sync_worker", "task": "t1", "instruction": "do work"}],
                },
            )
        assert len(spy_rt_1.recorded_receipts) == 1
        child_ids = spy_rt_1.recorded_receipts[0]["child_run_ids"]
        assert len(child_ids) == 1
        assert (exc_del.value.metadata or {}).get("side_effect_receipt", {}).get("child_run_ids") == child_ids

        # 完成该子任务后测试 send_message_to_subagent(background=False) 回执
        async with env.sessions.begin() as db:
            c1 = await claim_run(db, child_ids[0])
            assert c1.lease_token is not None
            await complete_run(db, c1.id, attempt_from_run(c1), final_text="stage 1 ok")

        spy_rt_2 = _SpyRuntime(tool_call_id="tc-send-sync")
        ctx_2 = ToolContext(sessions=env.sessions, run_id=run_id, owner_id=2, lease_token=lease, runtime=spy_rt_2)
        send_tool = make_send_message_to_subagent_tool(ctx_2)
        with pytest.raises(CallDeferred) as exc_send:
            await invoke_tool(
                send_tool,
                ctx_2,
                {"run_id": child_ids[0], "message": "继续第二步", "background": False},
            )
        assert len(spy_rt_2.recorded_receipts) == 1
        followup_ids = spy_rt_2.recorded_receipts[0]["child_run_ids"]
        assert len(followup_ids) == 1
        assert (exc_send.value.metadata or {}).get("side_effect_receipt", {}).get("child_run_ids") == followup_ids

        # 3) map_subagents 抛 CallDeferred 前登记全部批次 child_run_ids 回执
        spy_rt_3 = _SpyRuntime(tool_call_id="tc-map-sync")
        ctx_3 = ToolContext(sessions=env.sessions, run_id=run_id, owner_id=2, lease_token=lease, runtime=spy_rt_3)
        map_tool = make_map_subagents_tool(ctx_3, allowed_agent_ids=frozenset(), allow_ad_hoc=True)
        with pytest.raises(CallDeferred) as exc_map:
            await invoke_tool(
                map_tool,
                ctx_3,
                {"items": ["a", "b"], "instruction_template": "handle {item}"},
            )
        assert len(spy_rt_3.recorded_receipts) == 1
        map_ids = spy_rt_3.recorded_receipts[0]["child_run_ids"]
        assert len(map_ids) == 2
        assert (exc_map.value.metadata or {}).get("side_effect_receipt", {}).get("child_run_ids") == map_ids


@pytest.mark.slow
@pytest.mark.anyio
async def test_multilevel_supervision_tree_depth_ceiling_and_anti_deadlock_slot_release(tmp_path: Path) -> None:
    """多级有界监督树（max_delegation_depth=2）与防死锁槽位释放：
    1) Depth 0 主控委派获授 SUBAGENT_DELEGATION 的 Depth 1 子代理，子代理保留委派能力；
    2) Depth 1 子代理继续向下委派 Depth 2 孙代理（进入 INTERRUPTED 挂起等待）；
    3) 即使 max_parallel_subagents=1，Depth 1 处于 INTERRUPTED 时释放执行槽，Depth 2 孙代理可立即被队列认领，零死锁；
    4) Depth 2 孙代理达到 max_delegation_depth=2 上限，自动剥离 SUBAGENT_DELEGATION 且 DelegationToolSource 不再暴露委派工具；
    5) Depth 2 完成后自动唤醒 Depth 1 的 DELEGATION 中断。
    """
    register_delegation_plugins()
    assert RunState.INTERRUPTED not in SUBAGENT_SLOT_ACTIVE_STATES

    prev_limit = get_max_parallel_subagents()
    set_max_parallel_subagents(1)
    try:
        async with session_test_env(tmp_path, _USERS, seed=_seed_models) as env:
            client = env.client
            headers = env.auth("sup-owner")
            sess_id = (await client.post("/api/v2/sessions", headers=headers, json={"title": "多级监督树测试"})).json()["id"]
            root_id = (
                await client.post(
                    f"/api/v2/sessions/{sess_id}/runs",
                    headers={**headers, "Idempotency-Key": str(uuid4())},
                    json={"input_text": "组织二级协作任务"},
                )
            ).json()["id"]

            run_settings = RunRuntimeSettings(max_delegation_depth=2, max_parallel_subagents=1)
            app_settings = AppSettings(run=run_settings)

            # Depth 0 认领并派生显式获授 SUBAGENT_DELEGATION 的 Depth 1 子代理
            async with env.sessions.begin() as db:
                root_c = await claim_run(db, root_id)
                assert root_c.lease_token is not None
                root_lease = root_c.lease_token
                assert await compute_run_delegation_depth(db, root_c) == 0

            root_ctx = ToolContext(
                sessions=env.sessions,
                run_id=root_id,
                owner_id=2,
                lease_token=root_lease,
                settings=app_settings,
                runtime=ToolExecutionRuntime(tool_call_id="tc-depth0"),
            )
            root_del_tool = make_delegation_tool(root_ctx, allowed_agent_ids=frozenset(), allow_ad_hoc=True)
            with pytest.raises(CallDeferred) as exc_d1:
                await invoke_tool(
                    root_del_tool,
                    root_ctx,
                    {
                        "background": False,
                        "tasks": [
                            {
                                "role": "二级主管子代理",
                                "task": "拆分并委派孙任务",
                                "instruction": "再向下委派一层执行细节",
                                "enable_code_execution": True,
                                "enable_subagent_delegation": True,
                            }
                        ],
                    },
                )
            d1_id = (exc_d1.value.metadata or {})["payload"]["child_run_ids"][0]

            # 校验 Depth 1 子代理深度=1，保留 SUBAGENT_DELEGATION 且 DelegationToolSource 暴露委派工具
            async with env.sessions.begin() as db:
                d1_row = await db.get(AgentRun, d1_id)
                assert d1_row is not None
                assert await compute_run_delegation_depth(db, d1_row) == 1
                assert BuiltinCapability.SUBAGENT_DELEGATION.value in (d1_row.agent_builtin_capabilities or ())
                model = await db.get(ModelCatalog, 1)
                assert model is not None
                d1_specs = await DelegationToolSource().specs(
                    db,
                    d1_row,
                    context=ToolSourceContext(sessions=env.sessions, model=model, settings=app_settings),
                )
                assert {s.name for s in d1_specs} == {
                    "delegate_to_agent",
                    "await_subagents",
                    "send_message_to_subagent",
                    "cancel_subagent",
                }

                # 认领 Depth 1（此时占满唯一的 1/1 并发槽）
                d1_claimed = await claim_run(db, d1_id)
                assert d1_claimed.lease_token is not None
                d1_lease = d1_claimed.lease_token

            # Depth 1 向下委派 Depth 2 孙代理（即使试图开启 enable_subagent_delegation=True，到达上限 2 也会自动剥离）
            d1_ctx = ToolContext(
                sessions=env.sessions,
                run_id=d1_id,
                owner_id=2,
                lease_token=d1_lease,
                settings=app_settings,
                runtime=ToolExecutionRuntime(tool_call_id="tc-depth1"),
            )
            d1_del_tool = make_delegation_tool(d1_ctx, allowed_agent_ids=frozenset(), allow_ad_hoc=True)
            with pytest.raises(CallDeferred) as exc_d2:
                await invoke_tool(
                    d1_del_tool,
                    d1_ctx,
                    {
                        "background": False,
                        "tasks": [
                            {
                                "role": "叶子执行孙代理",
                                "task": "执行底层分析",
                                "instruction": "完成叶子任务",
                                "enable_code_execution": False,
                                "enable_subagent_delegation": True,
                            }
                        ],
                    },
                )
            d2_id = (exc_d2.value.metadata or {})["payload"]["child_run_ids"][0]

            # Depth 1 落盘 DELEGATION 中断进入 INTERRUPTED（释放唯一的 1 个执行槽！）
            async with env.sessions.begin() as db:
                d1_cur = await db.get(AgentRun, d1_id)
                assert d1_cur is not None
                await persist_interrupt(
                    db,
                    d1_id,
                    attempt_from_run(d1_cur),
                    "ckpt-d1-wait-d2",
                    InterruptKind.DELEGATION,
                    {"child_run_ids": [d2_id], "wait_mode": "all"},
                )
                d2_row = await db.get(AgentRun, d2_id)
                assert d2_row is not None
                assert await compute_run_delegation_depth(db, d2_row) == 2
                # 到达 max_delegation_depth=2：SUBAGENT_DELEGATION 自动剥离，分析型默认 readonly
                assert BuiltinCapability.SUBAGENT_DELEGATION.value not in (d2_row.agent_builtin_capabilities or ())
                assert d2_row.workspace_mode == AgentWorkspaceMode.READONLY.value
                model = await db.get(ModelCatalog, 1)
                assert model is not None
                d2_specs = await DelegationToolSource().specs(
                    db,
                    d2_row,
                    context=ToolSourceContext(sessions=env.sessions, model=model, settings=app_settings),
                )
                assert list(d2_specs) == []

            # 防死锁核心验证：max_parallel_subagents=1 时，Depth 1 处于 INTERRUPTED，Depth 2 必须可立即被认领执行！
            queue = DatabaseRunQueue(env.sessions, max_parallel_subagents=1)
            claimed_d2_batch = await queue.claim_batch(2, include_approved=False, worker_id="w-multilevel")
            assert [item.run.id for item in claimed_d2_batch] == [d2_id]
            d2_claimed = claimed_d2_batch[0].run
            assert d2_claimed.lease_token is not None

            # Depth 2 试图直接调用委派工具必须被深度上限拒绝
            d2_ctx = ToolContext(
                sessions=env.sessions,
                run_id=d2_id,
                owner_id=2,
                lease_token=d2_claimed.lease_token,
                settings=app_settings,
                runtime=ToolExecutionRuntime(tool_call_id="tc-depth2"),
            )
            d2_del_tool = make_delegation_tool(d2_ctx, allowed_agent_ids=frozenset(), allow_ad_hoc=True)
            with pytest.raises(ModelRetry):
                await invoke_tool(
                    d2_del_tool,
                    d2_ctx,
                    {"background": True, "tasks": [{"role": "d3", "task": "too deep", "instruction": "blocked"}]},
                )

            # Depth 2 完成后，Depth 1 的 DELEGATION 中断自动 RESOLVED
            async with env.sessions.begin() as db:
                await complete_run(db, d2_id, attempt_from_run(d2_claimed), final_text="叶子分析结论已交付")

            async with env.sessions() as db:
                d1_intr = await db.scalar(
                    select(RunInterrupt).where(
                        RunInterrupt.run_id == d1_id,
                        RunInterrupt.kind == InterruptKind.DELEGATION,
                    )
                )
                assert d1_intr is not None
                assert d1_intr.state == InterruptState.RESOLVED
                results = (d1_intr.resolution or {}).get("results") or []
                assert len(results) == 1 and results[0]["run_id"] == d2_id
                assert "叶子分析结论已交付" in results[0]["answer"]
    finally:
        set_max_parallel_subagents(prev_limit)


@pytest.mark.slow
@pytest.mark.anyio
async def test_p1_02_dispatch_workspace_task_aborts_after_session_cancel_no_epoch_penetration(tmp_path: Path) -> None:
    """P1-02 回归：取得 ToolContext 后并发调用真实 cancel_agent_session_runs（Run 变 cancel_requested、会话世代 2->3），
    在途 dispatch_workspace_task 必须在写事务行锁内拒绝派发：0 新增后台 Run、0 新会话、世代 3 收件箱为 0。
    同时覆盖租约/AuthorizedInvocation 失配与空间分支阻断。
    """
    register_delegation_plugins()
    register_workspace_task_plugins()

    async with session_test_env(tmp_path, _USERS, seed=_seed_models) as env:
        client = env.client
        headers = env.auth("sup-owner")

        proj_id = (await client.post("/api/v2/projects", headers=headers, json={"name": "P1-02取消竞态项目"})).json()["id"]
        origin_sid = (
            await client.post(
                "/api/v2/sessions",
                headers=headers,
                json={"title": "P1-02主会话", "project_id": proj_id, "model_id": 1},
            )
        ).json()["id"]

        # 模拟历史取消世代为 2，随后创建并认领主 Run（cancel_epoch=2）
        async with env.sessions.begin() as db:
            await db.execute(update(AgentSession).where(AgentSession.id == origin_sid).values(cancel_epoch=2))

        main_run_id = (
            await client.post(
                f"/api/v2/sessions/{origin_sid}/runs",
                headers={**headers, "Idempotency-Key": str(uuid4())},
                json={"input_text": "准备派发后台任务"},
            )
        ).json()["id"]

        async with env.sessions.begin() as db:
            main_claimed = await claim_run(db, main_run_id, worker_id="w-p1-02")
            assert main_claimed.lease_token is not None
            lease = main_claimed.lease_token
            assert main_claimed.cancel_epoch == 2
            model = await db.get(ModelCatalog, 1)
            assert model is not None
            specs = await WorkspaceTaskToolSource().specs(
                db,
                main_claimed,
                context=ToolSourceContext(sessions=env.sessions, model=model),
            )
            dispatch_spec = next(s for s in specs if s.name == "dispatch_workspace_task")

        # 1) 工具已取得合法 ToolContext（含有效 lease_token 与 AuthorizedInvocation）
        principal = ExecutionPrincipal(
            tenant_id=1,
            initiator_user_id=2,
            effective_principal_id=2,
            run_owner_id=2,
            delegated_agent_id=None,
            delegation_chain=("user:2",),
            trigger_source="user",
            resource_scope=PrincipalResourceScope(scope_kind="project", project_id=proj_id, session_id=origin_sid),
        )
        decision_allow = ToolAuthorizationDecision(outcome=ToolAuthOutcome.ALLOW, reason=ToolAuthReason.ALLOWED)
        valid_inv = AuthorizedInvocation(
            invocation_id="act-p1-02-1",
            principal=principal,
            capability=Capability.of(CapabilityResource.WORKSPACE, CapabilityOperation.WRITE),
            verified_binding=ToolBinding(
                tool_name="dispatch_workspace_task",
                decision=decision_allow,
                credential_ref="principal:2",
            ),
            execution_budget=ExecutionBudget(timeout_seconds=60),
            decision=decision_allow,
            action_id="act-p1-02-1",
            tool_call_id="tc-p1-02-1",
        )
        in_flight_ctx = ToolContext(
            sessions=env.sessions,
            run_id=main_run_id,
            owner_id=2,
            lease_token=lease,
            runtime=ToolExecutionRuntime(
                action_id="act-p1-02-1",
                tool_call_id="tc-p1-02-1",
                authorized_invocation=valid_inv,
            ),
        )
        dispatch_tool = dispatch_spec.factory(in_flight_ctx)

        # 2) 在进入 dispatch_workspace_task 写事务前，真实调用 cancel_agent_session_runs（Run -> cancel_requested，会话世代 2 -> 3）
        async with env.sessions() as db:
            cancel_out = await cancel_agent_session_runs(db, origin_sid, actor_id=2)
            assert cancel_out.cancel_epoch == 3

        async with env.sessions() as db:
            cancelled_run = await db.get(AgentRun, main_run_id)
            assert cancelled_run is not None
            assert cancelled_run.state == RunState.CANCEL_REQUESTED
            assert cancelled_run.cancel_epoch == 2
            runs_before = len(list((await db.scalars(select(AgentRun.id).where(AgentRun.is_deleted == 0))).all()))
            sessions_before = len(list((await db.scalars(select(AgentSession.id).where(AgentSession.is_deleted == 0))).all()))

        # 3) 在途工具继续执行 dispatch_workspace_task -> 必须立即中止，不建 Run、不建 Session、世代 3 收件箱为 0
        with pytest.raises(ModelRetry, match="取消|不再处于执行状态"):
            await invoke_tool(
                dispatch_tool,
                in_flight_ctx,
                {"prompt": "迟到派发的后台任务", "topic_title": "绝不可创建", "notify_on_complete": True},
            )

        async with env.sessions() as db:
            runs_after = len(list((await db.scalars(select(AgentRun.id).where(AgentRun.is_deleted == 0))).all()))
            sessions_after = len(list((await db.scalars(select(AgentSession.id).where(AgentSession.is_deleted == 0))).all()))
            epoch3_inbox = list(
                (
                    await db.scalars(
                        select(SessionInboxEvent).where(
                            SessionInboxEvent.session_id == origin_sid,
                            SessionInboxEvent.cancel_epoch >= 3,
                            SessionInboxEvent.is_deleted == 0,
                        )
                    )
                ).all()
            )
            assert runs_after == runs_before
            assert sessions_after == sessions_before
            assert epoch3_inbox == []

        # 4) 验证 RUNNING 状态下单独发生 cancel_epoch 漂移、租约失效或空间分支被取消同样零副作用中止
        async with env.sessions.begin() as db:
            old_run = await db.get(AgentRun, main_run_id)
            assert old_run is not None
            await acknowledge_cancel(db, main_run_id, attempt_from_run(old_run))
        run2_id = (
            await client.post(
                f"/api/v2/sessions/{origin_sid}/runs",
                headers={**headers, "Idempotency-Key": str(uuid4())},
                json={"input_text": "新世代主运行"},
            )
        ).json()["id"]
        async with env.sessions.begin() as db:
            r2 = await claim_run(db, run2_id, worker_id="w-p1-02-b")
            assert r2.lease_token is not None
            lease2 = r2.lease_token

        # 4a) 租约令牌不匹配 -> 拒绝
        bad_lease_ctx = ToolContext(sessions=env.sessions, run_id=run2_id, owner_id=2, lease_token="stale-lease-token")
        with pytest.raises(ModelRetry, match="执行权|租约"):
            await invoke_tool(
                _make_dispatch_workspace_task_tool(bad_lease_ctx),
                bad_lease_ctx,
                {"prompt": "伪造租约派发", "topic_title": "拒绝", "notify_on_complete": True},
            )

        # 4b) AuthorizedInvocation 动作标识不匹配 -> 拒绝
        mismatch_ctx = ToolContext(
            sessions=env.sessions,
            run_id=run2_id,
            owner_id=2,
            lease_token=lease2,
            runtime=ToolExecutionRuntime(
                action_id="act-different",
                tool_call_id="tc-p1-02-1",
                authorized_invocation=valid_inv,
            ),
        )
        with pytest.raises(ModelRetry, match="授权凭据不匹配"):
            await invoke_tool(
                _make_dispatch_workspace_task_tool(mismatch_ctx),
                mismatch_ctx,
                {"prompt": "凭据不匹配派发", "topic_title": "拒绝"},
            )

        # 4c) 空间分支下即便 Run 仍为 RUNNING，只要 origin_session.cancel_epoch 已高于 run.cancel_epoch，绝不调用空间适配器
        space_id = str(uuid4())
        space_sid = str(uuid4())
        async with env.sessions.begin() as db:
            db.add(
                AgentSession(
                    id=space_sid,
                    owner_id=2,
                    space_id=space_id,
                    thread_id=str(uuid4()),
                    title="空间主会话",
                    archived=False,
                    version=1,
                    cancel_epoch=4,
                    is_deleted=0,
                    status=1,
                )
            )
            space_run = AgentRun(
                id=str(uuid4()),
                owner_id=2,
                space_id=space_id,
                session_id=space_sid,
                thread_id=str(uuid4()),
                state=RunState.RUNNING,
                lease_epoch=1,
                lease_token="1:space-lease-ok",
                cancel_epoch=3,  # 已落后于会话世代 4
                is_deleted=0,
                status=1,
            )
            db.add(space_run)
            space_run_id = space_run.id

        adapter_calls: list[dict[str, Any]] = []

        class _SpySpaceAdapter:
            async def dispatch_task(self, db: Any, **kwargs: Any) -> dict[str, Any]:
                adapter_calls.append(kwargs)
                return {"run_id": "should-not-happen"}

        prev_adapter = get_space_workspace_adapter()
        register_space_workspace_adapter(_SpySpaceAdapter())  # type: ignore[arg-type]
        try:
            sp_ctx = ToolContext(sessions=env.sessions, run_id=space_run_id, owner_id=2, lease_token="1:space-lease-ok")
            with pytest.raises(ModelRetry, match="取消世代已递增"):
                await invoke_tool(
                    _make_dispatch_workspace_task_tool(sp_ctx),
                    sp_ctx,
                    {"prompt": "空间迟到派发", "notify_on_complete": True},
                )
            assert adapter_calls == []
        finally:
            register_space_workspace_adapter(prev_adapter)


@pytest.mark.slow
@pytest.mark.anyio
async def test_p1_04_legacy_workspace_task_delivery_compat_and_drain_query(tmp_path: Path) -> None:
    """P1-04 & Std-3 回归：升级前在途工作区任务（ws_task_notify:<origin_sid>:<uid> 且 delivery_target_session_id IS NULL）：
    1) count_legacy_workspace_task_deliveries(db) 准确统计未终态存量；
    2) 未取消会话在任务完成后收件箱恰好收到 1 条通知，重入不重复；完成后存量归零；
    3) 发起会话已取消（cancel_epoch=1 > run.cancel_epoch=0）时收件箱为 0，绝不复活。
    """
    register_delegation_plugins()
    register_workspace_task_plugins()

    async with session_test_env(tmp_path, _USERS, seed=_seed_models) as env:
        client = env.client
        headers = env.auth("sup-owner")

        proj_id = (await client.post("/api/v2/projects", headers=headers, json={"name": "P1-04旧格式兼容项目"})).json()["id"]
        origin_sid = (
            await client.post(
                "/api/v2/sessions",
                headers=headers,
                json={"title": "P1-04发起会话", "project_id": proj_id, "model_id": 1},
            )
        ).json()["id"]
        main_run_id = (
            await client.post(
                f"/api/v2/sessions/{origin_sid}/runs",
                headers={**headers, "Idempotency-Key": str(uuid4())},
                json={"input_text": "派发工作区任务"},
            )
        ).json()["id"]

        async with env.sessions.begin() as db:
            main_claimed = await claim_run(db, main_run_id, worker_id="w-p1-04")
            assert main_claimed.lease_token is not None
            lease = main_claimed.lease_token

        # 通过真实派发工具创建两个后台任务，随后将数据库记录还原为升级前旧格式（ws_task_notify:<sid>:<uid> + delivery_target_session_id=None）
        ctx_a = ToolContext(
            sessions=env.sessions,
            run_id=main_run_id,
            owner_id=2,
            lease_token=lease,
            runtime=ToolExecutionRuntime(action_id="act-legacy-a", tool_call_id="tc-la"),
        )
        res_a = json.loads(
            await invoke_tool(
                _make_dispatch_workspace_task_tool(ctx_a),
                ctx_a,
                {"prompt": "旧格式在途任务A", "topic_title": "旧任务A", "notify_on_complete": True},
            )
        )
        run_a_id = res_a["run_id"]

        ctx_b = ToolContext(
            sessions=env.sessions,
            run_id=main_run_id,
            owner_id=2,
            lease_token=lease,
            runtime=ToolExecutionRuntime(action_id="act-legacy-b", tool_call_id="tc-lb"),
        )
        res_b = json.loads(
            await invoke_tool(
                _make_dispatch_workspace_task_tool(ctx_b),
                ctx_b,
                {"prompt": "旧格式在途任务B", "topic_title": "旧任务B", "notify_on_complete": True},
            )
        )
        run_b_id = res_b["run_id"]

        async with env.sessions.begin() as db:
            for rid, suffix in ((run_a_id, "uidA"), (run_b_id, "uidB")):
                await db.execute(
                    update(AgentRun)
                    .where(AgentRun.id == rid)
                    .values(
                        delivery_target_session_id=None,
                        request_key=f"ws_task_notify:{origin_sid}:{suffix}",
                        cancel_epoch=0,
                    )
                )
                await db.execute(
                    update(AgentRunEvent)
                    .where(AgentRunEvent.run_id == rid, AgentRunEvent.sequence == 1)
                    .values(details=None)
                )

        # 巡检查询应发现 2 条升级前在途旧格式工作区任务
        async with env.sessions() as db:
            assert await count_legacy_workspace_task_deliveries(db) == 2

        # 1) 未取消会话：任务 A 完成 -> 恰好 1 条收件箱事件，重入监听不重复
        async with env.sessions.begin() as db:
            ra = await claim_run(db, run_a_id, worker_id="w-p1-04-a")
            await complete_run(db, run_a_id, attempt_from_run(ra), final_text="旧格式任务A完成成果")
            # 模拟重入回调
            ra_done = await db.get(AgentRun, run_a_id)
            assert ra_done is not None
            await on_workspace_task_run_state_changed(db, ra_done, RunState.COMPLETED, ra_done.finished_at or ra_done.create_time)

        async with env.sessions() as db:
            events_a = list(
                (
                    await db.scalars(
                        select(SessionInboxEvent).where(
                            SessionInboxEvent.session_id == origin_sid,
                            SessionInboxEvent.source_run_id == run_a_id,
                            SessionInboxEvent.is_deleted == 0,
                        )
                    )
                ).all()
            )
            assert len(events_a) == 1
            assert events_a[0].source_kind == INBOX_SOURCE_WORKSPACE_TASK_TERMINAL
            assert events_a[0].payload["answer"] == "旧格式任务A完成成果"
            assert events_a[0].payload["truncated"] is False
            assert await count_legacy_workspace_task_deliveries(db) == 1

        # 2) 已取消会话（cancel_epoch=1）：任务 B 完成 -> 收件箱 0 条不复活，且存量排空归零
        async with env.sessions.begin() as db:
            await db.execute(update(AgentSession).where(AgentSession.id == origin_sid).values(cancel_epoch=1))
            rb = await claim_run(db, run_b_id, worker_id="w-p1-04-b")
            await complete_run(db, run_b_id, attempt_from_run(rb), final_text="已取消会话绝不复活")

        async with env.sessions() as db:
            events_b = list(
                (
                    await db.scalars(
                        select(SessionInboxEvent).where(
                            SessionInboxEvent.session_id == origin_sid,
                            SessionInboxEvent.source_run_id == run_b_id,
                            SessionInboxEvent.is_deleted == 0,
                        )
                    )
                ).all()
            )
            assert events_b == []
            assert await count_legacy_workspace_task_deliveries(db) == 0
