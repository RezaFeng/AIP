# -*- coding: utf-8 -*-
"""Workstream 1 综合回归测试：P1-04 前缀防伪造、P1-11 子代理能力约束传播、统一无损交付与长任务循环防截断。"""

from __future__ import annotations

from decimal import Decimal
import json
from pathlib import Path
from uuid import uuid4

from pydantic_ai import Agent
from pydantic_ai.exceptions import CallDeferred, ModelRetry
from pydantic_ai.messages import ModelRequest, ModelResponse, TextPart, UserPromptPart
from pydantic_ai_harness.compaction import ClearToolResults, CompactOnRequest
import pytest
from sqlalchemy import func, select, update

from app.core.context_budget import MAX_RUN_INPUT_CHARS, ContextFragment, ContextLayer
from app.core.enums.artifact import ArtifactState
from app.core.enums.common import UserRole
from app.core.enums.governance import GrantAccessLevel, GranteeType, ResourceType
from app.core.enums.model import ModelCapability
from app.core.enums.run import RunExecutionMode, RunState, RunTriggerSource
from app.core.enums.space import SpaceMemberRole, SpaceSenderType
from app.core.enums.tool import BuiltinCapability, ToolAuthOutcome, ToolAuthReason
from app.core.security import build_execution_principal_from_run
from app.core.settings import AppSettings, ArtifactStorageSettings, RunRuntimeSettings
from app.core.tenant import tenant_scope
from app.models.agent import AgentConfig
from app.models.artifact import Artifact
from app.models.base import shanghai_now
from app.models.governance import ResourceGrant
from app.models.provider import ModelCatalog, ProviderConnection
from app.models.run import AgentRun
from app.models.session import AgentSession, SessionInboxEvent
from app.models.space import CollabMessage, CollabSpace, CollabSpaceMember
from app.services.artifacts.blob import read_blob
from app.services.auth.delegation import (
    ToolAuthorizationDecision,
    ToolBinding,
    agent_delegation_capability,
)
from app.services.harness.context import assemble_model_request_context
from app.services.runtime.attempts import attempt_from_run, claim_run
from app.services.runtime.contracts import get_delegation_deliveries_builder
from app.services.runtime.execution import execute_text_run
from app.services.runtime.finalization import complete_run
from app.services.runtime.lifecycle import create_run
from app.services.sessions.delegation import (
    DELIVERY_INLINE_MAX_CHARS,
    _enqueue_background_subagent_inbox,
    _format_child_input,
    build_child_deliveries,
    make_delegation_tool,
    make_map_subagents_tool,
    make_send_message_to_subagent_tool,
    register_delegation_plugins,
)
from app.services.sessions.inbox import (
    INBOX_SOURCE_SUBAGENT_TERMINAL,
    INBOX_SOURCE_WORKSPACE_TASK_TERMINAL,
    INBOX_STATE_CONSUMED,
    INBOX_STATE_DISPATCHED,
    INBOX_STATE_PENDING,
    claim_due_session_inbox_batch,
    enqueue_session_inbox_event,
    execute_session_inbox_wakeup,
    format_inbox_event_summary,
    format_inbox_wakeup_envelope,
    pack_inbox_wakeup_events,
)
from app.services.sessions.protocol import RESERVED_CLIENT_REQUEST_KEY_PREFIXES
from app.services.sessions.subagent_tools import (
    MAX_CHILD_INPUT_CHARS,
    DelegationTaskIn,
    render_map_item_instruction,
)
from app.services.sessions.workspace_tasks import (
    count_legacy_workspace_task_deliveries,
    on_workspace_task_run_state_changed,
    register_workspace_task_plugins,
)
from app.services.spaces.hooks import _space_run_context_provider
from app.services.tools.bindings import ToolContext
from app.services.tools.definitions import AuthorizedInvocation, ExecutionBudget, ToolExecutionRuntime
from tests.support.artifacts import seed_ready_generated_artifact
from tests.support.models import ScriptedChatModel, invoke_tool
from tests.support.v2 import TestUserSpec, v2_test_env


_USERS = (TestUserSpec(id=2, username="ws1-owner", role=UserRole.USER),)


async def _seed_model(db) -> None:
    db.add(
        ProviderConnection(
            id=1,
            name="ws1-prov",
            name_key="ws1-prov",
            kind="openai_chat",
            base_url="http://127.0.0.1:9999/v1",
            creator_id=2,
            status=1,
            is_deleted=0,
        )
    )
    db.add(
        ModelCatalog(
            id=1,
            provider_id=1,
            external_id="ws1-model",
            display_name="WS1 Model",
            capability_overrides={ModelCapability.TEXT.value: True, ModelCapability.TOOLS.value: True},
            context_window=65_536,
            creator_id=2,
            published_version=1,
            status=1,
            is_deleted=0,
        )
    )


@pytest.mark.anyio
async def test_p1_04_http_v2_blocks_reserved_request_key_prefixes_and_personal_cross_session_delivery(
    tmp_path: Path,
) -> None:
    """P1-04 端到端 HTTP /api/v2 与数据库纵深防御验证：
    1) 客户端对 POST /api/v2/sessions/{id}/runs 与子代理续聊提交任何内部保留前缀 Idempotency-Key（含大小写变体）均返回 HTTP 422 且不创建运行；
    2) 同一用户的两个私有个人会话（space_id=None, project_id=None），即使历史/异常记录存在 ws_task_notify:<sess_a>:x，
       完成运行后也绝不向 sess_a 投递跨会话收件箱通知，且不被旧格式排空查询误计入。
    """
    register_delegation_plugins()
    register_workspace_task_plugins()

    async with v2_test_env(tmp_path, users=_USERS, seed=_seed_model) as env:
        client = env.client
        headers = env.auth("ws1-owner")

        sess_a = (
            await client.post("/api/v2/sessions", headers=headers, json={"title": "私人会话A", "model_id": 1})
        ).json()["id"]
        sess_b_resp = (
            await client.post("/api/v2/sessions", headers=headers, json={"title": "私人会话B", "model_id": 1})
        ).json()
        sess_b = sess_b_resp["id"]
        sess_b_thread = sess_b_resp["thread_id"]

        # 1) HTTP /api/v2 拦截所有保留系统前缀（含大写大小写绕过）
        assert "inbox:" in RESERVED_CLIENT_REQUEST_KEY_PREFIXES
        spoofed_keys = [
            f"ws_task_notify:{sess_a}:spoof1",
            f"WS_TASK_NOTIFY:{sess_a}:spoof2",
            "ws_task:spoof",
            "sub:spoof",
            "submsg:spoof",
            "map:spoof",
            "handoff:spoof",
            "auto:spoof",
            "inbox:spoof",
            "INBOX:spoof",
        ]
        for prefix in RESERVED_CLIENT_REQUEST_KEY_PREFIXES:
            assert any(k.lower().startswith(prefix) for k in spoofed_keys)

        for key in spoofed_keys:
            resp = await client.post(
                f"/api/v2/sessions/{sess_b}/runs",
                headers={**headers, "Idempotency-Key": key},
                json={"input_text": "试图跨会话伪造投递"},
            )
            assert resp.status_code == 422, f"prefix key {key!r} should be rejected with 422, got {resp.status_code}: {resp.text}"

        async with env.sessions() as db:
            created_cnt = int(
                await db.scalar(select(func.count(AgentRun.id)).where(AgentRun.session_id == sess_b)) or 0
            )
            assert created_cnt == 0

        # 验证子代理用户直聊入口同样拦截保留前缀
        async with env.sessions.begin() as db:
            parent = await create_run(
                db,
                2,
                session_id=sess_b,
                thread_id=sess_b_thread,
                model_id=1,
                agent_system_prompt="",
                agent_max_output_tokens=None,
                input_text="合法父任务",
            )
            sub_child = await create_run(
                db,
                2,
                session_id=sess_b,
                parent_run_id=parent.id,
                thread_id=None,
                model_id=1,
                agent_system_prompt="",
                agent_max_output_tokens=None,
                input_text="子任务",
                trigger_source=RunTriggerSource.DELEGATION.value,
            )
            sub_tid = sub_child.thread_id
            claimed_sub = await claim_run(db, sub_child.id, worker_id="w-sub-p104")
            await complete_run(db, sub_child.id, attempt_from_run(claimed_sub), final_text="子任务完成")
            claimed_parent = await claim_run(db, parent.id, worker_id="w-par-p104")
            await complete_run(db, parent.id, attempt_from_run(claimed_parent), final_text="父任务完成")

        sub_resp = await client.post(
            f"/api/v2/sessions/{sess_b}/subagents/{sub_tid}/runs",
            headers={**headers, "Idempotency-Key": f"ws_task_notify:{sess_a}:subspoof"},
            json={"input_text": "子代理入口仿冒测试"},
        )
        assert sub_resp.status_code == 422

        # 2) 纵深防御：即使私有个人会话存在带 ws_task_notify:<sess_a> 的运行，完成时也绝不向 sess_a 投递跨会话通知
        async with env.sessions.begin() as db:
            personal_run = await create_run(
                db,
                2,
                session_id=sess_b,
                thread_id=sess_b_thread,
                model_id=1,
                agent_system_prompt="",
                agent_max_output_tokens=None,
                input_text="普通私有对话",
                request_key=f"ws_task_notify:{sess_a}:legacy-spoof",
            )
            personal_run_id = personal_run.id

        async with env.sessions() as db:
            assert await count_legacy_workspace_task_deliveries(db) == 0

        async with env.sessions.begin() as db:
            claimed = await claim_run(db, personal_run_id, worker_id="w-p104-personal")
            await complete_run(db, personal_run_id, attempt_from_run(claimed), final_text="私有会话回复内容")
            done_run = await db.get(AgentRun, personal_run_id)
            assert done_run is not None
            await on_workspace_task_run_state_changed(db, done_run, RunState.COMPLETED, shanghai_now(naive=True))

        async with env.sessions() as db:
            leaked_events = list(
                (
                    await db.scalars(
                        select(SessionInboxEvent).where(
                            SessionInboxEvent.session_id == sess_a,
                            SessionInboxEvent.is_deleted == 0,
                        )
                    )
                ).all()
            )
            assert leaked_events == []


@pytest.mark.slow
@pytest.mark.anyio
async def test_p1_11_subagent_capability_budget_zero_and_narrower_depth_propagation(tmp_path: Path) -> None:
    """P1-11 子代理授权能力约束传播验收：
    1) AuthorizedInvocation.capability 携带 max_subagent_budget=0 时，delegate_to_agent / map_subagents / send_message_to_subagent
       均显式拒绝且实际派生子运行数严格为 0；
    2) max_subagent_budget=1 时，单波次请求 2 个子任务立即拒绝且派生数为 0；
    3) 祖先/能力 max_depth=1 窄于平台 max_delegation_depth=3 时：
       - Root (depth=0) 派生 Child (depth=1) 成功，且 Child 的 agent_builtin_capabilities 自动剥离 subagent_delegation（单调收窄传播）；
       - Child (depth=1) 尝试再次委派（含通过 ResourceGrant 祖先深度收窄路径）被显式拦截，实际派生孙子运行数严格为 0。
    """
    register_delegation_plugins()
    settings = AppSettings(run=RunRuntimeSettings(max_delegation_depth=3, max_subagents_per_turn=10))

    async with v2_test_env(tmp_path, users=_USERS, seed=_seed_model, login_users=False) as env:
        with tenant_scope(1):
            async with env.sessions.begin() as db:
                db.add(
                    AgentConfig(
                        id=20,
                        owner_id=2,
                        name="depth-limited-agent",
                        default_model_id=1,
                        published_version=1,
                        published_snapshot={"name": "depth-limited-agent", "enabled": True},
                        builtin_capabilities=[
                            BuiltinCapability.CODE_EXECUTION.value,
                            BuiltinCapability.SUBAGENT_DELEGATION.value,
                        ],
                    )
                )
                db.add(
                    ResourceGrant(
                        tenant_id=1,
                        resource_type=ResourceType.AGENT.value,
                        resource_id=20,
                        grantee_type=GranteeType.USER.value,
                        grantee_id="2",
                        access_level=GrantAccessLevel.USE.value,
                        granted_by_user_id=2,
                        policy_payload={"max_delegation_depth": 1},
                    )
                )
                sess_id = str(uuid4())
                sess_thread = str(uuid4())
                db.add(AgentSession(id=sess_id, owner_id=2, agent_id=20, thread_id=sess_thread, title="p111"))
                await db.flush()
                root_run = await create_run(
                    db,
                    2,
                    session_id=sess_id,
                    thread_id=sess_thread,
                    agent_id=20,
                    model_id=1,
                    agent_config_version=1,
                    agent_system_prompt="",
                    agent_temperature=Decimal("1"),
                    agent_max_output_tokens=None,
                    input_text="测试子代理约束传播",
                    agent_builtin_capabilities=[
                        BuiltinCapability.CODE_EXECUTION.value,
                        BuiltinCapability.SUBAGENT_DELEGATION.value,
                    ],
                    run_settings=settings.run,
                )
                root_claimed = await claim_run(db, root_run.id, worker_id="w-p111-root")
                root_id, root_lease = root_claimed.id, root_claimed.lease_token or ""

            def _make_ctx(
                target_run: AgentRun,
                lease: str,
                *,
                max_budget: int | None,
                max_depth: int | None,
                call_id: str,
            ) -> ToolContext:
                cap = agent_delegation_capability(max_depth=max_depth, max_subagent_budget=max_budget)
                decision = ToolAuthorizationDecision(outcome=ToolAuthOutcome.ALLOW, reason=ToolAuthReason.ALLOWED)
                inv = AuthorizedInvocation(
                    invocation_id=call_id,
                    principal=build_execution_principal_from_run(target_run),
                    capability=cap,
                    verified_binding=ToolBinding(
                        tool_name="delegate_to_agent",
                        decision=decision,
                        credential_ref="principal:2",
                    ),
                    execution_budget=ExecutionBudget(timeout_seconds=30),
                    decision=decision,
                    tool_call_id=call_id,
                )
                return ToolContext(
                    sessions=env.sessions,
                    run_id=target_run.id,
                    owner_id=2,
                    lease_token=lease,
                    settings=settings,
                    runtime=ToolExecutionRuntime(tool_call_id=call_id, authorized_invocation=inv),
                )

            # 1) max_subagent_budget == 0 -> delegate_to_agent & map_subagents 均拒绝且派生 0 个子运行
            ctx_zero = _make_ctx(root_claimed, root_lease, max_budget=0, max_depth=3, call_id="tc-zero-del")
            with pytest.raises(ModelRetry, match="max_subagent_budget=0"):
                await invoke_tool(
                    make_delegation_tool(ctx_zero, allowed_agent_ids=frozenset(), allow_ad_hoc=True),
                    ctx_zero,
                    {
                        "tasks": [{"role": "researcher", "task": "调研", "instruction": "查资料"}],
                        "background": False,
                        "wait": "all",
                    },
                )

            ctx_zero_map = _make_ctx(root_claimed, root_lease, max_budget=0, max_depth=3, call_id="tc-zero-map")
            with pytest.raises(ModelRetry, match="max_subagent_budget=0"):
                await invoke_tool(
                    make_map_subagents_tool(ctx_zero_map, allowed_agent_ids=frozenset(), allow_ad_hoc=True),
                    ctx_zero_map,
                    {"items": ["item-1"], "instruction_template": "处理 {item}"},
                )

            # 2) max_subagent_budget == 1 时请求 2 个子任务 -> 拒绝且 0 个派生
            ctx_one = _make_ctx(root_claimed, root_lease, max_budget=1, max_depth=3, call_id="tc-budget-1")
            with pytest.raises(ModelRetry, match="上限 1"):
                await invoke_tool(
                    make_delegation_tool(ctx_one, allowed_agent_ids=frozenset(), allow_ad_hoc=True),
                    ctx_one,
                    {
                        "tasks": [
                            {"role": "r1", "task": "任务1", "instruction": "执行1"},
                            {"role": "r2", "task": "任务2", "instruction": "执行2"},
                        ],
                        "background": False,
                        "wait": "all",
                    },
                )

            async with env.sessions() as db:
                spawned_after_denials = int(
                    await db.scalar(select(func.count(AgentRun.id)).where(AgentRun.parent_run_id == root_id)) or 0
                )
                assert spawned_after_denials == 0

            # 3) 祖先 ResourceGrant + capability max_depth=1（窄于平台 max_delegation_depth=3）：
            #    Root(depth=0) 派生 Child(depth=1) 成功，但 Child 的 SUBAGENT_DELEGATION 被单调剥离
            ctx_d1 = _make_ctx(root_claimed, root_lease, max_budget=4, max_depth=1, call_id="tc-depth-1-root")
            with pytest.raises(CallDeferred) as deferred_exc:
                await invoke_tool(
                    make_delegation_tool(ctx_d1, allowed_agent_ids=frozenset(), allow_ad_hoc=True),
                    ctx_d1,
                    {
                        "tasks": [
                            {
                                "role": "child_worker",
                                "task": "深度1子任务",
                                "instruction": "完成子任务",
                                "enable_subagent_delegation": True,
                            }
                        ],
                        "background": False,
                        "wait": "all",
                    },
                )
            child_ids = deferred_exc.value.metadata["payload"]["child_run_ids"]
            assert len(child_ids) == 1
            child_id = child_ids[0]

            async with env.sessions.begin() as db:
                child_row = await db.get(AgentRun, child_id)
                assert child_row is not None
                # 关键断言：因为 effective max_depth == 1，child_depth (1) < 1 为 False，SUBAGENT_DELEGATION 必须已被剥离！
                assert BuiltinCapability.SUBAGENT_DELEGATION.value not in (child_row.agent_builtin_capabilities or ())

                # 即便恶意/异常路径强制把 SUBAGENT_DELEGATION 写回 Child 并以平台 max_delegation_depth=3 调用，
                # 祖先 ResourceGrant 与 capability max_depth=1 仍必须阻断 Child 派生孙子运行！
                child_row.agent_builtin_capabilities = [
                    BuiltinCapability.CODE_EXECUTION.value,
                    BuiltinCapability.SUBAGENT_DELEGATION.value,
                ]
                await db.flush()
                child_claimed = await claim_run(db, child_id, worker_id="w-p111-child")
                child_lease = child_claimed.lease_token or ""

            # 即使 capability 未显式传 max_depth，祖先 ResourceGrant(max_delegation_depth=1) 也必须拦截 depth=1 继续委派！
            ctx_child_no_cap = ToolContext(
                sessions=env.sessions,
                run_id=child_id,
                owner_id=2,
                lease_token=child_lease,
                settings=settings,
                runtime=ToolExecutionRuntime(tool_call_id="tc-child-bypass"),
            )
            with pytest.raises(ModelRetry, match="max_delegation_depth=1"):
                await invoke_tool(
                    make_delegation_tool(ctx_child_no_cap, allowed_agent_ids=frozenset(), allow_ad_hoc=True),
                    ctx_child_no_cap,
                    {
                        "tasks": [{"role": "gc", "task": "孙子任务", "instruction": "越深委派"}],
                        "background": False,
                        "wait": "all",
                    },
                )

            # 同理测试 send_message_to_subagent 在 max_subagent_budget=0 时也拒绝派生
            async with env.sessions.begin() as db:
                await complete_run(db, child_id, attempt_from_run(child_claimed), final_text="child done")
            ctx_zero_send = _make_ctx(root_claimed, root_lease, max_budget=0, max_depth=3, call_id="tc-zero-send")
            with pytest.raises(ModelRetry, match="max_subagent_budget=0"):
                await invoke_tool(
                    make_send_message_to_subagent_tool(ctx_zero_send),
                    ctx_zero_send,
                    {"run_id": child_id, "message": "继续补充", "background": False},
                )

            # 4) 窗口级配额收窄：同一用户轮次窗口内已派生 1 个子代理后，后续反应式续接轮次即使本轮 turn_spawned=0，
            #    若 capability max_subagent_budget=1 仍必须按窗口上限 1 拦截，防止跨多轮绕过能力预算！
            async with env.sessions.begin() as db:
                await complete_run(db, root_id, attempt_from_run(root_claimed), final_text="root done")
                reactive_turn = await create_run(
                    db,
                    2,
                    session_id=sess_id,
                    thread_id=sess_thread,
                    agent_id=20,
                    model_id=1,
                    agent_config_version=1,
                    agent_system_prompt="",
                    agent_temperature=Decimal("1"),
                    agent_max_output_tokens=None,
                    input_text="反应式续接轮次",
                    trigger_source=RunTriggerSource.REACTIVE_WAKEUP.value,
                    agent_builtin_capabilities=[
                        BuiltinCapability.CODE_EXECUTION.value,
                        BuiltinCapability.SUBAGENT_DELEGATION.value,
                    ],
                    run_settings=settings.run,
                )
                reactive_claimed = await claim_run(db, reactive_turn.id, worker_id="w-p111-reactive")
                reactive_lease = reactive_claimed.lease_token or ""

            ctx_window_cap = _make_ctx(reactive_claimed, reactive_lease, max_budget=1, max_depth=3, call_id="tc-window-cap")
            with pytest.raises(ModelRetry, match="窗口内同会话累计派生子代理数量已达上限"):
                await invoke_tool(
                    make_delegation_tool(ctx_window_cap, allowed_agent_ids=frozenset(), allow_ad_hoc=True),
                    ctx_window_cap,
                    {
                        "tasks": [{"role": "r2", "task": "跨轮超额子任务", "instruction": "尝试跨轮绕过"}],
                        "background": False,
                        "wait": "all",
                    },
                )

            async with env.sessions() as db:
                gc_cnt = int(
                    await db.scalar(select(func.count(AgentRun.id)).where(AgentRun.parent_run_id == child_id)) or 0
                )
                assert gc_cnt == 0
                reactive_spawned = int(
                    await db.scalar(select(func.count(AgentRun.id)).where(AgentRun.parent_run_id == reactive_claimed.id)) or 0
                )
                assert reactive_spawned == 0


@pytest.mark.slow
@pytest.mark.anyio
async def test_canonical_lossless_delivery_builder_spills_large_answers_and_inbox_defers_without_truncation(
    tmp_path: Path,
) -> None:
    """统一无损交付构建器（build_child_deliveries）与收件箱容量分批推迟回归：
    1) register_delegation_plugins() 将 build_child_deliveries 注册为 DelegationDeliveriesBuilder 单一真相源；
    2) >16,000 字符 UTF-8 子代理答复无损落盘为 READY 交付物（字节 100% 一致），并完整保留全部 15+ 个原有交付物（零 [:8]/[:12] 截断）；
    3) 后台子代理收件箱与工作区任务完成收件箱均走同一无损载荷，零 answer_preview[:600] 与零 '...[收件箱事件过长已截断]'；
    4) 收件箱唤醒在模型上下文窗口受限时按整条事件装填，超出容量的未确认事件回退 PENDING 留待下一轮投递，绝不截断破坏 JSON。
    """
    register_delegation_plugins()
    register_workspace_task_plugins()
    assert get_delegation_deliveries_builder() is build_child_deliveries

    art_settings = ArtifactStorageSettings(s3_bucket="y-point")
    async with v2_test_env(tmp_path, users=_USERS, seed=_seed_model, login_users=False) as env:
        async with env.sessions.begin() as db:
            sess_id = str(uuid4())
            sess_thread = str(uuid4())
            db.add(AgentSession(id=sess_id, owner_id=2, thread_id=sess_thread, title="无损交付会话", model_id=1))
            await db.flush()
            parent = await create_run(
                db,
                2,
                session_id=sess_id,
                thread_id=sess_thread,
                model_id=1,
                agent_system_prompt="",
                agent_max_output_tokens=None,
                input_text="主任务",
            )
            child = await create_run(
                db,
                2,
                session_id=sess_id,
                parent_run_id=parent.id,
                model_id=1,
                agent_system_prompt="",
                agent_max_output_tokens=None,
                input_text="长输出子任务",
                trigger_source=RunTriggerSource.DELEGATION.value,
                execution_mode=RunExecutionMode.BACKGROUND.value,
                display_name="深度研究子代理",
            )
            parent_id, child_id = parent.id, child.id

        # 构造 15 个原有 READY 交付物（突破原 [:8] / [:12] 硬截断）与 20,000 字符长答复（突破 DELIVERY_INLINE_MAX_CHARS=16,000）
        for idx in range(15):
            await seed_ready_generated_artifact(
                env.sessions,
                child_id,
                f"pub-{idx}",
                f"report_part_{idx:02d}.txt",
                f"deliverable-{idx}".encode("utf-8"),
                settings=art_settings,
            )

        long_answer = "START-SENTINEL-" + ("完整中文分析段落内容数据。" * 1700) + "-END-SENTINEL"
        assert len(long_answer) > DELIVERY_INLINE_MAX_CHARS

        async with env.sessions.begin() as db:
            claimed_child = await claim_run(db, child_id, worker_id="w-lossless-child")
            await complete_run(db, child_id, attempt_from_run(claimed_child), final_text=long_answer)

        # 1) 验证 build_child_deliveries 无损落盘与 100% 交付物保留
        async with env.sessions.begin() as db:
            child_done = await db.get(AgentRun, child_id)
            assert child_done is not None
            deliveries = await build_child_deliveries(db, [child_done], artifact_settings=art_settings)
            assert len(deliveries) == 1
            entry = deliveries[0]
            assert entry["truncated"] is True
            assert "START-SENTINEL-" in entry["answer"]
            assert "-END-SENTINEL" in entry["answer"]
            full_art_id = entry["full_output_artifact_id"]
            full_art_name = entry["full_output_filename"]
            assert full_art_id and full_art_name
            assert full_art_id in entry["answer"]
            # 15 个原有交付物 + 1 个无损落盘全文交付物 = 16 个，100% 保留！
            assert len(entry["artifacts"]) == 16
            spilled_art = await db.get(Artifact, full_art_id)
            assert spilled_art is not None and spilled_art.state == ArtifactState.READY
            spilled_bytes = await read_blob(spilled_art.storage_key, max_bytes=1024 * 1024, settings=art_settings)
            assert spilled_bytes.decode("utf-8") == long_answer

        # 2) 验证后台子代理收件箱入队使用同一无损载荷，且 format_inbox_event_summary / envelope 不截断
        async with env.sessions.begin() as db:
            child_done = await db.get(AgentRun, child_id)
            assert child_done is not None
            await _enqueue_background_subagent_inbox(
                db,
                child_done,
                source_kind=INBOX_SOURCE_SUBAGENT_TERMINAL,
                now=shanghai_now(naive=True),
            )
            ev = await db.scalar(
                select(SessionInboxEvent).where(
                    SessionInboxEvent.session_id == sess_id,
                    SessionInboxEvent.source_run_id == child_id,
                )
            )
            assert ev is not None
            assert "answer_preview" not in ev.payload
            assert ev.payload["truncated"] is True
            assert ev.payload["full_output_artifact_id"]
            assert len(ev.payload["artifacts"]) >= 16

            summary_text = format_inbox_event_summary(ev)
            assert "report_part_14.txt" in summary_text
            assert ev.payload["full_output_artifact_id"] in summary_text
            envelope_text = format_inbox_wakeup_envelope([ev])
            assert "...[收件箱事件过长已截断]" not in envelope_text
            assert "结构化载荷：" in envelope_text
            # 提取结构化载荷确认 JSON 完整可解析
            json_line = next(line for line in envelope_text.splitlines() if line.strip().startswith("结构化载荷："))
            parsed_payload = json.loads(json_line.split("结构化载荷：", 1)[1])
            assert len(parsed_payload["artifacts"]) >= 16

        # 3) 验证 pack_inbox_wakeup_events 与 execute_session_inbox_wakeup 超出模型窗口时整条推迟而非截断破坏 JSON
        async with env.sessions.begin() as db:
            # 结束主运行使线程空闲，并把小窗口模型挂到新会话
            p_claimed = await claim_run(db, parent_id, worker_id="w-lossless-parent")
            await complete_run(db, parent_id, attempt_from_run(p_claimed), final_text="主任务完成")
            db.add(
                ModelCatalog(
                    id=2,
                    provider_id=1,
                    external_id="tight-inbox-model",
                    display_name="Tight Model",
                    capability_overrides={ModelCapability.TEXT.value: True},
                    context_window=4096,
                    creator_id=2,
                    published_version=1,
                    status=1,
                    is_deleted=0,
                )
            )
            defer_sid = str(uuid4())
            defer_tid = str(uuid4())
            db.add(AgentSession(id=defer_sid, owner_id=2, thread_id=defer_tid, title="分批推迟会话", model_id=2))
            await db.flush()
            now = shanghai_now(naive=True)
            big_answer_1 = "EV1-" + ("甲乙丙丁" * 600)
            big_answer_2 = "EV2-" + ("戊己庚辛" * 600)
            ev1 = await enqueue_session_inbox_event(
                db,
                session_id=defer_sid,
                thread_id=defer_tid,
                owner_id=2,
                source_kind=INBOX_SOURCE_WORKSPACE_TASK_TERMINAL,
                source_run_id=str(uuid4()),
                payload={"name": "任务1", "state": "completed", "answer": big_answer_1, "truncated": False, "artifacts": []},
                coalesce_seconds=0.0,
                now=now,
            )
            ev2 = await enqueue_session_inbox_event(
                db,
                session_id=defer_sid,
                thread_id=defer_tid,
                owner_id=2,
                source_kind=INBOX_SOURCE_WORKSPACE_TASK_TERMINAL,
                source_run_id=str(uuid4()),
                payload={"name": "任务2", "state": "completed", "answer": big_answer_2, "truncated": False, "artifacts": []},
                coalesce_seconds=0.0,
                now=now,
            )
            assert ev1 is not None and ev2 is not None
            ev1_id, ev2_id = ev1.id, ev2.id
            sel, defd, env_str = pack_inbox_wakeup_events([ev1, ev2], max_tokens=2048)
            assert [e.id for e in sel] == [ev1_id]
            assert [e.id for e in defd] == [ev2_id]
            assert "...[收件箱事件过长已截断]" not in env_str

        # 先消费完旧会话 pending 事件，避免 claim 到无关会话
        async with env.sessions.begin() as db:
            await db.execute(
                update(SessionInboxEvent)
                .where(SessionInboxEvent.session_id == sess_id)
                .values(state=INBOX_STATE_CONSUMED)
            )

        batch = await claim_due_session_inbox_batch("w-inbox-defer", sessions=env.sessions, include_not_due=True)
        assert batch is not None and batch.session_id == defer_sid
        wakeup_run = await execute_session_inbox_wakeup(batch, "w-inbox-defer", sessions=env.sessions)
        assert wakeup_run is not None

        async with env.sessions() as db:
            ev1_after = await db.get(SessionInboxEvent, ev1_id)
            ev2_after = await db.get(SessionInboxEvent, ev2_id)
            assert ev1_after is not None and ev1_after.state == INBOX_STATE_DISPATCHED
            assert ev1_after.consumed_by_run_id == wakeup_run.id
            # 第 2 条超出窗口未装入，必须回退 PENDING 留待下一轮投递，绝不丢失或提前确认！
            assert ev2_after is not None and ev2_after.state == INBOX_STATE_PENDING
            assert ev2_after.consumed_by_run_id is None


@pytest.mark.anyio
async def test_no_silent_truncation_on_large_child_prompts_space_context_and_compaction_config(
    tmp_path: Path,
) -> None:
    """消除静默硬截断与长任务循环配置回归：
    1) 50,000 字符子任务指令在 _format_child_input 与 render_map_item_instruction 中 100% 完整保留，超出 256,000 字符显式报错而非静默裁剪；
    2) 协作空间 6,000 字符 context_prompt 与 5,000 字符群聊消息 100% 完整进入 L4 上下文；
    3) run_harness_loop 装配 CompactOnRequest(max_per_run=None) 与 ClearToolResults(keep_turns=4)。
    """
    # 1) 大子任务简报零静默截断，超 256k 显式报错
    long_brief = "HEAD-BRIEF-" + ("详细规格要求与代码约束。" * 4500) + "-TAIL-BRIEF"
    assert len(long_brief) > 40_000
    task_in = DelegationTaskIn(role="architect", task="架构评审", instruction=long_brief)
    formatted_child = _format_child_input(task_in, "USER-REQ-HEAD-" + ("需求详情" * 4000) + "-USER-REQ-TAIL")
    assert "HEAD-BRIEF-" in formatted_child and "-TAIL-BRIEF" in formatted_child
    assert "USER-REQ-HEAD-" in formatted_child and "-USER-REQ-TAIL" in formatted_child
    assert "已截断" not in formatted_child

    mapped_input = render_map_item_instruction("处理条目：{item}\n" + long_brief, "item-alpha", 0)
    assert "HEAD-BRIEF-" in mapped_input and "-TAIL-BRIEF" in mapped_input

    with pytest.raises(ValueError, match="拒绝静默截断"):
        render_map_item_instruction("处理：{item}", "X" * (MAX_CHILD_INPUT_CHARS + 100), 0)

    # 2) 协作空间 context_prompt (>4000) 与 CollabMessage (>3000) 无硬截断
    async with v2_test_env(tmp_path, users=(TestUserSpec(1, "space-u", UserRole.USER),), login_users=False) as env:
        long_space_prompt = "SPACE-PROMPT-HEAD-" + ("协作规范条目。" * 900) + "-SPACE-PROMPT-TAIL"
        long_timeline_msg = "SPACE-MSG-HEAD-" + ("详细技术讨论内容。" * 600) + "-SPACE-MSG-TAIL"
        assert len(long_space_prompt) > 4000
        assert len(long_timeline_msg) > 3000

        async with env.sessions.begin() as db:
            sp = CollabSpace(
                id="sp-notrunc",
                owner_id=1,
                title="长背景群",
                context_prompt=long_space_prompt,
            )
            db.add(sp)
            db.add(CollabSpaceMember(space_id=sp.id, user_id=1, role=SpaceMemberRole.OWNER.value))
            db.add(
                CollabMessage(
                    id=str(uuid4()),
                    space_id=sp.id,
                    seq=1,
                    sender_type=SpaceSenderType.USER.value,
                    sender_user_id=1,
                    content=long_timeline_msg,
                    mentions=[],
                    artifact_ids=[],
                    payload={},
                )
            )
            sp_run = await create_run(
                db,
                1,
                input_text="请基于全部背景回复",
                space_id=sp.id,
                triggered_by_user_id=1,
                trigger_message_seq=2,
            )
            sp_run_id = sp_run.id

        async with env.sessions() as db:
            loaded_run = await db.get(AgentRun, sp_run_id)
            assert loaded_run is not None
            contribs = await _space_run_context_provider(db, loaded_run, catalog_model=None, resume=False)
            docs_by_source = {d.source: d.content for c in contribs for d in c.documents}
            assert "SPACE-PROMPT-HEAD-" in docs_by_source["collab_space_context"]
            assert "-SPACE-PROMPT-TAIL" in docs_by_source["collab_space_context"]
            assert "SPACE-MSG-HEAD-" in docs_by_source["collab_space_timeline"]
            assert "-SPACE-MSG-TAIL" in docs_by_source["collab_space_timeline"]

        # 3) 验证真实 run_harness_loop 装配的 Agent 能力配置：CompactOnRequest(max_per_run=None) & ClearToolResults(keep_turns=4)
        captured_caps: list[object] = []
        orig_agent_init = Agent.__init__

        def _spy_agent_init(self, *args, **kwargs):
            captured_caps.extend(kwargs.get("capabilities") or ())
            return orig_agent_init(self, *args, **kwargs)

        async with env.sessions.begin() as db:
            loop_run = await create_run(db, 1, input_text="检查长任务压缩配置")
            loop_run_id = loop_run.id

        Agent.__init__ = _spy_agent_init  # type: ignore[method-assign]
        try:
            done = await execute_text_run(
                env.sessions,
                loop_run_id,
                ScriptedChatModel([ModelResponse(parts=[TextPart(content="ok")])]),
            )
            assert done.state == RunState.COMPLETED
        finally:
            Agent.__init__ = orig_agent_init  # type: ignore[method-assign]

        compact_caps = [c for c in captured_caps if isinstance(c, CompactOnRequest)]
        assert len(compact_caps) == 1
        assert compact_caps[0].max_per_run is None

        clear_caps = [
            tier
            for c in captured_caps
            for tier in (getattr(c, "tiers", ()) or ())
            if isinstance(tier, ClearToolResults)
        ]
        assert len(clear_caps) == 1
        assert clear_caps[0].keep_turns == 4


@pytest.mark.slow
@pytest.mark.anyio
async def test_inbox_wakeup_enforces_max_run_input_chars_strict_fifo_and_oversized_single_event(
    tmp_path: Path,
) -> None:
    """长任务收件箱唤醒反例回归：
    1) 12 条大事件（每条渲染含 summary+JSON 约 28k 字符，总计 >330k 字符但仍在 128k Token 窗口内）：
       execute_session_inbox_wakeup 必须满足 len(input_text) <= MAX_RUN_INPUT_CHARS（256,000）且零 ValueError；
       严格按 FIFO 前缀标记 CONSUMED，精确后缀保留 PENDING 留待下一波次投递；
    2) pack_inbox_wakeup_events 遇到首条放不下的事件必须立即停止并推迟该事件及全部后续事件（严禁跳过 #2 提前投递 #3）；
    3) 单条超 256k 字符事件必须降级去重/紧凑化且保留完整产物指针，绝不超限卡死收件箱队列。
    """
    now = shanghai_now(naive=True)

    # 1) 严格 FIFO 顺序验证：ev1(小) + ev2(大，超限) + ev3(极小，若用 continue 会被乱序提前投递)
    ev_small_1 = SessionInboxEvent(
        id="ev-fifo-1",
        session_id="s-fifo",
        thread_id="t-fifo",
        owner_id=2,
        source_kind=INBOX_SOURCE_SUBAGENT_TERMINAL,
        source_run_id="r-1",
        payload={"name": "任务1", "state": "completed", "answer": "A" * 4000},
        state=INBOX_STATE_PENDING,
        due_at=now,
    )
    ev_big_2 = SessionInboxEvent(
        id="ev-fifo-2",
        session_id="s-fifo",
        thread_id="t-fifo",
        owner_id=2,
        source_kind=INBOX_SOURCE_SUBAGENT_TERMINAL,
        source_run_id="r-2",
        payload={"name": "任务2", "state": "completed", "answer": "B" * 20_000},
        state=INBOX_STATE_PENDING,
        due_at=now,
    )
    ev_tiny_3 = SessionInboxEvent(
        id="ev-fifo-3",
        session_id="s-fifo",
        thread_id="t-fifo",
        owner_id=2,
        source_kind=INBOX_SOURCE_SUBAGENT_TERMINAL,
        source_run_id="r-3",
        payload={"name": "任务3", "state": "completed", "answer": "tiny"},
        state=INBOX_STATE_PENDING,
        due_at=now,
    )
    fifo_sel, fifo_def, fifo_env = pack_inbox_wakeup_events(
        [ev_small_1, ev_big_2, ev_tiny_3],
        max_tokens=120_000,
        max_chars=12_000,
    )
    assert [e.id for e in fifo_sel] == ["ev-fifo-1"]
    assert [e.id for e in fifo_def] == ["ev-fifo-2", "ev-fifo-3"]
    assert len(fifo_env) <= 12_000

    # 2) 单条超大事件（summary + raw_json > 256,000 字符）：不丢产物指针且绝不超过 MAX_RUN_INPUT_CHARS
    ev_huge_dup = SessionInboxEvent(
        id="ev-huge-1",
        session_id="s-huge",
        thread_id="t-huge",
        owner_id=2,
        source_kind=INBOX_SOURCE_SUBAGENT_TERMINAL,
        source_run_id="r-huge",
        payload={
            "name": "超大任务",
            "state": "completed",
            "answer": "HUGE-HEAD-" + ("X" * 145_000) + "-HUGE-TAIL",
            "full_output_artifact_id": "art-full-huge-1",
            "full_output_filename": "full_output.md",
            "artifacts": [{"artifact_id": "art-extra-1", "filename": "result.csv"}],
        },
        state=INBOX_STATE_PENDING,
        due_at=now,
    )
    huge_sel, huge_def, huge_env = pack_inbox_wakeup_events(
        [ev_huge_dup],
        max_tokens=120_000,
        max_chars=MAX_RUN_INPUT_CHARS,
    )
    assert [e.id for e in huge_sel] == ["ev-huge-1"]
    assert huge_def == []
    assert len(huge_env) <= MAX_RUN_INPUT_CHARS
    assert "art-full-huge-1" in huge_env
    assert "art-extra-1" in huge_env
    assert "HUGE-HEAD-" in huge_env and "-HUGE-TAIL" in huge_env

    # 2b) 极端单条事件（仅正文就超 256,000 字符）：紧凑化保留交付物指针且将后续事件推迟至下一波次
    ev_extreme = SessionInboxEvent(
        id="ev-extreme-1",
        session_id="s-huge",
        thread_id="t-huge",
        owner_id=2,
        source_kind=INBOX_SOURCE_SUBAGENT_TERMINAL,
        source_run_id="r-extreme",
        payload={
            "name": "极端超长任务",
            "state": "completed",
            "answer": "EXTREME-HEAD-" + ("Y" * 300_000) + "-EXTREME-TAIL",
            "full_output_artifact_id": "art-full-extreme-1",
            "full_output_filename": "extreme_full.md",
            "artifacts": [{"artifact_id": "art-ext-2", "filename": "data.json"}],
        },
        state=INBOX_STATE_PENDING,
        due_at=now,
    )
    ext_sel, ext_def, ext_env = pack_inbox_wakeup_events(
        [ev_extreme, ev_tiny_3],
        max_tokens=120_000,
        max_chars=MAX_RUN_INPUT_CHARS,
    )
    assert [e.id for e in ext_sel] == ["ev-extreme-1"]
    assert [e.id for e in ext_def] == ["ev-fifo-3"]
    assert len(ext_env) <= MAX_RUN_INPUT_CHARS
    assert "art-full-extreme-1" in ext_env
    assert "art-ext-2" in ext_env
    assert "EXTREME-HEAD-" in ext_env and "-EXTREME-TAIL" in ext_env

    # 3) 端到端 execute_session_inbox_wakeup：12 条大事件总字符 >330,000（<128k tokens）分两波次严格 FIFO 消费
    async with v2_test_env(tmp_path, users=_USERS, seed=_seed_model, login_users=False) as env:
        async with env.sessions.begin() as db:
            db.add(
                ModelCatalog(
                    id=3,
                    provider_id=1,
                    external_id="wide-128k-model",
                    display_name="Wide 128K Model",
                    capability_overrides={ModelCapability.TEXT.value: True},
                    context_window=128_000,
                    creator_id=2,
                    published_version=1,
                    status=1,
                    is_deleted=0,
                )
            )
            sid = str(uuid4())
            tid = str(uuid4())
            db.add(AgentSession(id=sid, owner_id=2, thread_id=tid, title="超256k收件箱回归", model_id=3))
            await db.flush()
            ordered_ids: list[str] = []
            for i in range(12):
                # 每条 answer ~14,500 ASCII 字符 -> summary + raw_json 约 ~29,500 字符 -> 12 条合计 >350,000 字符 (~88k tokens < 120k)
                ev = await enqueue_session_inbox_event(
                    db,
                    session_id=sid,
                    thread_id=tid,
                    owner_id=2,
                    source_kind=INBOX_SOURCE_WORKSPACE_TASK_TERMINAL,
                    source_run_id=f"src-run-{i:02d}-{uuid4().hex[:8]}",
                    payload={
                        "name": f"大输出任务-{i:02d}",
                        "state": "completed",
                        "answer": f"EV-{i:02d}-" + ("abcdefghij" * 1450),
                        "truncated": True,
                        "full_output_artifact_id": f"art-full-{i:02d}",
                        "artifacts": [{"artifact_id": f"art-full-{i:02d}", "filename": f"out_{i:02d}.txt"}],
                    },
                    coalesce_seconds=0.0,
                    now=now,
                )
                assert ev is not None
                ordered_ids.append(ev.id)

        batch_1 = await claim_due_session_inbox_batch("w-inbox-256k-1", sessions=env.sessions, include_not_due=True)
        assert batch_1 is not None and batch_1.session_id == sid
        wave_1_run = await execute_session_inbox_wakeup(batch_1, "w-inbox-256k-1", sessions=env.sessions)
        assert wave_1_run is not None

        async with env.sessions() as db:
            rows_after_w1 = {
                ev.id: ev
                for ev in (
                    await db.scalars(
                        select(SessionInboxEvent).where(SessionInboxEvent.id.in_(ordered_ids))
                    )
                ).all()
            }
            dispatched_prefix = [eid for eid in ordered_ids if rows_after_w1[eid].state == INBOX_STATE_DISPATCHED]
            pending_suffix = [eid for eid in ordered_ids if rows_after_w1[eid].state == INBOX_STATE_PENDING]
            assert 1 <= len(dispatched_prefix) < len(ordered_ids)
            assert len(pending_suffix) >= 1
            # 严格 FIFO 切分：投递绑定阶段必须是 dispatched 精确前缀（尚未被模型执行前绝不提前标为 consumed），pending 必须是精确后缀
            assert dispatched_prefix + pending_suffix == ordered_ids
            for eid in dispatched_prefix:
                assert rows_after_w1[eid].consumed_by_run_id == wave_1_run.id
            for eid in pending_suffix:
                assert rows_after_w1[eid].consumed_by_run_id is None

        # 完成第 1 波次主运行（触发终态确认 dispatched -> consumed），第 2 波次无缝消费剩余 FIFO 后缀
        async with env.sessions.begin() as db:
            w1_claimed = await claim_run(db, wave_1_run.id, worker_id="w-inbox-256k-exec1")
            await complete_run(db, w1_claimed.id, attempt_from_run(w1_claimed), final_text="第一波已处理")

        batch_2 = await claim_due_session_inbox_batch("w-inbox-256k-2", sessions=env.sessions, include_not_due=True)
        assert batch_2 is not None and list(batch_2.event_ids) == pending_suffix
        wave_2_run = await execute_session_inbox_wakeup(batch_2, "w-inbox-256k-2", sessions=env.sessions)
        assert wave_2_run is not None

        async with env.sessions.begin() as db:
            w2_claimed = await claim_run(db, wave_2_run.id, worker_id="w-inbox-256k-exec2")
            await complete_run(db, w2_claimed.id, attempt_from_run(w2_claimed), final_text="第二波已处理")

        async with env.sessions() as db:
            remaining_pending = list(
                (
                    await db.scalars(
                        select(SessionInboxEvent).where(
                            SessionInboxEvent.id.in_(ordered_ids),
                            SessionInboxEvent.state != INBOX_STATE_CONSUMED,
                        )
                    )
                ).all()
            )
            assert remaining_pending == []


def test_context_budget_preview_mode_does_not_drop_l4_l5_when_enforce_window_false() -> None:
    """Long-Task Context 预览模式回归：enforce_window=False 时，即使 L3 耗尽窗口余额也不得提前丢弃 L4/L5。"""
    l3_msg = ModelRequest(parts=[UserPromptPart(content="历史长对话 " + ("甲乙丙丁" * 600))])
    l1_msg = ModelRequest(parts=[UserPromptPart(content="当前用户输入")])
    l4_frag = ContextFragment(
        fragment_id="l4-doc-1",
        layer=ContextLayer.L4,
        source_type="project_instructions",
        content="关键项目规范背景内容",
    )
    l5_frag = ContextFragment(
        fragment_id="l5-mem-1",
        layer=ContextLayer.L5,
        source_type="long_term_memory",
        content="关键长期记忆背景内容",
    )
    res = assemble_model_request_context(
        base_messages=[l3_msg, l1_msg],
        extra_fragments=[l4_frag, l5_frag],
        context_window=1024,
        max_output_tokens=256,
        enforce_window=False,
    )
    dropped_ids = {d.fragment_id for d in res.report.dropped}
    assert "l4-doc-1" not in dropped_ids
    assert "l5-mem-1" not in dropped_ids
    assert "l4-doc-1" in res.report.kept_fragment_ids
    assert "l5-mem-1" in res.report.kept_fragment_ids
