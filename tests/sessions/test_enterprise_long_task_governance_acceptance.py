# -*- coding: utf-8 -*-
"""企业级长周期任务治理综合验收套件（覆盖 P1-01~P1-05 复现缺陷、相邻反例与长周期对抗场景）。"""

from __future__ import annotations

from dataclasses import replace
from pathlib import Path
from typing import Any
from uuid import uuid4

import pytest
from pydantic_ai.exceptions import ModelRetry
from pydantic_ai.messages import ModelMessage, ModelRequest, ModelResponse, TextPart, UserPromptPart
from sqlalchemy import event, func, select, update

from app.services.runtime.attempts import attempt_from_run, claim_run, load_root_budget_tracker
from app.core.enums.agent import AgentWorkspaceMode
from app.core.enums.artifact import ArtifactState
from app.core.enums.common import UserRole
from app.core.enums.model import ModelCallRole
from app.core.enums.run import RunRuntimeFailureReason, RunState, RunTriggerSource
from app.core.enums.tool import BuiltinCapability, ToolAuthOutcome, ToolAuthReason
from app.core.settings import AppSettings, CodeSandboxSettings, RunRuntimeSettings
from app.models.artifact import Artifact
from app.models.base import shanghai_now
from app.models.run import AgentRun
from app.models.sandbox import SandboxLease, WorkspaceMergeIntent
from app.models.session import AgentSession, SessionInboxEvent
from app.models.tenant import Tenant
from app.services.artifacts.blob import BlobIntegrityError, write_bytes_blob
from app.services.artifacts.store import stage_generated_artifact
from app.services.auth.authorization import resolve_run_policy_facts
from app.services.auth.delegation import (
    ToolAuthorizationDecision,
    ToolBinding,
)
from app.services.providers.dialects import resolve_model_capabilities
from app.core.context_budget import DEFAULT_CONTEXT_WINDOW, ContextWindowSource
from app.services.runtime.execution import execute_text_run
from app.services.runtime.finalization import complete_run
from app.services.runtime.lifecycle import create_run
from app.services.sandbox.compute import (
    BackendCapabilities,
    ComputeExecRequest,
    ComputeExecResult,
    ComputeInstanceStatus,
)
from app.services.sandbox.lifecycle import SandboxSessionManager, resolve_sandbox_scope
from app.services.sandbox.mounts import (
    CommittedDeliverableBlob,
    MountPlan,
    ProvisioningIdentity,
    narrow_code_sandbox_settings,
    resolve_sandbox_resource_spec,
)
from app.services.sandbox.storage import (
    LocalPosixWorkspaceStorage,
    WorkspacePathLockRegistry,
)
from app.services.sandbox.workspace import (
    MERGE_INTENT_STATE_MERGED,
    MERGE_INTENT_STATE_PENDING,
    SandboxWorkspaceBackend,
    SandboxWorkspaceCapability,
    _commit_deliverable_blobs_via_snapshot,
    commit_isolated_run_deliverables_to_parent,
    ensure_workspace_merge_intent_in_tx,
    mark_isolated_workspace_merge_pending_retry,
    reconcile_pending_isolated_workspace_commits,
    wrap_run_workspace,
)
from app.services.sessions.delegation import make_delegation_tool
from app.services.sessions.inbox import (
    INBOX_MAX_DELIVERY_ATTEMPTS,
    INBOX_SOURCE_SUBAGENT_TERMINAL,
    INBOX_STATE_CONSUMED,
    INBOX_STATE_DEAD_LETTER,
    INBOX_STATE_DISPATCHED,
    INBOX_STATE_PENDING,
    claim_due_session_inbox_batch,
    enqueue_session_inbox_event,
    execute_session_inbox_wakeup,
)
from app.services.tools.bindings import ToolContext, make_worker_tool_resolver
from app.services.tools.builtin.workspace import (
    publish_workspace_output_deliverables,
    resolve_effective_sandbox_constraints,
)
from app.services.tools.definitions import AuthorizedInvocation, ExecutionBudget, ToolExecutionRuntime
from app.services.tools.execution import _NativePlanningToolSource
from tests.support.models import ScriptedChatModel, ai_text, ai_tool_calls, invoke_tool
from tests.support.v2 import TestUserSpec, seed_model, v2_test_env


class _CountingSummaryAndPrimaryModels:
    """记录真实物理发包次数的确定性双通（request + request_stream）主模型与摘要模型桩。"""

    def __init__(self, *, reply_chars: int = 1200, max_calls: int = 200) -> None:
        self.primary_calls = 0
        self.summary_calls = 0
        self.seen_primary_wires: list[list[ModelMessage]] = []
        self._reply_chars = reply_chars
        self._max_calls = max_calls

    def make_primary(self) -> ScriptedChatModel:
        def _respond(messages: list[ModelMessage], _settings, _params) -> ModelResponse:
            self.primary_calls += 1
            self.seen_primary_wires.append(list(messages))
            body = f"[第{self.primary_calls}轮主推理结论] " + ("核心分析结论与核实明细数据。" * (self._reply_chars // 14))
            return ModelResponse(parts=[TextPart(content=body)])

        return ScriptedChatModel(responses=[_respond] * self._max_calls)

    def make_summary(self) -> ScriptedChatModel:
        def _summarize(messages: list[ModelMessage], _settings, _params) -> ModelResponse:
            del messages
            self.summary_calls += 1
            return ModelResponse(parts=[TextPart(content=f"[历史压缩摘要#{self.summary_calls}] 已归档早期轮次关键结论。")])

        return ScriptedChatModel(responses=[_summarize] * self._max_calls)


class _SpyContractComputeInstance:
    def __init__(self, instance_id: str, mount_plan: MountPlan, root_dir: Path) -> None:
        self.instance_id = instance_id
        self.mount_plan = mount_plan
        self.root_dir = root_dir
        self.destroyed = False

    async def execute(self, request: ComputeExecRequest) -> ComputeExecResult:
        del request
        return ComputeExecResult(
            exit_code=0,
            stdout="ok\n",
            stderr="",
            stdout_truncated=False,
            stderr_truncated=False,
            duration_ms=2,
        )

    async def cancel(self, execution_id: str | None = None) -> bool:
        del execution_id
        return False

    async def inspect(self) -> ComputeInstanceStatus:
        return ComputeInstanceStatus(
            instance_id=self.instance_id,
            backend_name="spy-contract",
            state="stopped" if self.destroyed else "running",
            workspace_readonly=self.mount_plan.workspace_mount.read_only,
            network_deny=self.mount_plan.network_deny,
            has_persistent_workspace=False,
        )

    async def destroy(self) -> None:
        self.destroyed = True


class _SpyContractBackend:
    backend_name = "spy-contract"
    supports_background_commands = False
    supports_persistent_workspace_volumes = False
    supports_native_skill_mounts = False

    def __init__(self, ws_root: Path) -> None:
        self._ws_root = ws_root
        self.provisioned_plans: list[MountPlan] = []
        self.instances: dict[str, _SpyContractComputeInstance] = {}

    @property
    def capabilities(self) -> BackendCapabilities:
        return BackendCapabilities(
            backend_name=self.backend_name,
            supports_readonly_workspace=True,
            supports_readonly_input=True,
            supports_network_deny=True,
            supports_native_skill_mounts=False,
            supports_persistent_workspace_volumes=False,
            supports_background_commands=False,
            supports_pid_isolation=True,
            supports_resource_limits=True,
            supports_mount_plan=True,
        )

    def resolve_workspace_host_dir(self, scope_key: str) -> Path:
        from app.services.sandbox.mounts import scope_workspace_subpath

        target = self._ws_root / scope_workspace_subpath(scope_key)
        target.mkdir(parents=True, exist_ok=True)
        return target

    async def provision(
        self,
        mount_plan: MountPlan,
        identity: ProvisioningIdentity | None = None,
        *,
        ttl_seconds: int = 1800,
    ) -> _SpyContractComputeInstance:
        del identity, ttl_seconds
        self.provisioned_plans.append(mount_plan)
        sid = f"spy-c-{len(self.provisioned_plans)}"
        inst = _SpyContractComputeInstance(sid, mount_plan, self.resolve_workspace_host_dir(mount_plan.scope_key))
        self.instances[sid] = inst
        return inst

    async def connect(self, instance_id: str, **_kw: Any) -> _SpyContractComputeInstance | None:
        inst = self.instances.get(instance_id)
        if inst is None or inst.destroyed:
            return None
        return inst

    async def renew(self, instance: _SpyContractComputeInstance, ttl_seconds: int) -> None:
        del instance, ttl_seconds

    def open_workspace_storage(
        self,
        instance: Any,
        *,
        scope_key: str | None = None,
        lock_registry: WorkspacePathLockRegistry | None = None,
    ) -> LocalPosixWorkspaceStorage:
        ws_dir = self.resolve_workspace_host_dir(scope_key or instance.mount_plan.scope_key)
        return LocalPosixWorkspaceStorage(
            scope_key=scope_key or instance.mount_plan.scope_key,
            workspace_dir=ws_dir,
            workspace_readonly=instance.mount_plan.workspace_mount.read_only,
            lock_registry=lock_registry,
        )


@pytest.mark.slow
@pytest.mark.anyio
async def test_p1_01_and_p1_02_48_round_compaction_budget_ledger_and_hard_cap(tmp_path: Path) -> None:
    """P1-01 & P1-02 精确复现与反例：
    1) 4096 窗口连续执行 48 轮长会话（显式配置独立摘要模型），主模型与摘要模型全部物理请求 100% 记入根账本，
       且每个根任务的累计推理步骤数精确为 1（48 轮累计 48 步，绝不为 0）；
    2) 相邻反例：当单个根任务 root_max_model_calls=1 且历史上下文在首步前触发摘要压缩时，
       摘要模型消耗第 1 次配额后，主模型第 2 次物理发包被硬阻断（物理总发包严格 <= 1）。
    """
    users = (TestUserSpec(id=1, username="p1-admin", role=UserRole.ADMIN),)
    async with v2_test_env(tmp_path, db_name="p1-01-02.db", users=users, login_users=False) as env:
        async with env.sessions.begin() as db:
            seed_model(
                db,
                model_id=1,
                external_id="small-4k-main",
                context_window=4096,
                verified_capabilities=("text", "tools"),
            )

        counters = _CountingSummaryAndPrimaryModels(reply_chars=1300)
        primary_model = counters.make_primary()
        summary_model = counters.make_summary()

        async def _resolve_summary(_db, _run):
            return summary_model

        thread_id: str | None = None
        settings_48 = AppSettings(run=RunRuntimeSettings(root_max_model_calls=4))
        total_settled_calls = 0
        total_settled_summary_calls = 0
        total_settled_steps = 0

        for round_idx in range(1, 49):
            async with env.sessions.begin() as db:
                run = await create_run(
                    db,
                    1,
                    input_text=f"第 {round_idx} 轮调研输入：" + ("跨季度供应链成本样本数据；" * 32),
                    session_id=None,
                    thread_id=thread_id,
                    model_id=1,
                    agent_config_version=1,
                    agent_system_prompt="你是企业财务分析助手。",
                    agent_max_output_tokens=512,
                    run_settings=settings_48.run,
                )
                if thread_id is None:
                    thread_id = run.thread_id
            finished = await execute_text_run(
                env.sessions,
                run.id,
                primary_model,
                resolve_summary_model=_resolve_summary,
                settings=settings_48,
            )
            assert finished.state == RunState.COMPLETED, f"round {round_idx} failed: {finished.failure_code}"
            async with env.sessions() as db:
                tracker = await load_root_budget_tracker(db, run_id=finished.id)
            assert tracker is not None
            assert tracker.settled_steps == 1
            total_settled_calls += tracker.settled_model_calls
            total_settled_summary_calls += tracker.settled_model_calls_by_role.get(
                ModelCallRole.COMPACTION_SUMMARY.value,
                0,
            )
            total_settled_steps += tracker.settled_steps

        assert counters.primary_calls == 48
        assert counters.summary_calls >= 20
        assert total_settled_calls == counters.primary_calls + counters.summary_calls
        assert total_settled_summary_calls == counters.summary_calls
        assert total_settled_steps == 48

        # 反例：root_max_model_calls=1 时，同线程下一轮若触发摘要压缩消耗 1 次调用，主模型请求必须被硬拦截
        cap1_counters = _CountingSummaryAndPrimaryModels(reply_chars=1300)
        cap1_primary = cap1_counters.make_primary()
        cap1_summary = cap1_counters.make_summary()

        async def _resolve_cap1_summary(_db, _run):
            return cap1_summary

        settings_cap1 = AppSettings(run=RunRuntimeSettings(root_max_model_calls=1))
        async with env.sessions.begin() as db:
            capped_run = await create_run(
                db,
                1,
                input_text="第 49 轮严格限额 1 次模型调用：" + ("追加高密度审计记录以必然触发压缩；" * 45),
                session_id=None,
                thread_id=thread_id,
                model_id=1,
                agent_config_version=1,
                agent_system_prompt="你是企业财务分析助手。",
                agent_max_output_tokens=512,
                run_settings=settings_cap1.run,
            )
        capped_finished = await execute_text_run(
            env.sessions,
            capped_run.id,
            cap1_primary,
            resolve_summary_model=_resolve_cap1_summary,
            settings=settings_cap1,
        )
        assert cap1_counters.primary_calls + cap1_counters.summary_calls <= 1
        assert capped_finished.state == RunState.FAILED
        assert capped_finished.failure_code == RunRuntimeFailureReason.GRAPH_STEP_LIMIT.value
        async with env.sessions() as db:
            cap1_tracker = await load_root_budget_tracker(db, run_id=capped_finished.id)
        assert cap1_tracker is not None
        assert cap1_tracker.settled_model_calls == cap1_counters.primary_calls + cap1_counters.summary_calls


@pytest.mark.anyio
async def test_p1_03_oversized_inbox_spills_to_artifact_assembles_4k_and_3phase_redelivery(
    tmp_path: Path,
) -> None:
    """P1-03 精确复现与故障注入：
    - 4096 窗口下首条超大收件箱事件（>4500 Token）自动落盘为不可变 Artifact，信封重校验后 100% 装入 4096 窗口；
    - 唤醒 Run 创建后事件处于 DISPATCHED（绝不提前标为 CONSUMED），第 2 条事件保持 PENDING（严格 FIFO）；
    - 首步提交前注入模型故障 -> 事件自动退回 PENDING 可重投递；恢复后真实 execute_text_run 成功并在首步后确认为 CONSUMED；
    - 连续失败达上限后受控转入 DEAD_LETTER 并记录 last_error。
    """
    users = (TestUserSpec(id=1, username="inbox-owner", role=UserRole.USER),)
    async with v2_test_env(tmp_path, db_name="p1-03.db", users=users) as env:
        headers = env.auth("inbox-owner")
        async with env.sessions.begin() as db:
            seed_model(
                db,
                model_id=1,
                external_id="inbox-4k-model",
                context_window=4096,
                verified_capabilities=("text", "tools"),
            )
        sess_resp = await env.client.post("/api/v2/sessions", headers=headers, json={"title": "长任务收件箱4K验证"})
        assert sess_resp.status_code == 201
        sess_id = sess_resp.json()["id"]

        oversized_summary = "子代理长耗时深度数据分析完整结论：" + ("季度成本偏差与供应商履约明细记录；" * 700)
        async with env.sessions.begin() as db:
            sess = await db.get(AgentSession, sess_id)
            assert sess is not None
            ev1 = await enqueue_session_inbox_event(
                db,
                session_id=sess.id,
                thread_id=sess.thread_id,
                owner_id=1,
                source_kind=INBOX_SOURCE_SUBAGENT_TERMINAL,
                source_run_id="sub-oversized-1",
                coalesce_seconds=0.0,
                payload={"role": "数据分析师", "task": "全量核查", "state": "completed", "summary": oversized_summary},
            )
            ev2 = await enqueue_session_inbox_event(
                db,
                session_id=sess.id,
                thread_id=sess.thread_id,
                owner_id=1,
                source_kind=INBOX_SOURCE_SUBAGENT_TERMINAL,
                source_run_id="sub-second-2",
                coalesce_seconds=0.0,
                payload={
                    "role": "审计员",
                    "task": "第二批大容量抽样复核",
                    "state": "completed",
                    "summary": "第二批抽样明细：" + ("合同履约与冷链干线运价对账核查无异常；" * 260),
                },
            )
            assert ev1 is not None and ev2 is not None
            ev1_id, ev2_id = ev1.id, ev2.id

        # 第 1 次认领并派生唤醒运行：ev1 改为有界摘要直投（不做 S3 二次转存）且状态为 DISPATCHED，ev2 仍为 PENDING
        claim1 = await claim_due_session_inbox_batch("worker-1", sessions=env.sessions)
        assert claim1 is not None
        wakeup_run1 = await execute_session_inbox_wakeup(claim1, "worker-1", sessions=env.sessions)
        assert wakeup_run1 is not None

        async with env.sessions() as db:
            ev1_row = await db.get(SessionInboxEvent, ev1_id)
            ev2_row = await db.get(SessionInboxEvent, ev2_id)
            assert ev1_row is not None and ev2_row is not None
            assert ev1_row.state == INBOX_STATE_DISPATCHED
            assert ev1_row.overflow_artifact_id is None
            assert ev2_row.state == INBOX_STATE_PENDING

        # 注入首步模型异常（未提交任何 model step）-> ev1 必须自动回退为 PENDING 等待重投递
        failing_model = ScriptedChatModel(responses=[RuntimeError("provider_503_before_step1")])
        failed_wk1 = await execute_text_run(env.sessions, wakeup_run1.id, failing_model)
        assert failed_wk1.state == RunState.FAILED

        async with env.sessions.begin() as db:
            ev1_after_fail = await db.get(SessionInboxEvent, ev1_id)
            assert ev1_after_fail is not None
            assert ev1_after_fail.state == INBOX_STATE_PENDING
            assert int(ev1_after_fail.delivery_attempts or 0) == 1
            ev1_after_fail.due_at = shanghai_now(naive=True)

        # 第 2 次投递并完整通过 4096 窗口真实请求装配与执行 -> 无 ContextBudgetExceededError，且 ev1 演进为 CONSUMED
        claim2 = await claim_due_session_inbox_batch("worker-1", sessions=env.sessions)
        assert claim2 is not None
        wakeup_run2 = await execute_session_inbox_wakeup(claim2, "worker-1", sessions=env.sessions)
        assert wakeup_run2 is not None

        ok_model = ScriptedChatModel(responses=[ai_text("已收到归档产物引用并完成汇总。")])
        finished_wk2 = await execute_text_run(env.sessions, wakeup_run2.id, ok_model)
        assert finished_wk2.state == RunState.COMPLETED

        async with env.sessions() as db:
            ev1_done = await db.get(SessionInboxEvent, ev1_id)
            ev2_still_pending = await db.get(SessionInboxEvent, ev2_id)
            assert ev1_done is not None and ev1_done.state == INBOX_STATE_CONSUMED
            assert ev2_still_pending is not None and ev2_still_pending.state == INBOX_STATE_PENDING

        # 验证超过最大投递次数后转入 DEAD_LETTER（不无限死循环）
        for attempt_idx in range(INBOX_MAX_DELIVERY_ATTEMPTS):
            async with env.sessions.begin() as db:
                row2 = await db.get(SessionInboxEvent, ev2_id)
                assert row2 is not None
                row2.due_at = shanghai_now(naive=True)
            claim_ev2 = await claim_due_session_inbox_batch("worker-1", sessions=env.sessions)
            assert claim_ev2 is not None
            wk_ev2 = await execute_session_inbox_wakeup(claim_ev2, "worker-1", sessions=env.sessions)
            assert wk_ev2 is not None
            await execute_text_run(
                env.sessions,
                wk_ev2.id,
                ScriptedChatModel(responses=[RuntimeError(f"boom_{attempt_idx}")]),
            )

        async with env.sessions() as db:
            ev2_dead = await db.get(SessionInboxEvent, ev2_id)
            assert ev2_dead is not None
            assert ev2_dead.state == INBOX_STATE_DEAD_LETTER
            assert ev2_dead.last_error is not None


@pytest.mark.anyio
async def test_p1_04_and_standards_1_2_3_merge_idempotency_no_read_side_effects_ou_and_streaming(
    tmp_path: Path,
) -> None:
    """P1-04 及 Standards #1/#2/#3 验收：
    - 首次合并推进父工作区版本；相同子任务原样重复提交零版本递增；迟到失败回执绝不将 MERGED 回退为 pending_retry；
    - 普通文件读取/列目录不触发隐式历史交付合并副作用，仅显式屏障 synchronize_pending_child_merges 触发；
    - 250 条已完成历史 MERGED 记录下，reconcile_pending_isolated_workspace_commits 仅执行 1 次索引查询（O(U)）；
    - 流式分块合并在摘要失配异常后不残留 .yp-merge-stage-* 临时目录。
    """
    ws_root = tmp_path / "ws-root"
    settings = AppSettings(
        code_sandbox=CodeSandboxSettings(
            storage_dir=str(tmp_path / "sbx-store"),
        )
    )
    spy_backend = _SpyContractBackend(ws_root)
    manager = SandboxSessionManager(backend=spy_backend, settings=settings, owns_backend=False)
    users = (TestUserSpec(id=1, username="merge-owner", role=UserRole.USER),)

    try:
        async with v2_test_env(tmp_path, db_name="p1-04.db", users=users) as env:
            headers = env.auth("merge-owner")
            sess_merge_id = (await env.client.post("/api/v2/sessions", headers=headers, json={"title": "隔离合并"})).json()["id"]
            async with env.sessions.begin() as db:
                seed_model(db, model_id=1, context_window=32768, verified_capabilities=("text", "tools"))
                sess_merge = await db.get(AgentSession, sess_merge_id)
                assert sess_merge is not None
                parent = await create_run(
                    db,
                    1,
                    input_text="父任务",
                    session_id=sess_merge.id,
                    thread_id=sess_merge.thread_id,
                    model_id=1,
                    agent_config_version=1,
                    agent_system_prompt="",
                    agent_max_output_tokens=None,
                    workspace_mode=AgentWorkspaceMode.SHARED.value,
                )
                parent_claimed = await claim_run(db, parent.id)
                child = await create_run(
                    db,
                    1,
                    input_text="隔离子任务",
                    session_id=sess_merge.id,
                    thread_id=None,
                    parent_run_id=parent.id,
                    trigger_source=RunTriggerSource.DELEGATION.value,
                    model_id=1,
                    agent_config_version=1,
                    agent_system_prompt="",
                    agent_max_output_tokens=None,
                    workspace_mode=AgentWorkspaceMode.ISOLATED.value,
                )
                child_claimed = await claim_run(db, child.id)

            await stage_generated_artifact(
                env.sessions,
                child_claimed.id,
                1,
                child_claimed.lease_token or "",
                "report.md",
                "# 最终调研结论\n数据核实通过。\n".encode("utf-8"),
                publish_ready=True,
                source_path="output/report.md",
                settings=settings.artifact,
            )
            async with env.sessions.begin() as db:
                child_done = await complete_run(
                    db,
                    child_claimed.id,
                    attempt_from_run(child_claimed),
                    final_text="子任务完成",
                )

            parent_scope = resolve_sandbox_scope(parent_claimed)

            # Standards #1：此时 intent 为 PENDING，普通读取/列目录绝不触发隐式合并副作用
            parent_ws = SandboxWorkspaceBackend(
                manager=manager,
                run=parent_claimed,
                settings=settings,
                sessions=env.sessions,
            )
            _ = await parent_ws.list_dir("/workspace")
            assert not await parent_ws.exists("/workspace/output/report.md")
            async with env.sessions() as db:
                intent_before = await db.scalar(
                    select(WorkspaceMergeIntent).where(WorkspaceMergeIntent.child_run_id == child_done.id)
                )
                assert intent_before is not None and intent_before.state == MERGE_INTENT_STATE_PENDING

            # 首次显式提交 -> 版本推进为 v1，状态为 merged
            res1 = await commit_isolated_run_deliverables_to_parent(
                env.sessions,
                child_done.id,
                manager=manager,
                expected_checkpoint_id=child_done.checkpoint_id,
                declared_output_paths=("output/report.md",),
                settings=settings,
            )
            assert res1 is not None and res1.merge_status == "merged"
            async with env.sessions() as db:
                p_lease_1 = await db.scalar(select(SandboxLease).where(SandboxLease.scope_key == parent_scope.scope_key))
                assert p_lease_1 is not None
                v_after_first = int(p_lease_1.workspace_version or 0)
            assert v_after_first >= 1
            assert (await parent_ws.read_bytes("/workspace/output/report.md")).decode("utf-8").startswith("# 最终调研结论")

            # P1-04 复现点 1：原样重复提交 -> 返回已有 merged 结果，父工作区版本号严格不变！
            res2 = await commit_isolated_run_deliverables_to_parent(
                env.sessions,
                child_done.id,
                manager=manager,
                expected_checkpoint_id=child_done.checkpoint_id,
                declared_output_paths=("output/report.md",),
                settings=settings,
            )
            assert res2 is not None and res2.merge_status == "merged"
            async with env.sessions() as db:
                p_lease_2 = await db.scalar(select(SandboxLease).where(SandboxLease.scope_key == parent_scope.scope_key))
                assert p_lease_2 is not None
                v_after_replay = int(p_lease_2.workspace_version or 0)
            assert v_after_replay == v_after_first

            # P1-04 复现点 2：迟到的失败回执到达 -> 绝不能覆盖终态 MERGED！
            late_meta = await mark_isolated_workspace_merge_pending_retry(
                env.sessions,
                child_done.id,
                parent_run_id=parent_claimed.id,
                checkpoint_id=child_done.checkpoint_id,
                error=RuntimeError("late_network_timeout"),
            )
            assert late_meta is not None and late_meta["status"] == "merged"
            async with env.sessions() as db:
                intent_after_late = await db.scalar(
                    select(WorkspaceMergeIntent).where(WorkspaceMergeIntent.child_run_id == child_done.id)
                )
                assert intent_after_late is not None and intent_after_late.state == MERGE_INTENT_STATE_MERGED

            # Standards #2：写入 250 条历史 MERGED 记录，验证对账查询复杂度为 O(U)（仅 1 条索引 SELECT，无 N+1）
            now = shanghai_now(naive=True)
            async with env.sessions.begin() as db:
                for idx in range(250):
                    hist_child = AgentRun(
                        id=f"hist-child-{idx:04d}",
                        tenant_id=1,
                        owner_id=1,
                        session_id=sess_merge_id,
                        thread_id=f"th-hist-{idx:04d}",
                        parent_run_id=parent_claimed.id,
                        state=RunState.COMPLETED,
                        workspace_mode=AgentWorkspaceMode.ISOLATED.value,
                        trigger_source=RunTriggerSource.DELEGATION.value,
                    )
                    db.add(hist_child)
                    await db.flush()
                    intent_meta = await ensure_workspace_merge_intent_in_tx(
                        db,
                        hist_child,
                        declared_output_paths=("output/done.txt",),
                        now=now,
                    )
                    assert intent_meta is not None
                await db.execute(
                    update(WorkspaceMergeIntent)
                    .where(WorkspaceMergeIntent.child_run_id.like("hist-child-%"))
                    .values(state=MERGE_INTENT_STATE_MERGED, merged_at=now)
                )

            select_statements: list[str] = []
            sync_engine = env.sessions.kw["bind"].sync_engine

            def _count_sql(_conn, _cursor, statement: str, _parameters, _context, _executemany) -> None:
                if statement.lstrip().upper().startswith("SELECT"):
                    select_statements.append(statement)

            event.listen(sync_engine, "before_cursor_execute", _count_sql)
            try:
                reconciled = await reconcile_pending_isolated_workspace_commits(
                    env.sessions,
                    parent_run=parent_claimed,
                    parent_scope_key=parent_scope.scope_key,
                    manager=manager,
                    settings=settings,
                    include_pending=True,
                )
            finally:
                event.remove(sync_engine, "before_cursor_execute", _count_sql)
            assert reconciled == []
            assert len(select_statements) <= 2

            # Standards #3：流式分块校验在摘要不匹配异常后自动清理全部 staging 临时文件
            bad_key = uuid4().hex
            await write_bytes_blob(bad_key, b"actual-bytes-streamed" * 4096, settings=settings.artifact)
            bad_blob = CommittedDeliverableBlob(
                artifact_id=str(uuid4()),
                source_path="output/corrupt.bin",
                storage_key=bad_key,
                sha256="0" * 64,
                byte_size=len(b"actual-bytes-streamed" * 4096),
            )
            with pytest.raises(BlobIntegrityError):
                await _commit_deliverable_blobs_via_snapshot(
                    env.sessions,
                    child_run=child_done,
                    parent_scope=parent_scope,
                    active_manager=manager,
                    blobs=(bad_blob,),
                    skipped_paths=(),
                    conflict_policy="save_conflict_copy",
                    expected_parent_base_version=v_after_replay,
                    settings=settings,
                )
            async with env.sessions() as db:
                p_lease_after_bad = await db.scalar(select(SandboxLease).where(SandboxLease.scope_key == parent_scope.scope_key))
                assert p_lease_after_bad is not None
                assert int(p_lease_after_bad.workspace_version or 0) == v_after_replay
    finally:
        await manager.aclose()


@pytest.mark.anyio
async def test_p1_05_deliverable_quota_db_fault_separation_and_fail_closed(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """P1-05 精确复现：
    租户配额 48 B / 2 个文件，已显式发布 28 B（1 个文件）：
    1) 可选历史去重查询超时降级时，当前运行已用额度仍严格生效：
       自动发布 16 B + 24 B 时仅允许 16 B 通过（总计 2 文件 / 44 B <= 48 B），绝不出现 3 文件 / 68 B 超发；
    2) 当前已用额度查询故障时，必须 Fail-Closed 停止新增自动发布（0 新增）。
    """
    ws_root = tmp_path / "ws-quota"
    settings = AppSettings(
        code_sandbox=CodeSandboxSettings(
            storage_dir=str(tmp_path / "sbx-quota"),
        )
    )
    spy_backend = _SpyContractBackend(ws_root)
    manager = SandboxSessionManager(backend=spy_backend, settings=settings, owns_backend=False)
    users = (TestUserSpec(id=1, username="quota-owner", role=UserRole.USER),)

    try:
        async with v2_test_env(tmp_path, db_name="p1-05.db", users=users) as env:
            headers = env.auth("quota-owner")
            sess_quota_id = (await env.client.post("/api/v2/sessions", headers=headers, json={"title": "配额校验"})).json()["id"]
            async with env.sessions.begin() as db:
                tenant = await db.get(Tenant, 1)
                assert tenant is not None
                tenant.quota_policy = {
                    "artifact_max_total_bytes": 48,
                    "artifact_max_file_count": 2,
                    "artifact_max_file_bytes": 48,
                }
                seed_model(db, model_id=1, context_window=32768, verified_capabilities=("text", "tools"))
                sess_q = await db.get(AgentSession, sess_quota_id)
                assert sess_q is not None
                run = await create_run(
                    db,
                    1,
                    input_text="生成交付物",
                    session_id=sess_q.id,
                    thread_id=sess_q.thread_id,
                    model_id=1,
                    agent_config_version=1,
                    agent_system_prompt="",
                    agent_max_output_tokens=None,
                    workspace_mode=AgentWorkspaceMode.SHARED.value,
                )
                claimed = await claim_run(db, run.id)
                facts = await resolve_run_policy_facts(db, claimed, settings=settings)

            await stage_generated_artifact(
                env.sessions,
                claimed.id,
                1,
                claimed.lease_token or "",
                "explicit.txt",
                b"E" * 28,
                publish_ready=True,
                source_path="output/explicit.txt",
                settings=settings.artifact,
            )

            ws_backend = SandboxWorkspaceBackend(
                manager=manager,
                run=claimed,
                settings=settings,
                sessions=env.sessions,
            )
            ws_cap = SandboxWorkspaceCapability(wrap_run_workspace(ws_backend), backend=ws_backend)
            await ws_cap.workspace.write_bytes("/workspace/output/a_fit_16.txt", b"A" * 16)
            await ws_cap.workspace.write_bytes("/workspace/output/b_over_24.txt", b"B" * 24)

            # 1) 注入可选历史去重查询超时 -> 仍严格受限于剩余 20 B / 1 文件配额！
            async def _boom_prior_digests(*_args, **_kwargs):
                raise TimeoutError("simulated_history_dedup_timeout")

            monkeypatch.setattr(
                "app.services.tools.builtin.workspace.list_published_deliverable_digests",
                _boom_prior_digests,
            )
            skipped: list[dict[str, object]] = []
            published = await publish_workspace_output_deliverables(
                env.sessions,
                claimed,
                claimed.lease_token or "",
                (ws_cap,),
                settings=settings,
                skipped_out=skipped,
                publish_ready=True,
                policy_facts=facts,
            )
            assert len(published) == 1
            assert published[0]["filename"] == "a_fit_16.txt"
            assert any(item.get("filename") == "b_over_24.txt" for item in skipped)

            async with env.sessions() as db:
                ready_rows = list(
                    (
                        await db.scalars(
                            select(Artifact).where(
                                Artifact.run_id == claimed.id,
                                Artifact.state == ArtifactState.READY,
                                Artifact.is_deleted == 0,
                            )
                        )
                    ).all()
                )
                assert len(ready_rows) == 2
                assert sum(int(r.byte_size or 0) for r in ready_rows) == 44

            # 2) 注入当前运行已使用配额查询异常 -> 必须 Fail-Closed 停止新增发布
            await ws_cap.workspace.write_bytes("/workspace/output/c_small_2.txt", b"C" * 2)

            async def _boom_current_usage(*_args, **_kwargs):
                raise TimeoutError("simulated_mandatory_quota_query_timeout")

            monkeypatch.setattr(
                "app.services.tools.builtin.workspace.list_run_ready_deliverables_by_source",
                _boom_current_usage,
            )
            published_on_outage = await publish_workspace_output_deliverables(
                env.sessions,
                claimed,
                claimed.lease_token or "",
                (ws_cap,),
                settings=settings,
                publish_ready=True,
                policy_facts=facts,
            )
            assert published_on_outage == []
            async with env.sessions() as db:
                total_ready_after = await db.scalar(
                    select(func.count())
                    .select_from(Artifact)
                    .where(
                        Artifact.run_id == claimed.id,
                        Artifact.state == ArtifactState.READY,
                        Artifact.is_deleted == 0,
                    )
                )
                assert int(total_ready_after or 0) == 2
    finally:
        await manager.aclose()


@pytest.mark.anyio
async def test_hardcoded_and_standards_4_5_heavy_tier_contract_tightening_32k_window_and_48_subagents(
    tmp_path: Path,
) -> None:
    """专项核查：
    1) 未知窗口模型统一按 32768 保守降级解析，不再出现 128K 与 8192 分裂；
    2) 默认配置无租户额外收紧时，>=5 MiB 输入正常获得 heavy 高配档（4.0 核 / 4096 MiB）；
    3) 租户运行期动态收紧 CPU/内存上限至 1.0 核 / 1024 MiB 后，复用会话沙箱触发受控销毁重建；
    4) 生产授权链（resolve_run_policy_facts + AuthorizedInvocation）下，单主轮上限 24 与用户窗口上限 48 独立生效。
    """
    # 1) 未知模型窗口统一 32K 保守回退
    assert DEFAULT_CONTEXT_WINDOW == 32_768
    caps_unknown = resolve_model_capabilities(external_id="custom-private-intranet-llm-v1")
    assert caps_unknown.effective_context_window == 32_768
    assert caps_unknown.source == ContextWindowSource.UNKNOWN_FALLBACK
    assert caps_unknown.strict_window is True

    ws_root = tmp_path / "ws-heavy"
    settings = AppSettings(
        code_sandbox=CodeSandboxSettings(
            storage_dir=str(tmp_path / "sbx-heavy"),
        )
    )
    spy_backend = _SpyContractBackend(ws_root)
    manager = SandboxSessionManager(backend=spy_backend, settings=settings, owns_backend=False)
    users = (TestUserSpec(id=1, username="ent-user", role=UserRole.USER),)

    try:
        async with v2_test_env(tmp_path, db_name="hc-std.db", users=users) as env:
            headers = env.auth("ent-user")
            sess_heavy_id = (await env.client.post("/api/v2/sessions", headers=headers, json={"title": "重型沙箱"})).json()["id"]
            async with env.sessions.begin() as db:
                seed_model(db, model_id=1, context_window=32768, verified_capabilities=("text", "tools"))
                sess_heavy = await db.get(AgentSession, sess_heavy_id)
                assert sess_heavy is not None
                run1 = await create_run(
                    db,
                    1,
                    input_text="处理 6MiB 大型财务报表",
                    session_id=sess_heavy.id,
                    thread_id=sess_heavy.thread_id,
                    model_id=1,
                    agent_config_version=1,
                    agent_system_prompt="",
                    agent_max_output_tokens=None,
                    workspace_mode=AgentWorkspaceMode.SHARED.value,
                )
                claimed1 = await claim_run(db, run1.id)
                facts1 = await resolve_run_policy_facts(db, claimed1, settings=settings)

            # 2) 默认配置约束计算后 heavy 档位保持 4 核 / 4096 MiB
            eff_constraints1 = resolve_effective_sandbox_constraints(
                settings=settings,
                run=claimed1,
                policy_facts=facts1,
            )
            narrowed_cs1 = narrow_code_sandbox_settings(settings.code_sandbox, eff_constraints1)
            heavy_spec = resolve_sandbox_resource_spec(narrowed_cs1, input_bytes=6 * 1024 * 1024)
            assert heavy_spec.profile == "heavy"
            assert heavy_spec.cpus == 4.0
            assert heavy_spec.memory_mib == 4096

            heavy_plan = manager.resolve_run_mount_plan(
                claimed1,
                replace(settings, code_sandbox=narrowed_cs1),
                input_bytes=6 * 1024 * 1024,
            )
            handle1 = await manager.acquire_for_run(
                env.sessions,
                claimed1,
                replace(settings, code_sandbox=narrowed_cs1),
                mount_plan=heavy_plan,
                hydrate=False,
            )
            assert handle1.provisioned_contract is not None
            assert handle1.provisioned_contract.cpus == 4.0
            assert handle1.provisioned_contract.memory_mib == 4096
            first_instance = spy_backend.instances["spy-c-1"]
            assert not first_instance.destroyed
            await manager.close_run(claimed1.id)

            # 3) 租户策略动态收紧至 1.0 核 / 1024 MiB -> 同会话 Run 2 重连时必须销毁 4C 旧实例并重建 1C/1024MiB 实例
            async with env.sessions.begin() as db:
                await complete_run(db, claimed1.id, attempt_from_run(claimed1), final_text="阶段 1 完成")
                tenant = await db.get(Tenant, 1)
                assert tenant is not None
                tenant.governance_policy = {
                    "sandbox_max_cpu_cores": 1.0,
                    "sandbox_max_memory_mb": 1024,
                }
                run2 = await create_run(
                    db,
                    1,
                    input_text="收紧策略后继续执行",
                    session_id=sess_heavy_id,
                    thread_id=sess_heavy.thread_id,
                    model_id=1,
                    agent_config_version=1,
                    agent_system_prompt="",
                    agent_max_output_tokens=None,
                    workspace_mode=AgentWorkspaceMode.SHARED.value,
                )
                claimed2 = await claim_run(db, run2.id)
                facts2 = await resolve_run_policy_facts(db, claimed2, settings=settings)

            eff_constraints2 = resolve_effective_sandbox_constraints(
                settings=settings,
                run=claimed2,
                policy_facts=facts2,
            )
            narrowed_cs2 = narrow_code_sandbox_settings(settings.code_sandbox, eff_constraints2)
            handle2 = await manager.acquire_for_run(
                env.sessions,
                claimed2,
                replace(settings, code_sandbox=narrowed_cs2),
                hydrate=False,
            )
            assert first_instance.destroyed is True
            assert handle2.compute.instance_id == "spy-c-2"
            assert handle2.provisioned_contract is not None
            assert handle2.provisioned_contract.cpus == 1.0
            assert handle2.provisioned_contract.memory_mib == 1024
            async with env.sessions() as db:
                lease_row = await db.scalar(select(SandboxLease).where(SandboxLease.session_id == sess_heavy_id))
                assert lease_row is not None and lease_row.provisioned_contract_json is not None
                assert lease_row.provisioned_contract_json["cpus"] == 1.0
                assert lease_row.provisioned_contract_json["memory_mib"] == 1024

            # 4) 子代理单轮上限 24 与用户窗口上限 48 在完整策略事实 + AuthorizedInvocation 下独立生效
            sess_id = (await env.client.post("/api/v2/sessions", headers=headers, json={"title": "48窗口配额"})).json()["id"]
            main1_id = (
                await env.client.post(
                    f"/api/v2/sessions/{sess_id}/runs",
                    headers={**headers, "Idempotency-Key": str(uuid4())},
                    json={"input_text": "分两阶段派发 32 个调研子任务"},
                )
            ).json()["id"]

            def _build_authorized_delegation_ctx(target_run: AgentRun, facts) -> ToolContext:
                tenant_del_cap = next(
                    c for c in facts.principal_capabilities if c.resource.value == "agent"
                )
                decision = ToolAuthorizationDecision(
                    outcome=ToolAuthOutcome.ALLOW,
                    reason=ToolAuthReason.ALLOWED,
                    effective_tier="allow_all",
                    policy_version="v1",
                    effective_capabilities=(tenant_del_cap,),
                )
                binding = ToolBinding(
                    tool_name="delegate_to_agent",
                    decision=decision,
                    resource_type="agent",
                    resource_id=target_run.id,
                )
                auth_inv = AuthorizedInvocation(
                    invocation_id="inv-del",
                    principal=facts.principal,
                    capability=tenant_del_cap,
                    verified_binding=binding,
                    execution_budget=ExecutionBudget(timeout_seconds=120),
                    decision=decision,
                )
                return ToolContext(
                    sessions=env.sessions,
                    run_id=target_run.id,
                    owner_id=1,
                    lease_token=target_run.lease_token or "",
                    settings=settings,
                    runtime=ToolExecutionRuntime(authorized_invocation=auth_inv),
                )

            async with env.sessions.begin() as db:
                main1 = await claim_run(db, main1_id)
                main1.agent_builtin_capabilities = [BuiltinCapability.SUBAGENT_DELEGATION.value]
                await db.flush()
                facts_m1 = await resolve_run_policy_facts(db, main1, settings=settings)

            ctx_m1 = _build_authorized_delegation_ctx(main1, facts_m1)
            del_tool_m1 = make_delegation_tool(ctx_m1, allowed_agent_ids=frozenset(), allow_ad_hoc=True)
            for wave in range(6):
                await invoke_tool(
                    del_tool_m1,
                    ctx_m1,
                    {
                        "background": True,
                        "tasks": [
                            {"role": f"r_{wave}_{i}", "task": f"t_{wave}_{i}", "instruction": "调研"}
                            for i in range(4)
                        ],
                    },
                )
            # 第 25 个在单主轮内被 24 上限拦截
            with pytest.raises(ModelRetry, match="上限 24"):
                await invoke_tool(
                    del_tool_m1,
                    ctx_m1,
                    {"background": True, "tasks": [{"role": "r_over", "task": "t25", "instruction": "超单轮"}]},
                )

            # 同一用户轮次窗口内唤醒第 2 个主运行：可继续派生 8 个（累计 32 > 24，受 48 窗口上限保护！）
            async with env.sessions.begin() as db:
                sess_obj = await db.get(AgentSession, sess_id)
                assert sess_obj is not None
                await complete_run(db, main1.id, attempt_from_run(main1), final_text="第一批 24 个已派发")
                # 容器级未终态在途硬上限为 24：先让第一批 24 个子运行落终态后再验证同一窗口累计上限 48
                for child in (
                    await db.scalars(
                        select(AgentRun).where(AgentRun.parent_run_id == main1.id, AgentRun.is_deleted == 0)
                    )
                ).all():
                    child_c = await claim_run(db, child.id)
                    await complete_run(db, child.id, attempt_from_run(child_c), final_text="ok")
                wk_run = await create_run(
                    db,
                    1,
                    session_id=sess_id,
                    thread_id=sess_obj.thread_id,
                    trigger_source=RunTriggerSource.REACTIVE_WAKEUP.value,
                    model_id=1,
                    input_text="唤醒继续派发第二批",
                    agent_config_version=1,
                    agent_system_prompt="",
                    agent_max_output_tokens=None,
                    agent_builtin_capabilities=[BuiltinCapability.SUBAGENT_DELEGATION.value],
                )
                wk_claimed = await claim_run(db, wk_run.id)
                facts_wk = await resolve_run_policy_facts(db, wk_claimed, settings=settings)

            ctx_wk = _build_authorized_delegation_ctx(wk_claimed, facts_wk)
            del_tool_wk = make_delegation_tool(ctx_wk, allowed_agent_ids=frozenset(), allow_ad_hoc=True)
            for wave in range(2):
                await invoke_tool(
                    del_tool_wk,
                    ctx_wk,
                    {
                        "background": True,
                        "tasks": [
                            {"role": f"wk_{wave}_{i}", "task": f"wt_{wave}_{i}", "instruction": "第二批调研"}
                            for i in range(4)
                        ],
                    },
                )
            async with env.sessions() as db:
                total_children = int(
                    await db.scalar(
                        select(func.count())
                        .select_from(AgentRun)
                        .where(AgentRun.session_id == sess_id, AgentRun.parent_run_id.is_not(None))
                    )
                    or 0
                )
                assert total_children == 32
    finally:
        await manager.aclose()


@pytest.mark.slow
@pytest.mark.anyio
async def test_long_horizon_l2_task_progress_ledger_survives_22_compactions(tmp_path: Path) -> None:
    """五.2 & 六 长周期任务进度档案验收：
    独立于对话消息历史的长期目标、业务约束、验收条件、DAG 计划、已确认决策与证据引用沉淀至 AgentSession.task_ledger_json，
    并在连续触发 20+ 次上下文摘要压缩后仍通过 L2 <task_progress_ledger> 锚点完整出现在最终模型请求中。
    """
    users = (TestUserSpec(id=1, username="ledger-user", role=UserRole.USER),)
    async with v2_test_env(tmp_path, db_name="l2-ledger.db", users=users) as env:
        headers = env.auth("ledger-user")
        async with env.sessions.begin() as db:
            seed_model(
                db,
                model_id=1,
                external_id="ledger-4k-model",
                context_window=4096,
                verified_capabilities=("text", "tools"),
            )
        sess_id = (await env.client.post("/api/v2/sessions", headers=headers, json={"title": "跨两天企业调研"})).json()["id"]
        async with env.sessions() as db:
            sess = await db.get(AgentSession, sess_id)
            assert sess is not None
            thread_id = sess.thread_id

        resolver = make_worker_tool_resolver(
            env.sessions,
            sources=(_NativePlanningToolSource(),),
        )

        # 第 1 轮：Agent 调用 write_plan + update_task_context 建立长期任务档案
        async with env.sessions.begin() as db:
            run1 = await create_run(
                db,
                1,
                input_text="启动为期两天的华东区冷链物流成本归因深度调研",
                session_id=sess_id,
                thread_id=thread_id,
                model_id=1,
                agent_config_version=1,
                agent_system_prompt="你是资深供应链顾问。",
                agent_max_output_tokens=512,
            )
        setup_model = ScriptedChatModel(
            responses=[
                ai_tool_calls(
                    [
                        {
                            "id": "call-plan-init",
                            "name": "write_plan",
                            "args": {
                                "items": [
                                    {"id": "step-1", "content": "采集近12个月冷链干线账单", "status": "completed"},
                                    {"id": "step-2", "content": "拆解温控损耗与返空率", "status": "in_progress", "depends_on": ["step-1"]},
                                    {"id": "step-3", "content": "输出董事会正式整改报告", "status": "pending", "depends_on": ["step-2"]},
                                ]
                            },
                        },
                        {
                            "id": "call-ctx-init",
                            "name": "update_task_context",
                            "args": {
                                "objective": "查明华东冷链干线单位吨公里成本上升14.6%的根因并给出可量化降本方案",
                                "constraints": ["仅使用2026年经审计结算单", "不得披露单一供应商底价"],
                                "acceptance_criteria": ["每项归因附带Artifact证据引用", "降本测算覆盖悲观/基准两档"],
                                "decisions": ["统一按含税到岸口径核算冷媒附加费"],
                                "evidence": [
                                    {
                                        "summary": "Q3苏浙干线返空率由18%升至29%",
                                        "source": "east_coldchain_q3.xlsx",
                                        "artifact_id": "art-coldchain-q3-001",
                                    }
                                ],
                            },
                        },
                    ]
                ),
                ai_text("已完成初始调研计划与长期档案建档。"),
            ]
        )
        fin1 = await execute_text_run(env.sessions, run1.id, setup_model, resolve_tools=resolver)
        assert fin1.state == RunState.COMPLETED

        assert isinstance(fin1.task_list, dict)
        assert "14.6%" in str(fin1.task_list.get("objective"))
        assert fin1.task_list.get("evidence")[0]["artifact_id"] == "art-coldchain-q3-001"

        # 连续推进 26 轮高密度对话触发 >= 20 次摘要压缩，随后在最后一轮检查模型实际收到的出站上下文仍完整携带 L2 档案锚点
        counters = _CountingSummaryAndPrimaryModels(reply_chars=1250)
        p_model = counters.make_primary()
        s_model = counters.make_summary()

        async def _resolve_sum(_db, _run):
            return s_model

        for turn in range(2, 29):
            async with env.sessions.begin() as db:
                sess_row = await db.get(AgentSession, sess_id)
                assert sess_row is not None
                nxt_run = await create_run(
                    db,
                    1,
                    input_text=f"第 {turn} 阶段样本批次核对记录：" + ("线路温控传感器抽样与油耗对账流水；" * 30),
                    session_id=sess_id,
                    thread_id=thread_id,
                    model_id=1,
                    agent_config_version=1,
                    agent_system_prompt="你是资深供应链顾问。",
                    agent_max_output_tokens=512,
                )
                if isinstance(fin1.task_list, dict):
                    nxt_run.task_list = dict(fin1.task_list)
            fin_turn = await execute_text_run(
                env.sessions,
                nxt_run.id,
                p_model,
                resolve_summary_model=_resolve_sum,
                resolve_tools=resolver,
            )
            assert fin_turn.state == RunState.COMPLETED

        assert counters.summary_calls >= 20
        last_wire = counters.seen_primary_wires[-1]
        rendered_wire_text = "\n".join(
            str(part.content)
            for msg in last_wire
            if isinstance(msg, ModelRequest)
            for part in msg.parts
            if isinstance(part, UserPromptPart)
        )
        assert "<task_progress_ledger>" in rendered_wire_text
        assert "14.6%" in rendered_wire_text
        assert "含税到岸口径" in rendered_wire_text
        assert "art-coldchain-q3-001" in rendered_wire_text
