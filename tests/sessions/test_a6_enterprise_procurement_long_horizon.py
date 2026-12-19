# -*- coding: utf-8 -*-
"""A6 企业采购长周期综合验收套件与规模/公平性基准（Issue #39 · 五.A6）。

覆盖：
1. 11 步端到端企业采购长周期工作流（`@pytest.mark.slow`）：
   - Task A 结构化建档（objective / constraints / acceptance_criteria / decisions / evidence / DAG items）；
   - 100+ 确定性自主推理与工具步 + 20+ 次 SummarizingCompaction 紧窗口压缩，验证 L2 `<task_progress_ledger>` 保活、
     `settled_steps == actual committed model steps`、`settled_model_calls == primary + summary + subagent`、
     `root_budget_state < 24 KiB`；
   - 显式 `plan_item_id` 并行子代理委派（重名计划项改名/重排/乱序完成零错绑）+ `>= 5 MiB` 报价包触发 `heavy`
     `4C/4096MiB` 沙箱，随后租户动态收紧策略至 `1C/1024MiB` 强制受控销毁重建；
   - Task A 中途取消/暂停 -> 同会话开启无关合同审阅 Task B（零继承 Task A 计划/目标/意图）-> `resume_task_id` 恢复 Task A；
   - 审批等待释放执行槽（`INTERRUPTED` -> 槽位释放可调度其他运行 -> `resolve_interrupt` -> `resume=True` 续跑）；
   - Worker 故障转移与代次围栏（旧 Worker 迟到动作回执与迟到合并失败回执均被拒绝）；
   - 外部凭证/授权实时撤销（`ResourceGrant` 撤销后 MCP 执行立即被拒）；
   - 瞬态 DB/Blob 故障注入（配额查询故障 Fail-Closed、Blob 摘要异常无 staging 残留并可恢复至 `MERGED`）；
   - `UNKNOWN` 外部询价邮件副作用守卫（同运行与跨运行均阻断重复发送，人工 `reconcile_unknown_action` 后放行）；
   - 运维冷恢复重建（仅凭持久化 DB 表重建等待/阻塞态、最后已提交步骤、按角色成本拆解、交付物到任务项血缘）。
2. 规模与公平性基准：
   - `10 / 100 / 500` 条历史 `MERGED` 子代理：$O(U)$ 对账 SQL（`<= 2` SELECT）、普通读取 0 副作用、多 MiB 流式合并峰值内存（`tracemalloc`）；
   - `100 / 1,000 / 10,000` 次预算账本结算：序列化体积 `< 24 KiB` 与单次结算延迟；
   - 双租户 1 槽 / 4 槽混合（交互 / 审批恢复 / 后台）公平调度基准（max wait、P95/P99、租户份额、零饥饿）。
"""

from __future__ import annotations

import asyncio
from collections import Counter
from dataclasses import replace
from datetime import datetime, timedelta
from decimal import Decimal
import hashlib
import json
from pathlib import Path
import time
import tracemalloc
from types import SimpleNamespace
from typing import Any
from uuid import uuid4

from pydantic import BaseModel
from pydantic_ai.exceptions import ToolFailed
from pydantic_ai.messages import ModelMessage, ModelRequest, ModelResponse, TextPart, ToolCallPart, UserPromptPart
import pytest
from sqlalchemy import event, func, select, update
from sqlalchemy.ext.asyncio import async_sessionmaker

from app.core.concurrency import QoSLane, RootUsageBudgetTracker
from app.core.enums.agent import AgentWorkspaceMode
from app.core.enums.artifact import ArtifactState
from app.core.enums.common import UserRole
from app.core.enums.governance import GranteeType, ResourceType
from app.core.enums.mcp import McpAuthType, McpSelectionMode, McpTransport
from app.core.enums.model import ModelCallRole
from app.core.enums.run import (
    InterruptDecision,
    InterruptKind,
    InterruptState,
    RunCallKind,
    RunExecutionMode,
    RunState,
    RunTriggerSource,
    ToolActionState,
    ToolFailureDisposition,
)
from app.core.enums.tool import (
    BuiltinCapability,
    RecoveryPolicy,
    ToolActionDomain,
    ToolApprovalMode,
    ToolAuthOutcome,
    ToolAuthReason,
    ToolEffect,
    ToolKind,
)
from app.core.settings import AppSettings, ArtifactStorageSettings, CodeSandboxSettings, RunRuntimeSettings
from app.core.tenant import tenant_scope
from app.models.agent import AgentConfig
from app.models.artifact import Artifact
from app.models.base import shanghai_now
from app.models.governance import ResourceGrant
from app.models.mcp import AgentMcpConnection, McpConnection, McpConnectionTool
from app.models.run import AgentRun, RunInterrupt, RunStepSnapshot, RunToolAction
from app.models.sandbox import SandboxLease, WorkspaceMergeIntent
from app.models.session import AgentSession
from app.models.tenant import Tenant
from app.schemas.task_list import summarize_task_list_progress
from app.services.artifacts.blob import BlobIntegrityError, write_bytes_blob
from app.services.artifacts.store import stage_generated_artifact
from app.services.auth.authorization import register_resource_fact_resolver, resolve_run_policy_facts
from app.services.auth.delegation import ToolAuthorizationDecision, ToolBinding, ToolDefinition
from app.services.mcp.tool_source import McpToolSource, resolve_mcp_tool_facts, snapshot_run_mcp_tools
from app.services.runtime.attempts import (
    attempt_from_run,
    claim_run,
)
from app.services.runtime.execution import execute_text_run
from app.services.runtime.finalization import complete_run, fail_run
from app.services.runtime.interrupts import resolve_interrupt
from app.services.runtime.lifecycle import acknowledge_cancel, create_run
from app.services.harness.state import HarnessState
from app.services.runtime.steps import save_step_snapshot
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
    scope_workspace_subpath,
)
from app.services.sandbox.storage import (
    LocalWorkspaceStorageAdapter,
    WorkspacePathLockRegistry,
    commit_deliverable_blobs_to_parent_workspace,
    read_workspace_meta_sync,
)
from app.services.sandbox.workspace import (
    MERGE_INTENT_STATE_MERGED,
    MERGE_INTENT_STATE_PENDING,
    SandboxWorkspaceBackend,
    SandboxWorkspaceCapability,
    commit_isolated_run_deliverables_to_parent,
    ensure_workspace_merge_intent_in_tx,
    mark_isolated_workspace_merge_pending_retry,
    reconcile_pending_isolated_workspace_commits,
    wrap_run_workspace,
)
from app.services.sessions.delegation import (
    make_delegation_tool,
    register_delegation_plugins,
)
from app.services.sessions.service import cancel_session_supervision_tree, register_session_plugins
from app.services.tools.bindings import (
    ToolContext,
    ToolSourceContext,
    ToolSpec,
    build_tool_spec,
    finalize_resolved_toolset,
    make_worker_tool_resolver,
)
from app.services.tools.builtin.workspace import (
    publish_workspace_output_deliverables,
    resolve_effective_sandbox_constraints,
)
from app.services.tools.definitions import (
    AuthorizedInvocation,
    ExecutionBudget,
    ToolCatalogEntry,
    ToolExecutionRuntime,
)
from app.services.tools.execution import (
    _NativePlanningToolSource,
    unregister_plan_store,
)
from app.services.tools.invocation import (
    PlannedToolActionInput,
    acquire_action_dispatch,
    canonicalize_tool_arguments,
    complete_action_dispatch,
    prepare_planned_tool_actions,
    reconcile_unknown_action,
    run_governed_tool_call,
)
from app.services.worker.admission import DatabaseRunQueue, FairSchedulingPolicy
from tests.support.models import ScriptedChatModel, ai_text, ai_tool_calls, make_test_tool
from tests.support.v2 import TestUserSpec, create_test_sqlite_engine, seed_model, v2_test_env

_MAX_BUDGET_LEDGER_BYTES = 24 * 1024


class _SupplierDossierArgs(BaseModel):
    supplier_id: str
    batch: int


class _ApproveShortlistArgs(BaseModel):
    shortlist_id: str
    vendor_ids: list[str]


class _DeliverableFileArgs(BaseModel):
    filename: str


class _ProcurementToolSource:
    """确定性企业采购验收工具源：提供只读供应商档案查询与需审批入围名单确认工具。"""

    catalog_entries: tuple[ToolCatalogEntry, ...] = (
        ToolCatalogEntry(
            model_name="fetch_supplier_dossier",
            display_name="拉取供应商资质档案",
            description="按供应商编号分批拉取经审计的资质、交期与报价明细",
            tier="domain",
            prompt_group="procurement",
        ),
        ToolCatalogEntry(
            model_name="approve_supplier_shortlist",
            display_name="审批确认供应商入围名单",
            description="提交高风险采购入围名单并触发人工审批中断",
            tier="domain",
            prompt_group="procurement",
        ),
    )

    def __init__(self, *, approved_shortlists: list[dict[str, Any]]) -> None:
        self._approved_shortlists = approved_shortlists
        self.fetched_suppliers: list[str] = []

    async def capabilities(self, _db, _run, *, context: ToolSourceContext) -> tuple[Any, ...]:
        del context
        return ()

    async def specs(self, _db, run: AgentRun, *, context: ToolSourceContext) -> tuple[ToolSpec, ...]:
        del context

        async def _fetch_supplier(supplier_id: str, batch: int) -> str:
            self.fetched_suppliers.append(supplier_id)
            digest = hashlib.sha256(f"{supplier_id}:{batch}".encode("utf-8")).hexdigest()[:12]
            return json.dumps(
                {
                    "supplier_id": supplier_id,
                    "batch": batch,
                    "iso9001": True,
                    "lead_time_days": 14 + (batch % 9),
                    "unit_price_cny": round(128.5 + (batch % 17) * 0.75, 2),
                    "audit_digest": digest,
                    "notes": f"供应商 {supplier_id} 第 {batch} 批精密封装良率 99.{batch % 9}% 核验记录，符合华东交期基准。",
                },
                ensure_ascii=False,
            )

        async def _approve_shortlist(shortlist_id: str, vendor_ids: list[str]) -> str:
            record = {"shortlist_id": shortlist_id, "vendor_ids": list(vendor_ids)}
            self._approved_shortlists.append(record)
            return json.dumps({"approved": True, **record}, ensure_ascii=False)

        fetch_tool = make_test_tool(
            "fetch_supplier_dossier",
            _fetch_supplier,
            description="拉取指定供应商资质与报价档案",
            args_model=_SupplierDossierArgs,
            requires_approval=False,
            effect=ToolEffect.READ,
            recovery=RecoveryPolicy.SAFE,
        )
        approve_tool = make_test_tool(
            "approve_supplier_shortlist",
            _approve_shortlist,
            description="提交供应商入围名单审批确认",
            args_model=_ApproveShortlistArgs,
            requires_approval=True,
            effect=ToolEffect.WRITE,
            recovery=RecoveryPolicy.MANUAL,
        )

        fetch_spec = build_tool_spec(
            ToolDefinition(
                name="fetch_supplier_dossier",
                effect=ToolEffect.READ,
                recovery=RecoveryPolicy.SAFE,
                call_kind=RunCallKind.TOOL,
                display_name="拉取供应商资质档案",
                prompt_group="procurement",
                action_domain=ToolActionDomain.PERSISTENT_ACTION,
            ),
            factory=lambda _ctx, _t=fetch_tool: _t,
            enabled=lambda current: current.id == run.id,
            decision=ToolAuthorizationDecision(
                outcome=ToolAuthOutcome.ALLOW,
                reason=ToolAuthReason.ALLOWED,
                source="procurement-test",
            ),
        )
        approve_spec = build_tool_spec(
            ToolDefinition(
                name="approve_supplier_shortlist",
                effect=ToolEffect.WRITE,
                recovery=RecoveryPolicy.MANUAL,
                call_kind=RunCallKind.TOOL,
                display_name="审批确认供应商入围名单",
                prompt_group="procurement",
                action_domain=ToolActionDomain.PERSISTENT_ACTION,
                default_requires_approval=True,
            ),
            factory=lambda _ctx, _t=approve_tool: _t,
            enabled=lambda current: current.id == run.id,
            decision=ToolAuthorizationDecision(
                outcome=ToolAuthOutcome.REQUIRE_APPROVAL,
                reason=ToolAuthReason.APPROVAL_REQUIRED,
                source="procurement-test",
            ),
        )
        return (fetch_spec, approve_spec)

    async def close_run(self, _run_id: str) -> None:
        return None


class _SpyProcurementComputeInstance:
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
            backend_name="spy-procurement",
            state="stopped" if self.destroyed else "running",
            workspace_readonly=self.mount_plan.workspace_mount.read_only,
            network_deny=self.mount_plan.network_deny,
            has_persistent_workspace=True,
        )

    async def destroy(self) -> None:
        self.destroyed = True


class _SpyProcurementSandboxBackend:
    backend_name = "spy-procurement"
    supports_background_commands = False
    supports_persistent_workspace_volumes = True
    supports_native_skill_mounts = False

    def __init__(self, ws_root: Path) -> None:
        self._ws_root = ws_root
        self.provisioned_plans: list[MountPlan] = []
        self.instances: dict[str, _SpyProcurementComputeInstance] = {}

    @property
    def capabilities(self) -> BackendCapabilities:
        return BackendCapabilities(
            backend_name=self.backend_name,
            supports_readonly_workspace=True,
            supports_readonly_input=True,
            supports_network_deny=True,
            supports_native_skill_mounts=False,
            supports_persistent_workspace_volumes=True,
            supports_background_commands=False,
            supports_pid_isolation=True,
            supports_resource_limits=True,
            supports_mount_plan=True,
        )

    def resolve_workspace_host_dir(self, scope_key: str) -> Path:
        target = self._ws_root / scope_workspace_subpath(scope_key)
        target.mkdir(parents=True, exist_ok=True)
        return target

    async def provision(
        self,
        mount_plan: MountPlan,
        identity: ProvisioningIdentity | None = None,
        *,
        ttl_seconds: int = 1800,
    ) -> _SpyProcurementComputeInstance:
        del identity, ttl_seconds
        self.provisioned_plans.append(mount_plan)
        sid = f"proc-sbx-{len(self.provisioned_plans)}"
        inst = _SpyProcurementComputeInstance(sid, mount_plan, self.resolve_workspace_host_dir(mount_plan.scope_key))
        self.instances[sid] = inst
        return inst

    async def connect(self, instance_id: str) -> _SpyProcurementComputeInstance | None:
        inst = self.instances.get(instance_id)
        if inst is None or inst.destroyed:
            return None
        return inst

    async def renew(self, instance: _SpyProcurementComputeInstance, ttl_seconds: int) -> None:
        del instance, ttl_seconds

    def open_workspace_storage(
        self,
        instance: Any,
        *,
        scope_key: str | None = None,
        lock_registry: WorkspacePathLockRegistry | None = None,
    ) -> LocalWorkspaceStorageAdapter:
        ws_dir = self.resolve_workspace_host_dir(scope_key or instance.mount_plan.scope_key)
        return LocalWorkspaceStorageAdapter(
            scope_key=scope_key or instance.mount_plan.scope_key,
            workspace_dir=ws_dir,
            workspace_readonly=instance.mount_plan.workspace_mount.read_only,
            lock_registry=lock_registry,
        )


def _render_user_wire_text(messages: list[ModelMessage]) -> str:
    return "\n".join(
        str(part.content)
        for msg in messages
        if isinstance(msg, ModelRequest)
        for part in msg.parts
        if isinstance(part, UserPromptPart)
    )


def _percentile(values: list[float], pct: float) -> float:
    if not values:
        return 0.0
    ordered = sorted(values)
    idx = min(len(ordered) - 1, max(0, int((len(ordered) - 1) * pct)))
    return ordered[idx]


@pytest.mark.slow
@pytest.mark.anyio
async def test_a6_enterprise_procurement_11_step_end_to_end(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Issue #39 · 五.A6 完整 11 步企业采购长周期端到端验收。"""
    register_session_plugins()
    register_delegation_plugins()
    register_resource_fact_resolver("mcp_connection", resolve_mcp_tool_facts)

    ws_root = tmp_path / "proc-ws"
    settings = AppSettings(
        run=RunRuntimeSettings(
            root_max_total_actions=300,
            root_max_model_calls=350,
            root_max_total_tokens=2_500_000,
        ),
        artifact=ArtifactStorageSettings(),
        code_sandbox=CodeSandboxSettings(
            storage_dir=str(tmp_path / "proc-sbx-store"),
            workspace_dir=str(ws_root),
        ),
    )
    spy_backend = _SpyProcurementSandboxBackend(ws_root)
    manager = SandboxSessionManager(backend=spy_backend, settings=settings, owns_backend=False)
    users = (
        TestUserSpec(id=1, username="proc-admin", role=UserRole.ADMIN),
        TestUserSpec(id=2, username="proc-buyer", role=UserRole.USER),
    )

    try:
        async with v2_test_env(
            tmp_path,
            db_name="a6-procurement-e2e.db",
            users=users,
            seed_default_agent=True,
        ) as env:
            admin_headers = env.auth("proc-admin")
            async with env.sessions.begin() as db:
                seed_model(
                    db,
                    model_id=1,
                    external_id="proc-4k-model",
                    display_name="Procurement 4K",
                    context_window=4096,
                    verified_capabilities=("text", "tools"),
                )

            sess_resp = await env.client.post(
                "/api/v2/sessions",
                headers=admin_headers,
                json={"title": "华东半导体精密封装供应商年度寻源与资质评审"},
            )
            assert sess_resp.status_code == 201
            session_id = sess_resp.json()["id"]
            thread_id = sess_resp.json()["thread_id"]

            approved_shortlists: list[dict[str, Any]] = []
            proc_source = _ProcurementToolSource(approved_shortlists=approved_shortlists)
            resolver = make_worker_tool_resolver(
                env.sessions,
                sources=(_NativePlanningToolSource(), proc_source),
            )

            # ------------------------------------------------------------------
            # Step 1 & Step 2: Task A 结构化建档 + 102 步自主工具推理 + 20+ 次 SummarizingCompaction
            # ------------------------------------------------------------------
            r_a1 = await env.client.post(
                f"/api/v2/sessions/{session_id}/runs",
                headers={**admin_headers, "Idempotency-Key": "a6-task-a-run-1"},
                json={"input_text": "启动华东半导体精密封装供应商年度寻源 Task A，完成 100 批候选供应商初筛与证据沉淀。"},
            )
            assert r_a1.status_code == 201
            run_a1_id = r_a1.json()["id"]

            primary_calls = 0
            summary_calls = 0
            seen_primary_wires: list[list[ModelMessage]] = []
            autonomous_tool_steps = 100

            def _make_step_response(step_idx: int):
                def _respond(messages: list[ModelMessage], _settings, _params) -> ModelResponse:
                    nonlocal primary_calls
                    primary_calls += 1
                    seen_primary_wires.append(list(messages))
                    if step_idx == 0:
                        return ModelResponse(
                            parts=[
                                TextPart(
                                    content="[步骤0] 正在初始化华东半导体精密封装寻源 Task A 的 DAG 计划与长期进度档案。"
                                ),
                                ToolCallPart(
                                    tool_name="write_plan",
                                    args={
                                        "items": [
                                            {"id": "item_screen_100", "content": "完成100家候选供应商首轮资质初筛", "status": "in_progress"},
                                            {
                                                "id": "item_quote_east",
                                                "content": "供应商资质与报价核查",
                                                "status": "pending",
                                                "depends_on": ["item_screen_100"],
                                            },
                                            {
                                                "id": "item_quote_south",
                                                "content": "供应商资质与报价核查",
                                                "status": "pending",
                                                "depends_on": ["item_screen_100"],
                                            },
                                            {
                                                "id": "item_shortlist_approval",
                                                "content": "入围名单审批与ERP核验",
                                                "status": "pending",
                                                "depends_on": ["item_quote_east", "item_quote_south"],
                                            },
                                            {
                                                "id": "item_inquiry_email",
                                                "content": "发送正式询价邮件与归档",
                                                "status": "pending",
                                                "depends_on": ["item_shortlist_approval"],
                                            },
                                        ]
                                    },
                                    tool_call_id="call-a6-write-plan",
                                ),
                                ToolCallPart(
                                    tool_name="update_task_context",
                                    args={
                                        "objective": "筛选出满足车规级AEC-Q100且含税到岸降本>=8.5%的华东精密封装核心供应商",
                                        "constraints": ["仅采纳2026年经审计报价单", "禁止向未签约厂商泄露基准底价"],
                                        "acceptance_criteria": [
                                            "每项降本结论附带Artifact证据ID",
                                            "双源备份产能合计>=每月120万颗",
                                        ],
                                        "decisions": ["统一采用含税DDP到厂价口径核算阶梯报价"],
                                        "evidence": [
                                            {
                                                "summary": "2026Q1基准采购单价132.4元/套，车规封装良率红线99.2%",
                                                "source": "rfq_baseline_2026q1.xlsx",
                                                "artifact_id": "art-rfq-baseline-001",
                                            }
                                        ],
                                    },
                                    tool_call_id="call-a6-update-ctx",
                                ),
                            ]
                        )
                    if 1 <= step_idx <= autonomous_tool_steps:
                        # 携带足量唯一分析文本 + 唯一工具调用，使 4096 窗口确定性触发 20+ 次 SummarizingCompaction 且不触发死循环误报
                        analysis = (
                            f"[批次#{step_idx:03d}] 核查供应商 SUP-{step_idx:03d} 车规级封装产线认证、ISO9001 复审、"
                            f"锡球焊接良率、交期波动区间、DDP 含税阶梯报价及华东保税仓安全库存评估结论"
                            + (f"（样本编号 S{step_idx:03d}-K{step_idx * 7 % 97:02d}，成本偏离 {step_idx % 11}.{step_idx % 9}%）" * 16)
                        )
                        return ModelResponse(
                            parts=[
                                TextPart(content=analysis),
                                ToolCallPart(
                                    tool_name="fetch_supplier_dossier",
                                    args={"supplier_id": f"SUP-{step_idx:03d}", "batch": step_idx},
                                    tool_call_id=f"call-fetch-sup-{step_idx:03d}",
                                ),
                            ]
                        )
                    return ModelResponse(
                        parts=[
                            TextPart(
                                content="已完成 100 批候选供应商初筛，筛选出华东与华南两家重点封装厂进入并行报价深度核查阶段。"
                            )
                        ]
                    )

                return _respond

            def _summarize(messages: list[ModelMessage], _settings, _params) -> ModelResponse:
                del messages
                nonlocal summary_calls
                summary_calls += 1
                return ModelResponse(
                    parts=[TextPart(content=f"[采购压缩摘要#{summary_calls}] 已归档前序批次供应商初筛记录，核心目标由L2档案保活。")]
                )

            primary_model_a1 = ScriptedChatModel(
                responses=[_make_step_response(i) for i in range(autonomous_tool_steps + 2)]
            )
            summary_model_a1 = ScriptedChatModel(responses=[_summarize] * 120)

            async def _resolve_summary(_db, _run):
                return summary_model_a1

            fin_a1 = await execute_text_run(
                env.sessions,
                run_a1_id,
                primary_model_a1,
                resolve_summary_model=_resolve_summary,
                resolve_tools=resolver,
                settings=settings,
            )
            assert fin_a1.state == RunState.COMPLETED, f"Run A1 failed: {fin_a1.failure_code}"
            assert primary_calls == autonomous_tool_steps + 2  # 102 primary model calls
            assert len(proc_source.fetched_suppliers) == autonomous_tool_steps
            assert summary_calls >= 20, f"Expected >=20 SummarizingCompaction passes, got {summary_calls}"

            # 验证历经 20+ 次压缩后，最终出站模型请求仍完整保留 L2 <task_progress_ledger> 关键锚点
            last_wire_a1 = _render_user_wire_text(seen_primary_wires[-1])
            assert "<task_progress_ledger>" in last_wire_a1
            assert "AEC-Q100" in last_wire_a1
            assert "8.5%" in last_wire_a1
            assert "每月120万颗" in last_wire_a1
            assert "含税DDP到厂价" in last_wire_a1
            assert "art-rfq-baseline-001" in last_wire_a1

            assert isinstance(fin_a1.task_list, dict)
            task_a_id = str(fin_a1.task_list["task_id"])
            assert task_a_id

            # ------------------------------------------------------------------
            # Step 3: 并行子代理显式 plan_item_id 委派（重名项改名 + 重排 + 乱序完成）+ 子代理预算归集到根账本
            # ------------------------------------------------------------------
            async with env.sessions.begin() as db:
                with tenant_scope(1):
                    root_a1 = await db.get(AgentRun, run_a1_id)
                    assert root_a1 is not None
                    # 模拟同一根树下派发两路隔离子代理前，先激活父运行租约以便真实调用 make_delegation_tool
                    root_a1.state = RunState.RUNNING
                    root_a1.lease_token = "lease-a6-delegation"
                    root_a1.lease_epoch = int(root_a1.lease_epoch or 0) + 1
                    root_a1.agent_builtin_capabilities = [BuiltinCapability.SUBAGENT_DELEGATION.value]
                    await db.flush()
                    facts_a1 = await resolve_run_policy_facts(db, root_a1, settings=settings)

            tenant_agent_cap = next(c for c in facts_a1.principal_capabilities if c.resource.value == "agent")
            deleg_decision = ToolAuthorizationDecision(
                outcome=ToolAuthOutcome.ALLOW,
                reason=ToolAuthReason.ALLOWED,
                effective_tier="allow_all",
                policy_version="v1",
                effective_capabilities=(tenant_agent_cap,),
            )
            deleg_binding = ToolBinding(
                tool_name="delegate_to_agent",
                decision=deleg_decision,
                resource_type="agent",
                resource_id=run_a1_id,
            )
            deleg_ctx = ToolContext(
                sessions=env.sessions,
                run_id=run_a1_id,
                owner_id=1,
                lease_token="lease-a6-delegation",
                settings=settings,
                runtime=ToolExecutionRuntime(
                    authorized_invocation=AuthorizedInvocation(
                        invocation_id="inv-a6-deleg",
                        principal=facts_a1.principal,
                        capability=tenant_agent_cap,
                        verified_binding=deleg_binding,
                        execution_budget=ExecutionBudget(timeout_seconds=120),
                        decision=deleg_decision,
                    )
                ),
            )
            deleg_tool = make_delegation_tool(deleg_ctx, allowed_agent_ids=frozenset(), allow_ad_hoc=True)
            with tenant_scope(1):
                raw_deleg = await deleg_tool.function(
                    SimpleNamespace(deps=deleg_ctx, tool_call_id="call-a6-parallel-sub"),
                    tasks=[
                        {
                            "agent_id": None,
                            "role": "华东报价核查员",
                            "task": "供应商资质与报价核查",
                            "plan_item_id": "item_quote_east",
                            "instruction": "核查华东封装厂 6MiB 报价单与良率证明。",
                        },
                        {
                            "agent_id": None,
                            "role": "华南报价核查员",
                            "task": "供应商资质与报价核查",
                            "plan_item_id": "item_quote_south",
                            "instruction": "核查华南封装厂资质证书与交期承诺。",
                        },
                    ],
                    background=True,
                    wait="all",
                )
            dispatched_subs = json.loads(raw_deleg)["dispatched"]
            child_east_id, child_south_id = dispatched_subs[0]["run_id"], dispatched_subs[1]["run_id"]

            # 改名并重排两个重名计划项（south 移到 east 之前）
            unregister_plan_store(run_a1_id)
            async with env.sessions.begin() as db:
                with tenant_scope(1):
                    p_row = await db.get(AgentRun, run_a1_id)
                    assert p_row is not None and isinstance(p_row.task_list, dict)
                    by_id = {it["id"]: dict(it) for it in p_row.task_list["items"]}
                    assert by_id["item_quote_east"]["assigned_run_ids"] == [child_east_id]
                    assert by_id["item_quote_south"]["assigned_run_ids"] == [child_south_id]
                    reordered_items = [
                        {**by_id["item_screen_100"], "status": "completed"},
                        {**by_id["item_quote_south"], "title": "华南封装厂报价核查（已改名置前）", "status": "in_progress"},
                        {**by_id["item_quote_east"], "title": "华东封装厂报价核查（已改名置后）", "status": "in_progress"},
                        by_id["item_shortlist_approval"],
                        by_id["item_inquiry_email"],
                    ]
                    p_row.task_list = {
                        **p_row.task_list,
                        "revision": int(p_row.task_list.get("revision") or 1) + 1,
                        "items": reordered_items,
                    }
                    # 将子代理切为 ISOLATED 以便后续测试隔离合并与血缘；父运行在等待子代理完成期间保持 INTERRUPTED 挂起态
                    for cid in (child_east_id, child_south_id):
                        c_obj = await db.get(AgentRun, cid)
                        assert c_obj is not None
                        c_obj.workspace_mode = AgentWorkspaceMode.ISOLATED.value
                    p_row.state = RunState.INTERRUPTED
                    p_row.lease_token = None

            # 乱序执行子代理（south 先完成，east 后完成），各自在真实持租执行期发布 READY 交付物并触发终态绑定监听
            subagent_calls = 0
            child_artifact_ids: dict[str, str] = {}

            for cid, label, filename, body in (
                (child_south_id, "south", "south_quote_audit.md", "# 华南封装厂核查报告\n降本 9.2%，产能 70 万颗/月。\n"),
                (child_east_id, "east", "east_quote_audit.md", "# 华东封装厂核查报告\n降本 8.9%，产能 65 万颗/月。\n"),
            ):

                async def _resolve_sub_tools(_db, active_sub: AgentRun, _lbl=label, _body=body):
                    sub_lease = active_sub.lease_token or ""
                    sub_id = active_sub.id

                    async def _publish_audit_deliverable(filename: str) -> str:
                        art = await stage_generated_artifact(
                            env.sessions,
                            sub_id,
                            1,
                            sub_lease,
                            filename,
                            _body.encode("utf-8"),
                            publish_ready=True,
                            source_path=f"output/{filename}",
                            settings=settings.artifact,
                        )
                        child_artifact_ids[_lbl] = art.id
                        return json.dumps({"artifact_id": art.id, "path": f"output/{filename}"}, ensure_ascii=False)

                    pub_tool = make_test_tool(
                        "publish_audit_deliverable",
                        _publish_audit_deliverable,
                        description="发布子代理核查交付物",
                        args_model=_DeliverableFileArgs,
                        requires_approval=False,
                        effect=ToolEffect.WRITE,
                        recovery=RecoveryPolicy.SAFE,
                    )
                    res = finalize_resolved_toolset(tools=[pub_tool], interrupt_on={}, settings=settings)
                    assert not isinstance(res, str)
                    return res

                def _sub_step1(
                    messages: list[ModelMessage],
                    _settings,
                    _params,
                    _lbl=label,
                    _fname=filename,
                ) -> ModelResponse:
                    del messages
                    nonlocal subagent_calls
                    subagent_calls += 1
                    return ModelResponse(
                        parts=[
                            TextPart(content=f"[{_lbl}子代理] 正在发布核查报告 {_fname}。"),
                            ToolCallPart(
                                tool_name="publish_audit_deliverable",
                                args={"filename": _fname},
                                tool_call_id=f"call-sub-pub-{_lbl}",
                            ),
                        ]
                    )

                def _sub_step2(messages: list[ModelMessage], _settings, _params, _lbl=label) -> ModelResponse:
                    del messages
                    nonlocal subagent_calls
                    subagent_calls += 1
                    return ModelResponse(parts=[TextPart(content=f"[{_lbl}子代理] 已完成报价单与良率资质核查并交付。")])

                sub_fin = await execute_text_run(
                    env.sessions,
                    cid,
                    ScriptedChatModel(responses=[_sub_step1, _sub_step2]),
                    resolve_tools=_resolve_sub_tools,
                    settings=settings,
                )
                assert sub_fin.state == RunState.COMPLETED
                assert label in child_artifact_ids

            assert subagent_calls == 4

            # 两个子代理全部完成并回流绑定交付物后，将父运行恢复回 COMPLETED 终态
            async with env.sessions.begin() as db:
                with tenant_scope(1):
                    p_done = await db.get(AgentRun, run_a1_id)
                    assert p_done is not None
                    p_done.state = RunState.COMPLETED

            # 验证根账本精确会计守恒 + 体积 < 24 KiB + 计划项交付物零错绑
            async with env.sessions() as db:
                with tenant_scope(1):
                    root_after_subs = await db.get(AgentRun, run_a1_id)
                    assert root_after_subs is not None and isinstance(root_after_subs.root_budget_state, dict)
                    raw_budget_bytes = len(json.dumps(root_after_subs.root_budget_state, ensure_ascii=False).encode("utf-8"))
                    assert raw_budget_bytes < _MAX_BUDGET_LEDGER_BYTES, (
                        f"root_budget_state too large: {raw_budget_bytes} bytes"
                    )
                    tracker = RootUsageBudgetTracker.from_dict(root_after_subs.root_budget_state)
                    assert tracker.settled_model_calls == primary_calls + summary_calls + subagent_calls
                    assert tracker.settled_model_calls_by_role.get(ModelCallRole.PRIMARY.value) == primary_calls
                    assert tracker.settled_model_calls_by_role.get(ModelCallRole.COMPACTION_SUMMARY.value) == summary_calls
                    assert tracker.settled_model_calls_by_role.get(ModelCallRole.SUBAGENT.value) == subagent_calls

                    actual_committed_model_steps = int(
                        await db.scalar(
                            select(func.count())
                            .select_from(RunStepSnapshot)
                            .where(
                                RunStepSnapshot.run_id.in_([run_a1_id, child_east_id, child_south_id]),
                                RunStepSnapshot.node_name.in_(("model", "completed")),
                            )
                        )
                        or 0
                    )
                    assert actual_committed_model_steps == primary_calls + subagent_calls
                    assert actual_committed_model_steps >= 106
                    assert tracker.settled_steps == actual_committed_model_steps

                    # 验证交付物严格绑定至各自 plan_item_id（即使重名 + 改名 + 重排 + 乱序完成）
                    assert isinstance(root_after_subs.task_list, dict)
                    final_items_by_id = {it["id"]: it for it in root_after_subs.task_list["items"]}
                    assert final_items_by_id["item_quote_south"]["deliverable_artifact_ids"] == [child_artifact_ids["south"]]
                    assert final_items_by_id["item_quote_east"]["deliverable_artifact_ids"] == [child_artifact_ids["east"]]

            # ------------------------------------------------------------------
            # Step 4: >= 5 MiB 报价包触发 heavy 4C/4096MiB 沙箱 -> 租户动态收紧至 1C/1024MiB 强制销毁重建
            # ------------------------------------------------------------------
            async with env.sessions.begin() as db:
                with tenant_scope(1):
                    sbx_run1 = await create_run(
                        db,
                        1,
                        input_text="解析 6MiB 供应商报价与封装良率原始数据",
                        session_id=session_id,
                        thread_id=thread_id,
                        model_id=1,
                        agent_config_version=1,
                        agent_system_prompt="",
                        agent_max_output_tokens=None,
                        workspace_mode=AgentWorkspaceMode.SHARED.value,
                    )
                    sbx_claimed1 = await claim_run(db, sbx_run1.id, worker_id="w-sbx-1")
                    sbx_facts1 = await resolve_run_policy_facts(db, sbx_claimed1, settings=settings)

            eff_c1 = resolve_effective_sandbox_constraints(settings=settings, run=sbx_claimed1, policy_facts=sbx_facts1)
            narrowed_cs1 = narrow_code_sandbox_settings(settings.code_sandbox, eff_c1)
            heavy_spec = resolve_sandbox_resource_spec(narrowed_cs1, input_bytes=6 * 1024 * 1024)
            assert heavy_spec.profile == "heavy"
            assert heavy_spec.cpus == 4.0
            assert heavy_spec.memory_mib == 4096

            heavy_plan = manager.resolve_run_mount_plan(
                sbx_claimed1,
                replace(settings, code_sandbox=narrowed_cs1),
                input_bytes=6 * 1024 * 1024,
            )
            handle_heavy = await manager.acquire_for_run(
                env.sessions,
                sbx_claimed1,
                replace(settings, code_sandbox=narrowed_cs1),
                mount_plan=heavy_plan,
                hydrate=False,
            )
            assert handle_heavy.provisioned_contract is not None
            assert handle_heavy.provisioned_contract.cpus == 4.0
            assert handle_heavy.provisioned_contract.memory_mib == 4096
            heavy_inst_id = handle_heavy.compute.instance_id
            assert spy_backend.instances[heavy_inst_id].destroyed is False
            await manager.close_run(sbx_claimed1.id)

            # 租户运行期收紧策略至 1C / 1024MiB -> 同会话再次获取沙箱必须受控销毁旧 4C 实例并重建 1C 实例
            async with env.sessions.begin() as db:
                with tenant_scope(1):
                    await complete_run(db, sbx_claimed1.id, attempt_from_run(sbx_claimed1), final_text="大包分析完成")
                    tenant_row = await db.get(Tenant, 1)
                    assert tenant_row is not None
                    tenant_row.governance_policy = {
                        "sandbox_max_cpu_cores": 1.0,
                        "sandbox_max_memory_mb": 1024,
                    }
                    sbx_run2 = await create_run(
                        db,
                        1,
                        input_text="策略收紧后继续核算",
                        session_id=session_id,
                        thread_id=thread_id,
                        model_id=1,
                        agent_config_version=1,
                        agent_system_prompt="",
                        agent_max_output_tokens=None,
                        workspace_mode=AgentWorkspaceMode.SHARED.value,
                    )
                    sbx_claimed2 = await claim_run(db, sbx_run2.id, worker_id="w-sbx-2")
                    sbx_facts2 = await resolve_run_policy_facts(db, sbx_claimed2, settings=settings)

            eff_c2 = resolve_effective_sandbox_constraints(settings=settings, run=sbx_claimed2, policy_facts=sbx_facts2)
            narrowed_cs2 = narrow_code_sandbox_settings(settings.code_sandbox, eff_c2)
            handle_tight = await manager.acquire_for_run(
                env.sessions,
                sbx_claimed2,
                replace(settings, code_sandbox=narrowed_cs2),
                hydrate=False,
            )
            assert spy_backend.instances[heavy_inst_id].destroyed is True
            assert handle_tight.compute.instance_id != heavy_inst_id
            assert handle_tight.provisioned_contract is not None
            assert handle_tight.provisioned_contract.cpus == 1.0
            assert handle_tight.provisioned_contract.memory_mib == 1024
            await manager.close_run(sbx_claimed2.id)
            async with env.sessions.begin() as db:
                with tenant_scope(1):
                    await complete_run(db, sbx_claimed2.id, attempt_from_run(sbx_claimed2), final_text="收紧后沙箱执行完成")
                    lease_row = await db.scalar(select(SandboxLease).where(SandboxLease.session_id == session_id))
                    assert lease_row is not None and lease_row.provisioned_contract_json is not None
                    assert lease_row.provisioned_contract_json["cpus"] == 1.0
                    assert lease_row.provisioned_contract_json["memory_mib"] == 1024

            # ------------------------------------------------------------------
            # Step 5 & Step 6: 中途取消 Task A -> 同会话开启无关合同审阅 Task B（零继承）-> resume_task_id 恢复 Task A
            # ------------------------------------------------------------------
            r_a_pause = await env.client.post(
                f"/api/v2/sessions/{session_id}/runs",
                headers={**admin_headers, "Idempotency-Key": "a6-task-a-cancel"},
                json={"input_text": "继续推进 Task A 最终评审（将被中途取消）"},
            )
            assert r_a_pause.status_code == 201
            run_a_cancel_id = r_a_pause.json()["id"]
            async with env.sessions.begin() as db:
                with tenant_scope(1):
                    claimed_cancel = await claim_run(db, run_a_cancel_id, worker_id="w-cancel")
                    assert claimed_cancel.task_list is not None
                    assert claimed_cancel.task_list["task_id"] == task_a_id
                    sess_cancel = await db.get(AgentSession, session_id)
                    assert sess_cancel is not None
                    await cancel_session_supervision_tree(db, sess_cancel, actor_id=1)
                    await acknowledge_cancel(db, claimed_cancel.id, attempt_from_run(claimed_cancel))

            async with env.sessions() as db:
                with tenant_scope(1):
                    cancelled_row = await db.get(AgentRun, run_a_cancel_id)
                    sess_after_cancel = await db.get(AgentSession, session_id)
                    assert cancelled_row is not None and cancelled_row.state == RunState.CANCELLED
                    assert isinstance(cancelled_row.task_list, dict)
                    assert cancelled_row.task_list["task_status"] == "cancelled"
                    assert "已取消" in summarize_task_list_progress(cancelled_row.task_list)
                    assert sess_after_cancel is not None and isinstance(sess_after_cancel.task_ledger_json, dict)
                    assert sess_after_cancel.task_ledger_json["version"] == 2
                    assert sess_after_cancel.task_ledger_json["active_task_id"] is None
                    assert sess_after_cancel.task_ledger_json["tasks"][task_a_id]["status"] == "cancelled"

            # 同会话开启完全无关的合同审阅 Task B：严禁继承 Task A 的计划/目标/意图
            r_b = await env.client.post(
                f"/api/v2/sessions/{session_id}/runs",
                headers={**admin_headers, "Idempotency-Key": "a6-task-b-contract"},
                json={"input_text": "临时插单：帮我审阅一份办公室租赁补充协议违约条款（Task B）"},
            )
            assert r_b.status_code == 201
            assert r_b.json()["task_list"] is None
            run_b_id = r_b.json()["id"]

            model_b = ScriptedChatModel(
                responses=[
                    ai_tool_calls(
                        [
                            {
                                "id": "call-b-plan",
                                "name": "write_plan",
                                "args": {
                                    "items": [
                                        {"id": "b1", "content": "核对免租期与违约金上限", "status": "completed"},
                                    ]
                                },
                            },
                            {
                                "id": "call-b-ctx",
                                "name": "update_task_context",
                                "args": {"objective": "审阅办公室租赁补充协议关键风险点"},
                            },
                        ]
                    ),
                    ai_text("已完成办公室租赁补充协议审阅，无重大风险。"),
                ]
            )
            fin_b = await execute_text_run(env.sessions, run_b_id, model_b, resolve_tools=resolver, settings=settings)
            assert fin_b.state == RunState.COMPLETED
            first_wire_b = _render_user_wire_text(model_b.seen_messages[0])
            assert "<task_progress_ledger>" not in first_wire_b
            assert "No plan yet." in first_wire_b
            assert "AEC-Q100" not in first_wire_b
            assert "art-rfq-baseline-001" not in first_wire_b
            assert isinstance(fin_b.task_list, dict)
            task_b_id = str(fin_b.task_list["task_id"])
            assert task_b_id != task_a_id

            # 显式 resume_task_id=task_a_id 恢复 Task A -> 完整恢复目标、约束、验收条件、决策、证据与 DAG 计划
            r_resume = await env.client.post(
                f"/api/v2/sessions/{session_id}/runs",
                headers={**admin_headers, "Idempotency-Key": "a6-task-a-resume"},
                json={
                    "input_text": "恢复采购寻源 Task A，发起入围名单审批确认。",
                    "resume_task_id": task_a_id,
                },
            )
            assert r_resume.status_code == 201
            resumed_payload = r_resume.json()
            run_a_resumed_id = resumed_payload["id"]
            assert resumed_payload["task_list"]["task_id"] == task_a_id
            assert "AEC-Q100" in resumed_payload["task_list"]["objective"]
            assert resumed_payload["task_list"]["evidence"][0]["artifact_id"] == "art-rfq-baseline-001"

            # ------------------------------------------------------------------
            # Step 7: 审批中断释放执行槽（INTERRUPTED -> 1 槽队列可调度其他运行 -> 审批通过 -> resume=True 续跑）
            # ------------------------------------------------------------------
            model_approval_pause = ScriptedChatModel(
                responses=[
                    ai_tool_calls(
                        [
                            {
                                "id": "call-approve-shortlist-1",
                                "name": "approve_supplier_shortlist",
                                "args": {"shortlist_id": "SL-2026-EC", "vendor_ids": ["SUP-012", "SUP-047"]},
                            }
                        ]
                    )
                ]
            )
            paused_run = await execute_text_run(
                env.sessions,
                run_a_resumed_id,
                model_approval_pause,
                resolve_tools=resolver,
                settings=settings,
            )
            assert paused_run.state == RunState.INTERRUPTED
            assert paused_run.lease_token is None
            assert paused_run.lease_expires_at is None
            assert approved_shortlists == []

            # 验证在 Task A 等待人工审批期间，1 槽执行队列可自由调度其他排队运行（执行槽已完全释放）
            with tenant_scope(1):
                async with env.sessions.begin() as db:
                    competing_run = await create_run(db, owner_id=2, input_text="审批等待期间插入的高优咨询")
                    competing_id = competing_run.id
            slot1_queue = DatabaseRunQueue(env.sessions, max_parallel_subagents=2)
            claimed_competing = await slot1_queue.claim_batch(
                limit=1,
                include_approved=True,
                worker_id="w-slot1",
                lease_seconds=60,
            )
            assert [c.run.id for c in claimed_competing] == [competing_id]
            async with env.sessions.begin() as db:
                with tenant_scope(1):
                    await complete_run(db, competing_id, attempt_from_run(claimed_competing[0].run), final_text="槽位复用验证完成")

            # 审批通过并续跑 Task A
            async with env.sessions() as db:
                with tenant_scope(1):
                    intr_row = await db.scalar(
                        select(RunInterrupt).where(
                            RunInterrupt.run_id == run_a_resumed_id,
                            RunInterrupt.kind == InterruptKind.TOOL_APPROVAL,
                        )
                    )
                    assert intr_row is not None and intr_row.state == InterruptState.PENDING
                    approval_interrupt_id = intr_row.id

            async with env.sessions.begin() as db:
                with tenant_scope(1):
                    await resolve_interrupt(
                        db,
                        run_a_resumed_id,
                        1,
                        InterruptDecision.APPROVE,
                        expected_interrupt_id=approval_interrupt_id,
                        run_settings=settings.run,
                    )

            model_approval_resume = ScriptedChatModel(
                responses=[ai_text("入围名单审批已通过，已正式锁定 SUP-012 与 SUP-047。")]
            )
            resumed_completed = await execute_text_run(
                env.sessions,
                run_a_resumed_id,
                model_approval_resume,
                resolve_tools=resolver,
                resume=True,
                settings=settings,
            )
            assert resumed_completed.state == RunState.COMPLETED
            assert approved_shortlists == [{"shortlist_id": "SL-2026-EC", "vendor_ids": ["SUP-012", "SUP-047"]}]

            # ------------------------------------------------------------------
            # Step 8: Worker 故障转移与代次围栏（旧 Worker 迟到动作回执 & 迟到合并失败回执被拒绝）
            # ------------------------------------------------------------------
            async with env.sessions.begin() as db:
                with tenant_scope(1):
                    fence_run = await create_run(
                        db,
                        1,
                        input_text="Worker 故障转移围栏验证",
                        session_id=session_id,
                        thread_id=thread_id,
                        model_id=1,
                        agent_config_version=1,
                        agent_system_prompt="",
                        agent_max_output_tokens=None,
                    )
                    old_claimed = await claim_run(db, fence_run.id, worker_id="w-old")
                    old_attempt = attempt_from_run(old_claimed)
                    fence_snap = await save_step_snapshot(
                        db,
                        thread_id=fence_run.thread_id,
                        run_id=fence_run.id,
                        owner_id=1,
                        node_name="action",
                        step_index=1,
                        state=HarnessState(),
                        lease_token=old_attempt.token,
                        tenant_id=1,
                    )
                    _, fence_digest, _ = canonicalize_tool_arguments({"po": "PO-2026-888"})
                    [fence_action] = await prepare_planned_tool_actions(
                        db,
                        tenant_id=1,
                        run_id=fence_run.id,
                        committed_step_id=fence_snap.id,
                        items=[
                            PlannedToolActionInput(
                                step_seq=0,
                                tool_call_id="call-fence-po",
                                tool_name="sync_erp_po",
                                tool_version="v1",
                                args_digest=fence_digest,
                                effect=ToolEffect.WRITE.value,
                                recovery="manual",
                            )
                        ],
                    )
                    # 故障转移：新 Worker 接管（lease_epoch + 1、新 lease_token）并获得派发权
                    fence_run.worker_id = "w-new"
                    fence_run.lease_epoch = int(old_attempt.epoch) + 1
                    fence_run.lease_token = "tok-new-worker-epoch2"
                    await db.flush()
                    new_attempt = attempt_from_run(fence_run)
                    await acquire_action_dispatch(db, fence_action.id, attempt=new_attempt)

                    # 旧 Worker 迟到回执试图将动作标记为 SUCCEEDED -> 必须被 SQL 围栏拦截，仅记录 late_receipts
                    fenced_row, applied_old = await complete_action_dispatch(
                        db,
                        fence_action.id,
                        attempt=old_attempt,
                        outcome=ToolActionState.SUCCEEDED,
                        external_receipt={"from": "stale-worker-old"},
                    )
                    assert applied_old is False
                    assert fenced_row.state == ToolActionState.DISPATCHING.value
                    assert isinstance(fenced_row.external_receipt, dict)
                    assert len(fenced_row.external_receipt.get("late_receipts") or []) == 1

                    # 新 Worker 正常结算成功
                    settled_row, applied_new = await complete_action_dispatch(
                        db,
                        fence_action.id,
                        attempt=new_attempt,
                        outcome=ToolActionState.SUCCEEDED,
                        external_receipt={"from": "active-worker-new"},
                    )
                    assert applied_new is True
                    assert settled_row.state == ToolActionState.SUCCEEDED.value
                    await complete_run(db, fence_run.id, new_attempt, final_text="新 Worker 接管完成")

            # ------------------------------------------------------------------
            # Step 9: 外部凭证/授权实时撤销（ResourceGrant 撤销后 MCP 工具立即拒绝执行）
            # ------------------------------------------------------------------
            async with env.sessions.begin() as db:
                with tenant_scope(1):
                    mcp_conn = McpConnection(
                        id=801,
                        tenant_id=1,
                        owner_id=1,
                        name="ProcurementERP",
                        version=1,
                        config={
                            "transport": McpTransport.STREAMABLE_HTTP.value,
                            "url": "https://erp.procurement.invalid/mcp",
                            "auth_type": McpAuthType.NONE.value,
                            "headers": {},
                        },
                        encrypted_credentials=None,
                        enabled=True,
                        approval_mode=ToolApprovalMode.CONTROLLED_WRITE.value,
                        share_credentials=True,
                        published_version=1,
                        published_snapshot={
                            "name": "ProcurementERP",
                            "config": {
                                "transport": McpTransport.STREAMABLE_HTTP.value,
                                "url": "https://erp.procurement.invalid/mcp",
                                "auth_type": McpAuthType.NONE.value,
                                "headers": {},
                            },
                            "enabled": True,
                            "share_credentials": True,
                            "approval_mode": ToolApprovalMode.CONTROLLED_WRITE.value,
                        },
                        is_deleted=0,
                        status=1,
                    )
                    mcp_tool = McpConnectionTool(
                        id=901,
                        connection_id=801,
                        remote_name="query_vendor_credit",
                        description="查询供应商授信",
                        input_schema={"type": "object", "properties": {"vendor_id": {"type": "string"}}},
                        annotations={"readOnlyHint": True},
                        effect=ToolEffect.READ.value,
                        enabled=True,
                        is_deleted=0,
                        status=1,
                    )
                    buyer_agent = AgentConfig(id=810, tenant_id=1, owner_id=2, name="采购专员助手", is_deleted=0, status=1)
                    buyer_grant = ResourceGrant(
                        tenant_id=1,
                        resource_type=ResourceType.MCP_CONNECTION.value,
                        resource_id=801,
                        grantee_type=GranteeType.USER.value,
                        grantee_id="2",
                        granted_by_user_id=1,
                    )
                    db.add_all([mcp_conn, mcp_tool, buyer_agent, buyer_grant])
                    await db.flush()
                    buyer_grant_id = buyer_grant.id
                    db.add(
                        AgentMcpConnection(
                            tenant_id=1,
                            agent_id=810,
                            connection_id=801,
                            selection_mode=McpSelectionMode.ALL.value,
                            allowed_tool_names=[],
                            approval_mode=ToolApprovalMode.INHERIT.value,
                            is_deleted=0,
                            status=1,
                        )
                    )
                    mcp_run = await create_run(
                        db,
                        2,
                        thread_id=None,
                        session_id=None,
                        agent_id=810,
                        agent_config_version=1,
                        agent_temperature=Decimal("0.3"),
                        agent_system_prompt="",
                        agent_max_output_tokens=None,
                        input_text="查询ERP供应商授信",
                    )
                    mcp_claimed = await claim_run(db, mcp_run.id, worker_id="w-mcp-rev")
                    await snapshot_run_mcp_tools(db, mcp_claimed.id, agent_id=810, actor_id=2)

            mcp_source = McpToolSource()
            async with env.sessions() as db:
                with tenant_scope(1):
                    mcp_specs = await mcp_source.specs(
                        db,
                        mcp_claimed,
                        context=ToolSourceContext(sessions=env.sessions, model=None, settings=settings),
                    )
                    assert len(mcp_specs) == 1
                    erp_spec = mcp_specs[0]

            # 实时撤销 ResourceGrant 后调用工具 -> 立即拒绝（handler 0 次调用）
            async with env.sessions.begin() as db:
                with tenant_scope(1):
                    grant_row = await db.get(ResourceGrant, buyer_grant_id)
                    assert grant_row is not None
                    grant_row.is_deleted = 1
                    grant_row.status = 0

            erp_calls: list[dict[str, Any]] = []

            async def _erp_handler(args: dict[str, Any]) -> str:
                erp_calls.append(dict(args))
                return "SHOULD_NOT_EXECUTE"

            with tenant_scope(1):
                denial_raw = await run_governed_tool_call(
                    sessions=env.sessions,
                    run_id=mcp_claimed.id,
                    owner_id=2,
                    lease_token=mcp_claimed.lease_token or "",
                    settings=settings,
                    call=ToolCallPart(tool_name=erp_spec.name, args={"vendor_id": "SUP-012"}, tool_call_id="tc-erp-rev"),
                    args={"vendor_id": "SUP-012"},
                    handler=_erp_handler,
                    spec=erp_spec,
                    active_skill_allowed=None,
                    managed_tool_names=frozenset({erp_spec.name}),
                    session_allowed_names=frozenset(),
                    approved_call_ids=set(),
                    tool_call_semaphore=asyncio.Semaphore(4),
                    tool_timeout_seconds=30,
                    batch_size=1,
                    action_batch_size=1,
                    control_plane=False,
                )
            denial_payload = json.loads(denial_raw)
            assert denial_payload["blocked"] is True
            assert denial_payload["reason"] == ToolAuthReason.RESOURCE_UNBOUND.value
            assert erp_calls == []
            async with env.sessions.begin() as db:
                with tenant_scope(1):
                    await fail_run(db, mcp_claimed.id, attempt_from_run(mcp_claimed), "runtime_error")

            # ------------------------------------------------------------------
            # Step 10: 瞬态 DB/Blob 故障注入（Fail-Closed 配额 + 合并恢复）& UNKNOWN 外部询价邮件防重与人工对账
            # ------------------------------------------------------------------
            # 10a) 瞬态 DB 配额查询故障 -> Fail-Closed 禁止新增交付物发布
            async with env.sessions.begin() as db:
                with tenant_scope(1):
                    tenant_q = await db.get(Tenant, 1)
                    assert tenant_q is not None
                    tenant_q.quota_policy = {
                        "artifact_max_total_bytes": 1024,
                        "artifact_max_file_count": 2,
                        "artifact_max_file_bytes": 1024,
                    }
                    quota_run = await create_run(
                        db,
                        1,
                        input_text="发布最终采购评审附件",
                        session_id=session_id,
                        thread_id=thread_id,
                        model_id=1,
                        agent_config_version=1,
                        agent_system_prompt="",
                        agent_max_output_tokens=None,
                        workspace_mode=AgentWorkspaceMode.SHARED.value,
                    )
                    quota_claimed = await claim_run(db, quota_run.id, worker_id="w-quota")
                    quota_facts = await resolve_run_policy_facts(db, quota_claimed, settings=settings)

            q_ws_backend = SandboxWorkspaceBackend(manager=manager, run=quota_claimed, settings=settings, sessions=env.sessions)
            q_ws_cap = SandboxWorkspaceCapability(wrap_run_workspace(q_ws_backend), backend=q_ws_backend)
            await q_ws_cap.workspace.write_bytes("/workspace/output/final_matrix.csv", b"vendor,price\nSUP-012,121.0\n")

            async def _boom_quota_db(*_args, **_kwargs):
                raise TimeoutError("transient_db_outage_on_quota")

            with monkeypatch.context() as mp:
                mp.setattr("app.services.tools.builtin.workspace.list_run_ready_deliverables_by_source", _boom_quota_db)
                pub_blocked = await publish_workspace_output_deliverables(
                    env.sessions,
                    quota_claimed,
                    quota_claimed.lease_token or "",
                    (q_ws_cap,),
                    settings=settings,
                    publish_ready=True,
                    policy_facts=quota_facts,
                )
            assert pub_blocked == []
            async with env.sessions.begin() as db:
                with tenant_scope(1):
                    await complete_run(db, quota_claimed.id, attempt_from_run(quota_claimed), final_text="配额故障安全降级")
                    # 恢复租户配额策略
                    tenant_restore = await db.get(Tenant, 1)
                    assert tenant_restore is not None
                    tenant_restore.quota_policy = {}

            # 10b) 隔离子代理合并：先注入 Blob 摘要故障无 staging 残留并记为 pending_retry，随后恢复合并成功且迟到失败回执不回退 MERGED
            parent_scope = resolve_sandbox_scope(root_after_subs)
            parent_dir = spy_backend.resolve_workspace_host_dir(parent_scope.scope_key)
            bad_blob_key = uuid4().hex
            await write_bytes_blob(bad_blob_key, b"corrupted-quote-stream" * 512, settings=settings.artifact)
            with pytest.raises(BlobIntegrityError):
                await commit_deliverable_blobs_to_parent_workspace(
                    run_id=child_south_id,
                    parent_run_id=run_a1_id,
                    parent_scope_key=parent_scope.scope_key,
                    parent_dir=parent_dir,
                    child_dir=None,
                    thread_id=thread_id,
                    lock_registry=WorkspacePathLockRegistry(),
                    deliverables=(
                        CommittedDeliverableBlob(
                            artifact_id=str(uuid4()),
                            source_path="output/corrupted_quote.bin",
                            storage_key=bad_blob_key,
                            sha256="0" * 64,
                            byte_size=len(b"corrupted-quote-stream" * 512),
                        ),
                    ),
                    artifact_settings=settings.artifact,
                )
            assert [p for p in parent_dir.iterdir() if p.name.startswith(".yp-merge-stage")] == []

            # 正常合并 south 与 east 交付物到父工作区，并验证迟到失败回执绝不回退 MERGED
            async with env.sessions() as db:
                with tenant_scope(1):
                    south_row = await db.get(AgentRun, child_south_id)
                    east_row = await db.get(AgentRun, child_east_id)
                    assert south_row is not None and east_row is not None
                    south_cp, east_cp = south_row.checkpoint_id, east_row.checkpoint_id

            merge_south = await commit_isolated_run_deliverables_to_parent(
                env.sessions,
                child_south_id,
                manager=manager,
                expected_checkpoint_id=south_cp,
                declared_output_paths=("output/south_quote_audit.md",),
                settings=settings,
            )
            merge_east = await commit_isolated_run_deliverables_to_parent(
                env.sessions,
                child_east_id,
                manager=manager,
                expected_checkpoint_id=east_cp,
                declared_output_paths=("output/east_quote_audit.md",),
                settings=settings,
            )
            assert merge_south is not None and merge_south.merge_status == "merged"
            assert merge_east is not None and merge_east.merge_status == "merged"
            v_merged = int(read_workspace_meta_sync(parent_dir).get("version") or 0)
            assert (parent_dir / "output" / "south_quote_audit.md").exists()
            assert (parent_dir / "output" / "east_quote_audit.md").exists()

            late_merge_meta = await mark_isolated_workspace_merge_pending_retry(
                env.sessions,
                child_south_id,
                parent_run_id=run_a1_id,
                checkpoint_id=south_cp,
                error=RuntimeError("late_merge_retry_after_merged"),
            )
            assert late_merge_meta is not None and late_merge_meta["status"] == "merged"
            assert int(read_workspace_meta_sync(parent_dir).get("version") or 0) == v_merged

            # 10c) UNKNOWN 外部询价邮件副作用守卫：阻断重复发送，直到人工 reconcile_unknown_action
            email_spec = ToolSpec(
                definition=ToolDefinition(
                    name="send_supplier_inquiry_email",
                    effect=ToolEffect.WRITE,
                    recovery=RecoveryPolicy.MANUAL,
                    call_kind=RunCallKind.MCP,
                    tool_kind=ToolKind.MCP,
                ),
                binding=ToolBinding(
                    tool_name="send_supplier_inquiry_email",
                    decision=ToolAuthorizationDecision(outcome=ToolAuthOutcome.ALLOW, reason=ToolAuthReason.ALLOWED),
                ),
                factory=None,
                enabled=lambda _r: True,
            )
            sent_emails: list[dict[str, Any]] = []

            async def _send_email_handler(args: dict[str, Any]) -> str:
                sent_emails.append(dict(args))
                return "EMAIL_SENT_OK"

            email_args = {"to": "rfq@east-semicon.example", "rfq_no": "RFQ-2026-EC-01"}
            _, email_digest, _ = canonicalize_tool_arguments(email_args)

            async with env.sessions.begin() as db:
                with tenant_scope(1):
                    email_run1 = await create_run(
                        db,
                        1,
                        input_text="发送供应商询价邮件（首轮断网触发UNKNOWN）",
                        session_id=session_id,
                        thread_id=thread_id,
                        model_id=1,
                        agent_config_version=1,
                        agent_system_prompt="",
                        agent_max_output_tokens=None,
                    )
                    email_claimed1 = await claim_run(db, email_run1.id, worker_id="w-email-1")
                    email_att1 = attempt_from_run(email_claimed1)
                    email_snap1 = await save_step_snapshot(
                        db,
                        thread_id=thread_id,
                        run_id=email_claimed1.id,
                        owner_id=1,
                        node_name="action",
                        step_index=1,
                        state=HarnessState(),
                        lease_token=email_att1.token,
                        tenant_id=1,
                    )
                    [email_act1] = await prepare_planned_tool_actions(
                        db,
                        tenant_id=1,
                        run_id=email_claimed1.id,
                        committed_step_id=email_snap1.id,
                        items=[
                            PlannedToolActionInput(
                                step_seq=0,
                                tool_call_id="call-email-1",
                                tool_name="send_supplier_inquiry_email",
                                tool_version="v1",
                                args_digest=email_digest,
                                effect=ToolEffect.WRITE.value,
                                recovery="irreversible",
                            )
                        ],
                    )
                    await acquire_action_dispatch(db, email_act1.id, attempt=email_att1)
                    await complete_action_dispatch(
                        db,
                        email_act1.id,
                        attempt=email_att1,
                        outcome=ToolActionState.UNKNOWN,
                        failure_disposition=ToolFailureDisposition.UNCERTAIN,
                    )
                    await fail_run(db, email_claimed1.id, email_att1, "runtime_error")

                    email_run2 = await create_run(
                        db,
                        1,
                        input_text="跨运行重试发送相同询价邮件（未对账前必须拦截）",
                        session_id=session_id,
                        thread_id=thread_id,
                        model_id=1,
                        agent_config_version=1,
                        agent_system_prompt="",
                        agent_max_output_tokens=None,
                    )
                    email_claimed2 = await claim_run(db, email_run2.id, worker_id="w-email-2")
                    email_att2 = attempt_from_run(email_claimed2)
                    email_snap2 = await save_step_snapshot(
                        db,
                        thread_id=thread_id,
                        run_id=email_claimed2.id,
                        owner_id=1,
                        node_name="action",
                        step_index=1,
                        state=HarnessState(),
                        lease_token=email_att2.token,
                        tenant_id=1,
                    )
                    [email_act2] = await prepare_planned_tool_actions(
                        db,
                        tenant_id=1,
                        run_id=email_claimed2.id,
                        committed_step_id=email_snap2.id,
                        items=[
                            PlannedToolActionInput(
                                step_seq=0,
                                tool_call_id="call-email-2",
                                tool_name="send_supplier_inquiry_email",
                                tool_version="v1",
                                args_digest=email_digest,
                                effect=ToolEffect.WRITE.value,
                                recovery="irreversible",
                            )
                        ],
                    )

            with tenant_scope(1):
                with pytest.raises(ToolFailed) as exc_unknown:
                    await run_governed_tool_call(
                        sessions=env.sessions,
                        run_id=email_claimed2.id,
                        owner_id=1,
                        lease_token=email_att2.token,
                        settings=settings,
                        call=ToolCallPart(
                            tool_name="send_supplier_inquiry_email",
                            args=email_args,
                            tool_call_id="call-email-2",
                        ),
                        args=email_args,
                        handler=_send_email_handler,
                        spec=email_spec,
                        active_skill_allowed=None,
                        managed_tool_names=frozenset(),
                        session_allowed_names=frozenset(),
                        approved_call_ids=set(),
                        tool_call_semaphore=asyncio.Semaphore(4),
                        tool_timeout_seconds=30,
                        batch_size=1,
                        action_batch_size=1,
                        control_plane=False,
                        action_id=email_act2.id,
                    )
            assert json.loads(str(exc_unknown.value))["delivery_uncertain"] is True
            assert sent_emails == []

            # 人工核对 SMTP 网关确认未送达后，再次重试成功发送且仅发 1 封
            async with env.sessions.begin() as db:
                with tenant_scope(1):
                    await reconcile_unknown_action(
                        db,
                        email_act1.id,
                        tenant_id=1,
                        outcome="confirm_not_executed",
                        reconciled_by=1,
                        evidence={"smtp_gateway_check": "message_id_absent"},
                    )
                    [email_act3] = await prepare_planned_tool_actions(
                        db,
                        tenant_id=1,
                        run_id=email_claimed2.id,
                        committed_step_id=email_snap2.id,
                        items=[
                            PlannedToolActionInput(
                                step_seq=1,
                                tool_call_id="call-email-3",
                                tool_name="send_supplier_inquiry_email",
                                tool_version="v1",
                                args_digest=email_digest,
                                effect=ToolEffect.WRITE.value,
                                recovery="irreversible",
                            )
                        ],
                    )

            with tenant_scope(1):
                send_res = await run_governed_tool_call(
                    sessions=env.sessions,
                    run_id=email_claimed2.id,
                    owner_id=1,
                    lease_token=email_att2.token,
                    settings=settings,
                    call=ToolCallPart(
                        tool_name="send_supplier_inquiry_email",
                        args=email_args,
                        tool_call_id="call-email-3",
                    ),
                    args=email_args,
                    handler=_send_email_handler,
                    spec=email_spec,
                    active_skill_allowed=None,
                    managed_tool_names=frozenset(),
                    session_allowed_names=frozenset(),
                    approved_call_ids=set(),
                    tool_call_semaphore=asyncio.Semaphore(4),
                    tool_timeout_seconds=30,
                    batch_size=1,
                    action_batch_size=1,
                    control_plane=False,
                    action_id=email_act3.id,
                )
            assert send_res == "EMAIL_SENT_OK"
            assert len(sent_emails) == 1
            async with env.sessions.begin() as db:
                with tenant_scope(1):
                    await complete_run(db, email_claimed2.id, email_att2, final_text="对账后成功发送唯一询价邮件")

            # ------------------------------------------------------------------
            # Step 11: 运维冷恢复重建（仅凭持久化 DB 行独立重建等待/阻塞态、最后已提交步骤、按角色成本、交付物血缘）
            # ------------------------------------------------------------------
            async with env.sessions() as db:
                with tenant_scope(1):
                    ops_session = await db.get(AgentSession, session_id)
                    assert ops_session is not None and isinstance(ops_session.task_ledger_json, dict)

                    ops_runs = list(
                        (
                            await db.scalars(
                                select(AgentRun)
                                .where(AgentRun.session_id == session_id)
                                .order_by(AgentRun.create_time.asc())
                            )
                        ).all()
                    )
                    ops_run_ids = [r.id for r in ops_runs]

                    # 11.1 等待/阻塞/人工对账态重建
                    ops_interrupts = list(
                        (
                            await db.scalars(
                                select(RunInterrupt).where(RunInterrupt.run_id.in_(ops_run_ids))
                            )
                        ).all()
                    )
                    assert any(
                        intr.id == approval_interrupt_id
                        and intr.kind == InterruptKind.TOOL_APPROVAL
                        and intr.state == InterruptState.RESOLVED
                        for intr in ops_interrupts
                    )
                    ops_actions = list(
                        (
                            await db.scalars(
                                select(RunToolAction).where(RunToolAction.run_id.in_(ops_run_ids))
                            )
                        ).all()
                    )
                    actions_by_call = {a.tool_call_id: a for a in ops_actions}
                    assert actions_by_call["call-email-1"].state == ToolActionState.FAILED.value  # 已人工核对 confirm_not_executed
                    assert actions_by_call["call-email-2"].state == ToolActionState.REJECTED.value
                    assert actions_by_call["call-email-3"].state == ToolActionState.SUCCEEDED.value
                    assert actions_by_call["call-fence-po"].state == ToolActionState.SUCCEEDED.value

                    ops_merges = list(
                        (
                            await db.scalars(
                                select(WorkspaceMergeIntent).where(WorkspaceMergeIntent.parent_run_id == run_a1_id)
                            )
                        ).all()
                    )
                    assert {m.child_run_id: m.state for m in ops_merges} == {
                        child_east_id: MERGE_INTENT_STATE_MERGED,
                        child_south_id: MERGE_INTENT_STATE_MERGED,
                    }

                    # 11.2 最后已提交步骤重建
                    last_snap_a1 = await db.scalar(
                        select(RunStepSnapshot)
                        .where(RunStepSnapshot.run_id == run_a1_id)
                        .order_by(RunStepSnapshot.step_index.desc())
                        .limit(1)
                    )
                    assert last_snap_a1 is not None and last_snap_a1.step_index >= 100
                    ops_root_a1 = next(r for r in ops_runs if r.id == run_a1_id)
                    assert ops_root_a1.checkpoint_id == last_snap_a1.id

                    # 11.3 按角色成本拆解重建
                    assert isinstance(ops_root_a1.root_budget_state, dict)
                    ops_tracker = RootUsageBudgetTracker.from_dict(ops_root_a1.root_budget_state)
                    role_breakdown = dict(ops_tracker.settled_model_calls_by_role)
                    assert role_breakdown[ModelCallRole.PRIMARY.value] == 102
                    assert role_breakdown[ModelCallRole.COMPACTION_SUMMARY.value] >= 20
                    assert role_breakdown[ModelCallRole.SUBAGENT.value] == 4
                    assert sum(role_breakdown.values()) == ops_tracker.settled_model_calls
                    assert ops_tracker.settled_steps == actual_committed_model_steps

                    # 11.4 交付物到任务项血缘重建（Artifact -> child AgentRun -> parent plan_item_id -> Session task_ledger_json）
                    ops_artifacts = list(
                        (
                            await db.scalars(
                                select(Artifact).where(
                                    Artifact.run_id.in_([child_east_id, child_south_id]),
                                    Artifact.state == ArtifactState.READY,
                                    Artifact.is_deleted == 0,
                                )
                            )
                        ).all()
                    )
                    art_by_id = {a.id: a for a in ops_artifacts}
                    assert set(art_by_id.keys()) == set(child_artifact_ids.values())
                    assert isinstance(ops_root_a1.task_list, dict)
                    lineage: dict[str, tuple[str, str]] = {}
                    for item in ops_root_a1.task_list["items"]:
                        for aid in item.get("deliverable_artifact_ids") or ():
                            lineage[aid] = (item["id"], art_by_id[aid].run_id or "")
                    assert lineage[child_artifact_ids["east"]] == ("item_quote_east", child_east_id)
                    assert lineage[child_artifact_ids["south"]] == ("item_quote_south", child_south_id)
                    assert task_a_id in ops_session.task_ledger_json["tasks"]
                    assert task_b_id in ops_session.task_ledger_json["tasks"]

            print(
                f"\n[A6-E2E] primary_calls={primary_calls} summary_calls={summary_calls} "
                f"subagent_calls={subagent_calls} settled_steps={actual_committed_model_steps} "
                f"root_budget_bytes={raw_budget_bytes}"
            )
    finally:
        await manager.aclose()


@pytest.mark.slow
@pytest.mark.anyio
async def test_a6_benchmark_isolated_merge_ou_reconciliation_and_streaming_memory(tmp_path: Path) -> None:
    """A6 规模基准 1：
    - 10 / 100 / 500 条历史 MERGED 子代理下，普通工作区读操作 0 合并副作用，
      显式对账 reconcile_pending_isolated_workspace_commits 保持 O(U)（<= 2 次 SELECT）；
    - 8 MiB 交付物通过流式分块合并，tracemalloc 峰值内存增量严格受界（远小于整文件缓存）。
    """
    ws_root = tmp_path / "bench-merge-ws"
    settings = AppSettings(
        code_sandbox=CodeSandboxSettings(
            storage_dir=str(tmp_path / "bench-sbx-store"),
            workspace_dir=str(ws_root),
        )
    )
    spy_backend = _SpyProcurementSandboxBackend(ws_root)
    manager = SandboxSessionManager(backend=spy_backend, settings=settings, owns_backend=False)
    users = (TestUserSpec(id=1, username="bench-merge-user", role=UserRole.USER),)

    try:
        async with v2_test_env(tmp_path, db_name="a6-bench-merge.db", users=users) as env:
            headers = env.auth("bench-merge-user")
            sess_id = (await env.client.post("/api/v2/sessions", headers=headers, json={"title": "合并规模基准"})).json()["id"]
            async with env.sessions.begin() as db:
                seed_model(db, model_id=1, context_window=32768, verified_capabilities=("text", "tools"))
                sess = await db.get(AgentSession, sess_id)
                assert sess is not None
                parent = await create_run(
                    db,
                    1,
                    input_text="合并基准父任务",
                    session_id=sess.id,
                    thread_id=sess.thread_id,
                    model_id=1,
                    agent_config_version=1,
                    agent_system_prompt="",
                    agent_max_output_tokens=None,
                    workspace_mode=AgentWorkspaceMode.SHARED.value,
                )
                parent_claimed = await claim_run(db, parent.id, worker_id="w-bench-parent")

                # 种入 1 条未合并的 PENDING 子代理，验证普通读取 0 副作用
                pending_child = await create_run(
                    db,
                    1,
                    input_text="待合并子任务",
                    session_id=sess.id,
                    thread_id=None,
                    parent_run_id=parent_claimed.id,
                    trigger_source=RunTriggerSource.DELEGATION.value,
                    model_id=1,
                    agent_config_version=1,
                    agent_system_prompt="",
                    agent_max_output_tokens=None,
                    workspace_mode=AgentWorkspaceMode.ISOLATED.value,
                )
                pending_claimed = await claim_run(db, pending_child.id, worker_id="w-bench-pending")

            await stage_generated_artifact(
                env.sessions,
                pending_claimed.id,
                1,
                pending_claimed.lease_token or "",
                "pending_probe.md",
                b"should not auto merge on read",
                publish_ready=True,
                source_path="output/pending_probe.md",
                settings=settings.artifact,
            )
            async with env.sessions.begin() as db:
                pending_done = await complete_run(
                    db,
                    pending_claimed.id,
                    attempt_from_run(pending_claimed),
                    final_text="等待显式合并",
                )

            parent_scope = resolve_sandbox_scope(parent_claimed)
            parent_dir = spy_backend.resolve_workspace_host_dir(parent_scope.scope_key)
            parent_ws = SandboxWorkspaceBackend(manager=manager, run=parent_claimed, settings=settings, sessions=env.sessions)

            # 验证普通读路径绝不触发隐式合并副作用
            _ = await parent_ws.list_dir("/workspace")
            assert not (parent_dir / "output" / "pending_probe.md").exists()
            async with env.sessions() as db:
                pending_intent = await db.scalar(
                    select(WorkspaceMergeIntent).where(WorkspaceMergeIntent.child_run_id == pending_done.id)
                )
                assert pending_intent is not None and pending_intent.state == MERGE_INTENT_STATE_PENDING

            # 先将待测 pending_done 标记为 MERGED，随后按 10 / 100 / 500 递增历史 MERGED 子代理数量测量 O(U) SQL
            now = shanghai_now(naive=True)
            async with env.sessions.begin() as db:
                await db.execute(
                    update(WorkspaceMergeIntent)
                    .where(WorkspaceMergeIntent.child_run_id == pending_done.id)
                    .values(state=MERGE_INTENT_STATE_MERGED, merged_at=now)
                )

            seeded_total = 0
            ou_metrics: dict[int, tuple[int, float]] = {}
            sync_engine = env.sessions.kw["bind"].sync_engine

            for target_count in (10, 100, 500):
                delta = target_count - seeded_total
                async with env.sessions.begin() as db:
                    for offset in range(delta):
                        idx = seeded_total + offset
                        hist_child = AgentRun(
                            id=f"bench-hist-child-{idx:04d}",
                            tenant_id=1,
                            owner_id=1,
                            session_id=sess_id,
                            thread_id=f"th-bench-hist-{idx:04d}",
                            parent_run_id=parent_claimed.id,
                            state=RunState.COMPLETED,
                            workspace_mode=AgentWorkspaceMode.ISOLATED.value,
                            trigger_source=RunTriggerSource.DELEGATION.value,
                        )
                        db.add(hist_child)
                        await db.flush()
                        await ensure_workspace_merge_intent_in_tx(
                            db,
                            hist_child,
                            declared_output_paths=("output/hist.txt",),
                            now=now,
                        )
                    await db.execute(
                        update(WorkspaceMergeIntent)
                        .where(WorkspaceMergeIntent.child_run_id.like("bench-hist-child-%"))
                        .values(state=MERGE_INTENT_STATE_MERGED, merged_at=now)
                    )
                seeded_total = target_count

                # 普通读路径在 10/100/500 规模下始终 0 副作用
                _ = await parent_ws.list_dir("/workspace")
                assert not (parent_dir / "output" / "pending_probe.md").exists()

                select_sqls: list[str] = []

                def _track_select(_conn, _cursor, statement: str, _params, _ctx, _execmany) -> None:
                    if statement.lstrip().upper().startswith("SELECT"):
                        select_sqls.append(statement)

                event.listen(sync_engine, "before_cursor_execute", _track_select)
                t0 = time.perf_counter()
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
                    event.remove(sync_engine, "before_cursor_execute", _track_select)
                elapsed_ms = (time.perf_counter() - t0) * 1000.0
                assert reconciled == []
                assert len(select_sqls) <= 2, f"scale={target_count} executed {len(select_sqls)} SELECTs"
                ou_metrics[target_count] = (len(select_sqls), round(elapsed_ms, 2))

            # 多 MiB（8 MiB）流式交付物合并峰值内存测量（tracemalloc）
            payload_size = 8 * 1024 * 1024
            payload_bytes = (b"SUPPLIER_QUOTE_ROW_0123456789ABCDEF\n" * (payload_size // 36 + 1))[:payload_size]
            expected_sha = hashlib.sha256(payload_bytes).hexdigest()
            stream_blob_key = uuid4().hex
            await write_bytes_blob(stream_blob_key, payload_bytes, settings=settings.artifact)
            del payload_bytes  # 释放测试构造缓冲后再测量流式合并自身峰值内存

            stream_blob = CommittedDeliverableBlob(
                artifact_id=str(uuid4()),
                source_path="output/supplier_quotes_8mib.csv",
                storage_key=stream_blob_key,
                sha256=expected_sha,
                byte_size=payload_size,
            )

            tracemalloc.start()
            try:
                base_cur, _ = tracemalloc.get_traced_memory()
                tracemalloc.reset_peak()
                merge_res = await commit_deliverable_blobs_to_parent_workspace(
                    run_id="bench-stream-child",
                    parent_run_id=parent_claimed.id,
                    parent_scope_key=parent_scope.scope_key,
                    parent_dir=parent_dir,
                    child_dir=None,
                    thread_id=parent_claimed.thread_id,
                    lock_registry=WorkspacePathLockRegistry(),
                    deliverables=(stream_blob,),
                    artifact_settings=settings.artifact,
                )
                _, peak_bytes = tracemalloc.get_traced_memory()
            finally:
                tracemalloc.stop()

            peak_delta_bytes = max(0, peak_bytes - base_cur)
            assert merge_res.committed is True
            assert (parent_dir / "output" / "supplier_quotes_8mib.csv").stat().st_size == payload_size
            # 流式分块复制 + 流式 SHA-256 峰值堆增量远低于 8 MiB 整文件体量（严格 < 4 MiB）
            assert peak_delta_bytes < 4 * 1024 * 1024, (
                f"streaming 8 MiB merge peak memory delta too high: {peak_delta_bytes} bytes"
            )
            assert [p for p in parent_dir.iterdir() if p.name.startswith(".yp-merge-stage")] == []
            print(
                f"\n[A6-BENCH-MERGE] O(U)_selects_and_ms={ou_metrics} "
                f"stream_8mib_peak_delta_kib={peak_delta_bytes / 1024:.1f}"
            )
    finally:
        await manager.aclose()


def test_a6_benchmark_budget_ledger_settlement_scale() -> None:
    """A6 规模基准 2：100 / 1,000 / 10,000 次账本结算序列化体积（< 24 KiB）与单次结算延迟。"""
    results: dict[int, dict[str, float | int]] = {}
    roles = (ModelCallRole.PRIMARY.value, ModelCallRole.COMPACTION_SUMMARY.value, ModelCallRole.SUBAGENT.value)

    for count in (100, 1_000, 10_000):
        tracker = RootUsageBudgetTracker(
            max_total_actions=count * 2,
            max_model_calls=count * 2,
            max_total_tokens=count * 500,
        )
        run_id = f"run-bench-budget-{count}"
        attempt = "1:a6bench0001"

        t0 = time.perf_counter()
        for seq in range(1, count + 1):
            role = roles[seq % len(roles)]
            op_id = f"model:{role}:{run_id}:{attempt}:{seq}"
            step_id = f"step:{run_id}:{attempt}:{seq}"
            ok, reason = tracker.reserve_model_call(
                op_id,
                calls=1,
                reserve_tokens=200,
                run_id=run_id,
                role=role,
            )
            assert (ok, reason) == (True, None)
            tracker.settle_model_usage(op_id, model_calls=1, total_tokens=160, role=role)
            tracker.settle_step(step_id, steps=1)
        elapsed_ms = (time.perf_counter() - t0) * 1000.0

        payload = tracker.to_dict()
        raw_bytes = len(json.dumps(payload, ensure_ascii=False).encode("utf-8"))
        per_settle_us = (elapsed_ms * 1000.0) / count

        assert raw_bytes < _MAX_BUDGET_LEDGER_BYTES, f"count={count} exceeded 24 KiB: {raw_bytes} B"
        assert tracker.settled_model_calls == count
        assert tracker.settled_steps == count
        assert tracker.settled_total_tokens == count * 160
        assert sum(tracker.settled_model_calls_by_role.values()) == count
        assert per_settle_us < 1000.0, f"per-settlement latency too high: {per_settle_us:.1f} us"

        # 反序列化往返幂等校验
        restored = RootUsageBudgetTracker.from_dict(payload)
        probe_role = roles[count % len(roles)]
        restored.settle_model_usage(
            f"model:{probe_role}:{run_id}:{attempt}:{count}",
            model_calls=1,
            total_tokens=160,
            role=probe_role,
        )
        restored.settle_step(f"step:{run_id}:{attempt}:{count}", steps=1)
        assert restored.settled_model_calls == count
        assert restored.settled_steps == count

        results[count] = {
            "bytes": raw_bytes,
            "total_ms": round(elapsed_ms, 2),
            "per_settlement_us": round(per_settle_us, 2),
        }

    print(f"\n[A6-BENCH-BUDGET] {results}")


@pytest.mark.slow
@pytest.mark.anyio
@pytest.mark.parametrize("slot_limit", [1, 4])
async def test_a6_benchmark_multitenant_fair_scheduling_1_slot_and_4_slot(
    tmp_path: Path,
    slot_limit: int,
) -> None:
    """A6 规模基准 3：双租户在 1 槽与 4 槽下混合（交互 / 审批恢复 / 后台）公平调度指标（max/P95/P99、份额、零饥饿）。"""
    engine = create_test_sqlite_engine(tmp_path / f"a6-fair-{slot_limit}.db")
    sessions = async_sessionmaker(engine, expire_on_commit=False)
    try:
        base = shanghai_now(naive=True)
        now_box = [base]
        policy = FairSchedulingPolicy(aging_step_seconds=180.0, background_min_share_interval=8)
        queue = DatabaseRunQueue(sessions, max_parallel_subagents=4, policy=policy, clock=lambda: now_box[0])

        eligible_at: dict[str, datetime] = {}
        lane_of: dict[str, str] = {}
        tenant_of: dict[str, int] = {}

        # 租户 1：高密度交互洪峰（16 条初始 + 后续持续注入 12 条）
        with tenant_scope(1):
            async with sessions.begin() as db:
                for idx in range(16):
                    r = await create_run(db, owner_id=101 + (idx % 2), input_text=f"t1-interactive-{idx}")
                    r.create_time = base + timedelta(seconds=idx)
                    eligible_at[r.id] = r.create_time
                    lane_of[r.id] = QoSLane.P0_INTERACTIVE.value
                    tenant_of[r.id] = 1

        # 租户 2：混合工作负载（4 条交互 + 4 条审批已通过恢复 + 8 条后台采购批处理，其中 2 条老化 1 小时）
        with tenant_scope(2):
            async with sessions.begin() as db:
                parent2 = await create_run(db, owner_id=200, input_text="t2-procurement-parent")
                parent2.state = RunState.INTERRUPTED
                parent2_id = parent2.id

                for idx in range(4):
                    r = await create_run(db, owner_id=201, input_text=f"t2-interactive-{idx}")
                    r.create_time = base + timedelta(seconds=idx)
                    eligible_at[r.id] = r.create_time
                    lane_of[r.id] = QoSLane.P0_INTERACTIVE.value
                    tenant_of[r.id] = 2

                for idx in range(4):
                    app_run = await create_run(db, owner_id=202, input_text=f"t2-approved-resume-{idx}")
                    claimed_app = await claim_run(db, app_run.id, lease_seconds=60)
                    claimed_app.state = RunState.INTERRUPTED
                    claimed_app.checkpoint_id = f"cp-t2-app-{idx}"
                    claimed_app.lease_token = None
                    claimed_app.lease_expires_at = None
                    claimed_app.create_time = base - timedelta(minutes=30)
                    claimed_app.update_time = base - timedelta(seconds=210 + idx * 10)
                    db.add(
                        RunInterrupt(
                            id=f"intr-t2-app-{idx}",
                            tenant_id=2,
                            run_id=claimed_app.id,
                            owner_id=202,
                            checkpoint_id=f"cp-t2-app-{idx}",
                            kind=InterruptKind.TOOL_APPROVAL,
                            state=InterruptState.RESOLVED,
                            payload={},
                            resolution={"approved": True},
                        )
                    )
                    eligible_at[claimed_app.id] = claimed_app.update_time
                    lane_of[claimed_app.id] = "approved_resume"
                    tenant_of[claimed_app.id] = 2

                for idx in range(8):
                    bg_run = await create_run(
                        db,
                        owner_id=203,
                        parent_run_id=parent2_id,
                        execution_mode=RunExecutionMode.BACKGROUND.value,
                        trigger_source=RunTriggerSource.DELEGATION.value,
                        input_text=f"t2-background-{idx}",
                    )
                    bg_run.create_time = (
                        base - timedelta(hours=1) if idx < 2 else base + timedelta(seconds=idx)
                    )
                    eligible_at[bg_run.id] = bg_run.create_time
                    lane_of[bg_run.id] = QoSLane.P2_BACKGROUND.value
                    tenant_of[bg_run.id] = 2

        extra_t1_arrivals = 12
        total_expected = len(eligible_at) + extra_t1_arrivals
        waits_by_lane: dict[str, list[float]] = {}
        slots_by_tenant: Counter[int] = Counter()
        completed_ids: set[str] = set()
        first_bg_claim_tick: int | None = None

        for tick in range(120):
            now_box[0] = base + timedelta(seconds=tick * 15)
            if tick < extra_t1_arrivals:
                with tenant_scope(1):
                    async with sessions.begin() as db:
                        extra = await create_run(db, owner_id=101, input_text=f"t1-burst-{tick}")
                        extra.create_time = now_box[0]
                        eligible_at[extra.id] = extra.create_time
                        lane_of[extra.id] = QoSLane.P0_INTERACTIVE.value
                        tenant_of[extra.id] = 1

            claimed_batch = await queue.claim_batch(
                limit=slot_limit,
                include_approved=True,
                worker_id=f"w-fair-{slot_limit}",
                lease_seconds=60,
            )
            if not claimed_batch:
                if len(completed_ids) == total_expected:
                    break
                continue

            for claimed_item in claimed_batch:
                claimed = claimed_item.run
                lane = lane_of[claimed.id]
                wait_sec = max(0.0, (now_box[0] - eligible_at[claimed.id]).total_seconds())
                waits_by_lane.setdefault(lane, []).append(wait_sec)
                slots_by_tenant[tenant_of[claimed.id]] += 1
                if lane == QoSLane.P2_BACKGROUND.value and first_bg_claim_tick is None:
                    first_bg_claim_tick = tick
                with tenant_scope(tenant_of[claimed.id]):
                    async with sessions.begin() as db:
                        await complete_run(db, claimed.id, attempt_from_run(claimed), final_text="fair-bench-ok")
                completed_ids.add(claimed.id)

            if len(completed_ids) == total_expected:
                break

        # 零饥饿断言：所有 44 条双租户混合任务全部完成，且后台任务在早期即获得调度（绝不饿死到交互排空后）
        assert len(completed_ids) == total_expected
        assert first_bg_claim_tick is not None and first_bg_claim_tick <= 8

        total_claimed = sum(slots_by_tenant.values())
        t1_share = slots_by_tenant[1] / total_claimed
        t2_share = slots_by_tenant[2] / total_claimed
        assert slots_by_tenant[1] == 28
        assert slots_by_tenant[2] == 16
        assert t2_share >= 0.30

        lane_summary: dict[str, dict[str, float]] = {}
        for lane_name, waits in waits_by_lane.items():
            lane_summary[lane_name] = {
                "count": float(len(waits)),
                "max_s": round(max(waits), 2),
                "p95_s": round(_percentile(waits, 0.95), 2),
                "p99_s": round(_percentile(waits, 0.99), 2),
            }

        # 交互任务与审批恢复等待上界可控（远小于无限饥饿）
        assert lane_summary[QoSLane.P0_INTERACTIVE.value]["p95_s"] <= (900.0 if slot_limit == 1 else 240.0)
        assert lane_summary["approved_resume"]["max_s"] <= (900.0 if slot_limit == 1 else 450.0)

        print(
            f"\n[A6-BENCH-FAIR slot={slot_limit}] tenant_shares={{1:{t1_share:.3f}, 2:{t2_share:.3f}}} "
            f"first_bg_tick={first_bg_claim_tick} lanes={lane_summary}"
        )
    finally:
        await engine.dispose()
