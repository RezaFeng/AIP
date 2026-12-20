# -*- coding: utf-8 -*-
"""Issue #48 企业级长周期 Agent 整体验收、运维 10 问证据还原、规模复杂度基准与隔离多 Worker 持续运行稳定性套件。

严格对齐 Issue #48 全部 6 项验收清单与三大跨模块交接点：
1. `test_issue48_01_enterprise_procurement_cross_module_e2e_and_ops_10_questions`（`@pytest.mark.slow`）
   贯穿同一长期企业采购业务目标（华东区年度精密传感器与冷链框架采购招标）：
   - #40 + #41：多轮紧窗口上下文压缩、主模型/摘要/子代理交错结算、第 2 笔顺序回执与超 512 淘汰回执 DB 审计回表重放去重、
     1 笔 UNKNOWN 迟到回执核对（预留 100 -> 真实 30，退还 70）及保守未知占用保留；
   - #42 + #43 + #44 + 三大交接点：
     * 交接点 ①：跨日长时间审批等待期间释放执行槽、动态收紧策略与撤销外部 MCP ResourceGrant，
       恢复时重新核验身份、策略与 `ApprovedActionEvidence`；
     * 交接点 ②：客户端 SSE `Last-Event-ID` 崩溃越界重连，钳制回退至 DB 权威尾部重放并与已提交 `AgentRunEvent` 及检查点一致；
     * 交接点 ③：工作区文件 `os.replace` 完成、合并回执写入前崩溃 -> 接管前滚版本仅升一次；
       上传期间动态收紧配额终审拒绝并清理孤儿对象；
       旧无契约/超规实例拦截与重建导出失败保护最后有效数据，随后正常重建校验逐文件摘要、实际资源参数与旧实例清理；
   - #45 + #46：4096 窗口 / 512 输出预留下 4100 汉字 `first` + 短消息 `second` 同时验证运行中直投与空闲唤醒
     （严格 FIFO + 委托主体真实可读溢出引用 + 步骤提交后消费水位）；
     取消任务 A -> 开启独立目标 B（零继承）-> 明确续办 A 的 HTTP `Idempotency-Key` 冲突矩阵验证（不串计划、冲突零副作用）；
   - #47：持续积压期间观测多租户最长等待、滑动窗口份额与实际成功认领（非排空后），穿插审批恢复、Worker 排空与失权旧尝试写入拦截；
   - 运维 10 问持久化状态还原验证：仅基于新开 DB 会话调用 `load_run_ops_diagnostics`（零进程内存变量）完整回答并断言 10 项运维事实。

2. `test_issue48_02_scale_benchmark_merge_intent_sql_and_plan`（`@pytest.mark.slow`）
   验收项 5a：10 / 100 / 500 条历史 `merged` 子任务下，比较“零待办（U=0）”与“固定非零待办（U=3）”的
   `WorkspaceMergeIntent` 查询 SQL 扫描行数（SQLite `EXPLAIN QUERY PLAN` + 隔离 PG16 `EXPLAIN (ANALYZE, FORMAT JSON)`）、查询次数及延迟。

3. `test_issue48_03_scale_benchmark_budget_settlement_and_streaming_merge`（`@pytest.mark.slow`）
   验收项 5b & 5c：100 / 1,000 / 10,000 次混合模型结算（含交错角色与早期/淘汰回执重放）热状态体积、总写入量、单次延迟与去重结果；
   并发大文件流式合并（4 × 8 MiB `tracemalloc` 峰值内存有界性）及可控时钟超 120s 活跃暂存 `.yp-staging.lock` 锁保护与零遗留目录。

4. `test_issue48_04_isolated_soak_multi_worker_stability`（`@pytest.mark.slow`）
   验收项 6：在隔离临时 PG16（`127.0.0.1:15433`，`finally` 彻底 `dispose` + `DROP DATABASE`）上运行真实多 Worker 并发持续稳定循环
   （真实墙钟持续运行），实测并输出墙钟时长、队列年龄、连接池使用、内存/fd 趋势、接管恢复耗时，确认零双认领与零 `Connection._cancel was never awaited`。
   注：本实验为本地隔离环境真实墙钟实验（明确区分于模拟时钟测试），外部真实商业模型供应商多日连续运行属于外部环境待验证范围。
"""

from __future__ import annotations

import asyncio
from collections import Counter
from copy import deepcopy
from datetime import datetime, timedelta
from decimal import Decimal
import gc
import hashlib
import json
import math
import os
from pathlib import Path
import resource
import sqlite3
import subprocess
import sys
import time
import tracemalloc
from typing import Any
from uuid import uuid4
import warnings

from ag_ui.core import EventType
from pydantic_ai.messages import ToolCallPart
import pytest
from sqlalchemy import event, func, select, text, update
from sqlalchemy.ext.asyncio import AsyncEngine, AsyncSession, async_sessionmaker

from app.core.concurrency import MAX_HOT_UNKNOWN_MODEL_OPS, RootUsageBudgetTracker
from app.core.custom_exception import CustomException
from app.core.enums.agent import AgentWorkspaceMode
from app.core.enums.artifact import ArtifactState
from app.core.enums.common import UserRole
from app.core.enums.governance import GrantAccessLevel, GranteeType, ResourceType
from app.core.enums.mcp import McpAuthType, McpSelectionMode, McpTransport
from app.core.enums.model import ModelCallRole, ModelCapability
from app.core.enums.run import (
    InterruptKind,
    InterruptState,
    RunCallKind,
    RunExecutionMode,
    RunState,
    RunTriggerSource,
    SessionSubmissionReason,
    ToolActionState,
    ToolFailureDisposition,
)
from app.core.enums.tool import (
    BuiltinCapability,
    RecoveryPolicy,
    SandboxLeaseState,
    ToolApprovalMode,
    ToolAuthOutcome,
    ToolAuthReason,
    ToolEffect,
)
from app.core.settings import AppSettings, ArtifactStorageSettings, CodeSandboxSettings, RunRuntimeSettings
from app.core.tenant import system_cross_tenant_scope, tenant_scope
from app.models.agent import AgentConfig
from app.models.artifact import Artifact
from app.models.auth import Admin, AuditEvent
from app.models.base import shanghai_now
from app.models.governance import ResourceGrant
from app.models.mcp import AgentMcpConnection, McpConnection, McpConnectionTool
from app.models.provider import ModelCatalog
from app.models.run import AgentRun, RunInterrupt, RunToolAction
from app.models.sandbox import SandboxLease, WorkspaceMergeIntent
from app.models.session import AgentSession, SessionInboxEvent
from app.models.tenant import Tenant, TenantMember
from app.services.artifacts.access import find_readable_session_file, get_owned_artifact
from app.services.artifacts.blob import read_blob, write_bytes_blob
from app.services.artifacts.store import (
    complete_artifact_upload,
    init_artifact_upload,
    stage_generated_artifact,
)
from app.services.auth.approvals import (
    ApprovedActionEvidence,
    build_action_binding_payload,
    verify_action_approval_evidence,
)
from app.services.auth.authorization import resolve_run_policy_facts
from app.services.auth.delegation import ToolAuthorizationDecision, ToolBinding, ToolDefinition
from app.services.harness.state import HarnessState
from app.services.mcp.tool_source import McpToolSource, resolve_mcp_tool_facts, snapshot_run_mcp_tools
from app.services.runtime.attempts import (
    ROOT_BUDGET_OP_AUDIT_ACTION,
    ROOT_BUDGET_OP_AUDIT_RESOURCE_TYPE,
    append_system_ag_ui_events,
    attempt_from_run,
    claim_run,
    drain_run_notifications,
    load_root_budget_tracker,
    mark_root_model_call_unknown,
    requeue_orphaned_run_for_failover,
    requeue_run_for_drain,
    reserve_root_model_call,
    settle_root_model_usage,
    settle_root_step,
)
from app.services.runtime.execution import execute_text_run
from app.services.runtime.finalization import complete_run
from app.services.runtime.interrupts import persist_interrupt
from app.services.runtime.lifecycle import (
    RunConflictError,
    create_run,
)
from app.services.runtime.queries import DEFAULT_OPS_POLICY_AUDIT_LIMIT, load_run_ops_diagnostics
from app.services.runtime.steps import save_step_snapshot
from app.services.runtime.streaming import bus as bus_module
from app.services.runtime.streaming.ag_ui import max_ag_ui_seq
from app.services.runtime.streaming.bus import buffered_tail_seq, publish_stream_entry, run_stream_key
from app.services.sandbox.backends.bwrap import LocalBwrapBackend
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
    WorkspaceUnrecoverableError,
    build_safe_tar_gz,
    extract_safe_tar_gz,
)
from app.services.sandbox import storage as storage_mod
from app.services.sandbox.storage import (
    MERGE_JOURNAL_FILENAME,
    MERGE_STAGING_LOCK_FILENAME,
    WorkspacePathLockRegistry,
    canonical_merge_intent_key,
    commit_deliverable_blobs_to_parent_workspace,
    read_merge_journal_sync,
    read_workspace_meta_sync,
    sweep_stale_merge_staging_dirs_sync,
)
from app.services.sandbox.workspace import (
    MERGE_INTENT_STATE_MERGED,
    MERGE_INTENT_STATE_PENDING,
    SandboxWorkspaceBackend,
    commit_isolated_run_deliverables_to_parent,
    ensure_workspace_merge_intent_in_tx,
    reconcile_pending_isolated_workspace_commits,
    wrap_run_workspace,
)
from app.services.sessions.delegation import register_delegation_plugins
from app.services.sessions.inbox import (
    INBOX_SOURCE_EXTERNAL_SIGNAL,
    INBOX_SOURCE_SUBAGENT_TERMINAL,
    INBOX_STATE_CONSUMED,
    INBOX_STATE_PENDING,
    claim_due_session_inbox_batch,
    enqueue_session_inbox_event,
    execute_session_inbox_wakeup,
    register_inbox_plugins,
)
from app.services.sessions.service import cancel_session_supervision_tree, register_session_plugins
from app.services.tools.bindings import ToolSourceContext, ToolSpec
from app.services.tools.invocation import (
    PlannedToolActionInput,
    acquire_action_dispatch,
    canonicalize_tool_arguments,
    complete_action_dispatch,
    list_run_unresolved_actions,
    mark_dispatching_action_unknown,
    prepare_planned_tool_actions,
    reconcile_unknown_action,
    run_governed_tool_call,
)
from app.services.worker.admission import DatabaseRunQueue, FairSchedulingPolicy
from tests.support.ag_ui import extract_protocol_frames, parse_sse_frames
from tests.support.artifacts import parse_presigned_s3_url, put_presigned_upload
from tests.support.models import ScriptedChatModel, ai_text, extract_all_text
from tests.support.postgres import isolated_postgres_db
from tests.support.s3 import InMemoryS3Client
from tests.support.sandbox import InMemoryWorkspaceStorage
from tests.support.v2 import TestUserSpec, create_test_sqlite_engine, seed_model, v2_test_env

_MAX_BUDGET_LEDGER_BYTES = 24 * 1024
_MERGE_STALE_SECONDS = 120


class SimulatedProcurementEmailGateway:
    """独立带外外部采购邮件服务（自有 SQLite 持久化文件，与 Y-Point 主库物理隔离）。

    每次 `send_email` 均独立落盘追加一条发送记录（不靠隐藏去重掩盖调用方重复发信），
    同时提供 `query_receipt(idempotency_key)` 供接管 Worker 在不重发的前提下核对外部终态。
    """

    def __init__(self, db_path: Path) -> None:
        self.db_path = db_path
        self.send_email_calls = 0
        self._init_schema()

    def _connect(self) -> sqlite3.Connection:
        conn = sqlite3.connect(str(self.db_path))
        conn.row_factory = sqlite3.Row
        conn.execute("PRAGMA journal_mode=WAL")
        conn.execute("PRAGMA synchronous=FULL")
        return conn

    def _init_schema(self) -> None:
        conn = self._connect()
        try:
            conn.execute(
                """
                CREATE TABLE IF NOT EXISTS sent_emails (
                    id INTEGER PRIMARY KEY AUTOINCREMENT,
                    message_id TEXT NOT NULL UNIQUE,
                    idempotency_key TEXT NOT NULL,
                    recipient TEXT NOT NULL,
                    subject TEXT NOT NULL,
                    body TEXT NOT NULL,
                    sent_at TEXT NOT NULL
                )
                """
            )
            conn.execute(
                "CREATE INDEX IF NOT EXISTS ix_sent_emails_idem_key ON sent_emails (idempotency_key)"
            )
            conn.commit()
        finally:
            conn.close()

    def send_email(
        self,
        *,
        idempotency_key: str,
        to: str,
        subject: str,
        body: str,
    ) -> dict[str, Any]:
        self.send_email_calls += 1
        message_id = f"ext-msg-{uuid4().hex[:12]}"
        sent_at = shanghai_now().isoformat()
        conn = self._connect()
        try:
            conn.execute(
                """
                INSERT INTO sent_emails (message_id, idempotency_key, recipient, subject, body, sent_at)
                VALUES (?, ?, ?, ?, ?, ?)
                """,
                (message_id, idempotency_key, to, subject, body, sent_at),
            )
            conn.commit()
        finally:
            conn.close()
        return {
            "status": "SENT",
            "message_id": message_id,
            "idempotency_key": idempotency_key,
            "to": to,
            "subject": subject,
            "sent_at": sent_at,
        }

    def query_receipt(self, idempotency_key: str) -> dict[str, Any] | None:
        conn = self._connect()
        try:
            row = conn.execute(
                """
                SELECT message_id, idempotency_key, recipient, subject, sent_at
                FROM sent_emails
                WHERE idempotency_key = ?
                ORDER BY id DESC
                LIMIT 1
                """,
                (idempotency_key,),
            ).fetchone()
        finally:
            conn.close()
        if row is None:
            return None
        return {
            "status": "SENT",
            "message_id": str(row["message_id"]),
            "idempotency_key": str(row["idempotency_key"]),
            "to": str(row["recipient"]),
            "subject": str(row["subject"]),
            "sent_at": str(row["sent_at"]),
        }

    def sent_count(self) -> int:
        conn = self._connect()
        try:
            row = conn.execute("SELECT COUNT(*) AS cnt FROM sent_emails").fetchone()
            return int(row["cnt"]) if row is not None else 0
        finally:
            conn.close()


def _percentile(values: list[float], p: float) -> float:
    if not values:
        return 0.0
    ordered = sorted(values)
    idx = min(len(ordered) - 1, max(0, math.ceil(len(ordered) * p) - 1))
    return ordered[idx]


def _count_open_fds() -> int:
    fd_dir = Path("/proc/self/fd")
    if fd_dir.is_dir():
        return len(list(fd_dir.iterdir()))
    return 0


def _ev_started(run_id: str, thread_id: str) -> dict[str, Any]:
    return {"type": EventType.RUN_STARTED.value, "threadId": thread_id, "runId": run_id}


def _ev_text_delta(msg_id: str, delta: str) -> dict[str, Any]:
    return {"type": EventType.TEXT_MESSAGE_CONTENT.value, "messageId": msg_id, "delta": delta}


# ---------------------------------------------------------------------------
# 受控安全重建测试替身（复用 Issue #44 远端计算契约协议，支持导出失败与顺序核验）
# ---------------------------------------------------------------------------


class _ConfigurableRemoteStorage(InMemoryWorkspaceStorage):
    def __init__(
        self,
        instance_id: str,
        events: list[str],
        *,
        initial_files: dict[str, bytes] | None = None,
        fail_export: bool = False,
    ) -> None:
        super().__init__()
        if initial_files:
            self.files.update(initial_files)
        self.instance_id = instance_id
        self.events = events
        self.fail_export = fail_export
        self.read_calls: list[str] = []

    async def export_snapshot_tar_to_file(self, dest: Path) -> int:
        self.events.append(f"export:{self.instance_id}")
        if self.fail_export:
            raise RuntimeError("remote_export_timeout_preserve_old")
        archive = build_safe_tar_gz(self.files) if self.files else b""
        await asyncio.to_thread(dest.write_bytes, archive)
        return len(archive)

    async def export_snapshot_tar(self) -> bytes:
        self.events.append(f"export:{self.instance_id}")
        if self.fail_export:
            raise RuntimeError("remote_export_timeout_preserve_old")
        return build_safe_tar_gz(self.files) if self.files else b""

    async def import_snapshot_tar_from_file(self, src: Path) -> None:
        self.events.append(f"import:{self.instance_id}")
        data = await asyncio.to_thread(src.read_bytes)
        if data:
            self.files.update(extract_safe_tar_gz(data))

    async def import_snapshot_tar(self, archive: bytes) -> None:
        self.events.append(f"import:{self.instance_id}")
        if archive:
            self.files.update(extract_safe_tar_gz(archive))

    async def read_bytes(
        self,
        rel_path: str,
        *,
        root: Any = "workspace",
        max_bytes: int | None = None,
    ) -> bytes:
        if root == "workspace":
            self.read_calls.append(rel_path)
            self.events.append(f"verify_read:{self.instance_id}:{rel_path}")
        return await super().read_bytes(rel_path, root=root, max_bytes=max_bytes)


class _TrackedRemoteInstance:
    def __init__(
        self,
        instance_id: str,
        *,
        cpus: float,
        memory_mib: int,
        network_deny: bool,
        workspace_readonly: bool = False,
        expose_runtime_specs: bool = True,
        storage: _ConfigurableRemoteStorage,
        events: list[str],
    ) -> None:
        self.instance_id = instance_id
        self.actual_cpus = cpus
        self.actual_memory_mib = memory_mib
        self.actual_network_deny = network_deny
        self.actual_workspace_readonly = workspace_readonly
        self.expose_runtime_specs = expose_runtime_specs
        self.storage = storage
        self.events = events
        self.destroyed = False
        self.destroy_calls = 0

    async def execute(self, request: ComputeExecRequest) -> ComputeExecResult:
        del request
        self.events.append(f"execute:{self.instance_id}")
        return ComputeExecResult(0, f"ok:{self.instance_id}", "", False, False, 1)

    async def cancel(self, execution_id: str | None = None) -> bool:
        del execution_id
        return False

    async def inspect(self) -> ComputeInstanceStatus:
        return ComputeInstanceStatus(
            instance_id=self.instance_id,
            backend_name="opensandbox",
            state="stopped" if self.destroyed else "running",
            workspace_readonly=self.actual_workspace_readonly,
            network_deny=self.actual_network_deny,
            cpus=self.actual_cpus if self.expose_runtime_specs else None,
            memory_mib=self.actual_memory_mib if self.expose_runtime_specs else None,
        )

    async def destroy(self) -> None:
        self.destroyed = True
        self.destroy_calls += 1
        self.events.append(f"destroy:{self.instance_id}")


class _MockSafeRebuildBackend:
    backend_name = "opensandbox"
    supports_background_commands = True
    supports_persistent_workspace_volumes = False
    supports_native_skill_mounts = False

    def __init__(self) -> None:
        self.events: list[str] = []
        self.instances: dict[str, _TrackedRemoteInstance] = {}
        self.provisioned: list[tuple[str, float, int, bool]] = []

    @property
    def capabilities(self) -> BackendCapabilities:
        return BackendCapabilities(
            backend_name="opensandbox",
            supports_readonly_workspace=True,
            supports_readonly_input=True,
            supports_network_deny=True,
            supports_native_skill_mounts=False,
            supports_persistent_workspace_volumes=False,
            supports_background_commands=True,
            supports_pid_isolation=True,
            supports_resource_limits=True,
        )

    def register_legacy_instance(
        self,
        instance_id: str,
        *,
        cpus: float,
        memory_mib: int,
        network_deny: bool = False,
        expose_runtime_specs: bool = False,
        initial_files: dict[str, bytes] | None = None,
        fail_export: bool = False,
    ) -> _TrackedRemoteInstance:
        store = _ConfigurableRemoteStorage(
            instance_id,
            self.events,
            initial_files=initial_files,
            fail_export=fail_export,
        )
        inst = _TrackedRemoteInstance(
            instance_id,
            cpus=cpus,
            memory_mib=memory_mib,
            network_deny=network_deny,
            expose_runtime_specs=expose_runtime_specs,
            storage=store,
            events=self.events,
        )
        self.instances[instance_id] = inst
        return inst

    async def provision(
        self,
        mount_plan: MountPlan,
        identity: ProvisioningIdentity | None = None,
        *,
        ttl_seconds: int = 1800,
    ) -> _TrackedRemoteInstance:
        del identity, ttl_seconds
        iid = f"proc-sbx-new-{len(self.provisioned) + 1}"
        self.provisioned.append(
            (iid, float(mount_plan.resource_spec.cpus), int(mount_plan.resource_spec.memory_mib), bool(mount_plan.network_deny))
        )
        self.events.append(f"provision:{iid}")
        store = _ConfigurableRemoteStorage(iid, self.events)
        inst = _TrackedRemoteInstance(
            iid,
            cpus=float(mount_plan.resource_spec.cpus),
            memory_mib=int(mount_plan.resource_spec.memory_mib),
            network_deny=bool(mount_plan.network_deny),
            workspace_readonly=bool(mount_plan.workspace_mount.read_only),
            expose_runtime_specs=True,
            storage=store,
            events=self.events,
        )
        self.instances[iid] = inst
        return inst

    async def connect(
        self,
        instance_id: str,
        *,
        provisioned_contract: Any = None,
        mount_plan: MountPlan | None = None,
    ) -> _TrackedRemoteInstance | None:
        del provisioned_contract, mount_plan
        inst = self.instances.get(instance_id)
        if inst is None or inst.destroyed:
            return None
        return inst

    def open_workspace_storage(
        self,
        instance: _TrackedRemoteInstance,
        *,
        scope_key: str | None = None,
        lock_registry: WorkspacePathLockRegistry | None = None,
    ) -> _ConfigurableRemoteStorage:
        del scope_key, lock_registry
        return instance.storage

    async def release_instance_client(self, instance: _TrackedRemoteInstance) -> None:
        self.events.append(f"release:{instance.instance_id}")

    async def aclose(self) -> None:
        return None


# ===========================================================================
# 验收 1–4 + 三大交接点 + 运维 10 问持久化还原（贯穿同一企业采购长期目标）
# ===========================================================================


@pytest.mark.slow
@pytest.mark.anyio
async def test_issue48_01_enterprise_procurement_cross_module_e2e_and_ops_10_questions(
    tmp_path: Path,
    fake_s3: InMemoryS3Client,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Issue #48 综合端到端验收：贯穿同一企业采购长期目标，覆盖 #40-#47、三大交接点与运维 10 问纯 DB 还原。"""
    register_session_plugins()
    register_delegation_plugins()
    register_inbox_plugins()

    art_settings = ArtifactStorageSettings(s3_bucket="test-i48-e2e", s3_prefix="y-point/i48/")
    fake_s3.create_bucket(Bucket=art_settings.s3_bucket)
    ws_root = tmp_path / "i48-ws"
    bwrap_settings = AppSettings(
        artifact=art_settings,
        code_sandbox=CodeSandboxSettings(
            backend="bwrap",
            storage_dir=str(tmp_path / "i48-sbx-store"),
            workspace_dir=str(ws_root),
            enable_network_deny_policy=False,
        ),
        run=RunRuntimeSettings(
            root_max_total_actions=400,
            root_max_model_calls=2000,
            root_max_total_tokens=2_000_000,
        ),
    )
    bwrap_backend = LocalBwrapBackend(bwrap_settings.code_sandbox, allow_unsafe_fallback=True)
    bwrap_backend._bwrap_mode = "none"
    bwrap_mgr = SandboxSessionManager(backend=bwrap_backend, settings=bwrap_settings, owns_backend=False)

    users = (
        TestUserSpec(id=1, username="procurement_lead", role=UserRole.ADMIN),
        TestUserSpec(id=2, username="procurement_buyer", role=UserRole.USER),
    )

    try:
        async with v2_test_env(
            tmp_path,
            db_name="issue48-e2e.db",
            users=users,
            seed_default_model=True,
            seed_default_agent=True,
            monkeypatch=monkeypatch,
            sandbox_storage=True,
        ) as env:
            headers = env.auth("procurement_lead")
            sess_resp = await env.client.post(
                "/api/v2/sessions",
                headers=headers,
                json={"title": "华东区2026年度精密传感器与冷链框架采购招标"},
            )
            assert sess_resp.status_code == 201, sess_resp.text
            session_id = sess_resp.json()["id"]

            # ------------------------------------------------------------------
            # 阶段 1（#40 + #41）：同一采购目标多轮压缩、交错角色结算、第 2 笔与淘汰回执重放、
            # UNKNOWN 迟到回执核对（预留 100 -> 真实 30，退还 70）及保守未知占用
            # ------------------------------------------------------------------
            task_a_id = "task-proc-east-2026"
            procurement_task_list = {
                "version": 1,
                "revision": 3,
                "task_id": task_a_id,
                "task_status": "in_progress",
                "objective": "完成华东区年度精密传感器与冷链框架采购招标比价、合规核验与入围审批",
                "constraints": ["ISO9001强制资质", "单家份额不超过60%", "禁止重复发出外部询价邮件"],
                "acceptance_criteria": ["产出华东/华南比价审计报告", "通过人工入围审批", "交付物完成SHA-256核验"],
                "items": [
                    {"id": "item_spec_review", "title": "梳理招标技术规范与资质基线", "status": "completed"},
                    {"id": "item_east_quote", "title": "华东供应商报价审计与风险核对", "status": "completed"},
                    {"id": "item_shortlist_approval", "title": "高风险供应商入围名单人工审批", "status": "in_progress"},
                ],
            }

            async with env.sessions.begin() as db:
                with tenant_scope(1):
                    sess_row = await db.get(AgentSession, session_id)
                    assert sess_row is not None
                    thread_id = sess_row.thread_id
                    sess_row.task_ledger_json = {
                        "version": 1,
                        "active_task_id": task_a_id,
                        "tasks": {
                            task_a_id: {
                                "task_id": task_a_id,
                                "objective": procurement_task_list["objective"],
                                "task_status": "in_progress",
                                "revision": 3,
                                "items": deepcopy(procurement_task_list["items"]),
                            }
                        },
                    }
                    # 4K 窗口模型供 #45 阶段复用
                    db.add(
                        ModelCatalog(
                            id=4801,
                            tenant_id=1,
                            provider_id=1,
                            external_id="proc-win-4096",
                            display_name="采购4K窗口模型",
                            capability_overrides={ModelCapability.TEXT.value: True, ModelCapability.TOOLS.value: True},
                            context_window=4096,
                            max_output_tokens=512,
                            creator_id=1,
                            published_version=1,
                            status=1,
                            is_deleted=0,
                        )
                    )
                    db.add(
                        ResourceGrant(
                            tenant_id=1,
                            resource_type=ResourceType.MODEL.value,
                            resource_id=4801,
                            grantee_type=GranteeType.TENANT.value,
                            grantee_id="1",
                            access_level=GrantAccessLevel.USE.value,
                            policy_payload={},
                            granted_by_user_id=1,
                            version=1,
                            status=1,
                            is_deleted=0,
                        )
                    )

                    # 为采购主流程创建专属 ERP 审批 Agent(id=4810)，保持默认 Agent(id=1) 干净供后续空闲唤醒与幂等矩阵会话使用
                    db.add(
                        AgentConfig(
                            id=4810,
                            tenant_id=1,
                            owner_id=1,
                            name="采购ERP治理专员",
                            default_model_id=1,
                            system_prompt="你是企业采购治理助手。",
                            status=1,
                            is_deleted=0,
                        )
                    )
                    await db.flush()

                    root_run = await create_run(
                        db,
                        1,
                        agent_id=4810,
                        agent_config_version=1,
                        agent_temperature=Decimal("0.3"),
                        agent_system_prompt="你是企业采购治理助手。",
                        agent_max_output_tokens=512,
                        model_id=1,
                        session_id=session_id,
                        thread_id=thread_id,
                        workspace_mode=AgentWorkspaceMode.SHARED.value,
                        input_text="执行华东区年度精密传感器与冷链框架采购招标全流程治理",
                        run_settings=bwrap_settings.run,
                    )
                    root_claimed = await claim_run(db, root_run.id, worker_id="w-proc-1")
                    root_attempt = attempt_from_run(root_claimed)
                    root_run_id = root_claimed.id
                    root_claimed.task_list = deepcopy(procurement_task_list)

                    # 模拟 12 个已提交模型步（穿插 6 轮上下文压缩 summary + 4 笔子代理 subagent 调用）
                    committed_steps = 12
                    primary_calls_expected = 0
                    summary_calls_expected = 0
                    subagent_calls_expected = 0
                    expected_settled_tokens = 0
                    seq_no = 0
                    op_second_seq: str | None = None

                    for step_idx in range(1, committed_steps + 1):
                        seq_no += 1
                        p_op = f"model:primary:{root_run_id}:{root_attempt.token}:{seq_no}"
                        if seq_no == 2:
                            op_second_seq = p_op
                        ok, _, _ = await reserve_root_model_call(
                            db, run_id=root_run_id, op_id=p_op, calls=1, reserve_tokens=180, role=ModelCallRole.PRIMARY.value, attempt=root_attempt
                        )
                        assert ok is True
                        await settle_root_model_usage(
                            db, run_id=root_run_id, op_id=p_op, model_calls=1, total_tokens=120, role=ModelCallRole.PRIMARY.value, attempt=root_attempt
                        )
                        primary_calls_expected += 1
                        expected_settled_tokens += 120

                        # 每 2 步触发一次紧窗口上下文压缩摘要（同 attempt 序号流交错 role）
                        if step_idx % 2 == 0:
                            seq_no += 1
                            s_op = f"model:compaction_summary:{root_run_id}:{root_attempt.token}:{seq_no}"
                            if seq_no == 2:
                                op_second_seq = s_op
                            ok_s, _, _ = await reserve_root_model_call(
                                db,
                                run_id=root_run_id,
                                op_id=s_op,
                                calls=1,
                                reserve_tokens=120,
                                role=ModelCallRole.COMPACTION_SUMMARY.value,
                                attempt=root_attempt,
                            )
                            assert ok_s is True
                            await settle_root_model_usage(
                                db,
                                run_id=root_run_id,
                                op_id=s_op,
                                model_calls=1,
                                total_tokens=80,
                                role=ModelCallRole.COMPACTION_SUMMARY.value,
                                attempt=root_attempt,
                            )
                            summary_calls_expected += 1
                            expected_settled_tokens += 80

                        snap = await save_step_snapshot(
                            db,
                            thread_id=thread_id,
                            run_id=root_run_id,
                            owner_id=1,
                            node_name="procurement_step",
                            step_index=step_idx,
                            state=HarnessState(),
                            lease_token=root_attempt.token,
                            tenant_id=1,
                        )
                        root_claimed.checkpoint_id = snap.id
                        await settle_root_step(
                            db,
                            run_id=root_run_id,
                            step_op_id=f"step:{root_run_id}:{root_attempt.token}:{step_idx}",
                            steps=1,
                        )

                    # 4 笔子代理调用
                    for sub_i in range(1, 5):
                        sub_op = f"model:subagent:sub-east-{sub_i}:1:subtok{sub_i}:1"
                        ok_sub, _, _ = await reserve_root_model_call(
                            db, run_id=root_run_id, op_id=sub_op, calls=1, reserve_tokens=150, role=ModelCallRole.SUBAGENT.value
                        )
                        assert ok_sub is True
                        await settle_root_model_usage(
                            db, run_id=root_run_id, op_id=sub_op, model_calls=1, total_tokens=90, role=ModelCallRole.SUBAGENT.value
                        )
                        subagent_calls_expected += 1
                        expected_settled_tokens += 90

                    # 1 笔早期非顺序回执 + 540 笔非顺序回执挤出 512 FIFO 环缓冲，验证淘汰后 DB 审计回表精准去重
                    evicted_early_op = f"nonseq_proc_early:{uuid4().hex}"
                    await settle_root_model_usage(
                        db, run_id=root_run_id, op_id=evicted_early_op, model_calls=1, total_tokens=55, role=ModelCallRole.PRIMARY.value
                    )
                    primary_calls_expected += 1
                    expected_settled_tokens += 55

                    bulk_nonseq_count = 540
                    for idx in range(bulk_nonseq_count):
                        await settle_root_model_usage(
                            db,
                            run_id=root_run_id,
                            op_id=f"nonseq_proc_bulk:{idx}:{uuid4().hex[:6]}",
                            model_calls=1,
                            total_tokens=10,
                            role=ModelCallRole.SUBAGENT.value,
                        )
                        subagent_calls_expected += 1
                        expected_settled_tokens += 10

                    # 重放第 2 笔顺序回执（op_second_seq）与已淘汰早期回执（evicted_early_op）-> 严禁二次计费
                    assert op_second_seq is not None
                    await settle_root_model_usage(
                        db,
                        run_id=root_run_id,
                        op_id=op_second_seq,
                        model_calls=1,
                        total_tokens=999,
                        role=ModelCallRole.PRIMARY.value,
                        attempt=root_attempt,
                    )
                    await settle_root_model_usage(
                        db,
                        run_id=root_run_id,
                        op_id=evicted_early_op,
                        model_calls=1,
                        total_tokens=888,
                        role=ModelCallRole.PRIMARY.value,
                    )

                    # UNKNOWN 迟到回执核对（预留 100 -> UNKNOWN -> 迟到真实 30，退还 70）+ 保留 1 笔未结清 UNKNOWN（预留 100）供运维 Q3/Q7/Q8 核查
                    unknown_reconciled_op = f"model:primary:{root_run_id}:{root_attempt.token}:{seq_no + 1}"
                    ok_u1, _, _ = await reserve_root_model_call(
                        db, run_id=root_run_id, op_id=unknown_reconciled_op, calls=1, reserve_tokens=100, role=ModelCallRole.PRIMARY.value, attempt=root_attempt
                    )
                    assert ok_u1 is True
                    await mark_root_model_call_unknown(
                        db,
                        run_id=root_run_id,
                        op_id=unknown_reconciled_op,
                        calls=1,
                        estimated_tokens=100,
                        role=ModelCallRole.PRIMARY.value,
                        attempt=root_attempt,
                    )

                    unknown_open_op = "model:subagent:sub-late-quote:1:toku2:1"
                    ok_u2, _, _ = await reserve_root_model_call(
                        db, run_id=root_run_id, op_id=unknown_open_op, calls=1, reserve_tokens=100, role=ModelCallRole.SUBAGENT.value
                    )
                    assert ok_u2 is True
                    await mark_root_model_call_unknown(
                        db, run_id=root_run_id, op_id=unknown_open_op, calls=1, estimated_tokens=100, role=ModelCallRole.SUBAGENT.value
                    )

                    tracker_before_reconcile = await load_root_budget_tracker(db, run_id=root_run_id)
                    assert tracker_before_reconcile is not None
                    assert tracker_before_reconcile.unknown_model_calls == 2
                    assert tracker_before_reconcile.unknown_model_tokens == 200
                    rem_before_reconcile = tracker_before_reconcile.remaining_tokens
                    assert rem_before_reconcile is not None

                    # 迟到真实回执送达：实际仅消耗 30 Token -> 精确退还 70 Token 预算
                    await settle_root_model_usage(
                        db,
                        run_id=root_run_id,
                        op_id=unknown_reconciled_op,
                        model_calls=1,
                        total_tokens=30,
                        role=ModelCallRole.PRIMARY.value,
                        attempt=root_attempt,
                    )
                    primary_calls_expected += 1
                    expected_settled_tokens += 30

                    # 重复投递同一迟到回执 -> 零额外计费
                    await settle_root_model_usage(
                        db,
                        run_id=root_run_id,
                        op_id=unknown_reconciled_op,
                        model_calls=1,
                        total_tokens=30,
                        role=ModelCallRole.PRIMARY.value,
                        attempt=root_attempt,
                    )

            async with env.sessions() as db:
                with tenant_scope(1):
                    tracker_s1 = await load_root_budget_tracker(db, run_id=root_run_id)
                    assert tracker_s1 is not None
                    assert tracker_s1.evicted_settled_ops_count > 0
                    assert tracker_s1.settled_steps == committed_steps
                    assert tracker_s1.settled_model_calls_by_role[ModelCallRole.PRIMARY.value] == primary_calls_expected
                    assert tracker_s1.settled_model_calls_by_role[ModelCallRole.COMPACTION_SUMMARY.value] == summary_calls_expected
                    assert tracker_s1.settled_model_calls_by_role[ModelCallRole.SUBAGENT.value] == subagent_calls_expected
                    assert tracker_s1.settled_total_tokens == expected_settled_tokens
                    assert tracker_s1.unknown_model_calls == 1
                    assert tracker_s1.unknown_model_tokens == 100
                    assert tracker_s1.remaining_tokens == rem_before_reconcile + 70
                    assert len(json.dumps(tracker_s1.to_dict(), ensure_ascii=False).encode("utf-8")) < _MAX_BUDGET_LEDGER_BYTES

            # ------------------------------------------------------------------
            # 阶段 2（交接点 ①）：长审批等待（模拟跨日）释放并发槽 -> 期间收紧策略并撤销 MCP 授权 ->
            # 恢复重验身份、策略及 ApprovedActionEvidence
            # ------------------------------------------------------------------
            async with env.sessions.begin() as db:
                with tenant_scope(1):
                    # 外部 ERP MCP 连接归属租户采购管理员(user 2)，通过 ResourceGrant 授权给执行主体(user 1)
                    mcp_cfg = {
                        "transport": McpTransport.STREAMABLE_HTTP.value,
                        "url": "https://erp.supplier.internal/mcp",
                        "auth_type": McpAuthType.NONE.value,
                        "headers": {},
                    }
                    mcp_conn = McpConnection(
                        id=4810,
                        tenant_id=1,
                        owner_id=2,
                        name="supplier-erp-gateway",
                        version=1,
                        config=mcp_cfg,
                        encrypted_credentials=None,
                        enabled=True,
                        share_credentials=True,
                        approval_mode=ToolApprovalMode.CONTROLLED_WRITE.value,
                        published_version=1,
                        published_snapshot={"version": 1, "config": mcp_cfg, "approval_mode": ToolApprovalMode.CONTROLLED_WRITE.value},
                        status=1,
                        is_deleted=0,
                    )
                    db.add(mcp_conn)
                    await db.flush()
                    db.add(
                        McpConnectionTool(
                            tenant_id=1,
                            connection_id=mcp_conn.id,
                            remote_name="submit_purchase_order",
                            description="向外部 ERP 提交不可逆采购订单",
                            input_schema={"type": "object", "properties": {"po_no": {"type": "string"}}},
                            annotations={"readOnlyHint": False},
                            effect=ToolEffect.WRITE.value,
                            enabled=True,
                            status=1,
                            is_deleted=0,
                        )
                    )
                    mcp_grant = ResourceGrant(
                        tenant_id=1,
                        resource_type=ResourceType.MCP_CONNECTION.value,
                        resource_id=mcp_conn.id,
                        grantee_type=GranteeType.USER.value,
                        grantee_id="1",
                        access_level=GrantAccessLevel.USE.value,
                        policy_payload={"max_po_amount": 500000},
                        granted_by_user_id=2,
                        version=1,
                        status=1,
                        is_deleted=0,
                    )
                    db.add(mcp_grant)
                    await db.flush()
                    mcp_grant_id = mcp_grant.id
                    db.add(
                        AgentMcpConnection(
                            tenant_id=1,
                            agent_id=4810,
                            connection_id=mcp_conn.id,
                            selection_mode=McpSelectionMode.ALL.value,
                            allowed_tool_names=[],
                            approval_mode=ToolApprovalMode.INHERIT.value,
                            status=1,
                            is_deleted=0,
                        )
                    )
                    await db.flush()
                    await snapshot_run_mcp_tools(db, root_run_id, agent_id=4810, actor_id=1)

                    root_for_intr = await db.get(AgentRun, root_run_id)
                    assert root_for_intr is not None
                    src = McpToolSource()
                    mcp_specs = await src.specs(
                        db,
                        root_for_intr,
                        context=ToolSourceContext(sessions=env.sessions, model=None, settings=bwrap_settings),
                    )
                    assert mcp_specs, "应解析出外部 ERP MCP 工具"
                    po_spec = mcp_specs[0]
                    initial_facts = await resolve_run_policy_facts(db, root_for_intr, settings=bwrap_settings, skip_agent_access=True)

                    po_args = {"po_no": "PO-2026-EAST-001"}
                    _, po_args_digest, _ = canonicalize_tool_arguments(po_args)
                    # 模拟审批中断产生于 26 小时前（跨日等待）
                    issued_at = shanghai_now() - timedelta(hours=26)
                    po_binding = build_action_binding_payload(
                        spec=po_spec,
                        principal=initial_facts.principal,
                        args=po_args,
                        ttl_seconds=3600,
                        now=issued_at,
                    )
                    # 先记录 1 笔不可逆外部询价邮件动作处于 UNKNOWN（作为运维 Q3/Q6 证据），随后持久化审批中断并释放租约槽位
                    [unknown_email_act] = await prepare_planned_tool_actions(
                        db,
                        tenant_id=1,
                        run_id=root_run_id,
                        committed_step_id=root_for_intr.checkpoint_id or "cp-email",
                        items=[
                            PlannedToolActionInput(
                                step_seq=0,
                                tool_call_id="call-ext-rfq-email-unknown",
                                tool_name="send_supplier_rfq_email",
                                tool_version="v1",
                                args_digest=canonicalize_tool_arguments({"rfq": "RFQ-EAST-2026"})[1],
                                effect=ToolEffect.WRITE.value,
                                recovery="irreversible",
                            )
                        ],
                    )
                    await acquire_action_dispatch(db, unknown_email_act.id, attempt=root_attempt)
                    await complete_action_dispatch(
                        db,
                        unknown_email_act.id,
                        attempt=root_attempt,
                        outcome=ToolActionState.UNKNOWN,
                        failure_disposition=ToolFailureDisposition.UNCERTAIN,
                    )

                    approval_intr = await persist_interrupt(
                        db,
                        root_for_intr.id,
                        root_attempt,
                        root_for_intr.checkpoint_id or "cp-po-1",
                        InterruptKind.TOOL_APPROVAL,
                        {
                            "actions": [
                                {
                                    "call_id": "call-po-approval-1",
                                    "name": po_spec.name,
                                    "binding": po_binding,
                                }
                            ]
                        },
                        expires_at=(issued_at + timedelta(hours=1)).replace(tzinfo=None),
                    )
                    approval_intr_id = approval_intr.id

                    # 进入等待审批态并释放执行租约槽位
                    root_for_intr.state = RunState.INTERRUPTED
                    root_for_intr.lease_token = None
                    root_for_intr.lease_expires_at = None
                    root_for_intr.worker_id = None

                    # 等待期间排入另一笔普通运行，验证单槽队列可执行其他任务（证明中断已释放并发槽）
                    slot_probe_run = await create_run(
                        db,
                        2,
                        agent_id=2,
                        agent_config_version=1,
                        agent_system_prompt="",
                        agent_max_output_tokens=128,
                        model_id=1,
                        input_text="审批等待期间并发槽复用探针",
                    )
                    slot_probe_id = slot_probe_run.id

            queue_slot_check = DatabaseRunQueue(env.sessions, max_parallel_subagents=2)
            claimed_while_waiting = await queue_slot_check.claim_batch(
                1,
                include_approved=True,
                worker_id="w-slot-probe",
            )
            assert len(claimed_while_waiting) == 1 and claimed_while_waiting[0].run.id == slot_probe_id
            async with env.sessions.begin() as db:
                with tenant_scope(1):
                    probe_row = await db.get(AgentRun, slot_probe_id)
                    assert probe_row is not None
                    await complete_run(db, slot_probe_id, attempt_from_run(probe_row), final_text="槽位复用成功")

            # 跨日等待期间 Step 2a：先动态收紧租户策略并重新认领，验证跨日过期 + 策略漂移导致 ApprovedActionEvidence 被拒
            async with env.sessions.begin() as db:
                with tenant_scope(1):
                    tenant_row = await db.get(Tenant, 1)
                    assert tenant_row is not None
                    tenant_row.governance_policy = {
                        "policy_version": "v2-tightened-cross-day",
                        "sandbox_network_enabled": False,
                        "sandbox_max_cpu_cores": 2.0,
                        "sandbox_max_memory_mb": 2048,
                    }
                    root_reclaimed = await claim_run(db, root_run_id, worker_id="w-proc-resume-1")
                    resume_attempt = attempt_from_run(root_reclaimed)
                    refreshed_facts = await resolve_run_policy_facts(db, root_reclaimed, settings=bwrap_settings, skip_agent_access=True)

            expired_ev = ApprovedActionEvidence.from_binding_dict(approval_intr_id, "call-po-approval-1", po_binding)
            assert expired_ev is not None
            assert (
                verify_action_approval_evidence(
                    expired_ev,
                    spec=po_spec,
                    principal=refreshed_facts.principal,
                    args_digest=po_args_digest,
                )
                is False
            )

            with tenant_scope(1):
                with pytest.raises(PermissionError, match="审批绑定校验失败"):
                    await run_governed_tool_call(
                        sessions=env.sessions,
                        run_id=root_run_id,
                        owner_id=1,
                        lease_token=resume_attempt.token,
                        settings=bwrap_settings,
                        call=ToolCallPart(tool_name=po_spec.name, args=po_args, tool_call_id="call-po-approval-1"),
                        args=po_args,
                        handler=lambda _a: asyncio.sleep(0, result="must-not-run"),
                        spec=po_spec,
                        active_skill_allowed=None,
                        managed_tool_names=frozenset({po_spec.name}),
                        session_allowed_names=frozenset(),
                        approved_call_ids={"call-po-approval-1"},
                        approved_evidence={"call-po-approval-1": expired_ev},
                        tool_call_semaphore=asyncio.Semaphore(2),
                        tool_timeout_seconds=30,
                        batch_size=1,
                        action_batch_size=1,
                        control_plane=False,
                    )

            # 跨日等待期间 Step 2b：随后撤销外部 MCP ResourceGrant，验证执行期实时拒绝
            async with env.sessions.begin() as db:
                with tenant_scope(1):
                    grant_row = await db.get(ResourceGrant, mcp_grant_id)
                    assert grant_row is not None
                    grant_row.is_deleted = grant_row.id

            async with env.sessions() as db:
                with tenant_scope(1):
                    root_check = await db.get(AgentRun, root_run_id)
                    assert root_check is not None
                    revoked_fact = await resolve_mcp_tool_facts(
                        db,
                        root_check,
                        po_spec,
                        facts=refreshed_facts,
                        settings=bwrap_settings,
                        tool_call_id="call-po-revoked",
                        request_call_id="call-po-revoked",
                        lease_token=resume_attempt.token,
                        session_allowed_names=frozenset(),
                        approved_call_ids=frozenset(),
                    )
                    assert revoked_fact.resource_valid is False
                    assert revoked_fact.resource_denial_reason == ToolAuthReason.RESOURCE_UNBOUND

            # 记录被拒工具动作与审计事件供运维 Q10 查证
            async with env.sessions.begin() as db:
                with tenant_scope(1):
                    root_cur = await db.get(AgentRun, root_run_id)
                    assert root_cur is not None
                    [rej_act] = await prepare_planned_tool_actions(
                        db,
                        tenant_id=1,
                        run_id=root_run_id,
                        committed_step_id=root_cur.checkpoint_id or "cp-rej",
                        items=[
                            PlannedToolActionInput(
                                step_seq=1,
                                tool_call_id="call-po-revoked",
                                tool_name=po_spec.name,
                                tool_version="v1",
                                args_digest=po_args_digest,
                                effect=ToolEffect.WRITE.value,
                                recovery=RecoveryPolicy.MANUAL.value,
                            )
                        ],
                    )
                    rej_act.state = ToolActionState.REJECTED.value
                    rej_act.result_ref = {"reason": "MCP ResourceGrant revoked & ApprovedActionEvidence expired after cross-day wait"}
                    db.add(
                        AuditEvent(
                            tenant_id=1,
                            actor_id=1,
                            action="approval_grant_revoked_rejected",
                            resource_type="run",
                            resource_id=root_run_id,
                            details={"reason": str(revoked_fact.resource_denial_reason), "policy_version": refreshed_facts.policy_version},
                        )
                    )

            # ------------------------------------------------------------------
            # 阶段 3（交接点 ②）：客户端 SSE Last-Event-ID 崩溃越界重连 ->
            # 重放展示的任务状态与已提交 AgentRunEvent 及检查点完全一致
            # ------------------------------------------------------------------
            async with env.sessions.begin() as db:
                with tenant_scope(1):
                    sse_run = await create_run(
                        db,
                        1,
                        agent_id=1,
                        agent_config_version=1,
                        agent_system_prompt="",
                        agent_max_output_tokens=256,
                        model_id=1,
                        session_id=session_id,
                        thread_id=None,
                        parent_run_id=root_run_id,
                        input_text="采购流式状态同步子任务",
                        request_key="i48-sse-reconnect-1",
                    )
                    sse_claimed = await claim_run(db, sse_run.id, worker_id="w-sse-1")
                    sse_run_id = sse_claimed.id
                    sse_attempt = attempt_from_run(sse_claimed)
                    sse_snap = await save_step_snapshot(
                        db,
                        thread_id=sse_claimed.thread_id,
                        run_id=sse_run_id,
                        owner_id=1,
                        node_name="sse_checkpoint",
                        step_index=1,
                        state=HarnessState(),
                        lease_token=sse_attempt.token,
                        tenant_id=1,
                    )
                    sse_claimed.checkpoint_id = sse_snap.id
                    await append_system_ag_ui_events(db, sse_claimed, [_ev_started(sse_run_id, sse_claimed.thread_id)])

            stream_key = run_stream_key(sse_run_id)
            for unpersisted_seq in range(2, 6):
                await publish_stream_entry(
                    stream_key,
                    {
                        "kind": "ag_ui",
                        "sequence": unpersisted_seq,
                        "prev_seq": unpersisted_seq - 1,
                        "event": _ev_text_delta("msg-crashed-proc", f"partial-{unpersisted_seq}"),
                    },
                    redis_enabled=False,
                )
            assert await buffered_tail_seq(sse_run_id, redis_enabled=False) == 5
            # 模拟 Worker 崩溃 + 内存流缓冲彻底丢失，仅剩 DB seq=1
            bus_module._LOCAL_STREAMS.pop(stream_key, None)
            assert await buffered_tail_seq(sse_run_id, redis_enabled=False) == 0

            async def _finish_sse_run() -> None:
                await asyncio.sleep(0.06)
                async with env.sessions() as db:
                    async with db.begin():
                        with tenant_scope(1):
                            await complete_run(db, sse_run_id, sse_attempt, final_text="采购比价流式节点崩溃恢复一致完成")
                    await drain_run_notifications(db, redis_enabled=False)

            sse_finisher = asyncio.create_task(_finish_sse_run())
            try:
                sse_resp = await env.client.get(
                    f"/api/v2/runs/{sse_run_id}/stream",
                    headers={**headers, "Last-Event-ID": f"{sse_run_id}:5"},
                )
            finally:
                await sse_finisher

            assert sse_resp.status_code == 200, sse_resp.text
            proto_frames = extract_protocol_frames(parse_sse_frames(sse_resp.text), sse_run_id)
            assert proto_frames and proto_frames[0][0] == 2
            assert proto_frames[-1][1]["type"] == EventType.RUN_FINISHED.value
            assert any(
                ev.get("type") == EventType.TEXT_MESSAGE_CONTENT.value and "采购比价流式节点崩溃恢复一致完成" in str(ev.get("delta", ""))
                for _, ev in proto_frames
            )
            async with env.sessions() as db:
                with tenant_scope(1):
                    persisted_max_ag_ui = await max_ag_ui_seq(db, sse_run_id)
                    sse_after = await db.get(AgentRun, sse_run_id)
                    assert sse_after is not None
                    assert sse_after.state == RunState.COMPLETED
                    assert sse_after.checkpoint_id == sse_snap.id
                    assert proto_frames[-1][0] == persisted_max_ag_ui

            # ------------------------------------------------------------------
            # 阶段 4（交接点 ③ — #42 + #43 + #44）：
            # 4a) #42 文件替换完成、回执写入前崩溃 -> 接管前滚版本仅升一次
            # 4b) #43 上传期间动态收紧配额终审拒绝并清理孤儿对象
            # 4c) #44 旧无契约/超规拦截、导出失败保护最后有效数据、正常重建校验摘要/资源参数/旧实例清理
            # ------------------------------------------------------------------
            # --- 4a (#42): WAL 前滚 ---
            async with env.sessions() as db:
                with tenant_scope(1):
                    root_ws_row = await db.get(AgentRun, root_run_id)
                    assert root_ws_row is not None
            parent_be = SandboxWorkspaceBackend(manager=bwrap_mgr, sessions=env.sessions, run=root_ws_row, settings=bwrap_settings)
            parent_ws = wrap_run_workspace(parent_be)
            await parent_ws.write_bytes("/workspace/procurement_baseline.md", b"# East China Procurement Baseline v0\n")
            base_commit = await parent_be.commit()
            parent_dir = parent_be.local_workspace_dir
            assert parent_dir is not None

            async with env.sessions.begin() as db:
                with tenant_scope(1):
                    child_wal = await create_run(
                        db,
                        1,
                        agent_id=1,
                        agent_config_version=1,
                        agent_system_prompt="",
                        agent_max_output_tokens=256,
                        model_id=1,
                        session_id=session_id,
                        thread_id=None,
                        parent_run_id=root_run_id,
                        trigger_source=RunTriggerSource.DELEGATION.value,
                        workspace_mode=AgentWorkspaceMode.ISOLATED.value,
                        input_text="华东区冷链供应商报价单核验子任务",
                    )
                    child_wal_claimed = await claim_run(db, child_wal.id, worker_id="w-child-wal")
                    child_wal_id = child_wal_claimed.id
                    child_wal_attempt = attempt_from_run(child_wal_claimed)
                    child_wal_snap = await save_step_snapshot(
                        db,
                        thread_id=child_wal_claimed.thread_id,
                        run_id=child_wal_id,
                        owner_id=1,
                        node_name="child_deliver",
                        step_index=1,
                        state=HarnessState(),
                        lease_token=child_wal_attempt.token,
                        tenant_id=1,
                    )
                    child_wal_claimed.checkpoint_id = child_wal_snap.id

            wal_deliverable_bytes = b"supplier,unit_price,lead_days\nEC-01,128.5,14\nEC-02,131.0,12\n"
            staged_wal_art = await stage_generated_artifact(
                env.sessions,
                child_wal_id,
                1,
                child_wal_attempt.token,
                "east_coldchain_quotes.csv",
                wal_deliverable_bytes,
                publish_ready=True,
                source_path="output/east_coldchain_quotes.csv",
                settings=bwrap_settings.artifact,
            )
            assert staged_wal_art is not None
            async with env.sessions.begin() as db:
                with tenant_scope(1):
                    child_wal_done = await complete_run(db, child_wal_id, child_wal_attempt, final_text="报价核验完成")
                    child_wal_cp = child_wal_done.checkpoint_id

            orig_write_meta = storage_mod._write_workspace_meta_sync

            def _crash_before_receipt(*_a: Any, **_kw: Any) -> None:
                raise OSError("crash_after_replace_before_receipt")

            monkeypatch.setattr(storage_mod, "_write_workspace_meta_sync", _crash_before_receipt)
            with pytest.raises(OSError, match="crash_after_replace_before_receipt"):
                await commit_isolated_run_deliverables_to_parent(
                    env.sessions,
                    child_wal_id,
                    manager=bwrap_mgr,
                    expected_checkpoint_id=child_wal_cp,
                    expected_parent_base_version=base_commit.version,
                    settings=bwrap_settings,
                )
            assert (parent_dir / "output" / "east_coldchain_quotes.csv").read_bytes() == wal_deliverable_bytes
            assert read_merge_journal_sync(parent_dir) is not None
            assert read_workspace_meta_sync(parent_dir)["version"] == base_commit.version

            monkeypatch.setattr(storage_mod, "_write_workspace_meta_sync", orig_write_meta)
            recovered_ok = await bwrap_mgr.verify_persistent_volume_recoverable(
                env.sessions,
                parent_be._scope,
                allow_snapshot_restore=False,
            )
            assert recovered_ok is True
            assert not (parent_dir / MERGE_JOURNAL_FILENAME).exists()
            meta_rolled = read_workspace_meta_sync(parent_dir)
            assert meta_rolled["version"] == base_commit.version + 1
            assert canonical_merge_intent_key(child_wal_id, child_wal_cp or "") in meta_rolled["applied_merge_intents"]

            # 二次重试幂等：版本绝不再升
            idempotent_merge = await commit_isolated_run_deliverables_to_parent(
                env.sessions,
                child_wal_id,
                manager=bwrap_mgr,
                expected_checkpoint_id=child_wal_cp,
                expected_parent_base_version=base_commit.version,
                settings=bwrap_settings,
            )
            assert idempotent_merge is not None and idempotent_merge.merge_status == "merged"
            assert read_workspace_meta_sync(parent_dir)["version"] == base_commit.version + 1

            # --- 4b (#43): 上传期间动态收紧配额终审拒绝并清理孤儿对象 ---
            async with env.sessions.begin() as db:
                with tenant_scope(1):
                    t_quota = await db.get(Tenant, 1)
                    assert t_quota is not None
                    t_quota.quota_policy = {
                        "artifact_max_file_bytes": 4096,
                        "artifact_max_total_bytes": 16384,
                        "artifact_max_file_count": 20,
                    }

            # 先正常完成一份用户上传（first_quote.txt）
            first_payload = b"first-procurement-attachment-ok"
            async with env.sessions() as db:
                with tenant_scope(1):
                    init1 = await init_artifact_upload(
                        db,
                        1,
                        filename="first_quote.txt",
                        content_type="text/plain",
                        byte_size=len(first_payload),
                        settings=bwrap_settings.artifact,
                    )
            put_presigned_upload(init1["upload_url"], first_payload, s3_client=fake_s3, content_type="text/plain")
            async with env.sessions() as db:
                with tenant_scope(1):
                    done1 = await complete_artifact_upload(
                        db,
                        init1["artifact_id"],
                        1,
                        settings=bwrap_settings.artifact,
                    )
                    assert done1["state"] == ArtifactState.READY

            # 再发起第二份上传：先写入预签名 S3 对象，提交前由另一事务收紧租户配额（artifact_max_file_bytes=16）
            second_payload = b"second-quote-payload-exceeds-tightened-quota-bytes"
            async with env.sessions() as db:
                with tenant_scope(1):
                    init2 = await init_artifact_upload(
                        db,
                        1,
                        filename="second_quote_rejected.txt",
                        content_type="text/plain",
                        byte_size=len(second_payload),
                        settings=bwrap_settings.artifact,
                    )
            _, staging_key_2 = parse_presigned_s3_url(init2["upload_url"])
            put_presigned_upload(init2["upload_url"], second_payload, s3_client=fake_s3, content_type="text/plain")
            s3_keys_before_reject = {
                obj["Key"]
                for obj in fake_s3.list_objects_v2(Bucket=art_settings.s3_bucket).get("Contents", [])
            }
            assert staging_key_2 in s3_keys_before_reject

            async with env.sessions.begin() as db:
                with tenant_scope(1):
                    t_tight = await db.get(Tenant, 1)
                    assert t_tight is not None
                    t_tight.quota_policy = {
                        "artifact_max_file_bytes": 16,
                        "artifact_max_total_bytes": 64,
                        "artifact_max_file_count": 2,
                    }

            with pytest.raises(CustomException) as exc_quota:
                async with env.sessions() as db:
                    with tenant_scope(1):
                        await complete_artifact_upload(
                            db,
                            init2["artifact_id"],
                            1,
                            settings=bwrap_settings.artifact,
                        )
            assert exc_quota.value.status_code in (409, 413, 422)
            assert "配额上限" in exc_quota.value.detail

            # 验证孤儿对象已清理、first_quote.txt 完好，并记录配额拒绝审计
            s3_keys_after_reject = {
                obj["Key"]
                for obj in fake_s3.list_objects_v2(Bucket=art_settings.s3_bucket).get("Contents", [])
            }
            assert staging_key_2 not in s3_keys_after_reject, "被拒上传的 staging 孤儿对象必须被立即清理"
            assert len(s3_keys_after_reject) == len(s3_keys_before_reject) - 1, "终审拒绝后不应残留任何新增 formal 孤儿对象"
            async with env.sessions.begin() as db:
                with tenant_scope(1):
                    art1_row = await db.get(Artifact, done1["id"])
                    assert art1_row is not None and art1_row.state == ArtifactState.READY
                    db.add(
                        AuditEvent(
                            tenant_id=1,
                            actor_id=1,
                            action="artifact_quota_tightened_rejected",
                            resource_type="run",
                            resource_id=root_run_id,
                            details={"rejected_filename": "second_quote_rejected.txt", "max_file_bytes": 16},
                        )
                    )
                    # 恢复足够配额供后续 #45 溢出产物使用（同时保留 governance_policy 的 2C/2048M 沙箱上限）
                    t_unblock = await db.get(Tenant, 1)
                    assert t_unblock is not None
                    t_unblock.quota_policy = {
                        "artifact_max_file_bytes": 5 * 1024 * 1024,
                        "artifact_max_total_bytes": 50 * 1024 * 1024,
                        "artifact_max_file_count": 200,
                    }

            # --- 4c (#44): 旧无契约/超规实例重建导出失败保护最后有效数据 -> 正常安全重建校验摘要、实际资源参数与旧实例清理 ---
            remote_be = _MockSafeRebuildBackend()
            tight_remote_settings = AppSettings(
                artifact=art_settings,
                code_sandbox=CodeSandboxSettings(
                    backend="opensandbox",
                    service_url="http://127.0.0.1:18090",
                    cpus=2.0,
                    memory_mib=2048,
                    heavy_cpus=2.0,
                    heavy_memory_mib=2048,
                    enable_network_deny_policy=True,
                ),
            )
            remote_mgr = SandboxSessionManager(backend=remote_be, settings=tight_remote_settings, owns_backend=False)
            try:
                async with env.sessions.begin() as db:
                    with tenant_scope(1):
                        rebuild_sess = AgentSession(
                            id="sess-proc-rebuild-44",
                            owner_id=1,
                            agent_id=1,
                            thread_id="th-proc-rebuild-44",
                            title="采购远端沙箱安全重建",
                        )
                        db.add(rebuild_sess)
                        await db.flush()
                        rebuild_run = await create_run(
                            db,
                            1,
                            agent_id=1,
                            agent_config_version=1,
                            agent_temperature=Decimal("0.3"),
                            agent_system_prompt="",
                            agent_max_output_tokens=256,
                            model_id=1,
                            session_id=rebuild_sess.id,
                            thread_id=rebuild_sess.thread_id,
                            workspace_mode=AgentWorkspaceMode.SHARED.value,
                            agent_builtin_capabilities=[BuiltinCapability.CODE_EXECUTION.value],
                            input_text="采购大报价单分析沙箱重建",
                        )
                        rebuild_claimed = await claim_run(db, rebuild_run.id, worker_id="w-rebuild-44")
                        rebuild_scope = resolve_sandbox_scope(rebuild_claimed)
                        # 种入历史无契约 + 超规 4C/4096MiB 活跃租约（带唯一最后有效数据）
                        legacy_files = {
                            "output/final_bid_matrix.csv": b"vendor,score\nEAST-A,96.4\nSOUTH-B,93.1\n",
                            "notes/compliance.txt": b"ISO9001 verified",
                        }
                        legacy_inst = remote_be.register_legacy_instance(
                            "legacy-4c-4096m-01",
                            cpus=4.0,
                            memory_mib=4096,
                            network_deny=False,
                            expose_runtime_specs=False,
                            initial_files=legacy_files,
                            fail_export=True,
                        )
                        db.add(
                            SandboxLease(
                                tenant_id=1,
                                scope_key=rebuild_scope.scope_key,
                                owner_id=1,
                                session_id=rebuild_sess.id,
                                provider="opensandbox",
                                sandbox_id=legacy_inst.instance_id,
                                state=SandboxLeaseState.ACTIVE,
                                provisioned_contract_json=None,
                            )
                        )

                # 先因导出失败安全中止：绝不销毁旧实例、不创建空新实例、保护最后有效数据
                with pytest.raises(WorkspaceUnrecoverableError, match="已保留原实例"):
                    await remote_mgr.acquire_for_run(env.sessions, rebuild_claimed, tight_remote_settings, hydrate=False)
                assert legacy_inst.destroyed is False
                assert legacy_inst.destroy_calls == 0
                assert len(remote_be.provisioned) == 0
                assert legacy_inst.storage.files == legacy_files

                # 恢复导出能力 -> 正常安全重建：校验逐文件 SHA-256 摘要、新实例 2C/2048M/network_deny=True 及旧实例激活后清理
                legacy_inst.storage.fail_export = False
                remote_be.events.clear()
                rebuilt_handle = await remote_mgr.acquire_for_run(
                    env.sessions,
                    rebuild_claimed,
                    tight_remote_settings,
                    hydrate=False,
                )
                new_sbx_id = rebuilt_handle.compute.instance_id
                assert new_sbx_id != legacy_inst.instance_id
                assert legacy_inst.destroyed is True
                assert remote_be.instances[new_sbx_id].actual_cpus == 2.0
                assert remote_be.instances[new_sbx_id].actual_memory_mib == 2048
                assert remote_be.instances[new_sbx_id].actual_network_deny is True
                for rel_p, exp_bytes in legacy_files.items():
                    got_bytes = await rebuilt_handle.storage.read_bytes(rel_p, root="workspace")
                    assert hashlib.sha256(got_bytes).hexdigest() == hashlib.sha256(exp_bytes).hexdigest()
                # 验证顺序：export(old) < provision(new) < import(new) < verify_read(new) < destroy(old)
                idx_exp = remote_be.events.index(f"export:{legacy_inst.instance_id}")
                idx_prov = remote_be.events.index(f"provision:{new_sbx_id}")
                idx_imp = remote_be.events.index(f"import:{new_sbx_id}")
                idx_dest = remote_be.events.index(f"destroy:{legacy_inst.instance_id}")
                assert idx_exp < idx_prov < idx_imp < idx_dest
                async with env.sessions() as db:
                    with tenant_scope(1):
                        lease_rebuilt = await db.scalar(
                            select(SandboxLease).where(SandboxLease.scope_key == rebuild_scope.scope_key)
                        )
                        assert lease_rebuilt is not None
                        assert lease_rebuilt.sandbox_id == new_sbx_id
                        assert lease_rebuilt.provisioned_contract_json is not None
                        assert lease_rebuilt.provisioned_contract_json["cpus"] == 2.0
                        assert lease_rebuilt.provisioned_contract_json["memory_mib"] == 2048
                        assert lease_rebuilt.provisioned_contract_json["network_deny"] is True
            finally:
                await remote_mgr.aclose()

            # ------------------------------------------------------------------
            # 阶段 5（#45 + #46）：
            # 5a) #45：4096/512 窗口下 4100 汉字 first + 短消息 second 走运行中直投 & 空闲唤醒
            # 5b) #46：取消 Task A -> 开启独立目标 B（零继承）-> 明确续办 A 的 HTTP Idempotency-Key 冲突矩阵
            # ------------------------------------------------------------------
            oversized_4100 = "华东采购主干线核对前缀-" + ("精密传感器批次良率与冷链仓配核验记录" * 260) + "-尾部校验4100"
            assert len(oversized_4100) >= 4100

            # --- 5a-1: 运行中直投（4096 窗口 / 512 输出预留）---
            async with env.sessions.begin() as db:
                with tenant_scope(1):
                    direct_sess = AgentSession(
                        id="sess-i48-inbox-direct",
                        owner_id=1,
                        agent_id=1,
                        thread_id="th-i48-inbox-direct",
                        model_id=4801,
                        title="采购收件箱运行中直投",
                    )
                    db.add(direct_sess)
                    await db.flush()
                    now_ib = shanghai_now(naive=True)
                    d_ev1 = await enqueue_session_inbox_event(
                        db,
                        session_id=direct_sess.id,
                        thread_id=direct_sess.thread_id,
                        owner_id=1,
                        source_kind=INBOX_SOURCE_SUBAGENT_TERMINAL,
                        source_run_id=child_wal_id,
                        payload={"name": "超大供应商明细", "state": "completed", "answer": oversized_4100},
                        coalesce_seconds=0.0,
                        now=now_ib,
                    )
                    d_ev2 = await enqueue_session_inbox_event(
                        db,
                        session_id=direct_sess.id,
                        thread_id=direct_sess.thread_id,
                        owner_id=1,
                        source_kind=INBOX_SOURCE_EXTERNAL_SIGNAL,
                        source_run_id="sig-short-direct",
                        payload={"name": "短通知", "summary": "second短消息：华东仓配确认放行"},
                        coalesce_seconds=0.0,
                        now=now_ib + timedelta(milliseconds=50),
                    )
                    assert d_ev1 is not None and d_ev2 is not None
                    d_ev1.create_time = now_ib
                    d_ev2.create_time = now_ib + timedelta(milliseconds=50)
                    d_ev1_id, d_ev2_id = d_ev1.id, d_ev2.id

                    # 先运行一次首步崩溃的运行，确保步骤未提交前绝不误消费收件箱水位
                    crash_direct_run = await create_run(
                        db,
                        1,
                        agent_id=1,
                        agent_config_version=1,
                        agent_temperature=Decimal("0.3"),
                        agent_system_prompt="你是简洁的采购助手。",
                        agent_max_output_tokens=512,
                        model_id=4801,
                        session_id=direct_sess.id,
                        thread_id=direct_sess.thread_id,
                        input_text="首步崩溃前不得消费收件箱",
                    )
                    crash_direct_run_id = crash_direct_run.id

            class _CrashBeforeStepModel(ScriptedChatModel):
                def request_stream(self, messages: Any, model_settings: Any, model_request_parameters: Any, run_context: Any = None) -> Any:
                    raise RuntimeError("boom_before_step_commit_i48")

            crashed_direct = await execute_text_run(
                env.sessions,
                crash_direct_run_id,
                _CrashBeforeStepModel([]),
                settings=AppSettings(artifact=art_settings, run=RunRuntimeSettings()),
            )
            assert crashed_direct.state == RunState.FAILED
            async with env.sessions() as db:
                with tenant_scope(1):
                    d1_pre = await db.get(SessionInboxEvent, d_ev1_id)
                    d2_pre = await db.get(SessionInboxEvent, d_ev2_id)
                    assert d1_pre is not None and d1_pre.state == INBOX_STATE_PENDING
                    assert d2_pre is not None and d2_pre.state == INBOX_STATE_PENDING

            async with env.sessions.begin() as db:
                with tenant_scope(1):
                    direct_run = await create_run(
                        db,
                        1,
                        agent_id=1,
                        agent_config_version=1,
                        agent_temperature=Decimal("0.3"),
                        agent_system_prompt="你是简洁的采购助手。",
                        agent_max_output_tokens=512,
                        model_id=4801,
                        session_id=direct_sess.id,
                        thread_id=direct_sess.thread_id,
                        input_text="按顺序处理采购收件箱直投消息",
                    )
                    direct_run_id = direct_run.id

            direct_model = ScriptedChatModel(responses=[ai_text("直投已按 FIFO 处理完成。")])
            direct_done = await execute_text_run(
                env.sessions,
                direct_run_id,
                direct_model,
                settings=AppSettings(artifact=art_settings, run=RunRuntimeSettings()),
            )
            assert direct_done.state == RunState.COMPLETED
            direct_prompt_text = extract_all_text(direct_model.seen_messages[0])
            async with env.sessions() as db:
                with tenant_scope(1):
                    d1_row = await db.get(SessionInboxEvent, d_ev1_id)
                    d2_row = await db.get(SessionInboxEvent, d_ev2_id)
                    dr_row = await db.get(AgentRun, direct_run_id)
                    assert d1_row is not None and d2_row is not None and dr_row is not None
                    assert d1_row.state == INBOX_STATE_CONSUMED and d2_row.state == INBOX_STATE_CONSUMED
                    assert d1_row.overflow_artifact_id is not None
                    owned_d = await get_owned_artifact(db, d1_row.overflow_artifact_id, 1, check_run=True)
                    readable_d = await find_readable_session_file(db, dr_row, 1, d1_row.overflow_artifact_id)
                    assert owned_d.state == ArtifactState.READY and readable_d is not None
                    blob_d = (
                        await read_blob(str(owned_d.storage_key), max_bytes=2 * 1024 * 1024, settings=art_settings)
                    ).decode("utf-8")
                    assert "华东采购主干线核对前缀-" in blob_d and "-尾部校验4100" in blob_d
                    p1 = direct_prompt_text.find(d1_row.overflow_artifact_id)
                    p2 = direct_prompt_text.find("second短消息：华东仓配确认放行")
                    assert 0 <= p1 < p2, "运行中直投必须严格保持 [first_ref, second] FIFO 顺序"

            # --- 5a-2: 空闲唤醒（4096 窗口 / 512 输出预留）---
            async with env.sessions.begin() as db:
                with tenant_scope(1):
                    idle_sess = AgentSession(
                        id="sess-i48-inbox-idle",
                        owner_id=1,
                        agent_id=1,
                        thread_id="th-i48-inbox-idle",
                        model_id=4801,
                        title="采购收件箱空闲唤醒",
                    )
                    db.add(idle_sess)
                    await db.flush()
                    # 先种入一条已完成主运行使模型配置（4096/512）可被空闲唤醒继承
                    seed_main = await create_run(
                        db,
                        1,
                        agent_id=1,
                        agent_config_version=1,
                        agent_temperature=Decimal("0.3"),
                        agent_system_prompt="你是简洁的采购助手。",
                        agent_max_output_tokens=512,
                        model_id=4801,
                        session_id=idle_sess.id,
                        thread_id=idle_sess.thread_id,
                        input_text="初始化空闲会话上下文",
                    )
                    seed_claimed = await claim_run(db, seed_main.id, worker_id="w-idle-seed")
                    await complete_run(db, seed_claimed.id, attempt_from_run(seed_claimed), final_text="初始化完成")

                    now_idle = shanghai_now(naive=True)
                    i_ev1 = await enqueue_session_inbox_event(
                        db,
                        session_id=idle_sess.id,
                        thread_id=idle_sess.thread_id,
                        owner_id=1,
                        source_kind=INBOX_SOURCE_SUBAGENT_TERMINAL,
                        source_run_id=child_wal_id,
                        payload={"name": "空闲唤醒超大首条", "state": "completed", "answer": oversized_4100},
                        coalesce_seconds=0.0,
                        now=now_idle,
                    )
                    i_ev2 = await enqueue_session_inbox_event(
                        db,
                        session_id=idle_sess.id,
                        thread_id=idle_sess.thread_id,
                        owner_id=1,
                        source_kind=INBOX_SOURCE_EXTERNAL_SIGNAL,
                        source_run_id="sig-short-idle",
                        payload={"name": "空闲唤醒短消息", "summary": "second空闲通知：风控复核通过"},
                        coalesce_seconds=0.0,
                        now=now_idle + timedelta(milliseconds=50),
                    )
                    assert i_ev1 is not None and i_ev2 is not None
                    i_ev1.create_time = now_idle
                    i_ev2.create_time = now_idle + timedelta(milliseconds=50)
                    i_ev1_id, i_ev2_id = i_ev1.id, i_ev2.id

            idle_batch = await claim_due_session_inbox_batch(
                "w-idle-wakeup",
                sessions=env.sessions,
                now=now_idle + timedelta(seconds=1),
                include_not_due=True,
            )
            assert idle_batch is not None and idle_batch.session_id == "sess-i48-inbox-idle"
            wakeup_run = await execute_session_inbox_wakeup(
                idle_batch,
                "w-idle-wakeup",
                sessions=env.sessions,
                artifact_settings=art_settings,
            )
            assert wakeup_run is not None
            idle_model = ScriptedChatModel(responses=[ai_text("空闲唤醒已按 FIFO 完成。")])
            wakeup_done = await execute_text_run(
                env.sessions,
                wakeup_run.id,
                idle_model,
                settings=AppSettings(artifact=art_settings, run=RunRuntimeSettings()),
            )
            assert wakeup_done.state == RunState.COMPLETED
            idle_prompt_text = extract_all_text(idle_model.seen_messages[0])
            async with env.sessions() as db:
                with tenant_scope(1):
                    i1_row = await db.get(SessionInboxEvent, i_ev1_id)
                    i2_row = await db.get(SessionInboxEvent, i_ev2_id)
                    wr_row = await db.get(AgentRun, wakeup_run.id)
                    assert i1_row is not None and i2_row is not None and wr_row is not None
                    assert i1_row.state == INBOX_STATE_CONSUMED and i2_row.state == INBOX_STATE_CONSUMED
                    assert i1_row.overflow_artifact_id is not None
                    owned_i = await get_owned_artifact(db, i1_row.overflow_artifact_id, 1, check_run=True)
                    readable_i = await find_readable_session_file(db, wr_row, 1, i1_row.overflow_artifact_id)
                    assert owned_i.state == ArtifactState.READY and readable_i is not None
                    ip1 = idle_prompt_text.find(i1_row.overflow_artifact_id)
                    ip2 = idle_prompt_text.find("second空闲通知：风控复核通过")
                    assert 0 <= ip1 < ip2, "空闲唤醒必须严格保持 [first_ref, second] FIFO 顺序"

            # --- 5b (#46): 取消任务 A -> 开启独立目标 B（零继承）-> 明确续办 A 的 HTTP Idempotency-Key 冲突矩阵 ---
            idem_sess_resp = await env.client.post("/api/v2/sessions", headers=headers, json={"title": "采购目标切换与幂等矩阵"})
            assert idem_sess_resp.status_code == 201
            idem_sess_id = idem_sess_resp.json()["id"]

            # 1) 启动任务 A 并取消
            r_task_a = await env.client.post(
                f"/api/v2/sessions/{idem_sess_id}/runs",
                headers={**headers, "Idempotency-Key": "proc-idem-a"},
                json={"input_text": "推进华东采购招标任务A"},
            )
            assert r_task_a.status_code == 201
            run_a_http_id = r_task_a.json()["id"]
            async with env.sessions.begin() as db:
                with tenant_scope(1):
                    s_idem = await db.get(AgentSession, idem_sess_id)
                    assert s_idem is not None
                    s_idem.task_ledger_json = {
                        "version": 1,
                        "active_task_id": "proc-task-A",
                        "tasks": {
                            "proc-task-A": {
                                "task_id": "proc-task-A",
                                "objective": "华东采购招标任务A",
                                "task_status": "in_progress",
                                "revision": 2,
                                "items": [{"id": "a1", "title": "华东比价", "status": "in_progress"}],
                            }
                        },
                    }
                    r_a_row = await db.get(AgentRun, run_a_http_id)
                    assert r_a_row is not None
                    r_a_row.task_list = deepcopy(s_idem.task_ledger_json["tasks"]["proc-task-A"])
                    await cancel_session_supervision_tree(db, s_idem, actor_id=1)

            # 2) 开启独立目标 B（start_new_task=true），验证零继承 A 计划
            r_task_b = await env.client.post(
                f"/api/v2/sessions/{idem_sess_id}/runs",
                headers={**headers, "Idempotency-Key": "proc-idem-b-new"},
                json={"input_text": "开启独立法务合同审阅任务B", "start_new_task": True},
            )
            assert r_task_b.status_code == 201
            run_b_http_id = r_task_b.json()["id"]
            fin_b = await execute_text_run(env.sessions, run_b_http_id, ScriptedChatModel([ai_text("合同审阅B完成")]))
            assert fin_b.state == RunState.COMPLETED
            async with env.sessions.begin() as db:
                with tenant_scope(1):
                    rb_row = await db.get(AgentRun, run_b_http_id)
                    assert rb_row is not None
                    # 任务 B 获得全新独立 task_id，绝不继承任务 A 的 task_id / objective / items
                    assert isinstance(rb_row.task_list, dict)
                    assert rb_row.task_list.get("task_id") and rb_row.task_list.get("task_id") != "proc-task-A"
                    assert "华东比价" not in json.dumps(rb_row.task_list, ensure_ascii=False)
                    assert not rb_row.task_list.get("items")
                    s_after_b = await db.get(AgentSession, idem_sess_id)
                    assert s_after_b is not None and isinstance(s_after_b.task_ledger_json, dict)
                    # 归档任务 B 以验证 resume_task_id=proc-task-A 与 proc-task-B 双向冲突矩阵
                    task_b_id = str(rb_row.task_list["task_id"])
                    ledger_copy = deepcopy(s_after_b.task_ledger_json)
                    ledger_copy.setdefault("tasks", {})[task_b_id] = {
                        "task_id": task_b_id,
                        "objective": "独立法务合同审阅任务B",
                        "task_status": "completed",
                        "revision": 1,
                        "items": [{"id": "b1", "title": "合同法务审阅", "status": "completed"}],
                    }
                    s_after_b.task_ledger_json = ledger_copy

            # 3) 明确续办 A（resume_task_id="proc-task-A"）
            r_res_a = await env.client.post(
                f"/api/v2/sessions/{idem_sess_id}/runs",
                headers={**headers, "Idempotency-Key": "proc-idem-resume-a"},
                json={"input_text": "明确续办华东采购招标任务A", "resume_task_id": "proc-task-A"},
            )
            assert r_res_a.status_code == 201
            run_res_a_id = r_res_a.json()["id"]
            fin_res_a = await execute_text_run(env.sessions, run_res_a_id, ScriptedChatModel([ai_text("续办任务A完成")]))
            assert fin_res_a.state == RunState.COMPLETED

            # 4) HTTP Idempotency-Key 全向冲突矩阵（零新建 Run、零 ledger 变更）
            async def _snap_idem() -> tuple[int, dict[str, Any] | None]:
                async with env.sessions() as db:
                    with tenant_scope(1):
                        cnt = int(
                            (await db.scalar(select(func.count(AgentRun.id)).where(AgentRun.session_id == idem_sess_id))) or 0
                        )
                        srow = await db.get(AgentSession, idem_sess_id)
                        assert srow is not None
                        return cnt, deepcopy(srow.task_ledger_json)

            conflict_cases = [
                ("proc-idem-a", {"input_text": "推进华东采购招标任务A", "start_new_task": True}),
                ("proc-idem-a", {"input_text": "推进华东采购招标任务A", "resume_task_id": "proc-task-A"}),
                ("proc-idem-b-new", {"input_text": "开启独立法务合同审阅任务B"}),
                ("proc-idem-b-new", {"input_text": "开启独立法务合同审阅任务B", "resume_task_id": "proc-task-A"}),
                ("proc-idem-resume-a", {"input_text": "明确续办华东采购招标任务A"}),
                ("proc-idem-resume-a", {"input_text": "明确续办华东采购招标任务A", "start_new_task": True}),
                ("proc-idem-resume-a", {"input_text": "明确续办华东采购招标任务A", "resume_task_id": str(task_b_id)}),
            ]
            for idem_key, bad_payload in conflict_cases:
                cnt_before, ledger_before = await _snap_idem()
                resp_c = await env.client.post(
                    f"/api/v2/sessions/{idem_sess_id}/runs",
                    headers={**headers, "Idempotency-Key": idem_key},
                    json=bad_payload,
                )
                assert resp_c.status_code == 409, f"key={idem_key} payload={bad_payload} got {resp_c.status_code}"
                assert resp_c.json()["data"]["reason"] == SessionSubmissionReason.REQUEST_CONFLICT
                cnt_after, ledger_after = await _snap_idem()
                assert cnt_after == cnt_before and ledger_after == ledger_before

            # ------------------------------------------------------------------
            # 阶段 6（#47）：持续积压期间观测多租户最长等待、滑动窗口份额与实际成功认领（非排空后），
            # 穿插审批恢复、Worker 排空与失权旧尝试写入拦截
            # ------------------------------------------------------------------
            fair_engine = create_test_sqlite_engine(tmp_path / "i48-fair-stage6.db")
            fair_sessions = async_sessionmaker(fair_engine, expire_on_commit=False)
            try:
                base_fair = shanghai_now(naive=True)
                fair_now = [base_fair]
                fair_policy = FairSchedulingPolicy(aging_step_seconds=120.0, background_min_share_interval=8)
                fair_q = DatabaseRunQueue(fair_sessions, max_parallel_subagents=4, policy=fair_policy, clock=lambda: fair_now[0])

                eligible_at_map: dict[str, datetime] = {}
                tenant_of_run: dict[str, int] = {}

                with tenant_scope(1):
                    async with fair_sessions.begin() as db:
                        for i in range(18):
                            rr = await create_run(db, owner_id=101, input_text=f"t1-burst-{i}")
                            rr.create_time = base_fair + timedelta(seconds=i)
                            eligible_at_map[rr.id] = rr.create_time
                            tenant_of_run[rr.id] = 1
                with tenant_scope(2):
                    async with fair_sessions.begin() as db:
                        p2 = await create_run(db, owner_id=200, input_text="t2-parent")
                        p2.state = RunState.INTERRUPTED
                        for i in range(6):
                            rr = await create_run(db, owner_id=201, input_text=f"t2-interactive-{i}")
                            rr.create_time = base_fair + timedelta(seconds=i)
                            eligible_at_map[rr.id] = rr.create_time
                            tenant_of_run[rr.id] = 2
                        # 穿插审批已通过待恢复任务
                        app_r = await create_run(db, owner_id=202, input_text="t2-approved-resume")
                        app_cl = await claim_run(db, app_r.id, lease_seconds=60)
                        app_cl.state = RunState.INTERRUPTED
                        app_cl.checkpoint_id = "cp-fair-app-1"
                        app_cl.lease_token = None
                        app_cl.lease_expires_at = None
                        app_cl.update_time = base_fair - timedelta(seconds=150)
                        db.add(
                            RunInterrupt(
                                id="intr-fair-app-1",
                                tenant_id=2,
                                run_id=app_cl.id,
                                owner_id=202,
                                checkpoint_id="cp-fair-app-1",
                                kind=InterruptKind.TOOL_APPROVAL,
                                state=InterruptState.RESOLVED,
                                payload={},
                                resolution={"approved": True},
                            )
                        )
                        eligible_at_map[app_cl.id] = app_cl.update_time
                        tenant_of_run[app_cl.id] = 2
                        app_resume_target_id = app_cl.id

                        for i in range(6):
                            bg = await create_run(
                                db,
                                owner_id=203,
                                parent_run_id=p2.id,
                                execution_mode=RunExecutionMode.BACKGROUND.value,
                                trigger_source=RunTriggerSource.DELEGATION.value,
                                input_text=f"t2-bg-{i}",
                            )
                            bg.create_time = base_fair + timedelta(seconds=i)
                            eligible_at_map[bg.id] = bg.create_time
                            tenant_of_run[bg.id] = 2

                # 在持续积压期间（每轮持续补注新任务确保不排空）观测滑动窗口份额与等待时长
                sustained_window_tenants: list[int] = []
                sustained_waits_by_tenant: dict[int, list[float]] = {1: [], 2: []}
                approved_resumed = False
                drained_once = False
                stale_write_blocked = False

                for tick in range(16):
                    fair_now[0] = base_fair + timedelta(seconds=tick * 20)
                    # 每轮保持双租户积压不排空
                    with tenant_scope(1):
                        async with fair_sessions.begin() as db:
                            r_add = await create_run(db, owner_id=101, input_text=f"t1-sustained-{tick}")
                            r_add.create_time = fair_now[0]
                            eligible_at_map[r_add.id] = r_add.create_time
                            tenant_of_run[r_add.id] = 1
                    with tenant_scope(2):
                        async with fair_sessions.begin() as db:
                            r_add2 = await create_run(db, owner_id=201, input_text=f"t2-sustained-{tick}")
                            r_add2.create_time = fair_now[0]
                            eligible_at_map[r_add2.id] = r_add2.create_time
                            tenant_of_run[r_add2.id] = 2

                    claimed_batch = await fair_q.claim_batch(2, include_approved=True, worker_id="w-fair-1")
                    assert claimed_batch
                    for item in claimed_batch:
                        tid = tenant_of_run[item.run.id]
                        sustained_window_tenants.append(tid)
                        wait_s = max(0.0, (fair_now[0] - eligible_at_map[item.run.id]).total_seconds())
                        sustained_waits_by_tenant[tid].append(wait_s)
                        if item.run.id == app_resume_target_id:
                            approved_resumed = True

                        # 第 4 轮模拟 Worker 优雅排空（requeue_run_for_drain）与失权旧尝试写入拦截
                        if tick == 4 and not drained_once:
                            stale_attempt = attempt_from_run(item.run)
                            async with fair_sessions.begin() as db:
                                with tenant_scope(tid):
                                    requeued = await requeue_run_for_drain(
                                        db,
                                        item.run.id,
                                        stale_attempt,
                                        checkpoint_id=item.run.checkpoint_id,
                                    )
                                    assert requeued is not None
                            drained_once = True
                            # 失权旧尝试试图结算/完成 -> 必须被 RunConflictError 围栏拦截
                            async with fair_sessions.begin() as db:
                                with tenant_scope(tid):
                                    with pytest.raises(RunConflictError):
                                        await complete_run(db, item.run.id, stale_attempt, final_text="stale-worker-write")
                            stale_write_blocked = True
                        else:
                            async with fair_sessions.begin() as db:
                                with tenant_scope(tid):
                                    await complete_run(db, item.run.id, attempt_from_run(item.run), final_text="done")

                # 在仍存在大量未排空积压时读取调度指标快照
                async with fair_sessions() as db:
                    with system_cross_tenant_scope("i48_fair_backlog_check"):
                        remaining_queued = int(
                            (await db.scalar(select(func.count(AgentRun.id)).where(AgentRun.state == RunState.QUEUED))) or 0
                        )
                assert remaining_queued >= 20, "必须在持续积压尚未排空时观测公平指标"
                fair_snap = fair_q.metrics_snapshot()
                window_counts = Counter(sustained_window_tenants[-16:])
                t1_share = window_counts[1] / max(1, sum(window_counts.values()))
                t2_share = window_counts[2] / max(1, sum(window_counts.values()))
                assert approved_resumed is True
                assert drained_once is True
                assert stale_write_blocked is True
                assert fair_snap.claimed_by_tenant.get(1, 0) > 0 and fair_snap.claimed_by_tenant.get(2, 0) > 0
                assert 0.25 <= t2_share <= 0.75, f"持续积压窗口内租户 2 份额失衡: t1={t1_share:.2f}, t2={t2_share:.2f}"
                assert max(sustained_waits_by_tenant[2]) <= 600.0
            finally:
                await fair_engine.dispose()

            # ------------------------------------------------------------------
            # 阶段 7：运维 10 问纯持久化数据库状态还原验证（零进程内存变量）
            # ------------------------------------------------------------------
            # 将 root_run 置回 INTERRUPTED 以便验证等待原因包含挂起审批 + 仍处 UNKNOWN 动作/模型调用
            async with env.sessions.begin() as db:
                with tenant_scope(1):
                    rr_ops = await db.get(AgentRun, root_run_id)
                    assert rr_ops is not None
                    rr_ops.state = RunState.INTERRUPTED
                    rr_ops.lease_token = None
                    rr_ops.worker_id = None

            async with env.sessions() as fresh_db:
                with tenant_scope(1):
                    ops = await load_run_ops_diagnostics(
                        fresh_db,
                        root_run_id,
                        include_subtree=True,
                        policy_settings=bwrap_settings,
                    )

            # ① 当前执行目标
            assert ops["current_objective"]["task_id"] == task_a_id
            assert "华东区年度精密传感器与冷链框架采购招标" in str(ops["current_objective"]["objective"])
            assert "ISO9001强制资质" in ops["current_objective"]["constraints"]

            # ② 已完成步骤
            assert ops["completed_steps"]["committed_step_count"] == committed_steps
            assert ops["completed_steps"]["last_committed_step_index"] == committed_steps
            assert ops["completed_steps"]["settled_steps"] == committed_steps
            assert len(ops["completed_steps"]["completed_task_items"]) == 2

            # ③ 仍处 UNKNOWN 的操作（工具动作 + 模型调用）
            assert any(
                a["tool_call_id"] == "call-ext-rfq-email-unknown" and a["state"] == ToolActionState.UNKNOWN.value
                for a in ops["unknown_operations"]["tool_actions"]
            )
            assert any(
                m["op_id"] == unknown_open_op and m["reserved_tokens"] == 100
                for m in ops["unknown_operations"]["model_calls"]
            )
            # 已核对的 100->30 迟到回执不再处于 UNKNOWN
            assert all(m["op_id"] != unknown_reconciled_op for m in ops["unknown_operations"]["model_calls"])

            # ④ 当前等待原因
            assert ops["waiting_reason"]["state"] == RunState.INTERRUPTED.value
            assert any(p["interrupt_id"] == approval_intr_id for p in ops["waiting_reason"]["pending_interrupts"])
            assert any(r.startswith("pending_interrupt:") for r in ops["waiting_reason"]["reasons"])

            # ⑤ 可复用 READY 成果与已合并工作区交付
            assert any(
                a["artifact_id"] == staged_wal_art.id and a["filename"] == "east_coldchain_quotes.csv"
                for a in ops["reusable_ready_artifacts"]["artifacts"]
            )
            assert any(
                m["child_run_id"] == child_wal_id and "output/east_coldchain_quotes.csv" in m["merged_paths"]
                for m in ops["reusable_ready_artifacts"]["merged_intents"]
            )

            # ⑥ 禁止重复的外部操作
            assert any(
                a["tool_name"] == "send_supplier_rfq_email"
                and a["tool_call_id"] == "call-ext-rfq-email-unknown"
                and a["state"] == ToolActionState.UNKNOWN.value
                for a in ops["non_repeatable_external_actions"]
            )

            # ⑦ 已确认实际成本与未知占用
            acct = ops["cost_and_unknown_accounting"]
            assert acct["settled_steps"] == committed_steps
            assert acct["settled_model_calls_by_role"][ModelCallRole.PRIMARY.value] == primary_calls_expected
            assert acct["settled_model_calls_by_role"][ModelCallRole.COMPACTION_SUMMARY.value] == summary_calls_expected
            assert acct["settled_model_calls_by_role"][ModelCallRole.SUBAGENT.value] == subagent_calls_expected
            assert acct["settled_total_tokens"] == expected_settled_tokens
            assert acct["unknown_model_calls"] == 1
            assert acct["unknown_model_tokens"] == 100

            # ⑧ 剩余预算
            rem = ops["remaining_budget"]
            assert rem["max_model_calls"] == 2000
            assert rem["remaining_model_calls"] == 2000 - acct["settled_model_calls"] - acct["unknown_model_calls"]
            assert rem["max_total_tokens"] == 2_000_000
            assert rem["remaining_tokens"] == 2_000_000 - acct["settled_total_tokens"] - acct["unknown_model_tokens"]

            # ⑨ 故障恢复游标位置
            cur = ops["recovery_cursors"]
            assert cur["checkpoint_id"] is not None
            assert cur["last_committed_step_index"] == committed_steps
            assert cur["last_event_seq"] >= 1
            assert cur["lease_epoch"] >= 2
            assert any(
                lease["scope_key"] == parent_be._scope.scope_key and lease["workspace_version"] == base_commit.version + 1
                for lease in cur["workspace_leases"]
            )

            # ⑩ 阻断任务的权限/配额限制
            limits = ops["blocking_policy_and_quota_limits"]
            assert any(r["tool_call_id"] == "call-po-revoked" for r in limits["rejected_tool_actions"])
            audit_actions = {ev["action"] for ev in limits["recent_policy_audit_events"]}
            assert "approval_grant_revoked_rejected" in audit_actions
            assert "artifact_quota_tightened_rejected" in audit_actions
            assert limits["live_policy_limits"] is not None
            assert str(limits["live_policy_limits"]["policy_version"]).startswith(f"run:{root_run_id}:")
            assert limits["live_policy_limits"]["sandbox_network_enabled"] is False
            assert limits["live_policy_limits"]["sandbox_max_cpu_cores"] == 2.0
            assert limits["live_policy_limits"]["sandbox_max_memory_mb"] == 2048

            print(
                "\n[ISSUE48-E2E] "
                f"steps={committed_steps} primary={primary_calls_expected} summary={summary_calls_expected} "
                f"subagent={subagent_calls_expected} settled_tokens={expected_settled_tokens} "
                f"unknown_tokens={acct['unknown_model_tokens']} remaining_tokens={rem['remaining_tokens']} "
                f"sustained_t1_share={t1_share:.2f} sustained_t2_share={t2_share:.2f} "
                f"ops_10_questions=ALL_VERIFIED"
            )
    finally:
        await bwrap_mgr.aclose()


# ===========================================================================
# 验收项 5a：10 / 100 / 500 历史子任务 WorkspaceMergeIntent 查询计划与延迟基准
# （零待办 vs 固定 3 条 pending，SQLite EXPLAIN QUERY PLAN + PG16 EXPLAIN ANALYZE JSON）
# ===========================================================================


def _extract_pg_plan_stats(plan_node: dict[str, Any]) -> dict[str, Any]:
    """递归提取 PG EXPLAIN (ANALYZE, FORMAT JSON) 节点中的索引名、实际扫描行数与过滤丢弃行数。"""
    node_types: list[str] = []
    index_names: list[str] = []
    scan_actual_rows = 0
    rows_removed_by_filter = 0

    def _walk(node: dict[str, Any]) -> None:
        nonlocal scan_actual_rows, rows_removed_by_filter
        ntype = str(node.get("Node Type") or "")
        node_types.append(ntype)
        if node.get("Index Name"):
            index_names.append(str(node["Index Name"]))
        # 仅统计叶子扫描节点（避免 Bitmap Heap Scan 与子 Bitmap Index Scan 双重累加）
        children = node.get("Plans") or ()
        if "Scan" in ntype and not children:
            scan_actual_rows += int(node.get("Actual Rows") or 0)
        rows_removed_by_filter += int(node.get("Rows Removed by Filter") or 0)
        for child in children:
            _walk(child)

    _walk(plan_node)
    return {
        "node_types": node_types,
        "index_names": index_names,
        "scan_actual_rows": scan_actual_rows,
        "rows_removed_by_filter": rows_removed_by_filter,
    }


@pytest.mark.slow
@pytest.mark.anyio
async def test_issue48_02_scale_benchmark_merge_intent_sql_and_plan(tmp_path: Path) -> None:
    """验收项 5a：10 / 100 / 500 条历史 merged 子任务下，比较 U=0 与 U=3 待办的 SQL 扫描行数、查询次数与延迟。"""
    ws_root = tmp_path / "bench-i48-merge-ws"
    settings = AppSettings(
        code_sandbox=CodeSandboxSettings(
            backend="bwrap",
            storage_dir=str(tmp_path / "bench-i48-sbx"),
            workspace_dir=str(ws_root),
        )
    )
    bwrap = LocalBwrapBackend(settings.code_sandbox, allow_unsafe_fallback=True)
    bwrap._bwrap_mode = "none"
    manager = SandboxSessionManager(backend=bwrap, settings=settings, owns_backend=False)

    sqlite_report: dict[str, dict[int, dict[str, Any]]] = {"zero_pending": {}, "fixed_3_pending": {}}
    pg_report: dict[str, dict[int, dict[str, Any]]] = {"zero_pending": {}, "fixed_3_pending": {}}

    async def _run_scale_matrix(
        engine: AsyncEngine,
        sessions: async_sessionmaker[AsyncSession],
        *,
        is_pg: bool,
        report: dict[str, dict[int, dict[str, Any]]],
    ) -> None:
        now = shanghai_now(naive=True)
        with tenant_scope(1):
            async with sessions.begin() as db:
                if is_pg:
                    db.add(Tenant(id=1, slug="t1-i48-m", name="T1", status=1, is_deleted=0))
                    db.add(Admin(id=1, username="u1_i48_m", password="x", role=UserRole.ADMIN, status=1, is_deleted=0))
                    await db.flush()
                    db.add(TenantMember(tenant_id=1, user_id=1))
                else:
                    db.add(Tenant(id=1, slug="t1-i48-m", name="T1", status=1, is_deleted=0))
                    db.add(Admin(id=1, username="u1_i48_m", password="x", role=UserRole.ADMIN, status=1, is_deleted=0))
                    await db.flush()
                sess = AgentSession(id="sess-i48-m", owner_id=1, thread_id="th-i48-m", title="合并复杂度基准")
                db.add(sess)
                await db.flush()
                parent = await create_run(
                    db,
                    1,
                    input_text="merge-scale-parent",
                    session_id=sess.id,
                    thread_id=sess.thread_id,
                    agent_system_prompt="",
                    agent_max_output_tokens=None,
                    workspace_mode=AgentWorkspaceMode.SHARED.value,
                )
                parent_claimed = await claim_run(db, parent.id, worker_id="w-bench-m")
                parent_scope = resolve_sandbox_scope(parent_claimed)

        seeded_hist = 0
        pending_ids: list[str] = []
        sync_engine = engine.sync_engine

        for hist_count in (10, 100, 500):
            delta = hist_count - seeded_hist
            with tenant_scope(1):
                async with sessions.begin() as db:
                    for off in range(delta):
                        idx = seeded_hist + off
                        hc = AgentRun(
                            id=f"m-hist-{idx:04d}",
                            tenant_id=1,
                            owner_id=1,
                            session_id="sess-i48-m",
                            thread_id=f"th-m-hist-{idx:04d}",
                            parent_run_id=parent_claimed.id,
                            state=RunState.COMPLETED,
                            workspace_mode=AgentWorkspaceMode.ISOLATED.value,
                            trigger_source=RunTriggerSource.DELEGATION.value,
                        )
                        db.add(hc)
                        await db.flush()
                        await ensure_workspace_merge_intent_in_tx(
                            db,
                            hc,
                            declared_output_paths=("output/h.txt",),
                            now=now,
                        )
                    await db.execute(
                        update(WorkspaceMergeIntent)
                        .where(WorkspaceMergeIntent.child_run_id.like("m-hist-%"))
                        .values(state=MERGE_INTENT_STATE_MERGED, merged_at=now)
                    )
            seeded_hist = hist_count

            if is_pg:
                async with engine.connect() as conn:
                    await (await conn.execution_options(isolation_level="AUTOCOMMIT")).execute(
                        text("VACUUM ANALYZE yp_workspace_merge_intent")
                    )
            else:
                async with engine.connect() as conn:
                    await conn.execute(text("ANALYZE yp_workspace_merge_intent"))
                    await conn.commit()

            # --- Case A: U=0（零待办）---
            sql_count_0 = 0

            def _count_sql_0(_c: Any, _cur: Any, stmt: str, _p: Any, _ctx: Any, _em: Any) -> None:
                nonlocal sql_count_0
                if stmt.lstrip().upper().startswith("SELECT"):
                    sql_count_0 += 1

            event.listen(sync_engine, "before_cursor_execute", _count_sql_0)
            t0 = time.perf_counter()
            try:
                res0 = await reconcile_pending_isolated_workspace_commits(
                    sessions,
                    parent_run=parent_claimed,
                    parent_scope_key=parent_scope.scope_key,
                    manager=manager,
                    settings=settings,
                    include_pending=True,
                )
            finally:
                event.remove(sync_engine, "before_cursor_execute", _count_sql_0)
            ms_0 = (time.perf_counter() - t0) * 1000.0
            assert res0 == []
            assert sql_count_0 <= 2

            plan_sql = (
                "SELECT id, child_run_id, checkpoint_id, state FROM yp_workspace_merge_intent "
                "WHERE target_scope_key = :scope "
                "AND state IN ('pending', 'merging', 'retryable') AND is_deleted = 0 "
                "ORDER BY create_time ASC, id ASC LIMIT 64"
            )
            if is_pg:
                async with engine.connect() as conn:
                    raw_plan_0 = (
                        await conn.execute(
                            text(f"EXPLAIN (ANALYZE, FORMAT JSON) {plan_sql}"),
                            {"scope": parent_scope.scope_key},
                        )
                    ).scalar_one()
                    # 验证部分索引在任意表规模下均可匹配且严格扫描 0 行（消除 1~3 页小表 PG 默认顺序扫/BitmapAnd 干扰）
                    await conn.execute(text("SET LOCAL enable_seqscan = off"))
                    await conn.execute(text("SET LOCAL enable_bitmapscan = off"))
                    idx_plan_0 = (
                        await conn.execute(
                            text(f"EXPLAIN (ANALYZE, FORMAT JSON) {plan_sql}"),
                            {"scope": parent_scope.scope_key},
                        )
                    ).scalar_one()
                    await conn.rollback()
                plan_obj_0 = raw_plan_0[0] if isinstance(raw_plan_0, list) else json.loads(raw_plan_0)[0]
                idx_obj_0 = idx_plan_0[0] if isinstance(idx_plan_0, list) else json.loads(idx_plan_0)[0]
                stats_0 = _extract_pg_plan_stats(plan_obj_0["Plan"])
                idx_stats_0 = _extract_pg_plan_stats(idx_obj_0["Plan"])
                partial_index_set = {
                    "ix_yp_workspace_merge_intent_active_scope",
                    "ix_yp_workspace_merge_intent_retry_due",
                }
                assert stats_0["scan_actual_rows"] == 0
                assert any(name in partial_index_set for name in idx_stats_0["index_names"])
                assert idx_stats_0["scan_actual_rows"] == 0 and idx_stats_0["rows_removed_by_filter"] == 0
                if hist_count >= 500:
                    assert any(name in partial_index_set for name in stats_0["index_names"])
                    assert stats_0["rows_removed_by_filter"] == 0
                report["zero_pending"][hist_count] = {
                    "selects": sql_count_0,
                    "reconcile_ms": round(ms_0, 3),
                    "pg_exec_ms": round(float(plan_obj_0.get("Execution Time") or 0.0), 3),
                    "default_plan_nodes": stats_0["node_types"],
                    "default_index": stats_0["index_names"],
                    "scanned_rows": stats_0["scan_actual_rows"],
                    "rows_removed_by_filter": stats_0["rows_removed_by_filter"],
                    "partial_idx_verified_rows": idx_stats_0["scan_actual_rows"],
                    "partial_idx_name": idx_stats_0["index_names"],
                }
            else:
                async with engine.connect() as conn:
                    eqp_rows_0 = (
                        await conn.execute(text(f"EXPLAIN QUERY PLAN {plan_sql}"), {"scope": parent_scope.scope_key})
                    ).all()
                eqp_text_0 = " | ".join(str(r[-1]) for r in eqp_rows_0)
                assert "ix_yp_workspace_merge_intent_active_scope" in eqp_text_0
                assert "SCAN yp_workspace_merge_intent" not in eqp_text_0
                report["zero_pending"][hist_count] = {
                    "selects": sql_count_0,
                    "reconcile_ms": round(ms_0, 3),
                    "plan": eqp_text_0,
                }

            # --- Case B: U=3（固定 3 条 pending 待办）---
            if not pending_ids:
                with tenant_scope(1):
                    async with sessions.begin() as db:
                        for p_idx in range(3):
                            pc = AgentRun(
                                id=f"m-pend-{p_idx}",
                                tenant_id=1,
                                owner_id=1,
                                session_id="sess-i48-m",
                                thread_id=f"th-m-pend-{p_idx}",
                                parent_run_id=parent_claimed.id,
                                state=RunState.COMPLETED,
                                workspace_mode=AgentWorkspaceMode.ISOLATED.value,
                                trigger_source=RunTriggerSource.DELEGATION.value,
                            )
                            db.add(pc)
                            await db.flush()
                            await ensure_workspace_merge_intent_in_tx(
                                db,
                                pc,
                                declared_output_paths=(f"output/p_{p_idx}.txt",),
                                now=now,
                            )
                            pending_ids.append(pc.id)
            else:
                with tenant_scope(1):
                    async with sessions.begin() as db:
                        await db.execute(
                            update(WorkspaceMergeIntent)
                            .where(WorkspaceMergeIntent.child_run_id.in_(pending_ids))
                            .values(state=MERGE_INTENT_STATE_PENDING, merged_at=None)
                        )

            if is_pg:
                async with engine.connect() as conn:
                    await (await conn.execution_options(isolation_level="AUTOCOMMIT")).execute(
                        text("VACUUM ANALYZE yp_workspace_merge_intent")
                    )
            else:
                async with engine.connect() as conn:
                    await conn.execute(text("ANALYZE yp_workspace_merge_intent"))
                    await conn.commit()

            t1 = time.perf_counter()
            async with sessions() as db:
                with tenant_scope(1):
                    found_pending = (
                        await db.execute(text(plan_sql), {"scope": parent_scope.scope_key})
                    ).all()
            ms_3 = (time.perf_counter() - t1) * 1000.0
            assert len(found_pending) == 3

            if is_pg:
                async with engine.connect() as conn:
                    raw_plan_3 = (
                        await conn.execute(
                            text(f"EXPLAIN (ANALYZE, FORMAT JSON) {plan_sql}"),
                            {"scope": parent_scope.scope_key},
                        )
                    ).scalar_one()
                    await conn.execute(text("SET LOCAL enable_seqscan = off"))
                    await conn.execute(text("SET LOCAL enable_bitmapscan = off"))
                    idx_plan_3 = (
                        await conn.execute(
                            text(f"EXPLAIN (ANALYZE, FORMAT JSON) {plan_sql}"),
                            {"scope": parent_scope.scope_key},
                        )
                    ).scalar_one()
                    await conn.rollback()
                plan_obj_3 = raw_plan_3[0] if isinstance(raw_plan_3, list) else json.loads(raw_plan_3)[0]
                idx_obj_3 = idx_plan_3[0] if isinstance(idx_plan_3, list) else json.loads(idx_plan_3)[0]
                stats_3 = _extract_pg_plan_stats(plan_obj_3["Plan"])
                idx_stats_3 = _extract_pg_plan_stats(idx_obj_3["Plan"])
                partial_index_set = {
                    "ix_yp_workspace_merge_intent_active_scope",
                    "ix_yp_workspace_merge_intent_retry_due",
                }
                assert stats_3["scan_actual_rows"] == 3, f"应仅返回 3 条 pending，实际 {stats_3['scan_actual_rows']}"
                assert any(name in partial_index_set for name in idx_stats_3["index_names"])
                assert idx_stats_3["scan_actual_rows"] == 3 and idx_stats_3["rows_removed_by_filter"] == 0
                if hist_count >= 500:
                    assert stats_3["rows_removed_by_filter"] == 0
                    assert any(name in partial_index_set for name in stats_3["index_names"])
                report["fixed_3_pending"][hist_count] = {
                    "selects": 1,
                    "query_ms": round(ms_3, 3),
                    "pg_exec_ms": round(float(plan_obj_3.get("Execution Time") or 0.0), 3),
                    "default_plan_nodes": stats_3["node_types"],
                    "default_index": stats_3["index_names"],
                    "scanned_rows": stats_3["scan_actual_rows"],
                    "rows_removed_by_filter": stats_3["rows_removed_by_filter"],
                    "partial_idx_verified_rows": idx_stats_3["scan_actual_rows"],
                    "partial_idx_name": idx_stats_3["index_names"],
                }
            else:
                async with engine.connect() as conn:
                    eqp_rows_3 = (
                        await conn.execute(text(f"EXPLAIN QUERY PLAN {plan_sql}"), {"scope": parent_scope.scope_key})
                    ).all()
                eqp_text_3 = " | ".join(str(r[-1]) for r in eqp_rows_3)
                assert "ix_yp_workspace_merge_intent_active_scope" in eqp_text_3
                assert "SCAN yp_workspace_merge_intent" not in eqp_text_3
                report["fixed_3_pending"][hist_count] = {
                    "selects": 1,
                    "query_ms": round(ms_3, 3),
                    "matched_rows": len(found_pending),
                    "plan": eqp_text_3,
                }

            # 归位这 3 条 pending 为 merged，避免干扰下一轮 U=0
            with tenant_scope(1):
                async with sessions.begin() as db:
                    await db.execute(
                        update(WorkspaceMergeIntent)
                        .where(WorkspaceMergeIntent.child_run_id.in_(pending_ids))
                        .values(state=MERGE_INTENT_STATE_MERGED, merged_at=now)
                    )

    try:
        # 1) SQLite 基准
        sq_engine = create_test_sqlite_engine(tmp_path / "i48-merge-scale.db")
        sq_sessions = async_sessionmaker(sq_engine, expire_on_commit=False)
        try:
            await _run_scale_matrix(sq_engine, sq_sessions, is_pg=False, report=sqlite_report)
        finally:
            await sq_engine.dispose()

        # 2) 本地 PG16（127.0.0.1:15433）隔离临时库真实 EXPLAIN (ANALYZE, FORMAT JSON) 基准
        async with isolated_postgres_db("yp_i48_merge", pool_size=4, max_overflow=2) as (
            pg_engine,
            pg_sessions,
            _db_name,
        ):
            await _run_scale_matrix(pg_engine, pg_sessions, is_pg=True, report=pg_report)

        print(f"\n[ISSUE48-BENCH-MERGE-SQLITE] {json.dumps(sqlite_report, ensure_ascii=False)}")
        if pg_report["zero_pending"]:
            print(f"[ISSUE48-BENCH-MERGE-PG16] {json.dumps(pg_report, ensure_ascii=False)}")
    finally:
        await manager.aclose()


# ===========================================================================
# 验收项 5b & 5c：100 / 1,000 / 10,000 次混合结算基准 + 并发大文件流式合并内存有界性 +
# 超 120s 活跃暂存锁保护验证
# ===========================================================================


@pytest.mark.slow
@pytest.mark.anyio
async def test_issue48_03_scale_benchmark_budget_settlement_and_streaming_merge(tmp_path: Path) -> None:
    """验收项 5b & 5c：混合模型结算规模、并发大文件流式合并峰值内存与超 120s 活跃暂存锁保护。"""
    # --- Part A: 100 / 1,000 / 10,000 次混合模型结算（含交错角色与早期回执重放） ---
    budget_results: dict[int, dict[str, Any]] = {}
    roles = (ModelCallRole.PRIMARY.value, ModelCallRole.COMPACTION_SUMMARY.value, ModelCallRole.SUBAGENT.value)

    for total_calls in (100, 1_000, 10_000):
        tracker = RootUsageBudgetTracker(
            max_total_actions=total_calls * 2,
            max_model_calls=total_calls * 2,
            max_total_tokens=total_calls * 500,
        )
        run_id = f"run-i48-budget-{total_calls}"
        attempt = "1:i48bench001"
        total_write_bytes = 0
        sample_stride = max(1, total_calls // 100)

        t0 = time.perf_counter()
        for seq in range(1, total_calls + 1):
            role = roles[seq % len(roles)]
            op_id = f"model:{role}:{run_id}:{attempt}:{seq}"
            ok, reason = tracker.reserve_model_call(op_id, calls=1, reserve_tokens=200, run_id=run_id, role=role)
            assert (ok, reason) == (True, None)
            tracker.settle_model_usage(op_id, model_calls=1, total_tokens=150, role=role)
            tracker.settle_step(f"step:{run_id}:{attempt}:{seq}", steps=1)
            if seq % sample_stride == 0 or seq == total_calls:
                # 估算按步骤持久化的 JSON 写放大体量
                snap_bytes = len(json.dumps(tracker.to_dict(), ensure_ascii=False).encode("utf-8"))
                total_write_bytes += snap_bytes * (sample_stride if seq % sample_stride == 0 else 1)
        elapsed_ms = (time.perf_counter() - t0) * 1000.0

        # 早期回执重放验证（第 1 笔、第 2 笔、中段与末尾）
        for replay_seq in (1, 2, max(2, total_calls // 2), total_calls):
            replay_role = roles[replay_seq % len(roles)]
            tracker.settle_model_usage(
                f"model:{replay_role}:{run_id}:{attempt}:{replay_seq}",
                model_calls=1,
                total_tokens=999,
                role=replay_role,
            )
            tracker.settle_step(f"step:{run_id}:{attempt}:{replay_seq}", steps=1)

        assert tracker.settled_model_calls == total_calls
        assert tracker.settled_total_tokens == total_calls * 150
        assert tracker.settled_steps == total_calls
        assert sum(tracker.settled_model_calls_by_role.values()) == total_calls

        final_hot_bytes = len(json.dumps(tracker.to_dict(), ensure_ascii=False).encode("utf-8"))
        per_settle_us = (elapsed_ms * 1000.0) / total_calls
        assert final_hot_bytes < _MAX_BUDGET_LEDGER_BYTES
        assert per_settle_us < 1000.0

        budget_results[total_calls] = {
            "hot_state_bytes": final_hot_bytes,
            "est_cumulative_write_kib": round(total_write_bytes / 1024.0, 1),
            "total_ms": round(elapsed_ms, 2),
            "per_settle_us": round(per_settle_us, 2),
            "early_replay_dedup_ok": True,
        }

    # --- Part B: 并发大文件流式合并（4 × 8 MiB = 32 MiB 并发流式合并，tracemalloc 峰值内存有界） ---
    art_settings = ArtifactStorageSettings(s3_bucket="y-point", s3_prefix="y-point/i48-stream/")
    file_size = 8 * 1024 * 1024
    concurrency = 4
    blobs: list[tuple[Path, str, CommittedDeliverableBlob]] = []
    chunk_unit = b"ISSUE48_STREAM_PROCUREMENT_ROW_0123456789ABCDEF\n"
    raw_block = (chunk_unit * (file_size // len(chunk_unit) + 1))[:file_size]
    expected_sha = hashlib.sha256(raw_block).hexdigest()

    for idx in range(concurrency):
        p_dir = tmp_path / f"stream-parent-{idx}"
        p_dir.mkdir(parents=True)
        blob_key = uuid4().hex
        await write_bytes_blob(blob_key, raw_block, settings=art_settings)
        blobs.append(
            (
                p_dir,
                f"t1:u1:session:stream-{idx}",
                CommittedDeliverableBlob(
                    artifact_id=str(uuid4()),
                    source_path=f"output/large_quote_pack_{idx}.csv",
                    storage_key=blob_key,
                    sha256=expected_sha,
                    byte_size=file_size,
                ),
            )
        )
    del raw_block
    gc.collect()

    lock_reg = WorkspacePathLockRegistry()
    tracemalloc.start()
    try:
        base_cur, _ = tracemalloc.get_traced_memory()
        tracemalloc.reset_peak()
        t_stream_0 = time.perf_counter()
        merge_results = await asyncio.gather(
            *[
                commit_deliverable_blobs_to_parent_workspace(
                    run_id=f"stream-child-{i}",
                    parent_run_id=f"stream-parent-{i}",
                    parent_scope_key=scope_k,
                    parent_dir=p_dir,
                    child_dir=None,
                    thread_id=f"th-stream-{i}",
                    lock_registry=lock_reg,
                    deliverables=(blob,),
                    artifact_settings=art_settings,
                )
                for i, (p_dir, scope_k, blob) in enumerate(blobs)
            ]
        )
        stream_ms = (time.perf_counter() - t_stream_0) * 1000.0
        _, peak_mem = tracemalloc.get_traced_memory()
    finally:
        tracemalloc.stop()

    peak_delta_bytes = max(0, peak_mem - base_cur)
    for i, res in enumerate(merge_results):
        p_dir = blobs[i][0]
        assert res.committed is True
        assert (p_dir / "output" / f"large_quote_pack_{i}.csv").stat().st_size == file_size
        assert [p for p in p_dir.iterdir() if p.name.startswith(".yp-merge-staging")] == []
    # 4 × 8 MiB = 32 MiB 并发流式合并，峰值堆增量远低于 32 MiB 总数据量（严格 < 12 MiB）
    assert peak_delta_bytes < 12 * 1024 * 1024, f"并发 32 MiB 流式合并峰值内存超界: {peak_delta_bytes} B"

    # --- Part C: 可控时钟超 120s 活跃暂存 .yp-staging.lock 保护验证（零遗留未清理目录） ---
    lock_ws = tmp_path / "ws-active-lock-120s"
    lock_ws.mkdir(parents=True)
    active_stage = lock_ws / f".yp-merge-staging-{uuid4().hex[:8]}"
    active_stage.mkdir()
    (active_stage / "transfer.part").write_bytes(b"active-slow-transfer-payload")
    lock_file = active_stage / MERGE_STAGING_LOCK_FILENAME
    lock_file.write_bytes(b"")

    base_ts = time.time()
    old_mtime = base_ts - _MERGE_STALE_SECONDS - 240
    os.utime(active_stage, (old_mtime, old_mtime))

    ready_flag = tmp_path / "lock-ready.flag"
    release_flag = tmp_path / "lock-release.flag"
    holder_script = (
        "import fcntl, os, pathlib, time\n"
        f"lock_path = {str(lock_file)!r}\n"
        f"ready = pathlib.Path({str(ready_flag)!r})\n"
        f"release = pathlib.Path({str(release_flag)!r})\n"
        "fd = os.open(lock_path, os.O_RDWR | os.O_CREAT, 0o644)\n"
        "fcntl.flock(fd, fcntl.LOCK_EX | fcntl.LOCK_NB)\n"
        "ready.write_text('locked')\n"
        "while not release.exists():\n"
        "    time.sleep(0.02)\n"
        "os.close(fd)\n"
    )
    proc = subprocess.Popen([sys.executable, "-c", holder_script])
    try:
        deadline = time.monotonic() + 5.0
        while not ready_flag.exists():
            assert time.monotonic() < deadline
            await asyncio.sleep(0.02)

        swept_active = sweep_stale_merge_staging_dirs_sync(
            lock_ws,
            stale_seconds=_MERGE_STALE_SECONDS,
            now_ts=base_ts + 600,
        )
        assert swept_active == 0
        assert active_stage.is_dir()

        release_flag.write_text("release")
        proc.wait(timeout=5)
        assert proc.returncode == 0

        swept_after = sweep_stale_merge_staging_dirs_sync(
            lock_ws,
            stale_seconds=_MERGE_STALE_SECONDS,
            now_ts=base_ts + 600,
        )
        assert swept_after == 1
        assert [p for p in lock_ws.iterdir() if p.name.startswith(".yp-merge-staging")] == []
    finally:
        if proc.poll() is None:
            proc.kill()
            proc.wait(timeout=5)

    print(
        f"\n[ISSUE48-BENCH-BUDGET] {json.dumps(budget_results, ensure_ascii=False)}\n"
        f"[ISSUE48-BENCH-STREAM] files={concurrency}x8MiB total_mib=32 "
        f"elapsed_ms={stream_ms:.1f} peak_heap_delta_kib={peak_delta_bytes / 1024:.1f} "
        f"active_lock_gt120s_swept={swept_active} post_exit_swept={swept_after} leftover_staging_dirs=0"
    )


# ===========================================================================
# 验收项 6：隔离环境多 Worker 并发持续稳定运行实验（真实墙钟）
# ===========================================================================


@pytest.mark.slow
@pytest.mark.anyio
async def test_issue48_04_isolated_soak_multi_worker_stability(tmp_path: Path) -> None:
    """验收项 6：隔离临时 PG16（127.0.0.1:15433）上运行真实 3-Worker 并发持续稳定循环（真实墙钟）。

    - 混合高频长短任务、强制租约接管、收件箱入队与消费、隔离子交付物合并与 Worker 优雅排空；
    - 实测报告真实墙钟时长、队列年龄、连接池使用、内存/fd 趋势、接管恢复耗时；
    - 严格断言零双认领、零未关闭连接与零 `Connection._cancel was never awaited` 泄漏；
    - 明确区分真实墙钟实验与模拟时钟实验，如实注明外部真实商业模型供应商多日连续运行属外部环境待验证范围。
    """
    register_session_plugins()
    register_delegation_plugins()
    register_inbox_plugins()

    soak_duration_s = max(1.0, float(os.environ.get("YPOINT_SOAK_DURATION_SECONDS", "20.0")))
    ws_root = tmp_path / "soak-ws"
    art_settings = ArtifactStorageSettings(s3_bucket="y-point", s3_prefix="y-point/i48-soak/")
    soak_settings = AppSettings(
        artifact=art_settings,
        code_sandbox=CodeSandboxSettings(
            backend="bwrap",
            storage_dir=str(tmp_path / "soak-sbx"),
            workspace_dir=str(ws_root),
            enable_network_deny_policy=False,
        ),
    )
    bwrap = LocalBwrapBackend(soak_settings.code_sandbox, allow_unsafe_fallback=True)
    bwrap._bwrap_mode = "none"
    manager = SandboxSessionManager(backend=bwrap, settings=soak_settings, owns_backend=False)

    loop = asyncio.get_running_loop()
    loop_exceptions: list[str] = []
    prev_handler = loop.get_exception_handler()

    def _capture_loop_exc(lp: asyncio.AbstractEventLoop, context: dict[str, Any]) -> None:
        msg = str(context.get("message") or context.get("exception") or "")
        loop_exceptions.append(msg)
        if prev_handler is not None:
            prev_handler(lp, context)

    loop.set_exception_handler(_capture_loop_exc)

    fd_samples: list[int] = []
    rss_kib_samples: list[int] = []
    pool_checkedout_max = 0
    pool_overflow_max = 0

    try:
        async with isolated_postgres_db(
            "yp_i48_soak",
            pool_size=10,
            max_overflow=6,
            require_pg=False,
        ) as (engine, sessions, _db_name):
            with warnings.catch_warnings(record=True) as caught_warnings:
                warnings.simplefilter("always")
                with system_cross_tenant_scope("i48_soak_seed"):
                    async with sessions.begin() as db:
                        db.add_all(
                            [
                                Tenant(id=1, slug="soak-t1", name="Soak T1", status=1, is_deleted=0),
                                Tenant(id=2, slug="soak-t2", name="Soak T2", status=1, is_deleted=0),
                                Admin(id=1, username="soak_u1", password="x", role=UserRole.ADMIN, status=1, is_deleted=0),
                                Admin(id=2, username="soak_u2", password="x", role=UserRole.USER, status=1, is_deleted=0),
                            ]
                        )
                        await db.flush()
                        db.add_all([TenantMember(tenant_id=1, user_id=1), TenantMember(tenant_id=2, user_id=2)])
                        await db.flush()
                        with tenant_scope(1):
                            seed_model(db, model_id=1, provider_id=1, tenant_id=1, creator_id=1)
                            db.add(AgentSession(id="soak-sess-1", owner_id=1, thread_id="soak-th-1", title="Soak 1"))
                            parent_soak = await create_run(
                                db,
                                1,
                                input_text="soak-merge-parent",
                                session_id="soak-sess-1",
                                thread_id="soak-th-1",
                                agent_system_prompt="",
                                agent_max_output_tokens=None,
                                workspace_mode=AgentWorkspaceMode.SHARED.value,
                            )
                            parent_soak_claimed = await claim_run(db, parent_soak.id, worker_id="w-soak-parent")
                            parent_soak_id = parent_soak_claimed.id
                        with tenant_scope(2):
                            db.add(AgentSession(id="soak-sess-2", owner_id=2, thread_id="soak-th-2", title="Soak 2"))

                # 初始化父工作区基线
                with tenant_scope(1):
                    p_be = SandboxWorkspaceBackend(
                        manager=manager,
                        sessions=sessions,
                        run=parent_soak_claimed,
                        settings=soak_settings,
                    )
                    await wrap_run_workspace(p_be).write_bytes("/workspace/soak_base.txt", b"soak-init")
                    await p_be.commit()

                stop_evt = asyncio.Event()
                created_ts: dict[str, float] = {}
                run_kind_map: dict[str, str] = {}
                run_tenant_map: dict[str, int] = {}
                active_claims: set[str] = set()
                double_claim_errors: list[str] = []
                queue_ages_ms: list[float] = []
                takeover_latencies_ms: list[float] = []
                completed_runs = 0
                drained_requeues = 0
                inbox_consumed_total = 0
                merged_deliverables_total = 0
                producer_submitted = 0
                metrics_lock = asyncio.Lock()

                def _sample_resources() -> None:
                    nonlocal pool_checkedout_max, pool_overflow_max
                    fd_samples.append(_count_open_fds())
                    rss_kib_samples.append(int(resource.getrusage(resource.RUSAGE_SELF).ru_maxrss))
                    pool = engine.sync_engine.pool
                    if hasattr(pool, "checkedout"):
                        pool_checkedout_max = max(pool_checkedout_max, int(pool.checkedout()))
                    if hasattr(pool, "overflow"):
                        pool_overflow_max = max(pool_overflow_max, int(pool.overflow()))

                tracemalloc.start()
                base_traced, _ = tracemalloc.get_traced_memory()
                wall_start = time.monotonic()
                _sample_resources()

                async def _producer() -> None:
                    nonlocal producer_submitted
                    seq = 0
                    while not stop_evt.is_set():
                        seq += 1
                        tid = 1 if seq % 2 == 1 else 2
                        uid = 1 if tid == 1 else 2
                        kind = "long" if seq % 5 == 0 else "short"
                        with tenant_scope(tid):
                            async with sessions.begin() as db:
                                r = await create_run(
                                    db,
                                    uid,
                                    input_text=f"soak-{kind}-{seq}",
                                    model_id=1 if tid == 1 else None,
                                )
                                created_ts[r.id] = time.monotonic()
                                run_kind_map[r.id] = kind
                                run_tenant_map[r.id] = tid
                                producer_submitted += 1
                        # 周期注入收件箱事件（测试高并发入队与后台消费）
                        if seq % 4 == 0:
                            with tenant_scope(2):
                                async with sessions.begin() as db:
                                    await enqueue_session_inbox_event(
                                        db,
                                        session_id="soak-sess-2",
                                        thread_id="soak-th-2",
                                        owner_id=2,
                                        source_kind=INBOX_SOURCE_EXTERNAL_SIGNAL,
                                        source_run_id=f"soak-sig-{seq}",
                                        payload={"summary": f"soak-signal-{seq}"},
                                        coalesce_seconds=0.0,
                                    )
                        _sample_resources()
                        await asyncio.sleep(0.08)

                async def _worker(worker_idx: int) -> None:
                    nonlocal completed_runs, drained_requeues, inbox_consumed_total
                    wid = f"soak-worker-{worker_idx}"
                    q = DatabaseRunQueue(sessions, max_parallel_subagents=4)
                    local_cycles = 0
                    while not stop_evt.is_set():
                        local_cycles += 1
                        claimed = await q.claim_batch(2, include_approved=True, worker_id=wid, lease_seconds=5)
                        for item in claimed:
                            rid = item.run.id
                            tid = run_tenant_map.get(rid, int(item.run.tenant_id))
                            enqueued_at = created_ts.get(rid)
                            async with metrics_lock:
                                if rid in active_claims:
                                    double_claim_errors.append(rid)
                                active_claims.add(rid)
                                if enqueued_at is not None:
                                    queue_ages_ms.append((time.monotonic() - enqueued_at) * 1000.0)
                            try:
                                if run_kind_map.get(rid) == "long":
                                    await asyncio.sleep(0.05)
                                else:
                                    await asyncio.sleep(0.01)

                                item_attempt = attempt_from_run(item.run)
                                if worker_idx == 2 and local_cycles % 9 == 0:
                                    with tenant_scope(tid):
                                        async with sessions.begin() as db:
                                            if (
                                                await requeue_run_for_drain(
                                                    db,
                                                    rid,
                                                    item_attempt,
                                                    checkpoint_id=item.run.checkpoint_id,
                                                )
                                                is not None
                                            ):
                                                async with metrics_lock:
                                                    drained_requeues += 1
                                    continue

                                with tenant_scope(tid):
                                    async with sessions.begin() as db:
                                        await complete_run(db, rid, item_attempt, final_text="soak-ok")
                                async with metrics_lock:
                                    completed_runs += 1
                            finally:
                                async with metrics_lock:
                                    active_claims.discard(rid)

                        if worker_idx == 1 and local_cycles % 4 == 0:
                            batch = await claim_due_session_inbox_batch(wid, sessions=sessions, include_not_due=True)
                            if batch is not None:
                                with tenant_scope(batch.tenant_id):
                                    async with sessions.begin() as db:
                                        await db.execute(
                                            update(SessionInboxEvent)
                                            .where(SessionInboxEvent.id.in_(batch.event_ids))
                                            .values(state=INBOX_STATE_CONSUMED, lease_token=None, lease_expires_at=None)
                                        )
                                async with metrics_lock:
                                    inbox_consumed_total += len(batch.event_ids)
                        await asyncio.sleep(0.02)

                async def _takeover_and_merge_driver() -> None:
                    nonlocal merged_deliverables_total
                    round_no = 0
                    while not stop_evt.is_set():
                        round_no += 1
                        with tenant_scope(1):
                            async with sessions.begin() as db:
                                tk_run = await create_run(db, 1, input_text=f"soak-takeover-{round_no}")
                                tk_claimed = await claim_run(db, tk_run.id, worker_id="w-crashed-peer", lease_seconds=5)
                                old_tk_attempt = attempt_from_run(tk_claimed)
                                tk_claimed.lease_expires_at = shanghai_now(naive=True) - timedelta(seconds=10)
                                tk_id = tk_claimed.id
                        t_tk0 = time.monotonic()
                        rescued_attempt = None
                        with tenant_scope(1):
                            async with sessions.begin() as db:
                                try:
                                    rescued_row = await claim_run(db, tk_id, worker_id="w-takeover-rescuer", lease_seconds=10)
                                    assert int(rescued_row.lease_epoch or 0) > old_tk_attempt.epoch
                                    rescued_attempt = attempt_from_run(rescued_row)
                                    takeover_latencies_ms.append((time.monotonic() - t_tk0) * 1000.0)
                                except RunConflictError:
                                    takeover_latencies_ms.append((time.monotonic() - t_tk0) * 1000.0)
                        if rescued_attempt is not None:
                            with tenant_scope(1):
                                async with sessions.begin() as db:
                                    with pytest.raises(RunConflictError):
                                        await complete_run(db, tk_id, old_tk_attempt, final_text="stale-should-fail")
                            with tenant_scope(1):
                                async with sessions.begin() as db:
                                    await complete_run(db, tk_id, rescued_attempt, final_text="takeover-rescued")

                        with tenant_scope(1):
                            async with sessions.begin() as db:
                                mc = await create_run(
                                    db,
                                    1,
                                    input_text=f"soak-merge-child-{round_no}",
                                    session_id="soak-sess-1",
                                    thread_id=None,
                                    parent_run_id=parent_soak_id,
                                    trigger_source=RunTriggerSource.DELEGATION.value,
                                    workspace_mode=AgentWorkspaceMode.ISOLATED.value,
                                )
                                mc_cl = await claim_run(db, mc.id, worker_id="w-soak-child")
                                mc_att = attempt_from_run(mc_cl)
                                mc_snap = await save_step_snapshot(
                                    db,
                                    thread_id=mc_cl.thread_id,
                                    run_id=mc_cl.id,
                                    owner_id=1,
                                    node_name="soak_merge",
                                    step_index=1,
                                    state=HarnessState(),
                                    lease_token=mc_att.token,
                                    tenant_id=1,
                                )
                                mc_cl.checkpoint_id = mc_snap.id
                                mc_id = mc_cl.id
                        await stage_generated_artifact(
                            sessions,
                            mc_id,
                            1,
                            mc_att.token,
                            f"soak_part_{round_no}.txt",
                            f"soak-deliverable-{round_no}".encode("utf-8"),
                            publish_ready=True,
                            source_path=f"output/soak_part_{round_no}.txt",
                            settings=art_settings,
                        )
                        with tenant_scope(1):
                            async with sessions.begin() as db:
                                mc_done = await complete_run(db, mc_id, mc_att, final_text="child-done")
                                mc_cp = mc_done.checkpoint_id
                        m_res = await commit_isolated_run_deliverables_to_parent(
                            sessions,
                            mc_id,
                            manager=manager,
                            expected_checkpoint_id=mc_cp,
                            settings=soak_settings,
                        )
                        assert m_res is not None and m_res.merge_status == "merged"
                        merged_deliverables_total += 1
                        await asyncio.sleep(0.6)

                tasks = [
                    asyncio.create_task(_producer(), name="soak-producer"),
                    asyncio.create_task(_worker(1), name="soak-worker-1"),
                    asyncio.create_task(_worker(2), name="soak-worker-2"),
                    asyncio.create_task(_worker(3), name="soak-worker-3"),
                    asyncio.create_task(_takeover_and_merge_driver(), name="soak-takeover-merge"),
                ]
                try:
                    await asyncio.sleep(soak_duration_s)
                finally:
                    stop_evt.set()
                    await asyncio.gather(*tasks, return_exceptions=False)

                drain_q = DatabaseRunQueue(sessions, max_parallel_subagents=4)
                for _ in range(60):
                    leftover = await drain_q.claim_batch(8, include_approved=True, worker_id="w-final-drain")
                    if not leftover:
                        break
                    for item in leftover:
                        with tenant_scope(int(item.run.tenant_id)):
                            async with sessions.begin() as db:
                                await complete_run(db, item.run.id, attempt_from_run(item.run), final_text="final-drain")
                        completed_runs += 1

                wall_elapsed_s = time.monotonic() - wall_start
                _sample_resources()
                cur_traced, peak_traced = tracemalloc.get_traced_memory()
                tracemalloc.stop()

                pool_checkedout_end = int(engine.sync_engine.pool.checkedout()) if hasattr(engine.sync_engine.pool, "checkedout") else 0
                leftover_staging = [
                    p
                    for p in ws_root.rglob("*")
                    if p.is_dir() and (p.name.startswith(".yp-staging-") or p.name.startswith(".yp-merge-staging"))
                ]
                gc.collect()
                await asyncio.sleep(0.05)

                warning_texts = [str(w.message) for w in caught_warnings]
                cancel_leaks = [
                    msg
                    for msg in [*warning_texts, *loop_exceptions]
                    if "Connection._cancel" in msg or "was never awaited" in msg
                ]

                assert not double_claim_errors, f"检测到并发双认领: {double_claim_errors}"
                assert not leftover_staging, f"存在未清理的暂存目录: {leftover_staging}"
                assert not loop_exceptions, f"检测到事件循环异常: {loop_exceptions}"
                assert not cancel_leaks, f"检测到未回收异步连接/协程泄漏: {cancel_leaks}"
                assert pool_checkedout_end == 0, f"结束后连接池仍有未归还连接: {pool_checkedout_end}"
                assert pool_checkedout_max <= 16, f"连接池并发检出超界: {pool_checkedout_max}"
                assert pool_overflow_max <= 6, f"连接池溢出超界: {pool_overflow_max}"
                assert wall_elapsed_s >= soak_duration_s * 0.95
                assert completed_runs >= max(20, int(soak_duration_s * 3))
                assert len(takeover_latencies_ms) >= 3
                assert merged_deliverables_total >= 3
                assert inbox_consumed_total >= 3
                assert drained_requeues >= 1
                fd_delta = fd_samples[-1] - fd_samples[0]
                rss_delta_kib = rss_kib_samples[-1] - rss_kib_samples[0]
                assert fd_delta <= 16, f"文件描述符增长异常: start={fd_samples[0]} end={fd_samples[-1]}"
                assert rss_delta_kib <= 256 * 1024, f"RSS 增长异常: start={rss_kib_samples[0]}KiB end={rss_kib_samples[-1]}KiB"

                soak_report = {
                    "experiment_kind": "real_wall_clock_isolated_soak",
                    "backend": "postgresql_16_isolated_temp_db",
                    "external_commercial_llm_multiday_scope": "out_of_scope_external_env_pending_verification",
                    "wall_clock_seconds": round(wall_elapsed_s, 2),
                    "workers": 3,
                    "submitted_runs": producer_submitted,
                    "completed_runs": completed_runs,
                    "double_claims": len(double_claim_errors),
                    "leftover_staging_dirs": len(leftover_staging),
                    "drained_requeues": drained_requeues,
                    "inbox_consumed": inbox_consumed_total,
                    "merged_deliverables": merged_deliverables_total,
                    "queue_age_ms": {
                        "mean": round(sum(queue_ages_ms) / max(1, len(queue_ages_ms)), 2),
                        "p95": round(_percentile(queue_ages_ms, 0.95), 2),
                        "max": round(max(queue_ages_ms, default=0.0), 2),
                    },
                    "takeover_recovery_ms": {
                        "count": len(takeover_latencies_ms),
                        "mean": round(sum(takeover_latencies_ms) / max(1, len(takeover_latencies_ms)), 2),
                        "max": round(max(takeover_latencies_ms, default=0.0), 2),
                    },
                    "pool": {
                        "max_checkedout": pool_checkedout_max,
                        "max_overflow": pool_overflow_max,
                        "end_checkedout": pool_checkedout_end,
                    },
                    "resources": {
                        "fd_start": fd_samples[0],
                        "fd_mid": fd_samples[len(fd_samples) // 2],
                        "fd_end": fd_samples[-1],
                        "fd_delta": fd_delta,
                        "rss_kib_start": rss_kib_samples[0],
                        "rss_kib_end": rss_kib_samples[-1],
                        "rss_delta_kib": rss_delta_kib,
                        "traced_delta_kib": round(max(0, cur_traced - base_traced) / 1024.0, 1),
                        "traced_peak_kib": round(peak_traced / 1024.0, 1),
                    },
                    "loop_exceptions": len(loop_exceptions),
                    "connection_cancel_leaks": len(cancel_leaks),
                }
                print(f"\n[ISSUE48-SOAK-REPORT] {json.dumps(soak_report, ensure_ascii=False)}")
    finally:
        loop.set_exception_handler(prev_handler)
        await manager.aclose()


# ===========================================================================
# Batch 5 专项验收 A：运维诊断审计严格血缘隔离、敏感字段递归脱敏、上限参数化与共享 Agent 实时撤销
# ===========================================================================


@pytest.mark.anyio
async def test_issue48_00_ops_diagnostics_lineage_scope_redaction_and_live_shared_agent_revocation(
    tmp_path: Path,
) -> None:
    """验证 load_run_ops_diagnostics 绝不按 actor_id 泄露同用户其他任务审计、递归脱敏敏感键、参数化上限并实时检出共享 Agent 撤权。"""
    engine = create_test_sqlite_engine(tmp_path / "i48-ops-scope-redact.db")
    sessions = async_sessionmaker(engine, expire_on_commit=False)
    policy_settings = AppSettings()
    try:
        async with sessions.begin() as db:
            with tenant_scope(1):
                db.add_all(
                    [
                        Tenant(id=1, slug="ops-t1", name="Ops T1", status=1, is_deleted=0),
                        Admin(id=1, username="ops_u1", password="x", role=UserRole.USER, status=1, is_deleted=0),
                        Admin(id=2, username="ops_owner2", password="x", role=UserRole.ADMIN, status=1, is_deleted=0),
                    ]
                )
                await db.flush()
                db.add_all([TenantMember(tenant_id=1, user_id=1), TenantMember(tenant_id=1, user_id=2)])
                shared_agent = AgentConfig(
                    id=4899,
                    tenant_id=1,
                    owner_id=2,
                    name="共享采购合规专家",
                    system_prompt="共享专家",
                    enabled=True,
                    published_version=1,
                    published_snapshot={"version": 1, "name": "共享采购合规专家"},
                    status=1,
                    is_deleted=0,
                )
                db.add(shared_agent)
                await db.flush()
                grant = ResourceGrant(
                    tenant_id=1,
                    resource_type=ResourceType.AGENT.value,
                    resource_id=shared_agent.id,
                    grantee_type=GranteeType.USER.value,
                    grantee_id="1",
                    access_level=GrantAccessLevel.USE.value,
                    policy_payload={},
                    granted_by_user_id=2,
                    version=1,
                    status=1,
                    is_deleted=0,
                )
                db.add(grant)
                db.add_all(
                    [
                        AgentSession(
                            id="sess-ops-target",
                            owner_id=1,
                            agent_id=shared_agent.id,
                            thread_id="th-ops-target",
                            title="目标采购会话",
                        ),
                        AgentSession(
                            id="sess-ops-unrelated",
                            owner_id=1,
                            agent_id=shared_agent.id,
                            thread_id="th-ops-unrelated",
                            title="无关高密会话",
                        ),
                    ]
                )
                await db.flush()
                grant_id = grant.id

                target_run = await create_run(
                    db,
                    1,
                    agent_id=shared_agent.id,
                    agent_config_version=1,
                    agent_temperature=Decimal("0.3"),
                    agent_system_prompt="共享专家",
                    agent_max_output_tokens=256,
                    session_id="sess-ops-target",
                    thread_id="th-ops-target",
                    input_text="目标采购运行",
                )
                target_run.task_list = {"task_id": "task-ops-target", "objective": "目标任务", "items": []}
                child_run = await create_run(
                    db,
                    1,
                    agent_id=shared_agent.id,
                    agent_config_version=1,
                    agent_temperature=Decimal("0.3"),
                    agent_system_prompt="共享专家",
                    agent_max_output_tokens=256,
                    parent_run_id=target_run.id,
                    session_id="sess-ops-target",
                    thread_id=None,
                    input_text="子任务运行",
                )
                unrelated_run = await create_run(
                    db,
                    1,
                    agent_id=shared_agent.id,
                    agent_config_version=1,
                    agent_temperature=Decimal("0.3"),
                    agent_system_prompt="共享专家",
                    agent_max_output_tokens=256,
                    session_id="sess-ops-unrelated",
                    thread_id="th-ops-unrelated",
                    input_text="同用户无关高密任务",
                )
                unrelated_run.task_list = {"task_id": "task-ops-unrelated", "objective": "无关任务", "items": []}
                await db.flush()
                target_run_id = target_run.id
                child_run_id = child_run.id
                unrelated_run_id = unrelated_run.id

                # 1) 同 owner_id 无关任务审计（包含敏感字段）— 严禁泄露！
                db.add_all(
                    [
                        AuditEvent(
                            tenant_id=1,
                            actor_id=1,
                            action="policy_quota_denied",
                            resource_type="run",
                            resource_id=unrelated_run_id,
                            details={
                                "api_key": "sk-unrelated-leak-999",
                                "token": "tok-unrelated-leak-999",
                                "secret": "sec-unrelated-leak-999",
                                "reason": "unrelated_task_must_not_appear",
                            },
                        ),
                        AuditEvent(
                            tenant_id=1,
                            actor_id=1,
                            action="root_budget_op_unknown",
                            resource_type=ROOT_BUDGET_OP_AUDIT_RESOURCE_TYPE,
                            resource_id=f"{unrelated_run_id}:112233445566",
                            details={"op_id": "op-unrelated", "secret": "sec-unrelated-budget"},
                        ),
                        AuditEvent(
                            tenant_id=1,
                            actor_id=1,
                            action="policy_user_credential_rotated",
                            resource_type="user",
                            resource_id="1",
                            details={"api_key": "sk-user-global-leak"},
                        ),
                    ]
                )

                # 2) 目标运行血缘内审计（主运行 + 子运行 + root_budget_op），含顶层与多层嵌套敏感键
                db.add_all(
                    [
                        AuditEvent(
                            tenant_id=1,
                            actor_id=1,
                            action="approval_policy_rejected",
                            resource_type="run",
                            resource_id=target_run_id,
                            details={
                                "reason": "high_risk_write_blocked",
                                "api_key": "sk-live-secret-123",
                                "token": "tok-plain-123",
                                "access_token": "tok-access-123",
                                "reserved_tokens": 100,
                                "nested": {
                                    "password": "db-password-plain",
                                    "authorization": "Bearer eyJ-live",
                                    "cookie": "sid=plain-cookie",
                                    "credential": "cred-plain",
                                    "private_key": "-----BEGIN PRIVATE KEY-----",
                                    "access_key": "AKIA-PLAIN-KEY",
                                    "client_secret": "client-secret-plain",
                                    "safe_note": "preserve-non-sensitive-field",
                                },
                                "items": [{"x-api-key": "header-key-plain", "total_tokens": 250}],
                            },
                        ),
                        AuditEvent(
                            tenant_id=1,
                            actor_id=1,
                            action="sandbox_quota_denied",
                            resource_type="run",
                            resource_id=child_run_id,
                            details={"reason": "child_sandbox_limit", "secret": "child-secret-plain"},
                        ),
                        AuditEvent(
                            tenant_id=1,
                            actor_id=1,
                            action="root_budget_op_unknown",
                            resource_type=ROOT_BUDGET_OP_AUDIT_RESOURCE_TYPE,
                            resource_id=f"{target_run_id}:aabbccddeeff",
                            details={"op_id": "op-target-unk", "reserved_tokens": 100, "token": "tok-budget-plain"},
                        ),
                    ]
                )
                for extra_i in range(6):
                    db.add(
                        AuditEvent(
                            tenant_id=1,
                            actor_id=1,
                            action="policy_check_rejected",
                            resource_type="run",
                            resource_id=target_run_id,
                            details={"seq": extra_i},
                        )
                    )

        assert DEFAULT_OPS_POLICY_AUDIT_LIMIT == 64

        async with sessions() as db:
            with tenant_scope(1):
                ops = await load_run_ops_diagnostics(
                    db,
                    target_run_id,
                    include_subtree=True,
                    policy_settings=policy_settings,
                )
                events = ops["blocking_policy_and_quota_limits"]["recent_policy_audit_events"]
                returned_res_ids = {ev["resource_id"] for ev in events}
                assert unrelated_run_id not in returned_res_ids
                assert f"{unrelated_run_id}:112233445566" not in returned_res_ids
                assert "1" not in returned_res_ids
                assert target_run_id in returned_res_ids
                assert child_run_id in returned_res_ids
                assert f"{target_run_id}:aabbccddeeff" in returned_res_ids

                # 严格验证全部敏感值彻底脱敏、绝不以明文出现在诊断结果中
                dumped = json.dumps(ops, ensure_ascii=False)
                for raw_secret in (
                    "sk-unrelated-leak-999",
                    "tok-unrelated-leak-999",
                    "sec-unrelated-leak-999",
                    "sec-unrelated-budget",
                    "sk-user-global-leak",
                    "sk-live-secret-123",
                    "tok-plain-123",
                    "tok-access-123",
                    "db-password-plain",
                    "Bearer eyJ-live",
                    "sid=plain-cookie",
                    "cred-plain",
                    "BEGIN PRIVATE KEY",
                    "AKIA-PLAIN-KEY",
                    "client-secret-plain",
                    "header-key-plain",
                    "child-secret-plain",
                    "tok-budget-plain",
                ):
                    assert raw_secret not in dumped, f"敏感明文泄露进运维诊断结果: {raw_secret}"

                main_ev = next(ev for ev in events if ev["action"] == "approval_policy_rejected")
                det = main_ev["details"]
                assert det["api_key"] == "***REDACTED***"
                assert det["token"] == "***REDACTED***"
                assert det["access_token"] == "***REDACTED***"
                assert det["reserved_tokens"] == 100
                assert det["reason"] == "high_risk_write_blocked"
                assert det["nested"]["password"] == "***REDACTED***"
                assert det["nested"]["authorization"] == "***REDACTED***"
                assert det["nested"]["cookie"] == "***REDACTED***"
                assert det["nested"]["credential"] == "***REDACTED***"
                assert det["nested"]["private_key"] == "***REDACTED***"
                assert det["nested"]["access_key"] == "***REDACTED***"
                assert det["nested"]["client_secret"] == "***REDACTED***"
                assert det["nested"]["safe_note"] == "preserve-non-sensitive-field"
                assert det["items"][0]["x-api-key"] == "***REDACTED***"
                assert det["items"][0]["total_tokens"] == 250

                # 验证 max_policy_audit_events 参数化与边界钳制
                ops_lim3 = await load_run_ops_diagnostics(
                    db,
                    target_run_id,
                    include_subtree=True,
                    max_policy_audit_events=3,
                )
                assert len(ops_lim3["blocking_policy_and_quota_limits"]["recent_policy_audit_events"]) == 3
                ops_lim0 = await load_run_ops_diagnostics(
                    db,
                    target_run_id,
                    include_subtree=True,
                    max_policy_audit_events=0,
                )
                assert len(ops_lim0["blocking_policy_and_quota_limits"]["recent_policy_audit_events"]) == 1

                # 共享 Agent 授权有效时 -> principal_active=True
                live_before = ops["blocking_policy_and_quota_limits"]["live_policy_limits"]
                assert live_before is not None
                assert live_before["principal_active"] is True
                assert live_before["principal_denial_reason"] is None

                # 另一事务撤销共享 Agent 的 ResourceGrant -> 复用同一 Session 也必须实时报 AGENT_REVOKED！
                async with sessions.begin() as revoke_db:
                    with tenant_scope(1):
                        g_row = await revoke_db.get(ResourceGrant, grant_id)
                        assert g_row is not None
                        g_row.is_deleted = g_row.id

                ops_after_revoke = await load_run_ops_diagnostics(
                    db,
                    target_run_id,
                    include_subtree=True,
                    policy_settings=policy_settings,
                )
                live_after = ops_after_revoke["blocking_policy_and_quota_limits"]["live_policy_limits"]
                assert live_after is not None
                assert live_after["principal_active"] is False
                assert live_after["principal_denial_reason"] == ToolAuthReason.AGENT_REVOKED.value
    finally:
        await engine.dispose()


# ===========================================================================
# Batch 5 专项验收 B：独立外部邮件网关（带外 SQLite）崩溃接管零重复发信闭环
# ===========================================================================


@pytest.mark.anyio
async def test_issue48_05_external_email_gateway_crash_takeover_zero_duplicate_send(
    tmp_path: Path,
) -> None:
    """独立带外外部业务服务（SimulatedProcurementEmailGateway，自有 SQLite 文件）端到端崩溃接管验证：
    Worker 1 获有效人工审批 -> 触发外部发信 -> 外部网关持久化落盘 1 封邮件 -> Worker 1 写回 Y-Point DB 回执前崩溃 ->
    Worker 2 接管 -> 封锁盲目重发 -> 核对外部网关回执（不重发）-> 人工/核对收敛为 SUCCEEDED 并完成任务 ->
    独立外部网关数据库严格仅存在 1 封邮件（零重复外部副作用）。
    """
    gateway_db_path = tmp_path / "external_email_gateway.db"
    gateway = SimulatedProcurementEmailGateway(gateway_db_path)
    yp_engine = create_test_sqlite_engine(tmp_path / "yp-i48-email-crash.db")
    sessions = async_sessionmaker(yp_engine, expire_on_commit=False)
    settings = AppSettings()

    try:
        # 1) 初始化采购运行 + Worker 1 认领 + 人工审批通过（有效 ApprovedActionEvidence）
        email_args = {
            "to": "bid-desk@east-coldchain.example",
            "subject": "华东区2026精密传感器入围中标通知书",
            "body": "贵司已通过合规复核并正式入围，请于48小时内确认签约。",
        }
        _, email_args_digest, _ = canonicalize_tool_arguments(email_args)
        email_spec = ToolSpec(
            definition=ToolDefinition(
                name="send_procurement_award_email",
                display_name="向外部供应商发送不可逆中标通知邮件",
                effect=ToolEffect.WRITE,
                recovery=RecoveryPolicy.MANUAL,
                call_kind=RunCallKind.TOOL,
            ),
            binding=ToolBinding(
                tool_name="send_procurement_award_email",
                decision=ToolAuthorizationDecision(
                    outcome=ToolAuthOutcome.REQUIRE_APPROVAL,
                    reason=ToolAuthReason.APPROVAL_REQUIRED,
                ),
                resource_type="external_email_gateway",
                resource_id="procurement-smtp-1",
                binding_version="external_email_gateway:send_procurement_award_email:v1",
            ),
            factory=None,
            enabled=lambda _run: True,
        )

        async with sessions.begin() as db:
            with tenant_scope(1):
                db.add_all(
                    [
                        Tenant(id=1, slug="t1-email-gw", name="T1 Email", status=1, is_deleted=0),
                        Admin(id=1, username="buyer_lead", password="x", role=UserRole.ADMIN, status=1, is_deleted=0),
                    ]
                )
                await db.flush()
                db.add(TenantMember(tenant_id=1, user_id=1))
                db.add(
                    AgentSession(
                        id="sess-email-crash",
                        owner_id=1,
                        thread_id="th-email-crash",
                        title="采购发信崩溃接管会话",
                    )
                )
                await db.flush()
                run = await create_run(
                    db,
                    1,
                    agent_temperature=Decimal("0.3"),
                    agent_system_prompt="你是采购发信专员。",
                    agent_max_output_tokens=256,
                    session_id="sess-email-crash",
                    thread_id="th-email-crash",
                    input_text="审批通过后向中标供应商发送唯一中标通知邮件",
                )
                w1_run = await claim_run(db, run.id, worker_id="w-email-1", lease_seconds=30)
                w1_attempt = attempt_from_run(w1_run)
                run_id = w1_run.id
                snap = await save_step_snapshot(
                    db,
                    thread_id=w1_run.thread_id,
                    run_id=run_id,
                    owner_id=1,
                    node_name="send_award_email",
                    step_index=1,
                    state=HarnessState(),
                    lease_token=w1_attempt.token,
                    tenant_id=1,
                )
                w1_run.checkpoint_id = snap.id
                step_id = snap.id

                facts = await resolve_run_policy_facts(db, w1_run, settings=settings, skip_agent_access=True)
                binding = build_action_binding_payload(
                    spec=email_spec,
                    principal=facts.principal,
                    args=email_args,
                    ttl_seconds=3600,
                )
                intr = await persist_interrupt(
                    db,
                    run_id,
                    w1_attempt,
                    step_id,
                    InterruptKind.TOOL_APPROVAL,
                    {"actions": [{"call_id": "call-award-email-1", "name": email_spec.name, "binding": binding}]},
                )
                intr.state = InterruptState.RESOLVED
                intr.resolution = {"approved": True, "decisions": ["approve"], "reviewer_id": 1}
                intr_id = intr.id
                await db.flush()

                # 人工审批通过后，Worker 1 重新认领运行并核验 ApprovedActionEvidence，然后获取不可逆发信动作派发权
                w1_resumed = await claim_run(db, run_id, worker_id="w-email-1", lease_seconds=30)
                w1_attempt = attempt_from_run(w1_resumed)
                approved_ev = ApprovedActionEvidence.from_binding_dict(intr_id, "call-award-email-1", binding)
                assert approved_ev is not None
                assert verify_action_approval_evidence(
                    approved_ev,
                    spec=email_spec,
                    principal=facts.principal,
                    args_digest=email_args_digest,
                )

                [planned_act] = await prepare_planned_tool_actions(
                    db,
                    tenant_id=1,
                    run_id=run_id,
                    committed_step_id=step_id,
                    items=[
                        PlannedToolActionInput(
                            step_seq=0,
                            tool_call_id="call-award-email-1",
                            tool_name=email_spec.name,
                            tool_version="v1",
                            args_digest=email_args_digest,
                            auth_ref=f"approval:{intr_id}",
                            effect=ToolEffect.WRITE.value,
                            recovery="irreversible",
                        )
                    ],
                )
                dispatched_act = await acquire_action_dispatch(
                    db,
                    planned_act.id,
                    attempt=w1_attempt,
                    auth_ref=f"approval:{intr_id}",
                )
                action_id = dispatched_act.id
                assert dispatched_act.state == ToolActionState.DISPATCHING.value

        # 2) Worker 1 调用外部邮件网关：外部服务持久化提交 1 封邮件，随后 Worker 1 在写回 Y-Point DB 前崩溃！
        class _SimulatedWorkerCrashBeforeReceipt(RuntimeError):
            pass

        def _worker1_invoke_and_crash() -> None:
            receipt = gateway.send_email(
                idempotency_key=action_id,
                to=email_args["to"],
                subject=email_args["subject"],
                body=email_args["body"],
            )
            assert receipt["status"] == "SENT"
            raise _SimulatedWorkerCrashBeforeReceipt("SIGKILL after external SMTP commit, before Y-Point DB receipt")

        with pytest.raises(_SimulatedWorkerCrashBeforeReceipt):
            _worker1_invoke_and_crash()

        # 验证崩溃后隔离状态：外部独立库已落盘 1 封邮件，Y-Point DB 仍停留在 DISPATCHING（未记录回执）
        assert SimulatedProcurementEmailGateway(gateway_db_path).sent_count() == 1
        async with sessions.begin() as db:
            with tenant_scope(1):
                crashed_act = await db.get(RunToolAction, action_id)
                assert crashed_act is not None and crashed_act.state == ToolActionState.DISPATCHING.value
                # 模拟 Worker 1 失联租约过期
                crashed_run = await db.get(AgentRun, run_id)
                assert crashed_run is not None
                crashed_run.lease_expires_at = shanghai_now(naive=True) - timedelta(seconds=60)

        # 3) Worker 2 故障转移接管：过期租约回退重排 -> 认领推进租约世代 -> 发现未决动作 -> 收敛为 UNKNOWN -> 严禁盲目重发 -> 核对外部回执完成
        async with sessions.begin() as db:
            with tenant_scope(1):
                orphaned = await db.get(AgentRun, run_id)
                assert orphaned is not None
                requeued = await requeue_orphaned_run_for_failover(db, orphaned)
                assert requeued is not None and requeued.state == RunState.QUEUED
                w2_run = await claim_run(db, run_id, worker_id="w-email-2", lease_seconds=60)
                w2_attempt = attempt_from_run(w2_run)
                assert w2_attempt.epoch > w1_attempt.epoch

                unresolved = await list_run_unresolved_actions(db, tenant_id=1, run_id=run_id)
                assert [a.id for a in unresolved] == [action_id]

                marked = await mark_dispatching_action_unknown(
                    db,
                    action_id,
                    tenant_id=1,
                    reason="worker1_crashed_before_receipt",
                )
                assert marked is True

                # 盲目重发原动作或以同参数新建重复动作均必须被 RunConflictError 拦截
                with pytest.raises(RunConflictError, match="禁止重复派发"):
                    await acquire_action_dispatch(db, action_id, attempt=w2_attempt)
                [dup_act] = await prepare_planned_tool_actions(
                    db,
                    tenant_id=1,
                    run_id=run_id,
                    committed_step_id=f"{step_id}-retry",
                    items=[
                        PlannedToolActionInput(
                            step_seq=0,
                            tool_call_id="call-award-email-dup",
                            tool_name=email_spec.name,
                            tool_version="v1",
                            args_digest=email_args_digest,
                            effect=ToolEffect.WRITE.value,
                            recovery="irreversible",
                        )
                    ],
                )
                with pytest.raises(RunConflictError, match="核对确认前禁止重复派发"):
                    await acquire_action_dispatch(db, dup_act.id, attempt=w2_attempt)
                dup_act.state = ToolActionState.REJECTED.value
                dup_act.result_ref = {"reason": "blocked_by_pending_unknown_external_action"}

        # 运维诊断必须可见该 UNKNOWN 不可逆外部动作
        async with sessions() as db:
            with tenant_scope(1):
                ops_mid = await load_run_ops_diagnostics(db, run_id, include_subtree=True)
                assert any(a["action_id"] == action_id for a in ops_mid["unknown_operations"]["tool_actions"])
                assert any(a["action_id"] == action_id for a in ops_mid["non_repeatable_external_actions"])

        # Worker 2 向独立外部网关查询回执（零重新调用 send_email！），并据此完成对账收敛与任务完结
        external_receipt = gateway.query_receipt(action_id)
        assert external_receipt is not None and external_receipt["status"] == "SENT"

        async with sessions.begin() as db:
            with tenant_scope(1):
                reconciled_act, superseded = await reconcile_unknown_action(
                    db,
                    action_id,
                    tenant_id=1,
                    outcome="confirm_succeeded",
                    reconciled_by=1,
                    evidence=external_receipt,
                    result_content=f"已通过外部邮件网关回执确认送达: {external_receipt['message_id']}",
                )
                assert superseded is None
                assert reconciled_act.state == ToolActionState.SUCCEEDED.value
                assert reconciled_act.external_receipt is not None
                assert reconciled_act.external_receipt["reconciliation"]["outcome"] == "confirm_succeeded"
                assert reconciled_act.external_receipt["reconciliation"]["evidence"]["message_id"] == external_receipt["message_id"]

                done_run = await complete_run(
                    db,
                    run_id,
                    w2_attempt,
                    final_text=f"中标通知邮件已核对送达（message_id={external_receipt['message_id']}），零重复发信。",
                )
                assert done_run.state == RunState.COMPLETED

        # 最终强断言：独立带外 SQLite 网关库中严格仅有 1 封已发邮件，且 send_email 仅被调用过 1 次！
        fresh_gateway = SimulatedProcurementEmailGateway(gateway_db_path)
        assert fresh_gateway.sent_count() == 1
        assert gateway.sent_count() == 1
        assert gateway.send_email_calls == 1
        async with sessions() as db:
            with tenant_scope(1):
                ops_final = await load_run_ops_diagnostics(db, run_id, include_subtree=True)
                assert ops_final["unknown_operations"]["tool_actions"] == []
                assert ops_final["current_objective"]["state"] == RunState.COMPLETED.value
        print(
            "\n[ISSUE48-EXT-EMAIL-GATEWAY] "
            f"gateway_db={gateway_db_path.name} sent_count={fresh_gateway.sent_count()} "
            f"send_calls={gateway.send_email_calls} message_id={external_receipt['message_id']} "
            "crash_takeover_reconciled=OK"
        )
    finally:
        await yp_engine.dispose()


# ===========================================================================
# Batch 5 专项验收 C：真实 PG16 10,000 次混合模型结算数据库基准
# （WAL 字节、JSONB 体积、2-Worker 行锁等待 p95/max、yp_audit_event EXPLAIN ANALYZE BUFFERS）
# ===========================================================================


@pytest.mark.slow
@pytest.mark.anyio
async def test_issue48_06_pg16_10000_settlements_wal_jsonb_lock_wait_and_explain() -> None:
    """在真实隔离 PG16 上执行 10,000 次真实混合模型结算（含 primary + compaction_summary + spilled UNKNOWN 迟到回执
    + 2-Worker 并发 FOR UPDATE 行锁竞争），实测 WAL 增量、JSONB 字节体积、行锁等待与 yp_audit_event 索引执行计划。"""
    async with isolated_postgres_db(
        "yp_i48_10k",
        pool_size=8,
        max_overflow=4,
        require_pg=False,
    ) as (pg_engine, sessions, _db_name):
        with system_cross_tenant_scope("i48_10k_seed"):
            async with sessions.begin() as db:
                db.add(Tenant(id=1, slug="t1-10k", name="T1 10K", status=1, is_deleted=0))
                db.add(Admin(id=1, username="u1_10k", password="x", role=UserRole.ADMIN, status=1, is_deleted=0))
                await db.flush()
                db.add(TenantMember(tenant_id=1, user_id=1))
                with tenant_scope(1):
                    root = await create_run(
                        db,
                        1,
                        agent_system_prompt="",
                        agent_max_output_tokens=None,
                        input_text="PG16-10K-MIXED-SETTLEMENTS",
                        run_settings=RunRuntimeSettings(
                            root_max_total_actions=50_000,
                            root_max_model_calls=50_000,
                            root_max_total_tokens=50_000_000,
                            max_pending_unknown_model_ops=500,
                        ),
                    )
                    claimed = await claim_run(db, root.id, worker_id="w-pg10k-main")
                    root_attempt = attempt_from_run(claimed)
                    root_run_id = claimed.id

        async with pg_engine.connect() as conn:
            start_lsn = (await conn.execute(text("SELECT pg_current_wal_lsn()"))).scalar_one()

        wall_t0 = time.perf_counter()
        spilled_unknown_count = 200
        assert spilled_unknown_count > MAX_HOT_UNKNOWN_MODEL_OPS
        bulk_mixed_count = 9_400
        concurrent_per_worker = 200
        total_expected_calls = spilled_unknown_count + bulk_mixed_count + concurrent_per_worker * 2
        assert total_expected_calls == 10_000

        # 1) 200 笔 UNKNOWN（超出 MAX_HOT_UNKNOWN_MODEL_OPS=64 溢出至 yp_audit_event）随后全部迟到回执真实结清（100 -> 30）
        spilled_ops: list[str] = []
        with tenant_scope(1):
            for chunk_start in range(0, spilled_unknown_count, 50):
                async with sessions.begin() as db:
                    for idx in range(chunk_start + 1, min(spilled_unknown_count, chunk_start + 50) + 1):
                        op_id = f"model:primary:{root_run_id}:{root_attempt.token}:{idx}"
                        spilled_ops.append(op_id)
                        ok, _, _ = await reserve_root_model_call(
                            db,
                            run_id=root_run_id,
                            op_id=op_id,
                            calls=1,
                            reserve_tokens=100,
                            role=ModelCallRole.PRIMARY.value,
                            attempt=root_attempt,
                            max_pending_unknown_model_ops=500,
                        )
                        assert ok is True
                        await mark_root_model_call_unknown(
                            db,
                            run_id=root_run_id,
                            op_id=op_id,
                            calls=1,
                            estimated_tokens=100,
                            role=ModelCallRole.PRIMARY.value,
                            attempt=root_attempt,
                        )
            for chunk_start in range(0, spilled_unknown_count, 50):
                async with sessions.begin() as db:
                    for op_id in spilled_ops[chunk_start : chunk_start + 50]:
                        await settle_root_model_usage(
                            db,
                            run_id=root_run_id,
                            op_id=op_id,
                            model_calls=1,
                            total_tokens=30,
                            role=ModelCallRole.PRIMARY.value,
                            attempt=root_attempt,
                        )

        # 2) 9,400 笔真实 PG16 混合结算（main primary + compaction_summary + subagent，穿插非顺序 op 触发 512 环缓冲淘汰）
        roles_cycle = (
            ModelCallRole.PRIMARY.value,
            ModelCallRole.COMPACTION_SUMMARY.value,
            ModelCallRole.SUBAGENT.value,
        )
        seq_cursor = spilled_unknown_count
        sample_nonseq_op: str | None = None
        with tenant_scope(1):
            for chunk_start in range(0, bulk_mixed_count, 100):
                async with sessions.begin() as db:
                    locked_root = (
                        await db.scalars(
                            select(AgentRun)
                            .where(AgentRun.id == root_run_id)
                            .with_for_update()
                            .execution_options(populate_existing=True)
                        )
                    ).one()
                    for offset in range(chunk_start, min(bulk_mixed_count, chunk_start + 100)):
                        role = roles_cycle[offset % len(roles_cycle)]
                        if offset % 17 == 0:
                            op_id = f"nonseq_pg10k:{offset}:{uuid4().hex[:8]}"
                            if sample_nonseq_op is None:
                                sample_nonseq_op = op_id
                        else:
                            seq_cursor += 1
                            op_id = f"model:{role}:{root_run_id}:{root_attempt.token}:{seq_cursor}"
                        ok_r, _, _ = await reserve_root_model_call(
                            db,
                            run_id=root_run_id,
                            op_id=op_id,
                            calls=1,
                            reserve_tokens=60,
                            role=role,
                            locked_root=locked_root,
                        )
                        assert ok_r is True
                        await settle_root_model_usage(
                            db,
                            run_id=root_run_id,
                            op_id=op_id,
                            model_calls=1,
                            total_tokens=40,
                            role=role,
                            locked_root=locked_root,
                        )

        # 3) 2-Worker 并发行锁竞争阶段（2 × 200 = 400 笔独立事务并发竞争同一根运行 FOR UPDATE 行锁，实测锁等待 p95/max ms）
        barrier = asyncio.Barrier(2)
        lock_wait_latencies_ms: list[float] = []

        async def _concurrent_settle_worker(worker_tag: str) -> None:
            await barrier.wait()
            local_latencies: list[float] = []
            with tenant_scope(1):
                for idx in range(1, concurrent_per_worker + 1):
                    role = ModelCallRole.PRIMARY.value if idx % 2 == 1 else ModelCallRole.COMPACTION_SUMMARY.value
                    op_id = f"model:{role}:{root_run_id}:conc_{worker_tag}:{idx}"
                    t_s0 = time.perf_counter()
                    async with sessions.begin() as db:
                        ok_c, _, _ = await reserve_root_model_call(
                            db,
                            run_id=root_run_id,
                            op_id=op_id,
                            calls=1,
                            reserve_tokens=60,
                            role=role,
                        )
                        assert ok_c is True
                        await settle_root_model_usage(
                            db,
                            run_id=root_run_id,
                            op_id=op_id,
                            model_calls=1,
                            total_tokens=50,
                            role=role,
                        )
                    local_latencies.append((time.perf_counter() - t_s0) * 1000.0)
            lock_wait_latencies_ms.extend(local_latencies)

        await asyncio.gather(_concurrent_settle_worker("w1"), _concurrent_settle_worker("w2"))

        # 重放第 1 笔迟到回执与第 1 笔已淘汰非顺序回执 -> 严格零二次计费
        assert sample_nonseq_op is not None
        with tenant_scope(1):
            async with sessions.begin() as db:
                await settle_root_model_usage(
                    db,
                    run_id=root_run_id,
                    op_id=spilled_ops[0],
                    model_calls=1,
                    total_tokens=999,
                    role=ModelCallRole.PRIMARY.value,
                )
                await settle_root_model_usage(
                    db,
                    run_id=root_run_id,
                    op_id=sample_nonseq_op,
                    model_calls=1,
                    total_tokens=888,
                    role=ModelCallRole.PRIMARY.value,
                )

        wall_elapsed_s = time.perf_counter() - wall_t0

        # 4) 采集真实 PG16 WAL、JSONB 字节大小、审计行数与 yp_audit_event EXPLAIN (ANALYZE, BUFFERS)
        expected_total_tokens = spilled_unknown_count * 30 + bulk_mixed_count * 40 + (concurrent_per_worker * 2) * 50
        with tenant_scope(1):
            async with sessions() as db:
                tracker_final = await load_root_budget_tracker(db, run_id=root_run_id)
                assert tracker_final is not None
                assert tracker_final.settled_model_calls == total_expected_calls
                assert tracker_final.settled_total_tokens == expected_total_tokens
                assert tracker_final.unknown_model_calls == 0
                assert tracker_final.unknown_model_tokens == 0
                assert tracker_final.spilled_unknown_model_ops_count == 0

        async with pg_engine.connect() as conn:
            end_lsn = (await conn.execute(text("SELECT pg_current_wal_lsn()"))).scalar_one()
            wal_bytes = int(
                (
                    await conn.execute(
                        text("SELECT pg_wal_lsn_diff(:end_lsn, :start_lsn)"),
                        {"end_lsn": end_lsn, "start_lsn": start_lsn},
                    )
                ).scalar_one()
            )
            jsonb_bytes = int(
                (
                    await conn.execute(
                        text("SELECT octet_length(CAST(root_budget_state AS text)) FROM yp_agent_run WHERE id = :rid"),
                        {"rid": root_run_id},
                    )
                ).scalar_one()
            )
            audit_rows_total = int(
                (
                    await conn.execute(
                        text("SELECT COUNT(*) FROM yp_audit_event WHERE tenant_id = 1 AND resource_type = :rtype"),
                        {"rtype": ROOT_BUDGET_OP_AUDIT_RESOURCE_TYPE},
                    )
                ).scalar_one()
            )

        async with pg_engine.connect() as conn:
            await (await conn.execution_options(isolation_level="AUTOCOMMIT")).execute(
                text("VACUUM ANALYZE yp_audit_event")
            )

        target_sha = hashlib.sha256(sample_nonseq_op.encode("utf-8")).hexdigest()
        target_res_id = f"{root_run_id}:{target_sha[:36]}"
        explain_audit_sql = (
            "EXPLAIN (ANALYZE, BUFFERS, FORMAT JSON) "
            "SELECT subject_hash, details FROM yp_audit_event "
            "WHERE tenant_id = :tid AND action = :act AND resource_type = :rtype "
            "AND resource_id = :res_id AND is_deleted = 0"
        )
        async with pg_engine.connect() as conn:
            raw_audit_plan = (
                await conn.execute(
                    text(explain_audit_sql),
                    {
                        "tid": 1,
                        "act": ROOT_BUDGET_OP_AUDIT_ACTION,
                        "rtype": ROOT_BUDGET_OP_AUDIT_RESOURCE_TYPE,
                        "res_id": target_res_id,
                    },
                )
            ).scalar_one()
            await conn.rollback()
        audit_plan_obj = raw_audit_plan[0] if isinstance(raw_audit_plan, list) else json.loads(raw_audit_plan)[0]
        audit_plan_stats = _extract_pg_plan_stats(audit_plan_obj["Plan"])
        audit_exec_ms = float(audit_plan_obj.get("Execution Time") or 0.0)
        shared_hit = int(audit_plan_obj["Plan"].get("Shared Hit Blocks") or 0)
        shared_read = int(audit_plan_obj["Plan"].get("Shared Read Blocks") or 0)

        p50_lock_ms = _percentile(lock_wait_latencies_ms, 0.50)
        p95_lock_ms = _percentile(lock_wait_latencies_ms, 0.95)
        max_lock_ms = max(lock_wait_latencies_ms, default=0.0)

        assert jsonb_bytes < 25_000, f"PG16 root_budget_state JSONB 超出 25,000B 上限: {jsonb_bytes} B"
        assert wal_bytes > 0
        assert audit_rows_total >= total_expected_calls
        assert len(lock_wait_latencies_ms) == concurrent_per_worker * 2

        bench_10k_report = {
            "backend": "postgresql_16_isolated_temp_db",
            "total_settlements": total_expected_calls,
            "spilled_unknown_reconciled": spilled_unknown_count,
            "bulk_mixed_settlements": bulk_mixed_count,
            "concurrent_2worker_settlements": concurrent_per_worker * 2,
            "wall_clock_seconds": round(wall_elapsed_s, 3),
            "wal_bytes": wal_bytes,
            "wal_mib": round(wal_bytes / (1024 * 1024), 2),
            "final_root_budget_jsonb_bytes": jsonb_bytes,
            "yp_audit_event_rows": audit_rows_total,
            "concurrent_2worker_lock_wait_ms": {
                "p50": round(p50_lock_ms, 3),
                "p95": round(p95_lock_ms, 3),
                "max": round(max_lock_ms, 3),
            },
            "yp_audit_event_explain": {
                "plan_nodes": audit_plan_stats["node_types"],
                "index_names": audit_plan_stats["index_names"],
                "execution_ms": round(audit_exec_ms, 3),
                "shared_hit_blocks": shared_hit,
                "shared_read_blocks": shared_read,
                "rows_removed_by_filter": audit_plan_stats["rows_removed_by_filter"],
            },
        }
        print(f"\n[ISSUE48-PG16-10K-SETTLEMENT] {json.dumps(bench_10k_report, ensure_ascii=False)}")
