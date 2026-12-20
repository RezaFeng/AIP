# -*- coding: utf-8 -*-
"""A4 验收测试：并发交付物配额竞争与恢复清理、MCP/授权实时撤权（含过期审批）、以及数值治理 SSOT 不变量。"""

from __future__ import annotations

import asyncio
from datetime import timedelta
from decimal import Decimal
import json
from pathlib import Path
from typing import Any

from pydantic_ai.messages import ToolCallPart
from pydantic_ai.models.test import TestModel
from pydantic_ai.tools import RunContext
from pydantic_ai.usage import RunUsage
import pytest
from sqlalchemy import select
from sqlalchemy.ext.asyncio import async_sessionmaker

from app.core.concurrency import RootUsageBudgetTracker
from app.core.context_budget import (
    DEFAULT_COMPACTION_POLICY,
    DEFAULT_CONTEXT_WINDOW,
    MAX_PROTOCOL_INPUT_CHARS,
)
from app.core.credentials import encrypt_credentials
from app.core.enums.artifact import ArtifactOrigin, ArtifactState, ArtifactVisibility
from app.core.enums.governance import GranteeType, ResourceType, TenantMemberStatus
from app.core.enums.mcp import McpAuthType, McpSelectionMode, McpTransport, McpUserBindingMode
from app.core.enums.run import RunCallFailure, RunEventType, RunState
from app.core.enums.tool import (
    RecoveryPolicy,
    ToolActionDomain,
    ToolApprovalMode,
    ToolAuthOutcome,
    ToolAuthReason,
    ToolEffect,
)
from app.core.settings import AppSettings, ArtifactStorageSettings, CodeSandboxSettings, RunRuntimeSettings
from app.core.tenant import tenant_scope
from app.models.agent import AgentConfig
from app.models.artifact import Artifact
from app.models.auth import Admin
from app.models.base import shanghai_now
from app.models.governance import ResourceGrant
from app.models.mcp import AgentMcpConnection, McpConnection, McpConnectionTool, McpUserCredential, RunMcpTool
from app.models.run import AgentRun, AgentRunEvent
from app.models.session import AgentSession
from app.models.tenant import Tenant, TenantMember
from app.services.artifacts import store as artifact_store
from app.services.artifacts.codecs import ArtifactQuotaExceededError
from app.services.artifacts.store import (
    build_publication_key,
    promote_pending_run_artifacts,
    save_deliverable_text,
    stage_generated_artifact,
)
from app.services.auth.approvals import (
    ApprovedActionEvidence,
    build_action_binding_payload,
    canonicalize_tool_arguments,
    verify_action_approval_evidence,
)
from app.services.auth.authorization import (
    compose_tool_authorization,
    register_resource_fact_resolver,
    resolve_run_policy_facts,
)
from app.services.auth.delegation import (
    ToolDefinition,
    resolve_delegation_limits,
)
from app.services.mcp.bindings import mcp_model_tool_name, snapshot_run_mcp_tools
from app.services.mcp.tool_source import (
    McpToolSource,
    _load_active_user_credentials,
    _mcp_session_grant_candidates,
    mcp_session_grant_token,
    resolve_mcp_tool_facts,
)
from app.services.runtime.attempts import claim_run
from app.services.runtime.finalization import complete_run
from app.services.runtime.lifecycle import create_run
from app.core.execution import attempt_from_run
from app.services.tools.bindings import ToolContext, ToolSourceContext, bind_tool_context
from app.services.tools.builtin.workspace import ArtifactPublishLimits
from app.services.tools.definitions import ToolNotSentError
from app.services.tools.invocation import run_governed_tool_call
from app.services.worker.admission import FairSchedulingPolicy
from tests.support.s3 import InMemoryS3Client
from tests.support.v2 import create_test_sqlite_engine


def _mark_mcp_published(conn: McpConnection) -> McpConnection:
    conn.published_version = conn.version
    conn.published_snapshot = {
        "name": conn.name,
        "config": dict(conn.config or {}),
        "enabled": bool(conn.enabled),
        "share_credentials": bool(conn.share_credentials),
        "approval_mode": conn.approval_mode,
    }
    conn.published_encrypted_credentials = conn.encrypted_credentials
    return conn


async def _seed_tenant_and_users(
    sessions: async_sessionmaker,
    *,
    quota_policy: dict[str, Any] | None = None,
    governance_policy: dict[str, Any] | None = None,
) -> None:
    async with sessions.begin() as db:
        tenant = await db.get(Tenant, 1)
        if tenant is None:
            tenant = Tenant(
                id=1,
                slug="a4-tenant",
                name="A4 Tenant",
                status=1,
                is_deleted=0,
                quota_policy=quota_policy or {},
                governance_policy=governance_policy or {},
            )
            db.add(tenant)
        else:
            tenant.quota_policy = quota_policy or {}
            tenant.governance_policy = governance_policy or {}
            tenant.status = 1
            tenant.is_deleted = 0
        for uid, uname, role in ((1, "a4_owner", "admin"), (2, "a4_user", "user")):
            if await db.get(Admin, uid) is None:
                db.add(Admin(id=uid, username=uname, password="x", role=role, status=1, is_deleted=0))
            member = await db.scalar(
                select(TenantMember).where(TenantMember.tenant_id == 1, TenantMember.user_id == uid)
            )
            if member is None:
                db.add(
                    TenantMember(
                        tenant_id=1,
                        user_id=uid,
                        member_status=TenantMemberStatus.ACTIVE.value,
                        is_deleted=0,
                    )
                )
        if await db.get(AgentSession, "sess-a4") is None:
            db.add(AgentSession(id="sess-a4", tenant_id=1, owner_id=2, thread_id="th-a4", title="A4 Session"))


@pytest.mark.anyio
async def test_promote_pending_deduplicates_auto_against_concurrent_explicit_ready(tmp_path: Path) -> None:
    """并发 present_files (explicit:...) 与自动扫描 (auto:<ckpt>:*) 命中同一 source_path 时，绝不晋升双份 READY 交付物。"""
    engine = create_test_sqlite_engine(tmp_path / "a4-promote-dedup.db")
    sessions = async_sessionmaker(engine, expire_on_commit=False)
    try:
        with tenant_scope(1):
            await _seed_tenant_and_users(sessions)
            async with sessions.begin() as db:
                run = await create_run(
                    db,
                    2,
                    thread_id="th-a4",
                    session_id="sess-a4",
                    agent_system_prompt="",
                    agent_max_output_tokens=None,
                    input_text="dedup race",
                )
                run.checkpoint_id = "ckpt-win-001"
                run.state = RunState.COMPLETED
                now = shanghai_now(naive=True)

                # 1) 并发显式 present_files 已提交 READY
                db.add(
                    Artifact(
                        id="art-explicit-ready",
                        tenant_id=1,
                        owner_id=2,
                        run_id=run.id,
                        filename="report.md",
                        media_type="text/markdown",
                        byte_size=24,
                        sha256="1" * 64,
                        storage_key="runs/explicit/report.md",
                        source=ArtifactOrigin.GENERATED,
                        visibility=ArtifactVisibility.DELIVERABLE.value,
                        source_path="output/report.md",
                        publication_key=build_publication_key("report.md", action_id="act-exp-1"),
                        state=ArtifactState.READY,
                        is_deleted=0,
                        status=1,
                    )
                )
                # 2) 同一 source_path 的 auto:<win>:* PENDING（内容漂移或一致均须去重，不得晋升双份 READY）
                db.add(
                    Artifact(
                        id="art-auto-dup-pending",
                        tenant_id=1,
                        owner_id=2,
                        run_id=run.id,
                        filename="report.md",
                        media_type="text/markdown",
                        byte_size=28,
                        sha256="2" * 64,
                        storage_key="runs/auto/report.md",
                        source=ArtifactOrigin.GENERATED,
                        visibility=ArtifactVisibility.DELIVERABLE.value,
                        source_path="output/report.md",
                        publication_key=build_publication_key(
                            "report.md",
                            checkpoint_id=run.checkpoint_id,
                            source_path="output/report.md",
                        ),
                        state=ArtifactState.PENDING,
                        is_deleted=0,
                        status=1,
                    )
                )
                # 3) 另一独立路径的 auto:<win>:* PENDING 应正常晋升 READY
                db.add(
                    Artifact(
                        id="art-auto-extra-pending",
                        tenant_id=1,
                        owner_id=2,
                        run_id=run.id,
                        filename="extra.md",
                        media_type="text/markdown",
                        byte_size=16,
                        sha256="3" * 64,
                        storage_key="runs/auto/extra.md",
                        source=ArtifactOrigin.GENERATED,
                        visibility=ArtifactVisibility.DELIVERABLE.value,
                        source_path="output/extra.md",
                        publication_key=build_publication_key(
                            "extra.md",
                            checkpoint_id=run.checkpoint_id,
                            source_path="output/extra.md",
                        ),
                        state=ArtifactState.PENDING,
                        is_deleted=0,
                        status=1,
                    )
                )
                await db.flush()
                await promote_pending_run_artifacts(db, run, now)

            async with sessions() as db:
                ready_rows = list(
                    (
                        await db.scalars(
                            select(Artifact).where(
                                Artifact.run_id == run.id,
                                Artifact.state == ArtifactState.READY,
                                Artifact.is_deleted == 0,
                            )
                        )
                    ).all()
                )
                dup_row = await db.get(Artifact, "art-auto-dup-pending")
                events = list(
                    (
                        await db.scalars(
                            select(AgentRunEvent).where(
                                AgentRunEvent.run_id == run.id,
                                AgentRunEvent.event_type == RunEventType.ARTIFACT_PUBLISHED,
                            )
                        )
                    ).all()
                )
            assert sorted(a.id for a in ready_rows) == ["art-auto-extra-pending", "art-explicit-ready"]
            assert dup_row is not None and dup_row.state == ArtifactState.DELETED and dup_row.is_deleted == 1
            assert [e.artifact_id for e in events] == ["art-auto-extra-pending"]
    finally:
        await engine.dispose()


@pytest.mark.anyio
async def test_promote_pending_enforces_live_tightened_tenant_artifact_limits(tmp_path: Path) -> None:
    """租户在暂存后收紧交付物配额或并发 present_files 占用额度后，promote_pending_run_artifacts 必须重审实时上限，绝不越限晋升。"""
    engine = create_test_sqlite_engine(tmp_path / "a4-promote-quota.db")
    sessions = async_sessionmaker(engine, expire_on_commit=False)
    try:
        with tenant_scope(1):
            await _seed_tenant_and_users(
                sessions,
                quota_policy={
                    "artifact_max_file_bytes": 100,
                    "artifact_max_total_bytes": 200,
                    "artifact_max_file_count": 5,
                },
            )
            async with sessions.begin() as db:
                run = await create_run(
                    db,
                    2,
                    thread_id="th-a4",
                    session_id="sess-a4",
                    agent_system_prompt="",
                    agent_max_output_tokens=None,
                    input_text="quota tighten race",
                )
                run.checkpoint_id = "ckpt-win-002"
                run.state = RunState.COMPLETED
                now = shanghai_now(naive=True)

                # 并发显式已发布 18 B
                db.add(
                    Artifact(
                        id="art-exp-18",
                        tenant_id=1,
                        owner_id=2,
                        run_id=run.id,
                        filename="exp.txt",
                        media_type="text/plain",
                        byte_size=18,
                        sha256="a" * 64,
                        storage_key="runs/q/exp.txt",
                        source=ArtifactOrigin.GENERATED,
                        visibility=ArtifactVisibility.DELIVERABLE.value,
                        source_path="output/exp.txt",
                        publication_key=build_publication_key("exp.txt", action_id="act-18"),
                        state=ArtifactState.READY,
                        is_deleted=0,
                        status=1,
                    )
                )
                # 暂存期（宽松配额）落盘的 3 个 PENDING：50B 超单文件、20B 合规、25B 超总额/数量
                for idx, (art_id, fname, size) in enumerate(
                    (
                        ("art-p-oversize", "oversize.txt", 50),
                        ("art-p-ok", "ok.txt", 20),
                        ("art-p-over-total", "over_total.txt", 25),
                    ),
                    start=1,
                ):
                    db.add(
                        Artifact(
                            id=art_id,
                            tenant_id=1,
                            owner_id=2,
                            run_id=run.id,
                            filename=fname,
                            media_type="text/plain",
                            byte_size=size,
                            sha256=str(idx) * 64,
                            storage_key=f"runs/q/{fname}",
                            source=ArtifactOrigin.GENERATED,
                            visibility=ArtifactVisibility.DELIVERABLE.value,
                            source_path=f"output/{fname}",
                            publication_key=build_publication_key(
                                fname,
                                checkpoint_id=run.checkpoint_id,
                                source_path=f"output/{fname}",
                            ),
                            state=ArtifactState.PENDING,
                            is_deleted=0,
                            status=1,
                            create_time=now + timedelta(seconds=idx),
                        )
                    )
                # 晋升前租户实时收紧配额：单文件 30 B、总额 40 B、数量 2
                tenant = await db.get(Tenant, 1)
                assert tenant is not None
                tenant.quota_policy = {
                    "artifact_max_file_bytes": 30,
                    "artifact_max_total_bytes": 40,
                    "artifact_max_file_count": 2,
                }
                await db.flush()
                await promote_pending_run_artifacts(db, run, now)

            async with sessions() as db:
                ready_rows = list(
                    (
                        await db.scalars(
                            select(Artifact).where(
                                Artifact.run_id == run.id,
                                Artifact.state == ArtifactState.READY,
                                Artifact.is_deleted == 0,
                            )
                        )
                    ).all()
                )
                oversize_row = await db.get(Artifact, "art-p-oversize")
                over_total_row = await db.get(Artifact, "art-p-over-total")
            assert sorted(a.id for a in ready_rows) == ["art-exp-18", "art-p-ok"]
            assert len(ready_rows) <= 2
            assert sum(int(a.byte_size or 0) for a in ready_rows) == 38 <= 40
            assert oversize_row is not None and oversize_row.state == ArtifactState.DELETED and oversize_row.is_deleted == 1
            assert over_total_row is not None and over_total_row.state == ArtifactState.DELETED and over_total_row.is_deleted == 1
    finally:
        await engine.dispose()


@pytest.mark.anyio
async def test_recovery_staging_purges_stale_checkpoint_pending_before_quota_check(
    tmp_path: Path,
    fake_s3: InMemoryS3Client,
) -> None:
    """崩溃恢复重跑在 replace_pending=True & checkpoint_id 生效时，须在核配额前清理旧 checkpoint 遗留的 auto:* PENDING。"""
    engine = create_test_sqlite_engine(tmp_path / "a4-recovery-purge.db")
    sessions = async_sessionmaker(engine, expire_on_commit=False)
    art_settings = ArtifactStorageSettings(s3_bucket="test-a4-rec", s3_prefix="y-point/artifacts/")
    fake_s3.create_bucket(Bucket=art_settings.s3_bucket)
    try:
        with tenant_scope(1):
            await _seed_tenant_and_users(
                sessions,
                quota_policy={
                    "artifact_max_file_bytes": 32,
                    "artifact_max_total_bytes": 32,
                    "artifact_max_file_count": 1,
                },
            )
            async with sessions.begin() as db:
                run = await create_run(
                    db,
                    2,
                    thread_id="th-a4",
                    session_id="sess-a4",
                    agent_system_prompt="",
                    agent_max_output_tokens=None,
                    input_text="recovery purge",
                )
                claimed = await claim_run(db, run.id, worker_id="w-a4-1")
                assert claimed is not None
                run_id = claimed.id
                lease_token = claimed.lease_token or ""
                lease_epoch = int(claimed.lease_epoch or 0)

            # Attempt 1 暂存旧 checkpoint 的 24 B 文件（恰好占满 count=1 / total=32）后崩溃
            stale = await stage_generated_artifact(
                sessions,
                run_id,
                2,
                lease_token,
                "result.txt",
                b"A" * 24,
                publish_ready=False,
                replace_pending=True,
                source_path="output/result.txt",
                checkpoint_id="ckpt-crashed-attempt-1",
                expected_lease_epoch=lease_epoch,
                max_single_bytes=32,
                max_total_bytes=32,
                max_file_count=1,
                settings=art_settings,
            )
            assert stale.state == ArtifactState.PENDING

            # Attempt 2 恢复并使用新 checkpoint 重新暂存 24 B 文件：不得被旧 attempt 遗留 PENDING 误触发 ArtifactQuotaExceededError
            fresh = await stage_generated_artifact(
                sessions,
                run_id,
                2,
                lease_token,
                "result.txt",
                b"B" * 24,
                publish_ready=False,
                replace_pending=True,
                source_path="output/result.txt",
                checkpoint_id="ckpt-recovered-attempt-2",
                expected_lease_epoch=lease_epoch,
                max_single_bytes=32,
                max_total_bytes=32,
                max_file_count=1,
                settings=art_settings,
            )
            assert fresh.id != stale.id
            assert fresh.state == ArtifactState.PENDING

            async with sessions() as db:
                stale_row = await db.get(Artifact, stale.id)
                fresh_row = await db.get(Artifact, fresh.id)
            assert stale_row is not None and stale_row.state == ArtifactState.DELETED and stale_row.is_deleted == 1
            assert fresh_row is not None and fresh_row.state == ArtifactState.PENDING and fresh_row.is_deleted == 0
    finally:
        await engine.dispose()


@pytest.mark.anyio
async def test_save_deliverable_text_enforces_explicit_and_tenant_publish_limits(
    tmp_path: Path,
    fake_s3: InMemoryS3Client,
) -> None:
    """save_deliverable_text 必须同时执行显式传入的 ArtifactPublishLimits 与实时租户配额约束。"""
    engine = create_test_sqlite_engine(tmp_path / "a4-save-text-limits.db")
    sessions = async_sessionmaker(engine, expire_on_commit=False)
    art_settings = ArtifactStorageSettings(s3_bucket="test-a4-text", s3_prefix="y-point/artifacts/")
    fake_s3.create_bucket(Bucket=art_settings.s3_bucket)
    try:
        with tenant_scope(1):
            await _seed_tenant_and_users(
                sessions,
                quota_policy={
                    "artifact_max_file_bytes": 40,
                    "artifact_max_total_bytes": 60,
                    "artifact_max_file_count": 2,
                },
            )
            async with sessions.begin() as db:
                run = await create_run(
                    db,
                    2,
                    thread_id="th-a4",
                    session_id="sess-a4",
                    agent_system_prompt="",
                    agent_max_output_tokens=None,
                    input_text="save deliverable text",
                )
                run_id = run.id

            # 1) 显式 max_single_bytes 收窄拦截
            async with sessions.begin() as db:
                with pytest.raises(ArtifactQuotaExceededError):
                    await save_deliverable_text(
                        db,
                        run_id=run_id,
                        owner_id=2,
                        filename="too_big_explicit.md",
                        text="x" * 20,
                        settings=art_settings,
                        max_single_bytes=10,
                    )

            # 2) 未传显式参数时自动受租户实时 quota_policy（40 B）拦截
            async with sessions.begin() as db:
                with pytest.raises(ArtifactQuotaExceededError):
                    await save_deliverable_text(
                        db,
                        run_id=run_id,
                        owner_id=2,
                        filename="too_big_tenant.md",
                        text="y" * 45,
                        settings=art_settings,
                    )

            # 3) 写入 2 份合规文件（25 B + 25 B = 50 B <= 60 B, count=2），第 3 份触及 count=2 上限被拒
            async with sessions.begin() as db:
                first = await save_deliverable_text(
                    db,
                    run_id=run_id,
                    owner_id=2,
                    filename="part1.md",
                    text="a" * 25,
                    settings=art_settings,
                    publish_limits=ArtifactPublishLimits(max_single_bytes=40, max_total_bytes=60, max_file_count=2),
                )
                assert first["byte_size"] == 25
                second = await save_deliverable_text(
                    db,
                    run_id=run_id,
                    owner_id=2,
                    filename="part2.md",
                    text="b" * 25,
                    settings=art_settings,
                )
                assert second["byte_size"] == 25

            async with sessions.begin() as db:
                with pytest.raises(ArtifactQuotaExceededError):
                    await save_deliverable_text(
                        db,
                        run_id=run_id,
                        owner_id=2,
                        filename="part3_over_count.md",
                        text="c" * 5,
                        settings=art_settings,
                    )
    finally:
        await engine.dispose()


@pytest.mark.anyio
async def test_mcp_disabled_user_credential_never_leaks_and_blocks_before_dispatch(tmp_path: Path) -> None:
    """MCP 个人凭据被停用（status=0, is_deleted=0）后：
    1) _load_active_user_credentials 与 mcp_session_grant_token 绝不泄露失效凭据；
    2) resolve_mcp_tool_facts 返回 credentials_available=False (CREDENTIALS_UNAVAILABLE)；
    3) run_governed_tool_call 在派发/预留根预算之前拒绝执行（零预算消耗、零远端调用）。
    """
    engine = create_test_sqlite_engine(tmp_path / "a4-mcp-cred-revoke.db")
    sessions = async_sessionmaker(engine, expire_on_commit=False)
    register_resource_fact_resolver("mcp_connection", resolve_mcp_tool_facts)
    settings = AppSettings()
    try:
        with tenant_scope(1):
            await _seed_tenant_and_users(sessions)
            async with sessions.begin() as db:
                conn = _mark_mcp_published(
                    McpConnection(
                        id=501,
                        tenant_id=1,
                        owner_id=1,
                        name="UserSecretMcp",
                        version=1,
                        config={
                            "transport": McpTransport.STREAMABLE_HTTP.value,
                            "url": "https://mcp.a4.invalid/mcp",
                            "auth_type": McpAuthType.BEARER.value,
                            "headers": {},
                            "user_binding_mode": McpUserBindingMode.USER_SECRET.value,
                            "propagate_user_identity": False,
                        },
                        encrypted_credentials=None,
                        enabled=True,
                        approval_mode=ToolApprovalMode.AUTO_APPROVE.value,
                        share_credentials=False,
                        is_deleted=0,
                        status=1,
                    )
                )
                tool = McpConnectionTool(
                    id=601,
                    connection_id=501,
                    remote_name="query_orders",
                    description="查询订单",
                    input_schema={"type": "object", "properties": {"q": {"type": "string"}}},
                    annotations={"readOnlyHint": True},
                    effect=ToolEffect.READ.value,
                    enabled=True,
                    is_deleted=0,
                    status=1,
                )
                agent = AgentConfig(id=701, tenant_id=1, owner_id=2, name="订单助手", is_deleted=0, status=1)
                cred = McpUserCredential(
                    id=801,
                    tenant_id=1,
                    connection_id=501,
                    user_id=2,
                    encrypted_user_credentials=encrypt_credentials("secret-user2-v1", {}),
                    version=1,
                    is_deleted=0,
                    status=1,
                )
                db.add_all([conn, tool, agent, cred])
                db.add(
                    ResourceGrant(
                        tenant_id=1,
                        resource_type=ResourceType.MCP_CONNECTION.value,
                        resource_id=501,
                        grantee_type=GranteeType.TENANT.value,
                        grantee_id="1",
                        granted_by_user_id=1,
                    )
                )
                await db.flush()
                db.add(
                    AgentMcpConnection(
                        tenant_id=1,
                        agent_id=701,
                        connection_id=501,
                        selection_mode=McpSelectionMode.ALL.value,
                        allowed_tool_names=[],
                        approval_mode=ToolApprovalMode.INHERIT.value,
                        is_deleted=0,
                        status=1,
                    )
                )
                run = await create_run(
                    db,
                    2,
                    thread_id="th-a4",
                    session_id="sess-a4",
                    agent_id=701,
                    agent_config_version=1,
                    agent_temperature=Decimal("0.7"),
                    agent_system_prompt="",
                    agent_max_output_tokens=None,
                    input_text="mcp cred test",
                )
                claimed = await claim_run(db, run.id, worker_id="w-a4-mcp")
                assert claimed is not None
                await snapshot_run_mcp_tools(db, claimed.id, agent_id=701, actor_id=2)

            source = McpToolSource()
            async with sessions() as db:
                src_ctx = ToolSourceContext(sessions=sessions, model=None, settings=settings)
                specs = await source.specs(db, claimed, context=src_ctx)
                assert len(specs) == 1
                spec = specs[0]
                assert ":ucred:801:v1" in (spec.binding.credential_ref or "")

            # 停用个人凭据（status=0, 保持 is_deleted=0 模拟停用而非硬删）
            async with sessions.begin() as db:
                row_cred = await db.get(McpUserCredential, 801)
                assert row_cred is not None
                row_cred.status = 0

            async with sessions() as db:
                # 1) _load_active_user_credentials 不得返回 status=0 的凭据
                active_creds = await _load_active_user_credentials(db, {(501, 2)})
                assert active_creds == {}

                # 2) 会话放行候选与 token 均不得包含已停用个人凭据的连接
                candidates = await _mcp_session_grant_candidates(db, claimed, settings.run)
                assert mcp_model_tool_name(501, "query_orders") not in candidates
                disabled_cred = await db.get(McpUserCredential, 801)
                live_conn = await db.get(McpConnection, 501)
                assert disabled_cred is not None and live_conn is not None
                run_mcp_row = await db.scalar(select(RunMcpTool).where(RunMcpTool.run_id == claimed.id))
                assert run_mcp_row is not None
                assert mcp_session_grant_token(claimed, run_mcp_row, live_conn, settings.run, user_credential=disabled_cred) is None

                # 3) resolve_mcp_tool_facts 必须返回 credentials_available=False + CREDENTIALS_UNAVAILABLE
                facts = await resolve_run_policy_facts(db, claimed, settings=settings, skip_agent_access=True)
                res_fact = await resolve_mcp_tool_facts(
                    db,
                    claimed,
                    spec,
                    facts=facts,
                    settings=settings,
                    tool_call_id="tc-revoked-1",
                    request_call_id="tc-revoked-1",
                    lease_token=claimed.lease_token or "",
                    session_allowed_names=frozenset(),
                    approved_call_ids=frozenset(),
                )
                assert res_fact.credentials_available is False
                assert res_fact.resource_denial_reason == ToolAuthReason.CREDENTIALS_UNAVAILABLE

            # 4) 经 run_governed_tool_call 调用：在派发前拒绝、零远端执行、零根预算消耗
            remote_called = False

            async def _handler(_args: dict[str, Any]) -> str:
                nonlocal remote_called
                remote_called = True
                return "should-not-run"

            result = await run_governed_tool_call(
                sessions=sessions,
                run_id=claimed.id,
                owner_id=2,
                lease_token=claimed.lease_token or "",
                settings=settings,
                call=ToolCallPart(
                    tool_name=spec.name,
                    args={"q": "latest"},
                    tool_call_id="tc-revoked-1",
                ),
                args={"q": "latest"},
                handler=_handler,
                spec=spec,
                active_skill_allowed=None,
                managed_tool_names=frozenset({spec.name}),
                session_allowed_names=frozenset(),
                approved_call_ids=set(),
                tool_call_semaphore=asyncio.Semaphore(2),
                tool_timeout_seconds=30,
                batch_size=1,
                action_batch_size=1,
                control_plane=False,
            )
            payload = json.loads(str(result))
            assert payload["blocked"] is True
            assert payload["reason"] == ToolAuthReason.CREDENTIALS_UNAVAILABLE.value
            assert remote_called is False

            async with sessions() as db:
                refreshed = await db.get(AgentRun, claimed.id)
                assert refreshed is not None
                tracker = RootUsageBudgetTracker.from_dict(refreshed.root_budget_state)
                assert tracker.committed_and_reserved == 0
    finally:
        await engine.dispose()


@pytest.mark.anyio
async def test_mcp_resolve_headers_rejects_mid_session_user_secret_revocation_and_rotation(tmp_path: Path) -> None:
    """运行开始时持有个人凭据的 MCP 工具集：
    1) 会话中撤销/停用个人凭据 -> resolve_headers(for_run) 立即抛 PermissionError；
    2) 会话中轮换个人凭据而既有连接仍持旧请求头 -> process_tool_call 失败关闭抛 ToolNotSentError，绝不透传旧令牌。
    """
    engine = create_test_sqlite_engine(tmp_path / "a4-mcp-headers-revoke.db")
    sessions = async_sessionmaker(engine, expire_on_commit=False)
    settings = AppSettings()
    try:
        with tenant_scope(1):
            await _seed_tenant_and_users(sessions)
            async with sessions.begin() as db:
                conn = _mark_mcp_published(
                    McpConnection(
                        id=502,
                        tenant_id=1,
                        owner_id=1,
                        name="RotatingSecretMcp",
                        version=1,
                        config={
                            "transport": McpTransport.STREAMABLE_HTTP.value,
                            "url": "https://mcp.a4.invalid/rotate",
                            "auth_type": McpAuthType.BEARER.value,
                            "headers": {},
                            "user_binding_mode": McpUserBindingMode.USER_SECRET.value,
                            "propagate_user_identity": False,
                        },
                        encrypted_credentials=None,
                        enabled=True,
                        approval_mode=ToolApprovalMode.AUTO_APPROVE.value,
                        share_credentials=False,
                        is_deleted=0,
                        status=1,
                    )
                )
                tool = McpConnectionTool(
                    id=602,
                    connection_id=502,
                    remote_name="ping",
                    description="ping",
                    input_schema={"type": "object", "properties": {}},
                    annotations={"readOnlyHint": True},
                    effect=ToolEffect.READ.value,
                    enabled=True,
                    is_deleted=0,
                    status=1,
                )
                agent = AgentConfig(id=702, tenant_id=1, owner_id=2, name="Ping助手", is_deleted=0, status=1)
                cred = McpUserCredential(
                    id=802,
                    tenant_id=1,
                    connection_id=502,
                    user_id=2,
                    encrypted_user_credentials=encrypt_credentials("token-old-v1", {}),
                    version=1,
                    is_deleted=0,
                    status=1,
                )
                db.add_all([conn, tool, agent, cred])
                db.add(
                    ResourceGrant(
                        tenant_id=1,
                        resource_type=ResourceType.MCP_CONNECTION.value,
                        resource_id=502,
                        grantee_type=GranteeType.TENANT.value,
                        grantee_id="1",
                        granted_by_user_id=1,
                    )
                )
                await db.flush()
                db.add(
                    AgentMcpConnection(
                        tenant_id=1,
                        agent_id=702,
                        connection_id=502,
                        selection_mode=McpSelectionMode.ALL.value,
                        allowed_tool_names=[],
                        approval_mode=ToolApprovalMode.INHERIT.value,
                        is_deleted=0,
                        status=1,
                    )
                )
                run = await create_run(
                    db,
                    2,
                    thread_id="th-a4",
                    session_id="sess-a4",
                    agent_id=702,
                    agent_config_version=1,
                    agent_temperature=Decimal("0.7"),
                    agent_system_prompt="",
                    agent_max_output_tokens=None,
                    input_text="rotate test",
                )
                claimed = await claim_run(db, run.id, worker_id="w-a4-rot")
                assert claimed is not None
                await snapshot_run_mcp_tools(db, claimed.id, agent_id=702, actor_id=2)

            source = McpToolSource()
            async with sessions() as db:
                src_ctx = ToolSourceContext(sessions=sessions, model=None, settings=settings)
                toolsets = await source.extra_toolsets(db, claimed, context=src_ctx, defer_loading=False)
                assert len(toolsets) == 1
                toolset = toolsets[0]

            rctx: Any = RunContext(deps=None, model=TestModel(), usage=RunUsage())
            # 1) 初始持有有效凭据 -> for_run 成功绑定请求头指纹
            bound_toolset = await toolset.for_run(rctx)

            # 2) 会话中轮换密钥为 token-new-v2，既有 bound_toolset 的 process_tool_call 必须拒绝发送旧请求头
            async with sessions.begin() as db:
                c = await db.get(McpUserCredential, 802)
                assert c is not None
                c.encrypted_user_credentials = encrypt_credentials("token-new-v2", {})
                c.version = 2

            wire_called = False

            async def _fake_call_tool(_remote_name: str, _args: dict[str, Any]) -> str:
                nonlocal wire_called
                wire_called = True
                return "ok"

            inner = getattr(bound_toolset, "wrapped", bound_toolset)
            ctx = ToolContext(sessions, claimed.id, claimed.owner_id, claimed.lease_token or "", settings=settings)
            with bind_tool_context(ctx):
                with pytest.raises(ToolNotSentError) as rot_err:
                    await inner.process_tool_call(rctx, _fake_call_tool, "ping", {})
            assert rot_err.value.failure_code == RunCallFailure.PERMISSION_DENIED
            assert wire_called is False

            # 3) 会话中撤销/停用个人凭据 -> 再次 for_run(resolve_headers) 立即抛 PermissionError
            async with sessions.begin() as db:
                c = await db.get(McpUserCredential, 802)
                assert c is not None
                c.status = 0

            with pytest.raises(PermissionError, match="个人凭据"):
                await toolset.for_run(rctx)
    finally:
        await engine.dispose()


@pytest.mark.anyio
async def test_live_revocation_grant_principal_and_expired_approval_after_long_wait(tmp_path: Path) -> None:
    """覆盖长等待后的全链路实时撤权：
    1) ResourceGrant 撤销后，MCP 工具立即被拒（RESOURCE_UNBOUND）；
    2) 主体账号停用后，resolve_run_policy_facts 返回 principal_active=False 并拒绝工具；
    3) 审批证据在长等待后过期，verify_action_approval_evidence 返回 False 且 run_governed_tool_call 拒绝放行。
    """
    engine = create_test_sqlite_engine(tmp_path / "a4-live-revocation.db")
    sessions = async_sessionmaker(engine, expire_on_commit=False)
    register_resource_fact_resolver("mcp_connection", resolve_mcp_tool_facts)
    settings = AppSettings()
    try:
        with tenant_scope(1):
            await _seed_tenant_and_users(sessions)
            async with sessions.begin() as db:
                conn = _mark_mcp_published(
                    McpConnection(
                        id=503,
                        tenant_id=1,
                        owner_id=1,
                        name="GrantMcp",
                        version=1,
                        config={
                            "transport": McpTransport.STREAMABLE_HTTP.value,
                            "url": "https://mcp.a4.invalid/grant",
                            "auth_type": McpAuthType.NONE.value,
                            "headers": {},
                        },
                        encrypted_credentials=None,
                        enabled=True,
                        approval_mode=ToolApprovalMode.CONTROLLED_WRITE.value,
                        share_credentials=True,
                        is_deleted=0,
                        status=1,
                    )
                )
                tool = McpConnectionTool(
                    id=603,
                    connection_id=503,
                    remote_name="write_issue",
                    description="创建工单",
                    input_schema={"type": "object", "properties": {"title": {"type": "string"}}},
                    annotations={"readOnlyHint": False},
                    effect=ToolEffect.WRITE.value,
                    enabled=True,
                    is_deleted=0,
                    status=1,
                )
                agent = AgentConfig(id=703, tenant_id=1, owner_id=2, name="工单助手", is_deleted=0, status=1)
                grant = ResourceGrant(
                    tenant_id=1,
                    resource_type=ResourceType.MCP_CONNECTION.value,
                    resource_id=503,
                    grantee_type=GranteeType.USER.value,
                    grantee_id="2",
                    granted_by_user_id=1,
                )
                db.add_all([conn, tool, agent, grant])
                await db.flush()
                grant_id = grant.id
                db.add(
                    AgentMcpConnection(
                        tenant_id=1,
                        agent_id=703,
                        connection_id=503,
                        selection_mode=McpSelectionMode.ALL.value,
                        allowed_tool_names=[],
                        approval_mode=ToolApprovalMode.INHERIT.value,
                        is_deleted=0,
                        status=1,
                    )
                )
                run = await create_run(
                    db,
                    2,
                    thread_id="th-a4",
                    session_id="sess-a4",
                    agent_id=703,
                    agent_config_version=1,
                    agent_temperature=Decimal("0.7"),
                    agent_system_prompt="",
                    agent_max_output_tokens=None,
                    input_text="grant & approval expiry",
                )
                claimed = await claim_run(db, run.id, worker_id="w-a4-rev")
                assert claimed is not None
                await snapshot_run_mcp_tools(db, claimed.id, agent_id=703, actor_id=2)

            source = McpToolSource()
            async with sessions() as db:
                src_ctx = ToolSourceContext(sessions=sessions, model=None, settings=settings)
                specs = await source.specs(db, claimed, context=src_ctx)
                spec = specs[0]
                facts = await resolve_run_policy_facts(db, claimed, settings=settings, skip_agent_access=True)

            # 1) 审批证据在长等待后过期：verify_action_approval_evidence 必须拒绝，run_governed_tool_call 必须抛 PermissionError
            args_payload = {"title": "urgent"}
            args_digest = canonicalize_tool_arguments(args_payload)[1]
            binding_payload = build_action_binding_payload(
                spec=spec,
                principal=facts.principal,
                args=args_payload,
                ttl_seconds=60,
                now=shanghai_now() - timedelta(minutes=10),
            )
            expired_evidence = ApprovedActionEvidence(
                interrupt_id="int-expired-1",
                call_id="tc-expired-1",
                tool_name=str(binding_payload["tool_name"]),
                args_digest=str(binding_payload["args_digest"]),
                binding_version=str(binding_payload["binding_version"]),
                resource_type=binding_payload["resource_type"],
                resource_id=binding_payload["resource_id"],
                credential_ref=str(binding_payload["credential_ref"]),
                principal_fingerprint=str(binding_payload["principal_fingerprint"]),
                tenant_id=int(binding_payload["tenant_id"]),
                action_scope=str(binding_payload["action_scope"]),
                policy_version=str(binding_payload.get("policy_version") or spec.decision.policy_version),
                expires_at=str(binding_payload["expires_at"]),
            )
            assert (
                verify_action_approval_evidence(
                    expired_evidence,
                    spec=spec,
                    principal=facts.principal,
                    args_digest=args_digest,
                )
                is False
            )

            with pytest.raises(PermissionError, match="审批绑定校验失败"):
                await run_governed_tool_call(
                    sessions=sessions,
                    run_id=claimed.id,
                    owner_id=2,
                    lease_token=claimed.lease_token or "",
                    settings=settings,
                    call=ToolCallPart(tool_name=spec.name, args=args_payload, tool_call_id="tc-expired-1"),
                    args=args_payload,
                    handler=lambda _a: asyncio.sleep(0, result="should-not-run"),
                    spec=spec,
                    active_skill_allowed=None,
                    managed_tool_names=frozenset({spec.name}),
                    session_allowed_names=frozenset(),
                    approved_call_ids={"tc-expired-1"},
                    approved_evidence={"tc-expired-1": expired_evidence},
                    tool_call_semaphore=asyncio.Semaphore(2),
                    tool_timeout_seconds=30,
                    batch_size=1,
                    action_batch_size=1,
                    control_plane=False,
                )

            # 2) 撤销 MCP ResourceGrant 后，执行期实时拒绝（RESOURCE_UNBOUND）
            async with sessions.begin() as db:
                g = await db.get(ResourceGrant, grant_id)
                assert g is not None
                g.is_deleted = g.id

            async with sessions() as db:
                res_fact = await resolve_mcp_tool_facts(
                    db,
                    claimed,
                    spec,
                    facts=facts,
                    settings=settings,
                    tool_call_id="tc-grant-revoked",
                    request_call_id="tc-grant-revoked",
                    lease_token=claimed.lease_token or "",
                    session_allowed_names=frozenset(),
                    approved_call_ids=frozenset(),
                )
                assert res_fact.resource_valid is False
                assert res_fact.resource_denial_reason == ToolAuthReason.RESOURCE_UNBOUND

            # 3) 停用执行主体 Admin.status=0 后，resolve_run_policy_facts 返回 principal_active=False 并拒绝工具
            async with sessions.begin() as db:
                u = await db.get(Admin, 2)
                assert u is not None
                u.status = 0

            async with sessions() as db:
                revoked_facts = await resolve_run_policy_facts(db, claimed, settings=settings, skip_agent_access=True)
            assert revoked_facts.principal_active is False
            assert revoked_facts.principal_denial_reason == ToolAuthReason.PRINCIPAL_INACTIVE
            denied_dec = compose_tool_authorization(
                ToolDefinition(
                    name="read_file",
                    effect=ToolEffect.READ,
                    recovery=RecoveryPolicy.SAFE,
                    action_domain=ToolActionDomain.EPHEMERAL_SANDBOX,
                ),
                principal=revoked_facts.principal,
                facts=revoked_facts,
            )
            assert denied_dec.outcome == ToolAuthOutcome.DENY
            assert denied_dec.reason == ToolAuthReason.PRINCIPAL_INACTIVE
    finally:
        await engine.dispose()


def test_numerical_governance_ssot_invariants() -> None:
    """校验权威数值治理矩阵的核心默认值、比例缩放与能力单调收窄不变量。"""
    assert DEFAULT_CONTEXT_WINDOW == 32_768
    assert RunRuntimeSettings().unknown_model_context_window == 32_768
    assert MAX_PROTOCOL_INPUT_CHARS == 256_000
    assert RunRuntimeSettings().default_root_max_total_actions is None
    assert RunRuntimeSettings().root_max_total_actions is None
    assert RootUsageBudgetTracker().max_total_actions is None
    assert RootUsageBudgetTracker().remaining is None

    # CompactionPolicy 比例与小窗口自适应（4K 窗口不得被 16K/50K 绝对阈值锁死）
    policy = DEFAULT_COMPACTION_POLICY
    assert policy.trigger_ratio == 0.80
    assert policy.target_ratio == 0.55
    assert policy.keep_ratio == 0.20
    assert policy.clear_tool_keep_turns == 4
    assert policy.clear_tool_min_tokens(4096) < 2000
    assert policy.compact_on_request_min_tokens(4096) < 16_000
    assert policy.clamp_max_part_tokens(4096) < 50_000

    # 24 / 48 子代理独立配额（单主 Run vs 人类轮次窗口）
    limits = resolve_delegation_limits()
    assert limits.max_children_per_run == 24
    assert limits.max_children_per_window == 48
    assert limits.max_depth == 2

    # standard (2C/2048MiB) vs heavy (4C/4096MiB) 沙箱档位与平台上限
    sandbox_cfg = CodeSandboxSettings()
    assert sandbox_cfg.cpus == 2.0
    assert sandbox_cfg.memory_mib == 2048
    assert sandbox_cfg.heavy_cpus == 4.0
    assert sandbox_cfg.heavy_memory_mib == 4096
    assert sandbox_cfg.platform_max_cpus == 4.0
    assert sandbox_cfg.platform_max_memory_mib == 4096

    # FairSchedulingPolicy 老化与保底份额
    sched = FairSchedulingPolicy()
    assert sched.aging_step_seconds == 180.0
    assert sched.background_min_share_interval == 8
    assert sched.max_service_credit == 16


@pytest.mark.anyio
async def test_stage_and_promote_share_acyclic_agent_run_before_owner_quota_lock_order(
    tmp_path: Path,
    fake_s3: InMemoryS3Client,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """防 PostgreSQL AB-BA 死锁回归：stage_generated_artifact 与 complete_run->promote_pending_run_artifacts
    必须严格遵循同一无环锁序 `AgentRun(run_id) -> artifact_quota:<owner_id> -> Artifact rows`。
    """
    from sqlalchemy import event as sa_event

    engine = create_test_sqlite_engine(tmp_path / "a4-lock-order.db")
    sessions = async_sessionmaker(engine, expire_on_commit=False)
    art_settings = ArtifactStorageSettings(s3_bucket="test-a4-lock", s3_prefix="y-point/artifacts/")
    fake_s3.create_bucket(Bucket=art_settings.s3_bucket)
    trace: list[str] = []

    def _before_cursor_execute(_conn: Any, _cursor: Any, statement: str, _params: Any, _ctx: Any, _execmany: Any) -> None:
        normalized = " ".join(statement.lower().split())
        if "yp_agent_run" in normalized and (
            normalized.startswith("update yp_agent_run") or "from yp_agent_run" in normalized
        ):
            if "where yp_agent_run.id =" in normalized and "yp_agent_run_event" not in normalized:
                trace.append("agent_run")
        elif "from yp_artifact" in normalized and "yp_artifact.run_id =" in normalized and "yp_artifact.state =" in normalized:
            trace.append("artifact_rows")

    orig_lock_owner_quota = artifact_store._lock_owner_quota

    async def _traced_lock_owner_quota(db: Any, owner_id: int) -> None:
        trace.append(f"owner_quota:{owner_id}")
        await orig_lock_owner_quota(db, owner_id)

    monkeypatch.setattr(artifact_store, "_lock_owner_quota", _traced_lock_owner_quota)
    sa_event.listen(engine.sync_engine, "before_cursor_execute", _before_cursor_execute)

    try:
        with tenant_scope(1):
            await _seed_tenant_and_users(sessions)
            async with sessions.begin() as db:
                run = await create_run(
                    db,
                    2,
                    thread_id="th-a4",
                    session_id="sess-a4",
                    agent_system_prompt="",
                    agent_max_output_tokens=None,
                    input_text="lock order test",
                )
                claimed = await claim_run(db, run.id, worker_id="w-a4-lock")
                assert claimed is not None

            # 1) 验证 stage_generated_artifact 的加锁顺序：AgentRun -> owner_quota -> Artifact
            trace.clear()
            staged = await stage_generated_artifact(
                sessions,
                claimed.id,
                2,
                claimed.lease_token or "",
                "lock_check.txt",
                b"lock-order-ok",
                publish_ready=False,
                replace_pending=True,
                source_path="output/lock_check.txt",
                checkpoint_id="ckpt-lock-1",
                expected_lease_epoch=int(claimed.lease_epoch or 0),
                settings=art_settings,
            )
            assert staged.state == ArtifactState.PENDING
            assert "agent_run" in trace and "owner_quota:2" in trace
            first_run_lock = trace.index("agent_run")
            first_quota_lock = trace.index("owner_quota:2")
            assert first_run_lock < first_quota_lock, f"stage_generated_artifact 锁序反转: {trace}"

            # 2) 验证 complete_run -> promote_pending_run_artifacts 的加锁顺序：AgentRun -> owner_quota -> Artifact
            trace.clear()
            async with sessions.begin() as db:
                await complete_run(
                    db,
                    claimed.id,
                    attempt_from_run(claimed),
                    final_text="done",
                    artifact_settings=art_settings,
                )
            assert "agent_run" in trace and "owner_quota:2" in trace and "artifact_rows" in trace
            promote_run_idx = trace.index("agent_run")
            promote_quota_idx = trace.index("owner_quota:2")
            promote_art_idx = trace.index("artifact_rows", promote_quota_idx)
            assert promote_run_idx < promote_quota_idx < promote_art_idx, f"complete_run 锁序异常: {trace}"
    finally:
        sa_event.remove(engine.sync_engine, "before_cursor_execute", _before_cursor_execute)
        await engine.dispose()
