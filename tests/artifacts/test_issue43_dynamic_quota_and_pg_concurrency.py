# -*- coding: utf-8 -*-
"""Issue #43 动态租户配额与正式发布事务终审 + Issue #45 收件箱溢出产物有效期守卫回归测试。

覆盖范围：
1. 快速领域 / SQLite 用例（不标 slow）：
   - 上传完成后另一事务收紧文件数 / 单文件字节 / 总字节 -> 显式 present_files、stage_generated_artifact、
     _complete_artifact_upload_core（含 delta_bytes == 0）均在锁内拒绝、first.txt 完好、孤儿 S3 对象已清理；
   - effective_limit = min(original_run_authorized_limit, live_tenant_and_principal_limit)：实时收紧立即生效、
     实时放宽绝不突破 Run 原始授权上限；
   - SQLAlchemy Session 身份缓存（expire_on_commit=False）防穿透：复用已缓存旧 Tenant / ResourceGrant / AgentRun
     的 Session 执行 promote_pending_run_artifacts 与 save_deliverable_text 必须命中最新收紧策略；
   - 同一 publication_key 幂等重放不重复计费（即便配额已满）；
   - 强制配额/策略查询失败严格 fail-closed（含 48 B / 2 份超时反例）；
   - Issue #45：save_inbox_overflow_artifact 按 existing_artifact_id / publication_key 复用时严格拦截已过期、
     已禁用（status=0）或已软删（is_deleted=1）的历史产物并写入全新有效 READY 产物。
2. 真实隔离 PG16（127.0.0.1:15433）双连接并发与锁序测试（标 @pytest.mark.slow，自动创建与清理临时库）：
   - 双连接同步屏障争抢最后一个配额名额：零超额、零死锁、失败方孤儿对象已清理；
   - PG16 READ COMMITTED 下上传中另一连接收紧租户配额（含开放事务内的 Session 缓存防穿透）；
   - 并发显式发布 vs complete_run -> promote_pending_run_artifacts：无环锁序零 AB-BA 死锁、零超额、零重复写；
   - 失权（lease_epoch/token 变更）拦截 + 新主重试与同 publication_key 幂等重放。
"""

from __future__ import annotations

import asyncio
from datetime import timedelta
from decimal import Decimal
import json
from pathlib import Path
from typing import Any
from uuid import uuid4

from pydantic_ai.exceptions import ModelRetry
import pytest
from sqlalchemy import select, text
from sqlalchemy.engine import make_url
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker, create_async_engine

from app.core.config import get_config
from app.core.enums.agent import AgentWorkspaceMode
from app.core.enums.artifact import ArtifactOrigin, ArtifactState, ArtifactVisibility
from app.core.enums.common import UserRole
from app.core.enums.governance import GrantAccessLevel, GranteeType, ResourceType
from app.core.enums.model import ModelCapability
from app.core.enums.run import RunState
from app.core.enums.tool import BuiltinCapability, CapabilityOperation, CapabilityResource
from app.core.security import build_execution_principal_from_run
from app.core.settings import AppSettings, ArtifactStorageSettings, CodeSandboxSettings
from app.core.tenant import tenant_scope
from app.models.agent import AgentConfig
from app.models.artifact import Artifact
from app.models.auth import Admin
from app.models.base import Base, shanghai_now
from app.models.governance import ResourceGrant
from app.models.provider import ModelCatalog, ProviderConnection
from app.models.run import AgentRun
from app.models.session import AgentSession
from app.models.tenant import Tenant, TenantMember
from app.services.artifacts import store as artifact_store
from app.services.artifacts.codecs import ArtifactQuotaExceededError, ArtifactValidationError
from app.services.artifacts.store import (
    _complete_artifact_upload_core,
    _init_artifact_upload_core,
    build_publication_key,
    promote_pending_run_artifacts,
    save_deliverable_text,
    save_inbox_overflow_artifact,
    stage_generated_artifact,
)
from app.services.auth.delegation import (
    ArtifactPublishLimits,
    Capability,
    ToolAuthorizationDecision,
    ToolBinding,
)
from app.services.harness.state import HarnessState
from app.services.runtime.attempts import attempt_from_run, claim_run
from app.services.runtime.contracts import iter_run_completion_hooks, register_run_completion_hook
from app.services.runtime.finalization import complete_run
from app.services.runtime.lifecycle import create_run
from app.services.runtime.steps import save_step_snapshot
from app.services.sandbox.backends.bwrap import LocalBwrapBackend
from app.services.sandbox.lifecycle import SandboxSessionManager
from app.services.sandbox.workspace import SandboxWorkspaceBackend, SandboxWorkspaceCapability, wrap_run_workspace
from app.services.tools.bindings import ToolContext
from app.services.tools.builtin import workspace as workspace_tools
from app.services.tools.builtin.workspace import (
    present_files_tool,
    publish_workspace_output_deliverables,
    resolve_effective_artifact_publish_limits,
)
from app.services.tools.definitions import (
    AuthorizedInvocation,
    ExecutionBudget,
    ToolExecutionRuntime,
)
from tests.support.artifacts import parse_presigned_s3_url, put_presigned_upload
from tests.support.models import invoke_tool
from tests.support.s3 import InMemoryS3Client
from tests.support.v2 import create_test_sqlite_engine


def _pg_urls(db_name: str) -> tuple[str, str] | None:
    raw = get_config().database_url
    try:
        parsed = make_url(raw)
    except Exception:
        return None
    if not parsed.drivername.startswith("postgresql"):
        return None
    return (
        parsed.set(database="postgres").render_as_string(hide_password=False),
        parsed.set(database=db_name).render_as_string(hide_password=False),
    )


def _list_s3_keys(fake_s3: InMemoryS3Client, settings: ArtifactStorageSettings) -> set[str]:
    resp = fake_s3.list_objects_v2(Bucket=settings.s3_bucket, Prefix=settings.s3_prefix)
    return {item["Key"] for item in resp.get("Contents", [])}


def _make_app_settings(
    tmp_path: Path,
    *,
    bucket: str,
    owner_max_files: int = 100,
    owner_max_bytes: int = 100 * 1024 * 1024,
    generated_max_bytes: int = 10 * 1024 * 1024,
) -> AppSettings:
    ws_root = tmp_path / "workspaces"
    ws_root.mkdir(parents=True, exist_ok=True)
    return AppSettings(
        artifact=ArtifactStorageSettings(
            s3_bucket=bucket,
            s3_prefix="y-point/artifacts/",
            owner_max_files=owner_max_files,
            owner_max_bytes=owner_max_bytes,
            generated_max_bytes=generated_max_bytes,
        ),
        code_sandbox=CodeSandboxSettings(
            backend="bwrap",
            storage_dir=str(tmp_path / "bwrap"),
            workspace_dir=str(ws_root),
            enable_network_deny_policy=False,
        ),
    )


async def _seed_entities(
    sessions: async_sessionmaker[AsyncSession],
    *,
    quota_policy: dict[str, Any] | None = None,
    governance_policy: dict[str, Any] | None = None,
    grant_policy_payload: dict[str, Any] | None = None,
) -> None:
    async with sessions.begin() as db:
        db.add(
            Tenant(
                id=1,
                slug="default-43",
                name="Default 43",
                quota_policy=dict(quota_policy or {}),
                governance_policy=dict(governance_policy or {}),
                status=1,
                is_deleted=0,
            )
        )
        db.add(Admin(id=1, username="u43", password="x", role=UserRole.ADMIN, status=1, is_deleted=0))
        db.add(TenantMember(tenant_id=1, user_id=1))
        db.add(
            ProviderConnection(
                id=1,
                tenant_id=1,
                name="p43",
                name_key="p43",
                kind="openai_chat",
                base_url="http://127.0.0.1:1",
                creator_id=1,
            )
        )
        db.add(
            ModelCatalog(
                id=1,
                tenant_id=1,
                provider_id=1,
                external_id="m43",
                display_name="m43",
                creator_id=1,
                capability_overrides={ModelCapability.TOOLS.value: True},
            )
        )
        db.add(AgentConfig(id=1, owner_id=1, name="agent43", default_model_id=1))
        db.add(AgentSession(id="sess-43", owner_id=1, agent_id=1, thread_id="th-43", title="s43"))
        if grant_policy_payload is not None:
            db.add(
                ResourceGrant(
                    tenant_id=1,
                    resource_type=ResourceType.AGENT.value,
                    resource_id=1,
                    grantee_type=GranteeType.USER.value,
                    grantee_id="1",
                    access_level=GrantAccessLevel.USE.value,
                    policy_payload=dict(grant_policy_payload),
                    granted_by_user_id=1,
                    status=1,
                    is_deleted=0,
                )
            )


async def _seed_claimed_run(
    sessions: async_sessionmaker[AsyncSession],
    *,
    session_id: str | None = None,
    thread_id: str | None = None,
    worker_id: str = "worker-43",
) -> AgentRun:
    suffix = uuid4().hex[:8]
    eff_session_id = session_id or f"sess-{suffix}"
    eff_thread_id = thread_id or (f"th-{suffix}" if session_id is None else "th-43")
    async with sessions.begin() as db:
        if await db.get(AgentSession, eff_session_id) is None:
            db.add(
                AgentSession(
                    id=eff_session_id,
                    owner_id=1,
                    agent_id=1,
                    thread_id=eff_thread_id,
                    title=f"s-{suffix}",
                )
            )
            await db.flush()
        run = await create_run(
            db,
            1,
            input_text="issue43 task",
            agent_id=1,
            model_id=1,
            session_id=eff_session_id,
            thread_id=eff_thread_id,
            workspace_mode=AgentWorkspaceMode.SHARED.value,
            agent_config_version=1,
            agent_system_prompt="",
            agent_temperature=Decimal("1"),
            agent_max_output_tokens=None,
            agent_builtin_capabilities=[BuiltinCapability.CODE_EXECUTION.value],
        )
        return await claim_run(db, run.id, worker_id=worker_id)


async def _update_tenant_quota(
    sessions: async_sessionmaker[AsyncSession],
    quota_policy: dict[str, Any],
) -> None:
    async with sessions.begin() as db:
        tenant = await db.get(Tenant, 1)
        assert tenant is not None
        tenant.quota_policy = dict(quota_policy)


# ---------------------------------------------------------------------------
# 1. 快速回归（SQLite）：上传完成后收紧三类配额（文件数/单文件/总额）、保留 first.txt、清理孤儿对象
#    + 原授权上限单调不放大（min(original, live)）
# ---------------------------------------------------------------------------


@pytest.mark.anyio
async def test_issue43_mid_upload_quota_tighten_rejects_preserves_first_and_cleans_orphan(
    tmp_path: Path,
    fake_s3: InMemoryS3Client,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """时间点回归：
    1) present_files / stage_generated_artifact：first.txt 已确认后，second.txt 完成 S3 上传后由另一事务分别收紧
       文件数 / 单文件字节 / 总字节 -> 提交被拒、first.txt 完好、second.txt 孤儿 S3 对象已立即清理；
    2) 用户上传 _complete_artifact_upload_core（即使 delta_bytes == 0）：上传完成后另一事务收紧租户配额
       -> 拒绝提交、清理 staging 与未提交 formal 孤儿对象、first.txt 完好；
    3) 实时放宽租户配额绝不突破 Run/Invocation 原始授权上限（effective = min(original, live)）。
    """
    engine = create_test_sqlite_engine(tmp_path / "issue43-mid-upload.db")
    sessions = async_sessionmaker(engine, expire_on_commit=False)
    app_settings = _make_app_settings(tmp_path, bucket="test-i43-mid")
    art_settings = app_settings.artifact
    fake_s3.create_bucket(Bucket=art_settings.s3_bucket)
    bwrap = LocalBwrapBackend(app_settings.code_sandbox, allow_unsafe_fallback=True)
    bwrap._bwrap_mode = "none"
    manager = SandboxSessionManager(backend=bwrap, settings=app_settings, owns_backend=False)

    try:
        with tenant_scope(1):
            wide_policy = {
                "artifact_max_file_bytes": 100,
                "artifact_max_total_bytes": 200,
                "artifact_max_file_count": 5,
            }
            await _seed_entities(sessions, quota_policy=wide_policy)
            run = await _seed_claimed_run(sessions)

            # 先通过 present_files 正式发布 first.txt（20 B）
            be = SandboxWorkspaceBackend(manager=manager, sessions=sessions, run=run, settings=app_settings)
            ws = wrap_run_workspace(be)
            await ws.write_bytes("/workspace/output/first.txt", b"F" * 20)
            await ws.write_bytes("/workspace/output/second.txt", b"S" * 20)

            base_cap = Capability.of(
                CapabilityResource.ARTIFACT,
                CapabilityOperation.PUBLISH,
                max_file_bytes=64,
                max_total_bytes=100,
                max_file_count=3,
            )
            auth_inv = AuthorizedInvocation(
                invocation_id="inv-43",
                principal=build_execution_principal_from_run(run),
                capability=base_cap,
                verified_binding=ToolBinding(
                    tool_name="present_files",
                    decision=ToolAuthorizationDecision(outcome="allow", reason="test"),  # type: ignore[arg-type]
                ),
                execution_budget=ExecutionBudget(timeout_seconds=30),
                decision=ToolAuthorizationDecision(outcome="allow", reason="test"),  # type: ignore[arg-type]
            )
            ctx1 = ToolContext(
                sessions=sessions,
                run_id=run.id,
                owner_id=1,
                lease_token=run.lease_token or "",
                settings=app_settings,
                sandbox_manager=manager,
                runtime=ToolExecutionRuntime(authorized_invocation=auth_inv, action_id="act-first"),
            )
            presenter = present_files_tool(ctx1)
            out1 = json.loads(await invoke_tool(presenter, ctx1, {"paths": ["/workspace/output/first.txt"]}))
            assert [item["filename"] for item in out1["published"]] == ["first.txt"]
            first_id = out1["published"][0]["artifact_id"]

            async with sessions() as db:
                first_row = await db.get(Artifact, first_id)
                assert first_row is not None and first_row.state == ArtifactState.READY
                first_s3_key = f"{art_settings.s3_prefix}{first_row.storage_key}"
            assert _list_s3_keys(fake_s3, art_settings) == {first_s3_key}

            # 1) 分别模拟在 S3 store_blob 完成后、进入锁内提交事务前，另一事务收紧：
            #    (a) 文件数 5 -> 1；(b) 单文件字节 100 -> 12；(c) 总字节 200 -> 30
            orig_store_blob = artifact_store.store_blob
            tighten_cases: list[tuple[str, dict[str, Any]]] = [
                ("count", {"artifact_max_file_bytes": 100, "artifact_max_total_bytes": 200, "artifact_max_file_count": 1}),
                ("single", {"artifact_max_file_bytes": 12, "artifact_max_total_bytes": 200, "artifact_max_file_count": 5}),
                ("total", {"artifact_max_file_bytes": 100, "artifact_max_total_bytes": 30, "artifact_max_file_count": 5}),
            ]
            for idx, (label, tight_policy) in enumerate(tighten_cases, start=1):
                await _update_tenant_quota(sessions, wide_policy)
                uploaded_keys: list[str] = []

                async def _store_then_tighten(
                    key: str,
                    file_path: Path,
                    *,
                    _policy: dict[str, Any] = tight_policy,
                    _keys: list[str] = uploaded_keys,
                    **kwargs: Any,
                ) -> None:
                    await orig_store_blob(key, file_path, **kwargs)
                    _keys.append(key)
                    # S3 上传已完成，进入 DB 锁事务前由另一事务收紧租户配额
                    await _update_tenant_quota(sessions, _policy)

                monkeypatch.setattr(artifact_store, "store_blob", _store_then_tighten)
                ctx_tight = ToolContext(
                    sessions=sessions,
                    run_id=run.id,
                    owner_id=1,
                    lease_token=run.lease_token or "",
                    settings=app_settings,
                    sandbox_manager=manager,
                    runtime=ToolExecutionRuntime(authorized_invocation=auth_inv, action_id=f"act-tight-{label}-{idx}"),
                )
                with pytest.raises(ModelRetry, match="配额上限"):
                    await invoke_tool(presenter, ctx_tight, {"paths": ["/workspace/output/second.txt"]})

                assert len(uploaded_keys) == 1, f"{label}: 应已完成锁外 S3 上传后再在锁内拦截"
                # 孤儿 S3 对象已清理，first.txt 及其 S3 对象纹丝不动
                assert _list_s3_keys(fake_s3, art_settings) == {first_s3_key}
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
                    assert [r.id for r in ready_rows] == [first_id]

            monkeypatch.setattr(artifact_store, "store_blob", orig_store_blob)

            # 2) 验证 effective_limit = min(original_run_authorized_limit, live_tenant_and_principal_limit)
            # 2a) 租户实时放宽到 1024/2048/20，绝不能突破原授权能力上限 (64/100/3)
            await _update_tenant_quota(
                sessions,
                {
                    "artifact_max_file_bytes": 1024,
                    "artifact_max_total_bytes": 2048,
                    "artifact_max_file_count": 20,
                },
            )
            relaxed_limits = await resolve_effective_artifact_publish_limits(
                sessions,
                run,
                settings=app_settings,
                authorized_invocation=auth_inv,
            )
            assert relaxed_limits == ArtifactPublishLimits(max_single_bytes=64, max_total_bytes=100, max_file_count=3)

            # 2b) 租户实时收紧到 16/40/2（低于原授权 64/100/3），立即收敛为 (16/40/2)
            await _update_tenant_quota(
                sessions,
                {
                    "artifact_max_file_bytes": 16,
                    "artifact_max_total_bytes": 40,
                    "artifact_max_file_count": 2,
                },
            )
            narrowed_limits = await resolve_effective_artifact_publish_limits(
                sessions,
                run,
                settings=app_settings,
                authorized_invocation=auth_inv,
            )
            assert narrowed_limits == ArtifactPublishLimits(max_single_bytes=16, max_total_bytes=40, max_file_count=2)

            # 3) 用户上传 _complete_artifact_upload_core（delta_bytes == 0 场景）：
            #    上传完成并提交不可变 formal_key 后、进入锁内终审前，另一事务分别收紧文件数/单文件/总字节 -> 拒绝并清理孤儿
            await _update_tenant_quota(sessions, wide_policy)
            # 先确认一份用户上传 u_first.txt (20 B)，此时用户已有 first.txt (20 B) + u_first.txt (20 B) = 2 份 40 B
            async with sessions() as db:
                init1 = await _init_artifact_upload_core(db, 1, filename="u_first.txt", byte_size=20, settings=art_settings)
            put_presigned_upload(init1["upload_url"], b"U" * 20, s3_client=fake_s3, content_type="text/plain")
            async with sessions() as db:
                done1 = await _complete_artifact_upload_core(db, init1["artifact_id"], 1, settings=art_settings)
            async with sessions() as db:
                u_first_row = await db.get(Artifact, done1["id"])
                assert u_first_row is not None and u_first_row.state == ArtifactState.READY
                u_first_s3_key = f"{art_settings.s3_prefix}{u_first_row.storage_key}"
            baseline_keys = {first_s3_key, u_first_s3_key}
            assert _list_s3_keys(fake_s3, art_settings) == baseline_keys

            orig_commit_temp = artifact_store.commit_temp_blob
            upload_tighten_cases: list[tuple[str, dict[str, Any]]] = [
                ("upload_count", {"artifact_max_file_bytes": 100, "artifact_max_total_bytes": 200, "artifact_max_file_count": 2}),
                ("upload_single", {"artifact_max_file_bytes": 12, "artifact_max_total_bytes": 200, "artifact_max_file_count": 5}),
                ("upload_total", {"artifact_max_file_bytes": 100, "artifact_max_total_bytes": 50, "artifact_max_file_count": 5}),
            ]
            for label, tight_policy in upload_tighten_cases:
                await _update_tenant_quota(sessions, wide_policy)
                async with sessions() as db:
                    init_u = await _init_artifact_upload_core(
                        db,
                        1,
                        filename=f"{label}.txt",
                        byte_size=20,
                        settings=art_settings,
                    )
                _, staging_obj_key = parse_presigned_s3_url(init_u["upload_url"])
                # 上传恰好 20 B -> delta_bytes == 0！
                put_presigned_upload(init_u["upload_url"], b"W" * 20, s3_client=fake_s3, content_type="text/plain")

                async def _commit_temp_then_tighten(
                    temp_path: Path,
                    key: str,
                    *,
                    _policy: dict[str, Any] = tight_policy,
                    **kwargs: Any,
                ) -> None:
                    await orig_commit_temp(temp_path, key, **kwargs)
                    await _update_tenant_quota(sessions, _policy)

                monkeypatch.setattr(artifact_store, "commit_temp_blob", _commit_temp_then_tighten)
                async with sessions() as db:
                    with pytest.raises(ArtifactQuotaExceededError):
                        await _complete_artifact_upload_core(db, init_u["artifact_id"], 1, settings=art_settings)

                # staging 与未提交 formal 孤儿均已清理，first.txt 与 u_first.txt 完好无损
                assert not fake_s3.exists(art_settings.s3_bucket, staging_obj_key)
                assert _list_s3_keys(fake_s3, art_settings) == baseline_keys
                async with sessions() as db:
                    aborted_row = await db.get(Artifact, init_u["artifact_id"])
                    assert aborted_row is not None and aborted_row.state == ArtifactState.DELETED and aborted_row.is_deleted == 1
                    u_first_check = await db.get(Artifact, done1["id"])
                    assert u_first_check is not None and u_first_check.state == ArtifactState.READY

            monkeypatch.setattr(artifact_store, "commit_temp_blob", orig_commit_temp)
    finally:
        await manager.aclose()
        await engine.dispose()


# ---------------------------------------------------------------------------
# 2. 快速回归（SQLite）：Session 缓存防穿透（Tenant + ResourceGrant + AgentRun）、
#    自动晋升、文本交付与同 publication_key 幂等重放不重复计费
# ---------------------------------------------------------------------------


@pytest.mark.anyio
async def test_issue43_session_identity_cache_bypass_promote_deliverable_text_and_idempotent_replay(
    tmp_path: Path,
    fake_s3: InMemoryS3Client,
) -> None:
    """验证：
    1) expire_on_commit=False 的复用 Session 先预热缓存旧 Tenant 与 ResourceGrant；另一事务收紧 Tenant / ResourceGrant 后，
       在同一 Session 上调用 promote_pending_run_artifacts 与 save_deliverable_text 必须穿透身份缓存命中新收紧策略；
    2) save_deliverable_text 与 stage_generated_artifact 在配额 100% 占满时重放同一 publication_key 不重复计费且返回原 ID；
    3) 租户/授权放宽不超过 save_deliverable_text / promote_pending_run_artifacts 传入的原始授权上限。
    """
    engine = create_test_sqlite_engine(tmp_path / "issue43-session-cache.db")
    sessions = async_sessionmaker(engine, expire_on_commit=False)
    app_settings = _make_app_settings(tmp_path, bucket="test-i43-cache")
    art_settings = app_settings.artifact
    fake_s3.create_bucket(Bucket=art_settings.s3_bucket)

    try:
        with tenant_scope(1):
            await _seed_entities(
                sessions,
                quota_policy={
                    "artifact_max_file_bytes": 100,
                    "artifact_max_total_bytes": 200,
                    "artifact_max_file_count": 5,
                },
                grant_policy_payload={
                    "artifact_max_file_bytes": 100,
                    "artifact_max_total_bytes": 200,
                    "artifact_max_file_count": 5,
                },
            )
            run = await _seed_claimed_run(sessions)

            # 先写入 first.txt（20 B）作为已确认 READY 交付物
            first = await stage_generated_artifact(
                sessions,
                run.id,
                1,
                run.lease_token or "",
                "first.txt",
                b"A" * 20,
                publish_ready=True,
                action_id="act-idem-1",
                expected_lease_epoch=int(run.lease_epoch or 0),
                settings=art_settings,
            )
            first_s3_key = f"{art_settings.s3_prefix}{first.storage_key}"

            # 暂存一份 PENDING（20 B），准备测试 promote_pending_run_artifacts 的 Session 缓存穿透
            pending_art = await stage_generated_artifact(
                sessions,
                run.id,
                1,
                run.lease_token or "",
                "pending_auto.txt",
                b"P" * 20,
                publish_ready=False,
                checkpoint_id="ckpt-cache-1",
                source_path="output/pending_auto.txt",
                expected_lease_epoch=int(run.lease_epoch or 0),
                settings=art_settings,
            )
            pending_s3_key = f"{art_settings.s3_prefix}{pending_art.storage_key}"

            # 打开长生命周期复用 Session，预先将旧 Tenant(100/200/5)、ResourceGrant(100/200/5)、AgentRun 装入 identity_map
            async with sessions() as cached_db:
                cached_tenant = await cached_db.get(Tenant, 1)
                cached_grant = await cached_db.scalar(select(ResourceGrant).where(ResourceGrant.resource_id == 1))
                cached_run = await cached_db.get(AgentRun, run.id)
                assert cached_tenant is not None and cached_tenant.quota_policy["artifact_max_file_count"] == 5
                assert cached_grant is not None and cached_grant.policy_payload["artifact_max_file_bytes"] == 100
                assert cached_run is not None
                await cached_db.commit()  # expire_on_commit=False -> 三者仍留在 cached_db.identity_map 中！

                # 另一独立连接收紧 Tenant 与 ResourceGrant：单文件 16 B、文件数 1（已满！）
                async with sessions.begin() as other_db:
                    other_t = await other_db.get(Tenant, 1)
                    other_g = await other_db.scalar(select(ResourceGrant).where(ResourceGrant.resource_id == 1))
                    assert other_t is not None and other_g is not None
                    other_t.quota_policy = {
                        "artifact_max_file_bytes": 50,
                        "artifact_max_total_bytes": 100,
                        "artifact_max_file_count": 5,
                    }
                    # ResourceGrant 收紧到更严的 16 B / 1 份，测试 ResourceGrant 缓存穿透
                    other_g.policy_payload = {
                        "artifact_max_file_bytes": 16,
                        "artifact_max_total_bytes": 24,
                        "artifact_max_file_count": 1,
                    }

                # 确认在调用前 cached_db 内存中确实还是旧值
                assert cached_tenant.quota_policy["artifact_max_file_count"] == 5
                assert cached_grant.policy_payload["artifact_max_file_bytes"] == 100

                # 1) 在同一 cached_db 上调用 save_deliverable_text（20 B 新文件）：必须穿透缓存被 ResourceGrant(16 B / 1 份) 拒绝并清理孤儿
                with pytest.raises(ArtifactQuotaExceededError):
                    await save_deliverable_text(
                        cached_db,
                        run_id=run.id,
                        owner_id=1,
                        filename="blocked_text.md",
                        text="T" * 20,
                        settings=art_settings,
                    )
                await cached_db.rollback()
                assert _list_s3_keys(fake_s3, art_settings) == {first_s3_key, pending_s3_key}

                # 2) 在配额 1/1 已满状态下，重放同一 publication_key（act-idem-1 / first.txt）不重复计费，幂等返回原 ID
                replayed_stage = await stage_generated_artifact(
                    sessions,
                    run.id,
                    1,
                    run.lease_token or "",
                    "first.txt",
                    b"A" * 20,
                    publish_ready=True,
                    action_id="act-idem-1",
                    expected_lease_epoch=int(run.lease_epoch or 0),
                    settings=art_settings,
                )
                assert replayed_stage.id == first.id
                assert _list_s3_keys(fake_s3, art_settings) == {first_s3_key, pending_s3_key}

                # 3) 在同一 cached_db 上执行 promote_pending_run_artifacts：必须穿透缓存看到最新收紧（1 份 / 16 B），
                #    跳过晋升 pending_auto.txt（置为 DELETED），完好保留 first.txt
                cached_run.checkpoint_id = "ckpt-cache-1"
                await cached_db.flush()
                await promote_pending_run_artifacts(cached_db, cached_run, shanghai_now(naive=True), artifact_settings=art_settings)
                await cached_db.commit()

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
                pending_check = await db.get(Artifact, pending_art.id)
                assert [r.id for r in ready_rows] == [first.id]
                assert pending_check is not None and pending_check.state == ArtifactState.DELETED and pending_check.is_deleted == 1

            # 4) 验证 save_deliverable_text 幂等重放（配额 2/2 满额时不重复计费）及放宽不突破原上限
            async with sessions.begin() as db:
                g = await db.scalar(select(ResourceGrant).where(ResourceGrant.resource_id == 1))
                assert g is not None
                g.policy_payload = {
                    "artifact_max_file_bytes": 100,
                    "artifact_max_total_bytes": 200,
                    "artifact_max_file_count": 2,
                }
            async with sessions.begin() as db:
                saved1 = await save_deliverable_text(
                    db,
                    run_id=run.id,
                    owner_id=1,
                    filename="summary.md",
                    text="M" * 16,
                    settings=art_settings,
                    publish_limits=ArtifactPublishLimits(max_single_bytes=20, max_total_bytes=60, max_file_count=2),
                )
            # 此时本轮已有 first.txt + summary.md = 2/2 满额，重放同 filename 必须幂等返回原 ID
            async with sessions.begin() as db:
                saved1_replay = await save_deliverable_text(
                    db,
                    run_id=run.id,
                    owner_id=1,
                    filename="summary.md",
                    text="M" * 16,
                    settings=art_settings,
                    publish_limits=ArtifactPublishLimits(max_single_bytes=20, max_total_bytes=60, max_file_count=2),
                )
            assert saved1_replay["artifact_id"] == saved1["artifact_id"]

            # 放宽租户与授权上限到 1000/2000/10，但显式传入原始授权上限 max_single_bytes=12 -> 绝不突破 12 B
            async with sessions.begin() as db:
                t = await db.get(Tenant, 1)
                g = await db.scalar(select(ResourceGrant).where(ResourceGrant.resource_id == 1))
                assert t is not None and g is not None
                t.quota_policy = {"artifact_max_file_bytes": 1000, "artifact_max_total_bytes": 2000, "artifact_max_file_count": 10}
                g.policy_payload = {"artifact_max_file_bytes": 1000, "artifact_max_total_bytes": 2000, "artifact_max_file_count": 10}
            async with sessions.begin() as db:
                with pytest.raises(ArtifactQuotaExceededError):
                    await save_deliverable_text(
                        db,
                        run_id=run.id,
                        owner_id=1,
                        filename="over_orig_cap.md",
                        text="X" * 16,
                        settings=art_settings,
                        max_single_bytes=12,
                    )
    finally:
        await engine.dispose()


# ---------------------------------------------------------------------------
# 3. 快速回归（SQLite）：48 B / 2 份超时反例与全入口配额查询失败严格 fail-closed
# ---------------------------------------------------------------------------


@pytest.mark.anyio
async def test_issue43_fail_closed_48b_2files_timeout_counterexample_across_entries(
    tmp_path: Path,
    fake_s3: InMemoryS3Client,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """保留并覆盖 48 B / 2 份超时反例：
    当已用额度为 48 B / 2 份且配额或租户策略查询发生 TimeoutError 时，
    自动扫描、显式发布、文本交付、终态晋升、用户上传完成必须全部 fail-closed（零新增 READY、零孤儿 S3 泄漏）。
    """
    engine = create_test_sqlite_engine(tmp_path / "issue43-fail-closed.db")
    sessions = async_sessionmaker(engine, expire_on_commit=False)
    app_settings = _make_app_settings(tmp_path, bucket="test-i43-fc")
    art_settings = app_settings.artifact
    fake_s3.create_bucket(Bucket=art_settings.s3_bucket)
    bwrap = LocalBwrapBackend(app_settings.code_sandbox, allow_unsafe_fallback=True)
    bwrap._bwrap_mode = "none"
    manager = SandboxSessionManager(backend=bwrap, settings=app_settings, owns_backend=False)

    try:
        with tenant_scope(1):
            await _seed_entities(
                sessions,
                quota_policy={
                    "artifact_max_file_bytes": 32,
                    "artifact_max_total_bytes": 48,
                    "artifact_max_file_count": 2,
                },
            )
            run = await _seed_claimed_run(sessions)

            # 已存在 2 份共 48 B 的 READY 交付物（满额！）
            a1 = await stage_generated_artifact(
                sessions,
                run.id,
                1,
                run.lease_token or "",
                "f1.txt",
                b"1" * 24,
                publish_ready=True,
                action_id="act-fc-1",
                source_path="output/f1.txt",
                expected_lease_epoch=int(run.lease_epoch or 0),
                settings=art_settings,
            )
            a2 = await stage_generated_artifact(
                sessions,
                run.id,
                1,
                run.lease_token or "",
                "f2.txt",
                b"2" * 24,
                publish_ready=True,
                action_id="act-fc-2",
                source_path="output/f2.txt",
                expected_lease_epoch=int(run.lease_epoch or 0),
                settings=art_settings,
            )
            baseline_keys = {
                f"{art_settings.s3_prefix}{a1.storage_key}",
                f"{art_settings.s3_prefix}{a2.storage_key}",
            }

            be = SandboxWorkspaceBackend(manager=manager, sessions=sessions, run=run, settings=app_settings)
            ws = wrap_run_workspace(be)
            cap = SandboxWorkspaceCapability(ws, backend=be)
            await ws.write_bytes("/workspace/output/third_should_block.txt", b"3" * 8)

            # 1) 48 B / 2 份超时反例（publish_workspace_output_deliverables 已用额度查询超时）-> fail-closed 返回 []
            orig_list_ready = workspace_tools.list_run_ready_deliverables_by_source

            async def _timeout_ready(*_args: Any, **_kwargs: Any) -> Any:
                raise TimeoutError("db ready deliverables timeout")

            monkeypatch.setattr(workspace_tools, "list_run_ready_deliverables_by_source", _timeout_ready)
            skipped: list[dict[str, Any]] = []
            auto_pub = await publish_workspace_output_deliverables(
                sessions,
                run,
                run.lease_token or "",
                [cap],
                settings=app_settings,
                skipped_out=skipped,
                publish_ready=True,
            )
            assert auto_pub == []
            assert [s["filename"] for s in skipped] == ["third_should_block.txt"]
            assert _list_s3_keys(fake_s3, art_settings) == baseline_keys
            monkeypatch.setattr(workspace_tools, "list_run_ready_deliverables_by_source", orig_list_ready)

            # 2) resolve_live_artifact_publish_policy 超时 -> stage_generated_artifact / save_deliverable_text / promote_pending 全部 fail-closed
            orig_store_policy = artifact_store.resolve_live_artifact_publish_policy

            async def _timeout_policy(*_args: Any, **_kwargs: Any) -> Any:
                raise TimeoutError("live policy lookup timed out")

            monkeypatch.setattr(artifact_store, "resolve_live_artifact_publish_policy", _timeout_policy)

            with pytest.raises(TimeoutError, match="live policy lookup timed out"):
                await stage_generated_artifact(
                    sessions,
                    run.id,
                    1,
                    run.lease_token or "",
                    "third_stage.txt",
                    b"3" * 8,
                    publish_ready=True,
                    action_id="act-fc-3",
                    expected_lease_epoch=int(run.lease_epoch or 0),
                    settings=art_settings,
                )
            assert _list_s3_keys(fake_s3, art_settings) == baseline_keys

            with pytest.raises(TimeoutError, match="live policy lookup timed out"):
                async with sessions.begin() as db:
                    await save_deliverable_text(
                        db,
                        run_id=run.id,
                        owner_id=1,
                        filename="third_text.md",
                        text="3" * 8,
                        settings=art_settings,
                    )
            assert _list_s3_keys(fake_s3, art_settings) == baseline_keys

            # 构造一条 PENDING 后触发 promote_pending_run_artifacts -> 超时抛错不晋升
            async with sessions.begin() as db:
                db.add(
                    Artifact(
                        id="art-fc-pending",
                        tenant_id=1,
                        owner_id=1,
                        run_id=run.id,
                        publication_key=build_publication_key("pending.txt", checkpoint_id="ckpt-fc", source_path="output/pending.txt"),
                        filename="pending.txt",
                        media_type="text/plain",
                        byte_size=8,
                        sha256="9" * 64,
                        storage_key="fc-pending-key",
                        source=ArtifactOrigin.GENERATED,
                        visibility=ArtifactVisibility.DELIVERABLE.value,
                        source_path="output/pending.txt",
                        state=ArtifactState.PENDING,
                        is_deleted=0,
                        status=1,
                    )
                )
                r_obj = await db.get(AgentRun, run.id)
                assert r_obj is not None
                r_obj.checkpoint_id = "ckpt-fc"
            with pytest.raises(TimeoutError, match="live policy lookup timed out"):
                async with sessions.begin() as db:
                    r_obj = await db.get(AgentRun, run.id)
                    assert r_obj is not None
                    await promote_pending_run_artifacts(db, r_obj, shanghai_now(naive=True), artifact_settings=art_settings)
            async with sessions() as db:
                p_row = await db.get(Artifact, "art-fc-pending")
                assert p_row is not None and p_row.state == ArtifactState.PENDING
            monkeypatch.setattr(artifact_store, "resolve_live_artifact_publish_policy", orig_store_policy)

            # 3) _complete_artifact_upload_core 查询租户策略超时 -> fail-closed 并清理未提交 formal 孤儿
            await _update_tenant_quota(
                sessions,
                {"artifact_max_file_bytes": 100, "artifact_max_total_bytes": 500, "artifact_max_file_count": 10},
            )
            async with sessions() as db:
                init_fc = await _init_artifact_upload_core(db, 1, filename="up_fc.txt", byte_size=10, settings=art_settings)
            _, staging_key_fc = parse_presigned_s3_url(init_fc["upload_url"])
            put_presigned_upload(init_fc["upload_url"], b"U" * 10, s3_client=fake_s3, content_type="text/plain")

            async def _timeout_tenant_policy(*_args: Any, **_kwargs: Any) -> Any:
                raise TimeoutError("tenant quota lookup timeout")

            monkeypatch.setattr(artifact_store, "resolve_live_artifact_publish_policy", _timeout_tenant_policy)
            async with sessions() as db:
                with pytest.raises(TimeoutError, match="tenant quota lookup timeout"):
                    await _complete_artifact_upload_core(db, init_fc["artifact_id"], 1, settings=art_settings)
            monkeypatch.setattr(artifact_store, "resolve_live_artifact_publish_policy", orig_store_policy)

            # 仅剩 baseline + 仍在途的 staging_key_fc，绝无未提交 formal 孤儿对象，也未误晋升为 READY
            assert _list_s3_keys(fake_s3, art_settings) == (baseline_keys | {staging_key_fc})
            async with sessions() as db:
                up_row = await db.get(Artifact, init_fc["artifact_id"])
                assert up_row is not None and up_row.state == ArtifactState.PENDING
    finally:
        await manager.aclose()
        await engine.dispose()


# ---------------------------------------------------------------------------
# 4. Issue #45 + #43 快速回归（SQLite）：save_inbox_overflow_artifact 历史产物有效期/状态守卫与配额终审
# ---------------------------------------------------------------------------


@pytest.mark.anyio
async def test_issue45_save_inbox_overflow_artifact_rejects_expired_disabled_deleted_and_enforces_quota(
    tmp_path: Path,
    fake_s3: InMemoryS3Client,
) -> None:
    """Issue #45 + #43：
    1) 按 existing_artifact_id 与 publication_key 复用时，历史产物若已过期、禁用(status=0)或软删(is_deleted=1)，
       绝不返回失效引用，自动释放旧唯一键并写入全新有效 READY 产物；
    2) 有效未过期 READY 产物在配额占满时幂等复用且不重复计费；
    3) 动态收紧租户配额（含 Session 缓存防穿透与 run_id=None 分支）时拒绝并清理孤儿对象。
    """
    engine = create_test_sqlite_engine(tmp_path / "issue45-overflow.db")
    sessions = async_sessionmaker(engine, expire_on_commit=False)
    app_settings = _make_app_settings(tmp_path, bucket="test-i45-ov")
    art_settings = app_settings.artifact
    fake_s3.create_bucket(Bucket=art_settings.s3_bucket)

    try:
        with tenant_scope(1):
            await _seed_entities(
                sessions,
                quota_policy={
                    "artifact_max_file_bytes": 200,
                    "artifact_max_total_bytes": 1000,
                    "artifact_max_file_count": 10,
                },
            )
            run = await _seed_claimed_run(sessions)

            # 1) 正常首次落盘 + 有效未过期 READY 产物幂等复用
            async with sessions.begin() as db:
                first_ov = await save_inbox_overflow_artifact(
                    db,
                    event_id="ev-45-valid",
                    owner_id=1,
                    text="valid overflow payload",
                    run_id=run.id,
                    settings=art_settings,
                )
            first_ov_id = first_ov["artifact_id"]

            # 即使把租户配额收紧为 1 份（当前已满），复用有效 READY 产物也不重复计费
            await _update_tenant_quota(
                sessions,
                {"artifact_max_file_bytes": 200, "artifact_max_total_bytes": 1000, "artifact_max_file_count": 1},
            )
            async with sessions.begin() as db:
                reused_by_id = await save_inbox_overflow_artifact(
                    db,
                    event_id="ev-45-valid",
                    owner_id=1,
                    text="valid overflow payload",
                    run_id=run.id,
                    existing_artifact_id=first_ov_id,
                    settings=art_settings,
                )
                reused_by_pub = await save_inbox_overflow_artifact(
                    db,
                    event_id="ev-45-valid",
                    owner_id=1,
                    text="valid overflow payload",
                    run_id=run.id,
                    settings=art_settings,
                )
            assert reused_by_id["artifact_id"] == first_ov_id
            assert reused_by_pub["artifact_id"] == first_ov_id

            await _update_tenant_quota(
                sessions,
                {"artifact_max_file_bytes": 200, "artifact_max_total_bytes": 1000, "artifact_max_file_count": 10},
            )

            # 2) 三种失效场景（已过期、status=0 禁用、is_deleted=1 软删）分别检验 existing_artifact_id 与 publication_key 两条复用路径
            for mode in ("expired", "disabled", "soft_deleted"):
                ev_id = f"ev-45-{mode}"
                async with sessions.begin() as db:
                    old_ov = await save_inbox_overflow_artifact(
                        db,
                        event_id=ev_id,
                        owner_id=1,
                        text=f"payload-{mode}",
                        run_id=run.id,
                        settings=art_settings,
                    )
                old_id = old_ov["artifact_id"]

                async with sessions.begin() as db:
                    old_row = await db.get(Artifact, old_id)
                    assert old_row is not None
                    if mode == "expired":
                        old_row.expires_at = shanghai_now(naive=True) - timedelta(minutes=5)
                    elif mode == "disabled":
                        old_row.status = 0
                    elif mode == "soft_deleted":
                        old_row.is_deleted = 1

                # 同时传入失效 existing_artifact_id 与同 (run_id, event_id -> publication_key)：绝不返回 old_id，必须新建有效 READY 产物
                async with sessions.begin() as db:
                    fresh_ov = await save_inbox_overflow_artifact(
                        db,
                        event_id=ev_id,
                        owner_id=1,
                        text=f"payload-{mode}-fresh",
                        run_id=run.id,
                        existing_artifact_id=old_id,
                        settings=art_settings,
                    )
                fresh_id = fresh_ov["artifact_id"]
                assert fresh_id != old_id

                async with sessions() as db:
                    fresh_row = await db.get(Artifact, fresh_id)
                    assert fresh_row is not None
                    assert fresh_row.state == ArtifactState.READY
                    assert fresh_row.status == 1
                    assert fresh_row.is_deleted == 0
                    assert fresh_row.expires_at is not None and fresh_row.expires_at > shanghai_now(naive=True)

                    # 再次按 publication_key 调用应稳定复用新的有效 READY 产物
                    again = await save_inbox_overflow_artifact(
                        db,
                        event_id=ev_id,
                        owner_id=1,
                        text=f"payload-{mode}-fresh",
                        run_id=run.id,
                        settings=art_settings,
                    )
                    assert again["artifact_id"] == fresh_id

            # 3) 动态收紧租户配额（含 Session 缓存防穿透，run_id=None 与 run_id!=None 两条路径）-> 拒绝并清理孤儿对象
            keys_before = _list_s3_keys(fake_s3, art_settings)
            async with sessions() as cached_db:
                cached_t = await cached_db.get(Tenant, 1)
                assert cached_t is not None
                await cached_db.commit()  # expire_on_commit=False 保留旧 Tenant 缓存

                await _update_tenant_quota(
                    sessions,
                    {"artifact_max_file_bytes": 10, "artifact_max_total_bytes": 1000, "artifact_max_file_count": 10},
                )
                with pytest.raises(ArtifactQuotaExceededError):
                    await save_inbox_overflow_artifact(
                        cached_db,
                        event_id="ev-45-quota-norun",
                        owner_id=1,
                        text="X" * 32,
                        run_id=None,
                        settings=art_settings,
                    )
                await cached_db.rollback()
                with pytest.raises(ArtifactQuotaExceededError):
                    await save_inbox_overflow_artifact(
                        cached_db,
                        event_id="ev-45-quota-withrun",
                        owner_id=1,
                        text="Y" * 32,
                        run_id=run.id,
                        settings=art_settings,
                    )
                await cached_db.rollback()

            assert _list_s3_keys(fake_s3, art_settings) == keys_before
    finally:
        await engine.dispose()


# ---------------------------------------------------------------------------
# 4B. Round 2 #43 + Standards #5 回归：并发软删租户 fail-closed & 共享智能体中途撤权 fail-closed
# ---------------------------------------------------------------------------


@pytest.mark.anyio
async def test_issue43_soft_deleted_tenant_fails_closed_on_upload_completion(
    tmp_path: Path,
    fake_s3: InMemoryS3Client,
) -> None:
    """回归 (a)：
    1) 租户有效但未配置自定义配额（quota_policy={}）-> 使用平台默认配额成功完成上传；
    2) 上传暂存至 staging 后，另一事务软删租户（is_deleted=1）-> 即便在预热旧 Tenant 缓存的复用 Session 上，
       _complete_artifact_upload_core 严格 fail-closed 拒绝晋升 READY，并清理 staging 与未提交 formal 孤儿对象；
    3) 缺失租户（tenant_id=999）同样严格 fail-closed。
    """
    engine = create_test_sqlite_engine(tmp_path / "issue43-soft-delete-tenant.db")
    sessions = async_sessionmaker(engine, expire_on_commit=False)
    app_settings = _make_app_settings(tmp_path, bucket="test-i43-tdelete")
    art_settings = app_settings.artifact
    fake_s3.create_bucket(Bucket=art_settings.s3_bucket)

    try:
        with tenant_scope(1):
            await _seed_entities(sessions, quota_policy={})

            # 1) 激活租户无自定义配额 -> 正常沿用平台默认配额完成上传
            async with sessions() as db:
                ok_init = await _init_artifact_upload_core(db, 1, filename="default_ok.txt", byte_size=12, settings=art_settings)
            put_presigned_upload(ok_init["upload_url"], b"D" * 12, s3_client=fake_s3, content_type="text/plain")
            async with sessions() as db:
                ok_done = await _complete_artifact_upload_core(db, ok_init["artifact_id"], 1, settings=art_settings)
            async with sessions() as db:
                ok_row = await db.get(Artifact, ok_done["id"])
                assert ok_row is not None and ok_row.state == ArtifactState.READY
                ok_s3_key = f"{art_settings.s3_prefix}{ok_row.storage_key}"
            assert _list_s3_keys(fake_s3, art_settings) == {ok_s3_key}

            # 2) 上传暂存后，另一事务将租户软删（is_deleted=1）-> 复用带旧 Tenant 缓存的 Session 完成上传必须 fail-closed
            async with sessions() as db:
                staged_init = await _init_artifact_upload_core(db, 1, filename="after_tdelete.txt", byte_size=16, settings=art_settings)
            _, staging_obj_key = parse_presigned_s3_url(staged_init["upload_url"])
            put_presigned_upload(staged_init["upload_url"], b"S" * 16, s3_client=fake_s3, content_type="text/plain")

            async with sessions() as cached_db:
                cached_tenant = await cached_db.get(Tenant, 1)
                assert cached_tenant is not None and cached_tenant.is_deleted == 0 and cached_tenant.status == 1
                await cached_db.commit()  # expire_on_commit=False 保留旧活跃 Tenant 缓存

                async with sessions.begin() as other_db:
                    other_t = await other_db.get(Tenant, 1)
                    assert other_t is not None
                    other_t.is_deleted = 1

                with pytest.raises(ArtifactQuotaExceededError, match="租户"):
                    await _complete_artifact_upload_core(cached_db, staged_init["artifact_id"], 1, settings=art_settings)

            # 行绝不为 READY，且 staging 与未提交 formal 对象均已清理，仅剩先前已提交的 ok_s3_key
            assert not fake_s3.exists(art_settings.s3_bucket, staging_obj_key)
            assert _list_s3_keys(fake_s3, art_settings) == {ok_s3_key}
            async with sessions() as db:
                aborted = await db.get(Artifact, staged_init["artifact_id"])
                assert aborted is not None
                assert aborted.state == ArtifactState.DELETED
                assert aborted.is_deleted == 1

        # 3) 缺失租户（tenant_id=999）发起上传同样 fail-closed
        with tenant_scope(999):
            async with sessions() as db:
                with pytest.raises(ArtifactQuotaExceededError, match="租户"):
                    await _init_artifact_upload_core(db, 1, filename="missing_tenant.txt", byte_size=8, settings=art_settings)
    finally:
        await engine.dispose()


@pytest.mark.anyio
async def test_issue43_shared_agent_grant_revoked_mid_run_fails_closed_on_artifact_publish(
    tmp_path: Path,
    fake_s3: InMemoryS3Client,
) -> None:
    """回归 (b)：
    用户 2 在运行由用户 1 共享的智能体期间，授权被中途撤销（ResourceGrant.is_deleted=1）->
    stage_generated_artifact / save_deliverable_text / promote_pending_run_artifacts（含预热旧缓存 Session）
    全部 fail-closed 拒绝发布并清理孤儿对象；所有者用户 1 运行自有智能体不受影响。
    """
    engine = create_test_sqlite_engine(tmp_path / "issue43-shared-agent-revoke.db")
    sessions = async_sessionmaker(engine, expire_on_commit=False)
    app_settings = _make_app_settings(tmp_path, bucket="test-i43-shared-revoke")
    art_settings = app_settings.artifact
    fake_s3.create_bucket(Bucket=art_settings.s3_bucket)

    try:
        with tenant_scope(1):
            await _seed_entities(sessions, quota_policy={})
            async with sessions.begin() as db:
                db.add(Admin(id=2, username="u43_consumer", password="x", role=UserRole.USER, status=1, is_deleted=0))
                db.add(TenantMember(tenant_id=1, user_id=2))
                db.add(
                    AgentConfig(
                        id=10,
                        tenant_id=1,
                        owner_id=1,
                        name="shared-agent-43",
                        default_model_id=1,
                        enabled=True,
                        published_version=1,
                        published_snapshot={"name": "shared-agent-43", "enabled": True},
                    )
                )
                db.add(
                    ResourceGrant(
                        tenant_id=1,
                        resource_type=ResourceType.AGENT.value,
                        resource_id=10,
                        grantee_type=GranteeType.USER.value,
                        grantee_id="2",
                        access_level=GrantAccessLevel.USE.value,
                        policy_payload={},
                        granted_by_user_id=1,
                        status=1,
                        is_deleted=0,
                    )
                )
                db.add(AgentSession(id="sess-u2-shared", owner_id=2, agent_id=10, thread_id="th-u2-shared", title="shared"))
                db.add(AgentSession(id="sess-u1-owned", owner_id=1, agent_id=10, thread_id="th-u1-owned", title="owned"))
                await db.flush()
                u2_run = await create_run(
                    db,
                    2,
                    input_text="shared agent run",
                    agent_id=10,
                    model_id=1,
                    session_id="sess-u2-shared",
                    thread_id="th-u2-shared",
                    workspace_mode=AgentWorkspaceMode.SHARED.value,
                    agent_config_version=1,
                    agent_system_prompt="",
                    agent_temperature=Decimal("1"),
                    agent_max_output_tokens=None,
                    agent_builtin_capabilities=[BuiltinCapability.CODE_EXECUTION.value],
                )
                u2_claimed = await claim_run(db, u2_run.id, worker_id="w-u2")
                u1_run = await create_run(
                    db,
                    1,
                    input_text="owner agent run",
                    agent_id=10,
                    model_id=1,
                    session_id="sess-u1-owned",
                    thread_id="th-u1-owned",
                    workspace_mode=AgentWorkspaceMode.SHARED.value,
                    agent_config_version=1,
                    agent_system_prompt="",
                    agent_temperature=Decimal("1"),
                    agent_max_output_tokens=None,
                    agent_builtin_capabilities=[BuiltinCapability.CODE_EXECUTION.value],
                )
                u1_claimed = await claim_run(db, u1_run.id, worker_id="w-u1")

            # 撤权前：用户 2 可正常发布 READY 与 PENDING 交付物
            before_ok = await stage_generated_artifact(
                sessions,
                u2_claimed.id,
                2,
                u2_claimed.lease_token or "",
                "before_revoke.txt",
                b"ok-before",
                publish_ready=True,
                action_id="act-shared-before",
                expected_lease_epoch=int(u2_claimed.lease_epoch or 0),
                settings=art_settings,
            )
            pending_before = await stage_generated_artifact(
                sessions,
                u2_claimed.id,
                2,
                u2_claimed.lease_token or "",
                "pending_before_revoke.txt",
                b"pending-before",
                publish_ready=False,
                checkpoint_id="ckpt-shared-1",
                source_path="output/pending_before_revoke.txt",
                expected_lease_epoch=int(u2_claimed.lease_epoch or 0),
                settings=art_settings,
            )
            keys_before_revoke = {
                f"{art_settings.s3_prefix}{before_ok.storage_key}",
                f"{art_settings.s3_prefix}{pending_before.storage_key}",
            }
            assert _list_s3_keys(fake_s3, art_settings) == keys_before_revoke

            # 预热复用 Session（缓存旧 ResourceGrant），随后另一事务撤销该共享智能体授权
            async with sessions() as cached_db:
                cached_grant = await cached_db.scalar(
                    select(ResourceGrant).where(
                        ResourceGrant.resource_type == ResourceType.AGENT.value,
                        ResourceGrant.resource_id == 10,
                        ResourceGrant.grantee_id == "2",
                    )
                )
                cached_run = await cached_db.get(AgentRun, u2_claimed.id)
                assert cached_grant is not None and cached_grant.is_deleted == 0 and cached_run is not None
                await cached_db.commit()

                async with sessions.begin() as other_db:
                    other_g = await other_db.scalar(
                        select(ResourceGrant).where(
                            ResourceGrant.resource_type == ResourceType.AGENT.value,
                            ResourceGrant.resource_id == 10,
                            ResourceGrant.grantee_id == "2",
                        )
                    )
                    assert other_g is not None
                    other_g.is_deleted = 1

                # 1) stage_generated_artifact 拒绝并清理孤儿对象
                with pytest.raises(ArtifactQuotaExceededError, match="授权已撤销"):
                    await stage_generated_artifact(
                        sessions,
                        u2_claimed.id,
                        2,
                        u2_claimed.lease_token or "",
                        "after_revoke_stage.txt",
                        b"blocked-stage",
                        publish_ready=True,
                        action_id="act-shared-after",
                        expected_lease_epoch=int(u2_claimed.lease_epoch or 0),
                        settings=art_settings,
                    )

                # 2) save_deliverable_text 在复用缓存 Session 上同样穿透缓存并 fail-closed
                with pytest.raises(ArtifactQuotaExceededError, match="授权已撤销"):
                    await save_deliverable_text(
                        cached_db,
                        run_id=u2_claimed.id,
                        owner_id=2,
                        filename="after_revoke_text.md",
                        text="blocked-text",
                        settings=art_settings,
                    )
                await cached_db.rollback()

                # 3) promote_pending_run_artifacts 在复用缓存 Session 上同样 fail-closed，不晋升 PENDING
                cached_run.checkpoint_id = "ckpt-shared-1"
                await cached_db.flush()
                with pytest.raises(ArtifactQuotaExceededError, match="授权已撤销"):
                    await promote_pending_run_artifacts(
                        cached_db,
                        cached_run,
                        shanghai_now(naive=True),
                        artifact_settings=art_settings,
                    )
                await cached_db.rollback()

            assert _list_s3_keys(fake_s3, art_settings) == keys_before_revoke
            async with sessions() as db:
                p_check = await db.get(Artifact, pending_before.id)
                assert p_check is not None and p_check.state == ArtifactState.PENDING

            # 4) 所有者用户 1 运行同一智能体（无 ResourceGrant）仍可正常发布交付物
            owner_ok = await stage_generated_artifact(
                sessions,
                u1_claimed.id,
                1,
                u1_claimed.lease_token or "",
                "owner_still_ok.txt",
                b"owner-ok",
                publish_ready=True,
                action_id="act-owner-ok",
                expected_lease_epoch=int(u1_claimed.lease_epoch or 0),
                settings=art_settings,
            )
            assert owner_ok.state == ArtifactState.READY
    finally:
        await engine.dispose()


# ---------------------------------------------------------------------------
# 5. 真实隔离 PG16（127.0.0.1:15433）双连接并发竞争、并发晋升与失权重试
# ---------------------------------------------------------------------------


@pytest.mark.slow
@pytest.mark.anyio
async def test_pg16_issue43_dual_connection_quota_race_concurrent_promote_and_lease_loss(
    fake_s3: InMemoryS3Client,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """PG16 真实双连接并发实测（自动建隔离临时库并在 finally 中 dispose + DROP DATABASE）：
    1) 双连接同步屏障争抢最后一个配额名额（已有 1/2，上限 2）：严格 1 胜 1 拒，零超额、零死锁、失败方孤儿对象已清理；
    2) PG16 READ COMMITTED 下上传中另一连接收紧租户配额（含 save_deliverable_text 开放事务内 Session 缓存穿透与上传完成）；
    3) 并发显式发布 vs complete_run -> promote_pending_run_artifacts：严格遵守无环锁序，零 AB-BA 死锁、零超额、零重复写；
    4) 执行器失权（lease_epoch 推进）拦截 + 新主重试与同 publication_key 幂等重放。
    """
    db_name = f"yp_issue43_{uuid4().hex[:10]}"
    urls = _pg_urls(db_name)
    if urls is None:
        pytest.skip("当前环境未配置 PostgreSQL 连接，跳过 PG16 双连接配额并发实验")
    admin_url, test_url = urls
    admin_engine = create_async_engine(admin_url, isolation_level="AUTOCOMMIT")
    try:
        async with admin_engine.connect() as conn:
            await conn.execute(text(f'CREATE DATABASE "{db_name}" TEMPLATE template0 ENCODING \'UTF8\''))
    except Exception as exc:
        await admin_engine.dispose()
        pytest.skip(f"PostgreSQL 不可用，跳过 PG16 双连接配额并发实验: {exc}")

    test_engine = create_async_engine(test_url, pool_size=8, max_overflow=4)
    sessions = async_sessionmaker(test_engine, expire_on_commit=False)
    art_settings = ArtifactStorageSettings(
        s3_bucket=f"test-pg-i43-{uuid4().hex[:6]}",
        s3_prefix="y-point/artifacts/",
        owner_max_files=50,
        owner_max_bytes=10 * 1024 * 1024,
    )
    fake_s3.create_bucket(Bucket=art_settings.s3_bucket)

    try:
        async with test_engine.begin() as conn:
            await conn.execute(text("CREATE EXTENSION IF NOT EXISTS vector"))
            await conn.execute(text("CREATE EXTENSION IF NOT EXISTS pg_trgm"))
            await conn.run_sync(Base.metadata.create_all)

        with tenant_scope(1):
            await _seed_entities(
                sessions,
                quota_policy={
                    "artifact_max_file_bytes": 64,
                    "artifact_max_total_bytes": 48,
                    "artifact_max_file_count": 2,
                },
            )

            # ------------------------------------------------------------------
            # 场景 1：双连接同步屏障争抢最后一个配额名额（已有 first.txt 20 B，上限 2 份 / 48 B）
            # ------------------------------------------------------------------
            run1 = await _seed_claimed_run(sessions, worker_id="w-pg-1")
            first_art = await stage_generated_artifact(
                sessions,
                run1.id,
                1,
                run1.lease_token or "",
                "first.txt",
                b"F" * 20,
                publish_ready=True,
                action_id="pg-first",
                expected_lease_epoch=int(run1.lease_epoch or 0),
                settings=art_settings,
            )

            barrier_slot = asyncio.Barrier(2)
            orig_commit_temp = artifact_store.commit_temp_blob

            async def _barrier_commit_temp(temp_path: Path, key: str, **kwargs: Any) -> None:
                await orig_commit_temp(temp_path, key, **kwargs)
                await asyncio.wait_for(barrier_slot.wait(), timeout=10.0)

            monkeypatch.setattr(artifact_store, "commit_temp_blob", _barrier_commit_temp)

            async def _race_publish(name: str, action_id: str) -> tuple[bool, str]:
                try:
                    art = await stage_generated_artifact(
                        sessions,
                        run1.id,
                        1,
                        run1.lease_token or "",
                        name,
                        b"R" * 20,
                        publish_ready=True,
                        action_id=action_id,
                        expected_lease_epoch=int(run1.lease_epoch or 0),
                        settings=art_settings,
                    )
                    return True, art.id
                except ArtifactQuotaExceededError as exc:
                    return False, str(exc)

            res_a, res_b = await asyncio.gather(
                _race_publish("race_a.txt", "pg-race-a"),
                _race_publish("race_b.txt", "pg-race-b"),
            )
            monkeypatch.setattr(artifact_store, "commit_temp_blob", orig_commit_temp)

            outcomes = [res_a, res_b]
            assert sum(1 for ok, _ in outcomes if ok) == 1, f"应严格 1 胜 1 拒，实际: {outcomes}"
            assert sum(1 for ok, _ in outcomes if not ok) == 1

            async with sessions() as db:
                ready_r1 = list(
                    (
                        await db.scalars(
                            select(Artifact).where(
                                Artifact.run_id == run1.id,
                                Artifact.state == ArtifactState.READY,
                                Artifact.is_deleted == 0,
                            )
                        )
                    ).all()
                )
            assert len(ready_r1) == 2
            assert sum(int(a.byte_size or 0) for a in ready_r1) == 40 <= 48
            assert any(a.id == first_art.id for a in ready_r1)
            # S3 中仅存 2 个已提交对象，失败方的孤儿对象已彻底清理
            expected_r1_keys = {f"{art_settings.s3_prefix}{a.storage_key}" for a in ready_r1}
            assert _list_s3_keys(fake_s3, art_settings) == expected_r1_keys

            # ------------------------------------------------------------------
            # 场景 2：PG16 READ COMMITTED 下，开放事务中上传完成瞬间另一连接收紧租户配额
            #        验证 save_deliverable_text 穿透 Session 缓存拦截并清理孤儿
            # ------------------------------------------------------------------
            await _update_tenant_quota(
                sessions,
                {"artifact_max_file_bytes": 100, "artifact_max_total_bytes": 200, "artifact_max_file_count": 5},
            )
            run2 = await _seed_claimed_run(sessions, worker_id="w-pg-2")
            r2_first = await stage_generated_artifact(
                sessions,
                run2.id,
                1,
                run2.lease_token or "",
                "r2_first.txt",
                b"1" * 20,
                publish_ready=True,
                action_id="pg-r2-first",
                expected_lease_epoch=int(run2.lease_epoch or 0),
                settings=art_settings,
            )
            keys_before_r2_text = _list_s3_keys(fake_s3, art_settings)

            orig_write_bytes = artifact_store.write_bytes_blob

            async def _write_then_tighten_other_conn(key: str, data: bytes, **kwargs: Any) -> None:
                await orig_write_bytes(key, data, **kwargs)
                # 另一独立 PG 连接提交租户收紧：单文件 10 B、文件数 1
                await _update_tenant_quota(
                    sessions,
                    {"artifact_max_file_bytes": 10, "artifact_max_total_bytes": 24, "artifact_max_file_count": 1},
                )

            monkeypatch.setattr(artifact_store, "write_bytes_blob", _write_then_tighten_other_conn)
            async with sessions.begin() as db_open:
                # 在同一开放事务内提前读取 Tenant，刻意填充 db_open.identity_map
                pre_t = await db_open.get(Tenant, 1)
                assert pre_t is not None and pre_t.quota_policy["artifact_max_file_bytes"] == 100
                with pytest.raises(ArtifactQuotaExceededError):
                    await save_deliverable_text(
                        db_open,
                        run_id=run2.id,
                        owner_id=1,
                        filename="r2_blocked.md",
                        text="B" * 20,
                        settings=art_settings,
                    )
            monkeypatch.setattr(artifact_store, "write_bytes_blob", orig_write_bytes)

            assert _list_s3_keys(fake_s3, art_settings) == keys_before_r2_text
            async with sessions() as db:
                r2_ready = list(
                    (
                        await db.scalars(
                            select(Artifact).where(
                                Artifact.run_id == run2.id,
                                Artifact.state == ArtifactState.READY,
                                Artifact.is_deleted == 0,
                            )
                        )
                    ).all()
                )
                assert [a.id for a in r2_ready] == [r2_first.id]

            # ------------------------------------------------------------------
            # 场景 3：双连接并发显式发布 vs complete_run -> promote_pending_run_artifacts
            #        验证无环锁序（AgentRun -> artifact_quota -> Artifact）零 AB-BA 死锁、零超额、零重复写
            # ------------------------------------------------------------------
            await _update_tenant_quota(
                sessions,
                {"artifact_max_file_bytes": 64, "artifact_max_total_bytes": 48, "artifact_max_file_count": 2},
            )
            run3 = await _seed_claimed_run(sessions, worker_id="w-pg-3")
            r3_first = await stage_generated_artifact(
                sessions,
                run3.id,
                1,
                run3.lease_token or "",
                "r3_first.txt",
                b"A" * 20,
                publish_ready=True,
                action_id="pg-r3-first",
                expected_lease_epoch=int(run3.lease_epoch or 0),
                settings=art_settings,
            )
            if promote_pending_run_artifacts not in iter_run_completion_hooks():
                register_run_completion_hook("artifacts_promotion", promote_pending_run_artifacts)
            async with sessions.begin() as db:
                snap3 = await save_step_snapshot(
                    db,
                    thread_id=run3.thread_id,
                    run_id=run3.id,
                    owner_id=1,
                    node_name="completed",
                    step_index=1,
                    state=HarnessState(),
                    lease_token=run3.lease_token or "",
                    tenant_id=1,
                )
                row3 = await db.get(AgentRun, run3.id)
                assert row3 is not None
                row3.checkpoint_id = snap3.id
                snap3_id = snap3.id
            r3_pending = await stage_generated_artifact(
                sessions,
                run3.id,
                1,
                run3.lease_token or "",
                "r3_auto.txt",
                b"P" * 20,
                publish_ready=False,
                replace_pending=True,
                checkpoint_id=snap3_id,
                source_path="output/r3_auto.txt",
                expected_lease_epoch=int(run3.lease_epoch or 0),
                settings=art_settings,
            )
            assert r3_pending.state == ArtifactState.PENDING

            barrier_promote = asyncio.Barrier(2)

            async def _concurrent_explicit() -> str:
                await asyncio.wait_for(barrier_promote.wait(), timeout=10.0)
                try:
                    art = await stage_generated_artifact(
                        sessions,
                        run3.id,
                        1,
                        run3.lease_token or "",
                        "r3_explicit.txt",
                        b"E" * 20,
                        publish_ready=True,
                        action_id="pg-r3-explicit",
                        source_path="output/r3_explicit.txt",
                        expected_lease_epoch=int(run3.lease_epoch or 0),
                        settings=art_settings,
                    )
                    return f"published:{art.id}"
                except (ArtifactQuotaExceededError, ArtifactValidationError) as exc:
                    return f"rejected:{type(exc).__name__}"

            async def _concurrent_complete() -> str:
                await asyncio.wait_for(barrier_promote.wait(), timeout=10.0)
                async with sessions.begin() as db:
                    completed = await complete_run(
                        db,
                        run3.id,
                        attempt_from_run(run3),
                        checkpoint_id=snap3_id,
                        final_text="done",
                        artifact_settings=art_settings,
                    )
                    return f"completed:{completed.state}"

            explicit_outcome, complete_outcome = await asyncio.gather(
                _concurrent_explicit(),
                _concurrent_complete(),
            )
            assert complete_outcome == f"completed:{RunState.COMPLETED}"
            assert explicit_outcome.startswith(("published:", "rejected:"))

            async with sessions() as db:
                r3_ready = list(
                    (
                        await db.scalars(
                            select(Artifact).where(
                                Artifact.run_id == run3.id,
                                Artifact.state == ArtifactState.READY,
                                Artifact.is_deleted == 0,
                            )
                        )
                    ).all()
                )
            # 无论谁先拿到 AgentRun 锁，最终 READY 交付物严格为 2 份（40 B <= 48 B），零超额、零重复写
            assert len(r3_ready) == 2
            assert sum(int(a.byte_size or 0) for a in r3_ready) == 40 <= 48
            assert any(a.id == r3_first.id for a in r3_ready)

            # ------------------------------------------------------------------
            # 场景 4：失权（lease_epoch/token 接管）拦截 + 新主重试与同 publication_key 幂等重放
            # ------------------------------------------------------------------
            run4 = await _seed_claimed_run(sessions, worker_id="w-pg-old")
            old_epoch = int(run4.lease_epoch or 0)
            old_token = run4.lease_token or ""
            keys_before_r4 = _list_s3_keys(fake_s3, art_settings)

            async def _commit_temp_then_takeover(temp_path: Path, key: str, **kwargs: Any) -> None:
                await orig_commit_temp(temp_path, key, **kwargs)
                # 模拟旧执行器锁外上传完对象后，新执行器接管 Run（推进 lease_epoch 与 lease_token）
                async with sessions.begin() as db:
                    r4 = await db.get(AgentRun, run4.id)
                    assert r4 is not None
                    r4.lease_epoch = old_epoch + 1
                    r4.lease_token = f"{old_epoch + 1}:takeover-token"
                    r4.worker_id = "w-pg-new"

            monkeypatch.setattr(artifact_store, "commit_temp_blob", _commit_temp_then_takeover)
            with pytest.raises(ArtifactValidationError, match="运行授权已失效"):
                await stage_generated_artifact(
                    sessions,
                    run4.id,
                    1,
                    old_token,
                    "takeover.txt",
                    b"T" * 20,
                    publish_ready=True,
                    action_id="pg-r4-act",
                    expected_lease_epoch=old_epoch,
                    settings=art_settings,
                )
            monkeypatch.setattr(artifact_store, "commit_temp_blob", orig_commit_temp)
            # 旧执行器失权被拦，孤儿 S3 对象已清理，零写入
            assert _list_s3_keys(fake_s3, art_settings) == keys_before_r4

            # 新执行器以新 lease_epoch / lease_token 重试同 action_id 成功，且重复重放严格幂等（零重复写）
            new_epoch = old_epoch + 1
            new_token = f"{new_epoch}:takeover-token"
            won = await stage_generated_artifact(
                sessions,
                run4.id,
                1,
                new_token,
                "takeover.txt",
                b"T" * 20,
                publish_ready=True,
                action_id="pg-r4-act",
                expected_lease_epoch=new_epoch,
                settings=art_settings,
            )
            replayed = await stage_generated_artifact(
                sessions,
                run4.id,
                1,
                new_token,
                "takeover.txt",
                b"T" * 20,
                publish_ready=True,
                action_id="pg-r4-act",
                expected_lease_epoch=new_epoch,
                settings=art_settings,
            )
            assert replayed.id == won.id
            async with sessions() as db:
                r4_rows = list(
                    (
                        await db.scalars(
                            select(Artifact).where(
                                Artifact.run_id == run4.id,
                                Artifact.state == ArtifactState.READY,
                                Artifact.is_deleted == 0,
                            )
                        )
                    ).all()
                )
            assert [a.id for a in r4_rows] == [won.id]
    finally:
        await test_engine.dispose()
        async with admin_engine.connect() as conn:
            await conn.execute(
                text(
                    "SELECT pg_terminate_backend(pid) FROM pg_stat_activity "
                    "WHERE datname = :db_name AND pid <> pg_backend_pid()"
                ),
                {"db_name": db_name},
            )
            await conn.execute(text(f'DROP DATABASE IF EXISTS "{db_name}"'))
        await admin_engine.dispose()
