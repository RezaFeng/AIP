# -*- coding: utf-8 -*-
"""P1-10 & P1-11 生产事实装配、能力收窄、运行中撤权与委派深度上限一致性验收测试。"""

from __future__ import annotations

import asyncio
from collections.abc import Sequence
from decimal import Decimal
import json
from pathlib import Path
from typing import Any

from pydantic import BaseModel
from pydantic_ai.exceptions import ToolFailed
from pydantic_ai.messages import ToolCallPart
import pytest
from sqlalchemy import select
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

from app.models.artifact import Artifact

from app.core.enums.agent import AgentWorkspaceMode
from app.core.enums.governance import GrantAccessLevel, GranteeType, ResourceType, TenantMemberStatus
from app.core.enums.model import ModelCapability
from app.core.enums.run import RunTriggerSource
from app.core.enums.tool import (
    BuiltinCapability,
    CapabilityOperation,
    CapabilityResource,
    RecoveryPolicy,
    ToolActionDomain,
    ToolApprovalMode,
    ToolAuthOutcome,
    ToolAuthReason,
    ToolEffect,
)
from app.core.security import build_execution_principal_from_run
from app.core.settings import AppSettings, ArtifactStorageSettings, CodeSandboxSettings, RunRuntimeSettings
from app.core.tenant import tenant_scope
from app.models.agent import AgentConfig
from app.models.auth import Admin
from app.models.governance import ResourceGrant
from app.models.provider import ModelCatalog, ProviderConnection
from app.models.run import AgentRun
from app.models.session import AgentSession
from app.models.tenant import Tenant, TenantMember
from app.services.auth.authorization import resolve_run_policy_facts
from app.services.auth.delegation import (
    Capability,
    ToolAuthorizationDecision,
    ToolDefinition,
    ToolPolicyFacts,
    agent_delegation_capability,
    artifact_capability,
    infer_tool_capability,
    sandbox_capability,
    tighten_authorization_decisions,
    workspace_capability,
)
from app.services.runtime.attempts import claim_run
from app.services.runtime.lifecycle import create_run
from app.services.sandbox.backends.bwrap import LocalBwrapBackend
from app.services.sandbox.lifecycle import SandboxSessionManager, resolve_sandbox_scope_chain_from_db
from app.services.sandbox.workspace import SandboxWorkspaceBackend
from app.services.tools.bindings import (
    ToolCatalogEntry,
    ToolContext,
    ToolSourceContext,
    ToolSpec,
    build_tool_spec,
    make_native_tool,
    make_worker_tool_resolver,
)
from app.services.tools.builtin.workspace import WorkspaceToolSource
from app.services.tools.invocation import run_governed_tool_call
from tests.support.v2 import create_test_sqlite_engine


def test_infer_tool_capability_maps_present_files_and_delegation_tools_correctly() -> None:
    """纯单测：present_files 即使标为 EPHEMERAL_SANDBOX 也推导为 ARTIFACT:PUBLISH；delegate_to_agent 推导为 AGENT:DELEGATE。"""
    run = AgentRun(
        id="run-infer",
        tenant_id=1,
        owner_id=1,
        thread_id="t-infer",
        workspace_mode=AgentWorkspaceMode.SHARED.value,
    )
    principal = build_execution_principal_from_run(run)
    facts = ToolPolicyFacts(
        principal=principal,
        max_delegation_depth=2,
        artifact_max_file_bytes=4096,
        artifact_max_total_bytes=8192,
    )

    present_def = ToolDefinition(
        name="present_files",
        effect=ToolEffect.WRITE,
        recovery=RecoveryPolicy.IDEMPOTENT,
        action_domain=ToolActionDomain.EPHEMERAL_SANDBOX,
    )
    present_cap = infer_tool_capability(present_def, principal=principal, facts=facts)
    assert present_cap.resource == CapabilityResource.ARTIFACT
    assert present_cap.operation == CapabilityOperation.PUBLISH
    assert present_cap.constraint_map()["max_file_bytes"] == 4096
    assert present_cap.constraint_map()["max_total_bytes"] == 8192

    delegate_def = ToolDefinition(
        name="delegate_to_agent",
        effect=ToolEffect.WRITE,
        recovery=RecoveryPolicy.IDEMPOTENT,
        action_domain=ToolActionDomain.CONTROL_PLANE,
    )
    delegate_cap = infer_tool_capability(delegate_def, principal=principal, facts=facts)
    assert delegate_cap.resource == CapabilityResource.AGENT
    assert delegate_cap.operation == CapabilityOperation.DELEGATE
    assert delegate_cap.constraint_map()["max_depth"] == 2


class _EmptyArgs(BaseModel):
    pass


class _DelegationProbeToolSource:
    """真实 ToolSource 协议实现：暴露 delegate_to_agent 供 make_worker_tool_resolver + run_governed_tool_call 联测。"""

    catalog_entries: tuple[ToolCatalogEntry, ...] = (
        ToolCatalogEntry(
            model_name="delegate_to_agent",
            display_name="委派子代理",
            description="委派子代理执行子任务",
            tier="system",
            prompt_group="delegation",
        ),
    )

    async def specs(self, db: AsyncSession, run: AgentRun, *, context: ToolSourceContext) -> Sequence[ToolSpec]:
        del db

        def _factory(tool_ctx: ToolContext):
            async def _handler(_ctx: ToolContext, _args: dict[str, Any]) -> str:
                return json.dumps({"delegated": True})

            return make_native_tool(
                name="delegate_to_agent",
                description="委派子代理",
                handler=_handler,
                args_model=_EmptyArgs,
                base_context=tool_ctx,
            )

        return (
            build_tool_spec(
                ToolDefinition(
                    name="delegate_to_agent",
                    effect=ToolEffect.WRITE,
                    recovery=RecoveryPolicy.IDEMPOTENT,
                    action_domain=ToolActionDomain.ORCHESTRATION_DISPATCH,
                ),
                factory=_factory,
                enabled=lambda current: current.id == run.id,
                run=run,
                facts=context.policy_facts,
                resource_type="delegation",
                resource_id=run.id,
            ),
        )


@pytest.mark.slow
@pytest.mark.anyio
async def test_p1_11_resolve_run_policy_facts_full_assembly_narrowing_revocation_and_depth_limit(
    tmp_path: Path,
) -> None:
    """P1-11 生产端到端验收：
    1) resolve_run_policy_facts 完整填充 tenant_capabilities、principal_capabilities、delegation_capability_constraints、
       max_delegation_depth、artifact_max_*、sandbox_network_enabled 等字段；
    2) Tenant + ResourceGrant 收窄后，make_worker_tool_resolver 工具可见性与 run_governed_tool_call 拒绝结果一致；
    3) 运行中停用租户成员（撤权）立即在 run_governed_tool_call 拒绝执行；
    4) 委派链达到 max_delegation_depth 上限时，make_worker_tool_resolver 隐藏委派工具且 run_governed_tool_call 拒绝返回 DELEGATION_DEPTH_EXCEEDED。
    """
    engine = create_test_sqlite_engine(tmp_path / "p1-11.db")
    sessions = async_sessionmaker(engine, expire_on_commit=False)
    ws_root = tmp_path / "ws"
    ws_root.mkdir()
    settings = AppSettings(
        artifact=ArtifactStorageSettings(
            generated_max_bytes=10 * 1024 * 1024,
            owner_max_bytes=50 * 1024 * 1024,
        ),
        code_sandbox=CodeSandboxSettings(
            backend="bwrap",
            storage_dir=str(tmp_path / "bwrap"),
            workspace_dir=str(ws_root),
            enable_network_deny_policy=False,
        ),
        run=RunRuntimeSettings(max_delegation_depth=2),
    )
    backend = LocalBwrapBackend(settings.code_sandbox, allow_unsafe_fallback=True)
    backend._bwrap_mode = "none"
    manager = SandboxSessionManager(backend=backend, settings=settings, owns_backend=False)

    try:
        with tenant_scope(1):
            async with sessions.begin() as db:
                db.add(
                    Tenant(
                        id=1,
                        slug="enterprise",
                        name="Enterprise",
                        quota_policy={
                            "artifact_max_file_bytes": 2048,
                            "artifact_max_total_bytes": 4096,
                        },
                        governance_policy={
                            "sandbox_network_enabled": False,
                            "max_delegation_depth": 2,
                        },
                    )
                )
                db.add(Admin(id=1, username="owner", password="x", role="admin"))
                db.add(Admin(id=2, username="member", password="x", role="user"))
                db.add(TenantMember(tenant_id=1, user_id=1, member_status=TenantMemberStatus.ACTIVE.value))
                db.add(TenantMember(tenant_id=1, user_id=2, member_status=TenantMemberStatus.ACTIVE.value))
                db.add(
                    ProviderConnection(
                        id=1,
                        tenant_id=1,
                        name="p1",
                        name_key="p1",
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
                        external_id="m1",
                        display_name="m1",
                        creator_id=1,
                        capability_overrides={ModelCapability.TOOLS.value: True},
                    )
                )
                db.add(
                    AgentConfig(
                        id=10,
                        owner_id=1,
                        name="shared-agent",
                        default_model_id=1,
                        published_version=1,
                        published_snapshot={"name": "shared-agent", "enabled": True},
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
                        granted_by_user_id=1,
                        policy_payload={
                            "artifact_max_file_bytes": 1024,
                            "max_delegation_depth": 2,
                        },
                    )
                )
                db.add(AgentSession(id="s-auth", owner_id=2, agent_id=10, thread_id="t-auth-root", title="auth"))

            async def _mk_run(
                *,
                parent_run_id: str | None = None,
                thread_id: str | None = None,
                workspace_mode: str = AgentWorkspaceMode.SHARED.value,
                trigger_source: str = RunTriggerSource.USER.value,
            ) -> AgentRun:
                async with sessions.begin() as db:
                    r = await create_run(
                        db,
                        2,
                        input_text="check",
                        agent_id=10,
                        model_id=1,
                        session_id="s-auth",
                        thread_id=thread_id,
                        parent_run_id=parent_run_id,
                        workspace_mode=workspace_mode,
                        trigger_source=trigger_source,
                        agent_config_version=1,
                        agent_system_prompt="",
                        agent_temperature=Decimal("1"),
                        agent_max_output_tokens=None,
                        agent_builtin_capabilities=[
                            BuiltinCapability.CODE_EXECUTION.value,
                            BuiltinCapability.SUBAGENT_DELEGATION.value,
                        ],
                    )
                    return await claim_run(db, r.id)

            root_run = await _mk_run(thread_id="t-auth-root", workspace_mode=AgentWorkspaceMode.SHARED.value)
            child_run = await _mk_run(
                parent_run_id=root_run.id,
                workspace_mode=AgentWorkspaceMode.ISOLATED.value,
                trigger_source=RunTriggerSource.DELEGATION.value,
            )
            grandchild_run = await _mk_run(
                parent_run_id=child_run.id,
                workspace_mode=AgentWorkspaceMode.ISOLATED.value,
                trigger_source=RunTriggerSource.DELEGATION.value,
            )

            # 1) 验证 resolve_run_policy_facts 生产事实完整填充
            async with sessions() as db:
                root_facts = await resolve_run_policy_facts(db, root_run, settings=settings)
                gc_facts = await resolve_run_policy_facts(db, grandchild_run, settings=settings)

            assert root_facts.principal_active is True
            assert root_facts.max_delegation_depth == 2
            assert root_facts.sandbox_network_enabled is False
            # Tenant 2048 ∩ ResourceGrant 1024 -> 1024
            assert root_facts.artifact_max_file_bytes == 1024
            assert root_facts.artifact_max_total_bytes == 4096
            assert len(root_facts.tenant_capabilities) >= 4
            assert len(root_facts.principal_capabilities) >= 6
            assert gc_facts.principal.delegation_depth == 2
            assert gc_facts.delegation_workspace_mode == AgentWorkspaceMode.ISOLATED.value
            assert gc_facts.delegation_capabilities is not None
            assert BuiltinCapability.SUBAGENT_DELEGATION.value in gc_facts.delegation_capabilities
            assert any(
                c.resource == CapabilityResource.AGENT and c.operation == CapabilityOperation.DELEGATE
                for c in gc_facts.delegation_capability_constraints
            )

            # 2) 验证委派深度上限：根（depth=0）可见并允许调用 delegate_to_agent；孙（depth=2 >= 2）不可见且调用被拒
            resolver = make_worker_tool_resolver(
                sessions,
                sources=(WorkspaceToolSource(), _DelegationProbeToolSource()),
                sandbox_manager=manager,
                settings=settings,
            )
            async with sessions() as db:
                root_toolset = await resolver(db, root_run)
                gc_toolset = await resolver(db, grandchild_run)

            assert any(t.name == "delegate_to_agent" for t in root_toolset.tools)
            assert root_toolset.tool_specs["delegate_to_agent"].decision.is_allowed
            assert gc_toolset.tool_specs["delegate_to_agent"].decision.is_denied
            assert gc_toolset.tool_specs["delegate_to_agent"].decision.reason == ToolAuthReason.DELEGATION_DEPTH_EXCEEDED
            # ToolRegistry.resolve 对被拒工具替换为阻断处理器，与 run_governed_tool_call 拒绝结果一致
            gc_delegate_tool = next(t for t in gc_toolset.tools if t.name == "delegate_to_agent")
            from pydantic_ai.tools import RunContext
            from pydantic_ai.usage import RunUsage

            gc_tool_block_raw = await gc_delegate_tool.function(RunContext(deps=None, model=None, usage=RunUsage()))  # type: ignore[arg-type]
            gc_tool_block = json.loads(str(gc_tool_block_raw))
            assert gc_tool_block["blocked"] is True
            assert gc_tool_block["reason"] == ToolAuthReason.DELEGATION_DEPTH_EXCEEDED.value

            sem = asyncio.Semaphore(2)

            async def _call_governed(
                target_run: AgentRun,
                tool_name: str,
                call_id: str,
                spec: ToolSpec,
                args: dict[str, Any],
                managed_names: frozenset[str],
            ) -> Any:
                return await run_governed_tool_call(
                    sessions=sessions,
                    run_id=target_run.id,
                    owner_id=2,
                    lease_token=target_run.lease_token or "",
                    settings=settings,
                    call=ToolCallPart(tool_name=tool_name, args=args, tool_call_id=call_id),
                    args=args,
                    handler=lambda _a: _async_str("should-not-run"),
                    spec=spec,
                    active_skill_allowed=None,
                    managed_tool_names=managed_names,
                    session_allowed_names=frozenset(),
                    approved_call_ids=set(),
                    tool_call_semaphore=sem,
                    tool_timeout_seconds=30,
                    batch_size=1,
                    action_batch_size=1,
                    control_plane=False,
                )

            gc_call_res = await _call_governed(
                grandchild_run,
                "delegate_to_agent",
                "call-gc-depth",
                gc_toolset.tool_specs["delegate_to_agent"],
                {},
                frozenset(gc_toolset.tool_specs.keys()),
            )
            gc_payload = json.loads(str(gc_call_res))
            assert gc_payload["blocked"] is True
            assert gc_payload["reason"] == ToolAuthReason.DELEGATION_DEPTH_EXCEEDED.value

            # 3) 能力收窄：租户收窄 workspace_mode_ceiling=readonly -> 写工具不可见且调用被拒
            async with sessions.begin() as db:
                t = await db.get(Tenant, 1)
                assert t is not None
                t.governance_policy = {
                    **dict(t.governance_policy or {}),
                    "workspace_mode_ceiling": AgentWorkspaceMode.READONLY.value,
                }
            async with sessions() as db:
                narrowed_toolset = await resolver(db, root_run)
            assert not any(t.name == "delete_workspace_file" for t in narrowed_toolset.tools)
            assert "delete_workspace_file" not in narrowed_toolset.tool_specs

            narrowed_call = await _call_governed(
                root_run,
                "delete_workspace_file",
                "call-ro-narrow",
                root_toolset.tool_specs["delete_workspace_file"],
                {"path": "a.txt"},
                frozenset(root_toolset.tool_specs.keys()),
            )
            narrowed_payload = json.loads(str(narrowed_call))
            assert narrowed_payload["blocked"] is True
            assert narrowed_payload["reason"] == ToolAuthReason.READONLY_WORKSPACE.value

            # 4) 运行中撤权：停用租户成员 -> resolver 与 run_governed_tool_call 一致拒绝执行
            async with sessions.begin() as db:
                member = await db.scalar(
                    select(TenantMember).where(TenantMember.tenant_id == 1, TenantMember.user_id == 2)
                )
                assert member is not None
                member.member_status = TenantMemberStatus.SUSPENDED.value

            async with sessions() as db:
                revoked_facts = await resolve_run_policy_facts(db, root_run, settings=settings)
                revoked_toolset = await resolver(db, root_run)
            assert revoked_facts.principal_active is False
            assert revoked_facts.principal_denial_reason == ToolAuthReason.PRINCIPAL_INACTIVE
            assert revoked_toolset.tool_specs["delegate_to_agent"].decision.is_denied
            with pytest.raises(PermissionError, match="未激活或已停用"):
                await _call_governed(
                    root_run,
                    "delegate_to_agent",
                    "call-revoked-midrun",
                    root_toolset.tool_specs["delegate_to_agent"],
                    {},
                    frozenset(root_toolset.tool_specs.keys()),
                )
    finally:
        await manager.aclose()
        await engine.dispose()


async def _async_str(value: str) -> str:
    return value


def test_tighten_authorization_decisions_merges_outcome_and_capabilities_independently() -> None:
    """P1-10/P1-11 纯单测：裁决严重度与能力上限/有效档位/约束独立收紧；ALLOW+ALLOW 运行期放宽绝不扩权，收窄立即生效。"""
    base_art = ToolAuthorizationDecision(
        outcome=ToolAuthOutcome.ALLOW,
        reason=ToolAuthReason.ALLOWED,
        constraints=("caller",),
        effective_tier=ToolApprovalMode.CONTROLLED_WRITE.value,
        effective_capabilities=(
            Capability.of(
                CapabilityResource.ARTIFACT,
                CapabilityOperation.PUBLISH,
                max_file_bytes=32,
                max_single_bytes=32,
                max_total_bytes=48,
                max_file_count=2,
                max_files=2,
                timeout_seconds=15,
                max_timeout_seconds=15,
                max_subagent_budget=1,
                max_depth=1,
                network_enabled=False,
                allow_network=False,
                allowed_scopes=("scope-a",),
                allowed_hosts=("a.internal",),
                allowed_paths=("/workspace/output",),
            ),
        ),
        effective_constraints=(("max_file_bytes", 32), ("max_total_bytes", 48)),
    )
    relaxed_live = ToolAuthorizationDecision(
        outcome=ToolAuthOutcome.ALLOW,
        reason=ToolAuthReason.ALLOWED,
        constraints=("deployment",),
        effective_tier=ToolApprovalMode.AUTO_APPROVE.value,
        effective_capabilities=(
            Capability.of(
                CapabilityResource.ARTIFACT,
                CapabilityOperation.PUBLISH,
                max_file_bytes=1024,
                max_single_bytes=1024,
                max_total_bytes=1024,
                max_file_count=20,
                max_files=20,
                timeout_seconds=120,
                max_timeout_seconds=120,
                max_subagent_budget=5,
                max_depth=4,
                network_enabled=True,
                allow_network=True,
                allowed_scopes=("scope-a", "scope-b"),
                allowed_hosts=("a.internal", "b.internal"),
                allowed_paths=("/workspace",),
            ),
        ),
        effective_constraints=(("max_file_bytes", 1024), ("max_total_bytes", 1024)),
    )
    merged_relax = tighten_authorization_decisions(base_art, relaxed_live)
    assert merged_relax.outcome == ToolAuthOutcome.ALLOW
    assert merged_relax.effective_tier == ToolApprovalMode.CONTROLLED_WRITE.value
    assert set(merged_relax.constraints) == {"caller", "deployment"}
    cmap_relax = merged_relax.effective_capabilities[0].constraint_map()
    assert cmap_relax["max_file_bytes"] == 32
    assert cmap_relax["max_single_bytes"] == 32
    assert cmap_relax["max_total_bytes"] == 48
    assert cmap_relax["max_file_count"] == 2
    assert cmap_relax["max_files"] == 2
    assert cmap_relax["timeout_seconds"] == 15
    assert cmap_relax["max_timeout_seconds"] == 15
    assert cmap_relax["max_subagent_budget"] == 1
    assert cmap_relax["max_depth"] == 1
    assert cmap_relax["network_enabled"] is False
    assert cmap_relax["allow_network"] is False
    assert cmap_relax["allowed_scopes"] == ("scope-a",)
    assert cmap_relax["allowed_hosts"] == ("a.internal",)
    assert cmap_relax["allowed_paths"] == ("/workspace/output",)
    assert dict(merged_relax.effective_constraints)["max_file_bytes"] == 32

    # ALLOW + REQUIRE_APPROVAL 且 live 放宽字节配额：裁决升级为 REQUIRE_APPROVAL，配额仍锁死在 32B
    escalated_live = ToolAuthorizationDecision(
        outcome=ToolAuthOutcome.REQUIRE_APPROVAL,
        reason=ToolAuthReason.APPROVAL_REQUIRED,
        effective_tier=ToolApprovalMode.AUTO_APPROVE.value,
        effective_capabilities=(artifact_capability(CapabilityOperation.PUBLISH, max_file_bytes=2048, max_total_bytes=4096),),
    )
    merged_esc = tighten_authorization_decisions(base_art, escalated_live)
    assert merged_esc.outcome == ToolAuthOutcome.REQUIRE_APPROVAL
    assert merged_esc.effective_tier == ToolApprovalMode.CONTROLLED_WRITE.value
    assert merged_esc.effective_capabilities[0].constraint_map()["max_file_bytes"] == 32
    assert merged_esc.effective_capabilities[0].constraint_map()["max_total_bytes"] == 48

    # 运行期实时收紧（32B -> 16B，network True -> False，tier auto_approve -> controlled_write）立即生效
    wide_base = ToolAuthorizationDecision(
        outcome=ToolAuthOutcome.ALLOW,
        reason=ToolAuthReason.ALLOWED,
        effective_tier=ToolApprovalMode.AUTO_APPROVE.value,
        effective_capabilities=(
            sandbox_capability(network_enabled=True, max_timeout_seconds=120),
        ),
    )
    tight_live = ToolAuthorizationDecision(
        outcome=ToolAuthOutcome.ALLOW,
        reason=ToolAuthReason.ALLOWED,
        effective_tier=ToolApprovalMode.CONTROLLED_WRITE.value,
        effective_capabilities=(
            sandbox_capability(network_enabled=False, max_timeout_seconds=30),
        ),
    )
    merged_tight = tighten_authorization_decisions(wide_base, tight_live)
    assert merged_tight.outcome == ToolAuthOutcome.ALLOW
    assert merged_tight.effective_tier == ToolApprovalMode.CONTROLLED_WRITE.value
    assert merged_tight.effective_capabilities[0].constraint_map()["network_enabled"] is False
    assert merged_tight.effective_capabilities[0].constraint_map()["max_timeout_seconds"] == 30

    # 路径/主机白名单交集为空 -> fail-closed DENY
    disjoint_live = ToolAuthorizationDecision(
        outcome=ToolAuthOutcome.ALLOW,
        reason=ToolAuthReason.ALLOWED,
        effective_capabilities=(
            Capability.of(
                CapabilityResource.ARTIFACT,
                CapabilityOperation.PUBLISH,
                allowed_hosts=("only-other.internal",),
            ),
        ),
    )
    merged_disjoint = tighten_authorization_decisions(base_art, disjoint_live)
    assert merged_disjoint.outcome == ToolAuthOutcome.DENY
    assert merged_disjoint.reason == ToolAuthReason.CAPABILITY_DENIED

    # WORKSPACE:WRITE 运行期收紧为 readonly -> fail-closed READONLY_WORKSPACE
    ws_base = ToolAuthorizationDecision(
        outcome=ToolAuthOutcome.ALLOW,
        reason=ToolAuthReason.ALLOWED,
        effective_capabilities=(workspace_capability(CapabilityOperation.WRITE, workspace_mode=AgentWorkspaceMode.SHARED.value),),
    )
    ws_live = ToolAuthorizationDecision(
        outcome=ToolAuthOutcome.ALLOW,
        reason=ToolAuthReason.ALLOWED,
        effective_capabilities=(workspace_capability(CapabilityOperation.WRITE, workspace_mode=AgentWorkspaceMode.READONLY.value),),
    )
    merged_ws = tighten_authorization_decisions(ws_base, ws_live)
    assert merged_ws.outcome == ToolAuthOutcome.DENY
    assert merged_ws.reason == ToolAuthReason.READONLY_WORKSPACE

    # 非法档位 -> fail-closed INVALID_POLICY
    bad_tier_live = ToolAuthorizationDecision(
        outcome=ToolAuthOutcome.ALLOW,
        reason=ToolAuthReason.ALLOWED,
        effective_tier="super_admin_bypass",
        effective_capabilities=(agent_delegation_capability(max_depth=1),),
    )
    merged_bad_tier = tighten_authorization_decisions(wide_base, bad_tier_live)
    assert merged_bad_tier.outcome == ToolAuthOutcome.DENY
    assert merged_bad_tier.reason == ToolAuthReason.INVALID_POLICY


@pytest.mark.slow
@pytest.mark.anyio
async def test_p1_10_present_files_dynamic_tenant_relaxation_capped_and_tightening_enforced(
    tmp_path: Path,
) -> None:
    """P1-10 生产工具执行验收（真实 present_files + run_governed_tool_call + Artifact 落盘）：
    - 初始租户配额 max_file_bytes=32, max_total_bytes=48（ALLOW）；
    - 派发前租户策略放宽至 1024B（ALLOW）：present_files 仍受初始 32B 上限约束，拒绝 64B 文件且零产物落盘，允许 24B 文件；
    - 派发前租户策略收紧至 16B（ALLOW）：present_files 立即受 16B 上限约束，拒绝 24B 文件且允许 12B 文件。
    """
    engine = create_test_sqlite_engine(tmp_path / "p1-10-present-files.db")
    sessions = async_sessionmaker(engine, expire_on_commit=False)
    ws_root = tmp_path / "ws"
    ws_root.mkdir()
    settings = AppSettings(
        artifact=ArtifactStorageSettings(
            generated_max_bytes=10 * 1024 * 1024,
            owner_max_bytes=50 * 1024 * 1024,
        ),
        code_sandbox=CodeSandboxSettings(
            backend="bwrap",
            storage_dir=str(tmp_path / "bwrap"),
            workspace_dir=str(ws_root),
            enable_network_deny_policy=False,
        ),
    )
    backend = LocalBwrapBackend(settings.code_sandbox, allow_unsafe_fallback=True)
    backend._bwrap_mode = "none"
    manager = SandboxSessionManager(backend=backend, settings=settings, owns_backend=False)

    try:
        with tenant_scope(1):
            async with sessions.begin() as db:
                db.add(
                    Tenant(
                        id=1,
                        slug="cap-tighten",
                        name="CapTighten",
                        quota_policy={
                            "artifact_max_file_bytes": 32,
                            "artifact_max_total_bytes": 48,
                        },
                        governance_policy={},
                    )
                )
                db.add(Admin(id=1, username="cap-owner", password="x", role="admin"))
                db.add(TenantMember(tenant_id=1, user_id=1, member_status=TenantMemberStatus.ACTIVE.value))
                db.add(
                    ProviderConnection(
                        id=1,
                        tenant_id=1,
                        name="p-cap",
                        name_key="p-cap",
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
                        external_id="m-cap",
                        display_name="m-cap",
                        creator_id=1,
                        capability_overrides={ModelCapability.TOOLS.value: True},
                    )
                )
                db.add(
                    AgentConfig(
                        id=20,
                        owner_id=1,
                        name="cap-agent",
                        default_model_id=1,
                        published_version=1,
                        published_snapshot={"name": "cap-agent", "enabled": True},
                    )
                )
                db.add(AgentSession(id="s-cap", owner_id=1, agent_id=20, thread_id="t-cap", title="cap"))

            async with sessions.begin() as db:
                r = await create_run(
                    db,
                    1,
                    input_text="发布文件",
                    agent_id=20,
                    model_id=1,
                    session_id="s-cap",
                    thread_id="t-cap",
                    workspace_mode=AgentWorkspaceMode.SHARED.value,
                    agent_config_version=1,
                    agent_system_prompt="",
                    agent_temperature=Decimal("1"),
                    agent_max_output_tokens=None,
                    agent_builtin_capabilities=[BuiltinCapability.CODE_EXECUTION.value],
                )
                run = await claim_run(db, r.id)

            resolver = make_worker_tool_resolver(
                sessions,
                sources=(WorkspaceToolSource(),),
                sandbox_manager=manager,
                settings=settings,
            )
            async with sessions() as db:
                initial_toolset = await resolver(db, run)

            present_spec = initial_toolset.tool_specs["present_files"]
            assert present_spec.decision.is_allowed
            assert present_spec.decision.effective_capabilities[0].constraint_map()["max_file_bytes"] == 32
            assert present_spec.decision.effective_capabilities[0].constraint_map()["max_total_bytes"] == 48

            # 准备真实工作区文件（64B / 24B / 24B-b / 12B）
            tool_ctx = ToolContext(
                sessions=sessions,
                run_id=run.id,
                owner_id=1,
                lease_token=run.lease_token or "",
                settings=settings,
                sandbox_manager=manager,
            )
            async with sessions() as db:
                scope_chain = await resolve_sandbox_scope_chain_from_db(db, run)
            ws_backend = SandboxWorkspaceBackend(
                manager=manager,
                sessions=sessions,
                run=run,
                settings=settings,
                scope=scope_chain[-1],
                ancestor_scopes=scope_chain[:-1],
            )
            await ws_backend.write_bytes("/workspace/big64.txt", b"A" * 64)
            await ws_backend.write_bytes("/workspace/mid24.txt", b"B" * 24)
            await ws_backend.write_bytes("/workspace/mid24_b.txt", b"C" * 24)
            await ws_backend.write_bytes("/workspace/small12.txt", b"D" * 12)

            assert present_spec.factory is not None
            present_tool = present_spec.factory(tool_ctx)

            async def _invoke_present(call_id: str, path: str) -> str:
                from pydantic_ai.tools import RunContext as AgentRunContext
                from pydantic_ai.usage import RunUsage

                async def _handler(norm_args: dict[str, Any]) -> Any:
                    return await present_tool.function_schema.call(
                        norm_args,
                        AgentRunContext(deps=None, model=None, usage=RunUsage(), tool_name="present_files", tool_call_id=call_id),  # type: ignore[arg-type]
                    )

                return str(
                    await run_governed_tool_call(
                        sessions=sessions,
                        run_id=run.id,
                        owner_id=1,
                        lease_token=run.lease_token or "",
                        settings=settings,
                        call=ToolCallPart(tool_name="present_files", args={"paths": [path]}, tool_call_id=call_id),
                        args={"paths": [path]},
                        handler=_handler,
                        spec=present_spec,
                        active_skill_allowed=None,
                        managed_tool_names=frozenset(initial_toolset.tool_specs.keys()),
                        session_allowed_names=frozenset(),
                        approved_call_ids=set(),
                        tool_call_semaphore=asyncio.Semaphore(2),
                        tool_timeout_seconds=30,
                        batch_size=1,
                        action_batch_size=1,
                        control_plane=False,
                    )
                )

            # 1) 派发前放宽租户配额（32B -> 1024B）：仍必须受初始 32B 约束，拒绝 64B 文件且零产物落盘
            async with sessions.begin() as db:
                t = await db.get(Tenant, 1)
                assert t is not None
                t.quota_policy = {"artifact_max_file_bytes": 1024, "artifact_max_total_bytes": 1024}

            with pytest.raises(ToolFailed, match="32 B"):
                await _invoke_present("call-relax-64", "big64.txt")

            async with sessions() as db:
                arts_after_reject = list((await db.scalars(select(Artifact).where(Artifact.run_id == run.id))).all())
                assert arts_after_reject == []

            # 24B <= 32B 允许发布
            ok_24_raw = await _invoke_present("call-relax-24", "mid24.txt")
            ok_24 = json.loads(ok_24_raw)
            assert len(ok_24["published"]) == 1 and ok_24["published"][0]["byte_size"] == 24

            # 2) 派发前收紧租户配额（32B -> 16B）：立即受 16B 约束，拒绝 24B 文件且允许 12B 文件（24+12=36 <= 48）
            async with sessions.begin() as db:
                t = await db.get(Tenant, 1)
                assert t is not None
                t.quota_policy = {"artifact_max_file_bytes": 16, "artifact_max_total_bytes": 48}

            with pytest.raises(ToolFailed, match="16 B"):
                await _invoke_present("call-tight-24", "mid24_b.txt")

            ok_12_raw = await _invoke_present("call-tight-12", "small12.txt")
            ok_12 = json.loads(ok_12_raw)
            assert len(ok_12["published"]) == 1 and ok_12["published"][0]["byte_size"] == 12

            async with sessions() as db:
                published_names = sorted(
                    a.filename for a in (await db.scalars(select(Artifact).where(Artifact.run_id == run.id))).all()
                )
                assert published_names == ["mid24.txt", "small12.txt"]
    finally:
        await manager.aclose()
        await engine.dispose()


def test_p1_10_tighten_authorization_decisions_intersects_constraints_even_with_single_merged_capability() -> None:
    """P1-10 加固单测：当一侧 effective_capabilities 为空但携带非空 effective_constraints 时，
    即使 len(merged_caps) == 1，tighten_authorization_decisions 也必须将双方 effective_constraints 交集收紧
    并同步反映到 merged_caps[0] 与只读/冲突 fail-closed 判定上。
    """
    base_cap = artifact_capability(max_file_bytes=4096, max_total_bytes=8192)
    base = ToolAuthorizationDecision(
        outcome=ToolAuthOutcome.ALLOW,
        reason=ToolAuthReason.ALLOWED,
        effective_capabilities=(base_cap,),
        effective_constraints=base_cap.constraints,
    )
    live_capless_tighter = ToolAuthorizationDecision(
        outcome=ToolAuthOutcome.ALLOW,
        reason=ToolAuthReason.ALLOWED,
        effective_capabilities=(),
        effective_constraints=(("max_file_bytes", 512), ("max_total_bytes", 2048)),
    )
    tightened = tighten_authorization_decisions(base, live_capless_tighter)
    assert tightened.outcome == ToolAuthOutcome.ALLOW
    assert dict(tightened.effective_constraints)["max_file_bytes"] == 512
    assert dict(tightened.effective_constraints)["max_total_bytes"] == 2048
    assert len(tightened.effective_capabilities) == 1
    assert tightened.effective_capabilities[0].constraint_map()["max_file_bytes"] == 512

    # 反向场景：base 无 capability 但带只读约束，live 带 WORKSPACE:WRITE(shared) -> 必须交集后 fail-closed 拒绝
    base_readonly_constraint = ToolAuthorizationDecision(
        outcome=ToolAuthOutcome.ALLOW,
        reason=ToolAuthReason.ALLOWED,
        effective_capabilities=(),
        effective_constraints=(("workspace_mode", AgentWorkspaceMode.READONLY.value),),
    )
    live_write_cap = workspace_capability(CapabilityOperation.WRITE, workspace_mode=AgentWorkspaceMode.SHARED.value)
    live_write = ToolAuthorizationDecision(
        outcome=ToolAuthOutcome.ALLOW,
        reason=ToolAuthReason.ALLOWED,
        effective_capabilities=(live_write_cap,),
        effective_constraints=live_write_cap.constraints,
    )
    denied = tighten_authorization_decisions(base_readonly_constraint, live_write)
    assert denied.outcome == ToolAuthOutcome.DENY
    assert denied.reason == ToolAuthReason.READONLY_WORKSPACE
