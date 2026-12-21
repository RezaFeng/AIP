# -*- coding: utf-8 -*-
"""Wave 2 统一资源授权引擎、LCA 组织冒泡审批、Skill 版本锁、共享模型门控与实时撤销级联集成测试。"""

from __future__ import annotations

import asyncio
from pathlib import Path
from uuid import uuid4

import pytest
from sqlalchemy import select

from app.core.enums.common import UserRole
from app.core.enums.governance import (
    ApprovalTicketKind,
    ApprovalTicketState,
    BuiltinRoleCode,
    GrantAccessLevel,
    GranteeType,
    OrgUnitKind,
    ResourceType,
    RoleSubjectType,
)
from app.core.enums.run import RunState
from app.core.enums.space import SpaceMemberRole
from app.core.tenant import system_cross_tenant_scope, tenant_scope
from app.models.agent import AgentConfig
from app.models.governance import ResourceGrant, Role, RoleBinding
from app.models.provider import ModelCatalog, ProviderConnection
from app.models.run import AgentRun
from app.models.skill import AgentSkill, RunSkill, Skill, SkillVersion
from app.models.space import CollabSpace, CollabSpaceAgent, CollabSpaceMember
from app.services.auth.grants import (
    GrantPrincipalContext,
    authorized_resource_ids_subquery,
    evaluate_mcp_grant_access,
    resolve_principal_context,
    resolve_skill_max_approved_version,
    revoke_resource_grant,
    upsert_resource_grant,
)
from app.services.mcp.client import McpCallerIdentity, build_caller_identity_headers
from app.services.providers.gateway import resolve_model_targets
from app.services.providers.resilience import guarded_target_slot
from app.services.skills.bindings import (
    inspect_agent_skill_upgrades,
    load_run_mounted_skill_authorities,
    snapshot_run_skills,
    upgrade_agent_skill_bindings,
    validate_agent_skills,
)
from app.services.skills.registry import list_skill_versions_page
from tests.support.v2 import TestUserSpec, v2_test_env


@pytest.mark.anyio
async def test_all_seven_grantee_types_resolution(tmp_path: Path) -> None:
    """验证全部 7 类 grantee_type（platform_all/tenant/org_subtree/org_unit/role/collab_space/user）精确命中与边界隔离。"""
    users = (
        TestUserSpec(id=1, username="padmin", role=UserRole.ADMIN),
        TestUserSpec(id=2, username="alice", role=UserRole.USER),
        TestUserSpec(id=3, username="outsider", role=UserRole.USER),
    )
    async with v2_test_env(tmp_path, db_name="w2-grantees.db", users=users) as env:
        h = env.auth("padmin")
        dept = (
            await env.client.post(
                "/api/v2/tenants/current/orgs",
                headers=h,
                json={"parent_id": 1, "name": "研发部", "unit_kind": OrgUnitKind.DEPARTMENT.value},
            )
        ).json()
        team = (
            await env.client.post(
                "/api/v2/tenants/current/orgs",
                headers=h,
                json={"parent_id": dept["id"], "name": "核心组", "unit_kind": OrgUnitKind.TEAM.value},
            )
        ).json()

        # alice 归属 team（祖先含 dept 与 root）；outsider 仍在 root
        aff = await env.client.post(
            "/api/v2/tenants/current/members/2/orgs",
            headers=h,
            json={"affiliations": [{"org_unit_id": team["id"], "is_primary": True}]},
        )
        assert aff.status_code == 200

        space_id = str(uuid4())
        with tenant_scope(1):
            async with env.sessions.begin() as db:
                db.add(CollabSpace(id=space_id, owner_id=1, title="授权测试空间"))
                db.add(CollabSpaceMember(space_id=space_id, user_id=2, role=SpaceMemberRole.MEMBER.value))
                custom_role = Role(tenant_id=1, code="special-ops", name="专项角色", permissions=[], is_builtin=False)
                db.add(custom_role)
                await db.flush()
                db.add(
                    RoleBinding(
                        tenant_id=1,
                        role_id=custom_role.id,
                        subject_type=RoleSubjectType.USER.value,
                        subject_id=2,
                        scope_org_unit_id=0,
                    )
                )
                await db.flush()

                # 为 7 个不同 resource_id 分别写入 7 种 grantee_type
                specs = [
                    (101, None, GranteeType.PLATFORM_ALL, "*"),
                    (102, 1, GranteeType.TENANT, "1"),
                    (103, 1, GranteeType.ORG_SUBTREE, str(dept["id"])),
                    (104, 1, GranteeType.ORG_UNIT, str(team["id"])),
                    (105, 1, GranteeType.ROLE, str(custom_role.id)),
                    (106, 1, GranteeType.COLLAB_SPACE, space_id),
                    (107, 1, GranteeType.USER, "2"),
                ]
                for rid, tid, gtype, gid in specs:
                    if tid is None:
                        with system_cross_tenant_scope("seed_platform_all_grant"):
                            await upsert_resource_grant(
                                db,
                                tenant_id=None,
                                resource_type=ResourceType.AGENT,
                                resource_id=rid,
                                grantee_type=gtype,
                                grantee_id=gid,
                                granted_by_user_id=1,
                                skip_validators=True,
                            )
                    else:
                        await upsert_resource_grant(
                            db,
                            tenant_id=tid,
                            resource_type=ResourceType.AGENT,
                            resource_id=rid,
                            grantee_type=gtype,
                            grantee_id=gid,
                            granted_by_user_id=1,
                            skip_validators=True,
                        )

            async with env.sessions() as db:
                alice_ctx = await resolve_principal_context(db, tenant_id=1, user_id=2, space_id=space_id)
                outsider_ctx = await resolve_principal_context(db, tenant_id=1, user_id=3)

                alice_ids = set((await db.scalars(authorized_resource_ids_subquery(alice_ctx, ResourceType.AGENT))).all())
                outsider_ids = set((await db.scalars(authorized_resource_ids_subquery(outsider_ctx, ResourceType.AGENT))).all())

                assert {101, 102, 103, 104, 105, 106, 107} <= alice_ids
                # outsider 仅能命中 platform_all (101) 与 tenant (102)，不能命中部门/团队/角色/空间/个人授权
                assert {101, 102} <= outsider_ids
                assert not ({103, 104, 105, 106, 107} & outsider_ids)


def test_mcp_tool_subset_multi_grant_union_and_v2_hmac_headers() -> None:
    """验证 MCP 多授权并集代数（宽租户不降级部门高权授权）以及 McpCallerIdentity v1/v2 HMAC 签名头。"""
    broad_tenant_grant = ResourceGrant(
        tenant_id=1,
        resource_type=ResourceType.MCP_CONNECTION.value,
        resource_id=10,
        grantee_type=GranteeType.TENANT.value,
        grantee_id="1",
        access_level=GrantAccessLevel.USE.value,
        policy_payload={
            "selection_mode": "selected",
            "allowed_tool_names": ["read_doc"],
            "allow_credentials": False,
            "access_tier": "read_only",
        },
        granted_by_user_id=1,
    )
    dept_grant = ResourceGrant(
        tenant_id=1,
        resource_type=ResourceType.MCP_CONNECTION.value,
        resource_id=10,
        grantee_type=GranteeType.ORG_SUBTREE.value,
        grantee_id="5",
        access_level=GrantAccessLevel.USE.value,
        policy_payload={
            "selection_mode": "selected",
            "allowed_tool_names": ["read_doc", "write_doc"],
            "allow_credentials": True,
            "access_tier": "controlled_write",
        },
        granted_by_user_id=1,
    )

    # write_doc 命中 dept_grant：允许凭据且权限档位上限为 controlled_write（不被 tenant_grant 降级）
    res_write = evaluate_mcp_grant_access(
        [broad_tenant_grant, dept_grant],
        tool_name="write_doc",
        connection_share_credentials=True,
        has_user_secret=False,
        connection_has_credentials=True,
    )
    assert res_write["allowed"] is True
    assert res_write["allow_credentials"] is True
    assert res_write["grant_access_tier"] == "controlled_write"

    # 未授权工具 delete_doc 必须被拒绝
    res_denied = evaluate_mcp_grant_access(
        [broad_tenant_grant, dept_grant],
        tool_name="delete_doc",
        connection_share_credentials=True,
        has_user_secret=False,
        connection_has_credentials=True,
    )
    assert res_denied["allowed"] is False

    # McpCallerIdentity v2 组织/工号/租户透传头签名 + v1 向后兼容
    secret = "mcp-hmac-secret-key"
    v1_headers = build_caller_identity_headers(
        McpCallerIdentity(user_id=2, username="alice", connection_id=10),
        secret,
        timestamp=1700000000,
    )
    assert "x-y-point-signature" in v1_headers
    assert "x-y-point-tenant-id" not in v1_headers

    v2_headers = build_caller_identity_headers(
        McpCallerIdentity(
            user_id=2,
            username="alice",
            connection_id=10,
            tenant_id=1,
            tenant_slug="default",
            employee_no="E10086",
            org_code="eng-core",
        ),
        secret,
        timestamp=1700000000,
    )
    assert v2_headers["x-y-point-tenant-id"] == "1"
    assert v2_headers["x-y-point-tenant-slug"] == "default"
    assert v2_headers["x-y-point-employee-no"] == "E10086"
    assert v2_headers["x-y-point-org-code"] == "eng-core"
    assert v2_headers["x-y-point-signature"] != v1_headers["x-y-point-signature"]


@pytest.mark.anyio
async def test_skill_max_approved_version_lock_all_five_sites_and_confused_deputy_block(tmp_path: Path) -> None:
    """验证脚本 Skill 版本锁（max_approved_version=1）在全部 5 处执行点生效并阻断 confused-deputy 绕过。"""
    users = (
        TestUserSpec(id=1, username="owner", role=UserRole.ADMIN),
        TestUserSpec(id=2, username="bob", role=UserRole.USER),
    )
    async with v2_test_env(tmp_path, db_name="w2-skill-vlock.db", users=users) as env:
        with tenant_scope(1):
            async with env.sessions.begin() as db:
                skill = Skill(owner_id=1, name="audit-script-skill", description="脚本技能", current_version=2, published_version=1)
                db.add(skill)
                await db.flush()
                skill_id = skill.id

                db.add_all(
                    [
                        SkillVersion(
                            skill_id=skill_id,
                            version=1,
                            description="v1",
                            content_hash="1" * 64,
                            manifest=[],
                            has_scripts=True,
                            package_artifact_id="art-v1",
                        ),
                        SkillVersion(
                            skill_id=skill_id,
                            version=2,
                            description="v2 unapproved",
                            content_hash="2" * 64,
                            manifest=[],
                            has_scripts=True,
                            package_artifact_id="art-v2",
                        ),
                    ]
                )

                # 仅审批通过 v1（max_approved_version=1）
                await upsert_resource_grant(
                    db,
                    tenant_id=1,
                    resource_type=ResourceType.SKILL,
                    resource_id=skill_id,
                    grantee_type=GranteeType.TENANT,
                    grantee_id="1",
                    policy_payload={"max_approved_version": 1},
                    granted_by_user_id=1,
                    skip_validators=True,
                )

                bob_agent = AgentConfig(owner_id=2, name="Bob Agent", system_prompt="")
                owner_agent = AgentConfig(owner_id=1, name="Owner Shared Agent", system_prompt="")
                db.add_all([bob_agent, owner_agent])
                await db.flush()
                bob_agent_id = bob_agent.id
                owner_agent_id = owner_agent.id

                # 将 owner_agent 授权给 bob（用于验证 confused-deputy 场景）
                await upsert_resource_grant(
                    db,
                    tenant_id=1,
                    resource_type=ResourceType.AGENT,
                    resource_id=owner_agent_id,
                    grantee_type=GranteeType.TENANT,
                    grantee_id="1",
                    granted_by_user_id=1,
                    skip_validators=True,
                )

            async with env.sessions.begin() as db:
                bob_ctx = await resolve_principal_context(db, tenant_id=1, user_id=2)

                # 1) 非所有者列举版本仅看到 <= v1（上传未审 v2 不破坏 v1 可用性）
                page = await list_skill_versions_page(db, skill_id, actor_id=2)
                assert [item["version"] for item in page["items"]] == [1]

                # 2) validate_agent_skills 与 snapshot_run_skills 钉死 v1 而非 current_version(2)
                validated = await validate_agent_skills(db, [skill_id], actor_id=2, principal_ctx=bob_ctx)
                assert validated[0][1] == 1

                db.add(AgentSkill(agent_id=bob_agent_id, skill_id=skill_id, skill_version=1))
                run_bob = AgentRun(id=str(uuid4()), owner_id=2, agent_id=bob_agent_id, thread_id=str(uuid4()), state=RunState.RUNNING.value)
                db.add(run_bob)
                await db.flush()

                await snapshot_run_skills(db, run_bob.id, bob_agent_id, 2, principal_ctx=bob_ctx)
                await db.flush()
                snaps = list((await db.scalars(select(RunSkill).where(RunSkill.run_id == run_bob.id))).all())
                assert len(snaps) == 1 and snaps[0].skill_version == 1

                # 3) inspect_agent_skill_upgrades 与 upgrade_agent_skill_bindings 封顶于 v1，不暴露/不升级到未审 v2
                upgrades = await inspect_agent_skill_upgrades(db, bob_agent_id, actor_id=2, principal_ctx=bob_ctx)
                assert upgrades == []
                upgraded = await upgrade_agent_skill_bindings(
                    db, bob_agent_id, target_ids=[skill_id], actor_id=2, principal_ctx=bob_ctx
                )
                assert upgraded == 0

                # 4) L3 沙箱水合拦截 RunSkill(skill_version=2)，且即使 AgentConfig.owner_id==1 也绝不放行 bob 的 confused-deputy 绕过
                run_deputy = AgentRun(
                    id=str(uuid4()),
                    owner_id=2,
                    agent_id=owner_agent_id,
                    thread_id=str(uuid4()),
                    state=RunState.RUNNING.value,
                )
                db.add(run_deputy)
                await db.flush()
                db.add(
                    RunSkill(
                        run_id=run_deputy.id,
                        skill_id=skill_id,
                        skill_version=2,
                    )
                )
                await db.flush()
                mounted = await load_run_mounted_skill_authorities(db, run_deputy)
                assert mounted == {}

                # 5) 纯函数校验：脚本 Skill 若授权缺省 max_approved_version 必须拒绝（返回 None）
                unpinned = ResourceGrant(
                    tenant_id=1,
                    resource_type=ResourceType.SKILL.value,
                    resource_id=skill_id,
                    grantee_type=GranteeType.TENANT.value,
                    grantee_id="1",
                    policy_payload={},
                    granted_by_user_id=1,
                )
                assert resolve_skill_max_approved_version([unpinned], current_version=2, has_scripts=True) is None


@pytest.mark.anyio
async def test_lca_approval_bubbling_hollow_org_escalation_and_sod(tmp_path: Path) -> None:
    """验证跨分支 LCA 审批冒泡、空心组织上浮、防自审（SoD）以及终审后自动钉死版本写入 ResourceGrant。"""
    users = (
        TestUserSpec(id=1, username="padmin", role=UserRole.ADMIN),
        TestUserSpec(id=2, username="requester", role=UserRole.USER),
        TestUserSpec(id=3, username="dept_approver", role=UserRole.USER),
        TestUserSpec(id=4, username="root_approver", role=UserRole.USER),
    )
    async with v2_test_env(tmp_path, db_name="w2-lca-approval.db", users=users) as env:
        h = env.auth("padmin")
        dept_a = (await env.client.post("/api/v2/tenants/current/orgs", headers=h, json={"parent_id": 1, "name": "A部"})).json()
        team_a1 = (
            await env.client.post("/api/v2/tenants/current/orgs", headers=h, json={"parent_id": dept_a["id"], "name": "A1组"})
        ).json()
        dept_b = (await env.client.post("/api/v2/tenants/current/orgs", headers=h, json={"parent_id": 1, "name": "B部"})).json()

        # requester 归属空心组织 team_a1（无审批员），dept_approver 管 dept_a，root_approver 管 root
        await env.client.post(
            "/api/v2/tenants/current/members/2/orgs",
            headers=h,
            json={"affiliations": [{"org_unit_id": team_a1["id"], "is_primary": True}]},
        )

        with tenant_scope(1):
            async with env.sessions.begin() as db:
                approver_role = await db.scalar(select(Role).where(Role.code == BuiltinRoleCode.ORG_APPROVER.value, Role.tenant_id.is_(None)))
                assert approver_role is not None
                db.add_all(
                    [
                        RoleBinding(
                            tenant_id=1,
                            role_id=approver_role.id,
                            subject_type=RoleSubjectType.USER.value,
                            subject_id=3,
                            scope_org_unit_id=dept_a["id"],
                        ),
                        RoleBinding(
                            tenant_id=1,
                            role_id=approver_role.id,
                            subject_type=RoleSubjectType.USER.value,
                            subject_id=4,
                            scope_org_unit_id=1,
                        ),
                    ]
                )
                skill = Skill(owner_id=2, name="cross-dept-skill", description="跨部门技能", current_version=2)
                db.add(skill)
                await db.flush()
                skill_id = skill.id
                db.add(
                    SkillVersion(
                        skill_id=skill_id,
                        version=2,
                        description="跨部门技能 v2",
                        content_hash="2" * 64,
                        manifest=[],
                        has_scripts=False,
                        package_artifact_id="art-cross-v2",
                    )
                )

        h_req = env.auth("requester")
        h_da = env.auth("dept_approver")
        h_root = env.auth("root_approver")

        # 1) Governance v2 Grant HTTP CRUD + ETag/If-Match 校验
        r_up = await env.client.post(
            "/api/v2/governance/grants/upsert",
            headers=h,
            json={
                "resource_type": "skill",
                "resource_id": skill_id,
                "grantee_type": "org_subtree",
                "grantee_id": str(dept_a["id"]),
                "access_level": "use",
                "policy_payload": {"max_approved_version": 2},
            },
        )
        assert r_up.status_code == 200, r_up.text
        grant_data = r_up.json()
        assert grant_data["resource_id"] == skill_id
        assert r_up.headers.get("ETag") == '"v1"'

        r_list = await env.client.get(
            "/api/v2/governance/grants",
            headers=h,
            params={"resource_type": "skill", "resource_id": skill_id},
        )
        assert r_list.status_code == 200
        assert len(r_list.json()) == 1

        r_rev = await env.client.post(
            f"/api/v2/governance/grants/{grant_data['id']}/revoke",
            headers={**h, "If-Match": '"v1"'},
        )
        assert r_rev.status_code == 204

        # 2) 从空心 team_a1 通过 HTTP 申请分享给兄弟部门 dept_b -> LCA 为 root(1)，空心 team_a1 上浮到 dept_a，审批链为 [dept_a, root]
        r_create = await env.client.post(
            "/api/v2/governance/approval-tickets",
            headers=h_req,
            json={
                "ticket_kind": ApprovalTicketKind.SKILL_PUBLISH.value,
                "resource_type": ResourceType.SKILL.value,
                "resource_id": skill_id,
                "resource_version": 2,
                "requested_grant_payload": {
                    "grants": [
                        {
                            "grantee_type": GranteeType.ORG_SUBTREE.value,
                            "grantee_id": str(dept_b["id"]),
                            "access_level": GrantAccessLevel.USE.value,
                            "policy_payload": {},
                        }
                    ]
                },
                "reason": "申请共享给 B 部",
            },
        )
        assert r_create.status_code == 201, r_create.text
        ticket = r_create.json()
        ticket_id = ticket["id"]
        assert ticket["state"] == ApprovalTicketState.PENDING.value
        assert ticket["current_approver_org_id"] == dept_a["id"]
        assert r_create.headers.get("ETag") == '"v1"'

        # 列表过滤：申请人 scope=mine；审批人 scope=pending_my_review
        r_mine = await env.client.get(
            "/api/v2/governance/approval-tickets",
            headers=h_req,
            params={"scope": "mine"},
        )
        assert r_mine.status_code == 200
        assert r_mine.json()["total"] == 1

        r_da_pending = await env.client.get(
            "/api/v2/governance/approval-tickets",
            headers=h_da,
            params={"scope": "pending_my_review"},
        )
        assert r_da_pending.status_code == 200
        assert r_da_pending.json()["total"] == 1
        assert r_da_pending.json()["items"][0]["id"] == ticket_id

        # SoD 防自审：requester 尝试调用 approve 必须被 409/403 拦截
        r_sod = await env.client.post(
            f"/api/v2/governance/approval-tickets/{ticket_id}/approve",
            headers={**h_req, "If-Match": '"v1"'},
            json={"comment": "自审尝试"},
        )
        assert r_sod.status_code in (403, 409)

        # 第一步：dept_a 审批通过 -> 冒泡到 root(1)
        r_step1 = await env.client.post(
            f"/api/v2/governance/approval-tickets/{ticket_id}/approve",
            headers={**h_da, "If-Match": '"v1"'},
            json={"comment": "A部同意"},
        )
        assert r_step1.status_code == 200, r_step1.text
        assert r_step1.json()["state"] == ApprovalTicketState.PENDING.value
        assert r_step1.json()["current_approver_org_id"] == 1
        assert r_step1.headers.get("ETag") == '"v2"'

        # 第二步：root 终审通过 -> 自动写入 ResourceGrant 并钉死 max_approved_version=2
        r_step2 = await env.client.post(
            f"/api/v2/governance/approval-tickets/{ticket_id}/approve",
            headers={**h_root, "If-Match": '"v2"'},
            json={"comment": "总部终审通过"},
        )
        assert r_step2.status_code == 200, r_step2.text
        assert r_step2.json()["state"] == ApprovalTicketState.APPROVED.value

        # 查询工单详情与自动落盘的授权
        r_detail = await env.client.get(
            f"/api/v2/governance/approval-tickets/{ticket_id}",
            headers=h_req,
        )
        assert r_detail.status_code == 200
        assert r_detail.json()["state"] == ApprovalTicketState.APPROVED.value

        r_grants = await env.client.get(
            "/api/v2/governance/grants",
            headers=h,
            params={"resource_type": "skill", "resource_id": skill_id},
        )
        assert r_grants.status_code == 200
        items = r_grants.json()
        assert len(items) == 1
        assert items[0]["source_ticket_id"] == ticket_id
        assert items[0]["policy_payload"]["max_approved_version"] == 2
        assert items[0]["tenant_id"] == 1


@pytest.mark.anyio
async def test_shared_platform_model_fallback_grant_gate_and_tenant_concurrency(tmp_path: Path) -> None:
    """验证平台统发共享模型（含 fallback_model_ids）的 ResourceGrant 强门控及单租户并发信号量。"""
    users = (
        TestUserSpec(id=1, username="padmin", role=UserRole.ADMIN),
        TestUserSpec(id=2, username="user", role=UserRole.USER),
    )
    async with v2_test_env(tmp_path, db_name="w2-models.db", users=users) as env:
        with system_cross_tenant_scope("seed_shared_models"):
            async with env.sessions.begin() as db:
                prov = ProviderConnection(
                    id=50,
                    tenant_id=None,
                    name="shared-prov",
                    name_key="shared-prov",
                    kind="openai_chat",
                    base_url="http://127.0.0.1:9001/v1",
                    creator_id=1,
                    status=1,
                    is_deleted=0,
                )
                m_allowed = ModelCatalog(
                    id=501,
                    tenant_id=None,
                    provider_id=50,
                    external_id="gpt-allowed",
                    display_name="已授权共享模型",
                    capability_overrides={"text": True, "tools": True},
                    probe_status="verified",
                    context_window=32768,
                    creator_id=1,
                    published_version=1,
                    status=1,
                    is_deleted=0,
                )
                m_unauth = ModelCatalog(
                    id=502,
                    tenant_id=None,
                    provider_id=50,
                    external_id="gpt-unauth",
                    display_name="未授权共享模型",
                    capability_overrides={"text": True, "tools": True},
                    probe_status="verified",
                    context_window=32768,
                    creator_id=1,
                    published_version=1,
                    status=1,
                    is_deleted=0,
                )
                db.add_all([prov, m_allowed, m_unauth])
                await db.flush()
                # 仅授权 m_allowed 给租户 1
                await upsert_resource_grant(
                    db,
                    tenant_id=None,
                    resource_type=ResourceType.MODEL,
                    resource_id=501,
                    grantee_type=GranteeType.TENANT,
                    grantee_id="1",
                    granted_by_user_id=1,
                    skip_validators=True,
                )

        with tenant_scope(1):
            async with env.sessions() as db:
                user_ctx = GrantPrincipalContext(tenant_id=1, user_id=2, is_platform_admin=False)
                targets = await resolve_model_targets(db, 501, [502], principal_ctx=user_ctx)
                assert [t.model_id for t in targets] == [501]

        # 验证单租户并发信号量 tenant_max_concurrency=1 严格串行化同租户并发请求
        entered = asyncio.Event()
        second_acquired = False

        async def _hold_first() -> None:
            async with guarded_target_slot(
                model_id=501,
                provider_id=50,
                max_concurrency=10,
                wait_timeout_seconds=2.0,
                lease_ttl_seconds=10.0,
                tenant_id=1,
                tenant_max_concurrency=1,
            ):
                entered.set()
                await asyncio.sleep(0.15)

        async def _try_second() -> None:
            nonlocal second_acquired
            await entered.wait()
            async with guarded_target_slot(
                model_id=501,
                provider_id=50,
                max_concurrency=10,
                wait_timeout_seconds=2.0,
                lease_ttl_seconds=10.0,
                tenant_id=1,
                tenant_max_concurrency=1,
            ):
                second_acquired = True

        t1 = asyncio.create_task(_hold_first())
        t2 = asyncio.create_task(_try_second())
        await entered.wait()
        await asyncio.sleep(0.03)
        assert second_acquired is False
        await asyncio.gather(t1, t2)
        assert second_acquired is True


@pytest.mark.anyio
async def test_live_grant_revocation_cascades_to_runs_and_collab_space_agent(tmp_path: Path) -> None:
    """验证实时撤销 ResourceGrant 自动级联停用协作空间 CollabSpaceAgent 委派并取消在途空间运行。"""
    users = (
        TestUserSpec(id=1, username="padmin", role=UserRole.ADMIN),
        TestUserSpec(id=2, username="member", role=UserRole.USER),
    )
    async with v2_test_env(tmp_path, db_name="w2-revoke-cascade.db", users=users) as env:
        space_id = str(uuid4())
        run_id = str(uuid4())
        with tenant_scope(1):
            async with env.sessions.begin() as db:
                agent = AgentConfig(owner_id=1, name="可撤销专职助手", system_prompt="hi")
                db.add(agent)
                await db.flush()
                agent_id = agent.id

                db.add(CollabSpace(id=space_id, owner_id=1, title="撤销级联测试群"))
                db.add(CollabSpaceMember(space_id=space_id, user_id=1, role=SpaceMemberRole.OWNER.value))
                db.add(CollabSpaceMember(space_id=space_id, user_id=2, role=SpaceMemberRole.MEMBER.value))
                grant = await upsert_resource_grant(
                    db,
                    tenant_id=1,
                    resource_type=ResourceType.AGENT,
                    resource_id=agent_id,
                    grantee_type=GranteeType.COLLAB_SPACE,
                    grantee_id=space_id,
                    granted_by_user_id=1,
                    skip_validators=True,
                )
                grant_id = grant.id
                db.add(
                    CollabSpaceAgent(
                        space_id=space_id,
                        agent_id=agent_id,
                        added_by_user_id=1,
                        delegated_by_user_id=2,
                        enabled=True,
                    )
                )
                db.add(
                    AgentRun(
                        id=run_id,
                        owner_id=2,
                        agent_id=agent_id,
                        space_id=space_id,
                        thread_id=str(uuid4()),
                        state=RunState.RUNNING.value,
                    )
                )

            # 撤销协作空间对该 Agent 的 ResourceGrant
            async with env.sessions.begin() as db:
                revoked = await revoke_resource_grant(db, grant_id=grant_id, actor_id=1)
                assert revoked is True

            async with env.sessions() as db:
                sa_after = await db.scalar(
                    select(CollabSpaceAgent).where(
                        CollabSpaceAgent.space_id == space_id,
                        CollabSpaceAgent.agent_id == agent_id,
                    )
                )
                run_after = await db.get(AgentRun, run_id)
                assert sa_after is not None and sa_after.enabled is False
                assert run_after is not None and run_after.state in (RunState.CANCEL_REQUESTED.value, RunState.CANCELLED.value)


@pytest.mark.anyio
async def test_privilege_escalation_blocked_platform_revoke_model_self_grant_and_ticket_platform_all(tmp_path: Path) -> None:
    """安全回归测试：阻断跨资源/平台授权越权撤销、租户管理员自授未授权平台模型、以及审批工单伪造 platform_all/跨租户授权。"""
    from app.core.enums.governance import PermissionCode
    from app.services.agents.service import ensure_system_default_agent
    from app.services.auth.tenants import enroll_tenant_member

    users = (
        TestUserSpec(id=1, username="padmin", role=UserRole.ADMIN),
        TestUserSpec(id=2, username="t2_admin", role=UserRole.USER),
        TestUserSpec(id=3, username="skill_granter", role=UserRole.USER),
    )
    async with v2_test_env(tmp_path, db_name="w2-privesc.db", users=users) as env:
        t2_resp = await env.client.post(
            "/api/v2/tenants",
            headers=env.auth("padmin"),
            json={"slug": "privesc-t2", "name": "越权测试租户"},
        )
        assert t2_resp.status_code == 201
        t2_id = t2_resp.json()["id"]

        with system_cross_tenant_scope("seed_privesc_fixtures"):
            async with env.sessions.begin() as db:
                await enroll_tenant_member(
                    db,
                    tenant_id=t2_id,
                    user_id=2,
                    role_codes=(BuiltinRoleCode.TENANT_ADMIN.value,),
                )
                await enroll_tenant_member(
                    db,
                    tenant_id=t2_id,
                    user_id=3,
                    role_codes=(BuiltinRoleCode.MEMBER.value,),
                )
                skill_only_role = Role(
                    tenant_id=t2_id,
                    code="skill-only-granter",
                    name="仅技能授权员",
                    permissions=[PermissionCode.SKILL_GRANT.value],
                    is_builtin=False,
                )
                db.add(skill_only_role)
                await db.flush()
                db.add(
                    RoleBinding(
                        tenant_id=t2_id,
                        role_id=skill_only_role.id,
                        subject_type=RoleSubjectType.USER.value,
                        subject_id=3,
                        scope_org_unit_id=0,
                    )
                )

                prov = ProviderConnection(
                    id=60,
                    tenant_id=None,
                    name="plat-prov",
                    name_key="plat-prov",
                    kind="openai_chat",
                    base_url="http://127.0.0.1:9002/v1",
                    creator_id=1,
                    status=1,
                    is_deleted=0,
                )
                m_global = ModelCatalog(
                    id=601,
                    tenant_id=None,
                    provider_id=60,
                    external_id="plat-public",
                    display_name="平台公开模型",
                    capability_overrides={"text": True},
                    probe_status="verified",
                    context_window=32768,
                    creator_id=1,
                    status=1,
                    is_deleted=0,
                )
                m_unauth = ModelCatalog(
                    id=602,
                    tenant_id=None,
                    provider_id=60,
                    external_id="plat-secret",
                    display_name="平台未授权高配模型",
                    capability_overrides={"text": True},
                    probe_status="verified",
                    context_window=32768,
                    creator_id=1,
                    status=1,
                    is_deleted=0,
                )
                m_t2 = ModelCatalog(
                    id=603,
                    tenant_id=t2_id,
                    provider_id=60,
                    external_id="t2-local",
                    display_name="租户2自建模型",
                    capability_overrides={"text": True},
                    probe_status="verified",
                    context_window=32768,
                    creator_id=2,
                    status=1,
                    is_deleted=0,
                )
                db.add_all([prov, m_global, m_unauth, m_t2])
                await db.flush()

                plat_grant = await upsert_resource_grant(
                    db,
                    tenant_id=None,
                    resource_type=ResourceType.MODEL,
                    resource_id=601,
                    grantee_type=GranteeType.PLATFORM_ALL,
                    grantee_id="*",
                    granted_by_user_id=1,
                    skip_validators=True,
                )
                plat_grant_id = plat_grant.id

                t2_model_grant = await upsert_resource_grant(
                    db,
                    tenant_id=t2_id,
                    resource_type=ResourceType.MODEL,
                    resource_id=603,
                    grantee_type=GranteeType.TENANT,
                    grantee_id=str(t2_id),
                    granted_by_user_id=2,
                    skip_validators=True,
                )
                t2_model_grant_id = t2_model_grant.id

                t2_skill = Skill(tenant_id=t2_id, owner_id=2, name="t2-ticket-skill", description="desc", current_version=1)
                db.add(t2_skill)
                await db.flush()
                t2_skill_id = t2_skill.id

        with tenant_scope(t2_id):
            async with env.sessions.begin() as db:
                t2_leader = await ensure_system_default_agent(db, owner_id=2, tenant_id=t2_id)
                t2_leader_id = t2_leader.id

        sw_t2_admin = await env.client.post("/api/v2/auth/switch-tenant", headers=env.auth("t2_admin"), json={"tenant_id": t2_id})
        assert sw_t2_admin.status_code == 200
        h_t2_admin = {"Authorization": f"Bearer {sw_t2_admin.json()['access_token']}"}

        sw_sg = await env.client.post("/api/v2/auth/switch-tenant", headers=env.auth("skill_granter"), json={"tenant_id": t2_id})
        assert sw_sg.status_code == 200
        h_sg = {"Authorization": f"Bearer {sw_sg.json()['access_token']}"}

        # 1) 严禁撤销平台级 (tenant_id IS NULL) 授权，且严禁仅持 skill:grant 跨资源撤销 model 授权
        assert (await env.client.post(f"/api/v2/governance/grants/{plat_grant_id}/revoke", headers=h_sg)).status_code == 403
        assert (await env.client.post(f"/api/v2/governance/grants/{plat_grant_id}/revoke", headers=h_t2_admin)).status_code == 403
        assert (await env.client.post(f"/api/v2/governance/grants/{t2_model_grant_id}/revoke", headers=h_sg)).status_code == 403

        # 2) 租户管理员严禁自授未授权平台共享模型 (602)，也严禁授权默认主控智能体
        self_grant_model = await env.client.post(
            "/api/v2/governance/grants/upsert",
            headers=h_t2_admin,
            json={
                "resource_type": "model",
                "resource_id": 602,
                "grantee_type": "tenant",
                "grantee_id": str(t2_id),
            },
        )
        assert self_grant_model.status_code == 404

        grant_leader = await env.client.post(
            "/api/v2/governance/grants/upsert",
            headers=h_t2_admin,
            json={
                "resource_type": "agent",
                "resource_id": t2_leader_id,
                "grantee_type": "tenant",
                "grantee_id": str(t2_id),
            },
        )
        assert grant_leader.status_code == 404

        # 3) 审批工单严禁申请 platform_all 或跨租户 grantee_id
        ticket_plat = await env.client.post(
            "/api/v2/governance/approval-tickets",
            headers=h_t2_admin,
            json={
                "ticket_kind": "skill_publish",
                "resource_type": "skill",
                "resource_id": t2_skill_id,
                "resource_version": 1,
                "requested_grant_payload": {"grants": [{"grantee_type": "platform_all", "grantee_id": "*"}]},
                "reason": "attempt platform_all escalation",
            },
        )
        assert ticket_plat.status_code == 403

        ticket_cross = await env.client.post(
            "/api/v2/governance/approval-tickets",
            headers=h_t2_admin,
            json={
                "ticket_kind": "skill_publish",
                "resource_type": "skill",
                "resource_id": t2_skill_id,
                "resource_version": 1,
                "requested_grant_payload": {"grants": [{"grantee_type": "tenant", "grantee_id": "1"}]},
                "reason": "attempt cross-tenant grant",
            },
        )
        assert ticket_cross.status_code == 400

