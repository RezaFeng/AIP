# -*- coding: utf-8 -*-
"""Wave 1 多租户安全隔离、组织树、RBAC 范围绑定、成员停用级联与跨租户 Webhook 集成测试。"""

from __future__ import annotations

import hashlib
import hmac
from pathlib import Path
import time
from uuid import uuid4

import pytest
from sqlalchemy import delete, select, update

from app.core.enums.artifact import ArtifactOrigin, ArtifactState
from app.core.enums.automation import AutomationDispatchState, AutomationState, AutomationTriggerType
from app.core.enums.common import UserRole
from app.core.enums.governance import BuiltinRoleCode, OrgUnitKind, PermissionCode, RoleSubjectType, TenantMemberStatus
from app.core.enums.run import RunState
from app.core.enums.space import SpaceMemberRole
from app.core.security import build_actor_context
from app.core.tenant import TenantScopeRequiredError, system_cross_tenant_scope, tenant_scope, unset_tenant_scope
from app.models.agent import AgentConfig
from app.models.artifact import Artifact
from app.models.auth import Admin, AuthSession
from app.models.automation import Automation, AutomationDispatch
from app.models.governance import Role, RoleBinding
from app.models.mcp import McpConnection
from app.models.project import Project
from app.models.provider import ProviderConnection
from app.models.run import AgentRun
from app.models.session import AgentSession
from app.models.skill import Skill
from app.models.space import CollabSpace, CollabSpaceMember
from app.models.tenant import TenantMember
from app.services.agents.service import ensure_system_default_agent
from app.services.auth.tenants import enroll_tenant_member
from tests.support.v2 import TestUserSpec, seed_model, v2_test_env


@pytest.mark.anyio
async def test_cross_tenant_read_update_delete_blocked_across_all_domains(tmp_path: Path) -> None:
    """验证 Fail-Closed UNSET、全 9 个业务域跨租户读/改/删拦截、dual 表保护以及 HTTP API 零泄漏。"""
    users = (
        TestUserSpec(id=1, username="padmin", role=UserRole.ADMIN),
        TestUserSpec(id=2, username="alice", role=UserRole.USER),
        TestUserSpec(id=3, username="bob", role=UserRole.USER),
    )
    async with v2_test_env(tmp_path, db_name="mt-domains.db", users=users, seed_default_model=True) as env:
        h_admin = env.auth("padmin")

        # 1. 创建租户 2，并将 bob 加入租户 2 后切换到租户 2
        t2_resp = await env.client.post(
            "/api/v2/tenants",
            headers=h_admin,
            json={"slug": "tenant-two", "name": "第二租户"},
        )
        assert t2_resp.status_code == 201, t2_resp.text
        t2_id = t2_resp.json()["id"]

        with system_cross_tenant_scope("seed_bob_in_t2"):
            async with env.sessions.begin() as db:
                await enroll_tenant_member(
                    db,
                    tenant_id=t2_id,
                    user_id=3,
                    role_codes=(BuiltinRoleCode.BUILDER.value, BuiltinRoleCode.MEMBER.value),
                )

        sw_bob = await env.client.post(
            "/api/v2/auth/switch-tenant",
            headers=env.auth("bob"),
            json={"tenant_id": t2_id},
        )
        assert sw_bob.status_code == 200, sw_bob.text
        h_bob_t2 = {"Authorization": f"Bearer {sw_bob.json()['access_token']}"}

        # 2. 在租户 1 构造全部 9 个业务域资产 + 1 个平台共享 dual ProviderConnection
        sess_id = str(uuid4())
        space_id = str(uuid4())
        proj_id = str(uuid4())
        art_id = str(uuid4())
        auto_id = str(uuid4())
        disp_id = str(uuid4())

        with tenant_scope(1):
            async with env.sessions.begin() as db:
                agent_t1 = AgentConfig(owner_id=2, name="T1 专属助手", system_prompt="t1")
                db.add(agent_t1)
                await db.flush()
                agent_t1_id = agent_t1.id

                db.add(AgentSession(id=sess_id, owner_id=2, agent_id=agent_t1_id, thread_id=str(uuid4()), title="T1 机密会话"))
                skill_t1 = Skill(owner_id=2, name="t1-secret-skill", description="t1 skill")
                db.add(skill_t1)
                mcp_t1 = McpConnection(owner_id=2, name="t1-mcp", config={"url": "http://127.0.0.1:9999/mcp", "transport": "streamable_http"})
                db.add(mcp_t1)
                db.add(CollabSpace(id=space_id, owner_id=2, title="T1 协作空间"))
                db.add(CollabSpaceMember(space_id=space_id, user_id=2, role=SpaceMemberRole.OWNER.value))
                db.add(Project(id=proj_id, owner_id=2, name="T1 项目空间"))
                db.add(
                    Artifact(
                        id=art_id,
                        owner_id=2,
                        source=ArtifactOrigin.UPLOAD.value,
                        state=ArtifactState.READY.value,
                        filename="t1-report.txt",
                        media_type="text/plain",
                        byte_size=12,
                        sha256="a" * 64,
                        storage_key="artifacts/t1/report.txt",
                    )
                )
                db.add(
                    Automation(
                        id=auto_id,
                        owner_id=2,
                        agent_id=agent_t1_id,
                        name="T1 定时任务",
                        prompt="run t1",
                        trigger_type=AutomationTriggerType.CRON.value,
                        trigger_config={"cron": "0 9 * * *"},
                        state=AutomationState.ACTIVE.value,
                    )
                )
                db.add(
                    AutomationDispatch(
                        id=disp_id,
                        automation_id=auto_id,
                        owner_id=2,
                        trigger_source="schedule",
                        slot_key=f"slot-{disp_id}",
                        dispatch_state=AutomationDispatchState.COMPLETED.value,
                    )
                )
                await db.flush()
                skill_t1_id = skill_t1.id
                mcp_t1_id = mcp_t1.id

        with system_cross_tenant_scope("seed_global_provider"):
            async with env.sessions.begin() as db:
                global_prov = ProviderConnection(
                    tenant_id=None,
                    name="platform-shared-provider",
                    name_key="platform-shared-provider",
                    kind="openai_chat",
                    base_url="http://127.0.0.1:8001/v1",
                    creator_id=1,
                    status=1,
                    is_deleted=0,
                )
                db.add(global_prov)
                await db.flush()
                global_prov_id = global_prov.id

        # 3. UNSET 态必须 Fail-Closed 拦截查询与写入
        with unset_tenant_scope():
            async with env.sessions() as db:
                with pytest.raises(TenantScopeRequiredError):
                    await db.scalars(select(AgentSession))
                with pytest.raises(TenantScopeRequiredError):
                    await db.execute(update(AgentSession).where(AgentSession.id == sess_id).values(title="hacked"))
                with pytest.raises(TenantScopeRequiredError):
                    await db.execute(delete(AgentSession).where(AgentSession.id == sess_id))
                db.add(Project(id=str(uuid4()), owner_id=2, name="should-fail"))
                with pytest.raises(TenantScopeRequiredError):
                    await db.flush()
                await db.rollback()

        # 4. 租户 2 作用域下：全 9 个业务域 ORM SELECT / UPDATE / DELETE 均被阻断
        domain_models = [
            (AgentSession, AgentSession.id, sess_id, {"title": "pwned"}),
            (AgentConfig, AgentConfig.id, agent_t1_id, {"name": "pwned"}),
            (Skill, Skill.id, skill_t1_id, {"description": "pwned"}),
            (McpConnection, McpConnection.id, mcp_t1_id, {"name": "pwned"}),
            (CollabSpace, CollabSpace.id, space_id, {"title": "pwned"}),
            (Project, Project.id, proj_id, {"name": "pwned"}),
            (Artifact, Artifact.id, art_id, {"filename": "pwned.txt"}),
            (Automation, Automation.id, auto_id, {"name": "pwned"}),
            (AutomationDispatch, AutomationDispatch.id, disp_id, {"result_summary": "pwned"}),
        ]
        with tenant_scope(t2_id):
            async with env.sessions.begin() as db:
                for model_cls, pk_col, pk_val, upd_vals in domain_models:
                    assert await db.scalar(select(model_cls).where(pk_col == pk_val)) is None
                    upd_res = await db.execute(update(model_cls).where(pk_col == pk_val).values(**upd_vals))
                    assert upd_res.rowcount == 0
                    del_res = await db.execute(delete(model_cls).where(pk_col == pk_val))
                    assert del_res.rowcount == 0

                # dual 表在租户 2 可读 platform-shared (tenant_id IS NULL)，但严禁 UPDATE / DELETE
                seen_global = await db.scalar(select(ProviderConnection).where(ProviderConnection.id == global_prov_id))
                assert seen_global is not None
                upd_dual = await db.execute(update(ProviderConnection).where(ProviderConnection.id == global_prov_id).values(name="tampered"))
                assert upd_dual.rowcount == 0
                del_dual = await db.execute(delete(ProviderConnection).where(ProviderConnection.id == global_prov_id))
                assert del_dual.rowcount == 0

        # 确认租户 1 原始数据毫发无损
        with tenant_scope(1):
            async with env.sessions() as db:
                assert (await db.scalar(select(AgentSession.title).where(AgentSession.id == sess_id))) == "T1 机密会话"
                assert (await db.scalar(select(AutomationDispatch.id).where(AutomationDispatch.id == disp_id))) == disp_id

        # 5. HTTP API 层跨租户访问均不得泄漏租户 1 数据
        for path in (
            f"/api/v2/sessions/{sess_id}",
            f"/api/v2/agents/{agent_t1_id}",
            f"/api/v2/skills/{skill_t1_id}",
            f"/api/v2/mcp/connections/{mcp_t1_id}",
            f"/api/v2/spaces/{space_id}",
            f"/api/v2/projects/{proj_id}",
            f"/api/v2/artifacts/{art_id}",
            f"/api/v2/automations/{auto_id}",
        ):
            resp = await env.client.get(path, headers=h_bob_t2)
            assert resp.status_code in (403, 404), f"{path} unexpectedly returned {resp.status_code}: {resp.text}"

        inbox_resp = await env.client.get("/api/v2/automations/inbox", headers=h_bob_t2)
        assert inbox_resp.status_code == 200
        assert inbox_resp.json()["items"] == []


@pytest.mark.anyio
async def test_multi_tenant_switch_header_mismatch_and_locked_session(tmp_path: Path) -> None:
    """验证自然人跨租户切换、多标签页 X-Tenant-Id 不一致 409、旧 Token 失效与 locked_tenant_id 锁定。"""
    users = (
        TestUserSpec(id=1, username="padmin", role=UserRole.ADMIN),
        TestUserSpec(id=2, username="multi", role=UserRole.USER),
        TestUserSpec(id=3, username="charlie", role=UserRole.USER),
    )
    async with v2_test_env(tmp_path, db_name="mt-switch.db", users=users) as env:
        h_admin = env.auth("padmin")
        t2_resp = await env.client.post(
            "/api/v2/tenants",
            headers=h_admin,
            json={"slug": "second-org", "name": "第二组织"},
        )
        assert t2_resp.status_code == 201
        t2_id = t2_resp.json()["id"]

        with system_cross_tenant_scope("enroll_multi_user"):
            async with env.sessions.begin() as db:
                await enroll_tenant_member(
                    db,
                    tenant_id=t2_id,
                    user_id=2,
                    role_codes=(BuiltinRoleCode.MEMBER.value,),
                )

        h_t1 = env.auth("multi")
        # 租户列表应准确标记当前活动租户与非活动租户
        my_tenants = await env.client.get("/api/v2/auth/tenants", headers=h_t1)
        assert my_tenants.status_code == 200
        t_map = {item["tenant_id"]: item for item in my_tenants.json()}
        assert t_map[1]["is_active"] is True
        assert t_map[t2_id]["is_active"] is False

        # 多标签页 X-Tenant-Id 与活动租户不一致 -> 409 ACTIVE_TENANT_CHANGED
        tab_mismatch = await env.client.get(
            "/api/v2/auth/tenants",
            headers={**h_t1, "X-Tenant-Id": str(t2_id)},
        )
        assert tab_mismatch.status_code == 409
        assert tab_mismatch.json()["code"] == "ACTIVE_TENANT_CHANGED"

        # 切换到租户 2
        sw = await env.client.post("/api/v2/auth/switch-tenant", headers=h_t1, json={"tenant_id": t2_id})
        assert sw.status_code == 200, sw.text
        assert sw.json()["tenant_id"] == t2_id
        h_t2 = {"Authorization": f"Bearer {sw.json()['access_token']}"}
        session_id = sw.json()["session_id"]

        # 旧 Token (tid=1) 立即返回 409 ACTIVE_TENANT_CHANGED
        stale = await env.client.get("/api/v2/auth/tenants", headers=h_t1)
        assert stale.status_code == 409
        assert stale.json()["code"] == "ACTIVE_TENANT_CHANGED"

        # 锁定会话到 t2 后，尝试切回 t1 必须被 403 TENANT_SWITCH_LOCKED 拒绝
        async with env.sessions.begin() as db:
            auth_sess = await db.get(AuthSession, session_id)
            assert auth_sess is not None
            auth_sess.locked_tenant_id = t2_id

        blocked_sw = await env.client.post("/api/v2/auth/switch-tenant", headers=h_t2, json={"tenant_id": 1})
        assert blocked_sw.status_code == 403
        assert blocked_sw.json()["code"] == "TENANT_SWITCH_LOCKED"

        # 用户目录按租户隔离：租户 2 切入后不可见仅在租户 1 的 charlie，加入租户 2 后可见
        sw_admin = await env.client.post("/api/v2/auth/switch-tenant", headers=h_admin, json={"tenant_id": t2_id})
        assert sw_admin.status_code == 200
        h_admin_t2 = {"Authorization": f"Bearer {sw_admin.json()['access_token']}"}
        dir_t2 = await env.client.get("/api/v2/users/directory?q=charlie", headers=h_admin_t2)
        assert dir_t2.status_code == 200
        assert dir_t2.json() == []

        add_m = await env.client.post(
            "/api/v2/tenants/current/members",
            headers=h_admin_t2,
            json={"user_id": 3, "employee_no": "B-001"},
        )
        assert add_m.status_code == 201
        dir_t2_after = await env.client.get("/api/v2/users/directory?q=charlie", headers=h_admin_t2)
        assert dir_t2_after.status_code == 200
        assert len(dir_t2_after.json()) == 1 and dir_t2_after.json()[0]["username"] == "charlie"


@pytest.mark.anyio
async def test_per_tenant_owner_leader_agent_and_cache_isolation(tmp_path: Path) -> None:
    """验证同一自然人在不同租户下拥有独立 Leader Agent 且内存缓存按 (bind, tenant_id, owner_id) 隔离。"""
    users = (TestUserSpec(id=1, username="padmin", role=UserRole.ADMIN),)
    async with v2_test_env(tmp_path, db_name="mt-leader.db", users=users) as env:
        t2_resp = await env.client.post(
            "/api/v2/tenants",
            headers=env.auth("padmin"),
            json={"slug": "leader-t2", "name": "主控隔离租户"},
        )
        assert t2_resp.status_code == 201
        t2_id = t2_resp.json()["id"]

        with tenant_scope(1):
            async with env.sessions.begin() as db:
                leader_t1 = await ensure_system_default_agent(db, owner_id=1)
        with tenant_scope(t2_id):
            async with env.sessions.begin() as db:
                leader_t2 = await ensure_system_default_agent(db, owner_id=1)

        assert leader_t1 is not None and leader_t2 is not None
        assert leader_t1.id != leader_t2.id
        assert leader_t1.tenant_id == 1
        assert leader_t2.tenant_id == t2_id
        assert leader_t1.is_system_default is True
        assert leader_t2.is_system_default is True

        # 再次调用命中缓存，返回各自租户对应的独立 ID，不串缓存
        with tenant_scope(1):
            async with env.sessions() as db:
                cached_t1 = await ensure_system_default_agent(db, owner_id=1)
                assert cached_t1 is not None and cached_t1.id == leader_t1.id
        with tenant_scope(t2_id):
            async with env.sessions() as db:
                cached_t2 = await ensure_system_default_agent(db, owner_id=1)
                assert cached_t2 is not None and cached_t2.id == leader_t2.id


@pytest.mark.anyio
async def test_org_unit_tree_crud_move_cycle_and_delete_prechecks(tmp_path: Path) -> None:
    """验证组织树 CRUD、移动子树左前缀路径重写、成环拒绝以及含子组织/活跃成员删除前置校验。"""
    users = (
        TestUserSpec(id=1, username="padmin", role=UserRole.ADMIN),
        TestUserSpec(id=2, username="staff", role=UserRole.USER),
    )
    async with v2_test_env(tmp_path, db_name="mt-org-tree.db", users=users) as env:
        h = env.auth("padmin")

        dept_a = await env.client.post(
            "/api/v2/tenants/current/orgs",
            headers=h,
            json={"parent_id": 1, "name": "研发一部", "unit_kind": OrgUnitKind.DEPARTMENT.value},
        )
        assert dept_a.status_code == 201, dept_a.text
        a_id = dept_a.json()["id"]
        a_ver = dept_a.json()["version"]

        team_a1 = await env.client.post(
            "/api/v2/tenants/current/orgs",
            headers=h,
            json={"parent_id": a_id, "name": "平台组", "unit_kind": OrgUnitKind.TEAM.value},
        )
        assert team_a1.status_code == 201
        a1_id = team_a1.json()["id"]

        dept_b = await env.client.post(
            "/api/v2/tenants/current/orgs",
            headers=h,
            json={"parent_id": 1, "name": "研发二部", "unit_kind": OrgUnitKind.DEPARTMENT.value},
        )
        assert dept_b.status_code == 201
        b_id = dept_b.json()["id"]
        b_ver = dept_b.json()["version"]

        # 移动 dept_a 到 dept_b 下，验证 dept_a 和 team_a1 路径与深度同步重写
        moved = await env.client.post(
            f"/api/v2/tenants/current/orgs/{a_id}/move",
            headers={**h, "If-Match": f'"{a_ver}"'},
            json={"new_parent_id": b_id},
        )
        assert moved.status_code == 200, moved.text
        assert moved.json()["path"] == f"/1/{b_id}/{a_id}/"
        assert moved.json()["depth"] == 3

        orgs = {item["id"]: item for item in (await env.client.get("/api/v2/tenants/current/orgs", headers=h)).json()}
        assert orgs[a1_id]["path"] == f"/1/{b_id}/{a_id}/{a1_id}/"
        assert orgs[a1_id]["depth"] == 4

        # 成环拒绝：将 dept_b 移动到其子孙 team_a1 下
        cycle = await env.client.post(
            f"/api/v2/tenants/current/orgs/{b_id}/move",
            headers={**h, "If-Match": f'"{b_ver}"'},
            json={"new_parent_id": a1_id},
        )
        assert cycle.status_code == 409

        # 删除前置校验 1：存在子组织时禁止删除 dept_a
        del_with_child = await env.client.post(
            f"/api/v2/tenants/current/orgs/{a_id}/delete",
            headers={**h, "If-Match": f'"{moved.json()["version"]}"'},
        )
        assert del_with_child.status_code == 409

        # 删除前置校验 2：将 staff 归属到 team_a1 后禁止删除 team_a1
        aff = await env.client.post(
            "/api/v2/tenants/current/members/2/orgs",
            headers=h,
            json={"affiliations": [{"org_unit_id": a1_id, "is_primary": True}]},
        )
        assert aff.status_code == 200, aff.text
        del_with_member = await env.client.post(
            f"/api/v2/tenants/current/orgs/{a1_id}/delete",
            headers={**h, "If-Match": f'"{orgs[a1_id]["version"]}"'},
        )
        assert del_with_member.status_code == 409

        # 将 staff 迁回根组织后，空叶节点 team_a1 可正常删除
        aff_back = await env.client.post(
            "/api/v2/tenants/current/members/2/orgs",
            headers=h,
            json={"affiliations": [{"org_unit_id": 1, "is_primary": True}]},
        )
        assert aff_back.status_code == 200
        del_ok = await env.client.post(
            f"/api/v2/tenants/current/orgs/{a1_id}/delete",
            headers={**h, "If-Match": f'"{orgs[a1_id]["version"]}"'},
        )
        assert del_ok.status_code == 204

        # 禁止手工传入 code / root_org_code（422 extra="forbid"）
        reject_org_code = await env.client.post(
            "/api/v2/tenants/current/orgs",
            headers=h,
            json={"parent_id": 1, "code": "manual-code", "name": "非法手工编码"},
        )
        assert reject_org_code.status_code == 422
        reject_root_code = await env.client.post(
            "/api/v2/tenants",
            headers=h,
            json={"slug": "bad-root-code", "name": "非法根编码租户", "root_org_code": "manual-root"},
        )
        assert reject_root_code.status_code == 422

        # 非管理员缺少 org:manage 权限 -> 403 PERMISSION_DENIED
        forbidden_org = await env.client.post(
            "/api/v2/tenants/current/orgs",
            headers=env.auth("staff"),
            json={"parent_id": 1, "name": "越权部门"},
        )
        assert forbidden_org.status_code == 403
        assert forbidden_org.json()["code"] == "PERMISSION_DENIED"


@pytest.mark.anyio
async def test_scoped_role_binding_org_subtree_isolation(tmp_path: Path) -> None:
    """验证按组织子树范围绑定的 RBAC 权限仅覆盖本子树，无法越权管理兄弟组织。"""
    users = (
        TestUserSpec(id=1, username="padmin", role=UserRole.ADMIN),
        TestUserSpec(id=2, username="mgr", role=UserRole.USER),
    )
    async with v2_test_env(tmp_path, db_name="mt-scoped-rbac.db", users=users) as env:
        h = env.auth("padmin")
        org_alpha = (
            await env.client.post(
                "/api/v2/tenants/current/orgs",
                headers=h,
                json={"parent_id": 1, "name": "阿尔法部"},
            )
        ).json()
        org_alpha_sub = (
            await env.client.post(
                "/api/v2/tenants/current/orgs",
                headers=h,
                json={"parent_id": org_alpha["id"], "name": "阿尔法一组"},
            )
        ).json()
        org_beta = (
            await env.client.post(
                "/api/v2/tenants/current/orgs",
                headers=h,
                json={"parent_id": 1, "name": "贝塔部"},
            )
        ).json()

        with tenant_scope(1):
            async with env.sessions.begin() as db:
                approver_role = await db.scalar(select(Role).where(Role.code == BuiltinRoleCode.ORG_APPROVER.value, Role.tenant_id.is_(None)))
                assert approver_role is not None
                db.add(
                    RoleBinding(
                        tenant_id=1,
                        role_id=approver_role.id,
                        subject_type=RoleSubjectType.USER.value,
                        subject_id=2,
                        scope_org_unit_id=org_alpha["id"],
                    )
                )

            async with env.sessions() as db:
                mgr_user = await db.get(Admin, 2)
                assert mgr_user is not None
                actor = await build_actor_context(db, mgr_user, tenant_id=1, session_id="test-sess")

        assert actor.has_permission(PermissionCode.APPROVAL_REVIEW, target_org_path=org_alpha["path"]) is True
        assert actor.has_permission(PermissionCode.APPROVAL_REVIEW, target_org_path=org_alpha_sub["path"]) is True
        assert actor.has_permission(PermissionCode.APPROVAL_REVIEW, target_org_path=org_beta["path"]) is False
        assert actor.has_permission(PermissionCode.APPROVAL_REVIEW, target_org_path=None) is False


@pytest.mark.anyio
async def test_tenant_admin_blocked_from_global_password_reset_and_user_mutation(tmp_path: Path) -> None:
    """验证仅持有 tenant_admin RBAC 角色的普通用户可管理本租户成员，但严禁重置跨租户用户全局密码或删改全局账号。"""
    users = (
        TestUserSpec(id=1, username="padmin", role=UserRole.ADMIN),
        TestUserSpec(id=2, username="tadmin", role=UserRole.USER),
        TestUserSpec(id=3, username="victim", role=UserRole.USER),
    )
    async with v2_test_env(tmp_path, db_name="mt-tadmin-guard.db", users=users) as env:
        with tenant_scope(1):
            async with env.sessions.begin() as db:
                ta_role = await db.scalar(select(Role).where(Role.code == BuiltinRoleCode.TENANT_ADMIN.value, Role.tenant_id.is_(None)))
                assert ta_role is not None
                db.add(
                    RoleBinding(
                        tenant_id=1,
                        role_id=ta_role.id,
                        subject_type=RoleSubjectType.USER.value,
                        subject_id=2,
                        scope_org_unit_id=0,
                    )
                )

        h_tadmin = env.auth("tadmin")
        # 租户管理员可以查看当前租户成员列表
        members_resp = await env.client.get("/api/v2/tenants/current/members", headers=h_tadmin)
        assert members_resp.status_code == 200

        # 严禁重置跨租户自然人的全局密码、修改/删除全局账号、或创建新租户
        reset_resp = await env.client.post(
            "/api/v2/users/3/password-reset",
            headers=h_tadmin,
            json={"new_password": "HackedPassword123!"},
        )
        assert reset_resp.status_code == 403

        upd_resp = await env.client.post(
            "/api/v2/users/3/update",
            headers={**h_tadmin, "If-Match": '"1"'},
            json={"status": 0},
        )
        assert upd_resp.status_code == 403

        del_resp = await env.client.post(
            "/api/v2/users/3/delete",
            headers={**h_tadmin, "If-Match": '"1"'},
        )
        assert del_resp.status_code == 403

        create_t = await env.client.post(
            "/api/v2/tenants",
            headers=h_tadmin,
            json={"slug": "illegal-t", "name": "非法租户"},
        )
        assert create_t.status_code == 403


@pytest.mark.anyio
async def test_member_suspension_cascades_sessions_runs_automations_and_spaces(tmp_path: Path) -> None:
    """验证停用租户成员原子级联：吊销会话、取消在途运行、暂停个人自动化、移出协作空间并自动移交群主。"""
    users = (
        TestUserSpec(id=1, username="padmin", role=UserRole.ADMIN),
        TestUserSpec(id=2, username="bob", role=UserRole.USER),
        TestUserSpec(id=3, username="alice", role=UserRole.USER),
    )
    async with v2_test_env(tmp_path, db_name="mt-suspend-cascade.db", users=users, seed_default_model=True) as env:
        h_admin = env.auth("padmin")
        h_bob = env.auth("bob")

        # 构造 bob 在租户 1 的在途运行、个人自动化和协作空间（bob 为 owner，alice 为 member）
        run_id = str(uuid4())
        auto_id = str(uuid4())
        space_id = str(uuid4())
        with tenant_scope(1):
            async with env.sessions.begin() as db:
                bob_agent = await ensure_system_default_agent(db, owner_id=2)
                assert bob_agent is not None
                db.add(
                    AgentRun(
                        id=run_id,
                        owner_id=2,
                        agent_id=bob_agent.id,
                        thread_id=str(uuid4()),
                        state=RunState.RUNNING.value,
                    )
                )
                db.add(
                    Automation(
                        id=auto_id,
                        owner_id=2,
                        agent_id=bob_agent.id,
                        name="Bob 每日巡检",
                        prompt="daily check",
                        trigger_type=AutomationTriggerType.CRON.value,
                        trigger_config={"cron": "0 8 * * *"},
                        state=AutomationState.ACTIVE.value,
                    )
                )
                db.add(CollabSpace(id=space_id, owner_id=2, title="Bob 的项目群"))
                db.add(CollabSpaceMember(space_id=space_id, user_id=2, role=SpaceMemberRole.OWNER.value))
                db.add(CollabSpaceMember(space_id=space_id, user_id=3, role=SpaceMemberRole.MEMBER.value))
                member_row = await db.scalar(select(TenantMember).where(TenantMember.user_id == 2))
                assert member_row is not None
                bob_member_ver = member_row.version

        # 停用 bob 在租户 1 的成员身份
        susp = await env.client.post(
            "/api/v2/tenants/current/members/2/update",
            headers={**h_admin, "If-Match": f'"{bob_member_ver}"'},
            json={"member_status": TenantMemberStatus.SUSPENDED.value},
        )
        assert susp.status_code == 200, susp.text
        assert susp.json()["member_status"] == TenantMemberStatus.SUSPENDED.value

        # 1) bob 会话被吊销，旧 Token 无法再访问 API
        bob_after = await env.client.get("/api/v2/auth/tenants", headers=h_bob)
        assert bob_after.status_code in (401, 403)

        with tenant_scope(1):
            async with env.sessions() as db:
                # 2) 在途运行进入取消请求/取消态
                run_after = await db.get(AgentRun, run_id)
                assert run_after is not None
                assert run_after.state in (RunState.CANCEL_REQUESTED.value, RunState.CANCELLED.value)

                # 3) 个人自动化被暂停且记录 owner_inactive
                auto_after = await db.get(Automation, auto_id)
                assert auto_after is not None
                assert auto_after.state == AutomationState.PAUSED.value
                assert auto_after.pause_reason == "owner_inactive"

                # 4) 协作空间移除 bob 并将群主自动移交给 alice
                bob_sm = await db.scalar(select(CollabSpaceMember).where(CollabSpaceMember.space_id == space_id, CollabSpaceMember.user_id == 2))
                alice_sm = await db.scalar(select(CollabSpaceMember).where(CollabSpaceMember.space_id == space_id, CollabSpaceMember.user_id == 3))
                space_after = await db.get(CollabSpace, space_id)
                assert bob_sm is not None and bob_sm.removed_at is not None
                assert alice_sm is not None and alice_sm.role == SpaceMemberRole.OWNER.value
                assert space_after is not None and space_after.owner_id == 3


@pytest.mark.anyio
async def test_unauthenticated_inbound_webhook_cross_tenant_with_tenant_scope(tmp_path: Path) -> None:
    """验证免登录 Inbound Webhook 在跨租户场景下可正常路由到目标租户并在严格租户作用域内落库。"""
    users = (TestUserSpec(id=1, username="padmin", role=UserRole.ADMIN),)
    async with v2_test_env(tmp_path, db_name="mt-webhook.db", users=users, seed_default_model=True) as env:
        h_t1 = env.auth("padmin")
        t2_resp = await env.client.post(
            "/api/v2/tenants",
            headers=h_t1,
            json={"slug": "webhook-t2", "name": "Webhook 租户"},
        )
        assert t2_resp.status_code == 201
        t2_id = t2_resp.json()["id"]

        sw = await env.client.post("/api/v2/auth/switch-tenant", headers=h_t1, json={"tenant_id": t2_id})
        assert sw.status_code == 200
        h_t2 = {"Authorization": f"Bearer {sw.json()['access_token']}"}

        # 在租户 2 创建租户专属模型、默认 Leader Agent 与 Webhook 自动化
        with tenant_scope(t2_id):
            async with env.sessions.begin() as db:
                seed_model(
                    db,
                    model_id=2,
                    provider_id=2,
                    provider_name="t2-provider",
                    external_id="qwen3-t2",
                    display_name="T2 Qwen3",
                    capability_overrides={"text": True, "tools": True},
                    creator_id=1,
                )
                t2_agent = await ensure_system_default_agent(db, owner_id=1)
                assert t2_agent is not None

        created = await env.client.post(
            "/api/v2/automations",
            headers=h_t2,
            json={
                "name": "T2 告警回调",
                "agent_id": t2_agent.id,
                "prompt": "处理告警：{{payload.msg}}",
                "trigger_type": "webhook",
                "trigger_config": {"auth_mode": "hmac_sha256"},
            },
        )
        assert created.status_code == 201, created.text
        created_data = created.json()
        webhook_key = created_data["webhook"]["webhook_key"]
        webhook_secret = created_data["webhook_secret"]
        auto_id = created_data["id"]
        assert webhook_key and webhook_secret

        # 无登录态直接回调租户 2 的 Inbound Webhook
        raw_body = b'{"msg":"disk_full"}'
        ts = str(int(time.time()))
        sig = "sha256=" + hmac.new(webhook_secret.encode("utf-8"), f"{ts}.".encode("utf-8") + raw_body, hashlib.sha256).hexdigest()
        wh_resp = await env.client.post(
            f"/api/v2/automations/webhooks/{webhook_key}",
            content=raw_body,
            headers={
                "Content-Type": "application/json",
                "X-Webhook-Timestamp": ts,
                "X-Webhook-Signature": sig,
            },
        )
        assert wh_resp.status_code == 202, wh_resp.text
        dispatch_id = wh_resp.json()["dispatch_id"]

        # 确认落库在租户 2，租户 1 完全不可见
        with tenant_scope(t2_id):
            async with env.sessions() as db:
                disp_t2 = await db.scalar(select(AutomationDispatch).where(AutomationDispatch.id == dispatch_id))
                assert disp_t2 is not None
                assert disp_t2.tenant_id == t2_id
                assert disp_t2.automation_id == auto_id

        with tenant_scope(1):
            async with env.sessions() as db:
                assert await db.scalar(select(AutomationDispatch).where(AutomationDispatch.id == dispatch_id)) is None


@pytest.mark.anyio
async def test_before_flush_blocks_dual_null_mutation_hijack_and_delete(tmp_path: Path) -> None:
    """回归测试：租户作用域下 ORM before_flush 严禁修改、劫持 tenant_id 或删除 tenant_id IS NULL 的双态表平台共享记录。"""
    users = (TestUserSpec(id=1, username="padmin", role=UserRole.ADMIN),)
    async with v2_test_env(tmp_path, db_name="mt-dual-flush.db", users=users) as env:
        with system_cross_tenant_scope("seed_global_dual_provider"):
            async with env.sessions.begin() as db:
                gp = ProviderConnection(
                    tenant_id=None,
                    name="global-ro-provider",
                    name_key="global-ro-provider",
                    kind="openai_chat",
                    base_url="http://127.0.0.1:8009/v1",
                    creator_id=1,
                    status=1,
                    is_deleted=0,
                )
                db.add(gp)
                await db.flush()
                gp_id = gp.id

        with tenant_scope(1):
            # 1) 禁止修改平台级双态记录属性
            async with env.sessions() as db:
                row = await db.scalar(select(ProviderConnection).where(ProviderConnection.id == gp_id))
                assert row is not None and row.tenant_id is None
                row.name = "mutated-by-tenant"
                with pytest.raises(TenantScopeRequiredError):
                    await db.flush()
                await db.rollback()

            # 2) 禁止将 tenant_id 从 None 改写为当前租户以劫持所有权
            async with env.sessions() as db:
                row = await db.scalar(select(ProviderConnection).where(ProviderConnection.id == gp_id))
                assert row is not None
                row.tenant_id = 1
                with pytest.raises(TenantScopeRequiredError):
                    await db.flush()
                await db.rollback()

            # 3) 禁止 db.delete 删除平台级双态记录
            async with env.sessions() as db:
                row = await db.scalar(select(ProviderConnection).where(ProviderConnection.id == gp_id))
                assert row is not None
                await db.delete(row)
                with pytest.raises(TenantScopeRequiredError):
                    await db.flush()
                await db.rollback()


def test_pg_rls_guc_resyncs_on_mid_transaction_scope_switch() -> None:
    """回归测试：同一 PostgreSQL 事务内从 system_cross_tenant 切换到 tenant_scope 时必须同步刷新 RLS GUC。"""
    from types import SimpleNamespace
    from app.db.session import _sync_pg_rls_on_connection

    executed: list[tuple[str, dict[str, str]]] = []

    class FakePgConn:
        dialect = SimpleNamespace(name="postgresql")
        info: dict[str, object]

        def __init__(self) -> None:
            self.info = {}

        def execute(self, stmt, params) -> None:
            executed.append((str(stmt), dict(params)))

    conn = FakePgConn()

    with system_cross_tenant_scope("auth_verify"):
        _sync_pg_rls_on_connection(conn, force=True)
        assert executed[-1][1] == {"tid": "", "bypass": "on"}
        # 作用域未变化时幂等跳过，不发多余往返
        _sync_pg_rls_on_connection(conn)
        assert len(executed) == 1

        # 事务中途切入租户 2：必须立即将 bypass_rls 切回 off 并设置 current_tenant_id='2'
        with tenant_scope(2):
            _sync_pg_rls_on_connection(conn)
            assert len(executed) == 2
            assert executed[-1][1] == {"tid": "2", "bypass": "off"}
            _sync_pg_rls_on_connection(conn)
            assert len(executed) == 2
