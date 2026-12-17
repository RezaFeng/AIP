# -*- coding: utf-8 -*-
"""模块 2（AI 员工跟随对话模型）与模块 5（Agent RBAC、dual 平台创建、草稿/发布分离投影与发布适配器）测试。"""

from pathlib import Path

import pytest
from sqlalchemy import select, update

from app.core.custom_exception import CustomException
from app.core.enums.common import UserRole
from app.core.enums.governance import (
    AssetOwnerScope,
    AssetPublishStatus,
    BuiltinRoleCode,
    GranteeType,
    ResourceType,
)
from app.core.enums.run import RunState
from app.core.tenant import system_cross_tenant_scope
from app.models.agent import AgentConfig
from app.models.governance import ResourceGrant, Role, RoleBinding
from app.models.mcp import McpConnection, McpConnectionTool
from app.models.provider import ModelCatalog
from app.models.run import AgentRun
from app.models.skill import RunSkill
from app.services.agents.service import (
    ensure_user_default_agent,
    project_agent_for_consumer,
)
from app.services.auth.hooks import get_asset_publication_adapter
from app.services.sessions.delegation import load_delegatable_roster
from app.services.sessions.execution import _validate_mentioned_agents
from app.services.skills.bindings import snapshot_run_skills
from app.services.skills.package import pack_package_zip
from tests.support.v2 import TestUserSpec, seed_model, v2_test_env


def _make_skill_zip(name: str, description: str) -> bytes:
    skill_md = f"---\nname: {name}\ndescription: {description}\n---\n\n# {name}\n\n{description}\n"
    return pack_package_zip({"SKILL.md": skill_md}, root_prefix=f"{name}/")


async def _strip_builder_role(db, user_id: int) -> None:
    builder_role = await db.scalar(
        select(Role).where(Role.code == BuiltinRoleCode.BUILDER.value, Role.is_deleted == 0)
    )
    assert builder_role is not None
    await db.execute(
        update(RoleBinding)
        .where(
            RoleBinding.subject_id == str(user_id),
            RoleBinding.role_id == builder_role.id,
            RoleBinding.is_deleted == 0,
        )
        .values(is_deleted=1)
    )
    await db.flush()


@pytest.mark.anyio
async def test_agent_follow_conversation_model_crud_delegation_and_mentions(tmp_path: Path):
    """模块 2：default_model_id=None 创建、切回、delegatable 列表、@mention 校验与委派名册全链路。"""

    async def _seed(db):
        seed_model(
            db,
            model_id=1,
            provider_id=1,
            external_id="qwen3-tools",
            display_name="Qwen3 Tools",
            verified_capabilities=("text", "tools"),
            creator_id=1,
        )
        seed_model(
            db,
            model_id=2,
            provider_id=1,
            add_provider=False,
            external_id="text-only",
            display_name="Text Only",
            verified_capabilities=("text",),
            creator_id=1,
        )
        conn = McpConnection(
            id=501,
            tenant_id=1,
            owner_id=1,
            name="owner-mcp",
            version=1,
            config={"transport": "streamable_http", "url": "https://mcp.example.invalid/mcp", "auth_type": "none", "headers": {}},
            enabled=True,
            approval_mode="controlled_write",
            share_credentials=False,
            is_deleted=0,
            status=1,
        )
        tool = McpConnectionTool(
            id=502,
            tenant_id=1,
            connection_id=501,
            remote_name="query_metric",
            description="查询指标",
            input_schema={"type": "object", "properties": {}},
            effect="read",
            enabled=True,
            is_deleted=0,
            status=1,
        )
        db.add_all([conn, tool])

    async with v2_test_env(
        tmp_path,
        db_name="agent-follow-model.db",
        users=(
            TestUserSpec(id=1, username="owner", role=UserRole.ADMIN),
            TestUserSpec(id=2, username="member", role=UserRole.USER),
        ),
        seed=_seed,
    ) as env:
        h1 = env.auth("owner")

        # 1. 创建跟随对话模型（default_model_id 省略或 null）的 Agent，即使绑定 MCP 工具也跳过固定模型校验
        created = await env.client.post(
            "/api/v2/agents",
            headers=h1,
            json={
                "name": "跟随模型专家",
                "system_prompt": "你是分析专家",
                "mcp_connections": [{"connection_id": 501, "selection_mode": "all"}],
            },
        )
        assert created.status_code == 201, created.text
        agent_data = created.json()
        aid = agent_data["id"]
        assert agent_data["default_model_id"] is None

        # 2. 创建固定模型 Agent 后，再通过 update 传 default_model_id=null 切回跟随对话模型
        fixed = await env.client.post(
            "/api/v2/agents",
            headers=h1,
            json={"name": "固定切跟随专家", "default_model_id": 1},
        )
        assert fixed.status_code == 201, fixed.text
        fid = fixed.json()["id"]
        assert fixed.json()["default_model_id"] == 1
        switched = await env.client.post(
            f"/api/v2/agents/{fid}/update",
            headers={**h1, "If-Match": fixed.headers["etag"]},
            json={"default_model_id": None},
        )
        assert switched.status_code == 200, switched.text
        assert switched.json()["default_model_id"] is None

        # 3. list_owned_agents(delegatable=True) 中跟随对话模型 Agent 直接 selectable=True, notice=None
        deleg_resp = await env.client.get("/api/v2/agents?delegatable=true", headers=h1)
        assert deleg_resp.status_code == 200, deleg_resp.text
        by_id = {item["id"]: item for item in deleg_resp.json()["items"]}
        assert by_id[aid]["selectable"] is True
        assert by_id[aid]["notice"] is None
        assert by_id[fid]["selectable"] is True
        assert by_id[fid]["notice"] is None

        # 4. _validate_mentioned_agents：使用带工具能力的 session_model 放行（不误报 409），使用纯文本模型则报 409
        async with env.sessions() as db:
            leader = await ensure_user_default_agent(db, 1)
            tools_model = await db.get(ModelCatalog, 1)
            text_only_model = await db.get(ModelCatalog, 2)
            assert tools_model is not None and text_only_model is not None

            await _validate_mentioned_agents(
                db,
                [aid],
                owner_id=1,
                lead_agent_id=leader.id,
                session_model=tools_model,
            )

            with pytest.raises(CustomException) as exc_info:
                await _validate_mentioned_agents(
                    db,
                    [aid],
                    owner_id=1,
                    lead_agent_id=leader.id,
                    session_model=text_only_model,
                )
            assert exc_info.value.status_code == 409

            # 5. 委派名册包含跟随对话模型的 Agent
            roster = await load_delegatable_roster(db, owner_id=1, exclude_agent_id=leader.id)
            roster_ids = {sp["id"] for sp in roster}
            assert aid in roster_ids
            assert fid in roster_ids


@pytest.mark.anyio
async def test_agent_rbac_platform_scope_draft_published_projection_and_adapter(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
):
    """模块 5（Agent 域）：RBAC 门控、dual 平台创建、两层授权、草稿/发布分离投影与发布适配器依赖检查。"""

    async def _seed(db):
        seed_model(
            db,
            model_id=1,
            provider_id=1,
            external_id="m-pub",
            display_name="已发布模型",
            verified_capabilities=("text", "tools"),
            creator_id=1,
            published=True,
            grant_to_tenant=True,
        )
        seed_model(
            db,
            model_id=2,
            provider_id=1,
            add_provider=False,
            external_id="m-priv",
            display_name="私有未发布模型",
            verified_capabilities=("text", "tools"),
            creator_id=1,
            published=False,
            grant_to_tenant=False,
        )
        await _strip_builder_role(db, user_id=4)

    async with v2_test_env(
        tmp_path,
        db_name="agent-module5.db",
        users=(
            TestUserSpec(id=1, username="padmin", role=UserRole.ADMIN),
            TestUserSpec(id=2, username="alice", role=UserRole.USER),
            TestUserSpec(id=3, username="bob", role=UserRole.USER),
            TestUserSpec(id=4, username="member_only", role=UserRole.USER),
        ),
        seed=_seed,
        monkeypatch=monkeypatch,
        sandbox_storage=True,
    ) as env:
        h_admin = env.auth("padmin")
        h_alice = env.auth("alice")
        h_bob = env.auth("bob")
        h_member_only = env.auth("member_only")

        # 1. RBAC 门控：纯 MEMBER（无 AGENT_CREATE）创建 Agent 返回 403，但个人默认 Leader Agent 仍可初始化
        forbidden = await env.client.post(
            "/api/v2/agents",
            headers=h_member_only,
            json={"name": "无权限员工"},
        )
        assert forbidden.status_code == 403, forbidden.text
        async with env.sessions.begin() as db:
            leader = await ensure_user_default_agent(db, 4)
            assert leader.owner_id == 4 and leader.is_system_default is True

        # 2. visibility 写字段已废弃（422）
        bad_vis = await env.client.post(
            "/api/v2/agents",
            headers=h_alice,
            json={"name": "旧公开员工", "visibility": "public"},
        )
        assert bad_vis.status_code == 422, bad_vis.text

        # 3. scope="platform" 非平台管理员 403，平台管理员 201 且 tenant_id=None
        non_admin_plat = await env.client.post(
            "/api/v2/agents",
            headers=h_alice,
            json={"name": "越权平台员工", "scope": "platform"},
        )
        assert non_admin_plat.status_code == 403, non_admin_plat.text

        plat_resp = await env.client.post(
            "/api/v2/agents",
            headers=h_admin,
            json={"name": "平台通用助手", "scope": "platform", "system_prompt": "v1 平台提示词"},
        )
        assert plat_resp.status_code == 201, plat_resp.text
        plat_data = plat_resp.json()
        plat_id = plat_data["id"]
        assert plat_data["owner_scope"] == AssetOwnerScope.PLATFORM.value
        assert plat_data["publish_status"] == AssetPublishStatus.DRAFT.value
        assert plat_data["published_version"] is None
        async with env.sessions() as db:
            plat_row = await db.get(AgentConfig, plat_id)
            assert plat_row is not None and plat_row.tenant_id is None

        # 4. 两层授权验证：未发布前即使存在平台授权，非所有者也不可见
        with system_cross_tenant_scope("test_platform_agent_grant"):
            async with env.sessions.begin() as db:
                db.add(
                    ResourceGrant(
                        tenant_id=None,
                        resource_type=ResourceType.AGENT.value,
                        resource_id=plat_id,
                        grantee_type=GranteeType.TENANT.value,
                        grantee_id="1",
                        granted_by_user_id=1,
                    )
                )
        assert (await env.client.get(f"/api/v2/agents/{plat_id}", headers=h_alice)).status_code == 404

        # 发布平台 Agent 后：平台授权使全租户成员（alice、bob）均可见
        with system_cross_tenant_scope("test_publish_platform_agent"):
            async with env.sessions.begin() as db:
                adapter = get_asset_publication_adapter(ResourceType.AGENT)
                assert adapter is not None
                ver, snap, sha = await adapter.capture_publish_snapshot(db, plat_id)
                await adapter.commit_publication(db, plat_id, target_version=ver, snapshot=snap, snapshot_sha256=sha)

        assert (await env.client.get(f"/api/v2/agents/{plat_id}", headers=h_alice)).status_code == 200
        assert (await env.client.get(f"/api/v2/agents/{plat_id}", headers=h_bob)).status_code == 200

        # 添加租户层收窄授权（仅授权给 alice）：alice 仍可见，bob 立即不可见（404）
        async with env.sessions.begin() as db:
            db.add(
                ResourceGrant(
                    tenant_id=1,
                    resource_type=ResourceType.AGENT.value,
                    resource_id=plat_id,
                    grantee_type=GranteeType.USER.value,
                    grantee_id="2",
                    granted_by_user_id=1,
                )
            )
        assert (await env.client.get(f"/api/v2/agents/{plat_id}", headers=h_alice)).status_code == 200
        assert (await env.client.get(f"/api/v2/agents/{plat_id}", headers=h_bob)).status_code == 404

        # 5. 草稿/发布分离投影 + 依赖检查告警 + Run Skill 快照按发布快照读取
        # 创建两个 Skill：s1 发布并授权全租户，s2 保持私有未发布
        s1_imp = await env.client.post(
            "/api/v2/skills",
            headers=h_admin,
            files=[("files", ("s1.zip", _make_skill_zip("skill-pub-1", "已发布技能"), "application/zip"))],
        )
        assert s1_imp.status_code == 201, s1_imp.text
        s1_id = s1_imp.json()["items"][0]["id"]

        s2_imp = await env.client.post(
            "/api/v2/skills",
            headers=h_admin,
            files=[("files", ("s2.zip", _make_skill_zip("skill-priv-2", "未发布技能"), "application/zip"))],
        )
        assert s2_imp.status_code == 201, s2_imp.text
        s2_id = s2_imp.json()["items"][0]["id"]

        async with env.sessions.begin() as db:
            sk_adapter = get_asset_publication_adapter(ResourceType.SKILL)
            assert sk_adapter is not None
            sv, ss, sh = await sk_adapter.capture_publish_snapshot(db, s1_id)
            await sk_adapter.commit_publication(db, s1_id, target_version=sv, snapshot=ss, snapshot_sha256=sh)
            db.add(
                ResourceGrant(
                    tenant_id=1,
                    resource_type=ResourceType.SKILL.value,
                    resource_id=s1_id,
                    grantee_type=GranteeType.TENANT.value,
                    grantee_id="1",
                    granted_by_user_id=1,
                    policy_payload={"max_approved_version": 1},
                )
            )

        ag_resp = await env.client.post(
            "/api/v2/agents",
            headers=h_admin,
            json={
                "name": "合同专员 v1",
                "system_prompt": "v1 已发布提示词",
                "default_model_id": 1,
                "skill_ids": [s1_id],
            },
        )
        assert ag_resp.status_code == 201, ag_resp.text
        ag_id = ag_resp.json()["id"]
        ag_etag = ag_resp.headers["etag"]

        async with env.sessions.begin() as db:
            ag_adapter = get_asset_publication_adapter(ResourceType.AGENT)
            assert ag_adapter is not None
            av, asnap, asha = await ag_adapter.capture_publish_snapshot(db, ag_id)
            await ag_adapter.commit_publication(db, ag_id, target_version=av, snapshot=asnap, snapshot_sha256=asha)
            db.add(
                ResourceGrant(
                    tenant_id=1,
                    resource_type=ResourceType.AGENT.value,
                    resource_id=ag_id,
                    grantee_type=GranteeType.TENANT.value,
                    grantee_id="1",
                    granted_by_user_id=1,
                )
            )

        # 所有者修改草稿（改名、改提示词、切到未发布模型 2、换绑未发布技能 s2），不重新发布
        upd_draft = await env.client.post(
            f"/api/v2/agents/{ag_id}/update",
            headers={**h_admin, "If-Match": ag_etag},
            json={
                "name": "合同专员 v2 草稿",
                "system_prompt": "v2 未发布草稿提示词",
                "default_model_id": 2,
                "skill_ids": [s2_id],
            },
        )
        assert upd_draft.status_code == 200, upd_draft.text
        owner_view = upd_draft.json()
        assert owner_view["name"] == "合同专员 v2 草稿"
        assert owner_view["has_unpublished_changes"] is True
        assert owner_view["publish_status"] == AssetPublishStatus.PUBLISHED_WITH_DRAFT.value
        assert owner_view["published_version"] == 1

        # 非所有者看到的仍然是 v1 发布快照（名称、提示词、模型、技能列表均未泄露草稿）
        alice_view = await env.client.get(f"/api/v2/agents/{ag_id}", headers=h_alice)
        assert alice_view.status_code == 200, alice_view.text
        av_json = alice_view.json()
        assert av_json["name"] == "合同专员 v1"
        assert av_json["system_prompt"] == "v1 已发布提示词"
        assert av_json["default_model_id"] == 1
        assert av_json["skill_ids"] == [s1_id]
        assert av_json["can_edit"] is False
        assert av_json["can_publish"] is False

        # inspect_publish_dependencies 检测到未发布的模型 2 与未发布的技能 s2，返回非阻断告警
        async with env.sessions.begin() as db:
            ag_adapter = get_asset_publication_adapter(ResourceType.AGENT)
            assert ag_adapter is not None
            warnings = await ag_adapter.inspect_publish_dependencies(db, ag_id, target_tenant_id=1, grants=[])
            warning_codes = {w["code"] for w in warnings}
            assert "MODEL_UNPUBLISHED_OR_PRIVATE" in warning_codes
            assert "SKILL_UNPUBLISHED_OR_PRIVATE" in warning_codes

            # 投影函数 + RunSkill 快照验证：消费方执行优先取 published_snapshot 的 skill_ids=[s1_id]
            raw_ag = await db.get(AgentConfig, ag_id)
            assert raw_ag is not None
            projected = project_agent_for_consumer(raw_ag, is_owner=False)
            assert projected.name == "合同专员 v1"
            assert projected.default_model_id == 1

            run = AgentRun(id="run-shared-ag", owner_id=2, agent_id=ag_id, model_id=1, thread_id="th-1", state=RunState.RUNNING)
            db.add(run)
            await db.flush()
            await snapshot_run_skills(db, run.id, ag_id, 2, override_skill_ids=[s1_id])
            persisted = list((await db.scalars(select(RunSkill).where(RunSkill.run_id == run.id))).all())
            assert [(s.skill_id, s.skill_version) for s in persisted] == [(s1_id, 1)]

            # clear_publication 后非所有者立即不可见
            await ag_adapter.clear_publication(db, ag_id)
        assert (await env.client.get(f"/api/v2/agents/{ag_id}", headers=h_alice)).status_code == 404
