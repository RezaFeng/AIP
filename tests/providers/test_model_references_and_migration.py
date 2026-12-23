# -*- coding: utf-8 -*-
"""模块 3 测试：模型/供应商引用盘点（含 Agent published_snapshot）与单事务原子迁移停用/删除。"""

from pathlib import Path
from uuid import uuid4

import pytest

from app.core.enums.common import UserRole
from app.core.enums.governance import BuiltinRoleCode, GrantAccessLevel, GranteeType, ResourceType
from app.core.enums.model import ModelDefaultSlot, ModelKind, ProviderKind
from app.core.tenant import system_cross_tenant_scope, tenant_scope
from app.models.agent import AgentConfig
from app.models.automation import Automation
from app.models.project import Project
from app.models.provider import ModelCatalog, ModelDefaultSlotBinding, ProviderConnection
from app.models.space import CollabSpace
from app.schemas.tenant import TenantCreateIn
from app.services.auth.grants import upsert_resource_grant
from app.services.auth.tenants import create_tenant, enroll_tenant_member
from tests.support.v2 import TestUserSpec, seed_model, v2_test_env


@pytest.mark.anyio
async def test_model_references_and_atomic_replace_and_follow_conversation(tmp_path: Path) -> None:
    """盘点全量引用（含 published_snapshot），验证单事务 replace + agent_overrides 与 follow_conversation 迁移。"""
    async with v2_test_env(
        tmp_path,
        db_name="model-refs-mig.db",
        users=(TestUserSpec(id=1, username="admin", role=UserRole.ADMIN),),
    ) as env:
        client = env.client
        admin_h = env.auth("admin")

        with tenant_scope(1):
            async with env.sessions.begin() as db:
                seed_model(db, model_id=10, provider_id=10, provider_name="prov-a", external_id="model-old", display_name="Old Model")
                seed_model(db, model_id=11, provider_id=10, add_provider=False, external_id="model-new", display_name="New Model")
                seed_model(db, model_id=12, provider_id=10, add_provider=False, external_id="model-alt", display_name="Alt Model")
                seed_model(
                    db,
                    model_id=13,
                    provider_id=10,
                    add_provider=False,
                    external_id="embed-1",
                    display_name="Embed Model",
                )
                emb = await db.get(ModelCatalog, 13)
                assert emb is not None
                emb.model_kind = ModelKind.EMBEDDING

                # Agent 1：草稿列 + published_snapshot 均引用 model 10
                ag1 = AgentConfig(
                    tenant_id=1,
                    owner_id=1,
                    name="Agent One",
                    default_model_id=10,
                    summary_model_id=10,
                    fallback_model_ids=[10, 12],
                    system_prompt="hi",
                    published_version=1,
                    published_snapshot={
                        "default_model_id": 10,
                        "summary_model_id": 10,
                        "fallback_model_ids": [10, 12],
                    },
                    version=1,
                    status=1,
                    is_deleted=0,
                )
                # Agent 2：仅 published_snapshot 仍引用 model 10（草稿已切走），验证扫描不遗漏快照！
                ag2 = AgentConfig(
                    tenant_id=1,
                    owner_id=1,
                    name="Agent Two Snapshot Only",
                    default_model_id=12,
                    summary_model_id=None,
                    fallback_model_ids=[],
                    system_prompt="hi",
                    published_version=1,
                    published_snapshot={
                        "default_model_id": 10,
                        "summary_model_id": None,
                        "fallback_model_ids": [10],
                    },
                    version=2,
                    status=1,
                    is_deleted=0,
                )
                db.add_all([ag1, ag2])
                await db.flush()
                ag1_id, ag2_id = ag1.id, ag2.id

                db.add(ModelDefaultSlotBinding(tenant_id=1, slot=ModelDefaultSlot.CHAT.value, model_id=10, updated_by=1))
                proj_id = str(uuid4())
                db.add(Project(id=proj_id, tenant_id=1, owner_id=1, name="Proj A", default_model_id=10, status=1, is_deleted=0))
                space_id = str(uuid4())
                db.add(
                    CollabSpace(
                        id=space_id,
                        tenant_id=1,
                        owner_id=1,
                        title="Space A",
                        default_model_id=10,
                        router_model_id=10,
                        status=1,
                        is_deleted=0,
                    )
                )
                auto_id = str(uuid4())
                db.add(
                    Automation(
                        id=auto_id,
                        tenant_id=1,
                        owner_id=1,
                        name="Auto A",
                        prompt="run",
                        model_id=10,
                        trigger_type="once",
                        trigger_config={},
                        status=1,
                        is_deleted=0,
                    )
                )

        # 1) GET /models/10/references 盘点全量引用
        ref_resp = await client.get("/api/v2/models/10/references", headers=admin_h)
        assert ref_resp.status_code == 200, ref_resp.text
        refs = ref_resp.json()
        assert refs["model_id"] == 10
        assert refs["total_agents"] == 2
        by_aid = {a["agent_id"]: a for a in refs["agents"]}
        assert by_aid[ag1_id]["usage_fields"] == ["default", "summary", "fallback"]
        assert by_aid[ag2_id]["usage_fields"] == ["default", "fallback"]
        assert refs["default_slots"] == ["chat_default"]
        assert refs["project_count"] == 1
        assert refs["space_count"] == 1
        assert refs["automation_count"] == 1

        # 2) update_model(status=0) 拒绝并附带结构化 data
        m10_detail = await client.get("/api/v2/models/10", headers=admin_h)
        etag10 = m10_detail.headers["etag"]
        blocked = await client.post(
            "/api/v2/models/10/update",
            headers={**admin_h, "If-Match": etag10},
            json={"status": 0},
        )
        assert blocked.status_code == 409
        assert blocked.json()["code"] == "MODEL_IN_USE"
        assert blocked.json()["data"]["total_agents"] == 2

        # 3) 跨模态替换校验失败（chat -> embedding），事务完整回滚
        bad_kind = await client.post(
            "/api/v2/models/10/deactivate",
            headers={**admin_h, "If-Match": etag10},
            json={"mode": "replace", "target_model_id": 13},
        )
        assert bad_kind.status_code == 409
        assert bad_kind.json()["code"] == "MODEL_KIND_MISMATCH"

        # 4) 原子停用并迁移：全局替换为 11，但 ag2 通过 agent_overrides 切回跟随对话模型（None）
        deact = await client.post(
            "/api/v2/models/10/deactivate",
            headers={**admin_h, "If-Match": etag10},
            json={
                "mode": "replace",
                "target_model_id": 11,
                "agent_overrides": {str(ag2_id): None},
            },
        )
        assert deact.status_code == 200, deact.text
        out = deact.json()
        assert out == {
            "model_id": 10,
            "status": 0,
            "migrated_agents": 2,
            "cleared_slots": 1,
            "updated_projects": 1,
            "updated_spaces": 1,
            "updated_automations": 1,
        }

        # 校验数据库全部状态（含 published_snapshot 与 version 递增）
        with tenant_scope(1):
            async with env.sessions() as db:
                m10 = await db.get(ModelCatalog, 10)
                assert m10 is not None and m10.status == 0
                a1 = await db.get(AgentConfig, ag1_id)
                a2 = await db.get(AgentConfig, ag2_id)
                assert a1 is not None and a2 is not None
                assert a1.default_model_id == 11
                assert a1.summary_model_id == 11
                assert a1.fallback_model_ids == [12]  # 11 与 default 相同自动去重排除
                assert a1.published_snapshot == {
                    "default_model_id": 11,
                    "summary_model_id": 11,
                    "fallback_model_ids": [12],
                }
                assert a1.version == 2

                assert a2.published_snapshot == {
                    "default_model_id": None,
                    "summary_model_id": None,
                    "fallback_model_ids": [],
                }
                assert a2.version == 3

                proj = await db.get(Project, proj_id)
                sp = await db.get(CollabSpace, space_id)
                auto = await db.get(Automation, auto_id)
                assert proj is not None and proj.default_model_id == 11
                assert sp is not None and sp.default_model_id == 11 and sp.router_model_id == 11
                assert auto is not None and auto.model_id == 11

        # 5) POST /models/11/delete 携带 follow_conversation 原子置空并删除模型 11
        m11_detail = await client.get("/api/v2/models/11", headers=admin_h)
        del_ok = await client.post(
            "/api/v2/models/11/delete",
            headers={**admin_h, "If-Match": m11_detail.headers["etag"]},
            json={"mode": "follow_conversation"},
        )
        assert del_ok.status_code == 204, del_ok.text
        with tenant_scope(1):
            async with env.sessions() as db:
                m11 = await db.get(ModelCatalog, 11)
                assert m11 is not None and m11.is_deleted != 0
                a1 = await db.get(AgentConfig, ag1_id)
                assert a1 is not None
                assert a1.default_model_id is None
                assert a1.summary_model_id is None
                assert a1.published_snapshot is not None
                assert a1.published_snapshot["default_model_id"] is None
                proj = await db.get(Project, proj_id)
                assert proj is not None and proj.default_model_id is None


@pytest.mark.anyio
async def test_provider_deactivate_and_platform_cross_tenant_grant_inheritance(tmp_path: Path) -> None:
    """验证通道批量停用迁移与平台模型跨租户替换时的 TARGET_MODEL_MISSING_TENANT_GRANT / inherit_tenant_grants。"""
    async with v2_test_env(
        tmp_path,
        db_name="provider-mig-cross.db",
        users=(
            TestUserSpec(id=1, username="padmin", role=UserRole.ADMIN),
            TestUserSpec(id=2, username="t2user", role=UserRole.USER),
        ),
    ) as env:
        client = env.client
        admin_h = env.auth("padmin")

        with system_cross_tenant_scope("setup_cross_tenant_migration"):
            async with env.sessions() as db:
                t2_out = await create_tenant(db, actor_id=1, body=TenantCreateIn(slug="beta", name="Beta Corp"))
                t2_id = t2_out.id
            async with env.sessions.begin() as db:
                await enroll_tenant_member(
                    db,
                    tenant_id=t2_id,
                    user_id=2,
                    role_codes=(BuiltinRoleCode.MEMBER.value,),
                )
                # 平台通道 P1（待停用，含模型 101）和平台通道 P2（目标，含模型 201）
                p1 = ProviderConnection(
                    id=100,
                    tenant_id=None,
                    name="Platform-P1",
                    name_key="platform-p1",
                    kind=ProviderKind.OPENAI_CHAT,
                    base_url="http://127.0.0.1:9100/v1",
                    creator_id=1,
                    status=1,
                    is_deleted=0,
                )
                p2 = ProviderConnection(
                    id=200,
                    tenant_id=None,
                    name="Platform-P2",
                    name_key="platform-p2",
                    kind=ProviderKind.OPENAI_CHAT,
                    base_url="http://127.0.0.1:9200/v1",
                    creator_id=1,
                    status=1,
                    is_deleted=0,
                )
                m101 = ModelCatalog(
                    id=101,
                    tenant_id=None,
                    provider_id=100,
                    external_id="gpt-4o",
                    display_name="Platform Old",
                    published_version=1,
                    creator_id=1,
                    status=1,
                    is_deleted=0,
                )
                m201 = ModelCatalog(
                    id=201,
                    tenant_id=None,
                    provider_id=200,
                    external_id="gpt-5",
                    display_name="Platform New",
                    published_version=1,
                    creator_id=1,
                    status=1,
                    is_deleted=0,
                )
                db.add_all([p1, p2, m101, m201])
                await db.flush()

                # m101 授权给租户 1 和租户 2；m201 仅授权给租户 1（租户 2 缺失授权）
                for tid in (1, t2_id):
                    await upsert_resource_grant(
                        db,
                        tenant_id=None,
                        resource_type=ResourceType.MODEL,
                        resource_id=101,
                        grantee_type=GranteeType.TENANT,
                        grantee_id=str(tid),
                        access_level=GrantAccessLevel.USE,
                        granted_by_user_id=1,
                        skip_validators=True,
                    )
                await upsert_resource_grant(
                    db,
                    tenant_id=None,
                    resource_type=ResourceType.MODEL,
                    resource_id=201,
                    grantee_type=GranteeType.TENANT,
                    grantee_id="1",
                    access_level=GrantAccessLevel.USE,
                    granted_by_user_id=1,
                    skip_validators=True,
                )

                # 租户 2 的 Agent 引用平台模型 101
                db.add(
                    AgentConfig(
                        tenant_id=t2_id,
                        owner_id=2,
                        name="Beta Agent",
                        default_model_id=101,
                        system_prompt="hi",
                        version=1,
                        status=1,
                        is_deleted=0,
                    )
                )

        # 1) GET /providers/100/references 跨租户可见租户 2 的引用与租户名
        pref = await client.get("/api/v2/providers/100/references", headers=admin_h)
        assert pref.status_code == 200, pref.text
        pdata = pref.json()
        assert pdata["provider_id"] == 100
        assert pdata["model_ids"] == [101]
        assert pdata["total_agents"] == 1
        assert pdata["models"][0]["agents"][0]["tenant_name"] == "Beta Corp"

        # 2) 不带 inherit_tenant_grants 替换为 m201 -> 409 TARGET_MODEL_MISSING_TENANT_GRANT
        p100 = await client.get("/api/v2/providers/100", headers=admin_h)
        etag100 = p100.headers["etag"]
        missing = await client.post(
            "/api/v2/providers/100/deactivate",
            headers={**admin_h, "If-Match": etag100},
            json={"migration": {"mode": "replace", "target_model_id": 201, "inherit_tenant_grants": False}},
        )
        assert missing.status_code == 409, missing.text
        assert missing.json()["code"] == "TARGET_MODEL_MISSING_TENANT_GRANT"
        assert missing.json()["data"]["missing_tenant_ids"] == [t2_id]

        # 3) 开启 inherit_tenant_grants=True -> 自动为租户 2 补发 m201 平台层授权并原子完成迁移停用
        ok = await client.post(
            "/api/v2/providers/100/deactivate",
            headers={**admin_h, "If-Match": etag100},
            json={"migration": {"mode": "replace", "target_model_id": 201, "inherit_tenant_grants": True}},
        )
        assert ok.status_code == 200, ok.text
        assert ok.json()["status"] == 0
        assert ok.json()["migrated_agents"] == 1

        # 确认租户 2 已自动获得 m201 平台授权，且 Beta Agent 已迁移至 201
        from app.services.providers.availability import platform_granted_model_ids_subquery

        with system_cross_tenant_scope("verify_inherited_grant"):
            async with env.sessions() as db:
                granted_for_t2 = set((await db.scalars(platform_granted_model_ids_subquery(t2_id))).all())
                assert 201 in granted_for_t2
