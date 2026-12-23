"""Stage 5D：Agent 与 Skill 权限后置 SQL 分页一致性、边界校验与 1k/10k PG16 性能/执行计划实测。"""

from __future__ import annotations

import json
import os
from pathlib import Path
import time
from typing import Any
from uuid import uuid4

import asyncpg
import pytest
from sqlalchemy import event, insert, select, text
from sqlalchemy.engine import make_url
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker, create_async_engine

from app.core.config import get_config
from app.core.enums.agent import AgentDelegationMode
from app.core.enums.common import Visibility
from app.core.enums.governance import GrantAccessLevel, GranteeType, ResourceType
from app.core.tenant import system_cross_tenant_scope, tenant_scope
from app.models.agent import AgentConfig
from app.models.base import Base, shanghai_now
from app.models.governance import ResourceGrant
from app.models.skill import Skill, SkillVersion
from app.services.agents import service as agent_service
from app.services.agents.service import list_owned_agents
from app.services.auth.grants import GrantPrincipalContext, revoke_resource_grant
from app.services.skills import registry as skill_registry
from app.services.skills.registry import list_visible_skills_page
from tests.support.v2 import TestUserSpec, v2_test_env

USERS = (
    TestUserSpec(id=1, username="admin"),
    TestUserSpec(id=2, username="owner"),
    TestUserSpec(id=3, username="consumer"),
)


@pytest.mark.anyio
async def test_agents_post_auth_sql_pagination_parity_and_edge_cases(tmp_path: Path) -> None:
    """覆盖同名排序、重复授权消重、撤权、软删、空页、草稿改名未发布、大小写搜索、空间/默认与可委派语义。"""
    async with v2_test_env(tmp_path, users=USERS, seed_default_model=True) as env:
        now = shanghai_now(naive=True)
        with tenant_scope(1):
            async with env.sessions.begin() as db:
                # 1. 同名可委派已发布 Agent（测试唯一键稳定收尾与跨页零重复）
                a_same_1 = AgentConfig(
                    tenant_id=1,
                    owner_id=2,
                    name="SameName",
                    description="first same name",
                    category="ops",
                    enabled=True,
                    version=1,
                    published_version=1,
                    published_snapshot={
                        "name": "SameName",
                        "description": "first same name",
                        "category": "ops",
                        "enabled": True,
                        "delegation_card": {"delegation_mode": AgentDelegationMode.AUTO_ROUTABLE.value},
                    },
                    delegation_card={"delegation_mode": AgentDelegationMode.AUTO_ROUTABLE.value},
                )
                a_same_2 = AgentConfig(
                    tenant_id=1,
                    owner_id=2,
                    name="SameName",
                    description="second same name",
                    category="ops",
                    enabled=True,
                    version=1,
                    published_version=1,
                    published_snapshot={
                        "name": "SameName",
                        "description": "second same name",
                        "category": "ops",
                        "enabled": True,
                        "delegation_card": {"delegation_mode": AgentDelegationMode.EXPLICIT_ONLY.value},
                    },
                    delegation_card={"delegation_mode": AgentDelegationMode.EXPLICIT_ONLY.value},
                )
                # 2. 草稿改名未发布（发布快照名 AlphaPub，草稿名 BetaDraft；发布委派 disabled，草稿委派 auto_routable）
                a_renamed = AgentConfig(
                    tenant_id=1,
                    owner_id=2,
                    name="BetaDraft",
                    description="DraftDescOnly",
                    category="draft_cat",
                    enabled=True,
                    version=2,
                    published_version=1,
                    published_snapshot={
                        "name": "AlphaPub",
                        "description": "PublishedDescOnly",
                        "category": "pub_cat",
                        "enabled": True,
                        "delegation_card": {"delegation_mode": AgentDelegationMode.DISABLED.value},
                    },
                    delegation_card={"delegation_mode": AgentDelegationMode.AUTO_ROUTABLE.value},
                )
                # 3. 软删与空间内置 Agent（绝不能出现在列表）
                a_deleted = AgentConfig(
                    tenant_id=1,
                    owner_id=2,
                    name="DeletedAgent",
                    enabled=True,
                    is_deleted=1,
                    version=1,
                    published_version=1,
                    published_snapshot={"name": "DeletedAgent", "enabled": True},
                )
                a_space = AgentConfig(
                    tenant_id=1,
                    owner_id=2,
                    name="SpaceBot",
                    space_id="space-1",
                    enabled=True,
                    version=1,
                    published_version=1,
                    published_snapshot={"name": "SpaceBot", "enabled": True},
                )
                db.add_all([a_same_1, a_same_2, a_renamed, a_deleted, a_space])
                await db.flush()
                id_s1, id_s2, id_ren, id_del, id_sp = a_same_1.id, a_same_2.id, a_renamed.id, a_deleted.id, a_space.id

                # 重复授权给 consumer(id=3)：同时给 TENANT 与 USER 两份授权，验证按资源消重
                g_tenant_s1 = ResourceGrant(
                    tenant_id=1,
                    resource_type=ResourceType.AGENT.value,
                    resource_id=id_s1,
                    grantee_type=GranteeType.TENANT.value,
                    grantee_id="1",
                    access_level=GrantAccessLevel.USE.value,
                    granted_by_user_id=2,
                )
                g_user_s1 = ResourceGrant(
                    tenant_id=1,
                    resource_type=ResourceType.AGENT.value,
                    resource_id=id_s1,
                    grantee_type=GranteeType.USER.value,
                    grantee_id="3",
                    access_level=GrantAccessLevel.USE.value,
                    granted_by_user_id=2,
                )
                db.add_all(
                    [
                        g_tenant_s1,
                        g_user_s1,
                        *(
                            ResourceGrant(
                                tenant_id=1,
                                resource_type=ResourceType.AGENT.value,
                                resource_id=rid,
                                grantee_type=GranteeType.USER.value,
                                grantee_id="3",
                                access_level=GrantAccessLevel.USE.value,
                                granted_by_user_id=2,
                            )
                            for rid in (id_s2, id_ren, id_del, id_sp)
                        ),
                    ]
                )
                await db.flush()
                g_ren_id = await db.scalar(
                    select(ResourceGrant.id).where(
                        ResourceGrant.resource_type == ResourceType.AGENT.value,
                        ResourceGrant.resource_id == id_ren,
                        ResourceGrant.grantee_id == "3",
                    )
                )
                assert g_tenant_s1.id is not None and g_ren_id is not None

        with tenant_scope(1):
            async with env.sessions() as db:
                # Consumer 在 public 视角：共 3 条（s1 消重为 1、s2、ren），排除软删与空间内置
                page_all = await list_owned_agents(db, 3, page=1, page_size=10, scope="public")
                assert page_all.total == 3
                assert {item.id for item in page_all.items} == {id_s1, id_s2, id_ren}

                # 草稿改名未发布：consumer 按发布名大小写无关搜得到 AlphaPub，搜不到草稿名 BetaDraft
                pub_hit = await list_owned_agents(db, 3, page=1, page_size=10, q="aLpHaPuB", scope="public")
                assert pub_hit.total == 1 and pub_hit.items[0].id == id_ren and pub_hit.items[0].name == "AlphaPub"
                draft_miss = await list_owned_agents(db, 3, page=1, page_size=10, q="BetaDraft", scope="public")
                assert draft_miss.total == 0 and draft_miss.items == []

                # Owner 在 mine 视角按草稿名搜得到 BetaDraft，且看到草稿可委派=True
                owner_hit = await list_owned_agents(db, 2, page=1, page_size=10, q="betadraft", scope="mine")
                assert owner_hit.total == 1 and owner_hit.items[0].id == id_ren and owner_hit.items[0].name == "BetaDraft"
                owner_deleg = await list_owned_agents(db, 2, page=1, page_size=10, delegatable=True, scope="mine")
                assert id_ren in {i.id for i in owner_deleg.items}

                # Consumer 视角：a_renamed 的发布快照 delegation_mode=disabled，因此 delegatable=True 仅有 s1、s2，按 (name, id) 稳定分页
                c_p1 = await list_owned_agents(db, 3, page=1, page_size=1, delegatable=True, scope="public")
                c_p2 = await list_owned_agents(db, 3, page=2, page_size=1, delegatable=True, scope="public")
                c_empty = await list_owned_agents(db, 3, page=5, page_size=1, delegatable=True, scope="public")
                assert c_p1.total == 2 and c_p2.total == 2 and c_empty.total == 2
                assert [c_p1.items[0].id, c_p2.items[0].id] == sorted([id_s1, id_s2])
                assert c_empty.items == []

                # usable 视角：consumer 自动包含默认主控 Agent + 3 个授权公开 Agent
                usable_res = await list_owned_agents(db, 3, page=1, page_size=10, scope="usable")
                assert usable_res.total == 4
                assert usable_res.items[0].is_system_default is True

        # 撤权：撤销 a_renamed 授权后 consumer 立即不可见
        with tenant_scope(1):
            async with env.sessions.begin() as db:
                await revoke_resource_grant(db, grant_id=int(g_ren_id), actor_id=2)
        with tenant_scope(1):
            async with env.sessions() as db:
                after_revoke = await list_owned_agents(db, 3, page=1, page_size=10, scope="public")
                assert after_revoke.total == 2
                assert id_ren not in {i.id for i in after_revoke.items}
                _ = now


@pytest.mark.anyio
async def test_skills_post_auth_sql_pagination_parity_and_version_caps(tmp_path: Path) -> None:
    """覆盖 Skill 重复授权、含脚本核准版本封顶、未发布草稿描述隔离、多词/大小写搜索、可见性筛选、撤权与空页。"""
    async with v2_test_env(tmp_path, users=USERS, seed_default_model=True) as env:
        with tenant_scope(1):
            async with env.sessions.begin() as db:
                # 1. 无脚本多版本 Skill：published=1, current=2（草稿 v2 改描述未发布）
                s_plain = Skill(
                    tenant_id=1,
                    owner_id=2,
                    name="report-gen",
                    description="v2-draft-secret",
                    category="analytics",
                    enabled=True,
                    current_version=2,
                    published_version=1,
                    version=2,
                )
                # 2. 含脚本 Skill：published=2, current=2，给 consumer 两份授权（一份 max=1，一份无 max）-> 应生效 v1
                s_script = Skill(
                    tenant_id=1,
                    owner_id=2,
                    name="sql-audit",
                    description="v2-script-desc",
                    category="security",
                    enabled=True,
                    current_version=2,
                    published_version=2,
                    version=2,
                )
                # 3. 含脚本 Skill 但授权未声明 max_approved_version -> consumer 不可见
                s_unapproved_script = Skill(
                    tenant_id=1,
                    owner_id=2,
                    name="unapproved-script",
                    description="blocked",
                    category="security",
                    enabled=True,
                    current_version=1,
                    published_version=1,
                    version=1,
                )
                # 4. 软删 Skill
                s_deleted = Skill(
                    tenant_id=1,
                    owner_id=2,
                    name="deleted-skill",
                    description="gone",
                    category="analytics",
                    enabled=True,
                    is_deleted=1,
                    current_version=1,
                    published_version=1,
                    version=1,
                )
                db.add_all([s_plain, s_script, s_unapproved_script, s_deleted])
                await db.flush()

                def _sv(sid: int, ver: int, desc: str, *, has_scripts: bool = False) -> SkillVersion:
                    return SkillVersion(
                        tenant_id=1,
                        skill_id=sid,
                        version=ver,
                        description=desc,
                        content_hash=f"h-{sid}-{ver}",
                        package_artifact_id=f"art-{sid}-{ver}",
                        manifest=[],
                        allowed_tools=[],
                        has_scripts=has_scripts,
                        frontmatter_meta={},
                        file_count=1,
                        total_bytes=64,
                    )

                db.add_all(
                    [
                        _sv(s_plain.id, 1, "v1-published-report"),
                        _sv(s_plain.id, 2, "v2-draft-secret"),
                        _sv(s_script.id, 1, "v1-approved-sqlite"),
                        _sv(s_script.id, 2, "v2-unapproved-desc", has_scripts=True),
                        _sv(s_unapproved_script.id, 1, "unapproved", has_scripts=True),
                        _sv(s_deleted.id, 1, "deleted"),
                    ]
                )

                g_script = ResourceGrant(
                    tenant_id=1,
                    resource_type=ResourceType.SKILL.value,
                    resource_id=s_script.id,
                    grantee_type=GranteeType.USER.value,
                    grantee_id="3",
                    access_level=GrantAccessLevel.USE.value,
                    policy_payload={"max_approved_version": 1},
                    granted_by_user_id=2,
                )
                db.add_all(
                    [
                        ResourceGrant(
                            tenant_id=1,
                            resource_type=ResourceType.SKILL.value,
                            resource_id=s_plain.id,
                            grantee_type=GranteeType.TENANT.value,
                            grantee_id="1",
                            access_level=GrantAccessLevel.USE.value,
                            granted_by_user_id=2,
                        ),
                        ResourceGrant(
                            tenant_id=1,
                            resource_type=ResourceType.SKILL.value,
                            resource_id=s_plain.id,
                            grantee_type=GranteeType.USER.value,
                            grantee_id="3",
                            access_level=GrantAccessLevel.USE.value,
                            granted_by_user_id=2,
                        ),
                        g_script,
                        ResourceGrant(
                            tenant_id=1,
                            resource_type=ResourceType.SKILL.value,
                            resource_id=s_unapproved_script.id,
                            grantee_type=GranteeType.USER.value,
                            grantee_id="3",
                            access_level=GrantAccessLevel.USE.value,
                            granted_by_user_id=2,
                        ),
                    ]
                )
                await db.flush()
                id_plain, id_script, g_script_id = s_plain.id, s_script.id, g_script.id

        with tenant_scope(1):
            async with env.sessions() as db:
                # Consumer 总计仅可见 2 条（消重、排除未核准脚本与软删）
                res_all = await list_visible_skills_page(db, 3, page=1, page_size=10)
                assert res_all["total"] == 2
                by_id = {item["id"]: item for item in res_all["items"]}
                assert set(by_id) == {id_plain, id_script}
                assert by_id[id_plain]["current_version"] == 1
                assert by_id[id_script]["current_version"] == 1

                # 多词 + 大小写无关搜索（命中 v1 描述，绝不泄露 v2 草稿描述）
                multi_hit = await list_visible_skills_page(db, 3, query="SQLITE   REPORT", page=1, page_size=10)
                assert multi_hit["total"] == 2
                draft_leak = await list_visible_skills_page(db, 3, query="v2-draft-secret", page=1, page_size=10)
                assert draft_leak["total"] == 0

                # 可见性过滤（PUBLIC 仅含 tenant 授权的 s_plain，PRIVATE 仅含 user 授权的 s_script）
                pub_only = await list_visible_skills_page(db, 3, visibility=Visibility.PUBLIC, page=1, page_size=10)
                priv_only = await list_visible_skills_page(db, 3, visibility=Visibility.PRIVATE, page=1, page_size=10)
                assert [i["id"] for i in pub_only["items"]] == [id_plain]
                assert [i["id"] for i in priv_only["items"]] == [id_script]

                # 空页
                empty = await list_visible_skills_page(db, 3, page=9, page_size=10)
                assert empty["total"] == 2 and empty["items"] == []

        # 撤权后立即可见数减一
        with tenant_scope(1):
            async with env.sessions.begin() as db:
                await revoke_resource_grant(db, grant_id=g_script_id, actor_id=2)
        with tenant_scope(1):
            async with env.sessions() as db:
                after = await list_visible_skills_page(db, 3, page=1, page_size=10)
                assert after["total"] == 1 and [i["id"] for i in after["items"]] == [id_plain]


@pytest.mark.slow
@pytest.mark.anyio
async def test_pg16_1k_10k_pagination_constant_sql_and_explain(monkeypatch: pytest.MonkeyPatch) -> None:
    """在临时 PostgreSQL 16 库上实测 1k 与 10k 样本的常数 SQL 次数、仅装配当前页与 EXPLAIN 计划。"""
    cfg_url = make_url(get_config().database_url)
    if not cfg_url.drivername.startswith("postgresql"):
        pytest.skip("当前环境未配置 PostgreSQL 连接，跳过 PG16 基准测试")
    pg_host = os.getenv("PG_TEST_HOST", cfg_url.host or "127.0.0.1")
    pg_port = int(os.getenv("PG_TEST_PORT", str(cfg_url.port or 5432)))
    pg_user = os.getenv("PG_TEST_USER", cfg_url.username or "postgres")
    pg_pass = os.getenv("PG_TEST_PASSWORD", cfg_url.password or "")
    db_name = f"loom_stage5d_{uuid4().hex[:10]}"

    admin_conn = await asyncpg.connect(host=pg_host, port=pg_port, user=pg_user, password=pg_pass, database="postgres")
    try:
        await admin_conn.execute(f"CREATE DATABASE \"{db_name}\" TEMPLATE template0 ENCODING 'UTF8'")
    finally:
        await admin_conn.close()

    try:
        db_conn = await asyncpg.connect(host=pg_host, port=pg_port, user=pg_user, password=pg_pass, database=db_name)
        try:
            await db_conn.execute("CREATE EXTENSION IF NOT EXISTS vector")
        finally:
            await db_conn.close()

        url = f"postgresql+asyncpg://{pg_user}:{pg_pass}@{pg_host}:{pg_port}/{db_name}"
        engine = create_async_engine(url, echo=False)
        sessions = async_sessionmaker(engine, expire_on_commit=False, class_=AsyncSession)
        try:
            async with engine.begin() as conn:
                await conn.run_sync(Base.metadata.create_all)

            now = shanghai_now(naive=True)
            assembled_agent_counts: list[int] = []
            orig_serialize = agent_service.serialize_agents_batch

            async def _spy_serialize(db: AsyncSession, agents: Any, **kwargs: Any) -> list[dict[str, Any]]:
                assembled_agent_counts.append(len(list(agents)))
                return await orig_serialize(db, agents, **kwargs)

            monkeypatch.setattr(agent_service, "serialize_agents_batch", _spy_serialize)

            sql_counts: list[int] = []
            event.listen(engine.sync_engine, "before_cursor_execute", lambda *_: sql_counts.__setitem__(-1, sql_counts[-1] + 1) if sql_counts else None)

            bench: dict[str, Any] = {}
            seeded_agents = 0
            seeded_skills = 0

            async def _seed_up_to(target_agents: int, target_skills: int) -> None:
                nonlocal seeded_agents, seeded_skills
                with system_cross_tenant_scope("stage5d_bench_seed"):
                    async with sessions.begin() as db:
                        if target_agents > seeded_agents:
                            batch_rows = []
                            for idx in range(seeded_agents + 1, target_agents + 1):
                                batch_rows.append(
                                    {
                                        "tenant_id": 1,
                                        "owner_id": 2,
                                        "name": f"Agent-{idx:05d}",
                                        "description": f"Published description {idx}",
                                        "category": "ops" if idx % 2 == 0 else "dev",
                                        "tags": [],
                                        "system_prompt": "x" * 256,
                                        "fallback_model_ids": [],
                                        "temperature": 0.5,
                                        "thinking_mode": "auto",
                                        "tool_timeout_seconds": 60,
                                        "enabled": True,
                                        "is_system_default": False,
                                        "builtin_capabilities": [],
                                        "delegation_card": {"delegation_mode": "auto_routable"},
                                        "prompt_variables": [],
                                        "version": 1,
                                        "published_version": 1,
                                        "published_snapshot": {
                                            "name": f"Agent-{idx:05d}",
                                            "description": f"Published description {idx}",
                                            "category": "ops" if idx % 2 == 0 else "dev",
                                            "enabled": True,
                                            "delegation_card": {"delegation_mode": "auto_routable"},
                                        },
                                        "create_time": now,
                                        "update_time": now,
                                        "is_deleted": 0,
                                        "status": 1,
                                    }
                                )
                            inserted_ids = list((await db.scalars(insert(AgentConfig).returning(AgentConfig.id), batch_rows)).all())
                            grant_rows = [
                                {
                                    "tenant_id": 1,
                                    "resource_type": ResourceType.AGENT.value,
                                    "resource_id": int(aid),
                                    "grantee_type": GranteeType.TENANT.value,
                                    "grantee_id": "1",
                                    "access_level": GrantAccessLevel.USE.value,
                                    "granted_by_user_id": 2,
                                    "create_time": now,
                                    "update_time": now,
                                    "is_deleted": 0,
                                    "status": 1,
                                }
                                for aid in inserted_ids
                            ]
                            await db.execute(insert(ResourceGrant), grant_rows)
                            seeded_agents = target_agents

                        if target_skills > seeded_skills:
                            s_rows = [
                                {
                                    "tenant_id": 1,
                                    "owner_id": 2,
                                    "name": f"skill-{idx:05d}",
                                    "description": f"Skill desc {idx}",
                                    "category": "ops" if idx % 2 == 0 else "dev",
                                    "enabled": True,
                                    "current_version": 1,
                                    "published_version": 1,
                                    "version": 1,
                                    "create_time": now,
                                    "update_time": now,
                                    "is_deleted": 0,
                                    "status": 1,
                                }
                                for idx in range(seeded_skills + 1, target_skills + 1)
                            ]
                            s_ids = list((await db.scalars(insert(Skill).returning(Skill.id), s_rows)).all())
                            sv_rows = [
                                {
                                    "tenant_id": 1,
                                    "skill_id": int(sid),
                                    "version": 1,
                                    "description": f"Skill desc {sid}",
                                    "content_hash": f"h-{sid}",
                                    "package_artifact_id": f"art-{sid}",
                                    "manifest": [],
                                    "allowed_tools": [],
                                    "has_scripts": False,
                                    "frontmatter_meta": {},
                                    "file_count": 1,
                                    "total_bytes": 64,
                                    "create_time": now,
                                    "update_time": now,
                                    "is_deleted": 0,
                                    "status": 1,
                                }
                                for sid in s_ids
                            ]
                            sg_rows = [
                                {
                                    "tenant_id": 1,
                                    "resource_type": ResourceType.SKILL.value,
                                    "resource_id": int(sid),
                                    "grantee_type": GranteeType.TENANT.value,
                                    "grantee_id": "1",
                                    "access_level": GrantAccessLevel.USE.value,
                                    "granted_by_user_id": 2,
                                    "create_time": now,
                                    "update_time": now,
                                    "is_deleted": 0,
                                    "status": 1,
                                }
                                for sid in s_ids
                            ]
                            await db.execute(insert(SkillVersion), sv_rows)
                            await db.execute(insert(ResourceGrant), sg_rows)
                            seeded_skills = target_skills

            ctx_consumer = GrantPrincipalContext(tenant_id=1, user_id=3)
            for label, n_agents, n_skills in (("1k", 1000, 1000), ("10k", 10000, 2000)):
                await _seed_up_to(n_agents, n_skills)
                async with engine.begin() as conn:
                    await conn.execute(text("ANALYZE loom_agent_config, loom_resource_grant, loom_skill, loom_skill_version"))
                with tenant_scope(1):
                    async with sessions() as db:
                        # Agent 分页实测
                        sql_counts.append(0)
                        t0 = time.perf_counter()
                        res_a = await list_owned_agents(db, 3, page=5, page_size=20, category="ops", scope="public")
                        a_ms = (time.perf_counter() - t0) * 1000.0
                        a_sql = sql_counts[-1]
                        assert res_a.total == n_agents // 2
                        assert len(res_a.items) == 20
                        assert assembled_agent_counts[-1] == 20

                        # Skill 分页实测
                        sql_counts.append(0)
                        t1 = time.perf_counter()
                        res_s = await list_visible_skills_page(db, 3, category="ops", page=5, page_size=20)
                        s_ms = (time.perf_counter() - t1) * 1000.0
                        s_sql = sql_counts[-1]
                        assert res_s["total"] == n_skills // 2
                        assert len(res_s["items"]) == 20

                        bench[label] = {
                            "agents_total": res_a.total,
                            "agents_assembled": assembled_agent_counts[-1],
                            "agents_sql_count": a_sql,
                            "agents_ms": round(a_ms, 2),
                            "skills_total": res_s["total"],
                            "skills_sql_count": s_sql,
                            "skills_ms": round(s_ms, 2),
                        }

            # 采集 10k 规模下 PG EXPLAIN (ANALYZE) 摘要
            with tenant_scope(1):
                async with sessions() as db:
                    explain_rows = (
                        (
                            await db.execute(
                                text(
                                    """
                                EXPLAIN (ANALYZE, FORMAT TEXT)
                                SELECT a.id
                                FROM loom_agent_config a
                                WHERE a.tenant_id = 1
                                  AND a.space_id IS NULL
                                  AND a.is_deleted = 0
                                  AND a.is_system_default IS FALSE
                                  AND a.enabled IS TRUE
                                  AND a.published_version IS NOT NULL
                                  AND a.published_snapshot IS NOT NULL
                                  AND a.id IN (
                                      SELECT DISTINCT g.resource_id
                                      FROM loom_resource_grant g
                                      WHERE g.resource_type = 'agent'
                                        AND g.tenant_id = 1
                                        AND g.is_deleted = 0
                                        AND (g.grantee_type, g.grantee_id) IN (('tenant', '1'), ('user', '3'))
                                  )
                                ORDER BY a.is_system_default DESC, a.id DESC
                                OFFSET 80 LIMIT 20
                                """
                                )
                            )
                        )
                        .scalars()
                        .all()
                    )
                    bench["pg_explain_10k_head"] = list(explain_rows)[:6]

            assert bench["10k"]["agents_sql_count"] == bench["1k"]["agents_sql_count"]
            assert bench["10k"]["skills_sql_count"] == bench["1k"]["skills_sql_count"]
            assert bench["10k"]["agents_assembled"] == 20
            print("STAGE5D_BENCH=" + json.dumps(bench, ensure_ascii=False))
            _ = ctx_consumer, skill_registry
        finally:
            await engine.dispose()
    finally:
        cleanup_conn = await asyncpg.connect(host=pg_host, port=pg_port, user=pg_user, password=pg_pass, database="postgres")
        try:
            await cleanup_conn.execute(
                "SELECT pg_terminate_backend(pid) FROM pg_stat_activity WHERE datname = $1 AND pid <> pg_backend_pid()",
                db_name,
            )
            await cleanup_conn.execute(f'DROP DATABASE IF EXISTS "{db_name}"')
        finally:
            await cleanup_conn.close()
