# -*- coding: utf-8 -*-
"""模块 4（Skill 绑定自动跟随最新有效版本）与模块 5（Skill RBAC、dual 平台创建、草稿/发布隔离与发布适配器）测试。"""

from pathlib import Path

import pytest
from sqlalchemy import select, update

from app.core.enums.common import UserRole
from app.core.enums.governance import (
    AssetOwnerScope,
    AssetPublishStatus,
    BuiltinRoleCode,
    GranteeType,
    ResourceType,
)
from app.core.enums.run import RunState
from app.core.security import build_actor_context
from app.core.tenant import system_cross_tenant_scope
from app.models.agent import AgentConfig
from app.models.auth import Admin
from app.models.governance import ResourceGrant, Role, RoleBinding
from app.models.run import AgentRun
from app.models.skill import AgentSkill, RunSkill, Skill
from app.services.agents.service import bind_skill_to_system_default_agents, ensure_user_default_agent
from app.services.auth.hooks import get_asset_publication_adapter
from app.services.skills.bindings import (
    batch_agent_skill_bindings,
    inspect_agent_skill_upgrades,
    replace_agent_skills,
    snapshot_run_skills,
    upgrade_agent_skill_bindings,
)
from app.services.skills.package import pack_package_zip, pack_skill_dir_zip, parse_skill_zip
from app.services.skills.registry import sync_platform_skill_package
from tests.support.v2 import TestUserSpec, seed_model, v2_test_env


def _make_skill_zip(name: str, description: str, *, extra_files: dict[str, bytes] | None = None) -> bytes:
    skill_md = f"---\nname: {name}\ndescription: {description}\n---\n\n# {name}\n\n{description}\n"
    return pack_package_zip({"SKILL.md": skill_md, **(extra_files or {})}, root_prefix=f"{name}/")


async def _strip_builder_role(db, user_id: int) -> None:
    builder_role = await db.scalar(select(Role).where(Role.code == BuiltinRoleCode.BUILDER.value, Role.is_deleted == 0))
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
async def test_skill_binding_auto_follow_and_pinned_upgrade_behavior(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
):
    """模块 4：默认写入 skill_version=None 自动跟随最新有效版本；显式锁定时才检查与升级；RunSkill 固化精确版本号。"""

    async def _seed(db):
        seed_model(db, model_id=1, provider_id=1, verified_capabilities=("text", "tools"), creator_id=1)

    async with v2_test_env(
        tmp_path,
        db_name="skill-auto-follow.db",
        users=(TestUserSpec(id=1, username="owner", role=UserRole.ADMIN),),
        seed=_seed,
        monkeypatch=monkeypatch,
        sandbox_storage=True,
    ) as env:
        h1 = env.auth("owner")

        # 1. 导入 Skill v1
        imp = await env.client.post(
            "/api/v2/skills",
            headers=h1,
            files=[("files", ("v1.zip", _make_skill_zip("auto-skill", "版本一"), "application/zip"))],
        )
        assert imp.status_code == 201, imp.text
        sid = imp.json()["items"][0]["id"]

        # 2. 创建两个 Agent：ag_auto 默认自动跟随（skill_version=None），ag_pinned 显式锁定 v1
        async with env.sessions.begin() as db:
            ag_auto = AgentConfig(id=101, tenant_id=1, owner_id=1, name="自动跟随员工", default_model_id=1, is_deleted=0, status=1)
            ag_pinned = AgentConfig(id=102, tenant_id=1, owner_id=1, name="版本锁定员工", default_model_id=1, is_deleted=0, status=1)
            db.add_all([ag_auto, ag_pinned])
            await db.flush()

            await replace_agent_skills(db, ag_auto.id, [(sid, 1)], tenant_id=1)
            await replace_agent_skills(db, ag_pinned.id, [(sid, 1)], pin_versions=True, tenant_id=1)

            bindings = await batch_agent_skill_bindings(db, [ag_auto.id, ag_pinned.id])
            assert bindings[ag_auto.id] == [(sid, None)]
            assert bindings[ag_pinned.id] == [(sid, 1)]

        # 3. 发布 Skill v2 新版本
        pub2 = await env.client.post(
            f"/api/v2/skills/{sid}/versions",
            headers=h1,
            files={"file": ("v2.zip", _make_skill_zip("auto-skill", "版本二"), "application/zip")},
        )
        assert pub2.status_code == 201, pub2.text
        assert pub2.json()["current_version"] == 2

        # 4. 校验自动跟随 vs 锁定升级：
        #    - ag_auto（skill_version=None）不报过期，且 snapshot_run_skills（graceful=False & True）均自动解析并固化整数版本 2
        #    - ag_pinned（skill_version=1）报 1 条可升级，升级前 snapshot 固化 1，升级后固化 2
        async with env.sessions.begin() as db:
            auto_outdated = await inspect_agent_skill_upgrades(db, ag_auto.id, actor_id=1)
            assert auto_outdated == []

            pinned_outdated = await inspect_agent_skill_upgrades(db, ag_pinned.id, actor_id=1)
            assert len(pinned_outdated) == 1
            assert pinned_outdated[0]["pinned_version"] == 1
            assert pinned_outdated[0]["latest_version"] == 2

            run_strict = AgentRun(id="run-auto-strict", owner_id=1, agent_id=ag_auto.id, model_id=1, thread_id="t1", state=RunState.RUNNING)
            run_graceful = AgentRun(id="run-auto-graceful", owner_id=1, agent_id=ag_auto.id, model_id=1, thread_id="t2", state=RunState.RUNNING)
            run_pinned = AgentRun(id="run-pinned-v1", owner_id=1, agent_id=ag_pinned.id, model_id=1, thread_id="t3", state=RunState.RUNNING)
            db.add_all([run_strict, run_graceful, run_pinned])
            await db.flush()

            await snapshot_run_skills(db, run_strict.id, ag_auto.id, 1, graceful_agent_degrade=False)
            await snapshot_run_skills(db, run_graceful.id, ag_auto.id, 1, graceful_agent_degrade=True)
            await snapshot_run_skills(db, run_pinned.id, ag_pinned.id, 1, graceful_agent_degrade=False)

            db_strict = list((await db.scalars(select(RunSkill).where(RunSkill.run_id == run_strict.id))).all())
            db_graceful = list((await db.scalars(select(RunSkill).where(RunSkill.run_id == run_graceful.id))).all())
            db_pinned = list((await db.scalars(select(RunSkill).where(RunSkill.run_id == run_pinned.id))).all())
            assert [(r.skill_id, r.skill_version) for r in db_strict] == [(sid, 2)]
            assert [(r.skill_id, r.skill_version) for r in db_graceful] == [(sid, 2)]
            assert [(r.skill_id, r.skill_version) for r in db_pinned] == [(sid, 1)]
            # 确认 RunSkill 表中持久化的是不可变精确整数
            assert type(db_strict[0].skill_version) is int and db_strict[0].skill_version == 2

            # 执行显式锁定升级
            upgraded_count = await upgrade_agent_skill_bindings(db, ag_pinned.id, actor_id=1)
            assert upgraded_count == 1
            pinned_row = await db.scalar(select(AgentSkill).where(AgentSkill.agent_id == ag_pinned.id, AgentSkill.is_deleted == 0))
            assert pinned_row is not None and pinned_row.skill_version == 2


@pytest.mark.anyio
async def test_skill_rbac_platform_scope_draft_isolation_and_adapter(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
):
    """模块 5（Skill 域）：RBAC 门控、dual 平台创建与跨租户包读取、未发布新版本对共享方完全不可见、两层授权与发布适配器。"""

    async def _seed(db):
        seed_model(db, model_id=1, provider_id=1, verified_capabilities=("text", "tools"), creator_id=1)
        await _strip_builder_role(db, user_id=4)

    async with v2_test_env(
        tmp_path,
        db_name="skill-module5.db",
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

        # 1. RBAC 门控：无 SKILL_CREATE 返回 403
        no_perm = await env.client.post(
            "/api/v2/skills",
            headers=h_member_only,
            files=[("files", ("x.zip", _make_skill_zip("no-perm-sk", "无权"), "application/zip"))],
        )
        assert no_perm.status_code == 403, no_perm.text

        # 2. scope="platform" 非平台管理员 403；平台管理员 201 且 tenant_id=None
        non_admin_plat = await env.client.post(
            "/api/v2/skills",
            headers=h_alice,
            data={"scope": "platform"},
            files=[("files", ("p.zip", _make_skill_zip("plat-denied", "越权"), "application/zip"))],
        )
        assert non_admin_plat.status_code == 403, non_admin_plat.text

        plat_imp = await env.client.post(
            "/api/v2/skills",
            headers=h_admin,
            data={"scope": "platform"},
            files=[
                (
                    "files",
                    (
                        "plat.zip",
                        _make_skill_zip("plat-skill", "平台技能 v1", extra_files={"references/v1.md": b"v1-body"}),
                        "application/zip",
                    ),
                )
            ],
        )
        assert plat_imp.status_code == 201, plat_imp.text
        plat_skill = plat_imp.json()["items"][0]
        psid = plat_skill["id"]
        assert plat_skill["owner_scope"] == AssetOwnerScope.PLATFORM.value
        assert plat_skill["publish_status"] == AssetPublishStatus.DRAFT.value
        assert plat_skill["published_version"] is None
        async with env.sessions() as db:
            row = await db.get(Skill, psid)
            assert row is not None and row.tenant_id is None

        # 3. 授予平台级授权但尚未发布 -> 非所有者仍不可见（404）
        with system_cross_tenant_scope("test_plat_skill_grant"):
            async with env.sessions.begin() as db:
                db.add(
                    ResourceGrant(
                        tenant_id=None,
                        resource_type=ResourceType.SKILL.value,
                        resource_id=psid,
                        grantee_type=GranteeType.TENANT.value,
                        grantee_id="1",
                        granted_by_user_id=1,
                        policy_payload={"max_approved_version": 99},
                    )
                )
        assert (await env.client.get(f"/api/v2/skills/{psid}", headers=h_alice)).status_code == 404

        # 4. 发布 v1 后，alice & bob 均可跨租户查看、读取文件与导出 ZIP
        with system_cross_tenant_scope("test_plat_skill_publish"):
            async with env.sessions.begin() as db:
                adapter = get_asset_publication_adapter(ResourceType.SKILL)
                assert adapter is not None
                ver, snap, sha = await adapter.capture_publish_snapshot(db, psid)
                await adapter.commit_publication(db, psid, target_version=ver, snapshot=snap, snapshot_sha256=sha)

        alice_v1 = await env.client.get(f"/api/v2/skills/{psid}", headers=h_alice)
        assert alice_v1.status_code == 200, alice_v1.text
        assert alice_v1.json()["current_version"] == 1
        assert alice_v1.json()["published_version"] == 1
        alice_file = await env.client.get(
            f"/api/v2/skills/{psid}/versions/current/files?path=references/v1.md",
            headers=h_alice,
        )
        assert alice_file.status_code == 200 and alice_file.content == b"v1-body"
        alice_zip = await env.client.get(f"/api/v2/skills/{psid}/versions/1/archive", headers=h_alice)
        assert alice_zip.status_code == 200 and alice_zip.headers["content-type"] == "application/zip"
        assert (await env.client.get(f"/api/v2/skills/{psid}", headers=h_bob)).status_code == 200

        # 5. 所有者上传未发布的草稿 v2（尽管平台授权 max_approved_version=99）：
        #    - 所有者看到 current_version=2, has_unpublished_changes=True
        #    - 共享方（alice）只能看到 v1，v2 在详情、版本列表、文件读取、导出与 Run 快照中完全不可见！
        pub_v2 = await env.client.post(
            f"/api/v2/skills/{psid}/versions",
            headers=h_admin,
            files={
                "file": (
                    "plat-v2.zip",
                    _make_skill_zip("plat-skill", "平台技能 v2 草稿", extra_files={"references/v2.md": b"secret-v2"}),
                    "application/zip",
                )
            },
        )
        assert pub_v2.status_code == 201, pub_v2.text
        assert pub_v2.json()["current_version"] == 2
        assert pub_v2.json()["has_unpublished_changes"] is True

        alice_after = await env.client.get(f"/api/v2/skills/{psid}", headers=h_alice)
        assert alice_after.status_code == 200
        assert alice_after.json()["current_version"] == 1
        assert alice_after.json()["description"] == "平台技能 v1"

        alice_versions = await env.client.get(f"/api/v2/skills/{psid}/versions", headers=h_alice)
        assert alice_versions.status_code == 200
        assert [v["version"] for v in alice_versions.json()["items"]] == [1]

        assert (await env.client.get(f"/api/v2/skills/{psid}/versions/2/files?path=references/v2.md", headers=h_alice)).status_code == 404
        assert (await env.client.get(f"/api/v2/skills/{psid}/versions/2/archive", headers=h_alice)).status_code == 404

        # 共享方 Agent 自动跟随绑定在 Run 中也只能固化 published_version=1
        async with env.sessions.begin() as db:
            alice_agent = AgentConfig(id=201, tenant_id=1, owner_id=2, name="Alice员工", default_model_id=1, is_deleted=0, status=1)
            db.add(alice_agent)
            await db.flush()
            await replace_agent_skills(db, alice_agent.id, [(psid, 1)], tenant_id=1)
            run = AgentRun(id="run-alice-plat-sk", owner_id=2, agent_id=alice_agent.id, model_id=1, thread_id="ta", state=RunState.RUNNING)
            db.add(run)
            await db.flush()
            await snapshot_run_skills(db, run.id, alice_agent.id, 2)
            persisted = list((await db.scalars(select(RunSkill).where(RunSkill.run_id == run.id))).all())
            assert [(s.skill_id, s.skill_version) for s in persisted] == [(psid, 1)]

        # 6. 添加租户层收窄授权（仅授权给 alice）：alice 仍可见，bob 立即 404
        async with env.sessions.begin() as db:
            db.add(
                ResourceGrant(
                    tenant_id=1,
                    resource_type=ResourceType.SKILL.value,
                    resource_id=psid,
                    grantee_type=GranteeType.USER.value,
                    grantee_id="2",
                    granted_by_user_id=1,
                    policy_payload={"max_approved_version": 1},
                )
            )
        assert (await env.client.get(f"/api/v2/skills/{psid}", headers=h_alice)).status_code == 200
        assert (await env.client.get(f"/api/v2/skills/{psid}", headers=h_bob)).status_code == 404

        # 7. clear_publication 后 alice 立即不可见
        with system_cross_tenant_scope("test_plat_skill_clear"):
            async with env.sessions.begin() as db:
                adapter = get_asset_publication_adapter(ResourceType.SKILL)
                assert adapter is not None
                await adapter.clear_publication(db, psid)
        assert (await env.client.get(f"/api/v2/skills/{psid}", headers=h_alice)).status_code == 404


@pytest.mark.anyio
async def test_sync_platform_skill_package_and_default_agent_binding(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
):
    """校验平台内置技能同步（幂等创建/无变更跳过/升级发版）、全员可见授权与个人默认主控自动绑定。"""
    officecli_dir = Path(__file__).resolve().parents[2] / "sandbox" / "skills" / "officecli"
    raw_v1 = pack_skill_dir_zip(officecli_dir)
    parsed_v1 = parse_skill_zip(raw_v1)
    assert parsed_v1.warnings == ()
    assert parsed_v1.frontmatter.name == "officecli"

    async def _seed(db):
        seed_model(db, model_id=1, provider_id=1, verified_capabilities=("text", "tools"), creator_id=1)

    async with v2_test_env(
        tmp_path,
        db_name="platform-skill-sync.db",
        users=(
            TestUserSpec(id=1, username="padmin", role=UserRole.ADMIN),
            TestUserSpec(id=2, username="alice", role=UserRole.USER),
            TestUserSpec(id=3, username="bob", role=UserRole.USER),
        ),
        seed=_seed,
        monkeypatch=monkeypatch,
        sandbox_storage=True,
    ) as env:
        # 先创建 alice 的存量 Leader Agent（此时平台技能尚未同步）
        async with env.sessions.begin() as db:
            alice_leader = await ensure_user_default_agent(db, 2)
            admin_user = await db.get(Admin, 1)
            assert admin_user is not None
            admin_actor = await build_actor_context(db, admin_user, 1, "ops-sync-test")

        # 首次同步：创建并发布 v1
        async with env.sessions() as db:
            sid, name, state = await sync_platform_skill_package(db, raw_zip=raw_v1, actor=admin_actor)
            assert name == "officecli" and state == "created"
            skill = await db.get(Skill, sid)
            assert skill is not None and skill.tenant_id is None and skill.published_version == 1

        # 普通用户 alice 立即可见
        alice_view = await env.client.get(f"/api/v2/skills/{sid}", headers=env.auth("alice"))
        assert alice_view.status_code == 200, alice_view.text
        assert alice_view.json()["published_version"] == 1

        # 再次同步相同内容：幂等跳过
        async with env.sessions() as db:
            sid_again, _, state_again = await sync_platform_skill_package(db, raw_zip=raw_v1, actor=admin_actor)
            assert sid_again == sid and state_again == "unchanged"
            skill = await db.get(Skill, sid)
            assert skill is not None and skill.current_version == 1

        # 存量 Leader Agent 补绑 + 新建 bob Leader Agent 自动绑定（均为 skill_version=None）
        async with env.sessions.begin() as db:
            bound_count = await bind_skill_to_system_default_agents(db, sid)
            assert bound_count == 1
            bob_leader = await ensure_user_default_agent(db, 3)
            bindings = await batch_agent_skill_bindings(db, [alice_leader.id, bob_leader.id])
            assert bindings[alice_leader.id] == [(sid, None)]
            assert bindings[bob_leader.id] == [(sid, None)]

        # 同步新版 v2：自动升级发布，Leader Agent 自动跟随并固化 v2
        raw_v2 = _make_skill_zip("officecli", "OfficeCLI v2 升级测试")
        async with env.sessions() as db:
            sid_v2, _, state_v2 = await sync_platform_skill_package(db, raw_zip=raw_v2, actor=admin_actor)
            assert sid_v2 == sid and state_v2 == "updated"
            skill = await db.get(Skill, sid)
            assert skill is not None and skill.current_version == 2 and skill.published_version == 2

        async with env.sessions.begin() as db:
            run = AgentRun(id="run-leader-officecli-v2", owner_id=2, agent_id=alice_leader.id, model_id=1, thread_id="t-off", state=RunState.RUNNING)
            db.add(run)
            await db.flush()
            await snapshot_run_skills(db, run.id, alice_leader.id, 2)
            rows = list((await db.scalars(select(RunSkill).where(RunSkill.run_id == run.id))).all())
            assert [(r.skill_id, r.skill_version) for r in rows] == [(sid, 2)]
