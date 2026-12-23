# -*- coding: utf-8 -*-
"""P1-01、P1-12 与 P1-10 生产入口验收测试：隔离子工作区零污染提交、多级隔离任务树与 present_files 能力配额强制。"""

from __future__ import annotations

import asyncio
from decimal import Decimal
import json
from pathlib import Path
from typing import Any

from pydantic_ai.messages import ToolCallPart
import pytest
from sqlalchemy.ext.asyncio import async_sessionmaker

from app.core.enums.agent import AgentWorkspaceMode
from app.core.enums.model import ModelCapability
from app.core.enums.run import RunState
from app.core.enums.tool import BuiltinCapability, CapabilityOperation, CapabilityResource
from app.core.settings import AppSettings, ArtifactStorageSettings, CodeSandboxSettings
from app.core.tenant import tenant_scope
from app.models.agent import AgentConfig
from app.models.auth import Admin
from app.models.provider import ModelCatalog, ProviderConnection
from app.models.run import AgentRun
from app.models.session import AgentSession
from app.models.tenant import Tenant, TenantMember
from app.services.auth.authorization import resolve_run_policy_facts
from app.services.harness.state import HarnessState
from app.services.runtime.attempts import AttemptRef, attempt_from_run, claim_run
from app.services.runtime.finalization import complete_run, fail_run
from app.services.runtime.lifecycle import acknowledge_cancel, create_run, request_cancel
from app.services.runtime.steps import save_step_snapshot
from app.services.sandbox.backends.bwrap import LocalBwrapBackend
from app.services.sandbox.lifecycle import (
    SandboxSessionManager,
    resolve_sandbox_scope_chain_from_db,
)
from app.services.sandbox.workspace import (
    SandboxWorkspaceBackend,
    SandboxWorkspaceCapability,
    isolated_subagent_output_path,
    wrap_run_workspace,
)
from app.services.tools.bindings import active_tool_context, make_worker_tool_resolver
from app.services.tools.builtin.workspace import (
    WorkspaceToolSource,
    commit_completed_isolated_workspace_outputs,
    publish_workspace_output_deliverables,
)
from app.services.tools.invocation import run_governed_tool_call
from tests.support.v2 import create_test_sqlite_engine


def _make_settings(tmp_path: Path, *, max_file_bytes: int = 10 * 1024 * 1024) -> tuple[AppSettings, Path]:
    ws_root = tmp_path / "workspaces"
    ws_root.mkdir(parents=True, exist_ok=True)
    settings = AppSettings(
        artifact=ArtifactStorageSettings(
            generated_max_bytes=max_file_bytes,
        ),
        code_sandbox=CodeSandboxSettings(
            backend="bwrap",
            storage_dir=str(tmp_path / "bwrap-store"),
            enable_network_deny_policy=False,
        ),
    )
    return settings, ws_root


async def _seed_base_entities(
    sessions: async_sessionmaker[Any],
    *,
    quota_policy: dict[str, Any] | None = None,
    governance_policy: dict[str, Any] | None = None,
) -> None:
    async with sessions.begin() as db:
        db.add(
            Tenant(
                id=1,
                slug="default",
                name="Default",
                quota_policy=dict(quota_policy or {}),
                governance_policy=dict(governance_policy or {}),
            )
        )
        db.add(Admin(id=1, username="tester", password="x", role="admin"))
        db.add(TenantMember(tenant_id=1, user_id=1))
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
        db.add(AgentConfig(id=1, owner_id=1, name="agent", default_model_id=1))
        db.add(AgentSession(id="s-p1", owner_id=1, agent_id=1, thread_id="t-root", title="p1"))


async def _seed_claimed_run(
    sessions: async_sessionmaker[Any],
    *,
    session_id: str = "s-p1",
    thread_id: str | None = None,
    parent_run_id: str | None = None,
    workspace_mode: str = AgentWorkspaceMode.SHARED.value,
) -> AgentRun:
    async with sessions.begin() as db:
        run = await create_run(
            db,
            1,
            input_text="task",
            agent_id=1,
            model_id=1,
            session_id=session_id,
            thread_id=thread_id,
            parent_run_id=parent_run_id,
            workspace_mode=workspace_mode,
            agent_config_version=1,
            agent_system_prompt="",
            agent_temperature=Decimal("1"),
            agent_max_output_tokens=None,
            agent_builtin_capabilities=[BuiltinCapability.CODE_EXECUTION.value],
        )
        return await claim_run(db, run.id)


@pytest.mark.slow
@pytest.mark.anyio
async def test_p1_01_staging_never_pollutes_parent_and_only_completed_declared_outputs_commit(tmp_path: Path) -> None:
    """P1-01 生产入口验证：
    1) publish_ready=False 暂存阶段 + 取消（0 交付物）对父目录零污染（shared.md 保持 original、无 scratch.tmp）；
    2) 产出 /workspace/output/report.md 与冲突文件，同时改写 shared.md 与新建 scratch.tmp，经 complete_run +
       commit_completed_isolated_workspace_outputs 仅受控输出合入父目录，父目录 shared.md 仍为 original 且无 scratch.tmp；
    3) 失权 Attempt、错误检查点、RUNNING 态直接调 publish_ready=True 均对父目录零污染。
    """
    engine = create_test_sqlite_engine(tmp_path / "p1-01.db")
    sessions = async_sessionmaker(engine, expire_on_commit=False)
    settings, _ws_root = _make_settings(tmp_path)
    backend = LocalBwrapBackend(settings.code_sandbox, allow_unsafe_fallback=True)
    backend._bwrap_mode = "none"
    manager = SandboxSessionManager(backend=backend, settings=settings, owns_backend=False)

    try:
        with tenant_scope(1):
            await _seed_base_entities(sessions)
            parent = await _seed_claimed_run(sessions, thread_id="t-root", workspace_mode=AgentWorkspaceMode.SHARED.value)
            parent_be = SandboxWorkspaceBackend(manager=manager, sessions=sessions, run=parent, settings=settings)
            parent_ws = wrap_run_workspace(parent_be)
            await parent_ws.write_bytes("/workspace/shared.md", b"original")
            await parent_be.commit()

            # --- 场景 ①：0 交付物 + 改写 shared.md + scratch.tmp -> publish_ready=False 暂存 -> 取消 ---
            child_cancel = await _seed_claimed_run(
                sessions,
                parent_run_id=parent.id,
                workspace_mode=AgentWorkspaceMode.ISOLATED.value,
            )
            cancel_be = SandboxWorkspaceBackend(manager=manager, sessions=sessions, run=child_cancel, settings=settings)
            cancel_ws = wrap_run_workspace(cancel_be)
            cancel_cap = SandboxWorkspaceCapability(cancel_ws, backend=cancel_be)
            assert await cancel_ws.read_bytes("/workspace/shared.md") == b"original"
            await cancel_ws.write_bytes("/workspace/shared.md", b"child")
            await cancel_ws.write_bytes("/workspace/scratch.tmp", b"noise")

            staged_empty = await publish_workspace_output_deliverables(
                sessions,
                child_cancel,
                child_cancel.lease_token or "",
                [cancel_cap],
                settings=settings,
                publish_ready=False,
                replace_pending=True,
            )
            assert staged_empty == []
            # 取消子任务
            async with sessions.begin() as db:
                await request_cancel(db, child_cancel.id, 1)
                await acknowledge_cancel(db, child_cancel.id, attempt_from_run(child_cancel))

            # 父目录完全未受污染
            assert await parent_ws.read_bytes("/workspace/shared.md") == b"original"
            assert not await parent_ws.exists("/workspace/scratch.tmp")

            # --- 场景 ②：产出 /workspace/output/report.md + 冲突文件 + 改写 shared.md + scratch.tmp ---
            await parent_ws.write_bytes("/workspace/output/existing.md", b"parent-v0")
            await parent_be.commit()
            child_ok = await _seed_claimed_run(
                sessions,
                parent_run_id=parent.id,
                workspace_mode=AgentWorkspaceMode.ISOLATED.value,
            )
            ok_be = SandboxWorkspaceBackend(manager=manager, sessions=sessions, run=child_ok, settings=settings)
            ok_ws = wrap_run_workspace(ok_be)
            ok_cap = SandboxWorkspaceCapability(ok_ws, backend=ok_be)
            assert await ok_ws.read_bytes("/workspace/shared.md") == b"original"
            await ok_ws.write_bytes("/workspace/shared.md", b"child")
            await ok_ws.write_bytes("/workspace/scratch.tmp", b"noise")
            child_ok.output_files = ["chapters/chapter.md", "output/report.md"]
            await ok_ws.write_bytes("/workspace/chapters/chapter.md", b"child-chapter")
            await ok_ws.write_bytes("/workspace/output/report.md", b"child-report")
            await ok_ws.write_bytes("/workspace/output/existing.md", b"child-existing")
            # 在实际合并目标制造同名冲突，同时保护父目录下的同名原件。
            existing = isolated_subagent_output_path(child_ok.id, "output/existing.md")
            report = isolated_subagent_output_path(child_ok.id, "output/report.md")
            await parent_ws.write_bytes(f"/workspace/{existing}", b"previous-child")
            await parent_ws.write_bytes("/workspace/output/existing.md", b"parent-v1")

            # 暂存阶段（publish_ready=False，子任务仍为 RUNNING）：严禁触碰父目录
            staged = await publish_workspace_output_deliverables(
                sessions,
                child_ok,
                child_ok.lease_token or "",
                [ok_cap],
                settings=settings,
                publish_ready=False,
                replace_pending=True,
            )
            staged_paths = sorted(str(item["source_path"]) for item in staged)
            assert staged_paths == ["chapters/chapter.md", "output/existing.md", "output/report.md"]
            assert not await parent_ws.exists("/workspace/output/report.md")
            assert await parent_ws.read_bytes("/workspace/shared.md") == b"original"
            assert not await parent_ws.exists("/workspace/scratch.tmp")

            # 直接在 RUNNING 态调用 publish_ready=True 也绝不可向父目录提交
            child_running_direct = await _seed_claimed_run(
                sessions,
                parent_run_id=parent.id,
                workspace_mode=AgentWorkspaceMode.ISOLATED.value,
            )
            rd_be = SandboxWorkspaceBackend(manager=manager, sessions=sessions, run=child_running_direct, settings=settings)
            rd_ws = wrap_run_workspace(rd_be)
            rd_cap = SandboxWorkspaceCapability(rd_ws, backend=rd_be)
            await rd_ws.write_bytes("/workspace/output/direct_running.md", b"still-running")
            direct_running = await publish_workspace_output_deliverables(
                sessions,
                child_running_direct,
                child_running_direct.lease_token or "",
                [rd_cap],
                settings=settings,
                publish_ready=True,
            )
            assert any(item["source_path"] == "output/direct_running.md" for item in direct_running)
            assert not await parent_ws.exists("/workspace/output/direct_running.md")
            assert await parent_ws.read_bytes("/workspace/shared.md") == b"original"

            # 经生产终态入口 complete_run 原子提交 COMPLETED 与检查点
            ok_attempt = attempt_from_run(child_ok)
            async with sessions.begin() as db:
                snap = await save_step_snapshot(
                    db,
                    thread_id=child_ok.thread_id,
                    run_id=child_ok.id,
                    owner_id=1,
                    node_name="completed",
                    step_index=1,
                    state=HarnessState(),
                    lease_token=ok_attempt.token,
                    tenant_id=1,
                )
                row = await db.get(AgentRun, child_ok.id)
                assert row is not None
                row.checkpoint_id = snap.id
                await db.flush()
                completed = await complete_run(
                    db,
                    child_ok.id,
                    ok_attempt,
                    checkpoint_id=snap.id,
                    final_text="done",
                    artifact_settings=settings.artifact,
                )
                assert completed.state == RunState.COMPLETED
                cp_id = snap.id

            # 错误检查点与失权 Attempt 均拒绝提交、对父工作区零污染
            wrong_cp = await commit_completed_isolated_workspace_outputs(
                sessions,
                child_ok.id,
                expected_checkpoint_id="wrong-checkpoint-id",
                declared_output_paths=staged_paths,
                workspace_or_caps=[ok_cap],
                attempt=ok_attempt,
                settings=settings,
            )
            assert wrong_cp is not None and wrong_cp.committed is False
            assert not await parent_ws.exists("/workspace/output/report.md")

            stale_attempt = AttemptRef(
                tenant_id=ok_attempt.tenant_id,
                run_id=ok_attempt.run_id,
                worker_id=ok_attempt.worker_id,
                epoch=ok_attempt.epoch + 99,
                token="stale-token",
            )
            wrong_attempt = await commit_completed_isolated_workspace_outputs(
                sessions,
                child_ok.id,
                expected_checkpoint_id=cp_id,
                declared_output_paths=staged_paths,
                workspace_or_caps=[ok_cap],
                attempt=stale_attempt,
                settings=settings,
            )
            assert wrong_attempt is not None and wrong_attempt.committed is False
            assert not await parent_ws.exists("/workspace/output/report.md")

            # 正确检查点 + 有效 Attempt 终态合并：仅受控输出入父目录，冲突保父原文件，shared.md 仍为 original，无 scratch.tmp
            committed = await commit_completed_isolated_workspace_outputs(
                sessions,
                child_ok.id,
                expected_checkpoint_id=cp_id,
                declared_output_paths=staged_paths,
                workspace_or_caps=[ok_cap],
                attempt=ok_attempt,
                settings=settings,
            )
            assert committed is not None and committed.committed is True
            assert len(committed.conflict_paths) == 1
            assert committed.conflict_paths[0][0] == existing
            chapter = isolated_subagent_output_path(child_ok.id, "chapters/chapter.md")
            assert set(committed.committed_paths) == {chapter, report, committed.conflict_paths[0][1]}
            assert await parent_ws.read_bytes(f"/workspace/{chapter}") == b"child-chapter"
            assert await parent_ws.read_bytes(f"/workspace/{report}") == b"child-report"
            assert await parent_ws.read_bytes(f"/workspace/{existing}") == b"previous-child"
            assert not await parent_ws.exists("/workspace/output/report.md")
            assert await parent_ws.read_bytes("/workspace/output/existing.md") == b"parent-v1"
            assert await parent_ws.read_bytes(f"/workspace/{committed.conflict_paths[0][1]}") == b"child-existing"
            assert await parent_ws.read_bytes("/workspace/shared.md") == b"original"
            assert not await parent_ws.exists("/workspace/scratch.tmp")
    finally:
        await manager.aclose()
        await engine.dispose()


@pytest.mark.slow
@pytest.mark.anyio
async def test_p1_12_multilevel_isolated_tree_forks_and_commits_to_direct_parent_only(tmp_path: Path) -> None:
    """P1-12 验收：根 -> 隔离子任务 -> 隔离孙任务共用同一 session_id 时，孙任务从中间父分叉并仅回写中间父；
    当中间父任务失败或取消时，根工作区不受任何未提交输出污染。
    """
    engine = create_test_sqlite_engine(tmp_path / "p1-12.db")
    sessions = async_sessionmaker(engine, expire_on_commit=False)
    settings, _ws_root = _make_settings(tmp_path)
    backend = LocalBwrapBackend(settings.code_sandbox, allow_unsafe_fallback=True)
    backend._bwrap_mode = "none"
    manager = SandboxSessionManager(backend=backend, settings=settings, owns_backend=False)

    try:
        with tenant_scope(1):
            await _seed_base_entities(sessions)
            root = await _seed_claimed_run(sessions, thread_id="t-root", workspace_mode=AgentWorkspaceMode.SHARED.value)
            root_be = SandboxWorkspaceBackend(manager=manager, sessions=sessions, run=root, settings=settings)
            root_ws = wrap_run_workspace(root_be)
            await root_ws.write_bytes("/workspace/root_base.md", b"root-v0")
            await root_be.commit()

            # 一级隔离子任务（将失败/取消）
            mid_child = await _seed_claimed_run(
                sessions,
                session_id="s-p1",
                parent_run_id=root.id,
                workspace_mode=AgentWorkspaceMode.ISOLATED.value,
            )
            mid_be = SandboxWorkspaceBackend(manager=manager, sessions=sessions, run=mid_child, settings=settings)
            mid_ws = wrap_run_workspace(mid_be)
            assert await mid_ws.read_bytes("/workspace/root_base.md") == b"root-v0"
            await mid_ws.write_bytes("/workspace/mid_context.md", b"from-mid-parent")

            # 二级隔离孙任务（共用同一 session_id="s-p1"）
            grandchild = await _seed_claimed_run(
                sessions,
                session_id="s-p1",
                parent_run_id=mid_child.id,
                workspace_mode=AgentWorkspaceMode.ISOLATED.value,
            )
            async with sessions() as db:
                root_scope = (await resolve_sandbox_scope_chain_from_db(db, root))[-1]
                mid_scope = (await resolve_sandbox_scope_chain_from_db(db, mid_child))[-1]
                gc_scope = (await resolve_sandbox_scope_chain_from_db(db, grandchild))[-1]
            assert gc_scope.parent_scope_key == mid_scope.scope_key
            assert gc_scope.parent_scope_key != root_scope.scope_key

            gc_be = SandboxWorkspaceBackend(manager=manager, sessions=sessions, run=grandchild, settings=settings)
            gc_ws = wrap_run_workspace(gc_be)
            gc_cap = SandboxWorkspaceCapability(gc_ws, backend=gc_be)
            # 孙任务必须看到中间父的隔离上下文（证明从直接父分叉而非根分叉）
            assert await gc_ws.read_bytes("/workspace/root_base.md") == b"root-v0"
            assert await gc_ws.read_bytes("/workspace/mid_context.md") == b"from-mid-parent"
            await gc_ws.write_bytes("/workspace/output/gc_deliverable.md", b"grandchild-result")

            # 按生产收尾顺序先以 publish_ready=False 暂存不可变交付物，再经 complete_run 原子晋升 READY
            staged_gc = await publish_workspace_output_deliverables(
                sessions,
                grandchild,
                grandchild.lease_token or "",
                [gc_cap],
                settings=settings,
                publish_ready=False,
                replace_pending=True,
            )
            assert [item["source_path"] for item in staged_gc] == ["output/gc_deliverable.md"]

            # 孙任务成功完成并提交输出 -> 仅写入中间父工作区，绝不穿透到根工作区
            gc_attempt = attempt_from_run(grandchild)
            async with sessions.begin() as db:
                gc_snap = await save_step_snapshot(
                    db,
                    thread_id=grandchild.thread_id,
                    run_id=grandchild.id,
                    owner_id=1,
                    node_name="completed",
                    step_index=1,
                    state=HarnessState(),
                    lease_token=gc_attempt.token,
                    tenant_id=1,
                )
                gc_row = await db.get(AgentRun, grandchild.id)
                assert gc_row is not None
                gc_row.checkpoint_id = gc_snap.id
                await db.flush()
                await complete_run(
                    db,
                    grandchild.id,
                    gc_attempt,
                    checkpoint_id=gc_snap.id,
                    final_text="gc done",
                    artifact_settings=settings.artifact,
                )

            gc_commit = await commit_completed_isolated_workspace_outputs(
                sessions,
                grandchild.id,
                expected_checkpoint_id=gc_snap.id,
                declared_output_paths=["output/gc_deliverable.md"],
                workspace_or_caps=[gc_cap],
                attempt=gc_attempt,
                settings=settings,
            )
            assert gc_commit is not None and gc_commit.committed is True
            target = isolated_subagent_output_path(grandchild.id, "output/gc_deliverable.md")
            assert await mid_ws.read_bytes(f"/workspace/{target}") == b"grandchild-result"
            assert not await root_ws.exists(f"/workspace/{target}")
            assert not await root_ws.exists("/workspace/output/gc_deliverable.md")
            assert not await root_ws.exists("/workspace/mid_context.md")

            # 中间父任务失败 -> 根工作区绝对零污染
            mid_attempt = attempt_from_run(mid_child)
            async with sessions.begin() as db:
                await fail_run(db, mid_child.id, mid_attempt, "runtime_error")
            mid_after_fail = await commit_completed_isolated_workspace_outputs(
                sessions,
                mid_child.id,
                declared_output_paths=["output/gc_deliverable.md"],
                workspace_or_caps=[SandboxWorkspaceCapability(mid_ws, backend=mid_be)],
                attempt=mid_attempt,
                settings=settings,
            )
            assert mid_after_fail is not None and mid_after_fail.committed is False
            assert await root_ws.read_bytes("/workspace/root_base.md") == b"root-v0"
            assert not await root_ws.exists("/workspace/output/gc_deliverable.md")
            assert not await root_ws.exists("/workspace/mid_context.md")
    finally:
        await manager.aclose()
        await engine.dispose()


@pytest.mark.slow
@pytest.mark.anyio
async def test_p1_10_present_files_receives_artifact_publish_capability_and_enforces_narrowed_quota(
    tmp_path: Path,
) -> None:
    """P1-10 验收：经真实 WorkspaceToolSource + make_worker_tool_resolver + run_governed_tool_call，
    present_files 收到的 AuthorizedInvocation 能力为 ARTIFACT:PUBLISH，且租户收窄后的配额上限拒绝超额发布。
    """
    engine = create_test_sqlite_engine(tmp_path / "p1-10.db")
    sessions = async_sessionmaker(engine, expire_on_commit=False)
    settings, _ws_root = _make_settings(tmp_path, max_file_bytes=10 * 1024 * 1024)
    backend = LocalBwrapBackend(settings.code_sandbox, allow_unsafe_fallback=True)
    backend._bwrap_mode = "none"
    manager = SandboxSessionManager(backend=backend, settings=settings, owns_backend=False)

    try:
        with tenant_scope(1):
            await _seed_base_entities(
                sessions,
                quota_policy={
                    "artifact_max_file_bytes": 32,
                    "artifact_max_total_bytes": 48,
                },
            )
            run = await _seed_claimed_run(sessions, thread_id="t-root", workspace_mode=AgentWorkspaceMode.SHARED.value)

            # 1) 真实生产 WorkspaceToolSource + make_worker_tool_resolver 装配
            resolver = make_worker_tool_resolver(
                sessions,
                sources=(WorkspaceToolSource(),),
                sandbox_manager=manager,
                settings=settings,
            )
            async with sessions() as db:
                resolved = await resolver(db, run)
                facts = await resolve_run_policy_facts(db, run, settings=settings)

            assert facts.artifact_max_file_bytes == 32
            assert facts.artifact_max_total_bytes == 48
            spec = resolved.tool_specs["present_files"]
            assert spec.decision.is_allowed
            assert len(spec.decision.effective_capabilities) == 1
            eff_cap = spec.decision.effective_capabilities[0]
            assert eff_cap.resource == CapabilityResource.ARTIFACT
            assert eff_cap.operation == CapabilityOperation.PUBLISH
            assert eff_cap.constraint_map()["max_file_bytes"] == 32
            assert eff_cap.constraint_map()["max_total_bytes"] == 48

            # 2) 在工作区写入小文件（20B）、超大单文件（64B）、第二份会触及总额上限的文件（30B）
            be = SandboxWorkspaceBackend(manager=manager, sessions=sessions, run=run, settings=settings)
            ws = wrap_run_workspace(be)
            await ws.write_bytes("/workspace/small.txt", b"a" * 20)
            await ws.write_bytes("/workspace/oversized.txt", b"b" * 64)
            await ws.write_bytes("/workspace/second.txt", b"c" * 30)

            present_tool = next(t for t in resolved.tools if t.name == "present_files")
            captured_invocations: list[Any] = []
            orig_handler = present_tool.function
            sem = asyncio.Semaphore(2)

            async def _invoke_present(call_id: str, paths: list[str]) -> Any:
                async def _handler(args_dict: dict[str, Any]) -> Any:
                    from pydantic_ai.models.test import TestModel
                    from pydantic_ai.tools import RunContext
                    from pydantic_ai.usage import RunUsage

                    bound_ctx = active_tool_context()
                    assert bound_ctx is not None
                    captured_invocations.append(bound_ctx.runtime.authorized_invocation)
                    rc: Any = RunContext(deps=bound_ctx, model=TestModel(), usage=RunUsage())
                    return await orig_handler(rc, **args_dict)

                return await run_governed_tool_call(
                    sessions=sessions,
                    run_id=run.id,
                    owner_id=1,
                    lease_token=run.lease_token or "",
                    settings=settings,
                    call=ToolCallPart(tool_name="present_files", args={"paths": paths}, tool_call_id=call_id),
                    args={"paths": paths},
                    handler=_handler,
                    spec=spec,
                    active_skill_allowed=None,
                    managed_tool_names=frozenset(resolved.tool_specs.keys()),
                    session_allowed_names=frozenset(),
                    approved_call_ids=set(),
                    tool_call_semaphore=sem,
                    tool_timeout_seconds=30,
                    batch_size=1,
                    action_batch_size=1,
                    control_plane=False,
                )

            # 2a) 超出单文件能力配额（64B > 32B）-> 拒绝发布
            from pydantic_ai.exceptions import ToolFailed

            with pytest.raises(ToolFailed, match="文件超出上限 32 B"):
                await _invoke_present("call-over-single", ["/workspace/oversized.txt"])
            assert len(captured_invocations) == 1
            inv = captured_invocations[0]
            assert inv is not None
            assert inv.capability.resource == CapabilityResource.ARTIFACT
            assert inv.capability.operation == CapabilityOperation.PUBLISH
            assert inv.capability.constraint_map()["max_file_bytes"] == 32
            assert inv.capability.constraint_map()["max_total_bytes"] == 48

            # 2b) 20B 文件在配额内 -> 发布成功
            ok_raw = await _invoke_present("call-ok-small", ["/workspace/small.txt"])
            ok_data = json.loads(str(ok_raw))
            assert len(ok_data["published"]) == 1
            assert ok_data["published"][0]["byte_size"] == 20

            # 2c) 再发 30B（累计 50B > 48B max_total_bytes）-> 拒绝发布
            with pytest.raises(ToolFailed, match="总大小超过配额上限.*48 B"):
                await _invoke_present("call-over-total", ["/workspace/second.txt"])
    finally:
        await manager.aclose()
        await engine.dispose()
