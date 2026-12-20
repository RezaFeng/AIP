# -*- coding: utf-8 -*-
"""Skill 原生能力源：将本轮挂载的只读技能包委托给 pydantic_ai_harness.Skills。"""

import asyncio
from collections.abc import Mapping, Sequence
from pathlib import Path, PurePosixPath
import posixpath
from typing import Any

from pydantic_ai.capabilities import AbstractCapability
from pydantic_ai.workspaces import (
    AuthorityWorkspace,
    FileEntry,
    SupportsFilesystem,
    SupportsRealpath,
    Workspace,
    WorkspaceBackend,
    WorkspaceReadOnlyError,
)
from pydantic_ai_harness import Skills
from pydantic_ai_harness.artifact_scanning import ArtifactScanner
from sqlalchemy.ext.asyncio import AsyncSession

from app.core.enums.run import RunCallKind
from app.core.enums.tool import RecoveryPolicy, ToolActionDomain, ToolEffect
from app.models.run import AgentRun
from app.services.sandbox.lifecycle import (
    register_referenced_skill_hash_loader,
    register_sandbox_skill_mount_loader,
)
from app.services.sandbox.workspace import register_skill_authority_loader
from app.services.skills.registry import register_skill_governance_plugins
from app.services.skills.bindings import (
    list_run_mounted_skill_ids,
    load_referenced_skill_package_hashes,
    load_run_mounted_skill_authorities,
    load_run_mounted_skill_dirs,
    load_sandbox_skill_mounts,
)
from app.services.auth.authorization import ToolDefinition
from app.services.tools.bindings import (
    ToolCatalogEntry,
    ToolSourceContext,
    ToolSpec,
    build_tool_spec,
    register_tool_source,
    supports_tools,
)

_LOAD_CAPABILITY_ENTRY = ToolCatalogEntry(
    model_name="load_capability",
    display_name="加载技能说明",
    description="按需加载已挂载技能的 SKILL.md 完整操作指南与目录定位",
    tier="system",
    prompt_group="progressive_loading",
)
_READ_SKILL_FILE_ENTRY = ToolCatalogEntry(
    model_name="read_skill_file",
    display_name="读取技能参考文件",
    description="读取已加载技能目录内的只读文本参考文件（如 references/guide.md）",
    tier="system",
    prompt_group="progressive_loading",
)
# 编译一次并跨运行复用；对所有挂载 Skill 的 SKILL.md 与 read_skill_file 输出执行注入/角色覆写/凭据外泄/隐藏注释/不可见字符扫描。
_SKILL_ARTIFACT_SCANNER = ArtifactScanner()


class _MountedSkillPackagesBackend(WorkspaceBackend, SupportsFilesystem, SupportsRealpath):
    """无沙箱运行时供 pydantic_ai_harness.Skills 只读读取已水合本地技能包目录的轻量后端。"""

    def __init__(self, skill_dirs: Mapping[str, Path]) -> None:
        self._roots: dict[str, Path] = {name: path.resolve() for name, path in sorted(skill_dirs.items())}

    def _resolve_target(self, raw_path: str) -> tuple[str | None, Path | None, str]:
        norm = posixpath.normpath("/" + (raw_path or "/").lstrip("/"))
        if norm == "/":
            return None, None, "/"
        parts = PurePosixPath(norm).parts[1:]
        skill_name = parts[0]
        base = self._roots.get(skill_name)
        if base is None:
            raise FileNotFoundError(raw_path)
        if len(parts) == 1:
            return skill_name, base, f"/{skill_name}"
        candidate = (base / Path(*parts[1:])).resolve()
        if not candidate.is_relative_to(base):
            raise PermissionError(f"路径越出技能目录边界：{raw_path}")
        return skill_name, candidate, norm

    async def working_dir(self) -> str:
        return "/"

    async def realpath(self, path: str) -> str:
        return posixpath.normpath("/" + (path or "/").lstrip("/"))

    async def exists(self, path: str) -> bool:
        try:
            _, target, _ = self._resolve_target(path)
        except (FileNotFoundError, PermissionError):
            return False
        if target is None:
            return True
        return await asyncio.to_thread(target.exists)

    async def stat(self, path: str) -> FileEntry:
        skill_name, target, norm = self._resolve_target(path)
        if target is None:
            return FileEntry(name="/", path="/", is_dir=True, size=None)
        st = await asyncio.to_thread(target.stat)
        is_dir = await asyncio.to_thread(target.is_dir)
        return FileEntry(
            name=(skill_name or target.name) if norm == f"/{skill_name}" else target.name,
            path=norm,
            is_dir=is_dir,
            size=None if is_dir else st.st_size,
        )

    async def list_dir(self, path: str) -> Sequence[FileEntry]:
        _, target, norm = self._resolve_target(path)
        if target is None:
            return [FileEntry(name=name, path=f"/{name}", is_dir=True, size=None) for name in self._roots]

        def _scan() -> list[FileEntry]:
            if not target.exists():
                raise FileNotFoundError(path)
            if not target.is_dir():
                raise NotADirectoryError(path)
            out: list[FileEntry] = []
            for child in sorted(target.iterdir(), key=lambda p: p.name):
                if child.is_symlink():
                    continue
                is_dir = child.is_dir()
                out.append(
                    FileEntry(
                        name=child.name,
                        path=f"{norm}/{child.name}",
                        is_dir=is_dir,
                        size=None if is_dir else child.stat().st_size,
                    )
                )
            return out

        return await asyncio.to_thread(_scan)

    async def read_bytes(self, path: str) -> bytes:
        _, target, _ = self._resolve_target(path)
        if target is None:
            raise IsADirectoryError(path)
        return await asyncio.to_thread(target.read_bytes)

    async def write_bytes(self, path: str, data: bytes) -> None:
        del path, data
        raise WorkspaceReadOnlyError("技能包目录为只读")

    async def make_dir(self, path: str) -> None:
        del path
        raise WorkspaceReadOnlyError("技能包目录为只读")

    @property
    def ref(self) -> None:
        return None

    async def remove(self, path: str) -> None:
        del path
        raise WorkspaceReadOnlyError("技能包目录为只读")


class SkillToolSource:
    """将已挂载的 Skill 包接入原生 pydantic_ai_harness.Skills（/skills 只读目录 + 渐进式延迟加载）。"""

    catalog_entries: tuple[ToolCatalogEntry, ...] = (
        _LOAD_CAPABILITY_ENTRY,
        _READ_SKILL_FILE_ENTRY,
    )

    async def _mounted_ids(self, db: AsyncSession, run: AgentRun, context: ToolSourceContext) -> set[int]:
        cache_key = f"mounted_skill_ids:{run.id}"
        cached = context.cache.get(cache_key)
        if isinstance(cached, set):
            return cached
        mounted = await list_run_mounted_skill_ids(db, run.id)
        context.cache[cache_key] = mounted
        return mounted

    async def capabilities(self, db: AsyncSession, run: AgentRun, *, context: ToolSourceContext) -> Sequence[AbstractCapability[Any]]:
        if not supports_tools(context.model):
            return ()
        if not await self._mounted_ids(db, run, context):
            return ()
        # 控制面 Skill 元数据扫描与 read_skill_file 始终走本地只读 CAS 缓存，绝不在首轮触发沙箱容器启动。
        skill_dirs = await load_run_mounted_skill_dirs(db, run.id, run.owner_id, settings=context.settings)
        if not skill_dirs:
            return ()
        skill_path_authority = await load_run_mounted_skill_authorities(db, run, prefix="")
        skill_workspace = AuthorityWorkspace(
            Workspace(_MountedSkillPackagesBackend(skill_dirs)),
            authority="operator",
            path_authority={"/": "user", **skill_path_authority},
        )
        return (
            Skills(
                directories=("/",),
                workspace=skill_workspace,
                scanner=_SKILL_ARTIFACT_SCANNER,
                read_files=True,
                missing_directories="skip",
                duplicate_names="keep_first",
            ),
        )

    async def specs(self, db: AsyncSession, run: AgentRun, *, context: ToolSourceContext) -> Sequence[ToolSpec]:
        if not supports_tools(context.model) or not await self._mounted_ids(db, run, context):
            return ()
        return tuple(
            build_tool_spec(
                ToolDefinition(
                    name=entry.model_name,
                    effect=ToolEffect.READ,
                    recovery=RecoveryPolicy.SAFE,
                    call_kind=RunCallKind.SKILL,
                    display_name=entry.display_name,
                    prompt_group=entry.prompt_group,
                    consumes_tool_budget=False,
                    uses_execution_slot=False,
                    control_plane=True,
                    action_domain=ToolActionDomain.CONTROL_PLANE,
                ),
                factory=None,
                enabled=lambda current: current.id == run.id,
                run=run,
                facts=context.policy_facts,
                resource_type="skill",
                resource_id=run.id,
                require_active_on_resolve=False,
            )
            for entry in (_LOAD_CAPABILITY_ENTRY, _READ_SKILL_FILE_ENTRY)
        )


def register_skill_tool_sources() -> None:
    register_tool_source("skills", SkillToolSource())
    register_sandbox_skill_mount_loader(load_sandbox_skill_mounts)
    register_referenced_skill_hash_loader(load_referenced_skill_package_hashes)
    register_skill_authority_loader(load_run_mounted_skill_authorities)
    register_skill_governance_plugins()
