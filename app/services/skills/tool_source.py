"""Skill 原生能力源：将本轮挂载的只读技能包委托给 pydantic_ai_harness.Skills。"""

import asyncio
from collections.abc import Mapping, Sequence
from pathlib import Path, PurePosixPath
import posixpath
from typing import Any

from pydantic_ai.capabilities import AbstractCapability
from pydantic_ai.workspaces import AuthorityWorkspace, FileEntry, SupportsFilesystem, SupportsRealpath, Workspace, WorkspaceBackend, WorkspaceReadOnlyError
from pydantic_ai_harness import Skills
from pydantic_ai_harness.artifact_scanning import ArtifactScanner
from sqlalchemy.ext.asyncio import AsyncSession

from app.core.enums.run import RunCallKind
from app.core.enums.tool import RecoveryPolicy, ToolActionDomain, ToolEffect
from app.models.run import AgentRun
from app.services.auth.authorization import ToolDefinition
from app.services.sandbox.lifecycle import register_referenced_skill_hash_loader, register_sandbox_skill_mount_loader
from app.services.sandbox.workspace import register_skill_authority_loader
import app.services.skills.bindings as skill_bindings
from app.services.skills.registry import register_skill_governance_plugins
from app.services.tools.bindings import ToolCatalogEntry, ToolSourceContext, ToolSpec, build_tool_spec, register_tool_source, supports_tools

_PG = "progressive_loading"
_CATALOG_ENTRIES = (
    ToolCatalogEntry("load_capability", "加载技能说明", "按需加载已挂载技能的 SKILL.md 完整操作指南与目录定位", tier="system", prompt_group=_PG),
    ToolCatalogEntry(
        "read_skill_file", "读取技能参考文件", "读取已加载技能目录内的只读文本参考文件（如 references/guide.md）", tier="system", prompt_group=_PG
    ),
)
_SKILL_ARTIFACT_SCANNER = ArtifactScanner()


def _fe(name: str, path: str, is_dir: bool, size: int | None = None) -> FileEntry:
    return FileEntry(name=name, path=path, is_dir=is_dir, size=size)


class _MountedSkillPackagesBackend(WorkspaceBackend, SupportsFilesystem, SupportsRealpath):
    def __init__(self, skill_dirs: Mapping[str, Path]) -> None:
        self._roots: dict[str, Path] = {name: path.resolve() for name, path in sorted(skill_dirs.items())}

    def _resolve(self, raw_path: str) -> tuple[str | None, Path | None, str]:
        if (norm := posixpath.normpath("/" + (raw_path or "/").lstrip("/"))) == "/":
            return None, None, "/"
        parts = PurePosixPath(norm).parts[1:]
        if (base := self._roots.get(parts[0])) is None:
            raise FileNotFoundError(raw_path)
        if len(parts) == 1:
            return parts[0], base, f"/{parts[0]}"
        if not (candidate := (base / Path(*parts[1:])).resolve()).is_relative_to(base):
            raise PermissionError(f"路径越出技能目录边界：{raw_path}")
        return parts[0], candidate, norm

    @property
    def ref(self) -> None:
        return None

    async def working_dir(self) -> str:
        return "/"

    async def realpath(self, path: str) -> str:
        return posixpath.normpath("/" + (path or "/").lstrip("/"))

    async def exists(self, path: str) -> bool:
        try:
            _, target, _ = self._resolve(path)
        except (FileNotFoundError, PermissionError):
            return False
        return True if target is None else await asyncio.to_thread(target.exists)

    async def stat(self, path: str) -> FileEntry:
        skill, target, norm = self._resolve(path)
        if target is None:
            return _fe("/", "/", True)
        st, is_dir = await asyncio.to_thread(target.stat), await asyncio.to_thread(target.is_dir)
        return _fe((skill or target.name) if norm == f"/{skill}" else target.name, norm, is_dir, None if is_dir else st.st_size)

    async def list_dir(self, path: str) -> Sequence[FileEntry]:
        _, target, norm = self._resolve(path)
        if target is None:
            return [_fe(n, f"/{n}", True) for n in self._roots]

        def _scan() -> list[FileEntry]:
            if not target.exists():
                raise FileNotFoundError(path)
            if not target.is_dir():
                raise NotADirectoryError(path)
            return [_fe(c.name, f"{norm}/{c.name}", d := c.is_dir(), None if d else c.stat().st_size) for c in sorted(target.iterdir()) if not c.is_symlink()]

        return await asyncio.to_thread(_scan)

    async def read_bytes(self, path: str) -> bytes:
        _, target, _ = self._resolve(path)
        if target is None:
            raise IsADirectoryError(path)
        return await asyncio.to_thread(target.read_bytes)

    async def _readonly(self, path: str, data: bytes = b"") -> None:
        raise WorkspaceReadOnlyError("技能包目录为只读")

    write_bytes = make_dir = remove = _readonly


class SkillToolSource:
    catalog_entries: tuple[ToolCatalogEntry, ...] = _CATALOG_ENTRIES

    async def _mounted_ids(self, db: AsyncSession, run: AgentRun, context: ToolSourceContext) -> set[int]:
        key = f"mounted_skill_ids:{run.id}"
        if isinstance(cached := context.cache.get(key), set):
            return cached
        context.cache[key] = mounted = await skill_bindings.list_run_mounted_skill_ids(db, run.id)
        return mounted

    async def capabilities(self, db: AsyncSession, run: AgentRun, *, context: ToolSourceContext) -> Sequence[AbstractCapability[Any]]:
        if not supports_tools(context.model) or not await self._mounted_ids(db, run, context):
            return ()
        if not (skill_dirs := await skill_bindings.load_run_mounted_skill_dirs(db, run.id, run.owner_id, settings=context.settings)):
            return ()
        path_auth = await skill_bindings.load_run_mounted_skill_authorities(db, run, prefix="")
        ws = AuthorityWorkspace(Workspace(_MountedSkillPackagesBackend(skill_dirs)), authority="operator", path_authority={"/": "user", **path_auth})
        return (Skills(("/",), workspace=ws, scanner=_SKILL_ARTIFACT_SCANNER, read_files=True, missing_directories="skip", duplicate_names="keep_first"),)

    async def specs(self, db: AsyncSession, run: AgentRun, *, context: ToolSourceContext) -> Sequence[ToolSpec]:
        if not supports_tools(context.model) or not await self._mounted_ids(db, run, context):
            return ()
        kw: dict[str, Any] = {
            "consumes_tool_budget": False,
            "uses_execution_slot": False,
            "control_plane": True,
            "action_domain": ToolActionDomain.CONTROL_PLANE,
        }
        skw: dict[str, Any] = {
            "factory": None,
            "enabled": lambda cur: cur.id == run.id,
            "run": run,
            "facts": context.policy_facts,
            "require_active_on_resolve": False,
        }
        defs = [
            (
                e,
                ToolDefinition(
                    e.model_name, ToolEffect.READ, RecoveryPolicy.SAFE, RunCallKind.SKILL, display_name=e.display_name, prompt_group=e.prompt_group, **kw
                ),
            )
            for e in _CATALOG_ENTRIES
        ]
        return tuple(build_tool_spec(d, resource_type="skill", resource_id=run.id, **skw) for _, d in defs)


def register_skill_tool_sources() -> None:
    register_tool_source("skills", SkillToolSource())
    register_sandbox_skill_mount_loader(skill_bindings.load_sandbox_skill_mounts)
    register_referenced_skill_hash_loader(skill_bindings.load_referenced_skill_package_hashes)
    register_skill_authority_loader(skill_bindings.load_run_mounted_skill_authorities)
    register_skill_governance_plugins()
