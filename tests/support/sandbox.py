from __future__ import annotations

import asyncio
from pathlib import Path
from typing import Literal

from app.services.sandbox.contract import (
    SandboxFileEntry,
    build_safe_tar_gz,
    extract_safe_tar_gz,
)
from app.services.sandbox.storage import StorageRoot


def _entries(files: dict[str, bytes]) -> list[SandboxFileEntry]:
    return [SandboxFileEntry(path=path, byte_size=len(data)) for path, data in sorted(files.items())]


def _read(files: dict[str, bytes], path: str) -> bytes:
    if path not in files:
        raise FileNotFoundError(path)
    return files[path]


class InMemoryWorkspaceStorage:
    """内存态 WorkspaceStorage 测试实现，彻底解耦于纯计算实例 ComputeInstance。"""

    def __init__(self, *, workspace_dir: Path | None = None, workspace_readonly: bool = False) -> None:
        self.workspace_dir: Path | None = workspace_dir
        self.workspace_readonly = workspace_readonly
        self.files: dict[str, bytes] = {}
        self.inputs: dict[str, bytes] = {}
        self.skills: dict[str, bytes] = {}

    def _bucket(self, root: StorageRoot) -> dict[str, bytes]:
        if root == "input":
            return self.inputs
        if root == "skills":
            return self.skills
        return self.files

    async def list_entries(self, root: StorageRoot = "workspace") -> list[SandboxFileEntry]:
        return _entries(self._bucket(root))

    async def stat_entry(self, root: StorageRoot, rel_path: str) -> tuple[bool, int | None] | None:
        bucket = self._bucket(root)
        if rel_path in bucket:
            return (False, len(bucket[rel_path]))
        prefix = f"{rel_path}/"
        if any(k.startswith(prefix) for k in bucket):
            return (True, None)
        return None

    async def read_bytes(
        self,
        rel_path: str,
        *,
        root: StorageRoot = "workspace",
        max_bytes: int | None = None,
    ) -> bytes:
        data = _read(self._bucket(root), rel_path)
        if max_bytes is not None and len(data) > max_bytes:
            raise ValueError(f"工作区文件超过大小上限（{max_bytes} B）：{rel_path}")
        return data

    async def copy_file_to_local(
        self,
        rel_path: str,
        dest: Path,
        *,
        root: StorageRoot = "workspace",
        max_bytes: int | None = None,
    ) -> int:
        data = await self.read_bytes(rel_path, root=root, max_bytes=max_bytes)
        await asyncio.to_thread(dest.write_bytes, data)
        return len(data)

    async def write_bytes(
        self,
        rel_path: str,
        data: bytes,
        *,
        append: bool = False,
        expected_base_version: int | None = None,
    ) -> int:
        del expected_base_version
        if self.workspace_readonly:
            raise PermissionError("当前沙箱工作区为只读模式，禁止写入")
        self.files[rel_path] = self.files.get(rel_path, b"") + data if append else data
        return len(self.files[rel_path])

    async def make_dir(self, rel_path: str) -> None:
        del rel_path
        if self.workspace_readonly:
            raise PermissionError("当前沙箱工作区为只读模式，禁止写入")

    async def delete_file(self, rel_path: str, *, expected_base_version: int | None = None) -> None:
        del expected_base_version
        if self.workspace_readonly:
            raise PermissionError("当前沙箱工作区为只读模式，禁止写入")
        if rel_path not in self.files:
            raise FileNotFoundError(rel_path)
        del self.files[rel_path]

    async def move_file(
        self,
        src_rel_path: str,
        dst_rel_path: str,
        *,
        overwrite: bool = False,
        expected_base_version: int | None = None,
    ) -> int:
        del expected_base_version
        if self.workspace_readonly:
            raise PermissionError("当前沙箱工作区为只读模式，禁止写入")
        if src_rel_path not in self.files:
            raise FileNotFoundError(src_rel_path)
        if dst_rel_path in self.files and not overwrite:
            raise ValueError(f"目标文件已存在：{dst_rel_path}")
        data = self.files.pop(src_rel_path)
        self.files[dst_rel_path] = data
        return len(data)

    async def write_input_file(self, filename: str, data: bytes) -> int:
        self.inputs[filename] = data
        return len(data)

    async def delete_input_file(self, filename: str) -> None:
        self.inputs.pop(filename, None)

    async def write_skill_file(self, rel_path: str, data: bytes) -> int:
        self.skills[rel_path] = data
        return len(data)

    async def delete_skill_file(self, rel_path: str) -> None:
        self.skills.pop(rel_path, None)

    async def export_snapshot_tar_to_file(self, dest: Path) -> int:
        archive = await self.export_snapshot_tar()
        await asyncio.to_thread(dest.write_bytes, archive)
        return len(archive)

    async def import_snapshot_tar_from_file(self, src: Path) -> None:
        if not src.is_file() or src.stat().st_size <= 0:
            return
        data = await asyncio.to_thread(src.read_bytes)
        await self.import_snapshot_tar(data)

    async def export_snapshot_tar(self) -> bytes:
        return build_safe_tar_gz(self.files) if self.files else b""

    async def import_snapshot_tar(self, archive: bytes) -> None:
        if archive:
            self.files.update(extract_safe_tar_gz(archive))


# 兼容旧测试别名
InMemorySandboxFiles = InMemoryWorkspaceStorage
StorageRootType = Literal["workspace", "input", "skills"]
