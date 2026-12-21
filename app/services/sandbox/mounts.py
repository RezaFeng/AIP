# -*- coding: utf-8 -*-
"""沙箱挂载计划、工作区策略矩阵、资源契约与单一流式 Tar/Manifest 内核。"""

from __future__ import annotations
from collections.abc import Iterable, Iterator, Mapping, Sequence
from dataclasses import dataclass, replace
from functools import partial
import hashlib
import io
import os
from pathlib import Path
import shutil
import stat
import tarfile
from typing import Any, Literal
from app.core.enums.agent import (
    AgentWorkspaceMode as AgentWorkspaceMode,
    WorkspaceModeLiteral as WorkspaceModeLiteral,
    resolve_effective_workspace_mode as resolve_effective_workspace_mode,
)
from app.core.enums.run import RunCallFailure
from app.core.settings import CodeSandboxSettings

MAX_CODE_BYTES, MAX_COMMAND_BYTES, MAX_STDOUT_BYTES, MAX_STDERR_BYTES = 64 * 1024, 16 * 1024, 4 * 1024 * 1024, 512 * 1024
MAX_WORKSPACE_FILES, MAX_WORKSPACE_BYTES, MAX_WORKSPACE_TEXT_BYTES, MAX_WORKSPACE_IMAGE_BYTES = 5000, 1024 * 1024 * 1024, 2 * 1024 * 1024, 5 * 1024 * 1024
_READ_FLAGS, _EMPTY_SHA = os.O_RDONLY | getattr(os, "O_NOFOLLOW", 0), hashlib.sha256(b"").hexdigest()
WorkspaceRecoverySource = Literal["local_volume", "snapshot_blob", "parent_fork", "ephemeral"]
IsolatedWorkspaceMergeStatus = Literal["pending", "merging", "retryable", "pending_retry", "failed", "merged"]
WORKSPACE_MODE_MATRIX: dict[WorkspaceModeLiteral, bool] = {"shared": True, "isolated": True, "readonly": False}


def scope_workspace_subpath(scope_key: str) -> str:
    return f"ws-{hashlib.sha256(scope_key.encode('utf-8')).hexdigest()[:32]}"


def _chmod_retry(func: Any, target: str, _exc: BaseException) -> None:
    for t, mode in ((Path(target).parent, 0o700), (Path(target), 0o700 if Path(target).is_dir() else 0o600)):
        if t.exists():
            os.chmod(t, mode)
    func(target)


def remove_tree(path: Path) -> None:
    shutil.rmtree(path, onexc=_chmod_retry)


class SandboxExecutionError(ValueError):
    def __init__(self, failure_code: RunCallFailure, message: str) -> None:
        super().__init__(message)
        self.failure_code = failure_code


class SandboxConfigurationError(ValueError): ...


class WorkspaceQuotaExceededError(ValueError): ...


class WorkspaceVersionConflictError(ValueError):
    def __init__(self, message: str, *, expected_version: int, actual_version: int) -> None:
        super().__init__(message)
        self.expected_version, self.actual_version = expected_version, actual_version


class WorkspaceUnrecoverableError(SandboxExecutionError):
    def __init__(self, message: str) -> None:
        super().__init__(RunCallFailure.REMOTE_ERROR, message)


class SandboxCommandTimeoutError(TimeoutError):
    def __init__(self, message: str = "沙箱命令执行超时", *, stdout: str = "", stderr: str = "") -> None:
        super().__init__(message)
        self.stdout, self.stderr = stdout, stderr


def current_deployment_id(settings: CodeSandboxSettings | None = None) -> str:
    if cleaned := "".join(c if c.isalnum() or c in "._-" else "-" for c in os.environ.get("Y_POINT_DEPLOYMENT_ID", "").strip()).strip("._-"):
        return cleaned[:48]
    seed = f"{settings.service_url.strip()}|{settings.storage_dir.strip()}|{settings.image.strip()}" if settings else "y-point-default"
    return f"yp-{hashlib.sha256(seed.encode('utf-8')).hexdigest()[:16]}"


def build_creation_marker(*, deployment_id: str, lease_id: int, generation: int, provisioning_token: str) -> str:
    return hashlib.sha256(f"{deployment_id}:{lease_id}:{generation}:{provisioning_token}".encode("utf-8")).hexdigest()[:32]


@dataclass(frozen=True, slots=True)
class ProvisioningIdentity:
    deployment_id: str
    tenant_id: int
    lease_id: int
    generation: int
    creation_marker: str
    scope_key: str

    def remote_metadata(self, *, sanitized_scope: str) -> dict[str, str]:
        return {
            "y_point_managed": "1",
            "y_point_deployment": self.deployment_id,
            "y_point_tenant": str(self.tenant_id),
            "y_point_scope": sanitized_scope,
            "y_point_lease_id": str(self.lease_id),
            "y_point_generation": str(self.generation),
            "y_point_marker": self.creation_marker,
        }


def _norm(
    raw: str,
    *,
    root: str,
    allow_root: bool = False,
    strip_prefix: bool = True,
    single: bool = False,
    no_hidden: bool = False,
    no_internal: bool = False,
) -> str:
    if not isinstance(raw, str):
        raise ValueError("path 必须为字符串")
    if (norm := raw.strip()) in ({"", ".", f"/{root}", f"/{root}/"} if strip_prefix else {"", "."}):
        if allow_root:
            return ""
        raise ValueError(f"path 不能为空，且不能指向 /{root} 根目录")
    norm = norm[len(root) + 2 :] if (strip_prefix and norm.startswith(f"/{root}/")) else norm
    if not norm or norm.startswith(("/", "\\")) or "\\" in norm or "\x00" in norm:
        raise ValueError(f"path 必须是合法的 /{root} 内相对路径")
    if single:
        if "/" in norm or norm in {".", ".."} or norm.startswith("."):
            raise ValueError(f"path 必须是合法的 /{root} 单级文件名")
        return norm
    parts = [p for p in norm.split("/") if p]
    if not parts or any(p in {".", ".."} or (no_hidden and p.startswith(".")) or (no_internal and p.startswith(".yp-")) for p in parts):
        raise ValueError("path 包含不允许的路径段")
    return "/".join(parts)


normalize_workspace_relpath = partial(_norm, root="workspace", no_internal=True)
normalize_input_relpath = partial(_norm, root="input", single=True)
normalize_skill_relpath = partial(_norm, root="skills", no_hidden=True)
validate_sandbox_relpath = partial(_norm, root="workspace", allow_root=False, strip_prefix=False, no_internal=True)
validate_input_filename = partial(_norm, root="input", allow_root=False, strip_prefix=False, single=True)
validate_skill_relpath = partial(_norm, root="skills", allow_root=False, strip_prefix=False, no_hidden=True)


def truncate_text(raw: str, max_bytes: int) -> tuple[str, bool]:
    enc = raw.encode("utf-8", errors="replace")
    return (raw, False) if len(enc) <= max_bytes else (enc[:max_bytes].decode("utf-8", errors="replace"), True)


def hash_file_sync(path: Path) -> tuple[str, int]:
    digest, total = hashlib.sha256(), 0
    with path.open("rb") as fp:
        while chunk := fp.read(65536):
            digest.update(chunk)
            total += len(chunk)
    return digest.hexdigest(), total


def compute_manifest_sha256(entries: Iterable[tuple[str, str, int]]) -> str:
    return hashlib.sha256("".join(f"{rel}:{sz}:{sha}\n" for rel, sha, sz in sorted(entries)).encode("utf-8")).hexdigest()


def walk_regular_files_sync(root: Path, *, skip_hidden: bool = False, skip_internal: bool = True) -> list[tuple[str, Path, os.stat_result]]:
    if root.is_symlink() or not root.is_dir():
        return []
    base, items = root.resolve(), []
    for dp, dns, fns in os.walk(base, followlinks=False):
        dns[:] = [
            d
            for d in sorted(dns)
            if not os.path.islink(os.path.join(dp, d))
            and not ((skip_hidden and d.startswith(".")) or (skip_internal and (d.startswith(".yp-") or d == ".pydantic-ai-harness")))
        ]
        for fn in sorted(fns):
            full = Path(dp) / fn
            if not ((skip_hidden and fn.startswith(".")) or (skip_internal and fn.startswith(".yp-")) or full.is_symlink()):
                try:
                    if stat.S_ISREG((st := full.lstat()).st_mode):
                        items.append((full.relative_to(base).as_posix(), full, st))
                except FileNotFoundError:
                    pass
    return items


def _write_tar_gz(target: Path | io.BytesIO, items: Iterable[tuple[str, bytes | Path]], *, max_files: int, max_bytes: int) -> tuple[int, str, tuple[str, ...]]:
    count, total, entries, outputs = 0, 0, [], []
    with tarfile.open(target, "w:gz") if isinstance(target, Path) else tarfile.open(fileobj=target, mode="w:gz") as archive:
        for clean, payload in items:
            if isinstance(payload, Path):
                try:
                    fd = os.open(payload, _READ_FLAGS)
                except OSError:
                    continue
                with os.fdopen(fd, "rb") as fp:
                    if not stat.S_ISREG(os.fstat(fp.fileno()).st_mode):
                        continue
                    data = fp.read()
            else:
                data = payload
            if (count := count + 1) > max_files or (total := total + len(data)) > max_bytes:
                raise WorkspaceQuotaExceededError("工作区快照超过文件数量或容量上限")
            info = tarfile.TarInfo(name=clean)
            info.size, info.mode = len(data), 0o644
            archive.addfile(info, io.BytesIO(data))
            entries.append((clean, hashlib.sha256(data).hexdigest(), len(data)))
            if clean.startswith("output/"):
                outputs.append(clean)
    return count, compute_manifest_sha256(entries), tuple(sorted(set(outputs)))


def iter_tar_gz_members_sync(
    src: Path | bytes, *, max_files: int = MAX_WORKSPACE_FILES, max_bytes: int = MAX_WORKSPACE_BYTES
) -> Iterator[tuple[str, int, bytes]]:
    if (isinstance(src, bytes) and not src) or (isinstance(src, Path) and not (src.is_file() and src.stat().st_size > 0)):
        return
    count, total = 0, 0
    with tarfile.open(fileobj=io.BytesIO(src), mode="r:gz") if isinstance(src, bytes) else tarfile.open(src, "r:gz") as archive:
        for m in archive:
            if m.isdir():
                continue
            if not m.isfile() or m.issym() or m.islnk():
                raise ValueError(f"快照包含不允许的条目类型：{m.name}")
            name = m.name.removeprefix("./") if m.name.startswith("./") else m.name
            if not name or name.startswith(("/", "\\")) or m.size < 0 or m.size > max_bytes:
                raise ValueError(f"快照路径或体积非法：{m.name}")
            if (count := count + 1) > max_files:
                raise WorkspaceQuotaExceededError("工作区快照超过安全恢复文件数上限")
            if (stream := archive.extractfile(m)) is not None:
                if (total := total + len(data := stream.read(max_bytes - total + 1))) > max_bytes:
                    raise WorkspaceQuotaExceededError("工作区快照超过安全恢复容量上限")
                yield validate_sandbox_relpath(name), len(data), data


def export_dir_to_tar_gz_sync(
    src_dir: Path, dest: Path, *, max_files: int = MAX_WORKSPACE_FILES, max_bytes: int = MAX_WORKSPACE_BYTES
) -> tuple[int, str, tuple[str, ...]]:
    if not src_dir.is_dir() or src_dir.is_symlink():
        return 0, _EMPTY_SHA, ()
    items = ((validate_sandbox_relpath(r), full) for r, full, _ in walk_regular_files_sync(src_dir, skip_internal=True))
    cnt, m_sha, outs = _write_tar_gz(dest, items, max_files=max_files, max_bytes=max_bytes)
    if cnt == 0:
        dest.unlink(missing_ok=True)
        return 0, _EMPTY_SHA, ()
    return int(dest.stat().st_size), m_sha, outs


def merge_tar_gz_files_sync(
    base_tar: Path | None, extra_files: Mapping[str, bytes], dest: Path, *, max_files: int = MAX_WORKSPACE_FILES, max_bytes: int = MAX_WORKSPACE_BYTES
) -> tuple[int, str, tuple[str, ...]]:
    ov = {validate_sandbox_relpath(k): v for k, v in extra_files.items()}
    base = iter_tar_gz_members_sync(base_tar, max_files=max_files, max_bytes=max_bytes) if base_tar else ()
    items = [(c, d) for c, _, d in base if c not in ov] + [(c, ov[c]) for c in sorted(ov)]
    _, m_sha, outs = _write_tar_gz(dest, items, max_files=max_files, max_bytes=max_bytes)
    return int(dest.stat().st_size), m_sha, outs


def build_safe_tar_gz(files: Mapping[str, bytes]) -> bytes:
    buf = io.BytesIO()
    _write_tar_gz(buf, ((validate_sandbox_relpath(k), v) for k, v in sorted(files.items())), max_files=MAX_WORKSPACE_FILES, max_bytes=MAX_WORKSPACE_BYTES)
    return buf.getvalue()


def extract_safe_tar_gz(archive_bytes: bytes) -> dict[str, bytes]:
    return {clean: data for clean, _, data in iter_tar_gz_members_sync(archive_bytes)}


@dataclass(frozen=True, slots=True)
class SandboxFileEntry:
    path: str
    byte_size: int
    mtime_ns: int = 0


@dataclass(frozen=True, slots=True)
class SandboxSkillMount:
    name: str
    content_hash: str
    host_dir: Path
    volume_sub_path: str


@dataclass(frozen=True, slots=True)
class SandboxResourceSpec:
    profile: str
    cpus: float
    memory_mib: int


@dataclass(frozen=True, slots=True)
class MountEntry:
    name: Literal["workspace", "input", "skills", "tmp"]
    target: str
    source: str | None
    read_only: bool
    max_bytes: int | None = None
    max_files: int | None = None


MountSpec = MountEntry


@dataclass(frozen=True, slots=True)
class ResourceLimits:
    cpus: float
    memory_mib: int
    timeout_seconds: int
    max_open_files: int
    max_processes: int
    max_workspace_bytes: int
    max_workspace_files: int
    max_input_bytes: int
    tmp_max_bytes: int


@dataclass(frozen=True, slots=True)
class BackendCapabilities:
    backend_name: str
    supports_readonly_workspace: bool
    supports_readonly_input: bool
    supports_network_deny: bool
    supports_native_skill_mounts: bool
    supports_persistent_workspace_volumes: bool = False
    supports_background_commands: bool = False
    supports_pid_isolation: bool = False
    supports_resource_limits: bool = False
    supports_mount_plan: bool = True


@dataclass(frozen=True, slots=True)
class MountPlan:
    tenant_id: int
    scope_key: str
    workspace_mode: WorkspaceModeLiteral
    workspace_mount: MountEntry
    input_mount: MountEntry
    skills_mount: MountEntry
    tmp_mount: MountEntry
    skill_mounts: tuple[SandboxSkillMount, ...]
    network_deny: bool
    limits: ResourceLimits
    resource_spec: SandboxResourceSpec
    node_affinity: str | None
    recovery_source: WorkspaceRecoverySource
    require_network_deny_enforcement: bool
    allow_workspace_write_tools: bool
    allow_shell_tools: bool
    allow_deliverable_publish: bool
    allow_background_commands: bool
    workspace_source_scope_key: str | None = None


@dataclass(frozen=True, slots=True)
class WorkspaceCommitResult:
    version: int
    manifest_sha256: str
    output_paths: tuple[str, ...]
    node_id: str | None = None


@dataclass(frozen=True, slots=True)
class CommittedDeliverableBlob:
    artifact_id: str
    source_path: str
    storage_key: str
    sha256: str
    byte_size: int


@dataclass(frozen=True, slots=True)
class SandboxExecutionConstraints:
    timeout_seconds: int | None = None
    network_enabled: bool | None = None
    max_cpu_cores: float | None = None
    max_memory_mb: int | None = None
    workspace_mode: str | None = None


@dataclass(frozen=True, slots=True)
class IsolatedWorkspaceCommitResult:
    run_id: str
    parent_run_id: str | None
    committed_paths: tuple[str, ...]
    conflict_paths: tuple[tuple[str, str], ...] = ()
    skipped_paths: tuple[str, ...] = ()
    parent_version: int | None = None
    parent_manifest_sha256: str | None = None
    committed: bool = False
    artifact_ids: tuple[str, ...] = ()
    merge_status: Literal["merged", "merging", "retryable", "pending", "pending_retry", "failed", "skipped"] = "skipped"
    last_error: str | None = None


def _pmin(a: Any, b: Any, fn: Any) -> Any:
    vs = [fn(v) for v in (a, b) if isinstance(v, (int, float)) and not isinstance(v, bool) and v > 0]
    return min(vs) if vs else None


def intersect_sandbox_execution_constraints(
    base: SandboxExecutionConstraints | None, other: SandboxExecutionConstraints | None
) -> SandboxExecutionConstraints | None:
    if base is None or other is None:
        return other if base is None else base
    net = (
        other.network_enabled
        if base.network_enabled is None
        else (base.network_enabled if other.network_enabled is None else bool(base.network_enabled and other.network_enabled))
    )
    ws = (
        other.workspace_mode
        if base.workspace_mode is None
        else (
            base.workspace_mode
            if other.workspace_mode is None
            else resolve_effective_workspace_mode(base.workspace_mode, delegation_workspace_mode=other.workspace_mode)
        )
    )
    return SandboxExecutionConstraints(
        _pmin(base.timeout_seconds, other.timeout_seconds, int),
        net,
        _pmin(base.max_cpu_cores, other.max_cpu_cores, float),
        _pmin(base.max_memory_mb, other.max_memory_mb, int),
        ws,
    )


def narrow_code_sandbox_settings(settings: CodeSandboxSettings, constraints: SandboxExecutionConstraints | None) -> CodeSandboxSettings:
    if constraints is None:
        return settings
    eff_net = (not settings.enable_network_deny_policy) and (True if constraints.network_enabled is None else bool(constraints.network_enabled))
    eff_t = _pmin(max(1, int(settings.timeout_seconds)), constraints.timeout_seconds, int) or max(1, int(settings.timeout_seconds))
    cl, ml = _pmin(constraints.max_cpu_cores, None, float), _pmin(constraints.max_memory_mb, None, int)
    return replace(
        settings,
        enable_network_deny_policy=not eff_net,
        timeout_seconds=eff_t,
        cpus=min(float(settings.cpus), cl) if cl else float(settings.cpus),
        heavy_cpus=min(float(settings.heavy_cpus), cl) if cl else float(settings.heavy_cpus),
        memory_mib=min(int(settings.memory_mib), ml) if ml else int(settings.memory_mib),
        heavy_memory_mib=min(int(settings.heavy_memory_mib), ml) if ml else int(settings.heavy_memory_mib),
    )


@dataclass(frozen=True, slots=True)
class ProvisionedSandboxContract:
    tenant_id: int
    owner_id: int
    scope_key: str
    workspace_readonly: bool
    network_deny: bool
    cpus: float
    memory_mib: int
    skill_mount_hashes: tuple[tuple[str, str], ...] = ()

    @classmethod
    def from_mount_plan(
        cls,
        *,
        tenant_id: int,
        owner_id: int,
        scope_key: str,
        workspace_readonly: bool,
        mount_plan: MountPlan,
        skill_mount_hashes: Mapping[str, str] | None = None,
        require_network_deny: bool | None = None,
    ) -> ProvisionedSandboxContract:
        return cls(
            int(tenant_id),
            int(owner_id),
            str(scope_key),
            bool(workspace_readonly),
            bool(mount_plan.network_deny if require_network_deny is None else require_network_deny),
            float(mount_plan.resource_spec.cpus),
            int(mount_plan.resource_spec.memory_mib),
            tuple(sorted((str(k), str(v)) for k, v in skill_mount_hashes.items())) if skill_mount_hashes else (),
        )

    @classmethod
    def from_dict(cls, raw: Mapping[str, Any] | None) -> ProvisionedSandboxContract | None:
        if not isinstance(raw, Mapping):
            return None
        try:
            sk, cpus, mem = str(raw["scope_key"] or "").strip(), float(raw["cpus"]), int(raw["memory_mib"])
            rh = raw.get("skill_mount_hashes")
            return (
                cls(
                    int(raw["tenant_id"]),
                    int(raw["owner_id"]),
                    sk,
                    bool(raw.get("workspace_readonly", False)),
                    bool(raw.get("network_deny", False)),
                    cpus,
                    mem,
                    tuple(sorted((str(k), str(v)) for k, v in rh.items())) if isinstance(rh, Mapping) else (),
                )
                if (sk and cpus > 0 and mem > 0)
                else None
            )
        except (KeyError, TypeError, ValueError):
            return None

    def to_dict(self) -> dict[str, Any]:
        return {
            "tenant_id": self.tenant_id,
            "owner_id": self.owner_id,
            "scope_key": self.scope_key,
            "workspace_readonly": self.workspace_readonly,
            "network_deny": self.network_deny,
            "cpus": self.cpus,
            "memory_mib": self.memory_mib,
            "skill_mount_hashes": dict(self.skill_mount_hashes),
        }

    def is_reusable_for(
        self,
        required: ProvisionedSandboxContract,
        *,
        max_allowed_cpus: float | None = None,
        max_allowed_memory_mib: int | None = None,
        check_skill_mounts: bool = True,
    ) -> bool:
        cpu_c = float(max_allowed_cpus) if max_allowed_cpus and max_allowed_cpus > 0 else required.cpus
        mem_c = int(max_allowed_memory_mib) if max_allowed_memory_mib and max_allowed_memory_mib > 0 else required.memory_mib
        return (
            (self.tenant_id, self.owner_id, self.scope_key, self.workspace_readonly)
            == (required.tenant_id, required.owner_id, required.scope_key, required.workspace_readonly)
            and not (required.network_deny and not self.network_deny)
            and required.cpus - 1e-6 <= self.cpus <= cpu_c + 1e-6
            and required.memory_mib <= self.memory_mib <= mem_c
            and ((not check_skill_mounts) or self.skill_mount_hashes == required.skill_mount_hashes)
        )


def build_isolated_merge_metadata(
    *,
    status: IsolatedWorkspaceMergeStatus,
    parent_run_id: str | None,
    checkpoint_id: str | None = None,
    lease_epoch: int | None = None,
    merged_paths: Sequence[str] = (),
    conflict_paths: Sequence[tuple[str, str] | Sequence[str]] = (),
    artifact_ids: Sequence[str] = (),
    declared_output_paths: Sequence[str] = (),
    expected_deliverables: Sequence[Mapping[str, Any]] | None = None,
    parent_version: int | None = None,
    attempts: int = 0,
    last_error: str | None = None,
    updated_at: str | None = None,
) -> dict[str, Any]:
    del expected_deliverables
    return {
        "status": status,
        "state": "retryable" if status == "pending_retry" else status,
        "parent_run_id": parent_run_id,
        "checkpoint_id": checkpoint_id,
        "lease_epoch": int(lease_epoch) if lease_epoch is not None else None,
        "merged_paths": [str(p) for p in merged_paths],
        "conflict_paths": [[str(p[0]), str(p[1])] for p in conflict_paths if len(p) >= 2],
        "artifact_ids": [str(a) for a in artifact_ids],
        "declared_output_paths": [str(p) for p in declared_output_paths],
        "parent_version": int(parent_version) if parent_version is not None else None,
        "attempts": max(0, int(attempts)),
        "last_error": str(last_error)[:500] if last_error else None,
        "updated_at": updated_at,
    }


def resolve_sandbox_resource_spec(settings: CodeSandboxSettings, *, input_bytes: int = 0) -> SandboxResourceSpec:
    if settings.heavy_input_threshold_bytes > 0 and input_bytes >= settings.heavy_input_threshold_bytes:
        return SandboxResourceSpec(
            "heavy", max(float(settings.cpus), float(settings.heavy_cpus)), max(int(settings.memory_mib), int(settings.heavy_memory_mib))
        )
    return SandboxResourceSpec("standard", float(settings.cpus), int(settings.memory_mib))


def resolve_mount_plan(
    *,
    tenant_id: int,
    scope_key: str,
    workspace_mode: str | None,
    settings: CodeSandboxSettings,
    delegation_workspace_mode: str | None = None,
    workspace_source_scope_key: str | None = None,
    skill_mounts: Sequence[SandboxSkillMount] = (),
    input_bytes: int = 0,
    run_timeout_seconds: int | None = None,
    persistent: bool = True,
    has_parent_fork: bool = False,
    backend_capabilities: BackendCapabilities | None = None,
    node_affinity: str | None = None,
    network_deny_override: bool | None = None,
) -> MountPlan:
    eff_mode = resolve_effective_workspace_mode(workspace_mode, delegation_workspace_mode=delegation_workspace_mode)
    w, spec, cap_t = WORKSPACE_MODE_MATRIX[eff_mode], resolve_sandbox_resource_spec(settings, input_bytes=input_bytes), max(1, int(settings.timeout_seconds))
    eff_t = _pmin(cap_t, run_timeout_seconds if isinstance(run_timeout_seconds, int) else None, int) or cap_t
    net_deny = bool(settings.enable_network_deny_policy if network_deny_override is None else network_deny_override)
    rec: WorkspaceRecoverySource = "ephemeral" if not persistent else ("parent_fork" if has_parent_fork else "snapshot_blob")
    bg_cap = (
        backend_capabilities.supports_background_commands
        if backend_capabilities
        else (settings.backend.strip().lower() != "bwrap" and bool(settings.service_url.strip()))
    )
    ws_b = max(1, int(settings.workspace_max_bytes))
    lim = ResourceLimits(
        spec.cpus,
        spec.memory_mib,
        eff_t,
        512,
        256,
        ws_b,
        max(1, int(settings.workspace_max_files)),
        max(1, int(settings.max_input_bytes)),
        min(max(64 * 1024 * 1024, ws_b), 1024 * 1024 * 1024),
    )
    return MountPlan(
        int(tenant_id),
        scope_key,
        eff_mode,
        MountEntry("workspace", "/workspace", workspace_source_scope_key or scope_key, not w, ws_b, lim.max_workspace_files),
        MountEntry("input", "/input", f"inputs:{scope_key}", True, lim.max_input_bytes),
        MountEntry("skills", "/skills", "skills:cas" if skill_mounts else None, True),
        MountEntry("tmp", "/tmp", "tmpfs", False, lim.tmp_max_bytes),
        tuple(skill_mounts),
        net_deny,
        lim,
        spec,
        node_affinity,
        rec,
        net_deny,
        w,
        w,
        w,
        bool(w and bg_cap),
        workspace_source_scope_key,
    )


def validate_mount_plan_against_capabilities(plan: MountPlan, capabilities: BackendCapabilities) -> None:
    bn = capabilities.backend_name
    for failed, msg in (
        (not capabilities.supports_mount_plan, f"沙箱后端 {bn} 不支持受控 MountPlan，拒绝启动"),
        (plan.workspace_mount.read_only and not capabilities.supports_readonly_workspace, f"沙箱后端 {bn} 无法提供只读 /workspace 隔离，拒绝降级"),
        (not capabilities.supports_readonly_input, f"沙箱后端 {bn} 无法提供只读 /input 隔离保证，拒绝启动"),
        (plan.require_network_deny_enforcement and not capabilities.supports_network_deny, f"沙箱后端 {bn} 无法满足无外网隔离约束（network_deny=True）"),
    ):
        if failed:
            raise SandboxConfigurationError(msg)
